# gobgp CLI RIB dump — performance investigation and speedups

Reference notes for reimplementing on a vanilla gobgp tree.

Test RIB: 99 986 destinations, 2 215 483 paths (multi-peer MRT injection, ~22 paths/dest average). Machine: Legion Pro 7 (16-core class). All numbers are `time ... > /dev/null` wall clock.

## 1. Baseline measurements

All runs hit the same running `gobgpd`.

| Command | Wall | Notes |
|---|---|---|
| `gobgp global rib` | **11.5s** | default text output |
| `gobgp -j global rib` | **17.8s** | JSON via `json.Marshal` of big map |
| `ribdump` (custom client, prefix only) | 3.0s | binary-only gRPC, streams prefix |
| `ribdump -attrs` (custom, with proto attrs) | 5.6s | measures server-side proto encode cost |
| `ribdump -rib -all` (TSV, 4 attrs × all paths) | 3.66s | practical floor for full path export |

## 2. Cost decomposition (via `--bench` instrumentation)

`--bench` prints `ttfb / in-recv / in-proc / post-stream / total` where:

- `ttfb` — time to first `stream.Recv()` returning.
- `in-recv` — cumulative time blocked in `stream.Recv()` (server + wire bound).
- `in-proc` — cumulative time between Recv returns in the Recv loop (client work during streaming).
- `post-stream` — work after stream EOF (sort, format, render).

Observed for `gobgp global rib --bench`:

```
dests=99986 ttfb=2.02s in-recv=5.81s in-proc=0.004s post-stream=4.83s total=10.65s
```

Breakdown of the 11.5s:

```
  1.9s  server: table walk + gRPC setup + first batch  
  2.9s  server: native → proto encode of 2.2M paths × ~5 attrs  (MarshalPathAttributes type-switch)
  1.0s  "buffer then render" — client reads whole stream before rendering
  4.8s  client: proto → native decode + .String() per attr + fmt.Sprintf padding
  ----
  11.5s
```

### Key findings

1. **The server serializes attributes twice.** Native BGP structs → proto `Attribute` messages (server), proto → native (client), then `.String()` per attr. Bypassable with `ListPathRequest.EnableAttributeBinary` / `EnableOnlyBinary` / `EnableNlriBinary` — server then sends raw BGP wire bytes.

2. **`SortType: SORT_TYPE_PREFIX` in `ListPathRequest` is dead code.** Server `grpc_server.go:294` forwards it into `apiutil.ListPathRequest{}`, but nothing reads it thereafter. Server iteration goes through `iterateAllDestinations` which walks sharded hashmaps in undefined order (`internal/pkg/table/table.go:127-139`). The CLI re-sorts client-side (`cmd/gobgp/neighbor.go:1068-1070` in original) because of this — sort cost is small (~0.3s) but is wasted work.

3. **Client buffers entire stream before rendering.** `cmd/gobgp/neighbor.go` appends every destination to `rib []*api.Destination` and processes after EOF. This is necessary for the default dynamic column widening (`updateColumnWidth` at line 52), not just for sort.

4. **`json.Marshal` of the big map is serial and reflection-heavy.** BGP attribute types have custom `MarshalJSON` methods that allocate maps/slices; on 2.2M paths this is the dominant cost in `-j` mode.

5. **Per-attribute decode from binary is very cheap.** Adding prefix + nexthop per destination to `ribdump` added ~0s; adding 4 attrs × all paths added ~0.7s. So raw decoding is not the bottleneck in the text CLI — it's the proto round-trip + `.String()` + `fmt.Sprintf` padding.

## 3. Flags added to `gobgp`

All implemented in-place; each is an orthogonal opt-in. Changes live in:

- `cmd/gobgp/common.go` — `subOpts` struct additions.
- `cmd/gobgp/neighbor.go` — `showNeighborRib` instrumentation, streaming path, parallel renderers, `makeShowRouteArgs` refactor.
- `cmd/gobgp/global.go` — flag registration on `ribCmd`.

### 3.1 `--binary`

Passes through `EnableAttributeBinary` / `EnableNlriBinary` / `EnableOnlyBinary` on `ListPathRequest`. Server skips proto encode, client's `apiutil.GetNativePathAttributes` falls through to the cheaper `DecodeFromBytes` (wire-format decode) branch.

Add to `subOpts`:

```go
Binary bool `long:"binary" description:"request NLRI and path attributes in BGP wire format (skips server-side proto encode)"`
```

In `showNeighborRib` (`cmd/gobgp/neighbor.go`), extend the `client.ListPath` call:

```go
stream, err := client.ListPath(ctx, &api.ListPathRequest{
    TableType:             t,
    Family:                family,
    Name:                  name,
    Prefixes:              filter,
    SortType:              api.ListPathRequest_SORT_TYPE_PREFIX,
    EnableFiltered:        enableFiltered,
    BatchSize:             subOpts.BatchSize,
    EnableOnlyBinary:      subOpts.Binary,
    EnableNlriBinary:      subOpts.Binary,
    EnableAttributeBinary: subOpts.Binary,
})
```

Register on both `neighborCmd` and `ribCmd`:

```go
xCmd.PersistentFlags().BoolVarP(&subOpts.Binary, "binary", "", false, "...")
```

**Effect:** 11.5s → 7.6s on the test RIB (saves ~3s). No semantic change. No tradeoffs. Highest-ROI change. **Upstream candidate #1.**

### 3.2 `--parallel N` (text + JSON)

Parallelizes the post-stream render work across N goroutines (N ≤ 0 → `runtime.NumCPU()`).

Add to `subOpts`:

```go
Parallel int `long:"parallel" description:"parallel render workers (0=off, -1=NumCPU). Uses fixed-width columns"`
```

#### 3.2a Text path: `showRouteParallel`

Splits `dsts` into N contiguous chunks, each worker writes formatted rows into its own `bytes.Buffer`, main concatenates in chunk order.

Constraint: `updateColumnWidth` in `makeShowRouteArgs` is not thread-safe. Add an `updateWidths bool` parameter:

```go
func makeShowRouteArgs(..., showIdentifier bgp.BGPAddPathMode, updateWidths bool) []any {
    // ... unchanged body ...
    if updateWidths {
        updateColumnWidth(nlri.String(), nexthop, aspathstr, label, teid, qfi, endpoint)
    }
    return args
}
```

Existing callers pass `true` (preserves current behavior), parallel/stream paths pass `false` (uses fixed defaults: 20/20/20 for Network / Next Hop / AS_PATH; rows wider than that overflow right).

Extract the format-building logic from `showRoute` into a pure helper `showRouteFormat` that takes the show-flags and returns `(format string, headers []any)`. Reuse from `showRoute`, `showRouteParallel`, and the streaming path below.

Parallel renderer:

```go
func showRouteParallel(dsts []*api.Destination, workers int, showAge, showBest, showLabel, showMUP, showSendMaxFiltered bool, showIdentifier bgp.BGPAddPathMode) {
    if workers <= 0 { workers = runtime.NumCPU() }
    if workers > len(dsts) { workers = len(dsts) }
    if workers < 1 { workers = 1 }

    format, headers := showRouteFormat(showAge, showLabel, showMUP, showSendMaxFiltered, showIdentifier)
    fmt.Printf(format, headers...)

    bufs := make([]bytes.Buffer, workers)
    chunk := (len(dsts) + workers - 1) / workers
    var wg sync.WaitGroup
    now := time.Now()
    for w := 0; w < workers; w++ {
        start, end := w*chunk, (w+1)*chunk
        if end > len(dsts) { end = len(dsts) }
        if start >= end { continue }
        wg.Add(1)
        go func(w, s, e int) {
            defer wg.Done()
            bw := bufio.NewWriterSize(&bufs[w], 1<<16)
            for _, d := range dsts[s:e] {
                for idx, p := range d.Paths {
                    args := makeShowRouteArgs(p, idx, now, showAge, showBest, showLabel, showMUP, showSendMaxFiltered, showIdentifier, false)
                    fmt.Fprintf(bw, format, args...)
                }
            }
            bw.Flush()
        }(w, start, end)
    }
    wg.Wait()

    out := bufio.NewWriterSize(os.Stdout, 1<<20)
    for i := range bufs { out.Write(bufs[i].Bytes()) }
    out.Flush()
}
```

Dispatch:

```go
if len(dsts) > 0 {
    if subOpts.Parallel != 0 {
        showRouteParallel(dsts, subOpts.Parallel, showAge, showBest, showLabel, showMUP, showSendMaxFiltered, showIdentifier)
    } else {
        showRoute(dsts, showAge, showBest, showLabel, showMUP, showSendMaxFiltered, showIdentifier)
    }
}
```

#### 3.2b JSON path: `emitJSONParallel`

Splits `rib` into N chunks; each worker emits comma-separated `"prefix":value` pairs into its own `bytes.Buffer` using `json.Marshal(apiutil.NewDestination(dst))`. Main wraps everything in `{...}` and joins chunks with `,`. Output byte-compatible with the serial `json.Marshal(map)` path (modulo map key order).

```go
func emitJSONParallel(rib []*api.Destination, workers int) error {
    if workers <= 0 { workers = runtime.NumCPU() }
    if workers > len(rib) { workers = len(rib) }
    if workers < 1 { workers = 1 }

    bufs := make([]bytes.Buffer, workers)
    chunk := (len(rib) + workers - 1) / workers
    var wg sync.WaitGroup
    for w := 0; w < workers; w++ {
        start, end := w*chunk, (w+1)*chunk
        if end > len(rib) { end = len(rib) }
        if start >= end { continue }
        wg.Add(1)
        go func(w, s, e int) {
            defer wg.Done()
            b := &bufs[w]
            for i, dst := range rib[s:e] {
                if i > 0 { b.WriteByte(',') }
                key, _ := json.Marshal(dst.Prefix)
                b.Write(key)
                b.WriteByte(':')
                val, _ := json.Marshal(apiutil.NewDestination(dst))
                b.Write(val)
            }
        }(w, start, end)
    }
    wg.Wait()

    out := bufio.NewWriterSize(os.Stdout, 1<<20)
    out.WriteByte('{')
    first := true
    for i := range bufs {
        if bufs[i].Len() == 0 { continue }
        if !first { out.WriteByte(',') }
        out.Write(bufs[i].Bytes())
        first = false
    }
    out.WriteByte('}')
    out.WriteByte('\n')
    return out.Flush()
}
```

Dispatch in `if globalOpts.Json { ... }`:

```go
if globalOpts.Json {
    if subOpts.Parallel != 0 {
        return emitJSONParallel(rib, subOpts.Parallel)
    }
    d := make(map[string]*apiutil.Destination)
    for _, dst := range rib {
        d[dst.Prefix] = apiutil.NewDestination(dst)
    }
    j, _ := json.Marshal(d)
    fmt.Println(string(j))
    return nil
}
```

**Effect with `-j --binary --parallel -1`:** 17.8s → 3.9s (4.6×). **Upstream candidate #2.** Text path (`--parallel` without `-j`) also helps but trades dynamic column alignment for fixed widths — recommend gating behind `--parallel` opt-in only.

### 3.3 `--stream` (text rendering during Recv loop)

Prints header before the Recv loop and renders each destination as it arrives. Uses `showRouteFormat` + `makeShowRouteArgs(..., updateWidths=false)`.

Add to `subOpts`:

```go
Stream bool `long:"stream" description:"render rows as they arrive (implies --unsorted; uses fixed-width columns)"`
```

In `showNeighborRib`, right after the `client.ListPath` call:

```go
streamRender := subOpts.Stream && !globalOpts.Json && validationTarget == "" && !enableFiltered
var streamFormat string
var streamHeaders []any
if streamRender {
    streamFormat, streamHeaders = showRouteFormat(showAge, showLabel, showMUP, showSendMaxFiltered, showIdentifier)
    fmt.Printf(streamFormat, streamHeaders...)
}
now := time.Now()
```

Inside the Recv loop:

```go
if streamRender {
    for idx, p := range r.Destination.Paths {
        fmt.Printf(streamFormat, makeShowRouteArgs(p, idx, now, showAge, showBest, showLabel, showMUP, showSendMaxFiltered, showIdentifier, false)...)
    }
    dests++
} else {
    rib = append(rib, r.Destination)
}
```

After the loop, if `streamRender` is true, return early (render is already done). Keep the original buffered rendering path for the non-streaming case.

**Effect:** No wall-time win (10.6s → 11.9s, slightly worse because in-proc work now serializes with Recv in one goroutine). Value: immediate output to terminal / pager. Document as UX-only, not a perf fix. Consider not upstreaming unless there's interactive-UX demand.

### 3.4 `--unsorted`

Skips the client-side `net.ParseCIDR` + sort in `showNeighborRib`'s post-stream branch. Replaces the leading `switch rf {...}` with a `switch { case subOpts.Unsorted: dsts = append(dsts, rib...) ; ... }`.

**Effect:** ~0.3s saved. Marginal. Probably not worth upstreaming alone. Useful paired with parallel text render, where sort semantics are broken anyway.

### 3.5 `--bench`

Prints the timing split to stderr. Useful for diagnosis. Consider:

- Reimplement as a debug-only flag, or
- Gate behind a build tag, or
- Drop before upstreaming.

Not user-facing value on its own.

## 4. `cmd/ribdump` — standalone reference client

Lives at `cmd/ribdump/main.go`. A single-file Go program that:

- Connects to gobgpd over gRPC.
- Calls `ListPath` with `EnableOnlyBinary=true`, `EnableNlriBinary=true`, `EnableAttributeBinary=true`.
- Streams destinations and writes output as it goes (no buffer-then-render).
- Flags: `-table {global|local|adj-in|adj-out}`, `-name <peer>`, `-v6`, `-attrs` (control: request proto attrs), `-nh` (print next-hop), `-rib` (full RIB-style TSV), `-all` (emit every path vs best-only), `-addr <host:port>`.
- Parses only the attributes it needs (NEXT_HOP / MP_REACH_NLRI / AS_PATH / ORIGIN / MULTI_EXIT_DISC) from `PattrsBinary` by reading `raw[1]` (attribute type byte) and calling `DecodeFromBytes` on matching attrs. Skips everything else entirely.
- Emits TSV: `prefix\tnexthop\tas_path\torigin\tmed\n`.

Achieves **3.66s** for 2.2M paths — the practical floor. Keep as `examples/ribdump/` or `contrib/ribdump/` if upstreaming; it's not a CLI replacement, it's a fast structured-export reference.

## 5. Results summary

| Invocation | Wall | vs baseline |
|---|---|---|
| `gobgp global rib` (baseline) | 11.5s | 1.00× |
| `gobgp -j global rib` | 17.8s | 0.65× |
| `gobgp global rib --binary` | 7.6s | **1.51×** |
| `gobgp global rib --binary --parallel -1` | ~4s (est.) | **~2.9×** |
| `gobgp -j global rib --binary` | 14.1s | 0.82× |
| `gobgp -j global rib --binary --parallel -1` | **3.9s** | **2.95×** |
| `ribdump -rib -all` | 3.66s | **3.14×** |

## 6. Reimplementation checklist (for a clean vanilla tree)

1. **Add `Binary` + `Parallel` fields** to `subOpts` in `cmd/gobgp/common.go`. Skip `Unsorted` / `Stream` / `Bench` unless you want the full set.
2. **Wire `Binary` through `ListPathRequest`** in `showNeighborRib` (only place that constructs `ListPathRequest` in the CLI — verify with `grep`).
3. **Refactor `makeShowRouteArgs`** to take `updateWidths bool` as its final parameter. Update the two existing call sites to pass `true`.
4. **Extract `showRouteFormat`** from `showRoute` — pure function returning `(format string, headers []any)`.
5. **Add `showRouteParallel`** next to `showRoute`; dispatch from the `len(dsts) > 0` branch based on `subOpts.Parallel`.
6. **Add `emitJSONParallel`** next to `showRouteParallel`; dispatch from the `if globalOpts.Json` branch.
7. **Register flags** on both `neighborCmd.PersistentFlags()` (in `newNeighborCmd`) and `ribCmd.PersistentFlags()` (in the function that builds `ribCmd` in `global.go`).
8. **Add imports:** `bufio`, `runtime`, `sync` to `cmd/gobgp/neighbor.go`.
9. **Sanity check** by comparing serial vs parallel JSON outputs via `python3 -c 'import json; ...'` to verify the byte-equivalent-modulo-key-order guarantee.

## 7. What was not worth pursuing

- **Goroutine-based streaming pipeline** (Recv in one goroutine, render in another). Modeled: best case ~4.5s on this RIB, but requires careful error-propagation and `grpc.WithInitialWindowSize` tuning; net gain marginal over `--binary --parallel`. Skip.
- **Server-side sort implementation.** Would let us drop `SortType` dead-forwarding, but the current no-op is harmless and any fix is a behavior change with back-compat implications for third-party consumers. Skip unless it becomes user-visible.
- **Caching pre-serialized attribute bytes** in `table.Path` alongside the native structs. Would make MRT dump + binary gRPC near-free but ~2× memory for the RIB. Cost too high for the benefit. Skip.
- **JSON Lines output mode.** Trivially parallelizable, but breaks the existing `{prefix: {...}}` contract. Not worth the format change.

## 8. Upstream recommendation

Propose a single PR with two flags + internal refactors:

- `--binary` (always-safe correctness-preserving perf win).
- `--parallel N` (both text and JSON paths, fixed-width columns for text mode documented).
- Supporting refactors: `makeShowRouteArgs` signature change, `showRouteFormat` extraction, `showRouteParallel` + `emitJSONParallel`.

Skip `--stream`, `--unsorted`, `--bench` from the upstream unless requested. Keep `cmd/ribdump/` as a separate `examples/` or `contrib/` contribution.
