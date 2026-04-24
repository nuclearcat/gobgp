package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	api "github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50051", "gobgpd gRPC address")
	v6 := flag.Bool("v6", false, "dump IPv6 unicast instead of IPv4")
	withAttrs := flag.Bool("attrs", false, "also request attributes (proto form) — slower; default is binary-only")
	nh := flag.Bool("nh", false, "also print next-hop (parsed from binary attrs)")
	ribMode := flag.Bool("rib", false, "full RIB-style output: prefix nexthop as_path origin med (best path only), TAB-separated")
	allPaths := flag.Bool("all", false, "with -rib, emit every path per destination instead of best-only")
	table := flag.String("table", "global", "table: global | local | adj-in | adj-out")
	name := flag.String("name", "", "peer name/address (required for local/adj-in/adj-out)")
	flag.Parse()

	var tt api.TableType
	switch *table {
	case "global":
		tt = api.TableType_TABLE_TYPE_GLOBAL
	case "local":
		tt = api.TableType_TABLE_TYPE_LOCAL
	case "adj-in":
		tt = api.TableType_TABLE_TYPE_ADJ_IN
	case "adj-out":
		tt = api.TableType_TABLE_TYPE_ADJ_OUT
	default:
		log.Fatalf("unknown -table %q", *table)
	}
	if tt != api.TableType_TABLE_TYPE_GLOBAL && *name == "" {
		log.Fatalf("-name is required for table=%s", *table)
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(1<<30)))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	c := api.NewGoBgpServiceClient(conn)

	family := &api.Family{Afi: api.Family_AFI_IP, Safi: api.Family_SAFI_UNICAST}
	if *v6 {
		family.Afi = api.Family_AFI_IP6
	}

	req := &api.ListPathRequest{
		TableType:             tt,
		Name:                  *name,
		Family:                family,
		EnableOnlyBinary:      !*withAttrs,
		EnableNlriBinary:      !*withAttrs,
		EnableAttributeBinary: !*withAttrs,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	t0 := time.Now()
	stream, err := c.ListPath(ctx, req)
	if err != nil {
		log.Fatal(err)
	}

	w := bufio.NewWriterSize(os.Stdout, 1<<20)
	defer w.Flush()

	var dests, paths int
	var t1, t2 time.Time
	var recvDur, procDur time.Duration
	for {
		tRecvStart := time.Now()
		r, err := stream.Recv()
		tRecvEnd := time.Now()
		recvDur += tRecvEnd.Sub(tRecvStart)
		if err == io.EOF {
			t2 = tRecvEnd
			break
		}
		if err != nil {
			log.Fatal(err)
		}
		if t1.IsZero() {
			t1 = tRecvEnd
		}
		d := r.GetDestination()
		if d == nil {
			procDur += time.Since(tRecvEnd)
			continue
		}
		dests++
		paths += len(d.Paths)

		switch {
		case *ribMode:
			if len(d.Paths) == 0 {
				continue
			}
			emit := d.Paths[:1]
			if *allPaths {
				emit = d.Paths
			}
			for _, p := range emit {
				f := extractRibFields(p)
				w.WriteString(d.Prefix)
				w.WriteByte('\t')
				w.WriteString(f.nexthop)
				w.WriteByte('\t')
				w.WriteString(f.asPath)
				w.WriteByte('\t')
				w.WriteString(f.origin)
				w.WriteByte('\t')
				w.WriteString(f.med)
				w.WriteByte('\n')
			}
		case *nh:
			w.WriteString(d.Prefix)
			if len(d.Paths) > 0 {
				w.WriteByte('\t')
				w.WriteString(extractNextHop(d.Paths[0]))
			}
			w.WriteByte('\n')
		default:
			w.WriteString(d.Prefix)
			w.WriteByte('\n')
		}
		procDur += time.Since(tRecvEnd)
	}
	w.Flush()
	t3 := time.Now()
	fmt.Fprintf(os.Stderr,
		"dests=%d paths=%d ttfb=%s in-recv=%s in-proc=%s post-stream=%s total=%s\n",
		dests, paths,
		t1.Sub(t0), // time to first response
		recvDur,    // cumulative time blocked in stream.Recv()  — server+wire bound
		procDur,    // cumulative time between Recv returns    — client-processing bound
		t3.Sub(t2), // after EOF (flush, final format)         — usually ~0
		t3.Sub(t0), // full wall
	)
}

type ribFields struct {
	nexthop string
	asPath  string
	origin  string
	med     string
}

// extractRibFields walks the path's binary attrs once, decoding only the
// attributes needed for a RIB-style line. All other attributes are ignored.
func extractRibFields(p *api.Path) ribFields {
	var f ribFields
	for _, raw := range p.PattrsBinary {
		if len(raw) < 2 {
			continue
		}
		switch bgp.BGPAttrType(raw[1]) {
		case bgp.BGP_ATTR_TYPE_NEXT_HOP:
			if f.nexthop != "" {
				continue
			}
			a := &bgp.PathAttributeNextHop{}
			if err := a.DecodeFromBytes(raw); err == nil {
				f.nexthop = a.Value.String()
			}
		case bgp.BGP_ATTR_TYPE_MP_REACH_NLRI:
			if f.nexthop != "" {
				continue
			}
			a := &bgp.PathAttributeMpReachNLRI{}
			if err := a.DecodeFromBytes(raw); err == nil {
				f.nexthop = a.Nexthop.String()
			}
		case bgp.BGP_ATTR_TYPE_AS_PATH:
			a := &bgp.PathAttributeAsPath{}
			if err := a.DecodeFromBytes(raw); err == nil {
				f.asPath = formatAsPath(a)
			}
		case bgp.BGP_ATTR_TYPE_ORIGIN:
			a := &bgp.PathAttributeOrigin{}
			if err := a.DecodeFromBytes(raw); err == nil {
				switch a.Value {
				case 0:
					f.origin = "i"
				case 1:
					f.origin = "e"
				case 2:
					f.origin = "?"
				default:
					f.origin = strconv.Itoa(int(a.Value))
				}
			}
		case bgp.BGP_ATTR_TYPE_MULTI_EXIT_DISC:
			a := &bgp.PathAttributeMultiExitDisc{}
			if err := a.DecodeFromBytes(raw); err == nil {
				f.med = strconv.FormatUint(uint64(a.Value), 10)
			}
		}
	}
	return f
}

// formatAsPath emits the AS list as space-separated ASNs, dropping segment
// decoration. For AS_SET segments, the ASNs are enclosed in {}.
func formatAsPath(a *bgp.PathAttributeAsPath) string {
	var b strings.Builder
	first := true
	for _, seg := range a.Value {
		asns := seg.GetAS()
		isSet := seg.GetType() == bgp.BGP_ASPATH_ATTR_TYPE_SET
		if isSet {
			if !first {
				b.WriteByte(' ')
			}
			b.WriteByte('{')
			for i, as := range asns {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(strconv.FormatUint(uint64(as), 10))
			}
			b.WriteByte('}')
			first = false
			continue
		}
		for _, as := range asns {
			if !first {
				b.WriteByte(' ')
			}
			b.WriteString(strconv.FormatUint(uint64(as), 10))
			first = false
		}
	}
	return b.String()
}

// extractNextHop decodes only the NEXT_HOP (type 3) or MP_REACH_NLRI (type 14)
// attribute from the path's binary attrs, skipping all others. Returns "" if
// neither is present or decode fails.
func extractNextHop(p *api.Path) string {
	for _, raw := range p.PattrsBinary {
		if len(raw) < 2 {
			continue
		}
		switch bgp.BGPAttrType(raw[1]) {
		case bgp.BGP_ATTR_TYPE_NEXT_HOP:
			a := &bgp.PathAttributeNextHop{}
			if err := a.DecodeFromBytes(raw); err == nil {
				return a.Value.String()
			}
		case bgp.BGP_ATTR_TYPE_MP_REACH_NLRI:
			a := &bgp.PathAttributeMpReachNLRI{}
			if err := a.DecodeFromBytes(raw); err == nil {
				return a.Nexthop.String()
			}
		}
	}
	return ""
}
