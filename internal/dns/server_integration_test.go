package dns

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	mdns "github.com/miekg/dns"
)

// Read AXFR frames directly to check framing and SOA boundaries as well as the
// aggregate records. A transfer helper that hides message boundaries would not
// catch missing/superfluous SOAs or an oversized TCP frame.
func dnsAXFR(t *testing.T, s *Server, zone string) ([]mdns.RR, int) {
	t.Helper()
	conn, err := mdns.DialTimeout("tcp", s.cfg.ListenAddr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	q := new(mdns.Msg)
	q.SetAxfr(zone)
	if err := conn.WriteMsg(q); err != nil {
		t.Fatal(err)
	}
	var all []mdns.RR
	soaCount, frames := 0, 0
	for soaCount < 2 {
		r, err := conn.ReadMsg()
		if err != nil {
			t.Fatalf("AXFR frame %d: %v", frames, err)
		}
		frames++
		dnsWantCode(t, r, mdns.RcodeSuccess, true)
		if r.Id != q.Id || r.Truncated || len(r.Answer) == 0 || r.Len() > 65535 {
			t.Fatalf("invalid transfer frame: %s", r)
		}
		for i, rr := range r.Answer {
			if rr.Header().Rrtype == mdns.TypeSOA {
				soaCount++
				if soaCount == 1 && (frames != 1 || i != 0) || soaCount == 2 && i != len(r.Answer)-1 || soaCount > 2 {
					t.Fatalf("SOA outside transfer boundary in frame %d: %v", frames, rr)
				}
			}
			all = append(all, rr)
		}
	}
	if all[0].String() != all[len(all)-1].String() {
		t.Fatalf("AXFR opening/closing SOA differ: %v / %v", all[0], all[len(all)-1])
	}
	return all, frames
}

func TestAXFRUDPRefusedTCPWhitelistAndZoneBoundary(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cidrs []string
		allow bool
	}{
		{"empty whitelist", nil, false},
		{"nonmatching whitelist", []string{"192.0.2.0/24", "::1/128"}, false},
		{"loopback whitelist", []string{"127.0.0.1/32"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := dnsConfig()
			cfg.AXFRAllowedCIDRs = tc.cidrs
			fsm := dnsFSM(t)
			dnsRecord(t, fsm, "home", "A", 60, "10.250.0.4")
			s := dnsStart(t, cfg, fsm)
			dnsWantCode(t, dnsExchange(t, s, "udp", "turntf.", mdns.TypeAXFR), mdns.RcodeRefused, false)
			for _, name := range []string{"home.turntf.", "other.example.", "4.0.250.10.in-addr.arpa."} {
				dnsWantCode(t, dnsExchange(t, s, "tcp", name, mdns.TypeAXFR), mdns.RcodeRefused, false)
			}
			if !tc.allow {
				dnsWantCode(t, dnsExchange(t, s, "tcp", "turntf.", mdns.TypeAXFR), mdns.RcodeRefused, false)
				dnsEventually(t, func() bool { return s.Stats().AXFR["refused"] == 5 })
				return
			}
			for _, zone := range []string{"turntf.", "0.250.10.in-addr.arpa."} {
				all, frames := dnsAXFR(t, s, zone)
				if len(all) != 4 || frames != 1 {
					t.Fatalf("small zone transfer: records=%d frames=%d", len(all), frames)
				}
				for _, rr := range all {
					if !mdns.IsSubDomain(zone, rr.Header().Name) {
						t.Fatalf("AXFR leaked record from another zone: %v", rr)
					}
				}
			}
			dnsEventually(t, func() bool { stats := s.Stats(); return stats.AXFR["success"] == 2 && stats.AXFR["refused"] == 4 })
		})
	}
}

func TestAXFRLargeZoneCompleteSortedAndSplitAcrossTCPFrames(t *testing.T) {
	fsm := dnsFSM(t)
	expected := map[string]string{}
	const records = 160
	for i := 0; i < records; i++ {
		name := fmt.Sprintf("rr%03d", i)
		text := fmt.Sprintf("%03d-%s", i, strings.Repeat("x", 900))
		dnsRecord(t, fsm, name, "TXT", 60, text)
		expected[name+".turntf."] = text
	}
	dnsRecord(t, fsm, "home", "A", 60, "10.250.0.4")
	dnsRecord(t, fsm, "home", "AAAA", 60, "fd00::4")
	dnsRecord(t, fsm, "alias", "CNAME", 60, "home")
	dnsRecord(t, fsm, "_api._tcp", "SRV", 60, "1 2 8080 home")
	cfg := dnsConfig()
	cfg.AXFRAllowedCIDRs = []string{"127.0.0.0/8"}
	s := dnsStart(t, cfg, fsm)
	all, frames := dnsAXFR(t, s, "turntf.")
	if frames < 3 || len(all) != records+7 { // TXT + A/AAAA/CNAME/SRV/NS + two SOAs.
		t.Fatalf("incomplete or unfragmented transfer: %d records in %d frames", len(all), frames)
	}
	seen := map[string]bool{}
	previous := ""
	other := map[uint16]int{}
	for _, rr := range all[1 : len(all)-1] {
		if rr.Header().Ttl != 60 || rr.Header().Class != mdns.ClassINET || !mdns.IsSubDomain("turntf.", rr.Header().Name) {
			t.Fatalf("bad transferred record: %v", rr)
		}
		if previous > rr.String() {
			t.Fatalf("records out of deterministic order: %q > %q", previous, rr.String())
		}
		previous = rr.String()
		if txt, ok := rr.(*mdns.TXT); ok {
			name := txt.Hdr.Name
			if seen[name] || strings.Join(txt.Txt, "") != expected[name] {
				t.Fatalf("duplicate/corrupt/unexpected TXT %s", name)
			}
			seen[name] = true
		} else {
			other[rr.Header().Rrtype]++
		}
	}
	if len(seen) != len(expected) || !reflect.DeepEqual(other, map[uint16]int{mdns.TypeA: 1, mdns.TypeAAAA: 1, mdns.TypeCNAME: 1, mdns.TypeSRV: 1, mdns.TypeNS: 1}) {
		t.Fatalf("AXFR lost records: TXT=%d other=%v", len(seen), other)
	}
	soa := all[0].(*mdns.SOA)
	if soa.Serial != s.Stats().ZoneSerial["turntf."] {
		t.Fatal("AXFR serial differs from operations stats")
	}
}

func TestServerLifecycleAndBindFailureCleanup(t *testing.T) {
	t.Run("disabled and missing source", func(t *testing.T) {
		if _, err := NewServer(Config{Enabled: true}, nil); err == nil {
			t.Fatal("enabled server accepted a nil KV source")
		}
		s := dnsServer(t, Config{ListenAddr: "invalid"}, nil)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		if stats := s.Stats(); stats.Enabled || stats.QueriesTotal != 0 || len(stats.ZoneSerial) != 0 {
			t.Fatalf("disabled stats: %+v", stats)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal("Close is not idempotent:", err)
		}
		if err := s.Start(context.Background()); err == nil {
			t.Fatal("closed server restarted")
		}
	})
	t.Run("double start and released sockets", func(t *testing.T) {
		s := dnsStart(t, dnsConfig(), dnsFSM(t))
		if err := s.Start(context.Background()); err == nil {
			t.Fatal("double Start succeeded")
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Start(context.Background()); err == nil {
			t.Fatal("closed server restarted")
		}
		tcp, err := net.Listen("tcp", s.cfg.ListenAddr)
		if err != nil {
			t.Fatal("Close retained TCP socket:", err)
		}
		defer tcp.Close()
		udp, err := net.ListenPacket("udp", s.cfg.ListenAddr)
		if err != nil {
			t.Fatal("Close retained UDP socket:", err)
		}
		defer udp.Close()
	})
	t.Run("failed UDP bind releases TCP", func(t *testing.T) {
		cfg := dnsConfig()
		cfg.ListenAddr = dnsListenAddress(t)
		blocker, err := net.ListenPacket("udp", cfg.ListenAddr)
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close()
		s := dnsServer(t, cfg, dnsFSM(t))
		if err := s.Start(context.Background()); err == nil {
			t.Fatal("Start ignored occupied UDP socket")
		}
		tcp, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			t.Fatal("failed Start retained TCP socket:", err)
		}
		_ = tcp.Close()
		_ = blocker.Close()
		if err := s.Start(context.Background()); err != nil {
			t.Fatal("retry after bind failure:", err)
		}
	})
	t.Run("occupied TCP bind", func(t *testing.T) {
		cfg := dnsConfig()
		cfg.ListenAddr = dnsListenAddress(t)
		blocker, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close()
		s := dnsServer(t, cfg, dnsFSM(t))
		if err := s.Start(context.Background()); err == nil {
			t.Fatal("Start ignored occupied TCP socket")
		}
	})
}

func TestConcurrentQueriesKVChangesAndDetachedStats(t *testing.T) {
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "host", "A", 60, "10.250.0.4")
	dnsRecord(t, fsm, "*", "A", 60, "10.250.0.5")
	s := dnsStart(t, dnsConfig(), fsm)
	var group sync.WaitGroup
	errors := make(chan error, 8)
	const workers, queries = 6, 20
	for worker := 0; worker < workers; worker++ {
		group.Go(func() {
			proto := "udp"
			if worker%2 != 0 {
				proto = "tcp"
			}
			client := &mdns.Client{Net: proto, Timeout: 2 * time.Second}
			for i := 0; i < queries; i++ {
				q := new(mdns.Msg)
				q.SetQuestion(fmt.Sprintf("q%d-%d.turntf.", worker, i), mdns.TypeA)
				r, _, err := client.Exchange(q, s.cfg.ListenAddr)
				if err != nil {
					errors <- err
					return
				}
				if len(r.Answer) != 1 || r.Answer[0].Header().Name != q.Question[0].Name || r.Rcode != mdns.RcodeSuccess {
					errors <- fmt.Errorf("concurrent wildcard reply corrupted: %s", r)
					return
				}
				stats := s.Stats()
				// Stats must return maps/slices detached from live counters.
				stats.ZoneSerial["turntf."] = 0
				stats.AXFR["success"] = 999
				stats.Notify["success"] = 999
				if len(stats.Queries) != 0 {
					stats.Queries[0].Total = 999
				}
			}
		})
	}
	for i := 0; i < queries; i++ {
		dnsRecord(t, fsm, "host", "A", 60, fmt.Sprintf("10.250.0.%d", 10+i))
	}
	group.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
	dnsEventually(t, func() bool { return s.Stats().QueriesTotal == workers*queries })
	stats := s.Stats()
	if stats.ZoneSerial["turntf."] == 0 || stats.AXFRTotal != 0 || stats.NotifyTotal != 0 {
		t.Fatalf("Stats exposed live state: %+v", stats)
	}
	if len(stats.Queries) != 2 || stats.Queries[0].QType != "A" || stats.Queries[0].RCode != "NOERROR" || stats.Queries[0].Proto != "tcp" || stats.Queries[1].Proto != "udp" || stats.Queries[0].Total != workers/2*queries || stats.Queries[1].Total != workers/2*queries {
		t.Fatalf("incorrect query metrics: %+v", stats.Queries)
	}
}

func TestCNAMEEightHopBoundary(t *testing.T) {
	fsm := dnsFSM(t)
	for i := 0; i < 8; i++ {
		dnsRecord(t, fsm, fmt.Sprintf("hop%d", i), "CNAME", 60, fmt.Sprintf("hop%d", i+1))
	}
	dnsRecord(t, fsm, "hop8", "A", 60, "10.250.0.8")
	s := dnsStart(t, dnsConfig(), fsm)
	for _, proto := range []string{"udp", "tcp"} {
		t.Run(proto, func(t *testing.T) {
			r := dnsExchange(t, s, proto, "hop0.turntf.", mdns.TypeA)
			dnsWantCode(t, r, mdns.RcodeSuccess, true)
			if len(r.Answer) != 9 || r.Answer[8].Header().Rrtype != mdns.TypeA {
				t.Fatalf("eight CNAME hops must include the terminal A: %s", r)
			}
		})
	}
}
