package dns

import (
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"

	mdns "github.com/miekg/dns"
)

func TestAuthoritativeUDPAndTCPAllRRTypes(t *testing.T) {
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "home", "A", 21, "10.250.0.4")
	dnsRecord(t, fsm, "home", "AAAA", 22, "fd00::4")
	dnsRecord(t, fsm, "alias", "CNAME", 23, "home")
	dnsRecord(t, fsm, "text", "TXT", 24, strings.Repeat("x", 300))
	dnsRecord(t, fsm, "_api._tcp", "SRV", 25, "10 5 8080 home")
	dnsRecord(t, fsm, "@", "NS", 26, "ns2")
	s := dnsStart(t, dnsConfig(), fsm)
	for _, proto := range []string{"udp", "tcp"} {
		t.Run(proto, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				kind uint16
				want string
			}{
				{"HoMe.TuRnTf.", mdns.TypeA, "home.turntf.\t21\tIN\tA\t10.250.0.4"},
				{"home.turntf.", mdns.TypeAAAA, "home.turntf.\t22\tIN\tAAAA\tfd00::4"},
				{"alias.turntf.", mdns.TypeCNAME, "alias.turntf.\t23\tIN\tCNAME\thome.turntf."},
				{"_api._tcp.turntf.", mdns.TypeSRV, "_api._tcp.turntf.\t25\tIN\tSRV\t10 5 8080 home.turntf."},
				{"4.0.250.10.in-addr.arpa.", mdns.TypePTR, "4.0.250.10.in-addr.arpa.\t21\tIN\tPTR\thome.turntf."},
				{"turntf.", mdns.TypeNS, "turntf.\t26\tIN\tNS\tns2.turntf."},
			} {
				t.Run(mdns.TypeToString[tc.kind], func(t *testing.T) {
					r := dnsExchange(t, s, proto, tc.name, tc.kind)
					dnsWantCode(t, r, mdns.RcodeSuccess, true)
					if len(r.Answer) != 1 || r.Answer[0].String() != tc.want || len(r.Ns) != 0 || r.Truncated {
						t.Fatalf("want %q, got %s", tc.want, r)
					}
				})
			}
			r := dnsExchange(t, s, proto, "text.turntf.", mdns.TypeTXT)
			dnsWantCode(t, r, mdns.RcodeSuccess, true)
			if len(r.Answer) != 1 {
				t.Fatalf("TXT answer: %s", r)
			}
			txt, ok := r.Answer[0].(*mdns.TXT)
			if !ok || len(txt.Txt) != 2 || len(txt.Txt[0]) != 255 || len(txt.Txt[1]) != 45 || strings.Join(txt.Txt, "") != strings.Repeat("x", 300) {
				t.Fatalf("TXT segmentation lost data: %v", r.Answer)
			}
			for _, zone := range []string{"turntf.", "0.250.10.in-addr.arpa."} {
				r := dnsExchange(t, s, proto, zone, mdns.TypeSOA)
				dnsWantCode(t, r, mdns.RcodeSuccess, true)
				if len(r.Answer) != 1 || len(r.Ns) != 0 {
					t.Fatalf("SOA answer: %s", r)
				}
				soa, ok := r.Answer[0].(*mdns.SOA)
				if !ok || soa.Hdr.Name != zone || soa.Serial == 0 || soa.Ns != "ns1.turntf." || soa.Mbox != "hostmaster.turntf." {
					t.Fatalf("bad SOA: %v", r.Answer)
				}
			}
			any := dnsExchange(t, s, proto, "home.turntf.", mdns.TypeANY)
			if len(any.Answer) != 2 || !hasType(any.Answer, mdns.TypeA) || !hasType(any.Answer, mdns.TypeAAAA) {
				t.Fatalf("ANY omitted types: %s", any)
			}
			apex := dnsExchange(t, s, proto, "turntf.", mdns.TypeANY)
			if len(apex.Answer) != 2 || !hasType(apex.Answer, mdns.TypeSOA) || !hasType(apex.Answer, mdns.TypeNS) {
				t.Fatalf("apex ANY omitted generated SOA: %s", apex)
			}
		})
	}
	stats := s.Stats()
	if !stats.Enabled || stats.ListenAddr != s.cfg.ListenAddr || stats.StaticRecords != 7 || stats.DynamicRecords != 0 || len(stats.ZoneSerial) != 2 {
		t.Fatalf("incorrect stats: %+v", stats)
	}
}

func TestNegativeAnswersEmptyNonTerminalsAndClosestEncloser(t *testing.T) {
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "host", "A", 60, "10.250.0.1")
	dnsRecord(t, fsm, "leaf.branch", "TXT", 60, "creates empty branch")
	dnsRecord(t, fsm, "*", "A", 60, "10.250.0.2")
	dnsRecord(t, fsm, "*.wild", "A", 60, "10.250.0.3")
	dnsRecord(t, fsm, "leaf.deep.wild", "TXT", 60, "closer empty non-terminal blocks wildcard")
	dnsRecord(t, fsm, "exact.wild", "TXT", 60, "exact owner blocks wildcard")
	s := dnsStart(t, dnsConfig(), fsm)
	for _, proto := range []string{"udp", "tcp"} {
		t.Run(proto, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				kind uint16
				code int
			}{
				{"host.turntf.", mdns.TypeAAAA, mdns.RcodeSuccess},
				{"branch.turntf.", mdns.TypeA, mdns.RcodeSuccess},
				{"deep.wild.turntf.", mdns.TypeA, mdns.RcodeSuccess},
				{"exact.wild.turntf.", mdns.TypeA, mdns.RcodeSuccess},
				{"new.wild.turntf.", mdns.TypeAAAA, mdns.RcodeSuccess},
				{"absent.branch.turntf.", mdns.TypeA, mdns.RcodeNameError},
				{"absent.deep.wild.turntf.", mdns.TypeA, mdns.RcodeNameError},
				{"absent.exact.wild.turntf.", mdns.TypeA, mdns.RcodeNameError},
			} {
				t.Run(tc.name+"/"+mdns.TypeToString[tc.kind], func(t *testing.T) {
					dnsWantNegative(t, dnsExchange(t, s, proto, tc.name, tc.kind), tc.code, "turntf.")
				})
			}
			for _, tc := range []struct{ name, ip string }{
				{"new.turntf.", "10.250.0.2"},
				{"multi.label.turntf.", "10.250.0.2"},
				{"new.wild.turntf.", "10.250.0.3"},
				{"multi.label.wild.turntf.", "10.250.0.3"},
			} {
				r := dnsExchange(t, s, proto, tc.name, mdns.TypeA)
				dnsWantA(t, r, tc.ip)
				if r.Answer[0].Header().Name != tc.name {
					t.Fatalf("wildcard owner was not synthesized: %s", r)
				}
			}
			dnsWantCode(t, dnsExchange(t, s, proto, "outside.example.", mdns.TypeA), mdns.RcodeRefused, false)
			dnsWantNegative(t, dnsExchange(t, s, proto, "99.0.250.10.in-addr.arpa.", mdns.TypePTR), mdns.RcodeNameError, "0.250.10.in-addr.arpa.")
		})
	}
	// Wildcard synthesis must copy records rather than rename snapshot entries.
	z := s.snapshot.Load().zones["turntf."]
	if z.records["*.wild.turntf."][0].Header().Name != "*.wild.turntf." {
		t.Fatal("wildcard queries mutated cached owner")
	}
}

func TestCNAMEChainsLoopsAndAuthorityBoundary(t *testing.T) {
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "target", "A", 60, "10.250.0.4")
	dnsRecord(t, fsm, "first", "CNAME", 60, "second")
	dnsRecord(t, fsm, "second", "CNAME", 60, "target")
	dnsRecord(t, fsm, "self", "CNAME", 60, "self")
	dnsRecord(t, fsm, "loop1", "CNAME", 60, "loop2")
	dnsRecord(t, fsm, "loop2", "CNAME", 60, "loop1")
	dnsRecord(t, fsm, "external", "CNAME", 60, "example.org.")
	dnsRecord(t, fsm, "dangling", "CNAME", 60, "missing")
	dnsRecord(t, fsm, "nodata", "CNAME", 60, "target")
	for n := 0; n < 9; n++ {
		dest := "target"
		if n < 8 {
			dest = fmt.Sprintf("chain%d", n+1)
		}
		dnsRecord(t, fsm, fmt.Sprintf("chain%d", n), "CNAME", 60, dest)
	}
	s := dnsStart(t, dnsConfig(), fsm)
	for _, proto := range []string{"udp", "tcp"} {
		t.Run(proto, func(t *testing.T) {
			r := dnsExchange(t, s, proto, "first.turntf.", mdns.TypeA)
			dnsWantCode(t, r, mdns.RcodeSuccess, true)
			want := []string{"first.turntf.\t60\tIN\tCNAME\tsecond.turntf.", "second.turntf.\t60\tIN\tCNAME\ttarget.turntf.", "target.turntf.\t60\tIN\tA\t10.250.0.4"}
			if !reflect.DeepEqual(rrStrings(r.Answer), want) {
				t.Fatalf("chain order/content: %v", r.Answer)
			}
			for _, kind := range []uint16{mdns.TypeCNAME, mdns.TypeANY} {
				r := dnsExchange(t, s, proto, "first.turntf.", kind)
				if r.Rcode != mdns.RcodeSuccess || len(r.Answer) != 1 || r.Answer[0].Header().Rrtype != mdns.TypeCNAME {
					t.Fatalf("explicit CNAME/ANY followed chain: %s", r)
				}
			}
			for _, name := range []string{"self", "loop1", "chain0"} {
				r := dnsExchange(t, s, proto, name+".turntf.", mdns.TypeA)
				dnsWantCode(t, r, mdns.RcodeServerFailure, true)
				if len(r.Answer) != 0 {
					t.Fatalf("loop/depth failure leaked partial answer: %s", r)
				}
			}
			// Seven aliases plus the terminal A fit within the traversal budget.
			r = dnsExchange(t, s, proto, "chain2.turntf.", mdns.TypeA)
			if r.Rcode != mdns.RcodeSuccess || len(r.Answer) != 8 || r.Answer[7].Header().Rrtype != mdns.TypeA {
				t.Fatalf("valid long chain failed: %s", r)
			}
			r = dnsExchange(t, s, proto, "external.turntf.", mdns.TypeA)
			if r.Rcode != mdns.RcodeSuccess || len(r.Answer) != 1 || len(r.Ns) != 0 {
				t.Fatalf("external CNAME should stop at authority boundary: %s", r)
			}
			for _, tc := range []struct {
				name string
				kind uint16
				code int
			}{
				{"dangling.turntf.", mdns.TypeA, mdns.RcodeNameError},
				{"nodata.turntf.", mdns.TypeAAAA, mdns.RcodeSuccess},
			} {
				r := dnsExchange(t, s, proto, tc.name, tc.kind)
				dnsWantCode(t, r, tc.code, true)
				if len(r.Answer) != 1 || r.Answer[0].Header().Rrtype != mdns.TypeCNAME || len(r.Ns) != 1 || r.Ns[0].Header().Rrtype != mdns.TypeSOA {
					t.Fatalf("CNAME negative target: %s", r)
				}
			}
		})
	}
}

func TestEDNSUDPTruncationAndTCPFullAnswer(t *testing.T) {
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "medium", "TXT", 60, strings.Repeat("m", 900))
	values := make([]string, 35)
	for i := range values {
		values[i] = fmt.Sprintf("%03d-%s", i, strings.Repeat("x", 220))
	}
	dnsRecord(t, fsm, "large", "TXT", 60, values...)
	s := dnsStart(t, dnsConfig(), fsm)
	for _, tc := range []struct {
		name      string
		size      uint16
		wantSize  int
		truncated bool
	}{
		{"medium", 0, 512, true},
		{"medium", 128, 512, true},
		{"medium", 1232, 1232, false},
		{"large", 1232, 1232, true},
		{"large", 4096, 4096, true},
		{"large", 65535, 4096, true},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.name, tc.size), func(t *testing.T) {
			q := new(mdns.Msg)
			q.SetQuestion(tc.name+".turntf.", mdns.TypeTXT)
			if tc.size != 0 {
				q.SetEdns0(tc.size, false)
			}
			r, wireSize := dnsUDPDatagram(t, s, q)
			dnsWantCode(t, r, mdns.RcodeSuccess, true)
			if wireSize > tc.wantSize || r.Truncated != tc.truncated {
				t.Fatalf("size=%d TC=%v, want <=%d TC=%v", wireSize, r.Truncated, tc.wantSize, tc.truncated)
			}
			opt := r.IsEdns0()
			if tc.size == 0 && opt != nil || tc.size != 0 && (opt == nil || int(opt.UDPSize()) != tc.wantSize) {
				t.Fatalf("wrong EDNS negotiation: %s", r)
			}
		})
	}
	r := dnsExchange(t, s, "tcp", "large.turntf.", mdns.TypeTXT)
	if r.Truncated || len(r.Answer) != len(values) || r.Len() <= 4096 {
		t.Fatalf("TCP did not return the full RRset: count=%d len=%d TC=%v", len(r.Answer), r.Len(), r.Truncated)
	}
	for i, rr := range r.Answer {
		if got := strings.Join(rr.(*mdns.TXT).Txt, ""); got != values[i] {
			t.Fatalf("TCP TXT %d corrupted: %q", i, got)
		}
	}
}

func TestRequestValidationOverBothTransports(t *testing.T) {
	s := dnsStart(t, dnsConfig(), dnsFSM(t))
	for _, proto := range []string{"udp", "tcp"} {
		for _, tc := range []struct {
			name string
			edit func(*mdns.Msg)
			code int
		}{
			{"unsupported opcode", func(q *mdns.Msg) { q.Opcode = mdns.OpcodeNotify }, mdns.RcodeNotImplemented},
			{"non IN class", func(q *mdns.Msg) { q.Question[0].Qclass = mdns.ClassCHAOS }, mdns.RcodeRefused},
			{"IXFR unsupported", func(q *mdns.Msg) { q.Question[0].Qtype = mdns.TypeIXFR }, mdns.RcodeRefused},
		} {
			t.Run(proto+"/"+tc.name, func(t *testing.T) {
				q := new(mdns.Msg)
				q.SetQuestion("turntf.", mdns.TypeSOA)
				tc.edit(q)
				dnsWantCode(t, dnsExchangeMsg(t, s, proto, q), tc.code, false)
			})
		}
	}
}

// The transport library rejects malformed question counts before dispatch.
// Exercise the handler's own validation directly, without weakening the real
// UDP/TCP tests or changing the production accept function.
type dnsCaptureWriter struct{ message *mdns.Msg }

func (*dnsCaptureWriter) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5353}
}
func (*dnsCaptureWriter) RemoteAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}
}
func (w *dnsCaptureWriter) WriteMsg(msg *mdns.Msg) error {
	w.message = msg.Copy()
	return nil
}
func (*dnsCaptureWriter) Write([]byte) (int, error) { panic("unexpected raw DNS write") }
func (*dnsCaptureWriter) Close() error              { return nil }
func (*dnsCaptureWriter) TsigStatus() error         { return nil }
func (*dnsCaptureWriter) TsigTimersOnly(bool)       {}
func (*dnsCaptureWriter) Hijack()                   {}

func TestServeDNSDirectValidationAndBoundedQueryLabels(t *testing.T) {
	s := dnsServer(t, dnsConfig(), dnsFSM(t))
	for _, questions := range [][]mdns.Question{nil, {
		{Name: "turntf.", Qtype: mdns.TypeA, Qclass: mdns.ClassINET},
		{Name: "turntf.", Qtype: mdns.TypeAAAA, Qclass: mdns.ClassINET},
	}} {
		q := &mdns.Msg{Question: questions}
		writer := new(dnsCaptureWriter)
		s.ServeDNS(writer, q)
		if writer.message == nil {
			t.Fatal("handler did not reply")
		}
		dnsWantCode(t, writer.message, mdns.RcodeFormatError, false)
	}
	for kind := uint16(60000); kind < 60010; kind++ {
		q := new(mdns.Msg)
		q.SetQuestion("turntf.", kind)
		writer := new(dnsCaptureWriter)
		s.ServeDNS(writer, q)
		dnsWantNegative(t, writer.message, mdns.RcodeSuccess, "turntf.")
	}
	stats := s.Stats()
	unknown := 0
	for _, counter := range stats.Queries {
		if counter.QType == "OTHER" && counter.RCode == "NOERROR" && counter.Proto == "udp" {
			unknown++
			if counter.Total != 10 {
				t.Fatalf("unknown wire types not aggregated: %+v", counter)
			}
		}
	}
	if unknown != 1 || stats.QueriesTotal != 12 {
		t.Fatalf("unexpected bounded query metrics: %+v", stats)
	}
	disabled := dnsServer(t, Config{}, nil)
	q := new(mdns.Msg)
	q.SetQuestion("turntf.", mdns.TypeA)
	writer := new(dnsCaptureWriter)
	disabled.ServeDNS(writer, q)
	dnsWantCode(t, writer.message, mdns.RcodeRefused, false)
}
