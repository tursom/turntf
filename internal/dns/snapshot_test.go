package dns

import (
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	mdns "github.com/miekg/dns"
	"github.com/tursom/turntf/internal/kv"
)

func TestParseRecordsAllTypesAndWireRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		kind   string
		values []string
		want   []string
	}{
		{"A", []string{"10.250.0.4", "10.250.0.5"}, []string{"host.turntf.\t17\tIN\tA\t10.250.0.4", "host.turntf.\t17\tIN\tA\t10.250.0.5"}},
		{"AAAA", []string{"fd00::1"}, []string{"host.turntf.\t17\tIN\tAAAA\tfd00::1"}},
		{"CNAME", []string{" TaRgEt "}, []string{"host.turntf.\t17\tIN\tCNAME\ttarget.turntf."}},
		{"NS", []string{"ns2", "NS.EXAMPLE."}, []string{"host.turntf.\t17\tIN\tNS\tns2.turntf.", "host.turntf.\t17\tIN\tNS\tns.example."}},
		{"PTR", []string{"home"}, []string{"host.turntf.\t17\tIN\tPTR\thome.turntf."}},
		{"SRV", []string{"10 5 8080 Home", "0 0 0 ."}, []string{"host.turntf.\t17\tIN\tSRV\t10 5 8080 home.turntf.", "host.turntf.\t17\tIN\tSRV\t0 0 0 ."}},
		{"TXT", []string{"a \"quoted\" \\ value", ""}, nil},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			rrs, err := parseRecords("host.turntf.", tc.kind, dnsJSON(t, map[string]any{"ttl": 17, "values": tc.values}), "turntf.", 60)
			if err != nil || len(rrs) != len(tc.values) {
				t.Fatalf("parse: %v, %v", rrs, err)
			}
			for i, rr := range rrs {
				if rr.Header().Ttl != 17 || rr.Header().Class != mdns.ClassINET || rr.Header().Rrtype != mdns.StringToType[tc.kind] {
					t.Fatalf("bad header: %v", rr)
				}
				if tc.want != nil && rr.String() != tc.want[i] {
					t.Errorf("got %q, want %q", rr.String(), tc.want[i])
				}
			}
			message := &mdns.Msg{Answer: rrs}
			wire, err := message.Pack()
			if err != nil {
				t.Fatal(err)
			}
			decoded := new(mdns.Msg)
			if err := decoded.Unpack(wire); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(rrStrings(decoded.Answer), rrStrings(rrs)) {
				t.Fatalf("wire round trip changed RRset: %v -> %v", rrs, decoded.Answer)
			}
		})
	}
	for _, size := range []int{0, 255, 256, 510, 511} {
		t.Run(fmt.Sprintf("TXT/%d", size), func(t *testing.T) {
			value := strings.Repeat("x", size)
			rrs, err := parseRecords("txt.turntf.", "TXT", dnsJSON(t, map[string]any{"values": []string{value}}), "turntf.", 73)
			if err != nil {
				t.Fatal(err)
			}
			txt := rrs[0].(*mdns.TXT)
			if txt.Hdr.Ttl != 73 || strings.Join(txt.Txt, "") != value {
				t.Fatalf("TXT lost data or default TTL: %v", txt)
			}
			for _, chunk := range txt.Txt {
				if len(chunk) > 255 {
					t.Fatalf("oversized character-string: %d", len(chunk))
				}
			}
			if size > 255 && len(txt.Txt) != (size+254)/255 {
				t.Fatalf("wrong chunk count: %d", len(txt.Txt))
			}
		})
	}
}

func TestParseRecordsRejectsInvalidWholeRRset(t *testing.T) {
	for _, tc := range []struct {
		name, kind, raw string
	}{
		{"malformed JSON", "A", "{"},
		{"empty set", "A", `{"values":[]}`},
		{"null", "A", `null`},
		{"bad value type", "A", `{"values":[123]}`},
		{"IPv6 in A", "A", `{"values":["::1"]}`},
		{"IPv4 in AAAA", "AAAA", `{"values":["127.0.0.1"]}`},
		{"partial invalid set", "A", `{"values":["10.0.0.1","invalid"]}`},
		{"CIDR in static A", "A", `{"values":["10.0.0.1/32"]}`},
		{"multiple CNAME", "CNAME", `{"values":["a","b"]}`},
		{"invalid CNAME target", "CNAME", `{"values":["a..b"]}`},
		{"invalid NS target", "NS", `{"values":["bad target"]}`},
		{"invalid PTR target", "PTR", `{"values":["*.turntf."]}`},
		{"short SRV", "SRV", `{"values":["1 2 target"]}`},
		{"negative SRV", "SRV", `{"values":["-1 2 3 target"]}`},
		{"overflow SRV", "SRV", `{"values":["1 2 65536 target"]}`},
		{"invalid SRV target", "SRV", `{"values":["1 2 3 bad..target"]}`},
		{"unsupported MX", "MX", `{"values":["10 mail"]}`},
		{"SOA uses metadata", "SOA", `{"values":["ns hostmaster 1 2 3 4 5"]}`},
		{"oversized wire record", "TXT", string(dnsJSON(t, map[string]any{"values": []string{strings.Repeat("x", 61000)}}))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rrs, err := parseRecords("host.turntf.", tc.kind, []byte(tc.raw), "turntf.", 60)
			if err == nil || len(rrs) != 0 {
				t.Fatalf("expected atomic rejection, got %v, %v", rrs, err)
			}
		})
	}
}

func rrStrings(rrs []mdns.RR) []string {
	result := make([]string, len(rrs))
	for i, rr := range rrs {
		result[i] = rr.String()
	}
	return result
}

func TestCompileStaticMetadataInvalidIsolationAndPTRPriority(t *testing.T) {
	fsm := dnsFSM(t)
	dnsPut(t, fsm, "dns", " ZONES/TURNTF/SOA ", map[string]any{
		"ns": "NS2", "mbox": "Admin", "default_ttl": 99,
		"refresh": 123, "retry": 45, "expire": 6789, "minimum": 7,
	})
	dnsPut(t, fsm, "dns", " ZONES/TURNTF/RECORDS/HOME/a ", map[string]any{"values": []string{"10.250.0.4"}})
	dnsRecord(t, fsm, "second", "A", 12, "10.250.0.4")
	dnsRecord(t, fsm, "*.wild", "A", 12, "10.250.0.5")
	dnsRecord(t, fsm, "alias", "CNAME", 0, "home")
	dnsRecord(t, fsm, "alias", "TXT", 0, "must not coexist")
	dnsRecord(t, fsm, "@", "CNAME", 0, "outside.example.")
	dnsPut(t, fsm, "dns", "zones/0.250.10.in-addr.arpa/records/4/PTR", map[string]any{"ttl": 23, "values": []string{"explicit.turntf."}})
	for key, raw := range map[string]string{
		"zones/turntf/records/bad-json/A":   "{",
		"zones/turntf/records/bad-ip/A":     `{"values":["10.250.0.7","bad"]}`,
		"zones/turntf/records/bad-type/MX":  `{"values":["10 home"]}`,
		"zones/turntf/records/bad/key/A":    `{"values":["10.250.0.8"]}`,
		"zones/turntf/records/a.*.bad/A":    `{"values":["10.250.0.8"]}`,
		"zones/turntf/records/bad..owner/A": `{"values":["10.250.0.8"]}`,
		"zones/other/records/foreign/A":     `{"values":["10.250.0.8"]}`,
	} {
		dnsApply(t, fsm, kv.Command{Op: "put", Database: "dns", Key: key, Value: []byte(raw)})
	}
	s := dnsServer(t, dnsConfig(), fsm)
	snap := s.compile(fsm.State(), time.Now())
	z := snap.zones["turntf."]
	soa := z.soa
	if soa.Ns != "ns2.turntf." || soa.Mbox != "admin.turntf." || soa.Hdr.Ttl != 99 || soa.Refresh != 123 || soa.Retry != 45 || soa.Expire != 6789 || soa.Minttl != 7 {
		t.Fatalf("bad SOA metadata: %v", soa)
	}
	if got := z.records["home.turntf."]; len(got) != 1 || got[0].Header().Ttl != 99 {
		t.Fatalf("normalized key/default TTL missing: %v", got)
	}
	if got := z.records["alias.turntf."]; len(got) != 1 || got[0].Header().Rrtype != mdns.TypeCNAME {
		t.Fatalf("CNAME exclusivity failed: %v", got)
	}
	if hasType(z.records[z.name], mdns.TypeCNAME) || !hasType(z.records[z.name], mdns.TypeNS) {
		t.Fatalf("invalid apex: %v", z.records[z.name])
	}
	for _, name := range []string{"bad-json", "bad-ip", "bad-type", "bad", "foreign"} {
		if z.names[name+".turntf."] {
			t.Errorf("invalid record created owner %q", name)
		}
	}
	reverse := snap.zones["0.250.10.in-addr.arpa."]
	ptr := reverse.records["4.0.250.10.in-addr.arpa."]
	if len(ptr) != 1 || ptr[0].(*mdns.PTR).Ptr != "explicit.turntf." || ptr[0].Header().Ttl != 23 {
		t.Fatalf("explicit PTR did not win: %v", ptr)
	}
	if len(reverse.records["5.0.250.10.in-addr.arpa."]) != 0 {
		t.Fatal("wildcard A incorrectly generated a PTR")
	}
	// Removing the explicit PTR exposes deterministic static-A inference: home
	// sorts before second, regardless of map iteration order.
	dnsApply(t, fsm, kv.Command{Op: "delete", Database: "dns", Key: "zones/0.250.10.in-addr.arpa/records/4/PTR"})
	snap = s.compile(fsm.State(), time.Now())
	got := snap.zones[reverse.name].records["4.0.250.10.in-addr.arpa."]
	if len(got) != 1 || got[0].(*mdns.PTR).Ptr != "home.turntf." {
		t.Fatalf("static inferred PTR priority: %v", got)
	}
}

func TestCompileInvalidSOAMetadataFallsBack(t *testing.T) {
	for _, raw := range []string{"{", `{"ns":"bad..name"}`, `{"mbox":"bad name"}`, `{"default_ttl":0}`, `{"default_ttl":86401}`} {
		t.Run(raw, func(t *testing.T) {
			fsm := dnsFSM(t)
			dnsApply(t, fsm, kv.Command{Op: "put", Database: "dns", Key: "zones/turntf/soa", Value: []byte(raw)})
			dnsRecord(t, fsm, "good", "A", 0, "10.250.0.4")
			s := dnsServer(t, dnsConfig(), fsm)
			z := s.compile(fsm.State(), time.Now()).zones["turntf."]
			if z.soa.Ns != "ns1.turntf." || z.soa.Mbox != "hostmaster.turntf." || z.soa.Hdr.Ttl != 60 || len(z.records["good.turntf."]) != 1 {
				t.Fatalf("bad metadata poisoned zone: %v, %v", z.soa, z.records)
			}
		})
	}
}

func TestCompileDynamicMergeConflictAndCompatibility(t *testing.T) {
	now := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "static", "TXT", 60, "static owner blocks dynamic A")
	dnsRecord(t, fsm, "leaf.branch", "A", 60, "10.250.0.40")
	dnsRecord(t, fsm, "fixed", "A", 19, "10.250.0.41")
	dnsPut(t, fsm, "dns", "zones/0.250.10.in-addr.arpa/records/42/PTR", map[string]any{"values": []string{"explicit.turntf."}})
	for _, tc := range []struct{ key, address, hostname string }{
		{"10.250.0.1", "10.250.0.1/32", " Laptop "},
		{"10.250.0.2", "", "fallback"},
		{"10.250.0.3", "10.250.0.3", "static"},
		{"10.250.0.4", "10.250.0.4", "branch"},
		{"10.250.0.10", "10.250.0.10", "revision"},
		{"10.250.0.11", "10.250.0.11", "revision"},
		{"10.250.0.9", "10.250.0.9", "tie"},
		{"10.250.0.12", "10.250.0.12", "tie"},
		{"10.250.0.41", "10.250.0.41", "shares-static-ip"},
		{"10.250.0.42", "10.250.0.42", "shares-explicit-ptr"},
		{"192.0.2.1", "192.0.2.1", "outside-reverse"},
		{"10.250.0.50", "10.250.0.50", ""},
		{"10.250.0.51", "10.250.0.51", "ns1"},
		{"10.250.0.52", "10.250.0.52", "localhost"},
		{"10.250.0.53", "10.250.0.53", "bad.name"},
		{"10.250.0.54", "10.250.0.54", "bad_underscore"},
		{"10.250.0.55", "fd00::1", "ipv6-lease"},
		{"10.250.0.56", "invalid", "invalid-address"},
	} {
		dnsLease(t, fsm, tc.key, tc.address, tc.hostname, now.Add(time.Minute))
	}
	dnsLease(t, fsm, "10.250.0.57", "", "expired", now)
	dnsApply(t, fsm, kv.Command{Op: "put", Database: "overlay", Key: "leases/by-ip/10.250.0.58", Value: []byte("{")})
	dnsPut(t, fsm, "overlay", "leases/by-name/ignored", map[string]any{"hostname": "name-lock", "address": "10.250.0.59", "expires_at": now.Add(time.Hour)})
	state := fsm.State()
	// A numeric IP comparison would choose .9; the specified tie-break is the
	// lexicographic order of canonical IP strings and must choose .12 instead.
	for key, rev := range map[string]uint64{"10.250.0.10": 100, "10.250.0.11": 99, "10.250.0.9": 101, "10.250.0.12": 101} {
		e := state.Databases["overlay"].Data["leases/by-ip/"+key]
		e.ModRevision = rev
		state.Databases["overlay"].Data["leases/by-ip/"+key] = e
	}
	s := dnsServer(t, dnsConfig(), fsm)
	var baseline []string
	for iteration := 0; iteration < 20; iteration++ {
		snap := s.compile(state, now)
		z := snap.zones["turntf."]
		for name, ip := range map[string]string{"laptop": "10.250.0.1", "fallback": "10.250.0.2", "revision": "10.250.0.10", "tie": "10.250.0.12", "outside-reverse": "192.0.2.1"} {
			rrs := z.records[name+".turntf."]
			if len(rrs) != 1 || rrs[0].(*mdns.A).A.String() != ip {
				t.Fatalf("iteration %d, %s: %v, want %s", iteration, name, rrs, ip)
			}
		}
		if hasType(z.records["static.turntf."], mdns.TypeA) || len(z.records["branch.turntf."]) != 0 {
			t.Fatal("dynamic lease replaced a static owner or empty non-terminal")
		}
		for _, name := range []string{"expired", "ns1", "localhost", "ipv6-lease", "invalid-address", "name-lock"} {
			if hasType(z.records[name+".turntf."], mdns.TypeA) {
				t.Fatalf("invalid lease %s was published", name)
			}
		}
		reverse := snap.zones["0.250.10.in-addr.arpa."]
		for suffix, target := range map[string]string{"1": "laptop.turntf.", "2": "fallback.turntf.", "41": "fixed.turntf.", "42": "explicit.turntf."} {
			rrs := reverse.records[suffix+".0.250.10.in-addr.arpa."]
			if len(rrs) != 1 || rrs[0].(*mdns.PTR).Ptr != target {
				t.Fatalf("PTR %s: %v, want %s", suffix, rrs, target)
			}
		}
		if hasType(reverse.records["9.0.250.10.in-addr.arpa."], mdns.TypePTR) || hasType(reverse.records["11.0.250.10.in-addr.arpa."], mdns.TypePTR) {
			t.Fatal("losing dynamic lease created PTR")
		}
		if !snap.nextExpiry.Equal(now.Add(time.Minute)) || snap.dynamicRecords != 11 {
			t.Fatalf("bad expiry/counters: next=%s dynamic=%d", snap.nextExpiry, snap.dynamicRecords)
		}
		var all []string
		for _, zone := range sortedZones(snap) {
			all = append(all, rrStrings(snap.zones[zone].transfer)...)
		}
		if iteration == 0 {
			baseline = all
		} else if !reflect.DeepEqual(all, baseline) {
			t.Fatal("compiled transfer varies with map iteration")
		}
	}
}

func TestCurrentNaturalExpirySerialAndTTLLimits(t *testing.T) {
	now := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	fsm := dnsFSM(t)
	dnsLease(t, fsm, "10.250.0.1", "", "short", now.Add(3500*time.Millisecond))
	dnsLease(t, fsm, "10.250.0.2", "", "long", now.Add(time.Hour))
	s := dnsServer(t, dnsConfig(), fsm)
	first := s.current(now)
	rev := fsm.Revision()
	if first.serial == 0 || first.kvRevision != rev {
		t.Fatalf("invalid initial serial/revision: %+v", first)
	}
	for _, tc := range []struct {
		owner, zone string
		at          time.Time
		want        uint32
	}{
		{"short.turntf.", "turntf.", now, 3},
		{"1.0.250.10.in-addr.arpa.", "0.250.10.in-addr.arpa.", now, 3},
		{"short.turntf.", "turntf.", now.Add(3 * time.Second), 1},
		{"long.turntf.", "turntf.", now, 30},
	} {
		raw := first.zones[tc.zone].records[tc.owner][0]
		copy := first.copyRR(raw, tc.at)
		if copy.Header().Ttl != tc.want || raw.Header().Ttl != 30 {
			t.Fatalf("%s TTL at %s: got %d, raw %d, want %d", tc.owner, tc.at, copy.Header().Ttl, raw.Header().Ttl, tc.want)
		}
		copy.Header().Name = "mutated."
		if raw.Header().Name != tc.owner {
			t.Fatal("copyRR mutated the immutable snapshot")
		}
	}
	if cached := s.current(now.Add(time.Second)); cached != first || cached.serial != first.serial {
		t.Fatal("TTL aging rebuilt snapshot or advanced serial")
	}
	// A committed revision unrelated to DNS forces recompilation, but no SOA
	// serial change. This also checks that the hash excludes elapsed TTL time.
	dnsPut(t, fsm, "dns", "unrelated", "ignored")
	unchanged := s.current(now.Add(2 * time.Second))
	if unchanged == first || unchanged.serial != first.serial {
		t.Fatalf("unrelated revision changed serial: %d -> %d", first.serial, unchanged.serial)
	}
	rev = fsm.Revision()
	expired := s.current(now.Add(3500 * time.Millisecond))
	if fsm.Revision() != rev || expired.kvRevision != rev || int32(expired.serial-unchanged.serial) <= 0 {
		t.Fatalf("natural expiry did not advance serial without writes: before=%d after=%d revision=%d/%d", unchanged.serial, expired.serial, rev, fsm.Revision())
	}
	if expired.zones["turntf."].names["short.turntf."] || expired.zones["0.250.10.in-addr.arpa."].names["1.0.250.10.in-addr.arpa."] {
		t.Fatal("naturally expired lease remains in forward/reverse zone")
	}
	if !expired.nextExpiry.Equal(now.Add(time.Hour)) || expired.dynamicRecords != 2 {
		t.Fatalf("incorrect post-expiry state: %+v", expired)
	}
	for _, z := range expired.zones {
		if z.soa.Serial != expired.serial {
			t.Fatalf("zone %s SOA not updated", z.name)
		}
	}
	if got := s.current(now.Add(4 * time.Second)); got != expired {
		t.Fatal("stable zone rebuilt after expiry")
	}
	// Renewals change the content hash even when the published address and
	// configured TTL remain identical.
	dnsLease(t, fsm, "10.250.0.2", "", "long", now.Add(2*time.Hour))
	renewed := s.current(now.Add(5 * time.Second))
	if int32(renewed.serial-expired.serial) <= 0 {
		t.Fatal("lease renewal failed to advance serial")
	}
	final := s.current(now.Add(2 * time.Hour))
	if !final.nextExpiry.IsZero() || final.dynamicRecords != 0 || int32(final.serial-renewed.serial) <= 0 {
		t.Fatalf("last lease expiry: %+v", final)
	}
}

func TestSerialRFC1982WrapAndRestoreRevisionRegression(t *testing.T) {
	for _, tc := range []struct {
		name     string
		previous uint32
		revision uint64
		want     uint32
	}{
		{"zero revision", 0, 0, 1},
		{"advance from revision", 10, 20, 20},
		{"restore older revision", 100, 3, 101},
		{"equal revision changed content", 10, 10, 11},
		{"skip zero at wrap", math.MaxUint32, math.MaxUint32, 1},
		{"wrapped revision", math.MaxUint32, uint64(math.MaxUint32) + 2, 1},
		{"RFC1982 ambiguous distance", 1, uint64(1) + (1 << 31), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsm := dnsFSM(t)
			state := fsm.State()
			state.Revision = tc.revision
			dnsRestore(t, fsm, state)
			s := dnsServer(t, dnsConfig(), fsm)
			s.lastSerial = tc.previous
			got := s.current(time.Now())
			if got.serial != tc.want {
				t.Fatalf("previous=%d revision=%d: got %d, want %d", tc.previous, tc.revision, got.serial, tc.want)
			}
		})
	}
}

func TestCompiledTransferDeterministicOrder(t *testing.T) {
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "z", "A", 60, "10.250.0.9", "10.250.0.1")
	dnsRecord(t, fsm, "a", "TXT", 60, "z", "a")
	s := dnsServer(t, dnsConfig(), fsm)
	z := s.compile(fsm.State(), time.Now()).zones["turntf."]
	got := rrStrings(z.transfer)
	if !sort.StringsAreSorted(got) {
		t.Fatalf("transfer not sorted by owner/record: %v", got)
	}
}
