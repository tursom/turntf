package dns

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"time"

	mdns "github.com/miekg/dns"
	"github.com/rs/zerolog/log"
	"github.com/tursom/turntf/internal/kv"
)

type KVStateSource interface {
	Revision() uint64
	State() kv.State
	Watch(database, prefix string) kv.Watch
}

type zoneSnapshot struct {
	kvRevision                    uint64
	serial                        uint32
	nextExpiry                    time.Time
	zones                         map[string]*compiledZone
	expires                       map[string]time.Time
	staticRecords, dynamicRecords int
}
type compiledZone struct {
	name     string
	soa      *mdns.SOA
	records  map[string][]mdns.RR
	names    map[string]bool // Includes empty non-terminals, which suppress wildcards.
	transfer []mdns.RR
}
type soaValue struct {
	NS         string `json:"ns"`
	Mbox       string `json:"mbox"`
	DefaultTTL uint32 `json:"default_ttl"`
	Refresh    uint32 `json:"refresh"`
	Retry      uint32 `json:"retry"`
	Expire     uint32 `json:"expire"`
	Minimum    uint32 `json:"minimum"`
}

func (s *Server) current(now time.Time) *zoneSnapshot {
	snap := s.snapshot.Load()
	if s.fresh(snap, now) {
		return snap
	}
	s.rebuildMu.Lock()
	defer s.rebuildMu.Unlock()
	if snap = s.snapshot.Load(); s.fresh(snap, now) {
		return snap
	}
	state := s.source.State()
	snap = s.compile(state, now)
	// Hash with serial zero and fixed dynamic TTLs. Aging a TTL alone is not a
	// zone change; absolute lease expirations are included to detect renewals.
	var content strings.Builder
	for _, name := range sortedZones(snap) {
		z := snap.zones[name]
		content.WriteString(z.soa.String())
		for _, rr := range z.transfer {
			content.WriteString(rr.String())
			content.WriteByte('\n')
		}
	}
	for _, name := range sortedKeys(snap.expires) {
		fmt.Fprintf(&content, "%s=%s\n", name, snap.expires[name].UTC().Format(time.RFC3339Nano))
	}
	hash := sha256.Sum256([]byte(content.String()))
	if s.lastSerial == 0 || hash != s.lastContentHash {
		next := uint32(state.Revision)
		if next == 0 || int32(next-s.lastSerial) <= 0 {
			next = s.lastSerial + 1
			if next == 0 {
				next = 1
			}
		}
		s.lastSerial, s.lastContentHash = next, hash
	}
	snap.serial = s.lastSerial
	for _, z := range snap.zones {
		z.soa.Serial = snap.serial
	}
	s.snapshot.Store(snap)
	return snap
}
func (s *Server) fresh(snap *zoneSnapshot, now time.Time) bool {
	return snap != nil && snap.kvRevision == s.source.Revision() && (snap.nextExpiry.IsZero() || now.Before(snap.nextExpiry))
}
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
func sortedZones(snap *zoneSnapshot) []string { return sortedKeys(snap.zones) }

func (s *Server) compile(state kv.State, now time.Time) *zoneSnapshot {
	snap := &zoneSnapshot{kvRevision: state.Revision, zones: map[string]*compiledZone{}, expires: map[string]time.Time{}}
	for _, zone := range []string{s.cfg.Zone, s.cfg.ReverseZone} {
		if zone == "" {
			continue
		}
		z := &compiledZone{name: zone, records: map[string][]mdns.RR{}, names: map[string]bool{zone: true}}
		snap.zones[zone] = z
		v := soaValue{NS: "ns1." + s.cfg.Zone, Mbox: "hostmaster." + s.cfg.Zone, DefaultTTL: s.cfg.DefaultTTL, Refresh: 300, Retry: 60, Expire: 86400, Minimum: 30}
		metaKey := "zones/" + strings.TrimSuffix(zone, ".") + "/soa"
		// Sort raw keys before normalization, so case aliases cannot make replicas diverge.
		for _, key := range kv.Keys(state.Databases[s.cfg.KVDatabase]) {
			if strings.ToLower(strings.TrimSpace(key)) != metaKey {
				continue
			}
			candidate := v
			if err := json.Unmarshal(state.Databases[s.cfg.KVDatabase].Data[key].Value, &candidate); err != nil || candidate.DefaultTTL == 0 || candidate.DefaultTTL > 86400 || !validName(target(candidate.NS, zone)) || !validName(target(candidate.Mbox, zone)) {
				log.Warn().Str("key", key).Msg("dns: invalid SOA metadata; using defaults")
				continue
			}
			v = candidate
		}
		z.soa = &mdns.SOA{Hdr: mdns.RR_Header{Name: zone, Rrtype: mdns.TypeSOA, Class: mdns.ClassINET, Ttl: v.DefaultTTL}, Ns: target(v.NS, zone), Mbox: target(v.Mbox, zone), Refresh: v.Refresh, Retry: v.Retry, Expire: v.Expire, Minttl: v.Minimum}
		prefix := "zones/" + strings.TrimSuffix(zone, ".") + "/records/"
		for _, key := range kv.Keys(state.Databases[s.cfg.KVDatabase]) {
			normalized := strings.ToLower(strings.TrimSpace(key))
			if !strings.HasPrefix(normalized, prefix) {
				continue
			}
			parts := strings.Split(strings.TrimPrefix(normalized, prefix), "/")
			if len(parts) != 2 {
				log.Warn().Str("key", key).Msg("dns: invalid record key")
				continue
			}
			name := zone
			if parts[0] != "@" {
				name = parts[0] + "." + zone
			}
			check := strings.TrimPrefix(name, "*.")
			if !validName(check) || (strings.Contains(name, "*") && !strings.HasPrefix(name, "*.")) {
				log.Warn().Str("key", key).Msg("dns: invalid owner name")
				continue
			}
			rrs, err := parseRecords(name, strings.ToUpper(parts[1]), state.Databases[s.cfg.KVDatabase].Data[key].Value, zone, v.DefaultTTL)
			if err != nil {
				log.Warn().Err(err).Str("key", key).Msg("dns: skipping invalid record")
				continue
			}
			// CNAME is exclusive, including at the apex with generated SOA/NS.
			conflict := false
			for _, rr := range z.records[name] {
				if rr.Header().Rrtype == mdns.TypeCNAME || rrs[0].Header().Rrtype == mdns.TypeCNAME {
					conflict = true
				}
			}
			if (name == zone && rrs[0].Header().Rrtype == mdns.TypeCNAME) || conflict {
				log.Warn().Str("key", key).Msg("dns: conflicting CNAME record")
				continue
			}
			for _, rr := range rrs {
				z.add(rr)
				snap.staticRecords++
			}
		}
		if !hasType(z.records[zone], mdns.TypeNS) {
			z.add(&mdns.NS{Hdr: mdns.RR_Header{Name: zone, Rrtype: mdns.TypeNS, Class: mdns.ClassINET, Ttl: v.DefaultTTL}, Ns: z.soa.Ns})
		}
	}
	forward := snap.zones[s.cfg.Zone]
	reverse := snap.zones[s.cfg.ReverseZone]
	if reverse != nil {
		for _, name := range sortedKeys(forward.records) {
			if strings.HasPrefix(name, "*.") {
				continue
			}
			for _, rr := range forward.records[name] {
				if a, ok := rr.(*mdns.A); ok {
					if s.addPTR(reverse, a.A.String(), name, a.Hdr.Ttl) {
						snap.staticRecords++
					}
				}
			}
		}
	}
	type lease struct {
		hostname, ip string
		expires      time.Time
		revision     uint64
	}
	winners := map[string]lease{}
	if s.cfg.OverlayDatabase != "" {
		for _, key := range kv.Keys(state.Databases[s.cfg.OverlayDatabase]) {
			if !strings.HasPrefix(key, "leases/by-ip/") {
				continue
			}
			entry := state.Databases[s.cfg.OverlayDatabase].Data[key]
			var v struct {
				Address  string    `json:"address"`
				Hostname string    `json:"hostname"`
				Expires  time.Time `json:"expires_at"`
			}
			if err := json.Unmarshal(entry.Value, &v); err != nil {
				log.Warn().Err(err).Str("key", key).Msg("dns: invalid lease")
				continue
			}
			v.Hostname = strings.ToLower(strings.TrimSpace(v.Hostname))
			if v.Hostname == "" || !v.Expires.After(now) {
				continue
			}
			if !validHostname(v.Hostname) {
				log.Warn().Str("key", key).Msg("dns: invalid or reserved lease hostname")
				continue
			}
			if v.Address == "" {
				v.Address = strings.TrimPrefix(key, "leases/by-ip/")
			}
			ip, err := netip.ParseAddr(v.Address)
			if err != nil {
				if p, e := netip.ParsePrefix(v.Address); e == nil {
					ip, err = p.Addr(), nil
				}
			}
			if err != nil || !ip.Is4() {
				log.Warn().Str("key", key).Msg("dns: invalid lease address")
				continue
			}
			name := v.Hostname + "." + s.cfg.Zone
			if forward.names[name] {
				continue
			}
			candidate := lease{name, ip.String(), v.Expires, entry.ModRevision}
			if old, ok := winners[name]; ok {
				log.Warn().Str("hostname", name).Msg("dns: conflicting dynamic hostnames; choosing by revision and IP")
				if old.revision > candidate.revision || (old.revision == candidate.revision && old.ip <= candidate.ip) {
					continue
				}
			}
			winners[name] = candidate
		}
	}
	for _, name := range sortedKeys(winners) {
		v := winners[name]
		forward.add(&mdns.A{Hdr: mdns.RR_Header{Name: name, Rrtype: mdns.TypeA, Class: mdns.ClassINET, Ttl: s.cfg.DynamicTTL}, A: net.ParseIP(v.ip).To4()})
		snap.dynamicRecords++
		snap.expires[name] = v.expires
		if reverse != nil && s.addPTR(reverse, v.ip, name, s.cfg.DynamicTTL) {
			ptr, _ := mdns.ReverseAddr(v.ip)
			snap.expires[ptr] = v.expires
			snap.dynamicRecords++
		}
		if snap.nextExpiry.IsZero() || v.expires.Before(snap.nextExpiry) {
			snap.nextExpiry = v.expires
		}
	}
	for _, z := range snap.zones {
		for _, name := range sortedKeys(z.records) {
			sort.Slice(z.records[name], func(i, j int) bool { return z.records[name][i].String() < z.records[name][j].String() })
			z.transfer = append(z.transfer, z.records[name]...)
		}
	}
	return snap
}
func (z *compiledZone) add(rr mdns.RR) {
	name := rr.Header().Name
	z.records[name] = append(z.records[name], rr)
	for mdns.IsSubDomain(z.name, name) {
		z.names[name] = true
		if name == z.name {
			break
		}
		labels := mdns.SplitDomainName(name)
		name = strings.Join(labels[1:], ".") + "."
	}
}
func hasType(rrs []mdns.RR, t uint16) bool {
	for _, rr := range rrs {
		if rr.Header().Rrtype == t {
			return true
		}
	}
	return false
}
func (s *Server) addPTR(z *compiledZone, ip, name string, ttl uint32) bool {
	ptr, err := mdns.ReverseAddr(ip)
	if err != nil || !mdns.IsSubDomain(z.name, ptr) || len(z.records[ptr]) != 0 {
		return false
	}
	z.add(&mdns.PTR{Hdr: mdns.RR_Header{Name: ptr, Rrtype: mdns.TypePTR, Class: mdns.ClassINET, Ttl: ttl}, Ptr: name})
	return true
}
func target(v, zone string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	if !strings.HasSuffix(v, ".") {
		v += "." + zone
	}
	return v
}
func parseRecords(name, kind string, data []byte, zone string, ttl uint32) ([]mdns.RR, error) {
	var v struct {
		TTL    uint32   `json:"ttl"`
		Values []string `json:"values"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	if v.TTL != 0 {
		ttl = v.TTL
	}
	if len(v.Values) == 0 {
		return nil, fmt.Errorf("empty RRset")
	}
	if kind == "CNAME" && len(v.Values) != 1 {
		return nil, fmt.Errorf("CNAME requires one target")
	}
	var result []mdns.RR
	for _, value := range v.Values {
		h := mdns.RR_Header{Name: name, Class: mdns.ClassINET, Ttl: ttl, Rrtype: mdns.StringToType[kind]}
		var rr mdns.RR
		switch kind {
		case "A", "AAAA":
			ip, err := netip.ParseAddr(value)
			if err != nil || (kind == "A" && !ip.Is4()) || (kind == "AAAA" && !ip.Is6()) {
				return nil, fmt.Errorf("invalid %s address", kind)
			}
			if kind == "A" {
				rr = &mdns.A{Hdr: h, A: net.IP(ip.AsSlice())}
			} else {
				rr = &mdns.AAAA{Hdr: h, AAAA: net.IP(ip.AsSlice())}
			}
		case "CNAME", "NS", "PTR":
			value = target(value, zone)
			if !validName(value) {
				return nil, fmt.Errorf("invalid target")
			}
			switch kind {
			case "CNAME":
				rr = &mdns.CNAME{Hdr: h, Target: value}
			case "NS":
				rr = &mdns.NS{Hdr: h, Ns: value}
			case "PTR":
				rr = &mdns.PTR{Hdr: h, Ptr: value}
			}
		case "TXT":
			chunks := []string{}
			for len(value) > 255 {
				chunks = append(chunks, strings.ReplaceAll(value[:255], `\`, `\\`))
				value = value[255:]
			}
			// miekg/dns uses DNS presentation escapes even for struct literals.
			// Escape backslashes after splitting by raw byte length so arbitrary
			// JSON text survives wire packing unchanged.
			chunks = append(chunks, strings.ReplaceAll(value, `\`, `\\`))
			rr = &mdns.TXT{Hdr: h, Txt: chunks}
		case "SRV":
			parts := strings.Fields(value)
			if len(parts) != 4 {
				return nil, fmt.Errorf("invalid SRV")
			}
			numbers := [3]uint16{}
			for i := range numbers {
				n, err := strconv.ParseUint(parts[i], 10, 16)
				if err != nil {
					return nil, err
				}
				numbers[i] = uint16(n)
			}
			dest := target(parts[3], zone)
			if dest != "." && !validName(dest) {
				return nil, fmt.Errorf("invalid SRV target")
			}
			rr = &mdns.SRV{Hdr: h, Priority: numbers[0], Weight: numbers[1], Port: numbers[2], Target: dest}
		default:
			return nil, fmt.Errorf("unsupported RR type %q", kind)
		}
		result = append(result, rr)
	}
	// Reject overlarge records before they reach a transfer or query writer.
	for _, rr := range result {
		if mdns.Len(rr) > 60000 {
			return nil, fmt.Errorf("RR exceeds wire size")
		}
	}
	return result, nil
}

func (snap *zoneSnapshot) copyRR(rr mdns.RR, now time.Time) mdns.RR {
	copy := mdns.Copy(rr)
	if expires, ok := snap.expires[rr.Header().Name]; ok {
		remaining := int64(expires.Sub(now) / time.Second)
		if remaining < 1 {
			remaining = 1
		}
		if remaining < int64(copy.Header().Ttl) {
			copy.Header().Ttl = uint32(remaining)
		}
	}
	return copy
}
