package dns

import (
	"net"
	"net/netip"
	"strings"
	"time"

	mdns "github.com/miekg/dns"
)

func (s *Server) ServeDNS(w mdns.ResponseWriter, req *mdns.Msg) {
	response := new(mdns.Msg)
	response.SetReply(req)
	response.RecursionAvailable = false
	proto := "udp"
	if _, ok := w.RemoteAddr().(*net.TCPAddr); ok {
		proto = "tcp"
	}
	qtype := uint16(0)
	if len(req.Question) > 0 {
		qtype = req.Question[0].Qtype
	}
	defer func() { s.countQuery(qtype, response.Rcode, proto) }()
	write := func() {
		if proto == "udp" {
			size := uint16(512)
			if opt := req.IsEdns0(); opt != nil {
				size = opt.UDPSize()
				if size < 512 {
					size = 512
				}
				if size > 4096 {
					size = 4096
				}
				response.SetEdns0(size, false)
			}
			response.Truncate(int(size))
		}
		_ = w.WriteMsg(response)
	}
	if req.Opcode != mdns.OpcodeQuery {
		response.Rcode = mdns.RcodeNotImplemented
		write()
		return
	}
	if len(req.Question) != 1 {
		response.Rcode = mdns.RcodeFormatError
		write()
		return
	}
	q := req.Question[0]
	if !s.cfg.Enabled || q.Qclass != mdns.ClassINET {
		response.Rcode = mdns.RcodeRefused
		write()
		return
	}
	now := time.Now()
	snap := s.current(now)
	name := canonical(q.Name)
	z := snap.zoneFor(name)
	if q.Qtype == mdns.TypeAXFR {
		if proto != "tcp" || !s.allowedAXFR(w.RemoteAddr()) || z == nil || name != z.name {
			response.Rcode = mdns.RcodeRefused
			s.countResult("axfr", "refused")
			write()
			return
		}
		response.Authoritative = true
		s.transfer(w, req, snap, z, now)
		return
	}
	if z == nil || q.Qtype == mdns.TypeIXFR {
		response.Rcode = mdns.RcodeRefused
		write()
		return
	}
	response.Authoritative = true
	visited := map[string]bool{}
	for hop := 0; ; hop++ {
		if hop > 8 || visited[name] {
			response.Rcode = mdns.RcodeServerFailure
			response.Answer = nil
			break
		}
		visited[name] = true
		rrs, exists := z.lookup(name)
		if !exists {
			response.Rcode = mdns.RcodeNameError
			response.Ns = []mdns.RR{negativeSOA(z)}
			break
		}
		if name == z.name && (q.Qtype == mdns.TypeSOA || q.Qtype == mdns.TypeANY) {
			response.Answer = append(response.Answer, mdns.Copy(z.soa))
		}
		found := false
		next := ""
		for _, rr := range rrs {
			if rr.Header().Rrtype == q.Qtype || q.Qtype == mdns.TypeANY {
				response.Answer = append(response.Answer, snap.copyRR(rr, now))
				found = true
			}
			if cname, ok := rr.(*mdns.CNAME); ok && q.Qtype != mdns.TypeCNAME && q.Qtype != mdns.TypeANY {
				response.Answer = append(response.Answer, snap.copyRR(rr, now))
				next = cname.Target
			}
		}
		if next != "" {
			// Follow only within this authority; recursive resolution is never attempted.
			if !mdns.IsSubDomain(z.name, next) {
				break
			}
			name = next
			continue
		}
		if !found && !(name == z.name && q.Qtype == mdns.TypeSOA) {
			response.Ns = []mdns.RR{negativeSOA(z)}
		}
		break
	}
	write()
}
func negativeSOA(z *compiledZone) mdns.RR {
	rr := mdns.Copy(z.soa)
	if rr.Header().Ttl > z.soa.Minttl {
		rr.Header().Ttl = z.soa.Minttl
	}
	return rr
}
func (snap *zoneSnapshot) zoneFor(name string) *compiledZone {
	var best *compiledZone
	for zone, z := range snap.zones {
		if mdns.IsSubDomain(zone, name) && (best == nil || len(zone) > len(best.name)) {
			best = z
		}
	}
	return best
}
func (z *compiledZone) lookup(name string) ([]mdns.RR, bool) {
	if z.names[name] {
		return z.records[name], true
	}
	// The wildcard at the closest existing ancestor is the only eligible source.
	labels := mdns.SplitDomainName(name)
	for i := 1; i < len(labels); i++ {
		ancestor := strings.Join(labels[i:], ".") + "."
		if !z.names[ancestor] {
			continue
		}
		wildcard := "*." + ancestor
		if !z.names[wildcard] {
			return nil, false
		}
		var result []mdns.RR
		for _, rr := range z.records[wildcard] {
			copy := mdns.Copy(rr)
			copy.Header().Name = name
			result = append(result, copy)
		}
		return result, true
	}
	return nil, false
}
func (s *Server) allowedAXFR(addr net.Addr) bool {
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	ip = ip.Unmap()
	for _, cidr := range s.cfg.AXFRAllowedCIDRs {
		prefix, _ := netip.ParsePrefix(cidr)
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}
func (s *Server) transfer(w mdns.ResponseWriter, req *mdns.Msg, snap *zoneSnapshot, z *compiledZone, now time.Time) {
	// A bounded, prefilled channel avoids leaking a producer if the client drops
	// the connection mid-transfer. Chunk sizes stay comfortably below 64 KiB.
	var chunks [][]mdns.RR
	chunk := []mdns.RR{mdns.Copy(z.soa)}
	size := mdns.Len(z.soa)
	for _, rr := range z.transfer {
		if size+mdns.Len(rr) > 60000 {
			chunks = append(chunks, chunk)
			chunk = nil
			size = 0
		}
		chunk = append(chunk, snap.copyRR(rr, now))
		size += mdns.Len(rr)
	}
	if size+mdns.Len(z.soa) > 60000 {
		chunks = append(chunks, chunk)
		chunk = nil
	}
	chunk = append(chunk, mdns.Copy(z.soa))
	chunks = append(chunks, chunk)
	envelopes := make(chan *mdns.Envelope, len(chunks))
	for _, rrs := range chunks {
		envelopes <- &mdns.Envelope{RR: rrs}
	}
	close(envelopes)
	if err := new(mdns.Transfer).Out(w, req, envelopes); err != nil {
		s.countResult("axfr", "error")
	} else {
		s.countResult("axfr", "success")
	}
}
