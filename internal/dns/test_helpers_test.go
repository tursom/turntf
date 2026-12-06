package dns

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	mdns "github.com/miekg/dns"
	"github.com/tursom/turntf/internal/kv"
)

func dnsJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func dnsApply(t *testing.T, fsm *kv.FSM, cmd kv.Command) kv.Result {
	t.Helper()
	result := fsm.Apply(&raft.Log{Data: dnsJSON(t, cmd)})
	r, ok := result.(kv.Result)
	if !ok || !r.Succeeded {
		t.Fatalf("apply %s %s/%s: %#v", cmd.Op, cmd.Database, cmd.Key, result)
	}
	return r
}

func dnsFSM(t *testing.T) *kv.FSM {
	t.Helper()
	fsm := kv.NewFSM()
	for _, db := range []string{"dns", "overlay"} {
		dnsApply(t, fsm, kv.Command{Op: "create_database", Database: db, Owner: "test"})
	}
	return fsm
}

func dnsPut(t *testing.T, fsm *kv.FSM, db, key string, value any) {
	t.Helper()
	dnsApply(t, fsm, kv.Command{Op: "put", Database: db, Key: key, Value: dnsJSON(t, value)})
}

func dnsRecord(t *testing.T, fsm *kv.FSM, name, kind string, ttl uint32, values ...string) {
	t.Helper()
	dnsPut(t, fsm, "dns", "zones/turntf/records/"+name+"/"+kind, map[string]any{"ttl": ttl, "values": values})
}

func dnsLease(t *testing.T, fsm *kv.FSM, keyIP, address, hostname string, expires time.Time) {
	t.Helper()
	dnsPut(t, fsm, "overlay", "leases/by-ip/"+keyIP, map[string]any{
		"address": address, "hostname": hostname, "expires_at": expires,
		"node_id": 123, "user_id": 456,
	})
}

func dnsRestore(t *testing.T, fsm *kv.FSM, state kv.State) {
	t.Helper()
	if err := fsm.Restore(io.NopCloser(strings.NewReader(string(dnsJSON(t, state))))); err != nil {
		t.Fatal(err)
	}
}

func dnsConfig() Config {
	return Config{Enabled: true, Zone: "turntf.", OverlayDatabase: "overlay", ReverseZone: "0.250.10.in-addr.arpa."}
}

func dnsServer(t *testing.T, cfg Config, source KVStateSource) *Server {
	t.Helper()
	s, err := NewServer(cfg, source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("close DNS: %v", err)
		}
		select {
		case err := <-s.Errors():
			t.Errorf("asynchronous DNS error: %v", err)
		default:
		}
	})
	return s
}

// Config intentionally rejects port 0. Reserve a concrete loopback port on both
// transports before handing it to Start; no shared fixed port is used by tests.
func dnsListenAddress(t *testing.T) string {
	t.Helper()
	for attempt := 0; attempt < 10; attempt++ {
		tcp, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := tcp.Addr().String()
		udp, err := net.ListenPacket("udp4", addr)
		if err != nil {
			_ = tcp.Close()
			continue
		}
		_ = udp.Close()
		_ = tcp.Close()
		return addr
	}
	t.Fatal("could not reserve a shared UDP/TCP port")
	return ""
}

func dnsStart(t *testing.T, cfg Config, source KVStateSource) *Server {
	t.Helper()
	cfg.ListenAddr = dnsListenAddress(t)
	s := dnsServer(t, cfg, source)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func dnsExchange(t *testing.T, s *Server, proto, name string, kind uint16) *mdns.Msg {
	t.Helper()
	q := new(mdns.Msg)
	q.SetQuestion(name, kind)
	return dnsExchangeMsg(t, s, proto, q)
}

func dnsExchangeMsg(t *testing.T, s *Server, proto string, q *mdns.Msg) *mdns.Msg {
	t.Helper()
	r, _, err := (&mdns.Client{Net: proto, Timeout: 2 * time.Second}).Exchange(q, s.cfg.ListenAddr)
	if err != nil {
		t.Fatalf("%s exchange %v: %v", proto, q.Question, err)
	}
	if r.Id != q.Id || !r.Response || r.RecursionAvailable {
		t.Fatalf("invalid reply header: %s", r)
	}
	return r
}

// Compression is not represented by a DNS wire flag and Unpack does not
// preserve Msg.Compress. Measure the actual datagram rather than repacking the
// decoded message, which could overstate its size by expanding owner names.
func dnsUDPDatagram(t *testing.T, s *Server, q *mdns.Msg) (*mdns.Msg, int) {
	t.Helper()
	conn, err := net.DialTimeout("udp4", s.cfg.ListenAddr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	wire, err := q.Pack()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(wire); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 65535)
	n, err := conn.Read(buffer)
	if err != nil {
		t.Fatal(err)
	}
	r := new(mdns.Msg)
	if err := r.Unpack(buffer[:n]); err != nil {
		t.Fatal(err)
	}
	if r.Id != q.Id || !r.Response || r.RecursionAvailable {
		t.Fatalf("invalid UDP reply: %s", r)
	}
	return r, n
}

func dnsWantCode(t *testing.T, r *mdns.Msg, code int, authoritative bool) {
	t.Helper()
	if r.Rcode != code || r.Authoritative != authoritative {
		t.Fatalf("want rcode=%s AA=%v, got %s", mdns.RcodeToString[code], authoritative, r)
	}
}

func dnsWantNegative(t *testing.T, r *mdns.Msg, code int, zone string) {
	t.Helper()
	dnsWantCode(t, r, code, true)
	if len(r.Answer) != 0 || len(r.Ns) != 1 {
		t.Fatalf("want empty answer and authority SOA: %s", r)
	}
	soa, ok := r.Ns[0].(*mdns.SOA)
	if !ok || soa.Hdr.Name != zone || soa.Hdr.Ttl > soa.Minttl {
		t.Fatalf("invalid negative SOA: %v", r.Ns)
	}
}

func dnsWantA(t *testing.T, r *mdns.Msg, ip string) {
	t.Helper()
	dnsWantCode(t, r, mdns.RcodeSuccess, true)
	if len(r.Answer) != 1 {
		t.Fatalf("want one A: %s", r)
	}
	a, ok := r.Answer[0].(*mdns.A)
	if !ok || a.A.String() != ip {
		t.Fatalf("want A %s: %s", ip, r)
	}
}

func dnsEventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-deadline.C:
			t.Fatal("condition did not become true")
		case <-tick.C:
		}
	}
}
