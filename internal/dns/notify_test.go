package dns

import (
	"net"
	"strings"
	"testing"
	"time"

	mdns "github.com/miekg/dns"
	"github.com/tursom/turntf/internal/kv"
)

func dnsNotifyReceiver(t *testing.T, rcode int) (string, <-chan *mdns.Msg) {
	t.Helper()
	packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	messages := make(chan *mdns.Msg, 64)
	ready := make(chan struct{})
	done := make(chan error, 1)
	server := &mdns.Server{
		PacketConn: packet,
		Handler: mdns.HandlerFunc(func(w mdns.ResponseWriter, req *mdns.Msg) {
			messages <- req.Copy()
			reply := new(mdns.Msg)
			reply.SetReply(req)
			reply.Rcode = rcode
			_ = w.WriteMsg(reply)
		}),
		NotifyStartedFunc: func() { close(ready) },
	}
	go func() { done <- server.ActivateAndServe() }()
	<-ready
	t.Cleanup(func() {
		if err := server.Shutdown(); err != nil {
			t.Errorf("NOTIFY receiver shutdown: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("NOTIFY receiver: %v", err)
		}
	})
	return packet.LocalAddr().String(), messages
}

func dnsAwaitNotify(t *testing.T, messages <-chan *mdns.Msg) *mdns.Msg {
	t.Helper()
	select {
	case msg := <-messages:
		if msg.Response || msg.Opcode != mdns.OpcodeNotify || !msg.Authoritative || len(msg.Question) != 1 || msg.Question[0].Qtype != mdns.TypeSOA || msg.Question[0].Qclass != mdns.ClassINET {
			t.Fatalf("invalid DNS NOTIFY: %s", msg)
		}
		return msg
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for DNS NOTIFY")
		return nil
	}
}

func dnsNoNotify(t *testing.T, messages <-chan *mdns.Msg) {
	t.Helper()
	select {
	case msg := <-messages:
		t.Fatalf("unexpected extra NOTIFY: %s", msg)
	case <-time.After(750 * time.Millisecond):
	}
}

func TestNotifyFiveKVWritesDebouncedThenAXFRContainsAllChanges(t *testing.T) {
	target, received := dnsNotifyReceiver(t, mdns.RcodeSuccess)
	cfg := dnsConfig()
	cfg.ReverseZone = "" // One zone must produce exactly one NOTIFY per batch.
	cfg.NotifyTargets = []string{target}
	cfg.AXFRAllowedCIDRs = []string{"127.0.0.1/32"}
	fsm := dnsFSM(t)
	s := dnsStart(t, cfg, fsm)
	before := s.Stats().ZoneSerial["turntf."]
	writtenAt := time.Now()
	for _, name := range []string{"one", "two", "three", "four", "five"} {
		dnsRecord(t, fsm, name, "A", 60, "10.250.0.4")
	}
	msg := dnsAwaitNotify(t, received)
	if time.Since(writtenAt) < 450*time.Millisecond {
		t.Fatal("NOTIFY bypassed the 500ms debounce window")
	}
	if msg.Question[0].Name != "turntf." {
		t.Fatalf("wrong notified zone: %s", msg)
	}
	dnsEventually(t, func() bool { return s.Stats().Notify["success"] == 1 })
	dnsNoNotify(t, received)
	all, _ := dnsAXFR(t, s, "turntf.")
	if len(all) != 8 || int32(all[0].(*mdns.SOA).Serial-before) <= 0 {
		t.Fatalf("AXFR did not reflect the batch: %v", all)
	}
	seen := map[string]bool{}
	for _, rr := range all {
		if a, ok := rr.(*mdns.A); ok {
			seen[a.Hdr.Name] = a.A.String() == "10.250.0.4"
		}
	}
	for _, name := range []string{"one", "two", "three", "four", "five"} {
		if !seen[name+".turntf."] {
			t.Fatalf("batch lost record %s", name)
		}
	}
	serial := s.Stats().ZoneSerial["turntf."]
	// Revisions and watch activity alone must not trigger secondary transfers.
	dnsPut(t, fsm, "dns", "not-a-zone-key", "ignored")
	dnsRecord(t, fsm, "one", "A", 60, "10.250.0.4")
	dnsNoNotify(t, received)
	if got := s.Stats().ZoneSerial["turntf."]; got != serial {
		t.Fatalf("no-op content change advanced serial: %d -> %d", serial, got)
	}
}

func TestNotifyNaturalLeaseExpiryWithoutKVEvent(t *testing.T) {
	target, received := dnsNotifyReceiver(t, mdns.RcodeSuccess)
	cfg := dnsConfig()
	cfg.NotifyTargets = []string{target}
	fsm := dnsFSM(t)
	dnsLease(t, fsm, "10.250.0.8", "10.250.0.8/32", "ephemeral", time.Now().Add(1200*time.Millisecond))
	s := dnsStart(t, cfg, fsm)
	before := s.Stats()
	revision := fsm.Revision()
	// No writes, query, Stats call, or manual rebuild is made while waiting:
	// expiry must wake the notification loop on its own.
	zones := map[string]bool{}
	for i := 0; i < 2; i++ {
		msg := dnsAwaitNotify(t, received)
		if zones[msg.Question[0].Name] {
			t.Fatalf("duplicate expiry NOTIFY for %s", msg.Question[0].Name)
		}
		zones[msg.Question[0].Name] = true
	}
	if !zones["turntf."] || !zones["0.250.10.in-addr.arpa."] || fsm.Revision() != revision {
		t.Fatalf("expiry notifications/revision: zones=%v revision=%d/%d", zones, revision, fsm.Revision())
	}
	for _, proto := range []string{"udp", "tcp"} {
		dnsWantNegative(t, dnsExchange(t, s, proto, "ephemeral.turntf.", mdns.TypeA), mdns.RcodeNameError, "turntf.")
		dnsWantNegative(t, dnsExchange(t, s, proto, "8.0.250.10.in-addr.arpa.", mdns.TypePTR), mdns.RcodeNameError, "0.250.10.in-addr.arpa.")
	}
	dnsEventually(t, func() bool { return s.Stats().Notify["success"] == 2 })
	after := s.Stats()
	if after.DynamicRecords != 0 || before.DynamicRecords != 2 {
		t.Fatalf("expiry counters: before=%+v after=%+v", before, after)
	}
	for zone, serial := range before.ZoneSerial {
		if int32(after.ZoneSerial[zone]-serial) <= 0 {
			t.Errorf("zone %s did not advance serial on expiry", zone)
		}
	}
	dnsNoNotify(t, received)
}

func TestNotifyRestoreWithRegressedRevisionReplacesZone(t *testing.T) {
	target, received := dnsNotifyReceiver(t, mdns.RcodeSuccess)
	cfg := dnsConfig()
	cfg.ReverseZone = ""
	cfg.NotifyTargets = []string{target}
	cfg.AXFRAllowedCIDRs = []string{"127.0.0.1/32"}
	fsm := dnsFSM(t)
	dnsRecord(t, fsm, "old", "A", 60, "10.250.0.1")
	s := dnsStart(t, cfg, fsm)
	before := s.Stats().ZoneSerial["turntf."]
	state := fsm.State()
	state.Revision--
	delete(state.Databases["dns"].Data, "zones/turntf/records/old/A")
	state.Databases["dns"].Data["zones/turntf/records/restored/A"] = kv.Entry{
		Value: dnsJSON(t, map[string]any{"ttl": 60, "values": []string{"10.250.0.2"}}), ModRevision: state.Revision,
	}
	// Restore emits only a global restore event with no database or record key.
	dnsRestore(t, fsm, state)
	if msg := dnsAwaitNotify(t, received); msg.Question[0].Name != "turntf." {
		t.Fatalf("wrong restore zone: %s", msg)
	}
	all, _ := dnsAXFR(t, s, "turntf.")
	if len(all) != 4 || int32(all[0].(*mdns.SOA).Serial-before) <= 0 {
		t.Fatalf("restore did not advance serial/full snapshot: %v", all)
	}
	dnsWantA(t, dnsExchange(t, s, "udp", "restored.turntf.", mdns.TypeA), "10.250.0.2")
	dnsWantNegative(t, dnsExchange(t, s, "tcp", "old.turntf.", mdns.TypeA), mdns.RcodeNameError, "turntf.")
	dnsEventually(t, func() bool { return s.Stats().Notify["success"] == 1 })
	dnsNoNotify(t, received)
}

// Watch delivery is deliberately absent. Real KV revisions still advance; this
// models a full watch channel and verifies the background recovery path without
// depending on a scheduler-sensitive race to overflow an actual channel.
type dnsSilentWatchSource struct{ *kv.FSM }

func (dnsSilentWatchSource) Watch(string, string) kv.Watch { return kv.Watch{} }

func TestNotifyHealsMissedWatchEventUsingLocalRevision(t *testing.T) {
	target, received := dnsNotifyReceiver(t, mdns.RcodeSuccess)
	cfg := dnsConfig()
	cfg.ReverseZone = ""
	cfg.NotifyTargets = []string{target}
	fsm := dnsFSM(t)
	s := dnsStart(t, cfg, dnsSilentWatchSource{fsm})
	dnsApply(t, fsm, kv.Command{Op: "txn", Database: "dns", Puts: []kv.Put{
		{Key: "zones/turntf/records/txn/A", Value: dnsJSON(t, map[string]any{"values": []string{"10.250.0.7"}})},
	}})
	dnsAwaitNotify(t, received)
	dnsWantA(t, dnsExchange(t, s, "udp", "txn.turntf.", mdns.TypeA), "10.250.0.7")
	dnsEventually(t, func() bool { return s.Stats().Notify["success"] == 1 })
	dnsNoNotify(t, received)
}

func TestNotifyFailureOfOneTargetDoesNotBlockAnother(t *testing.T) {
	good, success := dnsNotifyReceiver(t, mdns.RcodeSuccess)
	bad, refused := dnsNotifyReceiver(t, mdns.RcodeRefused)
	cfg := dnsConfig()
	cfg.ReverseZone = ""
	cfg.NotifyTargets = []string{bad, good}
	fsm := dnsFSM(t)
	s := dnsStart(t, cfg, fsm)
	dnsRecord(t, fsm, "change", "TXT", 60, strings.Repeat("x", 20))
	dnsAwaitNotify(t, refused)
	dnsAwaitNotify(t, success)
	dnsEventually(t, func() bool {
		stats := s.Stats()
		return stats.Notify["success"] == 1 && stats.Notify["error"] == 1 && stats.NotifyTotal == 2
	})
}
