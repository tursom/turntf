package dns

import (
	"context"
	"testing"

	mdns "github.com/miekg/dns"
	"github.com/tursom/turntf/internal/kv"
)

type dnsStartupWatchSource struct {
	*kv.FSM
	onWatch func()
}

func (source dnsStartupWatchSource) Watch(database, prefix string) kv.Watch {
	watch := source.FSM.Watch(database, prefix)
	source.onWatch()
	return watch
}

func TestNotifyQueryRebuildBeforeLoopStarts(t *testing.T) {
	target, received := dnsNotifyReceiver(t, mdns.RcodeSuccess)
	cfg := dnsConfig()
	cfg.ReverseZone = ""
	cfg.NotifyTargets = []string{target}
	cfg.ListenAddr = dnsListenAddress(t)
	fsm := dnsFSM(t)
	var server *Server
	var before, after uint32
	source := dnsStartupWatchSource{FSM: fsm, onWatch: func() {
		// This models a query being scheduled after subscription but before the
		// notification goroutine. No timing assumptions or sleeps are needed.
		before = server.Stats().ZoneSerial["turntf."]
		dnsRecord(t, fsm, "startup", "A", 60, "10.250.0.1")
		after = server.Stats().ZoneSerial["turntf."]
	}}
	server = dnsServer(t, cfg, source)
	if err := server.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatal("test did not rebuild the startup snapshot")
	}
	dnsAwaitNotify(t, received)
	dnsEventually(t, func() bool { return server.Stats().Notify["success"] == 1 })
}
