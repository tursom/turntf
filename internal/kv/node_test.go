package kv

import (
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func TestNodeTimeoutOptions(t *testing.T) {
	defaults := raft.DefaultConfig()
	for _, tc := range []struct {
		name                string
		opts                NodeOptions
		heartbeat, election time.Duration
		wantError           bool
	}{
		{name: "zero retains raft defaults", heartbeat: defaults.HeartbeatTimeout, election: defaults.ElectionTimeout},
		{name: "custom timeouts including shorter lease", opts: NodeOptions{HeartbeatTimeout: 250 * time.Millisecond, ElectionTimeout: 400 * time.Millisecond, LeaderLeaseTimeout: 100 * time.Millisecond}, heartbeat: 250 * time.Millisecond, election: 400 * time.Millisecond},
		{name: "election only", opts: NodeOptions{ElectionTimeout: 2 * time.Second}, heartbeat: defaults.HeartbeatTimeout, election: 2 * time.Second},
		{name: "lease invariant", opts: NodeOptions{HeartbeatTimeout: time.Second, LeaderLeaseTimeout: 2 * time.Second}, wantError: true},
		{name: "election invariant", opts: NodeOptions{HeartbeatTimeout: 2 * time.Second, ElectionTimeout: time.Second}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address, transport := raft.NewInmemTransport("1")
			defer transport.Close()
			tc.opts.ID, tc.opts.Address, tc.opts.Transport = "1", address, transport
			node, err := NewNode(tc.opts)
			if tc.wantError {
				if err == nil {
					node.Raft().Shutdown()
					t.Fatal("invalid raft timeouts accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer node.Raft().Shutdown()
			cfg := node.Raft().ReloadableConfig()
			if cfg.HeartbeatTimeout != tc.heartbeat || cfg.ElectionTimeout != tc.election {
				t.Fatalf("timeouts = %s/%s, want %s/%s", cfg.HeartbeatTimeout, cfg.ElectionTimeout, tc.heartbeat, tc.election)
			}
		})
	}
}
