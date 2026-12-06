package cluster

import (
	"strings"
	"testing"
)

func TestKVConsensusTimeoutDefaults(t *testing.T) {
	if got := (Config{}).WithDefaults().KVConsensus; got.HeartbeatTimeoutMs != 0 || got.ElectionTimeoutMs != 0 || got.LeaderLeaseTimeoutMs != 0 {
		t.Fatalf("disabled KV acquired timeouts: %+v", got)
	}
	cfg := Config{KVConsensus: KVConsensusConfig{Enabled: true}}
	got := cfg.WithDefaults().KVConsensus
	if got.HeartbeatTimeoutMs != 6000 || got.ElectionTimeoutMs != 6000 || got.LeaderLeaseTimeoutMs != 3000 {
		t.Fatalf("production defaults: %+v", got)
	}
	if cfg.KVConsensus.HeartbeatTimeoutMs != 0 {
		t.Fatal("WithDefaults mutated its input")
	}
	cfg.KVConsensus.ElectionTimeoutMs = 8000
	got = cfg.WithDefaults().KVConsensus
	if got.ElectionTimeoutMs != 8000 || got.HeartbeatTimeoutMs != 6000 || got.LeaderLeaseTimeoutMs != 3000 {
		t.Fatalf("partial override: %+v", got)
	}
}

func TestKVConsensusTimeoutValidation(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		heartbeat, election, lease int64
		want                       string
	}{
		{"defaults", 0, 0, 0, ""},
		{"minimum", 100, 100, 100, ""},
		{"maximum", 60000, 60000, 60000, ""},
		{"test fixture", 500, 500, 250, ""},
		{"heartbeat low", 99, 6000, 100, "heartbeat_timeout_ms"},
		{"heartbeat high", 60001, 60000, 100, "heartbeat_timeout_ms"},
		{"heartbeat negative", -1, 6000, 100, "heartbeat_timeout_ms"},
		{"election low", 100, 99, 100, "election_timeout_ms"},
		{"election high", 100, 60001, 100, "election_timeout_ms"},
		{"election negative", 100, -1, 100, "election_timeout_ms"},
		{"lease low", 100, 100, 99, "leader_lease_timeout_ms"},
		{"lease high", 60000, 60000, 60001, "leader_lease_timeout_ms"},
		{"lease negative", 100, 100, -1, "leader_lease_timeout_ms"},
		{"election shorter than heartbeat", 1000, 500, 250, "election_timeout_ms must be >="},
		{"lease longer than heartbeat", 500, 1000, 750, "leader_lease_timeout_ms must be <="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{NodeID: 1, KVConsensus: KVConsensusConfig{
				Enabled: true, GroupID: "kv", DataDir: "data", Voters: []string{"1"},
				HeartbeatTimeoutMs: tc.heartbeat, ElectionTimeoutMs: tc.election, LeaderLeaseTimeoutMs: tc.lease,
			}}
			err := cfg.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}
