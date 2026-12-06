package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadServeKVConsensusTimeouts(t *testing.T) {
	for _, tc := range []struct {
		name, settings, wantError          string
		heartbeat, election, lease, commit int64
	}{
		{name: "defaults", heartbeat: 6000, election: 6000, lease: 3000, commit: 1000},
		{name: "explicit", settings: "heartbeat_timeout_ms = 8000\nelection_timeout_ms = 9000\nleader_lease_timeout_ms = 4000\ncommit_timeout_ms = 1500", heartbeat: 8000, election: 9000, lease: 4000, commit: 1500},
		{name: "zero", settings: "heartbeat_timeout_ms = 0\nelection_timeout_ms = 0\nleader_lease_timeout_ms = 0\ncommit_timeout_ms = 0", heartbeat: 6000, election: 6000, lease: 3000, commit: 1000},
		{name: "negative", settings: "heartbeat_timeout_ms = -1", wantError: "heartbeat_timeout_ms must be between"},
		{name: "commit too low", settings: "commit_timeout_ms = 49", wantError: "commit_timeout_ms must be between"},
		{name: "election invariant", settings: "election_timeout_ms = 1000", wantError: "election_timeout_ms must be >="},
		{name: "lease invariant", settings: "leader_lease_timeout_ms = 7000", wantError: "leader_lease_timeout_ms must be <="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			writeTestConfig(t, path, `[services.http]
listen_addr = ":8080"
[cluster.kv_consensus]
enabled = true
group_id = "kv"
data_dir = "./data/kv"
voters = ["4096"]
`+tc.settings)
			cfg, err := loadServeRuntimeConfig(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("want %q, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			kv := cfg.Cluster.KVConsensus
			if kv.HeartbeatTimeoutMs != tc.heartbeat || kv.ElectionTimeoutMs != tc.election || kv.LeaderLeaseTimeoutMs != tc.lease || kv.CommitTimeoutMs != tc.commit {
				t.Fatalf("runtime timeouts: %+v", kv)
			}
		})
	}
}
