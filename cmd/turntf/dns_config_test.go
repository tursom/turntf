package main

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tursom/turntf/internal/dns"
)

const dnsTestKVConfig = `
[cluster]
secret = "dns-cluster-secret"
[cluster.kv_consensus]
enabled = true
group_id = "kv"
data_dir = "./data/kv"
voters = ["4096"]
`

func TestLoadServeDNSConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	writeTestConfig(t, path, `[services.http]
listen_addr = ":8080"
[services.dns]
enabled = true
listen_addr = "127.0.0.1:5354"
zone = " TuRnTf "
kv_database = " custom-dns "
overlay_database = " overlay-production "
default_ttl = 120
dynamic_ttl = 15
reverse_zone = "0.250.10.IN-ADDR.ARPA"
axfr_allowed_cidrs = ["127.0.0.1/32", "::1/128"]
notify_targets = ["127.0.0.1:53", "[::1]:5353"]
`+dnsTestKVConfig)
	cfg, err := loadServeRuntimeConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	want := dns.Config{
		Enabled:          true,
		ListenAddr:       "127.0.0.1:5354",
		Zone:             "turntf.",
		KVDatabase:       "custom-dns",
		OverlayDatabase:  "overlay-production",
		DefaultTTL:       120,
		DynamicTTL:       15,
		ReverseZone:      "0.250.10.in-addr.arpa.",
		AXFRAllowedCIDRs: []string{"127.0.0.1/32", "::1/128"},
		NotifyTargets:    []string{"127.0.0.1:53", "[::1]:5353"},
	}
	if !reflect.DeepEqual(cfg.Services.DNS, want) {
		t.Fatalf("DNS runtime config: got %+v, want %+v", cfg.Services.DNS, want)
	}
	if !cfg.Cluster.KVConsensus.Enabled || !cfg.Cluster.Enabled() {
		t.Fatal("DNS config must retain an enabled cluster manager and KV consensus")
	}
}

func TestLoadServeDNSConfigDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	writeTestConfig(t, path, `[services.http]
listen_addr = ":8080"
[services.dns]
enabled = true
`+dnsTestKVConfig)
	cfg, err := loadServeRuntimeConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	d := cfg.Services.DNS
	if !d.Enabled || d.ListenAddr != "127.0.0.1:5353" || d.Zone != "turntf." || d.KVDatabase != "dns" || d.DefaultTTL != 60 || d.DynamicTTL != 30 {
		t.Fatalf("unexpected enabled DNS defaults: %+v", d)
	}
	if d.OverlayDatabase != "" || d.ReverseZone != "" || len(d.AXFRAllowedCIDRs) != 0 || len(d.NotifyTargets) != 0 {
		t.Fatalf("optional DNS features must remain disabled by default: %+v", d)
	}
}

func TestLoadServeDNSConfigDisabled(t *testing.T) {
	for _, settings := range []string{
		"",
		`[services.dns]
enabled = false
listen_addr = "invalid"
zone = "invalid..zone"
kv_database = " "
default_ttl = 86401
dynamic_ttl = 86401
reverse_zone = "invalid"
axfr_allowed_cidrs = ["invalid"]
notify_targets = ["invalid"]
`,
	} {
		path := filepath.Join(t.TempDir(), "config.toml")
		writeTestConfig(t, path, "[services.http]\nlisten_addr = \":8080\"\n"+settings)
		cfg, err := loadServeRuntimeConfig(path)
		if err != nil {
			t.Fatalf("disabled DNS must skip validation and KV dependency: %v", err)
		}
		if cfg.Services.DNS.Enabled || cfg.Cluster.Enabled() || cfg.Cluster.KVConsensus.Enabled {
			t.Fatalf("DNS or cluster unexpectedly enabled: %+v", cfg)
		}
	}
}

func TestLoadServeDNSConfigRejectsInvalid(t *testing.T) {
	for _, tc := range []struct {
		name, settings, cluster, wantError string
	}{
		{name: "missing KV", wantError: "cluster.kv_consensus.enabled = true"},
		{name: "disabled KV", cluster: strings.Replace(dnsTestKVConfig, "enabled = true", "enabled = false", 1), wantError: "cluster.kv_consensus.enabled = true"},
		{name: "missing manager", cluster: strings.Replace(dnsTestKVConfig, `secret = "dns-cluster-secret"`, `secret = ""`, 1), wantError: "cluster manager"},
		{name: "listen address", settings: `listen_addr = "invalid"`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "zero port", settings: `listen_addr = "127.0.0.1:0"`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "large port", settings: `listen_addr = "127.0.0.1:65536"`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "zone", settings: `zone = "invalid..zone"`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "database", settings: `kv_database = " "`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "static TTL", settings: `default_ttl = 86401`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "dynamic TTL", settings: `dynamic_ttl = 86401`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "reverse zone", settings: `reverse_zone = "invalid..arpa"`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "CIDR", settings: `axfr_allowed_cidrs = ["127.0.0.1/33"]`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "NOTIFY target", settings: `notify_targets = ["127.0.0.1"]`, cluster: dnsTestKVConfig, wantError: "services.dns"},
		{name: "unknown field", settings: `listen_adrr = "127.0.0.1:5353"`, cluster: dnsTestKVConfig, wantError: "unknown fields services.dns.listen_adrr"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			writeTestConfig(t, path, "[services.http]\nlisten_addr = \":8080\"\n[services.dns]\nenabled = true\n"+tc.settings+"\n"+tc.cluster)
			_, err := loadServeRuntimeConfig(path)
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("want error containing %q, got %v", tc.wantError, err)
			}
		})
	}
}
