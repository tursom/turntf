package dns

import (
	"reflect"
	"strings"
	"testing"
)

func TestConfigNormalize(t *testing.T) {
	t.Run("disabled bypasses validation", func(t *testing.T) {
		cfg := Config{ListenAddr: "not an address", Zone: "bad..zone", KVDatabase: " ", DefaultTTL: 90000, AXFRAllowedCIDRs: []string{"bad"}, NotifyTargets: []string{"bad"}}
		got, err := cfg.Normalize()
		if err != nil || !reflect.DeepEqual(got, cfg) {
			t.Fatalf("disabled config changed or rejected: %+v, %v", got, err)
		}
	})
	t.Run("defaults", func(t *testing.T) {
		got, err := (Config{Enabled: true}).Normalize()
		if err != nil {
			t.Fatal(err)
		}
		want := Config{Enabled: true, ListenAddr: "127.0.0.1:5353", Zone: "turntf.", KVDatabase: "dns", DefaultTTL: 60, DynamicTTL: 30}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})
	t.Run("canonical names and boundaries", func(t *testing.T) {
		cfg := Config{Enabled: true, ListenAddr: " [::1]:65535 ", Zone: " TuRnTf ", KVDatabase: " dns ", OverlayDatabase: " overlay ", ReverseZone: " 0.250.10.IN-ADDR.ARPA ", DefaultTTL: 1, DynamicTTL: 86400, AXFRAllowedCIDRs: []string{"127.0.0.1/32", "::1/128"}, NotifyTargets: []string{"localhost:1", "[::1]:65535"}}
		got, err := cfg.Normalize()
		if err != nil {
			t.Fatal(err)
		}
		if got.ListenAddr != "[::1]:65535" || got.Zone != "turntf." || got.KVDatabase != "dns" || got.OverlayDatabase != "overlay" || got.ReverseZone != "0.250.10.in-addr.arpa." || got.DefaultTTL != 1 || got.DynamicTTL != 86400 {
			t.Fatalf("not normalized: %+v", got)
		}
		again, err := got.Normalize()
		if err != nil || !reflect.DeepEqual(again, got) {
			t.Fatalf("normalization not idempotent: %+v, %v", again, err)
		}
	})
	for _, tc := range []struct {
		name string
		edit func(*Config)
	}{
		{"missing port", func(c *Config) { c.ListenAddr = "127.0.0.1" }},
		{"zero port", func(c *Config) { c.ListenAddr = "127.0.0.1:0" }},
		{"negative port", func(c *Config) { c.ListenAddr = "127.0.0.1:-1" }},
		{"too large port", func(c *Config) { c.ListenAddr = "127.0.0.1:65536" }},
		{"nonnumeric port", func(c *Config) { c.ListenAddr = "127.0.0.1:dns" }},
		{"invalid host", func(c *Config) { c.ListenAddr = "bad host:53" }},
		{"root zone", func(c *Config) { c.Zone = "." }},
		{"whitespace zone", func(c *Config) { c.Zone = " " }},
		{"empty label", func(c *Config) { c.Zone = "a..turntf" }},
		{"long label", func(c *Config) { c.Zone = strings.Repeat("a", 64) + ".turntf" }},
		{"long domain", func(c *Config) { c.Zone = strings.Repeat(strings.Repeat("a", 63)+".", 4) }},
		{"wildcard zone", func(c *Config) { c.Zone = "*.turntf" }},
		{"blank database", func(c *Config) { c.KVDatabase = " " }},
		{"static TTL too large", func(c *Config) { c.DefaultTTL = 86401 }},
		{"dynamic TTL too large", func(c *Config) { c.DynamicTTL = 86401 }},
		{"invalid reverse", func(c *Config) { c.ReverseZone = "reverse.turntf" }},
		{"same reverse and forward", func(c *Config) { c.Zone = "0.250.10.in-addr.arpa"; c.ReverseZone = c.Zone }},
		{"invalid CIDR", func(c *Config) { c.AXFRAllowedCIDRs = []string{"127.0.0.1"} }},
		{"CIDR prefix overflow", func(c *Config) { c.AXFRAllowedCIDRs = []string{"127.0.0.1/33"} }},
		{"notify missing port", func(c *Config) { c.NotifyTargets = []string{"127.0.0.1"} }},
		{"notify zero port", func(c *Config) { c.NotifyTargets = []string{"127.0.0.1:0"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Enabled: true}
			tc.edit(&cfg)
			if _, err := cfg.Normalize(); err == nil {
				t.Fatalf("accepted invalid config: %+v", cfg)
			}
		})
	}
}

func TestDynamicHostnameValidation(t *testing.T) {
	for _, name := range []string{"a", "0", "a-b", strings.Repeat("x", 63)} {
		if !validHostname(name) {
			t.Errorf("rejected %q", name)
		}
	}
	for _, name := range []string{"", "ns1", "localhost", "-a", "a-", "a.b", "a_b", "A", "a b", "主机", strings.Repeat("x", 64)} {
		if validHostname(name) {
			t.Errorf("accepted %q", name)
		}
	}
}
