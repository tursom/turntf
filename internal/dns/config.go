// Package dns implements optional authoritative DNS over the local Raft KV replica.
package dns

import (
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"

	mdns "github.com/miekg/dns"
)

type Config struct {
	Enabled          bool     `toml:"enabled"`
	ListenAddr       string   `toml:"listen_addr"`
	Zone             string   `toml:"zone"`
	KVDatabase       string   `toml:"kv_database"`
	OverlayDatabase  string   `toml:"overlay_database"`
	DefaultTTL       uint32   `toml:"default_ttl"`
	DynamicTTL       uint32   `toml:"dynamic_ttl"`
	ReverseZone      string   `toml:"reverse_zone"`
	AXFRAllowedCIDRs []string `toml:"axfr_allowed_cidrs"`
	NotifyTargets    []string `toml:"notify_targets"`
}

func (c Config) Normalize() (Config, error) {
	if !c.Enabled {
		return c, nil
	}
	if c.ListenAddr == "" {
		c.ListenAddr = "127.0.0.1:5353"
	}
	if c.Zone == "" {
		c.Zone = "turntf."
	}
	if c.KVDatabase == "" {
		c.KVDatabase = "dns"
	}
	if c.DefaultTTL == 0 {
		c.DefaultTTL = 60
	}
	if c.DynamicTTL == 0 {
		c.DynamicTTL = 30
	}
	c.ListenAddr = strings.TrimSpace(c.ListenAddr)
	c.Zone = canonical(c.Zone)
	c.KVDatabase = strings.TrimSpace(c.KVDatabase)
	c.OverlayDatabase = strings.TrimSpace(c.OverlayDatabase)
	if err := validAddress(c.ListenAddr); err != nil {
		return c, fmt.Errorf("dns listen_addr: %w", err)
	}
	if !validName(c.Zone) || c.Zone == "." || c.KVDatabase == "" {
		return c, fmt.Errorf("dns: invalid zone or kv_database")
	}
	if c.DefaultTTL > 86400 || c.DynamicTTL > 86400 {
		return c, fmt.Errorf("dns: TTL must be in 1..86400")
	}
	if strings.TrimSpace(c.ReverseZone) != "" {
		c.ReverseZone = canonical(c.ReverseZone)
		if !validName(c.ReverseZone) || !strings.HasSuffix(c.ReverseZone, ".in-addr.arpa.") || c.ReverseZone == c.Zone {
			return c, fmt.Errorf("dns: invalid reverse_zone")
		}
	} else {
		c.ReverseZone = ""
	}
	for _, v := range c.AXFRAllowedCIDRs {
		if _, err := netip.ParsePrefix(v); err != nil {
			return c, fmt.Errorf("dns axfr_allowed_cidrs: %w", err)
		}
	}
	for _, v := range c.NotifyTargets {
		if err := validAddress(v); err != nil {
			return c, fmt.Errorf("dns notify_targets: %w", err)
		}
	}
	return c, nil
}

func validAddress(v string) error {
	host, port, err := net.SplitHostPort(v)
	if err != nil {
		return err
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("invalid port %q", port)
	}
	if host != "" {
		if _, err := netip.ParseAddr(host); err != nil && !validName(mdns.Fqdn(host)) {
			return fmt.Errorf("invalid host %q", host)
		}
	}
	return nil
}
func canonical(s string) string { return strings.ToLower(mdns.Fqdn(strings.TrimSpace(s))) }
func validName(s string) bool {
	_, ok := mdns.IsDomainName(s)
	if !ok || len(s) > 254 {
		return false
	}
	for _, label := range strings.Split(strings.TrimSuffix(s, "."), ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
				return false
			}
		}
	}
	return true
}

func validHostname(s string) bool {
	if len(s) == 0 || len(s) > 63 || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return s != "ns1" && s != "localhost"
}
