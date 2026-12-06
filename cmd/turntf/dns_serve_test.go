package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mdns "github.com/miekg/dns"
	"github.com/tursom/turntf/internal/store"
)

func dnsRuntimeConfig(t *testing.T, addr string) string {
	t.Helper()
	dir := t.TempDir()
	db := filepath.Join(dir, "turntf.db")
	st, err := store.Open(db, store.Options{NodeID: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Init(context.Background()); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.toml")
	writeTestConfig(t, path, fmt.Sprintf(`
[services.http]
listen_addr = "127.0.0.1:0"
[services.dns]
enabled = true
listen_addr = %q
[store.sqlite]
db_path = %q
[cluster]
secret = "dns-runtime-cluster-secret"
[cluster.kv_consensus]
enabled = true
group_id = "dns-runtime"
data_dir = %q
bootstrap = true
voters = ["4096"]
`, addr, db, filepath.Join(dir, "kv")))
	return path
}

func TestServeRuntimeDNSStartsAndStopsBothProtocols(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	path := dnsRuntimeConfig(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	ready := make(chan struct{}, 1)
	go func() { done <- serveRuntime(ctx, path, runtimeReadyWriter{ready: ready}) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("DNS runtime shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("DNS runtime did not stop")
			return
		}
		listener, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("DNS TCP socket not released: %v", err)
		} else {
			_ = listener.Close()
		}
		packet, err := net.ListenPacket("udp", addr)
		if err != nil {
			t.Errorf("DNS UDP socket not released: %v", err)
		} else {
			_ = packet.Close()
		}
	})
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("DNS runtime did not initialize")
	}
	for _, network := range []string{"udp", "tcp"} {
		query := new(mdns.Msg)
		query.SetQuestion("turntf.", mdns.TypeSOA)
		response, _, err := (&mdns.Client{Net: network, Timeout: time.Second}).Exchange(query, addr)
		if err != nil {
			t.Fatal(err)
		}
		if !response.Authoritative || response.Rcode != mdns.RcodeSuccess || len(response.Answer) != 1 {
			t.Fatalf("unexpected %s DNS response: %v", network, response)
		}
	}
	cancel()
}

func TestServeRuntimeDNSBindFailureReleasesTCP(t *testing.T) {
	occupied, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	addr := occupied.LocalAddr().String()
	err = serveRuntime(context.Background(), dnsRuntimeConfig(t, addr), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "start DNS server: dns UDP listen") {
		t.Fatalf("unexpected DNS bind failure: %v", err)
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("DNS leaked TCP after UDP bind failure: %v", err)
	}
	_ = listener.Close()
}
