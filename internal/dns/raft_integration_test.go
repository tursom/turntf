package dns_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	mdns "github.com/miekg/dns"
	authoritative "github.com/tursom/turntf/internal/dns"
	"github.com/tursom/turntf/internal/kv"
)

// Use three actual Raft instances with TCP replication, then disconnect a
// follower. DNS must continue answering exclusively from its local FSM.
func TestDNSReadsReplicatedFollowerWithoutLeader(t *testing.T) {
	var nodes []*kv.Node
	var transports []*raft.NetworkTransport
	var peers []raft.Server
	for i := 0; i < 3; i++ {
		tr, err := raft.NewTCPTransport("127.0.0.1:0", nil, 3, time.Second, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		transports = append(transports, tr)
		id := raft.ServerID(fmt.Sprint(i + 1))
		node, err := kv.NewNode(kv.NodeOptions{ID: id, Address: tr.LocalAddr(), Transport: tr, HeartbeatTimeout: 200 * time.Millisecond, ElectionTimeout: 200 * time.Millisecond, LeaderLeaseTimeout: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, node)
		peers = append(peers, raft.Server{ID: id, Address: tr.LocalAddr(), Suffrage: raft.Voter})
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			_ = n.Raft().Shutdown().Error()
		}
		for _, tr := range transports {
			_ = tr.Close()
		}
	})
	if err := nodes[0].Bootstrap(peers); err != nil {
		t.Fatal(err)
	}
	await := func(label string, condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			if condition() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("timed out waiting for " + label)
	}
	var leader *kv.Node
	await("leader election", func() bool {
		for _, n := range nodes {
			if n.Raft().State() == raft.Leader {
				leader = n
				return true
			}
		}
		return false
	})
	apply := func(cmd kv.Command) {
		t.Helper()
		if _, err := leader.Apply(context.Background(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	for _, db := range []string{"dns", "overlay"} {
		apply(kv.Command{Op: "create_database", Database: db, Owner: "owner"})
	}
	apply(kv.Command{Op: "put", Database: "dns", Key: "zones/turntf/records/home/A", Value: []byte(`{"values":["10.250.0.4"]}`)})
	lease, _ := json.Marshal(map[string]any{"hostname": "laptop", "address": "10.250.0.10/32", "expires_at": time.Now().Add(time.Minute)})
	apply(kv.Command{Op: "put", Database: "overlay", Key: "leases/by-ip/10.250.0.10", Value: lease})
	revision := leader.FSM().Revision()
	await("replication to all followers", func() bool {
		for _, n := range nodes {
			if n.FSM().Revision() != revision {
				return false
			}
		}
		return true
	})
	for i, node := range nodes {
		if node == leader {
			continue
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		_ = listener.Close()
		server, err := authoritative.NewServer(authoritative.Config{Enabled: true, ListenAddr: addr, OverlayDatabase: "overlay", ReverseZone: "0.250.10.in-addr.arpa."}, node.FSM())
		if err != nil {
			t.Fatal(err)
		}
		if err := server.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		// An offline Raft transport cannot service a hidden query forwarding path.
		_ = transports[i].Close()
		for _, network := range []string{"udp", "tcp"} {
			for name, want := range map[string]string{"home.turntf.": "10.250.0.4", "laptop.turntf.": "10.250.0.10"} {
				request := new(mdns.Msg)
				request.SetQuestion(name, mdns.TypeA)
				response, _, err := (&mdns.Client{Net: network, Timeout: time.Second}).Exchange(request, addr)
				if err != nil {
					t.Fatal(err)
				}
				if response.Rcode != mdns.RcodeSuccess || !response.Authoritative || len(response.Answer) != 1 {
					t.Fatalf("follower %d response: %v", i, response)
				}
				if a, ok := response.Answer[0].(*mdns.A); !ok || a.A.String() != want {
					t.Fatalf("follower %d answer: %v", i, response.Answer)
				}
			}
		}
	}
}
