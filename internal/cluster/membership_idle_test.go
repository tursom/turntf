package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/tursom/turntf/internal/mesh"
	internalproto "github.com/tursom/turntf/internal/proto"
	"github.com/tursom/turntf/internal/store"
)

func TestMembershipBroadcastSharesGenerationAndPrefersActiveSession(t *testing.T) {
	m := newDiscoveryTestManager(t, nil)
	first := readySnapshotTestSession(m, testNodeID(2), store.DefaultMessageWindowSize)
	second := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
	first.supportsMembership, second.supportsMembership = true, true
	standby := &session{manager: m, peerID: first.peerID, connectionID: 2, supportsMembership: true, send: make(chan *internalproto.Envelope, 1)}
	m.peers[first.peerID].sessions[2] = standby
	m.broadcastMembershipUpdate()
	a, b := <-first.send, <-second.send
	if a.GetMembershipUpdate().Generation != 1 || b.GetMembershipUpdate().Generation != 1 || m.membershipGeneration != 1 {
		t.Fatal("one membership broadcast must build exactly one generation")
	}
	if len(standby.send) != 0 || m.membershipUpdatesSent != 2 {
		t.Fatal("membership broadcast duplicated a peer across active and standby sessions")
	}
	first.closed = true
	sessions := m.membershipSessions()
	if len(sessions) != 2 || (sessions[0] != standby && sessions[1] != standby) {
		t.Fatal("closed active session did not fall back to a supported standby")
	}
}

func TestMembershipLoopDebouncesChangesWithoutWaitingForPeriodicTick(t *testing.T) {
	m := newDiscoveryTestManager(t, nil)
	m.ctx, m.cancel = context.WithCancel(context.Background())
	sess := readySnapshotTestSession(m, testNodeID(2), store.DefaultMessageWindowSize)
	sess.supportsMembership = true
	m.wg.Add(1)
	go m.discoveryLoop()
	t.Cleanup(func() { m.cancel(); m.wg.Wait() })
	select {
	case <-sess.send: // 启动广播。
	case <-time.After(time.Second):
		t.Fatal("initial membership broadcast missing")
	}
	for range 100 {
		m.wakeMembershipLoop()
	}
	select {
	case update := <-sess.send:
		if update.GetMembershipUpdate().Generation != 2 {
			t.Fatal("burst was not coalesced into one membership update")
		}
	case <-time.After(2 * membershipDebounceInterval):
		t.Fatal("membership change waited for the 5 minute fallback")
	}
	if len(sess.send) != 0 {
		t.Fatal("burst queued redundant membership updates")
	}
}

func TestMembershipAdjacencyChangesWakeDiscovery(t *testing.T) {
	m := newDiscoveryTestManager(t, nil)
	observation := mesh.AdjacencyObservation{RemoteNodeID: testNodeID(2), Established: true}
	m.observeMeshAdjacency(observation)
	if len(m.membershipWake) != 1 {
		t.Fatal("established adjacency did not wake discovery")
	}
	<-m.membershipWake
	observation.Established = false
	m.observeMeshAdjacency(observation)
	if len(m.membershipWake) != 1 {
		t.Fatal("lost adjacency did not wake discovery")
	}
	<-m.membershipWake
	m.observeMeshAdjacency(observation)
	if len(m.membershipWake) != 0 {
		t.Fatal("unchanged disconnected observation woke discovery")
	}
}
