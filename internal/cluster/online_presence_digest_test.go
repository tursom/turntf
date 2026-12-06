package cluster

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/tursom/turntf/internal/app"
	"github.com/tursom/turntf/internal/mesh"
	internalproto "github.com/tursom/turntf/internal/proto"
	"github.com/tursom/turntf/internal/store"
)

func TestPresenceDigestDetectsMissingDeltaAfterNewerGeneration(t *testing.T) {
	sender := newOnlinePresenceUpdateTestManager(t)
	receiver := newOnlinePresenceUpdateTestManager(t)
	sender.cfg.NodeID = testNodeID(2)
	first := store.UserKey{NodeID: sender.cfg.NodeID, UserID: 1001}
	second := first
	for second.UserID++; onlinePresenceShardIndex(second) != onlinePresenceShardIndex(first); second.UserID++ {
	}
	register := func(user store.UserKey) {
		sender.RegisterLocalSession(store.OnlineSession{User: user, SessionRef: store.SessionRef{ServingNodeID: sender.cfg.NodeID, SessionID: "test"}, Transport: "ws"}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: "user"})
	}
	register(first)
	for i := 0; i < onlinePresenceShardCount; i++ {
		if _, err := receiver.applyOnlinePresenceUpdate(sender.takeAuthoritativePresenceShard(i)); err != nil {
			t.Fatal(err)
		}
	}
	shard := onlinePresenceShardIndex(first)
	sender.UnregisterLocalSession(first, store.SessionRef{ServingNodeID: sender.cfg.NodeID, SessionID: "test"})
	_ = sender.takeOnlinePresenceDelta(shard) // 模拟该删除增量丢失。
	register(second)
	if _, err := receiver.applyOnlinePresenceUpdate(sender.takeOnlinePresenceDelta(shard)); err != nil {
		t.Fatal(err)
	}
	assertRemotePresenceUser(t, receiver, first, true)
	sender.mu.Lock()
	digest := sender.presenceControlLocked(internalproto.OnlinePresenceUpdateMode_ONLINE_PRESENCE_UPDATE_MODE_DIGEST)
	digest.StateDigest = sender.presenceDigestLocked(sender.cfg.NodeID)
	sender.mu.Unlock()
	if _, err := receiver.applyOnlinePresenceUpdate(digest); err != nil {
		t.Fatal(err)
	}
	if _, ok := receiver.pendingPresenceRepairs[presenceRepairKey{nodeID: sender.cfg.NodeID}]; !ok {
		t.Fatal("higher generation hid a missed delta from digest repair")
	}
	for i := 0; i < onlinePresenceShardCount; i++ {
		sender.mu.Lock()
		full := sender.snapshotPresenceShardLocked(i)
		sender.mu.Unlock()
		if _, err := receiver.applyOnlinePresenceUpdate(full); err != nil {
			t.Fatal(err)
		}
	}
	assertRemotePresenceUser(t, receiver, first, false)
	assertRemotePresenceUser(t, receiver, second, true)
	if !bytes.Equal(digest.StateDigest, receiver.presenceDigestLocked(sender.cfg.NodeID)) {
		t.Fatal("digest did not converge after authoritative repair")
	}
	clear(receiver.pendingPresenceRepairs)
	if _, err := receiver.applyOnlinePresenceUpdate(digest); err != nil || len(receiver.pendingPresenceRepairs) != 0 {
		t.Fatalf("unchanged state requested redundant repair: %v", err)
	}
	// 发给某个邻居的全量修复不能吞掉其他邻居尚未收到的增量。
	if len(sender.dirtyPresenceUsersByShard[shard]) != 0 {
		t.Fatal("test delta was not consumed")
	}
	register(first)
	sender.mu.Lock()
	_ = sender.snapshotPresenceShardLocked(shard)
	sender.mu.Unlock()
	if sender.takeOnlinePresenceDelta(shard) == nil {
		t.Fatal("targeted full repair swallowed dirty user delta")
	}
}

func TestPresenceDigestRepairAcrossRealDirectNodes(t *testing.T) {
	source, target := startMeshManagerPair(t, true)
	waitForMeshRoute(t, source, target.cfg.NodeID, mesh.TrafficControlCritical)
	waitForMeshRoute(t, target, source.cfg.NodeID, mesh.TrafficControlCritical)
	user := store.UserKey{NodeID: target.cfg.NodeID, UserID: 9001}
	target.RegisterLocalSession(store.OnlineSession{User: user, SessionRef: store.SessionRef{ServingNodeID: target.cfg.NodeID, SessionID: "digest-repair"}, Transport: "ws"}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: "digest-repair"})
	waitFor(t, 2*time.Second, func() bool {
		p, _ := source.QueryOnlineUserPresence(context.Background(), user)
		return len(p) == 1
	})
	if !target.MeshRuntime().runtime.SupportsPresenceDigest(source.cfg.NodeID) {
		t.Fatal("new direct peer did not negotiate digest")
	}
	source.mu.Lock()
	delete(source.onlinePresenceByUser, user)
	source.mu.Unlock()
	target.broadcastPresenceDigest()
	waitFor(t, 2*time.Second, func() bool {
		p, _ := source.QueryOnlineUserPresence(context.Background(), user)
		return len(p) == 1 && p[0].ServingNodeID == target.cfg.NodeID
	})
	waitFor(t, 2*time.Second, func() bool {
		target.mu.Lock()
		defer target.mu.Unlock()
		return !target.presenceFullSending[source.cfg.NodeID]
	})
	stats := target.meshStatusSnapshot().PresenceSync
	if stats.DigestSent == 0 || stats.RepairRequestsReceived == 0 || stats.FullSent < onlinePresenceShardCount {
		t.Fatalf("actual repair did not use negotiated digest/request: %+v", stats)
	}
}

func TestPresenceControlRejectsMalformedAndStaleMessages(t *testing.T) {
	m := newOnlinePresenceUpdateTestManager(t)
	base := &internalproto.OnlinePresenceUpdate{OriginNodeId: testNodeID(2), RuntimeEpoch: 100, Generation: 1, ShardCount: onlinePresenceShardCount, Mode: internalproto.OnlinePresenceUpdateMode_ONLINE_PRESENCE_UPDATE_MODE_DIGEST, StateDigest: make([]byte, 31)}
	if _, err := m.applyOnlinePresenceUpdate(base); err == nil || len(m.pendingPresenceRepairs) != 0 {
		t.Fatal("malformed digest was accepted")
	}
	base.StateDigest = make([]byte, 32)
	m.remoteRuntimeEpochs[base.OriginNodeId] = 101
	if _, err := m.applyOnlinePresenceUpdate(base); err != nil || len(m.pendingPresenceRepairs) != 0 {
		t.Fatal("old epoch digest triggered repair")
	}
}

func TestPresenceDigestSelfProofClearsSuspicionAndRestartResendsLocalDigest(t *testing.T) {
	m := newOnlinePresenceUpdateTestManager(t)
	origin := testNodeID(2)
	m.remoteRuntimeEpochs[origin], m.onlinePresenceEpochs[origin] = 100, 100
	key := disconnectSuspicionKey{targetNodeID: origin, runtimeEpoch: 100}
	m.disconnectSuspicions[key] = disconnectSuspicionState{deadline: time.Now().Add(-time.Second)}
	digest := &internalproto.OnlinePresenceUpdate{OriginNodeId: origin, RuntimeEpoch: 100, Generation: 1, ShardCount: onlinePresenceShardCount, Mode: internalproto.OnlinePresenceUpdateMode_ONLINE_PRESENCE_UPDATE_MODE_DIGEST, StateDigest: m.presenceDigestLocked(origin)}
	if err := m.handlePresenceControl(digest); err != nil {
		t.Fatal(err)
	}
	if len(m.disconnectSuspicions) != 0 || len(m.pendingPresenceRepairs) != 0 {
		t.Fatal("matching digest did not silently prove liveness")
	}
	m.presenceDigestTargets = map[int64]struct{}{origin: {}}
	digest.RuntimeEpoch++
	if err := m.handlePresenceControl(digest); err != nil {
		t.Fatal(err)
	}
	if _, sent := m.presenceDigestTargets[origin]; sent {
		t.Fatal("restarted multi-hop peer retained initial local digest marker")
	}
}

func TestPresenceInitialDigestReachesNewMultiHopTargetsAndThenStaysSilent(t *testing.T) {
	a, _, c := startLinearMeshManagers(t)
	waitForMeshRoute(t, a, c.cfg.NodeID, mesh.TrafficControlCritical)
	waitFor(t, 3*time.Second, func() bool {
		c.mu.Lock()
		_, targetSeen := c.presenceDigestTargets[a.cfg.NodeID]
		ready := targetSeen && len(c.presenceDigestTargets) == 2 && len(c.presenceFullSending) == 0
		c.mu.Unlock()
		a.mu.Lock()
		hasMirror := a.loggedInUsersByNode[c.cfg.NodeID] != nil
		a.mu.Unlock()
		return ready && hasMirror
	})
	c.mu.Lock()
	before, generations := c.presenceSync, c.localPresenceGenerations
	c.mu.Unlock()
	for range 10 {
		c.syncNewPresenceDigestTargets()
	}
	c.mu.Lock()
	after, afterGenerations := c.presenceSync, c.localPresenceGenerations
	c.mu.Unlock()
	if before.DigestSent != after.DigestSent || generations != afterGenerations {
		t.Fatal("stable topology rebuilt or resent initial presence state")
	}
}
