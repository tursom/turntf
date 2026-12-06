package cluster

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tursom/turntf/internal/app"
	"github.com/tursom/turntf/internal/mesh"
	"github.com/tursom/turntf/internal/store"
)

func TestManagerQueryLoggedInUsersUsesMeshMultiHop(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	mgrC.SetLoggedInUsersProvider(func(context.Context) ([]app.LoggedInUserSummary, error) {
		return []app.LoggedInUserSummary{{
			NodeID:   testNodeID(3),
			UserID:   2048,
			Username: "mesh-user",
		}}, nil
	})
	registerTestLoggedInUser(mgrC, store.UserKey{NodeID: testNodeID(3), UserID: 2048}, "mesh-user")

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)

	var users []app.LoggedInUserSummary
	waitFor(t, 5*time.Second, func() bool {
		var err error
		users, err = mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
		return err == nil && len(users) == 1
	})
	if len(users) != 1 || users[0].NodeID != testNodeID(3) || users[0].UserID != 2048 || users[0].Username != "mesh-user" {
		t.Fatalf("unexpected users: %+v", users)
	}
}

func TestManagerPresencePropagationAndResolveUserSessionsUsesMeshMultiHop(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	user := store.UserKey{NodeID: testNodeID(3), UserID: 4097}
	session := store.OnlineSession{
		User:             user,
		SessionRef:       store.SessionRef{ServingNodeID: testNodeID(3), SessionID: "sess-c-1"},
		Transport:        "ws",
		TransientCapable: true,
	}

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)
	waitForMeshRoute(t, mgrC, testNodeID(1), mesh.TrafficControlCritical)

	mgrC.RegisterLocalSession(session, app.LoggedInUserSummary{
		NodeID: user.NodeID, UserID: user.UserID, Username: "mesh-user",
	})

	waitFor(t, 5*time.Second, func() bool {
		presence, err := mgrA.QueryOnlineUserPresence(context.Background(), user)
		return err == nil && len(presence) == 1 && presence[0].ServingNodeID == testNodeID(3) && presence[0].SessionCount == 1
	})

	sessions, err := mgrA.ResolveUserSessions(context.Background(), user)
	if err != nil {
		t.Fatalf("resolve user sessions via mesh: %v", err)
	}
	if len(sessions) != 1 || sessions[0].SessionRef != session.SessionRef || sessions[0].Transport != "ws" {
		t.Fatalf("unexpected resolved user sessions: %+v", sessions)
	}
}

func TestManagerResolveUserSessionsRecoversAfterTargetManagerRestart(t *testing.T) {
	stA := newReplicationTestStore(t, "session-restart-a", 1)
	cfgA := Config{
		NodeID:            testNodeID(1),
		AdvertisePath:     websocketPath,
		ClusterSecret:     "secret",
		MessageWindowSize: store.DefaultMessageWindowSize,
		MaxClockSkewMs:    DefaultMaxClockSkewMs,
		DiscoveryDisabled: true,
	}
	mgrA, err := NewManager(cfgA, stA)
	if err != nil {
		t.Fatalf("new manager A: %v", err)
	}
	serverA := newClusterHTTPTestServer(t, mgrA.Handler())
	if err := mgrA.Start(context.Background()); err != nil {
		t.Fatalf("start manager A: %v", err)
	}
	t.Cleanup(func() { _ = mgrA.Close() })

	stRelay := newReplicationTestStore(t, "session-restart-relay", 2)
	mgrRelay, err := NewManager(Config{
		NodeID:            testNodeID(2),
		AdvertisePath:     websocketPath,
		ClusterSecret:     "secret",
		MessageWindowSize: store.DefaultMessageWindowSize,
		MaxClockSkewMs:    DefaultMaxClockSkewMs,
		DiscoveryDisabled: true,
		Peers: []Peer{{
			URL: websocketURL(serverA.URL) + websocketPath,
		}},
	}, stRelay)
	if err != nil {
		t.Fatalf("new relay manager: %v", err)
	}
	serverRelay := newClusterHTTPTestServer(t, mgrRelay.Handler())
	if err := mgrRelay.Start(context.Background()); err != nil {
		t.Fatalf("start relay manager: %v", err)
	}
	t.Cleanup(func() { _ = mgrRelay.Close() })

	startB := func(name string) (*Manager, func()) {
		t.Helper()
		stB := newReplicationTestStore(t, name, 3)
		mgrB, newErr := NewManager(Config{
			NodeID:            testNodeID(3),
			AdvertisePath:     websocketPath,
			ClusterSecret:     "secret",
			MessageWindowSize: store.DefaultMessageWindowSize,
			MaxClockSkewMs:    DefaultMaxClockSkewMs,
			DiscoveryDisabled: true,
			Peers: []Peer{{
				URL: websocketURL(serverRelay.URL) + websocketPath,
			}},
		}, stB)
		if newErr != nil {
			t.Fatalf("new manager B: %v", newErr)
		}
		serverB := newClusterHTTPTestServer(t, mgrB.Handler())
		if newErr = mgrB.Start(context.Background()); newErr != nil {
			t.Fatalf("start manager B: %v", newErr)
		}
		closeB := func() {
			_ = mgrB.Close()
			serverB.Close()
		}
		t.Cleanup(closeB)
		return mgrB, closeB
	}

	user := store.UserKey{NodeID: testNodeID(3), UserID: 4201}
	oldRef := store.SessionRef{ServingNodeID: testNodeID(3), SessionID: "before-restart"}
	mgrB1, closeB1 := startB("session-restart-b1")
	waitForMeshRoute(t, mgrA, mgrB1.cfg.NodeID, mesh.TrafficControlQuery)
	waitForMeshRoute(t, mgrB1, mgrA.cfg.NodeID, mesh.TrafficControlQuery)
	mgrB1.RegisterLocalSession(store.OnlineSession{
		User: user, SessionRef: oldRef, Transport: "ws", TransientCapable: true,
	}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: "restart-user"})
	waitFor(t, 5*time.Second, func() bool {
		mgrA.mu.Lock()
		defer mgrA.mu.Unlock()
		return mgrA.onlinePresenceEpochs[mgrB1.cfg.NodeID] == mgrB1.localRuntimeEpoch
	})
	oldSessions, err := mgrA.ResolveUserSessions(context.Background(), user)
	if err != nil || len(oldSessions) != 1 || oldSessions[0].SessionRef != oldRef {
		t.Fatalf("resolve before restart: sessions=%+v err=%v", oldSessions, err)
	}
	oldEpoch := mgrB1.localRuntimeEpoch
	closeB1()

	mgrB2, _ := startB("session-restart-b2")
	if mgrB2.localRuntimeEpoch <= oldEpoch {
		t.Fatalf("manager restart did not advance runtime epoch: old=%d new=%d", oldEpoch, mgrB2.localRuntimeEpoch)
	}
	waitForMeshRoute(t, mgrA, mgrB2.cfg.NodeID, mesh.TrafficControlQuery)
	waitForMeshRoute(t, mgrB2, mgrA.cfg.NodeID, mesh.TrafficControlQuery)
	newRef := store.SessionRef{ServingNodeID: testNodeID(3), SessionID: "after-restart"}
	mgrB2.RegisterLocalSession(store.OnlineSession{
		User: user, SessionRef: newRef, Transport: "ws", TransientCapable: true,
	}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: "restart-user"})
	waitFor(t, 5*time.Second, func() bool {
		mgrA.mu.Lock()
		defer mgrA.mu.Unlock()
		return mgrA.onlinePresenceEpochs[mgrB2.cfg.NodeID] == mgrB2.localRuntimeEpoch
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	newSessions, err := mgrA.ResolveUserSessions(ctx, user)
	if err != nil {
		t.Fatalf("resolve after restart: %v", err)
	}
	if len(newSessions) != 1 || newSessions[0].SessionRef != newRef {
		t.Fatalf("unexpected sessions after restart: %+v", newSessions)
	}
	mgrA.mu.Lock()
	pending := len(mgrA.pendingResolveSessions)
	mgrA.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending resolve queries leaked after restart recovery: %d", pending)
	}
}

func TestManagerPresenceDigestRepairsMissedDeltaAcrossMultipleHops(t *testing.T) {
	mgrA, _, mgrC := startLinearMeshManagers(t)
	user := store.UserKey{NodeID: testNodeID(3), UserID: 4098}
	registerTestLoggedInUser(mgrC, user, "repair-user")

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)
	waitFor(t, 5*time.Second, func() bool {
		presence, err := mgrA.QueryOnlineUserPresence(context.Background(), user)
		return err == nil && len(presence) == 1
	})

	shardKey := onlinePresenceShardKey{originNodeID: mgrC.cfg.NodeID, shardIndex: uint32(onlinePresenceShardIndex(user))}
	mgrA.mu.Lock()
	mgrA.removeRemotePresenceUserLocked(shardKey, user)
	mgrA.mu.Unlock()

	presence, err := mgrA.QueryOnlineUserPresence(context.Background(), user)
	if err != nil {
		t.Fatalf("query cleared presence: %v", err)
	}
	if len(presence) != 0 {
		t.Fatalf("expected simulated missed delta to leave no presence, got %+v", presence)
	}

	decision, ok := mgrC.MeshRuntime().DescribeRoute(mgrA.cfg.NodeID, mesh.TrafficControlCritical)
	if !ok || decision.NextHopNodeID == mgrA.cfg.NodeID {
		t.Fatal("presence digest repair must exercise a multi-hop route")
	}
	mgrC.broadcastPresenceDigest()
	waitFor(t, 5*time.Second, func() bool {
		presence, queryErr := mgrA.QueryOnlineUserPresence(context.Background(), user)
		return queryErr == nil && len(presence) == 1 && presence[0].ServingNodeID == mgrC.cfg.NodeID
	})
	waitFor(t, 2*time.Second, func() bool {
		mgrC.mu.Lock()
		defer mgrC.mu.Unlock()
		return !mgrC.presenceFullSending[mgrA.cfg.NodeID]
	})
	stats := mgrC.meshStatusSnapshot().PresenceSync
	if stats.DigestSent == 0 || stats.RepairRequestsReceived == 0 || stats.FullSent < onlinePresenceShardCount {
		t.Fatalf("multi-hop repair did not use digest/request/full shards: %+v", stats)
	}
}

func TestManagerPresencePropagationIncludesTransitNodeOrigin(t *testing.T) {
	t.Parallel()

	mgrA, mgrB, mgrC := startLinearMeshManagers(t)
	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)
	waitForMeshRoute(t, mgrC, testNodeID(1), mesh.TrafficControlCritical)

	middleUser := store.UserKey{NodeID: testNodeID(2), UserID: 4101}
	registerTestLoggedInUser(mgrB, middleUser, "middle-user")
	endUser := store.UserKey{NodeID: testNodeID(3), UserID: 4102}
	registerTestLoggedInUser(mgrC, endUser, "end-user")

	waitFor(t, 5*time.Second, func() bool {
		middle, middleErr := mgrA.QueryLoggedInUsers(context.Background(), testNodeID(2))
		end, endErr := mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
		return middleErr == nil && endErr == nil && len(middle) == 1 && len(end) == 1
	})
}

func TestManagerRoutesTransientPacketViaMeshMultiHop(t *testing.T) {
	t.Parallel()

	mgrA, mgrB, mgrC := startLinearMeshManagers(t)
	_ = mgrB
	delivered := make(chan store.TransientPacket, 1)
	mgrC.SetTransientHandler(func(packet store.TransientPacket) bool {
		delivered <- packet
		return true
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficTransientInteractive)

	packet := store.TransientPacket{
		PacketID:     88,
		SourceNodeID: testNodeID(1),
		TargetNodeID: testNodeID(3),
		Recipient:    store.UserKey{NodeID: testNodeID(3), UserID: 99},
		Sender:       store.UserKey{NodeID: testNodeID(1), UserID: 100},
		Body:         []byte("mesh-transient"),
		DeliveryMode: store.DeliveryModeBestEffort,
		TTLHops:      defaultPacketTTLHops,
	}
	if err := mgrA.RouteTransientPacket(context.Background(), packet); err != nil {
		t.Fatalf("route transient packet via mesh: %v", err)
	}

	select {
	case got := <-delivered:
		if got.PacketID != packet.PacketID || got.SourceNodeID != packet.SourceNodeID || got.TargetNodeID != packet.TargetNodeID || string(got.Body) != "mesh-transient" {
			t.Fatalf("unexpected delivered packet: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for transient delivery")
	}
}

func TestManagerRoutesTransientPacketPreservesMeshTTL(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	delivered := make(chan store.TransientPacket, 1)
	mgrC.SetTransientHandler(func(packet store.TransientPacket) bool {
		delivered <- packet
		return true
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficTransientInteractive)

	packet := store.TransientPacket{
		PacketID:     188,
		SourceNodeID: testNodeID(1),
		TargetNodeID: testNodeID(3),
		Recipient:    store.UserKey{NodeID: testNodeID(3), UserID: 99},
		Sender:       store.UserKey{NodeID: testNodeID(1), UserID: 100},
		Body:         []byte("mesh-ttl"),
		DeliveryMode: store.DeliveryModeBestEffort,
		TTLHops:      3,
	}
	if err := mgrA.RouteTransientPacket(context.Background(), packet); err != nil {
		t.Fatalf("route transient packet via mesh: %v", err)
	}

	select {
	case got := <-delivered:
		if got.TTLHops != 1 {
			t.Fatalf("expected delivered transient packet to preserve decremented mesh ttl, got %d", got.TTLHops)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for transient delivery")
	}
}

func TestManagerRoutesTargetedTransientPacketViaMeshMultiHop(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	delivered := make(chan store.TransientPacket, 1)
	targetSession := store.SessionRef{ServingNodeID: testNodeID(3), SessionID: "sess-c-2"}
	mgrC.SetTransientHandler(func(packet store.TransientPacket) bool {
		delivered <- packet
		return true
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficTransientInteractive)

	packet := store.TransientPacket{
		PacketID:      288,
		SourceNodeID:  testNodeID(1),
		TargetNodeID:  testNodeID(3),
		Recipient:     store.UserKey{NodeID: testNodeID(3), UserID: 99},
		Sender:        store.UserKey{NodeID: testNodeID(1), UserID: 100},
		Body:          []byte("mesh-targeted"),
		DeliveryMode:  store.DeliveryModeBestEffort,
		TTLHops:       defaultPacketTTLHops,
		TargetSession: targetSession,
	}
	if err := mgrA.RouteTransientPacket(context.Background(), packet); err != nil {
		t.Fatalf("route targeted transient packet via mesh: %v", err)
	}

	select {
	case got := <-delivered:
		if got.TargetSession != targetSession || string(got.Body) != "mesh-targeted" {
			t.Fatalf("unexpected delivered targeted packet: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for targeted transient delivery")
	}
}

func TestManagerRetryQueueClearsAfterSuccessfulMeshForward(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	delivered := make(chan store.TransientPacket, 1)
	mgrC.SetTransientHandler(func(packet store.TransientPacket) bool {
		delivered <- packet
		return true
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficTransientInteractive)

	packet := store.TransientPacket{
		PacketID:     89,
		SourceNodeID: testNodeID(1),
		TargetNodeID: testNodeID(3),
		Recipient:    store.UserKey{NodeID: testNodeID(3), UserID: 99},
		Sender:       store.UserKey{NodeID: testNodeID(1), UserID: 100},
		Body:         []byte("mesh-retry"),
		DeliveryMode: store.DeliveryModeRouteRetry,
		TTLHops:      defaultPacketTTLHops,
	}
	key := packetCacheKey(packet.SourceNodeID, packet.PacketID)
	mgrA.mu.Lock()
	mgrA.retryQueue[key] = queuedPacket{
		packet:      packet,
		queuedAt:    time.Now().Add(-time.Second),
		nextAttempt: time.Now().Add(-time.Millisecond),
	}
	mgrA.mu.Unlock()

	mgrA.retryTransientPackets()

	select {
	case got := <-delivered:
		if got.PacketID != packet.PacketID || got.SourceNodeID != packet.SourceNodeID || got.TargetNodeID != packet.TargetNodeID || string(got.Body) != "mesh-retry" {
			t.Fatalf("unexpected delivered packet: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for retry delivery")
	}

	waitFor(t, 5*time.Second, func() bool {
		mgrA.mu.Lock()
		defer mgrA.mu.Unlock()
		_, ok := mgrA.retryQueue[key]
		return !ok
	})
}

func TestManagerQueryLoggedInUsersEmptyPresenceMirrorReturnsEmptyList(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	mgrC.SetLoggedInUsersProvider(func(context.Context) ([]app.LoggedInUserSummary, error) {
		return []app.LoggedInUserSummary{}, nil
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)

	waitFor(t, 5*time.Second, func() bool {
		users, err := mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
		return err == nil && len(users) == 0
	})
}

func TestManagerQueryLoggedInUsersUsesSnapshotMirrorWithoutRemoteRPC(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	var calls atomic.Int64
	mgrC.SetLoggedInUsersProvider(func(context.Context) ([]app.LoggedInUserSummary, error) {
		calls.Add(1)
		return []app.LoggedInUserSummary{{
			NodeID:   testNodeID(3),
			UserID:   3001,
			Username: "cached-user",
		}}, nil
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)
	registerTestLoggedInUser(mgrC, store.UserKey{NodeID: testNodeID(3), UserID: 3001}, "cached-user")

	var first []app.LoggedInUserSummary
	waitFor(t, 5*time.Second, func() bool {
		var err error
		first, err = mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
		return err == nil && len(first) == 1
	})
	callsAfterMirror := calls.Load()

	second, err := mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
	if err != nil {
		t.Fatalf("second query logged-in users via mirror: %v", err)
	}
	if len(first) != 1 || len(second) != 1 || first[0] != second[0] {
		t.Fatalf("unexpected mirrored query results: first=%+v second=%+v", first, second)
	}
	if got := calls.Load(); got != callsAfterMirror {
		t.Fatalf("expected remote query to read only local mirror, calls before=%d after=%d", callsAfterMirror, got)
	}
}

func TestManagerQueryLoggedInUsersProviderFailureDoesNotBlockSessionDelta(t *testing.T) {
	t.Parallel()

	mgrA, _, mgrC := startLinearMeshManagers(t)
	mgrC.SetLoggedInUsersProvider(func(context.Context) ([]app.LoggedInUserSummary, error) {
		return nil, errors.New("upstream overloaded")
	})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlCritical)

	mgrA.clearEphemeralStateForNode(testNodeID(3), 0, "test_reset")
	waitFor(t, 5*time.Second, func() bool {
		_, err := mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
		return err != nil
	})

	user := store.UserKey{NodeID: testNodeID(3), UserID: 6001}
	mgrC.RegisterLocalSession(store.OnlineSession{
		User:             user,
		SessionRef:       store.SessionRef{ServingNodeID: testNodeID(3), SessionID: "sess-provider-fail"},
		Transport:        "ws",
		TransientCapable: true,
	}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: "provider-fail-user"})

	waitFor(t, time.Second, func() bool {
		users, err := mgrA.QueryLoggedInUsers(context.Background(), testNodeID(3))
		if err != nil || len(users) != 1 || users[0].UserID != user.UserID {
			return false
		}
		presence, err := mgrA.QueryOnlineUserPresence(context.Background(), user)
		return err == nil && len(presence) == 1
	})
}

func registerTestLoggedInUser(mgr *Manager, user store.UserKey, username string) {
	mgr.RegisterLocalSession(store.OnlineSession{
		User:             user,
		SessionRef:       store.SessionRef{ServingNodeID: mgr.cfg.NodeID, SessionID: "logged-in-user-session"},
		Transport:        "ws",
		TransientCapable: true,
	}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: username})
}

func TestManagerTransitNodeRecordsForwardingMetrics(t *testing.T) {
	t.Parallel()

	mgrA, mgrB, mgrC := startLinearMeshManagers(t)
	user := store.UserKey{NodeID: testNodeID(3), UserID: 4097}
	mgrC.RegisterLocalSession(store.OnlineSession{
		User:             user,
		SessionRef:       store.SessionRef{ServingNodeID: testNodeID(3), SessionID: "sess-metrics"},
		Transport:        "ws",
		TransientCapable: true,
	}, app.LoggedInUserSummary{NodeID: user.NodeID, UserID: user.UserID, Username: "metrics-user"})

	waitForMeshRoute(t, mgrA, testNodeID(3), mesh.TrafficControlQuery)
	waitFor(t, 5*time.Second, func() bool {
		sessions, err := mgrA.ResolveUserSessions(context.Background(), user)
		return err == nil && len(sessions) == 1
	})

	waitFor(t, 5*time.Second, func() bool {
		metrics := mgrB.meshMetricsSnapshot()
		return hasForwardedMetric(metrics.ForwardedPackets, "control_query") && hasForwardedMetric(metrics.ForwardedBytes, "control_query")
	})
}

func hasForwardedMetric(samples []meshMetricSample, trafficClass string) bool {
	for _, sample := range samples {
		if sample.TrafficClass == trafficClass && sample.Value > 0 {
			return true
		}
	}
	return false
}
