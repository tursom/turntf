package mesh

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestQualityPublicationSkipsUnchangedAggregate(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS))
	defer r.Close()
	conn, _ := newFakeConnPair(TransportTCPMTLS, "source", "target")
	adj := r.registerAdjacency(conn, TransportTCPMTLS, &NodeHello{NodeId: 2}, false)
	setTestAdjacencyScore(adj, 100, 0)
	r.publishLocalTopology(context.Background())
	before := r.lastUpdate[1]
	// A measurement on a worse parallel connection can mark quality dirty
	// without changing the single best link included in the advertisement.
	r.scheduleQualityPublish()
	r.publishQualityIfChanged(context.Background())
	if r.lastUpdate[1] != before {
		t.Fatal("unchanged aggregate was broadcast again")
	}
	setTestAdjacencyScore(adj, 104, 0)
	r.scheduleQualityPublish()
	r.publishQualityIfChanged(context.Background())
	if r.lastUpdate[1] != before {
		t.Fatal("sub-threshold quality change was broadcast")
	}
	// Compare against the last advertisement, so a series of small changes
	// eventually crosses the publication threshold rather than disappearing.
	setTestAdjacencyScore(adj, 126, 0)
	r.scheduleQualityPublish()
	r.publishQualityIfChanged(context.Background())
	if got := r.lastUpdate[1].Links[0].CostMs; got != 126 {
		t.Fatalf("accumulated quality change not published: cost=%d", got)
	}
}

func TestRTTChangesWaitForQualityWindow(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS))
	defer r.Close()
	conn, _ := newFakeConnPair(TransportTCPMTLS, "source", "target")
	adj := r.registerAdjacency(conn, TransportTCPMTLS, &NodeHello{NodeId: 2}, false)
	setTestAdjacencyScore(adj, 100, 0)
	r.publishLocalTopology(context.Background())
	// Feed real probe responses, not the publication helper, to verify the
	// production measurement path cannot bypass the batching window.
	for id := uint64(1); id <= 100; id++ {
		start := time.Now().Add(-300 * time.Millisecond).Truncate(time.Millisecond)
		adj.mu.Lock()
		adj.inflightPings[id] = start
		adj.mu.Unlock()
		r.handleTimeSyncResponse(adj, &TimeSyncResponse{RequestId: id,
			ClientSendTimeMs: start.UnixMilli(), ServerReceiveTimeMs: start.UnixMilli(), ServerSendTimeMs: start.UnixMilli()})
	}
	if !r.qualityDirty.Load() {
		t.Fatal("probe changes did not mark pending quality")
	}
	select {
	case <-r.qualitySignal:
		t.Fatal("ordinary RTT changes requested immediate flooding")
	default:
	}
	r.publishQualityIfChanged(context.Background())
	if got := r.lastUpdate[1].Links[0].CostMs; got < 290 {
		t.Fatalf("batch did not retain latest measurement: cost=%d", got)
	}
}

func TestQualityPublisherCoalescesProbeBurst(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS))
	r.qualityPublishPeriod = 200 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx, r.cancel = ctx, cancel
	defer r.Close()
	conn, peer := newFakeConnPair(TransportTCPMTLS, "source", "target")
	adj := r.registerAdjacency(conn, TransportTCPMTLS, &NodeHello{NodeId: 2}, false)
	setTestAdjacencyScore(adj, 100, 0)
	r.publishLocalTopology(ctx)
	receiveTestEnvelope(t, peer)
	r.wg.Add(1)
	go r.topologyPublishLoop(ctx)
	for id := uint64(1); id <= 100; id++ {
		start := time.Now().Add(-300 * time.Millisecond).Truncate(time.Millisecond)
		adj.mu.Lock()
		adj.inflightPings[id] = start
		adj.mu.Unlock()
		r.handleTimeSyncResponse(adj, &TimeSyncResponse{RequestId: id,
			ClientSendTimeMs: start.UnixMilli(), ServerReceiveTimeMs: start.UnixMilli(), ServerSendTimeMs: start.UnixMilli()})
	}
	select {
	case <-peer.inbox:
		t.Fatal("probe burst flooded before the quality window elapsed")
	case <-time.After(40 * time.Millisecond):
	}
	envelope := receiveTestEnvelope(t, peer)
	update := envelope.GetTopologyUpdate()
	if update == nil || len(update.Links) != 1 || update.Links[0].CostMs < 290 {
		t.Fatalf("quality window did not publish the newest aggregate: %+v", update)
	}
	// Repeated samples with an unchanged aggregate must not be sent again
	// on the next window. Periodic anti-entropy is tested separately.
	r.qualityDirty.Store(true)
	select {
	case <-peer.inbox:
		t.Fatal("unchanged aggregate was resent on the next quality window")
	case <-time.After(2 * r.qualityPublishPeriod):
	}
	t.Log("100 valid probe responses coalesced into one topology announcement; unchanged next window sent zero")
}

func TestUrgentQualityPublicationBypassesLongWindow(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS))
	r.qualityPublishPeriod = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx, r.cancel = ctx, cancel
	defer r.Close()
	conn, peer := newFakeConnPair(TransportTCPMTLS, "source", "target")
	adj := r.registerAdjacency(conn, TransportTCPMTLS, &NodeHello{NodeId: 2}, false)
	setTestAdjacencyScore(adj, 100, 0)
	r.publishLocalTopology(ctx)
	receiveTestEnvelope(t, peer)
	r.wg.Add(1)
	go r.topologyPublishLoop(ctx)
	r.recordAdjacencySend(conn, errors.New("failed"))
	r.recordAdjacencySend(conn, errors.New("failed again"))
	if cost := receiveTestEnvelope(t, peer).GetTopologyUpdate().Links[0].CostMs; cost != 200 {
		t.Fatalf("urgent failure penalty not published: %d", cost)
	}
	r.recordAdjacencySend(conn, nil)
	if cost := receiveTestEnvelope(t, peer).GetTopologyUpdate().Links[0].CostMs; cost != 100 {
		t.Fatalf("urgent recovery not published: %d", cost)
	}
}

func TestPeriodicTopologyRefreshPreservesQualityBaseline(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportWebSocket))
	r.topologyPublishPeriod = 20 * time.Millisecond
	r.qualityPublishPeriod = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx, r.cancel = ctx, cancel
	defer r.Close()
	conn, peer := newFakeConnPair(TransportWebSocket, "source", "target")
	adj := r.registerAdjacency(conn, TransportWebSocket, &NodeHello{NodeId: 2}, false)
	setTestAdjacencyScore(adj, 100, 0)
	r.publishLocalTopology(ctx)
	first := receiveTestEnvelope(t, peer).GetTopologyUpdate()
	setTestAdjacencyScore(adj, 101, 0)
	r.wg.Add(1)
	go r.topologyPublishLoop(ctx)
	if next := receiveTestEnvelope(t, peer).GetTopologyUpdate(); !TopologyUpdatesEqual(first, next) {
		t.Fatal("periodic refresh did not retain the unchanged immutable version")
	}
	r.mu.Lock()
	baseline := r.lastUpdate[1]
	r.mu.Unlock()
	if baseline.Generation != first.Generation || baseline.Links[0].CostMs != 100 {
		t.Fatalf("periodic drift replaced published baseline: %+v", baseline)
	}
}

func TestTopologyFloodPrunesOriginDirectPeersExceptTombstones(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct_peers", true: "tombstone"}[tombstone], func(t *testing.T) {
			r := newTestRuntime(t, 2, newFakeAdapter(TransportWebSocket))
			defer r.Close()
			peers := make(map[int64]*fakeConn)
			var ingress *Adjacency
			for _, id := range []int64{1, 3, 4} {
				conn, peer := newFakeConnPair(TransportWebSocket, "local", "remote")
				adj := r.registerAdjacency(conn, TransportWebSocket, &NodeHello{NodeId: id}, false)
				peers[id] = peer
				if id == 1 {
					ingress = adj
				}
			}
			update := &TopologyUpdate{OriginNodeId: 1, RuntimeEpoch: 1, Generation: 1,
				Links: []*LinkAdvertisement{
					{FromNodeId: 1, ToNodeId: 2, Transport: TransportWebSocket, Established: true},
					{FromNodeId: 1, ToNodeId: 3, Transport: TransportWebSocket, Established: true},
				}}
			if tombstone {
				update.Links = append(update.Links, &LinkAdvertisement{FromNodeId: 1, ToNodeId: 5, Transport: TransportWebSocket})
			}
			r.handleTopologyUpdate(context.Background(), ingress, update)
			r.wg.Wait()
			wantDirect := 0
			if tombstone {
				wantDirect = 1
			}
			if len(peers[1].inbox) != 0 || len(peers[3].inbox) != wantDirect || len(peers[4].inbox) != 1 {
				t.Fatalf("flood copies origin=%d direct=%d transit=%d", len(peers[1].inbox), len(peers[3].inbox), len(peers[4].inbox))
			}
		})
	}
}

func TestSteadyPrimaryProbeRecoversFastCadence(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportWebSocket))
	defer r.Close()
	conn, _ := newFakeConnPair(TransportWebSocket, "local", "remote")
	adj := r.registerAdjacency(conn, TransportWebSocket, &NodeHello{NodeId: 2}, false)
	adj.samples, adj.rttEWMA = 8, 100
	if got := r.probeInterval(adj, time.Now()); got != 10*time.Second {
		t.Fatalf("steady primary: %v", got)
	}
	for _, state := range []string{"send_failure", "degraded", "jitter", "warmup"} {
		t.Run(state, func(t *testing.T) {
			adj.samples, adj.sendFailures, adj.probeDegraded, adj.jitterEWMA = 8, 0, false, 0
			switch state {
			case "send_failure":
				adj.sendFailures = 1
			case "degraded":
				adj.probeDegraded = true
			case "jitter":
				adj.jitterEWMA = 51
			case "warmup":
				adj.samples = 7
			}
			if got := r.probeInterval(adj, time.Now()); got != r.pingInterval {
				t.Fatalf("fast recovery: %v", got)
			}
		})
	}
}

func TestTopologyFloodDoesNotEchoToParallelIngressOrOrigin(t *testing.T) {
	ws := newFakeAdapter(TransportWebSocket)
	tcp := newFakeAdapter(TransportTCPMTLS)
	r := newTestRuntime(t, 1, ws, func(o *RuntimeOptions) { o.Adapters = []TransportAdapter{ws, tcp} })
	defer r.Close()
	var echoes atomic.Int64
	var ingress *Adjacency
	for i, peer := range []int64{2, 2, 3} {
		kind := TransportWebSocket
		if i == 1 {
			kind = TransportTCPMTLS
		}
		conn, _ := newFakeConnPair(kind, "source", "target")
		conn.sendHook = func([]byte) error { echoes.Add(1); return nil }
		adj := r.registerAdjacency(conn, kind, &NodeHello{NodeId: peer}, false)
		if i == 0 {
			ingress = adj
		}
	}
	other, otherPeer := newFakeConnPair(TransportWebSocket, "other", "peer")
	r.registerAdjacency(other, TransportWebSocket, &NodeHello{NodeId: 4}, false)
	r.handleTopologyUpdate(context.Background(), ingress, &TopologyUpdate{OriginNodeId: 3, Generation: 1})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := otherPeer.Receive(ctx); err != nil {
		t.Fatalf("other neighbor did not receive update: %v", err)
	}
	// This runtime has no background lifecycle loops. Wait for its flood
	// writers to drain so Close cannot discard a queued erroneous echo.
	r.wg.Wait()
	if got := echoes.Load(); got != 0 {
		t.Fatalf("sent %d needless echoes to ingress peer or origin", got)
	}
}
