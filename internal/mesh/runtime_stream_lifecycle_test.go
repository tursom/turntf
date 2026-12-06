package mesh

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// 同步投递真实编码的信封，保留 Runtime 的查询异步发送/响应相关性处理，
// 不启动常规心跳与拓扑 ticker，便于单独验证生命周期无空闲网络流量。
type lifecycleTestConn struct {
	TransportConn
	send func(context.Context, []byte) error
}

func (c *lifecycleTestConn) Send(ctx context.Context, data []byte) error { return c.send(ctx, data) }

type lifecycleTestNetwork struct {
	source, transit, target *Runtime
	queries                 atomic.Int64
	dropQuery               atomic.Bool
}

func newLifecycleTestNetwork(t *testing.T) *lifecycleTestNetwork {
	t.Helper()
	n := &lifecycleTestNetwork{}
	runtimes := make([]*Runtime, 3)
	for i := range runtimes {
		r := newTestRuntime(t, int64(i+1), newFakeAdapter(TransportTCPMTLS))
		r.ctx, r.cancel = context.WithCancel(context.Background())
		t.Cleanup(func() { _ = r.Close() })
		runtimes[i] = r
		for id := int64(1); id <= 3; id++ {
			applyRuntimeTestNode(r, id, DefaultForwardingPolicy(1), TransportTCPMTLS)
		}
		for from := int64(1); from <= 3; from++ {
			var links []*LinkAdvertisement
			for to := int64(1); to <= 3; to++ {
				if from == to {
					continue
				}
				cost := uint32(10)
				if from+to == 4 {
					cost = 1000
				}
				links = append(links, &LinkAdvertisement{FromNodeId: from, ToNodeId: to, Transport: TransportTCPMTLS,
					PathClass: PathClassDirect, CostMs: cost, Established: true})
			}
			r.store.ApplyTopologyUpdate(&TopologyUpdate{OriginNodeId: from, Generation: 2,
				ForwardingPolicy: DefaultForwardingPolicy(1), Transports: []*TransportCapability{{Transport: TransportTCPMTLS,
					InboundEnabled: true, OutboundEnabled: true}}, Links: links})
		}
	}
	n.source, n.transit, n.target = runtimes[0], runtimes[1], runtimes[2]
	for i, from := range runtimes {
		for j := i + 1; j < len(runtimes); j++ {
			to := runtimes[j]
			a, b := newFakeConnPair(TransportTCPMTLS, "a", "b")
			out, back := &lifecycleTestConn{TransportConn: a}, &lifecycleTestConn{TransportConn: b}
			outAdj := registerTestAdjacency(from, out, to.localNodeID, TransportTCPMTLS)
			backAdj := registerTestAdjacency(to, back, from.localNodeID, TransportTCPMTLS)
			cost := float64(10)
			if from.localNodeID+to.localNodeID == 4 {
				cost = 1000
			}
			setTestAdjacencyScore(outAdj, cost, 0)
			setTestAdjacencyScore(backAdj, cost, 0)
			deliver := func(receiver *Runtime, ingress *Adjacency) func(context.Context, []byte) error {
				return func(ctx context.Context, raw []byte) error {
					envelope, err := receiver.codec.Decode(raw)
					if err != nil {
						return err
					}
					if q := envelope.GetQueryRequest(); q != nil && q.Kind == streamLifecycleQueryKind {
						n.queries.Add(1)
						if n.dropQuery.Load() {
							return nil
						}
					}
					receiver.dispatchEnvelope(ctx, ingress, envelope)
					return nil
				}
			}
			out.send, back.send = deliver(to, backAdj), deliver(from, outAdj)
		}
	}
	return n
}

func lifecycleStreamID(i uint64) string {
	id := make([]byte, 16)
	binary.LittleEndian.PutUint64(id, i)
	return string(id)
}

func (n *lifecycleTestNetwork) fillTransit(t *testing.T, count int, recentlyChecked bool) {
	t.Helper()
	r := n.transit
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.transitStreamAffinity == nil {
		r.transitStreamAffinity = make(map[transitStreamAffinityKey]transitStreamAffinityEntry)
	}
	adj := r.bestAdjacencyLocked(3, TransportTCPMTLS)
	for i := 0; i < count; i++ {
		r.transitLifecycle.serial++
		entry := transitStreamAffinityEntry{epoch: 1, adj: adj, serial: r.transitLifecycle.serial,
			decision: RouteDecision{DestinationNodeID: 3, NextHopNodeID: 3, OutboundTransport: TransportTCPMTLS}}
		if recentlyChecked {
			entry.checked = r.now()
		}
		key := transitStreamAffinityKey{source: 1, target: 3, runtimeEpoch: n.source.localRuntimeEpoch, streamID: lifecycleStreamID(uint64(i))}
		r.transitStreamAffinity[key] = entry
	}
}

func (n *lifecycleTestNetwork) admit(t *testing.T, kind uint32, epoch uint64) error {
	t.Helper()
	f := testStreamFrame(kind, epoch, 0, "business")
	f.StreamId = []byte(lifecycleStreamID(1 << 40))
	raw, err := n.transit.codec.Encode(&ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{StreamFrame: f}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, release, err := n.transit.pinTransitStream(&ForwardedPacket{SourceNodeId: 1, SourceRuntimeEpoch: n.source.localRuntimeEpoch,
		TargetNodeId: 3, LastHopNodeId: 1, Payload: raw, IngressTransport: TransportTCPMTLS})
	if release != nil {
		release()
	}
	return err
}

func waitLifecycleIdle(t *testing.T, r *Runtime) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		idle := len(r.transitLifecycle.pending) == 0
		r.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("lifecycle worker did not finish")
}

func TestTransitLifecycleNormalOneWayClose(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	send := func(r *Runtime, target int64, kind uint32) {
		t.Helper()
		if err := r.RouteEnvelope(context.Background(), target, &ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{
			StreamFrame: testStreamFrame(kind, 1, 0, "")}}); err != nil {
			t.Fatal(err)
		}
	}
	send(n.source, 3, streamFrameKindOpen)
	send(n.target, 1, streamFrameKindOpenAck)
	send(n.target, 1, streamFrameKindData)
	if len(n.transit.transitStreamAffinity) != 2 {
		t.Fatal("bidirectional data did not establish both pins")
	}
	// 仅源端发送 Close；目标端不会再发送反向 Close。
	send(n.source, 3, streamFrameKindClose)
	if len(n.source.directStreamAffinity) != 0 || len(n.target.directStreamAffinity) != 0 {
		t.Fatal("one-way Close leaked endpoint source affinity")
	}
	if len(n.transit.transitStreamAffinity) != 1 {
		t.Fatal("same-path Close did not release its transit direction")
	}
	for key := range n.transit.transitStreamAffinity {
		ref := streamLifecycleRef{RuntimeEpoch: key.runtimeEpoch, Target: key.target,
			StreamID: hex.EncodeToString([]byte(key.streamID)), Epoch: 1}
		n.target.mu.Lock()
		retired := n.target.streamTransitRetiredLocked(ref)
		n.target.mu.Unlock()
		if !retired {
			t.Fatal("reverse direction is not reclaimable after single Close")
		}
	}
}

func TestTransitLifecycleAckDoesNotCreateOrAdvancePin(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	for _, kind := range []uint32{streamFrameKindAck, streamFrameKindOpenAck} {
		if err := n.admit(t, kind, 100); err != nil {
			t.Fatal(err)
		}
	}
	if len(n.transit.transitStreamAffinity) != 0 {
		t.Fatal("unordered acknowledgements created transit pins")
	}
	if err := n.admit(t, streamFrameKindOpen, 1); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []uint32{streamFrameKindAck, streamFrameKindOpenAck} {
		if err := n.admit(t, kind, 100); err != nil {
			t.Fatal(err)
		}
	}
	for _, entry := range n.transit.transitStreamAffinity {
		if entry.epoch != 1 {
			t.Fatal("ACK changed ordered epoch")
		}
	}
}

func TestTransitLifecycleCapacityAdmissionRecoversAutomatically(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	n.fillTransit(t, directStreamAffinityLimit, false)
	if err := n.admit(t, streamFrameKindOpen, 1); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("full table admitted new stream: %v", err)
	}
	waitLifecycleIdle(t, n.transit)
	n.transit.mu.Lock()
	remaining := len(n.transit.transitStreamAffinity)
	n.transit.mu.Unlock()
	if remaining != directStreamAffinityLimit-transitLifecycleBatch || n.queries.Load() != 1 {
		t.Fatalf("bounded reclaim failed: remaining=%d queries=%d", remaining, n.queries.Load())
	}
	if err := n.admit(t, streamFrameKindOpen, 1); err != nil {
		t.Fatalf("new business admission did not recover: %v", err)
	}
}

func TestTransitLifecycleActivePinIsNeverReclaimed(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	n.fillTransit(t, transitLifecycleHighWater, true)
	key := transitStreamAffinityKey{source: 1, target: 3, runtimeEpoch: n.source.localRuntimeEpoch, streamID: lifecycleStreamID(0)}
	n.transit.mu.Lock()
	entry := n.transit.transitStreamAffinity[key]
	entry.checked = time.Time{}
	n.transit.transitStreamAffinity[key] = entry
	n.transit.mu.Unlock()
	n.source.directStreamAffinity[directStreamAffinityKey{targetNodeID: 3, streamID: key.streamID}] = directStreamAffinityEntry{
		epoch: 1, pinnedNextHop: 2, pinnedAdj: n.source.bestDirectAdjacency(2), awaitOpenAck: true}
	if err := n.admit(t, streamFrameKindOpen, 1); err != nil {
		t.Fatal(err)
	}
	waitLifecycleIdle(t, n.transit)
	n.transit.mu.Lock()
	current, ok := n.transit.transitStreamAffinity[key]
	n.transit.mu.Unlock()
	if !ok || current.adj != entry.adj || current.serial != entry.serial || n.queries.Load() != 1 {
		t.Fatal("authority query evicted or rebound an active pin")
	}
}

func TestTransitLifecycleOldSourceNoResponseAndIdleStayConservative(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	n.dropQuery.Store(true) // 旧节点不实现私有 kind。
	n.fillTransit(t, directStreamAffinityLimit, false)
	// 高水位本身不能发网络请求，必须有新的业务入场。
	time.Sleep(20 * time.Millisecond)
	if n.queries.Load() != 0 {
		t.Fatal("idle table emitted a lifecycle probe")
	}
	for i := 0; i < 100; i++ {
		_ = n.admit(t, streamFrameKindOpen, 1)
	}
	n.transit.mu.Lock()
	inflight := len(n.transit.transitLifecycle.pending)
	n.transit.mu.Unlock()
	if inflight > transitLifecycleInflight {
		t.Fatal("unbounded pending queries")
	}
	waitLifecycleIdle(t, n.transit)
	n.transit.mu.Lock()
	remaining := len(n.transit.transitStreamAffinity)
	n.transit.mu.Unlock()
	if remaining != directStreamAffinityLimit || n.queries.Load() != 1 {
		t.Fatalf("missing response deleted pins or exceeded rate bound: remaining=%d queries=%d", remaining, n.queries.Load())
	}
	// 超过全局 admission 限频窗口也没有 idle 重试。
	time.Sleep(30 * time.Millisecond)
	if n.queries.Load() != 1 {
		t.Fatal("idle worker retried its query")
	}
}

func TestTransitLifecycleSameEpochSilentDepartureAndReentryBarrier(t *testing.T) {
	h := newStreamPathHarness(t)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.transit, true)
	h.ack(streamFrameKindOpenAck, 1, 0)
	h.now = h.now.Add(6 * time.Second)
	setTestAdjacencyScore(h.direct, 1, 0)
	h.topology(1, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 0, "a"), h.direct, false)
	ref := streamLifecycleRef{RuntimeEpoch: h.r.localRuntimeEpoch, Target: 3, StreamID: hex.EncodeToString(testStreamFrame(1, 1, 0, "").StreamId), Epoch: 1}
	h.r.mu.Lock()
	retired := h.r.streamTransitRetiredLocked(ref)
	h.r.mu.Unlock()
	if !retired {
		t.Fatal("source cannot reclaim silently departed same-epoch transit")
	}
	h.ack(streamFrameKindAck, 1, 1)
	h.now = h.now.Add(6 * time.Second)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	if _, _, err := h.route(testStreamFrame(streamFrameKindData, 1, 1, "b")); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("reclaimed epoch reentered transit without Resume: %v", err)
	}
	h.want(testStreamFrame(streamFrameKindResume, 2, 1, ""), h.transit, true)
}

func TestTransitLifecycleMultipleEpochPathChanges(t *testing.T) {
	h := newStreamPathHarness(t)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.transit, true)
	h.ack(streamFrameKindOpenAck, 1, 0)
	ref := streamLifecycleRef{RuntimeEpoch: h.r.localRuntimeEpoch, Target: 3, StreamID: hex.EncodeToString(testStreamFrame(1, 1, 0, "").StreamId), Epoch: 1}
	for epoch := uint64(2); epoch <= 5; epoch++ {
		h.now = h.now.Add(6 * time.Second)
		chosen := h.alternate
		if epoch%2 == 0 {
			setTestAdjacencyScore(h.transit, 1000, 0)
			setTestAdjacencyScore(h.alternate, 1, 0)
			h.topology(1000, 1000, 1)
		} else {
			chosen = h.transit
			setTestAdjacencyScore(h.transit, 1, 0)
			setTestAdjacencyScore(h.alternate, 1000, 0)
			h.topology(1000, 1, 1000)
		}
		if _, _, err := h.route(testStreamFrame(streamFrameKindData, epoch-1, 0, "a")); !errors.Is(err, ErrNoRoute) {
			t.Fatalf("multihop change did not require new epoch: %v", err)
		}
		h.r.mu.Lock()
		retired := h.r.streamTransitRetiredLocked(ref)
		h.r.mu.Unlock()
		if !retired {
			t.Fatal("handover did not retire old transit")
		}
		h.want(testStreamFrame(streamFrameKindResume, epoch, 0, ""), chosen, true)
		h.ack(streamFrameKindAck, epoch, 0)
		h.r.mu.Lock()
		retired = h.r.streamTransitRetiredLocked(ref)
		h.r.mu.Unlock()
		if !retired {
			t.Fatal("advanced epoch did not retire old transit")
		}
		ref.Epoch = epoch
	}
}

func TestTransitLifecycleAuthorityValidation(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	key := directStreamAffinityKey{targetNodeID: 3, streamID: lifecycleStreamID(7)}
	ref := streamLifecycleRef{RuntimeEpoch: n.source.localRuntimeEpoch, Target: 3, StreamID: hex.EncodeToString([]byte(key.streamID)), Epoch: 2}
	for _, tc := range []struct {
		name    string
		entry   directStreamAffinityEntry
		retired bool
	}{
		{"active", directStreamAffinityEntry{epoch: 2, pinnedNextHop: 2}, false},
		{"future-query", directStreamAffinityEntry{epoch: 1}, false},
		{"advanced", directStreamAffinityEntry{epoch: 3}, true},
		{"handover", directStreamAffinityEntry{epoch: 2, handoverRequired: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n.source.mu.Lock()
			defer n.source.mu.Unlock()
			n.source.directStreamAffinity[key] = tc.entry
			if got := n.source.streamTransitRetiredLocked(ref); got != tc.retired {
				t.Fatalf("retired=%v want %v", got, tc.retired)
			}
		})
	}
	n.source.mu.Lock()
	n.source.directStreamAffinity[key] = directStreamAffinityEntry{epoch: 2, pinnedNextHop: 2}
	previousRuntime := ref
	previousRuntime.RuntimeEpoch++
	unknownRuntime := ref
	unknownRuntime.RuntimeEpoch = 0
	if !n.source.streamTransitRetiredLocked(previousRuntime) || n.source.streamTransitRetiredLocked(unknownRuntime) {
		t.Error("runtime epoch validation did not distinguish retired and unknown sources")
	}
	n.source.mu.Unlock()
	n.source.observeInboundStreamFrame(3, &StreamFrame{StreamId: []byte(key.streamID), Kind: streamFrameKindClose, Epoch: 1})
	n.source.mu.Lock()
	_, present := n.source.directStreamAffinity[key]
	n.source.mu.Unlock()
	if !present {
		t.Fatal("stale Close deleted a newer source affinity")
	}
	// Ensure JSON retains all 64-bit epochs and arbitrary binary stream IDs.
	ref.Epoch = 1<<63 + 999
	raw, _ := json.Marshal([]streamLifecycleRef{ref})
	var decoded []streamLifecycleRef
	if json.Unmarshal(raw, &decoded) != nil || len(decoded) != 1 || decoded[0] != ref {
		t.Fatal("lifecycle query lost a binary ID or 64-bit epoch")
	}
}

func TestTransitLifecycleSameEpochDepartureReclaimsThroughQuery(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	for _, step := range []struct {
		r      *Runtime
		target int64
		kind   uint32
	}{{n.source, 3, streamFrameKindOpen}, {n.target, 1, streamFrameKindOpenAck}} {
		if err := step.r.RouteEnvelope(context.Background(), step.target, &ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{
			StreamFrame: testStreamFrame(step.kind, 1, 0, "")}}); err != nil {
			t.Fatal(err)
		}
	}
	key := directStreamAffinityKey{targetNodeID: 3, streamID: testReselectStreamID}
	n.source.mu.Lock()
	entry := n.source.directStreamAffinity[key]
	entry.pinnedAt = time.Now().Add(-time.Minute)
	n.source.directStreamAffinity[key] = entry
	n.source.mu.Unlock()
	setTestAdjacencyScore(n.source.bestDirectAdjacency(3), 1, 0)
	setTestAdjacencyScore(n.source.bestDirectAdjacency(2), 1000, 0)
	n.source.store.ApplyTopologyUpdate(&TopologyUpdate{OriginNodeId: 1, Generation: 3,
		ForwardingPolicy: DefaultForwardingPolicy(1), Transports: []*TransportCapability{{Transport: TransportTCPMTLS,
			InboundEnabled: true, OutboundEnabled: true}}, Links: []*LinkAdvertisement{
			{FromNodeId: 1, ToNodeId: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 1, Established: true},
			{FromNodeId: 1, ToNodeId: 2, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 1000, Established: true},
		}})
	if err := n.source.RouteEnvelope(context.Background(), 3, &ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{
		StreamFrame: testStreamFrame(streamFrameKindData, 1, 0, "a")}}); err != nil {
		t.Fatal(err)
	}
	old := transitStreamAffinityKey{source: 1, target: 3, runtimeEpoch: n.source.localRuntimeEpoch, streamID: testReselectStreamID}
	if _, ok := n.transit.transitStreamAffinity[old]; !ok {
		t.Fatal("silent departure unexpectedly sent Close")
	}
	n.fillTransit(t, transitLifecycleHighWater, true)
	if err := n.admit(t, streamFrameKindOpen, 1); err != nil {
		t.Fatal(err)
	}
	waitLifecycleIdle(t, n.transit)
	n.transit.mu.Lock()
	_, remains := n.transit.transitStreamAffinity[old]
	n.transit.mu.Unlock()
	if remains || n.queries.Load() != 1 {
		t.Fatal("same-epoch departed transit did not reclaim through source query")
	}
}

func TestTransitLifecyclePrivateQueryTraversesMultihopBeforeBusinessHandler(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	for _, r := range []*Runtime{n.source, n.target} {
		r.envelopeHandler = func(context.Context, *ForwardedPacket, *ClusterEnvelope) error {
			t.Error("internal query escaped into business EnvelopeHandler")
			return nil
		}
	}
	reply := make(chan *QueryResponse, 1)
	n.target.transitLifecycle.pending = map[uint64]transitLifecyclePending{999: {source: 1, reply: reply}}
	refs := []streamLifecycleRef{{RuntimeEpoch: n.source.localRuntimeEpoch, Target: 3,
		StreamID: hex.EncodeToString([]byte(lifecycleStreamID(99))), Epoch: 1}}
	raw, _ := json.Marshal(refs)
	if err := n.target.RouteEnvelope(context.Background(), 1, &ClusterEnvelope{Body: &ClusterEnvelope_QueryRequest{
		QueryRequest: &QueryRequest{RequestId: 999, Kind: streamLifecycleQueryKind, Payload: raw}}}); err != nil {
		t.Fatal(err)
	}
	select {
	case response := <-reply:
		if string(response.Payload) != "[true]" {
			t.Fatalf("bad multihop authority result: %s", response.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("multihop private query did not return")
	}
}

func TestTransitLifecycleInvalidAndLateResponsesKeepPins(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		error   string
		replace bool
		advance bool
	}{
		{"error", "[true]", "unsupported", false, false},
		{"error-message", "[true]", "", false, false},
		{"malformed", "true", "", false, false},
		{"wrong-count", "[true,true]", "", false, false},
		{"null", "[null]", "", false, false},
		{"late-same-epoch-replacement", "[true]", "", true, false},
		{"late-new-epoch", "[true]", "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newLifecycleTestNetwork(t)
			n.dropQuery.Store(true)
			n.fillTransit(t, 1, false)
			r := n.transit
			key := transitStreamAffinityKey{source: 1, target: 3, runtimeEpoch: n.source.localRuntimeEpoch, streamID: lifecycleStreamID(0)}
			r.mu.Lock()
			entry := r.transitStreamAffinity[key]
			candidate := transitLifecycleCandidate{key: key, epoch: entry.epoch, serial: entry.serial}
			if tc.replace {
				entry.serial++
				if tc.advance {
					entry.epoch++
				}
				r.transitStreamAffinity[key] = entry
			}
			reply := make(chan *QueryResponse, 1)
			r.transitLifecycle.pending = map[uint64]transitLifecyclePending{100: {source: 1, reply: reply}}
			r.wg.Add(1)
			r.mu.Unlock()
			response := &QueryResponse{RequestId: 100, Kind: streamLifecycleQueryKind, Payload: []byte(tc.payload), ErrorCode: tc.error}
			if tc.name == "error-message" {
				response.ErrorMessage = "failed"
			}
			go r.queryTransitLifecycle(r.ctx, 1, 100, []transitLifecycleCandidate{candidate}, reply)
			// 相同 ID 的错误源响应必须被忽略，不能完成另一个源的查询。
			_, _ = r.handleStreamLifecycleQuery(context.Background(), &ForwardedPacket{SourceNodeId: 3},
				&ClusterEnvelope{Body: &ClusterEnvelope_QueryResponse{QueryResponse: response}})
			if len(reply) != 0 {
				t.Fatal("response from wrong authority accepted")
			}
			_, _ = r.handleStreamLifecycleQuery(context.Background(), &ForwardedPacket{SourceNodeId: 1},
				&ClusterEnvelope{Body: &ClusterEnvelope_QueryResponse{QueryResponse: response}})
			waitLifecycleIdle(t, r)
			r.mu.Lock()
			_, remains := r.transitStreamAffinity[key]
			r.mu.Unlock()
			if !remains {
				t.Fatal("invalid or late response deleted a pin")
			}
		})
	}
}

func TestTransitLifecycleUnreachableSourceKeepsPins(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	n.fillTransit(t, transitLifecycleHighWater, false)
	n.transit.mu.Lock()
	delete(n.transit.adjByRoute, routeAdjacencyKey{nodeID: 1, transport: TransportTCPMTLS})
	n.transit.mu.Unlock()
	if err := n.admit(t, streamFrameKindOpen, 1); err != nil {
		t.Fatal(err)
	}
	waitLifecycleIdle(t, n.transit)
	n.transit.mu.Lock()
	remaining := len(n.transit.transitStreamAffinity)
	n.transit.mu.Unlock()
	if remaining != transitLifecycleHighWater+1 {
		t.Fatal("unreachable authority caused deletion")
	}
}

func TestTransitLifecycleManySourcesBoundInflightAndRuntimeClose(t *testing.T) {
	n := newLifecycleTestNetwork(t)
	n.fillTransit(t, transitLifecycleHighWater, false)
	r := n.transit
	r.mu.Lock()
	// 每项属于不同源端，验证实际 admission 在第八个源端停止扩张。
	rekeyed := make(map[transitStreamAffinityKey]transitStreamAffinityEntry, len(r.transitStreamAffinity))
	for key, entry := range r.transitStreamAffinity {
		key.source = int64(entry.serial + 100)
		rekeyed[key] = entry
	}
	r.transitStreamAffinity = rekeyed
	r.admitTransitLifecycleLocked()
	pending := len(r.transitLifecycle.pending)
	checked := 0
	for _, entry := range r.transitStreamAffinity {
		if !entry.checked.IsZero() {
			checked++
		}
	}
	r.mu.Unlock()
	if pending != transitLifecycleInflight || checked != transitLifecycleInflight {
		t.Fatalf("source admission not bounded: pending=%d checked=%d", pending, checked)
	}
	done := make(chan struct{})
	go func() { _ = r.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runtime close stranded lifecycle workers")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.transitLifecycle.pending) != 0 {
		t.Fatal("close leaked lifecycle pending queries")
	}
}
