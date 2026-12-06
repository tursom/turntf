package mesh

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

type streamPathHarness struct {
	t                          *testing.T
	r                          *Runtime
	now                        time.Time
	generation                 uint64
	direct, transit, alternate *Adjacency
	peers                      map[*Adjacency]TransportConn
	sends                      map[*Adjacency]int
}

func newStreamPathHarness(t *testing.T) *streamPathHarness {
	h := &streamPathHarness{t: t, now: time.Now(), peers: make(map[*Adjacency]TransportConn), sends: make(map[*Adjacency]int)}
	h.r = newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS), func(o *RuntimeOptions) { o.Now = func() time.Time { return h.now } })
	for _, id := range []int64{1, 2, 3, 4} {
		applyRuntimeTestNode(h.r, id, DefaultForwardingPolicy(1), TransportTCPMTLS)
	}
	add := func(id int64, score float64) *Adjacency {
		a, b := newFakeConnPair(TransportTCPMTLS, "source", "peer")
		var conn TransportConn = a
		if id == 3 {
			conn = &tcpQualityTestConn{fakeConn: a, available: true}
		}
		adj := registerTestAdjacency(h.r, conn, id, TransportTCPMTLS)
		setTestAdjacencyScore(adj, score, 0)
		h.peers[adj] = b
		a.sendHook = func([]byte) error { h.sends[adj]++; return nil }
		return adj
	}
	h.direct, h.transit, h.alternate = add(3, 150), add(2, 100), add(4, 150)
	h.topology(150, 100, 150)
	return h
}

func (h *streamPathHarness) topology(direct, transit, alternate uint32) {
	h.generation++
	for origin, links := range map[int64][]*LinkAdvertisement{
		1: {
			{FromNodeId: 1, ToNodeId: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: direct, Established: true},
			{FromNodeId: 1, ToNodeId: 2, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: transit, Established: true},
			{FromNodeId: 1, ToNodeId: 4, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: alternate, Established: true},
		},
		2: {{FromNodeId: 2, ToNodeId: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 100, Established: true}},
		4: {{FromNodeId: 4, ToNodeId: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 100, Established: true}},
	} {
		h.r.store.ApplyTopologyUpdate(&TopologyUpdate{OriginNodeId: origin, Generation: h.generation,
			ForwardingPolicy: DefaultForwardingPolicy(1), Transports: []*TransportCapability{{Transport: TransportTCPMTLS, InboundEnabled: true, OutboundEnabled: true}}, Links: links})
	}
}

func (h *streamPathHarness) route(frame *StreamFrame) (*Adjacency, *ClusterEnvelope, error) {
	h.t.Helper()
	before := make(map[*Adjacency]int)
	for a, n := range h.sends {
		before[a] = n
	}
	err := h.r.RouteEnvelope(context.Background(), 3, &ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{StreamFrame: frame}})
	if err != nil {
		return nil, nil, err
	}
	for a, n := range h.sends {
		if n > before[a] {
			return a, receiveTestEnvelope(h.t, h.peers[a]), nil
		}
	}
	h.t.Fatal("successful route sent no frame")
	return nil, nil, nil
}

func (h *streamPathHarness) want(frame *StreamFrame, adj *Adjacency, forwarded bool) {
	h.t.Helper()
	got, wire, err := h.route(frame)
	if err != nil || got != adj {
		h.t.Fatalf("route kind %d epoch %d: adj=%p want=%p err=%v", frame.Kind, frame.Epoch, got, adj, err)
	}
	if (wire.GetForwardedPacket() != nil) != forwarded {
		h.t.Fatalf("unexpected envelope: %v", wire)
	}
	if p := wire.GetForwardedPacket(); p != nil {
		if p.LastHopNodeId != 1 || p.TtlHops != DefaultTTLHops-1 || p.IngressTransport != TransportTCPMTLS {
			h.t.Fatalf("pinned path skipped forwarding metadata: %v", p)
		}
	}
}

func (h *streamPathHarness) ack(kind uint32, epoch, offset uint64) {
	h.r.observeInboundStreamFrame(3, testStreamFrame(kind, epoch, offset, ""))
}

func TestRuntimeStreamPlannerMultihopBeatsEstablishedDirect(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		h := newStreamPathHarness(t)
		setTestAdjacencyScore(h.direct, 1000, 0)
		h.topology(1000, 100, 150)
		for _, kind := range []uint32{streamFrameKindOpen, streamFrameKindData} {
			frame := testStreamFrame(kind, 1, 0, "payload")
			if legacy {
				frame.StreamId = nil
			}
			h.want(frame, h.transit, true)
		}
		if h.sends[h.direct] != 0 {
			t.Fatal("multihop route fell back to direct")
		}
	}
}

func TestRuntimeStreamCrossModeReselectionRequiresQuiescenceAndHold(t *testing.T) {
	h := newStreamPathHarness(t)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.direct, false)
	h.ack(streamFrameKindOpenAck, 1, 0)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 0, "a"), h.direct, false)
	h.now = h.now.Add(6 * time.Second)
	h.want(testStreamFrame(streamFrameKindData, 1, 1, "b"), h.direct, false)
	h.ack(streamFrameKindAck, 1, 2)
	h.want(testStreamFrame(streamFrameKindData, 1, 2, "c"), h.transit, true)
	h.ack(streamFrameKindAck, 1, 3)
	setTestAdjacencyScore(h.direct, 10, 0)
	h.topology(10, 100, 150)
	h.want(testStreamFrame(streamFrameKindAck, 1, 3, ""), h.transit, true)
	h.now = h.now.Add(6 * time.Second)
	h.want(testStreamFrame(streamFrameKindData, 1, 3, "d"), h.direct, false)
}

func TestRuntimeStreamPinsMultihopPhysicalConnectionUntilNewEpoch(t *testing.T) {
	h := newStreamPathHarness(t)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.transit, true)
	h.ack(streamFrameKindOpenAck, 1, 0)
	h.want(testStreamFrame(streamFrameKindData, 1, 0, "a"), h.transit, true)
	// 新拓扑推荐另一个第一跳，并出现同一第一跳的更便宜平行连接。
	setTestAdjacencyScore(h.alternate, 1, 0)
	h.topology(1000, 400, 1)
	a, _ := newFakeConnPair(TransportTCPMTLS, "parallel", "peer")
	sibling := registerTestAdjacency(h.r, a, 2, TransportTCPMTLS)
	setTestAdjacencyScore(sibling, 1, 0)
	a.sendHook = func([]byte) error { t.Error("same epoch moved to parallel connection"); return nil }
	h.now = h.now.Add(6 * time.Second)
	h.want(testStreamFrame(streamFrameKindData, 1, 1, "b"), h.transit, true)
	h.transit.mu.Lock()
	h.transit.established = false
	h.transit.mu.Unlock()
	if _, _, err := h.route(testStreamFrame(streamFrameKindData, 1, 2, "c")); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("lost pinned connection: %v", err)
	}
	h.want(testStreamFrame(streamFrameKindResume, 2, 0, ""), h.alternate, true)
}

func TestRuntimeStreamDegradedHandoverResumeAndCooldown(t *testing.T) {
	h := newStreamPathHarness(t)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.direct, false)
	h.ack(streamFrameKindOpenAck, 1, 0)
	h.want(testStreamFrame(streamFrameKindData, 1, 0, "first"), h.direct, false)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.direct.mu.Lock()
	h.direct.tcpLossEWMA = 0.10
	h.direct.mu.Unlock()
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 5, "second"), h.direct, false)
	h.now = h.now.Add(8 * time.Second)
	// 双向流的反向累计 Ack 不应打断本方向的持续劣化计时。
	h.want(testStreamFrame(streamFrameKindAck, 1, 100, ""), h.direct, false)
	h.now = h.now.Add(8 * time.Second)
	for i := 0; i < 2; i++ {
		if _, _, err := h.route(testStreamFrame(streamFrameKindData, 1, 11, "third")); !errors.Is(err, ErrNoRoute) {
			t.Fatalf("old epoch must require handover, got %v", err)
		}
	}
	if _, _, err := h.route(testStreamFrame(streamFrameKindClose, 1, 0, "")); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("retired epoch close must fail: %v", err)
	}
	if _, _, err := h.route(testStreamFrame(streamFrameKindData, 1, 11, "late")); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("rejected close removed retired epoch tombstone: %v", err)
	}
	if h.r.StreamHandoversSnapshot() != 1 {
		t.Fatal("handover not counted exactly once")
	}
	// 模拟客户端只确认 first，其余内容从该 offset 重新发送。
	h.ack(streamFrameKindAck, 1, 5)
	h.want(testStreamFrame(streamFrameKindResume, 2, 5, ""), h.transit, true)
	h.ack(streamFrameKindAck, 2, 5)
	h.want(testStreamFrame(streamFrameKindData, 2, 5, "second"), h.transit, true)
	setTestAdjacencyScore(h.transit, 1000, 0)
	h.topology(1000, 1000, 150)
	h.want(testStreamFrame(streamFrameKindData, 2, 11, "third"), h.transit, true)
	h.now = h.now.Add(16 * time.Second)
	h.want(testStreamFrame(streamFrameKindData, 2, 16, "fourth"), h.transit, true)
	if h.r.StreamHandoversSnapshot() != 1 {
		t.Fatal("cooldown allowed repeated handover")
	}
	h.now = h.now.Add(45 * time.Second)
	if _, _, err := h.route(testStreamFrame(streamFrameKindData, 2, 22, "fifth")); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("no handover after cooldown: %v", err)
	}
	h.want(testStreamFrame(streamFrameKindResume, 3, 5, ""), h.alternate, true)
	if h.r.StreamHandoversSnapshot() != 2 {
		t.Fatal("missing post-cooldown handover")
	}
}

func TestRuntimeStreamTransientDegradationDoesNotHandover(t *testing.T) {
	h := newStreamPathHarness(t)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.direct, false)
	h.want(testStreamFrame(streamFrameKindData, 1, 0, "a"), h.direct, false)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 1, "b"), h.direct, false)
	h.now = h.now.Add(time.Second)
	setTestAdjacencyScore(h.direct, 150, 0)
	h.topology(150, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 2, "c"), h.direct, false)
	h.now = h.now.Add(20 * time.Second)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 3, "d"), h.direct, false)
	if h.r.StreamHandoversSnapshot() != 0 {
		t.Fatal("transient degradation triggered handover")
	}
}

// 实际经过源端、转发节点、目的节点的编解码/分发管道；丢失一个未确认
// 数据帧后用新 epoch 从确认点重传，验证交接前后的字节拼接完全一致。
func TestRuntimeStreamTCPQualityHandoverPreservesTransferredBytes(t *testing.T) {
	h := newStreamPathHarness(t)
	transit := newTestRuntime(t, 2, newFakeAdapter(TransportTCPMTLS))
	target := newTestRuntime(t, 3, newFakeAdapter(TransportTCPMTLS))
	for _, r := range []*Runtime{transit, target} {
		for _, id := range []int64{1, 2, 3} {
			applyRuntimeTestNode(r, id, DefaultForwardingPolicy(1), TransportTCPMTLS)
		}
	}
	applyRuntimeTestLink(transit, 2, 3, 1, TransportTCPMTLS)
	ingress := registerTestAdjacency(transit, h.peers[h.transit], 1, TransportTCPMTLS)
	directIngress := registerTestAdjacency(target, h.peers[h.direct], 1, TransportTCPMTLS)
	a, b := newFakeConnPair(TransportTCPMTLS, "transit", "target")
	registerTestAdjacency(transit, a, 3, TransportTCPMTLS)
	finalIngress := registerTestAdjacency(target, b, 2, TransportTCPMTLS)
	var received []byte
	target.envelopeHandler = func(_ context.Context, _ *ForwardedPacket, e *ClusterEnvelope) error {
		f := e.GetStreamFrame()
		if f.Kind == streamFrameKindData {
			if f.Offset != uint64(len(received)) {
				t.Errorf("out-of-order bytes at %d, want %d", f.Offset, len(received))
			}
			received = append(received, f.Payload...)
		}
		return nil
	}
	deliver := func(frame *StreamFrame, want *Adjacency) {
		t.Helper()
		adj, wire, err := h.route(frame)
		if err != nil || adj != want {
			t.Fatalf("route: adj=%p want=%p err=%v", adj, want, err)
		}
		if adj == h.direct {
			target.dispatchEnvelope(context.Background(), directIngress, wire)
		} else {
			transit.dispatchEnvelope(context.Background(), ingress, wire)
			target.dispatchEnvelope(context.Background(), finalIngress, receiveTestEnvelope(t, b))
		}
	}
	deliver(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.direct)
	h.ack(streamFrameKindOpenAck, 1, 0)
	want := bytes.Repeat([]byte("0123456789abcdef"), 64<<10)
	const chunk = 16 << 10
	for offset := 0; offset < 3*chunk; offset += chunk {
		deliver(testStreamFrame(streamFrameKindData, 1, uint64(offset), string(want[offset:offset+chunk])), h.direct)
	}
	h.ack(streamFrameKindAck, 1, 3*chunk)
	// 此帧已发出但未到达目的地，且没有 Ack，后续采样期间发送窗口非静默。
	h.want(testStreamFrame(streamFrameKindData, 1, 3*chunk, string(want[3*chunk:4*chunk])), h.direct, false)
	conn := h.direct.Conn.(*tcpQualityTestConn)
	h.r.sampleAdjacencyTCPQuality(h.direct, h.now)
	for sample := uint64(1); sample <= 8; sample++ {
		h.now = h.now.Add(2 * time.Second)
		conn.setInfo(TCPInfo{BytesSent: sample * 1_000_000, BytesRetrans: sample * 100_000}, true)
		h.r.sampleAdjacencyTCPQuality(h.direct, h.now)
	}
	h.direct.mu.Lock()
	score := h.r.directStreamScoreLocked(h.direct, h.now)
	loss := h.direct.tcpLossEWMA
	h.direct.mu.Unlock()
	if loss < 0.09 || score >= 500 {
		t.Fatalf("expected TCP loss (not high RTT) to trigger severity: loss=%v score=%d", loss, score)
	}
	h.topology(uint32(score), 100, 150)
	// 丢包已被内核测量感知，但尚未达到持续交接窗口，仍保持旧路径。
	h.want(testStreamFrame(streamFrameKindData, 1, 4*chunk, string(want[4*chunk:5*chunk])), h.direct, false)
	h.now = h.now.Add(16 * time.Second)
	if _, _, err := h.route(testStreamFrame(streamFrameKindData, 1, 5*chunk, "unsent")); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("expected handover: %v", err)
	}
	deliver(testStreamFrame(streamFrameKindResume, 2, 3*chunk, ""), h.transit)
	h.ack(streamFrameKindAck, 2, 3*chunk)
	for offset := 3 * chunk; offset < len(want); offset += chunk {
		deliver(testStreamFrame(streamFrameKindData, 2, uint64(offset), string(want[offset:offset+chunk])), h.transit)
	}
	if !bytes.Equal(received, want) || h.r.StreamHandoversSnapshot() != 1 {
		t.Fatalf("resumed transfer corrupted: bytes=%d want=%d handovers=%d", len(received), len(want), h.r.StreamHandoversSnapshot())
	}
}

func TestRuntimeTCPQualityProbeIntervalsKeepIdleBaseline(t *testing.T) {
	h := newStreamPathHarness(t)
	h.direct.mu.Lock()
	h.direct.samples = 8
	h.direct.mu.Unlock()
	if got := h.r.probeInterval(h.direct, time.Now()); got != 10*time.Second {
		t.Fatalf("healthy idle primary interval=%v", got)
	}
	h.direct.mu.Lock()
	h.direct.tcpLossEWMA = 0.03
	h.direct.mu.Unlock()
	if got := h.r.probeInterval(h.direct, time.Now()); got != 2*time.Second {
		t.Fatalf("lossy primary interval=%v", got)
	}
	h.direct.mu.Lock()
	h.direct.tcpLossEWMA = 0
	h.direct.mu.Unlock()
	if got := h.r.probeInterval(h.direct, time.Now()); got != 10*time.Second {
		t.Fatalf("recovered idle primary interval=%v", got)
	}
}

func TestRuntimeStreamQuiescenceResetsDegradedWindowWithoutSwitch(t *testing.T) {
	h := newStreamPathHarness(t)
	h.want(testStreamFrame(streamFrameKindOpen, 1, 0, ""), h.direct, false)
	h.ack(streamFrameKindOpenAck, 1, 0)
	h.want(testStreamFrame(streamFrameKindData, 1, 0, "a"), h.direct, false)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.topology(1000, 100, 150)
	h.want(testStreamFrame(streamFrameKindData, 1, 1, "b"), h.direct, false)
	h.ack(streamFrameKindAck, 1, 2)
	h.now = h.now.Add(time.Second)
	setTestAdjacencyScore(h.direct, 150, 0)
	// 本地已恢复，但拓扑仍是旧的多跳建议；静默发送没有发生换路。
	h.want(testStreamFrame(streamFrameKindData, 1, 2, "c"), h.direct, false)
	h.now = h.now.Add(20 * time.Second)
	setTestAdjacencyScore(h.direct, 1000, 0)
	h.want(testStreamFrame(streamFrameKindData, 1, 3, "d"), h.direct, false)
	if h.r.StreamHandoversSnapshot() != 0 {
		t.Fatal("new degradation reused the previous window")
	}
}

func TestRuntimeStreamTransitPinsPhysicalEgressAndRequiresNewEpoch(t *testing.T) {
	h := newStreamPathHarness(t)
	applyRuntimeTestNode(h.r, 5, DefaultForwardingPolicy(1), TransportTCPMTLS)
	forward := func(kind uint32, epoch uint64) error {
		envelope := &ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{StreamFrame: testStreamFrame(kind, epoch, 0, "payload")}}
		payload, err := h.r.codec.Encode(envelope)
		if err != nil {
			t.Fatal(err)
		}
		return h.r.engine.HandleInbound(context.Background(), &ForwardedPacket{
			SourceNodeId: 5, SourceRuntimeEpoch: 123, TargetNodeId: 3, LastHopNodeId: 5,
			PacketId: h.r.packetID.Add(1), TrafficClass: TrafficPointToPointStream,
			IngressTransport: TransportTCPMTLS, TtlHops: DefaultTTLHops, Payload: payload,
		})
	}
	if err := forward(streamFrameKindOpen, 1); err != nil {
		t.Fatal(err)
	}
	// 第一帧仍在旧连接队列中；同节点更便宜的平行连接不得截走第二帧。
	a, _ := newFakeConnPair(TransportTCPMTLS, "parallel", "peer")
	parallel := registerTestAdjacency(h.r, a, 3, TransportTCPMTLS)
	setTestAdjacencyScore(parallel, 1, 0)
	setTestAdjacencyScore(h.direct, 1000, 0)
	a.sendHook = func([]byte) error { t.Error("transit moved epoch to a parallel connection"); return nil }
	if err := forward(streamFrameKindData, 1); err != nil {
		t.Fatal(err)
	}
	// 路由建议改为另一个节点时，也必须保留旧出口。
	h.topology(1000, 100, 150)
	if err := forward(streamFrameKindData, 1); err != nil {
		t.Fatal(err)
	}
	if h.sends[h.direct] != 3 || h.sends[h.transit] != 0 {
		t.Fatal("transit egress drifted")
	}
	for i := 0; i < 3; i++ {
		receiveTestEnvelope(t, h.peers[h.direct])
	}
	h.direct.mu.Lock()
	h.direct.established = false
	h.direct.mu.Unlock()
	for _, kind := range []uint32{streamFrameKindData, streamFrameKindClose, streamFrameKindData} {
		if err := forward(kind, 1); !errors.Is(err, ErrNoRoute) {
			t.Fatalf("lost transit pin kind %d: %v", kind, err)
		}
	}
	if err := forward(streamFrameKindResume, 2); err != nil {
		t.Fatal(err)
	}
	if packet := receiveTestEnvelope(t, h.peers[h.transit]).GetForwardedPacket(); packet == nil || packet.LastHopNodeId != 1 {
		t.Fatalf("new epoch did not select the recommended next hop: %v", packet)
	}
	if err := forward(streamFrameKindData, 1); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("stale transit epoch accepted: %v", err)
	}
	if err := forward(streamFrameKindClose, 2); err != nil {
		t.Fatal(err)
	}
	receiveTestEnvelope(t, h.peers[h.transit])
	if len(h.r.transitStreamAffinity) != 0 {
		t.Fatal("transit close did not release affinity")
	}
}
