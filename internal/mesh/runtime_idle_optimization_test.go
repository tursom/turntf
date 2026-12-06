package mesh

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	internalproto "github.com/tursom/turntf/internal/proto"
	"google.golang.org/protobuf/proto"
)

type idleOptimizationEnvelopeCase struct {
	label    string
	class    TrafficClass
	envelope *ClusterEnvelope
}

func idleOptimizationBusinessEnvelopes() []idleOptimizationEnvelopeCase {
	return []idleOptimizationEnvelopeCase{
		{"query_request", TrafficControlQuery, &ClusterEnvelope{Body: &ClusterEnvelope_QueryRequest{QueryRequest: &QueryRequest{RequestId: 7, Kind: "idle-test", Payload: []byte("request")}}}},
		{"query_response", TrafficControlQuery, &ClusterEnvelope{Body: &ClusterEnvelope_QueryResponse{QueryResponse: &QueryResponse{RequestId: 7, Kind: "idle-test", Payload: []byte("response")}}}},
		{"replication_batch", TrafficReplicationStream, &ClusterEnvelope{Body: &ClusterEnvelope_ReplicationBatch{ReplicationBatch: &ReplicationBatch{OriginNodeId: 1, Sequence: 9}}}},
		{"pull_request", TrafficReplicationStream, &ClusterEnvelope{Body: &ClusterEnvelope_PullRequest{PullRequest: &PullRequest{OriginNodeId: 1}}}},
		{"replication_ack", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_ReplicationAck{ReplicationAck: &ReplicationAck{Ack: &internalproto.Ack{}}}}},
		{"snapshot_manifest", TrafficSnapshotBulk, &ClusterEnvelope{Body: &ClusterEnvelope_SnapshotManifest{SnapshotManifest: &SnapshotManifest{SnapshotDigest: &internalproto.SnapshotDigest{}}}}},
		{"snapshot_chunk", TrafficSnapshotBulk, &ClusterEnvelope{Body: &ClusterEnvelope_SnapshotChunk{SnapshotChunk: &SnapshotChunk{}}}},
		{"membership_update", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_MembershipUpdate{MembershipUpdate: &MembershipUpdate{MembershipUpdate: &internalproto.MembershipUpdate{}}}}},
		{"presence_update", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_PresenceUpdate{PresenceUpdate: &internalproto.MeshPresenceUpdate{}}}},
		{"connectivity_rumor", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_ConnectivityRumor{ConnectivityRumor: &internalproto.MeshConnectivityRumor{}}}},
		{"route_diagnostic", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_RouteDiagnostic{RouteDiagnostic: &RouteDiagnostic{}}}},
		{"consensus_message", TrafficConsensus, testConsensusEnvelope()},
		{"stream_frame", TrafficPointToPointStream, testStreamEnvelope()},
	}
}

func idleOptimizationApplyPath(r *Runtime, kind TransportKind, nodes ...int64) {
	for _, node := range nodes {
		applyRuntimeTestNode(r, node, DefaultForwardingPolicy(1), kind)
	}
	for i := 1; i < len(nodes); i++ {
		applyRuntimeTestLink(r, nodes[i-1], nodes[i], 1, kind)
	}
}

func TestRuntimeIdleOptimizationDirectBusinessEnvelopes(t *testing.T) {
	for _, kind := range []TransportKind{TransportTCPMTLS, TransportWebSocket} {
		for _, tc := range idleOptimizationBusinessEnvelopes() {
			t.Run(kind.String()+"/"+tc.label, func(t *testing.T) {
				source := newTestRuntime(t, 1, newFakeAdapter(kind))
				target := newTestRuntime(t, 2, newFakeAdapter(kind))
				a, b := newFakeConnPair(kind, "source", "target")
				defer a.Close()
				source.registerAdjacency(a, kind, &NodeHello{NodeId: 2, DirectConsensusSupported: true}, false)
				adj := registerTestAdjacency(target, b, 1, kind)
				idleOptimizationApplyPath(source, kind, 1, 2)
				var packet *ForwardedPacket
				var delivered *ClusterEnvelope
				target.envelopeHandler = func(_ context.Context, p *ForwardedPacket, e *ClusterEnvelope) error {
					packet, delivered = p, e
					return nil
				}
				if err := source.RouteEnvelope(context.Background(), 2, tc.envelope); err != nil {
					t.Fatal(err)
				}
				wire := receiveTestEnvelope(t, b)
				if wire.GetForwardedPacket() != nil || !proto.Equal(wire, tc.envelope) {
					t.Fatalf("direct envelope changed or wrapped: got %v want %v", wire, tc.envelope)
				}
				target.dispatchEnvelope(context.Background(), adj, wire)
				want := &ForwardedPacket{SourceNodeId: 1, TargetNodeId: 2, TrafficClass: tc.class, LastHopNodeId: 1, IngressTransport: kind}
				if !proto.Equal(packet, want) || !proto.Equal(delivered, tc.envelope) {
					t.Fatalf("delivery mismatch: metadata=%v want=%v envelope=%v", packet, want, delivered)
				}
			})
		}
	}
}

func TestRuntimeIdleOptimizationQueryHandlerFallback(t *testing.T) {
	for _, tc := range idleOptimizationBusinessEnvelopes() {
		t.Run(tc.label, func(t *testing.T) {
			r := newTestRuntime(t, 2, newFakeAdapter(TransportWebSocket))
			calls := 0
			r.queryHandler = func(_ context.Context, p *ForwardedPacket, e *ClusterEnvelope) error {
				calls++
				if p.SourceNodeId != 1 || p.TargetNodeId != 2 || p.TrafficClass != TrafficControlQuery ||
					p.LastHopNodeId != 1 || p.IngressTransport != TransportWebSocket || !proto.Equal(e, tc.envelope) {
					t.Errorf("query fallback lost metadata or payload: %v %v", p, e)
				}
				return nil
			}
			adj := &Adjacency{RemoteNodeID: 1, Transport: TransportWebSocket}
			r.dispatchEnvelope(context.Background(), adj, tc.envelope)
			want := 0
			if tc.class == TrafficControlQuery {
				want = 1
			}
			if calls != want {
				t.Fatalf("query handler calls=%d want=%d", calls, want)
			}
			// 注册通用处理器后，QueryHandler 不应重复接收同一信封。
			r.envelopeHandler = func(context.Context, *ForwardedPacket, *ClusterEnvelope) error { return nil }
			r.dispatchEnvelope(context.Background(), adj, tc.envelope)
			if calls != want {
				t.Fatal("query delivered to both handlers")
			}
		})
	}
}

func TestRuntimeIdleOptimizationAsyncQueryResponseBare(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportWebSocket))
	a, b := newFakeConnPair(TransportWebSocket, "source", "target")
	defer a.Close()
	registerTestAdjacency(r, a, 2, TransportWebSocket)
	idleOptimizationApplyPath(r, TransportWebSocket, 1, 2)
	want := idleOptimizationBusinessEnvelopes()[1].envelope
	if err := r.RouteQueryResponse(context.Background(), 2, want); err != nil {
		t.Fatal(err)
	}
	defer r.wg.Wait()
	if got := receiveTestEnvelope(t, b); !proto.Equal(got, want) || got.GetForwardedPacket() != nil {
		t.Fatalf("async direct response changed or wrapped: %v", got)
	}
}

func idleOptimizationTracedEnvelope() *ClusterEnvelope {
	e := &ClusterEnvelope{Body: &ClusterEnvelope_ReplicationBatch{ReplicationBatch: &ReplicationBatch{OriginNodeId: 1, EventBatch: &internalproto.EventBatch{}}}}
	for _, trace := range []string{"00112233445566778899aabbccddeeff", "ffeeddccbbaa99887766554433221100"} {
		e.GetReplicationBatch().EventBatch.Events = append(e.GetReplicationBatch().EventBatch.Events, &internalproto.ReplicatedEvent{
			Body: &internalproto.ReplicatedEvent_MessageCreated{MessageCreated: &internalproto.MessageCreatedEvent{TraceId: trace}},
		})
	}
	return e
}

func TestRuntimeIdleOptimizationMultiHopAndTrace(t *testing.T) {
	cases := idleOptimizationBusinessEnvelopes()
	cases = append(cases, idleOptimizationEnvelopeCase{"traced_replication", TrafficReplicationStream, idleOptimizationTracedEnvelope()})
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			const kind = TransportWebSocket
			runtimes := []*Runtime{
				newTestRuntime(t, 1, newFakeAdapter(kind)),
				newTestRuntime(t, 2, newFakeAdapter(kind)),
				newTestRuntime(t, 3, newFakeAdapter(kind)),
			}
			var observations []ForwardingObservation
			for _, r := range runtimes {
				idleOptimizationApplyPath(r, kind, 1, 2, 3)
				r.engine.observer = func(o ForwardingObservation) { observations = append(observations, o) }
			}
			a, b := newFakeConnPair(kind, "source", "transit")
			c, d := newFakeConnPair(kind, "transit", "target")
			defer a.Close()
			defer c.Close()
			registerTestAdjacency(runtimes[0], a, 2, kind)
			ingress := registerTestAdjacency(runtimes[1], b, 1, kind)
			registerTestAdjacency(runtimes[1], c, 3, kind)
			finalAdj := registerTestAdjacency(runtimes[2], d, 2, kind)
			var delivered *ClusterEnvelope
			var metadata *ForwardedPacket
			runtimes[2].envelopeHandler = func(_ context.Context, p *ForwardedPacket, e *ClusterEnvelope) error {
				metadata, delivered = p, e
				return nil
			}
			if err := runtimes[0].RouteEnvelope(context.Background(), 3, tc.envelope); err != nil {
				t.Fatal(err)
			}
			first := receiveTestEnvelope(t, b)
			p := first.GetForwardedPacket()
			if p == nil || p.PacketId == 0 || p.SourceRuntimeEpoch == 0 || p.SourceNodeId != 1 || p.TargetNodeId != 3 ||
				p.LastHopNodeId != 1 || p.TrafficClass != tc.class || p.TtlHops != DefaultTTLHops-1 {
				t.Fatalf("first hop metadata: %v", p)
			}
			runtimes[1].dispatchEnvelope(context.Background(), ingress, first)
			last := receiveTestEnvelope(t, d)
			q := last.GetForwardedPacket()
			if q == nil || q.PacketId != p.PacketId || q.SourceRuntimeEpoch != p.SourceRuntimeEpoch ||
				q.SourceNodeId != 1 || q.TargetNodeId != 3 || q.LastHopNodeId != 2 || q.TrafficClass != tc.class ||
				q.TtlHops != DefaultTTLHops-2 || !bytes.Equal(q.Payload, p.Payload) || !reflect.DeepEqual(q.TraceIds, p.TraceIds) {
				t.Fatalf("transit changed packet identity or unwrapped it: first=%v last=%v", p, q)
			}
			runtimes[2].dispatchEnvelope(context.Background(), finalAdj, last)
			if !proto.Equal(delivered, tc.envelope) || metadata == nil || metadata.SourceNodeId != 1 ||
				metadata.LastHopNodeId != 2 || metadata.IngressTransport != kind {
				t.Fatalf("multi-hop delivery lost source or payload: %v %v", metadata, delivered)
			}
			if tc.label == "traced_replication" {
				want := traceIDsForEnvelope(tc.envelope)
				if !reflect.DeepEqual(p.TraceIds, want) || len(observations) != 4 {
					t.Fatalf("trace IDs or hop observations missing: packet=%v observations=%+v", p, observations)
				}
				for i, stage := range []string{"forwarded", "received", "forwarded", "received"} {
					o := observations[i]
					if o.Stage != stage || o.PacketID != p.PacketId || o.SourceRuntimeEpoch != p.SourceRuntimeEpoch || !reflect.DeepEqual(o.TraceIDs, want) {
						t.Fatalf("trace observation %d: %+v", i, o)
					}
				}
			}
		})
	}
}

func TestRuntimeIdleOptimizationDirectTraceRetainsWrapper(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS))
	a, b := newFakeConnPair(TransportTCPMTLS, "source", "target")
	defer a.Close()
	registerTestAdjacency(r, a, 2, TransportTCPMTLS)
	idleOptimizationApplyPath(r, TransportTCPMTLS, 1, 2)
	var observed []ForwardingObservation
	r.engine.observer = func(o ForwardingObservation) { observed = append(observed, o) }
	want := idleOptimizationTracedEnvelope()
	if err := r.RouteEnvelope(context.Background(), 2, want); err != nil {
		t.Fatal(err)
	}
	p := receiveTestEnvelope(t, b).GetForwardedPacket()
	if p == nil || !reflect.DeepEqual(p.TraceIds, traceIDsForEnvelope(want)) || len(observed) != 1 || observed[0].Stage != "forwarded" {
		t.Fatalf("direct trace bypassed forwarding: packet=%v observations=%+v", p, observed)
	}
	inner, err := r.codec.Decode(p.Payload)
	if err != nil || !proto.Equal(inner, want) {
		t.Fatalf("traced payload changed: %v %v", inner, err)
	}
}

// 以真实 protobuf HMAC 字段模拟 cluster signer，避免只检查调用次数却漏掉
// 签名后的实际线缆长度或错误密钥拒绝行为。计数器也可供 runConn 测量协程使用。
type idleOptimizationAuthenticator struct {
	secret      string
	helloSigns  atomic.Int64
	bizSigns    atomic.Int64
	helloChecks atomic.Int64
	bizChecks   atomic.Int64
}

func (a *idleOptimizationAuthenticator) Sign(e *ClusterEnvelope, encoded []byte) ([]byte, error) {
	if e.GetNodeHello() != nil {
		a.helloSigns.Add(1)
	} else {
		a.bizSigns.Add(1)
	}
	mac := hmac.New(sha256.New, []byte(a.secret))
	_, _ = mac.Write(encoded)
	out := append([]byte(nil), encoded...)
	out = append(out, 0x72, sha256.Size) // ClusterEnvelope.hmac = bytes field 14.
	return append(out, mac.Sum(nil)...), nil
}

func (a *idleOptimizationAuthenticator) Verify(e *ClusterEnvelope, _ []byte) error {
	if e.GetNodeHello() != nil {
		a.helloChecks.Add(1)
	} else {
		a.bizChecks.Add(1)
	}
	unsigned := proto.Clone(e).(*ClusterEnvelope)
	unsigned.Hmac = nil
	encoded, err := proto.Marshal(unsigned)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, []byte(a.secret))
	_, _ = mac.Write(encoded)
	if !hmac.Equal(e.Hmac, mac.Sum(nil)) {
		return errors.New("idle test: invalid HMAC")
	}
	return nil
}

// 脚本连接依次返回输入帧后 EOF，使 readLoop/runConn 可确定性结束，
// 不依赖真实网络或等待 30 秒稳定窗口。发送帧仍完整保存以核对线缆字节。
type idleOptimizationConn struct {
	kind    TransportKind
	frames  [][]byte
	mu      sync.Mutex
	sent    [][]byte
	sendErr error
}

func (c *idleOptimizationConn) Send(_ context.Context, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sendErr != nil {
		return c.sendErr
	}
	c.sent = append(c.sent, append([]byte(nil), data...))
	return nil
}
func (c *idleOptimizationConn) Receive(context.Context) ([]byte, error) {
	if len(c.frames) == 0 {
		return nil, io.EOF
	}
	data := c.frames[0]
	c.frames = c.frames[1:]
	return data, nil
}
func (*idleOptimizationConn) Close() error               { return nil }
func (*idleOptimizationConn) RemoteNodeHint() string     { return "idle-test" }
func (c *idleOptimizationConn) Transport() TransportKind { return c.kind }
func (*idleOptimizationConn) AuthenticatedNodeID() int64 { return 2 }

type idleOptimizationOwnedConn struct {
	*idleOptimizationConn
	ownedCalls int
}

func (c *idleOptimizationOwnedConn) SendOwned(ctx context.Context, data []byte) error {
	c.ownedCalls++
	return c.Send(ctx, data)
}

func idleOptimizationEncode(t *testing.T, e *ClusterEnvelope, auth *idleOptimizationAuthenticator) []byte {
	t.Helper()
	encoded, err := proto.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if auth != nil {
		encoded, err = auth.Sign(e, encoded)
		if err != nil {
			t.Fatal(err)
		}
	}
	return encoded
}

func idleOptimizationAssertMetric(t *testing.T, r *Runtime, label string, kind TransportKind, direction string, frames, size uint64) {
	t.Helper()
	for _, got := range r.WireTrafficSnapshot() {
		if got.EnvelopeType == label && got.Transport == kind && got.Direction == direction {
			if got.Frames != frames || got.Bytes != size {
				t.Fatalf("%s/%s/%s = %d frames %d bytes; want %d frames %d bytes", label, kind, direction, got.Frames, got.Bytes, frames, size)
			}
			return
		}
	}
	t.Fatalf("missing metric %s/%s/%s", label, kind, direction)
}

func TestRuntimeIdleOptimizationHelloAuthentication(t *testing.T) {
	for _, kind := range []TransportKind{TransportTCPMTLS, TransportWebSocket} {
		for _, secret := range []string{"shared-secret", "wrong-secret", ""} {
			t.Run(fmt.Sprintf("%s/remote_secret=%q", kind, secret), func(t *testing.T) {
				auth := &idleOptimizationAuthenticator{secret: "shared-secret"}
				r := newTestRuntime(t, 1, newFakeAdapter(kind), func(o *RuntimeOptions) { o.Signer, o.Verifier = auth, auth })
				peer := newTestRuntime(t, 2, newFakeAdapter(kind))
				hello := &ClusterEnvelope{Body: &ClusterEnvelope_NodeHello{NodeHello: peer.localHello(kind)}}
				var remoteAuth *idleOptimizationAuthenticator
				if secret != "" {
					remoteAuth = &idleOptimizationAuthenticator{secret: secret}
				}
				raw := idleOptimizationEncode(t, hello, remoteAuth)
				conn := &idleOptimizationConn{kind: kind, frames: [][]byte{raw}}
				established := r.runConn(context.Background(), kind, conn, false)
				r.wg.Wait()
				if established != (secret == "shared-secret") || auth.helloSigns.Load() != 1 || auth.helloChecks.Load() != 1 {
					t.Fatalf("hello authentication: established=%t signs=%d checks=%d", established, auth.helloSigns.Load(), auth.helloChecks.Load())
				}
				if len(conn.sent) == 0 {
					t.Fatal("local hello not sent")
				}
				localHello, err := r.codec.Decode(conn.sent[0])
				if err != nil || localHello.GetNodeHello() == nil || len(localHello.Hmac) != sha256.Size {
					t.Fatalf("hello was not signed: %v %v", localHello, err)
				}
				if err := (&idleOptimizationAuthenticator{secret: "shared-secret"}).Verify(localHello, conn.sent[0]); err != nil {
					t.Fatalf("local hello signature invalid: %v", err)
				}
				idleOptimizationAssertMetric(t, r, "node_hello", kind, "tx", 1, uint64(len(conn.sent[0])))
				idleOptimizationAssertMetric(t, r, "node_hello", kind, "rx", 1, uint64(len(raw)))
			})
		}
	}
}

func TestRuntimeIdleOptimizationBusinessAuthenticationAndRxBytes(t *testing.T) {
	for _, kind := range []TransportKind{TransportTCPMTLS, TransportWebSocket, TransportZeroMQ, TransportLibP2P} {
		for _, signature := range []string{"valid", "unsigned", "wrong-secret"} {
			t.Run(kind.String()+"/"+signature, func(t *testing.T) {
				auth := &idleOptimizationAuthenticator{secret: "shared-secret"}
				r := newTestRuntime(t, 2, newFakeAdapter(kind), func(o *RuntimeOptions) { o.Verifier = auth })
				var sender *idleOptimizationAuthenticator
				if signature != "unsigned" {
					sender = &idleOptimizationAuthenticator{secret: "shared-secret"}
					if signature == "wrong-secret" {
						sender.secret = "other-secret"
					}
				}
				want := idleOptimizationBusinessEnvelopes()[0].envelope
				raw := idleOptimizationEncode(t, want, sender)
				conn := &idleOptimizationConn{kind: kind, frames: [][]byte{raw, raw}}
				deliveries := 0
				r.envelopeHandler = func(_ context.Context, _ *ForwardedPacket, e *ClusterEnvelope) error {
					deliveries++
					unsigned := proto.Clone(e).(*ClusterEnvelope)
					unsigned.Hmac = nil
					if !proto.Equal(unsigned, want) {
						t.Errorf("received payload changed: %v", unsigned)
					}
					return nil
				}
				r.readLoop(context.Background(), &Adjacency{Conn: conn, RemoteNodeID: 1, Transport: kind})
				wantDelivered, wantChecks, wantFrames := 2, int64(2), uint64(2)
				if kind == TransportTCPMTLS {
					wantChecks = 0
				} else if signature != "valid" {
					wantDelivered, wantChecks, wantFrames = 0, 1, 1
				}
				if deliveries != wantDelivered || auth.bizChecks.Load() != wantChecks {
					t.Fatalf("business verification: deliveries=%d want=%d checks=%d want=%d", deliveries, wantDelivered, auth.bizChecks.Load(), wantChecks)
				}
				idleOptimizationAssertMetric(t, r, "query_request", kind, "rx", wantFrames, wantFrames*uint64(len(raw)))
			})
		}
	}
}

func idleOptimizationAllEnvelopes() []idleOptimizationEnvelopeCase {
	return append(idleOptimizationBusinessEnvelopes(),
		idleOptimizationEnvelopeCase{"node_hello", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_NodeHello{NodeHello: &NodeHello{NodeId: 1, ProtocolVersion: ProtocolVersion}}}},
		idleOptimizationEnvelopeCase{"time_sync_request", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_TimeSyncRequest{TimeSyncRequest: &TimeSyncRequest{}}}},
		idleOptimizationEnvelopeCase{"time_sync_response", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_TimeSyncResponse{TimeSyncResponse: &TimeSyncResponse{}}}},
		idleOptimizationEnvelopeCase{"topology_update", TrafficControlCritical, &ClusterEnvelope{Body: &ClusterEnvelope_TopologyUpdate{TopologyUpdate: &TopologyUpdate{OriginNodeId: 1}}}},
		idleOptimizationEnvelopeCase{"forwarded_packet", TrafficTransientInteractive, &ClusterEnvelope{Body: &ClusterEnvelope_ForwardedPacket{ForwardedPacket: &ForwardedPacket{Payload: []byte("nested payload")}}}},
	)
}

func TestRuntimeIdleOptimizationWireTypesAndTxBytes(t *testing.T) {
	cases := idleOptimizationAllEnvelopes()
	// 与真实 oneof 描述符对照，协议新增类型后必须显式补充标签和测试样本。
	fields := (&ClusterEnvelope{}).ProtoReflect().Descriptor().Oneofs().ByName("body").Fields()
	covered := make(map[string]bool)
	for _, tc := range cases {
		field := tc.envelope.ProtoReflect().WhichOneof((&ClusterEnvelope{}).ProtoReflect().Descriptor().Oneofs().ByName("body"))
		covered[string(field.Name())] = true
		if label := envelopeTypeLabel(tc.envelope); label != tc.label {
			t.Fatalf("%s label=%q", tc.label, label)
		}
	}
	for i := 0; i < fields.Len(); i++ {
		if !covered[string(fields.Get(i).Name())] {
			t.Errorf("missing envelope fixture: %s", fields.Get(i).Name())
		}
	}
	if envelopeTypeLabel(nil) != "unknown" || envelopeTypeLabel(&ClusterEnvelope{}) != "unknown" {
		t.Fatal("nil/empty envelope should have unknown wire type")
	}
	for _, kind := range []TransportKind{TransportTCPMTLS, TransportWebSocket, TransportZeroMQ, TransportLibP2P} {
		for _, owned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/owned=%t", kind, owned), func(t *testing.T) {
				auth := &idleOptimizationAuthenticator{secret: "shared-secret"}
				r := newTestRuntime(t, 1, newFakeAdapter(kind), func(o *RuntimeOptions) { o.Signer = auth })
				base := &idleOptimizationConn{kind: kind}
				var conn TransportConn = base
				ownedConn := &idleOptimizationOwnedConn{idleOptimizationConn: base}
				if owned {
					conn = ownedConn
				}
				for _, tc := range cases {
					var total uint64
					for i := 0; i < 2; i++ {
						if err := r.sendEnvelopeCtx(context.Background(), conn, tc.envelope, time.Second); err != nil {
							t.Fatal(err)
						}
						raw := base.sent[len(base.sent)-1]
						got, err := r.codec.Decode(raw)
						if err != nil {
							t.Fatal(err)
						}
						wantLen := proto.Size(tc.envelope)
						if kind != TransportTCPMTLS || tc.label == "node_hello" {
							wantLen += 34
							if len(got.Hmac) != sha256.Size {
								t.Fatalf("%s signature omitted", tc.label)
							}
						} else if len(got.Hmac) != 0 {
							t.Fatalf("mTLS %s unnecessarily signed", tc.label)
						}
						if len(raw) != wantLen {
							t.Fatalf("%s wire size=%d want=%d", tc.label, len(raw), wantLen)
						}
						total += uint64(len(raw))
					}
					idleOptimizationAssertMetric(t, r, tc.label, kind, "tx", 2, total)
				}
				if len(r.WireTrafficSnapshot()) != len(cases) || auth.helloSigns.Load() != 2 {
					t.Fatalf("wire keys or hello signs missing: %+v helloSigns=%d", r.WireTrafficSnapshot(), auth.helloSigns.Load())
				}
				wantSigns := int64(2 * (len(cases) - 1))
				if kind == TransportTCPMTLS {
					wantSigns = 0
				}
				if auth.bizSigns.Load() != wantSigns || (owned && ownedConn.ownedCalls != 2*len(cases)) {
					t.Fatalf("sign/SendOwned counts: signs=%d want=%d owned=%d", auth.bizSigns.Load(), wantSigns, ownedConn.ownedCalls)
				}
				before := r.WireTrafficSnapshot()
				base.sendErr = io.ErrClosedPipe
				if err := r.sendEnvelopeCtx(context.Background(), conn, cases[0].envelope, time.Second); !errors.Is(err, io.ErrClosedPipe) {
					t.Fatalf("send error lost: %v", err)
				}
				if !reflect.DeepEqual(before, r.WireTrafficSnapshot()) {
					t.Fatal("failed send counted as successful wire traffic")
				}
				// 快照必须是独立副本，调用方修改不能污染后续观测。
				snapshot := r.WireTrafficSnapshot()
				snapshot[0].Bytes = 0
				if !reflect.DeepEqual(before, r.WireTrafficSnapshot()) {
					t.Fatal("wire snapshot aliases runtime state")
				}
			})
		}
	}
}

func TestRuntimeIdleOptimizationWireTypesAndRxBytes(t *testing.T) {
	for _, kind := range []TransportKind{TransportTCPMTLS, TransportWebSocket} {
		t.Run(kind.String(), func(t *testing.T) {
			auth := &idleOptimizationAuthenticator{secret: "shared-secret"}
			r := newTestRuntime(t, 2, newFakeAdapter(kind), func(o *RuntimeOptions) { o.Verifier = auth })
			conn := &idleOptimizationConn{kind: kind}
			cases := idleOptimizationAllEnvelopes()
			sizes := make(map[string]uint64)
			for _, tc := range cases {
				var signer *idleOptimizationAuthenticator
				if kind != TransportTCPMTLS || tc.label == "node_hello" {
					signer = &idleOptimizationAuthenticator{secret: "shared-secret"}
				}
				raw := idleOptimizationEncode(t, tc.envelope, signer)
				conn.frames = append(conn.frames, raw, raw)
				sizes[tc.label] = uint64(2 * len(raw))
			}
			// 解码失败的字节不属于已解码帧统计，并且应终止当前连接读取。
			conn.frames = append(conn.frames, []byte{0xff}, idleOptimizationEncode(t, cases[0].envelope, auth))
			r.readLoop(context.Background(), &Adjacency{Conn: conn, RemoteNodeID: 1, Transport: kind})
			r.wg.Wait()
			if len(conn.frames) != 1 || len(r.WireTrafficSnapshot()) != len(cases) {
				t.Fatalf("decode failure did not stop input or unexpected wire keys: remaining=%d metrics=%+v", len(conn.frames), r.WireTrafficSnapshot())
			}
			for _, tc := range cases {
				idleOptimizationAssertMetric(t, r, tc.label, kind, "rx", 2, sizes[tc.label])
			}
			wantChecks := int64(2 * (len(cases) - 1))
			if kind == TransportTCPMTLS {
				wantChecks = 0
			}
			if auth.helloChecks.Load() != 2 || auth.bizChecks.Load() != wantChecks {
				t.Fatalf("receive verification counts: hello=%d business=%d want=%d", auth.helloChecks.Load(), auth.bizChecks.Load(), wantChecks)
			}
		})
	}
}

func TestRuntimeIdleOptimizationDialBackoffAndHandshakeReset(t *testing.T) {
	const base = 60 * time.Millisecond
	const capDelay = 4 * base
	adapter := newFakeAdapter(TransportWebSocket)
	r := newTestRuntime(t, 1, adapter, func(o *RuntimeOptions) {
		o.DialRetryInterval, o.MaxDialRetryInterval = base, capDelay
	})
	peer := newTestRuntime(t, 2, newFakeAdapter(TransportWebSocket))
	hello := &ClusterEnvelope{Body: &ClusterEnvelope_NodeHello{NodeHello: peer.localHello(TransportWebSocket)}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.wg.Add(1)
	go func() {
		defer close(done)
		r.dialSeedLoop(ctx, DialSeed{Transport: TransportWebSocket, Endpoint: "wss://idle-test/mesh"})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("dial loop did not stop on cancellation")
		}
		r.wg.Wait()
	}()
	// 第三次 TCP/WS 拨号成功但 hello 错误，必须继续退避；第五次通过
	// hello 后立即 EOF，仍应重置退避，不要求连接存活 30 秒。
	wantDelays := []time.Duration{base, 2 * base, capDelay, capDelay, base, 2 * base}
	var repliedAt time.Time
	for attempt := 1; attempt <= 7; attempt++ {
		var request dialRequest
		select {
		case request = <-adapter.dials:
		case <-time.After(2 * time.Second):
			t.Fatalf("dial attempt %d missing", attempt)
		}
		if request.endpoint != "wss://idle-test/mesh" {
			t.Fatalf("wrong seed: %q", request.endpoint)
		}
		if attempt > 1 {
			elapsed, expected := time.Since(repliedAt), wantDelays[attempt-2]
			// 下限容纳 ±20% jitter，额外 100ms 上限容纳 CI 调度延迟。
			// reset 后上限 172ms，仍小于未 reset 的最小 192ms。
			if elapsed < expected*8/10-2*time.Millisecond || elapsed > expected*12/10+100*time.Millisecond {
				t.Fatalf("retry %d delay=%v want jittered %v", attempt, elapsed, expected)
			}
			t.Logf("attempt %d: retry delay %v (backoff %v)", attempt, elapsed, expected)
		}
		repliedAt = time.Now()
		switch attempt {
		case 3:
			request.result <- dialResult{conn: &idleOptimizationConn{kind: TransportWebSocket, frames: [][]byte{idleOptimizationEncode(t, testConsensusEnvelope(), nil)}}}
		case 5:
			request.result <- dialResult{conn: &idleOptimizationConn{kind: TransportWebSocket, frames: [][]byte{idleOptimizationEncode(t, hello, nil)}}}
		default:
			request.result <- dialResult{err: errors.New("idle test: endpoint unavailable")}
		}
	}
	// 以 loop 退出作为同步边界，避免读取计数时最后一次 Dial 尚未返回。
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt backoff")
	}
	if got := r.DialFailuresSnapshot(); got[TransportWebSocket] != 5 || len(got) != 1 {
		t.Fatalf("dial failures should exclude rejected/successful handshakes: %v", got)
	}
	snapshot := r.DialFailuresSnapshot()
	snapshot[TransportWebSocket] = 999
	if r.DialFailuresSnapshot()[TransportWebSocket] != 5 {
		t.Fatal("dial failure snapshot aliases runtime state")
	}
}
