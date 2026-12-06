package mesh

import (
	"context"
	"testing"
)

// 在相同六节点全互联图上回放一轮公告，用真实编码和发送计数比较旧泛洪
// 规则与当前规则。这里只度量拓扑帧，不把它外推成线上总流量降幅。
func TestSixNodeIdleTopologyWireReplay(t *testing.T) {
	legacyFrames, legacyBytes := replaySixNodeTopology(t, true)
	frames, bytes := replaySixNodeTopology(t, false)
	if legacyFrames != 150 || frames != 30 {
		t.Fatalf("topology frames: legacy=%d optimized=%d", legacyFrames, frames)
	}
	if bytes*100 > legacyBytes*21 {
		t.Fatalf("expected approximately 80%% byte reduction: legacy=%d optimized=%d", legacyBytes, bytes)
	}
	t.Logf("six-node topology replay: frames %d -> %d; encoded mesh bytes %d -> %d", legacyFrames, frames, legacyBytes, bytes)
}

func replaySixNodeTopology(t *testing.T, legacy bool) (uint64, uint64) {
	t.Helper()
	const n = 6
	ctx := context.Background()
	runtimes := make([]*Runtime, n)
	for i := range runtimes {
		runtimes[i] = newTestRuntime(t, int64(i+1), newFakeAdapter(TransportWebSocket))
		defer runtimes[i].Close()
	}
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			a, b := newFakeConnPair(TransportWebSocket, "local", "remote")
			runtimes[i].registerAdjacency(a, TransportWebSocket, &NodeHello{NodeId: int64(j + 1)}, false)
			runtimes[j].registerAdjacency(b, TransportWebSocket, &NodeHello{NodeId: int64(i + 1)}, false)
		}
	}
	for _, r := range runtimes {
		r.publishLocalTopology(ctx)
		r.wg.Wait()
	}
	for {
		progress := false
		for _, r := range runtimes {
			for _, adj := range r.adjByConn {
				conn := adj.Conn.(*fakeConn)
				select {
				case raw := <-conn.inbox:
					progress = true
					env, err := r.codec.Decode(raw)
					if err != nil {
						t.Fatal(err)
					}
					update := env.GetTopologyUpdate()
					if update == nil {
						t.Fatalf("unexpected envelope: %T", env.Body)
					}
					_, seen := r.seenFlood[floodKey{origin: update.OriginNodeId, runtimeEpoch: update.RuntimeEpoch, generation: update.Generation}]
					r.handleTopologyUpdate(ctx, adj, update)
					r.wg.Wait()
					if legacy && !seen {
						for _, out := range r.adjByConn {
							if out.RemoteNodeID != update.OriginNodeId && out.RemoteNodeID != adj.RemoteNodeID {
								if err := r.sendEnvelopeCtx(ctx, out.Conn, env, r.helloTimeout); err != nil {
									t.Fatal(err)
								}
							}
						}
					}
				default:
				}
			}
		}
		if !progress {
			break
		}
	}
	var frames, bytes uint64
	for _, r := range runtimes {
		for _, sample := range r.WireTrafficSnapshot() {
			if sample.EnvelopeType == "topology_update" && sample.Direction == "tx" {
				frames += sample.Frames
				bytes += sample.Bytes
			}
		}
	}
	return frames, bytes
}
