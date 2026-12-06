package mesh

import (
	"context"
	"fmt"
	"time"
)

const directStreamReselectMinHold = 5 * time.Second

// pinnedStreamSender 只使用选路时捕获的物理连接。失联后让发送端 Resume
// 推进 epoch，不能在当前 epoch 内用另一个同节点连接悄悄替代。
type pinnedStreamSender struct {
	runtime *Runtime
	adj     *Adjacency
}

func (s pinnedStreamSender) SendPacket(ctx context.Context, nextHop int64, transport TransportKind, packet *ForwardedPacket) error {
	if s.adj == nil || s.adj.RemoteNodeID != nextHop || s.adj.Transport != transport {
		return ErrNoRoute
	}
	s.adj.mu.Lock()
	established := s.adj.established
	s.adj.mu.Unlock()
	if !established {
		return ErrNoRoute
	}
	return s.runtime.sendEnvelopeCtx(ctx, s.adj.Conn, &ClusterEnvelope{Body: &ClusterEnvelope_ForwardedPacket{ForwardedPacket: packet}}, s.runtime.helloTimeout)
}

// StreamHandoversSnapshot 返回本进程因持续劣化而主动要求新 epoch 的次数。
func (r *Runtime) StreamHandoversSnapshot() uint64 {
	if r == nil {
		return 0
	}
	return r.streamHandovers.Load()
}

// directStreamPath 返回一次发送所使用的完整路径副本，避免解锁后再次查表
// 读到不同的第一跳。只有 Resume 及其反向 Ack 可以推进已有亲和的 epoch。
func (r *Runtime) directStreamPath(key directStreamAffinityKey, frame *StreamFrame) (directStreamAffinityEntry, error) {
	snapshot := r.store.Snapshot()
	var decision RouteDecision
	var routed bool
	if r.planner != nil {
		decision, routed = r.planner.Compute(snapshot, key.targetNodeID, TrafficPointToPointStream, TransportUnspecified)
	}
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return directStreamAffinityEntry{}, ErrRuntimeClosed
	}
	r.sweepStreamHandoversLocked(now)
	entry, exists := r.directStreamAffinity[key]
	replacing := exists
	canAdvance := frame.Kind == streamFrameKindResume || frame.Kind == streamFrameKindAck
	if exists && canAdvance && frame.Epoch > entry.epoch {
		exists = false
	}
	if exists {
		if entry.epoch != frame.Epoch || entry.handoverRequired {
			return entry, fmt.Errorf("mesh: stream epoch requires resume: %w", ErrNoRoute)
		}
		physical := entry.adj
		if physical == nil {
			physical = entry.pinnedAdj
		}
		if physical == nil {
			return entry, ErrNoRoute
		}
		physical.mu.Lock()
		established := physical.established
		physical.mu.Unlock()
		if !established {
			return entry, fmt.Errorf("mesh: stream affinity is no longer established: %w", ErrNoRoute)
		}

		candidate := r.streamPathCandidateLocked(key.targetNodeID, decision, routed, now)
		if candidate.physicalAdjacency() != nil && !sameStreamPath(entry, candidate) {
			currentScore := r.streamPathScoreLocked(entry, key.targetNodeID, snapshot, now)
			candidateScore := r.streamPathScoreLocked(candidate, key.targetNodeID, snapshot, now)
			if entry.quiescent() && r.directStreamMayReselect(frame.Kind) {
				// 静默意味着上一轮连续发送已结束；无论是否满足换路条件，
				// 下一轮发送都必须重新积累完整的持续劣化窗口。
				entry.degradedSince = time.Time{}
				margin := max(int64(directStreamReselectMarginMillis), currentScore/5)
				// 直连平行连接重选保留既有即时语义；跨模式或第一跳变化需驻留。
				held := true
				if entry.adj == nil || candidate.adj == nil {
					held = now.Sub(entry.pinnedAt) >= directStreamReselectMinHold
					margin = max(int64(60), currentScore/4)
				}
				if held && candidateScore+margin < currentScore {
					// 中转只知道本地固定出口，源端不能证明不同多跳路径
					// 是否再次交汇。因此多跳换路、或回收后重入多跳必须
					// 推进 epoch，不能删除旧 pin 后同 epoch 自动重绑。
					if candidate.adj == nil && (entry.adj == nil || entry.transitReclaimed) {
						entry.handoverRequired = true
						r.directStreamAffinity[key] = entry
						r.streamHandovers.Add(1)
						return entry, fmt.Errorf("mesh: stream transit path requires resume: %w", ErrNoRoute)
					}
					entry.adj, entry.pinnedAdj = candidate.adj, candidate.pinnedAdj
					entry.pinnedNextHop, entry.pinnedTransport = candidate.pinnedNextHop, candidate.pinnedTransport
					entry.pinnedCost = candidate.pinnedCost
					entry.pinnedAt, entry.degradedSince = now, time.Time{}
				}
			} else if frame.Kind == streamFrameKindData && !entry.quiescent() {
				physical.mu.Lock()
				severe := physical.tcpLossEWMA >= 0.05 || r.directStreamScoreLocked(physical, now) >= 500
				physical.mu.Unlock()
				if severe && candidateScore+max(int64(100), currentScore/3) < currentScore {
					if entry.degradedSince.IsZero() {
						entry.degradedSince = now
					}
					last := r.lastStreamHandover[key]
					if now.Sub(entry.degradedSince) >= r.streamHandoverHold &&
						(last.IsZero() || now.Sub(last) >= r.streamHandoverCooldown) &&
						(len(r.lastStreamHandover) < directStreamAffinityLimit || !last.IsZero()) {
						// 不删除亲和：旧 epoch 的后续 Data 必须继续失败，直到
						// Resume(epoch+1) 到来；否则会绕过有序帧的路径固定约束。
						entry.handoverRequired = true
						r.directStreamAffinity[key] = entry
						r.lastStreamHandover[key] = now
						r.streamHandovers.Add(1)
						return entry, fmt.Errorf("mesh: stream path degraded, handover required: %w", ErrNoRoute)
					}
				} else {
					entry.degradedSince = time.Time{}
				}
			} else if entry.quiescent() {
				entry.degradedSince = time.Time{}
			}
		} else {
			entry.degradedSince = time.Time{}
		}
	} else {
		if !replacing && len(r.directStreamAffinity) >= directStreamAffinityLimit {
			return entry, fmt.Errorf("mesh: stream affinity capacity reached: %w", ErrNoRoute)
		}
		entry = r.streamPathCandidateLocked(key.targetNodeID, decision, routed, now)
		if entry.physicalAdjacency() == nil {
			return entry, ErrNoRoute
		}
		entry.epoch = frame.Epoch
		if frame.Kind == streamFrameKindResume {
			entry.sentEnd, entry.ackedEnd = frame.Offset, frame.Offset
		}
	}
	recordDirectStreamSend(&entry, frame)
	r.directStreamAffinity[key] = entry
	return entry, nil
}

func (e directStreamAffinityEntry) physicalAdjacency() *Adjacency {
	if e.adj != nil {
		return e.adj
	}
	return e.pinnedAdj
}

func sameStreamPath(a, b directStreamAffinityEntry) bool {
	return a.adj == b.adj && a.pinnedAdj == b.pinnedAdj && a.pinnedNextHop == b.pinnedNextHop && a.pinnedTransport == b.pinnedTransport
}

// streamPathCandidateLocked 明确区分没有拓扑与已选出多跳；只有前者
// 允许启动阶段的直连兜底。调用方持有 r.mu。
func (r *Runtime) streamPathCandidateLocked(target int64, decision RouteDecision, routed bool, now time.Time) directStreamAffinityEntry {
	entry := directStreamAffinityEntry{pinnedAt: now}
	if routed && decision.NextHopNodeID != target {
		entry.pinnedNextHop, entry.pinnedTransport = decision.NextHopNodeID, decision.OutboundTransport
		entry.pinnedCost = decision.EstimatedCost
		entry.pinnedAdj = r.bestAdjacencyLocked(decision.NextHopNodeID, decision.OutboundTransport)
	} else if routed {
		if decision.OutboundTransport != TransportUnspecified {
			entry.adj = r.bestDirectStreamAdjacencyLocked(target, decision.OutboundTransport)
		}
	} else {
		entry.adj = r.bestDirectStreamAdjacencyLocked(target, TransportUnspecified)
	}
	return entry
}

// streamPathScoreLocked 重新估算固定第一跳后的剩余路径，第一跳代价使用
// 当前物理连接的测量而非可能滞后 30s 的本地公告。仅在存在替代路径时调用。
func (r *Runtime) streamPathScoreLocked(entry directStreamAffinityEntry, target int64, snapshot TopologySnapshot, now time.Time) int64 {
	adj := entry.physicalAdjacency()
	if adj == nil {
		return 1 << 50
	}
	adj.mu.Lock()
	score := r.directStreamScoreLocked(adj, now)
	adj.mu.Unlock()
	if entry.adj != nil {
		return score
	}
	filtered := TopologySnapshot{Nodes: snapshot.Nodes, TopologyGeneration: snapshot.TopologyGeneration}
	var firstCost int64
	for _, link := range snapshot.Links {
		if link.FromNodeID == r.localNodeID {
			if link.ToNodeID != entry.pinnedNextHop || link.Transport != entry.pinnedTransport {
				continue
			}
			firstCost = link.CostMs + link.JitterMs
		}
		filtered.Links = append(filtered.Links, link)
	}
	if decision, ok := NewPlanner(r.localNodeID).Compute(filtered, target, TrafficPointToPointStream, TransportUnspecified); ok {
		return max(score, decision.EstimatedCost-firstCost+score)
	}
	return 1 << 50
}

func (r *Runtime) sweepStreamHandoversLocked(now time.Time) {
	if !r.nextHandoverSweep.IsZero() && now.Before(r.nextHandoverSweep) {
		return
	}
	for key, last := range r.lastStreamHandover {
		if now.Sub(last) >= r.streamHandoverCooldown {
			delete(r.lastStreamHandover, key)
		}
	}
	r.nextHandoverSweep = now.Add(min(time.Minute, r.streamHandoverCooldown))
}
