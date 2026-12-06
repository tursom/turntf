package mesh

import (
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

// 中转节点不知道两端的累计确认是否覆盖全部在途帧，因此在整个 epoch 内
// 保守固定出口，不做静默重选。只有新 epoch 才能替换已有出口；失联保留
// 原连接引用并返回 ErrNoRoute，由端点的既有超时/Resume 机制恢复。
// 容量压力下仅接受源端生命周期查询的明确退休证明，绝不按 TTL/LRU 淘汰。
type transitStreamAffinityKey struct {
	source, target int64
	runtimeEpoch   uint64
	streamID       string
}

type transitStreamAffinityEntry struct {
	epoch    uint64
	adj      *Adjacency
	decision RouteDecision
	serial   uint64
	checked  time.Time
}

func (r *Runtime) pinTransitStream(packet *ForwardedPacket) (*RouteDecision, PacketSender, func(), error) {
	if len(packet.Payload) == 0 {
		return nil, nil, nil, nil
	}
	frame, err := streamRoutingHeader(r.codec, packet.Payload)
	if err != nil {
		return nil, nil, nil, err
	}
	if frame == nil || len(frame.StreamId) != 16 || frame.Kind < streamFrameKindOpen || frame.Kind > streamFrameKindClose {
		return nil, nil, nil, nil
	}
	// 累计 ACK 与 OpenAck 可乱序，不需要也不应占用中转 pin。
	if frame.Kind == streamFrameKindAck || frame.Kind == streamFrameKindOpenAck {
		return nil, nil, nil, nil
	}
	key := transitStreamAffinityKey{source: packet.SourceNodeId, target: packet.TargetNodeId,
		runtimeEpoch: packet.SourceRuntimeEpoch, streamID: string(frame.StreamId)}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, nil, nil, ErrRuntimeClosed
	}
	entry, exists := r.transitStreamAffinity[key]
	if exists && frame.Epoch < entry.epoch {
		return nil, nil, nil, ErrNoRoute
	}
	if !exists || frame.Epoch > entry.epoch {
		// 满表也必须尝试启动回收，否则所有新流都会在此永久被拒绝。
		// 仅业务入场触发；没有 ticker 或常驻空闲网络探测。
		r.admitTransitLifecycleLocked()
		if !exists && len(r.transitStreamAffinity) >= directStreamAffinityLimit {
			return nil, nil, nil, ErrNoRoute
		}
		// 先排除进入源节点和上一跳的边，再固定第一条无环出口。后续
		// 拓扑变化不能让该 epoch 在平行连接或另一下一跳之间漂移。
		snapshot := r.store.Snapshot()
		filtered := TopologySnapshot{Nodes: snapshot.Nodes, TopologyGeneration: snapshot.TopologyGeneration}
		for _, link := range snapshot.Links {
			if link.ToNodeID != packet.SourceNodeId && link.ToNodeID != packet.LastHopNodeId {
				filtered.Links = append(filtered.Links, link)
			}
		}
		decision, ok := NewPlanner(r.localNodeID).Compute(filtered, packet.TargetNodeId, TrafficPointToPointStream, packet.IngressTransport)
		if !ok {
			return nil, nil, nil, ErrNoRoute
		}
		adj := r.bestAdjacencyLocked(decision.NextHopNodeID, decision.OutboundTransport)
		if adj == nil {
			return nil, nil, nil, ErrNoRoute
		}
		r.transitLifecycle.serial++
		entry = transitStreamAffinityEntry{epoch: frame.Epoch, adj: adj, decision: decision, serial: r.transitLifecycle.serial}
		if r.transitStreamAffinity == nil {
			r.transitStreamAffinity = make(map[transitStreamAffinityKey]transitStreamAffinityEntry)
		}
		r.transitStreamAffinity[key] = entry
	}
	entry.adj.mu.Lock()
	established := entry.adj.established
	entry.adj.mu.Unlock()
	if !established {
		return nil, nil, nil, ErrNoRoute
	}
	var release func()
	if frame.Kind == streamFrameKindClose {
		release = func() {
			r.mu.Lock()
			if current, ok := r.transitStreamAffinity[key]; ok && current.epoch == frame.Epoch {
				delete(r.transitStreamAffinity, key)
			}
			r.mu.Unlock()
		}
	}
	return &entry.decision, pinnedStreamSender{runtime: r, adj: entry.adj}, release, nil
}

// streamRoutingHeader 在默认 protobuf 编码下只读取亲和所需的三个字段，
// 跳过 Data payload，避免每个中转节点重新分配和复制大块业务数据。
// 非标准编码、非单一 stream_frame 信封仍交给配置的 Codec，保留兼容性。
func streamRoutingHeader(codec EnvelopeCodec, payload []byte) (*StreamFrame, error) {
	switch codec.(type) {
	case protoCodec, *protoCodec:
		num, typ, tagLen := protowire.ConsumeTag(payload)
		if tagLen > 0 && num == 19 && typ == protowire.BytesType {
			body, n := protowire.ConsumeBytes(payload[tagLen:])
			if n > 0 && tagLen+n == len(payload) {
				frame := &StreamFrame{}
				for len(body) > 0 {
					num, typ, n := protowire.ConsumeTag(body)
					if n < 0 {
						return nil, protowire.ParseError(n)
					}
					body = body[n:]
					switch {
					case num == 1 && typ == protowire.BytesType:
						frame.StreamId, n = protowire.ConsumeBytes(body)
					case (num == 2 || num == 3) && typ == protowire.VarintType:
						var value uint64
						value, n = protowire.ConsumeVarint(body)
						if num == 2 {
							frame.Kind = uint32(value)
						} else {
							frame.Epoch = value
						}
					default:
						n = protowire.ConsumeFieldValue(num, typ, body)
					}
					if n < 0 {
						return nil, protowire.ParseError(n)
					}
					body = body[n:]
				}
				return frame, nil
			}
		}
	}
	envelope, err := codec.Decode(payload)
	if err != nil {
		return nil, err
	}
	return envelope.GetStreamFrame(), nil
}
