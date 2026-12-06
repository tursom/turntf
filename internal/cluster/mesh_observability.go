package cluster

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/tursom/turntf/internal/app"
	"github.com/tursom/turntf/internal/mesh"
	"github.com/tursom/turntf/internal/store"
	"github.com/tursom/turntf/internal/trace"
)

// meshMetricSample 是网格转发的单个指标样本。
type meshMetricSample struct {
	TrafficClass string
	PathClass    string
	Value        uint64
}

// meshCostSample 是路由决策成本的单个样本。
type meshCostSample struct {
	TrafficClass string
	Value        int64
}

// meshMetricsSnapshot 是网格指标的快照集合。
type meshMetricsSnapshot struct {
	WireTraffic      []app.ClusterMeshWireTrafficSample
	DialFailures     map[string]uint64
	ForwardedPackets []meshMetricSample
	ForwardedBytes   []meshMetricSample
	RoutingNoPath    []meshMetricSample
	DecisionCost     []meshCostSample
	BridgeForwards   []meshMetricSample
}

// meshTrafficClassLabel 将流量类别枚举转换为可读的字符串标签。
func meshTrafficClassLabel(class mesh.TrafficClass) string {
	switch class {
	case mesh.TrafficControlCritical:
		return "control_critical"
	case mesh.TrafficControlQuery:
		return "control_query"
	case mesh.TrafficTransientInteractive:
		return "transient_interactive"
	case mesh.TrafficReplicationStream:
		return "replication_stream"
	case mesh.TrafficPointToPointStream:
		return "point_to_point_stream"
	case mesh.TrafficSnapshotBulk:
		return "snapshot_bulk"
	default:
		return "unspecified"
	}
}

// meshPathClassLabel 将路径类别枚举转换为可读的字符串标签。
func meshPathClassLabel(class mesh.PathClass) string {
	switch class {
	case mesh.PathClassDirect:
		return "direct"
	case mesh.PathClassSameTransportForward:
		return "same_transport_forward"
	case mesh.PathClassCrossTransportBridge:
		return "cross_transport_bridge"
	case mesh.PathClassNativeRelay:
		return "native_relay"
	default:
		return "unspecified"
	}
}

// meshTransportLabel 将传输类型枚举转换为字符串标签。
func meshTransportLabel(kind mesh.TransportKind) string {
	switch kind {
	case mesh.TransportTCPMTLS:
		return transportTCPMTLS
	case mesh.TransportLibP2P:
		return "libp2p"
	case mesh.TransportZeroMQ:
		return "zeromq"
	case mesh.TransportWebSocket:
		return "websocket"
	default:
		return "unspecified"
	}
}

// meshDispositionLabel 将转发处置枚举转换为字符串标签。
func meshDispositionLabel(disposition mesh.ForwardingDisposition) string {
	switch disposition {
	case mesh.DispositionAllow:
		return "allow"
	case mesh.DispositionDiscourage:
		return "discourage"
	case mesh.DispositionDeny:
		return "deny"
	default:
		return "unspecified"
	}
}

// meshMetricKey 组合流量类别和路径类别生成指标键。
func meshMetricKey(trafficClass string, pathClass string) string {
	return trafficClass + "|" + pathClass
}

// splitMeshMetricKey 将指标键拆分为流量类别和路径类别。
func splitMeshMetricKey(key string) (string, string) {
	parts := strings.SplitN(key, "|", 2)
	if len(parts) != 2 {
		return key, ""
	}
	return parts[0], parts[1]
}

// forwardMeshPayload 通过网格转发二进制负载。
func (m *Manager) forwardMeshPayload(ctx context.Context, targetNodeID int64, trafficClass mesh.TrafficClass, payload []byte) error {
	return m.forwardMeshPayloadWithPacketID(ctx, targetNodeID, trafficClass, 0, payload)
}

// routeMeshEnvelope 通过网格路由一个ClusterEnvelope。
func (m *Manager) routeMeshEnvelope(ctx context.Context, targetNodeID int64, trafficClass mesh.TrafficClass, envelope *mesh.ClusterEnvelope) error {
	binding := m.MeshRuntime()
	if binding == nil {
		return fmt.Errorf("mesh runtime is not attached")
	}
	return binding.RouteEnvelope(ctx, targetNodeID, envelope)
}

// forwardMeshPayloadWithPacketID 通过网格转发带数据包ID的二进制负载。
func (m *Manager) forwardMeshPayloadWithPacketID(ctx context.Context, targetNodeID int64, trafficClass mesh.TrafficClass, packetID uint64, payload []byte) error {
	return m.forwardMeshPayloadWithPacketIDAndTTL(ctx, targetNodeID, trafficClass, packetID, 0, payload)
}

// forwardMeshTransientPacket 通过网格转发一个瞬态数据包。
func (m *Manager) forwardMeshTransientPacket(ctx context.Context, packet store.TransientPacket) error {
	binding := m.MeshRuntime()
	if binding == nil {
		return fmt.Errorf("mesh runtime is not attached")
	}
	ttlHops := uint32(packet.TTLHops)
	if ttlHops == 0 {
		ttlHops = mesh.DefaultTTLHops
	}
	trafficClass := mesh.TrafficTransientInteractive
	if len(packet.Body) >= 4 && string(packet.Body[:4]) == "TTS\x01" {
		trafficClass = mesh.TrafficPointToPointStream
	}
	return binding.ForwardPacket(ctx, &mesh.ForwardedPacket{
		PacketId:        packet.PacketID,
		TraceId:         packet.TraceID,
		SourceNodeId:    packet.SourceNodeID,
		TargetNodeId:    packet.TargetNodeID,
		TrafficClass:    trafficClass,
		TtlHops:         ttlHops,
		TransientPacket: transientPacketProto(packet),
	})
}

// forwardMeshPayloadWithPacketIDAndTTL 通过网格转发带数据包ID和TTL的二进制负载。
func (m *Manager) forwardMeshPayloadWithPacketIDAndTTL(ctx context.Context, targetNodeID int64, trafficClass mesh.TrafficClass, packetID uint64, ttlHops uint32, payload []byte) error {
	binding := m.MeshRuntime()
	if binding == nil {
		return fmt.Errorf("mesh runtime is not attached")
	}
	if packetID == 0 {
		packetID = m.nextMeshForwardPacketID()
	}
	if ttlHops == 0 {
		ttlHops = mesh.DefaultTTLHops
	}
	packet := &mesh.ForwardedPacket{
		PacketId:     packetID,
		SourceNodeId: m.cfg.NodeID,
		TargetNodeId: targetNodeID,
		TrafficClass: trafficClass,
		TtlHops:      ttlHops,
		Payload:      payload,
	}
	return binding.ForwardPacket(ctx, packet)
}

// recordMeshForwarded 记录一次网格转发操作的指标。
func (m *Manager) recordMeshForwarded(trafficClass mesh.TrafficClass, pathClass mesh.PathClass, bytes int, cost int64) {
	if m == nil {
		return
	}
	classLabel := meshTrafficClassLabel(trafficClass)
	pathLabel := meshPathClassLabel(pathClass)
	key := meshMetricKey(classLabel, pathLabel)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.meshForwardedPackets == nil {
		m.meshForwardedPackets = make(map[string]uint64)
	}
	if m.meshForwardedBytes == nil {
		m.meshForwardedBytes = make(map[string]uint64)
	}
	if m.meshRoutingDecisionCost == nil {
		m.meshRoutingDecisionCost = make(map[string]int64)
	}
	m.meshForwardedPackets[key]++
	m.meshForwardedBytes[key] += uint64(maxInt64(int64(bytes), 0))
	m.meshRoutingDecisionCost[classLabel] = cost
	if pathClass == mesh.PathClassCrossTransportBridge {
		if m.meshBridgeForwards == nil {
			m.meshBridgeForwards = make(map[string]uint64)
		}
		m.meshBridgeForwards[meshMetricKey(classLabel, pathLabel)]++
	}
}

// observeMeshForwarding 处理网格转发的观测结果。
func (m *Manager) observeMeshForwarding(observation mesh.ForwardingObservation) {
	if m == nil {
		return
	}
	m.recordTraceObservation(observation)
	if observation.Stage == "received" || observation.Stage == "attempt_failed" {
		return
	}
	if observation.DropReason != "" {
		m.logInfo("mesh_packet_dropped").
			Str("reason", observation.DropReason).
			Str("traffic_class", meshTrafficClassLabel(observation.TrafficClass)).
			Int64("source_node_id", observation.SourceNodeID).
			Int64("target_node_id", observation.TargetNodeID).
			Int64("last_hop_node_id", observation.LastHopNodeID).
			Uint64("packet_id", observation.PacketID).
			Uint32("remaining_hops", observation.RemainingHops).
			Msg("inbound mesh packet was not forwarded or delivered")
		return
	}
	if observation.LoopAvoided {
		m.logInfo("mesh_route_loop_avoided").
			Int64("source_node_id", observation.SourceNodeID).
			Int64("last_hop_node_id", observation.LastHopNodeID).
			Int64("next_hop_node_id", observation.NextHopNodeID).
			Int64("target_node_id", observation.TargetNodeID).
			Uint64("packet_id", observation.PacketID).
			Str("traffic_class", meshTrafficClassLabel(observation.TrafficClass)).
			Msg("replanned packet without returning to previous hop")
	}
	if observation.NoPath {
		m.recordMeshNoPath(observation.TrafficClass)
		return
	}
	m.recordMeshForwarded(observation.TrafficClass, observation.PathClass, observation.PayloadBytes, observation.EstimatedCost)
}

func (m *Manager) recordTraceObservation(observation mesh.ForwardingObservation) {
	ids := append([]string{observation.TraceID}, observation.TraceIDs...)
	if len(ids) > 32 {
		ids = ids[:32]
	}
	peer := observation.NextHopNodeID
	if observation.Stage == "received" {
		peer = observation.LastHopNodeID
	}
	for _, id := range ids {
		if !trace.ValidID(id) {
			continue
		}
		kind := "persistent"
		if observation.RouteProbe {
			kind = "probe"
		} else if observation.TrafficClass == mesh.TrafficTransientInteractive {
			kind = "transient"
		}
		m.traceStore.Add(trace.Event{TraceID: id, Kind: kind, Stage: observation.Stage, NodeID: m.cfg.NodeID,
			SourceNodeID: observation.SourceNodeID, SourceRuntimeEpoch: observation.SourceRuntimeEpoch,
			TargetNodeID: observation.TargetNodeID, PeerNodeID: peer, PacketID: observation.PacketID,
			Transport: meshTransportLabel(observation.OutboundTransport), PathClass: meshPathClassLabel(observation.PathClass),
			EstimatedCost: observation.EstimatedCost, DurationMs: observation.DurationMs,
			TopologyGeneration: observation.TopologyGeneration, Reason: observation.DropReason})
	}
}

// recordMeshNoPath 记录一次无路径的网格路由尝试。
func (m *Manager) recordMeshNoPath(trafficClass mesh.TrafficClass) {
	if m == nil {
		return
	}
	classLabel := meshTrafficClassLabel(trafficClass)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.meshRoutingNoPath == nil {
		m.meshRoutingNoPath = make(map[string]uint64)
	}
	m.meshRoutingNoPath[meshMetricKey(classLabel, "no_path")]++
}

// meshMetricsSnapshot 获取网格指标的快照副本。
func (m *Manager) meshMetricsSnapshot() meshMetricsSnapshot {
	m.mu.Lock()
	snapshot := meshMetricsSnapshot{
		ForwardedPackets: meshMetricSamples(m.meshForwardedPackets),
		ForwardedBytes:   meshMetricSamples(m.meshForwardedBytes),
		RoutingNoPath:    meshMetricSamples(m.meshRoutingNoPath),
		DecisionCost:     meshCostSamples(m.meshRoutingDecisionCost),
		BridgeForwards:   meshMetricSamples(m.meshBridgeForwards),
	}
	m.mu.Unlock()
	// Runtime 使用独立的指标锁；先释放 Manager 锁，避免嵌套锁和热路径争抢。
	if binding := m.MeshRuntime(); binding != nil && binding.Runtime() != nil {
		runtime := binding.Runtime()
		snapshot.WireTraffic = meshWireTrafficSamples(runtime.WireTrafficSnapshot())
		failures := runtime.DialFailuresSnapshot()
		if len(failures) > 0 {
			snapshot.DialFailures = make(map[string]uint64, len(failures))
			for transport, count := range failures {
				snapshot.DialFailures[meshTransportLabel(transport)] += count
			}
		}
	}
	return snapshot
}

// meshWireTrafficSamples 转换传输标签并稳定排序，便于比较运维快照。
func meshWireTrafficSamples(values []mesh.WireTrafficSample) []app.ClusterMeshWireTrafficSample {
	out := make([]app.ClusterMeshWireTrafficSample, 0, len(values))
	for _, sample := range values {
		out = append(out, app.ClusterMeshWireTrafficSample{
			EnvelopeType: sample.EnvelopeType,
			Transport:    meshTransportLabel(sample.Transport),
			Direction:    sample.Direction,
			Frames:       sample.Frames,
			Bytes:        sample.Bytes,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.EnvelopeType != b.EnvelopeType {
			return a.EnvelopeType < b.EnvelopeType
		}
		if a.Transport != b.Transport {
			return a.Transport < b.Transport
		}
		return a.Direction < b.Direction
	})
	return out
}

// meshMetricSamples 将map转换为排序的样本切片。
func meshMetricSamples(values map[string]uint64) []meshMetricSample {
	out := make([]meshMetricSample, 0, len(values))
	for key, value := range values {
		traffic, path := splitMeshMetricKey(key)
		out = append(out, meshMetricSample{TrafficClass: traffic, PathClass: path, Value: value})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TrafficClass != out[j].TrafficClass {
			return out[i].TrafficClass < out[j].TrafficClass
		}
		return out[i].PathClass < out[j].PathClass
	})
	return out
}

// meshCostSamples 将成本map转换为排序的样本切片。
func meshCostSamples(values map[string]int64) []meshCostSample {
	out := make([]meshCostSample, 0, len(values))
	for key, value := range values {
		out = append(out, meshCostSample{TrafficClass: key, Value: value})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TrafficClass < out[j].TrafficClass })
	return out
}
