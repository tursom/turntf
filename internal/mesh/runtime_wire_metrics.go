package mesh

import "sort"

// WireTrafficKey 标记已编码的 mesh 帧，不包含 TLS/IP 头和握手字节。
type WireTrafficKey struct {
	EnvelopeType string
	Transport    TransportKind
	Direction    string
}

type WireTrafficSample struct {
	EnvelopeType string
	Transport    TransportKind
	Direction    string
	Frames       uint64
	Bytes        uint64
}

func envelopeTypeLabel(envelope *ClusterEnvelope) string {
	if envelope == nil {
		return "unknown"
	}
	switch envelope.Body.(type) {
	case *ClusterEnvelope_NodeHello:
		return "node_hello"
	case *ClusterEnvelope_TimeSyncRequest:
		return "time_sync_request"
	case *ClusterEnvelope_TimeSyncResponse:
		return "time_sync_response"
	case *ClusterEnvelope_TopologyUpdate:
		return "topology_update"
	case *ClusterEnvelope_QueryRequest:
		return "query_request"
	case *ClusterEnvelope_QueryResponse:
		return "query_response"
	case *ClusterEnvelope_ForwardedPacket:
		return "forwarded_packet"
	case *ClusterEnvelope_ReplicationBatch:
		return "replication_batch"
	case *ClusterEnvelope_PullRequest:
		return "pull_request"
	case *ClusterEnvelope_ReplicationAck:
		return "replication_ack"
	case *ClusterEnvelope_SnapshotManifest:
		return "snapshot_manifest"
	case *ClusterEnvelope_SnapshotChunk:
		return "snapshot_chunk"
	case *ClusterEnvelope_MembershipUpdate:
		return "membership_update"
	case *ClusterEnvelope_PresenceUpdate:
		return "presence_update"
	case *ClusterEnvelope_ConnectivityRumor:
		return "connectivity_rumor"
	case *ClusterEnvelope_ConsensusMessage:
		return "consensus_message"
	case *ClusterEnvelope_StreamFrame:
		return "stream_frame"
	case *ClusterEnvelope_RouteDiagnostic:
		return "route_diagnostic"
	default:
		return "unknown"
	}
}

func (r *Runtime) recordWireTraffic(envelope *ClusterEnvelope, kind TransportKind, direction string, n int) {
	key := WireTrafficKey{envelopeTypeLabel(envelope), kind, direction}
	r.wireMetricsMu.Lock()
	defer r.wireMetricsMu.Unlock()
	if r.wireTraffic == nil {
		r.wireTraffic = make(map[WireTrafficKey]WireTrafficSample)
	}
	sample := r.wireTraffic[key]
	sample.EnvelopeType, sample.Transport, sample.Direction = key.EnvelopeType, kind, direction
	sample.Frames++
	sample.Bytes += uint64(n)
	r.wireTraffic[key] = sample
}

func (r *Runtime) recordDialFailure(kind TransportKind) {
	r.wireMetricsMu.Lock()
	defer r.wireMetricsMu.Unlock()
	if r.dialFailures == nil {
		r.dialFailures = make(map[TransportKind]uint64)
	}
	r.dialFailures[kind]++
}

func (r *Runtime) WireTrafficSnapshot() []WireTrafficSample {
	r.wireMetricsMu.Lock()
	defer r.wireMetricsMu.Unlock()
	result := make([]WireTrafficSample, 0, len(r.wireTraffic))
	for _, sample := range r.wireTraffic {
		result = append(result, sample)
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.EnvelopeType != b.EnvelopeType {
			return a.EnvelopeType < b.EnvelopeType
		}
		if a.Transport != b.Transport {
			return a.Transport < b.Transport
		}
		return a.Direction < b.Direction
	})
	return result
}

func (r *Runtime) DialFailuresSnapshot() map[TransportKind]uint64 {
	r.wireMetricsMu.Lock()
	defer r.wireMetricsMu.Unlock()
	result := make(map[TransportKind]uint64, len(r.dialFailures))
	for kind, count := range r.dialFailures {
		result[kind] = count
	}
	return result
}
