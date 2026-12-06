package mesh

import "time"

func measurementEnvelope(envelope *ClusterEnvelope) bool {
	return envelope.GetTimeSyncRequest() != nil || envelope.GetTimeSyncResponse() != nil ||
		envelope.GetTopologyUpdate() != nil || envelope.GetNodeHello() != nil
}

// probeInterval 只调整发送周期；在途探测的降级和失联期限仍由 sendPing
// 独立检查。稳定主连接持续提供校时样本，备用连接承载业务后恢复快采样。
func (r *Runtime) probeInterval(adj *Adjacency, now time.Time) time.Duration {
	adj.mu.Lock()
	stable := stableProbeLocked(adj)
	adj.mu.Unlock()
	if !stable {
		return r.pingInterval
	}
	r.mu.Lock()
	primary := r.topologyAdjacencyLocked(adj.RemoteNodeID, nil)
	if primary == adj {
		r.mu.Unlock()
		return max(r.pingInterval, r.steadyPrimaryProbeInterval)
	}
	if primary == nil {
		r.mu.Unlock()
		return r.pingInterval
	}
	primary.mu.Lock()
	healthy := stableProbeLocked(primary) && len(primary.inflightPings) <= 1
	primary.mu.Unlock()
	r.mu.Unlock()
	interval := max(r.pingInterval, r.steadyStandbyProbeInterval)
	activity := adj.lastBusinessActivity.Load()
	if !healthy || (activity != 0 && now.UnixNano()-activity < int64(interval)) {
		return r.pingInterval
	}
	return interval
}

func stableProbeLocked(adj *Adjacency) bool {
	return adj.samples >= 8 && adj.sendFailures == 0 && !adj.probeDegraded && adj.tcpLossEWMA < 0.03 && adj.jitterEWMA <= max(50, adj.rttEWMA/4)
}

func (r *Runtime) standbyProbeInterval(adj *Adjacency, now time.Time) time.Duration {
	return r.probeInterval(adj, now)
}
