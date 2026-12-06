package mesh

import "time"

const (
	tcpLossMinSampleBytes = 32 << 10
	tcpQualityActiveBytes = 64 << 10
	tcpQualityReadPeriod  = 2 * time.Second
	tcpQualityIdlePeriod  = 10 * time.Second
	tcpLossDeadzone       = 0.02
	tcpLossPenaltyScaleMs = 4000.0
	tcpLossPenaltyMaxMs   = 800
	tcpQueuePenaltyMaxMs  = 200
	tcpFastLossThreshold  = 0.05

	fastQualityPublishCooldown = 5 * time.Second
)

// sampleAdjacencyTCPQuality 只读取本地 socket，不发送探测包。调用方不得持有
// r.mu 或 adj.mu；now 应使用本地单调时钟，与 lastProbeSent 的时间来源一致。
// sendPing 每两秒调用即可：基线、实际探测到期、活跃流量和空闲衰减各自触发读取。
func (r *Runtime) sampleAdjacencyTCPQuality(adj *Adjacency, now time.Time) {
	if r == nil || adj == nil {
		return
	}
	provider, ok := adj.Conn.(TCPInfoProvider)
	if !ok {
		return
	}
	// probeInterval 内部按 r.mu -> adj.mu 取锁，必须在持有 adj.mu 前调用。
	interval := r.probeInterval(adj, now)
	adj.mu.Lock()
	if !adj.established {
		adj.mu.Unlock()
		return
	}
	elapsed := now.Sub(adj.lastTCPReadAt)
	if !adj.lastTCPReadAt.IsZero() && elapsed < tcpQualityReadPeriod {
		adj.mu.Unlock()
		return
	}
	activity := adj.activity.Load()
	active := activity-adj.lastTCPActivity >= tcpQualityActiveBytes
	probeDue := len(adj.inflightPings) == 0 &&
		(adj.lastProbeSent.IsZero() || now.Sub(adj.lastProbeSent) >= interval)
	// 同时支持在实际发送探测之前和之后接入；响应回调不会重复读取同一个探测。
	probeSent := adj.lastProbeSent.After(adj.lastTCPReadAt)
	if adj.tcpSampleInitialized && !probeDue && !probeSent && !active && elapsed < tcpQualityIdlePeriod {
		adj.mu.Unlock()
		return
	}
	// 即使 provider 暂不可用也限频重试。adj.mu 串行化读取及基线更新，避免
	// 并发回调取得的旧计数覆盖新基线；这里不持有 r.mu，也不执行网络 I/O。
	adj.lastTCPReadAt = now
	adj.lastTCPActivity = activity
	info, ok := provider.TCPInfo()
	if !ok {
		adj.mu.Unlock()
		return
	}
	if !adj.tcpSampleInitialized || info.BytesSent < adj.lastTCPBytesSent || info.BytesRetrans < adj.lastTCPBytesRetrans {
		adj.tcpSampleInitialized = true
		resetTCPQualityBaselineLocked(adj, info, now)
		adj.mu.Unlock()
		return
	}

	previousLoss, previousQueue := adj.tcpLossEWMA, adj.tcpQueueEWMA
	dSent := info.BytesSent - adj.lastTCPBytesSent
	dRetrans := info.BytesRetrans - adj.lastTCPBytesRetrans
	idleWindow := dSent < tcpLossMinSampleBytes && now.Sub(adj.lastTCPSampleAt) >= tcpQualityIdlePeriod
	if dSent >= tcpLossMinSampleBytes {
		ratio := min(1.0, float64(dRetrans)/float64(dSent))
		adj.tcpLossEWMA = smoothTCPQuality(adj.tcpLossEWMA, ratio)
		resetTCPQualityBaselineLocked(adj, info, now)
	} else if idleWindow {
		adj.tcpLossEWMA *= 0.7
		if adj.tcpLossEWMA < 0.005 {
			adj.tcpLossEWMA = 0
		}
		resetTCPQualityBaselineLocked(adj, info, now)
	}
	// 不足 32 KiB 时保留字节基线，允许多个小窗口积累；读取时间单独限频，
	// 因而每两秒的真实探测不会阻止十秒空闲衰减。
	queue := tcpQueueSignal(info)
	if idleWindow && queue == 0 {
		adj.tcpQueueEWMA *= 0.7
	} else {
		adj.tcpQueueEWMA = smoothTCPQuality(adj.tcpQueueEWMA, queue)
	}
	if adj.tcpQueueEWMA < 0.005 {
		adj.tcpQueueEWMA = 0
	}
	crossedLoss := previousLoss < tcpFastLossThreshold && adj.tcpLossEWMA >= tcpFastLossThreshold
	changed := previousLoss != adj.tcpLossEWMA || previousQueue != adj.tcpQueueEWMA
	adj.mu.Unlock()
	if changed {
		r.qualityDirty.Store(true)
		r.maybeFastQualityPublish(adj, now, crossedLoss)
	}
}

// resetTCPQualityBaselineLocked 要求持有 adj.mu；计数器重置不视为质量变化。
func resetTCPQualityBaselineLocked(adj *Adjacency, info TCPInfo, now time.Time) {
	adj.lastTCPBytesSent = info.BytesSent
	adj.lastTCPBytesRetrans = info.BytesRetrans
	adj.lastTCPSampleAt = now
}

func smoothTCPQuality(previous, sample float64) float64 {
	alpha := 0.15
	if sample > previous {
		alpha = 0.35
	}
	return (1-alpha)*previous + alpha*sample
}

// tcpQueueSignal 将超过 300ms 的大队列映射到 [0, 1]，满值对应 200ms
// 惩罚；小于等于 512 KiB 或没有送达速率时不推断拥塞。先转 float64，
// 避免 NotSentBytes 的 uint32 乘法溢出，也不依赖可能高估的 pacing 速率。
func tcpQueueSignal(info TCPInfo) float64 {
	if info.NotSentBytes <= 512<<10 || info.DeliveryRateBps == 0 {
		return 0
	}
	queueMs := float64(info.NotSentBytes) * 1000 / float64(info.DeliveryRateBps)
	return min(1.0, max(0.0, (queueMs-300)/(2*tcpQueuePenaltyMaxMs)))
}

// tcpLossPenaltyLocked 要求持有 adj.mu。返回重传惩罚（最多 800ms）与
// 平滑队列惩罚（最多 200ms）之和；只需在 adjacencyPenaltyLocked 加一次。
func tcpLossPenaltyLocked(adj *Adjacency) int64 {
	if adj == nil {
		return 0
	}
	loss := min(float64(tcpLossPenaltyMaxMs), max(0.0, (adj.tcpLossEWMA-tcpLossDeadzone)*tcpLossPenaltyScaleMs))
	queue := min(1.0, max(0.0, adj.tcpQueueEWMA)) * tcpQueuePenaltyMaxMs
	return int64(loss) + int64(queue)
}

// maybeFastQualityPublish 在普通合并窗口之前唤醒发布循环。调用方不得持锁；
// 本方法按 r.mu -> adj.mu 读取质量，释放全部锁后才调用 scheduleQualityPublish。
// crossedLoss 仅表示本次样本由低于 5% 上穿阈值，持续高丢包不能反复传 true。
func (r *Runtime) maybeFastQualityPublish(adj *Adjacency, now time.Time, crossedLoss bool) {
	if r == nil || adj == nil {
		return
	}
	r.mu.Lock()
	if r.closed || r.adjByConn[adj.Conn] != adj ||
		(!r.lastFastQualityPublish.IsZero() && now.Sub(r.lastFastQualityPublish) < fastQualityPublishCooldown) {
		r.mu.Unlock()
		return
	}
	adj.mu.Lock()
	established := adj.established
	adj.mu.Unlock()
	if !established {
		r.mu.Unlock()
		return
	}
	urgent := crossedLoss
	if !urgent {
		// RTT 跃变只有在近期承载业务时才突破合并窗口；纯空闲的探测
		// 即使抖动较大，也继续遵守 mesh-v1alpha4 的 30s 合并策略。
		activity := adj.lastBusinessActivity.Load()
		if activity == 0 || now.UnixNano() < activity || now.UnixNano()-activity > int64(30*time.Second) {
			r.mu.Unlock()
			return
		}
		// 公告只保留同节点、同传输的最佳平行连接，并以 CostMs+JitterMs
		// 比较质量。不能拿较差备用连接或上一采样值替代真实公告基线。
		previous := r.lastUpdate[r.localNodeID]
		if previous != nil {
			for _, link := range previous.Links {
				if link == nil || !link.Established || link.FromNodeId != r.localNodeID ||
					link.ToNodeId != adj.RemoteNodeID || link.Transport != adj.Transport {
					continue
				}
				var next int64
				found := false
				for _, candidate := range r.adjByRoute[routeAdjacencyKey{nodeID: adj.RemoteNodeID, transport: adj.Transport}] {
					if candidate == nil {
						continue
					}
					candidate.mu.Lock()
					score := r.adjacencyCostLocked(candidate, now) + clampNonNegative(int64(candidate.jitterEWMA))
					live := candidate.established
					candidate.mu.Unlock()
					if live && (!found || score < next) {
						next, found = score, true
					}
				}
				prev := int64(link.CostMs) + int64(link.JitterMs)
				diff := next - prev
				if diff < 0 {
					diff = -diff
				}
				urgent = found && diff >= 150 && diff*2 >= prev
				break
			}
		}
	}
	if urgent {
		r.lastFastQualityPublish = now
	}
	r.mu.Unlock()
	if urgent {
		r.scheduleQualityPublish()
	}
}
