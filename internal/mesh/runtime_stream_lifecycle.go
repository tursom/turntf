package mesh

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"time"
)

// 私有 Mesh Query kind；旧节点不认识时超时/错误均保留 pin，无协议升级。
const streamLifecycleQueryKind = "_mesh.stream-affinity-lifecycle"

const (
	transitLifecycleHighWater = directStreamAffinityLimit * 3 / 4
	transitLifecycleBatch     = 64
	transitLifecycleInflight  = 8
	transitLifecycleInterval  = time.Second
	transitLifecycleRetry     = 30 * time.Second
	transitLifecycleTimeout   = 2 * time.Second
)

type transitStreamLifecycle struct {
	serial  uint64
	next    time.Time
	pending map[uint64]transitLifecyclePending
}

type transitLifecyclePending struct {
	source int64
	reply  chan *QueryResponse
}

type streamLifecycleRef struct {
	RuntimeEpoch uint64 `json:"runtime_epoch"`
	Target       int64  `json:"target"`
	StreamID     string `json:"stream_id"` // 固定 16 字节 ID 的 hex，避免 JSON UTF-8 替换。
	Epoch        uint64 `json:"epoch"`
}

type transitLifecycleCandidate struct {
	key    transitStreamAffinityKey
	epoch  uint64
	serial uint64
}

// admitTransitLifecycleLocked 只由新业务入场调用，调用方持有 r.mu。
// 一轮最多查 64 个 pin、8 个源节点；每秒最多一轮，每项失败后至少
// 30 秒才重试。扫描上限就是硬容量，不另建无界任务队列或 idle ticker。
func (r *Runtime) admitTransitLifecycleLocked() {
	state := &r.transitLifecycle
	if len(r.transitStreamAffinity) < transitLifecycleHighWater || len(state.pending) != 0 {
		return
	}
	now := r.now()
	if now.Before(state.next) {
		return
	}
	state.next = now.Add(transitLifecycleInterval)
	groups := make(map[int64][]transitLifecycleCandidate)
	count := 0
	for key, entry := range r.transitStreamAffinity {
		if !entry.checked.IsZero() && now.Sub(entry.checked) < transitLifecycleRetry {
			continue
		}
		if _, ok := groups[key.source]; !ok && len(groups) == transitLifecycleInflight {
			continue
		}
		groups[key.source] = append(groups[key.source], transitLifecycleCandidate{key: key, epoch: entry.epoch, serial: entry.serial})
		entry.checked = now
		r.transitStreamAffinity[key] = entry
		count++
		if count == transitLifecycleBatch {
			break
		}
	}
	if state.pending == nil {
		state.pending = make(map[uint64]transitLifecyclePending)
	}
	for source, candidates := range groups {
		// 独立私有 kind 的相关性 ID 不进入业务查询的 pending 表。
		id := r.packetID.Add(1)
		reply := make(chan *QueryResponse, 1)
		state.pending[id] = transitLifecyclePending{source: source, reply: reply}
		lifetime := r.ctx
		if lifetime == nil {
			lifetime = context.Background()
		}
		r.wg.Add(1)
		go r.queryTransitLifecycle(lifetime, source, id, candidates, reply)
	}
}

func (r *Runtime) queryTransitLifecycle(lifetime context.Context, source int64, id uint64, candidates []transitLifecycleCandidate, reply <-chan *QueryResponse) {
	defer r.wg.Done()
	defer func() {
		r.mu.Lock()
		delete(r.transitLifecycle.pending, id)
		r.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(lifetime, transitLifecycleTimeout)
	defer cancel()
	refs := make([]streamLifecycleRef, len(candidates))
	for i, candidate := range candidates {
		refs[i] = streamLifecycleRef{RuntimeEpoch: candidate.key.runtimeEpoch, Target: candidate.key.target,
			StreamID: hex.EncodeToString([]byte(candidate.key.streamID)), Epoch: candidate.epoch}
	}
	payload, err := json.Marshal(refs)
	if err != nil {
		return
	}
	envelope := &ClusterEnvelope{Body: &ClusterEnvelope_QueryRequest{QueryRequest: &QueryRequest{
		RequestId: id, Kind: streamLifecycleQueryKind, Payload: payload,
	}}}
	if err := r.RouteEnvelope(ctx, source, envelope); err != nil {
		return
	}
	select {
	case response := <-reply:
		// 只有精确 kind、源端、ID 和完整布尔向量都匹配才采用权威结果。
		// 空 payload、旧版本 unknown-kind 和任何错误均不能当作已关闭。
		if response.ErrorCode != "" || response.ErrorMessage != "" || len(response.Payload) > transitLifecycleBatch*8 {
			return
		}
		var retired []json.RawMessage
		if json.Unmarshal(response.Payload, &retired) != nil || len(retired) != len(candidates) {
			return
		}
		for _, value := range retired {
			if string(value) != "true" && string(value) != "false" {
				return
			}
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.closed {
			return
		}
		for i, candidate := range candidates {
			entry, ok := r.transitStreamAffinity[candidate.key]
			// Close/新 epoch/重新入场可能已替换条目；旧响应不得删新 pin。
			if string(retired[i]) == "true" && ok && entry.epoch == candidate.epoch && entry.serial == candidate.serial {
				delete(r.transitStreamAffinity, candidate.key)
			}
		}
	case <-ctx.Done():
	case <-r.done:
	}
}

// handleStreamLifecycleQuery 必须在业务 EnvelopeHandler/QueryHandler 之前
// 执行；顶层直连与多跳本地投递共享入口，不把内部消息泄露给业务处理器。
func (r *Runtime) handleStreamLifecycleQuery(ctx context.Context, packet *ForwardedPacket, envelope *ClusterEnvelope) (bool, error) {
	if request := envelope.GetQueryRequest(); request != nil && request.Kind == streamLifecycleQueryKind {
		if packet.SourceNodeId <= 0 || len(request.Payload) > transitLifecycleBatch*256 {
			return true, nil
		}
		var refs []streamLifecycleRef
		if json.Unmarshal(request.Payload, &refs) != nil || len(refs) == 0 || len(refs) > transitLifecycleBatch {
			return true, nil
		}
		retired := make([]bool, len(refs))
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return true, ErrRuntimeClosed
		}
		for i, ref := range refs {
			retired[i] = r.streamTransitRetiredLocked(ref)
		}
		r.mu.Unlock()
		payload, _ := json.Marshal(retired)
		return true, r.RouteQueryResponse(ctx, packet.SourceNodeId, &ClusterEnvelope{Body: &ClusterEnvelope_QueryResponse{QueryResponse: &QueryResponse{
			RequestId: request.RequestId, Kind: streamLifecycleQueryKind, Payload: payload,
		}}})
	}
	if response := envelope.GetQueryResponse(); response != nil && response.Kind == streamLifecycleQueryKind {
		r.mu.Lock()
		pending, ok := r.transitLifecycle.pending[response.RequestId]
		if ok && pending.source == packet.SourceNodeId {
			select {
			case pending.reply <- response:
			default:
			}
		}
		r.mu.Unlock()
		return true, nil
	}
	return false, nil
}

// streamTransitRetiredLocked 只使用源端实际固定状态，绝不用当前 Planner
// 的猜测路径或静默时长判定。当前 epoch 仍走多跳时，即便询问者似乎不在
// 新拓扑上也保留：它可能在固定路径的下游。多跳换路显式要求新 epoch。
func (r *Runtime) streamTransitRetiredLocked(ref streamLifecycleRef) bool {
	id, err := hex.DecodeString(ref.StreamID)
	if err != nil || len(id) != 16 || ref.Target <= 0 || ref.RuntimeEpoch == 0 {
		return false
	}
	if ref.RuntimeEpoch != r.localRuntimeEpoch {
		return true // 旧源进程已退出。
	}
	key := directStreamAffinityKey{targetNodeID: ref.Target, streamID: string(id)}
	entry, ok := r.directStreamAffinity[key]
	if !ok {
		return true // 本地 Close 或收到对端单向 Close 已删除此流。
	}
	if entry.epoch > ref.Epoch {
		return true
	}
	if entry.epoch != ref.Epoch {
		return false
	}
	if entry.handoverRequired {
		return true // 源端旧 epoch 已被墓碑阻止，必须 Resume。
	}
	if entry.adj != nil {
		// 同 epoch 静默切到直连后没有任何 active transit。与授权回收
		// 原子设置屏障，后续重入多跳必须新 epoch，避免旧响应的竞态重绑。
		entry.transitReclaimed = true
		r.directStreamAffinity[key] = entry
		return true
	}
	return false
}
