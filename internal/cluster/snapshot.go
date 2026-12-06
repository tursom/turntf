package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/tursom/turntf/internal/clock"
	internalproto "github.com/tursom/turntf/internal/proto"
	"github.com/tursom/turntf/internal/store"
	"google.golang.org/protobuf/proto"
)

const snapshotCleanMaxAge = time.Hour

// 修复成功应用后才计一次持续不匹配；网络丢包仍由 session 请求退避处理。
// 状态放在 peer 上，避免连接重建绕过熔断。
type snapshotRepairFailure struct {
	localSeq       int64
	remoteProgress map[int64]uint64
	remoteEpoch    uint64
	failures       int
	applied        bool
	retryAt        time.Time
	// 摘要由本状态持有，不能引用接收方可能复用的 protobuf/hash 切片。
	// 到期和应用后用新构建的本地摘要核对，不能依赖反向摘要回执：
	// 较小 ID 收到摘要时不会回执，单纯标脏会让较大 ID 的修复停住。
	remoteDigest *internalproto.SnapshotPartitionDigest
	session      *session
}

func (f *snapshotRepairFailure) deadline(sess *session, now time.Time) time.Time {
	if f == nil || f.remoteDigest == nil {
		return time.Time{}
	}
	if !f.retryAt.IsZero() {
		return f.retryAt
	}
	// 连接更换后旧 session 的请求已不再由调度器重试。保留 peer 级熔断，
	// 但将没有熔断期限的旧请求交给新连接重新核对和发起。
	if f.session != sess {
		return now
	}
	return time.Time{}
}

func (m *Manager) markPeriodicSnapshotDigests(now time.Time) {
	if m.store == nil {
		return
	}
	seq, err := m.store.LastEventSequence(context.Background())
	if err != nil {
		m.logWarn("snapshot_event_sequence_failed", err).Msg("cannot check clean snapshot baseline")
		return
	}
	for _, sess := range m.meshPeerSessions() {
		if m.cfg.NodeID >= sess.peerID {
			continue
		}
		remote := sess.remoteOriginProgressSnapshot()
		m.mu.Lock()
		peer := m.peers[sess.peerID]
		clean := peer != nil && peer.lastCleanSnapshotSession == sess &&
			!peer.lastCleanSnapshotAt.IsZero() && now.Sub(peer.lastCleanSnapshotAt) < snapshotCleanMaxAge &&
			peer.lastCleanSnapshotSeq == seq && peer.lastCleanSnapshotRevision == m.snapshotRevision && m.snapshotApplying == 0 &&
			peer.lastCleanSnapshotGeneration == peer.snapshotDigestGeneration &&
			maps.Equal(peer.lastCleanSnapshotRemote, remote) && !peer.snapshotDigestDirty &&
			peer.lastCleanSnapshotRemoteEpoch == m.currentRuntimeEpochForNodeLocked(sess.peerID) &&
			len(peer.snapshotRepairFailures) == 0 && !sess.hasPendingPulls() && !sess.hasSnapshotRequests()
		m.mu.Unlock()
		if !clean {
			m.markSnapshotDigestDirty(sess.peerID, false)
		}
	}
}

// buildSnapshotDigestEnvelope 构建包含本地存储快照摘要的Envelope。
// 摘要包含各分区的行数和哈希，用于快速比较节点间状态是否一致。
func (m *Manager) buildSnapshotDigestEnvelope() (*internalproto.Envelope, error) {
	if m.store == nil {
		return nil, errors.New("snapshot digest requires store")
	}
	digest, err := m.store.BuildSnapshotDigest(context.Background(), m.snapshotProducerNodeIDs())
	if err != nil {
		return nil, err
	}
	digest.SnapshotVersion = internalproto.SnapshotVersion
	return &internalproto.Envelope{
		NodeId: m.cfg.NodeID,
		Body: &internalproto.Envelope_SnapshotDigest{
			SnapshotDigest: digest,
		},
	}, nil
}

// sendSnapshotDigest 向对等节点发送快照摘要。
// 在发送前检查：复制就绪、无等待中的Pull、无等待中的快照请求、时钟保护。
func (m *Manager) sendSnapshotDigest(sess *session) bool {
	if m.store == nil || sess == nil || sess.peerID == 0 {
		return false
	}
	if !sess.isReplicationReady() || sess.hasPendingPulls() || sess.hasSnapshotRequests() || sess.isClosed() {
		return false
	}
	if sess.remoteSnapshotVersion != internalproto.SnapshotVersion {
		return false
	}
	m.mu.Lock()
	if err := m.allowSnapshotTrafficForSessionLocked(sess); err != nil {
		m.mu.Unlock()
		m.logSessionWarn("snapshot_digest_skipped_by_clock", sess, nil).
			Str("reason", err.Error()).
			Msg("skipping snapshot digest due to clock protection")
		return false
	}
	m.mu.Unlock()

	envelope, err := m.buildSnapshotDigestEnvelope()
	if err != nil {
		m.logSessionWarn("build_snapshot_digest_failed", sess, err).
			Msg("build snapshot digest failed")
		return false
	}
	m.markSnapshotDigestSent(sess.peerID)
	digest := envelope.GetSnapshotDigest()
	partitionCount := 0
	if digest != nil {
		partitionCount = len(digest.GetPartitions())
	}
	m.logSessionDebug("snapshot_digest_sent", sess).
		Int("partition_count", partitionCount).
		Msg("snapshot digest sent")
	if sess.conn == nil && m.MeshRuntime() != nil {
		if err := m.routeMeshSnapshotManifest(context.Background(), sess.peerID, digest); err != nil {
			m.logSessionWarn("mesh_snapshot_manifest_forward_failed", sess, err).
				Msg("failed to forward snapshot manifest over mesh")
			return false
		}
		return true
	}
	sess.enqueue(envelope)
	return true
}

// handleSnapshotDigest 处理接收到的快照摘要。
//
// 比较流程：
//  1. 检查预定义分区（users、attachments、login_names、user_metadata）的哈希
//  2. 对任何不匹配的分区，请求完整快照分块
//  3. 然后比较消息分区（仅当消息窗口大小匹配时）
func (m *Manager) handleSnapshotDigest(sess *session, envelope *internalproto.Envelope) error {
	if !sess.isReplicationReady() {
		return nil
	}
	if err := validatePeerEnvelope(sess, envelope); err != nil {
		return err
	}
	if m.store == nil {
		return nil
	}
	m.mu.Lock()
	if err := m.allowSnapshotTrafficForSessionLocked(sess); err != nil {
		m.mu.Unlock()
		m.logSessionWarn("snapshot_digest_rejected_by_clock", sess, nil).
			Str("reason", err.Error()).
			Msg("snapshot digest rejected by clock protection")
		return err
	}
	m.mu.Unlock()
	m.markSnapshotDigestReceived(sess.peerID)

	digest := envelope.GetSnapshotDigest()
	if digest == nil {
		return errors.New("snapshot digest body cannot be empty")
	}
	if digest.SnapshotVersion != internalproto.SnapshotVersion {
		return fmt.Errorf("unsupported snapshot digest version %q", digest.SnapshotVersion)
	}
	m.logSessionDebug("snapshot_digest_received", sess).
		Int("partition_count", len(digest.GetPartitions())).
		Str("snapshot_version", digest.SnapshotVersion).
		Msg("snapshot digest received")
	// 较大 ID 用现有摘要回执，既让发起方保存清洁基线，也覆盖
	// 只有本地持有的消息分区。较小 ID 不再回执，避免确认回环。
	if m.cfg.NodeID > sess.peerID {
		m.markSnapshotDigestDirty(sess.peerID, false)
	}

	// 摘要构建可能与复制或其他 peer 的快照合并并发；只有整个比较窗口
	// 都没有事件或修复推进时才能建立清洁基线。
	seqBefore, err := m.store.LastEventSequence(context.Background())
	if err != nil {
		return err
	}
	remoteBefore := sess.remoteOriginProgressSnapshot()
	m.mu.Lock()
	revisionBefore := m.snapshotRevision
	remoteEpochBefore := m.currentRuntimeEpochForNodeLocked(sess.peerID)
	var generationBefore uint64
	if peer := m.peers[sess.peerID]; peer != nil {
		peer.lastCleanSnapshotAt = time.Time{}
		generationBefore = peer.snapshotDigestGeneration
	}
	m.mu.Unlock()
	localDigest, err := m.store.BuildSnapshotDigest(context.Background(), m.snapshotProducerNodeIDs())
	if err != nil {
		return err
	}

	// 将分区摘要转为map便于比较
	local := snapshotDigestByPartition(localDigest.GetPartitions())
	remote := snapshotDigestByPartition(digest.GetPartitions())
	// 保留核心分区的依赖顺序：用户修复完成后再合并依赖用户的分区。
	for _, partition := range []string{store.SnapshotUsersPartition, store.SnapshotAttachmentsPartition, store.SnapshotLoginNamesPartition, store.SnapshotUserMetadataPartition} {
		remotePart, ok := remote[partition]
		if !ok {
			return fmt.Errorf("snapshot digest missing %s partition", partition)
		}
		if m.snapshotPartitionMismatch(sess, local[partition], remotePart) {
			return nil
		}
	}
	// 仅当消息窗口大小相同时比较消息分区
	if sess.remoteMessageWindowSize != m.cfg.MessageWindowSize {
		return nil
	}

	partitions := make([]string, 0, len(remote))
	for partition := range remote {
		if partition == store.SnapshotUsersPartition {
			continue
		}
		if partition == store.SnapshotAttachmentsPartition {
			continue
		}
		if partition == store.SnapshotLoginNamesPartition {
			continue
		}
		if partition == store.SnapshotUserMetadataPartition {
			continue
		}
		partitions = append(partitions, partition)
	}
	sort.Strings(partitions)

	matched := true
	for _, partition := range partitions {
		remotePartition := remote[partition]
		if remotePartition.Kind != internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_MESSAGES {
			return fmt.Errorf("snapshot digest partition %s has unsupported kind %s", partition, remotePartition.Kind)
		}
		if m.snapshotPartitionMismatch(sess, local[partition], remotePartition) {
			matched = false
		}
	}
	// 对端缺少本地分区也不能视为全量一致，等待反向核对修复。
	for partition := range local {
		if remote[partition] == nil {
			matched = false
		}
	}
	if !matched {
		return nil
	}
	seqAfter, err := m.store.LastEventSequence(context.Background())
	if err != nil {
		return err
	}
	remoteAfter := sess.remoteOriginProgressSnapshot()
	m.mu.Lock()
	peer := m.peers[sess.peerID]
	if peer != nil && peer.active == sess && seqBefore == seqAfter &&
		revisionBefore == m.snapshotRevision && m.snapshotApplying == 0 && generationBefore == peer.snapshotDigestGeneration &&
		remoteEpochBefore == m.currentRuntimeEpochForNodeLocked(sess.peerID) &&
		maps.Equal(remoteBefore, remoteAfter) && !sess.hasPendingPulls() && !sess.hasSnapshotRequests() {
		peer.lastCleanSnapshotSeq = seqAfter
		peer.lastCleanSnapshotAt = time.Now()
		peer.lastCleanSnapshotRemote = remoteAfter
		peer.lastCleanSnapshotRemoteEpoch = remoteEpochBefore
		peer.lastCleanSnapshotRevision = revisionBefore
		peer.lastCleanSnapshotGeneration = generationBefore
		peer.lastCleanSnapshotSession = sess
	}
	m.mu.Unlock()
	return nil
}

// handleSnapshotChunk 处理接收到的快照分块。
//
// 两种情况：
//  1. Request=true：对端请求本节点发送快照分块 → 构建并发送
//  2. Request=false：对端发送了本节点请求的数据 → 应用分块
func (m *Manager) handleSnapshotChunk(sess *session, envelope *internalproto.Envelope) error {
	if !sess.isReplicationReady() {
		return nil
	}
	if err := validatePeerEnvelope(sess, envelope); err != nil {
		return err
	}
	if m.store == nil {
		return nil
	}
	m.mu.Lock()
	if err := m.allowSnapshotTrafficForSessionLocked(sess); err != nil {
		m.mu.Unlock()
		m.logSessionWarn("snapshot_chunk_rejected_by_clock", sess, nil).
			Str("reason", err.Error()).
			Msg("snapshot chunk rejected by clock protection")
		return err
	}
	m.mu.Unlock()
	m.markSnapshotChunkReceived(sess.peerID)

	chunk := envelope.GetSnapshotChunk()
	if chunk == nil {
		return errors.New("snapshot chunk body cannot be empty")
	}
	if chunk.SnapshotVersion != internalproto.SnapshotVersion {
		return fmt.Errorf("unsupported snapshot chunk version %q", chunk.SnapshotVersion)
	}
	if strings.TrimSpace(chunk.Partition) == "" {
		return errors.New("snapshot chunk partition cannot be empty")
	}

	// 对端请求本节点的快照分块
	if chunk.Request {
		m.logSessionEvent("snapshot_partition_requested", sess).
			Str("partition", chunk.Partition).
			Stringer("kind", chunk.Kind).
			Msg("snapshot partition request received")
		response, err := m.store.BuildSnapshotChunk(context.Background(), chunk.Partition)
		if err != nil {
			return err
		}
		response.SnapshotVersion = internalproto.SnapshotVersion
		m.markSnapshotChunkSent(sess.peerID)
		m.logSessionDebug("snapshot_chunk_sent", sess).
			Str("partition", response.Partition).
			Stringer("kind", response.Kind).
			Int("row_count", len(response.GetRows())).
			Msg("snapshot chunk sent")
		if sess.conn == nil && m.MeshRuntime() != nil {
			return m.routeMeshSnapshotChunk(context.Background(), sess.peerID, response)
		}
		sess.enqueue(&internalproto.Envelope{
			NodeId: m.cfg.NodeID,
			Body: &internalproto.Envelope_SnapshotChunk{
				SnapshotChunk: response,
			},
		})
		return nil
	}

	// 接收对端发送的快照分块数据
	token := sess.snapshotRequestToken(chunk.Partition)
	applied := false
	defer func() {
		if applied {
			sess.completeSnapshotRequest(chunk.Partition)
		} else {
			sess.failSnapshotRequest(chunk.Partition, token, time.Now())
		}
	}()
	maxTimestamp, err := store.MaxSnapshotChunkTimestamp(chunk)
	if err != nil {
		return err
	}
	// HLC时间戳验证
	if m.cfg.MaxClockSkewMs > 0 && maxTimestamp != (clock.Timestamp{}) {
		maxAllowedWallTime := m.clock.WallTimeMs() + m.cfg.MaxClockSkewMs
		if maxTimestamp.WallTimeMs > maxAllowedWallTime {
			return fmt.Errorf("snapshot chunk %s max hlc %s exceeds local wall time %d by more than %dms", chunk.Partition, maxTimestamp, m.clock.WallTimeMs(), m.cfg.MaxClockSkewMs)
		}
	}
	m.mu.Lock()
	m.snapshotRevision++
	m.snapshotApplying++
	m.mu.Unlock()
	applyErr := m.store.ApplySnapshotChunk(context.Background(), chunk)
	m.mu.Lock()
	m.snapshotRevision++
	m.snapshotApplying--
	m.mu.Unlock()
	if applyErr != nil {
		return applyErr
	}
	if err := m.noteSnapshotRepairApplied(sess, chunk.Partition, token != 0); err != nil {
		// 数据已经提交；进度读取失败时禁用当前熔断基线，不能让请求永久在途。
		m.logSessionWarn("snapshot_repair_progress_failed", sess, err).Msg("cannot record snapshot repair progress")
	}
	applied = true
	m.logSessionEvent("snapshot_chunk_applied", sess).
		Str("partition", chunk.Partition).
		Stringer("kind", chunk.Kind).
		Int("row_count", len(chunk.GetRows())).
		Msg("snapshot chunk applied")
	m.markSnapshotDigestDirty(sess.peerID, snapshotDigestImmediateAfterRepair)
	return nil
}

// requestSnapshotPartition 向对等节点请求快照分区的完整数据。
// 返回是否已有 session 请求状态接管超时和丢包重试。
func (m *Manager) requestSnapshotPartition(sess *session, partition *internalproto.SnapshotPartitionDigest) bool {
	if partition == nil {
		return false
	}
	if strings.TrimSpace(partition.Partition) == "" {
		return false
	}
	m.mu.Lock()
	if err := m.allowSnapshotTrafficForSessionLocked(sess); err != nil {
		m.mu.Unlock()
		m.logSessionWarn("snapshot_partition_request_skipped_by_clock", sess, nil).
			Str("reason", err.Error()).
			Msg("skipping snapshot partition request due to clock protection")
		return false
	}
	m.mu.Unlock()
	token, ok := sess.beginSnapshotRequestAt(partition.Partition, partition.Kind, time.Now())
	if !ok {
		return sess.snapshotRequestToken(partition.Partition) != 0
	}
	m.sendSnapshotPartitionRequest(sess, snapshotRequestAttempt{partition: partition.Partition, kind: partition.Kind, token: token})
	return true
}

// sendSnapshotPartitionRequest is shared by the initial request and retries.
// Its failure only releases this attempt's in-flight marker; the partition's
// deduplication and backoff survive until a valid response is applied.
func (m *Manager) sendSnapshotPartitionRequest(sess *session, request snapshotRequestAttempt) {
	m.markSnapshotChunkSent(sess.peerID)
	m.logSessionEvent("snapshot_partition_requested", sess).
		Str("partition", request.partition).
		Stringer("kind", request.kind).
		Msg("requested snapshot partition from peer")
	chunk := &internalproto.SnapshotChunk{
		Partition:       request.partition,
		SnapshotVersion: internalproto.SnapshotVersion,
		Kind:            request.kind,
		Request:         true,
	}
	if sess.conn == nil && m.MeshRuntime() != nil {
		if err := m.routeMeshSnapshotChunk(context.Background(), sess.peerID, chunk); err != nil {
			sess.failSnapshotRequest(request.partition, request.token, time.Now())
			m.logSessionWarn("mesh_snapshot_chunk_request_forward_failed", sess, err).
				Msg("failed to forward snapshot chunk request over mesh")
		}
		return
	}
	sess.enqueue(&internalproto.Envelope{
		NodeId: m.cfg.NodeID,
		Body: &internalproto.Envelope_SnapshotChunk{
			SnapshotChunk: chunk,
		},
	})
}

func (m *Manager) retrySnapshotPartitions(sess *session, now time.Time) {
	if !sess.hasSnapshotRequests() {
		return
	}
	m.mu.Lock()
	err := m.allowSnapshotTrafficForSessionLocked(sess)
	m.mu.Unlock()
	if err != nil {
		return
	}
	due, expired := sess.takeSnapshotRetries(now)
	if expired > 0 {
		m.logSessionWarn("snapshot_partition_request_timeout", sess, nil).
			Int("partition_count", expired).
			Msg("snapshot response timed out; waiting for retry backoff")
	}
	for _, request := range due {
		m.sendSnapshotPartitionRequest(sess, request)
	}
}

// requestSnapshotRepairForOrigin 当追赶超出保留窗口时，请求所有分区的快照修复。
func (m *Manager) requestSnapshotRepairForOrigin(sess *session, originNodeID int64) {
	if sess == nil || originNodeID <= 0 {
		return
	}
	// 明确的保留窗口缺口必须立即修复，不沿用旧内容不匹配熔断。
	m.mu.Lock()
	if peer := m.peers[sess.peerID]; peer != nil {
		peer.snapshotRepairFailures = nil
	}
	m.mu.Unlock()
	m.markSnapshotDigestDirty(sess.peerID, snapshotDigestImmediateAfterRepair)
	partitions := []*internalproto.SnapshotPartitionDigest{
		{
			Partition: store.SnapshotUsersPartition,
			Kind:      internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_USERS,
		},
		{
			Partition: store.SnapshotLoginNamesPartition,
			Kind:      internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_LOGIN_NAMES,
		},
		{
			Partition: store.SnapshotAttachmentsPartition,
			Kind:      internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_ATTACHMENTS,
		},
		{
			Partition: store.SnapshotUserMetadataPartition,
			Kind:      internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_USER_METADATA,
		},
	}
	if sess.remoteMessageWindowSize == m.cfg.MessageWindowSize {
		partitions = append(partitions, &internalproto.SnapshotPartitionDigest{
			Partition: store.MessageSnapshotPartition(originNodeID),
			Kind:      internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_MESSAGES,
		})
	}
	for _, partition := range partitions {
		m.requestSnapshotPartition(sess, partition)
	}
}

func snapshotRepairDelay(failures int) time.Duration {
	delays := [...]time.Duration{time.Minute, 2 * time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute}
	return delays[min(max(failures-3, 0), len(delays)-1)]
}

// snapshotPartitionMismatch 返回内容是否不同；被熔断的不同分区也不能
// 标为清洁。只有成功应用一次修复后仍不一致才增加失败次数。
func (m *Manager) snapshotPartitionMismatch(sess *session, local, remote *internalproto.SnapshotPartitionDigest) bool {
	return m.snapshotPartitionMismatchAt(sess, local, remote, time.Now())
}

func (m *Manager) snapshotPartitionMismatchAt(sess *session, local, remote *internalproto.SnapshotPartitionDigest, now time.Time) bool {
	if snapshotPartitionDigestEqual(local, remote) {
		m.mu.Lock()
		if peer := m.peers[sess.peerID]; peer != nil && peer.active == sess {
			delete(peer.snapshotRepairFailures, remote.Partition)
			m.signalSnapshotWork()
		}
		m.mu.Unlock()
		return false
	}
	m.logSessionEvent("snapshot_partition_mismatch", sess).
		Str("partition", remote.Partition).Stringer("kind", remote.Kind).
		Uint64("row_count", remote.RowCount).Msg("snapshot partition mismatch detected")
	seq, err := m.store.LastEventSequence(context.Background())
	if err != nil {
		return true
	}
	progress := sess.remoteOriginProgressSnapshot()
	m.mu.Lock()
	peer := m.peers[sess.peerID]
	if peer == nil || peer.active != sess {
		m.mu.Unlock()
		return true
	}
	peer.lastCleanSnapshotAt = time.Time{}
	if peer.snapshotRepairFailures == nil {
		peer.snapshotRepairFailures = make(map[string]*snapshotRepairFailure)
	}
	state := peer.snapshotRepairFailures[remote.Partition]
	remoteEpoch := m.currentRuntimeEpochForNodeLocked(sess.peerID)
	if state == nil || state.localSeq != seq || state.remoteEpoch != remoteEpoch || !maps.Equal(state.remoteProgress, progress) {
		state = &snapshotRepairFailure{localSeq: seq, remoteProgress: progress, remoteEpoch: remoteEpoch}
		peer.snapshotRepairFailures[remote.Partition] = state
	}
	state.remoteDigest = proto.Clone(remote).(*internalproto.SnapshotPartitionDigest)
	state.session = sess
	tripped := false
	if state.applied {
		state.applied = false
		state.retryAt = time.Time{}
		state.failures++
		if state.failures >= 3 {
			state.retryAt = now.Add(snapshotRepairDelay(state.failures))
			tripped = true
		}
	}
	retryAt, failures := state.retryAt, state.failures
	m.signalSnapshotWork()
	m.mu.Unlock()
	if tripped {
		var localRows uint64
		var localHash []byte
		if local != nil {
			localRows, localHash = local.RowCount, local.Hash
		}
		m.logSessionWarn("snapshot_repair_circuit_open", sess, nil).
			Int64("peer_id", sess.peerID).Str("partition", remote.Partition).Int("failures", failures).
			Uint64("local_rows", localRows).Uint64("remote_rows", remote.RowCount).
			Str("local_hash_prefix", fmt.Sprintf("%x", localHash[:min(8, len(localHash))])).
			Str("remote_hash_prefix", fmt.Sprintf("%x", remote.Hash[:min(8, len(remote.Hash))])).
			Time("retry_at", retryAt).Msg("snapshot repair still mismatches after application; backing off automatic repair")
	}
	if !now.Before(retryAt) {
		if m.requestSnapshotPartition(sess, remote) {
			m.mu.Lock()
			// 请求超时/丢包改由 session 请求调度器接管，不能留下过期的
			// 熔断期限反复唤醒；也不能清除并发核对产生的新熔断。
			if peer.active == sess && peer.snapshotRepairFailures[remote.Partition] == state && state.retryAt.Equal(retryAt) {
				state.retryAt = time.Time{}
			}
			m.mu.Unlock()
		}
	}
	return true
}

func (m *Manager) noteSnapshotRepairApplied(sess *session, partition string, requested bool) error {
	seq, err := m.store.LastEventSequence(context.Background())
	progress := sess.remoteOriginProgressSnapshot()
	m.mu.Lock()
	defer m.mu.Unlock()
	peer := m.peers[sess.peerID]
	if peer == nil || peer.active != sess {
		return err
	}
	peer.lastCleanSnapshotAt = time.Time{}
	state := peer.snapshotRepairFailures[partition]
	if !requested || err != nil {
		// 无请求的有效快照可用作手动修复，清除此前的自动熔断。
		delete(peer.snapshotRepairFailures, partition)
		return err
	}
	remoteEpoch := m.currentRuntimeEpochForNodeLocked(sess.peerID)
	if state == nil || state.localSeq != seq || state.remoteEpoch != remoteEpoch || !maps.Equal(state.remoteProgress, progress) {
		var remoteDigest *internalproto.SnapshotPartitionDigest
		if state != nil {
			remoteDigest = state.remoteDigest
		}
		state = &snapshotRepairFailure{localSeq: seq, remoteProgress: progress, remoteEpoch: remoteEpoch, remoteDigest: remoteDigest}
		if peer.snapshotRepairFailures == nil {
			peer.snapshotRepairFailures = make(map[string]*snapshotRepairFailure)
		}
		peer.snapshotRepairFailures[partition] = state
	}
	state.applied = true
	state.session = sess
	// 应用后也必须自行核对，不能等到下一个周期摘要才推进失败计数。
	state.retryAt = time.Now()
	m.signalSnapshotWork()
	return nil
}

// retrySnapshotRepairs 用最近一次收到的远端分区摘要与当前本地状态比较。
// 保留核心分区依赖顺序；pull/分区请求完成时会唤醒循环，阻塞期间不轮询。
func (m *Manager) retrySnapshotRepairs(sess *session, now time.Time) {
	if sess.hasPendingPulls() || sess.hasSnapshotRequests() {
		return
	}
	m.mu.Lock()
	peer := m.peers[sess.peerID]
	if peer == nil || peer.active != sess || m.allowSnapshotTrafficForSessionLocked(sess) != nil {
		m.mu.Unlock()
		return
	}
	due := make(map[string]*snapshotRepairFailure)
	remote := make(map[string]*internalproto.SnapshotPartitionDigest)
	for partition, state := range peer.snapshotRepairFailures {
		if deadline := state.deadline(sess, now); !deadline.IsZero() && !now.Before(deadline) {
			due[partition], remote[partition] = state, state.remoteDigest
		}
	}
	m.mu.Unlock()
	if len(due) == 0 {
		return
	}
	digest, err := m.store.BuildSnapshotDigest(context.Background(), m.snapshotProducerNodeIDs())
	if err != nil {
		m.logSessionWarn("snapshot_repair_digest_failed", sess, err).Msg("cannot recheck snapshot repair")
		return
	}
	local := snapshotDigestByPartition(digest.GetPartitions())
	core := []string{store.SnapshotUsersPartition, store.SnapshotAttachmentsPartition, store.SnapshotLoginNamesPartition, store.SnapshotUserMetadataPartition}
	partitions := make([]string, 0, len(due))
	for partition := range due {
		if !slices.Contains(core, partition) {
			partitions = append(partitions, partition)
		}
	}
	sort.Strings(partitions)
	for _, partition := range append(core, partitions...) {
		state := due[partition]
		if state == nil {
			continue
		}
		m.mu.Lock()
		current := peer.active == sess && peer.snapshotRepairFailures[partition] == state && state.remoteDigest == remote[partition]
		if current && remote[partition].Kind == internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_MESSAGES && sess.remoteMessageWindowSize != m.cfg.MessageWindowSize {
			delete(peer.snapshotRepairFailures, partition)
			current = false
		}
		m.mu.Unlock()
		if current && m.snapshotPartitionMismatchAt(sess, local[partition], remote[partition], now) && slices.Contains(core, partition) {
			return
		}
	}
}

// markSnapshotDigestDirty 标记对等节点的快照摘要需要重新发送。
// immediate=true表示在修复后立即发送。
func (m *Manager) markSnapshotDigestDirty(peerID int64, immediate bool) {
	if m == nil || peerID <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	peer := m.peers[peerID]
	if peer == nil {
		return
	}
	peer.snapshotDigestDirty = true
	peer.snapshotDigestGeneration++
	if immediate && snapshotDigestImmediateAfterRepair {
		peer.snapshotDigestImmediate = true
	}
	m.signalSnapshotWork()
}

// clearSnapshotDigestDirty 清除快照摘要的脏标记。
func (m *Manager) clearSnapshotDigestDirty(sess *session, generation uint64) {
	if m == nil || sess == nil || sess.peerID <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	peer := m.peers[sess.peerID]
	if peer == nil || peer.active != sess || peer.snapshotDigestGeneration != generation {
		return
	}
	peer.snapshotDigestDirty = false
	peer.snapshotDigestImmediate = false
}

// markSnapshotDigestQueued 更新快照摘要的最后排队时间。
func (m *Manager) markSnapshotDigestQueued(peerID int64, queuedAt time.Time) {
	m.markSnapshotActivity(peerID, func(peer *peerState, _ time.Time) {
		peer.lastSnapshotDigestQueuedAt = queuedAt
	})
}

// flushSnapshotDigestsDue 扫描所有活跃会话，处理快照请求超时及退避重试，
// 并向有脏标记的对等节点发送快照摘要；摘要受 snapshotDigestMinInterval 限制。
func (m *Manager) flushSnapshotDigestsDue(now time.Time) {
	if m == nil || m.store == nil {
		return
	}

	type candidate struct {
		peerID         int64
		sess           *session
		lastSentAt     time.Time
		lastQueuedAt   time.Time
		dirtyImmediate bool
		dirty          bool
		generation     uint64
	}

	m.mu.Lock()
	candidates := make([]candidate, 0, len(m.peers))
	for peerID, peer := range m.peers {
		if peerID <= 0 || peer == nil || peer.active == nil {
			continue
		}
		candidates = append(candidates, candidate{
			peerID:         peerID,
			sess:           peer.active,
			lastSentAt:     peer.lastSnapshotDigestAt,
			lastQueuedAt:   peer.lastSnapshotDigestQueuedAt,
			dirtyImmediate: peer.snapshotDigestImmediate,
			dirty:          peer.snapshotDigestDirty,
			generation:     peer.snapshotDigestGeneration,
		})
	}
	m.mu.Unlock()

	for _, item := range candidates {
		if item.sess == nil || !item.sess.isReplicationReady() || item.sess.isClosed() {
			continue
		}
		if item.sess.snapshotVersion() != internalproto.SnapshotVersion {
			continue
		}
		m.retrySnapshotPartitions(item.sess, now)
		m.retrySnapshotRepairs(item.sess, now)
		if !item.dirty || item.sess.hasPendingPulls() || item.sess.hasSnapshotRequests() {
			continue
		}
		if !item.dirtyImmediate && !item.lastSentAt.IsZero() && now.Sub(item.lastSentAt) < snapshotDigestMinInterval {
			continue
		}
		if !item.lastQueuedAt.IsZero() && now.Sub(item.lastQueuedAt) < snapshotDigestSweepInterval {
			continue
		}
		m.markSnapshotDigestQueued(item.peerID, now)
		if m.sendSnapshotDigest(item.sess) {
			m.clearSnapshotDigestDirty(item.sess, item.generation)
		}
	}
}

// snapshotProducerNodeIDs 返回需要纳入快照的生产者节点ID列表。
func (m *Manager) snapshotProducerNodeIDs() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	producers := make([]int64, 0, 1+len(m.peers))
	producers = append(producers, m.cfg.NodeID)
	for peerNodeID := range m.peers {
		producers = append(producers, peerNodeID)
	}
	return producers
}

// snapShotDigestByPartition 将分区摘要切片转换为按分区名索引的map。
func snapshotDigestByPartition(partitions []*internalproto.SnapshotPartitionDigest) map[string]*internalproto.SnapshotPartitionDigest {
	index := make(map[string]*internalproto.SnapshotPartitionDigest, len(partitions))
	for _, partition := range partitions {
		if partition == nil || strings.TrimSpace(partition.Partition) == "" {
			continue
		}
		index[partition.Partition] = partition
	}
	return index
}

// snapShotPartitionDigestEqual 比较两个快照分区摘要是否相等。
// 比较类型、行数和哈希值。
func snapshotPartitionDigestEqual(local, remote *internalproto.SnapshotPartitionDigest) bool {
	if local == nil || remote == nil {
		return local == remote
	}
	return local.Kind == remote.Kind &&
		local.RowCount == remote.RowCount &&
		bytes.Equal(local.Hash, remote.Hash)
}
