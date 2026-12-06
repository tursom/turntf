package cluster

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	internalproto "github.com/tursom/turntf/internal/proto"
	"github.com/tursom/turntf/internal/store"
	"google.golang.org/protobuf/proto"
)

// 用真实摘要入口、分块应用和后台 flush 建立熔断；不直接调用 mismatch。
// no-op 分块模拟成功应用后内容仍不一致的情况。
func tripSnapshotRepairDeadlineForTest(t *testing.T, m *Manager, s *session, remote *internalproto.SnapshotPartitionDigest) (*internalproto.Envelope, *internalproto.Envelope) {
	t.Helper()
	digest, err := m.buildSnapshotDigestEnvelope()
	if err != nil {
		t.Fatal(err)
	}
	digest.NodeId = s.peerID
	part := snapshotDigestByPartition(digest.GetSnapshotDigest().Partitions)[store.SnapshotUsersPartition]
	if remote == nil {
		part.RowCount, part.Hash = 1, []byte("persistent-mismatch")
	} else {
		part.RowCount, part.Hash = remote.RowCount, bytes.Clone(remote.Hash)
	}
	chunk, err := m.store.BuildSnapshotChunk(context.Background(), store.SnapshotUsersPartition)
	if err != nil {
		t.Fatal(err)
	}
	chunk.SnapshotVersion = internalproto.SnapshotVersion
	response := &internalproto.Envelope{NodeId: s.peerID, Body: &internalproto.Envelope_SnapshotChunk{SnapshotChunk: chunk}}
	if err := m.handleSnapshotDigest(s, digest); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		assertSnapshotRequest(t, s, store.SnapshotUsersPartition)
		if err := m.handleSnapshotChunk(s, response); err != nil {
			t.Fatal(err)
		}
		m.flushSnapshotDigestsDue(time.Now())
	}
	state := m.peers[s.peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
	if state == nil || state.failures != 3 || state.applied || time.Until(state.retryAt) < 59*time.Second || s.hasSnapshotRequests() {
		t.Fatalf("background scheduler did not open circuit after application: %+v", state)
	}
	clearSnapshotRepairDigestForTest(t, m, s)
	return digest, response
}

func clearSnapshotRepairDigestForTest(t *testing.T, m *Manager, s *session) {
	t.Helper()
	m.mu.Lock()
	generation := m.peers[s.peerID].snapshotDigestGeneration
	m.mu.Unlock()
	m.clearSnapshotDigestDirty(s, generation)
	for {
		select {
		case envelope := <-s.send:
			if envelope.GetSnapshotDigest() == nil {
				t.Fatalf("unexpected pending snapshot request: %+v", envelope)
			}
		default:
			return
		}
	}
}

func TestSnapshotRepairDeadlineSchedulesEachBackoffInBothDirections(t *testing.T) {
	for _, peerID := range []int64{testNodeID(1), testNodeID(3)} {
		t.Run(fmt.Sprint(peerID), func(t *testing.T) {
			m := newReplicationTestManager(t, newReplicationTestStore(t, "repair-deadline", 2))
			s := readySnapshotTestSession(m, peerID, store.DefaultMessageWindowSize)
			envelope, response := tripSnapshotRepairDeadlineForTest(t, m, s, nil)
			state := m.peers[peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
			// 接收的 protobuf/hash 不属于状态机；后续复用不能改变重试基线。
			original := snapshotDigestByPartition(envelope.GetSnapshotDigest().Partitions)[store.SnapshotUsersPartition]
			cached := bytes.Clone(state.remoteDigest.Hash)
			original.Hash[0] ^= 0xff
			if !bytes.Equal(state.remoteDigest.Hash, cached) || state.remoteDigest == original {
				t.Fatal("repair retained an alias of the incoming digest")
			}
			for _, delay := range []time.Duration{time.Minute, 2 * time.Minute, 5 * time.Minute} {
				now := time.Now()
				if remaining := state.retryAt.Sub(now); remaining < delay-time.Second || remaining > delay {
					t.Fatalf("backoff = %v, want %v", remaining, delay)
				}
				if got := m.nextSnapshotWorkDeadline(now); !got.Equal(state.retryAt) {
					t.Fatalf("circuit deadline lost to periodic anti-entropy: %v, want %v", got, state.retryAt)
				}
				m.flushSnapshotDigestsDue(state.retryAt.Add(-time.Millisecond))
				if len(s.send) != 0 || s.hasSnapshotRequests() {
					t.Fatal("repair ran before the circuit deadline")
				}
				// 将调度器时间推进到真实 deadline，无需等待分钟级退避。
				m.flushSnapshotDigestsDue(state.retryAt)
				assertSnapshotRequest(t, s, store.SnapshotUsersPartition)
				if !state.retryAt.IsZero() {
					t.Fatal("expired circuit deadline survived request handoff")
				}
				if got := m.nextSnapshotWorkDeadline(time.Now()); time.Until(got) < snapshotRequestTimeout-time.Second {
					t.Fatalf("in-flight request kept an expired circuit timer: %v", got)
				}
				m.flushSnapshotDigestsDue(time.Now())
				if len(s.send) != 0 {
					t.Fatal("in-flight repair was sent again")
				}
				if err := m.handleSnapshotChunk(s, response); err != nil {
					t.Fatal(err)
				}
				m.flushSnapshotDigestsDue(time.Now())
				clearSnapshotRepairDigestForTest(t, m, s)
			}
		})
	}
}

func TestSnapshotRepairLoopRetriesWithoutAnotherRemoteDigest(t *testing.T) {
	for _, peerID := range []int64{testNodeID(1), testNodeID(3)} {
		t.Run(fmt.Sprint(peerID), func(t *testing.T) {
			m := newReplicationTestManager(t, newReplicationTestStore(t, "repair-loop", 2))
			s := readySnapshotTestSession(m, peerID, store.DefaultMessageWindowSize)
			_, response := tripSnapshotRepairDeadlineForTest(t, m, s, nil)
			due := time.Now().Add(40 * time.Millisecond)
			m.peers[peerID].snapshotRepairFailures[store.SnapshotUsersPartition].retryAt = due
			m.ctx, m.cancel = context.WithCancel(context.Background())
			done := make(chan struct{})
			m.wg.Add(1)
			go func() { m.snapshotDigestLoop(); close(done) }()
			t.Cleanup(func() { m.cancel(); <-done })
			select {
			case sent := <-s.send:
				if chunk := sent.GetSnapshotChunk(); chunk == nil || !chunk.Request || chunk.Partition != store.SnapshotUsersPartition {
					t.Fatalf("deadline sent a digest instead of repairing: %+v", sent)
				}
				if time.Now().Before(due) {
					t.Fatal("timer fired before circuit deadline")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("idle circuit did not wake the actual snapshot loop")
			}
			if err := m.handleSnapshotChunk(s, response); err != nil {
				t.Fatal(err)
			}
			// 没有模拟远端摘要回执。两种 ID 方向都必须自行核对应用结果，
			// 延长到 2min，而不是停住或连续请求完整分区。
			timeout := time.NewTimer(2 * time.Second)
			defer timeout.Stop()
			poll := time.NewTicker(time.Millisecond)
			defer poll.Stop()
			for {
				m.mu.Lock()
				state := m.peers[peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
				backedOff := state != nil && state.failures == 4 && !state.applied && time.Until(state.retryAt) > 119*time.Second
				m.mu.Unlock()
				if backedOff {
					break
				}
				select {
				case <-poll.C:
				case <-timeout.C:
					t.Fatal("application waited for a remote digest to advance backoff")
				}
			}
			select {
			case sent := <-s.send:
				if sent.GetSnapshotDigest() == nil {
					t.Fatalf("repair bypassed renewed backoff: %+v", sent)
				}
			case <-time.After(30 * time.Millisecond):
			}
		})
	}
}

func TestSnapshotRepairDeadlineRespectsBlockers(t *testing.T) {
	for _, blocker := range []string{"pull", "clock", "not ready", "version", "closed"} {
		t.Run(blocker, func(t *testing.T) {
			m := newReplicationTestManager(t, newReplicationTestStore(t, "repair-blocked", 2))
			s := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
			tripSnapshotRepairDeadlineForTest(t, m, s, nil)
			state := m.peers[s.peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
			state.retryAt = time.Now().Add(-time.Millisecond)
			var release func()
			switch blocker {
			case "pull":
				token, _ := s.beginPendingPull(s.peerID, 0)
				release = func() { s.completePendingPull(s.peerID, token) }
			case "clock":
				m.mu.Lock()
				m.setPeerClockStateLocked(s, m.peers[s.peerID], clockStateRejected, "test rejected")
				m.mu.Unlock()
				release = func() {
					m.mu.Lock()
					m.setPeerClockStateLocked(s, m.peers[s.peerID], clockStateTrusted, "test recovered")
					m.mu.Unlock()
				}
			case "not ready":
				s.replicationReady = false
				release = s.markReplicationReady
			case "version":
				s.remoteSnapshotVersion = "unsupported"
				release = func() { s.remoteSnapshotVersion = internalproto.SnapshotVersion }
			case "closed":
				s.close()
			}
			if got := m.nextSnapshotWorkDeadline(time.Now()); !got.IsZero() {
				t.Fatalf("blocked circuit kept polling: %v", got)
			}
			m.flushSnapshotDigestsDue(time.Now())
			if len(s.send) != 0 || s.hasSnapshotRequests() {
				t.Fatal("repair bypassed blocker")
			}
			if release != nil {
				release()
				if got := m.nextSnapshotWorkDeadline(time.Now()); got.IsZero() {
					t.Fatal("unblocked circuit lost its deadline")
				}
				m.flushSnapshotDigestsDue(time.Now())
				assertSnapshotRequest(t, s, store.SnapshotUsersPartition)
			}
		})
	}
}

func TestSnapshotRepairDeadlineResetsOnProgressAndTransfersSessions(t *testing.T) {
	for _, change := range []string{"local event", "remote event", "remote epoch", "new session during backoff", "new session during request"} {
		t.Run(change, func(t *testing.T) {
			m := newReplicationTestManager(t, newReplicationTestStore(t, "repair-reset", 2))
			s := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
			tripSnapshotRepairDeadlineForTest(t, m, s, nil)
			peer := m.peers[s.peerID]
			state := peer.snapshotRepairFailures[store.SnapshotUsersPartition]
			due := state.retryAt
			switch change {
			case "local event":
				if _, _, err := m.store.CreateUser(context.Background(), store.CreateUserParams{Username: "progress", PasswordHash: "hash"}); err != nil {
					t.Fatal(err)
				}
			case "remote event":
				s.noteRemoteOriginEvent(s.peerID, 9)
			case "remote epoch":
				m.remoteRuntimeEpochs[s.peerID]++
			case "new session during backoff", "new session during request":
				if change == "new session during request" {
					state.retryAt = time.Now().Add(-time.Millisecond)
					m.flushSnapshotDigestsDue(time.Now())
					assertSnapshotRequest(t, s, store.SnapshotUsersPartition)
				}
				old := s
				s = readySnapshotTestSession(m, s.peerID, store.DefaultMessageWindowSize)
				// 新连接会标记握手摘要；这里单独检查 peer 熔断期限。
				clearSnapshotRepairDigestForTest(t, m, s)
				if change == "new session during backoff" {
					if got := m.nextSnapshotWorkDeadline(time.Now()); !got.Equal(due) {
						t.Fatalf("reconnect bypassed peer circuit: %v", got)
					}
					m.flushSnapshotDigestsDue(time.Now())
					if len(s.send) != 0 {
						t.Fatal("new session repaired before circuit deadline")
					}
				} else if m.nextSnapshotWorkDeadline(time.Now()).IsZero() {
					t.Fatal("old request was stranded after session replacement")
				}
				// 旧连接的迟到进度不能清空或重设新连接的 peer 级熔断。
				if err := m.noteSnapshotRepairApplied(old, store.SnapshotUsersPartition, false); err != nil {
					t.Fatal(err)
				}
				if peer.snapshotRepairFailures[store.SnapshotUsersPartition] != state {
					t.Fatal("retired session changed active repair state")
				}
			}
			if change != "new session during request" {
				state.retryAt = time.Now().Add(-time.Millisecond)
			}
			m.flushSnapshotDigestsDue(time.Now())
			assertSnapshotRequest(t, s, store.SnapshotUsersPartition)
			current := peer.snapshotRepairFailures[store.SnapshotUsersPartition]
			wantFailures := 0
			if change == "new session during backoff" || change == "new session during request" {
				wantFailures = 3
			}
			if current.failures != wantFailures || current.session != s || !current.retryAt.IsZero() {
				t.Fatalf("repair baseline did not reset/transfer correctly: %+v", current)
			}
		})
	}
}

func TestSnapshotRepairDeadlineClearsAfterSuccessfulScheduledRepair(t *testing.T) {
	m := newReplicationTestManager(t, newReplicationTestStore(t, "repair-success", 2))
	s := readySnapshotTestSession(m, testNodeID(1), store.DefaultMessageWindowSize)
	remoteStore := newReplicationTestStore(t, "repair-success-remote", 1)
	if _, _, err := remoteStore.CreateUser(context.Background(), store.CreateUserParams{Username: "remote-user", PasswordHash: "hash"}); err != nil {
		t.Fatal(err)
	}
	digest, err := remoteStore.BuildSnapshotDigest(context.Background(), []int64{s.peerID, m.cfg.NodeID})
	if err != nil {
		t.Fatal(err)
	}
	remote := snapshotDigestByPartition(digest.Partitions)[store.SnapshotUsersPartition]
	tripSnapshotRepairDeadlineForTest(t, m, s, remote)
	state := m.peers[s.peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
	state.retryAt = time.Now().Add(-time.Millisecond)
	m.flushSnapshotDigestsDue(time.Now())
	assertSnapshotRequest(t, s, store.SnapshotUsersPartition)
	chunk, err := remoteStore.BuildSnapshotChunk(context.Background(), store.SnapshotUsersPartition)
	if err != nil {
		t.Fatal(err)
	}
	chunk.SnapshotVersion = internalproto.SnapshotVersion
	if err := m.handleSnapshotChunk(s, &internalproto.Envelope{NodeId: s.peerID, Body: &internalproto.Envelope_SnapshotChunk{SnapshotChunk: chunk}}); err != nil {
		t.Fatal(err)
	}
	// 应用后重建本地摘要，成功路径无需远端再次发送摘要。
	m.flushSnapshotDigestsDue(time.Now())
	if len(m.peers[s.peerID].snapshotRepairFailures) != 0 || s.hasSnapshotRequests() {
		t.Fatal("successful scheduled repair retained circuit/request state")
	}
	clearSnapshotRepairDigestForTest(t, m, s)
	if got := m.nextSnapshotWorkDeadline(time.Now()); !got.IsZero() {
		t.Fatalf("successful repair retained background deadline: %v", got)
	}
	// 原始远端摘要仍然可用，证明此前清理来自本地重新构建后的匹配。
	if !proto.Equal(remote, state.remoteDigest) {
		t.Fatal("remote comparison baseline changed during successful repair")
	}
}
