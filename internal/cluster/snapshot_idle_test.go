package cluster

import (
	"context"
	"strings"
	"testing"
	"time"

	internalproto "github.com/tursom/turntf/internal/proto"
	"github.com/tursom/turntf/internal/store"
)

func cleanSnapshotBaselineForTest(t *testing.T, m *Manager, sess *session) {
	t.Helper()
	envelope, err := m.buildSnapshotDigestEnvelope()
	if err != nil {
		t.Fatal(err)
	}
	envelope.NodeId = sess.peerID
	if err := m.handleSnapshotDigest(sess, envelope); err != nil {
		t.Fatal(err)
	}
	if m.peers[sess.peerID].lastCleanSnapshotAt.IsZero() {
		t.Fatal("matching full digest did not establish a clean baseline")
	}
}

func TestPeriodicSnapshotCleanSkipRequiresUnchangedRemoteAndRepairState(t *testing.T) {
	cases := []struct {
		name   string
		change func(*testing.T, *Manager, *session)
	}{
		{"local event", func(t *testing.T, m *Manager, _ *session) {
			if _, _, err := m.store.CreateUser(context.Background(), store.CreateUserParams{Username: "new-event", PasswordHash: "hash"}); err != nil {
				t.Fatal(err)
			}
		}},
		{"remote event", func(_ *testing.T, _ *Manager, s *session) { s.noteRemoteOriginEvent(s.peerID, 9) }},
		{"remote restart", func(_ *testing.T, m *Manager, s *session) { m.remoteRuntimeEpochs[s.peerID]++ }},
		{"pending pull", func(_ *testing.T, _ *Manager, s *session) { s.beginPendingPull(s.peerID, 0) }},
		{"pending snapshot", func(_ *testing.T, _ *Manager, s *session) {
			s.beginSnapshotRequestAt(store.SnapshotUsersPartition, internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_USERS, time.Now())
		}},
		{"dirty repair generation", func(_ *testing.T, m *Manager, s *session) {
			m.markSnapshotDigestDirty(s.peerID, true)
			m.clearSnapshotDigestDirty(s, m.peers[s.peerID].snapshotDigestGeneration)
		}},
		{"snapshot apply without event", func(t *testing.T, m *Manager, s *session) {
			before, _ := m.store.LastEventSequence(context.Background())
			chunk, err := m.store.BuildSnapshotChunk(context.Background(), store.SnapshotUsersPartition)
			if err != nil {
				t.Fatal(err)
			}
			chunk.SnapshotVersion = internalproto.SnapshotVersion
			if err := m.handleSnapshotChunk(s, &internalproto.Envelope{NodeId: s.peerID, Body: &internalproto.Envelope_SnapshotChunk{SnapshotChunk: chunk}}); err != nil {
				t.Fatal(err)
			}
			after, _ := m.store.LastEventSequence(context.Background())
			if before != after {
				t.Fatal("test requires a snapshot merge without a new event")
			}
			m.clearSnapshotDigestDirty(s, m.peers[s.peerID].snapshotDigestGeneration)
		}},
		{"other peer snapshot apply", func(_ *testing.T, m *Manager, _ *session) { m.snapshotRevision += 2 }},
		{"snapshot applying", func(_ *testing.T, m *Manager, _ *session) { m.snapshotApplying++ }},
		{"unresolved circuit", func(_ *testing.T, m *Manager, s *session) {
			m.peers[s.peerID].snapshotRepairFailures = map[string]*snapshotRepairFailure{store.SnapshotUsersPartition: {retryAt: time.Now().Add(time.Hour)}}
		}},
		{"hourly safety check", func(_ *testing.T, m *Manager, s *session) {
			m.peers[s.peerID].lastCleanSnapshotAt = time.Now().Add(-snapshotCleanMaxAge)
		}},
		{"new session", func(_ *testing.T, m *Manager, s *session) {
			replacement := readySnapshotTestSession(m, s.peerID, store.DefaultMessageWindowSize)
			replacement.conn = nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newReplicationTestManager(t, newReplicationTestStore(t, "snapshot-clean", 2))
			sess := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
			sess.conn = nil
			cleanSnapshotBaselineForTest(t, m, sess)
			m.markPeriodicSnapshotDigests(time.Now())
			if m.peers[sess.peerID].snapshotDigestDirty {
				t.Fatal("unchanged peer was not skipped")
			}
			tc.change(t, m, sess)
			m.markPeriodicSnapshotDigests(time.Now())
			if !m.peers[sess.peerID].snapshotDigestDirty {
				t.Fatal("changed remote/event/repair state incorrectly reused clean baseline")
			}
		})
	}
}

func TestPeriodicSnapshotOnlySmallerNodeInitiatesAndImmediateRepairIsBidirectional(t *testing.T) {
	m := newReplicationTestManager(t, newReplicationTestStore(t, "snapshot-direction", 2))
	lower := readySnapshotTestSession(m, testNodeID(1), store.DefaultMessageWindowSize)
	higher := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
	lower.conn, higher.conn = nil, nil
	m.markPeriodicSnapshotDigests(time.Now())
	if m.peers[lower.peerID].snapshotDigestDirty || !m.peers[higher.peerID].snapshotDigestDirty {
		t.Fatal("periodic anti-entropy was not single direction")
	}
	m.markSnapshotDigestDirty(lower.peerID, true)
	if !m.peers[lower.peerID].snapshotDigestImmediate {
		t.Fatal("direction filter blocked immediate repair")
	}
}

func TestSnapshotMatchingDigestAcknowledgementDoesNotLoop(t *testing.T) {
	m := newReplicationTestManager(t, newReplicationTestStore(t, "snapshot-ack", 2))
	lower := readySnapshotTestSession(m, testNodeID(1), store.DefaultMessageWindowSize)
	cleanSnapshotBaselineForTest(t, m, lower)
	if !m.peers[lower.peerID].snapshotDigestDirty {
		t.Fatal("initiator cannot establish clean baseline without a reciprocal digest")
	}
	higher := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
	cleanSnapshotBaselineForTest(t, m, higher)
	if m.peers[higher.peerID].snapshotDigestDirty {
		t.Fatal("matching digest acknowledgement caused a reply loop")
	}
}

func TestSnapshotPendingRepairAndIncompleteDigestCannotEstablishCleanBaseline(t *testing.T) {
	m := newReplicationTestManager(t, newReplicationTestStore(t, "snapshot-incomplete", 2))
	sess := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
	for _, mode := range []string{"pending", "missing message", "window mismatch"} {
		t.Run(mode, func(t *testing.T) {
			envelope, err := m.buildSnapshotDigestEnvelope()
			if err != nil {
				t.Fatal(err)
			}
			envelope.NodeId = sess.peerID
			switch mode {
			case "pending":
				sess.beginSnapshotRequestAt(store.SnapshotUsersPartition, internalproto.SnapshotPartitionKind_SNAPSHOT_PARTITION_KIND_USERS, time.Now())
			case "missing message":
				digest := envelope.GetSnapshotDigest()
				digest.Partitions = digest.Partitions[:len(digest.Partitions)-1]
			case "window mismatch":
				sess.remoteMessageWindowSize++
			}
			if err := m.handleSnapshotDigest(sess, envelope); err != nil {
				t.Fatal(err)
			}
			if !m.peers[sess.peerID].lastCleanSnapshotAt.IsZero() {
				t.Fatal("partial or in-flight comparison was marked clean")
			}
			sess.completeSnapshotRequest(store.SnapshotUsersPartition)
		})
	}
}

func TestSnapshotRepeatedAppliedMismatchOpensCircuitAndEventProgressResetsIt(t *testing.T) {
	logs := captureClusterLogs(t)
	m := newReplicationTestManager(t, newReplicationTestStore(t, "snapshot-circuit", 2))
	sess := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
	envelope, err := m.buildSnapshotDigestEnvelope()
	if err != nil {
		t.Fatal(err)
	}
	envelope.NodeId = sess.peerID
	remote := snapshotDigestByPartition(envelope.GetSnapshotDigest().Partitions)[store.SnapshotUsersPartition]
	remote.RowCount, remote.Hash = 1, []byte("persistent-mismatch")
	chunk, err := m.store.BuildSnapshotChunk(context.Background(), store.SnapshotUsersPartition)
	if err != nil {
		t.Fatal(err)
	}
	chunk.SnapshotVersion = internalproto.SnapshotVersion
	compare := func() {
		t.Helper()
		if err := m.handleSnapshotDigest(sess, envelope); err != nil {
			t.Fatal(err)
		}
	}
	apply := func() {
		t.Helper()
		if err := m.handleSnapshotChunk(sess, &internalproto.Envelope{NodeId: sess.peerID, Body: &internalproto.Envelope_SnapshotChunk{SnapshotChunk: chunk}}); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 3; round++ {
		compare()
		assertSnapshotRequest(t, sess, store.SnapshotUsersPartition)
		apply()
	}
	compare()
	state := m.peers[sess.peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
	if state.failures != 3 || time.Until(state.retryAt) < 59*time.Second || len(sess.send) != 0 || sess.hasSnapshotRequests() {
		t.Fatalf("repair loop was not stopped: %+v", state)
	}
	for range 10 {
		compare()
	}
	if state.failures != 3 || len(sess.send) != 0 {
		t.Fatal("duplicate digests bypassed or extended circuit")
	}
	for _, field := range []string{"snapshot_repair_circuit_open", "peer_id", "local_rows", "remote_rows", "local_hash_prefix", "remote_hash_prefix"} {
		if !strings.Contains(logs.String(), field) {
			t.Fatalf("missing diagnostic %s", field)
		}
	}
	// 重建连接不能丢失熔断。
	sess = readySnapshotTestSession(m, sess.peerID, store.DefaultMessageWindowSize)
	compare()
	if len(sess.send) != 0 {
		t.Fatal("reconnect bypassed circuit")
	}
	// 退避到期允许一次修复，下一次失败使用更长退避。
	state.retryAt = time.Now().Add(-time.Second)
	compare()
	assertSnapshotRequest(t, sess, store.SnapshotUsersPartition)
	apply()
	compare()
	if state.failures != 4 || time.Until(state.retryAt) < 119*time.Second {
		t.Fatalf("circuit did not increase backoff: %+v", state)
	}
	sess.noteRemoteOriginEvent(sess.peerID, 1)
	compare()
	assertSnapshotRequest(t, sess, store.SnapshotUsersPartition)
	apply()
	compare()
	state = m.peers[sess.peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
	if state.failures != 1 {
		t.Fatal("remote event progress did not reset circuit")
	}
	assertSnapshotRequest(t, sess, store.SnapshotUsersPartition)
	apply()
	if _, _, err := m.store.CreateUser(context.Background(), store.CreateUserParams{Username: "advance-local", PasswordHash: "hash"}); err != nil {
		t.Fatal(err)
	}
	compare()
	state = m.peers[sess.peerID].snapshotRepairFailures[store.SnapshotUsersPartition]
	if state.failures != 0 {
		t.Fatal("local event progress did not reset circuit")
	}
	assertSnapshotRequest(t, sess, store.SnapshotUsersPartition)
	for failures, want := range map[int]time.Duration{3: time.Minute, 4: 2 * time.Minute, 5: 5 * time.Minute, 6: 15 * time.Minute, 7: 30 * time.Minute, 100: 30 * time.Minute} {
		if snapshotRepairDelay(failures) != want {
			t.Fatalf("unexpected delay after %d failures", failures)
		}
	}
}

func TestSnapshotCircuitClearsOnMatchingDigestOrUnsolicitedRepair(t *testing.T) {
	m := newReplicationTestManager(t, newReplicationTestStore(t, "snapshot-reset", 2))
	sess := readySnapshotTestSession(m, testNodeID(3), store.DefaultMessageWindowSize)
	peer := m.peers[sess.peerID]
	trip := func() {
		peer.snapshotRepairFailures = map[string]*snapshotRepairFailure{store.SnapshotUsersPartition: {failures: 3, retryAt: time.Now().Add(time.Minute)}}
	}
	trip()
	cleanSnapshotBaselineForTest(t, m, sess)
	if len(peer.snapshotRepairFailures) != 0 {
		t.Fatal("matching digest retained circuit state")
	}
	trip()
	chunk, err := m.store.BuildSnapshotChunk(context.Background(), store.SnapshotUsersPartition)
	if err != nil {
		t.Fatal(err)
	}
	chunk.SnapshotVersion = internalproto.SnapshotVersion
	if err := m.handleSnapshotChunk(sess, &internalproto.Envelope{NodeId: sess.peerID, Body: &internalproto.Envelope_SnapshotChunk{SnapshotChunk: chunk}}); err != nil {
		t.Fatal(err)
	}
	if len(peer.snapshotRepairFailures) != 0 {
		t.Fatal("unsolicited valid repair retained circuit state")
	}
}
