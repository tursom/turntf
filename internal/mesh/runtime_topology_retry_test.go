package mesh

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func TestTopologyFloodRetriesFailedDownstreamWithoutNewGeneration(t *testing.T) {
	r := newTestRuntime(t, 2, newFakeAdapter(TransportWebSocket), func(o *RuntimeOptions) {
		o.DialRetryInterval = 5 * time.Millisecond
	})
	defer r.Close()
	conn, peer := newFakeConnPair(TransportWebSocket, "B", "C")
	r.registerAdjacency(conn, TransportWebSocket, &NodeHello{NodeId: 3}, false)
	var attempts atomic.Int32
	conn.sendHook = func([]byte) error {
		if attempts.Add(1) == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}
	update := &TopologyUpdate{OriginNodeId: 1, RuntimeEpoch: 1, Generation: 7}
	r.handleTopologyUpdate(context.Background(), &Adjacency{RemoteNodeID: 1}, update)
	// B has already recorded G as seen. A's periodic replay cannot forward it;
	// the failed B->C mailbox must deliver G after recovery without help.
	r.handleTopologyUpdate(context.Background(), &Adjacency{RemoteNodeID: 1}, update)
	got := receiveTestEnvelope(t, peer).GetTopologyUpdate()
	if got == nil || got.Generation != 7 || got.OriginNodeId != 1 || attempts.Load() != 2 {
		t.Fatalf("failed topology was not retried intact: update=%+v attempts=%d", got, attempts.Load())
	}
}

func TestTopologyFloodRetrySupersededByNewVersion(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportWebSocket), func(o *RuntimeOptions) { o.DialRetryInterval = time.Hour })
	defer r.Close()
	conn, peer := newFakeConnPair(TransportWebSocket, "local", "remote")
	r.registerAdjacency(conn, TransportWebSocket, &NodeHello{NodeId: 2}, false)
	failed := make(chan struct{})
	var attempts atomic.Int32
	conn.sendHook = func([]byte) error {
		if attempts.Add(1) == 1 {
			close(failed)
			return io.ErrClosedPipe
		}
		return nil
	}
	r.queueTopologyFloodNode(2, &TopologyUpdate{OriginNodeId: 3, RuntimeEpoch: 1, Generation: 1})
	<-failed
	r.queueTopologyFloodNode(2, &TopologyUpdate{OriginNodeId: 3, RuntimeEpoch: 1, Generation: 2})
	if got := receiveTestEnvelope(t, peer).GetTopologyUpdate(); got == nil || got.Generation != 2 {
		t.Fatalf("new version did not replace failed pending version: %+v", got)
	}
}

func TestTopologyFloodRetryCanceledOnCloseBeforeStart(t *testing.T) {
	r := newTestRuntime(t, 1, newFakeAdapter(TransportWebSocket), func(o *RuntimeOptions) { o.DialRetryInterval = time.Hour })
	conn, _ := newFakeConnPair(TransportWebSocket, "local", "remote")
	r.registerAdjacency(conn, TransportWebSocket, &NodeHello{NodeId: 2}, false)
	failed := make(chan struct{}, 1)
	conn.sendHook = func([]byte) error {
		select {
		case failed <- struct{}{}:
		default:
		}
		return io.ErrClosedPipe
	}
	r.queueTopologyFloodNode(2, &TopologyUpdate{OriginNodeId: 3, Generation: 1})
	<-failed
	done := make(chan struct{})
	go func() { _ = r.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close waited for topology retry backoff")
	}
}
