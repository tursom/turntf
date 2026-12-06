package cluster

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/tursom/turntf/internal/app"
	"github.com/tursom/turntf/internal/mesh"
)

func TestMeshWireTrafficSamplesLabelsAndOrder(t *testing.T) {
	t.Parallel()
	input := []mesh.WireTrafficSample{
		{EnvelopeType: "time_sync_request", Transport: mesh.TransportWebSocket, Direction: "tx", Frames: 1, Bytes: 10},
		{EnvelopeType: "node_hello", Transport: mesh.TransportZeroMQ, Direction: "rx", Frames: 2, Bytes: 20},
		{EnvelopeType: "node_hello", Transport: mesh.TransportTCPMTLS, Direction: "tx", Frames: 3, Bytes: 30},
		{EnvelopeType: "node_hello", Transport: mesh.TransportTCPMTLS, Direction: "rx", Frames: 4, Bytes: 40},
		{EnvelopeType: "node_hello", Transport: mesh.TransportLibP2P, Direction: "rx", Frames: 5, Bytes: 50},
		{EnvelopeType: "unknown", Transport: mesh.TransportUnspecified, Direction: "rx", Frames: 0, Bytes: 0},
	}
	original := append([]mesh.WireTrafficSample(nil), input...)
	want := []app.ClusterMeshWireTrafficSample{
		{EnvelopeType: "node_hello", Transport: "libp2p", Direction: "rx", Frames: 5, Bytes: 50},
		{EnvelopeType: "node_hello", Transport: "tcp_mtls", Direction: "rx", Frames: 4, Bytes: 40},
		{EnvelopeType: "node_hello", Transport: "tcp_mtls", Direction: "tx", Frames: 3, Bytes: 30},
		{EnvelopeType: "node_hello", Transport: "zeromq", Direction: "rx", Frames: 2, Bytes: 20},
		{EnvelopeType: "time_sync_request", Transport: "websocket", Direction: "tx", Frames: 1, Bytes: 10},
		{EnvelopeType: "unknown", Transport: "unspecified", Direction: "rx", Frames: 0, Bytes: 0},
	}
	if got := meshWireTrafficSamples(input); !reflect.DeepEqual(got, want) {
		t.Fatalf("wire samples: got=%+v want=%+v", got, want)
	}
	if !reflect.DeepEqual(input, original) {
		t.Fatal("conversion mutated the runtime snapshot")
	}
}

func TestMeshWireMetricsStatusFromRuntime(t *testing.T) {
	managers := startLinearWebSocketManagers(t, 2)
	source := managers[0]
	waitForMeshRoute(t, source, managers[1].cfg.NodeID, mesh.TrafficControlQuery)
	// 无效 URL 在本地拨号阶段失败，避免依赖公网或抢占测试端口。
	seed := mesh.DialSeed{Transport: mesh.TransportWebSocket, Endpoint: "://invalid-wire-metrics-test"}
	if err := source.MeshRuntime().AddDialSeed(seed); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = source.MeshRuntime().RemoveDialSeed(seed) }()
	waitFor(t, 5*time.Second, func() bool {
		status, err := source.Status(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var tx, rx bool
		for _, sample := range status.Mesh.Metrics.WireTraffic {
			if sample.EnvelopeType == "node_hello" && sample.Transport == "websocket" && sample.Frames > 0 && sample.Bytes > 0 {
				tx = tx || sample.Direction == "tx"
				rx = rx || sample.Direction == "rx"
			}
		}
		return tx && rx && status.Mesh.Metrics.DialFailures["websocket"] > 0
	})
	// 调用者修改返回值，不能污染 Runtime 的累计计数。
	first := source.meshMetricsSnapshot()
	first.WireTraffic[0].Frames = 0
	first.DialFailures["websocket"] = 0
	second := source.meshMetricsSnapshot()
	if second.WireTraffic[0].Frames == 0 || second.DialFailures["websocket"] == 0 {
		t.Fatal("mutating a status snapshot changed runtime counters")
	}
}

func TestMeshWireMetricsWithoutRuntime(t *testing.T) {
	t.Parallel()
	m := newHandshakeTestManager(t)
	if snapshot := m.meshMetricsSnapshot(); len(snapshot.WireTraffic) != 0 || len(snapshot.DialFailures) != 0 {
		t.Fatalf("unexpected metrics without runtime: %+v", snapshot)
	}
	if status := m.meshStatusSnapshot(); status.Enabled || len(status.Metrics.WireTraffic) != 0 || len(status.Metrics.DialFailures) != 0 {
		t.Fatalf("unexpected status without runtime: %+v", status)
	}
}
