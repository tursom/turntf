package api

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/tursom/turntf/internal/app"
	"github.com/tursom/turntf/internal/store"
)

func TestWireMetricsHTTPStatusAndPrometheus(t *testing.T) {
	t.Parallel()
	for _, populated := range []bool{false, true} {
		name := "empty"
		if populated {
			name = "populated"
		}
		t.Run(name, func(t *testing.T) {
			var input app.ClusterMeshMetrics
			if populated {
				input.WireTraffic = []app.ClusterMeshWireTrafficSample{
					{EnvelopeType: "consensus_message", Transport: "tcp_mtls", Direction: "tx", Frames: 7, Bytes: 9007199254740993},
					{EnvelopeType: "time_sync_response", Transport: "websocket", Direction: "rx", Frames: 3, Bytes: 128},
					{EnvelopeType: "unknown", Transport: "libp2p", Direction: "rx", Frames: 0, Bytes: 0},
				}
				input.DialFailures = map[string]uint64{"websocket": 0, "tcp_mtls": 18446744073709551615}
			}
			testAPI := newAuthenticatedTestAPIWithSink(t, fakeClusterStatusSink{status: app.ClusterStatus{
				NodeID: testNodeID(1), Mesh: app.ClusterMeshStatus{Enabled: true, Metrics: input},
			}})
			token := loginToken(t, testAPI.handler, store.UserKey{NodeID: testNodeID(1), UserID: store.BootstrapAdminUserID}, "root-password")
			headers := map[string]string{"Authorization": "Bearer " + token}
			data := doJSONWithHeaders(t, testAPI.handler, http.MethodGet, "/ops/status", nil, headers, http.StatusOK)
			var status struct {
				Mesh struct {
					Metrics map[string]json.RawMessage `json:"metrics"`
				} `json:"mesh"`
			}
			mustJSON(t, data, &status)
			if populated {
				var wire []app.ClusterMeshWireTrafficSample
				mustJSON(t, status.Mesh.Metrics["wire_traffic"], &wire)
				if !reflect.DeepEqual(wire, input.WireTraffic) {
					t.Fatalf("wire traffic: got=%+v want=%+v", wire, input.WireTraffic)
				}
				var samples []map[string]json.RawMessage
				mustJSON(t, status.Mesh.Metrics["wire_traffic"], &samples)
				for _, field := range []string{"envelope_type", "transport", "direction", "frames", "bytes"} {
					if _, ok := samples[2][field]; !ok {
						t.Fatalf("missing wire sample field %q (including zero values): %s", field, data)
					}
				}
				var failures map[string]uint64
				mustJSON(t, status.Mesh.Metrics["dial_failures"], &failures)
				if !reflect.DeepEqual(failures, input.DialFailures) {
					t.Fatalf("dial failures: got=%v want=%v", failures, input.DialFailures)
				}
			} else {
				for _, field := range []string{"wire_traffic", "dial_failures"} {
					if _, ok := status.Mesh.Metrics[field]; ok {
						t.Fatalf("empty metric field %q should be omitted: %s", field, data)
					}
				}
			}
			metrics := doPlain(t, testAPI.handler, http.MethodGet, "/metrics", headers, http.StatusOK)
			for _, name := range []string{"turntf_mesh_wire_frames_total", "turntf_mesh_wire_bytes_total", "turntf_mesh_dial_failures_total"} {
				if !strings.Contains(metrics, "# HELP "+name+" ") || !strings.Contains(metrics, "# TYPE "+name+" counter\n") {
					t.Fatalf("missing counter metadata for %s", name)
				}
				if !populated && strings.Contains(metrics, "\n"+name+"{") {
					t.Fatalf("empty snapshot produced samples for %s", name)
				}
			}
			if populated {
				for _, want := range []string{
					`turntf_mesh_wire_frames_total{direction="tx",envelope_type="consensus_message",node_id="4096",transport="tcp_mtls"} 7`,
					`turntf_mesh_wire_bytes_total{direction="tx",envelope_type="consensus_message",node_id="4096",transport="tcp_mtls"} 9007199254740993`,
					`turntf_mesh_wire_frames_total{direction="rx",envelope_type="time_sync_response",node_id="4096",transport="websocket"} 3`,
					`turntf_mesh_wire_bytes_total{direction="rx",envelope_type="time_sync_response",node_id="4096",transport="websocket"} 128`,
					`turntf_mesh_wire_frames_total{direction="rx",envelope_type="unknown",node_id="4096",transport="libp2p"} 0`,
					`turntf_mesh_dial_failures_total{node_id="4096",transport="tcp_mtls"} 18446744073709551615`,
					`turntf_mesh_dial_failures_total{node_id="4096",transport="websocket"} 0`,
				} {
					if !strings.Contains(metrics, want+"\n") {
						t.Fatalf("missing metric %q in:\n%s", want, metrics)
					}
				}
			}
		})
	}
}
