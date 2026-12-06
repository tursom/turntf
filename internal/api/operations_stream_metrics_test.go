package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/tursom/turntf/internal/app"
	"github.com/tursom/turntf/internal/store"
)

func TestStreamMetricsHTTPStatusAndPrometheus(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		enabled   bool
		handovers uint64
		loss      float64
	}{
		{name: "disabled"},
		{name: "healthy", enabled: true},
		{name: "degraded", enabled: true, handovers: 9007199254740993, loss: 0.078},
		{name: "max_counter", enabled: true, handovers: ^uint64(0), loss: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := app.ClusterMeshStatus{
				Enabled: tc.enabled,
				Metrics: app.ClusterMeshMetrics{StreamHandoversTotal: tc.handovers},
			}
			if tc.enabled {
				input.Adjacencies = []app.ClusterMeshAdjacency{
					{RemoteNodeID: testNodeID(2), Transport: "tcp_mtls", Established: true, TCPLossEWMA: tc.loss},
					{RemoteNodeID: testNodeID(2), Transport: "tcp_mtls", Inbound: true, Established: true},
				}
				input.Routes = []app.ClusterMeshRoute{{
					DestinationNodeID: testNodeID(3), TrafficClass: "point_to_point_stream", Reachable: true,
					NextHopNodeID: testNodeID(2), OutboundTransport: "tcp_mtls", PathClass: "same_transport_forward",
					EstimatedCost: 230, TopologyGeneration: 42,
				}}
			}
			testAPI := newAuthenticatedTestAPIWithSink(t, fakeClusterStatusSink{status: app.ClusterStatus{
				NodeID: testNodeID(1), Mesh: input,
			}})
			token := loginToken(t, testAPI.handler, store.UserKey{NodeID: testNodeID(1), UserID: store.BootstrapAdminUserID}, "root-password")
			headers := map[string]string{"Authorization": "Bearer " + token}
			data := doJSONWithHeaders(t, testAPI.handler, http.MethodGet, "/ops/status", nil, headers, http.StatusOK)
			var status struct {
				Mesh struct {
					Adjacencies []map[string]json.RawMessage `json:"adjacencies"`
					Metrics     map[string]json.RawMessage   `json:"metrics"`
					Routes      []meshRoute                  `json:"routes"`
				} `json:"mesh"`
			}
			mustJSON(t, data, &status)
			if raw, ok := status.Mesh.Metrics["stream_handovers_total"]; tc.handovers == 0 {
				if ok {
					t.Fatalf("zero handovers should be omitted: %s", data)
				}
			} else {
				var got uint64
				mustJSON(t, raw, &got)
				if got != tc.handovers {
					t.Fatalf("handovers: got=%d want=%d", got, tc.handovers)
				}
			}
			if len(status.Mesh.Adjacencies) != len(input.Adjacencies) {
				t.Fatalf("unexpected adjacencies: %s", data)
			}
			for i, adj := range input.Adjacencies {
				raw, ok := status.Mesh.Adjacencies[i]["tcp_loss_ewma"]
				if adj.TCPLossEWMA == 0 {
					if ok {
						t.Fatalf("zero TCP loss should be omitted: %s", data)
					}
					continue
				}
				var got float64
				mustJSON(t, raw, &got)
				if got != adj.TCPLossEWMA {
					t.Fatalf("TCP loss: got=%v want=%v", got, adj.TCPLossEWMA)
				}
			}
			if tc.enabled {
				want := []meshRoute{meshRoute(input.Routes[0])}
				if !reflect.DeepEqual(status.Mesh.Routes, want) {
					t.Fatalf("stream routes: got=%+v want=%+v", status.Mesh.Routes, want)
				}
			}
			metrics := doPlain(t, testAPI.handler, http.MethodGet, "/metrics", headers, http.StatusOK)
			for _, want := range []string{
				"# HELP turntf_mesh_stream_handover_total Mesh stream handovers triggered by sustained path degradation.",
				"# TYPE turntf_mesh_stream_handover_total counter",
				`turntf_mesh_stream_handover_total{node_id="4096"} ` + strconv.FormatUint(tc.handovers, 10),
				"# HELP turntf_mesh_tcp_loss_ewma Maximum Mesh adjacency TCP retransmitted byte ratio EWMA per peer, transport and direction.",
				"# TYPE turntf_mesh_tcp_loss_ewma gauge",
			} {
				if !strings.Contains(metrics, want+"\n") {
					t.Fatalf("missing metric %q in:\n%s", want, metrics)
				}
			}
			if tc.enabled {
				for _, want := range []string{
					`turntf_mesh_tcp_loss_ewma{inbound="false",node_id="4096",remote_node_id="8192",transport="tcp_mtls"} ` + strconv.FormatFloat(tc.loss, 'f', -1, 64),
					`turntf_mesh_tcp_loss_ewma{inbound="true",node_id="4096",remote_node_id="8192",transport="tcp_mtls"} 0`,
				} {
					if !strings.Contains(metrics, want+"\n") {
						t.Fatalf("missing adjacency gauge %q in:\n%s", want, metrics)
					}
				}
			} else if strings.Contains(metrics, "\nturntf_mesh_tcp_loss_ewma{") {
				t.Fatal("no adjacencies should produce no TCP loss samples")
			}
		})
	}
}

func TestStreamTCPLossMetricsAggregateParallelConnections(t *testing.T) {
	var buf bytes.Buffer
	writeMeshTCPLossMetrics(&buf, "1", []app.ClusterMeshAdjacency{
		{RemoteNodeID: 2, Transport: "tcp_mtls", TCPLossEWMA: 0.01},
		{RemoteNodeID: 2, Transport: "tcp_mtls", TCPLossEWMA: 0.08},
		{RemoteNodeID: 2, Transport: "tcp_mtls", TCPLossEWMA: 0.02},
		{RemoteNodeID: 2, Transport: "tcp_mtls", Inbound: true, TCPLossEWMA: 0.03},
	})
	metric := `turntf_mesh_tcp_loss_ewma{inbound="false",node_id="1",remote_node_id="2",transport="tcp_mtls"}`
	if strings.Count(buf.String(), metric) != 1 || !strings.Contains(buf.String(), metric+" 0.08\n") {
		t.Fatalf("duplicate or incorrect parallel-connection gauge: %s", buf.String())
	}
}
