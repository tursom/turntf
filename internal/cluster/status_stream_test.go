package cluster

import (
	"context"
	"testing"

	"github.com/tursom/turntf/internal/mesh"
)

func TestStatusPointToPointStreamRoutes(t *testing.T) {
	t.Parallel()
	m := newHandshakeTestManager(t)
	binding, err := m.BuildMeshRuntime()
	if err != nil {
		t.Fatal(err)
	}
	m.meshRuntime = binding
	t.Cleanup(func() { _ = binding.Close() })
	// 只写内存拓扑，不启动传输。覆盖直连、多跳及已发现但不可达的节点。
	for slot := uint16(1); slot <= 4; slot++ {
		update := &mesh.TopologyUpdate{
			OriginNodeId: testNodeID(slot), Generation: 7,
			ForwardingPolicy: mesh.DefaultForwardingPolicy(1),
			Transports: []*mesh.TransportCapability{{
				Transport: mesh.TransportTCPMTLS, InboundEnabled: true, OutboundEnabled: true,
			}},
		}
		if slot <= 2 {
			update.Links = []*mesh.LinkAdvertisement{{
				FromNodeId: testNodeID(slot), ToNodeId: testNodeID(slot + 1),
				Transport: mesh.TransportTCPMTLS, PathClass: mesh.PathClassDirect, CostMs: 100, Established: true,
			}}
		}
		binding.TopologyStore().ApplyTopologyUpdate(update)
	}
	status, err := m.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !status.Mesh.Enabled || status.Mesh.Metrics.StreamHandoversTotal != 0 {
		t.Fatalf("unexpected initial stream status: %+v", status.Mesh)
	}
	found := make(map[int64]bool)
	for i, route := range status.Mesh.Routes {
		if route.DestinationNodeID == m.cfg.NodeID {
			t.Fatalf("local node should not appear in routes: %+v", route)
		}
		if i > 0 {
			prev := status.Mesh.Routes[i-1]
			if prev.DestinationNodeID > route.DestinationNodeID || (prev.DestinationNodeID == route.DestinationNodeID && prev.TrafficClass >= route.TrafficClass) {
				t.Fatalf("routes are not sorted or contain duplicates: %+v", status.Mesh.Routes)
			}
		}
		if route.TrafficClass != "point_to_point_stream" {
			continue
		}
		found[route.DestinationNodeID] = true
		if route.TopologyGeneration != binding.TopologyStore().Snapshot().TopologyGeneration {
			t.Fatalf("wrong stream route generation: %+v", route)
		}
		switch route.DestinationNodeID {
		case testNodeID(2), testNodeID(3):
			wantPath := "direct"
			wantCost := int64(100)
			if route.DestinationNodeID == testNodeID(3) {
				wantPath = "same_transport_forward"
				wantCost = 220 // 两条 100ms 链路，加中转节点费用 20ms。
			}
			if !route.Reachable || route.NextHopNodeID != testNodeID(2) || route.OutboundTransport != "tcp_mtls" || route.PathClass != wantPath || route.EstimatedCost != wantCost {
				t.Fatalf("incorrect stream route: %+v", route)
			}
		case testNodeID(4):
			if route.Reachable || route.NextHopNodeID != 0 || route.EstimatedCost != 0 || route.PathClass != "" || route.OutboundTransport != "" {
				t.Fatalf("unreachable stream route contains a path: %+v", route)
			}
		default:
			t.Fatalf("unexpected destination: %+v", route)
		}
	}
	if len(found) != 3 {
		t.Fatalf("missing stream routes: %+v", status.Mesh.Routes)
	}
}
