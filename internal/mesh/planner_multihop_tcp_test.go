package mesh

import "testing"

func plannerMultiHopTCPSnapshot(directCost int64) TopologySnapshot {
	snapshot := testSnapshotWithNodes(
		testNode(1, true, 1, true, TransportTCPMTLS, TransportWebSocket),
		testNode(2, true, 1, true, TransportTCPMTLS, TransportWebSocket),
		testNode(3, true, 1, true, TransportTCPMTLS, TransportWebSocket),
	)
	snapshot.TopologyGeneration = 37
	snapshot.Links = []LinkState{
		{FromNodeID: 1, ToNodeID: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: directCost, Established: true},
		{FromNodeID: 1, ToNodeID: 2, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 100, Established: true},
		{FromNodeID: 2, ToNodeID: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 100, Established: true},
	}
	return snapshot
}

func assertPlannerMultiHopTCPRoute(t *testing.T, snapshot TopologySnapshot, class TrafficClass, ingress TransportKind, nextHop int64, transport TransportKind, pathClass PathClass, cost int64) {
	t.Helper()
	want := RouteDecision{
		DestinationNodeID:  3,
		NextHopNodeID:      nextHop,
		OutboundTransport:  transport,
		PathClass:          pathClass,
		EstimatedCost:      cost,
		TopologyGeneration: snapshot.TopologyGeneration,
	}
	got, ok := NewPlanner(1).Compute(snapshot, 3, class, ingress)
	if !ok || got != want {
		t.Fatalf("unexpected route: ok=%t got=%+v want=%+v", ok, got, want)
	}
}

func TestPlannerMultiHopTCPDegradationAndRecovery(t *testing.T) {
	t.Parallel()

	// 同一 Planner 随新快照绕行、保留迟滞并在直连恢复后回切。
	planner := NewPlanner(1)
	for _, tc := range []struct {
		directCost int64
		nextHop    int64
		cost       int64
		pathClass  PathClass
	}{
		{1000, 2, 220, PathClassSameTransportForward},
		{250, 3, 250, PathClassDirect}, // 多跳仅便宜 30ms，不足以绕行。
		{150, 3, 150, PathClassDirect},
	} {
		snapshot := plannerMultiHopTCPSnapshot(tc.directCost)
		got, ok := planner.Compute(snapshot, 3, TrafficPointToPointStream, TransportUnspecified)
		if !ok || got.NextHopNodeID != tc.nextHop || got.OutboundTransport != TransportTCPMTLS || got.PathClass != tc.pathClass || got.EstimatedCost != tc.cost || got.TopologyGeneration != snapshot.TopologyGeneration {
			t.Fatalf("direct cost=%d: unexpected route: ok=%t decision=%+v", tc.directCost, ok, got)
		}
	}
}

func TestPlannerMultiHopTCPNotMaskedByOtherPaths(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		link LinkState
	}{
		{"cheaper direct WSS", LinkState{FromNodeID: 1, ToNodeID: 3, Transport: TransportWebSocket, PathClass: PathClassDirect, CostMs: 180, Established: true}},
		// WSS 到达中间节点后桥接到 TCP，抢占全局搜索的 (2, TCP) 状态。
		{"cheaper bridge into TCP state", LinkState{FromNodeID: 1, ToNodeID: 2, Transport: TransportWebSocket, PathClass: PathClassDirect, CostMs: 1, Established: true}},
		{"cheaper native relay into TCP state", LinkState{FromNodeID: 1, ToNodeID: 2, Transport: TransportTCPMTLS, PathClass: PathClassNativeRelay, CostMs: 1, Established: true}},
		{"cheaper native relay into destination", LinkState{FromNodeID: 2, ToNodeID: 3, Transport: TransportTCPMTLS, PathClass: PathClassNativeRelay, CostMs: 1, Established: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := plannerMultiHopTCPSnapshot(1000)
			snapshot.Links = append(snapshot.Links, tc.link)
			assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 2, TransportTCPMTLS, PathClassSameTransportForward, 220)
		})
	}
}

func TestPlannerMultiHopTCPMarginBoundaries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		directCost int64
		multiCost  int64
		wantMulti  bool
	}{
		{"minimum margin equal", 240, 180, false},
		{"minimum margin exceeded", 240, 179, true},
		{"relative margin equal", 1000, 750, false},
		{"relative margin exceeded", 1000, 749, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := plannerMultiHopTCPSnapshot(tc.directCost)
			snapshot.Links[2].CostMs = tc.multiCost - 100 - 20
			nextHop, pathClass, cost := int64(3), PathClassDirect, tc.directCost
			if tc.wantMulti {
				nextHop, pathClass, cost = 2, PathClassSameTransportForward, tc.multiCost
			}
			assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, nextHop, TransportTCPMTLS, pathClass, cost)
		})
	}
}

func TestPlannerMultiHopTCPHonorsTransitAndCost(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		mutate func(*TopologySnapshot)
	}{
		{"transit disabled", func(s *TopologySnapshot) { s.Nodes[2].ForwardingPolicy.TransitEnabled = false }},
		{"traffic denied", func(s *TopologySnapshot) {
			for _, rule := range s.Nodes[2].ForwardingPolicy.TrafficRules {
				if rule.TrafficClass == TrafficPointToPointStream {
					rule.Disposition = DispositionDeny
				}
			}
		}},
		{"link not established", func(s *TopologySnapshot) { s.Links[2].Established = false }},
		{"jitter consumes advantage", func(s *TopologySnapshot) { s.Links[2].JitterMs = 600 }},
		{"transit fee consumes advantage", func(s *TopologySnapshot) { s.Nodes[2].ForwardingPolicy.NodeFeeWeight = 30 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := plannerMultiHopTCPSnapshot(1000)
			tc.mutate(&snapshot)
			// 更便宜的 WSS 不能绕过直连 TCP 保护或中转策略。
			snapshot.Links = append(snapshot.Links, LinkState{FromNodeID: 1, ToNodeID: 3, Transport: TransportWebSocket, PathClass: PathClassDirect, CostMs: 180, Established: true})
			assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 3, TransportTCPMTLS, PathClassDirect, 1000)
		})
	}
	t.Run("direct jitter included", func(t *testing.T) {
		snapshot := plannerMultiHopTCPSnapshot(250)
		snapshot.Links[0].JitterMs = 50
		assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 2, TransportTCPMTLS, PathClassSameTransportForward, 220)
	})
	t.Run("best parallel direct link protected", func(t *testing.T) {
		snapshot := plannerMultiHopTCPSnapshot(1000)
		snapshot.Links = append(snapshot.Links, LinkState{FromNodeID: 1, ToNodeID: 3, Transport: TransportTCPMTLS, PathClass: PathClassDirect, CostMs: 250, Established: true})
		assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 3, TransportTCPMTLS, PathClassDirect, 250)
	})
}

func TestPlannerMultiHopTCPAllTrafficClasses(t *testing.T) {
	t.Parallel()

	for _, class := range []TrafficClass{
		TrafficControlCritical, TrafficControlQuery, TrafficTransientInteractive,
		TrafficReplicationStream, TrafficSnapshotBulk, TrafficConsensus, TrafficPointToPointStream,
	} {
		snapshot := plannerMultiHopTCPSnapshot(1000)
		assertPlannerMultiHopTCPRoute(t, snapshot, class, TransportUnspecified, 2, TransportTCPMTLS, PathClassSameTransportForward, 200+TrafficClassFactor(class))
	}
}

func TestPlannerMultiHopTCPWithoutDirectUsesGlobalRoute(t *testing.T) {
	t.Parallel()

	t.Run("TCP multi-hop remains reachable", func(t *testing.T) {
		snapshot := plannerMultiHopTCPSnapshot(1000)
		snapshot.Links[0].Established = false
		assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 2, TransportTCPMTLS, PathClassSameTransportForward, 220)
	})
	for _, tc := range []struct {
		name   string
		mutate func(*TopologySnapshot)
	}{
		{"TCP direct disconnected", func(s *TopologySnapshot) { s.Links[0].Established = false }},
		{"no TCP direct link", func(s *TopologySnapshot) { s.Links = s.Links[1:] }},
		{"TCP outbound disabled", func(s *TopologySnapshot) { s.Nodes[1].TransportCaps[TransportTCPMTLS].OutboundEnabled = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := plannerMultiHopTCPSnapshot(1000)
			tc.mutate(&snapshot)
			snapshot.Links = append(snapshot.Links, LinkState{FromNodeID: 1, ToNodeID: 3, Transport: TransportWebSocket, PathClass: PathClassDirect, CostMs: 180, Established: true})
			assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 3, TransportWebSocket, PathClassDirect, 180)
		})
	}
}

func TestPlannerMultiHopTCPIngressKeepsExistingPolicy(t *testing.T) {
	t.Parallel()

	t.Run("TCP ingress ignores local-origin margin", func(t *testing.T) {
		snapshot := plannerMultiHopTCPSnapshot(250)
		assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportTCPMTLS, 2, TransportTCPMTLS, PathClassSameTransportForward, 220)
	})
	t.Run("WSS ingress replication stays WSS", func(t *testing.T) {
		snapshot := plannerMultiHopTCPSnapshot(1000)
		snapshot.Links = append(snapshot.Links, LinkState{FromNodeID: 1, ToNodeID: 3, Transport: TransportWebSocket, PathClass: PathClassDirect, CostMs: 180, Established: true})
		assertPlannerMultiHopTCPRoute(t, snapshot, TrafficReplicationStream, TransportWebSocket, 3, TransportWebSocket, PathClassDirect, 180)
	})
	for _, tc := range []struct {
		name   string
		mutate func(*ForwardingPolicy)
	}{
		{"local transit disabled", func(p *ForwardingPolicy) { p.TransitEnabled = false }},
		{"local traffic denied", func(p *ForwardingPolicy) {
			for _, rule := range p.TrafficRules {
				if rule.TrafficClass == TrafficPointToPointStream {
					rule.Disposition = DispositionDeny
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := plannerMultiHopTCPSnapshot(1000)
			tc.mutate(snapshot.Nodes[1].ForwardingPolicy)
			if decision, ok := NewPlanner(1).Compute(snapshot, 3, TrafficPointToPointStream, TransportTCPMTLS); ok {
				t.Fatalf("ingress bypassed local forwarding policy: %+v", decision)
			}
			assertPlannerMultiHopTCPRoute(t, snapshot, TrafficPointToPointStream, TransportUnspecified, 2, TransportTCPMTLS, PathClassSameTransportForward, 220)
		})
	}
}
