package mesh

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"
)

type tcpQualityTestConn struct {
	*fakeConn
	infoMu    sync.Mutex
	info      TCPInfo
	available bool
	reads     int
}

func (c *tcpQualityTestConn) TCPInfo() (TCPInfo, bool) {
	c.infoMu.Lock()
	defer c.infoMu.Unlock()
	c.reads++
	return c.info, c.available
}

func (c *tcpQualityTestConn) setInfo(info TCPInfo, available bool) {
	c.infoMu.Lock()
	c.info, c.available = info, available
	c.infoMu.Unlock()
}

func (c *tcpQualityTestConn) readCount() int {
	c.infoMu.Lock()
	defer c.infoMu.Unlock()
	return c.reads
}

func newTCPQualityTest(t *testing.T) (*Runtime, *Adjacency, *tcpQualityTestConn, time.Time) {
	t.Helper()
	r := newTestRuntime(t, 1, newFakeAdapter(TransportTCPMTLS))
	t.Cleanup(func() { _ = r.Close() })
	base, _ := newFakeConnPair(TransportTCPMTLS, "local", "remote")
	conn := &tcpQualityTestConn{fakeConn: base, available: true}
	adj := r.registerAdjacency(conn, TransportTCPMTLS, &NodeHello{NodeId: 2}, false)
	now := time.Now()
	adj.mu.Lock()
	adj.rttEWMA, adj.samples = 100, 8
	adj.lastProbeSent = now
	adj.mu.Unlock()
	return r, adj, conn, now
}

func assertTCPQualityNear(t *testing.T, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("quality = %.12f, want %.12f", got, want)
	}
}

func TestTCPQualityBaselineAndAsymmetricEWMA(t *testing.T) {
	r, adj, conn, now := newTCPQualityTest(t)
	conn.setInfo(TCPInfo{BytesSent: 1_000_000, BytesRetrans: 900_000}, true)
	r.sampleAdjacencyTCPQuality(adj, now)
	if !adj.tcpSampleInitialized || adj.tcpLossEWMA != 0 || r.qualityDirty.Load() {
		t.Fatal("historical counters affected the first quality sample")
	}
	conn.setInfo(TCPInfo{BytesSent: 1_100_000, BytesRetrans: 920_000}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	assertTCPQualityNear(t, adj.tcpLossEWMA, 0.2*0.35)
	if !r.qualityDirty.Load() {
		t.Fatal("valid TCP quality change was not queued for publication")
	}
	select {
	case <-r.qualitySignal:
	default:
		t.Fatal("first upward crossing of 5% did not request fast publication")
	}
	conn.setInfo(TCPInfo{BytesSent: 1_200_000, BytesRetrans: 920_000}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(4*time.Second))
	assertTCPQualityNear(t, adj.tcpLossEWMA, 0.2*0.35*0.85)
	select {
	case <-r.qualitySignal:
		t.Fatal("remaining above 5% requested another immediate publication")
	default:
	}
	conn.setInfo(TCPInfo{BytesSent: 1_300_000, BytesRetrans: 920_000}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(6*time.Second))
	if adj.tcpLossEWMA < tcpFastLossThreshold {
		t.Fatal("test sample unexpectedly fell below the loss threshold")
	}
	select {
	case <-r.qualitySignal:
		t.Fatal("sustained loss retriggered fast publication after cooldown")
	default:
	}
	// Sampling and scheduling never write an envelope to the connection.
	select {
	case <-conn.peer.inbox:
		t.Fatal("TCP quality sampling sent a network frame")
	default:
	}
}

func TestTCPQualitySustainedLossPenalty(t *testing.T) {
	for _, tc := range []struct {
		name    string
		retrans uint64
		want    int64
	}{{"healthy_0.9_percent", 900, 0}, {"loss_8_percent", 8000, 240}} {
		t.Run(tc.name, func(t *testing.T) {
			r, adj, conn, now := newTCPQualityTest(t)
			r.sampleAdjacencyTCPQuality(adj, now)
			for i := uint64(1); i <= 60; i++ {
				conn.setInfo(TCPInfo{BytesSent: i * 100_000, BytesRetrans: i * tc.retrans}, true)
				adj.activity.Add(tcpQualityActiveBytes)
				r.sampleAdjacencyTCPQuality(adj, now.Add(time.Duration(i)*2*time.Second))
			}
			if got := tcpLossPenaltyLocked(adj); got < tc.want-1 || got > tc.want {
				t.Fatalf("penalty = %dms, want approximately %dms", got, tc.want)
			}
		})
	}
}

func TestTCPQualityAccumulatesSmallSamples(t *testing.T) {
	r, adj, conn, now := newTCPQualityTest(t)
	r.sampleAdjacencyTCPQuality(adj, now)
	conn.setInfo(TCPInfo{BytesSent: 16 << 10, BytesRetrans: 8 << 10}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	if adj.tcpLossEWMA != 0 || adj.lastTCPBytesSent != 0 || !adj.lastTCPSampleAt.Equal(now) {
		t.Fatal("undersized sample changed loss or discarded the byte baseline")
	}
	conn.setInfo(TCPInfo{BytesSent: 32 << 10, BytesRetrans: 8 << 10}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(4*time.Second))
	assertTCPQualityNear(t, adj.tcpLossEWMA, 0.25*0.35)
	if adj.lastTCPBytesSent != 32<<10 {
		t.Fatal("accumulated valid window did not advance the baseline")
	}
}

func TestTCPQualityCounterResetAndRatioBound(t *testing.T) {
	for _, tc := range []struct {
		name string
		info TCPInfo
	}{{"sent_reset", TCPInfo{BytesSent: 1, BytesRetrans: 100}},
		{"retrans_reset", TCPInfo{BytesSent: 200_000, BytesRetrans: 1}}} {
		t.Run(tc.name, func(t *testing.T) {
			r, adj, conn, now := newTCPQualityTest(t)
			conn.setInfo(TCPInfo{BytesSent: 100_000, BytesRetrans: 100}, true)
			r.sampleAdjacencyTCPQuality(adj, now)
			adj.tcpLossEWMA = 0.1
			conn.setInfo(tc.info, true)
			adj.activity.Add(tcpQualityActiveBytes)
			r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
			assertTCPQualityNear(t, adj.tcpLossEWMA, 0.1)
			if adj.lastTCPBytesSent != tc.info.BytesSent || adj.lastTCPBytesRetrans != tc.info.BytesRetrans || r.qualityDirty.Load() {
				t.Fatal("counter reset did not replace only the baseline")
			}
			conn.setInfo(TCPInfo{BytesSent: tc.info.BytesSent + 100_000, BytesRetrans: tc.info.BytesRetrans + 200_000}, true)
			adj.activity.Add(tcpQualityActiveBytes)
			r.sampleAdjacencyTCPQuality(adj, now.Add(4*time.Second))
			assertTCPQualityNear(t, adj.tcpLossEWMA, 0.65*0.1+0.35)
			if got := tcpLossPenaltyLocked(adj); got > tcpLossPenaltyMaxMs {
				t.Fatalf("impossible retransmit ratio overflowed penalty: %d", got)
			}
		})
	}
}

func TestTCPQualityIdleDecayDespiteFrequentProbes(t *testing.T) {
	r, adj, _, now := newTCPQualityTest(t)
	r.sampleAdjacencyTCPQuality(adj, now)
	adj.tcpLossEWMA, adj.tcpQueueEWMA = 0.2, 1
	// 每两秒都有真实探测到期，仍必须以有效样本时间判断十秒衰减。
	adj.lastProbeSent = now.Add(-time.Hour)
	for i := 1; i <= 4; i++ {
		r.sampleAdjacencyTCPQuality(adj, now.Add(time.Duration(i)*2*time.Second))
		assertTCPQualityNear(t, adj.tcpLossEWMA, 0.2)
	}
	r.sampleAdjacencyTCPQuality(adj, now.Add(10*time.Second))
	assertTCPQualityNear(t, adj.tcpLossEWMA, 0.14)
	r.sampleAdjacencyTCPQuality(adj, now.Add(12*time.Second))
	assertTCPQualityNear(t, adj.tcpLossEWMA, 0.14)
	for i := 2; i <= 30; i++ {
		r.sampleAdjacencyTCPQuality(adj, now.Add(time.Duration(i)*10*time.Second))
	}
	if adj.tcpLossEWMA != 0 || adj.tcpQueueEWMA != 0 || tcpLossPenaltyLocked(adj) != 0 {
		t.Fatalf("idle connection retained quality penalty: loss=%f queue=%f", adj.tcpLossEWMA, adj.tcpQueueEWMA)
	}
}

func TestTCPQualityReadGatesAndConcurrentCallbacks(t *testing.T) {
	r, adj, conn, now := newTCPQualityTest(t)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.sampleAdjacencyTCPQuality(adj, now)
		}()
	}
	wg.Wait()
	if conn.readCount() != 1 {
		t.Fatal("concurrent callbacks repeated the baseline read")
	}
	// 保持真实探测在途，单独验证活跃及空闲读取条件。
	adj.inflightPings[1] = now
	adj.activity.Add(tcpQualityActiveBytes - 1)
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	if conn.readCount() != 1 {
		t.Fatal("less than 64 KiB triggered an active read")
	}
	adj.activity.Add(1)
	r.sampleAdjacencyTCPQuality(adj, now.Add(time.Second))
	if conn.readCount() != 1 {
		t.Fatal("active read ignored the two-second rate limit")
	}
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	r.sampleAdjacencyTCPQuality(adj, now.Add(4*time.Second))
	r.sampleAdjacencyTCPQuality(adj, now.Add(10*time.Second))
	if conn.readCount() != 2 {
		t.Fatal("idle polling read before ten seconds since the preceding read")
	}
	r.sampleAdjacencyTCPQuality(adj, now.Add(12*time.Second))
	if conn.readCount() != 3 {
		t.Fatal("ten-second idle window did not trigger a read")
	}
	clear(adj.inflightPings)
	adj.lastProbeSent = now.Add(4 * time.Second)
	interval := r.probeInterval(adj, now.Add(12*time.Second))
	// 上次读取后只过两秒，尚未到空闲窗口，但真实探测已经到期。
	r.sampleAdjacencyTCPQuality(adj, now.Add(4*time.Second+interval))
	if conn.readCount() != 4 {
		t.Fatal("real probe deadline did not trigger a read")
	}
	// 接在 sendPing 实际发包之后也能识别新探测，且不会在响应回调重读。
	adj.lastProbeSent = now.Add(6*time.Second + interval)
	r.sampleAdjacencyTCPQuality(adj, adj.lastProbeSent)
	r.sampleAdjacencyTCPQuality(adj, adj.lastProbeSent.Add(time.Millisecond))
	if conn.readCount() != 5 {
		t.Fatal("newly sent probe was missed or its response repeated the read")
	}
}

func TestTCPQualityUnsupportedAndUnavailableProviders(t *testing.T) {
	r, adj, conn, now := newTCPQualityTest(t)
	conn.setInfo(TCPInfo{}, false)
	r.sampleAdjacencyTCPQuality(adj, now)
	r.sampleAdjacencyTCPQuality(adj, now.Add(time.Millisecond))
	if conn.readCount() != 1 || adj.tcpSampleInitialized {
		t.Fatal("unavailable provider initialized quality or bypassed rate limiting")
	}
	conn.setInfo(TCPInfo{BytesSent: 100_000, BytesRetrans: 90_000}, true)
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	if conn.readCount() != 2 || !adj.tcpSampleInitialized || tcpLossPenaltyLocked(adj) != 0 {
		t.Fatal("provider recovery did not establish a clean baseline")
	}
	plain, _ := newFakeConnPair(TransportWebSocket, "plain", "remote")
	unsupported := &Adjacency{Conn: plain, established: true}
	r.sampleAdjacencyTCPQuality(unsupported, now)
	r.sampleAdjacencyTCPQuality(nil, now)
	(*Runtime)(nil).sampleAdjacencyTCPQuality(adj, now)
	if unsupported.tcpSampleInitialized || r.qualityDirty.Load() {
		t.Fatal("unsupported provider changed quality")
	}
}

func TestTCPQualityQueueSignalAndPenaltyBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		info TCPInfo
		want float64
	}{
		{"small_queue", TCPInfo{NotSentBytes: 512 << 10, DeliveryRateBps: 1}, 0},
		{"unknown_rate", TCPInfo{NotSentBytes: 1 << 20}, 0},
		{"fast_delivery", TCPInfo{NotSentBytes: 1 << 20, DeliveryRateBps: 10 << 20}, 0},
		{"half_penalty", TCPInfo{NotSentBytes: 1 << 20, DeliveryRateBps: 2 << 20}, 0.5},
		{"bounded_max_uint32", TCPInfo{NotSentBytes: ^uint32(0), DeliveryRateBps: 1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) { assertTCPQualityNear(t, tcpQueueSignal(tc.info), tc.want) })
	}
	for _, tc := range []struct {
		loss, queue float64
		want        int64
	}{{0.02, 0, 0}, {0.078, 0, 232}, {0.15, 0, 520}, {1, 1, 1000}, {10, 10, 1000}, {-1, -1, 0}, {0, 0.5, 100}} {
		// 惩罚转整数毫秒时截断，浮点数表示可能使整数边界少 1ms。
		if got := tcpLossPenaltyLocked(&Adjacency{tcpLossEWMA: tc.loss, tcpQueueEWMA: tc.queue}); got < max(0, tc.want-1) || got > tc.want {
			t.Fatalf("loss=%f queue=%f: penalty=%d, want %d", tc.loss, tc.queue, got, tc.want)
		}
	}
	r, adj, conn, now := newTCPQualityTest(t)
	r.sampleAdjacencyTCPQuality(adj, now)
	conn.setInfo(TCPInfo{NotSentBytes: 1 << 20, DeliveryRateBps: 1}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	assertTCPQualityNear(t, adj.tcpQueueEWMA, 0.35)
	if got := tcpLossPenaltyLocked(adj); got != 70 || adj.tcpLossEWMA != 0 || !r.qualityDirty.Load() {
		t.Fatalf("queue-only sample not reflected in bounded penalty: %d", got)
	}
}

func TestFastQualityPublishUsesPublishedAggregate(t *testing.T) {
	for _, tc := range []struct {
		name             string
		previous, jitter uint32
		next             float64
		want             bool
	}{
		{"below_absolute", 100, 0, 249, false},
		{"absolute_and_relative", 100, 0, 250, true},
		{"below_relative", 400, 0, 550, false},
		{"exact_relative", 300, 0, 450, true},
		{"recovery", 1000, 0, 500, true},
		{"small_recovery", 1000, 0, 501, false},
		{"zero_baseline", 0, 0, 150, true},
		{"zero_below_absolute", 0, 0, 149, false},
		{"include_published_jitter", 200, 200, 550, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, adj, _, now := newTCPQualityTest(t)
			adj.lastBusinessActivity.Store(now.UnixNano())
			r.lastUpdate[1] = &TopologyUpdate{OriginNodeId: 1, Links: []*LinkAdvertisement{{
				FromNodeId: 1, ToNodeId: 2, Transport: TransportTCPMTLS, Established: true,
				CostMs: tc.previous, JitterMs: tc.jitter,
			}}}
			adj.rttEWMA = tc.next
			r.maybeFastQualityPublish(adj, now, false)
			if got := !r.lastFastQualityPublish.IsZero(); got != tc.want {
				t.Fatalf("requested fast publication=%v, want %v", got, tc.want)
			}
			if got := len(r.qualitySignal) == 1; got != tc.want {
				t.Fatalf("publication signal=%v, want %v", got, tc.want)
			}
		})
	}
}

func TestFastQualityPublishParallelPathsAndGradualDrift(t *testing.T) {
	r, adj, _, now := newTCPQualityTest(t)
	adj.lastBusinessActivity.Store(now.UnixNano())
	r.lastUpdate[1] = &TopologyUpdate{OriginNodeId: 1, Links: []*LinkAdvertisement{{
		FromNodeId: 1, ToNodeId: 2, Transport: TransportTCPMTLS, Established: true, CostMs: 100,
	}}}
	other, _ := newFakeConnPair(TransportTCPMTLS, "alternate", "remote")
	alternate := r.registerAdjacency(other, TransportTCPMTLS, &NodeHello{NodeId: 2}, false)
	alternate.rttEWMA = 1000
	r.maybeFastQualityPublish(alternate, now, false)
	if !r.lastFastQualityPublish.IsZero() {
		t.Fatal("worse parallel connection requested an unchanged aggregate")
	}
	for i, cost := range []float64{150, 200, 250} {
		adj.rttEWMA = cost
		r.maybeFastQualityPublish(adj, now.Add(time.Duration(i)*2*time.Second), false)
		if got := !r.lastFastQualityPublish.IsZero(); got != (cost == 250) {
			t.Fatalf("drift to %f did not use last advertisement as baseline", cost)
		}
	}
}

func TestFastQualityPublishIdleRTTChangesRemainBatched(t *testing.T) {
	r, adj, _, now := newTCPQualityTest(t)
	r.lastUpdate[1] = &TopologyUpdate{Links: []*LinkAdvertisement{{
		FromNodeId: 1, ToNodeId: 2, Transport: TransportTCPMTLS, Established: true, CostMs: 100,
	}}}
	adj.rttEWMA = 1000
	for _, lastActivity := range []int64{0, now.Add(-31 * time.Second).UnixNano()} {
		adj.lastBusinessActivity.Store(lastActivity)
		r.maybeFastQualityPublish(adj, now, false)
		if len(r.qualitySignal) != 0 {
			t.Fatal("idle RTT spike bypassed quality window")
		}
	}
	adj.lastBusinessActivity.Store(now.UnixNano())
	r.maybeFastQualityPublish(adj, now, false)
	if len(r.qualitySignal) != 1 {
		t.Fatal("active RTT degradation did not bypass quality window")
	}
}

func TestFastQualityPublishCrossingCooldownAndMissingLinks(t *testing.T) {
	r, adj, _, now := newTCPQualityTest(t)
	// 缺少本地公告、错误节点、错误传输和墓碑均不能作为质量比较基线。
	for _, link := range []*LinkAdvertisement{
		nil,
		{FromNodeId: 1, ToNodeId: 3, Transport: TransportTCPMTLS, Established: true, CostMs: 1000},
		{FromNodeId: 1, ToNodeId: 2, Transport: TransportWebSocket, Established: true, CostMs: 1000},
		{FromNodeId: 1, ToNodeId: 2, Transport: TransportTCPMTLS, Established: false, CostMs: 1000},
	} {
		r.lastUpdate[1] = &TopologyUpdate{Links: []*LinkAdvertisement{link}}
		r.maybeFastQualityPublish(adj, now, false)
		if !r.lastFastQualityPublish.IsZero() {
			t.Fatal("unrelated advertisement requested fast publication")
		}
	}
	delete(r.lastUpdate, 1)
	r.maybeFastQualityPublish(adj, now, false)
	r.maybeFastQualityPublish(adj, now, true)
	if !r.lastFastQualityPublish.Equal(now) || len(r.qualitySignal) != 1 {
		t.Fatal("first loss crossing did not signal without a cost baseline")
	}
	<-r.qualitySignal
	other, _ := newFakeConnPair(TransportTCPMTLS, "other", "remote")
	otherAdj := r.registerAdjacency(other, TransportTCPMTLS, &NodeHello{NodeId: 3}, false)
	for _, instant := range []time.Time{now.Add(-time.Second), now.Add(5*time.Second - time.Nanosecond)} {
		r.maybeFastQualityPublish(otherAdj, instant, true)
		if len(r.qualitySignal) != 0 || !r.lastFastQualityPublish.Equal(now) {
			t.Fatal("runtime-wide cooldown or clock rollback guard was bypassed")
		}
	}
	r.maybeFastQualityPublish(otherAdj, now.Add(5*time.Second), true)
	if len(r.qualitySignal) != 1 || !r.lastFastQualityPublish.Equal(now.Add(5*time.Second)) {
		t.Fatal("cooldown did not expire exactly at five seconds")
	}
	<-r.qualitySignal
	adj.established = false
	r.maybeFastQualityPublish(adj, now.Add(10*time.Second), true)
	adj.established = true
	delete(r.adjByConn, adj.Conn)
	r.maybeFastQualityPublish(adj, now.Add(10*time.Second), true)
	if len(r.qualitySignal) != 0 {
		t.Fatal("lost adjacency requested a fast publication")
	}
	r.maybeFastQualityPublish(nil, now, true)
	(*Runtime)(nil).maybeFastQualityPublish(adj, now, true)
}

func TestFastQualityPublishReachesExistingPublisher(t *testing.T) {
	r, adj, conn, now := newTCPQualityTest(t)
	r.publishLocalTopology(context.Background())
	// 测试实际惩罚接入与异步质量发布，不启动额外探测循环。
	r.sampleAdjacencyTCPQuality(adj, now)
	conn.setInfo(TCPInfo{BytesSent: 100_000, BytesRetrans: 20_000}, true)
	adj.activity.Add(tcpQualityActiveBytes)
	r.sampleAdjacencyTCPQuality(adj, now.Add(2*time.Second))
	select {
	case <-r.qualitySignal:
	default:
		t.Fatal("severe TCP loss did not wake the existing quality publisher")
	}
	r.publishQualityIfChanged(context.Background())
	r.mu.Lock()
	update := r.lastUpdate[1]
	r.mu.Unlock()
	if len(update.Links) != 1 || update.Links[0].CostMs < 299 || update.Links[0].CostMs > 300 {
		t.Fatalf("publisher did not include TCP penalty exactly once: %+v", update.Links)
	}
}
