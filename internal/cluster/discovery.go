package cluster

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/tursom/turntf/internal/clock"
	internalproto "github.com/tursom/turntf/internal/proto"
	"github.com/tursom/turntf/internal/store"
)

// 对等节点来源常量和发现状态常量。
const (
	// peerSourceStatic 表示配置文件中静态配置的对等节点。
	peerSourceStatic = "static"
	// peerSourceDiscovered 表示通过成员资格协议动态发现的节点。
	peerSourceDiscovered = "discovered"
	// peerSourceInbound 表示通过入站连接首次遇到的节点。
	peerSourceInbound = "inbound"

	// discoveryStateCandidate 表示节点已被发现但尚未尝试连接。
	discoveryStateCandidate = "candidate"
	// discoveryStateDialing 表示正在向该节点发起连接。
	discoveryStateDialing = "dialing"
	// discoveryStateConnected 表示已成功连接到该节点。
	discoveryStateConnected = "connected"
	// discoveryStateFailed 表示最近的连接尝试失败。
	discoveryStateFailed = "failed"
	// discoveryStateExpired 表示节点的候选信息已过期。
	discoveryStateExpired = "expired"
)

// loadDiscoveredPeers 从存储中加载持久化的已发现节点列表。
func (m *Manager) loadDiscoveredPeers(ctx context.Context) error {
	if m == nil || m.store == nil {
		return nil
	}
	peers, err := m.store.ListDiscoveredPeers(ctx)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, peer := range peers {
		normalized, err := normalizePeerURL(peer.URL)
		if err != nil {
			continue
		}
		// 将本节点的URL加入自我认知列表
		if peer.NodeID == m.cfg.NodeID {
			m.selfKnownURLs[normalized] = peer.Generation
			continue
		}
		state := peer.State
		// 历史连接只用于候选调度，不证明本轮运行中的 URL 绑定。
		if state == discoveryStateConnected {
			state = discoveryStateCandidate
		}
		m.discoveredPeers[normalized] = &discoveredPeerState{
			nodeID:                     peer.NodeID,
			url:                        normalized,
			zeroMQCurveServerPublicKey: strings.TrimSpace(peer.ZeroMQCurveServerPublicKey),
			sourcePeerNodeID:           peer.SourcePeerNodeID,
			state:                      state,
			firstSeenAt:                timestampWallTime(peer.FirstSeenAt.WallTimeMs),
			lastSeenAt:                 timestampWallTime(peer.LastSeenAt.WallTimeMs),
			lastError:                  peer.LastError,
			generation:                 peer.Generation,
		}
		if peer.LastConnectedAt != nil {
			m.discoveredPeers[normalized].lastConnectedAt = timestampWallTime(peer.LastConnectedAt.WallTimeMs)
		}
	}
	return nil
}

// discoveryLoop 是节点发现的主循环。
// 定期淘汰过期候选节点、协调拨号器并广播成员资格更新。
func (m *Manager) discoveryLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(membershipUpdateInterval)
	defer ticker.Stop()
	timer := time.NewTimer(membershipDebounceInterval)
	timer.Stop()
	defer timer.Stop()
	var wakeC <-chan time.Time

	m.reconcileDiscoveredDialers()
	m.broadcastMembershipUpdate()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.membershipWake:
			// 从第一次变化开始计时，连续变化不会无限延后发现。
			if wakeC == nil {
				timer.Reset(membershipDebounceInterval)
				wakeC = timer.C
			}
		case <-wakeC:
			wakeC = nil
			m.expireDiscoveredCandidates()
			m.reconcileDiscoveredDialers()
			m.broadcastMembershipUpdate()
		case <-ticker.C:
			m.expireDiscoveredCandidates()
			m.reconcileDiscoveredDialers()
			m.broadcastMembershipUpdate()
		}
	}
}

func (m *Manager) wakeMembershipLoop() {
	if m == nil || m.cfg.DiscoveryDisabled {
		return
	}
	select {
	case m.membershipWake <- struct{}{}:
	default:
	}
}

// handleMembershipUpdate 处理来自对等节点的成员资格更新消息。
func (m *Manager) handleMembershipUpdate(sess *session, envelope *internalproto.Envelope) error {
	if m == nil || m.cfg.DiscoveryDisabled {
		return nil
	}
	if err := validatePeerEnvelope(sess, envelope); err != nil {
		return err
	}
	update := envelope.GetMembershipUpdate()
	if update == nil {
		return errors.New("membership update body cannot be empty")
	}
	if update.OriginNodeId != sess.peerID {
		return fmt.Errorf("membership update origin mismatch: got %d want %d", update.OriginNodeId, sess.peerID)
	}
	return m.handleMembershipUpdateBody(sess.peerID, update)
}

// handleMembershipUpdateBody 处理成员资格更新中的每个节点广告。
func (m *Manager) handleMembershipUpdateBody(sourcePeerNodeID int64, update *internalproto.MembershipUpdate) error {
	if m == nil || m.cfg.DiscoveryDisabled {
		return nil
	}
	if update == nil {
		return errors.New("membership update body cannot be empty")
	}
	accepted := 0
	// 逐项验证并立即更新运行态；同一轮同 URL 只持久化最终合并快照。
	// 这里只保存本轮待写入数据，SQL 成功与否不影响下一轮的持久化判断。
	pending := make([]discoveredPeerState, 0, len(update.Peers))
	byURL := make(map[string]int, len(update.Peers))
	for _, item := range update.Peers {
		if item == nil {
			continue
		}
		peer, err := m.observePeerAdvertisementSnapshot(sourcePeerNodeID, item)
		if err != nil {
			m.recordDiscoveryReject()
			m.logDebug("membership_advertisement_ignored").
				Int64("source_peer_node_id", sourcePeerNodeID).
				Int64("advertised_node_id", item.NodeId).
				Str("advertised_url", item.Url).
				Str("reason", err.Error()).
				Msg("ignored membership advertisement")
			continue
		}
		if peer.nodeID > 0 {
			if index, ok := byURL[peer.url]; ok {
				pending[index] = peer
			} else {
				byURL[peer.url] = len(pending)
				pending = append(pending, peer)
			}
		}
		accepted++
	}
	m.persistDiscoveredPeers(pending)

	m.mu.Lock()
	m.membershipUpdatesRecv++
	m.mu.Unlock()
	m.logDebug("membership_update_received").
		Int64("source_peer_node_id", sourcePeerNodeID).
		Uint64("generation", update.Generation).
		Int("advertisement_count", len(update.Peers)).
		Int("accepted_count", accepted).
		Msg("membership update received")
	return nil
}

// observePeerAdvertisement 处理单个节点广告。
// 验证URL、Curve密钥，并记录候选节点。
func (m *Manager) observePeerAdvertisement(sourcePeerNodeID int64, item *internalproto.PeerAdvertisement) error {
	peer, err := m.observePeerAdvertisementSnapshot(sourcePeerNodeID, item)
	if err != nil {
		return err
	}
	m.persistDiscoveredPeer(peer, false)
	return nil
}

// observePeerAdvertisementSnapshot 返回本次观测的运行态快照，由调用方决定单条或批量写入。
// 本节点广告只更新 selfKnownURLs，不生成持久化记录。
func (m *Manager) observePeerAdvertisementSnapshot(sourcePeerNodeID int64, item *internalproto.PeerAdvertisement) (discoveredPeerState, error) {
	if item == nil {
		return discoveredPeerState{}, errors.New("advertisement cannot be empty")
	}
	if item.NodeId <= 0 {
		return discoveredPeerState{}, errors.New("advertisement node id cannot be empty")
	}
	normalized, err := normalizePeerURL(item.Url)
	if err != nil {
		return discoveredPeerState{}, err
	}

	if transportForPeerURL(normalized) == transportTCPMTLS {
		_, id, err := parseTCPMTLSEndpoint(normalized)
		if err != nil || id != item.NodeId {
			return discoveredPeerState{}, errors.New("tcp mTLS advertisement node ID mismatch")
		}
	}
	if item.NodeId == m.cfg.NodeID {
		m.mu.Lock()
		m.selfKnownURLs[normalized] = item.Generation
		m.mu.Unlock()
		return discoveredPeerState{}, nil
	}
	curveServerPublicKey := strings.TrimSpace(item.ZeromqCurveServerPublicKey)
	if curveServerPublicKey != "" {
		if err := validateZeroMQCurveKey("zeromq curve server public key", curveServerPublicKey); err != nil {
			return discoveredPeerState{}, err
		}
	}
	return m.discoveredCandidateSnapshot(item.NodeId, normalized, curveServerPublicKey, sourcePeerNodeID, item.Generation)
}

// recordDiscoveredCandidate 记录或更新一个发现候选节点。
// 验证节点ID一致性：一个URL不能属于两个不同的节点。
func (m *Manager) recordDiscoveredCandidate(nodeID int64, normalizedURL, zeroMQCurveServerPublicKey string, sourcePeerNodeID int64, generation uint64) error {
	peer, err := m.discoveredCandidateSnapshot(nodeID, normalizedURL, zeroMQCurveServerPublicKey, sourcePeerNodeID, generation)
	if err != nil {
		return err
	}
	m.persistDiscoveredPeer(peer, false)
	return nil
}

func (m *Manager) discoveredCandidateSnapshot(nodeID int64, normalizedURL, zeroMQCurveServerPublicKey string, sourcePeerNodeID int64, generation uint64) (discoveredPeerState, error) {
	if nodeID <= 0 || nodeID == m.cfg.NodeID {
		return discoveredPeerState{}, nil
	}
	if normalizedURL == "" {
		return discoveredPeerState{}, errors.New("discovered peer url cannot be empty")
	}

	now := time.Now().UTC()
	var snapshot discoveredPeerState
	m.mu.Lock()
	peer := m.discoveredPeers[normalizedURL]
	changed := peer == nil
	if peer == nil {
		peer = &discoveredPeerState{
			nodeID:                     nodeID,
			url:                        normalizedURL,
			zeroMQCurveServerPublicKey: strings.TrimSpace(zeroMQCurveServerPublicKey),
			state:                      discoveryStateCandidate,
			firstSeenAt:                now,
		}
		m.discoveredPeers[normalizedURL] = peer
	} else if peer.nodeID > 0 && peer.nodeID != nodeID {
		m.mu.Unlock()
		return discoveredPeerState{}, fmt.Errorf("discovered peer url %q already belongs to node %d", normalizedURL, peer.nodeID)
	}
	peer.nodeID = nodeID
	peer.sourcePeerNodeID = sourcePeerNodeID
	if strings.TrimSpace(zeroMQCurveServerPublicKey) != "" {
		peer.zeroMQCurveServerPublicKey = strings.TrimSpace(zeroMQCurveServerPublicKey)
	}
	// 重置已过期或失败的状态回到candidate
	if peer.state == "" || peer.state == discoveryStateExpired || peer.state == discoveryStateFailed {
		peer.state = discoveryStateCandidate
		changed = true
	}
	peer.lastSeenAt = now
	if generation > peer.generation {
		peer.generation = generation
	}
	snapshot = *peer
	m.mu.Unlock()
	if changed {
		m.wakeMembershipLoop()
	}

	return snapshot, nil
}

// recordConfiguredPeerDialing 标记动态配置的节点正在拨号。
func (m *Manager) recordConfiguredPeerDialing(peer *configuredPeer) {
	if m == nil || m.cfg.DiscoveryDisabled || peer == nil || !peer.dynamic {
		return
	}
	m.recordDiscoveredState(peer.nodeID, peer.URL, discoveryStateDialing, "", false)
}

// recordConfiguredPeerDialFailure 记录动态配置节点的拨号失败。
func (m *Manager) recordConfiguredPeerDialFailure(peer *configuredPeer, err error) {
	if m == nil || m.cfg.DiscoveryDisabled || peer == nil || !peer.dynamic {
		return
	}
	message := ""
	if err != nil {
		message = err.Error()
	}
	m.recordDiscoveredState(peer.nodeID, peer.URL, discoveryStateFailed, message, false)
}

// recordConfiguredPeerSessionClosed 记录动态配置节点会话关闭。
func (m *Manager) recordConfiguredPeerSessionClosed(peer *configuredPeer, sess *session) {
	if m == nil || m.cfg.DiscoveryDisabled || peer == nil || !peer.dynamic || m.ctx == nil {
		return
	}
	select {
	case <-m.ctx.Done():
		return
	default:
	}
	nodeID := peer.nodeID
	if nodeID <= 0 && sess != nil {
		nodeID = sess.peerID
	}
	if nodeID <= 0 {
		return
	}
	m.recordDiscoveredState(nodeID, peer.URL, discoveryStateFailed, "session closed", false)
}

// recordSessionDiscoveryConnected 记录会话已成功连接（用于发现状态跟踪）。
func (m *Manager) recordSessionDiscoveryConnected(sess *session) {
	if m == nil || m.cfg.DiscoveryDisabled || sess == nil || sess.configuredPeer == nil {
		return
	}
	source := peerSourceStatic
	if sess.configuredPeer.dynamic {
		source = peerSourceDiscovered
	}
	m.recordDiscoveredState(sess.peerID, sess.configuredPeer.URL, discoveryStateConnected, "", true)
	m.logSessionDebug("peer_discovery_recorded", sess).
		Str("source", source).
		Msg("recorded peer discovery state")
}

// recordDiscoveredState 更新已发现节点的状态和错误信息。
func (m *Manager) recordDiscoveredState(nodeID int64, rawURL, state, lastError string, connected bool) {
	normalized, err := normalizePeerURL(rawURL)
	if err != nil || nodeID <= 0 || nodeID == m.cfg.NodeID {
		return
	}
	now := time.Now().UTC()
	var snapshot discoveredPeerState
	m.mu.Lock()
	peer := m.discoveredPeers[normalized]
	if peer == nil {
		peer = &discoveredPeerState{
			nodeID:      nodeID,
			url:         normalized,
			firstSeenAt: now,
		}
		m.discoveredPeers[normalized] = peer
	}
	peer.nodeID = nodeID
	peer.url = normalized
	if state != "" {
		peer.state = state
	}
	peer.lastSeenAt = now
	peer.lastError = strings.TrimSpace(lastError)
	if connected {
		peer.lastConnectedAt = now
	}
	snapshot = *peer
	m.mu.Unlock()

	m.persistDiscoveredPeer(snapshot, connected)
}

// expireDiscoveredCandidates 淘汰超过TTL的候选节点。
func (m *Manager) expireDiscoveredCandidates() {
	now := time.Now().UTC()
	expired := make([]discoveredPeerState, 0)
	toStop := make([]*configuredPeer, 0)
	m.mu.Lock()
	for url, peer := range m.discoveredPeers {
		if peer == nil || peer.state == discoveryStateConnected || peer.state == discoveryStateExpired {
			continue
		}
		if !peer.lastSeenAt.IsZero() && now.Sub(peer.lastSeenAt) > discoveryCandidateTTL {
			peer.state = discoveryStateExpired
			peer.lastError = "candidate expired"
			peer.dialing = false
			if configured := m.dynamicPeers[url]; configured != nil {
				toStop = append(toStop, configured)
				delete(m.dynamicPeers, url)
			}
			expired = append(expired, *peer)
		}
	}
	m.mu.Unlock()
	for _, peer := range toStop {
		_ = m.stopMeshDialSeed(peer)
	}
	for _, peer := range expired {
		m.persistDiscoveredPeer(peer, false)
	}
}

// reconcileDiscoveredDialers 协调发现节点的拨号状态。
//
// 优先补齐节点/传输组合，并平衡传输和节点覆盖；TCP 主用、WebSocket
// 备用在同等覆盖度下优先。额外地址最后分配，已有动态 URL 仅用于稳定排序。
// 动态 URL 最多 maxDynamicDiscoveredPeers（8）个，静态 URL 不占名额。
func (m *Manager) reconcileDiscoveredDialers() {
	type candidate struct {
		peer           discoveredPeerState
		alreadyDynamic bool
	}
	candidates := make([]candidate, 0)
	desired := make(map[string]struct{})
	toStart := make([]*configuredPeer, 0)
	toStop := make([]*configuredPeer, 0)
	toPersist := make([]discoveredPeerState, 0)
	m.mu.Lock()
	dynamicCount := 0
	type coverageKey struct {
		nodeID    int64
		transport string
	}
	pairs := make(map[coverageKey]int)
	nodes := make(map[int64]int)
	transports := make(map[string]int)
	cover := func(nodeID int64, url string) {
		kind := transportForPeerURL(url)
		pairs[coverageKey{nodeID, kind}]++
		nodes[nodeID]++
		transports[kind]++
	}
	priority := func(url string) int {
		switch transportForPeerURL(url) {
		case transportTCPMTLS:
			return 0
		case transportWebSocket:
			return 1
		default:
			return 2
		}
	}
	staticURLs := make(map[string]struct{}, len(m.configuredPeers))
	for _, peer := range m.configuredPeers {
		if normalized, err := normalizePeerURL(peer.URL); err == nil {
			staticURLs[normalized] = struct{}{}
			nodeID := peer.nodeID
			if discovered := m.discoveredPeers[normalized]; nodeID <= 0 && discovered != nil {
				nodeID = discovered.nodeID
			}
			if nodeID > 0 && m.canDialPeerURL(normalized) {
				cover(nodeID, normalized)
			}
		}
	}
	for url, peer := range m.discoveredPeers {
		if peer == nil || peer.nodeID <= 0 || peer.nodeID == m.cfg.NodeID {
			continue
		}
		if _, ok := staticURLs[url]; ok {
			continue
		}
		if peer.state == discoveryStateExpired {
			continue
		}
		if !m.canDialDiscoveredPeer(peer) {
			if isZeroMQPeerURL(peer.url) && m.cfg.zeroMQCurveEnabled() && strings.TrimSpace(peer.zeroMQCurveServerPublicKey) == "" {
				peer.lastError = "zeromq curve server public key is required for dynamic dialing"
			}
			continue
		}
		if active := m.peers[peer.nodeID]; m.meshRuntime == nil && active != nil && active.active != nil {
			if _, ok := m.dynamicPeers[url]; ok {
				desired[url] = struct{}{}
				dynamicCount++
				cover(peer.nodeID, url)
				peer.dialing = false
			}
			continue
		}
		_, alreadyDynamic := m.dynamicPeers[url]
		candidates = append(candidates, candidate{peer: *peer, alreadyDynamic: alreadyDynamic})
	}
	// 每选一个 URL 后重新评估覆盖，不能用一次排序让同节点多地址占满预算。
	less := func(i, j int) bool {
		left := candidates[i].peer
		right := candidates[j].peer
		lk, rk := transportForPeerURL(left.url), transportForPeerURL(right.url)
		lp, rp := pairs[coverageKey{left.nodeID, lk}], pairs[coverageKey{right.nodeID, rk}]
		if lp != rp {
			return lp < rp
		}
		if transports[lk] != transports[rk] {
			return transports[lk] < transports[rk]
		}
		if nodes[left.nodeID] != nodes[right.nodeID] {
			return nodes[left.nodeID] < nodes[right.nodeID]
		}
		if priority(left.url) != priority(right.url) {
			return priority(left.url) < priority(right.url)
		}
		if candidates[i].alreadyDynamic != candidates[j].alreadyDynamic {
			return candidates[i].alreadyDynamic
		}
		if left.lastConnectedAt.IsZero() != right.lastConnectedAt.IsZero() {
			return !left.lastConnectedAt.IsZero()
		}
		if !left.lastConnectedAt.Equal(right.lastConnectedAt) {
			return left.lastConnectedAt.After(right.lastConnectedAt)
		}
		if !left.lastSeenAt.Equal(right.lastSeenAt) {
			return left.lastSeenAt.After(right.lastSeenAt)
		}
		return left.url < right.url
	}
	for len(candidates) > 0 && dynamicCount < maxDynamicDiscoveredPeers {
		sort.Slice(candidates, less)
		item := candidates[0]
		candidates = candidates[1:]
		peer := m.discoveredPeers[item.peer.url]
		if peer == nil {
			continue
		}
		desired[peer.url] = struct{}{}
		dynamicCount++
		cover(peer.nodeID, peer.url)
		if _, ok := m.dynamicPeers[peer.url]; ok {
			continue
		}
		configured := &configuredPeer{
			URL:                        peer.url,
			zeroMQCurveServerPublicKey: peer.zeroMQCurveServerPublicKey,
			libP2PPeerID:               libP2PPeerIDFromAddr(peer.url),
			nodeID:                     peer.nodeID,
			dynamic:                    true,
			source:                     peerSourceDiscovered,
		}
		peer.dialing = true
		peer.state = discoveryStateDialing
		m.dynamicPeers[peer.url] = configured
		toStart = append(toStart, configured)
	}
	for url, peer := range m.dynamicPeers {
		if _, ok := desired[url]; ok {
			continue
		}
		toStop = append(toStop, peer)
		delete(m.dynamicPeers, url)
		if discovered := m.discoveredPeers[url]; discovered != nil {
			discovered.dialing = false
			if discovered.state == discoveryStateDialing {
				discovered.state = discoveryStateCandidate
				discovered.lastError = ""
				toPersist = append(toPersist, *discovered)
			}
		}
	}
	m.mu.Unlock()

	for _, peer := range toStop {
		_ = m.stopMeshDialSeed(peer)
	}
	for _, peer := range toPersist {
		m.persistDiscoveredPeer(peer, false)
	}
	for _, peer := range toStart {
		m.recordConfiguredPeerDialing(peer)
		if err := m.startMeshDialSeed(peer); err != nil {
			m.mu.Lock()
			if current := m.dynamicPeers[peer.URL]; current == peer {
				delete(m.dynamicPeers, peer.URL)
			}
			if discovered := m.discoveredPeers[peer.URL]; discovered != nil {
				discovered.dialing = false
			}
			m.mu.Unlock()
			m.recordConfiguredPeerDialFailure(peer, err)
			m.logWarn("mesh_discovered_peer_seed_failed", err).
				Str("peer_url", peer.URL).
				Int64("peer_node_id", peer.nodeID).
				Msg("failed to add discovered peer mesh dial seed")
		}
	}
}

// broadcastMembershipUpdate 向所有支持成员资格的会话广播成员资格更新。
func (m *Manager) broadcastMembershipUpdate() {
	if m == nil || m.cfg.DiscoveryDisabled {
		return
	}
	sessions := m.membershipSessions()
	if len(sessions) == 0 {
		return
	}
	envelope := m.buildMembershipEnvelope()
	for _, sess := range sessions {
		m.sendMembershipEnvelope(sess, envelope)
	}
}

// sendMembershipUpdate 向指定会话发送成员资格更新。
func (m *Manager) sendMembershipUpdate(sess *session) {
	if m == nil || m.cfg.DiscoveryDisabled || sess == nil || !sess.supportsMembership || sess.isClosed() {
		return
	}
	m.sendMembershipEnvelope(sess, m.buildMembershipEnvelope())
}

func (m *Manager) sendMembershipEnvelope(sess *session, envelope *internalproto.Envelope) {
	if m == nil || m.cfg.DiscoveryDisabled || sess == nil || !sess.supportsMembership || sess.isClosed() {
		return
	}
	if envelope == nil {
		return
	}
	if sess.conn == nil {
		if m.MeshRuntime() == nil {
			return
		}
		if err := m.routeMeshMembershipUpdate(context.Background(), sess.peerID, envelope.GetMembershipUpdate()); err != nil {
			m.logSessionWarn("mesh_membership_update_forward_failed", sess, err).
				Msg("failed to forward membership update over mesh")
			return
		}
	} else {
		sess.enqueue(envelope)
	}
	m.mu.Lock()
	m.membershipUpdatesSent++
	m.mu.Unlock()
}

// membershipSessions 返回所有支持成员资格协议的活跃会话。
func (m *Manager) membershipSessions() []*session {
	m.mu.Lock()
	defer m.mu.Unlock()
	sessions := make([]*session, 0)
	for _, peer := range m.peers {
		if peer == nil {
			continue
		}
		if sess := peer.active; sess != nil && sess.supportsMembership && !sess.isClosed() {
			sessions = append(sessions, sess)
			continue
		}
		for _, sess := range peer.sessions {
			if sess != nil && sess.supportsMembership && !sess.isClosed() {
				sessions = append(sessions, sess)
				break
			}
		}
	}
	return sessions
}

// buildMembershipEnvelope 构建成员资格更新信封。
// 仅包含已绑定的配置节点和本轮验证为 connected 的发现节点。
func (m *Manager) buildMembershipEnvelope() *internalproto.Envelope {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.membershipGeneration++
	generation := m.membershipGeneration
	items := make([]*internalproto.PeerAdvertisement, 0, len(m.configuredPeers)+len(m.discoveredPeers))
	seen := make(map[string]struct{})
	add := func(nodeID int64, rawURL, zeroMQCurveServerPublicKey string, itemGeneration uint64) {
		if nodeID <= 0 || strings.TrimSpace(rawURL) == "" {
			return
		}
		normalized, err := normalizePeerURL(rawURL)
		if err != nil {
			return
		}
		curveServerPublicKey := ""
		if isZeroMQPeerURL(normalized) {
			curveServerPublicKey = strings.TrimSpace(zeroMQCurveServerPublicKey)
			if curveServerPublicKey == "" && nodeID == m.cfg.NodeID {
				curveServerPublicKey = m.cfg.zeroMQCurveServerPublicKey()
			}
		}
		key := fmt.Sprintf("%d\x00%s", nodeID, normalized)
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		items = append(items, &internalproto.PeerAdvertisement{
			NodeId:                     nodeID,
			Url:                        normalized,
			Generation:                 maxUint64(generation, itemGeneration),
			ObservedAtUnixMs:           time.Now().UTC().UnixMilli(),
			ZeromqCurveServerPublicKey: curveServerPublicKey,
		})
	}

	for _, peer := range m.configuredPeers {
		if peer.nodeID > 0 {
			add(peer.nodeID, peer.URL, peer.zeroMQCurveServerPublicKey, generation)
		}
	}
	for _, peer := range m.discoveredPeers {
		if peer == nil || peer.nodeID <= 0 || peer.state != discoveryStateConnected {
			continue
		}
		add(peer.nodeID, peer.url, peer.zeroMQCurveServerPublicKey, peer.generation)
	}
	if m.cfg.TCPMTLS.Enabled {
		for _, endpoint := range m.cfg.TCPMTLS.AdvertisedEndpoints {
			add(m.cfg.NodeID, endpoint, "", generation)
		}
	}
	// gossip 和历史记录中的 selfKnownURLs 不证明地址归属；由验证该 URL 的其他 peer 广告。
	sort.Slice(items, func(i, j int) bool {
		if items[i].NodeId != items[j].NodeId {
			return items[i].NodeId < items[j].NodeId
		}
		return items[i].Url < items[j].Url
	})
	return &internalproto.Envelope{
		NodeId: m.cfg.NodeID,
		Body: &internalproto.Envelope_MembershipUpdate{
			MembershipUpdate: &internalproto.MembershipUpdate{
				OriginNodeId: m.cfg.NodeID,
				Generation:   generation,
				Peers:        items,
			},
		},
	}
}

// persistDiscoveredPeer 将发现节点状态持久化到存储。
func (m *Manager) persistDiscoveredPeer(peer discoveredPeerState, connected bool) {
	if m == nil || m.store == nil || peer.nodeID <= 0 || peer.url == "" {
		return
	}
	err := m.store.UpsertDiscoveredPeer(context.Background(), m.discoveredPeerRecord(peer, connected))
	if err != nil {
		m.logDiscoveryPersistFailure(peer, err)
	}
}

// persistDiscoveredPeers 在同一事务内持久化一轮广告。错误不向协议层传播，
// 与单条入口一样保留运行态并记录失败，让下一轮广告重新尝试。
func (m *Manager) persistDiscoveredPeers(peers []discoveredPeerState) {
	if m == nil || m.store == nil || len(peers) == 0 {
		return
	}
	records := make([]store.DiscoveredPeer, len(peers))
	for i, peer := range peers {
		records[i] = m.discoveredPeerRecord(peer, false)
	}
	if err := m.store.UpsertDiscoveredPeers(context.Background(), records); err != nil {
		for _, peer := range peers {
			m.logDiscoveryPersistFailure(peer, err)
		}
	}
}

func (m *Manager) discoveredPeerRecord(peer discoveredPeerState, connected bool) store.DiscoveredPeer {
	var lastConnected *time.Time
	if connected || !peer.lastConnectedAt.IsZero() {
		lastConnected = &peer.lastConnectedAt
	}
	return store.DiscoveredPeer{
		NodeID:                     peer.nodeID,
		URL:                        peer.url,
		ZeroMQCurveServerPublicKey: peer.zeroMQCurveServerPublicKey,
		SourcePeerNodeID:           peer.sourcePeerNodeID,
		State:                      peer.state,
		LastError:                  peer.lastError,
		Generation:                 peer.generation,
		LastConnectedAt:            clockTimestampPointer(m.clock, lastConnected),
	}
}

func (m *Manager) logDiscoveryPersistFailure(peer discoveredPeerState, err error) {
	m.recordDiscoveryPersistFailure()
	m.logWarn("discovered_peer_persist_failed", err).
		Int64("peer_node_id", peer.nodeID).
		Str("peer_url", peer.url).
		Str("state", peer.state).
		Msg("failed to persist discovered peer")
}

// discoveryStateByURLLocked 通过URL查找发现状态。
func (m *Manager) discoveryStateByURLLocked(rawURL string) discoveredPeerState {
	normalized, err := normalizePeerURL(rawURL)
	if err != nil {
		return discoveredPeerState{}
	}
	if peer := m.discoveredPeers[normalized]; peer != nil {
		return *peer
	}
	return discoveredPeerState{}
}

// discoveryStateByNodeIDLocked 通过节点ID查找最佳发现状态。
func (m *Manager) discoveryStateByNodeIDLocked(nodeID int64) discoveredPeerState {
	var best discoveredPeerState
	for _, peer := range m.discoveredPeers {
		if peer == nil || peer.nodeID != nodeID {
			continue
		}
		if best.url == "" ||
			(!peer.lastConnectedAt.IsZero() && best.lastConnectedAt.IsZero()) ||
			peer.lastConnectedAt.After(best.lastConnectedAt) ||
			(peer.lastConnectedAt.Equal(best.lastConnectedAt) && peer.lastSeenAt.After(best.lastSeenAt)) ||
			(peer.lastConnectedAt.Equal(best.lastConnectedAt) && peer.lastSeenAt.Equal(best.lastSeenAt) && peer.url < best.url) {
			best = *peer
		}
	}
	return best
}

// recordDiscoveryReject 记录一次发现拒绝。
func (m *Manager) recordDiscoveryReject() {
	m.mu.Lock()
	m.discoveryRejects++
	m.mu.Unlock()
}

// recordDiscoveryPersistFailure 记录一次发现持久化失败。
func (m *Manager) recordDiscoveryPersistFailure() {
	m.mu.Lock()
	m.discoveryPersistFailures++
	m.mu.Unlock()
}

// timestampWallTime 将毫秒级时间戳转换为time.Time。
func timestampWallTime(wallTimeMs int64) time.Time {
	if wallTimeMs <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(wallTimeMs).UTC()
}

// clockTimestampPointer 将time.Time指针转换为时钟时间戳。
func clockTimestampPointer(clockRef *clock.Clock, value *time.Time) *clock.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}
	ts := clockRef.Now()
	ts.WallTimeMs = value.UTC().UnixMilli()
	// 运行态只保存真实连接的毫秒时间，没有 HLC logical 信息。同一连接必须
	// 稳定投影，不能把每次持久化调用产生的 logical 当成新的连接事件。
	ts.Logical = 0
	return &ts
}

// maxUint64 返回两个uint64中的较大值。
func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
