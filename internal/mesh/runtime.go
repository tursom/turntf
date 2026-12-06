// Package mesh 实现 Mesh 覆盖网络运行时。
//
// Mesh 覆盖网络是一个去中心化的对等节点（Peer-to-Peer）通信层，基于
// TCP/WebSocket/libp2p 等多种传输协议，在物理网络之上构建一个逻辑上
// 全连通的虚拟网络。其核心设计围绕以下概念：
//
//   - 邻接关系（Adjacency）：与远程对等节点建立的经握手验证的直连连接，
//     是消息交换的基本单元。
//   - 消息信封（Envelope）：所有协议内通信均封装在 Envelope 中，由
//     传输适配器负责编解码和签名验证。
//   - 生成号（Generation）：每次本地拓扑变化时递增的单调计数器，用于
//     拓扑更新广播的版本控制与去重。
//   - 转发引擎（Engine）：根据全局拓扑快照和转发策略，决定数据包在
//     覆盖网络中的下一跳路径。
//   - 链路测量：每对邻接关系维护 EWMA RTT 和 Jitter 值，用于路由决策
//     和链路质量评估。
//
// 运行时（Runtime）是 mesh 包的核心入口，管理传输适配器的生命周期、
// 邻接关系的建立与拆除、拓扑信息的广播与同步，以及数据包的路由转发。
package mesh

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
)

var (
	// ErrRuntimeClosed 表示运行时已关闭，无法继续执行操作。
	ErrRuntimeClosed = errors.New("mesh: runtime closed")
	// ErrHelloRejected 表示远程节点的 Hello 握手消息被拒绝，
	// 原因可能包括协议版本不匹配、节点 ID 冲突或缺乏共同传输能力。
	ErrHelloRejected = errors.New("mesh: hello rejected")
	// ErrAdapterAlreadyBound 表示同一传输类型已有适配器注册。
	ErrAdapterAlreadyBound = errors.New("mesh: adapter transport already registered")
)

// envelopeMarshalOptions 是 Protobuf 序列化配置，启用确定性编码
// （相同 protobuf 消息每次编码结果一致），便于测试和签名验证。
var envelopeMarshalOptions = proto.MarshalOptions{Deterministic: true}

// The authenticated cluster signer appends a one-byte field tag, a one-byte
// length, and a SHA-256 HMAC. Reserving that tail avoids copying every encoded
// envelope while remaining invisible to codecs and signers that do not use it.
const (
	envelopeSignatureCapacity = 34

	// The hard limit bounds memory when peers disappear without sending Close.
	directStreamAffinityLimit = 64 * 1024

	// A quiescent stream moves to another adjacency only when that path is
	// cheaper by this margin (or a fifth of the current cost, if larger), so
	// RTT/jitter noise does not bounce a stream between similar paths.
	directStreamReselectMarginMillis = 25

	// Stream paths are ranked by the minimum RTT over one to two windows.
	// Pings share the connection with bulk data, so the EWMA of a loaded
	// adjacency rises with its own traffic and would push streams onto idle
	// but slower paths; the windowed minimum reflects the path itself.
	adjacencyMinRTTWindow = 2 * time.Minute

	// A ping counts as an idle path sample when the adjacency moved at most
	// this many bytes while it was in flight; busy samples mostly measure the
	// adjacency's own queue rather than the path.
	adjacencyIdleProbeBytes = 64 << 10
	// Idle pings slower than the minimum RTT by max(50ms, minRTT/2) are
	// spikes, typically TCP retransmissions after packet loss. Their EWMA
	// rate (alpha 0.1) adds up to this penalty to the stream path score.
	adjacencySpikeFloorMillis   = 50
	adjacencySpikePenaltyMillis = 500
)

const (
	streamFrameKindOpen uint32 = iota + 1
	streamFrameKindOpenAck
	streamFrameKindResume
	streamFrameKindData
	streamFrameKindAck
	streamFrameKindClose
)

// EnvelopeCodec 接口定义了 ClusterEnvelope 消息的编解码器。
//
// 默认实现使用 Protobuf 序列化；测试可注入伪造编解码器以验证
// 网络行为而不依赖实际 Protobuf 编码。
type EnvelopeCodec interface {
	Encode(envelope *ClusterEnvelope) ([]byte, error)
	Decode(data []byte) (*ClusterEnvelope, error)
}

// EnvelopeSigner 包装出站 Envelope 的编码后载荷，允许在传输层之外
// 追加签名数据。默认的签名器为无操作（no-op）。
type EnvelopeSigner interface {
	Sign(envelope *ClusterEnvelope, encoded []byte) ([]byte, error)
}

// EnvelopeVerifier 在运行时处理入站 Envelope 之前对其进行验证。
// 如果返回错误，运行时将关闭对应的连接。可用于实现传输无关的
// 消息认证（如 HMAC 或 Ed25519 签名验证）。
type EnvelopeVerifier interface {
	Verify(envelope *ClusterEnvelope, raw []byte) error
}

// GenerationPersistence 让运行时能持久化记住最后发布的生成号，
// 以便重启后从之前的状态继续，避免拓扑版本回退。
type GenerationPersistence interface {
	Load() (uint64, error)
	Store(generation uint64) error
}

// LocalEnvelopeHandler 是处理发往本节点的 Envelope 的回调类型。
// 参数 packet 包含完整的转发元数据（源节点、目标节点、TTL 等），
// envelope 是解码后的业务消息。仅当目标节点为本地节点时被调用。
type LocalEnvelopeHandler func(ctx context.Context, packet *ForwardedPacket, envelope *ClusterEnvelope) error

// LocalForwardedPacketHandler 是处理发往本节点的原始转发数据包的回调类型，
// 用于 TrafficClass 为 TransientInteractive（无需二次解码）的场景。
type LocalForwardedPacketHandler func(ctx context.Context, packet *ForwardedPacket) error

// TimeSyncObservation 记录一次完整的时间同步往返测量结果。
// 包含四个关键时间戳，可用于计算单向延迟和时钟偏移。
type TimeSyncObservation struct {
	// RemoteNodeID 远程对等节点的 ID
	RemoteNodeID int64
	// Transport 传输类型（TCP、WebSocket 等）
	Transport TransportKind
	// RemoteHint 远程节点的连接提示信息（如 NAT 类型、中继地址）
	RemoteHint string
	// RequestID 时间同步请求的标识符，用于匹配请求和响应
	RequestID uint64
	// ClientSendTimeMs 客户端发送请求时的时间戳（毫秒）
	ClientSendTimeMs int64
	// ServerReceiveTimeMs 服务端收到请求时的时间戳（毫秒）
	ServerReceiveTimeMs int64
	// ServerSendTimeMs 服务端发送响应时的时间戳（毫秒）
	ServerSendTimeMs int64
	// ClientReceiveTimeMs 客户端收到响应时的时间戳（毫秒）
	ClientReceiveTimeMs int64
	// RTTMs 往返时间（毫秒）
	RTTMs int64
	// JitterMs 抖动值（毫秒），即 RTT 偏差的 EWMA 估计
	JitterMs int64
}

// TimeSyncObserver 是时间同步观测结果的通知回调类型。
type TimeSyncObserver func(observation TimeSyncObservation)

// AdjacencyObservation 记录一次邻接关系状态变化的观测事件。
// 当邻接关系建立或断开时，运行时调用 AdjacencyObserver 通知外部。
type AdjacencyObservation struct {
	// RemoteNodeID 远程对等节点的 ID
	RemoteNodeID int64
	// Transport 该邻接关系使用的传输类型
	Transport TransportKind
	// RemoteHint 远程节点的连接提示信息
	RemoteHint string
	// Inbound 是否为入站连接（true=对方主动连接本节点）
	Inbound bool
	// Established 当前是否已建立（true=连接正常，false=已断开）
	Established bool
	// Hello 远程节点的 NodeHello 消息副本
	Hello *NodeHello
}

// AdjacencyObserver 是邻接状态变化通知的回调类型。
type AdjacencyObserver func(observation AdjacencyObservation)

// DialSeed 描述运行时在启动后应主动拨号连接的传输端点。
// 用于预先配置需要保持长连接的对等节点。
type DialSeed struct {
	// Transport 目标传输类型
	Transport TransportKind
	// Endpoint 目标端点地址（如 "192.168.1.1:8080" 或 "ws://host/path"）
	Endpoint string
}

// protoCodec 是基于 Protobuf 的默认 EnvelopeCodec 实现。
type protoCodec struct{}

func (protoCodec) Encode(envelope *ClusterEnvelope) ([]byte, error) {
	encoded := make([]byte, 0, proto.Size(envelope)+envelopeSignatureCapacity)
	return envelopeMarshalOptions.MarshalAppend(encoded, envelope)
}

func (protoCodec) Decode(data []byte) (*ClusterEnvelope, error) {
	envelope := &ClusterEnvelope{}
	if err := proto.Unmarshal(data, envelope); err != nil {
		return nil, err
	}
	return envelope, nil
}

// noopSigner 是默认的无操作签名器，不对载荷做任何修改。
type noopSigner struct{}

func (noopSigner) Sign(_ *ClusterEnvelope, encoded []byte) ([]byte, error) {
	return encoded, nil
}

// noopVerifier 是默认的无操作验证器，接受所有入站消息。
type noopVerifier struct{}

func (noopVerifier) Verify(_ *ClusterEnvelope, _ []byte) error { return nil }

// ownedEnvelopeSender 是 TransportConn 的可选接口。如果连接实现了此接口，
// sendEnvelopeCtx 将直接调用 SendOwned（避免不必要的内存拷贝），
// 否则回退到标准 Send 方法。
type ownedEnvelopeSender interface {
	SendOwned(ctx context.Context, envelope []byte) error
}

// RuntimeOptions 配置 Runtime 的运行参数。只有 LocalNodeID 和 Adapters
// 为必填项；其余字段有合理的默认值。
type RuntimeOptions struct {
	// LocalNodeID 本节点在 Mesh 网络中的唯一标识符（必须为正整数）
	LocalNodeID int64
	// LocalRuntimeEpoch 本地运行时纪元，用于区分同一节点的不同运行实例。
	// 如果为零，运行时自动使用当前时间的纳秒值。
	LocalRuntimeEpoch uint64
	// Adapters 传输适配器列表，每个 TransportKind 只能有一个适配器。
	// 运行时通过适配器监听入站连接和发起出站连接。
	Adapters []TransportAdapter
	// LocalPolicy 本地转发策略，控制数据包在不同目的地和流量类型下的
	// 转发行为（如最大跳数、备选路径数等）。
	LocalPolicy *ForwardingPolicy
	// TopologyStore 拓扑数据的持久化存储接口。
	// 如果为 nil，使用内存存储（MemoryTopologyStore）。
	TopologyStore TopologyStore
	// DialSeeds 启动后应主动拨号连接的对等节点列表。
	DialSeeds []DialSeed
	// Codec Envelope 编解码器，默认使用 Protobuf。
	Codec EnvelopeCodec
	// Signer 出站 Envelope 签名器，默认无操作。
	Signer EnvelopeSigner
	// Verifier 入站 Envelope 验证器，默认接收所有消息。
	Verifier EnvelopeVerifier
	// GenerationPersistence 生成号持久化接口，用于跨重启保持生成号连续性。
	GenerationPersistence GenerationPersistence
	// TrafficClassifier 流量分类器，根据 Envelope 内容决定其流量类别。
	// 默认使用 DefaultTrafficClassifier。
	TrafficClassifier TrafficClassifier
	// EnvelopeHandler 处理发往本节点的业务消息的回调。
	EnvelopeHandler LocalEnvelopeHandler
	// QueryHandler 处理发往本节点的控制查询消息的回调。
	QueryHandler LocalEnvelopeHandler
	// ForwardedPacketHandler TransientInteractive 类型数据包的处理回调。
	ForwardedPacketHandler LocalForwardedPacketHandler
	// ForwardingObserver 转发事件的观察者回调（如丢包、路径变化等）。
	ForwardingObserver ForwardingObserver
	// TimeSyncObserver 时间同步测量结果的通知回调。
	TimeSyncObserver TimeSyncObserver
	// AdjacencyObserver 邻接关系状态变化的通知回调。
	AdjacencyObserver AdjacencyObserver
	// HelloTimeout 握手超时时间，默认 5 秒。
	HelloTimeout time.Duration
	// DialRetryInterval 拨号重试间隔，默认 1 秒。
	DialRetryInterval time.Duration
	// MaxDialRetryInterval 限制连续拨号或握手失败后的指数退避。
	MaxDialRetryInterval time.Duration
	// PingInterval 心跳/链路测量间隔，默认 2 秒。
	PingInterval               time.Duration
	SteadyPrimaryProbeInterval time.Duration
	SteadyStandbyProbeInterval time.Duration
	// LivenessTimeout 是等待匹配链路探测响应的最长时间，默认 90 秒。
	// 它独立于测量频率，避免短时写队列拥塞被误判为半开连接。
	LivenessTimeout time.Duration
	// TopologyPublishPeriod 拓扑公告定期发布周期间隔，默认 300 秒。
	TopologyPublishPeriod time.Duration
	// Now 时间获取函数，用于测试时注入固定时间。
	Now func() time.Time
}

// Runtime 是 Mesh 覆盖网络运行时的核心结构体。它管理传输适配器的生命周期、
// 邻接关系的建立与拆除、生成号的递增与广播、拓扑信息的存储与传播，
// 以及数据包的路由转发。
//
// 并发安全性：Runtime 内部的字段访问通过 sync.Mutex 互斥保护，
// 原子操作（atomic.Uint64）用于无锁递增计数器。
type Runtime struct {
	// ---- 静态配置 ----
	localNodeID       int64             // 本节点在 Mesh 网络中的唯一标识符
	localRuntimeEpoch uint64            // 本地运行时纪元，唯一标识本次运行实例
	policy            *ForwardingPolicy // 本地转发策略

	// ---- 组件依赖 ----
	store          TopologyStore                   // 拓扑数据存储
	codec          EnvelopeCodec                   // Envelope 编解码器
	signer         EnvelopeSigner                  // 出站 Envelope 签名器
	verifier       EnvelopeVerifier                // 入站 Envelope 验证器
	persistence    GenerationPersistence           // 生成号持久化
	classifier     TrafficClassifier               // 流量分类器
	engine         *Engine                         // 转发引擎，处理数据包路由
	planner        RoutePlanner                    // 路线规划器，计算最优下一跳
	queryFallbacks map[int64]*controlQueryFallback // mu: local measured query-only preferences.

	// ---- 外部回调 ----
	envelopeHandler        LocalEnvelopeHandler        // 业务消息处理回调
	queryHandler           LocalEnvelopeHandler        // 控制查询处理回调
	forwardedPacketHandler LocalForwardedPacketHandler // 透明数据包处理回调
	forwardingObserver     ForwardingObserver          // 转发事件观察者
	timeSyncObserver       TimeSyncObserver            // 时间同步结果观察者
	adjacencyObserver      AdjacencyObserver           // 邻接变化观察者

	// ---- 定时器/时间参数 ----
	queryResponseSlots         chan struct{} // mu: bounded asynchronous response sends.
	helloTimeout               time.Duration // 握手超时时间
	dialRetryInterval          time.Duration // 拨号失败后的重试间隔
	maxDialRetryInterval       time.Duration
	steadyPrimaryProbeInterval time.Duration
	steadyStandbyProbeInterval time.Duration
	pingInterval               time.Duration    // 心跳探测间隔
	livenessTimeout            time.Duration    // 探测响应超时，超过后关闭半开邻接
	topologyPublishPeriod      time.Duration    // 拓扑公告定期发布周期
	qualityPublishPeriod       time.Duration    // 普通 RTT/jitter 变化的合并周期
	now                        func() time.Time // 时间获取函数（可注入）

	// ---- 传输适配器 ----
	adapters     []TransportAdapter                 // 已注册的传输适配器列表
	adapterByKnd map[TransportKind]TransportAdapter // 按 TransportKind 索引的适配器映射

	// ---- 运行时状态 ----
	mu                sync.Mutex         // 保护所有可变状态的互斥锁
	topologyPublishMu sync.Mutex         // 串行化快照与版本分配，不覆盖网络发送
	started           bool               // 是否已启动（保证 Start 最多被调用一次）
	closed            bool               // 是否已关闭
	done              chan struct{}      // 即使未 Start，也能中断拓扑重试等待。
	ctx               context.Context    // 运行时的根 Context，在 Start 时创建，Close 时取消
	cancel            context.CancelFunc // 用于取消根 Context 的函数
	wg                sync.WaitGroup     // 等待所有后台 goroutine 退出的同步原语

	// ---- 邻接关系索引 ----
	adjByConn  map[TransportConn]*Adjacency                  // 按连接对象索引的邻接表
	adjByKey   map[adjacencyKey]map[TransportConn]*Adjacency // 按（节点ID+传输+提示）索引的邻接表
	adjByRoute map[routeAdjacencyKey][]*Adjacency            // 按（节点ID+传输）索引的路由候选列表
	// directStreamAffinity pins one logical stream epoch to one physical
	// adjacency. It remains present after adjacency loss so the epoch fails
	// instead of silently moving to another path. A healthy pin may move to a
	// cheaper adjacency only while every ordered frame it carried has been
	// acknowledged by the remote endpoint, so no frame can overtake another.
	directStreamAffinity map[directStreamAffinityKey]directStreamAffinityEntry

	// ---- 生成号与拓扑 ----
	generation        uint64                         // 本地当前生成号（每次拓扑变更递增）
	knownRuntimeEpoch map[int64]uint64               // 每个节点已接受的运行时纪元
	knownGeneration   map[int64]uint64               // 已知的远程节点生成号（用于去重和版本判断）
	seenFlood         map[floodKey]struct{}          // 已处理的洪水更新记录（防止循环转发）
	lastUpdate        map[int64]*TopologyUpdate      // 每个远程节点最后接收到的拓扑更新（用于对新邻接节点重放）
	topologyFloods    map[int64]*topologyFloodQueue  // mu: 每个邻居一个有界拓扑发送任务。
	pendingTombstones []*LinkAdvertisement           // 待发布的墓碑记录（断开链接通告）
	dialSeeds         map[dialSeedKey]*dialSeedEntry // 主动拨号种子（按传输+端点索引）

	// ---- 计数器 ----
	pingID        atomic.Uint64 // 心跳探测请求 ID 生成器（原子递增）
	packetID      atomic.Uint64 // 转发数据包 ID 生成器（原子递增）
	qualityDirty  atomic.Bool   // 成本变化由拓扑发布循环合并处理
	qualitySignal chan struct{} // 容量为1，避免热路径等待广播
	wireMetricsMu sync.Mutex
	wireTraffic   map[WireTrafficKey]WireTrafficSample
	dialFailures  map[TransportKind]uint64
}

// adjacencyKey 是邻接关系在三元组（节点ID、传输类型、连接提示）下的唯一键。
// 同一节点可能通过不同传输类型或不同端点建立多条连接。
type adjacencyKey struct {
	nodeID    int64
	transport TransportKind
	hint      string
}

// routeAdjacencyKey 是路由索引使用的键，仅包含（节点ID、传输类型）。
// 与 adjacencyKey 的区别在于不含 hint，因此可以聚合同一节点同一传输下
// 的所有邻接关系作为路由候选。
type routeAdjacencyKey struct {
	nodeID    int64
	transport TransportKind
}

type directStreamAffinityKey struct {
	targetNodeID int64
	streamID     string
}

type directStreamAffinityEntry struct {
	epoch uint64
	// A nil adjacency pins this epoch to the forwarding path selected by Open.
	adj *Adjacency
	// Ordered frames this node sent for the epoch and the remote endpoint's
	// acknowledgements of them. Only Open, Resume and Data need ordering;
	// OpenAck and cumulative Ack tolerate reordering.
	awaitOpenAck bool
	awaitResume  bool
	sentEnd      uint64
	ackedEnd     uint64
}

func (e directStreamAffinityEntry) quiescent() bool {
	return !e.awaitOpenAck && !e.awaitResume && e.ackedEnd >= e.sentEnd
}

// floodKey 用于记录已处理的拓扑更新洪水广播，防止拓扑更新在网络中
// 无限循环转发。每个唯一的（来源节点ID + 运行时纪元 + 生成号）只处理一次。
type floodKey struct {
	origin       int64
	runtimeEpoch uint64
	generation   uint64
}

// dialSeedKey 是主动拨号种子的唯一键，由传输类型和端点地址组成。
type dialSeedKey struct {
	transport TransportKind
	endpoint  string
}

// dialSeedEntry 封装一个拨号种子及其生命周期控制状态。
type dialSeedEntry struct {
	seed   DialSeed           // 拨号种子信息
	cancel context.CancelFunc // 取消函数，用于停止该种子的重试循环
}

// Adjacency 表示与远程节点之间的一条经 NodeHello 握手验证的邻接关系。
// 调用者可以读取公开字段；互斥锁保护链路测量状态。
//
// 同一远程节点可能通过不同传输类型或不同连接路径与本节点建立多个
// Adjacency 实例，运行时会在路由决策中选择质量最优的一个。
type Adjacency struct {
	// RemoteNodeID 远程对等节点的 ID
	RemoteNodeID int64
	// Transport 该邻接关系使用的传输类型
	Transport TransportKind
	// RemoteHint 远程节点的连接提示（如 NAT 类型、中继路径）
	RemoteHint string
	// Hello 建立连接时远程节点发送的 NodeHello 消息副本
	Hello *NodeHello
	// Conn 底层传输连接对象
	Conn TransportConn
	// Inbound 是否为入站连接（true=对方主动连过来的，false=本节点主动拨号的）
	Inbound bool

	pendingTimeSyncReply *TimeSyncResponse // Runtime.mu: newest pending probe response.
	timeSyncReplying     bool              // Runtime.mu: one response writer per adjacency.

	mu                   sync.Mutex           // 保护链路测量状态的互斥锁
	rttEWMA              float64              // RTT 的指数加权移动平均值（毫秒）
	jitterEWMA           float64              // 抖动的指数加权移动平均值（毫秒）
	samples              int                  // 已采集的测量样本数
	established          bool                 // 连接是否已成功建立
	sendFailures         uint8                // 连续发送失败数，惩罚有上限
	inflightPings        map[uint64]time.Time // 正在途中的 Ping 请求（最多一个）
	pingStarted          time.Time            // 本地单调时钟，用于应答期限，不受 HLC/墙钟调整影响
	probeDegraded        bool                 // 未响应探测已触发一次拓扑降权公告
	lastProbeSent        time.Time
	lastProbeInterval    time.Duration
	lastProbeSuccess     time.Time
	probeDeadline        time.Time    // 备用降频不延长从最近有效响应起算的失联上限。
	lastBusinessActivity atomic.Int64 // UnixNano；不包括测量和拓扑公告。

	minRTTCur      float64   // 当前窗口最小 RTT（毫秒）
	minRTTPrev     float64   // 上一窗口最小 RTT（毫秒）
	minRTTPrevOK   bool      // 上一窗口是否紧邻当前窗口且有样本
	minRTTCurStart time.Time // 当前窗口起点（本地单调时钟）；零值表示无样本

	activity     atomic.Uint64 // 收发的 stream/转发与读取字节累计，用于判断探测期间是否空闲
	pingActivity uint64        // 当前探测发出时的 activity 快照
	spikeEWMA    float64       // 空闲探测中 RTT 尖峰（多为丢包重传）比例的 EWMA
}

// observeIdleProbeLocked requires adj.mu and a minimum RTT that already
// includes this sample.
func (adj *Adjacency) observeIdleProbeLocked(rtt float64) {
	base, ok := adj.minRTTLocked()
	if !ok {
		return
	}
	threshold := base / 2
	if threshold < adjacencySpikeFloorMillis {
		threshold = adjacencySpikeFloorMillis
	}
	spike := 0.0
	if rtt > base+threshold {
		spike = 1
	}
	adj.spikeEWMA = 0.9*adj.spikeEWMA + 0.1*spike
}

// observeMinRTTLocked requires adj.mu.
func (adj *Adjacency) observeMinRTTLocked(rtt float64, now time.Time) {
	if adj.minRTTCurStart.IsZero() || now.Sub(adj.minRTTCurStart) >= adjacencyMinRTTWindow {
		adj.minRTTPrevOK = !adj.minRTTCurStart.IsZero() && now.Sub(adj.minRTTCurStart) < 2*adjacencyMinRTTWindow
		adj.minRTTPrev = adj.minRTTCur
		adj.minRTTCur = rtt
		adj.minRTTCurStart = now
		return
	}
	if rtt < adj.minRTTCur {
		adj.minRTTCur = rtt
	}
}

// minRTTLocked requires adj.mu.
func (adj *Adjacency) minRTTLocked() (float64, bool) {
	if adj.minRTTCurStart.IsZero() {
		return 0, false
	}
	if adj.minRTTPrevOK && adj.minRTTPrev < adj.minRTTCur {
		return adj.minRTTPrev, true
	}
	return adj.minRTTCur, true
}

// NewRuntime 根据配置选项构造一个 Runtime 实例。
// 它不启动任何 goroutine；调用者需显式调用 Start 方法启动。
//
// 参数验证包括：
//   - LocalNodeID 必须为正整数
//   - 至少需要注册一个传输适配器
//   - 同一 TransportKind 不能有多个适配器
//
// 未指定的可选字段会使用合理的默认值：
//   - Codec: Protobuf 编解码器
//   - Signer: 无操作
//   - Verifier: 无操作
//   - TopologyStore: 内存存储
//   - HelloTimeout: 5 秒
//   - PingInterval: 2 秒
//   - TopologyPublishPeriod: 300 秒
//   - 初始生成号: max(持久化值, 当前时间戳毫秒)
func NewRuntime(opts RuntimeOptions) (*Runtime, error) {
	if opts.LocalNodeID <= 0 {
		return nil, fmt.Errorf("mesh: local node id must be positive")
	}
	if len(opts.Adapters) == 0 {
		return nil, fmt.Errorf("mesh: at least one transport adapter is required")
	}
	adapterByKnd := make(map[TransportKind]TransportAdapter, len(opts.Adapters))
	for _, adapter := range opts.Adapters {
		if adapter == nil {
			continue
		}
		kind := adapter.Kind()
		if kind == TransportUnspecified {
			return nil, fmt.Errorf("mesh: adapter with unspecified transport kind")
		}
		if _, exists := adapterByKnd[kind]; exists {
			return nil, fmt.Errorf("%w: %v", ErrAdapterAlreadyBound, kind)
		}
		adapterByKnd[kind] = adapter
	}
	if len(adapterByKnd) == 0 {
		return nil, fmt.Errorf("mesh: no usable transport adapters")
	}
	codec := opts.Codec
	if codec == nil {
		codec = protoCodec{}
	}
	signer := opts.Signer
	if signer == nil {
		signer = noopSigner{}
	}
	verifier := opts.Verifier
	if verifier == nil {
		verifier = noopVerifier{}
	}
	classifier := opts.TrafficClassifier
	if classifier == nil {
		classifier = DefaultTrafficClassifier{}
	}
	store := opts.TopologyStore
	if store == nil {
		store = NewMemoryTopologyStore()
	}
	policy := NormalizeForwardingPolicy(ClonePolicy(opts.LocalPolicy))
	if policy == nil {
		policy = NormalizeForwardingPolicy(DefaultForwardingPolicy(1))
	}
	helloTimeout := opts.HelloTimeout
	if helloTimeout <= 0 {
		helloTimeout = 5 * time.Second
	}
	dialRetryInterval := opts.DialRetryInterval
	if dialRetryInterval <= 0 {
		dialRetryInterval = time.Second
	}
	maxDialRetryInterval := opts.MaxDialRetryInterval
	if maxDialRetryInterval <= 0 {
		maxDialRetryInterval = 60 * time.Second
		if dialRetryInterval < 200*time.Millisecond {
			maxDialRetryInterval = min(maxDialRetryInterval, 8*dialRetryInterval)
		}
	}
	maxDialRetryInterval = max(maxDialRetryInterval, dialRetryInterval)
	pingInterval := opts.PingInterval
	if pingInterval <= 0 {
		pingInterval = 2 * time.Second
	}
	livenessTimeout := opts.LivenessTimeout
	if livenessTimeout <= 0 {
		livenessTimeout = 90 * time.Second
	}
	steadyPrimary := opts.SteadyPrimaryProbeInterval
	if steadyPrimary <= 0 {
		steadyPrimary = min(5*pingInterval, livenessTimeout/6)
	}
	steadyStandby := opts.SteadyStandbyProbeInterval
	if steadyStandby <= 0 {
		steadyStandby = min(15*pingInterval, livenessTimeout/3)
	}
	publishPeriod := opts.TopologyPublishPeriod
	if publishPeriod <= 0 {
		publishPeriod = 300 * time.Second
	}
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}

	// 从持久化存储加载初始生成号，但确保不低于当前时间戳毫秒，
	// 以防止时钟回退导致生成号重复。
	var initialGeneration uint64
	if opts.GenerationPersistence != nil {
		if persisted, err := opts.GenerationPersistence.Load(); err == nil {
			initialGeneration = persisted
		}
	}
	if ms := uint64(now().UnixMilli()); ms > initialGeneration {
		initialGeneration = ms
	}

	// 初始化拨号种子列表，过滤掉传输适配器不支持或无效的种子。
	dialSeeds := make(map[dialSeedKey]*dialSeedEntry, len(opts.DialSeeds))
	for _, seed := range opts.DialSeeds {
		normalized, ok := normalizeDialSeed(seed)
		if !ok {
			continue
		}
		if adapterByKnd[normalized.Transport] == nil {
			continue
		}
		key := keyForDialSeed(normalized)
		dialSeeds[key] = &dialSeedEntry{seed: normalized}
	}

	runtime := &Runtime{
		localNodeID:                opts.LocalNodeID,
		localRuntimeEpoch:          opts.LocalRuntimeEpoch,
		policy:                     policy,
		store:                      store,
		codec:                      codec,
		signer:                     signer,
		verifier:                   verifier,
		persistence:                opts.GenerationPersistence,
		classifier:                 classifier,
		envelopeHandler:            opts.EnvelopeHandler,
		queryHandler:               opts.QueryHandler,
		forwardedPacketHandler:     opts.ForwardedPacketHandler,
		forwardingObserver:         opts.ForwardingObserver,
		timeSyncObserver:           opts.TimeSyncObserver,
		adjacencyObserver:          opts.AdjacencyObserver,
		helloTimeout:               helloTimeout,
		dialRetryInterval:          dialRetryInterval,
		maxDialRetryInterval:       maxDialRetryInterval,
		steadyPrimaryProbeInterval: max(pingInterval, steadyPrimary),
		steadyStandbyProbeInterval: max(pingInterval, steadyStandby),
		pingInterval:               pingInterval,
		livenessTimeout:            livenessTimeout,
		topologyPublishPeriod:      publishPeriod,
		qualityPublishPeriod:       30 * time.Second,
		now:                        now,
		adapters:                   opts.Adapters,
		adapterByKnd:               adapterByKnd,
		adjByConn:                  make(map[TransportConn]*Adjacency),
		adjByKey:                   make(map[adjacencyKey]map[TransportConn]*Adjacency),
		adjByRoute:                 make(map[routeAdjacencyKey][]*Adjacency),
		directStreamAffinity:       make(map[directStreamAffinityKey]directStreamAffinityEntry),
		knownGeneration:            make(map[int64]uint64),
		knownRuntimeEpoch:          make(map[int64]uint64),
		seenFlood:                  make(map[floodKey]struct{}),
		lastUpdate:                 make(map[int64]*TopologyUpdate),
		dialSeeds:                  dialSeeds,
		generation:                 initialGeneration,
		qualitySignal:              make(chan struct{}, 1),
		done:                       make(chan struct{}),
	}
	if runtime.localRuntimeEpoch == 0 {
		runtime.localRuntimeEpoch = uint64(now().UnixNano())
		if runtime.localRuntimeEpoch == 0 {
			runtime.localRuntimeEpoch = 1
		}
	}
	runtime.planner = &runtimeQueryPlanner{runtime: runtime, base: NewPlanner(opts.LocalNodeID)}
	runtime.engine = NewEngine(opts.LocalNodeID, store.Snapshot, runtime.planner, runtime, runtime.handleLocalForwardedPacket, opts.ForwardingObserver)
	return runtime, nil
}

// LocalNodeID 返回运行时配置的本节点 ID。
func (r *Runtime) LocalNodeID() int64 { return r.localNodeID }

// LocalPolicy 返回本地转发策略的一份克隆副本，防止调用者修改原始策略。
func (r *Runtime) LocalPolicy() *ForwardingPolicy {
	return ClonePolicy(r.policy)
}

// CurrentGeneration 返回当前的本地生成号。
// 线程安全：通过互斥锁保护访问。
func (r *Runtime) CurrentGeneration() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.generation
}

// AddDialSeed 调度一个主动拨号连接。
//
//   - 在 Start 之前调用：将种子记录在 dialSeeds 中，Start 时会自动启动拨号循环。
//   - 在 Start 之后调用：立即启动一个尽力而为的拨号循环。
//
// 如果种子对应的适配器不存在或种子无效，静默忽略。
func (r *Runtime) AddDialSeed(seed DialSeed) error {
	seed, ok := normalizeDialSeed(seed)
	if !ok {
		return nil
	}
	key := keyForDialSeed(seed)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrRuntimeClosed
	}
	if r.adapterByKnd[seed.Transport] == nil {
		r.mu.Unlock()
		return fmt.Errorf("mesh: no adapter for transport %v", seed.Transport)
	}
	if entry := r.dialSeeds[key]; entry != nil {
		if !r.started || entry.cancel != nil {
			r.mu.Unlock()
			return nil
		}
		ctx := r.ctx
		if ctx == nil {
			r.mu.Unlock()
			return nil
		}
		runCtx, cancel := context.WithCancel(ctx)
		entry.cancel = cancel
		r.wg.Add(1)
		r.mu.Unlock()
		go r.dialSeedLoop(runCtx, seed)
		return nil
	}
	entry := &dialSeedEntry{seed: seed}
	r.dialSeeds[key] = entry
	if !r.started {
		r.mu.Unlock()
		return nil
	}
	ctx := r.ctx
	if ctx == nil {
		r.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	entry.cancel = cancel
	r.wg.Add(1)
	r.mu.Unlock()
	go r.dialSeedLoop(runCtx, seed)
	return nil
}

// RemoveDialSeed 停止对指定种子的主动拨号。
// 已建立的邻接关系不会被关闭，仅停止创建新的出站连接的重试循环。
func (r *Runtime) RemoveDialSeed(seed DialSeed) error {
	seed, ok := normalizeDialSeed(seed)
	if !ok {
		return nil
	}
	key := keyForDialSeed(seed)
	r.mu.Lock()
	entry := r.dialSeeds[key]
	if entry == nil {
		r.mu.Unlock()
		return nil
	}
	delete(r.dialSeeds, key)
	cancel := entry.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

// normalizeDialSeed 清理并验证拨号种子：去除端点地址的前后空白，
// 检查端点是否为空以及传输类型是否有效。
func normalizeDialSeed(seed DialSeed) (DialSeed, bool) {
	seed.Endpoint = strings.TrimSpace(seed.Endpoint)
	if seed.Endpoint == "" || seed.Transport == TransportUnspecified {
		return DialSeed{}, false
	}
	return seed, true
}

func keyForDialSeed(seed DialSeed) dialSeedKey {
	return dialSeedKey{transport: seed.Transport, endpoint: seed.Endpoint}
}

// RouteEnvelope 将一个内部 Mesh Envelope 通过网格路由。这是发送端生成
// 消息的标准入口。直连路由发送顶层 Envelope；多跳以及显式携带轨迹
// 的复制消息使用 ForwardedPacket。点对点流另外遵守逐流的路径固定约束。
//
// 参数 targetNodeID 为目标节点在 Mesh 网络中的 ID。
// 返回 ErrRuntimeClosed 如果运行时已关闭，或 ErrNoRoute 如果无法到达目标。
// 直连发送一旦开始，其错误会直接返回而不会回退到转发路径，因为传输层
// 错误不能证明远端未收到该帧，自动重发可能造成重复投递。
func (r *Runtime) RouteEnvelope(ctx context.Context, targetNodeID int64, envelope *ClusterEnvelope) error {
	if r == nil {
		return ErrRuntimeClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if targetNodeID <= 0 {
		return fmt.Errorf("mesh: target node id must be positive")
	}
	if envelope == nil {
		return fmt.Errorf("mesh: envelope cannot be nil")
	}
	trafficClass := r.classifier.Classify(envelope)
	if trafficClass == TrafficClassUnspecified {
		return fmt.Errorf("mesh: envelope traffic class is unspecified")
	}
	if r.engine == nil {
		return ErrRuntimeClosed
	}
	if trafficClass == TrafficPointToPointStream {
		frame := envelope.GetStreamFrame()
		if frame != nil && len(frame.StreamId) == 16 && frame.Kind >= streamFrameKindOpen && frame.Kind <= streamFrameKindClose {
			key := directStreamAffinityKey{targetNodeID: targetNodeID, streamID: string(frame.StreamId)}
			if frame.Kind == streamFrameKindClose {
				defer r.clearDirectStreamAffinity(key, frame.Epoch)
			}
			adj, err := r.directStreamAdjacency(key, frame)
			if err != nil {
				return err
			}
			if adj != nil {
				return r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)
			}
		} else if adj := r.bestDirectAdjacency(targetNodeID); adj != nil {
			// Legacy stream envelopes have no affinity key; preserve compatibility.
			return r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)
		}
	} else if trafficClass == TrafficConsensus {
		// Direct paths avoid stale forwarding routes during convergence. A WSS
		// adjacency may be slower than the planned transit path (for example,
		// through a CDN), so use it directly only when the planner selects it or
		// has no route yet. All admitted mesh-v1alpha4 peers support bare frames.
		if adj := r.bestDirectAdjacency(targetNodeID); adj != nil {
			if adj.Transport != TransportWebSocket {
				return r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)
			}
			decision, routed := r.DescribeRoute(targetNodeID, TrafficConsensus)
			if !routed ||
				(decision.NextHopNodeID == targetNodeID && decision.OutboundTransport == adj.Transport) {
				return r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)
			}
		}
	} else if len(traceIDsForEnvelope(envelope)) == 0 {
		if decision, ok := r.DescribeRoute(targetNodeID, trafficClass); ok && decision.NextHopNodeID == targetNodeID {
			// Repeat query-backup qualification at send time, as SendPacket does.
			// A new zero-sample sibling must not displace the measured fallback.
			packet := &ForwardedPacket{SourceNodeId: r.localNodeID, TargetNodeId: targetNodeID, TrafficClass: trafficClass}
			if adj := r.packetAdjacency(targetNodeID, decision.OutboundTransport, packet); adj != nil {
				return r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)
			}
		}
	}
	payload, err := r.codec.Encode(envelope)
	if err != nil {
		return err
	}
	// This packet is created here and cannot be observed by the caller, so it
	// can enter the engine directly. ForwardPacket keeps its defensive clone
	// for externally supplied packets.
	return r.engine.Forward(ctx, &ForwardedPacket{
		PacketId:           r.packetID.Add(1),
		SourceNodeId:       r.localNodeID,
		SourceRuntimeEpoch: r.localRuntimeEpoch,
		TargetNodeId:       targetNodeID,
		TrafficClass:       trafficClass,
		TtlHops:            DefaultTTLHops,
		Payload:            payload,
		TraceIds:           traceIDsForEnvelope(envelope),
	})
}

func traceIDsForEnvelope(envelope *ClusterEnvelope) []string {
	batch := envelope.GetReplicationBatch()
	if batch == nil || batch.GetEventBatch() == nil {
		return nil
	}
	var ids []string
	for _, event := range batch.GetEventBatch().GetEvents() {
		if id := event.GetMessageCreated().GetTraceId(); id != "" {
			ids = append(ids, id)
			if len(ids) >= 128 {
				break
			}
		}
	}
	return ids
}

// ForwardPacket 将一个预构造的数据包送入转发引擎。
//
// 与 RouteEnvelope 的区别在于 ForwardPacket 接受已经包装好的
// ForwardedPacket（可手动设置 SourceNodeId、PacketId 等字段），
// 用于需要精细控制包元数据的场景。
func (r *Runtime) ForwardPacket(ctx context.Context, packet *ForwardedPacket) error {
	if r == nil || r.engine == nil {
		return ErrRuntimeClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if packet == nil {
		return fmt.Errorf("mesh: forwarded packet cannot be nil")
	}
	next := cloneForwardedPacket(packet)
	if next.SourceNodeId == 0 {
		next.SourceNodeId = r.localNodeID
	}
	if next.SourceNodeId == r.localNodeID && next.SourceRuntimeEpoch == 0 {
		next.SourceRuntimeEpoch = r.localRuntimeEpoch
	}
	if next.PacketId == 0 {
		next.PacketId = r.packetID.Add(1)
	}
	return r.engine.Forward(ctx, next)
}

// DescribeRoute 根据当前拓扑快照计算到达指定目的地和流量类型的最佳路由。
// 返回路由决策和是否可达。可用于调试和外部监控。
func (r *Runtime) DescribeRoute(destinationNodeID int64, trafficClass TrafficClass) (RouteDecision, bool) {
	if r == nil || r.planner == nil {
		return RouteDecision{}, false
	}
	return r.planner.Compute(r.store.Snapshot(), destinationNodeID, trafficClass, TransportUnspecified)
}

// SendPacket 实现 PacketSender 接口，供 Engine 调用以发送数据包到下一跳。
//
// 它选择一个质量最优的邻接关系（按 RTT+Jitter 评分），将数据包封装为
// ClusterEnvelope 后通过该连接发送。如果找不到符合条件的邻接关系，
// 返回 ErrNoRoute。此方法在转发路径上，对每个中间节点都会被调用。
func (r *Runtime) SendPacket(ctx context.Context, nextHopNodeID int64, transport TransportKind, packet *ForwardedPacket) error {
	if r == nil {
		return ErrRuntimeClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	adj := r.packetAdjacency(nextHopNodeID, transport, packet)
	if adj == nil {
		return ErrNoRoute
	}
	envelope := &ClusterEnvelope{Body: &ClusterEnvelope_ForwardedPacket{ForwardedPacket: packet}}
	return r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)
}

// adjacencyCostLocked 与公告使用同一个成本：RTT、近期抖动以及临时故障惩罚。
// 调用方持有 adj.mu；探测的单调时间来自 time.Now 而非可回拨的墙钟。
func (r *Runtime) adjacencyCostLocked(adj *Adjacency, now time.Time) int64 {
	return clampNonNegative(int64(adj.rttEWMA+adj.jitterEWMA) + r.adjacencyPenaltyLocked(adj, now))
}

// adjacencyPenaltyLocked is the transient-failure part of the adjacency cost.
// The caller holds adj.mu.
func (r *Runtime) adjacencyPenaltyLocked(adj *Adjacency, now time.Time) int64 {
	var cost int64
	if adj.sendFailures >= 2 {
		failures := int64(adj.sendFailures - 1)
		if failures > 3 {
			failures = 3
		}
		cost += failures * 100
	}
	if len(adj.inflightPings) > 0 && !adj.pingStarted.IsZero() && now.Sub(adj.pingStarted) >= 3*r.pingInterval {
		cost += 200
	}
	return cost
}

// directStreamScoreLocked ranks adjacencies for stream pins: windowed minimum
// RTT plus failure penalties, or the regular score before any RTT sample.
// The caller holds adj.mu.
func (r *Runtime) directStreamScoreLocked(adj *Adjacency, now time.Time) int64 {
	if base, ok := adj.minRTTLocked(); ok {
		loss := int64(adj.spikeEWMA * adjacencySpikePenaltyMillis)
		return clampNonNegative(int64(base) + loss + r.adjacencyPenaltyLocked(adj, now))
	}
	return r.adjacencyCostLocked(adj, now) + int64(adj.jitterEWMA)
}

// bestDirectStreamAdjacencyLocked requires r.mu. With a transport it ranks
// only that transport; otherwise TCP adjacencies keep their priority, like
// bestDirectAdjacencyLocked.
func (r *Runtime) bestDirectStreamAdjacencyLocked(targetNodeID int64, transport TransportKind) *Adjacency {
	var best *Adjacency
	var bestScore int64
	now := time.Now()
	for key, candidates := range r.adjByRoute {
		if key.nodeID != targetNodeID || (transport != TransportUnspecified && key.transport != transport) {
			continue
		}
		for _, adj := range candidates {
			if adj == nil {
				continue
			}
			adj.mu.Lock()
			established := adj.established
			score := r.directStreamScoreLocked(adj, now)
			adj.mu.Unlock()
			if !established {
				continue
			}
			anyTransport := transport == TransportUnspecified
			preferTCP := anyTransport && best != nil && adj.Transport == TransportTCPMTLS && best.Transport != TransportTCPMTLS
			samePriority := best != nil && (!anyTransport || (adj.Transport == TransportTCPMTLS) == (best.Transport == TransportTCPMTLS))
			if best == nil || preferTCP || (samePriority && score < bestScore) {
				best = adj
				bestScore = score
			}
		}
	}
	return best
}

// bestAdjacency 从路由索引中选出到达指定下一跳节点的最优邻接关系。
//
// 选择策略：在已建立的（established）邻接候选中，选择 RTT_EWMA + Jitter_EWMA
// 评分数值最小的一个。如果同一节点通过同一传输类型有多个连接，
// 返回综合质量最好的那个。
func (r *Runtime) bestAdjacency(nextHopNodeID int64, transport TransportKind) *Adjacency {
	if nextHopNodeID <= 0 || transport == TransportUnspecified {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bestAdjacencyLocked(nextHopNodeID, transport)
}

func (r *Runtime) bestAdjacencyLocked(nextHopNodeID int64, transport TransportKind) *Adjacency {
	candidates := r.adjByRoute[routeAdjacencyKey{nodeID: nextHopNodeID, transport: transport}]
	var best *Adjacency
	var bestScore int64
	now := time.Now()
	for _, adj := range candidates {
		if adj == nil {
			continue
		}
		adj.mu.Lock()
		established := adj.established
		score := r.adjacencyCostLocked(adj, now) + int64(adj.jitterEWMA)
		adj.mu.Unlock()
		if !established {
			continue
		}
		if best == nil || score < bestScore {
			best = adj
			bestScore = score
		}
	}
	return best
}

// bestDirectAdjacency selects the best established physical adjacency to a
// target across all transports. It is used only by the point-to-point stream
// fast path, where the target itself must be the next hop.
func (r *Runtime) bestDirectAdjacency(targetNodeID int64) *Adjacency {
	if targetNodeID <= 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bestDirectAdjacencyLocked(targetNodeID)
}

// bestDirectAdjacencyLocked requires r.mu to be held.
func (r *Runtime) bestDirectAdjacencyLocked(targetNodeID int64) *Adjacency {
	var best *Adjacency
	var bestScore int64
	now := time.Now()
	for key, candidates := range r.adjByRoute {
		if key.nodeID != targetNodeID {
			continue
		}
		for _, adj := range candidates {
			if adj == nil {
				continue
			}
			adj.mu.Lock()
			established := adj.established
			score := r.adjacencyCostLocked(adj, now) + int64(adj.jitterEWMA)
			adj.mu.Unlock()
			if !established {
				continue
			}
			// Startup/legacy direct streams have no planner decision yet; keep
			// the same TCP-first policy as routes with a topology snapshot.
			preferTCP := best != nil && adj.Transport == TransportTCPMTLS && best.Transport != TransportTCPMTLS
			samePriority := best != nil && (adj.Transport == TransportTCPMTLS) == (best.Transport == TransportTCPMTLS)
			if best == nil || preferTCP || (samePriority && score < bestScore) {
				best = adj
				bestScore = score
			}
		}
	}
	return best
}

// directStreamAdjacency returns the adjacency pinned to this logical stream
// epoch. Resume and its Ack response may advance an existing affinity; all
// other frames must match the pinned epoch exactly.
func (r *Runtime) directStreamAdjacency(key directStreamAffinityKey, frame *StreamFrame) (*Adjacency, error) {
	var decision RouteDecision
	var directRoute bool
	if r.planner != nil {
		decision, directRoute = r.planner.Compute(r.store.Snapshot(), key.targetNodeID, TrafficPointToPointStream, TransportUnspecified)
		directRoute = directRoute && decision.NextHopNodeID == key.targetNodeID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrRuntimeClosed
	}

	entry, exists := r.directStreamAffinity[key]
	canAdvanceEpoch := frame.Kind == streamFrameKindResume || frame.Kind == streamFrameKindAck
	if exists && canAdvanceEpoch && frame.Epoch > entry.epoch {
		delete(r.directStreamAffinity, key)
		exists = false
	}
	if exists {
		if entry.epoch != frame.Epoch {
			return nil, fmt.Errorf("mesh: direct stream path epoch %d does not match affinity epoch %d: %w", frame.Epoch, entry.epoch, ErrNoRoute)
		}
		if entry.adj != nil {
			entry.adj.mu.Lock()
			established := entry.adj.established
			entry.adj.mu.Unlock()
			if !established {
				return nil, fmt.Errorf("mesh: direct stream affinity is no longer established: %w", ErrNoRoute)
			}
		}
		if r.directStreamMayReselect(frame.Kind) && entry.quiescent() {
			if better := r.cheaperDirectStreamAdjacencyLocked(entry.adj, key.targetNodeID, decision, directRoute); better != nil {
				entry.adj = better
			}
		}
		recordDirectStreamSend(&entry, frame)
		r.directStreamAffinity[key] = entry
		return entry.adj, nil
	}

	if len(r.directStreamAffinity) >= directStreamAffinityLimit {
		return nil, fmt.Errorf("mesh: direct stream affinity capacity reached: %w", ErrNoRoute)
	}
	entry = directStreamAffinityEntry{epoch: frame.Epoch, adj: r.selectDirectStreamAdjacencyLocked(key.targetNodeID, decision, directRoute)}
	if frame.Kind == streamFrameKindResume {
		// Data after Resume restarts at the resumed offset; earlier bytes are
		// either acknowledged or retransmitted in this epoch.
		entry.sentEnd, entry.ackedEnd = frame.Offset, frame.Offset
	}
	recordDirectStreamSend(&entry, frame)
	r.directStreamAffinity[key] = entry
	return entry.adj, nil
}

// selectDirectStreamAdjacencyLocked requires r.mu. A nil result keeps the
// stream on the forwarding path.
func (r *Runtime) selectDirectStreamAdjacencyLocked(targetNodeID int64, decision RouteDecision, directRoute bool) *Adjacency {
	if directRoute {
		if decision.OutboundTransport == TransportUnspecified {
			return nil
		}
		return r.bestDirectStreamAdjacencyLocked(targetNodeID, decision.OutboundTransport)
	}
	// A directly registered adjacency may precede its topology snapshot
	// during startup. Preserve the established direct path in that window.
	return r.bestDirectStreamAdjacencyLocked(targetNodeID, TransportUnspecified)
}

// directStreamMayReselect reports whether a frame of this kind may start on a
// new adjacency once the epoch is quiescent. Open and Resume define the pin;
// Close keeps it so the terminal frame follows the last data path.
func (r *Runtime) directStreamMayReselect(kind uint32) bool {
	return kind == streamFrameKindData || kind == streamFrameKindAck || kind == streamFrameKindOpenAck
}

// cheaperDirectStreamAdjacencyLocked requires r.mu. It returns a different
// established direct adjacency only when it clearly beats the current pin; a
// forwarding pin moves to any direct adjacency the planner now selects.
func (r *Runtime) cheaperDirectStreamAdjacencyLocked(current *Adjacency, targetNodeID int64, decision RouteDecision, directRoute bool) *Adjacency {
	candidate := r.selectDirectStreamAdjacencyLocked(targetNodeID, decision, directRoute)
	if candidate == nil || candidate == current {
		return nil
	}
	if current == nil {
		return candidate
	}
	now := time.Now()
	current.mu.Lock()
	currentScore := r.directStreamScoreLocked(current, now)
	current.mu.Unlock()
	candidate.mu.Lock()
	candidateScore := r.directStreamScoreLocked(candidate, now)
	candidate.mu.Unlock()
	margin := int64(directStreamReselectMarginMillis)
	if currentScore/5 > margin {
		margin = currentScore / 5
	}
	if candidateScore+margin >= currentScore {
		return nil
	}
	return candidate
}

func recordDirectStreamSend(entry *directStreamAffinityEntry, frame *StreamFrame) {
	switch frame.Kind {
	case streamFrameKindOpen:
		entry.awaitOpenAck = true
	case streamFrameKindResume:
		entry.awaitResume = true
	case streamFrameKindData:
		if end := frame.Offset + uint64(len(frame.Payload)); end > entry.sentEnd {
			entry.sentEnd = end
		}
	}
}

// observeInboundStreamFrame records the remote endpoint's acknowledgements of
// frames this node sent, which makes the stream eligible for reselection.
func (r *Runtime) observeInboundStreamFrame(sourceNodeID int64, frame *StreamFrame) {
	if frame == nil || len(frame.StreamId) != 16 || (frame.Kind != streamFrameKindOpenAck && frame.Kind != streamFrameKindAck) {
		return
	}
	key := directStreamAffinityKey{targetNodeID: sourceNodeID, streamID: string(frame.StreamId)}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.directStreamAffinity[key]
	if !ok || entry.epoch != frame.Epoch {
		return
	}
	if frame.Kind == streamFrameKindOpenAck {
		entry.awaitOpenAck = false
	} else {
		entry.awaitResume = false
		if frame.Offset > entry.ackedEnd {
			entry.ackedEnd = frame.Offset
		}
	}
	r.directStreamAffinity[key] = entry
}

func (r *Runtime) clearDirectStreamAffinity(key directStreamAffinityKey, epoch uint64) {
	r.mu.Lock()
	if entry, ok := r.directStreamAffinity[key]; ok && entry.epoch == epoch {
		delete(r.directStreamAffinity, key)
	}
	r.mu.Unlock()
}

// handleLocalForwardedPacket 是转发引擎传递到本节点数据包的处理入口。
// 根据流量类型决定处理方式：
//   - TransientInteractive：直接转发给 ForwardedPacketHandler（不解码 payload）。
//   - 其他类型：先解码 Envelope，然后优先调用 EnvelopeHandler；若为控制查询
//     且 EnvelopeHandler 未注册，则调用 QueryHandler。
func (r *Runtime) handleLocalForwardedPacket(ctx context.Context, packet *ForwardedPacket) error {
	if packet == nil {
		return nil
	}
	if packet.GetTransientPacket() == nil {
		envelope, err := r.codec.Decode(packet.Payload)
		if err != nil {
			return err
		}
		if frame := envelope.GetStreamFrame(); frame != nil {
			r.observeInboundStreamFrame(packet.SourceNodeId, frame)
		}
		if r.envelopeHandler != nil {
			return r.envelopeHandler(ctx, packet, envelope)
		}
		if packet.TrafficClass == TrafficControlQuery && r.queryHandler != nil {
			return r.queryHandler(ctx, packet, envelope)
		}
		return nil
	}
	if r.forwardedPacketHandler != nil {
		return r.forwardedPacketHandler(ctx, packet)
	}
	return nil
}

// LocalCapabilities 收集当前所有已注册适配器公布的能力描述信息。
// 每次调用都会克隆一份能力副本，以确保调用者不会影响运行时内部状态。
func (r *Runtime) LocalCapabilities() []*TransportCapability {
	caps := make([]*TransportCapability, 0, len(r.adapters))
	for _, adapter := range r.adapters {
		if adapter == nil {
			continue
		}
		capability := adapter.LocalCapabilities()
		if capability == nil {
			continue
		}
		caps = append(caps, CloneCapability(capability))
	}
	return caps
}

// Start 启动运行时：初始化适配器、启动接受循环和拨号循环、启动心跳检测
// 和拓扑发布协程。该方法保证最多被成功调用一次。
//
// 启动顺序：
//  1. 启动所有传输适配器（adapter.Start）。
//  2. 发布初始拓扑公告，使本节点信息在邻接关系建立前即可见。
//  3. 为每个适配器启动入站连接接受循环（acceptLoop）。
//  4. 为每个拨号种子启动出站连接循环（dialSeedLoop）。
//  5. 启动周期性拓扑发布循环（topologyPublishLoop）。
func (r *Runtime) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrRuntimeClosed
	}
	if r.started {
		r.mu.Unlock()
		return fmt.Errorf("mesh: runtime already started")
	}
	runCtx, cancel := context.WithCancel(ctx)
	r.ctx = runCtx
	r.cancel = cancel
	r.started = true
	adapters := append([]TransportAdapter(nil), r.adapters...)
	seedStarts := make([]struct {
		ctx  context.Context
		seed DialSeed
	}, 0, len(r.dialSeeds))
	for _, entry := range r.dialSeeds {
		if entry == nil || entry.cancel != nil {
			continue
		}
		seedCtx, seedCancel := context.WithCancel(runCtx)
		entry.cancel = seedCancel
		seedStarts = append(seedStarts, struct {
			ctx  context.Context
			seed DialSeed
		}{ctx: seedCtx, seed: entry.seed})
		r.wg.Add(1)
	}
	r.mu.Unlock()

	for _, adapter := range adapters {
		if adapter == nil {
			continue
		}
		if err := adapter.Start(runCtx); err != nil {
			cancel()
			for range seedStarts {
				r.wg.Done()
			}
			for _, candidate := range adapters {
				if closer, ok := candidate.(interface{ Close() error }); ok {
					_ = closer.Close()
				}
			}
			return fmt.Errorf("mesh: adapter %v start: %w", adapter.Kind(), err)
		}
	}

	// 在邻接关系建立前发布初始拓扑，使本地节点状态、能力和策略
	// 在快照中立即可见。
	r.publishLocalTopology(runCtx)

	for _, adapter := range adapters {
		if adapter == nil {
			continue
		}
		r.wg.Add(1)
		go r.acceptLoop(runCtx, adapter)
	}
	for _, start := range seedStarts {
		start := start
		go r.dialSeedLoop(start.ctx, start.seed)
	}
	r.wg.Add(1)
	go r.topologyPublishLoop(runCtx)
	return nil
}

// Close 关闭运行时并等待所有后台 goroutine（接受循环、拨号循环、
// 心跳检测、拓扑发布）退出。
//
// 关闭过程：
//  1. 设置 closed 标志，阻止新操作。
//  2. 取消根 Context，通知所有 goroutine 退出。
//  3. 关闭所有已建立的传输连接。
//  4. 等待 WaitGroup 计数器归零。
func (r *Runtime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	if r.done != nil {
		close(r.done)
	}
	cancel := r.cancel
	clear(r.directStreamAffinity)
	conns := make([]TransportConn, 0, len(r.adjByConn))
	for conn := range r.adjByConn {
		conns = append(conns, conn)
	}
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
	r.wg.Wait()
	for _, adapter := range r.adapters {
		if closer, ok := adapter.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
	}
	return nil
}

// Adjacencies 返回当前所有已建立邻接关系的快照列表。
// 快照是只读副本，修改不会影响运行时内部状态。
func (r *Runtime) Adjacencies() []AdjacencySnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]AdjacencySnapshot, 0, len(r.adjByConn))
	for _, adj := range r.adjByConn {
		out = append(out, adj.snapshot())
	}
	return out
}

// AdjacencySnapshot 是 Adjacency 状态的一份只读副本，
// 用于外部监控和调试，避免调用者直接访问运行时内部数据结构。
type AdjacencySnapshot struct {
	RemoteNodeID    int64         // 远程节点 ID
	Transport       TransportKind // 传输类型
	RemoteHint      string        // 远程连接提示
	Inbound         bool          // 是否为入站连接
	RTTMs           int64         // 当前 RTT 估计值（毫秒）
	JitterMs        int64         // 当前抖动估计值（毫秒）
	Samples         int           // 已采集的测量样本数
	ProbeIntervalMs int64         // 最近一次探测使用的发送周期；响应期限不因此延长。
	Established     bool          // 是否已建立
	TCP             *TCPInfo      // 底层 TCP 内核统计；取不到时为 nil
}

// snapshot 创建 Adjacency 状态的一份快照副本（带锁保护）。
func (a *Adjacency) snapshot() AdjacencySnapshot {
	var tcp *TCPInfo
	if provider, ok := a.Conn.(TCPInfoProvider); ok {
		if info, ok := provider.TCPInfo(); ok {
			tcp = &info
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return AdjacencySnapshot{
		TCP:             tcp,
		RemoteNodeID:    a.RemoteNodeID,
		Transport:       a.Transport,
		RemoteHint:      a.RemoteHint,
		Inbound:         a.Inbound,
		RTTMs:           int64(a.rttEWMA),
		JitterMs:        int64(a.jitterEWMA),
		Samples:         a.samples,
		ProbeIntervalMs: a.lastProbeInterval.Milliseconds(),
		Established:     a.established,
	}
}

// acceptLoop 从适配器的 Accept 通道接收入站连接。对每个接受的新连接，
// 启动一个独立的 handleConn goroutine 处理握手和后续通信。
func (r *Runtime) acceptLoop(ctx context.Context, adapter TransportAdapter) {
	defer r.wg.Done()
	accept := adapter.Accept()
	if accept == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case conn, ok := <-accept:
			if !ok {
				return
			}
			if conn == nil {
				continue
			}
			r.wg.Add(1)
			go r.handleConn(ctx, adapter.Kind(), conn, true)
		}
	}
}

// dialSeedLoop 周期性地尝试对指定种子进行出站拨号，直到上下文取消
// 或拨号成功。连接建立后由 runConn 管理生命周期；连接断开后继续重试。
// 连续失败在初始间隔和上限之间指数退避，并用抖动分散集群重连。
func (r *Runtime) dialSeedLoop(ctx context.Context, seed DialSeed) {
	defer r.wg.Done()
	if strings.TrimSpace(seed.Endpoint) == "" {
		return
	}
	backoff := r.dialRetryInterval
	for ctx.Err() == nil {
		adapter := r.adapterForKind(seed.Transport)
		if adapter == nil {
			return
		}
		conn, err := adapter.Dial(ctx, seed.Endpoint)
		if err == nil && conn != nil {
			if r.runConn(ctx, adapter.Kind(), conn, false) {
				backoff = r.dialRetryInterval
			}
		} else {
			r.recordDialFailure(seed.Transport)
		}
		delay := time.Duration(float64(backoff) * (0.8 + rand.Float64()*0.4))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, r.maxDialRetryInterval)
	}
}

// adapterForKind 按传输类型查找已注册的适配器。
// 线程安全：通过互斥锁保护访问。
func (r *Runtime) adapterForKind(kind TransportKind) TransportAdapter {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.adapterByKnd[kind]
}

// handleConn 是 acceptLoop 为每个入站连接启动的包装函数。
// 它调用 runConn 执行完整的握手和读取循环，完成后递减 WaitGroup 计数器。
func (r *Runtime) handleConn(ctx context.Context, kind TransportKind, conn TransportConn, inbound bool) {
	defer r.wg.Done()
	r.runConn(ctx, kind, conn, inbound)
}

// runConn 管理单条传输连接的生命周期，包含完整的握手流程：
//
//  1. 发送本地的 NodeHello 消息。
//  2. 读取并验证远程节点的 NodeHello 消息。
//  3. 注册邻接关系（registerAdjacency）。
//  4. 将远程节点信息写入拓扑存储。
//  5. 触发邻接观察者回调。
//  6. 递增生成号并广播拓扑更新。
//  7. 向新邻接节点重放缓存的拓扑信息。
//  8. 启动链路测量循环（linkMeasurementLoop）。
//  9. 进入读取循环（readLoop），处理该连接上的所有入站消息。
//
// 当读取循环退出（连接断开或上下文取消）时，执行清理：
//   - 调用 onAdjacencyLost 处理邻接丢失。
//   - 连接由 deferred conn.Close() 关闭。
func (r *Runtime) runConn(ctx context.Context, kind TransportKind, conn TransportConn, inbound bool) (established bool) {
	defer func() {
		_ = conn.Close()
	}()

	if err := r.sendHello(ctx, conn, kind); err != nil {
		return false
	}
	envelope, hello, raw, err := r.readHello(ctx, conn, kind)
	if err != nil {
		return false
	}
	if err := r.verifier.Verify(envelope, raw); err != nil {
		return false
	}
	if err := r.validateRemoteHello(hello, kind); err != nil {
		return false
	}
	if kind == TransportTCPMTLS {
		identity, ok := conn.(interface{ AuthenticatedNodeID() int64 })
		if !ok || identity.AuthenticatedNodeID() != hello.NodeId {
			return false
		}
	}
	adj := r.registerAdjacency(conn, kind, hello, inbound)
	if adj == nil {
		return false
	}
	defer r.onAdjacencyLost(adj)

	r.store.ApplyHello(adj.RemoteNodeID, adj.Hello)
	r.emitAdjacencyObservation(adj, true)
	r.bumpGenerationAndPublish(ctx)
	r.replayCachedTopology(ctx, adj)

	// 测量循环属于单条连接；退出读取后立即取消并等待，避免重连累积协程。
	measureCtx, cancelMeasure := context.WithCancel(ctx)
	measurementDone := make(chan struct{})
	r.wg.Add(1)
	go func() {
		defer close(measurementDone)
		r.linkMeasurementLoop(measureCtx, adj)
	}()
	defer func() {
		cancelMeasure()
		<-measurementDone
	}()

	r.readLoop(ctx, adj)
	return true
}

// sendHello 构造本地的 NodeHello 消息并通过指定连接发送。
// 使用 helloTimeout 控制发送超时。
func (r *Runtime) sendHello(ctx context.Context, conn TransportConn, kind TransportKind) error {
	hello := r.localHello(kind)
	envelope := &ClusterEnvelope{Body: &ClusterEnvelope_NodeHello{NodeHello: hello}}
	if err := r.sendEnvelopeCtx(ctx, conn, envelope, r.helloTimeout); err != nil {
		return err
	}
	return nil
}

// sendEnvelopeCtx 是发送 Envelope 的核心方法。它负责：
//  1. 使用 Codec 将 Envelope 编码为二进制。
//  2. 使用 Signer 对编码后的载荷进行签名。
//  3. 通过 TransportConn 发送结果数据。
//
// 如果连接实现了 ownedEnvelopeSender 接口，会调用 SendOwned
// 以避免不必要的内存拷贝。
func (r *Runtime) sendEnvelopeCtx(ctx context.Context, conn TransportConn, envelope *ClusterEnvelope, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	toEncode := envelope
	if conn.Transport() == TransportTCPMTLS && envelope.GetNodeHello() == nil && len(envelope.GetHmac()) > 0 {
		// A handler may reuse a decoded envelope. Omit its old signature without
		// mutating the caller's message or carrying redundant bytes over mTLS.
		toEncode = proto.Clone(envelope).(*ClusterEnvelope)
		toEncode.Hmac = nil
	}
	encoded, err := r.codec.Encode(toEncode)
	if err != nil {
		return err
	}
	signed := encoded
	if conn.Transport() != TransportTCPMTLS || envelope.GetNodeHello() != nil {
		signed, err = r.signer.Sign(envelope, encoded)
		if err != nil {
			return err
		}
	}
	sendCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var sendErr error
	if sender, ok := conn.(ownedEnvelopeSender); ok {
		sendErr = sender.SendOwned(sendCtx, signed)
	} else {
		sendErr = conn.Send(sendCtx, signed)
	}
	if sendErr == nil {
		r.recordWireTraffic(envelope, conn.Transport(), "tx", len(signed))
	}
	if sendErr == nil && !measurementEnvelope(envelope) {
		r.mu.Lock()
		if adj := r.adjByConn[conn]; adj != nil {
			adj.lastBusinessActivity.Store(time.Now().UnixNano())
		}
		r.mu.Unlock()
	}
	// Direct business frames need the same activity/failure accounting as
	// forwarded frames, so removing the wrapper cannot hide a degraded link.
	if !measurementEnvelope(envelope) && ctx.Err() == nil && !errors.Is(sendErr, context.Canceled) {
		r.recordAdjacencySendBytes(conn, len(signed), sendErr)
	}
	return sendErr
}

func (r *Runtime) recordAdjacencySend(conn TransportConn, sendErr error) {
	r.recordAdjacencySendBytes(conn, 0, sendErr)
}

func (r *Runtime) recordAdjacencySendBytes(conn TransportConn, n int, sendErr error) {
	r.mu.Lock()
	adj := r.adjByConn[conn]
	if adj == nil || r.closed {
		r.mu.Unlock()
		return
	}
	if sendErr == nil && n > 0 {
		adj.activity.Add(uint64(n))
	}
	adj.mu.Lock()
	previous := adj.sendFailures
	if sendErr == nil {
		adj.sendFailures = 0
	} else if adj.sendFailures < 4 {
		adj.sendFailures++
	}
	changed := previous != adj.sendFailures && (previous >= 2 || adj.sendFailures >= 2)
	adj.mu.Unlock()
	r.mu.Unlock()
	if changed {
		r.scheduleQualityPublish()
	}
}

func (r *Runtime) scheduleQualityPublish() {
	r.qualityDirty.Store(true)
	select {
	case r.qualitySignal <- struct{}{}:
	default:
	}
}

func (r *Runtime) publishQualityIfChanged(ctx context.Context) {
	if r.qualityDirty.Swap(false) {
		r.publishTopology(ctx, false, true)
	}
}

// readHello 从连接中读取一条消息，解码为 ClusterEnvelope，
// 并验证其是否为有效的 NodeHello 类型。
// 读取操作受 helloTimeout 超时限制。
func (r *Runtime) readHello(ctx context.Context, conn TransportConn, kind TransportKind) (*ClusterEnvelope, *NodeHello, []byte, error) {
	recvCtx, cancel := context.WithTimeout(ctx, r.helloTimeout)
	defer cancel()
	raw, err := conn.Receive(recvCtx)
	if err != nil {
		return nil, nil, nil, err
	}
	envelope, err := r.codec.Decode(raw)
	if err != nil {
		return nil, nil, nil, err
	}
	r.recordWireTraffic(envelope, kind, "rx", len(raw))
	body, ok := envelope.Body.(*ClusterEnvelope_NodeHello)
	if !ok || body.NodeHello == nil {
		return nil, nil, nil, ErrHelloRejected
	}
	return envelope, body.NodeHello, raw, nil
}

// localHello 构造本节点的 NodeHello 握手消息。
//
// 消息中包含：
//   - 本节点 ID 和协议版本。
//   - 传输能力列表：优先放置当前连接的传输类型对应的能力，再放置其他。
//   - 克隆的转发策略副本。
//   - 本地运行时纪元，用于检测节点重启。
func (r *Runtime) localHello(kind TransportKind) *NodeHello {
	caps := r.LocalCapabilities()
	ordered := make([]*TransportCapability, 0, len(caps))
	if self := r.adapterForKind(kind); self != nil {
		if capability := self.LocalCapabilities(); capability != nil {
			ordered = append(ordered, CloneCapability(capability))
		}
	}
	for _, capability := range caps {
		if capability == nil || capability.Transport == kind {
			continue
		}
		ordered = append(ordered, capability)
	}
	return &NodeHello{
		NodeId:                     r.localNodeID,
		ProtocolVersion:            ProtocolVersion,
		Transports:                 ordered,
		ForwardingPolicy:           ClonePolicy(r.policy),
		RuntimeEpoch:               r.localRuntimeEpoch,
		DirectConsensusSupported:   true,
		PresenceDigestSupported:    true,
		ConsensusBinaryV1Supported: true,
	}
}

// validateRemoteHello 验证远程节点的 Hello 握手消息是否有效。
// 验证条件：
//  1. Hello 消息不为空。
//  2. 远程节点 ID 为正整数且不等于本节点 ID（禁止自连接）。
//  3. 协议版本匹配。
//  4. 远程节点公布了当前连接所使用的传输能力。
//  5. 远程节点的转发策略可以成功归一化。
func (r *Runtime) validateRemoteHello(hello *NodeHello, kind TransportKind) error {
	if hello == nil {
		return ErrHelloRejected
	}
	if hello.NodeId <= 0 || hello.NodeId == r.localNodeID {
		return ErrHelloRejected
	}
	if hello.ProtocolVersion != ProtocolVersion {
		return ErrHelloRejected
	}
	if !helloAdvertisesTransport(hello, kind) {
		return ErrHelloRejected
	}
	if NormalizeForwardingPolicy(ClonePolicy(hello.ForwardingPolicy)) == nil {
		return ErrHelloRejected
	}
	return nil
}

// helloAdvertisesTransport 检查远程节点的 Hello 消息中是否包含
// 指定传输类型的能力声明。
func helloAdvertisesTransport(hello *NodeHello, kind TransportKind) bool {
	if kind == TransportUnspecified {
		return false
	}
	for _, capability := range hello.Transports {
		if capability != nil && capability.Transport == kind {
			return true
		}
	}
	return false
}

// registerAdjacency 在运行时中注册一条新的邻接关系。
//
// 它会将邻接关系添加到三个索引中：
//   - adjByConn: 按连接对象索引，用于快速查找和关闭时的清理。
//   - adjByKey: 按（节点ID+传输+hint）索引，用于同一对等节点的多连接管理。
//   - adjByRoute: 按（节点ID+传输）索引，用于路由选择。
//
// 如果运行时已关闭，返回 nil 且不注册。
func (r *Runtime) registerAdjacency(conn TransportConn, kind TransportKind, hello *NodeHello, inbound bool) *Adjacency {
	hint := ""
	if conn != nil {
		hint = strings.TrimSpace(conn.RemoteNodeHint())
	}
	adj := &Adjacency{
		RemoteNodeID:  hello.NodeId,
		Transport:     kind,
		RemoteHint:    hint,
		Hello:         hello,
		Conn:          conn,
		Inbound:       inbound,
		established:   true,
		inflightPings: make(map[uint64]time.Time),
	}
	key := adjacencyKey{nodeID: hello.NodeId, transport: kind, hint: hint}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.adjByConn[conn] = adj
	conns := r.adjByKey[key]
	if conns == nil {
		conns = make(map[TransportConn]*Adjacency)
		r.adjByKey[key] = conns
	}
	conns[conn] = adj
	routeKey := routeAdjacencyKey{nodeID: hello.NodeId, transport: kind}
	r.adjByRoute[routeKey] = append(r.adjByRoute[routeKey], adj)
	return adj
}

// onAdjacencyLost 处理邻接关系丢失的清理工作。
//
// 清理步骤：
//  1. 从所有邻接索引中移除该连接。
//  2. 为该链路生成一条墓碑记录（tombstone），标记为 established=false，
//     在下一次拓扑发布中通告相邻节点该连接已断开。
//  3. 标记邻接关系为未建立（established=false）。
//  4. 触发邻接观察者回调。
//  5. 连续两次 bumpGenerationAndPublish：
//     第一次发布携带墓碑记录，第二次发布彻底移除该链路。
func (r *Runtime) onAdjacencyLost(adj *Adjacency) {
	r.mu.Lock()
	if state := r.queryFallbacks[adj.RemoteNodeID]; state != nil && (state.native == adj || state.backup == adj) {
		delete(r.queryFallbacks, adj.RemoteNodeID)
	}
	if a, ok := r.adjByConn[adj.Conn]; ok && a == adj {
		delete(r.adjByConn, adj.Conn)
		key := adjacencyKey{nodeID: adj.RemoteNodeID, transport: adj.Transport, hint: adj.RemoteHint}
		if conns := r.adjByKey[key]; conns != nil {
			delete(conns, adj.Conn)
			if len(conns) == 0 {
				delete(r.adjByKey, key)
			}
		}
		r.removeAdjacencyFromRouteIndexLocked(adj)
	}
	// 为断开的链接生成墓碑记录，使下一次拓扑公告在链路完全消失前
	// 先通告一次断连事件。
	tombstone := &LinkAdvertisement{
		FromNodeId:  r.localNodeID,
		ToNodeId:    adj.RemoteNodeID,
		Transport:   adj.Transport,
		PathClass:   classifyPathClass(adj),
		Established: false,
	}
	if len(r.adjByRoute[routeAdjacencyKey{nodeID: adj.RemoteNodeID, transport: adj.Transport}]) == 0 {
		r.pendingTombstones = append(r.pendingTombstones, tombstone)
	}
	ctx := r.ctx
	r.mu.Unlock()
	adj.mu.Lock()
	adj.established = false
	clear(adj.inflightPings)
	adj.pingStarted = time.Time{}
	adj.probeDegraded = false
	adj.mu.Unlock()
	if ctx == nil {
		return
	}
	r.emitAdjacencyObservation(adj, false)
	// 第一次发布携带墓碑记录；第二次发布彻底移除该链路。
	r.bumpGenerationAndPublish(ctx)
	r.bumpGenerationAndPublish(ctx)
}

// emitAdjacencyObservation 通过 AdjacencyObserver 回调触发邻接状态
// 变化通知（建立或断开）。如果观察者未注册则静默跳过。
func (r *Runtime) emitAdjacencyObservation(adj *Adjacency, established bool) {
	if r == nil || r.adjacencyObserver == nil || adj == nil {
		return
	}
	r.adjacencyObserver(AdjacencyObservation{
		RemoteNodeID: adj.RemoteNodeID,
		Transport:    adj.Transport,
		RemoteHint:   adj.RemoteHint,
		Inbound:      adj.Inbound,
		Established:  established,
		Hello:        cloneNodeHello(adj.Hello),
	})
}

// cloneNodeHello 深度克隆一个 NodeHello 消息。
// 使用 protobuf 克隆确保所有嵌套字段都被正确复制。
func cloneNodeHello(hello *NodeHello) *NodeHello {
	if hello == nil {
		return nil
	}
	cloned, ok := proto.Clone(hello).(*NodeHello)
	if !ok {
		return nil
	}
	return cloned
}

// readLoop 从连接中持续读取入站消息，解码并验证后分发到
// dispatchEnvelope 处理。当连接断开或上下文取消时退出。
func (r *Runtime) readLoop(ctx context.Context, adj *Adjacency) {
	for {
		data, err := adj.Conn.Receive(ctx)
		if err != nil {
			return
		}
		adj.activity.Add(uint64(len(data)))
		envelope, err := r.codec.Decode(data)
		if err != nil {
			return
		}
		r.recordWireTraffic(envelope, adj.Transport, "rx", len(data))
		if adj.Transport != TransportTCPMTLS || envelope.GetNodeHello() != nil {
			if err := r.verifier.Verify(envelope, data); err != nil {
				return
			}
		}
		if !measurementEnvelope(envelope) {
			adj.lastBusinessActivity.Store(time.Now().UnixNano())
		}
		r.dispatchEnvelope(ctx, adj, envelope)
	}
}

// removeAdjacencyFromRouteIndexLocked 从 adjByRoute 路由索引中移除指定
// 的邻接关系。如果移除后某（节点ID+传输）键下没有候选连接了，删除该键。
// 调用方需持有 r.mu 锁。
func (r *Runtime) removeAdjacencyFromRouteIndexLocked(adj *Adjacency) {
	if r == nil || adj == nil {
		return
	}
	key := routeAdjacencyKey{nodeID: adj.RemoteNodeID, transport: adj.Transport}
	candidates := r.adjByRoute[key]
	if len(candidates) == 0 {
		return
	}
	filtered := candidates[:0]
	for _, candidate := range candidates {
		if candidate != nil && candidate != adj {
			filtered = append(filtered, candidate)
		}
	}
	if len(filtered) == 0 {
		delete(r.adjByRoute, key)
		return
	}
	r.adjByRoute[key] = filtered
}

// dispatchEnvelope 根据 Envelope 的 Body 类型将入站消息分派到
// 相应的处理函数：
//   - TimeSyncRequest: 时间同步请求处理
//   - TimeSyncResponse: 时间同步响应处理（更新链路 RTT/Jitter 测量值）
//   - TopologyUpdate: 拓扑更新处理（洪水广播扩散）
//   - ForwardedPacket: 转发数据包处理（送入转发引擎 HandleInbound）
//   - StreamFrame, ConsensusMessage: 已验证的直连信封（直接送入 EnvelopeHandler）
func (r *Runtime) dispatchEnvelope(ctx context.Context, adj *Adjacency, envelope *ClusterEnvelope) {
	switch body := envelope.Body.(type) {
	case *ClusterEnvelope_TimeSyncRequest:
		if body.TimeSyncRequest == nil {
			return
		}
		r.handleTimeSyncRequest(ctx, adj, body.TimeSyncRequest)
	case *ClusterEnvelope_TimeSyncResponse:
		if body.TimeSyncResponse == nil {
			return
		}
		r.handleTimeSyncResponse(adj, body.TimeSyncResponse)
	case *ClusterEnvelope_TopologyUpdate:
		if body.TopologyUpdate == nil {
			return
		}
		r.handleTopologyUpdate(ctx, adj, body.TopologyUpdate)
	case *ClusterEnvelope_ForwardedPacket:
		if body.ForwardedPacket == nil || r.engine == nil {
			return
		}
		body.ForwardedPacket.IngressTransport = adj.Transport
		_ = r.engine.HandleInbound(ctx, body.ForwardedPacket)
	case *ClusterEnvelope_StreamFrame:
		if body.StreamFrame == nil || adj == nil || r.envelopeHandler == nil {
			return
		}
		r.observeInboundStreamFrame(adj.RemoteNodeID, body.StreamFrame)
		_ = r.envelopeHandler(ctx, &ForwardedPacket{
			SourceNodeId:     adj.RemoteNodeID,
			TargetNodeId:     r.localNodeID,
			TrafficClass:     TrafficPointToPointStream,
			LastHopNodeId:    adj.RemoteNodeID,
			IngressTransport: adj.Transport,
		}, envelope)
	case *ClusterEnvelope_ConsensusMessage:
		if body.ConsensusMessage == nil || adj == nil || r.envelopeHandler == nil {
			return
		}
		_ = r.envelopeHandler(ctx, &ForwardedPacket{
			SourceNodeId:     adj.RemoteNodeID,
			TargetNodeId:     r.localNodeID,
			TrafficClass:     TrafficConsensus,
			LastHopNodeId:    adj.RemoteNodeID,
			IngressTransport: adj.Transport,
		}, envelope)
	case *ClusterEnvelope_QueryRequest, *ClusterEnvelope_QueryResponse,
		*ClusterEnvelope_ReplicationBatch, *ClusterEnvelope_PullRequest, *ClusterEnvelope_ReplicationAck,
		*ClusterEnvelope_SnapshotManifest, *ClusterEnvelope_SnapshotChunk,
		*ClusterEnvelope_MembershipUpdate, *ClusterEnvelope_PresenceUpdate, *ClusterEnvelope_ConnectivityRumor,
		*ClusterEnvelope_RouteDiagnostic:
		packet := &ForwardedPacket{
			SourceNodeId: adj.RemoteNodeID, TargetNodeId: r.localNodeID,
			TrafficClass: r.classifier.Classify(envelope), LastHopNodeId: adj.RemoteNodeID,
			IngressTransport: adj.Transport,
		}
		if r.envelopeHandler != nil {
			_ = r.envelopeHandler(ctx, packet, envelope)
		} else if (envelope.GetQueryRequest() != nil || envelope.GetQueryResponse() != nil) && r.queryHandler != nil {
			_ = r.queryHandler(ctx, packet, envelope)
		}
	default:
		// 其他 Envelope 类型由后续阶段的处理逻辑覆盖。
	}
}

// ---------------- 生成号管理 + 拓扑洪水广播 ----------------

// bumpGenerationAndPublish 递增本地生成号并发布拓扑更新。
//
// 生成号递增策略：
//  1. 当前值加 1。
//  2. 如果当前时间戳（毫秒）大于新值，则使用时间戳。
//     这确保了即使不同节点的生成号起始值不同，单调性仍然保持。
//
// 如果配置了 GenerationPersistence，会将新生成号持久化。
func (r *Runtime) bumpGenerationAndPublish(ctx context.Context) {
	r.publishTopology(ctx, true, false)
}

// topologyPublishLoop 合并普通质量采样，及时处理故障质量信号，并按
// topologyPublishPeriod 刷新完整公告，保证没有变化时也能修复拓扑视图。
func (r *Runtime) topologyPublishLoop(ctx context.Context) {
	defer r.wg.Done()
	ticker := time.NewTicker(r.topologyPublishPeriod)
	defer ticker.Stop()
	qualityTicker := time.NewTicker(r.qualityPublishPeriod)
	defer qualityTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.qualitySignal:
			r.publishQualityIfChanged(ctx)
		case <-qualityTicker.C:
			r.publishQualityIfChanged(ctx)
		case <-ticker.C:
			r.publishLocalTopology(ctx)
		}
	}
}

// publishLocalTopology 构建并广播本地的拓扑更新消息。
//
// 流程：
//  1. 构建本地拓扑更新（包括本节点链路、能力、策略和待处理的墓碑记录）。
//  2. 先将更新应用到本地拓扑存储，使快照立即反映最新状态。
//  3. 记录该生成号到 knownGeneration 和 seenFlood，避免后续对本节点自己的
//     更新进行循环处理。
//  4. 向所有当前已建立的邻接连接发送该拓扑更新 Envelope。
func (r *Runtime) publishLocalTopology(ctx context.Context) {
	r.publishTopology(ctx, false, false)
}

func (r *Runtime) publishTopology(ctx context.Context, force, qualityOnly bool) {
	// A generation identifies one immutable advertisement. Small metric drift
	// must preserve both its generation and the last published quality baseline.
	// Serialize preparation/persistence only; a slow peer must not hold this
	// lock while sending the advertisement to the other peers.
	r.topologyPublishMu.Lock()
	update := NormalizeTopologyUpdate(r.buildLocalTopologyUpdate())
	if update == nil {
		r.topologyPublishMu.Unlock()
		return
	}
	r.mu.Lock()
	previous := r.lastUpdate[r.localNodeID]
	if !force && previous != nil && !topologyQualityChanged(previous, update) {
		var peers []int64
		if !qualityOnly {
			seen := make(map[int64]bool)
			for _, adj := range r.adjByConn {
				if !seen[adj.RemoteNodeID] {
					seen[adj.RemoteNodeID] = true
					peers = append(peers, adj.RemoteNodeID)
				}
			}
		}
		r.mu.Unlock()
		r.topologyPublishMu.Unlock()
		for _, peer := range peers {
			r.queueTopologyFloodNode(peer, previous)
		}
		return
	}
	changed := force || previous == nil
	if previous != nil {
		update.Generation = previous.Generation
		changed = changed || !TopologyUpdatesEqual(previous, update)
	}
	if changed {
		r.generation++
		if ms := uint64(r.now().UnixMilli()); ms > r.generation {
			r.generation = ms
		}
		update.Generation = r.generation
	}
	persistence := r.persistence
	r.mu.Unlock()
	if changed && persistence != nil {
		_ = persistence.Store(update.Generation)
	}
	// 先本地应用，使 Snapshot 能即时反映最新的生成号。
	r.store.ApplyTopologyUpdate(update)

	r.mu.Lock()
	oldEpoch := r.knownRuntimeEpoch[update.OriginNodeId]
	oldGeneration := r.knownGeneration[update.OriginNodeId]
	if oldEpoch != update.RuntimeEpoch || oldGeneration != update.Generation {
		delete(r.seenFlood, floodKey{origin: update.OriginNodeId, runtimeEpoch: oldEpoch, generation: oldGeneration})
	}
	r.knownRuntimeEpoch[update.OriginNodeId] = update.RuntimeEpoch
	r.knownGeneration[update.OriginNodeId] = update.Generation
	r.seenFlood[floodKey{origin: update.OriginNodeId, runtimeEpoch: update.RuntimeEpoch, generation: update.Generation}] = struct{}{}
	r.lastUpdate[update.OriginNodeId] = update
	targets := make([]int64, 0, len(r.adjByConn))
	seenPeers := make(map[int64]bool)
	for _, adj := range r.adjByConn {
		if seenPeers[adj.RemoteNodeID] {
			continue
		}
		seenPeers[adj.RemoteNodeID] = true
		targets = append(targets, adj.RemoteNodeID)
	}
	r.mu.Unlock()
	r.topologyPublishMu.Unlock()

	for _, nodeID := range targets {
		r.queueTopologyFloodNode(nodeID, update)
	}
}

// buildLocalTopologyUpdate 构建本地拓扑更新消息。
//
// 消息中包含：
//   - 本节点 ID 和当前生成号。
//   - 所有当前已建立连接对应的 LinkAdvertisement。
//   - 所有待处理的墓碑记录（标记为 established=false），确保对等节点
//     至少收到一次断链通告。
//   - 克隆的转发策略和传输能力列表。
//
// 收集完成后清空 pendingTombstones。
func (r *Runtime) buildLocalTopologyUpdate() *TopologyUpdate {
	r.mu.Lock()
	gen := r.generation
	caps := r.LocalCapabilities()
	byRoute := make(map[routeAdjacencyKey]*LinkAdvertisement, len(r.adjByRoute))
	for _, adj := range r.adjByConn {
		link := r.buildLinkAdvertisementLocked(adj, true)
		key := routeAdjacencyKey{nodeID: adj.RemoteNodeID, transport: adj.Transport}
		old := byRoute[key]
		cost := uint64(link.CostMs) + uint64(link.JitterMs)
		if old == nil || cost < uint64(old.CostMs)+uint64(old.JitterMs) ||
			(cost == uint64(old.CostMs)+uint64(old.JitterMs) && (link.CostMs < old.CostMs ||
				(link.CostMs == old.CostMs && link.PathClass < old.PathClass))) {
			byRoute[key] = link
		}
	}
	// Only advertise a tombstone when the last connection on that route is
	// gone. Losing one parallel connection must not hide a healthy survivor.
	for _, tomb := range r.pendingTombstones {
		key := routeAdjacencyKey{nodeID: tomb.ToNodeId, transport: tomb.Transport}
		if byRoute[key] == nil {
			byRoute[key] = &LinkAdvertisement{
				FromNodeId: tomb.FromNodeId, ToNodeId: tomb.ToNodeId,
				Transport: tomb.Transport, PathClass: tomb.PathClass, Established: false,
			}
		}
	}
	links := make([]*LinkAdvertisement, 0, len(byRoute))
	for _, link := range byRoute {
		links = append(links, link)
	}
	r.pendingTombstones = nil
	r.mu.Unlock()
	return &TopologyUpdate{
		OriginNodeId:     r.localNodeID,
		Generation:       gen,
		RuntimeEpoch:     r.localRuntimeEpoch,
		Links:            links,
		ForwardingPolicy: ClonePolicy(r.policy),
		Transports:       caps,
	}
}

// buildLinkAdvertisementLocked 为指定的邻接关系构建链路公告。
// 使用当前的 RTT 和 Jitter 值作为链路成本指标。
func (r *Runtime) buildLinkAdvertisementLocked(adj *Adjacency, established bool) *LinkAdvertisement {
	adj.mu.Lock()
	cost := r.adjacencyCostLocked(adj, time.Now())
	jitter := int64(adj.jitterEWMA)
	adj.mu.Unlock()
	return &LinkAdvertisement{
		FromNodeId:  r.localNodeID,
		ToNodeId:    adj.RemoteNodeID,
		Transport:   adj.Transport,
		PathClass:   classifyPathClass(adj),
		CostMs:      uint32(clampNonNegative(cost)),
		JitterMs:    uint32(clampNonNegative(jitter)),
		Established: established,
	}
}

// clampNonNegative 将 int64 值裁剪到 uint32 非负范围 [0, MaxUint32]。
// 用于将链路成本指标安全地转换为 protobuf 中的 uint32 字段。
func clampNonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	if v > int64(^uint32(0)) {
		return int64(^uint32(0))
	}
	return v
}

// classifyPathClass 根据传输类型和远程提示判断链路的路径分类。
//   - WebSocket 和 ZeroMQ 始终归类为 PathClassDirect。
//   - libp2p 若远程提示表明是中继路径则归为 PathClassNativeRelay，
//     否则归为 PathClassDirect。
func classifyPathClass(adj *Adjacency) PathClass {
	switch adj.Transport {
	case TransportWebSocket, TransportZeroMQ, TransportTCPMTLS:
		return PathClassDirect
	case TransportLibP2P:
		if remoteHintSuggestsRelay(adj.RemoteHint) {
			return PathClassNativeRelay
		}
		return PathClassDirect
	default:
		return PathClassUnspecified
	}
}

// remoteHintSuggestsRelay 根据远程提示信息判断是否通过中继连接。
// 如果提示中包含 "/p2p-circuit" 或 "relay" 字样，则认为使用了中继。
func remoteHintSuggestsRelay(hint string) bool {
	if hint == "" {
		return false
	}
	lower := strings.ToLower(hint)
	return strings.Contains(lower, "/p2p-circuit") || strings.Contains(lower, "relay")
}

// handleTopologyUpdate 处理从远程节点接收到的拓扑更新消息。
//
// 处理逻辑（洪水广播协议）：
//  1. 通过 NormalizeTopologyUpdate 标准化更新（去除无效链接、排序等）。
//  2. 如果更新来源是本节点自己，忽略（已本地处理过）。
//  3. 使用 floodKey（来源节点 ID + 运行时纪元 + 生成号）去重。
//  4. 先比较运行时纪元，再比较同一纪元内生成号，防止旧进程覆盖新进程。
//  5. 记录处理过的更新，防止循环。
//  6. 将更新应用到本地拓扑存储。
//  7. 将更新广播给其他 peer，排除来源 peer 的全部连接及公告 origin。
func (r *Runtime) handleTopologyUpdate(ctx context.Context, ingress *Adjacency, update *TopologyUpdate) {
	update = NormalizeTopologyUpdate(update)
	if update == nil {
		return
	}
	if update.OriginNodeId == r.localNodeID {
		return
	}
	key := floodKey{origin: update.OriginNodeId, runtimeEpoch: update.RuntimeEpoch, generation: update.Generation}
	r.mu.Lock()
	if _, seen := r.seenFlood[key]; seen {
		r.mu.Unlock()
		return
	}
	knownEpoch := r.knownRuntimeEpoch[update.OriginNodeId]
	knownGeneration := r.knownGeneration[update.OriginNodeId]
	// 仅接受严格更新的 (runtime epoch, generation)，防止旧进程的高
	// generation 在节点重启后覆盖新进程公告。
	if compareTopologyVersion(update.RuntimeEpoch, update.Generation, knownEpoch, knownGeneration) <= 0 {
		r.mu.Unlock()
		return
	}
	if knownEpoch != 0 || knownGeneration != 0 {
		delete(r.seenFlood, floodKey{origin: update.OriginNodeId, runtimeEpoch: knownEpoch, generation: knownGeneration})
	}
	r.knownRuntimeEpoch[update.OriginNodeId] = update.RuntimeEpoch
	r.knownGeneration[update.OriginNodeId] = update.Generation
	r.seenFlood[key] = struct{}{}
	r.lastUpdate[update.OriginNodeId] = update
	targets := make([]int64, 0, len(r.adjByConn))
	originDirectPeers := make(map[int64]bool)
	hasTombstone := false
	for _, link := range update.Links {
		if !link.Established {
			hasTombstone = true
		} else {
			originDirectPeers[link.ToNodeId] = true
		}
	}
	seenPeers := make(map[int64]bool)
	for _, adj := range r.adjByConn {
		// Every transport carries the same origin/version. Echoing it over
		// another connection to the sender (or back to its origin) only burns
		// bandwidth: those nodes already possess this immutable advertisement.
		if adj.RemoteNodeID == update.OriginNodeId || (ingress != nil && adj.RemoteNodeID == ingress.RemoteNodeID) {
			continue
		}
		if !hasTombstone && originDirectPeers[adj.RemoteNodeID] {
			continue
		}
		if seenPeers[adj.RemoteNodeID] {
			continue
		}
		seenPeers[adj.RemoteNodeID] = true
		targets = append(targets, adj.RemoteNodeID)
	}
	r.mu.Unlock()
	r.store.ApplyTopologyUpdate(update)

	for _, nodeID := range targets {
		r.queueTopologyFloodNode(nodeID, update)
	}
}

// replayCachedTopology 向新建立的邻接连接发送所有已知的拓扑更新缓存，
// 但不包括该远程节点自己的更新。
//
// 这确保新连接的对等节点能快速获取完整的全局拓扑视图，而无需等待
// 各节点的定期发布，加速了拓扑收敛。
func (r *Runtime) replayCachedTopology(ctx context.Context, adj *Adjacency) {
	r.mu.Lock()
	updates := make([]*TopologyUpdate, 0, len(r.lastUpdate))
	for origin, update := range r.lastUpdate {
		if origin == adj.RemoteNodeID || update == nil {
			continue
		}
		updates = append(updates, update)
	}
	r.mu.Unlock()
	for _, update := range updates {
		// Replay shares the bounded per-peer mailbox. Reading must start even
		// when both ends have more cached updates than their write queues hold.
		r.queueTopologyFloodNode(adj.RemoteNodeID, update)
	}
}

// ---------------- 链路质量测量 ----------------

// linkMeasurementLoop 周期性地向邻接节点发送 Ping 请求以测量链路质量。
//
// 测量指标：
//   - RTT（往返时间）：使用 EWMA（指数加权移动平均）平滑，系数 alpha=0.2。
//   - Jitter（抖动）：RTT 偏差的 EWMA 估计。
//
// 当邻接关系不再活跃（adjacencyActive 返回 false）时退出循环。
func (r *Runtime) linkMeasurementLoop(ctx context.Context, adj *Adjacency) {
	defer r.wg.Done()
	if r.adjacencyActive(adj) {
		r.sendPing(ctx, adj)
	}
	ticker := time.NewTicker(r.pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !r.adjacencyActive(adj) {
			return
		}
		r.sendPing(ctx, adj)
	}
}

// adjacencyActive 检查指定的邻接关系是否仍在运行时中活跃。
// 通过在 adjByConn 中查找连接对象来判断。
func (r *Runtime) adjacencyActive(adj *Adjacency) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.adjByConn[adj.Conn]
	return ok
}

// sendPing 向邻接节点发送一个时间同步请求（TimeSyncRequest），
// 用于测量链路 RTT 和 Jitter。发送前记录 Ping ID 和发送时间戳到
// inlightPings 映射中，用于后续匹配响应和计算延迟。
func (r *Runtime) sendPing(ctx context.Context, adj *Adjacency) {
	id := r.pingID.Add(1)
	now := r.now().UnixMilli()
	monotonicNow := time.Now()
	interval := r.probeInterval(adj, monotonicNow)
	adj.mu.Lock()
	// 一次只保留一个探测。其他业务帧不能替代匹配的 TimeSyncResponse。
	if len(adj.inflightPings) > 0 {
		elapsed := time.Since(adj.pingStarted)
		deadlineExceeded := !adj.probeDeadline.IsZero() && !monotonicNow.Before(adj.probeDeadline)
		if elapsed < r.livenessTimeout && !deadlineExceeded {
			degraded := elapsed >= 3*r.pingInterval && !adj.probeDegraded
			if degraded {
				adj.probeDegraded = true
			}
			adj.mu.Unlock()
			if degraded {
				r.scheduleQualityPublish()
			}
			return
		}
		clear(adj.inflightPings)
		adj.mu.Unlock()
		_ = adj.Conn.Close() // 唤醒阻塞 Receive，走统一邻接丢失与拓扑回退流程。
		return
	}
	if interval > r.pingInterval && !adj.lastProbeSent.IsZero() && monotonicNow.Sub(adj.lastProbeSent) < interval {
		adj.mu.Unlock()
		return
	}
	adj.pingStarted = monotonicNow
	adj.lastProbeSent = monotonicNow
	adj.lastProbeInterval = interval
	adj.probeDeadline = monotonicNow.Add(r.livenessTimeout)
	if interval > r.pingInterval && !adj.lastProbeSuccess.IsZero() {
		adj.probeDeadline = adj.lastProbeSuccess.Add(r.livenessTimeout)
	}
	adj.probeDegraded = false
	adj.pingActivity = adj.activity.Load()
	adj.inflightPings[id] = time.Unix(0, now*int64(time.Millisecond))
	adj.mu.Unlock()
	envelope := &ClusterEnvelope{
		Body: &ClusterEnvelope_TimeSyncRequest{TimeSyncRequest: &TimeSyncRequest{
			RequestId:        id,
			ClientSendTimeMs: now,
		}},
	}
	if err := r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout); err != nil {
		adj.mu.Lock()
		delete(adj.inflightPings, id)
		adj.mu.Unlock()
		_ = adj.Conn.Close()
	}
}

// handleTimeSyncRequest 处理远程节点发来的时间同步请求。
//
// 接收时间在读取循环记录，发送时间在独立的有界响应任务中记录。
// 出站拥塞不能阻塞此连接后续的查询、DATA 或校时响应读取。
func (r *Runtime) handleTimeSyncRequest(ctx context.Context, adj *Adjacency, req *TimeSyncRequest) {
	nowMs := r.now().UnixMilli()
	r.queueTimeSyncReply(adj, &TimeSyncResponse{
		RequestId:           req.RequestId,
		ClientSendTimeMs:    req.ClientSendTimeMs,
		ServerReceiveTimeMs: nowMs,
	})
}

// handleTimeSyncResponse 处理远程节点返回的时间同步响应，更新链路的
// RTT 和 Jitter 的 EWMA 估计值。
//
// EWMA 更新公式（alpha = 0.2）：
//   - RTT_EWMA = (1-alpha) * RTT_EWMA + alpha * RTT
//   - Jitter_EWMA = (1-alpha) * Jitter_EWMA + alpha * |RTT - RTT_EWMA_prev|
//
// 普通采样由质量发布窗口对照上次公告判断是否广播；探测降级恢复立即
// 唤醒发布循环。采样与本机邻接评分不等待拓扑发布或持久化。
func (r *Runtime) handleTimeSyncResponse(adj *Adjacency, resp *TimeSyncResponse) {
	if resp == nil || resp.RequestId == 0 {
		return
	}
	receivedAt := r.now()
	clientReceiveMs := receivedAt.UnixMilli()
	adj.mu.Lock()
	start, ok := adj.inflightPings[resp.RequestId]
	adj.mu.Unlock()
	if !ok {
		return
	}
	// 校时信任必须使用本地记录的 T1，不能接受 peer 改写的回显时间。
	// 畸形响应不进入观测回调，也不刷新可信样本的新鲜度。
	if resp.ClientSendTimeMs != start.UnixMilli() || receivedAt.Before(start) ||
		resp.ServerReceiveTimeMs <= 0 || resp.ServerSendTimeMs < resp.ServerReceiveTimeMs {
		return
	}
	rtt := receivedAt.Sub(start).Milliseconds()
	if rtt < 0 {
		rtt = 0
	}
	// 两端毫秒截断最多造成 1ms 差异；用差值比较避免容差相加溢出。
	serverProcessingMs := resp.ServerSendTimeMs - resp.ServerReceiveTimeMs
	if serverProcessingMs > rtt && serverProcessingMs-rtt > 1 {
		return
	}
	adj.mu.Lock()
	if _, ok := adj.inflightPings[resp.RequestId]; !ok {
		adj.mu.Unlock()
		return
	}
	wasDegraded := adj.probeDegraded
	delete(adj.inflightPings, resp.RequestId)
	adj.probeDegraded = false
	adj.pingStarted = time.Time{}
	adj.lastProbeSuccess = time.Now()
	adj.probeDeadline = time.Time{}
	const alpha = 0.2
	if adj.samples == 0 {
		adj.rttEWMA = float64(rtt)
		adj.jitterEWMA = 0
	} else {
		diff := float64(rtt) - adj.rttEWMA
		if diff < 0 {
			diff = -diff
		}
		adj.jitterEWMA = (1-alpha)*adj.jitterEWMA + alpha*diff
		adj.rttEWMA = (1-alpha)*adj.rttEWMA + alpha*float64(rtt)
	}
	adj.samples++
	adj.observeMinRTTLocked(float64(rtt), time.Now())
	if adj.activity.Load()-adj.pingActivity <= adjacencyIdleProbeBytes {
		adj.observeIdleProbeLocked(float64(rtt))
	}
	jitter := int64(adj.jitterEWMA)
	adj.mu.Unlock()

	r.refreshControlQueryFallback(adj.RemoteNodeID, time.Now())
	if r.timeSyncObserver != nil {
		r.timeSyncObserver(TimeSyncObservation{
			RemoteNodeID:        adj.RemoteNodeID,
			Transport:           adj.Transport,
			RemoteHint:          adj.RemoteHint,
			RequestID:           resp.RequestId,
			ClientSendTimeMs:    resp.ClientSendTimeMs,
			ServerReceiveTimeMs: resp.ServerReceiveTimeMs,
			ServerSendTimeMs:    resp.ServerSendTimeMs,
			ClientReceiveTimeMs: clientReceiveMs,
			RTTMs:               rtt,
			JitterMs:            jitter,
		})
	}

	if wasDegraded {
		r.scheduleQualityPublish()
	} else {
		// Keep local routing measurements current, but batch ordinary metric
		// changes. Failure penalties and probe recovery still signal immediately.
		// Mark every valid sample so gradual drift is compared with the last
		// advertisement at the tick, rather than lost between adjacent samples.
		r.qualityDirty.Store(true)
	}
}

// runtimeContext 返回运行时的根 Context。
// 如果运行时已关闭或未启动（ctx 为 nil），回退到 context.Background()。
func (r *Runtime) runtimeContext() context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx == nil {
		return context.Background()
	}
	return r.ctx
}

// linkCostChangedMeaningfully 判断新的链路成本是否与之前发布的成本
// 有足够差异，值得产生新的拓扑生成号。
//
// 变更判定规则：
//  1. 如果前后相等，不触发。
//  2. 如果差值 >= 25ms（绝对阈值），触发。
//  3. 如果之前发布值为 0，新值 >= 2ms 时触发。
//  4. 否则，变化比例 >= 30% 时触发。
//
// 此函数防止 RTT 采样的小抖动导致拓扑广播的频繁波动。
func linkCostChangedMeaningfully(prev, next int64) bool {
	if prev == next {
		return false
	}
	diff := next - prev
	if diff < 0 {
		diff = -diff
	}
	if diff >= 25 {
		return true
	}
	if prev == 0 {
		return next >= 2
	}
	return diff*100/prev >= 30
}
