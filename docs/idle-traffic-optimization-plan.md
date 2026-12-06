# turntf 常驻空闲网络流量深度优化设计方案

## 1. 背景与目标

在公网多节点部署环境下（典型为 6 节点全互联或半互联、多路径 mTLS + WSS 邻接、5 个 KV Raft voter、启用 `turntf-web`，未启用 `libp2p` 与 `zeromq`），即使业务几乎空闲，集群仍持续产生数百 GB/月的常驻背景流量。

本方案面向 **允许全集群短暂停机统一升级** 的发布窗口，目标是在不牺牲链路故障收敛、数据最终一致性、时钟保护和业务延迟的前提下，将六节点集群的纯空闲常驻总流量压降 **90%–95%**（从数百 GB/月降至 ~15–25 GB/月级别，单节点均摊 ~2–4 GB/月）。

### 1.1 现状空转流量主要来源

1. **Raft 共识心跳（最大单项）**：`internal/kv/node.go` 直接使用 `raft.DefaultConfig()`（`HeartbeatTimeout = 1s`），Leader 平均每 `150ms` 向每个 Follower 发送空 `AppendEntries` 并接收响应；且 `SupportsConsensusBinaryV1` 仅信任直连握手，多跳 voter 会退回 JSON。
2. **高频链路探测与传输层冗余心跳**：主邻接默认两端各自每 `2s` 发送 `TimeSyncRequest`/`TimeSyncResponse`，空闲备用邻接每 `8s` 发送；WSS 连接另附每 `15s` 的 RFC 6455 Ping/Pong。
3. **拓扑 30s 伪变更泛洪与全互联重复转发**：`Runtime.publishLocalTopology` 每 `30s` 绕过 `topologyQualityChanged` 阈值，用 `TopologyUpdatesEqual` 做精确比对；公网上 RTT 漂移 1ms 就会递增 `generation` 引发全网泛洪，且全互联集群单次泛洪约 80% 的转发帧被对端 `seenFlood` 丢弃。
4. **Presence 多跳退化与 64s 强制全量轮转**：`SupportsPresenceDigest` 仅信任直连握手，多跳目标退化回每 `500ms` 轮转发送完整权威分片；同时即使全直连也每 `64s` 强制推送全套 16 个完整分片。
5. **Membership 每 5s 全量广播**：`discoveryLoop` 每 `5s` 对每个会话重复构造并发送全量 `MembershipUpdate`。
6. **反熵 `SnapshotDigest` 每 60s 无条件双边互发**，且异常持续不匹配时缺乏退避熔断。
7. **拨号重试无指数退避**：`dialSeedLoop` 对不可达端点每 `1s` 重试一次 TCP+TLS/WSS 握手。
8. **协议封装冗余与 HTTP 未压缩**：除 `StreamFrame` 与 `ConsensusMessage` 外，直连邻居的其他信封仍强制经 `ForwardedPacket` 二次编码封装；TCP mTLS 在 TLS 1.3 AEAD 之上仍每帧附加 34B 应用层 HMAC；HTTP API 未启用 gzip 压缩。

### 1.2 范围与约束

- **变更范围**：仅限 `turntf/` 服务端代码、配置示例与文档；**不修改** `proto/client.proto`、`ClientProtocolVersion` 及任何客户端 SDK 或 `turntf-web`。
- **零 `.proto` 线缆格式破坏**：本次所有优化均复用现有 `proto/mesh.proto`、`proto/cluster.proto`、`proto/raft_v1.proto` 定义，**无需修改 `.proto` 文件**。
- **停机升级边界**：通过升级集群协议版本 `mesh.ProtocolVersion` 从 `mesh-v1alpha3` 至 `mesh-v1alpha4`，拒绝与旧版本混跑，彻底消除历史滚动升级留下的退化回退路径。
- **拓扑与安全约束**：
  - 遵循封闭集群模型，保留管理员认证、节点证书校验与 `cluster.secret` 校验。
  - 不改变现有 mTLS/WSS 的入站/出站连接方向约束（如 `inbound_only` 语义）。
  - 保持时钟保护状态机默认窗口（`trusted_fresh_ms = 60000ms`）持续健康，不因探测降频触发误降级。
  - CP KV Raft 可接受约 **10s 级别**的故障切主时间。
- **Git 提交规范**：所有提交作者必须为 `tursom <tursom@foxmail.com>`。

---

## 2. 协议版本升级：`mesh-v1alpha3` → `mesh-v1alpha4`

在 `internal/mesh/types.go` 中将：

```go
const ProtocolVersion = "mesh-v1alpha4"
```

由于 `Runtime.validateRemoteHello` 严格校验 `hello.ProtocolVersion == ProtocolVersion`，全集群短暂停机统一升级至 `mesh-v1alpha4` 后，任何已建链节点及拓扑快照内可达节点均天然保证支持：

1. 全网（含多跳）在线状态摘要模式（`ONLINE_PRESENCE_UPDATE_MODE_DIGEST` / `REPAIR_REQUEST`）。
2. 全网（含多跳）共识二进制 v1 编码（`TFR\x01`）。
3. 直连邻接直接收发任意顶层 `ClusterEnvelope`（无需包裹 `ForwardedPacket`）。
4. 已完成 mTLS 证书认证及 `NodeHello` HMAC 校验的 `TransportTCPMTLS` 连接，后续数据帧可省略 34B 外层 `hmac` 字段。

> **注意**：现有测试 `internal/mesh/runtime_test.go`（检查 `ProtocolVersion == "mesh-v1alpha3"`）以及依赖混合版本回退的测试需同步更新（详见第 5 节）。

---

## 3. 分模块详细设计

### 模块 1：线缆级分型流量统计（观测先行）

当前 `meshForwardedBytes` 仅覆盖经过 `Engine` 转发的包，不包含直连 `Consensus`、`StreamFrame`、`TopologyUpdate`、`TimeSync` 及外层签名/编码字节。先补齐统计以提供精确的优化前后对照。

#### 3.1.1 采集点与数据结构

- **文件**：`internal/mesh/runtime.go`（可新增 `internal/mesh/runtime_wire_metrics.go`）
- 定义统计键：
  ```go
  type WireTrafficKey struct {
      EnvelopeType string        // 见下表
      Transport    TransportKind // tcp_mtls / websocket / zeromq / libp2p
      Direction    string        // "tx" / "rx"
  }

  type WireTrafficSample struct {
      EnvelopeType string
      Transport    TransportKind
      Direction    string
      Frames       uint64
      Bytes        uint64
  }
  ```
- `envelopeTypeLabel(envelope *ClusterEnvelope) string` 映射所有 oneof 类型：`node_hello`、`time_sync_request`、`time_sync_response`、`topology_update`、`query_request`、`query_response`、`forwarded_packet`、`replication_batch`、`pull_request`、`replication_ack`、`snapshot_manifest`、`snapshot_chunk`、`membership_update`、`presence_update`、`connectivity_rumor`、`consensus_message`、`stream_frame`、`route_diagnostic`、`unknown`。
- **埋点位置**：
  - 发送成功处：`sendEnvelopeCtx` 中在 `sendErr == nil` 时，用 `conn.Transport()` 和实际发送切片长度 `len(payloadToSend)` 累加 `tx` 的 `Frames` 和 `Bytes`。
  - 接收解码处：`readLoop` 与 `readHello` 在解码成功后，用 `adj.Transport`（或 `kind`）和 `len(data)` 累加 `rx` 的 `Frames` 和 `Bytes`。
  - 拨号失败统计：在 `dialSeedLoop` 拨号失败时按 `seed.Transport` 累加 `dialFailures` 原子计数，供排查不可达节点重试。
- 并发安全：使用独立的轻量 `wireMetricsMu sync.Mutex`（避免与 `r.mu` 争抢热路径锁），暴露 `Runtime.WireTrafficSnapshot() []WireTrafficSample` 与 `Runtime.DialFailuresSnapshot() map[TransportKind]uint64`。

#### 3.1.2 运维接口暴露

- **文件**：`internal/app/operations.go`、`internal/cluster/mesh_observability.go`、`internal/cluster/status.go`、`internal/api/operations.go`
- 在 `app.ClusterMeshMetrics` 新增：
  - `WireTraffic []ClusterMeshWireTrafficSample`（含 `envelope_type`、`transport`、`direction`、`frames`、`bytes`）
  - `DialFailures map[string]uint64`（可选）
- 在 `/metrics`（Prometheus 文本格式）导出：
  - `turntf_mesh_wire_frames_total{envelope_type="...",transport="...",direction="..."}`
  - `turntf_mesh_wire_bytes_total{envelope_type="...",transport="...",direction="..."}`
  - `turntf_mesh_dial_failures_total{transport="..."}`

---

### 模块 2：Raft 共识心跳降频与多跳二进制编码

#### 3.2.1 配置项开放与默认值

- **文件**：
  - `internal/kv/node.go`
  - `internal/cluster/config.go`、`internal/cluster/kv_config.go`、`internal/cluster/manager_kv.go`
  - `cmd/turntf/config.go`、`config.example.toml`

- 在 `kv.NodeOptions` 新增三个可选字段：
  ```go
  HeartbeatTimeout   time.Duration
  ElectionTimeout    time.Duration
  LeaderLeaseTimeout time.Duration
  ```
  - 在 `kv.NewNode` 中：`cfg := raft.DefaultConfig()`，仅当对应字段 `> 0` 时覆盖 `cfg.HeartbeatTimeout`、`cfg.ElectionTimeout`、`cfg.LeaderLeaseTimeout`。
  - **关键防坑**：保持 `kv.NewNode` 在零值时仍用 `raft.DefaultConfig()`（1s），避免现有 `internal/kv/*_test.go` 选主测试变慢或超时。

- 在 `cluster.KVConsensusConfig` 和 `cmd/turntf/config.go` 的 `kvConsensusFileConfig` 新增：
  ```toml
  [cluster.kv_consensus]
  heartbeat_timeout_ms = 6000
  election_timeout_ms = 6000
  leader_lease_timeout_ms = 3000
  ```
  - 默认常量（在 `cluster.Config.WithDefaults()` 中当 `KVConsensus.Enabled == true` 且字段为 `0` 时填充）：
    - `DefaultKVHeartbeatTimeoutMs = 6000`（Leader 心跳间隔 `randomTimeout(600ms)` 均值 900ms，比默认 150ms 降低 **6×**，单次超时选主约 6–12s）
    - `DefaultKVElectionTimeoutMs = 6000`
    - `DefaultKVLeaderLeaseTimeoutMs = 3000`
    - 注：线上若进一步容忍 10–20s 选主，可在 `config.toml` 直接调至 `8000 / 8000 / 4000` 或 `10000 / 10000 / 5000`（流量降 **8×–10×**）。
  - 校验规则（`internal/cluster/kv_config.go`）：
    - 合法范围：各超时需 `>= 100ms` 且 `<= 60000ms`。
    - 满足 `hashicorp/raft` 不变式：`ElectionTimeoutMs >= HeartbeatTimeoutMs`、`LeaderLeaseTimeoutMs <= HeartbeatTimeoutMs`。
  - **测试防坑**：检查 `internal/cluster/` 中启动了真实 KV Raft 的集成测试（如 `kv_consensus*test.go`），在测试夹具中显式将这三个超时设为较小值（例如 `500 / 500 / 250` 或 `1000 / 1000 / 500`），避免因为生产默认值改为 6s 导致测试等待过久或超时。

#### 3.2.2 放开多跳共识二进制编码

- **文件**：`internal/cluster/manager_kv.go`
- 当前 `kv.WithBinaryConsensus` 回调调用 `binding.Runtime().SupportsConsensusBinaryV1(target)`，对非直连多跳 voter 返回 `false` 导致退回 JSON。
- 升级到 `mesh-v1alpha4` 后，在 `manager_kv.go` 中改为：只要 `binding != nil && binding.Runtime() != nil` 即返回 `true`（所有 `mesh-v1alpha4` 节点均支持 `TFR\x01` 二进制编码及快照正文传输）。
- 保留 `internal/kv/transport_codec.go` 中 JSON 解码分支以防测试或工具调用，不破坏 `internal/kv` 单元测试。

---

### 模块 3：Mesh 链路探测自适应降频、WSS 心跳整合与拨号指数退避

#### 3.3.1 全邻接自适应探测周期

- **文件**：`internal/mesh/runtime.go`、`internal/mesh/runtime_standby_probe.go`
- 当前机制：`linkMeasurementLoop` 按 `r.pingInterval`（默认 `2s`）唤醒，`standbyProbeInterval` 仅对空闲备用连接放宽到 `4 × pingInterval`（`8s`），主连接永远每 `2s` 探测。
- 改造为统一的 `probeInterval(adj *Adjacency, now time.Time) time.Duration`：
  - 新增 `RuntimeOptions` 可选参数（并设置生产默认值）：
    - `PingInterval`：保持默认 `2 * time.Second`（用于建连初期、不稳定、故障恢复期快速采样）
    - `SteadyPrimaryProbeInterval`：默认 `min(5*pingInterval, livenessTimeout/6)`；在默认配置（`pingInterval=2s`, `livenessTimeout=90s`）下为 **`10 * time.Second`**
    - `SteadyStandbyProbeInterval`：默认 `min(15*pingInterval, livenessTimeout/3)`；在默认配置下为 **`30 * time.Second`**
    - `LivenessTimeout`：默认值从 `30 * time.Second` 调整为 **`90 * time.Second`**（确保 30s 备用探测周期至少有 3 次探活机会）
  - **主连接进入稳态（10s）条件**：
    - `adj.samples >= 8`
    - `adj.sendFailures == 0`
    - `!adj.probeDegraded`
    - `adj.jitterEWMA <= max(50, adj.rttEWMA/4)`
  - **备用连接进入稳态（30s）条件**：
    - 主连接健康（同现有 `healthy` 判定）
    - 备用连接自身满足上述稳态条件
    - 备用连接在最近 `steadyStandbyProbeInterval` 内无业务活动（`lastBusinessActivity`）
  - **退化即时恢复**：一旦发生发送失败（`sendFailures > 0`）、探测降级（`probeDegraded`）、抖动超限或备用连接出现业务流量，`probeInterval` 立即返回 `r.pingInterval`（`2s`）。
  - **探测截止时间与降级阈值注意**：
    - 在 `sendPing`（`runtime.go` L2369）与 `adjacencyPenaltyLocked`（`runtime.go` L951）中，判断在途探测超时降级使用的是 `3 * r.pingInterval`（6s）——保持此逻辑不变，因为单个在途 ping 发出后等待响应本身仍只需要几个 RTT，与发送间隔解耦。
    - `adj.probeDeadline`：在稳态降频发送时，仍使用 `monotonicNow.Add(r.livenessTimeout)` 或 `min(monotonicNow.Add(r.livenessTimeout), adj.lastProbeSuccess.Add(r.livenessTimeout))`，保证不延长失联上限。
  - **与时钟保护的兼容性**：`DefaultClockTrustedFreshMs = 60_000ms`（60s）。主连接每 10s 探测一次，每个新鲜窗口内仍有 6 次有效四时间戳样本，完全不会触发时钟状态降级。
  - **测试兼容性**：因为 `SteadyPrimaryProbeInterval` 和 `SteadyStandbyProbeInterval` 按 `pingInterval` 和 `livenessTimeout` 的比例推导（同时允许在 `RuntimeOptions` 显式覆盖），测试中注入小 `PingInterval`（如 `10ms`）和小 `LivenessTimeout`（如 `30ms`）时不会出现硬编码 10s/30s 导致测试卡死。

#### 3.3.2 WSS 传输层心跳整合

- **文件**：`internal/cluster/manager.go`、`internal/cluster/transport_websocket.go`
- 调整常量（`manager.go` L31–34）：
  - `pingInterval`：`15 * time.Second` → **`45 * time.Second`**
  - `readTimeout`：`45 * time.Second` → **`135 * time.Second`**
- 在 `transport_websocket.go` 的 `Receive()`（L151）成功读取到二进制消息后，调用 `_ = c.conn.SetReadDeadline(time.Now().Add(c.readTimeout))`（需把 `readTimeout` 保存到 `webSocketTransportConn` 结构体中），确保任何应用层数据或 `TimeSync` 收发都能续期读超时。
- 优化 `pingLoop()`：记录 `lastWriteOrRead atomic.Int64`（UnixNano）；每 `45s` 检查一次，若最近 `40s` 内已有收发活动则跳过发送 WS 协议层 Ping，仅在真正空闲时发 Ping 保活（避免被公网反代/CDN 60–100s 空闲超时断开）。

#### 3.3.3 `dialSeedLoop` 指数退避

- **文件**：`internal/mesh/runtime.go`（L1484–1504）
- 新增可配置上限 `MaxDialRetryInterval`（默认 `max(r.dialRetryInterval, 60*time.Second)`；当测试设置极小 `DialRetryInterval` 如 `< 200ms` 且未显式设上限时，可按 `min(60*time.Second, r.dialRetryInterval*8)` 限制上限，避免重连测试等待过久）。
- 在 `dialSeedLoop` 中维护当前退避 `backoff := r.dialRetryInterval`：
  - 若 `adapter.Dial` 成功，记录 `connectedAt := time.Now()` 并执行 `r.runConn(...)`。
  - 若 `runConn` 持续运行 `>= 30s`（或可认为该连接曾稳定建立过，例如由 `runConn` 返回 `established bool` 表示至少通过了 `NodeHello` 握手），则重置 `backoff = r.dialRetryInterval`。
  - 若 `Dial` 失败或未通过握手即断开，等待 `backoff`（附加 ±20% 随机抖动防止集群齐步重连），然后将 `backoff = min(backoff*2, maxBackoff)`。

---

### 模块 4：拓扑公告防伪变更与泛洪裁剪

#### 3.4.1 周期与阈值调优

- **文件**：`internal/mesh/runtime.go`、`internal/mesh/runtime_topology_quality.go`
- 调整默认参数：
  - `TopologyPublishPeriod`：`30 * time.Second` → **`300 * time.Second`**（5 分钟）
  - `qualityPublishPeriod`：`5 * time.Second` → **`30 * time.Second`**
  - `linkCostChangedMeaningfully`（`runtime.go` L2541）：
    - 绝对阈值 `diff >= 10` → **`diff >= 25`**（25ms）
    - 相对阈值 `diff*100/prev >= 25` → **`diff*100/prev >= 30`**（30%）
    - `prev == 0` 仍保持 `next >= 2`
    - 故障惩罚（`sendFailures >= 2`）与探测降级（`probeDegraded`）仍通过 `scheduleQualityPublish()` 绕过 `30s` 质量窗口立即发布，保证故障切换零延迟。

#### 3.4.2 消除 30s 周期刷新导致的“伪变更全网泛洪”

- **文件**：`internal/mesh/runtime.go`（`publishTopology`，L2055–2121）
- 当前问题：周期刷新调用 `publishTopology(ctx, false, false)`，绕过 `topologyQualityChanged` 过滤，使用 `TopologyUpdatesEqual` 逐字节对比。只要 RTT 漂移 1ms，`changed` 就变为 `true`，递增 `generation` 并全网泛洪；即使 `changed == false`，L2118 仍无条件向所有直连邻居重发一遍完整 `TopologyUpdate`。
- 改造逻辑：
  1. 当 `!force` 且 `previous != nil` 时，**统一先检查 `topologyQualityChanged(previous, update)`**（不再仅限于 `qualityOnly == true`）：
     - 若 `!topologyQualityChanged(previous, update)`：
       - 对于 `qualityOnly == true`（30s 质量窗口）：直接 `return`，零发送。
       - 对于 `qualityOnly == false`（5 分钟兜底周期刷新）：**不递增 `generation`**，不覆盖 `previous`（保留上次实际发布的版本，避免用未达阈值的微小漂移破坏基线），且**仅在确实需要向邻居重放时发 `previous`**（如果过去没有结构变化，5 分钟一次直连单跳重发 `previous` 不会引发二次泛洪，因为直连邻居在 `seenFlood` 中已见该 `(origin, epoch, generation)` 会直接忽略，或者干脆在 `previous != nil && !topologyQualityChanged` 时连发都跳过——新连接已有 `replayCachedTopology` 保证收敛）。
       - **推荐策略**：周期兜底刷新时若 `!topologyQualityChanged(previous, update)`，不递增 `generation` 且仅重发 `previous` 给直连邻居（用于极端丢包场景的单跳修复，5 分钟一次极低开销且绝不引发全网二次泛洪）。
  2. 当 `force == true`（结构性变化：邻接建立/断开、启动初始发布）或 `previous == nil` 或 `topologyQualityChanged(previous, update) == true` 时，照常递增 `generation`、持久化、应用本地存储并广播。

#### 3.4.3 全互联拓扑泛洪裁剪

- **文件**：`internal/mesh/runtime.go`（`handleTopologyUpdate`，L2244–2294）
- 现状：收到 `update` 后，向除 `OriginNodeId` 和 `ingress.RemoteNodeID` 之外的所有邻居转发。6 节点全互联下每次泛洪发 25 帧，其中 20 帧冗余。
- 优化规则：
  - 判断是否为**包含断链墓碑的更新**：检查 `update.Links` 是否存在 `Established == false` 的条目。
  - 若**不含断链墓碑**（普通质量更新或常规刷新）：
    - 在转发循环前，从本节点已缓存的 `r.lastUpdate[update.OriginNodeId]`（即刚刚应用的这份最新 `update` 本身！）构建集合 `originDirectPeers`：所有满足 `link.Established == true` 的 `link.ToNodeId`。
    - 遍历本节点直连邻居 `peerID` 时，如果 `peerID` 在 `originDirectPeers` 中，**跳过向 `peerID` 转发**——因为 `origin` 刚在本次更新中明确声明它与 `peerID` 有已建立直连，会直接把这份 `update` 发给 `peerID`。
  - 若**包含断链墓碑**，或 `peerID` 不在 `originDirectPeers` 中（例如多跳节点、`inbound_only` 节点对另一未直连节点），则**照常转发**。
  - **安全性分析**：
    - 若 `origin → peerID` 实际正常：`peerID` 必定从 `origin` 直接收到，节省了来自其他 `N-2` 个邻居的全部重复转发（6 节点全互联单次泛洪从 25 帧降至 5 帧，降 **80%**）。
    - 若 `origin → peerID` 刚发生静默半开故障尚未被 `origin` 察觉：最多一个 `livenessTimeout` 后 `origin` 检测到断链并发布带墓碑的 `TopologyUpdate`，此时会走全量转发立即同步全网。

---

### 模块 5：成员发现 `MembershipUpdate` 改事件驱动

- **文件**：`internal/cluster/manager.go`、`internal/cluster/discovery.go`、`internal/cluster/mesh_runtime.go`
- 调整常量：`membershipUpdateInterval` 从 `5 * time.Second` 改为 **`300 * time.Second`**（5 分钟，远小于 `discoveryCandidateTTL = 10 * time.Minute`）。
- 变更触发机制：
  - 在 `Manager` 中新增 `membershipWake chan struct{}`（容量 1）。
  - 在 `discoveryLoop()` 中监听 `m.membershipWake`（配合短去抖窗口如 `1 * time.Second` 合并突发邻接变化）和 `300s` 保底 ticker。
  - 在 `observeMeshAdjacency`（仅当 `observation.Established == true` 或发现状态变化时）调用 `m.wakeMembershipLoop()`，确保新节点加入时 1 秒内扩散成员信息，稳态下每 5 分钟仅保底 1 次。
- 修复 `broadcastMembershipUpdate()`（`discovery.go` L578–612）：
  - 在循环外只调用**一次** `envelope := m.buildMembershipEnvelope()`（而非每个 session 调一次递增 generation）。
  - `membershipSessions()` 按 `peerID` 去重（每个远端节点只发 1 份，优先选择 `peer.active`）。

---

### 模块 6：在线状态 Presence 全网摘要化与移除 64s 强制全量

- **文件**：`internal/cluster/online_sessions.go`、`internal/cluster/online_presence_digest.go`
- 常量调整：
  - `onlinePresenceDigestInterval = 60 * time.Second`（替代原来的 8s 摘要 + 500ms 分片轮转）。
  - 保留 `onlinePresenceDeltaFlushInterval = 50 * time.Millisecond`（用户上下线依然保持 50ms 实时增量同步）。
- 逻辑改造：
  1. 在 `presenceLoop()` 中，将原 `500ms` 的 `repairTicker` 替换为 **`60s` 的 `digestTicker`**（不仅大幅减少网络发包，还彻底消除每 500ms 一次的空转唤醒和 `snapshotPresenceShardLocked` CPU 分配）。
  2. 每次 `digestTicker` 触发时，调用 `m.broadcastPresenceDigest()`：
     - 持有 `m.mu` 仅计算一次本节点 `stateDigest := m.presenceDigestLocked(m.cfg.NodeID)`，构造一次 `ONLINE_PRESENCE_UPDATE_MODE_DIGEST` 消息。
     - 遍历拓扑快照中的所有已知远端节点 `nodeID`（**包括多跳节点**），直接发送该 `DIGEST`——不再调用 `SupportsPresenceDigest` 做直连限制，也不再执行每 64s 强制发送 16 个完整 `AUTHORITATIVE_SHARD` 的旧逻辑。
  3. 远端收到 `DIGEST` 后沿用现有 `handlePresenceControl` 逻辑：比对本地缓存的 `presenceDigestLocked(originNodeID)`，一致则静默忽略；不一致则回复 `REPAIR_REQUEST`，源节点通过 `startFullPresenceRepair` 异步补发 16 个权威分片。
  4. **优化空分片修复**：在 `startFullPresenceRepair` 中保持发送 16 个分片以确保清空远端陈旧残留，但只在确实发生 `DIGEST` 不一致时才会触发（稳态空闲下触发次数为 0）。
  5. **连接建立 / 怀疑自证**：`observeMeshAdjacency` 建立新连接时的 `broadcastOnlinePresence()` 可改为立即向该新建连节点（或全网）发一次 `DIGEST`（如果对端缺状态会自动触发 `REPAIR_REQUEST`），避免每次连接闪断都向全网广播权威分片。

---

### 模块 7：反熵 `SnapshotDigest` 变更驱动与防循环熔断

- **文件**：`internal/cluster/manager.go`、`internal/cluster/manager_lifecycle.go`、`internal/cluster/snapshot.go`
- 调整常量：`antiEntropyInterval` 从 `60 * time.Second` 改为 **`600 * time.Second`**（10 分钟）。
- **单向周期核对**：
  - 在 `meshReplicationLoop`（`manager_lifecycle.go` L422–426）的 `antiEntropyTicker` 分支中，仅对满足 `m.cfg.NodeID < sess.peerID` 的 peer 触发周期性摘要核对（避免 A→B 和 B→A 每轮重复交换完全对称的 10 个分区 SHA-256 哈希）。
  - 注意：追赶完成（`handleEventBatch` L274/L391）和快照修复后（`handleSnapshotChunk` L321）的即时 `markSnapshotDigestDirty` 保持双向不受限制。
- **无变更跳过**：
  - 在 `peerState` 增加字段：`lastCleanSnapshotSeq int64`、`lastCleanSnapshotAt time.Time`。
  - 在 `handleSnapshotDigest` 中，若所有对比分区均完全匹配（未发起任何 `requestSnapshotPartition`），记录当前本地 `LastEventSequence` 与当前时间到该 peer 的 `lastCleanSnapshotSeq` / `lastCleanSnapshotAt`。
  - 在周期 `antiEntropyTicker` 触发时，若 `lastEventSeq == peer.lastCleanSnapshotSeq` 且距 `lastCleanSnapshotAt` 不足 `1 * time.Hour`（超级兜底周期），跳过标记脏。
- **异常循环熔断保护**：
  - 在 `session` 的 `snapshotRequestState` 之外，按 `(peerID, partition)` 记录连续修复后仍不匹配的次数（例如短时间内对同一分区已成功应用 `SnapshotChunk` 但紧接着的下一次摘要仍报告不匹配）。
  - 连续发生 `>= 3` 次时，输出明确的 `Warn` 日志（含 `peer_id`、`partition`、`local_rows`、`remote_rows`、`local_hash_prefix`、`remote_hash_prefix`），并对该分区的自动请求施加指数退避（如 `1m → 2m → 5m → 15m → 30m`），直到本地或远端事件推进或手动修复，彻底杜绝损坏/窗口差异分区每分钟重传数十 MB 的流量黑洞。

---

### 模块 8：传输层瘦身与 HTTP Gzip 压缩

#### 3.8.1 全类型直连快路径（跳过 `ForwardedPacket` 包装）

- **文件**：`internal/mesh/runtime.go`、`internal/mesh/runtime_query_response.go`
- 现状：`RouteEnvelope`（`runtime.go` L807–840）仅对 `TrafficPointToPointStream` 和 `TrafficConsensus` 走直连裸发；其余类型即使直连目标节点，也要先编码内层 `ClusterEnvelope`，再包进 `ForwardedPacket.Payload` 做二次编码（每帧多 40–60B 头）。
- 改造方案：
  1. 在 `RouteEnvelope` 中，对非 `TrafficPointToPointStream`、非 `TrafficConsensus` 的其他信封：
     - **例外保留**：若 `len(traceIDsForEnvelope(envelope)) > 0`（显式请求消息轨迹追踪的复制批次），仍走 `ForwardedPacket` 路径以完整保留逐跳 `trace` 观测；若不需要 trace，则检查直连快路径。
     - 调用 `decision, ok := r.DescribeRoute(targetNodeID, trafficClass)`（或使用 `r.planner.Compute`）。
     - 若 `ok && decision.NextHopNodeID == targetNodeID`，通过 `r.bestAdjacency(targetNodeID, decision.OutboundTransport)` 找到健康直连邻接 `adj`，直接调用 `r.sendEnvelopeCtx(ctx, adj.Conn, envelope, r.helloTimeout)` 发送顶层 `ClusterEnvelope`！
     - 若未找到直连路由或需要多跳转发，则照旧编码为 `ForwardedPacket` 进入 `r.engine.Forward`。
  2. 在 `RouteQueryResponse`（`internal/mesh/runtime_query_response.go`）中，若目标节点直连且通过 `controlQueryFallback` 或 `planner` 选出直连邻接，同样优先走裸发 `ClusterEnvelope_QueryResponse`，避免 `QueryResponse` 被二次封装。
  3. 在 `dispatchEnvelope`（`runtime.go` L1956–2005）中补全所有支持直连的 `ClusterEnvelope` body 分支：
     - `ClusterEnvelope_QueryRequest`、`ClusterEnvelope_QueryResponse`
     - `ClusterEnvelope_ReplicationBatch`、`ClusterEnvelope_PullRequest`、`ClusterEnvelope_ReplicationAck`
     - `ClusterEnvelope_SnapshotManifest`、`ClusterEnvelope_SnapshotChunk`
     - `ClusterEnvelope_MembershipUpdate`、`ClusterEnvelope_PresenceUpdate`、`ClusterEnvelope_ConnectivityRumor`
     - 统一构造合成元数据包：
       ```go
       synthetic := &ForwardedPacket{
           SourceNodeId:     adj.RemoteNodeID,
           TargetNodeId:     r.localNodeID,
           TrafficClass:     r.classifier.Classify(envelope),
           LastHopNodeId:    adj.RemoteNodeID,
           IngressTransport: adj.Transport,
       }
       ```
     - 若 `r.envelopeHandler != nil` 则交 `r.envelopeHandler(ctx, synthetic, envelope)`；否则若为 Query 且 `r.queryHandler != nil` 交 `r.queryHandler(ctx, synthetic, envelope)`。
  - **注意**：对 `ReplicationBatch`、`MembershipUpdate`、`PresenceUpdate`、`ReplicationAck`、`PullRequest` 等，接收端（`internal/cluster/mesh_data_plane.go`）只依赖 `packet.SourceNodeId`，合成包已准确填充 `adj.RemoteNodeID`，业务层无需修改。

#### 3.8.2 TCP mTLS 连接建连后省略 34B 应用层 HMAC

- **文件**：`internal/mesh/runtime.go`
- **设计原则**：不修改 `EnvelopeSigner` / `EnvelopeVerifier` 接口签名（避免改动所有现有测试的 fake signer/verifier），由 `Runtime` 按连接传输类型与阶段决定是否跳过签验：
  1. **`NodeHello` 握手阶段**：**所有传输类型（包括 TCP mTLS）继续执行 `signer.Sign` 和 `verifier.Verify`**。这样既验证了 X.509 mTLS 双向证书的 `AuthenticatedNodeID()`，又验证了共享密钥 `cluster.secret`，安全边界零降级。
  2. **握手完成后的已建立 TCP mTLS 邻接**：
     - 发送侧（`sendEnvelopeCtx`）：当 `conn.Transport() == TransportTCPMTLS` 且 `envelope.GetNodeHello() == nil` 时，跳过 `r.signer.Sign(envelope, encoded)`，直接发送 `encoded`（每帧立省 34B HMAC 及一次 SHA-256 计算）。
     - 接收侧（`readLoop`）：当 `adj.Transport == TransportTCPMTLS` 时，跳过 `r.verifier.Verify(envelope, data)`（TLS 1.3 AEAD 已提供逐帧认证与完整性校验；若对端发了非空 HMAC 也不报错，保持解码幂等）。
     - `TransportWebSocket`、`TransportZeroMQ`、`TransportLibP2P` 仍对每一帧执行完整的 `Sign` / `Verify`。
  - **防坑检查**：确保 `sendHello` 和 `readHello` 始终执行 `Sign` / `Verify`；检查 `internal/cluster/transport_tcp_mtls_test.go`、`internal/mesh/runtime_test.go` 中是否有针对 mTLS 连接注入错误 HMAC 期望拒绝的用例，如有则区分握手帧与业务帧或同步更新测试说明。

#### 3.8.3 HTTP API 透明 Gzip 响应压缩中间件

- **文件**：新增 `internal/api/http_gzip.go`，修改 `internal/api/http.go`（`Handler()`）
- 实现标准轻量的 gzip 包装中间件：
  - 使用 `sync.Pool` 复用 `*gzip.Writer`（使用 `gzip.BestSpeed` 或 `gzip.DefaultCompression`，推荐 `gzip.DefaultCompression` 或 level 4，对 JSON `/ops/status`、`/metrics` 压缩率可达 80%–90%）。
  - **严格跳过以下请求（防踩坑：绝不能破坏 `http.Hijacker` 和 `http.Flusher`）**：
    - `r.Header.Get("Accept-Encoding")` 不包含 `gzip`
    - `r.Method == http.MethodHead || r.Method == http.MethodOptions`
    - 存在 `Upgrade` 头（WebSocket）或路径前缀/匹配为 `/ws/client`、`/ws/realtime`、`/internal/cluster/ws`
    - SSE 监听路径（包含 `/watch`）或 `Accept` 头含 `text/event-stream`
  - **响应条件**：
    - 缓冲前 `512` 字节（或整响应体）：若状态码为 `1xx`、`204`、`304`，或已存在 `Content-Encoding`，或响应体 `< 512B`，或 `Content-Type` 不属于可压缩文本/JSON（`application/json`、`text/plain`、`text/`、`application/javascript` 等），则直接透传原文。
    - 满足压缩条件时，设置 `Content-Encoding: gzip`、`Vary: Accept-Encoding`，删除原 `Content-Length`，流式写入 gzip 并确保 `Close()` 刷出尾部。
  - **收益**：`turntf-web` 持续轮询的 `/ops/status`、`/ops/nodes/{id}/status`、`/metrics`、`/nodes/{node_id}/users/{user_id}/messages`、`/users`、`/events` 均自动享受到 **75%–90%** 的流量缩减，无需修改前端或 Express 代理代码。

---

## 4. 受影响文件清单

| 模块 | 文件路径（均位于 `turntf/` 下） | 改动摘要 |
| --- | --- | --- |
| 协议版本 | `internal/mesh/types.go` | `ProtocolVersion` 升级为 `"mesh-v1alpha4"` |
| 线缆流量观测 | `internal/mesh/runtime_wire_metrics.go`（新增）<br>`internal/mesh/runtime.go`<br>`internal/app/operations.go`<br>`internal/cluster/mesh_observability.go`<br>`internal/cluster/status.go`<br>`internal/api/operations.go` | 按 `(envelope_type, transport, direction)` 统计编码帧数/字节数及拨号失败计数，接入 `/ops/status` 与 `/metrics` |
| Raft 超时与编码 | `internal/kv/node.go`<br>`internal/cluster/config.go`<br>`internal/cluster/kv_config.go`<br>`internal/cluster/manager_kv.go`<br>`cmd/turntf/config.go`<br>`config.example.toml` | 开放 `heartbeat_timeout_ms`、`election_timeout_ms`、`leader_lease_timeout_ms`（默认 `6000/6000/3000`）；全网 voter 默认启用二进制 v1 |
| 探测、WS 与退避 | `internal/mesh/runtime.go`<br>`internal/mesh/runtime_standby_probe.go`<br>`internal/cluster/manager.go`<br>`internal/cluster/transport_websocket.go` | 主连接稳态 10s、备用 30s、`livenessTimeout` 90s；WS Ping 45s + 数据帧续期；`dialSeedLoop` 指数退避至 60s |
| 拓扑优化 | `internal/mesh/runtime.go` | `TopologyPublishPeriod` 300s、`qualityPublishPeriod` 30s、成本阈值 25ms/30%；周期刷新套用质量阈值；全互联泛洪裁剪 |
| 成员发现 | `internal/cluster/manager.go`<br>`internal/cluster/discovery.go`<br>`internal/cluster/mesh_runtime.go` | `membershipUpdateInterval` 300s + 变更唤醒去抖；整轮单次构造并按 `peerID` 去重 |
| 在线状态 | `internal/cluster/online_sessions.go`<br>`internal/cluster/online_presence_digest.go` | 移除 500ms 轮转与 64s 强制全量，全网（含多跳）60s 摘要校验 + 按需修复 |
| 反熵快照 | `internal/cluster/manager.go`<br>`internal/cluster/manager_lifecycle.go`<br>`internal/cluster/snapshot.go` | `antiEntropyInterval` 600s、单向发起、无变更跳过、连续不匹配退避熔断 |
| 直连去壳与省 HMAC | `internal/mesh/runtime.go`<br>`internal/mesh/runtime_query_response.go` | 全类型直连裸发顶层 `ClusterEnvelope`；TCP mTLS 完成 `NodeHello` 后省略 34B HMAC |
| HTTP 压缩 | `internal/api/http_gzip.go`（新增）<br>`internal/api/http.go` | `Handler()` 增加安全跳过 WS/SSE 的 gzip 响应压缩中间件 |

---

## 5. 推荐实施步骤与测试验收计划

建议拆分为 **4 个逻辑清晰、独立可测的提交** 逐步落地，每步均保持 `go test ./...` 全绿：

### 步骤 1：线缆级流量观测
- 完成模块 1，新增单元测试验证 `tx`/`rx` 各信封类型计数与 `/metrics`、`/ops/status` 字段输出。

### 步骤 2：Raft 超时配置 + 拨号退避 + HTTP Gzip
- 完成模块 2（先保留 `mesh-v1alpha3`）、模块 3.3.3 和模块 8.3。
- 新增单测：
  - `kv_config` 配置默认值、边界校验（`ElectionTimeout < HeartbeatTimeout` / `LeaderLeaseTimeout > HeartbeatTimeout` 报错）。
  - `dialSeedLoop` 连续失败指数退避、建连稳定后重置退避。
  - HTTP gzip：验证 `/ops/status`、`/metrics` 压缩返回 `Content-Encoding: gzip` 且解压内容完整；验证小响应不压缩；验证 `/ws/client`、`/ws/realtime`、`/internal/cluster/ws` WebSocket 升级正常；验证 `/kv/{db}/watch` SSE `http.Flusher` 正常工作。

### 步骤 3：`mesh-v1alpha4` 控制面空闲流量全面压降
- 升级 `ProtocolVersion = "mesh-v1alpha4"`，完成模块 3.3.1、3.3.2、模块 4、模块 5、模块 6、模块 7，以及模块 2.2（多跳二进制共识）。
- 同步更新受协议版本或默认阈值影响的既有测试，并新增关键单测：
  - **主/备自适应探测测试**：验证稳定主连接降频至 `SteadyPrimaryProbeInterval`、空闲备用连接降频至 `SteadyStandbyProbeInterval`，发生发送失败或探测降级后立即切回 `PingInterval`。
  - **拓扑防伪变更测试**：验证 1ms RTT 抖动到达 `TopologyPublishPeriod` 时**不递增 `generation`**、不触发多跳泛洪。
  - **拓扑泛洪裁剪测试**：构造全互联 3/4 节点网和链式多跳网（A–B–C），验证全互联不重复转发、多跳节点正常收到转发、断链墓碑仍全网扩散。
  - **Presence 多跳摘要测试**：构造 A–B–C 三节点（A 与 C 非直连），验证 A 向 C 发送 `DIGEST` 而非 `AUTHORITATIVE_SHARD`，且摘要不一致时经 B 转发触发按需修复。
  - **反熵单向跳过与熔断测试**：验证无新事件不重复发送 `SnapshotDigest`、持续不匹配触发退避告警。
  - **受控空闲回放基准测试**：模拟 6 节点全互联在稳态空闲下运行等价时间窗，对比优化前后的线缆总帧数与总字节数。

### 步骤 4：直连全类型去壳 + TCP mTLS 建连后省 HMAC
- 完成模块 8.1 与模块 8.2。
- 新增单测：
  - 验证直连邻接发送 `ReplicationBatch`、`PresenceUpdate`、`MembershipUpdate`、`SnapshotDigest`、`QueryRequest/Response` 时线缆包体为顶层 `ClusterEnvelope`（而非 `ForwardedPacket`）；多跳目标仍自动走 `ForwardedPacket`；带 `trace_id` 的复制批次轨迹记录完整不丢失。
  - 验证 TCP mTLS 连接的 `NodeHello` 仍强校验 HMAC（错误 `cluster.secret` 被拒绝），握手通过后的后续业务帧省略 `hmac` 字段（字节数减少 34B）且收发正常；WSS 连接所有帧仍强校验 HMAC。

### 全量验证命令

```bash
cd /root/dev/sys/turntf/turntf
GOWORK=off go test -race ./internal/kv ./internal/mesh ./internal/cluster ./internal/api -count=1
GOWORK=off go test ./... -count=1
GOWORK=off go build ./cmd/turntf
./scripts/smoke.sh
```

---

## 6. 停机发布与线上验收要点

1. **停机前准备**：
   - 备份各节点配置、SQLite/Pebble 元数据（按既有运维流程），记录发布前 180 秒各节点接口基线。
   - 在各节点 `config.toml` 的 `[cluster.kv_consensus]` 显式确认或配置目标超时（例如 `heartbeat_timeout_ms = 8000`、`election_timeout_ms = 8000`、`leader_lease_timeout_ms = 4000`，或直接使用代码默认 `6000/6000/3000`）。
2. **统一停机切换**（因 `mesh-v1alpha3` 与 `mesh-v1alpha4` 不互通）：
   - 先停止全部节点 `turntf` core 容器 → 更新为同一固定摘要镜像 → 同时拉起全部节点（停机窗口通常 < 30s）。
   - `turntf-web`、TUN、port-forward 容器无需重建（断线后自动重连）。
3. **上线后验收**：
   - 检查 6 节点时钟全部 `trusted`、`write_gate_ready = true`、投影 `pending = 0`、待修复快照分区为 0。
   - 检查 5 个 KV Raft voter 选主正常、空事务提交成功且 KV 哈希一致。
   - 检查 TUN 双向连通、消息收发及 `turntf-web` 页面与 `/api/ops/status` 响应头含 `Content-Encoding: gzip`。
   - 采集升级后 180 秒 `/ops/status` 的 `wire_traffic` 增量与宿主机/容器接口字节速率，按同口径核对各类型消息实际降幅（预期纯空闲总速率下降 90% 以上）。
4. **回滚方案**：若发现异常，全集群统一切回升级前的固定摘要镜像并恢复原配置即可（不覆盖新写入的数据库文件）。
