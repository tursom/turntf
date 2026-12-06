# turntf 点对点流吞吐与动态路由优化设计方案

## 1. 背景、现场证据与根因分析

### 1.1 问题现象与已完成的运维侧处置

2026-12-06 集群完成 `mesh-v1alpha4` 空闲流量优化（`55714e9`、`ac49b6e`）及全网 mTLS 补齐后，通过 `home`（`192.168.0.1`）经 `turntf-tun` 访问 `kiwi` 出口持续下载大文件（例如 233 MB 安装包）时，传输速率显著偏慢。

现场已先完成两项纯运维修复：
1. 在 `router.lan`（`home`）的 `/opt/pangolin/routes.json` 中排除 `95.169.28.145/32`，消除了 Pangolin 路由表对 `kiwi → home:9443` 回包的非对称劫持，使 `home` 入站 `tcp_mtls` 恢复至 4/4。
2. 在宿主机 `router.pve` 加载并持久化 `tcp_bbr`、`sch_fq`，在 `router.lan` 启用 `bbr` 并重启 `home` 的 `turntf` 容器，使六节点全部集群 TCP 邻接统一运行在 BBR 之上。

但在上述运维修复之后，**持续大文件下载仍会退化**。通过只读采集 `home`、`kiwi`、`kr` 的实时 `/ops/status`、Linux `TCP_INFO` 及代码审计，确认根因位于 `turntf` 服务端 Mesh 路由与 Stream 路径绑定机制。

### 1.2 线上实时观测数据（2026-12-06，修复 mTLS 与 BBR 之后）

| 链路 | 传输 | 应用层 RTT / Jitter | 内核 RTT / minRTT | 拥塞控制 / `cwnd` | 发送重传比（`bytes_retrans/bytes_sent`） | `delivery_rate` |
| --- | --- | ---: | ---: | --- | ---: | ---: |
| `kiwi → home`（直连） | `tcp_mtls` | **325 ms / 245 ms** | 144 ms / 143 ms | `bbr` / **4** | **7.8%**（历史高峰 12%–15%） | **396 kB/s** |
| `kiwi → kr`（第一跳） | `tcp_mtls` | **145 ms / 0 ms** | 150 ms / 144 ms | `bbr` / 94 | **0.0%** | 254–448+ kB/s（未打满） |
| `kr → home`（第二跳） | `tcp_mtls` | **33 ms / 16 ms** | 45 ms / 27 ms | `bbr` / 50 | **0.9%** | 375–766+ kB/s（WSS 达 4.99 MB/s） |

- `kiwi → home` 直连路由规划器输出：`via home (tcp_mtls, direct), estimated_cost = 1008 ms`（`home → kiwi` 为 `802 ms`）。
- 与此同时，同传输多跳路径 `kiwi → kr → home`（全程 `tcp_mtls`，无需跨传输桥接）的理论总代价仅为：
  `145 (kiwi→kr) + 20 (kr 中转惩罚, NodeFeeWeight=1 × factor=20) + 65 (kr→home, 33 + 2×16) ≈ 230 ms`，
  仅为直连代价（`1008 ms`）的 **1/4**，且重传率从 **7.8%–15%** 降至 **< 1%**。

### 1.3 代码层四道根因（为什么流量走不上优质多跳 `kiwi ↔ kr ↔ home`）

1. **根因 1：`Planner.Compute` 无条件短路直连 `tcp_mtls`，完全绕过 Dijkstra**
   - 位置：`internal/mesh/planner.go` 第 70–90 行。
   - 现状：只要 `ingressTransport == TransportUnspecified` 且本地到目标存在 `Established` 的直连 `TransportTCPMTLS` 链路，**无论其代价高达 1008 ms 还是 5000 ms、无论丢包多严重**，在进入多源 Dijkstra 之前就直接 `return` 该直连链路。
   - 影响：`kiwi → kr → home` 这类全程 `tcp_mtls` 的更优多跳路径永远没有机会被选中。

2. **根因 2：`selectDirectStreamAdjacencyLocked` 把“多跳路由”误判为“启动尚未有拓扑快照”，强行把 `StreamFrame` 锁回直连**
   - 位置：`internal/mesh/runtime.go` 第 1129–1196 行。
   - 现状：`directStreamAdjacency` 将规划器返回的 `routed` 与 `decision.NextHopNodeID == key.targetNodeID` 合并进同一个布尔值 `directRoute`：
     ```go
     decision, directRoute = r.planner.Compute(r.store.Snapshot(), key.targetNodeID, TrafficPointToPointStream, TransportUnspecified)
     directRoute = directRoute && decision.NextHopNodeID == key.targetNodeID
     ```
     当规划器**明确选出多跳路径**（`routed == true && decision.NextHopNodeID != key.targetNodeID`）时，`directRoute` 为 `false`。随后 `selectDirectStreamAdjacencyLocked` 落入 `else` 分支，**无条件调用 `bestDirectStreamAdjacencyLocked(targetNodeID, TransportUnspecified)`**，把所有 `StreamFrame` 强行砸回劣化的直连邻接（例如实测中直连 WSS 1082–2260 ms 抖动时，835 MB `stream_frame` 全被强塞进 WSS）。
   - 对比：同文件 `TrafficConsensus`（第 866–871 行）已正确区分 `!routed` 与 `decision.NextHopNodeID == targetNodeID`，唯独 `TrafficPointToPointStream` 遗漏了该区分。

3. **根因 3：活跃链路丢包感知盲区 + 持续流永不 `quiescent()` 且不支持 `direct → multi-hop` 逃逸**
   - **丢包感知盲区**：
     - `internal/mesh/runtime.go` 第 2597–2599 行在邻接有活跃业务发包时故意跳过 `observeIdleProbeLocked`，因此 `spikeEWMA` 在持续下载期间**不会增长**；
     - `adjacencyCostLocked`（第 977–996 行）与 `directStreamScoreLocked`（第 1001–1007 行）完全没有消费已实现并接入的 Linux `TCP_INFO`（`TCPInfoProvider`，`internal/mesh/types.go` 第 249 行）。当 `kiwi → home` 直连出现 8%–15% 重传、`cwnd=4` 时，如果应用层探针尚未排长队，`directStreamScoreLocked` 仍以 `minRTT=143ms` 为主，误判直连很健康。
   - **无法从劣化直连切到多跳**：
     - `cheaperDirectStreamAdjacencyLocked`（第 1208–1231 行）返回 `*Adjacency`，仅支持 `forwarding(nil) → direct` 或 `direct → another direct`，**无法将 `entry.adj != nil` 切换为 `nil`（多跳转发）**。
     - `directStreamAdjacency`（第 1160 行）仅在 `entry.quiescent()`（`!awaitOpenAck && !awaitResume && ackedEnd >= sentEnd`）时重选。**持续大文件下载会一直占满 8 MiB 发送窗口，全过程 `quiescent()` 恒为 `false`**；一旦流打开时落在直连上，即使直连随后劣化到 15% 丢包，也永不切走，直到完全卡死被 `turntf-tun` 强制重建。
   - **多跳路径同 `epoch` 保序缺口**：
     - 当前 `entry.adj == nil` 落入 `r.engine.Forward` 后，每帧按最新快照独立选路；如果同一 `epoch` 发送中途源端第一跳突然从 `via kr` 切到 `via cc` 或 `direct`，在途有序帧可能乱序到达接收端。

4. **根因 4：`mesh-v1alpha4` 空闲降频参数在活跃大流突发劣化时收敛变慢，且 `/ops/status` 缺少 `point_to_point_stream` 路由观测**
   - `qualityPublishPeriod` 已从 `5s` 延长至 `30s`（`runtime.go:203`），稳定主连接探测周期已从 `2s` 延长至 `10s`（`runtime_standby_probe.go:12-35`）。空闲时这是预期省流行为，但在**持续高吞吐业务撞上突发高丢包/高抖动**时，本端发现劣化并全网广播拓扑代价更新的延迟被放大至 10–30 秒。
   - `internal/cluster/status.go` 第 319–325 行的 `trafficClasses` 未包含 `mesh.TrafficPointToPointStream`，运维界面与 `/ops/status` 无法直接观察 Stream 的真实规划路径。

---

## 2. 设计目标与硬性约束

### 2.1 目标

1. **高丢包/高抖动直连自动绕行优质同传输多跳**：当 `kiwi ↔ home` 直连 `tcp_mtls` 出现持续高重传/高抖动（如 8%–15% 重传、代价 > 500–1000 ms）而同传输多跳 `kiwi ↔ kr ↔ home`（`tcp_mtls`，重传 < 1%，代价 ~230 ms）显著更优时，Stream（及其他路由流量）自动选择多跳 `tcp_mtls`；直连恢复稳定后在迟滞保护下平滑回切。
2. **持续非静默大流也能安全逃离劣化链路**：持续下载中途链路持续劣化时，能够通过 **受控 `epoch` 交接（Handover）** 触发发送端 `Resume(epoch+1)` 无损切至新路径，全程不丢字节、不断客户端 WS、不破坏同 `epoch` 保序。
3. **零空闲流量回归**：纯空闲场景继续维持 `mesh-v1alpha4` 的 10s 主探测 / 30s 备用探测 / 30s 拓扑质量合并，不增加常驻空闲流量。
4. **可观测、可验证**：`/ops/status` 与 `/metrics` 能清晰反映 `point_to_point_stream` 路由决策、TCP 滑动重传率与主动流切换计数。

### 2.2 硬性约束

- **变更范围**：仅限 `turntf/` 服务端代码与文档；**禁止修改** `proto/*.proto`、客户端协议版本、任何语言 SDK（`sdk/*`）及 `app/*`。
- **协议兼容性**：**保持 `mesh.ProtocolVersion = "mesh-v1alpha4"` 不变**，不改变线缆格式，支持 6 节点逐台滚动升级，无需全集群停机。
- **Stream 同 `epoch` 严格保序铁律**：
  - 同一 `(targetNodeID, streamID, epoch)` 内，只要存在未确认的有序帧（`awaitOpenAck || awaitResume || sentEnd > ackedEnd`），**绝不允许**在同一 `epoch` 内跨不同物理连接或不同第一跳路径发送 `Open`/`Resume`/`Data` 帧。
  - `OpenAck` 与累计 `Ack` 帧保持既有可乱序语义。
- **拓扑与连接约束**：不改变 `inbound_only` / mTLS 拨号方向约束，不绕过现有节点证书与认证边界。
- **Git 提交作者**：所有提交作者必须为 `tursom <tursom@foxmail.com>`。

---

## 3. 分模块详细设计

### 模块 1：基于 `TCP_INFO` 滑动窗口的活跃链路丢包与拥塞感知

**目标**：在不进入逐帧热路径的前提下，将内核真实的 TCP 发送重传率与发送队列积压转化为稳定、有界、可衰减的链路惩罚项。

#### 3.1.1 数据结构与采样时机

- **建议文件**：新增 `internal/mesh/runtime_tcp_quality.go`，修改 `internal/mesh/runtime.go`。
- 在 `Adjacency`（`internal/mesh/runtime.go` 第 446 行附近，受 `adj.mu` 保护）新增字段：
  ```go
  tcpSampleInitialized bool
  lastTCPBytesSent     uint64
  lastTCPBytesRetrans  uint64
  lastTCPSampleAt      time.Time
  tcpLossEWMA          float64 // 滑动窗口重传字节比 [0, 1]
  tcpQueueEWMA         float64 // 归一化发送队列积压信号 [0, 1]
  ```
- **采样触发点**（低频、非热路径）：
  1. 在 `sendPing`（每次探测周期，空闲 10s/30s，活跃劣化 2s）与 `handleTimeSyncResponse` 中调用 `r.sampleAdjacencyTCPQuality(adj, now)`；
  2. 为防止活跃大流期间主连接处于 10s 探测间隔而迟钝，可结合模块 4：当某邻接自上次 `TCPInfo` 采样已过去 `>= 2s` 且 `adj.activity.Load()` 增长超过 `64 KiB` 时，在 `pingLoop` 的周期唤醒中（现有 `pingLoop` 本身按 `pingInterval = 2s` 检查周期）顺带执行一次 `sampleAdjacencyTCPQuality`，不发任何网络包、纯本地 `getsockopt(TCP_INFO)`。

#### 3.1.2 滑动重传率与惩罚计算

- 仅当 `provider, ok := adj.Conn.(TCPInfoProvider)` 且 `info, ok := provider.TCPInfo()` 成功时更新（对非 Linux、单元测试 fake conn、入站 WSS 自动无操作，保持 0 惩罚）。
- 计数器回绕/单调性保护：
  - 若 `!adj.tcpSampleInitialized` 或 `info.BytesSent < adj.lastTCPBytesSent` 或 `info.BytesRetrans < adj.lastTCPBytesRetrans`，仅重置基线并返回。
- 计算增量：
  - `dSent := info.BytesSent - adj.lastTCPBytesSent`
  - `dRetrans := info.BytesRetrans - adj.lastTCPBytesRetrans`
  - 设定最小有效样本字节阈值 `tcpLossMinSampleBytes = 32 << 10`（32 KiB）：
    - **活跃窗口**（`dSent >= tcpLossMinSampleBytes`）：
      - `ratio := min(1.0, float64(dRetrans)/float64(dSent))`
      - 使用非对称 EWMA（上升更快发现劣化，下降平缓防震荡）：
        - 若 `ratio > adj.tcpLossEWMA`：`alpha = 0.35`
        - 否则：`alpha = 0.15`
        - `adj.tcpLossEWMA = (1-alpha)*adj.tcpLossEWMA + alpha*ratio`
      - 同步更新基线 `lastTCPBytesSent`, `lastTCPBytesRetrans`, `lastTCPSampleAt = now`。
    - **低流量/空闲窗口**（`dSent < tcpLossMinSampleBytes` 且 `now.Sub(adj.lastTCPSampleAt) >= 10*time.Second`）：
      - 链路已经闲置或无重传压力，让历史 `tcpLossEWMA` 按半衰衰减：`adj.tcpLossEWMA *= 0.7`（小于 `0.005` 归零），确保链路切走后仍能在数十秒内恢复评估资格，避免被永久拉黑。
- **队列积压辅助信号**（仅作温和加权，避免 BBR 正常满带宽被误伤）：
  - 当 `info.NotSentBytes > 512<<10`（超过 512 KiB 待发积压）且 `info.DeliveryRateBps > 0` 且排队预估时间 `queueMs = int64(info.NotSentBytes*1000/info.DeliveryRateBps) >= 300` 时，记录平滑 `tcpQueueEWMA`；或更简单直接地在惩罚中纳入有界 `queuePenaltyMs = min(200, max(0, queueMs-300)/2)`。
- **重传惩罚公式**（`tcpLossPenaltyLocked(adj)`）：
  ```go
  const (
      tcpLossDeadzone        = 0.02   // <= 2% 偶发重传不惩罚（覆盖 kr->home 0.9% 等健康链路）
      tcpLossPenaltyScaleMs  = 4000.0 // 每超 1% 重传增加 40ms 代价
      tcpLossPenaltyMaxMs    = 800    // 上限 800ms，避免溢出或掩盖彻底断连
  )
  func tcpLossPenaltyLocked(adj *Adjacency) int64 {
      if adj.tcpLossEWMA <= tcpLossDeadzone {
          return 0
      }
      penalty := int64((adj.tcpLossEWMA - tcpLossDeadzone) * tcpLossPenaltyScaleMs)
      if penalty > tcpLossPenaltyMaxMs {
          return tcpLossPenaltyMaxMs
      }
      return penalty
  }
  ```
  - 代入线上实测：
    - `kiwi → kr`（0.0%）：`0 ms`；
    - `kr → home`（0.9%）：`0 ms`；
    - `kiwi → home`（7.8%）：`+232 ms`；
    - `kiwi → home`（15% 高峰）：`+520 ms`。

#### 3.1.3 接入代价函数与拓扑公告

- `adjacencyPenaltyLocked(adj, now)`（`internal/mesh/runtime.go:983`）：
  - 累加 `tcpLossPenaltyLocked(adj)`。
  - 由于 `adjacencyCostLocked`、`directStreamScoreLocked`、`buildLinkAdvertisementLocked` 全部复用 `adjacencyPenaltyLocked`，一处接入即可同时覆盖本地评分、Stream 评分和全网拓扑公告，口径完全统一。
- 注意确认 `adjacencyCostLocked` 与 `directStreamScoreLocked` 对 `tcpLossPenaltyLocked` 不会重复加两次（两者都是只调用一次 `adjacencyPenaltyLocked`）。

---

### 模块 2：修复 `Planner.Compute` 的无条件直连 TCP 短路

**位置**：`internal/mesh/planner.go` 第 60–143 行。

#### 3.2.1 问题与设计权衡

原有第 70–90 行的直连 TCP 短路保护了两个合理目标：
1. 直连 `tcp_mtls` 健康时，应优先于经公网代理/CDN 的直连 `websocket` 或 WSS 中继（避免 `TestPlannerTCPMTLSDirectPreferredOverCheaperRelay` 回归，也避免把大流误打到限速 CDN WSS）。
2. 当目标仅支持 WSS 时（无直连 TCP），复制流/快照流不应被错误锁进无法桥接的死路（`TestPlannerTCPMTLSPreservesWSSOnlyDestination`）。

但它**错误地把“直连 TCP 优先于 WSS”写成了“无论代价多高、连同传输多跳 TCP 都不允许超过直连 TCP”**。

#### 3.2.2 改进算法（两阶段 Dijkstra + 分级直连 TCP 保护）

1. **移除第 70–90 行的提前 `return`**，让多源 Dijkstra 始终完成全局搜索，产出全局最优解 `dijkstraBest`（以及若需要可同时记录仅沿 `TransportTCPMTLS` 走出的最优路径，或者直接检查 `dijkstraBest.firstTransport` 与 `!dijkstraBest.usedBridge`）。
2. 若 `ingressTransport == TransportUnspecified`，在 Dijkstra 结束后检查本地是否存在已建立的直连 `TransportTCPMTLS` 候选 `directTCP`（取 `betterMeta` 最优的一条）：
   - **情况 A：无 `directTCP`** → 直接返回 `dijkstraBest`（与原逻辑完全一致，天然满足 WSS-only 目标）。
   - **情况 B：`dijkstraBest` 本身就是 `directTCP`** → 直接返回 `dijkstraBest`。
   - **情况 C：`dijkstraBest` 是同传输多跳 `TransportTCPMTLS`（`dijkstraBest.firstTransport == TransportTCPMTLS && !dijkstraBest.usedBridge && !dijkstraBest.usedRelay`）**：
     - 两条路径都是原生 `tcp_mtls`，不存在“把大流错打到 CDN WSS”的风险！
     - 只需施加防抖迟滞阈值 `directTCPMultiHopMargin(directCost)`:
       ```go
       const directTCPMultiHopMinMarginMs int64 = 60
       func directTCPMultiHopMargin(directCost int64) int64 {
           return max(directTCPMultiHopMinMarginMs, directCost/4)
       }
       ```
     - 若 `dijkstraBest.cost + directTCPMultiHopMargin(directTCP.cost) < directTCP.cost`，**返回 `dijkstraBest`（走更优的多跳 `tcp_mtls`，如 `kiwi → kr → home`）**；
     - 否则返回 `directTCP`（直连略慢一点点时仍优先少一跳直连）。
   - **情况 D：`dijkstraBest` 走非 `TransportTCPMTLS`（例如 `websocket` 直连或 WSS 中继或跨传输桥接）**：
     - 保留原有“健康直连 TCP 优先于 WSS”的策略（确保 `TestPlannerTCPMTLSDirectPreferredOverCheaperRelay`、`TestPlannerTCPMTLSPriorityFallbackAndIngressPolicy` 语义不回退）。
     - 注：对于 `TrafficControlQuery`，现有 `runtimeQueryPlanner`（`runtime_query_fallback.go`）已独立实现基于 10s 持续采样证据的 WSS 备份切换，继续保持不变。
     - 可选扩展：对于 `TrafficPointToPointStream` / 其他流量，只有当**同传输 `tcp_mtls` 多跳不可用**且 `directTCP` 极端劣化时才考虑是否放开非 TCP；**首期强烈建议情况 D 保持保守（直连 TCP 仍优先于 WSS），仅在情况 C 允许优质多跳 `tcp_mtls` 胜出直连 `tcp_mtls`**——原因：
       1. 线上全网 6 节点（除 `cn↔home` 走内网直连 WS）均已打通 `tcp_mtls`，`kiwi ↔ kr ↔ home` 与 `kiwi ↔ cc ↔ home` 均为纯 `tcp_mtls` 多跳；
       2. 避免误把 233 MB 大流打上经 Cloudflare 代理的 WSS；
       3. 与现有 `tcp_mtls_planner_test.go` 全部测试 100% 兼容，零破坏性语义变更！

#### 3.2.3 重要边界检查：如果全局最优是 WSS，但同时存在优质多跳 `tcp_mtls` 怎么办？

**必须注意这个陷阱！**
假设某时刻 `kiwi → home`：
- `directTCP`: `1008 ms`（丢包劣化）
- `kiwi → home` 直连 `websocket`: `200 ms`（看似便宜但走代理/不可靠）
- `kiwi → kr → home` 多跳 `tcp_mtls`: `230 ms`（优质纯 mTLS 多跳！）

如果只看全局 `dijkstraBest`，全局 Dijkstra 会返回 `websocket (200 ms)`，进入情况 D 后又因为保守策略回退给 `directTCP (1008 ms)`——导致 **`kiwi → kr → home (230 ms)` 被漏掉了！**

**正确做法**：
- 在 `Planner.Compute` 中，当 `ingressTransport == TransportUnspecified` 且存在 `directTCP` 时，**专门计算一次纯 `TransportTCPMTLS` 子图上的最优路径 `bestTCP`**（或在同一遍 Dijkstra 中，只允许以 `TransportTCPMTLS` 起步且不桥接的状态额外追踪到达目标的最优 `bestTCP`，时间复杂度零增长，只需在 `Compute` 里记录到达目标的第一个 `TransportTCPMTLS && !usedBridge && !usedRelay` 候选或对 `TransportTCPMTLS` 单独跑一次轻量 Dijkstra）：
  - 若 `bestTCP` 存在且 `bestTCP.externalHops > 1` 且 `bestTCP.cost + directTCPMultiHopMargin(directTCP.cost) < directTCP.cost`，直接返回 `bestTCP`！
  - 否则返回 `directTCP`！
- **效果验证**：
  - 即使存在 `200 ms` 的直连 WSS，`Planner.Compute` 仍会准确选出 `230 ms` 的 `kiwi → kr → home (tcp_mtls)`，绝不会漏选，也绝不会误选 WSS！
  - 现有 `tcp_mtls_planner_test.go` 全部 3 个测试（含 `TestPlannerTCPMTLSDirectPreferredOverCheaperRelay`、`TestPlannerTCPMTLSPriorityFallbackAndIngressPolicy`）**原封不动全部通过**！
  - 同时对于无 `directTCP` 的目标（如 `home` 访问只有 WSS 的节点，或 `kiwi→home` mTLS 断连时），自然走完整多源 Dijkstra，同样可选出 `kiwi → kr → home` 等最优多跳路径。

---

### 模块 3：修复 `selectDirectStreamAdjacencyLocked`、补齐多跳保序与持续流受控切换

**位置**：`internal/mesh/runtime.go`（第 385–406 行、第 839–857 行、第 1126–1276 行）。

#### 3.3.1 修复多跳路由误落直连 Bug

1. 修改 `directStreamAdjacency`（第 1129–1136 行），显式分离 `routed` 与 `directRoute`：
   ```go
   var decision RouteDecision
   var routed bool
   if r.planner != nil {
       decision, routed = r.planner.Compute(r.store.Snapshot(), key.targetNodeID, TrafficPointToPointStream, TransportUnspecified)
   }
   directRoute := routed && decision.NextHopNodeID == key.targetNodeID
   ```
2. 修改 `selectDirectStreamAdjacencyLocked(targetNodeID int64, decision RouteDecision, routed, directRoute bool) *Adjacency`：
   ```go
   func (r *Runtime) selectDirectStreamAdjacencyLocked(targetNodeID int64, decision RouteDecision, routed, directRoute bool) *Adjacency {
       if directRoute {
           if decision.OutboundTransport == TransportUnspecified {
               return nil
           }
           return r.bestDirectStreamAdjacencyLocked(targetNodeID, decision.OutboundTransport)
       }
       if routed {
           // Planner 明确选择了多跳路径（NextHopNodeID != targetNodeID），
           // 返回 nil 让 RouteEnvelope 走多跳转发路径，严禁强行落回劣质直连。
           return nil
       }
       // 仅在启动初期尚无拓扑快照（!routed）时，兜底保留已建立直连。
       return r.bestDirectStreamAdjacencyLocked(targetNodeID, TransportUnspecified)
   }
   ```
3. 同步检查 `RouteEnvelope` 第 853 行（无 affinity key 的 legacy `StreamFrame`）：同样增加 `decision, routed := r.DescribeRoute(targetNodeID, TrafficPointToPointStream)` 判断，仅在 `!routed || decision.NextHopNodeID == targetNodeID` 时走直连快速路径。

#### 3.3.2 扩展 `directStreamAffinityEntry`：多跳第一跳固定 + 驻留时间与劣化追踪

扩展 `directStreamAffinityEntry`（`internal/mesh/runtime.go:390`）：
```go
type directStreamAffinityEntry struct {
    epoch uint64
    // adj != nil 表示当前 epoch 固定在直连邻接；
    // adj == nil 表示当前 epoch 走多跳转发路径（见 pinnedNextHop / pinnedTransport）。
    adj *Adjacency
    // 多跳模式下的源端第一跳固定，防止同一 epoch 在源端跨两条不同第一跳路径乱序。
    pinnedNextHop   int64
    pinnedTransport TransportKind
    pinnedAt        time.Time // 上次选路或切换的时间，用于最小驻留时间防抖

    // 持续劣化追踪（仅在非 quiescent 且发现显著更优替代路径时计时）
    degradedSince time.Time

    awaitOpenAck bool
    awaitResume  bool
    sentEnd      uint64
    ackedEnd     uint64
}
```

- **源端多跳第一跳固定**：
  - 当 `RouteEnvelope` 发现 `entry.adj == nil`（走多跳）且 `entry.pinnedNextHop > 0`、`entry.pinnedTransport != TransportUnspecified` 时：
    - 构造 `ForwardedPacket` 后，优先检查 `entry.pinnedNextHop` 与 `entry.pinnedTransport` 的邻接是否仍 `established`；
    - 如果仍建立，直接通过 `r.engine.ForwardVia` 发出，TTL/去重/指标复用 `Engine` 管道，避免同一 `epoch` 在源端突然从 `kr` 漂移到 `cc` 或 `direct` 导致乱序；中转节点也固定该流 epoch 的出口物理连接，避免两跳路径在中转端重选平行连接或下一跳而乱序；
    - 如果 `pinnedNextHop` 的邻接已断开（`!established`），返回 `ErrNoRoute`，由客户端用 `Resume(epoch+1)` 重新选路。

#### 3.3.3 双向静默重选（`direct ↔ multi-hop`）

当 `r.directStreamMayReselect(frame.Kind) && entry.quiescent()` 时（例如流空闲间隙或接收端发累计 `Ack`）：
- 计算当前路径得分 `currentScore` 与 planner 推荐新路径得分 `candidateScore`：
  - 若当前为直连（`entry.adj != nil`）：`currentScore = r.directStreamScoreLocked(entry.adj, now)`；
  - 若当前为多跳（`entry.adj == nil`）：`currentScore` 取当前 `pinnedNextHop` 在当前拓扑中的估算代价（或若 `pinnedNextHop` 与 `decision.NextHopNodeID` 相同则无需切换）。
- 切换条件（同时满足以下条件才切，杜绝乒乓震荡）：
  1. `now.Sub(entry.pinnedAt) >= directStreamReselectMinHold`（例如 `5s`，但 `OpenAck`/`Ack` 且旧路径已明显劣于阈值时可保留既有单元测试预期，需核对 `runtime_stream_reselect_test.go`——**注意**：`TestRuntimeDirectStreamReselectsCheaperPathWhenQuiescent` 在同一毫秒内完成分数变化并期望立即切换，因此对于 **`direct → direct` 重选**保持现有无 `minHold` 语义；仅对涉及 `direct ↔ multi-hop` 跨模式切换或非静默 handover 引入 `minHold` / `degradedHold`，确保既有单测 100% 通过！）。
  2. 满足迟滞边际：`candidateScore + margin < currentScore`，其中 `margin = max(directStreamReselectMarginMillis, currentScore/5)`（对于 `direct → multi-hop` 建议使用更稳妥的 `max(60, currentScore/4)`，与 `Planner` 口径对齐）。
- 支持全部三种方向切换：
  - `direct → direct`（既有行为，保持完全兼容）；
  - `direct → multi-hop`（`entry.adj` 置 `nil`，写入 `pinnedNextHop = decision.NextHopNodeID`、`pinnedTransport = decision.OutboundTransport`）；
  - `multi-hop → direct`（`entry.adj = candidate`，清空 `pinnedNextHop`）。

#### 3.3.4 持续大流（非 `quiescent()`）的受控 `epoch` 交接（Degraded Stream Handover）

**核心痛点**：233 MB 下载期间发送窗口始终满载，`quiescent()` 恒为 `false`。若开局或中途锁在了劣化的直连 `tcp_mtls`（如 8%–15% 重传、`cwnd=4`），静态等待 `quiescent()` 永远无法切到 `kiwi → kr → home`。

**安全机制设计（零 `.proto` 改动、严守同 `epoch` 保序）**：
- 在 `directStreamAdjacency` 中，对正在发送的 `streamFrameKindData` 帧，当 `!entry.quiescent()` 时检查是否触发 **受控劣化交接**：
  1. **判定当前路径是否持续严重劣化且存在显著更优替代路径**：
     - 仅当当前路径与 planner 推荐路径**不同**（例如：当前在直连 `entry.adj != nil` 但 `routed && !directRoute`；或当前在多跳 `pinnedNextHop` 但 planner 已切换到更优直连或另一多跳）；
     - 且满足显著劣化门槛：
       - 若当前为直连 `entry.adj != nil`：`(entry.adj.tcpLossEWMA >= 0.05 || currentScore >= 500)` 且 `decision.EstimatedCost + max(100, currentScore/3) < currentScore`；
       - 若当前为多跳：当前第一跳邻接出现严重丢包/劣化且新路径领先超过 `max(100, currentScore/3)`。
     - 满足上述条件时，记录 `entry.degradedSince = now`（若之前为零值）；若任一采样不再满足，则清零 `entry.degradedSince`。
  2. **持续窗口与冷却保护**：
     - 必须持续满足 `now.Sub(entry.degradedSince) >= streamDegradedHandoverHold`（默认 `15 * time.Second`）；
     - 且距离本流上次主动交接已超过冷却期 `streamHandoverCooldown`（默认 `60 * time.Second`，可在 `Runtime` 上按 `directStreamAffinityKey` 记录 `lastHandoverAt`，定期清理过期项防内存泄漏）；
     - 避免仅因 1–2 秒瞬时抖动打断正在高速跑满的下载。
  3. **触发动作**：
     - 在 `r.directStreamAffinity[key]` 保留旧 epoch 的失败标记，记录 `lastHandoverAt[key] = now`，递增观测指标 `streamHandovers`（`turntf_mesh_stream_handover_total`）；被拒绝的旧 epoch `Close` 不清除失败标记，避免迟到的旧 Data 重建亲和；
     - 返回 `fmt.Errorf("mesh: stream path degraded, handover required: %w", ErrNoRoute)`。
  4. **客户端联动（已核实无需改客户端）**：
     - `internal/api/client_ws_rpc.go:29-31` 收到 `DispatchStreamFrame` 返回错误后，仅回写对应 `RequestId` 的 `ServerError`，**不会断开客户端 WebSocket**；
     - `app/turntf-tun/internal/tun/stream.go:800-802` 收到该 `epoch` 的发送失败结果后，立即调用 `p.failPath(session, frame.Epoch, err)` 并在几百毫秒内发起 `Resume(epoch+1, lastAckedOffset)`；
     - 服务端收到 `Resume(epoch+1)` 时，因 `frame.Epoch > entry.epoch`，`directStreamAdjacency` 重新按最新 planner 决策将 `epoch+1` 绑定至更优路径（如 `kiwi → kr → home` `tcp_mtls`），传输无缝续传，**0 字节丢失，同 `epoch` 0 乱序**。

- **可配置开关与可测试性**：
  - 在 `RuntimeOptions` 中提供可注入参数（默认值见上文，单元测试可设为毫秒级便于快速验证）：
    - `StreamHandoverHold time.Duration`（默认 `15s`）
    - `StreamHandoverCooldown time.Duration`（默认 `60s`）

---

### 模块 4：活跃业务劣化时的自适应快探测与拓扑快速发布

**目标**：在不增加任何纯空闲流量的前提下，消除 `mesh-v1alpha4` 长周期（10s 探测 / 30s 质量合并）对活跃大流突发劣化的滞后。

1. **活跃劣化快速探测**（`internal/mesh/runtime_standby_probe.go`）：
   - 修改 `stableProbeLocked(adj *Adjacency)`（第 42 行）：
     ```go
     func stableProbeLocked(adj *Adjacency) bool {
         return adj.samples >= 8 &&
             adj.sendFailures == 0 &&
             !adj.probeDegraded &&
             adj.tcpLossEWMA < 0.03 &&
             adj.jitterEWMA <= max(50, adj.rttEWMA/4)
     }
     ```
   - 效果：
     - 纯空闲且无丢包的主连接继续保持 `10s` 探测、备用保持 `30s` 探测（空闲流量 0 增长）；
     - 一旦活跃连接出现 `>= 3%` 滑动重传或高 jitter，`stableProbeLocked` 立即为 `false`，探测自动切回 `pingInterval`（`2s`），快速收敛最新 RTT/Jitter/TCP 重传率。
2. **劣化跃变突破 30s 拓扑合并节流**（`internal/mesh/runtime.go`）：
   - 在 `Runtime` 上增加 `lastFastQualityPublish time.Time`（受 `r.mu` 保护，最小间隔 `fastQualityPublishCooldown = 5 * time.Second`）。
   - 在 `handleTimeSyncResponse`（第 2619 行）与 `sampleAdjacencyTCPQuality` 中，若本次采样使该邻接的 `adjacencyCostLocked` 相比上次已发布拓扑中的对应链路代价**变化超过严重阈值**（例如 `|next - prev| >= 150ms` 且比例 `>= 50%`，或 `tcpLossEWMA` 首次跨过 `0.05` 劣化线），且距离 `lastFastQualityPublish >= 5s`，立即调用 `r.scheduleQualityPublish()`，而不必干等 30 秒的 `qualityPublishPeriod`。
   - 纯空闲小抖动不满足阈值，仍维持 30s 合并与 25ms/30% 过滤，空闲流量零回归。

---

### 模块 5：运维观测补齐

1. **在 `/ops/status` 的 `mesh.routes` 中暴露 `point_to_point_stream`**
   - 位置：`internal/cluster/status.go` 第 319–325 行。
   - 在 `trafficClasses` 切片中追加 `mesh.TrafficPointToPointStream`（标签已存在于 `meshTrafficClassLabel`，为 `"point_to_point_stream"`）。
   - 效果：管理员和 `turntf-web` 可直接看到 `kiwi → home` 与 `home → kiwi` 的 `point_to_point_stream` 路由是 `direct` 还是 `same_transport_forward (via kr)` 以及实时 `estimated_cost`。
2. **邻接与流切换指标暴露**
   - `internal/mesh/runtime.go` / `internal/app/operations.go` / `internal/cluster/status.go` / `internal/api/operations.go`：
     - 在 `AdjacencySnapshot` 与 `app.ClusterMeshAdjacency`（`json:"tcp_loss_ewma,omitempty"`）中可选暴露当前 `tcp_loss_ewma`，便于直接验证滑动重传率是否生效；
     - 在 `Runtime` 暴露 `StreamHandoversSnapshot() uint64`，在 `/metrics` 输出 `turntf_mesh_stream_handover_total`（并在 `ClusterMeshMetrics` 中可选暴露 `stream_handovers_total`）。

---

## 4. 涉及文件与修改清单

| 文件 | 变更内容 |
| --- | --- |
| `turntf/internal/mesh/runtime_tcp_quality.go`（新增） | 实现 `sampleAdjacencyTCPQuality`、`tcpLossPenaltyLocked` 及滑动重传率/空闲衰减逻辑 |
| `turntf/internal/mesh/planner.go` | 移除第 70–90 行无条件直连 TCP 短路；改为多源 Dijkstra + 纯 `tcp_mtls` 子图多跳对比 + 迟滞阈值保护（保留直连 TCP 优先于 WSS 及 WSS-only 目标兼容） |
| `turntf/internal/mesh/runtime.go` | 1) `Adjacency` 增加 TCP 滑动丢包字段并接入 `adjacencyPenaltyLocked`；2) `directStreamAdjacency` 与 `selectDirectStreamAdjacencyLocked` 拆分 `routed` 与 `directRoute` 修复多跳误落直连 Bug；3) `directStreamAffinityEntry` 增加多跳第一跳固定、双向静默重选、非静默持续劣化受控 `handover` 与冷却；4) 劣化跃变快速触发 `scheduleQualityPublish`；5) `pingLoop` 对活跃高流量邻接周期采样 `TCPInfo` |
| `turntf/internal/mesh/forwarding.go` | 视实现需要，提供一个轻量方法或参数支持源端固定第一跳（`ForwardPinnedFirstHop` 或在 `Forward` 内部按源端 `pinnedNextHop`/`pinnedTransport` 校验），复用全部 TTL、去重、回环保护与观测逻辑 |
| `turntf/internal/mesh/runtime_stream_transit.go`、`runtime_stream_lifecycle.go`（新增） | 中转出口物理固定；仅有业务入场且亲和表达到高水位时查询源端，凭明确生命周期证明回收旧 pin，避免正常换路后残留耗尽容量 |
| `turntf/internal/mesh/runtime_standby_probe.go` | `stableProbeLocked` 纳入 `tcpLossEWMA < 0.03`，活跃丢包时自动恢复 2s 快探测 |
| `turntf/internal/cluster/status.go` | `trafficClasses` 增加 `mesh.TrafficPointToPointStream`；透传 `tcp_loss_ewma` / `stream_handovers_total` |
| `turntf/internal/app/operations.go`、`internal/api/operations.go` | 补充可选只读观测字段及 `/metrics` 指标 `turntf_mesh_stream_handover_total` |
| `turntf/internal/mesh/*_test.go` | 新增针对性回归测试（见第 5 节），并保证所有既有测试通过 |

> **显式不修改**：`turntf/proto/*.proto`、`internal/mesh/types.go` 中的 `ProtocolVersion`（保持 `"mesh-v1alpha4"`）、`sdk/*`、`app/*`。

---

## 5. 测试与验收计划

### 5.1 必须覆盖的单元测试（`internal/mesh`）

1. **Planner 多跳 `tcp_mtls` 优选与回切**（`tcp_mtls_planner_test.go` / 新增 `planner_multihop_tcp_test.go`）：
   - `directTCP` 代价 `1000 ms`，2 跳 `tcp_mtls`（`1→2→3`）代价 `220 ms` → 选择 `1→2→3`（`PathClassSameTransportForward`, `TransportTCPMTLS`）；
   - 同场景下即使另有一条 `180 ms` 的直连 `websocket`，仍应选出 `220 ms` 的 2 跳 `tcp_mtls`，既不落回 `1000 ms` 烂直连，也不误走 WSS；
   - `directTCP` 仅比 2 跳 `tcp_mtls` 慢 30 ms（未超过迟滞阈值）→ 维持直连，不无谓绕行；
   - `directTCP` 恢复至 `150 ms` → 自动切回直连 `tcp_mtls`；
   - 既有 `TestPlannerTCPMTLSPreservesWSSOnlyDestination`、`TestPlannerTCPMTLSDirectPreferredOverCheaperRelay`、`TestPlannerTCPMTLSPriorityFallbackAndIngressPolicy` 全部保持通过。
2. **Stream 多跳选路修复**（`runtime_stream_fast_path_test.go`）：
   - 同时存在已建立直连（高代价）与更优多跳拓扑路由（`routed == true && NextHopNodeID != targetNodeID`）时，`Open`/`Data` 走多跳 `ForwardedPacket`，**绝不再误落直连**；
   - 启动尚无拓扑快照（`!routed`）但已有直连邻接时，仍兜底走直连。
3. **双向静默重选与多跳第一跳保序**（`runtime_stream_reselect_test.go`）：
   - `quiescent()` 时：`direct → multi-hop` 与 `multi-hop → direct` 均按迟滞条件正确切换；
   - `!quiescent()` 时（有未确认 `Data` 在途，且未达持续劣化交接窗口）：无论从直连还是多跳，同 `epoch` 内严格保持原路径/原第一跳不乱序；
   - 既有 `runtime_stream_reselect_test.go` 全部用例保持通过。
4. **持续劣化受控 `epoch` 交接（Handover）**：
   - 持续发 `Data`（始终非 `quiescent()`）+ 模拟 `TCPInfoProvider` 返回 10% 持续重传（持续超过 `StreamHandoverHold`）且存在健康 2 跳 `tcp_mtls` → 服务端对旧 `epoch` 返回 `ErrNoRoute` 并递增 handover 计数；随后客户端发 `Resume(epoch+1)` → 自动绑定至 2 跳 `tcp_mtls`；
   - 冷却期内（`< StreamHandoverCooldown`）即使新旧分数微弱波动，不再次触发交接；
   - 瞬时 1 次高重传随后恢复（未达 `StreamHandoverHold`）→ 不触发交接。
5. **`TCP_INFO` 滑动窗口重传率与空闲衰减**（`runtime_tcp_quality_test.go`）：
   - 模拟 `BytesSent` / `BytesRetrans` 递增：0.9% 不产生惩罚，8% 产生约 240ms 惩罚；
   - 发送量不足 `32 KiB` 不误触发；
   - 计数器回绕/连接重建不产生负数或异常大值；
   - 空闲后 `tcpLossEWMA` 逐步衰减归零。
6. **活跃劣化快探测 & 纯空闲零回归**（`runtime_idle_optimization_test.go`）：
   - `tcpLossEWMA >= 0.03` 时 `probeInterval` 回落至 `pingInterval`（2s）；
   - 劣化跃变突破 30s 合并节流且遵守 5s 冷却；
   - 现有 `runtime_idle_optimization_test.go` 全部空闲省流测试零回归。

### 5.2 本地验证命令

在 `turntf/` 目录下执行：

```bash
GOWORK=off go test -race ./internal/mesh ./internal/cluster ./internal/api -count=1
GOWORK=off go test ./... -count=1
GOWORK=off go build -o /tmp/turntf-stream-routing ./cmd/turntf
GOWORK=off ./scripts/smoke.sh /tmp/turntf-stream-routing
```

### 5.3 生产滚动升级与定量验收

由于保持 `mesh-v1alpha4` 协议版本不变，可按基线非 leader 优先顺序逐台滚动更新 6 节点镜像（建议 `kiwi`、`home`、`kr` 优先验证，最后更新 Raft leader）：

1. **路由验收**：在 `kiwi` 与 `home` 查询 `/ops/status`，确认 `mesh.routes` 中出现 `point_to_point_stream`；当 `kiwi ↔ home` 直连重传高（> 5%）时，`point_to_point_stream` 自动选择 `via kr (tcp_mtls, same_transport_forward)`；
2. **吞吐验收**：通过 `192.168.0.1:1080`（`kiwi.turntf:1080`）连续下载 100 MB+ 大文件，记录全程平均速率、最低速率与 `home` `turntf-tun` 日志（期望 `stalled`/`rebuilding stream` 次数为 0，持续速率稳定在直连受限前水平以上，且不再掉回几十 KB/s）；
3. **空闲流量回归验收**：业务静默后采集 180 秒 `wire_traffic` 增量，确认纯空闲控制流量维持在 `mesh-v1alpha4` 基线水平，无拓扑泛洪或探测回退；
4. **集群健康验收**：6 节点 `clock_state == "trusted"`、`write_gate_ready == true`、`projection.pending_total == 0`、`home`/`cn` 保持 `inbound_only`（`dial_attempts == 0`）。

## 6. 实现落点与运维说明

- 规划器独立搜索纯 `tcp_mtls` 子图，保留直连 TCP 相对 WSS 的优先策略；多跳须领先 `max(60ms, 直连成本/4)` 才绕行。共识直连快速路径也遵循该规划结果。
- TCP 质量实现位于 `internal/mesh/runtime_tcp_quality.go`。每次周期检查只在符合采样条件时读取本机 socket，不额外发送网络包；重传惩罚上限 800ms，平滑队列惩罚上限 200ms，统一接入邻接、流评分和拓扑公告。
- Stream 源端路径管理位于 `internal/mesh/runtime_stream_path.go`，中转出口管理位于 `runtime_stream_transit.go`。源端与中转节点均固定该流 epoch 的出口物理连接；中转节点看不到端点的完整确认状态，因此整个 epoch 保守保持出口，失效依靠端点既有超时/Resume 恢复。中转亲和表有容量限制，Close 释放对应亲和，新 epoch 可以替换已有项；默认 protobuf 编码只解析路由头，跳过 Data payload，避免中转节点复制大块数据。源端静默跨模式重选须驻留至少 5s，直连平行连接之间的既有静默即时重选语义保持一致。
- 中转表达到 75% 高水位后，仅新业务入场触发生命周期回收：复用已有 Mesh Query 信封的私有 kind，每秒最多一轮，每轮最多 64 项、8 个源端，单次等待 2s，失败项至少 30s 后重试；没有空闲 ticker。源端明确确认旧 epoch 已关闭、已交接或已离开多跳后才能删除，超时、旧版本和错误响应均保留；epoch 与实例编号双重校验防止迟到响应误删新 pin。满表请求也会触发回收，后续重试可恢复入场。
- 为配合安全回收，多跳第一跳之间的重选使用新 epoch；源端授权回收同 epoch 的旧中转后，重入多跳也必须 Resume。累计 Ack/OpenAck 不创建中转亲和；接收单向 Close 同时清理本节点的反向源端亲和。上述生命周期消息复用现有线缆格式，滚动升级中旧节点不支持私有查询时按失败保守处理。
- `RuntimeOptions.StreamHandoverHold`、`StreamHandoverCooldown` 可由服务端调用方注入，非正值使用 15s、60s 默认值；当前没有新增命令行或 TOML 配置项。主动交接后保留旧 epoch 的失败标记，直到更高 epoch 的 `Resume` 或对应反向 `Ack` 替换，避免排队中的旧 Data 重建路径。冷却记录有容量限制并在后续流量到来时清理过期项。
- `/ops/status` 的 `mesh.routes` 增加 `point_to_point_stream`；`mesh.adjacencies[].tcp_loss_ewma` 和 `mesh.metrics.stream_handovers_total` 在非零时输出。路由表展示当前规划建议，活跃流可能因保序、驻留时间或持续劣化窗口继续使用原固定路径。
- `/metrics` 增加 `turntf_mesh_tcp_loss_ewma` gauge 和 `turntf_mesh_stream_handover_total` counter。gauge 按远端节点、传输和方向取平行连接的最大值，避免同标签出现重复样本，单连接值仍可在 status 查看。交接次数在进程重启后归零；重传 EWMA 表示窗口信号，与连接建立以来的累计重传比例不同。
- 自动化回归覆盖纯 TCP 多跳与 WSS 干扰、同 epoch 物理连接固定、双向静默重选、持续劣化/瞬时恢复/冷却，以及 1 MiB 数据在丢弃未确认帧后通过新 epoch 两跳续传的逐字节一致性。生产吞吐、滚动升级和 180 秒空闲流量验收仍需按第 5.3 节现场执行。
