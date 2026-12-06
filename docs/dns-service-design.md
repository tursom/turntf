# turntf 内置权威 DNS 服务与动态租约解析设计方案

> 实现范围：阶段 1 已接入 `turntf/` 服务端，默认关闭；启用方法见 [README 的内置权威 DNS 小节](../README.md#内置权威-dns) 与 `config.example.toml`。阶段 2 的 `turntf-tun` 主机名上报仍按下述上线顺序单独实施。当前服务端可直接解析已有 KV 中带 `hostname` 的租约，未携带该字段的旧租约保持兼容。

## 1. 背景与目标

当前内网域名（如 `*.turntf`）依赖旁路由上外部 DNS 系统手工维护静态记录，缺乏与集群状态和动态 overlay IP 租约的自动联动。

本方案在 `turntf` 服务端内置可选的权威 DNS 模块 `[services.dns]`，直接读取本机 Raft KV 状态机（FSM）对外提供标准 UDP/TCP DNS 服务：

- **固定静态地址提供**：每个节点在固定静态地址（如 `10.250.0.53:53` 或 `127.0.0.1:5353`）响应，无端口冲突，方便 Technitium、CoreDNS、dnsmasq、OpenClash 等现有 DNS 系统无缝接入。
- **零新增跨节点常驻流量**：权威记录复用现有 Raft KV 同步；每次 DNS 查询直接读本机 FSM 内存副本，不产生跨节点流量，亚毫秒响应，且无单点故障（Anycast 模式）。
- **双数据源统一解析**：同时支持手动维护的**静态/自定义记录**（`A`、`AAAA`、`CNAME`、`TXT`、`SRV`、`PTR`、`SOA`、`NS`）以及 `turntf-tun` **动态 IP 租约自报主机名**的自动解析与过期失效。
- **标准主从同步能力**：支持 **AXFR 区域传送** 与 **变更主动 `DNS NOTIFY`**，下游现有 DNS 系统既可配置为条件转发（Conditional Forwarder），也可配置为从区域（Secondary Zone）本地缓存全量记录。

### 分阶段实施边界（遵循 monorepo 约定）

- **阶段 1（`turntf/` 服务端）**：实现 `[services.dns]`（权威查询、动态租约读取、AXFR、NOTIFY、配置与运维指标），不改动 `proto/*.proto` 及任何客户端 SDK。
- **阶段 2（`app/turntf-tun` 独立仓库）**：扩展动态租约配置与事务逻辑，在申请/续租/释放 IP 时原子自报并校验主机名（完全向后兼容不含 `hostname` 的旧租约 JSON）。

---

## 2. 静态地址部署与现有 DNS 系统接入模式

### 2.1 静态监听地址策略（避免与宿主机 53 端口冲突）

宿主机通常已运行 Technitium DNS / systemd-resolved / OpenClash 占用 `0.0.0.0:53` 或 `127.0.0.1:53`。推荐两种静态地址暴露方式（二选一或按节点选用）：

1. **方案一：本机非 53 静态端口（最简单，兼容现有 Docker 容器部署）**
   - `turntf` 容器内 `[services.dns]` 监听 `:5353`（UDP + TCP），Docker Compose 映射 `127.0.0.1:5353:5353/udp` 和 `127.0.0.1:5353:5353/tcp`。
   - 同机 Technitium / CoreDNS / dnsmasq 直接指向 `127.0.0.1:5353`。
2. **方案二：专属保留静态 IP 的标准 53 端口（Anycast 体验）**
   - 在 overlay 网段保留一个静态地址（例如 `10.250.0.53/32`，从动态 IP 池排除），绑定在宿主机 dummy/lo 或 `turntf0` 接口上；Docker Compose 映射 `10.250.0.53:53:5353/udp` 和 `10.250.0.53:53:5353/tcp`。
   - 既使用标准 53 端口（所有客户端和不支持自定义上游端口的 DNS 系统均可直连），又完全不与宿主机原有 `127.0.0.1:53` 或 LAN IP `:53` 冲突。

### 2.2 与现有 DNS 系统（以 Technitium 为例）的两种接入方式

- **接入方式 A：Conditional Forwarder（条件转发，推荐起步使用）**
  - 在 Technitium 将 `turntf` 区域配置为 Conditional Forwarder Zone，上游指向 `127.0.0.1:5353`（或 `10.250.0.53:53`）。
  - 所有 `*.turntf` 查询自动转发给本机 `turntf`，毫秒级返回；KV 变更在 TTL 到期后自动反映。
- **接入方式 B：Secondary Zone（AXFR + DNS NOTIFY，最佳本地缓存与秒级推送）**
  - 在 Technitium 将 `turntf` 区域配置为 Secondary Zone，Primary Server 指向 `10.250.0.53:53`（或 `127.0.0.1:5353`）。
  - 在 `turntf` 配置 `axfr_allowed_cidrs` 放行本机地址，并在 `notify_targets` 填入 Technitium 的监听地址（如 `127.0.0.1:53`）。
  - 每次 Raft KV 变更并同步到本机后，`turntf` 主动发送 `DNS NOTIFY`，Technitium 立即通过 TCP `AXFR` 拉取最新完整区域，平时查询 100% 由 Technitium 内存直接应答，变更秒级生效且彻底无缓存滞后。

---

## 3. Raft KV 数据模型设计

完全复用现有 `internal/kv` 状态机与 `/kv/*` HTTP API，**不修改 Raft 日志/快照持久化格式**。

### 3.1 静态/自定义 DNS 记录（专用 KV 库，默认 `dns`）

所有键名与域名标签在解析时统一按小写、无首尾空白处理：

1. **Zone SOA/NS 元数据键**（可选，缺失时使用配置默认值）：
   - Key：`zones/<zone_no_dot>/soa`（例如 `zones/turntf/soa`）
   - Value（JSON）：
     ```json
     {
       "ns": "ns1.turntf.",
       "mbox": "hostmaster.turntf.",
       "default_ttl": 60,
       "refresh": 300,
       "retry": 60,
       "expire": 86400,
       "minimum": 30
     }
     ```

2. **静态记录键**：
   - Key：`zones/<zone_no_dot>/records/<relative_name>/<RRTYPE>`
     - `<relative_name>`：`@` 表示区根（如 `turntf.`）；单级或多级相对名如 `home`、`router`、`api.home`（允许通配符 `*` 仅作为最左标签，如 `*.home`）。
     - `<RRTYPE>`：大写标准类型，支持 `A`、`AAAA`、`CNAME`、`TXT`、`SRV`、`PTR`、`NS`。
   - Value（JSON）：
     ```json
     {
       "ttl": 60,
       "values": ["10.250.0.4"]
     }
     ```
   - 各类型 `values` 元素格式：
     - `A`：标准 IPv4 字符串（如 `"10.250.0.4"`）
     - `AAAA`：标准 IPv6 字符串（如 `"fd00::1"`）
     - `CNAME` / `NS` / `PTR`：域名字符串（若不以 `.` 结尾，自动补全本 Zone 后缀并加尾点，如 `"home"` → `"home.turntf."`）
     - `TXT`：任意文本字符串（超 255 字节时按 RFC 1035 自动分段为多个 character-string）
     - `SRV`：标准格式 `"<priority> <weight> <port> <target>"`（如 `"10 5 8080 home.turntf."`）
   - 畸形 JSON 或非法 IP/目标值：单条记录解析失败仅跳过该键并记 `Debug/Warn` 日志（带键名与原因），**绝不能导致整个 Zone 不可用**。

### 3.2 动态租约自报主机名（`overlay` KV 库，默认 `overlay-production`）

与现有 `app/turntf-tun` 的 `leases/by-ip/<ipv4>` 键完全兼容，扩展可选 `hostname` 字段：

1. **IP 租约键**（已有）：`leases/by-ip/<ipv4>`（例如 `leases/by-ip/10.250.0.10`）
   ```json
   {
     "node_id": 54064626334500285,
     "user_id": 1061,
     "address": "10.250.0.10",
     "hostname": "laptop-alice",
     "expires_at": "2026-12-06T12:00:00Z"
   }
   ```
   - **向后兼容**：
     - 缺少或空 `hostname` 的旧租约正常忽略，不报错。
     - 兼容历史 `renew()` 可能写入的带 `/32` 后缀的 `address`（如 `"10.250.0.10/32"`），服务端解析时使用 `netip.ParseAddr` / `netip.ParsePrefix` 统一提取纯 IPv4；若 JSON 中 `address` 为空则回退从键后缀提取。

2. **主机名占坑锁键**（新增，用于防同名冲突）：`leases/by-name/<hostname>`
   ```json
   {
     "node_id": 54064626334500285,
     "user_id": 1061,
     "address": "10.250.0.10",
     "expires_at": "2026-12-06T12:00:00Z"
   }
   ```
   - 客户端（`turntf-tun`）在申请、续租和释放动态 IP 时，通过单次 `/kv/{db}/txn` 原子维护 `leases/by-ip/<ip>` 和 `leases/by-name/<hostname>`（详见第 5 节）。
   - **主机名合法性规范**（客户端与 DNS 服务端双向校验）：
     - 统一转为小写；仅允许单标签 DNS 主机名（匹配 `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`，长度 1–63，不含 `.`，不以 `-` 开头或结尾）。
     - 保留名禁止被动态租约注册：`ns1`、`localhost`（以及所有已在静态记录中定义的名称）。

### 3.3 静态记录与动态租约的合并优先级规则

在构建 Zone 内存快照时按以下确定性顺序合并：

1. **静态显式记录优先**：先加载 `kv_database` 中 `zones/<zone>/records/...` 的全部合法记录。
2. **动态租约补充**：再扫描 `overlay_database`（若配置非空）中 `leases/by-ip/` 下所有满足 `expires_at > now` 且带有合法 `hostname` 的租约：
   - **冲突保护 1（静态优先）**：若 `<hostname>.<zone>.` 已存在任意静态记录（如 `A`、`CNAME`），**跳过该动态租约的正向记录**，防止动态客户端劫持核心静态域名（如 `home.turntf`、`router.turntf`）。
   - **冲突保护 2（多动态同名的确定性裁决）**：若异常情况下出现两个未过期 IP 租约自报了相同 `hostname`，按 `ModRevision` 较大者胜出（若仍相同则按 IP 字典序较小者胜出），同时记录 `Warn` 日志，保证全集群所有节点解析结果 100% 一致。
   - **动态记录 TTL**：`min(dynamic_ttl, max(1, int(expires_at.Sub(now).Seconds())))`，避免下游缓存过期租约。
   - **反向解析（PTR）**：若配置了 `reverse_zone`（如 `0.250.10.in-addr.arpa.`），自动为落在该网段内的静态 `A` 记录和有效动态租约生成 `PTR` 记录（静态显式 `PTR` 优先，其次静态 `A` 推导，最后动态租约推导）。

---

## 4. `turntf` 服务端详细设计（阶段 1）

### 4.1 依赖与配置结构

- 在 `turntf/go.mod` 引入 `github.com/miekg/dns`（纯 Go，零 CGO 依赖，完整支持 UDP/TCP/EDNS0/AXFR/NOTIFY）。
- 在 `cmd/turntf/config.go`、`config.example.toml` 中新增 `[services.dns]` 配置段：

```toml
[services.dns]
# 是否启用内置权威 DNS 服务；默认关闭。启用时要求 [cluster.kv_consensus].enabled = true。
enabled = false
# 同时监听 UDP 和 TCP 的静态地址，如 "127.0.0.1:5353" 或 "10.250.0.53:53"。
listen_addr = "127.0.0.1:5353"
# 权威管理的正向域名（配置时有无尾点均可，内部统一规范化为小写尾点形式）。
zone = "turntf."
# 存放静态/自定义 DNS 记录的 Raft KV 数据库名；默认 "dns"。
kv_database = "dns"
# 可选：存放 turntf-tun 动态租约（leases/by-ip/）的 KV 数据库名；留空则不联动动态租约。
overlay_database = ""
# 静态记录默认 TTL（秒）；默认 60。
default_ttl = 60
# 动态租约记录默认 TTL（秒）；默认 30。
dynamic_ttl = 30
# 可选：自动生成 PTR 的反向区域，如 "0.250.10.in-addr.arpa."；留空关闭反向解析。
reverse_zone = ""
# 允许执行 TCP AXFR 区域传送的客户端 CIDR 白名单；为空时拒绝所有 AXFR。
axfr_allowed_cidrs = ["127.0.0.1/32", "::1/128"]
# 可选：KV 变更时主动发送 DNS NOTIFY 的下游 DNS 地址列表，如 ["127.0.0.1:53"]。
notify_targets = []
```

- **配置校验规则**：
  - `enabled == false` 时跳过所有校验且不启动任何监听或后台 goroutine。
  - `enabled == true` 时：
    - 必须同时启用 `cluster.kv_consensus.enabled = true`，否则启动报错（避免空运行返回错误数据）。
    - `listen_addr` 必须能通过 `net.SplitHostPort` 解析且端口在 `1..65535`。
    - `zone` 非空且为合法域名；`kv_database` 非空；`default_ttl`、`dynamic_ttl` 在 `1..86400` 之间。
    - `axfr_allowed_cidrs` 中每项必须是合法 CIDR（`netip.ParsePrefix`）。
    - `notify_targets` 中每项必须是合法 `host:port`。

### 4.2 `internal/kv/fsm.go` 最小必要增强

为了让 DNS 模块高效、无遗漏地感知状态机变化，仅需对 `internal/kv/fsm.go` 做两处极小且完全向后兼容的补充：

1. **增加 `Revision() uint64`**：
   ```go
   func (f *FSM) Revision() uint64 {
       f.mu.RLock()
       defer f.mu.RUnlock()
       return f.state.Revision
   }
   ```
2. **`FSM.Restore` 通知 watchers**：在 `Restore()` 更新 `f.state = normalizeState(s)` 并释放写锁前（或读出最新 `revision` 后），向所有 `f.watchers` 非阻塞发送一条 `Change{Revision: rev, Op: "restore"}`，确保节点通过 Raft 快照恢复后也能触发 `DNS NOTIFY`。
3. **在 `cluster.Manager` 暴露只读访问接口**：新增 `KVFSM() *kv.FSM`（或定义轻量只读接口 `type KVStateSource interface { Revision() uint64; State() kv.State; Watch(database, prefix string) kv.Watch }`），供 `internal/dns` 解耦依赖、便于单元测试直接注入假 FSM。

### 4.3 包结构设计（`turntf/internal/dns/`）

建议新增独立内部包 `internal/dns/`，职责清晰：

- `config.go`：`Config` 结构体、默认值填充、规范化与严格校验。
- `snapshot.go`：从 `KVStateSource` 构建不可变内存快照 `zoneSnapshot`（静态记录解析、动态租约筛选与冲突裁决、PTR 推导、SOA Serial 单调递增保证、确定性排序的 AXFR 记录列表）。
- `handler.go`：标准 `dns.Handler` 实现（权威查询、CNAME 展开防环、NODATA vs NXDOMAIN、通配符匹配、REFUSED、TCP AXFR 白名单校验与分片流式响应）。
- `notify.go`：`Watch` + `nextExpiry` 驱动的去抖 `DNS NOTIFY` 发送循环（500ms 合并窗口、短超时异步发送、单目标失败不影响其他目标）。
- `server.go`：`Server` 生命周期管理（同时启动 UDP/TCP 监听、优雅 `Close()`、统计指标 `Stats()` 快照）。

### 4.4 无锁快照与 SOA Serial 单调性细节（关键防坑）

1. **只读内存快照缓存**：
   - `zoneSnapshot` 包含：
     - `kvRevision uint64`
     - `serial uint32`
     - `nextExpiry time.Time`（当前所有未过期动态租约中最早的 `ExpiresAt`；若无动态租约则为零值）
     - `zones map[string]*compiledZone`（覆盖正向 `zone` 和可选 `reverse_zone`）
   - 查询热路径：
     ```go
     snap := s.snapshot.Load()
     if snap == nil || snap.kvRevision != s.source.Revision() || (!snap.nextExpiry.IsZero() && !now.Before(snap.nextExpiry)) {
         snap = s.rebuildSnapshot(now)
     }
     ```
   - `rebuildSnapshot` 内部加 `rebuildMu` 做双检锁定（double-checked locking），单次重建仅耗时微秒级；其余 99.99% 查询完全无锁直读 `atomic.Pointer`！
   - **为什么不依赖 `Watch` 增量改缓存？** 因为 `FSM.Apply` 对 `txn` 事务通知的 `Change.Key` 为空，且通道满 64 会丢通知；以 `FSM.Revision()` 为准全量重建不可变快照彻底消灭任何脏缓存或丢事件 bug。

2. **SOA Serial 严格单调递增**：
   - 仅靠 `kvRevision` 无法反映“没有新 KV 写入但某条动态租约刚刚自然过期”的情况。
   - 在 `Server` 中保存 `lastSerial uint32` 和 `lastContentHash [32]byte`（对编译后所有区域 RR 字节做 SHA-256）：
     - 每次重建快照时，若内容哈希未变，保持 `lastSerial` 不变（避免无意义的 AXFR 和 NOTIFY）；
     - 若内容哈希变化，取 `next := uint32(kvRevision)`，若 `next == 0 || next <= lastSerial`（或 RFC 1982 序列号比较未前进），则 `next = lastSerial + 1`（跳过 0），更新 `lastSerial = next`。
   - 这样既能直接反映 Raft revision，又保证动态租约自然过期时下游 Secondary Zone 也能正确识别 Serial 递增并触发同步！

### 4.5 权威查询语义规范（RFC 1034 / 1035 / 4074）

处理单次查询 `q := req.Question[0]`：

1. **Opcode 检查**：仅支持 `OpcodeQuery`，其他返回 `RcodeNotImplemented`。
2. **AXFR 分流**：若 `q.Qtype == dns.TypeAXFR`：
   - UDP 请求直接返回 `RcodeRefused`（RFC 5936 要求 AXFR 仅走 TCP）。
   - TCP 请求校验 `w.RemoteAddr()` 是否命中 `axfr_allowed_cidrs`，未命中返回 `RcodeRefused`；命中且 `q.Name` 为本服务管理的 Zone 根域名时，通过 `chan *dns.Envelope` 发送 `[SOA, ...sorted RRs..., SOA]`。
3. **Zone 归属检查**：找出 `q.Name`（小写规范化）匹配的最长受管 Zone（正向 `zone` 或 `reverse_zone`）。未匹配任何受管 Zone 时，直接返回 **`RcodeRefused`**（`AA=0`），绝不执行递归。
4. **响应头设置**：`Authoritative = true`（`AA=1`），`RecursionAvailable = false`（`RA=0`）。
5. **记录查找**：
   - 精确匹配 `q.Name`；若未命中，尝试最左标签通配符匹配（如查 `foo.home.turntf.` 尝试 `*.home.turntf.`，仅在无更具体子树存在时生效）。
   - **命中 `CNAME`**：若节点有 `CNAME` 且 `q.Qtype != dns.TypeCNAME` 且 `q.Qtype != dns.TypeANY`，将 `CNAME` 加入 `Answer`，并在本 Zone 内追链（最多 8 跳，维护 visited 防环）把目标的匹配类型记录也加入 `Answer`。
   - **命中请求类型**（含 `ANY`）：填入 `Answer`，返回 `RcodeSuccess`。
   - **NODATA（关键！）**：域名存在（包括存在其他类型记录，例如有 `A` 但查 `AAAA`，或者属于空非终端节点 Empty Non-Terminal），返回 **`RcodeSuccess`**（`NOERROR`）、空 `Answer`，并在 `Ns`（Authority）段放入本 Zone 的 `SOA` 记录。
   - **NXDOMAIN**：域名完全不存在，返回 **`RcodeNameError`**（`NXDOMAIN`），并在 `Ns` 段放入 `SOA` 记录。
6. **UDP 截断**：遵循 EDNS0 客户端声明的 UDP payload size（默认 512B，最大 4096B），超出时设置 `Truncated = true`（`TC=1`），由客户端自动重试 TCP。

### 4.6 变更主动 `DNS NOTIFY` 机制

- 仅当 `len(cfg.NotifyTargets) > 0` 时启动后台 `notifyLoop(ctx)`。
- 触发源：
  1. `fsm.Watch("", "")` 收到 `kv_database`、`overlay_database` 或 `restore` 的任意变更；
  2. 若当前 `zoneSnapshot.nextExpiry` 非零，设置定时器在 `nextExpiry` 到达时唤醒一次（确保动态租约过期也能通知下游）。
- **500ms 去抖合并**：收到信号后启动 500ms 计时器，窗口内的多次连续 KV 写入合并为一次检查；到期后调用 `rebuildSnapshot(now)`，仅当某个 Zone 的 `serial` 确实相比上次通知发生递增时，才向每个 `notify_target` 异步发送标准 `dns.Msg.SetNotify(zoneName)`（带 2 秒超时，UDP 优先，失败记录 `Warn` 日志不阻塞）。
- **丢事件兜底**：启用 NOTIFY 时每秒核对一次本机 revision 和快照 serial，覆盖 Watch 缓冲区溢出以及查询先行重建快照的情况；该检查只读取本机内存。各目标并发发送，同一批发送完成后再处理下一批，避免故障目标导致后台任务持续堆积。

### 4.7 接入 `cmd/turntf/serve.go` 与运维可观测性

- 在 `serveRuntime` 中（`manager.Start(runCtx)` 之后）：
  - 若 `cfg.Services.DNS.Enabled` 为真，使用 `manager.KVFSM()` 创建并启动 `dns.NewServer(cfg.Services.DNS, manager.KVFSM())`，注册 `defer dnsServer.Close()`；监听错误汇入现有 `errCh`。
- 暴露可观测性（`/ops/status` 与 `/metrics`）：
  - `/ops/status` 新增 `dns` 节：`enabled`、`listen_addr`、`zone`、`reverse_zone`、`zone_serial`、`static_records`、`dynamic_records`、`queries_total`、`axfr_total`、`notify_total`。
  - `/metrics` 新增：
    - `turntf_dns_queries_total{qtype,rcode,proto}`
    - `turntf_dns_axfr_total{result}`
    - `turntf_dns_notify_total{result}`
    - `turntf_dns_zone_records{source}`（`static` / `dynamic`）
    - `turntf_dns_zone_serial{zone}`

---

## 5. `app/turntf-tun` 动态租约自报主机名设计（阶段 2）

> 本阶段位于独立 submodule `app/turntf-tun`，应在阶段 1 服务端上线后再实施与发布。

### 5.1 配置扩展（`app/turntf-tun/internal/tun/config.go`）

在 `OverlayConfig` 新增：

```yaml
overlay:
  enabled: true
  database: "overlay-production"
  pool_start: "10.250.0.10"
  pool_end: "10.250.0.250"
  lease_duration: "10m"
  # 自报的 DNS 主机名（单标签，如 "laptop-alice"）；
  # 留空时若 register_hostname 为 true，可自动取 os.Hostname() 并规范化。
  hostname: ""
  # 是否在动态租约中写入主机名供 DNS 解析；默认 true。
  register_hostname: true
```

- **主机名规范化与校验**：
  - 若 `hostname` 显式配置：严格校验合法性（1–63 位小写 `[a-z0-9-]`，不以 `-` 开头/结尾，不含 `.`），非法直接报错退出。
  - 若 `hostname` 留空且 `register_hostname` 为 true：取 `os.Hostname()` 首个 `.` 之前的部分，转小写并将非法字符替换为 `-`、截断至 63 字符；若结果仍为空则跳过注册并打 `Warn` 日志。

### 5.2 原子申请、续租与释放（`app/turntf-tun/internal/tun/kvclient.go` & `dynamic.go`）

1. **修复既有格式不一致**：
   - `overlayLease` 结构体拆分保存纯 IP `IP string`（如 `"10.250.0.10"`）和接口地址 `Address string`（`"10.250.0.10/32"`），以及 `Hostname string`、`NameKey string`（`"leases/by-name/<hostname>"`）。
   - 修复 `renew()`（原 L131）写回 JSON `address` 字段时误带 `/32` 的问题，统一写纯 IPv4 字符串 `lease.IP`。
2. **申请租约（`acquire()`）原子抢占 IP + 主机名**：
   - 若启用了主机名注册：
     - 先读取 `nameKey := "leases/by-name/" + hostname`：
       - 若不存在：事务 `compare` 条件追加 `{"key": nameKey, "exists": false}`。
       - 若已存在：解析 JSON：
         - 若归属同一 `(node.NodeID, node.UserID)` 或已过期（`expires_at <= now`）：`compare` 条件追加 `{"key": nameKey, "revision": nameEntry.ModRevision}`（允许本人重连覆盖或回收过期名）。
         - 若被其他活跃节点持有（`expires_at > now` 且身份不同）：明确返回错误 `ErrOverlayHostnameConflict`（禁止覆盖他人域名）。
     - 在选定空闲/过期 IP 后，在同一笔 `/kv/{db}/txn` 中同时 `puts`：
       - `leases/by-ip/<ip>`（含 `node_id`、`user_id`、`address`、`hostname`、`expires_at`）
       - `leases/by-name/<hostname>`（含 `node_id`、`user_id`、`address`、`expires_at`）
3. **续租（`renew()`）原子刷新双键**：
   - 在同一笔 `/kv/{db}/txn` 中校验并同时刷新 `leases/by-ip/<ip>` 与 `leases/by-name/<hostname>` 的 `expires_at`（保持两者过期时间一致）。
4. **优雅释放（`releaseLease()`）**：
   - 进程退出时在同一笔 `/kv/{db}/txn` 中按当前 `ModRevision` 删除 `leases/by-ip/<ip>` 和 `leases/by-name/<hostname>`，使 DNS 记录随节点下线秒级消失并立即触发 `DNS NOTIFY`。
5. **对端发现优化（`discoverOverlayPeers`）**：
   - 解析 `leases/by-ip/` 时，若 `v.Hostname != ""`，可将 `PeerConfig.Name` 优先设为 `v.Hostname`（回退 `v.Address`），日志与诊断更易读。

---

## 6. 受影响文件清单

### 阶段 1（`turntf/` 服务端）

| 文件路径 | 改动摘要 |
| --- | --- |
| `turntf/go.mod`, `go.sum` | 新增 `github.com/miekg/dns` 依赖 |
| `turntf/internal/kv/fsm.go` | 新增 `Revision() uint64`；`Restore()` 通知 watchers |
| `turntf/internal/cluster/manager_kv_api.go` | 暴露只读 `KVFSM() *kv.FSM` |
| `turntf/internal/dns/config.go`（新增） | DNS 配置结构、默认值与严格校验 |
| `turntf/internal/dns/snapshot.go`（新增） | 静态记录 + 动态租约解析、冲突裁决、PTR 推导、单调 Serial |
| `turntf/internal/dns/handler.go`（新增） | 权威 UDP/TCP 查询、CNAME 追链防环、NODATA/NXDOMAIN、TCP AXFR 白名单 |
| `turntf/internal/dns/notify.go`（新增） | 500ms 去抖 `DNS NOTIFY` 推送（KV 变更 + 动态租约过期唤醒） |
| `turntf/internal/dns/server.go`（新增） | UDP/TCP 监听生命周期与指标统计 |
| `turntf/cmd/turntf/config.go` | 解析与校验 `[services.dns]` |
| `turntf/cmd/turntf/serve.go` | 按配置启停内置 DNS 服务，并接入指标 |
| `turntf/internal/app/operations.go`, `internal/api/operations.go` | `/ops/status` 与 `/metrics` 暴露 DNS 状态和指标 |
| `turntf/config.example.toml` | 补充 `[services.dns]` 配置示例与注释 |

### 阶段 2（`app/turntf-tun` 独立仓库）

| 文件路径 | 改动摘要 |
| --- | --- |
| `app/turntf-tun/internal/tun/config.go` | `OverlayConfig` 新增 `hostname`、`register_hostname` 与校验 |
| `app/turntf-tun/internal/tun/kvclient.go` | 原子维护 `leases/by-ip/` + `leases/by-name/`，修复 `renew()` 的 `/32` 写入问题 |
| `app/turntf-tun/internal/tun/dynamic.go` | `dynamicLeaseValue` 增加 `Hostname`、`releaseLease` 双键释放 |

---

## 7. 测试与验收计划

### 7.1 阶段 1 单元测试与集成测试（`turntf/`）

1. **配置校验测试**：启用 DNS 但未启用 KV 共识报错；非法 `listen_addr`、非法 CIDR、非法 Zone 报错。
2. **权威查询全覆盖测试**：
   - `A`、`AAAA`、`CNAME`（含多跳追链与环路防护）、`TXT`（含 >255B 分段）、`SRV`、`PTR`、`SOA`、`NS`、通配符 `*.sub.turntf.`。
   - **NODATA vs NXDOMAIN**：查存在 `A` 但无 `AAAA` 的域名必须返回 `NOERROR` + Authority SOA；查不存在域名返回 `NXDOMAIN` + Authority SOA；查外部域名（如 `example.com.`）返回 `REFUSED`。
3. **静态与动态租约合并测试**：
   - 动态租约正常解析正向 `A` 与反向 `PTR`，兼容带 `/32` 后缀的 `address`。
   - 静态记录覆盖同名动态租约；动态租约超过 `expires_at` 后**无需 KV 删除事件**即自动返回 `NXDOMAIN` 且 `SOA Serial` 单调递增。
   - 两个未过期动态租约同名冲突时裁决确定性一致。
4. **AXFR 与 NOTIFY 测试**：
   - UDP `AXFR` 返回 `REFUSED`；未命中 `axfr_allowed_cidrs` 的 TCP `AXFR` 返回 `REFUSED`；白名单内 TCP `AXFR` 返回以相同 `SOA` 首尾包裹的完整区域记录。
   - 连续写入 5 条 KV 记录，验证 `notify_targets` 的本地测试监听端仅收到 1 次去抖后的 `DNS NOTIFY`，且随后发起 `AXFR` 拉到最新记录与递增 `Serial`。
5. **真实三节点 Raft 集成测试**：在 Leader 写入静态记录和动态租约，验证 Follower 节点本地 DNS 端口无需转发即可毫秒级解析新记录。

```bash
cd /root/dev/sys/turntf/turntf
GOWORK=off go test -race ./internal/kv ./internal/dns ./cmd/turntf -count=1
GOWORK=off go test ./... -count=1
```

### 7.2 阶段 2 单元测试（`app/turntf-tun`）

- 主机名规范化与非法名校验；
- 动态申请/续租/释放原子双键事务验证；
- 不同用户抢占同一活跃主机名返回冲突错误；原用户重连或租约过期后允许重新获取。

### 7.3 线上接入验收示例（Technitium）

1. 在 `turntf` 节点启用 `[services.dns]`（如映射 `10.250.0.53:53` 或 `127.0.0.1:5353`），向 Raft KV 的 `dns` 库导入现有 6 个站点静态记录（`kr`/`cc`/`kiwi`/`home`/`cn`/`sg`/`router`）。
2. 在 home 旁路由验证 `dig @127.0.0.1 -p 5353 home.turntf A`、`AAAA`（返回 `NOERROR` 空答）和 `AXFR`。
3. 在 Technitium 将 `turntf` 区域切换为 Conditional Forwarder 或 Secondary Zone（指向该静态地址），从 LAN 终端验证全部站点解析及动态测试节点上下线秒级生效。
