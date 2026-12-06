# 空闲流量优化说明

本次实现对应 [设计方案](idle-traffic-optimization-plan.md)，仅调整服务端、配置和文档。集群协议升级为 `mesh-v1alpha4`；`.proto`、客户端协议版本和 SDK 保持不变。

## 发布约束

`mesh-v1alpha4` 拒绝旧集群协议，请在备份配置和数据后停止所有 core 节点，统一更新并启动。回滚也需统一切回原版本及原配置。不要覆盖升级期间新写入的数据。

所有传输的 `NodeHello` 继续校验共享密钥。TCP+mTLS 还必须将证书身份与 Hello 的节点 ID 绑定；完成握手后的业务帧省略应用层 HMAC，由 TLS 提供完整性保护。WSS、ZeroMQ 和 libp2p 继续逐帧签验。

## 默认行为

| 流量来源 | 默认策略 |
| --- | --- |
| KV Raft | 心跳超时 6000ms、选举超时 6000ms、Leader lease 3000ms、Commit 超时 1000ms；多跳共识使用二进制 v1 |
| 链路探测 | 初始/不稳定 2s；稳定主连接 10s；健康且空闲的备用连接 30s；失联上限 90s |
| WSS 保活 | 45s 检查一次，最近 40s 有收发则跳过 Ping；读超时 135s，二进制数据和 Pong 续期 |
| 拨号 | 失败指数退避至 60s，附加 ±20% 抖动；通过握手后的连接断开会重置退避 |
| 拓扑 | 普通质量变化按 30s 合并；阈值 25ms 或 30%；每 300s 重放上次已发布版本；故障信号即时发布；转发失败在邻居邮箱内退避重试 |
| 成员发现 | 邻接变化后 1s 去抖广播，300s 保底广播；每个远端节点只发一份 |
| 在线状态 | 50ms 增量；全网（含多跳）60s 摘要；不一致才修复全部 16 个权威分片 |
| 反熵 | 600s 周期，由较小节点 ID 发起；清洁且无进展时跳过，最长 1h 兜底；修复后仍不一致则分区退避 |
| 直连 | 发送顶层信封，避免 `ForwardedPacket` 二次编码；多跳和携带消息轨迹的复制仍走转发路径 |
| HTTP | 协商 gzip 后压缩至少 512B 的文本/JSON；升级连接、SSE、watch、HEAD、OPTIONS 透传 |

Raft 的四个配置位于 `[cluster.kv_consensus]`：

```toml
heartbeat_timeout_ms = 6000
election_timeout_ms = 6000
leader_lease_timeout_ms = 3000
commit_timeout_ms = 1000
```

`heartbeat_timeout_ms`、`election_timeout_ms`、`leader_lease_timeout_ms` 范围为 100–60000ms，`commit_timeout_ms` 范围为 50–60000ms；选举超时不得小于心跳超时，lease 不得大于心跳超时。生产默认值意味着故障切主约需数秒至十余秒，空闲时 follower 获知最后提交索引的广播间隔为 1–2 秒（新写入仍即时复制）；直接调用 `kv.NewNode` 且不指定超时仍沿用 Raft 原始默认值。

拓扑重放与转发共用每邻居的有界邮箱，同一来源只保留最新版本。发送失败的公告会退避重试，保证同版本去重不会让多跳下游永久漏掉公告；建连读取也不会被同步发送整份拓扑缓存阻塞。查询直连路径保留备用连接的健康资格复查，样本新鲜窗口适配新的 30s 备用探测周期。

## 观测和验收

`/ops/status` 的 `mesh.metrics.wire_traffic` 按信封类型、传输、方向报告进程启动以来的累计帧数和字节数，`mesh.metrics.dial_failures` 报告拨号失败次数。`/metrics` 对应输出：

```text
turntf_mesh_wire_frames_total{envelope_type="...",transport="...",direction="tx|rx"}
turntf_mesh_wire_bytes_total{envelope_type="...",transport="...",direction="tx|rx"}
turntf_mesh_dial_failures_total{transport="..."}
```

字节数取实际发送成功或接收解码成功的编码帧长度，包含应用层签名和转发封装，不包含 TLS、TCP/IP、WSS 控制帧或握手流量。握手失败前已解码的帧也计入接收；失败发送不计入成功发送计数。集群汇总时只加 `tx` 或只加 `rx`，同时相加会重复计算同一链路数据。

六节点全互联拓扑回放测试使用真实编码与发送路径，分别回放原转发规则和裁剪规则：每轮六个来源的公告从 150 帧降至 30 帧，拓扑编码字节约降低 80%。这一结果只覆盖拓扑泛洪。设计方案的纯空闲总流量下降 90%–95% 是上线验收目标，需要以相同拓扑、业务负载和时间窗，比较发布前后的指标增量及宿主机接口字节数。

上线后至少采集 180s 稳态窗口，检查时钟 `trusted`、写入闸门就绪、复制追平、KV voter 选主与读写、消息/在线状态一致，以及 HTTP gzip。新增或重连节点应及时收敛，主动断开主链路后应恢复快探测并切换路径。持续快照不匹配时检查分区退避告警和事件进展，按既有运维流程确认修复原因。

## 本地验证

在服务端仓库目录执行：

```bash
GOWORK=off go test -race ./internal/kv ./internal/mesh ./internal/cluster ./internal/api -count=1
GOWORK=off go test ./... -count=1
GOWORK=off go build -o /tmp/turntf-idle-optimization ./cmd/turntf
GOWORK=off ./scripts/smoke.sh /tmp/turntf-idle-optimization
```

回归覆盖直连/多跳及轨迹保留、各传输的签验边界、线缆指标、拨号退避、稳定探测恢复、拓扑裁剪与失败重试、全网 presence 摘要修复、反熵清洁跳过及实际 deadline 调度、gzip 和 WS/SSE 透传。
