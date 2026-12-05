# ADR-0014: 按需绑定 QUIC、四平面 ALPN 与分平面线编码（`postcard` + 原始体 vs JSON）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`9d0d8ad`（单机按需绑定 QUIC）→ `d332465` / `d3d654d`（能力面 `cap` 与执行面 `exec` 分离）→ `e9a72ef`（原始体直传 + 统一 2 MiB 分块 + `wire_version` 防呆）→ `3066e8f`（数据面帧头切 `postcard` v3）→ `CLUSTER_WIRE_VERSION = 4`（`mygo/join/1` 准入重名加后缀、默认双栈固定 `UDP 26947`、四层公网地址自愈、`domain` SRV/A/AAAA 解析与 1 跳同伴信令打洞/私有中继）
- **相关位置**：`src/cluster/net.rs`、`src/cluster/relay.rs`、`src/cluster/dns.rs`、`src/cluster/stun.rs`、`src/cluster/sync.rs`、`src/cluster/cap.rs`、`src/cluster/exec.rs`、`src/cluster/ledger.rs`

## 背景与问题

MyGo 采用“单机即 1 节点集群”的统一代码模型，但单机用户不应为未启用的集群网络支付端口占用、打洞心跳与内存开销；组网后又同时承载四类特性截然不同的流量（大批量历史同步、跨机文件/命令/HTTP/MCP 转发、低频占有探测与实时 SSE 中继、新成员入群准入）。早期全线用 JSON 编码同步帧时，JSON 条目正文嵌进外层 JSON 会触发双重转义与拷贝，成千上万条元数据也在帧头里反复序列化英文字段名。

## 决策

1. **单机按需延迟绑定 QUIC + 默认双栈固定端口（`UDP 26947`）**：未传 `--cluster-bind` 且 `cluster_peers` 为空时，`iroh` 端点仍通过 `OnceCell` 延迟到首次 `POST /cluster/invite` 或 `join` 才绑定 UDP 端口；日常写库经 `known_peer_count() == 0` 原子快路径零开销跳过集群逻辑。真正开网时默认优先双栈绑定 `0.0.0.0:26947` + 可选 `[::]:26947`（被占则自动顺延 50 个端口，必要时回退随机端口；`--cluster-bind` 仍可显式覆盖，`--cluster-public-addr` 可显式宣告公网地址），确保防火墙放行规则与同伴地址缓存跨重启长期有效。
2. **无外部基础设施自给自足（四层公网地址自愈 + 动态域名解析 + 1 跳同伴信令/中继）**：
   - **公网地址自愈**：依次结合本机公网网卡 IPv4/IPv6、`iroh` QAD、按需零依赖 RFC 5389 公共 STUN 冷启动探测、以及已鉴权握手/PEX 中的 Peer-STUN 回告（`observed_addr`）与 `local_node.last_public_addrs` 持久化（重启时仅恢复与当前绑定端口一致的 1:1 NAT/静态映射地址，同时 `upsert_peer_with_live` 合并保留实连直连地址，绝不被 1:1 NAT 云主机失忆后的内网列表覆盖）；
   - **可选动态域名（`domain`）**：节点可配置 DDNS 域名并随 `meta_seq` 与邀请码同步；拨号/入群时优先查 `_mygo._udp.<domain>` 的 RFC 2782 SRV 记录获取目标与端口，无 SRV 时解析 `A/AAAA` 并沿用先前记住的端口或默认 `26947`；
   - **对等 1 跳同伴信令打洞与私有中继（`PeerRelayTransport` + 3 级 `ClusterPathSelector`）**：零新 crate 复用 `iroh` 内置 `unstable-custom-transports`，任意同时直连双方的在线同伴经 `CLUSTER_ALPN` 单向流（严格 1 跳 `OP_FORWARD` → `OP_DELIVER` 防环路、有界队列满即丢包）转发端到端加密 QUIC 包触发原生 QUIC NAT Traversal 打洞；路径优先级固定为 **直连 IPv6/IPv4 > n0 官方 Relay > 集群同伴转发**（按帮手直连 RTT 选最优 1–2 位），打洞一通立刻切回直连，双对称 NAT 或 iroh 宕机时自动兜底。
3. **四条正交 QUIC ALPN 平面 + 握手 `wire_version` 防呆**：按职责隔离为 `mygo/cluster/1`（CRDT 数据面与同伴信令转发单向流）、`mygo/cap/1`（跨机宿主机能力与流式句柄）、`mygo/exec/1`（1-hop 占有白板、敲门探测、控制转发与共享 SSE 中继）、`mygo/join/1`（入群准入）。握手消息 `AuthMsg` 保持轻量 JSON 并携带 `CLUSTER_WIRE_VERSION = 4` 参与双向 BLAKE3 keyed-MAC 域绑定，不兼容节点握手期当场拒连并给出升级提示（`v1.0` 正式发版后再按 `AGENTS.md` 规则 6 随破坏性变更递增 ALPN 版本）；其中 `mygo/join/1` 的 `Admission` 响应额外返回既有集群已占用的节点名与活跃厂商/共享 MCP 的 `(id, name)` 清单（上限 1 MiB），由后来者节点在切入集群的 `apply_join` 事务内一次性完成重名自动加后缀（按 `id != remote_id` 防退群重进误改），确保 [ADR-0004](0004-semilattice-crdt-triggerless-schema-and-typeids.md) 半格律 CRDT 同步路径零额外状态与零收敛污染。
4. **数据面 `postcard` + 原始体直传 + 2 MiB 分块，控制面留 JSON**：
   - `mygo/cluster/1` 的 `RpcReq`/`RpcResp` 帧头复用依赖树中已有的 `postcard`（零新 crate）紧凑编码，解码用 `take_from_bytes` 严拒尾部冗余字节，并移除线结构体上与非自描述二进制冲突的 `skip_serializing_if`；
   - 不超 1,000,000 B 的条目内联正文以原始 UTF-8 字节紧贴拼入帧二进制体（`inline_payload_len` 定界，零二次转义），超大正文（上限 32 MiB）与附件统一走 **2 MiB 分块**并发传输；
   - 握手 `AuthMsg` 与携带动态 `serde_json::Value` 的 `cap`/`exec` 平面刻意留在 JSON，避免“先转 JSON 字符串再塞进 `postcard`”的二次开销。

## 放弃的方案与原因

- **进程一启动就无条件绑定 `iroh` UDP 端口与中继连接**：浪费纯单机用户的端口、常驻内存与后台网络心跳。
- **把默认 UDP 端口留在随机临时端口（`:0`）或在公网节点内嵌完整 `iroh-relay` HTTPS 服务端**：随机端口会让防火墙规则和无 iroh 时的地址缓存随重启失效；内嵌完整 `iroh-relay` 则会引入重依赖并强迫公网机额外开放 TCP 443 与维护证书；基于 `CustomTransport` 的 1 跳同伴转发复用既有 `UDP 26947` QUIC 连接与集群密钥鉴权，零新依赖且零额外端口。
- **未发 `v1.0` 前就急于把四条 ALPN 升到 `/2`**：首版平白留下历史版本包袱；`wire_version` 握手域绑定已做到精确防呆。
- **把 `cap`/`exec` 也强切 `postcard`**：`postcard` 不直接支持自描述 `serde_json::Value`，强切反而多一次中间 JSON 编解码与堆分配，低频控制调用无收益。
- **继续数据面全线 JSON**：实测 8,193 条剪枝历史同步（`deep_pruned`）切 `postcard` 后再快 **1.25×**（134.0 → 107.2 ms），16 MiB 内联同步累计快 **1.75×**。

## 后果与推翻条件

- **收益**：纯单机零网络监听开销；四平面互不阻塞；数据面同步吞吐显著提升且零新增第三方 crate。
- **代价 / 边界**：`mygo/cluster/1` 线结构体字段顺序是强协议契约，任何增删改序必须同步递增 `CLUSTER_WIRE_VERSION`（正式版后升 ALPN），且严禁再加 `skip_serializing_if`。
- **何时重新评估**：`v1.0` 正式发布后若需多版本集群滚动升级，严格遵循 SemVer + ALPN 递增兼容策略。
