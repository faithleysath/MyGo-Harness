# ADR-0014: 按需绑定 QUIC、四平面 ALPN 与分平面线编码（`postcard` + 原始体 vs JSON）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`9d0d8ad`（单机按需绑定 QUIC）→ `d332465` / `d3d654d`（能力面 `cap` 与执行面 `exec` 分离）→ `e9a72ef`（原始体直传 + 统一 2 MiB 分块 + `wire_version` 防呆）→ `3066e8f`（数据面帧头切 `postcard` v3）→ `CLUSTER_WIRE_VERSION = 4`（`mygo/join/1` 准入重名加后缀、默认双栈固定 `UDP 26947`、四层公网地址自愈、`domain` SRV/A/AAAA 解析与 1 跳同伴信令打洞/私有中继）→ `CLUSTER_WIRE_VERSION = 5`（[ADR-0018](0018-pq-root-admin-governance-and-acl-cluster.md)：握手切 `postcard` + `ML-DSA-65` 后量子双向签名鉴权、首字节前导版本守门、`GovSync` 高优先级治理同步与四平面 ACL 强校验）→ `CLUSTER_WIRE_VERSION = 6`（[ADR-0020](0020-multi-parent-context-graph-and-agent-profiles.md)：多父上下文图与 `session_mut` 向量同步）→ `2b73add` / `CLUSTER_WIRE_VERSION = 7`（纯 Rust UDP NAT4/CGNAT 主动打洞、`PunchOffer`/`PunchAnswer` 信令与 `MYGONAT4` `CustomTransport` 直连升级）→ `CLUSTER_WIRE_VERSION = 8`（零依赖手写 `portmap.rs` 路由器端口映射/IPv6 开孔 + 集群公网/NAT1 节点按需鉴权私有双端口 STUN 见证 `WitnessOpen`/`WitnessEcho` 与 RFC 5780 过滤级别自检）
- **相关位置**：`src/cluster/net.rs`、`src/cluster/gov.rs`、`src/cluster/crypto.rs`、`src/cluster/relay.rs`、`src/cluster/punch.rs`、`src/cluster/portmap.rs`、`src/cluster/dns.rs`、`src/cluster/stun.rs`、`src/cluster/sync.rs`、`src/cluster/cap.rs`、`src/cluster/exec.rs`、`src/cluster/ledger.rs`

## 背景与问题

MyGo 采用“单机即 1 节点集群”的统一代码模型，但单机用户不应为未启用的集群网络支付端口占用、打洞心跳与内存开销；组网后又同时承载四类特性截然不同的流量（大批量历史同步、跨机文件/命令/HTTP/MCP 转发、低频占有探测与实时 SSE 中继、新成员入群准入）。早期全线用 JSON 编码同步帧时，JSON 条目正文嵌进外层 JSON 会触发双重转义与拷贝，成千上万条元数据也在帧头里反复序列化英文字段名。

## 决策

1. **单机按需延迟绑定 QUIC + 默认双栈固定端口（`UDP 26947`）**：节点启动默认处于 `standalone` 单机态；未传 `--cluster-bind` 且尚未入群时，`iroh` 端点仍通过 `OnceCell` 延迟到首次 `POST /cluster/init` 或 `POST /cluster/join` 才绑定 UDP 端口；日常写库经 `known_peer_count() == 0` 原子快路径零开销跳过集群逻辑。真正开网时默认优先双栈绑定 `0.0.0.0:26947` + 可选 `[::]:26947`（被占则自动顺延 50 个端口，必要时回退随机端口；`--cluster-bind` 仍可显式覆盖，`--cluster-public-addr` 可显式宣告公网地址），确保防火墙放行规则与同伴地址缓存跨重启长期有效。
2. **无外部基础设施自给自足（四层公网地址自愈 + 动态域名解析 + 1 跳同伴信令/中继）**：
   - **公网地址自愈**：依次结合本机公网网卡 IPv4/IPv6、`iroh` QAD、按需零依赖 RFC 5389 公共 STUN 冷启动探测、以及已鉴权握手/PEX 中的 Peer-STUN 回告（`observed_addr`）与 `local_node.last_public_addrs` 持久化（重启时仅恢复与当前绑定端口一致的 1:1 NAT/静态映射地址，同时 `upsert_peer_with_live` 合并保留实连直连地址，绝不被 1:1 NAT 云主机失忆后的内网列表覆盖）；
   - **可选动态域名（`domain`）**：节点可配置 DDNS 域名并随 `meta_seq` 与邀请码同步；拨号/入群时优先查 `_mygo._udp.<domain>` 的 RFC 2782 SRV 记录获取目标与端口，无 SRV 时解析 `A/AAAA` 并沿用先前记住的端口或默认 `26947`；
   - **零依赖路由器端口映射（`src/cluster/portmap.rs`）**：仅集群非 `local_only` 态按需启动，按 **PCP（RFC 6887）→ NAT-PMP（RFC 6886）→ UPnP IGDv2/v1** 顺序为本机绑定 UDP 端口申请 IPv4 映射与 IPv6 防火墙开孔（严格锁定本地 LAN 网关 IPv4 防 SSRF，仅当返回全局 IPv4 时注入 `endpoint.add_external_addr`，CGNAT 地址仅保留租约以剥离家内二次 NAT，停机主动释放租约）；
   - **对等 1 跳同伴信令打洞与私有中继（`PeerRelayTransport`）+ 集群私有双端口见证 + 纯 Rust UDP NAT4/CGNAT 主动打洞（`Nat4DirectTransport`）+ 分级 `ClusterPathSelector`**：零新 crate 复用 `iroh` 内置 `unstable-custom-transports`。任意同时直连双方的在线同伴经 `CLUSTER_ALPN` 单向流（严格 1 跳 `OP_FORWARD` → `OP_DELIVER` 防环路、有界队列满即丢包）转发端到端加密 QUIC 包；集群中直连公网 IPv4 或经跨 IP 零放大回包验证的真 NAT1（Full Cone）节点支持按需响应 `WitnessOpen`/`WitnessEcho` RPC，在 5 秒窗口内临时开启双端口（优先 `p2p+1`/`p2p+2` 兼容云安全组窄放行）30 字节 1.0x 鉴权反射器，供同伴无中心完成低延迟 ADM/APDM 判定与 NAT1/NAT2/NAT3 过滤级别自检；若双方陷入 Relay / PeerRelay 超过 5 秒且仍无原生直连，由 `local_node_id < peer_node_id` 一侧优先借私有双端口见证叠加国内+海外公共 STUN 完成硬件画像（ADM/APDM、5G 准锥形与 Split-EIM、多板卡、半卡回绕多队列、二进制/十进制千基/非对齐紧凑 PBA 与 Multi-PBA、GCD 模数同余）并经 `CLUSTER_ALPN` 交换 `PunchOffer`/`PunchAnswer` 按半程 RTT 对齐起打时刻，执行 9 路正交 UDP 求解与 RFC 9443 非 QUIC 控制帧（`[0x19, 0x4E, 0x34, sub]`）三步锁洞，将打通的 UDP 洞注入 `MYGONAT4` `CustomTransport` 供 QUIC 及 `CAP`/`EXEC` 复用；路径优先级固定为 **原生 IPv6/IPv4 > `direct_nat4`（`PrimaryIp + 1ms`）> n0 官方 Relay > 集群同伴转发**，单机态与原生直连态零额外探测与 socket 开销，洞断自动回退中继。
3. **四条正交 QUIC ALPN 平面 + 后量子双向挑战握手（当前 `CLUSTER_WIRE_VERSION = 8`）**：按职责隔离为 `mygo/cluster/1`（优先 `GovSync` 治理同步、CRDT 数据面、同伴信令转发单向流、`PunchOffer`/`PunchAnswer` NAT4 打洞信令与 `WitnessOpen`/`WitnessEcho` 私有见证协商，同伴转发受 `allow_relay` ACL 门控）、`mygo/cap/1`（受双方原语 ACL 与目标本地天花板约束的跨机宿主机能力与流式句柄）、`mygo/exec/1`（仅限具备 `exec.run`/`exec.control` 权限节点的 1-hop 占有白板、敲门探测、控制转发与共享 SSE 中继）、`mygo/join/1`（一次性入群券准入）。握手帧 `AuthMsg` 为前导 2 字节 `wire_version` + `postcard` 二进制编码，并以 `ML-DSA-65` 双向签名绑定 `(cluster_id, alpn, node_id, iroh_endpoint_id, nonces)`（冷启动附带最小 `admission_proof` 供尚未同步治理日志的对端校验），不兼容或已吊销节点握手期当场拒连；其中 `mygo/join/1` 的 `JoinAdmission` 响应按准入 ACL 裁剪已占用的名称清单（对无 `catalog_read`/`secrets_read` 权限的 `Worker` 不暴露集群厂商与共享 MCP 名单），由后来者节点在切入集群的 `apply_join_cluster` 事务内一次性完成重名自动加后缀。
4. **数据面与握手走 `postcard` + 原始体直传 + 2 MiB 分块，动态控制面留 JSON**：
   - `mygo/cluster/1` 的 `RpcReq`/`RpcResp`（含 `GovSync`/`GovDelta`）及 `AuthMsg` 均使用 `postcard` 紧凑编码，解码用 `take_from_bytes` 严拒尾部冗余字节，并严禁在 `postcard` 结构体/枚举上使用 `skip_serializing_if` 或 tagged enum；
   - 不超 1,000,000 B 的条目内联正文以原始 UTF-8 字节紧贴拼入帧二进制体（`inline_payload_len` 定界，零二次转义），超大正文（上限 32 MiB）与附件统一走 **2 MiB 分块**并发传输；
   - 携带动态 `serde_json::Value` 的 `cap`/`exec` 平面刻意留在 JSON，避免“先转 JSON 字符串再塞进 `postcard`”的二次开销。

## 放弃的方案与原因

- **进程一启动就无条件绑定 `iroh` UDP 端口与中继连接**：浪费纯单机用户的端口、常驻内存与后台网络心跳。
- **把默认 UDP 端口留在随机临时端口（`:0`）或在公网节点内嵌完整 `iroh-relay` HTTPS 服务端**：随机端口会让防火墙规则和无 iroh 时的地址缓存随重启失效；内嵌完整 `iroh-relay` 则会引入重依赖并强迫公网机额外开放 TCP 443 与维护证书；基于 `CustomTransport` 的 1 跳同伴转发复用既有 `UDP 26947` QUIC 连接与集群密钥鉴权，零新依赖且零额外端口。
- **引入 TCP 同时打开（TCP Simultaneous Open）作为 NAT4 补充**：集群底座是 QUIC（UDP），在 TCP 之上再包 QUIC 会引发双层拥塞控制雪崩且在不同平台（macOS/Windows/Linux）的 `SO_REUSEPORT` 与防火墙行为高度碎片化；坚持纯 UDP 打洞 + `CustomTransport` 零新依赖、跨平台一致且直接复用既有 QUIC 加密与多路复用。
- **未发 `v1.0` 前就急于把四条 ALPN 升到 `/2`**：首版平白留下历史版本包袱；`wire_version` 握手域绑定已做到精确防呆。
- **把 `cap`/`exec` 也强切 `postcard`**：`postcard` 不直接支持自描述 `serde_json::Value`，强切反而多一次中间 JSON 编解码与堆分配，低频控制调用无收益。
- **继续数据面全线 JSON**：实测 8,193 条剪枝历史同步（`deep_pruned`）切 `postcard` 后再快 **1.25×**（134.0 → 107.2 ms），16 MiB 内联同步累计快 **1.75×**。

## 后果与推翻条件

- **收益**：纯单机零网络监听开销；四平面互不阻塞；数据面同步吞吐显著提升且零新增第三方 crate。
- **代价 / 边界**：`mygo/cluster/1` 线结构体字段顺序是强协议契约，任何增删改序必须同步递增 `CLUSTER_WIRE_VERSION`（正式版后升 ALPN），且严禁再加 `skip_serializing_if`。
- **何时重新评估**：`v1.0` 正式发布后若需多版本集群滚动升级，严格遵循 SemVer + ALPN 递增兼容策略。
