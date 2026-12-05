# 08 · 私有集群：无冲突同步与 1-hop 直连协作

前面几篇把单台机器上的会话账本、记账员、JS 沙箱和前端界面都立起来了。可当你手里同时有办公室主机、云端服务器和随身携带的笔记本，想让它们既能各自独立工作，又能在连上网后合成同一套系统，立刻会撞上两个问题：

1. **断网各自改记录、聊对话时，怎么做到连上网不弹出“同步冲突”让我选边？**
2. **连着网时总不能两台机器同时替同一个会话烧双份模型钱，也不能这边正跑着另一边趁手删掉；可要是某台笔记本真的彻底断网成了孤岛，又怎么保证它随时想跑就能跑？**

MyGo Harness 的答案是一脉相承的纯 AP（高可用 + 最终一致）本地优先设计：**所有节点完全对等，数据靠半格律 CRDT + DAG 永远自动合流；执行互斥像一张带敲门确认的合租白板，在 1-hop 直连网状同伴之间直同步占有状态与敲门确认，彻底断网的孤岛直接本地放行。**

```mermaid
flowchart LR
    NodeA["节点 A（对等节点）"]
    NodeB["节点 B（对等节点）"]
    NodeC["节点 C（Runner / 对等节点）"]

    NodeA <-->|"mygo/cluster/1（CRDT 增量同步 + 原始体直传 + 2 MiB 分块）"| NodeB
    NodeA <-->|"mygo/exec/1（1-hop PresenceSync 白板 + CheckOccupancy 探测）"| NodeC
    NodeA -->|"mygo/cap/1 / exec/1（直连控制转发、SSE 中继与跨机能力）"| NodeC
    NodeB <-->|"mygo/cluster/1 & exec/1（全互联直连）"| NodeC
    NodeA -.->|"mygo/join/1（新成员入群轻量准入）"| NodeB
```

---

## 一、从 1 台单机长成多节点群：`mygo/join/1` 与成员发现

在 MyGo Harness 里，**没有“主从/选民/边缘”身份区分，也没有“单机版”和“集群版”两套代码**。

首次开库建表时，程序会在 `local_node` 表里写入本机 Ed25519 身份（`node_id`）、32 字节集群密钥（`cluster_secret`）、持久化目录高水位 `catalog_rev = 0`、随机数据库纪元 `db_epoch` 与 `membership_gen = 1`。这时候你就是一台 **1 节点私有集群**。

- **按需延迟开网与默认双栈固定端口（`UDP 26947`）**：单机启动且未传 `--cluster-bind` 时，连 `iroh` QUIC 端点都通过 `OnceCell` 延迟到真正调用 `POST /cluster/invite` 或 `POST /cluster/join`（或库里已有 `cluster_peers`）才绑定 UDP 端口；日常写库先走 `known_peer_count() == 0` 原子快路径，不碰集群锁、不发唤醒信号，单机吞吐零损耗。开网时默认优先双栈绑定 `0.0.0.0:26947` 与可选 `[::]:26947`（端口被占自动顺延，必要时回退随机端口；支持 `--cluster-bind`、`--cluster-public-addr` 手动覆盖，且可通过 `mygo service status` 与 WebUI 集群页随时查看当前 P2P UDP 端口）。
- **轻量准入入群与握手版本防呆（`JOIN_ALPN = b"mygo/join/1"` + `CLUSTER_WIRE_VERSION`）**：
  1. 任意节点都能随时调 `POST /cluster/invite` 生成邀请码（编码当前集群密钥与节点地址，无状态可复用，直到 `leave`/换群轮换密钥才失效；即便本机正跑着会话也允许）；
  2. 新节点带着邀请码调 `POST /cluster/join`（[src/cluster.rs](../src/cluster.rs) `Cluster::join_cluster`），经 `mygo/join/1` 向邀请方发双向 BLAKE3 keyed-MAC 鉴权请求；四条 `/1` ALPN 握手均校验并域绑定 `CLUSTER_WIRE_VERSION`，线格式不匹配的旧版节点在握手阶段当场拒连并给出明确升级提示；
  3. 邀请方在 `admit_joining_peer`（[src/cluster/net.rs](../src/cluster/net.rs)）确认集群密钥有效后，读取当前集群已占用的节点名（排除接入方自身 `node_id`）及活跃厂商与共享 MCP 的 `(id, name)` 清单，推进 `cluster_peer_states.admitted_ts`（支持把曾被移除的节点重新准入并经 `CatalogSync` 广播全群）并把新同伴登记进 `cluster_peers`，随后回传 `Admission { ok: true, occupied }`；接入方在切入新集群的 `apply_join` 同一事务内，先对重名的本地节点名追加递增后缀（如 `MacBook-Pro-2` 并递增 `meta_seq`），再对 `id` 不同但名字撞车的活跃厂商及全部未删除 MCP（含本机私有 MCP，防后续共享 MCP 同步落地后在本地撞名）追加 ` (<节点名>)` 后缀并推进 `name_ts`/`sync_rev`，最后写入对方名片、切换 `membership_gen` 并在 `POST /cluster/join` 响应里返回 `renamed` 明细（只改展示名不动业务 ID，也不改发往上游的 `model_key`，退群重进同群因 `id` 相同不会误触发）。
- **退群/换群隔离、全网拨号与半连通现实**：
  - 已经入过群的节点如果粘贴不同群的邀请码，必须显式传 `force: true`（否则先返 `409 Conflict` 防误操作）；单独退出当前集群可调 `POST /cluster/leave`（[src/cluster/identity.rs](../src/cluster/identity.rs) `apply_leave`）。两者都会保留全部本机会话与目录数据，原地轮换 32 字节 `cluster_secret`、清空旧 `cluster_peers` / `cluster_peer_states` / 游标 / `mcp_oauth.pending_refresh`、原子递增 `membership_gen` 并调 `net.switch_membership` 切断旧连接，靠 `assert_membership_gen` 把跨世代迟到同步包当场丢弃；
  - 任意两台节点握手连上后，`on_peer_connected` 立刻跑 **PEX（`ExchangePeers`）** 交换自己名片（含可选动态公网 `domain`）、最多 `64` 个已知成员（`MAX_PEX_PEERS`，群上限 `MAX_CLUSTER_PEERS = 256`；入站与出站 PEX 均包在单个 SQLite `s.transaction(...)` 中合并刷盘；超过 `64` 个时经 `sample_peers_for_pex` 保留最近联系的 32 个并对其余同伴随机采样，避免固定按字典序截断长尾成员）、当前在线直连同伴清单 `direct_peers` 以及对端公网观测地址 `observed_addr`（Peer-STUN）。`addr_watch_loop` 会持续监听 `iroh` 的 `endpoint.watch_addr()`（2 秒防抖），网络地址变化后自动唤醒拨号并向在线同伴广播最新地址；`upsert_peer_with_live` 会合并保留当前真实打通的直连 IP（并在对方失忆仅报内网 IP 时保留既有公网地址，防 1:1 NAT 云主机重启后公网地址被覆盖）；若节点配置了动态公网域名 `domain`（[src/cluster/dns.rs](../src/cluster/dns.rs)），拨号与入群时自动先查 `_mygo._udp.<domain>` 的 RFC 2782 SRV 记录取目标和端口，无 SRV 时查 `A/AAAA` 并沿用先前已知端口或默认 `26947`；只要通讯录里出现新节点、新地址或新直连帮手，就会唤醒后台拨号器 `ClusterNet::dial_loop`（平时每 `15` 秒 `RECONNECT_INTERVAL` 也会巡检重拨，单次超时 `10` 秒 `DIAL_TIMEOUT`），并发直连所有未在线的已知同伴；双向同时拨通时，`register_peer_conn` 按 `node_id` 字典序确定性破冰，只留一条主连接；
  - **无外部基础设施自给自足（公网地址四层自愈 + 对等 1 跳同伴信令打洞/私有中继）**：即使 `iroh.link` DNS、n0 官方 Relay 与公共 STUN 全部不可用，集群依然能借群内任意可达节点自动收敛全互联：① 本机公网地址依次由网卡公网 IPv4/IPv6、`iroh` QAD、按需零依赖 RFC 5389 公共 STUN 冷启动探测（[src/cluster/stun.rs](../src/cluster/stun.rs)）、Peer-STUN 回告及 `local_node.last_public_addrs` 持久化（仅在绑定端口匹配时开机 0 秒恢复）四层兜底；② 任意节点只要客观上同时直连两方（完全对等、无需配置角色），就在 PEX 中经 `direct_peers` 自动宣告可做 1 跳帮手，由 [src/cluster/relay.rs](../src/cluster/relay.rs) 基于 `iroh` 内置 `CustomTransport` 在 `CLUSTER_ALPN` 单向流上严格 1 跳（`OP_FORWARD` → `OP_DELIVER` 防环路、有界队列满即丢包）转发端到端加密 QUIC 握手包，立刻拉起 `iroh` 原生 QUIC NAT Traversal 打洞；③ 3 级 `ClusterPathSelector` 始终按 **直连 IPv6/IPv4 > n0 官方 Relay > 集群同伴转发**（多公网节点按帮手直连 RTT 选最优 1–2 位）择优，打洞成功后流量瞬间切回直连，双对称 NAT 或官方中继故障时自动留作私有中继兜底。同时 `net_report_watch_loop` 监听 `iroh` 的 `NetReport`（NATv4/v6 映射类型、UDPv4/v6、各中继延迟与 Captive Portal），`GET /cluster` 实时汇总本机 P2P 监听/公网地址、域名、`NetReport`、`Endpoint::metrics()` 累计打洞/直连/中继流量、HLC 物理时钟偏移（`hlc_drift_ms`），以及与每个在线同伴的 `Connection::paths()` 实时传输统计（`direct`/`relay`/`peer_relay`、远端与本地地址、RTT、带宽估算、CWND、MTU、丢包与拥塞）和同步耗时/错误；数据层 CRDT 同步天然容忍任意半连通与分片合流，而执行控制、占有白板与跨机能力则聚焦简洁可靠的 **1-hop 直连语义**，不叠应用层多跳状态机。
- **全群同步撤权与重新准入（`DELETE /cluster/peers/{node_id}`）**：删除同伴时除清理本机 `cluster_peers`、同步游标、超时 OAuth 刷新委托并断开连接外，还会在 **`cluster_peer_states`** 写入带 HLC 时间戳的 `revoked_ts`（随 `CatalogSync` 全群同步）。所有同伴合并 `revoked_ts > admitted_ts` 后会同步踢断该节点，入站鉴权（`cluster`/`cap`/`exec`）直接拒连且 `upsert_peer` 挡住 PEX 复活；日后若要重新加回，由群内节点再经 `POST /cluster/join` 推进更新的 `admitted_ts` 即可全群恢复。（若需防范 `cluster_secret` 本身泄露，仍应通过 `leave`/重建集群轮换密钥。）

---

## 二、数据为什么永远不打架：半格律 CRDT 与双轨增量同步

很多分布式系统用一条前后紧扣的单链日志强求全网先后一致——两台机子断网各写一笔，链当场劈叉卡死，只能弹窗逼人选边覆盖。

MyGo Harness 的同步模型建立在**半格律（Semilattice）CRDT** 上。本质就三条土办法：不管同步包**谁先到谁后到（交换律）**、**分五次到还是合一次到（结合律）**、**同一包收十遍（幂等律）**，任何两台机器合流完，最终结果一定一模一样。

具体分成两条各自独立的同步轨道（[src/cluster/ledger.rs](../src/cluster/ledger.rs)、[src/cluster/sync.rs](../src/cluster/sync.rs)）：

### 1. 轨道一：`CatalogSync`（全局目录 + `llm_calls` 账单）

- **固定宽度 HLC 逐字段取新（LWW）**：供应商、模型、共享 MCP 和会话封面字段都带混合逻辑时钟戳，格式统一为 `"{wall_ms:016x}:{logical:08x}:{node_id}"`（配 `MAX_HLC_WALL_MS = 1 << 60` 上界守卫与启动水印对齐 `seed_hlc_from_db`）。字符串字典序直接可比，同微秒撞车就按全局唯一的 `node_id` 决胜负。
- **语义绑定的字段必须一起比**：比如供应商把地址和密钥绑在同一枚 `endpoint_ts`（`lww_take_pair`），防“新钥匙寄给老地址”；共享 MCP 则以 `auth_config_ts` 为纪元锚点，配套 `headers_epoch_ts`/`headers_ts` 和 `oauth_epoch_ts`/`oauth_ts`（`EpochLwwAction`）与 `auth_fingerprint`（详见 [第 6 篇](06-mcp-and-oauth.md)），防换了服务端点还错发旧 OAuth 令牌。
- **两阶段有界差量拉取（`read_catalog_delta`）**：本地目录水位持久化在 `local_node.catalog_rev`（事务内经 `next_catalog_rev` 推进），并绑定开库生成的 `db_epoch`。发包前第一阶段只扫索引和字段字节估算，严格把每页钳在 **`DELTA_PAGE_LIMIT`（256 行）** 与 **`MAX_DELTA_BYTES`（1.5 MB）** 以内再读完整行；同时顺路按 `scope = "calls"` 的因果向量把 `llm_calls` 账单增量捎带上。

### 2. 轨道二：`SessionSync`（上下文 DAG 正文 + 超大分块）

- **五张因果表**：聊天正文与分支生命周期由 `items`、`context_nodes`、`turn_settled`、`invalidated_warnings` 和 **`pruned_context_nodes`**（冲突分支剪除墓碑）组成，每行带来源标签 `(origin_node_id, origin_seq)`，本机靠 `sync_vectors(scope = "session:<sid>")` 记住见过对方第几号；任何正文变更（含撤回、工具回执、`codemode_event`、剪枝、回合结账与远端合流）都会顺手推进本机 `sessions.sync_rev`，让 `CatalogSync` 天然成为全群变更公告板。
- **全自动变更驱动同步、有界热集与无副作用按需读**：系统不再暴露手动 `/watch` 概念。普通写入、开跑、Fork 或剪枝会话自动进入本机内部有界热工作集 **`sync_hot_sessions`**（上限 **64 个**，按最近活跃时间自动降冷，正在运行、有待处理输入、有后台任务或开着 SSE 的会话豁免；降冷只停后台自动跟进、绝不删本地历史）。纯 `GET` 读接口（查详情/历史/消息/上下文/诊断/任务）遇到冷会话且存在在线同伴时，只走 `sync_session_on_demand` 做一次性按需拉齐、**永不写入热集**；浏览器开着 SSE 期间靠 `Hub` 内存活跃订阅实时跟进 `NotifyDirty`，关页即释放。
- **`postcard` 二进制帧头、零二次转义直传与统一 2 MiB 分块（`read_session_delta`）**：`mygo/cluster/1` 同步通道的 `RpcReq`/`RpcResp` 帧头全部采用紧凑二进制 `postcard` 编码（并配合握手 `CLUSTER_WIRE_VERSION = 4` 防呆，严拒尾部冗余字节；握手 `AuthMsg` 与携带动态 JSON 的 `cap`/`exec` 控制面仍保持 JSON）。导出第一阶段优先借 `octet_length` 核算体积并批量补全内联行；正文不超过 **`MAX_INLINE_ITEM_PAYLOAD_BYTES`（1,000,000 字节）** 时，原始 UTF-8 JSON 字节直接紧贴拼入帧二进制体（`inline_payload_len` 定界，免去外层字符串转义拷贝）；超长正文则只发摘要（长度 + BLAKE3 哈希），收方落库前专门用 `GetItemPayloadChunk` 按 **2 MiB（`RPC_BODY_MAX`）** 并发分块补齐（上限 `MAX_ITEM_PAYLOAD_BYTES = 32 MiB`，发送方走 SQLite `blob_open` 按偏移直读，避免整列拷贝进内存）并验哈希。
- **定点去重与乱序对齐（`apply_session_delta`）**：全量落库使用明确主键/唯一约束的 `ON CONFLICT(...) DO NOTHING`，绝不用笼统的 `INSERT OR IGNORE` 吞掉异常；幂等键对账与剪枝会话叶节点维护统一下沉到批尾成批处理（常规无新剪枝时对剪枝会话走增量叶节点快路径，回退查最深叶时走 `session_leaves_by_depth` 索引，并由 `ensure_active_head_not_pruned` 过滤已剪枝节点及后代）；顺序追加页在满足 `max(id)` 快速证明时跳过全量 `prev_max_visible` 扫描，直接刷新 `pending_inputs`、`unattached_items` 与 `active_context`。一旦发现分支切走或乱序补进了老消息（`out_of_order_view`），立刻推进视图版本号 `view_rev`（并由 `abort_active_session_worker` 拦停旧本地 Worker，**保留在线 SSE 通道继续投递 `session.reset` 而不致聋**），保证前端绝不混页。

### 3. 全节点同步 vs 按需同步速查（[schema.sql](../schema.sql) 全部 24 张表）

为了既能随时随地翻目录、看总账，又不把百兆附件和私有脚本盲目灌满笔记本硬盘，全库 **24 张表**严格分为三档（外加 `model_catalog` 只读视图，除附件删除自动回收无引用物理块的 `attachments_delete_blob` 外无表级校验触发器）：

| 同步范围 | 涉及表名 | 具体同步规则 | 省掉会出什么问题 |
| :--- | :--- | :--- | :--- |
| **全节点同步** | `llm_providers`、`llm_models`、`sessions`（共享列）、`llm_calls`、`cluster_peers`、`cluster_peer_states` | 目录字段与节点撤权/准入时间戳（`cluster_peer_states`）按 HLC LWW、`llm_calls` 按因果向量随 `CatalogSync` 自动追更；群成员随 PEX 交换；删会话保留 `llm_calls`（`session_id` 置空） | 其他节点看不到模型列表、会话目录、撤权名单与全群真实花费统计 |
| **按需 / 部分同步** | `items`、`context_nodes`、`turn_settled`、`invalidated_warnings`、`pruned_context_nodes`、`attachments`、`attachment_blobs`、`mcp_servers`、`mcp_oauth` | • 会话正文与分支剪枝墓碑靠 `CatalogSync` 变更驱动同步热集（`sync_hot_sessions`，上限 64）与在看 SSE 会话，冷会话仅在访问或操作时按需一次拉齐；<br>• 附件仅同步元数据，原始字节（上限 50 MiB）按 `content_hash` 物理去重存入 `attachment_blobs`，仅在本地无同哈希块且下载或跑模型前按 **2 MiB 并发分块**从在线持有者拉取并边写临时文件边流式算 BLAKE3 校验；<br>• MCP 服务仅当 `shared = 1` 时连同已授权/已拒 `mcp_oauth` 同步，`shared = 0` 留在本地（仍可跨机远程调用） | 小容量设备被无关历史正文/视频撑爆，或本机 `stdio` 工具误传他机 |
| **死守本机** | `local_node`（含持久 `hlc_high_water`）、`sessions.local_status` / `local_error`、`mcp_oauth.pending` / `pending_refresh`、`sync_hot_sessions`、`peer_catalog_cursors`、`sync_vectors`、`item_attachments`、以及 4 张派生缓存表（`active_context`、`unattached_items`、`pending_inputs`、`session_leaves`） | 节点 Ed25519 私钥、持久 HLC 水位、运行中叠加态、登录中临时态、各节点同步游标、热同步工作集与本地附件引用计数（支撑孤儿附件 GC）**永远不上网**；4 张派生表由本地事务实时维护 | 私钥泄漏、本机未收尾状态污染共享字段、同步进度错乱、误删本机附件 |

**工程防护边界**：
- **入站队列、定向重试与变更驱动反熵**：4 个固定入站工人配 `InboundState` 有界队列（`MAX_INBOUND_QUEUE = 4096`），由 `pop_inbound_work` 防止单个慢 peer 堵死他人；`NotifyDirty` 推送失败按 `(membership_gen, peer)` 定向补发，不牵连其他正常同伴；每 **30 秒**后台反熵只跑 1 次 `CatalogSync`，仅对被标脏的 `sync_hot_sessions` 与发生变动的在看 SSE 会话按 `SESSION_SYNC_WINDOW = 6` 并发拉取（0 变动时发 **0 次** `SessionSync`）；
- **并发与帧预算**：按 `peer` 和 `(sid, peer)` 加细粒度锁，`buffer_unordered(4)` 并发拉取；单条 RPC 封顶 2 MiB 请求头 / 12 MiB 响应头 / 2 MiB 体、全局 **32 MiB** 帧字节预算，超过 **64 KiB** 的编码与 **256 KiB** 的解码自动卸去阻塞线程池；
- **尽力同步 vs 严格同步**：常规写入口与探测先走不阻塞失联节点的 **`sync_session_best_effort`**；一旦发现某在线邻居记录领先于本机，再调 **`sync_session_strict`** 把对方进度精确追齐。

### 4. 离线并发之后，怎么自然合拢？

- **同时改配置**：HLC 按字段取新，改标题和换模型并发各算各的，绝不互相擦除。
- **同一幂等键跨机撞车**：离线两台机器收到同一个 `Idempotency-Key` 产生了两条 `ItemId` 时，`reconcile_idempotency_key` 会自动把它们归入按字典序最小 `id` 领头的规范等价类——任意一条进上下文或被撤回，全组一起出列，绝不重跑两遍。
- **一方删、另一方还在改**：删除写成不可逆 `deleted = 1` 规范墓碑（清空正文与标题等可写列），离线同伴重连收到后照样墓碑化，绝不复活旧会话。
- **分区双边同时开跑与冲突分支收口**：
  - 集群断成两片并双边同时跑模型时，各自追加的 `context_nodes` 顺着共同祖先 `parent_id` 长成并存的 DAG 分支，合拢后统一收进 `session_leaves`（会话内分支**仅作冲突保险丝**，不能手动新增、共享同一个会话占用位）；
  - 若想清理非激活的冲突分支，可调 `DELETE /sessions/{sid}/branches/{head_id}`，通过 `prune_session_branch` 将该分支从分叉点往下的最高独占节点写进单调 CRDT 表 **`pruned_context_nodes`** 并全群同步。离线同伴在死枝上续写的晚到子 `context_nodes` 到达时，落盘会按父节点是否已被剪枝立即拦截剪除（绝不让死枝复活）；若双边离线互相剪掉对方的激活分支，合流后通过 `ensure_active_head_not_pruned` 沿确定性 HLC 收敛回共同祖先，`has_inactive_branch` 同步过滤确保死枝消息永不回流到 `/history`；
  - 若想保留两路并交由不同节点**同时并行跑**，无需切分支也无需暂停当前会话，直接调 `POST /sessions/{sid}/fork`（指定 `from_head` 冲突分支、`from_item` 历史消息或默认末端）瞬间克隆出一个完全独立的普通新会话即可（内容寻址附件零字节复制）。

---

## 三、1-hop 直连执行控制：白板通告、门口敲门与孤岛放行

私人集群只有一个主人——用户在多台设备之间调度任务时，最怕两件事：连着网时手抖在两台机子上同时点跑同一个会话（白烧两份模型钱），或者彻底断网时被“联系不上别人”挡在门外。

MyGo Harness 的执行控制顺着纯 AP 哲学，像一套**“直连合租白板 + 进屋前贴 10 秒便签敲门 + 断网自己做主”**的机制（[src/cluster/exec.rs](../src/cluster/exec.rs)）。从底往上由三层拼成：

### 1. 本机账本：先认清自己正忙着什么（`SessionOccupancy` 与 `local_status`）

每台节点先管好本机这一亩三分地：
- **本地占有（`SessionOccupancy`）**：只要某个会话在本机跑着模型循环，或者还挂着没退完的后台 `codemode` 任务（含唤醒交接 `pending_wakes`），内存表 `PresenceState` 就会把这台会话记进本地占有列表；
- **私有叠加态（`sessions.local_status`）**：会话处于 `running` 或 `pausing` 期间，高频率的状态切换只写本机列 `local_status`、**永远不上网刷全群**；等回合真正停稳回 `idle` 或 `paused` 才写回共享列 `status` 并同步全群。**`local_status` 只管两件事**：避免半截运行状态污染其他机器，以及在进程意外崩溃重启时让 `Db::open` 精确挑出 `local_status IN ('running', 'pausing')` 收成 `paused` 并清掉残留 `local_status`。省掉它，要么高频跑图把同期同步刷爆，要么进程挂掉时没法分清是本机卡死还是别人在跑。

### 2. 合租白板：1-hop 直连占有通告（`PresenceSync`）

节点直连互通后，大家各自维护一份直连同伴的占有白板（`PresenceState`，每个直连同伴 `NodePresence { instance_id, seq, sessions, net }`，单节点上限 `MAX_PRESENCE_SESSIONS_PER_NODE = 256` 会话；可选 `net` 字段顺路广播本机 `PeerNetSummary` 供双方在不增 ALPN 版本也不额外发 RPC 的前提下对比双端 NAT 与偏好中继），由统一的 **`presence_loop`** 靠 `ExecReq::PresenceSync` 在三个时机直连同步：
1. **刚握上手互换底账**：新同伴一连上，双方立刻交换本地占有快照，刚入网或刚重连的节点瞬间对齐视野；
2. **本机占有变化时即时推送**：只要本机开跑、停稳或任务集合变化推动 `local_seq` 递增，就将最新快照**预编码为一份共享载荷**并广播给全部直连在线同伴（让网页与 `GET /sessions` 实时展示 `@runner`）；
3. **同伴掉线时立刻撤回（`clear_peer`）**：某同伴一断线，本机立刻抹掉它的占有条目，防止僵尸占有把后续操作一直卡住。

### 3. 门口敲门：点火开跑与删会话/删分支的实时门禁（`acquire_connected_gate`）

白板推送本质是异步消息，路上总有几十毫秒延迟——如果两台机器恰好同一毫秒点开跑，光靠白板拦不住。所以真正调 `PUT /sessions/{sid}/run` 点火时，系统会在门口向所有直连在线同伴走一趟轻量 1-hop 实时敲门：

1. **单机或断网孤岛直接放行**：如果 `known_peer_count == 0` 且无在线同伴，零锁零 RPC 直接开跑；若已入群但此刻 `online_peer_ids()` 为空（完全孤岛），只在本地验完模型、分支历史完整与可用附件后直接放行。
2. **先尽力预拉、查白板、再贴 10 秒便签**：有在线同伴时先调 `sync_session_best_effort` 从可达直连同伴预拉最近改动（超时的失联同伴直接跳过；把慢同步放在申请短声明之前，避免大拉取耗穿声明有效期；同时**刻意延后分支完整性与缺失附件检查到探针与追平之后**，防 `CatalogSync` 领先于 `SessionSync` 时本地提前误报 `409`）。接着查本地状态与白板——写着别人占着直接返 `409 Conflict`；白板上空闲，则在内存里立一块 **10 秒自清（`CLAIM_TTL`）的临时抢跑便签**（`LocalClaim` / `RunClaim`，不写盘、也不做任何心跳续租）。
3. **1-hop 并行主动敲门（`CheckOccupancy`）**：拿着 `{ session_id, claim }`（单次探测超时 `EXEC_PROBE_TIMEOUT = 3s`，应用层超时仅放弃当前 QUIC 流、不驱逐健康复用连接以免连坐同连接上的 SSE 中继）向全部直连在线同伴并发探询，统一汇聚四类答案：
   - **已删墓碑** → 直接调用 `sync_session_strict` 拉回墓碑并返回 **`404`**；
   - **活跃占有 / 同毫秒抢跑** → 任一在线同伴本地跑着会话、挂着 `codemode` 任务，或**白板 `presence.remote` 已知有第三节点正在占有该会话**（补齐临时 A↔B↔C 非全连接盲区），直接返回 **`409 Conflict`**；如果恰好两台机器同时贴出未提交的 `RunClaim`，按 `node_id` 字典序让小 ID 优先、大 ID 主动退让并退避抖动重试（最多试 `6` 次）；
   - **进度追平** → 若某直连同伴的 `session_active_head_ts` 或 `session_vector` 比自己更新（`peer_ahead_of_local`），先释放本轮便签、直接调用 **`sync_session_strict`** 把对方进度拉齐，再重试门禁，确保换机开跑下一轮总能接着最新回复往下聊；
   - **在线同伴超时闭环** → 若仍有同伴处于 `is_peer_online` 在线态却在探针中超时或出错，**绝不静默当成“未占用”放行**——释放本轮便签并退避重试，耗尽仍超时则返回 **`503 Service Unavailable`**；只有真正已经掉线失联的同伴才按分区孤岛跳过。
4. **验分支补附件、正式落盘、上白板并撕掉便签**：确认没人抢也没人领先后，由 `validate_post_probe_run_ready` 校验本地 `session_branch_complete`；若存在缺失附件（`local_present = 0`），先主动释放 10 秒抢跑便签再拉完附件回来重试；一切就绪后将便签升格为 **`committing`**（进入提交态后不再被定时过期清理，由 RAII `ClaimReleaseGuard` 在落库提交或回滚后精准释放）并落库点火 → 把包含本地占有的新 `NodePresence` 立刻广播上白板 → 向探过的同伴发 `ReleaseClaim` 清掉临时便签。**一旦正式开跑，运行途中绝不再发任何租约心跳；半路断网也不会杀掉正在跑的任务。**

**删除会话（`DELETE /sessions/{sid}`）与删除冲突分支（`DELETE /sessions/{sid}/branches/{head_id}`）复用同一套门禁的分叉（`acquire_delete_gate`）**：前半截同样是“孤岛直接放行、连网先预拉再贴 10 秒便签做 1-hop `CheckOccupancy` 排查（在线超时同样不误放行）”；分叉点在于删除不检查模型与附件、最多重试 `4` 次，只要在线同伴确认没人跑着此会话也没挂着后台 `codemode` 任务（否则返 `409`），立刻写下会话 `deleted = 1` 墓碑或分支 `pruned_context_nodes` 剪枝墓碑。

---

## 四、跑起来之后：控制面转发与直连单跳边界

会话在某台 `Runner` 上跑起来之后，各节点通过直连白板掌握 `runner_node_id`，网页端与 HTTP 控制面清晰遵循 1-hop 直连边界：

1. **指定执行节点**：调 `PUT /sessions/{sid}/run` 可传 `{ "node": "<id或节点名>" }`（WebUI 输入框右下角可直接选人），控制面经 `mygo/exec/1` 发 `StartRun` 给该直连在线节点点火（若目标当前离线直接返 `503`）。
2. **与 `Runner` 直连在线（单跳可达）**：
   - 发消息（会一并附带发送端登记的 `AttachmentRef` 元数据）、撤回消息、改标题、软硬暂停及查/杀 `codemode` 任务全部自动单跳转发给 `Runner` 处理；
   - 浏览器打开 `GET /sessions/{sid}/events` 时，接入端按 `session_id` 共享**同一条** `mygo/exec/1` `SubscribeSessionEvents` 中继流（帧头直带 `item_id`、本地预组帧共享 `Bytes` 扇出并维护影子草稿，全局最多 **64 路**并发，出口 `SeenSavedItems` 保留 256 条去重窗口防重放）。
3. **目标离线或非直连**：若记录显示会话被某个当前无法直连的节点占用，写操作拒绝本地覆写返 `409 Conflict`，暂停与任务查询返 `503 Service Unavailable`，待直连恢复后自动无缝接管。
4. **跨节点原语沙箱**：至于脚本里 `cluster.node(target)` 如何走 `mygo/cap/1` 跨节点调文件、命令行、HTTP 和 MCP（同样要求目标直连在线，否则返 `ENODEUNREACH`），见 [第 4 篇](04-codemode-sandbox.md)。

---

**上一篇**：[07 · 实时流、HTTP API、内置文档与 WebUI](07-realtime-api-and-webui.md) · **返回目录**：[总览](README.md) · **下一篇**：[09 · 部署运维与瘦身发布](09-deployment-testing-and-tooling.md)
