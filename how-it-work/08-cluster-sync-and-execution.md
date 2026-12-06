# 08 · 私有集群：后量子主权治理、无冲突同步与 1-hop 协作

前面几篇把单台机器上的会话账本、记账员、JS 沙箱和前端界面都立起来了。可当你手里同时有办公室主机、随身笔记本、云端 VPS，甚至还想临时把一台算力机或朋友电脑拉进群里替你跑几个脚本时，立刻会撞上三个问题：

1. **谁有资格拉人、改权、踢人？怎么把临时算力机接进群干活，却绝不让它偷看我的聊天记录和 API 密钥、也绝不让它反过来操控我的主力机？**
2. **断网各自改记录、聊对话时，怎么做到连上网不弹出“同步冲突”让我选边？**
3. **连着网时总不能两台机器同时替同一个会话烧双份模型钱，也不能这边正跑着另一边趁手删掉；可要是某台主力笔记本真的彻底断网成了孤岛，或者临时算力机掉线了，又怎么保证主力机随时想跑就能跑？**

MyGo Harness 的答案是一脉相承的**后量子主权 + 纯 AP（高可用 + 最终一致）本地优先设计**：**集群主权像一把永不落盘的 24 词公司公章（`Root`）配多台信任机器各自锁在保险箱里的副章（`Admin`），一切成员变更写成带后量子签名的治理日志全群扩散；数据在 ACL 闸门下靠半格律 CRDT + DAG 永远自动合流；执行互斥只在有运行权的成员之间做 1-hop 直连白板占有与敲门确认，断网孤岛直接本地放行，离线 `Worker` 绝不拦路。**

```mermaid
flowchart LR
    Root["离线 24 词 Root 主印\n(SLH-DSA-SHA2-128s，不落盘)"] -.->|"签发 GrantAdmin / RevokeAdmin / RootOverride"| AdminA
    AdminA["节点 A（Admin 副章）\n独立口令锁盒 ML-DSA-65"]
    MemberB["节点 B（Admin / Member）\n全数据同步 + 可跑会话"]
    WorkerW["节点 W（Worker 算力机）\n零会话/零密钥 + 仅提供 fs/proc/http/mcp"]

    AdminA <-->|"mygo/cluster/1（GovSync + 按 ACL 裁剪的 CRDT 同步）"| MemberB
    AdminA <-->|"mygo/exec/1（仅 exec.run 成员间的 1-hop 白板与敲门）"| MemberB
    AdminA <-->|"mygo/cluster/1（仅同步 GovSync，0 会话/0 密钥）"| WorkerW
    AdminA -->|"mygo/cap/1（单向远端调用，Worker 反打被 EACCES 拦截）"| WorkerW
    AdminA -.->|"mygo/join/1（一次性入群券准入）"| WorkerW
```

---

## 一、后量子身份、双层主权密钥与签名治理账本

过去很多小型 P2P 集群只靠一把全网共享的对称密码：只要进群就人人平权，任何一台机器失陷都会连带拖垮全网，也无法安全接入只干活不看数据的半信任机器。MyGo Harness 从底层彻底抛弃共享密钥，改为**全栈后量子非对称密码 + 双层主权模型**（[ADR-0018](../docs/adr/0018-pq-root-admin-governance-and-acl-cluster.md)）。

### 1. 纯后量子身份与抗“先截获后解密”传输层（[src/cluster/crypto.rs](../src/cluster/crypto.rs)）

- **传输层先加防盗门（`X25519MLKEM768`）**：全进程统一的 TLS/QUIC 栈（`iroh`、`rustls`、`reqwest`）全部切到 `aws-lc-rs` 并启用 `prefer-post-quantum`，连线建立时默认协商 NIST FIPS 203 混合后量子密钥交换 `X25519MLKEM768`，抵御公网流量“今天先录下来、日后用量子或新算法解密（HNDL）”的威胁。
- **把“节点身份证”和“网卡传输号”拆开**：每台机器在首次开库时独立生成两套密钥存在 `local_node`——一套给底层 `iroh` 网络传输用（`iroh_secret_key` / `iroh_endpoint_id`），另一套是集群真正认的纯后量子身份 **`ML-DSA-65`（FIPS 204）**，并对 `alg_id || pubkey` 取 256 位 BLAKE3 编码成 `nod_<52位 Crockford Base32>` 作为全系统统一的 `node_id`。将来传输层哪怕换了地址或协议，节点历史归属与 ACL 规则也纹丝不动；而每次握手都会用 `ML-DSA-65` 同时签住 `(cluster_id, alpn, node_id, iroh_endpoint_id, nonces)`，把两层身份死死绑在一起。

### 2. 一枚离线 Root 公章 + 多枚独立 Admin 副章

把一个私有集群想成一家一人公司：

- **单机启动默认 `standalone`**：刚装好开机时，这台机器既不属于任何集群，也不监听任何 UDP 端口。只有真正点击“创建私有集群”或粘贴入群凭证时，才通过 `OnceCell` 按需拉起 `iroh` 端点。
- **Root 主印（24 词 BIP-39 助记词 → `SLH-DSA-SHA2-128s`）**：调用 `POST /cluster/init` 建群时，系统生成 32 字节真随机熵，编码成 24 个标准 BIP-39 英文单词并经 `BLAKE3 derive_key` 确定性派生纯哈希后量子签名密钥 `SLH-DSA-SHA2-128s`（FIPS 205，不依赖格数学假设，扛跨几十年演进），随后算出 `cluster_id = clu_...` 并签下创世 3 条事件（`ClusterGenesis` + 授予本机首枚 `GrantAdmin` + 准入本机 `AdmitNode`）。**Root 私钥与助记词永不落盘、仅本次 HTTP 响应带 `Cache-Control: no-store` 返回一次，用完立刻 `zeroize` 清零内存。** 它平时锁进离线密码管理器或抄在纸上，只管三件事：授权新 Admin、吊销丢失/失陷的 Admin、以及应急强制覆盖任意节点。
- **多台独立 Admin 副章（本地口令锁盒 `local_admin_vault`）**：日常拉人、调权限、踢普通节点不用每次翻 24 词助记词。你可以给任意数量的信任设备（比如 MacBook 和家里台式机）各发一枚**互相独立**的 `ML-DSA-65` Admin 副章（`adm_...`）：
  1. 目标设备调 `POST /cluster/admin/prepare` 在**本地**生成专属副章私钥，立刻用本机自设的 Admin 口令经 **`Argon2id (64 MiB, t=3, p=1) + ChaCha20-Poly1305`** 锁进 `local_admin_vault`（**守护进程常态内存零明文**），只把不含私钥的公开申请串 `mygo-admin-req-v1:...` 导出来；
  2. 你在任意集群节点上输入 24 词 Root 助记词调 `POST /cluster/root/grant-admin` 批复，Root 写下 `AdmitNode(Admin)` + `GrantAdmin` 两条签名事件广播全网；
  3. 以后每台 Admin 只要输自己的本地口令即可管理集群——口令验证、解封与签名全在 `spawn_blocking` 里完成（不卡单线程主循环），签完立刻 `zeroize`，且**任何 Admin 都无权修改或吊销其他有效 Admin**（防一台副章失陷后反杀别的管理员）；万一某台笔记本丢了，用 24 词 Root 助记词单点吊销那枚 `adm_...`（还可填 `valid_through_seq` 精确决定保留或整把作废它签过的历史），其余 Admin 丝毫不受影响。

### 3. 两种入群方式：一次性入群券与离线工牌（`mygo/join/1`）

- **在线一次性入群券（`POST /cluster/tickets` → `mygo-ticket-v1:...`）**：Admin 输入一次口令，指定目标角色预设（缺省为最小权限 `Worker`）、原语权限、节点租期与票据有效期（默认 10 分钟）。本机只在这一刻解封副章，签发一张 **`EnrollmentAuth`**，把一枚**仅存于内存、不写盘**的临时 `ML-DSA-65` 登记私钥精确绑定到单张 `ticket_id`、精确 ACL 和到期时间，然后马上清零 Admin 私钥。新机器粘贴入群券调 `POST /cluster/join` 后，经 `mygo/join/1` 校验 `ticket_secret` 的 BLAKE3 keyed-MAC；签发方原子消费该票据（同一张券绝不可重用）并用那枚临时登记私钥签发 `AdmitNode`，随后一并返回全量治理日志与**按准入权限裁剪过的已占名称清单**（关键防泄密：**若来者是不具备 `catalog_read`/`secrets_read` 的 `Worker`，绝不向其暴露集群供应商与共享 MCP 名单**）；接入方在 `apply_join_cluster` 同一事务内完成重名自动加后缀（如 `MacBook-Pro-2` 或 ` (<节点名>)`，只改展示名不动业务 ID），写入治理日志、切换 `membership_gen` 并切入集群。
- **离线工牌（`GET /cluster/identity` + `POST /cluster/grants` → `mygo-grant-v1:...`）**：如果目标机器此时连不上 Admin（例如在防火墙内或还没开机），目标机先导出公开身份串 `mygo-identity-v1:...`（仅含公开 `node_id`、`node_pq_pubkey` 与 `iroh_endpoint_id`），Admin 本地签好 `AdmitNode` 导出自包含治理事件的 `mygo-grant-v1:...` 工牌发给对方，对方随时粘贴 `POST /cluster/join` 即可入群并在联网后自动连上任意同伴。
- **退群（`POST /cluster/leave`）**：保留本机全部已有会话与模型数据，清空 `cluster_id`、`root_pubkey`、`local_admin_vault`、`gov_*`、`cluster_peers` 与游标，递增 `membership_gen` 并切断所有集群连接，干净回到 `standalone` 单机态（靠 `assert_membership_gen` 把跨世代迟到包当场丢弃）。

### 4. 只增签名治理日志（`gov_events`）与确定性两阶段重放（[src/cluster/gov.rs](../src/cluster/gov.rs)）

所有入群、改权、吊销、授撤 Admin 都写成不可篡改的 `SignedGovEvent` 存入 `gov_events` 表，经 `mygo/cluster/1` 最高优先级的 `GovSync` 全群扩散。每当收到新事件，各节点先验证签名合法（直接拒掉伪造垃圾包，不落盘），落盘后在同一事务内执行**确定性两阶段重放**重建派生视图 `gov_admins` 与 `gov_nodes`：

1. **Pass 1（先重放全部 `Root` 事件，按 `root_seq` 升序）**：用本机锁死的 `root_pubkey` 核验 `SLH-DSA` 签名，确立权威 `admins` 名单（含吊销标记与 `valid_through_seq` 截止序号）并记录每个节点受 Root 触碰过的最高水位 **`root_epoch`**。
2. **Pass 2（再重放有效 `Admin` / `EnrollmentTicket` 事件，按 `(hlc_ts, event_id)` 确定性顺序）**：
   - 若签名 Admin 已被吊销且 `admin_seq > valid_through_seq`，**立刻忽略**；
   - 若为 `EnrollmentTicket`，必须同时核验内嵌 `EnrollmentAuth` 的 Admin 签名与临时登记钥签名、`acl`/`expires_at` 与锁死值逐字节相等，且 `ticket_id` 未被消费（重复冲突按最早一条落定）；
   - **防坏 Admin 伪造未来时间**：只要事件携带的 `base_root_epoch < 目标节点.root_epoch`，即便它把 HLC 伪造成 2099 年也会被直接丢弃，Root 永远一锤定音；同时禁止任何 Admin 修改或吊销其他有效 Admin 节点；
   - **读权限扩展自动回填**：`local_node.effective_read_mask` 记录本机上一次的读权限位掩码；一旦某个 `Worker` 在线被升级成 `Member`（新增了 `catalog_read` / `secrets_read` / `sessions_read`），重放引擎当场清空 `peer_catalog_cursors` 并立刻排入目录拉取任务，无需退群重进即可自动补齐历史目录与会话；反之节点一旦被吊销或到期（`now_ms >= expires_at`），在线连接当场踢断，后续握手一律拒之门外。

### 5. 四平面原语 ACL + 本机硬天花板

每个节点的 `NodeAcl` 把权限干净地拆成四块，开箱提供 4 档预设并支持自定义与 `expires_at` 临时租期：

| 预设档位 | 数据同步（`data`） | 会话执行（`exec`） | 远端能力（`cap`） | 协助中继（`allow_relay`） | 典型用途 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`Admin`** | 目录 / 密钥 / 会话全读写 | `control` + `run` | 双向全原语 | 允许 | 主力管理机（另配独立 `local_admin_vault` 副章） |
| **`Member`** | 目录 / 密钥 / 会话全读写 | `control` + `run` | 双向全原语 | 允许 | 个人常用笔记本 / 家用台式机 / 服务器 |
| **`Worker`** | **全关（0 会话、0 供应商、0 密钥）** | **全关（禁控制、禁跑会话）** | **禁对外发起；仅对群开放 `fs`/`http`/`proc`/`mcp`（默认关 `mygo_api`）** | 关闭 | 临时算力机、云端沙箱机、只干活不看隐私数据的工具节点 |
| **`Observer`** | 目录与会话只读（**不含明文密钥**） | 全关 | 双向全关 | 关闭 | 只读审计/看板机器 |

除此之外，被接入的机器本身也能自己拉一道**本机硬天花板**（`LocalCapCeiling`）：启动 `mygo daemon` 时加上 `--cap-deny proc,mygo_api` 或 `--worker-mode`，无论远端 Admin 怎么给它提权，本机永远与本地上限取交集——`--worker-mode` 直接把本机锁死在零数据同步、禁执行、禁对外调用、禁 `mygo_api` 的纯工具节点边界内。

### 6. 后量子握手（`CLUSTER_WIRE_VERSION = 5`）、PEX 与无外部基础设施自给自足

- **按需延迟绑定与默认双栈固定端口（`UDP 26947`）**：仅当已入群、库内有同伴或显式传 `--cluster-bind` 时才绑定 UDP 端口；默认双栈 `0.0.0.0:26947` + 可选 `[::]:26947`（被占自动顺延 50 个端口，支持 `--cluster-public-addr` 显式宣告公网地址）。
- **前导版本守门 + `ML-DSA-65` 双向挑战握手（[src/cluster/net.rs](../src/cluster/net.rs)）**：四条 ALPN（`mygo/cluster/1`、`mygo/cap/1`、`mygo/exec/1`、`mygo/join/1`）的握手帧 `AuthMsg` 统一采用**前导 2 字节 `CLUSTER_WIRE_VERSION = 6` + `postcard` 二进制编码**，版本不符瞬间拒连并提示升级。认证阶段双方互换随机挑战 `nonce`，用各自 `ML-DSA-65` 节点私钥签名绑定 `(cluster_id, alpn, node_id, iroh_endpoint_id, nonces)`，核验对方在 `gov_nodes` 中处于有效未吊销状态且传输层 `conn.remote_id()` 严格等于其登记的 `iroh_endpoint_id`；刚入群的新节点还会随握手附带最小冷启动 **`admission_proof`**（创世 + 对应 `GrantAdmin` + 自身 `AdmitNode`），让尚未追上治理日志的第三方同伴当场验签放行并顺手落盘。
- **PEX 发现、动态域名与 1 跳同伴打洞/私有中继**：
  - 握上手后先跑 **PEX（`ExchangePeers`）** 交换名片（含可选 `domain`）、最多 `64` 个**治理有效**成员（上限 `MAX_CLUSTER_PEERS = 256`，超限时保留最近 32 个并对余下随机采样，单事务刷盘）、在线直连帮手 `direct_peers` 与对端公网观测地址 `observed_addr`（Peer-STUN）。`addr_watch_loop` 监听地址变更自动广播，`upsert_peer_with_live` 保留实连直连地址；配置 `domain` 时（[src/cluster/dns.rs](../src/cluster/dns.rs)）先查 `_mygo._udp.<domain>` SRV 再回落 `A/AAAA`；后台拨号器 `dial_loop` 每 `15` 秒巡检重拨，双向同时拨通按 `node_id` 字典序确定性破冰。
  - 即使 `iroh.link` DNS、n0 官方 Relay 与公共 STUN 全部不可用，本机公网地址仍由网卡公网 IP、`iroh` QAD、零依赖 RFC 5389 STUN（[src/cluster/stun.rs](../src/cluster/stun.rs)）、Peer-STUN 与 `last_public_addrs` 四层兜底；同时直连双方的成员（仅当 `allow_relay = true`，`Worker`/`Observer` 不参与中继）通过 [src/cluster/relay.rs](../src/cluster/relay.rs) 在 `mygo/cluster/1` 单向流上严格 1 跳转发加密 QUIC 包触发原生打洞，3 级 `ClusterPathSelector` 按 **直连 > 官方 Relay > 同伴转发** 择优，打通立刻切直连。

---

## 二、数据为什么永远不打架：三轨道同步与 ACL 防投毒

MyGo Harness 的数据同步建立在**半格律（Semilattice）CRDT** 上——不管同步包**谁先到谁后到（交换律）**、**分五次到还是合一次到（结合律）**、**同一包收十遍（幂等律）**，任何两台同权限机器合流完，最终结果一定一模一样。在引入签名治理后，同步引擎拆成三条优先级分明的轨道（[src/cluster/gov.rs](../src/cluster/gov.rs)、[src/cluster/ledger.rs](../src/cluster/ledger.rs)、[src/cluster/sync.rs](../src/cluster/sync.rs)）：

### 1. 轨道零：`GovSync`（最高优先级治理日志）

- 任何新连接建立或收到 `NotifyDirty { gov: true }` 时，入站队列 **`InboundWork::Gov` 永远优先于目录与会话同步**被消费。
- 凭每对端的 `peer_gov_cursors` 按 `gov_rev` 增量分页拉取 `SignedGovEvent`（每页上限 64 条 / 1.5 MB），全部节点（包括 `Worker` 与 `Observer`）都会同步治理日志，确保吊销、改权与新成员准入以最快速度全群收敛。

### 2. 轨道一：`CatalogSync`（按 ACL 裁剪的目录 + `llm_calls` 账单）

- **固定宽度 HLC 逐字段取新（LWW）**：供应商、模型、共享 MCP 和会话封面字段都带混合逻辑时钟戳 `"{wall_ms:016x}:{logical:08x}:{node_id}"`（配 `MAX_HLC_WALL_MS` 上界守卫与启动水印对齐 `seed_hlc_from_db`）。语义绑定字段一起比（如供应商地址与密钥共绑 `endpoint_ts`，共享 MCP 以 `auth_config_ts` 为纪元锚点）。
- **出口按对端读权限精准裁剪（`read_catalog_delta`）**：发包前读取对端的 `DataScopes`：
  - 若对方 `catalog_read = false`（例如 `Worker`），直接返回空目录，**0 个供应商、0 个模型、0 个共享 MCP、0 条会话、0 条账单**；
  - 若对方有 `catalog_read = true` 但 `secrets_read = false`（例如 `Observer`），下发供应商与模型时自动将明文 `api_key` 抹为 `None`（并过滤含凭据的敏感字段）；
  - 只有在 `sessions_read = true` 时才下发会话目录与 `llm_calls`。
- **入口双向防 CRDT 投毒（`apply_catalog_delta`）**：收到增量准备入库时，不仅校验**直连发送方**具备对应的 `catalog_write`/`secrets_write`/`sessions_write` 权限，还逐行核验字段时间戳或因果记录里携带的 **`origin_node_id`** 同样在治理视图里具备写权限——就算某台被攻破的 `Worker` 伪造高 HLC 数据往外塞（或试图借第三方中转），接收端也会当场拦截丢弃。

### 3. 轨道二：`SessionSync`（上下文 DAG 正文 + 超大分块）

- **因果表、`session_mut` 图元同步向量与变更驱动热集**：聊天正文、多父图边、画布布局与分支生命周期由 `items`、`context_nodes`、`context_edges`、`node_layout`、`turn_settled`、`invalidated_warnings` 和 `pruned_context_nodes` 组成，按 `(origin_node_id, origin_seq)` 与独立的 `session_mut` 向量追更；任何正文或图变更顺手推进 `sessions.sync_rev`，驱动内部有界热工作集 `sync_hot_sessions`（上限 64 个）与在看 SSE 会话自动追平，纯 `GET` 读冷会话只做一次性 `sync_session_on_demand` 按需拉齐、不写热集。`SessionSync` 同样在读写两端严格校验 `sessions_read` / `sessions_write` 与每行 `origin_node_id` 写权限。
- **`postcard` 二进制帧头、零二次转义直传与统一 2 MiB 分块（`read_session_delta`）**：`mygo/cluster/1` 的 `RpcReq`/`RpcResp`（含 `GovSync`）全部采用紧凑二进制 `postcard` 编码（解码用 `take_from_bytes` 严拒尾部冗余字节）；正文不超过 **1,000,000 字节**时原始 UTF-8 字节紧贴拼入帧体免二次转义，超长正文（上限 32 MiB）与附件走 **2 MiB（`RPC_BODY_MAX`）** 并发分块 + `blob_open` 零整列拷贝直读 + BLAKE3 验哈希。
- **定点去重与乱序对齐（`apply_session_delta`）**：明确唯一约束 `ON CONFLICT DO NOTHING`，批尾统一做幂等键等价类对账、剪枝叶节点维护与 `ensure_active_head_not_pruned`；遇分支切换或乱序补旧项立即推进 `view_rev`、拦停旧本地 Worker 并向在线 SSE 投递 `session.reset`。

### 4. 全库 39 张表同步边界速查（[schema.sql](../schema.sql) `PRAGMA user_version = 5`）

全库共 **39 张表**（外加 `model_catalog` 只读视图，无跨表外键与校验触发器），严格按安全与存储边界分为四档：

| 同步档位 | 涉及表名 | 具体同步与权限规则 | 省掉会出什么问题 |
| :--- | :--- | :--- | :--- |
| **全员治理同步**（2） | `gov_events`、`cluster_peers` | 只增签名治理日志 `gov_events`（含节点准入/改权/吊销及 `ExtApprove`/`ExtRevoke` 扩展签章）经 `GovSync` 最高优先级全群同步；`cluster_peers` 经 PEX 交换有效成员地址 | 新成员无法互认、改权/吊销或扩展全群授信无法一致生效 |
| **按 `data` ACL 裁剪同步**（8） | `llm_providers`、`llm_models`、`profiles`、`sessions`（共享列）、`llm_calls`、`extensions`、`extension_files`、`ext_kv` | 按对端 `catalog_read` / `secrets_read` / `sessions_read` 裁剪下发（对 `Worker` 零下发、对 `Observer` 脱敏 `api_key`），`extensions`/`extension_files` 仅同步 `scope = 'cluster'` 包且落地默认 `pending_approval` 等治理签章或本机确认，入库校验发送方与 `origin_node_id` 写权限 | `Worker` 偷看聊天记录/密钥、反向投毒账本，或野插件未经审批全群执行 |
| **按 ACL + 按需热集同步**（11） | `items`、`context_nodes`、`context_edges`、`node_layout`、`turn_settled`、`invalidated_warnings`、`pruned_context_nodes`、`attachments`、`attachment_blobs`、`mcp_servers`、`mcp_oauth` | 仅在具备 `sessions_read`/`catalog_read` 时触发：正文、多父图边、画布布局与剪枝墓碑靠变更驱动同步热集（上限 64）与在看 SSE，冷会话按需拉齐；附件按 BLAKE3 哈希物理去重并按需 2 MiB 分块拉取；MCP 仅 `shared = 1` 时同步 | 小容量设备被大附件撑爆，或受限节点越权拉取正文与 OAuth 令牌 |
| **死守本机 & 本地派生**（18） | `local_node`、`local_admin_vault`、`local_ext_trust`、`extension_drafts`、`gov_admins`、`gov_nodes`、`gov_consumed_tickets`、`gov_ext_approvals`、`sessions.local_status`/`local_error`、`mcp_oauth.pending`/`pending_refresh`、`sync_hot_sessions`、`peer_catalog_cursors`、`peer_gov_cursors`、`sync_vectors`、`item_attachments`、`active_context`、`active_system_blocks`、`unattached_items`、`pending_inputs`、`session_leaves` | 节点 `ML-DSA-65`/Ed25519 私钥、加密 Admin 副章锁盒、本机扩展单点授信与未提交草稿、本地 HLC/目录/治理水位、各节点游标与本地运行态**永远不上网**；4 张治理视图表（含 `gov_ext_approvals`）与 5 张上下文派生表全部由本地事务确定性重建（扩展私有 SQLite `ext.db` 亦独立存放本机数据目录，绝不上网） | 私钥/草稿泄露、未审批代码自动执行、同步游标错乱 |

**离线并发合流规则**：同时改配置按 HLC 逐字段取新；同幂等键跨机撞车自动归入最小 `ItemId` 规范等价类防重跑；删会话写不可逆 `deleted = 1` 墓碑绝不复活；断网双边同时开跑自动长出并存 DAG 冲突分支，可用 `DELETE /sessions/{sid}/branches/{head_id}` 经 `pruned_context_nodes` 永久剪枝，或用 `POST /sessions/{sid}/fork` 零字节复制克隆为独立新会话并行跑。

---

## 三、1-hop 直连执行控制：只对 `exec.run` 成员敲门，离线 Worker 不挡路

会话执行的互斥依然遵循纯 AP 本地优先哲学——像一套**“直连合租白板 + 进屋前贴 10 秒便签敲门 + 断网自己做主”**的机制（[src/cluster/exec.rs](../src/cluster/exec.rs)），并在引入非平权 ACL 后补上了精确的角色隔离：

### 1. 本机账本与合租白板（`PresenceSync`）

- **本地占有与私有叠加态**：本机运行模型或挂着后台 `codemode` 任务时，占有记录写入内存 `PresenceState`，高频 `running`/`pausing` 状态只写本地 `sessions.local_status` 绝不上网，停稳回 `idle`/`paused` 才写回共享 `status`。
- **白板视野按 ACL 过滤**：`PresenceSync` 发出前，若对端既没有 `sessions_read` 也没有 `exec.control`（例如 `Worker`），清空 `sessions` 列表只交换网络诊断摘要，不把正在跑的会话 ID 暴露给 `Worker`；收到对端白板时，若对方没有 `exec.run` 权限，同样忽略其上报的会话占有，防止恶意 `Worker` 假报占有卡死主节点会话。

### 2. 门口敲门、0-RTT 本机发信与离线 `Worker` 豁免（`online_exec_run_peers`）

在跨地域广域网集群（例如笔记本直连 200 ms 延迟的云端 VPS）里，本机发消息如果每次都先串行同步目录、同步正文再敲门并同步等通知回包，会凭空增加 1 秒以上的卡顿。因此 MyGo 把**投信热路径**与**开跑门禁**拆得极干净：

- **常规本机投信（`POST /sessions/{sid}/messages`）与元数据改写（`PATCH /sessions/{sid}` 非切分支）做到 `0 RTT`**：`resolve_session_writer(sid, probe_remote = false)` 直接查看实时白板 `PresenceState`——若已知远端节点正在运行此会话则立刻单跳转发（实现实时 `steer`）；若无人占有则走 `sync_session_on_demand`（本地干净热会话 **0 RTT** 直接落盘，输入框毫秒级清空上屏）。仅对撤回（`DELETE /messages/{mid}`）与切换分支头（`active_head`）保留 `probe_remote = true` 发起 1 次 `CheckOccupancy`（并顺手复用回包里的 `session_vector` 检出领先对端按需追平）。
- **开跑与删会话门禁只对在线 `exec.run` 成员敲门（`1 RTT`）**：调 `PUT /sessions/{sid}/run`、删会话（`DELETE /sessions/{sid}`）或剪枝（`DELETE /sessions/{sid}/branches/{head_id}`）时，门禁 `acquire_connected_gate` / `acquire_delete_gate` 先算出 **`online_exec_run_peers`**：
  - **若本机自身既无 `exec.run` 也无 `exec.control`**（比如你在 `Worker` 机器上起了纯本地会话），直接返回空列表、不向集群发任何探测；
  - **若本机是 `Admin` / `Member`**，只挑选当前在线且治理视图中 **`exec.run == true`** 的成员节点参与 1-hop `CheckOccupancy` 探测。**`Worker` 与 `Observer` 无论在线还是掉线，都不会进入探测名单，因此永远不会拖慢或阻塞 `Admin`/`Member` 跑会话或删会话！**

其余四步敲门流程既守住 1-hop 防双跑，又把常态往返压到唯一 1 次：
1. **单机或断网孤岛直接放行**（无在线 `exec.run` 同伴时本地验完即跑）；
2. **先走按需 `sync_session_on_demand`（干净热会话 0 RTT，脏/冷/不完整会话先并发 `tokio::join!` 追平保护 `CLAIM_TTL`），查白板后立 10 秒自清抢跑便签 `RunClaim`**（若本地缺会话引用的新模型/供应商目录则自动补拉一次目录并重试）；
3. **向在线 `exec.run` 同伴并发唯一 1 次 1-hop `CheckOccupancy`（超时 `3s`）**：遇已删墓碑拉回返 `404`；遇活跃占有或同毫秒抢跑返 `409`（同毫秒按 `node_id` 字典序破冰重试最多 6 次）；遇对方进度领先先放便签走 `sync_session_strict`（内部 `CatalogSync` 与 `SessionSync` 并发执行）追平再重探；遇健康在线成员探针超时绝不静默放行，重试耗尽返 `503`；
4. **验分支补附件、便签升格 `committing` 落盘点火、同步释放本地便签并立刻返回 HTTP，同时在后台有序异步完成 `PresenceSync -> ReleaseClaim`**：保证对端先看到新占有再撤掉临时便签，且绝不额外拖慢开跑响应；正式开跑后零心跳，中途断网绝不杀任务。

---

## 四、跑起来之后：控制面转发与双向原语能力门禁

1. **会话执行面（`mygo/exec/1`）**：
   - `PUT /sessions/{sid}/run` 可传 `{ "node": "<id或名称>" }` 指定在线成员节点点火（WebUI 执行节点选择器自动只列有 `exec.run` 权限的节点）；若对 `Worker`/`Observer` 发起 `StartRun` 或反向由 `Worker` 操控主节点会话，`ExecServer` 入口校验双边 `exec.control` / `exec.run` 后当场返回 **`403 Forbidden`**。
   - 与合法 `Runner` 直连在线时，发消息、撤回、改标题、软硬暂停、查/杀任务与共享 SSE 中继（按 `session_id` 共享单条上游流，上限 64 路，出口 256 条 `SeenSavedItems` 去重）自动单跳转发；`SubscribeSessionEvents` 同样要求调用方具备 `sessions_read` 或 `exec.control`。
2. **跨节点原语能力面与单跳远程视角代理（`mygo/cap/1`，[src/cluster/cap.rs](../src/cluster/cap.rs)）**：
   - 沙箱内 `cluster.nodes()` 会为每个节点返回 `{ id, name, ..., role, exec_run, capabilities }`，明确告知模型对每个节点可调用哪些原语；
   - `CapServer::handle_stream` 在受理每条跨节点 `fs.*` / `http.request` / `proc.exec` / `mcp.*` / `mygo.request` 前，实时计算 `effective_remote_capabilities(调用方 ACL, 目标机 ACL, 调用方 ID, 目标机 ID, 目标机本地天花板)`——**调用方允许调、目标机允许提供、且未被目标机 `--cap-deny`/`--worker-mode` 禁止**三者同时满足才放行，否则立刻返回带标准错误码的 **`EACCES`**。因此 `Admin`/`Member` 可以安全指挥 `Worker` 读写文件、跑命令、调本机 MCP，而 `Worker` 反向触碰 `Admin`/`Member` 的任何原语都会被硬拦截；
   - 宿主节点的单跳远程 WebUI/API 反代（`ANY /nodes/{node_id}/api/{*rest}`，[ADR-0019](../docs/adr/0019-single-hop-remote-webui-and-api-proxy.md)）同样直接复用 `cap` 通道的 `CapReq::HttpStream { method: "mygo.request", stream_response: true }`（`proxy_remote_http`），与沙箱远端调用共享同一套 `mygo_api` 双向 ACL 与本地天花板校验，零额外 ALPN 协议开销。

---

**上一篇**：[07 · 实时流、HTTP API、内置文档与 WebUI](07-realtime-api-and-webui.md) · **返回目录**：[总览](README.md) · **下一篇**：[09 · 部署运维与瘦身发布](09-deployment-testing-and-tooling.md)
