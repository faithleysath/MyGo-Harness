# How MyGo Harness Works

MyGo Harness 是一个用 Rust（`1.100.0`，edition 2024）编写的极简常驻 Agent 运行框架。开机默认处于单机态（零 UDP 监听），建群或凭入群券/离线工牌入群后按需绑定全栈后量子 `iroh` QUIC（`X25519MLKEM768` + `ML-DSA-65` + `SLH-DSA-SHA2-128s`），在签名治理日志与细粒度 ACL 的约束下基于半格律 CRDT 与上下文 DAG 无冲突同步数据，并支持跨节点能力调度与控制/执行面分离。

剥到骨子里，整套架构只靠三根柱子撑住全部复杂度：

1. **可停可续、可分叉的 DAG 两本账循环**：流水账 `items` 只增不删，排好序的历史写成上下文 DAG `context_nodes` 并按当前分支头 `active_head` 投影到 `active_context`；配合门外信箱 `pending_inputs`、只增结账集 `turn_settled`（推导出 `needs_model`），以及分享稳态 `status` 与本机叠加态 `local_status` 的拆分，把软硬暂停、重试、退出与分支切换统一起来。
2. **单网络线配独占记账员 + 后量子主权私有集群**：整个进程一条单线程 Tokio 事件循环接网，一条独占 `sqlite` 线程握着 `mygo.sqlite3`，绝不跨网络 I/O 持锁，靠“顺手拼车”与“不可变快照切片”扛住高并发；组网后由 24 词 Root 主印、多独立 Admin 副章与只增签名治理日志 `gov_events` 管住成员资格与四平面 ACL，数据走按权限裁剪的半格律 CRDT，会话执行走面向 `exec.run` 节点的“1-hop 直连白板占有 + 门口探测互斥”。
3. **最小完备原语的云化 `codemode` 沙箱**：模型手头只有 `codemode` 与原地等信的 `codemode_wait` 两把外层工具；会话事件与任务管控收归沙箱内的 `session` 与 `task` 命名空间，所有对文件、命令、HTTP、MCP 和节点自身 API 的操作全部收进 `cluster.node(target)`，跑在受监管的 QuickJS 工人线程池里并按需经 `mygo/cap/1` 跨节点执行。

---

## 全局架构一览

```mermaid
flowchart TB
    Client["外部客户端 / mygo exec / mygo cluster / 浏览器 WebUI"] -->|TCP + Bearer Token| TcpRouter["TCP 监听（默认 127.0.0.1:26946..27045）"]
    Client -->|"Unix Socket（免 Token，限 Unix）"| UnixRouter["Unix Socket（mygo-uid/mygo.sock）"]

    TcpRouter --> Auth["恒定时间 Bearer 鉴权"]
    TcpRouter -->|回环地址免鉴权| Docs["/docs 与 /openapi.json"]
    TcpRouter --> WebUI["内嵌 Preact WebUI（/、/ui/* 与 /nodes/{id}/ 引导壳）"]
    UnixRouter --> WebUI

    Auth --> ApiLayer["Axum HTTP 路由 + 外层单跳节点反代（/nodes/{id}/api/*）+ 统一 SSE 广播中心（Hub）"]
    UnixRouter --> ApiLayer

    subgraph Runtime["主进程：单线程 Tokio 运行时 + 独占 SQLite 记账员"]
        ApiLayer -->|"容量 64 通道（顺手拼车 <= 32 笔）"| Sqlite["sqlite 专用线程（WAL + 独占锁）"]
        ApiLayer --> Agent["Agent 循环 Worker（按会话跟踪）"]
        Agent <--> Sqlite
        Agent -->|"流式 SSE（Responses / Chat / Messages）"| Upstream["上游大模型（OpenAI Responses / Chat Completions / Anthropic Messages）"]
    end

    ApiLayer <-->|"集群控制 / 远端执行与 SSE 中继"| Cluster["后量子 iroh QUIC 集群（按需绑定，aws-lc-rs X25519MLKEM768 + ML-DSA-65 握手：mygo/cluster/1 治理与数据同步、mygo/cap/1 能力转发、mygo/exec/1 1-hop 占有白板/探测/中继、mygo/join/1 入群准入）"]
    Cluster <-->|"GovSync / NotifyDirty / 按 ACL 裁剪的 CatalogSync & SessionSync（2 MiB 分块）"| Sqlite

    Agent -->|"2 个工具（codemode / codemode_wait）"| Pool["JS 工人线程池（默认 min(核数, 4)）"]

    subgraph Sandbox["QuickJS 车间（每任务 96 MiB 内存 / 256 KiB 栈）"]
        Pool --> VM["QuickJS 异步脚本 + 64 微任务轮转"]
        VM -->|"cluster.node(target)（本地或 mygo/cap/1）/ task.* / session.emit / sleep"| HostIO["宿主管控 I/O（node.fs / node.http / node.proc；全局 32 槽位 / 128 流句柄）"]
        VM -->|"node.mygo.request（免 Token 直调）"| InternalApi["目标节点内部路由（含 /openapi.json 与 /ui/app.*，不含 /nodes/*）"]
        VM -->|"node.mcp.*"| McpPool["按会话隔离的 MCP 连接池（上限 64 条）"]
    end

    HostIO -->|受管进程组 / JobObject| ChildProc["外部命令与子进程树"]
    McpPool -->|"Streamable HTTP + OAuth 2.1"| RemoteMcp["远端 MCP 服务"]
    McpPool -->|"Stdio 子进程（换行 JSON-RPC）"| LocalMcp["本地 MCP 工具进程"]
    InternalApi --> ApiLayer
```

---

## 阅读路线（从底往上，共 10 篇）

| 篇目 | 文档 | 它解决什么问题 | 核心机制与涉及模块 |
| :--- | :--- | :--- | :--- |
| 第 1 篇 | [核心抽象与 Agent 循环](01-agent-loop.md) | 对话怎么存、怎么推着走、怎么安全停、防死循环和崩后收残局 | `items`、`context_nodes` DAG 与 `active_context` 投影、投信与点火分离、`step`、`steer`、`pending_inputs` 与 `turn_settled`、双轨状态拆分、叶节点分支切换、软/硬暂停、截断工具自恢复、历史派生防死循环护栏、重试、优雅退出、按 `input_head` 归属恢复 |
| 第 2 篇 | [底层底座：单记账员、合批落盘、流式读写与防重](02-storage-and-concurrency.md) | 只有一个记账员，为什么多人并发投信、翻账、删会话不堵不乱且常驻内存可控 | 单线程运行时 + 独占 `sqlite` 线程（终态 Schema `v5`、39 张表、`unattached_items` 与持久 HLC）、迁移前 `VACUUM INTO` 热备与 `wal_mark` 回滚哨兵、容量 64 通道、32 笔顺手拼车与显式 `DbTx`/`savepoint`、运行世代核验、`JsonRows` 不可变快照分页 + `X-History-View`、重试请求体复用与分段增量 `WireMemo`、`Idempotency-Key` 规范等价类、无跨表外键防重、规范墓碑删会话、macOS `Direct` 分配器与 Linux `malloc_trim` |
| 第 3 篇 | [模型目录、多模态附件与精确计费](03-catalog-media-and-billing.md) | 怎么管多家模型、按需同步大文件媒体、不差一厘钱地算账并定位缓存失效 | 三协议供应商与 `models.dev` 一次性线程拉取解析、独立 `protocol_ts`/`max_output_ts`/`cache_ttls_ts`、思考块跨模型身份隔离、Responses `strict: true` 工具 schema、Anthropic `5m`/`1h` 三断点缓存与 `cache_diff` 失配归因、四道校验铁门、50 MiB 有界流式附件、`cache_write_1h` 与 `cost_nano_usd` 结算 |
| 第 4 篇 | [Codemode 上篇：最小完备原语、独立车间与宿主能力](04-codemode-sandbox.md) | 怎么让模型写 JS 安全干重活，既不冻住主线程也不留孤儿进程 | JS 工人池与 QuickJS 隔离、`cluster`/`session`/`task` 冻结命名空间、Web 标准全局（`TextEncoder`/`TextDecoder`、`URL`/`URLSearchParams`、`atob`/`btoa`）、跨节点流句柄与背压、`fs`（字节切片与 `realpath`）/`http`（可选重定向）/`proc.exec`（进程笼、Unix POSIX 管道崩溃生命线、非交互环境净化与 1 MiB 首尾保留）、`node.mygo.request`、256 KiB 文本 / 52 MiB 媒体双预算与 `savepoint` 落盘 |
| 第 5 篇 | [Codemode 下篇：前后台分流、原地等信、实时透视与租期恢复](05-codemode-lifecycle.md) | 脚本跑久了怎么办、没跑完怎么不轮询等信、怎么查进度和防死循环 | 两把外层工具与沙箱内 `task.*`、前后台双轨配额与前台应急预留、90 秒后台欠条、`codemode_event` 与 `wake`、门外双信箱分叉、`codemode_wait` 唤醒弦与 `trigger_code` 探针、`LiveState` 指纹去重、2 小时租期与 `invalidated_warnings`、3 秒等遗言 |
| 第 6 篇 | [外部工具扩展：MCP 协议、双传输与 OAuth 2.1](06-mcp-and-oauth.md) | 脚本怎么连外部工具，怎么防泄密、防 SSRF、并发和跨节点刷新不丢令牌 | 按会话懒连接池、标准 `initialize` 握手与按通知能力缓存、Stdio 两槽预占、`outputSchema` 透传 + 零值实测形状学习与 `compact` TS 渲染、`BinaryData` 打包、结构化错误脱敏、60 秒建连熔断器与未知结果语义、诊断体检、OAuth 2.1 全链路（含受 SSRF 保护的 RFC 7009 撤销）、`EpochLwwAction` 纪元时间戳、`shared` 开关与跨节点刷新协调 |
| 第 7 篇 | [实时流、HTTP API、内置文档与 WebUI](07-realtime-api-and-webui.md) | 打字机实时流怎么不错不漏、前端怎么同步状态、接口怎么暴露、如何免 SSH 切远程节点视角 | 统一 `Hub` 单通道预组帧 SSE（共享 `Bytes`、容量 256）与取消安全 `lag_recovery`、`ALPN mygo/exec/1` 按会话共享跨节点中继、85 路径 / 124 操作接口全景（含 `/sessions/{sid}/graph*`、`/profiles*`、`/extensions*`、`/ext/{id}/api\|ui`、完整 `/cluster/*` 治理接口与外层独占的单跳节点反代 `/nodes/{node_id}/api/*`）、三条路由面、Scalar 文档、编译期 ETag 内嵌 Preact 11 WebUI（含四栏「对话｜画布｜轨迹｜上下文」、离线扩展 Preact SDK、沙箱 iframe 与 `?safe=1` 安全模式） |
| 第 8 篇 | [私有集群：后量子主权治理、无冲突同步与 1-hop 协作](08-cluster-sync-and-execution.md) | 谁有资格拉人踢人、怎么安全接入零数据泄露的 Worker 算力机、多机数据怎么自动合流、怎么既防撞车又低延迟发信 | 双层后量子主权（24 词 `SLH-DSA` Root + 多独立 `Argon2id` 锁盒 `ML-DSA-65` Admin 副章）、纯后量子 `nod_...` 身份、`wire v6` 握手与一次性入群券/离线工牌、只增签名治理日志 `gov_events`（含 `ExtApprove`/`ExtRevoke`）与两阶段重放、四平面原语级 ACL + 本地天花板、按权限裁剪的半格律 CRDT（39 张表，含 `session_mut` 图元同步向量、`profiles`、`extensions` 与 `ext_kv`）与并发补拉、1-hop 直连白板与 `mygo/cap/1` 单跳视角反代 |
| 第 9 篇 | [部署运维与瘦身发布](09-deployment-testing-and-tooling.md) | 怎么跨平台安装、终端直跑、SSH 管集群、自更新、托管服务与自动发版 | 启动握手管道、Token 保密、`--allow-db-rollback` / `--cap-deny` / `--worker-mode` 本地护栏、`mygo exec` 与无头 SSH 集群管理工具 `mygo cluster`（共享本机发现 + 零新增 crate 无回显终端输入）、三平台 CLI 与 `mygo update`（`BLAKE3SUMS` + `--version` 自检 + `.prev`/`.update-pending.json` 自动回滚）、Windows 托盘启动器、统一 `aws-lc-rs` 后量子 TLS 与多平台原生压缩包发布（`.tar.gz`/`.zip`/`.dmg`） |
| 第 10 篇 | [多父上下文图、内置无限画布与 QuickJS 渐进式扩展体系](10-canvas-and-extensions.md) | 怎么原生分叉合流不炸提示词缓存、怎么零三方库画出无限画布、怎么让扩展既安全又能自己造全栈工具 | `context_edges` 多父 DAG 与主父链前缀保缓存、`checkpoint`/`system_block`/`content_block` 与 `ephemeral_tail`、`node_layout` 解耦与 Copy-on-Create Agent Profile、纯 Rust 画布投影与零三方库 Preact 画布（含 Trigger 触发器）、L1–L4 QuickJS 零常驻内存扩展与熔断降级、`ext.db` FTS5 / `ext.kv` CRDT 双轨存储、`pin_node` 受管子进程、PQ 治理信任、全栈 `/ext/{id}/api\|ui` 与防自审批创造模式（4 只官方 JS 狗粮扩展） |

---

## 全书核心术语速查

| 术语 | 一句话大白话 | 首次详讲 |
| :--- | :--- | :--- |
| **`item` 与流水账** | 每发生一件对话事件（发信、撤回、回答、调工具、交结果）在 `items` 表记的一笔不可删改的明细 | [第 1 篇](01-agent-loop.md) |
| **上下文 DAG 与 `active_context`** | 排好序的历史写成 `context_nodes` 只增父链节点，并沿当前 `active_head` 物化投影到 `active_context` 表，真正端给模型看的那份材料 | [第 1 篇](01-agent-loop.md) |
| **`step` 与 `steer`** | 一次模型请求连同它派出去的那批工具收尾归档算一 `step`；中途用户插话不打断本步、下步自动收进上下文叫 `steer` | [第 1 篇](01-agent-loop.md) |
| **`pending_inputs` 与 `turn_settled`** | 前者是精确追踪门外有效待收输入的本地物化表；后者是只增的回合结账集合，只要当前 `active_head` 不在里面就自动推导出 `needs_model = true` | [第 1 篇](01-agent-loop.md) |
| **软暂停 / 硬暂停** | 软暂停让本 `step` 收完尾再停；硬暂停当场掐断，认 `item` 边界保存，未果工具补“结果未知” | [第 1 篇](01-agent-loop.md) |
| **顺手拼车与 `savepoint`** | 记账员把通道口排队的最多 32 笔兼容写单拢进一次刷盘，每人套独立反悔点互不连坐 | [第 2 篇](02-storage-and-concurrency.md) |
| **半格律合并（HLC LWW + 因果向量）** | 所有跨节点同步合并满足交换律、结合律与幂等律——目录按 HLC 时间戳 `*_ts` 取新并借持久化 `catalog_rev` 游标增量拉取，正文与账单按 `(origin_node_id, origin_seq)` 因果向量补齐 | [第 8 篇](08-cluster-sync-and-execution.md) |
| **变更驱动热同步与单调墓碑** | 会话列表全群同步，正文仅靠 `CatalogSync` 变更驱动同步内部有界热集（`sync_hot_sessions`，上限 64）与在看 SSE 会话，冷会话访问时一次性按需拉齐；删除写下只增不减的 `0 -> 1` `deleted` 墓碑防复活 | [第 8 篇](08-cluster-sync-and-execution.md) |
| **控制面 / 执行面** | 集群里任意节点都可接 HTTP 控制与中继 SSE（控制面），真正跑大模型与后台脚本的节点通过 `mygo/exec/1` 独立承接（执行面） | [第 8 篇](08-cluster-sync-and-execution.md) |
| **双层后量子主权与 `gov_events`** | 24 词助记词派生的 `SLH-DSA` Root 主印只管授/撤 Admin 与终极兜底（永不落盘），每台 Admin 各自在本地用口令锁着独立的 `ML-DSA-65` 副章；一切入群、改权、吊销都写成带签名的 `gov_events` 全群同步并确定性两阶段重放 | [第 8 篇](08-cluster-sync-and-execution.md) |
| **四平面 ACL 与本地天花板** | 节点分 `Admin` / `Member` / `Worker` / `Observer` 等权限档位，分别门控数据同步、会话执行、远端原语调用与同伴中继，并与目标机启动参数 `--cap-deny`/`--worker-mode` 取交集，让临时 `Worker` 零数据泄露、禁反打 | [第 8 篇](08-cluster-sync-and-execution.md) |
| **1-hop 直连占有与门口探测** | 仅在具备 `exec.run` 权限的成员节点间靠 `PresenceSync` 交换占有白板、开跑/删会话并发 1-hop `CheckOccupancy` 验冲突与拉齐进度，离线 `Worker` 绝不阻塞主节点；完全断网的孤岛直接开跑，重连后靠 DAG 自动保留双分支 | [第 8 篇](08-cluster-sync-and-execution.md) |
| **价格快照与 `cost_nano_usd`** | 开跑时把当前生效的时段阶梯价冻在 `llm_calls` 里，收尾用纯整数按十亿分之一美元精确结算 | [第 3 篇](03-catalog-media-and-billing.md) |
| **受管命令（进程笼）** | `proc.exec` 和 MCP `stdio` 把子进程关进 Unix 进程组或 Windows `JobObject`，退出/超时时连根清场 | [第 4 篇](04-codemode-sandbox.md) |
| **后台欠条与 `codemode_event`** | 超过 90 秒或显式后台运行的脚本先交回带 `codemode_call_item_id` 戳的收据，后续消息/提醒/完工信另起事件进队 | [第 5 篇](05-codemode-lifecycle.md) |
| **唤醒弦与 `trigger_code`** | `codemode_wait` 在内存里挂根递增序号等门外动静；可选配一次性无副作用探针脚本和它赛跑 | [第 5 篇](05-codemode-lifecycle.md) |
| **`LiveState` 与 `invalidated_warnings`** | 内存中实时抄送 `console`、子进程管道尾部和 MCP 阶段；作废表负责屏蔽门外已过时的续租提醒 | [第 5 篇](05-codemode-lifecycle.md) |
| **世代号（`generation`）** | 每次 MCP OAuth 登录发一块唯一新牌子，配合端点指纹 `auth_fingerprint` 防迟到回调或刷新任务把已注销或换了地址的登录复活 | [第 6 篇](06-mcp-and-oauth.md) |
| **统一 SSE 通道、`gapOpen` 与 `X-History-View`** | 服务端通过 `Hub` 单会话统一通道（容量 256）按序推送成品与草稿，掉队走取消安全的 `lag_recovery`；`X-History-View` 校验历史视图连续性，前端重连锁游标补缺口，切分支直接重拉 | [第 7 篇](07-realtime-api-and-webui.md) |
| **单跳远程节点视角代理（`/nodes/{id}/`）** | 宿主节点仅在外层路由挂载引导壳与 `/nodes/{id}/api/*` 单跳 QUIC 反代（绝不进 `internal_router` 防多跳，拦截 `/cluster/root/*`），直接加载目标节点自配套前端，免 SSH 转发且杜绝前后端版本漂移 | [第 7 篇](07-realtime-api-and-webui.md) |
| **多父上下文图与主父前缀展开** | 靠 `context_edges` 支持单节点多父合流，线性展开时严格沿 `ord = 0` 主父链铺底、公共祖先只认首次，兼顾多支推演与提示词前缀缓存零失效 | [第 10 篇](10-canvas-and-extensions.md) |
| **内置无限画布与 `node_layout` 解耦** | 会话第 4 视图（`对话｜画布｜轨迹｜上下文`），纯 Rust 聚合回合卡与触发器、零三方库 Preact 原生渲染；排版坐标独存 `node_layout` 绝不触发 `session.reset` | [第 10 篇](10-canvas-and-extensions.md) |
| **QuickJS 渐进式扩展（L1–L4）与防自审批创造模式** | 外层仍锁死 2 把工具；扩展按需临时拉起零常驻内存，配私有 FTS5 `ext.db` + CRDT `ext.kv`、BLAKE3 防篡改 + PQ `ExtApprove` 信任、离线 Preact 11 SDK + 沙箱 iframe；沙箱写草稿经 `X-Mygo-From-Sandbox` 硬拦 `403` 严禁自审批 | [第 10 篇](10-canvas-and-extensions.md) |
