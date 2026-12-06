# 第 10 篇 · 多父上下文图、内置无限画布与 QuickJS 渐进式扩展体系

> 这一篇讲三件互相咬合的新能力：怎么把线性的聊天历史升级成**能分叉、能合流、还能挂便签与压缩切点的上下文图**；怎么在浏览器里**零三方画布库**直接画出这块无限画布；以及怎么在不把模型工具表撑胖的前提下，靠 **QuickJS 渐进式扩展**长出压缩、跨节点感知、优雅迁移乃至让 Agent 自己写全栈小工具的**创造模式**。

---

## 一、从单亲树到多父上下文图（[src/graph.rs](../src/graph.rs)、[src/profiles.rs](../src/profiles.rs)）

一句话先讲白：**以前一个对话节点最多认一个“爹”（`parent_id`），现在它能同时认多个“爹”（`context_edges`）——不仅能从任意旧消息原地分叉，还能把两条思路的结论合并成一条继续推演，顺手把系统提示词卡片、多模态参考资料和压缩检查点直接钉在图上。**

打个比方：以前查对话历史像翻一本只能分岔、不能汇合的活页本；现在它像一张**带序号引脚的电路板**——每张卡片（`context_nodes`）可以是普通对话条目（`item`）、系统提示词模块（`system_block`）、多模态参考块（`content_block`）、压缩切点（`checkpoint`）或扩展记账便签（`custom`）；卡片之间靠独立边表 **`context_edges`** 连起来，每条边都标着 `ord`（`0` 号口叫**主父**，`1, 2, ...` 号口叫**次父**）。

### 1. 合流时不把提示词缓存炸穿：主父链优先 + 公共祖先去重

多条支线汇到一个节点时，大模型看到的仍然必须是一维消息序列。怎么排才既不乱序又不把上游 Prompt Cache 砸碎？

- **主父链原封不动打底**：沿 `ord = 0` 的主父链一路铺下来，前面几万 token 的字节序列跟分叉前**一字不差**，Anthropic / OpenAI 的前缀缓存继续稳稳命中；
- **次父增量紧跟其后、公共祖先只认首次**：再按 `ord = 1, 2, ...` 展开次父支线，凡是主父链已经出现过的公共祖先节点自动去重跳过，只把次父支线自己多聊出来的增量接在后面；
- **写边前硬拦环路**：每次 `PUT /sessions/{sid}/graph/edges` 都在独占 SQLite 事务里做可达性防环检查，成环直接拒返 `400`，绝不让展开陷入死循环。

### 2. `checkpoint` 折叠旧账 + `ephemeral_tail` 零抖动尾注

聊久了上下文快满，以前要么硬截断、要么得重写旧历史破坏不可变账本。现在只需要往图里追加一张 **`checkpoint`** 卡片：
- 展开 `active_context` 时，遇到激活链上最近的一张 `checkpoint`，它之前那一长串旧回合自动折叠成这张检查点里的浓缩摘要，而**它前面挂的所有 `system_block` 和它后面的完整活跃尾巴纹丝不动**；
- 与此同时，像“你此刻正跑在哪台机器上”这种每次发请求都可能轻微变化的动态提示，绝不塞进前缀（一塞就让整段缓存报废），而是走独立的 **`ephemeral_tail`** 轨道贴在发给模型的最后一口气上，**不落盘、不污账本、不坏前面 99% 的缓存**。

### 3. 数据与排版解耦 + `wire v6` 独立同步向量 + Agent Profile

- **拖卡片不打断聊天（`node_layout`）**：卡片在画布上的 `(x, y)` 坐标、折叠态和颜色单独记在 LWW 表 `node_layout`。你把卡片拖来拖去只改 `PATCH /sessions/{sid}/graph/layout`，**绝不递增 `view_rev`、绝不触发 `session.reset`、也不惊动大模型**。
- **跨机图元同步（`session_mut` & `wire v6`）**：为了让图边、卡片内容修改和画布坐标也能像聊天正文一样在多机之间无冲突合流，`CLUSTER_WIRE_VERSION` 升级到 `6`（终态 [schema.sql](../schema.sql) `user_version = 5`，共 39 张表），新增独立的 `session_mut` 因果同步向量，依然严格遵循半格律 CRDT。
- **Agent Profile 拷贝即独立（[src/profiles.rs](../src/profiles.rs)）**：常用的一套“模型 + 系统块 + 参考资料 + 启用扩展”可以存成一份 **Profile**（经 `CatalogSync` 全群同步）。用它建会话时按 **Copy-on-Create** 当场拷贝一份独立副本——之后改会话模型或调提示词，不会波及 Profile 和其他旧会话；改 Profile 也不会偷偷改变老会话的回放确定性。

---

## 二、内置无限画布：纯 Rust 投影 + 零三方库 Preact（[web/src/Canvas.tsx](../web/src/Canvas.tsx)）

无限画布不是单独的“全局白板项目”，而是**每个会话自带的第 4 个视角**——直接跟「对话｜轨迹｜上下文」并排挂在顶栏（`对话｜画布｜轨迹｜上下文`），四块视角看的是同一本 `context_nodes` / `context_edges` 账本。

为什么不引入 ReactFlow 这类现成画布框架？因为它们随便就会给单文件二进制多塞几百 KB 甚至上 MB，还会和 MyGo 的只增 DAG 契约打架。我们的拆分非常克制：

1. **后端纯 Rust 做图聚合（`GET /sessions/{sid}/graph`）**：底层一轮对话往往包含用户提问、模型思考、好几轮工具调用和结果等十几条 `items`。后端直接按逻辑回合（Turn Group）聚合成轻量摘要卡，一并带出 `system_block`、`content_block`、`checkpoint`（明确标出哪段是折叠祖先、哪段是活跃尾巴）以及受管事件源/Cron 的虚拟 **`triggers`** 触发器卡片；点开某张回合卡时再按需请求 `GET /sessions/{sid}/graph/turns/{turn_group_id}` 复用既有 `Timeline` 详情弹窗，整张图哪怕有上百回合也秒开。
2. **前端零三方库原生渲染（gzip 增量仅 ~5 KB）**：`Canvas.tsx` 纯靠 CSS Transform（平滑缩放平移）+ SVG 三次贝塞尔连线 + 视口裁剪（只渲染屏幕可见卡片）实现。你可以直接：
   - 从任意历史卡拖出连线原地分叉追问；
   - 把多条支线连进同一张节点、拖动调整主父顺位（`ord = 0` 标亮锁定缓存前缀）；
   - 新建/编辑静态系统块与带图片的参考块、一键自动排版、点击查看完整压缩摘要，并在画布里直观看到外部事件源/Cron 触发器的虚线连线。

---

## 三、QuickJS 渐进式扩展体系（[src/extensions/](../src/extensions/)、[extensions/](../extensions/)）

MyGo 守着一条铁律（[ADR-0008](../docs/adr/0008-minimal-complete-primitives-two-outer-tools.md)）：**不管装多少扩展，暴露给大模型的外层工具永远只有 `codemode` 和 `codemode_wait` 两把**。扩展就像给代码车间加装“插件插座”，按需从轻到重分四层（L1–L4）递进展开：

```mermaid
flowchart LR
    Model["大模型（永远只有 2 把外层工具）"] -->|codemode| Sandbox["QuickJS 沙箱 · cluster.node(target).ext.*（L1）"]
    AgentLoop["Agent 生命周期"] -->|"按需创建、用完即毁（0 常驻 RSS）+ 熔断降级"| Hooks["L2 生命周期钩子"]
    ExtCode["扩展脚本（经过 BLAKE3 哈希 + 双轨信任放行）"] --> Db["L3a 私有 SQLite FTS5（ext.db，仅本机）"]
    ExtCode --> Kv["L3b CRDT 共享键值（ext.kv，随集群同步）"]
    ExtCode --> Svc["L4 受管外部子进程 + pin_node（NDJSON -> external_event）"]
    Browser["浏览器 WebUI / 单跳远程视角"] -->|"sandbox iframe + postMessage RPC"| ExtUi["M3 全栈扩展 /ext/{id}/ui & /api（离线 Preact 11 SDK）"]
```

### 1. L1–L4 四层能力与零常驻内存

- **L1 · 节点扩展模块（`cluster.node(target).ext.<id>`）**：与 `n.fs`/`n.http`/`n.proc`/`n.mcp`/`n.mygo` 完全统一挂在节点句柄下（无裸全局 `ext`），既不往外层工具表多塞哪怕一个 token，又能按集群 `ext` 原语 ACL 直接跨机调用远端节点上的扩展工具；
- **L2 · 生命周期钩子**：`before_step`（步前状态核对与切机事件记录）、`transform_context`（拼 `ephemeral_tail` 临时尾注）、`on_context_overflow`（上游报超长时当场补压并让内核自动重试）、`before_settle`（回合收尾前无打断落盘剪枝结果或触发跨机交接）、`after_turn`（自动阈值压缩）、`on_event`、`on_cron`。每次触发都在**临时 QuickJS 实例里跑完即毁（空闲 0 内存）**，外层套了全局**熔断降级器**——就算某个坏扩展连续崩溃或死循环，也会自动 Fail-Open 熔断并告警，绝不拖垮主对话循环；跨钩子临时信息放进每会话内存暂存区 `ext.scratch`。
- **L3 · 双轨持久化存储（各干各的活）**：
  - **`ext.db`（私有 SQLite + FTS5）**：每个扩展独享独立数据库文件（绝不碰主账本 `mygo.sqlite3`），内置全文检索和基于 `interrupt_handle` 的超时急停，只存本机、不同步集群——用来放重日志、索引和大体量缓存；
  - **`ext.kv`（半格律 CRDT 键值表）**：轻量配置和需要多台机器一致的状态放这里，自动随 `CatalogSync` 跨节点收敛。
- **L4 · 受管外部子进程与 `pin_node`**：像 Telegram / 飞书消息桥这类必须常驻的外部程序，复用内核的受管进程笼与崩溃生命线托管，子进程只要往 stdout 吐一行 NDJSON，内核就自动转成结构化 **`external_event`**（`POST /sessions/{sid}/events` 同款）唤醒对应会话；配合 **`pin_node`** 把服务钉死在指定一台节点（例如公网 `hk-vps`）上，其他机器自动跳过启动（`pinned_to_other_node`），卸载扩展时连根清理子进程、零孤儿残留。

### 2. 集群里的安全底线：BLAKE3 防篡改 + 后量子双轨信任

在多节点集群里，最怕“一台机器装了野插件，顺着同步把所有机器都攻破”。MyGo 设了三道硬门闩：

1. **BLAKE3 内容指纹（Fail-Closed）**：每个扩展包按规范路径与内容算出 `content_hash`，运行前实时核验——源码哪怕被改了 1 个字节，状态立刻变 `hash_changed` 当场拒跑；
2. **双轨信任裁决**：同步到其他节点的新扩展一律落在 **`pending_approval`** 静默挂起，绝不自动执行。要么由本机用户在本地点一次**单点同意**（写本地 `local_ext_trust`），要么由持有 Admin 锁盒口令的管理员用 **`ML-DSA-65` 副章签发 `ExtApprove` 写入 `gov_events`**（[ADR-0018](../docs/adr/0018-pq-root-admin-governance-and-acl-cluster.md) 同源治理日志），全群验签一致放行；吊销时发 `ExtRevoke` 立刻全群停服；
3. **硬天花板高于一切**：受限 `Worker` 节点的 `--cap-deny` / `--worker-mode` 权限天花板永远压过扩展自身声明，任何扩展都不可能替 `Worker` 越权套取权限。

### 3. 全栈扩展、离线 Preact SDK 与防自审批创造模式（[src/extensions/fullstack.rs](../src/extensions/fullstack.rs)、[drafts.rs](../src/extensions/drafts.rs)、[web/src/ExtHost.tsx](../web/src/ExtHost.tsx)）

扩展不止能写后端脚本，还能自带完整前后端：
- **后端 `/ext/{id}/api/*`**：直通扩展的 `routes.js`（支持 JSON、二进制与 SSE；内核入口剥离 `Authorization`/`Cookie` 防泄密），并且天然兼容 [ADR-0019](../docs/adr/0019-single-hop-remote-webui-and-api-proxy.md) 的 `/nodes/{node_id}/api/ext/...` 单跳远程代理；
- **前端 `/ext/{id}/ui/*` + 零构建离线 Preact 11 SDK**：内核额外内嵌了仅 **~8.5 KiB gzip** 的 `preact` 11 + `htm`（`html` 模板标签）+ `mygo/sdk`（自动通过相对路径 `/ext/{id}/ui/__mygo_sdk/*` 注入 `importmap`，离线与单跳远程反代都能开箱即用，写前端无需 Webpack/Vite/npm）；
- **隔离沙箱与安全逃生**：所有扩展界面（支持 `sidebar` 侧栏页和 `session_action` 会话动作按钮挂载）全部关在不带 `allow-same-origin` 的 `<iframe sandbox="allow-scripts allow-forms allow-downloads">` 里，通过 `postMessage` RPC 桥按需通信；一旦误装坏界面，URL 加上 **`?safe=1`** 立刻屏蔽全部扩展前端，直达设置页一键卸载；
- **防自审批创造模式（`builtin:creator-mode`）**：Agent 可以在 `codemode` 里直接调用 `/extensions/drafts/*`（或一键 Fork 官方内置扩展）写代码、跑 **Rust 侧纯编译语法检查与权限/文件 Diff**（`validate` 不执行任何副作用代码）、再 `submit` 推送一张带完整权限清单与代码 Diff 的审批卡到 WebUI。但**内核对所有来自 `codemode` 沙箱或扩展的请求强制打上不可伪造的 `X-Mygo-From-Sandbox` 标记**（外层 TCP 鉴权先剥离外部伪造头），凡调 `approve` / `revoke` / `reset-builtin` 一律硬拦 **`403 Forbidden`**——Agent 可以替你造好工具，按同意生效键的只能是屏幕前的人类。

### 4. 四只开箱即用的官方内置 JS 狗粮扩展（[extensions/](../extensions/)）

为了验证整套扩展 API 不是纸上谈兵，4 项高频核心能力全部用真实的 JS 扩展源码内嵌在二进制里（支持一键 Fork 魔改、一键 `reset-builtin` 还原）：

| 内置扩展 | 解决什么问题 | 用到了哪些内核机制 |
| :--- | :--- | :--- |
| **`compaction`** | 零额外 LLM 调用的确定性上下文压缩、按不可变 `item_id` 回查原文/零拷贝唤回旧原图、分支隔离式 `prune` 修剪、超限自动补压重试与结构化后台事件 `×N` 折叠 | L1 `n.ext.compaction.{compact,recall,prune}` + L2 `after_turn`/`on_context_overflow`/`before_settle` + `checkpoint`/`custom` 节点 + `ext.scratch` |
| **`node-awareness`** | 让模型随时知道当前正跑在哪台节点且不破前缀缓存；跨节点接力运行时自动在账本里记一笔 `node_switched` 持久事件 | L2 `transform_context`（`ephemeral_tail`）+ `before_step`（`custom` 记录上次运行节点 + `external_event`） |
| **`graceful-migration`** | 会话运行中途需要换到另一台机器（如把 Mac 上的任务优雅迁去 `hk-vps`）：一键发起迁移、让模型用跨节点流搬完临时文件后回调 `complete`，内核在回合收尾自动把会话切去目标节点续跑 | L1 `n.ext.graceful_migration` + L2 `before_settle` 远端交接 + M3 `/ext/.../api` 与零构建 Preact `session_action` 一键迁移按钮 |
| **`creator-mode`** | 引导模型在沙箱里直接给 MyGo 造新扩展（含私有 SQLite、HTTP 接口与零构建 Preact 界面），自动做脚手架校验并提交给人类审批 | 静态系统指南 + L1 `n.ext.creator_mode` + `/extensions/drafts/*` 防提权草稿流 |
