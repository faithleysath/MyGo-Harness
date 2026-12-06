# 07 · 实时流、HTTP API、内置文档与 WebUI

前面六篇把后端的账房、循环、沙箱和外部扩展全立起来了。可真把系统摊到桌面上让人用，还得解决三件事：

1. **屏幕怎么既能看到模型实时吐字（打字机流），又能保证几十个浏览器窗口围观时不漏字、慢窗口还不拖垮主循环？**
2. **整套 HTTP 接口到底怎么分区暴露、在哪道门验 Token、在哪道门放行？**
3. **不想另外架一套笨重的前后端工程，怎么只靠同一个二进制直接端出轻量、零闪屏、弱网不覆盖的 WebUI 与 API 文档？**

---

## 两级实时 SSE 流：围观再多也不堵门

如果只推写进 SQLite 的成品 `item`，人要干等整段话说完才看得见；可要是把模型吐出的每个半截字符都塞进数据库，又会污染只增不删的账本。[src/events.rs](../src/events.rs) 和 [src/model.rs](../src/model.rs) 为此搭了一套由 **`events::Hub` 统一收口的广播中心**，既能实时跳字，又不把半成品记进账本。

### 1. 全局流与单会话统一通道

- **全局流 `GET /events`（容量 256）**：连上先发 `ready`（`{}`），之后广播 `session.created` / `updated` / `status` / `deleted`、同步落库触发的 `catalog.updated` / `mcp.updated` / `cluster.updated` 以及在线更新进度 `system.update` 供侧边栏和设置页刷新；掉队者收到 `resync`。
- **单会话流 `GET /sessions/{sid}/events`（容量 256，统一收进 `Hub`）**：每个活跃会话只维护**一条统一广播通道**和单调递增的会话内序号 `next_seq`（空闲且无草稿时由 `remove_idle_stream` 立刻回收槽位）：
  - **成品事件**：记账员只在事务 `COMMIT` 真正落盘之后，经 `Hub` 推入同一条通道（`item.saved`、`session.status`、`session.updated`、`session.reset`、`attempt.retry`），零订阅者直接短路连 JSON 都不拼；有订阅者时一次性把完整 `event: ...\ndata: ...\n\n` SSE 帧预编进共享 `Bytes`，几十个本地订阅者零拷贝直接吐给网络，不再逐连接重复组帧；
  - **临时草稿事件**：上游吐字经过 `DeltaBatcher`（满 **30 毫秒** 或 **256 字节**打包一次，内部复用缓冲免重复分配）同进这条通道发出 `item.started`、`item.delta`、`stream.clear`。内存里另留一份每字段封顶 **256 KiB** 的 `ActiveDraft` 影子草稿（按草稿版本号懒缓存已编码的 `stream.snapshot` 共享帧，避免并发连入时反复序列化）——刷新页面或半路点进来时，紧跟着 `ready` 就收到 **`stream.snapshot`** 立刻把半截话续上。

### 2. 防串页视图令牌 `X-History-View` 与分支同步

- `/history`、`/context` 与 `/events` 的响应头均携带当前 **`X-History-View`**（`<instance_id>:<view_rev>`），`/events` 首包 `ready` 和掉队 `resync` 也会携带 `view`。
- 用户切叶节点 `active_head`、或远端同步引发分支切换 / 乱序插旧项（`out_of_order_view`）时，后端递增 `view_rev` 并广播 `session.reset`（若远端 `CatalogSync` 切走了本机正在跑的分支，立刻由 `abort_active_session_worker` 停掉旧 Worker）；翻页接口带上 `?view=<token>` 一旦对不上当场返 **`409 Conflict`**。

### 3. 跨节点共享实时流中继（`ALPN b"mygo/exec/1"`）

- 单会话流核心封装在可复用的 `SessionEventStream`（同时服务本地 HTTP SSE 和远端 `ExecServer::handle_subscribe_events`，关闭时顺手 `remove_idle_stream` 回收空闲槽位）；浏览器开着页面期间，`Hub` 的内存活跃订阅表也会让集群同步引擎自动跟进该会话的 `NotifyDirty`，关页即释放，不污染持久化热集。
- 浏览器连上**非执行节点**的 `GET /sessions/{sid}/events` 时，接入节点按 `session_id` 在 `Hub` 里共享**同一条**上游 `SubscribeSessionEvents` QUIC 中继（同一远端会话开十几个标签页也只占远端 1 条流，全局上限 **64 路**；纯单机未组群前提前打开的连接也会监听 `subscribe_cluster_active()` 无缝切入中继而不重复吐快照）。
- 远端帧头直接携带 `item_id`，接入端免去对每条 `item.saved` 重解析 JSON；共享中继将收到的事件一次性预组帧为共享 `Bytes` 扇出给所有本机读者，同时维护有界影子草稿（每字段封顶 256 KiB），确保半路新连入的浏览器立刻拿到精确的 `stream.snapshot` 并无缝衔接后续增量；出口处保留容量 **256 条**的 **`SeenSavedItems`** 去重窗口（防同条记录既走中继又走同步落库被吐两遍），远端断线或切换 Runner 时自动补发 `resync` 并重连，最后一个标签页关闭时自动释放上游流。

### 4. 单通道顺序保证与取消安全的掉队补救

因为成品与草稿都走同一把锁、同一条 `broadcast` 通道按 `SessionStream.next_seq` 严序入队，彻底消除了双通道之间的乱序重排复杂度：
1. 订阅瞬间在锁内同时拿到 `rx`、当前 `ActiveDraft` 快照以及覆盖水位 `min_seq`，任何 `seq < min_seq` 的旧消息直接跳过；
2. 慢窗口积压超 256 条触发 `RecvError::Lagged` 时，`SessionEventStream::next_inner` 同步调用 `hub.lag_recovery(sid)`（**在 `recv()` 返回后不跨越任何 `.await`**，保证 `tokio::select!` 取消安全，绝不丢 `resync`）：立即推进 `min_seq`、清空残余队列、把最新 `stream.snapshot` 或 `stream.clear` 排在 `resync` 之后，并顺手用 `try_recv` 排干通道里已被补课覆盖的旧帧，替环形缓冲区腾满余量。

---

## HTTP API 全景、三条路由面与内置 OpenAPI 文档

整套系统共暴露 **85 条路径、124 个操作**，完整 OpenAPI `3.1.0` 契约包含全套会话/画布/Agent Profile/扩展与草稿/全栈 `/ext/{ext_id}/api|ui`、后量子集群治理与单跳节点反代定义，在编译期嵌进 [src/openapi.json](../src/openapi.json)。会话对象携带 `runner_node_id`、`active_head` 与 `branches`（`BranchHead[]`）；`/history`（支持 `ids`/`q`/`kinds`/`all_branches`）、`/context` 与 `/events`（`GET` 订阅 SSE / `POST` 投递结构化 `external_event`）统一通过 `X-History-View` 与 `?view=` 校验视图连续性（失配即返 `409 Conflict`）。

| 模块 | 路由一览 | 核心职责 |
| :--- | :--- | :--- |
| **供应商、模型与目录**（14） | `GET/POST /providers`，`GET/PATCH/DELETE /providers/{id}`，`POST .../restore`，`GET .../remote-models`<br>`GET/POST /models`，`GET/PATCH/DELETE /models/{id}`，`POST .../restore`，`GET /catalog/presets` | 维护多上游地址/密钥（脱敏）、远端模型发现、`models.dev` 预设目录、模态/档位/价目表及软归档恢复 |
| **会话与账本**（10） | `GET/POST /sessions`，`GET/PATCH/DELETE /sessions/{sid}`<br>`POST /sessions/{sid}/fork`，`DELETE /sessions/{sid}/branches/{head_id}`<br>`GET /sessions/{sid}/history`，`GET /sessions/{sid}/context`，`GET /sessions/{sid}/diagnostics` | 管理会话生命周期、免切换直接 Fork、剪除冲突分支、DAG 分支切换（本地切 `active_head` 时即停旧分支后台 `codemode` 任务）、带 `created_at`/`origin_node_id` 与 `view` 的流式分页，以及只读深度诊断（上下文构成、跨协议/跨模型跳过推理、缓存失效点及其 `cache_diff` 归因、Top-10 重条目、分支 LCA/ahead/behind 与同步向量） |
| **排队消息**（3） | `GET/POST /sessions/{sid}/messages`，`DELETE /sessions/{sid}/messages/{mid}` | 投信（`Idempotency-Key` 幂等）、查排队、撤回未进上下文输入 |
| **运行、流与任务**（7） | `GET /events`，`GET /sessions/{sid}/events`<br>`PUT/DELETE /sessions/{sid}/run`<br>`GET .../tasks`，`GET/DELETE .../tasks/{tid}` | 点火（可传 `{ "node" }` 指定直连同伴，离线返 `503`、群内已占用返 `409`、完全断网本机直接跑）/软硬暂停（`?mode=soft\|hard`）、订阅实时 SSE、查活跃任务列表（默认轻量摘要，`?include_output=true` 附带实时尾部、QuickJS 内存采样、I/O 槽位与宿主机原语调用统计）及查停单个任务 |
| **媒体附件**（4） | `GET/POST /attachments`，`GET/DELETE /attachments/{id}` | 分页查询附件元数据与引用状态（支持 `?unreferenced=true\|false`）、上传不超过 50 MiB 多模态原文件（按内容哈希物理去重，限流返 `429`）、跨节点 2 MiB 分块流式下载，以及手动删除不再被引用的附件 |
| **调用与计费**（3） | `GET /calls`（支持 `?ids=...` 最多 200 条批量查与 `since`/`until` 筛选），`GET /calls/summary`，`GET /calls/{id}` | 查询每轮上游调用明细与汇总：含 9 阶段耗时分解、TTFB/TTFT、TPS、上/下行体积与网速、流式抖动（ITL）、Prompt Cache 节省额、白名单上游头、重试历史与 `cost_nano_usd` |
| **MCP 与 OAuth**（10） | `GET/POST /mcp/servers`，`GET/PATCH/DELETE /mcp/servers/{id}`，`POST .../test`<br>`GET/DELETE .../oauth`，`POST .../oauth/login`，`POST .../oauth/callback` | 注册传输与 `shared` 开关、并发 4 体检探测、启动/手动/撤销 OAuth 2.1 |
| **集群与治理**（20） | `GET /cluster`，`PATCH /cluster/self`，`GET /cluster/identity`，`POST /cluster/init`<br>`POST /cluster/tickets`，`POST /cluster/grants`，`POST /cluster/join`，`POST /cluster/leave`<br>`PATCH /cluster/nodes/{node_id}/acl`，`DELETE /cluster/nodes/{node_id}`<br>`POST /cluster/admin/prepare`，`POST /cluster/root/{grant-admin,revoke-admin,override-node}`，`POST /cluster/sync`<br>`ANY /nodes/{node_id}/api/{*rest}`（仅外层鉴权路由） | 查集群/治理与双端 NAT/路径指标（含每同伴的 `can_proxy_api`）、改节点名片、导出公开身份串、创建后量子集群（返回一次性 24 词 Root 助记词）、口令签发一次性入群券或离线工牌、入群/退群恢复单机态、动态改权与硬吊销普通节点、准备新 Admin 副章、Root 助记词审批/吊销 Admin 与应急覆盖节点、手动触发同步，以及面向单跳远端节点 WebUI/API 视角切换的流式反代（凡返回助记词、票据、工牌与副章请求的响应均强制附带 `Cache-Control: no-store`，口令或权限校验失败统一返 `403` 防误踢 WebUI 登录态） |
| **本机更新设置**（2） | `GET/PUT /settings/release` | 读写本节点发布通道（`stable` / `prerelease`）与更新源（不上网同步） |
| **系统、运行时与自更新**（6） | `GET /runtime`<br>`GET /system/info`，`GET /system/updates`，`GET /system/changelog`，`POST /system/update`，`POST /system/restart` | `GET /runtime` 只读暴露进程 RSS/FD、Tokio 调度、SQLite WAL/写批处理、全部并发池水位、活跃 MCP 与脱敏代理环境；`/system/*` 管理版本与自更新重启——两者均并入统一业务路由，与外部 API 及 `codemode` 沙箱严格同源 |
| **无限画布与 Agent Profile**（14） | `GET /sessions/{sid}/graph`，`GET .../turns/{gid}`<br>`POST .../graph/nodes`，`PATCH/DELETE .../graph/nodes/{nid}`<br>`PUT/DELETE .../graph/edges`，`PATCH .../graph/layout`<br>`GET/POST /profiles`，`GET/PATCH/DELETE /profiles/{pid}` | 纯 Rust 聚合会话上下文图（回合卡、静态块、检查点与触发器）、防环连断边、解耦排版坐标写入（零 `session.reset`），以及 Copy-on-Create Agent Profile 模板管理（详讲见 [第 10 篇](10-canvas-and-extensions.md)） |
| **渐进式扩展、草稿与全栈路由**（27） | `GET/POST /extensions`，`GET/PATCH/DELETE /extensions/{id}`<br>`POST /extensions/{id}/{approve,revoke,pin,reset-builtin,events}`<br>`GET .../services`，`POST .../services/{name}/{start,stop}`<br>`GET/POST /extensions/drafts`，`GET/DELETE .../drafts/{id}`，`PUT/DELETE .../files/{*path}`，`POST .../drafts/{id}/{validate,submit}`<br>`ANY /ext/{id}/api/*`，`GET /ext/{id}/ui/*` | 管理内置/本机/集群扩展包、BLAKE3 与后量子双轨审批（防沙箱自审批 `403`）、`pin_node` 受管子进程、创造模式草稿纯语法校验提审，以及扩展全栈 HTTP/SSE 与离线 Preact 静态资源（详讲见 [第 10 篇](10-canvas-and-extensions.md)） |

### 三条不同的路由出口（[src/main.rs](../src/main.rs)、[src/api.rs](../src/api.rs)）

| 入口 | 业务 API (`/sessions` 等) | 单跳节点反代 (`/nodes/{id}/api/*`) | WebUI (`/`、`/ui/*`、`/nodes/{id}/`) | `/openapi.json` | `/docs` 页面 | `/_runtime` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **TCP 监听** | **必须带 Bearer Token**（拒绝多头、恒定时间比对 `ConstantTimeEq`） | **必须带本机 Bearer Token** + 双边 `mygo_api` ACL（拦截 `/cluster/root/*`、`/nodes/*`、`/_runtime` 与自代理） | 放行（`/` 弹登录门禁，`/nodes/{id}/` 仅吐极简静态引导页、鉴权前零 QUIC 流量） | **仅回环地址免 Token 可见**；非回环直接 404 | 同左，仅回环可见 | 不挂载（均 404） |
| **Unix Socket**（限 Unix） | **免 Token 放行**（靠文件权限 `0600` 鉴权） | **免 Token 放行**（仍校验双边 `mygo_api` ACL 与路径黑名单） | 放行 | 不挂载 | 不挂载 | **挂载免 Token**（返 `{ pid, listen, token }`，`no-store`） |
| **进程内 `mygo.request`** | **免 Token 直调**（不经网络栈，含 `/system/*`，与外部 API 同源） | **不挂载（物理防 `A -> B -> C` 多跳套娃）** | 仅挂载 `/ui/app.js` 与 `/ui/app.css` 供单跳反代拉取配套前端 | **挂载免 Token** | 不挂载 | 不挂载 |

`/docs` 页面（[src/docs.rs](../src/docs.rs)）是一个极简 HTML 加载页，以 SRI 校验（`credentials: 'omit'`）从 jsDelivr（8 秒超时自动回退 npmmirror 20 秒）加载 Scalar UI 渲染 `/openapi.json`，禁用遥测。

---

## 零膨胀内嵌的 Preact WebUI

前端代码全在 `web/` 下：**运行时唯一依赖只有 `preact@11`，开发期只有严格配置下的 `typescript`**（无笨重状态库）。

### 1. 构建、压缩与强 ETag 嵌入（`web/build.mjs` & `src/webui.rs`）

执行 `bun run build` 先跑 `tsc --noEmit` 全量类型检查，随后输出五份静态资源编译期通过 `include_bytes!` 焊进二进制（`src/webui/` 为构建产物不纳入 Git，总计约 **136 KiB / 139 KB**）：
- `bun` 打包 + 确定性 `gzip -9` → **`src/webui/app.js.gz`（约 111.8 KiB，含内置无限画布 `Canvas.tsx`、扩展沙箱宿主 `ExtHost.tsx` 与扩展审批页 `ExtensionsTab.tsx`）**；
- 状态机压缩 CSS + gzip → **`src/webui/app.css.gz`（约 15.1 KiB）**；
- 零构建离线扩展前端运行库 → **`src/webui/ext-sdk-preact.mjs.gz` + `ext-sdk-sdk.mjs.gz`（合约 8.5 KiB）**；
- 内联无闪屏主题探测脚本 → **`src/webui/index.html`（约 1.0 KiB）**。

此外顶栏并排提供「对话｜画布｜轨迹｜上下文」四视图切换，并支持 URL 参数 **`?safe=1`** 安全模式一键屏蔽所有扩展前端挂载点用于故障逃生。

服务端在编译期用 `const fn fnv1a_64` 计算资源摘要并通过 `OnceLock` 缓存强 ETag（命中 `If-None-Match` 直接回 `304`），`.js` / `.css` 直接附带 `Content-Encoding: gzip` 输出；此外 [src/webui.rs](../src/webui.rs) 额外内嵌一份约 1.5 KiB 的静态远程视角引导页 `PROXY_BOOTSTRAP_HTML` 挂在 `/nodes/{node_id}` 与 `/nodes/{node_id}/`。

### 2. 单跳远程节点视角代理（`/nodes/{node_id}/`，[ADR-0019](../docs/adr/0019-single-hop-remote-webui-and-api-proxy.md)）

想在本地浏览器直接管理无头远端服务器 B 的节点名、更新通道、本机系统监控、B 视角集群与自更新，而无需配置 SSH 端口转发时，只要 A 与 B 双边放行 `mygo_api`（`Admin` / `Member` 默认已开），即可一键切到 `/nodes/{B}/`：
1. **静态引导 + 目标节点自供前端（零版本漂移）**：打开 `/nodes/{B}/` 时宿主 A 先返回零 QUIC 流量的本地静态引导页；引导页读取宿主 `localStorage.mygo_token` 携 `Authorization: Bearer` 并发请求 `/nodes/{B}/api/ui/app.css` 与 `/nodes/{B}/api/ui/app.js`（A 经 `mygo/cap/1` 原样透传 B 自带版本的 `gzip` 字节与 `ETag`/`304`，拿到后以 `<style>` + `Blob` ESM 模块启动），哪怕 A、B 版本错峰也能保证前后端 100% 匹配，且在 B 视角点「更新并重启」恢复刷新后自动载入 B 的新版前端。
2. **路径自识别与双通道隔离**：[web/src/api.ts](../web/src/api.ts) 通过 `location.pathname` 自动识别本机视图（`/`）或被反代视图（`/nodes/{B}/`），常规 API、SSE、附件与更新重启探活自动加前缀 `/nodes/{B}/api`，而顶部远程视角条与侧栏切换器始终走 `scope: "host"` 直连宿主 A 的 `/cluster`（哪怕 B 退群、离线或失权也能一键切回 `/`）；会话/模型等 `localStorage` 键按 `node_id` 作用域隔离，支持多标签页并排分别看 A 与 B 零串台。
3. **安全护栏**：`/nodes/{id}/api/*` 绝不挂载进 `internal_router`（结构杜绝 `A -> B -> C` 多跳）、去程剥离 `Authorization`/`Cookie`、回程将异常 `401` 重映射为 `502` 防误清宿主登录态、并硬拦截 `/cluster/root/*`（24 词 Root 操作请切回本机执行）。

### 3. 鉴权门禁、手写 SSE 与引用计数媒体缓存（`web/src/api.ts`、`web/src/appStore.ts`）

- **一次性 URL Token 与免密自动绕过**：打开网页先将 `#token=...` 暂存到内存并立刻用 `history.replaceState` 抹掉 URL 中的 `token` 参数（保留其他 hash 参数），再探一下 `GET /cluster`——返回 `200` 后才将有效的 URL Token 写入 `localStorage.mygo_token`（若浏览器禁用存储则回退保留在内存；通过 Unix Socket 打开空 Token 直接返回 `200` 则跳过登录框），返回 `401` 则丢弃本次无效 URL Token（不覆盖已有本地 Token；若原本用的是已失效的本地 Token 则清空 `localStorage.mygo_token`）并弹 `TokenGate`。
- **手写 SSE & 引用计数媒体缓存**：浏览器原生 `EventSource` 不允许加 `Authorization` 请求头，所以前端用 `fetch` 逐行解码 `ReadableStream`（支持 `500ms -> 8s` 指数退避重连）；附件媒体经 `acquireMediaUrl` / `release` 进入 48 项引用计数 LRU 缓存（并发去重，已挂载中的 `<img>`/`<audio>`/`<video>` 及 `Lightbox` 即使被 LRU 淘汰也绝不提前 `URL.revokeObjectURL`，直到最后一个引用卸载才释放，并在 `onError` 时自动失效重拉一次）。

### 4. 前端状态收口与四大防错机关（`web/src/appStore.ts`、`web/src/state.ts`）

应用级状态、SSE 订阅、侧边数据刷新与批量用量查询全部收口在零依赖外部 store [web/src/appStore.ts](../web/src/appStore.ts)（消除 `main.tsx` 的影子 `useRef` 并让传给子组件的回调引用保持稳定），配合 [web/src/state.ts](../web/src/state.ts) 守住四道防线：

| 机关 | 它只管哪件事、省掉会出什么乱子 |
| :--- | :--- |
| **1. 全局快照与增量缓冲**<br>（`activeBuffer` + `latestSeq`） | 拉 `GET /sessions` 半路时收到 SSE 或刚做完的本地改动，先记进缓冲并在全量回来后重放叠加；省掉它，列表刷新瞬间会把刚建好的会话或新标题抹回旧值。 |
| **2. 单会话版本与墓碑集**<br>（`baseVersion` + `deletedIds`） | `PATCH /sessions/{sid}` 返回前若版本已被 SSE 推高或会话已入 `deletedIds`，严禁回包覆盖或复活已删会话；冲突时退避 `1s..8s` 重拉单会话权威状态（`404` 转删除）。 |
| **3. 首屏游标、视图校验与批量用量**<br>（`knownView` + `gapOpen` + `GET /calls?ids=...`） | 进会话先拉 `?tail=true&limit=50` 记下 `syncedThroughId` 与 **`knownView`**；翻老历史和补缺口均附带 `?view=${knownView}` 与 `AbortController`。连上期间开 `gapOpen` 锁游标先渲染新 `item.saved`，补齐缺口再推进。只要遇到 `ready`/`resync` 视图失配、`409`、`session.reset` 或本机切分支，`onReset()` 立即取消在途分页、递增 `resetGen`、清游标重拉最新一页并整表替换；屏幕内所有 `assistant_message` 的 `llm_call_id` 合并为单次 `GET /calls?session_id=...&ids=...` 批量拉取，彻底消除 N+1 瀑布请求。 |
| **4. 精确 ID 草稿防幽灵重现**<br>（有界 `closedCalls` / `closedItems`） | 某项一旦 `item.saved` 或收到 `stream.clear` / `attempt.retry`，立刻清理匹配的草稿并按精确 `CallId` 记入有界集合（不做跨节点时间戳/ULID 大小比较，避免跨节点时钟偏差误吞新调用的实时 delta）。 |

### 5. 四块界面功能与热路径优化速览

- **热路径渲染优化**：`useI18n()` 按 `locale` 复用静态函数引用（流式吐字不再触发全树 `useMemo` 失效）；`Markdown`、`HighlightedCode` 与 `Timeline` 历史条目列表按引用缓存，流式阶段只 diff 尾部草稿；`ToolCard`、`EventCard`、`ReasoningBlock` 与 `InspectorRow` 折叠态延迟挂载内容与语法高亮（字节大小按对象 `WeakMap` 缓存）。
- **侧边栏（`Sidebar.tsx`）**：多节点集群时顶部提供**节点视角下拉切换器**（支持当前页切换与 `↗` 新标签页打开，离线或未开 `mygo_api` 的节点灰置提示原因；单机模式零出现）；远程视角时整页最上方常驻醒目提示条（含目标节点名、宿主名、掉线/失权告警与一键「切回本机」）；会话按 `updated_at` 倒序排列并带实时状态圆点；运行中、暂停中或带有 `runner_node_id` 占用的会话禁止删除（删除需 3 秒二次确认）；窄屏自动收起，底部常驻 `Models` / `MCP` / `Cluster` / `Usage` 导航。
- **时间线（`Timeline.tsx`、`CallTelemetry.tsx`、`markdown.tsx`）**：每条已入上下文的用户消息与助手回复旁均可一键「从此处 Fork 为新会话」，并按 L1/L2/L3 渐进式披露观测信息——L1 仅克制展示时间戳、多节点 `@node` 与 `TTFT · TPS`，点击助手元信息片即展开 L2 9 阶段耗时条/流量速率/缓存省钱/重试/上游头，再深一层可看 L3 原始遥测 JSON；撤回消息自动折叠并给原消息画删除线；连续的推理、工具调用与后台任务事件会自动归并为可折叠过程组（执行中自动展开、正文输出时收起）；成对工具卡片语法高亮 `codemode` 脚本并展示返回媒体；自研零依赖 JSX Markdown 解析器（**无 `dangerouslySetInnerHTML`**，单趟线性扫描配对括号与 `new URL` 校验放行 `http/https/mailto`，屏蔽外链图片防跟踪像素）。
- **输入栏与顶栏（`Composer.tsx`、`main.tsx`）**：
  - 按会话保存文本草稿与粘贴/拖拽附件；发送锁定快照并生成 `Idempotency-Key`（4xx 重置、5xx/网络报错保留防重投，且仅在发送期间没继续打字才清空框）；
  - 多节点时右下角出现**执行节点选择器**（自动过滤仅展示未吊销且具备 `exec.run` 权限的成员节点，屏蔽无运行权的 `Worker`/`Observer`；在远程视角下清晰区分「当前视角」与「浏览器宿主」）；
  - 运行中支持 **`Pause`**（软暂停） / **`Stop`**（硬暂停）、上方折叠任务栏默认每 2 秒仅拉取轻量任务摘要（`?include_output=false`），展开 `Inspect` 查看详情时按需请求 `?include_output=true` 展示实时终端尾部、QuickJS 堆内存/I/O 槽位与宿主机调用统计并支持 `Kill`；
  - 顶栏集成 `Chat` / `Trace` / `Context` 三视图（`Trace`/`Context` 同时显示记录时间与来源节点）、多分支 **`Branches` 管理浮层**（展开时按需拉取 `/diagnostics` 展示各分支相对当前分支的 `+ahead/-behind` 与分叉深度，直接支持切换、免切换 Fork 与删除非激活冲突分支）、右上角一键整会话 Fork 按钮、`@runner` 徽标、标题编辑与模型/推理档位/Anthropic 缓存 TTL（`5m`/`1h`）切换；底部遥测条保留用量跳转，点击右侧上下文占比环按需弹出**上下文诊断浮层**（类型占比条、跨协议/跨模型跳过推理、缓存失效与 `cache_diff` 归因警告及 Top-10 重条目）。
- **设置弹窗（`Settings.tsx` + `web/src/settings/*`）**：轻量弹窗壳稳定监听 `Escape`，按页签拆分为 5 个独立模块——`ModelsTab`（供应商/模型管理、远端与 `models.dev` 导入、轻量结构校验的 `PricingEditor`，权威校验交由 `src/pricing.rs`）、`McpTab`（内聚 MCP 表单逻辑、全集群 `shared` 开关、全部 4 种 OAuth 状态译文与 `Promise.allSettled` 容错、弹窗登录与跨机手动粘贴 `Submit Callback`）、`ClusterTab`（面向日常直觉重设计的极简集群页：大白话文案与悬停 `?` 提示、单机建群与一次性 24 词 Root 助记词 4×6 网格备份、按三方向分组的自定义 ACL 勾选框「允许其他设备调用该设备 / 该设备可同步的数据 / 该设备对集群的权限」、切入自定义时继承当前角色基线、勾选对外「控制接口」或「运行对话」缺依赖时的精准告警、每个可代理在线设备卡片上的「打开 WebUI ↗」直达按钮、节点 ACL 在线升降权与硬吊销、退群恢复单机态，以及折叠收纳的 `Admins & Recovery Key` 多管理员准备与 Root 审批/应急面板——在远程视角下自动屏蔽 Root 助记词表单并引导切回本机）、`UsageTab`（时间区间快选、缓存省钱与速率/流量汇总、逐条调用 L2/L3 9 阶段遥测展开）与 `GeneralTab`（本机更新通道/源设置、语言与明暗主题、`/docs`、登出，以及底部可展开的 `Runtime & Diagnostics` 进程/SQLite/并发池/活跃 MCP/脱敏代理面板）。

---

**上一篇**：[06 · 外部工具扩展：MCP 协议、双传输与 OAuth 2.1](06-mcp-and-oauth.md) · **返回目录**：[总览](README.md) · **下一篇**：[08 · 私有集群：后量子主权治理、无冲突同步与 1-hop 协作](08-cluster-sync-and-execution.md)
