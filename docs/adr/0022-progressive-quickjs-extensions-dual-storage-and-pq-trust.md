# ADR-0022: QuickJS 渐进式扩展体系、双轨存储、后量子治理信任与防自审批创造模式

- **状态**：Accepted
- **日期**：2026-12-06
- **演进节点**：`f571262`（M2 扩展底座与首批内置 JS 狗粮扩展）、`aa989c2`（M3 全栈扩展、离线 Preact SDK、创造模式与安全模式）、`ce15cc1`（共享 `codemode::vm` 字节码预编译缓存与 `PresenceState` 内存节点元信息）
- **相关位置**：`src/extensions.rs`、`src/extensions/`、`extensions/`、`src/cluster/gov.rs`、`src/codemode/`、`web/src/ExtHost.tsx`、`web/src/ext-sdk/`、`web/src/settings/ExtensionsTab.tsx`

## 背景与问题

MyGo 内核坚持 [ADR-0008](0008-minimal-complete-primitives-two-outer-tools.md)（外层仅暴露 `codemode` + `codemode_wait` 两把工具）与 [ADR-0015](0015-lean-dependencies-hand-rolled-protocols-and-static-contracts.md)（单二进制极致轻量）。但实际使用中，上下文压缩与修剪（`compaction`）、跨节点感知（`node-awareness`）、会话优雅迁移（`graceful-migration`）、外部消息桥接与自定义小工具页面等需求高度多变，若全部硬编码进 Rust 内核会导致核心迅速膨胀、用户无法定制魔改；若放任扩展像传统插件那样往模型塞新工具或常驻后台进程，则会击穿提示词缓存、暴涨内存占用，并在多节点集群里引入严重的跨机远程代码执行（RCE）风险。

## 决策

1. **四层渐进式扩展能力（L1–L4）与零外层工具膨胀**：
   - **L1（节点扩展模块）**：扩展统一通过 `cluster.node(target).ext.<id>`（`n.ext.list()` / `n.ext.describe(id)` / `n.ext.<id>.<method>(...)`）挂载到 `codemode` 节点句柄下（无裸全局 `ext`），与 `n.fs`/`n.http`/`n.proc`/`n.mcp`/`n.mygo` 完全同构，外层模型工具表始终锁死 2 把；跨节点调用经后量子 QUIC `cap` 通道转发，并受新增集群 ACL 原语 `ext`（及目标节点本地授信与 `--cap-deny ext` / `--worker-mode` 上限）严格约束。
   - **L2（生命周期钩子）**：覆盖 `before_step`、`transform_context`、`on_context_overflow`、`before_settle`、`after_turn`、`on_event`、`on_cron`，全部运行在**按需拉起、用完即毁的独立 QuickJS 实例**中（零常驻 JS Runtime RSS）；同时复用 `codemode::vm` 将 `EXT_BOOTSTRAP_JS` 与扩展 `.js` 模块按 `(ext_id, content_hash)` 预编译为只读字节码缓存（有界 32 项、重置即清）并由 `PresenceState` 内存直供本机节点元信息，省去每次钩子触发的源码重解析与 SQLite 查询，并配全局熔断降级（连续故障自动 Fail-Open 熔断，绝不拖垮主对话循环）与每会话内存暂存 `ext.scratch`。
   - **L3（双轨持久化存储）**：重检索、本地日志或大体量结构化数据走扩展私有 SQLite（`ext.db`，自带 FTS5 与 `interrupt_handle` 超时中断，不同步集群）；轻量配置与需跨节点共享的状态走半格律 CRDT 键值表 `ext_kv`（`ext.kv`，自动随集群收敛）。
   - **L4（受管外部子进程 + `pin_node`）**：长驻桥接进程复用受管进程笼与崩溃生命线，通过 NDJSON 推送结构化 `external_event` 唤醒会话；靠 `pin_node` 锚定单台执行节点防多机重复拉起。
2. **双轨信任与后量子集群治理（Fail-Closed）**：
   - 任何扩展文件包均以规范化 BLAKE3 计算 `content_hash`，运行前强制核验哈希，篡改 1 字节立即拒绝执行（`hash_changed`）。
   - 信任裁决实行“本机单点同意（`local_ext_trust`）+ 集群后量子签章（`gov_events` 新增 `ExtApprove`/`ExtRevoke`，须 Admin 解锁 `ML-DSA-65` 副章签名）”双轨制；同步到其他节点的未授信扩展一律停在 `pending_approval` 绝不自动执行；受限 Worker 节点的 `--cap-deny` / `--worker-mode` 硬上限高于一切扩展权限声明。
3. **全栈扩展（`/ext/{id}/api|ui`）、零构建离线 Preact SDK 与防提权创造模式**：
   - 扩展可暴露自定义 HTTP/SSE 接口（`/ext/{id}/api/*`，剥离 `Authorization`/`Cookie`）与静态前端（`/ext/{id}/ui/*`），直接加载内嵌的零构建离线 `preact` 11 + `htm` + `mygo/sdk`（仅 ~8.5 KB gz，并经相对路径 `/ext/{id}/ui/__mygo_sdk/*` 无缝兼容 [ADR-0019](0019-single-hop-remote-webui-and-api-proxy.md) 单跳远程反代）。
   - 扩展前端一律运行在无 `allow-same-origin` 的沙箱 `<iframe sandbox="allow-scripts allow-forms allow-downloads">` 内，仅经 `postMessage` RPC 桥按显式权限与主界面通信，并保留 `?safe=1` 安全模式逃生入口一键屏蔽全部扩展前端。
   - **防自审批红线**：`codemode` 沙箱与扩展脚本注入不可伪造的请求标记 `X-Mygo-From-Sandbox`（外层 TCP 鉴权强制剥离外部同名头），允许 Agent 经 `builtin:creator-mode` 与 `/extensions/drafts/*` 创建/修改/纯语法校验/提交草稿，但严禁自审批、撤销或重置内置扩展（硬拦 `403 Forbidden`），所有生效授权必须由外层人类显式点击或 CLI 签章。
4. **官方功能以内置 JS 狗粮先行验证**：
   - 将 `compaction`、`node-awareness`、`graceful-migration`、`creator-mode` 以真实 JS 扩展包源码（`extensions/`）内嵌进二进制，既作为官方标配开箱即用，又作为 API 完整性的真实狗粮，且支持用户一键 Fork 魔改与一键 `reset-builtin` 还原。

## 放弃的方案与原因

- **为每个扩展维持常驻 QuickJS Worker 或独立 Node/Deno 进程**：常驻数十个 JS 引擎会直接摧毁 ~10 MiB 级低内存预算，引入外部运行时更是直接破坏单二进制哲学。
- **把 `compaction` 等易变策略写死在 Rust 内核**：不同用户对压缩阈值、剪枝规则、迁移工作流偏好差异极大，写死 Rust 会让内核不断加开关却仍难满足定制需求。
- **允许扩展共享主数据库 `mygo.sqlite3` 或把大表塞进 CRDT 同步**：前者让坏扩展有能力破坏核心账本或拖慢独占记账员，后者会用日志/缓存数据撑爆集群同步带宽。
- **使用 WASM 作为主要扩展格式**：对 Agent 在创造模式下即时编写、可读可审、零编译工具链热迭代极不友好；而 QuickJS 本身已是内核既有依赖，零新增二进制体积成本。

## 后果与推翻条件

- **收益**：零新增 Cargo/npm 依赖即落地完整 L1–L4 全栈扩展生态与 4 个官方狗粮扩展；外层工具仍锁死 2 把、空闲扩展 0 常驻内存；跨机同步与 Agent 自主造工具均守住严格的最小权限与人类终审红线。
- **代价 / 边界**：按需新建 QuickJS 上下文在每次钩子触发时带来亚毫秒级冷启动，不适合高频微秒级流式逐 token 过滤；同步到集群的扩展包须由 Admin 签章或单点确认后才能生效，无法“零确认全群静默推送”。
- **何时重新评估**：若未来出现必须以极低延迟逐块处理大二进制媒体流的扩展场景，再评估引入可选的只读原生过滤阶段或轻量 WASM 算子接口。
