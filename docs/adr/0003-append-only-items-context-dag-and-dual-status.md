# ADR-0003: 只增流水账 + Git 式上下文 DAG + 推导式断点与双轨状态

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`6911907` → `b6e425e`（投信点火分离）→ `a0ca5d0`（上下文 DAG 与推导集合）→ `242043e`（分支剪枝与直接 Fork）
- **相关位置**：`schema.sql`、`src/agent.rs`、`src/store.rs`、`src/cluster/ledger.rs`、`how-it-work/01-agent-loop.md`

## 背景与问题

Agent 会话同时面对中途插话、并行工具乱序返回、软硬暂停、进程崩溃、以及多台离线设备分头续聊同一会话。如果直接用一张可变聊天记录表配“排队游标列”和“是否欠模型布尔列”，只要遇到并发撤回、断网重连或消息乱序同步，立刻出现漏收消息、重复重放、历史被覆盖与状态撕裂。

## 决策

整套会话引擎建立在四条正交不变量之上：

1. **两本账与只增上下文 DAG**：`items` 流水账**只增不删不改**（撤回也记为新 `withdrawal` 条目而非删原行）；真正喂给模型的排齐历史写成带父指针的 Git 式只增有向无环图 `context_nodes`，沿当前叶节点 `active_head` 物化投影到 `active_context`（换分支仅允许切到 `session_leaves` 叶节点，按最近公共祖先 LCA 复用前缀；分支仅作冲突保险丝，想并行推进直接 `POST /fork`）。
2. **用防覆盖集合推导断点，不用可变书签**：
   - 门外待收输入由本地物化集合 `pending_inputs` 精确追踪（撤回/作废即摘除，乱序到达的老消息绝不被单调游标跳过）；
   - 是否欠模型看一眼不存布尔列，而是由只增结账集 `turn_settled` 现场推导（只要 `active_head` 非空且不在 `turn_settled` 里即 `needs_model = true`，精准识别“刚吐完回答却没拿到 `response.completed` 就断网”的半截回合）。
3. **双轨会话状态拆分**：共享持久态 `sessions.status` 只存 `'idle'` / `'paused'` 两档稳态并带 HLC 全群同步；高频率的 `'running'` / `'pausing'` / 本机临时 `'paused'` 只写绝不上网的本机叠加列 `sessions.local_status`，防止运行态抖动刷爆同步、也让崩溃残局止步本机。
4. **投信与点火分离 + `steer` + 软/硬暂停**：`POST /messages` 只投信进门外信箱，`PUT /run` 才点火开跑；运行中插话走 `steer`（不打断在途 `step`，下一步开头自动收齐）；软暂停等本步收尾，硬暂停当场掐断并按 `item` 边界保存、未果工具补“结果未知”。

## 放弃的方案与原因

- **原地删除/修改 `items` 表行**：破坏审计回溯、无法在半格律 CRDT 中单调合并（详见 [ADR-0004](0004-semilattice-crdt-triggerless-schema-and-typeids.md)），并会导致上游 Prompt Cache 前缀失效。
- **用单调游标（`last_consumed_id`）和 `needs_model` 布尔列追踪进度**：节点 A 10:01 离线发信、节点 B 10:02 发信先同步到达后，单调游标会被推到 10:02 从而永久跳过迟到的 A 消息；可变布尔列在多端合流时同样存在互相覆写丢状态的风险。
- **把 `running` 态直接写进共享 `sessions.status`**：每步起停都会触发 `CatalogSync` 广播，且某节点突然断电会把全集群永久钉死在僵尸 `running` 态；实时占有转由内存 1-hop 白板 `PresenceState` 承担（详见 [ADR-0012](0012-one-hop-presence-and-offline-dag-branching.md)）。
- **`POST /messages` 自动顺手点火**：无法支持先连发多条/附带多模态文件再统一开跑，也无法让调用方在集群下显式指定执行节点 `{ "node": "..." }`。

## 后果与推翻条件

- **收益**：软硬暂停、中途插话、断网重连、崩溃恢复与多端冲突分叉全部收敛到同一套单调模型，绝无静默丢消息或覆盖历史。
- **代价 / 边界**：需要本地维护 `active_context`、`pending_inputs`、`session_leaves` 三张派生表，且客户端发完消息后必须显式调 `PUT /run`。
- **何时重新评估**：仅当产品彻底放弃多端离线同步与分支可恢复语义、退化为纯单机一次性聊天框时，才可能考虑退回线性可变表。
