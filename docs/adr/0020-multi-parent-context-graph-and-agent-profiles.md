# ADR-0020: 原生多父上下文图（Context Graph）、`session_mut` 同步向量与 Agent Profile 模板

- **状态**：Accepted
- **日期**：2026-12-06
- **演进节点**：`e69d898`（M0 接缝收口）、`2b3e58b`（M1 原生多父上下文图、Agent Profile、终态 Schema `v5` 与 `wire v6`）、`d192096` / `f992136`（彻底移除历史 `context_nodes.parent_id` 列/索引/线字段，`context_edges` 为唯一拓扑真源，统一 `LoadedGraph::load`）
- **相关位置**：`schema.sql`、`src/graph.rs`、`src/profiles.rs`、`src/api.rs`、`src/agent.rs`、`src/cluster/wire.rs`、`src/cluster/sync.rs`

## 背景与问题

[ADR-0003](0003-append-only-items-context-dag-and-dual-status.md) 建立的单父上下文 DAG 已支持分叉与离线合流，但单父链 `parent_id` 无法原生表达“从同一父节点同时探索 A/B 两条推理支线、再将双支结论合并继续推演”、“把提示词模块/多模态参考块挂在分支任意位置复用”，也无法让压缩检查点（`checkpoint`）、无缓存抖动的临时尾注（`ephemeral_tail`）与画布排版坐标共存而不互相污染。此外，若把画布排版或静态卡片内容混入 `active_context`，会导致频繁误触发 `session.reset` 与提示词缓存击穿。

## 决策

1. **多父 DAG（`context_edges`）与确定性主父前缀展开**：
   - `context_nodes` 演进为多态节点表，支持 `item`、`system_block`、`content_block`、`checkpoint`、`custom` 五类节点；父子拓扑关系由独立的只增边表 `context_edges(session_id, child_id, parent_id, ord, ...)` 唯一表达（`ord = 0` 为主父，`ord > 0` 为次父），已彻底移除历史遗留的 `context_nodes.parent_id` 列、索引及 `ContextNodeWire.parent_id` 线字段，写边前强制执行图防环检测，并由 `LoadedGraph::load` 统一投影、画布视图与分叉克隆的图读取。
   - 重建 `active_context` 时严格按**主父链优先、公共祖先去重（首次访问生效）**规则线性展开，并从最近活跃 `checkpoint` 折叠旧祖先（同时保留所有关联 `system_block` 与检查点之后的完整活跃尾巴），再将未持久化的临时上下文尾注追加在 `ephemeral_tail` 轨道，保证主父链字节前缀缓存零变化。
2. **数据面与视图面解耦 + `session_mut` 独立同步向量（`wire v6`）**：
   - 画布坐标、折叠态与高亮颜色存入独立 LWW 表 `node_layout`，更新 `PATCH /sessions/{sid}/graph/layout` 绝不递增 `view_rev`、不触发 `session.reset`，也不打扰 LLM 请求。
   - 集群同步新增 `session_mut` 独立因果向量（随 `CLUSTER_WIRE_VERSION = 6` 与终态 `schema.sql` `user_version = 5` 一并落地），用于 `context_edges`、`node_layout`、`node_content` 等可变更图元的高效增量同步，仍严格满足半格律 CRDT 交换/结合/幂等律。
3. **Agent Profile 拷贝即独立（Copy-on-Create）**：
   - 新增 `profiles` 目录表（参与 `CatalogSync` 全群同步），封装默认模型、推理档位、缓存 TTL、静态 `system_block`/`content_block` 模板与启用扩展列表；基于 Profile 创建会话时一次性实例化快照到会话自身，后续修改会话或 Profile 互不牵连。

## 放弃的方案与原因

- **按时间戳全局归并多分支节点**：会将 A/B 两条支线的历史交错穿插，不仅语义错乱，还会在合流时彻底破坏主父链的前缀字节序列，导致 Anthropic/OpenAI 提示词缓存全面失效。
- **用“运行时强引用 Profile”替代创建期拷贝**：改动模板会静默改变既有历史会话的提示词与扩展集合，破坏 [ADR-0006](0006-stateless-replay-prompt-cache-and-integer-utc-billing.md) 的可重放确定性。
- **把画布位置塞进 `context_nodes.payload_json` 或 `sessions` 表**：拖拽节点会高频改写会话正文并触发全量重绘与缓存重建，违背冷热隔离原则。

## 后果与推翻条件

- **收益**：单会话原生承载树状分叉、多支合流、动态块挂载、确定性压缩切点与零缓存损耗尾注；双节点集群自动无冲突收敛图拓扑与画布坐标；`schema.sql` 收口为清晰终态（移除了历史过渡迁移文件）。
- **代价 / 边界**：`CLUSTER_WIRE_VERSION` 升至 `6`，旧版 `v5` 节点握手时会收到清晰的升级提示，需同步升级集群节点；合流节点要求前端与调用方显式指定主父顺序（`parent_ids[0]`）以锁定前缀缓存。
- **何时重新评估**：若未来单会话图节点规模突破十万级并成为投影重建瓶颈，再考虑在 `context_nodes` 上增加定期物化的可达性索引或分页子图惰性投影。
