# ADR-0004: 半格律 CRDT、无外键/无触发器 Schema 与带前缀 UUIDv7 TypeID

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`fc513d8`（TypeID）→ `675c9d9`（初版哈希链账本）→ `a0ca5d0`（推翻改半格律 CRDT，净删近 5,000 行）→ `5090d17`（显式 `DbTx` 与无触发器 Schema）→ `dac6326` / `b5a6e52`（禁跨节点 ID 序比较与 `unattached_items`）
- **相关位置**：`schema.sql`、`src/id.rs`、`src/store.rs`、`src/cluster/ledger.rs`、`how-it-work/08-cluster-sync-and-execution.md`

## 背景与问题

早期 Stage 1 集群（`675c9d9`）采用前后紧扣的**哈希链线性账本**做同步，很快暴露出严重痛点：两台离线设备只要各自多写一笔，哈希链立刻分叉卡死，冲突检测、重算与修复代码迅速膨胀到上万行。同时，SQLite 里的跨表 `FOREIGN KEY` 和隐式校验触发器在 CRDT 乱序分批到达（例如 `context_nodes` 与 `items`、或 `attachments` 元数据先后到达）时会频繁误拒合法同步包。

## 决策

1. **半格律（Semilattice）CRDT 替代哈希链**：全群同步严格满足交换律、结合律与幂等律——目录字段按固定宽度 HLC（`{wall_ms:016x}:{logical:08x}:{node_id}`，持久化水印 `hlc_high_water`）逐字段 LWW 取新（强语义字段如 `base_url` + `api_key` 捆进同一枚 `endpoint_ts` 原子取新），正文与账单按 `(origin_node_id, origin_seq)` 因果向量只增补齐，删除与剪枝写成不可逆单调墓碑（`deleted: 0→1`、`pruned_context_nodes`、`cluster_peer_states`）。
2. **Schema 刻意不设跨表外键与校验触发器**：`schema.sql` 仅保留列级 `CHECK` 约束与唯一一条附件物理回收触发器 `attachments_delete_blob`；同步落盘允许乱序暂存（如 `unattached_items` 兜住尚未拼进上下文的孤立条目），所有跨表不变量统一收口到 Rust 显式事务 `DbTx` 与 `ON CONFLICT(...) DO NOTHING` 定点去重，严禁使用吞异常的笼统 `INSERT OR IGNORE`。
3. **带前缀 UUIDv7 TypeID 主键（`Id<K>`）**：全部业务主键采用 30 字节定长栈上 `Copy` 类型（`ses_`、`itm_`、`ctx_`、`cal_`、`att_` 等），编译期借 `PhantomData` 防混传，无中心协调即可全局唯一且本地按时间局部性友好；**但严禁跨节点拿 ID 做 `<=` 大小比较过滤事件或因果序**（时钟偏差会吞掉实时流，详见 `dac6326`）。

## 放弃的方案与原因

- **继续演进 Stage 1 哈希链线性账本（`675c9d9`）**：强依赖严格全序，离线双写必冲突，维护哈希验证与分叉修复极其沉重——在 `a0ca5d0` 迁移至半格律 CRDT 后直接净删 **4,936 行**（`+4,882 / -9,818`）且收敛逻辑彻底清晰。
- **在 `schema.sql` 中开启跨表 `FOREIGN KEY` 与 `BEFORE INSERT` 校验触发器**：CRDT 分批/乱序到达时，子行可能先于父行、或引用已归档/晚到目录行，触发器与外键会阻断正常合流，且把业务规则隐式藏进 SQL 字符串难以追踪；`5090d17` 全面迁入 Rust `DbTx` 后逻辑单一明确。
- **自增整数主键（`INTEGER PRIMARY KEY AUTOINCREMENT`）**：多节点离线生成必然撞号，强迫引入 ID 重映射表；纯无前缀 UUID 排障不直观且易在 Rust 参数间错传。

## 后果与推翻条件

- **收益**：任意拓扑、任意乱序与重复投递下全群数学保证收敛；主键零堆分配、类型安全、自带时间局部性。
- **代价 / 边界**：数据库本身不再替你拦跨表引用错误，所有写路径必须严守 `DbTx` 封装，不得在未过 `DbTx` 的原始 SQL 里直接乱插残缺行；也绝不得以跨节点 TypeID 字典序代替因果向量或精确 ID 集合。
- **何时重新评估**：仅当系统彻底取消多节点去中心化同步、改为单一中心数据库独占写入时，才可重新考虑数据库级外键约束。
