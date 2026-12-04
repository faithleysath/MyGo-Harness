# ADR-0013: 变更驱动同步 + 64 有界内部热集（移除公开 `/watch`）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`70b7471`（曾公开 `/sessions/{sid}/watch` 与 `?watched=`）→ `0be9c99`（彻底移除 `/watch`，改为 64 上限内部热集 + `sync_rev` 变更驱动）
- **相关位置**：`schema.sql`、`src/cluster/ledger.rs`、`src/cluster/sync.rs`、`how-it-work/08-cluster-sync-and-execution.md`

## 背景与问题

早期集群用一张无上限的 `watched_sessions` 表，并在 `70b7471` 对外暴露了 `GET/PUT/DELETE /sessions/{sid}/watch` 与 `GET /sessions?watched=` 接口；任何一次 `GET` 读会话都会把会话永久塞进该表。长期使用后，所有看过的历史会话都留在表里，每 30 秒后台巡检就会向每个在线同伴逐个发起无意义的 `SessionSync` RPC，把同步压力放大成 O(会话总数 × 节点数)。

## 决策

1. **彻底移除对外 `/watch` 概念与接口**，下沉为内部有界热工作集 `sync_hot_sessions(session_id, last_active_at, dirty)`，**硬上限 64 个**（`MAX_HOT_SYNC_SESSIONS`），按最近活跃时间自动降冷（正在运行、有待处理输入、有后台任务或开着 SSE 的会话豁免；降冷只停后台跟进，绝不删本地历史）。
2. **变更驱动反熵**：所有正文写入统一推进 `sessions.sync_rev`；每 30 秒后台反熵只跑 1 次 `CatalogSync`，仅对被标脏的热会话和发生变动的在看 SSE 会话按 `SESSION_SYNC_WINDOW = 6` 并发发起 `SessionSync`。
3. **纯读零写副作用**：所有 `GET` 读接口遇到冷会话且有在线同伴时，仅在内存走一次性 `sync_session_on_demand` 拉齐，**绝不写入 `sync_hot_sessions`**；浏览器打开 SSE 期间由 `Hub` 内存活跃表跟进 `NotifyDirty`，关页即释放。

## 放弃的方案与原因

- **保留公开 `/watch` 接口但加 TTL 自动过期**：对外仍多出一套用户心智负担与 API 契约，且“看过一次就后台订阅几天”依然会产生大量无变更轮询。
- **全量同步所有历史会话正文**：几百个长会话会让边缘设备磁盘与带宽失控。

## 后果与推翻条件

- **收益**：实测 100 个会话、64 个热集下，空闲 30 秒后台巡检发出的 `SessionSync` 降为 **0 次 RPC**；API 与 WebUI 概念大幅收束。
- **代价 / 边界**：访问久未碰过的冷会话时，若在线同伴有更新，首次 `GET` 会多一次按需拉取往返（单次约几毫秒）。
- **何时重新评估**：若未来出现“用户明确希望将某批归档会话离线前预拉取常驻本机”的强产品需求，应作为独立的离线预取/缓存策略设计，而不应恢复“读一次就永久后台轮询”的旧模型。
