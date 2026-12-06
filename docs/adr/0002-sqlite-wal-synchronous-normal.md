# ADR-0002: SQLite 采用 `WAL + synchronous=NORMAL`（放弃 `fullfsync`）

- **状态**：Accepted
- **日期**：2026-12-05（2026-12-06 补强 WAL 回滚哨兵与迁移前热备）
- **演进节点**：`3066e8f`（WAL `synchronous=NORMAL`）→ `migrations/0004_wal_mark.sql`（`wal_mark` 哨兵与 `VACUUM INTO` 迁移前热备）
- **相关位置**：`src/store.rs`、`src/store/sentinel.rs`、`schema.sql`、`migrations/0004_wal_mark.sql`、`how-it-work/02-storage-and-concurrency.md`

## 背景与问题

早期连接开启了 `PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;`。经过多轮 SQL、索引与内存热路径优化后，实测发现在本机 Apple Silicon SSD 上，单次 `FULL + fullfsync` 提交中位数高达 **4.032 ms**，而整步 Agent 循环的总耗时才 **4.3 ms**——超过 90% 的时间都在干等硬件 `F_FULLFSYNC` 落盘屏障，应用本身只占 0.2–0.6 ms。

## 决策

保留 `PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL;`，将同步级别调整为 **`PRAGMA synchronous=NORMAL`** 并移除 `PRAGMA fullfsync=ON`；在此基础上补齐两道低开销数据安全护栏（零新增依赖、不碰写入热路径）：

1. **WAL 静默回滚哨兵（`Schema v4`）**：在 `local_node` 增加单调递增列 `wal_mark`，并在库文件旁维护 `0600` 原子覆写的伴生文件 `mygo.sqlite3.mark`（记录 `{ db_epoch, mark, updated_at }`）。每轮落标严格遵循**“先 SQLite `COMMIT`，再写 `.mark`”**，仅在启动、每 60 秒且 `conn.total_changes()` 有变化时（空闲 0 写入）以及优雅退出前推进。下次开库若同 `db_epoch` 下库内 `wal_mark` 落后于 `.mark`，立刻把原始 `-wal` 备份至 `backups/rolledback-mark-*.sqlite3-wal` 并拒启，防止在静默回滚的旧库上继续写脏，直至运维恢复备份或显式传 `--allow-db-rollback` 确认接受。
2. **Schema 迁移前单文件热备**：每当检测到已初始化库需要向前迁移（`version < SCHEMA_VERSION`），先在事务外用 SQLite 原生 `VACUUM INTO` 生成一致性单文件备份至 `backups/pre-migrate-v{from}-to-v{to}-{ts}.sqlite3`（`0700`/`0600`，仅留最新 3 份），再执行幂等向前迁移脚本。

## 放弃的方案与原因

- **继续保持 `synchronous=FULL + fullfsync=ON`**：每笔提交强制等待 NVMe 硬件刷穿缓存（4.032 ms/次），把高频写入、短脚本沙盒与长会话工具循环的吞吐钉死在硬件屏障上，应用层再怎么优化也突破不了 4 ms 地板。
- **直接改为 `synchronous=OFF`**：一旦操作系统崩溃或整机掉电，可能直接写坏数据库页导致整库损坏不可恢复，越过数据完整性底线。

## 后果与推翻条件

- **收益**：本机实测单次 SQLite 提交从 **4.032 ms 降至 0.017 ms**（快 237×）；50 项端到端压测中，短脚本单次调用（2.54 → 0.66 ms，**3.83×**）、剪枝会话完整回合（3.87 → 1.10 ms，**3.51×**）、新消息入队（0.73 → 0.21 ms，**3.48×**）与长会话单步（4.2–4.9 → 1.3–1.4 ms，**3.1–3.4×**）全面提速。
- **代价 / 边界**：WAL + `NORMAL` 下**不会损坏数据库**，且 `mygo` 进程自身崩溃（含 `kill -9`）**不会丢已提交数据**（数据仍在 OS 页缓存里）；唯一主动放宽的保障是——**整机瞬间断电或内核 Panic 时**，最后几毫秒尚未由后台 checkpoint 刷进物理闪存的事务可能回滚丢失。引入 `wal_mark` + `.mark` 哨兵后，至少在跨越上一个 60 秒心跳或优雅停机点后发生的断电回滚 / 误恢复旧快照会被启动期即时拦下并保全 `-wal` 现场，不再静默接着写。
- **何时重新评估**：若未来用于金融级强账务或明确要求“整机断电最后几毫秒零回滚”的无人值守生产环境，应改回 `FULL` 或将其暴露为显式运维开关。
