# ADR-0001: 单线程 Tokio + 独占 SQLite 记账员 + 顺手拼车

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`b6e425e`（Go→Rust 重写）→ `ad4b995` / `245d81d`（顺手拼车与 `savepoint`）→ `5090d17`（显式 `DbTx`）
- **相关位置**：`src/main.rs`、`src/store.rs`、`how-it-work/02-storage-and-concurrency.md`

## 背景与问题

MyGo Harness 定位为单二进制常驻本地 Agent 守护进程：既要同时扛住多路 HTTP/SSE、上游大模型流式响应与 P2P 集群同步，又要保证数据库状态与内存运行状态（活跃 Worker、后台任务、MCP 连接池、唤醒序号、`ValidationCache`）严格原子一致，同时把空闲常驻内存压在十几 MiB 以内。

## 决策

进程固定采用**单线程 Tokio 事件循环**（`Builder::new_current_thread()`）加**一条专用 `sqlite` 操作系统线程**，握住全进程唯一一条 `PRAGMA locking_mode=EXCLUSIVE` SQLite 连接，外部经容量 64 的 `mpsc` 通道串行读写：

1. **绝不跨网络 I/O 持锁**：模型请求、SSE 流式解析、子进程与 QUIC I/O 全部在锁外执行，记账线程只做亚毫秒级 SQL 读写与不可变内存快照切片（`JsonRows`）。
2. **顺手拼车（Group Commit）与显式 `DbTx`**：通道口排队的最多 32 笔兼容写单自动拢进同一个外层 SQLite 事务，每笔套独立 `savepoint` 防互相连坐；业务写操作一律通过显式 `DbTx` 暂存副作用，外层事务真正 `COMMIT` 落稳后才按 FIFO 发布 SSE 通知与集群脏标记。
3. **重 CPU 隔离出主循环**：QuickJS 沙盒跑在独立工人线程池（默认 `min(核数, 4)`），大块集群帧编解码与 `models.dev` 目录拉取卸到阻塞池或短生命周期线程。

## 放弃的方案与原因

- **继续保留早期 Go 原型（`728e92c`–`7111a1d`）**：GC 运行时和 goroutine 栈带来更高的常驻内存底噪，也不利于做极致单二进制体积控制与零开销 C FFI（QuickJS、`mmap` 分配器、平台 SQLite）。
- **多线程 Tokio + SQLite 读写连接池（`r2d2` / `deadpool` / `sqlx`）**：多连接下“数据库提交”与“内存状态更新”之间天然存在竞态窗口，需要额外全局互斥锁和 `SQLITE_BUSY` 退避重试，同时破坏单线保序与顺手拼车。
- **把 SQLite 放进 `tokio::spawn_blocking` 动态池**：失去“独占单线程同线原子维护内存态”的不变量，且无法顺手合并相邻写事务。

## 后果与推翻条件

- **收益**：彻底消灭并发读写锁撕裂与同数据目录双开冲突；本机常驻内存低至约 **10.5 MiB**，并发读靠 `JsonRows` 快照分页不堵写；跨节点 CLI 自更新等外部进程访问库前须先经本机 `/_runtime` 查询（避免硬撞 `EXCLUSIVE` 锁）。
- **代价 / 边界**：任意同步耗时操作都不能放进 Tokio 主线程或 `sqlite` 线程（大 JSON 编解码与重查询必须有界或卸到阻塞池）。
- **何时重新评估**：若 MyGo 从个人/小团队常驻节点转型为单实例承载数千并发重查询用户的多租户中心服务器，且只读查询 CPU 成为不可消除的瓶颈，再评估只读连接分流。
