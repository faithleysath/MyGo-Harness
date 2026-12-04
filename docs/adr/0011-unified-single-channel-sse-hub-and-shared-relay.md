# ADR-0011: 统一单通道预组帧 SSE 广播中心（放弃双通道合并）与共享远端中继

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`92f931c`（初版双通道 SSE）→ `c03ce9b` / `968b0d1` / `5c64071`（连续三轮双通道乱序与掉队修复）→ `28e500e`（合并为单通道 `Hub` + 取消安全恢复）→ `962dc6c`（预组帧共享 `Bytes`）→ `e9a72ef`（按会话共享远端 `mygo/exec/1` 中继）
- **相关位置**：`src/events.rs`、`src/cluster/exec.rs`、`src/api.rs`、`how-it-work/07-realtime-api-and-webui.md`

## 背景与问题

实时打字机流需要把两类来源截然不同的消息按严格顺序送给所有围观客户端：① SQLite `COMMIT` 后的持久成品（`item.saved`、`session.status`、`session.reset`）；② 绝不入库的内存半成品草稿（`item.delta`、`stream.snapshot`）。初版设计曾把两者拆成两条独立广播通道（`Store::channels` + `Hub` 临时流）再在订阅端靠全局 `NEXT_SEQ` 归并，结果在 `c03ce9b`、`968b0d1`、`5c64071` 连续三轮暴露快照边界错乱、乱序漏帧与 `tokio::select!` 取消丢失 `resync` 等顽固 Bug。

## 决策

1. **单会话唯一有序通道 + 预组帧共享 `Bytes`**：彻底删除双通道归并（`28e500e`），每个活跃会话在 `events::Hub` 内仅维护**一条**容量 256 的有序广播通道和单调 `next_seq`；成品（事务落盘后推）与经 `DeltaBatcher`（30 ms / 256 B）合批的草稿同锁按序入队。零订阅者直接短路零序列化；有订阅者时一次性预编完整 SSE 帧为共享 `Bytes` 扇出（`962dc6c`），几十路连接零拷贝直吐网络。
2. **同步视图版本号与严格取消安全的掉队补救**：将 `instance_id`、`view_rev`（对应 `X-History-View`）与 `ActiveDraft` 收进 `Hub` 同步内存锁，`lag_recovery(sid)` 在 `rx.recv()` 返回后**不跨越任何 `.await` 也不回查 SQLite**，同步推进 `min_seq`、入队 `resync` + 最新 `stream.snapshot`/`stream.clear` 并排干陈旧缓冲帧，彻底保证 `tokio::select!` 取消安全。
3. **跨节点按会话共享单条远端中继**：非执行节点有多个浏览器标签页同时订阅远端 Runner 会话时，`Hub` 按 `session_id` 复用**同一条** `mygo/exec/1` `SubscribeSessionEvents` QUIC 上游流（全局上限 64 路），帧头直带 `item_id` 免二次 JSON 解析，出口配 256 条 `SeenSavedItems` 窗口去重（防中继与同步落库双推），最后一个标签页关闭自动释放。

## 放弃的方案与原因

- **继续维护持久化流 + 临时草稿流双通道归并（`NEXT_SEQ` + `buffered_delta`）**：订阅快照、分支切换重置与 `RecvError::Lagged` 恢复在两条异步通道间必然产生竞态与边界补丁，代码脆弱且难以证明取消安全——合并为单通道后在 `28e500e` 一举净删复杂状态机。
- **把每个流式文本 delta 写进 SQLite，或为每个本地浏览器标签页各建一条远端 QUIC 中继**：前者污染只增账本并打爆写盘；后者在 N 个标签页围观时会把跨节点流量与远端连接放大 N 倍。
- **在前端用跨节点 ID/时间戳 `<=` 过滤草稿**：集群节点间存在物理时钟偏差，会误吞新调用实时 delta；改为按精确 `CallId`/`ItemId` 有界集合（`closedCalls`）精准清理（`dac6326`）。

## 后果与推翻条件

- **收益**：彻底消除双通道乱序与取消丢失 `resync` 隐患；64 并发订阅扇出零重复 JSON 序列化；N 个本地窗口看远端会话只占 1 条 QUIC 流。
- **代价 / 边界**：慢消费者积压超 256 帧时服务端不为其无限缓存，直接触发 `resync` 由客户端按 `X-History-View` / 游标补缺口；`SessionEventStream::next` 内严禁在 `rx.recv()` 之后引入异步等待。
- **何时重新评估**：若未来需要面向不可靠移动网络支持断开数分钟后的服务端精确帧级续传（而非 `resync` + HTTP 历史分页补课），再单独评估有界回放环形日志。
