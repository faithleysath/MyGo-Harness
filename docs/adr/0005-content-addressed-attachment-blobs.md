# ADR-0005: 附件按 BLAKE3 哈希物理去重（`attachment_blobs` + `blob_open`）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`dcf43a7`（有界流式附件）→ `b5a6e52`（`attachment_blobs` 物理去重与触发器回收）
- **相关位置**：`schema.sql`、`src/media.rs`、`src/media/wire.rs`、`src/cluster/sync.rs`

## 背景与问题

早期附件把元数据与最大 50 MiB 的 `BLOB` 字节直接合在同一张 `attachments` 表里。每次重复上传同一图片、Fork 会话、或 `codemode` 大回执/跨节点别名引用同一内容时，都会把整份字节复制多份进 SQLite，并触发额外的别名回填拷贝；读取大附件时也容易整列加载推高进程峰值 RSS。

## 决策

1. **元数据与物理块解耦**：拆为 `attachments(id, mime_type, byte_len, content_hash, created_at, local_present)` 与按 32 字节 BLAKE3 哈希去重的 `attachment_blobs(content_hash PRIMARY KEY, byte_len, data)`。集群同步会话时只传轻量元数据，本机无同哈希块时标记 `local_present = 0`，直到下载或喂模型前才按 **2 MiB 并发分块**按需拉取。
2. **刻意保留 `rowid` 支撑流式 `blob_open`**：`attachment_blobs` **严禁添加 `WITHOUT ROWID`**，以便下载、模型请求 192 KiB 帧增量 Base64 编码和跨节点 2 MiB 分块发送都能通过 SQLite Incremental I/O（`sqlite3_blob_open`）按偏移分段直读，无需把几十 MiB 整块拷贝进堆内存。
3. **单一引用判据与触发器回收**：本机 `item_attachments` 跟踪引用，`GET /attachments?unreferenced=...` 与 `DELETE /attachments/{id}` 共用同一个 `attachment_reference_reason` 判定函数；由 `attachments_delete_blob` `AFTER DELETE` 触发器保证仅当最后一个同哈希别名被删（含 24 小时宽限期后的孤儿 GC）时才回收物理字节。

## 放弃的方案与原因

- **继续把 `data BLOB` 留在 `attachments` 表内按别名复制**：重复上传、Fork 与大回执引用时写盘慢、库体积成倍膨胀，实测 16 MiB 上传下载后常驻内存冲到 **37.58 MiB**。
- **把附件拆出 SQLite 存到外部文件目录**：破坏单文件数据库备份与事务原子性，引入“数据库删了但磁盘文件残留”的悬挂垃圾风险。
- **给 `attachment_blobs` 加 `WITHOUT ROWID`**：SQLite 规范明确禁止对 `WITHOUT ROWID` 表使用 `sqlite3_blob_open`，一旦加上会立刻丧失流式按偏移直读能力。

## 后果与推翻条件

- **收益**：重复上传、会话 Fork 与跨节点多别名零重复存储/零重复拉取；`codemode_large_preview_receipt` 再快 **3.28×**，16 MiB 传输后峰值 RSS 从 **37.58 MiB 降至 20.56 MiB（降幅 45%）**。
- **代价 / 边界**：所有读写附件字节的路径必须经 `content_hash` 关联 `attachment_blobs`，且 `attachment_blobs` 严禁改为 `WITHOUT ROWID`。
- **何时重新评估**：若未来单个附件上限突破数百 MiB/GiB（超出 SQLite 单库页面管理舒适区），再评估外部 CAS 对象存储。
