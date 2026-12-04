# ADR-0007: 附件按 BLAKE3 哈希物理去重（`attachment_blobs` + `blob_open`）

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`schema.sql`、`src/media.rs`、`src/media/wire.rs`、`src/cluster/sync.rs`

## 背景与问题

早期附件把元数据与最大 50 MiB 的 `BLOB` 字节直接合在同一张 `attachments` 表里。每次重复上传同一图片、或 `codemode` 大回执/跨节点别名引用同一内容时，都会把整份字节复制多份进 SQLite，并触发额外的别名回填拷贝；读取大附件时也容易整列加载推高进程峰值 RSS。

## 决策

1. **元数据与物理块解耦**：拆为 `attachments(id, mime_type, byte_len, content_hash, created_at, local_present)` 与按 `content_hash`（32 字节 BLAKE3）去重的 `attachment_blobs(content_hash PRIMARY KEY, byte_len, data)`。
2. **保留 `rowid` 支撑流式 `blob_open`**：`attachment_blobs` **刻意不加 `WITHOUT ROWID`**，以便下载、模型请求拼装和跨节点 2 MiB 分块发送都能通过 SQLite Incremental I/O（`blob_open`）按偏移分段直读，无需把几十 MiB 整块拷贝进堆内存。
3. **触发器统一回收 + 单一引用判据**：用 `attachments_delete_blob` `AFTER DELETE` 触发器保证最后一个别名被删（含孤儿 GC）时才回收物理字节；`GET /attachments?unreferenced=...` 与 `DELETE /attachments/{id}` 共用同一个引用判定函数。

## 放弃的方案与原因

- **继续把 `data BLOB` 留在 `attachments` 表内按别名复制**：大回执重复引用时写盘慢、库体积成倍膨胀，且实测 16 MiB 上传下载后常驻内存冲到约 38 MiB。
- **把附件拆出 SQLite 存到外部文件目录**：破坏单文件数据库原子性与集群同步/备份的简洁性，引入“数据库删了但文件残留”的悬挂垃圾风险。
- **给 `attachment_blobs` 加 `WITHOUT ROWID`**：SQLite 规范禁止对 `WITHOUT ROWID` 表使用 `sqlite3_blob_open`，会失去流式按偏移直读能力。

## 后果与推翻条件

- **收益**：重复上传与跨节点多别名零重复存储/零重复拉取；`codemode_large_preview_receipt` 再快 **3.28×**，16 MiB 传输后峰值 RSS 从 **37.58 MiB 降至 20.56 MiB（降幅 45%）**。
- **代价 / 边界**：所有读写附件字节的路径必须经 `content_hash` 关联 `attachment_blobs`，且 `attachment_blobs` 严禁改为 `WITHOUT ROWID`。
- **何时重新评估**：若未来单个附件上限突破数百 MiB/GiB（超出 SQLite 单库页面管理舒适区），再评估外部 CAS 文件存储。
