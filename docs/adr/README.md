# Architecture Decision Records (ADR)

本目录记录 MyGo Harness 中**反直觉、跨模块、有硬取舍**的核心架构决策，回答“**为什么选 A 没选 B，什么条件下才该推翻**”。

- 想知道系统**现在怎么运转**，读 [how-it-work/README.md](../../how-it-work/README.md)；
- 想知道日常开发**必须守哪些红线**，读 [AGENTS.md](../../AGENTS.md)；
- 准备改动核心设计、依赖、存储语义或协议前，**先扫一眼下表**，避免重复踩坑或把既有取舍“好心改坏”。

## 决策索引

| 编号 | 决策 | 状态 | 一句话取舍 |
| :--- | :--- | :--- | :--- |
| [0001](0001-single-thread-tokio-exclusive-sqlite.md) | 单线程 Tokio + 独占 SQLite + 顺手拼车 | Accepted | 不搞数据库连接池，换来库与内存状态单线原子一致、零锁撕裂与极低常驻内存 |
| [0002](0002-sqlite-wal-synchronous-normal.md) | SQLite 采用 `WAL + synchronous=NORMAL` | Accepted | 放弃每步 `F_FULLFSYNC`（4.03 ms → 0.017 ms），换取写入热路径 3× 以上提速；进程崩不丢、整机断电不坏库 |
| [0003](0003-per-job-isolated-quickjs-runtime.md) | 每次独立 QuickJS 沙盒，拒绝池化复用 | Accepted | 每次脚本花亚毫秒级重建运行时，换取 100% 物理隔离、杜绝原型链与全局状态串味 |
| [0004](0004-static-embedded-openapi-json.md) | 静态内嵌 `openapi.json`（放弃运行时生成与盲目 gzip） | Accepted | 删掉 `utoipa` 省下远超 124 KiB 的生成代码与堆内存；不盲目返 gzip 以兼容进程内直调与 `curl` |
| [0005](0005-change-driven-sync-bounded-hot-set.md) | 变更驱动同步 + 64 有界内部热集（移除 `/watch`） | Accepted | 读接口绝不写热集、空闲巡检 0 RPC，以内部有界热集与按需拉齐替代会无限膨胀的公开订阅表 |
| [0006](0006-cluster-quic-alpn-v1-wire-version-and-postcard.md) | 集群 QUIC `/1` ALPN + `wire_version` 防呆 + 数据面 `postcard` | Accepted | 数据面切 `postcard` 省字段名与编解码开销，握手与动态 JSON 控制面留 JSON 避免二次编解码 |
| [0007](0007-content-addressed-attachment-blobs.md) | 附件按 BLAKE3 哈希物理去重（`attachment_blobs` + `blob_open`） | Accepted | 拆分元数据与 rowid 物理块表，配合流式 `blob_open` 与删除触发器，峰值传输内存降 42% |
| [0008](0008-unified-rustls-no-portmapper-nightly-build-std.md) | 统一 `rustls-ring`、关 `portmapper` 与 Nightly `build-std` 发版 | Accepted | 消除双 TLS 与 UPnP 冗余，CI 守稳定版而发版重编裁剪标准库，单二进制压至约 6.3 MiB |
| [0009](0009-minimal-complete-primitives-two-outer-tools.md) | 最小完备原语：外层只留 `codemode` + `codemode_wait` | Accepted | 拒绝把 `bash`/`git`/`fs` 拆成一堆外层工具，靠沙箱内正交原语组合防工具表膨胀 |
| [0010](0010-one-hop-presence-and-offline-dag-branching.md) | 1-hop 直连占有 + 离线孤岛自由分叉 | Accepted | 不引入 Raft/Paxos 等重型共识，换取单机零开销、断网随时可跑与重连后 DAG 无损保留双分支 |
| [0011](0011-hot-crate-opt-level-no-pgo-or-order-file.md) | 热点 crate 局部 `opt-level = 3`，拒绝 PGO 与 Order-File | Accepted | 只给 6 个纯 CPU 热点开 `-O3`，拒绝高维护成本的 PGO 与符号重排，兼顾体积与 6 平台可复现构建 |

## 编写与维护约定

1. **只记大事**：只记录跨模块、反直觉、有真实代价取舍的决策；常规实现细节与 bug 修复不写 ADR。
2. **一屏写完**：使用 [0000-template.md](0000-template.md)，控制在约 40–65 行，说清背景、决策、放弃的方案与推翻条件。
3. **历史只增不改**：旧决策被推翻时不删原文件，只把原文件状态改为 `Superseded by ADR-XXXX` 并新增编号文档。
4. **遵循文档审批**：新建或修改 ADR 同样遵守 [AGENTS.md](../../AGENTS.md) 规则 1 与规则 4，须先获用户明确同意。
