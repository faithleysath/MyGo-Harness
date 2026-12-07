# Architecture Decision Records (ADR)

本目录记录 MyGo Harness 演进历史上**反直觉、跨模块、有硬取舍（乃至亲手推翻重来过）**的核心架构决策，回答“**为什么选 A 没选 B，什么条件下才该推翻**”。

- 想知道系统**现在怎么运转**，读 [how-it-work/README.md](../../how-it-work/README.md)；
- 想知道日常开发**必须守哪些红线**，读 [AGENTS.md](../../AGENTS.md)；
- 准备改动核心设计、依赖、存储语义或协议前，**先扫一眼下表**，避免重复踩坑或把既有取舍“好心改坏”。

## 决策索引（共 22 篇，按 5 层架构分组）

### A · 核心运行模型与存储底座

| 编号 | 决策 | 状态 | 一句话取舍 |
| :--- | :--- | :--- | :--- |
| [0001](0001-single-thread-tokio-exclusive-sqlite.md) | 单线程 Tokio + 独占 SQLite 记账员 + 顺手拼车 | Accepted | 放弃多线程连接池，换来库与内存态单线原子一致、零锁撕裂与 ~10.5 MiB 常驻内存 |
| [0002](0002-sqlite-wal-synchronous-normal.md) | SQLite 采用 `WAL + synchronous=NORMAL`（放弃 `fullfsync`） | Accepted | 放弃每步硬件 `F_FULLFSYNC`（4.032 ms → 0.017 ms），换写入热路径 3–4× 提速；配 `wal_mark` 哨兵防静默回滚与迁移前 `VACUUM INTO` 热备 |
| [0003](0003-append-only-items-context-dag-and-dual-status.md) | 只增流水账 + Git 式上下文 DAG + 推导式断点与双轨状态 | Accepted | 永不改删旧 `items`、不存可变游标/布尔列、运行态不上网，统一软硬暂停、`steer`、崩溃恢复与多端分叉 |
| [0004](0004-semilattice-crdt-triggerless-schema-and-typeids.md) | 半格律 CRDT、无外键/无触发器 Schema 与带前缀 UUIDv7 TypeID | Accepted | 推翻线性哈希链并放弃跨表外键与校验触发器，换乱序到达无损收敛与无中心协调类型安全主键 |
| [0005](0005-content-addressed-attachment-blobs.md) | 附件按 BLAKE3 哈希物理去重（`attachment_blobs` + `blob_open`） | Accepted | 留库内并刻意不加 `WITHOUT ROWID` 保流式 `blob_open`，兼得单文件原子性、零重复拷贝与峰值 RSS 降 45% |
| [0020](0020-multi-parent-context-graph-and-agent-profiles.md) | 原生多父上下文图（Context Graph）、`session_mut` 同步向量与 Agent Profile 模板 | Accepted | `context_edges` 唯一拓扑真源（已删 `parent_id` 列/线字段）、主父前缀展开保缓存、`node_layout` 解耦防 `session.reset`、`wire v6` 增量同步与 Copy-on-Create 模板 |
| [0021](0021-builtin-infinite-canvas-projection-and-view.md) | 内置无限画布视图（纯 Rust 图投影 + 零三方库 Preact 画布） | Accepted | 纯 Rust 后端聚合回合卡与触发器、零三方画布库 Preact 原生渲染（仅增 ~5 KB gz），与对话/轨迹/上下文四视图同源切换 |

### B · 多协议大模型、提示词缓存与安全边界

| 编号 | 决策 | 状态 | 一句话取舍 |
| :--- | :--- | :--- | :--- |
| [0006](0006-stateless-replay-prompt-cache-and-integer-utc-billing.md) | 无状态多协议全量重放、提示词缓存优先与纯整数 UTC 计费 | Accepted | 强制 `store: false` 拒绑厂商线程态、禁全局默认模型与历史改写，换三协议自由切换、高缓存命中与零浮点计费 |
| [0007](0007-dual-surface-local-trust-boundary.md) | 双面本地信任边界（无 Token Socket + 纯内存 Bearer + 进程内自省） | Accepted | TCP 强守纯内存临时 Token 防本机越权，本机 CLI 走 OS 隔离 IPC 免配置，沙箱直调路由不碰 HTTP 凭据 |

### C · Codemode 沙箱与执行隔离

| 编号 | 决策 | 状态 | 一句话取舍 |
| :--- | :--- | :--- | :--- |
| [0008](0008-minimal-complete-primitives-two-outer-tools.md) | 最小完备原语：外层仅保留 `codemode` 与 `codemode_wait` | Accepted | 从 6 把坍缩为 2 把外层工具，把 `task.*`/`session.emit`/宿主机能力全收进沙箱，防工具表膨胀与缓存击穿 |
| [0009](0009-per-job-isolated-quickjs-runtime.md) | 每次调用独立创建 QuickJS 沙盒（拒绝上下文池化复用） | Accepted | 以亚毫秒级重建开销（端到端 0.66 ms）换 100% 物理隔离，杜绝原型链与全局状态跨会话串味 |
| [0010](0010-codemode-handoff-wakeup-chord-and-process-lifeline.md) | 90 秒前后台分流、零轮询唤醒弦与受管进程笼（含崩溃生命线） | Accepted | 慢活打欠条、等信零轮询零 Token 浪费、前台超限显式报错；进程组 + `O_CLOEXEC` 管道生命线连 `SIGKILL` 都不漏孤儿 |
| [0022](0022-progressive-quickjs-extensions-dual-storage-and-pq-trust.md) | QuickJS 渐进式扩展体系、双轨存储、后量子治理信任与防自审批创造模式 | Accepted | L1–L4 全栈能力与零外层工具膨胀、按需销毁零常驻内存 + 字节码预编译缓存、私有 FTS5 SQLite 与 CRDT `ext.kv` 分轨、PQ 治理签章与防自审批红线 |

### D · 实时流与私有集群

| 编号 | 决策 | 状态 | 一句话取舍 |
| :--- | :--- | :--- | :--- |
| [0011](0011-unified-single-channel-sse-hub-and-shared-relay.md) | 统一单通道预组帧 SSE 广播中心（放弃双通道合并）与共享远端中继 | Accepted | 删掉易错的双通道归并，以单一有序共享 `Bytes` 通道 + 无 `.await` 掉队恢复保取消安全，N 个窗口共享 1 条远端流 |
| [0012](0012-one-hop-presence-and-offline-dag-branching.md) | 1-hop 直连占有 + 离线孤岛自由分叉（放弃 Paxos 与多跳 Gossip） | Accepted | 两次亲手删掉 3,600+ 行 Paxos 与 6 跳 Gossip 代码，以 1-hop 白板敲门 + DAG 双分支换 100% 离线可用 |
| [0013](0013-change-driven-sync-bounded-hot-set.md) | 变更驱动同步 + 64 有界内部热集（移除公开 `/watch`） | Accepted | 砍掉会无限膨胀的公开 `/watch`，守住纯读零写副作用与空闲巡检 0 RPC |
| [0014](0014-on-demand-quic-four-alpn-planes-and-split-wire-encoding.md) | 按需绑定 QUIC、四平面 ALPN 与分平面线编码（`postcard` vs JSON） | Accepted | 单机零 UDP 绑定；数据面与 PQ 握手切 `postcard` + 原始体直传 + 2 MiB 分块，动态控制面留 JSON，前导 `wire_version = 8` 守门，含零依赖端口映射、集群私有双端口见证与 `MYGONAT4` 主动打洞 |
| [0018](0018-pq-root-admin-governance-and-acl-cluster.md) | 后量子双层主权密钥、签名治理日志与细粒度非平权集群 ACL | Accepted | 废除平权 `cluster_secret`；`SLH-DSA` 24 词 Root 主印 + 多独立口令锁盒 `ML-DSA-65` Admin 副章 + 只增签名治理日志 + 四平面原语 ACL 隔离零数据泄露 Worker |
| [0019](0019-single-hop-remote-webui-and-api-proxy.md) | 单跳远程节点 WebUI 与 API 视角反代（目标节点自供前端 + 仅外层路由防多跳） | Accepted | 外层挂载 `/nodes/{id}/` 引导壳与 `/nodes/{id}/api/*` 反代且绝不入 `internal_router` 防多跳；复用 `mygo/cap/1` 透传目标节点自配套前端防版本漂移，拦截 `/cluster/root/*` |

### E · 零膨胀依赖、内存卫生与瘦身发版

| 编号 | 决策 | 状态 | 一句话取舍 |
| :--- | :--- | :--- | :--- |
| [0015](0015-lean-dependencies-hand-rolled-protocols-and-static-contracts.md) | 克制依赖哲学：手写轻量协议、链接平台 SQLite、静态契约与零膨胀内存/前端 | Accepted | 连砍 `utoipa`/`rmcp`/`oauth2`/`clap`/`bigdecimal`/`chrono`/`tracing-subscriber`/`async-stream`/`axum json+query` 等重依赖，零依赖编译期 LZ4 压缩内嵌资产、类型擦除与去冷路径 serde 视图、自研 `heap.rs` 与单依赖 Preact WebUI |
| [0016](0016-slim-release-toolchain-and-compiler-optimization-boundaries.md) | 瘦身发版与编译边界：单后量子 TLS、零依赖手写端口映射、局部 `-O3` 与 Nightly `build-std` | Accepted | 统一 `rustls + aws-lc-rs`（`X25519MLKEM768`）、继续关闭 427 KiB 的 `iroh` `portmapper` 改用零依赖手写 `portmap.rs`、仅 8 纯 CPU/密码热点 crate 开 `-O3`、发版用 Nightly `build-std` + 压缩包分发，拒绝 UPX/PGO/Order-File |
| [0017](0017-macos-app-bundle-local-signing-and-permissions.md) | macOS 最小 `MyGo Harness.app` 壳、本机自签持久化与守护进程代理 TCC | Accepted | 云端发版与本机装壳/重签解耦，`MyGo Harness.app` + 本机自签保权限跨升级不失效，`dlopen` 在 daemon 内代理 TCC 并自动恢复「退出并重新打开」 |

## 编写与维护约定

1. **只记大事**：只记录跨模块、反直觉、有真实代价取舍的决策；常规实现细节与 bug 修复不写 ADR。
2. **一屏写完**：使用 [0000-template.md](0000-template.md)，控制在约 25–45 行，说清背景、决策、放弃的方案与推翻条件。
3. **历史只增不改**：旧决策被推翻时不删原文件，只把原文件状态改为 `Superseded by ADR-XXXX` 并新增编号文档。
4. **遵循文档审批**：新建或修改 ADR 同样遵守 [AGENTS.md](../../AGENTS.md) 规则 1 与规则 4，须先获用户明确同意。
