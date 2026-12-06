# 02 · 底层底座：单记账员、合批落盘、流式读写与防重

[第 1 篇](01-agent-loop.md)讲清了会话怎么靠“两本账、两个防覆盖集合、一趟 `step`”转起来。可真把服务丢进真实并发里——有人发消息、有人翻几千条老历史、同时好几个网页开着 SSE 直播——马上就会撞上一个底层矛盾：

**为了绝不算乱账，整个进程只设了一个“记账员”握笔；可既然只有一个人握笔，为什么几十个会话并发操作却不堵车？**

这一篇就把它的单线程线程模型、合批写盘、切片翻页、应用层防重以及规范墓碑删库全拆明白。

---

## 一条腿等网络，一条腿独占账本

主进程启动后，干活的核心其实只有两条线：

- **网络与调度线**：Tokio 单线程异步运行时（`Builder::new_current_thread()`），接 HTTP、推 SSE、连大模型、做异步 I/O。
- **独占记账线**：一条名叫 `sqlite` 的专用操作系统线程，手里攥着**全进程唯一一条 SQLite 连接**打开当前工作目录的 `mygo.sqlite3`（Unix 下文件权限 `0600`，预处理语句缓存容量设为 **64**，且热点分页查询统一用 `LIMIT (?+0)` 规避 SQLite 重绑定裸参数触发重复重编译）。外部所有读写都要排进一条容量 **64** 的 `mpsc` 通道（`Db`），由这一个人串行接单。开库时校验 `PRAGMA user_version = 4`（[schema.sql](../schema.sql) 直接内建全部覆盖/局部索引、`attachment_blobs` 内容去重表、`unattached_items` 派生表、后量子治理表 `gov_*`/`local_admin_vault`、持久化 `local_node.hlc_high_water`/`wal_mark` 水位与 `sync_hot_sessions` 有界同步热集；遇旧版 `v3` 库会先热备再自动跑幂等迁移 [migrations/0004_wal_mark.sql](../migrations/0004_wal_mark.sql)）。

连接参数故意开了 `PRAGMA journal_mode=WAL`，却又锁死 `PRAGMA locking_mode=EXCLUSIVE`——压根**不搞多读单写连接池**。好处非常实在：
1. **消灭并发读写锁撕裂**：查改库和内存状态表（`active`、`tasks`、`mcp`、`wake_sequences`）同在一条线程上按序完成，绝不会出现“库里写完了但内存还没记上”的窗口；
2. **天然防同目录双开**：独占锁一加，同一个工作目录下只允许跑一个 MyGo Harness 实例。

> 通道容量 `64` 只限制同时排在记账员窗口前等落笔的指令数，不限制能建多少会话或挂多少条 SSE 长连接。

一个人握笔却不堵车的秘密，就一条铁律：**记账员绝不跨着网络 I/O 干活。** 模型思考、等网络吐字、跑外部工具动辄几秒几十秒，全都在数据库锁外面完成；每次进出记账员只花不到一毫秒落笔或切片取数就松手让给下一位。唯一要防的是把 CPU 纯死算塞进网络事件循环（所以第 4 篇会把模型写的 JS 隔离到单独工人线程里）。

---

## 写得猛时不堵门：顺手拼车与独立反悔点

连接在 `WAL` 模式下采用 `PRAGMA synchronous=NORMAL`（未开 `fullfsync=ON`）：单次提交只写入操作系统页缓存并由后台 checkpoint 刷入闪存颗粒，进程意外退出不丢数据、整机断电也不会损坏数据库（仅极端整机掉电时可能回滚最后几毫秒尚未刷盘的提交），把单步落盘开销从数毫秒压进亚毫秒级；面对高并发突发写入时，逐笔拆事务依然会放大 WAL 写锁与提交开销。

所以 `Db::write` 实现了一套**“顺手拼车”（Group Commit）**：
1. 记账员从通道口取下一笔写单时，顺眼看后面排着的其他写单，只要互相兼容就全拢进**同一个 SQLite 外层事务**（每车最多 **32 笔**），合并为一次 `COMMIT` 原子落库；
2. 通道空着就当场提交，**绝不傻等凑人数**；
3. 遇到普通 `Command::Call` 或不兼容的写单就先截断结清这一车，绝不插队乱序。每趟 `commit_batch` 顺手用无锁原子计数器记录批次数、总写单数、最近/峰值提交耗时与通道排队深度（`WriterStats`），供 `GET /runtime` 实时观测提交压力。

```
通道口排队的指令： [写单1] [写单2] [写单3(同会话二次点火)] [读单4]
                      │       │             │               │
  第 1 车（1次提交）：└───────┴── 兼容，拼！  │               │
  不兼容，截断留下一轮 ──────────────────────┘               │
  第 2 车（先结算点火，发布内存 worker）──────┘               │
  单独执行 Call ────────────────────────────────────────────┘
```

### 细节一：同车有人报错怎么办？——显式 `DbTx`、`savepoint` 与先提交后发布

拼车最怕“一颗老鼠屎坏一锅粥”。因此外层事务里，**每一笔**进车的写单都会拿到一个显式事务句柄 **`DbTx`**，并套在独立的 **`savepoint`**（`tx.savepoint(...)`）里执行：
- 某笔写单自己的业务校验挂了，只回滚它自己的 `savepoint`，其余正常单照样同车刷盘；
- 只有外层物理刷盘彻底失败，整车才一并回退。

更关键的是发布时机：**所有对外回复、SSE 广播和集群同步脏标记通知，一律按 FIFO 严格等外层 `COMMIT` 真正落盘之后才发出。** 每笔写入通过 `tx.stage_catalog()` / `tx.stage_session(sid)` / `tx.stage_peers_changed()` 把受影响标记直接暂存在当前 `DbTx` 句柄里，跟它的 `savepoint` 同生共死——哪笔回滚就丢弃它那份脏标记（不靠线程局部隐式状态），整车落稳后才交给 `ClusterSignal::notify_changes` 去叫醒同步循环。

### 细节二：谁绝不能拼进同一趟车？——`Write::can_join`

记账规则把写单分成两类（[src/store.rs](../src/store.rs)）：一类是普通写（`Db::write` 与运行期 `Db::write_for_run`），另一类是启动运行写（`start_session`）。具体通过 `Write::can_join` 卡住三道规矩：
- **同会话两次点火绝不混批**：如果把同一个 `sid` 的两次 `/run` 塞进同一外层事务，第一笔还没 `publish` 进内存 `s.active`，第二笔进事务就会误以为还没人跑从而起出重复 Worker。因此同会话点火必须拆批；不同会话的点火仍正常拼车，进程进入优雅退出（`self.closing == true`）时则统一拒开并返 `503`。
- **运行世代 `session_run_gen` 拦截旧 Worker**：每次开跑都会递增 `Store.session_run_gen` 并钉在内存 `Control` 上，Worker 的每笔落库都通过 `Db::write_for_run` 带上 `expected_run_gen`。记账员在 `commit_batch` 核对一致才放行，否则当场拒写返 **`409 Conflict`**。所有错误摘要同时经 `truncate_utf8(..., MAX_STORED_ERROR_SUMMARY_BYTES)` 安全截断在 **8192 字节**内，绝不劈断多字节 UTF-8 字符。
- **分叉/删除重置世代 `session_reset_gen`**：仅在切换 `active_head` 或删除会话时递增，供后台 `codemode` 任务在 `task_superseded` 里核对。正常重开新回合不会递增它，避免误吞跨回合的后台完工信。

---

## 升级前热备与 WAL 静默回滚哨兵（[src/store/sentinel.rs](../src/store/sentinel.rs)）

既然为了吞吐采用了 `WAL + synchronous=NORMAL`，就得替两类真实事故留好后手：**版本升级跑迁移万一出岔子**，以及**整机断电、磁盘快照还原或误拷贝旧文件把账本悄悄退回了老版本**。MyGo Harness 不引入任何第三方备份库，只靠两道轻量护栏把底兜住：

1. **Schema 迁移前单文件热备（`VACUUM INTO`）**：每当 `Db::open` 发现已初始化库的 `PRAGMA user_version` 落后于当前版本（例如从 `v3` 升 `v4`），在真正开迁移事务之前，先在库同级的 `backups/` 目录（Unix 权限 `0700`）用 SQLite 原生 `VACUUM INTO` 生成一份自包含的一致性快照 `pre-migrate-v{from}-to-v{to}-{ts}.sqlite3`（权限 `0600`），并自动修剪仅保留最新 **3** 份。哪怕迁移半路断电或新版本不合预期，手里始终留着升级前一刻干干净净的单文件备份。
2. **账本内水印 + 门外封条（`wal_mark` 与 `mygo.sqlite3.mark`）**：这就像每次锁保险柜时，既在里面的账本页角写一个递增序号（`local_node.wal_mark`），锁好门后再在柜门外贴一张写着相同编号和库身份（`db_epoch`）的封条（同目录 `0600` 原子替换的 `mygo.sqlite3.mark`）。
   - **严格先 `COMMIT` 后贴封条**：只有 SQLite 事务真正提交成功，才把新序号原子写进 `.mark`；这样哪怕进程在两者之间突然崩掉，最多出现“库里比封条新”（正常推进），绝不会制造假告警。
   - **空闲零写入，忙时低频推进**：除了开库初始化和优雅退出前必定各打一次标外，运行期由后台定时器每 **60 秒**查一次 `conn.total_changes()`——**库没写过就什么也不做**，真有改动才推进 `wal_mark` 并刷封条，对高频写入热路径和空闲待机都是零负担。
   - **发现倒退立刻保现场并停机**：下次启动时，若 `db_epoch` 相同但库里 `wal_mark < sidecar.mark`（说明账本不知不觉回滚了），程序先把旁边的原始 `mygo.sqlite3-wal` 原样抢救一份到 `backups/rolledback-mark-{expected}.sqlite3-wal`（`0600`），然后**直接报错拒启**——绝不在残缺旧库上接着写新数据把现场彻底踩烂。你核对完现场后，要么还原更新的备份，要么显式带上 **`mygo daemon --allow-db-rollback`** 重启，确认接受当前库状态并将 `wal_mark` 直接跃升到旧封条之上；若检测出 `db_epoch` 完全不同（说明整库被人工替换成另一份库），则记一条警告并重新基线化封条。

---

## 账本厚时不堵门：不可变主键快照、视图令牌与分块读

当长会话攒了几千条记录或大媒体附件，若一口气查全表拼几十兆 JSON，既爆内存又堵死记账员窗口。程序在分页与喂模型两条路上用同一招解法——**先把主键抓进内存，再一小瓢一小瓢往外舀**（[src/store.rs](../src/store.rs)、[src/media/wire.rs](../src/media/wire.rs)）：

1. **三选一分页与两类游标**：`limit` 统一为 `1..=200`（默认 50）。只有 `/sessions/{sid}/history`（`itm_...`）和 `/sessions/{sid}/context`（`active_context` 从 1 递增的整型 `position`）完整支持 `after`、`before`、`tail=true` 三种互斥游标；其余列表接口仅支持 `after`。
2. **先拍主键快照、再校验 `X-History-View`**：`JsonRows` 在开读瞬间调 `history_snapshot` 或 `context_snapshot`，先把这页命中的最多 200 条主键清单连同 **`X-History-View`**（`<instance_id>:<view_rev>`）抓在手里。单分支会话走 `has_inactive_branch` 零开销快路径；存在并行分支时则直接从 `active_context` 与 **`unattached_items`**（专门维护“已入流水账但尚未挂入任何 `context_nodes`”的轻量派生表）各取至多一页有序归并，彻底避免扫描数万条非活动分支历史。调用方传回 `?view=<token>` 时，只要服务重启、切换分支或乱序同步推进了视图号，就直接返 **`409 Conflict`** 催前端整页重拉，防死混页。
3. **分瓢接力释放库锁与增量 `WireMemo` / 重试体复用**：拿到主键清单后，每次捞取最多 **256 行 / 64 KiB**（单条本身超 64 KiB 也完整放行）就立刻松开 SQLite 窗口，通过 `async_stream` 边吐结果边排下一瓢（顺手从 UUIDv7 主键高 48 位零开销解码出 `created_at` 并附带 `origin_node_id`，无需多存时间列）。喂模型时（[src/media/wire.rs](../src/media/wire.rs)）：
   - **增量分段 `WireMemo`（纯文本长循环零拷贝续编）**：多步工具循环里前 98% 的历史其实纹丝不动。`WireMemo` 按 `(sid, protocol, provider_id, model_key)` 维护一个严格有界的内存 LRU（上限 **64 个会话 / 16 MiB 总预算 / 单会话 2 MiB**，连同已在途发送或重试的淘汰块也一并计入信号量额度），把已编好的“未贴 `cache_control` 的纯前缀”存成不可变分段 `Vec<Bytes>` 与分页共享的槽位哈希 `SharedPage`，连同 `Messages` 状态机快照一并留存；Anthropic 连续工具调用配对额外带一步有界前瞻，免得为每对调用重开 SQLite 游标。下一轮只核对 `active_context` 在缓存终点处的 `node_id` 没变，就只向 SQLite 查新增的末尾几行、仅补尾段再把 Anthropic 的 1–2 处 `cache_control` 断点按偏移零拷贝切片拼入，输出与冷编码**逐字节一致**；一旦切分支、出现大媒体附件或单会话超 2 MiB，就自动回退到原有的 `async_stream` 分页流式路径（`AttachmentBlob::chunks` / `encoded_chunks` 每批最多读 **8 帧 × 192 KiB = 1.5 MiB** 后立刻放锁，再按 192 KiB 帧逐帧交付网络，并对单附件前 1.5 MiB 附带全局 **4 MiB** Base64 块缓存），绝不在内存里憋大缓冲区。
   - **重试体零查库复用**：非流式请求体还会以 `Bytes` 挂在当前 `step` 的 `CachedBody` 上（按上下文终点、分支头、模型、推理档位和缓存 TTL 校验键）；遇瞬时错误退避重试时直接 `Bytes::clone()` 原样重发，省去再次查库与序列化。

> **能力边界**：分块流式和增量缓存省下的是本机**峰值内存**、**占锁时长**与**重复序列化 CPU**；最终喂给上游模型的总上下文字符和字节数并不会变少。

---

## 常驻进程的 RSS 内存卫生（[src/heap.rs](../src/heap.rs) + [src/catalog/discovery.rs](../src/catalog/discovery.rs)）

守护进程常驻跑几天几周，最怕“干完一票大活，活释放了，进程常驻内存（RSS）却死活降不回去”：
- **`models.dev` 一次性解析线程**：拉取并反序列化约 6.5 MiB 的 `models.dev` 完整目录 JSON 时，不再占用可复用的 Tokio 阻塞池线程，而是拉一条短命的专用线程 `models-catalog` 解完即扔，线程退出前调一次 `heap::trim()`——在 Linux glibc 上直接调用 `malloc_trim(0)`，连同独立线程 arena 一起把空闲页还给操作系统；
- **macOS 零依赖 `Direct` 全局分配器**：macOS 系统 malloc 会把 `>= 32 KiB` 到几兆的块归进“medium zone”，释放后仍算在进程 RSS 里。在 `#[cfg(target_os = "macos")]` 下，[src/heap.rs](../src/heap.rs) 直接用极薄的 `extern "C"` 绑定 `mmap`/`munmap`/`sysconf`（不引入任何第三方 crate）注册为 `#[global_allocator]`：凡是 `>= 32 KiB` 且对齐不超过系统页大小的块直接走 `mmap`、`dealloc` 时当场 `munmap` 还给内核，小块仍原样交给 `std::alloc::System`。

---

## 网络断了重发不算重账：无跨表外键与纯应用层防重

为了让多节点之间乱序送达的 CRDT 同步包随时能够直接落盘，而不被数据库外键先后顺序、表校验触发器或全局 `UNIQUE` 卡死，**[schema.sql](../schema.sql) 刻意不设跨表 `FOREIGN KEY` 和表级校验触发器，共享同步表上也只建非唯一部分索引**——`items_by_idempotency`、`tools_by_call`、`items_by_target` 都只用于加速检索，字段不变量、防重与收敛全部收拢在独占记账员的 `DbTx` 写事务里按编号卡死：

| 场景 | 依据编号与索引 | 处理规则与跨节点收敛 |
| :--- | :--- | :--- |
| **客户端投信**<br>(`POST /sessions/{sid}/messages`) | HTTP 请求头 **`Idempotency-Key`**<br>（限单头，去首尾空格后 1..=256 字节） | 写事务走索引 `items_by_idempotency(session_id, idempotency_key, id)` 按最小 `id` 查规范代表项：<br>• 首次投递 → `201 Created` + 新 `id`；<br>• 同编号同内容重投 → `200 OK` + 原 `id`；<br>• **同编号换了内容** → `409 Conflict` 拦住；<br>• **双机离线同键撞车** → 合流时 `reconcile_idempotency_key` 归入最小 `id` 规范等价类，任一副本已入上下文或撤回则全组出列，绝不重跑；<br>• **故意不带键** → 当用户真想说两遍，正常记两笔 |
| **模型派工具**<br>(`function_call`) | 条目内 **`$.call_id`** | 落库前走 `tools_by_call` 索引（[src/model.rs](../src/model.rs)）：同会话同 `call_id` 同名同参直接幂等跳过；同 `call_id` 改名或改参直接当异常报错拦住 |

---

## 查询、撤回与安全删除会话

最后看日常会话管理的四个操作（[src/api.rs](../src/api.rs)）：

- **切换分支视角 `PATCH /sessions/{sid} { active_head }`**：须先停在非运行态，且目标必须存在于 `session_leaves`（只认完整分支叶节点）；切换后刷新 `active_context`、推高 `view_rev` 并广播 `session.reset`。
- **查排队信件 `GET /sessions/{sid}/messages`**：按同一套 `idempotency_key` 规范等价类规则聚合（每键只展示最小 `id`），结合是否曾进入任何分支 `context_nodes` 或挂上 `withdrawal` 实时算出 `queued` / `included` / `withdrawn` 状态，支持过滤和游标分页。
- **撤回消息 `DELETE /sessions/{sid}/messages/{mid}`**：若正被远端 Runner 占有会先单跳转发；本机事务按等价类核对还没进过任何上下文即可写撤回单（已进上下文返 `409 Conflict`；已撤回过直接幂等返回 `204 No Content`）。
- **彻底删除会话 `DELETE /sessions/{sid}`**：
  1. 若存在集群同伴，先 `sync_session_on_demand` 按需拉齐正文，再经 [src/cluster/exec.rs](../src/cluster/exec.rs) 的 `acquire_delete_gate` 向当前直连在线同伴做 1-hop 排查占位（他机已删返 `404`、有节点占用返 `409`、发现对方进度领先则先拉齐再复核），拿着临时声明护栏 `DeleteGateGuard` 进最终事务再次验活后释放；
  2. 将 `sessions` 行推向单调不可逆的 **`deleted = 1` 规范墓碑**（标题、时间、状态、配置与 `active_head` 等全部洗净归零并递增 `sync_rev`），随后清空会话正文与本地派生表，绝不让离线同伴连回来把旧会话复活；
  3. **保留花费账单**：把关联 `llm_calls.session_id` 设为 `NULL` 后继续留存；
  4. **摘掉内存残余**：立即清除该会话的 MCP 连接、SSE 槽位、唤醒弦并广播 `session.deleted`。

---

## 从单机记账走向多节点集群

看到这里你会发现，单机这一层几乎所有看似“怪异”的决定——**不设跨表外键与共享唯一索引、拆出永不上网的 `local_status`、把 `deleted=1` 洗成全零对称墓碑、严格在 `COMMIT` 后才推脏标记**——全都是在为分布式合流铺平地基。

至于把多台 MyGo Harness 连成一个私人小群后，数据如何按半格律 CRDT 自动合流、执行面又怎么靠直连白板占有与 1-hop 门口探测防撞车，我们放到专门的 **[第 8 篇 · 私有集群：无冲突同步与 1-hop 直连协作](08-cluster-sync-and-execution.md)** 里一次讲透。

---

**上一篇**：[01 · 核心抽象与 Agent 循环](01-agent-loop.md) · **返回目录**：[总览](README.md) · **下一篇**：[03 · 模型目录、多模态附件与精确计费](03-catalog-media-and-billing.md)
