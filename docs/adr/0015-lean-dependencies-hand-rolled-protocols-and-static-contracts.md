# ADR-0015: 克制依赖哲学——手写轻量协议、链接平台 SQLite、静态契约与零膨胀内存/前端

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`fbba290`（链接平台 SQLite）→ `967df9b`（Scalar CDN+SRI、删 `chrono-tz`）→ `7eaccb9`（Tier 1–3 连砍 12 个重依赖、手写 MCP/OAuth/CLI、静态 `openapi.json`）→ `6d0b074` / `437775a` / `dac6326`（单依赖 Preact WebUI 与零依赖 `appStore.ts`）→ `af933e4`（152 行零依赖 `heap.rs`）→ `ce15cc1` / `fdb8a8f` / `f992136`（再砍 `chrono`、`tracing-subscriber`、`async-stream`、`axum/json`+`query`，OAuth 复用 `aws-lc-rs` SHA-256）→ `b425ec4` / `7409a4c`（零依赖编译期 LZ4 块压缩全部大体积内嵌资产、类型擦除 `Db::submit` 与非泛型 `Json<T>`/`Query<T>`、剥离冷路径只读 serde 视图）
- **相关位置**：`Cargo.toml`、`build.rs`、`src/main.rs`、`src/utc.rs`、`src/docs.rs`、`src/openapi.json`、`src/heap.rs`、`src/mcp/client.rs`、`src/mcp/oauth/client.rs`、`web/package.json`、`AGENTS.md`（规则 5、10、12）

## 背景与问题

单二进制常驻守护进程最容易死于“习惯性加库”：引入 `rusqlite/bundled`、`utoipa`、`rmcp`、`oauth2`、`clap`、`bigdecimal`、`chrono-tz`、`jemalloc` 以及重型 React 生态，随随便便就能把二进制撑到 20–40 MiB、常驻内存推过百兆，还会被上游 SDK 的激进协议改动和隐藏依赖绑架。

## 决策

全栈贯彻**克制依赖、宁用几百行清晰可控代码换掉重型黑盒框架**的工程底色：

1. **手写轻量核心协议与工具层（`7eaccb9`、`fdb8a8f`、`f992136`）**：先后移除 `rmcp`、`oauth2`、`clap`、`bigdecimal`、`chrono-tz`、`chrono`、`tracing-subscriber`、`async-stream`、`axum` 的 `json`/`query` 特性（连带剔除 `serde_path_to_error`、`serde_urlencoded`、`sharded-slab`、`iana-time-zone`）、`regex-lite`、`process-wrap`、`async-trait`、`sse-stream` 等重依赖，改为自研精简 MCP/OAuth 2.1 客户端（复用既有 `aws-lc-rs` SHA-256）、统一 `CliArgs` 与共用 CLI 客户端、零依赖 `src/utc.rs` UTC 日历/RFC3339/HTTP-date 解析、轻量 `Json<T>`/`Query<T>`/`StderrSubscriber`、`futures_util::stream::unfold` 惰性流、纯整数 UTC 计费与原生进程笼。
2. **链接平台 SQLite（`fbba290`、`ce15cc1`）**：放弃 `rusqlite/bundled`（省去整份内嵌 C 源码编译与约 1 MiB 体积），macOS/Linux 链接系统 `libsqlite3`，Windows 经 `build.rs` 链接系统 `winsqlite3`（x86 切 C ABI 变体）；独占连接语句缓存容量由 64 提升至 256 以覆盖全套扩展/图谱热查询。
3. **编译期零依赖 LZ4 块压缩内嵌资产 + CDN-SRI Scalar（`967df9b`、`7eaccb9`、`ce15cc1`、`b425ec4`）**：彻底移除 `utoipa` / `utoipa-axum`，源码保持可读格式化，由 `build.rs` 使用零依赖 LZ4 块压缩（含编译期回环 `assert_eq!` 校验）压缩全部大体积只读文本资产（`src/openapi.json`、`schema.sql`、`CHANGELOG.md`、`bip39-english.txt`、`bootstrap.js`/`decoder.js`/`webapi.js`）至 `OUT_DIR` 后经 `include_bytes!` 静态内嵌，运行期用约 45 行零依赖 `decompress_asset` 惰性解压（静态段 `__TEXT.__const` 净减 **405 KiB**），且对外 HTTP 仍直接返回明文 JSON/文本（兼容 `n.mygo.request('/openapi.json')` 进程内直调与裸 `curl`）；`/docs` 页通过 SRI 哈希从 jsDelivr/npmmirror 加载 Scalar，绝不把数 MB 文档前端焊进二进制。
4. **抑制 Rust 单态化膨胀（`b425ec4`–`7409a4c`）**：`Db::submit` 内部通信类型擦除为非泛型 `submit_erased`（收口 100+ 处数据库闭包队列的重复机器码）、`Json<T>`/`Query<T>` 将非泛型解析/报错路径标记 `#[inline(never)]`，并将冷路径诊断/管理/CLI 只读视图（`observability`、`calls`、`cluster/api`、`cluster_cli`、`exec_cli`、`macos/cli` 等共 40+ 个一次性 `Serialize`/`Deserialize` 结构体）改为直接读写 `serde_json::Value`，避免为低频管理接口生成大量只用一次的 serde 状态机代码。
5. **零依赖 RSS 卫生（`src/heap.rs`）与单依赖内嵌 WebUI（`web/`）**：不引入 `jemalloc`/`mimalloc`，仅用 152 行 `Direct` 分配器在 macOS 把 `>= 32 KiB` 分配直走 `mmap`/`munmap`（绕开 Apple medium zone 滞留 RSS）、Linux glibc 辅以 `malloc_trim(0)`；WebUI 运行时**仅依赖 `preact@11`**，自研零依赖 `appStore.ts`、线性扫描 JSX Markdown（无 `dangerouslySetInnerHTML`）与引用计数 `mediaCache`，编译期预 gzip + FNV-1a ETag 内嵌且不把 `src/webui/` 纳入 Git 污染仓库。

## 放弃的方案与原因

- **回归 `utoipa` 运行时构建 OpenAPI（`efb3ed4` 曾试过首次懒生成，3 小时后即在 `7eaccb9` 彻底弃用）**：几十条路由与上百结构体的 `#[utoipa::path]` / `ToSchema` 宏生成的建表机器码远大于 124 KiB 原始 JSON，且运行时额外占堆内存，体积与内存双输。
- **引入三方 gzip/zstd 解压库压缩内嵌资产**：为解压引入新依赖会吞掉部分体积收益并增加供应链面；改用 45 行零依赖 LZ4 块解压后，几乎零代码增量即可收回 ~405 KiB 只读段体积。
- **直接引入 `rmcp`/`oauth2`/`clap`/`jemalloc` 或 React+Redux+组件库**：显著推高二进制体积、编译时间与攻击面，且在协议细节（如 SSRF 保护、MCP 2026-07-28 噪音裁剪、精确句柄生命周期）上受制于第三方抽象。

## 后果与推翻条件

- **收益**：在集齐 QuickJS、Axum、SQLite、iroh QUIC、全栈后量子治理、多父上下文图与无限画布、L1–L4 扩展生态、三协议 LLM 与完整 WebUI（全套压缩内嵌 ~139 KiB）的前提下，macOS arm64 稳定版单二进制从 9.12 MiB 压降至 **8.07 MiB**（净减 **1.06 MiB / -11.6%**），运行空闲 RSS 保持在 **~10.5 MiB** 量级。
- **代价 / 边界**：HTTP 接口变动须同步维护 `src/openapi.json`（`AGENTS.md` 规则 12）；手写 MCP/OAuth 与平台 SQLite 需守住标准兼容测试边界（如系统 SQLite pragma 兼容性）。
- **何时重新评估**：仅当某标准组件（如复杂加密原语、QUIC 协议栈、JS 引擎）自研成本远超收益且社区已有轻量无膨胀实现时，才引入第三方 crate；若未来因其他硬需求引入 gzip 解压依赖，可顺手评估 `.gz` 化 `openapi.json`。
