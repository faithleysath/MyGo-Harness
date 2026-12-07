# ADR-0016: 瘦身发版与编译边界——单 TLS、去 `portmapper`、局部 `-O3` 与 Nightly `build-std`（拒绝 UPX、PGO 与 Order-File）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`437775a`（放弃 macOS UPX 改原生 `.dmg`）→ `3066e8f`（统一 `rustls-ring`、去 `portmapper`、6 热点 crate `-O3`）→ `ebe1ff5`（CI 守稳定版 + 发版锁定 Nightly `build-std`）→ `f368c93`（全平台彻底放弃 UPX，改传输压缩包分发原生二进制）→ `9debccb`（Windows MSVC 启用 `+crt-static` 与 PE 导入表校验）→ 后量子切栈（[ADR-0018](0018-pq-root-admin-governance-and-acl-cluster.md)：单一 TLS 后端由 `ring` 切至 `aws-lc-rs + prefer-post-quantum`）→ `b425ec4` / `7409a4c`（热点 `-O3` 收口为 8 个纯密码/小体积 CPU crate，移除 `noq-proto`/`serde_json` 膨胀展开）→ 手写零依赖 `portmap.rs`（继续关闭 427 KiB 的 `iroh` `portmapper` 特性，改以零新依赖纯 Rust 实现 PCP / NAT-PMP / UPnP IGDv1/v2 与 IPv6 防火墙开孔）
- **相关位置**：`Cargo.toml`、`.cargo/config.toml`、`src/main.rs`、`src/update.rs`、`src/cluster/portmap.rs`、`scripts/release.py`、`scripts/install.sh`、`.github/workflows/ci.yml`、`.github/workflows/release.yml`

## 背景与问题

引入 `iroh` 集群后，依赖树与发布构建同时面临体积和性能的双重张力：① `reqwest` 的历史 `native-tls` 与 `iroh` 的 `rustls + ring` 导致二进制里同时焊入两套 TLS 栈且 Linux 绑死 `libssl.so`；② `iroh` 的 `portmapper` 拖入约 427 KiB UPnP/IGD 代码；③ 全局 `opt-level = "z"` 压制了热点编解码与加密循环展开；④ 稳定版预编译 `std` 保留了完整 panic 文本与位置串；⑤ 早期 Linux/Windows 使用的 UPX 加壳虽缩小磁盘文件，却在运行期显著抬高常驻内存与冷启动成本。同时在继续压榨编译性能时，需要明确划定是否引入 PGO、链接器 Order-File 与 UPX 加壳的工程边界。

## 决策

1. **统一单一后量子 TLS 栈，继续关闭重依赖 `iroh` `portmapper` 并以零依赖手写 `portmap.rs` 替代**：`reqwest`（`rustls-no-provider`）与 `iroh`（`tls-aws-lc-rs`）统一复用 `rustls`（`aws_lc_rs` + `prefer-post-quantum`）+ `aws-lc-rs`（`prebuilt-nasm`）+ `rustls-platform-verifier`，彻底移除 `ring`、`native-tls` 及 Linux `libssl-dev`；`main()` 入口显式调用 `rustls::crypto::aws_lc_rs::default_provider().install_default()` 确保纯 CLI 命令与集群 QUIC 一致启用 `X25519MLKEM768` 并复用原生汇编 `ML-DSA-65`。始终保持 `iroh` 内置 427 KiB 的 `portmapper` 特性关闭，改由零新依赖手写的 `src/cluster/portmap.rs`（PCP + NAT-PMP + UPnP IGDv1/v2，含严格网关 IP 锁定的防 SSRF 校验与 IPv6 防火墙开孔，仅集群非 `local_only` 态按需启动）以约 ~15–25 KiB 体积同时解决家宽单层穿透、消除家内双层 NAT 与 IPv6 入站放行。Linux CI/Release 补充 `cmake` 构建前置依赖以支持 `aws-lc-sys`。
2. **全局 `-Oz` + 仅 8 个纯 CPU/密码热点 crate 开 `opt-level = 3`**：保持 `[profile.release]` 为 `opt-level = "z"` + `lto = "fat"` + `codegen-units = 1` + `panic = "abort"` + `strip = "symbols"`，仅对已证实纯 CPU 密集且体积小巧的 8 个依赖开启局部 `-O3`：`argon2`、`base64`、`blake2`、`blake3`、`fips205`、`memchr`、`postcard`、`sha2`（其中四个密码 crate 同时在 `[profile.dev.package.*]` 开 `-O3`，避免开发态 `SLH-DSA`/`Argon2id` 退化数十倍）；移除 `noq-proto` 与 `serde_json` 的 `-O3` 覆盖，避免大型状态机与泛型解析器在全局 LTO 下过度内联膨胀 `.text` 段。
3. **CI 守稳定版、发版走固定日期 Nightly `build-std`，全平台原生二进制配传输层压缩包分发**：日常开发与 `ci.yml` 保持稳定版 `1.100.0`；`scripts/release.py --build-std` 与 `release.yml` 锁定已验证的 Nightly 日期（含 `rust-src`），开启 `-Z build-std=std,panic_abort`、`-Z panic-immediate-abort`（`panic = "immediate-abort"`）、`-Z location-detail=none`、macOS/Linux `-C force-unwind-tables=no`，以及 Windows MSVC `-C target-feature=+crt-static`（配合 `.cargo/config.toml` 与打包前 PE 导入表校验彻底摆脱 `VCRUNTIME140.dll` 依赖）。分发统一采用传输层压缩包封装未加壳原生二进制：macOS 为 ULMO `.dmg`（~3.0 MiB）、Linux 为确定性 `.tar.gz`（~3.7 MiB）、Windows 为确定性 `.zip`（~3.8 MiB）。
4. **明确拒绝全平台 UPX 加壳、PGO 与 Order-File**。

## 放弃的方案与原因

- **全平台/Linux/Windows 对可执行文件套 UPX 加壳（`437775a` 去 macOS、`f368c93` 全面移除）**：UPX 启动时 Stub 必须把整份 ~6.3 MiB 代码与只读数据一次性解压进私有匿名脏页（Private Dirty Anonymous Pages），彻底破坏操作系统的按需懒加载（demand paging）与多进程只读代码页共享——对空闲仅 ~10.5 MiB 的 MyGo 直接造成 **+3~5 MiB（+30%~50%）常驻内存暴涨**、`mygo exec`/`status` 等短命 CLI 每次冷启动多出 **20–50 ms** 解压延迟、Windows Defender 高误报率，以及严格 `W^X`/SELinux 容器兼容性与符号映射失灵；改用传输层压缩包（`.tar.gz`/`.zip`/`.dmg`）可在同等下载体积下做到运行期零内存与零启动损耗。
- **全局改 `opt-level = 2` 或 `3`**：会把全部冷路径（CLI、配置解析、集群管理、错误分支）一起展开，体积膨胀 1–2 MiB，而 I/O 与 WAL 主导路径几乎无收益。
- **引入 PGO（插桩编译 → 跑训练负载 → 合并 `.profdata` → 二次 LTO 重编）**：项目面向 6 个跨 OS/架构发版目标（Linux/macOS/Windows × x86_64/ARM64），PGO 须在每个目标平台真实跑代表性训练负载（无法简单交叉编译复用），令 CI 耗时翻倍并引入样本漂移与工具链脆弱性；当前热路径已由 WAL I/O、网络往返与 QuickJS 边界主导，边际收益远不及维护成本。
- **引入 Order-File（如 macOS `ld -order_file` / ELF 热点段符号重排）**：核心价值是降低短生命周期 CLI 启动页错误；MyGo 是长驻守护进程，冷启动到 HTTP 就绪仅 **10.1 ms**、空闲 RSS 仅 **10.5 MiB**，而 Order-File 强绑平台链接器、每次改代码或升编译器极易失效，体感几乎为零。
- **日常开发全员切 Nightly**：破坏稳定版 `--locked` 体验，放大日常编译负担。

## 后果与推翻条件

- **收益**：在引入全栈后量子密码（`X25519MLKEM768` + `ML-DSA-65` + `SLH-DSA-SHA2-128s` + `Argon2id`）、原生多父上下文图、无限画布与 L1–L4 QuickJS 扩展生态后，通过剔除重依赖、编译期 LZ4 块压缩内嵌资产、类型擦除与收口 `-O3` 覆盖范围（10 → 8 crate）及剥离冷路径 serde 视图，macOS arm64 稳定版单二进制从 **9.12 MiB**（`9,566,416 B`）压降至 **8.07 MiB**（`8,458,704 B`，净减 **1.06 MiB / -11.6%**，其中 `__text` 减 628 KiB、`__const` 减 405 KiB；开启 Nightly `build-std` 与传输压缩包后下载体积约 3.2–4.2 MiB），运行期完整保留 OS 懒加载、干净文件页回收与多进程代码共享；Linux 摆脱宿主机 OpenSSL 依赖、Windows 摆脱外部 VC 运行库依赖；6 个平台 100% 确定性可复现构建且零 UPX 运维/误报隐患。
- **代价 / 边界**：解压安装后磁盘多占约 3.5 MiB（换取宝贵的 3–5 MiB 物理 RAM 与零启动开销）；发版二进制触发 `panic` 时直接硬件中止、无 panic 文案与行号（排障依赖本地稳定版复现或日志）；手写 `portmap.rs` 仅实现 UDP 映射与 IPv6 防火墙开孔子集（不引入通用 XML/UPnP 生态），极端非标路由器退回 UDP 打洞与 Relay 中继；`-Oz` 重编 `std` 让 64 并发 SSE 扇出微增约 1 ms。
- **何时重新评估**：若 `build-std` 在稳定版转正，立即把 `release.yml` 切回稳定版；若线上高频出现无法复现的崩溃需 panic 栈，可去掉 `panic=immediate-abort`；仅当未来出现持续跑满单核 CPU 的本地计算瓶颈且能跨平台自动化验证 profile 时，再重新评估 PGO。
