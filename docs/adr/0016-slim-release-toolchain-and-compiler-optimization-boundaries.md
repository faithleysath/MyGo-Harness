# ADR-0016: 瘦身发版与编译边界——单 TLS、去 `portmapper`、局部 `-O3` 与 Nightly `build-std`（拒绝 PGO、Order-File 与 macOS UPX）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`437775a`（放弃 macOS UPX 改原生 `.dmg`）→ `3066e8f`（统一 `rustls-ring`、去 `portmapper`、6 热点 crate `-O3`）→ `ebe1ff5`（CI 守稳定版 + 发版锁定 Nightly `build-std`）
- **相关位置**：`Cargo.toml`、`src/main.rs`、`scripts/release.py`、`.github/workflows/ci.yml`、`.github/workflows/release.yml`

## 背景与问题

引入 `iroh` 集群后，依赖树与发布构建同时面临体积和性能的双重张力：① `reqwest` 的历史 `native-tls` 与 `iroh` 的 `rustls + ring` 导致二进制里同时焊入两套 TLS 栈且 Linux 绑死 `libssl.so`；② `iroh` 的 `portmapper` 拖入约 427 KiB UPnP/IGD 代码；③ 全局 `opt-level = "z"` 压制了热点编解码与加密循环展开；④ 稳定版预编译 `std` 保留了完整 panic 文本与位置串。同时在继续压榨编译性能时，需要明确划定是否引入 PGO（Profile-Guided Optimization）、链接器 Order-File 与 macOS UPX 加壳的工程边界。

## 决策

1. **统一单一 TLS 栈并移除 `portmapper`**：`reqwest` 切为 `rustls-no-provider` 复用 `iroh` 的 `rustls` + `ring` + `rustls-platform-verifier`，彻底移除 `native-tls` 及 Linux `libssl-dev`；`main()` 入口显式调用 `rustls::crypto::ring::default_provider().install_default()` 确保纯 CLI 命令正常走 HTTPS。关闭 `iroh` 的 `portmapper` 特性，保留 UDP 打洞与 Relay 中继。
2. **全局 `-Oz` + 仅 6 个纯 CPU 热点 crate 开 `opt-level = 3`**：保持 `[profile.release]` 为 `opt-level = "z"` + `lto = "fat"` + `codegen-units = 1` + `panic = "abort"` + `strip = "symbols"`，仅对已证实纯 CPU 密集且体积小巧的 6 个依赖开启局部 `-O3`：`base64`、`blake3`、`memchr`、`noq-proto`、`postcard`、`serde_json`。
3. **CI 守稳定版、发版走固定日期 Nightly `build-std`，macOS 用原生 ULMO `.dmg`**：日常开发与 `ci.yml` 保持稳定版 `1.100.0`；`scripts/release.py --build-std` 与 `release.yml` 锁定已验证的 Nightly 日期（含 `rust-src`），开启 `-Z build-std=std,panic_abort`、`-Z panic-immediate-abort`（`panic = "immediate-abort"`）、`-Z location-detail=none` 与 macOS/Linux `-C force-unwind-tables=no`。
4. **明确拒绝 PGO、Order-File 与 macOS UPX 加壳**。

## 放弃的方案与原因

- **全局改 `opt-level = 2` 或 `3`**：会把全部冷路径（CLI、配置解析、集群管理、错误分支）一起展开，体积膨胀 1–2 MiB，而 I/O 与 WAL 主导路径几乎无收益。
- **引入 PGO（插桩编译 → 跑训练负载 → 合并 `.profdata` → 二次 LTO 重编）**：项目面向 6 个跨 OS/架构发版目标（Linux/macOS/Windows × x86_64/ARM64），PGO 须在每个目标平台真实跑代表性训练负载（无法简单交叉编译复用），令 CI 耗时翻倍并引入样本漂移与工具链脆弱性；当前热路径已由 WAL I/O、网络往返与 QuickJS 边界主导，边际收益远不及维护成本。
- **引入 Order-File（如 macOS `ld -order_file` / ELF 热点段符号重排）**：核心价值是降低短生命周期 CLI 启动页错误；MyGo 是长驻守护进程，冷启动到 HTTP 就绪仅 **10.1 ms**、空闲 RSS 仅 **10.5 MiB**，而 Order-File 强绑平台链接器、每次改代码或升编译器极易失效，体感几乎为零。
- **macOS 二进制套 UPX 加壳（`437775a` 已移除）**：破坏 macOS 签名与安全体验，且运行时整块解压到私有可写页、无法共享只读代码页反而推高 RSS；原生二进制直接打 ULMO `.dmg` 仅 **3.02 MiB**。
- **日常开发全员切 Nightly**：破坏稳定版 `--locked` 体验，放大日常编译负担。

## 后果与推翻条件

- **收益**：macOS arm64 单二进制压至 **6.32 MiB**（相对 Final v1 净降 **867 KiB / -11.8%**），`.dmg` 仅 **3.02 MiB**，空闲 RSS 降至 **10.52 MiB**；Linux 摆脱宿主机 OpenSSL 依赖；6 个平台 100% 确定性可复现构建。
- **代价 / 边界**：发版二进制触发 `panic` 时直接硬件中止、无 panic 文案与行号（排障依赖本地稳定版复现或日志）；无 UPnP 时极少数依赖路由器 UPnP 映射的 NAT 退回 Relay 中继；`-Oz` 重编 `std` 让 64 并发 SSE 扇出微增约 1 ms。
- **何时重新评估**：若 `build-std` 在稳定版转正，立即把 `release.yml` 切回稳定版；若线上高频出现无法复现的崩溃需 panic 栈，可去掉 `panic=immediate-abort`；仅当未来出现持续跑满单核 CPU 的本地计算瓶颈且能跨平台自动化验证 profile 时，再重新评估 PGO。
