# ADR-0008: 统一 `rustls-ring`、关 `portmapper` 与 Nightly `build-std` 发版

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`Cargo.toml`、`src/main.rs`、`scripts/release.py`、`.github/workflows/ci.yml`、`.github/workflows/release.yml`

## 背景与问题

引入 `iroh` 集群后，依赖树出现三块明显体积冗余：① `Cargo.toml` 给 `reqwest` 开的是早年遗留的 `native-tls`，而 `iroh` 又给同一个 `reqwest` 拉进了 `rustls` + `ring` + `rustls-platform-verifier`，导致二进制里同时焊入两套 TLS 栈且 Linux 额外依赖 `libssl.so`；② `iroh` 显式开启的 `portmapper` 拖入了约 427 KiB 的 UPnP/IGD 代码；③ 稳定版预编译 `std` 仍保留了偏速度优化、完整 panic 文本与调用位置串。

## 决策

1. **统一单一 TLS 栈**：`reqwest` 切为 `rustls-no-provider`（复用 `iroh` 的 `rustls` + `ring` + `rustls-platform-verifier` 系统证书库），彻底移除 `native-tls` 及 Linux `libssl-dev` 依赖；在 `main()` 入口显式调用 `rustls::crypto::ring::default_provider().install_default()`，确保 `mygo update`/`exec` 等不启 `iroh` 的纯 CLI 命令也能正常走 HTTPS。
2. **关闭 `iroh` 的 `portmapper` 特性**：保留 UDP 直接打洞与 Relay 加密中继，移除家用路由器 UPnP/NAT-PMP 映射栈。
3. **CI 守稳定版、发版走固定 Nightly `build-std`**：日常开发与 `ci.yml` 保持稳定版 `1.100.0`；`scripts/release.py --build-std` 与 `release.yml` 锁定已验证的 Nightly 日期（含 `rust-src`），开启 `-Z build-std=std,panic_abort`、`-Z panic-immediate-abort`（`panic = "immediate-abort"`）、`-Z location-detail=none` 与 macOS/Linux `-C force-unwind-tables=no`。

## 放弃的方案与原因

- **全员切 Nightly 作为日常开发工具链**：破坏稳定版 `--locked` 的省心开发体验，不必要地放大日常编译成本。
- **macOS 二进制强行套 UPX 加壳**：破坏 macOS 签名与合法执行体验，且加壳无法共享只读代码页、反而推高运行期 RSS（macOS 改用原生二进制直接打 ULMO 压缩 `.dmg`）。

## 后果与推翻条件

- **收益**：macOS arm64 单二进制从 **7.17 MiB 降至 6.32 MiB（-867 KiB / -11.8%）**，打包 `.dmg` 仅 **3.02 MiB**；空闲 RSS 从 12.56 MiB 降至 **11.59 MiB**（本机实测 **10.52 MiB**）；Linux 不再受宿主机 OpenSSL 版本牵连。
- **代价 / 边界**：发版二进制触发 `panic` 时会直接硬件中止、无 panic 文案与行号（排障依赖本地稳定版复现或日志）；缺少 UPnP 时，极少数“UDP 打洞失败但路由器恰好开 UPnP”的 NAT 环境会退回 Relay 中继；`std` 按 `-Oz` 重编让 64 并发 SSE 扇出微增约 1 ms。
- **何时重新评估**：若线上频繁出现无法复现的发版二进制崩溃需采集 panic 栈，可移除 `panic=immediate-abort`；若未来 `build-std` 在稳定版转正，立即把 `release.yml` 切回稳定版。
