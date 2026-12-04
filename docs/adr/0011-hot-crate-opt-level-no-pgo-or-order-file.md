# ADR-0011: 热点 crate 局部 `opt-level = 3`，拒绝 PGO 与 Order-File

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`Cargo.toml`、`scripts/release.py`、`.github/workflows/release.yml`

## 背景与问题

项目全局采用 `opt-level = "z"` + `lto = "fat"` + `codegen-units = 1` 严控体积，但这会抑制热点循环展开与向量化。进一步压榨 CPU 性能时，常见有三条路线：① 全局改 `-O2`/`-O3`；② 在发版流水线引入 PGO（Profile-Guided Optimization）和链接器 Order-File（符号按启动顺序重排）；③ 仅对少量已证实的纯 CPU 热点 crate 局部开 `opt-level = 3`。

## 决策

全局保持 `opt-level = "z"`，仅在 `Cargo.toml` 中对 **6 个体积小、纯 CPU 密集且经实测受益的依赖 crate** 开启 `[profile.release.package.<name>] opt-level = 3`：`base64`、`blake3`、`memchr`、`noq-proto`、`postcard`、`serde_json`。**明确不引入 PGO 与 Order-File 优化。**

## 放弃的方案与原因

- **全局改 `opt-level = 2` 或 `3`**：会把全部冷路径（CLI、错误处理、配置解析、不常触发的集群管理逻辑）一并展开，实测会让体积膨胀 1–2 MiB，而写入与网络 I/O 路径几乎无收益。
- **引入 PGO（插桩编译 → 跑训练负载 → 合并 `.profdata` → 二次 LTO 重编）**：
  - 本项目面向 6 个跨 OS/架构发版目标（Linux/macOS/Windows × x86_64/ARM64），PGO 要求在每个目标平台上真实执行代表性训练负载（无法靠简单交叉编译复用），会把 CI 发版耗时翻倍并引入复杂的样本漂移与工具链脆弱性；
  - 当前核心路径已由 WAL I/O、网络往返与 QuickJS 边界主导，PGO 带来的边际 CPU 增益远不足以抵消 6 平台发版复杂度。
- **引入 Order-File（如 macOS `ld -order_file` / ELF 热点段重排）**：
  - 核心价值是把短生命周期 CLI/App 的启动页错误（page fault）压缩进连续内存页；
  - MyGo 是长驻守护进程，当前冷启动到 HTTP 就绪仅 **10.1 ms**、空闲 RSS 仅 **10.5 MiB**；而 Order-File 强绑平台链接器、每次改代码或升编译器都极易过时失效，维护成本高、实际体感几乎为零。

## 后果与推翻条件

- **收益**：6 个热点 crate 开 `-O3` 叠加 `postcard` 仅增约 111 KiB，配合 ADR-0008 最终二进制仍净降 867 KiB；`codemode_encode_into`、`deep_pruned` 与大块同步稳定提速，且本地与 6 个 CI 目标开箱 100% 确定性复现。
- **代价 / 边界**：放弃了 PGO/Order-File 在纯 CPU 微基准上可能额外榨出的个位数百分比收益。
- **何时重新评估**：仅当未来出现持续跑满单核 CPU 的本地计算瓶颈、且能在不破坏跨平台发版确定性的前提下自动化生成与验证 profile 时，再重新评估 PGO。
