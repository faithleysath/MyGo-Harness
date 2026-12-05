# ADR-0017: macOS 最小 `MyGo Harness.app` 壳、本机自签持久化与守护进程代理 TCC

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`bbce84a`（`MyGo.app` 壳、本机自签与 CLI/WebUI 权限向导）→ `67cd2a7`（系统设置「退出并重新打开」自恢复与拖拽引导）
- **相关位置**：`src/macos.rs`、`src/macos/{bundle,signing,permissions,cli}.rs`、`src/install.rs`、`src/service/launchd.rs`、`src/update.rs`、`src/system.rs`、`scripts/install.sh`、`web/src/settings/GeneralTab.tsx`

## 背景与问题

无人值守运行在 macOS（特别是 Sequoia 15 / Tahoe 26）上的 AI Agent 经常需要完全磁盘访问、辅助功能、自动化（AppleEvents）、本地网络、录屏、开发者工具与 App 管理等 TCC 权限。然而早期 macOS 安装形态为 `~/.local/bin/mygo` 裸 Mach-O 二进制 + 链接器临时签名（`ad-hoc`），存在四个底层痛点：① 临时签名的 Designated Requirement 绑定文件 `CDHash`，每次 `mygo update` 替换二进制后已授权限都会静默失效；② 无 `.app` 壳与 `Info.plist`（缺少固定 `CFBundleIdentifier` 与 `NS*UsageDescription`），导致用户级 `LaunchAgent` 在 Apple TN3179 下无法正常弹出本地网络授权、在系统设置里也难以拖拽添加；③ 在终端进程内直接申请 TCC 会因 Responsible Process 机制误将权限挂到 Terminal App 而非后台 `launchd` 守护进程；④ 付费 Apple Developer ID 证书需绑定云端 CI 密钥且有年费成本。

## 决策

1. **云端发版与本机装壳/重签解耦**：GitHub Actions 保持原有 6 平台瘦身发版流程与 ~3 MiB ULMO `.dmg` 裸二进制包，不引入云端签名私钥；macOS 本机 `mygo install` 与 `mygo update` 在校验 `BLAKE3SUMS` 后，将二进制装入极简 `~/Applications/MyGo Harness.app`（`--system` 为 `/Applications/MyGo Harness.app`），内置约 1 KiB `Info.plist`（固定 `CFBundleIdentifier=io.mygo.daemon`、`CFBundleName=MyGo Harness`、`LSUIElement=true` 隐藏 Dock 图标及必要隐私文案）与 30 KiB macOS 圆角图标 `Contents/Resources/AppIcon.icns`，保留 `~/.local/bin/mygo` 为指向包内二进制的软链接，并经 APFS `RENAME_SWAP` 原子换壳。`launchd` plist 指向包内二进制并声明 `AssociatedBundleIdentifiers`。
2. **本机免费自签持久化（`MyGo Local Signing`）**：用户级 `mygo install`（包括 `install.sh`）、`mygo permissions` 与 WebUI `POST /system/permissions/setup-signing` 均用系统自带 LibreSSL 与 `/usr/bin/security` 幂等创建/复用登录钥匙串里的 10 年 Code Signing 证书（`certificate leaf = H"<cert-hash>"`），导入时授权 `/usr/bin/codesign` 以便后续静默重签；若桌面确认不可用，`install` 降级 `ad-hoc` 并提示，而 `update` 对已证书签名的 `MyGo Harness.app` 严守“签不过即中止、绝不静默降级”底线。
3. **守护进程内 `dlopen` 代理 TCC 与 App 双击自启动**：CLI（经 Unix Socket）与 WebUI（经 Bearer HTTP）统一委托用户级 `mygo daemon` 在 `spawn_blocking` 中执行权限探测与触发，确保 TCC 归属到 `MyGo Harness.app`；系统框架通过 `dlopen`/`dlsym` 按需加载（零新增 crate、不增启动链接库与空闲 RSS），并对 `AEDeterminePermissionToAutomateTarget` 施加并发有界超时与按 Bundle ID 去重以防卡死 App 阻塞轮询；当用户双击 `MyGo Harness.app` 或系统设置「退出并重新打开」以无参/`-psn_` 且 `ppid == 1` 拉起应用时，自动确保用户级 `launchd` 服务已安装并启动，随后打开已登录的本地 WebUI。

## 放弃的方案与原因

- **保持裸二进制 + 链接期 `-sectcreate __TEXT __info_plist` + `ad-hoc`**：无法解决每次 `mygo update` 因 `CDHash` 变化导致权限失效的问题，且 macOS 15/26 下裸程序在本地网络（TN3179）和系统设置拖拽选定体验上显著弱于 `.app` 包。
- **在终端 CLI 进程内直接调用 TCC API**：macOS 归属链会将权限批给 Terminal / iTerm2，无人值守 `launchd` 服务仍无权限。
- **把权限签名接口限制为仅 CLI、不对 WebUI 开放**：违背远程管理一键闭环诉求；现有 TCP 路由已有纯内存 Bearer Token 保护（[ADR-0007](0007-dual-surface-local-trust-boundary.md)），私钥留在 macOS 登录钥匙串、临时文件 `0600` 覆零销毁且不入日志。
- **引入 `objc2`/`core-foundation` 等 Rust 绑定 crate 静态链接图形框架**：会增大构建体积并抬高常驻链接库与冷启动成本，违背 [ADR-0015](0015-lean-dependencies-hand-rolled-protocols-and-static-contracts.md)。

## 后果与推翻条件

- **收益**：零付费证书、零 CI 密钥与零构建体积膨胀下，实现 macOS 权限跨版本升级持久保留、原生 `.app` 拖拽授权、单命令 `mygo permissions` 与 WebUI 全流程闭环，且彻底修复点「退出并重新打开」导致后台服务停摆的问题。
- **代价 / 边界**：首次建证需在 Mac 桌面确认一次钥匙串信任；本机自签证书随机器独立存在且私钥位于当前用户登录钥匙串；macOS 15+ 录屏定期复审与新目标 App 首次自动化弹窗属于系统强制策略，无法绕过；`--system` 的 root `LaunchDaemon` 无图形会话，不支持 GUI 权限弹窗。
- **何时重新评估**：若未来项目配备长期 Apple Developer ID 与公证流水线，可在 CI 直接对发行 `.app` 签名公证，`mygo install`/`update` 自动识别并沿用官方签名，免去首次本机自签步骤。
