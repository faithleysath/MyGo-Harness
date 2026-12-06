<p align="center">
  <img src="assets/logo.svg" width="52" alt="MyGo Harness" />
</p>

<h1 align="center">MyGo Harness</h1>

<p align="center">
  极简单二进制 Rust 常驻 AI Agent 框架，内置 P2P 私有集群。
</p>

<p align="center">
  <a href="https://github.com/faithleysath/MyGo-Harness/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/faithleysath/MyGo-Harness/ci.yml?branch=main&label=CI" alt="CI" /></a>
  <a href="https://github.com/faithleysath/MyGo-Harness/releases"><img src="https://img.shields.io/github/v/release/faithleysath/MyGo-Harness?include_prereleases" alt="Release" /></a>
  <a href="how-it-work/README.md"><img src="https://img.shields.io/badge/架构文档-10%20篇-4d6bfe" alt="Architecture" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/faithleysath/MyGo-Harness" alt="MIT License" /></a>
</p>

<p align="center">
  <a href="README.md">English</a> · <strong>简体中文</strong> · <a href="https://github.com/faithleysath/MyGo-Harness/releases">Releases</a> · <a href="how-it-work/README.md">架构原理</a>
</p>

---

**MyGo Harness** 是一个零外部运行时依赖（无需 Node、Python 或 Docker）的单二进制 Rust 常驻 Agent 框架，开箱自带内嵌 Preact WebUI、交互式 OpenAPI 文档（`/docs`）、单记账员 SQLite 账本、QuickJS `codemode` 代码车间与全栈后量子 `iroh` QUIC 私有集群。用 24 词 Root 助记词掌控主权、配独立口令的多 Admin 副章按角色发放一次性入群券或离线工牌，把 Mac、NAS、云端 VPS 乃至零数据泄露的临时 Worker 算力机安全连成一网，关掉浏览器它仍在后台持续运转。

### 快速上手

在 **macOS**（Apple Silicon / Intel）或 **Linux**（`x86_64` / `arm64`）上一行安装并启动后台服务：

```sh
curl -fsSL https://mygo.isok.dev/install.sh | sh
```

装完后直接用 `mygo` 完成日常管理与终端执行，无需再跑安装脚本：

```sh
mygo exec "总结一下 ./README.md"  # 终端直接跑任务（支持 --json、-s 续聊、--timeout）
mygo cluster status                # 无头 SSH 服务器直接管集群（支持 ticket/join/acl/admin/root 与 --json）
mygo webui                         # 一键打开本机 WebUI 并自动登录
mygo permissions                   # (macOS) 一键完成本机自签与无人值守权限向导
mygo service status                # 查看 WebUI 地址、一次性 Bearer Token 与 P2P UDP 端口
mygo update                        # 自动校验 BLAKE3SUMS 并原地更新
mygo uninstall                     # 一并卸载后台服务与可执行文件
```

在 **Windows** 上，从 [GitHub Releases](https://github.com/faithleysath/MyGo-Harness/releases) 下载 `mygo-x86_64-pc-windows-msvc.zip`（或 `aarch64`），解压后直接双击 `mygo.exe`——内置托盘启动器会自动完成用户级安装、写入 `PATH`、启动后台服务并免密打开 WebUI。

也可以不装服务直接临时试跑（默认监听 `127.0.0.1:26946`，交互式接口文档位于 `/docs`）：

```sh
mygo daemon               # 后台运行（当前目录生成 mygo.sqlite3 与 ./mygo.log）
mygo daemon --foreground  # 前台运行，日志输出到 stderr
```

### 核心亮点

- **单二进制与极致轻量**：纯 Rust（`1.100.0`，edition 2024）构建，内嵌约 136 KB gzip 的 Preact 11 前端（含内置无限画布与零构建离线扩展 Preact SDK）及 Scalar OpenAPI 文档（`85` 路径 / `124` 操作），底层采用只增 SQLite 账本、顺手拼车合批落盘与原生多父上下文 DAG。
- **原生多父上下文图、内置无限画布与 Agent Profile**：支持任意历史回合原地分叉、多支合流（主父链优先保提示词前缀缓存 + 公共祖先去重）、自由挂载 `system_block`/`content_block`/`checkpoint` 静态与压缩节点；内置零三方画布库 **画布（Canvas）** 视图（与「对话｜轨迹｜上下文」四栏同源切换）及 Copy-on-Create **Agent Profile** 模板。
- **极简 2-Tool `codemode` 车间与 QuickJS 渐进式扩展（L1–L4）**：无论安装多少扩展，外层仍永远只给模型 `codemode` 与 `codemode_wait` 两把工具。渐进式 QuickJS 扩展统一提供 `cluster.node(target).ext.*` 节点扩展模块（受集群 `ext` 原语 ACL 管控）、零常驻内存生命周期钩子（`before_step` / `transform_context` / `on_context_overflow` / `before_settle` / `after_turn` / `on_event` / `on_cron`）与熔断降级、双轨存储（本机私有 FTS5 SQLite `ext.db` + 集群 CRDT `ext.kv`）、`pin_node` 受管外部子进程、全栈 `/ext/{id}/api|ui`（离线 Preact 11 SDK + 沙箱 `<iframe>` RPC + `?safe=1` 安全模式逃生）、后量子 `gov_events`（`ExtApprove`/`ExtRevoke`）+ BLAKE3 防篡改双轨信任，以及防沙箱自审批（`403` 硬拦）的**创造模式**；内置 4 只可一键 Fork 魔改与一键还原的官方 JS 狗粮扩展（`compaction`、`node-awareness`、`graceful-migration`、`creator-mode`）。
- **后量子私有 P2P 集群、远程视角代理与细粒度 ACL**：默认单机态零端口监听，建群或入群后按需双栈绑定 `UDP 26947` 并以 `aws-lc-rs` 统一启用 TLS 1.3 后量子混合密钥交换（`X25519MLKEM768`）；采用 24 词 BIP-39 助记词派生的 `SLH-DSA-SHA2-128s` Root 主印（永不落盘）+ 任意数量独立口令锁盒（`Argon2id + ChaCha20-Poly1305`）的 `ML-DSA-65` Admin 副章 + 纯后量子节点身份（`nod_...`），支持一次性入群券、离线工牌、只增签名治理日志（`gov_events`）硬吊销与原语级 ACL 档位（`Admin` / `Member` / `Worker` / `Observer` 叠加本机 `--cap-deny` / `--worker-mode` 硬上限）——受限 `Worker` 仅提供远端 `fs`/`proc`/`http`/`mcp` 能力，不同步会话与 API 密钥、禁止反打且掉线不阻塞主节点；支持动态域名 SRV/`A`/`AAAA`、公网地址自愈、1 跳同伴信令打洞/私有中继、半格律 CRDT 无冲突合流、本机 0-RTT 发消息秒上屏，以及免 SSH 转发的**单跳远程节点 WebUI 视角切换**（`/nodes/{node_id}/`，直接经后量子 QUIC 拉取目标节点自配套前端与接口）。
- **三大主流协议与可视化定价**：原生支持 **OpenAI Responses**（启用 `strict: true` 严格工具 schema）、**OpenAI Chat Completions** 与 **Anthropic Messages**（支持 `5m`/`1h` 提示词缓存 TTL、三断点滑动缓存与 `cache_write_1h` 独立计费）；在线对接 [`models.dev`](https://models.dev/) 供应商预设与定价、一键拉取远端模型列表、可视化价格表编辑与整数纳美元精确计费。
- **完整 MCP 与 OAuth 2.1**：支持 `stdio`（带 Unix 崩溃生命线 / Windows `JobObject` 进程树托管）与 `streamable-http` 双传输及 OAuth 2.1，支持节点私有或全群共享。
- **三平台统一 CLI**：macOS、Linux、Windows 提供一致的 `exec`、`cluster`、`webui`、`daemon`、`install`、`uninstall`、`service`、`update` 体验（Linux/macOS 支持 `--system`，三平台统一支持 `--channel stable|prerelease`、`--source`）；其中 `mygo cluster` 面向无头 SSH 服务器提供完整集群运维命令（无回显终端口令/助记词输入、裸编码串 `stdout` 管道友好与 `--json`）；macOS 额外提供最小 `MyGo Harness.app` 封装、本机自签防升级掉权与 CLI/WebUI 一键权限向导（`mygo permissions`）。

### 架构与文档

10 篇由浅入深的底层原理讲解见 [**How MyGo Harness Works**](how-it-work/README.md)：

1. [核心抽象与 Agent 循环](how-it-work/01-agent-loop.md) · [底层底座与合批流式读写](how-it-work/02-storage-and-concurrency.md) · [模型目录、附件与计费](how-it-work/03-catalog-media-and-billing.md)
2. [Codemode 沙箱与宿主能力](how-it-work/04-codemode-sandbox.md) · [前后台分流、等信与租期](how-it-work/05-codemode-lifecycle.md) · [MCP 双传输与 OAuth 2.1](how-it-work/06-mcp-and-oauth.md)
3. [实时流、API 与 WebUI](how-it-work/07-realtime-api-and-webui.md) · [私有集群同步与 1-hop 直连协作](how-it-work/08-cluster-sync-and-execution.md) · [部署运维与瘦身发布](how-it-work/09-deployment-testing-and-tooling.md)
4. [多父上下文图、内置无限画布与 QuickJS 渐进式扩展体系](how-it-work/10-canvas-and-extensions.md)

### 许可证

[MIT](LICENSE)
