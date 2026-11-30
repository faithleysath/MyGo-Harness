<div align="center">
  <img src="assets/logo.svg" alt="MyGO Harness Logo" width="84" height="84" />
  <h1>MyGO Harness</h1>
  <p>
    <strong>极简单二进制 Rust 常驻 AI Agent 框架 · 内嵌 WebUI、QuickJS 代码车间与零配置 P2P 私有集群</strong>
  </p>
  <p>
    <a href="https://github.com/faithleysath/mygo-harness/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/faithleysath/mygo-harness/ci.yml?branch=main&style=flat&label=CI" alt="CI" /></a>
    <a href="https://github.com/faithleysath/mygo-harness/releases"><img src="https://img.shields.io/github/v/release/faithleysath/mygo-harness?include_prereleases&style=flat&color=4d6bfe" alt="Release" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue?style=flat" alt="License" /></a>
    <img src="https://img.shields.io/badge/rust-1.100.0-orange?style=flat&logo=rust&logoColor=white" alt="Rust 1.100.0" />
    <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Linux%20%7C%20Windows-lightgrey?style=flat" alt="Platforms" />
  </p>
  <p>
    <a href="README.md">English</a> · <strong>简体中文</strong>
    &nbsp;&nbsp;|&nbsp;&nbsp;
    <a href="#快速上手">快速上手</a> · <a href="#核心亮点">核心亮点</a> · <a href="#命令行速查">命令行</a> · <a href="#工作原理文档how-mygo-harness-works">架构原理</a>
  </p>
</div>

---

**MyGO Harness** 是一个用 Rust 编写的极简常驻 Agent 运行框架——零 Node、Python 或 Docker 依赖，单进程开箱即自带内嵌 WebUI、交互式 OpenAPI 文档、SQLite 只增账本与 QuickJS 工具沙箱。多台机器（Mac、家里 NAS、云上 VPS）用邀请码组群后，能自动通过 `iroh` QUIC 同步状态、跨节点流式传文件并调度能力；在网页里发一句话，关掉浏览器它仍在后台持续干活。

## 核心亮点

- **单二进制与极低开销**：纯 Rust 单进程 + 约 60 KB gzip 嵌入的零膨胀 Preact 前端，毫秒级冷启动、极低空载内存，自带 `/docs` 交互式 API 文档。
- **极简 2-Tool `codemode` 代码车间**：外层只向模型暴露 `codemode` 与 `codemode_wait` 两把工具，让模型用一段异步 JS 编排多步文件、进程、HTTP 与 MCP 调用（支持跨节点流式读写），只返回提炼结果，大幅减少来回对话的 Token 消耗。
- **零配置 P2P 私有集群**：单机开机即服务，输入邀请码通过 `iroh` QUIC 无缝组群；基于半格律 CRDT 与上下文 DAG 无冲突同步状态，无主从、无选民，实现控制面与执行面分离。
- **三大主流协议 & 可视化定价**：原生支持 **OpenAI Responses**、**OpenAI Chat Completions** 与 **Anthropic Messages**；在线对接 [`models.dev`](https://models.dev/) 常用供应商预设与定价、一键拉取远端模型列表、可视化价格表编辑与整数纳美元精确计费。
- **完整 MCP 扩展**：同时支持 `stdio` 与 `streamable-http` 双传输及 OAuth 2.1，支持集群共享与节点私有配置。

---

## 快速上手

### macOS / Linux（一行安装）

```sh
curl -fsSL https://raw.githubusercontent.com/faithleysath/mygo-harness/main/install.sh | sh
```

脚本会自动识别平台与架构、校验下载完整性、安装 `mygo` 并注册启动开机自启服务。装完后日常维护完全不再需要脚本：

```sh
mygo service status   # 查看当前 WebUI 监听地址与一次性 Bearer Token
mygo update           # 自动校验 BLAKE3 摘要并原地更新（运行中服务自动重启）
mygo uninstall        # 一并卸载后台服务与可执行文件
```

### Windows（双击即用）

从 [GitHub Releases](https://github.com/faithleysath/mygo-harness/releases) 下载 `mygo-x86_64-pc-windows-msvc.exe` 并**直接双击**：

- 首次双击会自动完成用户级安装、写入 `PATH`、创建快捷方式、启动后台服务，并**自动免密登录打开 WebUI**；
- 之后通过右下角系统托盘菜单随时查看服务状态、启停服务、一键更新或打开 WebUI；在 PowerShell / 终端中也支持完整的 `mygo` CLI。

### 临时试跑（不装系统服务）

```sh
mygo daemon               # 后台运行（当前目录生成 mygo.sqlite3 与 ./mygo.log）
mygo daemon --foreground  # 前台运行，日志直接输出到 stderr
```

默认监听 `127.0.0.1:26946`（端口被占自动顺延）。打开网页进入 **设置 → 模型与供应商**，选择预设供应商填入 API Key 并一键拉取模型即可开聊；回环地址下访问 `http://127.0.0.1:26946/docs` 可直接浏览交互式 API 文档。

---

## 命令行速查

| 命令 | 说明 |
| --- | --- |
| `mygo daemon [OPTIONS]` | 启动 HTTP/SSE 服务（`--foreground`、`--listen <IP:PORT>`、`--token <TOKEN>`、`--js-threads <N>`、`--cluster-local`、`--cluster-bind <IP:PORT>`，Unix 支持 `--unix-socket` / `--no-unix-socket`） |
| `mygo install [--system]` | 安装可执行文件（默认当前用户级） |
| `mygo uninstall [--system]` | 注销服务并卸载可执行文件 |
| `mygo service [--system] <ACTION>` | 服务维护：`install`、`start`、`stop`、`status`、`restart`、`logs [-n 行数] [-f]`、`uninstall` |
| `mygo update [--system]` | 检查更新、强制校验 `BLAKE3SUMS`、原地原子升级并重启运行中的服务（支持 `--channel stable\|prerelease`、`--source <仓库或镜像地址>`） |

---

## 工作原理文档（How MyGO Harness Works）

想深入了解内部状态机、单线程 SQLite 合批记账、QuickJS 原语、MCP OAuth 与无冲突集群设计，请从 [架构文档总览](how-it-work/README.md) 开始读（共 9 篇，由浅入深）：

1. [01 · 核心抽象与 Agent 循环](how-it-work/01-agent-loop.md)
2. [02 · 底层底座：单记账员、合批落盘、流式读写与防重](how-it-work/02-storage-and-concurrency.md)
3. [03 · 模型目录、多模态附件与精确计费](how-it-work/03-catalog-media-and-billing.md)
4. [04 · Codemode 上篇：最小完备原语、独立车间与宿主能力](how-it-work/04-codemode-sandbox.md)
5. [05 · Codemode 下篇：前后台分流、原地等信、实时透视与租期恢复](how-it-work/05-codemode-lifecycle.md)
6. [06 · 外部工具扩展：MCP 协议、双传输与 OAuth 2.1](how-it-work/06-mcp-and-oauth.md)
7. [07 · 实时流、HTTP API、内置文档与 WebUI](how-it-work/07-realtime-api-and-webui.md)
8. [08 · 私有集群：无冲突同步与连通图 Gossip 协作](how-it-work/08-cluster-sync-and-execution.md)
9. [09 · 部署运维与瘦身发布](how-it-work/09-deployment-testing-and-tooling.md)

## 技术栈与许可证

- **核心框架**：Rust 1.100.0（`axum`、`reqwest`、`rquickjs`、`rusqlite`）
- **私有 P2P 集群**：`iroh` QUIC（`mygo/{cluster,exec,cap,join}/1`）、半格律 CRDT、上下文 DAG、BLAKE3
- **内嵌前端**：零膨胀 Preact + TypeScript
- **许可证**：[MIT](LICENSE)
