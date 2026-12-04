# ADR-0007: 双面本地信任边界（无 Token 本机 Socket + 纯内存 TCP Bearer + 进程内自省）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`8473a72`（TCP Bearer + Unix Socket 双监听）→ `b75f601`（固定 `0700` Socket 路径）→ `5fb8377`（`node.mygo.request` 进程内直调）→ `1da5691` / `b857242` / `4c4c8be`（`/_runtime` 与 Windows 用户级命名管道）
- **相关位置**：`src/main.rs`、`src/socket.rs`、`src/api.rs`、`src/codemode/io.rs`、`src/service/windows.rs`、`AGENTS.md`（规则 11）

## 背景与问题

MyGo Harness 手握 `proc.exec` 与全机文件/网络权限，本质上等同于本机高权限执行面。它既要让本机 CLI（`mygo exec` / `status` / `webui` / `update`）、浏览器 WebUI 和沙箱内脚本方便调用自身 HTTP API，又要坚决防止任意网页/本地恶意脚本顺手打 `127.0.0.1` 提权执行命令，或从磁盘/日志/脚本环境变量里偷走鉴权凭据。

## 决策

把访问入口拆成**三条边界截然不同的路由面**，各自匹配最低成本且不可绕过的操作系统或进程信任边界：

1. **TCP 监听面：强制纯内存临时 Bearer Token**：默认只监听 `127.0.0.1:26946..27045`，未显式配置 Token 时每次启动在内存自动生成随机 Bearer Token，**严禁落盘、严禁写入日志**；所有业务路由均用恒定时间比对（`subtle::ConstantTimeEq`）校验单一 `Authorization: Bearer` 头（拒绝多头）；`/docs` 与 `/openapi.json` 仅对回环地址免 Token 放行，非回环直接 `404`。WebUI 经 `#token=...` 打开后立即 `history.replaceState` 抹掉地址栏，验证 `200` 后才写入 `localStorage`。
2. **本机 IPC 面（Unix Socket / Windows 命名管道）：依托 OS 用户隔离免 Token**：Unix 下固定挂在 `0700`、属主校验严格的 `mygo-<uid>/mygo.sock`（文件权限 `0600`），并独占暴露 `no-store` 的 `/_runtime`（返回 `{ pid, listen, token }`）；Windows 下由仅限当前用户 ACL 的命名管道提供同等运行时发现。本机 CLI 与 `mygo webui` 无需把密钥落到配置文件即可安全鉴权。
3. **沙箱自省面（`node.mygo.request`）：进程内免 Token 直调路由**：QuickJS 脚本调自身或远端节点的 `n.mygo.request(...)` 时，直接通过缓存的 Axum 内部 `Router`（`tower::ServiceExt::oneshot`，或远端经已鉴权的 `mygo/cap/1` QUIC 通道）在进程内派发，既免去 TCP 环回开销，也**绝不把 HTTP Bearer Token 暴露给 JS 沙箱或环境变量**。

## 放弃的方案与原因

- **回环 `127.0.0.1` 免鉴权**：任何浏览器页面、本地低权限进程或 DNS Rebinding 攻击都能直接调用 `/sessions` 驱动 `proc.exec` 实现本机任意代码执行。
- **把自动生成的 Bearer Token 写进 `~/.mygo/token` 文件或启动日志**：一旦日志被收集、贴入报错或备份同步，等同明文泄漏全机控制权；违背 `AGENTS.md` 规则 11。
- **把 Bearer Token 塞进沙箱环境变量让脚本用 `http.request` 调 `127.0.0.1`**：模型打印 `env` 或回显错误体时极易将 Token 漏进对话历史并上传给第三方上游模型。

## 后果与推翻条件

- **收益**：本机 CLI 零配置即用、浏览器访问受纯内存 Token 保护、模型脚本可畅通自省 `/openapi.json` 且物理上接触不到 HTTP 凭据。
- **代价 / 边界**：进程重启后自动生成的临时 Token 会变化（跨重启固定凭据需运维显式传入环境变量/参数）；Windows 无 Unix Socket 业务全路由，CLI 通过命名管道换取本机运行态信息走回环 TCP。
- **何时重新评估**：若未来引入多用户 RBAC 或公网多租户网关模式，应在现有单机本机边界之外另行设计独立的外部身份与会话令牌体系，不得放宽本机默认安全面。
