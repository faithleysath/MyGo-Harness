# ADR-0019: 单跳远程节点 WebUI 与 API 视角反代（目标节点自供前端 + 仅外层路由防多跳）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`b214a37`（单跳反代路由、静态引导壳与前端自识别视角）
- **相关位置**：`src/webui.rs`、`src/api.rs`、`src/cluster/api.rs`、`src/cluster/cap.rs`、`web/src/api.ts`、`web/src/appStore.ts`、`web/src/Sidebar.tsx`、`web/src/main.tsx`、`web/src/settings/ClusterTab.tsx`

## 背景与问题

MyGo 集群已支持在本地 WebUI 里跨节点运行会话与调用远端工具，但针对某台无头远端服务器的**节点专属配置与本机视角观测**（修改节点名/DDNS、查该节点的 NAT/同步游标、配置更新通道并一键触发远端自更新、准备新 Admin 副章，或核验受限节点看到的数据视图）此前仍需要通过 SSH 端口转发打开远端 WebUI 或手工敲命令行。同时，若由宿主节点用自己版本的前端去驱动不同版本的远端后端，升级错峰期间极易出现前后端字段/接口漂移。

## 决策

1. **复用 `mygo/cap/1` 零协议升级，且反代路由严守单跳边界**：
   - 在宿主节点 A 仅于**外层鉴权路由**（TCP 位于 `authorize_tcp` 之后，Unix Socket 直通）挂载 `ANY /nodes/{node_id}/api/{*rest}`，**绝不挂载进 `internal_router`**——从结构上彻底杜绝 `A -> B -> C` 多跳链式代理绕过 C 节点 ACL（守住 [ADR-0012](0012-one-hop-presence-and-offline-dag-branching.md) 的 1-hop 信任边界）。
   - 底层复用现有 `CapReq::HttpStream { method: "mygo.request", stream_response: true }`（小体直发、>64 KiB 流式上传、SSE 与 50 MiB 附件零缓冲流式回传），零 ALPN / 线协议变更；双边实时校验 `mygo_api` ACL 及目标机 `--cap-deny`/`--worker-mode` 天花板，并在 `GET /cluster` 的 `ClusterPeerView` 上提供派生字段 `can_proxy_api`。
   - 代理层显式拦截 `/cluster/root/*`（返 `403`，避免 24 词 Root 助记词经宿主内存转发——Root 操作在任意节点本地均可发起）、`/nodes/*`、`/_runtime` 与本机自代理（`400`）；去程剥离 `Authorization`/`Cookie`/`Host` 防宿主 Token 泄露，回程将上游异常 `401` 统一重映射为 `502` 防伪造登出。
2. **极简静态引导页 + 目标节点自供配套前端**：
   - 宿主外层暴露免 Token 的 `GET /nodes/{node_id}` 与 `GET /nodes/{node_id}/`，仅返回 ~1.5 KB 本机静态引导页（鉴权前绝不触发任何远端 QUIC 流量，守住 [ADR-0007](0007-dual-surface-local-trust-boundary.md)）。
   - 目标节点的 `internal_router` 额外暴露 `/ui/app.js` 与 `/ui/app.css` 两份内嵌静态资源；引导页读取宿主 `localStorage.mygo_token` 携带 `Authorization: Bearer` 请求 `/nodes/{node_id}/api/ui/app.{css,js}`（原样透传 `gzip` 与强 `ETag`/`304`），拿到目标节点自己版本的完整前端后以 `<style>` + `Blob` ESM 模块启动。
   - 前端通过 `location.pathname` 自动识别本机视图（`/`）或被反代视图（`/nodes/{node_id}/`），业务请求与重启探活自动切换 `API_BASE`，而顶部远程视角条与侧栏切换器始终直连宿主 A 的 `/cluster`（目标离线/退群/失权时随时一键切回 `/`），并按 `node_id` 隔离会话/模型 `localStorage` 键以支持多标签页并排查看。

## 放弃的方案与原因

- **由宿主 A 自己的前端直接切 API 前缀驱动远端 B**：升级错峰时极易出现 A 前端与 B 后端契约失配，且前端需维护复杂的热清空 `appStore`/SSE/草稿防串台状态机；远端更新重启后也无法自动加载 B 的新版前端。
- **使用 Cookie 鉴权直接反代 `/nodes/{B}/` 原始页面**：违背 [ADR-0007](0007-dual-surface-local-trust-boundary.md) 纯内存 Bearer Token 无 Cookie 边界，引入 CSRF 风险。
- **用无 `allow-same-origin` 的 `sandbox` iframe 做同源隔离**：`null` Origin 会导致 `localStorage` 全部抛 `SecurityError`，且必须对鉴权代理接口开放危险的 `Access-Control-Allow-Origin: null` 预检，得不偿失。

## 后果与推翻条件

- **收益**：彻底消除跨节点前后端版本漂移；免 SSH 转发即可在本地浏览器全权管理任意开启 `mygo_api` 的集群节点（含一键远端自更新并自动刷新出目标新版前端）；多标签页并排查看天然零状态串台。
- **代价 / 边界**：目标节点的 `app.js` 在宿主浏览器同源下运行，理论上可读取宿主 `localStorage.mygo_token`，因此打开远程节点 WebUI 等同于信任该目标节点二进制（与默认仅对受信任 `Admin`/`Member` 开放 `mygo_api` 的安全模型一致，界面明示勿对不可信节点开放 `mygo_api`）。
- **何时重新评估**：若未来演进为多租户网关或需要把不完全受信任节点的前端安全嵌入主控台，再考虑为每个被代理节点分配独立子域名 Origin（如 `<node_id>.localhost`）搭配作用域受限的短期代理 Token。
