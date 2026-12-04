# ADR-0004: 静态内嵌 `openapi.json`（放弃运行时生成与盲目 gzip）

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`src/docs.rs`、`src/openapi.json`、`src/tools.rs`

## 背景与问题

MyGo Harness 提供 `/openapi.json` 与 `/docs`（Scalar 页面），同时在 `codemode` 提示词里明确引导模型通过 `n.mygo.request('/openapi.json')` 查阅全部路由与 Schema。历史上（2026-11-23）曾用 `utoipa` + `utoipa-axum` 在运行时构建 OpenAPI 文档，先在 `efb3ed4` 改为首次请求懒生成以省启动内存，3 小时后又在 `7eaccb9` 彻底移除 `utoipa` 改为静态内嵌 `src/openapi.json`。

## 决策

1. 将去缩进的 `src/openapi.json`（约 124 KiB）通过 `include_bytes!("openapi.json")` **静态直接内嵌**，在 HTTP 路由变更时同步维护（见 `AGENTS.md` 规则 12）。
2. `/openapi.json` **不采用无条件返回 pre-gzip** 的做法，保持原生 `application/json` 字节直出。

## 放弃的方案与原因

- **回归 `utoipa` 运行时生成**：几十个路由与上百个结构体的 `#[utoipa::path]` / `#[derive(ToSchema)]` 宏会生成远大于 124 KiB 的 Rust 建表机器码，反而显著推高二进制体积；同时运行时构建还要额外分配堆内存与耗时，体积和内存双输。
- **像 WebUI 一样直接内嵌 `openapi.json.gz` 并固定返 `Content-Encoding: gzip`**：WebUI 资源只面向浏览器，而 `/openapi.json` 会被 `codemode` 经 `n.mygo.request('/openapi.json')` 进程内直调以及用户 `curl` 直接消费，它们不会自动解压 gzip。若为此引入 gzip 解压库做按需解压，新增代码（约 25–35 KiB）会吃掉近三分之一收益，最终净省仅 70–80 KiB（总体积约 1%），且发版产物（macOS ULMO DMG / Linux & Windows UPX）本身已把这段 JSON 压到约 22 KiB。

## 后果与推翻条件

- **收益**：零运行时内存分配、零额外依赖，浏览器、进程内 `codemode` 与裸 `curl` 行为一致。
- **代价 / 边界**：变更 HTTP 接口时需人工或工具同步更新 `src/openapi.json`，无法仅靠 Rust 类型宏自动同步。
- **何时重新评估**：若未来项目本就因其他硬需求引入了 gzip 解压依赖，且磁盘未压缩体积成为硬约束，可顺手改为 `.gz` 存盘 + 按 `Accept-Encoding` 透明返回。
