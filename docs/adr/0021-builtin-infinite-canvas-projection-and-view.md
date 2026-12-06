# ADR-0021: 内置无限画布视图（纯 Rust 图投影 + 零三方库 Preact 画布）

- **状态**：Accepted
- **日期**：2026-12-06
- **演进节点**：`1114662`（内置无限画布 v1）、`aa989c2`（画布 v2 检查点与 Trigger 事件源卡片）
- **相关位置**：`src/graph.rs`、`web/src/Canvas.tsx`、`web/src/App.tsx`、`web/src/Timeline.tsx`

## 背景与问题

随着原生多父上下文图（[ADR-0020](0020-multi-parent-context-graph-and-agent-profiles.md)）落地，纯线性聊天列表已无法直观呈现“一处多分支对比”“双支合流排主父”“挂载静态提示词/图片块”“检查点前后折叠区间”以及“受管外部事件源/定时触发器连线”。同时，若直接引入 `ReactFlow`/`Cytoscape`/`tldraw` 等重量级画布框架，会把 WebUI 体积瞬间膨胀数百 KB 甚至数 MB，违背 [ADR-0015](0015-lean-dependencies-hand-rolled-protocols-and-static-contracts.md) 的单依赖极致轻量红线；若把画布做成外部 JS 扩展，则既丧失首屏集成体验，又会引入跨 iframe 状态同步开销。

## 决策

1. **会话级内置视图，与「对话｜轨迹｜上下文」并列为第 4 Tab**：
   - 每个会话自带一块专属无限画布（`Chat | Canvas | Trace | Context` 四视图同源切换），操作的是同一份 `context_nodes` / `context_edges` / `node_layout` 账本，而非另起一套“全局白板项目”抽象。
2. **Rust 后端承担图聚合与投影（`GET /sessions/{sid}/graph`）**：
   - 后端将底层细粒度 `items` 按逻辑对话回合（Turn Group）聚合为轻量卡片摘要，连同 `system_block`、`content_block`、`checkpoint`（标注折叠祖先区间 vs 活跃尾巴）、受管服务/Cron `triggers` 虚拟触发器卡片以及边集与布局坐标一次性输出；点开某张回合卡时按需拉取 `GET /sessions/{sid}/graph/turns/{turn_group_id}` 复用既有 `Timeline` 详情渲染，避免全图响应塞满几十 MB 完整文本与图片。
3. **零三方画布库的 Preact 11 原生渲染（`web/src/Canvas.tsx`）**：
   - 直接以 CSS Transform（平移/缩放）+ SVG 三次贝塞尔曲线连线 + HTML 卡片节点 + 视口裁剪（Viewport Culling）实现无限画布，零新增 npm 依赖（gzip 增量仅 ~5 KB）。
   - 支持拖出连线原地分叉追问、多父连边与主父顺序重排、静态块创建与媒体上传、自动层级排版、一键切换活跃分支头、查看完整压缩摘要，以及受管事件源/定时触发器虚线连线展示；拖拽排版通过防抖批量写 `PATCH /sessions/{sid}/graph/layout`，零 `session.reset` 抖动。

## 放弃的方案与原因

- **引入 ReactFlow / xyflow / Excalidraw 等第三方画布库**：动辄增加 100–500 KB gzip 体积并引入 React 兼容层，打破单依赖 Preact 构建约束，且内置状态机难以与 MyGo 的只增 DAG 和多父主次序严丝合缝。
- **把无限画布做成外置 JS 扩展**：画布需要低延迟访问当前会话 SSE 流、媒体缓存、分支切换与 `Timeline` 回合渲染；放进隔离 `<iframe>` 会迫使每次交互都穿 RPC 桥，且失去零配置开箱即用体验。
- **使用 `<canvas>` / WebGL 绘制卡片文字**：失去浏览器原生文本选复制、代码高亮、多模态缩略图与无障碍语义，实现成本高而体验不如 DOM + SVG 混合方案。

## 后果与推翻条件

- **收益**：完整多父交互式画布仅增加 ~5 KB gzip（连同 M3 离线 Preact SDK 在内整套内嵌 WebUI 仅 ~136 KB gz）；图投影与防环完全由 Rust 单记账员把关，前后端零重复图论逻辑；布局变更跨节点 CRDT 自动同步。
- **代价 / 边界**：DOM + SVG 混合画布适合常规数十至数百回合的会话图谱（靠视口裁剪保持流畅），未针对上万节点的超大规模知识图谱做 WebGL 实例化渲染。
- **何时重新评估**：若真实工作流中单会话画布节点稳定超过 2,000 张且视口裁剪后仍出现明显帧率瓶颈，再考虑在极低缩放倍率下切换为 Canvas 2D 缩略层（LOD）。
