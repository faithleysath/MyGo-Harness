# ADR-0009: 最小完备原语——外层仅暴露 `codemode` 与 `codemode_wait`

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`src/tools.rs`、`src/codemode/`、`AGENTS.md`（规则 9）

## 背景与问题

传统 Agent 框架常把文件读写、搜索、Shell、Git、HTTP、MCP 工具全部平铺为几十上百个顶层 Function Calling 工具。工具表一膨胀，每步请求都要消耗大量 Prompt Token、削弱前缀缓存命中率、增加模型选错工具的概率，而且多步串联必须每步折返大模型，延迟与花费成倍放大。

## 决策

坚持**最小完备原语原则**：模型可见的外层工具只保留两把——执行受管异步 JS 的 **`codemode`** 与原地零轮询等后台消息的 **`codemode_wait`**。

- 所有跨节点宿主能力（`fs`、`http`、`proc.exec`、`mcp`、`mygo.request`）统一收归沙箱内冻结的 `cluster.node(target)` 命名空间；会话事件与任务管控收归 `session` 与 `task`。
- `bash`、`ssh`、`git`、`curl`、`python` 等外部能力统一经 `proc.exec` 组合调用，**禁止**为已有原语可可靠组合的操作新增模型可见外层工具或包装层。

## 放弃的方案与原因

- **按场景拆出 `read_file` / `edit_file` / `bash` / `git` / `mcp_*` 等一堆独立外层工具**：工具 Schema 动辄数万字节，破坏多协议 Prompt 缓存稳定性，且每做一次循环或条件判断都要多绕一轮 LLM 往返。
- **把 `codemode_wait` 也合并进 `codemode`（让脚本自己 `sleep` 轮询）**：会导致脚本长时间占住 JS 工人线程和 I/O 槽位，且无法在外部消息或后台任务完成时瞬间唤醒，形成明确的能力缺口，因此保留 `codemode_wait` 作为正交的第二原语。

## 后果与推翻条件

- **收益**：外层工具定义极小且跨会话恒定（Anthropic / OpenAI 提示词缓存命中率极高），一次工具调用即可在沙箱内并发编排多节点 I/O 与本地数据处理。
- **代价 / 边界**：要求上游模型具备基本的 JavaScript 编写能力；宿主必须在 QuickJS 沙箱边界上做好严格资源配额（内存/栈/CPU/I/O 槽位/输出截断）。
- **何时重新评估**：仅当出现现有原语无法可靠组合、或组合无法满足正确性/安全/性能硬需求的新能力缺口时，方可按 `AGENTS.md` 规则 4 与规则 9 走前置审批扩充原语。
