# ADR-0008: 最小完备原语——外层仅暴露 `codemode` 与 `codemode_wait`

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`c1b2311`（写入最小完备原语铁律）→ `e1bac3a`（从 6 把外层工具实际坍缩为 2 把，把 `task.*` 与 `session.emit` 下沉沙箱）
- **相关位置**：`src/tools.rs`、`src/codemode/`、`AGENTS.md`（规则 9）

## 背景与问题

早期版本除了 `codemode` 与 `codemode_wait` 外，还曾在外层暴露过 `codemode_task_list`、`codemode_task_status`、`codemode_task_kill`、`codemode_task_renew` 等多把管理类工具。随着集群节点与 MCP 扩展引入，若继续按场景平铺 `read_file`、`bash`、`git`、`mcp_*` 和各类任务遥控器，工具表会迅速膨胀到数十上百项：每轮白烧大量 Prompt Token、破坏多协议前缀缓存稳定性，而且每做一次循环、筛选或并发编排都要多绕一轮 LLM 往返。

## 决策

坚持**最小完备原语原则**（`e1bac3a` 定型）：模型可见的外层工具只保留正交的两把——执行受管异步 JS 的 **`codemode`** 与原地零轮询等动静的 **`codemode_wait`**。

- 所有跨节点宿主能力（`fs`、`http`、`proc.exec`、`mcp`、`mygo.request`）统一收归沙箱内冻结的 `cluster.node(target)` 命名空间；
- 所有可组合的会话与任务管控（`session.emit`、`task.detach`、`task.list`、`task.status`、`task.kill`、`task.renew`）全部下沉至沙箱内命名空间（同时用前台应急配额 `+16/+2` 确保后台工位塞满时模型仍能进沙箱清理）；
- `bash`、`ssh`、`git`、`curl`、`python` 等外部能力统一经 `proc.exec` 组合调用，**禁止**为已有原语可可靠组合的操作新增模型可见外层工具或包装层。

## 放弃的方案与原因

- **按场景平铺 `read_file` / `edit_file` / `bash` / `git` / `mcp_*` 等一堆独立外层工具**：工具 Schema 动辄数万字节，拖低 Prompt Cache 命中率、增加模型选错工具概率，且跨步数据拼装必须反复折返上游大模型。
- **保留外层 `codemode_task_*` 遥控工具**：在 `e1bac3a` 实测发现，把 `task.*` 放进沙箱反而更强——模型一段脚本就能“启动服务→探活→`task.detach` 交付端口”或批量清理多条任务，同时把外层工具表压缩到极限。
- **把 `codemode_wait` 也合并进 `codemode`（让脚本自己 `sleep` 轮询）**：会长期占住 JS 工人线程和 I/O 槽位，且无法在门外有新消息或后台完工时 0 毫秒唤醒，属于明确的正交能力缺口，因此保留为第二把外层原语。

## 后果与推翻条件

- **收益**：外层工具定义极小且跨会话、跨节点、跨 MCP 增删始终恒定（与 [ADR-0006](0006-stateless-replay-prompt-cache-and-integer-utc-billing.md) 提示词缓存优先形成绝配）；单次工具调用即可并发编排多节点 I/O 并在本地 JS 内过滤大输出。
- **代价 / 边界**：要求上游模型具备基本的 JavaScript 编写能力；宿主必须在 QuickJS 沙箱边界上做好严格隔离与资源配额（见 [ADR-0009](0009-per-job-isolated-quickjs-runtime.md)、[ADR-0010](0010-codemode-handoff-wakeup-chord-and-process-lifeline.md)）。
- **何时重新评估**：仅当出现现有原语无法可靠组合、或组合无法满足正确性/安全/性能硬需求的新能力缺口时，方可按 `AGENTS.md` 规则 4 与规则 9 走前置审批扩充原语。
