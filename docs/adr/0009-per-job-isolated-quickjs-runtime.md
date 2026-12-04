# ADR-0009: 每次调用独立创建 QuickJS 沙盒（拒绝上下文池化复用）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`b6b2dac`（独立 QuickJS VM）→ `7520b50`（惰性预编译字节码缓存）
- **相关位置**：`src/codemode/vm.rs`、`how-it-work/04-codemode-sandbox.md`

## 背景与问题

每次模型执行 `codemode` 脚本（或 `codemode_wait` 的 `trigger_code` 探针）时，都需要提供一个支持 `async/await`、Web 标准全局（`TextEncoder`/`URL`/`atob`）与冻结宿主命名空间的 JavaScript 运行环境。若把 QuickJS 实例池化复用，可以省下每次创建/销毁 `AsyncRuntime` 与 `AsyncContext` 的固定开销；但不同会话、不同任务之间也因此共享同一块 JS 堆与内建原型链。

## 决策

坚持**单次任务独立 `AsyncRuntime` + `AsyncContext`**：每次调用都新建运行时（配 **96 MiB** 内存上限、**256 KiB** 栈上限、**64** 微任务轮转与 **30 秒**连续同步 CPU 中断看门狗），装载进程内一次编译、只读共享的预编译字节码（`Scripts::get()`），执行完毕立即整块销毁。

## 放弃的方案与原因

- **热池复用 `AsyncRuntime` / `AsyncContext`（跑完清全局对象 + GC）**：JavaScript 可挂载隐蔽状态的角落极多（`Object.prototype`、`Array.prototype`、`Promise` 钩子、全局 `Symbol`、闭包与内置对象属性），一旦清理漏掉任何一处，上一个脚本留下的污染或敏感数据就会泄漏给下一个会话，安全与正确性风险远大于收益。
- **每次从 JS 源码重新解析引导脚本**：虽然隔离性等价，但会重复支付词法/语法编译成本；进程启动后首次惰性编译为 QuickJS 字节码缓存（`7520b50`）已消除这部分浪费。

## 后果与推翻条件

- **收益**：100% 内存级物理隔离，绝无跨会话/跨任务状态串味；配合预编译字节码与 `WAL + synchronous=NORMAL`，实测 `codemode_short_single` 端到端仅 **0.66 ms**，相比大模型数秒级推理几乎可忽略。
- **代价 / 边界**：每次调用仍有几百微秒的运行时构建与销毁固定开销。
- **何时重新评估**：仅当未来出现每秒数千次极短脚本调用、且 QuickJS 进程级/快照级只读零拷贝克隆被上游原生支持并证明无状态泄漏风险时，才考虑评估快照克隆复用。
