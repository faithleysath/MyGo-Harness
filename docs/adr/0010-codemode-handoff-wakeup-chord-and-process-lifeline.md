# ADR-0010: 90 秒前后台分流、零轮询唤醒弦与受管进程笼（含崩溃生命线）

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`b6b2dac`（90 秒后台欠条 + 进程组/`JobObject`）→ `6cd3356` / `1538de0`（`codemode_wait` + `LiveState` + `trigger_code`）→ `4869f6b`（`task.detach` + 前台 `output_too_large`）→ `af933e4`（Unix POSIX 管道崩溃生命线 `lifeline.rs` 与非交互环境净化）
- **相关位置**：`src/codemode.rs`、`src/codemode/live.rs`、`src/codemode/process.rs`、`src/codemode/lifeline.rs`、`src/codemode/windows.rs`、`how-it-work/05-codemode-lifecycle.md`

## 背景与问题

Agent 一旦拥有真正的脚本与子进程执行力，立刻撞上三类经典工程顽疾：① 编译/下载/常驻服务可能跑几十分钟，同步死等会卡死当前 `step`；② 放进后台后模型若不敢纯文本回复，就会反复起脚本 `sleep`/查日志空烧几十轮 Token；③ 脚本派出的多层子进程树（含 MCP `stdio` 子进程）在超时、取消甚至宿主 `mygo` 被 `SIGKILL`/OOM 强杀时，极易脱离控制成为残留孤儿进程。

## 决策

1. **90 秒前后台分流与“后台欠条”机制**：每次 `codemode` 一律前台起步，90 秒内完成直接交付最终 `function_call_output`（`codemode_call_item_id = NULL`）；超过 90 秒或脚本主动调 `task.detach(value?)` 时，先签发带 `codemode_call_item_id` 印章的后台收据顶住当前坑位，后续进度/催租/完工统一记为只增的 `codemode_event`（受令牌桶 + 128 队列上限背压），并在会话处于 `idle` 时由 `app.wake` 克制自动唤醒（绝不越权解开 `paused`）。前台纯文本超过 **256 KiB** 刻意返回 `status: "output_too_large"` + 头尾 2 KiB 预览（不标 `failed` 防重跑副作用，倒逼模型在 JS 内切片过滤），后台完工超限则保留头 64 KiB + 尾 192 KiB 摘要。
2. **零轮询唤醒弦与无副作用 `trigger_code` 探针**：`codemode_wait` 不新增第 5 个会话状态、而是留在 `running` 的当前 `step` 内，通过内存单调 `wake_sequences` 挂起等待（纯 `{}` 时 **0 占用** QuickJS 工人线程，有信/完工/暂停 0 毫秒唤醒，兜底 60 分钟）；需等外部状态时可选派一次性无副作用 `trigger_code` 探针赛跑（禁止 `emit`/`detach`/`kill`/`renew`，门外进信时高优抢占并丢弃探针输出）；普通 `task.status` 内置 `ProgressFingerprint` 指纹去重与脱敏 `LiveState` 透视（刻意不录命令行参数防泄密）。
3. **跨平台进程笼 + Unix POSIX 管道崩溃生命线**：所有 `proc.exec` 与 MCP `stdio` 子进程一律关进独立进程笼（Windows 原子绑定 `JobObject` + `KILL_ON_JOB_CLOSE`；Unix 进独立进程组并做非交互环境净化），并在 Unix 额外引入全进程共享的 `O_CLOEXEC` POSIX 管道生命线（`src/codemode/lifeline.rs`）——每个子进程组由极简 `/bin/sh` 哨兵作组长阻塞读管道，一旦守护进程被 `SIGKILL`/OOM 瞬间击毙，内核关闭写端触发 EOF，哨兵立即执行 `kill -s KILL 0` 连根清场（distroless 无 `/bin/sh` 时优雅降级为直连进程组）。

## 放弃的方案与原因

- **拉长同步工具超时到几十分钟，或去掉 `codemode_wait` 靠模型自行 `sleep` 轮询**：前者锁死会话与中间插话能力；后者既白烧大量上下文 Token，又长期霸占工人线程池与 I/O 槽位。
- **前台超 256 KiB 输出直接静默截断**：模型容易在不知情的情况下基于截断残片做错误判断；显式返回 `output_too_large` 并提示“已执行勿重跑”，既防重复副作用又迫使数据留在 JS 侧高效筛选。
- **仅靠常规 `Drop` / `kill(-pgid)` 清理 Unix 子进程，不设崩溃生命线**：进程正常退出时没问题，但一旦遭遇 `kill -9` 或内核 OOM Killer，Rust `Drop` 根本没机会执行，后台构建/服务器进程树会永久泄漏在宿主机上。

## 后果与推翻条件

- **收益**：短脚本毫秒级直出、长任务不堵回合、等任务零轮询零 Token 浪费、哪怕宿主遭遇 `SIGKILL`/OOM 也不留孤儿进程树。
- **代价 / 边界**：Unix 下每条活跃受管命令多一个极轻量的 `/bin/sh` 组长进程；后台任务默认 2 小时租期且禁止续租自身（防失控永生）。
- **何时重新评估**：若未来 Linux/macOS 全面提供无需哨兵进程且行为一致的内核级父死杀进程组原语（且覆盖 macOS），可替换 `lifeline.rs` 的 `/bin/sh` 哨兵实现。
