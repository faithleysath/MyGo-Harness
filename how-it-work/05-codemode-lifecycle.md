# 05 · Codemode 下篇：前后台分流、原地等信、实时透视与租期恢复

[第 4 篇](04-codemode-sandbox.md)搭好了安全隔离的 QuickJS 车间。可紧接着就会撞上第二道更棘手的坎：

**在 [第 1 篇](01-agent-loop.md) 的循环规矩里，一个 `step` 必须等所有派出去的工具都交齐结果才能收尾进下一轮；可一旦脚本跑起耗时好几分钟甚至半小时的编译、安装或监控，死等就把整场会话卡死了。要是先放行转去后台，模型手头没别的活时怎么忍住不去起新脚本瞎轮询？怀疑命令卡在后台了怎么隔窗偷看进度？会话早就睡进 `idle` 了谁来重新点火？脚本写死循环霸占工人又怎么收场？**

顺着这几个问题从底往上拆，两把外层工具、沙箱内 `task.*` 编排原语、前后台分流、门外双信箱、原地等信与透视窗、限时租期和暂停恢复就能全串成一条线。

---

## 两把外层工具、沙箱内 `task.*` 与三只 HTTP 遥控器

按最小完备原语原则，模型外层每轮能调用的工具一共只有 **`codemode`** 和 **`codemode_wait`** 两把（定义在 [src/tools.rs](../src/tools.rs)）。主动转后台、列出任务、隔窗偷看进度、续租和掐停本质上都是可组合的操作，因此全部收进沙箱里的 **`task.*`** 命名空间——模型写一段 `codemode` 脚本就能把服务起好探活就绪后再转后台，或顺手批量巡检清理一批后台任务，不用在外层工具列表里堆多余开关和专职遥控器（其中 `detach`、`kill` 和 `renew` 在 `trigger_code` 探针里禁用）；面向 WebUI 与运维控制端，HTTP API 则另提供三只任务遥控器：

| 入口 | 归属 | 作用 | 参数 / 约束亮点 |
| :--- | :--- | :--- | :--- |
| **`codemode`** | 模型工具 | 启动一段异步 JS 脚本 | `code` 必填（<= 256 KiB），可选 `label`（<= 256 B）；一律前台起步，90 秒自动转后台 |
| **`codemode_wait`** | 模型工具 | 在当前 `step` 原地等动静，或派一次性探针赛跑 | 传 `{}` 纯等信/等任务；可选 `trigger_code`（<= 256 KiB） |
| **`task.detach(value?)`** | 沙箱原语 | 提前把当前任务转后台并立即交付可选载荷给当前回合 | 可选 `value`（支持文本/JSON/内容块，文本上限 **256 KiB**）；已转后台后无参幂等返 `already_detached: true`，带值转走限流事件通道；`trigger_code` 禁用 |
| **`task.list()`** | 沙箱原语 | 列出本会话仍在跑（含正在停止）的任务 | 无参数，按原调用 `id` 升序直接返回裸数组 `[...]`，与 `task.status` 共享 **100ms** 节流 |
| **`task.status(id)`** | 沙箱原语 | 查单个任务的实时透视快照或已完工摘要 | 必填 29 字符 `cm_<26位小写 Crockford Base32 后缀>`；普通脚本开启去重与折叠，`trigger_code` 拿完整快照 |
| **`task.renew(id, durationSeconds)`** | 沙箱原语 | 把另一条活任务剩余租期从现在起重置为指定秒数 | 必填 `id` 和 `durationSeconds`（**1 到 86400 秒**）；**禁止续租自身**，免受 100ms 查询节流，`trigger_code` 禁用 |
| **`task.kill(id)`** | 沙箱原语 | 停掉任务及其受管进程组 | 免受 100ms 查询节流，`trigger_code` 禁用；停他任务最多原地等 **3 秒**遗言，停自身立刻返回 `stopping` |
| `GET /sessions/{sid}/tasks` | HTTP API | 拉取本会话活跃任务列表（远端 Runner 占有时自动经 `mygo/exec/1` 转发） | 默认 `?include_output=false` 返回轻量元数据；传 `?include_output=true` 附带完整实时文本尾部 |
| `GET /sessions/{sid}/tasks/{tid}` | HTTP API | 拉取单个活跃或已完工任务的完整详情（按占有权转发） | 绕过指纹去重与门外折叠，总是返回完整状态与尾部预览 |
| `DELETE /sessions/{sid}/tasks/{tid}` | HTTP API | 人工从页面点 Stop 掐断指定任务（按占有权转发） | 等同触发停止（超时标 `expired`，否则 `killed`），立即返回 `stopping` |

每个脚本开跑时，都会从它那笔 `function_call` 在 `items` 表里的 TypeID 主键 `origin`（形如 `itm_<26位后缀>`）直接换前缀命名，任务编号就是 **`cm_<26位后缀>`**。为了同时护住机器内存与调度通道，系统采用**“后台配额 + 前台应急预留”**的双轨容量控制（所有名额统一通过 `VmSlot` 占住，直到工人线程把进程组彻底清场才摘掉）：

- **后台硬上限**：全进程最多同时存在 **256 个**、单个会话最多 **32 个**任务（`MAX_TASKS` / `MAX_SESSION_TASKS`）。
- **前台应急预留（+16 全局 / +2 单会话）**：所有 `codemode` 调用与 `codemode_wait` 带的 `trigger_code` 探针都从前台应急配额起步（放宽至全进程 **272 个**、单会话 **34 个**）。**这道预留只防一件事**：既然 `task.list` 和 `task.kill` 都在 `codemode` 沙箱里跑，万一某个会话把 32 个后台工位全塞满死循环任务，模型仍能拿到应急工位进沙箱查账清理，绝不会把自己锁死在门外；等脚本主动调 `task.detach` 或前台跑到 90 秒自动转后台时，都会回头复核 **256 / 32** 纯后台上限——主动 `detach` 塞不下直接抛错不强杀脚本，90 秒自动转后台塞不下则按 `"task capacity reached"` 停止并走前台交卷，绝不把应急名额变成后台偷渡口。

---

## 快活当场结清，慢活打欠条转后台

车间跑起来后，第一件事是跟当前 `step` 对账。模型发起一次 `codemode` 之后，在**怎么交还 `function_call_output`** 这一步一分为二（[src/codemode/mod.rs](../src/codemode/mod.rs)）：

- **快活走前台**：每次 `codemode` 都先在前台跑起来，在当前 `step` 里等等看。只要 **90 秒**（`FRONT_WAIT`）内跑完，最终输出直接写进配对的 `function_call_output`（此时 `codemode_call_item_id` 留空 `NULL`），当前 `step` 拿着完整答卷直接进下一轮，跟普通同步工具一模一样（若合并纯文本超过 **256 KiB**，不再标 `failed`，而是返回 **`status: "output_too_large"`**，在 `message` 中明确告知脚本已成功执行、切勿重跑副作用，并仅附带头尾各 **2 KiB** 预览供模型看清结构后再按需筛选；若成功却既无返回值也无日志输出，自动附上 `hint` 提醒使用 `return` 或 `console.log`）。
- **慢活打欠条转后台**：只要满足“脚本内主动调用 **`await task.detach(value?)`**（例如启动常驻服务并探活就绪后，把端口等就绪信息随收据立即交回当前回合，同时脚本继续在后台保活）”或者“前台等满 **90 秒**还没交卷（且当前会话没收到硬暂停、进程没在关闭、后台配额 256/32 未满）”，程序就不再让当前 `step` 干陪着了——当场先写一张**后台收据**顶上 `function_call_output` 的坑位（若 `task.detach` 传入了 `value`，会把物化后的内容块一并附在收据之后立即送回当前回合；收据同时提醒模型 `cm_<26位后缀>` 已转后台，可以先干别的独立工作，要等结果就传 `{}` 调 `codemode_wait`），并在这条结果行上盖一个特殊印章：**`codemode_call_item_id = "itm_<26位后缀>"`**。如果脚本在 90 秒自动转后台之后才调用 `task.detach(value)`，无参调用会幂等返回 `already_detached: true`，带值调用则自动复用 `session.emit` 的令牌桶与队列上限发成一条 `message` 事件，既不丢数据也不绕过限流。

**`function_call_output` 上的 `codemode_call_item_id` 只管一件事：区分这笔工具结果交的是“最终答卷”，还是只打了张“后台欠条”。** 前台结清时它是 `NULL`；转后台打欠条时它指回原调用 `itm_<26位后缀>`。省掉这个印章，后面收到迟到结果或者崩溃重启翻账本时，光看见“已经有了一条 `function_call_output`”，程序根本分不清这单活是早就办完了，还是只打过欠条、还欠着真正的完工答卷！

既然每个 `function_call` 唯一的 `function_call_output` 坑位已经被欠条占住了，退居后台的任务再想跟模型说话，就不能回头篡改旧收据，而是往 `items` 流水账里新记一种条目，叫 **`codemode_event`**（[schema.sql](../schema.sql)）。每笔事件用 `codemode_call_item_id` 指回原调用，带着递增序号 `sequence`（`1, 2, 3…`）入账，一共只记三类事：

1. **`message`**：脚本中途调 `session.emit(...)` 主动报信（单次文本上限 **256 KiB**）。为防死循环刷爆信箱，带了双重背压限流：单任务一个**令牌桶**（初始和上限 **8 个**令牌，每秒回充 **1 个**，且事务 `COMMIT` 成功才扣令牌），同时整场会话门外排队未读的 `message` **最多 128 条**（核验队列计数时顺着 `pending_inputs_by_kind` 与局部索引 `codemode_messages` 精准定位，无需扫描整表载荷 JSON）。
2. **`lease_warning`**：租期快到时的催单提醒。
3. **`completed`**：后台任务彻底收工（`succeeded` / `failed` / `expired` / `killed` / `interrupted`）交回的最终答卷，带上任务总耗时 **`duration_ms`**；合并纯文本超过 **256 KiB** 时按头 **64 KiB** + 尾 **`192 KiB - 128 B`** 自动保留首尾摘要并标注省略字节数；事务写入配合部分索引 `codemode_completed` 保证每个任务最多只写一笔 `completed`。

> 注意一条状态边界：转入后台前如果任务正巧触发过提醒或发过消息，流水账允许提前写事件；但一旦任务已经以**前台**方式结清交付，或者已经写过 `completed`，账本层（`ledger::event`）就会坚决禁止再写入任何新事件。

---

## 同一个门外信箱，两处分叉：`pending_inputs` 与自动 `wake`

后台任务塞进来的 `codemode_event` 怎么送进模型视野？拿它跟 [第 1 篇](01-agent-loop.md) 里的用户消息 `user_message` 放一起比对最清楚——**它俩前半截走同一条道，到后半截分叉。**

**共通的前半截**：
- 都不去打断半路正在流式输出的 `step`，而是老老实实落进 `items` 流水账，只要带着 `notify = true` 就随 `on_item_inserted` 登记进门外信箱 **`pending_inputs`** 等着；
- 等当前 `step` 收尾开下一轮时，由 `take_pending` 从 `pending_inputs` 按 `items.id` 发生先后一视同仁地追加进 `context_nodes` DAG 与 **`active_context`** 上下文（并把已收项从 `pending_inputs` 摘掉）；
- 在 [第 3 篇](03-catalog-media-and-billing.md) 的 `media::wire::model_input`（[src/media/wire.rs](../src/media/wire.rs)）里，`codemode_event` 会在内容数组开头自动插一块身份牌（`"Codemode <event> event from cm_<26位后缀> (sequence N)."`），然后包装成一条 `role: "user"` 消息喂给模型。

**从哪一步开始分叉？分叉在两处：**

1. **第一处分叉在“会话睡着时点不点火”与“多节点任务占位”**：
   - **自动唤醒与克制边界**：用户消息“投信”与“点火”是分开的，停在 `idle` 时须手动调 `PUT /sessions/{sid}/run` 才开工；可后台脚本半夜跑完交卷时模型早就睡进 `idle` 了，只要新落盘的 `codemode_event` 带着 `notify = true`（且进程未关闭、没有活动 Worker），宿主就会先登记 `pending_wakes` 占位并自动调 **`app.wake(sid)`**（[src/agent.rs](../src/agent.rs)）拉起下一轮。不过 `wake` 比手动 `/run` 克制得多：若会话正停在 `paused`（人工暂停或上次报错），事件只安静进队排队、绝不越权替用户解开暂停；若原本停在 `idle` 却在唤醒时发现所选模型已被归档，则会把会话切到 `paused` 并写明原因，免得事件卡死在 `idle` 里。
   - **多节点后台任务占位**：在集群模式下，**只要本机还有未收尾的后台任务或正处于 `pending_wakes` 唤醒交接中，哪怕 `sessions.status` 已经退回 `idle`，`PresenceState` 照样算本机“正占有此会话”**——连通网里会一直挂着这台机器的 `runner_node_id`，不准别的节点并发抢跑或删会话（返 `409 Conflict`），直到任务全退光或被停掉才清零；同样，`wake` 自己也会先核对 `remote_owner`，绝不越权抢跑同伴已接手的会话。
2. **第二处分叉在“门外未读的信怎么作废”**：用户消息靠 `withdrawal` 撤回（摘出 `pending_inputs`），过期租期提醒靠下面要讲的 `invalidated_warnings` 作废表摘除并同步作废。

---

## 原地等信与探针赛跑：`codemode_wait`

后台收据里明明劝了模型“没事就先交卷等自动唤醒”，可实战里还是会撞上一堵墙：大模型在训练里把“不调工具纯说话”等同于“向用户最终交卷”。后台脚本还在装依赖，模型手头又没别的代码好写，它不敢直接回复用户，就会一轮又一轮反复新起 `codemode` 去 `ps` / `sleep` 查日志——白烧几十轮上下文和算力。

**`codemode_wait` 给的就是一个“不用交卷结束回合、就在当前 `step` 里原地等动静”的挡位。** 工具不收超时参数，内部兜底最长等 **60 分钟（3600 秒）**。

拿它跟前面“前台 `codemode` 默认等 90 秒”并排对比：
- **前半截完全共通**：都是在当前 `step` 里先扣住一条 `function_call_output` 不交账。只要它还没交账，整个 Agent 循环（`run_loop`）就稳稳停在当前 `step` 原地不动；会话状态照旧维持 `running`——**根本不需要给 `sessions.status` 硬造第五个 `waiting` 状态**，因为等待期间用户插话照样在门外排队、点暂停照样能停、崩溃重启照样按未完工具收残局，所有转移规矩跟 `running` 严丝合缝！
- **它真正分叉在“进门查什么”和“什么信号能叫醒它”**（[src/codemode/mod.rs](../src/codemode/mod.rs)）：

```
进入 Wait::poll（在 SQLite 记账线程上原子判定，严格按以下优先级）：
  1. 收到硬暂停？         ──▶ 直接结束不写输出（交给 publish_tools 补中断）
  2. 收到软暂停或停机中？   ──▶ 立刻回 interrupted ("session pausing")
  3. 门外信箱已有信？       ──▶ 0 毫秒立刻返回 woke（按实际积压区分 task_event / user_message / pending_input）
  4. 核对本会话活跃任务     ──▶ 刚才还有任务现在全退光了？返回 woke (no_active_tasks)
     （含同一步刚派的兄弟） ──▶ 一开始就空车间且没带探针？当场报 error ("no active codemode tasks")
  5. 等满 60 分钟兜底？     ──▶ 返回 timeout（附 active_tasks 数）
  6. 探针脚本跑完出结果了？  ──▶ 返回 woke / output_too_large ("trigger") 或 error ("trigger_failed")
  7. 以上全无               ──▶ 挂上唤醒弦进入监听（若带 trigger_code 则拉起探针赛跑）
```

这里面藏着三个非常精妙的设计：

1. **先看信箱再数任务，还认同一步的“兄弟”**：假如模型思考这几百毫秒里，后台任务刚好跑完并把 `completed` 塞进了门外信箱，如果先数在跑任务就会误报“没有活跃任务”；先看 `pending_reason`，就能 **0 毫秒当场唤醒**并指出该收哪种信，下一轮立刻喂进上下文！而要是模型在同一轮里并排同时调了 `codemode(...)` 和 `codemode_wait({})`，SQLite 里的 `ledger::starting_sibling` 会查出同一 `llm_call_id` 下还有刚落盘、尚未交收据的兄弟 `codemode` 调用，同样算作“有活跃任务”，绝不会因并发派发次序撞车误报空车间。
2. **一根唤醒弦盯所有动静**：记账员在内存的 `wake_sequences` 里按需给正在等的会话拉一根单调递增的 `watch` 序号（没人等时自动清理回收）。纯传 `{}` 时只监听这根弦，**完全不占 QuickJS 工人线程**；只要用户投信、后台报信、任务启停或发生暂停，记账员顺手拨动这根弦，等待器立刻醒来重跑上面 1~6 步。
3. **一次性探针 `trigger_code`**：当用户想在空车间等外部状态，或者等某个后台命令日志里出现 `"READY"` / `"ERR"` 时，可以传一段 `trigger_code`。它和普通任务一样占一个 `VmSlot` 在 QuickJS 里跑（占用前台应急配额 272 / 34），但有四点严格区别：
   - **没有 `Store::tasks` 登记**（`task.list()` 看不见、不能续租、不收租期提醒、崩溃重启也绝不恢复重跑）；
   - **禁止调 `session.emit`、`task.detach`、`task.kill` 与 `task.renew`**，且 `task.id === null`；在探针内调 `task.status(id)` 会绕过指纹去重与门外折叠，直接拿到最新全量尾部用于条件判断；
   - **它是一次性脚本而不是周期回调**：自己写 `while` + `await sleep(500)` 轮询，只要 `return` 任何值（包括 `null` / `undefined`）或脚本跑到底就立刻算唤醒（合并不超过 256 KiB 纯文本返回，超限时与前台 `codemode` 保持一致，返回 `status: "output_too_large"`、`reason: "trigger"` 并附头尾各 2 KiB 预览）；
   - **只准做无副作用检查**：一旦等待期间门外进信、原来在跑的任务全退光、收到软暂停或到 60 分钟，1~5 步优先级高于第 6 步，等待器会立刻拉闸取消探针、等它把自己的子进程组收干净，然后**直接丢弃探针输出**。

---

## 车间透视窗 `LiveState` 与防刷屏机关

等后台脚本半天没回音，模型心里犯嘀咕：是不是卡死在哪个 `apt install` 或者编译卡住了？

光看 `task.list()` 只能知道“还在跑”，光看 `console.log` 也会扑空——因为脚本一旦停在 `await node.proc.exec(...)` 等子进程退出，JS 代码根本还没往下走到打印那一行，`console` 里一个字都没有。

因为 [第 4 篇](04-codemode-sandbox.md) 里把 `node.fs` / `node.proc` / `node.http` / `node.mcp` / `node.mygo` 都接进了统一的节点句柄，就算模型把多台机器混在同一个脚本里跑，**每条正在跑的子进程和 MCP 调用都会带上一个 `node` 目标节点标签**（[src/codemode/live.rs](../src/codemode/live.rs)）：

- **`console` 环形尾部**：攒着最新 **256 KiB** 日志，支持 `console.clear()` 推进 `console_epoch`。如果日志绕圈截断了，输出文本前会先跳过开头的 0~3 个 UTF-8 续字节（`b & 0xc0 == 0x80`），防止半截汉字乱码；
- **`CommandGuard` 子进程透视**：每启动一个 `node.proc.exec`，RAII 守卫立刻在 `LiveState` 挂牌，只记目标 **`node`**、可执行程序名 **`program`**、**`cwd`** 与 **`started_at`**（**刻意不记录命令行参数**，防止参数里夹带私钥、密码或 Token 在状态快照里泄密）。每次从管道读到新字节，都会**先于 1 MiB 首尾保留上限**实时抄送一份到各 **64 KiB** 的 `stdout`/`stderr` 环形尾部里；若是远端节点执行，远端还会沿 `mygo/cap/1` QUIC 双向流实时推送 `CommandProgress` 帧到当前执行节点刷新尾部。命令一退出，不管成功还是超时必定摘牌并累加 `completed_commands`。
- **`McpGuard` 阶段透视**：调 `node.mcp.*` 时只记目标 **`node`**、操作名、服务器名、可选工具名（截断至 256B）、耗时及当前阶段（`looking_up` -> `connecting` -> `discovering` / `requesting`；远端调用同样经 `McpPhase` 帧实时同步）——**刻意不记参数、URI 和游标**，防监控快照把敏感凭据泄漏出去。

为了防止模型拿着 `task.status(id)` 反复瞎轮询把上下文填满，普通 `codemode` 脚本里的 `task.status(id)` 藏了两招**防刷屏机关**（而 `trigger_code` 探针以及 HTTP 的 `GET /sessions/{sid}/tasks?include_output=true`、`GET /sessions/{sid}/tasks/{tid}` 会绕过这两招，总是返回最新完整快照）：

1. **状态指纹去重（`ProgressFingerprint`）**：每次在普通脚本调 `task.status(id)`，程序会对比这次的指纹（含 `stopping`/`background`/`deadline`、`console_epoch` 与总字节数、`completed_commands`、在跑命令各自的 `stdout`/`stderr` 字节数，外加 **`last_mcp_id` 与运行中 MCP 调用阶段**专门捕捉两次轮询间隙的 MCP 动态）。要是跟上一次一模一样，快照会故意**省略 `console.output` 和在跑命令的 `stdout`/`stderr` 大段正文**，并贴上 `"unchanged_since_last_status": true` 劝它改用 `codemode_wait`。
2. **门外完工信折叠（`fold_queued`）**：要是后台任务刚刚跑完摘牌、`completed` 完工信正躺在门外队列里还没被收进上下文，这时候在普通脚本调 `task.status(id)` 不会把长达几十 KB 的答卷原文再塞一遍结果，而是只读头块、把报错截断至 **512 字节**，返回 `delivery: "queued"` 提醒“下个 `step` 门外信就送到了”；只有前台结清或已消费进上下文的完工任务，才吐出最多 **64 KiB** 的正文预览和附件数量统计。

---

## 限时工位、续命催单与“三秒等遗言”

允许脚本常驻后台，就必须防它写个死循环永远赖在车间里。所以每个 `codemode` 任务出生自带 **2 小时（7200 秒）** 租期（[src/codemode/mod.rs](../src/codemode/mod.rs)）：

- **双档催单提醒**：看门协程的 `tick()` 盯着到期表，离到期只剩 **1 小时（3600s）** 和 **15 分钟（900s）** 时各往门外投一封 `lease_warning`（带着触发的 `threshold_seconds`）叫醒模型：
  - 模型觉得还需要跑，就在 `codemode` 里调 **`task.renew(id, durationSeconds)`** 把**另一条**活任务的剩余租期从当下重置成 **1 秒到 24 小时（86400s）**（系统自动按新剩余时长重新计算下一个提醒档位；**故意禁止自己给自己续命**，免得失控循环脚本顺手无限续租霸占工位）；
  - 不需要了就调 **`task.kill(id)`** 掐掉；
  - 置之不理，到点就自动按 `expired` 断电。
- **门外作废表 `invalidated_warnings`**：如果剩 1 小时的提醒刚排进门外信箱、模型还没来得及读，任务自己跑完了或者模型刚续过命，下一轮把过期的“快到期了”喂给模型只会干扰判断。但流水账只增不删、进过上下文的更不能改——所以程序单设了 **`invalidated_warnings`** 表（[schema.sql](../schema.sql)）。**它只管把“还在门外 `pending_inputs` 里、没进过上下文的 `lease_warning`”标成作废。** 任务一续租、一结清或重启，门外未读提醒就写进这张表（带 `(origin_node_id, origin_seq)` 随 `SessionSync` 同步扩散）并从 `pending_inputs` 摘掉，`pending` 视图自动不再出现它，就像绕过被 `withdrawal` 撤回的用户消息一样。

**`task.kill(id)` 里也藏着两个照顾脚本调用习惯的机关（“三秒等遗言”与防自锁）**：
- **自停直接放行**：如果脚本传了自己的 `task.id` 调用 `task.kill(task.id)`，拉下取消闸门后**直接返回 `{"id": ..., "status": "stopping"}`** 而不傻等 3 秒——否则自己等自己退出只会白白卡死；
- **停别的任务时原地最多等 3 秒（`KILL_WAIT`）**：
  - **3 秒到了子进程还在收尾**：先返回 `{"id": ..., "status": "stopping"}` 解放调用脚本；等后面真退干净了，监督协程再按正常后台路数补发一封 `notify = true` 的 `completed` 事件叫模型收尸。
  - **3 秒内痛快退干净了**：`task.kill` 直接把任务最终状态视图（含遗言和报错）塞进返回值当场带回！但如果这个被停的任务之前已经转过后台、留过欠条，流水账上欠条必须配一笔 `completed` 才算平账（否则崩溃恢复会误以为没完工！）。于是程序照样写一笔 `completed` 事件，但把里面的 **`notify` 标成 `false`**：只平账留底（也让 `task.status` 能查到），**不进 `pending_inputs` 队列、不进上下文、也不再唤醒模型**。省掉 `notify` 这个开关，模型刚在 `task.kill` 返回值里看过一遍遗言，下一轮又会收到一封一模一样的完工信。

---

## 拼回老积木：暂停、优雅退出与崩溃恢复

把整套 `codemode` 任务生命周期接回 [第 1 篇](01-agent-loop.md) 的积木里，所有边界都能严丝合缝对上账：

1. **软暂停**：只拦下一步不打断当前 `step`。正在等的前台 `codemode` 照旧等（满 90 秒照样打欠条转后台），后台任务更完全不受打扰（即使途中报信也只进队列排队，绝不唤醒 `paused` 会话）。但 **`codemode_wait` 一听到软暂停立刻收工**返回 `"session pausing"`；若挂着 `trigger_code` 探针，先拉闸等它把子进程清净、丢弃输出再交账。
2. **硬暂停**：一边掐断模型流，一边把该会话名下全部前后台任务统一按 `killed` 拉闸，同时 `can_detach` 锁死，**绝不让刚好踩到 90 秒线的前台任务趁乱转后台**。前台 `codemode` 与 `codemode_wait` 当场松手让 `run_loop` 由 `publish_tools(..., recovering=true)` 补上 `"Execution interrupted; result unknown."` 停进 `paused`；等虚拟机在后台慢吞吞把子进程组拆干净回来交差时，`complete()` 检查 `original_pending` 发现原调用早被结清了，就安静摘牌退出，绝不写重账。
3. **优雅退出**：第一步前 5 秒给活动会话发软暂停（正卡在 `codemode_wait` 的会话立刻脱身），同时**先把所有后台 `codemode` 任务按 `interrupted` 停掉**（前台脚本留 5 秒看能不能跟着当前 `step` 收完尾）；如果哪个原本睡在 `idle` 的会话因为断了后台任务受影响，顺手把它标成 `paused`（`"background task interrupted by shutdown"`）留痕；5 秒还没退完切第二步，剩下的前台任务和会话全部按硬暂停掐断再等 5 秒。
4. **崩溃恢复（`ledger::recover`）**：强杀或断电重启后，内存里的所有车间和进程全没了，启动事务 `Db::open` 会**直接原地运行 `codemode::ledger::recover(&tx)`** 收三摊残局。恢复时严格按 **`origin_node_id == local_node_id`** 过滤，只认本机节点写出的记录、绝不误伤集群其他节点仍在跑的任务；每一笔作废、补充事件和会话状态更新都会自带有序 HLC `status_ts` 或因果 `origin_seq` 并标脏，连回集群后靠半格律 CRDT 自动安全合流（详见 [第 1 篇](01-agent-loop.md)）：
   - **第一摊**：把全库所有本机产出、门外未读的 `lease_warning` 全塞进 `invalidated_warnings` 作废——因为本机重启后没有哪个租期还活着；
   - **第二摊**：顺着 `codemode_receipts` 索引找出所有本机打过后台欠条（`codemode_call_item_id IS NOT NULL`）却还没等来 `completed` 事件的任务，挨个补写一笔 `"Daemon restarted; result unknown."`（`status: "interrupted"`）的 `completed` 事件，并把对应会话标成 `paused`——跟普通工具一样，绝不擅自重跑可能已产生的副作用；
   - **第三摊**：万一崩溃刚好卡在“后台事件刚写库提交，但 `app.wake` 还没来得及把 `idle` 会话拉起来”的那一微秒，就把这些门外压着未读 `codemode_event` 却仍停在 `idle` 的会话也统一标成 `paused`（`"daemon restarted with pending codemode events"`），等你下次点 `/run` 接手，绝不让事件沉底装死。

---

**上一篇**：[04 · Codemode 上篇：最小完备原语、独立车间与宿主能力](04-codemode-sandbox.md) · **返回目录**：[总览](README.md) · **下一篇**：[06 · 外部工具扩展：MCP 协议、双传输与 OAuth 2.1](06-mcp-and-oauth.md)
