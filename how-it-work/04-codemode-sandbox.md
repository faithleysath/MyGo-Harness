# 04 · Codemode 上篇：最小完备原语、独立车间与宿主能力

在很多 Agent 框架里，你会看到模型工具列表越堆越长：`read_file`、`write_file`、`edit_file`、`glob`、`grep`、`bash`、`curl`、`search_mcp_tool`……模型每看一个文件、筛一次日志、调一个接口都要往返一轮模型推理，既慢又容易被海量原始输出灌满上下文。

MyGo Harness 死守一条**最小完备原语原则**：外层只递给模型 `codemode`（执行异步 JS）和 `codemode_wait`（原地等信）两把工具，其余全部能力拆成正交可组合的基础原语放进 JavaScript 沙箱车间里。为了让“本机”和“远端机器”彻底没有特权差别，沙箱全局只放三个只读冻结命名空间外加常用 Web 工具：

- **`cluster`**（`nodes()`、`node(target)`）：发现集群节点并取出目标节点句柄，所有文件（`fs`）、命令（`proc`）、网络（`http`）、外部工具（`mcp`）与节点 API（`mygo`）调用一律收敛进 `cluster.node(target)` 返回的节点句柄（选项字段统一用 `camelCase`，如 `timeoutMs`、`followSymlinks`、`followRedirects`）；
- **`session`**（`id`、`emit(value)`）：标识当前会话，并在长任务运行期间主动投递进度消息；
- **`task`**（`id`、`detach(value?)`、`list()`、`status(id)`、`kill(id)`、`renew(id, durationSeconds)`）：在脚本内主动提前转后台，或直接列出、透视、停止、续租同会话任务；
- **计时、日志与 Web 标准全局**：`sleep`、`console`、`Date`、`TextEncoder`/`TextDecoder`、`URL`/`URLSearchParams`、`atob`/`btoa`。

模型想跨机器同时查十个文件、把节点 A 的文件流式写到节点 B、再并发调节点 C 上的 MCP 汇总结果，只要写一段 JS 脚本跑一次 `codemode`，在车间里就地筛选加工完再把干货带出来。

但这立刻撞上第一道工程难关：[第 2 篇](02-storage-and-concurrency.md)立住了“单线程异步运行时配一个独占记账员”的底座——**脚本要是写了个 `while (true) {}` 死循环，或者通过命令行生出一串孙子进程，怎么做到既不冻住主进程的所有网络会话，取消时又不留下一地孤儿进程？**

---

## 独立车间与 JS 工人线程池

因为主运行时只有一条单线程事件循环，JavaScript **绝不能**直接跑在它上面。

所以程序启动时（[src/main.rs](../src/main.rs)）会单拉一排固定数量的后台操作系统线程，命名为 `codemode-js-0`、`codemode-js-1`……线程数由 `--js-threads` 控制，默认按宿主机逻辑 CPU 核数最多开 **4 条**；每条线程配 **4 MiB** OS 栈，内部跑一个不带 I/O 和定时器驱动的裸单线程 Tokio `LocalSet`。

每次模型调 `codemode`（代码最多 **256 KiB**，可选 `label` 最多 **256 字节**；每次 `codemode_wait` 带的探针脚本同理）：

1. **负载均衡派工**：调度器从轮转起点出发，在没关闭的 JS 工人里挑当前手头在跑虚拟机数量（`active`）最少的那位（[src/codemode/vm.rs](../src/codemode/vm.rs)）。同一条线程上的多个车间靠 `LocalSet` 多路复用。
2. **现开一间干净小车间**：每个任务现场新建一套干净的 QuickJS `AsyncRuntime` 和上下文——**内存封顶 96 MiB、调用栈封顶 256 KiB**。
3. **挂紧箍咒与公平调度**：
   - 虚拟机挂着一个**中断钩子**（`set_interrupt_handler`），不仅在任务取消或进程退出时立即抢占，还对单次不归还事件循环的**连续同步 JS 执行设定 30 秒熔断上限（`SYNC_CPU_LIMIT_MS`）**，防止纯同步 `while (true) {}` 长时间冻死整条工人线程并倒吸新任务；
   - **死锁即时检出与未捕获 Rejection 追踪**：因为沙箱内所有宿主唤醒源都挂在 `scope.jobs` 上，一旦微任务队列和 `scope.jobs` 同时为空而顶层 `Promise` 仍未结算（如 `await new Promise(() => {})`），驱动循环立刻返回明确死锁报错，绝不白占 90 秒转后台再白等 2 小时；同时注册了 QuickJS `set_host_promise_rejection_tracker`，脚本结束时仍未处理的浮动 Promise Rejection（如漏写 `await`）会自动追加 `warn: Unhandled promise rejection: ...` 到控制台输出；
   - 脚本被包进 `(async () => {code\n})()` 里执行（注意末尾特意加了一行换行 `\n`，防止用户代码最后一行写了个 `//` 行注释把后面的 `}})()` 吞掉），天然支持顶层 `await` 和 `return`；
   - 驱动循环每次最多连续跑 **64 个** QuickJS 微任务就主动 `yield_now()` 让出控制权，免得同一条 JS 线程上的一个忙碌微任务循环把邻近车间饿死；
   - 挂给 JS 对象的原生回调只抓 `Weak<Resolvers>` 弱引用，彻底打断 Rust `Rc` 和 QuickJS 垃圾回收器之间的循环引用内存泄漏；
   - 一旦最外层根 `Promise` 结算，程序立刻把 `scope.accepting` 设成 `false` **然后再**去读返回值——专门防返回值对象里藏着恶作剧 `getter` 在交卷瞬间偷偷再调宿主 API 或写 `console.log`。
4. **重活外包给主运行时**：JS 工人线程自己没有网络和定时器轮子，脚本每调一次异步宿主能力（比如读写文件、发 HTTP、跑命令），VM 就通过 `JoinSet::spawn_on(..., &host.executor)` 把这个异步任务扔回主进程的 Tokio 运行时执行，等结果回来后再在 JS 线程唤醒对应的 `Promise`。
5. **沙箱引导字节码懒缓存与 Web 标准全局（`bootstrap.js`、`decoder.js`、`webapi.js`）**：QuickJS 本身不带浏览器/Node 的全局接口，因此每间新车间在跑用户代码前会依次装入三段随二进制嵌入的引导脚本（release 构建会先通过 [build.rs](../build.rs) 调 `bun` 运行 [scripts/minify-codemode.mjs](../scripts/minify-codemode.mjs) 压缩后写入 `OUT_DIR`）。为了避免每次开新车间都把三段 JS 重新词法解析编译一遍，同时不拖慢冷启动与空闲内存，[src/codemode/vm.rs](../src/codemode/vm.rs) 在**首次执行 `codemode`** 时借 `OnceLock` 一次性用 `JS_WriteObject` 把三段工厂编译成不可变 QuickJS 字节码；后续每间独立 `AsyncRuntime` 直接通过 `JS_ReadObject` + `JS_EvalFunction` 反序列化装载，兼顾完全隔离与极低启动耗时：
   - [src/codemode/decoder.js](../src/codemode/decoder.js)：带品牌校验和原型缓存的 UTF-8 `TextEncoder`/`TextDecoder`（提前锁住 `TypedArray`、`DataView`、`ArrayBuffer` 原型 getter，防脚本造假对象欺骗长度或偏移），其中 `TextEncoder.encodeInto` 走 Rust 原生直写快路径、解码按 **64 KiB** 分块推进（单次总上限 **8 MiB**），支持 `{ stream: true }` 暂存跨块劈开的合法多字节 UTF-8 前缀、自动剥离首部 BOM，并将孤立 UTF-16 代理对安全转为 `U+FFFD`；
   - [src/codemode/webapi.js](../src/codemode/webapi.js)：WHATWG 风格的 `URL`（含 `URL.canParse` 与双向联动 `url.search` 的 `url.searchParams`）、`URLSearchParams` 以及 `atob`/`btoa`（支持忽略 ASCII 空白与宽松 `=` 填充、上限 8 MiB），底层直接复用项目已有的 `reqwest::Url`、`form_urlencoded` 与 `base64` 原生解析，不增加任何第三方 Rust 依赖；
   - [src/codemode/bootstrap.js](../src/codemode/bootstrap.js)：挂载全部冻结命名空间 `cluster`、`session`、`task`、可取消 `sleep`、`console`（通过 `JSON.stringify` replacer 把各类二进制视图优雅渲染成 `Uint8Array(1024)`，不展开成上万个数字下标），并构造节点能力代理、统一请求预处理 `prepareRequest`、响应头不可枚举原型 `headers.get(name)` 与严格选项校验 `expectOpts`（对常用简写直接归一化，对其余非 plain-object 参数即时抛 `TypeError`，绝不静默解构吞参）。

---

## 全套云化节点原语、跨节点流句柄与进程笼子

在全局层，`cluster.nodes()` 返回按 `(name, id)` 排序的 `[{ id, name, description, os, arch, online }]`（**刻意不暴露哪个节点是当前脚本执行者**），`const node = cluster.node(target)` 按精确 `id` 或唯一 `name` 取出冻结的节点句柄（报错带 `ENODENOTFOUND` / `ENODEAMBIGUOUS` / `ENODEUNREACH`）。

每次调用 `node.fs.*`、`node.proc.exec`、`node.http.request`、`node.mcp.*` 或 `node.mygo.request` 时，请求统一步入 `src/codemode/io.rs`：
- **本地零开销直调**：目标解析到本机 `node_id` 时直接走本机执行路径；
- **跨节点 QUIC 透明转发（`ALPN b"mygo/cap/1"`，[src/cluster/cap.rs](../src/cluster/cap.rs)）**：目标在远端在线同伴时，在经 `mygo-cap-srv`/`mygo-cap-cli` BLAKE3 keyed-MAC 双向认证、64 MiB 全局字节预算和并发配额保护的复用 QUIC 连接上开一条双向流转发；任何一方断连或取消，流关闭立刻联动取消远端任务。

为了防单个失控脚本把宿主进程拖垮，车间门口站着两道流量闸门：
- **单车间闸门（`HOST_CALLS`）**：一个虚拟机同时最多挂 **16 个**在途宿主调用（或打开的流句柄），并且刻意在**调用入口**和**读完 JS 参数之后**连检两次，堵死参数 `getter` 重入偷塞调用的漏洞。
- **全进程闸门（`IO_SLOTS`）**：除可取消延时 `sleep`、纯内存管控原语（`task.list`、`task.status`、`task.kill`、`task.renew`、`cluster.nodes`）以及独立计量的 `session.emit`、`task.detach` 之外，所有异步宿主操作在进程级共享 **32 个**并发槽位——即使 32 槽被后台慢 I/O 占满，前台应急脚本依然能随时调用 `task.list` / `task.kill` 救火。拿到的槽位许可（Permit）会跟着 `HostResult` 一直陪着直到 JS 线程真正唤醒 `Promise` 才释放——专门防止脚本发了一堆请求却卡住不读结果、把已完成的大响应体全憋在内存里。
- **参数与缓冲上限**：单次传进宿主的参数 JSON 信封上限 **256 KiB**；所有缓冲型文本或二进制输入/输出一律上限 **8 MiB**；文件系统与操作系统出错时，JS 异常对象上会自动贴好 POSIX 风格 `error.code`（如 `ENOENT`、`EACCES`、`EFBIG`、`EXDEV`、`ENOTSUP` 等）。

### 1. 统一流句柄与跨节点流适配器（`src/codemode/streams.rs`）

当文件或网络响应超过 8 MiB 时，就不能整块憋在内存里读写，而要换成流（`stream: true`）。`Streams` 表控制全局最多同时打开 **128 个**流句柄，单任务最多 **16 个**（并严格**先占好本地和全局两个许可**才去开文件、连远端流或发外部 HTTP 请求）。
- 读流和写流每次切片上限 **64 KiB**（文件读流复用有界读取缓冲，HTTP 读流直接交付底层网络块切片，避免每帧反复分配拷贝）；
- JS 侧的 `reader` 包装成**单次消费**的异步可迭代对象（并发同时 `next()` 会直接抛 `TypeError`），`for await` 中途 `break`、抛错或显式调用 `await body.return()` 都会立刻关掉底层句柄（以及远端 QUIC 流）释放名额；
- 对远端流还提供了 `RemoteByteReader`、`RemoteByteWriter` 和 `RemoteDirReader` 适配器，使 **`await dst.fs.write(dstPath, await src.fs.read(srcPath, { stream: true }))`** 这类跨机器直接流式传输自动享受同等的 64 KiB 背压控制与近零额外内存占用。
- 流式上传使用容量为 **1** 的 `mpsc` 通道（而且 `stream.write` 会先克隆 sender、**松开互斥锁再去等通道消费**，既不锁死句柄关闭，又把上传背压控制在 1 个 64 KiB 块以内）。

### 2. 文件系统 `node.fs.*`（`src/codemode/files.rs`）

直接以目标节点服务进程权限操作该节点本地文件（相对路径以及裸 `~`、`~/`（Windows 含 `~\`，且自动折叠重复斜杠防止路径逃逸）统一解析到目标节点服务用户的 `HOME` 目录），即使跑在没装 Unix Shell 工具链的精简容器或 Windows 上也能照常工作：
- `node.fs.read(path, 'utf8' | { encoding?, stream?, offset?, length? })`：支持三种形态——整块或按字节切片（`offset`、`length` 只用于缓冲模式，单次最多 **8 MiB**；且不对 `st_size == 0` 的 Linux `/proc/*`、`/sys/*` 虚拟普通文件做空串短路，直接按上限读到 EOF）读出 `Uint8Array`、传 `'utf8'`/`'utf-8'` 字符串简写或 `{ encoding: 'utf8' }` 直接拿解码后的字符串（与 `stream: true` 互斥），或传 `{ stream: true }` 拿到 **64 KiB** 块的异步字节流（流式读取不限 8 MiB 体积，与 `offset`/`length` 互斥）；
- `node.fs.write(path, textOrBytesOrStream, { append? })`：支持字符串、`Uint8Array` 或异步字节流（流式写入不限体积，可直接对接另一节点的读流），返回实际写入字节数；
- `node.fs.readDir(path?)`（省略路径默认读 `'.'` 即 `HOME`）、`node.fs.stat(path, { followSymlinks? })`（返回 `{ type, size, mtimeMs }`，支持 1970 年前负时间戳）、`node.fs.realpath(path)`（规范化解析符号链接与相对/`~/` 路径，返回绝对规范路径）、`node.fs.mkdir(path, { recursive? })`、`node.fs.rename(from, to)`、`node.fs.remove(path, { recursive? })`（专门规范化路径去掉末尾 `/` 或 `/.`，保证删除指向目录的符号链接本身而不顺着删进目标目录）。

**`fs` 模块里藏得最深的是防卡死与 TOCTOU（检查与打开时间差）防线**：如果模型拿 `node.fs.read` 去打开 `/dev/zero`、设备节点或阻塞的命名管道，一读就把工人线程甚至阻塞池彻底挂死了。所以 `open_regular` 在 `spawn_blocking` 里连设三道卡：
1. **Windows 事前拦截**：直接拒绝 `\\.\` 设备命名空间、`\\?\` 原始前缀及 UNC 里的 `pipe`/`mailslot` 共享路径；
2. **Unix 防挂死打开标**：带 `O_NONBLOCK | O_NOCTTY` 打开，保证哪怕检查完一瞬间路径被掉包成命名管道或终端设备也不会阻塞或抢占控制终端；
3. **无截断先验身再清空**：覆盖写（`Overwrite`）时**不带 `O_TRUNC` 打开**，先核实拿在手里的真实句柄确实是个普通文件（Windows 调 `GetFileType == FILE_TYPE_DISK`，全平台再验 `metadata().is_file()`），验明正身之后才调用 `set_len(0)` 截断——绝不允许对着 FIFO 管道或设备文件发截断操作。

### 3. 网络请求 `node.http.request`（`src/codemode/io.rs`）

- 底层用目标节点专用的 `reqwest::Client`（独立连接池，30 秒连接超时，**不自动重试、默认不跟重定向**），与模型流请求隔离，请求真实从目标节点所在网络发出。
- 同时接受 `(url, opts?)` 简写与 `{ url, method, headers, body, timeoutMs, stream, followRedirects }` 单对象形式（`url` 可为字符串或 `URL` 实例，只允许 `http:` / `https:`）。通过与 `node.mygo.request` 共用的 `prepareRequest` 预处理请求体：除字符串、`Uint8Array` 与异步流外，传入 `URLSearchParams` 会自动按 `toString()` 序列化并默认补 `content-type: application/x-www-form-urlencoded;charset=UTF-8`，传入普通 JS JSON 对象或数组则自动序列化为 JSON 并默认补 `content-type: application/json`。
- **显式可选的重定向开关**：`followRedirects` 默认 `false`（防止静默跳转触发内网 SSRF 或带错凭据）。设为 `true` 时手工跟随最多 **10 跳** `301`/`302`/`303`/`307`/`308` HTTP(S) 重定向（不支持与流式上传请求体同时使用）；一旦**跨 origin 跳转立刻剥离 `authorization`、`proxy-authorization` 与 `cookie` 请求头**，遇到 `303` 或 `POST` 跳转 `301`/`302` 自动降成 `GET` 并清空请求体与 `content-type`/`content-length`。
- 返回 `{ status, ok, headers, body, text(), json() }`：`ok` 遵循 Fetch 惯例（`200 <= status < 300`）；`headers` 为普通小写键值对象，同时在不可枚举原型上挂有大小写不敏感的 `headers.get(name)`（多值逗号拼接，且不污染 `Object.keys` / `for..in` / `JSON.stringify`）；缓冲模式下 `body` 是 `Uint8Array`（最多 8 MiB），并在响应对象本身提供同步 `res.text()` 和 `res.json()`；传 `stream: true` 则一拿到响应头就立刻返回，让脚本自己拿 `res.body` 边拉边解码或直接流式转存到任意节点的 `fs.write`。
- **结构化错误码与脱敏根因链**：HTTP 4xx/5xx 正常返回而不抛错；参数、重定向、超限与网络/流式读取故障统一抛带 `error.code`（`EDNS`、`ETIMEDOUT`、`ECONNREFUSED`、`ECONNRESET`、`ENETUNREACH`、`ETLS`、`EREDIRECT`、`EMSGSIZE`、`EHTTP`、`EINVAL`）的异常，消息按 `op [stage] sanitized_target: cause` 组织——沿 `reqwest::Error` 的 `source()` 与嵌套 `io::Error::get_ref()` 递归识别 `rustls::Error` 及底层 OS 错误、去重折叠泛化包装层（最多 4 层、总长上限 **384 字节**），复用 `mcp/errors.rs` 脱敏剥离 URL 凭据/query 与令牌，并在超 8 MiB 时提示改用 `stream: true`，本地/跨节点与缓冲/流式四条路径一致透传。

### 4. 受管命令与进程笼 `node.proc.exec`（`process.rs`、`lifeline.rs` & `windows.rs`）

`node.proc.exec(program, args, { cwd, env, stdin, timeoutMs })` 在目标节点直接拉起可执行文件（默认 `cwd` 解析到目标节点服务用户的 `HOME` 目录，传入相对路径与 `~`/`~/` 同样展开到 `HOME`，**不经过 Shell**；Windows 节点上 `.bat`/`.cmd` 需显式经 `cmd.exe` 调用；若因找不到程序触发 `program_not_found` 且 `program` 字符串里带着空白或 Shell 元字符如 `|`、`&`、`;`、`>`、`<`、`$`、`` ` ``，报错会主动附带“不经 Shell，请拆参数数组或显式调 `sh`/`bash`/`cmd.exe`”的提示）。

在环境变量上，Unix 与 Windows 统一做了**非交互净化**：自动剥离守护进程内部标记（`MYGO_DAEMON_CHILD`、`MYGO_SERVICE_CHILD`、`MYGO_LAUNCHER_RESTART`），并默认注入 `GIT_TERMINAL_PROMPT=0`、`GCM_INTERACTIVE=Never`、`SSH_ASKPASS_REQUIRE=never`（避免无 TTY 的 `git`/`ssh` 命令死等密码弹窗；显式传入 `opts.env` 仍可按需覆盖）。

返回值格式为 `{ exit_code, signal, timed_out, stdout, stderr, truncated }`，其中 `stdout` 与 `stderr` 各自最多保留 **1 MiB**，并采用**保留首尾各一段的截断策略**：前 **256 KiB** 头加上最新 **768 KiB** 尾（严格按 UTF-8 字符边界切分，中间拼 `\n... [truncated N bytes] ...\n` 并置 `truncated: true`）——既不丢编译开头的环境与配置，也不丢结尾报错的完整调用栈。

但外部命令最危险的是**拉起一串孙子进程**，以及**守护进程自己被 `SIGKILL`/OOM 突然打死后没人收尸**：要是脚本超时或被取消时只杀最外层领头进程，孙子进程还会留在后台野跑；要是主进程自己崩了，常规退出清理根本来不及跑。所以 MyGo Harness 在两个平台上分别搭了一座**连崩溃都能自毁清场的进程笼**：

| 平台 | 建笼子方式 | 防逃逸、崩溃自毁与退场机制 |
| :--- | :--- | :--- |
| **Unix**<br>（`process.rs` + `lifeline.rs`） | 全进程共用一根带 `O_CLOEXEC` 的 POSIX 管道作为“生命线”（写端只握在守护进程手里）。起命令前先以 `process_group(0)` 起一个清空环境的 `/bin/sh` 看门进程把读端接在 `stdin`，再把真正命令放进看门进程所在的进程组（若在无 `/bin/sh` 的 distroless 容器里，则自动降级回 `process_group(0)`）；MCP `stdio` 子进程也复用同一条生命线。 | 正常监听真实子进程 `child_pid` 的 `waitid(EXITED \| NOWAIT \| NOHANG)`，退场时 `reap_group` 调 `kill_process_group(pgid, SIGKILL)` 一次性连同子孙与看门进程清场，并在阻塞线程里把两者一起 `wait()` 回收不留僵尸；万一守护进程被 `SIGKILL`/OOM 打死，内核自动关掉生命线写端，看门进程读到 EOF 当场执行 `kill -s KILL 0` 带着整组同归于尽。 |
| **Windows**<br>（`windows.rs`） | 创建带 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 `JobObject`，按 MSVC CRT 规则转义命令行，按 Windows 大小写无关语义合并环境变量（优先级：`opts.env` > 非交互默认值 > 剥离内部标记后的继承环境），建唯一命名管道（输入非阻塞、输出异步）。 | 调用 `CreateProcessW` 时通过 `STARTUPINFOEXW` 扩展属性列表，在进程诞生的**同一瞬间**把 `PROC_THREAD_ATTRIBUTE_JOB_LIST` 焊死在作业上，并用 `HANDLE_LIST` 白名单锁死仅继承 `[stdin, stdout, stderr]` 三个句柄，孙子进程毫无机会逃出笼子；进程崩掉内核关闭 Job 句柄同样整组自动销毁，正常退场先 `TerminateJobObject` 再轮询 `ActiveProcesses == 0`。 |

无论是正常退出、`timeoutMs` 到点（杀光整组后仍返回 **`timed_out: true`** 连同按首尾策略收到的输出，不丢弃现场），还是任务被强行取消：
- `io::drain` 从主进程退出起最多给 **250 毫秒**管道排空宽限期，超时还没关就果断截断并标 `truncated = true`；
- 面对跨节点调用，发起方取消后会发送 `CapClientMsg::Cancel`，并在 **3 秒**（`CAP_PROC_REAP_TIMEOUT`）内等待远端完成进程组 / `JobObject` 清场收尸；
- 虚拟机 `vm::run` 收尾时，即使任务已被取消或根 Promise 已落袋，也绝不直接腰斩在途异步宿主调用：先拉响 `scope.cancel`，再老实 `join_next()` 等所有在途 `proc.exec`（包括远端同步清场）全部收净，最后才 `drop(scope)` 释放全部文件与流句柄。

### 5. 节点内网接口 `node.mygo.request` 与外部工具 `node.mcp.*`

- **节点管理内网接口 `node.mygo.request`（`api.rs` + `io.rs`）**：同时接受 `(path, opts?)` 简写与 `{ path, method, headers, body, timeoutMs, stream }` 对象形式，直接在目标节点通过 `tower::ServiceExt::oneshot` 复用启动时由 `api::bind_routes` 预建并缓存的无环内部路由 `Arc<Router>`（包含 `/system/*` 在内的全量路由，与外部 API 及 `/openapi.json` 严格同源，且 `App` 仅持弱引用不断引用计数环、每次内网请求零路由重建开销；若目标是远端节点则先经 `mygo/cap/1` 送达该节点后再 `oneshot`）。它**不走目标节点外部 Bearer Token 鉴权**，只要求 `path` 是合法的站内相对路径（`/` 开头、非 `//`、无控制字符/空格）。与 `node.http.request` 共用 `prepareRequest`、`{ status, ok, headers, body, text(), json() }` 响应形态以及结构化 `error.code` 与路径 query 脱敏格式；调 SSE 接口时强制传 `stream: true`（否则抛 `EINVAL`）且流读取同样受 `timeoutMs`（`ETIMEDOUT`）约束。内部路由专门挂载了 **`GET /openapi.json`**——模型忘了某个管理接口的字段或路由时，在任意节点调一次 `node.mygo.request('/openapi.json')` 就能当场查完整契约。
- **外部工具扩展 `node.mcp.*`（8 个接口）**：`node.mcp.servers()` 列出目标节点已启用的服务清单（`[{ id, name, description, shared }]`，含全集群共享与本机私有服务），`node.mcp.tools(server, queryOrOpts?)` 支持直接传查询字符串或 `{ query, cursor, compact }`（默认返回 JSON Schema 与实测推导出的输出形状 `observedOutput`，传 `{ compact: true }` 则直接输出紧凑 TypeScript 类型签名），配合 `call`、`resources`、`resourceTemplates`、`readResource`、`prompts`、`getPrompt` 覆盖 MCP 全量能力，详见 [第 6 篇](06-mcp-and-oauth.md)。

### 6. 会话、任务与基础工具全局（`session` / `task` / `sleep` / `console`）

- **`session`**：`session.id` 标识当前会话；`await session.emit(textOrBlocks)` 允许长脚本在后台运行期间向会话主动投一条消息事件（受令牌桶 + 队列上限限流、单次文本上限 **256 KiB**、`trigger_code` 探针中禁用，详见 [第 5 篇](05-codemode-lifecycle.md)）。
- **`task`**：`task.id` 是当前脚本的任务号（`cm_<26位后缀>`，在 `trigger_code` 探针里为 `null`）；`task.detach(value?)` 将当前任务主动提前转后台并立即把可选载荷交付给当前回合（免受 100ms 查询节流，`trigger_code` 禁用）；`task.list()` 返回本会话活跃任务裸数组；`task.status(id)` 查实时透视快照或已完工摘要（两者共享至少 **100ms** 的节流间隔防死循环打爆记账员）；`task.kill(id)` 停止指定任务并尽量等回最终状态；`task.renew(id, durationSeconds)` 为另一条活任务重设剩余租期（`kill`/`renew` 免受 100ms 查询节流，`trigger_code` 禁用，详情均见 [第 5 篇](05-codemode-lifecycle.md)）。
- **`sleep(ms)`**：可取消的非阻塞延时（不占全局 `IO_SLOTS`，占单 VM `HOST_CALLS`）。
- **`console.{log,info,debug,warn,error,assert,clear}`**：不经异步调度，直接在本地同步写入内存实时板并留存最新 **256 KiB** 尾部（二进制视图按 `Uint8Array(1024)` 等摘要渲染）。

---

## 两路合流交账、双预算闸门与 `savepoint` 多模态落盘

脚本跑到最后，怎么把战果安全地交回给大模型？这里顺着人写 JS 的直觉做了**两路合流**（[src/codemode/vm.rs](../src/codemode/vm.rs)、[src/codemode/output.rs](../src/codemode/output.rs)）：

1. **`return` 返回值**：
   - **`undefined` 或纯空白文本记空**：要是前台脚本既没返回值也没打任何 `console` 日志，最终结果里会自动附上一句 **`hint`** 提醒模型记得用 `return` 或 `console.log` 交成果，免得模型盯着 `{"status":"succeeded"}` 以为结果丢失；
   - **严格内容块识别（`classify_block`）与普通 JSON**：只有字段键完全匹配的合法内容块——`{type: 'text', text}`、`{type: 'image'|'audio'|'video', attachment_id}`、或带不超过 **50 MiB** 原始字节的 `{type: 'image'|'audio'|'video', mime_type, data: Uint8Array}`——以及全部元素都匹配（且会自动跳过纯空白 `{type: 'text'}` 条目）的 **1 到 1024 个**块数组，才会按多模态内容块解析；普通的业务 JSON（哪怕对象顺手带了个 `"type": "image"` 属性）一律安全走 `JSON.stringify` 序列化成文本，绝不会误报媒体格式错误；
   - **两刀精准拦截**：要是脚本粗心直接 `return bytes`（裸 `Uint8Array` / `ArrayBuffer` / `DataView`，哪怕嵌在深层普通对象里），或者试图把 MCP 通用二进制 `{type: 'blob', data: Uint8Array}` 直接丢给模型，虚拟机当场抛 `TypeError` 拦住——**这一刀只防两件事：不让几兆原始字节被 `JSON.stringify` 展开成上千万字的下标字典，也不让模型吃不下的原始二进制混进对话输入。**
2. **`console` 尾部合并**：无论脚本成功还是抛错、走前台还是转后台，实时板里攒下的最新 **256 KiB** `console` 日志都会跟着结果一起带回——没返回值就拿日志当正文，有返回值就拼在后面标上 `Console output:`。

为了同时守住**模型上下文窗口**和**进程内存安全**，交账前必须过**两道独立预算闸门**：
- **纯文本上下文闸门（`MAX_TEXT_BYTES = 256 KiB`，组装上限 `MAX_RAW_TEXT_BYTES = 8 MiB`）**：单次交给模型的合并纯文本上限为 **256 KiB**，按场景差异化收尾——**`session.emit` 与 `task.detach(value)` 超限直接拒绝报错**；**前台 `codemode` 与 `codemode_wait` 探针超限不再伪装成 `failed`**，而是返回 **`status: "output_too_large"`**，在 `message` 中明确声明脚本已成功执行、切勿重跑副作用，并直接从原串借用切片仅复制 UTF-8 安全的 **头 2 KiB + 尾 2 KiB 预览**（既不整段克隆大文本、不往上下文硬灌垃圾，又能让模型看清数据结构按需过滤）；**后台任务 `completed` 事件不舍得丢掉长跑成果**，会把合并文本保留前 **64 KiB** 与后 **`192 KiB - 128 B`**（UTF-8 安全切分并插入省略字节数标记）再入账；
- **媒体与全局内存闸门**：每块数据额外加计 **128 字节**元开销，单次输出/事件总预算（含图片/音频/视频原始字节）封顶 **52 MiB**（`TASK_BYTES`），全进程所有在途未落盘的输出共享 **192 MiB** 全局预算（`OUTPUT_BUDGET` 信号量，结果一消费或 `Drop` 立刻归还）；内联媒体块的 BLAKE3 哈希提前在 JS 工人线程上算好随块带出，不占用 SQLite 独占锁。

最后记账员把这包 `Blocks` 真正写进 SQLite 时，在事务里先立一个 **`SAVEPOINT codemode_blocks`**（[src/codemode/ledger.rs](../src/codemode/ledger.rs)）：
1. 把每个内联 `Part::Bytes` 存进 `attachments` 表拿到新 `attachment_id`；
2. 查出该会话所选模型声明的 `input_modalities`（哪怕模型之后被归档了，仍按它记录的模态核对），校验这批块是不是模型吃得下的（比如纯文本模型不收图片）；
3. **要是任何一步失败**：当场 `ROLLBACK TO codemode_blocks`，把刚才临时插进去的 `attachments` 行抹得干干净净，**绝不在库里留半个孤儿附件**；若是客户端错误（如模态不支持或空结果），外层事务再顺势转成纯文本的 `"failed"` 工具回复收尾。

---

**上一篇**：[03 · 模型目录、多模态附件与精确计费](03-catalog-media-and-billing.md) · **返回目录**：[总览](README.md) · **下一篇**：[05 · Codemode 下篇：前后台分流、原地等信、实时透视与租期恢复](05-codemode-lifecycle.md)
