# 09 · 部署运维与瘦身发布

把程序的核心机制写完只是完成了一半，另一半决定了它能不能稳稳落地跑在生产机器上。这一篇把 MyGo Harness 的启动命令、原生服务托管与极限瘦身构建一次讲透。

---

## 命令行启动、握手管道与双入口守卫

可执行文件名叫 `mygo`。直接跑 `mygo` 只看帮助；命令行参数解析失败退出码为 `2`，运行期失败退出码为 `1`。

### 1. 为什么后台启动会顿一下才还你终端？（`src/daemon.rs`）

执行 `mygo daemon` 时，默认会脱离终端在后台跑（可用 `--foreground` 留在前台把日志直接打到 `stderr`）。

父进程拉起后台子进程（附带环境变量 `MYGO_DAEMON_CHILD=1`，Unix 下子进程先调 `setsid()` 脱离控制终端，Windows 下以 `DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP` 启动）之前，会先打开当前目录的 `./mygo.log` 接住子进程的 `stderr`——注意打开日志用的是极严的 `open_log`（Unix 下 `0600` + `O_NOFOLLOW | O_NONBLOCK`，且核验必须是普通文件，防止顺着符号链接写坏别的文件或被命名管道卡死）。

然后父进程并没有立刻甩手退出，而是**守在子进程的 `stdout` 管道口等一行 `Ready` JSON 回信**：
- 只有等子进程真正把 TCP 端口绑稳、把 Unix Socket 建好、拿着独占锁打开了 `mygo.sqlite3`、并起好了 `--js-threads` 条 JS 工人线程（默认 `min(逻辑核数, 4)`），才往管道吐出 `{ listen, socket, token }`；
- 收到这行就绪回信后，父进程把 PID、监听地址和一次性随机生成的 **64 位十六进制 Bearer Token**（未传 `--token` 时由 `getrandom` 生成 32 字节随机数）打印到终端然后退出；
- 而**子进程一写出管道，立刻把内存里的 `self.token` 抹成 `None`** 再往 `mygo.log` 写启动日志——并且整个系统**绝不把任何 Token 写进 `tracing` 日志**。哪怕是在 `--foreground` 模式下（没有父进程管道中转），也**只有当 `stderr` 连着交互式终端（`IsTerminal`）时**，才会直接往终端打一次 `TCP Bearer token: ...`；只要被重定向进日志文件或者跑在 `systemd`/`launchd` 托管服务里，随机 Token 就绝不会落入日志或磁盘（而若在启动参数里固定传了 `--token`，则永远不会自动输出）。
- 万一端口全被占、同目录已经有另一个实例占死了数据库锁，或者 `Db::open` 触发了 WAL 回滚哨兵（库内 `wal_mark` 落后于 `mygo.sqlite3.mark`，详见 [第 2 篇](02-storage-and-concurrency.md)——确需接受当前库状态时须显式传 **`--allow-db-rollback`** 启动），子进程还没来得及还终端就会把错误顺着管道吐回来，父进程当场报错退出。

### 2. TCP 探测、Unix Socket 与集群网络选项（`src/main.rs`、`src/socket.rs`、`src/cluster/net.rs`）

- **TCP 监听**：默认从 `127.0.0.1:26946` 开始试，撞上 `AddrInUse` 就往后顺延试 **100 个端口**（最多到 `27045`）；显式传 `--listen IP:PORT` 只试指定地址（端口填 `0` 让系统挑空闲端口）。
- **私有集群与安全天花板参数**：节点开机默认处于 `standalone` 单机态，`iroh` QUIC 集群端点按需延迟绑定——纯单机启动且未显式指定绑定地址时不开启任何 UDP 端口与中继连接，直到已入群、库内已有同伴或用户调 `POST /cluster/init` / `POST /cluster/join` 时才按需拉起；支持 **`--cluster-local`**（关闭公共中继与 DNS 发现，纯局域网/本机直连）、**`--cluster-bind <IP:PORT>`**（显式绑定固定 UDP 地址，端口填 `0` 自动选空闲端口）、**`--cluster-public-addr <IP:PORT>`**（可重复，显式宣告公网 UDP 地址）。另外提供两道**本机不可越权的安全硬天花板**：**`--cap-deny <LIST>`**（按逗号禁用指定远端原语，如 `proc,mygo_api`）与 **`--worker-mode`**（本地强制锁定为纯工具节点上限：零数据同步、禁跑会话、禁对外发起远端调用、禁暴露 `mygo_api`，叠加在集群 ACL 之上取交集）。
- **Unix Socket（仅 Unix 平台编译，Windows 仅提供 TCP）**：默认路径位于**系统临时目录下的按用户隔离目录** `<temp_dir>/mygo-<euid>/mygo.sock`（`--unix-socket` 可改路径，支持非 UTF-8 路径；`--no-unix-socket` 可关）：
  - 先以 `0700` 创建父目录，再用 `symlink_metadata` 严格核实确实是目录、属主是当前用户且同组/其他人无任何权限（防恶意抢占临时目录）；
  - 创建监听 Socket 前，在单线程初始化阶段临时把进程 `umask` 切到 `0o177` 原子创建出 `0600` 权限的 socket 文件再恢复 `umask`，杜绝权限窗口竞态；
  - 启动时**故意不自动删同名旧文件**——否则要是有活着的实例正用着同路径就会被覆盖误伤（`SIGKILL` 遗留的死文件报错退回人工处理）；正常退出清理时会再次比对 `(dev, ino)` 确认确实是自己创建的那枚 inode 才删。
- 想在**同一台机器同时跑两个实例**：只要各自换不同工作目录（分开 `mygo.sqlite3`），再给第二个实例换个 `--unix-socket` 路径（或加 `--no-unix-socket`）；如果要让同机多实例快速组建本地测试集群，还可以加上 `--cluster-local` 与固定 `--cluster-bind`。

---

## 原子安装、原生服务托管与在线自更新

在 macOS、Linux 与 Windows 上，`mygo` 内置了一套统一的 CLI（经 `CliArgs` 统一解析）覆盖 `install`、`uninstall`、`service` 与 `update`（`src/install/*`、`src/service/*`、`src/update/*`、`src/launcher.rs`）：

### 1. 原子装卸（`mygo install` / `mygo uninstall`）

- **用户级 vs 系统级**：
  - **macOS / Linux**：默认用户级装进 `$HOME/.local/bin/mygo`，加 **`--system`** 装进 `/usr/local/bin/mygo`。程序带防呆权限检查：用户级禁止套着 `sudo` 误跑，系统级要求必须 root；如果已经是同一份文件（比对 `(dev, ino)`）就直接跳过，否则给出是否需加 `PATH` 或重启服务的提示。
  - **Windows（仅用户级，不设 `--system`）**：安装到 `%LOCALAPPDATA%\MyGo Harness\bin\mygo.exe`，维护用户 `PATH` 与开始菜单快捷方式；**`mygo install` 与 `mygo service install` 职责解耦**，不会把安装二进制与注册开机自启硬绑在一起。
- **原子替换正在运行的二进制**：Unix 下同目录创建 `.mygo.install.<pid>.<n>.tmp` 写入、`chmod 0o755`、`sync_all` 刷盘后 `rename` 原子替换；Windows 利用 POSIX delete semantics 与文件句柄共享安全替换在跑的 `mygo.exe`。
- **卸载先停服，服务注销不误删程序**：`mygo service uninstall` 只停服并注销系统托管/自启，**不会删除 `mygo` 可执行文件**；只有 `mygo uninstall` 才会停服注销后一并删除二进制（两者**始终保留数据库和日志文件**，绝不误删用户数据）。

### 2. macOS `launchd`、Linux `systemd` 与 Windows 托盘/自启对照（`mygo service <action>`）

支持 `install`、`start`、`stop`、`restart`、`status`、`logs [-f] [-n COUNT]`、`uninstall`。Unix 下 `status` 和 `logs` 允许普通用户直接查询 `--system` 服务（碰到权限不足时会主动提示加上 `sudo`）；当服务处于运行态时，`status` 通过私有本地控制通道（Unix 为 `0600` Unix Socket 的 `/_runtime`，Windows 为带当前用户 SID ACL 保护、并挂入 `app.workers` 随 `app.stopping` 优雅停机的命名管道）核对 PID 后实时打印当前 `Listen` 地址端口和 Bearer `Token`（不把 Token 写入磁盘）：

| 对比项 | macOS (`launchd`) | Linux (`systemd`) | Windows（纯用户态） |
| :--- | :--- | :--- | :--- |
| **注册方式** | 用户：`~/Library/LaunchAgents/io.mygo.daemon.plist`<br>系统：`/Library/LaunchDaemons/io.mygo.daemon.plist` | 用户：`${XDG_CONFIG_HOME:-~/.config}/systemd/user/mygo.service`<br>系统：`/etc/systemd/system/mygo.service` | `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` 直接登记 `mygo.exe`（无 `.vbs`/`wscript.exe` 包装脚本） |
| **工作/数据目录** | 用户：`~/Library/Application Support/mygo`（`0700`）<br>系统：`/Library/Application Support/mygo` | 用户：`${XDG_DATA_HOME:-~/.local/share}/mygo`（`0700`）<br>系统：`/var/lib/mygo` | `%LOCALAPPDATA%\MyGo Harness` |
| **本地控制通道** | 用户：数据目录 `/mygo.sock`<br>系统：`/var/run/mygo.sock` | 运行时目录 `%t/mygo/mygo.sock`（`RuntimeDirectory=mygo`, `0700`） | 用户 SID 隔离的私有 Named Pipe（挂入 `app.workers` 统一托管） |
| **日志去向** | `~/Library/Logs/mygo/mygo.log` 或 `/var/log/mygo/mygo.log`（`0600`），`logs` 调 `/usr/bin/tail` | `journald`，`logs` 调 `journalctl [--user] -u mygo.service` | `%LOCALAPPDATA%\MyGo Harness\mygo.log` |
| **拉起与保活** | `mygo daemon --foreground --unix-socket ...`<br>`KeepAlive: SuccessfulExit=false`<br>`ExitTimeOut: 20s` | `mygo daemon --foreground --unix-socket ...`<br>`Restart=on-failure`, `RestartSec=3`, `UMask=0077`<br>`TimeoutStopSec=15` | `CREATE_NO_WINDOW` 后台拉起；双击可执行文件另带原生系统托盘启动器（[src/launcher.rs](../src/launcher.rs)） |
| **特有细节** | `bootout` 后每 **100ms** 轮询等待最多 **20 秒**彻底卸干净；PLIST 对 XML 控制字符严格拦截转义 | 安装前先用 `systemctl show` 预检管理器可用；用户级安装若未开启 `Linger` 会提示 `sudo loginctl enable-linger` | 自更新自动重启时携带 `MYGO_LAUNCHER_RESTART=1` 跳过阻断式 `MessageBoxW` 弹窗，静默完成切换 |

安装服务时，如果目标位置还没装可执行文件，Unix 会用 `RenameFlags::NOREPLACE` 自动把当前二进制安全补装过去；若目标处已经躺着另一份不同版本的二进制，则会打一行警告保留原地不动，由你决定是否显式覆盖。另外需要留意：虽然临时文件写失败会自动清理，但一旦 plist/unit 文件已经成功写入磁盘而后面 `launchctl`/`systemctl` 启用失败，程序**不会自动删除已写好的配置和数据目录**，方便你排查现场。

### 3. 终端薄客户端 `mygo exec` 与 `mygo cluster`（[src/exec_cli.rs](../src/exec_cli.rs)、[src/cluster_cli.rs](../src/cluster_cli.rs)）

除了浏览器 WebUI 和直接调 HTTP API，同一枚 `mygo` 二进制还内置了两个共享本机发现层（`ConnectArgs`）的薄 CLI 客户端，方便在终端、SSH 无头服务器、Shell 管道或 CI 脚本里直接驱动本地或远端守护进程：
- **免配置自动寻址（两者共享）**：未传 `--url` 时，Unix 侧自动复用与 `mygo webui` 相同的发现逻辑（依次查用户级/系统级服务或本机 Unix Socket 的 `/_runtime`，也支持 `--unix-socket`/`--socket` 与 `--system`），Windows 自动读本机用户级私有命名管道；也可通过 `--url` / `--token`（或环境变量 `MYGO_URL` / `MYGO_TOKEN`）直连远端节点。
- **`mygo exec`（终端对话执行）**：
  - **新建与续聊一体**：省略 `-s` 自动创建新会话（目录里只有 1 个可用模型时自动选中，多模型时用 `-m <mdl_...|model_key>` 指定，并支持 `--reasoning`、`--cache-ttl 5m|1h`、`--title`、`--node`）；传 `-s <ses_...>` 则续聊或挂载观看已有会话；提示词支持位置参数、`-` 或非 TTY 管道 `stdin`。
  - **先订 SSE 再点火，零竞态输出**：客户端严格先建立 `GET /sessions/{sid}/events` SSE 连接，再发 `PUT /sessions/{sid}/run`，确保极快回答也不会漏掉结束事件。默认模式把助手正文实时流式写往 `stdout`（方便重定向管道）、把会话号/工具名/重试摘要打到 `stderr`；加 **`--json`** 则往 `stdout` 逐行刷新 NDJSON（`session` / `event` / `result`）。
  - **标准脚本退出码与优雅软暂停**：会话正常回 `idle` 退 **`0`**，落入 `paused` 或接口报错退 **`1`**，参数错退 **`2`**；**`--timeout <SECS>`** 到点会先向守护进程发 `DELETE /sessions/{sid}/run?mode=soft` 再退 **`124`**；收到 `SIGINT` / `SIGTERM` 同样发软暂停并分别退 **`130`** / **`143`**，避免关掉终端后后台继续空烧 Token。
- **`mygo cluster`（无头 SSH 集群管理）**：
  - 覆盖完整集群生命周期与主权治理：`status`、`self`（改名/备注/DDNS）、`identity`、`init`（以 4×6 网格一次性展示 24 词恢复短语）、`join [TOKEN|-]`、`leave`、`sync`、`ticket`、`grant`、`acl <NODE>`、`revoke <NODE>`、`admin list|prepare`，以及 `root grant-admin|revoke-admin|override`。目标支持按完整 ID、设备名/管理员备注或唯一 ID 前缀解析，时长支持 `10m`/`1h`/`24h`/`7d`/`30d`/`never`，全部子命令支持 `--json`。
  - **零新增依赖的密文安全与管道友好**：故意不提供明文 `--passphrase <VAL>` / `--mnemonic <VAL>` 参数以防泄露进 Shell 历史或 `ps`；交互式终端直接通过已有 `rustix::termios`（Unix）与 `SetConsoleMode`（Windows）+ RAII `EchoGuard` + `Zeroizing` 无回显读入，非 TTY 自动化提供 `--passphrase-stdin` / `--mnemonic-stdin`（并与 `stdin` 传票据做冲突拦截）；`identity`、`ticket`、`grant` 与 `admin prepare` 的 `stdout` 仅输出裸编码串（提示信息全部走 `stderr`），可直接配合 `ssh host "mygo cluster join -"` 管道串联。

### 4. 自更新 `mygo update` 与自动回滚（`src/update.rs`、`src/update/release.rs`、`src/system.rs`）

执行 `mygo update`（或 WebUI 触发 `POST /system/update`）时，程序直接以只读方式打开本机 SQLite 读取 `release_channel`（`stable` / `prerelease`）与 `release_source`（无需经 HTTP 回环向运行中的 daemon 绕一圈，命令行 `--channel`/`--source` 与环境变量优先级更高），通过懒初始化复用的 HTTP 客户端拉取发布清单并校验 `BLAKE3SUMS` 哈希；为了杜绝“下了一个损坏或启动即崩的新包把在线服务一把带走”，替换链路串了三道保险：

1. **换包前 5 秒 `--version` 自检**：解压出临时新二进制后、真正覆盖旧程序之前，先以 **5 秒超时**执行一次 `<staged> --version` 核实退出码为 `0` 且输出版本号匹配目标版本（macOS `.app` 壳模式下会在本机重签后的临时包内二进制上执行自检，通不过当场中止，旧包纹丝不动）。
2. **保留隐藏同级 `.prev` 备份**：只要本次更新需要重启服务，换包时一律把刚才还在正常运行的旧版本原样留作同级隐藏备份——macOS 经 APFS `RENAME_SWAP` 直接把换下来的旧 `.app` 留为 `.MyGo Harness.app.prev`（保留原签名与 TCC 身份），Linux/裸 Unix 用硬链接或原子拷贝留为 `.<name>.prev`，Windows 拷贝留为 `.<name>.prev`。
3. **CLI 与 WebUI 双轨启动验收 + 自动回滚**：
   - **CLI `mygo update`**：换完包立刻重启托管服务并等待就绪探活（`wait_ready`）；一旦重启或探活失败，当场把 `.prev` 还原回去并拉回旧版本，然后返回附带“已自动回滚”说明的错误；探活成功才删除 `.prev`；
   - **WebUI `POST /system/update`**：守护进程要在原地自我重启，不能等自己退出后再做收尾。因此触发 `trigger_self_restart` 前先在数据目录原子写一份 `0600` 的 **`.update-pending.json`**（记录目标版本、新旧路径、已尝试次数与 **10 分钟** TTL）；若同步拉起失败当场还原。新进程启动时先调用 `begin_pending_update` 递增 `attempts`：
     - **Unix（`launchd` / `systemd` 自动拉起）**：连续 **3 次**启动没熬到就绪，第 3 次失败后自动把 `.prev` 还原回原位、删掉标记并带非零码退出，下一次服务管理器自动拉起的就是老版本；
     - **Windows（无外部崩溃重拉守护）**：第 **1 次**启动失败即刻还原 `.prev`，清标记并脱附拉起 `mygo service start` 恢复老版本；
     - 只要新版本顺利走到 `Ready::announce`，立即调用 `settle_pending_update` 删掉 `.update-pending.json` 与 `.prev`，完成安全落袋。

---

## 版本元数据与极限瘦身发布

- **版本自动烙印与内嵌构建（[build.rs](../build.rs)、[src/webui.rs](../src/webui.rs)）**：默认直接读当前 Git 提交时间戳（按 Howard Hinnant 算法转为 UTC `YYYYMMDD`）、7 位短 SHA 和工作区脏标记，拼成 `0.2.1+YYYYMMDD.<sha7>[.dirty]` 写进 `MYGO_VERSION`（也支持用 `MYGO_BUILD` 环境变量显式指定或置空覆盖）；`ensure_webui()` 递归监听 `web/src` 全部源码并按需调用 `bun run build`（[src/webui.rs](../src/webui.rs) 在编译期以 `const fn fnv1a_64` 算出资源摘要并用 `OnceLock` 缓存强 ETag）；在 release 构建下还会调 `bun` 运行 [scripts/minify-codemode.mjs](../scripts/minify-codemode.mjs) 压缩内嵌的 `bootstrap.js`、`decoder.js` 与 `webapi.js` 三个沙箱脚本后再写进 `OUT_DIR`（找不到 `bun` 时回退原文件并给编译警告）。在 Windows 下则跳过内嵌 C 编译，直接动态链接系统自带的 `winsqlite3.dll`（32 位 x86 因 stdcall 调用约定回退到 `sqlite3`）。
- **极限体积瘦身与热点加速**：[Cargo.toml](../Cargo.toml) 的 `[profile.release]` 全局打开 `opt-level = "z"`、`lto = "fat"`、`panic = "abort"`、`codegen-units = 1`、`strip = "symbols"`，同时只对 `base64`、`blake3`、`memchr`、`noq-proto`、`postcard`、`serde_json` 以及后量子/口令派生所需的 `argon2`、`blake2`、`fips205`、`sha2` 共 10 个纯 CPU/密码热点 crate 局部放开 `opt-level = 3`（后四者在 `[profile.dev.package.*]` 同步开 `-O3`，保证开发态 `SLH-DSA` 与 `Argon2id` 不退化）；依赖侧统一 `reqwest`（`rustls-no-provider`）与 `iroh`（`tls-aws-lc-rs`）复用 **`rustls`（`aws_lc_rs` + `prefer-post-quantum`）+ `aws-lc-rs`（`prebuilt-nasm`）+ 平台证书校验**（彻底移除 `ring`、`native-tls` 与 Linux `libssl-dev`，在 `main()` 入口显式安装默认 `aws_lc_rs` `CryptoProvider`，全栈统一启用 `X25519MLKEM768` 与原生汇编 `ML-DSA-65`；Linux CI/Release 补装 `cmake` 支持 `aws-lc-sys`），关闭 `iroh` 的 `portmapper`、禁用 `tempfile` 默认特性与 `rquickjs` 断言，并给 `tracing` 启用 `release_max_level_info` 裁掉发布版调试日志分支。发布脚本 [scripts/release.py](../scripts/release.py) 与 CI 发版流水线（`.github/workflows/release.yml`）在 macOS/Linux 上注入 `-C force-unwind-tables=no` 剥除异常展开表，在 Windows MSVC 上通过 `.cargo/config.toml` 与发版脚本启用 `-C target-feature=+crt-static` 静态链接 CRT（并在打包前校验 PE 导入表杜绝 `VCRUNTIME140.dll` 等外置 VC 运行库依赖），并在发版模式（`--build-std` + 固定版本 Nightly `rust-src`）下启用 `-Z build-std=std,panic_abort`、`-Z panic-immediate-abort`（`panic = "immediate-abort"`）与 `-Z location-detail=none` 连同标准库一并按 `-Oz` 重编裁剪。引入全栈后量子密码、`mygo cluster` CLI 与单跳远程视角反代后，macOS arm64 稳定版（未开 `build-std`）单二进制实测 **`8.1 MiB`**（发版开启 Nightly `build-std` 与传输压缩包后约 **`3.4–4.7 MiB`**）。按平台输出发布包到 `target/<target>/release/dist/`：
  - **Linux**：确定性打包的 `mygo-<target>.tar.gz`（内含未加壳原生 `mygo` 二进制，全发行版通用 `tar -xzf` 解压）；
  - **macOS**：直接把原生可执行文件打进 HFS+ ULMO（LZMA 压缩）镜像的 `mygo-<target>.dmg`（挂载即可直接合法执行）；
  - **Windows**：确定性打包的 `mygo-<target>.zip`（内含静态链接 CRT 的原生 `mygo.exe`，纯净 Windows 无需安装 VC 运行库，自更新时调用 `%SystemRoot%\System32\tar.exe` 零依赖解压）。
- **按需端到端黑盒压测（[scripts/bench/](../scripts/bench/)）**：零三方依赖的纯 Python 标准库套件（`run_bench.py` + `compare.py` + 无侵入 SQLite 阶段观测 `sql_profile.rs`），面向编译后的成品二进制覆盖 50 项端到端延迟/吞吐、双节点 QUIC 同步与 RSS/体积采样；日常开发与常规 CI 绝不调用或维护，仅在性能优化任务或发版回归验收时按需运行，结果 JSON 强制输出至仓库外临时目录。

---

**上一篇**：[08 · 私有集群：后量子主权治理、无冲突同步与 1-hop 协作](08-cluster-sync-and-execution.md) · **返回目录**：[总览](README.md)
