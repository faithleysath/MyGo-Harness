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
- 万一端口全被占或同目录已经有另一个实例占死了数据库锁，子进程还没来得及还终端就会把错误顺着管道吐回来，父进程当场报错退出。

### 2. TCP 探测、Unix Socket 与集群网络选项（`src/main.rs`、`src/socket.rs`、`src/cluster/net.rs`）

- **TCP 监听**：默认从 `127.0.0.1:26946` 开始试，撞上 `AddrInUse` 就往后顺延试 **100 个端口**（最多到 `27045`）；显式传 `--listen IP:PORT` 只试指定地址（端口填 `0` 让系统挑空闲端口）。
- **私有集群参数**：`iroh` QUIC 集群端点默认按需延迟绑定——纯单机启动且未显式指定绑定地址时不开启任何 UDP 端口与中继连接，直到数据库里已有同伴（`cluster_peers` 非空）、或用户调 `POST /cluster/invite` / `POST /cluster/join` 组群时才按需拉起；可通过 **`--cluster-local`** 关闭公共中继与 DNS 发现（纯局域网/本机直连），或用 **`--cluster-bind <IP:PORT>`** 在启动时显式绑定固定的 UDP 地址（端口填 `0` 时自动挑选可用 UDP 端口）。全群节点完全对等，无需配置节点角色。
- **Unix Socket（仅 Unix 平台编译，Windows 仅提供 TCP）**：默认路径位于**系统临时目录下的按用户隔离目录** `<temp_dir>/mygo-<euid>/mygo.sock`（`--unix-socket` 可改路径，支持非 UTF-8 路径；`--no-unix-socket` 可关）：
  - 先以 `0700` 创建父目录，再用 `symlink_metadata` 严格核实确实是目录、属主是当前用户且同组/其他人无任何权限（防恶意抢占临时目录）；
  - 创建监听 Socket 前，在单线程初始化阶段临时把进程 `umask` 切到 `0o177` 原子创建出 `0600` 权限的 socket 文件再恢复 `umask`，杜绝权限窗口竞态；
  - 启动时**故意不自动删同名旧文件**——否则要是有活着的实例正用着同路径就会被覆盖误伤（`SIGKILL` 遗留的死文件报错退回人工处理）；正常退出清理时会再次比对 `(dev, ino)` 确认确实是自己创建的那枚 inode 才删。
- 想在**同一台机器同时跑两个实例**：只要各自换不同工作目录（分开 `mygo.sqlite3`），再给第二个实例换个 `--unix-socket` 路径（或加 `--no-unix-socket`）；如果要让同机多实例快速组建本地测试集群，还可以加上 `--cluster-local` 与固定 `--cluster-bind`。

---

## 原子安装与原生系统服务托管

在 macOS 和 Linux 上（Windows 目前不支持，调相关子命令会直接明确报错退出码 `2`），`mygo` 内置了完整的可执行文件安装与系统服务托管命令（`src/install.rs`、`src/service/*`）：

### 1. 原子装卸（`mygo install` / `mygo uninstall`）

- **用户级 vs 系统级**：默认用户级装进 `$HOME/.local/bin/mygo`，加 `--system` 装进 `/usr/local/bin/mygo`。程序带防呆权限检查：用户级禁止套着 `sudo` 误跑，系统级要求必须 root；如果已经是同一份文件（比对 `(dev, ino)`）就直接跳过，否则给出是否需加 `PATH` 或重启服务的提示。
- **原子替换正在运行的二进制**：哪怕旧版 `mygo` 正在后台跑，升级时也直接同目录创建 `.mygo.install.<pid>.<n>.tmp` 临时文件写入、`chmod 0o755`、`sync_all` 刷盘，再用 `rename` 原子替换目标路径（Linux/Unix 下旧进程继续用原 inode 跑直到下次重启，新进程立刻吃到新版）。
- **卸载先停服**：跑 `mygo uninstall` 会先停掉并注销对应的系统服务，再删除可执行文件（**始终保留数据库和日志文件**，不误删用户数据）。

### 2. macOS `launchd` 与 Linux `systemd` 对照（`mygo service <action>`）

支持 `install`、`start`、`stop`、`restart`、`status`、`logs [-f] [-n COUNT]`、`uninstall`。其中 `status` 和 `logs` 允许普通用户直接查询 `--system` 服务（碰到权限不足时会主动提示加上 `sudo`）；当服务处于运行态时，`status` 会拿着服务管理器给出的 PID 通过对应私有 Unix Socket 查询 `/_runtime`（刚启动绑定中最多每 50ms 重试一次、共 10 次），核对 PID 一致后实时打印当前 `Listen` 地址端口和 Bearer `Token`（不把 Token 写入磁盘；若普通用户无权连系统级 `0600` socket 则提示加 `sudo`）：

| 对比项 | macOS (`launchd`) | Linux (`systemd`) |
| :--- | :--- | :--- |
| **注册方式** | 用户：`~/Library/LaunchAgents/io.mygo.daemon.plist`<br>系统：`/Library/LaunchDaemons/io.mygo.daemon.plist` | 用户：`${XDG_CONFIG_HOME:-~/.config}/systemd/user/mygo.service`<br>系统：`/etc/systemd/system/mygo.service` |
| **工作/数据目录**（`0700`） | 用户：`~/Library/Application Support/mygo`<br>系统：`/Library/Application Support/mygo` | 用户：`${XDG_DATA_HOME:-~/.local/share}/mygo`<br>系统：`/var/lib/mygo` |
| **可预测 Unix Socket** | 用户：数据目录 `/mygo.sock`<br>系统：`/var/run/mygo.sock` | 运行时目录 `%t/mygo/mygo.sock`（`RuntimeDirectory=mygo`, `0700`） |
| **日志去向** | `~/Library/Logs/mygo/mygo.log` 或 `/var/log/mygo/mygo.log`（`0600`），`logs` 调 `/usr/bin/tail` | `journald`，`logs` 调 `journalctl [--user] -u mygo.service` |
| **拉起与保活** | `mygo daemon --foreground --unix-socket ...`<br>`KeepAlive: SuccessfulExit=false`（非零崩溃才重启）<br>`ExitTimeOut: 20s` | `mygo daemon --foreground --unix-socket ...`<br>`Restart=on-failure`, `RestartSec=3`, `UMask=0077`<br>`TimeoutStopSec=15` |
| **特有细节** | `bootout` 后每 **100ms** 轮询等待最多 **20 秒**彻底卸干净；PLIST 对 XML 控制字符严格拦截转义 | 安装前先用 `systemctl show` 预检管理器可用；用户级安装若未开启 `Linger` 会提示 `sudo loginctl enable-linger` |

安装服务时，如果目标位置还没装可执行文件，会用 `RenameFlags::NOREPLACE` 自动把当前二进制安全补装过去；若目标处已经躺着另一份不同版本的二进制，则会打一行警告保留原地不动，由你决定是否显式覆盖。另外需要留意：虽然临时文件写失败会自动清理，但一旦 plist/unit 文件已经成功写入磁盘而后面 `launchctl`/`systemctl` 启用失败，程序**不会自动删除已写好的配置和数据目录**，方便你排查现场。

---

## 版本元数据与极限瘦身发布

- **版本自动烙印（[build.rs](../build.rs)）**：默认直接读当前 Git 提交时间戳（按 Howard Hinnant 算法转为 UTC `YYYYMMDD`）、7 位短 SHA 和工作区脏标记，拼成 `0.1.0+YYYYMMDD.<sha7>[.dirty]` 写进 `MYGO_VERSION`（也支持用 `MYGO_BUILD` 环境变量显式指定或置空覆盖）；在 release 构建下还会调 `bun` 运行 [tools/minify-codemode.mjs](../tools/minify-codemode.mjs) 压缩内嵌的 `bootstrap.js`、`decoder.js` 与 `webapi.js` 三个沙箱脚本后再写进 `OUT_DIR`（找不到 `bun` 时回退原文件并给编译警告）。在 Windows 下则跳过内嵌 C 编译，直接动态链接系统自带的 `winsqlite3.dll`（32 位 x86 因 stdcall 调用约定回退到 `sqlite3`）。
- **极限体积瘦身**：[Cargo.toml](../Cargo.toml) 的 `[profile.release]` 打开了 `opt-level = "z"`、`lto = "fat"`、`panic = "abort"`、`codegen-units = 1`、`strip = "symbols"`，并关闭不必要的 crate 默认特性（如禁用 `tempfile` 默认特性以支撑有界附件流式临时文件）与 `rquickjs` 断言，同时给 `tracing` 启用 `release_max_level_info` 裁掉发布版调试日志分支。负责 P2P 组网与校验的 `iroh` 与 `blake3` 也做了极简裁剪（`iroh` 仅保留 `tls-ring` 与 `portmapper` 最小特性），当前 release 二进制仍维持在约 `6.4 MiB`。发布脚本 [tools/release.py](../tools/release.py)（通过 `mise run release` 调用）在 macOS/Linux 上进一步注入 `-C force-unwind-tables=no` 剥除异常展开表，随后用 `upx --best` 极限压缩（macOS 加 `--force-macos`）并跑 `upx -t` 校验，按平台输出三套发布包到 `target/<target>/release/dist/`：
  - **Linux**：UPX 压缩版 `mygo-<target>` + 基于压缩前 ELF `objdump -p` 抽取的依赖清单 `mygo-<target>.requirements.json`；
  - **macOS**：UPX 压缩版 `mygo-<target>.upx` + 用 `upx -d` 还原、逐字节与原二进制比对一致后打进 HFS+ LZMA 镜像的 `mygo-<target>.dmg`（确保挂载就能直接合法执行）；
  - **Windows**：UPX 压缩版 `mygo-<target>.exe`。

---

**上一篇**：[08 · 私有集群：无冲突同步与连通图 Gossip 协作](08-cluster-sync-and-execution.md) · **返回目录**：[总览](README.md)
