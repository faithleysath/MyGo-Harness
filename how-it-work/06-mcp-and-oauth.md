# 06 · 外部工具扩展：MCP 协议、双传输与 OAuth 2.1

模型手头始终只有 `codemode` 与 `codemode_wait` 两把外层工具，那如果想接入联网搜索、数据库查询、内部工单系统这类外部 MCP（Model Context Protocol）服务，难道要把每个外部工具都塞进模型工具列表里吗？

如果真那么干，挂上五个 MCP 服务、上百个工具的 schema 就先把上下文挤爆了；而且模型调一个远端工具拿回几兆结果再写回本地，全得经大模型吐字中转，慢得要命。MyGo Harness 的做法完全顺着第 4 篇的逻辑：**把 `mcp.*` 也做成递进 QuickJS 车间里的基础原语。**

---

## 先看脚本里怎么找到并调用远端工具

拿一次实际的联网搜索来说。用户问了 SQLite 3.50.0 的发布日期和两个新函数的名字。模型手里仍是那两把外层工具，它先调 `codemode`，在脚本里用 `await cluster.nodes()` 找到合适节点，再用 `const node = cluster.node(target)` 取出节点句柄，调用 `await node.mcp.servers()` 列出可用服务（返回 `[{ id, name, description, shared }]`，或者直接用 `await node.mcp.tools('exa')` 看工具有哪些、需要填什么参数；目录大时可传 `{ query: 'search' }` 筛选或传 `nextCursor` 翻页）。宿主从**目标节点** SQLite 的 `mcp_servers` 表读出已启用服务（**同时包含全集群共享与该节点本地私有的 MCP 服务**），这一步根本不用连远端 MCP 服务端。

Exa 的 `web_search_exa` 要求脚本用 `query` 写想找什么，用 `objective` 写希望从结果里核实什么。摸清参数后，模型在脚本里直接调用：

```js
const result = await node.mcp.call('exa', 'web_search_exa', {
    query: 'SQLite 3.50.0 official release notes Unicode escape functions',
    objective: 'Find the release date and both new SQL function names in the official notes.',
    numResults: 5,
})
if (result.isError) throw new Error(result.content.map(block => block.text).join('\n'))
return result.structuredContent ?? result.content
```

Exa 返回的第一条就是 SQLite 官方发布说明，模型据此答出 2025 年 5 月 29 日、`unistr()` 和 `unistr_quote()`。所有中间查询、筛选和容错全在车间里就地消化完，最后只挑干货交还给外层的 `codemode` 账本。

看懂了表面用法，接下来从底往上把整套 MCP 引擎（`src/mcp/` 下的全部 15 个模块）拆开看透。

---

## 配置保护与按会话懒建的连接池

### 配置模型与脱敏守门（`src/mcp/config.rs`）

通过 `POST /mcp/servers` 和 `PATCH /mcp/servers/{id}` 登记外部服务，存进 `mcp_servers` 表：
- **两大传输模式**：`streamable-http`（配 `url`、可选静态请求头 `headers`、可选 `oauth` 配置）和 `stdio`（配本地 `command`、`args`、`env`、`cwd`）。两种模式的字段互斥，切换 `transport` 时程序会自动清空旧模式下的全部传输字段；
- **公共控制字段**：
  - `name`（活跃服务重名在写入层靠非唯一索引 `mcp_servers_active_name` 拦截防重，新建后不可改名）、`description` 与 `enabled`（禁用后脚本也发不起新调用）；
  - `shared`（布尔开关，默认 `false`，决定该服务是否同步到集群其他节点）；
  - `allowed_tools`（`null` 全放行、`[]` 全禁止，或填精确工具名白名单）、`timeout_ms`（默认 **60 秒**，范围 1 毫秒到 24 小时），以及只在本地递增、不上网同步的 **`revision`**。
- **三道凭据防护**：
  1. **只写不读的投影**：`GET /mcp/servers` 返回的 `McpServerInfo` 绝不回显静态 `headers` 内容、`oauth` 凭据、stdio 的 `args`/`env` 明文，连 `url` 里的 `?query` 都会剥掉只留 `has_url_query: true`（防 URL 参数里带 API Key 泄密）；
  2. **禁覆盖协议头**：HTTP 模式禁止在静态 `headers` 里乱填 `mcp-*`、`accept`、`content-type`、`host`、`content-length`、`transfer-encoding`、`connection`、`last-event-id`；一旦启用 OAuth，也不许同时写死静态 `Authorization` 头；
  3. **防换目标偷走旧密钥**：在 `PATCH` 时只要改动了 HTTP `url` 的 origin（协议+域名+端口）却没显式重设原本存在的 `headers` 或 `oauth`，直接 `400` 拦下，防旧凭据被意外发往新主机。

### 懒连接、配置共用与会话隔离池（`src/mcp.rs`）

**配置全节点各自管理（共享项集群同步），连接按 `(目标节点, session_id, server_id)` 懒建隔离。** 登记服务时程序压根不连网；直到某个会话里的脚本对某节点调 `node.mcp.tools` 或 `node.mcp.call` 等操作（本机直调或经 `mygo/cap/1` 传到目标节点带上 `session_id`），目标节点记账员线程管理的 **`Connections` 连接池**才按 **`(session_id, server_id)`** 现开一条懒连接。同一会话后面发往该节点的脚本复用这条连接，别的会话则另开自己的连接。

连接池全进程上限 **64 条**（`MAX_CONNECTIONS`）：满了优先驱逐最近最少使用且无人持有的空闲槽位；如果 64 条全在忙着干活，直接返回 `409 Conflict`（`"MCP connection limit reached"`）。后台还有一条每 **60 秒**巡检一次的 `reap_idle` 协程，把空闲满 **10 分钟**或已坏掉的连接清掉。

修改配置、禁用、删服务或 OAuth 状态变动时，记账员当场调用 `forget(id)` 把老槽位标成 retired 并从池子里摘掉（热路径读配置时则按 `revision` 缓存解析结果，免去每次调用反复反序列化 `config_json`）——**已经在途的调用按原配置收完尾，新进来的调用立刻按新配置另建连接**；删除会话或服务优雅退出时也会顺手清理相关槽位。

---

## 双传输链路：先共通，再分叉

不管是远程 HTTP 服务还是本地命令行子进程，对上都统一封装成一套 `Client` 抽象——**上层拿连接、建握手、挂超时和防刷屏缓存走同一条路，只在最底下“怎么把一条 JSON-RPC 帧送过去并拿回来”这一步分叉**：

| 维度 | `streamable-http`（[src/mcp/client.rs](../src/mcp/client.rs)） | `stdio`（[src/mcp/stdio.rs](../src/mcp/stdio.rs)） |
| :--- | :--- | :--- |
| **建连与环境隔离** | 独立 `reqwest` POST，不跟重定向、不自动重试 | `spawn_blocking` 启动子进程（未指定 `cwd` 时统一以目标节点服务用户的 **`HOME`** 为工作目录）；Windows **拒 `.cmd`/`.bat`**；先 `env_clear()` 只继承最少必要系统变量（如 `PATH`/`HOME` 等）；`stderr` 由独立协程持续排空进 **8 KiB 有界环形缓冲**（防写满管道死锁并自动脱敏已配置的 `env` 密钥），握手失败或子进程异常退出时把尾部诊断日志带回报错 |
| **协议握手协商** | 标准 **`initialize` + `notifications/initialized`** 握手，支持 `2025-11-25`、`2025-06-18`、`2025-03-26`、`2024-11-05` 四个版本，遇不兼容版本直接拒绝 | 同左：标准 **`initialize` + `notifications/initialized`** 握手并校验协议版本 |
| **会话与协议头** | 跟踪服务端返回的 `Mcp-Session-Id`（遇 `404` 判会话过期立刻淘汰连接）与协商后的 `MCP-Protocol-Version`；退场发 HTTP `DELETE`（`Drop` 最多等 5 秒，`close` 等 1 秒） | 无 HTTP 头；通过 **Unix 进程组 + POSIX 管道崩溃生命线（[src/codemode/lifeline.rs](../src/codemode/lifeline.rs)，无 `/bin/sh` 时回退 `process_group(0)`）** 或复用 [src/codemode/windows.rs](../src/codemode/windows.rs) 的 **Windows `JobObject`（`spawn_stdio_in_job`，`CREATE_SUSPENDED` 挂起绑作业再恢复线程防孙子逃逸）** 关进笼子，守护进程崩溃也不会遗留孤儿 MCP 服务进程 |
| **消息收发与背压** | 每个 `POST` 可回普通 `application/json` 或 **`text/event-stream` SSE**（16 MiB 线限额）；流里自动答复服务端 `ping`，收到 `list_changed` 通知刷新缓存纪元；不建单独 `GET` 监听流 | 换行分隔 JSON-RPC（16 MiB 单行上限）；单写协程配 **128 容量通道**。发请求前原子**预占 2 个槽位**：1 槽写请求、1 槽留给 **`PendingGuard`**——就算 stdin 被堵满，超时或取消时析构函数也能立刻把 `notifications/cancelled` 稳稳排在原请求后面发出去！ |
| **列表缓存与退场** | 仅当服务端未在 `tools`/`resources`/`prompts` 任一能力声明 `listChanged: true` 时（因为 HTTP 不建单独 `GET` SSE 推送流，无法异步收通知），启用 `ResponseCache` 短缓存；遇 `list_changed` 通知即推进缓存纪元 | 可实时收到 `notifications/*/list_changed` 推送通知，默认启用 `ResponseCache`；退场顺序：关停写协程（150ms）-> 等领头进程（150ms）-> 杀光整组/作业 -> 统一用 `TransportClosed` 唤醒挂起请求 |

---

## 全量能力、内容打包、错误脱敏与体检

### 1. 八个节点 MCP 接口、翻页保护与实测输出形状（[src/mcp/shape.rs](../src/mcp/shape.rs)）

节点句柄上的 `node.mcp` 对象不止能调工具，覆盖 MCP 三大原语的全部 8 个方法（[src/mcp/capabilities.rs](../src/mcp/capabilities.rs)）：
- `node.mcp.servers()`（返回 `[{ id, name, description, shared }]`）、`node.mcp.tools(server, { query?, cursor?, compact? })`、`node.mcp.call(server, tool, args?)`
- `node.mcp.resources(server, { cursor? })`、`node.mcp.resourceTemplates(server, { cursor? })`、`node.mcp.readResource(server, uri)`
- `node.mcp.prompts(server, { cursor? })`、`node.mcp.getPrompt(server, name, args?)`（参数值要求全是字符串）

其中 `node.mcp.tools` 在宿主层除了做翻页强防御（单次最多自动翻 **64 页**、单页超过 **4096 个**原始工具直接报错、用哈希集合记下看过的 `cursor` 最大 16 KiB 防死循环、先按 `allowed_tools` 白名单再按 `query` 模糊过滤），还针对**“模型看不见远端返回值结构、只能靠猜字段反复试错”**的痛点补了两层无侵入辅助：
- **原样透传原生 `outputSchema` + 零敏感值实测形状学习（`ObservedCache`）**：很多 MCP 服务压根不提供 `outputSchema`，模型第一次调完拿回一坨 JSON 才能知道里头叫 `items` 还是 `results`。宿主在每次非报错的 `mcp.call` 成功后，顺手从 `structuredContent` 或单个 JSON 对象/数组 `text` 块里只抽**字段名与宽泛类型**（如 `{ id: string, count: number, tags?: string[] }`），绝不记录任何真实值，并在 `Connections` 内存里按 `(server_id, revision, blake3(description, canonical_input_schema))` 绑定缓存（一旦改配置或上游改了工具定义自动作废；严格有界：最大深度 **6**、数组最多采 **5** 项、对象上限 **40** 个字段、动态数据键自动折叠为 `Record<string, T>`、联合类型上限 **4**、单次最多扫 **1000** 个节点、单块文本上限 **256 KiB**、渲染上限 **4 KiB**、最多缓存 **64 个服务 × 128 个工具**）。后续查 `node.mcp.tools` 时会自动附带 `observedOutput: { source: "structuredContent" | "jsonText", type }`；
- **可选紧凑 TypeScript 视图（`{ compact: true }`）**：默认调用完全保持原有 `{ name, description, inputSchema, outputSchema?, observedOutput? }` 形态不破兼容性；若脚本想省上下文，传入 `{ compact: true }` 后，宿主会把冗长的 `inputSchema` 以及优先级为 `outputSchema` > `observedOutput` 的返回结构折叠成单行 TypeScript 类型（`input`、`output`、`outputSource`），遇到复杂组合关键字（如 `allOf`/`oneOf`/`not`/`$ref`）则保守退回原始 JSON Schema 绝不误导模型。

### 2. 二进制打包与预算控制（`src/mcp/content.rs`）

当远端返回图片、音频、视频或二进制资源时，宿主把响应里所有解码出来的 Base64 字节紧凑拼成一整块连续缓冲区 **`BinaryData`**，再通过 `bootstrap.js` 里的 `mcpResult` 精准地只把受信任内容槽位里的 `[start, end]` 偏移量替换成 `bytes.subarray(start, end)`（`structuredContent` 和 `resource_link` 绝不篡改）。

- 具体合法的 `image/*`、`audio/*`、`video/*` 块会变成跟第 4 篇完全同款的块，脚本可以直接 `return` 或通过 `session.emit` 喂给多模态模型；
- 其余 MIME 类型（如 PDF 或 `application/octet-stream`）变成 **`{ type: 'blob', mime_type, data: Uint8Array }`**，供脚本就地分析或用 `node.fs.write` 落盘，禁止直接扔进模型输出；
- 整套解码受限于 **16 MiB** 线协议总长（`WIRE_LIMIT`）、**2 MiB** 元数据 JSON 壳（`BYTE_LIMIT`）、单块 **50 MiB** 与单次回复 **52 MiB** 预算。

### 3. 错误三层分治、脱敏与“结果未知”语义（`src/mcp/errors.rs`）

外部 MCP 报错绝不瞎处理，分成三层看待：
1. **工具业务失败（`isError: true`）**：通信正常完成，服务明确说这单业务失败，原因全在 `result.content` 里，交给脚本自己 `if (result.isError)` 决定怎么处理；
2. **协议报错结构化脱敏**：绝不把远端 JSON-RPC 原始错误原封不动透传给模型——有些服务端会把请求头、Token 或带密钥的 URL 吐进错误详情里。宿主通过结构化清洗 `sanitize_message` 剥离控制字符、折叠空白，对 `Bearer`/`Basic`/`DPoP` 认证令牌、URL 中的用户名密码与查询参数以及 `key=value`/`key:value` 形式的敏感凭据统一替换为 `[redacted]`，再安全截断在 **256 字节**内；在守住凭据底线的同时保留足够的故障诊断线索（空串则回退按错误码映射的标准提示）；
3. **写操作断线绝不自动重发**：整次操作包在服务配置的 `timeout_ms` 超时里（硬暂停也会立刻取消本地等待）。程序用了一个布尔标志 **`sent`**：只有当 `mcp.call` 确认跳过本地校验并把请求发出去那一刻才把 `sent` 置为 `true`。一旦在这之后遇上超时、断线或响应超限（包括跨节点调用时目标节点在 `mcp.call` 中途失联），MyGo 会明确报错 **`"; result unknown; request was not replayed"`**——比如远端可能已经把工单建好了、只是回信丢在半路，MyGo 绝不会擅自重放请求，提醒模型先去远端核对状态再决定；
4. **60 秒建连失败熔断器（`Connections` 退避表）**：要是某个 MCP 服务端挂了或配置写错了，模型脚本若傻傻连调十次，每次都得干等 `timeout_ms` 超时才报错。因此 `Connections` 里维护了一张最多 **128** 条的纯内存退避表：仅当**建连、握手或建连阶段超时**失败时，记录该 `server_id` 经 `sanitize_text(..., 256)` 脱敏后的错误摘要并挂上 **60 秒**冷却（普通业务报错 `isError: true` 和建连后报错**绝不**触发熔断，且本会话已经握着活跃健康连接时直接走现有连接不受熔断挡路）。冷却期内再发新连会毫秒级快速失败并提示剩余秒数；一旦连上、改配置/OAuth 调 `forget(id)` 或手动点体检就会立刻清退避，过期条目由 `reap_idle` 定期回收。

### 4. 一键诊断体检 `POST /mcp/servers/{id}/test`（`src/mcp/diagnostics.rs`）

配置完服务（哪怕当前设了 `enabled: false` 还没启用），可以调体检接口试连通。它受全进程信号量 `mcp_probes` 限流（最多 **4 个**同时探测，满额返回 `429`），发起前会**先清除该服务的 60 秒熔断冷却**（方便修完远端马上验活），再现开一条不进连接池的短连接依次走完握手 -> `tools/list` -> `resources/list` + `resources/templates/list` -> `prompts/list`；若握手本身依然失败，会顺手刷新一份新的脱敏熔断记录，最后 `close(1s)` 干净收尾。

---

## OAuth 2.1 全链路：防 SSRF、并发刷新与世代号

企业级远端 HTTP MCP 服务往往不能配死静态 Key，而是要走标准的 **MCP OAuth 2.1**。MyGo Harness 在 `src/mcp/oauth/` 下实现了一套非常硬核的完整客户端：

```
  1. 启动登录 POST /oauth/login（检查当前未授权 -> 写入唯一 generation 世代号）
       ├─ 有静态头或 URL 带 query 时，先用 app.client 探测拿 WWW-Authenticate
       ├─ 经 MetadataResolver 防 SSRF 网关，发现 RFC 9728 (PRM) -> RFC 8414 / OIDC (ASM)
       ├─ 未配 client_id 时走 RFC 7591 动态注册（验证 issuer / 防 HTTPS 降级）
       └─ 生成 PKCE(S256) + state + resource(RFC 8707)，返回 authorization_url
            │
            ▼ 用户浏览器完成授权（有效期 600 秒）
  2. 回调完成（本地免配时开 127.0.0.1:0/callback 验 Host；远程部署粘贴 URL 调 POST /oauth/callback）
       └─ 校验 state/redirect_uri/RFC 9207 iss -> 消费 pending -> 换 Token 存入 credentials + binding
            │
            ▼ 运行期每次发 MCP HTTP 请求
  3. HttpClient::acquire_token
       ├─ 同 generation 共享一把互斥锁 gate
       ├─ 401/403 标 rejected（按 RFC 6750 严格解析 `Bearer` 方案）或快过期（< min(30s, ttl/2)）-> 在【受 `app.workers` 托管的 45s 刷新任务】里刷新
       └─ 若遇服务端轮换 refresh_token，哪怕外层 MCP 调用刚好超时取消，新令牌仍能稳稳写回库！
```

其中藏着四个一不小心就会踩坑的保命设计：

1. **SSRF 与重定向防火墙（`MetadataResolver`）**：发现元数据和动态注册都要按服务端吐出来的 URL 去发请求，绝不能被恶意服务端引去扫内网或云厂商元数据（`metadata.google.internal` 等）。所以自研 DNS 解析器会把所有 IP（包括 IPv4-mapped IPv6、NAT64、6to4 等变形地址）分类：链路本地/保留段一律死封；私网和回环地址**只有当管理员最初配的 MCP 地址本身就是私网字面 IP 或回环地址时才放行对应网段**；发现过程最多跟 10 跳**同源**重定向且严禁 HTTPS 降级为 HTTP。
2. **用 `generation` 世代号与纪元 HLC + 端点指纹锁死状态归属（`mcp_oauth` 表）**：
   - 每次发起新登录都发一块全新的 48 位十六进制随机 `generation` 牌子，只有 `login` 接口允许往 `mcp_oauth` 插行；后续回调、刷新、标拒全都按 `WHERE server_id=? AND generation=?` 更新，绝不让超时掉队的旧请求把已注销账号写回来。
   - 普通标量字段（`name_ts`、`description_ts`、`enabled_ts`、`allowed_tools_ts`、`timeout_ts`）各自独立比新；涉及鉴权边界的配置则以 **`auth_config_ts`** 为纪元锚点，配套 **`headers_epoch_ts` / `headers_ts`** 与 **`oauth_epoch_ts` / `oauth_ts`** 经 `EpochLwwAction` 原语合流，并在 `mcp_oauth` 表记下 `auth_config_ts` 与 **`auth_fingerprint`**（由 [src/cluster/ledger.rs](../src/cluster/ledger.rs) 的 `auth_config_fingerprint` 对 `{ transport, url, oauth }` 算 BLAKE3 摘要）：
     - 改描述、超时或启停不动授权；改静态 `headers` 只推进 `headers_ts`，**不动已有 OAuth 授权**；只有改 `transport`、`url` 或 `oauth` 配置才推进 `auth_config_ts`（连带重置 `headers_epoch_ts` 与 `oauth_epoch_ts`）并淘汰旧授权。
     - 远端同步走 `merge_mcp_server_wire`（`with_savepoint`）按纪元 HLC 原子合并，落盘与发请求前均双重校验 `auth_fingerprint` 一致，彻底防住换端点后错寄旧令牌。
3. **跨取消中保住轮换令牌（`oauth/transport.rs`、`oauth/storage.rs`）**：很多 OAuth 服务启用了 Refresh Token Rotation（每次刷新都会作废旧 `refresh_token`）。若外层 MCP 调用刚好超时取消，新旧令牌就全毁了！
   - 因此 `acquire_token` 拿到同世代 `gate` 锁后，把 `acquire_valid_token` 放进**挂在 `app.workers`（`TaskTracker`）上的独立异步任务（设 45 秒超时）**里跑完并落盘——外层调用取消不会弄丢新换回来的令牌，进程优雅停机时也能等它收尾；
   - **纯令牌刷新或轮换只写 `mcp_oauth`**（共享服顺手推 `oauth_ts` 与 `sync_rev`），既不递增 `mcp_servers.revision`，也不驱逐连接池里好好的连接（`McpChange.evict_pool = false`）；只有关键配置或绑定变动才淘汰老槽位。
4. **登出与受 SSRF 保护的远程撤销（`DELETE /oauth`、`oauth/revoke.rs`）**：点登出时，先等一把在途的 `gate` 刷新任务（最多 5 秒）并核对 `generation` 未切换，删光本地 `mcp_oauth` 行并踢掉相关连接，再并行按 RFC 7009 通过 **`OAuthHttp::revoke_token`**（走与元数据/换令牌同一套 `MetadataResolver` SSRF 与 DNS 重绑定防火墙，并复用 `ClientAuth`）去同源端点撤销远端令牌。就算远端撤销失败，**绝不回滚本地已完成的登出清理**，直接返 `502 Bad Gateway` 提醒手动撤权。

---

## 单服务集群同步开关（`shared`）与跨节点 OAuth 刷新协调

不是所有 MCP 都适合发给集群每台机器（比如绑定本机目录的 `stdio` 工具）。MyGo Harness 在单服务粒度用 **`shared`** 字段切清边界：

1. **双态控制与临时态隔离（[src/cluster/ledger.rs](../src/cluster/ledger.rs)、[src/mcp/config.rs](../src/mcp/config.rs)）**：
   - `shared = false` 时配置与 OAuth 全留本机（`sync_rev = 0`）；
   - `shared = true` 时，配置和已进终态（已授权或已拒绝）的 `mcp_oauth` 随 `CatalogSync` 同步全群；**唯独 `pending`（一次性 PKCE 挑战）和 `pending_refresh` 严格留在本地**。
2. **共享切回私有或删服的规范墓碑与清密（`true -> false` / `DELETE`）**：
   - 关闭同步拆成私有副本时，先在事务内确认 `pending_refresh IS NULL` 且抢到 `refresh_gate`（若有刷新在途直接返 `409 Conflict`，防单次轮换令牌被双花吊销），再克隆出全新的本地 `McpServerId`（`shared = 0`，只带走终态授权）；
   - 随后连同直接删除操作一样，通过 `tombstone_shared_mcp` 将旧共享 ID 的 `deleted` 推向单调 `1`、把 `config_json` 清空为 `{}` 并删掉原 `mcp_oauth`，让在线与重连同伴一并清密且永不复活（同步细节见 [第 8 篇](08-cluster-sync-and-execution.md)）。
3. **事务内按需合并与精准清池（`merge_mcp_server_wire`）**：远端回放时先用 `tx.savepoint` 按 `EpochLwwAction` 收敛纪元时间戳与凭据，再根据 `Connections::apply_sync_change(McpChange)` 的精确标记决定清池粒度——仅关键变化才驱逐连接（`evict_pool = true`），且只在 `cancel_login = true` 时中断本机登录监听。
4. **跨节点 OAuth 刷新协调（[src/cluster/sync.rs](../src/cluster/sync.rs) `coordinate_mcp_oauth_refresh`）**：多台机子拿着同一份同步来的单次 `refresh_token`，若同时各自刷新必撞废。因此共享服准备刷新时，先选唯一协调者再单点核对，分四步完成：
   - **选协调者**：群发 `RpcReq::HasMcpServer` 问清谁在线持有该服务，按字典序挑出最小在线 `node_id` 作协调者（若就是自己则直接本地刷新）；
   - **挂本地 CAS 委派锁**：调用方拿到 `refresh_gate`，用 CAS（`WHERE pending_refresh IS ?` 且凭据指纹未变）把 `{ coordinator, fp, created_at }` 写进本地 `pending_refresh` 防并发重触发，再携最新 `caller_server`、`rejected_token_hash` 与 `hops_left = 2` 向协调者发 `RpcReq::OAuthRefresh`；
   - **单点核对再刷新（含多跳单向委托）**：在 `A — B — C` 等非全互联拓扑中，若收包节点看到在线同伴里存在 `node_id` 更小的可达持有者且 `hops_left > 0`，会先沿 `node_id` 严格递减方向接力转发并合并回传结果；最终唯一协调者锁住 `mcp_locks` 合并入站状态，发现 `rejected_token_hash` 已过时说明别人刚刷过，直接返 `UpToDate` 和新凭据，确认没刷过才单点请求授权方并回传最新 `McpServerWire`；
   - **异常超时绝不盲目双刷（含过期/孤儿解锁）**：若协调者失联或超时，调用方先走轻量目录专用同步（`sync_catalog_for_oauth`，不拖带无关监听会话正文）复核一轮——只有确认凭据指纹已变或授权进终止态才摘掉 `pending_refresh`；否则保留标记并报瞬态 `TransportClosed`，严禁无关改动触发二次刷新撞废单次令牌。同时靠 `PendingRefreshState::is_stale_or_orphaned` 守底：当委派超过 **300 秒（`PENDING_REFRESH_STALE_SECS`）**、协调者已不在 `cluster_peers` 中，或在退群/换群/删除该同伴时，会自动清掉卡死的 `pending_refresh` 防止永久死锁。

---

**上一篇**：[05 · Codemode 下篇：前后台分流、原地等信、实时透视与租期恢复](05-codemode-lifecycle.md) · **返回目录**：[总览](README.md) · **下一篇**：[07 · 实时流、HTTP API、内置文档与 WebUI](07-realtime-api-and-webui.md)
