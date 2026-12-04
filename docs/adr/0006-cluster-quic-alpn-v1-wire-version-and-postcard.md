# ADR-0006: 集群 QUIC `/1` ALPN + `wire_version` 防呆 + 数据面 `postcard`

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`src/cluster/net.rs`、`src/cluster/sync.rs`、`src/cluster/ledger.rs`

## 背景与问题

集群在 `iroh` QUIC 上运行四条协议通道：`mygo/{cluster,cap,exec,join}/1`。早期全线采用 JSON 编码，同步大批量历史条目时出现两层浪费：① 条目正文（本身就是 JSON 字符串）嵌进外层 JSON 时触发双重转义与拷贝；② 成千上万条元数据（`ItemWire`、`ContextNodeWire` 等）在帧头里反复序列化英文字段名。同时需要防止不兼容的新旧版本节点静默错解帧格式。

## 决策

1. **终态基线保持 `/1` ALPN + 握手强制校验 `CLUSTER_WIRE_VERSION = 3`**：`AuthMsg` 握手消息保持轻量 JSON，携带 `wire_version` 并参与双向 BLAKE3 keyed-MAC 域绑定；版本不匹配的节点在握手阶段当场拒连并给出升级提示。待正式发布 `v1.0` 后，破坏性协议升级再按 `AGENTS.md` 规则 6 递增 ALPN 版本。
2. **数据面（`mygo/cluster/1`）帧头切为 `postcard`，正文直传原始体**：复用依赖树里已有的 `postcard`（零新 crate）编码 `RpcReq`/`RpcResp`，解码使用 `take_from_bytes` 严拒尾部冗余字节，并移除线结构体上与非自描述二进制冲突的 `skip_serializing_if`；条目内联正文直接按原始 UTF-8 字节拼进帧二进制体（`inline_payload_len` 定界），超大正文与附件统一 **2 MiB 分块**并发传输。
3. **握手与 `cap`/`exec` 控制面保持 JSON**：`AuthMsg` 每连接只跑一次（约百字节），而 `ExecReq`/`ExecResp` 与 `CapReq`/`CapResp` 携带动态 `serde_json::Value` 负载，留在 JSON 可避免“先把 `Value` 序列化成 JSON 字符串再塞进 `postcard`”的二次开销。

## 放弃的方案与原因

- **全四条 ALPN 同步前即升到 `/2`**：目前尚未对外发正式 `v1.0`，直接带着 `/2` 发首版会平白留下历史包袱；用 `wire_version` 已能做到握手期精确拦截。
- **把 `cap`/`exec` 也强切 `postcard`**：`postcard` 不直接支持自描述 `serde_json::Value`，强切反而多一次中间 JSON 编解码与分配，低频控制调用无收益。
- **继续全线 JSON**：实测 8,193 条剪枝历史同步（`deep_pruned`）从 134.0 ms 降至 **107.2 ms**（再快 1.25×），16 MiB 内联同步（`payload_128x128KiB`）相对基线累计快 **1.75×**。

## 后果与推翻条件

- **收益**：同步吞吐明显提升、消除双重转义、零新增第三方 crate、旧节点防呆明确。
- **代价 / 边界**：`mygo/cluster/1` 线结构体字段顺序变成强协议契约，任何字段增删改序都必须同步递增 `CLUSTER_WIRE_VERSION`（或正式版后升 ALPN），且不得再添加 `skip_serializing_if`。
- **何时重新评估**：`v1.0` 正式发布后，若需要同时兼容多个线上集群版本演进，须遵循 SemVer + ALPN 递增策略。
