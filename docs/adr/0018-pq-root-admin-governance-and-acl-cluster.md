# ADR-0018: 后量子双层主权密钥、签名治理日志与细粒度非平权集群 ACL

- **状态**：Accepted
- **日期**：2026-12-05
- **相关位置**：`schema.sql`、`src/cluster/crypto.rs`、`src/cluster/gov.rs`、`src/cluster/identity.rs`、`src/cluster/ledger.rs`、`src/cluster/net.rs`、`src/cluster/sync.rs`、`src/cluster/cap.rs`、`src/cluster/exec.rs`、`src/cluster/api.rs`、`web/src/settings/ClusterTab.tsx`

## 背景与问题

MyGo 早期私有集群模型依赖全网共享的一把 32 字节对称 `cluster_secret`：所有节点完全平权，任何已入网机器都能签发邀请码、拉取全部会话与明文 LLM API Key、远程操控其他节点会话并执行任意宿主机能力；一旦某台临时算力机或丢失设备失陷，无法在不让全网重连的前提下硬吊销单节点，也无法把外部机器以「仅提供 `fs/proc/http/mcp` 能力、零数据同步、禁止反打」的受限 `Worker` 形态拉入集群。同时，仅靠经典 `X25519` / `Ed25519` 面对“先截获、后解密（HNDL）”及潜在非对称密码突破风险已不再足够。

## 决策

1. **全栈后量子密码体系（NIST FIPS 203/204/205）**：
   - **传输层抗 HNDL**：`iroh`、`rustls` 与 `reqwest` 统一从 `ring` 切换至 `aws-lc-rs`（`rustls >= 0.23.48` 默认优先后量子），使全部 QUIC/TLS 1.3 连接与外部 HTTPS 请求默认协商混合后量子密钥交换 `X25519MLKEM768`（见 [ADR-0016](0016-slim-release-toolchain-and-compiler-optimization-boundaries.md)）。
   - **纯后量子身份解耦**：每台节点持久化独立的 `ML-DSA-65`（FIPS 204）身份密钥对，`node_id = nod_<52位 Crockford Base32>`（256 位 `BLAKE3(alg_id || pk)`），彻底与 `iroh` 传输层 `Ed25519 EndpointId` 解耦，在治理事件与后量子双向挑战握手（`CLUSTER_WIRE_VERSION = 5`）中同时密码学绑定 `(cluster_id, alpn, node_id, iroh_endpoint_id, nonces)`。
2. **双层主权密钥与多独立 Admin 副章（钱包式主权模型）**：
   - **Root 主印（离线助记词）**：创建集群时生成 24 词 BIP-39 英文助记词，经 `BLAKE3 derive_key` 确定性派生纯哈希后量子签名密钥 `SLH-DSA-SHA2-128s`（FIPS 205），**永不落盘、仅响应返回一次（`Cache-Control: no-store`）**，仅用于创世、授予/吊销 Admin 副章及应急 `RootOverrideNode`。
   - **多台独立 Admin 副章**：可授予任意数量 Admin 机器，每台在本地独立生成专属 `ML-DSA-65` 副章并用本机口令经 `Argon2id (64 MiB, t=3, p=1) + ChaCha20-Poly1305` 锁进 `local_admin_vault`；守护进程常态内存零明文，仅在签发入群券/改权/吊销时于 `spawn_blocking` 中短暂解封并立即 `zeroize`。任何 Admin 均无权修改或吊销其他有效 Admin，防同级反杀。
   - **一次性入群券与离线工牌**：签发 `mygo-ticket-v1:...` 时仅输一次口令，Admin 签发 `EnrollmentAuth` 将一枚仅存内存的临时 `ML-DSA-65` 登记私钥精确锁定到单张 `ticket_id`、目标角色/ACL 与有效期；同时支持凭目标节点公开身份（`mygo-identity-v1:...`）签发 `mygo-grant-v1:...` 离线工牌。
3. **只增签名治理日志（`gov_events`）与确定性两阶段重放**：
   - 废除旧表 `cluster_peer_states` 与 `cluster_secret`，升级 `schema.sql` 至 `PRAGMA user_version = 3`（单机启动默认 `standalone` 模式，零网络监听）。
   - 节点间通过 `mygo/cluster/1` 最高优先级的 `GovSync` 同步不可篡改的 `SignedGovEvent`。重放分两阶段：Pass 1 按 `root_seq` 升序重放全部 Root 事件并抬高节点 `root_epoch`（彻底阻断坏 Admin 伪造未来 HLC 压过 Root，且支持 `RevokeAdmin { valid_through_seq }` 精确截断历史或填 `0` 整把作废）；Pass 2 验证有效 Admin/Ticket 事件并按 `(hlc_ts, event_id)` 收敛。当本机数据读权限扩展时自动清空 `peer_catalog_cursors` 触发全量回填。
4. **四平面原语级非平权 ACL + 本机硬天花板**：
   - 将节点权限拆分为 `data`（`catalog/secrets/sessions` 读写）、`exec`（`control/run`）、`cap`（双向 `invoke`/`provide` 选择器与 `fs/http/proc/mcp/mygo_api` 五原语）与 `allow_relay`，提供 `Admin`/`Member`/`Worker`/`Observer` 四档预设及自定义与 `expires_at` 临时租期。
   - **四平面严守**：数据面按对端读权限精准裁剪（对 `Worker` 零下发、绝不泄露 `api_key` 与会话），入库端双向校验发送方与 `origin_node_id` 写权限防 CRDT 投毒；能力面（`mygo/cap/1`）叠加调用方/被调方 ACL 与目标机本地 `--cap-deny`/`--worker-mode` 硬天花板，拒绝返回 `EACCES`；执行面（`mygo/exec/1`）仅向 `exec.run` 节点做占有探测与删除门禁，离线 `Worker` 绝不阻塞 `Admin`/`Member` 跑会话或删会话；被吊销节点立即断连并在握手层永久拒入。

## 放弃的方案与原因

- **继续沿用共享 `cluster_secret` + 在应用层加白名单**：共享密钥意味着任何节点仍能伪造握手、窃听同网凭据或绕过软约束，无法提供密码学硬隔离与单点硬吊销。
- **把 `iroh` 的 Ed25519 `EndpointId` 直接复用为集群主身份**：无法满足全栈后量子身份认证要求，且未来替换或升级底层传输身份会牵连全部历史 `origin_node_id` 与 ACL 规则。
- **使用单一 `ML-DSA` 体系同时充当 Root 与 Admin，或要求离线冷钱包硬件**：Root 主印承载跨数十年的终极主权且极少签名，选用不依赖格假设的纯哈希 `SLH-DSA-SHA2-128s` 抗单家族算法风险；日常运维走口令锁盒的 `ML-DSA-65` 副章，在安全与易用间取得平衡。
- **首版实现路径前缀/命令级微规则引擎**：在 `proc.exec` 与脚本环境共存的场景下易形成虚假安全感且大幅增加策略复杂度；原语级（`fs/http/proc/mcp/mygo_api`）配合 OS 账号隔离与 `--cap-deny`/`--worker-mode` 边界清晰、可验证。

## 后果与推翻条件

- **收益**：彻底消除平权密钥的单点泄露风险；实现真正的零信任受限 `Worker` 接入（库内零会话、零模型密钥、禁反打、不拖慢主节点）、多 Admin 分权互不反杀、后量子抗 HNDL 与抗伪造，以及跨公网无需中心服务器的确定性硬吊销。
- **代价 / 边界**：`schema.sql` 升级至 v3 且放弃旧版共享密钥集群兼容（握手协议升至 `CLUSTER_WIRE_VERSION = 5`）；引入 `aws-lc-rs`、`fips205`、`argon2` 后 macOS arm64 稳定版发布二进制由 6.32 MiB 增至 8.0 MiB；所有管理操作需输入本机 Admin 口令（或 Root 助记词），`Argon2id` 解锁增加约 ~80 ms 计算延迟（已在 `spawn_blocking` 中与异步主循环隔离）。
- **何时重新评估**：若未来需要将多租户团队协作或细粒度目录沙箱作为核心产品场景，可在现有 `CapScopes` 结构上向前兼容扩展路径/工具级策略与外部 KMS/硬件密钥（如 YubiKey/Secure Enclave）封装的 Admin 锁盒。
