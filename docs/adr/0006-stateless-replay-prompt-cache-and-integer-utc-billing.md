# ADR-0006: 无状态多协议全量重放、提示词缓存优先与纯整数 UTC 计费

- **状态**：Accepted
- **日期**：2026-12-05
- **演进节点**：`21c0608`（多模态计费）→ `967df9b`（限定 UTC）→ `7eaccb9`（纯整数计费）→ `5aee860`（移除全局默认模型）→ `286cdef`（三协议适配）→ `000cd70` / `36520c3` / `af933e4` / `962dc6c`（3 断点 1h 缓存、截断自恢复、历史派生防死循环、分段 `WireMemo` 与 `cache_diff`）
- **相关位置**：`src/model.rs`、`src/media/wire.rs`、`src/pricing.rs`、`src/calls.rs`、`how-it-work/03-catalog-media-and-billing.md`

## 背景与问题

MyGo Harness 需要同时对接 OpenAI Responses、OpenAI Chat Completions 与 Anthropic Messages 三套协议，并支持会话中途换模型、切 DAG 分支、跨节点接力运行与长期精确记账。若依赖厂商服务端状态或随意改动历史与提示词前缀，不仅无法跨协议/跨节点无缝切换，还会悄悄打爆 Prompt Cache 让每轮费用翻倍。

## 决策

1. **无状态全量重放，拒绝绑定厂商服务端会话**：OpenAI Responses 强制 `store: false`（加 `include: ["reasoning.encrypted_content"]`），三套协议每轮均从本地 `active_context` 重放完整上下文；同时移除全局 `/config` 默认模型，每场会话显式绑定 `model_id`，避免多节点同步全局默认配置打架。
2. **提示词缓存优先不变量**：
   - 静态英文 `developer` 指南（`OnceLock` 缓存）置顶且**绝不注入动态时间戳或写入 `items`**；
   - **绝不回头改写旧 `items`**——连防死循环提醒（连续 3/5 步提醒、8 步自动停进 `paused`）也严格从 `active_context` 现场倒推、只附在新建 `function_call_output` 上；
   - 思考块（`reasoning`）按 `(protocol, provider_id, model_key)` 身份隔离，换模型自动跳过不可回放密文/签名防上游 `400`；
   - Anthropic 支持 `5m`/`1h` TTL 与 3 断点缓存（系统提示词 + 上轮 `input_end_position` + 本轮末尾），配合分段 `WireMemo` 增量序列化、重试请求体复用与逐槽位 FNV-1a `cache_diff` 失配归因；工具参数半途撞输出上限时安全封装为合法 JSON 报错交回模型自恢复而非炸毁会话。
3. **开单冻快照 + 纯整数 UTC `cost_nano_usd` 计费**：`PriceBook` 强制 `timezone = "UTC"`（未知年份节假日宁可留空也不猜），在 `calls::begin` 当场冻结 `pricing_snapshot` 进 `llm_calls`，收尾用纯 `u128` 十进制逐位运算精确结算到十亿分之一美元（`1 USD = 10^9 nano-USD`），零浮点误差、历史账单永不受后续调价或归档影响。

## 放弃的方案与原因

- **使用 OpenAI `previous_response_id` / 厂商服务器端对话存储**：把状态锁死在单一厂商与单一线程，彻底丧失跨模型切换、DAG 分支切换、本地审查回放与离线续聊能力。
- **在系统提示词里塞当前时间/会话动态状态，或用内存计数器做防死循环**：每次变动都击穿整条 Prompt Cache 前缀；内存计数器一重启或切节点就归零。
- **用 `f64` 浮点数算钱或引入 `chrono-tz` + `bigdecimal`**：浮点累加必有舍入漂移；`chrono-tz` 拖入整套 IANA 时区表、`bigdecimal` 拖入大整数库，纯 UTC + 定点十进制既零误差又零依赖膨胀。

## 后果与推翻条件

- **收益**：同一会话可随时在三协议、不同供应商、不同分支与不同集群节点间自由切换；Anthropic/OpenAI 前缀缓存命中率极高且掉缓存可秒级归因；花费对账精确到十亿分之一美元。
- **代价 / 边界**：每轮需要上传完整上下文（靠重试复用、`EncodedBlocks` 缓存与分段 `WireMemo` 压低本地开销）；价目表分时段规则须折算为 UTC 配置。
- **何时重新评估**：仅当某上游模型彻底取消无状态全量输入接口、强制只提供有状态线程 API 时，才需为该协议单独评估适配层。
