use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    id::{
        AttachmentId, BlockCommentId, BlockId, BranchId, CallId, CommitId, ItemId, McpServerId,
        ModelId, PointerId, ProviderId, VfsSnapshotId,
    },
    model::Protocol,
};

pub const MAX_INLINE_ITEM_PAYLOAD_BYTES: usize = 1_000_000;
pub const MAX_DELTA_BYTES: usize = 1_500_000;
pub(super) const DELTA_PAGE_LIMIT: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveContextChange {
    Unchanged,
    Appended(Option<i64>),
    Switched(Option<i64>),
    Cleared,
    Incomplete,
}

#[derive(Clone, Copy, Debug)]
pub struct McpChange {
    pub id: McpServerId,
    pub cancel_login: bool,
    pub evict_pool: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AttachmentRef {
    pub id: AttachmentId,
    pub mime_type: String,
    pub filename: String,
    pub content_hash: [u8; 32],
    pub byte_len: i64,
    pub vfs_path: Option<String>,
    #[serde(default)]
    pub blob_data: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderWire {
    pub id: ProviderId,
    pub name: String,
    pub name_ts: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub endpoint_ts: String,
    pub protocol: Protocol,
    pub protocol_ts: String,
    pub archived_at: Option<i64>,
    pub archived_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelWire {
    pub id: ModelId,
    pub provider_id: ProviderId,
    pub model_key: String,
    pub identity_ts: String,
    pub context_window_tokens: Option<i64>,
    pub context_window_ts: String,
    pub max_output_tokens: Option<i64>,
    pub max_output_ts: String,
    pub input_modalities: String,
    pub input_modalities_ts: String,
    pub reasoning_efforts: String,
    pub reasoning_efforts_ts: String,
    pub cache_ttls: String,
    pub cache_ttls_ts: String,
    pub pricing: Option<String>,
    pub pricing_ts: String,
    pub archived_at: Option<i64>,
    pub archived_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpOAuthGrantWire {
    pub generation: String,
    pub auth_config_ts: String,
    pub auth_fingerprint: String,
    pub binding: Option<String>,
    pub credentials: Option<String>,
    pub rejected: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpServerWire {
    pub id: McpServerId,
    pub name: String,
    pub name_ts: String,
    pub description: String,
    pub description_ts: String,
    pub enabled: bool,
    pub enabled_ts: String,
    pub transport: String,
    pub allowed_tools: Option<String>,
    pub allowed_tools_ts: String,
    pub config_json: String,
    pub headers_json: String,
    pub timeout_ms: i64,
    pub timeout_ts: String,
    pub headers_epoch_ts: String,
    pub headers_ts: String,
    pub auth_config_ts: String,
    pub oauth_epoch_ts: String,
    pub oauth: Option<McpOAuthGrantWire>,
    pub oauth_ts: String,
    pub deleted: bool,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionWire {
    pub id: String,
    pub content_hash: String,
    pub manifest_json: String,
    pub enabled: bool,
    pub auto_attach: bool,
    pub pin_node_id: String,
    pub config_json: String,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionFileWire {
    pub ext_id: String,
    pub path: String,
    pub content_hash: [u8; 32],
    pub byte_len: i64,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
    pub data: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtKvWire {
    pub ext_id: String,
    pub key: String,
    pub value_json: String,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BranchWire {
    pub id: BranchId,
    pub canvas_id: String,
    pub canvas_ts: String,
    pub title: String,
    pub title_ts: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: String,
    pub last_error: String,
    pub status_ts: String,
    pub model_id: String,
    pub reasoning_effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub selection_ts: String,
    pub attached_extensions_json: String,
    pub attached_extensions_ts: String,
    pub head_commit_id: Option<CommitId>,
    pub head_ts: String,
    pub deleted: bool,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LlmCallWire {
    pub id: CallId,
    pub branch_id: Option<BranchId>,
    pub model_id: ModelId,
    pub reasoning_effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub input_end_position: Option<i64>,
    pub input_head: Option<CommitId>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub status: String,
    pub upstream_response_id: Option<String>,
    pub http_status: Option<i64>,
    pub error_summary: Option<String>,
    pub raw_usage: Option<String>,
    pub input_uncached_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cache_write_1h_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub pricing_snapshot: Option<String>,
    pub cost_nano_usd: Option<i64>,
    pub request_bytes: Option<i64>,
    pub response_bytes: Option<i64>,
    pub ttfb_ms: Option<i64>,
    pub ttft_ms: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub retry_count: Option<i64>,
    pub metrics: Option<String>,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ItemWire {
    pub id: ItemId,
    pub branch_id: BranchId,
    pub kind: String,
    #[serde(skip)]
    pub payload: String,
    pub inline_payload_len: Option<u32>,
    pub payload_len: Option<u64>,
    pub payload_hash: Option<[u8; 32]>,
    pub target_id: Option<ItemId>,
    pub llm_call_id: Option<CallId>,
    pub idempotency_key: Option<String>,
    pub codemode_call_item_id: Option<ItemId>,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitWire {
    pub id: CommitId,
    pub depth: i64,
    pub kind: String,
    pub item_id: Option<ItemId>,
    pub turn_id: Option<String>,
    pub payload: String,
    pub send_to_llm: bool,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitEdgeWire {
    pub child_id: CommitId,
    pub parent_id: CommitId,
    pub ord: i64,
    pub deleted: bool,
    pub hlc_ts: String,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextPointerWire {
    pub id: PointerId,
    pub commit_id: CommitId,
    pub direction: String,
    pub target_block_id: BlockId,
    pub target_kind: String,
    pub target_title: String,
    pub snapshot_payload: String,
    pub snapshot_hash: String,
    pub comments_hash: String,
    pub watch_muted: bool,
    pub watch_ts: String,
    pub origin_node_id: String,
    pub origin_seq: i64,
    pub mut_node_id: String,
    pub mut_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitObservationWire {
    pub commit_id: CommitId,
    pub scope: String,
    pub target_key: String,
    pub seen_hash: String,
    pub comments_hash: String,
    pub meta_json: String,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnSettledWire {
    pub commit_id: CommitId,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InvalidatedWarningWire {
    pub item_id: ItemId,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VfsEntryWire {
    pub path: String,
    pub entry_type: String,
    pub mime_type: String,
    pub content_hash: Option<[u8; 32]>,
    pub byte_len: i64,
    pub updated_at: i64,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
    pub data: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VfsSnapshotWire {
    pub id: VfsSnapshotId,
    pub root_path: String,
    pub commit_id: Option<CommitId>,
    pub branch_id: Option<BranchId>,
    pub label: String,
    pub manifest_json: String,
    pub created_at: i64,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlockWire {
    pub id: BlockId,
    pub kind: String,
    pub parent_id: Option<BlockId>,
    pub parent_ts: String,
    pub order_key: String,
    pub order_ts: String,
    pub title: String,
    pub title_ts: String,
    pub props_json: String,
    pub props_ts: String,
    pub blob_hash: Option<[u8; 32]>,
    pub vfs_path: Option<String>,
    pub content_hash: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub deleted: bool,
    pub deleted_ts: String,
    pub sync_rev: i64,
    pub blob_data: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CanvasPlacementWire {
    pub canvas_id: String,
    pub target_kind: String,
    pub target_id: String,
    pub x: f64,
    pub y: f64,
    pub w: f64,
    pub h: f64,
    pub collapsed: bool,
    pub color: String,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlockCommentWire {
    pub id: BlockCommentId,
    pub block_id: BlockId,
    pub author: String,
    pub anchor_json: String,
    pub body: String,
    pub status: String,
    pub reply: String,
    pub resolved_by_commit_id: Option<CommitId>,
    pub created_at: i64,
    pub updated_at: i64,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CanvasLinkWire {
    pub canvas_id: String,
    pub from_id: String,
    pub to_id: String,
    pub label: String,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CatalogDelta {
    pub db_epoch: String,
    pub next_rev: i64,
    pub has_more: bool,
    pub providers: Vec<ProviderWire>,
    pub models: Vec<ModelWire>,
    pub mcp_servers: Vec<McpServerWire>,
    pub extensions: Vec<ExtensionWire>,
    pub extension_files: Vec<ExtensionFileWire>,
    pub ext_kv: Vec<ExtKvWire>,
    pub branches: Vec<BranchWire>,
    pub vfs_entries: Vec<VfsEntryWire>,
    pub vfs_snapshots: Vec<VfsSnapshotWire>,
    pub blocks: Vec<BlockWire>,
    pub canvas_placements: Vec<CanvasPlacementWire>,
    pub block_comments: Vec<BlockCommentWire>,
    pub canvas_links: Vec<CanvasLinkWire>,
    pub calls: Vec<LlmCallWire>,
    pub calls_vector: BTreeMap<String, i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GraphDelta {
    pub has_more: bool,
    pub attachments: Vec<AttachmentRef>,
    pub items: Vec<ItemWire>,
    pub commits: Vec<CommitWire>,
    pub commit_edges: Vec<CommitEdgeWire>,
    pub context_pointers: Vec<ContextPointerWire>,
    pub commit_observations: Vec<CommitObservationWire>,
    pub turn_settled: Vec<TurnSettledWire>,
    pub invalidated_warnings: Vec<InvalidatedWarningWire>,
    pub advanced_vector: BTreeMap<String, i64>,
    pub advanced_mut_vector: BTreeMap<String, i64>,
}

#[derive(Default)]
pub struct CatalogMergeOutcome {
    pub changed: bool,
    pub catalog_changed: bool,
    pub notify_catalog: bool,
    pub vfs_changed: bool,
    pub skills_changed: bool,
    pub blocks_changed: bool,
    pub extensions_changed: bool,
    pub mcp_changes: Vec<McpChange>,
    pub changed_branches: BTreeSet<BranchId>,
    pub resync_graph: bool,
    pub switched_branches: BTreeSet<BranchId>,
    pub deleted_branches: BTreeSet<BranchId>,
    pub revoked_peers: Vec<String>,
}

#[derive(Default)]
pub struct GraphMergeOutcome {
    pub changed: bool,
    pub layout_only: bool,
    pub reset_branches: BTreeSet<BranchId>,
    pub new_items_by_branch: BTreeMap<BranchId, Vec<ItemId>>,
    pub has_null_attachments: bool,
}

pub enum BranchMergeResult {
    Unchanged,
    Updated { deleted: bool, head_switched: bool },
}

pub(super) fn lww_take<T>(cur_val: &mut T, cur_ts: &mut String, in_val: T, in_ts: &str) -> bool {
    if in_ts > cur_ts.as_str() {
        *cur_val = in_val;
        *cur_ts = in_ts.to_owned();
        true
    } else {
        false
    }
}

pub(super) fn lww_take_pair<A, B>(
    cur_a: &mut A,
    cur_b: &mut B,
    cur_ts: &mut String,
    in_a: A,
    in_b: B,
    in_ts: &str,
) -> bool {
    if in_ts > cur_ts.as_str() {
        *cur_a = in_a;
        *cur_b = in_b;
        *cur_ts = in_ts.to_owned();
        true
    } else {
        false
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "last-write-wins helper updating three coupled fields under one HLC timestamp"
)]
pub(super) fn lww_take_triple<A, B, C>(
    cur_a: &mut A,
    cur_b: &mut B,
    cur_c: &mut C,
    cur_ts: &mut String,
    in_a: A,
    in_b: B,
    in_c: C,
    in_ts: &str,
) -> bool {
    if in_ts > cur_ts.as_str() {
        *cur_a = in_a;
        *cur_b = in_b;
        *cur_c = in_c;
        *cur_ts = in_ts.to_owned();
        true
    } else {
        false
    }
}

pub(super) fn sanitize_cache_ttl(v: Option<&str>) -> Option<String> {
    v.filter(|s| matches!(*s, "5m" | "1h")).map(str::to_owned)
}

pub(super) fn collect_bounded_metas<T>(
    rows: Vec<T>,
    seq_of: impl Fn(&T) -> i64,
    out: &mut Vec<T>,
    safe_ceiling: &mut i64,
) {
    if rows.len() == DELTA_PAGE_LIMIT
        && let Some(last) = rows.last()
    {
        *safe_ceiling = (*safe_ceiling).min(seq_of(last));
    }
    out.extend(rows);
}

pub(super) fn page_rows<K: Serialize, T>(
    conn: &Connection,
    sql: &str,
    keys: &[K],
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let keys = serde_json::to_string(keys).map_err(|e| Error::internal(e.to_string()))?;
    let mut stmt = conn.prepare_cached(sql)?;
    let ordinal = stmt.column_count() - 1;
    let mut rows = stmt
        .query_map([keys], |r| Ok((r.get::<_, i64>(ordinal)?, decode(r)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.sort_unstable_by_key(|(i, _)| *i);
    Ok(rows.into_iter().map(|(_, value)| value).collect())
}

pub(super) fn legacy_byte_lengths(sql: &str) -> String {
    let mut parts = sql.split("octet_length(");
    let mut legacy = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let (column, rest) = part
            .split_once(')')
            .expect("static octet_length(column) expression");
        legacy.push_str("length(CAST(");
        legacy.push_str(column);
        legacy.push_str(" AS BLOB))");
        legacy.push_str(rest);
    }
    legacy
}

pub(super) fn est_wire_bytes(raw_bytes: i64, fallback: usize, mul: usize, add: usize) -> usize {
    usize::try_from(raw_bytes)
        .unwrap_or(fallback)
        .saturating_mul(mul)
        .saturating_add(add)
}
