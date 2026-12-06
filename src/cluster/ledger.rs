use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Error, Result,
    id::{
        self, AttachmentId, CallId, ContextNodeId, ItemId, McpServerId, ModelId, ProfileId,
        ProviderId, SessionId,
    },
    model::Protocol,
    store::{DbTx, SessionStatus, Store, session},
};

pub const CALLS_SCOPE: &str = "calls";
pub const MAX_INLINE_ITEM_PAYLOAD_BYTES: usize = 1_000_000;
pub const MAX_DELTA_BYTES: usize = 1_500_000;
const DELTA_PAGE_LIMIT: usize = 256;
// Strict upper bound for HLC physical wall milliseconds (~36M years), preventing u64 saturation.
pub const MAX_HLC_WALL_MS: u64 = 1u64 << 60;

#[derive(Default)]
pub struct StagedSignals {
    pub gov: bool,
    pub catalog: bool,
    pub sessions: HashSet<SessionId>,
    pub peers_changed: bool,
    pub attachment_presence_changed: bool,
    pub hot_sessions_touched: bool,
}

impl StagedSignals {
    pub fn stage_gov(&mut self) {
        self.gov = true;
    }

    pub fn stage_catalog(&mut self) {
        self.catalog = true;
    }

    pub fn stage_session(&mut self, sid: SessionId) {
        self.sessions.insert(sid);
    }

    pub fn stage_peers_changed(&mut self) {
        self.peers_changed = true;
    }

    pub fn merge(&mut self, other: Self) {
        self.gov |= other.gov;
        self.catalog |= other.catalog;
        self.peers_changed |= other.peers_changed;
        self.attachment_presence_changed |= other.attachment_presence_changed;
        self.hot_sessions_touched |= other.hot_sessions_touched;
        self.sessions.extend(other.sessions);
    }

    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    pub fn clear(&mut self) {
        self.gov = false;
        self.catalog = false;
        self.sessions.clear();
        self.peers_changed = false;
        self.attachment_presence_changed = false;
        self.hot_sessions_touched = false;
    }
}

pub fn session_scope(sid: SessionId) -> String {
    format!("session:{sid}")
}

pub fn session_mut_scope(sid: SessionId) -> String {
    format!("session_mut:{sid}")
}

#[derive(Default)]
pub struct HlcClock {
    wall_ms: u64,
    logical: u32,
    high_water: String,
    persisted: bool,
}

fn valid_hlc_node_part(node: &str) -> bool {
    !node.is_empty() && node.len() <= 128 && node.bytes().all(|b| b.is_ascii_graphic())
}

#[inline]
fn hlc_in_bounds(wall_ms: u64, logical: u32) -> bool {
    wall_ms < MAX_HLC_WALL_MS && !(wall_ms == MAX_HLC_WALL_MS - 1 && logical == u32::MAX)
}

fn parse_hlc(ts: &str) -> Option<(u64, u32)> {
    let b = ts.as_bytes();
    if b.len() < 27 || b.len() > 154 || b[16] != b':' || b[25] != b':' {
        return None;
    }
    let valid_hex = |slice: &[u8]| slice.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
    if !valid_hex(&b[..16]) || !valid_hex(&b[17..25]) {
        return None;
    }
    if !valid_hlc_node_part(&ts[26..]) {
        return None;
    }
    let wall_ms = u64::from_str_radix(&ts[..16], 16).ok()?;
    let logical = u32::from_str_radix(&ts[17..25], 16).ok()?;
    // Reject wall_ms at/above MAX_HLC_WALL_MS and the final slot before MAX_HLC_WALL_MS so a
    // strictly monotonic successor is always representable.
    if !hlc_in_bounds(wall_ms, logical) {
        return None;
    }
    Some((wall_ms, logical))
}

fn hlc_parts(ts: &str) -> Result<(u64, u32)> {
    if ts.is_empty() {
        return Ok((0, 0));
    }
    parse_hlc(ts).ok_or_else(|| Error::bad("invalid HLC timestamp"))
}

pub fn hlc_wall_ms(ts: &str) -> Result<u64> {
    let (wall_ms, _) = hlc_parts(ts)?;
    Ok(wall_ms)
}

impl HlcClock {
    pub fn observe(&mut self, conn: &Connection, ts: &str) -> Result<()> {
        let parts = hlc_parts(ts)?;
        if ts > self.high_water.as_str() {
            (self.wall_ms, self.logical) = parts;
            ts.clone_into(&mut self.high_water);
            self.persisted = false;
        }
        self.persist(conn)
    }

    pub fn drift_ms(&self) -> i64 {
        if self.wall_ms == 0 {
            return 0;
        }
        let now = chrono::Utc::now().timestamp_millis();
        (self.wall_ms as i64).saturating_sub(now)
    }

    pub fn tick(&mut self, conn: &Connection, node_id: &str) -> Result<String> {
        if !valid_hlc_node_part(node_id) {
            return Err(Error::bad("invalid local node_id for HLC"));
        }
        let raw_now = u64::try_from(chrono::Utc::now().timestamp_millis().max(0)).unwrap_or(0);
        if raw_now >= MAX_HLC_WALL_MS {
            return Err(Error::internal("system clock exceeds HLC upper bound"));
        }
        let (next_wall, next_logical) = if raw_now > self.wall_ms {
            (raw_now, 0)
        } else if self.logical < u32::MAX {
            (self.wall_ms, self.logical + 1)
        } else {
            let next_wall = self
                .wall_ms
                .checked_add(1)
                .ok_or_else(|| Error::internal("HLC timestamp space exhausted"))?;
            (next_wall, 0)
        };
        if !hlc_in_bounds(next_wall, next_logical) {
            return Err(Error::internal("HLC timestamp space exhausted"));
        }
        self.wall_ms = next_wall;
        self.logical = next_logical;
        let ts = format!("{next_wall:016x}:{next_logical:08x}:{node_id}");
        ts.clone_into(&mut self.high_water);
        self.persisted = false;
        self.persist(conn)?;
        Ok(ts)
    }

    fn persist(&mut self, conn: &Connection) -> Result<()> {
        if !self.persisted {
            conn.prepare_cached(
                "UPDATE local_node SET hlc_high_water=?1 WHERE id=1 AND hlc_high_water < ?1",
            )?
            .execute([&self.high_water])?;
            self.persisted = true;
        }
        Ok(())
    }

    // Keep the clock monotonic, but retry its disk write after a rollback.
    pub fn invalidate_persisted(&mut self) {
        self.persisted = false;
    }

    pub fn seed_from_db(&mut self, conn: &Connection) -> Result<()> {
        let ts: String = conn.query_row(
            "SELECT hlc_high_water FROM local_node WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        (self.wall_ms, self.logical) = hlc_parts(&ts)?;
        self.high_water = ts;
        self.persisted = true;
        Ok(())
    }
}

pub fn current_catalog_rev(conn: &Connection) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT catalog_rev FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?)
}

pub fn next_catalog_rev(conn: &Connection) -> Result<i64> {
    Ok(conn
        .prepare_cached("UPDATE local_node SET catalog_rev = catalog_rev + 1 WHERE id=1 RETURNING catalog_rev")?
        .query_row([], |r| r.get(0))?)
}

pub fn next_origin_seq(conn: &Connection, scope: &str, node_id: &str) -> Result<i64> {
    let seq: i64 = conn
        .prepare_cached(
            "INSERT INTO sync_vectors(scope, node_id, seq) VALUES(?1, ?2, 1)
             ON CONFLICT(scope, node_id) DO UPDATE SET seq = sync_vectors.seq + 1
             RETURNING seq",
        )?
        .query_row(params![scope, node_id], |r| r.get(0))?;
    Ok(seq)
}

pub fn advance_vector(conn: &Connection, scope: &str, node_id: &str, seq: i64) -> Result<()> {
    if seq <= 0 || node_id.is_empty() {
        return Ok(());
    }
    conn.prepare_cached(
        "INSERT INTO sync_vectors(scope, node_id, seq) VALUES(?1, ?2, ?3)
         ON CONFLICT(scope, node_id) DO UPDATE SET seq = max(sync_vectors.seq, excluded.seq)",
    )?
    .execute(params![scope, node_id, seq])?;
    Ok(())
}

pub fn read_vector(conn: &Connection, scope: &str) -> Result<BTreeMap<String, i64>> {
    let mut stmt = conn.prepare_cached(
        "SELECT node_id, seq FROM sync_vectors WHERE scope = ?1 ORDER BY node_id",
    )?;
    let rows = stmt
        .query_map([scope], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    Ok(rows)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BranchHead {
    pub head_id: ContextNodeId,
    pub depth: i64,
    pub last_item_id: Option<ItemId>,
    pub origin_node_id: String,
}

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

pub(crate) fn auth_config_fingerprint(transport: &str, config_json: &str) -> String {
    let val = serde_json::from_str::<Value>(config_json).unwrap_or(Value::Null);
    let url = val.get("url").and_then(Value::as_str).unwrap_or("");
    let oauth = val.get("oauth").cloned().unwrap_or(Value::Null);
    let canonical = json!({
        "transport": transport,
        "url": url,
        "oauth": oauth,
    });
    let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
    blake3::hash(&bytes).to_hex().to_string()
}

fn canonical_json_object(raw: &str) -> (serde_json::Map<String, Value>, String) {
    let map = serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let encoded = serde_json::to_string(&Value::Object(map.clone())).unwrap_or_else(|_| "{}".into());
    (map, encoded)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AttachmentRef {
    pub id: AttachmentId,
    pub mime_type: String,
    pub content_hash: [u8; 32],
    pub byte_len: i64,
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
pub struct ProfileWire {
    pub id: ProfileId,
    pub name: String,
    pub name_ts: String,
    pub description: String,
    pub description_ts: String,
    pub model_id: ModelId,
    pub reasoning_effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub selection_ts: String,
    pub system_blocks_json: String,
    pub system_blocks_ts: String,
    pub content_blocks_json: String,
    pub content_blocks_ts: String,
    pub extensions_json: String,
    pub extensions_ts: String,
    pub deleted: bool,
    pub deleted_ts: String,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionWire {
    pub id: String,
    pub content_hash: String,
    pub manifest_json: String,
    pub enabled_default: bool,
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
    pub content: Vec<u8>,
    pub deleted: bool,
    pub hlc_ts: String,
    pub sync_rev: i64,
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
pub struct SessionWire {
    pub id: SessionId,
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
    pub profile_id: Option<ProfileId>,
    pub extensions_json: String,
    pub extensions_ts: String,
    pub active_head: Option<ContextNodeId>,
    pub active_head_ts: String,
    pub deleted: bool,
    pub sync_rev: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LlmCallWire {
    pub id: CallId,
    pub session_id: Option<SessionId>,
    pub model_id: ModelId,
    pub reasoning_effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub input_end_position: Option<i64>,
    pub input_head: Option<ContextNodeId>,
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
    pub session_id: SessionId,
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
pub struct ContextNodeWire {
    pub id: ContextNodeId,
    pub session_id: SessionId,
    pub parent_id: Option<ContextNodeId>,
    pub depth: i64,
    pub kind: String,
    pub item_id: Option<ItemId>,
    pub turn_group_id: Option<String>,
    pub payload: String,
    pub send_to_llm: bool,
    pub payload_ts: String,
    pub mut_node_id: String,
    pub mut_seq: i64,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextEdgeWire {
    pub session_id: SessionId,
    pub child_id: ContextNodeId,
    pub parent_id: ContextNodeId,
    pub ord: i64,
    pub deleted: bool,
    pub hlc_ts: String,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeLayoutWire {
    pub session_id: SessionId,
    pub node_id: String,
    pub x: f64,
    pub y: f64,
    pub collapsed: bool,
    pub color: String,
    pub hlc_ts: String,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnSettledWire {
    pub context_node_id: ContextNodeId,
    pub session_id: SessionId,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InvalidatedWarningWire {
    pub item_id: ItemId,
    pub session_id: SessionId,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrunedContextNodeWire {
    pub context_node_id: ContextNodeId,
    pub session_id: SessionId,
    pub origin_node_id: String,
    pub origin_seq: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CatalogDelta {
    pub db_epoch: String,
    pub next_rev: i64,
    pub has_more: bool,
    pub providers: Vec<ProviderWire>,
    pub models: Vec<ModelWire>,
    pub mcp_servers: Vec<McpServerWire>,
    pub profiles: Vec<ProfileWire>,
    pub extensions: Vec<ExtensionWire>,
    pub extension_files: Vec<ExtensionFileWire>,
    pub ext_kv: Vec<ExtKvWire>,
    pub sessions: Vec<SessionWire>,
    pub calls: Vec<LlmCallWire>,
    pub calls_vector: BTreeMap<String, i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionDelta {
    pub session_id: SessionId,
    pub deleted: bool,
    pub has_more: bool,
    pub attachments: Vec<AttachmentRef>,
    pub items: Vec<ItemWire>,
    pub context_nodes: Vec<ContextNodeWire>,
    pub context_edges: Vec<ContextEdgeWire>,
    pub node_layout: Vec<NodeLayoutWire>,
    pub turn_settled: Vec<TurnSettledWire>,
    pub invalidated_warnings: Vec<InvalidatedWarningWire>,
    pub pruned_context_nodes: Vec<PrunedContextNodeWire>,
    pub advanced_vector: BTreeMap<String, i64>,
    pub advanced_mut_vector: BTreeMap<String, i64>,
}

#[derive(Default)]
pub struct CatalogMergeOutcome {
    pub changed: bool,
    pub catalog_changed: bool,
    pub notify_catalog: bool,
    pub mcp_changes: Vec<McpChange>,
    pub touched_sessions: Vec<SessionId>,
    pub changed_sessions: BTreeSet<SessionId>,
    pub resync_sessions: BTreeSet<SessionId>,
    pub switched_sessions: BTreeSet<SessionId>,
    pub deleted_sessions: BTreeSet<SessionId>,
    pub revoked_peers: Vec<String>,
}

#[derive(Default)]
pub struct SessionMergeOutcome {
    pub changed: bool,
    pub deleted: bool,
    pub reset_view: bool,
    pub out_of_order_view: bool,
    pub catalog_changed: bool,
    pub new_items: Vec<ItemId>,
    pub has_null_attachments: bool,
}

fn lww_take<T>(cur_val: &mut T, cur_ts: &mut String, in_val: T, in_ts: &str) -> bool {
    if in_ts > cur_ts.as_str() {
        *cur_val = in_val;
        *cur_ts = in_ts.to_owned();
        true
    } else {
        false
    }
}

fn lww_take_pair<A, B>(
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

fn lww_take_triple<A, B, C>(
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

fn sanitize_cache_ttl(v: Option<&str>) -> Option<String> {
    v.filter(|s| matches!(*s, "5m" | "1h")).map(str::to_owned)
}

pub fn touch_hot_session(tx: &mut DbTx<'_>, sid: SessionId, now: i64) -> Result<()> {
    tx.prepare_cached(
        "INSERT INTO sync_hot_sessions(session_id,last_active_at) VALUES(?1,?2)
         ON CONFLICT(session_id) DO UPDATE SET last_active_at=max(last_active_at,excluded.last_active_at)",
    )?.execute(params![sid, now])?;
    tx.staged.hot_sessions_touched = true;
    Ok(())
}

pub fn mark_hot_session_dirty(conn: &Connection, sid: SessionId) -> Result<()> {
    conn.prepare_cached("UPDATE sync_hot_sessions SET dirty=1 WHERE session_id=?1")?
        .execute([sid])?;
    Ok(())
}

pub fn clear_hot_session_dirty(conn: &Connection, sid: SessionId) -> Result<()> {
    conn.prepare_cached("UPDATE sync_hot_sessions SET dirty=0 WHERE session_id=?1 AND dirty=1")?
        .execute([sid])?;
    Ok(())
}

pub fn is_hot_session(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sync_hot_sessions WHERE session_id=?1")?
        .exists([sid])?)
}

pub fn is_hot_session_clean(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sync_hot_sessions WHERE session_id=?1 AND dirty=0")?
        .exists([sid])?)
}

pub fn list_dirty_hot_sessions(conn: &Connection) -> Result<Vec<SessionId>> {
    Ok(conn
        .prepare_cached(
            "SELECT h.session_id FROM sync_hot_sessions h JOIN sessions s ON s.id=h.session_id
         WHERE s.deleted=0 AND h.dirty=1 ORDER BY h.session_id",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn list_hot_sessions(conn: &Connection) -> Result<Vec<SessionId>> {
    Ok(conn
        .prepare_cached(
            "SELECT h.session_id FROM sync_hot_sessions h JOIN sessions s ON s.id=h.session_id
         WHERE s.deleted=0 ORDER BY h.last_active_at DESC, h.session_id",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

const MAX_HOT_SYNC_SESSIONS: usize = 64;

pub fn evict_cold_sync_sessions(s: &Store) -> Result<()> {
    let count = s
        .conn
        .prepare_cached("SELECT count(*) FROM sync_hot_sessions")?
        .query_row([], |r| r.get::<_, i64>(0))? as usize;
    if count <= MAX_HOT_SYNC_SESSIONS {
        return Ok(());
    }
    let mut stmt = s.conn.prepare_cached(
        "SELECT h.session_id FROM sync_hot_sessions h
         WHERE NOT EXISTS(SELECT 1 FROM sessions s WHERE s.id=h.session_id AND s.local_status IN ('running','pausing'))
           AND NOT EXISTS(SELECT 1 FROM pending_inputs p WHERE p.session_id=h.session_id)
         ORDER BY h.last_active_at, h.session_id",
    )?;
    let mut evicted = Vec::new();
    for row in stmt.query_map([], |r| r.get(0))? {
        let sid = row?;
        if !s.is_local_busy(sid) && !s.streams.has_session_subscribers(sid) {
            evicted.push(sid);
            if evicted.len() == count - MAX_HOT_SYNC_SESSIONS {
                break;
            }
        }
    }
    if !evicted.is_empty() {
        s.conn.prepare_cached("DELETE FROM sync_hot_sessions WHERE session_id IN (SELECT value FROM json_each(?1))")?
            .execute([json!(evicted)])?;
    }
    Ok(())
}

pub fn touch_session_body(tx: &mut DbTx<'_>, sid: SessionId) -> Result<()> {
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached("UPDATE sessions SET sync_rev=?2 WHERE id=?1 AND deleted=0")?
        .execute(params![sid, rev])?;
    tx.stage_catalog();
    Ok(())
}

pub(crate) fn branch_head_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<BranchHead> {
    Ok(BranchHead {
        head_id: r.get(0)?,
        depth: r.get(1)?,
        last_item_id: r.get(2)?,
        origin_node_id: r.get(3)?,
    })
}

pub fn list_session_leaves(conn: &Connection, sid: SessionId) -> Result<Vec<BranchHead>> {
    // Sort full rows from the primary key to avoid fetching each leaf again by head_id.
    let mut stmt = conn.prepare_cached(
        "SELECT head_id, depth, last_item_id, origin_node_id
         FROM session_leaves
         WHERE session_id = ?1
         ORDER BY +depth DESC, head_id DESC",
    )?;
    let rows = stmt
        .query_map([sid], branch_head_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub fn has_pruned_context_nodes(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM pruned_context_nodes WHERE session_id=?1)")?
        .query_row([sid], |r| r.get(0))?)
}

fn load_pruned_roots(conn: &Connection, sid: SessionId) -> Result<HashSet<ContextNodeId>> {
    let mut stmt =
        conn.prepare_cached("SELECT context_node_id FROM pruned_context_nodes WHERE session_id=?1")?;
    let rows = stmt
        .query_map([sid], |r| r.get(0))?
        .collect::<rusqlite::Result<HashSet<ContextNodeId>>>()?;
    Ok(rows)
}

fn is_node_pruned_in_map(
    start: ContextNodeId,
    pruned_roots: &HashSet<ContextNodeId>,
    parents_of: &HashMap<ContextNodeId, Vec<ContextNodeId>>,
    memo: &mut HashMap<ContextNodeId, bool>,
) -> bool {
    fn dfs(
        u: ContextNodeId,
        pruned_roots: &HashSet<ContextNodeId>,
        parents_of: &HashMap<ContextNodeId, Vec<ContextNodeId>>,
        memo: &mut HashMap<ContextNodeId, bool>,
        visiting: &mut HashSet<ContextNodeId>,
    ) -> bool {
        if let Some(&res) = memo.get(&u) {
            return res;
        }
        if pruned_roots.is_empty() {
            memo.insert(u, false);
            return false;
        }
        if pruned_roots.contains(&u) {
            memo.insert(u, true);
            return true;
        }
        if !visiting.insert(u) {
            return false;
        }
        let mut pruned = false;
        if let Some(ps) = parents_of.get(&u) {
            for &p in ps {
                if dfs(p, pruned_roots, parents_of, memo, visiting) {
                    pruned = true;
                    break;
                }
            }
        }
        visiting.remove(&u);
        memo.insert(u, pruned);
        pruned
    }
    let mut visiting = HashSet::new();
    dfs(start, pruned_roots, parents_of, memo, &mut visiting)
}

pub fn is_node_pruned(conn: &Connection, sid: SessionId, head_id: ContextNodeId) -> Result<bool> {
    if !has_pruned_context_nodes(conn, sid)? {
        return Ok(false);
    }
    let pruned_roots = load_pruned_roots(conn, sid)?;
    let mut edge_stmt = conn.prepare_cached(
        "SELECT parent_id FROM context_edges WHERE session_id=?1 AND child_id=?2 AND deleted=0",
    )?;
    let mut node_stmt =
        conn.prepare_cached("SELECT parent_id FROM context_nodes WHERE id=?1 AND session_id=?2")?;
    let mut queue = std::collections::VecDeque::new();
    let mut visited = HashSet::new();
    queue.push_back(head_id);
    while let Some(nid) = queue.pop_front() {
        if pruned_roots.contains(&nid) {
            return Ok(true);
        }
        if !visited.insert(nid) {
            continue;
        }
        let mut parents: Vec<ContextNodeId> = edge_stmt
            .query_map(params![sid, nid], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if parents.is_empty()
            && let Some(p) = node_stmt
                .query_row(params![nid, sid], |r| r.get::<_, Option<ContextNodeId>>(0))
                .optional()?
                .flatten()
        {
            parents.push(p);
        }
        for p in parents {
            if !visited.contains(&p) {
                queue.push_back(p);
            }
        }
    }
    Ok(false)
}

type LeafNode = (ContextNodeId, Option<ContextNodeId>, i64, Option<ItemId>, String);

struct SessionTopology {
    rows: Vec<LeafNode>,
    parents_of: HashMap<ContextNodeId, Vec<ContextNodeId>>,
}

impl SessionTopology {
    fn load(conn: &Connection, sid: SessionId) -> Result<Self> {
        let mut stmt = conn.prepare_cached(
            "SELECT id, parent_id, depth, item_id, origin_node_id
         FROM context_nodes
         WHERE session_id=?1",
        )?;
        let rows: Vec<LeafNode> = stmt
            .query_map([sid], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut edges_map: HashMap<ContextNodeId, Vec<ContextNodeId>> = HashMap::new();
        {
            let mut estmt = conn.prepare_cached(
                "SELECT child_id, parent_id FROM context_edges
                 WHERE session_id=?1 AND deleted=0
                 ORDER BY child_id, ord ASC, parent_id ASC",
            )?;
            let mut erows = estmt.query([sid])?;
            while let Some(r) = erows.next()? {
                edges_map.entry(r.get(0)?).or_default().push(r.get(1)?);
            }
        }
        let mut parents_of = HashMap::with_capacity(rows.len());
        for (id, parent_id, ..) in &rows {
            let ps = match edges_map.remove(id) {
                Some(list) if !list.is_empty() => list,
                _ => parent_id.into_iter().copied().collect(),
            };
            parents_of.insert(*id, ps);
        }
        Ok(Self { rows, parents_of })
    }
}

pub fn rebuild_session_leaves(conn: &Connection, sid: SessionId) -> Result<()> {
    rebuild_leaves_from(conn, sid, SessionTopology::load(conn, sid)?)
}

fn rebuild_leaves_from(conn: &Connection, sid: SessionId, topology: SessionTopology) -> Result<()> {
    let pruned_roots = load_pruned_roots(conn, sid)?;
    let SessionTopology { rows, parents_of } = topology;
    let mut memo: HashMap<ContextNodeId, bool> = HashMap::with_capacity(rows.len());
    let mut parents_with_unpruned_children: HashSet<ContextNodeId> = HashSet::new();

    for (id, ..) in &rows {
        let pruned = is_node_pruned_in_map(*id, &pruned_roots, &parents_of, &mut memo);
        if !pruned
            && let Some(ps) = parents_of.get(id)
        {
            for &pid in ps {
                parents_with_unpruned_children.insert(pid);
            }
        }
    }

    conn.prepare_cached("DELETE FROM session_leaves WHERE session_id=?")?
        .execute([sid])?;
    let mut ins = conn.prepare_cached(
        "INSERT INTO session_leaves(session_id, head_id, depth, last_item_id, origin_node_id)
         VALUES(?1, ?2, ?3, ?4, ?5)",
    )?;
    for (id, _, depth, item_id, origin_node_id) in rows {
        if memo.get(&id).copied() == Some(false)
            && !parents_with_unpruned_children.contains(&id)
        {
            ins.execute(params![sid, id, depth, item_id, origin_node_id])?;
        }
    }
    Ok(())
}

fn ensure_active_head_not_pruned(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    extension: Option<(ContextNodeId, ContextNodeId)>,
) -> Result<bool> {
    if !has_pruned_context_nodes(tx, sid)? {
        return Ok(false);
    }
    let active_head: Option<ContextNodeId> = tx
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    let Some(cur_head) = active_head else {
        return Ok(false);
    };
    if extension.is_some_and(|(parent, tip)| cur_head == parent || cur_head == tip)
        || !is_node_pruned(tx, sid, cur_head)?
    {
        return Ok(false);
    }
    let fallback: Option<ContextNodeId> = tx
        .prepare_cached(
            "SELECT head_id FROM session_leaves
             WHERE session_id=?1
             ORDER BY depth DESC, head_id DESC LIMIT 1",
        )?
        .query_row([sid], |r| r.get(0))
        .optional()?;
    // Advance active_head_ts with a strictly monotonic HLC and bump sync_rev so concurrent
    // fallback picks on different peers totally order and converge under LWW.
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "UPDATE sessions SET active_head=?2, active_head_ts=?3, sync_rev=?4
         WHERE id=?1 AND deleted=0",
    )?
    .execute(params![sid, fallback, ts, rev])?;
    tx.stage_catalog();
    Ok(true)
}

pub fn prune_session_branch(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    target_head: ContextNodeId,
) -> Result<ContextNodeId> {
    let conn = tx.conn;
    let cur_sess = session(conn, sid)?;
    if matches!(
        cur_sess.status,
        SessionStatus::Running | SessionStatus::Pausing
    ) {
        return Err(Error::conflict("pause the session before deleting a branch"));
    }
    let exists: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM context_nodes WHERE id=?1 AND session_id=?2)")?
        .query_row(params![target_head, sid], |r| r.get(0))?;
    if !exists || is_node_pruned(conn, sid, target_head)? {
        return Err(Error(StatusCode::NOT_FOUND, "branch not found".into()));
    }
    let leaves = list_session_leaves(conn, sid)?;
    if !leaves.iter().any(|l| l.head_id == target_head) {
        return Err(Error::conflict("target node is not a branch leaf"));
    }
    if cur_sess.active_head == Some(target_head) {
        return Err(Error::conflict(
            "cannot delete the active branch; switch branches first or delete the session",
        ));
    }
    if leaves.len() <= 1 {
        return Err(Error::conflict(
            "cannot delete the only branch; delete the session instead",
        ));
    }

    let topology = SessionTopology::load(conn, sid)?;
    let parents_of = &topology.parents_of;

    let mut protected = HashSet::new();
    let mut queue: std::collections::VecDeque<ContextNodeId> = leaves
        .iter()
        .filter(|l| l.head_id != target_head)
        .map(|l| l.head_id)
        .collect();
    if let Some(ah) = cur_sess.active_head
        && ah != target_head
    {
        queue.push_back(ah);
    }
    while let Some(nid) = queue.pop_front() {
        if !protected.insert(nid) {
            continue;
        }
        if let Some(ps) = parents_of.get(&nid) {
            for &p in ps {
                if !protected.contains(&p) {
                    queue.push_back(p);
                }
            }
        }
    }

    let mut prune_root = target_head;
    let mut seen = HashSet::new();
    seen.insert(prune_root);
    while let Some(ps) = parents_of.get(&prune_root) {
        if ps.len() != 1 {
            break;
        }
        let parent = ps[0];
        if protected.contains(&parent) || !seen.insert(parent) {
            break;
        }
        prune_root = parent;
    }

    let origin_seq = next_origin_seq(conn, &session_scope(sid), tx.node_id)?;
    conn.prepare_cached(
        "INSERT INTO pruned_context_nodes(context_node_id, session_id, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, ?4)
         ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
    )?
    .execute(params![prune_root, sid, tx.node_id, origin_seq])?;

    tx.invalidate_validation(sid);
    rebuild_leaves_from(conn, sid, topology)?;
    touch_session_body(tx, sid)?;
    tx.stage_session(sid);
    Ok(prune_root)
}

pub fn node_branch_complete(
    conn: &Connection,
    sid: SessionId,
    head_id: ContextNodeId,
) -> Result<bool> {
    Ok(crate::graph::project_branch(conn, sid, head_id)?.is_some())
}

pub fn session_branch_complete(conn: &Connection, sid: SessionId) -> Result<bool> {
    let row: Option<(bool, Option<ContextNodeId>)> = conn
        .prepare_cached("SELECT deleted, active_head FROM sessions WHERE id=?")?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((deleted, active_head)) = row else {
        return Ok(true);
    };
    if deleted {
        return Ok(false);
    }
    let Some(head_id) = active_head else {
        return Ok(true);
    };
    node_branch_complete(conn, sid, head_id)
}

pub fn reconcile_active_context(tx: &mut DbTx<'_>, sid: SessionId) -> Result<ActiveContextChange> {
    let mut proof = tx.validation_cache.materialized_tip;
    let change = reconcile_active_context_inner(tx.conn, sid, &mut proof)?;
    match change {
        ActiveContextChange::Switched(Some(prefix)) | ActiveContextChange::Appended(Some(prefix)) => {
            tx.validation_cache.truncate_to(sid, prefix);
        }
        ActiveContextChange::Appended(None)
        | ActiveContextChange::Switched(None)
        | ActiveContextChange::Cleared
        | ActiveContextChange::Incomplete => tx.invalidate_validation(sid),
        ActiveContextChange::Unchanged => {}
    }
    if matches!(
        change,
        ActiveContextChange::Switched(_) | ActiveContextChange::Appended(_)
    ) {
        tx.validation_cache.materialized_tip = proof;
    }
    Ok(change)
}

fn reconcile_active_context_inner(
    conn: &Connection,
    sid: SessionId,
    proof: &mut Option<(SessionId, ContextNodeId)>,
) -> Result<ActiveContextChange> {
    let row: Option<(bool, Option<ContextNodeId>)> = conn
        .prepare_cached("SELECT deleted, active_head FROM sessions WHERE id=?")?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let active_head = match row {
        Some((false, Some(head_id))) => head_id,
        _ => {
            let deleted = conn
                .prepare_cached("DELETE FROM active_context WHERE session_id=?")?
                .execute([sid])?;
            let sys_deleted = conn
                .prepare_cached("DELETE FROM active_system_blocks WHERE session_id=?")?
                .execute([sid])?;
            return Ok(if deleted > 0 || sys_deleted > 0 {
                ActiveContextChange::Cleared
            } else {
                ActiveContextChange::Unchanged
            });
        }
    };
    let change = crate::graph::materialize_projection(conn, sid, active_head)?;
    if matches!(
        change,
        ActiveContextChange::Appended(_)
            | ActiveContextChange::Switched(_)
            | ActiveContextChange::Unchanged
    ) {
        *proof = Some((sid, active_head));
    }
    Ok(change)
}

pub fn reconcile_idempotency_key(conn: &Connection, sid: SessionId, key: &str) -> Result<()> {
    for kind in ["user_message", "external_event"] {
        let settled_or_withdrawn: bool = conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM items i
                    WHERE i.session_id=?1 AND i.idempotency_key=?2 AND i.kind=?3
                      AND (EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=i.id)
                           OR (?3='user_message' AND EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.session_id=?1 AND w.kind='withdrawal' AND w.target_id=i.id))
                           OR (?3='external_event' AND json_extract(i.payload,'$.notify') != 1))
                )",
            )?
            .query_row(params![sid, key, kind], |r| r.get(0))?;
        conn.prepare_cached(
            "DELETE FROM pending_inputs
             WHERE session_id=?1
               AND item_id IN (SELECT id FROM items WHERE session_id=?1 AND idempotency_key=?2 AND kind=?3)",
        )?
        .execute(params![sid, key, kind])?;
        if !settled_or_withdrawn {
            conn.prepare_cached(
                "INSERT INTO pending_inputs(session_id, item_id, kind)
                 SELECT ?1, id, ?3 FROM items
                 WHERE session_id=?1 AND idempotency_key=?2 AND kind=?3
                   AND (?3!='external_event' OR json_extract(payload,'$.notify')=1)
                 ORDER BY id ASC LIMIT 1
                 ON CONFLICT(session_id, item_id) DO NOTHING",
            )?
            .execute(params![sid, key, kind])?;
        }
    }
    Ok(())
}

enum PendingKeys {
    Immediate,
    // One fixed-size ID per affected item in this bounded wire page, even for large stored keys.
    Page(HashSet<ItemId>),
}

impl PendingKeys {
    fn reconcile(&mut self, conn: &Connection, sid: SessionId, id: ItemId) -> Result<bool> {
        match self {
            Self::Immediate => {
                let key: Option<String> = conn
                    .prepare_cached(
                        "SELECT idempotency_key FROM items WHERE id=?1 AND session_id=?2",
                    )?
                    .query_row(params![id, sid], |r| r.get(0))
                    .optional()?
                    .flatten();
                if let Some(key) = key {
                    reconcile_idempotency_key(conn, sid, &key)?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            Self::Page(ids) => {
                let keyed = conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND session_id=?2 AND idempotency_key IS NOT NULL)",
                )?.query_row(params![id, sid], |r| r.get(0))?;
                if keyed {
                    ids.insert(id);
                }
                Ok(keyed)
            }
        }
    }

    fn finish(self, conn: &Connection, sid: SessionId) -> Result<()> {
        if let Self::Page(ids) = self
            && !ids.is_empty()
        {
            let mut stmt = conn.prepare_cached(
                "SELECT DISTINCT i.idempotency_key FROM json_each(?1) j CROSS JOIN items i
                 WHERE i.id=j.value AND i.session_id=?2 AND i.idempotency_key IS NOT NULL",
            )?;
            let mut rows = stmt.query(params![
                serde_json::to_string(&ids).map_err(|e| Error::internal(e.to_string()))?,
                sid
            ])?;
            while let Some(row) = rows.next()? {
                reconcile_idempotency_key(conn, sid, &row.get::<_, String>(0)?)?;
            }
        }
        Ok(())
    }
}

pub fn on_item_inserted(
    conn: &Connection,
    sid: SessionId,
    id: ItemId,
    kind: &str,
    payload: &Value,
    target_id: Option<ItemId>,
) -> Result<()> {
    on_item_inserted_with_keys(
        conn,
        sid,
        id,
        kind,
        payload,
        target_id,
        &mut PendingKeys::Immediate,
    )
}

fn on_item_inserted_with_keys(
    conn: &Connection,
    sid: SessionId,
    id: ItemId,
    kind: &str,
    payload: &Value,
    target_id: Option<ItemId>,
    keys: &mut PendingKeys,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO unattached_items(session_id, item_id) SELECT ?1, ?2
         WHERE NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?1 AND item_id=?2)",
    )?
    .execute(params![sid, id])?;
    let mut att_refs = HashSet::new();
    collect_attachment_ids_from_value(payload, &mut att_refs);
    if !att_refs.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO item_attachments(session_id, item_id, attachment_id)
             VALUES(?1, ?2, ?3)
             ON CONFLICT(attachment_id, session_id, item_id) DO NOTHING",
        )?;
        for aid in att_refs {
            stmt.execute(params![sid, id, aid])?;
        }
    }
    match kind {
        "user_message" => {
            if !keys.reconcile(conn, sid, id)? {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(session_id, item_id, kind)
                     SELECT ?1, ?2, 'user_message'
                     WHERE NOT EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.session_id=?1 AND w.kind='withdrawal' AND w.target_id=?2)
                       AND NOT EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=?2)
                     ON CONFLICT(session_id, item_id) DO NOTHING",
                )?
                .execute(params![sid, id])?;
            }
        }
        "codemode_event" => {
            if payload.get("notify").and_then(Value::as_bool) == Some(true) {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(session_id, item_id, kind)
                     SELECT ?1, ?2, 'codemode_event'
                     WHERE NOT EXISTS(SELECT 1 FROM invalidated_warnings iw WHERE iw.item_id=?2)
                       AND NOT EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=?2)
                     ON CONFLICT(session_id, item_id) DO NOTHING",
                )?
                .execute(params![sid, id])?;
            }
        }
        "external_event" => {
            if payload.get("notify").and_then(Value::as_bool) == Some(true)
                && !keys.reconcile(conn, sid, id)?
            {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(session_id, item_id, kind)
                     SELECT ?1, ?2, 'external_event'
                     WHERE NOT EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=?2)
                     ON CONFLICT(session_id, item_id) DO NOTHING",
                )?
                .execute(params![sid, id])?;
            }
        }
        "withdrawal" => {
            if let Some(target) = target_id {
                if !keys.reconcile(conn, sid, target)? {
                    conn.prepare_cached(
                        "DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2",
                    )?
                    .execute(params![sid, target])?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn on_context_node_inserted(
    conn: &Connection,
    sid: SessionId,
    id: ContextNodeId,
    parent_id: Option<ContextNodeId>,
    depth: i64,
    item_id: Option<ItemId>,
    origin_node_id: &str,
    defer_leaf_rebuild: bool,
    keys: &mut PendingKeys,
) -> Result<()> {
    if let Some(iid) = item_id {
        conn.prepare_cached("DELETE FROM unattached_items WHERE session_id=?1 AND item_id=?2")?
            .execute(params![sid, iid])?;
        if !keys.reconcile(conn, sid, iid)? {
            conn.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?
                .execute(params![sid, iid])?;
        }
    }
    if defer_leaf_rebuild {
        return Ok(());
    }
    if let Some(pid) = parent_id {
        conn.prepare_cached("DELETE FROM session_leaves WHERE session_id=?1 AND head_id=?2")?
            .execute(params![sid, pid])?;
    }
    conn.prepare_cached(
        "INSERT INTO session_leaves(session_id, head_id, depth, last_item_id, origin_node_id)
         SELECT ?1, ?2, ?3, ?4, ?5
         WHERE NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?1 AND parent_id=?2)
           AND NOT EXISTS(SELECT 1 FROM context_edges WHERE session_id=?1 AND parent_id=?2 AND deleted=0)
         ON CONFLICT(session_id, head_id) DO NOTHING",
    )?
    .execute(params![sid, id, depth, item_id, origin_node_id])?;
    Ok(())
}

pub fn append_context_items(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    item_ids: &[ItemId],
    touch_updated_at: Option<i64>,
) -> Result<Vec<ContextNodeId>> {
    append_context_items_at(tx, sid, item_ids, None, touch_updated_at)
}

pub fn append_context_items_at(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    item_ids: &[ItemId],
    expected_head: Option<Option<ContextNodeId>>,
    touch_updated_at: Option<i64>,
) -> Result<Vec<ContextNodeId>> {
    let scope = session_scope(sid);
    let mut_scope = session_mut_scope(sid);
    let mut parent_id: Option<ContextNodeId> = tx
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    if let Some(expected) = expected_head
        && parent_id != expected
    {
        return Err(Error::conflict("session branch changed during execution"));
    }
    if item_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut depth: i64 = match parent_id {
        Some(hid) => tx
            .prepare_cached("SELECT depth FROM context_nodes WHERE id=?1 AND session_id=?2")?
            .query_row(params![hid, sid], |r| r.get(0))?,
        None => 0,
    };

    let mut created = Vec::with_capacity(item_ids.len());
    let edge_ts = tx.tick_hlc()?;
    for &item_id in item_ids {
        let cid = ContextNodeId::new()?;
        depth += 1;
        let origin_seq = next_origin_seq(tx, &scope, tx.node_id)?;
        let turn_group_id = crate::graph::resolve_turn_group_id(tx, sid, parent_id, cid)?;
        tx.prepare_cached(
            "INSERT INTO context_nodes(id, session_id, parent_id, depth, kind, item_id, turn_group_id, payload, send_to_llm, payload_ts, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, ?4, 'message_item', ?5, ?6, '{}', 1, '', ?7, ?8)",
        )?
        .execute(params![
            cid,
            sid,
            parent_id,
            depth,
            item_id,
            turn_group_id,
            tx.node_id,
            origin_seq
        ])?;
        if let Some(pid) = parent_id {
            let eseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, 0, 0, ?4, ?5, ?6)",
            )?
            .execute(params![sid, cid, pid, edge_ts, tx.node_id, eseq])?;
        }
        on_context_node_inserted(
            tx,
            sid,
            cid,
            parent_id,
            depth,
            Some(item_id),
            tx.node_id,
            true,
            &mut PendingKeys::Immediate,
        )?;
        parent_id = Some(cid);
        created.push(cid);
    }

    let last_head = *created.last().unwrap();
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    if let Some(now) = touch_updated_at {
        tx.prepare_cached(
            "UPDATE sessions
             SET active_head=?2, active_head_ts=?3, updated_at=max(updated_at, ?4), sync_rev=?5
             WHERE id=?1",
        )?
        .execute(params![sid, last_head, ts, now, rev])?;
    } else {
        tx.prepare_cached(
            "UPDATE sessions
             SET active_head=?2, active_head_ts=?3, sync_rev=?4
             WHERE id=?1",
        )?
        .execute(params![sid, last_head, ts, rev])?;
    }
    rebuild_session_leaves(tx, sid)?;
    reconcile_active_context(tx, sid)?;
    touch_hot_session(
        tx,
        sid,
        touch_updated_at.unwrap_or_else(|| chrono::Utc::now().timestamp_millis()),
    )?;
    tx.stage_session(sid);
    tx.stage_catalog();
    Ok(created)
}

pub fn mark_turn_settled_node(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    expected_head: ContextNodeId,
) -> Result<bool> {
    let active_head: Option<ContextNodeId> = tx
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    if active_head != Some(expected_head) {
        return Err(Error::conflict("session branch changed before settling turn"));
    }
    let already: bool = tx
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?)")?
        .query_row([expected_head], |r| r.get(0))?;
    if already {
        return Ok(false);
    }
    let origin_seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
    let changed = tx
        .prepare_cached(
            "INSERT INTO turn_settled(context_node_id, session_id, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, ?4)
             ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
        )?
        .execute(params![expected_head, sid, tx.node_id, origin_seq])?;
    if changed > 0 {
        touch_session_body(tx, sid)?;
        tx.stage_session(sid);
    }
    Ok(changed > 0)
}

pub fn tombstone_session(tx: &mut DbTx<'_>, sid: SessionId) -> Result<bool> {
    let exists: Option<bool> = tx
        .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
        .query_row([sid], |r| r.get(0))
        .optional()?;
    let Some(already_deleted) = exists else {
        return Ok(false);
    };
    let mut bump = false;
    if !already_deleted {
        let rev = next_catalog_rev(tx)?;
        tx.prepare_cached(
            "UPDATE sessions
             SET deleted=1, title='', title_ts='', created_at=0, updated_at=0,
                 status='idle', last_error='', status_ts='',
                 local_status=NULL, local_error='',
                 model_id='', reasoning_effort=NULL, cache_ttl=NULL, selection_ts='',
                 profile_id=NULL, extensions_json='[]', extensions_ts='',
                 active_head=NULL, active_head_ts='', sync_rev=?2
             WHERE id=?1",
        )?
        .execute(params![sid, rev])?;
        bump = true;
    }
    cleanup_deleted_session_data(tx, sid)?;
    if bump {
        tx.stage_catalog();
        tx.stage_session(sid);
    }
    Ok(true)
}

fn cleanup_deleted_session_data(tx: &mut DbTx<'_>, sid: SessionId) -> Result<()> {
    tx.invalidate_validation(sid);
    let conn = tx.conn;
    conn.prepare_cached("UPDATE llm_calls SET session_id=NULL WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM active_context WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM active_system_blocks WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM session_leaves WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM turn_settled WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM invalidated_warnings WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM pruned_context_nodes WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM context_edges WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM node_layout WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM context_nodes WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM unattached_items WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM items WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM item_attachments WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM sync_hot_sessions WHERE session_id=?")?
        .execute([sid])?;
    conn.prepare_cached("DELETE FROM sync_vectors WHERE scope=?1 OR scope=?2")?
        .execute(params![session_scope(sid), session_mut_scope(sid)])?;
    Ok(())
}

pub fn tombstone_shared_mcp(tx: &mut DbTx<'_>, id: McpServerId) -> Result<bool> {
    let row: Option<(bool, bool)> = tx
        .prepare_cached("SELECT shared, deleted FROM mcp_servers WHERE id=?")?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((shared, deleted)) = row else {
        return Ok(false);
    };
    if !shared {
        let changed = tx
            .prepare_cached("DELETE FROM mcp_servers WHERE id=? AND shared=0")?
            .execute([id])?;
        tx.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
            .execute([id])?;
        return Ok(changed > 0);
    }
    if deleted {
        return Ok(false);
    }
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "UPDATE mcp_servers
         SET deleted=1, name='', name_ts='',
             description='', description_ts='',
             enabled=0, enabled_ts='',
             transport='streamable-http', config_json='{}', headers_json='{}', revision=revision+1,
             headers_epoch_ts='', headers_ts='', auth_config_ts='', oauth_epoch_ts='',
             allowed_tools=NULL, allowed_tools_ts='',
             timeout_ms=1, timeout_ts='',
             oauth_ts='', sync_rev=?2
         WHERE id=?1",
    )?
    .execute(params![id, rev])?;
    tx.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
        .execute([id])?;
    tx.stage_catalog();
    Ok(true)
}

const MCP_WIRE_COLUMNS: &str = "m.id, m.name, m.name_ts, m.description, m.description_ts,
                m.enabled, m.enabled_ts, m.transport, m.allowed_tools, m.allowed_tools_ts,
                m.config_json, m.headers_json, m.timeout_ms, m.timeout_ts, m.headers_epoch_ts, m.headers_ts,
                m.auth_config_ts, m.oauth_epoch_ts, m.oauth_ts, m.deleted, m.sync_rev,
                o.generation, o.auth_config_ts, o.auth_fingerprint, o.binding, o.credentials, o.rejected";

fn mcp_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<McpServerWire> {
    let deleted: bool = r.get(19)?;
    let oauth_gen: Option<String> = r.get(21)?;
    let credentials: Option<String> = r.get(25)?;
    let rejected: Option<bool> = r.get(26)?;
    let oauth = if !deleted
        && let Some(generation) = oauth_gen
        && (credentials.is_some() || rejected == Some(true))
    {
        Some(McpOAuthGrantWire {
            generation,
            auth_config_ts: r.get::<_, Option<String>>(22)?.unwrap_or_default(),
            auth_fingerprint: r.get::<_, Option<String>>(23)?.unwrap_or_default(),
            binding: r.get(24)?,
            credentials,
            rejected: rejected.unwrap_or(false),
        })
    } else {
        None
    };
    Ok(McpServerWire {
        id: r.get(0)?,
        name: r.get(1)?,
        name_ts: r.get(2)?,
        description: r.get(3)?,
        description_ts: r.get(4)?,
        enabled: r.get(5)?,
        enabled_ts: r.get(6)?,
        transport: r.get(7)?,
        allowed_tools: r.get(8)?,
        allowed_tools_ts: r.get(9)?,
        config_json: r.get(10)?,
        headers_json: r.get(11)?,
        timeout_ms: r.get(12)?,
        timeout_ts: r.get(13)?,
        headers_epoch_ts: r.get(14)?,
        headers_ts: r.get(15)?,
        auth_config_ts: r.get(16)?,
        oauth_epoch_ts: r.get(17)?,
        oauth,
        oauth_ts: r.get(18)?,
        deleted,
        sync_rev: r.get(20)?,
    })
}

pub fn load_mcp_wire(conn: &Connection, id: McpServerId) -> Result<Option<McpServerWire>> {
    let sql = format!(
        "SELECT {MCP_WIRE_COLUMNS} FROM mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id = m.id WHERE m.id=?1 AND m.shared=1"
    );
    Ok(conn
        .prepare_cached(&sql)?
        .query_row([id], mcp_wire_from_row)
        .optional()?)
}

macro_rules! provider_wire_sql {
    ($from:literal) => { concat!("SELECT llm_providers.id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts,sync_rev", $from) };
}

fn provider_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ProviderWire> {
    Ok(ProviderWire {
        id: r.get(0)?,
        name: r.get(1)?,
        name_ts: r.get(2)?,
        base_url: r.get(3)?,
        api_key: r.get(4)?,
        endpoint_ts: r.get(5)?,
        protocol: r.get(6)?,
        protocol_ts: r.get(7)?,
        archived_at: r.get(8)?,
        archived_ts: r.get(9)?,
        sync_rev: r.get(10)?,
    })
}

pub fn merge_provider_wire_with_secret_policy(
    tx: &mut DbTx<'_>,
    w: &ProviderWire,
    allow_endpoint_secrets: bool,
) -> Result<(bool, Option<ProviderId>)> {
    id::observe_id(w.id);
    for ts in [&w.name_ts, &w.endpoint_ts, &w.protocol_ts, &w.archived_ts] {
        tx.observe_hlc(ts)?;
    }
    let conn = tx.conn;

    let mut local = conn
        .prepare_cached(provider_wire_sql!(" FROM llm_providers WHERE id=?1"))?
        .query_row([w.id], provider_wire_from_row)
        .optional()?;
    let mut sanitized_new = w.clone();
    if !allow_endpoint_secrets {
        sanitized_new.api_key = None;
    }
    let merged = match local.as_mut() {
        None => &sanitized_new,
        Some(p) => {
            let mut changed = lww_take(&mut p.name, &mut p.name_ts, w.name.clone(), &w.name_ts);
            if allow_endpoint_secrets {
                changed |= lww_take_pair(
                    &mut p.base_url,
                    &mut p.api_key,
                    &mut p.endpoint_ts,
                    w.base_url.clone(),
                    w.api_key.clone(),
                    &w.endpoint_ts,
                );
            }
            changed |= lww_take(
                &mut p.protocol,
                &mut p.protocol_ts,
                w.protocol,
                &w.protocol_ts,
            );
            changed |= lww_take(
                &mut p.archived_at,
                &mut p.archived_ts,
                w.archived_at,
                &w.archived_ts,
            );
            if !changed {
                return Ok((false, None));
            }
            p
        }
    };

    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO llm_providers(id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts,sync_rev)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name, name_ts=excluded.name_ts,
           base_url=excluded.base_url, api_key=excluded.api_key, endpoint_ts=excluded.endpoint_ts,
           protocol=excluded.protocol, protocol_ts=excluded.protocol_ts,
           archived_at=excluded.archived_at, archived_ts=excluded.archived_ts,
           sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        merged.id, merged.name, merged.name_ts, merged.base_url, merged.api_key, merged.endpoint_ts,
        merged.protocol, merged.protocol_ts, merged.archived_at, merged.archived_ts, rev
    ])?;
    Ok((true, Some(w.id)))
}

pub fn merge_model_wire(tx: &mut DbTx<'_>, w: &ModelWire) -> Result<(bool, Option<ModelId>)> {
    id::observe_id(w.id);
    id::observe_id(w.provider_id);
    for ts in [
        &w.identity_ts,
        &w.context_window_ts,
        &w.max_output_ts,
        &w.input_modalities_ts,
        &w.reasoning_efforts_ts,
        &w.cache_ttls_ts,
        &w.pricing_ts,
        &w.archived_ts,
    ] {
        tx.observe_hlc(ts)?;
    }
    let conn = tx.conn;
    let wire_cache_ttls = if serde_json::from_str::<Value>(&w.cache_ttls)
        .is_ok_and(|v| v.is_array())
    {
        w.cache_ttls.clone()
    } else {
        "[]".to_owned()
    };

    let local = conn
        .prepare_cached(
            "SELECT provider_id, model_key, identity_ts,
                    context_window_tokens, context_window_ts,
                    max_output_tokens, max_output_ts,
                    input_modalities, input_modalities_ts,
                    reasoning_efforts, reasoning_efforts_ts,
                    cache_ttls, cache_ttls_ts,
                    pricing, pricing_ts, archived_at, archived_ts
             FROM llm_models WHERE id=?",
        )?
        .query_row([w.id], |r| {
            Ok((
                r.get::<_, ProviderId>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, String>(10)?,
                r.get::<_, String>(11)?,
                r.get::<_, String>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, String>(14)?,
                r.get::<_, Option<i64>>(15)?,
                r.get::<_, String>(16)?,
            ))
        })
        .optional()?;

    let (
        provider_id,
        model_key,
        identity_ts,
        cw,
        cw_ts,
        max_output,
        max_output_ts,
        modalities,
        modalities_ts,
        efforts,
        efforts_ts,
        cache_ttls,
        cache_ttls_ts,
        pricing,
        pricing_ts,
        archived_at,
        archived_ts,
    ) = match local {
        None => (
            w.provider_id,
            w.model_key.clone(),
            w.identity_ts.clone(),
            w.context_window_tokens,
            w.context_window_ts.clone(),
            w.max_output_tokens,
            w.max_output_ts.clone(),
            w.input_modalities.clone(),
            w.input_modalities_ts.clone(),
            w.reasoning_efforts.clone(),
            w.reasoning_efforts_ts.clone(),
            wire_cache_ttls,
            w.cache_ttls_ts.clone(),
            w.pricing.clone(),
            w.pricing_ts.clone(),
            w.archived_at,
            w.archived_ts.clone(),
        ),
        Some((
            mut provider_id,
            mut model_key,
            mut identity_ts,
            mut cw,
            mut cw_ts,
            mut max_output,
            mut max_output_ts,
            mut modalities,
            mut modalities_ts,
            mut efforts,
            mut efforts_ts,
            mut cache_ttls,
            mut cache_ttls_ts,
            mut pricing,
            mut pricing_ts,
            mut archived_at,
            mut archived_ts,
        )) => {
            let mut changed = false;
            changed |= lww_take_pair(
                &mut provider_id,
                &mut model_key,
                &mut identity_ts,
                w.provider_id,
                w.model_key.clone(),
                &w.identity_ts,
            );
            changed |= lww_take(&mut cw, &mut cw_ts, w.context_window_tokens, &w.context_window_ts);
            changed |= lww_take(
                &mut max_output,
                &mut max_output_ts,
                w.max_output_tokens,
                &w.max_output_ts,
            );
            changed |= lww_take(
                &mut modalities,
                &mut modalities_ts,
                w.input_modalities.clone(),
                &w.input_modalities_ts,
            );
            changed |= lww_take(
                &mut efforts,
                &mut efforts_ts,
                w.reasoning_efforts.clone(),
                &w.reasoning_efforts_ts,
            );
            changed |= lww_take(
                &mut cache_ttls,
                &mut cache_ttls_ts,
                wire_cache_ttls,
                &w.cache_ttls_ts,
            );
            changed |= lww_take(&mut pricing, &mut pricing_ts, w.pricing.clone(), &w.pricing_ts);
            changed |= lww_take(
                &mut archived_at,
                &mut archived_ts,
                w.archived_at,
                &w.archived_ts,
            );
            if !changed {
                return Ok((false, None));
            }
            (
                provider_id,
                model_key,
                identity_ts,
                cw,
                cw_ts,
                max_output,
                max_output_ts,
                modalities,
                modalities_ts,
                efforts,
                efforts_ts,
                cache_ttls,
                cache_ttls_ts,
                pricing,
                pricing_ts,
                archived_at,
                archived_ts,
            )
        }
    };

    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO llm_models(
            id, provider_id, model_key, identity_ts,
            context_window_tokens, context_window_ts,
            max_output_tokens, max_output_ts,
            input_modalities, input_modalities_ts,
            reasoning_efforts, reasoning_efforts_ts,
            cache_ttls, cache_ttls_ts,
            pricing, pricing_ts, archived_at, archived_ts, sync_rev
         ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(id) DO UPDATE SET
            provider_id=excluded.provider_id, model_key=excluded.model_key, identity_ts=excluded.identity_ts,
            context_window_tokens=excluded.context_window_tokens, context_window_ts=excluded.context_window_ts,
            max_output_tokens=excluded.max_output_tokens, max_output_ts=excluded.max_output_ts,
            input_modalities=excluded.input_modalities, input_modalities_ts=excluded.input_modalities_ts,
            reasoning_efforts=excluded.reasoning_efforts, reasoning_efforts_ts=excluded.reasoning_efforts_ts,
            cache_ttls=excluded.cache_ttls, cache_ttls_ts=excluded.cache_ttls_ts,
            pricing=excluded.pricing, pricing_ts=excluded.pricing_ts,
            archived_at=excluded.archived_at, archived_ts=excluded.archived_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id,
        provider_id,
        model_key,
        identity_ts,
        cw,
        cw_ts,
        max_output,
        max_output_ts,
        modalities,
        modalities_ts,
        efforts,
        efforts_ts,
        cache_ttls,
        cache_ttls_ts,
        pricing,
        pricing_ts,
        archived_at,
        archived_ts,
        rev
    ])?;
    Ok((true, Some(w.id)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EpochLwwAction {
    KeepLocal,
    TakeIncoming,
    Reset,
}

fn resolve_epoch_lww(
    local_eligible: bool,
    incoming_eligible: bool,
    local_ts: &str,
    incoming_ts: &str,
    local_needs_reset: bool,
) -> EpochLwwAction {
    match (local_eligible, incoming_eligible) {
        (true, true) => {
            if incoming_ts > local_ts {
                EpochLwwAction::TakeIncoming
            } else {
                EpochLwwAction::KeepLocal
            }
        }
        (true, false) => EpochLwwAction::KeepLocal,
        (false, true) => EpochLwwAction::TakeIncoming,
        (false, false) => {
            if local_needs_reset {
                EpochLwwAction::Reset
            } else {
                EpochLwwAction::KeepLocal
            }
        }
    }
}

pub fn merge_mcp_server_wire(
    tx: &mut DbTx<'_>,
    w: &McpServerWire,
) -> Result<(bool, Option<McpChange>)> {
    id::observe_id(w.id);
    tx.savepoint("merge_mcp_server", |tx| {
        for ts in [
            &w.name_ts,
            &w.description_ts,
            &w.enabled_ts,
            &w.allowed_tools_ts,
            &w.timeout_ts,
            &w.headers_epoch_ts,
            &w.headers_ts,
            &w.auth_config_ts,
            &w.oauth_epoch_ts,
            &w.oauth_ts,
        ] {
            tx.observe_hlc(ts)?;
        }
        if let Some(ref g) = w.oauth {
            tx.observe_hlc(&g.auth_config_ts)?;
        }
        let conn = tx.conn;
        struct LocalMcp {
            name: String,
            name_ts: String,
            description: String,
            description_ts: String,
            enabled: bool,
            enabled_ts: String,
            shared: bool,
            transport: String,
            allowed_tools: Option<String>,
            allowed_tools_ts: String,
            config_json: String,
            headers_json: String,
            timeout_ms: i64,
            timeout_ts: String,
            headers_epoch_ts: String,
            headers_ts: String,
            auth_config_ts: String,
            oauth_epoch_ts: String,
            oauth_ts: String,
            deleted: bool,
            oauth: Option<McpOAuthGrantWire>,
        }

        let existing = conn
            .prepare_cached(
                "SELECT m.name, m.name_ts, m.description, m.description_ts,
                        m.enabled, m.enabled_ts, m.shared, m.transport,
                        m.allowed_tools, m.allowed_tools_ts, m.config_json, m.headers_json,
                        m.timeout_ms, m.timeout_ts, m.headers_epoch_ts, m.headers_ts,
                        m.auth_config_ts, m.oauth_epoch_ts, m.oauth_ts, m.deleted,
                        o.generation, o.auth_config_ts, o.auth_fingerprint, o.binding, o.credentials, o.rejected
                 FROM mcp_servers m
                 LEFT JOIN mcp_oauth o ON o.server_id = m.id
                 WHERE m.id=?1",
            )?
            .query_row([w.id], |r| {
                let oauth_gen: Option<String> = r.get(20)?;
                let oauth = oauth_gen.map(|generation| McpOAuthGrantWire {
                    generation,
                    auth_config_ts: r.get::<_, Option<String>>(21).ok().flatten().unwrap_or_default(),
                    auth_fingerprint: r.get::<_, Option<String>>(22).ok().flatten().unwrap_or_default(),
                    binding: r.get(23).unwrap_or(None),
                    credentials: r.get(24).unwrap_or(None),
                    rejected: r.get::<_, Option<bool>>(25).unwrap_or(None).unwrap_or(false),
                });
                Ok(LocalMcp {
                    name: r.get(0)?,
                    name_ts: r.get(1)?,
                    description: r.get(2)?,
                    description_ts: r.get(3)?,
                    enabled: r.get(4)?,
                    enabled_ts: r.get(5)?,
                    shared: r.get(6)?,
                    transport: r.get(7)?,
                    allowed_tools: r.get(8)?,
                    allowed_tools_ts: r.get(9)?,
                    config_json: r.get(10)?,
                    headers_json: r.get(11)?,
                    timeout_ms: r.get(12)?,
                    timeout_ts: r.get(13)?,
                    headers_epoch_ts: r.get(14)?,
                    headers_ts: r.get(15)?,
                    auth_config_ts: r.get(16)?,
                    oauth_epoch_ts: r.get(17)?,
                    oauth_ts: r.get(18)?,
                    deleted: r.get(19)?,
                    oauth,
                })
            })
            .optional()?;

        if existing.as_ref().is_some_and(|r| r.deleted) {
            return Ok((false, None));
        }
        if existing.as_ref().is_some_and(|r| !r.shared) {
            return Ok((false, None));
        }
        if w.deleted {
            let rev = next_catalog_rev(conn)?;
            conn.prepare_cached(
                "INSERT INTO mcp_servers(
                    id, name, name_ts, description, description_ts, enabled, enabled_ts,
                    shared, transport, allowed_tools, allowed_tools_ts, config_json, headers_json,
                    timeout_ms, timeout_ts, revision, headers_epoch_ts, headers_ts,
                    auth_config_ts, oauth_epoch_ts, oauth_ts, deleted, sync_rev
                 ) VALUES(?1,'','','','',0,'',1,'streamable-http',NULL,'','{}','{}',1,'',1,'','','','','',1,?2)
                 ON CONFLICT(id) DO UPDATE SET
                    deleted=1, name='', name_ts='', description='', description_ts='',
                    enabled=0, enabled_ts='', transport='streamable-http', config_json='{}', headers_json='{}',
                    revision=mcp_servers.revision+1, headers_epoch_ts='', headers_ts='',
                    auth_config_ts='', oauth_epoch_ts='', allowed_tools=NULL,
                    allowed_tools_ts='', timeout_ms=1, timeout_ts='', oauth_ts='',
                    sync_rev=excluded.sync_rev",
            )?
            .execute(params![w.id, rev])?;
            conn.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
                .execute([w.id])?;
            return Ok((
                true,
                Some(McpChange {
                    id: w.id,
                    cancel_login: true,
                    evict_pool: true,
                }),
            ));
        }

        let is_new = existing.is_none();
        let (w_core_map, w_core_json) = canonical_json_object(&w.config_json);
        let (w_hdr_map, w_hdr_json) = if w.transport == "stdio" {
            (serde_json::Map::new(), "{}".to_owned())
        } else {
            canonical_json_object(&w.headers_json)
        };
        let mut cur = existing.unwrap_or_else(|| LocalMcp {
            name: w.name.clone(),
            name_ts: w.name_ts.clone(),
            description: w.description.clone(),
            description_ts: w.description_ts.clone(),
            enabled: w.enabled,
            enabled_ts: w.enabled_ts.clone(),
            shared: true,
            transport: w.transport.clone(),
            allowed_tools: w.allowed_tools.clone(),
            allowed_tools_ts: w.allowed_tools_ts.clone(),
            config_json: w_core_json.clone(),
            headers_json: "{}".to_owned(),
            timeout_ms: w.timeout_ms,
            timeout_ts: w.timeout_ts.clone(),
            headers_epoch_ts: String::new(),
            headers_ts: String::new(),
            auth_config_ts: w.auth_config_ts.clone(),
            oauth_epoch_ts: String::new(),
            oauth_ts: String::new(),
            deleted: false,
            oauth: None,
        });
        let (
            mut headers_map,
            scalar_changed,
            enabled_changed,
            allowed_tools_changed,
            timeout_changed,
            auth_changed,
        ) = if is_new {
            (serde_json::Map::new(), true, false, false, false, false)
        } else {
            let name_changed = lww_take(&mut cur.name, &mut cur.name_ts, w.name.clone(), &w.name_ts);
            let desc_changed = lww_take(
                &mut cur.description,
                &mut cur.description_ts,
                w.description.clone(),
                &w.description_ts,
            );
            let enabled_changed =
                lww_take(&mut cur.enabled, &mut cur.enabled_ts, w.enabled, &w.enabled_ts);
            let allowed_tools_changed = lww_take(
                &mut cur.allowed_tools,
                &mut cur.allowed_tools_ts,
                w.allowed_tools.clone(),
                &w.allowed_tools_ts,
            );
            let timeout_changed =
                lww_take(&mut cur.timeout_ms, &mut cur.timeout_ts, w.timeout_ms, &w.timeout_ts);
            let (cur_core_map, _) = canonical_json_object(&cur.config_json);
            let (headers_map, _) = if cur.transport == "stdio" {
                (serde_json::Map::new(), "{}".to_owned())
            } else {
                canonical_json_object(&cur.headers_json)
            };
            let mut auth_changed = false;
            let mut auth_meta_changed = false;
            if w.auth_config_ts > cur.auth_config_ts {
                if cur.transport != w.transport || cur_core_map != w_core_map {
                    auth_changed = true;
                }
                cur.transport = w.transport.clone();
                cur.config_json = w_core_json;
                cur.auth_config_ts = w.auth_config_ts.clone();
                auth_meta_changed = true;
            }
            let scalar_changed = name_changed
                || desc_changed
                || enabled_changed
                || allowed_tools_changed
                || timeout_changed
                || auth_meta_changed;
            (
                headers_map,
                scalar_changed,
                enabled_changed,
                allowed_tools_changed,
                timeout_changed,
                auth_changed,
            )
        };

        let local_hdr_eligible =
            !is_new && cur.transport != "stdio" && cur.headers_epoch_ts == cur.auth_config_ts;
        let incoming_hdr_eligible = cur.transport != "stdio"
            && w.transport == cur.transport
            && w.headers_epoch_ts == cur.auth_config_ts;
        let hdr_needs_reset = is_new
            || !headers_map.is_empty()
            || cur.headers_epoch_ts != cur.auth_config_ts
            || cur.headers_ts != cur.auth_config_ts;
        let mut headers_changed = false;
        let mut headers_meta_changed = false;
        match resolve_epoch_lww(
            local_hdr_eligible,
            incoming_hdr_eligible,
            &cur.headers_ts,
            &w.headers_ts,
            hdr_needs_reset,
        ) {
            EpochLwwAction::KeepLocal => {}
            EpochLwwAction::TakeIncoming => {
                if headers_map != w_hdr_map {
                    headers_changed = true;
                }
                cur.headers_json = w_hdr_json;
                cur.headers_epoch_ts = cur.auth_config_ts.clone();
                cur.headers_ts = w.headers_ts.clone();
                headers_meta_changed = true;
            }
            EpochLwwAction::Reset => {
                if !headers_map.is_empty() {
                    headers_changed = true;
                }
                headers_map.clear();
                cur.headers_json = "{}".to_owned();
                cur.headers_epoch_ts = cur.auth_config_ts.clone();
                cur.headers_ts = cur.auth_config_ts.clone();
                headers_meta_changed = true;
            }
        }

        let winning_fp = auth_config_fingerprint(&cur.transport, &cur.config_json);
        let local_oauth_eligible = !is_new
            && cur.oauth_epoch_ts == cur.auth_config_ts
            && cur.oauth.as_ref().is_none_or(|g| {
                g.auth_config_ts == cur.auth_config_ts && g.auth_fingerprint == winning_fp
            });
        let incoming_oauth_eligible = w.oauth_epoch_ts == cur.auth_config_ts
            && w.oauth.as_ref().is_none_or(|g| {
                g.auth_config_ts == cur.auth_config_ts && g.auth_fingerprint == winning_fp
            });
        let oauth_needs_reset = is_new
            || cur.oauth.is_some()
            || cur.oauth_epoch_ts != cur.auth_config_ts
            || cur.oauth_ts != cur.auth_config_ts;

        let mut oauth_changed = false;
        let mut oauth_binding_changed = false;
        let next_grant: Option<Option<&McpOAuthGrantWire>> = match resolve_epoch_lww(
            local_oauth_eligible,
            incoming_oauth_eligible,
            &cur.oauth_ts,
            &w.oauth_ts,
            oauth_needs_reset,
        ) {
            EpochLwwAction::KeepLocal => None,
            EpochLwwAction::TakeIncoming => {
                cur.oauth_ts = w.oauth_ts.clone();
                cur.oauth_epoch_ts = cur.auth_config_ts.clone();
                oauth_changed = true;
                if local_oauth_eligible {
                    let same_binding = match (&cur.oauth, &w.oauth) {
                        (None, None) => true,
                        (Some(l), Some(r)) => {
                            l.generation == r.generation
                                && l.binding == r.binding
                                && l.auth_config_ts == r.auth_config_ts
                                && l.auth_fingerprint == r.auth_fingerprint
                        }
                        _ => false,
                    };
                    let same_cred = match (&cur.oauth, &w.oauth) {
                        (None, None) => true,
                        (Some(l), Some(r)) => {
                            same_binding && l.credentials == r.credentials && l.rejected == r.rejected
                        }
                        _ => false,
                    };
                    if same_cred {
                        // Persist newer oauth_ts so retries/peers converge cleanly.
                        None
                    } else {
                        oauth_binding_changed = !same_binding;
                        Some(w.oauth.as_ref())
                    }
                } else {
                    oauth_binding_changed = !is_new;
                    Some(w.oauth.as_ref())
                }
            }
            EpochLwwAction::Reset => {
                cur.oauth_ts = cur.auth_config_ts.clone();
                cur.oauth_epoch_ts = cur.auth_config_ts.clone();
                oauth_changed = true;
                oauth_binding_changed = !is_new && cur.oauth.is_some();
                if is_new { None } else { Some(None) }
            }
        };

        if !is_new && !scalar_changed && !headers_meta_changed && !oauth_changed {
            return Ok((false, None));
        }

        let evict_pool = is_new
            || enabled_changed
            || allowed_tools_changed
            || timeout_changed
            || auth_changed
            || headers_changed
            || oauth_binding_changed;
        let cancel_login = !is_new
            && ((enabled_changed && !cur.enabled) || auth_changed || oauth_binding_changed);

        let rev = next_catalog_rev(conn)?;
        let rev_bump = i64::from(evict_pool);
        conn.prepare_cached(
            "INSERT INTO mcp_servers(
                id, name, name_ts, description, description_ts, enabled, enabled_ts,
                shared, transport, allowed_tools, allowed_tools_ts, config_json, headers_json,
                timeout_ms, timeout_ts, revision, headers_epoch_ts, headers_ts,
                auth_config_ts, oauth_epoch_ts, oauth_ts, deleted, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,1,?8,?9,?10,?11,?12,?13,?14,1,?15,?16,?17,?18,?19,0,?21)
             ON CONFLICT(id) DO UPDATE SET
                name=excluded.name, name_ts=excluded.name_ts,
                description=excluded.description, description_ts=excluded.description_ts,
                enabled=excluded.enabled, enabled_ts=excluded.enabled_ts,
                transport=excluded.transport,
                allowed_tools=excluded.allowed_tools, allowed_tools_ts=excluded.allowed_tools_ts,
                config_json=excluded.config_json,
                headers_json=excluded.headers_json,
                timeout_ms=excluded.timeout_ms, timeout_ts=excluded.timeout_ts,
                revision=mcp_servers.revision+?20,
                headers_epoch_ts=excluded.headers_epoch_ts, headers_ts=excluded.headers_ts,
                auth_config_ts=excluded.auth_config_ts,
                oauth_epoch_ts=excluded.oauth_epoch_ts, oauth_ts=excluded.oauth_ts,
                sync_rev=excluded.sync_rev",
        )?
        .execute(params![
            w.id,
            cur.name,
            cur.name_ts,
            cur.description,
            cur.description_ts,
            cur.enabled,
            cur.enabled_ts,
            cur.transport,
            cur.allowed_tools,
            cur.allowed_tools_ts,
            cur.config_json,
            cur.headers_json,
            cur.timeout_ms,
            cur.timeout_ts,
            cur.headers_epoch_ts,
            cur.headers_ts,
            cur.auth_config_ts,
            cur.oauth_epoch_ts,
            cur.oauth_ts,
            rev_bump,
            rev
        ])?;

        if let Some(grant_opt) = next_grant {
            match grant_opt {
                Some(g) => {
                    conn.prepare_cached(
                        "INSERT INTO mcp_oauth(server_id, generation, auth_config_ts, auth_fingerprint, binding, pending, credentials, pending_refresh, rejected)
                         VALUES(?1, ?2, ?3, ?4, ?5, NULL, ?6, NULL, ?7)
                         ON CONFLICT(server_id) DO UPDATE SET
                           generation=excluded.generation,
                           auth_config_ts=excluded.auth_config_ts,
                           auth_fingerprint=excluded.auth_fingerprint,
                           binding=excluded.binding,
                           pending=NULL,
                           credentials=excluded.credentials,
                           pending_refresh=NULL,
                           rejected=excluded.rejected",
                    )?
                    .execute(params![
                        w.id,
                        &g.generation,
                        &g.auth_config_ts,
                        &g.auth_fingerprint,
                        &g.binding,
                        &g.credentials,
                        g.rejected
                    ])?;
                }
                None => {
                    conn.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
                        .execute([w.id])?;
                }
            }
        }

        let change = (cancel_login || evict_pool).then_some(McpChange {
            id: w.id,
            cancel_login,
            evict_pool,
        });
        Ok((true, change))
    })
}

pub enum SessionMergeResult {
    Unchanged,
    Updated {
        deleted: bool,
        branch_switched: bool,
        context_advanced: bool,
        head_rewritten: bool,
    },
}

fn reconcile_context_flags(tx: &mut DbTx<'_>, sid: SessionId) -> Result<(bool, bool)> {
    match reconcile_active_context(tx, sid)? {
        ActiveContextChange::Switched(_) | ActiveContextChange::Cleared => Ok((true, false)),
        ActiveContextChange::Appended(_) => Ok((false, true)),
        ActiveContextChange::Unchanged | ActiveContextChange::Incomplete => Ok((false, false)),
    }
}

pub fn merge_profile_wire(tx: &mut DbTx<'_>, w: &ProfileWire) -> Result<bool> {
    id::observe_id(w.id);
    id::observe_id(w.model_id);
    for ts in [
        &w.name_ts,
        &w.description_ts,
        &w.selection_ts,
        &w.system_blocks_ts,
        &w.content_blocks_ts,
        &w.extensions_ts,
        &w.deleted_ts,
    ] {
        tx.observe_hlc(ts)?;
    }
    let conn = tx.conn;
    let local = conn
        .prepare_cached(
            "SELECT name, name_ts, description, description_ts,
                    model_id, reasoning_effort, cache_ttl, selection_ts,
                    system_blocks_json, system_blocks_ts,
                    content_blocks_json, content_blocks_ts,
                    extensions_json, extensions_ts,
                    deleted, deleted_ts
             FROM profiles WHERE id=?1",
        )?
        .query_row([w.id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, ModelId>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, String>(10)?,
                r.get::<_, String>(11)?,
                r.get::<_, String>(12)?,
                r.get::<_, String>(13)?,
                r.get::<_, bool>(14)?,
                r.get::<_, String>(15)?,
            ))
        })
        .optional()?;
    let wire_ttl = sanitize_cache_ttl(w.cache_ttl.as_deref());
    let merged = match local {
        None => (
            w.name.clone(),
            w.name_ts.clone(),
            w.description.clone(),
            w.description_ts.clone(),
            w.model_id,
            w.reasoning_effort.clone(),
            wire_ttl,
            w.selection_ts.clone(),
            w.system_blocks_json.clone(),
            w.system_blocks_ts.clone(),
            w.content_blocks_json.clone(),
            w.content_blocks_ts.clone(),
            w.extensions_json.clone(),
            w.extensions_ts.clone(),
            w.deleted,
            w.deleted_ts.clone(),
        ),
        Some((
            mut name,
            mut name_ts,
            mut desc,
            mut desc_ts,
            mut mid,
            mut eff,
            mut ttl,
            mut sel_ts,
            mut sb,
            mut sb_ts,
            mut cb,
            mut cb_ts,
            mut ext,
            mut ext_ts,
            mut del,
            mut del_ts,
        )) => {
            let mut changed = false;
            changed |= lww_take(&mut name, &mut name_ts, w.name.clone(), &w.name_ts);
            changed |= lww_take(&mut desc, &mut desc_ts, w.description.clone(), &w.description_ts);
            changed |= lww_take_triple(
                &mut mid,
                &mut eff,
                &mut ttl,
                &mut sel_ts,
                w.model_id,
                w.reasoning_effort.clone(),
                wire_ttl,
                &w.selection_ts,
            );
            changed |= lww_take(&mut sb, &mut sb_ts, w.system_blocks_json.clone(), &w.system_blocks_ts);
            changed |= lww_take(&mut cb, &mut cb_ts, w.content_blocks_json.clone(), &w.content_blocks_ts);
            changed |= lww_take(&mut ext, &mut ext_ts, w.extensions_json.clone(), &w.extensions_ts);
            changed |= lww_take(&mut del, &mut del_ts, w.deleted, &w.deleted_ts);
            if !changed {
                return Ok(false);
            }
            (name, name_ts, desc, desc_ts, mid, eff, ttl, sel_ts, sb, sb_ts, cb, cb_ts, ext, ext_ts, del, del_ts)
        }
    };
    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO profiles(
            id, name, name_ts, description, description_ts,
            model_id, reasoning_effort, cache_ttl, selection_ts,
            system_blocks_json, system_blocks_ts,
            content_blocks_json, content_blocks_ts,
            extensions_json, extensions_ts,
            deleted, deleted_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)
         ON CONFLICT(id) DO UPDATE SET
            name=excluded.name, name_ts=excluded.name_ts,
            description=excluded.description, description_ts=excluded.description_ts,
            model_id=excluded.model_id, reasoning_effort=excluded.reasoning_effort,
            cache_ttl=excluded.cache_ttl, selection_ts=excluded.selection_ts,
            system_blocks_json=excluded.system_blocks_json, system_blocks_ts=excluded.system_blocks_ts,
            content_blocks_json=excluded.content_blocks_json, content_blocks_ts=excluded.content_blocks_ts,
            extensions_json=excluded.extensions_json, extensions_ts=excluded.extensions_ts,
            deleted=excluded.deleted, deleted_ts=excluded.deleted_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id,
        merged.0,
        merged.1,
        merged.2,
        merged.3,
        merged.4,
        merged.5,
        merged.6,
        merged.7,
        merged.8,
        merged.9,
        merged.10,
        merged.11,
        merged.12,
        merged.13,
        merged.14,
        merged.15,
        rev
    ])?;
    Ok(true)
}

pub fn merge_extension_wire(tx: &mut DbTx<'_>, w: &ExtensionWire) -> Result<bool> {
    tx.observe_hlc(&w.hlc_ts)?;
    let conn = tx.conn;
    let existing: Option<(String, String)> = conn
        .prepare_cached("SELECT scope, hlc_ts FROM extensions WHERE id=?1")?
        .query_row([&w.id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    if let Some((scope, cur_ts)) = existing
        && (scope != "cluster" || w.hlc_ts <= cur_ts)
    {
        return Ok(false);
    }
    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled_default, pin_node_id, config_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, 'cluster', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO UPDATE SET
            content_hash=excluded.content_hash,
            manifest_json=excluded.manifest_json,
            enabled_default=excluded.enabled_default,
            pin_node_id=excluded.pin_node_id,
            config_json=excluded.config_json,
            deleted=excluded.deleted,
            hlc_ts=excluded.hlc_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id,
        w.content_hash,
        w.manifest_json,
        w.enabled_default,
        w.pin_node_id,
        w.config_json,
        w.deleted,
        w.hlc_ts,
        rev
    ])?;
    Ok(true)
}

pub fn merge_extension_file_wire(tx: &mut DbTx<'_>, w: &ExtensionFileWire) -> Result<bool> {
    tx.observe_hlc(&w.hlc_ts)?;
    let conn = tx.conn;
    let cur_ts: Option<String> = conn
        .prepare_cached("SELECT hlc_ts FROM extension_files WHERE ext_id=?1 AND path=?2")?
        .query_row(params![&w.ext_id, &w.path], |r| r.get(0))
        .optional()?;
    if cur_ts.as_deref().is_some_and(|t| w.hlc_ts.as_str() <= t) {
        return Ok(false);
    }
    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO extension_files(ext_id, path, content, deleted, hlc_ts, sync_rev)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(ext_id, path) DO UPDATE SET
            content=excluded.content,
            deleted=excluded.deleted,
            hlc_ts=excluded.hlc_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![w.ext_id, w.path, w.content, w.deleted, w.hlc_ts, rev])?;
    Ok(true)
}

pub fn merge_ext_kv_wire(tx: &mut DbTx<'_>, w: &ExtKvWire) -> Result<bool> {
    tx.observe_hlc(&w.hlc_ts)?;
    let conn = tx.conn;
    let cur_ts: Option<String> = conn
        .prepare_cached("SELECT hlc_ts FROM ext_kv WHERE ext_id=?1 AND key=?2")?
        .query_row(params![&w.ext_id, &w.key], |r| r.get(0))
        .optional()?;
    if cur_ts.as_deref().is_some_and(|t| w.hlc_ts.as_str() <= t) {
        return Ok(false);
    }
    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO ext_kv(ext_id, key, value_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(ext_id, key) DO UPDATE SET
            value_json=excluded.value_json,
            deleted=excluded.deleted,
            hlc_ts=excluded.hlc_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![w.ext_id, w.key, w.value_json, w.deleted, w.hlc_ts, rev])?;
    Ok(true)
}

pub fn merge_session_wire(tx: &mut DbTx<'_>, w: &SessionWire) -> Result<SessionMergeResult> {
    id::observe_id(w.id);
    if !w.model_id.is_empty() {
        let _ = id::observe_id_str(&w.model_id);
    }
    if let Some(pid) = w.profile_id {
        id::observe_id(pid);
    }
    if let Some(head) = w.active_head {
        id::observe_id(head);
    }
    for ts in [
        &w.title_ts,
        &w.status_ts,
        &w.selection_ts,
        &w.extensions_ts,
        &w.active_head_ts,
    ] {
        tx.observe_hlc(ts)?;
    }
    let conn = tx.conn;

    let local = conn
        .prepare_cached(
            "SELECT title, title_ts, created_at, updated_at,
                    status, last_error, status_ts,
                    model_id, reasoning_effort, cache_ttl, selection_ts,
                    profile_id, extensions_json, extensions_ts,
                    active_head, active_head_ts, deleted
             FROM sessions WHERE id=?",
        )?
        .query_row([w.id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<String>>(9)?,
                r.get::<_, String>(10)?,
                r.get::<_, Option<ProfileId>>(11)?,
                r.get::<_, String>(12)?,
                r.get::<_, String>(13)?,
                r.get::<_, Option<ContextNodeId>>(14)?,
                r.get::<_, String>(15)?,
                r.get::<_, bool>(16)?,
            ))
        })
        .optional()?;

    if local.as_ref().is_some_and(|r| r.16) {
        return Ok(SessionMergeResult::Unchanged);
    }
    if w.deleted {
        let rev = next_catalog_rev(conn)?;
        conn.prepare_cached(
            "INSERT INTO sessions(
                id, title, title_ts, created_at, updated_at,
                status, last_error, status_ts, model_id, reasoning_effort, cache_ttl, selection_ts,
                profile_id, extensions_json, extensions_ts,
                active_head, active_head_ts, deleted, sync_rev
             ) VALUES(?1,'','',0,0,'idle','','','',NULL,NULL,'',NULL,'[]','',NULL,'',1,?2)
             ON CONFLICT(id) DO UPDATE SET
                deleted=1, title='', title_ts='', created_at=0, updated_at=0,
                status='idle', last_error='', status_ts='',
                local_status=NULL, local_error='',
                model_id='', reasoning_effort=NULL, cache_ttl=NULL, selection_ts='',
                profile_id=NULL, extensions_json='[]', extensions_ts='',
                active_head=NULL, active_head_ts='', sync_rev=excluded.sync_rev",
        )?
        .execute(params![w.id, rev])?;
        cleanup_deleted_session_data(tx, w.id)?;
        return Ok(SessionMergeResult::Updated {
            deleted: true,
            branch_switched: false,
            context_advanced: false,
            head_rewritten: false,
        });
    }

    let wire_status = if w.status == "paused" { "paused" } else { "idle" };
    let wire_cache_ttl = sanitize_cache_ttl(w.cache_ttl.as_deref());
    let wire_exts = if serde_json::from_str::<Value>(&w.extensions_json).is_ok_and(|v| v.is_array()) {
        w.extensions_json.clone()
    } else {
        "[]".to_owned()
    };
    let bounded_wire_err = crate::calls::truncate_utf8(
        w.last_error.as_str(),
        crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
    );
    let wire_err = if wire_status == "paused" {
        bounded_wire_err.as_str()
    } else {
        ""
    };

    let (
        title,
        title_ts,
        created_at,
        updated_at,
        status,
        last_error,
        status_ts,
        model_id,
        reasoning_effort,
        cache_ttl,
        selection_ts,
        profile_id,
        extensions_json,
        extensions_ts,
        active_head,
        active_head_ts,
        check_context,
    ) = match local {
        None => (
            w.title.clone(),
            w.title_ts.clone(),
            w.created_at,
            w.updated_at,
            wire_status.to_owned(),
            wire_err.to_owned(),
            w.status_ts.clone(),
            w.model_id.clone(),
            w.reasoning_effort.clone(),
            wire_cache_ttl,
            w.selection_ts.clone(),
            w.profile_id,
            wire_exts,
            w.extensions_ts.clone(),
            w.active_head,
            w.active_head_ts.clone(),
            w.active_head.is_some(),
        ),
        Some((
            mut title,
            mut title_ts,
            created_at,
            mut updated_at,
            mut status,
            mut last_error,
            mut status_ts,
            mut model_id,
            mut reasoning_effort,
            mut cache_ttl,
            mut selection_ts,
            mut profile_id,
            mut extensions_json,
            mut extensions_ts,
            mut active_head,
            mut active_head_ts,
            _,
        )) => {
            let mut changed = lww_take(&mut title, &mut title_ts, w.title.clone(), &w.title_ts);
            let next_created = if created_at == 0 || (w.created_at > 0 && w.created_at < created_at) {
                w.created_at
            } else {
                created_at
            };
            if next_created != created_at {
                changed = true;
            }
            if w.updated_at > updated_at {
                updated_at = w.updated_at;
                changed = true;
            }
            changed |= lww_take_pair(
                &mut status,
                &mut last_error,
                &mut status_ts,
                wire_status.to_owned(),
                wire_err.to_owned(),
                &w.status_ts,
            );
            if !w.model_id.is_empty() {
                changed |= lww_take_triple(
                    &mut model_id,
                    &mut reasoning_effort,
                    &mut cache_ttl,
                    &mut selection_ts,
                    w.model_id.clone(),
                    w.reasoning_effort.clone(),
                    wire_cache_ttl,
                    &w.selection_ts,
                );
            }
            if profile_id.is_none() && w.profile_id.is_some() {
                profile_id = w.profile_id;
                changed = true;
            }
            changed |= lww_take(
                &mut extensions_json,
                &mut extensions_ts,
                wire_exts,
                &w.extensions_ts,
            );
            let head_changed = lww_take(
                &mut active_head,
                &mut active_head_ts,
                w.active_head,
                &w.active_head_ts,
            );
            if !(changed || head_changed) {
                return Ok(SessionMergeResult::Unchanged);
            }
            (
                title,
                title_ts,
                next_created,
                updated_at,
                status,
                last_error,
                status_ts,
                model_id,
                reasoning_effort,
                cache_ttl,
                selection_ts,
                profile_id,
                extensions_json,
                extensions_ts,
                active_head,
                active_head_ts,
                head_changed,
            )
        }
    };

    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO sessions(
            id, title, title_ts, created_at, updated_at,
            status, last_error, status_ts, model_id, reasoning_effort, cache_ttl, selection_ts,
            profile_id, extensions_json, extensions_ts,
            active_head, active_head_ts, deleted, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,0,?18)
         ON CONFLICT(id) DO UPDATE SET
            title=excluded.title, title_ts=excluded.title_ts,
            created_at=excluded.created_at, updated_at=excluded.updated_at,
            status=excluded.status, last_error=excluded.last_error, status_ts=excluded.status_ts,
            model_id=excluded.model_id, reasoning_effort=excluded.reasoning_effort,
            cache_ttl=excluded.cache_ttl, selection_ts=excluded.selection_ts,
            profile_id=coalesce(sessions.profile_id, excluded.profile_id),
            extensions_json=excluded.extensions_json, extensions_ts=excluded.extensions_ts,
            active_head=excluded.active_head, active_head_ts=excluded.active_head_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id,
        title,
        title_ts,
        created_at,
        updated_at,
        status,
        last_error,
        status_ts,
        model_id,
        reasoning_effort,
        cache_ttl,
        selection_ts,
        profile_id,
        extensions_json,
        extensions_ts,
        active_head,
        active_head_ts,
        rev
    ])?;

    let head_rewritten = if check_context && has_pruned_context_nodes(tx, w.id)? {
        ensure_active_head_not_pruned(tx, w.id, None)?
    } else {
        false
    };

    let (branch_switched, context_advanced) = if check_context {
        reconcile_context_flags(tx, w.id)?
    } else {
        (false, false)
    };

    Ok(SessionMergeResult::Updated {
        deleted: false,
        branch_switched: branch_switched || head_rewritten,
        context_advanced,
        head_rewritten,
    })
}

pub fn merge_llm_call_wire(conn: &Connection, w: &LlmCallWire) -> Result<bool> {
    let changed = merge_llm_call_row(conn, w)?;
    advance_vector(conn, CALLS_SCOPE, &w.origin_node_id, w.origin_seq)?;
    Ok(changed)
}

fn merge_llm_call_row(conn: &Connection, w: &LlmCallWire) -> Result<bool> {
    id::observe_id(w.id);
    id::observe_id(w.model_id);
    if let Some(sid) = w.session_id {
        id::observe_id(sid);
    }
    if let Some(head) = w.input_head {
        id::observe_id(head);
    }
    if !matches!(
        w.status.as_str(),
        "in_flight" | "succeeded" | "failed" | "cancelled" | "interrupted"
    ) {
        return Err(Error::bad("invalid llm_calls status"));
    }

    let effective_sid = match w.session_id {
        Some(sid) => {
            let deleted: bool = conn
                .prepare_cached("SELECT coalesce((SELECT deleted FROM sessions WHERE id=?), 0)")?
                .query_row([sid], |r| r.get(0))?;
            if deleted { None } else { Some(sid) }
        }
        None => None,
    };

    let existing: Option<(Option<SessionId>, String, i64)> = conn
        .prepare_cached("SELECT session_id, status, origin_seq FROM llm_calls WHERE id=?")?
        .query_row([w.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;

    let bounded_err = w.error_summary.as_deref().map(|s| {
        crate::calls::truncate_utf8(s, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES)
    });
    let bounded_usage = crate::calls::clamp_raw_usage_str(w.raw_usage.clone());
    let bounded_resp_id = crate::calls::clamp_response_id(w.upstream_response_id.clone());
    let bounded_metrics = crate::calls::clamp_metrics_str(w.metrics.clone());
    let req_bytes = w.request_bytes.filter(|v| *v >= 0);
    let resp_bytes = w.response_bytes.filter(|v| *v >= 0);
    let ttfb_ms = w.ttfb_ms.filter(|v| *v >= 0);
    let ttft_ms = w.ttft_ms.filter(|v| *v >= 0);
    let reasoning_tokens = w.reasoning_tokens.filter(|v| *v >= 0);
    let cache_write_1h_tokens = w.cache_write_1h_tokens.filter(|v| *v >= 0);
    let cache_ttl = sanitize_cache_ttl(w.cache_ttl.as_deref());
    let retry_count = w.retry_count.unwrap_or(0).max(0);

    let mut changed = false;
    match existing {
        None => {
            conn.prepare_cached(
                "INSERT INTO llm_calls(
                    id, session_id, model_id, reasoning_effort, cache_ttl, input_end_position, input_head,
                    started_at, finished_at, status, upstream_response_id, http_status,
                    error_summary, raw_usage, input_uncached_tokens, cache_read_tokens,
                    cache_write_tokens, cache_write_1h_tokens, output_tokens, pricing_snapshot, cost_nano_usd,
                    request_bytes, response_bytes, ttfb_ms, ttft_ms, reasoning_tokens,
                    retry_count, metrics, origin_node_id, origin_seq
                 ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            )?
            .execute(params![
                w.id,
                effective_sid,
                w.model_id,
                &w.reasoning_effort,
                &cache_ttl,
                w.input_end_position,
                w.input_head,
                w.started_at,
                w.finished_at,
                &w.status,
                &bounded_resp_id,
                w.http_status,
                &bounded_err,
                &bounded_usage,
                w.input_uncached_tokens,
                w.cache_read_tokens,
                w.cache_write_tokens,
                cache_write_1h_tokens,
                w.output_tokens,
                &w.pricing_snapshot,
                w.cost_nano_usd,
                req_bytes,
                resp_bytes,
                ttfb_ms,
                ttft_ms,
                reasoning_tokens,
                retry_count,
                &bounded_metrics,
                &w.origin_node_id,
                w.origin_seq
            ])?;
            changed = true;
        }
        Some((cur_sid, cur_status, cur_seq)) => {
            let cur_terminal = cur_status != "in_flight";
            let in_terminal = w.status != "in_flight";
            let upgrade_status = !cur_terminal && in_terminal
                || (cur_terminal && in_terminal && w.origin_seq > cur_seq);
            let detach_sid = cur_sid.is_some() && effective_sid.is_none();
            if upgrade_status || detach_sid {
                let next_sid = if cur_sid.is_none() || effective_sid.is_none() {
                    None
                } else {
                    cur_sid
                };
                if upgrade_status {
                    conn.prepare_cached(
                        "UPDATE llm_calls
                         SET session_id=?2, finished_at=?3, status=?4, upstream_response_id=?5,
                             http_status=?6, error_summary=?7, raw_usage=?8,
                             input_uncached_tokens=?9, cache_read_tokens=?10,
                             cache_write_tokens=?11, cache_write_1h_tokens=?12, output_tokens=?13,
                             pricing_snapshot=?14, cost_nano_usd=?15,
                             request_bytes=?16, response_bytes=?17, ttfb_ms=?18, ttft_ms=?19,
                             reasoning_tokens=?20, retry_count=?21, metrics=?22, origin_seq=?23
                         WHERE id=?1",
                    )?
                    .execute(params![
                        w.id,
                        next_sid,
                        w.finished_at,
                        &w.status,
                        &bounded_resp_id,
                        w.http_status,
                        &bounded_err,
                        &bounded_usage,
                        w.input_uncached_tokens,
                        w.cache_read_tokens,
                        w.cache_write_tokens,
                        cache_write_1h_tokens,
                        w.output_tokens,
                        &w.pricing_snapshot,
                        w.cost_nano_usd,
                        req_bytes,
                        resp_bytes,
                        ttfb_ms,
                        ttft_ms,
                        reasoning_tokens,
                        retry_count,
                        &bounded_metrics,
                        w.origin_seq.max(cur_seq)
                    ])?;
                } else {
                    conn.prepare_cached("UPDATE llm_calls SET session_id=NULL WHERE id=?")?
                        .execute([w.id])?;
                }
                changed = true;
            }
        }
    }
    Ok(changed)
}

pub fn apply_catalog_delta(
    tx: &mut DbTx<'_>,
    delta: &CatalogDelta,
    sender_scopes: &crate::cluster::gov::DataScopes,
) -> Result<CatalogMergeOutcome> {
    tx.savepoint("merge_catalog_delta", |tx| {
        let mut out = CatalogMergeOutcome::default();
        if sender_scopes.catalog_write || sender_scopes.secrets_write {
            for p in &delta.providers {
                let (changed, _) =
                    merge_provider_wire_with_secret_policy(tx, p, sender_scopes.secrets_write)?;
                if changed {
                    out.changed = true;
                    out.catalog_changed = true;
                }
            }
        }
        if sender_scopes.catalog_write {
            for m in &delta.models {
                let (changed, _) = merge_model_wire(tx, m)?;
                if changed {
                    out.changed = true;
                    out.catalog_changed = true;
                }
            }
            for p in &delta.profiles {
                if merge_profile_wire(tx, p)? {
                    out.changed = true;
                    out.catalog_changed = true;
                }
            }
            for e in &delta.extensions {
                if merge_extension_wire(tx, e)? {
                    out.changed = true;
                    out.catalog_changed = true;
                }
            }
            for f in &delta.extension_files {
                if merge_extension_file_wire(tx, f)? {
                    out.changed = true;
                    out.catalog_changed = true;
                }
            }
            for kv in &delta.ext_kv {
                if merge_ext_kv_wire(tx, kv)? {
                    out.changed = true;
                    out.catalog_changed = true;
                }
            }
        }
        if sender_scopes.secrets_write {
            for s in &delta.mcp_servers {
                let (changed, ch) = merge_mcp_server_wire(tx, s)?;
                if changed {
                    out.changed = true;
                }
                if let Some(ch) = ch {
                    out.mcp_changes.push(ch);
                }
            }
        }
        if sender_scopes.sessions_write {
            for sess in &delta.sessions {
                if !sess.deleted {
                    mark_hot_session_dirty(tx, sess.id)?;
                    out.touched_sessions.push(sess.id);
                }
                match merge_session_wire(tx, sess)? {
                    SessionMergeResult::Unchanged => {}
                    SessionMergeResult::Updated {
                        deleted,
                        branch_switched,
                        context_advanced,
                        head_rewritten,
                    } => {
                        out.changed = true;
                        if head_rewritten {
                            out.notify_catalog = true;
                        }
                        if deleted {
                            out.deleted_sessions.insert(sess.id);
                        } else {
                            out.changed_sessions.insert(sess.id);
                            if branch_switched {
                                out.switched_sessions.insert(sess.id);
                            } else if context_advanced {
                                out.resync_sessions.insert(sess.id);
                            }
                        }
                    }
                }
            }
            let mut origin_ok_cache: HashMap<String, bool> = HashMap::new();
            let mut origin_allowed = |conn: &Connection, origin: &str| -> Result<bool> {
                if let Some(&allowed) = origin_ok_cache.get(origin) {
                    return Ok(allowed);
                }
                let allowed = crate::cluster::gov::node_can_write_data(conn, origin, |d| {
                    d.sessions_write
                })?;
                origin_ok_cache.insert(origin.to_owned(), allowed);
                Ok(allowed)
            };
            if let [call] = delta.calls.as_slice()
                && delta.calls_vector.is_empty()
            {
                if origin_allowed(tx.conn, &call.origin_node_id)? {
                    out.changed |= merge_llm_call_wire(tx, call)?;
                }
            } else {
                let mut maxima: BTreeMap<&str, i64> = BTreeMap::new();
                for (origin, &seq) in &delta.calls_vector {
                    if origin_allowed(tx.conn, origin)? {
                        maxima.insert(origin.as_str(), seq);
                    }
                }
                for call in &delta.calls {
                    if !origin_allowed(tx.conn, &call.origin_node_id)? {
                        continue;
                    }
                    out.changed |= merge_llm_call_row(tx, call)?;
                    let max = maxima.entry(&call.origin_node_id).or_default();
                    *max = (*max).max(call.origin_seq);
                }
                for (origin, seq) in maxima {
                    advance_vector(tx, CALLS_SCOPE, origin, seq)?;
                }
            }
        }
        Ok(out)
    })
}

pub fn merge_attachment_refs(conn: &Connection, refs: &[AttachmentRef]) -> Result<bool> {
    let mut has_missing = false;
    let now = chrono::Utc::now().timestamp_millis();
    for r in refs {
        id::observe_id(r.id);
        if r.byte_len <= 0 || r.byte_len > crate::media::MAX_ATTACHMENT_BYTES as i64 {
            return Err(Error::bad("invalid attachment metadata byte_len"));
        }
        let present = crate::media::attachment_blob_present(conn, &r.content_hash, r.byte_len)?;
        let inserted = conn.prepare_cached(
            "INSERT INTO attachments(id, mime_type, content_hash, byte_len, created_at, local_present)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(id) DO NOTHING",
        )?.execute(params![r.id, &r.mime_type, &r.content_hash, r.byte_len, now, present])?;
        has_missing |= inserted > 0 && !present;
    }
    Ok(has_missing)
}

// All IDs in this slice were inserted by this page. The chain accounts for N-1 child
// edges. Any additional edge was already present and can change an orphan subtree.
fn extend_page_leaf(
    tx: &DbTx<'_>,
    sid: SessionId,
    nodes: &[&ContextNodeWire],
    had_prunes: bool,
) -> Result<bool> {
    let (Some(first), Some(last)) = (nodes.first(), nodes.last()) else {
        return Ok(false);
    };
    if !nodes
        .windows(2)
        .all(|w| w[1].parent_id == Some(w[0].id) && w[1].depth - 1 == w[0].depth)
    {
        return Ok(false);
    }
    if let Some(parent) = first.parent_id {
        let live = tx
            .prepare_cached(
                "SELECT 1 FROM session_leaves WHERE session_id=?1 AND head_id=?2 AND depth=?3",
            )?
            .exists(params![sid, parent, first.depth - 1])?;
        if !live
            || (had_prunes
                && tx.validation_cache.materialized_tip != Some((sid, parent))
                && !node_branch_complete(tx, sid, parent)?)
        {
            return Ok(false);
        }
    } else if had_prunes || first.depth != 1 {
        return Ok(false);
    }
    let ids = serde_json::to_string(&nodes.iter().map(|n| n.id).collect::<Vec<_>>())
        .map_err(|e| Error::internal(e.to_string()))?;
    let edges: i64 = tx.prepare_cached(
        "SELECT count(*) FROM json_each(?2) j CROSS JOIN context_nodes c WHERE c.session_id=?1 AND c.parent_id=j.value",
    )?.query_row(params![sid, ids], |r| r.get(0))?;
    if edges != nodes.len() as i64 - 1 || (had_prunes && tx.prepare_cached(
        "SELECT 1 FROM json_each(?2) j WHERE EXISTS(SELECT 1 FROM pruned_context_nodes p WHERE p.session_id=?1 AND p.context_node_id=j.value)
         OR NOT EXISTS(SELECT 1 FROM context_nodes c JOIN items i ON i.id=c.item_id AND i.session_id=c.session_id WHERE c.id=j.value) LIMIT 1",
    )?.exists(params![sid, ids])?) {
        return Ok(false);
    }
    if let Some(parent) = first.parent_id {
        tx.prepare_cached("DELETE FROM session_leaves WHERE session_id=?1 AND head_id=?2")?
            .execute(params![sid, parent])?;
    }
    tx.prepare_cached("INSERT INTO session_leaves(session_id,head_id,depth,last_item_id,origin_node_id) VALUES(?1,?2,?3,?4,?5)")?
        .execute(params![sid, last.id, last.depth, last.item_id, last.origin_node_id])?;
    Ok(true)
}

pub fn apply_session_delta(
    tx: &mut DbTx<'_>,
    delta: &SessionDelta,
    sender_scopes: &crate::cluster::gov::DataScopes,
) -> Result<SessionMergeOutcome> {
    if !sender_scopes.sessions_write {
        return Err(Error::forbidden("peer lacks sessions_write permission"));
    }
    let sid = delta.session_id;
    id::observe_id(sid);
    // Validate every origin_node_id in this session delta holds sessions_write permission.
    {
        let mut origin_cache: HashMap<&str, bool> = HashMap::new();
        let origins = delta
            .items
            .iter()
            .map(|i| i.origin_node_id.as_str())
            .chain(delta.context_nodes.iter().map(|n| n.origin_node_id.as_str()))
            .chain(
                delta
                    .context_nodes
                    .iter()
                    .filter(|n| !n.mut_node_id.is_empty())
                    .map(|n| n.mut_node_id.as_str()),
            )
            .chain(delta.context_edges.iter().map(|e| e.origin_node_id.as_str()))
            .chain(delta.node_layout.iter().map(|l| l.origin_node_id.as_str()))
            .chain(delta.turn_settled.iter().map(|t| t.origin_node_id.as_str()))
            .chain(
                delta
                    .invalidated_warnings
                    .iter()
                    .map(|w| w.origin_node_id.as_str()),
            )
            .chain(
                delta
                    .pruned_context_nodes
                    .iter()
                    .map(|p| p.origin_node_id.as_str()),
            )
            .chain(delta.advanced_vector.keys().map(String::as_str))
            .chain(delta.advanced_mut_vector.keys().map(String::as_str));
        for origin in origins {
            let allowed = if let Some(&v) = origin_cache.get(origin) {
                v
            } else {
                let v = crate::cluster::gov::node_can_write_data(tx.conn, origin, |d| {
                    d.sessions_write
                })?;
                origin_cache.insert(origin, v);
                v
            };
            if !allowed {
                return Err(Error::forbidden(format!(
                    "origin node {origin} lacks sessions_write permission"
                )));
            }
        }
    }
    tx.savepoint("merge_session_delta", |tx| {
        let conn = tx.conn;
        let mut out = SessionMergeOutcome::default();
        let local_deleted: bool = conn
            .prepare_cached("SELECT coalesce((SELECT deleted FROM sessions WHERE id=?), 0)")?
            .query_row([sid], |r| r.get(0))?;
        if local_deleted {
            return Ok(out);
        }
        if delta.deleted {
            let exists: bool = conn
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?)")?
                .query_row([sid], |r| r.get(0))?;
            if exists {
                tombstone_session(tx, sid)?;
            } else {
                let rev = next_catalog_rev(tx)?;
                tx.prepare_cached(
                    "INSERT INTO sessions(
                        id, title, title_ts, created_at, updated_at,
                        status, last_error, status_ts, model_id, reasoning_effort, selection_ts,
                        active_head, active_head_ts, deleted, sync_rev
                     ) VALUES(?1,'','',0,0,'idle','','','',NULL,'',NULL,'',1,?2)",
                )?
                .execute(params![sid, rev])?;
                cleanup_deleted_session_data(tx, sid)?;
            }
            out.changed = true;
            out.catalog_changed = true;
            out.deleted = true;
            return Ok(out);
        }

        if !delta.attachments.is_empty() {
            out.has_null_attachments |= merge_attachment_refs(conn, &delta.attachments)?;
        }

        let scope = session_scope(sid);
        let mut_scope = session_mut_scope(sid);
        let mut content_touched = false;
        let mut edges_changed = false;
        let mut inserted_nodes = Vec::new();
        let mut pruned_inserted = false;
        let mut prev_max_visible: Option<ItemId> = None;
        let prev_active_pos: i64 = if !delta.items.is_empty()
            || !delta.context_nodes.is_empty()
            || !delta.context_edges.is_empty()
            || !delta.pruned_context_nodes.is_empty()
        {
            conn.prepare_cached("SELECT coalesce(max(position), -1) FROM active_context WHERE session_id=?1")?
                .query_row([sid], |r| r.get(0))?
        } else { -1 };
        let mut keys = PendingKeys::Page(HashSet::new());

        for iw in &delta.invalidated_warnings {
            id::observe_id(iw.item_id);
            id::observe_id(iw.session_id);
            if iw.session_id != sid {
                return Err(Error::bad("invalidated_warning session mismatch"));
            }
            let ins = conn
                .prepare_cached(
                    "INSERT INTO invalidated_warnings(item_id, session_id, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4)
                     ON CONFLICT(item_id, origin_node_id) DO NOTHING",
                )?
                .execute(params![iw.item_id, sid, &iw.origin_node_id, iw.origin_seq])?;
            if ins > 0 {
                conn.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?
                    .execute(params![sid, iw.item_id])?;
                out.changed = true;
                content_touched = true;
            }
        }

        let mut newly_inserted_items = HashSet::new();
        for item in &delta.items {
            id::observe_id(item.id);
            id::observe_id(item.session_id);
            if let Some(t) = item.target_id {
                id::observe_id(t);
            }
            if let Some(c) = item.llm_call_id {
                id::observe_id(c);
            }
            if let Some(cm) = item.codemode_call_item_id {
                id::observe_id(cm);
            }
            if item.session_id != sid {
                return Err(Error::bad("item session mismatch"));
            }
            if (item.payload_len.is_some() || item.payload_hash.is_some()) && item.payload.is_empty() {
                return Err(Error::bad("unresolved oversized item payload"));
            }
            let payload_val: Value = serde_json::from_str(&item.payload)
                .map_err(|_| Error::bad("invalid item payload JSON"))?;
            let ins = conn
                .prepare_cached(
                    "INSERT INTO items(
                        id, session_id, kind, payload, target_id, llm_call_id,
                        idempotency_key, codemode_call_item_id, origin_node_id, origin_seq
                     ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                     ON CONFLICT(id) DO NOTHING",
                )?
                .execute(params![
                    item.id,
                    sid,
                    &item.kind,
                    &item.payload,
                    item.target_id,
                    item.llm_call_id,
                    &item.idempotency_key,
                    item.codemode_call_item_id,
                    &item.origin_node_id,
                    item.origin_seq
                ])?;
            if ins > 0 {
                // This is the first successful insert. Excluding it gives the pre-page maximum:
                // duplicate items and warning invalidations cannot change history visibility.
                if out.new_items.is_empty() {
                    let upper: Option<ItemId> = conn.prepare_cached(
                        "SELECT max(id) FROM items WHERE session_id=?1 AND id!=?2",
                    )?.query_row(params![sid, item.id], |r| r.get(0))?;
                    if upper.is_some_and(|max| delta.items.iter().any(|incoming| incoming.id < max)) {
                        prev_max_visible = conn.prepare_cached(
                            "SELECT max(id) FROM items WHERE session_id=?1 AND id<>?2
                             AND (EXISTS(SELECT 1 FROM active_context ac WHERE ac.session_id=?1 AND ac.item_id=items.id)
                               OR NOT EXISTS(SELECT 1 FROM context_nodes cn WHERE cn.session_id=?1 AND cn.item_id=items.id))",
                        )?.query_row(params![sid, item.id], |r| r.get(0))?;
                    }
                }
                on_item_inserted_with_keys(conn, sid, item.id, &item.kind, &payload_val, item.target_id, &mut keys)?;
                newly_inserted_items.insert(item.id);
                out.new_items.push(item.id);
                out.changed = true;
                content_touched = true;
            }
        }

        let had_pruned = has_pruned_context_nodes(conn, sid)?;
        let mut newly_branched_preexisting = HashSet::new();
        for node in &delta.context_nodes {
            id::observe_id(node.id);
            id::observe_id(node.session_id);
            if let Some(iid) = node.item_id {
                id::observe_id(iid);
            }
            if let Some(p) = node.parent_id {
                id::observe_id(p);
            }
            if node.session_id != sid {
                return Err(Error::bad("context_node session mismatch"));
            }
            if !node.payload_ts.is_empty() {
                tx.observe_hlc(&node.payload_ts)?;
            }
            if let Some(iid) = node.item_id
                && !newly_inserted_items.contains(&iid)
            {
                let was_unbranched: bool = tx
                    .prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND session_id=?2)
                           AND NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?2 AND item_id=?1)",
                    )?
                    .query_row(params![iid, sid], |r| r.get(0))?;
                if was_unbranched {
                    newly_branched_preexisting.insert(iid);
                }
            }
            let existing_ts: Option<String> = tx
                .prepare_cached("SELECT payload_ts FROM context_nodes WHERE id=?1 AND session_id=?2")?
                .query_row(params![node.id, sid], |r| r.get(0))
                .optional()?;
            if existing_ts.is_none() {
                let ins = tx
                    .prepare_cached(
                        "INSERT INTO context_nodes(
                            id, session_id, parent_id, depth, kind, item_id, turn_group_id,
                            payload, send_to_llm, payload_ts, mut_node_id, mut_seq, origin_node_id, origin_seq
                         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                         ON CONFLICT(id) DO NOTHING",
                    )?
                    .execute(params![
                        node.id,
                        sid,
                        node.parent_id,
                        node.depth,
                        &node.kind,
                        node.item_id,
                        &node.turn_group_id,
                        &node.payload,
                        i64::from(node.send_to_llm),
                        &node.payload_ts,
                        &node.mut_node_id,
                        node.mut_seq,
                        &node.origin_node_id,
                        node.origin_seq
                    ])?;
                if ins > 0 {
                    if node.kind == "content_block" {
                        let mut att_refs = HashSet::new();
                        collect_attachment_refs_from_item(&node.payload, &mut att_refs);
                        for aid in att_refs {
                            tx.prepare_cached(
                                "INSERT INTO item_attachments(session_id, item_id, attachment_id)
                                 VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
                            )?
                            .execute(params![sid, node.id.as_str(), aid])?;
                        }
                    }
                    on_context_node_inserted(
                        tx.conn,
                        sid,
                        node.id,
                        node.parent_id,
                        node.depth,
                        node.item_id,
                        &node.origin_node_id,
                        true,
                        &mut keys,
                    )?;
                    out.changed = true;
                    content_touched = true;
                    inserted_nodes.push(node);
                }
            } else if let Some(cur_ts) = existing_ts
                && !node.payload_ts.is_empty()
                && node.payload_ts > cur_ts
            {
                tx.prepare_cached(
                    "UPDATE context_nodes
                     SET payload=?3, payload_ts=?4, mut_node_id=?5, mut_seq=?6
                     WHERE id=?1 AND session_id=?2",
                )?
                .execute(params![
                    node.id,
                    sid,
                    &node.payload,
                    &node.payload_ts,
                    &node.mut_node_id,
                    node.mut_seq
                ])?;
                if node.kind == "content_block" {
                    tx.prepare_cached(
                        "DELETE FROM item_attachments WHERE session_id=?1 AND item_id=?2",
                    )?
                    .execute(params![sid, node.id.as_str()])?;
                    let mut att_refs = HashSet::new();
                    collect_attachment_refs_from_item(&node.payload, &mut att_refs);
                    for aid in att_refs {
                        tx.prepare_cached(
                            "INSERT INTO item_attachments(session_id, item_id, attachment_id)
                             VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
                        )?
                        .execute(params![sid, node.id.as_str(), aid])?;
                    }
                }
                tx.invalidate_validation(sid);
                out.changed = true;
                content_touched = true;
            }
        }

        for edge in &delta.context_edges {
            id::observe_id(edge.session_id);
            id::observe_id(edge.child_id);
            id::observe_id(edge.parent_id);
            if edge.session_id != sid {
                return Err(Error::bad("context_edge session mismatch"));
            }
            if !edge.hlc_ts.is_empty() {
                tx.observe_hlc(&edge.hlc_ts)?;
            }
            let cur_ts: Option<String> = tx
                .prepare_cached(
                    "SELECT hlc_ts FROM context_edges WHERE session_id=?1 AND child_id=?2 AND parent_id=?3",
                )?
                .query_row(params![sid, edge.child_id, edge.parent_id], |r| r.get(0))
                .optional()?;
            if cur_ts.as_deref().is_none_or(|t| edge.hlc_ts.as_str() > t) {
                tx.prepare_cached(
                    "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(session_id, child_id, parent_id) DO UPDATE SET
                        ord=excluded.ord,
                        deleted=excluded.deleted,
                        hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id,
                        origin_seq=excluded.origin_seq",
                )?
                .execute(params![
                    sid,
                    edge.child_id,
                    edge.parent_id,
                    edge.ord,
                    i64::from(edge.deleted),
                    &edge.hlc_ts,
                    &edge.origin_node_id,
                    edge.origin_seq
                ])?;
                let primary: Option<ContextNodeId> = tx
                    .prepare_cached(
                        "SELECT parent_id FROM context_edges
                         WHERE session_id=?1 AND child_id=?2 AND deleted=0
                         ORDER BY ord ASC, parent_id ASC LIMIT 1",
                    )?
                    .query_row(params![sid, edge.child_id], |r| r.get(0))
                    .optional()?;
                tx.prepare_cached(
                    "UPDATE context_nodes SET parent_id=?3 WHERE id=?1 AND session_id=?2",
                )?
                .execute(params![edge.child_id, sid, primary])?;
                out.changed = true;
                content_touched = true;
                edges_changed = true;
            }
        }

        for layout in &delta.node_layout {
            id::observe_id(layout.session_id);
            if layout.session_id != sid {
                return Err(Error::bad("node_layout session mismatch"));
            }
            if !layout.hlc_ts.is_empty() {
                tx.observe_hlc(&layout.hlc_ts)?;
            }
            let cur_ts: Option<String> = tx
                .prepare_cached(
                    "SELECT hlc_ts FROM node_layout WHERE session_id=?1 AND node_id=?2",
                )?
                .query_row(params![sid, &layout.node_id], |r| r.get(0))
                .optional()?;
            if cur_ts.as_deref().is_none_or(|t| layout.hlc_ts.as_str() > t) {
                tx.prepare_cached(
                    "INSERT INTO node_layout(session_id, node_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                     ON CONFLICT(session_id, node_id) DO UPDATE SET
                        x=excluded.x,
                        y=excluded.y,
                        collapsed=excluded.collapsed,
                        color=excluded.color,
                        hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id,
                        origin_seq=excluded.origin_seq",
                )?
                .execute(params![
                    sid,
                    &layout.node_id,
                    layout.x,
                    layout.y,
                    i64::from(layout.collapsed),
                    &layout.color,
                    &layout.hlc_ts,
                    &layout.origin_node_id,
                    layout.origin_seq
                ])?;
                out.changed = true;
            }
        }
        let conn = tx.conn;

        for ts in &delta.turn_settled {
            id::observe_id(ts.context_node_id);
            id::observe_id(ts.session_id);
            if ts.session_id != sid {
                return Err(Error::bad("turn_settled session mismatch"));
            }
            let ins = conn
                .prepare_cached(
                    "INSERT INTO turn_settled(
                        context_node_id, session_id, origin_node_id, origin_seq
                     ) VALUES(?1, ?2, ?3, ?4)
                     ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
                )?
                .execute(params![
                    ts.context_node_id,
                    sid,
                    &ts.origin_node_id,
                    ts.origin_seq
                ])?;
            if ins > 0 {
                out.changed = true;
            }
        }

        for pn in &delta.pruned_context_nodes {
            id::observe_id(pn.context_node_id);
            id::observe_id(pn.session_id);
            if pn.session_id != sid {
                return Err(Error::bad("pruned_context_node session mismatch"));
            }
            let ins = conn
                .prepare_cached(
                    "INSERT INTO pruned_context_nodes(
                        context_node_id, session_id, origin_node_id, origin_seq
                     ) VALUES(?1, ?2, ?3, ?4)
                     ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
                )?
                .execute(params![
                    pn.context_node_id,
                    sid,
                    &pn.origin_node_id,
                    pn.origin_seq
                ])?;
            if ins > 0 {
                out.changed = true;
                content_touched = true;
                pruned_inserted = true;
            }
        }

        keys.finish(conn, sid)?;

        for (origin_node_id, &claimed_seq) in &delta.advanced_vector {
            let cur_seq: i64 = conn
                .prepare_cached(
                    "SELECT coalesce((SELECT seq FROM sync_vectors WHERE scope=?1 AND node_id=?2), 0)",
                )?
                .query_row(params![&scope, origin_node_id], |r| r.get(0))?;
            if claimed_seq > cur_seq {
                let mut seq_stmt = conn.prepare_cached(
                    "SELECT origin_seq FROM items
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM context_nodes
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM turn_settled
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM invalidated_warnings
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM pruned_context_nodes
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4",
                )?;
                let present: HashSet<i64> = seq_stmt
                    .query_map(params![sid, origin_node_id, cur_seq, claimed_seq], |r| r.get(0))?
                    .collect::<rusqlite::Result<HashSet<_>>>()?;
                for seq in (cur_seq + 1)..=claimed_seq {
                    if !present.contains(&seq) {
                        return Err(Error::bad(format!(
                            "incomplete session delta vector for origin {origin_node_id}: missing origin_seq {seq}"
                        )));
                    }
                }
                advance_vector(conn, &scope, origin_node_id, claimed_seq)?;
            }
        }

        for (origin_node_id, &claimed_seq) in &delta.advanced_mut_vector {
            advance_vector(conn, &mut_scope, origin_node_id, claimed_seq)?;
        }

        let mut extension = None;
        if pruned_inserted || edges_changed {
            tx.invalidate_validation(sid);
            rebuild_session_leaves(tx, sid)?;
        } else if let (Some(first), Some(last)) = (inserted_nodes.first(), inserted_nodes.last()) {
            if extend_page_leaf(tx, sid, &inserted_nodes, had_pruned)? {
                if let Some(parent) = first.parent_id && tx.validation_cache.materialized_tip == Some((sid, parent)) {
                    extension = Some((parent, last.id));
                }
            } else {
                rebuild_session_leaves(tx, sid)?;
            }
        }
        if (pruned_inserted || edges_changed || !inserted_nodes.is_empty())
            && (had_pruned || pruned_inserted)
            && ensure_active_head_not_pruned(tx, sid, extension)?
        {
            out.reset_view = true;
            out.catalog_changed = true;
            content_touched = true;
        }

        if content_touched {
            let change = reconcile_active_context(tx, sid)?;
            match change {
                ActiveContextChange::Switched(_) | ActiveContextChange::Cleared => {
                    out.reset_view = true;
                }
                ActiveContextChange::Appended(_) => {
                    let mut appended_stmt = conn.prepare_cached(
                        "SELECT item_id FROM active_context
                         WHERE session_id=?1 AND position>?2 AND item_id IS NOT NULL
                         ORDER BY position ASC",
                    )?;
                    let appended_ids = appended_stmt
                        .query_map(params![sid, prev_active_pos], |r| r.get::<_, ItemId>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    for item_id in appended_ids {
                        if !newly_inserted_items.contains(&item_id)
                            && !newly_branched_preexisting.contains(&item_id)
                        {
                            out.reset_view = true;
                            break;
                        }
                    }
                }
                ActiveContextChange::Unchanged | ActiveContextChange::Incomplete => {}
            }
        }

        if !out.reset_view && !newly_branched_preexisting.is_empty() {
            let mut in_active = conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM active_context WHERE session_id=?1 AND item_id=?2)",
            )?;
            for &item_id in &newly_branched_preexisting {
                if !in_active.query_row(params![sid, item_id], |r| r.get::<_, bool>(0))? {
                    out.reset_view = true;
                    break;
                }
            }
        }

        if !out.reset_view && !out.new_items.is_empty() {
            let mut vis_stmt = conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM active_context WHERE session_id=?1 AND item_id=?2)
                 OR NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?1 AND item_id=?2)",
            )?;
            let mut visible = Vec::with_capacity(out.new_items.len());
            for item_id in out.new_items {
                if vis_stmt.query_row(params![sid, item_id], |r| r.get::<_, bool>(0))? {
                    if prev_max_visible.is_some_and(|prev_max| item_id < prev_max) {
                        out.out_of_order_view = true;
                    }
                    visible.push(item_id);
                }
            }
            out.new_items = visible;
        } else if out.reset_view {
            out.new_items.clear();
        }
        if out.changed {
            touch_session_body(tx, sid)?;
            out.catalog_changed = true;
        }
        Ok(out)
    })
}

enum CatalogKey {
    Provider(ProviderId),
    Model(ModelId),
    Mcp(McpServerId),
    Profile(ProfileId),
    Extension(String),
    ExtensionFile(String, String),
    ExtKv(String, String),
    Session(SessionId),
}

struct CatalogMeta {
    sync_rev: i64,
    est_bytes: usize,
    key: CatalogKey,
}

fn collect_bounded_metas<T>(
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

// The JSON array parameter keeps every batch the same prepared-statement shape. The ordinal is
// carried through the PK join so SQLite never has to sort full payloads to restore page order.
fn page_rows<K: Serialize, T>(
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

// The compatibility queries use the same page estimates and operate on the same bare columns.
// Build each old-SQLite statement once. Modern connections prepare the literal unchanged.
fn legacy_byte_lengths(sql: &str) -> String {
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

macro_rules! size_sql {
    ($available:expr, $sql:literal) => {{
        static LEGACY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        if $available {
            $sql
        } else {
            LEGACY.get_or_init(|| legacy_byte_lengths($sql)).as_str()
        }
    }};
}

fn model_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ModelWire> {
    Ok(ModelWire {
        id: r.get(0)?,
        provider_id: r.get(1)?,
        model_key: r.get(2)?,
        identity_ts: r.get(3)?,
        context_window_tokens: r.get(4)?,
        context_window_ts: r.get(5)?,
        max_output_tokens: r.get(6)?,
        max_output_ts: r.get(7)?,
        input_modalities: r.get(8)?,
        input_modalities_ts: r.get(9)?,
        reasoning_efforts: r.get(10)?,
        reasoning_efforts_ts: r.get(11)?,
        cache_ttls: r.get(12)?,
        cache_ttls_ts: r.get(13)?,
        pricing: r.get(14)?,
        pricing_ts: r.get(15)?,
        archived_at: r.get(16)?,
        archived_ts: r.get(17)?,
        sync_rev: r.get(18)?,
    })
}

fn profile_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ProfileWire> {
    Ok(ProfileWire {
        id: r.get(0)?,
        name: r.get(1)?,
        name_ts: r.get(2)?,
        description: r.get(3)?,
        description_ts: r.get(4)?,
        model_id: r.get(5)?,
        reasoning_effort: r.get(6)?,
        cache_ttl: r.get(7)?,
        selection_ts: r.get(8)?,
        system_blocks_json: r.get(9)?,
        system_blocks_ts: r.get(10)?,
        content_blocks_json: r.get(11)?,
        content_blocks_ts: r.get(12)?,
        extensions_json: r.get(13)?,
        extensions_ts: r.get(14)?,
        deleted: r.get(15)?,
        deleted_ts: r.get(16)?,
        sync_rev: r.get(17)?,
    })
}

fn extension_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ExtensionWire> {
    Ok(ExtensionWire {
        id: r.get(0)?,
        content_hash: r.get(1)?,
        manifest_json: r.get(2)?,
        enabled_default: r.get(3)?,
        pin_node_id: r.get(4)?,
        config_json: r.get(5)?,
        deleted: r.get(6)?,
        hlc_ts: r.get(7)?,
        sync_rev: r.get(8)?,
    })
}

fn session_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<SessionWire> {
    Ok(SessionWire {
        id: r.get(0)?,
        title: r.get(1)?,
        title_ts: r.get(2)?,
        created_at: r.get(3)?,
        updated_at: r.get(4)?,
        status: r.get(5)?,
        last_error: crate::calls::truncate_utf8(
            &r.get::<_, String>(6)?,
            crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
        ),
        status_ts: r.get(7)?,
        model_id: r.get(8)?,
        reasoning_effort: r.get(9)?,
        cache_ttl: r.get(10)?,
        selection_ts: r.get(11)?,
        profile_id: r.get(12)?,
        extensions_json: r.get(13)?,
        extensions_ts: r.get(14)?,
        active_head: r.get(15)?,
        active_head_ts: r.get(16)?,
        deleted: r.get(17)?,
        sync_rev: r.get(18)?,
    })
}

fn call_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LlmCallWire> {
    Ok(LlmCallWire {
        id: r.get(0)?,
        session_id: r.get(1)?,
        model_id: r.get(2)?,
        reasoning_effort: r.get(3)?,
        cache_ttl: r.get(4)?,
        input_end_position: r.get(5)?,
        input_head: r.get(6)?,
        started_at: r.get(7)?,
        finished_at: r.get(8)?,
        status: r.get(9)?,
        upstream_response_id: crate::calls::clamp_response_id(r.get(10)?),
        http_status: r.get(11)?,
        error_summary: r
            .get::<_, Option<String>>(12)?
            .map(|s| crate::calls::truncate_utf8(&s, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES)),
        raw_usage: crate::calls::clamp_raw_usage_str(r.get(13)?),
        input_uncached_tokens: r.get(14)?,
        cache_read_tokens: r.get(15)?,
        cache_write_tokens: r.get(16)?,
        cache_write_1h_tokens: r.get(17)?,
        output_tokens: r.get(18)?,
        pricing_snapshot: r.get(19)?,
        cost_nano_usd: r.get(20)?,
        request_bytes: r.get(21)?,
        response_bytes: r.get(22)?,
        ttfb_ms: r.get(23)?,
        ttft_ms: r.get(24)?,
        reasoning_tokens: r.get(25)?,
        retry_count: Some(r.get(26)?),
        metrics: crate::calls::clamp_metrics_str(r.get(27)?),
        origin_node_id: r.get(28)?,
        origin_seq: r.get(29)?,
    })
}

pub fn read_catalog_delta(
    conn: &Connection,
    has_octet_length: bool,
    since_rev: i64,
    remote_calls_vector: &BTreeMap<String, i64>,
    peer_scopes: &crate::cluster::gov::DataScopes,
) -> Result<CatalogDelta> {
    let db_epoch: String =
        conn.query_row("SELECT db_epoch FROM local_node WHERE id=1", [], |r| r.get(0))?;
    let head_rev = current_catalog_rev(conn)?;
    if !peer_scopes.any_read() {
        return Ok(CatalogDelta {
            db_epoch,
            next_rev: head_rev,
            has_more: false,
            ..Default::default()
        });
    }
    let mut metas: Vec<CatalogMeta> = Vec::new();
    let mut safe_ceiling = i64::MAX;

    if peer_scopes.catalog_read || peer_scopes.secrets_read {
        let mut stmt = conn.prepare_cached(size_sql!(has_octet_length,
            "SELECT id, sync_rev,
                    octet_length(name) + octet_length(base_url)
                    + coalesce(octet_length(api_key), 0) + length(protocol) + length(protocol_ts) + 192
             FROM llm_providers WHERE sync_rev > ?1
             ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"))?;
        let list = stmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(2)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(256).saturating_mul(2).saturating_add(192),
                    key: CatalogKey::Provider(r.get(0)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(list, |m| m.sync_rev, &mut metas, &mut safe_ceiling);
    }

    if peer_scopes.catalog_read {
        let mut stmt = conn.prepare_cached(size_sql!(
            has_octet_length,
            "SELECT id, sync_rev,
                    octet_length(model_key) + octet_length(input_modalities)
                    + octet_length(reasoning_efforts) + octet_length(max_output_ts)
                    + coalesce(octet_length(pricing), 0) + 320
             FROM llm_models WHERE sync_rev > ?1
             ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
        ))?;
        let list = stmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(2)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(256).saturating_mul(2).saturating_add(256),
                    key: CatalogKey::Model(r.get(0)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(list, |m| m.sync_rev, &mut metas, &mut safe_ceiling);

        let mut pstmt = conn.prepare_cached(size_sql!(
            has_octet_length,
            "SELECT id, sync_rev,
                    octet_length(name) + octet_length(description)
                    + octet_length(system_blocks_json) + octet_length(content_blocks_json)
                    + octet_length(extensions_json) + 512
             FROM profiles WHERE sync_rev > ?1
             ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
        ))?;
        let plist = pstmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(2)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(512).saturating_mul(2).saturating_add(256),
                    key: CatalogKey::Profile(r.get(0)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(plist, |m| m.sync_rev, &mut metas, &mut safe_ceiling);

        let mut estmt = conn.prepare_cached(size_sql!(
            has_octet_length,
            "SELECT id, sync_rev,
                    octet_length(manifest_json) + octet_length(config_json) + 384
             FROM extensions WHERE scope = 'cluster' AND sync_rev > ?1
             ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
        ))?;
        let elist = estmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(2)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(512).saturating_mul(2).saturating_add(256),
                    key: CatalogKey::Extension(r.get(0)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(elist, |m| m.sync_rev, &mut metas, &mut safe_ceiling);

        let mut fstmt = conn.prepare_cached(
            "SELECT f.ext_id, f.path, f.sync_rev, length(f.content) + 256
             FROM extension_files f
             JOIN extensions e ON e.id = f.ext_id AND e.scope = 'cluster'
             WHERE f.sync_rev > ?1
             ORDER BY f.sync_rev ASC, f.ext_id ASC, f.path ASC LIMIT (?2+0)",
        )?;
        let flist = fstmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(3)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(2)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(512).saturating_add(256),
                    key: CatalogKey::ExtensionFile(r.get(0)?, r.get(1)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(flist, |m| m.sync_rev, &mut metas, &mut safe_ceiling);

        let mut kvstmt = conn.prepare_cached(size_sql!(
            has_octet_length,
            "SELECT ext_id, key, sync_rev, octet_length(value_json) + 256
             FROM ext_kv WHERE sync_rev > ?1
             ORDER BY sync_rev ASC, ext_id ASC, key ASC LIMIT (?2+0)"
        ))?;
        let kvlist = kvstmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(3)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(2)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(256).saturating_mul(2).saturating_add(192),
                    key: CatalogKey::ExtKv(r.get(0)?, r.get(1)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(kvlist, |m| m.sync_rev, &mut metas, &mut safe_ceiling);
    }

    if peer_scopes.secrets_read {
        let mut stmt = conn.prepare_cached(size_sql!(
            has_octet_length,
            "SELECT m.id, m.sync_rev,
                    octet_length(m.name) + octet_length(m.description)
                    + octet_length(m.config_json)
                    + octet_length(m.headers_json)
                    + coalesce(octet_length(m.allowed_tools), 0)
                    + coalesce(octet_length(o.binding), 0)
                    + coalesce(octet_length(o.credentials), 0) + 512
             FROM mcp_servers m
             LEFT JOIN mcp_oauth o ON o.server_id = m.id
             WHERE m.shared = 1 AND m.sync_rev > ?1
             ORDER BY m.sync_rev ASC, m.id ASC LIMIT (?2+0)"
        ))?;
        let list = stmt
            .query_map(params![since_rev, DELTA_PAGE_LIMIT as i64], |r| {
                let raw_bytes: i64 = r.get(2)?;
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: usize::try_from(raw_bytes).unwrap_or(512).saturating_mul(2).saturating_add(512),
                    key: CatalogKey::Mcp(r.get(0)?),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(list, |m| m.sync_rev, &mut metas, &mut safe_ceiling);
    }

    if peer_scopes.sessions_read {
        let mut stmt = conn.prepare_cached(size_sql!(
            has_octet_length,
            "SELECT id, sync_rev,
                    octet_length(title)
                    + min(octet_length(last_error), ?1)
                    + coalesce(octet_length(reasoning_effort), 0) + 512
             FROM sessions WHERE sync_rev > ?2
             ORDER BY sync_rev ASC, id ASC LIMIT (?3+0)"
        ))?;
        let list = stmt
            .query_map(
                params![
                    crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES as i64,
                    since_rev,
                    DELTA_PAGE_LIMIT as i64
                ],
                |r| {
                    let raw_bytes: i64 = r.get(2)?;
                    Ok(CatalogMeta {
                        sync_rev: r.get(1)?,
                        est_bytes: usize::try_from(raw_bytes).unwrap_or(512).saturating_mul(2).saturating_add(512),
                        key: CatalogKey::Session(r.get(0)?),
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        collect_bounded_metas(list, |m| m.sync_rev, &mut metas, &mut safe_ceiling);
    }

    metas.retain(|r| r.sync_rev <= safe_ceiling);
    metas.sort_by_key(|m| m.sync_rev);

    let mut delta = CatalogDelta {
        db_epoch,
        next_rev: since_rev,
        has_more: safe_ceiling < i64::MAX,
        ..Default::default()
    };

    let mut total_bytes = 0usize;
    let total_rows = metas.len();
    let mut providers = Vec::new();
    let mut models = Vec::new();
    let mut servers = Vec::new();
    let mut profiles = Vec::new();
    let mut extensions = Vec::new();
    let mut ext_files = Vec::new();
    let mut ext_kvs = Vec::new();
    let mut sessions = Vec::new();
    for (idx, meta) in metas.into_iter().enumerate() {
        if idx > 0 && total_bytes.saturating_add(meta.est_bytes) > MAX_DELTA_BYTES {
            delta.has_more = true;
            break;
        }
        total_bytes += meta.est_bytes;
        delta.next_rev = meta.sync_rev;
        match meta.key {
            CatalogKey::Provider(id) => providers.push(id),
            CatalogKey::Model(id) => models.push(id),
            CatalogKey::Mcp(id) => servers.push(id),
            CatalogKey::Profile(id) => profiles.push(id),
            CatalogKey::Extension(id) => extensions.push(id),
            CatalogKey::ExtensionFile(eid, path) => ext_files.push((eid, path)),
            CatalogKey::ExtKv(eid, k) => ext_kvs.push((eid, k)),
            CatalogKey::Session(id) => sessions.push(id),
        }
    }
    delta.providers = page_rows(
        conn,
        provider_wire_sql!(
            ", j.key FROM json_each(?1) j CROSS JOIN llm_providers WHERE llm_providers.id=j.value"
        ),
        &providers,
        provider_wire_from_row,
    )?;
    if !peer_scopes.secrets_read {
        for p in &mut delta.providers {
            p.api_key = None;
        }
    }
    delta.models = page_rows(
        conn,
        "SELECT llm_models.id, provider_id, model_key, identity_ts,
                context_window_tokens, context_window_ts,
                max_output_tokens, max_output_ts,
                input_modalities, input_modalities_ts,
                reasoning_efforts, reasoning_efforts_ts,
                cache_ttls, cache_ttls_ts,
                pricing, pricing_ts, archived_at, archived_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN llm_models WHERE llm_models.id=j.value",
        &models,
        model_wire_from_row,
    )?;
    if !servers.is_empty() {
        delta.mcp_servers = page_rows(
            conn,
            &format!(
                "SELECT {MCP_WIRE_COLUMNS}, j.key FROM json_each(?1) j CROSS JOIN mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id=m.id WHERE m.id=j.value"
            ),
            &servers,
            mcp_wire_from_row,
        )?;
    }
    delta.profiles = page_rows(
        conn,
        "SELECT p.id, name, name_ts, description, description_ts,
                model_id, reasoning_effort, cache_ttl, selection_ts,
                system_blocks_json, system_blocks_ts,
                content_blocks_json, content_blocks_ts,
                extensions_json, extensions_ts,
                deleted, deleted_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN profiles p WHERE p.id=j.value",
        &profiles,
        profile_wire_from_row,
    )?;
    delta.extensions = page_rows(
        conn,
        "SELECT e.id, content_hash, manifest_json, enabled_default, pin_node_id, config_json, deleted, hlc_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN extensions e WHERE e.id=j.value AND e.scope='cluster'",
        &extensions,
        extension_wire_from_row,
    )?;
    if !ext_files.is_empty() {
        let mut fstmt = conn.prepare_cached(
            "SELECT ext_id, path, content, deleted, hlc_ts, sync_rev FROM extension_files WHERE ext_id=?1 AND path=?2",
        )?;
        for (eid, path) in ext_files {
            if let Some(row) = fstmt
                .query_row(params![eid, path], |r| {
                    Ok(ExtensionFileWire {
                        ext_id: r.get(0)?,
                        path: r.get(1)?,
                        content: r.get(2)?,
                        deleted: r.get(3)?,
                        hlc_ts: r.get(4)?,
                        sync_rev: r.get(5)?,
                    })
                })
                .optional()?
            {
                delta.extension_files.push(row);
            }
        }
    }
    if !ext_kvs.is_empty() {
        let mut kstmt = conn.prepare_cached(
            "SELECT ext_id, key, value_json, deleted, hlc_ts, sync_rev FROM ext_kv WHERE ext_id=?1 AND key=?2",
        )?;
        for (eid, key) in ext_kvs {
            if let Some(row) = kstmt
                .query_row(params![eid, key], |r| {
                    Ok(ExtKvWire {
                        ext_id: r.get(0)?,
                        key: r.get(1)?,
                        value_json: r.get(2)?,
                        deleted: r.get(3)?,
                        hlc_ts: r.get(4)?,
                        sync_rev: r.get(5)?,
                    })
                })
                .optional()?
            {
                delta.ext_kv.push(row);
            }
        }
    }
    delta.sessions = page_rows(
        conn,
        "SELECT sessions.id, title, title_ts, created_at, updated_at,
                status, last_error, status_ts, model_id, reasoning_effort, cache_ttl, selection_ts,
                profile_id, extensions_json, extensions_ts,
                active_head, active_head_ts, deleted, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN sessions WHERE sessions.id=j.value",
        &sessions,
        session_wire_from_row,
    )?;

    if delta.providers.is_empty()
        && delta.models.is_empty()
        && delta.mcp_servers.is_empty()
        && delta.profiles.is_empty()
        && delta.extensions.is_empty()
        && delta.extension_files.is_empty()
        && delta.ext_kv.is_empty()
        && delta.sessions.is_empty()
    {
        delta.next_rev = head_rev;
    } else if !delta.has_more && total_rows > 0 {
        delta.next_rev = delta.next_rev.max(head_rev);
    }

    if !peer_scopes.sessions_read {
        return Ok(delta);
    }

    // Two-phase bounded llm_calls fetch past remote_calls_vector.
    let local_calls_vec = read_vector(conn, CALLS_SCOPE)?;
    let mut call_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq,
                min(coalesce(octet_length(raw_usage), 0), ?1)
                + min(coalesce(octet_length(error_summary), 0), ?2)
                + min(coalesce(octet_length(upstream_response_id), 0), ?3)
                + min(coalesce(octet_length(metrics), 0), ?4)
                + coalesce(octet_length(reasoning_effort), 0)
                + octet_length(origin_node_id)
                + coalesce(octet_length(pricing_snapshot), 0) + 320
         FROM llm_calls
         WHERE origin_node_id = ?5 AND origin_seq > ?6
         ORDER BY origin_seq ASC, id ASC LIMIT (?7+0)"
    ))?;

    for (origin_node_id, local_max) in local_calls_vec {
        let remote_seq = remote_calls_vector.get(&origin_node_id).copied().unwrap_or(0);
        if local_max <= remote_seq {
            continue;
        }
        if total_bytes >= MAX_DELTA_BYTES {
            delta.has_more = true;
            break;
        }
        let batch = call_meta_stmt
            .query_map(
                params![
                    crate::calls::MAX_STORED_RAW_USAGE_BYTES as i64,
                    crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES as i64,
                    crate::calls::MAX_STORED_RESPONSE_ID_BYTES as i64,
                    crate::calls::MAX_STORED_METRICS_BYTES as i64,
                    &origin_node_id,
                    remote_seq,
                    DELTA_PAGE_LIMIT as i64
                ],
                |r| {
                    let raw_bytes: i64 = r.get(2)?;
                    Ok((
                        r.get::<_, CallId>(0)?,
                        r.get::<_, i64>(1)?,
                        usize::try_from(raw_bytes).unwrap_or(256).saturating_mul(2).saturating_add(256),
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let saturated = batch.len() == DELTA_PAGE_LIMIT;
        let mut last_seq = remote_seq;
        let mut broke_early = false;
        let mut selected_calls = Vec::new();
        for (cid, seq, approx) in batch {
            if total_bytes > 0 && total_bytes.saturating_add(approx) > MAX_DELTA_BYTES {
                delta.has_more = true;
                broke_early = true;
                break;
            }
            total_bytes += approx;
            last_seq = last_seq.max(seq);
            selected_calls.push(cid);
        }
        delta.calls.extend(page_rows(conn, "SELECT llm_calls.id, session_id, model_id, reasoning_effort, cache_ttl, input_end_position, input_head,
                started_at, finished_at, status, upstream_response_id, http_status,
                error_summary, raw_usage, input_uncached_tokens, cache_read_tokens,
                cache_write_tokens, cache_write_1h_tokens, output_tokens, pricing_snapshot, cost_nano_usd,
                request_bytes, response_bytes, ttfb_ms, ttft_ms, reasoning_tokens,
                retry_count, metrics, origin_node_id, origin_seq, j.key
         FROM json_each(?1) j CROSS JOIN llm_calls WHERE llm_calls.id=j.value", &selected_calls, call_wire_from_row)?);
        if !broke_early && !saturated {
            last_seq = local_max;
        } else if saturated {
            delta.has_more = true;
        }
        if last_seq > remote_seq {
            delta.calls_vector.insert(origin_node_id, last_seq);
        }
    }

    Ok(delta)
}

enum SessionEventKey {
    Item(ItemId),
    ContextNode(ContextNodeId),
    TurnSettled(ContextNodeId),
    InvalidatedWarning(ItemId),
    PrunedContextNode(ContextNodeId),
}

struct SessionEventMeta {
    origin_seq: i64,
    unpacked_bytes: usize,
    key: SessionEventKey,
}

pub(crate) fn collect_attachment_ids_from_value(val: &Value, out: &mut HashSet<AttachmentId>) {
    for field in ["content", "output", "summary"] {
        if let Some(arr) = val.get(field).and_then(Value::as_array) {
            for part in arr {
                if let Some(raw) = part.get("attachment_id").and_then(Value::as_str)
                    && let Ok(aid) = raw.parse::<AttachmentId>()
                {
                    out.insert(aid);
                }
            }
        }
    }
}

fn collect_attachment_refs_from_item(payload: &str, out: &mut HashSet<AttachmentId>) {
    let Ok(val) = serde_json::from_str::<Value>(payload) else {
        return;
    };
    collect_attachment_ids_from_value(&val, out);
}

pub fn read_session_delta(
    conn: &Connection,
    has_octet_length: bool,
    sid: SessionId,
    remote_vector: &BTreeMap<String, i64>,
    remote_mut_vector: &BTreeMap<String, i64>,
) -> Result<SessionDelta> {
    let deleted: bool = conn
        .prepare_cached("SELECT coalesce((SELECT deleted FROM sessions WHERE id=?), 0)")?
        .query_row([sid], |r| r.get(0))?;
    if deleted {
        return Ok(SessionDelta {
            session_id: sid,
            deleted: true,
            has_more: false,
            attachments: Vec::new(),
            items: Vec::new(),
            context_nodes: Vec::new(),
            context_edges: Vec::new(),
            node_layout: Vec::new(),
            turn_settled: Vec::new(),
            invalidated_warnings: Vec::new(),
            pruned_context_nodes: Vec::new(),
            advanced_vector: BTreeMap::new(),
            advanced_mut_vector: BTreeMap::new(),
        });
    }

    let scope = session_scope(sid);
    let mut_scope = session_mut_scope(sid);
    let local_vec = read_vector(conn, &scope)?;
    let local_mut_vec = read_vector(conn, &mut_scope)?;
    let mut delta = SessionDelta {
        session_id: sid,
        deleted: false,
        has_more: false,
        attachments: Vec::new(),
        items: Vec::new(),
        context_nodes: Vec::new(),
        context_edges: Vec::new(),
        node_layout: Vec::new(),
        turn_settled: Vec::new(),
        invalidated_warnings: Vec::new(),
        pruned_context_nodes: Vec::new(),
        advanced_vector: BTreeMap::new(),
        advanced_mut_vector: BTreeMap::new(),
    };
    let mut total_bytes = 0usize;
    let append_caught_up = local_vec
        .iter()
        .all(|(origin, &seq)| seq <= remote_vector.get(origin).copied().unwrap_or(0));
    let mut_caught_up = local_mut_vec
        .iter()
        .all(|(origin, &seq)| seq <= remote_mut_vector.get(origin).copied().unwrap_or(0));
    if append_caught_up && mut_caught_up {
        return Ok(delta);
    }
    let mut inline_bytes = 0usize;
    let mut referenced_attachments = HashSet::new();
    let mut emitted_node_ids: HashSet<ContextNodeId> = HashSet::new();

    let mut item_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq, octet_length(payload)
         FROM items
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, id ASC LIMIT (?4+0)"
    ))?;
    let mut node_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq, octet_length(payload)
         FROM context_nodes
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, id ASC LIMIT (?4+0)"
    ))?;
    let mut settled_meta_stmt = conn.prepare_cached(
        "SELECT context_node_id, origin_seq
         FROM turn_settled
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, context_node_id ASC LIMIT (?4+0)",
    )?;
    let mut warn_meta_stmt = conn.prepare_cached(
        "SELECT item_id, origin_seq
         FROM invalidated_warnings
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, item_id ASC LIMIT (?4+0)",
    )?;
    let mut pruned_meta_stmt = conn.prepare_cached(
        "SELECT context_node_id, origin_seq
         FROM pruned_context_nodes
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, context_node_id ASC LIMIT (?4+0)",
    )?;

    for (origin_node_id, local_max) in local_vec {
        let remote_seq = remote_vector.get(&origin_node_id).copied().unwrap_or(0);
        if local_max <= remote_seq {
            continue;
        }
        if total_bytes >= MAX_DELTA_BYTES {
            delta.has_more = true;
            break;
        }

        let mut events: Vec<SessionEventMeta> = Vec::new();
        let mut safe_ceiling = i64::MAX;

        {
            let list = item_meta_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        let raw_len = usize::try_from(r.get::<_, i64>(2)?).unwrap_or(0);
                        Ok(SessionEventMeta {
                            origin_seq: r.get(1)?,
                            unpacked_bytes: raw_len.saturating_add(512),
                            key: SessionEventKey::Item(r.get(0)?),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collect_bounded_metas(list, |e| e.origin_seq, &mut events, &mut safe_ceiling);
        }

        {
            let list = node_meta_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        let plen = usize::try_from(r.get::<_, i64>(2)?).unwrap_or(0);
                        Ok(SessionEventMeta {
                            origin_seq: r.get(1)?,
                            unpacked_bytes: plen.saturating_add(384),
                            key: SessionEventKey::ContextNode(r.get(0)?),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collect_bounded_metas(list, |e| e.origin_seq, &mut events, &mut safe_ceiling);
        }

        {
            let list = settled_meta_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        Ok(SessionEventMeta {
                            origin_seq: r.get(1)?,
                            unpacked_bytes: 192,
                            key: SessionEventKey::TurnSettled(r.get(0)?),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collect_bounded_metas(list, |e| e.origin_seq, &mut events, &mut safe_ceiling);
        }

        {
            let list = warn_meta_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        Ok(SessionEventMeta {
                            origin_seq: r.get(1)?,
                            unpacked_bytes: 192,
                            key: SessionEventKey::InvalidatedWarning(r.get(0)?),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collect_bounded_metas(list, |e| e.origin_seq, &mut events, &mut safe_ceiling);
        }

        {
            let list = pruned_meta_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        Ok(SessionEventMeta {
                            origin_seq: r.get(1)?,
                            unpacked_bytes: 192,
                            key: SessionEventKey::PrunedContextNode(r.get(0)?),
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collect_bounded_metas(list, |e| e.origin_seq, &mut events, &mut safe_ceiling);
        }

        events.retain(|e| e.origin_seq <= safe_ceiling);
        events.sort_by_key(|e| e.origin_seq);

        let mut last_seq = remote_seq;
        let mut broke_early = false;
        let mut selected = Vec::new();
        for ev in events {
            if total_bytes > 0 && total_bytes.saturating_add(ev.unpacked_bytes) > MAX_DELTA_BYTES {
                delta.has_more = true;
                broke_early = true;
                break;
            }
            total_bytes += ev.unpacked_bytes;
            last_seq = last_seq.max(ev.origin_seq);
            selected.push((ev.key, ev.origin_seq));
        }

        let mut item_ids = Vec::new();
        let mut nodes = Vec::new();
        for (key, origin_seq) in selected {
            match key {
                SessionEventKey::Item(id) => item_ids.push(id),
                SessionEventKey::ContextNode(id) => nodes.push(id),
                // These three immutable facts are fully covered by the selection query.
                SessionEventKey::TurnSettled(context_node_id) => {
                    delta.turn_settled.push(TurnSettledWire {
                        context_node_id,
                        session_id: sid,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    })
                }
                SessionEventKey::InvalidatedWarning(item_id) => {
                    delta.invalidated_warnings.push(InvalidatedWarningWire {
                        item_id,
                        session_id: sid,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    })
                }
                SessionEventKey::PrunedContextNode(context_node_id) => {
                    delta.pruned_context_nodes.push(PrunedContextNodeWire {
                        context_node_id,
                        session_id: sid,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    })
                }
            }
        }
        let items = page_rows(
            conn,
            "SELECT i.id, session_id, kind, payload, target_id, llm_call_id, idempotency_key,
                    codemode_call_item_id, origin_node_id, origin_seq, j.key
             FROM json_each(?1) j CROSS JOIN items i WHERE i.id=j.value",
            &item_ids,
            |r| {
                Ok(ItemWire {
                    id: r.get(0)?,
                    session_id: r.get(1)?,
                    kind: r.get(2)?,
                    payload: r.get(3)?,
                    inline_payload_len: None,
                    payload_len: None,
                    payload_hash: None,
                    target_id: r.get(4)?,
                    llm_call_id: r.get(5)?,
                    idempotency_key: r.get(6)?,
                    codemode_call_item_id: r.get(7)?,
                    origin_node_id: r.get(8)?,
                    origin_seq: r.get(9)?,
                })
            },
        )?;
        for mut item in items {
            if matches!(
                item.kind.as_str(),
                "user_message" | "function_call_output" | "codemode_event" | "external_event"
            ) {
                collect_attachment_refs_from_item(&item.payload, &mut referenced_attachments);
            }
            if item.payload.len() > MAX_INLINE_ITEM_PAYLOAD_BYTES {
                let bytes = item.payload.as_bytes();
                item.payload_len = Some(bytes.len() as u64);
                item.payload_hash = Some(*blake3::hash(bytes).as_bytes());
                item.payload = String::new();
            } else {
                inline_bytes += item.payload.len();
                if inline_bytes > super::net::RPC_BODY_MAX {
                    return Err(Error::bad("SessionDelta inline body exceeds limit"));
                }
                item.inline_payload_len = Some(item.payload.len() as u32);
            }
            delta.items.push(item);
        }
        let loaded_nodes = page_rows(
            conn,
            "SELECT n.id, session_id, parent_id, depth, kind, item_id, turn_group_id,
                    payload, send_to_llm, payload_ts, mut_node_id, mut_seq, origin_node_id, origin_seq, j.key
             FROM json_each(?1) j CROSS JOIN context_nodes n WHERE n.id=j.value",
            &nodes,
            |r| {
                Ok(ContextNodeWire {
                    id: r.get(0)?,
                    session_id: r.get(1)?,
                    parent_id: r.get(2)?,
                    depth: r.get(3)?,
                    kind: r.get(4)?,
                    item_id: r.get(5)?,
                    turn_group_id: r.get(6)?,
                    payload: r.get(7)?,
                    send_to_llm: r.get::<_, i64>(8)? != 0,
                    payload_ts: r.get(9)?,
                    mut_node_id: r.get(10)?,
                    mut_seq: r.get(11)?,
                    origin_node_id: r.get(12)?,
                    origin_seq: r.get(13)?,
                })
            },
        )?;
        for n in loaded_nodes {
            if n.kind == "content_block" {
                collect_attachment_refs_from_item(&n.payload, &mut referenced_attachments);
            }
            emitted_node_ids.insert(n.id);
            delta.context_nodes.push(n);
        }

        if !broke_early && safe_ceiling == i64::MAX {
            last_seq = local_max;
        } else if safe_ceiling < i64::MAX {
            delta.has_more = true;
        }
        if last_seq > remote_seq {
            delta.advanced_vector.insert(origin_node_id, last_seq);
        }
    }

    // Stream mutable graph deltas (edges, layout, and in-place updated graph node payloads)
    // using `session_mut:{sid}` so frequent canvas drags/edits never violate append-only contiguity.
    if !mut_caught_up {
        let mut edge_stmt = conn.prepare_cached(
            "SELECT child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq
             FROM context_edges
             WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
             ORDER BY origin_seq ASC, child_id ASC, parent_id ASC LIMIT (?4+0)",
        )?;
        let mut layout_stmt = conn.prepare_cached(
            "SELECT node_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq
             FROM node_layout
             WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
             ORDER BY origin_seq ASC, node_id ASC LIMIT (?4+0)",
        )?;
        let mut mut_node_stmt = conn.prepare_cached(
            "SELECT id, session_id, parent_id, depth, kind, item_id, turn_group_id,
                    payload, send_to_llm, payload_ts, mut_node_id, mut_seq, origin_node_id, origin_seq
             FROM context_nodes
             WHERE session_id=?1 AND mut_node_id=?2 AND mut_seq>?3
             ORDER BY mut_seq ASC, id ASC LIMIT (?4+0)",
        )?;
        for (origin_node_id, local_max) in local_mut_vec {
            let remote_seq = remote_mut_vector.get(&origin_node_id).copied().unwrap_or(0);
            if local_max <= remote_seq {
                continue;
            }
            if total_bytes >= MAX_DELTA_BYTES {
                delta.has_more = true;
                break;
            }
            let mut safe_ceiling = i64::MAX;
            let edges: Vec<ContextEdgeWire> = edge_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        Ok(ContextEdgeWire {
                            session_id: sid,
                            child_id: r.get(0)?,
                            parent_id: r.get(1)?,
                            ord: r.get(2)?,
                            deleted: r.get::<_, i64>(3)? != 0,
                            hlc_ts: r.get(4)?,
                            origin_node_id: r.get(5)?,
                            origin_seq: r.get(6)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if edges.len() == DELTA_PAGE_LIMIT
                && let Some(last) = edges.last()
            {
                safe_ceiling = safe_ceiling.min(last.origin_seq);
            }

            let layouts: Vec<NodeLayoutWire> = layout_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        Ok(NodeLayoutWire {
                            session_id: sid,
                            node_id: r.get(0)?,
                            x: r.get(1)?,
                            y: r.get(2)?,
                            collapsed: r.get::<_, i64>(3)? != 0,
                            color: r.get(4)?,
                            hlc_ts: r.get(5)?,
                            origin_node_id: r.get(6)?,
                            origin_seq: r.get(7)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if layouts.len() == DELTA_PAGE_LIMIT
                && let Some(last) = layouts.last()
            {
                safe_ceiling = safe_ceiling.min(last.origin_seq);
            }

            let mut_nodes: Vec<ContextNodeWire> = mut_node_stmt
                .query_map(
                    params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
                    |r| {
                        Ok(ContextNodeWire {
                            id: r.get(0)?,
                            session_id: r.get(1)?,
                            parent_id: r.get(2)?,
                            depth: r.get(3)?,
                            kind: r.get(4)?,
                            item_id: r.get(5)?,
                            turn_group_id: r.get(6)?,
                            payload: r.get(7)?,
                            send_to_llm: r.get::<_, i64>(8)? != 0,
                            payload_ts: r.get(9)?,
                            mut_node_id: r.get(10)?,
                            mut_seq: r.get(11)?,
                            origin_node_id: r.get(12)?,
                            origin_seq: r.get(13)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if mut_nodes.len() == DELTA_PAGE_LIMIT
                && let Some(last) = mut_nodes.last()
            {
                safe_ceiling = safe_ceiling.min(last.mut_seq);
            }

            enum MutRow {
                Edge(ContextEdgeWire),
                Layout(NodeLayoutWire),
                Node(ContextNodeWire),
            }
            let mut combined: Vec<(i64, usize, MutRow)> = Vec::new();
            for e in edges {
                if e.origin_seq <= safe_ceiling {
                    combined.push((e.origin_seq, 192, MutRow::Edge(e)));
                }
            }
            for l in layouts {
                if l.origin_seq <= safe_ceiling {
                    combined.push((l.origin_seq, 192, MutRow::Layout(l)));
                }
            }
            for n in mut_nodes {
                if n.mut_seq <= safe_ceiling {
                    let sz = n.payload.len().saturating_add(384);
                    combined.push((n.mut_seq, sz, MutRow::Node(n)));
                }
            }
            combined.sort_by_key(|(seq, _, _)| *seq);

            let mut last_seq = remote_seq;
            let mut broke_early = false;
            for (seq, approx, row) in combined {
                if total_bytes > 0 && total_bytes.saturating_add(approx) > MAX_DELTA_BYTES {
                    delta.has_more = true;
                    broke_early = true;
                    break;
                }
                total_bytes += approx;
                last_seq = last_seq.max(seq);
                match row {
                    MutRow::Edge(e) => delta.context_edges.push(e),
                    MutRow::Layout(l) => delta.node_layout.push(l),
                    MutRow::Node(n) => {
                        if n.kind == "content_block" {
                            collect_attachment_refs_from_item(&n.payload, &mut referenced_attachments);
                        }
                        if emitted_node_ids.insert(n.id) {
                            delta.context_nodes.push(n);
                        }
                    }
                }
            }
            if !broke_early && safe_ceiling == i64::MAX {
                last_seq = local_max;
            } else if safe_ceiling < i64::MAX {
                delta.has_more = true;
            }
            if last_seq > remote_seq {
                delta.advanced_mut_vector.insert(origin_node_id, last_seq);
            }
        }
    }

    let ids: Vec<_> = referenced_attachments.into_iter().collect();
    delta.attachments = page_rows(
        conn,
        "SELECT a.id,mime_type,content_hash,byte_len,j.key FROM json_each(?1) j CROSS JOIN attachments a WHERE a.id=j.value",
        &ids,
        |r| {
            Ok(AttachmentRef {
                id: r.get(0)?,
                mime_type: r.get(1)?,
                content_hash: r.get(2)?,
                byte_len: r.get(3)?,
            })
        },
    )?;

    Ok(delta)
}
