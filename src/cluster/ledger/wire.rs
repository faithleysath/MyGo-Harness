use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    id::{McpServerId, ModelId, ProviderId},
    model::Protocol,
};

pub const MAX_DELTA_BYTES: usize = 1_500_000;
pub(crate) const DELTA_PAGE_LIMIT: usize = 256;

#[derive(Clone, Copy, Debug)]
pub struct McpChange {
    pub id: McpServerId,
    pub cancel_login: bool,
    pub evict_pool: bool,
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
}

impl CatalogDelta {
    pub fn row_count(&self) -> usize {
        self.providers.len()
            + self.models.len()
            + self.mcp_servers.len()
            + self.extensions.len()
            + self.extension_files.len()
            + self.ext_kv.len()
    }
}

#[derive(Default)]
pub struct CatalogMergeOutcome {
    pub changed: bool,
    pub catalog_changed: bool,
    pub extensions_changed: bool,
    pub mcp_changes: Vec<McpChange>,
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
