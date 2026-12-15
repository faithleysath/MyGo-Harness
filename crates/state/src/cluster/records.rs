use crate::{Error, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::sync::OnceLock;

mod attachments;
pub(super) use attachments::missing_blob_counts;
mod index;
pub(crate) use index::{leaves, summary};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MergePolicy {
    Clock,
    Tombstone,
    Immutable,
    Run,
}

pub(super) struct Projection {
    pub(super) table: &'static str,
    kind: &'static str,
    pub(super) columns: &'static str,
    pub(super) keys: &'static str,
    filter: &'static str,
    pub(super) merge: Option<MergePolicy>,
    sql: OnceLock<String>,
}
macro_rules! project {
    ($table:literal,$kind:literal,$columns:literal,$keys:literal,$filter:literal $(,$merge:ident)?) => {
        Projection {
            table: $table,
            kind: $kind,
            columns: $columns,
            keys: $keys,
            filter: $filter,
            merge: project!(@merge $($merge)?),
            sql: OnceLock::new(),
        }
    };
    (@merge) => { None };
    (@merge $policy:ident) => { Some(MergePolicy::$policy) };
}
static PROJECTIONS: [Projection; 18] = [
    project!(
        "entries",
        "entry.upsert",
        "id,kind,parent_id,name,place_ts,created_at,updated_at,deleted,deleted_ts",
        "id",
        "1"
    ),
    project!(
        "entry_revisions",
        "entry.revision",
        "id,entry_id,parent_ids_json,blob_hash,byte_len,mime_type,filename,author_principal,created_at",
        "id",
        "1"
    ),
    project!(
        "snapshots",
        "snapshot.create",
        "id,root_entry_id,root_path_hint,root_kind,branch_id,label,manifest_blob_hash,manifest_byte_len,file_blobs,file_count,created_at",
        "id",
        "1",
        Immutable
    ),
    project!(
        "placements",
        "placement.upsert",
        "id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,deleted,hlc_ts",
        "id",
        "1",
        Tombstone
    ),
    project!(
        "canvas_links",
        "link.upsert",
        "id,directory_id,from_placement_id,to_placement_id,label,deleted,hlc_ts",
        "id",
        "1",
        Tombstone
    ),
    project!(
        "comments",
        "comment.upsert",
        "id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,deleted,hlc_ts",
        "id",
        "1",
        Tombstone
    ),
    project!(
        "branches",
        "branch.upsert",
        "id,directory_id,directory_ts,title,title_ts,model_id,reasoning_effort,cache_ttl,selection_ts,status,last_error,status_ts,created_at,updated_at,deleted,deleted_ts",
        "id",
        "1"
    ),
    project!(
        "messages",
        "message.append",
        "id,parent_id,depth,branch_origin_id,kind,turn_id,run_id,inbox_id,origin_node_id,payload_json,observations_json,source_origin_ids_json,send_to_llm,created_at",
        "id",
        "1"
    ),
    project!(
        "branch_head_adds",
        "branch.head_add",
        "branch_id,message_id,tag",
        "branch_id,message_id,tag",
        "1"
    ),
    project!(
        "branch_head_removals",
        "branch.head_remove",
        "branch_id,message_id,tag",
        "branch_id,message_id,tag",
        "1"
    ),
    project!(
        "turn_settled",
        "turn.settled",
        "message_id",
        "message_id",
        "1"
    ),
    project!(
        "inbox",
        "inbox.upsert",
        "id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,origin_node_id,withdrawn,withdrawn_by",
        "id",
        "1"
    ),
    project!(
        "branch_subscriptions",
        "subscription.upsert",
        "branch_id,target_kind,target_id,muted,hlc_ts",
        "branch_id,target_kind,target_id",
        "1",
        Clock
    ),
    project!(
        "llm_providers",
        "provider.upsert",
        "id,name,base_url,endpoint_ref,protocol,archived_at,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "llm_models",
        "model.upsert",
        "id,provider_id,model_key,context_window_tokens,max_output_tokens,input_modalities,reasoning_efforts,cache_ttls,pricing,archived_at,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "llm_provider_secrets",
        "provider.secret",
        "provider_id,origin,endpoint_ref,api_key,hlc_ts",
        "provider_id",
        "1"
    ),
    project!(
        "mcp_servers",
        "mcp.upsert",
        "id,name,description,enabled,transport,allowed_tools,config_json,headers_json,timeout_ms,auth_ref,hlc_ts,deleted",
        "id",
        "shared=1 AND transport='streamable-http'"
    ),
    project!(
        "runs",
        "run.receipt",
        "id,branch_id,delegation_json,attempt_no,input_end_position,origin_node_id,outcome,model_id,reasoning_effort,cache_ttl,started_at,finished_at,upstream_response_id,http_status,error_summary,raw_usage,input_uncached_tokens,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,output_tokens,reasoning_tokens,pricing_snapshot,cost_nano_usd,cache_saved_nano_usd,request_bytes,response_bytes,ttfb_ms,ttft_ms,retry_count,metrics,input_head_message_id",
        "id",
        "1",
        Run
    ),
];

impl Projection {
    fn row(&self, conn: &Connection, keys: &[String]) -> Result<Option<String>> {
        if self.table == "mcp_servers" {
            return super::ledger::load_mcp_wire(conn, keys[0].parse().map_err(Error::bad)?)?
                .map(|row| serde_json::to_string(&row).map_err(|e| Error::internal(e.to_string())))
                .transpose();
        }
        let sql = self.sql.get_or_init(|| {
            let by_key = self
                .keys
                .split(',')
                .map(|k| format!("{k}=?"))
                .collect::<Vec<_>>()
                .join(" AND ");
            format!(
                "SELECT {} FROM {} WHERE {by_key} AND ({})",
                self.columns, self.table, self.filter
            )
        });
        let mut stmt = conn.prepare_cached(sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(keys))?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        // Serialize SQLite's typed values directly. A REAL must survive transfer without
        // the version-dependent rounding of SQLite's JSON text formatter.
        use rusqlite::types::ValueRef;
        use serde::ser::{SerializeMap, Serializer};
        let mut bytes = Vec::new();
        let mut serializer = serde_json::Serializer::new(&mut bytes);
        let encode_error = |e: serde_json::Error| Error::internal(e.to_string());
        let mut fields = serializer.serialize_map(None).map_err(encode_error)?;
        for (i, name) in self.columns.split(',').enumerate() {
            let value = row.get_ref(i)?;
            if self.table == "messages" && name == "payload_json" {
                let body = value.as_bytes().map_err(rusqlite::Error::from)?;
                fields
                    .serialize_entry("payload_source", &keys[0])
                    .map_err(encode_error)?;
                fields
                    .serialize_entry("payload_bytes", &body.len())
                    .map_err(encode_error)?;
                fields
                    .serialize_entry("payload_hash", blake3::hash(body).to_hex().as_str())
                    .map_err(encode_error)?;
                continue;
            }
            match value {
                ValueRef::Null => fields.serialize_entry(name, &()),
                ValueRef::Integer(n) => fields.serialize_entry(name, &n),
                ValueRef::Real(x) if x.is_finite() => fields.serialize_entry(name, &x),
                ValueRef::Real(_) => return Err(Error::bad("non-finite record coordinate")),
                ValueRef::Text(_) => {
                    fields.serialize_entry(name, value.as_str().map_err(rusqlite::Error::from)?)
                }
                ValueRef::Blob(hash) => fields.serialize_entry(name, &mygo_base::hex_encode(hash)),
            }
            .map_err(encode_error)?;
        }
        fields.end().map_err(encode_error)?;
        Ok(Some(
            String::from_utf8(bytes).map_err(|_| Error::internal("invalid encoded record"))?,
        ))
    }
}

fn key_json(parts: &[&str]) -> Result<String> {
    serde_json::to_string(parts).map_err(|e| Error::internal(e.to_string()))
}

pub(super) fn projection(kind: &str) -> Option<&'static Projection> {
    PROJECTIONS.iter().find(|p| p.kind == kind)
}

pub(crate) fn item_key(kind: &str, row: &Value) -> Result<String> {
    let p = projection(kind).ok_or_else(|| Error::bad("unknown record kind"))?;
    let mut parts = vec![p.table];
    for key in p.keys.split(',') {
        parts.push(
            row[key]
                .as_str()
                .ok_or_else(|| Error::bad("missing record key"))?,
        );
    }
    key_json(&parts)
}

pub(crate) fn identity(kind: &str, row: &Value) -> Result<[u8; 32]> {
    Ok(*blake3::hash(item_key(kind, row)?.as_bytes()).as_bytes())
}

pub(crate) fn digest(kind: &str, payload: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key("MyGo sync canonical record v1");
    for value in [kind, payload] {
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

pub(crate) fn payload(conn: &Connection, path: &[u8; 32]) -> Result<Option<(String, String)>> {
    let key: Option<String> = conn
        .prepare_cached("SELECT item_key FROM sync_digests WHERE path=?")?
        .query_row([path], |r| r.get(0))
        .optional()?;
    let Some(key) = key else { return Ok(None) };
    let parts: Vec<String> =
        serde_json::from_str(&key).map_err(|_| Error::internal("invalid stored record key"))?;
    let Some((table, keys)) = parts.split_first() else {
        return Err(Error::internal("empty stored record key"));
    };
    let p = PROJECTIONS
        .iter()
        .find(|p| p.table == table)
        .ok_or_else(|| Error::internal("unknown stored record table"))?;
    Ok(p.row(conn, keys)?.map(|raw| (p.kind.into(), raw)))
}

pub(crate) fn initialize(conn: &Connection) -> Result<()> {
    install(conn)?;
    for (id, p) in PROJECTIONS.iter().enumerate() {
        conn.execute(
            &format!(
                "INSERT INTO sync_dirty SELECT ?,json_array({}) FROM {} WHERE {}",
                p.keys, p.table, p.filter
            ),
            [id as i64],
        )?;
    }
    Ok(())
}

pub(crate) fn reset(conn: &Connection) -> Result<()> {
    let names = conn
        .prepare("SELECT name FROM sqlite_temp_schema WHERE type='trigger' AND name GLOB 'sync_*'")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for name in names {
        conn.execute_batch(&format!("DROP TRIGGER temp.{name}"))?;
    }
    conn.execute_batch(
        "DROP TABLE IF EXISTS temp.sync_dirty; DELETE FROM sync_digests; DELETE FROM sync_prefixes",
    )?;
    Ok(())
}

// Triggers capture the affected object keys, including remote merges and bulk writes. The
// SQLite worker resolves each key once against the final row before releasing the transaction.
pub(crate) fn install(conn: &Connection) -> Result<()> {
    conn.execute_batch("CREATE TEMP TABLE sync_dirty(projection INTEGER, keys TEXT, PRIMARY KEY(projection,keys)) WITHOUT ROWID")?;
    for (id, p) in PROJECTIONS.iter().enumerate() {
        let mut columns = p.columns.to_string();
        if p.table == "mcp_servers" {
            columns.push_str(",shared");
        }
        install_triggers(conn, id, p.table, p.keys, &columns)?;
        if p.table == "mcp_servers" {
            install_triggers(
                conn,
                id,
                "mcp_oauth",
                "server_id",
                "server_id,generation,hlc_ts,auth_ref,auth_fingerprint,binding,credentials,rejected,revoked",
            )?;
        }
    }
    Ok(())
}

fn install_triggers(
    conn: &Connection,
    id: usize,
    table: &str,
    keys: &str,
    columns: &str,
) -> Result<()> {
    let changed = columns
        .split(',')
        .map(|c| format!("OLD.{c} IS NOT NEW.{c}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    for (event, side, condition) in [
        ("INSERT".to_owned(), "NEW", String::new()),
        (
            format!("UPDATE OF {columns}"),
            "NEW",
            format!(" WHEN {changed}"),
        ),
        ("DELETE".to_owned(), "OLD", String::new()),
    ] {
        let fields = keys
            .split(',')
            .map(|k| format!("{side}.{k}"))
            .collect::<Vec<_>>()
            .join(",");
        conn.execute_batch(&format!("CREATE TEMP TRIGGER sync_{table}_{id}_{} AFTER {event} ON main.{table}{condition} BEGIN
            INSERT INTO sync_dirty VALUES({id},json_array({fields})) ON CONFLICT DO NOTHING; END",event.as_bytes()[0]))?;
    }
    Ok(())
}

pub(crate) fn flush(conn: &Connection) -> Result<()> {
    loop {
        let batch = conn
            .prepare_cached(
                "SELECT projection,keys FROM sync_dirty ORDER BY projection,keys LIMIT 64",
            )?
            .query_map([], |r| Ok((r.get::<_, u32>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if batch.is_empty() {
            return Ok(());
        }
        for (id, raw) in batch {
            let p = &PROJECTIONS[id as usize];
            let keys: Vec<String> = serde_json::from_str(&raw)
                .map_err(|_| Error::internal("invalid primary key in dirty record"))?;
            let parts = std::iter::once(p.table)
                .chain(keys.iter().map(String::as_str))
                .collect::<Vec<_>>();
            let key = key_json(&parts)?;
            let fingerprint = p.row(conn, &keys)?.map(|row| digest(p.kind, &row));
            index::update(conn, &key, fingerprint)?;
            conn.prepare_cached("DELETE FROM sync_dirty WHERE projection=? AND keys=?")?
                .execute(params![id, raw])?;
        }
    }
}
