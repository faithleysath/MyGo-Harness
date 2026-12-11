use crate::{Error, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::sync::OnceLock;

mod index;
pub(crate) use index::{leaves, summary};

struct Projection {
    scope: &'static str,
    table: &'static str,
    kind: &'static str,
    columns: &'static str,
    keys: &'static str,
    filter: &'static str,
    sql: OnceLock<String>,
}
macro_rules! project {
    ($scope:literal,$table:literal,$kind:literal,$columns:literal,$keys:literal,$filter:literal) => {
        Projection {
            scope: $scope,
            table: $table,
            kind: $kind,
            columns: $columns,
            keys: $keys,
            filter: $filter,
            sql: OnceLock::new(),
        }
    };
}
static PROJECTIONS: [Projection; 25] = [
    project!(
        "workspace",
        "entries",
        "entry.upsert",
        "id,kind,parent_id,name,place_ts,mime_type,meta_json,meta_ts,created_at,updated_at,deleted,deleted_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "entry_revisions",
        "entry.revision",
        "id,entry_id,parent_ids_json,blob_hash,byte_len,mime_type,payload_json,author_principal,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "snapshots",
        "snapshot.create",
        "id,root_entry_id,root_path_hint,root_kind,branch_id,label,manifest_blob_hash,file_count,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "placements",
        "placement.upsert",
        "id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,deleted,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "canvas_links",
        "link.upsert",
        "id,directory_id,from_placement_id,to_placement_id,label,deleted,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "comments",
        "comment.upsert",
        "id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,deleted,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "branches",
        "branch.upsert",
        "id,directory_id,directory_ts,title,title_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts,status,last_error,status_ts,created_at,updated_at,deleted,deleted_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "messages",
        "message.append",
        "id,parent_id,depth,branch_origin_id,kind,turn_id,run_id,inbox_id,origin_node_id,origin_sig,payload_json,observations_json,source_origin_ids_json,send_to_llm,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "branch_head_adds",
        "branch.head_add",
        "branch_id,message_id,tag",
        "branch_id,message_id,tag",
        "1"
    ),
    project!(
        "workspace",
        "branch_head_removals",
        "branch.head_remove",
        "branch_id,message_id,tag",
        "branch_id,message_id,tag",
        "1"
    ),
    project!(
        "workspace",
        "turn_settled",
        "turn.settled",
        "message_id",
        "message_id",
        "1"
    ),
    project!(
        "workspace",
        "inbox",
        "inbox.upsert",
        "id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,origin_node_id,origin_sig,withdrawn,withdrawn_by,withdrawal_sig",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "branch_subscriptions",
        "subscription.upsert",
        "branch_id,target_kind,target_id,muted,hlc_ts",
        "branch_id,target_kind,target_id",
        "1"
    ),
    project!(
        "workspace",
        "input_plans",
        "plan.upsert",
        "id,branch_id,head_message_id,inbox_ids_json,model_id,protocol,renderer_version,segments_blob_hash,deps_fingerprint,est_input_tokens,state,expires_at,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "blob_refs",
        "blob.ref",
        "owner_kind,owner_id,slot,blob_hash,byte_len,mime_type,filename,created_at",
        "owner_kind,owner_id,slot",
        "scope='workspace' AND owner_kind IN ('snapshot','plan','message_part','inbox_part') AND expires_at IS NULL"
    ),
    project!(
        "catalog",
        "llm_providers",
        "provider.upsert",
        "id,name,name_ts,base_url,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts",
        "id",
        "1"
    ),
    project!(
        "catalog",
        "llm_models",
        "model.upsert",
        "id,provider_id,model_key,identity_ts,context_window_tokens,context_window_ts,max_output_tokens,max_output_ts,input_modalities,input_modalities_ts,reasoning_efforts,reasoning_efforts_ts,cache_ttls,cache_ttls_ts,pricing,pricing_ts,archived_at,archived_ts",
        "id",
        "1"
    ),
    project!(
        "catalog",
        "extensions",
        "ext.upsert",
        "id,content_hash,manifest_json,enabled,auto_attach,pin_node_id,deleted,hlc_ts",
        "id",
        "scope='cluster'"
    ),
    project!(
        "catalog",
        "extension_files",
        "ext.file",
        "ext_id,path,content_hash,byte_len,deleted,hlc_ts",
        "ext_id,path",
        "EXISTS(SELECT 1 FROM extensions e WHERE e.id=ext_id AND e.scope='cluster')"
    ),
    project!(
        "catalog",
        "ext_kv",
        "ext.kv",
        "ext_id,key,value_json,deleted,hlc_ts",
        "ext_id,key",
        "EXISTS(SELECT 1 FROM extensions e WHERE e.id=ext_id AND e.scope='cluster')"
    ),
    project!(
        "secrets",
        "llm_providers",
        "provider.upsert",
        "id,base_url,api_key,endpoint_ts",
        "id",
        "key_known=1"
    ),
    project!(
        "secrets",
        "branches",
        "branch.config",
        "id,extension_configs_json,extension_configs_ts",
        "id",
        "extension_configs_ts<>''"
    ),
    project!(
        "secrets",
        "extensions",
        "ext.upsert",
        "id,content_hash,config_json,config_ts",
        "id",
        "scope='cluster' AND config_ts<>''"
    ),
    project!(
        "secrets",
        "mcp_servers",
        "mcp.upsert",
        "id,name,name_ts,description,description_ts,enabled,enabled_ts,transport,allowed_tools,allowed_tools_ts,config_json,headers_json,timeout_ms,timeout_ts,headers_epoch_ts,headers_ts,auth_config_ts,oauth_epoch_ts,oauth_ts,deleted",
        "id",
        "shared=1"
    ),
    project!(
        "calls",
        "runs",
        "run.receipt",
        "id,branch_id,plan_id,delegation_json,attempt_no,input_end_position,origin_node_id,outcome,model_id,reasoning_effort,cache_ttl,started_at,finished_at,upstream_response_id,http_status,error_summary,raw_usage,input_uncached_tokens,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,output_tokens,reasoning_tokens,pricing_snapshot,cost_nano_usd,cache_saved_nano_usd,request_bytes,response_bytes,ttfb_ms,ttft_ms,retry_count,metrics,input_head_message_id,origin_sig",
        "id",
        "origin_sig<>''"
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
            let by_key = self.keys.split(',').map(|k| format!("{k}=?")).collect::<Vec<_>>().join(" AND ");
            let mut sql = format!("SELECT {} FROM {} WHERE {by_key} AND ({})", self.columns, self.table, self.filter);
            if matches!(self.table, "inbox" | "messages" | "runs") {
                sql.push_str(" AND instr(origin_sig,'.')>0 AND substr(origin_sig,1,instr(origin_sig,'.')-1)=(SELECT cluster_id FROM local_node WHERE id=1)");
            }
            if self.table == "inbox" {
                sql.push_str(" AND (withdrawn=0 OR (instr(withdrawal_sig,'.')>0 AND substr(withdrawal_sig,1,instr(withdrawal_sig,'.')-1)=(SELECT cluster_id FROM local_node WHERE id=1)))");
            }
            sql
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
                ValueRef::Blob(hash) => {
                    fields.serialize_entry(name, &crate::blobs::hex_encode(hash))
                }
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

pub(crate) fn item_key(scope: &str, kind: &str, row: &Value) -> Result<String> {
    let p = PROJECTIONS
        .iter()
        .find(|p| p.scope == scope && p.kind == kind)
        .ok_or_else(|| Error::bad("unknown record kind for domain"))?;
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

pub(crate) fn identity(scope: &str, kind: &str, row: &Value) -> Result<[u8; 32]> {
    Ok(*blake3::hash(item_key(scope, kind, row)?.as_bytes()).as_bytes())
}

pub(crate) fn digest(scope: &str, kind: &str, payload: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key("MyGo sync canonical record v1");
    for value in [scope, kind, payload] {
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

pub(crate) fn payload(
    conn: &Connection,
    scope: &str,
    path: &[u8; 32],
) -> Result<Option<(String, String)>> {
    let key: Option<String> = conn
        .prepare_cached("SELECT item_key FROM sync_digests WHERE scope=? AND path=?")?
        .query_row((scope, path), |r| r.get(0))
        .optional()?;
    let Some(key) = key else { return Ok(None) };
    let parts: Vec<String> =
        serde_json::from_str(&key).map_err(|_| Error::internal("invalid stored record key"))?;
    let Some((table, keys)) = parts.split_first() else {
        return Err(Error::internal("empty stored record key"));
    };
    let p = PROJECTIONS
        .iter()
        .find(|p| p.scope == scope && p.table == table)
        .ok_or_else(|| Error::internal("unknown stored record table"))?;
    Ok(p.row(conn, keys)?.map(|raw| (p.kind.into(), raw)))
}

// Decide publication from source keys, including rows that currently have no wire payload.
// A later edit can make such a row publishable (e.g. adding a provider secret).
pub(crate) fn initialize(conn: &Connection, shared: &[&str]) -> Result<()> {
    install(conn)?;
    for (id, p) in PROJECTIONS.iter().enumerate() {
        let (table, keys) = (p.table, p.keys);
        if shared.contains(&p.scope) {
            conn.execute(
                &format!(
                    "INSERT INTO sync_dirty SELECT ?,json_array({keys}) FROM {table} WHERE {}",
                    p.filter
                ),
                [id as i64],
            )?;
        } else {
            conn.execute(
                &format!(
                    "INSERT INTO sync_excluded SELECT ?,json_array('{table}',{keys}) FROM {table} WHERE true ON CONFLICT DO NOTHING"
                ),
                [p.scope],
            )?;
        }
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
    conn.execute_batch("DROP TABLE IF EXISTS temp.sync_dirty; DELETE FROM sync_digests; DELETE FROM sync_prefixes; DELETE FROM sync_excluded")?;
    Ok(())
}

// Triggers capture the affected object keys, including remote merges and bulk writes. The
// SQLite worker resolves each key once against the final row before releasing the transaction.
pub(crate) fn install(conn: &Connection) -> Result<()> {
    conn.execute_batch("CREATE TEMP TABLE sync_dirty(projection INTEGER, keys TEXT, PRIMARY KEY(projection,keys)) WITHOUT ROWID")?;
    for (id, p) in PROJECTIONS.iter().enumerate() {
        let mut columns = p.columns.to_string();
        match p.table {
            "mcp_servers" => columns.push_str(",shared"),
            "llm_providers" if p.scope == "secrets" => columns.push_str(",key_known"),
            "extensions" => columns.push_str(",scope"),
            "blob_refs" => columns.push_str(",scope,expires_at"),
            _ => (),
        }
        install_triggers(conn, id, p.table, p.keys, &columns)?;
        install_owner_guard(conn, id, p)?;
        if p.table == "blob_refs" {
            // Media refs can be inserted before their message or inbox row in the same transaction.
            // When the owner inherits privacy, cover those earlier refs as well.
            let refs = "FROM blob_refs WHERE owner_id=json_extract(NEW.item_key,'$[1]') AND
                owner_kind=CASE json_extract(NEW.item_key,'$[0]') WHEN 'messages' THEN 'message_part'
                    WHEN 'inbox' THEN 'inbox_part' WHEN 'input_plans' THEN 'plan' WHEN 'snapshots' THEN 'snapshot' END";
            conn.execute_batch(&format!("CREATE TEMP TRIGGER sync_private_media AFTER INSERT ON main.sync_excluded
                WHEN NEW.scope='workspace' AND json_extract(NEW.item_key,'$[0]') IN ('messages','inbox','input_plans','snapshots') BEGIN
                INSERT INTO sync_dirty SELECT {id},json_array(owner_kind,owner_id,slot) {refs} ON CONFLICT DO NOTHING;
                INSERT INTO sync_excluded SELECT 'workspace',json_array('blob_refs',owner_kind,owner_id,slot) {refs} ON CONFLICT DO NOTHING; END"))?;
        }
        if p.table == "mcp_servers" {
            install_triggers(
                conn,
                id,
                "mcp_oauth",
                "server_id",
                "server_id,generation,auth_config_ts,auth_fingerprint,binding,credentials,rejected",
            )?;
        }
        if matches!(p.table, "ext_kv" | "extension_files") {
            let table = p.table;
            let keys = p.keys;
            for (event, side) in [
                ("INSERT", "NEW"),
                ("UPDATE OF scope", "NEW"),
                ("DELETE", "OLD"),
            ] {
                conn.execute_batch(&format!("CREATE TEMP TRIGGER sync_ext_{id}_{side}_{} AFTER {event} ON main.extensions BEGIN
                    INSERT INTO sync_dirty SELECT {id},json_array({keys}) FROM {table} WHERE ext_id={side}.id ON CONFLICT DO NOTHING; END", event.as_bytes()[0]))?;
            }
        }
    }
    Ok(())
}

// A join without import keeps the existing objects private. A new revision of a
// private file, or a new turn on a private branch, inherits that publication boundary.
fn install_owner_guard(conn: &Connection, id: usize, p: &Projection) -> Result<()> {
    let owners = match p.table {
        "entries" => "json_array('entries',NEW.parent_id)",
        "entry_revisions" | "comments" => "json_array('entries',NEW.entry_id)",
        "branches" if p.scope == "secrets" => {
            "json_array('branches',NEW.id),json_array('entries',NEW.directory_id)"
        }
        "branches" | "placements" | "canvas_links" => "json_array('entries',NEW.directory_id)",
        "snapshots" => {
            "json_array('entries',NEW.root_entry_id),json_array('branches',NEW.branch_id)"
        }
        "messages" => {
            "json_array('branches',NEW.branch_origin_id),json_array('messages',NEW.parent_id),json_array('inbox',NEW.inbox_id)"
        }
        "inbox" | "input_plans" | "runs" | "branch_subscriptions" => {
            "json_array('branches',NEW.branch_id)"
        }
        "branch_head_adds" | "branch_head_removals" => {
            "json_array('branches',NEW.branch_id),json_array('messages',NEW.message_id)"
        }
        "turn_settled" => "json_array('messages',NEW.message_id)",
        "blob_refs" => {
            "json_array(CASE NEW.owner_kind WHEN 'plan' THEN 'input_plans' WHEN 'message_part' THEN 'messages' WHEN 'inbox_part' THEN 'inbox' WHEN 'snapshot' THEN 'snapshots' END,NEW.owner_id)"
        }
        "extension_files" | "ext_kv" => "json_array('extensions',NEW.ext_id)",
        "llm_models" => "json_array('llm_providers',NEW.provider_id)",
        _ => return Ok(()),
    };
    let scope = if p.scope == "calls" || (p.scope == "secrets" && p.table == "branches") {
        "workspace"
    } else {
        p.scope
    };
    let keys = p
        .keys
        .split(',')
        .map(|k| format!("NEW.{k}"))
        .collect::<Vec<_>>()
        .join(",");
    for event in ["INSERT", "UPDATE"] {
        conn.execute_batch(&format!("CREATE TEMP TRIGGER sync_private_{id}_{event} AFTER {event} ON main.{table} WHEN EXISTS(SELECT 1 FROM sync_excluded WHERE scope='{scope}' AND item_key IN ({owners})) BEGIN
            INSERT INTO sync_excluded VALUES('{domain}',json_array('{table}',{keys})) ON CONFLICT DO NOTHING;
            INSERT INTO sync_dirty VALUES({id},json_array({keys})) ON CONFLICT DO NOTHING; END",table=p.table,domain=p.scope))?;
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
            if !conn
                .prepare_cached("SELECT 1 FROM sync_excluded WHERE scope=? AND item_key=?")?
                .exists((p.scope, &key))?
            {
                let fingerprint = p.row(conn, &keys)?.map(|row| digest(p.scope, p.kind, &row));
                index::update(conn, p.scope, &key, fingerprint)?;
            } else {
                index::update(conn, p.scope, &key, None)?;
            }
            conn.prepare_cached("DELETE FROM sync_dirty WHERE projection=? AND keys=?")?
                .execute(params![id, raw])?;
        }
    }
}
