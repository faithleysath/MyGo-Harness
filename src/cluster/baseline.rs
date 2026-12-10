use super::crypto::{MlDsaKeyPair, TaggedSig};
use crate::{
    Error, Result, blobs,
    store::{Db, DbTx},
};
use rusqlite::{Connection, params, types::ValueRef};
use serde_json::{Map, Value, json};

const CUT_CHANGED: &str = "database changed while capturing cluster baseline";
pub(super) fn cut_changed(err: &Error) -> bool {
    err.0 == axum::http::StatusCode::CONFLICT && err.1 == CUT_CHANGED
}
const PAGE_ROWS: usize = 64;
const MAX_ROWS: usize = 32768;
const MAX_DOMAIN_BYTES: usize = 16 * 1024 * 1024;
const PAGE_BYTES: usize = 512 * 1024;
const DOMAINS: [&str; 4] = ["workspace", "catalog", "secrets", "calls"];

// Each projection declares exactly which data can appear in its domain's baseline.
pub(super) struct Projection {
    pub(super) domain: &'static str,
    pub(super) table: &'static str,
    columns: &'static str,
    keys: &'static str,
    filter: &'static str,
    record_sql: std::sync::OnceLock<String>,
}
macro_rules! project {
    ($domain:literal,$table:literal,$columns:literal,$keys:literal,$filter:literal) => {
        Projection {
            domain: $domain,
            table: $table,
            columns: $columns,
            keys: $keys,
            filter: $filter,
            record_sql: std::sync::OnceLock::new(),
        }
    };
}
pub(super) static PROJECTIONS: [Projection; 25] = [
    project!(
        "workspace",
        "entries",
        "id,kind,parent_id,name,place_ts,mime_type,meta_json,meta_ts,created_at,updated_at,deleted,deleted_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "entry_revisions",
        "id,entry_id,parent_ids_json,blob_hash,byte_len,mime_type,payload_json,author_principal,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "entry_heads",
        "entry_id,revision_id",
        "entry_id,revision_id",
        "1"
    ),
    project!(
        "workspace",
        "snapshots",
        "id,root_entry_id,root_path_hint,root_kind,branch_id,label,manifest_blob_hash,file_count,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "placements",
        "id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,deleted,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "canvas_links",
        "id,directory_id,from_placement_id,to_placement_id,label,deleted,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "comments",
        "id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,deleted,hlc_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "branches",
        "id,directory_id,directory_ts,title,title_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts,status,last_error,status_ts,created_at,updated_at,deleted,deleted_ts",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "messages",
        "id,parent_id,depth,branch_origin_id,kind,turn_id,run_id,payload_json,observations_json,source_origin_ids_json,send_to_llm,created_at",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "branch_heads",
        "branch_id,message_id,hlc_ts",
        "branch_id,message_id",
        "1"
    ),
    project!("workspace", "turn_settled", "message_id", "message_id", "1"),
    project!(
        "workspace",
        "inbox",
        "id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,consumed_by_message_id",
        "id",
        "1"
    ),
    project!(
        "workspace",
        "branch_subscriptions",
        "branch_id,target_kind,target_id,muted,hlc_ts",
        "branch_id,target_kind,target_id",
        "1"
    ),
    project!(
        "workspace",
        "input_plans",
        "id,branch_id,head_message_id,inbox_ids_json,model_id,protocol,renderer_version,segments_blob_hash,deps_fingerprint,est_input_tokens,state,expires_at,created_at",
        "id",
        "state<>'expired'"
    ),
    project!(
        "workspace",
        "blob_refs",
        "owner_kind,owner_id,slot,blob_hash,byte_len,mime_type,filename,created_at",
        "owner_kind,owner_id,slot",
        "scope='workspace' AND owner_kind IN ('revision','snapshot','plan','message_part') AND expires_at IS NULL"
    ),
    project!(
        "catalog",
        "llm_providers",
        "id,name,name_ts,base_url,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts",
        "id",
        "1"
    ),
    project!(
        "catalog",
        "llm_models",
        "id,provider_id,model_key,identity_ts,context_window_tokens,context_window_ts,max_output_tokens,max_output_ts,input_modalities,input_modalities_ts,reasoning_efforts,reasoning_efforts_ts,cache_ttls,cache_ttls_ts,pricing,pricing_ts,archived_at,archived_ts",
        "id",
        "1"
    ),
    project!(
        "catalog",
        "extensions",
        "id,content_hash,manifest_json,enabled,auto_attach,pin_node_id,deleted,hlc_ts",
        "id",
        "scope='cluster'"
    ),
    project!(
        "catalog",
        "extension_files",
        "ext_id,path,content_hash,byte_len,deleted,hlc_ts",
        "ext_id,path",
        "EXISTS(SELECT 1 FROM extensions e WHERE e.id=ext_id AND e.scope='cluster')"
    ),
    project!(
        "catalog",
        "ext_kv",
        "ext_id,key,value_json,deleted,hlc_ts",
        "ext_id,key",
        "EXISTS(SELECT 1 FROM extensions e WHERE e.id=ext_id AND e.scope='cluster')"
    ),
    project!(
        "secrets",
        "llm_providers",
        "id,base_url,api_key,endpoint_ts",
        "id",
        "1"
    ),
    project!(
        "secrets",
        "extensions",
        "id,content_hash,config_json,hlc_ts",
        "id",
        "scope='cluster'"
    ),
    project!(
        "secrets",
        "mcp_servers",
        "id,name,name_ts,description,description_ts,enabled,enabled_ts,transport,allowed_tools,allowed_tools_ts,config_json,headers_json,timeout_ms,timeout_ts,headers_epoch_ts,headers_ts,auth_config_ts,oauth_epoch_ts,oauth_ts,deleted",
        "id",
        "shared=1"
    ),
    project!(
        "secrets",
        "mcp_oauth",
        "server_id,generation,auth_config_ts,auth_fingerprint,binding,credentials,rejected",
        "server_id",
        "EXISTS(SELECT 1 FROM mcp_servers m WHERE m.id=server_id AND m.shared=1 AND m.deleted=0)"
    ),
    project!(
        "calls",
        "runs",
        "id,branch_id,plan_id,delegation_json,attempt_no,input_end_position,origin_node_id,outcome,model_id,reasoning_effort,cache_ttl,started_at,finished_at,upstream_response_id,http_status,error_summary,raw_usage,input_uncached_tokens,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,output_tokens,reasoning_tokens,pricing_snapshot,cost_nano_usd,request_bytes,response_bytes,ttfb_ms,ttft_ms,retry_count,metrics",
        "id",
        "1"
    ),
];

struct Page {
    rows: Vec<Value>,
    next: Vec<String>,
}
impl Projection {
    pub(super) fn record(&self, conn: &Connection, keys: &[&str]) -> Result<Option<String>> {
        use rusqlite::OptionalExtension;
        let sql = self.record_sql.get_or_init(|| {
            let fields = self
                .columns
                .split(',')
                .map(|col| match (self.table, col) {
                    ("messages", "payload_json") => {
                        "'payload_source',id,'payload_bytes',length(CAST(payload_json AS BLOB))"
                            .to_owned()
                    }
                    (_, "blob_hash" | "manifest_blob_hash" | "segments_blob_hash")
                    | ("extension_files", "content_hash") => {
                        format!("'{col}',CASE WHEN {col} IS NOT NULL THEN lower(hex({col})) END")
                    }
                    _ => format!("'{col}',{col}"),
                })
                .collect::<Vec<_>>()
                .join(",");
            let by_key = self
                .keys
                .split(',')
                .map(|key| format!("{key}=?"))
                .collect::<Vec<_>>()
                .join(" AND ");
            format!(
                "SELECT json_object({fields}) FROM {} WHERE {by_key} AND ({})",
                self.table, self.filter
            )
        });
        Ok(conn
            .prepare_cached(sql)?
            .query_row(rusqlite::params_from_iter(keys), |r| r.get(0))
            .optional()?)
    }
    fn page(
        &self,
        conn: &Connection,
        after: Vec<String>,
        retention: super::history_gc::Retention,
    ) -> Result<Page> {
        let cols = self.columns.split(',').collect::<Vec<_>>();
        let keys = self.keys;
        let key_count = keys.split(',').count();
        let predicate = if after.is_empty() {
            String::new()
        } else {
            format!("AND ({keys}) > ({})", vec!["?"; key_count].join(","))
        };
        let sql = format!(
            "SELECT {},{} FROM {} WHERE ({}) {} {predicate} ORDER BY {keys} LIMIT {PAGE_ROWS}",
            self.columns,
            keys,
            self.table,
            self.filter,
            retention.filter(self.table)
        );
        let mut stmt = conn.prepare_cached(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(after.iter()))?;
        let mut page = Page {
            rows: Vec::new(),
            next: Vec::new(),
        };
        let mut size = 0;
        while let Some(row) = rows.next()? {
            let mut fields = Map::new();
            for (i, name) in cols.iter().enumerate() {
                let value = row.get_ref(i)?;
                let len = match value {
                    ValueRef::Text(s) | ValueRef::Blob(s) => s.len(),
                    _ => 8,
                };
                size += len + name.len();
                if size > MAX_DOMAIN_BYTES {
                    return Err(Error::bad("baseline row exceeds byte budget"));
                }
                let value = match value {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(n) => json!(n),
                    ValueRef::Real(n) if n.is_finite() => json!(n),
                    ValueRef::Real(_) => return Err(Error::bad("nonfinite value in baseline")),
                    ValueRef::Text(s) => Value::String(
                        std::str::from_utf8(s)
                            .map_err(|_| Error::bad("invalid baseline text"))?
                            .into(),
                    ),
                    ValueRef::Blob(b) => Value::String(blobs::hex_encode(b)),
                };
                fields.insert((*name).into(), value);
            }
            page.next = (0..key_count)
                .map(|i| row.get(cols.len() + i))
                .collect::<rusqlite::Result<_>>()?;
            page.rows.push(json!({"table":self.table,"row":fields}));
            if size >= PAGE_BYTES {
                break;
            }
        }
        Ok(page)
    }
}

struct SnapshotOutput<'a>(&'a mut Vec<u8>);
impl std::io::Write for SnapshotOutput<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() >= MAX_DOMAIN_BYTES - self.0.len() {
            return Err(std::io::Error::other("baseline exceeds byte budget"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn compaction_members(
    conn: &Connection,
    local_id: &str,
) -> Result<Vec<super::gov::GovNodeRecord>> {
    if conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM op_staging)")?
        .query_row([], |r| r.get::<_, bool>(0))?
    {
        return Err(Error::conflict(
            "pending operations must be applied before compaction",
        ));
    }
    let mut writers = Vec::new();
    for peer in super::gov::list_gov_nodes(conn)? {
        if peer.node_id != local_id
            && peer.is_active()
            && (peer.acl.data.sessions_write
                || peer.acl.data.catalog_write
                || peer.acl.data.secrets_write)
        {
            writers.push(peer);
        }
    }
    Ok(writers)
}

pub struct Baseline {
    cut: i64,
    changes: u64,
    epoch: i64,
    pub(super) vectors: std::collections::BTreeMap<String, std::collections::BTreeMap<String, i64>>,
    domains: Vec<(&'static str, blobs::PreparedBlob)>,
}
pub(crate) fn retain_sources(tx: &DbTx<'_>, scope: &str, owner: &str) -> Result<()> {
    if matches!(scope, "workspace" | "catalog") {
        tx.prepare_cached("INSERT INTO blob_refs(owner_kind,owner_id,slot,blob_hash,byte_len,scope,created_at) SELECT 'epoch_source',?2,json_array(owner_kind,owner_id,slot),blob_hash,byte_len,scope,?3 FROM blob_refs WHERE scope=?1 AND owner_kind IN ('revision','message_part','snapshot','plan','ext_file') AND expires_at IS NULL ON CONFLICT(owner_kind,owner_id,slot) DO NOTHING")?.execute(params![scope,owner,crate::utc::now_ms()])?;
    }
    Ok(())
}

impl Baseline {
    pub async fn capture(db: &Db, compact: bool) -> Result<Self> {
        let (cut, changes, epoch, vectors,retention) = db
            .call(move|s| {
                let previous:i64 = s.conn.query_row("SELECT coalesce(max(epoch),0) FROM sync_epochs",[],|r|r.get(0))?;
                let epoch=previous.checked_add(1).ok_or_else(||Error::conflict("epoch exhausted"))?;
                let mut vectors=std::collections::BTreeMap::<String,std::collections::BTreeMap<String,i64>>::new();
                let mut stmt=s.conn.prepare_cached("SELECT scope,writer_id,applied_seq FROM sync_watermarks WHERE epoch=?1 ORDER BY scope,writer_id")?;
                let mut rows=stmt.query([previous])?;
                while let Some(r)=rows.next()? {vectors.entry(r.get(0)?).or_default().insert(r.get(1)?,r.get(2)?);}
                Ok((
                    s.conn.query_row(
                        "SELECT local_commit_seq FROM local_node WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?,
                    s.conn.total_changes(),epoch,vectors,if compact {super::history_gc::Retention::inspect(&s.conn)?}else{Default::default()},
                ))
            })
            .await?;
        let mut domains = Vec::new();
        for domain in DOMAINS {
            let mut bytes = vec![b'['];
            let mut count = 0;
            for projection in PROJECTIONS.iter().filter(|p| p.domain == domain) {
                let mut after = Vec::new();
                loop {
                    let page = db
                        .call(move |s| {
                            if s.conn.total_changes() != changes {
                                return Err(Error::conflict(CUT_CHANGED));
                            }
                            projection.page(&s.conn, after, retention)
                        })
                        .await?;
                    if page.rows.is_empty() {
                        break;
                    }
                    after = page.next;
                    if count + page.rows.len() > MAX_ROWS {
                        return Err(Error::bad("baseline exceeds row budget"));
                    }
                    (bytes, count) = tokio::task::spawn_blocking(move || -> Result<_> {
                        for row in page.rows {
                            if count != 0 {
                                bytes.push(b',');
                            }
                            serde_json::to_writer(SnapshotOutput(&mut bytes), &row)
                                .map_err(|_| Error::bad("baseline exceeds serialization budget"))?;
                            count += 1;
                        }
                        Ok((bytes, count))
                    })
                    .await
                    .map_err(|e| Error::internal(e.to_string()))??;
                }
            }
            bytes.push(b']');
            domains.push((domain, blobs::prepare(bytes.into()).await?));
        }
        Ok(Self {
            cut,
            changes,
            epoch,
            vectors,
            domains,
        })
    }
    pub fn for_genesis(&mut self) {
        self.epoch = 1;
        self.vectors.clear();
    }
    pub fn certify(
        &self,
        key: &MlDsaKeyPair,
        cluster: &str,
        writer: &str,
    ) -> Result<Vec<TaggedSig>> {
        self.domains
            .iter()
            .map(|(scope, data)| {
                let msg = postcard::to_allocvec(&(
                    cluster,
                    writer,
                    scope,
                    self.epoch,
                    self.cut,
                    self.vectors.get(*scope),
                    data.hash(),
                ))
                .map_err(|e| Error::internal(e.to_string()))?;
                key.sign(b"mygo-epoch-baseline", &msg)
            })
            .collect()
    }
    pub fn check_cut(&self, conn: &Connection) -> Result<()> {
        let cut: i64 = conn.query_row(
            "SELECT local_commit_seq FROM local_node WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        if cut != self.cut || conn.total_changes() != self.changes {
            return Err(Error::conflict(CUT_CHANGED));
        }
        Ok(())
    }
    pub fn import_existing(self, tx: &mut DbTx<'_>, acl: &super::gov::DataScopes) -> Result<()> {
        for (scope, data) in self.domains {
            let writable = match scope {
                "workspace" | "calls" => acl.sessions_write,
                "catalog" => acl.catalog_write,
                "secrets" => acl.secrets_write,
                _ => false,
            };
            if !writable || data.len() == 2 {
                continue;
            }
            let hash = blobs::store_prepared(tx, &data)?;
            let source = blobs::ResolvedBlobRef {
                hash,
                byte_len: data.len() as i64,
                mime_type: "application/json".into(),
                filename: String::new(),
            };
            blobs::put_ref(tx, "epoch", scope, "join", &source, "local")?;
            retain_sources(tx, scope, &format!("join:{scope}"))?;
            tx.append_op(scope,"baseline.import",&json!({"writer_id":tx.node_id,"local_commit_seq":self.cut,"snapshot_blob_hash":blobs::hex_encode(&hash),"byte_len":data.len()}))?;
        }
        Ok(())
    }
    pub fn epoch(&self) -> i64 {
        self.epoch
    }
    pub fn store(self, tx: &mut DbTx<'_>, signer: &str, sigs: Vec<TaggedSig>) -> Result<()> {
        if sigs.len() != self.domains.len() {
            return Err(Error::internal("incomplete baseline certificate"));
        }
        for ((scope, data), signature) in self.domains.into_iter().zip(sigs) {
            let hash = blobs::store_prepared(tx, &data)?;
            retain_sources(tx, scope, &format!("{}:{scope}", self.epoch))?;
            let cert = json!({"writer_id":tx.node_id,"local_commit_seq":self.cut,"signer_key_id":signer,"signature":signature});
            let vector = self
                .vectors
                .get(scope)
                .map(|v| json!(v))
                .unwrap_or_else(|| json!({}));
            tx.execute("INSERT INTO sync_epochs(scope,epoch,snapshot_blob_hash,vector_json,cert_json,created_at) VALUES(?1,?2,?3,?4,?5,?6)",params![scope,self.epoch,hash,vector,cert,crate::utc::now_ms()])?;
            blobs::put_ref(
                tx,
                "epoch",
                scope,
                &self.epoch.to_string(),
                &blobs::ResolvedBlobRef {
                    hash,
                    byte_len: data.len() as i64,
                    mime_type: "application/json".into(),
                    filename: String::new(),
                },
                "local",
            )?;
        }
        Ok(())
    }
}
