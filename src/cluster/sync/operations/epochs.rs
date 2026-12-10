use super::*;
use crate::cluster::crypto::{self, TaggedPubKey, TaggedSig};
use futures_util::TryStreamExt;
use std::collections::BTreeMap;

#[derive(Debug, Serialize, Deserialize)]
pub(in crate::cluster::sync) struct EpochManifest {
    epoch: i64,
    hash: [u8; 32],
    size: i64,
    cert: String,
    vector: String,
}
#[derive(Deserialize)]
struct Cert {
    writer_id: String,
    signer_key_id: String,
    local_commit_seq: i64,
    signature: TaggedSig,
}
#[derive(Deserialize)]
struct SnapshotRow {
    table: String,
    row: Value,
}

fn read_vector(conn: &Connection, scope: Scope, epoch: i64) -> Result<BTreeMap<String, i64>> {
    Ok(conn.prepare_cached("SELECT writer_id,applied_seq FROM sync_watermarks WHERE scope=? AND epoch=? AND applied_seq>0")?.query_map((scope.name(),epoch),|r|Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?)
}

impl SyncEngine {
    pub(in crate::cluster::sync) async fn epoch_manifest(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
    ) -> Result<Option<EpochManifest>> {
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move|s|{
            assert_membership_gen(&s.conn,mgen)?;let (local,remote)=catalog_scopes(&s.conn,&peer,&ceiling)?;
            if !scope.can_read(&local)||!scope.can_read(&remote)||!scope.can_write(&local){return Err(Error::forbidden("baseline scope denied"));}
            Ok(s.conn.prepare_cached("SELECT e.epoch,e.snapshot_blob_hash,b.byte_len,e.cert_json,e.vector_json FROM sync_epochs e JOIN blobs b ON b.content_hash=e.snapshot_blob_hash WHERE e.scope=? ORDER BY e.epoch DESC LIMIT 1")?.query_row([scope.name()],|r|Ok(EpochManifest{epoch:r.get(0)?,hash:r.get(1)?,size:r.get(2)?,cert:r.get(3)?,vector:r.get(4)?})).optional()?)
        }).await
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "chunk identity includes source kind, domain and byte range"
    )]
    pub(in crate::cluster::sync) async fn baseline_chunk(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        hash: [u8; 32],
        (offset, len): (u32, u32),
        import: bool,
    ) -> Result<Vec<u8>> {
        if len == 0 || len as usize > RPC_BODY_MAX {
            return Err(Error::bad("invalid baseline range"));
        }
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move|s|{
            assert_membership_gen(&s.conn,mgen)?;let (local,remote)=catalog_scopes(&s.conn,&peer,&ceiling)?;
            if !(scope.can_read(&remote)&&scope.can_read(&local)&&scope.can_write(&local)){return Err(Error::forbidden("baseline scope denied"));}
            let allowed=s.conn.prepare_cached("SELECT 1 FROM blob_refs r WHERE r.owner_kind='epoch' AND r.owner_id=?1 AND r.blob_hash=?2 AND r.byte_len>=?3 AND ((?4 AND r.slot='join') OR (NOT ?4 AND EXISTS(SELECT 1 FROM sync_epochs e WHERE e.scope=r.owner_id AND e.snapshot_blob_hash=r.blob_hash AND r.slot=CAST(e.epoch AS TEXT))))")?.exists(params![scope.name(),hash,u64::from(offset) as i64+i64::from(len),import])?;
            if !allowed{return Err(Error::forbidden("baseline source unavailable"));}
            Ok(blobs::read_slice(&s.conn,&hash,offset as usize,len as usize)?.into())
        }).await
    }
    pub(super) async fn receive_baseline(&self, peer: &str, mgen: i64, scope: Scope) -> Result<()> {
        let (RpcResp::EpochManifest(manifest), body) = self
            .rpc(
                peer,
                mgen,
                &RpcReq::EpochManifest { scope },
                RPC_TIMEOUT_SHORT,
            )
            .await?
        else {
            return Err(Error::bad("unexpected epoch manifest"));
        };
        if !body.is_empty() {
            return Err(Error::bad("invalid epoch manifest"));
        }
        let Some(m) = manifest else {
            return Ok(());
        };
        let existing=self.db.call(move|s|Ok(s.conn.query_row("SELECT epoch,snapshot_blob_hash FROM sync_epochs WHERE scope=? ORDER BY epoch DESC LIMIT 1",[scope.name()],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,[u8;32]>(1)?))).optional()?)).await?;
        if existing == Some((m.epoch, m.hash)) || existing.is_some_and(|(e, _)| e > m.epoch) {
            return Ok(());
        }
        if m.epoch <= 0 || existing.is_some_and(|(e, _)| e == m.epoch) {
            return Err(Error::conflict("conflicting epoch certificates"));
        }
        let cert: Cert =
            serde_json::from_str(&m.cert).map_err(|_| Error::bad("invalid epoch certificate"))?;
        let vector: BTreeMap<String, i64> =
            serde_json::from_str(&m.vector).map_err(|_| Error::bad("invalid barrier vector"))?;
        if vector.len() > 256 || vector.values().any(|n| *n < 0) {
            return Err(Error::bad("invalid barrier vector"));
        }
        let signer = cert.signer_key_id.clone();
        let author = cert.writer_id.clone();
        let (cluster,key)=self.db.call(move|s| {
            let cluster:String=s.conn.query_row("SELECT cluster_id FROM local_node WHERE id=1",[],|r|r.get(0))?;
            let key=s.conn.prepare_cached("SELECT alg,public_key FROM gov_admins WHERE admin_key_id=?1 AND bound_node_id=?2 AND revoked=0 AND (expires_at IS NULL OR expires_at>?3)")?.query_row(params![signer,author,crate::utc::now_ms()],|r|Ok(TaggedPubKey{alg:r.get(0)?,bytes:r.get(1)?})).optional()?.ok_or_else(||Error::forbidden("untrusted baseline signer"))?;
            Ok((cluster,key))
        }).await?;
        let msg = postcard::to_allocvec(&(
            &cluster,
            &cert.writer_id,
            scope.name(),
            m.epoch,
            cert.local_commit_seq,
            (!vector.is_empty()).then_some(&vector),
            &m.hash,
        ))
        .map_err(|_| Error::bad("invalid epoch transcript"))?;
        self.run_blocking(move || {
            crypto::verify_tagged(&key, b"mygo-epoch-baseline", &msg, &cert.signature)
        })
        .await??;
        let fast = if let Some((previous, _)) = existing {
            let expected = vector.clone();
            self.db
                .call(move |s| Ok(read_vector(&s.conn, scope, previous)? == expected))
                .await?
        } else {
            false
        };
        let (blob, changes) = self
            .prepare_baseline(peer, mgen, scope, (m.hash, m.size), false, fast)
            .await?;
        let writer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move|s|s.transaction_silent(|tx|{
            assert_membership_gen(tx,mgen)?;let (local,remote)=catalog_scopes(tx,&writer,&ceiling)?;
            if !scope.can_read(&local)||!scope.can_write(&remote) {return Err(Error::forbidden("baseline authorization changed"));}
            let current:Option<(i64,[u8;32])>=tx.prepare_cached("SELECT epoch,snapshot_blob_hash FROM sync_epochs WHERE scope=? ORDER BY epoch DESC LIMIT 1")?.query_row([scope.name()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if current==Some((m.epoch,m.hash)){return Ok(());}
            if current!=existing{return Err(Error::conflict("baseline changed during transfer"));}
            if !tx.prepare_cached("SELECT 1 FROM gov_admins WHERE admin_key_id=? AND bound_node_id=? AND revoked=0 AND (expires_at IS NULL OR expires_at>?)")?.exists(params![cert.signer_key_id,cert.writer_id,crate::utc::now_ms()])? {return Err(Error::forbidden("baseline signer revoked during transfer"));}
            if fast && read_vector(tx,scope,current.unwrap().0)?!=vector {return Err(Error::conflict("watermarks changed during transfer"));}
            if let Some((previous,_))=current {let cut=*vector.get(tx.node_id).unwrap_or(&0);if scope.watermark(tx,previous,tx.node_id)?>cut {super::recovery::preserve(tx,scope,previous,cut)?;}}
            for change in changes {if !change.apply(tx,&writer,&ceiling)?{return Err(Error::conflict("baseline dependency unavailable"));}}
            let hash=blobs::store_prepared(tx,&blob)?;
            tx.execute("INSERT INTO sync_epochs(scope,epoch,snapshot_blob_hash,vector_json,cert_json,created_at) VALUES(?,?,?,?,?,?)",params![scope.name(),m.epoch,hash,m.vector,m.cert,crate::utc::now_ms()])?;
            blobs::put_ref(tx,"epoch",scope.name(),&m.epoch.to_string(),&blobs::ResolvedBlobRef{hash,byte_len:m.size,mime_type:"application/json".into(),filename:String::new()},"local")?;
            if current.is_some(){
                if matches!(scope,Scope::Workspace){crate::cluster::history_gc::Retention::inspect(tx)?.prune(tx)?;}
                tx.execute("DELETE FROM blob_refs WHERE owner_kind='op' AND owner_id IN (SELECT op_id FROM ops WHERE scope=? AND epoch<?)",(scope.name(),m.epoch))?;
                for table in ["ops","sync_watermarks","sync_epochs","op_staging"] {tx.execute(&format!("DELETE FROM {table} WHERE scope=? AND epoch<?"),(scope.name(),m.epoch))?;}
                tx.execute("DELETE FROM blob_refs WHERE owner_kind='epoch' AND owner_id=? AND slot<>?",(scope.name(),m.epoch.to_string()))?;
                tx.execute("DELETE FROM blob_refs WHERE owner_kind='epoch_source' AND scope=? AND owner_id<>?",(scope.name(),format!("{}:{}",m.epoch,scope.name())))?;
            }
            crate::cluster::baseline::retain_sources(tx,scope.name(),&format!("{}:{}",m.epoch,scope.name()))?;
            tx.execute("DELETE FROM epoch_barriers WHERE scope=? AND next_epoch<=?",(scope.name(),m.epoch))?;
            Ok(())
        })).await
    }
    pub(super) async fn prepare_baseline(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        (hash, size): ([u8; 32], i64),
        import: bool,
        already_applied: bool,
    ) -> Result<(blobs::PreparedBlob, Vec<Change>)> {
        if !(2..=16 * 1024 * 1024).contains(&size) {
            return Err(Error::bad("baseline exceeds transfer budget"));
        }
        let total = size as usize;
        let _permit = self
            .acquire_staging_budget((total * 2).div_ceil(RPC_BYTE_UNIT) as u32, "baseline")
            .await?;
        let chunks = ordered_chunks(total, |offset, len| async move {
            let (RpcResp::BaselineChunk, body) = self
                .rpc(
                    peer,
                    mgen,
                    &RpcReq::BaselineChunk {
                        scope,
                        hash,
                        offset: offset as u32,
                        len: len as u32,
                        import,
                    },
                    RPC_TIMEOUT_DATA,
                )
                .await?
            else {
                return Err(Error::bad("unexpected baseline chunk"));
            };
            Ok(body)
        })
        .map_ok(Bytes::from)
        .try_collect::<Vec<_>>()
        .await?;
        let frozen = blobs::prepare_chunks(chunks.clone(), hash, size).await?;
        if already_applied {
            return Ok((frozen, Vec::new()));
        }
        let rows = self
            .run_blocking(move || -> Result<Vec<SnapshotRow>> {
                let mut raw = Vec::with_capacity(total);
                for b in chunks {
                    raw.extend_from_slice(&b);
                }
                let mut rows: Vec<SnapshotRow> = serde_json::from_slice(&raw)
                    .map_err(|_| Error::bad("invalid baseline JSON"))?;
                if rows.len() > 32768 || rows.iter().any(|r| !r.row.is_object()) {
                    return Err(Error::bad("invalid or oversized baseline records"));
                }
                let mut grants = std::collections::HashMap::new();
                for record in rows.iter_mut().filter(|r| r.table == "mcp_oauth") {
                    let mut grant = record.row.take();
                    let id = grant
                        .as_object_mut()
                        .and_then(|o| o.remove("server_id"))
                        .and_then(|v| v.as_str().map(str::to_owned))
                        .ok_or_else(|| Error::bad("invalid baseline grant"))?;
                    grant["rejected"] = json!(grant["rejected"] == 1);
                    if grant["credentials"].is_null() && grant["rejected"] != true {
                        continue;
                    }
                    grants.insert(id, grant);
                }
                rows.retain(|r| r.table != "mcp_oauth");
                for record in rows.iter_mut().filter(|r| r.table == "mcp_servers") {
                    record.row["oauth"] = grants
                        .remove(record.row["id"].as_str().unwrap_or(""))
                        .unwrap_or(Value::Null);
                }
                if !grants.is_empty() {
                    return Err(Error::bad("unbound OAuth grant in baseline"));
                }
                rows.sort_by_key(|r| match r.table.as_str() {
                    "entries" | "llm_providers" | "extensions" | "mcp_servers" => 0,
                    "entry_revisions" | "llm_models" | "branches" => 1,
                    "messages" => 2,
                    "branch_heads" => 4,
                    "blob_refs" => 5,
                    _ => 3,
                });
                Ok(rows)
            })
            .await??;
        let mut changes = Vec::new();
        let mut revisions = Vec::new();
        let mut messages = Vec::new();
        let mut entries = Vec::new();
        for SnapshotRow { table, mut row } in rows {
            let mut body = None;
            let kind = match table.as_str() {
                "entries" => {
                    entries.push(decode::<Entry>(row)?);
                    continue;
                }
                "entry_revisions" => "entry.revision",
                "entry_heads" => continue,
                "branches" => "branch.upsert",
                "branch_heads" => {
                    row =
                        json!({"branch_id":row["branch_id"],"remove":null,"add":row["message_id"]});
                    "branch.head_set"
                }
                "messages" => {
                    let raw = row
                        .as_object_mut()
                        .and_then(|o| o.remove("payload_json"))
                        .and_then(|v| v.as_str().map(str::to_owned))
                        .ok_or_else(|| Error::bad("invalid snapshot message body"))?;
                    row["payload_bytes"] = json!(raw.len());
                    row["payload_source"] = row["id"].clone();
                    let payload: Value = serde_json::from_str(&raw)
                        .map_err(|_| Error::bad("invalid snapshot message JSON"))?;
                    crate::graph::validate_prepared_message(
                        row["kind"].as_str().unwrap_or(""),
                        &payload,
                    )?;
                    body = Some(raw);
                    "message.append"
                }
                "branch_subscriptions" => "subscription.upsert",
                "turn_settled" => "turn.settled",
                "inbox" => "inbox.upsert",
                "snapshots" => "snapshot.create",
                "input_plans" => "plan.upsert",
                "runs" => "run.receipt",
                "placements" => "placement.upsert",
                "canvas_links" => "link.upsert",
                "comments" => "comment.upsert",
                "blob_refs" if row["owner_kind"] == "revision" => continue,
                "blob_refs" => "blob.ref",
                "llm_providers" => "provider.upsert",
                "llm_models" => "model.upsert",
                "extensions" => "ext.upsert",
                "extension_files" => "ext.file",
                "ext_kv" => "ext.kv",
                "mcp_servers" => "mcp.upsert",
                _ => return Err(Error::bad("unknown baseline record")),
            };
            if !scope.accepts(kind) {
                return Err(Error::forbidden("baseline row outside authorized domain"));
            }
            let change = self
                .prepare_change(peer, mgen, scope, kind, row, body, true)
                .await?
                .ok_or_else(|| Error::bad("unsupported baseline operation"))?;
            match change {
                Change::Metadata(r) if !import => changes.push(Change::CertifiedMetadata(r)),
                Change::Revision(..) => revisions.push(change),
                Change::Message(..) => messages.push(change),
                _ => changes.push(change),
            }
        }
        // Snapshot placement is a projection: parents may form cycles. Insert identities first.
        let mut ordered = Vec::new();
        for e in entries {
            if !matches!(scope, Scope::Workspace) {
                return Err(Error::forbidden("entry outside workspace"));
            }
            ordered.push(Change::BaselineEntry(e));
        }
        // Parent edges determine revision order even when an offline clock moved backwards.
        let mut descendants = HashMap::<RevisionId, Vec<RevisionId>>::new();
        let mut pending = HashMap::new();
        let mut ready = VecDeque::new();
        for change in revisions {
            if let Change::Revision(r, hash) = change {
                let p = r.parents()?;
                let id = r.id;
                for parent in &p {
                    descendants.entry(*parent).or_default().push(id);
                }
                if p.is_empty() {
                    ready.push_back(id);
                }
                if pending
                    .insert(id, (p.len(), Change::Revision(r, hash)))
                    .is_some()
                {
                    return Err(Error::bad("duplicate snapshot revision"));
                }
            }
        }
        while let Some(id) = ready.pop_front() {
            let (_, change) = pending
                .remove(&id)
                .ok_or_else(|| Error::bad("invalid baseline ancestry"))?;
            ordered.push(change);
            for child in descendants.remove(&id).unwrap_or_default() {
                let (count, _) = pending
                    .get_mut(&child)
                    .ok_or_else(|| Error::bad("invalid baseline descendant"))?;
                *count -= 1;
                if *count == 0 {
                    ready.push_back(child);
                }
            }
        }
        if !pending.is_empty() {
            return Err(Error::conflict(
                "incomplete or cyclic baseline revision ancestry",
            ));
        }
        let split = changes.partition_point(|c| matches!(c, Change::Branch(_) | Change::Config(_)));
        ordered.extend(changes.drain(..split));
        messages.sort_by_key(|c| {
            if let Change::Message(m, _) = c {
                m.depth
            } else {
                0
            }
        });
        ordered.extend(messages);
        ordered.extend(changes);
        Ok((frozen, ordered))
    }
}
