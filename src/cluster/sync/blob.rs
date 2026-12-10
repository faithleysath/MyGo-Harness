use futures_util::{StreamExt, stream};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{
    MAX_ATTACHMENT_PROBES, MAX_CHUNK_CONCURRENCY, RPC_BODY_MAX, RPC_BYTE_UNIT, RPC_TIMEOUT_DATA,
    RPC_TIMEOUT_SHORT, RpcReq, RpcResp, SyncEngine, ordered_chunks,
};
use crate::{
    Error, Result, blobs,
    cluster::{gov, identity::assert_membership_gen},
    id::BranchId,
};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ScopedBlobRef {
    source: blobs::BlobSource,
    hash: [u8; 32],
    scope: String,
    byte_len: i64,
}

impl ScopedBlobRef {
    fn readable_by(&self, acl: &gov::DataScopes) -> bool {
        match self.scope.as_str() {
            "workspace" => acl.sessions_read,
            "catalog" => acl.catalog_read,
            _ => false,
        }
    }

    // A reference can precede its owner during sync. Only a live, exportable owner is proof.
    fn check_owner(&self, conn: &Connection, principal: &str) -> Result<()> {
        if matches!(self.scope.as_str(),"workspace"|"catalog") && conn.prepare_cached("SELECT 1 FROM blob_refs r INDEXED BY blob_refs_by_hash WHERE r.blob_hash=?1 AND r.owner_kind IN ('op','epoch_source') AND r.scope=?2 AND r.byte_len=?3 AND r.slot=json_array(?4,?5,?6) LIMIT 1")?.exists(params![self.hash,self.scope,self.byte_len,self.source.owner_kind,self.source.owner_id,self.source.slot])? {return Ok(());}
        if matches!(self.source.owner_kind.as_str(), "message_part" | "revision") {
            let owner = blobs::resolve_source(conn, &self.source, principal)?;
            if self.scope != "workspace"
                || owner.hash != self.hash
                || owner.byte_len != self.byte_len
            {
                return Err(Error::forbidden(
                    "blob source differs from the authorized reference",
                ));
            }
        }
        let found = conn.prepare_cached(
            "SELECT 1 FROM blob_refs r WHERE r.owner_kind=?1 AND r.owner_id=?2 AND r.slot=?3
             AND r.blob_hash=?4 AND r.scope=?5 AND r.byte_len=?6 AND r.expires_at IS NULL AND (
               (r.scope='catalog' AND r.owner_kind='ext_file' AND EXISTS(
                 SELECT 1 FROM extension_files f JOIN extensions e ON e.id=f.ext_id
                 WHERE e.scope='cluster' AND e.deleted=0 AND f.deleted=0 AND f.ext_id=r.owner_id
                   AND f.path=r.slot AND f.content_hash=r.blob_hash AND f.byte_len=r.byte_len))
               OR (r.scope='workspace' AND (
                 r.owner_kind IN ('revision','message_part')
                 OR (r.owner_kind='snapshot' AND EXISTS(SELECT 1 FROM snapshots WHERE id=r.owner_id))
                 OR (r.owner_kind='plan' AND EXISTS(SELECT 1 FROM input_plans p WHERE p.id=r.owner_id
                   AND (p.state='committed' OR (p.state='staged' AND p.expires_at>?7)))))))",
        )?.exists(params![self.source.owner_kind, self.source.owner_id, self.source.slot,
            self.hash, self.scope, self.byte_len, crate::utc::now_ms()])?;
        if !found {
            return Err(Error::forbidden(
                "blob source unavailable in the requested scope",
            ));
        }
        Ok(())
    }
}

impl SyncEngine {
    // Check membership, both ACLs, the exact reference and the BLOB inside one SQLite job.
    pub(super) async fn serve_blob(
        &self,
        peer_id: &str,
        mgen: i64,
        proof: ScopedBlobRef,
        range: Option<(u64, u32)>,
    ) -> Result<(RpcResp, Option<Vec<u8>>)> {
        let peer = peer_id.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db
            .call(move |s| {
                assert_membership_gen(&s.conn, mgen)?;
                let local = gov::self_effective_acl(&s.conn, &ceiling)?;
                let allowed = gov::load_gov_node(&s.conn, &peer)?
                    .is_some_and(|p| p.is_active() && proof.readable_by(&p.acl.data));
                if !allowed || !proof.readable_by(&local.data) {
                    return Err(Error::forbidden("blob source outside peer read scope"));
                }
                proof.check_owner(&s.conn, &super::super::peer_media_principal(&peer).0)?;
                if !blobs::blob_present(&s.conn, &proof.hash, Some(proof.byte_len))? {
                    return Err(Error::conflict("blob source bytes unavailable"));
                }
                let Some((offset, len)) = range else {
                    return Ok((RpcResp::BlobAvailable, None));
                };
                let len = len as usize;
                if len == 0
                    || len > RPC_BODY_MAX
                    || offset
                        .checked_add(len as u64)
                        .is_none_or(|end| end > proof.byte_len as u64)
                {
                    return Err(Error::bad("invalid blob chunk range"));
                }
                let bytes = blobs::read_slice(&s.conn, &proof.hash, offset as usize, len)?;
                Ok((RpcResp::BlobChunk, Some(bytes.into())))
            })
            .await
    }

    // A replicated source may name bytes previously known only to this receiver. Require the
    // authenticated writer to demonstrate possession before making the new source readable.
    pub(super) async fn verify_source_bytes(
        &self,
        peer: &str,
        mgen: i64,
        source: blobs::BlobSource,
        scope: &str,
        hash: [u8; 32],
        byte_len: i64,
    ) -> Result<blobs::PreparedBlob> {
        if !(0..=blobs::MAX_BLOB_BYTES as i64).contains(&byte_len) {
            return Err(Error::bad("invalid revision size"));
        }
        let total = byte_len as usize;
        let units = (total + total.min(RPC_BODY_MAX * MAX_CHUNK_CONCURRENCY))
            .div_ceil(RPC_BYTE_UNIT)
            .max(1);
        let _budget = self
            .acquire_staging_budget(units as u32, "revision")
            .await?;
        let proof = ScopedBlobRef {
            source,
            hash,
            scope: scope.into(),
            byte_len,
        };
        let chunks = ordered_chunks(total, |offset, len| {
            let proof = proof.clone();
            async move {
                let (reply, bytes) = self
                    .rpc(
                        peer,
                        mgen,
                        &RpcReq::GetBlobChunk {
                            proof,
                            offset: offset as u64,
                            len: len as u32,
                        },
                        RPC_TIMEOUT_DATA,
                    )
                    .await?;
                if !matches!(reply, RpcResp::BlobChunk) {
                    return Err(Error::bad("unexpected blob response"));
                }
                Ok(bytes)
            }
        });
        blobs::prepare_transfer(chunks, hash, byte_len).await
    }

    pub(crate) async fn hydrate_pending_revision(
        &self,
        rev: crate::id::RevisionId,
        principal: String,
    ) -> Result<()> {
        let hash=self.db.call(move|s|{blobs::require_workspace_read(&s.conn,&principal)?;Ok(s.conn.prepare_cached("SELECT p.blob_hash FROM pending_revision_bytes p JOIN entry_revisions r ON r.id=p.revision_id JOIN entries e ON e.id=r.entry_id WHERE p.revision_id=? AND e.deleted=0")?.query_row([rev],|r|r.get::<_,[u8;32]>(0)).optional()?)}).await?;
        if let Some(hash) = hash {
            self.ensure_blob_ref("revision", rev.as_str(), "", hash)
                .await?;
        }
        Ok(())
    }
    async fn materialize_revision(
        &self,
        rev: crate::id::RevisionId,
        hash: [u8; 32],
        mgen: i64,
    ) -> Result<bool> {
        let pending=self.db.call(move |s|Ok(s.conn.prepare_cached("SELECT source_node_id,byte_len,mime_type,filename FROM pending_revision_bytes WHERE revision_id=? AND blob_hash=?")?.query_row((rev,hash),|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?))).optional()?)).await?;
        let Some((writer, byte_len, mime_type, filename)) = pending else {
            return Ok(false);
        };
        let mut peers = self.net.online_peer_ids();
        peers.sort_by_key(|p| *p != writer);
        for peer in peers {
            let (local, remote) = self.load_peer_sync_scopes(&peer, mgen).await?;
            if !local.sessions_read || !remote.sessions_read {
                continue;
            }
            let Ok(bytes) = self
                .verify_source_bytes(
                    &peer,
                    mgen,
                    blobs::BlobSource::revision(rev),
                    "workspace",
                    hash,
                    byte_len,
                )
                .await
            else {
                continue;
            };
            let ceiling = self.net.local_cap_ceiling().clone();
            return self.db.write(move|tx|{
                assert_membership_gen(tx,mgen)?;
                let (local,remote)=super::catalog_scopes(tx,&peer,&ceiling)?;
                if !local.sessions_read || !remote.sessions_read{return Err(Error::forbidden("workspace scope revoked during hydration"));}
                if tx.execute("DELETE FROM pending_revision_bytes WHERE revision_id=? AND blob_hash=?",(rev,hash))?!=1 {return Err(Error::conflict("pending revision changed"));}
                blobs::store_prepared(tx,&bytes)?;
                blobs::put_ref(tx,"revision",rev.as_str(),"",&blobs::ResolvedBlobRef{hash,byte_len,mime_type,filename},"workspace")?;
                tx.staged.attachment_presence_changed=true;Ok(true)
            },|_,v|Ok(v)).await;
        }
        Err(Error::conflict(
            "no online holder supplied the authorized revision bytes",
        ))
    }

    pub async fn ensure_blob_ref(
        &self,
        owner_kind: &str,
        owner_id: &str,
        slot: &str,
        hash: [u8; 32],
    ) -> Result<()> {
        let source = blobs::BlobSource {
            owner_kind: owner_kind.to_owned(),
            owner_id: owner_id.to_owned(),
            slot: slot.to_owned(),
        };
        let lock = self
            .att_locks
            .get_or_insert_with(&hash, || tokio::sync::Mutex::new(()));
        let _guard = lock.lock().await;
        let mgen = self.net.membership_gen();
        if owner_kind == "revision"
            && slot.is_empty()
            && self
                .materialize_revision(owner_id.parse().map_err(Error::bad)?, hash, mgen)
                .await?
        {
            return Ok(());
        }
        let missing = self.db.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            let (scope, byte_len): (String, i64) = s.conn.prepare_cached(
                "SELECT scope,byte_len FROM blob_refs WHERE owner_kind=?1 AND owner_id=?2 AND slot=?3 AND blob_hash=?4
                 AND (expires_at IS NULL OR expires_at>?5)",
            )?.query_row(params![source.owner_kind, source.owner_id, source.slot, hash, crate::utc::now_ms()], |r| Ok((r.get(0)?,r.get(1)?)))
                .optional()?.ok_or_else(|| Error::forbidden("blob source unavailable"))?;
            if !(0..=blobs::MAX_BLOB_BYTES as i64).contains(&byte_len) {
                return Err(Error::bad("blob exceeds byte budget"));
            }
            let proof = ScopedBlobRef { source, scope, hash, byte_len };
            if proof.scope != "local" {
                proof.check_owner(&s.conn, crate::media::LOCAL_PRINCIPAL)?;
            }
            if blobs::blob_present(&s.conn, &hash, Some(byte_len))? {
                return Ok(None);
            }
            if proof.scope == "local" {
                return Err(Error::conflict("local-only blob bytes unavailable"));
            }
            Ok(Some(proof))
        }).await?;
        let Some(proof) = missing else {
            return Ok(());
        };
        let mut probes = stream::iter(self.net.online_peer_ids())
            .map(|peer| {
                let proof = &proof;
                async move {
                    let _permit = self.attachment_probes.acquire().await.ok()?;
                    let (local, remote) = self.load_peer_sync_scopes(&peer, mgen).await.ok()?;
                    if !proof.readable_by(&local) || !proof.readable_by(&remote) {
                        return None;
                    }
                    let req = RpcReq::HasBlob {
                        proof: proof.clone(),
                    };
                    matches!(
                        self.rpc(&peer, mgen, &req, RPC_TIMEOUT_SHORT).await,
                        Ok((RpcResp::BlobAvailable, _))
                    )
                    .then_some(peer)
                }
            })
            .buffer_unordered(MAX_ATTACHMENT_PROBES);
        let mut holders = Vec::new();
        while let Some(reply) = probes.next().await {
            if let Some(peer) = reply {
                holders.push(peer);
            }
        }
        drop(probes);
        if holders.is_empty() {
            return Err(Error::conflict(
                "no online peer has the authorized blob source",
            ));
        }
        let total = proof.byte_len as usize;
        let units = (total + total.min(RPC_BODY_MAX * MAX_CHUNK_CONCURRENCY))
            .div_ceil(RPC_BYTE_UNIT)
            .max(1);
        let budget = self.acquire_staging_budget(units as u32, "blob").await?;
        let chunks = ordered_chunks(total, |offset, len| {
            let holders = &holders;
            let proof = &proof;
            async move {
                for peer in holders {
                    let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
                    if !proof.readable_by(&local) || !proof.readable_by(&remote) {
                        continue;
                    }
                    let req = RpcReq::GetBlobChunk {
                        proof: proof.clone(),
                        offset: offset as u64,
                        len: len as u32,
                    };
                    if let Ok((RpcResp::BlobChunk, bytes)) =
                        self.rpc(peer, mgen, &req, RPC_TIMEOUT_DATA).await
                        && bytes.len() == len
                    {
                        return Ok(bytes);
                    }
                }
                Err(Error::conflict("blob source unavailable during transfer"))
            }
        });
        let prepared = blobs::prepare_transfer(chunks, hash, proof.byte_len).await?;
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db
            .write(
                move |tx| {
                    let _budget = budget;
                    assert_membership_gen(tx, mgen)?;
                    if !proof.readable_by(&gov::self_effective_acl(tx, &ceiling)?.data) {
                        return Err(Error::forbidden("blob read scope revoked during transfer"));
                    }
                    proof.check_owner(tx, crate::media::LOCAL_PRINCIPAL)?;
                    blobs::store_prepared(tx, &prepared)?;
                    tx.staged.attachment_presence_changed = true;
                    Ok(())
                },
                |_, ()| Ok(()),
            )
            .await
    }

    pub async fn ensure_branch_blobs(&self, bid: BranchId) -> Result<()> {
        // Query and fetch bounded pages. A failed fetch leaves its reference pending for retry.
        const LIMIT: usize = 32;
        let mut after = (0i64, String::new());
        loop {
            let page = self.db.call(move |s| {
                let mut stmt = s.conn.prepare_cached(
                    "SELECT c.position,r.owner_id,r.slot,r.blob_hash FROM branch_context c JOIN blob_refs r
                     ON r.owner_kind='message_part' AND r.owner_id=c.message_id
                     WHERE c.branch_id=?1 AND (c.position,r.slot)>(?2,?3)
                     AND NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len)
                     ORDER BY c.position,r.slot LIMIT ?4",
                )?;
                Ok(stmt.query_map(params![bid,after.0,after.1,LIMIT as i64], |r| {
                    Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get(3)?))
                })?.collect::<rusqlite::Result<Vec<_>>>()?)
            }).await?;
            let n = page.len();
            let Some((position, _, slot, _)) = page.last() else {
                break;
            };
            after = (*position, slot.clone());
            for (_, owner, slot, hash) in page {
                self.ensure_blob_ref("message_part", &owner, &slot, hash)
                    .await?;
            }
            if n < LIMIT {
                break;
            }
        }
        Ok(())
    }
}
