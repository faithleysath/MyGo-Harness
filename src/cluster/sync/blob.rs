use crate::principal::{BlobOwnerKind, BlobScope};
use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};

use futures_util::{StreamExt, stream};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{
    MAX_ATTACHMENT_PROBES, MAX_CHUNK_CONCURRENCY, RPC_BODY_MAX, RPC_BYTE_UNIT, RPC_TIMEOUT_DATA,
    RPC_TIMEOUT_SHORT, RpcReq, RpcResp, Scope, SyncEngine, ordered_chunks,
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
    scope: BlobScope,
    byte_len: i64,
}

// Bind time, publication requirement, workspace/catalog visibility and whether to select only missing bytes.
// Each row binds one durable source to its actual owner. Local-only handles never enter this set.
const LIVE_REFS: &str = "SELECT r.* FROM blob_refs r WHERE r.expires_at IS NULL
    AND ((r.scope='workspace' AND ?3) OR (r.scope='catalog' AND ?4))
    AND (NOT ?5 OR NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len))
    AND (NOT ?2 OR EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope=r.scope AND d.item_key=CASE r.owner_kind
        WHEN 'revision' THEN json_array('entry_revisions',r.owner_id)
        WHEN 'ext_file' THEN json_array('extension_files',r.owner_id,r.slot)
        ELSE json_array('blob_refs',r.owner_kind,r.owner_id,r.slot) END))
    AND CASE r.owner_kind
      WHEN 'revision' THEN r.scope='workspace' AND r.slot='' AND EXISTS (
        SELECT 1 FROM entry_revisions v JOIN entries e ON e.id=v.entry_id WHERE v.id=r.owner_id
          AND e.kind='file' AND v.blob_hash=r.blob_hash AND v.byte_len=r.byte_len
          AND ((?2 AND EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('entries',e.id))) OR (NOT ?2 AND e.deleted=0)))
      WHEN 'ext_file' THEN r.scope='catalog' AND EXISTS (
        SELECT 1 FROM extension_files f JOIN extensions e ON e.id=f.ext_id
        WHERE f.ext_id=r.owner_id AND f.path=r.slot AND e.scope='cluster' AND e.deleted=0 AND f.deleted=0
          AND f.content_hash=r.blob_hash AND f.byte_len=r.byte_len)
      WHEN 'inbox_part' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM queued_media q WHERE q.inbox_id=r.owner_id AND q.slot=r.slot
          AND q.digest=lower(hex(r.blob_hash)) AND q.byte_len=r.byte_len AND q.mime_type=r.mime_type AND q.filename=r.filename
          AND (NOT ?2 OR (EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('inbox',q.inbox_id))
            AND EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('branches',q.branch_id)))))
      WHEN 'message_part' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM messages m WHERE m.id=r.owner_id AND (NOT ?2 OR EXISTS (
          SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('messages',m.id)))
        AND ((?2 AND EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('branches',m.branch_origin_id)))
          OR (NOT ?2 AND (EXISTS (SELECT 1 FROM branches b WHERE b.id=m.branch_origin_id AND b.deleted=0)
            OR EXISTS (SELECT 1 FROM branch_context c JOIN branches b ON b.id=c.branch_id WHERE c.message_id=m.id AND b.deleted=0))))
        AND EXISTS (SELECT 1 FROM json_each(m.payload_json, CASE m.kind
          WHEN 'merge_import' THEN CASE json_extract(m.payload_json,'$.kind')
            WHEN 'tool_result' THEN '$.payload.output' ELSE '$.payload.content' END
          WHEN 'tool_result' THEN '$.output' ELSE '$.content' END) p
          WHERE p.type='object' AND CAST(p.key AS TEXT)=r.slot AND p.value->>'$.type' IN ('image','audio','video','file')
            AND p.value->>'$.source.owner_kind'=r.owner_kind AND p.value->>'$.source.owner_id'=r.owner_id
            AND p.value->>'$.source.slot'=r.slot AND p.value->>'$.blob_hash'=lower(hex(r.blob_hash))
            AND p.value->>'$.byte_len'=r.byte_len AND p.value->>'$.mime_type'=r.mime_type
            AND p.value->>'$.filename'=r.filename))
      WHEN 'snapshot' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM snapshots s WHERE s.id=r.owner_id AND (NOT ?2 OR EXISTS (
          SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('snapshots',s.id)))
        AND ((r.slot='manifest' AND s.manifest_blob_hash=r.blob_hash) OR (r.slot GLOB 'entry:*' AND EXISTS (
          SELECT 1 FROM entry_revisions v WHERE v.id=substr(r.slot,7) AND v.blob_hash=r.blob_hash AND v.byte_len=r.byte_len))))
      WHEN 'plan' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM input_plans p WHERE p.id=r.owner_id AND (NOT ?2 OR EXISTS (
          SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('input_plans',p.id)))
        AND (p.state='committed' OR (p.state='staged' AND p.expires_at>?1))
        AND ((r.slot='segments' AND p.segments_blob_hash=r.blob_hash) OR
          (CAST(substr(r.slot,7) AS INTEGER)>=0 AND r.slot=printf('media:%d',CAST(substr(r.slot,7) AS INTEGER)))))
      ELSE 0 END";

const PENDING_REVISIONS: &str = "SELECT p.* FROM pending_revision_bytes p
    JOIN entry_revisions v ON v.id=p.revision_id AND v.blob_hash=p.blob_hash AND v.byte_len=p.byte_len
    JOIN entries e ON e.id=v.entry_id AND e.kind='file'
    WHERE ?3 AND ((NOT ?2 AND e.deleted=0) OR (?2 AND
        EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('entries',e.id)) AND
        EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('entry_revisions',v.id))))";

impl ScopedBlobRef {
    fn authorize(&self, holder: &gov::DataScopes, reader: &gov::DataScopes) -> Result<()> {
        let allowed = match self.scope.as_str() {
            "workspace" => Scope::Workspace.permits(reader, holder),
            "catalog" => Scope::Catalog.permits(reader, holder),
            _ => false,
        };
        if allowed {
            Ok(())
        } else {
            Err(Error::forbidden("blob transfer outside authorized scope"))
        }
    }

    fn check_caller(&self, conn: &Connection) -> Result<()> {
        match self.scope.as_str() {
            "workspace" => blobs::require_workspace_read(conn, crate::principal::LOCAL_PRINCIPAL),
            "catalog" => blobs::require_catalog_read(conn, crate::principal::LOCAL_PRINCIPAL),
            _ => Ok(()),
        }
    }

    fn check_owner(&self, conn: &Connection, published: bool) -> Result<()> {
        static SQL: LazyLock<String> = LazyLock::new(|| {
            format!(
                "SELECT 1 FROM ({LIVE_REFS}) WHERE owner_kind=?6 AND owner_id=?7 AND slot=?8
             AND blob_hash=?9 AND scope=?10 AND byte_len=?11"
            )
        });
        let found = conn.prepare_cached(&SQL)?.exists(params![
            crate::utc::now_ms(),
            published,
            true,
            true,
            false,
            self.source.owner_kind,
            self.source.owner_id,
            self.source.slot,
            self.hash,
            self.scope,
            self.byte_len,
        ])?;
        if !found {
            return Err(Error::forbidden(
                "blob source unavailable in the requested scope",
            ));
        }
        Ok(())
    }
}

fn seed_enabled(conn: &Connection) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT eager_seed AND cluster_id<>'' FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?)
}

type SourceKey = (String, String, String);
type SeedItem = (blobs::BlobSource, [u8; 32]);

struct SeedScan {
    revision: Option<String>,
    reference: Option<SourceKey>,
}

impl Default for SeedScan {
    fn default() -> Self {
        Self {
            revision: Some(String::new()),
            reference: Some(SourceKey::default()),
        }
    }
}

impl SeedScan {
    // Page the underlying keys even when every candidate is present, private or unavailable.
    // Advancing past failures lets another online writer satisfy later sources in this pass.
    fn page(&mut self, conn: &Connection, scopes: &gov::DataScopes) -> Result<Vec<SeedItem>> {
        const SCAN: usize = 64;
        const FETCH: usize = 2;
        let mut work = Vec::with_capacity(2 * FETCH);
        if let Some(after) = self.revision.take().filter(|_| scopes.sessions_read) {
            let mut stmt = conn.prepare_cached(
                "SELECT revision_id,blob_hash FROM pending_revision_bytes
                WHERE revision_id>?1 ORDER BY revision_id LIMIT ?2",
            )?;
            let mut rows = stmt.query(params![after, FETCH as i64])?;
            while let Some(r) = rows.next()? {
                let id: crate::id::RevisionId = r.get(0)?;
                work.push((blobs::BlobSource::revision(id), r.get(1)?));
                if work.len() == FETCH {
                    self.revision = Some(id.to_string());
                }
            }
        }
        if let Some(after) = self
            .reference
            .take()
            .filter(|_| scopes.sessions_read || scopes.catalog_read)
        {
            let mut stmt = conn.prepare_cached("SELECT r.owner_kind,r.owner_id,r.slot,r.blob_hash,
                r.expires_at IS NULL AND ((?4 AND r.scope='workspace') OR (?5 AND r.scope='catalog'))
                AND NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len)
                FROM blob_refs r WHERE (r.owner_kind,r.owner_id,r.slot)>(?1,?2,?3)
                ORDER BY r.owner_kind,r.owner_id,r.slot LIMIT ?6")?;
            let mut rows = stmt.query(params![
                after.0,
                after.1,
                after.2,
                scopes.sessions_read,
                scopes.catalog_read,
                SCAN as i64
            ])?;
            let mut pending = 0;
            for n in 1..=SCAN {
                let Some(r) = rows.next()? else { break };
                let missing: bool = r.get(4)?;
                if missing {
                    work.push((
                        blobs::BlobSource {
                            owner_kind: r.get(0)?,
                            owner_id: r.get(1)?,
                            slot: r.get(2)?,
                        },
                        r.get(3)?,
                    ));
                    pending += 1;
                }
                if n == SCAN || pending == FETCH {
                    self.reference = Some((r.get(0)?, r.get(1)?, r.get(2)?));
                    break;
                }
            }
        }
        Ok(work)
    }
}

impl SyncEngine {
    pub(in crate::cluster) fn missing_blob_counts(
        conn: &Connection,
        scopes: &gov::DataScopes,
    ) -> Result<(i64, i64)> {
        if !scopes.sessions_read && !scopes.catalog_read {
            return Ok((0, 0));
        }
        static SQL: LazyLock<String> = LazyLock::new(|| {
            format!(
                "SELECT count(*),coalesce(sum(byte_len),0) FROM (
               SELECT blob_hash,max(byte_len) AS byte_len FROM (
                 SELECT blob_hash,byte_len FROM ({PENDING_REVISIONS})
                 UNION ALL SELECT blob_hash,byte_len FROM ({LIVE_REFS})
               ) GROUP BY blob_hash)"
            )
        });
        Ok(conn.prepare_cached(&SQL)?.query_row(
            params![
                crate::utc::now_ms(),
                true,
                scopes.sessions_read,
                scopes.catalog_read,
                true
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    pub(in crate::cluster) fn wake_eager_seed(&self) {
        self.seed_changed.notify_one();
    }

    pub(super) async fn maintain_eager_seed(self: Arc<Self>, stopping: CancellationToken) {
        let mut scan = SeedScan::default();
        let mut generation = self.net.membership_gen();
        let mut delay = Duration::ZERO;
        loop {
            tokio::select! {
                _ = stopping.cancelled() => break,
                _ = self.seed_changed.notified() => scan = SeedScan::default(),
                _ = tokio::time::sleep(delay) => (),
            }
            delay = super::ANTI_ENTROPY_INTERVAL;
            let mgen = self.net.membership_gen();
            if generation != mgen {
                generation = mgen;
                scan = SeedScan::default();
            }
            if self.net.online_peer_ids().is_empty() {
                continue;
            }
            let mut page = std::mem::take(&mut scan);
            let ceiling = self.net.local_cap_ceiling().clone();
            let result = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, mgen)?;
                    if !seed_enabled(&s.conn)? {
                        return Ok(None);
                    }
                    let scopes = gov::self_effective_acl(&s.conn, &ceiling)?.data;
                    let items = page.page(&s.conn, &scopes)?;
                    Ok(Some((page, items)))
                })
                .await;
            let Ok(Some((page, items))) = result else {
                continue;
            };
            if page.revision.is_some() || page.reference.is_some() {
                scan = page;
                delay = Duration::from_millis(250);
            }
            let fetch = stream::iter(items).for_each_concurrent(2, |(source, hash)| {
                let transfer = self.fetch_missing(source, hash, mgen, true);
                async move {
                    let _ = tokio::time::timeout(Duration::from_secs(180), transfer).await;
                }
            });
            tokio::select! {
                _ = stopping.cancelled() => break,
                _ = self.seed_changed.notified() => {
                    scan = SeedScan::default();
                    delay = Duration::ZERO;
                }
                _ = fetch => (),
            }
        }
    }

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
                let (local, remote) = super::catalog_scopes(&s.conn, &peer, &ceiling)?;
                proof.authorize(&local, &remote)?;
                proof.check_owner(&s.conn, true)?;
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
        scope: BlobScope,
        hash: [u8; 32],
        byte_len: i64,
    ) -> Result<blobs::PreparedBlob> {
        let proof = ScopedBlobRef {
            source,
            scope,
            hash,
            byte_len,
        };
        // An empty file has no chunk requests. Its exact source still needs a grant from the writer.
        if byte_len == 0 && !self.probe_blob(peer, mgen, &proof).await {
            return Err(Error::forbidden("empty blob source unavailable"));
        }
        self.download_blob(peer, mgen, &proof).await
    }

    async fn download_blob(
        &self,
        peer: &str,
        mgen: i64,
        proof: &ScopedBlobRef,
    ) -> Result<blobs::PreparedBlob> {
        let total = usize::try_from(proof.byte_len)
            .ok()
            .filter(|n| *n <= blobs::MAX_BLOB_BYTES)
            .ok_or_else(|| Error::bad("invalid blob length"))?;
        let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
        proof.authorize(&remote, &local)?;
        let units = (total + total.min(RPC_BODY_MAX * MAX_CHUNK_CONCURRENCY))
            .div_ceil(RPC_BYTE_UNIT)
            .max(1);
        let _budget = self.acquire_staging_budget(units as u32, "blob").await?;
        let chunks = ordered_chunks(total, |offset, len| async move {
            let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
            proof.authorize(&remote, &local)?;
            let req = RpcReq::GetBlobChunk {
                proof: proof.clone(),
                offset: offset as u64,
                len: len as u32,
            };
            let (reply, bytes) = self.rpc(peer, mgen, &req, RPC_TIMEOUT_DATA).await?;
            if !matches!(reply, RpcResp::BlobChunk) {
                return Err(Error::bad("unexpected blob response"));
            }
            Ok(bytes)
        });
        let bytes = blobs::prepare_transfer(chunks, proof.hash, proof.byte_len).await?;
        let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
        proof.authorize(&remote, &local)?;
        Ok(bytes)
    }

    async fn probe_blob(&self, peer: &str, mgen: i64, proof: &ScopedBlobRef) -> bool {
        let Ok(_permit) = self.attachment_probes.acquire().await else {
            return false;
        };
        let Ok((local, remote)) = self.load_peer_sync_scopes(peer, mgen).await else {
            return false;
        };
        if proof.authorize(&remote, &local).is_err() {
            return false;
        }
        let req = RpcReq::HasBlob {
            proof: proof.clone(),
        };
        matches!(self.rpc(peer, mgen, &req, RPC_TIMEOUT_SHORT).await,
                 Ok((RpcResp::BlobAvailable, body)) if body.is_empty())
    }

    async fn fetch_from_holder(
        &self,
        proof: &ScopedBlobRef,
        mgen: i64,
        preferred: Option<&str>,
    ) -> Result<(String, blobs::PreparedBlob)> {
        let mut peers = self.net.online_peer_ids();
        if let Some(writer) = preferred {
            peers.sort_by_key(|p| p != writer);
        }
        // Finish each group of probes before downloading so slow transfers never hold probe slots.
        for group in peers.chunks(MAX_ATTACHMENT_PROBES) {
            let available = futures_util::future::join_all(
                group.iter().map(|peer| self.probe_blob(peer, mgen, proof)),
            )
            .await;
            for (peer, has_blob) in group.iter().zip(available) {
                if has_blob && let Ok(bytes) = self.download_blob(peer, mgen, proof).await {
                    return Ok((peer.clone(), bytes));
                }
            }
        }
        Err(Error::conflict(
            "no online writer supplied the authorized blob",
        ))
    }

    pub(crate) async fn hydrate_pending_revision(
        &self,
        rev: crate::id::RevisionId,
        principal: String,
    ) -> Result<()> {
        let hash = self.db.call(move |s| {
            blobs::require_workspace_read(&s.conn, &principal)?;
            Ok(s.conn.prepare_cached("SELECT p.blob_hash FROM pending_revision_bytes p
                JOIN entry_revisions v ON v.id=p.revision_id AND v.blob_hash=p.blob_hash AND v.byte_len=p.byte_len
                JOIN entries e ON e.id=v.entry_id AND e.kind='file' AND e.deleted=0 WHERE p.revision_id=?1")?
                .query_row([rev], |r| r.get::<_, [u8;32]>(0)).optional()?)
        }).await?;
        if let Some(hash) = hash {
            self.ensure_blob_ref(BlobOwnerKind::Revision, rev.as_str(), "", hash)
                .await?;
        }
        Ok(())
    }
    pub async fn ensure_blob_ref(
        &self,
        owner_kind: BlobOwnerKind,
        owner_id: &str,
        slot: &str,
        hash: [u8; 32],
    ) -> Result<()> {
        let source = blobs::BlobSource {
            owner_kind,
            owner_id: owner_id.into(),
            slot: slot.into(),
        };
        self.fetch_missing(source, hash, self.net.membership_gen(), false)
            .await
    }

    async fn fetch_missing(
        &self,
        source: blobs::BlobSource,
        hash: [u8; 32],
        mgen: i64,
        eager: bool,
    ) -> Result<()> {
        let lock = self
            .att_locks
            .get_or_insert_with(&hash, || tokio::sync::Mutex::new(()));
        let _guard = lock.lock().await;
        let missing = self.db.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            if eager && !seed_enabled(&s.conn)? { return Ok(None); }
            if source.owner_kind == BlobOwnerKind::Revision && source.slot.is_empty() {
                static SQL: LazyLock<String> = LazyLock::new(|| format!(
                    "SELECT source_node_id,byte_len FROM ({PENDING_REVISIONS}) WHERE revision_id=?4 AND blob_hash=?5"
                ));
                let pending = s.conn.prepare_cached(&SQL)?.query_row(
                    params![crate::utc::now_ms(), true, true, source.owner_id, hash],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                ).optional()?;
                if let Some((writer, byte_len)) = pending {
                    // A private CAS hit is not proof that a new revision owns those bytes.
                    let proof = ScopedBlobRef { source, scope: BlobScope::Workspace, hash, byte_len };
                    proof.check_caller(&s.conn)?;
                    return Ok(Some((proof, Some(writer))));
                }
            }
            let (scope, byte_len) = s.conn.prepare_cached(
                "SELECT scope,byte_len FROM blob_refs WHERE owner_kind=?1 AND owner_id=?2 AND slot=?3 AND blob_hash=?4
                 AND (expires_at IS NULL OR expires_at>?5)",
            )?.query_row(params![source.owner_kind, source.owner_id, source.slot, hash, crate::utc::now_ms()],
                          |r| Ok((r.get::<_, BlobScope>(0)?, r.get::<_, i64>(1)?))).optional()?
                .ok_or_else(|| Error::forbidden("blob source unavailable"))?;
            let present = blobs::blob_present(&s.conn, &hash, Some(byte_len))?;
            let proof = ScopedBlobRef { source, scope, hash, byte_len };
            proof.check_caller(&s.conn)?;
            if proof.scope != BlobScope::Local { proof.check_owner(&s.conn, eager || !present)?; }
            if present { return Ok(None); }
            if proof.scope == BlobScope::Local { return Err(Error::conflict("local-only blob bytes unavailable")); }
            Ok(Some((proof, None)))
        }).await?;
        let Some((proof, writer)) = missing else {
            return Ok(());
        };
        let (peer, bytes) = self
            .fetch_from_holder(&proof, mgen, writer.as_deref())
            .await?;
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.write(move |tx| {
            assert_membership_gen(tx, mgen)?;
            if eager && !seed_enabled(tx)? { return Ok(()); }
            let (local, remote) = super::catalog_scopes(tx, &peer, &ceiling)?;
            proof.authorize(&remote, &local)?;
            proof.check_caller(tx)?;
            if writer.is_some() {
                static SQL: LazyLock<String> = LazyLock::new(|| format!(
                    "SELECT mime_type,filename FROM ({PENDING_REVISIONS}) WHERE revision_id=?4 AND blob_hash=?5 AND byte_len=?6"
                ));
                let (mime_type, filename) = tx.prepare_cached(&SQL)?.query_row(
                    params![crate::utc::now_ms(), true, true, proof.source.owner_id, hash, proof.byte_len],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                ).optional()?.ok_or_else(|| Error::conflict("pending revision changed during transfer"))?;
                blobs::store_prepared(tx, &bytes)?;
                let keepalive = blobs::ResolvedBlobRef { hash, byte_len: proof.byte_len, mime_type, filename };
                blobs::put_ref(tx, BlobOwnerKind::Revision, &proof.source.owner_id, "", &keepalive, BlobScope::Workspace)?;
                tx.execute("DELETE FROM pending_revision_bytes WHERE revision_id=?1", [&proof.source.owner_id])?;
            } else {
                proof.check_owner(tx, true)?;
                blobs::store_prepared(tx, &bytes)?;
            }
            tx.staged.attachment_presence_changed = true;
            Ok(())
        }, |_, ()| Ok(())).await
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
                self.ensure_blob_ref(BlobOwnerKind::MessagePart, &owner, &slot, hash)
                    .await?;
            }
            if n < LIMIT {
                break;
            }
        }
        Ok(())
    }
}
