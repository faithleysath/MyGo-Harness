use super::{index::Scope, mcp_state::catalog_scopes, state::MAX_CHUNK_BYTES};
use crate::{
    Error, Result, blobs,
    cluster::{gov, identity::assert_membership_gen},
    id::{BranchId, RevisionId},
    principal::{BlobOwnerKind, BlobScope},
    store::Db,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ScopedBlobRef {
    pub(super) source: blobs::BlobSource,
    pub(super) hash: [u8; 32],
    pub(super) scope: BlobScope,
    pub(super) byte_len: i64,
}

use crate::cluster::records::{LIVE_REFS, PENDING_REVISIONS};

impl ScopedBlobRef {
    pub(super) fn authorize(
        &self,
        holder: &gov::DataScopes,
        reader: &gov::DataScopes,
    ) -> Result<()> {
        let allowed = match self.scope.as_str() {
            "workspace" => Scope::Workspace.permits(reader, holder),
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
            _ => Ok(()),
        }
    }

    fn check_owner(&self, conn: &Connection, published: bool) -> Result<()> {
        static SQL: LazyLock<String> = LazyLock::new(|| {
            format!(
                "SELECT 1 FROM ({LIVE_REFS}) WHERE owner_kind=?5 AND owner_id=?6 AND slot=?7
             AND blob_hash=?8 AND scope=?9 AND byte_len=?10"
            )
        });
        let found = conn.prepare_cached(&SQL)?.exists(params![
            crate::utc::now_ms(),
            published,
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

pub(super) struct SeedScan {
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
        if let Some(after) = self.reference.take().filter(|_| scopes.sessions_read) {
            let mut stmt = conn.prepare_cached("SELECT r.owner_kind,r.owner_id,r.slot,r.blob_hash,
                r.expires_at IS NULL AND r.scope='workspace'
                AND NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len)
                FROM blob_refs r WHERE (r.owner_kind,r.owner_id,r.slot)>(?1,?2,?3)
                ORDER BY r.owner_kind,r.owner_id,r.slot LIMIT ?4")?;
            let mut rows = stmt.query(params![after.0, after.1, after.2, SCAN as i64])?;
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

impl SeedScan {
    pub(super) fn has_more(&self) -> bool {
        self.revision.is_some() || self.reference.is_some()
    }
    pub(super) async fn next(
        mut self,
        db: &Db,
        mgen: i64,
    ) -> Result<Option<(Self, Vec<SeedItem>)>> {
        db.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            if !seed_enabled(&s.conn)? {
                return Ok(None);
            }
            let scopes = gov::self_effective_acl(&s.conn, &s.ceiling)?.data;
            let items = self.page(&s.conn, &scopes)?;
            Ok(Some((self, items)))
        })
        .await
    }
}

// Bind the source, generation and seed mode across the network transfer.
pub(super) struct MissingBlob {
    proof: ScopedBlobRef,
    writer: Option<String>,
    mgen: i64,
    eager: bool,
}

impl MissingBlob {
    pub(super) fn source(&self) -> (&ScopedBlobRef, Option<&str>) {
        (&self.proof, self.writer.as_deref())
    }

    pub(super) async fn begin(
        db: &Db,
        source: blobs::BlobSource,
        hash: [u8; 32],
        mgen: i64,
        eager: bool,
    ) -> Result<Option<Self>> {
        db.call(move |s| {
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
                    return Ok(Some(Self { proof, writer: Some(writer), mgen, eager }));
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
            Ok(Some(Self { proof, writer: None, mgen, eager }))
        }).await
    }
    pub(super) async fn commit(
        self,
        db: &Db,
        peer: String,
        bytes: blobs::PreparedBlob,
    ) -> Result<()> {
        let Self {
            proof,
            writer,
            mgen,
            eager,
        } = self;
        let hash = proof.hash;
        db.write(move |tx| {
            assert_membership_gen(tx, mgen)?;
            if eager && !seed_enabled(tx)? { return Ok(()); }
            let (local, remote) = catalog_scopes(tx, &peer, tx.ceiling)?;
            proof.authorize(&remote, &local)?;
            proof.check_caller(tx)?;
            if bytes.hash() != &hash || bytes.len() as i64 != proof.byte_len {
                return Err(Error::bad("blob transfer differs from its source"));
            }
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
}

pub(super) const BRANCH_BLOB_PAGE: usize = 32;
impl Db {
    // Membership, both ACLs, the exact reference and the bytes share one SQLite job.
    pub(super) async fn sync_blob_chunk(
        &self,
        peer: &str,
        mgen: i64,
        proof: ScopedBlobRef,
        range: Option<(u64, u32)>,
    ) -> Result<Option<Vec<u8>>> {
        let peer = peer.to_owned();
        self.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            let (local, remote) = catalog_scopes(&s.conn, &peer, &s.ceiling)?;
            proof.authorize(&local, &remote)?;
            proof.check_owner(&s.conn, true)?;
            if !blobs::blob_present(&s.conn, &proof.hash, Some(proof.byte_len))? {
                return Err(Error::conflict("blob source bytes unavailable"));
            }
            let Some((offset, len)) = range else {
                return Ok(None);
            };
            let len = len as usize;
            if len == 0
                || len > MAX_CHUNK_BYTES
                || offset
                    .checked_add(len as u64)
                    .is_none_or(|end| end > proof.byte_len as u64)
            {
                return Err(Error::bad("invalid blob chunk range"));
            }
            let bytes = blobs::read_slice(&s.conn, &proof.hash, offset as usize, len)?;
            Ok(Some(bytes.into()))
        })
        .await
    }
    pub(super) async fn pending_revision_hash(
        &self,
        rev: RevisionId,
        principal: String,
    ) -> Result<Option<[u8; 32]>> {
        self.call(move |s| {
            blobs::require_workspace_read(&s.conn, &principal)?;
            Ok(s.conn.prepare_cached("SELECT p.blob_hash FROM pending_revision_bytes p
                JOIN entry_revisions v ON v.id=p.revision_id AND v.blob_hash=p.blob_hash AND v.byte_len=p.byte_len
                JOIN entries e ON e.id=v.entry_id AND e.kind='file' AND e.deleted=0 WHERE p.revision_id=?1")?
                .query_row([rev], |r| r.get::<_, [u8;32]>(0)).optional()?)
        }).await
    }
    pub(super) async fn missing_branch_blobs(
        &self,
        bid: BranchId,
        after: (i64, String),
    ) -> Result<Vec<(i64, String, String, [u8; 32])>> {
        self.call(move |s| {
            let mut stmt = s.conn.prepare_cached(
                "SELECT c.position,r.owner_id,r.slot,r.blob_hash FROM branch_context c JOIN blob_refs r
                 ON r.owner_kind='message_part' AND r.owner_id=c.message_id
                 WHERE c.branch_id=?1 AND (c.position,r.slot)>(?2,?3)
                 AND NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len)
                 ORDER BY c.position,r.slot LIMIT ?4",
            )?;
            Ok(stmt.query_map(params![bid, after.0, after.1, BRANCH_BLOB_PAGE as i64], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }
}
