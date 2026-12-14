use super::{
    MAX_CHUNK_BYTES,
    index::{Access, Scope},
};
use crate::{
    Error, Result, blobs,
    cluster::{gov, identity::assert_membership_gen},
    store::Db,
};
use mygo_trust::acl::DataScopes;
use mygo_types::id::BranchId;
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct BlobRequest {
    pub hash: [u8; 32],
    pub byte_len: i64,
}

impl BlobRequest {
    pub fn authorize(&self, holder: &DataScopes, reader: &DataScopes) -> Result<()> {
        if !Scope::Workspace.permits(reader, holder) {
            return Err(Error::forbidden(
                "blob transfer outside workspace permissions",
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

#[derive(Default)]
pub struct SeedScan(Option<[u8; 32]>);

impl SeedScan {
    pub fn has_more(&self) -> bool {
        self.0.is_some()
    }
    pub async fn next(self, db: &Db, mgen: i64) -> Result<Option<(Self, Vec<[u8; 32]>)>> {
        db.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            if !seed_enabled(&s.conn)?
                || !gov::self_effective_acl(&s.conn, &s.ceiling)?
                    .data
                    .sessions_read
            {
                return Ok(None);
            }
            const PAGE: usize = 4;
            let items = s
                .conn
                .prepare_cached(
                    "SELECT content_hash FROM blobs WHERE ready=0 AND ref_count>0
                AND content_hash>coalesce(?1,x'') ORDER BY content_hash LIMIT ?2",
                )?
                .query_map((self.0, PAGE as i64), |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = if items.len() == PAGE {
                items.last().copied()
            } else {
                None
            };
            Ok(Some((Self(next), items)))
        })
        .await
    }
}

pub struct MissingBlob {
    request: BlobRequest,
    mgen: i64,
    eager: bool,
}

impl MissingBlob {
    pub fn request(&self) -> BlobRequest {
        self.request
    }

    // Called under the per-hash lock, including after waiting for another transfer.
    pub async fn begin(db: &Db, hash: [u8; 32], mgen: i64, eager: bool) -> Result<Option<Self>> {
        db.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            let row: Option<(i64, bool)> = s
                .conn
                .prepare_cached(
                    "SELECT byte_len,ready FROM blobs WHERE content_hash=? AND ref_count>0",
                )?
                .query_row([hash], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            let Some((byte_len, false)) = row else {
                if row.is_none() && !eager {
                    return Err(Error::conflict("blob no longer referenced"));
                }
                return Ok(None);
            };
            if eager && !seed_enabled(&s.conn)? {
                return Ok(None);
            }
            if !gov::self_effective_acl(&s.conn, &s.ceiling)?
                .data
                .sessions_read
            {
                return Err(Error::forbidden("workspace read permission required"));
            }
            Ok(Some(Self {
                request: BlobRequest { hash, byte_len },
                mgen,
                eager,
            }))
        })
        .await
    }

    pub async fn commit(self, db: &Db, peer: String, bytes: blobs::PreparedBlob) -> Result<()> {
        let Self {
            request: BlobRequest { hash, byte_len },
            mgen,
            eager,
        } = self;
        if bytes.hash() != &hash || bytes.len() as i64 != byte_len {
            return Err(Error::bad("invalid transfer digest or length"));
        }
        db.write(
            move |tx| {
                Scope::Workspace.authorize(tx, &peer, mgen, tx.ceiling, Access::Pull)?;
                if eager && !seed_enabled(tx)? {
                    return Ok(());
                }
                let ready: Option<bool> = tx
                    .prepare_cached(
                        "SELECT ready FROM blobs WHERE content_hash=? AND byte_len=? AND ref_count>0",
                    )?
                    .query_row((hash, byte_len), |r| r.get(0))
                    .optional()?;
                match ready {
                    Some(false) => { blobs::store_prepared(tx, &bytes)?; }
                    None if !eager => return Err(Error::conflict("blob retired during transfer")),
                    _ => ()
                }
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await
    }
}

impl Db {
    pub async fn sync_blob_chunk(
        &self,
        peer: &str,
        mgen: i64,
        request: BlobRequest,
        range: Option<(u64, u32)>,
    ) -> Result<Option<Vec<u8>>> {
        let peer = peer.to_owned();
        self.call(move |s| {
            Scope::Workspace.authorize(&s.conn, &peer, mgen, &s.ceiling, Access::Serve)?;
            let BlobRequest { hash, byte_len } = request;
            blobs::require_ready(&s.conn, &hash, byte_len)?;
            let Some((offset, len)) = range else {
                return Ok(None);
            };
            if len == 0
                || len as usize > MAX_CHUNK_BYTES
                || offset
                    .checked_add(len as u64)
                    .is_none_or(|end| end > byte_len as u64)
            {
                return Err(Error::bad("invalid blob chunk range"));
            }
            Ok(Some(
                blobs::read_slice(&s.conn, &hash, offset as usize, len as usize)?.into(),
            ))
        })
        .await
    }

    // Reading the eligible inbox and message chain is only necessary while the
    // local missing index is nonempty. Yield between bounded history pages.
    pub async fn ensure_branch_blobs(&self, bid: BranchId) -> Result<()> {
        self.branch_media(bid, true).await.map(|_| ())
    }
    pub(crate) async fn branch_missing(&self, bid: BranchId) -> Result<bool> {
        self.branch_media(bid, false).await
    }
    async fn branch_media(&self, bid: BranchId, fetch: bool) -> Result<bool> {
        if !self.presence.has_null_attachments() {
            return Ok(false);
        }
        let Some(pending) = self
            .call(move |s| {
                if !blobs::has_missing_blobs(&s.conn)? {
                    return Ok(None);
                }
                crate::media::require_workspace_read(&s.conn, crate::principal::LOCAL_PRINCIPAL)?;
                Ok(Some(crate::store::eligible_ids(&s.conn, bid, &s.ceiling)?))
            })
            .await?
        else {
            return Ok(false);
        };
        for id in pending {
            let parts = self
                .call(move |s| {
                    if !crate::media::inbox_holds(&s.conn, id)? {
                        return Ok(vec![]);
                    }
                    let (kind, body): (String, serde_json::Value) = s
                        .conn
                        .prepare_cached("SELECT kind,payload_json FROM inbox WHERE id=?")?
                        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
                    crate::media::attachments(&kind, &body)
                })
                .await?;
            if !parts.is_empty() {
                for hash in self.missing_hashes(parts).await? {
                    if !fetch {
                        return Ok(true);
                    }
                    self.hydrate(hash).await?;
                }
            }
        }
        let mut after = 0i64;
        loop {
            let (next, missing) = self
                .call(move |s| {
                    if !blobs::has_missing_blobs(&s.conn)? {
                        return Ok((None, Vec::new()));
                    }
                    let mut stmt = s.conn.prepare_cached(
                        "SELECT c.position,m.kind,m.payload_json FROM branch_context c
                     JOIN messages m ON m.id=c.message_id
                     WHERE c.branch_id=? AND c.position>? ORDER BY c.position LIMIT 64",
                    )?;
                    let mut rows = stmt.query((bid, after))?;
                    let mut bytes = 0;
                    let mut missing = Vec::new();
                    for n in 1..=64 {
                        let Some(row) = rows.next()? else { break };
                        let raw = row.get_ref(2)?.as_str().map_err(rusqlite::Error::from)?;
                        bytes += raw.len();
                        // Skip decoding text-only bodies. An escaped JSON key can
                        // spell the field with Unicode escapes in a signed record.
                        if raw.contains("\"blob_hash\"") || raw.contains("\\u") {
                            let body = serde_json::from_str(raw)
                                .map_err(|_| Error::conflict("invalid stored message"))?;
                            let kind: String = row.get(1)?;
                            for (hash, len) in crate::media::attachments(&kind, &body)? {
                                if !blobs::blob_present(&s.conn, &hash, Some(len))? {
                                    missing.push(hash);
                                }
                            }
                        }
                        if n == 64 || bytes >= 512 * 1024 || missing.len() >= 32 {
                            return Ok((Some(row.get(0)?), missing));
                        }
                    }
                    Ok((None, missing))
                })
                .await?;
            for hash in missing {
                if !fetch {
                    return Ok(true);
                }
                self.hydrate(hash).await?;
            }
            let Some(position) = next else {
                return Ok(false);
            };
            after = position;
        }
    }
}
