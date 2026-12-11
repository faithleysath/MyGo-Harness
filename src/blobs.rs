use crate::principal::{BlobOwnerKind, BlobScope};
use axum::body::Bytes;
use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, blob::ZeroBlob, params};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::{
    Error, Result,
    cluster::gov,
    id::{InboxId, MessageId, RevisionId, UploadId},
    store::DbTx,
};

pub const MAX_BLOB_BYTES: usize = 50 * 1024 * 1024;
const BLOCK_BYTES: usize = 64 * 1024;
const MAX_PREPARED_BYTES: usize = 3 * MAX_BLOB_BYTES;
static PREPARED_BYTES: Semaphore = Semaphore::const_new(MAX_PREPARED_BYTES);
static HASH_WORKERS: Semaphore = Semaphore::const_new(4);

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn hex_decode_32(hex: &str) -> Result<[u8; 32]> {
    blake3::Hash::from_hex(hex)
        .map(|h| *h.as_bytes())
        .map_err(|_| Error::bad("expected a 64-character BLAKE3 hex digest"))
}

/// The only input accepted by the CAS writer. Hash and length describe these immutable bytes.
pub struct PreparedBlob {
    hash: [u8; 32],
    chunks: Vec<Bytes>,
    len: usize,
    _budget: SemaphorePermit<'static>,
}

impl PreparedBlob {
    pub fn hash(&self) -> &[u8; 32] {
        &self.hash
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn prefix(&self, max: usize) -> Bytes {
        let want = max.min(self.len);
        if let Some(first) = self.chunks.first()
            && first.len() >= want
        {
            return first.slice(..want);
        }
        let mut bytes = Vec::with_capacity(want);
        for chunk in &self.chunks {
            let n = (want - bytes.len()).min(chunk.len());
            bytes.extend_from_slice(&chunk[..n]);
            if bytes.len() == want {
                break;
            }
        }
        bytes.into()
    }
}

fn budget(len: usize) -> Result<SemaphorePermit<'static>> {
    if len > MAX_BLOB_BYTES {
        return Err(Error::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "blob exceeds 50 MiB".into(),
        ));
    }
    PREPARED_BYTES.try_acquire_many(len as u32).map_err(|_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "blob staging capacity exhausted".into(),
        )
    })
}

fn seal(chunks: Vec<Bytes>, len: usize, budget: SemaphorePermit<'static>) -> PreparedBlob {
    let mut hasher = blake3::Hasher::new();
    for chunk in &chunks {
        hasher.update(chunk);
    }
    PreparedBlob {
        hash: *hasher.finalize().as_bytes(),
        chunks,
        len,
        _budget: budget,
    }
}

pub fn prepare_small(bytes: Bytes) -> Result<PreparedBlob> {
    let len = bytes.len();
    if len > BLOCK_BYTES {
        return Err(Error::bad(
            "prepare large blobs before entering the database transaction",
        ));
    }
    prepare_on_worker(bytes)
}

/// Synchronous entry point for the bounded QuickJS worker pool, outside the DB and Tokio threads.
pub fn prepare_on_worker(bytes: Bytes) -> Result<PreparedBlob> {
    let len = bytes.len();
    let budget = budget(len)?;
    Ok(seal(vec![bytes], len, budget))
}

pub async fn prepare(bytes: Bytes) -> Result<PreparedBlob> {
    if bytes.len() <= BLOCK_BYTES {
        return prepare_small(bytes);
    }
    prepare_blocks(vec![bytes]).await
}

pub(crate) async fn prepare_blocks(chunks: Vec<Bytes>) -> Result<PreparedBlob> {
    // Also bound descriptor memory when a remote producer supplies fragmented data.
    if chunks.len() > MAX_BLOB_BYTES.div_ceil(BLOCK_BYTES) + 1 {
        return Err(Error::bad("too many blob fragments"));
    }
    let len = chunks
        .iter()
        .try_fold(0usize, |n, c| n.checked_add(c.len()))
        .ok_or_else(|| Error::bad("blob length overflow"))?;
    let budget = budget(len)?;
    if len <= BLOCK_BYTES {
        return Ok(seal(chunks, len, budget));
    }
    let worker = HASH_WORKERS
        .acquire()
        .await
        .map_err(|_| Error::internal("hash workers closed"))?;
    tokio::task::spawn_blocking(move || {
        let _worker = worker;
        seal(chunks, len, budget)
    })
    .await
    .map_err(|e| Error::internal(format!("blob preparation failed: {e}")))
}

/// Hold large transfers outside the heap until all scoped chunks arrive. The private
/// temporary file disappears on cancellation, digest mismatch, or successful sealing.
pub(crate) async fn prepare_transfer(
    stream: impl futures_util::Stream<Item = Result<Vec<u8>>>,
    hash: [u8; 32],
    len: i64,
) -> Result<PreparedBlob> {
    use futures_util::{StreamExt, TryStreamExt};
    use std::io::{Read, Seek};
    use tokio::io::AsyncWriteExt;
    let total = usize::try_from(len)
        .ok()
        .filter(|n| *n <= MAX_BLOB_BYTES)
        .ok_or_else(|| Error::bad("invalid blob transfer size"))?;
    if total <= 2 * 1024 * 1024 {
        return prepare_chunks(stream.map_ok(Bytes::from).try_collect().await?, hash, len).await;
    }
    let file = tokio::task::spawn_blocking(tempfile::tempfile)
        .await
        .map_err(|e| Error::internal(e.to_string()))??;
    let mut file = tokio::fs::File::from_std(file);
    let mut count = 0;
    tokio::pin!(stream);
    while let Some(piece) = stream.next().await {
        let piece = piece?;
        if piece.len() > total - count {
            return Err(Error::bad("blob exceeds declared length"));
        }
        file.write_all(&piece).await?;
        count += piece.len();
    }
    if count != total {
        return Err(Error::conflict("blob transfer incomplete"));
    }
    file.flush().await?;
    let mut file = file.into_std().await;
    let permit = budget(total)?;
    let worker = HASH_WORKERS
        .acquire()
        .await
        .map_err(|_| Error::internal("hash worker stopped"))?;
    tokio::task::spawn_blocking(move || {
        let _worker = worker;
        file.rewind()?;
        let mut bytes = vec![0; total];
        file.read_exact(&mut bytes)?;
        let blob = seal(vec![Bytes::from(bytes)], total, permit);
        if blob.hash() != &hash {
            return Err(Error::bad("transferred bytes differ from declared digest"));
        }
        Ok(blob)
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))?
}

pub async fn prepare_chunks(
    chunks: Vec<Bytes>,
    expected_hash: [u8; 32],
    expected_len: i64,
) -> Result<PreparedBlob> {
    let blob = prepare_blocks(chunks).await?;
    if expected_len != blob.len as i64 || expected_hash != blob.hash {
        return Err(Error::bad(
            "blob length or BLAKE3 digest differs from its reference",
        ));
    }
    Ok(blob)
}

pub fn store_prepared(conn: &Connection, blob: &PreparedBlob) -> Result<[u8; 32]> {
    if conn.is_autocommit() {
        return Err(Error::internal(
            "storing a blob requires an owner transaction",
        ));
    }
    if blob_present(conn, &blob.hash, Some(blob.len as i64))? {
        return Ok(blob.hash);
    }
    // Roll back a failed incremental write even when a caller handles the error inside its transaction.
    conn.execute_batch("SAVEPOINT install_blob")?;
    let installed = (|| -> Result<()> {
        let rowid = conn
            .prepare_cached(
                "INSERT INTO blobs(content_hash,byte_len,data,created_at) VALUES(?1,?2,?3,?4)",
            )?
            .insert(params![
                &blob.hash,
                blob.len as i64,
                ZeroBlob(blob.len as u64),
                crate::utc::now_ms()
            ])?;
        if !blob.is_empty() {
            let mut out = conn.blob_open(rusqlite::MAIN_DB, "blobs", "data", rowid, false)?;
            let mut offset = 0;
            for chunk in &blob.chunks {
                for block in chunk.chunks(BLOCK_BYTES) {
                    out.write_at(block, offset)?;
                    offset += block.len();
                }
            }
            out.close()?;
        }
        conn.execute_batch("RELEASE install_blob")?;
        Ok(())
    })();
    if let Err(err) = installed {
        conn.execute_batch("ROLLBACK TO install_blob; RELEASE install_blob")?;
        return Err(err);
    }
    Ok(blob.hash)
}

pub fn lookup_blob_meta(conn: &Connection, hash: &[u8; 32]) -> Result<Option<(i64, usize)>> {
    let row = conn
        .prepare_cached("SELECT rowid,byte_len,length(data) FROM blobs WHERE content_hash=?1")?
        .query_row([hash], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .optional()?;
    match row {
        Some((id, len, actual)) if len == actual && (0..=MAX_BLOB_BYTES as i64).contains(&len) => {
            Ok(Some((id, len as usize)))
        }
        Some(_) => Err(Error::conflict("invalid physical blob length")),
        None => Ok(None),
    }
}

pub fn blob_present(conn: &Connection, hash: &[u8; 32], expected_len: Option<i64>) -> Result<bool> {
    match lookup_blob_meta(conn, hash)? {
        Some((_, len)) if expected_len.is_some_and(|n| n != len as i64) => {
            Err(Error::conflict("blob length differs from its reference"))
        }
        row => Ok(row.is_some()),
    }
}

fn read_at(conn: &Connection, rowid: i64, len: usize, offset: usize, n: usize) -> Result<Bytes> {
    if offset > len || n > len - offset {
        return Err(Error::bad("blob read out of range"));
    }
    if n == 0 {
        return Ok(Bytes::new());
    }
    let blob = conn.blob_open(rusqlite::MAIN_DB, "blobs", "data", rowid, true)?;
    let mut bytes = vec![0; n];
    blob.read_at_exact(&mut bytes, offset)?;
    Ok(bytes.into())
}

pub fn read_slice(conn: &Connection, hash: &[u8; 32], offset: usize, n: usize) -> Result<Bytes> {
    let (rowid, len) = lookup_blob_meta(conn, hash)?
        .ok_or_else(|| Error::conflict("blob bytes unavailable locally"))?;
    read_at(conn, rowid, len, offset, n)
}

pub fn read_prefix(
    conn: &Connection,
    hash: &[u8; 32],
    max_bytes: usize,
) -> Result<Option<(Bytes, bool)>> {
    let Some((rowid, len)) = lookup_blob_meta(conn, hash)? else {
        return Ok(None);
    };
    Ok(Some((
        read_at(conn, rowid, len, 0, len.min(max_bytes))?,
        len > max_bytes,
    )))
}

pub fn read_exact_bounded(
    conn: &Connection,
    hash: &[u8; 32],
    max_bytes: usize,
) -> Result<Option<Bytes>> {
    let Some((rowid, len)) = lookup_blob_meta(conn, hash)? else {
        return Ok(None);
    };
    if len > max_bytes {
        return Err(Error::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "blob exceeds read budget".into(),
        ));
    }
    Ok(Some(read_at(conn, rowid, len, 0, len)?))
}

/// Public handles identify a particular owner and slot. A digest is never a source handle.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BlobSource {
    pub owner_kind: BlobOwnerKind,
    pub owner_id: String,
    pub slot: String,
}

impl BlobSource {
    pub fn revision(id: RevisionId) -> Self {
        Self {
            owner_kind: BlobOwnerKind::Revision,
            owner_id: id.to_string(),
            slot: String::new(),
        }
    }
    pub fn message_part(id: MessageId, index: usize) -> Self {
        Self {
            owner_kind: BlobOwnerKind::MessagePart,
            owner_id: id.to_string(),
            slot: index.to_string(),
        }
    }
    pub fn upload(id: UploadId) -> Self {
        Self {
            owner_kind: BlobOwnerKind::TempUpload,
            owner_id: id.to_string(),
            slot: String::new(),
        }
    }
    pub(crate) fn inbox_part(id: InboxId, index: usize) -> Self {
        Self {
            owner_kind: BlobOwnerKind::InboxPart,
            owner_id: id.to_string(),
            slot: index.to_string(),
        }
    }
    fn part_index(&self) -> Result<usize> {
        self.slot
            .parse::<usize>()
            .ok()
            .filter(|n| n.to_string() == self.slot)
            .ok_or_else(|| Error::bad("invalid part index"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ResolvedBlobRef {
    pub hash: [u8; 32],
    pub byte_len: i64,
    pub mime_type: String,
    pub filename: String,
}

fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ResolvedBlobRef> {
    Ok(ResolvedBlobRef {
        hash: row.get(0)?,
        byte_len: row.get(1)?,
        mime_type: row.get(2)?,
        filename: row.get(3)?,
    })
}

pub fn lookup_ref(
    conn: &Connection,
    kind: BlobOwnerKind,
    owner: &str,
    slot: &str,
) -> Result<Option<ResolvedBlobRef>> {
    Ok(conn
        .prepare_cached(
            "SELECT blob_hash,byte_len,mime_type,filename FROM blob_refs
        WHERE owner_kind=?1 AND owner_id=?2 AND slot=?3 AND byte_len BETWEEN 0 AND ?4
        AND length(CAST(mime_type AS BLOB))<=255 AND length(CAST(filename AS BLOB))<=255",
        )?
        .query_row((kind, owner, slot, MAX_BLOB_BYTES as i64), from_row)
        .optional()?)
}

/// The QUIC capability guard checks the runtime ceiling before creating a peer principal.
/// Re-read durable governance for both endpoints inside the same database job as every grant/read.
fn peer_scopes(
    conn: &Connection,
    principal: &str,
    permits: fn(&gov::DataScopes) -> bool,
) -> Result<()> {
    if principal.is_empty() || principal.len() > 1024 || principal.chars().any(char::is_control) {
        return Err(Error::forbidden("invalid caller principal"));
    }
    let delegated = crate::delegation::current().ok();
    if delegated
        .as_ref()
        .is_some_and(|ctx| !permits(&ctx.data_scopes))
    {
        return Err(Error::forbidden("blob outside delegated scope"));
    }
    let origin = delegated.as_ref().and_then(|ctx| match &ctx.origin {
        crate::delegation::OriginPrincipal::RemoteNode { node_id } => Some(node_id.as_str()),
        _ => None,
    });
    let Some(peer) = origin.or_else(|| {
        principal
            .strip_prefix("peer:")
            .map(|p| p.split('/').next().unwrap_or_default())
    }) else {
        return Ok(());
    };
    let local = conn
        .prepare_cached("SELECT node_id FROM local_node WHERE id=1 AND cluster_id<>''")?
        .query_row([], |r| r.get::<_, String>(0))
        .optional()?;
    let Some(local) = local else {
        return Err(Error::forbidden("peer has no active cluster membership"));
    };
    if local == peer {
        return Err(Error::forbidden("invalid remote caller"));
    }
    for id in [peer, &local] {
        if !gov::load_gov_node(conn, id)?
            .is_some_and(|node| node.is_active() && permits(&node.acl.data))
        {
            return Err(Error::forbidden(
                "media operation outside peer session permissions",
            ));
        }
    }
    Ok(())
}

pub(crate) fn require_catalog_read(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |acl| acl.catalog_read)
}

pub(crate) fn require_workspace_read(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |acl| acl.sessions_read)
}

pub(crate) fn require_workspace_write(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |acl| acl.sessions_write)
}

pub(crate) fn require_active_caller(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |_| true)
}

/// Resolve only public owner handles. Private uploads additionally require the initiating principal.
pub fn resolve_source(
    conn: &Connection,
    source: &BlobSource,
    principal: &str,
) -> Result<ResolvedBlobRef> {
    match source.owner_kind {
        BlobOwnerKind::MessagePart | BlobOwnerKind::Revision => {
            require_workspace_read(conn, principal)?
        }
        BlobOwnerKind::TempUpload => require_active_caller(conn, principal)?,
        _ => (),
    }
    let allowed = match source.owner_kind {
        BlobOwnerKind::Revision if source.slot.is_empty() => {
            let id = source.owner_id.parse::<RevisionId>().map_err(Error::bad)?;
            conn.prepare_cached(
                "SELECT 1 FROM entry_revisions v JOIN entries e ON e.id=v.entry_id
                JOIN blob_refs r ON r.owner_kind='revision' AND r.owner_id=v.id AND r.slot=''
                WHERE v.id=?1 AND e.kind='file' AND e.deleted=0 AND r.scope='workspace'
                AND r.expires_at IS NULL AND r.blob_hash=v.blob_hash AND r.byte_len=v.byte_len",
            )?
            .exists([id])?
        }
        BlobOwnerKind::MessagePart => {
            let id = source.owner_id.parse::<MessageId>().map_err(Error::bad)?;
            source.part_index()?;
            conn.prepare_cached("SELECT 1 FROM blob_refs r JOIN messages m ON m.id=r.owner_id
                WHERE r.owner_kind='message_part' AND r.owner_id=?1 AND r.slot=?2 AND r.scope='workspace' AND r.expires_at IS NULL
                AND (EXISTS(SELECT 1 FROM branches b WHERE b.id=m.branch_origin_id AND b.deleted=0)
                     OR EXISTS(SELECT 1 FROM branch_context c JOIN branches b ON b.id=c.branch_id
                               WHERE c.message_id=m.id AND b.deleted=0))")?.exists((id, &source.slot))?
        }
        BlobOwnerKind::TempUpload if source.slot.is_empty() => {
            let id = source.owner_id.parse::<UploadId>().map_err(Error::bad)?;
            conn.prepare_cached("SELECT 1 FROM blob_refs WHERE owner_kind='temp_upload' AND owner_id=?1
                AND slot='' AND scope='local' AND created_by=?2 AND created_by<>'' AND expires_at>?3")?
                .exists((id, principal, crate::utc::now_ms()))?
        }
        BlobOwnerKind::InboxPart
        | BlobOwnerKind::InFlight
        | BlobOwnerKind::Plan
        | BlobOwnerKind::Snapshot
        | BlobOwnerKind::ExtFile => {
            return Err(Error::forbidden("this owner is not a public media source"));
        }
        _ => {
            return Err(Error::bad(
                "expected an upload, message part or file revision source",
            ));
        }
    };
    if allowed && let Some(r) = lookup_ref(conn, source.owner_kind, &source.owner_id, &source.slot)?
    {
        return Ok(r);
    }
    Err(Error::not_found("media source not available"))
}

pub fn put_ref(
    tx: &mut DbTx<'_>,
    kind: BlobOwnerKind,
    owner: &str,
    slot: &str,
    blob: &ResolvedBlobRef,
    scope: BlobScope,
) -> Result<()> {
    if !matches!(
        (kind, scope),
        (
            BlobOwnerKind::Revision
                | BlobOwnerKind::MessagePart
                | BlobOwnerKind::InboxPart
                | BlobOwnerKind::Snapshot
                | BlobOwnerKind::Plan,
            BlobScope::Workspace
        ) | (
            BlobOwnerKind::ExtFile,
            BlobScope::Catalog | BlobScope::Local
        )
    ) {
        return Err(Error::bad("invalid durable blob owner or scope"));
    }
    insert_ref(tx, kind, owner, slot, blob, scope, None, "", None)
}

#[allow(
    clippy::too_many_arguments,
    reason = "matches the immutable blob_refs row, including temporary ownership"
)]
pub(crate) fn insert_ref(
    tx: &mut DbTx<'_>,
    kind: BlobOwnerKind,
    owner: &str,
    slot: &str,
    blob: &ResolvedBlobRef,
    scope: BlobScope,
    expires: Option<i64>,
    creator: &str,
    source_created_at: Option<i64>,
) -> Result<()> {
    if !(0..=MAX_BLOB_BYTES as i64).contains(&blob.byte_len)
        || blob.filename.len() > 255
        || blob.filename.chars().any(char::is_control)
        || blob.mime_type.len() > 255
    {
        return Err(Error::bad("invalid blob reference metadata"));
    }
    crate::mime_types::any_concrete_mime(&blob.mime_type)?;
    let present = blob_present(tx, &blob.hash, Some(blob.byte_len))?;
    if !present {
        let known = tx
            .prepare_cached("SELECT byte_len FROM blob_refs WHERE blob_hash=?1 LIMIT 1")?
            .query_row([&blob.hash], |row| row.get::<_, i64>(0))
            .optional()?;
        if known.is_some_and(|len| len != blob.byte_len) {
            return Err(Error::conflict("blob references disagree on byte length"));
        }
    }
    let changed = tx.prepare_cached("INSERT INTO blob_refs(owner_kind,owner_id,slot,blob_hash,byte_len,mime_type,filename,scope,expires_at,created_by,created_at)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) ON CONFLICT(owner_kind,owner_id,slot) DO NOTHING")?
        .execute(params![kind, owner, slot, &blob.hash, blob.byte_len, &blob.mime_type, &blob.filename, scope, expires, creator, source_created_at.unwrap_or_else(crate::utc::now_ms)])?;
    if changed == 0 && !tx.prepare_cached("SELECT 1 FROM blob_refs WHERE owner_kind=?1 AND owner_id=?2 AND slot=?3 AND blob_hash=?4
        AND byte_len=?5 AND mime_type=?6 AND filename=?7 AND scope=?8 AND expires_at IS ?9 AND created_by=?10 AND (?11 IS NULL OR created_at=?11)")?
        .exists(params![kind,owner,slot,&blob.hash,blob.byte_len,&blob.mime_type,&blob.filename,scope,expires,creator,source_created_at])? {
        return Err(Error::conflict("blob reference slot is already bound"));
    }
    if changed != 0 && scope == BlobScope::Workspace && kind != BlobOwnerKind::Revision {
        tx.stage_graph();
    }
    tx.staged.attachment_presence_changed |= !present && changed != 0;
    Ok(())
}

pub fn has_missing_blobs(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM pending_revision_bytes) OR EXISTS(SELECT 1 FROM missing_blob_refs WHERE expires_at IS NULL) OR EXISTS(SELECT 1 FROM missing_blob_refs WHERE expires_at>?1)")?
        .query_row([crate::utc::now_ms()], |row| row.get(0))
}

/// Advance through a bounded page, including live blobs, so a long prefix of retained history
/// cannot starve later orphans or monopolize the SQLite worker. Rowid breaks creation-time ties.
pub(crate) fn gc_batch(
    tx: &mut DbTx<'_>,
    cutoff: i64,
    cursor: (i64, i64),
    limit: usize,
) -> Result<(usize, Option<(i64, i64)>)> {
    let limit = limit.clamp(1, 64);
    let expired = tx.prepare_cached("DELETE FROM blob_refs WHERE (owner_kind,owner_id,slot) IN (
        SELECT owner_kind,owner_id,slot FROM blob_refs WHERE expires_at IS NOT NULL AND expires_at<=?1
        AND owner_kind IN ('temp_upload','in_flight') ORDER BY expires_at LIMIT ?2)")?
        .execute(params![crate::utc::now_ms(), limit as i64])?;
    let candidates = tx.prepare_cached("SELECT b.created_at,b.rowid,b.byte_len,NOT EXISTS(SELECT 1 FROM blob_refs r WHERE r.blob_hash=b.content_hash)
        FROM blobs b WHERE (b.created_at,b.rowid)>(?1,?2) AND b.created_at<=?3 ORDER BY b.created_at,b.rowid LIMIT ?4")?
        .query_map(params![cursor.0,cursor.1,cutoff,limit as i64], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?,r.get::<_,bool>(3)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut removed = expired;
    let mut released = 0;
    let mut after = cursor;
    let mut delete = tx.prepare_cached("DELETE FROM blobs WHERE rowid=?1")?;
    for &(created_at, rowid, len, orphan) in &candidates {
        if orphan {
            // An individual large object is atomic. Give the next batch its own SQLite job.
            if released > 0 && released + len > 8 * 1024 * 1024 {
                return Ok((removed, Some(after)));
            }
            removed += delete.execute([rowid])?;
            released += len;
        }
        after = (created_at, rowid);
    }
    Ok((removed, (candidates.len() == limit).then_some(after)))
}
