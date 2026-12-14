use ::http::StatusCode;
use bytes::Bytes;
use mygo_types::{MAX_BLOB_BYTES, ResolvedBlobRef};
use rusqlite::{Connection, OptionalExtension, blob::ZeroBlob, params};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::{Error, Result, store::DbTx};

const BLOCK_BYTES: usize = 64 * 1024;
const MAX_PREPARED_BYTES: usize = 3 * MAX_BLOB_BYTES;
static PREPARED_BYTES: Semaphore = Semaphore::const_new(MAX_PREPARED_BYTES);
static HASH_WORKERS: Semaphore = Semaphore::const_new(4);

pub fn hex_decode_32(hex: &str) -> Result<[u8; 32]> {
    mygo_base::hex_decode_32(hex)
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

pub(crate) fn prepare_small(bytes: Bytes) -> Result<PreparedBlob> {
    let len = bytes.len();
    if len > BLOCK_BYTES {
        return Err(Error::bad(
            "prepare large blobs before entering the database transaction",
        ));
    }
    prepare_on_worker(bytes)
}

/// Synchronous entry point for the bounded QuickJS worker pool, outside the DB and Tokio threads.
pub(crate) fn prepare_on_worker(bytes: Bytes) -> Result<PreparedBlob> {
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

pub async fn prepare_blocks(chunks: Vec<Bytes>) -> Result<PreparedBlob> {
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

mod transfer;
pub use transfer::prepare_transfer;

// Reserve before the file read. Cancellation must not release the staging or CPU
// budget while the blocking worker still owns the buffer.
struct TransferBudget {
    bytes: SemaphorePermit<'static>,
    _worker: SemaphorePermit<'static>,
}

impl TransferBudget {
    async fn reserve(total: usize) -> Result<Self> {
        let permit = budget(total)?;
        let worker = HASH_WORKERS
            .acquire()
            .await
            .map_err(|_| Error::internal("hash worker stopped"))?;
        Ok(Self {
            bytes: permit,
            _worker: worker,
        })
    }

    fn verify(self, bytes: Bytes, hash: [u8; 32]) -> Result<PreparedBlob> {
        let total = self.bytes.num_permits();
        if bytes.len() != total {
            return Err(Error::conflict("blob transfer incomplete"));
        }
        let blob = seal(vec![bytes], total, self.bytes);
        if blob.hash() != &hash {
            return Err(Error::bad("transferred bytes differ from declared digest"));
        }
        Ok(blob)
    }
}

async fn prepare_chunks(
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

pub(crate) fn store_prepared(tx: &mut DbTx<'_>, blob: &PreparedBlob) -> Result<[u8; 32]> {
    let conn = tx.conn;
    if conn.is_autocommit() {
        return Err(Error::internal(
            "storing a blob requires an owner transaction",
        ));
    }
    let existing: Option<(i64, i64, bool)> = conn
        .prepare_cached("SELECT rowid,byte_len,ready FROM blobs WHERE content_hash=?")?
        .query_row([blob.hash], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;
    if let Some((_, len, ready)) = existing {
        if len != blob.len as i64 {
            return Err(Error::conflict("blob length differs from its reference"));
        }
        if ready {
            return Ok(blob.hash);
        }
    }
    // Roll back a failed incremental write even when a caller handles the error inside its transaction.
    conn.execute_batch("SAVEPOINT install_blob")?;
    let installed = (|| -> Result<()> {
        let data = ZeroBlob(blob.len as u64);
        let rowid = if let Some((id, _, _)) = existing {
            conn.prepare_cached("UPDATE blobs SET data=?,ready=1 WHERE rowid=?")?
                .execute((data, id))?;
            id
        } else {
            conn.prepare_cached(
                "INSERT INTO blobs(content_hash,byte_len,data,ready,created_at) VALUES(?,?,?,1,?)",
            )?
            .insert(params![
                blob.hash,
                blob.len as i64,
                data,
                mygo_base::utc::now_ms()
            ])?
        };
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
    tx.staged.attachment_presence_changed |= existing.is_some();
    Ok(blob.hash)
}

pub(crate) fn lookup_blob_meta(conn: &Connection, hash: &[u8; 32]) -> Result<Option<(i64, usize)>> {
    let row = conn
        .prepare_cached(
            "SELECT rowid,byte_len,length(data) FROM blobs WHERE content_hash=?1 AND ready=1",
        )?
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

pub(crate) fn blob_present(
    conn: &Connection,
    hash: &[u8; 32],
    expected_len: Option<i64>,
) -> Result<bool> {
    match lookup_blob_meta(conn, hash)? {
        Some((_, len)) if expected_len.is_some_and(|n| n != len as i64) => {
            Err(Error::conflict("blob length differs from its reference"))
        }
        row => Ok(row.is_some()),
    }
}

pub(crate) fn require_ready(conn: &Connection, hash: &[u8; 32], len: i64) -> Result<()> {
    if !blob_present(conn, hash, Some(len))? {
        return Err(Error::conflict("blob bytes unavailable locally"));
    }
    Ok(())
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

pub(crate) fn read_slice(
    conn: &Connection,
    hash: &[u8; 32],
    offset: usize,
    n: usize,
) -> Result<Bytes> {
    let (rowid, len) = lookup_blob_meta(conn, hash)?
        .ok_or_else(|| Error::conflict("blob bytes unavailable locally"))?;
    read_at(conn, rowid, len, offset, n)
}

pub(crate) fn read_prefix(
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

pub(crate) fn read_exact_bounded(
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

/// The caller changes the business record and its holds in the same savepoint.
pub(crate) fn acquire(tx: &mut DbTx<'_>, hash: &[u8; 32], len: i64) -> Result<()> {
    acquire_count(tx, hash, len, 1)
}

pub(crate) fn acquire_count(
    tx: &mut DbTx<'_>,
    hash: &[u8; 32],
    len: i64,
    count: i64,
) -> Result<()> {
    if count <= 0 || !(0..=MAX_BLOB_BYTES as i64).contains(&len) {
        return Err(Error::bad("invalid blob length"));
    }
    let ready: Option<bool> = tx
        .prepare_cached(
            "INSERT INTO blobs(content_hash,byte_len,ref_count,created_at) VALUES(?,?,?,?)
         ON CONFLICT(content_hash) DO UPDATE SET ref_count=ref_count+excluded.ref_count
         WHERE byte_len=excluded.byte_len RETURNING ready",
        )?
        .query_row((hash, len, count, mygo_base::utc::now_ms()), |r| r.get(0))
        .optional()?;
    tx.staged.attachment_presence_changed |=
        !ready.ok_or_else(|| Error::conflict("blob references disagree on byte length"))?;
    Ok(())
}

pub(crate) fn release(tx: &Connection, hash: &[u8; 32], len: i64, count: i64) -> Result<()> {
    if tx.is_autocommit()
        || count <= 0
        || tx
            .prepare_cached(
                "UPDATE blobs SET ref_count=ref_count-?1
        WHERE content_hash=?2 AND byte_len=?3 AND ref_count>=?1",
            )?
            .execute((count, hash, len))?
            != 1
    {
        return Err(Error::conflict(
            "blob reference underflow or length mismatch",
        ));
    }
    Ok(())
}

pub(crate) fn stage(
    tx: &mut DbTx<'_>,
    kind: &str,
    id: &str,
    slot: &str,
    b: &ResolvedBlobRef,
    creator: &str,
    expires: i64,
) -> Result<()> {
    tx.prepare_cached("INSERT INTO blob_staging(kind,id,slot,blob_hash,byte_len,mime_type,filename,created_by,expires_at)
        VALUES(?,?,?,?,?,?,?,?,?)")?.execute(params![kind,id,slot,b.hash,b.byte_len,b.mime_type,b.filename,creator,expires])?;
    acquire(tx, &b.hash, b.byte_len)
}

pub(crate) fn unstage(tx: &DbTx<'_>, kind: &str, id: &str, creator: &str) -> Result<usize> {
    let mut stmt=tx.prepare_cached("DELETE FROM blob_staging WHERE kind=? AND id=? AND created_by=? RETURNING blob_hash,byte_len")?;
    release_leases(tx, stmt.query((kind, id, creator))?)
}

fn release_leases(tx: &DbTx<'_>, mut rows: rusqlite::Rows<'_>) -> Result<usize> {
    let mut n = 0;
    while let Some(r) = rows.next()? {
        release(tx, &r.get(0)?, r.get(1)?, 1)?;
        n += 1;
    }
    Ok(n)
}

pub(crate) fn has_missing_blobs(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM blobs WHERE ready=0 AND ref_count>0)")?
        .query_row([], |row| row.get(0))
}

/// Scan the orphan index in bounded pages. Rowid breaks creation-time ties.
pub(crate) fn gc_batch(
    tx: &mut DbTx<'_>,
    cutoff: i64,
    cursor: (i64, i64),
    limit: usize,
) -> Result<(usize, Option<(i64, i64)>)> {
    let limit = limit.clamp(1, 64);
    let expired = release_leases(tx,tx.prepare_cached("DELETE FROM blob_staging WHERE rowid IN (
        SELECT rowid FROM blob_staging WHERE expires_at<=? ORDER BY expires_at LIMIT ?) RETURNING blob_hash,byte_len")?
        .query((mygo_base::utc::now_ms(),limit as i64))?)?;
    let candidates = tx.prepare_cached("SELECT created_at,rowid,CASE WHEN ready THEN byte_len ELSE 0 END FROM blobs
        WHERE ref_count=0 AND (created_at,rowid)>(?1,?2) AND created_at<=?3 ORDER BY created_at,rowid LIMIT ?4")?
        .query_map(params![cursor.0,cursor.1,cutoff,limit as i64], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut removed = expired;
    let mut released = 0;
    let mut after = cursor;
    let mut delete = tx.prepare_cached("DELETE FROM blobs WHERE rowid=?1 AND ref_count=0")?;
    for &(created_at, rowid, len) in &candidates {
        // An individual large object is atomic. Give the next batch its own SQLite job.
        if released > 0 && released + len > 8 * 1024 * 1024 {
            return Ok((removed, Some(after)));
        }
        removed += delete.execute([rowid])?;
        released += len;
        after = (created_at, rowid);
    }
    Ok((removed, (candidates.len() == limit).then_some(after)))
}
