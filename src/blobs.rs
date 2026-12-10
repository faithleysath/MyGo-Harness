use std::collections::HashSet;

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderValue, StatusCode, header},
    response::Response,
    routing::get,
};
use futures_util::Stream;
use rusqlite::{Connection, OptionalExtension, blob::ZeroBlob, params};
use serde_json::Value;

use crate::{App, Error, Result, store::DbTx};

pub const MAX_BLOB_BYTES: usize = 50 * 1024 * 1024;
const STREAM_FRAME: usize = 192 * 1024;
const STREAM_READ: usize = STREAM_FRAME * 8;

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
    let clean = hex.trim().strip_prefix("blake3_").unwrap_or(hex.trim());
    let b = clean.as_bytes();
    if b.len() != 64 {
        return Err(Error::bad("invalid 32-byte hex content_hash"));
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = (b[i * 2] as char)
            .to_digit(16)
            .ok_or_else(|| Error::bad("invalid hex character"))?;
        let lo = (b[i * 2 + 1] as char)
            .to_digit(16)
            .ok_or_else(|| Error::bad("invalid hex character"))?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Ok(out)
}

pub fn blob_present(conn: &Connection, hash: &[u8; 32], expected_len: Option<i64>) -> Result<bool> {
    let row: Option<i64> = conn
        .prepare_cached("SELECT byte_len FROM blobs WHERE content_hash=?1")?
        .query_row([hash.as_slice()], |r| r.get(0))
        .optional()?;
    match (row, expected_len) {
        (Some(actual), Some(exp)) if actual != exp => Err(Error::conflict(
            "blob content_hash has conflicting byte lengths",
        )),
        (Some(_), _) => Ok(true),
        (None, _) => Ok(false),
    }
}

pub fn store_bytes(conn: &Connection, bytes: &[u8]) -> Result<[u8; 32]> {
    if bytes.len() > MAX_BLOB_BYTES {
        return Err(Error::bad(format!(
            "blob exceeds max size ({MAX_BLOB_BYTES} bytes)"
        )));
    }
    let hash = *blake3::hash(bytes).as_bytes();
    store_blob_with_hash(conn, &hash, bytes.len() as i64, |blob| {
        if !bytes.is_empty() {
            blob.write_at(bytes, 0)?;
        }
        Ok(())
    })?;
    Ok(hash)
}

pub fn store_blob_with_hash(
    conn: &Connection,
    hash: &[u8; 32],
    len: i64,
    write: impl FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<()>,
) -> Result<usize> {
    if len < 0 || len as usize > MAX_BLOB_BYTES {
        return Err(Error::bad("invalid blob byte length"));
    }
    if !blob_present(conn, hash, Some(len))? {
        let now = crate::utc::now_ms();
        if len == 0 {
            conn.prepare_cached(
                "INSERT INTO blobs(content_hash, byte_len, data, created_at) VALUES(?1, 0, X'', ?2)",
            )?
            .execute(params![hash.as_slice(), now])?;
        } else {
            let rowid = conn
                .prepare_cached(
                    "INSERT INTO blobs(content_hash, byte_len, data, created_at) VALUES(?1, ?2, ?3, ?4)",
                )?
                .insert(params![hash.as_slice(), len, ZeroBlob(len as u64), now])?;
            let mut blob = conn.blob_open(rusqlite::MAIN_DB, "blobs", "data", rowid, false)?;
            write(&mut blob)?;
            blob.close()?;
        }
    }
    mark_local_present_for_hash(conn, hash)
}

/// Marks all referencing metadata tables as `local_present = 1` once a hash lands in `blobs`.
pub fn mark_local_present_for_hash(conn: &Connection, hash: &[u8; 32]) -> Result<usize> {
    let mut updated = 0usize;
    updated += conn
        .prepare_cached(
            "UPDATE attachments SET local_present=1 WHERE content_hash=?1 AND local_present=0",
        )?
        .execute([hash.as_slice()])?;
    updated += conn
        .prepare_cached(
            "UPDATE vfs_entries SET local_present=1 WHERE content_hash=?1 AND local_present=0",
        )?
        .execute([hash.as_slice()])?;
    updated += conn
        .prepare_cached(
            "UPDATE extension_files SET local_present=1 WHERE content_hash=?1 AND local_present=0",
        )?
        .execute([hash.as_slice()])?;
    Ok(updated)
}

pub fn read_bytes(conn: &Connection, hash: &[u8; 32]) -> Result<Option<Vec<u8>>> {
    let row: Option<(i64, i64)> = conn
        .prepare_cached("SELECT rowid, byte_len FROM blobs WHERE content_hash=?1")?
        .query_row([hash.as_slice()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((rowid, byte_len)) = row else {
        return Ok(None);
    };
    if byte_len == 0 {
        return Ok(Some(Vec::new()));
    }
    let blob = conn.blob_open(rusqlite::MAIN_DB, "blobs", "data", rowid, true)?;
    let mut out = vec![0u8; byte_len as usize];
    blob.read_at_exact(&mut out, 0)?;
    Ok(Some(out))
}

pub fn lookup_blob_meta(conn: &Connection, hash: &[u8; 32]) -> Result<Option<(i64, usize)>> {
    let row: Option<(i64, i64)> = conn
        .prepare_cached("SELECT rowid, byte_len FROM blobs WHERE content_hash=?1")?
        .query_row([hash.as_slice()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    Ok(row.map(|(rowid, len)| (rowid, len.max(0) as usize)))
}

pub fn read_slice(conn: &Connection, hash: &[u8; 32], offset: usize, n: usize) -> Result<Bytes> {
    let Some((rowid, total)) = lookup_blob_meta(conn, hash)? else {
        return Err(Error::not_found("blob bytes unavailable locally"));
    };
    if n == 0 {
        return Ok(Bytes::new());
    }
    if offset.saturating_add(n) > total {
        return Err(Error::bad("blob read out of range"));
    }
    let blob = conn.blob_open(rusqlite::MAIN_DB, "blobs", "data", rowid, true)?;
    let mut bytes = vec![0u8; n];
    blob.read_at_exact(&mut bytes, offset)?;
    Ok(bytes.into())
}

pub fn has_missing_blobs(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM attachments WHERE local_present = 0)
             OR EXISTS(SELECT 1 FROM vfs_entries WHERE deleted = 0 AND entry_type = 'file' AND local_present = 0)
             OR EXISTS(SELECT 1 FROM extension_files WHERE deleted = 0 AND local_present = 0)",
    )?
    .query_row([], |r| r.get(0))
}

/// Collects all content hashes actively referenced anywhere in the database, then sweeps
/// unreferenced blobs older than `cutoff_ms`.
pub fn gc_orphan_blobs(tx: &mut DbTx<'_>, cutoff_ms: i64, limit: usize) -> Result<usize> {
    if limit == 0 {
        return Ok(0);
    }
    let mut live: HashSet<[u8; 32]> = HashSet::new();

    for sql in [
        "SELECT DISTINCT content_hash FROM attachments",
        "SELECT DISTINCT content_hash FROM vfs_entries WHERE deleted=0 AND content_hash IS NOT NULL",
        "SELECT DISTINCT blob_hash FROM blocks WHERE deleted=0 AND blob_hash IS NOT NULL",
        "SELECT DISTINCT content_hash FROM extension_files WHERE deleted=0",
    ] {
        let mut stmt = tx.prepare_cached(sql)?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let v: Vec<u8> = r.get(0)?;
            if let Ok(h) = <[u8; 32]>::try_from(v) {
                live.insert(h);
            }
        }
    }

    // Include all blob hashes referenced by VFS snapshot manifests
    {
        let mut stmt = tx.prepare_cached("SELECT manifest_json FROM vfs_snapshots")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let raw: String = r.get(0)?;
            if let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(&raw) {
                for entry in arr {
                    if let Some(hex) = entry.get("content_hash").and_then(Value::as_str)
                        && let Ok(h) = hex_decode_32(hex)
                    {
                        live.insert(h);
                    }
                }
            }
        }
    }

    // Include any blob hashes embedded in frozen context_pointers snapshots, block props,
    // or direct blob_hash references in items/commits payloads.
    for sql in [
        "SELECT snapshot_payload FROM context_pointers",
        "SELECT props_json FROM blocks WHERE deleted=0 AND props_json LIKE '%\"%'",
        "SELECT payload FROM items WHERE payload LIKE '%blob_hash%' OR payload LIKE '%blob://%' OR payload LIKE '%content_hash%' OR payload LIKE '%blobHash%'",
        "SELECT payload FROM commits WHERE payload IS NOT NULL AND (payload LIKE '%blob_hash%' OR payload LIKE '%blob://%' OR payload LIKE '%content_hash%' OR payload LIKE '%blobHash%')",
    ] {
        let mut stmt = tx.prepare_cached(sql)?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let raw: String = r.get(0)?;
            collect_hex_hashes_from_text(&raw, &mut live);
        }
    }

    // Stream candidate rows without an arbitrary pre-filter LIMIT so live blobs never starve GC.
    let candidates: Vec<[u8; 32]> = {
        let mut stmt = tx.prepare_cached(
            "SELECT content_hash FROM blobs WHERE created_at <= ?1 ORDER BY created_at ASC",
        )?;
        let mut rows = stmt.query(params![cutoff_ms])?;
        let mut list = Vec::new();
        while let Some(r) = rows.next()? {
            let v: Vec<u8> = r.get(0)?;
            if let Ok(h) = <[u8; 32]>::try_from(v)
                && !live.contains(&h)
            {
                list.push(h);
                if list.len() >= limit {
                    break;
                }
            }
        }
        list
    };

    if candidates.is_empty() {
        return Ok(0);
    }
    let mut del = tx.prepare_cached("DELETE FROM blobs WHERE content_hash=?1")?;
    let mut deleted = 0usize;
    for h in candidates {
        deleted += del.execute([h.as_slice()])?;
    }
    Ok(deleted)
}

fn collect_hex_hashes_from_text(raw: &str, out: &mut HashSet<[u8; 32]>) {
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i + 64 <= bytes.len() {
        if bytes[i].is_ascii_hexdigit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                i += 1;
            }
            if i - start == 64
                && let Ok(h) = hex_decode_32(&raw[start..i])
            {
                out.insert(h);
            }
        } else {
            i += 1;
        }
    }
}

fn stream_blob_chunks(hash: [u8; 32], total_len: usize, db: crate::store::Db) -> impl Stream<Item = Result<Bytes>> {
    futures_util::stream::unfold(
        (true, db, 0usize, Bytes::new()),
        move |(mut active, db, mut offset, mut buf)| async move {
            loop {
                if !buf.is_empty() {
                    let out = buf.split_to(STREAM_FRAME.min(buf.len()));
                    return Some((Ok(out), (active, db, offset, buf)));
                }
                if !active || offset >= total_len {
                    return None;
                }
                let cur_offset = offset;
                let want = STREAM_READ.min(total_len - cur_offset);
                offset += want;
                match db.call(move |s| read_slice(&s.conn, &hash, cur_offset, want)).await {
                    Ok(bytes) => buf = bytes,
                    Err(e) => {
                        active = false;
                        return Some((Err(e), (active, db, offset, buf)));
                    }
                }
            }
        },
    )
}

pub fn routes() -> Router<App> {
    Router::new().route("/blobs/{hash}", get(http_get_blob))
}

#[derive(serde::Deserialize, Default)]
struct BlobQuery {
    #[serde(default)]
    mime: Option<String>,
    #[serde(default)]
    filename: Option<String>,
    #[serde(default)]
    download: bool,
}

pub fn stream_blob_http_response(
    db: crate::store::Db,
    hash: [u8; 32],
    total_len: usize,
    mime_str: &str,
    cache_control: &'static str,
    download_filename: Option<&str>,
) -> Response {
    let mut res = Response::new(Body::from_stream(stream_blob_chunks(hash, total_len, db)));
    *res.status_mut() = StatusCode::OK;
    if let Ok(v) = HeaderValue::from_str(mime_str) {
        res.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if let Ok(v) = HeaderValue::from_str(&total_len.to_string()) {
        res.headers_mut().insert(header::CONTENT_LENGTH, v);
    }
    res.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static(cache_control));
    if let Some(name) = download_filename {
        let disp = if !name.trim().is_empty() {
            let safe = name.replace(['"', '\r', '\n', '\\'], "_");
            format!("attachment; filename=\"{safe}\"")
        } else {
            "attachment".to_owned()
        };
        if let Ok(v) = HeaderValue::from_str(&disp) {
            res.headers_mut().insert(header::CONTENT_DISPOSITION, v);
        }
    }
    res
}

async fn http_get_blob(
    State(app): State<App>,
    Path(raw_hash): Path<String>,
    crate::Query(q): crate::Query<BlobQuery>,
) -> Result<Response> {
    let hash = hex_decode_32(&raw_hash)?;
    app.cluster.ensure_blob_data(hash, None).await?;
    let (total_len, fallback_mime) = app
        .db
        .call(move |s| {
            let Some((_, len)) = lookup_blob_meta(&s.conn, &hash)? else {
                return Err(Error::not_found("blob not found"));
            };
            let mime: Option<String> = s
                .conn
                .prepare_cached(
                    "SELECT mime_type FROM attachments WHERE content_hash=?1
                     UNION ALL SELECT mime_type FROM vfs_entries WHERE content_hash=?1 AND deleted=0
                     LIMIT 1",
                )?
                .query_row([hash.as_slice()], |r| r.get(0))
                .optional()?;
            Ok((len, mime))
        })
        .await?;

    let mime_str = q
        .mime
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or(fallback_mime.as_deref())
        .unwrap_or("application/octet-stream");
    let dl = if q.download {
        Some(q.filename.as_deref().unwrap_or(""))
    } else {
        None
    };
    Ok(stream_blob_http_response(
        app.db,
        hash,
        total_len,
        mime_str,
        "private, max-age=31536000, immutable",
        dl,
    ))
}
