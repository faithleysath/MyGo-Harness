use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::Path,
};

use axum::{
    Router,
    body::Body,
    extract::{DefaultBodyLimit, Path as AxumPath, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    App, Error, Json, Query, Result, cluster::ledger::next_catalog_rev, id::CanvasNodeId,
    store::DbTx,
};

pub const MAX_VFS_FILE_BYTES: usize = 16 * 1024 * 1024;
const MAX_VFS_PATH_LEN: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VfsEntryInfo {
    pub path: String,
    pub name: String,
    pub entry_type: String,
    pub mime_type: String,
    pub content_hash: Option<String>,
    pub byte_len: i64,
    pub rev: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SkillSummary {
    pub name: String,
    pub description: String,
    pub path: String,
    pub rev: i64,
    pub content_hash: String,
    pub updated_at: i64,
    pub files: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct VfsSyncBackReport {
    pub written: usize,
    pub deleted: usize,
    pub skipped: usize,
}

pub fn normalize_path(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok("/".into());
    }
    if trimmed.contains('\0') || trimmed.contains('\\') {
        return Err(Error::bad("invalid VFS path character"));
    }
    if trimmed.len() > MAX_VFS_PATH_LEN {
        return Err(Error::bad("VFS path exceeds 1024 bytes"));
    }
    let mut parts: Vec<&str> = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(Error::bad("VFS path cannot contain '..'"));
        }
        if seg.len() > 255 {
            return Err(Error::bad("VFS path segment exceeds 255 bytes"));
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        Ok("/".into())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

pub fn base_name(path: &str) -> String {
    if path == "/" {
        return "/".into();
    }
    path.rsplit('/').next().unwrap_or(path).to_owned()
}

pub fn parent_path(path: &str) -> Option<String> {
    if path == "/" {
        return None;
    }
    match path.rfind('/') {
        Some(0) => Some("/".into()),
        Some(idx) => Some(path[..idx].to_owned()),
        None => None,
    }
}

pub fn guess_mime(path: &str) -> &'static str {
    let ext = path
        .rsplit('.')
        .next()
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    match ext.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" | "cjs" => "application/javascript; charset=utf-8",
        "ts" | "tsx" => "text/typescript; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "md" | "markdown" => "text/markdown; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "pdf" => "application/pdf",
        "txt" | "py" | "sh" | "rs" | "toml" | "yaml" | "yml" | "csv" | "xml" | "sql" => {
            "text/plain; charset=utf-8"
        }
        _ => "application/octet-stream",
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn hex_decode_32(hex: &str) -> Result<[u8; 32]> {
    let b = hex.as_bytes();
    if b.len() != 64 {
        return Err(Error::bad("invalid 32-byte hex hash"));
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

fn entry_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<VfsEntryInfo> {
    let path: String = r.get(0)?;
    let hash_bytes: Option<Vec<u8>> = r.get(3)?;
    Ok(VfsEntryInfo {
        name: base_name(&path),
        path,
        entry_type: r.get(1)?,
        mime_type: r.get(2)?,
        content_hash: hash_bytes.map(|b| hex_encode(&b)),
        byte_len: r.get(4)?,
        rev: r.get(5)?,
        updated_at: r.get(6)?,
    })
}

/// If `path` is under `/artifacts/<cnd_id>/...`, returns that `CanvasNodeId`.
pub fn artifact_node_id_for_path(path: &str) -> Option<CanvasNodeId> {
    let rest = path.strip_prefix("/artifacts/")?;
    let seg = rest.split('/').next()?;
    seg.parse::<CanvasNodeId>().ok()
}

/// Ensures all intermediate parent directories for `path` exist as active `'dir'` entries.
pub fn ensure_parent_dirs(tx: &mut DbTx<'_>, path: &str) -> Result<()> {
    let mut cur = parent_path(path);
    let mut missing = Vec::new();
    while let Some(dir) = cur {
        if dir == "/" {
            break;
        }
        let existing: Option<(String, bool)> = tx
            .prepare_cached("SELECT entry_type, deleted FROM vfs_entries WHERE path=?1")?
            .query_row([&dir], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? != 0)))
            .optional()?;
        match existing {
            Some((ref t, false)) if t == "dir" => break,
            Some((ref t, false)) => {
                return Err(Error::conflict(format!(
                    "parent path {dir} exists as {t}, not directory"
                )));
            }
            _ => {
                missing.push(dir.clone());
                cur = parent_path(&dir);
            }
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    missing.reverse();
    let now = crate::utc::now_ms();
    for dir in missing {
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "INSERT INTO vfs_entries(
                path, entry_type, mime_type, content_hash, byte_len, rev, updated_at, deleted, hlc_ts, sync_rev
             ) VALUES(?1, 'dir', 'inode/directory', NULL, 0, 1, ?2, 0, ?3, ?4)
             ON CONFLICT(path) DO UPDATE SET
                entry_type='dir', mime_type='inode/directory', content_hash=NULL, byte_len=0,
                rev=vfs_entries.rev+1, updated_at=?2, deleted=0, hlc_ts=?3, sync_rev=?4",
        )?
        .execute(params![&dir, now, &ts, srev])?;
        tx.stage_catalog();
    }
    Ok(())
}

pub fn mkdir(tx: &mut DbTx<'_>, raw_path: &str) -> Result<VfsEntryInfo> {
    let path = normalize_path(raw_path)?;
    if path == "/" {
        return Ok(VfsEntryInfo {
            path: "/".into(),
            name: "/".into(),
            entry_type: "dir".into(),
            mime_type: "inode/directory".into(),
            content_hash: None,
            byte_len: 0,
            rev: 1,
            updated_at: crate::utc::now_ms(),
        });
    }
    ensure_parent_dirs(tx, &path)?;
    if let Some((etype, deleted)) = tx
        .prepare_cached("SELECT entry_type, deleted FROM vfs_entries WHERE path=?1")?
        .query_row([&path], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
        })
        .optional()?
        && !deleted
        && etype != "dir"
    {
        return Err(Error::conflict(format!(
            "path {path} already exists as file"
        )));
    }
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO vfs_entries(
            path, entry_type, mime_type, content_hash, byte_len, rev, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1, 'dir', 'inode/directory', NULL, 0, 1, ?2, 0, ?3, ?4)
         ON CONFLICT(path) DO UPDATE SET
            entry_type='dir', mime_type='inode/directory', content_hash=NULL, byte_len=0,
            rev=CASE WHEN vfs_entries.deleted=1 THEN vfs_entries.rev+1 ELSE vfs_entries.rev END,
            updated_at=?2, deleted=0, hlc_ts=?3, sync_rev=?4",
    )?
    .execute(params![&path, now, &ts, srev])?;
    tx.stage_catalog();
    stat(tx.conn, &path)?.ok_or_else(|| Error::internal("failed to stat created dir"))
}

pub fn write_file(
    tx: &mut DbTx<'_>,
    raw_path: &str,
    bytes: &[u8],
    mime_override: Option<&str>,
) -> Result<VfsEntryInfo> {
    let path = normalize_path(raw_path)?;
    if path == "/" {
        return Err(Error::bad("cannot write file at root '/'"));
    }
    if bytes.len() > MAX_VFS_FILE_BYTES {
        return Err(Error::bad(format!(
            "VFS file exceeds limit ({} bytes max)",
            MAX_VFS_FILE_BYTES
        )));
    }
    ensure_parent_dirs(tx, &path)?;
    if let Some((etype, deleted)) = tx
        .prepare_cached("SELECT entry_type, deleted FROM vfs_entries WHERE path=?1")?
        .query_row([&path], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
        })
        .optional()?
        && !deleted
        && etype == "dir"
    {
        return Err(Error::conflict(format!("path {path} is a directory")));
    }

    let hash = blake3::hash(bytes);
    let hash_bytes = hash.as_bytes();
    let byte_len = bytes.len() as i64;
    let mime = mime_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| guess_mime(&path));

    tx.prepare_cached(
        "INSERT INTO vfs_blobs(content_hash, byte_len, data)
         VALUES(?1, ?2, ?3) ON CONFLICT(content_hash) DO NOTHING",
    )?
    .execute(params![hash_bytes.as_slice(), byte_len, bytes])?;

    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO vfs_entries(
            path, entry_type, mime_type, content_hash, byte_len, rev, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1, 'file', ?2, ?3, ?4, 1, ?5, 0, ?6, ?7)
         ON CONFLICT(path) DO UPDATE SET
            entry_type='file', mime_type=?2, content_hash=?3, byte_len=?4,
            rev=vfs_entries.rev+1, updated_at=?5, deleted=0, hlc_ts=?6, sync_rev=?7",
    )?
    .execute(params![&path, mime, hash_bytes.as_slice(), byte_len, now, &ts, srev])?;

    // If this file belongs to a live Artifact node, bump its rev so canvas preview & LLM observations notice.
    if let Some(nid) = artifact_node_id_for_path(&path) {
        let nts = tx.tick_hlc()?;
        let nsrev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_nodes
             SET rev=rev+1, updated_at=?2, data_ts=?3, sync_rev=?4
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![nid, now, &nts, nsrev])?;
    }
    tx.stage_catalog();
    stat(tx.conn, &path)?.ok_or_else(|| Error::internal("failed to stat written file"))
}

pub fn stat(conn: &Connection, raw_path: &str) -> Result<Option<VfsEntryInfo>> {
    let path = normalize_path(raw_path)?;
    if path == "/" {
        return Ok(Some(VfsEntryInfo {
            path: "/".into(),
            name: "/".into(),
            entry_type: "dir".into(),
            mime_type: "inode/directory".into(),
            content_hash: None,
            byte_len: 0,
            rev: 1,
            updated_at: 0,
        }));
    }
    Ok(conn
        .prepare_cached(
            "SELECT path, entry_type, mime_type, content_hash, byte_len, rev, updated_at
             FROM vfs_entries WHERE path=?1 AND deleted=0",
        )?
        .query_row([&path], entry_from_row)
        .optional()?)
}

pub fn read_file(conn: &Connection, raw_path: &str) -> Result<(VfsEntryInfo, Vec<u8>)> {
    let path = normalize_path(raw_path)?;
    let info = stat(conn, &path)?
        .ok_or_else(|| Error::not_found(format!("VFS file not found: {path}")))?;
    if info.entry_type != "file" {
        return Err(Error::bad(format!("VFS path is a directory: {path}")));
    }
    let hash_hex = info
        .content_hash
        .as_deref()
        .ok_or_else(|| Error::internal("missing content_hash on VFS file"))?;
    let hash = hex_decode_32(hash_hex)?;
    let data: Vec<u8> = conn
        .prepare_cached("SELECT data FROM vfs_blobs WHERE content_hash=?1")?
        .query_row([hash.as_slice()], |r| r.get(0))
        .optional()?
        .ok_or_else(|| Error::not_found(format!("missing VFS blob for {path}")))?;
    Ok((info, data))
}

pub fn read_blob_by_hash(conn: &Connection, hash_bytes: &[u8]) -> Result<Option<Vec<u8>>> {
    Ok(conn
        .prepare_cached("SELECT data FROM vfs_blobs WHERE content_hash=?1")?
        .query_row([hash_bytes], |r| r.get(0))
        .optional()?)
}

pub fn list(conn: &Connection, raw_dir: &str, recursive: bool) -> Result<Vec<VfsEntryInfo>> {
    let dir = normalize_path(raw_dir)?;
    let prefix = if dir == "/" {
        "/".to_owned()
    } else {
        format!("{dir}/")
    };
    let like_pat = format!("{prefix}%");
    let mut stmt = conn.prepare_cached(
        "SELECT path, entry_type, mime_type, content_hash, byte_len, rev, updated_at
         FROM vfs_entries
         WHERE deleted=0 AND path LIKE ?1
         ORDER BY entry_type ASC, path ASC",
    )?;
    let rows = stmt
        .query_map([&like_pat], entry_from_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    if recursive {
        return Ok(rows);
    }

    // Direct children only (also synthesize implicit intermediate dirs if any file exists without explicit dir row)
    let mut direct = BTreeMap::<String, VfsEntryInfo>::new();
    for row in rows {
        let Some(rel) = row.path.strip_prefix(&prefix) else {
            continue;
        };
        if let Some((first_seg, _)) = rel.split_once('/') {
            let child_dir = if dir == "/" {
                format!("/{first_seg}")
            } else {
                format!("{dir}/{first_seg}")
            };
            direct.entry(child_dir.clone()).or_insert(VfsEntryInfo {
                path: child_dir,
                name: first_seg.to_owned(),
                entry_type: "dir".into(),
                mime_type: "inode/directory".into(),
                content_hash: None,
                byte_len: 0,
                rev: 1,
                updated_at: row.updated_at,
            });
        } else {
            direct.insert(row.path.clone(), row);
        }
    }
    let mut out: Vec<VfsEntryInfo> = direct.into_values().collect();
    out.sort_by(|a, b| a.entry_type.cmp(&b.entry_type).then(a.path.cmp(&b.path)));
    Ok(out)
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let s: Vec<char> = text.chars().collect();
    let (m, n) = (p.len(), s.len());
    let mut dp = vec![vec![false; n + 1]; m + 1];
    dp[0][0] = true;
    for i in 1..=m {
        if p[i - 1] == '*' {
            dp[i][0] = dp[i - 1][0];
        }
    }
    for i in 1..=m {
        let is_double_star = p[i - 1] == '*' && i < m && p[i] == '*';
        for j in 1..=n {
            if p[i - 1] == '*' {
                if is_double_star || (i >= 2 && p[i - 2] == '*') {
                    // '**' matches across '/'
                    dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
                } else {
                    // single '*' matches everything except '/'
                    dp[i][j] = dp[i - 1][j] || (s[j - 1] != '/' && dp[i][j - 1]);
                }
            } else if p[i - 1] == '?' {
                dp[i][j] = s[j - 1] != '/' && dp[i - 1][j - 1];
            } else {
                dp[i][j] = p[i - 1] == s[j - 1] && dp[i - 1][j - 1];
            }
        }
    }
    dp[m][n]
}

pub fn glob(conn: &Connection, raw_pattern: &str) -> Result<Vec<VfsEntryInfo>> {
    let pat = raw_pattern.trim();
    if pat.is_empty() {
        return list(conn, "/", true);
    }
    let norm_pat = if pat.starts_with('/') {
        pat.to_owned()
    } else {
        format!("/{pat}")
    };
    let all = list(conn, "/", true)?;
    Ok(all
        .into_iter()
        .filter(|e| glob_match(&norm_pat, &e.path))
        .collect())
}

pub fn remove(tx: &mut DbTx<'_>, raw_path: &str, recursive: bool) -> Result<usize> {
    let path = normalize_path(raw_path)?;
    if path == "/" {
        return Err(Error::bad("cannot remove VFS root '/'"));
    }
    let mut targets = Vec::new();
    if let Some(info) = stat(tx.conn, &path)? {
        if info.entry_type == "dir" {
            let prefix = format!("{path}/%");
            let children: Vec<String> = tx
                .prepare_cached("SELECT path FROM vfs_entries WHERE deleted=0 AND path LIKE ?1")?
                .query_map([&prefix], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !children.is_empty() && !recursive {
                return Err(Error::conflict(format!(
                    "directory {path} is not empty; pass recursive=true"
                )));
            }
            targets.extend(children);
        }
        targets.push(path.clone());
    } else if recursive {
        let prefix = format!("{path}/%");
        let children: Vec<String> = tx
            .prepare_cached("SELECT path FROM vfs_entries WHERE deleted=0 AND path LIKE ?1")?
            .query_map([&prefix], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        targets.extend(children);
    }
    if targets.is_empty() {
        return Ok(0);
    }
    let now = crate::utc::now_ms();
    let mut count = 0usize;
    let mut touched_artifacts = HashSet::new();
    for p in targets {
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        let n = tx
            .prepare_cached(
                "UPDATE vfs_entries
                 SET deleted=1, rev=rev+1, updated_at=?2, hlc_ts=?3, sync_rev=?4
                 WHERE path=?1 AND deleted=0",
            )?
            .execute(params![&p, now, &ts, srev])?;
        if n > 0 {
            count += n;
            if let Some(nid) = artifact_node_id_for_path(&p) {
                touched_artifacts.insert(nid);
            }
        }
    }
    for nid in touched_artifacts {
        let nts = tx.tick_hlc()?;
        let nsrev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_nodes
             SET rev=rev+1, updated_at=?2, data_ts=?3, sync_rev=?4
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![nid, now, &nts, nsrev])?;
    }
    if count > 0 {
        tx.stage_catalog();
    }
    Ok(count)
}

/// Instant Copy-on-Write tree copy: reuses exact `vfs_blobs.content_hash` rows with zero blob duplication!
pub fn copy_tree(tx: &mut DbTx<'_>, raw_from: &str, raw_to: &str) -> Result<usize> {
    let from = normalize_path(raw_from)?;
    let to = normalize_path(raw_to)?;
    if from == "/" || to == "/" {
        return Err(Error::bad("cannot copy root '/'"));
    }
    if to == from || to.starts_with(&format!("{from}/")) {
        return Err(Error::bad("cannot copy path into itself"));
    }
    struct CopyRow {
        dst_path: String,
        entry_type: String,
        mime_type: String,
        content_hash: Option<Vec<u8>>,
        byte_len: i64,
    }
    let mut rows: Vec<CopyRow> = Vec::new();
    if let Some((etype, mime, hash, len)) = tx
        .prepare_cached(
            "SELECT entry_type, mime_type, content_hash, byte_len
             FROM vfs_entries WHERE path=?1 AND deleted=0",
        )?
        .query_row([&from], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?
    {
        rows.push(CopyRow {
            dst_path: to.clone(),
            entry_type: etype,
            mime_type: mime,
            content_hash: hash,
            byte_len: len,
        });
    }
    let prefix = format!("{from}/");
    let like_pat = format!("{prefix}%");
    {
        let mut stmt = tx.prepare_cached(
            "SELECT path, entry_type, mime_type, content_hash, byte_len
             FROM vfs_entries WHERE deleted=0 AND path LIKE ?1 ORDER BY path ASC",
        )?;
        let mut iter = stmt.query([&like_pat])?;
        while let Some(r) = iter.next()? {
            let src_path: String = r.get(0)?;
            if let Some(rel) = src_path.strip_prefix(&prefix) {
                rows.push(CopyRow {
                    dst_path: format!("{to}/{rel}"),
                    entry_type: r.get(1)?,
                    mime_type: r.get(2)?,
                    content_hash: r.get(3)?,
                    byte_len: r.get(4)?,
                });
            }
        }
    }
    if rows.is_empty() {
        return Err(Error::not_found(format!(
            "VFS source path not found: {from}"
        )));
    }
    ensure_parent_dirs(tx, &to)?;
    let now = crate::utc::now_ms();
    let mut copied = 0usize;
    let mut touched_artifacts = HashSet::new();
    for CopyRow {
        dst_path,
        entry_type: etype,
        mime_type: mime,
        content_hash: hash,
        byte_len,
    } in rows
    {
        ensure_parent_dirs(tx, &dst_path)?;
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "INSERT INTO vfs_entries(
                path, entry_type, mime_type, content_hash, byte_len, rev, updated_at, deleted, hlc_ts, sync_rev
             ) VALUES(?1, ?2, ?3, ?4, ?5, 1, ?6, 0, ?7, ?8)
             ON CONFLICT(path) DO UPDATE SET
                entry_type=?2, mime_type=?3, content_hash=?4, byte_len=?5,
                rev=vfs_entries.rev+1, updated_at=?6, deleted=0, hlc_ts=?7, sync_rev=?8",
        )?
        .execute(params![&dst_path, &etype, &mime, hash.as_deref(), byte_len, now, &ts, srev])?;
        copied += 1;
        if let Some(nid) = artifact_node_id_for_path(&dst_path) {
            touched_artifacts.insert(nid);
        }
    }
    for nid in touched_artifacts {
        let nts = tx.tick_hlc()?;
        let nsrev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_nodes
             SET rev=rev+1, updated_at=?2, data_ts=?3, sync_rev=?4
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![nid, now, &nts, nsrev])?;
    }
    tx.stage_catalog();
    Ok(copied)
}

pub fn move_tree(tx: &mut DbTx<'_>, raw_from: &str, raw_to: &str) -> Result<usize> {
    let copied = copy_tree(tx, raw_from, raw_to)?;
    remove(tx, raw_from, true)?;
    Ok(copied)
}

/// Checks out a VFS directory (or single file) into `local_dir` for `proc.exec(..., { vfsMount })`.
/// Returns a baseline map of relative POSIX paths -> BLAKE3 content hashes so `sync_dir_back_to_vfs`
/// only writes actual diffs back to SQLite.
pub fn export_tree_to_dir(
    conn: &Connection,
    raw_vfs_dir: &str,
    local_dir: &Path,
) -> Result<BTreeMap<String, [u8; 32]>> {
    let vfs_dir = normalize_path(raw_vfs_dir)?;
    fs::create_dir_all(local_dir).map_err(|e| Error::internal(format!("mkdir vfsMount: {e}")))?;
    let mut baseline = BTreeMap::new();
    let entries = list(conn, &vfs_dir, true)?;
    let prefix = if vfs_dir == "/" {
        "/".to_owned()
    } else {
        format!("{vfs_dir}/")
    };
    for e in entries {
        let Some(rel) = e.path.strip_prefix(&prefix) else {
            continue;
        };
        let target = local_dir.join(rel);
        if e.entry_type == "dir" {
            fs::create_dir_all(&target).map_err(|err| Error::internal(err.to_string()))?;
        } else if let Some(hex) = e.content_hash.as_deref() {
            let hash = hex_decode_32(hex)?;
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(|err| Error::internal(err.to_string()))?;
            }
            if let Some(bytes) = read_blob_by_hash(conn, &hash)? {
                fs::write(&target, &bytes).map_err(|err| Error::internal(err.to_string()))?;
                baseline.insert(rel.to_owned(), hash);
            }
        }
    }
    Ok(baseline)
}

fn walk_local_dir(
    root: &Path,
    dir: &Path,
    out: &mut BTreeMap<String, Vec<u8>>,
    skipped: &mut usize,
) -> Result<()> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Ok(());
    };
    for entry in rd.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name_s = name.to_string_lossy();
        if matches!(
            name_s.as_ref(),
            ".git" | "node_modules" | ".DS_Store" | "__pycache__"
        ) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.file_type().is_symlink() {
            *skipped += 1;
            continue;
        }
        if meta.is_dir() {
            walk_local_dir(root, &path, out, skipped)?;
        } else if meta.is_file() {
            if meta.len() as usize > MAX_VFS_FILE_BYTES {
                *skipped += 1;
                continue;
            }
            if let Ok(rel) = path.strip_prefix(root) {
                let rel_posix = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/");
                if !rel_posix.is_empty()
                    && let Ok(bytes) = fs::read(&path)
                {
                    out.insert(rel_posix, bytes);
                }
            }
        }
    }
    Ok(())
}

/// Syncs modified/added/deleted files from a `vfsMount` temp dir back into SQLite VFS.
pub fn sync_dir_back_to_vfs(
    tx: &mut DbTx<'_>,
    raw_vfs_dir: &str,
    local_dir: &Path,
    baseline: &BTreeMap<String, [u8; 32]>,
) -> Result<VfsSyncBackReport> {
    let vfs_dir = normalize_path(raw_vfs_dir)?;
    let mut current = BTreeMap::new();
    let mut report = VfsSyncBackReport::default();
    walk_local_dir(local_dir, local_dir, &mut current, &mut report.skipped)?;

    let join_vfs = |rel: &str| {
        if vfs_dir == "/" {
            format!("/{rel}")
        } else {
            format!("{vfs_dir}/{rel}")
        }
    };

    for (rel, bytes) in &current {
        let h = *blake3::hash(bytes).as_bytes();
        if baseline.get(rel) != Some(&h) {
            write_file(tx, &join_vfs(rel), bytes, None)?;
            report.written += 1;
        }
    }
    for rel in baseline.keys() {
        if !current.contains_key(rel) {
            remove(tx, &join_vfs(rel), false)?;
            report.deleted += 1;
        }
    }
    Ok(report)
}

// =============================================================================
// Global Skills Catalog (built directly on top of VFS `/skills/<name>/...`)
// =============================================================================

pub fn validate_skill_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        || !name.as_bytes()[0].is_ascii_alphanumeric()
    {
        return Err(Error::bad(
            "skill name must be 1..=64 chars of [a-z0-9-_] starting with alphanumeric",
        ));
    }
    Ok(())
}

fn parse_skill_md_meta(text: &str, fallback_name: &str) -> (String, String) {
    let mut name = fallback_name.to_owned();
    let mut desc = String::new();
    let trimmed = text.trim_start_matches('\u{feff}');
    if let Some(rest) = trimmed
        .strip_prefix("---\n")
        .or_else(|| trimmed.strip_prefix("---\r\n"))
        && let Some((fm, _body)) = rest.split_once("\n---")
    {
        for line in fm.lines() {
            let l = line.trim();
            if let Some(v) = l.strip_prefix("name:") {
                let cleaned = v.trim().trim_matches('"').trim_matches('\'').trim();
                if !cleaned.is_empty() {
                    name = cleaned.to_owned();
                }
            } else if let Some(v) = l.strip_prefix("description:") {
                let cleaned = v.trim().trim_matches('"').trim_matches('\'').trim();
                if !cleaned.is_empty() {
                    desc = cleaned.to_owned();
                }
            }
        }
    }
    if desc.is_empty() {
        for line in trimmed.lines() {
            let l = line.trim();
            if l.is_empty() || l == "---" || l.starts_with("name:") || l.starts_with("description:")
            {
                continue;
            }
            let stripped = l.trim_start_matches('#').trim();
            if !stripped.is_empty() {
                desc = stripped.chars().take(180).collect();
                break;
            }
        }
    }
    (name, desc)
}

pub fn list_skills(conn: &Connection) -> Result<Vec<SkillSummary>> {
    let entries = list(conn, "/skills", true)?;
    let mut grouped: BTreeMap<String, Vec<VfsEntryInfo>> = BTreeMap::new();
    for e in entries {
        if e.entry_type != "file" {
            continue;
        }
        let Some(rest) = e.path.strip_prefix("/skills/") else {
            continue;
        };
        let Some((skill_dir, rel)) = rest.split_once('/') else {
            continue;
        };
        if skill_dir.is_empty() || rel.is_empty() {
            continue;
        }
        grouped.entry(skill_dir.to_owned()).or_default().push(e);
    }

    let mut skills = Vec::with_capacity(grouped.len());
    for (dir_name, mut files) in grouped {
        files.sort_by(|a, b| a.path.cmp(&b.path));
        let mut max_rev = 1i64;
        let mut max_updated = 0i64;
        let mut hasher = blake3::Hasher::new();
        let mut rel_paths = Vec::with_capacity(files.len());
        let mut skill_md_text = String::new();
        let prefix = format!("/skills/{dir_name}/");

        for f in &files {
            max_rev = max_rev.max(f.rev);
            max_updated = max_updated.max(f.updated_at);
            let rel = f.path.strip_prefix(&prefix).unwrap_or(&f.name);
            rel_paths.push(rel.to_owned());
            hasher.update(rel.as_bytes());
            hasher.update(b"\0");
            if let Some(h) = f.content_hash.as_deref() {
                hasher.update(h.as_bytes());
            }
            hasher.update(b"\0");
            if rel.eq_ignore_ascii_case("SKILL.md")
                && let Ok((_, bytes)) = read_file(conn, &f.path)
            {
                skill_md_text = String::from_utf8_lossy(&bytes).into_owned();
            }
        }

        let (_display_name, description) = parse_skill_md_meta(&skill_md_text, &dir_name);
        skills.push(SkillSummary {
            name: dir_name.clone(),
            description,
            path: format!("/skills/{dir_name}"),
            rev: max_rev,
            content_hash: hasher.finalize().to_hex().to_string(),
            updated_at: max_updated,
            files: rel_paths,
        });
    }
    Ok(skills)
}

pub fn skills_catalog_fingerprint(skills: &[SkillSummary]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-skills-v1\0");
    for s in skills {
        h.update(s.name.as_bytes());
        h.update(b"\0");
        h.update(s.description.as_bytes());
        h.update(b"\0");
        h.update(s.content_hash.as_bytes());
        h.update(b"\0");
    }
    h.finalize().to_hex().to_string()
}

// =============================================================================
// HTTP Routes (`/vfs/*` and `/skills/*`)
// =============================================================================

pub fn routes() -> Router<App> {
    // Allow base64-encoded JSON payloads up to MAX_VFS_FILE_BYTES (16 MiB -> ~21.3 MiB base64 + framing).
    const MAX_VFS_WRITE_BODY_BYTES: usize = 24 * 1024 * 1024;
    let file_route = Router::new()
        .route(
            "/vfs/file",
            get(api_vfs_read).put(api_vfs_write).delete(api_vfs_delete),
        )
        .layer(DefaultBodyLimit::max(MAX_VFS_WRITE_BODY_BYTES));
    Router::new()
        .route("/vfs", get(api_vfs_list))
        .merge(file_route)
        .route("/vfs/mkdir", post(api_vfs_mkdir))
        .route("/vfs/copy", post(api_vfs_copy))
        .route("/vfs/move", post(api_vfs_move))
        .route("/vfs/raw/{*path}", get(api_vfs_raw))
        .route("/skills", get(api_list_skills).post(api_create_skill))
        .route(
            "/skills/{name}",
            get(api_get_skill).delete(api_delete_skill),
        )
        .route("/skills/{name}/files", put(api_put_skill_files))
}

#[derive(Deserialize, Default)]
struct VfsListQuery {
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    recursive: bool,
    #[serde(default)]
    glob: Option<String>,
}

async fn api_vfs_list(
    State(app): State<App>,
    Query(q): Query<VfsListQuery>,
) -> Result<Json<Value>> {
    let entries = app
        .db
        .call(move |s| {
            if let Some(pat) = q.glob.as_deref().filter(|p| !p.trim().is_empty()) {
                glob(&s.conn, pat)
            } else {
                list(&s.conn, q.path.as_deref().unwrap_or("/"), q.recursive)
            }
        })
        .await?;
    Ok(Json(json!({ "entries": entries })))
}

#[derive(Deserialize)]
struct VfsPathQuery {
    path: String,
    #[serde(default)]
    recursive: bool,
}

async fn api_vfs_read(
    State(app): State<App>,
    Query(q): Query<VfsPathQuery>,
) -> Result<Json<Value>> {
    let (info, bytes) = app.db.call(move |s| read_file(&s.conn, &q.path)).await?;
    let (content, is_binary, content_base64) = match std::str::from_utf8(&bytes) {
        Ok(text) => (Some(text.to_owned()), false, None),
        Err(_) => (None, true, Some(BASE64_STANDARD.encode(&bytes))),
    };
    Ok(Json(json!({
        "entry": info,
        "is_binary": is_binary,
        "content": content,
        "content_base64": content_base64,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VfsWriteReq {
    path: String,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    content_base64: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
}

async fn api_vfs_write(
    State(app): State<App>,
    Json(req): Json<VfsWriteReq>,
) -> Result<Json<VfsEntryInfo>> {
    let bytes = if let Some(b64) = req.content_base64 {
        BASE64_STANDARD
            .decode(b64.trim())
            .map_err(|_| Error::bad("invalid base64 content"))?
    } else if let Some(text) = req.content {
        text.into_bytes()
    } else {
        return Err(Error::bad("expected content or content_base64"));
    };
    let path_for_evt = normalize_path(&req.path)?;
    let artifact_id = artifact_node_id_for_path(&path_for_evt);
    let info = app
        .db
        .write(
            move |tx| write_file(tx, &req.path, &bytes, req.mime_type.as_deref()),
            move |s, info| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &info.path, "rev": info.rev, "op": "write" }),
                );
                if let Some(nid) = artifact_id {
                    s.publish_global(
                        "node.updated",
                        json!({ "node_id": nid, "path": &info.path }),
                    );
                }
                if info.path.starts_with("/skills/") {
                    s.publish_global("skills.updated", json!({ "path": &info.path }));
                }
                Ok(info)
            },
        )
        .await?;
    Ok(Json(info))
}

async fn api_vfs_delete(
    State(app): State<App>,
    Query(q): Query<VfsPathQuery>,
) -> Result<Json<Value>> {
    let norm = normalize_path(&q.path)?;
    let artifact_id = artifact_node_id_for_path(&norm);
    let norm_evt = norm.clone();
    let removed = app
        .db
        .write(
            move |tx| remove(tx, &norm, q.recursive),
            move |s, removed| {
                if removed > 0 {
                    s.publish_global(
                        "vfs.updated",
                        json!({ "path": &norm_evt, "op": "delete", "removed": removed }),
                    );
                    if let Some(nid) = artifact_id {
                        s.publish_global("node.updated", json!({ "node_id": nid }));
                    }
                    if norm_evt.starts_with("/skills/") || norm_evt == "/skills" {
                        s.publish_global("skills.updated", json!({ "path": &norm_evt }));
                    }
                }
                Ok(removed)
            },
        )
        .await?;
    Ok(Json(json!({ "removed": removed })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VfsMkdirReq {
    path: String,
}

async fn api_vfs_mkdir(
    State(app): State<App>,
    Json(req): Json<VfsMkdirReq>,
) -> Result<Json<VfsEntryInfo>> {
    let info = app
        .db
        .write(
            move |tx| mkdir(tx, &req.path),
            |s, info| {
                s.publish_global("vfs.updated", json!({ "path": &info.path, "op": "mkdir" }));
                Ok(info)
            },
        )
        .await?;
    Ok(Json(info))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VfsTransferReq {
    from: String,
    to: String,
}

async fn api_vfs_copy(
    State(app): State<App>,
    Json(req): Json<VfsTransferReq>,
) -> Result<Json<Value>> {
    let to_evt = normalize_path(&req.to)?;
    let to_artifact = artifact_node_id_for_path(&to_evt);
    let copied = app
        .db
        .write(
            move |tx| copy_tree(tx, &req.from, &req.to),
            move |s, copied| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &to_evt, "op": "copy", "count": copied }),
                );
                if let Some(nid) = to_artifact {
                    s.publish_global(
                        "node.updated",
                        json!({ "node_id": nid, "path": &to_evt }),
                    );
                }
                if to_evt == "/skills" || to_evt.starts_with("/skills/") {
                    s.publish_global("skills.updated", json!({ "path": &to_evt }));
                }
                Ok(copied)
            },
        )
        .await?;
    Ok(Json(json!({ "copied": copied })))
}

async fn api_vfs_move(
    State(app): State<App>,
    Json(req): Json<VfsTransferReq>,
) -> Result<Json<Value>> {
    let from_evt = normalize_path(&req.from)?;
    let to_evt = normalize_path(&req.to)?;
    let from_artifact = artifact_node_id_for_path(&from_evt);
    let to_artifact = artifact_node_id_for_path(&to_evt);
    let moved = app
        .db
        .write(
            move |tx| move_tree(tx, &req.from, &req.to),
            move |s, moved| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "from": &from_evt, "path": &to_evt, "op": "move", "count": moved }),
                );
                if let Some(nid) = from_artifact {
                    s.publish_global("node.updated", json!({ "node_id": nid }));
                }
                if let Some(nid) = to_artifact
                    && Some(nid) != from_artifact
                {
                    s.publish_global(
                        "node.updated",
                        json!({ "node_id": nid, "path": &to_evt }),
                    );
                }
                if from_evt == "/skills"
                    || from_evt.starts_with("/skills/")
                    || to_evt == "/skills"
                    || to_evt.starts_with("/skills/")
                {
                    s.publish_global("skills.updated", json!({ "path": &to_evt }));
                }
                Ok(moved)
            },
        )
        .await?;
    Ok(Json(json!({ "moved": moved })))
}

async fn api_vfs_raw(
    State(app): State<App>,
    AxumPath(raw_path): AxumPath<String>,
) -> Result<Response> {
    let path = normalize_path(&format!("/{raw_path}"))?;
    let (info, bytes) = app.db.call(move |s| read_file(&s.conn, &path)).await?;
    let mut res = Response::new(Body::from(bytes));
    *res.status_mut() = StatusCode::OK;
    if let Ok(val) = HeaderValue::from_str(&info.mime_type) {
        res.headers_mut().insert(header::CONTENT_TYPE, val);
    }
    res.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(res)
}

async fn api_list_skills(State(app): State<App>) -> Result<Json<Value>> {
    let skills = app.db.call(|s| list_skills(&s.conn)).await?;
    let fingerprint = skills_catalog_fingerprint(&skills);
    Ok(Json(
        json!({ "skills": skills, "fingerprint": fingerprint }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateSkillReq {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, String>,
}

async fn api_create_skill(
    State(app): State<App>,
    Json(req): Json<CreateSkillReq>,
) -> Result<(StatusCode, Json<SkillSummary>)> {
    validate_skill_name(&req.name)?;
    let name = req.name.clone();
    let skill = app
        .db
        .write(
            move |tx| {
                let mut files = req.files;
                if !files.contains_key("SKILL.md") {
                    let body = req.content.unwrap_or_else(|| {
                        format!(
                            "---\nname: {}\ndescription: {}\n---\n\n# {}\n\nDescribe the workflow, conventions, and scripts for this skill.\n",
                            req.name,
                            if req.description.trim().is_empty() {
                                "Custom reusable skill"
                            } else {
                                req.description.trim()
                            },
                            req.name
                        )
                    });
                    files.insert("SKILL.md".into(), body);
                }
                for (rel, text) in files {
                    let clean_rel = rel.trim_start_matches('/');
                    let full = normalize_path(&format!("/skills/{}/{clean_rel}", req.name))?;
                    write_file(tx, &full, text.as_bytes(), None)?;
                }
                list_skills(tx.conn)?
                    .into_iter()
                    .find(|s| s.name == req.name)
                    .ok_or_else(|| Error::internal("failed to load created skill"))
            },
            move |s, skill| {
                s.publish_global("skills.updated", json!({ "name": &name, "op": "create" }));
                Ok(skill)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(skill)))
}

async fn api_get_skill(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_skill_name(&name)?;
    let resp = app
        .db
        .call(move |s| {
            let summary = list_skills(&s.conn)?
                .into_iter()
                .find(|sk| sk.name == name)
                .ok_or_else(|| Error::not_found(format!("skill not found: {name}")))?;
            let prefix = format!("/skills/{name}/");
            let mut files = BTreeMap::new();
            for rel in &summary.files {
                let full = format!("{prefix}{rel}");
                let (info, bytes) = read_file(&s.conn, &full)?;
                let text = String::from_utf8_lossy(&bytes).into_owned();
                files.insert(
                    rel.clone(),
                    json!({
                        "path": info.path,
                        "content": text,
                        "rev": info.rev,
                        "byte_len": info.byte_len,
                        "mime_type": info.mime_type,
                    }),
                );
            }
            Ok(json!({ "skill": summary, "files": files }))
        })
        .await?;
    Ok(Json(resp))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutSkillFilesReq {
    files: BTreeMap<String, String>,
    #[serde(default)]
    delete_missing: bool,
}

async fn api_put_skill_files(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<PutSkillFilesReq>,
) -> Result<Json<SkillSummary>> {
    validate_skill_name(&name)?;
    if req.files.is_empty() {
        return Err(Error::bad("files map must not be empty"));
    }
    let name_evt = name.clone();
    let skill = app
        .db
        .write(
            move |tx| {
                let prefix = format!("/skills/{name}/");
                let mut kept = HashSet::new();
                for (rel, text) in &req.files {
                    let clean_rel = rel.trim_start_matches('/');
                    let full = normalize_path(&format!("{prefix}{clean_rel}"))?;
                    if !full.starts_with(&prefix) {
                        return Err(Error::bad("invalid skill relative path"));
                    }
                    kept.insert(full.clone());
                    write_file(tx, &full, text.as_bytes(), None)?;
                }
                if req.delete_missing {
                    let existing = list(tx.conn, &format!("/skills/{name}"), true)?;
                    for e in existing {
                        if e.entry_type == "file" && !kept.contains(&e.path) {
                            remove(tx, &e.path, false)?;
                        }
                    }
                }
                list_skills(tx.conn)?
                    .into_iter()
                    .find(|sk| sk.name == name)
                    .ok_or_else(|| Error::not_found("skill not found after update"))
            },
            move |s, skill| {
                s.publish_global(
                    "skills.updated",
                    json!({ "name": &name_evt, "op": "update" }),
                );
                Ok(skill)
            },
        )
        .await?;
    Ok(Json(skill))
}

async fn api_delete_skill(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
) -> Result<impl IntoResponse> {
    validate_skill_name(&name)?;
    let name_evt = name.clone();
    app.db
        .write(
            move |tx| remove(tx, &format!("/skills/{name}"), true),
            move |s, removed| {
                if removed > 0 {
                    s.publish_global(
                        "skills.updated",
                        json!({ "name": &name_evt, "op": "delete" }),
                    );
                }
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
