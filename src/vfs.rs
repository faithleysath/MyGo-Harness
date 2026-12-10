use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::Path,
};

use axum::{
    Router,
    extract::{DefaultBodyLimit, Path as AxumPath, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    App, Error, Json, Query, Result, blobs,
    cluster::ledger::next_catalog_rev,
    id::{BranchId, CommitId, VfsSnapshotId},
    store::DbTx,
};

pub const MAX_VFS_FILE_BYTES: usize = 50 * 1024 * 1024;
const MAX_VFS_PATH_LEN: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VfsEntryInfo {
    pub path: String,
    pub parent_dir: String,
    pub name: String,
    pub entry_type: String,
    pub mime_type: String,
    pub content_hash: Option<String>,
    pub byte_len: i64,
    pub local_present: bool,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VfsSnapshotEntry {
    pub path: String,
    pub mime_type: String,
    pub content_hash: String,
    pub byte_len: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VfsSnapshotView {
    pub id: VfsSnapshotId,
    pub root_path: String,
    pub commit_id: Option<CommitId>,
    pub branch_id: Option<BranchId>,
    pub label: String,
    pub files: Vec<VfsSnapshotEntry>,
    pub created_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SkillSummary {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub description: String,
    pub path: String,
    pub content_hash: String,
    #[serde(default)]
    pub skill_md_hash: String,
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

pub fn artifact_block_id_for_path(path: &str) -> Option<crate::id::BlockId> {
    let rest = path.strip_prefix("/artifacts/")?;
    let seg = rest.split('/').next()?;
    seg.parse().ok()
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
        "csv" => "text/csv; charset=utf-8",
        "tsv" => "text/tab-separated-values; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "m4a" => "audio/mp4",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "txt" | "py" | "sh" | "rs" | "toml" | "yaml" | "yml" | "xml" | "sql" => {
            "text/plain; charset=utf-8"
        }
        _ => "application/octet-stream",
    }
}

fn entry_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<VfsEntryInfo> {
    let path: String = r.get(0)?;
    let hash_bytes: Option<Vec<u8>> = r.get(3)?;
    Ok(VfsEntryInfo {
        parent_dir: parent_path(&path).unwrap_or_else(|| "/".into()),
        name: base_name(&path),
        path,
        entry_type: r.get(1)?,
        mime_type: r.get(2)?,
        content_hash: hash_bytes.map(|b| blobs::hex_encode(&b)),
        byte_len: r.get(4)?,
        local_present: r.get::<_, i64>(5)? != 0,
        updated_at: r.get(6)?,
    })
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
                path, entry_type, mime_type, content_hash, byte_len, local_present, updated_at, deleted, hlc_ts, sync_rev
             ) VALUES(?1, 'dir', 'inode/directory', NULL, 0, 1, ?2, 0, ?3, ?4)
             ON CONFLICT(path) DO UPDATE SET
                entry_type='dir', mime_type='inode/directory', content_hash=NULL, byte_len=0,
                local_present=1, updated_at=?2, deleted=0, hlc_ts=?3, sync_rev=?4",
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
            parent_dir: "/".into(),
            name: "/".into(),
            entry_type: "dir".into(),
            mime_type: "inode/directory".into(),
            content_hash: None,
            byte_len: 0,
            local_present: true,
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
            path, entry_type, mime_type, content_hash, byte_len, local_present, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1, 'dir', 'inode/directory', NULL, 0, 1, ?2, 0, ?3, ?4)
         ON CONFLICT(path) DO UPDATE SET
            entry_type='dir', mime_type='inode/directory', content_hash=NULL, byte_len=0,
            local_present=1, updated_at=?2, deleted=0, hlc_ts=?3, sync_rev=?4",
    )?
    .execute(params![&path, now, &ts, srev])?;
    tx.stage_catalog();
    stat(tx.conn, &path)?.ok_or_else(|| Error::internal("failed to stat created dir"))
}

/// Zero-copy VFS entry pointing to an already-stored `blobs.content_hash`.
pub fn write_file_from_hash(
    tx: &mut DbTx<'_>,
    raw_path: &str,
    hash: &[u8; 32],
    byte_len: i64,
    mime_override: Option<&str>,
) -> Result<VfsEntryInfo> {
    let path = normalize_path(raw_path)?;
    if path == "/" {
        return Err(Error::bad("cannot write file at root '/'"));
    }
    if byte_len < 0 || byte_len as usize > MAX_VFS_FILE_BYTES {
        return Err(Error::bad(format!(
            "VFS file exceeds limit ({MAX_VFS_FILE_BYTES} bytes max)"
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
    let present = blobs::blob_present(tx.conn, hash, Some(byte_len))?;
    let mime = mime_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| guess_mime(&path));
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO vfs_entries(
            path, entry_type, mime_type, content_hash, byte_len, local_present, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1, 'file', ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8)
         ON CONFLICT(path) DO UPDATE SET
            entry_type='file', mime_type=?2, content_hash=?3, byte_len=?4,
            local_present=?5, updated_at=?6, deleted=0, hlc_ts=?7, sync_rev=?8",
    )?
    .execute(params![
        &path,
        mime,
        hash.as_slice(),
        byte_len,
        i64::from(present),
        now,
        &ts,
        srev
    ])?;
    tx.stage_catalog();
    stat(tx.conn, &path)?.ok_or_else(|| Error::internal("failed to stat written file"))
}

pub fn write_file(
    tx: &mut DbTx<'_>,
    raw_path: &str,
    bytes: &[u8],
    mime_override: Option<&str>,
) -> Result<VfsEntryInfo> {
    if bytes.len() > MAX_VFS_FILE_BYTES {
        return Err(Error::bad(format!(
            "VFS file exceeds limit ({MAX_VFS_FILE_BYTES} bytes max)"
        )));
    }
    let hash = blobs::store_bytes(tx.conn, bytes)?;
    write_file_from_hash(tx, raw_path, &hash, bytes.len() as i64, mime_override)
}

pub fn stat(conn: &Connection, raw_path: &str) -> Result<Option<VfsEntryInfo>> {
    let path = normalize_path(raw_path)?;
    if path == "/" {
        return Ok(Some(VfsEntryInfo {
            path: "/".into(),
            parent_dir: "/".into(),
            name: "/".into(),
            entry_type: "dir".into(),
            mime_type: "inode/directory".into(),
            content_hash: None,
            byte_len: 0,
            local_present: true,
            updated_at: 0,
        }));
    }
    Ok(conn
        .prepare_cached(
            "SELECT path, entry_type, mime_type, content_hash, byte_len, local_present, updated_at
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
    let hash = blobs::hex_decode_32(hash_hex)?;
    let data = blobs::read_bytes(conn, &hash)?
        .ok_or_else(|| Error::conflict(format!("VFS blob unavailable locally for {path}")))?;
    Ok((info, data))
}

/// Ensures a VFS file's blob is present locally (pulling on-demand from peers if missing), then reads it.
pub async fn ensure_and_read_file(app: &App, raw_path: &str) -> Result<(VfsEntryInfo, Vec<u8>)> {
    let path = normalize_path(raw_path)?;
    let info_opt = {
        let p = path.clone();
        app.db.call(move |s| stat(&s.conn, &p)).await?
    };
    let info = info_opt.ok_or_else(|| Error::not_found(format!("VFS file not found: {path}")))?;
    if info.entry_type != "file" {
        return Err(Error::bad(format!("VFS path is a directory: {path}")));
    }
    if !info.local_present
        && let Some(hex) = info.content_hash.as_deref()
    {
        let hash = blobs::hex_decode_32(hex)?;
        app.cluster
            .ensure_blob_data(hash, Some(info.byte_len))
            .await?;
    }
    app.db.call(move |s| read_file(&s.conn, &path)).await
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
        "SELECT path, entry_type, mime_type, content_hash, byte_len, local_present, updated_at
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
                parent_dir: dir.clone(),
                path: child_dir,
                name: first_seg.to_owned(),
                entry_type: "dir".into(),
                mime_type: "inode/directory".into(),
                content_hash: None,
                byte_len: 0,
                local_present: true,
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
                    dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
                } else {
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
    for p in targets {
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        count += tx
            .prepare_cached(
                "UPDATE vfs_entries
                 SET deleted=1, updated_at=?2, hlc_ts=?3, sync_rev=?4
                 WHERE path=?1 AND deleted=0",
            )?
            .execute(params![&p, now, &ts, srev])?;
    }
    if count > 0 {
        tx.stage_catalog();
    }
    Ok(count)
}

/// Instant Copy-on-Write tree copy: reuses exact `blobs.content_hash` with zero blob duplication!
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
        local_present: i64,
    }
    let mut rows: Vec<CopyRow> = Vec::new();
    if let Some((etype, mime, hash, len, lp)) = tx
        .prepare_cached(
            "SELECT entry_type, mime_type, content_hash, byte_len, local_present
             FROM vfs_entries WHERE path=?1 AND deleted=0",
        )?
        .query_row([&from], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .optional()?
    {
        rows.push(CopyRow {
            dst_path: to.clone(),
            entry_type: etype,
            mime_type: mime,
            content_hash: hash,
            byte_len: len,
            local_present: lp,
        });
    }
    let prefix = format!("{from}/");
    let like_pat = format!("{prefix}%");
    {
        let mut stmt = tx.prepare_cached(
            "SELECT path, entry_type, mime_type, content_hash, byte_len, local_present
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
                    local_present: r.get(5)?,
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
    for CopyRow {
        dst_path,
        entry_type: etype,
        mime_type: mime,
        content_hash: hash,
        byte_len,
        local_present,
    } in rows
    {
        ensure_parent_dirs(tx, &dst_path)?;
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "INSERT INTO vfs_entries(
                path, entry_type, mime_type, content_hash, byte_len, local_present, updated_at, deleted, hlc_ts, sync_rev
             ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8, ?9)
             ON CONFLICT(path) DO UPDATE SET
                entry_type=?2, mime_type=?3, content_hash=?4, byte_len=?5,
                local_present=?6, updated_at=?7, deleted=0, hlc_ts=?8, sync_rev=?9",
        )?
        .execute(params![
            &dst_path,
            &etype,
            &mime,
            hash.as_deref(),
            byte_len,
            local_present,
            now,
            &ts,
            srev
        ])?;
        copied += 1;
    }
    tx.stage_catalog();
    Ok(copied)
}

pub fn move_tree(tx: &mut DbTx<'_>, raw_from: &str, raw_to: &str) -> Result<usize> {
    let copied = copy_tree(tx, raw_from, raw_to)?;
    remove(tx, raw_from, true)?;
    Ok(copied)
}

/// Deterministic content hash over a single VFS file or an entire VFS subtree.
pub fn subtree_fingerprint(conn: &Connection, raw_path: &str) -> Result<String> {
    let path = normalize_path(raw_path)?;
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-vfs-tree-v1\0");
    if let Some(info) = stat(conn, &path)?
        && info.entry_type == "file"
    {
        h.update(b"F\0");
        h.update(info.content_hash.as_deref().unwrap_or("").as_bytes());
        return Ok(h.finalize().to_hex().to_string());
    }
    let prefix = if path == "/" {
        "/".to_owned()
    } else {
        format!("{path}/")
    };
    let mut entries = list(conn, &path, true)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    for e in entries {
        if e.entry_type != "file" {
            continue;
        }
        let rel = e.path.strip_prefix(&prefix).unwrap_or(&e.name);
        h.update(rel.as_bytes());
        h.update(b"\0");
        h.update(e.content_hash.as_deref().unwrap_or("").as_bytes());
        h.update(b"\0");
    }
    Ok(h.finalize().to_hex().to_string())
}

// =============================================================================
// Native Manual VFS Snapshots (`vfs_snapshots`)
// =============================================================================

pub fn create_snapshot(
    tx: &mut DbTx<'_>,
    raw_root: &str,
    commit_id: Option<CommitId>,
    branch_id: Option<BranchId>,
    label: &str,
) -> Result<VfsSnapshotView> {
    let root_path = normalize_path(raw_root)?;
    let mut manifest = Vec::new();
    if let Some(info) = stat(tx.conn, &root_path)?
        && info.entry_type == "file"
    {
        if let Some(hash) = info.content_hash {
            manifest.push(VfsSnapshotEntry {
                path: info.name,
                mime_type: info.mime_type,
                content_hash: hash,
                byte_len: info.byte_len,
            });
        }
    } else {
        let prefix = if root_path == "/" {
            "/".to_owned()
        } else {
            format!("{root_path}/")
        };
        let entries = list(tx.conn, &root_path, true)?;
        for e in entries {
            if e.entry_type != "file" {
                continue;
            }
            let Some(hash) = e.content_hash else {
                continue;
            };
            let rel = e.path.strip_prefix(&prefix).unwrap_or(&e.name).to_owned();
            manifest.push(VfsSnapshotEntry {
                path: rel,
                mime_type: e.mime_type,
                content_hash: hash,
                byte_len: e.byte_len,
            });
        }
        manifest.sort_by(|a, b| a.path.cmp(&b.path));
    }

    let snap_id = VfsSnapshotId::new()?;
    let now = crate::utc::now_ms();
    let srev = next_catalog_rev(tx.conn)?;
    let manifest_json =
        serde_json::to_string(&manifest).map_err(|e| Error::internal(e.to_string()))?;
    tx.prepare_cached(
        "INSERT INTO vfs_snapshots(id, root_path, commit_id, branch_id, label, manifest_json, created_at, sync_rev)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?
    .execute(params![
        snap_id,
        &root_path,
        commit_id,
        branch_id,
        label.trim(),
        &manifest_json,
        now,
        srev
    ])?;
    tx.stage_catalog();
    Ok(VfsSnapshotView {
        id: snap_id,
        root_path,
        commit_id,
        branch_id,
        label: label.trim().to_owned(),
        files: manifest,
        created_at: now,
    })
}

pub fn list_snapshots(conn: &Connection, raw_root: &str) -> Result<Vec<VfsSnapshotView>> {
    let trimmed = raw_root.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "/" {
        let mut stmt = conn.prepare_cached(
            "SELECT id, root_path, commit_id, branch_id, label, manifest_json, created_at
             FROM vfs_snapshots
             ORDER BY created_at DESC, id DESC
             LIMIT 200",
        )?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let raw: String = r.get(5)?;
            let files: Vec<VfsSnapshotEntry> = serde_json::from_str(&raw).unwrap_or_default();
            out.push(VfsSnapshotView {
                id: r.get(0)?,
                root_path: r.get(1)?,
                commit_id: r.get(2)?,
                branch_id: r.get(3)?,
                label: r.get(4)?,
                files,
                created_at: r.get(6)?,
            });
        }
        return Ok(out);
    }
    let root_path = normalize_path(trimmed)?;
    let mut stmt = conn.prepare_cached(
        "SELECT id, root_path, commit_id, branch_id, label, manifest_json, created_at
         FROM vfs_snapshots
         WHERE root_path=?1
         ORDER BY created_at DESC, id DESC",
    )?;
    let mut rows = stmt.query([&root_path])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let raw: String = r.get(5)?;
        let files: Vec<VfsSnapshotEntry> = serde_json::from_str(&raw).unwrap_or_default();
        out.push(VfsSnapshotView {
            id: r.get(0)?,
            root_path: r.get(1)?,
            commit_id: r.get(2)?,
            branch_id: r.get(3)?,
            label: r.get(4)?,
            files,
            created_at: r.get(6)?,
        });
    }
    Ok(out)
}

pub fn get_snapshot(conn: &Connection, snap_id: VfsSnapshotId) -> Result<VfsSnapshotView> {
    conn.prepare_cached(
        "SELECT id, root_path, commit_id, branch_id, label, manifest_json, created_at
         FROM vfs_snapshots WHERE id=?1",
    )?
    .query_row([snap_id], |r| {
        let raw: String = r.get(5)?;
        let files: Vec<VfsSnapshotEntry> = serde_json::from_str(&raw).unwrap_or_default();
        Ok(VfsSnapshotView {
            id: r.get(0)?,
            root_path: r.get(1)?,
            commit_id: r.get(2)?,
            branch_id: r.get(3)?,
            label: r.get(4)?,
            files,
            created_at: r.get(6)?,
        })
    })
    .optional()?
    .ok_or_else(|| Error::not_found(format!("VFS snapshot not found: {snap_id}")))
}

pub fn restore_snapshot(
    tx: &mut DbTx<'_>,
    expected_root: Option<&str>,
    snap_id: VfsSnapshotId,
) -> Result<VfsSnapshotView> {
    let snap = get_snapshot(tx.conn, snap_id)?;
    let root_path = match expected_root {
        Some(r) => {
            let norm = normalize_path(r)?;
            if norm != snap.root_path {
                return Err(Error::bad(
                    "snapshot root_path does not match target VFS path",
                ));
            }
            norm
        }
        None => snap.root_path.clone(),
    };

    let is_single_file = stat(tx.conn, &root_path)?
        .is_some_and(|e| e.entry_type == "file")
        && snap.files.len() == 1
        && snap.files[0].path == base_name(&root_path);

    if is_single_file {
        let f = &snap.files[0];
        let hash = blobs::hex_decode_32(&f.content_hash)?;
        write_file_from_hash(tx, &root_path, &hash, f.byte_len, Some(&f.mime_type))?;
    } else {
        let prefix = if root_path == "/" {
            "/".to_owned()
        } else {
            format!("{root_path}/")
        };
        let mut target_paths = HashSet::new();
        for f in &snap.files {
            let full = normalize_path(&format!("{prefix}{}", f.path.trim_start_matches('/')))?;
            let hash = blobs::hex_decode_32(&f.content_hash)?;
            write_file_from_hash(tx, &full, &hash, f.byte_len, Some(&f.mime_type))?;
            target_paths.insert(full);
        }
        for e in list(tx.conn, &root_path, true)? {
            if e.entry_type == "file" && !target_paths.contains(&e.path) {
                remove(tx, &e.path, false)?;
            }
        }
    }

    create_snapshot(
        tx,
        &root_path,
        None,
        None,
        &format!(
            "Restored from {}",
            if snap.label.is_empty() {
                snap.id.to_string()
            } else {
                snap.label
            }
        ),
    )
}

/// Zero-copy CoW fork of a historical VFS snapshot into a new destination path.
pub fn fork_snapshot(
    tx: &mut DbTx<'_>,
    snap_id: VfsSnapshotId,
    raw_dest: &str,
) -> Result<usize> {
    let snap = get_snapshot(tx.conn, snap_id)?;
    let dest_wants_dir = raw_dest.trim().ends_with('/');
    let dest = normalize_path(raw_dest)?;
    if dest == "/" {
        return Err(Error::bad("cannot fork snapshot directly onto '/'"));
    }
    // Remove any existing destination tree/file first so fork never leaves stale merged files.
    if stat(tx.conn, &dest)?.is_some() {
        remove(tx, &dest, true)?;
    }
    let root_is_file = stat(tx.conn, &snap.root_path)?
        .is_some_and(|e| e.entry_type == "file");
    let single_file = !dest_wants_dir
        && snap.files.len() == 1
        && snap.files[0].path == base_name(&snap.root_path)
        && (root_is_file || snap.root_path.contains('.'));
    let mut count = 0usize;
    if single_file {
        let f = &snap.files[0];
        let hash = blobs::hex_decode_32(&f.content_hash)?;
        write_file_from_hash(tx, &dest, &hash, f.byte_len, Some(&f.mime_type))?;
        count = 1;
    } else {
        mkdir(tx, &dest)?;
        for f in &snap.files {
            let full = normalize_path(&format!("{dest}/{}", f.path.trim_start_matches('/')))?;
            let hash = blobs::hex_decode_32(&f.content_hash)?;
            write_file_from_hash(tx, &full, &hash, f.byte_len, Some(&f.mime_type))?;
            count += 1;
        }
    }
    Ok(count)
}

// =============================================================================
// Host `proc.exec(..., { vfsMount })` Checkout & Diff Sync-Back
// =============================================================================

pub const MAX_VFS_MOUNT_SYNC_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_VFS_MOUNT_SYNC_FILES: usize = 4096;

pub struct ExportedTreeData {
    pub dirs: Vec<String>,
    pub files: Vec<(String, [u8; 32], Vec<u8>)>,
    pub baseline: BTreeMap<String, [u8; 32]>,
}

/// Pure DB read: gathers directories and file blobs under `raw_vfs_dir` without doing host disk I/O
/// on the SQLite thread. Rejects single-file paths (only directories can be mounted).
pub fn collect_tree_for_export(conn: &Connection, raw_vfs_dir: &str) -> Result<ExportedTreeData> {
    let vfs_dir = normalize_path(raw_vfs_dir)?;
    if let Some(info) = stat(conn, &vfs_dir)?
        && info.entry_type == "file"
    {
        return Err(Error::bad(format!(
            "vfsMount path '{vfs_dir}' is a file; mount its parent directory instead"
        )));
    }
    let entries = list(conn, &vfs_dir, true)?;
    let prefix = if vfs_dir == "/" {
        "/".to_owned()
    } else {
        format!("{vfs_dir}/")
    };
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    let mut baseline = BTreeMap::new();
    for e in entries {
        let Some(rel) = e.path.strip_prefix(&prefix) else {
            continue;
        };
        if rel.is_empty()
            || !Path::new(rel)
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_)))
        {
            continue;
        }
        if e.entry_type == "dir" {
            dirs.push(rel.to_owned());
        } else if let Some(hex) = e.content_hash.as_deref() {
            let hash = blobs::hex_decode_32(hex)?;
            if let Some(bytes) = blobs::read_bytes(conn, &hash)? {
                baseline.insert(rel.to_owned(), hash);
                files.push((rel.to_owned(), hash, bytes));
            }
        }
    }
    Ok(ExportedTreeData {
        dirs,
        files,
        baseline,
    })
}

/// Pure host filesystem write (designed to run inside `tokio::task::spawn_blocking`).
pub fn write_exported_tree_to_dir(
    local_dir: &Path,
    dirs: &[String],
    files: &[(String, [u8; 32], Vec<u8>)],
) -> Result<()> {
    fs::create_dir_all(local_dir).map_err(|e| Error::internal(format!("mkdir vfsMount: {e}")))?;
    for rel in dirs {
        if !Path::new(rel)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
        {
            continue;
        }
        fs::create_dir_all(local_dir.join(rel))
            .map_err(|err| Error::internal(err.to_string()))?;
    }
    for (rel, _, bytes) in files {
        if !Path::new(rel)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
        {
            continue;
        }
        let target = local_dir.join(rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|err| Error::internal(err.to_string()))?;
        }
        fs::write(&target, bytes).map_err(|err| Error::internal(err.to_string()))?;
    }
    Ok(())
}

/// Async version that ensures any missing remote VFS blobs are pulled before checking out.
pub async fn ensure_subtree_blobs(app: &App, raw_vfs_dir: &str) -> Result<()> {
    let dir = normalize_path(raw_vfs_dir)?;
    let missing: Vec<([u8; 32], i64)> = app
        .db
        .call(move |s| {
            let entries = list(&s.conn, &dir, true)?;
            let mut out = Vec::new();
            for e in entries {
                if e.entry_type == "file"
                    && !e.local_present
                    && let Some(hex) = e.content_hash.as_deref()
                    && let Ok(h) = blobs::hex_decode_32(hex)
                {
                    out.push((h, e.byte_len));
                }
            }
            Ok(out)
        })
        .await?;
    for (h, len) in missing {
        app.cluster.ensure_blob_data(h, Some(len)).await?;
    }
    Ok(())
}

pub struct ScannedSyncBack {
    pub changed_files: Vec<(String, Vec<u8>)>,
    pub empty_dirs: Vec<String>,
    pub deleted_files: Vec<String>,
    pub skipped: usize,
}

fn rel_posix_of(root: &Path, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(root).ok()?;
    if !rel
        .components()
        .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }
    let s = rel
        .components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    (!s.is_empty()).then_some(s)
}

#[allow(clippy::too_many_arguments)]
fn walk_local_dir_bounded(
    root: &Path,
    dir: &Path,
    baseline: &BTreeMap<String, [u8; 32]>,
    seen_files: &mut std::collections::HashSet<String>,
    skipped_prefixes: &mut Vec<String>,
    changed_files: &mut Vec<(String, Vec<u8>)>,
    empty_dirs: &mut Vec<String>,
    total_bytes: &mut usize,
    total_files: &mut usize,
    skipped: &mut usize,
) -> Result<()> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Ok(());
    };
    let mut had_child = false;
    for entry in rd.flatten() {
        had_child = true;
        let path = entry.path();
        let name = entry.file_name();
        let name_s = name.to_string_lossy();
        let rel_opt = rel_posix_of(root, &path);
        if matches!(
            name_s.as_ref(),
            ".git" | "node_modules" | ".DS_Store" | "__pycache__"
        ) {
            if let Some(rel) = rel_opt {
                skipped_prefixes.push(rel);
            }
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            *skipped += 1;
            if let Some(rel) = rel_opt {
                skipped_prefixes.push(rel);
            }
            continue;
        }
        if meta.is_dir() {
            walk_local_dir_bounded(
                root,
                &path,
                baseline,
                seen_files,
                skipped_prefixes,
                changed_files,
                empty_dirs,
                total_bytes,
                total_files,
                skipped,
            )?;
        } else if meta.is_file() {
            let Some(rel) = rel_opt else {
                continue;
            };
            let flen = meta.len() as usize;
            if flen > MAX_VFS_FILE_BYTES || *total_files >= MAX_VFS_MOUNT_SYNC_FILES {
                *skipped += 1;
                skipped_prefixes.push(rel);
                continue;
            }
            *total_files += 1;
            seen_files.insert(rel.clone());
            let Ok(bytes) = fs::read(&path) else {
                *skipped += 1;
                skipped_prefixes.push(rel);
                continue;
            };
            let h = *blake3::hash(&bytes).as_bytes();
            if baseline.get(&rel) != Some(&h) {
                if total_bytes.saturating_add(bytes.len()) > MAX_VFS_MOUNT_SYNC_BYTES {
                    *skipped += 1;
                    skipped_prefixes.push(rel);
                    continue;
                }
                *total_bytes += bytes.len();
                changed_files.push((rel, bytes));
            }
        }
    }
    if !had_child && dir != root
        && let Some(rel) = rel_posix_of(root, dir)
    {
        empty_dirs.push(rel);
    }
    Ok(())
}

/// Pure host filesystem scan & hash (designed to run inside `tokio::task::spawn_blocking`
/// OUTSIDE SQLite's writer lock). Tracks skipped paths/prefixes so ignored or oversized files
/// are NEVER mistakenly deleted from VFS.
pub fn scan_local_dir_for_sync(
    local_dir: &Path,
    baseline: &BTreeMap<String, [u8; 32]>,
) -> Result<ScannedSyncBack> {
    let mut seen_files = std::collections::HashSet::new();
    let mut skipped_prefixes = Vec::new();
    let mut changed_files = Vec::new();
    let mut empty_dirs = Vec::new();
    let mut total_bytes = 0usize;
    let mut total_files = 0usize;
    let mut skipped = 0usize;

    walk_local_dir_bounded(
        local_dir,
        local_dir,
        baseline,
        &mut seen_files,
        &mut skipped_prefixes,
        &mut changed_files,
        &mut empty_dirs,
        &mut total_bytes,
        &mut total_files,
        &mut skipped,
    )?;

    let is_skipped = |rel: &str| {
        skipped_prefixes.iter().any(|p| {
            rel == p
                || (rel.len() > p.len()
                    && rel.starts_with(p.as_str())
                    && rel.as_bytes()[p.len()] == b'/')
        })
    };

    let mut deleted_files = Vec::new();
    for rel in baseline.keys() {
        if !seen_files.contains(rel) && !is_skipped(rel) {
            deleted_files.push(rel.clone());
        }
    }
    Ok(ScannedSyncBack {
        changed_files,
        empty_dirs,
        deleted_files,
        skipped,
    })
}

/// Applies a pre-scanned diff into VFS inside a DB write transaction.
/// Runs deletions BEFORE writes so replacing a file with a directory (or vice-versa) succeeds cleanly.
pub fn apply_scanned_sync_back(
    tx: &mut DbTx<'_>,
    raw_vfs_dir: &str,
    scan: ScannedSyncBack,
) -> Result<VfsSyncBackReport> {
    let vfs_dir = normalize_path(raw_vfs_dir)?;
    let join_vfs = |rel: &str| {
        if vfs_dir == "/" {
            format!("/{rel}")
        } else {
            format!("{vfs_dir}/{rel}")
        }
    };
    let mut report = VfsSyncBackReport {
        written: 0,
        deleted: 0,
        skipped: scan.skipped,
    };
    // 1. Apply deletions FIRST to avoid file <-> dir path collisions.
    for rel in &scan.deleted_files {
        remove(tx, &join_vfs(rel), false)?;
        report.deleted += 1;
    }
    // 2. Materialize newly created empty directories.
    for rel in &scan.empty_dirs {
        let p = join_vfs(rel);
        if stat(tx.conn, &p)?.is_none() {
            mkdir(tx, &p)?;
        }
    }
    // 3. Apply changed/new files (resolving any remaining file<->dir collision cleanly).
    for (rel, bytes) in &scan.changed_files {
        let p = join_vfs(rel);
        if let Some(existing) = stat(tx.conn, &p)?
            && existing.entry_type == "dir"
        {
            remove(tx, &p, true)?;
        }
        write_file(tx, &p, bytes, None)?;
        report.written += 1;
    }
    Ok(report)
}

// =============================================================================
// Global Skills Catalog (3-tier progressive disclosure built on VFS `/skills/<name>/...`)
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
        let mut max_updated = 0i64;
        let mut hasher = blake3::Hasher::new();
        let mut rel_paths = Vec::with_capacity(files.len());
        let mut skill_md_text = String::new();
        let mut skill_md_hash = String::new();
        let prefix = format!("/skills/{dir_name}/");

        for f in &files {
            max_updated = max_updated.max(f.updated_at);
            let rel = f.path.strip_prefix(&prefix).unwrap_or(&f.name);
            rel_paths.push(rel.to_owned());
            hasher.update(rel.as_bytes());
            hasher.update(b"\0");
            if let Some(h) = f.content_hash.as_deref() {
                hasher.update(h.as_bytes());
            }
            hasher.update(b"\0");
            if rel.eq_ignore_ascii_case("SKILL.md") {
                if let Some(h) = f.content_hash.as_deref() {
                    skill_md_hash = h.to_owned();
                }
                if let Ok((_, bytes)) = read_file(conn, &f.path) {
                    skill_md_text = String::from_utf8_lossy(&bytes).into_owned();
                }
            }
        }

        let (parsed_name, description) = parse_skill_md_meta(&skill_md_text, &dir_name);
        let display_name = if parsed_name != dir_name {
            Some(parsed_name)
        } else {
            None
        };
        skills.push(SkillSummary {
            name: dir_name.clone(),
            display_name,
            description,
            path: format!("/skills/{dir_name}"),
            content_hash: hasher.finalize().to_hex().to_string(),
            skill_md_hash,
            updated_at: max_updated,
            files: rel_paths,
        });
    }
    Ok(skills)
}

/// Pulls any missing synced `SKILL.md` blobs (>64 KiB) before building the L1 catalog.
pub async fn ensure_skills_md_blobs(app: &App) {
    let missing: Vec<([u8; 32], i64)> = app
        .db
        .call(|s| {
            let entries = list(&s.conn, "/skills", true)?;
            let mut out = Vec::new();
            for e in entries {
                if e.entry_type == "file"
                    && !e.local_present
                    && e.name.eq_ignore_ascii_case("SKILL.md")
                    && let Some(hex) = e.content_hash.as_deref()
                    && let Ok(h) = blobs::hex_decode_32(hex)
                {
                    out.push((h, e.byte_len));
                }
            }
            Ok(out)
        })
        .await
        .unwrap_or_default();
    for (h, len) in missing {
        let _ = app.cluster.ensure_blob_data(h, Some(len)).await;
    }
}

/// L1 catalog fingerprint: hashes only L1 metadata (`name`, `display_name`, `description`, `SKILL.md` hash)
/// so L3 helper script edits do not spuriously trigger L1 catalog deltas.
pub fn skills_catalog_fingerprint(skills: &[SkillSummary]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-skills-v2\0");
    for s in skills {
        h.update(s.name.as_bytes());
        h.update(b"\0");
        if let Some(dn) = s.display_name.as_deref() {
            h.update(dn.as_bytes());
        }
        h.update(b"\0");
        h.update(s.description.as_bytes());
        h.update(b"\0");
        h.update(s.skill_md_hash.as_bytes());
        h.update(b"\0");
    }
    h.finalize().to_hex().to_string()
}

// =============================================================================
// HTTP Routes (`/vfs/*` and `/skills/*`)
// =============================================================================

pub fn routes() -> Router<App> {
    const MAX_VFS_WRITE_BODY_BYTES: usize = 68 * 1024 * 1024;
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
        .route(
            "/vfs/snapshots",
            get(api_vfs_list_snapshots).post(api_vfs_create_snapshot),
        )
        .route("/vfs/snapshots/{snap_id}", get(api_vfs_get_snapshot))
        .route(
            "/vfs/snapshots/{snap_id}/restore",
            post(api_vfs_restore_snapshot),
        )
        .route(
            "/vfs/snapshots/{snap_id}/fork",
            post(api_vfs_fork_snapshot),
        )
        .route("/vfs/import-nodefs", post(api_vfs_import_nodefs))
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
    let (info, bytes) = ensure_and_read_file(&app, &q.path).await?;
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
    let info = app
        .db
        .write(
            move |tx| write_file(tx, &req.path, &bytes, req.mime_type.as_deref()),
            move |s, info| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &info.path, "content_hash": &info.content_hash, "op": "write" }),
                );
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
    let copied = app
        .db
        .write(
            move |tx| copy_tree(tx, &req.from, &req.to),
            move |s, copied| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &to_evt, "op": "copy", "count": copied }),
                );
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
    let moved = app
        .db
        .write(
            move |tx| move_tree(tx, &req.from, &req.to),
            move |s, moved| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "from": &from_evt, "path": &to_evt, "op": "move", "count": moved }),
                );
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
    let info = app
        .db
        .call({
            let p = path.clone();
            move |s| {
                stat(&s.conn, &p)?
                    .filter(|e| e.entry_type == "file")
                    .ok_or_else(|| Error::not_found(format!("VFS file not found: {p}")))
            }
        })
        .await?;
    let Some(hex) = info.content_hash.as_deref() else {
        return Err(Error::not_found(format!("VFS file has no blob: {path}")));
    };
    let hash = blobs::hex_decode_32(hex)?;
    app.cluster
        .ensure_blob_data(hash, Some(info.byte_len))
        .await?;
    let total_len = app
        .db
        .call(move |s| {
            blobs::lookup_blob_meta(&s.conn, &hash)?
                .map(|(_, len)| len)
                .ok_or_else(|| Error::not_found("VFS blob not found"))
        })
        .await?;
    Ok(blobs::stream_blob_http_response(
        app.db,
        hash,
        total_len,
        &info.mime_type,
        "no-cache",
        None,
    ))
}

#[derive(Deserialize)]
struct SnapListQuery {
    path: String,
}

async fn api_vfs_list_snapshots(
    State(app): State<App>,
    Query(q): Query<SnapListQuery>,
) -> Result<Json<Value>> {
    let snapshots = app
        .db
        .call(move |s| list_snapshots(&s.conn, &q.path))
        .await?;
    Ok(Json(json!({ "snapshots": snapshots })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateSnapReq {
    path: String,
    #[serde(default)]
    label: String,
    #[serde(default)]
    branch_id: Option<BranchId>,
    #[serde(default)]
    commit_id: Option<CommitId>,
}

async fn api_vfs_create_snapshot(
    State(app): State<App>,
    Json(req): Json<CreateSnapReq>,
) -> Result<(StatusCode, Json<VfsSnapshotView>)> {
    let snap = app
        .db
        .write(
            move |tx| {
                create_snapshot(tx, &req.path, req.commit_id, req.branch_id, &req.label)
            },
            |s, snap| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &snap.root_path, "op": "snapshot", "snapshot_id": snap.id }),
                );
                Ok(snap)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(snap)))
}

async fn api_vfs_get_snapshot(
    State(app): State<App>,
    AxumPath(snap_id): AxumPath<VfsSnapshotId>,
) -> Result<Json<Value>> {
    let snap = app
        .db
        .call(move |s| get_snapshot(&s.conn, snap_id))
        .await?;
    // Ensure all snapshot file blobs are available locally before returning contents
    for f in &snap.files {
        if let Ok(h) = blobs::hex_decode_32(&f.content_hash) {
            let _ = app.cluster.ensure_blob_data(h, Some(f.byte_len)).await;
        }
    }
    let contents = app
        .db
        .call({
            let snap_c = snap.clone();
            move |s| {
                let mut map = BTreeMap::new();
                for f in &snap_c.files {
                    if let Ok(h) = blobs::hex_decode_32(&f.content_hash)
                        && let Ok(Some(bytes)) = blobs::read_bytes(&s.conn, &h)
                        && let Ok(text) = String::from_utf8(bytes)
                    {
                        map.insert(f.path.clone(), text);
                    }
                }
                Ok(map)
            }
        })
        .await?;
    Ok(Json(json!({ "snapshot": snap, "contents": contents })))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RestoreSnapReq {
    #[serde(default)]
    path: Option<String>,
}

async fn api_vfs_restore_snapshot(
    State(app): State<App>,
    AxumPath(snap_id): AxumPath<VfsSnapshotId>,
    body: axum::body::Bytes,
) -> Result<Json<VfsSnapshotView>> {
    let req: RestoreSnapReq = if body.is_empty() {
        RestoreSnapReq::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    let snap_meta = app
        .db
        .call(move |s| get_snapshot(&s.conn, snap_id))
        .await?;
    for f in &snap_meta.files {
        let h = blobs::hex_decode_32(&f.content_hash)?;
        app.cluster.ensure_blob_data(h, Some(f.byte_len)).await?;
    }
    let restored = app
        .db
        .write(
            move |tx| restore_snapshot(tx, req.path.as_deref(), snap_id),
            |s, snap| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &snap.root_path, "op": "restore", "snapshot_id": snap.id }),
                );
                if let Some(bid_art) = artifact_block_id_for_path(&snap.root_path) {
                    s.publish_global("block.updated", json!({ "block_id": bid_art }));
                }
                if snap.root_path.starts_with("/skills") {
                    s.publish_global("skills.updated", json!({ "path": &snap.root_path }));
                }
                Ok(snap)
            },
        )
        .await?;
    Ok(Json(restored))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkSnapReq {
    dest_path: String,
}

async fn api_vfs_fork_snapshot(
    State(app): State<App>,
    AxumPath(snap_id): AxumPath<VfsSnapshotId>,
    Json(req): Json<ForkSnapReq>,
) -> Result<(StatusCode, Json<Value>)> {
    let snap_meta = app
        .db
        .call(move |s| get_snapshot(&s.conn, snap_id))
        .await?;
    for f in &snap_meta.files {
        let h = blobs::hex_decode_32(&f.content_hash)?;
        app.cluster.ensure_blob_data(h, Some(f.byte_len)).await?;
    }
    let dest = normalize_path(&req.dest_path)?;
    let raw_dest = req.dest_path.clone();
    let dest_evt = dest.clone();
    let count = app
        .db
        .write(
            move |tx| fork_snapshot(tx, snap_id, &raw_dest),
            move |s, n| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &dest_evt, "op": "fork", "snapshot_id": snap_id }),
                );
                if let Some(bid_art) = artifact_block_id_for_path(&dest_evt) {
                    s.publish_global("block.updated", json!({ "block_id": bid_art }));
                }
                if dest_evt.starts_with("/skills") {
                    s.publish_global("skills.updated", json!({ "path": &dest_evt }));
                }
                Ok(n)
            },
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "snapshot_id": snap_id, "dest_path": dest, "count": count })),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportNodefsReq {
    node: String,
    source_path: String,
    #[serde(default)]
    vfs_path: Option<String>,
}

async fn api_vfs_import_nodefs(
    State(app): State<App>,
    Json(req): Json<ImportNodefsReq>,
) -> Result<(StatusCode, Json<VfsEntryInfo>)> {
    let (mime_hint, bytes) =
        crate::api::read_host_node_file(&app, &req.node, &req.source_path).await?;
    let filename = req
        .source_path
        .rsplit(['/', '\\'])
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("imported.bin");
    let target_vfs = match req.vfs_path.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(p) => normalize_path(p)?,
        None => normalize_path(&format!("/files/{filename}"))?,
    };
    let info = app
        .db
        .write(
            move |tx| write_file(tx, &target_vfs, &bytes, Some(&mime_hint)),
            |s, info| {
                s.publish_global(
                    "vfs.updated",
                    json!({ "path": &info.path, "content_hash": &info.content_hash, "op": "import_nodefs" }),
                );
                Ok(info)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(info)))
}

async fn api_list_skills(State(app): State<App>) -> Result<Json<Value>> {
    ensure_skills_md_blobs(&app).await;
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
    let _ = ensure_subtree_blobs(&app, &format!("/skills/{name}")).await;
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
                        "content_hash": info.content_hash,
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
