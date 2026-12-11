use std::collections::HashSet;

use axum::body::Bytes;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    App, Error, Result, blobs,
    id::{EntryId, RevisionId},
    store::DbTx,
};
use blobs::{PreparedBlob, ResolvedBlobRef};
use projection::{Location, Node, child, children, is_dir, locate};

mod command;
mod merge;
mod mount;
mod projection;
mod routes;
mod skills;
mod snapshot;

pub(crate) use command::reap_receipts;
pub use mount::{MountBaseline, export_mount, sync_back_mount};
pub(crate) use projection::directory_member_page;
pub use projection::{check_destination, resolve_entry_id};
pub use routes::routes;
pub(crate) use skills::{SkillCache, SkillCatalog, ensure_skills_md_blobs};
pub use snapshot::{
    create_snapshot, fork_snapshot, get_snapshot, list_snapshots, restore_snapshot,
};

pub const MAX_VFS_FILE_BYTES: usize = blobs::MAX_BLOB_BYTES;
const MAX_PATH: usize = 4096;
const MAX_ENTRIES: usize = 4096;
const MAX_TREE_BYTES: usize = 128 * 1024 * 1024;
const MAX_METADATA: usize = 8 * 1024 * 1024;
pub(crate) const MAX_HEADS: usize = 64;

#[derive(Serialize, Default)]
pub struct VfsSyncBackReport {
    pub written: usize,
    pub deleted: usize,
    pub skipped: usize,
    pub conflicts: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct VfsEntryInfo {
    pub entry_id: Option<EntryId>,
    pub parent_id: Option<EntryId>,
    pub path: String,
    pub parent_dir: String,
    pub name: String,
    pub entry_type: String,
    pub mime_type: String,
    pub revision_id: Option<RevisionId>,
    pub heads: Vec<RevisionId>,
    pub heads_truncated: bool,
    pub content_hash: Option<String>,
    pub byte_len: i64,
    pub local_present: bool,
    pub place_ts: String,
    pub meta_json: Value,
    pub updated_at: i64,
}

#[derive(Serialize)]
pub(crate) struct WrittenFile {
    #[serde(flatten)]
    pub entry: VfsEntryInfo,
    pub new_revision: RevisionId,
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control)
    {
        return Err(Error::bad(
            "invalid VFS name (expected one segment of 1..255 bytes without controls, slashes, '.' or '..')",
        ));
    }
    Ok(())
}

pub fn normalize_path(path: &str) -> Result<String> {
    if path.len() > MAX_PATH {
        return Err(Error::bad("VFS path exceeds 4096 bytes"));
    }
    let mut out = String::with_capacity(path.len());
    for name in path.split('/').filter(|s| !s.is_empty()) {
        validate_name(name)?;
        out.push('/');
        out.push_str(name);
    }
    if out.len() > MAX_PATH {
        return Err(Error::bad("VFS path exceeds 4096 bytes"));
    }
    if out.is_empty() {
        out.push('/');
    }
    Ok(out)
}

pub fn base_name(path: &str) -> String {
    if path == "/" {
        "/".into()
    } else {
        path.rsplit('/').next().unwrap_or(path).into()
    }
}

fn parent_path(path: &str) -> &str {
    path.rsplit_once('/')
        .map(|(p, _)| p)
        .filter(|p| !p.is_empty())
        .unwrap_or("/")
}

fn join(dir: &str, name: &str) -> String {
    format!("{}/{name}", dir.trim_end_matches('/'))
}

pub fn guess_mime(path: &str) -> &'static str {
    match path
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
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

fn check_count(entries: usize) -> Result<()> {
    if entries > MAX_ENTRIES {
        Err(Error::bad("VFS traversal exceeds 4096 entries"))
    } else {
        Ok(())
    }
}

fn info(conn: &Connection, loc: Location, path: String) -> Result<VfsEntryInfo> {
    let mut out = VfsEntryInfo {
        entry_id: loc.id(),
        parent_id: None,
        parent_dir: parent_path(&path).into(),
        name: base_name(&path),
        path,
        entry_type: "dir".into(),
        mime_type: "inode/directory".into(),
        revision_id: None,
        heads: vec![],
        heads_truncated: false,
        content_hash: None,
        byte_len: 0,
        local_present: true,
        place_ts: String::new(),
        meta_json: json!({}),
        updated_at: 0,
    };
    let Some(id) = loc.id() else { return Ok(out) };
    let mut stmt = conn.prepare_cached("SELECT e.parent_id,e.kind,e.place_ts,e.updated_at,e.mime_type,CASE WHEN length(CAST(e.meta_json AS BLOB))<=65536 THEN e.meta_json END,h.revision_id,r.blob_hash,r.byte_len,r.mime_type,EXISTS(SELECT 1 FROM blob_refs proof JOIN blobs b ON b.content_hash=proof.blob_hash AND b.byte_len=proof.byte_len WHERE proof.owner_kind='revision' AND proof.owner_id=r.id AND proof.slot='' AND proof.scope='workspace' AND proof.blob_hash=r.blob_hash AND proof.byte_len=r.byte_len) FROM entries e LEFT JOIN entry_heads h ON h.entry_id=e.id LEFT JOIN entry_revisions r ON r.id=h.revision_id AND r.entry_id=e.id WHERE e.id=?1 AND e.deleted=0 ORDER BY h.revision_id LIMIT ?2")?;
    let mut rows = stmt.query(params![id, MAX_HEADS as i64 + 1])?;
    let r = rows
        .next()?
        .ok_or_else(|| Error::not_found("VFS entry missing"))?;
    out.parent_id = r.get(0)?;
    out.entry_type = r.get(1)?;
    out.place_ts = r.get(2)?;
    out.updated_at = r.get(3)?;
    out.mime_type = r.get(4)?;
    out.meta_json = r
        .get::<_, Option<String>>(5)?
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or(Value::Null);
    if let Some(rev) = r.get::<_, Option<RevisionId>>(6)? {
        out.revision_id = Some(rev);
        out.heads.push(rev);
        let hash: Option<[u8; 32]> = r.get(7)?;
        out.content_hash = hash.as_ref().map(|h| blobs::hex_encode(h));
        out.byte_len = r.get::<_, Option<i64>>(8)?.unwrap_or(0);
        if let Some(m) = r.get::<_, Option<String>>(9)? {
            out.mime_type = m;
        }
        out.local_present = r.get(10)?;
        while let Some(r) = rows.next()? {
            out.heads.push(r.get(6)?);
        }
        out.heads_truncated = truncate_heads(&mut out.heads);
        if out.heads.len() > 1 {
            out.revision_id = None;
            out.content_hash = None;
            out.byte_len = 0;
            out.local_present = false;
        }
    }
    Ok(out)
}

pub fn stat(conn: &Connection, raw: &str) -> Result<Option<VfsEntryInfo>> {
    let path = normalize_path(raw)?;
    locate(conn, &path)?
        .map(|loc| info(conn, loc, path))
        .transpose()
}

pub fn stat_by_id(conn: &Connection, id: EntryId) -> Result<Option<VfsEntryInfo>> {
    projection::path_for_id(conn, id)?
        .map(|(path, loc)| info(conn, loc, path))
        .transpose()
}

pub(crate) fn truncate_heads<T>(heads: &mut Vec<T>) -> bool {
    let truncated = heads.len() > MAX_HEADS;
    heads.truncate(MAX_HEADS);
    truncated
}

pub(crate) fn entry_heads(conn: &Connection, id: EntryId) -> Result<(Vec<RevisionId>, bool)> {
    let mut heads = conn
        .prepare_cached(
            "SELECT revision_id FROM entry_heads WHERE entry_id=?1 ORDER BY revision_id LIMIT ?2",
        )?
        .query_map(params![id, MAX_HEADS as i64 + 1], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let truncated = truncate_heads(&mut heads);
    Ok((heads, truncated))
}

fn conflict(entry: Option<EntryId>, heads: &[RevisionId], heads_truncated: bool) -> Error {
    Error::conflict_details(
        "base or merge parents do not match the current heads",
        [
            ("entry_id".into(), json!(entry)),
            ("heads".into(), json!(heads)),
            ("heads_truncated".into(), json!(heads_truncated)),
            (
                "merge_hint".into(),
                json!(
                    "Use the sole current head as base_revision, or select 2 to 64 current heads to merge."
                ),
            ),
        ]
        .into_iter()
        .collect(),
    )
}

pub(crate) fn merge_parents(mut ids: Vec<RevisionId>) -> Result<Vec<RevisionId>> {
    if !(2..=MAX_HEADS).contains(&ids.len()) {
        return Err(Error::bad("parent_ids must contain 2 to 64 revisions"));
    }
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error::bad("merge parents must be distinct"));
    }
    Ok(ids)
}

pub(crate) fn check_parents(
    conn: &Connection,
    id: Option<EntryId>,
    parents: &[RevisionId],
) -> Result<()> {
    let Some(id) = id else {
        return if parents.is_empty() {
            Ok(())
        } else {
            Err(conflict(None, &[], false))
        };
    };
    let valid = match parents {
        [base] => conn
            .prepare_cached(
                "SELECT 1 FROM entry_heads WHERE entry_id=?1 AND revision_id=?2
             AND NOT EXISTS (SELECT 1 FROM entry_heads WHERE entry_id=?1 AND revision_id<>?2)",
            )?
            .exists(params![id, base])?,
        parents if (2..=MAX_HEADS).contains(&parents.len()) => {
            // Use the indexed full set even when a selected head is outside the read preview.
            let matched: i64 = conn.prepare_cached(
                "SELECT count(*) FROM entry_heads WHERE entry_id=?1 AND revision_id IN (SELECT value FROM json_each(?2))",
            )?.query_row(params![id, json!(parents)], |r| r.get(0))?;
            matched == parents.len() as i64
        }
        _ => false,
    };
    if !valid {
        let (heads, truncated) = entry_heads(conn, id)?;
        return Err(conflict(Some(id), &heads, truncated));
    }
    Ok(())
}

pub(crate) fn single_revision(
    entry: Option<EntryId>,
    heads: &[RevisionId],
    truncated: bool,
) -> Result<RevisionId> {
    match heads {
        [head] if !truncated => Ok(*head),
        _ => Err(conflict(entry, heads, truncated)),
    }
}

fn current_revision(e: &VfsEntryInfo) -> Result<RevisionId> {
    single_revision(e.entry_id, &e.heads, e.heads_truncated)
}

fn insert_entry(
    tx: &mut DbTx<'_>,
    parent: Location,
    name: &str,
    kind: &str,
    mime: &str,
    meta: &Value,
) -> Result<EntryId> {
    validate_name(name)?;
    if parent.node == Node::Recovered {
        return Err(Error::bad(
            "move recovered entries into a physical directory before adding siblings",
        ));
    }
    let id = EntryId::new()?;
    let ts = tx.tick_hlc()?;
    let now = crate::utc::now_ms();
    tx.prepare_cached("INSERT INTO entries(id,parent_id,name,place_ts,kind,mime_type,meta_json,meta_ts,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?4,?8,?8)")?.execute(params![id,parent.id(),name,ts,kind,mime,meta,now])?;
    tx.stage_graph();
    Ok(id)
}

fn ensure_dir(tx: &mut DbTx<'_>, path: &str) -> Result<Location> {
    let mut at = Location::ROOT;
    for name in path.split('/').filter(|n| !n.is_empty()) {
        at = if let Some(c) = child(tx.conn, at, name)? {
            if !is_dir(tx.conn, c)? {
                return Err(Error::conflict("VFS parent is not a directory"));
            }
            c
        } else {
            let id = insert_entry(tx, at, name, "dir", "inode/directory", &json!({}))?;
            at.descend(id)
        };
    }
    Ok(at)
}

pub fn mkdir(tx: &mut DbTx<'_>, raw: &str) -> Result<VfsEntryInfo> {
    let path = normalize_path(raw)?;
    let loc = ensure_dir(tx, &path)?;
    info(tx.conn, loc, path)
}

fn read_revision(
    conn: &Connection,
    entry: EntryId,
    rev: RevisionId,
) -> Result<(Option<ResolvedBlobRef>, Value)> {
    let (hash,payload):(Option<[u8;32]>,Option<String>)=conn.prepare_cached("SELECT blob_hash,CASE WHEN length(CAST(payload_json AS BLOB))<=65536 THEN payload_json END FROM entry_revisions WHERE id=? AND entry_id=?")?.query_row(params![rev,entry],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let reference = if let Some(hash) = hash {
        Some(
            blobs::lookup_ref(conn, "revision", rev.as_str(), "")?
                .filter(|b| b.hash == hash)
                .ok_or_else(|| Error::conflict("revision blob reference missing"))?,
        )
    } else {
        None
    };
    let payload = serde_json::from_str(
        &payload.ok_or_else(|| Error::bad("revision payload exceeds 64 KiB"))?,
    )
    .map_err(|_| Error::conflict("invalid revision payload"))?;
    Ok((reference, payload))
}

pub(crate) struct RevisionRow<'a> {
    pub id: RevisionId,
    pub entry: EntryId,
    pub parents: &'a [RevisionId],
    pub hash: Option<&'a [u8; 32]>,
    pub byte_len: i64,
    pub mime: &'a str,
    pub payload: &'a str,
    pub author: &'a str,
    pub created_at: i64,
}

impl RevisionRow<'_> {
    pub fn append(self, tx: &DbTx<'_>) -> Result<()> {
        let mut parents = self.parents.to_vec();
        parents.sort_unstable();
        tx.prepare_cached("INSERT INTO entry_revisions(id,entry_id,parent_ids_json,blob_hash,byte_len,mime_type,payload_json,author_principal,created_at) VALUES(?,?,?,?,?,?,?,?,?)")?.execute(params![self.id,self.entry,json!(parents),self.hash,self.byte_len,self.mime,self.payload,self.author,self.created_at])?;
        for parent in parents {
            tx.prepare_cached("DELETE FROM entry_heads WHERE entry_id=? AND revision_id=?")?
                .execute((self.entry, parent))?;
        }
        tx.prepare_cached("INSERT INTO entry_heads(entry_id,revision_id) VALUES(?,?)")?
            .execute((self.entry, self.id))?;
        tx.prepare_cached("UPDATE entries SET updated_at=max(updated_at,?) WHERE id=?")?
            .execute((self.created_at, self.entry))?;
        Ok(())
    }
}

fn append_revision(
    tx: &mut DbTx<'_>,
    id: EntryId,
    parents: &[RevisionId],
    blob: Option<&ResolvedBlobRef>,
    payload: &Value,
    mime: &str,
    principal: &str,
) -> Result<RevisionId> {
    let rev = RevisionId::new()?;
    RevisionRow {
        id: rev,
        entry: id,
        parents,
        hash: blob.map(|b| &b.hash),
        byte_len: blob.map_or(0, |b| b.byte_len),
        mime,
        payload: &payload.to_string(),
        author: principal,
        created_at: crate::utc::now_ms(),
    }
    .append(tx)?;
    if let Some(blob) = blob {
        blobs::put_ref(tx, "revision", rev.as_str(), "", blob, "workspace")?;
    }
    tx.stage_graph();
    Ok(rev)
}

pub async fn prepare_file(bytes: Vec<u8>) -> Result<PreparedBlob> {
    blobs::prepare(bytes.into()).await
}

pub(crate) fn write_prepared_as(
    tx: &mut DbTx<'_>,
    path: &str,
    bytes: &PreparedBlob,
    mime: Option<&str>,
    parents: &[RevisionId],
    principal: &str,
) -> Result<WrittenFile> {
    let source = ResolvedBlobRef {
        hash: *bytes.hash(),
        byte_len: bytes.len() as i64,
        mime_type: mime.unwrap_or_else(|| guess_mime(path)).into(),
        filename: base_name(path),
    };
    blobs::require_workspace_write(tx, principal)?;
    blobs::store_prepared(tx.conn, bytes)?;
    write_file_from_source_as(tx, path, &source, parents, principal)
}

pub fn write_file_from_source(
    tx: &mut DbTx<'_>,
    raw: &str,
    source: &ResolvedBlobRef,
    parents: &[RevisionId],
) -> Result<VfsEntryInfo> {
    Ok(write_file_from_source_as(tx, raw, source, parents, crate::media::LOCAL_PRINCIPAL)?.entry)
}

fn write_file_from_source_as(
    tx: &mut DbTx<'_>,
    raw: &str,
    source: &ResolvedBlobRef,
    parents: &[RevisionId],
    principal: &str,
) -> Result<WrittenFile> {
    blobs::require_workspace_write(tx, principal)?;
    let path = normalize_path(raw)?;
    if source.byte_len < 0 || source.byte_len as u64 > MAX_VFS_FILE_BYTES as u64 {
        return Err(Error::bad("VFS file exceeds its byte budget"));
    }
    if source.mime_type.len() > 255
        || source.mime_type.chars().any(char::is_control)
        || source.mime_type.parse::<mime::Mime>().is_err()
    {
        return Err(Error::bad("invalid file MIME type"));
    }
    let name = base_name(&path);
    let parent = ensure_dir(tx, parent_path(&path))?;
    let loc = if let Some(existing) = locate(tx.conn, &path)? {
        let id = existing.id();
        if !tx
            .prepare_cached("SELECT 1 FROM entries WHERE id=?1 AND kind='file' AND deleted=0")?
            .exists([id])?
        {
            return Err(Error::conflict("destination is not a file"));
        }
        check_parents(tx, id, parents)?;
        existing
    } else {
        check_parents(tx, None, parents)?;
        parent.descend(insert_entry(
            tx,
            parent,
            &name,
            "file",
            &source.mime_type,
            &json!({}),
        )?)
    };
    let reference = ResolvedBlobRef {
        filename: name,
        ..source.clone()
    };
    let new_revision = append_revision(
        tx,
        loc.id().unwrap(),
        parents,
        Some(&reference),
        &json!({}),
        &reference.mime_type,
        principal,
    )?;
    Ok(WrittenFile {
        entry: info(tx.conn, loc, path)?,
        new_revision,
    })
}

async fn get_readable_file(
    app: &App,
    path: &str,
    principal: &str,
) -> Result<(VfsEntryInfo, [u8; 32])> {
    let path = normalize_path(path)?;
    let actor = principal.to_owned();
    let e = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor)?;
            stat(&s.conn, &path)?.ok_or_else(|| Error::not_found("VFS file not found"))
        })
        .await?;
    if e.entry_type != "file" {
        return Err(Error::bad("expected a VFS file"));
    }
    current_revision(&e)?;
    let hash = blobs::hex_decode_32(
        e.content_hash
            .as_deref()
            .ok_or_else(|| Error::conflict("file revision has no bytes"))?,
    )?;
    Ok((e, hash))
}

async fn hydrate(app: &App, entry: &VfsEntryInfo, hash: [u8; 32]) -> Result<()> {
    if !entry.local_present {
        app.cluster
            .ensure_blob_ref("revision", current_revision(entry)?.as_str(), "", hash)
            .await?;
    }
    Ok(())
}

pub async fn ensure_and_read_file(
    app: &App,
    path: &str,
    max_bytes: usize,
) -> Result<(VfsEntryInfo, Bytes)> {
    let (mut e, hash) = get_readable_file(app, path, crate::media::LOCAL_PRINCIPAL).await?;
    if e.byte_len < 0 || e.byte_len as u64 > max_bytes as u64 {
        return Err(Error::bad("VFS file exceeds the requested byte budget"));
    }
    hydrate(app, &e, hash).await?;
    let source = blobs::BlobSource::revision(current_revision(&e)?);
    let bytes = app
        .db
        .call(move |s| {
            let bound = blobs::resolve_source(&s.conn, &source, crate::media::LOCAL_PRINCIPAL)?;
            if bound.hash != hash {
                return Err(Error::conflict("file reference changed"));
            }
            blobs::read_exact_bounded(&s.conn, &hash, max_bytes)?
                .ok_or_else(|| Error::conflict("file bytes unavailable locally"))
        })
        .await?;
    e.local_present = true;
    Ok((e, bytes))
}

fn directory_page(
    conn: &Connection,
    after: Option<EntryId>,
) -> Result<(Vec<VfsEntryInfo>, Option<EntryId>)> {
    const PAGE: usize = 128;
    // SQLite's partial kind index orders each kind by local rowid. Seek in that
    // range using the previous directory's stable ID as the public cursor.
    let start = match after {
        None => 0,
        Some(id) => conn
            .prepare_cached("SELECT rowid FROM entries WHERE id=? AND kind='dir'")?
            .query_row([id], |row| row.get::<_, i64>(0))
            .optional()?
            .ok_or_else(|| {
                Error::conflict("directory cursor expired; restart the directory listing")
            })?,
    };
    let mut stmt = conn.prepare_cached("SELECT id FROM entries INDEXED BY entries_by_kind WHERE kind='dir' AND deleted=0 AND rowid>?1 ORDER BY rowid LIMIT ?2")?;
    let mut ids = stmt
        .query_map(params![start, PAGE as i64 + 1], |row| {
            row.get::<_, EntryId>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if ids.len() > PAGE {
        ids.pop();
        ids.last().copied()
    } else {
        None
    };
    let entries = ids
        .into_iter()
        .map(|id| stat_by_id(conn, id)?.ok_or_else(|| Error::not_found("directory not found")))
        .collect::<Result<Vec<_>>>()?;
    Ok((entries, next))
}

pub fn list(conn: &Connection, raw: &str, recursive: bool) -> Result<Vec<VfsEntryInfo>> {
    let path = normalize_path(raw)?;
    let Some(loc) = locate(conn, &path)? else {
        return Ok(Vec::new());
    };
    if !is_dir(conn, loc)? {
        return Err(Error::bad("expected a VFS directory"));
    }
    let mut stack = vec![(path, loc)];
    let mut out = Vec::new();
    let mut budget = 0;
    while let Some((dir, at)) = stack.pop() {
        for (name, c) in children(conn, at, MAX_ENTRIES - out.len())? {
            check_count(out.len() + 1)?;
            let path = join(&dir, &name);
            if path.len() > MAX_PATH {
                return Err(Error::bad("projected VFS path exceeds its byte budget"));
            }
            let e = info(conn, c, path.clone())?;
            budget += path.len() * 3
                + e.mime_type.len()
                + e.meta_json.to_string().len()
                + e.heads.len() * 32
                + 384;
            if budget > MAX_METADATA {
                return Err(Error::bad("VFS listing metadata exceeds 8 MiB"));
            }
            if recursive && e.entry_type == "dir" {
                stack.push((path, c));
            }
            out.push(e);
        }
    }
    out.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

pub fn glob(conn: &Connection, pattern: &str) -> Result<Vec<VfsEntryInfo>> {
    if pattern.len() > 256 {
        return Err(Error::bad("VFS glob exceeds 256 bytes"));
    }
    if pattern.is_empty() {
        return list(conn, "/", true);
    }
    let pat = normalize_path(pattern)?;
    let before = pat.split(['*', '?']).next().unwrap_or("");
    if before == pat {
        return Ok(stat(conn, &pat)?.into_iter().collect());
    }
    let root = parent_path(before);
    let mut tokens = Vec::new();
    let mut chars = pat.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '*' && chars.next_if_eq(&'*').is_some() {
            tokens.push('\0')
        } else {
            tokens.push(c)
        }
    }
    let mut entries = list(conn, root, true)?;
    let path_bytes: usize = entries.iter().map(|e| e.path.len()).sum();
    if path_bytes.saturating_mul(tokens.len()) > 16 * 1024 * 1024 {
        return Err(Error::bad("VFS glob exceeds its matching budget"));
    }
    entries.retain(|e| {
        let mut row = vec![false; tokens.len() + 1];
        row[0] = true;
        for (i, t) in tokens.iter().enumerate() {
            row[i + 1] = row[i] && matches!(t, '*' | '\0');
        }
        for c in e.path.chars() {
            let mut prev = row[0];
            row[0] = false;
            for (i, t) in tokens.iter().enumerate() {
                let old = row[i + 1];
                row[i + 1] = match t {
                    '\0' => row[i] || old,
                    '*' => row[i] || (old && c != '/'),
                    '?' => prev && c != '/',
                    literal => prev && *literal == c,
                };
                prev = old;
            }
        }
        *row.last().unwrap()
    });
    Ok(entries)
}

pub fn remove(tx: &mut DbTx<'_>, raw: &str, recursive: bool) -> Result<usize> {
    let path = normalize_path(raw)?;
    let Some(loc) = locate(tx.conn, &path)? else {
        return Ok(0);
    };
    let id = loc
        .id()
        .ok_or_else(|| Error::bad("cannot delete a virtual VFS directory"))?;
    let mut targets = vec![id];
    if is_dir(tx.conn, loc)? {
        let mut dirs = vec![id];
        let mut children = tx.prepare_cached(
            "SELECT id,kind FROM entries WHERE parent_id=? AND deleted=0 AND id IS NOT ? LIMIT ?",
        )?;
        while let Some(parent) = dirs.pop() {
            let limit = if recursive {
                MAX_ENTRIES + 1 - targets.len()
            } else {
                1
            };
            let mut rows = children.query(params![parent, loc.cut, limit as i64])?;
            while let Some(row) = rows.next()? {
                if !recursive {
                    return Err(Error::conflict("directory contains entries"));
                }
                check_count(targets.len() + 1)?;
                let child: EntryId = row.get(0)?;
                targets.push(child);
                if row.get_ref(1)?.as_str().is_ok_and(|k| k == "dir") {
                    dirs.push(child);
                }
            }
        }
    }
    let ts = tx.tick_hlc()?;
    let count=tx.prepare_cached("UPDATE entries SET deleted=1,deleted_ts=?2,updated_at=max(updated_at,?3) WHERE id IN (SELECT value FROM json_each(?1)) AND deleted=0")?
        .execute(params![json!(targets),ts,crate::utc::now_ms()])?;
    tx.stage_graph();
    Ok(count)
}

fn destination(tx: &mut DbTx<'_>, from: &str, to: &str) -> Result<(EntryId, Location, String)> {
    let id = locate(tx.conn, from)?
        .ok_or_else(|| Error::not_found("source entry missing"))?
        .id()
        .ok_or_else(|| Error::bad("cannot transfer a virtual directory"))?;
    if locate(tx.conn, to)?.is_some() {
        return Err(Error::conflict("destination already exists"));
    }
    let parent = ensure_dir(tx, parent_path(to))?;
    if parent.node == Node::Recovered {
        return Err(Error::bad("destination must be a physical directory"));
    }
    projection::reject_descendant(tx.conn, id, parent.id())?;
    Ok((id, parent, base_name(to)))
}

pub fn move_tree(tx: &mut DbTx<'_>, from: &str, to: &str) -> Result<usize> {
    let from = normalize_path(from)?;
    let to = normalize_path(to)?;
    let (id, parent, name) = destination(tx, &from, &to)?;
    let ts = tx.tick_hlc()?;
    let count=tx.prepare_cached("UPDATE entries SET parent_id=?1,name=?2,place_ts=?3,updated_at=max(updated_at,?4) WHERE id=?5 AND deleted=0")?.execute(params![parent.id(),name,ts,crate::utc::now_ms(),id])?;
    tx.stage_graph();
    Ok(count)
}

pub fn copy_tree(tx: &mut DbTx<'_>, from: &str, to: &str) -> Result<usize> {
    copy_tree_as(tx, from, to, crate::media::LOCAL_PRINCIPAL)
}

fn copy_tree_as(tx: &mut DbTx<'_>, from: &str, to: &str, principal: &str) -> Result<usize> {
    blobs::require_workspace_read(tx, principal)?;
    blobs::require_workspace_write(tx, principal)?;
    let from = normalize_path(from)?;
    let to = normalize_path(to)?;
    destination(tx, &from, &to)?;
    let manifest = snapshot::freeze(tx.conn, &from, false)?;
    snapshot::apply(tx, &manifest, &to, false, principal)
}
