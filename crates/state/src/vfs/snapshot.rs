use mygo_types::id::{BranchId, SnapshotId};
use std::collections::{BTreeMap, HashMap};

use super::*;
use crate::store::{Db, retention};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub path: String,
    pub entry_id: Option<EntryId>,
    pub kind: String,
    pub revision_id: Option<RevisionId>,
    pub content_hash: Option<String>,
    pub byte_len: i64,
    pub mime_type: String,
    pub meta_json: Value,
    pub payload_json: Value,
}

#[derive(Serialize)]
pub struct VfsSnapshotView {
    pub id: SnapshotId,
    pub root_entry_id: Option<EntryId>,
    pub root_path: String,
    pub root_kind: String,
    pub branch_id: Option<BranchId>,
    pub label: String,
    pub file_count: usize,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entries: Option<Vec<SnapshotEntry>>,
}

fn metadata_cost(e: &SnapshotEntry) -> usize {
    320 + e.path.len()
        + e.mime_type.len()
        + e.meta_json.to_string().len()
        + e.payload_json.to_string().len()
}

pub(super) fn freeze(
    conn: &Connection,
    path: &str,
    limit_bytes: bool,
) -> Result<Vec<SnapshotEntry>> {
    let root = stat(conn, path)?.ok_or_else(|| Error::not_found("snapshot source missing"))?;
    let nodes = if root.entry_type == "dir" {
        list(conn, path, true)?
    } else {
        vec![]
    };
    let mut entries = Vec::new();
    let mut total = 0usize;
    let mut metadata = 0usize;
    for e in std::iter::once(root).chain(nodes) {
        let relative = e
            .path
            .strip_prefix(path)
            .unwrap()
            .trim_start_matches('/')
            .to_owned();
        // The empty recovery directory is a navigation affordance, not a physical child.
        if e.entry_id.is_none() && !relative.is_empty() {
            continue;
        }
        if path == "/" && relative.starts_with("_recovered/") {
            return Err(Error::conflict(
                "move recovered entries to physical directories or select a recovered subtree",
            ));
        }
        if e.meta_json.is_null() {
            return Err(Error::bad("cannot snapshot omitted entry metadata"));
        }
        let mut record = SnapshotEntry {
            path: relative,
            entry_id: e.entry_id,
            kind: e.entry_type.clone(),
            revision_id: e.revision_id,
            content_hash: e.content_hash.clone(),
            byte_len: e.byte_len,
            mime_type: e.mime_type.clone(),
            meta_json: e.meta_json.clone(),
            payload_json: json!({}),
        };
        if record.kind != "dir" {
            let rev = current_revision(&e)?;
            record.payload_json = revision_payload(conn, e.entry_id.unwrap(), rev)?;
            if !(0..=MAX_VFS_FILE_BYTES as i64).contains(&record.byte_len) {
                return Err(Error::bad("invalid revision byte length"));
            }
            total = total.saturating_add(record.byte_len as usize);
        }
        check_count(entries.len() + 1)?;
        metadata += metadata_cost(&record);
        if metadata > MAX_METADATA
            || (limit_bytes && total.saturating_add(metadata) > MAX_TREE_BYTES)
        {
            return Err(Error::bad("snapshot exceeds its byte budget"));
        }
        entries.push(record);
    }
    Ok(entries)
}

fn entry_ref(entry: &SnapshotEntry) -> Result<Option<ResolvedBlobRef>> {
    entry
        .content_hash
        .as_deref()
        .map(|hex| {
            Ok(ResolvedBlobRef {
                hash: blobs::hex_decode_32(hex)?,
                byte_len: entry.byte_len,
                mime_type: entry.mime_type.clone(),
                filename: base_name(&entry.path),
            })
        })
        .transpose()
}

pub(super) fn file_parts(entries: &[SnapshotEntry]) -> Result<Vec<retention::Part>> {
    entries
        .iter()
        .filter_map(|e| {
            e.content_hash
                .as_deref()
                .map(|hex| Ok((blobs::hex_decode_32(hex)?, e.byte_len)))
        })
        .collect()
}

async fn freeze_ready(db: &Db, path: String, actor: String) -> Result<Vec<SnapshotEntry>> {
    let (entries, parts) = db
        .call(move |s| {
            crate::media::require_workspace_read(&s.conn, &actor)?;
            crate::media::require_workspace_write(&s.conn, &actor)?;
            let entries = freeze(&s.conn, &path, true)?;
            let parts = file_parts(&entries)?;
            Ok((entries, parts))
        })
        .await?;
    db.hydrate_missing(parts).await?;
    Ok(entries)
}

pub async fn create_as(
    db: &Db,
    raw: &str,
    branch_id: Option<BranchId>,
    label: &str,
    principal: &str,
) -> Result<VfsSnapshotView> {
    if label.len() > 1024 {
        return Err(Error::bad("snapshot label exceeds 1024 bytes"));
    }
    let root_path = normalize_path(raw)?;
    let entries = freeze_ready(db, root_path.clone(), principal.to_owned()).await?;
    let (entries, bytes) = tokio::task::spawn_blocking(move || -> Result<_> {
        let bytes = serde_json::to_vec(&entries).map_err(|e| Error::internal(e.to_string()))?;
        let files_bytes = entries.iter().map(|e| e.byte_len as usize).sum::<usize>();
        if bytes.len() > MAX_METADATA || bytes.len().saturating_add(files_bytes) > MAX_TREE_BYTES {
            return Err(Error::bad("snapshot manifest exceeds 8 MiB"));
        }
        Ok((entries, bytes))
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))??;
    let prepared = prepare_file(bytes).await?;
    let label = label.trim().to_owned();
    let principal = principal.to_owned();
    db.write(
        move |tx| {
            crate::media::require_workspace_read(tx, &principal)?;
            crate::media::require_workspace_write(tx, &principal)?;
            if let Some(bid) = branch_id
                && !tx
                    .prepare_cached("SELECT 1 FROM branches WHERE id=? AND deleted=0")?
                    .exists([bid])?
            {
                return Err(Error::not_found("snapshot branch missing"));
            }
            if freeze(tx, &root_path, true)? != entries {
                return Err(Error::conflict(
                    "snapshot source changed during preparation",
                ));
            }
            let files = file_parts(&entries)?;
            for (hash, len) in &files {
                blobs::require_ready(tx, hash, *len)?;
            }
            let id = SnapshotId::new()?;
            let now = mygo_base::utc::now_ms();
            let count = files.len();
            let hash = blobs::store_prepared(tx, &prepared)?;
            let packed = retention::pack(&files)?;
            tx.prepare_cached(
                "INSERT INTO snapshots(id,root_entry_id,root_path_hint,root_kind,branch_id,label,
                 manifest_blob_hash,manifest_byte_len,file_blobs,file_count,created_at)
                 VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            )?
            .execute(params![
                id,
                entries[0].entry_id,
                root_path,
                entries[0].kind,
                branch_id,
                label,
                hash,
                prepared.len() as i64,
                packed,
                count as i64,
                now,
            ])?;
            retention::snapshot(tx, id.as_str())?;
            tx.stage_graph();
            Ok(VfsSnapshotView {
                id,
                root_entry_id: entries[0].entry_id,
                root_path,
                root_kind: entries[0].kind.clone(),
                branch_id,
                label,
                file_count: count,
                created_at: now,
                entries: Some(entries),
            })
        },
        |s, snap| {
            s.publish_global(
                "vfs.updated",
                json!({
                    "path":snap.root_path,"op":"snapshot","snapshot_id":snap.id
                }),
            );
            Ok(snap)
        },
    )
    .await
}

const COLUMNS: &str = "SELECT id,root_entry_id,root_path_hint,root_kind,branch_id,label,file_count,created_at FROM snapshots";
fn summary(row: &rusqlite::Row<'_>) -> rusqlite::Result<VfsSnapshotView> {
    Ok(VfsSnapshotView {
        id: row.get(0)?,
        root_entry_id: row.get(1)?,
        root_path: row.get(2)?,
        root_kind: row.get(3)?,
        branch_id: row.get(4)?,
        label: row.get(5)?,
        file_count: row.get::<_, u32>(6)? as usize,
        created_at: row.get(7)?,
        entries: None,
    })
}

pub(super) fn list_by_entry(conn: &Connection, id: EntryId) -> Result<Vec<VfsSnapshotView>> {
    Ok(conn
        .prepare_cached(&format!(
            "{COLUMNS} WHERE root_entry_id=?1 ORDER BY created_at DESC,id DESC LIMIT 200"
        ))?
        .query_map([id], summary)?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn list_snapshots(conn: &Connection, raw: &str) -> Result<Vec<VfsSnapshotView>> {
    if raw.is_empty() || raw == "*" || raw == "/" {
        return Ok(conn
            .prepare_cached(&format!(
                "{COLUMNS} ORDER BY created_at DESC,id DESC LIMIT 200"
            ))?
            .query_map([], summary)?
            .collect::<rusqlite::Result<_>>()?);
    }
    let path = normalize_path(raw)?;
    let id = resolve_entry_id(conn, &path)?;
    Ok(conn.prepare_cached(&format!("{COLUMNS} WHERE root_entry_id=?1 OR root_path_hint=?2 ORDER BY created_at DESC,id DESC LIMIT 200"))?.query_map(params![id,path],summary)?.collect::<rusqlite::Result<_>>()?)
}

fn validate_manifest(
    view: &VfsSnapshotView,
    entries: &[SnapshotEntry],
    bytes: usize,
) -> Result<()> {
    check_count(entries.len())?;
    let Some(root) = entries.first() else {
        return Err(Error::conflict("empty snapshot manifest"));
    };
    if !root.path.is_empty() || root.kind != view.root_kind || root.entry_id != view.root_entry_id {
        return Err(Error::conflict("invalid snapshot root"));
    }
    let mut paths = HashSet::new();
    let mut dirs = HashSet::new();
    let mut ids = HashSet::new();
    let mut total = bytes;
    let mut files = 0;
    for e in entries {
        if !paths.insert(e.path.as_str()) || e.entry_id.is_some_and(|id| !ids.insert(id)) {
            return Err(Error::conflict("duplicate snapshot entry"));
        }
        if !e.path.is_empty()
            && (e.path.starts_with('/')
                || normalize_path(&e.path)?.strip_prefix('/') != Some(e.path.as_str())
                || !dirs.contains(e.path.rsplit_once('/').map_or("", |(p, _)| p))
                || e.entry_id.is_none())
        {
            return Err(Error::conflict(
                "invalid relative path or parent in snapshot manifest",
            ));
        }
        match e.kind.as_str() {
            "dir" if e.revision_id.is_none() && e.content_hash.is_none() && e.byte_len == 0 => {
                dirs.insert(e.path.as_str());
            }
            "file" if e.revision_id.is_some() && e.content_hash.is_some() => {
                files += 1;
            }
            _ => return Err(Error::conflict("invalid snapshot entry kind or revision")),
        }
        if !(0..=MAX_VFS_FILE_BYTES as i64).contains(&e.byte_len)
            || (e.byte_len != 0 && e.content_hash.is_none())
        {
            return Err(Error::conflict("invalid snapshot byte length"));
        }
        total = total.saturating_add(e.byte_len as usize);
        if total > MAX_TREE_BYTES {
            return Err(Error::bad("snapshot exceeds its byte budget"));
        }
    }
    if files != view.file_count {
        return Err(Error::conflict("snapshot file count mismatch"));
    }
    Ok(())
}

pub struct SnapshotManifest {
    view: VfsSnapshotView,
    hash: [u8; 32],
    len: i64,
    files: Vec<u8>,
    present: bool,
}

impl Db {
    pub async fn snapshot_page(
        &self,
        entry_id: Option<EntryId>,
        path: Option<String>,
        actor: String,
    ) -> Result<Value> {
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, &actor)?;
            let views = match (entry_id, path) {
                (Some(_), Some(_)) => return Err(Error::bad("supply entry_id or path")),
                (Some(id), None) => list_by_entry(&s.conn, id)?,
                (None, path) => list_snapshots(&s.conn, path.as_deref().unwrap_or("/"))?,
            };
            Ok(json!({"snapshots":views,"commit_cursor":crate::store::commit_cursor(&s.conn)?}))
        })
        .await
    }

    pub async fn snapshot_manifest(
        &self,
        id: SnapshotId,
        principal: &str,
    ) -> Result<SnapshotManifest> {
        let reader = principal.to_owned();
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, &reader)?;
            let view = s
                .conn
                .prepare_cached(&format!("{COLUMNS} WHERE id=?"))?
                .query_row([id], summary)?;
            let (hash,len,files) = s.conn.prepare_cached(
                "SELECT manifest_blob_hash,manifest_byte_len,file_blobs FROM snapshots WHERE id=?",
            )?.query_row([id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            let present = blobs::blob_present(&s.conn, &hash, Some(len))?;
            Ok(SnapshotManifest {
                view,
                hash,
                len,
                files,
                present,
            })
        })
        .await
    }
}

impl SnapshotManifest {
    pub async fn load(self, db: &Db, principal: &str) -> Result<VfsSnapshotView> {
        let Self {
            view,
            hash,
            len,
            files,
            present,
        } = self;
        if !present {
            db.hydrate(hash).await?;
        }
        let reader = principal.to_owned();
        let bytes = db
            .call(move |s| {
                crate::media::require_workspace_read(&s.conn, &reader)?;
                blobs::require_ready(&s.conn, &hash, len)?;
                blobs::read_exact_bounded(&s.conn, &hash, MAX_METADATA)?
                    .ok_or_else(|| Error::conflict("snapshot manifest unavailable"))
            })
            .await?;
        tokio::task::spawn_blocking(move || {
            if blake3::hash(&bytes).as_bytes() != &hash {
                return Err(Error::conflict("corrupt snapshot manifest"));
            }
            let entries = serde_json::from_slice::<Vec<SnapshotEntry>>(&bytes)
                .map_err(|_| Error::conflict("invalid snapshot manifest"))?;
            validate_manifest(&view, &entries, bytes.len())?;
            if retention::pack(&file_parts(&entries)?)? != files {
                return Err(Error::conflict("snapshot file list mismatch"));
            }
            Ok(VfsSnapshotView {
                entries: Some(entries),
                ..view
            })
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))?
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Destination {
    Vacant,
    Replace,
}

pub(super) fn apply(
    tx: &mut DbTx<'_>,
    entries: &[SnapshotEntry],
    dest: &str,
    destination: Destination,
    principal: &str,
) -> Result<usize> {
    let paths = entries
        .iter()
        .map(|e| {
            if e.path.is_empty() {
                Ok(dest.to_owned())
            } else {
                normalize_path(&join(dest, &e.path))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    if let Some(root) = stat(tx.conn, dest)? {
        if destination == Destination::Vacant {
            return Err(Error::conflict("destination already exists"));
        }
        let wanted: BTreeMap<_, _> = paths
            .iter()
            .zip(entries)
            .map(|(p, e)| (p, e.kind.as_str()))
            .collect();
        let children = if root.entry_type == "dir" {
            list(tx.conn, dest, true)?
        } else {
            vec![]
        };
        let mut retire = Vec::new();
        for e in std::iter::once(root).chain(children) {
            if let Some(id) = e.entry_id
                && wanted.get(&e.path) != Some(&e.entry_type.as_str())
            {
                retire.push(id);
            }
        }
        if !retire.is_empty() {
            retire_entries(tx, &retire)?;
        }
    }
    let mut created = HashMap::new();
    for (e, path) in entries.iter().zip(paths) {
        let old = stat(tx.conn, &path)?;
        let loc = if let Some(ref existing) = old {
            if existing.entry_type != e.kind {
                return Err(Error::conflict("restore destination type changed"));
            }
            locate(tx.conn, &path)?.unwrap()
        } else {
            let p = if let Some(p) = created.get(parent_path(&path)) {
                *p
            } else {
                ensure_dir(tx, parent_path(&path))?
            };
            let id = insert_entry(
                tx,
                p,
                &base_name(&path),
                &e.kind,
                &e.mime_type,
                &e.meta_json,
            )?;
            p.descend(id)
        };
        if e.kind == "dir" {
            created.insert(path.clone(), loc);
        }
        let Some(id) = loc.id() else { continue };
        if old.as_ref().is_some_and(|o| o.meta_json != e.meta_json) {
            let ts = tx.tick_hlc()?;
            tx.prepare_cached("UPDATE entries SET meta_json=?1,meta_ts=?2,updated_at=max(updated_at,?3) WHERE id=?4")?.execute(params![e.meta_json,ts,mygo_base::utc::now_ms(),id])?;
            tx.stage_graph();
        }
        if e.kind != "dir" {
            if let Some(o) = old.as_ref() {
                let current = current_revision(o)?;
                if Some(current) == e.revision_id {
                    continue;
                }
                if o.content_hash == e.content_hash
                    && o.mime_type == e.mime_type
                    && revision_payload(tx.conn, id, current)? == e.payload_json
                {
                    continue;
                }
            }
            let mut blob =
                entry_ref(e)?.ok_or_else(|| Error::conflict("file revision has no source"))?;
            blob.filename = base_name(&path);
            append_file_revision(
                tx,
                id,
                old.as_ref().map_or(&[], |o| o.heads.as_slice()),
                &blob,
                &e.payload_json,
                principal,
            )?;
        }
    }
    Ok(entries.len())
}

pub async fn materialize(
    db: &Db,
    manifest: SnapshotManifest,
    dest: Option<&str>,
    destination: Destination,
    principal: &str,
) -> Result<(VfsSnapshotView, usize)> {
    let view = manifest.load(db, principal).await?;
    db.hydrate_missing(file_parts(view.entries.as_deref().unwrap())?)
        .await?;
    let principal = principal.to_owned();
    let dest = dest.map(normalize_path).transpose()?;
    db
        .write(
            move |tx| {
                crate::media::require_workspace_read(tx, &principal)?;
                crate::media::require_workspace_write(tx, &principal)?;
                let path = match dest {
                    Some(p) => p,
                    None => view
                        .root_entry_id
                        .map(|id| projection::path_for_id(tx.conn, id))
                        .transpose()?
                        .flatten()
                        .map(|(p, _)| p)
                        .unwrap_or_else(|| view.root_path.clone()),
                };
                let entries = view.entries.as_deref().unwrap();
                let count = apply(tx, entries, &path, destination, &principal)?;
                Ok((view, count, path))
            },
            move |s, (v, n, path)| {
                s.publish_global(
                    "vfs.updated",
                    json!({"path":path,"op":if destination == Destination::Replace {"restore"}else{"fork"},"snapshot_id":v.id}),
                );
                if path == "/" || is_skills_path(&path) {
                    s.publish_global("skills.updated", json!({"path":path}));
                }
                Ok((v, n))
            },
        )
        .await
}
