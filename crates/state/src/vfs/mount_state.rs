use super::*;
use crate::store::Db;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Component, Path},
};

pub const SLICE: usize = 256 * 1024;

pub struct BaselineEntry {
    id: EntryId,
    pub revision: Option<RevisionId>,
    pub hash: Option<[u8; 32]>,
    pub len: usize,
    mime: Option<String>,
    pub present: bool,
    place_ts: String,
}
pub struct MountBaseline {
    root: Option<EntryId>,
    root_existed: bool,
    entries: BTreeMap<String, BaselineEntry>,
}

impl MountBaseline {
    pub fn entries(&self) -> impl Iterator<Item = (&String, &BaselineEntry)> {
        self.entries.iter()
    }
}

impl BaselineEntry {
    pub async fn read_chunk(&self, db: &Db, offset: usize) -> Result<Bytes> {
        let hash = self
            .hash
            .ok_or_else(|| Error::bad("mount entry is a directory"))?;
        let n = self.len.saturating_sub(offset).min(SLICE);
        let rev = self
            .revision
            .ok_or_else(|| Error::bad("mount entry has no revision"))?;
        db.call(move |s| {
            let reference = crate::media::resolve_source(
                &s.conn,
                &crate::media::BlobSource::revision(rev),
                crate::principal::LOCAL_PRINCIPAL,
            )?;
            if reference.hash != hash {
                return Err(Error::conflict("mount revision changed"));
            }
            blobs::read_slice(&s.conn, &hash, offset, n)
        })
        .await
    }
}

impl Db {
    pub async fn mount_baseline(&self, path: String) -> Result<MountBaseline> {
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, crate::principal::LOCAL_PRINCIPAL)?;
            collect_tree_for_export(&s.conn, &path)
        })
        .await
    }

    pub async fn publish_mount_sync(
        &self,
        vfs_path: String,
        report: &VfsSyncBackReport,
    ) -> Result<()> {
        if report.written > 0 || report.deleted > 0 || report.conflicts > 0 {
            self.call(move |s| {
                s.publish_global("vfs.updated", json!({"path": &vfs_path, "op":"sync_back"}));
                if is_skills_path(&vfs_path) {
                    s.publish_global("skills.updated", json!({"path":vfs_path}));
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }
}

pub fn host_name(name: &str) -> bool {
    #[cfg(windows)]
    {
        let stem = name
            .split('.')
            .next()
            .unwrap_or("")
            .trim_end()
            .to_uppercase();
        if name.contains([':', '<', '>', '"', '|', '?', '*'])
            || name.ends_with([' ', '.'])
            || matches!(
                stem.as_str(),
                "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
            )
            || ["COM", "LPT"].iter().any(|p| {
                stem.strip_prefix(p).is_some_and(|s| {
                    s.len() == 1 && s.as_bytes()[0].is_ascii_digit() || matches!(s, "¹" | "²" | "³")
                })
            })
        {
            return false;
        }
    }
    let mut components = Path::new(name).components();
    validate_name(name).is_ok()
        && matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(_)), None)
        )
}

fn collect_tree_for_export(conn: &Connection, path: &str) -> Result<MountBaseline> {
    let root = stat(conn, path)?;
    if root.as_ref().is_some_and(|e| e.entry_type != "dir") {
        return Err(Error::bad("vfsMount requires a directory"));
    }
    if path == "/_recovered" {
        return Err(Error::bad("mount a physical recovered subtree"));
    }
    let mut entries = BTreeMap::new();
    let mut total = 0usize;
    if root.is_some() {
        for e in list(conn, path, true)? {
            let Some(id) = e.entry_id else { continue };
            let rel = e.path.strip_prefix(path).unwrap().trim_start_matches('/');
            if path == "/" && rel.starts_with("_recovered/") {
                return Err(Error::conflict(
                    "mount a physical recovered subtree separately",
                ));
            }
            if !rel.split('/').all(host_name) {
                return Err(Error::bad(
                    "VFS name has no safe native filesystem representation",
                ));
            }
            let hash = if e.entry_type == "file" {
                current_revision(&e)?;
                Some(blobs::hex_decode_32(
                    e.content_hash
                        .as_deref()
                        .ok_or_else(|| Error::conflict("exported revision has no blob"))?,
                )?)
            } else {
                None
            };
            if !(0..=MAX_VFS_FILE_BYTES as i64).contains(&e.byte_len) {
                return Err(Error::bad("invalid export file size"));
            }
            total = total.saturating_add(
                e.byte_len as usize
                    + e.path.len()
                    + e.mime_type.as_ref().map_or(0, String::len)
                    + e.place_ts.len()
                    + 256,
            );
            if total > MAX_TREE_BYTES {
                return Err(Error::bad("vfsMount export exceeds 128 MiB"));
            }
            check_count(entries.len() + 1)?;
            entries.insert(
                rel.to_owned(),
                BaselineEntry {
                    id,
                    revision: e.revision_id,
                    hash,
                    len: e.byte_len as usize,
                    mime: e.mime_type,
                    present: e.local_present,
                    place_ts: e.place_ts,
                },
            );
        }
    }
    Ok(MountBaseline {
        root: root.as_ref().and_then(|e| e.entry_id),
        root_existed: root.is_some(),
        entries,
    })
}

#[derive(Default)]
pub struct Scan {
    pub dirs: BTreeSet<String>,
    pub files: HashSet<String>,
    protected: HashSet<String>,
    pub skipped: usize,
}
impl Scan {
    pub fn skip(&mut self, rel: String) {
        self.skipped += 1;
        self.protected.insert(rel);
    }
    fn protects(&self, path: &str) -> bool {
        std::iter::successors(Some(path), |p| p.rsplit_once('/').map(|(dir, _)| dir))
            .any(|p| self.protected.contains(p))
    }
}

pub struct MountWriteback {
    baseline: MountBaseline,
    stage: String,
    changed: BTreeMap<String, ResolvedBlobRef>,
}

impl MountWriteback {
    pub fn new(baseline: MountBaseline) -> Result<Self> {
        Ok(Self {
            baseline,
            stage: EntryId::new()?.to_string(),
            changed: BTreeMap::new(),
        })
    }

    pub async fn stage_file(&mut self, db: &Db, rel: String, b: PreparedBlob) -> Result<()> {
        let old_hash = self
            .baseline
            .entries
            .get(&rel)
            .and_then(|e| e.hash.as_ref());
        if old_hash == Some(b.hash()) {
            return Ok(());
        }
        let source = ResolvedBlobRef {
            hash: *b.hash(),
            byte_len: b.len() as i64,
            mime_type: guess_mime(&rel).into(),
            filename: base_name(&rel),
        };
        let owner = self.stage.clone();
        let (rel, reference) = db
            .write(
                move |tx| {
                    blobs::store_prepared(tx, &b)?;
                    let expires = mygo_base::utc::now_ms() + 86_400_000;
                    blobs::stage(tx, "in_flight", &owner, &rel, &source, &owner, expires)?;
                    Ok((rel, source))
                },
                |_, v| Ok(v),
            )
            .await?;
        self.changed.insert(rel, reference);
        Ok(())
    }

    pub async fn commit(
        self,
        db: &Db,
        path: String,
        scan: Scan,
        author: String,
    ) -> Result<VfsSyncBackReport> {
        let Self {
            baseline,
            stage,
            changed,
        } = self;
        db.write(
            move |tx| {
                crate::media::require_workspace_write(tx, &author)?;
                let expected = changed.len();
                let report = apply_scan(tx, path, baseline, scan, changed, &author)?;
                if blobs::unstage(tx, "in_flight", &stage, &stage)? != expected {
                    return Err(Error::conflict("mount writeback staging expired"));
                }
                Ok(report)
            },
            |_, r| Ok(r),
        )
        .await
    }
}

fn in_tree(root: &str, path: &str) -> bool {
    root == "/"
        || path
            .strip_prefix(root)
            .is_some_and(|r| r.is_empty() || r.starts_with('/'))
}

fn apply_scan(
    tx: &mut DbTx<'_>,
    mut path: String,
    baseline: MountBaseline,
    scan: Scan,
    changed: BTreeMap<String, ResolvedBlobRef>,
    author: &str,
) -> Result<VfsSyncBackReport> {
    let mut out = VfsSyncBackReport {
        skipped: scan.skipped,
        ..Default::default()
    };
    if let Some(id) = baseline.root {
        path = stat_by_id(tx.conn, id)?
            .filter(|e| e.entry_type == "dir")
            .ok_or_else(|| Error::conflict("mount root was retired during checkout"))?
            .path;
    } else if !baseline.root_existed && stat(tx.conn, &path)?.is_some() {
        return Err(Error::conflict("mount root was concurrently created"));
    }
    let root = ensure_dir(tx, &path)?;
    // The deepest entries go first. A concurrently created child prevents its parent deletion.
    for (rel, old) in baseline.entries.iter().rev() {
        let retained = if old.revision.is_some() {
            scan.files.contains(rel)
        } else {
            scan.dirs.contains(rel)
        };
        if retained || scan.protects(rel) {
            continue;
        }
        let Some(live) = stat_by_id(tx.conn, old.id)? else {
            continue;
        };
        if live.path != join(&path, rel)
            || old.place_ts != live.place_ts
            || live.revision_id != old.revision
            || live.heads.len() > 1
        {
            out.conflicts += 1;
            continue;
        }
        if old.revision.is_none()
            && tx
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM entries WHERE parent_id=? AND deleted=0)",
                )?
                .query_row([old.id], |r| r.get::<_, bool>(0))?
        {
            out.conflicts += 1;
            continue;
        }
        out.deleted += remove(tx, &live.path, false)?;
    }
    // Resolve materialized directories by stable identity. New children of concurrently moved
    // directories follow their parent; a conflicting placement gets its own projected sibling.
    let mut parents = BTreeMap::from([(String::new(), root)]);
    for rel in &scan.dirs {
        let (prefix, name) = rel.rsplit_once('/').unwrap_or(("", rel));
        let Some(&parent) = parents.get(prefix) else {
            out.skipped += 1;
            continue;
        };
        let original = baseline.entries.get(rel).filter(|e| e.revision.is_none());
        let live = original
            .map(|b| projection::path_for_id(tx.conn, b.id))
            .transpose()?
            .flatten();
        let loc = if let Some((_, loc)) = live.filter(|(p, _)| in_tree(&path, p)) {
            loc
        } else {
            if scan.protects(rel) {
                continue;
            }
            if original.is_some() || child(tx.conn, parent, name)?.is_some() {
                out.conflicts += 1;
            }
            let id = insert_entry(tx, parent, name, "dir")?;
            out.written += 1;
            parent.descend(id)
        };
        parents.insert(rel.clone(), loc);
    }
    for (rel, mut fresh) in changed {
        let (prefix, name) = rel.rsplit_once('/').unwrap_or(("", &rel));
        let Some(&parent) = parents.get(prefix) else {
            out.skipped += 1;
            continue;
        };
        if let Some(old) = baseline.entries.get(&rel)
            && let Some(base) = old.revision
            && let Some(live) = stat_by_id(tx.conn, old.id)?.filter(|e| in_tree(&path, &e.path))
        {
            if live.heads.as_slice() != [base] {
                out.conflicts += 1;
            }
            let exists = tx.prepare_cached(
                "SELECT 1 FROM entry_heads h JOIN entry_revisions r ON r.id=h.revision_id
                 WHERE h.entry_id=? AND r.parent_ids_json=? AND r.blob_hash=? AND r.mime_type=? AND r.filename=?"
            )?.exists(params![old.id, json!([base]), fresh.hash, old.mime, live.name])?;
            if !exists {
                if live.heads.len() == MAX_HEADS
                    && !tx
                        .prepare_cached(
                            "SELECT 1 FROM entry_heads WHERE entry_id=?1 AND revision_id=?2",
                        )?
                        .exists(params![old.id, base])?
                {
                    return Err(Error::conflict(
                        "too many competing revisions for mount write-back",
                    ));
                }
                fresh.mime_type = old
                    .mime
                    .clone()
                    .ok_or_else(|| Error::conflict("mount revision missing MIME type"))?;
                fresh.filename.clone_from(&live.name);
                append_file_revision(tx, old.id, &[base], &fresh, author)?;
                out.written += 1;
            }
        } else {
            if baseline
                .entries
                .get(&rel)
                .is_some_and(|e| e.revision.is_some())
                || child(tx.conn, parent, name)?.is_some()
            {
                out.conflicts += 1;
            }
            let id = insert_entry(tx, parent, name, "file")?;
            append_file_revision(tx, id, &[], &fresh, author)?;
            out.written += 1;
        }
    }
    Ok(out)
}
