use super::*;
use crate::principal::{BlobOwnerKind, BlobScope};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    path::{Component, Path},
};
use tokio::{
    io::AsyncWriteExt,
    sync::{Semaphore, mpsc},
};

const SLICE: usize = 256 * 1024;
static SCANS: Semaphore = Semaphore::const_new(2);

struct BaselineEntry {
    id: EntryId,
    revision: Option<RevisionId>,
    hash: Option<[u8; 32]>,
    len: usize,
    mime: String,
    present: bool,
    place_ts: String,
}
pub struct MountBaseline {
    root: Option<EntryId>,
    root_existed: bool,
    entries: BTreeMap<String, BaselineEntry>,
}
fn host_name(name: &str) -> bool {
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
            if e.entry_type == "ext" {
                continue;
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
                e.byte_len as usize + e.path.len() + e.mime_type.len() + e.place_ts.len() + 256,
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

pub async fn export_mount(app: &App, raw: &str, dir: &Path) -> Result<MountBaseline> {
    let path = normalize_path(raw)?;
    let baseline = app
        .db
        .call(move |s| collect_tree_for_export(&s.conn, &path))
        .await?;
    if !tokio::fs::symlink_metadata(dir).await?.is_dir()
        || tokio::fs::read_dir(dir)
            .await?
            .next_entry()
            .await?
            .is_some()
    {
        return Err(Error::bad("vfsMount needs a fresh empty private directory"));
    }
    for (rel, e) in &baseline.entries {
        let dest = dir.join(rel);
        if let Some(hash) = e.hash {
            if !e.present {
                app.cluster
                    .ensure_blob_ref(
                        BlobOwnerKind::Revision,
                        e.revision.unwrap().as_str(),
                        "",
                        hash,
                    )
                    .await?;
            }
            let mut file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&dest)
                .await?;
            for offset in (0..e.len).step_by(SLICE) {
                let n = (e.len - offset).min(SLICE);
                let bytes = app
                    .db
                    .call(move |s| blobs::read_slice(&s.conn, &hash, offset, n))
                    .await?;
                file.write_all(&bytes).await?;
            }
            file.flush().await?;
        } else {
            tokio::fs::create_dir(dest).await?;
        }
    }
    Ok(baseline)
}

#[cfg(unix)]
mod native {
    use super::*;
    use rustix::fs::{Dir, Mode, OFlags, open, openat};
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};
    pub struct Directory(File);
    impl Directory {
        pub fn open(root: &Path, rel: &str) -> std::io::Result<Self> {
            let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let mut fd = open(root, flags, Mode::empty())?;
            for name in rel.split('/').filter(|n| !n.is_empty()) {
                fd = openat(&fd, name, flags, Mode::empty())?;
            }
            Ok(Self(fd.into()))
        }
        pub fn names(&self, limit: usize) -> Result<Vec<OsString>> {
            let mut out = Vec::new();
            for e in Dir::read_from(&self.0).map_err(std::io::Error::from)? {
                let e = e.map_err(std::io::Error::from)?;
                let n = e.file_name().to_bytes();
                if n == b"." || n == b".." {
                    continue;
                }
                if out.len() >= limit {
                    return Err(Error::bad("vfsMount scan exceeds 4096 entries"));
                }
                out.push(OsString::from_vec(n.to_vec()));
            }
            Ok(out)
        }
        pub fn child(&self, name: &str) -> std::io::Result<File> {
            Ok(openat(
                &self.0,
                name,
                OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::RDONLY,
                Mode::empty(),
            )?
            .into())
        }
    }
}

#[cfg(windows)]
mod native {
    use super::*;
    use std::{
        ffi::OsString,
        os::windows::fs::{MetadataExt, OpenOptionsExt},
        path::PathBuf,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_SHARE_READ, FILE_SHARE_WRITE,
    };
    // Keep every ancestor open without FILE_SHARE_DELETE while accessing a child by path.
    pub struct Directory {
        path: PathBuf,
        _ancestors: Vec<File>,
    }
    fn open_physical(path: &Path) -> std::io::Result<File> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(std::io::Error::other("reparse point"));
        }
        Ok(file)
    }
    impl Directory {
        pub fn open(root: &Path, rel: &str) -> std::io::Result<Self> {
            let mut path = root.to_owned();
            let mut handles = vec![open_physical(&path)?];
            for name in rel.split('/').filter(|n| !n.is_empty()) {
                path.push(name);
                handles.push(open_physical(&path)?);
            }
            Ok(Self {
                path,
                _ancestors: handles,
            })
        }
        pub fn names(&self, limit: usize) -> Result<Vec<OsString>> {
            let mut out = Vec::new();
            for e in std::fs::read_dir(&self.path)? {
                if out.len() >= limit {
                    return Err(Error::bad("vfsMount scan exceeds 4096 entries"));
                }
                out.push(e?.file_name());
            }
            Ok(out)
        }
        pub fn child(&self, name: &str) -> std::io::Result<File> {
            open_physical(&self.path.join(name))
        }
    }
}

#[derive(Default)]
struct Scan {
    dirs: BTreeSet<String>,
    files: HashSet<String>,
    protected: HashSet<String>,
    skipped: usize,
}
impl Scan {
    fn skip(&mut self, rel: String) {
        self.skipped += 1;
        self.protected.insert(rel);
    }
    fn protects(&self, path: &str) -> bool {
        std::iter::successors(Some(path), |p| p.rsplit_once('/').map(|(dir, _)| dir))
            .any(|p| self.protected.contains(p))
    }
}

fn scan(root: &Path, vfs_root: &str, sender: mpsc::Sender<(String, Bytes)>) -> Result<Scan> {
    let mut result = Scan::default();
    let mut dirs = vec![String::new()];
    let mut count = 0;
    let mut total = 0usize;
    while let Some(relative) = dirs.pop() {
        if sender.is_closed() {
            return Err(Error::conflict("vfsMount scan cancelled"));
        }
        let dir = match native::Directory::open(root, &relative) {
            Ok(d) => d,
            Err(err) if relative.is_empty() => return Err(err.into()),
            Err(_) => {
                result.skip(relative);
                continue;
            }
        };
        for name in dir.names(MAX_ENTRIES - count)? {
            count += 1;
            let Ok(name) = name.into_string() else {
                result.skipped += 1;
                continue;
            };
            let rel = if relative.is_empty() {
                name.clone()
            } else {
                format!("{relative}/{name}")
            };
            total = total.saturating_add(rel.len() + 256);
            if total > MAX_TREE_BYTES {
                return Err(Error::bad("vfsMount scan exceeds 128 MiB"));
            }
            if !host_name(&name)
                || join(vfs_root, &rel).len() > MAX_PATH
                || matches!(
                    name.as_str(),
                    ".git" | "node_modules" | ".DS_Store" | "__pycache__"
                )
            {
                result.skip(rel);
                continue;
            }
            let Ok(file) = dir.child(&name) else {
                result.skip(rel);
                continue;
            };
            let Ok(meta) = file.metadata() else {
                result.skip(rel);
                continue;
            };
            if meta.is_dir() {
                result.dirs.insert(rel.clone());
                dirs.push(rel);
                continue;
            }
            if !meta.is_file() || meta.len() > MAX_VFS_FILE_BYTES as u64 {
                result.skip(rel);
                continue;
            }
            total = total.saturating_add(meta.len() as usize);
            if total > MAX_TREE_BYTES {
                return Err(Error::bad("vfsMount scan exceeds 128 MiB"));
            }
            let mut data = Vec::with_capacity(meta.len() as usize);
            let read = file.take(meta.len() + 1).read_to_end(&mut data);
            if read.is_err() || data.len() != meta.len() as usize {
                result.skip(rel);
                continue;
            }
            result.files.insert(rel.clone());
            sender
                .blocking_send((rel, data.into()))
                .map_err(|_| Error::conflict("vfsMount scan cancelled"))?;
        }
    }
    Ok(result)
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
            let id = insert_entry(tx, parent, name, "dir", "inode/directory", &json!({}))?;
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
            let exists:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM entry_heads h JOIN entry_revisions r ON r.id=h.revision_id WHERE h.entry_id=?1 AND r.parent_ids_json=?2 AND r.blob_hash=?3)")?.query_row(params![old.id,json!([base]),fresh.hash],|r|r.get(0))?;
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
                fresh.mime_type = old.mime.clone();
                fresh.filename.clone_from(&live.name);
                append_revision(
                    tx,
                    old.id,
                    &[base],
                    Some(&fresh),
                    &json!({}),
                    &fresh.mime_type,
                    author,
                )?;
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
            let id = insert_entry(tx, parent, name, "file", &fresh.mime_type, &json!({}))?;
            append_revision(
                tx,
                id,
                &[],
                Some(&fresh),
                &json!({}),
                &fresh.mime_type,
                author,
            )?;
            out.written += 1;
        }
    }
    Ok(out)
}

pub async fn sync_back_mount(
    app: &App,
    raw: &str,
    dir: &Path,
    baseline: MountBaseline,
    author: String,
) -> Result<VfsSyncBackReport> {
    let permit = SCANS
        .acquire()
        .await
        .map_err(|_| Error::internal("mount scanner closed"))?;
    let path = normalize_path(raw)?;
    let dir = dir.to_owned();
    let scan_path = path.clone();
    let (send, mut recv) = mpsc::channel(1);
    let worker = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        scan(&dir, &scan_path, send)
    });
    let stage = format!("mount:{}", EntryId::new()?);
    let mut changed = BTreeMap::new();
    while let Some((rel, bytes)) = recv.recv().await {
        let b = blobs::prepare(bytes).await?;
        if baseline.entries.get(&rel).and_then(|e| e.hash).as_ref() == Some(b.hash()) {
            continue;
        }
        let source = ResolvedBlobRef {
            hash: *b.hash(),
            byte_len: b.len() as i64,
            mime_type: guess_mime(&rel).into(),
            filename: base_name(&rel),
        };
        let owner = stage.clone();
        let slot = rel.clone();
        let reference = app
            .db
            .write(
                move |tx| {
                    blobs::store_prepared(tx.conn, &b)?;
                    let expires = crate::utc::now_ms() + 86_400_000;
                    blobs::insert_ref(
                        tx,
                        BlobOwnerKind::InFlight,
                        &owner,
                        &slot,
                        &source,
                        BlobScope::Local,
                        Some(expires),
                        &owner,
                        None,
                    )?;
                    Ok(source)
                },
                |_, v| Ok(v),
            )
            .await?;
        changed.insert(rel, reference);
    }
    let scan = worker.await.map_err(|e| Error::internal(e.to_string()))??;
    app.db
        .write(
            move |tx| {
                let report = apply_scan(tx, path, baseline, scan, changed, &author)?;
                tx.prepare_cached(
                    "DELETE FROM blob_refs WHERE owner_kind='in_flight' AND owner_id=?",
                )?
                .execute([stage])?;
                Ok(report)
            },
            |_, r| Ok(r),
        )
        .await
}
