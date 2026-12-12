use crate::{Capabilities, Error, Result};
use bytes::Bytes;
use mygo_state::blobs;
use mygo_state::vfs::{
    MAX_ENTRIES, MAX_PATH, MAX_TREE_BYTES, MAX_VFS_FILE_BYTES, MountBaseline, VfsSyncBackReport,
    join,
    mount_state::{MountWriteback, SLICE, Scan, host_name},
    normalize_path,
};
use mygo_types::BlobOwnerKind;
use std::{fs::File, io::Read, path::Path};
use tokio::{
    io::AsyncWriteExt,
    sync::{Semaphore, mpsc},
};

static SCANS: Semaphore = Semaphore::const_new(2);

pub async fn export_mount(services: &Capabilities, raw: &str, dir: &Path) -> Result<MountBaseline> {
    let path = normalize_path(raw)?;
    let baseline = services.db.mount_baseline(path).await?;
    if !tokio::fs::symlink_metadata(dir).await?.is_dir()
        || tokio::fs::read_dir(dir)
            .await?
            .next_entry()
            .await?
            .is_some()
    {
        return Err(Error::bad("vfsMount needs a fresh empty private directory"));
    }
    for (rel, e) in baseline.entries() {
        let dest = dir.join(rel);
        if let Some(hash) = e.hash {
            if !e.present {
                services
                    .attachments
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
                let bytes = e.read_chunk(&services.db, offset).await?;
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

pub async fn sync_back_mount(
    services: &Capabilities,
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
    let mut writeback = MountWriteback::new(baseline)?;
    while let Some((rel, bytes)) = recv.recv().await {
        writeback
            .stage_file(&services.db, rel, blobs::prepare(bytes).await?)
            .await?;
    }
    let scan = worker.await.map_err(|e| Error::internal(e.to_string()))??;
    writeback.commit(&services.db, path, scan, author).await
}
