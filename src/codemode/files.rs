use std::{
    borrow::Cow,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{HostError, Reply, io::BODY_LIMIT, streams::CHUNK};

pub(crate) async fn execute_local(
    app: &crate::App,
    cancel: &CancellationToken,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    check_cancel(cancel)?;
    let home = app.codemode.home_dir();
    if op == "fs.rename" {
        let from = path_arg(args, "from")?;
        let to = path_arg(args, "to")?;
        tokio::fs::rename(resolve_path(home, from)?, resolve_path(home, to)?)
            .await
            .map_err(|e| {
                HostError::from(e).context(format!("{op} {} to {}", from.display(), to.display()))
            })?;
        return Ok(Reply::value(Value::Null));
    }
    let path = path_arg(args, "path")?;
    let resolved = resolve_path(home, path)?;
    let at_path = |e: io::Error| HostError::from(e).context(format!("{op} {}", path.display()));
    let value = match op {
        "fs.read" | "fs.write" => {
            if flag(args, "stream", false)? {
                return Err("streaming fs operations require stream RPC".into());
            }
            let access = if op == "fs.read" {
                if let Some(encoding) = args.get("encoding")
                    && encoding.as_str() != Some("utf8")
                {
                    return Err("encoding requires a buffered utf8 read".into());
                }
                Access::Read
            } else if flag(args, "append", false)? {
                Access::Append
            } else {
                Access::Overwrite
            };
            if !matches!(access, Access::Read) && data.is_none() {
                return Err("fs.write requires data".into());
            }
            if data.is_some() && matches!(access, Access::Read) {
                return Err(format!("{op} does not take data in this mode").into());
            }
            if data.as_ref().is_some_and(|bytes| bytes.len() > BODY_LIMIT) {
                return Err(
                    io::Error::new(io::ErrorKind::FileTooLarge, "input exceeds 8 MiB").into(),
                );
            }
            let (offset, length) = if op == "fs.read" {
                let offset = opt_safe_u64(args, "offset")?;
                let length = opt_safe_u64(args, "length")?;
                if length.is_some_and(|n| n > BODY_LIMIT as u64) {
                    return Err(
                        io::Error::new(io::ErrorKind::FileTooLarge, "file read exceeds 8 MiB")
                            .into(),
                    );
                }
                (offset, length)
            } else {
                (None, None)
            };
            let owned_path = resolved.into_owned();
            let cancel = cancel.clone();
            return tokio::task::spawn_blocking(move || {
                let mut file = open_regular(&owned_path, access, &cancel)?;
                if let Some(bytes) = data {
                    for chunk in bytes.chunks(CHUNK) {
                        check_cancel(&cancel)?;
                        file.write_all(chunk)?;
                    }
                    return Ok(Reply::value(json!(bytes.len())));
                }
                Ok(Reply {
                    value: Value::Null,
                    data: Some(read_buffered(file, offset, length, &cancel)?.into()),
                })
            })
            .await
            .map_err(|e| format!("{op}: {e}"))?
            .map_err(|e: HostError| e.context(format!("{op} {}", path.display())));
        }
        "fs.realpath" => {
            let canonical = tokio::fs::canonicalize(resolved).await.map_err(at_path)?;
            Value::String(canonical.to_string_lossy().into_owned())
        }
        "fs.readDir" => {
            return Err("fs.readDir requires stream RPC".into());
        }
        "fs.stat" => {
            let metadata = if flag(args, "followSymlinks", true)? {
                tokio::fs::metadata(resolved).await
            } else {
                tokio::fs::symlink_metadata(resolved).await
            }
            .map_err(at_path)?;
            let modified = metadata.modified().map_err(at_path)?;
            let mtime_ms = match modified.duration_since(UNIX_EPOCH) {
                Ok(duration) => duration.as_secs_f64() * 1000.0,
                Err(e) => -e.duration().as_secs_f64() * 1000.0,
            };
            json!({"type": file_type(metadata.file_type()), "size": metadata.len(), "mtimeMs": mtime_ms})
        }
        "fs.mkdir" => {
            if flag(args, "recursive", false)? {
                tokio::fs::create_dir_all(resolved).await
            } else {
                tokio::fs::create_dir(resolved).await
            }
            .map_err(at_path)?;
            Value::Null
        }
        "fs.remove" => {
            let recursive = flag(args, "recursive", false)?;
            remove(&resolved, recursive, cancel)
                .await
                .map_err(at_path)?;
            Value::Null
        }
        _ => return Err(format!("unknown file operation {op}").into()),
    };
    Ok(Reply::value(value))
}

pub(crate) fn validate_stream_read(args: &Value, has_data: bool) -> Result<String, HostError> {
    if args.get("encoding").is_some() {
        return Err("encoding requires a buffered utf8 read".into());
    }
    if opt_safe_u64(args, "offset")?.is_some() || opt_safe_u64(args, "length")?.is_some() {
        return Err("offset and length require a buffered read".into());
    }
    if has_data {
        return Err("fs.read does not take data in this mode".into());
    }
    Ok(path_arg(args, "path")?.to_string_lossy().into_owned())
}

pub(crate) fn validate_stream_write(
    args: &Value,
    has_data: bool,
) -> Result<(String, bool), HostError> {
    if has_data {
        return Err("fs.write does not take data in this mode".into());
    }
    let append = flag(args, "append", false)?;
    let path = path_arg(args, "path")?.to_string_lossy().into_owned();
    Ok((path, append))
}

fn validate_path_str<'a>(op: &str, path_str: &'a str) -> Result<&'a Path, HostError> {
    if path_str.is_empty() || path_str.contains('\0') {
        return Err(format!("{op}: path must be nonempty without NUL").into());
    }
    Ok(Path::new(path_str))
}

pub(crate) async fn open_stream_read(
    app: &crate::App,
    path_str: &str,
    cancel: &CancellationToken,
) -> Result<tokio::fs::File, HostError> {
    check_cancel(cancel)?;
    let path = validate_path_str("fs.read", path_str)?;
    let owned = resolve_path(app.codemode.home_dir(), path)?.into_owned();
    let cancel = cancel.clone();
    tokio::task::spawn_blocking(move || {
        let file = open_regular(&owned, Access::Read, &cancel)?;
        Ok::<_, io::Error>(tokio::fs::File::from_std(file))
    })
    .await
    .map_err(|e| HostError::from(format!("fs.read: {e}")))?
    .map_err(|e| HostError::from(e).context(format!("fs.read {path_str}")))
}

pub(crate) async fn open_stream_write(
    app: &crate::App,
    path_str: &str,
    append: bool,
    cancel: &CancellationToken,
) -> Result<tokio::fs::File, HostError> {
    check_cancel(cancel)?;
    let path = validate_path_str("fs.write", path_str)?;
    let owned = resolve_path(app.codemode.home_dir(), path)?.into_owned();
    let access = if append {
        Access::Append
    } else {
        Access::Overwrite
    };
    let cancel = cancel.clone();
    tokio::task::spawn_blocking(move || {
        let file = open_regular(&owned, access, &cancel)?;
        Ok::<_, io::Error>(tokio::fs::File::from_std(file))
    })
    .await
    .map_err(|e| HostError::from(format!("fs.write: {e}")))?
    .map_err(|e| HostError::from(e).context(format!("fs.write {path_str}")))
}

pub(crate) async fn open_read_dir(
    app: &crate::App,
    path_str: &str,
    cancel: &CancellationToken,
) -> Result<tokio::fs::ReadDir, HostError> {
    check_cancel(cancel)?;
    let path = validate_path_str("fs.readDir", path_str)?;
    let resolved = resolve_path(app.codemode.home_dir(), path)?;
    let dir = tokio::fs::read_dir(resolved)
        .await
        .map_err(|e| HostError::from(e).context(format!("fs.readDir {path_str}")))?;
    check_cancel(cancel)?;
    Ok(dir)
}

pub(crate) async fn next_dir_entry(
    dir: &mut tokio::fs::ReadDir,
) -> Result<Option<(String, &'static str)>, HostError> {
    match dir.next_entry().await? {
        Some(entry) => {
            let name = entry.file_name().into_string().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "directory entry name is not UTF-8",
                )
            })?;
            Ok(Some((name, file_type(entry.file_type().await?))))
        }
        None => Ok(None),
    }
}

pub(crate) fn path_arg<'a>(args: &'a Value, key: &str) -> Result<&'a Path, HostError> {
    let path = args[key]
        .as_str()
        .filter(|s| !s.is_empty() && !s.contains('\0'))
        .ok_or_else(|| format!("{key} must be a nonempty path without NUL"))?;
    Ok(Path::new(path))
}

pub(crate) fn resolve_path<'a>(
    home: Option<&Path>,
    path: &'a Path,
) -> Result<Cow<'a, Path>, HostError> {
    if path.is_absolute() {
        return Ok(Cow::Borrowed(path));
    }
    let home =
        home.ok_or("service user home directory is unavailable; specify an absolute path")?;
    if let Some(raw) = path.to_str() {
        if raw == "~" {
            return Ok(Cow::Owned(home.to_path_buf()));
        }
        if let Some(rest) = raw.strip_prefix("~/") {
            #[cfg(windows)]
            let rest = rest.trim_start_matches(['/', '\\']);
            #[cfg(not(windows))]
            let rest = rest.trim_start_matches('/');
            return Ok(Cow::Owned(if rest.is_empty() {
                home.to_path_buf()
            } else {
                home.join(rest)
            }));
        }
        #[cfg(windows)]
        if let Some(rest) = raw.strip_prefix("~\\") {
            let rest = rest.trim_start_matches(['/', '\\']);
            return Ok(Cow::Owned(if rest.is_empty() {
                home.to_path_buf()
            } else {
                home.join(rest)
            }));
        }
    }
    #[cfg(windows)]
    let path = {
        use std::path::{Component, Prefix};
        let mut parts = path.components();
        if let Some(Component::Prefix(prefix)) = parts.next() {
            // C:file names a path relative to the current directory on C:.
            let same_drive = matches!(home.components().next(), Some(Component::Prefix(base))
                if matches!(base.kind(), Prefix::Disk(d) | Prefix::VerbatimDisk(d)
                    if prefix.kind() == Prefix::Disk(d)));
            if !same_drive {
                return Err(io::Error::new(io::ErrorKind::InvalidInput,
                    "drive-relative path is on a different drive from home; specify an absolute path").into());
            }
            parts.as_path()
        } else {
            path
        }
    };
    Ok(Cow::Owned(home.join(path)))
}

pub(crate) fn resolve_cwd(home: Option<&Path>, cwd: Option<&str>) -> io::Result<PathBuf> {
    let missing_home = || {
        io::Error::new(
            io::ErrorKind::NotFound,
            "service user home directory is unavailable; specify cwd",
        )
    };
    match cwd {
        Some(s) => {
            if s.is_empty() || s.contains('\0') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cwd must be a valid path",
                ));
            }
            let path = Path::new(s);
            if path.is_absolute() {
                return Ok(path.to_path_buf());
            }
            let home = home.ok_or_else(missing_home)?;
            resolve_path(Some(home), path)
                .map(Cow::into_owned)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message().to_owned()))
        }
        None => Ok(home.ok_or_else(missing_home)?.to_path_buf()),
    }
}

pub(crate) fn opt_safe_u64(args: &Value, key: &str) -> Result<Option<u64>, HostError> {
    args.get(key)
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_u64()
                .filter(|n| *n <= 9_007_199_254_740_991)
                .ok_or_else(|| {
                    HostError::from(format!("{key} must be a nonnegative safe integer"))
                })
        })
        .transpose()
}

pub(crate) fn flag(args: &Value, key: &str, default: bool) -> Result<bool, HostError> {
    match args.get(key) {
        Some(v) => v
            .as_bool()
            .ok_or_else(|| format!("{key} must be a boolean").into()),
        None => Ok(default),
    }
}

pub(super) fn file_type(ty: fs::FileType) -> &'static str {
    if ty.is_file() {
        "file"
    } else if ty.is_dir() {
        "directory"
    } else if ty.is_symlink() {
        "symlink"
    } else {
        "other"
    }
}

async fn remove(path: &Path, recursive: bool, cancel: &CancellationToken) -> io::Result<()> {
    // Strip a final separator or `/.` so that lstat examines the link itself.
    let leaf = path.components().as_path();
    let ty = tokio::fs::symlink_metadata(leaf).await?.file_type();
    check_cancel(cancel)?;
    if remove_non_dir(if ty.is_symlink() { leaf } else { path }, ty).await? {
        return Ok(());
    }
    if recursive {
        remove_dir_recursive(leaf, cancel).await
    } else {
        tokio::fs::remove_dir(leaf).await
    }
}

// Removes symlinks (including Windows directory symlinks) and non-directory files;
// returns Ok(false) when the entry is a real directory.
async fn remove_non_dir(path: &Path, ty: fs::FileType) -> io::Result<bool> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        if ty.is_symlink_dir() {
            tokio::fs::remove_dir(path).await?;
            return Ok(true);
        }
    }
    if ty.is_symlink() || !ty.is_dir() {
        tokio::fs::remove_file(path).await?;
        return Ok(true);
    }
    Ok(false)
}

async fn remove_dir_recursive(root: &Path, cancel: &CancellationToken) -> io::Result<()> {
    let mut stack = vec![(root.to_path_buf(), false)];
    while let Some((dir, ready)) = stack.pop() {
        check_cancel(cancel)?;
        if ready {
            tokio::fs::remove_dir(&dir).await?;
            continue;
        }
        stack.push((dir.clone(), true));
        let mut entries = tokio::fs::read_dir(&dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            check_cancel(cancel)?;
            let child = entry.path();
            let ty = entry.file_type().await?;
            if !remove_non_dir(&child, ty).await? {
                stack.push((child, false));
            }
        }
    }
    Ok(())
}

fn check_cancel(cancel: &CancellationToken) -> io::Result<()> {
    if cancel.is_cancelled() {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Access {
    Read,
    Overwrite,
    Append,
}

fn open_regular(path: &Path, access: Access, cancel: &CancellationToken) -> io::Result<File> {
    check_cancel(cancel)?;
    let special = || io::Error::new(io::ErrorKind::Unsupported, "expected a regular file");
    #[cfg(windows)]
    if is_device_path(path) {
        return Err(special());
    }
    match fs::metadata(path) {
        Ok(metadata) if !metadata.is_file() => return Err(special()),
        Err(e) if e.kind() != io::ErrorKind::NotFound || matches!(access, Access::Read) => {
            return Err(e);
        }
        _ => (),
    }

    let mut options = OpenOptions::new();
    match access {
        Access::Read => options.read(true),
        Access::Overwrite => options.write(true).create(true),
        Access::Append => options.append(true).create(true),
    };
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        // A FIFO or terminal can replace the path between metadata and open.
        options.custom_flags((OFlags::NONBLOCK | OFlags::NOCTTY).bits() as _);
    }
    check_cancel(cancel)?;
    let file = options.open(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_DISK, GetFileType};
        // SAFETY: the file owns the handle throughout this call.
        if unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK {
            return Err(special());
        }
    }
    if !file.metadata()?.is_file() {
        return Err(special());
    }
    check_cancel(cancel)?;
    if matches!(access, Access::Overwrite) {
        file.set_len(0)?;
    }
    Ok(file)
}

fn read_buffered(
    mut file: File,
    offset: Option<u64>,
    length: Option<u64>,
    cancel: &CancellationToken,
) -> io::Result<Vec<u8>> {
    let too_large = || io::Error::new(io::ErrorKind::FileTooLarge, "file exceeds 8 MiB");
    let size = file.metadata()?.len();
    let start = offset.unwrap_or(0);
    // Virtual regular files (e.g., Linux `/proc/*`, `/sys/*`) report `st_size == 0` yet yield data on read.
    if length == Some(0) || (size > 0 && start >= size) {
        return Ok(Vec::new());
    }
    let available = size.saturating_sub(start);
    let limit = match length {
        Some(n) if n > BODY_LIMIT as u64 => return Err(too_large()),
        Some(n) => n as usize,
        None => {
            if available > BODY_LIMIT as u64 {
                return Err(too_large());
            }
            BODY_LIMIT
        }
    };
    if start > 0 {
        file.seek(SeekFrom::Start(start))?;
    }
    let mut data = vec![0; available.min(limit as u64) as usize];
    let mut used = 0;
    while length.is_none() || used < limit {
        check_cancel(cancel)?;
        // Probe EOF at the reported size before growing the final buffer. Some
        // virtual files report zero, and an ordinary file can grow or shrink.
        let mut probe = [0];
        let end = data.len().min(used + CHUNK);
        let dest = if used == end {
            &mut probe[..]
        } else {
            &mut data[used..end]
        };
        let n = match file.read(dest) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            n => n?,
        };
        if n == 0 {
            break;
        }
        if used == end {
            if used == limit {
                return Err(too_large());
            }
            let new_len = limit.min(CHUNK.max(used * 2));
            data.reserve_exact(new_len - used);
            data.resize(new_len, 0);
            data[used] = probe[0];
        }
        used += n;
    }
    data.truncate(used);
    Ok(data)
}

#[cfg(windows)]
fn is_device_path(path: &Path) -> bool {
    use std::path::{Component, Prefix};
    match path.components().next() {
        Some(Component::Prefix(p)) => match p.kind() {
            Prefix::DeviceNS(_) | Prefix::Verbatim(_) => true,
            Prefix::UNC(_, share) | Prefix::VerbatimUNC(_, share) => {
                share.eq_ignore_ascii_case("pipe") || share.eq_ignore_ascii_case("mailslot")
            }
            _ => false,
        },
        _ => false,
    }
}
