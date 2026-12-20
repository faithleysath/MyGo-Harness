use rustix::fs::{self, CWD, Mode, OFlags as F};
use serde_json::{Value as V, json};
use std::io::{Error, ErrorKind, Result};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

// Resolve every component relative to the already-open parent, never re-open a checked path.
fn parent<'a>(root: &str, relative: &'a str, op: &str) -> Result<(std::os::fd::OwnedFd, &'a str)> {
    let denied = || Error::from(ErrorKind::PermissionDenied);
    if !Path::new(root).is_absolute() || relative.contains(['%', '\\', ':', '\0']) {
        return Err(denied());
    }
    let flags = F::NOFOLLOW | F::CLOEXEC | F::NONBLOCK;
    let mut dir = fs::openat(CWD, root, flags | F::RDONLY | F::DIRECTORY, Mode::empty())?;
    let mut parts = relative.split('/').peekable();
    let name = loop {
        let p = parts.next().ok_or_else(denied)?;
        if relative.is_empty() && matches!(op, "list" | "stat") {
            break ".";
        }
        if matches!(p, "" | "." | "..") {
            return Err(denied());
        }
        if parts.peek().is_none() {
            break p;
        }
        dir = fs::openat(&dir, p, flags | F::RDONLY | F::DIRECTORY, Mode::empty())?;
    };
    Ok((dir, name))
}
pub struct Destination {
    dir: std::os::fd::OwnedFd,
    name: String,
    temp: String,
    file: File,
}
impl Drop for Destination {
    fn drop(&mut self) {
        let _ = fs::unlinkat(&self.dir, self.temp.as_str(), fs::AtFlags::empty());
    }
}
impl Destination {
    pub fn create(root: &str, relative: &str) -> Result<Self> {
        let (dir, name) = parent(root, relative, "write")?;
        let temp = format!(
            ".mygo-{}",
            mygo_foundation::id::UploadId::new().map_err(Error::other)?
        );
        let file = File::from(fs::openat(
            &dir,
            temp.as_str(),
            F::WRONLY | F::CREATE | F::EXCL | F::CLOEXEC | F::NOFOLLOW,
            Mode::from_raw_mode(0o600),
        )?);
        Ok(Self {
            dir,
            name: name.into(),
            temp,
            file,
        })
    }
    pub fn push(&mut self, b: &[u8]) -> Result<()> {
        self.file.write_all(b)
    }
    pub fn publish(self, exclusive: bool) -> Result<()> {
        self.file.sync_all()?;
        if exclusive {
            fs::linkat(
                &self.dir,
                self.temp.as_str(),
                &self.dir,
                self.name.as_str(),
                fs::AtFlags::empty(),
            )?;
        } else {
            if let Ok(stat) =
                fs::statat(&self.dir, self.name.as_str(), fs::AtFlags::SYMLINK_NOFOLLOW)
                && !fs::FileType::from_raw_mode(stat.st_mode).is_file()
            {
                return Err(ErrorKind::PermissionDenied.into());
            }
            fs::renameat(&self.dir, self.temp.as_str(), &self.dir, self.name.as_str())?;
        }
        Ok(())
    }
}
pub fn open(root: &str, relative: &str) -> Result<File> {
    let (dir, name) = parent(root, relative, "read")?;
    let f = File::from(fs::openat(
        &dir,
        name,
        F::RDONLY | F::NONBLOCK | F::CLOEXEC | F::NOFOLLOW,
        Mode::empty(),
    )?);
    if !f.metadata()?.is_file() {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(f)
}
pub fn access(
    root: &str,
    relative: &str,
    op: &str,
    input: Option<&[u8]>,
) -> Result<(V, Option<Vec<u8>>)> {
    let denied = || Error::from(ErrorKind::PermissionDenied);
    if op == "write" {
        let data = input.ok_or_else(denied)?;
        let mut dest = Destination::create(root, relative)?;
        dest.push(data)?;
        dest.publish(false)?;
        return Ok((json!({"length":data.len()}), None));
    }
    let (dir, name) = parent(root, relative, op)?;
    let flags = F::NOFOLLOW | F::CLOEXEC | F::NONBLOCK;
    match op {
        "mkdir" => {
            fs::mkdirat(&dir, name, Mode::from_raw_mode(0o700))?;
            return Ok((json!({}), None));
        }
        "rm" => {
            fs::unlinkat(&dir, name, fs::AtFlags::empty())?;
            return Ok((json!({}), None));
        }
        "list" => {
            let fd = fs::openat(&dir, name, flags | F::RDONLY | F::DIRECTORY, Mode::empty())?;
            let mut entries = vec![];
            for e in fs::Dir::new(fd)? {
                let e = e?;
                let s = e.file_name().to_str().map_err(|_| denied())?;
                if !matches!(s, "." | "..") {
                    entries.push(json!({"name":s}))
                }
                if entries.len() > 4096 {
                    return Err(denied());
                }
            }
            return Ok((json!(entries), None));
        }
        _ => (),
    }
    let f = File::from(fs::openat(&dir, name, flags | F::RDONLY, Mode::empty())?);
    let m = f.metadata()?;
    if op == "stat" {
        return Ok((
            json!({"kind":if m.is_dir(){"dir"}else{"file"},"length":m.len()}),
            None,
        ));
    }
    if !m.is_file() {
        return Err(denied());
    }
    match op {
        "read" => {
            let mut b = vec![];
            f.take(6000001).read_to_end(&mut b)?;
            if b.len() > 6000000 {
                return Err(denied());
            }
            Ok((json!({"length":b.len()}), Some(b)))
        }
        _ => Err(denied()),
    }
}
