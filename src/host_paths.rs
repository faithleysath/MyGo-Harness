use std::{
    borrow::Cow,
    io,
    path::{Path, PathBuf},
};
pub(crate) fn resolve_relative<'a>(home: &Path, path: &'a Path) -> io::Result<Cow<'a, Path>> {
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "drive-relative path is on a different drive from home; specify an absolute path",
                ));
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
            resolve_relative(home, path).map(Cow::into_owned)
        }
        None => Ok(home.ok_or_else(missing_home)?.to_path_buf()),
    }
}
