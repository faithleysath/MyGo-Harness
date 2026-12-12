use crate::{Error, Result, store::Db};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const WAL_MARK_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Serialize, Deserialize)]
struct WalMarkFile {
    db_epoch: String,
    mark: i64,
    updated_at: i64,
}

fn db_parent_dir(db_path: &Path) -> &Path {
    match db_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

fn mark_file_path(db_path: &Path) -> PathBuf {
    let mut os = OsString::from(db_path.as_os_str());
    os.push(".mark");
    PathBuf::from(os)
}

fn wal_file_path(db_path: &Path) -> PathBuf {
    let mut os = OsString::from(db_path.as_os_str());
    os.push("-wal");
    PathBuf::from(os)
}

fn backups_dir(db_path: &Path) -> PathBuf {
    db_parent_dir(db_path).join("backups")
}

fn ensure_backups_dir(dir: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn read_mark_file(db_path: &Path) -> Option<WalMarkFile> {
    let path = mark_file_path(db_path);
    let raw = fs::read(&path).ok()?;
    let parsed: WalMarkFile = serde_json::from_slice(&raw).ok()?;
    if parsed.db_epoch.is_empty() || parsed.mark < 0 {
        return None;
    }
    Some(parsed)
}

pub(super) fn write_mark_file(db_path: &Path, db_epoch: &str, mark: i64) -> io::Result<()> {
    let dest = mark_file_path(db_path);
    let dir = db_parent_dir(&dest);
    let payload = serde_json::to_vec(&WalMarkFile {
        db_epoch: db_epoch.to_owned(),
        mark,
        updated_at: mygo_base::utc::now_ms(),
    })
    .map_err(io::Error::other)?;

    let mut attempt = 0u32;
    let (tmp_path, mut file) = loop {
        let candidate = dir.join(format!(
            ".mygo-wal-mark.{}.{attempt}.tmp",
            std::process::id()
        ));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&candidate) {
            Ok(f) => break (candidate, f),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => attempt += 1,
            Err(err) => return Err(err),
        }
    };

    let res = (|| -> io::Result<()> {
        file.write_all(&payload)?;
        file.write_all(b"\n")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, &dest)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

fn rescue_rolledback_wal(db_path: &Path, expected_mark: i64) -> io::Result<Option<PathBuf>> {
    let wal = wal_file_path(db_path);
    let meta = match fs::metadata(&wal) {
        Ok(m) if m.is_file() && m.len() > 0 => m,
        _ => return Ok(None),
    };
    let _ = meta;
    let dir = backups_dir(db_path);
    ensure_backups_dir(&dir)?;
    let dest = dir.join(format!("rolledback-mark-{expected_mark}.sqlite3-wal"));
    if dest.try_exists()? {
        return Ok(Some(dest));
    }

    let tmp = dir.join(format!(
        ".rolledback-wal.{}.{}.tmp",
        expected_mark,
        std::process::id()
    ));
    let res = (|| -> io::Result<()> {
        let mut src = File::open(&wal)?;
        let mut opts = OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut dst = opts.open(&tmp)?;
        io::copy(&mut src, &mut dst)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            dst.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        dst.sync_all()?;
        drop(dst);
        fs::rename(&tmp, &dest)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res.map(|()| Some(dest))
}

/// Verify the database against the external WAL mark file before writing to an existing database.
/// Returns the floor mark that the next startup mark must stay strictly above.
pub(super) fn check_startup_rollback(
    conn: &Connection,
    db_path: &Path,
    allow_db_rollback: bool,
) -> Result<i64> {
    let Some(sidecar) = read_mark_file(db_path) else {
        return Ok(0);
    };
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT db_epoch, wal_mark FROM local_node WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((db_epoch, found_mark)) = row else {
        return Ok(0);
    };
    if sidecar.db_epoch != db_epoch {
        tracing::warn!(
            expected_epoch = %sidecar.db_epoch,
            found_epoch = %db_epoch,
            "database epoch changed; re-baselining WAL sentinel mark"
        );
        return Ok(found_mark);
    }
    if found_mark < sidecar.mark {
        let rescued = match rescue_rolledback_wal(db_path, sidecar.mark) {
            Ok(path) => path,
            Err(err) => {
                tracing::warn!(%err, "failed to copy rolled-back WAL file");
                None
            }
        };
        if !allow_db_rollback {
            let wal_note = match rescued {
                Some(path) => format!("; preserved raw WAL at {}", path.display()),
                None => String::new(),
            };
            return Err(Error::internal(format!(
                "database rollback detected: local wal_mark ({found_mark}) is behind sidecar mark ({}) for epoch {db_epoch}{wal_note}. Restore a newer backup or restart with `mygo daemon --allow-db-rollback` to accept the current database state.",
                sidecar.mark
            )));
        }
        tracing::warn!(
            found_mark,
            expected_mark = sidecar.mark,
            db_epoch = %db_epoch,
            rescued_wal = ?rescued,
            "allowing database rollback per --allow-db-rollback; advancing WAL mark above previous high-water"
        );
        return Ok(sidecar.mark);
    }
    Ok(found_mark)
}

pub(super) fn advance_mark_in_tx(conn: &Connection, floor: i64) -> Result<(String, i64)> {
    let (db_epoch, current): (String, i64) = conn.query_row(
        "SELECT db_epoch, wal_mark FROM local_node WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let next = current.max(floor).saturating_add(1);
    conn.execute(
        "UPDATE local_node SET wal_mark=?1 WHERE id=1",
        params![next],
    )?;
    Ok((db_epoch, next))
}

pub async fn keep_wal_mark(db: Db, stop: CancellationToken) {
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep(WAL_MARK_INTERVAL) => {}
        }
        if let Err(err) = db.flush_wal_mark().await {
            tracing::warn!(%err, "periodic WAL sentinel mark failed");
        }
    }
}
