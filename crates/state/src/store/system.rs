use super::Db;
use crate::Result;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseSettings {
    pub release_channel: String,
    pub release_source: String,
}

impl ReleaseSettings {
    fn read(conn: &Connection) -> rusqlite::Result<Self> {
        conn.query_row(
            "SELECT release_channel, release_source FROM local_node WHERE id=1",
            [],
            |row| {
                Ok(Self {
                    release_channel: row.get(0)?,
                    release_source: row.get(1)?,
                })
            },
        )
    }

    /// A locked database belongs to the live daemon. Only that case permits IPC retry.
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    pub fn try_read_offline(path: &std::path::Path) -> std::io::Result<Option<Self>> {
        use rusqlite::{ErrorCode, OpenFlags};
        let read = || {
            let db = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            // The rusqlite busy_timeout helper requires a newer SQLite than macOS ships.
            let _ = db.execute_batch("PRAGMA busy_timeout = 1000");
            let version = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if let Err(e) = super::validate_schema_version(version) {
                return Ok(Err(std::io::Error::other(e.to_string())));
            }
            Self::read(&db).map(Ok)
        };
        match read() {
            Ok(settings) => settings.map(Some),
            Err(err)
                if matches!(
                    err.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                ) =>
            {
                Ok(None)
            }
            Err(err) => Err(std::io::Error::other(err)),
        }
    }
}

impl Db {
    pub async fn release_settings(&self) -> Result<ReleaseSettings> {
        self.call(|s| Ok(ReleaseSettings::read(&s.conn)?)).await
    }

    pub async fn set_release_settings(&self, settings: ReleaseSettings) -> Result<ReleaseSettings> {
        self.write(
            move |tx| {
                let changed = tx.execute(
                    "UPDATE local_node SET release_channel=?, release_source=? WHERE id=1",
                    (&settings.release_channel, &settings.release_source),
                )?;
                if changed == 0 {
                    return Err(rusqlite::Error::QueryReturnedNoRows.into());
                }
                Ok(settings)
            },
            |_, settings| Ok(settings),
        )
        .await
    }

    pub async fn active_branch_count(&self) -> Result<i64> {
        self.call(|s| Ok(s.conn.query_row(
            "SELECT count(*) FROM branches WHERE deleted=0 AND coalesce(local_status, status) IN ('running', 'pausing')",
            [],
            |r| r.get(0),
        )?)).await
    }
}
