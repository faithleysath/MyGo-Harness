use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{Connection, OptionalExtension, params, types::Value as SqlValue};
use serde_json::{Map, Value, json};

use crate::{Error, Result, id::BranchId, store::Db};

const MAX_SCRATCH_ENTRY_BYTES: usize = 64 * 1024;
const MAX_SCRATCH_KEYS_PER_BUCKET: usize = 128;
const MAX_QUERY_BYTES: usize = 4 * 1024 * 1024;
const MAX_EXT_DB_ROWS: usize = 10_000;
const MAX_EXT_DB_BYTES: u64 = 256 * 1024 * 1024;
const EXT_DB_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounded in-memory per-`(BranchId, ext_id)` ephemeral scratchpad KV (`ext.scratch`).
/// Zero SQLite I/O; reclaimed when a branch is deleted or cleared.
#[derive(Default)]
pub struct ScratchStore {
    buckets: Mutex<HashMap<(BranchId, String), HashMap<String, Value>>>,
}

impl ScratchStore {
    pub fn get(&self, bid: BranchId, ext_id: &str, key: &str) -> Option<Value> {
        let map = self.buckets.lock().unwrap();
        map.get(&(bid, ext_id.to_owned()))
            .and_then(|b| b.get(key))
            .cloned()
    }

    pub fn set(&self, bid: BranchId, ext_id: &str, key: String, value: Value) -> Result<()> {
        if key.is_empty() || key.len() > 256 {
            return Err(Error::bad("scratch key must be 1..=256 bytes"));
        }
        let encoded_len = serde_json::to_vec(&value)
            .map_err(|e| Error::bad(format!("invalid scratch value: {e}")))?
            .len();
        if encoded_len > MAX_SCRATCH_ENTRY_BYTES {
            return Err(Error::bad(format!(
                "scratch entry exceeds {} KiB limit",
                MAX_SCRATCH_ENTRY_BYTES / 1024
            )));
        }
        let mut map = self.buckets.lock().unwrap();
        let bucket = map.entry((bid, ext_id.to_owned())).or_default();
        if !bucket.contains_key(&key) && bucket.len() >= MAX_SCRATCH_KEYS_PER_BUCKET {
            return Err(Error::bad("scratch key limit reached for this branch"));
        }
        bucket.insert(key, value);
        Ok(())
    }

    pub fn delete(&self, bid: BranchId, ext_id: &str, key: &str) {
        let mut map = self.buckets.lock().unwrap();
        if let Some(bucket) = map.get_mut(&(bid, ext_id.to_owned())) {
            bucket.remove(key);
            if bucket.is_empty() {
                map.remove(&(bid, ext_id.to_owned()));
            }
        }
    }

    pub fn clear_branch(&self, bid: BranchId) {
        let mut map = self.buckets.lock().unwrap();
        map.retain(|(b, _), _| *b != bid);
    }

    pub fn clear_ext(&self, ext_id: &str) {
        let mut map = self.buckets.lock().unwrap();
        map.retain(|(_, e), _| e != ext_id);
    }
}

/// Cluster-synced LWW CRDT KV store backed by main DB's `ext_kv` table.
pub async fn kv_get(db: &Db, ext_id: String, key: String) -> Result<Option<Value>> {
    db.call(move |s| {
        let raw: Option<String> = s
            .conn
            .prepare_cached(
                "SELECT value_json FROM ext_kv WHERE ext_id=?1 AND key=?2 AND deleted=0",
            )?
            .query_row(params![ext_id, key], |r| r.get(0))
            .optional()?;
        Ok(raw.and_then(|txt| serde_json::from_str(&txt).ok()))
    })
    .await
}

pub(crate) fn kv_fits(conn: &Connection, ext: &str, key: &str, bytes: usize) -> Result<bool> {
    let (keys, used): (i64, i64) = conn.prepare_cached("SELECT count(*),coalesce(sum(length(CAST(value_json AS BLOB))),0) FROM ext_kv INDEXED BY ext_kv_live_sizes WHERE ext_id=? AND deleted=0 AND key<>?")?
        .query_row((ext,key), |r| Ok((r.get(0)?,r.get(1)?)))?;
    Ok(keys < 1024 && used.saturating_add(bytes as i64) <= 8 * 1024 * 1024)
}

pub async fn kv_set(db: &Db, ext_id: String, key: String, value: Value) -> Result<()> {
    if key.is_empty() || key.len() > 256 {
        return Err(Error::bad("ext.kv key must be 1..=256 bytes"));
    }
    let encoded = serde_json::to_string(&value)
        .map_err(|e| Error::bad(format!("invalid ext.kv value: {e}")))?;
    if encoded.len() > 256 * 1024 {
        return Err(Error::bad("ext.kv value exceeds 256 KiB limit"));
    }
    db.write(
        move |tx| {
            let scope: Option<String> = tx
                .prepare_cached("SELECT scope FROM extensions WHERE id=?1")?
                .query_row([&ext_id], |r| r.get(0))
                .optional()?;
            let is_cluster = scope.as_deref() == Some("cluster");
            let ts = tx.tick_hlc()?;

            if !kv_fits(tx, &ext_id, &key, encoded.len())? {
                return Err(Error::bad(
                    "ext.kv exceeds 1024 live keys or 8 MiB per extension",
                ));
            }
            tx.prepare_cached(
                "INSERT INTO ext_kv(ext_id, key, value_json, deleted, hlc_ts)
                 VALUES(?1, ?2, ?3, 0, ?4)
                 ON CONFLICT(ext_id, key) DO UPDATE SET
                   value_json=excluded.value_json,
                   deleted=0,
                   hlc_ts=excluded.hlc_ts",
            )?
            .execute(params![ext_id, key, encoded, ts])?;
            if is_cluster {
                tx.stage_catalog();
            }
            Ok(())
        },
        |_, ()| Ok(()),
    )
    .await
}

pub async fn kv_delete(db: &Db, ext_id: String, key: String) -> Result<()> {
    db.write(
        move |tx| {
            let scope: Option<String> = tx
                .prepare_cached("SELECT scope FROM extensions WHERE id=?1")?
                .query_row([&ext_id], |r| r.get(0))
                .optional()?;
            let is_cluster = scope.as_deref() == Some("cluster");
            let ts = tx.tick_hlc()?;

            tx.prepare_cached(
                "INSERT INTO ext_kv(ext_id, key, value_json, deleted, hlc_ts)
                 VALUES(?1, ?2, 'null', 1, ?3)
                 ON CONFLICT(ext_id, key) DO UPDATE SET
                   value_json='null',
                   deleted=1,
                   hlc_ts=excluded.hlc_ts",
            )?
            .execute(params![ext_id, key, ts])?;
            if is_cluster {
                tx.stage_catalog();
            }
            Ok(())
        },
        |_, ()| Ok(()),
    )
    .await
}

pub async fn kv_list(
    db: &Db,
    ext_id: String,
    prefix: Option<String>,
) -> Result<Vec<(String, Value)>> {
    db.call(move |s| {
        let mut out = Vec::new();
        let prefix = prefix.unwrap_or_default();
        // Keys are UTF-8 TEXT with BINARY collation. FF sorts after every UTF-8 suffix.
        let mut end = prefix.as_bytes().to_vec();
        end.push(0xff);
        let mut stmt = s.conn.prepare_cached(
            "SELECT key, value_json FROM ext_kv WHERE ext_id=?1 AND deleted=0
             AND key>=?2 AND key<CAST(?3 AS TEXT) ORDER BY key LIMIT 1000",
        )?;
        let mut rows = stmt.query(params![ext_id, prefix, end])?;
        while let Some(r) = rows.next()? {
            let k: String = r.get(0)?;
            let raw: String = r.get(1)?;
            let val: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
            out.push((k, val));
        }
        Ok(out)
    })
    .await
}

/// Node-private isolated SQLite database manager (`<data_dir>/ext/<ext_id>.sqlite3`).
/// Completely off the main `mygo.sqlite3` writer thread — runs on `tokio::task::spawn_blocking`
/// with strict statement timeout, row limit, and disk size quota.
pub struct PrivateDbManager {
    base_dir: PathBuf,
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl PrivateDbManager {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            base_dir: data_dir.join("ext"),
            locks: Mutex::default(),
        }
    }

    pub fn db_path(&self, ext_id: &str) -> PathBuf {
        self.base_dir.join(format!("{ext_id}.sqlite3"))
    }

    fn ext_lock(&self, ext_id: &str) -> Arc<Mutex<()>> {
        let mut map = self.locks.lock().unwrap();
        map.entry(ext_id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub async fn exec(
        self: &Arc<Self>,
        ext_id: String,
        sql: String,
        params_json: Vec<Value>,
    ) -> Result<Value> {
        let mgr = Arc::clone(self);
        let handle = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || mgr.exec_sync(&handle, &ext_id, &sql, &params_json))
            .await
            .map_err(|e| Error::internal(format!("ext.db worker failed: {e}")))?
    }

    pub async fn query(
        self: &Arc<Self>,
        ext_id: String,
        sql: String,
        params_json: Vec<Value>,
    ) -> Result<Vec<Value>> {
        let mgr = Arc::clone(self);
        let handle = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || mgr.query_sync(&handle, &ext_id, &sql, &params_json))
            .await
            .map_err(|e| Error::internal(format!("ext.db worker failed: {e}")))?
    }

    pub fn remove_db(&self, ext_id: &str) -> Result<()> {
        let lock = self.ext_lock(ext_id);
        let _guard = lock.lock().unwrap();
        let path = self.db_path(ext_id);
        for file in [
            &path,
            &path.with_extension("sqlite3-wal"),
            &path.with_extension("sqlite3-shm"),
        ] {
            match std::fs::remove_file(file) {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    fn open_conn(&self, ext_id: &str, check_quota: bool) -> Result<Connection> {
        std::fs::create_dir_all(&self.base_dir)?;
        let path = self.db_path(ext_id);
        if check_quota
            && let Ok(meta) = std::fs::metadata(&path)
            && meta.len() >= MAX_EXT_DB_BYTES
        {
            return Err(Error::bad(format!(
                "ext.db size quota ({} MiB) exceeded",
                MAX_EXT_DB_BYTES / (1024 * 1024)
            )));
        }
        let mut conn = Connection::open(&path)?;
        conn.busy_timeout(EXT_DB_QUERY_TIMEOUT)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA trusted_schema = OFF;",
        )?;
        let page_size: i64 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
        conn.pragma_update(None, "max_page_count", MAX_EXT_DB_BYTES as i64 / page_size)?;
        use rusqlite::limits::Limit;
        conn.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
        conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_QUERY_BYTES as i32)?;
        conn.set_limit(Limit::SQLITE_LIMIT_COLUMN, 256)?;
        conn.authorizer(Some(private_db_authorizer))?;
        Ok(conn)
    }

    fn exec_sync(
        &self,
        handle: &tokio::runtime::Handle,
        ext_id: &str,
        sql: &str,
        params_json: &[Value],
    ) -> Result<Value> {
        let lock = self.ext_lock(ext_id);
        let _guard = lock.lock().unwrap();
        let conn = self.open_conn(ext_id, true)?;
        let interrupt = conn.get_interrupt_handle();
        let timer = handle.spawn(async move {
            tokio::time::sleep(EXT_DB_QUERY_TIMEOUT).await;
            interrupt.interrupt();
        });
        let res = if params_json.is_empty() {
            conn.execute_batch(sql)
                .map(|()| json!({ "changes": conn.changes(), "last_insert_rowid": conn.last_insert_rowid() }))
        } else {
            let bound = json_params_to_sql(params_json);
            conn.execute(sql, rusqlite::params_from_iter(bound))
                .map(|changes| json!({ "changes": changes, "last_insert_rowid": conn.last_insert_rowid() }))
        };
        timer.abort();
        res.map_err(|e| Error::bad(format!("ext.db exec failed: {e}")))
    }

    fn query_sync(
        &self,
        handle: &tokio::runtime::Handle,
        ext_id: &str,
        sql: &str,
        params_json: &[Value],
    ) -> Result<Vec<Value>> {
        let lock = self.ext_lock(ext_id);
        let _guard = lock.lock().unwrap();
        let conn = self.open_conn(ext_id, false)?;
        let interrupt = conn.get_interrupt_handle();
        let timer = handle.spawn(async move {
            tokio::time::sleep(EXT_DB_QUERY_TIMEOUT).await;
            interrupt.interrupt();
        });
        let res = (|| -> std::result::Result<Vec<Value>, rusqlite::Error> {
            let mut stmt = conn.prepare(sql)?;
            let col_names: Vec<String> = stmt.column_names().map(str::to_owned).collect();
            let bound = json_params_to_sql(params_json);
            let mut rows = stmt.query(rusqlite::params_from_iter(bound))?;
            let mut out = Vec::new();
            let mut remaining = MAX_QUERY_BYTES - 2;
            while let Some(r) = rows.next()? {
                if out.len() >= MAX_EXT_DB_ROWS {
                    break;
                }
                let too_large = || {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_TOOBIG),
                        Some("ext.db query exceeds 4 MiB".into()),
                    )
                };
                remaining = remaining
                    .checked_sub(2 + usize::from(!out.is_empty()))
                    .ok_or_else(too_large)?;
                let mut obj = Map::with_capacity(col_names.len());
                for (i, name) in col_names.iter().enumerate() {
                    let v = sql_to_json(r.get_ref(i)?);
                    let size = v.to_string().len()
                        + serde_json::Value::String(name.clone()).to_string().len()
                        + 1
                        + usize::from(i != 0);
                    remaining = remaining.checked_sub(size).ok_or_else(too_large)?;
                    obj.insert(name.clone(), v);
                }
                out.push(Value::Object(obj));
            }
            Ok(out)
        })();
        timer.abort();
        res.map_err(|e| Error::bad(format!("ext.db query failed: {e}")))
    }
}

fn private_db_authorizer(ctx: rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization {
    use rusqlite::hooks::{AuthAction::*, Authorization};
    let allowed = match ctx.action {
        Select
        | Recursive
        | CreateTable { .. }
        | CreateIndex { .. }
        | DropTable { .. }
        | DropIndex { .. }
        | CreateTrigger { .. }
        | DropTrigger { .. }
        | CreateView { .. }
        | DropView { .. }
        | Insert { .. }
        | Delete { .. }
        | Update { .. }
        | AlterTable { .. }
        | Transaction { .. }
        | Savepoint { .. }
        | Reindex { .. } => true,
        Read { table_name, .. } => !table_name.to_ascii_lowercase().starts_with("pragma_"),
        Function { function_name } => matches!(
            function_name.to_ascii_lowercase().as_str(),
            "abs"
                | "avg"
                | "char"
                | "coalesce"
                | "concat"
                | "count"
                | "date"
                | "datetime"
                | "format"
                | "glob"
                | "group_concat"
                | "hex"
                | "ifnull"
                | "iif"
                | "instr"
                | "json"
                | "json_array"
                | "json_array_length"
                | "json_extract"
                | "json_object"
                | "json_set"
                | "json_type"
                | "json_valid"
                | "julianday"
                | "length"
                | "like"
                | "likely"
                | "lower"
                | "ltrim"
                | "max"
                | "min"
                | "nullif"
                | "printf"
                | "quote"
                | "random"
                | "randomblob"
                | "replace"
                | "round"
                | "rtrim"
                | "strftime"
                | "substr"
                | "substring"
                | "sum"
                | "time"
                | "total"
                | "trim"
                | "typeof"
                | "unicode"
                | "unixepoch"
                | "upper"
                | "zeroblob"
        ),
        _ => false,
    };
    if allowed {
        Authorization::Allow
    } else {
        Authorization::Deny
    }
}

fn json_params_to_sql(values: &[Value]) -> Vec<SqlValue> {
    values
        .iter()
        .map(|v| match v {
            Value::Null => SqlValue::Null,
            Value::Bool(b) => SqlValue::Integer(i64::from(*b)),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    SqlValue::Integer(i)
                } else {
                    SqlValue::Real(n.as_f64().unwrap_or(0.0))
                }
            }
            Value::String(s) => SqlValue::Text(s.clone()),
            other => SqlValue::Text(other.to_string()),
        })
        .collect()
}

fn sql_to_json(val: rusqlite::types::ValueRef<'_>) -> Value {
    match val {
        rusqlite::types::ValueRef::Null => Value::Null,
        rusqlite::types::ValueRef::Integer(i) => json!(i),
        rusqlite::types::ValueRef::Real(f) => json!(f),
        rusqlite::types::ValueRef::Text(bytes) => {
            Value::String(String::from_utf8_lossy(bytes).into_owned())
        }
        rusqlite::types::ValueRef::Blob(bytes) => {
            use base64::prelude::{BASE64_STANDARD, Engine as _};
            Value::String(BASE64_STANDARD.encode(bytes))
        }
    }
}
