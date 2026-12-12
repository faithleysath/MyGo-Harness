use super::Store;
use crate::Result;
#[derive(Clone, Copy)]
pub(crate) struct LogicalCounts {
    pub(crate) branches: i64,
    pub(crate) messages: i64,
    pub(crate) inbox: i64,
    pub(crate) plans: i64,
    pub(crate) runs: i64,
    pub(crate) blobs: i64,
    pub(crate) blob_bytes: i64,
    pub(crate) missing_blobs: i64,
    pub(crate) mcp_configured: i64,
    pub(crate) mcp_enabled: i64,
}

fn logical_counts(s: &mut Store) -> Result<LogicalCounts> {
    let changes = s.conn.total_changes();
    let version = s
        .conn
        .prepare_cached("PRAGMA data_version")?
        .query_row([], |r| r.get(0))?;
    let committed = s.conn.is_autocommit();
    if committed
        && let Some((old_changes, old_version, counts)) = s.runtime_counts
        && (old_changes, old_version) == (changes, version)
    {
        return Ok(counts);
    }
    let counts = s
        .conn
        .prepare_cached(
            "SELECT (SELECT count(*) FROM branches WHERE deleted=0),
                (SELECT count(*) FROM messages),
                (SELECT count(*) FROM inbox),
                (SELECT count(*) FROM input_plans),
                (SELECT count(*) FROM runs),
                (SELECT count(*) FROM blobs),
                (SELECT coalesce(sum(byte_len),0) FROM blobs),
                (SELECT count(*) FROM (SELECT DISTINCT r.blob_hash FROM blob_refs r
                    WHERE NOT EXISTS (SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash))),
                count(*), coalesce(sum(enabled=1),0)
         FROM mcp_servers WHERE deleted=0",
        )?
        .query_row([], |r| {
            Ok(LogicalCounts {
                branches: r.get(0)?,
                messages: r.get(1)?,
                inbox: r.get(2)?,
                plans: r.get(3)?,
                runs: r.get(4)?,
                blobs: r.get(5)?,
                blob_bytes: r.get(6)?,
                missing_blobs: r.get(7)?,
                mcp_configured: r.get(8)?,
                mcp_enabled: r.get(9)?,
            })
        })?;
    s.runtime_counts = committed.then_some((changes, version, counts));
    Ok(counts)
}

pub(crate) struct RuntimeSnapshot {
    pub(crate) node_id: String,
    pub(crate) drift_ms: i64,
    pub(crate) active_branches: usize,
    pub(crate) page_size: i64,
    pub(crate) page_count: i64,
    pub(crate) freelist_count: i64,
    pub(crate) user_version: i64,
    pub(crate) journal_mode: String,
    pub(crate) counts: LogicalCounts,
    pub(crate) active_clients: Vec<super::mcp::ActiveMcpClientView>,
    pub(crate) task_pool: (usize, usize, usize, usize),
}

fn pragma_val<T: rusqlite::types::FromSql>(conn: &rusqlite::Connection, sql: &str) -> Result<T> {
    Ok(conn.prepare_cached(sql)?.query_row([], |r| r.get(0))?)
}

impl super::Db {
    pub(crate) async fn runtime_snapshot(&self) -> Result<RuntimeSnapshot> {
        self.call(|s| {
            Ok(RuntimeSnapshot {
                page_size: pragma_val(&s.conn, "PRAGMA page_size")?,
                page_count: pragma_val(&s.conn, "PRAGMA page_count")?,
                freelist_count: pragma_val(&s.conn, "PRAGMA freelist_count")?,
                user_version: pragma_val(&s.conn, "PRAGMA user_version")?,
                journal_mode: pragma_val(&s.conn, "PRAGMA journal_mode")?,
                counts: logical_counts(s)?,
                active_clients: s.runtime.mcp.active_clients(&s.conn)?,
                task_pool: s.task_pool_stats(),
                node_id: s.local_node_id.clone(),
                drift_ms: s.hlc_drift_ms(),
                active_branches: s.runtime.active_branches().len(),
            })
        })
        .await
    }
}
