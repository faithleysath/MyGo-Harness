use crate::Result;
use mygo_trust::acl::DataScopes;
use rusqlite::Connection;

pub(in crate::cluster) fn missing_blob_counts(
    conn: &Connection,
    scopes: &DataScopes,
) -> Result<(i64, i64)> {
    if !scopes.sessions_read {
        return Ok((0, 0));
    }
    Ok(conn
        .prepare_cached(
            "SELECT count(*),coalesce(sum(byte_len),0) FROM blobs WHERE ready=0 AND ref_count>0",
        )?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?)
}
