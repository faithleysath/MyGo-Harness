//! Directory canvases, revision-anchored comments and rendering of workspace resources.

pub(crate) mod canvas;
mod comments;
mod ext;
mod references;
mod render;

use axum::{Router, extract::DefaultBodyLimit};
use rusqlite::{Connection, OptionalExtension};

use crate::{
    App, Error, Result,
    id::{EntryId, RevisionId},
    vfs::entry_heads,
};

pub use references::extract_references;
pub use render::*;

pub fn routes() -> Router<App> {
    Router::new()
        .merge(canvas::routes())
        .merge(comments::routes())
        .merge(ext::routes())
        .layer(DefaultBodyLimit::max(96 * 1024))
}

fn entry_kind(conn: &Connection, id: EntryId) -> Result<String> {
    conn.prepare_cached("SELECT kind FROM entries WHERE id=?1 AND deleted=0")?
        .query_row([id], |r| r.get(0))
        .optional()?
        .ok_or_else(|| Error::not_found(format!("entry not found: {id}")))
}

fn single_revision(
    entry: EntryId,
    heads: &[RevisionId],
    heads_truncated: bool,
) -> Result<RevisionId> {
    match heads {
        [head] => Ok(*head),
        _ => Err(Error::conflict_details(
            "select an explicit revision for this entry",
            [
                ("entry_id".into(), serde_json::json!(entry)),
                ("heads".into(), serde_json::json!(heads)),
                ("heads_truncated".into(), serde_json::json!(heads_truncated)),
                (
                    "merge_hint".into(),
                    "Select a revision or merge 2 to 64 current heads.".into(),
                ),
            ]
            .into_iter()
            .collect(),
        )),
    }
}

fn ensure_directory(conn: &Connection, id: Option<EntryId>) -> Result<()> {
    if let Some(id) = id
        && entry_kind(conn, id)? != "dir"
    {
        return Err(Error::bad("directory_id must identify a directory"));
    }
    Ok(())
}

fn directory_key(id: &Option<EntryId>) -> &str {
    id.as_ref().map_or("", EntryId::as_str)
}

fn page_limit(limit: Option<usize>) -> Result<usize> {
    let limit = limit.unwrap_or(64);
    if !(1..=128).contains(&limit) {
        return Err(Error::bad("limit must be between 1 and 128"));
    }
    Ok(limit)
}

/// Each query asks for one extra row. Return the last emitted key only when another page exists.
fn next_cursor<T, K>(rows: &mut Vec<T>, limit: usize, key: impl FnOnce(&T) -> K) -> Option<K> {
    if rows.len() <= limit {
        return None;
    }
    rows.truncate(limit);
    rows.last().map(key)
}
