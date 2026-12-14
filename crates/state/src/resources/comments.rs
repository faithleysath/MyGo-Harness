use mygo_base::utc::now_ms;
use mygo_types::id::{CommentId, EntryId, MessageId, RevisionId};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{entry_kind, next_cursor, page_limit};
use crate::{
    Error, Result, blobs,
    store::{Db, DbTx, Store},
};

const BODY_LIMIT: usize = 8 * 1024;
pub(super) const RENDER_LIMIT: usize = 12;

impl Db {
    pub async fn list_comments(
        &self,
        id: EntryId,
        q: ListQuery,
        principal: String,
    ) -> Result<Value> {
        let limit = page_limit(q.limit)?;
        if let Some(status) = &q.status {
            validate_status(status)?;
        }
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, &principal)?;
            entry_kind(&s.conn, id)?;
            let mut comments = s.conn.prepare_cached(
                "SELECT id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,hlc_ts
                 FROM comments WHERE entry_id=?1 AND deleted=0 AND id>coalesce(?2,'') AND (?3 IS NULL OR status=?3)
                 AND (?4 IS NULL OR revision_id=?4) ORDER BY id LIMIT ?5",
            )?
            .query_map(params![id, q.after, q.status, q.revision_id, limit as i64 + 1], comment_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = next_cursor(&mut comments, limit, |c| c.id);
            Ok(json!({"comments":comments,"next":next,"commit_cursor":crate::store::commit_cursor(&s.conn)?}))
        })
        .await
    }

    pub async fn create_comment(
        &self,
        entry: EntryId,
        input: NewComment,
        principal: String,
    ) -> Result<Comment> {
        validate_body(&input.body)?;
        let author = input.author.unwrap_or_else(|| principal.clone());
        if author.trim().is_empty() || author.len() > 256 || author.chars().any(char::is_control) {
            return Err(Error::bad("invalid comment author"));
        }
        let anchor = input
            .anchor
            .unwrap_or_else(|| Anchor::Whole(WholeRevision::default()));
        let anchor = if matches!(anchor, Anchor::Range(_)) && self.presence.has_null_attachments() {
            let actor = principal.clone();
            let (anchor, missing) = self
                .call(move |s| {
                    crate::media::require_workspace_write(&s.conn, &actor)?;
                    entry_kind(&s.conn, entry)?;
                    let missing =
                        validate_anchor(&s.conn, entry, input.revision_id, &anchor, &actor)?;
                    Ok((anchor, missing))
                })
                .await?;
            if let Some(hash) = missing {
                self.hydrate(hash).await?;
            }
            anchor
        } else {
            anchor
        };
        self.write(move |tx| {
            crate::media::require_workspace_write(tx.conn, &principal)?;
            entry_kind(tx.conn, entry)?;
            if validate_anchor(tx.conn,entry,input.revision_id,&anchor,&principal)?.is_some() {
                return Err(Error::conflict("revision bytes are unavailable locally"));
            }
            let anchor = serde_json::to_string(&anchor).map_err(|e| Error::internal(e.to_string()))?;
            let id = CommentId::new()?;
            let ts = tx.tick_hlc()?;
            let now = now_ms();
            tx.prepare_cached(
                "INSERT INTO comments(id,entry_id,revision_id,anchor_json,author,body,created_at,updated_at,hlc_ts)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?8)",
            )?.execute(params![id, entry, input.revision_id, anchor, author, input.body, now, ts])?;
            tx.stage_graph();
            comment(tx.conn, id)
        }, publish_comment)
        .await
    }

    pub async fn update_comment(
        &self,
        id: CommentId,
        patch: CommentPatch,
        principal: String,
    ) -> Result<Comment> {
        self.write(
            move |tx| {
                crate::media::require_workspace_write(tx.conn, &principal)?;
                update_comment(tx, id, patch)
            },
            publish_comment,
        )
        .await
    }

    pub async fn delete_comment(&self, id: CommentId, principal: String) -> Result<()> {
        self.write(
            move |tx| {
                crate::media::require_workspace_write(tx.conn, &principal)?;
                let c = comment(tx.conn, id)?;
                let ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "UPDATE comments SET deleted=1,hlc_ts=?2,updated_at=?3 WHERE id=?1 AND deleted=0",
                )?.execute(params![id, ts, now_ms()])?;
                tx.stage_graph();
                Ok(c)
            },
            publish_comment,
        )
        .await
        .map(drop)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ByteRange {
    byte_start: usize,
    byte_end: usize,
    quote: String,
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    suffix: String,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WholeRevision {}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum Anchor {
    Range(ByteRange),
    Whole(WholeRevision),
}

fn validate_anchor(
    conn: &Connection,
    entry: EntryId,
    revision: RevisionId,
    anchor: &Anchor,
    principal: &str,
) -> Result<Option<[u8; 32]>> {
    let (hash, length): (Option<[u8; 32]>, i64) = conn
        .prepare_cached(
            "SELECT blob_hash,byte_len FROM entry_revisions WHERE id=?1 AND entry_id=?2",
        )?
        .query_row(params![revision, entry], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
        .ok_or_else(|| Error::not_found("revision does not belong to this entry"))?;
    let length = usize::try_from(length).map_err(|_| Error::conflict("invalid revision length"))?;
    let Anchor::Range(range) = anchor else {
        return Ok(None);
    };
    let hash = hash.ok_or_else(|| Error::bad("a byte-range anchor requires a file revision"))?;
    if range.quote.len() > 4096 || range.prefix.len() > 256 || range.suffix.len() > 256 {
        return Err(Error::bad("anchor exceeds quote or context size limit"));
    }
    let start = range.byte_start;
    let end = range.byte_end;
    if end > length
        || end.checked_sub(start) != Some(range.quote.len())
        || start < range.prefix.len()
        || length - end < range.suffix.len()
    {
        return Err(Error::bad(
            "anchor byte range does not match revision length or quote",
        ));
    }
    let source = crate::media::resolve_source(
        conn,
        &crate::media::BlobSource::revision(revision),
        principal,
    )?;
    if source.hash != hash || usize::try_from(source.byte_len).ok() != Some(length) {
        return Err(Error::conflict("revision byte reference is inconsistent"));
    }
    if !blobs::blob_present(conn, &hash, Some(source.byte_len))? {
        return Ok(Some(hash));
    }
    // Read only the selected UTF-8 bytes and adjacent supplied context. An empty quote
    // still needs one byte of lookahead to reject a caret inside a multibyte character.
    let lo = start - range.prefix.len();
    let hi = end + range.suffix.len();
    let read_end = if hi < length { hi + 1 } else { hi };
    let bytes = blobs::read_slice(conn, &hash, lo, read_end - lo)?;
    let at = start - lo;
    let until = end - lo;
    if bytes[..at] != *range.prefix.as_bytes()
        || bytes[at..until] != *range.quote.as_bytes()
        || bytes[until..hi - lo] != *range.suffix.as_bytes()
        || bytes.get(at).is_some_and(|b| b & 0xc0 == 0x80)
        || bytes.get(until).is_some_and(|b| b & 0xc0 == 0x80)
    {
        return Err(Error::bad(
            "anchor quote or adjacent UTF-8 context differs from its revision",
        ));
    }
    Ok(None)
}

#[derive(Serialize)]
pub struct Comment {
    pub id: CommentId,
    pub entry_id: EntryId,
    pub revision_id: RevisionId,
    pub anchor: Value,
    pub author: String,
    pub body: String,
    pub status: String,
    pub reply: String,
    pub resolved_by_message_id: Option<MessageId>,
    pub created_at: i64,
    pub updated_at: i64,
    pub hlc_ts: String,
}

fn comment_row(r: &Row<'_>) -> rusqlite::Result<Comment> {
    Ok(Comment {
        id: r.get(0)?,
        entry_id: r.get(1)?,
        revision_id: r.get(2)?,
        anchor: r.get(3)?,
        author: r.get(4)?,
        body: r.get(5)?,
        status: r.get(6)?,
        reply: r.get(7)?,
        resolved_by_message_id: r.get(8)?,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
        hlc_ts: r.get(11)?,
    })
}

fn comment(conn: &Connection, id: CommentId) -> Result<Comment> {
    conn.prepare_cached(
        "SELECT id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,hlc_ts
         FROM comments WHERE id=?1 AND deleted=0",
    )?.query_row([id],comment_row).optional()?.ok_or_else(|| Error::not_found("comment not found"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    status: Option<String>,
    revision_id: Option<RevisionId>,
    after: Option<CommentId>,
    limit: Option<usize>,
}

pub(super) fn open_for_render(conn: &Connection, entry: EntryId) -> Result<Vec<Comment>> {
    Ok(conn.prepare_cached(
        "SELECT id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,hlc_ts
         FROM comments WHERE entry_id=?1 AND status='open' AND deleted=0 ORDER BY id LIMIT ?2",
    )?.query_map(params![entry, RENDER_LIMIT as i64 + 1], comment_row)?.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn hash_comment_keys<'a>(keys: impl Iterator<Item = (CommentId, &'a str)>, more: bool) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"mygo/open-comments/1");
    for (id, ts) in keys {
        hasher.update(id.as_str().as_bytes());
        hasher.update(ts.as_bytes());
        hasher.update(b"\0");
    }
    hasher.update(&[u8::from(more)]);
    hasher.finalize().to_hex().to_string()
}

pub(super) fn rendered_fingerprint(rows: &[Comment]) -> String {
    hash_comment_keys(
        rows.iter()
            .take(RENDER_LIMIT)
            .map(|c| (c.id, c.hlc_ts.as_str())),
        rows.len() > RENDER_LIMIT,
    )
}

pub(super) fn current_fingerprint(conn: &Connection, entry: EntryId) -> Result<String> {
    let keys = conn.prepare_cached(
        "SELECT id,hlc_ts FROM comments WHERE entry_id=?1 AND status='open' AND deleted=0 ORDER BY id LIMIT ?2",
    )?.query_map(params![entry, RENDER_LIMIT as i64 + 1], |r| {
        Ok((r.get::<_, CommentId>(0)?, r.get::<_, String>(1)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(hash_comment_keys(
        keys.iter()
            .take(RENDER_LIMIT)
            .map(|(id, ts)| (*id, ts.as_str())),
        keys.len() > RENDER_LIMIT,
    ))
}

fn validate_body(body: &str) -> Result<()> {
    if body.trim().is_empty() || body.len() > BODY_LIMIT {
        return Err(Error::bad("comment body must be 1..=8192 bytes"));
    }
    Ok(())
}

fn validate_status(status: &str) -> Result<()> {
    if !matches!(status, "open" | "resolved") {
        return Err(Error::bad("comment status must be open or resolved"));
    }
    Ok(())
}

fn publish_comment(s: &mut Store, comment: Comment) -> Result<Comment> {
    s.publish_global("comment.changed",json!({"entry_id":comment.entry_id,"revision_id":comment.revision_id,"comment_id":comment.id}));
    Ok(comment)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewComment {
    revision_id: RevisionId,
    anchor: Option<Anchor>,
    author: Option<String>,
    body: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommentPatch {
    body: Option<String>,
    status: Option<String>,
    reply: Option<String>,
    resolved_by_message_id: Option<MessageId>,
}

fn update_comment(tx: &mut DbTx<'_>, id: CommentId, patch: CommentPatch) -> Result<Comment> {
    let mut c = comment(tx.conn, id)?;
    entry_kind(tx.conn, c.entry_id)?;
    if let Some(body) = patch.body {
        validate_body(&body)?;
        c.body = body;
    }
    if let Some(status) = patch.status {
        validate_status(&status)?;
        c.status = status;
    }
    if let Some(reply) = patch.reply {
        if reply.len() > BODY_LIMIT {
            return Err(Error::bad("reply exceeds 8192 bytes"));
        }
        c.reply = reply;
    }
    if let Some(mid) = patch.resolved_by_message_id {
        if c.status != "resolved" {
            return Err(Error::bad(
                "resolved_by_message_id requires resolved status",
            ));
        }
        tx.prepare_cached("SELECT 1 FROM messages WHERE id=?1")?
            .query_row([mid], |_| Ok(()))
            .optional()?
            .ok_or_else(|| Error::not_found("resolving message not found"))?;
        c.resolved_by_message_id = Some(mid);
    }
    if c.status == "open" {
        c.resolved_by_message_id = None;
    }
    c.hlc_ts = tx.tick_hlc()?;
    c.updated_at = now_ms();
    tx.prepare_cached("UPDATE comments SET body=?2,status=?3,reply=?4,resolved_by_message_id=?5,updated_at=?6,hlc_ts=?7 WHERE id=?1 AND deleted=0")?
        .execute(params![id,c.body,c.status,c.reply,c.resolved_by_message_id,c.updated_at,c.hlc_ts])?;
    tx.stage_graph();
    Ok(c)
}
