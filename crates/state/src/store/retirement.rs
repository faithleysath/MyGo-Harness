//! Only the local insertion order matters here. At the first tombstone the
//! parent captures a high water mark. Rows arriving later never acquired holds.
//! Descending the index and committing the new cursor with the decrements
//! makes each page restartable without modifying immutable children.
use super::{DbTx, Error, Result, retention::Part};
use crate::{blobs, media};
use mygo_types::id::{BranchId, EntryId, InboxId};
use rusqlite::{Connection, OptionalExtension};
use std::collections::{BTreeMap, btree_map::Entry};

const SLOTS: usize = 64;
const BLOB_BYTES: i64 = 8 * 1024 * 1024;
const INBOX_BYTES: usize = 512 * 1024;

pub(crate) fn branch(tx: &mut DbTx<'_>, bid: BranchId) -> Result<()> {
    tx.prepare_cached(
        "UPDATE branches SET release_through=coalesce((SELECT max(local_seq) FROM inbox),0)
        WHERE id=? AND deleted=0",
    )?
    .execute([bid])?;
    tx.staged.retired = true;
    Ok(())
}

// The held suffix is transferred on consumption, or released on withdrawal.
// For a row already passed by the cursor, the entire message is a fresh hold.
pub(crate) fn inbox_offset(conn: &Connection, id: InboxId) -> Result<Option<usize>> {
    Ok(conn
        .prepare_cached(
            "SELECT CASE WHEN i.local_seq=b.release_through THEN b.release_skip ELSE 0 END
         FROM inbox i JOIN branches b ON b.id=i.branch_id WHERE i.id=? AND i.withdrawn=0
         AND i.consumed_by_message_id IS NULL AND (b.deleted=0 OR i.local_seq<=b.release_through)",
        )?
        .query_row([id], |r| Ok(r.get::<_, u32>(0)? as usize))
        .optional()?)
}

pub(crate) fn pending(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM entries WHERE release_through>0)
        OR EXISTS(SELECT 1 FROM branches WHERE release_through>0)",
    )?
    .query_row([], |r| r.get(0))
}

// Each queue gets its own bounded page, but a physical row is only touched
// once per transaction. Even a full byte budget can accept more slots of an
// already charged hash. A single oversized row always makes progress.
#[derive(Default)]
struct Batch {
    counts: BTreeMap<Part, i64>,
    slots: usize,
    bytes: i64,
}
impl Batch {
    fn push(&mut self, part: Part) -> bool {
        if self.slots == SLOTS {
            return false;
        }
        match self.counts.entry(part) {
            Entry::Occupied(mut e) => *e.get_mut() += 1,
            Entry::Vacant(e) => {
                if self.bytes > 0 && self.bytes + part.1 > BLOB_BYTES {
                    return false;
                }
                self.bytes += part.1;
                e.insert(1);
            }
        }
        self.slots += 1;
        true
    }
}

pub(super) fn drain(conn: &Connection) -> Result<bool> {
    let mut batch = Batch::default();
    files(conn, &mut batch)?;
    batch.slots = 0;
    batch.bytes = 0;
    inbox(conn, &mut batch)?;
    for ((hash, len), count) in batch.counts {
        blobs::release(conn, &hash, len, count)?;
    }
    Ok(pending(conn)?)
}

fn files(conn: &Connection, out: &mut Batch) -> Result<()> {
    let mut next = conn.prepare_cached(
        "SELECT id,release_through FROM entries WHERE release_through>0
         ORDER BY release_through LIMIT 1",
    )?;
    let mut page = conn.prepare_cached(
        "SELECT local_seq,blob_hash,byte_len FROM entry_revisions
         WHERE entry_id=? AND local_seq<=? ORDER BY local_seq DESC LIMIT ?",
    )?;
    let mut advance = conn.prepare_cached("UPDATE entries SET release_through=? WHERE id=?")?;
    for _ in 0..SLOTS {
        let Some((id, through)) = next
            .query_row([], |r| Ok((r.get::<_, EntryId>(0)?, r.get::<_, i64>(1)?)))
            .optional()?
        else {
            break;
        };
        let mut rows = page.query((id, through, (SLOTS - out.slots) as i64))?;
        let mut cursor = 0;
        while let Some(row) = rows.next()? {
            let seq: i64 = row.get(0)?;
            if !out.push((row.get(1)?, row.get(2)?)) {
                cursor = seq;
                break;
            }
            if out.slots == SLOTS {
                cursor = seq - 1;
                break;
            }
        }
        drop(rows);
        advance.execute((cursor, id))?;
        if cursor != 0 || out.slots == SLOTS {
            break;
        }
    }
    Ok(())
}

fn inbox(conn: &Connection, out: &mut Batch) -> Result<()> {
    let mut next = conn.prepare_cached(
        "SELECT id,release_through,release_skip FROM branches WHERE release_through>0
         ORDER BY release_through LIMIT 1",
    )?;
    let mut item = conn.prepare_cached(
        "SELECT local_seq,kind,payload_json FROM inbox INDEXED BY inbox_held_media
         WHERE branch_id=? AND local_seq<=? AND withdrawn=0 AND consumed_by_message_id IS NULL
           AND json_extract(delegation_json,'$.media_parts')>0 ORDER BY local_seq DESC LIMIT 1",
    )?;
    let mut advance =
        conn.prepare_cached("UPDATE branches SET release_through=?,release_skip=? WHERE id=?")?;
    let mut decoded = 0;
    for _ in 0..8 {
        let Some((bid, through, skip)) = next
            .query_row([], |r| {
                Ok((
                    r.get::<_, BranchId>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, u32>(2)? as usize,
                ))
            })
            .optional()?
        else {
            break;
        };
        let mut rows = item.query((bid, through))?;
        let Some(row) = rows.next()? else {
            advance.execute((0, 0, bid))?;
            continue;
        };
        let seq: i64 = row.get(0)?;
        let raw = row.get_ref(2)?.as_str().map_err(rusqlite::Error::from)?;
        decoded += raw.len();
        let payload = serde_json::from_str(raw)
            .map_err(|_| Error::conflict("invalid retiring inbox payload"))?;
        let parts = media::attachments(&row.get::<_, String>(1)?, &payload)?;
        drop(rows);
        let mut index = if seq == through { skip } else { 0 };
        let remaining = parts
            .get(index..)
            .ok_or_else(|| Error::conflict("invalid inbox retirement cursor"))?;
        for &part in remaining {
            if !out.push(part) {
                break;
            }
            index += 1;
        }
        let (cursor, skip) = if index == parts.len() {
            (seq - 1, 0)
        } else {
            (seq, index)
        };
        advance.execute((cursor, skip as i64, bid))?;
        if index < parts.len() || out.slots == SLOTS || decoded >= INBOX_BYTES {
            break;
        }
    }
    Ok(())
}
