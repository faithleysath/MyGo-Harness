//! Follow immutable prefix edges independently of the flat, deduplicated replay.
use super::*;
use std::collections::{HashMap, HashSet};

pub(crate) const LIMIT: usize = MAX_PREFIX;
pub(crate) type Point = (BranchId, MessageId);

// Index only the unfinished suffix of each selected source, on demand.
// Each original occurs at most once in a prefix. A nested copy retains
// its original ID but points at the immediate source's immutable head.
#[derive(Default)]
struct Suffix {
    next: Option<MessageId>,
    origins: HashMap<MessageId, Option<MessageId>>,
}

#[derive(Default)]
pub(crate) struct Pending {
    suffixes: HashMap<MessageId, Suffix>,
    decisions: HashMap<(MessageId, MessageId), bool>,
    pub(crate) dependencies: HashSet<MessageId>,
    scanned: usize,
}

#[derive(Clone, Copy)]
pub(crate) struct Link {
    pub parent: Option<MessageId>,
    pub source: Option<Point>,
    pub settled: bool,
    pub original: MessageId,
}

pub(crate) fn link(conn: &Connection, id: MessageId) -> Result<Link> {
    // A covering expression index keeps the traversal independent of body
    // size. Generated columns would disable SQLite incremental blob reads.
    conn.prepare_cached(
        "SELECT m.parent_id,json_extract(i.payload_json,'$.source_branch_id'),
            json_extract(i.payload_json,'$.source_head'),
            EXISTS(SELECT 1 FROM turn_settled WHERE message_id=?1),json_extract(i.payload_json,'$.source_message_id')
         FROM messages m LEFT JOIN messages i INDEXED BY messages_imports
           ON i.id=m.id AND i.kind='merge_import' WHERE m.id=?1",
    )?
    .query_row([id], |r| {
        Ok(Link {
            parent: r.get(0)?,
            source: r.get::<_, Option<BranchId>>(1)?.zip(r.get(2)?),
            settled: r.get(3)?,
            original: r.get::<_,Option<MessageId>>(4)?.unwrap_or(id),
        })
    })
    .optional()?
    .ok_or_else(|| Error::conflict("source prefix has not arrived"))
}

impl Pending {
    // Only the particular copied origin can introduce work. Once it does,
    // authorization still follows the complete selected source prefix.
    pub fn contributes(
        &mut self,
        conn: &Connection,
        mut head: MessageId,
        original: MessageId,
    ) -> Result<bool> {
        let mut path = Vec::new();
        let active = loop {
            if let Some(&known) = self.decisions.get(&(head, original)) {
                break known;
            }
            if self.decisions.len() + path.len() >= LIMIT {
                return Err(Error::conflict("merge provenance exceeds budget"));
            }
            path.push(head);
            let suffix = self.suffixes.entry(head).or_insert_with(|| Suffix {
                next: Some(head),
                ..Default::default()
            });
            while !suffix.origins.contains_key(&original) {
                let Some(mid) = suffix.next.take() else { break };
                if self.scanned >= LIMIT {
                    return Err(Error::conflict("merge history exceeds budget"));
                }
                self.scanned += 1;
                let row = link(conn, mid)?;
                if row.settled {
                    break;
                }
                self.dependencies.insert(mid);
                suffix.next = row.parent;
                suffix
                    .origins
                    .insert(row.original, row.source.map(|(_, id)| id));
            }
            match suffix.origins.get(&original) {
                None => break false,
                Some(None) => break true,
                Some(Some(source)) => head = *source,
            }
        };
        for id in path {
            self.decisions.insert((id, original), active);
        }
        Ok(active)
    }

    pub fn resolve(&mut self, conn: &Connection, head: MessageId) -> Result<Option<MessageId>> {
        let mut next = Some(head);
        for _ in 0..LIMIT {
            let Some(mid) = next else { return Ok(None) };
            let row = link(conn, mid)?;
            if row.settled {
                return Ok(None);
            }
            if let Some((_, source)) = row.source
                && !self.contributes(conn, source, row.original)?
            {
                next = row.parent;
                continue;
            }
            return Ok(Some(row.original));
        }
        if next.is_some() {
            return Err(Error::conflict(
                "dialogue prefix exceeds the projection budget",
            ));
        }
        Ok(None)
    }
}
