use super::*;
use crate::store::Db;
use std::collections::HashMap;

const MAX_INPUT: usize = 1024 * 1024;
const MAX_ANCESTORS: usize = 4096;

fn common_base(conn: &Connection, entry: EntryId, tips: [RevisionId; 2]) -> Result<RevisionId> {
    let mut parents = HashMap::<RevisionId, Vec<RevisionId>>::new();
    let mut stmt = conn
        .prepare_cached("SELECT parent_ids_json FROM entry_revisions WHERE id=? AND entry_id=?")?;
    let mut reachable = [HashSet::new(), HashSet::new()];
    for (seen, tip) in reachable.iter_mut().zip(tips) {
        let mut todo = vec![tip];
        while let Some(id) = todo.pop() {
            if !seen.insert(id) {
                continue;
            }
            if seen.len() > MAX_ANCESTORS {
                return Err(Error::bad("revision ancestry exceeds merge budget"));
            }
            if let std::collections::hash_map::Entry::Vacant(v) = parents.entry(id) {
                let text: String = stmt
                    .query_row(params![id, entry], |r| r.get(0))
                    .map_err(|_| Error::conflict("incomplete revision ancestry"))?;
                let ids: Vec<RevisionId> = serde_json::from_str(&text)
                    .map_err(|_| Error::conflict("invalid revision parents"))?;
                if ids.len() > MAX_HEADS {
                    return Err(Error::bad("too many revision parents"));
                }
                v.insert(ids);
            }
            todo.extend(parents[&id].iter().copied());
        }
    }
    let common: HashSet<_> = reachable[0].intersection(&reachable[1]).copied().collect();
    let mut lowest = common.clone();
    for id in &common {
        for p in &parents[id] {
            lowest.remove(p);
        }
    }
    if lowest.len() != 1 {
        return Err(Error::conflict(
            "text merge requires a unique common ancestor",
        ));
    }
    Ok(*lowest.iter().next().unwrap())
}

pub(super) struct MergeInput([u8; 32]);

impl MergeInput {
    pub(super) fn hash(&self) -> [u8; 32] {
        self.0
    }
    pub(super) async fn read(self, db: &Db) -> Result<Bytes> {
        db.call(move |s| {
            blobs::read_exact_bounded(&s.conn, &self.0, MAX_INPUT)?
                .ok_or_else(|| Error::conflict("required merge bytes are unavailable"))
        })
        .await
    }
}

impl Db {
    pub(super) async fn merge_base(
        &self,
        id: EntryId,
        tips: [RevisionId; 2],
        actor: String,
    ) -> Result<(RevisionId, String)> {
        if tips[0] == tips[1] {
            return Err(Error::bad("merge parents must be distinct"));
        }
        self.call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor)?;
            let entry = stat_by_id(&s.conn, id)?
                .filter(|e| e.entry_type == "file")
                .ok_or_else(|| Error::not_found("file not found"))?;
            check_parents(&s.conn, Some(id), &tips)?;
            // Select the MIME of the first head in this pair's stable order.
            let mime: String = s
                .conn
                .prepare_cached(
                    "SELECT mime_type FROM entry_revisions WHERE entry_id=?1 AND id=?2",
                )?
                .query_row(params![id, tips[0].min(tips[1])], |r| r.get(0))?;
            if !mime.starts_with("text/") && !entry.name.ends_with(".md") {
                return Err(Error::bad("expected a text file"));
            }
            Ok((common_base(&s.conn, id, tips)?, mime))
        })
        .await
    }

    pub(super) async fn check_merge_size(&self, id: EntryId, rev: RevisionId) -> Result<()> {
        let size: i64 = self
            .call(move |s| {
                Ok(s.conn.query_row(
                    "SELECT byte_len FROM entry_revisions WHERE id=? AND entry_id=?",
                    (rev, id),
                    |r| r.get(0),
                )?)
            })
            .await?;
        if size > MAX_INPUT as i64 {
            return Err(Error::bad("text merge input exceeds 1 MiB"));
        }
        Ok(())
    }

    pub(super) async fn merge_input(&self, rev: RevisionId, actor: String) -> Result<MergeInput> {
        let source = blobs::BlobSource::revision(rev);
        let proof = self
            .call(move |s| blobs::resolve_source(&s.conn, &source, &actor))
            .await?;
        if proof.byte_len > MAX_INPUT as i64 {
            return Err(Error::bad("text merge input exceeds 1 MiB"));
        }
        Ok(MergeInput(proof.hash))
    }

    pub(super) async fn commit_merge(
        &self,
        id: EntryId,
        tips: [RevisionId; 2],
        blob: PreparedBlob,
        mime: String,
        actor: String,
    ) -> Result<WrittenFile> {
        self.write(
            move |tx| {
                let (path, _) = projection::path_for_id(tx, id)?
                    .ok_or_else(|| Error::not_found("file no longer exists"))?;
                write_prepared_as(tx, &path, &blob, Some(&mime), &tips, &actor)
            },
            |s, written| {
                s.publish_global("vfs.updated", json!({"path":written.entry.path,"entry_id":written.entry.entry_id,"revision_id":written.new_revision,"op":"merge"}));
                Ok(written)
            },
        )
        .await
    }
}
