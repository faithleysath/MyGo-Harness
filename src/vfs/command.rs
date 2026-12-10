use super::*;
use rusqlite::OptionalExtension;

// This table belongs to this daemon's HTTP clients. It is independent of the replicated schema.
pub(crate) const FILE_COMMAND_RECEIPTS: &str = "CREATE TABLE IF NOT EXISTS file_command_receipts (
    principal TEXT NOT NULL, command_id TEXT NOT NULL, request_hash BLOB NOT NULL,
    entry_id TEXT NOT NULL, parent_id TEXT, path TEXT NOT NULL, revision_id TEXT NOT NULL,
    place_ts TEXT NOT NULL, updated_at INTEGER NOT NULL, meta_json TEXT, commit_cursor INTEGER NOT NULL, unresolved_json TEXT,
    PRIMARY KEY(principal,command_id)) WITHOUT ROWID";

pub(super) struct FileCommand {
    pub path: Option<String>,
    pub entry_id: Option<EntryId>,
    pub command_id: Option<String>,
    pub mime: Option<String>,
    pub parents: Vec<RevisionId>,
}

struct Receipt {
    entry_id: EntryId,
    parent_id: Option<EntryId>,
    path: String,
    revision_id: RevisionId,
    place_ts: String,
    updated_at: i64,
    meta: Option<Value>,
    cursor: i64,
}

#[derive(Deserialize, Serialize)]
struct UnresolvedHeads {
    mime_type: String,
    heads: Vec<RevisionId>,
    heads_truncated: bool,
}

pub(super) struct FileCommit {
    pub response: Value,
    pub event: Option<Value>,
}

impl FileCommand {
    pub fn commit(
        self,
        tx: &mut DbTx<'_>,
        bytes: &PreparedBlob,
        principal: &str,
    ) -> Result<FileCommit> {
        blobs::require_workspace_write(tx, principal)?;
        let hash = blobs::hex_encode(bytes.hash());
        let fingerprint = self.command_id.as_ref().map(|_| {
            // An accompanying path is only a hint for an ID-bound edit. A rename cannot change its identity.
            let path = self.path.as_ref().filter(|_| self.entry_id.is_none());
            let fields = json!([self.entry_id, path, self.parents, self.mime, hash]);
            *blake3::hash(fields.to_string().as_bytes()).as_bytes()
        });
        if let (Some(command), Some(expected)) = (&self.command_id, fingerprint) {
            let previous = tx.prepare_cached("SELECT request_hash,entry_id,parent_id,path,revision_id,place_ts,updated_at,meta_json,commit_cursor,unresolved_json FROM file_command_receipts WHERE principal=? AND command_id=?")?
                .query_row((principal,command), |r| Ok((r.get::<_,[u8;32]>(0)?, Receipt {
                    entry_id:r.get(1)?, parent_id:r.get(2)?, path:r.get(3)?, revision_id:r.get(4)?, place_ts:r.get(5)?, updated_at:r.get(6)?, meta:r.get(7)?, cursor:r.get(8)?,
                }, r.get::<_, Option<String>>(9)?))).optional()?;
            if let Some((stored, receipt, unresolved)) = previous {
                if stored != expected {
                    return Err(Error::conflict(
                        "command_id already committed different input",
                    ));
                }
                let unresolved = unresolved
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|_| Error::conflict("invalid head state in file command receipt"))?;
                return Ok(receipt.result(&self, hash, bytes.len(), unresolved, false));
            }
        }
        let path = match self.entry_id {
            Some(id) => {
                projection::path_for_id(tx, id)?
                    .ok_or_else(|| Error::not_found("entry no longer exists"))?
                    .0
            }
            None => self.path.clone().expect("path or entry_id validated"),
        };
        let WrittenFile {
            entry,
            new_revision,
        } = write_prepared_as(
            tx,
            &path,
            bytes,
            self.mime.as_deref(),
            &self.parents,
            principal,
        )?;
        // grouped_write advances once after this savepoint. A failed increment or COMMIT rolls
        // back the revision and its receipt together, including concurrent retries in this batch.
        let cursor = crate::store::commit_cursor(tx)?
            .checked_add(1)
            .ok_or_else(|| Error::conflict("local commit sequence exhausted"))?;
        let unresolved = entry.revision_id.is_none().then_some(UnresolvedHeads {
            mime_type: entry.mime_type,
            heads: entry.heads,
            heads_truncated: entry.heads_truncated,
        });
        let receipt = Receipt {
            entry_id: entry.entry_id.expect("written file has an ID"),
            parent_id: entry.parent_id,
            path,
            revision_id: new_revision,
            place_ts: entry.place_ts,
            updated_at: entry.updated_at,
            meta: (!entry.meta_json.as_object().is_some_and(|m| m.is_empty()))
                .then_some(entry.meta_json),
            cursor,
        };
        if let (Some(command), Some(digest)) = (&self.command_id, fingerprint) {
            // Single-head receipts reconstruct the file view from the retry. A partial merge
            // also pins the bounded head preview and its MIME at this cursor.
            tx.prepare_cached("INSERT INTO file_command_receipts(principal,command_id,request_hash,entry_id,parent_id,path,revision_id,place_ts,updated_at,meta_json,commit_cursor,unresolved_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)")?
                .execute(params![principal,command,digest,receipt.entry_id,receipt.parent_id,receipt.path,receipt.revision_id,receipt.place_ts,receipt.updated_at,receipt.meta,receipt.cursor,unresolved.as_ref().map(|u| json!(u))])?;
        }
        Ok(receipt.result(&self, hash, bytes.len(), unresolved, true))
    }
}

impl Receipt {
    fn result(
        self,
        command: &FileCommand,
        hash: String,
        len: usize,
        unresolved: Option<UnresolvedHeads>,
        fresh: bool,
    ) -> FileCommit {
        let ack = json!({"entry_id":self.entry_id,"directory_id":self.parent_id.as_ref().map_or("", |id| id.as_str()),"command_id":command.command_id,"new_revision":self.revision_id,"commit_cursor":self.cursor});
        let single = unresolved.is_none();
        let (mime_type, heads, heads_truncated) = match unresolved {
            Some(view) => (view.mime_type, view.heads, view.heads_truncated),
            None => (
                command
                    .mime
                    .as_deref()
                    .unwrap_or_else(|| guess_mime(&self.path))
                    .into(),
                vec![self.revision_id],
                false,
            ),
        };
        let entry = VfsEntryInfo {
            entry_id: Some(self.entry_id),
            parent_id: self.parent_id,
            name: base_name(&self.path),
            parent_dir: parent_path(&self.path).into(),
            entry_type: "file".into(),
            mime_type,
            path: self.path,
            revision_id: single.then_some(self.revision_id),
            heads,
            heads_truncated,
            content_hash: single.then_some(hash),
            byte_len: if single { len as i64 } else { 0 },
            local_present: single,
            place_ts: self.place_ts,
            meta_json: self.meta.unwrap_or_else(|| json!({})),
            updated_at: self.updated_at,
        };
        let mut response = json!(entry);
        response
            .as_object_mut()
            .unwrap()
            .extend(ack.as_object().unwrap().clone());
        FileCommit {
            response,
            event: fresh.then_some(ack),
        }
    }
}
