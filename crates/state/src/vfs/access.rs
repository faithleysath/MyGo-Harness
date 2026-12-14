use super::*;
use crate::{cluster::gov, store::Db};
use mygo_trust::acl::{LocalCapCeiling, effective_remote_capabilities};
use mygo_trust::delegation::DelegationContext;
use mygo_types::id::SnapshotId;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    path: Option<String>,
    directory_id: Option<EntryId>,
    #[serde(default)]
    recursive: bool,
    glob: Option<String>,
    #[serde(default)]
    directory_index: bool,
    after: Option<EntryId>,
}

pub enum PreviewSource {
    Revision(RevisionId),
    Snapshot(SnapshotFile),
}

// Only produced from a validated immutable manifest.
pub struct SnapshotFile(ResolvedBlobRef);

impl Db {
    pub async fn resolve_host_file_peer(
        &self,
        target: String,
        ctx: DelegationContext,
        ceiling: LocalCapCeiling,
    ) -> Result<Option<mygo_trust::identity::PeerInfo>> {
        self.call(move |s| {
            let local = crate::cluster::identity::load_local_node(&s.conn)?;
            if target.eq_ignore_ascii_case("local")
                || target.eq_ignore_ascii_case("self")
                || target == local.node_id
            {
                if !ceiling.allowed_provide.fs {
                    return Err(Error::forbidden(
                        "local filesystem read disabled by node capability ceiling",
                    ));
                }
                return Ok(None);
            }
            use crate::cluster::identity::{ResolvedNode, resolve_node_target};
            if ctx.is_remote() && !target.eq_ignore_ascii_case(&local.name) {
                return Err(Error::forbidden(
                    "multi-hop node filesystem access is not allowed",
                ));
            }
            let peer = match resolve_node_target(&s.conn, &target) {
                Ok(ResolvedNode::Local { .. }) => return Ok(None),
                Ok(ResolvedNode::Remote(_)) if ctx.is_remote() => {
                    return Err(Error::forbidden(
                        "multi-hop node filesystem access is not allowed",
                    ));
                }
                Ok(ResolvedNode::Remote(p)) => p,
                Err(("ENODEAMBIGUOUS", msg)) => return Err(Error::conflict(msg)),
                Err(("ENODENOTFOUND", msg)) => return Err(Error::not_found(msg)),
                Err((_, msg)) => return Err(Error::internal(msg)),
            };
            let Some(target_gov) = gov::load_gov_node(&s.conn, &peer.node_id)? else {
                return Err(Error::forbidden(
                    "target node is not admitted in governance",
                ));
            };
            if !target_gov.is_active() {
                return Err(Error::forbidden("target node is revoked or expired"));
            }
            let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
            let eff = effective_remote_capabilities(
                &self_acl,
                &target_gov.acl,
                &local.node_id,
                &peer.node_id,
                &LocalCapCeiling::default(),
            );
            if !eff.fs {
                return Err(Error::forbidden(
                    "remote filesystem read denied by cluster ACL",
                ));
            }
            Ok(Some(peer))
        })
        .await
    }

    pub async fn vfs_index(&self, q: ListQuery, actor: String) -> Result<Value> {
        self.call(move |s| {
            let conn = &s.conn;
            crate::media::require_workspace_read(conn, &actor)?;
            if q.directory_index {
                if q.directory_id.is_some() || q.path.is_some() || q.recursive || q.glob.is_some() {
                    return Err(Error::bad("directory_index cannot be combined with a directory, path, recursive listing or glob"));
                }
                let (entries, next) = directory_page(conn, q.after)?;
                return Ok(json!({"entries":entries,"next":next,"directory_id":null,"commit_cursor":crate::store::commit_cursor(conn)?}));
            }
            if q.after.is_some() {
                return Err(Error::bad("after requires directory_index"));
            }
            let (entries, directory_id) = if let Some(id) = q.directory_id {
                if q.path.is_some() || q.glob.is_some() {
                    return Err(Error::bad("supply directory_id, path or glob"));
                }
                let (path, _) = projection::path_for_id(conn, id)?.ok_or_else(|| Error::not_found("directory not found"))?;
                (list(conn, &path, q.recursive)?, Some(id.to_string()))
            } else if let Some(pat) = q.glob {
                (glob(conn, &pat)?, None)
            } else {
                let path = normalize_path(q.path.as_deref().unwrap_or("/"))?;
                let directory = locate(conn, &path)?.map(|loc| match loc.node {
                    Node::Root => String::new(),
                    Node::Recovered => "/_recovered".into(),
                    Node::Entry(id) => id.to_string(),
                });
                (list(conn, &path, q.recursive)?, directory)
            };
            Ok(json!({"entries":entries,"directory_id":directory_id,"commit_cursor":crate::store::commit_cursor(conn)?}))
        })
        .await
    }

    pub async fn vfs_entry(&self, id: EntryId, actor: String) -> Result<Value> {
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, &actor)?;
            let entry =
                stat_by_id(&s.conn, id)?.ok_or_else(|| Error::not_found("entry not found"))?;
            let mut view = json!(entry);
            view["commit_cursor"] = json!(crate::store::commit_cursor(&s.conn)?);
            Ok(view)
        })
        .await
    }

    pub async fn file_revision(
        &self,
        id: EntryId,
        rev: Option<RevisionId>,
        reader: String,
    ) -> Result<RevisionId> {
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, &reader)?;
            if let Some(rev) = rev {
                let ok = s.conn.prepare_cached("SELECT 1 FROM entries e JOIN entry_revisions r ON r.entry_id=e.id WHERE e.id=? AND r.id=? AND e.kind='file' AND e.deleted=0")?.exists(params![id, rev])?;
                if !ok {
                    return Err(Error::not_found("file revision missing"));
                }
                Ok(rev)
            } else {
                let e = stat_by_id(&s.conn, id)?
                    .filter(|e| e.entry_type == "file")
                    .ok_or_else(|| Error::not_found("file missing"))?;
                current_revision(&e)
            }
        })
        .await
    }

    pub async fn get_readable_file(
        &self,
        path: &str,
        principal: &str,
    ) -> Result<(VfsEntryInfo, [u8; 32])> {
        let path = normalize_path(path)?;
        let actor = principal.to_owned();
        let e = self
            .call(move |s| {
                crate::media::require_workspace_read(&s.conn, &actor)?;
                stat(&s.conn, &path)?.ok_or_else(|| Error::not_found("VFS file not found"))
            })
            .await?;
        if e.entry_type != "file" {
            return Err(Error::bad("expected a VFS file"));
        }
        current_revision(&e)?;
        let hash = blobs::hex_decode_32(
            e.content_hash
                .as_deref()
                .ok_or_else(|| Error::conflict("file revision has no bytes"))?,
        )?;
        Ok((e, hash))
    }

    pub async fn read_local_revision(
        &self,
        rev: RevisionId,
        hash: [u8; 32],
        max_bytes: usize,
    ) -> Result<Bytes> {
        let source = crate::media::BlobSource::revision(rev);
        self.call(move |s| {
            let bound =
                crate::media::resolve_source(&s.conn, &source, crate::principal::LOCAL_PRINCIPAL)?;
            if bound.hash != hash {
                return Err(Error::conflict("file reference changed"));
            }
            blobs::read_exact_bounded(&s.conn, &hash, max_bytes)?
                .ok_or_else(|| Error::conflict("file bytes unavailable locally"))
        })
        .await
    }

    pub async fn snapshot_file(
        &self,
        id: SnapshotId,
        path: &str,
        reader: &str,
    ) -> Result<(snapshot::SnapshotEntry, PreviewSource, [u8; 32])> {
        let view = self
            .snapshot_manifest(id, reader)
            .await?
            .load(self, reader)
            .await?;
        let entry = view
            .entries
            .unwrap()
            .into_iter()
            .find(|e| e.path == path && e.kind == "file")
            .ok_or_else(|| Error::not_found("snapshot file missing"))?;
        let hash = blobs::hex_decode_32(entry.content_hash.as_deref().unwrap())?;
        self.hydrate_missing(vec![(hash, entry.byte_len)]).await?;
        let reference = ResolvedBlobRef {
            hash,
            byte_len: entry.byte_len,
            mime_type: entry.mime_type.clone(),
            filename: base_name(path),
        };
        Ok((
            entry,
            PreviewSource::Snapshot(SnapshotFile(reference)),
            hash,
        ))
    }

    pub async fn preview_file(
        &self,
        source: PreviewSource,
        actor: String,
        hash: [u8; 32],
        limit: usize,
    ) -> Result<(Bytes, bool)> {
        self.call(move |s| {
            crate::media::require_workspace_read(&s.conn, &actor)?;
            let reference = match source {
                PreviewSource::Revision(rev) => crate::media::resolve_source(
                    &s.conn,
                    &crate::media::BlobSource::revision(rev),
                    &actor,
                )?,
                PreviewSource::Snapshot(SnapshotFile(reference)) => reference,
            };
            if reference.hash != hash {
                return Err(Error::conflict("preview source changed"));
            }
            blobs::read_prefix(&s.conn, &hash, limit)?
                .ok_or_else(|| Error::conflict("file bytes unavailable locally"))
        })
        .await
    }
}
