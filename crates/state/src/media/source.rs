use crate::{Error, Result, cluster::gov};
use mygo_trust::{acl::DataScopes, delegation::OriginPrincipal};
use mygo_types::{
    BlobOwnerKind, ResolvedBlobRef,
    id::{MessageId, RevisionId, UploadId},
};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
/// Public handles identify a particular owner and slot. A digest is never a source handle.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BlobSource {
    pub owner_kind: BlobOwnerKind,
    pub owner_id: String,
    pub slot: String,
}

impl BlobSource {
    pub fn revision(id: RevisionId) -> Self {
        Self {
            owner_kind: BlobOwnerKind::Revision,
            owner_id: id.to_string(),
            slot: String::new(),
        }
    }
    pub fn message_part(id: MessageId, index: usize) -> Self {
        Self {
            owner_kind: BlobOwnerKind::MessagePart,
            owner_id: id.to_string(),
            slot: index.to_string(),
        }
    }
    pub fn upload(id: UploadId) -> Self {
        Self {
            owner_kind: BlobOwnerKind::TempUpload,
            owner_id: id.to_string(),
            slot: String::new(),
        }
    }
    fn part_index(&self) -> Result<usize> {
        self.slot
            .parse::<usize>()
            .ok()
            .filter(|n| n.to_string() == self.slot)
            .ok_or_else(|| Error::bad("invalid part index"))
    }
}

fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ResolvedBlobRef> {
    Ok(ResolvedBlobRef {
        hash: row.get(0)?,
        byte_len: row.get(1)?,
        mime_type: row.get(2)?,
        filename: row.get(3)?,
    })
}

/// The QUIC capability guard checks the runtime ceiling before creating a peer principal.
/// Re-read durable governance for both endpoints inside the same database job as every grant/read.
fn peer_scopes(conn: &Connection, principal: &str, permits: fn(&DataScopes) -> bool) -> Result<()> {
    if principal.is_empty() || principal.len() > 1024 || principal.chars().any(char::is_control) {
        return Err(Error::forbidden("invalid caller principal"));
    }
    let delegated = crate::delegation::current().ok();
    if delegated
        .as_ref()
        .is_some_and(|ctx| !permits(&ctx.data_scopes))
    {
        return Err(Error::forbidden("blob outside delegated scope"));
    }
    let origin = delegated.as_ref().and_then(|ctx| match &ctx.origin {
        OriginPrincipal::RemoteNode { node_id } => Some(node_id.as_str()),
        _ => None,
    });
    let Some(peer) = origin.or_else(|| {
        principal
            .strip_prefix("peer:")
            .map(|p| p.split('/').next().unwrap_or_default())
    }) else {
        return Ok(());
    };
    let local = conn
        .prepare_cached("SELECT node_id FROM local_node WHERE id=1 AND cluster_id<>''")?
        .query_row([], |r| r.get::<_, String>(0))
        .optional()?;
    let Some(local) = local else {
        return Err(Error::forbidden("peer has no active cluster membership"));
    };
    if local == peer {
        return Err(Error::forbidden("invalid remote caller"));
    }
    for id in [peer, &local] {
        if !gov::load_gov_node(conn, id)?
            .is_some_and(|node| node.is_active() && permits(&node.acl.data))
        {
            return Err(Error::forbidden(
                "media operation outside peer session permissions",
            ));
        }
    }
    Ok(())
}

pub(crate) fn require_workspace_read(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |acl| acl.sessions_read)
}

pub(crate) fn require_workspace_write(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |acl| acl.sessions_write)
}

pub(crate) fn require_active_caller(conn: &Connection, principal: &str) -> Result<()> {
    peer_scopes(conn, principal, |_| true)
}

/// Resolve only public owner handles. Private uploads additionally require the initiating principal.
pub(crate) fn resolve_source(
    conn: &Connection,
    source: &BlobSource,
    principal: &str,
) -> Result<ResolvedBlobRef> {
    match source.owner_kind {
        BlobOwnerKind::MessagePart | BlobOwnerKind::Revision => {
            require_workspace_read(conn, principal)?
        }
        BlobOwnerKind::TempUpload => require_active_caller(conn, principal)?,
    }

    let reference = match source.owner_kind {
        BlobOwnerKind::Revision if source.slot.is_empty() => {
            let id = source.owner_id.parse::<RevisionId>().map_err(Error::bad)?;
            conn.prepare_cached(
                "SELECT v.blob_hash,v.byte_len,v.mime_type,v.filename FROM entry_revisions v
                JOIN entries e ON e.id=v.entry_id WHERE v.id=? AND e.kind='file' AND e.deleted=0",
            )?
            .query_row([id], from_row)
            .optional()?
        }
        BlobOwnerKind::MessagePart => {
            let id = source.owner_id.parse::<MessageId>().map_err(Error::bad)?;
            let index = source.part_index()?;
            // Message identity survives deletion of the last branch containing it.
            let row: Option<(String, serde_json::Value)> = conn
                .prepare_cached("SELECT kind,payload_json FROM messages WHERE id=?")?
                .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            if let Some((kind, payload)) = row {
                super::stored_parts(&kind, &payload)?
                    .get(index)
                    .filter(|p| mygo_model::input::media_kind(p).is_some())
                    .map(super::stored_reference)
                    .transpose()?
            } else {
                None
            }
        }
        BlobOwnerKind::TempUpload if source.slot.is_empty() => {
            let id = source.owner_id.parse::<UploadId>().map_err(Error::bad)?;
            conn.prepare_cached(
                "SELECT blob_hash,byte_len,mime_type,filename FROM blob_staging
                WHERE kind='temp_upload' AND id=? AND slot='' AND created_by=? AND expires_at>?",
            )?
            .query_row((id, principal, mygo_base::utc::now_ms()), from_row)
            .optional()?
        }
        _ => return Err(Error::bad("invalid media source slot")),
    };
    reference.ok_or_else(|| Error::not_found("media source not available"))
}
