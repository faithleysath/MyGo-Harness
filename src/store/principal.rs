use super::delegation::{OriginPrincipal, current};
use crate::{Error, Result};
pub(crate) const LOCAL_PRINCIPAL: &str = "user";
pub(crate) use mygo_types::{BlobOwnerKind, BlobScope};

pub(crate) fn task_media(call: crate::id::MessageId) -> String {
    format!("codemode:{call}")
}

pub(crate) fn media_principal(actor: Option<&str>) -> Result<String> {
    let ctx = current()?;
    let actor = actor.unwrap_or(LOCAL_PRINCIPAL);
    if actor.is_empty() {
        return Err(Error::forbidden("missing caller principal"));
    }
    if let OriginPrincipal::RemoteNode { node_id } = &ctx.origin {
        let peer = format!("peer:{node_id}");
        if actor != peer && actor != LOCAL_PRINCIPAL {
            return Ok(format!("{peer}/{actor}"));
        }
        return Ok(peer);
    }
    Ok(actor.to_owned())
}
