use super::delegation::current;
use crate::{Error, Result};
use mygo_trust::delegation::OriginPrincipal;

pub const LOCAL_PRINCIPAL: &str = "user";

pub fn task_media(call: mygo_types::id::MessageId) -> String {
    format!("codemode:{call}")
}

pub fn media_principal(actor: Option<&str>) -> Result<String> {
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
