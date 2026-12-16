use super::delegation::current;
use crate::{Error, Result};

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
    if ctx.is_remote() {
        let node_id = &ctx.origin_node_id;
        let peer = format!("peer:{node_id}");
        if actor.strip_prefix(&peer) == Some("/codemode") {
            return Ok(actor.to_owned());
        }
        if actor != peer && actor != LOCAL_PRINCIPAL {
            return Ok(format!("{peer}/{actor}"));
        }
        return Ok(peer);
    }
    Ok(actor.to_owned())
}
