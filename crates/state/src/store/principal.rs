use super::delegation::current;
use crate::{Error, Result};

pub const LOCAL_PRINCIPAL: &str = "user";

pub fn task_media(call: mygo_types::id::MessageId) -> String {
    format!("codemode:{call}")
}

pub fn media_principal(actor: Option<&str>) -> Result<String> {
    current()?;
    let actor = actor.unwrap_or(LOCAL_PRINCIPAL);
    if actor.is_empty() {
        return Err(Error::forbidden("missing caller principal"));
    }
    Ok(actor.to_owned())
}
