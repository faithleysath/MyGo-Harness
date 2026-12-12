use crate::{Error, Result};
use axum::{extract::FromRequestParts, http::request::Parts};
pub(crate) const LOCAL_PRINCIPAL: &str = "user";
/// Populated by trusted internal dispatch. IPC and the authenticated HTTP listener represent the local user.
#[derive(Clone, Debug)]
pub(crate) struct MediaPrincipal(pub String);

impl<S: Sync> FromRequestParts<S> for MediaPrincipal {
    type Rejection = Error;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self> {
        let ctx = crate::delegation::current()?;
        let actor = parts
            .extensions
            .get::<Self>()
            .map(|p| p.0.as_str())
            .unwrap_or(LOCAL_PRINCIPAL);
        if actor.is_empty() {
            return Err(Error::forbidden("missing caller principal"));
        }
        if let crate::delegation::OriginPrincipal::RemoteNode { node_id } = &ctx.origin {
            let peer = format!("peer:{node_id}");
            if actor != peer && actor != LOCAL_PRINCIPAL {
                return Ok(Self(format!("{peer}/{actor}")));
            }
            return Ok(Self(peer));
        }
        Ok(Self(actor.to_owned()))
    }
}

pub(crate) use mygo_types::{BlobOwnerKind, BlobScope};

pub(crate) fn task_media(call: crate::id::MessageId) -> String {
    format!("codemode:{call}")
}
