pub(crate) use crate::store::principal::{BlobOwnerKind, BlobScope, LOCAL_PRINCIPAL, task_media};
use crate::{Error, Result};
use axum::{extract::FromRequestParts, http::request::Parts};
/// Populated by trusted internal dispatch. IPC and the authenticated HTTP listener represent the local user.
#[derive(Clone, Debug)]
pub(crate) struct MediaPrincipal(pub String);

impl<S: Sync> FromRequestParts<S> for MediaPrincipal {
    type Rejection = Error;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self> {
        let actor = parts.extensions.get::<Self>().map(|p| p.0.as_str());
        crate::store::principal::media_principal(actor).map(Self)
    }
}
