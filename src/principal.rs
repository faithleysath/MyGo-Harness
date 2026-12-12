use crate::http::{ApiError, ApiResult};
use axum::{extract::FromRequestParts, http::request::Parts};
pub(crate) use mygo_state::store::principal::{LOCAL_PRINCIPAL, task_media};
pub(crate) use mygo_types::BlobOwnerKind;
/// Populated by trusted internal dispatch. IPC and the authenticated HTTP listener represent the local user.
#[derive(Clone, Debug)]
pub(crate) struct MediaPrincipal(pub String);

impl<S: Sync> FromRequestParts<S> for MediaPrincipal {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> ApiResult<Self> {
        let actor = parts.extensions.get::<Self>().map(|p| p.0.as_str());
        Ok(Self(mygo_state::store::principal::media_principal(actor)?))
    }
}
