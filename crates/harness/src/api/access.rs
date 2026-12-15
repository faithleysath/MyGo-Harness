use crate::api::http::{ApiError, ApiResult};
use crate::daemon::App;
use mygo_state::store::delegation::current;
use mygo_trust::delegation::AccessScope;

pub fn direct(app: &App) -> AccessScope {
    AccessScope::direct(&app.cluster.local.node_id)
}

#[derive(Clone, Copy)]
pub(crate) struct LocalTransport(pub bool);
pub(crate) struct DirectAdmin;
impl<S: Sync> axum::extract::FromRequestParts<S> for DirectAdmin {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut axum::http::request::Parts, _: &S) -> ApiResult<Self> {
        if !parts
            .extensions
            .get::<LocalTransport>()
            .is_some_and(|t| t.0)
        {
            return Err(crate::Error::forbidden("local administration only").into());
        }
        current()?.require_local_admin()?;
        Ok(Self)
    }
}
