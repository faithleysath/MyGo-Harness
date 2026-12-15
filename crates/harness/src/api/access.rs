use crate::api::http::{ApiError, ApiResult};
use crate::daemon::App;
use mygo_state::store::delegation::current;
use mygo_trust::delegation::DelegationContext;

pub fn direct(app: &App) -> DelegationContext {
    DelegationContext::direct(&app.cluster.local.node_id, &app.cluster.local.ceiling)
}

pub(crate) struct DirectAdmin;
impl<S: Sync> axum::extract::FromRequestParts<S> for DirectAdmin {
    type Rejection = ApiError;
    async fn from_request_parts(_: &mut axum::http::request::Parts, _: &S) -> ApiResult<Self> {
        current()?.require_local_admin()?;
        Ok(Self)
    }
}
