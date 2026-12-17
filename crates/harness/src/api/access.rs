use crate::api::http::{ApiError, ApiResult};
use crate::daemon::App;
use axum::{extract::Request, middleware::Next, response::Response};
use mygo_state::store::access::{current, scope};
use mygo_trust::access::AccessScope;
use std::sync::Arc;

pub fn direct(app: &App) -> AccessScope {
    AccessScope::direct(&app.cluster.local.node_id)
}

pub async fn dispatch(
    axum::extract::State(app): axum::extract::State<App>,
    req: Request,
    next: Next,
) -> ApiResult<Response> {
    let ctx = req
        .extensions()
        .get::<AccessScope>()
        .ok_or_else(|| crate::Error::forbidden("missing request delegation"))?;
    let ctx = app.engine.capabilities().checked(ctx).await?;
    Ok(scope(Arc::new(ctx), next.run(req)).await)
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
