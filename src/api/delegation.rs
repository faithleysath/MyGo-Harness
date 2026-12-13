use crate::api::http::ApiResult;
use crate::{Error, daemon::App};
use axum::{extract::Request, middleware::Next, response::Response};
use mygo_state::store::delegation::scope;
use mygo_trust::delegation::DelegationContext;
use std::sync::Arc;

pub async fn dispatch(
    axum::extract::State(app): axum::extract::State<App>,
    req: Request,
    next: Next,
) -> ApiResult<Response> {
    let ctx = req
        .extensions()
        .get::<DelegationContext>()
        .ok_or_else(|| Error::forbidden("missing request delegation"))?;
    let ctx = app.engine.capabilities().checked(ctx).await?;
    Ok(scope(Arc::new(ctx), next.run(req)).await)
}
