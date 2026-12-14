use crate::{api::http::ApiResult, daemon::App};
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    http::header,
    response::Response,
    routing::get,
};
use mygo_types::id::BranchId;

pub(crate) fn routes() -> Router<App> {
    Router::new().route("/branches/{bid}/context-preview", get(preview))
}

async fn preview(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::api::principal::MediaPrincipal,
) -> ApiResult<Response> {
    let bytes = mygo_state::input::preview(&app.db, bid, principal.0).await?;
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .unwrap())
}
