use crate::api::http::{ApiResult, Json, JsonObject, Query};
use crate::api::principal::MediaPrincipal;
use crate::daemon::App;
use axum::{
    Router,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::{get, patch, post},
};
use mygo_state::resources::{
    canvas::{
        CanvasLink, CanvasQuery, LinkInput, LinkPatch, PlacementInput, PlacementPatch,
        PlacementView,
    },
    comments::{Comment, CommentPatch, ListQuery, NewComment},
};
use mygo_types::id::{CommentId, EntryId, LinkId, PlacementId};
use serde_json::Value;

pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/canvas", get(get_canvas))
        .route("/placements", post(post_placement))
        .route(
            "/placements/{id}",
            patch(patch_placement).delete(delete_placement),
        )
        .route("/canvas/links", post(post_link))
        .route("/canvas/links/{id}", patch(patch_link).delete(delete_link))
        .route(
            "/entries/{id}/comments",
            get(get_comments).post(post_comment),
        )
        .route(
            "/comments/{id}",
            patch(patch_comment).delete(delete_comment),
        )
        .layer(DefaultBodyLimit::max(96 * 1024))
}

async fn get_canvas(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    Query(query): Query<CanvasQuery>,
) -> ApiResult<Json<Value>> {
    Ok(Json(app.db.canvas_page(query, principal).await?))
}

async fn post_placement(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    JsonObject(input): JsonObject<PlacementInput>,
) -> ApiResult<(StatusCode, Json<PlacementView>)> {
    Ok((
        StatusCode::CREATED,
        Json(app.db.create_placement(input, principal).await?),
    ))
}

async fn patch_placement(
    State(app): State<App>,
    Path(id): Path<PlacementId>,
    MediaPrincipal(principal): MediaPrincipal,
    JsonObject(input): JsonObject<PlacementPatch>,
) -> ApiResult<Json<PlacementView>> {
    Ok(Json(app.db.update_placement(id, input, principal).await?))
}

async fn delete_placement(
    State(app): State<App>,
    Path(id): Path<PlacementId>,
    MediaPrincipal(principal): MediaPrincipal,
) -> ApiResult<StatusCode> {
    app.db.delete_placement(id, principal).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn post_link(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<LinkInput>,
) -> ApiResult<(StatusCode, Json<CanvasLink>)> {
    Ok((
        StatusCode::CREATED,
        Json(app.db.create_link(input, principal).await?),
    ))
}

async fn patch_link(
    State(app): State<App>,
    Path(id): Path<LinkId>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<LinkPatch>,
) -> ApiResult<Json<CanvasLink>> {
    Ok(Json(app.db.update_link(id, input, principal).await?))
}

async fn delete_link(
    State(app): State<App>,
    Path(id): Path<LinkId>,
    MediaPrincipal(principal): MediaPrincipal,
) -> ApiResult<StatusCode> {
    app.db.delete_link(id, principal).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_comments(
    State(app): State<App>,
    Path(id): Path<EntryId>,
    MediaPrincipal(principal): MediaPrincipal,
    Query(q): Query<ListQuery>,
) -> ApiResult<Json<Value>> {
    Ok(Json(app.db.list_comments(id, q, principal).await?))
}

async fn post_comment(
    State(app): State<App>,
    Path(entry): Path<EntryId>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<NewComment>,
) -> ApiResult<(StatusCode, Json<Comment>)> {
    Ok((
        StatusCode::CREATED,
        Json(app.db.create_comment(entry, input, principal).await?),
    ))
}

async fn patch_comment(
    State(app): State<App>,
    Path(id): Path<CommentId>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(patch): Json<CommentPatch>,
) -> ApiResult<Json<Comment>> {
    Ok(Json(app.db.update_comment(id, patch, principal).await?))
}

async fn delete_comment(
    State(app): State<App>,
    Path(id): Path<CommentId>,
    MediaPrincipal(principal): MediaPrincipal,
) -> ApiResult<StatusCode> {
    app.db.delete_comment(id, principal).await?;
    Ok(StatusCode::NO_CONTENT)
}
