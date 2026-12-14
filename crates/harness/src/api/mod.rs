mod access;
mod agent;
mod branches;
mod calls;
pub(crate) mod catalog;
mod cluster;
mod delegation;
mod dialogue;
pub(crate) mod docs;
mod host_files;
pub(crate) mod http;
mod internal;
mod mcp;
mod media;
pub(crate) mod observability;
mod preview;
mod principal;
mod resources;
pub(crate) mod system;
mod tasks;
mod vfs;
pub(crate) mod webui;

use crate::{Error, daemon::App};
use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use http::{ApiResult, ErrorBody, Json};
pub(crate) use internal::InternalRouter;
use mygo_state::store::ReleaseSettings;
use std::sync::Arc;
use subtle::ConstantTimeEq;
pub async fn authorize_tcp(
    State(token): State<Arc<str>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    let mut headers = request.headers().get_all(header::AUTHORIZATION).iter();
    let authorized = headers
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .is_some_and(|(scheme, credential)| {
            scheme.eq_ignore_ascii_case("Bearer")
                && bool::from(
                    token
                        .as_bytes()
                        .ct_eq(credential.trim_start_matches(' ').as_bytes()),
                )
        });
    if authorized && headers.next().is_none() {
        next.run(request).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(ErrorBody {
                error: "unauthorized".into(),
            }),
        )
            .into_response()
    }
}

pub fn routes(app: App) -> Router {
    use access::Domain;
    let system = system::routes(app.clone());
    let workspace = Router::new()
        .route("/events", get(dialogue::events::subscribe_global))
        .merge(branches::routes())
        .merge(dialogue::routes())
        .route(
            "/branches/{bid}/run",
            post(agent::start).delete(agent::pause),
        )
        .merge(tasks::routes())
        .merge(vfs::routes())
        .merge(resources::routes())
        .merge(media::routes())
        .merge(calls::routes())
        .merge(preview::routes());
    Domain::Workspace
        .protect(workspace)
        .route(
            "/settings/release",
            get(get_release_settings).put(put_release_settings),
        )
        .route("/nodes/{target}/fs/raw", get(host_files::read_node_fs_raw))
        .merge(cluster::routes())
        .merge(Domain::Catalog.protect(catalog::routes()))
        .merge(Domain::Catalog.protect(mcp::routes()))
        .route("/mcp/servers/{id}/test", post(mcp::test_server))
        .merge(observability::routes())
        .route(
            "/branches/{bid}/diagnostics",
            get(dialogue::diagnostics::branch_diagnostics),
        )
        .with_state(app)
        .merge(system)
}

// The service owns this router until shutdown. Handler state only points back weakly.
pub fn bind_routes(app: &App, internal: &InternalRouter) -> Router {
    let public = routes(app.clone()).layer(axum::middleware::from_fn_with_state(
        app.clone(),
        delegation::dispatch,
    ));
    internal.bind(
        public
            .clone()
            .merge(docs::openapi_route())
            .merge(webui::asset_routes()),
    );
    // Single-hop node proxy lives ONLY on the outer authenticated router, never on internal_router.
    public
        .merge(
            cluster::proxy_routes(app.clone()).layer(axum::middleware::from_fn_with_state(
                app.clone(),
                delegation::dispatch,
            )),
        )
        .layer(axum::Extension(access::direct(app)))
}

async fn get_release_settings(
    _: access::DirectAdmin,
    State(app): State<App>,
) -> ApiResult<Json<ReleaseSettings>> {
    let settings = app.db.release_settings().await?;
    Ok(Json(settings))
}

async fn put_release_settings(
    _: access::DirectAdmin,
    State(app): State<App>,
    Json(settings): Json<ReleaseSettings>,
) -> ApiResult<Json<ReleaseSettings>> {
    if !matches!(settings.release_channel.as_str(), "stable" | "prerelease") {
        return Err(Error::bad("invalid release channel").into());
    }
    crate::update::config::release_sources(&settings.release_source)
        .map_err(|_| Error::bad("invalid release source"))?;
    let settings = app.db.set_release_settings(settings).await?;
    Ok(Json(settings))
}
