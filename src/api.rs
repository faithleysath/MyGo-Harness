mod delegation;
mod tasks;
use crate::{
    App, Error, ErrorBody, Json, Result, agent, dialogue, update::config::ReleaseSettings,
};
use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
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
    use crate::delegation::Domain;
    let system = crate::system::routes(app.clone());
    let workspace = Router::new()
        .route("/events", get(dialogue::events::subscribe_global))
        .merge(crate::branches::routes())
        .merge(dialogue::routes())
        .route(
            "/branches/{bid}/run",
            post(agent::start).delete(agent::pause),
        )
        .merge(tasks::routes())
        .merge(crate::graph::routes())
        .merge(crate::vfs::routes())
        .merge(crate::resources::routes())
        .merge(crate::media::routes())
        .merge(crate::calls::routes())
        .merge(crate::plans::routes());
    Domain::Workspace
        .protect(workspace)
        .route(
            "/settings/release",
            get(get_release_settings).put(put_release_settings),
        )
        .route(
            "/nodes/{target}/fs/raw",
            get(crate::host_files::read_node_fs_raw),
        )
        .merge(Domain::Catalog.protect(crate::extensions::routes()))
        .merge(crate::cluster::api::routes())
        .merge(Domain::Catalog.protect(crate::catalog::routes()))
        .merge(Domain::Catalog.protect(crate::mcp::routes()))
        .merge(crate::mcp::diagnostics::routes())
        .merge(crate::observability::routes())
        .route(
            "/branches/{bid}/diagnostics",
            get(dialogue::diagnostics::branch_diagnostics),
        )
        .with_state(app)
        .merge(system)
}

// The service owns this router until shutdown. Handler state only points back weakly.
pub fn bind_routes(app: &mut App) -> (Router, Arc<Router>) {
    let mut public = Router::new();
    let internal = Arc::new_cyclic(|weak| {
        app.internal_router = weak.clone();
        public = routes(app.clone()).layer(axum::middleware::from_fn_with_state(
            app.clone(),
            delegation::dispatch,
        ));
        public
            .clone()
            .merge(crate::docs::openapi_route())
            .merge(crate::webui::asset_routes())
    });
    // Single-hop node proxy lives ONLY on the outer authenticated router, never on internal_router.
    let public = public
        .merge(crate::cluster::api::proxy_routes(app.clone()).layer(
            axum::middleware::from_fn_with_state(app.clone(), delegation::dispatch),
        ))
        .layer(axum::Extension(
            crate::delegation::DelegationContext::direct(app),
        ));
    (public, internal)
}

async fn get_release_settings(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
) -> Result<Json<ReleaseSettings>> {
    let settings = app.db.call(|s| Ok(ReleaseSettings::read(&s.conn)?)).await?;
    Ok(Json(settings))
}

async fn put_release_settings(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(settings): Json<ReleaseSettings>,
) -> Result<Json<ReleaseSettings>> {
    if !matches!(settings.release_channel.as_str(), "stable" | "prerelease") {
        return Err(Error::bad("invalid release channel"));
    }
    crate::update::config::release_sources(&settings.release_source)
        .map_err(|_| Error::bad("invalid release source"))?;
    let settings = app
        .db
        .write(
            move |tx| {
                settings.write(tx)?;
                Ok(settings)
            },
            |_, settings| Ok(settings),
        )
        .await?;
    Ok(Json(settings))
}
