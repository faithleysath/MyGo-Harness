use crate::{
    App, Error, Result,
    http::{ApiError, ApiResult},
};
use axum::{extract::Request, middleware::Next};
pub(crate) use mygo_state::store::delegation::{current, inherit, restrict_worker, scope};
use mygo_tools::CapPrimitive;
pub(crate) use mygo_trust::delegation::{ActorKind, DelegationContext, OriginPrincipal};

pub fn direct(app: &App) -> DelegationContext {
    DelegationContext::direct(&app.cluster.local.node_id, &app.cluster.local.ceiling)
}

pub async fn checked_current(app: &App) -> Result<DelegationContext> {
    checked(current()?.as_ref(), app).await
}

pub async fn checked(context: &DelegationContext, app: &App) -> Result<DelegationContext> {
    let local = &app.cluster.local;
    app.db
        .check_delegation(context, &local.node_id, &local.ceiling)
        .await
}

pub(crate) struct DirectAdmin;
impl<S: Sync> axum::extract::FromRequestParts<S> for DirectAdmin {
    type Rejection = ApiError;
    async fn from_request_parts(_: &mut axum::http::request::Parts, _: &S) -> ApiResult<Self> {
        current()?.require_local_admin()?;
        Ok(Self)
    }
}

pub async fn require_proc_spawn(app: &App) -> Result<()> {
    Ok(checked_current(app)
        .await?
        .require_cap(CapPrimitive::Proc)?)
}

#[derive(Clone, Copy)]
pub enum Domain {
    Workspace,
    Catalog,
    Secrets,
}
impl Domain {
    pub fn protect<S: Clone + Send + Sync + 'static>(
        self,
        router: axum::Router<S>,
    ) -> axum::Router<S> {
        router.route_layer(axum::middleware::from_fn(
            move |req: Request, next: Next| async move {
                let ctx = current()?;
                let read = matches!(
                    *req.method(),
                    axum::http::Method::HEAD | axum::http::Method::GET
                );
                let d = &ctx.data_scopes;
                if !match (self, read) {
                    (Self::Workspace, true) => d.sessions_read,
                    (Self::Workspace, false) => d.sessions_write,
                    (Self::Catalog, true) => d.catalog_read,
                    (Self::Catalog, false) => d.catalog_write,
                    (Self::Secrets, true) => d.secrets_read,
                    (Self::Secrets, false) => d.secrets_write,
                } {
                    return Err(ApiError(Error::forbidden(
                        "operation outside delegated data scope",
                    )));
                }
                Ok(next.run(req).await)
            },
        ))
    }
}
