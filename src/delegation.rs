use crate::{
    App, Error, Result,
    cluster::gov::{self, CapPrimitive, LocalCapCeiling},
};
use axum::{extract::Request, middleware::Next};
pub use mygo_trust::delegation::{ActorKind, DelegationContext, OriginPrincipal};
use rusqlite::Connection;
use std::sync::Arc;

tokio::task_local! { static ACTIVE: std::cell::RefCell<Arc<DelegationContext>>; }

pub fn scope<F: Future>(ctx: Arc<DelegationContext>, future: F) -> impl Future<Output = F::Output> {
    ACTIVE.scope(std::cell::RefCell::new(ctx), future)
}

/// A worker keeps the intersection from earlier steps when it consumes more input.
pub fn restrict_worker(ctx: DelegationContext) -> Result<()> {
    ACTIVE
        .try_with(|active| {
            let mut next = active.borrow().as_ref().clone();
            next.intersect(&ctx)?;
            active.replace(Arc::new(next));
            Ok(())
        })
        .map_err(|_| Error::forbidden("missing run delegation"))?
}

pub fn direct(app: &App) -> DelegationContext {
    DelegationContext::direct(&app.cluster.local.node_id, &app.cluster.local.ceiling)
}

pub fn remote(
    conn: &Connection,
    caller: &str,
    target: &str,
    ceiling: &LocalCapCeiling,
) -> Result<DelegationContext> {
    let caller_acl = gov::load_gov_node(conn, caller)?
        .filter(|n| n.is_active())
        .ok_or_else(|| Error::forbidden("caller is not an active cluster member"))?
        .acl;
    let target_acl = gov::self_effective_acl(conn, ceiling)?;
    Ok(DelegationContext::remote(
        caller,
        target,
        &caller_acl,
        &target_acl,
        ceiling,
    ))
}

pub(crate) fn check_origins(ctx: &DelegationContext, conn: &Connection) -> Result<()> {
    ctx.validate_chain()?;
    for id in ctx.origins() {
        if !gov::load_gov_node(conn, id)?
            .is_some_and(|n| n.is_active() && n.acl.data.sessions_read && n.acl.data.sessions_write)
        {
            return Err(Error::forbidden(
                "delegating origin lacks workspace authority",
            ));
        }
    }
    if let Some(targets) = ctx.allowed_targets() {
        targets.validate()?;
    }
    Ok(())
}

pub fn refresh(
    ctx: &mut DelegationContext,
    conn: &Connection,
    ceiling: &LocalCapCeiling,
) -> Result<()> {
    if ctx.deadline_ms.is_some_and(|d| d <= crate::utc::now_ms()) {
        return Err(Error::forbidden("delegation expired"));
    }
    let mut caps = ctx.effective_caps.clone();
    let mut scopes = ctx.data_scopes.clone();
    let mut control = ctx.can_exec_control;
    let mut run = ctx.can_exec_run;
    for node_id in ctx.origins() {
        let current = remote(conn, node_id, &ctx.target_node_id, ceiling)?;
        caps = caps.intersect(&current.effective_caps);
        scopes = scopes.intersect(&current.data_scopes);
        control &= current.can_exec_control;
        run &= current.can_exec_run;
    }
    let local = gov::self_effective_acl(conn, ceiling)?;
    ctx.effective_caps = caps.intersect(&local.cap.provide_primitives);
    ctx.data_scopes = scopes.intersect(&local.data);
    ctx.can_exec_run = run && local.exec.run;
    ctx.can_exec_control =
        control && ((ctx.is_remote() && !ceiling.worker_mode) || local.exec.control);
    Ok(())
}

pub async fn checked_current(app: &App) -> Result<DelegationContext> {
    checked(current()?.as_ref(), app).await
}

pub async fn checked(context: &DelegationContext, app: &App) -> Result<DelegationContext> {
    context.require_target(&app.cluster.local.node_id)?;
    let mut ctx = context.clone();
    let ceiling = app.cluster.local.ceiling.clone();
    if ctx.try_local_fast_path(&ceiling) {
        return Ok(ctx);
    }
    app.db
        .call(move |s| {
            refresh(&mut ctx, &s.conn, &ceiling)?;
            Ok(ctx)
        })
        .await
}

pub fn inherit<F: Future>(future: F) -> impl Future<Output = F::Output> {
    let ctx = current().ok();
    async move {
        match ctx {
            Some(c) => scope(c, future).await,
            None => future.await,
        }
    }
}
pub fn sync_with<T>(ctx: Option<Arc<DelegationContext>>, f: impl FnOnce() -> T) -> T {
    match ctx {
        Some(c) => ACTIVE.sync_scope(std::cell::RefCell::new(c), f),
        None => f(),
    }
}

pub fn current() -> Result<Arc<DelegationContext>> {
    ACTIVE
        .try_with(|c| Arc::clone(&c.borrow()))
        .map_err(|_| Error::forbidden("missing delegation"))
}

pub(crate) struct DirectAdmin;
impl<S: Sync> axum::extract::FromRequestParts<S> for DirectAdmin {
    type Rejection = Error;
    async fn from_request_parts(_: &mut axum::http::request::Parts, _: &S) -> Result<Self> {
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
                    return Err(Error::forbidden("operation outside delegated data scope"));
                }
                Ok(next.run(req).await)
            },
        ))
    }
}
