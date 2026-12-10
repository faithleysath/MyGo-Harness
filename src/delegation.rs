use crate::{
    App, Error, Result,
    cluster::gov::{self, CapPrimitive, CapPrimitives, DataScopes, LocalCapCeiling},
    id::BranchId,
};
use axum::{extract::Request, middleware::Next, response::Response};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum OriginPrincipal {
    LocalAdmin,
    RemoteNode { node_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ActorKind {
    Direct,
    Codemode {
        branch_id: Option<BranchId>,
        run_id: Option<String>,
    },
    Extension {
        ext_id: String,
        content_hash: String,
        approved_perms: Vec<String>,
    },
    ExtIframe {
        ext_id: String,
        content_hash: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DelegationContext {
    pub origin: OriginPrincipal,
    pub actor: ActorKind,
    pub target_node_id: String,
    pub effective_caps: CapPrimitives,
    pub data_scopes: DataScopes,
    pub can_exec_control: bool,
    pub can_exec_run: bool,
    pub can_approve_local_trust: bool,
    pub recursion_depth: u8,
    pub deadline_ms: Option<i64>,
    ancestors: Vec<ActorKind>,
    #[serde(default)]
    additional_origins: Vec<String>,
    #[serde(default)]
    pub(crate) allowed_targets: Option<gov::NodeSelector>,
}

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

pub fn extension_caps(ext: &crate::extensions::registry::LoadedExtension) -> CapPrimitives {
    CapPrimitives {
        fs: false,
        http: ext.has_perm("http.outbound"),
        proc: ext.has_perm("proc.service"),
        mcp: false,
        mygo_api: ext.has_perm("mygo.api"),
        ext: ext.has_perm("mygo.api"),
    }
}

impl DelegationContext {
    pub fn direct(app: &App) -> Self {
        let acl = app
            .cluster
            .net
            .local_cap_ceiling()
            .apply_to_self_acl(&gov::NodeAcl::full_member());
        Self {
            origin: OriginPrincipal::LocalAdmin,
            actor: ActorKind::Direct,
            target_node_id: app.cluster.net.local_node_id().to_owned(),
            effective_caps: acl.cap.provide_primitives,
            data_scopes: acl.data,
            can_exec_control: acl.exec.control,
            can_exec_run: acl.exec.run,
            can_approve_local_trust: true,
            allowed_targets: None,
            recursion_depth: 0,
            deadline_ms: None,
            ancestors: Vec::new(),
            additional_origins: Vec::new(),
        }
    }
    pub fn remote(
        conn: &Connection,
        caller: &str,
        target: &str,
        ceiling: &LocalCapCeiling,
    ) -> Result<Self> {
        let caller_acl = gov::load_gov_node(conn, caller)?
            .filter(|n| n.is_active())
            .ok_or_else(|| Error::forbidden("caller is not an active cluster member"))?
            .acl;
        let target_acl = gov::self_effective_acl(conn, ceiling)?;
        Ok(Self {
            origin: OriginPrincipal::RemoteNode {
                node_id: caller.to_owned(),
            },
            actor: ActorKind::Direct,
            target_node_id: target.to_owned(),
            effective_caps: gov::effective_remote_capabilities(
                &caller_acl,
                &target_acl,
                caller,
                target,
                ceiling,
            ),
            data_scopes: caller_acl.data.intersect(&target_acl.data),
            can_exec_control: caller_acl.exec.control,
            can_exec_run: target_acl.exec.run,
            can_approve_local_trust: false,
            allowed_targets: None,
            recursion_depth: 0,
            deadline_ms: None,
            ancestors: Vec::new(),
            additional_origins: Vec::new(),
        })
    }
    pub fn narrow(
        &self,
        actor: ActorKind,
        caps: &CapPrimitives,
        deadline_ms: Option<i64>,
    ) -> Result<Self> {
        if self.recursion_depth >= 4 {
            return Err(Error::bad("delegation recursion depth limit exceeded"));
        }
        let mut next = self.clone();
        next.ancestors
            .push(std::mem::replace(&mut next.actor, actor));
        next.effective_caps = self.effective_caps.intersect(caps);
        next.can_approve_local_trust = false;
        next.recursion_depth += 1;
        next.deadline_ms = self.deadline_ms.into_iter().chain(deadline_ms).min();
        Ok(next)
    }
    pub fn intersect(&mut self, other: &Self) -> Result<()> {
        if self.target_node_id != other.target_node_id {
            return Err(Error::forbidden("delegation target mismatch"));
        }
        if let Some(targets) = &other.allowed_targets {
            self.restrict_targets(targets)?;
        }
        if let OriginPrincipal::RemoteNode { node_id } = &other.origin {
            if !self.is_remote() {
                self.origin = other.origin.clone();
            } else if self.origin != other.origin && !self.additional_origins.contains(node_id) {
                self.additional_origins.push(node_id.clone());
            }
        }
        for node in &other.additional_origins {
            if !self.additional_origins.contains(node) {
                self.additional_origins.push(node.clone());
            }
        }
        for a in other.ancestors.iter().chain([&other.actor]) {
            if !matches!(a, ActorKind::Direct | ActorKind::Codemode { .. })
                && *a != self.actor
                && !self.ancestors.contains(a)
            {
                self.ancestors.push(a.clone());
            }
        }
        if self.ancestors.len() > 32 || self.additional_origins.len() > 32 {
            return Err(Error::bad("too many delegation contributors"));
        }
        self.effective_caps = self.effective_caps.intersect(&other.effective_caps);
        self.data_scopes = self.data_scopes.intersect(&other.data_scopes);
        self.can_exec_control &= other.can_exec_control;
        self.can_exec_run &= other.can_exec_run;
        self.can_approve_local_trust &= other.can_approve_local_trust;
        self.deadline_ms = self.deadline_ms.into_iter().chain(other.deadline_ms).min();
        self.recursion_depth = self.recursion_depth.max(other.recursion_depth);
        Ok(())
    }
    pub(crate) fn restrict_targets(&mut self, targets: &gov::NodeSelector) -> Result<()> {
        targets.validate()?;
        self.allowed_targets = Some(match self.allowed_targets.take() {
            None => targets.clone(),
            Some(current) => current.intersect(targets),
        });
        Ok(())
    }
    pub(crate) fn check_origins(&self, conn: &Connection) -> Result<()> {
        let origin = match &self.origin {
            OriginPrincipal::LocalAdmin => None,
            OriginPrincipal::RemoteNode { node_id } => Some(node_id),
        };
        if self.recursion_depth > 4
            || self.ancestors.len() > 32
            || self.additional_origins.len() > 32
        {
            return Err(Error::forbidden("invalid signed delegation chain"));
        }
        for id in origin.into_iter().chain(&self.additional_origins) {
            if !gov::load_gov_node(conn, id)?.is_some_and(|n| {
                n.is_active() && n.acl.data.sessions_read && n.acl.data.sessions_write
            }) {
                return Err(Error::forbidden(
                    "delegating origin lacks workspace authority",
                ));
            }
        }
        if let Some(targets) = &self.allowed_targets {
            targets.validate()?;
        }
        Ok(())
    }
    pub fn is_remote(&self) -> bool {
        matches!(self.origin, OriginPrincipal::RemoteNode { .. })
    }
    pub fn require_local_admin(&self) -> Result<()> {
        if self.can_approve_local_trust
            && self.origin == OriginPrincipal::LocalAdmin
            && self.actor == ActorKind::Direct
        {
            Ok(())
        } else {
            Err(Error::forbidden("direct local administrator required"))
        }
    }
    pub fn require_cap(&self, prim: CapPrimitive) -> Result<()> {
        if self.effective_caps.allows(prim) {
            Ok(())
        } else {
            Err(Error::forbidden(format!(
                "{} capability denied",
                prim.as_str()
            )))
        }
    }
    pub fn require_exec(&self) -> Result<()> {
        if self.can_exec_control && self.can_exec_run {
            Ok(())
        } else {
            Err(Error::forbidden("execution denied by node ACL"))
        }
    }
    pub fn refresh(&mut self, conn: &Connection, ceiling: &LocalCapCeiling) -> Result<()> {
        if self.deadline_ms.is_some_and(|d| d <= crate::utc::now_ms()) {
            return Err(Error::forbidden("delegation expired"));
        }
        let origin = match &self.origin {
            OriginPrincipal::RemoteNode { node_id } => Some(node_id),
            _ => None,
        };
        for node_id in origin.into_iter().chain(&self.additional_origins) {
            let current = Self::remote(conn, node_id, &self.target_node_id, ceiling)?;
            self.effective_caps = self.effective_caps.intersect(&current.effective_caps);
            self.data_scopes = self.data_scopes.intersect(&current.data_scopes);
            self.can_exec_control &= current.can_exec_control;
            self.can_exec_run &= current.can_exec_run;
        }
        let local = gov::self_effective_acl(conn, ceiling)?;
        self.effective_caps = self.effective_caps.intersect(&local.cap.provide_primitives);
        self.data_scopes = self.data_scopes.intersect(&local.data);
        self.can_exec_run &= local.exec.run;
        if !self.is_remote() || ceiling.worker_mode {
            self.can_exec_control &= local.exec.control;
        }
        for actor in self.ancestors.iter().chain([&self.actor]) {
            let (ext_id, content_hash, perms): (_, _, &[String]) = match actor {
                ActorKind::Extension {
                    ext_id,
                    content_hash,
                    approved_perms,
                } => (ext_id, content_hash, approved_perms),
                ActorKind::ExtIframe {
                    ext_id,
                    content_hash,
                } => (ext_id, content_hash, &[]),
                _ => continue,
            };
            {
                let ext = crate::extensions::registry::load_extension(conn, ext_id, ceiling)?
                    .filter(|e| {
                        e.enabled
                            && e.is_trusted()
                            && e.actual_hash == *content_hash
                            && perms.iter().all(|p| e.has_perm(p))
                    })
                    .ok_or_else(|| Error::forbidden("extension approval changed"))?;
                if matches!(actor, ActorKind::ExtIframe { .. })
                    && !(ext.has_perm("ui.panel") && ext.has_perm("mygo.api"))
                {
                    return Err(Error::forbidden("iframe requires ui.panel and mygo.api"));
                }
                self.effective_caps = self.effective_caps.intersect(&extension_caps(&ext));
                if self.is_remote() && ext.scope == "local" {
                    return Err(Error::forbidden("local extension outside peer scope"));
                }
            }
        }
        Ok(())
    }
    pub async fn checked(&self, app: &App) -> Result<Self> {
        if self.target_node_id != app.cluster.net.local_node_id()
            || self
                .allowed_targets
                .as_ref()
                .is_some_and(|s| !s.matches(&self.target_node_id))
        {
            return Err(Error::forbidden("delegation target mismatch"));
        }
        let mut ctx = self.clone();
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        if !ctx.is_remote()
            && ctx.allowed_targets.is_none()
            && ctx.additional_origins.is_empty()
            && ctx.deadline_ms.is_none_or(|d| d > crate::utc::now_ms())
            && ctx
                .ancestors
                .iter()
                .chain([&ctx.actor])
                .all(|a| matches!(a, ActorKind::Direct | ActorKind::Codemode { .. }))
            && !ceiling.worker_mode
        {
            ctx.effective_caps = ctx.effective_caps.intersect(&ceiling.allowed_provide);
            return Ok(ctx);
        }
        app.db
            .call(move |s| {
                ctx.refresh(&s.conn, &ceiling)?;
                Ok(ctx)
            })
            .await
    }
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
    current()?
        .checked(app)
        .await?
        .require_cap(CapPrimitive::Proc)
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

pub async fn dispatch(
    axum::extract::State(app): axum::extract::State<App>,
    mut req: Request,
    next: Next,
) -> Result<Response> {
    let mut ctx = req
        .extensions()
        .get::<DelegationContext>()
        .ok_or_else(|| Error::forbidden("missing request delegation"))?
        .checked(&app)
        .await?;
    match (
        req.headers().get("x-mygo-extension-id"),
        req.headers().get("x-mygo-extension-hash"),
    ) {
        (None, None) => {}
        (Some(id), Some(hash)) => {
            let id = id
                .to_str()
                .map_err(|_| Error::bad("invalid extension id"))?
                .to_owned();
            crate::extensions::registry::validate_ext_id(&id)?;
            let hash = hash
                .to_str()
                .map_err(|_| Error::bad("invalid extension hash"))?
                .to_owned();
            ctx.require_cap(CapPrimitive::Ext)?;
            ctx = ctx
                .narrow(
                    ActorKind::ExtIframe {
                        ext_id: id.clone(),
                        content_hash: hash,
                    },
                    &ctx.effective_caps,
                    None,
                )?
                .checked(&app)
                .await?;
            req.extensions_mut()
                .insert(crate::media::MediaPrincipal(format!("ext:{id}")));
        }
        _ => {
            return Err(Error::bad(
                "iframe requests require both extension id and content hash",
            ));
        }
    }
    Ok(scope(Arc::new(ctx), next.run(req)).await)
}
