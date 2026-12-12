mod checks;
use crate::{Error, Result};
pub(crate) use checks::{check_origins, refresh, remote};
pub(crate) use mygo_trust::delegation::{ActorKind, DelegationContext, OriginPrincipal};
use std::sync::Arc;

tokio::task_local! { static ACTIVE: std::cell::RefCell<Arc<DelegationContext>>; }

pub(crate) fn scope<F: Future>(
    ctx: Arc<DelegationContext>,
    future: F,
) -> impl Future<Output = F::Output> {
    ACTIVE.scope(std::cell::RefCell::new(ctx), future)
}

/// A worker keeps the intersection from earlier steps when it consumes more input.
pub(crate) fn restrict_worker(ctx: DelegationContext) -> Result<()> {
    ACTIVE
        .try_with(|active| {
            let mut next = active.borrow().as_ref().clone();
            next.intersect(&ctx)?;
            active.replace(Arc::new(next));
            Ok(())
        })
        .map_err(|_| Error::forbidden("missing run delegation"))?
}

pub(crate) fn inherit<F: Future>(future: F) -> impl Future<Output = F::Output> {
    let ctx = current().ok();
    async move {
        match ctx {
            Some(c) => scope(c, future).await,
            None => future.await,
        }
    }
}
pub(super) fn sync_with<T>(ctx: Option<Arc<DelegationContext>>, f: impl FnOnce() -> T) -> T {
    match ctx {
        Some(c) => ACTIVE.sync_scope(std::cell::RefCell::new(c), f),
        None => f(),
    }
}

pub(crate) fn current() -> Result<Arc<DelegationContext>> {
    ACTIVE
        .try_with(|c| Arc::clone(&c.borrow()))
        .map_err(|_| Error::forbidden("missing delegation"))
}
