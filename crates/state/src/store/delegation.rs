mod checks;
use crate::{Error, Result};
pub(crate) use checks::{refresh, remote};
use mygo_trust::delegation::AccessScope;
use std::sync::Arc;

tokio::task_local! { static ACTIVE: Arc<AccessScope>; }

pub fn scope<F: Future>(ctx: Arc<AccessScope>, future: F) -> impl Future<Output = F::Output> {
    ACTIVE.scope(ctx, future)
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
pub(super) fn sync_with<T>(ctx: Option<Arc<AccessScope>>, f: impl FnOnce() -> T) -> T {
    match ctx {
        Some(c) => ACTIVE.sync_scope(c, f),
        None => f(),
    }
}

pub fn current() -> Result<Arc<AccessScope>> {
    ACTIVE
        .try_with(|c| Arc::clone(c))
        .map_err(|_| Error::forbidden("missing delegation"))
}
