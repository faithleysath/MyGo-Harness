use crate::{Error, Result, cluster::gov, store::Db};
use mygo_trust::access::AccessScope;
use rusqlite::Connection;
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
        .try_with(Arc::clone)
        .map_err(|_| Error::forbidden("missing delegation"))
}

pub(crate) fn remote(conn: &Connection, caller: &str, target: &str) -> Result<AccessScope> {
    gov::active_peer(conn, caller)?;
    gov::active_peer(conn, target)?;
    Ok(AccessScope::remote(caller))
}

pub(crate) fn refresh(ctx: &AccessScope, conn: &Connection) -> Result<()> {
    let local: String = conn
        .prepare_cached("SELECT node_id FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?;
    if ctx.peer_node_id.is_some() || ctx.origin_node_id != local {
        gov::active_peer(conn, &local)?;
        if ctx.origin_node_id != local {
            gov::active_peer(conn, &ctx.origin_node_id)?;
        }
        if let Some(peer) = &ctx.peer_node_id
            && peer != &ctx.origin_node_id
        {
            gov::active_peer(conn, peer)?;
        }
    }
    Ok(())
}

impl Db {
    pub async fn check_scope(
        &self,
        context: &AccessScope,
        local_node_id: &str,
    ) -> Result<AccessScope> {
        let ctx = context.clone();
        if ctx.peer_node_id.is_none() && ctx.origin_node_id == local_node_id {
            return Ok(ctx);
        }
        self.call(move |s| {
            refresh(&ctx, &s.conn)?;
            Ok(ctx)
        })
        .await
    }
}
