use crate::{Error, Result, cluster::gov, store::Db};
use mygo_trust::{acl::LocalCapCeiling, delegation::DelegationContext};
use rusqlite::Connection;

pub(crate) fn remote(
    conn: &Connection,
    caller: &str,
    target: &str,
    ceiling: &LocalCapCeiling,
) -> Result<DelegationContext> {
    gov::active_peer(conn, caller)?;
    gov::active_peer(conn, target)?;
    Ok(DelegationContext::remote(caller, target, ceiling))
}

pub(crate) fn authority(
    conn: &Connection,
    id: &str,
    ceiling: &LocalCapCeiling,
) -> Result<DelegationContext> {
    let sql = "SELECT delegation_json,origin_node_id FROM runs WHERE id=?1
             UNION ALL SELECT delegation_json,origin_node_id FROM inbox WHERE id=?1";
    let (metadata, author): (serde_json::Value, String) = conn
        .prepare_cached(sql)?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    effective_authority(conn, &metadata, &author, ceiling)
}

pub(crate) fn effective_authority(
    conn: &Connection,
    metadata: &serde_json::Value,
    author: &str,
    ceiling: &LocalCapCeiling,
) -> Result<DelegationContext> {
    let mut ctx: DelegationContext = serde::Deserialize::deserialize(&metadata["context"])
        .map_err(|_| Error::forbidden("invalid execution context"))?;
    if ctx.target_node_id != author {
        return Err(Error::forbidden("invalid delegation origin"));
    }
    let local: String = conn
        .prepare_cached("SELECT node_id FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?;
    ctx.target_node_id.clone_from(&local);
    ctx.require_target(&local)?;
    if author != local {
        ctx.intersect(&remote(conn, author, &local, ceiling)?)?;
    }
    refresh(&mut ctx, conn, ceiling)?;
    ctx.require_exec()?;
    Ok(ctx)
}
pub(crate) fn refresh(
    ctx: &mut DelegationContext,
    conn: &Connection,
    ceiling: &LocalCapCeiling,
) -> Result<()> {
    if ctx
        .deadline_ms
        .is_some_and(|d| d <= mygo_base::utc::now_ms())
    {
        return Err(Error::forbidden("delegation expired"));
    }
    ctx.validate_chain()?;
    ctx.require_target(&ctx.target_node_id)?;
    if ctx.is_remote() {
        gov::active_peer(conn, &ctx.target_node_id)?;
        for id in ctx.origins() {
            gov::active_peer(conn, id)?;
        }
        ctx.effective_caps = ctx.effective_caps.intersect(&ceiling.remote.caps);
        ctx.can_exec_run &= ceiling.remote.run_ai;
    }
    ctx.effective_caps = ctx.effective_caps.intersect(&ceiling.allowed_provide);
    Ok(())
}

impl Db {
    pub async fn check_delegation(
        &self,
        context: &DelegationContext,
        local_node_id: &str,
        ceiling: &LocalCapCeiling,
    ) -> Result<DelegationContext> {
        context.require_target(local_node_id)?;
        let mut ctx = context.clone();
        if ctx.try_local_fast_path(ceiling) {
            return Ok(ctx);
        }
        self.call(move |s| {
            refresh(&mut ctx, &s.conn, &s.ceiling)?;
            Ok(ctx)
        })
        .await
    }
}
