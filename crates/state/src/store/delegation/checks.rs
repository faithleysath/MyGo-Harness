use crate::{Error, Result, cluster::gov, store::Db};
use mygo_trust::{acl::LocalCapCeiling, delegation::DelegationContext};
use rusqlite::Connection;

pub(crate) fn remote(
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
