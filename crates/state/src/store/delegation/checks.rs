use crate::{Error, Result, cluster::gov, store::Db};
use mygo_trust::delegation::AccessScope;
use rusqlite::Connection;

pub(crate) fn remote(conn: &Connection, caller: &str, target: &str) -> Result<AccessScope> {
    gov::active_peer(conn, caller)?;
    gov::active_peer(conn, target)?;
    Ok(AccessScope::remote(caller))
}
pub(crate) fn refresh(ctx: &AccessScope, conn: &Connection) -> Result<()> {
    ctx.check()?;
    if ctx.is_remote() {
        let local: String = conn
            .prepare_cached("SELECT node_id FROM local_node WHERE id=1")?
            .query_row([], |r| r.get(0))?;
        gov::active_peer(conn, &local)?;
        gov::active_peer(conn, &ctx.origin_node_id)?;
    }
    Ok(())
}
impl Db {
    pub async fn check_delegation(
        &self,
        context: &AccessScope,
        local_node_id: &str,
    ) -> Result<AccessScope> {
        context.check()?;
        let ctx = context.clone();
        if !ctx.is_remote() {
            if ctx.origin_node_id != local_node_id {
                return Err(Error::forbidden("scope origin mismatch"));
            }
            return Ok(ctx);
        }
        self.call(move |s| {
            refresh(&ctx, &s.conn)?;
            Ok(ctx)
        })
        .await
    }
}
