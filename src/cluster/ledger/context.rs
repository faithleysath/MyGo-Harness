use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    Error, Result,
    id::{BranchId, MessageId},
    store::DbTx,
};

/// Only the projection produced for a single, present head is eligible for execution.
pub fn branch_complete(conn: &Connection, bid: BranchId) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT NOT deleted AND NOT EXISTS(SELECT 1 FROM branch_heads WHERE branch_id=?1 LIMIT 1 OFFSET 1)
           AND (SELECT h.message_id FROM branch_heads h WHERE h.branch_id=?1 LIMIT 1)
               IS (SELECT c.message_id FROM branch_context c WHERE c.branch_id=?1 ORDER BY c.position DESC LIMIT 1)
           AND NOT EXISTS(SELECT 1 FROM branch_heads h WHERE h.branch_id=?1
               AND NOT EXISTS(SELECT 1 FROM messages m WHERE m.id=h.message_id))
         FROM branches WHERE id=?1",
    )?.query_row([bid], |r| r.get(0)).optional()?.unwrap_or(false))
}

/// A probe names every local head. Never infer causality from clocks or UUID ordering.
pub(crate) fn probe_heads(conn: &Connection, bid: BranchId) -> Result<Vec<MessageId>> {
    const LIMIT: usize = 256;
    let mut stmt = conn.prepare_cached(
        "SELECT message_id FROM branch_heads WHERE branch_id=?1 ORDER BY message_id LIMIT ?2",
    )?;
    let heads = stmt
        .query_map(params![bid, LIMIT as i64 + 1], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if heads.len() > LIMIT {
        return Err(Error::conflict(
            "branch has too many heads for an occupancy probe",
        ));
    }
    Ok(heads)
}

pub fn tombstone_branch(tx: &mut DbTx<'_>, bid: BranchId) -> Result<bool> {
    let deleted: Option<bool> = tx
        .prepare_cached("SELECT deleted FROM branches WHERE id=?1")?
        .query_row([bid], |r| r.get(0))
        .optional()?;
    if deleted == Some(false) {
        let ts = tx.tick_hlc()?;
        tx.prepare_cached(
            "UPDATE branches SET deleted=1,deleted_ts=?2,updated_at=max(updated_at,?3),
                           local_status=NULL,local_error='' WHERE id=?1 AND deleted=0",
        )?
        .execute(params![bid, ts, crate::utc::now_ms()])?;
        tx.record(crate::cluster::ops::Record::Branch, &[bid.as_str()])?;
        tx.invalidate_validation(bid);
        tx.stage_graph();
    }
    Ok(deleted.is_some())
}
