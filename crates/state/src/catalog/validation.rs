use crate::{Error, Result};
use mygo_model::input::require;
use mygo_types::id::{BranchId, MessageId};
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
// The append/inbox validators already checked every row's payload and typed media sources.
// Every unsupported modality degrades to text, so model switching only needs the text capability
// and a proof that the selected prefix is still the one being validated.
pub(super) fn check_branch(conn: &Connection, bid: BranchId, modalities: &Value) -> Result<()> {
    if require(modalities, "text").is_ok() {
        return Ok(());
    }
    let content = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM branch_context WHERE branch_id=?1)
        OR EXISTS(SELECT 1 FROM inbox WHERE branch_id=?1 AND withdrawn=0 AND consumed_by_message_id IS NULL)",
        )?
        .query_row([bid], |r| r.get::<_, bool>(0))?;
    if content {
        return Err(Error::conflict(
            "model must accept text to replay branch content",
        ));
    }
    Ok(())
}

pub(crate) fn check_call_input(
    conn: &Connection,
    bid: BranchId,
    modalities: &Value,
    end: i64,
    head: Option<MessageId>,
) -> Result<()> {
    check_branch(conn, bid, modalities)?;
    let current = conn
        .prepare_cached("SELECT message_id FROM branch_context WHERE branch_id=?1 AND position=?2")?
        .query_row((bid, end), |r| r.get::<_, MessageId>(0))
        .optional()?;
    if current != head || (end == 0) != head.is_none() || end < 0 {
        return Err(Error::conflict("model input head changed"));
    }
    Ok(())
}
