use crate::{
    Error, Result,
    store::{self, Db},
};
use mygo_types::id::{BranchId, MessageId, RunId};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};

const TRUNCATED_TOOL_ERROR: &str = "Tool call arguments were truncated by max_output_tokens before completion and were NOT executed. Split the script or reduce output size and retry.";

impl Db {
    // Only a newly committed call may advance the stream head or start a tool.
    pub async fn record_tool_call(
        &self,
        bid: BranchId,
        run_gen: u64,
        run_id: RunId,
        expected_head: Option<MessageId>,
        item: Value,
        truncated: bool,
    ) -> Result<Option<MessageId>> {
        let call = item["call_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("missing call_id"))?
            .to_owned();
        self.write_for_run(
            bid,
            run_gen,
            move |tx| {
                store::check_head_commit(tx, bid, Some(expected_head))?;
                let existing = tx
                    .query_row(
                        "SELECT id,payload_json FROM messages WHERE run_id=? AND kind='tool_call'
                         AND json_extract(payload_json,'$.call_id')=? LIMIT 1",
                        (run_id, &call),
                        |r| {
                            let saved = if truncated {
                                None
                            } else {
                                Some(r.get::<_, Value>(1)?)
                            };
                            Ok((r.get::<_, MessageId>(0)?, saved))
                        },
                    )
                    .optional()?;
                let (id, created) = if let Some((id, saved)) = existing {
                    if let Some(saved) = saved
                        && (saved["name"] != item["name"]
                            || saved["arguments"] != item["arguments"])
                    {
                        return Err(Error::internal(
                            "model reused call_id for a different tool call",
                        ));
                    }
                    (id, None)
                } else {
                    let (id, _) = store::add_context_item_at(
                        tx,
                        bid,
                        "tool_call",
                        &item,
                        run_id,
                        Some(expected_head),
                    )?;
                    (id, Some(id))
                };
                let output = if truncated {
                    let error = Value::String(
                        json!({"status": "error", "error": TRUNCATED_TOOL_ERROR}).to_string(),
                    );
                    let origin = store::tasks::Call {
                        delegation: crate::delegation::current()?,
                        bid,
                        id,
                        call,
                    };
                    Some(origin.save(tx, &error, false, &[])?)
                } else {
                    None
                };
                Ok((created, output))
            },
            move |s, (created, output)| {
                if let Some(id) = created {
                    s.item_saved(bid, id)?;
                }
                if let Some(id) = output {
                    s.item_saved(bid, id)?;
                }
                Ok(created)
            },
        )
        .await
    }
}
