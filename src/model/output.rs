use super::{DeltaBatcher, Input, Output, Protocol, TRUNCATED_TOOL_ERROR};
use crate::{
    App, Error, Result,
    id::{BranchId, MessageId, RunId},
    store, tools,
};
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub(super) struct Turn<'a> {
    pub(super) app: &'a App,
    pub(super) bid: BranchId,
    pub(super) input: &'a Input,
    pub(super) out: &'a mut Output,
    pub(super) hard: &'a CancellationToken,
    pub(super) run_gen: u64,
    pub(super) batcher: DeltaBatcher<'a>,
    pub(super) pending_answer: Option<(u32, Value)>,
    pub(super) in_progress_tools: std::collections::BTreeMap<u32, (String, String, String)>,
}

impl Turn<'_> {
    pub(super) async fn flush_pending_answer(&mut self) -> Result<()> {
        if let Some((idx, item)) = self.pending_answer.take() {
            self.save(idx, item, false).await?;
        }
        Ok(())
    }

    pub(super) async fn save(&mut self, index: u32, item: Value, last: bool) -> Result<()> {
        if last && !self.out.tools && has_answer(&item) {
            self.out.answer = true;
            self.out.final_item = Some(item);
            self.out.final_output_index = Some(index);
        } else {
            self.app
                .accept(
                    self.bid,
                    self.input.call_id,
                    self.input.provider_id,
                    &self.input.model,
                    item,
                    self.out,
                    self.hard,
                    self.run_gen,
                )
                .await?;
            self.app
                .streams
                .finish_item(self.bid, self.input.call_id, index);
        }
        Ok(())
    }

    pub(super) async fn save_truncated_tool(&mut self, index: u32, item: Value) -> Result<()> {
        self.app
            .accept_truncated_tool(self.bid, self.input.call_id, item, self.out, self.run_gen)
            .await?;
        self.app
            .streams
            .finish_item(self.bid, self.input.call_id, index);
        Ok(())
    }
}

pub(super) fn has_answer(item: &Value) -> bool {
    item["type"] == "message"
        && item["role"] == "assistant"
        && item["content"].as_array().is_some_and(|parts| {
            parts
                .iter()
                .any(|p| matches!(p["type"].as_str(), Some("output_text" | "refusal")))
        })
}

impl App {
    async fn accept_truncated_tool(
        &self,
        bid: BranchId,
        llm_call_id: RunId,
        item: Value,
        out: &mut Output,
        run_gen: u64,
    ) -> Result<()> {
        let call = item["call_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("missing call_id"))?
            .to_owned();
        let expected_head = out.current_head;
        let call_key = call.clone();
        out.current_head=self.db
            .write_for_run(
                bid,
                run_gen,
                move |conn| {
                    if crate::graph::single_head(conn,bid)?!=expected_head {return Err(Error::conflict("branch head changed during execution"));}
                    let existing: Option<crate::id::MessageId> = conn
                        .query_row(
                            "SELECT id FROM messages WHERE run_id=? AND kind='tool_call' AND json_extract(payload_json,'$.call_id')=? LIMIT 1",
                            (llm_call_id, &call_key),
                            |r| r.get(0),
                        )
                        .optional()?;
                    let (call_item_id, created_call) = if let Some(id) = existing {
                        (id, false)
                    } else {
                        let (id,_)=store::add_context_item_at(conn,bid,"tool_call",&item,llm_call_id,Some(expected_head))?;
                        (id, true)
                    };
                    let err_output = Value::String(
                        json!({"status": "error", "error": TRUNCATED_TOOL_ERROR}).to_string(),
                    );
                    let out_id = crate::codemode::ledger::tool(
                        conn,
                        bid,
                        call_item_id,
                        &call_key,
                        &err_output,
                        false,
                    )?;
                    Ok((call_item_id,created_call, out_id))
                },
                move |s, (id, created, out_id)| {
                    if created {
                        s.item_saved(bid, id)?;
                    }
                    s.item_saved(bid, out_id)?;
                    Ok(if created {Some(id)} else {expected_head})
                },
            )
            .await?;
        out.tools = true;
        Ok(())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "SSE stream acceptor takes branch, call, parser state, cancellation, and timing handles explicitly"
    )]
    pub(super) async fn accept(
        &self,
        bid: BranchId,
        llm_call_id: RunId,
        provider_id: crate::id::ProviderId,
        model_key: &str,
        mut item: Value,
        out: &mut Output,
        hard: &CancellationToken,
        run_gen: u64,
    ) -> Result<()> {
        let kind = item["type"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("missing output item type"))?
            .to_owned();
        if kind == "reasoning"
            && let Some(obj) = item.as_object_mut()
        {
            obj.entry("protocol")
                .or_insert_with(|| json!(Protocol::OpenaiResponses));
            obj.insert("provider_id".into(), Value::String(provider_id.to_string()));
            obj.insert("model_key".into(), Value::String(model_key.to_owned()));
        }
        if kind == "function_call" {
            let call = item["call_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::internal("missing call_id"))?
                .to_owned();
            let name = item["name"].as_str().unwrap_or_default().to_owned();
            let args = item["arguments"].as_str().unwrap_or_default().to_owned();
            let expected_head = out.current_head;
            let call_key = call.clone();
            let id = self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        if crate::graph::single_head(conn,bid)?!=expected_head {return Err(Error::conflict("branch head changed during execution"));}
                        let sql =
                            "SELECT payload_json FROM messages WHERE run_id=? AND kind='tool_call' AND json_extract(payload_json,'$.call_id')=? LIMIT 1";
                        let existing: Option<Value> = conn
                            .query_row(sql, (llm_call_id, call_key), |r| r.get(0))
                            .optional()?;
                        if let Some(saved) = existing {
                            if saved["name"] != item["name"]
                                || saved["arguments"] != item["arguments"]
                            {
                                return Err(Error::internal(
                                    "model reused call_id for a different tool call",
                                ));
                            }
                            return Ok(None);
                        }
                        let (id,_)=store::add_context_item_at(conn,bid,"tool_call",&item,llm_call_id,Some(expected_head))?;
                        Ok(Some(id))
                    },
                    move |s, id| {
                        if let Some(id) = id {
                            s.item_saved(bid, id)?;
                        }
                        Ok(id)
                    },
                )
                .await?;
            out.tools = true;
            let Some(id) = id else {
                return Ok(());
            };
            out.current_head = Some(id);
            if hard.is_cancelled() {
                return Ok(());
            }
            let parent = crate::delegation::current()?;
            let delegated = parent.narrow(
                crate::delegation::ActorKind::Codemode {
                    branch_id: Some(bid),
                    run_id: Some(llm_call_id.to_string()),
                },
                &self.cluster.local.ceiling.allowed_provide,
                None,
            )?;
            let call_ctx = crate::codemode::Call {
                bid,
                id,
                call,
                delegation: std::sync::Arc::new(delegated),
            };
            if name == "codemode_wait" {
                out.deferred_waits.push((call_ctx, args));
                return Ok(());
            }
            let app = self.clone();
            let hard = hard.clone();
            out.tasks
                .spawn(async move { tools::execute(app, call_ctx, &name, &args, hard).await });
            return Ok(());
        }
        let kind = if kind == "message" && item["role"] == "assistant" {
            out.answer |= has_answer(&item);
            "assistant_message"
        } else {
            if matches!(
                kind.as_str(),
                "user_message"
                    | "withdrawal"
                    | "assistant_message"
                    | "function_call_output"
                    | "codemode_event"
                    | "external_event"
            ) {
                return Err(Error::internal("unexpected reserved output item type"));
            }
            kind.as_str()
        }
        .to_owned();
        let expected_head = out.current_head;
        let (id, next_head) = self
            .db
            .write_for_run(
                bid,
                run_gen,
                move |conn| {
                    let (id, next_head) =
                        append_output(conn, bid, &kind, &item, llm_call_id, expected_head)?;
                    Ok((id, next_head))
                },
                move |s, (id, next_head)| {
                    s.item_saved(bid, id)?;
                    Ok((id, next_head))
                },
            )
            .await?;
        let _ = id;
        out.current_head = next_head;
        Ok(())
    }
}

pub(crate) fn append_output(
    tx: &mut crate::store::DbTx<'_>,
    bid: BranchId,
    kind: &str,
    item: &serde_json::Value,
    run: crate::id::RunId,
    head: Option<MessageId>,
) -> Result<(MessageId, Option<MessageId>)> {
    if kind != "assistant_message" && kind != "assistant" {
        return crate::store::add_context_item_at(tx, bid, kind, item, run, Some(head));
    }
    let mut batch = crate::resources::ReferenceBatch::new(64, 8 * 1024 * 1024);
    if let Some(text) = item["content"].as_str() {
        batch.scan(tx, text)?;
    }
    if let Some(parts) = item["content"].as_array() {
        for text in parts.iter().filter_map(|part| part["text"].as_str()) {
            batch.scan(tx, text)?;
        }
    }
    let mut observed = Vec::new();
    for id in batch.take_ids() {
        match batch.render(tx, id) {
            Ok((_, observation)) => observed.push(observation),
            Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => (),
            Err(e) => return Err(e),
        }
    }
    let id = crate::graph::append_message(tx, bid, head, "assistant", item, &observed, Some(run))?;
    Ok((id, Some(id)))
}
