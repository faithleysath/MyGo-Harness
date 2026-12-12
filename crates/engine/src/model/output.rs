use super::{DeltaBatcher, Input, Output, Protocol, has_answer};
use crate::{Engine, Error, Result, tools};
use mygo_types::id::{BranchId, MessageId};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub(super) struct Turn<'a> {
    pub(super) engine: &'a std::sync::Arc<Engine>,
    pub(super) bid: BranchId,
    pub(super) input: &'a Input,
    pub(super) out: &'a mut Output,
    pub(super) hard: &'a CancellationToken,
    pub(super) run_gen: u64,
    pub(super) batcher: DeltaBatcher<'a>,
    pub(super) pending_answer: Option<(u32, Value)>,
    pub(super) responses: mygo_model::responses::Decoder,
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
            self.accept(item).await?;
            self.engine
                .streams
                .finish_item(self.bid, self.input.call_id, index);
        }
        Ok(())
    }

    pub(super) async fn save_truncated_tool(&mut self, index: u32, item: Value) -> Result<()> {
        self.record_tool(item, true).await?;
        self.engine
            .streams
            .finish_item(self.bid, self.input.call_id, index);
        Ok(())
    }

    async fn record_tool(&mut self, item: Value, truncated: bool) -> Result<Option<MessageId>> {
        let created = self
            .engine
            .db()
            .record_tool_call(
                self.bid,
                self.run_gen,
                self.input.call_id,
                self.out.current_head,
                item,
                truncated,
            )
            .await?;
        self.out.tools = true;
        if let Some(id) = created {
            self.out.current_head = Some(id);
        }
        Ok(created)
    }

    async fn accept(&mut self, mut item: Value) -> Result<()> {
        let bid = self.bid;
        let llm_call_id = self.input.call_id;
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
            obj.insert(
                "provider_id".into(),
                Value::String(self.input.provider_id.to_string()),
            );
            obj.insert("model_key".into(), Value::String(self.input.model.clone()));
        }
        if kind == "function_call" {
            let call = item["call_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::internal("missing call_id"))?
                .to_owned();
            let name = item["name"].as_str().unwrap_or_default().to_owned();
            let args = item["arguments"].as_str().unwrap_or_default().to_owned();
            let Some(id) = self.record_tool(item, false).await? else {
                return Ok(());
            };
            if self.hard.is_cancelled() {
                return Ok(());
            }
            let parent = crate::delegation::current()?;
            let delegated = parent.narrow(
                mygo_trust::delegation::ActorKind::Codemode {
                    branch_id: Some(bid),
                    run_id: Some(llm_call_id.to_string()),
                },
                &self.engine.capabilities().local.ceiling.allowed_provide,
                None,
            )?;
            let call_ctx = mygo_state::store::tasks::Call {
                bid,
                id,
                call,
                delegation: std::sync::Arc::new(delegated),
            };
            if name == "codemode_wait" {
                self.out.deferred_waits.push((call_ctx, args));
                return Ok(());
            }
            let engine = self.engine.clone();
            let hard = self.hard.clone();
            self.out
                .tasks
                .spawn(async move { tools::execute(engine, call_ctx, &name, &args, hard).await });
            return Ok(());
        }
        let kind = if kind == "message" && item["role"] == "assistant" {
            self.out.answer |= has_answer(&item);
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
        self.out.current_head = self
            .engine
            .db()
            .save_run_output(
                bid,
                self.run_gen,
                llm_call_id,
                self.out.current_head,
                kind,
                item,
            )
            .await?;
        Ok(())
    }
}
