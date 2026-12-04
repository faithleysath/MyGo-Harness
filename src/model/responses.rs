use super::{
    Failure, INSTRUCTIONS, Input, Protocol, Turn, fatal, has_answer, is_transient_upstream_error,
    transient, upstream_error,
};
use crate::{Error, Result, calls::Report, id::SessionId, store::Db, tools};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

pub(super) async fn body(
    db: Db,
    sid: SessionId,
    input: &Input,
    origin: Instant,
    stats: Arc<crate::media::RequestBodyStats>,
) -> Result<crate::media::BuiltBody> {
    static STATIC_TOOLS_AND_DEV: OnceLock<Vec<u8>> = OnceLock::new();
    let tools_and_dev = STATIC_TOOLS_AND_DEV.get_or_init(|| {
        let tools = serde_json::to_string(&tools::strict_definitions())
            .expect("serialize strict tool definitions");
        let dev = json!({"role":"developer","content":[{"type":"input_text","text":INSTRUCTIONS}]})
            .to_string();
        format!(
            r#","tools":{tools},"stream":true,"store":false,"include":["reasoning.encrypted_content"],"input":[{dev}"#
        )
        .into_bytes()
    });
    let mut prefix = Vec::with_capacity(tools_and_dev.len() + 192);
    prefix.extend_from_slice(b"{\"model\":");
    serde_json::to_writer(&mut prefix, &input.model)
        .map_err(|e| Error::internal(format!("encode model name: {e}")))?;
    prefix.extend_from_slice(b",\"prompt_cache_key\":");
    serde_json::to_writer(&mut prefix, &sid.to_string())
        .map_err(|e| Error::internal(format!("encode prompt_cache_key: {e}")))?;
    if let Some(e) = &input.effort {
        prefix.extend_from_slice(b",\"reasoning\":{\"effort\":");
        serde_json::to_writer(&mut prefix, e)
            .map_err(|err| Error::internal(format!("encode effort: {err}")))?;
        prefix.push(b'}');
    }
    prefix.extend_from_slice(tools_and_dev);
    crate::media::messages_input(
        db,
        crate::media::WireRequest {
            sid,
            end: input.end,
            head: input.head,
            prefix,
            protocol: Protocol::OpenaiResponses,
            provider_id: input.provider_id,
            model_key: input.model.clone(),
            cache_ttl: None,
            prev_cache_end: None,
            origin,
            stats,
        },
    )
    .await
}
#[derive(Deserialize)]
struct Frame {
    #[serde(rename = "type")]
    kind: String,
    item: Option<Value>,
    output_index: Option<u32>,
    delta: Option<String>,
    message: Option<String>,
    code: Option<Value>,
    error: Option<Value>,
    response: Option<ResponseMetadata>,
}

// Responses terminal events may repeat the whole model output. Deserialize only billing metadata.
#[derive(Deserialize)]
struct ResponseMetadata {
    id: Option<String>,
    usage: Option<Value>,
    error: Option<Value>,
    incomplete_details: Option<Value>,
}
impl Frame {
    fn observe(&mut self, report: &mut Report) {
        if let Some(r) = &mut self.response {
            if let Some(id) = r.id.take() {
                report.response_id = Some(id);
            }
            if let Some(usage) = r.usage.take() {
                report.usage = Some(usage);
            }
        }
    }
}

impl Turn<'_> {
    pub(super) async fn responses_frame(
        &mut self,
        data: &str,
    ) -> std::result::Result<bool, Failure> {
        if data.trim_end() == "[DONE]" {
            return Err(transient("missing response.completed"));
        }
        let mut frame: Frame = serde_json::from_str(data).map_err(|e| {
            fatal(format!(
                "invalid model event at line {}, column {}",
                e.line(),
                e.column()
            ))
        })?;
        frame.observe(&mut self.out.report);
        match frame.kind.as_str() {
            "response.completed" => {
                self.batcher.flush();
                if let Some((idx, item)) = self.pending_answer.take() {
                    self.save(idx, item, true).await?;
                }
                return Ok(true);
            }
            "response.failed" | "response.incomplete" | "error" => {
                self.batcher.flush();
                let incomplete_reason = frame
                    .response
                    .as_ref()
                    .and_then(|r| r.incomplete_details.as_ref())
                    .and_then(|d| d.get("reason"))
                    .and_then(Value::as_str);
                if frame.kind == "response.incomplete"
                    && incomplete_reason == Some("max_output_tokens")
                    && (!self.in_progress_tools.is_empty() || self.out.tools)
                {
                    self.flush_pending_answer().await?;
                    let pending = std::mem::take(&mut self.in_progress_tools);
                    for (idx, (call_id, name, partial_args)) in pending {
                        let args = super::truncated_tool_args(&partial_args);
                        let item = json!({
                            "type": "function_call",
                            "call_id": call_id,
                            "name": name,
                            "arguments": args
                        });
                        self.save_truncated_tool(idx, item).await?;
                    }
                    return Ok(true);
                }
                let err_obj = frame
                    .response
                    .as_ref()
                    .and_then(|r| r.error.as_ref())
                    .or(frame.error.as_ref());
                let detail = err_obj
                    .and_then(|e| e.get("message").and_then(Value::as_str).or_else(|| e.as_str()))
                    .or(frame.message.as_deref())
                    .or(incomplete_reason)
                    .unwrap_or("model request unsuccessful");
                let is_transient = frame.kind != "response.incomplete"
                    && (err_obj.is_some_and(is_transient_upstream_error)
                        || frame.code.as_ref().is_some_and(|code| {
                            is_transient_upstream_error(&json!({"code": code}))
                        }));
                return Err(upstream_error(
                    &frame.kind,
                    detail,
                    self.input.api_key.as_deref(),
                    is_transient,
                ));
            }
            "response.output_item.added" => {
                self.batcher.flush();
                self.flush_pending_answer().await?;
                if let Some(item) = frame.item {
                    let idx = frame.output_index.unwrap_or(0);
                    let kind = item["type"].as_str().unwrap_or("message").to_owned();
                    let name = item["name"].as_str().map(str::to_owned);
                    let call_id_str = item["call_id"].as_str().map(str::to_owned);
                    if kind == "function_call" {
                        let cid = call_id_str
                            .clone()
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| format!("trunc_{idx}"));
                        let tool_name = name
                            .clone()
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| "codemode".to_owned());
                        self.in_progress_tools
                            .insert(idx, (cid, tool_name, String::new()));
                    }
                    self.app.streams.item_started(
                        self.sid,
                        self.input.call_id,
                        idx,
                        kind,
                        name,
                        call_id_str,
                    );
                }
            }
            "response.output_text.delta" | "response.refusal.delta" => {
                if let Some(delta) = frame.delta.as_deref() {
                    self.batcher
                        .push(frame.output_index.unwrap_or(0), "text", delta);
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                if let Some(delta) = frame.delta.as_deref() {
                    self.batcher
                        .push(frame.output_index.unwrap_or(0), "reasoning", delta);
                }
            }
            "response.function_call_arguments.delta" => {
                if let Some(delta) = frame.delta.as_deref() {
                    let idx = frame.output_index.unwrap_or(0);
                    if let Some((_, _, partial)) = self.in_progress_tools.get_mut(&idx)
                        && partial.len() < 1024
                    {
                        let take = (1024 - partial.len()).min(delta.len());
                        partial.push_str(&delta[..delta.floor_char_boundary(take)]);
                    }
                    self.batcher.push(idx, "arguments", delta);
                }
            }
            "response.output_item.done" => {
                self.batcher.flush();
                self.flush_pending_answer().await?;
                let idx = frame.output_index.unwrap_or(0);
                self.in_progress_tools.remove(&idx);
                let item = frame.item.ok_or_else(|| fatal("missing output item"))?;
                if !self.out.tools && has_answer(&item) {
                    self.pending_answer = Some((idx, item));
                } else {
                    self.save(idx, item, false).await?;
                }
            }
            _ => (),
        }
        Ok(false)
    }
}
