use crate::{
    DeltaSink, Error, INSTRUCTIONS, ItemStart, Report, Result, StreamError, fatal, input::Settings,
    is_transient_upstream_error, transient, upstream_error,
};
use mygo_foundation::id::EntryId;
use mygo_foundation::strict_definitions;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::OnceLock;

pub(super) fn prefix(bid: EntryId, input: &Settings) -> Result<Vec<u8>> {
    static STATIC_TOOLS_AND_DEV: OnceLock<Vec<u8>> = OnceLock::new();
    static STATIC_TOOLS_PREFIX: OnceLock<Vec<u8>> = OnceLock::new();
    let use_default_sys = input.system_prompt == INSTRUCTIONS;
    let tools_and_dev: std::borrow::Cow<'_, [u8]> = if use_default_sys {
        std::borrow::Cow::Borrowed(STATIC_TOOLS_AND_DEV.get_or_init(|| {
            let tools = serde_json::to_string(&strict_definitions())
                .expect("serialize strict tool definitions");
            let dev = json!({"role":"developer","content":[{"type":"input_text","text":INSTRUCTIONS}]})
                .to_string();
            format!(
                r#","tools":{tools},"stream":true,"store":false,"include":["reasoning.encrypted_content"],"input":[{dev}"#
            )
            .into_bytes()
        }))
    } else {
        let base = STATIC_TOOLS_PREFIX.get_or_init(|| {
            let tools = serde_json::to_string(&strict_definitions())
                .expect("serialize strict tool definitions");
            format!(
                r#","tools":{tools},"stream":true,"store":false,"include":["reasoning.encrypted_content"],"input":["#
            )
            .into_bytes()
        });
        let mut buf = Vec::with_capacity(base.len() + input.system_prompt.len() + 96);
        buf.extend_from_slice(base);
        let dev = json!({"role":"developer","content":[{"type":"input_text","text":input.system_prompt}]});
        serde_json::to_writer(&mut buf, &dev)
            .map_err(|e| Error::internal(format!("encode developer prompt: {e}")))?;
        std::borrow::Cow::Owned(buf)
    };
    let mut prefix = Vec::with_capacity(tools_and_dev.len() + 192);
    prefix.extend_from_slice(b"{\"model\":");
    serde_json::to_writer(&mut prefix, &input.model)
        .map_err(|e| Error::internal(format!("encode model name: {e}")))?;
    prefix.extend_from_slice(b",\"prompt_cache_key\":");
    serde_json::to_writer(&mut prefix, &bid.to_string())
        .map_err(|e| Error::internal(format!("encode prompt_cache_key: {e}")))?;
    if let Some(e) = &input.effort {
        prefix.extend_from_slice(b",\"reasoning\":{\"effort\":");
        serde_json::to_writer(&mut prefix, e)
            .map_err(|err| Error::internal(format!("encode effort: {err}")))?;
        prefix.push(b'}');
    }
    prefix.extend_from_slice(&tools_and_dev);
    Ok(prefix)
}
#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(rename = "type", borrow)]
    kind: std::borrow::Cow<'a, str>,
    item: Option<Value>,
    output_index: Option<u32>,
    #[serde(default, borrow, deserialize_with = "borrow_delta")]
    delta: Option<std::borrow::Cow<'a, str>>,
    message: Option<String>,
    code: Option<Value>,
    error: Option<Value>,
    usage: Option<Value>,
    response: Option<ResponseMetadata>,
}

// Responses terminal events may repeat the whole model output. Deserialize only usage metadata.
#[derive(Deserialize)]
struct ResponseMetadata {
    id: Option<String>,
    usage: Option<Value>,
    error: Option<Value>,
    incomplete_details: Option<Value>,
}
fn borrow_delta<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<std::borrow::Cow<'de, str>>, D::Error> {
    #[derive(Deserialize)]
    struct Text<'a>(#[serde(borrow)] std::borrow::Cow<'a, str>);
    Ok(Option::<Text>::deserialize(d)?.map(|v| v.0))
}
impl Frame<'_> {
    fn observe(&mut self, report: &mut Report) {
        if let Some(id) = self.response.as_mut().and_then(|r| r.id.take()) {
            report.response_id = Some(id);
        }
        let nested = |e: &mut Value| {
            e.get_mut("usage")
                .filter(|v| v.is_object())
                .map(Value::take)
        };
        let usage = self
            .response
            .as_mut()
            .and_then(|r| r.usage.take())
            .filter(Value::is_object)
            .or_else(|| self.usage.take().filter(Value::is_object))
            .or_else(|| self.response.as_mut()?.error.as_mut().and_then(nested))
            .or_else(|| self.error.as_mut().and_then(nested));
        if let Some(usage) = usage {
            report.usage = Some(usage);
        }
    }
}

#[derive(Default)]
pub struct Decoder {
    in_progress_tools: std::collections::BTreeMap<u32, (String, String, String)>,
}

pub enum Event {
    Continue,
    Added(Option<ItemStart>),
    Done { index: u32, item: Option<Value> },
    Completed,
    Truncated,
}

impl Decoder {
    pub fn truncated_tools(&mut self) -> impl Iterator<Item = (u32, Value)> + use<> {
        std::mem::take(&mut self.in_progress_tools).into_iter().map(
            |(idx, (call_id, name, partial_args))| {
                let args = super::truncated_tool_args(&partial_args);
                (
                    idx,
                    json!({"type":"function_call","call_id":call_id,"name":name,"arguments":args}),
                )
            },
        )
    }

    pub fn frame(
        &mut self,
        data: &str,
        single_line: bool,
        sink: &mut dyn DeltaSink,
        report: &mut Report,
        key: Option<&str>,
        has_tools: bool,
    ) -> std::result::Result<Event, StreamError> {
        if data.trim_end() == "[DONE]" {
            return Err(transient("missing response.completed"));
        }
        let mut frame: Frame = serde_json::from_str(data).map_err(|e| {
            // Preserve the error coordinates of the original newline-terminated SSE payload.
            let e = if single_line && e.is_eof() {
                serde_json::from_str::<Frame>(&format!("{data}\n"))
                    .err()
                    .unwrap_or(e)
            } else {
                e
            };
            fatal(format!(
                "invalid model event at line {}, column {}",
                e.line(),
                e.column()
            ))
        })?;
        frame.observe(report);
        match frame.kind.as_ref() {
            "response.completed" => {
                sink.flush();
                return Ok(Event::Completed);
            }
            "response.failed" | "response.incomplete" | "error" => {
                sink.flush();
                let incomplete_reason = frame
                    .response
                    .as_ref()
                    .and_then(|r| r.incomplete_details.as_ref())
                    .and_then(|d| d.get("reason"))
                    .and_then(Value::as_str);
                if frame.kind == "response.incomplete"
                    && incomplete_reason == Some("max_output_tokens")
                    && (!self.in_progress_tools.is_empty() || has_tools)
                {
                    return Ok(Event::Truncated);
                }
                let err_obj = frame
                    .response
                    .as_ref()
                    .and_then(|r| r.error.as_ref())
                    .or(frame.error.as_ref());
                let detail = err_obj
                    .and_then(|e| {
                        e.get("message")
                            .and_then(Value::as_str)
                            .or_else(|| e.as_str())
                    })
                    .or(frame.message.as_deref())
                    .or(incomplete_reason)
                    .unwrap_or("model request unsuccessful");
                let is_transient = frame.kind != "response.incomplete"
                    && (err_obj.is_some_and(is_transient_upstream_error)
                        || frame.code.as_ref().is_some_and(|code| {
                            is_transient_upstream_error(&json!({"code": code}))
                        }));
                return Err(upstream_error(&frame.kind, detail, key, is_transient));
            }
            "response.output_item.added" => {
                sink.flush();
                let index = frame.output_index.unwrap_or(0);
                let start = frame.item.map(|item| ItemStart {
                    index,
                    kind: item["type"].as_str().unwrap_or("message").to_owned(),
                    name: item["name"].as_str().map(str::to_owned),
                    call_id: item["call_id"].as_str().map(str::to_owned),
                });
                if let Some(item) = &start
                    && item.kind == "function_call"
                {
                    let call_id = item
                        .call_id
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("trunc_{index}"));
                    let name = item
                        .name
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("codemode")
                        .to_owned();
                    self.in_progress_tools
                        .insert(index, (call_id, name, String::new()));
                }
                return Ok(Event::Added(start));
            }
            "response.output_text.delta" | "response.refusal.delta" => {
                if let Some(delta) = frame.delta.as_deref() {
                    sink.push(frame.output_index.unwrap_or(0), "text", delta);
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                if let Some(delta) = frame.delta.as_deref() {
                    sink.push(frame.output_index.unwrap_or(0), "reasoning", delta);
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
                    sink.push(idx, "arguments", delta);
                }
            }
            "response.output_item.done" => {
                sink.flush();
                let index = frame.output_index.unwrap_or(0);
                self.in_progress_tools.remove(&index);
                return Ok(Event::Done {
                    index,
                    item: frame.item,
                });
            }
            _ => (),
        }
        Ok(Event::Continue)
    }
}
