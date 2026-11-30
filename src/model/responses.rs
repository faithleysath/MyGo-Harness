use super::{FRAME_LIMIT, Failure, INSTRUCTIONS, Input, Turn, fatal, has_answer, upstream_error};
use crate::{Error, Result, calls::Report, id::SessionId, store::Db, tools};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::OnceLock;

pub(super) async fn body(db: Db, sid: SessionId, input: &Input) -> Result<reqwest::Body> {
    static STATIC_TOOLS_AND_DEV: OnceLock<Vec<u8>> = OnceLock::new();
    let tools_and_dev = STATIC_TOOLS_AND_DEV.get_or_init(|| {
        let tools =
            serde_json::to_string(&tools::definitions()).expect("serialize tool definitions");
        let dev = json!({"role":"developer","content":[{"type":"input_text","text":INSTRUCTIONS}]})
            .to_string();
        format!(r#","tools":{tools},"stream":true,"store":false,"input":[{dev}"#).into_bytes()
    });
    let mut prefix = Vec::with_capacity(tools_and_dev.len() + 128);
    prefix.extend_from_slice(b"{\"model\":");
    serde_json::to_writer(&mut prefix, &input.model)
        .map_err(|e| Error::internal(format!("encode model name: {e}")))?;
    if let Some(e) = &input.effort {
        prefix.extend_from_slice(b",\"reasoning\":{\"effort\":");
        serde_json::to_writer(&mut prefix, e)
            .map_err(|err| Error::internal(format!("encode effort: {err}")))?;
        prefix.push(b'}');
    }
    prefix.extend_from_slice(tools_and_dev);
    crate::media::model_input(db, sid, input.end, input.head, prefix).await
}
#[derive(Deserialize)]
struct Frame {
    #[serde(rename = "type")]
    kind: String,
    item: Option<Value>,
    output_index: Option<u32>,
    delta: Option<String>,
    message: Option<String>,
    response: Option<ResponseMetadata>,
}

// Responses terminal events may repeat the whole model output. Deserialize only billing metadata.
#[derive(Deserialize)]
struct ResponseMetadata {
    id: Option<String>,
    usage: Option<Value>,
    error: Option<Value>,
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

// Fragmented or multiline events use the regular parser.
fn completed_in_buffer(buffer: &[u8]) -> Option<Frame> {
    let mut lines = buffer.split_inclusive(|&byte| byte == b'\n');
    let mut line = lines.next()?;
    if line.starts_with(b"event:") {
        if line.len() - 1 > FRAME_LIMIT || std::str::from_utf8(line).is_err() {
            return None;
        }
        line = lines.next()?;
    }
    let data = line.strip_prefix(b"data:")?;
    if !matches!(lines.next(), Some(b"\n" | b"\r\n")) || line.len() - 1 > FRAME_LIMIT {
        return None;
    }
    serde_json::from_slice::<Frame>(data)
        .ok()
        .filter(|f| f.kind == "response.completed")
}

impl Turn<'_> {
    pub(super) async fn responses_frame(
        &mut self,
        data: &str,
        buffer: &[u8],
    ) -> std::result::Result<bool, Failure> {
        if data.trim_end() == "[DONE]" {
            return Err(Failure::Transient("missing response.completed".into()));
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
                return Ok(true);
            }
            "response.failed" | "response.incomplete" | "error" => {
                self.batcher.flush();
                let detail = frame
                    .response
                    .as_ref()
                    .and_then(|r| r.error.as_ref())
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .or(frame.message.as_deref())
                    .unwrap_or("model request unsuccessful");
                return Err(upstream_error(
                    &frame.kind,
                    detail,
                    self.input.api_key.as_deref(),
                    false,
                ));
            }
            "response.output_item.added" => {
                self.batcher.flush();
                if let Some(item) = frame.item {
                    let idx = frame.output_index.unwrap_or(0);
                    let kind = item["type"].as_str().unwrap_or("message").to_owned();
                    let name = item["name"].as_str().map(str::to_owned);
                    let call_id_str = item["call_id"].as_str().map(str::to_owned);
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
                    self.batcher
                        .push(frame.output_index.unwrap_or(0), "arguments", delta);
                }
            }
            "response.output_item.done" => {
                self.batcher.flush();
                let idx = frame.output_index.unwrap_or(0);
                let item = frame.item.ok_or_else(|| fatal("missing output item"))?;
                if !self.out.tools
                    && has_answer(&item)
                    && let Some(mut terminal) = completed_in_buffer(buffer)
                {
                    terminal.observe(&mut self.out.report);
                    self.save(idx, item, true).await?;
                    return Ok(true);
                }
                self.save(idx, item, false).await?;
            }
            _ => (),
        }
        Ok(false)
    }
}
