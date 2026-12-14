//! Chat and Messages send deltas without a final copy of each output item.
//! Keep bounded drafts until the protocol confirms the turn, so a truncated
//! tool call can never run. Responses supplies complete items itself.
use super::{Protocol, Report, StreamError, fatal, upstream_error};
use serde_json::{Value, json};
use std::collections::BTreeMap;

type Result<T> = std::result::Result<T, StreamError>;

pub struct ItemStart {
    pub index: u32,
    pub kind: String,
    pub name: Option<String>,
    pub call_id: Option<String>,
}

pub trait DeltaSink {
    fn flush(&mut self);
    fn item_started(&mut self, item: ItemStart);
    fn push(&mut self, index: u32, field: &'static str, delta: &str);
}

pub struct Decoder {
    state: State,
    drafts: Drafts,
}

enum State {
    Chat(Chat),
    Messages(Messages),
}

#[derive(Default)]
struct Drafts {
    blocks: Vec<Block>,
    bytes: usize,
}

struct Block {
    kind: Kind,
    content: String,
}

enum Kind {
    Text,
    Refusal,
    Thinking { signature: String },
    Redacted,
    Tool { id: String, name: String },
}

impl Kind {
    fn delta_field(&self) -> Option<&'static str> {
        match self {
            Self::Text | Self::Refusal => Some("text"),
            Self::Thinking { .. } => Some("reasoning"),
            Self::Tool { .. } => Some("arguments"),
            Self::Redacted => None,
        }
    }
}

impl Drafts {
    fn charge(&mut self, len: usize) -> Result<()> {
        self.bytes += len;
        if self.bytes > super::FRAME_LIMIT {
            return Err(fatal("accumulated model output exceeds size limit"));
        }
        Ok(())
    }

    fn start(&mut self, kind: Kind, sink: &mut dyn DeltaSink) -> Result<usize> {
        let index = self.blocks.len();
        if index >= 1024 {
            return Err(fatal("too many model output blocks"));
        }
        let (tag, name, id) = match &kind {
            Kind::Text | Kind::Refusal => ("message", None, None),
            Kind::Thinking { .. } | Kind::Redacted => ("reasoning", None, None),
            Kind::Tool { id, name } => {
                self.charge(id.len() + name.len())?;
                ("function_call", Some(name.clone()), Some(id.clone()))
            }
        };
        sink.flush();
        sink.item_started(ItemStart {
            index: index as u32,
            kind: tag.into(),
            name,
            call_id: id,
        });
        self.blocks.push(Block {
            kind,
            content: String::new(),
        });
        Ok(index)
    }

    fn append(&mut self, index: usize, text: &str, sink: &mut dyn DeltaSink) -> Result<()> {
        self.charge(text.len())?;
        let block = &mut self.blocks[index];
        block.content.push_str(text);
        if let Some(field) = block.kind.delta_field() {
            sink.push(index as u32, field, text);
        }
        Ok(())
    }
}

impl Block {
    fn into_item(self, protocol: Protocol, index: usize, truncated: bool) -> Result<Option<Value>> {
        let mut item = match self.kind {
            Kind::Text | Kind::Refusal => {
                let (kind, field) = if matches!(self.kind, Kind::Refusal) {
                    ("refusal", "refusal")
                } else {
                    ("output_text", "text")
                };
                let mut item =
                    json!({"type":"message","role":"assistant","content":[{"type":kind}]});
                item["content"][0][field] = self.content.into();
                item["protocol"] = protocol.as_str().into();
                return Ok(Some(item));
            }
            Kind::Tool { mut id, mut name } => {
                if !truncated && (id.is_empty() || name.is_empty()) {
                    return Err(fatal("incomplete tool call ID or name"));
                }
                if id.is_empty() {
                    id = format!("trunc_{index}");
                }
                if name.is_empty() {
                    name.push_str("codemode");
                }
                let arguments = if truncated {
                    let valid_obj =
                        serde_json::from_str::<Value>(&self.content).is_ok_and(|v| v.is_object());
                    if valid_obj {
                        self.content
                    } else {
                        super::truncated_tool_args(&self.content)
                    }
                } else {
                    if protocol == Protocol::AnthropicMessages
                        && !serde_json::from_str::<&serde_json::value::RawValue>(&self.content)
                            .is_ok_and(|raw| raw.get().starts_with('{'))
                    {
                        return Err(fatal("Anthropic tool input must be a JSON object"));
                    }
                    self.content
                };
                let mut item = json!({"type":"function_call","call_id":id,"name":name});
                item["arguments"] = arguments.into();
                return Ok(Some(item));
            }
            Kind::Thinking { signature } => {
                if protocol == Protocol::AnthropicMessages && signature.is_empty() {
                    if truncated {
                        // A truncated turn can end before Anthropic delivers thinking signature.
                        return Ok(None);
                    }
                    return Err(fatal("missing Anthropic thinking signature"));
                }
                let mut item = json!({"type":"reasoning","summary":[{"type":"summary_text"}]});
                item["summary"][0]["text"] = self.content.into();
                if !signature.is_empty() {
                    item["signature"] = signature.into();
                }
                item
            }
            Kind::Redacted => {
                let mut item = json!({"type":"reasoning","summary":[]});
                item["redacted_data"] = self.content.into();
                item
            }
        };
        item["protocol"] = protocol.as_str().into();
        Ok(Some(item))
    }
}

// A one-choice delta is the common Chat shape. Unsupported value types, escapes or
// mixed tool/usage/terminal frames fall through before changing decoder state.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatChunk<'a> {
    #[serde(borrow)]
    id: Option<&'a str>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    error: Option<()>,
    usage: Option<()>,
    #[serde(rename = "object")]
    _object: Option<&'a str>,
    #[serde(rename = "model")]
    _model: Option<&'a str>,
    #[serde(rename = "created")]
    _created: Option<i64>,
    #[serde(rename = "system_fingerprint")]
    _fingerprint: Option<&'a str>,
    #[serde(rename = "service_tier")]
    _tier: Option<&'a str>,
    choices: [ChatChoice<'a>; 1],
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatChoice<'a> {
    index: Option<u64>,
    finish_reason: Option<()>,
    #[serde(rename = "logprobs")]
    _logprobs: Option<()>,
    #[serde(borrow)]
    delta: ChatDelta<'a>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatDelta<'a> {
    content: Option<&'a str>,
    refusal: Option<&'a str>,
    reasoning_content: Option<&'a str>,
    reasoning: Option<&'a str>,
    #[serde(rename = "role")]
    _role: Option<&'a str>,
    #[serde(borrow)]
    tool_calls: Option<[ToolDelta<'a>; 1]>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolDelta<'a> {
    index: u64,
    id: Option<&'a str>,
    #[serde(rename = "type")]
    _kind: Option<&'a str>,
    #[serde(borrow)]
    function: ToolFunction<'a>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolFunction<'a> {
    name: Option<&'a str>,
    arguments: Option<&'a str>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageChunk<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    index: usize,
    error: Option<()>,
    #[serde(borrow)]
    delta: MessageDelta<'a>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageDelta<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    text: Option<&'a str>,
    thinking: Option<&'a str>,
    partial_json: Option<&'a str>,
    signature: Option<&'a str>,
}

impl Decoder {
    pub fn new(protocol: Protocol) -> Option<Self> {
        let state = match protocol {
            Protocol::OpenaiResponses => return None,
            Protocol::OpenaiChat => State::Chat(Chat::default()),
            Protocol::AnthropicMessages => State::Messages(Messages::default()),
        };
        Some(Self {
            state,
            drafts: Drafts::default(),
        })
    }

    pub fn take_items(&mut self) -> Result<(Vec<(usize, Value)>, bool)> {
        let (protocol, truncated, limit_error) = match &self.state {
            State::Chat(chat) => (
                Protocol::OpenaiChat,
                chat.truncated,
                "chat completion reached its token limit",
            ),
            State::Messages(messages) => (
                Protocol::AnthropicMessages,
                messages.truncated,
                "Anthropic response reached max_tokens limit",
            ),
        };
        let blocks = &self.drafts.blocks;
        if truncated
            && !blocks
                .iter()
                .any(|block| matches!(block.kind, Kind::Tool { .. }))
        {
            return Err(fatal(limit_error));
        }
        if !blocks
            .iter()
            .any(|block| matches!(block.kind, Kind::Text | Kind::Refusal | Kind::Tool { .. }))
        {
            return Err(fatal("model completed without an answer or tool call"));
        }
        let mut items = std::mem::take(&mut self.drafts.blocks)
            .into_iter()
            .enumerate()
            .map(|(i, b)| b.into_item(protocol, i, truncated))
            .collect::<Result<Vec<_>>>()?;
        // A Chat choice is one assistant message. Persist reasoning, text and tools
        // in replay order even when the upstream interleaves their first deltas.
        // Keep the original draft index so the corresponding UI item is cleared.
        let ordered: Vec<_> = match &self.state {
            State::Chat(chat) => [chat.thinking, chat.text, chat.refusal]
                .into_iter()
                .flatten()
                .chain(chat.tools.values().copied())
                .filter_map(|index| items[index].take().map(|val| (index, val)))
                .collect(),
            State::Messages(_) => items
                .into_iter()
                .enumerate()
                .filter_map(|(i, opt)| opt.map(|val| (i, val)))
                .collect(),
        };
        // Validate the whole batch before the caller can start any tools.
        let mut seen = std::collections::HashSet::new();
        for (_, item) in &ordered {
            if item["type"] == "function_call" {
                let id = item["call_id"].as_str().unwrap_or("");
                if id.is_empty() || !seen.insert(id) {
                    return Err(fatal(
                        "model emitted duplicate or empty tool call_id in the same turn",
                    ));
                }
            }
        }
        Ok((ordered, truncated))
    }

    pub fn frame(
        &mut self,
        data: &str,
        sink: &mut dyn DeltaSink,
        report: &mut Report,
        key: Option<&str>,
    ) -> Result<bool> {
        if data == "[DONE]" {
            return match &self.state {
                State::Chat(chat) => match chat.finish {
                    Some(Ok(())) => Ok(true),
                    Some(Err(reason)) => Err(fatal(reason)),
                    None => Err(super::transient("missing chat finish_reason")),
                },
                _ => Err(super::transient("incomplete model stream")),
            };
        }
        match &mut self.state {
            State::Chat(chat) if chat.finish.is_none() => {
                if let Ok(chunk) = serde_json::from_str::<ChatChunk>(data) {
                    let [choice] = chunk.choices;
                    if chunk.kind != Some("error")
                        && chunk.error.is_none()
                        && chunk.usage.is_none()
                        && choice.index.unwrap_or(0) == 0
                        && choice.finish_reason.is_none()
                    {
                        if report.response_id.is_none() {
                            report.response_id = chunk.id.map(str::to_owned);
                        }
                        let d = choice.delta;
                        chat.fragments(
                            d.reasoning_content,
                            d.reasoning,
                            d.content,
                            d.refusal,
                            &mut self.drafts,
                            sink,
                        )?;
                        if let Some([tool]) = d.tool_calls {
                            chat.tool_delta(
                                tool.index,
                                tool.id.unwrap_or_default(),
                                tool.function.name.unwrap_or_default(),
                                tool.function.arguments,
                                &mut self.drafts,
                                sink,
                            )?;
                        }
                        return Ok(false);
                    }
                }
            }
            State::Messages(messages) => {
                if let Ok(chunk) = serde_json::from_str::<MessageChunk>(data)
                    && chunk.kind == "content_block_delta"
                    && chunk.error.is_none()
                    && messages.active == Some(chunk.index)
                {
                    messages.delta(chunk.index, chunk.delta, &mut self.drafts, sink)?;
                    return Ok(false);
                }
            }
            _ => (),
        }
        let mut event: Value =
            serde_json::from_str(data).map_err(|_| fatal("invalid model event JSON"))?;
        if !event["error"].is_null() || event["type"] == "error" {
            report.observe_error(&mut event);
            let error = &event["error"];
            let transient = super::is_transient_upstream_error(error);
            return Err(upstream_error(
                "model stream error",
                error["message"]
                    .as_str()
                    .or_else(|| error.as_str())
                    .unwrap_or("upstream request unsuccessful"),
                key,
                transient,
            ));
        }
        match &mut self.state {
            State::Chat(chat) => {
                chat.frame(&mut event, &mut self.drafts, sink, report)?;
                Ok(false)
            }
            State::Messages(messages) => {
                // Incremental usage objects merge into the raw report; bound their combined size.
                if event["type"] == "message_delta" && event["usage"].is_object() {
                    self.drafts.charge(data.len())?;
                }
                messages.frame(&mut event, &mut self.drafts, sink, report)
            }
        }
    }
}

#[derive(Default)]
struct Chat {
    text: Option<usize>,
    refusal: Option<usize>,
    thinking: Option<usize>,
    tools: BTreeMap<u64, usize>,
    // A final usage-only chunk may follow a length or content-filter stop.
    finish: Option<std::result::Result<(), &'static str>>,
    truncated: bool,
}

impl Chat {
    fn tool_delta(
        &mut self,
        wire_index: u64,
        id_fragment: &str,
        name_fragment: &str,
        args: Option<&str>,
        drafts: &mut Drafts,
        sink: &mut dyn DeltaSink,
    ) -> Result<()> {
        let slot = match self.tools.entry(wire_index) {
            std::collections::btree_map::Entry::Vacant(slot) => *slot.insert(drafts.start(
                Kind::Tool {
                    id: id_fragment.into(),
                    name: name_fragment.into(),
                },
                sink,
            )?),
            std::collections::btree_map::Entry::Occupied(slot) => {
                let index = *slot.get();
                drafts.charge(id_fragment.len() + name_fragment.len())?;
                let Kind::Tool { id, name } = &mut drafts.blocks[index].kind else {
                    unreachable!()
                };
                id.push_str(id_fragment);
                name.push_str(name_fragment);
                index
            }
        };
        if let Some(args) = args {
            drafts.append(slot, args, sink)?;
        }
        Ok(())
    }

    fn fragments(
        &mut self,
        reasoning_content: Option<&str>,
        reasoning: Option<&str>,
        text: Option<&str>,
        refusal: Option<&str>,
        drafts: &mut Drafts,
        sink: &mut dyn DeltaSink,
    ) -> Result<()> {
        for (slot, fragment, kind) in [
            (
                &mut self.thinking,
                reasoning_content.filter(|s| !s.is_empty()).or(reasoning),
                Kind::Thinking {
                    signature: String::new(),
                },
            ),
            (&mut self.text, text, Kind::Text),
            (&mut self.refusal, refusal, Kind::Refusal),
        ] {
            if let Some(fragment) = fragment.filter(|s| !s.is_empty()) {
                let index = match *slot {
                    Some(i) => i,
                    None => *slot.insert(drafts.start(kind, sink)?),
                };
                drafts.append(index, fragment, sink)?;
            }
        }
        Ok(())
    }
    fn frame(
        &mut self,
        event: &mut Value,
        drafts: &mut Drafts,
        sink: &mut dyn DeltaSink,
        report: &mut Report,
    ) -> Result<()> {
        if report.response_id.is_none() {
            report.response_id = event["id"].as_str().map(str::to_owned);
        }
        if event["usage"].is_object() {
            report.usage = Some(event["usage"].take());
        }
        let choices = event["choices"]
            .as_array()
            .ok_or_else(|| fatal("missing chat choices"))?;
        // Usage-only chunks have no choices. We request a single completion.
        let Some(choice) = choices
            .iter()
            .find(|c| c["index"].as_u64().unwrap_or(0) == 0)
        else {
            return Ok(());
        };
        let delta = &choice["delta"];
        let has_delta_content = delta["content"].as_str().is_some_and(|s| !s.is_empty())
            || delta["refusal"].as_str().is_some_and(|s| !s.is_empty())
            || delta["reasoning_content"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
            || delta["reasoning"].as_str().is_some_and(|s| !s.is_empty())
            || delta["tool_calls"]
                .as_array()
                .is_some_and(|arr| !arr.is_empty());
        if self.finish.is_some() {
            if has_delta_content {
                return Err(fatal("chat delta after finish_reason"));
            }
            return Ok(());
        }
        self.fragments(
            delta["reasoning_content"].as_str(),
            delta["reasoning"].as_str(),
            delta["content"].as_str(),
            delta["refusal"].as_str(),
            drafts,
            sink,
        )?;
        for call in delta["tool_calls"].as_array().into_iter().flatten() {
            let wire_index = call["index"]
                .as_u64()
                .ok_or_else(|| fatal("missing chat tool_call index"))?;
            let id_fragment = call["id"].as_str().unwrap_or_default();
            let name_fragment = call["function"]["name"].as_str().unwrap_or_default();
            self.tool_delta(
                wire_index,
                id_fragment,
                name_fragment,
                call["function"]["arguments"].as_str(),
                drafts,
                sink,
            )?;
        }
        self.finish = choice["finish_reason"].as_str().map(|reason| match reason {
            "stop" | "tool_calls" => Ok(()),
            "length" => {
                self.truncated = true;
                Ok(())
            }
            "content_filter" => Err("chat completion stopped by content filter"),
            _ => Err("unsupported chat finish_reason"),
        });
        Ok(())
    }
}

#[derive(Default)]
struct Messages {
    started: bool,
    active: Option<usize>,
    finished: bool,
    truncated: bool,
}

impl Messages {
    fn start_block(
        &mut self,
        b: &Value,
        drafts: &mut Drafts,
        sink: &mut dyn DeltaSink,
    ) -> Result<()> {
        let (kind, initial) = match b["type"].as_str() {
            Some("text") => (Kind::Text, b["text"].as_str()),
            Some("thinking") => {
                let sig = b["signature"].as_str().unwrap_or_default();
                drafts.charge(sig.len())?;
                (
                    Kind::Thinking {
                        signature: sig.into(),
                    },
                    b["thinking"].as_str(),
                )
            }
            Some("redacted_thinking") => (Kind::Redacted, b["data"].as_str()),
            Some("tool_use") => (
                Kind::Tool {
                    id: b["id"].as_str().unwrap_or_default().into(),
                    name: b["name"].as_str().unwrap_or_default().into(),
                },
                None,
            ),
            _ => return Err(fatal("unsupported Anthropic content block")),
        };
        let slot = drafts.start(kind, sink)?;
        self.active = Some(slot);
        if let Some(s) = initial {
            drafts.append(slot, s, sink)?;
        }
        if b["input"].as_object().is_some_and(|o| !o.is_empty()) {
            drafts.append(slot, &b["input"].to_string(), sink)?;
        }
        Ok(())
    }

    fn delta(
        &self,
        slot: usize,
        delta: MessageDelta<'_>,
        drafts: &mut Drafts,
        sink: &mut dyn DeltaSink,
    ) -> Result<()> {
        let text = match (&drafts.blocks[slot].kind, delta.kind) {
            (Kind::Text, "text_delta") => delta.text,
            (Kind::Thinking { .. }, "thinking_delta") => delta.thinking,
            (Kind::Tool { .. }, "input_json_delta") => delta.partial_json,
            (Kind::Thinking { .. }, "signature_delta") => {
                let sig = delta
                    .signature
                    .ok_or_else(|| fatal("missing thinking signature delta"))?;
                drafts.charge(sig.len())?;
                if let Kind::Thinking { signature } = &mut drafts.blocks[slot].kind {
                    signature.push_str(sig);
                }
                return Ok(());
            }
            _ => return Err(fatal("unexpected Anthropic content delta")),
        };
        let text = text.ok_or_else(|| fatal("missing Anthropic delta value"))?;
        drafts.append(slot, text, sink)
    }

    fn frame(
        &mut self,
        event: &mut Value,
        drafts: &mut Drafts,
        sink: &mut dyn DeltaSink,
        report: &mut Report,
    ) -> Result<bool> {
        let index = event["index"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok());
        match event["type"].as_str() {
            Some("ping") => (),
            Some("message_start") if !self.started => {
                self.started = true;
                report.response_id = event["message"]["id"].as_str().map(str::to_owned);
                if event["message"]["usage"].is_object() {
                    report.usage = Some(event["message"]["usage"].take());
                }
            }
            Some("content_block_start")
                if self.started
                    && !self.finished
                    && self.active.is_none()
                    && index == Some(drafts.blocks.len()) =>
            {
                self.start_block(&event["content_block"], drafts, sink)?;
            }
            Some("content_block_delta") if self.active.is_some() && self.active == index => {
                let d = &event["delta"];
                self.delta(
                    self.active.unwrap(),
                    MessageDelta {
                        kind: d["type"].as_str().unwrap_or_default(),
                        text: d["text"].as_str(),
                        thinking: d["thinking"].as_str(),
                        signature: d["signature"].as_str(),
                        partial_json: d["partial_json"].as_str(),
                    },
                    drafts,
                    sink,
                )?;
            }
            Some("content_block_stop") if self.active.is_some() && self.active == index => {
                let slot = self.active.take().unwrap();
                if matches!(drafts.blocks[slot].kind, Kind::Tool { .. })
                    && drafts.blocks[slot].content.is_empty()
                {
                    drafts.append(slot, "{}", sink)?;
                }
                sink.flush();
            }
            Some("message_delta") if self.started && self.active.is_none() => {
                if let Value::Object(usage) = event["usage"].take() {
                    let saved = report.usage.get_or_insert_with(|| json!({}));
                    saved.as_object_mut().unwrap().extend(usage);
                }
                match event["delta"]["stop_reason"].as_str() {
                    None => (),
                    Some("end_turn" | "stop_sequence" | "tool_use" | "refusal") => {
                        self.finished = true
                    }
                    Some("max_tokens") => {
                        self.finished = true;
                        self.truncated = true;
                    }
                    Some("model_context_window_exceeded") => {
                        return Err(fatal("Anthropic model context window exceeded"));
                    }
                    Some(_) => return Err(fatal("unsupported Anthropic stop_reason")),
                }
            }
            Some("message_stop") if self.finished && self.active.is_none() => return Ok(true),
            Some(
                "message_start"
                | "content_block_start"
                | "content_block_delta"
                | "content_block_stop"
                | "message_delta"
                | "message_stop",
            )
            | None => return Err(fatal("unexpected Anthropic event sequence")),
            Some(_) => (), // Ignore future informational event types.
        }
        Ok(false)
    }
}
