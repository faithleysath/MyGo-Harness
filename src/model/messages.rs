use crate::media::at_part;
use serde_json::{Value, value::RawValue};
use std::borrow::Cow;

use super::{
    parts::{can_send_inline_media, file_placeholder},
    parts::{parts, text},
    wire::{MediaInputs, Page},
};
use crate::{
    Error, Result,
    id::{ProviderId, RunId},
    model::Protocol,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Open {
    Closed,
    UserBlocks,
    AssistantBlocks,
    ChatReasoning,
    ChatText,
    ChatTools,
}

#[derive(Clone)]
pub(super) struct Messages {
    protocol: Protocol,
    open: Open,
    emitted: bool,
    assistant_call: Option<RunId>,
    chat_text: bool,
}

pub(super) fn event_label(payload: &Value) -> Result<String> {
    Ok(format!(
        "Codemode {} event from {} (sequence {}).",
        field(payload, "event")?,
        field(payload, "task_id")?,
        payload["sequence"]
            .as_i64()
            .ok_or_else(|| Error::internal("missing event sequence"))?
    ))
}

pub(super) fn external_event_label(payload: &Value) -> Result<String> {
    let source = field(payload, "source")?;
    let event_type = field(payload, "event_type")?;
    if let Some(group) = payload
        .get("group_key")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        Ok(format!(
            "External event [source={source}, type={event_type}, group={group}]."
        ))
    } else {
        Ok(format!(
            "External event [source={source}, type={event_type}]."
        ))
    }
}

pub(super) fn checkpoint_text(payload: &Value) -> Result<String> {
    let summary = payload
        .get("summary")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::bad("missing summary in checkpoint node"))?;
    Ok(format!("[Compaction Checkpoint]\n{summary}"))
}

pub(super) fn wire_call_id<'a>(protocol: Protocol, raw: &'a str) -> Cow<'a, str> {
    let valid = match protocol {
        Protocol::AnthropicMessages => {
            !raw.is_empty()
                && raw.len() <= 64
                && raw
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        }
        Protocol::OpenaiResponses | Protocol::OpenaiChat => {
            !raw.is_empty()
                && raw.len() <= 64
                && raw
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && !b.is_ascii_whitespace())
        }
    };
    if valid {
        return Cow::Borrowed(raw);
    }
    let hex = blake3::hash(raw.as_bytes()).to_hex();
    let prefix = match protocol {
        Protocol::AnthropicMessages => "toolu_",
        Protocol::OpenaiResponses | Protocol::OpenaiChat => "call_",
    };
    Cow::Owned(format!("{prefix}{}", &hex[..32]))
}

fn field<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| Error::bad(format!("missing {key} in model history")))
}

pub(super) fn mark_cache_suffix(cache_ttl: Option<&str>) -> &'static [u8] {
    if cache_ttl == Some("1h") {
        br#","cache_control":{"type":"ephemeral","ttl":"1h"}}"#
    } else {
        br#","cache_control":{"type":"ephemeral"}}"#
    }
}

fn mark_ephemeral_cache(page: &mut Page, before: usize, cache_ttl: Option<&str>) {
    if page.json.len() > before && page.json.last() == Some(&b'}') {
        if page.defer_cache_marks {
            page.cache_marks.push(page.json.len() - 1);
        } else {
            let suffix = mark_cache_suffix(cache_ttl);
            page.json.pop();
            page.json.extend_from_slice(suffix);
            page.last_mark_suffix_len = suffix.len();
        }
    }
}

impl Page {
    pub(super) fn join_text(&mut self, content: &[Value], separator: &[u8]) -> Result<()> {
        for (i, part) in content.iter().enumerate() {
            if i > 0 {
                self.json.extend_from_slice(separator);
            }
            self.fragment(
                text(part)
                    .ok_or_else(|| at_part(i, Error::bad("expected text in model history")))?,
            )?;
        }
        Ok(())
    }

    fn content_array(
        &mut self,
        inputs: &MediaInputs,
        protocol: Protocol,
        modalities: &Value,
        content: &[Value],
        label: Option<&str>,
    ) -> Result<()> {
        self.json.push(b'[');
        if let Some(label) = label {
            self.text_block(label)?;
        }
        for (i, part) in content.iter().enumerate() {
            if i > 0 || label.is_some() {
                self.json.push(b',');
            }
            self.part(inputs, protocol, modalities, part)
                .map_err(|err| at_part(i, err))?;
        }
        self.json.push(b']');
        Ok(())
    }
}

impl Messages {
    pub(super) fn new(protocol: Protocol) -> Self {
        Self {
            protocol,
            open: Open::Closed,
            emitted: matches!(protocol, Protocol::OpenaiChat),
            assistant_call: None,
            chat_text: false,
        }
    }

    fn end_field(&self, page: &mut Page) {
        match self.open {
            Open::ChatReasoning | Open::ChatText => page.json.push(b'"'),
            Open::UserBlocks | Open::AssistantBlocks | Open::ChatTools => page.json.push(b']'),
            Open::Closed => (),
        }
    }

    pub(super) fn close(&mut self, page: &mut Page) {
        if self.open != Open::Closed {
            self.end_field(page);
            if self.open == Open::ChatReasoning && !self.chat_text {
                page.json.extend_from_slice(br#","content":"""#);
            }
            page.json.push(b'}');
            self.open = Open::Closed;
            self.chat_text = false;
        }
    }

    fn block(&mut self, page: &mut Page, role: Open) {
        if self.open == role {
            page.json.push(b',');
            return;
        }
        self.close(page);
        if self.emitted {
            page.json.push(b',');
        }
        self.emitted = true;
        page.json.extend_from_slice(match role {
            Open::UserBlocks => br#"{"role":"user","content":["#,
            Open::AssistantBlocks => br#"{"role":"assistant","content":["#,
            _ => unreachable!(),
        });
        self.open = role;
    }

    fn chat_field(&mut self, page: &mut Page, call: Option<RunId>, next: Open) {
        if self.assistant_call != call
            || self.open == Open::ChatTools && next != Open::ChatTools
            || self.chat_text && self.open != Open::ChatText && next == Open::ChatText
        {
            self.close(page);
        }
        if self.open == next {
            if next == Open::ChatTools {
                page.json.push(b',');
            }
            return;
        }
        if self.open == Open::Closed {
            page.json.extend_from_slice(br#",{"role":"assistant""#);
        }
        self.end_field(page);
        page.json.extend_from_slice(match next {
            Open::ChatReasoning => br#", "reasoning_content":""#,
            Open::ChatText => br#", "content":""#,
            Open::ChatTools => br#", "tool_calls":["#,
            _ => unreachable!(),
        });
        self.open = next;
        self.chat_text |= next == Open::ChatText;
        self.assistant_call = call;
    }

    fn user(
        &mut self,
        page: &mut Page,
        inputs: &MediaInputs,
        modalities: &Value,
        content: &[Value],
        label: Option<&str>,
    ) -> Result<()> {
        if matches!(self.protocol, Protocol::OpenaiChat) {
            self.close(page);
            page.json
                .extend_from_slice(br#",{"role":"user","content":"#);
            if content.iter().all(|part| text(part).is_some()) {
                page.json.push(b'"');
                if let Some(label) = label {
                    page.fragment(label)?;
                    if !content.is_empty() {
                        page.json.extend_from_slice(br#"\n"#);
                    }
                }
                page.join_text(content, br#"\n"#)?;
                page.json.push(b'"');
            } else {
                page.content_array(inputs, self.protocol, modalities, content, label)?;
            }
            page.json.push(b'}');
        } else {
            if let Some(label) = label {
                self.block(page, Open::UserBlocks);
                page.text_block(label)?;
            }
            for (i, part) in content.iter().enumerate() {
                self.block(page, Open::UserBlocks);
                page.part(inputs, self.protocol, modalities, part)
                    .map_err(|e| at_part(i, e))?;
            }
        }
        Ok(())
    }

    pub(super) fn append_ephemeral_text(&mut self, page: &mut Page, text: &str) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        if matches!(self.protocol, Protocol::OpenaiChat) {
            self.close(page);
            page.json
                .extend_from_slice(br#",{"role":"user","content":"#);
            page.value(text)?;
            page.json.push(b'}');
        } else {
            self.block(page, Open::UserBlocks);
            page.text_block(text)?;
        }
        Ok(())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "message materializer takes page, captured media inputs, modalities, item metadata, and cache controls explicitly"
    )]
    pub(super) fn item(
        &mut self,
        page: &mut Page,
        inputs: &MediaInputs,
        modalities: &Value,
        kind: &str,
        payload: &Value,
        call: Option<RunId>,
        mark_cache: bool,
        cache_ttl: Option<&str>,
        provider_id: ProviderId,
        model_key: &str,
    ) -> Result<()> {
        let chat = matches!(self.protocol, Protocol::OpenaiChat);
        match kind {
            "user" | "codemode_event" | "external_event" => {
                let label = match kind {
                    "codemode_event" => Some(event_label(payload)?),
                    "external_event" => Some(external_event_label(payload)?),
                    _ => None,
                };
                let before = page.json.len();
                self.user(
                    page,
                    inputs,
                    modalities,
                    parts(&payload["content"])?,
                    label.as_deref(),
                )?;
                if mark_cache && !chat {
                    mark_ephemeral_cache(page, before, cache_ttl);
                }
            }
            "context_delta" => {
                let before = page.json.len();
                self.user(page, inputs, modalities, parts(&payload["content"])?, None)?;
                if mark_cache && !chat {
                    mark_ephemeral_cache(page, before, cache_ttl);
                }
            }
            "checkpoint" => {
                let text = checkpoint_text(payload)?;
                let content = [serde_json::json!({ "type": "text", "text": text })];
                let before = page.json.len();
                self.user(page, inputs, modalities, &content, None)?;
                if mark_cache && !chat {
                    mark_ephemeral_cache(page, before, cache_ttl);
                }
            }
            "assistant" => {
                let content = parts(&payload["content"])?;
                if chat {
                    self.chat_field(page, call, Open::ChatText);
                    page.join_text(content, br#"\n"#)?;
                } else {
                    let before = page.json.len();
                    for (i, part) in content.iter().enumerate() {
                        self.block(page, Open::AssistantBlocks);
                        page.text_block(text(part).ok_or_else(|| {
                            at_part(i, Error::bad("expected assistant text or refusal"))
                        })?)?;
                    }
                    if mark_cache {
                        mark_ephemeral_cache(page, before, cache_ttl);
                    }
                }
            }
            "reasoning" if chat && payload["protocol"] == "openai-chat" => {
                self.chat_field(page, call, Open::ChatReasoning);
                page.join_text(parts(&payload["summary"])?, b"")?;
            }
            "reasoning"
                if !chat
                    && super::wire::reasoning_replayable(
                        Protocol::AnthropicMessages,
                        provider_id,
                        model_key,
                        payload,
                    ) =>
            {
                self.block(page, Open::AssistantBlocks);
                if let Some(data) = payload["redacted_data"].as_str() {
                    page.json
                        .extend_from_slice(br#"{"type":"redacted_thinking","data":"#);
                    page.value(data)?;
                } else {
                    let signature = payload["signature"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            Error::bad(
                                "cannot replay an Anthropic thinking block without its signature",
                            )
                        })?;
                    page.json
                        .extend_from_slice(br#"{"type":"thinking","thinking":""#);
                    page.join_text(parts(&payload["summary"])?, b"")?;
                    page.json.extend_from_slice(br#"","signature":"#);
                    page.value(signature)?;
                }
                page.json.push(b'}');
            }
            "reasoning" => (),
            "tool_call" => {
                let id = wire_call_id(self.protocol, field(payload, "call_id")?);
                let name = field(payload, "name")?;
                let args = field(payload, "arguments")?;
                if chat {
                    self.chat_field(page, call, Open::ChatTools);
                    page.json.extend_from_slice(br#"{"type":"function","id":"#);
                    page.value(id.as_ref())?;
                    page.json.extend_from_slice(br#", "function":{"name":"#);
                    page.value(name)?;
                    page.json.extend_from_slice(br#", "arguments":"#);
                    page.value(args)?;
                    page.json.extend_from_slice(b"}}");
                } else {
                    let args = serde_json::from_str::<&RawValue>(args)
                        .ok()
                        .filter(|v| v.get().starts_with('{'))
                        .ok_or_else(|| {
                            Error::bad("cannot replay tool_use: arguments must be a JSON object")
                        })?;
                    self.block(page, Open::AssistantBlocks);
                    page.json.extend_from_slice(br#"{"type":"tool_use","id":"#);
                    page.value(id.as_ref())?;
                    page.json.extend_from_slice(br#", "name":"#);
                    page.value(name)?;
                    page.json.extend_from_slice(br#", "input":"#);
                    page.json.extend_from_slice(args.get().as_bytes());
                    page.json.push(b'}');
                }
            }
            _ => {
                return Err(Error::bad(format!(
                    "cannot replay history item {kind} into this model protocol"
                )));
            }
        }
        Ok(())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "tool result encoder requires page, captured media inputs, modalities, payload, replay mode, and cache controls"
    )]
    pub(super) fn result(
        &mut self,
        page: &mut Page,
        inputs: &MediaInputs,
        modalities: &Value,
        payload: &Value,
        replay_media: bool,
        mark_cache: bool,
        cache_ttl: Option<&str>,
    ) -> Result<bool> {
        let id = wire_call_id(self.protocol, field(payload, "call_id")?);
        let output = &payload["output"];
        let content = parts(output)?;
        if matches!(self.protocol, Protocol::OpenaiChat) {
            if replay_media {
                let mut opened = false;
                for (i, part) in content.iter().enumerate() {
                    if text(part).is_some() {
                        continue;
                    }
                    let input = inputs.resolve(part).map_err(|e| at_part(i, e))?;
                    let kind = part["type"].as_str().unwrap_or("");
                    if !input.available
                        || !can_send_inline_media(
                            self.protocol,
                            modalities,
                            kind,
                            &input.reference.mime_type,
                        )
                    {
                        continue;
                    }
                    if !opened {
                        self.close(page);
                        page.json
                            .extend_from_slice(br#",{"role":"user","content":["#);
                        page.text_block(&format!("Media returned by tool call {id}:"))?;
                        opened = true;
                    }
                    page.json.push(b',');
                    page.part(inputs, self.protocol, modalities, part)
                        .map_err(|e| at_part(i, e))?;
                }
                if opened {
                    page.json.extend_from_slice(b"]}");
                }
                return Ok(false);
            }
            self.close(page);
            page.json
                .extend_from_slice(br#",{"role":"tool","tool_call_id":"#);
            page.value(id.as_ref())?;
            page.json.extend_from_slice(br#", "content":""#);
            let mut has_inline_media = false;
            for (i, part) in content.iter().enumerate() {
                if i > 0 {
                    page.json.extend_from_slice(br#"\n"#);
                }
                if let Some(s) = text(part) {
                    page.fragment(s)?;
                } else {
                    let pkind = part["type"].as_str().unwrap_or("");
                    let input = inputs.resolve(part).map_err(|e| at_part(i, e))?;
                    if input.available
                        && can_send_inline_media(
                            self.protocol,
                            modalities,
                            pkind,
                            &input.reference.mime_type,
                        )
                    {
                        has_inline_media = true;
                        page.fragment("[Media in the following message for this tool call.]")?;
                    } else {
                        page.fragment(&file_placeholder(
                            &input.reference,
                            input.vfs_path.as_deref(),
                        ))?;
                    }
                }
            }
            page.json.extend_from_slice(br#""}"#);
            return Ok(has_inline_media);
        }
        self.block(page, Open::UserBlocks);
        let before = page.json.len();
        page.json
            .extend_from_slice(br#"{"type":"tool_result","tool_use_id":"#);
        page.value(id.as_ref())?;
        page.json.extend_from_slice(br#", "content":"#);
        if let Some(s) = output.as_str() {
            page.value(s)?;
        } else {
            page.content_array(inputs, self.protocol, modalities, content, None)?;
        }
        page.json.push(b'}');
        if mark_cache {
            mark_ephemeral_cache(page, before, cache_ttl);
        }
        Ok(false)
    }
}
