use mygo_types::id::{BranchId, MessageId, ProviderId};
use serde_json::Value;

use crate::{Error, Result};
use mygo_tools::limits::TOOL_RESULT_TEXT_BYTES;

pub(crate) fn replay_message<'a>(
    kind: &'a str,
    payload: &'a Value,
) -> Result<(&'a str, &'a Value)> {
    if kind != "merge_import" {
        return Ok((kind, payload));
    }
    let kind = payload["kind"]
        .as_str()
        .filter(|s| !matches!(*s, "merge_import"))
        .ok_or_else(|| Error::bad("invalid imported message kind"))?;
    let body = payload
        .get("payload")
        .ok_or_else(|| Error::bad("missing imported message payload"))?;
    Ok((kind, body))
}

fn named(p: &Value, field: &str) -> bool {
    p[field]
        .as_str()
        .is_some_and(|s| !s.trim().is_empty() && s.len() <= 4096 && !s.contains('\0'))
}

fn message_id(p: &Value, field: &str) -> bool {
    p[field]
        .as_str()
        .is_some_and(|s| s.parse::<MessageId>().is_ok())
}

fn text_part(part: &Value) -> bool {
    match part["type"].as_str() {
        Some("text" | "input_text" | "output_text" | "reasoning_text" | "summary_text") => {
            part["text"].is_string()
        }
        Some("refusal") => part["refusal"].is_string(),
        _ => false,
    }
}

fn parts(value: &Value, allow_media: bool, allow_empty: bool) -> bool {
    if let Some(s) = value.as_str() {
        return allow_empty || !s.trim().is_empty();
    }
    let Some(parts) = value.as_array() else {
        return false;
    };
    (allow_empty || !parts.is_empty())
        && parts.len() <= 1024
        && parts.iter().all(|part| {
            text_part(part)
                || allow_media
                    && matches!(
                        part["type"].as_str(),
                        Some("image" | "video" | "audio" | "file")
                    )
                    && (part["blob_hash"].is_string()
                        || part["source"].is_object()
                        || part["entry_id"].is_string()
                        || part["vfs_path"].is_string()
                        || part["upload_id"].is_string())
        })
}

const MAX_RECEIPT_HEADER_BYTES: usize = 8 * 1024;

fn tool_result_text(output: &Value, receipt: bool) -> Result<()> {
    let text = |part: &Value| -> usize {
        part["text"].as_str().map_or(0, str::len) + part["refusal"].as_str().map_or(0, str::len)
    };
    let parts = output.as_array().map(Vec::as_slice).unwrap_or_default();
    let bytes = output
        .as_str()
        .map_or_else(|| parts.iter().map(text).sum(), str::len);
    if bytes <= TOOL_RESULT_TEXT_BYTES {
        return Ok(());
    }
    if receipt {
        // Only internal pack_output creates this status block. Count all ordinary result text,
        // including JSON printed by the script, against the same public limit.
        let header = parts
            .first()
            .and_then(|part| part["text"].as_str())
            .filter(|s| {
                s.len() <= MAX_RECEIPT_HEADER_BYTES
                    && serde_json::from_str::<Value>(s).is_ok_and(|v| v["status"].is_string())
            });
        let notice = parts
            .last()
            .and_then(|part| part["text"].as_str())
            .filter(|s| {
                matches!(
                    s.strip_prefix("[harness notice] "),
                    Some(super::loop_guard::LOOP_REMINDER_3 | super::loop_guard::LOOP_REMINDER_5)
                )
            });
        if bytes - header.map_or(0, str::len) - notice.map_or(0, str::len) <= TOOL_RESULT_TEXT_BYTES
        {
            return Ok(());
        }
    }
    Err(Error::bad(
        "inline tool result text exceeds 256 KiB; put the full output in a source-backed file part",
    ))
}

pub(crate) fn validate_message(kind: &str, p: &Value) -> Result<()> {
    validate(kind, p, false)
}

pub(crate) fn validate_prepared_message(kind: &str, p: &Value) -> Result<()> {
    validate(kind, p, true)
}

fn validate(kind: &str, p: &Value, receipt: bool) -> Result<()> {
    if !p.is_object() {
        return Err(Error::bad("message payload must be an object"));
    }
    let field = if kind == "tool_result" {
        "output"
    } else {
        "content"
    };
    if let Some(parts) = p[field].as_array() {
        if parts.len() > 1024 {
            return Err(Error::bad("too many message parts"));
        }
        if !receipt
            && parts.iter().any(|part| {
                matches!(
                    part["type"].as_str(),
                    Some("image" | "audio" | "video" | "file")
                ) && part.get("blob_hash").is_some()
                    && ["source", "upload_id", "entry_id", "vfs_path"]
                        .iter()
                        .all(|key| part.get(*key).is_none())
            })
        {
            return Err(Error::forbidden(
                "a digest does not grant access to a media source",
            ));
        }
    }
    let valid = match kind {
        "user" => p["role"].as_str() == Some("user") && parts(&p["content"], true, false),
        "assistant" => p["role"].as_str() == Some("assistant") && parts(&p["content"], false, true),
        "reasoning" => {
            let tagged = match p["protocol"].as_str() {
                Some("openai-chat") => p["summary"].is_array(),
                Some("anthropic-messages") => {
                    p["redacted_data"].as_str().is_some_and(|v| !v.is_empty())
                        || (p["signature"].as_str().is_some_and(|v| !v.is_empty())
                            && p["summary"].is_array())
                }
                Some("openai-responses") => p["summary"].is_array(),
                _ => false,
            };
            tagged
                && p["provider_id"]
                    .as_str()
                    .is_some_and(|s| s.parse::<ProviderId>().is_ok())
                && named(p, "model_key")
                && p["type"].as_str() == Some("reasoning")
                && ["summary", "content"]
                    .iter()
                    .all(|key| p[*key].is_null() || parts(&p[*key], false, true))
                && ["encrypted_content", "redacted_data", "signature"]
                    .iter()
                    .all(|key| p[*key].is_null() || p[*key].is_string())
        }
        "tool_call" => {
            p["type"].as_str() == Some("function_call")
                && named(p, "call_id")
                && named(p, "name")
                && p["arguments"].as_str().is_some_and(|s| {
                    serde_json::from_str::<&serde_json::value::RawValue>(s)
                        .is_ok_and(|raw| raw.get().starts_with('{'))
                })
        }
        "tool_result" => {
            tool_result_text(&p["output"], receipt)?;
            let envelope = p.as_object().is_some_and(|o| {
                o.keys().all(|k| {
                    matches!(
                        k.as_str(),
                        "type"
                            | "call_id"
                            | "output"
                            | "call_message_id"
                            | "background"
                            | "origin_node_id"
                    )
                })
            });
            let text_parts = p["output"].as_array().is_none_or(|a| {
                a.iter()
                    .all(|part| !text_part(part) || part.as_object().is_some_and(|o| o.len() == 2))
            });
            envelope
                && text_parts
                && p.get("origin_node_id")
                    .is_none_or(|id| id.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 128))
                && p["type"].as_str() == Some("function_call_output")
                && named(p, "call_id")
                && parts(&p["output"], true, true)
                && p.get("call_message_id")
                    .is_none_or(|_| message_id(p, "call_message_id"))
                && p.get("background").is_none_or(Value::is_boolean)
        }
        "external_event" => {
            let source = if p.get("task_id").is_some() {
                p["task_id"]
                    .as_str()
                    .is_some_and(|s| MessageId::from_task_id(s).is_ok())
                    && matches!(
                        p["event"].as_str(),
                        Some("message" | "lease_warning" | "completed")
                    )
                    && p["sequence"].as_u64().is_some_and(|n| n > 0)
            } else {
                named(p, "source") && named(p, "event_type")
            };
            source && p["notify"].is_boolean() && parts(&p["content"], true, true)
        }
        "context_delta" => parts(&p["content"], true, false),
        "merge_import" => {
            if !message_id(p, "source_head")
                || !message_id(p, "source_message_id")
                || p["source_branch_id"]
                    .as_str()
                    .is_none_or(|id| id.parse::<BranchId>().is_err())
            {
                return Err(Error::bad("invalid import provenance"));
            }
            let (inner, body) = replay_message(kind, p)?;
            return validate(inner, body, receipt);
        }
        _ => return Err(Error::bad("unsupported message kind")),
    };
    if valid {
        Ok(())
    } else {
        Err(Error::bad(format!("invalid {kind} message payload")))
    }
}
