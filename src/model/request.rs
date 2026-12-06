use std::sync::OnceLock;

use serde_json::{Value, json};

use super::{INSTRUCTIONS, Input, Protocol};
use crate::{Error, Result, id::SessionId, media, store::Db, tools};

fn tools_prefix(protocol: Protocol) -> &'static [u8] {
    static CHAT_TOOLS: OnceLock<Vec<u8>> = OnceLock::new();
    static ANTHROPIC_TOOLS: OnceLock<Vec<u8>> = OnceLock::new();
    let cache = match protocol {
        Protocol::OpenaiChat => &CHAT_TOOLS,
        Protocol::AnthropicMessages => &ANTHROPIC_TOOLS,
        Protocol::OpenaiResponses => unreachable!(),
    };
    cache.get_or_init(|| {
        let definitions = tools::definitions();
        let tools: Vec<Value> = definitions
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| match protocol {
                Protocol::OpenaiChat => json!({"type":"function","function":{
                    "name":tool["name"], "description":tool["description"],
                    "parameters":tool["parameters"], "strict":tool["strict"]
                }}),
                Protocol::AnthropicMessages => json!({"name":tool["name"],
                    "description":tool["description"], "input_schema":tool["parameters"]
                }),
                Protocol::OpenaiResponses => unreachable!(),
            })
            .collect();
        let mut bytes = br#","stream":true,"tools":"#.to_vec();
        serde_json::to_writer(&mut bytes, &tools).unwrap();
        bytes
    })
}

fn append_system_fields(
    bytes: &mut Vec<u8>,
    protocol: Protocol,
    cache_ttl: Option<&str>,
    system_prompt: &str,
) {
    bytes.extend_from_slice(tools_prefix(protocol));
    if matches!(protocol, Protocol::OpenaiChat) {
        bytes.extend_from_slice(br#","stream_options":{"include_usage":true},"messages":["#);
        let system = json!({"role":"system","content":system_prompt});
        serde_json::to_writer(bytes, &system).unwrap();
    } else {
        let is_1h = cache_ttl == Some("1h");
        bytes.extend_from_slice(br#","system":"#);
        let cc = if is_1h {
            json!({"type":"ephemeral","ttl":"1h"})
        } else {
            json!({"type":"ephemeral"})
        };
        let system = json!([{"type":"text","text":system_prompt,"cache_control":cc}]);
        serde_json::to_writer(&mut *bytes, &system).unwrap();
        bytes.extend_from_slice(br#","messages":["#);
    }
}

// Only the model and effort vary between calls. Cache the instructions and tool schemas
// in wire format so a retry or a long-running tool loop need not reserialize them.
fn static_fields(protocol: Protocol, cache_ttl: Option<&str>) -> &'static [u8] {
    static CHAT: OnceLock<Vec<u8>> = OnceLock::new();
    static MESSAGES_5M: OnceLock<Vec<u8>> = OnceLock::new();
    static MESSAGES_1H: OnceLock<Vec<u8>> = OnceLock::new();
    let is_1h = protocol == Protocol::AnthropicMessages && cache_ttl == Some("1h");
    let cache = match protocol {
        Protocol::OpenaiChat => &CHAT,
        Protocol::AnthropicMessages if is_1h => &MESSAGES_1H,
        Protocol::AnthropicMessages => &MESSAGES_5M,
        Protocol::OpenaiResponses => unreachable!(),
    };
    cache.get_or_init(|| {
        let mut bytes = Vec::new();
        append_system_fields(&mut bytes, protocol, cache_ttl, INSTRUCTIONS);
        bytes
    })
}

// Official Claude IDs gained adaptive thinking in 4.6. Handle direct IDs as well
// as router/gateway prefixes (e.g. `anthropic/claude-opus-4.6`,
// `us.anthropic.claude-opus-4-6-v1:0`) and version-first aliases (`claude-4-6-opus`).
fn adaptive_thinking(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    let Some((_, rest)) = lower.rsplit_once("claude-") else {
        return false;
    };
    let tokens: Vec<&str> = rest
        .split(['-', '.', '_', ':', '/'])
        .filter(|s| !s.is_empty())
        .collect();
    let is_family = |s: &str| matches!(s, "opus" | "sonnet" | "haiku" | "fable" | "mythos");
    match tokens.as_slice() {
        [family, "preview", ..] if *family == "mythos" => true,
        [family, major, rest @ ..] if is_family(family) => {
            let Some(major) = major.parse::<u8>().ok() else {
                return false;
            };
            let minor = rest
                .first()
                .and_then(|n| n.parse::<u8>().ok())
                .unwrap_or(0);
            (major, minor) >= (4, 6)
        }
        [major, minor, family, ..] if is_family(family) => {
            let (Ok(major), Ok(minor)) = (major.parse::<u8>(), minor.parse::<u8>()) else {
                return false;
            };
            (major, minor) >= (4, 6)
        }
        _ => false,
    }
}

pub(super) fn thinking_budget(effort: &str) -> Option<u32> {
    match effort {
        "none" => Some(0),
        "low" => Some(1024),
        "medium" => Some(4096),
        "high" => Some(8192),
        _ => None,
    }
}

pub(super) async fn body(
    db: Db,
    sid: SessionId,
    input: &Input,
    origin: std::time::Instant,
    stats: std::sync::Arc<media::RequestBodyStats>,
) -> Result<media::BuiltBody> {
    let protocol = input.protocol;
    let mut fields = json!({"model":input.model});
    let effort = input.effort.as_deref();
    match protocol {
        Protocol::OpenaiChat => {
            if let Some(effort) = effort {
                fields["reasoning_effort"] = json!(effort);
            }
        }
        Protocol::AnthropicMessages => {
            let max_tokens = input.max_output_tokens.unwrap_or(32000);
            fields["max_tokens"] = json!(max_tokens);
            if let Some(effort) = effort {
                let budget = thinking_budget(effort).ok_or_else(|| {
                    Error::bad(
                        "anthropic-messages reasoning_effort must be none, low, medium or high",
                    )
                })?;
                if budget == 0 {
                    fields["thinking"] = json!({"type":"disabled"});
                } else if adaptive_thinking(&input.model) {
                    fields["thinking"] = json!({"type":"adaptive"});
                    fields["output_config"] = json!({"effort":effort});
                } else {
                    if max_tokens <= i64::from(budget) {
                        return Err(Error::bad(format!(
                            "max_output_tokens must exceed the {budget} token thinking budget for {effort} reasoning"
                        )));
                    }
                    fields["thinking"] = json!({"type":"enabled","budget_tokens":budget});
                }
            }
        }
        Protocol::OpenaiResponses => {
            return Err(Error::internal("unexpected Responses request encoder"));
        }
    }
    let mut prefix = serde_json::to_vec(&fields).map_err(|e| Error::internal(e.to_string()))?;
    prefix.pop(); // The static fields continue the same object and open its messages array.
    if input.system_prompt == INSTRUCTIONS {
        prefix.extend_from_slice(static_fields(protocol, input.cache_ttl.as_deref()));
    } else {
        append_system_fields(
            &mut prefix,
            protocol,
            input.cache_ttl.as_deref(),
            &input.system_prompt,
        );
    }
    media::messages_input(
        db,
        media::WireRequest {
            sid,
            end: input.end,
            head: input.wire_head,
            system_hash: input.system_hash,
            ephemeral_tail: input.ephemeral_tail.clone(),
            prefix,
            protocol,
            provider_id: input.provider_id,
            model_key: input.model.clone(),
            cache_ttl: input.cache_ttl.clone(),
            prev_cache_end: input.prev_cache_end,
            origin,
            stats,
        },
    )
    .await
}
