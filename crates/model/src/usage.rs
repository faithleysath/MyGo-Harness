use serde_json::Value;

#[derive(Default)]
pub struct Usage {
    pub input_uncached_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cache_write_1h_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
}

fn count(value: &Value) -> Option<i64> {
    value.as_i64().filter(|n| *n >= 0)
}

pub fn extract(
    protocol: mygo_foundation::Protocol,
    cache_ttl: Option<&str>,
    usage: Option<&Value>,
) -> Usage {
    use mygo_foundation::Protocol;
    let mut result = Usage::default();
    let Some(usage) = usage else { return result };
    // Messages reports three disjoint input counters.
    if protocol == Protocol::AnthropicMessages {
        let optional_count = |key: &str| usage.get(key).map_or(Some(0), count);
        result.input_uncached_tokens = count(&usage["input_tokens"]);
        result.cache_read_tokens = optional_count("cache_read_input_tokens");
        let flat_write = usage.get("cache_creation_input_tokens").map(count);
        let (write_1h, total_write) = match usage.get("cache_creation") {
            Some(Value::Object(cc)) => {
                let w5 = cc.get("ephemeral_5m_input_tokens").map_or(Some(0), count);
                let w1h = cc.get("ephemeral_1h_input_tokens").map_or(Some(0), count);
                let sum = w5.and_then(|a| a.checked_add(w1h?));
                match (flat_write, sum) {
                    (Some(Some(flat)), Some(s)) if flat == s => (w1h, Some(flat)),
                    (None, Some(s)) => (w1h, Some(s)),
                    _ => (None, flat_write.flatten()),
                }
            }
            Some(Value::Null) | None => {
                let total = flat_write.unwrap_or(Some(0));
                if cache_ttl == Some("1h") {
                    (total, total)
                } else {
                    (Some(0), total)
                }
            }
            Some(_) => (None, flat_write.flatten()),
        };
        result.cache_write_tokens = total_write;
        result.cache_write_1h_tokens = write_1h;
        result.output_tokens = count(&usage["output_tokens"]);
        result.reasoning_tokens = count(&usage["thinking_tokens"])
            .or_else(|| count(&usage["output_tokens_details"]["reasoning_tokens"]));
        return result;
    }
    let (input, details, output) = match protocol {
        Protocol::OpenaiChat => (
            "prompt_tokens",
            "prompt_tokens_details",
            "completion_tokens",
        ),
        _ => ("input_tokens", "input_tokens_details", "output_tokens"),
    };
    result.output_tokens = count(&usage[output]);
    result.reasoning_tokens = match protocol {
        Protocol::OpenaiChat => count(&usage["completion_tokens_details"]["reasoning_tokens"])
            .or_else(|| count(&usage["reasoning_tokens"])),
        _ => count(&usage["output_tokens_details"]["reasoning_tokens"])
            .or_else(|| count(&usage["reasoning_tokens"])),
    };
    let input = count(&usage[input]);
    let details = &usage[details];
    result.cache_read_tokens = match details.get("cached_tokens") {
        None if protocol == Protocol::OpenaiChat => count(&usage["prompt_cache_hit_tokens"]),
        value => value.and_then(count),
    };
    if input == Some(0) && details.is_null() {
        result.cache_read_tokens = Some(0);
    }
    let standard_input = input.is_some() && result.cache_read_tokens.is_some();
    result.cache_write_tokens = match details.get("cache_write_tokens") {
        None | Some(Value::Null) => standard_input.then_some(0),
        Some(written) => count(written),
    };
    let Some(input) = input else { return result };
    if let (Some(read), Some(written)) = (result.cache_read_tokens, result.cache_write_tokens) {
        result.input_uncached_tokens = input
            .checked_sub(read)
            .and_then(|remaining| remaining.checked_sub(written))
            .filter(|n| *n >= 0);
    }
    result
}
