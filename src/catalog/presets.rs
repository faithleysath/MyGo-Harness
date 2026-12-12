use crate::{Error, Result};
use axum::body::Bytes;
use mygo_state::catalog::supports_modality;
use mygo_types::Protocol;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use std::{borrow::Cow, collections::BTreeMap, ops::Range};

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct PresetModel {
    pub model_key: String,
    name: String,
    context_window_tokens: Option<i64>,
    max_output_tokens: Option<i64>,
    input_modalities: Vec<Cow<'static, str>>,
    reasoning_efforts: Vec<String>,
    cache_ttls: Vec<Cow<'static, str>>,
    pricing: Option<Box<RawValue>>,
}

impl PresetModel {
    pub fn unknown(id: &str) -> Self {
        Self {
            model_key: id.to_owned(),
            name: id.to_owned(),
            context_window_tokens: None,
            max_output_tokens: None,
            input_modalities: vec![Cow::Borrowed("text")],
            reasoning_efforts: vec![],
            cache_ttls: vec![],
            pricing: None,
        }
    }
}

struct Preset {
    match_id: String,
    match_name: String,
    match_url: String,
    id: String,
    name: String,
    base_url: String,
    protocol: Protocol,
    models: Vec<PresetModel>,
}

struct ProviderIndex {
    match_id: String,
    match_name: String,
    match_url: String,
    protocol: Protocol,
    models_range: Range<usize>,
}

#[derive(Deserialize)]
struct SourceProvider<'a> {
    #[serde(default)]
    name: Value,
    #[serde(default)]
    npm: Value,
    #[serde(default)]
    api: Value,
    #[serde(borrow)]
    models: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct SourceModel<'a> {
    #[serde(default)]
    id: Value,
    #[serde(default)]
    name: Value,
    #[serde(default)]
    limit: Value,
    #[serde(default)]
    modalities: Value,
    #[serde(default)]
    reasoning: Value,
    #[serde(default)]
    reasoning_options: Value,
    #[serde(default)]
    provider: Value,
    #[serde(default, rename = "type")]
    kind: Value,
    #[serde(borrow)]
    cost: Option<&'a RawValue>,
}

pub(super) struct Directory {
    // Compact index (~80 providers) into `encoded`; avoids retaining tens of thousands of
    // parsed `PresetModel` heap allocations alongside the serialized JSON bytes.
    index: Box<[ProviderIndex]>,
    // Single contiguous buffer (mmap-backed on macOS via `heap::Direct`) streamed directly
    // on cache hits and immediately returned to the OS on idle eviction.
    pub encoded: Bytes,
}

fn adapter(npm: &str) -> Option<Protocol> {
    match npm {
        "@ai-sdk/openai" => Some(Protocol::OpenaiResponses),
        "@ai-sdk/anthropic" => Some(Protocol::AnthropicMessages),
        "@ai-sdk/openai-compatible" | "@openrouter/ai-sdk-provider" => Some(Protocol::OpenaiChat),
        _ => None,
    }
}

type RawObject<'a> = BTreeMap<String, &'a RawValue>;

// PriceBook accepts decimal strings rather than exponents. Bound the expansion so a
// hostile exponent cannot allocate an arbitrarily large string.
const MAX_PRICE_DECIMAL_LEN: usize = 256;

fn decimal(value: &RawValue) -> Option<String> {
    let source = value.get();
    let (negative, source) = source
        .strip_prefix('-')
        .map_or((false, source), |rest| (true, rest));
    let (mantissa, exponent) = source
        .split_once(['e', 'E'])
        .map_or((source, None), |(m, e)| (m, Some(e)));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (negative && whole.bytes().chain(fraction.bytes()).any(|b| b != b'0'))
    {
        return None;
    }
    let Some(exponent) = exponent else {
        return (source.len() <= MAX_PRICE_DECIMAL_LEN).then(|| source.to_owned());
    };
    let position = i64::try_from(whole.len())
        .ok()?
        .checked_add(exponent.parse().ok()?)?;
    let digits_len = whole.len().checked_add(fraction.len())?;
    let len = if position <= 0 {
        2usize
            .checked_add(usize::try_from(position.checked_neg()?).ok()?)?
            .checked_add(digits_len)?
    } else {
        let position = usize::try_from(position).ok()?;
        if position >= digits_len {
            position
        } else {
            digits_len.checked_add(1)?
        }
    };
    if len > MAX_PRICE_DECIMAL_LEN {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let mut result = String::with_capacity(len);
    if position <= 0 {
        result.push_str("0.");
        result.extend(std::iter::repeat_n('0', usize::try_from(-position).ok()?));
        result.push_str(&digits);
    } else {
        let position = usize::try_from(position).ok()?;
        if position >= digits_len {
            result.push_str(&digits);
            result.extend(std::iter::repeat_n('0', position - digits_len));
        } else {
            result.push_str(&digits[..position]);
            result.push('.');
            result.push_str(&digits[position..]);
        }
    }
    let whole_len = result.find('.').unwrap_or(result.len());
    let leading = result[..whole_len]
        .bytes()
        .take_while(|&b| b == b'0')
        .count();
    result.drain(..leading.min(whole_len - 1));
    Some(result)
}

fn rates(cost: &RawObject<'_>) -> Value {
    let mut rates = serde_json::Map::new();
    for key in [
        "input",
        "output",
        "cache_read",
        "cache_write",
        "cache_write_1h",
    ] {
        if let Some(decimal) = cost.get(key).and_then(|value| decimal(value)) {
            rates.insert(key.to_owned(), Value::String(decimal));
        }
    }
    Value::Object(rates)
}

fn nested_rates(value: &RawValue) -> Value {
    serde_json::from_str::<RawObject<'_>>(value.get())
        .map(|cost| rates(&cost))
        .unwrap_or_else(|_| json!({}))
}

fn pricing(cost: Option<&RawValue>) -> Option<Box<RawValue>> {
    let cost_fields: RawObject<'_> = serde_json::from_str(cost?.get()).ok()?;
    let mut changes = BTreeMap::new();
    for (key, prices) in &cost_fields {
        if let Some(limit) = key
            .strip_prefix("context_over_")
            .and_then(|n| n.strip_suffix('k'))
            .and_then(|n| n.parse::<i64>().ok())
            .and_then(|n| n.checked_mul(1000))
            .filter(|n| *n > 0)
        {
            changes.insert(limit, nested_rates(prices));
        }
    }
    let tiers = cost_fields
        .get("tiers")
        .and_then(|value| serde_json::from_str::<Vec<&RawValue>>(value.get()).ok());
    for tier in tiers.into_iter().flatten() {
        let Ok(tier) = serde_json::from_str::<RawObject<'_>>(tier.get()) else {
            continue;
        };
        let condition = tier
            .get("tier")
            .and_then(|value| serde_json::from_str::<Value>(value.get()).ok());
        if let Some(condition) = condition
            && condition["type"] == "context"
            && let Some(limit) = condition["size"].as_i64().filter(|n| *n > 0)
        {
            changes.insert(limit, rates(&tier));
        }
    }
    let mut current = rates(&cost_fields);
    if current.as_object()?.is_empty() && changes.is_empty() {
        return None;
    }
    let mut tiers = Vec::with_capacity(changes.len() + 1);
    for (limit, next) in changes {
        tiers.push(json!({"up_to_input_tokens": limit, "rates": current}));
        current = next;
    }
    tiers.push(json!({"up_to_input_tokens": null, "rates": current}));
    serde_json::value::to_raw_value(&json!({"timezone":"UTC", "versions":[{
        "effective_from":0, "default_tiers":tiers
    }]}))
    .ok()
}

fn model(key: &str, raw: &RawValue, protocol: Protocol, base_url: &str) -> Option<PresetModel> {
    let value: SourceModel<'_> = serde_json::from_str(raw.get()).ok()?;
    // Some aggregators list models served by a different SDK or endpoint.
    let deployment = &value.provider;
    if deployment["npm"]
        .as_str()
        .is_some_and(|npm| adapter(npm) != Some(protocol))
        || deployment["api"]
            .as_str()
            .is_some_and(|api| api.trim_end_matches('/') != base_url)
        || value
            .kind
            .as_str()
            .is_some_and(|kind| kind != "chat" && kind != "language")
    {
        return None;
    }
    let id = value.id.as_str().unwrap_or(key);
    if id.trim().is_empty() {
        return None;
    }
    let mut model = PresetModel::unknown(id);
    model.name = value.name.as_str().unwrap_or(id).to_owned();
    model.context_window_tokens = value.limit["context"].as_i64().filter(|&n| n > 0);
    model.max_output_tokens = value.limit["output"].as_i64().filter(|&n| n > 0);
    if let Some(inputs) = value.modalities["input"].as_array() {
        model.input_modalities = ["text", "image", "audio", "video"]
            .into_iter()
            .filter(|m| supports_modality(protocol, m) && inputs.iter().any(|v| v == m))
            .map(Cow::Borrowed)
            .collect();
        if model.input_modalities.is_empty() {
            return None;
        }
    }
    if value.reasoning == true {
        let options = value.reasoning_options.as_array();
        let efforts = options
            .and_then(|options| options.iter().find(|o| o["type"] == "effort"))
            .and_then(|option| option["values"].as_array());
        if let Some(efforts) = efforts {
            for effort in efforts.iter().filter_map(Value::as_str) {
                if !effort.is_empty()
                    && effort.trim() == effort
                    && protocol.supports_effort(effort)
                    && !model.reasoning_efforts.iter().any(|e| e == effort)
                {
                    model.reasoning_efforts.push(effort.to_owned());
                }
            }
        } else if options.is_none() || protocol == Protocol::AnthropicMessages {
            model.reasoning_efforts = ["low", "medium", "high"].map(String::from).into();
        }
    }
    if protocol == Protocol::AnthropicMessages {
        model.cache_ttls = vec![Cow::Borrowed("5m"), Cow::Borrowed("1h")];
    }
    model.pricing = pricing(value.cost);
    Some(model)
}

fn preset(id: &str, value: &SourceProvider<'_>, source_models: &RawObject<'_>) -> Option<Preset> {
    let protocol = adapter(value.npm.as_str()?)?;
    let api = value
        .api
        .as_str()
        .or(match id {
            "openai" => Some("https://api.openai.com/v1"),
            "anthropic" => Some("https://api.anthropic.com"),
            _ => None,
        })?
        .trim_end_matches('/');
    let url = reqwest::Url::parse(api).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || api.contains(['{', '}'])
    {
        return None;
    }
    let mut models: Vec<_> = source_models
        .iter()
        .filter_map(|(key, value)| model(key, value, protocol, api))
        .collect();
    models.sort_unstable_by(|a, b| a.model_key.cmp(&b.model_key));
    models.dedup_by(|a, b| a.model_key == b.model_key);
    Some(Preset {
        match_id: normalized_name(id),
        match_name: normalized_name(value.name.as_str().unwrap_or(id)),
        match_url: endpoint(api, protocol),
        id: id.to_owned(),
        name: value.name.as_str().unwrap_or(id).to_owned(),
        base_url: api.to_owned(),
        protocol,
        models,
    })
}

fn normalized_name(name: &str) -> String {
    name.chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '-' | '_'))
        .flat_map(char::to_lowercase)
        .collect()
}
fn endpoint(url: &str, protocol: Protocol) -> String {
    fn path(value: &str, protocol: Protocol) -> &str {
        let value = value.trim_end_matches('/');
        if protocol == Protocol::AnthropicMessages {
            value.strip_suffix("/v1").unwrap_or(value)
        } else {
            value
        }
    }
    let url = url.trim();
    match reqwest::Url::parse(url) {
        Ok(parsed) => format!(
            "{}{}",
            parsed.origin().ascii_serialization(),
            path(parsed.path(), protocol)
        ),
        Err(_) => path(url, protocol).to_owned(),
    }
}

fn write_preset_json(out: &mut Vec<u8>, preset: &Preset) -> serde_json::Result<Range<usize>> {
    out.extend_from_slice(br#"{"id":"#);
    serde_json::to_writer(&mut *out, &preset.id)?;
    out.extend_from_slice(br#","name":"#);
    serde_json::to_writer(&mut *out, &preset.name)?;
    out.extend_from_slice(br#","base_url":"#);
    serde_json::to_writer(&mut *out, &preset.base_url)?;
    out.extend_from_slice(br#","protocol":"#);
    serde_json::to_writer(&mut *out, &preset.protocol)?;
    out.extend_from_slice(br#","models":"#);
    let start = out.len();
    serde_json::to_writer(&mut *out, &preset.models)?;
    let end = out.len();
    out.push(b'}');
    Ok(start..end)
}

impl Directory {
    pub fn parse(body: &[u8]) -> Result<Self> {
        let invalid = || {
            Error::new(
                axum::http::StatusCode::BAD_GATEWAY,
                "models.dev returned an invalid or unsupported directory".into(),
            )
        };
        // Decode and serialize one provider at a time so temporary `PresetModel` allocations are
        // freed immediately instead of keeping tens of thousands of small objects alive together.
        let raw: BTreeMap<String, &RawValue> =
            serde_json::from_slice(body).map_err(|_| invalid())?;
        if raw.len() > 2048 {
            return Err(invalid());
        }
        let mut index = Vec::new();
        let mut encoded = Vec::with_capacity(256 * 1024);
        encoded.push(b'[');
        let mut model_count = 0;
        for (id, provider) in raw {
            let Ok(value) = serde_json::from_str::<SourceProvider<'_>>(provider.get()) else {
                continue;
            };
            let Some(models) = value
                .models
                .and_then(|raw| serde_json::from_str::<RawObject<'_>>(raw.get()).ok())
            else {
                continue;
            };
            model_count += models.len();
            if model_count > 50_000 {
                return Err(invalid());
            }
            if let Some(preset) = preset(&id, &value, &models) {
                if !index.is_empty() {
                    encoded.push(b',');
                }
                let models_range =
                    write_preset_json(&mut encoded, &preset).map_err(|_| invalid())?;
                index.push(ProviderIndex {
                    match_id: preset.match_id,
                    match_name: preset.match_name,
                    match_url: preset.match_url,
                    protocol: preset.protocol,
                    models_range,
                });
            }
        }
        if index.is_empty() {
            return Err(invalid());
        }
        encoded.push(b']');
        encoded.shrink_to_fit();
        Ok(Self {
            index: index.into_boxed_slice(),
            encoded: encoded.into(),
        })
    }

    pub fn models(&self, name: &str, api: &str, protocol: Protocol) -> Vec<PresetModel> {
        let name = normalized_name(name);
        let api = endpoint(api, protocol);
        let mut best_score = 0;
        let mut best = None;
        for preset in self.index.iter().filter(|p| p.protocol == protocol) {
            let same_url = !api.is_empty() && preset.match_url == api;
            let same_name =
                !name.is_empty() && (preset.match_id == name || preset.match_name == name);
            let score = u8::from(same_url) * 2 + u8::from(same_name);
            if score > best_score {
                best_score = score;
                best = Some(preset);
            } else if score > 0 && score == best_score {
                best = None;
            }
        }
        let Some(preset) = best else {
            return Vec::new();
        };
        let Some(slice) = self.encoded.get(preset.models_range.clone()) else {
            return Vec::new();
        };
        serde_json::from_slice(slice).unwrap_or_default()
    }
}
