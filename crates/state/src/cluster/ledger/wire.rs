use mygo_types::Protocol;
use mygo_types::id::{McpServerId, ModelId, ProviderId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug)]
pub(crate) struct McpChange {
    pub id: McpServerId,
    pub cancel_login: bool,
    pub evict_pool: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderWire {
    pub id: ProviderId,
    pub name: String,
    pub name_ts: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub endpoint_ts: String,
    pub protocol: Protocol,
    pub protocol_ts: String,
    pub archived_at: Option<i64>,
    pub archived_ts: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelWire {
    pub id: ModelId,
    pub provider_id: ProviderId,
    pub model_key: String,
    pub identity_ts: String,
    pub context_window_tokens: Option<i64>,
    pub context_window_ts: String,
    pub max_output_tokens: Option<i64>,
    pub max_output_ts: String,
    pub input_modalities: String,
    pub input_modalities_ts: String,
    pub reasoning_efforts: String,
    pub reasoning_efforts_ts: String,
    pub cache_ttls: String,
    pub cache_ttls_ts: String,
    pub pricing: Option<String>,
    pub pricing_ts: String,
    pub archived_at: Option<i64>,
    pub archived_ts: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpOAuthGrantWire {
    pub generation: String,
    pub auth_config_ts: String,
    pub auth_fingerprint: String,
    pub binding: Option<String>,
    pub credentials: Option<String>,
    pub rejected: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpServerWire {
    pub id: McpServerId,
    pub name: String,
    pub name_ts: String,
    pub description: String,
    pub description_ts: String,
    pub enabled: bool,
    pub enabled_ts: String,
    pub transport: String,
    pub allowed_tools: Option<String>,
    pub allowed_tools_ts: String,
    pub config_json: String,
    pub headers_json: String,
    pub timeout_ms: i64,
    pub timeout_ts: String,
    pub headers_epoch_ts: String,
    pub headers_ts: String,
    pub auth_config_ts: String,
    pub oauth_epoch_ts: String,
    pub oauth: Option<McpOAuthGrantWire>,
    pub oauth_ts: String,
    pub deleted: bool,
}

pub(super) fn lww_take<T>(cur_val: &mut T, cur_ts: &mut String, in_val: T, in_ts: &str) -> bool {
    if in_ts > cur_ts.as_str() {
        *cur_val = in_val;
        *cur_ts = in_ts.to_owned();
        true
    } else {
        false
    }
}

pub(super) fn lww_take_pair<A, B>(
    cur_a: &mut A,
    cur_b: &mut B,
    cur_ts: &mut String,
    in_a: A,
    in_b: B,
    in_ts: &str,
) -> bool {
    if in_ts > cur_ts.as_str() {
        *cur_a = in_a;
        *cur_b = in_b;
        *cur_ts = in_ts.to_owned();
        true
    } else {
        false
    }
}
