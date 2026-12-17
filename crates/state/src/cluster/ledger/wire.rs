use mygo_types::Protocol;
use mygo_types::id::{McpServerId, ModelId, ProviderId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug)]
pub(crate) struct McpChange {
    pub id: McpServerId,
    pub cancel_login: bool,
    pub evict_pool: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderWire {
    pub id: ProviderId,
    pub name: String,
    pub base_url: String,
    pub endpoint_ref: String,
    pub protocol: Protocol,
    pub archived_at: Option<i64>,
    pub hlc_ts: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSecretWire {
    pub provider_id: ProviderId,
    pub origin: String,
    pub endpoint_ref: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub api_key: Option<String>,
    pub hlc_ts: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelWire {
    pub id: ModelId,
    pub provider_id: ProviderId,
    pub model_key: String,
    pub context_window_tokens: Option<i64>,
    pub max_output_tokens: Option<i64>,
    pub input_modalities: String,
    pub reasoning_efforts: String,
    pub cache_ttls: String,
    pub pricing: Option<String>,
    pub archived_at: Option<i64>,
    pub hlc_ts: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpOAuthGrantWire {
    pub generation: String,
    pub hlc_ts: String,
    pub auth_ref: String,
    pub revoked: bool,
    pub auth_fingerprint: String,
    pub refresher_node_id: String,
    pub credentials: Option<String>,
    pub refreshable: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerWire {
    pub id: McpServerId,
    pub name: String,
    pub description: String,
    pub enabled: bool,
    pub transport: String,
    pub allowed_tools: Option<String>,
    pub config_json: String,
    pub headers_json: String,
    pub timeout_ms: i64,
    pub auth_ref: String,
    pub hlc_ts: String,
    pub oauth: Option<McpOAuthGrantWire>,
    pub deleted: bool,
}
