use super::Protocol;
use crate::{
    Error, Result,
    id::{ModelId, ProviderId, RunId},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub(crate) const MAX_ROWS: usize = 16_384;
pub(crate) const MAX_MEDIA: usize = 256;
pub(crate) const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct Settings {
    pub model_id: ModelId,
    pub provider_id: ProviderId,
    pub endpoint_fingerprint: String,
    pub model_fingerprint: String,
    pub protocol: Protocol,
    pub model: String,
    pub effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub max_output_tokens: Option<i64>,
    pub modalities: Value,
    pub system_prompt: String,
    pub system_sources: Vec<Value>,
    pub prev_cache_end: Option<i64>,
}
#[derive(Clone)]
pub(crate) struct SourceRow {
    pub id: String,
    pub kind: String,
    pub origin: Option<String>,
    pub payload: Value,
    pub byte_len: usize,
    pub run_id: Option<RunId>,
    pub send: bool,
}
impl SourceRow {
    pub fn label(kind: &str, source: &str) -> Self {
        Self {
            id: source.into(),
            kind: kind.into(),
            origin: None,
            payload: Value::Null,
            byte_len: 0,
            run_id: None,
            send: true,
        }
    }
    pub(crate) fn resource_delta(payload: Value) -> Result<Self> {
        let byte_len = serde_json::to_vec(&payload)
            .map_err(|e| Error::conflict(format!("invalid frozen input: {e}")))?
            .len()
            + 128;
        Ok(Self {
            payload,
            byte_len,
            ..Self::label("context_delta", "observed_resources")
        })
    }

    pub fn media_parts(&self) -> impl Iterator<Item = &Value> {
        self.payload
            .get(if self.kind == "tool_result" {
                "output"
            } else {
                "content"
            })
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|p| {
                matches!(
                    p["type"].as_str(),
                    Some("image" | "audio" | "video" | "file")
                )
            })
    }
}
