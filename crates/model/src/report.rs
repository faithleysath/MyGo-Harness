use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetryRecord {
    pub attempt: u32,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    pub elapsed_ms: i64,
    pub backoff_ms: i64,
}

#[derive(Clone, Default)]
pub struct Report {
    pub protocol: mygo_types::Protocol,
    pub cache_ttl: Option<String>,
    pub response_id: Option<String>,
    pub http_status: Option<u16>,
    pub usage: Option<Value>,
    pub request_bytes: Option<i64>,
    pub response_bytes: Option<i64>,
    pub ttfb_ms: Option<i64>,
    pub ttft_ms: Option<i64>,
    pub retry_count: i64,
    pub metrics: Option<Value>,
    pub stream_ended_at: Option<i64>,
}

impl Report {
    pub fn attach_retries(&mut self, retries: &[RetryRecord]) {
        self.retry_count = i64::try_from(retries.len()).unwrap_or(i64::MAX);
        if retries.is_empty() {
            return;
        }
        let total_ms: i64 = retries.iter().fold(0i64, |acc, r| {
            acc.saturating_add(r.elapsed_ms)
                .saturating_add(r.backoff_ms)
        });
        let obj = self.metrics.get_or_insert_with(|| serde_json::json!({}));
        if let Some(map) = obj.as_object_mut() {
            map.insert("retry_total_ms".into(), serde_json::json!(total_ms));
            map.insert("retries".into(), serde_json::json!(retries));
        }
    }
}
