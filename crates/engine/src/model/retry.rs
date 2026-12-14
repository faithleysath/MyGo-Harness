use super::Failure;
use crate::Error;
use futures_util::StreamExt;
use mygo_model::retry::transient;
use std::time::Duration;
use tokio::time::timeout;

pub(super) const UPLOAD_IDLE: Duration = Duration::from_secs(30);
pub(super) const HEADER_WAIT: Duration = Duration::from_secs(120);
// Keep the wire envelope budget independent of the displayed error summary.
const ERROR_ENVELOPE_LIMIT: usize = 256 * 1024;

pub(super) fn send_error(error: reqwest::Error) -> Failure {
    // A local history or attachment error can surface after reqwest starts the upload.
    let mut source = std::error::Error::source(&error);
    while let Some(err) = source {
        if let Some(local) = err.downcast_ref::<Error>() {
            return Failure::Fatal(local.clone());
        }
        source = err.source();
    }
    transient(error.without_url().to_string()).into()
}

pub(super) async fn read_error_detail(
    res: reqwest::Response,
    report: &mut mygo_model::Report,
    received: &std::sync::atomic::AtomicU64,
) -> Option<String> {
    let mut bytes = Vec::new();
    let mut stream = res.bytes_stream();
    let complete = timeout(Duration::from_secs(5), async {
        while let Some(chunk) = stream.next().await {
            let Ok(chunk) = chunk else { return false };
            received.fetch_add(chunk.len() as u64, std::sync::atomic::Ordering::Relaxed);
            let take = (ERROR_ENVELOPE_LIMIT - bytes.len()).min(chunk.len());
            bytes.extend_from_slice(&chunk[..take]);
            if take != chunk.len() {
                return false;
            }
        }
        true
    })
    .await
    .unwrap_or(false);
    if complete && let Ok(mut body) = serde_json::from_slice::<serde_json::Value>(&bytes) {
        report.observe_error(&mut body);
        return mygo_model::retry::error_message(&body).map(str::to_owned);
    }
    if bytes.len() > mygo_model::retry::MAX_ERROR_SUMMARY_BYTES {
        return None;
    }
    let text = String::from_utf8_lossy(&bytes);
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}
