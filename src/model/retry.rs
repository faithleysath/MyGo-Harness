use super::Failure;
use crate::Error;
use futures_util::StreamExt;
use mygo_model::retry::transient;
use std::time::Duration;
use tokio::time::timeout;

pub(super) const UPLOAD_IDLE: Duration = Duration::from_secs(30);
pub(super) const HEADER_WAIT: Duration = Duration::from_secs(120);
const ERROR_BODY_LIMIT: usize = 8 * 1024;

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

pub(super) async fn read_error_detail(res: reqwest::Response) -> Option<String> {
    let mut bytes = Vec::new();
    let mut stream = res.bytes_stream();
    let _ = timeout(Duration::from_secs(5), async {
        while let Some(Ok(chunk)) = stream.next().await {
            let take = ERROR_BODY_LIMIT
                .saturating_sub(bytes.len())
                .min(chunk.len());
            bytes.extend_from_slice(&chunk[..take]);
            if bytes.len() >= ERROR_BODY_LIMIT {
                break;
            }
        }
    })
    .await;
    mygo_model::retry::error_detail(&bytes)
}
