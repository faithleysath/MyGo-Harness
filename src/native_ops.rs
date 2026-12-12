mod command;
mod http;
mod internal;

use crate::{
    App,
    id::{BranchId, MessageId},
};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

pub(crate) use command::PreparedCommand;
pub(crate) use http::execute_mygo_prepared;
pub(crate) use mygo_host::{
    Environment, command_output, files,
    http::{
        BoxUploadStream, collect_http_body, execute_http_prepared, http_timeout_message,
        http_validate_error, is_read_method,
    },
    live, streams, string, timeout,
};
pub(crate) use mygo_tools::{HostError, Reply, limits::BODY_LIMIT};

#[derive(Clone)]
pub(crate) struct CapabilityContext {
    pub app: App,
    pub bid: BranchId,
    pub origin: MessageId,
    pub cancel: CancellationToken,
    pub streams: Arc<streams::Streams>,
    pub live: Arc<Mutex<live::LiveState>>,
}

pub(crate) async fn execute_local_proc(
    host: &CapabilityContext,
    node_name: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    // Managed processes must finish their own cancellation and group cleanup.
    Ok(Reply::value(
        command::command_local(host, node_name, args, data).await?,
    ))
}

pub(crate) async fn execute_local_fs_cancellable(
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = files::execute(host.app.native.home_dir(), &host.streams, &host.cancel, op, args, data) => result,
    }
}

pub(crate) async fn execute_local_request_cancellable(
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = http::local_request(host, op, args, data) => result,
    }
}
