mod command;
mod http;

use crate::Capabilities;
use mygo_host::{files, live, streams};
use mygo_tools::{HostError, Reply};
use mygo_types::id::{BranchId, MessageId};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

pub use command::PreparedCommand;

pub struct CapabilityContext {
    pub bid: BranchId,
    pub origin: MessageId,
    pub cancel: CancellationToken,
    pub streams: Arc<streams::Streams>,
    pub live: Arc<Mutex<live::LiveState>>,
}

pub(crate) async fn execute_local_proc(
    services: &Capabilities,
    host: &CapabilityContext,
    node_name: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    // Managed processes must finish their own cancellation and group cleanup.
    Ok(Reply::value(
        command::command_local(services, host, node_name, args, data).await?,
    ))
}

pub(crate) async fn execute_local_fs_cancellable(
    services: &Capabilities,
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = files::execute(services.home_dir(), &host.streams, &host.cancel, op, args, data) => result,
    }
}

pub(crate) async fn execute_local_request_cancellable(
    services: &Capabilities,
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = http::local_request(services, host, op, args, data) => result,
    }
}

impl Capabilities {
    pub async fn execute_mcp(
        &self,
        bid: BranchId,
        origin: MessageId,
        op: &str,
        args: Value,
        cancel: &CancellationToken,
        stage: &(dyn Fn(&'static str) + Send + Sync),
    ) -> Result<Reply, HostError> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("cancelled".into()),
            result = mygo_mcp::execute(&self.mcp, bid, origin, op, args, stage) => result.map_err(Into::into),
        }
    }
}
