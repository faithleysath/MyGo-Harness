mod client;
mod connection;
mod server;
mod state;
mod streams;
mod wire;
pub(crate) use client::{execute_remote, read_remote_fs_bytes};
mod client_http;
mod proxy;
pub(crate) use proxy::proxy_remote_http;

use std::sync::Arc;

use tokio::sync::Semaphore;

use crate::{App, cluster::InboundLimit};

pub struct CapServer {
    app: App,
    inbound: InboundLimit<{ wire::MAX_GLOBAL_INBOUND_CAP }, { wire::MAX_PEER_INBOUND_CAP }>,
    byte_budget: Arc<Semaphore>,
}
