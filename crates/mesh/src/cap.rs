mod client;
mod client_http;
mod connection;
mod proxy;
mod server;
mod streams;
mod wire;
pub use proxy::{ProxiedHttpResponse, ProxyBody};

use std::sync::Arc;

use tokio::sync::Semaphore;

use crate::{Cluster, InboundLimit};

pub(crate) enum Backend {
    Repository(Arc<Cluster>, Arc<mygo_engine::Capabilities>),
    Worker(Box<crate::worker::Runtime>),
}
pub struct CapServer {
    backend: Backend,
    workers: tokio_util::task::TaskTracker,
    inbound: InboundLimit<{ wire::MAX_GLOBAL_INBOUND_CAP }, { wire::MAX_PEER_INBOUND_CAP }>,
    byte_budget: Arc<Semaphore>,
}
