mod client;
mod connection;
mod server;
mod streams;
mod wire;
pub(crate) use client::{execute_remote, read_remote_fs_bytes};
mod client_http;
mod proxy;
pub(crate) use proxy::proxy_remote_http;

use std::sync::Arc;

use tokio::sync::Semaphore;

use crate::{App, cluster::WeakMap};

pub struct CapServer {
    app: App,
    global_sem: Arc<Semaphore>,
    peer_sems: WeakMap<String, Semaphore>,
    byte_budget: Arc<Semaphore>,
}
