mod agent;
mod codemode;
mod host_files;
mod model;
mod native_ops;
mod tools;
pub mod vfs;

pub use agent::Start;
use futures_util::future::BoxFuture;
pub use host_files::HostFile;
use mygo_events::Hub;
use mygo_host::{
    Environment,
    http::{BoxBodyStream, BoxUploadStream},
};
use mygo_state::{
    cluster::presence::PresenceState,
    store::{Db, Error, Result, delegation},
};
use mygo_tools::{HostError, Reply};
use mygo_trust::{acl::LocalCapCeiling, delegation::DelegationContext, identity::PeerInfo};
use mygo_types::{BlobOwnerKind, Branch, id::BranchId};
pub use native_ops::{CapabilityContext, PreparedCommand};
use serde_json::Value;
use std::sync::{Arc, Weak};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub struct LocalNodePolicy {
    pub node_id: String,
    pub ceiling: LocalCapCeiling,
}

pub trait Coordinator: Send + Sync {
    fn presence(&self) -> &Arc<PresenceState>;
    fn start<'a>(
        &'a self,
        start: &'a Start<'_>,
        node: Option<String>,
    ) -> BoxFuture<'a, Result<Branch>>;
}

pub trait Attachments: Send + Sync {
    fn ensure_blob_ref<'a>(
        &'a self,
        kind: BlobOwnerKind,
        owner: &'a str,
        slot: &'a str,
        hash: [u8; 32],
    ) -> BoxFuture<'a, Result<()>>;
    fn ensure_branch_blobs(&self, bid: BranchId) -> BoxFuture<'_, Result<()>>;
}

pub trait Nodes: Send + Sync {
    fn list_nodes(&self) -> BoxFuture<'_, Result<Vec<Value>>>;
    fn execute_remote<'a>(
        &'a self,
        call: &'a CapabilityContext,
        peer: PeerInfo,
        op: &'a str,
        args: Value,
        data: Option<Vec<u8>>,
    ) -> BoxFuture<'a, std::result::Result<Reply, HostError>>;
    fn read_remote_file<'a>(
        &'a self,
        peer: &'a PeerInfo,
        path: &'a str,
        max_bytes: usize,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, std::result::Result<Vec<u8>, HostError>>;
}

pub enum InternalBody {
    Empty,
    Bytes(Vec<u8>),
    Upload(BoxUploadStream),
}

pub enum MediaActor<'a> {
    Task(mygo_types::id::MessageId),
    Peer(&'a str),
}

impl MediaActor<'_> {
    pub fn principal(self) -> String {
        match self {
            Self::Task(origin) => mygo_state::store::principal::task_media(origin),
            Self::Peer(node_id) => format!("peer:{node_id}"),
        }
    }
}

/// Dispatch a validated relative request to the in-process router only.
pub trait InternalApi: Send + Sync {
    fn dispatch<'a>(
        &'a self,
        request: http::Request<InternalBody>,
        caller: MediaActor<'a>,
        sanitized_target: String,
    ) -> BoxFuture<'a, Result<http::Response<BoxBodyStream>>>;
}

/// Host calls share a policy and resources, without retaining the VM pool or scheduler.
pub struct Capabilities {
    db: Db,
    local: Arc<LocalNodePolicy>,
    native: Environment,
    mcp: Arc<mygo_mcp::Mcp>,
    nodes: Arc<dyn Nodes>,
    attachments: Arc<dyn Attachments>,
    internal: Weak<dyn InternalApi>,
}
impl Capabilities {
    pub fn new(
        db: Db,
        local: Arc<LocalNodePolicy>,
        native: Environment,
        mcp: Arc<mygo_mcp::Mcp>,
        nodes: Arc<dyn Nodes>,
        attachments: Arc<dyn Attachments>,
        internal: Weak<dyn InternalApi>,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            local,
            native,
            mcp,
            nodes,
            attachments,
            internal,
        })
    }
    pub fn home_dir(&self) -> Option<&std::path::Path> {
        self.native.home_dir()
    }
    pub async fn checked(&self, context: &DelegationContext) -> Result<DelegationContext> {
        let local = &self.local;
        self.db
            .check_delegation(context, &local.node_id, &local.ceiling)
            .await
    }
    async fn checked_current(&self) -> Result<DelegationContext> {
        self.checked(delegation::current()?.as_ref()).await
    }
    pub async fn require_proc_spawn(&self) -> Result<()> {
        Ok(self
            .checked_current()
            .await?
            .require_cap(mygo_tools::CapPrimitive::Proc)?)
    }
}

pub struct Engine {
    host: Arc<Capabilities>,
    client: reqwest::Client,
    streams: Hub,
    workers: TaskTracker,
    stopping: CancellationToken,
    pool: mygo_sandbox::Pool<codemode::Host>,
    coordinator: Arc<dyn Coordinator>,
    presence: Arc<PresenceState>,
}
impl Engine {
    pub fn new(
        host: Arc<Capabilities>,
        client: reqwest::Client,
        streams: Hub,
        workers: TaskTracker,
        stopping: CancellationToken,
        threads: usize,
        coordinator: Arc<dyn Coordinator>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            host,
            client,
            streams,
            workers,
            stopping,
            pool: mygo_sandbox::Pool::new(threads)?,
            presence: coordinator.presence().clone(),
            coordinator,
        }))
    }
    pub fn js_threads(&self) -> usize {
        self.pool.threads()
    }
    pub fn capabilities(&self) -> &Arc<Capabilities> {
        &self.host
    }
    fn db(&self) -> &Db {
        &self.host.db
    }
}
