use serde_json::Value;
use std::pin::Pin;

pub type Reply = Pin<Box<dyn Future<Output = Option<Value>> + Send>>;
pub trait Grants: Send + Sync {
    fn state(&self, op: &'static str, id: String, args: Value) -> Reply;
}
#[derive(Clone)]
pub struct Source {
    pub node: String,
    pub epoch: u64,
    pub revoked: tokio_util::sync::CancellationToken,
}
impl Source {
    pub fn local(node: &str) -> Self {
        Self {
            node: node.into(),
            epoch: 0,
            revoked: Default::default(),
        }
    }
}
pub trait Peer: Send + Sync {
    fn subscribe(&self, branch: &str) -> Option<tokio::sync::mpsc::Receiver<Value>>;
    fn receive(&self, peer: Source, request: Value) -> Reply;
}
pub struct LiveChannel {
    pub stream: tokio::io::DuplexStream,
    // Dropping the owner must also stop a pump blocked on a full remote socket.
    pub lifetime: tokio::sync::oneshot::Sender<()>,
}
pub type Channel = Pin<Box<dyn Future<Output = Option<LiveChannel>> + Send>>;
pub trait Network: Send + Sync {
    fn channel(&self, peer: String, service: String, source: Source) -> Channel;
    fn request(&self, peer: String, request: Value) -> Reply;
    fn delegate(&self, peer: String, mut request: Value, source: &Source) -> Reply {
        if source.revoked.is_cancelled() {
            return Box::pin(async { None });
        }
        if source.node != self.local_id() {
            request["origin"] = serde_json::json!({"node":source.node,"epoch":source.epoch});
        }
        self.request(peer, request)
    }
    fn local_id(&self) -> &str;
    fn connected(&self) -> Vec<String>;
}

pub struct Completion {
    pub body: Value,
    pub usage: Value,
}
pub enum Failure {
    Transient,
    Fatal,
}
pub type Response = Pin<Box<dyn Future<Output = Result<Completion, Failure>> + Send>>;

pub trait Bridge: Send + Sync {
    fn invoke(&self, name: String, args: Value) -> Reply;
}
pub type Io<'a> = Pin<Box<dyn Future<Output = Option<Value>> + Send + 'a>>;
pub trait Session: Send {
    fn terminate(&mut self) -> Io<'_>;
    fn next(&mut self) -> Io<'_>;
    fn send(&mut self, input: Value) -> Io<'_>;
}
pub type Launch = Pin<Box<dyn Future<Output = Option<Box<dyn Session>>> + Send>>;
pub trait External: Send + Sync {
    fn launch(&self, id: String, config: Value, bridge: std::sync::Arc<dyn Bridge>) -> Launch;
}
pub trait Driver: Send + Sync {
    fn compile(&self, plan: &Value) -> Option<Vec<u8>>;
    fn request(&self, branch: &str, run: &str, config: &Value, body: Vec<u8>) -> Response;
}
