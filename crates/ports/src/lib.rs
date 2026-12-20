use serde_json::Value;
use std::pin::Pin;

pub struct Completion {
    pub body: Value,
    pub usage: Value,
}
pub enum Failure {
    Transient,
    Fatal,
}
pub type Response = Pin<Box<dyn Future<Output = Result<Completion, Failure>> + Send>>;

pub trait Driver: Send + Sync {
    fn compile(&self, plan: &Value) -> Option<Vec<u8>>;
    fn request(&self, branch: &str, run: &str, config: &Value, body: Vec<u8>) -> Response;
}
