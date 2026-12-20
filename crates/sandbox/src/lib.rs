mod js_runtime;
mod output;
mod vm;

use mygo_foundation::output::OutputBlob;
pub use output::Blocks;
pub use vm::{Pool, io_slots_stats};

use mygo_foundation::id::EntryId;
use mygo_foundation::{HostError, JsMemorySnapshot, Reply};
use serde_json::Value;

pub struct Outcome<B> {
    pub error: Option<String>,
    pub output: Blocks<B>,
}

impl<B> Outcome<B> {
    pub fn failed(error: String) -> Self {
        Self {
            error: Some(error),
            output: Blocks::default(),
        }
    }
}

pub struct Identity<'a> {
    pub branch: EntryId,
    pub canvas: &'a str,
    pub directory: &'a str,
    pub task: Option<String>,
}

pub enum Request<B> {
    Io {
        op: String,
        args: Value,
        data: Option<Vec<u8>>,
        counted: bool,
    },
    Emit(Blocks<B>),
    Detach(Blocks<B>),
}

pub trait Host: Send + Sync + 'static {
    type Blob: OutputBlob;
    /// Holds admission capacity through cleanup, even if the caller stops waiting.
    type Permit: Send + 'static;

    fn backend(&self) -> Option<&Value> {
        None
    }
    fn identity(&self) -> Identity<'_>;
    /// Runs on the submitting executor. Recheck the access scope before each request.
    fn call(
        &self,
        request: Request<Self::Blob>,
    ) -> impl Future<Output = Result<Reply, HostError>> + Send;
    fn close(&self, id: u32);
    fn log(&self, line: Option<&[u8]>);
    fn console_output(&self, failed: bool) -> Option<String>;
    fn memory_usage(&self, usage: JsMemorySnapshot);
}
