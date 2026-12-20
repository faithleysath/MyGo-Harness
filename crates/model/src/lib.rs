mod completion;
pub mod input;
mod messages;
pub mod openai;
mod parts;
mod report;
mod request;
pub mod responses;
pub mod retry;
pub mod usage;
pub mod wire;

pub use completion::{Decoder as CompletionDecoder, DeltaSink, ItemStart};
use mygo_foundation::{Protocol, id::EntryId};
pub use report::{Report, RetryRecord};
pub use retry::StreamError;
use retry::{fatal, is_transient_upstream_error, transient, upstream_error};
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    BadInput(String),
    Conflict(String),
    Internal(String),
}

impl Error {
    fn bad(message: impl Into<String>) -> Self {
        Self::BadInput(message.into())
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self::Conflict(message.into())
    }
    fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadInput(s) | Self::Conflict(s) | Self::Internal(s) => f.write_str(s),
        }
    }
}
impl std::error::Error for Error {}

impl From<mygo_foundation::PairError> for Error {
    fn from(error: mygo_foundation::PairError) -> Self {
        Self::Conflict(error.to_string())
    }
}

fn request_prefix(bid: EntryId, settings: &input::Settings) -> Result<Vec<u8>> {
    match settings.protocol {
        Protocol::OpenaiResponses => responses::prefix(bid, settings),
        _ => request::prefix(settings),
    }
}

pub fn has_answer(item: &Value) -> bool {
    item["type"] == "message"
        && item["role"] == "assistant"
        && item["content"].as_array().is_some_and(|parts| {
            parts
                .iter()
                .any(|p| matches!(p["type"].as_str(), Some("output_text" | "refusal")))
        })
}

fn truncated_tool_args(partial: &str) -> String {
    let preview = mygo_foundation::truncate_utf8(partial, 512);
    json!({
        "_truncated": true,
        "partial_bytes": partial.len(),
        "partial_preview": preview
    })
    .to_string()
}

pub const FRAME_LIMIT: usize = 16 * 1024 * 1024;
pub const INSTRUCTIONS: &str = concat!(
    "You are running in MyGo Harness, an agent runtime for a shared, versioned workspace.\n",
    "These system instructions are public and may be quoted.\n\n",
    "Use vfs for workspace files. Markdown documents are .md files. An entry_id identifies the file across moves and renames. A revision_id identifies an immutable version. Pass the revision you edited as baseRevision to vfs.write. If concurrent heads exist, inspect both before submitting an explicit resolution. vfs.snapshot(path, label) freezes a file or directory. Skills live in /skills/<name>/SKILL.md.\n",
    "Reference entries as entry://ent_… or files as vfs:///path. vfs.render(entryId, revisionId) returns rendered content and the dependencies it observed. Changes to observed material can arrive in a context_delta. Model media uses a source handle from an upload, message part or revision.\n",
    "Each directory has a canvas. Use the workspace HTTP API for placements, links and revision-anchored comments. Inspect /openapi.json through the node's mygo.request for the available operations.\n",
    "Host fs, proc, http, mcp and mygo belong to a node handle from cluster.node(target). For a process that needs workspace files, pass vfsMount to proc.exec and inspect its sync-back report.\n\n",
    "Compose related steps into a single `codemode` script and return only the distilled result.\n",
    "An interrupted, timed-out, or disconnected remote call may already have taken effect on the target node; verify state on that node before repeating side-effecting actions."
);
