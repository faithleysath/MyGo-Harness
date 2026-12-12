mod action;
mod definitions;
mod host;
pub mod limits;
pub mod output;
mod pairs;

pub use action::{Action, ActionError, Script};
pub use definitions::{definitions, strict_definitions};
pub use host::{HostError, JsMemorySnapshot, Reply, StdioConfig};
pub use pairs::{PairError, ToolPairs};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapPrimitive {
    Fs,
    Http,
    Proc,
    Mcp,
    MygoApi,
}

impl CapPrimitive {
    pub fn from_method(method: &str) -> Option<Self> {
        if method.starts_with("fs.") {
            Some(Self::Fs)
        } else if method == "http.request" {
            Some(Self::Http)
        } else if method == "proc.exec" {
            Some(Self::Proc)
        } else if method.starts_with("mcp.") {
            Some(Self::Mcp)
        } else if method == "mygo.request" {
            Some(Self::MygoApi)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fs => "fs",
            Self::Http => "http",
            Self::Proc => "proc",
            Self::Mcp => "mcp",
            Self::MygoApi => "mygo_api",
        }
    }
}

pub fn is_vfs_read(op: &str) -> bool {
    matches!(
        op,
        "vfs.read" | "vfs.stat" | "vfs.list" | "vfs.glob" | "vfs.render" | "vfs.snapshots"
    )
}
