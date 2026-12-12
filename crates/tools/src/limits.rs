use std::time::Duration;

const MIB: usize = 1024 * 1024;

pub const FRONT_WAIT: Duration = Duration::from_secs(90);
pub const MEMORY_BYTES: usize = 96 * MIB;
pub const STACK_BYTES: usize = 256 * 1024;
pub const HOST_CALLS: usize = 16;
pub const STREAMS_PER_TASK: usize = 16;
pub const GLOBAL_IO_SLOTS: usize = 32;
pub const BODY_LIMIT: usize = 8 * MIB;
pub const TOOL_RESULT_TEXT_BYTES: usize = 256 * 1024;
pub const TASK_BYTES: usize = 52 * MIB;
pub const MAX_ATTACHMENT_BYTES: usize = mygo_types::MAX_BLOB_BYTES;
