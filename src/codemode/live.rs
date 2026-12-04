use std::{
    borrow::Cow,
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, OnceLock},
};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use tokio::{sync::Notify, time::Instant};

#[derive(Default)]
pub(super) struct ByteRing<const LIMIT: usize> {
    bytes: VecDeque<u8>,
    dropped: u64,
    preview: OnceLock<String>,
}

impl<const LIMIT: usize> Clone for ByteRing<LIMIT> {
    fn clone(&self) -> Self {
        Self {
            bytes: self.bytes.clone(),
            dropped: self.dropped,
            preview: OnceLock::new(),
        }
    }
}

impl<const LIMIT: usize> ByteRing<LIMIT> {
    pub fn push(&mut self, chunk: &[u8]) {
        self.preview.take();
        if chunk.len() >= LIMIT {
            let excess = chunk.len() - LIMIT;
            self.dropped = self
                .dropped
                .saturating_add(self.bytes.len() as u64 + excess as u64);
            self.bytes.clear();
            self.bytes.extend(&chunk[excess..]);
        } else {
            let over = (self.bytes.len() + chunk.len()).saturating_sub(LIMIT);
            if over > 0 {
                self.bytes.drain(..over);
                self.dropped = self.dropped.saturating_add(over as u64);
            }
            self.bytes.extend(chunk);
        }
    }

    pub fn push_with_dropped(&mut self, dropped: u64, chunk: &[u8]) {
        if dropped > 0 {
            self.dropped = self
                .dropped
                .saturating_add(self.bytes.len() as u64)
                .saturating_add(dropped);
            self.bytes.clear();
        }
        self.push(chunk);
    }

    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    pub fn total(&self) -> u64 {
        self.dropped.saturating_add(self.bytes.len() as u64)
    }

    pub fn truncated(&self) -> bool {
        self.dropped > 0
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.dropped == 0
    }

    pub fn take(&mut self) -> (u64, Vec<u8>) {
        self.preview.take();
        let dropped = std::mem::take(&mut self.dropped);
        let bytes = self.bytes.drain(..).collect();
        (dropped, bytes)
    }

    pub fn make_contiguous(&mut self) -> &[u8] {
        self.bytes.make_contiguous()
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.bytes.into()
    }

    pub fn text(&self) -> &str {
        self.preview.get_or_init(|| {
            let (a, b) = self.bytes.as_slices();
            let joined;
            let bytes = if b.is_empty() {
                a
            } else {
                joined = [a, b].concat();
                &joined
            };
            let skip = if self.truncated() {
                leading_utf8_continuations(bytes)
            } else {
                0
            };
            String::from_utf8_lossy(&bytes[skip..]).into_owned()
        })
    }
}

pub(super) fn leading_utf8_continuations(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .take(3)
        .take_while(|b| **b & 0xc0 == 0x80)
        .count()
}

pub(super) fn trim_trailing_incomplete_utf8(bytes: &[u8]) -> usize {
    let mut i = bytes.len();
    while i > 0 && bytes.len() - i <= 3 && (bytes[i - 1] & 0xc0) == 0x80 {
        i -= 1;
    }
    if i > 0 && bytes[i - 1] >= 0xc0 {
        let lead_idx = i - 1;
        let b = bytes[lead_idx];
        let width = if b < 0xe0 {
            2
        } else if b < 0xf0 {
            3
        } else if b < 0xf8 {
            4
        } else {
            0
        };
        if width > bytes.len() - lead_idx {
            return lead_idx;
        }
    }
    bytes.len()
}

#[derive(PartialEq, Eq)]
pub(super) struct ProgressFingerprint {
    stopping: bool,
    background: bool,
    deadline: Instant,
    console_epoch: u64,
    console_bytes: u64,
    completed_commands: u64,
    commands: Vec<(u64, u64, u64)>,
    last_mcp_id: u64,
    mcp_calls: Vec<(u64, Cow<'static, str>)>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct JsMemorySnapshot {
    pub malloc_size: i64,
    pub malloc_limit: i64,
    pub memory_used_size: i64,
    pub obj_count: i64,
    pub str_size: i64,
    pub atom_count: i64,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct HostCallCounts {
    pub fs: u64,
    pub http: u64,
    pub proc: u64,
    pub mcp: u64,
    pub mygo: u64,
    pub io_bytes: u64,
}

#[derive(Default)]
pub(crate) struct LiveState {
    console_epoch: u64,
    console: Arc<ByteRing<{ 256 * 1024 }>>,
    has_line: bool,
    commands: BTreeMap<u64, Arc<Command>>,
    next_command: u64,
    completed_commands: u64,
    mcp_calls: BTreeMap<u64, Arc<McpCall>>,
    next_mcp_call: u64,
    pub(crate) js_memory: Option<JsMemorySnapshot>,
    pub(crate) io_slots_used: usize,
    pub(crate) host_calls: HostCallCounts,
}

impl LiveState {
    pub fn log(&mut self, line: Option<&[u8]>) {
        if let Some(line) = line {
            let console = Arc::make_mut(&mut self.console);
            if self.has_line {
                console.push(b"\n");
            }
            console.push(line);
            self.has_line = true;
        } else {
            self.console_epoch += u64::from(self.has_line);
            self.console = Arc::default();
            self.has_line = false;
        }
    }

    pub fn console_output(&self, include_whitespace: bool) -> Option<String> {
        let text = self.console.text();
        if text.is_empty() || (!include_whitespace && text.trim().is_empty()) {
            return None;
        }
        Some(if self.console.truncated() {
            format!("[console truncated to latest 256 KiB]\n{text}")
        } else {
            text.to_owned()
        })
    }

    pub(super) fn fingerprint(
        &self,
        stopping: bool,
        background: bool,
        deadline: Instant,
    ) -> ProgressFingerprint {
        ProgressFingerprint {
            stopping,
            background,
            deadline,
            console_epoch: self.console_epoch,
            console_bytes: self.console.total(),
            completed_commands: self.completed_commands,
            commands: self
                .commands
                .iter()
                .map(|(&id, c)| (id, c.stdout.total(), c.stderr.total()))
                .collect(),
            last_mcp_id: self.next_mcp_call,
            mcp_calls: self
                .mcp_calls
                .iter()
                .map(|(&id, c)| (id, c.phase.clone()))
                .collect(),
        }
    }

    pub(super) fn snapshot(&self) -> LiveSnapshot {
        LiveSnapshot {
            console: self.console.clone(),
            commands: self
                .commands
                .iter()
                .map(|(id, c)| (*id, c.clone()))
                .collect(),
            mcp_calls: self
                .mcp_calls
                .iter()
                .map(|(id, c)| (*id, c.clone()))
                .collect(),
            completed_commands: self.completed_commands,
            io_slots_used: self.io_slots_used,
            host_calls: self.host_calls,
            js_memory: self.js_memory,
        }
    }

    pub(crate) fn record_host_call(&mut self, op: &str, bytes: u64) {
        if op.starts_with("fs.") {
            self.host_calls.fs = self.host_calls.fs.saturating_add(1);
        } else if op.starts_with("http.") {
            self.host_calls.http = self.host_calls.http.saturating_add(1);
        } else if op.starts_with("proc.") {
            self.host_calls.proc = self.host_calls.proc.saturating_add(1);
        } else if op.starts_with("mcp.") {
            self.host_calls.mcp = self.host_calls.mcp.saturating_add(1);
        } else if op.starts_with("mygo.") {
            self.host_calls.mygo = self.host_calls.mygo.saturating_add(1);
        }
        self.host_calls.io_bytes = self.host_calls.io_bytes.saturating_add(bytes);
    }
}

pub(super) struct LiveSnapshot {
    console: Arc<ByteRing<{ 256 * 1024 }>>,
    commands: Vec<(u64, Arc<Command>)>,
    mcp_calls: Vec<(u64, Arc<McpCall>)>,
    completed_commands: u64,
    io_slots_used: usize,
    host_calls: HostCallCounts,
    js_memory: Option<JsMemorySnapshot>,
}

impl LiveSnapshot {
    pub(super) fn write(&self, info: &mut Value, include_output: bool) {
        info["console"] = json!({
            "total_bytes": self.console.total(),
            "truncated": self.console.truncated(),
        });
        if include_output {
            info["console"]["output"] = json!(self.console.text());
        }
        info["running_mcp_calls"] = Value::Array(self.mcp_calls.iter().map(|(id, call)| json!({
            "id": id, "node": call.node, "server": call.server, "operation": call.operation, "tool": call.tool,
            "phase": call.phase, "elapsed_ms": call.started.elapsed().as_millis(),
        })).collect());
        info["completed_commands"] = json!(self.completed_commands);
        info["running_commands"] = Value::Array(self.commands.iter().map(|(id, c)| {
            let mut command = json!({
                "id": id, "node": c.node, "program": c.program, "cwd": c.cwd,
                "started_at": c.started_at.to_rfc3339(), "elapsed_ms": c.started.elapsed().as_millis(),
                "stdout_bytes": c.stdout.total(), "stdout_truncated": c.stdout.truncated(),
                "stderr_bytes": c.stderr.total(), "stderr_truncated": c.stderr.truncated(),
            });
            if include_output {
                command["stdout"] = json!(c.stdout.text());
                command["stderr"] = json!(c.stderr.text());
            }
            command
        }).collect());
        info["io_slots_used"] = json!(self.io_slots_used);
        info["io_slots_limit"] = json!(16);
        info["host_calls"] = json!({
            "fs": self.host_calls.fs,
            "http": self.host_calls.http,
            "proc": self.host_calls.proc,
            "mcp": self.host_calls.mcp,
            "mygo": self.host_calls.mygo,
            "io_bytes": self.host_calls.io_bytes,
        });
        if let Some(mem) = self.js_memory {
            info["js_memory"] = json!({
                "malloc_size": mem.malloc_size,
                "malloc_limit": mem.malloc_limit,
                "memory_used_size": mem.memory_used_size,
                "obj_count": mem.obj_count,
                "str_size": mem.str_size,
                "atom_count": mem.atom_count,
            });
        }
    }
}

#[derive(Clone)]
struct McpCall {
    node: String,
    server: Option<String>,
    operation: String,
    tool: Option<String>,
    phase: Cow<'static, str>,
    started: Instant,
}

pub(crate) struct McpGuard<'a> {
    live: &'a Mutex<LiveState>,
    id: u64,
}

impl<'a> McpGuard<'a> {
    pub fn start(live: &'a Mutex<LiveState>, node: &str, operation: &str, args: &Value) -> Self {
        // Resource URIs, prompt arguments, tool inputs and pagination cursors can contain credentials.
        let name = |field: &str| {
            args[field].as_str().map(|s| {
                if s.len() > 256 {
                    "…".to_owned()
                } else {
                    s.to_owned()
                }
            })
        };
        let call = McpCall {
            node: node.to_owned(),
            server: name("server"),
            operation: operation.to_owned(),
            tool: if operation == "mcp.call" {
                name("tool")
            } else {
                None
            },
            phase: Cow::Borrowed("looking_up"),
            started: Instant::now(),
        };
        let mut state = live.lock().unwrap();
        state.next_mcp_call += 1;
        let id = state.next_mcp_call;
        state.mcp_calls.insert(id, Arc::new(call));
        Self { live, id }
    }

    pub fn set_phase(&self, phase: impl Into<Cow<'static, str>>) {
        let mut state = self.live.lock().unwrap();
        let call = state
            .mcp_calls
            .get_mut(&self.id)
            .expect("registered MCP call");
        Arc::make_mut(call).phase = phase.into();
    }
}

impl Drop for McpGuard<'_> {
    fn drop(&mut self) {
        self.live.lock().unwrap().mcp_calls.remove(&self.id);
    }
}

#[derive(Clone)]
struct Command {
    node: String,
    program: String,
    cwd: Option<String>,
    started: Instant,
    started_at: DateTime<Utc>,
    stdout: Arc<ByteRing<{ 64 * 1024 }>>,
    stderr: Arc<ByteRing<{ 64 * 1024 }>>,
}

pub(crate) enum Stream {
    Stdout,
    Stderr,
}

pub(crate) struct CommandGuard<'a> {
    live: &'a Mutex<LiveState>,
    id: u64,
}

impl<'a> CommandGuard<'a> {
    pub fn start(
        live: &'a Mutex<LiveState>,
        node: &str,
        program: &str,
        cwd: Option<&str>,
    ) -> Self {
        let command = Command {
            node: node.to_owned(),
            program: program.to_owned(),
            cwd: cwd.map(str::to_owned),
            started: Instant::now(),
            started_at: Utc::now(),
            stdout: Arc::default(),
            stderr: Arc::default(),
        };
        let mut state = live.lock().unwrap();
        state.next_command += 1;
        let id = state.next_command;
        state.commands.insert(id, Arc::new(command));
        Self { live, id }
    }

    pub fn set_cwd(&self, cwd: String) {
        let mut live = self.live.lock().unwrap();
        if let Some(command) = live.commands.get_mut(&self.id) {
            Arc::make_mut(command).cwd = Some(cwd);
        }
    }

    pub fn append(&self, stream: &Stream, chunk: &[u8]) {
        self.append_with_dropped(stream, 0, chunk);
    }

    pub fn append_with_dropped(&self, stream: &Stream, dropped: u64, chunk: &[u8]) {
        let mut live = self.live.lock().unwrap();
        let command = live.commands.get_mut(&self.id).expect("registered command");
        let command = Arc::make_mut(command);
        let ring = match stream {
            Stream::Stdout => &mut command.stdout,
            Stream::Stderr => &mut command.stderr,
        };
        Arc::make_mut(ring).push_with_dropped(dropped, chunk);
    }
}

impl Drop for CommandGuard<'_> {
    fn drop(&mut self) {
        let mut live = self.live.lock().unwrap();
        live.commands.remove(&self.id);
        live.completed_commands += 1;
    }
}

#[derive(Default)]
struct PendingProgress {
    stdout: ByteRing<{ 64 * 1024 }>,
    stderr: ByteRing<{ 64 * 1024 }>,
}

#[derive(Default)]
pub(crate) struct RemoteCommandProgress {
    pending: Mutex<PendingProgress>,
    notify: Notify,
}

impl RemoteCommandProgress {
    pub fn append(&self, stream: &Stream, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        {
            let mut pending = self.pending.lock().unwrap();
            match stream {
                Stream::Stdout => pending.stdout.push(chunk),
                Stream::Stderr => pending.stderr.push(chunk),
            }
        }
        self.notify.notify_one();
    }

    pub fn drain(&self) -> (u64, Vec<u8>, u64, Vec<u8>) {
        let mut pending = self.pending.lock().unwrap();
        let (out_d, out_b) = pending.stdout.take();
        let (err_d, err_b) = pending.stderr.take();
        (out_d, out_b, err_d, err_b)
    }

    pub fn has_pending(&self) -> bool {
        let pending = self.pending.lock().unwrap();
        !pending.stdout.is_empty() || !pending.stderr.is_empty()
    }

    pub async fn wait_pending(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.has_pending() {
            notified.await;
        }
    }
}

pub(crate) enum CommandPreview<'a> {
    Local(&'a CommandGuard<'a>),
    Remote(&'a RemoteCommandProgress),
}

impl CommandPreview<'_> {
    pub fn append(&self, stream: &Stream, chunk: &[u8]) {
        match self {
            Self::Local(guard) => guard.append(stream, chunk),
            Self::Remote(remote) => remote.append(stream, chunk),
        }
    }
}
