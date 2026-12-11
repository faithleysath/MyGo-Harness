#![cfg(unix)]

//! POSIX pipe crash lifeline for Unix child process groups.
//!
//! Normal shutdown/cancellation explicitly kills `-pgid`. This module guards the crash case
//! (daemon killed with `SIGKILL` or OOM): a single process-wide pipe keeps its write end open
//! solely in the daemon (`O_CLOEXEC`). Each managed child process group is anchored by a tiny
//! `/bin/sh` watcher whose stdin is the read end; when the daemon disappears, the kernel closes
//! the write end, `read` sees EOF, and the watcher executes `kill -s KILL 0` on its entire group.
//!
//! If `/bin/sh` is unavailable (e.g., distroless containers), spawning degrades gracefully to
//! `None` so callers fall back to `process_group(0)` without failing `proc.exec` or MCP stdio.

use std::{
    io,
    os::unix::process::CommandExt,
    process::{Child, Command, Stdio},
    sync::{Once, OnceLock},
};

use rustix::process::Pid;

const SCRIPT: &str = "while read -r _; do :; done; kill -s KILL 0";
const SHELL: &str = "/bin/sh";

struct Lifeline {
    reader: io::PipeReader,
    _writer: io::PipeWriter,
}

impl Lifeline {
    fn new() -> io::Result<Self> {
        let (reader, writer) = io::pipe()?;
        Ok(Self {
            reader,
            _writer: writer,
        })
    }

    fn spawn_watcher(&self) -> io::Result<Watcher> {
        let child = Command::new(SHELL)
            .args(["-c", SCRIPT])
            .env_clear()
            .current_dir("/")
            .stdin(Stdio::from(self.reader.try_clone()?))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()?;
        Ok(Watcher { child })
    }
}

fn lifeline() -> Option<&'static Lifeline> {
    static LIFELINE: OnceLock<Option<Lifeline>> = OnceLock::new();
    LIFELINE
        .get_or_init(|| match Lifeline::new() {
            Ok(l) => Some(l),
            Err(e) => {
                tracing::warn!(error = %e, "unix crash lifeline pipe unavailable; falling back to direct process groups");
                None
            }
        })
        .as_ref()
}

/// Spawns a lifeline watcher process that becomes the process-group leader for a child tree.
/// Returns `None` if `/bin/sh` or pipe setup is unavailable in this environment.
pub(crate) fn try_watcher() -> Option<Watcher> {
    static WARN_ONCE: Once = Once::new();
    let line = lifeline()?;
    match line.spawn_watcher() {
        Ok(w) => Some(w),
        Err(e) => {
            WARN_ONCE.call_once(|| {
                tracing::warn!(
                    shell = SHELL,
                    error = %e,
                    "unix crash lifeline watcher unavailable; falling back to direct process groups"
                );
            });
            None
        }
    }
}

pub(crate) struct Watcher {
    child: Child,
}

impl Watcher {
    /// Process group ID owned by this watcher (equal to the watcher's PID).
    pub(crate) fn group(&self) -> Pid {
        Pid::from_child(&self.child)
    }

    /// Raw process group ID for `std::os::unix::process::CommandExt::process_group`.
    pub(crate) fn group_raw(&self) -> i32 {
        self.child.id() as i32
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
