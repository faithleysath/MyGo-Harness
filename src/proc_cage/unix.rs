use super::Watcher;
#[cfg(target_vendor = "apple")]
use rustix::process::test_kill_process_group;
use rustix::{
    io::Errno,
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid},
};
use std::{
    io,
    process::{Child, ExitStatus},
};
pub(crate) async fn observe_exit(
    pid: Pid,
    exits: &mut tokio::signal::unix::Signal,
) -> io::Result<()> {
    let flags = WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG;
    loop {
        match waitid(WaitId::Pid(pid), flags) {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {
                exits
                    .recv()
                    .await
                    .ok_or_else(|| io::Error::other("SIGCHLD listener closed"))?;
            }
            Err(Errno::INTR) => continue,
            Err(e) => return Err(e.into()),
        }
    }
}

// Signal while the leader is still waitable. Dropping the JoinHandle leaves its reap running.
pub(crate) fn reap_group(
    mut child: Child,
    pgid: Pid,
    watcher: Option<Watcher>,
) -> tokio::task::JoinHandle<io::Result<ExitStatus>> {
    let killed = kill_process_group(pgid, Signal::KILL);
    tokio::task::spawn_blocking(move || {
        let status = child
            .wait()
            .map_err(|e| io::Error::other(format!("wait_failed: {e}")))?;
        drop(watcher);
        match killed {
            Ok(()) | Err(Errno::SRCH) => Ok(status),
            // Darwin can report EPERM when only the zombie leader remains.
            #[cfg(target_vendor = "apple")]
            Err(Errno::PERM) if test_kill_process_group(pgid) == Err(Errno::SRCH) => Ok(status),
            Err(e) => Err(io::Error::other(format!("group_cleanup_failed: {e}"))),
        }
    })
}
