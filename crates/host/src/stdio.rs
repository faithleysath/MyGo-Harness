use std::{collections::BTreeMap, io};

pub use platform::{Child, Stderr, Stdin, Stdout, spawn};

#[derive(Clone)]
pub struct StdioConfig {
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
}

#[cfg(unix)]
mod platform {
    use super::*;
    use rustix::process::Pid;
    use std::process::Stdio;
    use tokio::{
        process::{ChildStderr, ChildStdin, ChildStdout, Command},
        signal::unix::{SignalKind, signal},
    };

    pub type Stdout = ChildStdout;
    pub type Stdin = ChildStdin;
    pub type Stderr = ChildStderr;

    pub struct Child {
        inner: Option<std::process::Child>,
        child_pid: Pid,
        pgid: Pid,
        watcher: Option<crate::proc_cage::Watcher>,
        exits: tokio::signal::unix::Signal,
    }
    impl Child {
        pub fn pid(&self) -> Option<u32> {
            self.inner.as_ref().map(std::process::Child::id)
        }
    }
    pub fn spawn(
        config: StdioConfig,
        resolved_cwd: std::path::PathBuf,
    ) -> io::Result<(Child, Stdout, Stdin, Stderr)> {
        let mut cmd = Command::new(config.command);
        // Keep executable lookup and OS runtime paths; never inherit the daemon's secret environment.
        cmd.env_clear();
        for name in ["PATH", "HOME", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL"] {
            if let Some(value) = std::env::var_os(name) {
                cmd.env(name, value);
            }
        }
        cmd.args(config.args).envs(config.env);
        cmd.current_dir(resolved_cwd);
        // Capture stderr into a bounded nonblocking ring buffer so startup crashes remain diagnosable.
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let exits = signal(SignalKind::child())?;
        let watcher = crate::proc_cage::try_watcher();
        let group_raw = watcher
            .as_ref()
            .map_or(0, crate::proc_cage::Watcher::group_raw);
        let inner = cmd.process_group(group_raw).as_std_mut().spawn()?;
        let child_pid = Pid::from_child(&inner);
        let pgid = watcher
            .as_ref()
            .map_or(child_pid, crate::proc_cage::Watcher::group);
        let mut guard = Child {
            inner: Some(inner),
            child_pid,
            pgid,
            watcher,
            exits,
        };
        // Own the process group before the fallible registrations with the async reactor.
        let child = guard.inner.as_mut().unwrap();
        let stdout = ChildStdout::from_std(
            child
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("stdio stdout unavailable"))?,
        )?;
        let stdin = ChildStdin::from_std(
            child
                .stdin
                .take()
                .ok_or_else(|| io::Error::other("stdio stdin unavailable"))?,
        )?;
        let stderr = ChildStderr::from_std(
            child
                .stderr
                .take()
                .ok_or_else(|| io::Error::other("stdio stderr unavailable"))?,
        )?;
        Ok((guard, stdout, stdin, stderr))
    }
    impl Child {
        pub async fn leader_exit(&mut self) -> io::Result<()> {
            crate::proc_cage::observe_exit(self.child_pid, &mut self.exits).await
        }
        pub async fn finish(&mut self) -> io::Result<()> {
            if let Some(child) = self.inner.take() {
                crate::proc_cage::reap_group(child, self.pgid, self.watcher.take())
                    .await
                    .map_err(io::Error::other)??;
            }
            Ok(())
        }
    }
    impl Drop for Child {
        fn drop(&mut self) {
            let watcher = self.watcher.take();
            if let Some(child) = self.inner.take() {
                drop(crate::proc_cage::reap_group(child, self.pgid, watcher));
            } else if let Some(watcher) = watcher {
                tokio::task::spawn_blocking(move || drop(watcher));
            }
        }
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::ffi::OsString;
    use tokio::net::windows::named_pipe::NamedPipeServer;

    pub type Stdout = NamedPipeServer;
    pub type Stdin = NamedPipeServer;
    pub type Stderr = NamedPipeServer;

    pub struct Child {
        inner: crate::proc_cage::JobProcess,
    }
    impl Child {
        pub fn pid(&self) -> Option<u32> {
            None
        }
    }

    pub fn spawn(
        config: StdioConfig,
        resolved_cwd: std::path::PathBuf,
    ) -> io::Result<(Child, Stdout, Stdin, Stderr)> {
        if std::path::Path::new(config.command.trim_end_matches([' ', '.']))
            .extension()
            .is_some_and(|s| s.eq_ignore_ascii_case("cmd") || s.eq_ignore_ascii_case("bat"))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "stdio requires a native executable",
            ));
        }
        // Keep executable lookup and OS runtime paths; never inherit the daemon's secret environment.
        // Put explicit overrides ahead of inherited keys so Windows case-insensitive dedup keeps overrides.
        let mut env_entries: Vec<(OsString, OsString)> = config
            .env
            .into_iter()
            .map(|(k, v)| (OsString::from(k), OsString::from(v)))
            .collect();
        for name in ["PATH", "USERPROFILE", "SystemRoot", "WINDIR", "TMP", "TEMP"] {
            if let Some(value) = std::env::var_os(name) {
                env_entries.push((OsString::from(name), value));
            }
        }
        let (inner, stdout, stdin, stderr) = crate::proc_cage::spawn_stdio_in_job(
            &config.command,
            &config.args,
            &resolved_cwd,
            env_entries,
        )?;
        Ok((Child { inner }, stdout, stdin, stderr))
    }

    impl Child {
        pub async fn leader_exit(&mut self) -> io::Result<()> {
            self.inner.wait_exit().await
        }

        pub async fn finish(&mut self) -> io::Result<()> {
            self.inner.terminate().await
        }
    }
}
