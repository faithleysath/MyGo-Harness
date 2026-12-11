use super::live::{
    ByteRing, CommandGuard, CommandPreview, Stream, leading_utf8_continuations,
    trim_trailing_incomplete_utf8,
};
use super::{CapabilityContext, DRAIN_GRACE, OUTPUT_LIMIT, string, timeout};

use serde_json::{Map, Value, json};
use std::{
    io,
    path::{Path, PathBuf},
};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;

fn validate_command(
    app: &crate::App,
    args: &Value,
) -> Result<(String, Vec<String>, PathBuf), String> {
    let program = string(args, "program")?.to_owned();
    let argv = match args.get("args") {
        None => Vec::new(),
        Some(v) => v
            .as_array()
            .ok_or("args must be a string array")?
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or("args must be a string array")
            })
            .collect::<Result<Vec<_>, _>>()?,
    };
    if program.is_empty() || program.contains('\0') || argv.iter().any(|arg| arg.contains('\0')) {
        return Err("invalid program or argument".into());
    }
    let cwd_arg = match args.get("cwd") {
        Some(value) => Some(value.as_str().ok_or("cwd must be a valid path")?),
        None => None,
    };
    let cwd = crate::host_paths::resolve_cwd(app.native.home_dir(), cwd_arg).map_err(|e| {
        if e.to_string() == "cwd must be a valid path" {
            e.to_string()
        } else {
            format!("spawn_failed: {e}")
        }
    })?;
    if let Some(env) = args.get("env") {
        for (k, v) in env.as_object().ok_or("env must be an object")? {
            if k.is_empty()
                || k.contains(['=', '\0'])
                || !v.as_str().is_some_and(|s| !s.contains('\0'))
            {
                return Err("invalid environment name or value".into());
            }
        }
    }
    let _ = timeout(args)?;
    Ok((program, argv, cwd))
}

async fn execute_command_validated(
    app: &crate::App,
    (program, argv): (&str, &[String]),
    cwd: &Path,
    args: &Value,
    stdin: Option<Vec<u8>>,
    cancel: CancellationToken,
    preview: &CommandPreview<'_>,
) -> Result<Value, String> {
    #[cfg(unix)]
    use super::process::execute;
    #[cfg(windows)]
    use super::windows::execute;
    crate::delegation::require_proc_spawn(app)
        .await
        .map_err(|e| e.to_string())?;
    execute(program, argv, cwd, args, stdin, cancel, preview).await
}

struct TempDirCleanup(Option<tempfile::TempDir>);
impl Drop for TempDirCleanup {
    fn drop(&mut self) {
        if let Some(dir) = self.0.take() {
            tokio::task::spawn_blocking(move || drop(dir));
        }
    }
}

struct VfsMountGuard {
    vfs_path: String,
    sync_back: bool,
    cleanup: TempDirCleanup,
    baseline: crate::vfs::MountBaseline,
}

/// Optional `vfsMount`: checks out a distributed VFS subtree to a temp directory, sets `MYGO_VFS_MOUNT`,
/// and defaults `cwd` to that directory when omitted. Shared by both local and remote `proc.exec`.
async fn prepare_vfs_mount(
    app: &crate::App,
    args: &mut Value,
    cwd: &mut PathBuf,
    cancel: &CancellationToken,
) -> Result<Option<VfsMountGuard>, String> {
    let vfs_mount = match args.get("vfsMount") {
        Some(Value::String(p)) if !p.trim().is_empty() => Some((p.trim().to_owned(), true)),
        Some(Value::Object(obj)) => {
            let vp = obj
                .get("vfsPath")
                .or_else(|| obj.get("path"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or("vfsMount object requires nonempty vfsPath")?;
            let sb = obj.get("syncBack").and_then(Value::as_bool).unwrap_or(true);
            Some((vp.to_owned(), sb))
        }
        Some(Value::Null) | None => None,
        Some(_) => return Err("vfsMount must be a string path or { vfsPath, syncBack? }".into()),
    };
    let Some((vfs_path, sync_back)) = vfs_mount else {
        return Ok(None);
    };
    let ctx = crate::delegation::current().map_err(|e| e.to_string())?;
    if !ctx.data_scopes.sessions_read || (sync_back && !ctx.data_scopes.sessions_write) {
        return Err("vfsMount outside delegated workspace scope".into());
    }
    let norm = crate::vfs::normalize_path(&vfs_path).map_err(|e| e.to_string())?;
    // The worker owns cleanup even if the caller drops this future during creation.
    let create = tokio::task::spawn_blocking(|| {
        let mut builder = tempfile::Builder::new();
        builder.prefix("mygo-vfsmount-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        builder.tempdir().map(|dir| TempDirCleanup(Some(dir)))
    });
    let cleanup = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err("vfsMount cancelled".into()),
        result = create => result.map_err(|e| e.to_string())?.map_err(|e| e.to_string())?,
    };
    let tmp_dir = cleanup.0.as_ref().unwrap().path().to_path_buf();
    let baseline = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err("vfsMount cancelled".into()),
        result = crate::vfs::export_mount(app, &norm, &tmp_dir) => result.map_err(|e| e.to_string())?,
    };
    if args
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none()
    {
        *cwd = tmp_dir.clone();
    }
    if let Some(obj) = args.as_object_mut() {
        if !obj.get("env").is_some_and(Value::is_object) {
            obj.insert("env".into(), Value::Object(Map::new()));
        }
        if let Some(em) = obj.get_mut("env").and_then(Value::as_object_mut) {
            em.insert("MYGO_VFS_MOUNT".into(), json!(tmp_dir.to_string_lossy()));
        }
    }
    Ok(Some(VfsMountGuard {
        vfs_path: norm,
        sync_back,
        cleanup,
        baseline,
    }))
}

async fn finalize_vfs_mount(
    app: &crate::App,
    author: String,
    mount_ctx: Option<VfsMountGuard>,
    out: &mut Value,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let Some(VfsMountGuard {
        vfs_path,
        sync_back,
        cleanup,
        baseline,
    }) = mount_ctx
    else {
        return Ok(());
    };
    let interrupted = out
        .get("timed_out")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || out.get("signal").is_some_and(|v| !v.is_null());
    if sync_back && interrupted {
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "vfs_sync".into(),
                json!({ "written": 0, "deleted": 0, "skipped": 0, "skipped_reason": "command_interrupted" }),
            );
        }
    } else if sync_back {
        let ctx = crate::delegation::current()
            .map_err(|e| e.to_string())?
            .checked(app)
            .await
            .map_err(|e| e.to_string())?;
        if !ctx.data_scopes.sessions_write {
            return Err("vfsMount write permission revoked".into());
        }
        let dir = cleanup.0.as_ref().unwrap().path();
        let report = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("vfsMount sync-back cancelled".into()),
            report = crate::vfs::sync_back_mount(app, &vfs_path, dir, baseline, author) => report.map_err(|e| e.to_string())?,
        };
        if report.written > 0 || report.deleted > 0 || report.conflicts > 0 {
            app.db
                .call(move |s| {
                    s.publish_global("vfs.updated", json!({"path": &vfs_path, "op":"sync_back"}));
                    if vfs_path == "/skills" || vfs_path.starts_with("/skills/") {
                        s.publish_global("skills.updated", json!({"path":vfs_path}));
                    }
                    Ok(())
                })
                .await
                .map_err(|e| e.to_string())?;
        }
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "vfs_sync".into(),
                serde_json::to_value(&report).unwrap_or(Value::Null),
            );
        }
    }
    drop(cleanup);
    Ok(())
}

pub(crate) struct PreparedCommand {
    pub(super) program: String,
    argv: Vec<String>,
    pub(crate) cwd: PathBuf,
    args: Value,
    mount: Option<VfsMountGuard>,
}
impl PreparedCommand {
    pub(crate) async fn prepare(
        app: &crate::App,
        mut args: Value,
        cancel: &CancellationToken,
    ) -> Result<Self, String> {
        let (program, argv, mut cwd) = validate_command(app, &args)?;
        let mount = prepare_vfs_mount(app, &mut args, &mut cwd, cancel).await?;
        Ok(Self {
            program,
            argv,
            cwd,
            args,
            mount,
        })
    }
    pub(crate) async fn execute(
        self,
        app: &crate::App,
        author: String,
        stdin: Option<Vec<u8>>,
        cancel: CancellationToken,
        preview: &CommandPreview<'_>,
    ) -> Result<Value, String> {
        let mut output = execute_command_validated(
            app,
            (&self.program, &self.argv),
            &self.cwd,
            &self.args,
            stdin,
            cancel.clone(),
            preview,
        )
        .await?;
        finalize_vfs_mount(app, author, self.mount, &mut output, &cancel).await?;
        Ok(output)
    }
}
pub(super) async fn command_local(
    host: &CapabilityContext,
    node_name: &str,
    args: Value,
    stdin: Option<Vec<u8>>,
) -> Result<Value, String> {
    let command = PreparedCommand::prepare(&host.app, args, &host.cancel).await?;
    let guard = CommandGuard::start(
        &host.live,
        node_name,
        &command.program,
        command.cwd.to_str(),
    );
    command
        .execute(
            &host.app,
            crate::principal::task_media(host.origin),
            stdin,
            host.cancel.clone(),
            &CommandPreview::Local(&guard),
        )
        .await
}

pub(super) async fn drain(
    mut reader: impl AsyncRead + Unpin,
    finished: &CancellationToken,
    preview: Option<(&CommandPreview<'_>, Stream)>,
) -> io::Result<(String, bool)> {
    const HEAD_LIMIT: usize = 256 * 1024;
    const TAIL_LIMIT: usize = OUTPUT_LIMIT - HEAD_LIMIT;
    let deadline = async {
        finished.cancelled().await;
        tokio::time::sleep(DRAIN_GRACE).await;
    };
    tokio::pin!(deadline);
    let mut head = Vec::new();
    let mut tail = ByteRing::<TAIL_LIMIT>::default();
    let mut timed_out_drain = false;
    let mut chunk = vec![0u8; 8192];
    loop {
        let n = tokio::select! {
            biased;
            _ = &mut deadline => { timed_out_drain = true; break; }
            n = reader.read(&mut chunk) => n?,
        };
        if n == 0 {
            break;
        }
        if let Some((command, stream)) = &preview {
            command.append(stream, &chunk[..n]);
        }
        let mut slice = &chunk[..n];
        if head.len() < HEAD_LIMIT {
            let take = slice.len().min(HEAD_LIMIT - head.len());
            head.extend_from_slice(&slice[..take]);
            slice = &slice[take..];
        }
        if !slice.is_empty() {
            tail.push(slice);
        }
    }
    let mut dropped = tail.dropped();
    if dropped == 0 {
        head.extend(tail.into_vec());
        let text = String::from_utf8(head)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
        return Ok((text, timed_out_drain));
    }
    let tail_bytes = tail.make_contiguous();
    let skip_tail = leading_utf8_continuations(tail_bytes);
    dropped = dropped.saturating_add(skip_tail as u64);
    let head_end = trim_trailing_incomplete_utf8(&head);
    dropped = dropped.saturating_add((head.len() - head_end) as u64);
    let out = format!(
        "{}\n... [truncated {dropped} bytes] ...\n{}",
        String::from_utf8_lossy(&head[..head_end]),
        String::from_utf8_lossy(&tail_bytes[skip_tail..])
    );
    Ok((out, true))
}
