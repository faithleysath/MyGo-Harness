use super::{
    CapabilityContext,
    live::{CommandGuard, CommandPreview},
};
use mygo_host::Command;
use serde_json::{Value, json};
use std::path::Path;
use tokio_util::sync::CancellationToken;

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
    command: &mut Command,
    cancel: &CancellationToken,
) -> Result<Option<VfsMountGuard>, String> {
    let vfs_mount = match command.mount_option() {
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
    command.set_mount(&tmp_dir);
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
        let ctx = crate::delegation::checked_current(app)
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
    command: Command,
    mount: Option<VfsMountGuard>,
}
impl PreparedCommand {
    pub(crate) fn cwd(&self) -> &Path {
        self.command.cwd()
    }
    pub(crate) async fn prepare(
        app: &crate::App,
        args: Value,
        cancel: &CancellationToken,
    ) -> Result<Self, String> {
        let mut command = Command::validate(app.native.home_dir(), args)?;
        let mount = prepare_vfs_mount(app, &mut command, cancel).await?;
        Ok(Self { command, mount })
    }
    pub(crate) async fn execute(
        self,
        app: &crate::App,
        author: String,
        stdin: Option<Vec<u8>>,
        cancel: CancellationToken,
        preview: &CommandPreview<'_>,
    ) -> Result<Value, String> {
        crate::delegation::require_proc_spawn(app)
            .await
            .map_err(|e| e.to_string())?;
        let mut output = self.command.execute(stdin, cancel.clone(), preview).await?;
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
    let prepared = PreparedCommand::prepare(&host.app, args, &host.cancel).await?;
    let guard = CommandGuard::start(
        &host.live,
        node_name,
        prepared.command.program(),
        prepared.cwd().to_str(),
    );
    prepared
        .execute(
            &host.app,
            crate::principal::task_media(host.origin),
            stdin,
            host.cancel.clone(),
            &CommandPreview::Local(&guard),
        )
        .await
}
