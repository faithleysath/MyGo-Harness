use crate::{App, Error, Json, Query, Result, update::config::ReleaseSettings};
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use crate::{
    install::Scope,
    service,
    update::{self, config::release_sources, release::UpdateCheck},
};
use axum::{
    Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::sync::{
    Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use std::time::{Duration, Instant};

const EMBEDDED_CHANGELOG_LZ4: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/CHANGELOG.md.lz4"));
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
const UPDATE_CACHE_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Debug, Serialize)]
pub struct UpdateJobStatus {
    pub phase: String,
    pub target_version: Option<String>,
    pub message: Option<String>,
    pub error: Option<String>,
    pub updated_at: i64,
}

impl Default for UpdateJobStatus {
    fn default() -> Self {
        Self {
            phase: "idle".into(),
            target_version: None,
            message: None,
            error: None,
            updated_at: 0,
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
struct CachedCheck {
    key: (String, String),
    fetched_at: Instant,
    data: UpdateCheck,
}

pub struct SystemState {
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    update_cache: tokio::sync::Mutex<Option<CachedCheck>>,
    status: Mutex<UpdateJobStatus>,
    busy: AtomicBool,
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    scope: OnceLock<Option<Scope>>,
}

impl Default for SystemState {
    fn default() -> Self {
        Self {
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            update_cache: tokio::sync::Mutex::new(None),
            status: Mutex::new(UpdateJobStatus::default()),
            busy: AtomicBool::new(false),
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            scope: OnceLock::new(),
        }
    }
}

impl SystemState {
    fn current_status(&self) -> UpdateJobStatus {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn set_phase(
        &self,
        app: &App,
        phase: &str,
        target_version: Option<String>,
        message: Option<String>,
        error: Option<String>,
    ) -> UpdateJobStatus {
        let status = UpdateJobStatus {
            phase: phase.into(),
            target_version,
            message,
            error,
            updated_at: crate::utc::now_ms(),
        };
        *self.status.lock().unwrap_or_else(|e| e.into_inner()) = status.clone();
        app.streams
            .publish_global_serializable("system.update", &status);
        status
    }

    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    fn try_claim_busy(&self, app: &App, conflict_msg: &'static str) -> Result<BusyGuard> {
        if self
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Error::conflict(conflict_msg));
        }
        Ok(BusyGuard::new(app.clone()))
    }

    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    async fn running_scope(&self) -> Option<Scope> {
        if let Some(&scope) = self.scope.get() {
            return scope;
        }
        let detected = tokio::task::spawn_blocking(service::detect_running_scope)
            .await
            .ok()
            .flatten();
        *self.scope.get_or_init(|| detected)
    }

    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    async fn clear_cache(&self) {
        *self.update_cache.lock().await = None;
    }

    pub async fn mode(&self) -> &'static str {
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        {
            match self.running_scope().await {
                #[cfg(unix)]
                Some(Scope::System) => "service_system",
                Some(Scope::User) => "service_user",
                None => "standalone",
            }
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
        {
            "standalone"
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ChangelogEntry {
    pub version: String,
    pub date: Option<String>,
    pub body: String,
}

#[derive(Serialize)]
struct ChangelogResponse {
    current_version: &'static str,
    release_version: &'static str,
    entries: &'static [ChangelogEntry],
}

fn release_version() -> &'static str {
    crate::VERSION
        .split_once('+')
        .map_or(crate::VERSION, |(v, _)| v)
}

fn parse_changelog(text: &str) -> Vec<ChangelogEntry> {
    let mut entries = Vec::new();
    let mut current: Option<(String, Option<String>, Vec<&str>)> = None;

    let flush = |entries: &mut Vec<ChangelogEntry>,
                 current: Option<(String, Option<String>, Vec<&str>)>| {
        if let Some((version, date, lines)) = current {
            let body = lines.join("\n").trim().to_owned();
            if !body.is_empty() {
                entries.push(ChangelogEntry {
                    version,
                    date,
                    body,
                });
            }
        }
    };

    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix("## ") {
            flush(&mut entries, current.take());
            let rest = rest.trim();
            let (version, date) = if let Some(inner) = rest.strip_prefix('[')
                && let Some((ver, after)) = inner.split_once(']')
            {
                let date = after
                    .trim()
                    .strip_prefix('-')
                    .map(|d| d.trim().to_owned())
                    .filter(|d| !d.is_empty());
                (ver.trim().to_owned(), date)
            } else if let Some((ver, after)) = rest.split_once(" - ") {
                (
                    ver.trim().to_owned(),
                    Some(after.trim().to_owned()).filter(|d| !d.is_empty()),
                )
            } else {
                (rest.to_owned(), None)
            };
            current = Some((version, date, Vec::new()));
        } else if let Some((_, _, ref mut lines)) = current {
            lines.push(line);
        }
    }
    flush(&mut entries, current);
    entries
}

fn embedded_changelog_entries() -> &'static [ChangelogEntry] {
    static ENTRIES: OnceLock<Vec<ChangelogEntry>> = OnceLock::new();
    ENTRIES.get_or_init(|| parse_changelog(&crate::decompress_asset_str(EMBEDDED_CHANGELOG_LZ4)))
}

#[derive(Serialize)]
struct SystemInfo {
    version: &'static str,
    release_version: &'static str,
    target: &'static str,
    os: &'static str,
    arch: &'static str,
    mode: &'static str,
    can_update: bool,
    can_restart: bool,
    active_branches: i64,
    update_status: UpdateJobStatus,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdatesQuery {
    #[serde(default)]
    refresh: Option<String>,
}

fn is_truthy(value: Option<&str>) -> bool {
    matches!(value, Some("1" | "true" | "yes"))
}

pub fn routes(app: App) -> Router {
    Router::new()
        .route("/system/info", get(get_info))
        .route("/system/updates", get(check_updates))
        .route("/system/changelog", get(get_changelog))
        .route("/system/update", post(start_update))
        .route("/system/restart", post(trigger_restart))
        .route("/system/permissions", get(get_permissions))
        .route("/system/permissions/request", post(request_permissions))
        .route(
            "/system/permissions/open-settings",
            post(open_permission_settings),
        )
        .route(
            "/system/permissions/setup-signing",
            post(setup_permission_signing),
        )
        .with_state(app)
}

async fn get_info(State(app): State<App>) -> Result<Json<SystemInfo>> {
    let mode = app.system.mode().await;
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    let (can_update, can_restart) = (
        update::platform_asset().is_ok(),
        app.system.running_scope().await.is_some(),
    );
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    let (can_update, can_restart) = (false, false);

    let active_branches: i64 = app
        .db
        .call(|s| {
            let count: i64 = s.conn.query_row(
                "SELECT count(*) FROM branches WHERE deleted=0 AND coalesce(local_status, status) IN ('running', 'pausing')",
                [],
                |r| r.get(0),
            )?;
            Ok(count)
        })
        .await?;

    Ok(Json(SystemInfo {
        version: crate::VERSION,
        release_version: release_version(),
        target: env!("MYGO_TARGET"),
        os: std::env::consts::OS,
        arch: std::env::consts::ARCH,
        mode,
        can_update,
        can_restart,
        active_branches,
        update_status: app.system.current_status(),
    }))
}

async fn get_changelog() -> Json<ChangelogResponse> {
    Json(ChangelogResponse {
        current_version: crate::VERSION,
        release_version: release_version(),
        entries: embedded_changelog_entries(),
    })
}

async fn check_updates(
    State(app): State<App>,
    Query(query): Query<UpdatesQuery>,
) -> Result<Json<serde_json::Value>> {
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = (app, query);
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "update checks are not supported on this platform".into(),
        ));
    }
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        let refresh = is_truthy(query.refresh.as_deref());
        let saved = app.db.call(|s| Ok(ReleaseSettings::read(&s.conn)?)).await?;
        let (channel, source) =
            update::effective_release_config(saved).map_err(|e| Error::bad(e.to_string()))?;
        let key = (channel.clone(), source.clone());
        if !refresh {
            let guard = app.system.update_cache.lock().await;
            if let Some(cached) = guard.as_ref()
                && cached.key == key
                && cached.fetched_at.elapsed() < UPDATE_CACHE_TTL
            {
                return Ok(Json(
                    serde_json::to_value(&cached.data)
                        .map_err(|e| Error::internal(e.to_string()))?,
                ));
            }
        }
        let sources = release_sources(&source).map_err(|e| Error::bad(e.to_string()))?;
        let asset = update::platform_asset().ok();
        let checked = update::release::check(&sources, &channel, crate::VERSION, asset.as_deref())
            .await
            .map_err(|e| Error::new(StatusCode::BAD_GATEWAY, e.to_string()))?;
        {
            let mut guard = app.system.update_cache.lock().await;
            *guard = Some(CachedCheck {
                key,
                fetched_at: Instant::now(),
                data: checked.clone(),
            });
        }
        Ok(Json(
            serde_json::to_value(&checked).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
struct BusyGuard {
    app: App,
    armed: bool,
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
impl BusyGuard {
    fn new(app: App) -> Self {
        Self { app, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
impl Drop for BusyGuard {
    fn drop(&mut self) {
        if self.armed {
            self.app.system.busy.store(false, Ordering::Release);
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
async fn blocking_io<T: Send + 'static>(
    f: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))
        .and_then(|r| r)
}

#[cfg(target_os = "macos")]
fn map_input_io_err(e: std::io::Error) -> Error {
    if e.kind() == std::io::ErrorKind::InvalidInput {
        Error::bad(e.to_string())
    } else {
        Error::internal(e.to_string())
    }
}

async fn start_update(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
) -> Result<(StatusCode, Json<UpdateJobStatus>)> {
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = app;
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "self-update is not supported on this platform".into(),
        ));
    }
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        let asset = update::platform_asset()
            .map_err(|e| Error::new(StatusCode::NOT_IMPLEMENTED, e.to_string()))?;
        let mut guard = app
            .system
            .try_claim_busy(&app, "an update or restart is already in progress")?;
        let saved = app.db.call(|s| Ok(ReleaseSettings::read(&s.conn)?)).await?;
        let (channel, source) =
            update::effective_release_config(saved).map_err(|e| Error::bad(e.to_string()))?;
        let sources = release_sources(&source).map_err(|e| Error::bad(e.to_string()))?;
        let scope = app.system.running_scope().await;
        let dest = blocking_io(move || update::resolve_target_binary(scope))
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        let dir = update::work_dir(&dest).map_err(|e| Error::internal(e.to_string()))?;
        let dest_for_probe = dest.clone();
        let installed_ver = blocking_io(move || update::probe_installed_version(&dest_for_probe))
            .await
            .map_err(|e| Error::internal(e.to_string()))?;

        let status = app.system.set_phase(&app, "downloading", None, None, None);
        guard.disarm();

        let bg_app = app.clone();
        // Run outside `app.workers` so self-restart does not deadlock `app.shutdown()`.
        tokio::spawn(async move {
            let mut bg_guard = BusyGuard::new(bg_app.clone());
            let (version, file) =
                match update::release::download(&sources, &channel, &installed_ver, &asset, &dir)
                    .await
                {
                    Ok(Some(pair)) => pair,
                    Ok(None) => {
                        bg_app.system.clear_cache().await;
                        bg_app.system.set_phase(
                            &bg_app,
                            "up_to_date",
                            None,
                            Some(format!("Already running latest version ({installed_ver}).")),
                            None,
                        );
                        return;
                    }
                    Err(err) => {
                        tracing::warn!(%err, "webui update download failed");
                        bg_app.system.set_phase(
                            &bg_app,
                            "error",
                            None,
                            None,
                            Some(err.to_string()),
                        );
                        return;
                    }
                };

            bg_app
                .system
                .set_phase(&bg_app, "installing", Some(version.clone()), None, None);

            let prev_path = match scope.map(|_| update::prev_backup_path(&dest)).transpose() {
                Ok(p) => p,
                Err(err) => {
                    bg_app.system.set_phase(
                        &bg_app,
                        "error",
                        Some(version),
                        None,
                        Some(err.to_string()),
                    );
                    return;
                }
            };
            let (d_inst, p_inst, i_inst, v_inst) = (
                dest.clone(),
                prev_path.clone(),
                installed_ver.clone(),
                version.clone(),
            );
            if let Err(err) = blocking_io(move || {
                update::install_downloaded_binary(
                    &d_inst,
                    &i_inst,
                    &v_inst,
                    file,
                    p_inst.as_deref(),
                )
            })
            .await
            {
                tracing::warn!(%err, "webui update install failed");
                bg_app.system.set_phase(
                    &bg_app,
                    "error",
                    Some(version),
                    None,
                    Some(err.to_string()),
                );
                return;
            }

            bg_app.system.clear_cache().await;

            if let Some(scope) = scope {
                let data_dir = bg_app
                    .db
                    .db_path()
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map(std::path::Path::to_path_buf)
                    .unwrap_or_else(|| std::path::PathBuf::from("."));
                if let Some(prev) = prev_path.as_ref() {
                    let pending = update::PendingUpdate {
                        from_version: installed_ver.clone(),
                        to_version: version.clone(),
                        dest: dest.clone(),
                        prev: prev.clone(),
                        attempts: 0,
                        created_at: crate::utc::now_ms(),
                    };
                    let dir_w = data_dir.clone();
                    if let Err(err) =
                        blocking_io(move || update::write_pending_update(&dir_w, &pending)).await
                    {
                        tracing::warn!(%err, "failed to record pending update marker");
                    }
                }
                bg_app
                    .system
                    .set_phase(&bg_app, "restarting", Some(version.clone()), None, None);
                tokio::time::sleep(Duration::from_millis(350)).await;
                if let Err(err) = blocking_io(move || service::trigger_self_restart(scope)).await {
                    tracing::error!(%err, "failed to restart service after update");
                    let rollback_note = if let Some(prev) = prev_path.clone() {
                        match blocking_io(move || {
                            update::clear_pending_update(&data_dir);
                            update::restore_backup(&dest, &prev)
                        })
                        .await
                        {
                            Ok(()) => format!("; rolled back to {installed_ver}"),
                            Err(e) => format!("; rollback failed: {e}"),
                        }
                    } else {
                        String::new()
                    };
                    bg_app.system.set_phase(
                        &bg_app,
                        "error",
                        Some(version),
                        None,
                        Some(format!(
                            "Update installed, but service restart failed: {err}{rollback_note}"
                        )),
                    );
                    return;
                }
                bg_guard.disarm();
            } else {
                bg_app.system.set_phase(
                    &bg_app,
                    "updated",
                    Some(version),
                    Some(
                        "Binary updated on disk. Restart the daemon to use the new version.".into(),
                    ),
                    None,
                );
            }
        });

        Ok((StatusCode::ACCEPTED, Json(status)))
    }
}

async fn trigger_restart(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
) -> Result<(StatusCode, Json<UpdateJobStatus>)> {
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = app;
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "service restart is not supported on this platform".into(),
        ));
    }
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        let Some(scope) = app.system.running_scope().await else {
            return Err(Error::conflict(
                "restart from WebUI is only available when running as a managed background service",
            ));
        };
        let mut guard = app
            .system
            .try_claim_busy(&app, "an update or restart is already in progress")?;
        let status = app.system.set_phase(&app, "restarting", None, None, None);
        guard.disarm();
        let bg_app = app.clone();
        tokio::spawn(async move {
            let mut bg_guard = BusyGuard::new(bg_app.clone());
            tokio::time::sleep(Duration::from_millis(350)).await;
            if let Err(err) = blocking_io(move || service::trigger_self_restart(scope)).await {
                tracing::error!(%err, "failed to restart service");
                bg_app.system.set_phase(
                    &bg_app,
                    "error",
                    None,
                    None,
                    Some(format!("Service restart failed: {err}")),
                );
                return;
            }
            bg_guard.disarm();
        });
        Ok((StatusCode::ACCEPTED, Json(status)))
    }
}

async fn get_permissions(State(app): State<App>) -> Result<Json<serde_json::Value>> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = app;
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "macOS permission management is only available on macOS".into(),
        ));
    }
    #[cfg(target_os = "macos")]
    {
        let scope = app.system.running_scope().await;
        let mode = app.system.mode().await;
        let snapshot = tokio::task::spawn_blocking(move || {
            crate::macos::permissions::collect_snapshot(scope, mode, &[])
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
        Ok(Json(
            serde_json::to_value(snapshot).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}

async fn request_permissions(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    body: Option<Json<serde_json::Value>>,
) -> Result<Json<serde_json::Value>> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (app, body);
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "macOS permission management is only available on macOS".into(),
        ));
    }
    #[cfg(target_os = "macos")]
    {
        let input: crate::macos::permissions::RequestPermissionsInput = match body {
            Some(Json(val)) => {
                serde_json::from_value(val).map_err(|e| Error::bad(e.to_string()))?
            }
            None => crate::macos::permissions::RequestPermissionsInput::default(),
        };
        let scope = app.system.running_scope().await;
        let mode = app.system.mode().await;
        let result =
            blocking_io(move || crate::macos::permissions::request_permissions(scope, mode, input))
                .await
                .map_err(map_input_io_err)?;
        Ok(Json(
            serde_json::to_value(result).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}

async fn open_permission_settings(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<serde_json::Value>,
) -> Result<StatusCode> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (app, body);
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "macOS permission management is only available on macOS".into(),
        ));
    }
    #[cfg(target_os = "macos")]
    {
        let input: crate::macos::permissions::OpenSettingsInput =
            serde_json::from_value(body).map_err(|e| Error::bad(e.to_string()))?;
        let scope = app.system.running_scope().await;
        blocking_io(move || {
            crate::macos::permissions::open_settings_pane(&input.id, input.reveal_app, scope)
        })
        .await
        .map_err(map_input_io_err)?;
        Ok(StatusCode::NO_CONTENT)
    }
}

async fn setup_permission_signing(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
) -> Result<Json<serde_json::Value>> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = app;
        return Err(Error::new(
            StatusCode::NOT_IMPLEMENTED,
            "macOS local code signing is only available on macOS".into(),
        ));
    }
    #[cfg(target_os = "macos")]
    {
        let scope = app.system.running_scope().await;
        if scope == Some(Scope::System) {
            return Err(Error::bad(
                "local code signing is only supported for user-scope services (LaunchAgent)",
            ));
        }
        let mut guard = app.system.try_claim_busy(
            &app,
            "an update, restart, or signing task is already in progress",
        )?;
        let signing =
            blocking_io(move || crate::macos::permissions::setup_local_signing(Scope::User))
                .await
                .map_err(|e| Error::internal(e.to_string()))?;

        let restarting = scope == Some(Scope::User);
        if restarting {
            let bg_app = app.clone();
            guard.disarm();
            tokio::spawn(async move {
                let mut bg_guard = BusyGuard::new(bg_app.clone());
                tokio::time::sleep(Duration::from_millis(350)).await;
                let _ = tokio::task::spawn_blocking(|| service::trigger_self_restart(Scope::User))
                    .await;
                bg_guard.disarm();
            });
        }

        let message = if restarting {
            "Local code signing is enabled. Restarting daemon to apply the new signature.".into()
        } else {
            "Local code signing is enabled for ~/Applications/MyGo Harness.app. Restart the daemon to apply the new signature.".into()
        };

        let result = crate::macos::permissions::SetupSigningResult {
            signing,
            restarting,
            message,
        };
        Ok(Json(
            serde_json::to_value(result).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}
