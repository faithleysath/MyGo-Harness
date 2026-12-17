use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, Result, daemon::App};
use crate::{
    platform::{install::Scope, service},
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
use std::time::{Duration, Instant};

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

struct CachedCheck {
    key: (String, String),
    fetched_at: Instant,
    data: UpdateCheck,
}

#[derive(Default)]
pub struct SystemState {
    update_cache: tokio::sync::Mutex<Option<CachedCheck>>,
    status: Mutex<UpdateJobStatus>,
    busy: AtomicBool,
    scope: OnceLock<Option<Scope>>,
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
            updated_at: mygo_base::utc::now_ms(),
        };
        *self.status.lock().unwrap_or_else(|e| e.into_inner()) = status.clone();
        app.streams
            .publish_global_serializable("system.update", &status);
        status
    }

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

    async fn clear_cache(&self) {
        *self.update_cache.lock().await = None;
    }

    pub async fn mode(&self) -> &'static str {
        match self.running_scope().await {
            #[cfg(unix)]
            Some(Scope::System) => "service_system",
            Some(Scope::User) => "service_user",
            None => "standalone",
        }
    }
}

fn release_version() -> &'static str {
    crate::VERSION
        .split_once('+')
        .map_or(crate::VERSION, |(v, _)| v)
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

async fn get_info(State(app): State<App>) -> ApiResult<Json<SystemInfo>> {
    let mode = app.system.mode().await;
    let (can_update, can_restart) = (
        update::platform_asset().is_ok(),
        app.system.running_scope().await.is_some(),
    );

    let active_branches = app.db.active_branch_count().await?;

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

async fn check_updates(
    State(app): State<App>,
    Query(query): Query<UpdatesQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let refresh = is_truthy(query.refresh.as_deref());
    let saved = app.db.release_settings().await?;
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
                serde_json::to_value(&cached.data).map_err(|e| Error::internal(e.to_string()))?,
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

struct BusyGuard {
    app: App,
    armed: bool,
}

impl BusyGuard {
    fn new(app: App) -> Self {
        Self { app, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        if self.armed {
            self.app.system.busy.store(false, Ordering::Release);
        }
    }
}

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

async fn start_update(State(app): State<App>) -> ApiResult<(StatusCode, Json<UpdateJobStatus>)> {
    let asset = update::platform_asset()
        .map_err(|e| Error::new(StatusCode::NOT_IMPLEMENTED, e.to_string()))?;
    let mut guard = app
        .system
        .try_claim_busy(&app, "an update or restart is already in progress")?;
    let saved = app.db.release_settings().await?;
    let (channel, source) =
        update::effective_release_config(saved).map_err(|e| Error::bad(e.to_string()))?;
    let sources = release_sources(&source).map_err(|e| Error::bad(e.to_string()))?;
    let scope = app.system.running_scope().await;
    let dest = blocking_io(move || update::resolve_target_binary(scope))
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    let dir = update::work_dir(&dest).map_err(|e| Error::internal(e.to_string()))?;
    let dest_for_probe = dest.clone();
    let installed_ver = blocking_io(move || update::probe_version(&dest_for_probe))
        .await
        .map_err(|e| Error::internal(e.to_string()))?;

    let status = app.system.set_phase(&app, "downloading", None, None, None);

    let bg_app = app.clone();
    // Run outside `app.workers` so self-restart does not deadlock `app.shutdown()`.
    tokio::spawn(async move {
        let (version, file) =
            match update::release::download(&sources, &channel, &installed_ver, &asset, &dir).await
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
                    bg_app
                        .system
                        .set_phase(&bg_app, "error", None, None, Some(err.to_string()));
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
            update::install_downloaded_binary(&d_inst, &i_inst, &v_inst, file, p_inst.as_deref())
        })
        .await
        {
            tracing::warn!(%err, "webui update install failed");
            bg_app
                .system
                .set_phase(&bg_app, "error", Some(version), None, Some(err.to_string()));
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
                    created_at: mygo_base::utc::now_ms(),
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
            guard.disarm();
        } else {
            bg_app.system.set_phase(
                &bg_app,
                "updated",
                Some(version),
                Some("Binary updated on disk. Restart the daemon to use the new version.".into()),
                None,
            );
        }
    });

    Ok((StatusCode::ACCEPTED, Json(status)))
}

async fn trigger_restart(State(app): State<App>) -> ApiResult<(StatusCode, Json<UpdateJobStatus>)> {
    let Some(scope) = app.system.running_scope().await else {
        return Err(Error::conflict(
            "restart from WebUI is only available when running as a managed background service",
        )
        .into());
    };
    let guard = app
        .system
        .try_claim_busy(&app, "an update or restart is already in progress")?;
    let status = app.system.set_phase(&app, "restarting", None, None, None);
    dispatch_restart(guard, scope);
    Ok((StatusCode::ACCEPTED, Json(status)))
}

fn dispatch_restart(mut guard: BusyGuard, scope: Scope) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        if let Err(err) = blocking_io(move || service::trigger_self_restart(scope)).await {
            tracing::error!(%err, "failed to restart service");
            guard.app.system.set_phase(
                &guard.app,
                "error",
                None,
                None,
                Some(format!("Service restart failed: {err}")),
            );
            return;
        }
        guard.disarm();
    });
}

#[cfg(not(target_os = "macos"))]
fn macos_only<T>(feature: &str) -> ApiResult<T> {
    Err(Error::new(
        StatusCode::NOT_IMPLEMENTED,
        format!("macOS {feature} is only available on macOS"),
    )
    .into())
}

async fn get_permissions(State(app): State<App>) -> ApiResult<Json<serde_json::Value>> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = app;
        macos_only("permission management")
    }
    #[cfg(target_os = "macos")]
    {
        let scope = app.system.running_scope().await;
        let mode = app.system.mode().await;
        let snapshot = tokio::task::spawn_blocking(move || {
            crate::platform::macos::permissions::collect_snapshot(scope, mode, &[])
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
        Ok(Json(
            serde_json::to_value(snapshot).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}

async fn request_permissions(
    State(app): State<App>,
    body: Option<Json<serde_json::Value>>,
) -> ApiResult<Json<serde_json::Value>> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (app, body);
        macos_only("permission management")
    }
    #[cfg(target_os = "macos")]
    {
        let input: crate::platform::macos::permissions::RequestPermissionsInput = match body {
            Some(Json(val)) => {
                serde_json::from_value(val).map_err(|e| Error::bad(e.to_string()))?
            }
            None => crate::platform::macos::permissions::RequestPermissionsInput::default(),
        };
        let scope = app.system.running_scope().await;
        let mode = app.system.mode().await;
        let result = blocking_io(move || {
            crate::platform::macos::permissions::request_permissions(scope, mode, input)
        })
        .await
        .map_err(map_input_io_err)?;
        Ok(Json(
            serde_json::to_value(result).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}

async fn open_permission_settings(
    State(app): State<App>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<StatusCode> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (app, body);
        macos_only("permission management")
    }
    #[cfg(target_os = "macos")]
    {
        let input: crate::platform::macos::permissions::OpenSettingsInput =
            serde_json::from_value(body).map_err(|e| Error::bad(e.to_string()))?;
        let scope = app.system.running_scope().await;
        blocking_io(move || {
            crate::platform::macos::permissions::open_settings_pane(
                &input.id,
                input.reveal_app,
                scope,
            )
        })
        .await
        .map_err(map_input_io_err)?;
        Ok(StatusCode::NO_CONTENT)
    }
}

async fn setup_permission_signing(State(app): State<App>) -> ApiResult<Json<serde_json::Value>> {
    #[cfg(not(target_os = "macos"))]
    {
        let _ = app;
        macos_only("local code signing")
    }
    #[cfg(target_os = "macos")]
    {
        let scope = app.system.running_scope().await;
        if scope == Some(Scope::System) {
            return Err(Error::bad(
                "local code signing is only supported for user-scope services (LaunchAgent)",
            )
            .into());
        }
        let guard = app.system.try_claim_busy(
            &app,
            "an update, restart, or signing task is already in progress",
        )?;
        let signing = blocking_io(move || {
            crate::platform::macos::permissions::setup_local_signing(Scope::User)
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))?;

        let restarting = scope == Some(Scope::User);
        if restarting {
            dispatch_restart(guard, Scope::User);
        }

        let message = if restarting {
            "Local code signing is enabled. Restarting daemon to apply the new signature.".into()
        } else {
            "Local code signing is enabled for ~/Applications/MyGo Harness.app. Restart the daemon to apply the new signature.".into()
        };

        let result = crate::platform::macos::permissions::SetupSigningResult {
            signing,
            restarting,
            message,
        };
        Ok(Json(
            serde_json::to_value(result).map_err(|e| Error::internal(e.to_string()))?,
        ))
    }
}
