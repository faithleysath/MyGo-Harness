use crate::{
    App, Error, Result, calls,
    id::{ItemId, SessionId},
    model::{self, Failure},
    store::{self, Session, SessionStatus, Store, session},
};
use axum::{
    Json,
    body::Bytes,
    extract::{Path, Query, State},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub struct Control {
    pub soft: CancellationToken,
    pub hard: CancellationToken,
    pub run_gen: u64,
}

enum StartEffect {
    None,
    Idle(i64),
    Worker(Vec<ItemId>, i64),
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StartRunBody {
    #[serde(default)]
    node: Option<String>,
}

/// 启动或恢复会话
///
/// 会话需要可用模型；没有待处理工作时返回当前会话。
pub async fn start(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    body: Bytes,
) -> Result<Json<Session>> {
    let req: StartRunBody = if body.is_empty() {
        StartRunBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    if req.node.is_none() && app.exec.presence().known_peer_count() == 0 {
        match app.start_local_checked(sid, true).await {
            Err(err) if crate::cluster::exec::is_membership_changed_err(&err) => {}
            other => return other.map(Json),
        }
    }
    app.exec.start_run(&app, sid, req.node).await.map(Json)
}

impl App {
    pub fn wake(&self, sid: SessionId, ticket: ItemId) {
        let app = self.clone();
        self.workers.spawn(async move {
            loop {
                let result = app.exec.start_wake_run(&app, sid, ticket).await;
                let stopping = app.stopping.is_cancelled();
                let again = app.db.call(move |s| {
                    let Some(pending) = s.pending_wakes.get_mut(&sid).filter(|w| w.ticket == ticket) else { return Ok(false); };
                    if std::mem::take(&mut pending.again) && !stopping && !s.closing && !s.active.contains_key(&sid)
                        && s.presence.remote_owner(sid).is_none() && session(&s.conn, sid).is_ok_and(|current| current.status == SessionStatus::Idle) {
                        return Ok(true);
                    }
                    s.pending_wakes.remove(&sid);
                    s.refresh_local_presence(sid);
                    if let Err(e) = result && !stopping {
                        tracing::error!(%sid, error=%e, "could not start session for a task event");
                        let can_sync_pause = !matches!(
                            e.0,
                            axum::http::StatusCode::SERVICE_UNAVAILABLE
                                | axum::http::StatusCode::GATEWAY_TIMEOUT
                                | axum::http::StatusCode::CONFLICT
                        );
                        if !s.closing
                            && session(&s.conn, sid)?.status == SessionStatus::Idle
                            && store::has_pending(&s.conn, sid)?
                        {
                            let msg = crate::calls::truncate_utf8(
                                &e.to_string(),
                                crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                            );
                            if can_sync_pause {
                                s.status(sid, "paused", &msg)?;
                            } else if s.presence.remote_owner(sid).is_none() {
                                let now = chrono::Utc::now().timestamp_millis();
                                let _ = s.tx().set_session_local_status(sid, "paused", &msg, now);
                                s.refresh_local_presence_with(
                                    sid,
                                    SessionStatus::Paused,
                                    &msg,
                                    now,
                                );
                                s.notify_status(sid, "paused", &msg, now);
                            }
                        }
                    }
                    Ok(false)
                }).await;
                if !matches!(again, Ok(true)) { break; }
            }
        });
    }

    pub async fn start_local_checked(
        &self,
        sid: SessionId,
        verify_standalone: bool,
    ) -> Result<Session> {
        self.start_worker_inner(sid, None, verify_standalone).await
    }

    pub(crate) async fn start_wake_checked(
        &self,
        sid: SessionId,
        ticket: ItemId,
        verify_standalone: bool,
    ) -> Result<Session> {
        self.start_worker_inner(sid, Some(ticket), verify_standalone)
            .await
    }

    async fn start_worker_inner(
        &self,
        sid: SessionId,
        ticket: Option<ItemId>,
        verify_standalone: bool,
    ) -> Result<Session> {
        let automatic = ticket.is_some();
        if automatic && self.exec.presence().remote_owner(sid).is_some() {
            return self
                .db
                .call(move |s| Ok(s.session_view(session(&s.conn, sid)?)))
                .await;
        }
        let worker = self.clone();
        self.db
            .start_write(
                sid,
                ticket,
                move |conn, active| {
                    if verify_standalone {
                        let has_peers: bool = conn.query_row(
                            "SELECT EXISTS(SELECT 1 FROM cluster_peers)",
                            [],
                            |r| r.get(0),
                        )?;
                        if has_peers {
                            return Err(Error::conflict(
                                "cluster membership changed while starting session",
                            ));
                        }
                    }
                    let current = session(conn, sid)?;
                    if automatic
                        && (active
                            || current.status != SessionStatus::Idle
                            || !store::has_pending(conn, sid)?)
                    {
                        return Ok((current, StartEffect::None));
                    }
                    let model_id = current.model_id;
                    let (modalities, _, _, protocol) =
                        crate::catalog::available_capabilities(conn, model_id)?;
                    if current.status == SessionStatus::Pausing {
                        return Err(Error::conflict("session is pausing"));
                    }
                    if active {
                        return Ok((current, StartEffect::None));
                    }
                    if !crate::cluster::ledger::session_branch_complete(conn, sid)? {
                        return Err(Error::conflict(
                            "session history is incomplete locally; sync before running",
                        ));
                    }
                    let unfinished = store::needs_model(conn, sid)?;
                    let now = chrono::Utc::now().timestamp_millis();
                    crate::cluster::ledger::touch_hot_session(conn, sid, now)?;
                    if !unfinished && !store::has_pending(conn, sid)? {
                        if current.status == SessionStatus::Paused {
                            conn.set_session_durable_status(sid, "idle", "", now)?;
                            return Ok((session(conn, sid)?, StartEffect::Idle(now)));
                        }
                        return Ok((current, StartEffect::None));
                    }
                    // Validate active context + pending items against the model's protocol BEFORE
                    // moving pending messages into append-only active_context so unsupported MIME
                    // types never poison the active branch.
                    let end = store::max_context_position(conn, sid)?;
                    crate::media::check_call_input(
                        conn,
                        sid,
                        model_id,
                        protocol,
                        &modalities,
                        end,
                        current.active_head,
                    )?;
                    let recovered = if unfinished {
                        store::publish_tools(conn, sid, true, None, Some(current.active_head))?.0
                    } else {
                        Vec::new()
                    };
                    store::take_pending(conn, sid)?;
                    conn.set_session_local_status(sid, "running", "", now)?;
                    Ok((session(conn, sid)?, StartEffect::Worker(recovered, now)))
                },
                move |s, (current, effect)| {
                    // This committed start observed all earlier notifications. A later
                    // event gets a fresh ticket, even while the cluster gate winds down.
                    if ticket.is_none()
                        || s.pending_wakes
                            .get(&sid)
                            .is_some_and(|w| Some(w.ticket) == ticket)
                    {
                        s.pending_wakes.remove(&sid);
                    }
                    match effect {
                        StartEffect::None => {
                            s.refresh_local_presence_with(
                                sid,
                                current.status.clone(),
                                &current.last_error,
                                current.updated_at,
                            );
                        }
                        StartEffect::Idle(updated_at) => {
                            s.refresh_local_presence_with(sid, SessionStatus::Idle, "", updated_at);
                            s.notify_status(sid, "idle", "", updated_at);
                        }
                        StartEffect::Worker(recovered, updated_at) => {
                            let notices = recovered
                                .into_iter()
                                .try_for_each(|id| s.item_saved(sid, id));
                            let run_gen = s.bump_run_gen(sid);
                            let control = Control {
                                soft: CancellationToken::new(),
                                hard: CancellationToken::new(),
                                run_gen,
                            };
                            s.active.insert(sid, control.clone());
                            s.refresh_local_presence_with(
                                sid,
                                SessionStatus::Running,
                                "",
                                updated_at,
                            );
                            s.notify_status(sid, "running", "", updated_at);
                            let tracker = worker.workers.clone();
                            // A committed start owns a worker even if the client left or a notice failed.
                            tracker.spawn(worker.run(sid, control));
                            notices?;
                        }
                    }
                    Ok(s.session_view(current))
                },
            )
            .await
    }
}

fn pause_failed_run(s: &mut Store, sid: SessionId, control: &Control, problem: Error) -> Result<()> {
    let Ok(current) = session(&s.conn, sid) else {
        return Ok(());
    };
    if current.status == SessionStatus::Paused {
        s.notify_status(sid, "paused", &current.last_error, current.updated_at);
        return Ok(());
    }
    let reason = if control.soft.is_cancelled() {
        current.last_error
    } else {
        problem.1
    };
    s.status(sid, "paused", &reason)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum PauseMode {
    #[default]
    Soft,
    Hard,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pause {
    #[serde(default)]
    mode: PauseMode,
}
pub async fn pause(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    Query(q): Query<Pause>,
) -> Result<Json<Session>> {
    app.exec
        .pause_run(&app, sid, matches!(q.mode, PauseMode::Hard))
        .await
        .map(Json)
}

impl App {
    pub async fn pause_local(&self, sid: SessionId, hard: bool) -> Result<Session> {
        self.db
            .call(move |s| {
                let current = session(&s.conn, sid)?;
                if current.status != SessionStatus::Paused {
                    request_pause(s, sid, hard, "paused by user")?;
                } else if hard {
                    crate::codemode::stop_session(s, sid);
                    s.refresh_local_presence(sid);
                }
                Ok(s.session_view(session(&s.conn, sid)?))
            })
            .await
    }
}
fn request_pause(s: &mut Store, sid: SessionId, hard: bool, reason: &str) -> Result<()> {
    s.pending_wakes.remove(&sid);
    if let Some(control) = s.active.get(&sid).cloned() {
        if !control.soft.is_cancelled() {
            s.status(sid, "pausing", reason)?;
            control.soft.cancel();
        }
        if hard {
            control.hard.cancel();
            crate::codemode::stop_session(s, sid);
        }
    } else {
        s.status(sid, "paused", reason)?;
        if hard {
            crate::codemode::stop_session(s, sid);
        }
    }
    s.wake_waiters(sid);
    Ok(())
}

impl App {
    pub async fn shutdown(&self) -> Result<()> {
        self.db
            .call(|s| {
                s.closing = true;
                crate::codemode::shutdown_tasks(s, false)?;
                for sid in s.active.keys().copied().collect::<Vec<_>>() {
                    request_pause(s, sid, false, "daemon shutting down")?;
                }
                Ok(())
            })
            .await?;
        self.stopping.cancel();
        self.extensions.shutdown();
        self.workers.close();
        if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
            .await
            .is_err()
        {
            self.db
                .call(|s| {
                    crate::codemode::shutdown_tasks(s, true)?;
                    for c in s.active.values() {
                        c.hard.cancel();
                    }
                    Ok(())
                })
                .await?;
            if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
                .await
                .is_err()
            {
                tracing::warn!("shutdown deadline reached with unfinished work");
            }
        }
        crate::mcp::close(&self.db).await
    }

    fn spawn_handoff(&self, sid: SessionId, target_node: String) {
        let app = self.clone();
        self.workers.spawn(async move {
            // Let the settling run frame drop its RunClaim and let PresenceSync propagate
            // before asking the remote peer to acquire occupancy for this session.
            let backoffs = [120u64, 250, 450, 800, 1200];
            for (idx, delay_ms) in backoffs.into_iter().enumerate() {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                match app.exec.start_run(&app, sid, Some(target_node.clone())).await {
                    Ok(_) => return,
                    Err(e)
                        if e.0 == axum::http::StatusCode::CONFLICT
                            && idx + 1 < backoffs.len() =>
                    {
                        tracing::debug!(
                            %sid,
                            target = %target_node,
                            attempt = idx + 1,
                            error = %e,
                            "graceful migration handoff waiting for occupancy release"
                        );
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(%sid, target = %target_node, error = %e, "graceful migration remote handoff failed");
                        return;
                    }
                }
            }
        });
    }

    async fn run(self, sid: SessionId, control: Control) {
        let outcome = self.run_loop(sid, &control).await;
        if let Err(problem) = outcome {
            let settled = self
                .db
                .call(move |s| {
                    if s.active.get(&sid).is_none_or(|run| run.run_gen != control.run_gen) {
                        return Ok(());
                    }
                    s.active.remove(&sid);
                    let result = pause_failed_run(s, sid, &control, problem);
                    s.refresh_local_presence(sid);
                    result
                })
                .await;
            if let Err(err) = settled {
                tracing::error!(%sid, error = %err, "cannot pause session");
            }
        }
    }

    async fn run_loop(&self, sid: SessionId, control: &Control) -> Result<()> {
        let mut retries = 0;
        let mut overflow_retries = 0u32;
        let mut attempt = 0u64;
        let mut prior_retries: Vec<calls::RetryRecord> = Vec::new();
        let mut retry_body: Option<model::CachedBody> = None;
        let run_gen = control.run_gen;
        loop {
            // Phase 1: ingest pending inputs and verify the session still needs a model call.
            let soft_pre = control.soft.clone();
            let pre_needed = self
                .db
                .write_for_run(
                    sid,
                    run_gen,
                    move |conn| {
                        if soft_pre.is_cancelled() {
                            return Err(Error::conflict("paused"));
                        }
                        if conn
                            .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
                            .query_row([sid], |r| r.get::<_, bool>(0))?
                        {
                            return Err(Error::conflict("session deleted"));
                        }
                        store::take_pending(conn, sid)?;
                        let needed = store::needs_model(conn, sid)?;
                        if !needed {
                            let now = chrono::Utc::now().timestamp_millis();
                            conn.set_session_durable_status(sid, "idle", "", now)?;
                            return Ok(Err(now));
                        }
                        Ok(Ok(()))
                    },
                    move |s, outcome| match outcome {
                        Ok(()) => Ok(true),
                        Err(now) => {
                            if s.active.get(&sid).is_some_and(|c| c.run_gen == run_gen) {
                                s.active.remove(&sid);
                            }
                            s.refresh_local_presence_with(sid, SessionStatus::Idle, "", now);
                            s.notify_status(sid, "idle", "", now);
                            Ok(false)
                        }
                    },
                )
                .await?;
            if !pre_needed {
                return Ok(());
            }

            // Phase 2: L2 `before_step` lifecycle hooks (fail-open, outside DB write lock).
            if let Err(e) = self.extensions.run_before_step(self, sid).await {
                tracing::warn!(%sid, error = %e, "before_step extension hooks failed");
            }

            // Phase 3: ingest any events emitted by `before_step` and begin the LLM call.
            enum BeginOutcome {
                Input(model::Input),
                Idle(i64),
            }
            let soft = control.soft.clone();
            let input = self
                .db
                .write_for_run(
                    sid,
                    run_gen,
                    move |conn| {
                        if soft.is_cancelled() {
                            return Err(Error::conflict("paused"));
                        }
                        if conn
                            .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
                            .query_row([sid], |r| r.get::<_, bool>(0))?
                        {
                            return Err(Error::conflict("session deleted"));
                        }
                        store::take_pending(conn, sid)?;
                        let needed = store::needs_model(conn, sid)?;
                        // A queued message can be withdrawn before this worker takes it.
                        if !needed {
                            let now = chrono::Utc::now().timestamp_millis();
                            conn.set_session_durable_status(sid, "idle", "", now)?;
                            return Ok(BeginOutcome::Idle(now));
                        }
                        let end = store::max_context_position(conn, sid)?;
                        let input = calls::begin(conn, sid, end)?;
                        Ok(BeginOutcome::Input(input))
                    },
                    move |s, outcome| match outcome {
                        BeginOutcome::Input(input) => Ok(Some(input)),
                        BeginOutcome::Idle(now) => {
                            if s.active.get(&sid).is_some_and(|c| c.run_gen == run_gen) {
                                s.active.remove(&sid);
                            }
                            s.refresh_local_presence_with(sid, SessionStatus::Idle, "", now);
                            s.notify_status(sid, "idle", "", now);
                            Ok(None)
                        }
                    },
                )
                .await?;
            let Some(mut input) = input else {
                return Ok(());
            };

            // Phase 4: L2 `transform_context` hooks (injects ephemeral_tail without breaking cache).
            match self
                .extensions
                .run_transform_context(self, sid, &input.model)
                .await
            {
                Ok(tail) => input.ephemeral_tail = tail,
                Err(e) => {
                    tracing::warn!(%sid, error = %e, "transform_context extension hooks failed");
                }
            }
            attempt += 1;
            let call_id = input.call_id;
            let call_started_ms = chrono::Utc::now().timestamp_millis();
            let attempt_started = std::time::Instant::now();
            self.streams.start_call(sid, call_id);
            let mut output = model::Output {
                current_head: input.head,
                ..Default::default()
            };
            let has_null_att = self.exec.presence().has_null_attachments();
            let streamed = tokio::select! {
                biased;
                _ = control.hard.cancelled() => Err(Failure::Cancelled),
                result = async {
                    if has_null_att {
                        self.cluster
                            .ensure_session_attachments(sid)
                            .await
                            .map_err(Failure::Fatal)?;
                    }
                    self.stream(
                        sid,
                        input,
                        &mut output,
                        &control.hard,
                        run_gen,
                        &mut retry_body,
                    )
                    .await
                } => result,
            };
            let finished_at = chrono::Utc::now().timestamp_millis();
            let attempt_elapsed_ms =
                i64::try_from(attempt_started.elapsed().as_millis()).unwrap_or(i64::MAX);
            let last_http_status = output.report.http_status;
            let mut report = std::mem::take(&mut output.report);
            report.attach_retries(&prior_retries);
            if streamed.is_ok()
                && let Some(cache_diff) = crate::media::record_cache_diff(
                    sid,
                    call_started_ms,
                    finished_at,
                    &output.slot_hashes,
                )
            {
                let obj = report.metrics.get_or_insert_with(|| json!({}));
                if let Some(map) = obj.as_object_mut() {
                    map.insert("cache_diff".into(), cache_diff);
                }
            }
            // The buffered terminal reply and its billing record can commit together.
            let final_report = if streamed.is_ok() && output.final_item.is_some() {
                Some(Arc::new(Mutex::new(report)))
            } else {
                let (status, reason): (&str, Option<String>) = match &streamed {
                    Ok(()) => ("succeeded", None),
                    Err(Failure::Cancelled) => {
                        ("cancelled", Some("request cancelled locally".into()))
                    }
                    Err(Failure::Transient { message, .. }) => (
                        "failed",
                        Some(calls::truncate_utf8(
                            message,
                            calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                        )),
                    ),
                    Err(Failure::Fatal(err)) => (
                        "failed",
                        Some(calls::truncate_utf8(
                            &err.1,
                            calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                        )),
                    ),
                };
                self.db
                    .call(move |s| {
                        report.finish(&mut s.tx(), call_id, status, reason.as_deref(), finished_at)
                    })
                    .await?;
                None
            };
            let fallback_report = final_report.clone();
            // Tool writes outlive a transient upstream disconnect. Publish only once all finish.
            while let Some(result) = output.tasks.join_next().await {
                if let Err(err) = result.unwrap_or_else(|e| Err(Error::internal(e.to_string()))) {
                    self.streams.clear_call(sid, call_id, true);
                    output.tasks.shutdown().await;
                    if let Some(report) = fallback_report {
                        let _ = self
                            .db
                            .call(move |s| {
                                report.lock().unwrap().finish(
                                    &mut s.tx(),
                                    call_id,
                                    "succeeded",
                                    None,
                                    finished_at,
                                )
                            })
                            .await;
                    }
                    return Err(err);
                }
            }
            let interrupted = control.hard.is_cancelled() && output.final_item.is_none();
            if streamed.is_err() || interrupted {
                self.streams.clear_call(sid, call_id, true);
            }
            let mut step_head = output.current_head;
            // A call may have reached the store just as the stream was cancelled, before spawn.
            if interrupted || (output.tools && streamed.is_err()) {
                self.db
                    .call(move |s| {
                        if s.active.get(&sid).is_none_or(|run| run.run_gen != run_gen) {
                            return Ok(());
                        }
                        let missing = s.transaction(|tx| {
                            if tx
                                .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
                                .query_row([sid], |r| r.get::<_, bool>(0))?
                            {
                                return Ok(Vec::new());
                            }
                            let (missing, _) = store::publish_tools(
                                tx,
                                sid,
                                interrupted,
                                Some(call_id),
                                Some(step_head),
                            )?;
                            Ok(missing)
                        })?;
                        for id in missing {
                            s.item_saved(sid, id)?;
                        }
                        Ok(())
                    })
                    .await?;
            }
            if interrupted {
                return Err(Error::conflict("paused"));
            }
            match streamed {
                Err(Failure::Transient {
                    message: reason,
                    retry_after,
                }) if retries < 3 => {
                    retries += 1;
                    let base_ms = 1000u64 << (retries - 1); // 1s, 2s, 4s
                    let mut rand_bytes = [0u8; 4];
                    let _ = getrandom::fill(&mut rand_bytes);
                    let rand_val = u32::from_le_bytes(rand_bytes) as u64;
                    let backoff_ms = match retry_after {
                        Some(ra) => {
                            let ra_ms = (ra.as_millis() as u64).min(60_000);
                            let jitter = rand_val % 250;
                            ra_ms.max(base_ms).saturating_add(jitter).min(60_000) as i64
                        }
                        None => {
                            let jitter = rand_val % (base_ms / 2).max(1);
                            base_ms.saturating_add(jitter) as i64
                        }
                    };
                    prior_retries.push(calls::RetryRecord {
                        attempt: retries as u32,
                        reason: calls::truncate_utf8(&reason, 256),
                        http_status: last_http_status,
                        elapsed_ms: attempt_elapsed_ms,
                        backoff_ms,
                    });
                    self.streams.publish_session(
                        sid,
                        "attempt.retry",
                        json!({"attempt":attempt,"reason":reason,"backoff_ms":backoff_ms}),
                    );
                    tokio::select! {_=control.soft.cancelled()=>return Err(Error::conflict("paused")),_=tokio::time::sleep(Duration::from_millis(backoff_ms as u64))=>()}
                    continue;
                }
                Err(Failure::Transient {
                    message: reason, ..
                }) => {
                    return Err(Error::internal(format!("retry limit reached: {reason}")));
                }
                Err(Failure::Cancelled) => return Err(Error::conflict("paused")),
                Err(Failure::Fatal(err)) => {
                    if overflow_retries < 2 && is_context_overflow_error(&err.1) {
                        match self
                            .extensions
                            .run_on_context_overflow(self, sid, &err.1)
                            .await
                        {
                            Ok(true) => {
                                overflow_retries += 1;
                                retry_body = None;
                                tracing::info!(%sid, overflow_retries, "extension handled context overflow; retrying step");
                                continue;
                            }
                            Ok(false) => {}
                            Err(e) => {
                                tracing::warn!(%sid, error = %e, "on_context_overflow hook failed");
                            }
                        }
                    }
                    return Err(err);
                }
                Ok(()) if !output.answer && !output.tools => {
                    self.streams.clear_call(sid, call_id, true);
                    return Err(Error::internal(
                        "model completed without an answer or tool call",
                    ));
                }
                Ok(()) => (),
            }
            retries = 0;
            overflow_retries = 0;
            prior_retries.clear();
            retry_body = None;
            let tools = output.tools;
            let final_output_index = output.final_output_index;
            let soft = control.soft.clone();
            let will_settle = !tools && !soft.is_cancelled();
            let (stopped, committed_state) = match self
                .db
                .write_for_run(
                    sid,
                    run_gen,
                    move |conn| {
                        if conn
                            .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
                            .query_row([sid], |r| r.get::<_, bool>(0))?
                        {
                            return Err(Error::conflict("session deleted"));
                        }
                        if tools {
                            // If a codemode extension attached a custom/checkpoint node onto active_head
                            // during this step, link tool outputs linearly after it to avoid forking.
                            if let Ok(sess_now) = session(conn, sid)
                                && let Some(cur_h) = sess_now.active_head
                                && Some(cur_h) != step_head
                                && let Ok(Some(kind)) = conn
                                    .prepare_cached(
                                        "SELECT kind FROM context_nodes WHERE id=?1 AND session_id=?2",
                                    )
                                    .and_then(|mut st| {
                                        rusqlite::OptionalExtension::optional(
                                            st.query_row(rusqlite::params![cur_h, sid], |r| {
                                                r.get::<_, String>(0)
                                            }),
                                        )
                                    })
                                && matches!(kind.as_str(), "custom" | "checkpoint")
                            {
                                step_head = Some(cur_h);
                            }
                            let (_, next_head) = store::publish_tools(
                                conn,
                                sid,
                                false,
                                Some(call_id),
                                Some(step_head),
                            )?;
                            step_head = next_head;
                        }
                        if let Some(report) = final_report {
                            report.lock().unwrap().finish(conn, call_id, "succeeded", None, finished_at)?;
                        }
                        let saved = if let Some(item) = output.final_item {
                            let (id, next_head) = store::add_context_item_at(
                                conn,
                                sid,
                                "assistant_message",
                                &item,
                                call_id,
                                Some(step_head),
                            )?;
                            step_head = next_head;
                            Some(id)
                        } else {
                            None
                        };
                        if will_settle {
                            // Hold status as running while `before_settle` hooks execute outside DB lock.
                            let now = chrono::Utc::now().timestamp_millis();
                            conn.set_session_local_status(sid, "running", "", now)?;
                            return Ok((saved, "settling", now));
                        }
                        if !tools
                            && let Some(h) = step_head
                        {
                            crate::cluster::ledger::mark_turn_settled_node(conn, sid, h)?;
                        }
                        let loop_guard_reason = if tools && !soft.is_cancelled() {
                            let streak = store::recent_tool_streak(conn, sid)?;
                            let count = streak.repeat.max(streak.error);
                            if count >= store::LOOP_STOP_THRESHOLD {
                                let kind = match (
                                    streak.repeat >= store::LOOP_STOP_THRESHOLD,
                                    streak.error >= store::LOOP_STOP_THRESHOLD,
                                ) {
                                    (true, true) => "repeated and failing",
                                    (false, true) => "failing",
                                    (true, false) => "repeated",
                                    (false, false) => unreachable!(),
                                };
                                Some(format!(
                                    "anti-loop guard: {count} consecutive {kind} tool steps; review the trace and resume when ready"
                                ))
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let state = if soft.is_cancelled() || loop_guard_reason.is_some() {
                            "paused"
                        } else if tools || store::has_pending(conn, sid)? {
                            "running"
                        } else {
                            "idle"
                        };
                        let now = chrono::Utc::now().timestamp_millis();
                        if matches!(state, "idle" | "paused") {
                            let status_ts = conn.tick_hlc()?;
                            let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
                            conn.prepare_cached(
                                "UPDATE sessions
                                 SET status=?2,
                                     last_error=CASE WHEN ?2='paused' THEN coalesce(nullif(?6,''), nullif(local_error,''), last_error) ELSE '' END,
                                     local_status=NULL,
                                     local_error='',
                                     updated_at=max(updated_at,?3),
                                     status_ts=?4,
                                     sync_rev=?5
                                 WHERE id=?1",
                            )?
                            .execute((
                                sid,
                                state,
                                now,
                                status_ts,
                                rev,
                                loop_guard_reason.as_deref().unwrap_or(""),
                            ))?;
                            conn.stage_catalog();
                        } else {
                            conn.set_session_local_status(sid, "running", "", now)?;
                        }
                        Ok((saved, state, now))
                    },
                    move |s, (saved, state, now)| {
                        if let Some(id) = saved {
                            s.item_saved(sid, id)?;
                        }
                        if !matches!(state, "running" | "settling") {
                            if s.active.get(&sid).is_some_and(|c| c.run_gen == run_gen) {
                                s.active.remove(&sid);
                            }
                            s.refresh_local_presence(sid);
                            if state == "idle" {
                                s.notify_status(sid, "idle", "", now);
                            } else {
                                let info = session(&s.conn, sid)?;
                                s.notify_status(sid, state, &info.last_error, now);
                            }
                        }
                        Ok((!matches!(state, "running" | "settling"), state))
                    },
                )
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    if let Some(report) = fallback_report {
                        let _ = self
                            .db
                            .call(move |s| {
                                report.lock().unwrap().finish(&mut s.tx(), call_id, "succeeded", None, finished_at)
                            })
                            .await;
                    }
                    return Err(err);
                }
            };
            if let Some(idx) = final_output_index {
                self.streams.finish_item(sid, call_id, idx);
            }
            self.streams.clear_call(sid, call_id, true);

            if committed_state == "settling" {
                let settle_out = self
                    .extensions
                    .run_before_settle(self, sid)
                    .await
                    .unwrap_or_default();
                let handoff_target = settle_out.handoff_node.clone();
                let continue_req = settle_out.continue_run;
                let soft_fin = control.soft.clone();
                let (fin_stopped, fin_state) = self
                    .db
                    .write_for_run(
                        sid,
                        run_gen,
                        move |conn| {
                            if conn
                                .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
                                .query_row([sid], |r| r.get::<_, bool>(0))?
                            {
                                return Err(Error::conflict("session deleted"));
                            }
                            let cur_sess = session(conn, sid)?;
                            if let Some(h) = cur_sess.active_head {
                                crate::cluster::ledger::mark_turn_settled_node(conn, sid, h)?;
                            }
                            let state = if soft_fin.is_cancelled() {
                                "paused"
                            } else if handoff_target.is_some() {
                                "idle"
                            } else if continue_req || store::has_pending(conn, sid)? {
                                "running"
                            } else {
                                "idle"
                            };
                            let now = chrono::Utc::now().timestamp_millis();
                            if matches!(state, "idle" | "paused") {
                                let status_ts = conn.tick_hlc()?;
                                let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
                                conn.prepare_cached(
                                    "UPDATE sessions
                                     SET status=?2,
                                         last_error=CASE WHEN ?2='paused' THEN coalesce(nullif(local_error,''), last_error) ELSE '' END,
                                         local_status=NULL,
                                         local_error='',
                                         updated_at=max(updated_at,?3),
                                         status_ts=?4,
                                         sync_rev=?5
                                     WHERE id=?1",
                                )?
                                .execute((sid, state, now, status_ts, rev))?;
                                conn.stage_catalog();
                            } else {
                                conn.set_session_local_status(sid, "running", "", now)?;
                            }
                            Ok((state, now))
                        },
                        move |s, (state, now)| {
                            if state != "running" {
                                if s.active.get(&sid).is_some_and(|c| c.run_gen == run_gen) {
                                    s.active.remove(&sid);
                                }
                                s.refresh_local_presence(sid);
                                if state == "idle" {
                                    s.notify_status(sid, "idle", "", now);
                                } else {
                                    let info = session(&s.conn, sid)?;
                                    s.notify_status(sid, state, &info.last_error, now);
                                }
                            }
                            Ok((state != "running", state))
                        },
                    )
                    .await?;
                if fin_stopped {
                    self.extensions.spawn_after_turn(
                        self.clone(),
                        sid,
                        json!({
                            "call_id": call_id,
                            "status": fin_state,
                            "handoff_node": settle_out.handoff_node,
                        }),
                    );
                    if let Some(target_node) = settle_out.handoff_node {
                        self.spawn_handoff(sid, target_node);
                    }
                    return Ok(());
                }
            } else if stopped {
                self.extensions.spawn_after_turn(
                    self.clone(),
                    sid,
                    json!({ "call_id": call_id, "status": committed_state }),
                );
                return Ok(());
            }
        }
    }
}

fn is_context_overflow_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("context_length_exceeded")
        || lower.contains("maximum context length")
        || lower.contains("prompt is too long")
        || lower.contains("input is too long")
        || lower.contains("too many tokens")
        || lower.contains("exceeds the maximum number of tokens")
        || lower.contains("context window")
        || lower.contains("context_length")
}
