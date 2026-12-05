use super::{
    Provider,
    presets::{Directory, PresetModel},
};
use crate::{App, Error, Result, id::ProviderId, model::Protocol};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use reqwest::{Client, RequestBuilder, header::HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    borrow::Cow,
    collections::{BTreeSet, HashSet},
    convert::Infallible,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

const DIRECTORY_URL: &str = "https://models.dev/api.json";
const DIRECTORY_LIMIT: usize = 16 << 20;
const REMOTE_LIMIT: usize = 4 << 20;
const TIMEOUT: Duration = Duration::from_secs(15);
const TTL: Duration = Duration::from_secs(6 * 60 * 60);
const IDLE_EVICT: Duration = Duration::from_secs(10 * 60);
const REAP_INTERVAL: Duration = Duration::from_secs(60);
const RETRY_DELAY: Duration = Duration::from_secs(30);

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/catalog/presets", get(presets))
        .route("/providers/{id}/remote-models", get(remote_models))
}

fn upstream(source: &str, reason: &str) -> Error {
    Error(StatusCode::BAD_GATEWAY, format!("{source}: {reason}"))
}

async fn fetch(request: RequestBuilder, limit: usize, source: &'static str) -> Result<Vec<u8>> {
    let network = |error: reqwest::Error| {
        upstream(
            source,
            if error.is_timeout() {
                "request timed out"
            } else {
                "request failed"
            },
        )
    };
    let mut response = request.timeout(TIMEOUT).send().await.map_err(network)?;
    if !response.status().is_success() {
        return Err(upstream(
            source,
            &format!("upstream HTTP {}", response.status().as_u16()),
        ));
    }
    let too_large = || upstream(source, "response exceeds size limit");
    if response
        .content_length()
        .is_some_and(|len| len > limit as u64)
    {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network)? {
        if chunk.len() > limit - bytes.len() {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Clone, Default)]
struct Cached {
    attempted: Option<Instant>,
    last_used: Option<Instant>,
    directory: Option<Arc<Directory>>,
    error: Option<Error>,
}

impl Cached {
    fn usable(&self, started: Instant, refresh: bool) -> bool {
        let ttl = if self.error.is_some() {
            RETRY_DELAY
        } else {
            TTL
        };
        self.attempted
            .is_some_and(|at| at >= started || (!refresh && at.elapsed() < ttl))
    }

    fn result(self) -> Result<(Arc<Directory>, Option<String>)> {
        match self.directory {
            Some(dir) => Ok((
                dir,
                self.error.map(|e| format!("{e}. Using cached presets.")),
            )),
            None => Err(self
                .error
                .expect("a completed catalog attempt has a result")),
        }
    }
}

pub struct Discovery {
    cache: Mutex<Cached>,
    refresh: tokio::sync::Mutex<()>,
    remote_requests: Semaphore,
}

impl Default for Discovery {
    fn default() -> Self {
        Self {
            cache: Mutex::default(),
            refresh: Default::default(),
            remote_requests: Semaphore::new(4),
        }
    }
}

impl Discovery {
    pub fn evict_idle(&self) -> bool {
        let dropped = {
            let mut entry = self.cache.lock().unwrap();
            let idle = entry
                .last_used
                .is_some_and(|at| at.elapsed() >= IDLE_EVICT);
            let expired = entry.attempted.is_some_and(|at| at.elapsed() >= TTL);
            if entry.directory.is_some() && (idle || expired) {
                entry.attempted = None;
                entry.last_used = None;
                entry.error = None;
                entry.directory.take()
            } else {
                None
            }
        };
        if dropped.is_some() {
            drop(dropped);
            crate::heap::trim();
            true
        } else {
            false
        }
    }

    async fn directory(
        &self,
        client: &Client,
        refresh: bool,
    ) -> Result<(Arc<Directory>, Option<String>)> {
        let started = Instant::now();
        let cached = || {
            let mut entry = self.cache.lock().unwrap();
            if entry.usable(started, refresh) {
                entry.last_used = Some(Instant::now());
                Some(entry.clone().result())
            } else {
                None
            }
        };
        if let Some(result) = cached() {
            return result;
        }
        let _refresh = self.refresh.lock().await;
        if let Some(result) = cached() {
            return result;
        }
        let update = match fetch(client.get(DIRECTORY_URL), DIRECTORY_LIMIT, "models.dev").await {
            Ok(body) => {
                // Parse the ~6.5 MiB catalog JSON on a dedicated one-shot thread so its
                // temporary allocations/thread arena are released back to the OS on exit.
                let (tx, rx) = tokio::sync::oneshot::channel();
                std::thread::Builder::new()
                    .name("models-catalog".into())
                    .spawn(move || {
                        let parsed = Directory::parse(&body);
                        drop(body);
                        crate::heap::trim();
                        let _ = tx.send(parsed);
                    })
                    .map_err(|e| Error::internal(format!("catalog worker spawn failed: {e}")))?;
                rx.await
                    .map_err(|_| Error::internal("catalog worker stopped"))?
            }
            Err(error) => Err(error),
        };
        let now = Instant::now();
        let mut entry = self.cache.lock().unwrap();
        entry.attempted = Some(now);
        entry.last_used = Some(now);
        match update {
            Ok(dir) => {
                entry.directory = Some(Arc::new(dir));
                entry.error = None;
            }
            Err(error) => entry.error = Some(error),
        }
        entry.clone().result()
    }
}

pub async fn reap_idle(
    discovery: Arc<Discovery>,
    stopping: tokio_util::sync::CancellationToken,
) {
    let mut interval = tokio::time::interval(REAP_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    loop {
        tokio::select! {
            _ = stopping.cancelled() => break,
            _ = interval.tick() => {
                discovery.evict_idle();
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PresetQuery {
    refresh: Option<u8>,
}

async fn presets(State(app): State<App>, Query(query): Query<PresetQuery>) -> Result<Response> {
    if query.refresh.is_some_and(|n| n > 1) {
        return Err(Error::bad("refresh must be 0 or 1"));
    }
    let (directory, warning) = app
        .discovery
        .directory(&app.client, query.refresh == Some(1))
        .await?;
    let tail = format!(",\"warning\":{}}}", json!(warning));
    let chunks = [
        Bytes::from_static(b"{\"providers\":"),
        directory.encoded.clone(),
        Bytes::from(tail),
    ];
    let body = Body::from_stream(futures_util::stream::iter(chunks.map(Ok::<_, Infallible>)));
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

#[derive(Deserialize)]
struct ModelPage {
    data: Vec<RemoteId>,
    #[serde(default)]
    has_more: bool,
    last_id: Option<String>,
}

#[derive(Deserialize)]
struct RemoteId {
    id: String,
}

async fn list_remote(client: &Client, provider: &Provider) -> Result<BTreeSet<String>> {
    let base = provider.base_url.trim_end_matches('/');
    let anthropic = provider.protocol == Protocol::AnthropicMessages;
    let url = if anthropic && !base.ends_with("/v1") {
        format!("{base}/v1/models")
    } else {
        format!("{base}/models")
    };
    let mut url = reqwest::Url::parse(&url).map_err(|_| Error::bad("invalid provider base URL"))?;
    let mut headers = header::HeaderMap::new();
    if anthropic {
        headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
    }
    let key = provider.api_key.as_deref().filter(|key| !key.is_empty());
    if let Some(key) = key {
        let (name, value) = if anthropic {
            ("x-api-key", HeaderValue::from_str(key))
        } else {
            (
                "authorization",
                HeaderValue::from_str(&format!("Bearer {key}")),
            )
        };
        let mut value = value.map_err(|_| Error::bad("invalid provider API key header"))?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    let mut keys = BTreeSet::new();
    let mut cursors = HashSet::new();
    let mut remaining = REMOTE_LIMIT;
    for _ in 0..32 {
        let page = client.get(url.clone()).headers(headers.clone());
        let body = fetch(page, remaining, "provider model list").await?;
        remaining -= body.len();
        let page: ModelPage = tokio::task::spawn_blocking(move || serde_json::from_slice(&body))
            .await
            .map_err(|_| Error::internal("model list worker stopped"))?
            .map_err(|_| {
                upstream(
                    "provider model list",
                    "expected JSON with a data array of model IDs",
                )
            })?;
        for RemoteId { id } in page.data {
            if !id.trim().is_empty() && !key.is_some_and(|key| id.contains(key)) {
                keys.insert(id);
            }
            if keys.len() > 10_000 {
                return Err(upstream("provider model list", "too many model IDs"));
            }
        }
        if !page.has_more {
            return Ok(keys);
        }
        let cursor = page
            .last_id
            .filter(|id| !id.is_empty() && cursors.insert(id.clone()))
            .ok_or_else(|| upstream("provider model list", "invalid pagination cursor"))?;
        url.query_pairs_mut()
            .clear()
            .append_pair(if anthropic { "after_id" } else { "after" }, &cursor);
    }
    Err(upstream("provider model list", "too many pages"))
}

#[derive(Serialize)]
struct Candidate<'a> {
    #[serde(flatten)]
    model: Cow<'a, PresetModel>,
    exists: bool,
    matched: bool,
}

async fn remote_models(State(app): State<App>, Path(id): Path<ProviderId>) -> Result<Response> {
    let _permit = app.discovery.remote_requests.try_acquire().map_err(|_| {
        Error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many concurrent model list requests".into(),
        )
    })?;
    let provider = app.db.call(move |s| Provider::load(&s.conn, id)).await?;
    let keys = tokio::time::timeout(TIMEOUT, list_remote(&app.client, &provider))
        .await
        .map_err(|_| upstream("provider model list", "request timed out"))??;
    let (directory, warning) = match app.discovery.directory(&app.client, false).await {
        Ok((dir, warning)) => (Some(dir), warning),
        Err(error) => (None, Some(error.to_string())),
    };
    let (keys, existing) = app
        .db
        .call(move |s| {
            let mut stmt = s
                .conn
                .prepare_cached("SELECT model_key FROM llm_models WHERE provider_id=?")?;
            let mut rows = stmt.query([id])?;
            let mut existing = HashSet::new();
            while let Some(row) = rows.next()? {
                let key = row.get_ref(0)?.as_str().map_err(rusqlite::Error::from)?;
                if keys.contains(key) {
                    existing.insert(key.to_owned());
                }
            }
            Ok((keys, existing))
        })
        .await?;
    let bytes = tokio::task::spawn_blocking(move || {
        let metadata = directory
            .as_ref()
            .map(|d| d.models(&provider.name, &provider.base_url, provider.protocol))
            .unwrap_or_default();
        #[derive(Serialize)]
        struct ModelList<'a> {
            models: Vec<Candidate<'a>>,
            warning: Option<String>,
        }
        let models = keys
            .into_iter()
            .map(|key| {
                let found = metadata.binary_search_by(|m| m.model_key.cmp(&key)).ok();
                Candidate {
                    model: found.map_or_else(
                        || Cow::Owned(PresetModel::unknown(&key)),
                        |i| Cow::Borrowed(&metadata[i]),
                    ),
                    exists: existing.contains(&key),
                    matched: found.is_some(),
                }
            })
            .collect();
        serde_json::to_vec(&ModelList { models, warning }).expect("serializable model list")
    })
    .await
    .map_err(|_| Error::internal("model list worker stopped"))?;
    Ok(([(header::CONTENT_TYPE, "application/json")], bytes).into_response())
}
