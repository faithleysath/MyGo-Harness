use crate::api::http::ApiResult;
use crate::{Error, Result, daemon::App};
use axum::{
    Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use mygo_state::catalog::{self, Provider};
use mygo_types::Protocol;
use mygo_types::id::ProviderId;
use reqwest::{Client, RequestBuilder, header::HeaderValue};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashSet},
    time::Duration,
};
use tokio::sync::Semaphore;

const REMOTE_LIMIT: usize = 4 << 20;
const TIMEOUT: Duration = Duration::from_secs(15);

pub(super) fn routes() -> Router<App> {
    Router::new().route("/providers/{id}/remote-models", get(remote_models))
}

fn upstream(source: &str, reason: &str) -> Error {
    Error::new(StatusCode::BAD_GATEWAY, format!("{source}: {reason}"))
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

pub struct Discovery {
    remote_requests: Semaphore,
}

impl Default for Discovery {
    fn default() -> Self {
        Self {
            remote_requests: Semaphore::new(4),
        }
    }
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
    model_key: &'a str,
    exists: bool,
}

async fn remote_models(State(app): State<App>, Path(id): Path<ProviderId>) -> ApiResult<Response> {
    let _permit = app.discovery.remote_requests.try_acquire().map_err(|_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "too many concurrent model list requests".into(),
        )
    })?;
    let provider = catalog::discovery_provider(&app.db, id).await?;
    let keys = tokio::time::timeout(TIMEOUT, list_remote(&app.client, &provider))
        .await
        .map_err(|_| upstream("provider model list", "request timed out"))??;
    let (keys, existing) = catalog::match_remote_models(&app.db, id, keys).await?;
    let bytes = tokio::task::spawn_blocking(move || {
        #[derive(Serialize)]
        struct ModelList<'a> {
            models: Vec<Candidate<'a>>,
        }
        let models = keys
            .iter()
            .map(|key| Candidate {
                model_key: key,
                exists: existing.contains(key),
            })
            .collect();
        serde_json::to_vec(&ModelList { models }).expect("serializable model list")
    })
    .await
    .map_err(|_| Error::internal("model list worker stopped"))?;
    Ok(([(header::CONTENT_TYPE, "application/json")], bytes).into_response())
}
