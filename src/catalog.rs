use crate::{
    App, Error, Json, Query, Result,
    id::{Id, ModelId, Prefix, ProviderId},
    media,
    model::Protocol,
    pricing,
    store::DbTx,
};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension, Row, params, types::Type};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use std::collections::HashSet;

mod discovery;
mod presets;

pub use discovery::{Discovery, reap_idle};

type Document = Json<Map<String, Value>>;
pub fn routes() -> Router<App> {
    Router::new()
        .route("/providers", get(list_providers).post(create_provider))
        .route(
            "/providers/{id}",
            get(get_provider)
                .patch(patch_provider)
                .delete(archive_provider),
        )
        .route("/providers/{id}/restore", post(restore_provider))
        .merge(discovery::routes())
        .route("/models", get(list_models).post(create_model))
        .route(
            "/models/{id}",
            get(get_model).patch(patch_model).delete(archive_model),
        )
        .route("/models/{id}/restore", post(restore_model))
}

fn document<T: DeserializeOwned + Serialize>(old: Option<&T>, fields: Document) -> Result<T> {
    if fields.is_empty() {
        return Err(Error::bad("expected catalog fields"));
    }
    let mut value = match old {
        Some(previous) => json!(previous),
        None => json!({}),
    };
    value.as_object_mut().unwrap().extend(fields.0);
    serde_json::from_value(value).map_err(|e| Error::bad(e.to_string()))
}

fn record<T, K: Prefix>(
    conn: &Connection,
    select: &str,
    id: Id<K>,
    read: fn(&Row) -> rusqlite::Result<T>,
) -> Result<T> {
    let mut stmt = conn.prepare_cached(&format!("{select} WHERE id=?"))?;
    Ok(stmt.query_row([id], read)?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListOptions {
    #[serde(default)]
    include_archived: bool,
}

fn list<T>(
    conn: &Connection,
    select: &str,
    filter: &str,
    read: fn(&Row) -> rusqlite::Result<T>,
) -> Result<Json<Vec<T>>> {
    let mut stmt = conn.prepare_cached(&format!("{select} {filter} ORDER BY id"))?;
    let values = stmt.query_map([], read)?.collect::<rusqlite::Result<_>>()?;
    Ok(Json(values))
}

// The database worker commits this write atomically.
async fn set_archived<K: Prefix>(
    app: App,
    table: &'static str,
    id: Id<K>,
    archive: bool,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let timestamp = archive.then(crate::utc::now_ms);
                let ts = tx.tick_hlc()?;

                let clash_sql = match table {
                    "llm_providers" => {
                        "SELECT EXISTS(
                            SELECT 1 FROM llm_providers a JOIN llm_providers b ON b.id=?1
                            WHERE a.id != b.id AND a.archived_at IS NULL AND a.name = b.name
                        )"
                    }
                    "llm_models" => {
                        "SELECT EXISTS(
                            SELECT 1 FROM llm_models a JOIN llm_models b ON b.id=?1
                            WHERE a.id != b.id AND a.archived_at IS NULL
                              AND a.provider_id = b.provider_id AND a.model_key = b.model_key
                        )"
                    }
                    _ => unreachable!("unknown catalog table {table}"),
                };
                if !archive
                    && tx
                        .prepare_cached(clash_sql)?
                        .query_row([id], |r| r.get::<_, bool>(0))?
                {
                    return Err(Error::conflict(
                        "name is already in use by an active catalog entry",
                    ));
                }
                let val_sql = if archive {
                    "coalesce(archived_at, ?1)"
                } else {
                    "?1"
                };
                let sql =
                    format!("UPDATE {table} SET archived_at={val_sql}, archived_ts=?2 WHERE id=?3");
                if tx.execute(&sql, params![timestamp, ts, id])? == 0 {
                    return Err(rusqlite::Error::QueryReturnedNoRows.into());
                }
                let kind = if table == "llm_models" {
                    crate::cluster::ops::Record::Model
                } else {
                    crate::cluster::ops::Record::Provider
                };
                tx.record(kind, &[id.as_str()])?;
                tx.stage_catalog();
                Ok(())
            },
            |_, ()| Ok(StatusCode::NO_CONTENT),
        )
        .await
}

async fn archive_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> Result<StatusCode> {
    set_archived(app, "llm_providers", id, true).await
}

async fn restore_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> Result<StatusCode> {
    set_archived(app, "llm_providers", id, false).await
}

async fn archive_model(State(app): State<App>, Path(id): Path<ModelId>) -> Result<StatusCode> {
    set_archived(app, "llm_models", id, true).await
}

async fn restore_model(State(app): State<App>, Path(id): Path<ModelId>) -> Result<StatusCode> {
    set_archived(app, "llm_models", id, false).await
}

pub(crate) fn capability_columns(
    row: &rusqlite::Row<'_>,
    i: usize,
) -> rusqlite::Result<(bool, Value, Value, Value)> {
    Ok((
        row.get(i)?,
        row.get(i + 1)?,
        row.get(i + 2)?,
        row.get(i + 3)?,
    ))
}

pub fn validate_model_selection(
    conn: &Connection,
    id: ModelId,
    reasoning_effort: Option<&str>,
    cache_ttl: Option<&str>,
) -> Result<(Value, Protocol)> {
    let (modalities, efforts, cache_ttls, protocol) = available_capabilities(conn, id)?;
    for (label, value, allowed) in [
        ("effort", reasoning_effort, &efforts),
        ("cache_ttl", cache_ttl, &cache_ttls),
    ] {
        if let Some(val) = value
            && !allowed
                .as_array()
                .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(val)))
        {
            return Err(Error::bad(format!(
                "model {id} does not support {label} {val}; available: {allowed}"
            )));
        }
    }
    Ok((modalities, protocol))
}

pub fn available_capabilities(
    conn: &Connection,
    id: ModelId,
) -> Result<(Value, Value, Value, Protocol)> {
    let ((available, modalities, efforts, cache_ttls), protocol) = conn
        .prepare_cached(
            "SELECT available,input_modalities,reasoning_efforts,cache_ttls,protocol FROM model_catalog WHERE id=?",
        )?
        .query_row([id], |r| Ok((capability_columns(r, 0)?, r.get(4)?)))?;
    check_capabilities(id, available, &modalities, &efforts, &cache_ttls, protocol)?;
    Ok((modalities, efforts, cache_ttls, protocol))
}

pub(crate) fn check_capabilities(
    id: ModelId,
    available: bool,
    modalities: &Value,
    efforts: &Value,
    cache_ttls: &Value,
    protocol: Protocol,
) -> Result<()> {
    if !available {
        return Err(Error::conflict(format!(
            "model {id} or its provider is archived; select another model"
        )));
    }
    // Independent catalog edits can converge to an incompatible provider/model pair.
    if let Some(reason) = unsupported_capability(
        protocol,
        options(modalities),
        options(efforts),
        options(cache_ttls),
    ) {
        return Err(Error::conflict(format!("model {id}: {reason}")));
    }
    Ok(())
}

fn options(value: &Value) -> impl Iterator<Item = &str> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn unsupported_capability<'a>(
    protocol: Protocol,
    mut modalities: impl Iterator<Item = &'a str>,
    mut efforts: impl Iterator<Item = &'a str>,
    mut cache_ttls: impl Iterator<Item = &'a str>,
) -> Option<String> {
    if let Some(m) = modalities.find(|m| !supports_modality(protocol, m)) {
        return Some(format!("{} does not support {m} input", protocol.as_str()));
    }
    if let Some(e) = efforts.find(|e| !protocol.supports_effort(e)) {
        return Some(format!(
            "{} does not support reasoning_effort {e}",
            protocol.as_str()
        ));
    }
    cache_ttls
        .find(|ttl| !protocol.supports_cache_ttl(ttl))
        .map(|ttl| format!("{} does not support cache_ttl {ttl}", protocol.as_str()))
}

fn supports_modality(protocol: Protocol, modality: &str) -> bool {
    match modality {
        "text" | "image" => true,
        "audio" => protocol != Protocol::AnthropicMessages,
        "video" => protocol == Protocol::OpenaiResponses,
        _ => false,
    }
}

fn check_provider_models(conn: &Connection, id: ProviderId, protocol: Protocol) -> Result<()> {
    let mut stmt = conn.prepare_cached(
        "SELECT id,input_modalities,reasoning_efforts,cache_ttls FROM llm_models WHERE provider_id=? ORDER BY id",
    )?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        let model_id: ModelId = row.get(0)?;
        let modalities: Value = row.get(1)?;
        let efforts: Value = row.get(2)?;
        let cache_ttls: Value = row.get(3)?;
        if let Some(reason) = unsupported_capability(
            protocol,
            options(&modalities),
            options(&efforts),
            options(&cache_ttls),
        ) {
            return Err(Error::conflict(format!("model {model_id}: {reason}")));
        }
        let mut branches = conn
            .prepare_cached("SELECT id FROM branches WHERE model_id=? AND deleted=0 ORDER BY id")?;
        let mut brows = branches.query([model_id])?;
        while let Some(brow) = brows.next()? {
            let bid: crate::id::BranchId = brow.get(0)?;
            if crate::cluster::ledger::branch_complete(conn, bid)? {
                media::check_branch(conn, bid, protocol, &modalities)?;
            }
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    name: String,
    base_url: String,
    api_key: Option<String>,
    #[serde(default)]
    protocol: Protocol,
}

impl Provider {
    fn load(conn: &Connection, id: ProviderId) -> Result<Self> {
        let mut stmt = conn.prepare_cached(
            "SELECT name,base_url,api_key,protocol FROM llm_providers WHERE id=?",
        )?;
        Ok(stmt.query_row([id], |r| {
            Ok(Self {
                name: r.get(0)?,
                base_url: r.get(1)?,
                api_key: r.get(2)?,
                protocol: r.get(3)?,
            })
        })?)
    }
}

const PROVIDER: &str =
    "SELECT id,name,base_url,protocol,coalesce(api_key,'')<>'',archived_at FROM llm_providers";

#[derive(Serialize)]
struct ProviderInfo {
    id: ProviderId,
    name: String,
    base_url: String,
    protocol: Protocol,
    has_api_key: bool,
    archived_at: Option<i64>,
}

fn public_provider(row: &Row) -> rusqlite::Result<ProviderInfo> {
    Ok(ProviderInfo {
        id: row.get(0)?,
        name: row.get(1)?,
        base_url: row.get(2)?,
        protocol: row.get(3)?,
        has_api_key: row.get(4)?,
        archived_at: row.get(5)?,
    })
}

async fn get_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> Result<Json<ProviderInfo>> {
    app.db
        .call(move |s| Ok(Json(record(&s.conn, PROVIDER, id, public_provider)?)))
        .await
}

async fn list_providers(
    State(app): State<App>,
    Query(opts): Query<ListOptions>,
) -> Result<Json<Vec<ProviderInfo>>> {
    let filter = if opts.include_archived {
        ""
    } else {
        "WHERE archived_at IS NULL"
    };
    app.db
        .call(move |s| list(&s.conn, PROVIDER, filter, public_provider))
        .await
}

async fn save<T: Send + 'static, K: Prefix>(
    app: App,
    id: Option<Id<K>>,
    fields: Document,
    apply: fn(&mut DbTx<'_>, Option<Id<K>>, Document) -> Result<T>,
) -> Result<Json<T>> {
    app.db
        .write(move |tx| apply(tx, id, fields), |_, value| Ok(Json(value)))
        .await
}

fn save_provider(
    tx: &mut DbTx<'_>,
    id: Option<ProviderId>,
    fields: Document,
) -> Result<ProviderInfo> {
    let old = id.map(|id| Provider::load(tx, id)).transpose()?;
    let has_name = fields.contains_key("name");
    let has_base_url = fields.contains_key("base_url");
    let has_api_key = fields.contains_key("api_key");
    if has_api_key && !crate::delegation::current()?.data_scopes.secrets_write {
        return Err(Error::forbidden("provider key requires secrets_write"));
    }
    let has_protocol = fields.contains_key("protocol");
    let provider = document(old.as_ref(), fields)?;
    let url =
        reqwest::Url::parse(&provider.base_url).map_err(|_| Error::bad("invalid base_url"))?;
    if provider.name.trim().is_empty() {
        return Err(Error::bad("expected provider name"));
    }
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::bad(
            "expected HTTP(S) base_url without credentials, query or fragment",
        ));
    }
    if let Some(prev) = &old
        && prev.api_key.as_deref().is_some_and(|k| !k.is_empty())
        && has_base_url
        && !has_api_key
    {
        let prev_origin = reqwest::Url::parse(&prev.base_url).ok().map(|u| u.origin());
        if prev_origin != Some(url.origin()) {
            return Err(Error::bad(
                "set api_key explicitly when changing the provider origin",
            ));
        }
    }
    let id = match id {
        Some(id) => id,
        None => ProviderId::new()?,
    };
    if provider.protocol != Protocol::OpenaiResponses
        && old
            .as_ref()
            .is_some_and(|p| p.protocol != provider.protocol)
    {
        check_provider_models(tx, id, provider.protocol)?;
    }
    let is_archived = old.is_some()
        && tx
            .prepare_cached("SELECT archived_at IS NOT NULL FROM llm_providers WHERE id=?")?
            .query_row([id], |r| r.get::<_, bool>(0))?;
    if !is_archived {
        let clash: bool = tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM llm_providers WHERE name=?1 AND archived_at IS NULL AND id!=?2)",
            )?
            .query_row(params![&provider.name, id], |r| r.get(0))?;
        if clash {
            return Err(Error::conflict(
                "name is already in use by an active catalog entry",
            ));
        }
    }
    let ts = tx.tick_hlc()?;

    let api_key = provider.api_key.filter(|k| !k.is_empty());
    let name_ts = (old.is_none() || has_name).then_some(ts.as_str());
    let endpoint_ts = (old.is_none() || has_base_url || has_api_key).then_some(ts.as_str());
    let protocol_ts = (old.is_none() || has_protocol).then_some(ts.as_str());
    let id: ProviderId = tx.query_row(
        "INSERT INTO llm_providers(id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts)
         VALUES(?1,?2,?3,?4,?5,?3,?6,?3)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name,
           name_ts=coalesce(?7, llm_providers.name_ts),
           base_url=excluded.base_url,
           api_key=excluded.api_key,
           endpoint_ts=coalesce(?8, llm_providers.endpoint_ts),
           protocol=excluded.protocol,
           protocol_ts=coalesce(?9, llm_providers.protocol_ts)
         RETURNING id",
        params![
            id,
            provider.name,
            ts,
            provider.base_url,
            api_key,
            provider.protocol,

            name_ts,
            endpoint_ts,
            protocol_ts
        ],
        |r| r.get(0),
    )?;
    tx.record(crate::cluster::ops::Record::Provider, &[id.as_str()])?;
    tx.stage_catalog();
    record(tx, PROVIDER, id, public_provider)
}

async fn create_provider(
    State(app): State<App>,
    fields: Document,
) -> Result<(StatusCode, Json<ProviderInfo>)> {
    Ok((
        StatusCode::CREATED,
        save(app, None, fields, save_provider).await?,
    ))
}

async fn patch_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
    fields: Document,
) -> Result<Json<ProviderInfo>> {
    save(app, Some(id), fields, save_provider).await
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    provider_id: ProviderId,
    model_key: String,
    context_window_tokens: Option<i64>,
    max_output_tokens: Option<i64>,
    input_modalities: Vec<String>,
    #[serde(default)]
    reasoning_efforts: Vec<String>,
    #[serde(default)]
    cache_ttls: Vec<String>,
    pricing: Option<Value>,
}

const MODEL: &str = "SELECT id,provider_id,model_key,context_window_tokens,max_output_tokens,input_modalities,reasoning_efforts,cache_ttls,pricing,archived_at,provider_archived_at FROM model_catalog";

fn string_array(row: &Row, index: usize) -> rusqlite::Result<Vec<String>> {
    let raw: String = row.get(index)?;
    serde_json::from_str(&raw)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(e)))
}

pub(crate) fn validate_synced_model(m: &crate::cluster::ledger::ModelWire) -> Result<()> {
    let strings = |s: &str| {
        serde_json::from_str::<Vec<String>>(s)
            .map_err(|_| Error::bad("invalid replicated model capabilities"))
    };
    Model {
        provider_id: m.provider_id,
        model_key: m.model_key.clone(),
        context_window_tokens: m.context_window_tokens,
        max_output_tokens: m.max_output_tokens,
        input_modalities: strings(&m.input_modalities)?,
        reasoning_efforts: strings(&m.reasoning_efforts)?,
        cache_ttls: strings(&m.cache_ttls)?,
        pricing: m
            .pricing
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| Error::bad("invalid replicated model pricing"))?,
    }
    .validate()
}
impl Model {
    fn read(row: &Row) -> rusqlite::Result<Self> {
        Ok(Self {
            provider_id: row.get(1)?,
            model_key: row.get(2)?,
            context_window_tokens: row.get(3)?,
            max_output_tokens: row.get(4)?,
            input_modalities: string_array(row, 5)?,
            reasoning_efforts: string_array(row, 6)?,
            cache_ttls: string_array(row, 7)?,
            pricing: row.get(8)?,
        })
    }

    fn validate(&self) -> Result<()> {
        if self.model_key.trim().is_empty() {
            return Err(Error::bad("expected model_key"));
        }
        if self.context_window_tokens.is_some_and(|n| n <= 0) {
            return Err(Error::bad(
                "expected positive context_window_tokens or null",
            ));
        }
        if self.max_output_tokens.is_some_and(|n| n <= 0) {
            return Err(Error::bad("expected positive max_output_tokens or null"));
        }
        let mut seen = HashSet::new();
        if self.input_modalities.is_empty()
            || self.input_modalities.iter().any(|m| {
                !matches!(m.as_str(), "text" | "image" | "audio" | "video") || !seen.insert(m)
            })
        {
            return Err(Error::bad(
                "expected distinct input_modalities from text, image, audio, video",
            ));
        }
        seen.clear();
        if self
            .reasoning_efforts
            .iter()
            .any(|e| e.is_empty() || e.trim() != e || !seen.insert(e))
        {
            return Err(Error::bad("expected distinct nonblank reasoning_efforts"));
        }
        seen.clear();
        if self
            .cache_ttls
            .iter()
            .any(|t| !matches!(t.as_str(), "5m" | "1h") || !seen.insert(t))
        {
            return Err(Error::bad("expected distinct cache_ttls from 5m, 1h"));
        }
        pricing::validate(self.pricing.as_ref().unwrap_or(&Value::Null))
    }

    fn check_update(&self, conn: &Connection, id: ModelId, old: &Self) -> Result<()> {
        if (self.provider_id != old.provider_id || self.model_key != old.model_key)
            && conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE model_id=?)",
                [id],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Error::conflict(
                "provider_id and model_key are fixed after the first run",
            ));
        }
        let fewer_efforts = old
            .reasoning_efforts
            .iter()
            .any(|e| !self.reasoning_efforts.contains(e));
        let fewer_ttls = old.cache_ttls.iter().any(|t| !self.cache_ttls.contains(t));
        let fewer_modalities = old
            .input_modalities
            .iter()
            .any(|m| !self.input_modalities.contains(m));
        if !fewer_efforts && !fewer_ttls && !fewer_modalities {
            return Ok(());
        }
        let modalities = json!(self.input_modalities);
        let protocol: Protocol = conn
            .prepare_cached("SELECT protocol FROM llm_providers WHERE id=?")?
            .query_row([self.provider_id], |r| r.get(0))?;
        let mut branches = conn.prepare_cached(
            "SELECT id,reasoning_effort,cache_ttl FROM branches WHERE model_id=? AND deleted=0 ORDER BY id",
        )?;
        let mut rows = branches.query([id])?;
        while let Some(row) = rows.next()? {
            let bid: crate::id::BranchId = row.get(0)?;
            if fewer_efforts
                && let Some(e) = row.get::<_, Option<String>>(1)?
                && !self.reasoning_efforts.contains(&e)
            {
                return Err(Error::conflict(format!(
                    "reasoning_effort {e} is in use by branch {bid}"
                )));
            }
            if fewer_ttls
                && let Some(t) = row.get::<_, Option<String>>(2)?
                && !self.cache_ttls.contains(&t)
            {
                return Err(Error::conflict(format!(
                    "cache_ttl {t} is in use by branch {bid}"
                )));
            }
            if fewer_modalities {
                if !crate::cluster::ledger::branch_complete(conn, bid)? {
                    return Err(Error::conflict(format!(
                        "branch {bid} message history is incomplete locally; sync before removing model input modalities"
                    )));
                }
                media::check_branch(conn, bid, protocol, &modalities)?;
            }
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct ModelInfo {
    id: ModelId,
    provider_id: ProviderId,
    model_key: String,
    context_window_tokens: Option<i64>,
    max_output_tokens: Option<i64>,
    input_modalities: Vec<String>,
    reasoning_efforts: Vec<String>,
    cache_ttls: Vec<String>,
    pricing: Option<Value>,
    archived_at: Option<i64>,
    provider_archived_at: Option<i64>,
}

fn public_model(row: &Row) -> rusqlite::Result<ModelInfo> {
    let model = Model::read(row)?;
    Ok(ModelInfo {
        id: row.get(0)?,
        provider_id: model.provider_id,
        model_key: model.model_key,
        context_window_tokens: model.context_window_tokens,
        max_output_tokens: model.max_output_tokens,
        input_modalities: model.input_modalities,
        reasoning_efforts: model.reasoning_efforts,
        cache_ttls: model.cache_ttls,
        pricing: model.pricing,
        archived_at: row.get(9)?,
        provider_archived_at: row.get(10)?,
    })
}

async fn get_model(State(app): State<App>, Path(id): Path<ModelId>) -> Result<Json<ModelInfo>> {
    app.db
        .call(move |s| Ok(Json(record(&s.conn, MODEL, id, public_model)?)))
        .await
}

async fn list_models(
    State(app): State<App>,
    Query(opts): Query<ListOptions>,
) -> Result<Json<Vec<ModelInfo>>> {
    let filter = if opts.include_archived {
        ""
    } else {
        "WHERE available"
    };
    app.db
        .call(move |s| list(&s.conn, MODEL, filter, public_model))
        .await
}

fn save_model(tx: &mut DbTx<'_>, id: Option<ModelId>, fields: Document) -> Result<ModelInfo> {
    let old = id
        .map(|id| record(tx, MODEL, id, Model::read))
        .transpose()?;
    let has_identity = fields.contains_key("provider_id") || fields.contains_key("model_key");
    let has_cw = fields.contains_key("context_window_tokens");
    let has_max_output = fields.contains_key("max_output_tokens");
    let has_modalities = fields.contains_key("input_modalities");
    let has_efforts = fields.contains_key("reasoning_efforts");
    let has_cache_ttls = fields.contains_key("cache_ttls");
    let has_pricing = fields.contains_key("pricing");
    let model = document(old.as_ref(), fields)?;
    model.validate()?;
    let (protocol, archived) = tx
        .prepare_cached("SELECT protocol,archived_at IS NOT NULL FROM llm_providers WHERE id=?")?
        .query_row([model.provider_id], |r| {
            Ok((r.get(0)?, r.get::<_, bool>(1)?))
        })
        .optional()?
        .ok_or_else(|| Error::bad("unknown provider_id"))?;
    if archived
        && old
            .as_ref()
            .is_none_or(|previous| previous.provider_id != model.provider_id)
    {
        return Err(Error::conflict("cannot add models to an archived provider"));
    }
    if let Some(reason) = unsupported_capability(
        protocol,
        model.input_modalities.iter().map(String::as_str),
        model.reasoning_efforts.iter().map(String::as_str),
        model.cache_ttls.iter().map(String::as_str),
    ) {
        return Err(Error::bad(reason));
    }
    if let (Some(id), Some(old)) = (id, old.as_ref()) {
        model.check_update(tx, id, old)?;
    }
    let id = match id {
        Some(id) => id,
        None => ModelId::new()?,
    };
    let is_archived = old.is_some()
        && tx
            .prepare_cached("SELECT archived_at IS NOT NULL FROM llm_models WHERE id=?")?
            .query_row([id], |r| r.get::<_, bool>(0))?;
    if !is_archived {
        let clash: bool = tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM llm_models WHERE provider_id=?1 AND model_key=?2 AND archived_at IS NULL AND id!=?3)",
            )?
            .query_row(params![model.provider_id, &model.model_key, id], |r| r.get(0))?;
        if clash {
            return Err(Error::conflict(
                "name is already in use by an active catalog entry",
            ));
        }
    }
    let ts = tx.tick_hlc()?;

    let is_new = old.is_none();
    let id_ts = (is_new || has_identity).then_some(ts.as_str());
    let cw_ts = (is_new || has_cw).then_some(ts.as_str());
    let max_output_ts = (is_new || has_max_output).then_some(ts.as_str());
    let mod_ts = (is_new || has_modalities).then_some(ts.as_str());
    let eff_ts = (is_new || has_efforts).then_some(ts.as_str());
    let ttl_ts = (is_new || has_cache_ttls).then_some(ts.as_str());
    let price_ts = (is_new || has_pricing).then_some(ts.as_str());
    let id: ModelId = tx.query_row(
        "INSERT INTO llm_models(
            id,provider_id,model_key,identity_ts,
            context_window_tokens,context_window_ts,
            max_output_tokens,max_output_ts,
            input_modalities,input_modalities_ts,
            reasoning_efforts,reasoning_efforts_ts,
            cache_ttls,cache_ttls_ts,
            pricing,pricing_ts
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)
         ON CONFLICT(id) DO UPDATE SET
           provider_id=excluded.provider_id,
           model_key=excluded.model_key,
           identity_ts=coalesce(?17, llm_models.identity_ts),
           context_window_tokens=excluded.context_window_tokens,
           context_window_ts=coalesce(?18, llm_models.context_window_ts),
           max_output_tokens=excluded.max_output_tokens,
           max_output_ts=coalesce(?19, llm_models.max_output_ts),
           input_modalities=excluded.input_modalities,
           input_modalities_ts=coalesce(?20, llm_models.input_modalities_ts),
           reasoning_efforts=excluded.reasoning_efforts,
           reasoning_efforts_ts=coalesce(?21, llm_models.reasoning_efforts_ts),
           cache_ttls=excluded.cache_ttls,
           cache_ttls_ts=coalesce(?22, llm_models.cache_ttls_ts),
           pricing=excluded.pricing,
           pricing_ts=coalesce(?23, llm_models.pricing_ts)
         RETURNING id",
        params![
            id,
            model.provider_id,
            model.model_key,
            ts,
            model.context_window_tokens,
            ts,
            model.max_output_tokens,
            ts,
            json!(model.input_modalities),
            ts,
            json!(model.reasoning_efforts),
            ts,
            json!(model.cache_ttls),
            ts,
            model.pricing,
            ts,
            id_ts,
            cw_ts,
            max_output_ts,
            mod_ts,
            eff_ts,
            ttl_ts,
            price_ts
        ],
        |r| r.get(0),
    )?;
    tx.record(crate::cluster::ops::Record::Model, &[id.as_str()])?;
    tx.stage_catalog();
    record(tx, MODEL, id, public_model)
}

async fn create_model(
    State(app): State<App>,
    fields: Document,
) -> Result<(StatusCode, Json<ModelInfo>)> {
    Ok((
        StatusCode::CREATED,
        save(app, None, fields, save_model).await?,
    ))
}

async fn patch_model(
    State(app): State<App>,
    Path(id): Path<ModelId>,
    fields: Document,
) -> Result<Json<ModelInfo>> {
    save(app, Some(id), fields, save_model).await
}

pub fn model_input_modalities(conn: &Connection, id: ModelId) -> Result<(Value, Protocol)> {
    conn.prepare_cached("SELECT input_modalities,protocol FROM model_catalog WHERE id=?")?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
        .ok_or_else(|| Error::bad("unknown model_id"))
}
