mod validation;
use crate::{
    Error, Result,
    store::{Db, DbTx},
};
use mygo_types::Protocol;
use mygo_types::id::{Id, ModelId, Prefix, ProviderId};
use rusqlite::{Connection, OptionalExtension, Row, params, types::Type};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use std::collections::{BTreeSet, HashSet};
pub(crate) use validation::check_call_input;

use url::Url;
type Document = Map<String, Value>;

fn document<T: DeserializeOwned + Serialize>(old: Option<&T>, fields: Document) -> Result<T> {
    if fields.is_empty() {
        return Err(Error::bad("expected catalog fields"));
    }
    let mut value = match old {
        Some(previous) => json!(previous),
        None => json!({}),
    };
    value.as_object_mut().unwrap().extend(fields);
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

fn list<T>(
    conn: &Connection,
    select: &str,
    filter: &str,
    read: fn(&Row) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut stmt = conn.prepare_cached(&format!("{select} {filter} ORDER BY id"))?;
    let values = stmt.query_map([], read)?.collect::<rusqlite::Result<_>>()?;
    Ok(values)
}

// The database worker commits this write atomically.
async fn set_archived<K: Prefix>(
    db: &Db,
    table: &'static str,
    id: Id<K>,
    archive: bool,
) -> Result<()> {
    db.write(
        move |tx| {
            let archived = tx
                .prepare_cached(&format!(
                    "SELECT archived_at IS NOT NULL FROM {table} WHERE id=?"
                ))?
                .query_row([id], |r| r.get::<_, bool>(0))?;
            if archive == archived {
                return Ok(());
            }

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
            let ts = tx.tick_hlc()?;
            tx.execute(
                &format!("UPDATE {table} SET archived_at=?,hlc_ts=? WHERE id=?"),
                params![archive.then(mygo_base::utc::now_ms), ts, id],
            )?;
            tx.stage_catalog();
            Ok(())
        },
        |_, ()| Ok(()),
    )
    .await
}

fn capability_columns(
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

pub(crate) fn validate_model_selection(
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

pub(crate) fn available_capabilities(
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

fn check_capabilities(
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

pub fn supports_modality(protocol: Protocol, modality: &str) -> bool {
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
        if mygo_model::input::require(&modalities, "text").is_ok() {
            continue;
        }
        let mut branches = conn
            .prepare_cached("SELECT id FROM branches WHERE model_id=? AND deleted=0 ORDER BY id")?;
        let mut brows = branches.query([model_id])?;
        while let Some(brow) = brows.next()? {
            let bid: mygo_types::id::BranchId = brow.get(0)?;
            if crate::cluster::ledger::branch_complete(conn, bid)? {
                validation::check_branch(conn, bid, &modalities)?;
            }
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Provider {
    pub name: String,
    pub base_url: String,
    pub api_key: Option<String>,
    #[serde(default)]
    pub protocol: Protocol,
}

impl Provider {
    fn load(conn: &Connection, id: ProviderId) -> Result<Self> {
        let mut stmt = conn.prepare_cached(
            "SELECT name,base_url,api_key,protocol FROM provider_catalog WHERE id=?",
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
    "SELECT id,name,base_url,protocol,api_key IS NOT NULL,archived_at FROM provider_catalog";

#[derive(Serialize)]
pub struct ProviderInfo {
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

pub(crate) fn provider_origin(base_url: &str) -> Result<String> {
    let url = Url::parse(base_url).map_err(|_| Error::bad("invalid base_url"))?;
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
    Ok(url.origin().ascii_serialization())
}

fn save_provider(
    tx: &mut DbTx<'_>,
    id: Option<ProviderId>,
    fields: Document,
) -> Result<ProviderInfo> {
    let old = id.map(|id| Provider::load(tx, id)).transpose()?;
    let has_api_key = fields.contains_key("api_key");
    let mut provider = document(old.as_ref(), fields)?;
    provider.api_key = provider.api_key.filter(|k| !k.is_empty());
    let origin = provider_origin(&provider.base_url)?;
    if provider.name.trim().is_empty() {
        return Err(Error::bad("expected provider name"));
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
    let (archived_at, old_origin, endpoint_ref, known): (Option<i64>, String, String, bool) =
        if old.is_some() {
            tx.prepare_cached(
                "SELECT archived_at,origin,endpoint_ref,key_known FROM provider_catalog WHERE id=?",
            )?
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        } else {
            (None, String::new(), String::new(), false)
        };
    let moved = old.is_some() && old_origin != origin;
    let catalog_changed = old.as_ref().is_none_or(|p| {
        p.name != provider.name
            || p.base_url != provider.base_url
            || p.protocol != provider.protocol
    });

    // Only the initial binding and a change of origin affect both records.
    // A privately retained row is still editable by the local administrator.
    let mut write_secret = false;
    if old.is_none() || moved || has_api_key {
        let delegated = crate::delegation::current()?.data_scopes.secrets_write;
        let local = crate::cluster::gov::self_effective_acl(tx, tx.ceiling)?.data;
        let private = !local.secrets_write && tx.prepare_cached(
            "SELECT 1 FROM sync_excluded WHERE scope='secrets' AND item_key=json_array('llm_provider_secrets',?1)
                AND EXISTS(SELECT 1 FROM sync_excluded WHERE scope='catalog' AND item_key=json_array('llm_providers',?1))"
        )?.exists([id])?;
        let allowed = delegated && (local.secrets_write || private);
        if !allowed && (has_api_key || moved) {
            return Err(Error::forbidden(
                "provider key or origin change requires secrets_write",
            ));
        }
        if moved && !has_api_key && (!known || provider.api_key.is_some()) {
            return Err(Error::bad(
                "set api_key explicitly or clear it when changing the provider origin",
            ));
        }
        write_secret = allowed
            && (moved || !known || old.as_ref().is_some_and(|p| p.api_key != provider.api_key));
    }
    if !catalog_changed && !write_secret {
        return record(tx, PROVIDER, id, public_provider);
    }
    if catalog_changed && archived_at.is_none() {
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
    let endpoint_ref = if old.is_none() || moved {
        crate::cluster::ledger::random_ref()?
    } else {
        endpoint_ref
    };
    let ts = tx.tick_hlc()?;
    if catalog_changed {
        crate::cluster::ledger::ProviderWire {
            id,
            name: provider.name,
            base_url: provider.base_url,
            endpoint_ref: endpoint_ref.clone(),
            protocol: provider.protocol,
            archived_at,
            hlc_ts: ts.clone(),
        }
        .write(tx)?;
    }
    if write_secret {
        crate::cluster::ledger::ProviderSecretWire {
            provider_id: id,
            origin,
            endpoint_ref,
            api_key: provider.api_key,
            hlc_ts: ts,
        }
        .write(tx)?;
    }
    tx.stage_catalog();
    record(tx, PROVIDER, id, public_provider)
}

#[derive(Serialize, Deserialize, PartialEq)]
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

pub(crate) fn check_model_identity(conn: &Connection, id: ModelId) -> Result<()> {
    if conn
        .prepare_cached("SELECT 1 FROM runs WHERE model_id=?")?
        .exists([id])?
    {
        return Err(Error::conflict(
            "provider_id and model_key are fixed after the first run",
        ));
    }
    Ok(())
}

pub(crate) fn validate_synced_model(m: &mut crate::cluster::ledger::ModelWire) -> Result<()> {
    let strings = |s: &str| {
        serde_json::from_str::<Vec<String>>(s)
            .map_err(|_| Error::bad("invalid replicated model capabilities"))
    };
    let model = Model {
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
    };
    model.validate()?;
    if model.pricing.as_ref().is_some_and(Value::is_null) {
        return Err(Error::bad("invalid replicated model pricing"));
    }
    *m = model.wire(m.id, m.archived_at, std::mem::take(&mut m.hlc_ts));
    Ok(())
}
impl Model {
    fn wire(
        self,
        id: ModelId,
        archived_at: Option<i64>,
        hlc_ts: String,
    ) -> crate::cluster::ledger::ModelWire {
        crate::cluster::ledger::ModelWire {
            id,
            provider_id: self.provider_id,
            model_key: self.model_key,
            context_window_tokens: self.context_window_tokens,
            max_output_tokens: self.max_output_tokens,
            input_modalities: json!(self.input_modalities).to_string(),
            reasoning_efforts: json!(self.reasoning_efforts).to_string(),
            cache_ttls: json!(self.cache_ttls).to_string(),
            pricing: self.pricing.map(|v| v.to_string()),
            archived_at,
            hlc_ts,
        }
    }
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
        mygo_model::pricing::validate(self.pricing.as_ref().unwrap_or(&Value::Null))
            .map_err(Into::into)
    }

    fn check_update(&self, conn: &Connection, id: ModelId, old: &Self) -> Result<()> {
        if self.provider_id != old.provider_id || self.model_key != old.model_key {
            check_model_identity(conn, id)?;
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
        let mut branches = conn.prepare_cached(
            "SELECT id,reasoning_effort,cache_ttl FROM branches WHERE model_id=? AND deleted=0 ORDER BY id",
        )?;
        let mut rows = branches.query([id])?;
        while let Some(row) = rows.next()? {
            let bid: mygo_types::id::BranchId = row.get(0)?;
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
                validation::check_branch(conn, bid, &modalities)?;
            }
        }
        Ok(())
    }
}

#[derive(Serialize)]
pub struct ModelInfo {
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

fn save_model(tx: &mut DbTx<'_>, id: Option<ModelId>, fields: Document) -> Result<ModelInfo> {
    let old = id
        .map(|id| record(tx, MODEL, id, Model::read))
        .transpose()?;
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
    if old.as_ref() == Some(&model) {
        return record(tx, MODEL, id, public_model);
    }
    let archived_at: Option<i64> = if old.is_some() {
        tx.prepare_cached("SELECT archived_at FROM llm_models WHERE id=?")?
            .query_row([id], |r| r.get(0))?
    } else {
        None
    };
    if archived_at.is_none() {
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

    model.wire(id, archived_at, ts).write(tx)?;
    tx.stage_catalog();
    record(tx, MODEL, id, public_model)
}

pub(crate) fn model_input_modalities(conn: &Connection, id: ModelId) -> Result<(Value, Protocol)> {
    conn.prepare_cached("SELECT input_modalities,protocol FROM model_catalog WHERE id=?")?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?
        .ok_or_else(|| Error::bad("unknown model_id"))
}

pub async fn get_provider(db: &Db, id: ProviderId) -> Result<ProviderInfo> {
    db.call(move |s| record(&s.conn, PROVIDER, id, public_provider))
        .await
}

pub async fn list_providers(db: &Db, include_archived: bool) -> Result<Vec<ProviderInfo>> {
    let filter = if include_archived {
        ""
    } else {
        "WHERE archived_at IS NULL"
    };
    db.call(move |s| list(&s.conn, PROVIDER, filter, public_provider))
        .await
}

pub async fn put_provider(
    db: &Db,
    id: Option<ProviderId>,
    fields: Document,
) -> Result<ProviderInfo> {
    db.write(
        move |tx| save_provider(tx, id, fields),
        |_, value| Ok(value),
    )
    .await
}

pub async fn set_provider_archived(db: &Db, id: ProviderId, archive: bool) -> Result<()> {
    set_archived(db, "llm_providers", id, archive).await
}

pub async fn get_model(db: &Db, id: ModelId) -> Result<ModelInfo> {
    db.call(move |s| record(&s.conn, MODEL, id, public_model))
        .await
}

pub async fn list_models(db: &Db, include_archived: bool) -> Result<Vec<ModelInfo>> {
    let filter = if include_archived {
        ""
    } else {
        "WHERE available"
    };
    db.call(move |s| list(&s.conn, MODEL, filter, public_model))
        .await
}

pub async fn put_model(db: &Db, id: Option<ModelId>, fields: Document) -> Result<ModelInfo> {
    db.write(move |tx| save_model(tx, id, fields), |_, value| Ok(value))
        .await
}

pub async fn set_model_archived(db: &Db, id: ModelId, archive: bool) -> Result<()> {
    set_archived(db, "llm_models", id, archive).await
}

pub async fn discovery_provider(db: &Db, id: ProviderId) -> Result<Provider> {
    db.call(move |s| Provider::load(&s.conn, id)).await
}

pub async fn match_remote_models(
    db: &Db,
    id: ProviderId,
    keys: BTreeSet<String>,
) -> Result<(BTreeSet<String>, HashSet<String>)> {
    db.call(move |s| {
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
    .await
}
