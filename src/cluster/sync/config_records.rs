use super::*;
use crate::principal::{BlobOwnerKind, BlobScope};
use crate::{
    blobs,
    cluster::ledger::{self, ProviderWire, *},
    id::ProviderId,
    store::DbTx,
};
use serde_json::Value;

pub(super) enum ConfigRecord {
    Provider(ProviderWire),
    Model(ModelWire),
    Mcp(McpServerWire),
    Extension(ExtensionWire),
    File(ExtensionFileWire, Option<blobs::PreparedBlob>),
    Kv(ExtKvWire),
    ProviderKey(ProviderKey),
    Config(ExtConfig),
    BranchConfig(BranchConfig),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BranchConfig {
    id: BranchId,
    extension_configs_json: String,
    extension_configs_ts: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProviderKey {
    id: ProviderId,
    base_url: String,
    api_key: Option<String>,
    endpoint_ts: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ExtConfig {
    id: String,
    content_hash: String,
    config_json: String,
    config_ts: String,
}

fn shared_extension(conn: &rusqlite::Connection, id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM extensions WHERE id=? AND scope='cluster'")?
        .exists([id])?)
}

impl ConfigRecord {
    pub fn apply(self, tx: &mut DbTx<'_>) -> Result<bool> {
        match self {
            Self::BranchConfig(c) => {
                let configs = serde_json::from_str::<serde_json::Map<String, Value>>(
                    &c.extension_configs_json,
                )
                .map_err(|_| Error::bad("invalid branch extension configs"))?;
                if c.extension_configs_json.len() > 65536
                    || configs.len() > 64
                    || !configs.values().all(Value::is_object)
                {
                    return Err(Error::bad("invalid branch extension configs"));
                }
                let Some(ts) = tx
                    .prepare_cached("SELECT extension_configs_ts FROM branches WHERE id=?")?
                    .query_row([c.id], |r| r.get::<_, String>(0))
                    .optional()?
                else {
                    return Ok(false);
                };
                tx.observe_hlc(&c.extension_configs_ts)?;
                if ts < c.extension_configs_ts {
                    tx.execute("UPDATE branches SET extension_configs_json=?, extension_configs_ts=? WHERE id=?", (c.extension_configs_json, c.extension_configs_ts, c.id))?;
                }
            }
            Self::Provider(mut p) => {
                // Moving an endpoint must never send the old destination's key to the new one.
                p.api_key = None;
                let url = reqwest::Url::parse(&p.base_url)
                    .map_err(|_| Error::bad("invalid provider destination"))?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                    || url.query().is_some()
                {
                    return Err(Error::bad("invalid provider destination"));
                }
                ledger::merge_public_provider(tx, &p)?;
            }
            Self::ProviderKey(p) => {
                let state: Option<(String, String)> = tx
                    .prepare_cached("SELECT base_url,endpoint_ts FROM llm_providers WHERE id=?")?
                    .query_row([p.id], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()?;
                let Some((url, ts)) = state else {
                    return Ok(false);
                };
                if ts < p.endpoint_ts {
                    return Ok(false);
                }
                if ts == p.endpoint_ts && url == p.base_url {
                    tx.execute(
                        "UPDATE llm_providers SET api_key=?,key_known=1 WHERE id=?",
                        (p.api_key, p.id),
                    )?;
                }
            }
            Self::Model(m) => {
                if !tx
                    .prepare_cached("SELECT 1 FROM llm_providers WHERE id=?")?
                    .exists([m.provider_id])?
                {
                    return Ok(false);
                }
                ledger::merge_model_wire(tx, &m)?;
            }
            Self::Mcp(m) => {
                ledger::merge_mcp_server_wire(tx, &m)?;
            }
            Self::Extension(e) => {
                ledger::merge_extension_wire(tx, &e)?;
            }
            Self::Config(c) => {
                let state: Option<(String, String, String)> = tx
                    .prepare_cached(
                        "SELECT scope,content_hash,config_ts FROM extensions WHERE id=?",
                    )?
                    .query_row([&c.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .optional()?;
                let Some((scope, hash, ts)) = state else {
                    return Ok(false);
                };
                if scope != "cluster" || hash != c.content_hash {
                    return Ok(false);
                }
                tx.observe_hlc(&c.config_ts)?;
                if ts < c.config_ts {
                    if !serde_json::from_str::<Value>(&c.config_json).is_ok_and(|v| v.is_object()) {
                        return Err(Error::bad("invalid extension config"));
                    }
                    tx.execute(
                        "UPDATE extensions SET config_json=?,config_ts=? WHERE id=?",
                        (c.config_json, c.config_ts, c.id),
                    )?;
                }
            }
            Self::File(f, verified) => {
                if !shared_extension(tx, &f.ext_id)? {
                    return Ok(false);
                }
                ledger::merge_extension_file_wire(tx, &f, verified.as_ref())?;
            }
            Self::Kv(k) => {
                if !shared_extension(tx, &k.ext_id)? {
                    return Ok(false);
                }
                return ledger::merge_ext_kv_wire(tx, &k);
            }
        }
        Ok(true)
    }
    pub async fn decode(
        engine: &SyncEngine,
        peer: &str,
        mgen: i64,
        scope: Scope,
        kind: &str,
        mut value: Value,
    ) -> Result<Option<Self>> {
        let invalid = |_| Error::bad("invalid configuration operation");
        let map = value
            .as_object_mut()
            .ok_or_else(|| Error::bad("invalid configuration object"))?;
        match (scope, kind) {
            (Scope::Secrets, "branch.config") => {
                return Ok(Some(Self::BranchConfig(
                    serde_json::from_value(value).map_err(invalid)?,
                )));
            }
            (Scope::Secrets, "ext.upsert") => {
                return Ok(Some(Self::Config(
                    serde_json::from_value(value).map_err(invalid)?,
                )));
            }
            (Scope::Secrets, "provider.upsert") => {
                return Ok(Some(Self::ProviderKey(
                    serde_json::from_value(value).map_err(invalid)?,
                )));
            }
            _ => (),
        }
        for field in ["enabled", "auto_attach", "deleted"] {
            if let Some(v) = map.get_mut(field)
                && let Some(n) = v.as_i64()
            {
                if !matches!(n, 0 | 1) {
                    return Err(Error::bad("invalid boolean field"));
                }
                *v = json!(n != 0);
            }
        }
        Ok(Some(match (scope, kind) {
            (Scope::Catalog, "provider.upsert") => {
                if map.contains_key("api_key") {
                    return Err(Error::bad("key outside secrets scope"));
                }
                Self::Provider(serde_json::from_value(value).map_err(invalid)?)
            }
            (Scope::Catalog, "model.upsert") => {
                let model: ModelWire = serde_json::from_value(value).map_err(invalid)?;
                crate::catalog::validate_synced_model(&model)?;
                Self::Model(model)
            }
            (Scope::Secrets, "mcp.upsert") => {
                Self::Mcp(serde_json::from_value(value).map_err(invalid)?)
            }
            (Scope::Catalog, "ext.kv") => Self::Kv(serde_json::from_value(value).map_err(invalid)?),
            (Scope::Catalog, "ext.upsert") => {
                if map.insert("config_json".into(), json!("{}")).is_some() {
                    return Err(Error::bad("config outside secrets scope"));
                }
                let package: ExtensionWire = serde_json::from_value(value).map_err(invalid)?;
                let manifest: crate::extensions::registry::ExtensionManifest =
                    serde_json::from_str(&package.manifest_json)
                        .map_err(|_| Error::bad("invalid replicated manifest"))?;
                crate::extensions::registry::validate_manifest(&manifest)?;
                if manifest.id != package.id {
                    return Err(Error::bad("extension identity mismatch"));
                }
                blobs::hex_decode_32(&package.content_hash)?;
                Self::Extension(package)
            }
            (Scope::Catalog, "ext.file") => {
                let hash = blobs::hex_decode_32(
                    map.get("content_hash")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                )?;
                map.insert("content_hash".into(), json!(hash));
                let f: ExtensionFileWire = serde_json::from_value(value).map_err(invalid)?;
                let ext_id = f.ext_id.clone();
                if !engine
                    .db
                    .call(move |s| shared_extension(&s.conn, &ext_id))
                    .await?
                {
                    return Ok(None);
                }
                let blob = if f.deleted {
                    None
                } else {
                    Some(
                        engine
                            .verify_source_bytes(
                                peer,
                                mgen,
                                blobs::BlobSource {
                                    owner_kind: BlobOwnerKind::ExtFile,
                                    owner_id: f.ext_id.clone(),
                                    slot: f.path.clone(),
                                },
                                BlobScope::Catalog,
                                hash,
                                f.byte_len,
                            )
                            .await?,
                    )
                };
                Self::File(f, blob)
            }
            _ => return Ok(None),
        }))
    }
}
