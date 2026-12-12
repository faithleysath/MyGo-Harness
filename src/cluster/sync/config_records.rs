use super::index::Scope;
use crate::{
    Error, Result,
    cluster::ledger::{self, ProviderWire, *},
    id::ProviderId,
    store::DbTx,
};
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) enum ConfigRecord {
    Provider(ProviderWire),
    Model(ModelWire),
    Mcp(McpServerWire),
    ProviderKey(ProviderKey),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProviderKey {
    id: ProviderId,
    base_url: String,
    api_key: Option<String>,
    endpoint_ts: String,
}

impl ConfigRecord {
    pub(super) fn apply(self, tx: &mut DbTx<'_>) -> Result<bool> {
        match self {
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
        }
        Ok(true)
    }
    pub(super) fn decode(scope: Scope, kind: &str, mut value: Value) -> Result<Option<Self>> {
        let invalid = |_| Error::bad("invalid configuration operation");
        let map = value
            .as_object_mut()
            .ok_or_else(|| Error::bad("invalid configuration object"))?;
        if matches!((scope, kind), (Scope::Secrets, "provider.upsert")) {
            return Ok(Some(Self::ProviderKey(
                serde_json::from_value(value).map_err(invalid)?,
            )));
        }
        for field in ["enabled", "deleted"] {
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
            _ => return Ok(None),
        }))
    }
}
