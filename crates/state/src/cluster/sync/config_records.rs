use super::index::Scope;
use crate::{
    Error, Result,
    cluster::ledger::{
        self, McpChange, McpServerWire, ModelWire, ProviderSecretWire, ProviderWire,
    },
    store::DbTx,
};
use serde_json::Value;

pub enum ConfigRecord {
    Provider(ProviderWire),
    Model(ModelWire),
    Mcp(McpServerWire),
    ProviderSecret(ProviderSecretWire),
}

impl ConfigRecord {
    pub(super) fn apply(
        self,
        tx: &mut DbTx<'_>,
        invalidation: &mut Option<McpChange>,
    ) -> Result<bool> {
        match self {
            Self::Provider(p) => ledger::merge_public_provider(tx, &p)?,
            Self::ProviderSecret(p) => ledger::merge_provider_secret(tx, &p)?,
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
                *invalidation = ledger::merge_mcp_server_wire(tx, m)?.1;
            }
        }
        Ok(true)
    }
    pub fn decode(scope: Scope, kind: &str, value: Value) -> Result<Option<Self>> {
        let invalid = |_| Error::bad("invalid configuration operation");
        Ok(Some(match (scope, kind) {
            (Scope::Secrets, "provider.secret") => {
                Self::ProviderSecret(serde_json::from_value(value).map_err(invalid)?)
            }
            (Scope::Catalog, "provider.upsert") => {
                Self::Provider(serde_json::from_value(value).map_err(invalid)?)
            }
            (Scope::Catalog, "model.upsert") => {
                let mut model: ModelWire = serde_json::from_value(value).map_err(invalid)?;
                crate::catalog::validate_synced_model(&mut model)?;
                Self::Model(model)
            }
            (Scope::Secrets, "mcp.upsert") => {
                Self::Mcp(serde_json::from_value(value).map_err(invalid)?)
            }
            _ => return Ok(None),
        }))
    }
}
