use crate::{
    Result,
    cluster::ledger::{
        self, McpChange, McpServerWire, ModelWire, ProviderSecretWire, ProviderWire,
    },
    store::DbTx,
};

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
    pub fn model(mut model: ModelWire) -> Result<Self> {
        crate::catalog::validate_synced_model(&mut model)?;
        Ok(Self::Model(model))
    }
}
