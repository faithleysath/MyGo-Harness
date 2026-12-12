macro_rules! from_row_fields {
    ($r:expr, $ty:ident { $($field:ident $(: $conv:expr)?),+ $(,)? }) => {{
        let mut _i = 0usize;
        Ok($ty {
            $($field: {
                let _col = _i;
                _i += 1;
                from_row_fields!(@val $r, _col $(, $conv)?)
            }),+
        })
    }};
    (@val $r:expr, $col:expr) => { $r.get($col)? };
    (@val $r:expr, $col:expr, $conv:expr) => { { let _res: rusqlite::Result<_> = ($conv)($r, $col); _res? } };
}

macro_rules! observe_hlcs {
    ($tx:expr, $($ts:expr),+ $(,)?) => {
        for ts in [$($ts),+] {
            $tx.observe_hlc(ts)?;
        }
    };
}

macro_rules! provider_wire_sql {
    ($from:literal) => { concat!("SELECT llm_providers.id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts", $from) };
}

macro_rules! model_wire_sql {
    ($from:literal) => { concat!("SELECT llm_models.id,provider_id,model_key,identity_ts,context_window_tokens,context_window_ts,max_output_tokens,max_output_ts,input_modalities,input_modalities_ts,reasoning_efforts,reasoning_efforts_ts,cache_ttls,cache_ttls_ts,pricing,pricing_ts,archived_at,archived_ts", $from) };
}

mod catalog;
mod context;
mod hlc;
mod signal;
pub use signal::ClusterSignal;
mod wire;

pub(crate) use catalog::{
    auth_config_fingerprint, load_mcp_wire, merge_mcp_server_wire, merge_model_wire,
    merge_public_provider, tombstone_shared_mcp,
};
pub(crate) use context::{branch_complete, probe_heads, tombstone_branch};
pub(crate) use hlc::{HlcClock, hlc_wall_ms};
pub use wire::McpServerWire;
pub(crate) use wire::{McpChange, McpOAuthGrantWire, ModelWire, ProviderWire};
use wire::{lww_take, lww_take_pair};
