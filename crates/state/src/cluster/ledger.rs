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

mod catalog;
mod context;
mod hlc;
mod signal;
pub use signal::ClusterSignal;
mod wire;

pub(crate) use catalog::{
    auth_config_fingerprint, load_mcp_wire, merge_mcp_server_wire, merge_model_wire,
    merge_provider_secret, merge_public_provider, random_ref, tombstone_shared_mcp, valid_ref,
};
pub(crate) use context::{branch_complete, probe_heads, tombstone_branch};
pub(crate) use hlc::{HlcClock, hlc_wall_ms};
pub use wire::McpServerWire;
pub(crate) use wire::{McpChange, McpOAuthGrantWire, ModelWire, ProviderSecretWire, ProviderWire};
