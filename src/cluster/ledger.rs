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
    ($from:literal) => { concat!("SELECT llm_providers.id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts,sync_rev", $from) };
}

macro_rules! model_wire_sql {
    ($from:literal) => { concat!("SELECT llm_models.id,provider_id,model_key,identity_ts,context_window_tokens,context_window_ts,max_output_tokens,max_output_ts,input_modalities,input_modalities_ts,reasoning_efforts,reasoning_efforts_ts,cache_ttls,cache_ttls_ts,pricing,pricing_ts,archived_at,archived_ts,sync_rev", $from) };
}

macro_rules! profile_wire_sql {
    ($from:literal) => { concat!("SELECT profiles.id,name,name_ts,description,description_ts,model_id,reasoning_effort,cache_ttl,selection_ts,system_blocks_json,system_blocks_ts,content_blocks_json,content_blocks_ts,extensions_json,extensions_ts,deleted,deleted_ts,sync_rev", $from) };
}

macro_rules! session_wire_sql {
    ($from:literal) => { concat!("SELECT sessions.id,title,title_ts,created_at,updated_at,status,last_error,status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,profile_id,extensions_json,extensions_ts,active_head,active_head_ts,deleted,sync_rev", $from) };
}

macro_rules! context_node_wire_sql {
    ($from:literal) => { concat!("SELECT context_nodes.id,session_id,depth,kind,item_id,turn_group_id,payload,send_to_llm,payload_ts,mut_node_id,mut_seq,origin_node_id,origin_seq", $from) };
}

macro_rules! size_sql {
    ($available:expr, $sql:literal) => {{
        static LEGACY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        if $available {
            $sql
        } else {
            LEGACY.get_or_init(|| legacy_byte_lengths($sql)).as_str()
        }
    }};
}

mod catalog;
mod context;
mod hlc;
mod session;
mod wire;

pub use catalog::*;
pub use context::*;
pub use hlc::*;
pub use session::*;
pub use wire::*;
