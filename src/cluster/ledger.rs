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

macro_rules! branch_wire_sql {
    ($from:literal) => { concat!("SELECT branches.id,canvas_id,canvas_ts,title,title_ts,created_at,updated_at,status,last_error,status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts,head_commit_id,head_ts,deleted,sync_rev", $from) };
}

macro_rules! commit_wire_sql {
    ($from:literal) => { concat!("SELECT commits.id,depth,kind,item_id,turn_id,payload,send_to_llm,origin_node_id,origin_seq", $from) };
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
mod graph;
mod hlc;
mod wire;

pub use catalog::*;
pub use context::*;
pub use graph::*;
pub use hlc::*;
pub use wire::*;
