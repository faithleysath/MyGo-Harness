pub mod dns;
use mygo_base::net_addr;
pub mod portmap;
pub mod punch;
pub mod relay;
pub mod stun;

pub use net_addr::is_global_ip;
