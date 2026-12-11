use std::net::SocketAddr;
#[derive(serde::Serialize, serde::Deserialize)]
pub struct RuntimeInfo {
    pub pid: u32,
    pub listen: SocketAddr,
    #[cfg(windows)]
    pub version: Option<String>,
    pub token: String,
    #[serde(default)]
    pub p2p_port: Option<u16>,
    #[serde(default = "default_p2p_port")]
    pub p2p_default_port: u16,
}

fn default_p2p_port() -> u16 {
    crate::cluster::DEFAULT_P2P_PORT
}
