use crate::{Result, cluster::crypto::TaggedSig};
use mygo_trust::crypto::MlDsaKeyPair;
use std::sync::Arc;

// The network can select a handshake role, never a free-form signing domain.
#[derive(Clone, Copy)]
pub struct HandshakeLabel(&'static [u8]);

impl HandshakeLabel {
    pub fn bytes(self) -> &'static [u8] {
        self.0
    }
}

pub struct Handshake {
    pub server: HandshakeLabel,
    pub client: HandshakeLabel,
}

impl Handshake {
    pub const CLUSTER: Self = Self::new(b"mygo-auth-srv", b"mygo-auth-cli");
    pub const CAP: Self = Self::new(b"mygo-cap-srv", b"mygo-cap-cli");
    pub const EXEC: Self = Self::new(b"mygo-exec-srv", b"mygo-exec-cli");
    pub const JOIN: Self = Self::new(b"mygo-join-srv", b"mygo-join-cli");

    const fn new(server: &'static [u8], client: &'static [u8]) -> Self {
        Self {
            server: HandshakeLabel(server),
            client: HandshakeLabel(client),
        }
    }
}

// Only endpoint startup receives this capability. A cloned Db cannot sign.
pub struct HandshakeSigner(pub(super) Arc<MlDsaKeyPair>);

impl HandshakeSigner {
    pub fn signing_job(
        &self,
        label: HandshakeLabel,
        transcript: [u8; 32],
    ) -> impl FnOnce() -> Result<TaggedSig> + use<> {
        let key = self.0.clone();
        move || Ok(key.sign_transcript(label.bytes(), &transcript)?)
    }
}
