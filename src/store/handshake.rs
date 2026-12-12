use super::Db;
use crate::{Result, cluster::crypto::TaggedSig};

// The network can select a handshake role, never a free-form signing domain.
#[derive(Clone, Copy)]
pub(crate) struct HandshakeLabel(&'static [u8]);

impl HandshakeLabel {
    pub(crate) fn bytes(self) -> &'static [u8] {
        self.0
    }
}

pub(crate) struct Handshake {
    pub(crate) server: HandshakeLabel,
    pub(crate) client: HandshakeLabel,
}

impl Handshake {
    pub(crate) const CLUSTER: Self = Self::new(b"mygo-auth-srv", b"mygo-auth-cli");
    pub(crate) const CAP: Self = Self::new(b"mygo-cap-srv", b"mygo-cap-cli");
    pub(crate) const EXEC: Self = Self::new(b"mygo-exec-srv", b"mygo-exec-cli");
    pub(crate) const JOIN: Self = Self::new(b"mygo-join-srv", b"mygo-join-cli");

    const fn new(server: &'static [u8], client: &'static [u8]) -> Self {
        Self {
            server: HandshakeLabel(server),
            client: HandshakeLabel(client),
        }
    }
}

impl Db {
    pub(crate) fn handshake_signing_job(
        &self,
        label: HandshakeLabel,
        transcript: [u8; 32],
    ) -> impl FnOnce() -> Result<TaggedSig> + use<> {
        let key = self.node_key.clone();
        move || Ok(key.sign_transcript(label.bytes(), &transcript)?)
    }
}
