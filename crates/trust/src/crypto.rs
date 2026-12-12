use std::sync::OnceLock;

use argon2::{Algorithm, Argon2, Params, Version};
use aws_lc_rs::{
    aead::{Aad, CHACHA20_POLY1305, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    digest::{SHA256, digest},
    signature::{KeyPair, ML_DSA_65, ML_DSA_65_SIGNING, PqdsaKeyPair, UnparsedPublicKey},
};
use fips205::{
    CryptoRng, RngCore, RngError, slh_dsa_sha2_128s,
    traits::{KeyGen, SerDes, Signer, Verifier},
};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use zeroize::{Zeroize, Zeroizing};

use crate::{Error, Result};

pub const ALG_SLH_DSA_SHA2_128S: u8 = 1;
pub const ALG_ML_DSA_65: u8 = 2;

pub const SLH_DSA_SHA2_128S_PK_LEN: usize = slh_dsa_sha2_128s::PK_LEN;
pub const SLH_DSA_SHA2_128S_SIG_LEN: usize = slh_dsa_sha2_128s::SIG_LEN;
pub const ML_DSA_65_PK_LEN: usize = 1952;
pub const ML_DSA_65_SIG_LEN: usize = 3309;

const CROCKFORD: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";
const WORDLIST_LZ4: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/bip39_english.txt.lz4"));

const VAULT_VERSION: u8 = 1;
const VAULT_KDF_MEM_KIB: u32 = 65_536;
const VAULT_KDF_ITERS: u32 = 3;
const VAULT_KDF_PARALLELISM: u32 = 1;
const VAULT_MIN_MEM_KIB: u32 = 16_384;
const VAULT_MAX_MEM_KIB: u32 = 262_144;
const VAULT_MAX_ITERS: u32 = 16;
const VAULT_MAX_PARALLELISM: u32 = 4;
const MIN_PASSPHRASE_BYTES: usize = 8;
const MAX_PASSPHRASE_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaggedPubKey {
    pub alg: u8,
    pub bytes: Vec<u8>,
}

impl TaggedPubKey {
    pub fn validate(&self) -> Result<()> {
        let expected = match self.alg {
            ALG_SLH_DSA_SHA2_128S => SLH_DSA_SHA2_128S_PK_LEN,
            ALG_ML_DSA_65 => ML_DSA_65_PK_LEN,
            other => {
                return Err(Error::bad(format!(
                    "unsupported public key algorithm {other}"
                )));
            }
        };
        if self.bytes.len() != expected {
            return Err(Error::bad(format!(
                "invalid public key length {} for algorithm {}",
                self.bytes.len(),
                self.alg
            )));
        }
        Ok(())
    }

    pub fn validate_root(&self) -> Result<()> {
        if self.alg != ALG_SLH_DSA_SHA2_128S {
            return Err(Error::bad(format!(
                "unsupported cluster root key algorithm {}",
                self.alg
            )));
        }
        self.validate()
    }

    pub fn validate_ml_dsa(&self) -> Result<()> {
        if self.alg != ALG_ML_DSA_65 {
            return Err(Error::bad(format!(
                "unsupported node/admin key algorithm {}",
                self.alg
            )));
        }
        self.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaggedSig {
    pub alg: u8,
    pub bytes: Vec<u8>,
}

impl TaggedSig {
    pub fn validate(&self) -> Result<()> {
        let expected = match self.alg {
            ALG_SLH_DSA_SHA2_128S => SLH_DSA_SHA2_128S_SIG_LEN,
            ALG_ML_DSA_65 => ML_DSA_65_SIG_LEN,
            other => {
                return Err(Error::bad(format!(
                    "unsupported signature algorithm {other}"
                )));
            }
        };
        if self.bytes.len() != expected {
            return Err(Error::bad(format!(
                "invalid signature length {} for algorithm {}",
                self.bytes.len(),
                self.alg
            )));
        }
        Ok(())
    }
}

struct OsGetrandomRng;

impl RngCore for OsGetrandomRng {
    fn next_u32(&mut self) -> u32 {
        let mut buf = [0u8; 4];
        self.fill_bytes(&mut buf);
        u32::from_le_bytes(buf)
    }

    fn next_u64(&mut self) -> u64 {
        let mut buf = [0u8; 8];
        self.fill_bytes(&mut buf);
        u64::from_le_bytes(buf)
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        getrandom::fill(dest).expect("OS CSPRNG unavailable");
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> std::result::Result<(), RngError> {
        getrandom::fill(dest).map_err(|_| RngError::from(std::num::NonZeroU32::new(1).unwrap()))
    }
}

impl CryptoRng for OsGetrandomRng {}

fn encode_base32_bits(bytes: &[u8]) -> String {
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(5));
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        acc = (acc << 8) | u32::from(b);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(CROCKFORD[((acc >> bits) & 0x1f) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(CROCKFORD[((acc << (5 - bits)) & 0x1f) as usize] as char);
    }
    out
}

fn is_valid_prefixed_hash_id(id: &str, prefix: &str, suffix_len: usize) -> bool {
    let Some(rest) = id.strip_prefix(prefix) else {
        return false;
    };
    rest.len() == suffix_len && rest.bytes().all(|b| CROCKFORD.contains(&b))
}

pub fn is_valid_cluster_id(id: &str) -> bool {
    is_valid_prefixed_hash_id(id, "clu_", 52)
}

pub fn is_valid_node_id(id: &str) -> bool {
    is_valid_prefixed_hash_id(id, "nod_", 52)
}

pub fn is_valid_admin_key_id(id: &str) -> bool {
    is_valid_prefixed_hash_id(id, "adm_", 52)
}

pub fn is_valid_gov_event_id(id: &str) -> bool {
    is_valid_prefixed_hash_id(id, "gov_", 52)
}

pub fn is_valid_ticket_id(id: &str) -> bool {
    is_valid_prefixed_hash_id(id, "tkt_", 26)
}

fn derive_prefixed_key_id(context: &str, prefix: &str, pk: &TaggedPubKey) -> Result<String> {
    pk.validate()?;
    let mut hasher = blake3::Hasher::new_derive_key(context);
    hasher.update(&[pk.alg]);
    hasher.update(&pk.bytes);
    let hash = hasher.finalize();
    Ok(format!("{prefix}_{}", encode_base32_bits(hash.as_bytes())))
}

pub fn derive_cluster_id(root_pk: &TaggedPubKey) -> Result<String> {
    root_pk.validate_root()?;
    derive_prefixed_key_id("mygo/id/cluster/v1", "clu", root_pk)
}

pub fn derive_node_id(node_pk: &TaggedPubKey) -> Result<String> {
    node_pk.validate_ml_dsa()?;
    derive_prefixed_key_id("mygo/id/node/v1", "nod", node_pk)
}

pub fn derive_admin_key_id(admin_pk: &TaggedPubKey) -> Result<String> {
    admin_pk.validate_ml_dsa()?;
    derive_prefixed_key_id("mygo/id/admin/v1", "adm", admin_pk)
}

pub fn derive_gov_event_id(body_bytes: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new_derive_key("mygo/id/gov-event/v1");
    hasher.update(body_bytes);
    let hash = hasher.finalize();
    format!("gov_{}", encode_base32_bits(hash.as_bytes()))
}

pub fn generate_ticket_id() -> Result<String> {
    let mut raw = [0u8; 16];
    getrandom::fill(&mut raw).map_err(|_| Error::internal("entropy unavailable"))?;
    Ok(format!("tkt_{}", encode_base32_bits(&raw)))
}

pub fn generate_random_32() -> Result<Zeroizing<[u8; 32]>> {
    let mut buf = Zeroizing::new([0u8; 32]);
    getrandom::fill(&mut *buf).map_err(|_| Error::internal("entropy unavailable"))?;
    Ok(buf)
}

fn wordlist() -> &'static [String] {
    static WORDS: OnceLock<Vec<String>> = OnceLock::new();
    WORDS.get_or_init(|| {
        let raw = mygo_base::decompress_asset_str(WORDLIST_LZ4);
        let words: Vec<String> = raw
            .lines()
            .map(str::trim)
            .filter(|w| !w.is_empty())
            .map(str::to_owned)
            .collect();
        assert!(
            words.len() == 2048,
            "BIP-39 wordlist must contain 2048 words"
        );
        words
    })
}

fn entropy_to_mnemonic(entropy: &[u8; 32]) -> Zeroizing<String> {
    let words = wordlist();
    let checksum = digest(&SHA256, entropy);
    let mut data = Zeroizing::new([0u8; 33]);
    data[..32].copy_from_slice(entropy);
    data[32] = checksum.as_ref()[0];

    let mut phrase = Zeroizing::new(String::with_capacity(200));
    for i in 0..24 {
        let bit_pos = i * 11;
        let byte_idx = bit_pos / 8;
        let bit_off = bit_pos % 8;
        let mut chunk = u32::from(data[byte_idx]) << 16;
        if byte_idx + 1 < data.len() {
            chunk |= u32::from(data[byte_idx + 1]) << 8;
        }
        if byte_idx + 2 < data.len() {
            chunk |= u32::from(data[byte_idx + 2]);
        }
        let idx = ((chunk >> (24 - bit_off - 11)) & 0x7ff) as usize;
        if i > 0 {
            phrase.push(' ');
        }
        phrase.push_str(&words[idx]);
    }
    phrase
}

fn mnemonic_to_entropy(phrase: &str) -> Result<Zeroizing<[u8; 32]>> {
    let words = wordlist();
    let tokens: Vec<String> = phrase
        .split_whitespace()
        .map(|w| w.to_ascii_lowercase())
        .collect();
    if tokens.len() != 24 {
        return Err(Error::bad(
            "root recovery mnemonic must be exactly 24 words",
        ));
    }
    let mut bits = Zeroizing::new([0u8; 33]);
    let mut bit_pos = 0usize;
    for tok in &tokens {
        let idx = words
            .binary_search_by(|w| w.as_str().cmp(tok.as_str()))
            .map_err(|_| Error::bad("invalid word in root recovery mnemonic"))?
            as u16;
        for shift in (0..11).rev() {
            if (idx >> shift) & 1 == 1 {
                bits[bit_pos / 8] |= 1u8 << (7 - (bit_pos % 8));
            }
            bit_pos += 1;
        }
    }
    let mut entropy = Zeroizing::new([0u8; 32]);
    entropy.copy_from_slice(&bits[..32]);
    let checksum = digest(&SHA256, &*entropy);
    if !bool::from(bits[32].ct_eq(&checksum.as_ref()[0])) {
        return Err(Error::bad("invalid root recovery mnemonic checksum"));
    }
    Ok(entropy)
}

fn framed_message(domain: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(domain.len() + 1 + msg.len());
    buf.extend_from_slice(domain);
    buf.push(0);
    buf.extend_from_slice(msg);
    buf
}

pub struct RootKeyPair {
    pk: slh_dsa_sha2_128s::PublicKey,
    sk: slh_dsa_sha2_128s::PrivateKey,
}

impl RootKeyPair {
    pub fn generate() -> Result<(Self, Zeroizing<String>)> {
        let entropy = generate_random_32()?;
        let mnemonic = entropy_to_mnemonic(&entropy);
        Ok((Self::from_entropy(&entropy), mnemonic))
    }

    fn from_entropy(entropy: &[u8; 32]) -> Self {
        let mut xof = blake3::Hasher::new_derive_key("mygo/cluster/root/slh-dsa-sha2-128s/v1")
            .update(entropy)
            .finalize_xof();
        let mut material = Zeroizing::new([0u8; 48]);
        xof.fill(&mut *material);
        let sk_seed: [u8; 16] = material[0..16].try_into().unwrap();
        let sk_prf: [u8; 16] = material[16..32].try_into().unwrap();
        let pk_seed: [u8; 16] = material[32..48].try_into().unwrap();
        let (pk, sk) = slh_dsa_sha2_128s::KG::keygen_from_seed(&sk_seed, &sk_prf, &pk_seed);
        Self { pk, sk }
    }

    pub fn from_mnemonic(phrase: &str) -> Result<Self> {
        let entropy = mnemonic_to_entropy(phrase)?;
        Ok(Self::from_entropy(&entropy))
    }

    pub fn public_key(&self) -> TaggedPubKey {
        TaggedPubKey {
            alg: ALG_SLH_DSA_SHA2_128S,
            bytes: self.pk.clone().into_bytes().to_vec(),
        }
    }

    pub fn cluster_id(&self) -> String {
        derive_cluster_id(&self.public_key()).expect("derived SLH-DSA root key is valid")
    }

    pub(crate) fn sign(&self, domain: &[u8], msg: &[u8]) -> Result<TaggedSig> {
        let payload = framed_message(domain, msg);
        let mut rng = OsGetrandomRng;
        let sig = self
            .sk
            .try_sign_with_rng(&mut rng, &payload, b"", true)
            .map_err(|e| Error::internal(format!("SLH-DSA sign failed: {e}")))?;
        Ok(TaggedSig {
            alg: ALG_SLH_DSA_SHA2_128S,
            bytes: sig.to_vec(),
        })
    }
}

pub struct MlDsaKeyPair {
    inner: PqdsaKeyPair,
}

impl MlDsaKeyPair {
    pub fn from_seed(seed: &[u8; 32]) -> Result<Self> {
        let inner = PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, seed)
            .map_err(|_| Error::internal("failed to construct ML-DSA-65 key pair from seed"))?;
        Ok(Self { inner })
    }

    pub fn public_key(&self) -> TaggedPubKey {
        TaggedPubKey {
            alg: ALG_ML_DSA_65,
            bytes: self.inner.public_key().as_ref().to_vec(),
        }
    }

    pub fn sign_transcript(&self, domain: &[u8], transcript: &[u8; 32]) -> Result<TaggedSig> {
        self.sign(domain, transcript)
    }

    pub(crate) fn sign(&self, domain: &[u8], msg: &[u8]) -> Result<TaggedSig> {
        let payload = framed_message(domain, msg);
        let mut sig = vec![0u8; ML_DSA_65_SIG_LEN];
        let written = self
            .inner
            .sign(&payload, &mut sig)
            .map_err(|_| Error::internal("ML-DSA-65 sign failed"))?;
        sig.truncate(written);
        Ok(TaggedSig {
            alg: ALG_ML_DSA_65,
            bytes: sig,
        })
    }
}

pub fn verify_tagged(pk: &TaggedPubKey, domain: &[u8], msg: &[u8], sig: &TaggedSig) -> Result<()> {
    pk.validate()?;
    sig.validate()?;
    if pk.alg != sig.alg {
        return Err(Error::bad("signature algorithm mismatch"));
    }
    let payload = framed_message(domain, msg);
    match pk.alg {
        ALG_SLH_DSA_SHA2_128S => {
            let pk_arr: [u8; SLH_DSA_SHA2_128S_PK_LEN] = pk
                .bytes
                .as_slice()
                .try_into()
                .map_err(|_| Error::bad("invalid SLH-DSA public key"))?;
            let sig_arr: [u8; SLH_DSA_SHA2_128S_SIG_LEN] = sig
                .bytes
                .as_slice()
                .try_into()
                .map_err(|_| Error::bad("invalid SLH-DSA signature"))?;
            let verifier = slh_dsa_sha2_128s::PublicKey::try_from_bytes(pk_arr)
                .map_err(|_| Error::bad("invalid SLH-DSA public key"))?;
            if verifier.verify(&payload, &sig_arr, b"") {
                Ok(())
            } else {
                Err(Error::bad("SLH-DSA signature verification failed"))
            }
        }
        ALG_ML_DSA_65 => UnparsedPublicKey::new(&ML_DSA_65, &pk.bytes)
            .verify(&payload, &sig.bytes)
            .map_err(|_| Error::bad("ML-DSA-65 signature verification failed")),
        other => Err(Error::bad(format!(
            "unsupported signature algorithm {other}"
        ))),
    }
}

#[derive(Serialize, Deserialize)]
struct VaultEnvelope {
    version: u8,
    kdf_mem_kib: u32,
    kdf_iters: u32,
    kdf_parallelism: u32,
    salt: [u8; 16],
    nonce: [u8; NONCE_LEN],
    ciphertext: Vec<u8>,
}

fn vault_aad(cluster_id: &str, admin_key_id: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(24 + cluster_id.len() + admin_key_id.len());
    aad.extend_from_slice(b"mygo/vault/admin/v1\0");
    aad.extend_from_slice(cluster_id.as_bytes());
    aad.push(0);
    aad.extend_from_slice(admin_key_id.as_bytes());
    aad
}

pub fn validate_admin_passphrase(passphrase: &str) -> Result<()> {
    let len = passphrase.len();
    if len < MIN_PASSPHRASE_BYTES {
        return Err(Error::bad(format!(
            "admin passphrase must be at least {MIN_PASSPHRASE_BYTES} characters"
        )));
    }
    if len > MAX_PASSPHRASE_BYTES {
        return Err(Error::bad("admin passphrase is too long"));
    }
    Ok(())
}

pub fn create_admin_vault(
    cluster_id: &str,
    passphrase: &str,
) -> Result<(String, TaggedPubKey, Vec<u8>)> {
    let seed = generate_random_32()?;
    let pk = MlDsaKeyPair::from_seed(&seed)?.public_key();
    let id = derive_admin_key_id(&pk)?;
    let envelope = seal_admin_seed(cluster_id, &id, passphrase, &seed)?;
    Ok((id, pk, envelope))
}

fn seal_admin_seed(
    cluster_id: &str,
    admin_key_id: &str,
    passphrase: &str,
    seed: &[u8; 32],
) -> Result<Vec<u8>> {
    validate_admin_passphrase(passphrase)?;
    let mut salt = [0u8; 16];
    getrandom::fill(&mut salt).map_err(|_| Error::internal("entropy unavailable"))?;
    let params = Params::new(
        VAULT_KDF_MEM_KIB,
        VAULT_KDF_ITERS,
        VAULT_KDF_PARALLELISM,
        Some(32),
    )
    .map_err(|e| Error::internal(format!("argon2 params failed: {e}")))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut kek = Zeroizing::new([0u8; 32]);
    argon2
        .hash_password_into(passphrase.as_bytes(), &salt, &mut *kek)
        .map_err(|e| Error::internal(format!("argon2 derivation failed: {e}")))?;
    let unbound = UnboundKey::new(&CHACHA20_POLY1305, &*kek)
        .map_err(|_| Error::internal("vault cipher init failed"))?;
    let key = LessSafeKey::new(unbound);
    let mut nonce_bytes = [0u8; NONCE_LEN];
    getrandom::fill(&mut nonce_bytes).map_err(|_| Error::internal("entropy unavailable"))?;
    let aad = vault_aad(cluster_id, admin_key_id);
    let mut buf = seed.to_vec();
    key.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce_bytes),
        Aad::from(&aad),
        &mut buf,
    )
    .map_err(|_| Error::internal("vault encryption failed"))?;
    let envelope = VaultEnvelope {
        version: VAULT_VERSION,
        kdf_mem_kib: VAULT_KDF_MEM_KIB,
        kdf_iters: VAULT_KDF_ITERS,
        kdf_parallelism: VAULT_KDF_PARALLELISM,
        salt,
        nonce: nonce_bytes,
        ciphertext: buf,
    };
    postcard::to_allocvec(&envelope)
        .map_err(|e| Error::internal(format!("vault encode failed: {e}")))
}

// Keep the seed zeroizing and opaque until the signing job consumes it.
pub struct UnlockedAdmin(Zeroizing<[u8; 32]>);

impl UnlockedAdmin {
    pub fn into_key_pair(self) -> Result<MlDsaKeyPair> {
        MlDsaKeyPair::from_seed(&self.0)
    }
}

pub fn unlock_admin(
    cluster_id: &str,
    admin_key_id: &str,
    passphrase: &str,
    envelope_bytes: &[u8],
) -> Result<UnlockedAdmin> {
    if passphrase.is_empty() || passphrase.len() > MAX_PASSPHRASE_BYTES {
        return Err(Error::forbidden("invalid admin passphrase"));
    }
    let (envelope, rest): (VaultEnvelope, &[u8]) = postcard::take_from_bytes(envelope_bytes)
        .map_err(|_| Error::internal("corrupted local admin vault"))?;
    if !rest.is_empty() || envelope.version != VAULT_VERSION {
        return Err(Error::internal("unsupported local admin vault format"));
    }
    if !(VAULT_MIN_MEM_KIB..=VAULT_MAX_MEM_KIB).contains(&envelope.kdf_mem_kib)
        || !(1..=VAULT_MAX_ITERS).contains(&envelope.kdf_iters)
        || !(1..=VAULT_MAX_PARALLELISM).contains(&envelope.kdf_parallelism)
    {
        return Err(Error::internal("invalid admin vault KDF parameters"));
    }
    let params = Params::new(
        envelope.kdf_mem_kib,
        envelope.kdf_iters,
        envelope.kdf_parallelism,
        Some(32),
    )
    .map_err(|e| Error::internal(format!("argon2 params failed: {e}")))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut kek = Zeroizing::new([0u8; 32]);
    argon2
        .hash_password_into(passphrase.as_bytes(), &envelope.salt, &mut *kek)
        .map_err(|e| Error::internal(format!("argon2 derivation failed: {e}")))?;
    let unbound = UnboundKey::new(&CHACHA20_POLY1305, &*kek)
        .map_err(|_| Error::internal("vault cipher init failed"))?;
    let key = LessSafeKey::new(unbound);
    let aad = vault_aad(cluster_id, admin_key_id);
    let mut buf = envelope.ciphertext;
    let nonce = Nonce::assume_unique_for_key(envelope.nonce);
    let open_res = key.open_in_place(nonce, Aad::from(&aad), &mut buf);
    let plaintext = match open_res {
        Ok(pt) => pt,
        Err(_) => {
            buf.zeroize();
            return Err(Error::forbidden("incorrect admin passphrase"));
        }
    };
    if plaintext.len() != 32 {
        buf.zeroize();
        return Err(Error::internal("corrupted admin key seed length"));
    }
    let mut seed = Zeroizing::new([0u8; 32]);
    seed.copy_from_slice(plaintext);
    buf.zeroize();
    Ok(UnlockedAdmin(seed))
}

pub fn ticket_mac(ticket_secret: &[u8; 32], ticket_id: &str, transcript: &[u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(ticket_secret);
    hasher.update(b"mygo/join-ticket/v1\0");
    hasher.update(ticket_id.as_bytes());
    hasher.update(&[0]);
    hasher.update(transcript);
    *hasher.finalize().as_bytes()
}

pub fn verify_ticket_mac(
    ticket_secret: &[u8; 32],
    ticket_id: &str,
    transcript: &[u8; 32],
    mac: &[u8; 32],
) -> bool {
    let expected = ticket_mac(ticket_secret, ticket_id, transcript);
    bool::from(expected.ct_eq(mac))
}

#[allow(
    clippy::too_many_arguments,
    reason = "cryptographic transcript binds all fixed handshake fields explicitly in wire order"
)]
pub fn auth_transcript(
    domain: &[u8],
    wire_version: u16,
    alpn: &[u8],
    cluster_id: &str,
    first_node_id: &str,
    first_iroh_id: &str,
    second_node_id: &str,
    second_iroh_id: &str,
    first_nonce: &[u8; 32],
    second_nonce: &[u8; 32],
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(domain);
    hasher.update(b"\0");
    hasher.update(&wire_version.to_be_bytes());
    hasher.update(&(alpn.len() as u16).to_be_bytes());
    hasher.update(alpn);
    hasher.update(b"\0");
    hasher.update(cluster_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(first_node_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(first_iroh_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(second_node_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(second_iroh_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(first_nonce);
    hasher.update(second_nonce);
    *hasher.finalize().as_bytes()
}
