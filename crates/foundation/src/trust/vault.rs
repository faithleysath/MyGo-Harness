use super::{
    Error, Result,
    crypto::{TaggedPubKey, derive_cluster_id},
};
use argon2::{Algorithm, Argon2, Params, Version};
use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use iroh_base::{SecretKey, Signature};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

const PREFIX: &str = "mygo-owner-vault-v2:";
#[derive(Serialize, Deserialize)]
struct Header {
    epoch: u64,
    owner: TaggedPubKey,
    memory: u32,
    iterations: u32,
    lanes: u32,
    salt: [u8; 16],
    nonce: [u8; 12],
}
#[derive(Serialize, Deserialize)]
pub struct SignedVault {
    header: Header,
    ciphertext: Vec<u8>,
    signature: Signature,
}

fn invalid() -> Error {
    Error::bad("invalid Owner vault")
}
impl Header {
    fn aad(&self) -> Result<Vec<u8>> {
        postcard::to_allocvec(&(
            PREFIX,
            "argon2id-v19/aes-256-gcm",
            derive_cluster_id(&self.owner)?,
            self,
        ))
        .map_err(|_| invalid())
    }
    fn params(&self) -> Result<Params> {
        if !(65536..=131072).contains(&self.memory)
            || !(3..=4).contains(&self.iterations)
            || self.lanes != 1
        {
            return Err(invalid());
        }
        Params::new(self.memory, self.iterations, self.lanes, Some(32)).map_err(|_| invalid())
    }
    fn key(&self, password: &Zeroizing<String>) -> Result<LessSafeKey> {
        validate_password(password)?;
        let mut kek = Zeroizing::new([0u8; 32]);
        let params = self.params()?;
        let mut memory = Zeroizing::new(vec![argon2::Block::new(); params.block_count()]);
        Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
            .hash_password_into_with_memory(
                password.as_bytes(),
                &self.salt,
                kek.as_mut_slice(),
                memory.as_mut_slice(),
            )
            .map_err(|_| Error::internal("Owner key derivation failed"))?;
        UnboundKey::new(&AES_256_GCM, kek.as_slice())
            .map(LessSafeKey::new)
            .map_err(|_| invalid())
    }
}
pub fn validate_password(password: &str) -> Result<()> {
    let mut classes = 0u8;
    for c in password.chars() {
        classes |= match c {
            'a'..='z' => 1,
            'A'..='Z' => 2,
            '0'..='9' => 4,
            c if c.is_ascii_punctuation() => 8,
            _ => 0,
        };
    }
    if !(12..=128).contains(&password.chars().count()) || classes.count_ones() < 3 {
        return Err(Error::bad(
            "Owner password requires 12–128 characters and at least three ASCII classes: uppercase, lowercase, digit, punctuation",
        ));
    }
    Ok(())
}

fn transcript(header: &Header, ciphertext: &[u8]) -> Result<Vec<u8>> {
    postcard::to_allocvec(&(PREFIX, header, ciphertext)).map_err(|_| invalid())
}
impl SignedVault {
    pub fn epoch(&self) -> u64 {
        self.header.epoch
    }
    pub fn parse(text: &str, owner: TaggedPubKey) -> Result<Self> {
        if text.len() > 512 {
            return Err(invalid());
        }
        let raw = BASE64_URL_SAFE_NO_PAD
            .decode(text.strip_prefix(PREFIX).ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        let (v, tail) = postcard::take_from_bytes::<Self>(&raw).map_err(|_| invalid())?;
        if !tail.is_empty()
            || v.header.epoch == 0
            || postcard::to_allocvec(&v).map_err(|_| invalid())? != raw
            || v.header.owner != owner
            || v.ciphertext.len() != 48
        {
            return Err(invalid());
        }
        v.header.params()?;
        owner
            .key()?
            .verify(&transcript(&v.header, &v.ciphertext)?, &v.signature)
            .map_err(|_| invalid())?;
        Ok(v)
    }
    pub fn seal(key: &SecretKey, epoch: u64, password: &Zeroizing<String>) -> Result<String> {
        let mut header = Header {
            epoch,
            owner: TaggedPubKey::new(key.public()),
            memory: 65536,
            iterations: 3,
            lanes: 1,
            salt: [0; 16],
            nonce: [0; 12],
        };
        for dest in [&mut header.salt[..], &mut header.nonce[..]] {
            getrandom::fill(dest).map_err(|_| Error::internal("entropy unavailable"))?;
        }
        let aead = header.key(password)?;
        let mut seed = Zeroizing::new(key.to_bytes());
        let tag = aead
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(header.nonce),
                Aad::from(header.aad()?),
                seed.as_mut_slice(),
            )
            .map_err(|_| invalid())?;
        let ciphertext = [seed.as_slice(), tag.as_ref()].concat();
        let signature = key.sign(&transcript(&header, &ciphertext)?);
        let raw = postcard::to_allocvec(&Self {
            header,
            ciphertext,
            signature,
        })
        .map_err(|_| invalid())?;
        Ok(format!("{PREFIX}{}", BASE64_URL_SAFE_NO_PAD.encode(raw)))
    }
    pub fn unlock(self, password: &Zeroizing<String>) -> Result<SecretKey> {
        let mut buf = Zeroizing::new(self.ciphertext);
        let seed = self
            .header
            .key(password)?
            .open_in_place(
                Nonce::assume_unique_for_key(self.header.nonce),
                Aad::from(self.header.aad()?),
                buf.as_mut_slice(),
            )
            .map_err(|_| Error::forbidden("incorrect password or damaged Owner vault"))?;
        let key = SecretKey::from_bytes((&*seed).try_into().map_err(|_| invalid())?);
        if TaggedPubKey::new(key.public()) != self.header.owner {
            return Err(invalid());
        }
        Ok(key)
    }
}
