use super::*;
use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use base64::prelude::{BASE64_STANDARD as B64, Engine as _};

fn key(db: &Db) -> Result<LessSafeKey> {
    let seed: Vec<u8> = db.query_row("select iroh_secret_key from local_node", [], |r| r.get(0))?;
    let bytes = blake3::derive_key("MyGo node credential protection v1", &seed);
    Ok(LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, &bytes).map_err(|_| Storage)?,
    ))
}
pub fn seal(db: &Db, id: &str, s: &str) -> Result<String> {
    let mut nonce = [0; 12];
    getrandom::fill(&mut nonce).map_err(|_| Storage)?;
    let mut data = s.as_bytes().to_vec();
    key(db)?
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(id.as_bytes()),
            &mut data,
        )
        .map_err(|_| Storage)?;
    Ok(B64.encode([nonce.as_slice(), &data].concat()))
}
pub fn open(db: &Db, id: &str, s: &str) -> Result<String> {
    let mut data = B64.decode(s).map_err(|_| Storage)?;
    let (nonce, body) = data.split_at_mut_checked(12).ok_or(Storage)?;
    let plain = key(db)?
        .open_in_place(
            Nonce::try_assume_unique_for_key(nonce).map_err(|_| Storage)?,
            Aad::from(id.as_bytes()),
            body,
        )
        .map_err(|_| Storage)?;
    String::from_utf8(plain.to_vec()).map_err(|_| Storage)
}
