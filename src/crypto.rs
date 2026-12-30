// Formato idêntico ao Java: base64(salt16 | iv12 | AES-256-GCM(ct+tag)), PBKDF2-HMAC-SHA256 65536 it.
use aes_gcm::{aead::{Aead, KeyInit}, Aes256Gcm, Nonce};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rand::Rng;

const ITER: u32 = 65536;

fn key(pw: &str, salt: &[u8]) -> Aes256Gcm {
    let mut k = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(pw.as_bytes(), salt, ITER, &mut k);
    Aes256Gcm::new_from_slice(&k).unwrap()
}

pub fn encrypt(plain: &str, pw: &str) -> Result<String, String> {
    let mut salt = [0u8; 16];
    let mut iv = [0u8; 12];
    rand::rng().fill_bytes(&mut salt);
    rand::rng().fill_bytes(&mut iv);
    let ct = key(pw, &salt).encrypt(Nonce::from_slice(&iv), plain.as_bytes()).map_err(|e| e.to_string())?;
    let mut out = salt.to_vec();
    out.extend_from_slice(&iv);
    out.extend(ct);
    Ok(B64.encode(out))
}

pub fn decrypt(text: &str, pw: &str) -> Result<String, String> {
    let t = text.trim();
    let t = t.strip_prefix("BKP:").unwrap_or(t);
    let b = B64.decode(t).map_err(|e| e.to_string())?;
    if b.len() < 29 { return Err("arquivo inválido".into()); }
    let pt = key(pw, &b[..16]).decrypt(Nonce::from_slice(&b[16..28]), &b[28..]).map_err(|_| "senha incorreta".to_string())?;
    String::from_utf8(pt).map_err(|e| e.to_string())
}

#[cfg(test)]
mod t {
    #[test]
    fn roundtrip() {
        let c = super::encrypt("a|b|c", "1234").unwrap();
        assert_eq!(super::decrypt(&c, "1234").unwrap(), "a|b|c");
        assert!(super::decrypt(&format!("BKP:{c}"), "x").is_err());
    }
}
