// Formato idêntico ao Java: base64(salt16 | iv12 | AES-256-GCM(ct+tag)), PBKDF2-HMAC-SHA256 65536 it.
use aes_gcm::{aead::{Aead, KeyInit}, Aes256Gcm, Nonce};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rand::Rng;

const ITER: u32 = 65536;
const MIN_ENVELOPE_LEN: usize = 44;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecryptError {
    Format,
    Auth,
    Utf8,
}

impl std::fmt::Display for DecryptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Format | Self::Utf8 => f.write_str("Cadastro corrompido ou formato inválido"),
            Self::Auth => f.write_str("Senha incorreta ou arquivo alterado"),
        }
    }
}

fn decode_envelope(text: &str) -> Result<Vec<u8>, DecryptError> {
    let t = text.trim();
    let t = t.strip_prefix("BKP:").unwrap_or(t);
    let b = B64.decode(t).map_err(|_| DecryptError::Format)?;
    if b.len() < MIN_ENVELOPE_LEN { return Err(DecryptError::Format); }
    Ok(b)
}

pub fn is_valid_envelope(text: &str) -> bool {
    decode_envelope(text).is_ok()
}

pub fn decrypt(text: &str, pw: &str) -> Result<String, DecryptError> {
    let b = decode_envelope(text)?;
    let pt = key(pw, &b[..16]).decrypt(Nonce::from_slice(&b[16..28]), &b[28..]).map_err(|_| DecryptError::Auth)?;
    String::from_utf8(pt).map_err(|_| DecryptError::Utf8)
}

#[cfg(test)]
mod t {
    use super::*;

    #[test]
    fn roundtrip() {
        let c = super::encrypt("a|b|c", "1234").unwrap();
        assert_eq!(super::decrypt(&c, "1234").unwrap(), "a|b|c");
        assert!(super::decrypt(&format!("BKP:{c}"), "x").is_err());
    }

    #[test]
    fn m7_decrypt_distingue_formato_auth_e_utf8() {
        assert_eq!(decrypt("@@@nao-e-base64@@@", "12345678"), Err(DecryptError::Format));
        assert_eq!(decrypt(&B64.encode([0u8; 43]), "12345678"), Err(DecryptError::Format));

        let c = encrypt("a|b|c", "12345678").unwrap();
        assert_eq!(decrypt(&c, "errada12"), Err(DecryptError::Auth));
        let mut raw = B64.decode(&c).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0x01;
        assert_eq!(decrypt(&B64.encode(raw), "12345678"), Err(DecryptError::Auth));

        let salt = [1u8; 16];
        let iv = [2u8; 12];
        let ct = key("12345678", &salt)
            .encrypt(&Nonce::from(iv), &[0xffu8, 0xfe, 0xfd][..])
            .unwrap();
        let mut out = salt.to_vec();
        out.extend_from_slice(&iv);
        out.extend(ct);
        assert_eq!(decrypt(&B64.encode(out), "12345678"), Err(DecryptError::Utf8));
    }
}
