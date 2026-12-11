//! Local at-rest AES-256-GCM encryption for the local WAL (`KOSHA_LOCAL_ENCRYPTION_KEY`, #990).
//!
//! Uses `aws-lc-rs` (already linked by rustls) with 96-bit random OS nonces
//! and authenticated additional data (AAD) bound to each batch LSN or metadata
//! key name. When configured, local WAL files contain self-delimiting `KWE1`
//! envelopes and metadata files contain `KWM1` envelopes so plaintext document
//! contents never hit unencrypted local disks.

use std::path::Path;
use std::sync::atomic::{compiler_fence, Ordering};
use std::sync::Arc;

use aws_lc_rs::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use kosha_core::KoshaError;
use kosha_write::wal::WalStore;

/// Environment variable providing a 32-byte AES-256-GCM key (64 hex chars or
/// standard base64) for encrypting local WAL batches and metadata at rest.
pub(crate) const LOCAL_ENCRYPTION_KEY_ENV: &str = "KOSHA_LOCAL_ENCRYPTION_KEY";

const WAL_BATCH_MAGIC: &[u8; 4] = b"KWE1";
const WAL_META_MAGIC: &[u8; 4] = b"KWM1";
/// `magic (4) + batch_lsn (8) + nonce (12) + ct_len (4)`.
const WAL_BATCH_HEADER_LEN: usize = 4 + 8 + NONCE_LEN + 4;
const GCM_TAG_LEN: usize = 16;

/// Validated 256-bit local encryption key. Never prints its bytes in `Debug`
/// and scrubs key bytes on drop.
#[derive(Clone)]
pub(crate) struct LocalEncryptionKey([u8; 32]);

impl std::fmt::Debug for LocalEncryptionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LocalEncryptionKey(..)")
    }
}

impl Drop for LocalEncryptionKey {
    fn drop(&mut self) {
        for b in &mut self.0 {
            *b = 0;
        }
        compiler_fence(Ordering::SeqCst);
    }
}

impl LocalEncryptionKey {
    /// Load `KOSHA_LOCAL_ENCRYPTION_KEY` from the process environment.
    /// Unset or empty returns `Ok(None)`; a malformed value fails closed (`Err`).
    pub(crate) fn from_env() -> Result<Option<Self>, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub(crate) fn from_lookup(
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, String> {
        let Some(raw) = get(LOCAL_ENCRYPTION_KEY_ENV)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
        else {
            return Ok(None);
        };
        Self::parse(&raw).map(Some)
    }

    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let value = value.trim();
        let bytes = if value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()) {
            (0..32)
                .map(|i| u8::from_str_radix(&value[2 * i..2 * i + 2], 16).unwrap_or(0))
                .collect::<Vec<u8>>()
        } else {
            STANDARD.decode(value).map_err(|_| {
                format!("{LOCAL_ENCRYPTION_KEY_ENV} must be 32 bytes as hex or base64")
            })?
        };
        let key: [u8; 32] = bytes
            .try_into()
            .map_err(|_| format!("{LOCAL_ENCRYPTION_KEY_ENV} must be exactly 32 bytes"))?;
        Ok(Self(key))
    }

    fn aead_key(&self) -> LessSafeKey {
        LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &self.0).expect("32-byte AES-256 key"))
    }

    fn random_nonce() -> [u8; NONCE_LEN] {
        let mut nonce = [0u8; NONCE_LEN];
        aws_lc_rs::rand::fill(&mut nonce).expect("OS RNG failed");
        nonce
    }

    fn seal_batch(&self, batch_lsn: u64, plaintext: &[u8]) -> Result<Vec<u8>, KoshaError> {
        let nonce = Self::random_nonce();
        let mut aad = [0u8; 12];
        aad[..4].copy_from_slice(WAL_BATCH_MAGIC);
        aad[4..12].copy_from_slice(&batch_lsn.to_le_bytes());

        let mut ct = Vec::with_capacity(plaintext.len() + GCM_TAG_LEN);
        ct.extend_from_slice(plaintext);
        self.aead_key()
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&aad),
                &mut ct,
            )
            .map_err(|_| KoshaError::Io(std::io::Error::other("WAL AES-GCM seal failed")))?;

        let ct_len = u32::try_from(ct.len()).map_err(|_| {
            KoshaError::Io(std::io::Error::other("encrypted WAL batch exceeds 4 GiB"))
        })?;
        let mut frame = Vec::with_capacity(WAL_BATCH_HEADER_LEN + ct.len());
        frame.extend_from_slice(WAL_BATCH_MAGIC);
        frame.extend_from_slice(&batch_lsn.to_le_bytes());
        frame.extend_from_slice(&nonce);
        frame.extend_from_slice(&ct_len.to_le_bytes());
        frame.extend_from_slice(&ct);
        Ok(frame)
    }

    fn open_batch(
        &self,
        batch_lsn: u64,
        nonce: [u8; NONCE_LEN],
        ct: &[u8],
    ) -> Result<Vec<u8>, KoshaError> {
        let mut aad = [0u8; 12];
        aad[..4].copy_from_slice(WAL_BATCH_MAGIC);
        aad[4..12].copy_from_slice(&batch_lsn.to_le_bytes());
        let mut buf = ct.to_vec();
        let plain = self
            .aead_key()
            .open_in_place(Nonce::assume_unique_for_key(nonce), Aad::from(&aad), &mut buf)
            .map_err(|_| {
                KoshaError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "encrypted WAL batch authentication failed (wrong KOSHA_LOCAL_ENCRYPTION_KEY or tampered file)",
                ))
            })?;
        Ok(plain.to_vec())
    }

    fn seal_meta(&self, name: &str, plaintext: &[u8]) -> Result<Vec<u8>, KoshaError> {
        let nonce = Self::random_nonce();
        let mut aad = Vec::with_capacity(WAL_META_MAGIC.len() + name.len());
        aad.extend_from_slice(WAL_META_MAGIC);
        aad.extend_from_slice(name.as_bytes());

        let mut ct = Vec::with_capacity(plaintext.len() + GCM_TAG_LEN);
        ct.extend_from_slice(plaintext);
        self.aead_key()
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&aad),
                &mut ct,
            )
            .map_err(|_| KoshaError::Io(std::io::Error::other("WAL meta AES-GCM seal failed")))?;

        let mut out = Vec::with_capacity(WAL_META_MAGIC.len() + NONCE_LEN + ct.len());
        out.extend_from_slice(WAL_META_MAGIC);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);
        Ok(out)
    }

    fn open_meta(&self, name: &str, raw: &[u8]) -> Result<Vec<u8>, KoshaError> {
        if raw.len() < WAL_META_MAGIC.len() + NONCE_LEN + GCM_TAG_LEN || &raw[..4] != WAL_META_MAGIC
        {
            return Err(KoshaError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("WAL metadata {name:?} is not a valid encrypted KWM1 envelope"),
            )));
        }
        let nonce: [u8; NONCE_LEN] = raw[4..4 + NONCE_LEN].try_into().expect("NONCE_LEN");
        let mut aad = Vec::with_capacity(WAL_META_MAGIC.len() + name.len());
        aad.extend_from_slice(WAL_META_MAGIC);
        aad.extend_from_slice(name.as_bytes());
        let mut buf = raw[4 + NONCE_LEN..].to_vec();
        let plain = self
            .aead_key()
            .open_in_place(Nonce::assume_unique_for_key(nonce), Aad::from(&aad), &mut buf)
            .map_err(|_| {
                KoshaError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "WAL metadata {name:?} authentication failed (wrong KOSHA_LOCAL_ENCRYPTION_KEY or tampered file)"
                    ),
                ))
            })?;
        Ok(plain.to_vec())
    }
}

/// [`WalStore`] decorator that transparently encrypts every batch and metadata
/// blob with AES-256-GCM before delegating to the underlying local store.
#[derive(Debug)]
pub(crate) struct EncryptedWalStore {
    inner: Arc<dyn WalStore>,
    key: LocalEncryptionKey,
}

impl EncryptedWalStore {
    pub(crate) fn new(inner: Arc<dyn WalStore>, key: LocalEncryptionKey) -> Self {
        Self { inner, key }
    }

    /// Walk `KWE1` envelopes in `raw`, returning `(plaintext, raw_consumed, has_torn_tail)`.
    fn decode_stream(&self, raw: &[u8]) -> Result<(Vec<u8>, usize, bool), KoshaError> {
        let mut pos = 0usize;
        let mut plain = Vec::new();
        while pos < raw.len() {
            let rem = raw.len() - pos;
            if rem < WAL_BATCH_HEADER_LEN {
                // Fewer bytes than a header: if at start of file with 4+ non-magic bytes,
                // refuse to treat a plaintext or foreign file as a torn WAL.
                if pos == 0 && rem >= 4 && &raw[..4] != WAL_BATCH_MAGIC {
                    return Err(KoshaError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "local WAL file is not encrypted with KWE1 (unencrypted WAL found while KOSHA_LOCAL_ENCRYPTION_KEY is set)",
                    )));
                }
                return Ok((plain, pos, true));
            }
            if &raw[pos..pos + 4] != WAL_BATCH_MAGIC {
                return Err(KoshaError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "local WAL file has invalid KWE1 frame magic",
                )));
            }
            let batch_lsn = u64::from_le_bytes(raw[pos + 4..pos + 12].try_into().unwrap());
            let nonce: [u8; NONCE_LEN] = raw[pos + 12..pos + 24].try_into().unwrap();
            let ct_len = u32::from_le_bytes(raw[pos + 24..pos + 28].try_into().unwrap()) as usize;
            let frame_len = WAL_BATCH_HEADER_LEN.saturating_add(ct_len);
            if ct_len < GCM_TAG_LEN {
                return Err(KoshaError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "local WAL KWE1 frame shorter than GCM tag",
                )));
            }
            if pos.saturating_add(frame_len) > raw.len() {
                // Truncated final frame (crash mid-append): stop here and signal torn tail.
                return Ok((plain, pos, true));
            }
            let ct = &raw[pos + WAL_BATCH_HEADER_LEN..pos + frame_len];
            let chunk = self.key.open_batch(batch_lsn, nonce, ct)?;
            plain.extend_from_slice(&chunk);
            pos += frame_len;
        }
        Ok((plain, pos, false))
    }
}

impl WalStore for EncryptedWalStore {
    fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError> {
        let sealed = self.key.seal_batch(first_lsn, bytes)?;
        self.inner.append_batch(first_lsn, &sealed)
    }

    fn conditional(&self) -> bool {
        self.inner.conditional()
    }

    fn list(&self) -> Result<Vec<u64>, KoshaError> {
        self.inner.list()
    }

    fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError> {
        let raw = self.inner.read(first_lsn)?;
        let (mut plain, _, torn) = self.decode_stream(&raw)?;
        if torn {
            // Expose an incomplete trailing WAL frame so `WalWriter::recover`
            // triggers `truncate_torn_tail(first_lsn, plain_before_torn)`.
            plain.push(0xFF);
        }
        Ok(plain)
    }

    fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError> {
        self.inner.delete(first_lsns)
    }

    fn delete_removes_records(&self) -> bool {
        self.inner.delete_removes_records()
    }

    fn truncate_torn_tail(&self, first_lsn: u64, complete_len: usize) -> Result<(), KoshaError> {
        if complete_len == 0 {
            return self.inner.truncate_torn_tail(first_lsn, 0);
        }
        let raw = self.inner.read(first_lsn)?;
        let mut pos = 0usize;
        let mut plain_len = 0usize;
        while pos + WAL_BATCH_HEADER_LEN <= raw.len() && &raw[pos..pos + 4] == WAL_BATCH_MAGIC {
            let batch_lsn = u64::from_le_bytes(raw[pos + 4..pos + 12].try_into().unwrap());
            let nonce: [u8; NONCE_LEN] = raw[pos + 12..pos + 24].try_into().unwrap();
            let ct_len = u32::from_le_bytes(raw[pos + 24..pos + 28].try_into().unwrap()) as usize;
            let frame_len = WAL_BATCH_HEADER_LEN.saturating_add(ct_len);
            if ct_len < GCM_TAG_LEN || pos.saturating_add(frame_len) > raw.len() {
                break;
            }
            let chunk_len = self
                .key
                .open_batch(
                    batch_lsn,
                    nonce,
                    &raw[pos + WAL_BATCH_HEADER_LEN..pos + frame_len],
                )?
                .len();
            if plain_len + chunk_len > complete_len {
                break;
            }
            plain_len += chunk_len;
            pos += frame_len;
            if plain_len == complete_len {
                break;
            }
        }
        self.inner.truncate_torn_tail(first_lsn, pos)
    }

    fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        let Some(raw) = self.inner.read_meta(name)? else {
            return Ok(None);
        };
        self.key.open_meta(name, &raw).map(Some)
    }

    fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        let sealed = self.key.seal_meta(name, bytes)?;
        self.inner.write_meta(name, &sealed)
    }

    fn delete_meta(&self, names: &[String]) -> Result<(), KoshaError> {
        self.inner.delete_meta(names)
    }

    fn is_local_dir(&self, dir: &Path) -> bool {
        self.inner.is_local_dir(dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_write::wal::LocalWalStore;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "kosha-local-crypto-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn key_parsing_accepts_hex_and_base64_and_rejects_malformed() {
        assert!(LocalEncryptionKey::from_lookup(|_| None).unwrap().is_none());
        assert!(LocalEncryptionKey::from_lookup(|_| Some("  ".into()))
            .unwrap()
            .is_none());

        let hex = "0123456789abcdef".repeat(4);
        assert!(LocalEncryptionKey::parse(&hex).is_ok());
        let b64 = STANDARD.encode([0x42u8; 32]);
        assert!(LocalEncryptionKey::parse(&b64).is_ok());

        assert!(LocalEncryptionKey::parse("short").is_err());
        assert!(LocalEncryptionKey::parse(&STANDARD.encode([0u8; 16])).is_err());
    }

    #[test]
    fn encrypted_wal_hides_plaintext_authenticates_meta_and_recovers_torn_tail() {
        let dir = temp_dir("wal");
        let key = LocalEncryptionKey::parse(&"ab".repeat(32)).unwrap();
        let wrong_key = LocalEncryptionKey::parse(&"cd".repeat(32)).unwrap();
        let inner = Arc::new(LocalWalStore::append_only(dir.clone(), 64 * 1024));
        let store = EncryptedWalStore::new(inner.clone(), key.clone());

        let secret_a = b"privileged-client-memo-alpha";
        let secret_b = b"privileged-client-memo-beta";
        store.append_batch(1, secret_a).unwrap();
        store.append_batch(2, secret_b).unwrap();
        store.write_meta("origin", b"writer-east-1").unwrap();

        // Raw WAL and meta files on disk must not contain plaintext.
        let raw_wal = inner.read(1).unwrap();
        assert!(!raw_wal.windows(secret_a.len()).any(|w| w == secret_a));
        assert!(!raw_wal.windows(secret_b.len()).any(|w| w == secret_b));
        let raw_meta = inner.read_meta("origin").unwrap().unwrap();
        assert!(!raw_meta.windows(13).any(|w| w == b"writer-east-1"));

        // Correct key round-trips concatenated append-only batches and meta.
        let mut expected = Vec::new();
        expected.extend_from_slice(secret_a);
        expected.extend_from_slice(secret_b);
        assert_eq!(store.read(1).unwrap(), expected);
        assert_eq!(
            store.read_meta("origin").unwrap().unwrap(),
            b"writer-east-1"
        );

        // Wrong key fails closed on both batches and meta.
        let wrong_store = EncryptedWalStore::new(inner.clone(), wrong_key);
        assert!(wrong_store.read(1).is_err());
        assert!(wrong_store.read_meta("origin").is_err());

        // Swapping meta under another name fails AAD check.
        inner.write_meta("sequence", &raw_meta).unwrap();
        assert!(store.read_meta("sequence").is_err());

        // Simulate a torn third batch appended to the same WAL file.
        let wal_path = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|e| e == "wal"))
            .expect("wal file exists");
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&wal_path)
                .unwrap();
            let partial = key.seal_batch(3, b"partial-tail-data").unwrap();
            f.write_all(&partial[..WAL_BATCH_HEADER_LEN + 5]).unwrap();
        }
        // `read` returns prior valid plaintext + trailing sentinel byte for recovery.
        let with_torn = store.read(1).unwrap();
        assert_eq!(&with_torn[..expected.len()], expected.as_slice());
        assert_eq!(with_torn.len(), expected.len() + 1);

        // `truncate_torn_tail` truncates back to exact encrypted boundary of batches 1+2.
        store.truncate_torn_tail(1, expected.len()).unwrap();
        assert_eq!(store.read(1).unwrap(), expected);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
