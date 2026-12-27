use anyhow::{bail, Context, Result};
use data_encoding::BASE32_NOPAD;
use iroh::{EndpointAddr, SecretKey};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Application-Layer Protocol Negotiation identifier for Chunq over QUIC.
pub const ALPN: &[u8] = b"/chunq/transfer/1";

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u16 = 1;

/// Default chunk size: 4 MiB (unlimited file size support with tiny bitmap overhead).
pub const DEFAULT_CHUNK_SIZE: u32 = 4 * 1024 * 1024;

/// Maximum serialized control frame size (1 MiB) to guard against OOM / malformed input.
pub const MAX_FRAME_SIZE: usize = 1024 * 1024;

/// Prefix for shareable Chunq tickets.
const TICKET_PREFIX: &str = "chunq-";

/// Time window (15 minutes) for 6-digit pair code key derivation.
const PAIR_BUCKET_SECS: u64 = 900;

/// A short 6-digit pairing code (e.g. `482-917`) that deterministically derives
/// an `iroh` EndpointId + session auth token so peers can pair globally via
/// iroh DNS/Pkarr discovery without any custom relay server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairCode(String);

impl PairCode {
    /// Generates a cryptographically random 6-digit pair code.
    pub fn generate() -> Self {
        let bytes = SecretKey::generate().to_bytes();
        let num = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) % 1_000_000;
        Self(format!("{num:06}"))
    }

    /// Parses a user-entered 6-digit code (accepts `482-917`, `482 917`, or `482917`).
    pub fn parse(input: &str) -> Option<Self> {
        let digits: String = input
            .chars()
            .filter(|c| !matches!(c, ' ' | '-' | '_'))
            .collect();
        if digits.len() == 6 && digits.bytes().all(|b| b.is_ascii_digit()) {
            Some(Self(digits))
        } else {
            None
        }
    }

    /// Returns the raw 6-digit string (e.g. `"482917"`).
    pub fn raw(&self) -> &str {
        &self.0
    }

    /// Returns a human-friendly dashed display string (e.g. `"482-917"`).
    pub fn formatted(&self) -> String {
        format!("{}-{}", &self.0[..3], &self.0[3..])
    }
}

/// Returns the current 15-minute UTC time bucket for 6-digit pairing.
pub fn current_pair_bucket() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / PAIR_BUCKET_SECS
}

/// Derives a deterministic `iroh::SecretKey` and 16-byte session `auth_token`
/// from a 6-digit [`PairCode`] and time bucket using `BLAKE3` key derivation.
pub fn derive_pair_credentials(code: &PairCode, bucket: u64) -> (SecretKey, [u8; 16]) {
    let input = format!("{}:{bucket}", code.raw());
    let key_seed = blake3::derive_key("chunq-p2p-pair-endpoint-v1", input.as_bytes());
    let secret_key = SecretKey::from_bytes(&key_seed);

    let auth_full = blake3::derive_key("chunq-p2p-pair-auth-v1", input.as_bytes());
    let mut auth_token = [0u8; 16];
    auth_token.copy_from_slice(&auth_full[..16]);

    (secret_key, auth_token)
}

/// Compact, shareable connection ticket containing the sender's `iroh` endpoint
/// addressing information and a per-session authentication token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferTicket {
    pub addr: EndpointAddr,
    pub auth_token: [u8; 16],
}

impl TransferTicket {
    /// Encodes the ticket into a compact, case-insensitive, copy-paste-safe string.
    pub fn encode(&self) -> Result<String> {
        let bytes = postcard::to_allocvec(self).context("failed to serialize transfer ticket")?;
        let encoded = BASE32_NOPAD.encode(&bytes).to_lowercase();
        Ok(format!("{TICKET_PREFIX}{encoded}"))
    }

    /// Decodes a ticket string previously produced by [`TransferTicket::encode`].
    pub fn decode(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        let body = trimmed
            .strip_prefix(TICKET_PREFIX)
            .or_else(|| trimmed.strip_prefix("CHUNQ-"))
            .unwrap_or(trimmed);
        let upper = body.to_ascii_uppercase();
        let bytes = BASE32_NOPAD
            .decode(upper.as_bytes())
            .context("invalid ticket encoding (expected a valid chunq-... ticket)")?;
        let ticket: Self =
            postcard::from_bytes(&bytes).context("corrupted or incompatible transfer ticket")?;
        Ok(ticket)
    }
}

/// Metadata describing the file being transferred.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileMetadata {
    /// Sanitized file name (basename only, no directory traversal).
    pub file_name: String,
    /// Total file size in bytes.
    pub file_size: u64,
    /// Fixed chunk size in bytes (the final chunk may be smaller).
    pub chunk_size: u32,
    /// Total number of chunks (`ceil(file_size / chunk_size)`).
    pub total_chunks: u64,
    /// Fast BLAKE3 fingerprint identifying this specific file version for safe resume.
    pub transfer_id: [u8; 32],
}

impl FileMetadata {
    /// Returns the expected byte length of `chunk_index`.
    pub fn chunk_len(&self, chunk_index: u64) -> Option<u32> {
        if chunk_index >= self.total_chunks {
            return None;
        }
        let offset = chunk_index.checked_mul(u64::from(self.chunk_size))?;
        let remaining = self.file_size.saturating_sub(offset);
        let len = remaining.min(u64::from(self.chunk_size));
        u32::try_from(len).ok()
    }

    /// Returns the byte offset of `chunk_index` in the file.
    pub fn chunk_offset(&self, chunk_index: u64) -> u64 {
        chunk_index * u64::from(self.chunk_size)
    }
}

/// Compact bitset tracking which chunks have been received and BLAKE3-verified.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkBitmap {
    pub total_chunks: u64,
    pub bits: Vec<u8>,
}

impl ChunkBitmap {
    /// Creates an empty bitmap for `total_chunks` chunks.
    pub fn new(total_chunks: u64) -> Self {
        let byte_len = total_chunks.div_ceil(8) as usize;
        Self {
            total_chunks,
            bits: vec![0u8; byte_len],
        }
    }

    /// Validates that the bitmap's backing byte slice matches `total_chunks`.
    pub fn validate(&self) -> Result<()> {
        let expected_len = self.total_chunks.div_ceil(8) as usize;
        if self.bits.len() != expected_len {
            bail!(
                "corrupted chunk bitmap: expected {} bytes for {} chunks, got {}",
                expected_len,
                self.total_chunks,
                self.bits.len()
            );
        }
        Ok(())
    }

    /// Marks `index` as completed and verified.
    pub fn set(&mut self, index: u64) {
        if index < self.total_chunks {
            let byte_idx = (index / 8) as usize;
            let bit_idx = (index % 8) as u8;
            if let Some(byte) = self.bits.get_mut(byte_idx) {
                *byte |= 1u8 << bit_idx;
            }
        }
    }

    /// Returns `true` if `index` is marked completed.
    pub fn is_set(&self, index: u64) -> bool {
        if index >= self.total_chunks {
            return false;
        }
        let byte_idx = (index / 8) as usize;
        let bit_idx = (index % 8) as u8;
        self.bits
            .get(byte_idx)
            .map(|b| (b & (1u8 << bit_idx)) != 0)
            .unwrap_or(false)
    }

    /// Returns the number of completed chunks.
    pub fn completed_count(&self) -> u64 {
        let mut count = 0u64;
        let full_bytes = (self.total_chunks / 8) as usize;
        for &byte in self.bits.iter().take(full_bytes) {
            count += u64::from(byte.count_ones());
        }
        let rem_bits = (self.total_chunks % 8) as u8;
        if rem_bits > 0 {
            if let Some(&last) = self.bits.get(full_bytes) {
                let mask = (1u8 << rem_bits) - 1;
                count += u64::from((last & mask).count_ones());
            }
        }
        count
    }

    /// Returns `true` when every chunk has been verified.
    pub fn is_complete(&self) -> bool {
        self.completed_count() == self.total_chunks
    }

    /// Calculates total verified bytes according to `metadata`.
    pub fn completed_bytes(&self, metadata: &FileMetadata) -> u64 {
        if self.total_chunks == 0 {
            return 0;
        }
        let completed = self.completed_count();
        if completed == 0 {
            return 0;
        }
        let last_idx = self.total_chunks - 1;
        let last_completed = self.is_set(last_idx);
        let full_chunks = if last_completed {
            completed - 1
        } else {
            completed
        };
        let last_bytes = if last_completed {
            u64::from(metadata.chunk_len(last_idx).unwrap_or(0))
        } else {
            0
        };
        full_chunks * u64::from(metadata.chunk_size) + last_bytes
    }

    /// Iterates over all missing chunk indices in ascending order.
    pub fn missing_chunks(&self) -> impl Iterator<Item = u64> + '_ {
        (0..self.total_chunks).filter(|&idx| !self.is_set(idx))
    }
}

/// On-disk resume state stored alongside `.chunq.part` as `.chunq.meta`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartMetadata {
    pub version: u16,
    pub metadata: FileMetadata,
    pub bitmap: ChunkBitmap,
}

impl PartMetadata {
    pub fn new(metadata: FileMetadata) -> Self {
        let bitmap = ChunkBitmap::new(metadata.total_chunks);
        Self {
            version: PROTOCOL_VERSION,
            metadata,
            bitmap,
        }
    }

    /// Atomically persists the resume metadata to disk using a temporary file + rename.
    pub async fn save_atomic(&self, path: &Path) -> Result<()> {
        let bytes = postcard::to_allocvec(self).context("failed to serialize resume metadata")?;
        let tmp_path = path.with_extension("meta.tmp");
        tokio::fs::write(&tmp_path, &bytes)
            .await
            .with_context(|| format!("failed to write temporary metadata file {:?}", tmp_path))?;
        tokio::fs::rename(&tmp_path, path)
            .await
            .with_context(|| format!("failed to commit resume metadata to {:?}", path))?;
        Ok(())
    }

    /// Loads resume metadata from disk.
    pub async fn load(path: &Path) -> Result<Self> {
        let bytes = tokio::fs::read(path)
            .await
            .with_context(|| format!("failed to read resume metadata {:?}", path))?;
        let state: Self =
            postcard::from_bytes(&bytes).context("corrupted resume metadata file")?;
        state.bitmap.validate()?;
        Ok(state)
    }

    /// Checks whether this saved state matches an incoming transfer's [`FileMetadata`].
    pub fn matches(&self, incoming: &FileMetadata) -> bool {
        self.version == PROTOCOL_VERSION
            && self.metadata.transfer_id == incoming.transfer_id
            && self.metadata.file_size == incoming.file_size
            && self.metadata.chunk_size == incoming.chunk_size
            && self.metadata.total_chunks == incoming.total_chunks
    }
}

/// Initial handshake message sent by the receiver.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientHello {
    pub version: u16,
    pub auth_token: [u8; 16],
}

/// Handshake response sent by the sender.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ServerHello {
    Ok(FileMetadata),
    Err(String),
}

/// Requests sent by the receiver to control streaming and retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClientRequest {
    /// Stream all chunks that are NOT set in `bitmap`.
    RequestMissing { bitmap: ChunkBitmap },
    /// Re-stream a single chunk (used when a chunk fails BLAKE3 verification).
    RequestChunk { index: u64 },
    /// Transfer finished and verified; sender may shut down cleanly.
    Complete,
}

/// Header transmitted immediately before a chunk's raw bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkHeader {
    pub index: u64,
    pub len: u32,
}

/// Trailer transmitted immediately after a chunk's raw bytes.
/// Sending the hash as a trailer lets the sender stream from disk in a single
/// 64 KiB pass while computing BLAKE3 on the fly.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkTrailer {
    pub blake3_hash: [u8; 32],
}

/// Writes a length-prefixed (`u32` big-endian) `postcard` frame.
pub async fn write_frame<T, W>(writer: &mut W, msg: &T) -> Result<()>
where
    T: Serialize,
    W: AsyncWrite + Unpin,
{
    let payload = postcard::to_allocvec(msg).context("failed to serialize protocol frame")?;
    if payload.len() > MAX_FRAME_SIZE {
        bail!(
            "protocol frame exceeds maximum allowed size ({} > {})",
            payload.len(),
            MAX_FRAME_SIZE
        );
    }
    let len = u32::try_from(payload.len()).context("frame length overflow")?;
    writer
        .write_all(&len.to_be_bytes())
        .await
        .context("failed to write frame length")?;
    writer
        .write_all(&payload)
        .await
        .context("failed to write frame payload")?;
    writer
        .flush()
        .await
        .context("failed to flush protocol frame")?;
    Ok(())
}

/// Reads a length-prefixed (`u32` big-endian) `postcard` frame.
pub async fn read_frame<T, R>(reader: &mut R) -> Result<T>
where
    T: DeserializeOwned,
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    reader
        .read_exact(&mut len_buf)
        .await
        .context("failed to read frame length")?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_SIZE {
        bail!(
            "incoming protocol frame exceeds maximum size ({} > {})",
            len,
            MAX_FRAME_SIZE
        );
    }
    let mut buf = vec![0u8; len];
    reader
        .read_exact(&mut buf)
        .await
        .context("failed to read frame payload")?;
    let msg = postcard::from_bytes(&buf).context("failed to deserialize protocol frame")?;
    Ok(msg)
}

/// Extracts a safe single-component file name to prevent directory traversal.
pub fn sanitize_file_name(name: &str) -> Result<String> {
    let base = Path::new(name)
        .file_name()
        .and_then(|s| s.to_str())
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .context("invalid or unsafe file name in transfer metadata")?;
    Ok(base.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitmap_tracks_completion_and_missing() {
        let mut bm = ChunkBitmap::new(10);
        assert_eq!(bm.completed_count(), 0);
        assert!(!bm.is_complete());

        for i in [0, 3, 7, 9] {
            bm.set(i);
        }
        assert_eq!(bm.completed_count(), 4);
        assert!(bm.is_set(0));
        assert!(bm.is_set(9));
        assert!(!bm.is_set(8));
        assert!(!bm.is_set(10));

        let missing: Vec<u64> = bm.missing_chunks().collect();
        assert_eq!(missing, vec![1, 2, 4, 5, 6, 8]);

        for i in missing {
            bm.set(i);
        }
        assert!(bm.is_complete());
        assert_eq!(bm.completed_count(), 10);
    }

    #[test]
    fn sanitize_rejects_traversal() {
        assert_eq!(sanitize_file_name("/etc/passwd").unwrap(), "passwd");
        assert_eq!(sanitize_file_name("../../secret.bin").unwrap(), "secret.bin");
        assert!(sanitize_file_name("..").is_err());
        assert!(sanitize_file_name("").is_err());
    }

    #[test]
    fn pair_code_parse_and_derivation() {
        let code = PairCode::generate();
        assert_eq!(code.raw().len(), 6);
        assert_eq!(code.formatted().len(), 7);

        let parsed = PairCode::parse(&code.formatted()).unwrap();
        assert_eq!(parsed, code);
        assert_eq!(PairCode::parse("482 917").unwrap().raw(), "482917");
        assert!(PairCode::parse("12345").is_none());
        assert!(PairCode::parse("abcdef").is_none());

        let (sk1, auth1) = derive_pair_credentials(&code, 12345);
        let (sk2, auth2) = derive_pair_credentials(&code, 12345);
        assert_eq!(sk1.public(), sk2.public());
        assert_eq!(auth1, auth2);
    }
}
