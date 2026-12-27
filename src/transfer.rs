use crate::protocol::{
    read_frame, sanitize_file_name, write_frame, ChunkHeader, ChunkTrailer, FileMetadata,
};
use anyhow::{bail, Context, Result};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, SeekFrom};
use tokio::sync::watch;

/// Fixed streaming I/O buffer size (256 KiB) for high-throughput, low-syscall
/// transfers while keeping peak RAM usage well under 30 MiB for any file size.
pub const IO_BUFFER_SIZE: usize = 256 * 1024;

/// Sample window size (64 KiB) used to compute the fast O(1) file fingerprint.
const FINGERPRINT_SAMPLE_SIZE: usize = 64 * 1024;

/// Events emitted by the transfer engines so CLI or GUI frontends can render
/// real-time status and progress without coupling to transfer internals.
#[derive(Debug, Clone)]
pub enum TransferEvent {
    /// Initializing P2P endpoint and discovering NAT/relay routes.
    Initializing,
    /// Sender is ready and waiting for a peer to connect with the 6-digit code or ticket.
    Ready {
        pair_code: String,
        ticket: String,
        metadata: FileMetadata,
    },
    /// Receiver is dialing the sender.
    Connecting,
    /// P2P QUIC connection established.
    Connected { peer_id: String },
    /// Receiver found a matching partial transfer and will resume.
    Resuming {
        metadata: FileMetadata,
        completed_chunks: u64,
        completed_bytes: u64,
    },
    /// Transfer is starting from the beginning (0 verified chunks).
    Starting { metadata: FileMetadata },
    /// Periodic progress update.
    Progress {
        bytes_transferred: u64,
        total_bytes: u64,
        chunks_completed: u64,
        total_chunks: u64,
    },
    /// A chunk failed BLAKE3 verification and is being re-requested.
    ChunkRetry { chunk_index: u64, attempt: u8 },
    /// Transfer finished and all chunks passed BLAKE3 verification.
    Completed {
        output_path: Option<PathBuf>,
        total_bytes: u64,
        transferred_this_session: u64,
        elapsed: Duration,
    },
    /// Transfer was interrupted gracefully (Ctrl+C). Partial state is preserved.
    Cancelled {
        chunks_completed: u64,
        total_chunks: u64,
    },
}

/// Smooth token-bucket rate limiter for optional `--limit <MB/s>` throttling.
pub struct RateLimiter {
    rate_bytes_per_sec: f64,
    burst_bytes: f64,
    tokens: f64,
    last_refill: Instant,
}

impl RateLimiter {
    /// Creates a new rate limiter capping throughput to `bytes_per_sec`.
    /// Returns `None` if `bytes_per_sec` is `0`.
    pub fn new(bytes_per_sec: u64) -> Option<Self> {
        if bytes_per_sec == 0 {
            return None;
        }
        let rate = bytes_per_sec as f64;
        // Cap burst to 1 MiB (or 0.25s of rate) for smooth high-speed pacing.
        let burst = (rate * 0.25).clamp(IO_BUFFER_SIZE as f64, 1024.0 * 1024.0);
        Some(Self {
            rate_bytes_per_sec: rate,
            burst_bytes: burst,
            tokens: burst,
            last_refill: Instant::now(),
        })
    }

    /// Waits until `bytes` tokens are available, respecting `cancel` for instant Ctrl+C exit.
    pub async fn acquire(&mut self, bytes: usize, cancel: &mut watch::Receiver<bool>) -> Result<()> {
        let needed = bytes as f64;
        loop {
            let now = Instant::now();
            let elapsed = now.duration_since(self.last_refill).as_secs_f64();
            self.last_refill = now;
            self.tokens = (self.tokens + elapsed * self.rate_bytes_per_sec).min(self.burst_bytes);

            if self.tokens >= needed {
                self.tokens -= needed;
                return Ok(());
            }

            let deficit = needed - self.tokens;
            let wait_secs = deficit / self.rate_bytes_per_sec;
            let sleep_dur = Duration::from_secs_f64(wait_secs.max(0.001));

            tokio::select! {
                _ = tokio::time::sleep(sleep_dur) => {}
                res = cancel.changed() => {
                    if res.is_ok() && *cancel.borrow() {
                        bail!("transfer cancelled");
                    }
                }
            }
        }
    }
}

/// Builds [`FileMetadata`] for `path` in O(1) time without reading the entire file.
///
/// The `transfer_id` is a BLAKE3 hash over the file name, size, chunk size, and up to
/// three 64 KiB samples (start, middle, end) so even a 100 GiB file starts immediately
/// while still reliably detecting file changes on resume. Every chunk is independently
/// BLAKE3-verified during streaming.
pub async fn build_file_metadata(path: &Path, chunk_size: u32) -> Result<FileMetadata> {
    if chunk_size == 0 {
        bail!("chunk size must be greater than zero");
    }

    let file_meta = tokio::fs::metadata(path)
        .await
        .with_context(|| format!("failed to inspect file {:?}", path))?;
    if !file_meta.is_file() {
        bail!("path {:?} is not a regular file", path);
    }

    let raw_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .context("source file path has no valid UTF-8 file name")?;
    let file_name = sanitize_file_name(raw_name)?;
    let file_size = file_meta.len();
    let total_chunks = file_size.div_ceil(u64::from(chunk_size));

    let mut file = File::open(path)
        .await
        .with_context(|| format!("failed to open source file {:?}", path))?;

    let mut hasher = blake3::Hasher::new();
    hasher.update(file_name.as_bytes());
    hasher.update(&file_size.to_le_bytes());
    hasher.update(&chunk_size.to_le_bytes());

    if file_size > 0 {
        let mut buf = vec![0u8; FINGERPRINT_SAMPLE_SIZE];
        let sample_offsets: [u64; 3] = [
            0,
            file_size / 2,
            file_size.saturating_sub(FINGERPRINT_SAMPLE_SIZE as u64),
        ];

        for offset in sample_offsets {
            file.seek(SeekFrom::Start(offset))
                .await
                .context("failed to seek while fingerprinting file")?;
            let to_read = (file_size - offset).min(FINGERPRINT_SAMPLE_SIZE as u64) as usize;
            let mut filled = 0;
            while filled < to_read {
                let n = file.read(&mut buf[filled..to_read]).await?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            hasher.update(&buf[..filled]);
        }
    }

    let transfer_id = *hasher.finalize().as_bytes();

    Ok(FileMetadata {
        file_name,
        file_size,
        chunk_size,
        total_chunks,
        transfer_id,
    })
}

/// Streams a single chunk from `file` to `writer` in a single pass using `buf` (256 KiB),
/// computing its BLAKE3 hash on the fly, reporting live sub-chunk byte progress via `on_bytes`,
/// and appending a [`ChunkTrailer`].
pub async fn send_chunk<W, F>(
    file: &mut File,
    writer: &mut W,
    metadata: &FileMetadata,
    chunk_index: u64,
    buf: &mut [u8],
    limiter: &mut Option<RateLimiter>,
    cancel: &mut watch::Receiver<bool>,
    mut on_bytes: F,
) -> Result<u32>
where
    W: AsyncWrite + Unpin,
    F: FnMut(u64),
{
    let chunk_len = metadata
        .chunk_len(chunk_index)
        .with_context(|| format!("requested out-of-range chunk index {chunk_index}"))?;
    let offset = metadata.chunk_offset(chunk_index);

    file.seek(SeekFrom::Start(offset))
        .await
        .with_context(|| format!("failed to seek to chunk {chunk_index} at offset {offset}"))?;

    write_frame(
        writer,
        &ChunkHeader {
            index: chunk_index,
            len: chunk_len,
        },
    )
    .await?;

    let mut hasher = blake3::Hasher::new();
    let mut remaining = chunk_len as usize;

    while remaining > 0 {
        if *cancel.borrow() {
            bail!("transfer cancelled");
        }
        let step = remaining.min(buf.len());
        let slice = &mut buf[..step];
        file.read_exact(slice)
            .await
            .with_context(|| format!("failed to read chunk {chunk_index} from disk"))?;

        if let Some(rl) = limiter.as_mut() {
            rl.acquire(step, cancel).await?;
        }

        hasher.update(slice);
        writer
            .write_all(slice)
            .await
            .with_context(|| format!("failed to stream chunk {chunk_index} to peer"))?;
        remaining -= step;
        on_bytes(step as u64);
    }

    let hash = *hasher.finalize().as_bytes();
    write_frame(writer, &ChunkTrailer { blake3_hash: hash }).await?;

    Ok(chunk_len)
}

/// Outcome of receiving and verifying a single streamed chunk.
pub struct ReceivedChunk {
    pub index: u64,
    pub len: u32,
    pub verified: bool,
}

/// Receives a single streamed chunk from `reader`, writes it directly to `file` at its
/// target offset using `buf` (256 KiB), reports live sub-chunk byte progress via `on_bytes`,
/// and verifies its BLAKE3 hash against the trailer.
pub async fn receive_chunk<R, F>(
    reader: &mut R,
    file: &mut File,
    metadata: &FileMetadata,
    buf: &mut [u8],
    limiter: &mut Option<RateLimiter>,
    cancel: &mut watch::Receiver<bool>,
    mut on_bytes: F,
) -> Result<ReceivedChunk>
where
    R: AsyncRead + Unpin,
    F: FnMut(u64),
{
    let header: ChunkHeader = read_frame(reader).await?;
    let expected_len = metadata
        .chunk_len(header.index)
        .with_context(|| format!("sender sent out-of-range chunk index {}", header.index))?;
    if header.len != expected_len {
        bail!(
            "chunk {} length mismatch: expected {} bytes, got {}",
            header.index,
            expected_len,
            header.len
        );
    }

    let offset = metadata.chunk_offset(header.index);
    file.seek(SeekFrom::Start(offset))
        .await
        .with_context(|| format!("failed to seek partial file for chunk {}", header.index))?;

    let mut hasher = blake3::Hasher::new();
    let mut remaining = header.len as usize;

    while remaining > 0 {
        if *cancel.borrow() {
            bail!("transfer cancelled");
        }
        let step = remaining.min(buf.len());
        let slice = &mut buf[..step];
        reader
            .read_exact(slice)
            .await
            .with_context(|| format!("failed to receive bytes for chunk {}", header.index))?;

        if let Some(rl) = limiter.as_mut() {
            rl.acquire(step, cancel).await?;
        }

        hasher.update(slice);
        file.write_all(slice)
            .await
            .with_context(|| format!("failed to write chunk {} to partial file", header.index))?;
        remaining -= step;
        on_bytes(step as u64);
    }

    let trailer: ChunkTrailer = read_frame(reader).await?;
    let actual_hash = *hasher.finalize().as_bytes();
    let verified = actual_hash == trailer.blake3_hash;

    Ok(ReceivedChunk {
        index: header.index,
        len: header.len,
        verified,
    })
}

/// Converts a user-supplied MB/s floating-point limit into bytes/sec (using 1 MiB = 1,048,576 B).
pub fn mbps_to_bytes_per_sec(mb_per_sec: f64) -> Result<u64> {
    if !mb_per_sec.is_finite() || mb_per_sec <= 0.0 {
        bail!("bandwidth limit must be a positive number (MB/s)");
    }
    let bytes = (mb_per_sec * 1_048_576.0).round();
    if bytes < 1024.0 {
        bail!("bandwidth limit is too low (minimum ~0.001 MB/s)");
    }
    Ok(bytes as u64)
}

/// Constant-time comparison of two 16-byte authentication tokens.
pub fn constant_time_eq_16(a: &[u8; 16], b: &[u8; 16]) -> bool {
    let mut diff = 0u8;
    for i in 0..16 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn single_pass_chunk_stream_verifies_blake3() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("sample.bin");
        let dst_path = dir.path().join("sample.bin.chunq.part");

        // Create a 300 KiB file with deterministic pattern (> IO_BUFFER_SIZE)
        let data: Vec<u8> = (0..(300 * 1024)).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&src_path, &data).await.unwrap();

        let meta = build_file_metadata(&src_path, 128 * 1024).await.unwrap();
        assert_eq!(meta.total_chunks, 3);

        let (mut client_stream, mut server_stream) = duplex(16 * 1024);
        let (_tx, rx) = watch::channel(false);

        let src_meta = meta.clone();
        let src_path_clone = src_path.clone();
        let mut rx_send = rx.clone();
        let sender_task = tokio::spawn(async move {
            let mut f = File::open(&src_path_clone).await.unwrap();
            let mut buf = vec![0u8; IO_BUFFER_SIZE];
            let mut limiter = None;
            for idx in 0..src_meta.total_chunks {
                send_chunk(
                    &mut f,
                    &mut server_stream,
                    &src_meta,
                    idx,
                    &mut buf,
                    &mut limiter,
                    &mut rx_send,
                    |_| {},
                )
                .await
                .unwrap();
            }
            server_stream.flush().await.unwrap();
        });

        let mut dst_file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .truncate(true)
            .open(&dst_path)
            .await
            .unwrap();

        let mut buf = vec![0u8; IO_BUFFER_SIZE];
        let mut limiter = None;
        let mut rx_recv = rx.clone();
        for expected_idx in 0..meta.total_chunks {
            let res = receive_chunk(
                &mut client_stream,
                &mut dst_file,
                &meta,
                &mut buf,
                &mut limiter,
                &mut rx_recv,
                |_| {},
            )
            .await
            .unwrap();
            assert_eq!(res.index, expected_idx);
            assert!(res.verified);
        }
        dst_file.flush().await.unwrap();
        sender_task.await.unwrap();

        let received = tokio::fs::read(&dst_path).await.unwrap();
        assert_eq!(received, data);
    }
}
