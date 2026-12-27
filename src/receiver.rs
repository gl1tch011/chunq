use crate::protocol::{
    current_pair_bucket, derive_pair_credentials, read_frame, sanitize_file_name, write_frame,
    ClientHello, ClientRequest, PairCode, PartMetadata, ServerHello, TransferTicket, ALPN,
    PROTOCOL_VERSION,
};
use crate::transfer::{receive_chunk, RateLimiter, TransferEvent, IO_BUFFER_SIZE};
use anyhow::{bail, Context, Result};
use iroh::{
    endpoint::{presets, QuicTransportConfig},
    Endpoint, EndpointAddr,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::fs::OpenOptions;
use tokio::sync::{mpsc, watch};

fn build_transport_config() -> QuicTransportConfig {
    let mut builder = QuicTransportConfig::builder().keep_alive_interval(Duration::from_secs(5));
    if let Ok(timeout) = Duration::from_secs(60).try_into() {
        builder = builder.max_idle_timeout(Some(timeout));
    }
    builder.build()
}

/// Maximum verification retries for a single corrupted chunk before aborting.
const MAX_CHUNK_RETRIES: u8 = 3;

/// Persist `.chunq.meta` at least every N chunks or every 500 ms.
const META_FLUSH_CHUNK_INTERVAL: u64 = 4;
const META_FLUSH_TIME_INTERVAL: Duration = Duration::from_millis(500);

/// Configuration for running a Chunq receiver node.
#[derive(Debug, Clone)]
pub struct ReceiverConfig {
    /// Either a 6-digit pair code (e.g. `482-917`) or a full `chunq-...` ticket.
    pub ticket: String,
    pub output_dir: PathBuf,
    pub rate_limit_bytes_per_sec: Option<u64>,
}

/// Computes the `.chunq.part` and `.chunq.meta` sidecar paths for a final output path.
fn sidecar_paths(final_path: &Path) -> (PathBuf, PathBuf) {
    let file_name = final_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("download");
    let parent = final_path.parent().unwrap_or_else(|| Path::new("."));
    let part = parent.join(format!("{file_name}.chunq.part"));
    let meta = parent.join(format!("{file_name}.chunq.meta"));
    (part, meta)
}

/// Runs the P2P receiver node lifecycle:
/// 1. Accepts either a 6-digit pair code (`482-917`) or a full `chunq-...` ticket.
/// 2. Connects directly via `iroh` (NAT hole punching / relay fallback).
/// 3. Checks for an existing `.chunq.part` + `.chunq.meta` to resume from the last verified chunk.
/// 4. Streams missing chunks to disk using a 256 KiB buffer, verifying each chunk with BLAKE3.
/// 5. Atomically finalizes the destination file once all chunks pass verification.
pub async fn run_receiver(
    config: ReceiverConfig,
    events: mpsc::UnboundedSender<TransferEvent>,
    mut cancel: watch::Receiver<bool>,
) -> Result<Option<PathBuf>> {
    let _ = events.send(TransferEvent::Initializing);

    // Determine candidate (EndpointAddr, auth_token) targets:
    // - 6-digit PairCode: current 15-min bucket, plus -1 and +1 buckets for clock skew safety.
    // - Full ticket: exact EndpointAddr + auth_token.
    let candidates: Vec<(EndpointAddr, [u8; 16])> =
        if let Some(pair_code) = PairCode::parse(&config.ticket) {
            let bucket = current_pair_bucket();
            let (sk_cur, auth_cur) = derive_pair_credentials(&pair_code, bucket);
            let (sk_prev, auth_prev) =
                derive_pair_credentials(&pair_code, bucket.saturating_sub(1));
            let (sk_next, auth_next) =
                derive_pair_credentials(&pair_code, bucket.saturating_add(1));
            vec![
                (EndpointAddr::new(sk_cur.public()), auth_cur),
                (EndpointAddr::new(sk_prev.public()), auth_prev),
                (EndpointAddr::new(sk_next.public()), auth_next),
            ]
        } else {
            let ticket = TransferTicket::decode(&config.ticket)?;
            vec![(ticket.addr, ticket.auth_token)]
        };

    tokio::fs::create_dir_all(&config.output_dir)
        .await
        .with_context(|| format!("failed to create output directory {:?}", config.output_dir))?;

    let endpoint = Endpoint::builder(presets::N0)
        .transport_config(build_transport_config())
        .bind()
        .await
        .context("failed to bind iroh P2P endpoint")?;

    // Wait briefly for our home relay connection so cross-NAT dialing works reliably.
    let _ = tokio::time::timeout(Duration::from_secs(6), endpoint.online()).await;

    let _ = events.send(TransferEvent::Connecting);

    let mut connected: Option<(iroh::endpoint::Connection, [u8; 16])> = None;
    let mut last_err: Option<anyhow::Error> = None;

    for (idx, (addr, auth_token)) in candidates.iter().enumerate() {
        let timeout_dur = if candidates.len() > 1 && idx == 0 {
            Duration::from_secs(12)
        } else if candidates.len() > 1 {
            Duration::from_secs(8)
        } else {
            Duration::from_secs(20)
        };

        let attempt = tokio::select! {
            res = tokio::time::timeout(timeout_dur, endpoint.connect(addr.clone(), ALPN)) => {
                match res {
                    Ok(Ok(conn)) => Ok(conn),
                    Ok(Err(e)) => Err(anyhow::anyhow!(e)),
                    Err(_) => Err(anyhow::anyhow!("connection timed out — check the 6-digit code and make sure the sender is waiting")),
                }
            }
            res = cancel.changed() => {
                if res.is_ok() && *cancel.borrow() {
                    let _ = events.send(TransferEvent::Cancelled {
                        chunks_completed: 0,
                        total_chunks: 0,
                    });
                    endpoint.close().await;
                    return Ok(None);
                }
                bail!("transfer cancelled");
            }
        };

        match attempt {
            Ok(conn) => {
                connected = Some((conn, *auth_token));
                break;
            }
            Err(e) => {
                last_err = Some(e);
            }
        }
    }

    let (conn, auth_token) = match connected {
        Some(pair) => pair,
        None => {
            endpoint.close().await;
            return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to connect to sender")));
        }
    };

    let peer_id = conn.remote_id().to_string();
    let _ = events.send(TransferEvent::Connected { peer_id });

    let (mut send_stream, mut recv_stream) = conn
        .open_bi()
        .await
        .context("failed to open bidirectional stream to sender")?;

    write_frame(
        &mut send_stream,
        &ClientHello {
            version: PROTOCOL_VERSION,
            auth_token,
        },
    )
    .await?;

    let metadata = match read_frame::<ServerHello, _>(&mut recv_stream).await? {
        ServerHello::Ok(meta) => meta,
        ServerHello::Err(reason) => {
            endpoint.close().await;
            bail!("sender rejected transfer: {reason}");
        }
    };

    let safe_name = sanitize_file_name(&metadata.file_name)?;
    let final_path = config.output_dir.join(&safe_name);
    let (part_path, meta_path) = sidecar_paths(&final_path);

    // Check if we can resume an existing partial download.
    let mut part_state = if part_path.exists() && meta_path.exists() {
        match PartMetadata::load(&meta_path).await {
            Ok(existing) if existing.matches(&metadata) => existing,
            _ => PartMetadata::new(metadata.clone()),
        }
    } else {
        PartMetadata::new(metadata.clone())
    };

    let resuming = part_state.bitmap.completed_count() > 0;
    let mut part_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(!resuming)
        .open(&part_path)
        .await
        .with_context(|| format!("failed to open partial file {:?}", part_path))?;

    // Note: intentionally do NOT pre-call set_len(file_size) here.
    // On Windows NTFS, SetEndOfFile on large files without FSCTL_SET_SPARSE
    // forces synchronous zero-filling of gigabytes on disk, freezing transfers at 0%.
    // Growing sequentially as chunks stream in is instant on Windows, Linux, and macOS.

    part_state.save_atomic(&meta_path).await?;

    let already_chunks = part_state.bitmap.completed_count();
    let already_bytes = part_state.bitmap.completed_bytes(&metadata);

    if resuming {
        let _ = events.send(TransferEvent::Resuming {
            metadata: metadata.clone(),
            completed_chunks: already_chunks,
            completed_bytes: already_bytes,
        });
    } else {
        let _ = events.send(TransferEvent::Starting {
            metadata: metadata.clone(),
        });
    }

    let start_time = Instant::now();
    let mut session_bytes = 0u64;
    let mut bytes_done = already_bytes;
    let mut chunks_done = already_chunks;

    // Handle 0-byte or already-complete files immediately.
    if !part_state.bitmap.is_complete() {
        let expected_missing = metadata.total_chunks - already_chunks;

        write_frame(
            &mut send_stream,
            &ClientRequest::RequestMissing {
                bitmap: part_state.bitmap.clone(),
            },
        )
        .await?;

        let mut buf = vec![0u8; IO_BUFFER_SIZE];
        let mut limiter = config
            .rate_limit_bytes_per_sec
            .and_then(RateLimiter::new);
        let mut failed_chunks: Vec<u64> = Vec::new();
        let mut chunks_since_flush = 0u64;
        let mut last_flush = Instant::now();

        for _ in 0..expected_missing {
            if *cancel.borrow() {
                part_file.sync_data().await.ok();
                part_state.save_atomic(&meta_path).await.ok();
                let _ = events.send(TransferEvent::Cancelled {
                    chunks_completed: chunks_done,
                    total_chunks: metadata.total_chunks,
                });
                endpoint.close().await;
                return Ok(None);
            }

            let events_cb = events.clone();
            let file_size = metadata.file_size;
            let total_chunks = metadata.total_chunks;
            let mut live_bytes = bytes_done;

            let received = match receive_chunk(
                &mut recv_stream,
                &mut part_file,
                &metadata,
                &mut buf,
                &mut limiter,
                &mut cancel,
                |delta| {
                    live_bytes = (live_bytes + delta).min(file_size);
                    let _ = events_cb.send(TransferEvent::Progress {
                        bytes_transferred: live_bytes,
                        total_bytes: file_size,
                        chunks_completed: chunks_done,
                        total_chunks,
                    });
                },
            )
            .await
            {
                Ok(r) => r,
                Err(_) if *cancel.borrow() => {
                    part_file.sync_data().await.ok();
                    part_state.save_atomic(&meta_path).await.ok();
                    let _ = events.send(TransferEvent::Cancelled {
                        chunks_completed: chunks_done,
                        total_chunks: metadata.total_chunks,
                    });
                    endpoint.close().await;
                    return Ok(None);
                }
                Err(e) => {
                    part_file.sync_data().await.ok();
                    part_state.save_atomic(&meta_path).await.ok();
                    endpoint.close().await;
                    return Err(e);
                }
            };

            if received.verified {
                part_state.bitmap.set(received.index);
                chunks_done += 1;
                bytes_done += u64::from(received.len);
                session_bytes += u64::from(received.len);
                chunks_since_flush += 1;

                if chunks_since_flush >= META_FLUSH_CHUNK_INTERVAL
                    || last_flush.elapsed() >= META_FLUSH_TIME_INTERVAL
                {
                    part_state.save_atomic(&meta_path).await?;
                    chunks_since_flush = 0;
                    last_flush = Instant::now();
                }

                let _ = events.send(TransferEvent::Progress {
                    bytes_transferred: bytes_done.min(metadata.file_size),
                    total_bytes: metadata.file_size,
                    chunks_completed: chunks_done,
                    total_chunks: metadata.total_chunks,
                });
            } else {
                failed_chunks.push(received.index);
            }
        }

        // Retry any chunks that failed BLAKE3 verification.
        for chunk_idx in failed_chunks {
            let mut verified = false;
            for attempt in 1..=MAX_CHUNK_RETRIES {
                let _ = events.send(TransferEvent::ChunkRetry {
                    chunk_index: chunk_idx,
                    attempt,
                });
                write_frame(
                    &mut send_stream,
                    &ClientRequest::RequestChunk { index: chunk_idx },
                )
                .await?;
                let received = receive_chunk(
                    &mut recv_stream,
                    &mut part_file,
                    &metadata,
                    &mut buf,
                    &mut limiter,
                    &mut cancel,
                    |_| {},
                )
                .await?;
                if received.verified {
                    part_state.bitmap.set(received.index);
                    chunks_done += 1;
                    bytes_done += u64::from(received.len);
                    session_bytes += u64::from(received.len);
                    part_state.save_atomic(&meta_path).await?;
                    let _ = events.send(TransferEvent::Progress {
                        bytes_transferred: bytes_done.min(metadata.file_size),
                        total_bytes: metadata.file_size,
                        chunks_completed: chunks_done,
                        total_chunks: metadata.total_chunks,
                    });
                    verified = true;
                    break;
                }
            }
            if !verified {
                part_state.save_atomic(&meta_path).await.ok();
                endpoint.close().await;
                bail!(
                    "chunk {} failed BLAKE3 integrity verification after {} attempts",
                    chunk_idx,
                    MAX_CHUNK_RETRIES
                );
            }
        }
    }

    // Finalize: notify sender, sync data to disk, atomically move `.chunq.part` -> final path.
    write_frame(&mut send_stream, &ClientRequest::Complete).await?;
    let _ = send_stream.finish();

    part_file
        .sync_all()
        .await
        .context("failed to flush partial file to disk")?;
    drop(part_file);

    tokio::fs::rename(&part_path, &final_path)
        .await
        .with_context(|| format!("failed to finalize file {:?}", final_path))?;
    let _ = tokio::fs::remove_file(&meta_path).await;

    let _ = events.send(TransferEvent::Completed {
        output_path: Some(final_path.clone()),
        total_bytes: metadata.file_size,
        transferred_this_session: session_bytes,
        elapsed: start_time.elapsed(),
    });

    endpoint.close().await;
    Ok(Some(final_path))
}
