use crate::protocol::{
    current_pair_bucket, derive_pair_credentials, read_frame, write_frame, ClientHello,
    ClientRequest, PairCode, ServerHello, TransferTicket, ALPN, DEFAULT_CHUNK_SIZE,
    PROTOCOL_VERSION,
};
use crate::transfer::{
    build_file_metadata, constant_time_eq_16, send_chunk, RateLimiter, TransferEvent,
    IO_BUFFER_SIZE,
};
use anyhow::{bail, Context, Result};
use iroh::{
    endpoint::{presets, QuicTransportConfig},
    Endpoint,
};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::sync::{mpsc, watch};

fn build_transport_config() -> QuicTransportConfig {
    let mut builder = QuicTransportConfig::builder().keep_alive_interval(Duration::from_secs(5));
    if let Ok(timeout) = Duration::from_secs(60).try_into() {
        builder = builder.max_idle_timeout(Some(timeout));
    }
    builder.build()
}

/// Configuration for running a Chunq sender node.
#[derive(Debug, Clone)]
pub struct SenderConfig {
    pub file_path: PathBuf,
    pub chunk_size: u32,
    pub rate_limit_bytes_per_sec: Option<u64>,
}

impl SenderConfig {
    pub fn new(file_path: PathBuf, rate_limit_bytes_per_sec: Option<u64>) -> Self {
        Self {
            file_path,
            chunk_size: DEFAULT_CHUNK_SIZE,
            rate_limit_bytes_per_sec,
        }
    }
}

/// Runs the P2P sender node lifecycle:
/// 1. Fingerprints the target file in O(1) time.
/// 2. Generates a 6-digit pair code and starts an `iroh` QUIC endpoint with NAT traversal & relay fallback.
/// 3. Emits both the 6-digit pair code and a full offline/LAN ticket via `events`.
/// 4. Streams only the chunks the receiver is missing using a 256 KiB buffer.
pub async fn run_sender(
    config: SenderConfig,
    events: mpsc::UnboundedSender<TransferEvent>,
    mut cancel: watch::Receiver<bool>,
) -> Result<()> {
    let _ = events.send(TransferEvent::Initializing);

    let metadata = build_file_metadata(&config.file_path, config.chunk_size).await?;

    let pair_code = PairCode::generate();
    let bucket = current_pair_bucket();
    let (secret_key, auth_token) = derive_pair_credentials(&pair_code, bucket);

    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .transport_config(build_transport_config())
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .context("failed to bind iroh P2P endpoint")?;

    // Wait for home relay + NAT + Pkarr DNS publication so cross-network peers
    // can immediately resolve the 6-digit pair code or ticket.
    let _ = tokio::time::timeout(Duration::from_secs(8), endpoint.online()).await;

    let ticket = TransferTicket {
        addr: endpoint.addr(),
        auth_token,
    }
    .encode()?;

    let _ = events.send(TransferEvent::Ready {
        pair_code: pair_code.formatted(),
        ticket,
        metadata: metadata.clone(),
    });

    // Accept an incoming peer connection, supporting clean Ctrl+C cancellation.
    let conn = loop {
        let incoming = tokio::select! {
            inc = endpoint.accept() => {
                match inc {
                    Some(incoming) => incoming,
                    None => bail!("iroh endpoint closed unexpectedly before a peer connected"),
                }
            }
            res = cancel.changed() => {
                if res.is_ok() && *cancel.borrow() {
                    let _ = events.send(TransferEvent::Cancelled {
                        chunks_completed: 0,
                        total_chunks: metadata.total_chunks,
                    });
                    endpoint.close().await;
                    return Ok(());
                }
                continue;
            }
        };

        let connecting = match incoming.await {
            Ok(conn) => conn,
            Err(_) => continue,
        };
        break connecting;
    };

    let peer_id = conn.remote_id().to_string();
    let _ = events.send(TransferEvent::Connected { peer_id });

    let (mut send_stream, mut recv_stream) = conn
        .accept_bi()
        .await
        .context("failed to accept bidirectional control stream from receiver")?;

    // Handshake: verify protocol version and session auth token.
    let hello: ClientHello = read_frame(&mut recv_stream)
        .await
        .context("failed to read receiver handshake")?;

    if hello.version != PROTOCOL_VERSION {
        let msg = format!(
            "protocol version mismatch: sender v{}, receiver v{}",
            PROTOCOL_VERSION, hello.version
        );
        let _ = write_frame(&mut send_stream, &ServerHello::Err(msg.clone())).await;
        let _ = send_stream.finish();
        endpoint.close().await;
        bail!("{msg}");
    }

    if !constant_time_eq_16(&hello.auth_token, &auth_token) {
        let _ = write_frame(
            &mut send_stream,
            &ServerHello::Err("authentication failed: invalid ticket token".to_string()),
        )
        .await;
        let _ = send_stream.finish();
        endpoint.close().await;
        bail!("rejected peer with invalid ticket authentication token");
    }

    write_frame(&mut send_stream, &ServerHello::Ok(metadata.clone())).await?;

    let mut file = File::open(&config.file_path)
        .await
        .with_context(|| format!("failed to open source file {:?}", config.file_path))?;
    let mut buf = vec![0u8; IO_BUFFER_SIZE];
    let mut limiter = config
        .rate_limit_bytes_per_sec
        .and_then(RateLimiter::new);

    let start_time = Instant::now();
    let mut session_bytes = 0u64;
    let mut chunks_completed = 0u64;

    // Serve receiver requests until completion or cancellation.
    loop {
        let req: ClientRequest = tokio::select! {
            frame = read_frame(&mut recv_stream) => {
                frame.context("connection lost while waiting for receiver request")?
            }
            res = cancel.changed() => {
                if res.is_ok() && *cancel.borrow() {
                    let _ = events.send(TransferEvent::Cancelled {
                        chunks_completed,
                        total_chunks: metadata.total_chunks,
                    });
                    endpoint.close().await;
                    return Ok(());
                }
                continue;
            }
        };

        match req {
            ClientRequest::RequestMissing { bitmap } => {
                bitmap.validate()?;
                let already_done = bitmap.completed_count();
                let already_bytes = bitmap.completed_bytes(&metadata);
                chunks_completed = already_done;
                let mut total_bytes_acknowledged = already_bytes;

                if already_done > 0 {
                    let _ = events.send(TransferEvent::Resuming {
                        metadata: metadata.clone(),
                        completed_chunks: already_done,
                        completed_bytes: already_bytes,
                    });
                } else {
                    let _ = events.send(TransferEvent::Starting {
                        metadata: metadata.clone(),
                    });
                }

                for chunk_idx in bitmap.missing_chunks() {
                    if *cancel.borrow() {
                        let _ = events.send(TransferEvent::Cancelled {
                            chunks_completed,
                            total_chunks: metadata.total_chunks,
                        });
                        endpoint.close().await;
                        return Ok(());
                    }

                    let events_cb = events.clone();
                    let file_size = metadata.file_size;
                    let total_chunks = metadata.total_chunks;
                    let mut live_bytes = total_bytes_acknowledged;

                    let sent = match send_chunk(
                        &mut file,
                        &mut send_stream,
                        &metadata,
                        chunk_idx,
                        &mut buf,
                        &mut limiter,
                        &mut cancel,
                        |delta| {
                            live_bytes = (live_bytes + delta).min(file_size);
                            let _ = events_cb.send(TransferEvent::Progress {
                                bytes_transferred: live_bytes,
                                total_bytes: file_size,
                                chunks_completed: chunks_completed.min(total_chunks),
                                total_chunks,
                            });
                        },
                    )
                    .await
                    {
                        Ok(n) => n,
                        Err(_) if *cancel.borrow() => {
                            let _ = events.send(TransferEvent::Cancelled {
                                chunks_completed,
                                total_chunks: metadata.total_chunks,
                            });
                            endpoint.close().await;
                            return Ok(());
                        }
                        Err(e) => return Err(e),
                    };

                    session_bytes += u64::from(sent);
                    total_bytes_acknowledged += u64::from(sent);
                    chunks_completed += 1;

                    let _ = events.send(TransferEvent::Progress {
                        bytes_transferred: total_bytes_acknowledged.min(metadata.file_size),
                        total_bytes: metadata.file_size,
                        chunks_completed: chunks_completed.min(metadata.total_chunks),
                        total_chunks: metadata.total_chunks,
                    });
                }
            }
            ClientRequest::RequestChunk { index } => {
                let sent = send_chunk(
                    &mut file,
                    &mut send_stream,
                    &metadata,
                    index,
                    &mut buf,
                    &mut limiter,
                    &mut cancel,
                    |_| {},
                )
                .await?;
                session_bytes += u64::from(sent);
            }
            ClientRequest::Complete => {
                let _ = send_stream.finish();
                let _ = events.send(TransferEvent::Completed {
                    output_path: None,
                    total_bytes: metadata.file_size,
                    transferred_this_session: session_bytes,
                    elapsed: start_time.elapsed(),
                });
                break;
            }
        }
    }

    endpoint.close().await;
    Ok(())
}
