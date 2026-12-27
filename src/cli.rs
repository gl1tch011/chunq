use chunq::protocol::{FileMetadata, DEFAULT_CHUNK_SIZE};
use chunq::transfer::TransferEvent;
use clap::{Parser, Subcommand};
use console::{style, Term};
use indicatif::{HumanBytes, HumanDuration, ProgressBar, ProgressStyle};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;

/// Chunq — ultra-lightweight, resumable, BLAKE3-verified P2P file transfer over QUIC.
#[derive(Debug, Parser)]
#[command(
    name = "chunq",
    version,
    about = "Ultra-lightweight, high-speed, resumable P2P file transfer — unlimited file size",
    long_about = "Chunq transfers files of any size directly peer-to-peer over QUIC (iroh) with \
                  6-digit pair codes, automatic NAT traversal, end-to-end encryption, streaming \
                  64 KiB I/O (<30 MB RAM), per-chunk BLAKE3 verification, and automatic resume.",
    arg_required_else_help = true
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start a sender node, generate a shareable ticket, and stream the file to a receiver
    Send {
        /// Path to the file to send
        path: PathBuf,

        /// Optional upload speed cap in MB/s (MiB/s), e.g. --limit 25 or --limit 2.5
        #[arg(long, value_name = "MB/s")]
        limit: Option<f64>,

        /// Chunk size in MiB (default: 4 MiB)
        #[arg(long, default_value_t = DEFAULT_CHUNK_SIZE / (1024 * 1024), value_name = "MiB")]
        chunk_size_mb: u32,
    },

    /// Connect to a sender using a ticket and download (or resume) the file
    Receive {
        /// Shareable ticket printed by `chunq send`
        ticket: String,

        /// Destination directory for the downloaded file (defaults to current directory)
        #[arg(short, long, default_value = ".", value_name = "DIR")]
        output: PathBuf,

        /// Optional download speed cap in MB/s (MiB/s), e.g. --limit 25 or --limit 2.5
        #[arg(long, value_name = "MB/s")]
        limit: Option<f64>,
    },
}

/// Prints the branded Chunq CLI header.
pub fn print_banner(mode: &str, limit_mbps: Option<f64>) {
    let term = Term::stderr();
    let _ = term.write_line("");
    let badge = style(" CHUNQ ").black().on_cyan().bold();
    let mode_tag = style(mode.to_uppercase()).cyan().bold();
    let limit_info = match limit_mbps {
        Some(l) => format!("  {} {:.2} MB/s", style("Limit:").dim(), l),
        None => format!("  {} {}", style("Limit:").dim(), style("Unlimited").green()),
    };
    let _ = term.write_line(&format!(
        "  {badge}  {mode_tag}  {}  {limit_info}",
        style("P2P QUIC • BLAKE3 • Streaming I/O").dim()
    ));
    let _ = term.write_line(&format!(
        "  {}",
        style("──────────────────────────────────────────────────────────────").dim()
    ));
}

fn print_metadata_card(metadata: &FileMetadata) {
    let term = Term::stderr();
    let _ = term.write_line(&format!(
        "  {:<12} {}",
        style("File:").dim(),
        style(&metadata.file_name).white().bold()
    ));
    let _ = term.write_line(&format!(
        "  {:<12} {}  {}",
        style("Size:").dim(),
        style(HumanBytes(metadata.file_size)).white().bold(),
        style(format!(
            "({} chunks × {})",
            metadata.total_chunks,
            HumanBytes(u64::from(metadata.chunk_size))
        ))
        .dim()
    ));
}

fn make_spinner(message: impl Into<String>) -> ProgressBar {
    let pb = ProgressBar::new_spinner();
    pb.set_style(
        ProgressStyle::with_template("  {spinner:.cyan} {msg}")
            .unwrap()
            .tick_strings(&["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏", "✓"]),
    );
    pb.enable_steady_tick(Duration::from_millis(80));
    pb.set_message(message.into());
    pb
}

fn make_transfer_bar(total_bytes: u64, initial_bytes: u64, total_chunks: u64) -> ProgressBar {
    let pb = ProgressBar::new(total_bytes);
    pb.set_style(
        ProgressStyle::with_template(
            "  {spinner:.cyan} [{elapsed_precise}] [{bar:36.cyan/blue}] {percent:>3}%  \
             {bytes}/{total_bytes}  {binary_bytes_per_sec}  ETA {eta}\n  {msg}",
        )
        .unwrap()
        .progress_chars("█▓░"),
    );
    pb.enable_steady_tick(Duration::from_millis(120));
    pb.set_position(initial_bytes);
    pb.reset_eta();
    pb.set_message(format!(
        "{}",
        style(format!("Chunks: 0/{total_chunks} • BLAKE3 verified")).dim()
    ));
    pb
}

/// Consumes [`TransferEvent`]s from the core engine and renders the real-time CLI UI.
pub async fn render_events(mut rx: mpsc::UnboundedReceiver<TransferEvent>, is_sender: bool) {
    let term = Term::stderr();
    let mut active_bar: Option<ProgressBar> = None;

    while let Some(event) = rx.recv().await {
        match event {
            TransferEvent::Initializing => {
                active_bar = Some(make_spinner("Starting P2P endpoint & NAT discovery..."));
            }
            TransferEvent::Ready {
                pair_code,
                ticket,
                metadata,
            } => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                print_metadata_card(&metadata);
                let _ = term.write_line("");
                let _ = term.write_line(&format!(
                    "  {} Pair Code:  {}",
                    style("Ready!").green().bold(),
                    style(&pair_code).cyan().bold()
                ));
                let _ = term.write_line(&format!(
                    "  {}  {}",
                    style("Run on receiver:").dim(),
                    style(format!("chunq receive {pair_code}")).yellow().bold()
                ));
                let _ = term.write_line(&format!(
                    "  {}  {}",
                    style("Offline/LAN ticket:").dim(),
                    style(ticket).dim()
                ));
                let _ = term.write_line("");
                active_bar = Some(make_spinner(
                    "Waiting for receiver to connect... (Ctrl+C to cancel)",
                ));
            }
            TransferEvent::Connecting => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                active_bar = Some(make_spinner(
                    "Connecting to sender (NAT hole punching / relay)...",
                ));
            }
            TransferEvent::Connected { peer_id } => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                let short_id = if peer_id.len() > 16 {
                    format!("{}…{}", &peer_id[..8], &peer_id[peer_id.len() - 6..])
                } else {
                    peer_id
                };
                let _ = term.write_line(&format!(
                    "  {:<12} {} {}",
                    style("Peer:").dim(),
                    style("Connected").green().bold(),
                    style(format!("({short_id} • E2E Encrypted QUIC)")).dim()
                ));
            }
            TransferEvent::Resuming {
                metadata,
                completed_chunks,
                completed_bytes,
            } => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                if !is_sender {
                    print_metadata_card(&metadata);
                }
                let _ = term.write_line(&format!(
                    "  {:<12} {} ({} / {} chunks already verified)",
                    style("Resume:").dim(),
                    style("Continuing partial transfer").cyan().bold(),
                    completed_chunks,
                    metadata.total_chunks
                ));
                let _ = term.write_line("");
                active_bar = Some(make_transfer_bar(
                    metadata.file_size,
                    completed_bytes,
                    metadata.total_chunks,
                ));
            }
            TransferEvent::Starting { metadata } => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                if !is_sender {
                    print_metadata_card(&metadata);
                }
                let _ = term.write_line("");
                active_bar = Some(make_transfer_bar(
                    metadata.file_size,
                    0,
                    metadata.total_chunks,
                ));
            }
            TransferEvent::Progress {
                bytes_transferred,
                total_bytes: _,
                chunks_completed,
                total_chunks,
            } => {
                if let Some(pb) = &active_bar {
                    pb.set_position(bytes_transferred);
                    pb.set_message(format!(
                        "{}",
                        style(format!(
                            "Chunks: {chunks_completed}/{total_chunks} • BLAKE3 verified"
                        ))
                        .dim()
                    ));
                }
            }
            TransferEvent::ChunkRetry {
                chunk_index,
                attempt,
            } => {
                if let Some(pb) = &active_bar {
                    pb.println(format!(
                        "  {} Chunk #{chunk_index} failed BLAKE3 check — retrying (attempt {attempt})...",
                        style("WARN").yellow().bold()
                    ));
                }
            }
            TransferEvent::Completed {
                output_path,
                total_bytes,
                transferred_this_session,
                elapsed,
            } => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                let secs = elapsed.as_secs_f64().max(0.001);
                let avg_speed = (transferred_this_session as f64 / secs) as u64;
                let _ = term.write_line(&format!(
                    "  {} Transfer complete!",
                    style("✓").green().bold()
                ));
                let _ = term.write_line(&format!(
                    "  {:<12} {} in {} (avg {}/s)",
                    style("Summary:").dim(),
                    style(HumanBytes(total_bytes)).white().bold(),
                    style(HumanDuration(elapsed)).white(),
                    style(HumanBytes(avg_speed)).cyan().bold()
                ));
                if let Some(path) = output_path {
                    let _ = term.write_line(&format!(
                        "  {:<12} {}",
                        style("Saved to:").dim(),
                        style(path.display()).green().bold()
                    ));
                }
                let _ = term.write_line("");
            }
            TransferEvent::Cancelled {
                chunks_completed,
                total_chunks,
            } => {
                if let Some(pb) = active_bar.take() {
                    pb.finish_and_clear();
                }
                let _ = term.write_line("");
                if is_sender {
                    let _ = term.write_line(&format!(
                        "  {} Sender stopped cleanly ({chunks_completed}/{total_chunks} chunks sent).",
                        style("■").yellow().bold()
                    ));
                } else {
                    let _ = term.write_line(&format!(
                        "  {} Transfer paused ({chunks_completed}/{total_chunks} chunks verified & saved).",
                        style("■").yellow().bold()
                    ));
                    let _ = term.write_line(&format!(
                        "  {}",
                        style("Re-run `chunq receive <ticket>` later to resume from this exact point.")
                            .dim()
                    ));
                }
                let _ = term.write_line("");
            }
        }
    }

    if let Some(pb) = active_bar.take() {
        pb.finish_and_clear();
    }
}
