#![cfg_attr(
    all(target_os = "windows", not(debug_assertions)),
    windows_subsystem = "windows"
)]

mod cli;
mod gui;

use anyhow::Result;
use chunq::receiver::{run_receiver, ReceiverConfig};
use chunq::sender::{run_sender, SenderConfig};
use chunq::transfer::mbps_to_bytes_per_sec;
use clap::Parser;
use cli::{print_banner, render_events, Cli, Command};
use console::style;
use tokio::sync::{mpsc, watch};

fn main() {
    // Clean up any leftover `.old` binary from a previous Windows self-update.
    chunq::updater::cleanup_old_binary();

    // Double-clicking chunq.exe (no arguments) opens the 100% pure Rust GPU Desktop UI.
    if std::env::args_os().len() <= 1 {
        if let Err(err) = gui::run_gui() {
            eprintln!("\n  {} {:#}\n", style("ERROR").red().bold(), err);
            std::process::exit(1);
        }
        return;
    }

    // Running with arguments (`chunq send ...` / `chunq receive ...`) runs CLI mode.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    if let Err(err) = rt.block_on(run_cli()) {
        eprintln!("\n  {} {:#}\n", style("ERROR").red().bold(), err);
        std::process::exit(1);
    }
}

async fn run_cli() -> Result<()> {
    let args = Cli::parse();

    let (cancel_tx, cancel_rx) = watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = cancel_tx.send(true);
        }
    });

    let (event_tx, event_rx) = mpsc::unbounded_channel();

    match args.command {
        Command::Send {
            path,
            limit,
            chunk_size_mb,
        } => {
            let rate_limit = match limit {
                Some(mbps) => Some(mbps_to_bytes_per_sec(mbps)?),
                None => None,
            };
            let chunk_size = chunk_size_mb
                .max(1)
                .checked_mul(1024 * 1024)
                .ok_or_else(|| anyhow::anyhow!("chunk size is too large"))?;

            print_banner("Sender", limit);

            let ui_task = tokio::spawn(render_events(event_rx, true));
            let config = SenderConfig {
                file_path: path,
                chunk_size,
                rate_limit_bytes_per_sec: rate_limit,
            };
            let result = run_sender(config, event_tx, cancel_rx).await;
            let _ = ui_task.await;
            result?;
        }
        Command::Receive {
            ticket,
            output,
            limit,
        } => {
            let rate_limit = match limit {
                Some(mbps) => Some(mbps_to_bytes_per_sec(mbps)?),
                None => None,
            };

            print_banner("Receiver", limit);

            let ui_task = tokio::spawn(render_events(event_rx, false));
            let config = ReceiverConfig {
                ticket,
                output_dir: output,
                rate_limit_bytes_per_sec: rate_limit,
            };
            let result = run_receiver(config, event_tx, cancel_rx).await;
            let _ = ui_task.await;
            result?;
        }
    }

    Ok(())
}
