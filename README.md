# Chunq

Ultra-lightweight, high-speed, resumable peer-to-peer (P2P) file transfer app (**Desktop GUI + CLI**) written in Rust. Built on **`iroh`** (QUIC) and **`BLAKE3`** to transfer files of **unlimited size** with **< 30 MB RAM**.

## Features

- **Native Desktop GUI + CLI:** Double-click `chunq.exe` to open the modern dark-mode desktop UI (drag-and-drop, custom logo/icon, 1-click copy, smooth live speed/ETA, pause & resume). Pass arguments (`chunq send` / `chunq receive`) to use the CLI.
- **6-Digit Pair Codes:** Share a short 6-digit code like `482-917` to pair globally over P2P with zero setup or accounts (plus full offline/LAN `chunq-...` ticket fallback).
- **Zero-Config P2P (QUIC):** Powered by `iroh` with automatic NAT traversal (UDP hole punching), relay fallback, and built-in end-to-end TLS encryption.
- **Unlimited File Size & Low Memory:** Single-pass streaming I/O using a fixed 64 KiB buffer (`tokio::fs`)—files of any size transfer with constant < 30 MB RAM.
- **BLAKE3 Verified & Resumable:** Every 4 MiB chunk is verified on the fly with `blake3`. Progress is persisted atomically in `.chunq.part` + `.chunq.meta` so interrupted transfers resume seamlessly.
- **Bandwidth Throttling:** Optional speed cap (`--limit <MB/s>` or GUI toggle).

## Usage

### Desktop GUI (Easiest)
Double-click **`chunq.exe`** (Windows) or run **`./chunq`** (Linux/macOS):
1. **Send:** Drop any file onto the window → click **Generate 6-Digit Code & Send** → share the 6-digit code (e.g. `482-917`).
2. **Receive:** Open **Receive File** → type the 6-digit code (or paste a full ticket) → click **Connect & Download**.

### CLI Mode
```bash
# Send a file
chunq send /path/to/file.iso --limit 50

# Receive with the 6-digit code (or full ticket)
chunq receive 482-917 --output ./downloads --limit 50
```

## Build

```bash
# Native release build
cargo build --release

# Cross-compile Windows .exe from Linux
rustup target add x86_64-pc-windows-gnu
cargo build --release --target x86_64-pc-windows-gnu
```
