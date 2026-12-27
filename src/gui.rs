use anyhow::{Context, Result};
use chunq::protocol::{PairCode, DEFAULT_CHUNK_SIZE};
use chunq::receiver::{run_receiver, ReceiverConfig};
use chunq::sender::{run_sender, SenderConfig};
use chunq::transfer::{mbps_to_bytes_per_sec, TransferEvent};
use chunq::updater::{check_for_update, download_and_install, UpdateInfo, CURRENT_VERSION};
use eframe::egui::{
    self, Align, Color32, CornerRadius, FontId, Frame, Layout, Margin, Pos2, Rect, RichText,
    Sense, Stroke, StrokeKind, Vec2,
};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

const BUNDLE_SUFFIX: &str = ".chunq.tar";

// Bespoke Obsidian / Linear-inspired color palette
const BG_MAIN: Color32 = Color32::from_rgb(8, 12, 21);
const BG_SIDEBAR: Color32 = Color32::from_rgb(13, 19, 32);
const BG_CARD: Color32 = Color32::from_rgb(17, 25, 42);
const BG_CARD_ALT: Color32 = Color32::from_rgb(24, 34, 56);
const BG_INPUT: Color32 = Color32::from_rgb(11, 16, 28);
const BORDER_SUBTLE: Color32 = Color32::from_rgb(35, 48, 74);
const BORDER_GLOW: Color32 = Color32::from_rgb(20, 125, 155);
const ACCENT_CYAN: Color32 = Color32::from_rgb(6, 182, 212);
const ACCENT_CYAN_BRIGHT: Color32 = Color32::from_rgb(34, 211, 238);
const ACCENT_GREEN: Color32 = Color32::from_rgb(16, 185, 129);
const ACCENT_AMBER: Color32 = Color32::from_rgb(245, 158, 11);
const ACCENT_RED: Color32 = Color32::from_rgb(239, 68, 68);
const TEXT_PRIMARY: Color32 = Color32::from_rgb(241, 245, 249);
const TEXT_MUTED: Color32 = Color32::from_rgb(148, 163, 184);
const TEXT_DIM: Color32 = Color32::from_rgb(100, 116, 139);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveTab {
    Send,
    Receive,
    History,
    Updates,
}

#[derive(Debug, Clone)]
enum UpdateState {
    Idle,
    Checking,
    UpToDate,
    Available(UpdateInfo),
    Installing(String),
    Error(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpeedPreset {
    Unlimited,
    Mb10,
    Mb25,
    Mb50,
    Custom,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TransferStatus {
    Idle,
    Packing,
    Initializing,
    WaitingForPeer,
    Connecting,
    Transferring,
    Extracting,
    Completed,
    Cancelled,
    Error(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyKind {
    PairCode,
    Ticket,
}

#[derive(Debug, Clone)]
struct SelectedItem {
    name: String,
    path: PathBuf,
    size: u64,
    is_dir: bool,
}

#[derive(Debug, Clone)]
struct HistoryEntry {
    is_sent: bool,
    name: String,
    size: u64,
    avg_speed_bps: u64,
    elapsed: Duration,
    output_path: Option<PathBuf>,
}

enum EngineMessage {
    StatusOverride(TransferStatus),
    Event(TransferEvent),
    ExtractedPath(PathBuf),
    Finished(Result<(), String>),
}

struct ChunqApp {
    rt: tokio::runtime::Runtime,
    tab: ActiveTab,

    // Send state
    selected_items: Vec<SelectedItem>,
    generated_pair_code: Option<String>,
    generated_ticket: Option<String>,
    copied_feedback: Option<(CopyKind, Instant)>,

    // Receive state
    code_or_ticket_input: String,
    output_dir: PathBuf,
    saved_output_path: Option<PathBuf>,

    // Shared speed limit state
    speed_preset: SpeedPreset,
    custom_limit_text: String,

    // Active transfer live state
    status: TransferStatus,
    active_is_sender: bool,
    active_file_name: Option<String>,
    bytes_transferred: u64,
    total_bytes: u64,
    chunks_completed: u64,
    total_chunks: u64,
    resumed_from_chunks: Option<u64>,
    final_summary: Option<String>,

    // Smooth EMA speed & Steam-style sparkline history
    last_speed_sample: Option<(Instant, u64)>,
    smoothed_speed_bps: f64,
    speed_history: VecDeque<u64>,

    // Session history
    history: Vec<HistoryEntry>,

    // Auto-updater state
    update_state: UpdateState,
    github_token_input: String,
    update_rx: mpsc::UnboundedReceiver<UpdateState>,
    update_tx: mpsc::UnboundedSender<UpdateState>,

    // Engine channels
    msg_rx: Option<mpsc::UnboundedReceiver<EngineMessage>>,
    cancel_tx: Option<watch::Sender<bool>>,
}

impl ChunqApp {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        configure_visuals(&cc.egui_ctx);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to initialize tokio runtime");

        let default_output = dirs::download_dir()
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("."));

        let (update_tx, update_rx) = mpsc::unbounded_channel();

        // Silent background update check on startup
        let tx_boot = update_tx.clone();
        let ctx_boot = cc.egui_ctx.clone();
        rt.spawn(async move {
            if let Ok(Some(info)) = check_for_update(None).await {
                let _ = tx_boot.send(UpdateState::Available(info));
                ctx_boot.request_repaint();
            }
        });

        Self {
            rt,
            tab: ActiveTab::Send,
            selected_items: Vec::new(),
            generated_pair_code: None,
            generated_ticket: None,
            copied_feedback: None,
            code_or_ticket_input: String::new(),
            output_dir: default_output,
            saved_output_path: None,
            speed_preset: SpeedPreset::Unlimited,
            custom_limit_text: "100".to_string(),
            status: TransferStatus::Idle,
            active_is_sender: true,
            active_file_name: None,
            bytes_transferred: 0,
            total_bytes: 0,
            chunks_completed: 0,
            total_chunks: 0,
            resumed_from_chunks: None,
            final_summary: None,
            last_speed_sample: None,
            smoothed_speed_bps: 0.0,
            speed_history: VecDeque::with_capacity(60),
            history: Vec::new(),
            update_state: UpdateState::Idle,
            github_token_input: String::new(),
            update_rx,
            update_tx,
            msg_rx: None,
            cancel_tx: None,
        }
    }

    fn trigger_update_check(&mut self, ctx: &egui::Context) {
        self.update_state = UpdateState::Checking;
        let tx = self.update_tx.clone();
        let tok = if self.github_token_input.trim().is_empty() {
            None
        } else {
            Some(self.github_token_input.trim().to_string())
        };
        let repaint = ctx.clone();
        self.rt.spawn(async move {
            let state = match check_for_update(tok.as_deref()).await {
                Ok(Some(info)) => UpdateState::Available(info),
                Ok(None) => UpdateState::UpToDate,
                Err(e) => UpdateState::Error(format!("{e:#}")),
            };
            let _ = tx.send(state);
            repaint.request_repaint();
        });
    }

    fn trigger_update_install(&mut self, info: UpdateInfo, ctx: &egui::Context) {
        self.update_state = UpdateState::Installing(info.version.clone());
        let tx = self.update_tx.clone();
        let tok = if self.github_token_input.trim().is_empty() {
            None
        } else {
            Some(self.github_token_input.trim().to_string())
        };
        let repaint = ctx.clone();
        self.rt.spawn(async move {
            if let Err(e) = download_and_install(&info, tok.as_deref()).await {
                let _ = tx.send(UpdateState::Error(format!("{e:#}")));
                repaint.request_repaint();
            }
        });
    }

    fn is_busy(&self) -> bool {
        matches!(
            self.status,
            TransferStatus::Packing
                | TransferStatus::Initializing
                | TransferStatus::WaitingForPeer
                | TransferStatus::Connecting
                | TransferStatus::Transferring
                | TransferStatus::Extracting
        )
    }

    fn selected_total_size(&self) -> u64 {
        self.selected_items.iter().map(|i| i.size).sum()
    }

    fn parse_rate_limit(&self) -> Result<Option<u64>, String> {
        let mbps = match self.speed_preset {
            SpeedPreset::Unlimited => return Ok(None),
            SpeedPreset::Mb10 => 10.0,
            SpeedPreset::Mb25 => 25.0,
            SpeedPreset::Mb50 => 50.0,
            SpeedPreset::Custom => self
                .custom_limit_text
                .trim()
                .parse::<f64>()
                .map_err(|_| "Enter a valid positive number for speed limit (MB/s)".to_string())?,
        };
        mbps_to_bytes_per_sec(mbps)
            .map(Some)
            .map_err(|e| e.to_string())
    }

    fn reset_transfer_metrics(&mut self) {
        self.generated_pair_code = None;
        self.generated_ticket = None;
        self.copied_feedback = None;
        self.active_file_name = None;
        self.bytes_transferred = 0;
        self.total_bytes = 0;
        self.chunks_completed = 0;
        self.total_chunks = 0;
        self.resumed_from_chunks = None;
        self.final_summary = None;
        self.saved_output_path = None;
        self.last_speed_sample = None;
        self.smoothed_speed_bps = 0.0;
        self.speed_history.clear();
    }

    fn add_paths(&mut self, paths: Vec<PathBuf>) {
        for p in paths {
            if let Ok(meta) = std::fs::metadata(&p) {
                let is_dir = meta.is_dir();
                if !is_dir && !meta.is_file() {
                    continue;
                }
                let size = if is_dir {
                    compute_dir_size(&p)
                } else {
                    meta.len()
                };
                let name = p
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("item")
                    .to_string();
                self.selected_items.push(SelectedItem {
                    name,
                    path: p,
                    size,
                    is_dir,
                });
            }
        }
        if matches!(self.status, TransferStatus::Error(_)) {
            self.status = TransferStatus::Idle;
        }
    }

    fn start_send(&mut self, ctx: &egui::Context) {
        if self.selected_items.is_empty() {
            self.status = TransferStatus::Error("Select at least one file or folder.".to_string());
            return;
        }

        let rate_limit = match self.parse_rate_limit() {
            Ok(r) => r,
            Err(e) => {
                self.status = TransferStatus::Error(e);
                return;
            }
        };

        let items = self.selected_items.clone();
        self.reset_transfer_metrics();
        self.active_is_sender = true;
        self.status = if items.len() == 1 && !items[0].is_dir {
            TransferStatus::Initializing
        } else {
            TransferStatus::Packing
        };

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (msg_tx, msg_rx) = mpsc::unbounded_channel();
        self.cancel_tx = Some(cancel_tx);
        self.msg_rx = Some(msg_rx);

        let repaint_ctx = ctx.clone();
        self.rt.spawn(async move {
            // Single file -> direct zero-copy streaming; multi-file/folder -> streaming tar bundle.
            let (target_path, temp_bundle): (PathBuf, Option<PathBuf>) =
                if items.len() == 1 && !items[0].is_dir {
                    (items[0].path.clone(), None)
                } else {
                    let bundle_name = if items.len() == 1 {
                        format!("{}{BUNDLE_SUFFIX}", items[0].name)
                    } else {
                        format!("chunq-bundle-{}-items{BUNDLE_SUFFIX}", items.len())
                    };
                    let bundle_path = std::env::temp_dir().join(&bundle_name);
                    let bundle_clone = bundle_path.clone();
                    let items_clone = items.clone();
                    let pack_res = tokio::task::spawn_blocking(move || {
                        pack_items_to_tar(&items_clone, &bundle_clone)
                    })
                    .await;

                    match pack_res {
                        Ok(Ok(())) => (bundle_path.clone(), Some(bundle_path)),
                        Ok(Err(e)) => {
                            let _ = msg_tx.send(EngineMessage::Finished(Err(format!(
                                "Failed to bundle files: {e:#}"
                            ))));
                            repaint_ctx.request_repaint();
                            return;
                        }
                        Err(e) => {
                            let _ = msg_tx.send(EngineMessage::Finished(Err(format!(
                                "Bundling task panicked: {e}"
                            ))));
                            repaint_ctx.request_repaint();
                            return;
                        }
                    }
                };

            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
            let msg_tx_ev = msg_tx.clone();
            let repaint_ev = repaint_ctx.clone();
            let fwd = tokio::spawn(async move {
                while let Some(ev) = ev_rx.recv().await {
                    let wake = !matches!(ev, TransferEvent::Progress { .. });
                    let _ = msg_tx_ev.send(EngineMessage::Event(ev));
                    if wake {
                        repaint_ev.request_repaint();
                    }
                }
            });

            let cfg = SenderConfig {
                file_path: target_path,
                chunk_size: DEFAULT_CHUNK_SIZE,
                rate_limit_bytes_per_sec: rate_limit,
            };
            let res = run_sender(cfg, ev_tx, cancel_rx)
                .await
                .map_err(|e| format!("{e:#}"));
            let _ = fwd.await;

            if let Some(tmp) = temp_bundle {
                let _ = tokio::fs::remove_file(tmp).await;
            }

            let _ = msg_tx.send(EngineMessage::Finished(res));
            repaint_ctx.request_repaint();
        });
    }

    fn start_receive(&mut self, ctx: &egui::Context) {
        let input = self.code_or_ticket_input.trim().to_string();
        if input.is_empty() {
            self.status =
                TransferStatus::Error("Enter a 6-digit pair code or paste a ticket.".to_string());
            return;
        }

        let rate_limit = match self.parse_rate_limit() {
            Ok(r) => r,
            Err(e) => {
                self.status = TransferStatus::Error(e);
                return;
            }
        };

        self.reset_transfer_metrics();
        self.active_is_sender = false;
        self.status = TransferStatus::Initializing;

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (msg_tx, msg_rx) = mpsc::unbounded_channel();
        self.cancel_tx = Some(cancel_tx);
        self.msg_rx = Some(msg_rx);

        let output_dir = self.output_dir.clone();
        let repaint_ctx = ctx.clone();

        self.rt.spawn(async move {
            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
            let msg_tx_ev = msg_tx.clone();
            let repaint_ev = repaint_ctx.clone();
            let fwd = tokio::spawn(async move {
                while let Some(ev) = ev_rx.recv().await {
                    let wake = !matches!(ev, TransferEvent::Progress { .. });
                    let _ = msg_tx_ev.send(EngineMessage::Event(ev));
                    if wake {
                        repaint_ev.request_repaint();
                    }
                }
            });

            let cfg = ReceiverConfig {
                ticket: input,
                output_dir: output_dir.clone(),
                rate_limit_bytes_per_sec: rate_limit,
            };
            let res = run_receiver(cfg, ev_tx, cancel_rx).await;
            let _ = fwd.await;

            // Auto-extract multi-file/folder bundles (`.chunq.tar`)
            if let Ok(Some(saved_path)) = &res {
                let fname = saved_path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("");
                if let Some(stem) = fname.strip_suffix(BUNDLE_SUFFIX) {
                    let _ = msg_tx.send(EngineMessage::StatusOverride(TransferStatus::Extracting));
                    repaint_ctx.request_repaint();

                    let extract_dir = output_dir.join(stem);
                    let tar_path = saved_path.clone();
                    let extract_clone = extract_dir.clone();
                    let ext = tokio::task::spawn_blocking(move || {
                        extract_tar_safely(&tar_path, &extract_clone)
                    })
                    .await;

                    match ext {
                        Ok(Ok(())) => {
                            let _ = tokio::fs::remove_file(saved_path).await;
                            let _ = msg_tx.send(EngineMessage::ExtractedPath(extract_dir));
                            let _ = msg_tx.send(EngineMessage::StatusOverride(
                                TransferStatus::Completed,
                            ));
                        }
                        Ok(Err(e)) => {
                            let _ = msg_tx.send(EngineMessage::Finished(Err(format!(
                                "Bundle downloaded, but extraction failed: {e:#}"
                            ))));
                            repaint_ctx.request_repaint();
                            return;
                        }
                        Err(e) => {
                            let _ = msg_tx.send(EngineMessage::Finished(Err(format!(
                                "Extraction task failed: {e}"
                            ))));
                            repaint_ctx.request_repaint();
                            return;
                        }
                    }
                }
            }

            let final_res = res.map(|_| ()).map_err(|e| format!("{e:#}"));
            let _ = msg_tx.send(EngineMessage::Finished(final_res));
            repaint_ctx.request_repaint();
        });
    }

    fn cancel_active(&mut self) {
        if let Some(tx) = &self.cancel_tx {
            let _ = tx.send(true);
        }
    }

    fn poll_events(&mut self) {
        while let Ok(up) = self.update_rx.try_recv() {
            self.update_state = up;
        }

        let mut finished = false;
        let mut pending = Vec::new();
        if let Some(rx) = &mut self.msg_rx {
            while let Ok(msg) = rx.try_recv() {
                pending.push(msg);
            }
        }

        for msg in pending {
            match msg {
                EngineMessage::StatusOverride(st) => {
                    self.status = st;
                }
                EngineMessage::ExtractedPath(p) => {
                    self.saved_output_path = Some(p.clone());
                    if let Some(first) = self.history.first_mut() {
                        first.output_path = Some(p);
                    }
                }
                EngineMessage::Event(ev) => self.handle_event(ev),
                EngineMessage::Finished(res) => {
                    finished = true;
                    if let Err(err) = res {
                        if !matches!(self.status, TransferStatus::Cancelled) {
                            self.status = TransferStatus::Error(err);
                        }
                    }
                }
            }
        }

        if finished {
            self.msg_rx = None;
            self.cancel_tx = None;
        }
    }

    fn handle_event(&mut self, ev: TransferEvent) {
        match ev {
            TransferEvent::Initializing => {
                self.status = TransferStatus::Initializing;
            }
            TransferEvent::Ready {
                pair_code,
                ticket,
                metadata,
            } => {
                self.generated_pair_code = Some(pair_code);
                self.generated_ticket = Some(ticket);
                self.active_file_name = Some(metadata.file_name);
                self.total_bytes = metadata.file_size;
                self.total_chunks = metadata.total_chunks;
                self.status = TransferStatus::WaitingForPeer;
            }
            TransferEvent::Connecting => {
                self.status = TransferStatus::Connecting;
            }
            TransferEvent::Connected { .. } => {}
            TransferEvent::Resuming {
                metadata,
                completed_chunks,
                completed_bytes,
            } => {
                self.active_file_name = Some(metadata.file_name);
                self.total_bytes = metadata.file_size;
                self.total_chunks = metadata.total_chunks;
                self.chunks_completed = completed_chunks;
                self.bytes_transferred = completed_bytes;
                self.resumed_from_chunks = Some(completed_chunks);
                self.last_speed_sample = Some((Instant::now(), completed_bytes));
                self.smoothed_speed_bps = 0.0;
                self.speed_history.clear();
                self.status = TransferStatus::Transferring;
            }
            TransferEvent::Starting { metadata } => {
                self.active_file_name = Some(metadata.file_name);
                self.total_bytes = metadata.file_size;
                self.total_chunks = metadata.total_chunks;
                self.chunks_completed = 0;
                self.bytes_transferred = 0;
                self.last_speed_sample = Some((Instant::now(), 0));
                self.smoothed_speed_bps = 0.0;
                self.speed_history.clear();
                self.status = TransferStatus::Transferring;
            }
            TransferEvent::Progress {
                bytes_transferred,
                total_bytes,
                chunks_completed,
                total_chunks,
            } => {
                let now = Instant::now();
                if let Some((prev_t, prev_b)) = self.last_speed_sample {
                    let dt = now.duration_since(prev_t).as_secs_f64();
                    if dt >= 0.16 {
                        let delta_b = bytes_transferred.saturating_sub(prev_b) as f64;
                        let instant_bps = delta_b / dt;
                        self.smoothed_speed_bps = if self.smoothed_speed_bps <= 1.0 {
                            instant_bps
                        } else {
                            self.smoothed_speed_bps * 0.70 + instant_bps * 0.30
                        };
                        self.last_speed_sample = Some((now, bytes_transferred));
                        if self.speed_history.len() >= 48 {
                            self.speed_history.pop_front();
                        }
                        self.speed_history.push_back(self.smoothed_speed_bps as u64);
                    }
                } else {
                    self.last_speed_sample = Some((now, bytes_transferred));
                }

                self.bytes_transferred = bytes_transferred;
                self.total_bytes = total_bytes;
                self.chunks_completed = chunks_completed;
                self.total_chunks = total_chunks;
                self.status = TransferStatus::Transferring;
            }
            TransferEvent::ChunkRetry { .. } => {}
            TransferEvent::Completed {
                output_path,
                total_bytes,
                transferred_this_session,
                elapsed,
            } => {
                self.bytes_transferred = total_bytes;
                self.total_bytes = total_bytes;
                self.chunks_completed = self.total_chunks;
                self.saved_output_path = output_path.clone();
                let secs = elapsed.as_secs_f64().max(0.001);
                let avg = (transferred_this_session as f64 / secs) as u64;
                self.smoothed_speed_bps = avg as f64;
                if self.speed_history.len() >= 48 {
                    self.speed_history.pop_front();
                }
                self.speed_history.push_back(avg);

                self.final_summary = Some(format!(
                    "{} in {}  •  Avg {}/s  •  BLAKE3 verified",
                    format_bytes(total_bytes),
                    format_duration(elapsed),
                    format_bytes(avg)
                ));

                let raw_name = self
                    .active_file_name
                    .clone()
                    .unwrap_or_else(|| "Transfer".to_string());
                let clean_name = raw_name
                    .strip_suffix(BUNDLE_SUFFIX)
                    .unwrap_or(&raw_name)
                    .to_string();

                self.history.insert(
                    0,
                    HistoryEntry {
                        is_sent: self.active_is_sender,
                        name: clean_name,
                        size: total_bytes,
                        avg_speed_bps: avg,
                        elapsed,
                        output_path,
                    },
                );
                self.history.truncate(25);
                self.status = TransferStatus::Completed;
            }
            TransferEvent::Cancelled {
                chunks_completed,
                total_chunks,
            } => {
                self.chunks_completed = chunks_completed;
                self.total_chunks = total_chunks;
                self.status = TransferStatus::Cancelled;
            }
        }
    }

    fn current_speed_and_eta(&self) -> (u64, Option<Duration>) {
        let speed = self.smoothed_speed_bps.max(0.0) as u64;
        let remaining = self.total_bytes.saturating_sub(self.bytes_transferred);
        let eta = if speed > 0 {
            Some(Duration::from_secs_f64(remaining as f64 / speed as f64))
        } else {
            None
        };
        (speed, eta)
    }

    fn is_copied_recently(&self, kind: CopyKind) -> bool {
        matches!(
            self.copied_feedback,
            Some((k, t)) if k == kind && t.elapsed() < Duration::from_secs(2)
        )
    }

    fn render_sidebar(&mut self, ui: &mut egui::Ui) {
        ui.vertical(|ui| {
            // Brand header
            ui.horizontal(|ui| {
                draw_chunq_logo(ui, 40.0);
                ui.add_space(8.0);
                ui.vertical(|ui| {
                    ui.label(
                        RichText::new("CHUNQ")
                            .color(TEXT_PRIMARY)
                            .font(FontId::proportional(19.0))
                            .strong(),
                    );
                    Frame::new()
                        .fill(Color32::from_rgba_unmultiplied(16, 185, 129, 28))
                        .stroke(Stroke::new(
                            1.0_f32,
                            Color32::from_rgba_unmultiplied(16, 185, 129, 90),
                        ))
                        .corner_radius(CornerRadius::same(99))
                        .inner_margin(Margin::symmetric(7, 1))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new("UNLIMITED")
                                    .color(ACCENT_GREEN)
                                    .size(9.5)
                                    .strong(),
                            );
                        });
                });
            });

            ui.add_space(24.0);

            let busy = self.is_busy();
            if sidebar_nav_item(ui, "Send", NavIcon::Send, self.tab == ActiveTab::Send, !busy, None) {
                self.tab = ActiveTab::Send;
            }
            ui.add_space(6.0);
            if sidebar_nav_item(
                ui,
                "Receive",
                NavIcon::Receive,
                self.tab == ActiveTab::Receive,
                !busy,
                None,
            ) {
                self.tab = ActiveTab::Receive;
            }
            ui.add_space(6.0);
            let hist_count = if self.history.is_empty() {
                None
            } else {
                Some(self.history.len())
            };
            if sidebar_nav_item(
                ui,
                "History",
                NavIcon::History,
                self.tab == ActiveTab::History,
                true,
                hist_count,
            ) {
                self.tab = ActiveTab::History;
            }
            ui.add_space(6.0);
            let update_badge = if matches!(self.update_state, UpdateState::Available(_)) {
                Some(1)
            } else {
                None
            };
            if sidebar_nav_item(
                ui,
                "Updates",
                NavIcon::Updates,
                self.tab == ActiveTab::Updates,
                true,
                update_badge,
            ) {
                self.tab = ActiveTab::Updates;
            }

            // Bottom security & engine badge
            ui.with_layout(Layout::bottom_up(Align::LEFT), |ui| {
                Frame::new()
                    .fill(BG_INPUT)
                    .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                    .corner_radius(CornerRadius::same(11))
                    .inner_margin(Margin::same(12))
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.horizontal(|ui| {
                            let (dot_rect, _) =
                                ui.allocate_exact_size(Vec2::splat(8.0), Sense::hover());
                            ui.painter().circle_filled(dot_rect.center(), 4.0, ACCENT_GREEN);
                            ui.label(
                                RichText::new("QUIC E2E Encrypted")
                                    .color(TEXT_PRIMARY)
                                    .size(11.5)
                                    .strong(),
                            );
                        });
                        ui.add_space(3.0);
                        ui.label(
                            RichText::new(format!(
                                "BLAKE3 • 256 KiB Stream\nv{CURRENT_VERSION} • 100% Pure Rust"
                            ))
                            .color(TEXT_DIM)
                            .size(10.5),
                        );
                    });
            });
        });
    }

    fn render_speed_presets(&mut self, ui: &mut egui::Ui, busy: bool) {
        Frame::new()
            .fill(BG_INPUT)
            .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
            .corner_radius(CornerRadius::same(10))
            .inner_margin(Margin::symmetric(12, 8))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("SPEED LIMIT")
                            .color(TEXT_DIM)
                            .size(10.5)
                            .strong(),
                    );
                    ui.add_space(6.0);
                    ui.add_enabled_ui(!busy, |ui| {
                        let presets = [
                            (SpeedPreset::Unlimited, "Unlimited"),
                            (SpeedPreset::Mb10, "10 MB/s"),
                            (SpeedPreset::Mb25, "25 MB/s"),
                            (SpeedPreset::Mb50, "50 MB/s"),
                            (SpeedPreset::Custom, "Custom"),
                        ];
                        for (preset, label) in presets {
                            let active = self.speed_preset == preset;
                            let btn = egui::Button::new(
                                RichText::new(label)
                                    .size(11.5)
                                    .strong()
                                    .color(if active { BG_MAIN } else { TEXT_MUTED }),
                            )
                            .fill(if active { ACCENT_CYAN } else { BG_CARD })
                            .stroke(Stroke::new(
                                1.0_f32,
                                if active { ACCENT_CYAN } else { BORDER_SUBTLE },
                            ))
                            .corner_radius(CornerRadius::same(6));
                            if ui.add(btn).clicked() {
                                self.speed_preset = preset;
                            }
                        }

                        if self.speed_preset == SpeedPreset::Custom {
                            ui.add(
                                egui::TextEdit::singleline(&mut self.custom_limit_text)
                                    .desired_width(54.0)
                                    .hint_text("100"),
                            );
                            ui.label(RichText::new("MB/s").color(TEXT_DIM).size(11.5));
                        }
                    });
                });
            });
    }

    fn render_send_view(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let busy = self.is_busy();
        let hovering = ctx.input(|i| !i.raw.hovered_files.is_empty());

        ui.label(
            RichText::new("Send Files or Folders")
                .color(TEXT_PRIMARY)
                .size(21.0)
                .strong(),
        );
        ui.label(
            RichText::new("No file size limit • Drop files/folders directly or browse below")
                .color(TEXT_MUTED)
                .size(12.5),
        );
        ui.add_space(14.0);

        // Main card
        card_frame(if hovering { ACCENT_CYAN_BRIGHT } else { BORDER_SUBTLE }).show(ui, |ui| {
            ui.set_width(ui.available_width());

            // Dropzone header
            Frame::new()
                .fill(if hovering {
                    Color32::from_rgba_unmultiplied(6, 182, 212, 26)
                } else {
                    BG_INPUT
                })
                .stroke(Stroke::new(
                    1.2_f32,
                    if hovering { ACCENT_CYAN_BRIGHT } else { BORDER_GLOW },
                ))
                .corner_radius(CornerRadius::same(12))
                .inner_margin(Margin::symmetric(16, 18))
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.vertical_centered(|ui| {
                        ui.label(
                            RichText::new(if hovering {
                                "Drop to add to transfer queue"
                            } else {
                                "Drag & Drop Files or Folders Here"
                            })
                            .color(if hovering {
                                ACCENT_CYAN_BRIGHT
                            } else {
                                TEXT_PRIMARY
                            })
                            .size(15.0)
                            .strong(),
                        );
                        ui.add_space(3.0);
                        ui.label(
                            RichText::new("Single files stream zero-copy • Folders auto-bundle & auto-extract")
                                .color(TEXT_DIM)
                                .size(11.5),
                        );
                        ui.add_space(12.0);
                        ui.horizontal(|ui| {
                            let w = ui.available_width();
                            let pad = ((w - 310.0) / 2.0).max(0.0);
                            ui.add_space(pad);

                            let add_files = egui::Button::new(
                                RichText::new("Select File(s)")
                                    .color(TEXT_PRIMARY)
                                    .size(13.0)
                                    .strong(),
                            )
                            .fill(BG_CARD_ALT)
                            .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                            .corner_radius(CornerRadius::same(8))
                            .min_size(Vec2::new(120.0, 34.0));
                            if ui.add_enabled(!busy, add_files).clicked() {
                                if let Some(files) = rfd::FileDialog::new().pick_files() {
                                    self.add_paths(files);
                                }
                            }

                            let add_folder = egui::Button::new(
                                RichText::new("Select Folder")
                                    .color(TEXT_PRIMARY)
                                    .size(13.0)
                                    .strong(),
                            )
                            .fill(BG_CARD_ALT)
                            .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                            .corner_radius(CornerRadius::same(8))
                            .min_size(Vec2::new(120.0, 34.0));
                            if ui.add_enabled(!busy, add_folder).clicked() {
                                if let Some(dir) = rfd::FileDialog::new().pick_folder() {
                                    self.add_paths(vec![dir]);
                                }
                            }

                            if !self.selected_items.is_empty() {
                                let clear_btn = egui::Button::new(
                                    RichText::new("Clear").color(ACCENT_RED).size(12.5).strong(),
                                )
                                .fill(Color32::from_rgba_unmultiplied(239, 68, 68, 22))
                                .stroke(Stroke::new(
                                    1.0_f32,
                                    Color32::from_rgba_unmultiplied(239, 68, 68, 80),
                                ))
                                .corner_radius(CornerRadius::same(8))
                                .min_size(Vec2::new(62.0, 34.0));
                                if ui.add_enabled(!busy, clear_btn).clicked() {
                                    self.selected_items.clear();
                                }
                            }
                        });
                    });
                });

            // Selected items list
            if !self.selected_items.is_empty() {
                ui.add_space(10.0);
                let mut remove_idx = None;
                egui::ScrollArea::vertical()
                    .id_salt("send_items_scroll")
                    .max_height(130.0)
                    .show(ui, |ui| {
                        for (idx, item) in self.selected_items.iter().enumerate() {
                            Frame::new()
                                .fill(BG_INPUT)
                                .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                                .corner_radius(CornerRadius::same(8))
                                .inner_margin(Margin::symmetric(10, 7))
                                .show(ui, |ui| {
                                    ui.set_width(ui.available_width());
                                    ui.horizontal(|ui| {
                                        let tag = if item.is_dir { "DIR" } else { "FILE" };
                                        let tag_col = if item.is_dir {
                                            ACCENT_AMBER
                                        } else {
                                            ACCENT_CYAN_BRIGHT
                                        };
                                        ui.label(
                                            RichText::new(tag)
                                                .color(tag_col)
                                                .size(10.0)
                                                .strong(),
                                        );
                                        ui.label(
                                            RichText::new(&item.name)
                                                .color(TEXT_PRIMARY)
                                                .size(13.0)
                                                .strong(),
                                        );
                                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                            if !busy
                                                && ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("x")
                                                                .color(TEXT_DIM)
                                                                .size(12.0),
                                                        )
                                                        .frame(false),
                                                    )
                                                    .clicked()
                                            {
                                                remove_idx = Some(idx);
                                            }
                                            ui.label(
                                                RichText::new(format_bytes(item.size))
                                                    .color(ACCENT_CYAN_BRIGHT)
                                                    .size(12.0)
                                                    .strong(),
                                            );
                                        });
                                    });
                                });
                            ui.add_space(4.0);
                        }
                    });
                if let Some(idx) = remove_idx {
                    self.selected_items.remove(idx);
                }

                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!(
                            "Queue: {} item(s)  •  Total {}",
                            self.selected_items.len(),
                            format_bytes(self.selected_total_size())
                        ))
                        .color(TEXT_MUTED)
                        .size(12.0),
                    );
                });
            }

            ui.add_space(12.0);
            self.render_speed_presets(ui, busy);
            ui.add_space(14.0);

            if !busy {
                let ready = !self.selected_items.is_empty();
                let btn = egui::Button::new(
                    RichText::new("Generate 6-Digit Code & Send")
                        .color(if ready { BG_MAIN } else { TEXT_DIM })
                        .size(15.0)
                        .strong(),
                )
                .fill(if ready { ACCENT_CYAN } else { BG_CARD_ALT })
                .corner_radius(CornerRadius::same(10))
                .min_size(Vec2::new(ui.available_width(), 44.0));
                if ui.add_enabled(ready, btn).clicked() {
                    self.start_send(ctx);
                }
            } else if self.active_is_sender {
                let stop_btn = egui::Button::new(
                    RichText::new("Stop / Cancel Transfer")
                        .color(TEXT_PRIMARY)
                        .size(14.5)
                        .strong(),
                )
                .fill(ACCENT_RED)
                .corner_radius(CornerRadius::same(10))
                .min_size(Vec2::new(ui.available_width(), 42.0));
                if ui.add(stop_btn).clicked() {
                    self.cancel_active();
                }
            }
        });

        // 6-Digit Pair Code Card
        if let Some(pair_code) = self.generated_pair_code.clone() {
            if self.active_is_sender
                && matches!(
                    self.status,
                    TransferStatus::WaitingForPeer | TransferStatus::Transferring
                )
            {
                ui.add_space(14.0);
                card_frame(ACCENT_CYAN).show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.vertical_centered(|ui| {
                        ui.label(
                            RichText::new("6-DIGIT PAIR CODE")
                                .color(ACCENT_CYAN_BRIGHT)
                                .size(11.5)
                                .strong(),
                        );
                        ui.add_space(10.0);
                        draw_six_digit_tiles(ui, &pair_code);
                        ui.add_space(12.0);

                        ui.horizontal(|ui| {
                            let w = ui.available_width();
                            let bw = ((w - 10.0) / 2.0).max(120.0);

                            let code_copied = self.is_copied_recently(CopyKind::PairCode);
                            let c_btn = egui::Button::new(
                                RichText::new(if code_copied {
                                    "Copied Code!"
                                } else {
                                    "Copy 6-Digit Code"
                                })
                                .color(BG_MAIN)
                                .size(13.0)
                                .strong(),
                            )
                            .fill(if code_copied {
                                ACCENT_GREEN
                            } else {
                                ACCENT_CYAN
                            })
                            .corner_radius(CornerRadius::same(8))
                            .min_size(Vec2::new(bw, 36.0));
                            if ui.add(c_btn).clicked() {
                                ctx.copy_text(pair_code.clone());
                                self.copied_feedback = Some((CopyKind::PairCode, Instant::now()));
                            }

                            if let Some(ticket) = self.generated_ticket.clone() {
                                let t_copied = self.is_copied_recently(CopyKind::Ticket);
                                let t_btn = egui::Button::new(
                                    RichText::new(if t_copied {
                                        "Copied Ticket!"
                                    } else {
                                        "Copy Offline Ticket (LAN)"
                                    })
                                    .color(if t_copied { BG_MAIN } else { TEXT_PRIMARY })
                                    .size(12.5)
                                    .strong(),
                                )
                                .fill(if t_copied {
                                    ACCENT_GREEN
                                } else {
                                    BG_CARD_ALT
                                })
                                .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                                .corner_radius(CornerRadius::same(8))
                                .min_size(Vec2::new(bw, 36.0));
                                if ui.add(t_btn).clicked() {
                                    ctx.copy_text(ticket);
                                    self.copied_feedback =
                                        Some((CopyKind::Ticket, Instant::now()));
                                }
                            }
                        });

                        ui.add_space(6.0);
                        ui.label(
                            RichText::new("Share these 6 digits with the receiver — valid for 15 minutes.")
                                .color(TEXT_DIM)
                                .size(11.5),
                        );
                    });
                });
            }
        }
    }

    fn render_receive_view(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let busy = self.is_busy();
        let trimmed = self.code_or_ticket_input.trim();
        let detected = if PairCode::parse(trimmed).is_some() {
            Some(("6-Digit Code Ready", ACCENT_GREEN))
        } else if trimmed.starts_with("chunq-") || trimmed.starts_with("CHUNQ-") {
            Some(("Offline Ticket Ready", ACCENT_CYAN_BRIGHT))
        } else {
            None
        };

        ui.label(
            RichText::new("Receive Files")
                .color(TEXT_PRIMARY)
                .size(21.0)
                .strong(),
        );
        ui.label(
            RichText::new("Enter the 6-digit pair code — resumes automatically if interrupted")
                .color(TEXT_MUTED)
                .size(12.5),
        );
        ui.add_space(14.0);

        card_frame(BORDER_SUBTLE).show(ui, |ui| {
            ui.set_width(ui.available_width());

            ui.horizontal(|ui| {
                ui.label(
                    RichText::new("PAIR CODE OR TICKET")
                        .color(TEXT_DIM)
                        .size(11.0)
                        .strong(),
                );
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if let Some((txt, col)) = detected {
                        ui.label(RichText::new(txt).color(col).size(11.5).strong());
                    }
                });
            });
            ui.add_space(8.0);

            // Live 6-digit tile mirror when typing digits
            let only_digits: String = self
                .code_or_ticket_input
                .chars()
                .filter(|c| c.is_ascii_digit())
                .take(6)
                .collect();
            if !self.code_or_ticket_input.trim().starts_with("chunq-")
                && !self.code_or_ticket_input.trim().starts_with("CHUNQ-")
            {
                draw_six_digit_tiles(ui, &only_digits);
                ui.add_space(10.0);
            }

            ui.horizontal(|ui| {
                let btns_w = 148.0;
                let inp_w = (ui.available_width() - btns_w).max(160.0);
                let te = egui::TextEdit::singleline(&mut self.code_or_ticket_input)
                    .font(FontId::monospace(18.0))
                    .hint_text("482-917 or chunq-...")
                    .desired_width(inp_w)
                    .margin(Margin::symmetric(12, 10));
                let resp = ui.add_enabled(!busy, te);
                if resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) && !busy {
                    self.start_receive(ctx);
                }

                let paste_btn = egui::Button::new(
                    RichText::new("Paste")
                        .color(ACCENT_CYAN_BRIGHT)
                        .size(12.5)
                        .strong(),
                )
                .fill(BG_CARD_ALT)
                .stroke(Stroke::new(1.0_f32, BORDER_GLOW))
                .corner_radius(CornerRadius::same(8))
                .min_size(Vec2::new(66.0, 40.0));
                if ui.add_enabled(!busy, paste_btn).clicked() {
                    if let Ok(mut cb) = arboard::Clipboard::new() {
                        if let Ok(text) = cb.get_text() {
                            self.code_or_ticket_input = text.trim().to_string();
                        }
                    }
                }

                let clear_btn = egui::Button::new(
                    RichText::new("Clear").color(TEXT_MUTED).size(12.5),
                )
                .fill(BG_CARD_ALT)
                .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                .corner_radius(CornerRadius::same(8))
                .min_size(Vec2::new(64.0, 40.0));
                if ui
                    .add_enabled(!busy && !self.code_or_ticket_input.is_empty(), clear_btn)
                    .clicked()
                {
                    self.code_or_ticket_input.clear();
                }
            });

            ui.add_space(14.0);

            // Output directory row
            Frame::new()
                .fill(BG_INPUT)
                .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                .corner_radius(CornerRadius::same(10))
                .inner_margin(Margin::symmetric(12, 10))
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.horizontal(|ui| {
                        ui.vertical(|ui| {
                            ui.label(
                                RichText::new("SAVE TO FOLDER")
                                    .color(TEXT_DIM)
                                    .size(10.5)
                                    .strong(),
                            );
                            ui.label(
                                RichText::new(self.output_dir.display().to_string())
                                    .color(TEXT_PRIMARY)
                                    .size(12.5),
                            );
                        });
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            let chg = egui::Button::new(
                                RichText::new("Change...")
                                    .color(TEXT_PRIMARY)
                                    .size(12.5)
                                    .strong(),
                            )
                            .fill(BG_CARD_ALT)
                            .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                            .corner_radius(CornerRadius::same(7))
                            .min_size(Vec2::new(82.0, 30.0));
                            if ui.add_enabled(!busy, chg).clicked() {
                                if let Some(dir) = rfd::FileDialog::new().pick_folder() {
                                    self.output_dir = dir;
                                }
                            }
                        });
                    });
                });

            ui.add_space(12.0);
            self.render_speed_presets(ui, busy);
            ui.add_space(14.0);

            if !busy {
                let can_go = !self.code_or_ticket_input.trim().is_empty();
                let btn = egui::Button::new(
                    RichText::new("Connect & Download (Auto-Resume)")
                        .color(if can_go { BG_MAIN } else { TEXT_DIM })
                        .size(15.0)
                        .strong(),
                )
                .fill(if can_go { ACCENT_GREEN } else { BG_CARD_ALT })
                .corner_radius(CornerRadius::same(10))
                .min_size(Vec2::new(ui.available_width(), 44.0));
                if ui.add_enabled(can_go, btn).clicked() {
                    self.start_receive(ctx);
                }
            } else if !self.active_is_sender {
                let pause_btn = egui::Button::new(
                    RichText::new("Pause & Save Progress")
                        .color(BG_MAIN)
                        .size(14.5)
                        .strong(),
                )
                .fill(ACCENT_AMBER)
                .corner_radius(CornerRadius::same(10))
                .min_size(Vec2::new(ui.available_width(), 42.0));
                if ui.add(pause_btn).clicked() {
                    self.cancel_active();
                }
            }
        });
    }

    fn render_history_view(&mut self, ui: &mut egui::Ui) {
        ui.label(
            RichText::new("Transfer History")
                .color(TEXT_PRIMARY)
                .size(21.0)
                .strong(),
        );
        ui.label(
            RichText::new("Completed transfers during this session")
                .color(TEXT_MUTED)
                .size(12.5),
        );
        ui.add_space(14.0);

        card_frame(BORDER_SUBTLE).show(ui, |ui| {
            ui.set_width(ui.available_width());
            if self.history.is_empty() {
                ui.vertical_centered(|ui| {
                    ui.add_space(28.0);
                    ui.label(
                        RichText::new("No completed transfers yet")
                            .color(TEXT_DIM)
                            .size(14.0),
                    );
                    ui.add_space(28.0);
                });
            } else {
                for entry in &self.history {
                    Frame::new()
                        .fill(BG_INPUT)
                        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                        .corner_radius(CornerRadius::same(10))
                        .inner_margin(Margin::symmetric(12, 10))
                        .show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.horizontal(|ui| {
                                let (badge, col) = if entry.is_sent {
                                    ("SENT", ACCENT_CYAN_BRIGHT)
                                } else {
                                    ("RECV", ACCENT_GREEN)
                                };
                                Frame::new()
                                    .fill(Color32::from_rgba_unmultiplied(
                                        col.r(),
                                        col.g(),
                                        col.b(),
                                        28,
                                    ))
                                    .corner_radius(CornerRadius::same(6))
                                    .inner_margin(Margin::symmetric(8, 4))
                                    .show(ui, |ui| {
                                        ui.label(RichText::new(badge).color(col).size(10.5).strong());
                                    });
                                ui.add_space(6.0);
                                ui.vertical(|ui| {
                                    ui.label(
                                        RichText::new(&entry.name)
                                            .color(TEXT_PRIMARY)
                                            .size(13.5)
                                            .strong(),
                                    );
                                    ui.label(
                                        RichText::new(format!(
                                            "{}  •  Avg {}/s  •  {}",
                                            format_bytes(entry.size),
                                            format_bytes(entry.avg_speed_bps),
                                            format_duration(entry.elapsed)
                                        ))
                                        .color(TEXT_MUTED)
                                        .size(11.5),
                                    );
                                });
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    if let Some(p) = &entry.output_path {
                                        let open_btn = egui::Button::new(
                                            RichText::new("Open Folder")
                                                .color(BG_MAIN)
                                                .size(11.5)
                                                .strong(),
                                        )
                                        .fill(ACCENT_GREEN)
                                        .corner_radius(CornerRadius::same(6));
                                        if ui.add(open_btn).clicked() {
                                            let target = if p.is_file() {
                                                p.parent().unwrap_or(p)
                                            } else {
                                                p
                                            };
                                            open_in_file_manager(target);
                                        }
                                    }
                                });
                            });
                        });
                    ui.add_space(8.0);
                }
            }
        });
    }

    fn render_live_dashboard(&mut self, ui: &mut egui::Ui) {
        if matches!(self.status, TransferStatus::Idle) {
            return;
        }

        ui.add_space(14.0);
        let (accent, title) = match &self.status {
            TransferStatus::Idle => return,
            TransferStatus::Packing => (ACCENT_CYAN_BRIGHT, "Bundling folder / files..."),
            TransferStatus::Initializing => (ACCENT_CYAN_BRIGHT, "Starting P2P node & NAT discovery..."),
            TransferStatus::WaitingForPeer => (ACCENT_CYAN_BRIGHT, "Waiting for receiver to enter code..."),
            TransferStatus::Connecting => (ACCENT_CYAN_BRIGHT, "Connecting via QUIC (hole punching / relay)..."),
            TransferStatus::Transferring => (ACCENT_CYAN_BRIGHT, "Transferring (E2E Encrypted)"),
            TransferStatus::Extracting => (ACCENT_CYAN_BRIGHT, "Extracting folder automatically..."),
            TransferStatus::Completed => (ACCENT_GREEN, "Transfer Complete"),
            TransferStatus::Cancelled => (ACCENT_AMBER, "Transfer Paused / Stopped"),
            TransferStatus::Error(_) => (ACCENT_RED, "Transfer Error"),
        };

        card_frame(accent).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                if self.is_busy() {
                    ui.spinner();
                }
                ui.label(RichText::new(title).color(accent).size(14.5).strong());

                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if !self.is_busy() {
                        let reset_btn = egui::Button::new(
                            RichText::new("New Transfer")
                                .color(TEXT_PRIMARY)
                                .size(12.0)
                                .strong(),
                        )
                        .fill(BG_CARD_ALT)
                        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                        .corner_radius(CornerRadius::same(7));
                        if ui.add(reset_btn).clicked() {
                            self.reset_transfer_metrics();
                            self.status = TransferStatus::Idle;
                        }
                    }

                    if matches!(self.status, TransferStatus::Completed) {
                        if let Some(saved) = self.saved_output_path.clone() {
                            let open_btn = egui::Button::new(
                                RichText::new("Open Folder")
                                    .color(BG_MAIN)
                                    .size(12.0)
                                    .strong(),
                            )
                            .fill(ACCENT_GREEN)
                            .corner_radius(CornerRadius::same(7));
                            if ui.add(open_btn).clicked() {
                                let target = if saved.is_file() {
                                    saved.parent().unwrap_or(&saved)
                                } else {
                                    &saved
                                };
                                open_in_file_manager(target);
                            }
                        }
                    }
                });
            });

            if let Some(name) = &self.active_file_name {
                let clean = name.strip_suffix(BUNDLE_SUFFIX).unwrap_or(name);
                ui.add_space(4.0);
                ui.label(RichText::new(clean).color(TEXT_MUTED).size(12.5));
            }

            if let Some(resumed) = self.resumed_from_chunks {
                ui.label(
                    RichText::new(format!(
                        "Auto-Resume: skipped {resumed}/{} already verified chunks",
                        self.total_chunks
                    ))
                    .color(ACCENT_GREEN)
                    .size(12.0),
                );
            }

            if matches!(
                self.status,
                TransferStatus::Transferring
                    | TransferStatus::Extracting
                    | TransferStatus::Completed
                    | TransferStatus::Cancelled
            ) && self.total_bytes > 0
            {
                ui.add_space(10.0);
                let frac = (self.bytes_transferred as f64 / self.total_bytes as f64)
                    .clamp(0.0, 1.0) as f32;
                draw_sleek_progress_bar(
                    ui,
                    frac,
                    matches!(self.status, TransferStatus::Completed),
                );

                ui.add_space(10.0);
                let (speed, eta) = self.current_speed_and_eta();
                let eta_str = eta
                    .map(format_duration)
                    .unwrap_or_else(|| "--".to_string());

                // 4-Column Stat Grid
                ui.columns(4, |cols| {
                    stat_card(&mut cols[0], "SPEED", &format!("{}/s", format_bytes(speed)), ACCENT_CYAN_BRIGHT);
                    stat_card(
                        &mut cols[1],
                        "TRANSFERRED",
                        &format!(
                            "{} / {}",
                            format_bytes(self.bytes_transferred),
                            format_bytes(self.total_bytes)
                        ),
                        TEXT_PRIMARY,
                    );
                    stat_card(&mut cols[2], "ETA", &eta_str, TEXT_PRIMARY);
                    stat_card(
                        &mut cols[3],
                        "BLAKE3 CHUNKS",
                        &format!("{} / {}", self.chunks_completed, self.total_chunks),
                        ACCENT_GREEN,
                    );
                });

                // Live GPU Speed Sparkline Chart
                if !self.speed_history.is_empty() {
                    ui.add_space(10.0);
                    draw_speed_graph(ui, &self.speed_history);
                }
            }

            if let Some(summary) = &self.final_summary {
                ui.add_space(8.0);
                ui.label(RichText::new(summary).color(ACCENT_GREEN).size(12.5).strong());
            }

            if matches!(self.status, TransferStatus::Cancelled) && !self.active_is_sender {
                ui.add_space(6.0);
                ui.label(
                    RichText::new(
                        "Partial file saved (.chunq.part). Re-enter the code anytime to resume.",
                    )
                    .color(TEXT_MUTED)
                    .size(11.5),
                );
            }

            if let TransferStatus::Error(err) = &self.status {
                ui.add_space(8.0);
                Frame::new()
                    .fill(Color32::from_rgba_unmultiplied(239, 68, 68, 25))
                    .stroke(Stroke::new(
                        1.0_f32,
                        Color32::from_rgba_unmultiplied(239, 68, 68, 90),
                    ))
                    .corner_radius(CornerRadius::same(8))
                    .inner_margin(Margin::same(10))
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.label(RichText::new(err).color(Color32::from_rgb(252, 165, 165)).size(12.5));
                    });
            }
        });
    }
    fn render_updates_view(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        ui.label(
            RichText::new("Auto-Updater")
                .color(TEXT_PRIMARY)
                .size(21.0)
                .strong(),
        );
        ui.label(
            RichText::new(format!(
                "Current version: v{CURRENT_VERSION}  •  Source: github.com/gl1tch011/chunq"
            ))
            .color(TEXT_MUTED)
            .size(12.5),
        );
        ui.add_space(14.0);

        card_frame(BORDER_SUBTLE).show(ui, |ui| {
            ui.set_width(ui.available_width());

            let is_busy_update = matches!(
                self.update_state,
                UpdateState::Checking | UpdateState::Installing(_)
            );

            match self.update_state.clone() {
                UpdateState::Idle => {
                    ui.label(
                        RichText::new("Click below to check GitHub Releases for a newer version.")
                            .color(TEXT_MUTED)
                            .size(13.0),
                    );
                }
                UpdateState::Checking => {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label(
                            RichText::new("Checking GitHub Releases...")
                                .color(ACCENT_CYAN_BRIGHT)
                                .size(13.5)
                                .strong(),
                        );
                    });
                }
                UpdateState::UpToDate => {
                    ui.label(
                        RichText::new(format!(
                            "You are on the latest version (v{CURRENT_VERSION})."
                        ))
                        .color(ACCENT_GREEN)
                        .size(13.5)
                        .strong(),
                    );
                }
                UpdateState::Available(info) => {
                    ui.label(
                        RichText::new(format!("New version available: v{}", info.version))
                            .color(ACCENT_GREEN)
                            .size(15.0)
                            .strong(),
                    );
                    ui.add_space(4.0);
                    ui.label(
                        RichText::new("Chunq will download the new binary, replace itself atomically, and restart.")
                            .color(TEXT_MUTED)
                            .size(12.0),
                    );
                    ui.add_space(10.0);
                    let install_btn = egui::Button::new(
                        RichText::new(format!("Download & Install v{}", info.version))
                            .color(BG_MAIN)
                            .size(14.5)
                            .strong(),
                    )
                    .fill(ACCENT_GREEN)
                    .corner_radius(CornerRadius::same(10))
                    .min_size(Vec2::new(ui.available_width(), 42.0));
                    if ui.add(install_btn).clicked() {
                        self.trigger_update_install(info, ctx);
                    }
                }
                UpdateState::Installing(ver) => {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label(
                            RichText::new(format!("Downloading & installing v{ver}..."))
                                .color(ACCENT_CYAN_BRIGHT)
                                .size(13.5)
                                .strong(),
                        );
                    });
                }
                UpdateState::Error(err) => {
                    Frame::new()
                        .fill(Color32::from_rgba_unmultiplied(239, 68, 68, 25))
                        .stroke(Stroke::new(
                            1.0_f32,
                            Color32::from_rgba_unmultiplied(239, 68, 68, 90),
                        ))
                        .corner_radius(CornerRadius::same(8))
                        .inner_margin(Margin::same(10))
                        .show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.label(
                                RichText::new(err)
                                    .color(Color32::from_rgb(252, 165, 165))
                                    .size(12.5),
                            );
                        });
                }
            }

            ui.add_space(14.0);
            ui.label(
                RichText::new("OPTIONAL GITHUB TOKEN (ONLY NEEDED WHILE REPO IS PRIVATE)")
                    .color(TEXT_DIM)
                    .size(10.5)
                    .strong(),
            );
            ui.add_space(4.0);
            ui.add_enabled(
                !is_busy_update,
                egui::TextEdit::singleline(&mut self.github_token_input)
                    .password(true)
                    .hint_text("ghp_... (or set CHUNQ_GITHUB_TOKEN env var)")
                    .desired_width(ui.available_width())
                    .margin(Margin::symmetric(10, 8)),
            );

            ui.add_space(12.0);
            let check_btn = egui::Button::new(
                RichText::new("Check for Updates")
                    .color(BG_MAIN)
                    .size(14.0)
                    .strong(),
            )
            .fill(ACCENT_CYAN)
            .corner_radius(CornerRadius::same(10))
            .min_size(Vec2::new(ui.available_width(), 40.0));
            if ui.add_enabled(!is_busy_update, check_btn).clicked() {
                self.trigger_update_check(ctx);
            }
        });
    }
}

impl eframe::App for ChunqApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_events();

        let copy_active = self
            .copied_feedback
            .map(|(_, t)| t.elapsed() < Duration::from_secs(2))
            .unwrap_or(false);
        if self.is_busy()
            || matches!(
                self.update_state,
                UpdateState::Checking | UpdateState::Installing(_)
            )
        {
            ctx.request_repaint_after(Duration::from_millis(45));
        } else if copy_active {
            ctx.request_repaint_after(Duration::from_millis(200));
        }

        // Native OS Drag & Drop (supports multiple files AND whole folders!)
        if !self.is_busy() {
            let dropped: Vec<PathBuf> = ctx.input(|i| {
                i.raw
                    .dropped_files
                    .iter()
                    .filter_map(|f| f.path.clone())
                    .collect()
            });
            if !dropped.is_empty() {
                self.tab = ActiveTab::Send;
                self.add_paths(dropped);
            }
        }

        egui::SidePanel::left("chunq_sidebar")
            .exact_width(210.0)
            .resizable(false)
            .frame(
                Frame::new()
                    .fill(BG_SIDEBAR)
                    .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                    .inner_margin(Margin::same(16)),
            )
            .show(ctx, |ui| {
                self.render_sidebar(ui);
            });

        egui::CentralPanel::default()
            .frame(Frame::new().fill(BG_MAIN).inner_margin(Margin::same(24)))
            .show(ctx, |ui| {
                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        // Top Update Available banner if a newer release is found
                        if let UpdateState::Available(info) = self.update_state.clone() {
                            if self.tab != ActiveTab::Updates {
                                Frame::new()
                                    .fill(Color32::from_rgba_unmultiplied(16, 185, 129, 28))
                                    .stroke(Stroke::new(1.0_f32, ACCENT_GREEN))
                                    .corner_radius(CornerRadius::same(10))
                                    .inner_margin(Margin::symmetric(14, 10))
                                    .show(ui, |ui| {
                                        ui.set_width(ui.available_width());
                                        ui.horizontal(|ui| {
                                            ui.label(
                                                RichText::new(format!(
                                                    "Update available: Chunq v{}",
                                                    info.version
                                                ))
                                                .color(ACCENT_GREEN)
                                                .size(13.0)
                                                .strong(),
                                            );
                                            ui.with_layout(
                                                Layout::right_to_left(Align::Center),
                                                |ui| {
                                                    let btn = egui::Button::new(
                                                        RichText::new("Install & Restart")
                                                            .color(BG_MAIN)
                                                            .size(12.0)
                                                            .strong(),
                                                    )
                                                    .fill(ACCENT_GREEN)
                                                    .corner_radius(CornerRadius::same(6));
                                                    if ui.add(btn).clicked() {
                                                        self.trigger_update_install(info, ctx);
                                                    }
                                                },
                                            );
                                        });
                                    });
                                ui.add_space(12.0);
                            }
                        }

                        match self.tab {
                            ActiveTab::Send => self.render_send_view(ui, ctx),
                            ActiveTab::Receive => self.render_receive_view(ui, ctx),
                            ActiveTab::History => self.render_history_view(ui),
                            ActiveTab::Updates => self.render_updates_view(ui, ctx),
                        }
                        if matches!(self.tab, ActiveTab::Send | ActiveTab::Receive) {
                            self.render_live_dashboard(ui);
                        }
                    });
            });
    }
}

#[derive(Clone, Copy)]
enum NavIcon {
    Send,
    Receive,
    History,
    Updates,
}

fn sidebar_nav_item(
    ui: &mut egui::Ui,
    label: &str,
    icon: NavIcon,
    active: bool,
    enabled: bool,
    badge: Option<usize>,
) -> bool {
    let desired = Vec2::new(ui.available_width(), 40.0);
    let (rect, resp) = ui.allocate_exact_size(
        desired,
        if enabled { Sense::click() } else { Sense::hover() },
    );

    let bg = if active {
        ACCENT_CYAN
    } else if resp.hovered() && enabled {
        BG_CARD_ALT
    } else {
        Color32::TRANSPARENT
    };
    let fg = if active {
        BG_MAIN
    } else if enabled {
        TEXT_PRIMARY
    } else {
        TEXT_DIM
    };

    let p = ui.painter();
    p.rect_filled(rect, CornerRadius::same(10), bg);

    // Draw crisp vector icon
    let ic = Pos2::new(rect.left() + 20.0, rect.center().y);
    let st = Stroke::new(2.0_f32, fg);
    match icon {
        NavIcon::Send => {
            p.line_segment([Pos2::new(ic.x, ic.y + 6.0), Pos2::new(ic.x, ic.y - 6.0)], st);
            p.line_segment([Pos2::new(ic.x - 5.0, ic.y - 1.0), Pos2::new(ic.x, ic.y - 6.0)], st);
            p.line_segment([Pos2::new(ic.x + 5.0, ic.y - 1.0), Pos2::new(ic.x, ic.y - 6.0)], st);
        }
        NavIcon::Receive => {
            p.line_segment([Pos2::new(ic.x, ic.y - 6.0), Pos2::new(ic.x, ic.y + 6.0)], st);
            p.line_segment([Pos2::new(ic.x - 5.0, ic.y + 1.0), Pos2::new(ic.x, ic.y + 6.0)], st);
            p.line_segment([Pos2::new(ic.x + 5.0, ic.y + 1.0), Pos2::new(ic.x, ic.y + 6.0)], st);
        }
        NavIcon::History => {
            p.circle_stroke(ic, 6.5, st);
            p.line_segment([ic, Pos2::new(ic.x, ic.y - 3.8)], st);
            p.line_segment([ic, Pos2::new(ic.x + 3.2, ic.y + 1.5)], st);
        }
        NavIcon::Updates => {
            p.circle_stroke(ic, 6.2, st);
            p.line_segment([Pos2::new(ic.x, ic.y - 3.5), Pos2::new(ic.x, ic.y + 3.5)], st);
            p.line_segment([Pos2::new(ic.x - 3.0, ic.y + 0.5), Pos2::new(ic.x, ic.y + 3.5)], st);
            p.line_segment([Pos2::new(ic.x + 3.0, ic.y + 0.5), Pos2::new(ic.x, ic.y + 3.5)], st);
        }
    }

    p.text(
        Pos2::new(rect.left() + 38.0, rect.center().y),
        egui::Align2::LEFT_CENTER,
        label,
        FontId::proportional(14.0),
        fg,
    );

    if let Some(count) = badge {
        let badge_rect = Rect::from_center_size(
            Pos2::new(rect.right() - 18.0, rect.center().y),
            Vec2::new(24.0, 18.0),
        );
        p.rect_filled(
            badge_rect,
            CornerRadius::same(9),
            if active {
                Color32::from_rgba_unmultiplied(8, 12, 21, 60)
            } else {
                BG_CARD
            },
        );
        p.text(
            badge_rect.center(),
            egui::Align2::CENTER_CENTER,
            count.to_string(),
            FontId::proportional(11.0),
            fg,
        );
    }

    enabled && resp.clicked()
}

fn draw_six_digit_tiles(ui: &mut egui::Ui, raw: &str) {
    let digits: Vec<char> = raw.chars().filter(|c| c.is_ascii_digit()).take(6).collect();
    let tile_w = 48.0;
    let tile_h = 58.0;
    let gap = 8.0;
    let sep_w = 20.0;
    let total_w = tile_w * 6.0 + gap * 4.0 + sep_w;

    ui.horizontal(|ui| {
        let pad = ((ui.available_width() - total_w) / 2.0).max(0.0);
        ui.add_space(pad);

        for i in 0..6 {
            if i == 3 {
                let (sep_r, _) = ui.allocate_exact_size(Vec2::new(sep_w, tile_h), Sense::hover());
                ui.painter().text(
                    sep_r.center(),
                    egui::Align2::CENTER_CENTER,
                    "—",
                    FontId::proportional(20.0),
                    TEXT_DIM,
                );
            }
            let (rect, _) = ui.allocate_exact_size(Vec2::new(tile_w, tile_h), Sense::hover());
            let ch = digits.get(i).copied();
            let filled = ch.is_some();
            let p = ui.painter();
            p.rect(
                rect,
                CornerRadius::same(11),
                BG_INPUT,
                Stroke::new(
                    1.5_f32,
                    if filled { ACCENT_CYAN_BRIGHT } else { BORDER_SUBTLE },
                ),
                StrokeKind::Inside,
            );
            p.text(
                rect.center(),
                egui::Align2::CENTER_CENTER,
                ch.map(|c| c.to_string()).unwrap_or_else(|| "·".to_string()),
                FontId::monospace(28.0),
                if filled { TEXT_PRIMARY } else { TEXT_DIM },
            );
        }
    });
}

fn draw_sleek_progress_bar(ui: &mut egui::Ui, frac: f32, complete: bool) {
    let desired = Vec2::new(ui.available_width(), 16.0);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let p = ui.painter();

    p.rect(
        rect,
        CornerRadius::same(8),
        BG_INPUT,
        Stroke::new(1.0_f32, BORDER_SUBTLE),
        StrokeKind::Inside,
    );

    let fill_w = (rect.width() * frac).max(if frac > 0.0 { 10.0 } else { 0.0 });
    if fill_w > 0.0 {
        let fill_rect = Rect::from_min_size(rect.min, Vec2::new(fill_w, rect.height()));
        p.rect_filled(
            fill_rect,
            CornerRadius::same(8),
            if complete { ACCENT_GREEN } else { ACCENT_CYAN },
        );
    }

    p.text(
        rect.center(),
        egui::Align2::CENTER_CENTER,
        format!("{:.1}%", frac * 100.0),
        FontId::proportional(11.0),
        TEXT_PRIMARY,
    );
}

fn stat_card(ui: &mut egui::Ui, label: &str, value: &str, value_color: Color32) {
    Frame::new()
        .fill(BG_INPUT)
        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
        .corner_radius(CornerRadius::same(9))
        .inner_margin(Margin::symmetric(10, 8))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.label(RichText::new(label).color(TEXT_DIM).size(9.5).strong());
            ui.add_space(2.0);
            ui.label(RichText::new(value).color(value_color).size(13.0).strong());
        });
}

fn draw_speed_graph(ui: &mut egui::Ui, history: &VecDeque<u64>) {
    let peak = history.iter().copied().max().unwrap_or(1).max(1024);
    Frame::new()
        .fill(BG_INPUT)
        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
        .corner_radius(CornerRadius::same(10))
        .inner_margin(Margin::symmetric(12, 8))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new("LIVE THROUGHPUT")
                        .color(TEXT_DIM)
                        .size(10.0)
                        .strong(),
                );
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.label(
                        RichText::new(format!("Peak: {}/s", format_bytes(peak)))
                            .color(ACCENT_CYAN_BRIGHT)
                            .size(10.5)
                            .strong(),
                    );
                });
            });
            ui.add_space(4.0);

            let (rect, _) =
                ui.allocate_exact_size(Vec2::new(ui.available_width(), 64.0), Sense::hover());
            let p = ui.painter();

            // Subtle horizontal grid line
            let mid_y = rect.center().y;
            p.line_segment(
                [Pos2::new(rect.left(), mid_y), Pos2::new(rect.right(), mid_y)],
                Stroke::new(1.0_f32, Color32::from_rgba_unmultiplied(148, 163, 184, 24)),
            );

            let n = history.len();
            if n >= 2 {
                let step_x = rect.width() / (n - 1) as f32;
                let mut pts = Vec::with_capacity(n);
                for (i, &val) in history.iter().enumerate() {
                    let x = rect.left() + i as f32 * step_x;
                    let norm = (val as f64 / peak as f64).clamp(0.0, 1.0) as f32;
                    let y = rect.bottom() - 4.0 - norm * (rect.height() - 8.0);
                    pts.push(Pos2::new(x, y));
                }

                // Translucent area under curve using vertical bars for crisp GPU fill
                let fill_col = Color32::from_rgba_unmultiplied(34, 211, 238, 36);
                for w in pts.windows(2) {
                    let mesh_rect = Rect::from_min_max(
                        Pos2::new(w[0].x, w[0].y.min(w[1].y)),
                        Pos2::new(w[1].x, rect.bottom()),
                    );
                    p.rect_filled(mesh_rect, CornerRadius::ZERO, fill_col);
                }

                p.add(egui::Shape::line(
                    pts,
                    Stroke::new(2.2_f32, ACCENT_CYAN_BRIGHT),
                ));
            }
        });
}

fn draw_chunq_logo(ui: &mut egui::Ui, size: f32) {
    let (rect, _) = ui.allocate_exact_size(Vec2::splat(size), Sense::hover());
    let p = ui.painter();

    p.rect(
        rect,
        CornerRadius::same(11),
        Color32::from_rgb(13, 27, 46),
        Stroke::new(1.5_f32, ACCENT_CYAN),
        StrokeKind::Inside,
    );

    let cx = rect.center().x;
    let cy = rect.center().y;
    let s = size * 0.24;

    let top = [
        Pos2::new(cx - s, cy - s * 0.15),
        Pos2::new(cx, cy - s * 0.95),
        Pos2::new(cx + s, cy - s * 0.15),
    ];
    p.line_segment([top[0], top[1]], Stroke::new(2.8_f32, ACCENT_CYAN_BRIGHT));
    p.line_segment([top[1], top[2]], Stroke::new(2.8_f32, ACCENT_CYAN_BRIGHT));

    let bot = [
        Pos2::new(cx - s, cy + s * 0.15),
        Pos2::new(cx, cy + s * 0.95),
        Pos2::new(cx + s, cy + s * 0.15),
    ];
    p.line_segment([bot[0], bot[1]], Stroke::new(2.8_f32, ACCENT_GREEN));
    p.line_segment([bot[1], bot[2]], Stroke::new(2.8_f32, ACCENT_GREEN));

    p.rect_filled(
        Rect::from_center_size(Pos2::new(cx, cy), Vec2::splat(4.5)),
        CornerRadius::same(2),
        TEXT_PRIMARY,
    );
}

fn build_app_icon() -> egui::IconData {
    let size: u32 = 64;
    let mut rgba = vec![0u8; (size * size * 4) as usize];

    let set_px = |buf: &mut [u8], x: i32, y: i32, c: [u8; 4]| {
        if x >= 0 && y >= 0 && (x as u32) < size && (y as u32) < size {
            let idx = ((y as u32 * size + x as u32) * 4) as usize;
            buf[idx..idx + 4].copy_from_slice(&c);
        }
    };

    let c_bg: [u8; 4] = [13, 27, 46, 255];
    let c_border: [u8; 4] = [6, 182, 212, 255];
    let c_cyan: [u8; 4] = [34, 211, 238, 255];
    let c_green: [u8; 4] = [16, 185, 129, 255];
    let c_white: [u8; 4] = [241, 245, 249, 255];

    let half = 31.5_f32;
    let radius = 14.0_f32;
    for y in 0..size as i32 {
        for x in 0..size as i32 {
            let dx = (x as f32 - half).abs() - (half - radius);
            let dy = (y as f32 - half).abs() - (half - radius);
            let dist = dx.max(0.0).hypot(dy.max(0.0)) + dx.max(dy).min(0.0) - radius;
            if dist <= 0.0 {
                if dist >= -3.0 {
                    set_px(&mut rgba, x, y, c_border);
                } else {
                    set_px(&mut rgba, x, y, c_bg);
                }
            }
        }
    }

    let draw_seg = |buf: &mut [u8], x0: f32, y0: f32, x1: f32, y1: f32, col: [u8; 4]| {
        let steps = 80;
        for i in 0..=steps {
            let t = i as f32 / steps as f32;
            let px = x0 + (x1 - x0) * t;
            let py = y0 + (y1 - y0) * t;
            for oy in -2..=2 {
                for ox in -2..=2 {
                    if ox * ox + oy * oy <= 5 {
                        set_px(buf, px.round() as i32 + ox, py.round() as i32 + oy, col);
                    }
                }
            }
        }
    };

    draw_seg(&mut rgba, 16.0, 29.0, 32.0, 15.0, c_cyan);
    draw_seg(&mut rgba, 32.0, 15.0, 48.0, 29.0, c_cyan);
    draw_seg(&mut rgba, 16.0, 35.0, 32.0, 49.0, c_green);
    draw_seg(&mut rgba, 32.0, 49.0, 48.0, 35.0, c_green);

    for y in 29..=35 {
        for x in 29..=35 {
            set_px(&mut rgba, x, y, c_white);
        }
    }

    egui::IconData {
        rgba,
        width: size,
        height: size,
    }
}

fn card_frame(border_color: Color32) -> Frame {
    Frame::new()
        .fill(BG_CARD)
        .stroke(Stroke::new(1.0_f32, border_color))
        .corner_radius(CornerRadius::same(14))
        .inner_margin(Margin::same(18))
}

fn configure_visuals(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::dark();
    visuals.panel_fill = BG_MAIN;
    visuals.window_fill = BG_MAIN;
    visuals.extreme_bg_color = BG_INPUT;
    visuals.faint_bg_color = BG_CARD;
    visuals.widgets.noninteractive.bg_fill = BG_CARD;
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0_f32, TEXT_PRIMARY);
    visuals.widgets.inactive.bg_fill = BG_INPUT;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0_f32, BORDER_SUBTLE);
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0_f32, ACCENT_CYAN);
    visuals.widgets.active.bg_stroke = Stroke::new(1.5_f32, ACCENT_CYAN);
    visuals.selection.bg_fill = Color32::from_rgba_unmultiplied(6, 182, 212, 70);
    visuals.selection.stroke = Stroke::new(1.0_f32, ACCENT_CYAN);
    ctx.set_visuals(visuals);
}

fn compute_dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    total = total.saturating_add(meta.len());
                } else if meta.is_dir() {
                    total = total.saturating_add(compute_dir_size(&p));
                }
            }
        }
    }
    total
}

fn pack_items_to_tar(items: &[SelectedItem], dest_tar: &Path) -> Result<()> {
    let file = std::fs::File::create(dest_tar)
        .with_context(|| format!("failed to create bundle {:?}", dest_tar))?;
    let mut builder = tar::Builder::new(file);
    for item in items {
        if item.is_dir {
            builder
                .append_dir_all(&item.name, &item.path)
                .with_context(|| format!("failed to append folder {:?}", item.path))?;
        } else {
            builder
                .append_path_with_name(&item.path, &item.name)
                .with_context(|| format!("failed to append file {:?}", item.path))?;
        }
    }
    builder.finish().context("failed to finalize tar bundle")?;
    Ok(())
}

fn extract_tar_safely(tar_path: &Path, dest_dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dest_dir)
        .with_context(|| format!("failed to create extract dir {:?}", dest_dir))?;
    let file = std::fs::File::open(tar_path)?;
    let mut archive = tar::Archive::new(file);
    archive
        .unpack(dest_dir)
        .with_context(|| format!("failed to extract bundle into {:?}", dest_dir))?;
    Ok(())
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;

    let b = bytes as f64;
    if b >= TIB {
        format!("{:.2} TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_duration(dur: Duration) -> String {
    let total = dur.as_secs();
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let s = total % 60;
    if h > 0 {
        format!("{h}h {m:02}m {s:02}s")
    } else if m > 0 {
        format!("{m}m {s:02}s")
    } else {
        format!("{s}s")
    }
}

fn open_in_file_manager(dir: &Path) {
    #[cfg(target_os = "windows")]
    {
        let _ = std::process::Command::new("explorer").arg(dir).spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(dir).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(dir).spawn();
    }
}

/// Launches the 100% pure Rust native GPU Desktop UI.
pub fn run_gui() -> Result<()> {
    let options = eframe::NativeOptions {
        vsync: true,
        hardware_acceleration: eframe::HardwareAcceleration::Preferred,
        viewport: egui::ViewportBuilder::default()
            .with_title("Chunq — Unlimited P2P File Transfer")
            .with_icon(Arc::new(build_app_icon()))
            .with_inner_size([900.0, 680.0])
            .with_min_inner_size([760.0, 580.0])
            .with_drag_and_drop(true),
        ..Default::default()
    };

    eframe::run_native(
        "Chunq",
        options,
        Box::new(|cc| Ok(Box::new(ChunqApp::new(cc)))),
    )
    .map_err(|e| anyhow::anyhow!("failed to start GUI: {e}"))
}
