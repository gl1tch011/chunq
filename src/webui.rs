use anyhow::{Context, Result};
use axum::{
    extract::State,
    response::{
        sse::{Event, KeepAlive, Sse},
        Html, IntoResponse,
    },
    routing::{get, post},
    Json, Router,
};
use chunq::protocol::DEFAULT_CHUNK_SIZE;
use chunq::receiver::{run_receiver, ReceiverConfig};
use chunq::sender::{run_sender, SenderConfig};
use chunq::transfer::{mbps_to_bytes_per_sec, TransferEvent};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch, Mutex};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

const INDEX_HTML: &str = include_str!("../ui/index.html");
const BUNDLE_SUFFIX: &str = ".chunq.tar";

#[derive(Debug, Clone, Serialize)]
struct SelectedItem {
    name: String,
    path: String,
    size: u64,
    is_dir: bool,
}

#[derive(Debug, Clone, Serialize)]
struct HistoryEntry {
    direction: String, // "sent" | "received"
    name: String,
    size: u64,
    avg_speed_bps: u64,
    elapsed_secs: u64,
    output_dir: Option<String>,
    timestamp: u64,
}

#[derive(Debug, Clone, Serialize)]
struct UiState {
    status: String, // idle | packing | initializing | waiting | connecting | transferring | extracting | completed | cancelled | error
    mode: String,   // "send" | "receive"
    selected_items: Vec<SelectedItem>,
    selected_total_size: u64,
    output_dir: String,
    pair_code: Option<String>,
    ticket: Option<String>,
    peer_id: Option<String>,
    active_file_name: Option<String>,
    bytes_transferred: u64,
    total_bytes: u64,
    chunks_completed: u64,
    total_chunks: u64,
    resumed_from_chunks: Option<u64>,
    speed_bps: u64,
    eta_secs: Option<u64>,
    speed_history: Vec<u64>,
    saved_output_path: Option<String>,
    summary: Option<String>,
    error: Option<String>,
    history: Vec<HistoryEntry>,
}

impl Default for UiState {
    fn default() -> Self {
        let default_out = dirs::download_dir()
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("."));
        Self {
            status: "idle".to_string(),
            mode: "send".to_string(),
            selected_items: Vec::new(),
            selected_total_size: 0,
            output_dir: default_out.display().to_string(),
            pair_code: None,
            ticket: None,
            peer_id: None,
            active_file_name: None,
            bytes_transferred: 0,
            total_bytes: 0,
            chunks_completed: 0,
            total_chunks: 0,
            resumed_from_chunks: None,
            speed_bps: 0,
            eta_secs: None,
            speed_history: Vec::new(),
            saved_output_path: None,
            summary: None,
            error: None,
            history: Vec::new(),
        }
    }
}

struct SharedApp {
    state: Mutex<UiState>,
    cancel_tx: Mutex<Option<watch::Sender<bool>>>,
    events_tx: broadcast::Sender<String>,
}

impl SharedApp {
    fn new() -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(64);
        Arc::new(Self {
            state: Mutex::new(UiState::default()),
            cancel_tx: Mutex::new(None),
            events_tx,
        })
    }

    async fn publish(&self) {
        let snap = self.state.lock().await.clone();
        if let Ok(json) = serde_json::to_string(&snap) {
            let _ = self.events_tx.send(json);
        }
    }

    async fn is_busy(&self) -> bool {
        let s = self.state.lock().await;
        matches!(
            s.status.as_str(),
            "packing" | "initializing" | "waiting" | "connecting" | "transferring" | "extracting"
        )
    }
}

#[derive(Deserialize)]
struct SendStartReq {
    limit_mbps: Option<f64>,
}

#[derive(Deserialize)]
struct ReceiveStartReq {
    code_or_ticket: String,
    limit_mbps: Option<f64>,
}

#[derive(Deserialize)]
struct OpenFolderReq {
    path: String,
}

#[derive(Deserialize)]
struct RemoveItemReq {
    index: usize,
}

async fn index_handler() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn get_state(State(app): State<Arc<SharedApp>>) -> Json<UiState> {
    Json(app.state.lock().await.clone())
}

async fn sse_events(
    State(app): State<Arc<SharedApp>>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let rx = app.events_tx.subscribe();
    let initial = serde_json::to_string(&app.state.lock().await.clone()).unwrap_or_default();
    let initial_stream = tokio_stream::once(Ok(Event::default().data(initial)));
    let live_stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(data) => Some(Ok(Event::default().data(data))),
        Err(_) => None,
    });
    Sse::new(initial_stream.chain(live_stream)).keep_alive(KeepAlive::default())
}

async fn pick_files(State(app): State<Arc<SharedApp>>) -> impl IntoResponse {
    if app.is_busy().await {
        return Json(app.state.lock().await.clone());
    }
    let picked = tokio::task::spawn_blocking(|| rfd::FileDialog::new().pick_files())
        .await
        .ok()
        .flatten();

    if let Some(paths) = picked {
        let mut items = Vec::new();
        for p in paths {
            if let Ok(meta) = std::fs::metadata(&p) {
                if meta.is_file() {
                    let name = p
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("file")
                        .to_string();
                    items.push(SelectedItem {
                        name,
                        path: p.display().to_string(),
                        size: meta.len(),
                        is_dir: false,
                    });
                }
            }
        }
        if !items.is_empty() {
            let mut s = app.state.lock().await;
            s.selected_items.extend(items);
            s.selected_total_size = s.selected_items.iter().map(|i| i.size).sum();
            s.error = None;
        }
        app.publish().await;
    }
    Json(app.state.lock().await.clone())
}

async fn pick_folder(State(app): State<Arc<SharedApp>>) -> impl IntoResponse {
    if app.is_busy().await {
        return Json(app.state.lock().await.clone());
    }
    let picked = tokio::task::spawn_blocking(|| rfd::FileDialog::new().pick_folder())
        .await
        .ok()
        .flatten();

    if let Some(dir) = picked {
        let dir_clone = dir.clone();
        let size = tokio::task::spawn_blocking(move || compute_dir_size(&dir_clone))
            .await
            .unwrap_or(0);
        let name = dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("folder")
            .to_string();
        {
            let mut s = app.state.lock().await;
            s.selected_items.push(SelectedItem {
                name,
                path: dir.display().to_string(),
                size,
                is_dir: true,
            });
            s.selected_total_size = s.selected_items.iter().map(|i| i.size).sum();
            s.error = None;
        }
        app.publish().await;
    }
    Json(app.state.lock().await.clone())
}

async fn remove_item(
    State(app): State<Arc<SharedApp>>,
    Json(req): Json<RemoveItemReq>,
) -> impl IntoResponse {
    if !app.is_busy().await {
        let mut s = app.state.lock().await;
        if req.index < s.selected_items.len() {
            s.selected_items.remove(req.index);
            s.selected_total_size = s.selected_items.iter().map(|i| i.size).sum();
        }
    }
    app.publish().await;
    Json(app.state.lock().await.clone())
}

async fn clear_items(State(app): State<Arc<SharedApp>>) -> impl IntoResponse {
    if !app.is_busy().await {
        let mut s = app.state.lock().await;
        s.selected_items.clear();
        s.selected_total_size = 0;
    }
    app.publish().await;
    Json(app.state.lock().await.clone())
}

async fn pick_output_dir(State(app): State<Arc<SharedApp>>) -> impl IntoResponse {
    if app.is_busy().await {
        return Json(app.state.lock().await.clone());
    }
    let picked = tokio::task::spawn_blocking(|| rfd::FileDialog::new().pick_folder())
        .await
        .ok()
        .flatten();
    if let Some(dir) = picked {
        let mut s = app.state.lock().await;
        s.output_dir = dir.display().to_string();
    }
    app.publish().await;
    Json(app.state.lock().await.clone())
}

async fn open_folder(Json(req): Json<OpenFolderReq>) -> impl IntoResponse {
    let p = PathBuf::from(&req.path);
    let target = if p.is_file() {
        p.parent().map(Path::to_path_buf).unwrap_or(p)
    } else {
        p
    };
    open_in_file_manager(&target);
    Json(serde_json::json!({ "ok": true }))
}

async fn start_send(
    State(app): State<Arc<SharedApp>>,
    Json(req): Json<SendStartReq>,
) -> impl IntoResponse {
    if app.is_busy().await {
        return Json(app.state.lock().await.clone());
    }

    let rate_limit = match req.limit_mbps {
        Some(v) => match mbps_to_bytes_per_sec(v) {
            Ok(b) => Some(b),
            Err(e) => {
                let mut s = app.state.lock().await;
                s.status = "error".to_string();
                s.error = Some(e.to_string());
                drop(s);
                app.publish().await;
                return Json(app.state.lock().await.clone());
            }
        },
        None => None,
    };

    let items = app.state.lock().await.selected_items.clone();
    if items.is_empty() {
        let mut s = app.state.lock().await;
        s.status = "error".to_string();
        s.error = Some("Please select at least one file or folder.".to_string());
        drop(s);
        app.publish().await;
        return Json(app.state.lock().await.clone());
    }

    let (cancel_tx, cancel_rx) = watch::channel(false);
    *app.cancel_tx.lock().await = Some(cancel_tx);

    {
        let mut s = app.state.lock().await;
        s.mode = "send".to_string();
        s.status = if items.len() == 1 && !items[0].is_dir {
            "initializing".to_string()
        } else {
            "packing".to_string()
        };
        s.pair_code = None;
        s.ticket = None;
        s.peer_id = None;
        s.active_file_name = None;
        s.bytes_transferred = 0;
        s.total_bytes = 0;
        s.chunks_completed = 0;
        s.total_chunks = 0;
        s.resumed_from_chunks = None;
        s.speed_bps = 0;
        s.eta_secs = None;
        s.speed_history.clear();
        s.saved_output_path = None;
        s.summary = None;
        s.error = None;
    }
    app.publish().await;

    let app_bg = app.clone();
    tokio::spawn(async move {
        // Single file: zero-copy direct streaming. Multi-file / folder: streaming uncompressed tar bundle.
        let (target_path, temp_bundle): (PathBuf, Option<PathBuf>) =
            if items.len() == 1 && !items[0].is_dir {
                (PathBuf::from(&items[0].path), None)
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
                        set_error(&app_bg, format!("Failed to bundle folder/files: {e:#}")).await;
                        return;
                    }
                    Err(e) => {
                        set_error(&app_bg, format!("Bundling task failed: {e}")).await;
                        return;
                    }
                }
            };

        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let app_ev = app_bg.clone();
        let ev_task = tokio::spawn(consume_events(app_ev, ev_rx, true));

        let cfg = SenderConfig {
            file_path: target_path,
            chunk_size: DEFAULT_CHUNK_SIZE,
            rate_limit_bytes_per_sec: rate_limit,
        };
        let res = run_sender(cfg, ev_tx, cancel_rx).await;
        let _ = ev_task.await;

        if let Some(tmp) = temp_bundle {
            let _ = tokio::fs::remove_file(tmp).await;
        }

        *app_bg.cancel_tx.lock().await = None;
        if let Err(err) = res {
            let cancelled = app_bg.state.lock().await.status == "cancelled";
            if !cancelled {
                set_error(&app_bg, format!("{err:#}")).await;
            }
        }
    });

    Json(app.state.lock().await.clone())
}

async fn start_receive(
    State(app): State<Arc<SharedApp>>,
    Json(req): Json<ReceiveStartReq>,
) -> impl IntoResponse {
    if app.is_busy().await {
        return Json(app.state.lock().await.clone());
    }

    let code_or_ticket = req.code_or_ticket.trim().to_string();
    if code_or_ticket.is_empty() {
        let mut s = app.state.lock().await;
        s.status = "error".to_string();
        s.error = Some("Please enter a 6-digit pair code or ticket.".to_string());
        drop(s);
        app.publish().await;
        return Json(app.state.lock().await.clone());
    }

    let rate_limit = match req.limit_mbps {
        Some(v) => match mbps_to_bytes_per_sec(v) {
            Ok(b) => Some(b),
            Err(e) => {
                let mut s = app.state.lock().await;
                s.status = "error".to_string();
                s.error = Some(e.to_string());
                drop(s);
                app.publish().await;
                return Json(app.state.lock().await.clone());
            }
        },
        None => None,
    };

    let output_dir = PathBuf::from(app.state.lock().await.output_dir.clone());
    let (cancel_tx, cancel_rx) = watch::channel(false);
    *app.cancel_tx.lock().await = Some(cancel_tx);

    {
        let mut s = app.state.lock().await;
        s.mode = "receive".to_string();
        s.status = "initializing".to_string();
        s.pair_code = None;
        s.ticket = None;
        s.peer_id = None;
        s.active_file_name = None;
        s.bytes_transferred = 0;
        s.total_bytes = 0;
        s.chunks_completed = 0;
        s.total_chunks = 0;
        s.resumed_from_chunks = None;
        s.speed_bps = 0;
        s.eta_secs = None;
        s.speed_history.clear();
        s.saved_output_path = None;
        s.summary = None;
        s.error = None;
    }
    app.publish().await;

    let app_bg = app.clone();
    tokio::spawn(async move {
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let app_ev = app_bg.clone();
        let ev_task = tokio::spawn(consume_events(app_ev, ev_rx, false));

        let cfg = ReceiverConfig {
            ticket: code_or_ticket,
            output_dir: output_dir.clone(),
            rate_limit_bytes_per_sec: rate_limit,
        };
        let res = run_receiver(cfg, ev_tx, cancel_rx).await;
        let _ = ev_task.await;

        // Auto-extract if the received file is a Chunq multi-file/folder bundle (`.chunq.tar`).
        if let Ok(Some(saved_path)) = &res {
            let file_name = saved_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("");
            if let Some(stem) = file_name.strip_suffix(BUNDLE_SUFFIX) {
                {
                    let mut s = app_bg.state.lock().await;
                    s.status = "extracting".to_string();
                }
                app_bg.publish().await;

                let extract_dir = output_dir.join(stem);
                let tar_path = saved_path.clone();
                let extract_dir_clone = extract_dir.clone();
                let ext_res = tokio::task::spawn_blocking(move || {
                    extract_tar_safely(&tar_path, &extract_dir_clone)
                })
                .await;

                match ext_res {
                    Ok(Ok(())) => {
                        let _ = tokio::fs::remove_file(saved_path).await;
                        let mut s = app_bg.state.lock().await;
                        s.status = "completed".to_string();
                        s.saved_output_path = Some(extract_dir.display().to_string());
                        if let Some(last) = s.history.first_mut() {
                            last.output_dir = Some(extract_dir.display().to_string());
                        }
                        drop(s);
                        app_bg.publish().await;
                    }
                    Ok(Err(e)) => {
                        set_error(&app_bg, format!("Downloaded bundle, but extraction failed: {e:#}"))
                            .await;
                    }
                    Err(e) => {
                        set_error(&app_bg, format!("Extraction task failed: {e}")).await;
                    }
                }
            }
        }

        *app_bg.cancel_tx.lock().await = None;
        if let Err(err) = res {
            let cancelled = app_bg.state.lock().await.status == "cancelled";
            if !cancelled {
                set_error(&app_bg, format!("{err:#}")).await;
            }
        }
    });

    Json(app.state.lock().await.clone())
}

async fn cancel_transfer(State(app): State<Arc<SharedApp>>) -> impl IntoResponse {
    if let Some(tx) = app.cancel_tx.lock().await.as_ref() {
        let _ = tx.send(true);
    }
    Json(app.state.lock().await.clone())
}

async fn reset_state(State(app): State<Arc<SharedApp>>) -> impl IntoResponse {
    if !app.is_busy().await {
        let mut s = app.state.lock().await;
        s.status = "idle".to_string();
        s.pair_code = None;
        s.ticket = None;
        s.peer_id = None;
        s.active_file_name = None;
        s.bytes_transferred = 0;
        s.total_bytes = 0;
        s.chunks_completed = 0;
        s.total_chunks = 0;
        s.resumed_from_chunks = None;
        s.speed_bps = 0;
        s.eta_secs = None;
        s.speed_history.clear();
        s.saved_output_path = None;
        s.summary = None;
        s.error = None;
    }
    app.publish().await;
    Json(app.state.lock().await.clone())
}

async fn set_error(app: &Arc<SharedApp>, msg: String) {
    {
        let mut s = app.state.lock().await;
        s.status = "error".to_string();
        s.error = Some(msg);
    }
    app.publish().await;
}

async fn consume_events(
    app: Arc<SharedApp>,
    mut rx: mpsc::UnboundedReceiver<TransferEvent>,
    is_sender: bool,
) {
    let mut last_sample: Option<(Instant, u64)> = None;
    let mut smoothed_bps: f64 = 0.0;
    let mut speed_ring: VecDeque<u64> = VecDeque::with_capacity(48);
    let mut last_publish = Instant::now() - Duration::from_secs(1);

    while let Some(ev) = rx.recv().await {
        let mut force_publish = true;
        match ev {
            TransferEvent::Initializing => {
                let mut s = app.state.lock().await;
                s.status = "initializing".to_string();
            }
            TransferEvent::Ready {
                pair_code,
                ticket,
                metadata,
            } => {
                let mut s = app.state.lock().await;
                s.status = "waiting".to_string();
                s.pair_code = Some(pair_code);
                s.ticket = Some(ticket);
                s.active_file_name = Some(metadata.file_name);
                s.total_bytes = metadata.file_size;
                s.total_chunks = metadata.total_chunks;
            }
            TransferEvent::Connecting => {
                let mut s = app.state.lock().await;
                s.status = "connecting".to_string();
            }
            TransferEvent::Connected { peer_id } => {
                let mut s = app.state.lock().await;
                s.peer_id = Some(peer_id);
            }
            TransferEvent::Resuming {
                metadata,
                completed_chunks,
                completed_bytes,
            } => {
                last_sample = Some((Instant::now(), completed_bytes));
                smoothed_bps = 0.0;
                speed_ring.clear();
                let mut s = app.state.lock().await;
                s.status = "transferring".to_string();
                s.active_file_name = Some(metadata.file_name);
                s.total_bytes = metadata.file_size;
                s.total_chunks = metadata.total_chunks;
                s.chunks_completed = completed_chunks;
                s.bytes_transferred = completed_bytes;
                s.resumed_from_chunks = Some(completed_chunks);
            }
            TransferEvent::Starting { metadata } => {
                last_sample = Some((Instant::now(), 0));
                smoothed_bps = 0.0;
                speed_ring.clear();
                let mut s = app.state.lock().await;
                s.status = "transferring".to_string();
                s.active_file_name = Some(metadata.file_name);
                s.total_bytes = metadata.file_size;
                s.total_chunks = metadata.total_chunks;
                s.chunks_completed = 0;
                s.bytes_transferred = 0;
            }
            TransferEvent::Progress {
                bytes_transferred,
                total_bytes,
                chunks_completed,
                total_chunks,
            } => {
                force_publish = false;
                let now = Instant::now();
                if let Some((prev_t, prev_b)) = last_sample {
                    let dt = now.duration_since(prev_t).as_secs_f64();
                    if dt >= 0.18 {
                        let instant_bps = bytes_transferred.saturating_sub(prev_b) as f64 / dt;
                        smoothed_bps = if smoothed_bps <= 1.0 {
                            instant_bps
                        } else {
                            smoothed_bps * 0.70 + instant_bps * 0.30
                        };
                        last_sample = Some((now, bytes_transferred));
                        if speed_ring.len() >= 40 {
                            speed_ring.pop_front();
                        }
                        speed_ring.push_back(smoothed_bps as u64);
                    }
                } else {
                    last_sample = Some((now, bytes_transferred));
                }

                let speed_u64 = smoothed_bps.max(0.0) as u64;
                let remaining = total_bytes.saturating_sub(bytes_transferred);
                let eta_secs = if speed_u64 > 0 {
                    Some((remaining as f64 / speed_u64 as f64).ceil() as u64)
                } else {
                    None
                };

                let mut s = app.state.lock().await;
                s.status = "transferring".to_string();
                s.bytes_transferred = bytes_transferred;
                s.total_bytes = total_bytes;
                s.chunks_completed = chunks_completed;
                s.total_chunks = total_chunks;
                s.speed_bps = speed_u64;
                s.eta_secs = eta_secs;
                s.speed_history = speed_ring.iter().copied().collect();
            }
            TransferEvent::ChunkRetry { .. } => {
                force_publish = false;
            }
            TransferEvent::Completed {
                output_path,
                total_bytes,
                transferred_this_session,
                elapsed,
            } => {
                let secs = elapsed.as_secs_f64().max(0.001);
                let avg = (transferred_this_session as f64 / secs) as u64;
                if speed_ring.len() >= 40 {
                    speed_ring.pop_front();
                }
                speed_ring.push_back(avg);

                let now_ts = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();

                let mut s = app.state.lock().await;
                s.status = "completed".to_string();
                s.bytes_transferred = total_bytes;
                s.total_bytes = total_bytes;
                s.chunks_completed = s.total_chunks;
                s.speed_bps = avg;
                s.eta_secs = Some(0);
                s.speed_history = speed_ring.iter().copied().collect();
                s.saved_output_path = output_path.as_ref().map(|p| p.display().to_string());
                s.summary = Some(format!(
                    "{} • {}s",
                    total_bytes,
                    elapsed.as_secs()
                ));

                let name = s
                    .active_file_name
                    .clone()
                    .unwrap_or_else(|| "Transfer".to_string());
                let clean_name = name
                    .strip_suffix(BUNDLE_SUFFIX)
                    .unwrap_or(&name)
                    .to_string();
                let out_dir = output_path.as_ref().map(|p| p.display().to_string());
                s.history.insert(
                    0,
                    HistoryEntry {
                        direction: if is_sender {
                            "sent".to_string()
                        } else {
                            "received".to_string()
                        },
                        name: clean_name,
                        size: total_bytes,
                        avg_speed_bps: avg,
                        elapsed_secs: elapsed.as_secs(),
                        output_dir: out_dir,
                        timestamp: now_ts,
                    },
                );
                s.history.truncate(25);
            }
            TransferEvent::Cancelled {
                chunks_completed,
                total_chunks,
            } => {
                let mut s = app.state.lock().await;
                s.status = "cancelled".to_string();
                s.chunks_completed = chunks_completed;
                s.total_chunks = total_chunks;
            }
        }

        if force_publish || last_publish.elapsed() >= Duration::from_millis(120) {
            app.publish().await;
            last_publish = Instant::now();
        }
    }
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
        let p = Path::new(&item.path);
        if item.is_dir {
            builder
                .append_dir_all(&item.name, p)
                .with_context(|| format!("failed to append folder {:?}", p))?;
        } else {
            builder
                .append_path_with_name(p, &item.name)
                .with_context(|| format!("failed to append file {:?}", p))?;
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

/// Launches the native app window pointing to the local embedded Chunq UI server.
/// On Windows, opens Microsoft Edge (or Chrome/Brave) in clean `--app=` window mode
/// (no browser address bar or tabs) with a dedicated profile so closing the window exits cleanly.
fn launch_app_window(url: &str) -> Option<std::process::Child> {
    let profile_dir = std::env::temp_dir().join("chunq-app-window");
    let app_arg = format!("--app={url}");
    let profile_arg = format!("--user-data-dir={}", profile_dir.display());
    let common_args = [
        app_arg.as_str(),
        "--window-size=980,740",
        "--disable-extensions",
        "--no-first-run",
        "--no-default-browser-check",
        profile_arg.as_str(),
    ];

    #[cfg(target_os = "windows")]
    {
        let candidates = [
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files\BraveSoftware\Brave-Browser\Application\brave.exe",
        ];
        for bin in candidates {
            if Path::new(bin).exists() {
                if let Ok(child) = std::process::Command::new(bin).args(common_args).spawn() {
                    return Some(child);
                }
            }
        }
        // Fallback: PATH lookup or default shell open
        for bin in ["msedge", "chrome"] {
            if let Ok(child) = std::process::Command::new(bin).args(common_args).spawn() {
                return Some(child);
            }
        }
        let _ = std::process::Command::new("cmd")
            .args(["/C", "start", "", url])
            .spawn();
        None
    }

    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).spawn();
        None
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    {
        for bin in ["google-chrome", "chromium", "chromium-browser", "microsoft-edge"] {
            if let Ok(child) = std::process::Command::new(bin).args(common_args).spawn() {
                return Some(child);
            }
        }
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
        None
    }
}

/// Starts the embedded Chunq desktop UI server and opens the standalone app window.
pub async fn run_desktop_ui() -> Result<()> {
    let app = SharedApp::new();

    let router = Router::new()
        .route("/", get(index_handler))
        .route("/api/state", get(get_state))
        .route("/api/events", get(sse_events))
        .route("/api/pick-files", post(pick_files))
        .route("/api/pick-folder", post(pick_folder))
        .route("/api/remove-item", post(remove_item))
        .route("/api/clear-items", post(clear_items))
        .route("/api/pick-output-dir", post(pick_output_dir))
        .route("/api/open-folder", post(open_folder))
        .route("/api/send/start", post(start_send))
        .route("/api/receive/start", post(start_receive))
        .route("/api/cancel", post(cancel_transfer))
        .route("/api/reset", post(reset_state))
        .with_state(app);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("failed to bind local UI server")?;
    let port = listener.local_addr()?.port();
    let url = format!("http://127.0.0.1:{port}");

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    // Open the native app window and exit cleanly when the user closes it.
    if let Some(mut child) = launch_app_window(&url) {
        std::thread::spawn(move || {
            let _ = child.wait();
            let _ = shutdown_tx.send(());
        });
    } else {
        // If opened in an existing browser tab, stay alive until Ctrl+C.
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(());
        });
    }

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = (&mut shutdown_rx).await;
        })
        .await
        .context("local UI server error")?;

    Ok(())
}
