use std::{collections::HashMap, sync::Arc, time::Instant};

use base::message_proto::{permission_info::Permission, ControlKey, DisplayInfo, PeerInfo};
use hbb_common::{
    anyhow::bail,
    base64::{engine::general_purpose::STANDARD, Engine},
    uuid::Uuid,
};
use rmcp::{
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, ContentBlock, ServerCapabilities, ServerConfig},
    schemars, tool, tool_handler, tool_router, ServerHandler,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{Mutex, Notify, Semaphore};

use crate::{
    command::CommandSession,
    files::{self, FileSession, TransferProgress},
    input,
    session::{Session, SessionConfig, SessionState},
};

const INSTRUCTIONS: &str = "RustDesk remote desktop control. Call desktop_connect(id, password) first; every other tool fails with a not-connected error until then. Coordinates are normalized 0.0-1.0 relative to the target display unless normalized=false. desktop_state reports displays, permissions and connection state; check it before acting. For long or non-ASCII text prefer paste_text over type_text. File tools reuse the desktop_connect credentials to open a separate RustDesk file-transfer connection on demand; the peer must allow file transfer. command_exec opens a separate RustDesk terminal connection on demand with the same credentials; the peer must allow remote terminal access and support remote command execution.";

pub struct McpServer {
    tool_router: ToolRouter<Self>,
    session: Mutex<Option<Arc<Session>>>,
    last_config: Mutex<Option<SessionConfig>>,
    file_session: Mutex<Option<Arc<FileSession>>>,
    command_session: Mutex<Option<Arc<CommandSession>>>,
    transfers: Mutex<HashMap<String, Arc<TransferEntry>>>,
    transfer_semaphore: Arc<Semaphore>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ScreenshotArgs {
    #[schemars(
        description = "display index from desktop_state; default is the peer's current display"
    )]
    pub display: Option<i32>,
    #[schemars(
        description = "absolute path to also write the PNG to; the image is always returned as content too"
    )]
    pub save_path: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CommandExecArgs {
    #[schemars(
        description = "shell command to run on the remote peer (cmd.exe /d /s /c on Windows, /bin/sh -c on Unix)"
    )]
    pub command: String,
    #[schemars(description = "working directory for the command; optional")]
    pub cwd: Option<String>,
    #[schemars(description = "timeout in milliseconds; default 30000, maximum 300000")]
    pub timeout_ms: Option<u32>,
}

fn peer_supports_command(peer_info: Option<&PeerInfo>) -> bool {
    peer_info
        .and_then(|info| info.features.as_ref())
        .map(|features| features.command)
        .unwrap_or(false)
}

fn tool_error(message: impl Into<String>) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(message.into())])
}

impl Default for McpServer {
    fn default() -> Self {
        Self::new()
    }
}

fn default_true() -> bool {
    true
}

fn default_button() -> String {
    "left".to_owned()
}

fn default_amount() -> i32 {
    1
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct MousePointArgs {
    #[schemars(
        description = "0.0-1.0 within the target display when normalized (default), otherwise pixels relative to that display's top-left"
    )]
    pub x: f64,
    #[schemars(
        description = "0.0-1.0 within the target display when normalized (default), otherwise pixels relative to that display's top-left"
    )]
    pub y: f64,
    #[serde(default = "default_true")]
    #[schemars(description = "whether x/y are normalized coordinates; defaults to true")]
    pub normalized: bool,
    #[serde(default)]
    #[schemars(
        description = "modifier keys to hold for this move: ctrl, alt, shift, meta/win/cmd"
    )]
    pub modifiers: Vec<String>,
    #[schemars(
        description = "display index from desktop_state; default is the peer's current display"
    )]
    pub display: Option<i32>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct MouseClickArgs {
    #[schemars(
        description = "0.0-1.0 within the target display when normalized (default), otherwise pixels relative to that display's top-left"
    )]
    pub x: f64,
    #[schemars(
        description = "0.0-1.0 within the target display when normalized (default), otherwise pixels relative to that display's top-left"
    )]
    pub y: f64,
    #[serde(default = "default_button")]
    #[schemars(description = "mouse button: left, right or middle")]
    pub button: String,
    #[serde(default = "default_true")]
    #[schemars(description = "whether x/y are normalized coordinates; defaults to true")]
    pub normalized: bool,
    #[serde(default)]
    #[schemars(
        description = "modifier keys to hold for this click: ctrl, alt, shift, meta/win/cmd"
    )]
    pub modifiers: Vec<String>,
    #[schemars(
        description = "display index from desktop_state; default is the peer's current display"
    )]
    pub display: Option<i32>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct MouseDragArgs {
    #[schemars(
        description = "start x: 0.0-1.0 when normalized (default), otherwise pixels relative to the display"
    )]
    pub x1: f64,
    #[schemars(
        description = "start y: 0.0-1.0 when normalized (default), otherwise pixels relative to the display"
    )]
    pub y1: f64,
    #[schemars(
        description = "end x: 0.0-1.0 when normalized (default), otherwise pixels relative to the display"
    )]
    pub x2: f64,
    #[schemars(
        description = "end y: 0.0-1.0 when normalized (default), otherwise pixels relative to the display"
    )]
    pub y2: f64,
    #[serde(default = "default_button")]
    #[schemars(description = "mouse button: left, right or middle")]
    pub button: String,
    #[serde(default = "default_true")]
    #[schemars(description = "whether coordinates are normalized; defaults to true")]
    pub normalized: bool,
    #[serde(default)]
    #[schemars(
        description = "modifier keys to hold for this drag: ctrl, alt, shift, meta/win/cmd"
    )]
    pub modifiers: Vec<String>,
    #[schemars(
        description = "display index from desktop_state; default is the peer's current display"
    )]
    pub display: Option<i32>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct MouseScrollArgs {
    #[schemars(
        description = "pointer x: 0.0-1.0 when normalized (default), otherwise pixels relative to the display"
    )]
    pub x: f64,
    #[schemars(
        description = "pointer y: 0.0-1.0 when normalized (default), otherwise pixels relative to the display"
    )]
    pub y: f64,
    #[schemars(description = "wheel direction: up, down, left or right")]
    pub direction: String,
    #[serde(default = "default_amount")]
    #[schemars(description = "number of wheel notches, >= 1")]
    pub amount: i32,
    #[serde(default = "default_true")]
    #[schemars(description = "whether x/y are normalized coordinates; defaults to true")]
    pub normalized: bool,
    #[serde(default)]
    #[schemars(
        description = "modifier keys to hold for this scroll: ctrl, alt, shift, meta/win/cmd"
    )]
    pub modifiers: Vec<String>,
    #[schemars(
        description = "display index from desktop_state; default is the peer's current display"
    )]
    pub display: Option<i32>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct KeyComboArgs {
    #[schemars(
        description = "key combo joined by '+', e.g. \"ctrl+alt+del\", \"ctrl+c\", \"enter\""
    )]
    pub keys: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct KeyNameArgs {
    #[schemars(description = "single key name, e.g. \"ctrl\", \"shift\", \"a\", \"f5\"")]
    pub key: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TypeTextArgs {
    #[schemars(description = "text to type; prefer paste_text for long or non-ASCII text")]
    pub text: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct PasteTextArgs {
    #[schemars(
        description = "text to put on the remote clipboard and paste; it replaces the remote clipboard"
    )]
    pub text: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ConnectArgs {
    #[schemars(description = "remote RustDesk ID")]
    pub id: String,
    #[serde(default)]
    #[schemars(
        description = "remote access password; empty means ask the peer for approval, which is not supported in P1"
    )]
    pub password: String,
    #[serde(default)]
    #[schemars(description = "force relay instead of a direct connection")]
    pub relay: bool,
    #[schemars(
        description = "custom rendezvous server host and its public key; default is the RustDesk public server"
    )]
    pub rendezvous_server: Option<String>,
    #[schemars(
        description = "custom rendezvous server public key; default is the RustDesk public server key"
    )]
    pub rendezvous_key: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ClipboardSetArgs {
    #[schemars(description = "text to put on the remote clipboard")]
    pub text: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileListArgs {
    #[serde(default)]
    #[schemars(
        description = "remote directory path; empty or omitted lists the peer's home directory"
    )]
    pub path: Option<String>,
    #[serde(default)]
    #[schemars(description = "include hidden files and directories; defaults to false")]
    pub include_hidden: bool,
    #[serde(default)]
    #[schemars(description = "optional case-insensitive substring filter on entry names")]
    pub keyword: Option<String>,
    #[serde(default)]
    #[schemars(description = "number of matching entries to skip; defaults to 0")]
    pub offset: Option<usize>,
    #[serde(default)]
    #[schemars(description = "maximum number of entries to return; omit for all")]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TransferWaitArgs {
    #[schemars(description = "transfer id returned by file_upload or file_download")]
    pub transfer_id: String,
    #[serde(default)]
    #[schemars(
        description = "maximum time to wait in milliseconds; defaults to 30000, max 300000"
    )]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileTextReadArgs {
    #[schemars(description = "absolute path of the UTF-8 text file on the remote peer")]
    pub path: String,
    #[serde(default)]
    #[schemars(description = "maximum file size in bytes; defaults to 1048576, max 4194304")]
    pub max_bytes: Option<usize>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileTextWriteArgs {
    #[schemars(description = "absolute path of the text file on the remote peer")]
    pub path: String,
    #[schemars(description = "UTF-8 text to write (max 1 MiB)")]
    pub text: String,
    #[serde(default = "default_overwrite")]
    #[schemars(
        description = "overwrite an existing remote file; defaults to true. If false, an existing target fails without changing it"
    )]
    pub overwrite: bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TransferIdArgs {
    #[serde(default)]
    #[schemars(
        description = "transfer id returned by file_upload or file_download; omit for all transfers"
    )]
    pub transfer_id: Option<String>,
}

#[derive(Debug, Clone)]
enum TransferOutcome {
    Running,
    Done { files: usize, bytes: u64 },
    Failed(String),
    Cancelled,
}

struct TransferEntry {
    id: String,
    direction: &'static str,
    local_path: String,
    remote_path: String,
    overwrite: bool,
    progress: TransferProgress,
    outcome: std::sync::Mutex<TransferOutcome>,
    cancel_notify: Notify,
    started_at: Instant,
}

impl TransferEntry {
    fn new(
        id: String,
        direction: &'static str,
        local_path: String,
        remote_path: String,
        overwrite: bool,
    ) -> Self {
        Self {
            id,
            direction,
            local_path,
            remote_path,
            overwrite,
            progress: TransferProgress::new(),
            outcome: std::sync::Mutex::new(TransferOutcome::Running),
            cancel_notify: Notify::new(),
            started_at: Instant::now(),
        }
    }

    fn set_outcome(&self, outcome: TransferOutcome) {
        let mut guard = self.outcome.lock().unwrap_or_else(|err| err.into_inner());
        *guard = outcome;
    }

    fn outcome(&self) -> TransferOutcome {
        self.outcome
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    fn cancel(&self) -> bool {
        if !matches!(self.outcome(), TransferOutcome::Running) || self.progress.is_cancelled() {
            return false;
        }
        self.progress.cancel();
        self.cancel_notify.notify_one();
        true
    }

    fn to_json(&self) -> serde_json::Value {
        let (transferred, total, _cancelled) = self.progress.snapshot();
        let elapsed = self.started_at.elapsed().as_secs_f64();
        let speed = if elapsed > 0.0 {
            transferred as f64 / elapsed
        } else {
            0.0
        };
        let percent = if total > 0 {
            ((transferred.min(total) as f64 / total as f64) * 1000.0).round() / 10.0
        } else {
            0.0
        };
        let remaining_secs = if speed > 0.0 && total > transferred {
            Some(((total - transferred) as f64 / speed).ceil() as u64)
        } else {
            None
        };
        let outcome = self.outcome();
        let status = match &outcome {
            TransferOutcome::Running => {
                if self.progress.is_started() {
                    "running"
                } else {
                    "queued"
                }
            }
            TransferOutcome::Done { .. } => "done",
            TransferOutcome::Failed(_) => "failed",
            TransferOutcome::Cancelled => "cancelled",
        };
        let (files, bytes) = match &outcome {
            TransferOutcome::Done { files, bytes } => (Some(*files), Some(*bytes)),
            _ => (None, None),
        };
        let error = match &outcome {
            TransferOutcome::Failed(error) => Some(error.clone()),
            _ => None,
        };
        json!({
            "transfer_id": self.id,
            "direction": self.direction,
            "status": status,
            "local_path": self.local_path,
            "remote_path": self.remote_path,
            "overwrite": self.overwrite,
            "files": files,
            "bytes": bytes,
            "transferred_bytes": transferred,
            "total_bytes": total,
            "percent": percent,
            "speed_bytes_per_sec": speed.round() as u64,
            "elapsed_secs": elapsed,
            "remaining_secs": remaining_secs,
            "error": error,
        })
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FilePathArgs {
    #[schemars(description = "absolute path on the remote peer")]
    pub path: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileRenameArgs {
    #[schemars(description = "absolute path of the file or directory on the remote peer")]
    pub path: String,
    #[schemars(description = "new name (no path separators)")]
    pub new_name: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileRemoveArgs {
    #[schemars(description = "absolute path of the file or directory on the remote peer")]
    pub path: String,
    #[serde(default)]
    #[schemars(description = "delete a directory and its contents recursively; defaults to false")]
    pub recursive: bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileUploadArgs {
    #[schemars(description = "local path of the file or directory to upload")]
    pub local_path: String,
    #[schemars(
        description = "remote destination path: the file path for a local file, or the directory path for a local directory"
    )]
    pub remote_path: String,
    #[serde(default = "default_overwrite")]
    #[schemars(
        description = "overwrite an existing remote file; defaults to true. If false, an existing target fails the upload"
    )]
    pub overwrite: bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct FileDownloadArgs {
    #[schemars(description = "absolute path of the file or directory on the remote peer")]
    pub remote_path: String,
    #[schemars(
        description = "local destination path: the file path for a remote file, or the directory path for a remote directory"
    )]
    pub local_path: String,
    #[serde(default = "default_overwrite")]
    #[schemars(
        description = "overwrite an existing local target; defaults to true. If false, an existing target fails the download"
    )]
    pub overwrite: bool,
}

fn default_overwrite() -> bool {
    true
}

fn permission(state: &SessionState, permission: Permission) -> bool {
    state
        .permissions
        .get(&(permission as i32))
        .copied()
        .unwrap_or(true)
}

fn state_json(state: &SessionState) -> serde_json::Value {
    let mut value = json!({
        "connected": state.connected,
        "id": state.peer_id,
        "via_relay": state.via_relay,
    });
    if let Some(info) = state.peer_info.as_ref() {
        value["hostname"] = json!(info.hostname);
        value["platform"] = json!(info.platform);
        value["version"] = json!(info.version);
        value["current_display"] = json!(info.current_display);
        value["displays"] = json!(info
            .displays
            .iter()
            .enumerate()
            .map(|(index, display)| json!({
                "index": index,
                "name": display.name,
                "width": display.width,
                "height": display.height,
                "x": display.x,
                "y": display.y,
                "online": display.online,
            }))
            .collect::<Vec<_>>());
        value["permissions"] = json!({
            "keyboard": permission(state, Permission::Keyboard),
            "clipboard": permission(state, Permission::Clipboard),
            "audio": permission(state, Permission::Audio),
            "file": permission(state, Permission::File),
        });
        value["last_clipboard_received"] = json!(state.last_clipboard.is_some());
    }
    if let Some(err) = state.last_error.as_ref() {
        value["last_error"] = json!(err);
    }
    value
}

fn display_of(session: &Session, index: Option<i32>) -> Result<(DisplayInfo, i32), CallToolResult> {
    let resolved = session
        .display_index(index)
        .map_err(|err| tool_error(err.to_string()))?;
    let display = session
        .display(Some(resolved))
        .map_err(|err| tool_error(err.to_string()))?;
    Ok((display, resolved))
}

fn resolve_point(
    x: f64,
    y: f64,
    normalized: bool,
    display: &DisplayInfo,
) -> hbb_common::ResultType<(i32, i32)> {
    if normalized {
        return input::normalized_to_pixels(x, y, display);
    }
    if x.fract() != 0.0 || y.fract() != 0.0 {
        bail!("pixel coordinates must be whole numbers: {x},{y}");
    }
    input::pixel_to_absolute(x as i32, y as i32, display)
}

fn modifiers_or_error(names: &[String]) -> Result<Vec<ControlKey>, CallToolResult> {
    input::modifier_keys(names).map_err(|err| tool_error(err.to_string()))
}

fn mouse_result(sent: &[&str], x: i32, y: i32, display: i32) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(
        json!({ "sent": sent, "x": x, "y": y, "display": display }).to_string(),
    )])
}

#[tool_router(router = tool_router)]
impl McpServer {
    pub fn new() -> Self {
        Self {
            tool_router: Self::tool_router(),
            session: Mutex::new(None),
            last_config: Mutex::new(None),
            file_session: Mutex::new(None),
            command_session: Mutex::new(None),
            transfers: Mutex::new(HashMap::new()),
            transfer_semaphore: Arc::new(Semaphore::new(2)),
        }
    }

    async fn session(&self) -> Result<Arc<Session>, CallToolResult> {
        let mut guard = self.session.lock().await;
        let Some(session) = guard.as_ref().cloned() else {
            return Err(tool_error("not connected: call desktop_connect first"));
        };
        let state = session.state();
        if state.connected {
            return Ok(session);
        }
        *guard = None;
        Err(tool_error(match state.last_error {
            Some(reason) => format!("not connected: {reason}"),
            None => "not connected: call desktop_connect first".to_owned(),
        }))
    }

    async fn file_session(&self) -> Result<Arc<FileSession>, CallToolResult> {
        if let Some(existing) = self.file_session.lock().await.as_ref().cloned() {
            if existing.is_alive() {
                return Ok(existing);
            }
        }
        let cfg = match self.last_config.lock().await.clone() {
            Some(cfg) => cfg,
            None => return Err(tool_error("not connected: call desktop_connect first")),
        };
        let session = match FileSession::connect(cfg).await {
            Ok(session) => Arc::new(session),
            Err(err) => {
                return Err(tool_error(format!(
                    "file transfer connection failed: {err}"
                )))
            }
        };
        *self.file_session.lock().await = Some(session.clone());
        Ok(session)
    }

    async fn command_session(&self) -> Result<Arc<CommandSession>, CallToolResult> {
        let session = self.session().await?;
        if !peer_supports_command(session.state().peer_info.as_ref()) {
            return Err(tool_error(
                "peer does not support remote command execution; upgrade RustDesk on the peer",
            ));
        }
        if let Some(existing) = self.command_session.lock().await.as_ref().cloned() {
            if existing.is_alive() {
                return Ok(existing);
            }
        }
        let cfg = match self.last_config.lock().await.clone() {
            Some(cfg) => cfg,
            None => return Err(tool_error("not connected: call desktop_connect first")),
        };
        let session = match CommandSession::connect(cfg).await {
            Ok(session) => Arc::new(session),
            Err(err) => {
                return Err(tool_error(format!(
                    "command execution connection failed: {err}"
                )))
            }
        };
        *self.command_session.lock().await = Some(session.clone());
        Ok(session)
    }

    async fn start_transfer(
        &self,
        direction: &'static str,
        local_path: String,
        remote_path: String,
        overwrite: bool,
    ) -> CallToolResult {
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let id = Uuid::new_v4().to_string();
        let entry = Arc::new(TransferEntry::new(
            id.clone(),
            direction,
            local_path.clone(),
            remote_path.clone(),
            overwrite,
        ));
        let state = entry.to_json();
        {
            let mut transfers = self.transfers.lock().await;
            const MAX_TRANSFER_HISTORY: usize = 100;
            if transfers.len() >= MAX_TRANSFER_HISTORY {
                let mut finished: Vec<(Instant, String)> = transfers
                    .iter()
                    .filter(|(_, entry)| !matches!(entry.outcome(), TransferOutcome::Running))
                    .map(|(id, entry)| (entry.started_at, id.clone()))
                    .collect();
                finished.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                for (_, finished_id) in finished {
                    if transfers.len() < MAX_TRANSFER_HISTORY {
                        break;
                    }
                    transfers.remove(&finished_id);
                }
            }
            transfers.insert(id, entry.clone());
        }
        let task_entry = entry;
        let semaphore = self.transfer_semaphore.clone();
        tokio::spawn(async move {
            let permit = tokio::select! {
                permit = semaphore.clone().acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => {
                        task_entry.set_outcome(TransferOutcome::Failed(
                            "transfer queue is closed".to_owned(),
                        ));
                        return;
                    }
                },
                _ = task_entry.cancel_notify.notified() => {
                    task_entry.set_outcome(TransferOutcome::Cancelled);
                    return;
                }
            };
            if task_entry.progress.is_cancelled() {
                drop(permit);
                task_entry.set_outcome(TransferOutcome::Cancelled);
                return;
            }
            task_entry.progress.mark_started();
            let result = if direction == "upload" {
                session
                    .upload_with_progress(
                        &local_path,
                        &remote_path,
                        overwrite,
                        Some(&task_entry.progress),
                    )
                    .await
            } else {
                session
                    .download_with_progress(
                        &remote_path,
                        &local_path,
                        overwrite,
                        Some(&task_entry.progress),
                    )
                    .await
            };
            drop(permit);
            let outcome = match result {
                Ok(report) => {
                    if task_entry.progress.is_cancelled() {
                        TransferOutcome::Cancelled
                    } else {
                        TransferOutcome::Done {
                            files: report.files,
                            bytes: report.bytes,
                        }
                    }
                }
                Err(err) => {
                    if task_entry.progress.is_cancelled() {
                        TransferOutcome::Cancelled
                    } else {
                        TransferOutcome::Failed(err.to_string())
                    }
                }
            };
            task_entry.set_outcome(outcome);
        });
        CallToolResult::success(vec![ContentBlock::text(state.to_string())])
    }

    pub fn tool_names() -> Vec<String> {
        let mut names: Vec<String> = Self::tool_router()
            .list_all()
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect();
        names.sort();
        names
    }

    #[tool(
        name = "desktop_connect",
        description = "Connect to a remote RustDesk peer; every other tool requires an open connection."
    )]
    async fn desktop_connect(&self, Parameters(args): Parameters<ConnectArgs>) -> CallToolResult {
        let mut guard = self.session.lock().await;
        if let Some(session) = guard.as_ref() {
            let state = session.state();
            if state.connected {
                return tool_error(format!(
                    "already connected to {}; call desktop_disconnect first",
                    state.peer_id
                ));
            }
        }
        *guard = None;
        drop(guard);

        let rendezvous_server = args.rendezvous_server.unwrap_or_else(|| {
            hbb_common::config::RENDEZVOUS_SERVERS
                .first()
                .copied()
                .unwrap_or_default()
                .to_owned()
        });
        let rendezvous_key = args
            .rendezvous_key
            .unwrap_or_else(|| hbb_common::config::RS_PUB_KEY.to_owned());
        let cfg = SessionConfig {
            peer_id: args.id,
            password: args.password,
            rendezvous_server,
            rendezvous_key,
            force_relay: args.relay,
        };
        let session = match Session::connect(cfg.clone()).await {
            Ok(session) => session,
            Err(err) => return tool_error(err.to_string()),
        };
        let value = state_json(&session.state());
        *self.last_config.lock().await = Some(cfg);
        *self.file_session.lock().await = None;
        *self.command_session.lock().await = None;
        *self.session.lock().await = Some(Arc::new(session));
        CallToolResult::success(vec![ContentBlock::text(value.to_string())])
    }

    #[tool(
        name = "desktop_disconnect",
        description = "Close the current remote desktop session."
    )]
    async fn desktop_disconnect(&self) -> CallToolResult {
        *self.last_config.lock().await = None;
        let running: Vec<Arc<TransferEntry>> = {
            let transfers = self.transfers.lock().await;
            transfers.values().cloned().collect()
        };
        for entry in running {
            entry.progress.cancel();
        }
        self.transfers.lock().await.clear();
        drop(self.file_session.lock().await.take());
        drop(self.command_session.lock().await.take());
        let session = self.session.lock().await.take();
        let Some(session) = session else {
            return tool_error("not connected");
        };
        if let Err(err) = session.close().await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "disconnected": true }).to_string(),
        )])
    }

    #[tool(
        name = "desktop_state",
        description = "Report connection state, displays and permissions of the remote desktop."
    )]
    async fn desktop_state(&self) -> CallToolResult {
        let mut guard = self.session.lock().await;
        let Some(session) = guard.as_ref().cloned() else {
            return CallToolResult::success(vec![ContentBlock::text(
                json!({ "connected": false }).to_string(),
            )]);
        };
        let state = session.state();
        if !state.connected {
            *guard = None;
        }
        CallToolResult::success(vec![ContentBlock::text(state_json(&state).to_string())])
    }

    #[tool(
        name = "desktop_screenshot",
        description = "Capture a PNG screenshot of a display of the remote desktop."
    )]
    async fn desktop_screenshot(
        &self,
        Parameters(args): Parameters<ScreenshotArgs>,
    ) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let display = match session.display(args.display) {
            Ok(display) => display,
            Err(err) => return tool_error(err.to_string()),
        };
        let png = match session.screenshot(args.display, 15000).await {
            Ok(png) => png,
            Err(err) => return tool_error(err.to_string()),
        };
        if let Some(path) = args.save_path.as_deref() {
            if let Err(err) = tokio::fs::write(path, &png).await {
                return tool_error(format!("failed to write {path}: {err}"));
            }
        }
        let index = match args.display {
            Some(index) => index,
            None => session
                .state()
                .peer_info
                .as_ref()
                .map(|info| info.current_display)
                .unwrap_or(0),
        };
        let meta = json!({
            "display": index,
            "width": display.width,
            "height": display.height,
            "bytes": png.len(),
            "saved_to": args.save_path,
        });
        CallToolResult::success(vec![
            ContentBlock::text(meta.to_string()),
            ContentBlock::image(STANDARD.encode(&png), "image/png"),
        ])
    }

    #[tool(
        name = "mouse_move",
        description = "Move the mouse pointer to a point on the remote display."
    )]
    async fn mouse_move(&self, Parameters(args): Parameters<MousePointArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let (display, index) = match display_of(&session, args.display) {
            Ok(value) => value,
            Err(error) => return error,
        };
        let (x, y) = match resolve_point(args.x, args.y, args.normalized, &display) {
            Ok(point) => point,
            Err(err) => return tool_error(err.to_string()),
        };
        let modifiers = match modifiers_or_error(&args.modifiers) {
            Ok(modifiers) => modifiers,
            Err(error) => return error,
        };
        if let Err(err) = session
            .send_mouse_with_modifiers(
                input::mouse_mask(input::MOUSE_TYPE_MOVE, 0),
                x,
                y,
                modifiers,
            )
            .await
        {
            return tool_error(err.to_string());
        }
        mouse_result(&["move"], x, y, index)
    }

    #[tool(
        name = "mouse_click",
        description = "Click a mouse button at a point on the remote display."
    )]
    async fn mouse_click(&self, Parameters(args): Parameters<MouseClickArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let (display, index) = match display_of(&session, args.display) {
            Ok(value) => value,
            Err(error) => return error,
        };
        let (x, y) = match resolve_point(args.x, args.y, args.normalized, &display) {
            Ok(point) => point,
            Err(err) => return tool_error(err.to_string()),
        };
        let button = match input::button_mask(&args.button) {
            Ok(button) => button,
            Err(err) => return tool_error(err.to_string()),
        };
        let modifiers = match modifiers_or_error(&args.modifiers) {
            Ok(modifiers) => modifiers,
            Err(error) => return error,
        };
        for mask in [
            input::mouse_mask(input::MOUSE_TYPE_MOVE, 0),
            input::mouse_mask(input::MOUSE_TYPE_DOWN, button),
            input::mouse_mask(input::MOUSE_TYPE_UP, button),
        ] {
            if let Err(err) = session
                .send_mouse_with_modifiers(mask, x, y, modifiers.clone())
                .await
            {
                return tool_error(err.to_string());
            }
        }
        mouse_result(&["move", "down", "up"], x, y, index)
    }

    #[tool(
        name = "mouse_double_click",
        description = "Double-click a mouse button at a point on the remote display."
    )]
    async fn mouse_double_click(
        &self,
        Parameters(args): Parameters<MouseClickArgs>,
    ) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let (display, index) = match display_of(&session, args.display) {
            Ok(value) => value,
            Err(error) => return error,
        };
        let (x, y) = match resolve_point(args.x, args.y, args.normalized, &display) {
            Ok(point) => point,
            Err(err) => return tool_error(err.to_string()),
        };
        let button = match input::button_mask(&args.button) {
            Ok(button) => button,
            Err(err) => return tool_error(err.to_string()),
        };
        let down = input::mouse_mask(input::MOUSE_TYPE_DOWN, button);
        let up = input::mouse_mask(input::MOUSE_TYPE_UP, button);
        let modifiers = match modifiers_or_error(&args.modifiers) {
            Ok(modifiers) => modifiers,
            Err(error) => return error,
        };
        for mask in [
            input::mouse_mask(input::MOUSE_TYPE_MOVE, 0),
            down,
            up,
            down,
            up,
        ] {
            if let Err(err) = session
                .send_mouse_with_modifiers(mask, x, y, modifiers.clone())
                .await
            {
                return tool_error(err.to_string());
            }
        }
        mouse_result(&["move", "down", "up", "down", "up"], x, y, index)
    }

    #[tool(
        name = "mouse_drag",
        description = "Drag with a mouse button from one point to another on the remote display."
    )]
    async fn mouse_drag(&self, Parameters(args): Parameters<MouseDragArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let (display, index) = match display_of(&session, args.display) {
            Ok(value) => value,
            Err(error) => return error,
        };
        let (from_x, from_y) = match resolve_point(args.x1, args.y1, args.normalized, &display) {
            Ok(point) => point,
            Err(err) => return tool_error(err.to_string()),
        };
        let (to_x, to_y) = match resolve_point(args.x2, args.y2, args.normalized, &display) {
            Ok(point) => point,
            Err(err) => return tool_error(err.to_string()),
        };
        let button = match input::button_mask(&args.button) {
            Ok(button) => button,
            Err(err) => return tool_error(err.to_string()),
        };
        let down = input::mouse_mask(input::MOUSE_TYPE_DOWN, button);
        let up = input::mouse_mask(input::MOUSE_TYPE_UP, button);
        let move_mask = input::mouse_mask(input::MOUSE_TYPE_MOVE, 0);
        let modifiers = match modifiers_or_error(&args.modifiers) {
            Ok(modifiers) => modifiers,
            Err(error) => return error,
        };
        for (mask, x, y) in [
            (move_mask, from_x, from_y),
            (down, from_x, from_y),
            (move_mask, to_x, to_y),
            (up, to_x, to_y),
        ] {
            if let Err(err) = session
                .send_mouse_with_modifiers(mask, x, y, modifiers.clone())
                .await
            {
                return tool_error(err.to_string());
            }
        }
        mouse_result(&["move", "down", "move", "up"], to_x, to_y, index)
    }

    #[tool(
        name = "mouse_scroll",
        description = "Scroll the mouse wheel at a point on the remote display."
    )]
    async fn mouse_scroll(&self, Parameters(args): Parameters<MouseScrollArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let (display, index) = match display_of(&session, args.display) {
            Ok(value) => value,
            Err(error) => return error,
        };
        let (x, y) = match resolve_point(args.x, args.y, args.normalized, &display) {
            Ok(point) => point,
            Err(err) => return tool_error(err.to_string()),
        };
        let direction = match args.direction.to_ascii_lowercase().as_str() {
            "up" => input::ScrollDirection::Up,
            "down" => input::ScrollDirection::Down,
            "left" => input::ScrollDirection::Left,
            "right" => input::ScrollDirection::Right,
            other => return tool_error(format!("unknown scroll direction: {other}")),
        };
        let (dx, dy) = match input::scroll_delta(direction, args.amount) {
            Ok(delta) => delta,
            Err(err) => return tool_error(err.to_string()),
        };
        let modifiers = match modifiers_or_error(&args.modifiers) {
            Ok(modifiers) => modifiers,
            Err(error) => return error,
        };
        if let Err(err) = session
            .send_mouse_with_modifiers(
                input::mouse_mask(input::MOUSE_TYPE_MOVE, 0),
                x,
                y,
                modifiers.clone(),
            )
            .await
        {
            return tool_error(err.to_string());
        }
        if let Err(err) = session
            .send_mouse_with_modifiers(
                input::mouse_mask(input::MOUSE_TYPE_WHEEL, 0),
                dx,
                dy,
                modifiers,
            )
            .await
        {
            return tool_error(err.to_string());
        }
        mouse_result(&["move", "wheel"], x, y, index)
    }

    #[tool(
        name = "key_press",
        description = "Press and release a key combination on the remote desktop."
    )]
    async fn key_press(&self, Parameters(args): Parameters<KeyComboArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let platform = session
            .state()
            .peer_info
            .as_ref()
            .map(|info| info.platform.clone())
            .unwrap_or_else(|| "Windows".to_owned());
        let events = match input::key_events_for_combo(&args.keys, &platform) {
            Ok(events) => events,
            Err(err) => return tool_error(err.to_string()),
        };
        let sent = events.len();
        for event in events {
            if let Err(err) = session.send_key(event).await {
                return tool_error(err.to_string());
            }
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "sent": sent, "keys": args.keys }).to_string(),
        )])
    }

    #[tool(
        name = "key_down",
        description = "Hold down a key on the remote desktop."
    )]
    async fn key_down(&self, Parameters(args): Parameters<KeyNameArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let events = match input::key_events_for_name(&args.key, input::KeyAction::Down) {
            Ok(events) => events,
            Err(err) => return tool_error(err.to_string()),
        };
        for event in events {
            if let Err(err) = session.send_key(event).await {
                return tool_error(err.to_string());
            }
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "sent": 1, "key": args.key }).to_string(),
        )])
    }

    #[tool(name = "key_up", description = "Release a key on the remote desktop.")]
    async fn key_up(&self, Parameters(args): Parameters<KeyNameArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let events = match input::key_events_for_name(&args.key, input::KeyAction::Up) {
            Ok(events) => events,
            Err(err) => return tool_error(err.to_string()),
        };
        for event in events {
            if let Err(err) = session.send_key(event).await {
                return tool_error(err.to_string());
            }
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "sent": 1, "key": args.key }).to_string(),
        )])
    }

    #[tool(name = "type_text", description = "Type text on the remote desktop.")]
    async fn type_text(&self, Parameters(args): Parameters<TypeTextArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let chars = args.text.chars().count();
        if let Err(err) = session.type_text(&args.text).await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "sent": true, "chars": chars }).to_string(),
        )])
    }

    #[tool(
        name = "paste_text",
        description = "Put text on the remote clipboard and paste it with Ctrl+V (Command+V on macOS). Prefer this over type_text for long text, code and CJK. It replaces the remote clipboard and delivery is not acknowledged; verify the result with desktop_screenshot before submitting."
    )]
    async fn paste_text(&self, Parameters(args): Parameters<PasteTextArgs>) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let chars = args.text.chars().count();
        let bytes = args.text.len();
        if let Err(err) = session.paste_text(&args.text).await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "pasted": true, "chars": chars, "bytes": bytes }).to_string(),
        )])
    }

    #[tool(
        name = "clipboard_set",
        description = "Send text to the clipboard of the remote desktop."
    )]
    async fn clipboard_set(
        &self,
        Parameters(args): Parameters<ClipboardSetArgs>,
    ) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let bytes = args.text.len();
        if let Err(err) = session.set_clipboard(&args.text).await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "sent": true, "bytes": bytes }).to_string(),
        )])
    }

    #[tool(
        name = "clipboard_get",
        description = "Read the latest text the remote peer pushed to the clipboard."
    )]
    async fn clipboard_get(&self) -> CallToolResult {
        let session = match self.session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        match session.state().last_clipboard {
            Some(text) => CallToolResult::success(vec![ContentBlock::text(
                json!({ "text": text }).to_string(),
            )]),
            None => tool_error(
                "no clipboard content received yet; the peer pushes clipboard changes automatically",
            ),
        }
    }

    #[tool(
        name = "file_list",
        description = "List a directory on the remote peer. Uses a separate file-transfer connection opened automatically with the current desktop_connect credentials."
    )]
    async fn file_list(&self, Parameters(args): Parameters<FileListArgs>) -> CallToolResult {
        if matches!(args.limit, Some(0)) {
            return tool_error("limit must be >= 1");
        }
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let path = args.path.unwrap_or_default();
        let dir = match session.list_dir(&path, args.include_hidden).await {
            Ok(dir) => dir,
            Err(err) => return tool_error(err.to_string()),
        };
        let offset = args.offset.unwrap_or(0);
        let (entries, total, truncated, next_offset, has_more) =
            files::filter_entries(&dir.entries, args.keyword.as_deref(), offset, args.limit);
        let entries: Vec<serde_json::Value> = entries
            .iter()
            .map(|entry| {
                json!({
                    "name": entry.name,
                    "type": files::entry_kind(entry),
                    "is_dir": files::is_dir_entry(entry),
                    "size": entry.size,
                    "modified_time": entry.modified_time,
                    "hidden": entry.is_hidden,
                })
            })
            .collect();
        let meta = json!({
            "path": dir.path,
            "offset": offset,
            "count": entries.len(),
            "total": total,
            "truncated": truncated,
            "next_offset": next_offset,
            "has_more": has_more,
            "entries": entries,
        });
        CallToolResult::success(vec![ContentBlock::text(meta.to_string())])
    }

    #[tool(
        name = "file_mkdir",
        description = "Create a directory on the remote peer (including missing parent directories)."
    )]
    async fn file_mkdir(&self, Parameters(args): Parameters<FilePathArgs>) -> CallToolResult {
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        if let Err(err) = session.mkdir(&args.path).await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "created": args.path }).to_string(),
        )])
    }

    #[tool(
        name = "file_rename",
        description = "Rename a file or directory on the remote peer."
    )]
    async fn file_rename(&self, Parameters(args): Parameters<FileRenameArgs>) -> CallToolResult {
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        if let Err(err) = session.rename(&args.path, &args.new_name).await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "renamed": args.path, "new_name": args.new_name }).to_string(),
        )])
    }

    #[tool(
        name = "file_remove",
        description = "Delete a file or directory on the remote peer; directories need recursive=true to remove their contents."
    )]
    async fn file_remove(&self, Parameters(args): Parameters<FileRemoveArgs>) -> CallToolResult {
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        if let Err(err) = session.remove(&args.path, args.recursive).await {
            return tool_error(err.to_string());
        }
        CallToolResult::success(vec![ContentBlock::text(
            json!({ "removed": args.path, "recursive": args.recursive }).to_string(),
        )])
    }

    #[tool(
        name = "file_upload",
        description = "Start uploading a local file or directory to the remote peer over a RustDesk file-transfer connection. Returns a transfer_id immediately; poll file_transfer_state for progress. remote_path is the exact destination path (file path or directory path)."
    )]
    async fn file_upload(&self, Parameters(args): Parameters<FileUploadArgs>) -> CallToolResult {
        self.start_transfer("upload", args.local_path, args.remote_path, args.overwrite)
            .await
    }

    #[tool(
        name = "file_download",
        description = "Start downloading a remote file or directory to the local machine over a RustDesk file-transfer connection. Returns a transfer_id immediately; poll file_transfer_state for progress. local_path is the exact destination path (file path or directory path)."
    )]
    async fn file_download(
        &self,
        Parameters(args): Parameters<FileDownloadArgs>,
    ) -> CallToolResult {
        self.start_transfer(
            "download",
            args.local_path,
            args.remote_path,
            args.overwrite,
        )
        .await
    }

    #[tool(
        name = "file_transfer_wait",
        description = "Wait for a file transfer to finish or until timeout_ms elapses (default 30000, max 300000). Returns the current transfer state and timed_out."
    )]
    async fn file_transfer_wait(
        &self,
        Parameters(args): Parameters<TransferWaitArgs>,
    ) -> CallToolResult {
        let timeout_ms = args.timeout_ms.unwrap_or(30_000).min(300_000);
        let deadline = Instant::now() + std::time::Duration::from_millis(timeout_ms);
        loop {
            let entry = {
                let transfers = self.transfers.lock().await;
                match transfers.get(&args.transfer_id) {
                    Some(entry) => entry.clone(),
                    None => return tool_error(format!("transfer not found: {}", args.transfer_id)),
                }
            };
            let running = matches!(entry.outcome(), TransferOutcome::Running);
            let now = Instant::now();
            if !running || now >= deadline {
                let mut state = entry.to_json();
                state["timed_out"] = json!(!running);
                return CallToolResult::success(vec![ContentBlock::text(state.to_string())]);
            }
            let wait = deadline
                .saturating_duration_since(now)
                .min(std::time::Duration::from_millis(100));
            tokio::time::sleep(wait).await;
        }
    }

    #[tool(
        name = "file_read_text",
        description = "Read a small UTF-8 text file from the remote peer (default max_bytes 1048576, max 4194304) and return its text."
    )]
    async fn file_read_text(
        &self,
        Parameters(args): Parameters<FileTextReadArgs>,
    ) -> CallToolResult {
        let max_bytes = args.max_bytes.unwrap_or(1_048_576);
        if max_bytes == 0 || max_bytes > 4_194_304 {
            return tool_error("max_bytes must be between 1 and 4194304");
        }
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let _permit = match self.transfer_semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => return tool_error("transfer queue is closed"),
        };
        match session.read_text(&args.path, max_bytes).await {
            Ok(text) => CallToolResult::success(vec![ContentBlock::text(
                json!({ "path": args.path, "bytes": text.len(), "text": text }).to_string(),
            )]),
            Err(err) => tool_error(err.to_string()),
        }
    }

    #[tool(
        name = "file_write_text",
        description = "Write UTF-8 text to a remote file (max 1 MiB). Does not overwrite an existing remote file unless overwrite is true; failed writes keep the original file."
    )]
    async fn file_write_text(
        &self,
        Parameters(args): Parameters<FileTextWriteArgs>,
    ) -> CallToolResult {
        if args.text.len() > files::MAX_TEXT_WRITE_BYTES {
            return tool_error(format!(
                "text is {} bytes, larger than {} bytes",
                args.text.len(),
                files::MAX_TEXT_WRITE_BYTES
            ));
        }
        let session = match self.file_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let _permit = match self.transfer_semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => return tool_error("transfer queue is closed"),
        };
        match session
            .write_text(&args.path, &args.text, args.overwrite)
            .await
        {
            Ok(report) => CallToolResult::success(vec![ContentBlock::text(
                json!({
                    "written": true,
                    "path": args.path,
                    "bytes": args.text.len(),
                    "overwrite": args.overwrite,
                    "files": report.files,
                })
                .to_string(),
            )]),
            Err(err) => tool_error(err.to_string()),
        }
    }

    #[tool(
        name = "file_transfer_state",
        description = "Report progress, speed and status of a file transfer task, or list all tasks when transfer_id is omitted."
    )]
    async fn file_transfer_state(
        &self,
        Parameters(args): Parameters<TransferIdArgs>,
    ) -> CallToolResult {
        let value = {
            let transfers = self.transfers.lock().await;
            match args.transfer_id {
                Some(id) => match transfers.get(&id) {
                    Some(entry) => entry.to_json(),
                    None => return tool_error(format!("transfer not found: {id}")),
                },
                None => {
                    let mut entries: Vec<Arc<TransferEntry>> =
                        transfers.values().cloned().collect();
                    entries.sort_by(|a, b| {
                        a.started_at
                            .cmp(&b.started_at)
                            .then_with(|| a.id.cmp(&b.id))
                    });
                    let items: Vec<serde_json::Value> =
                        entries.iter().map(|entry| entry.to_json()).collect();
                    json!({ "transfers": items, "count": items.len() })
                }
            }
        };
        CallToolResult::success(vec![ContentBlock::text(value.to_string())])
    }

    #[tool(
        name = "file_transfer_cancel",
        description = "Request cancellation of one file transfer task, or all running tasks when transfer_id is omitted."
    )]
    async fn file_transfer_cancel(
        &self,
        Parameters(args): Parameters<TransferIdArgs>,
    ) -> CallToolResult {
        match args.transfer_id {
            Some(id) => {
                let entry = {
                    let transfers = self.transfers.lock().await;
                    transfers.get(&id).cloned()
                };
                let Some(entry) = entry else {
                    return tool_error(format!("transfer not found: {id}"));
                };
                let requested = entry.cancel();
                CallToolResult::success(vec![ContentBlock::text(
                    json!({
                        "transfer_id": id,
                        "cancel_requested": requested,
                        "state": entry.to_json(),
                    })
                    .to_string(),
                )])
            }
            None => {
                let entries: Vec<Arc<TransferEntry>> = {
                    let transfers = self.transfers.lock().await;
                    transfers.values().cloned().collect()
                };
                let cancelled: Vec<String> = entries
                    .iter()
                    .filter(|entry| entry.cancel())
                    .map(|entry| entry.id.clone())
                    .collect();
                CallToolResult::success(vec![ContentBlock::text(
                    json!({ "cancel_requested": cancelled, "count": cancelled.len() }).to_string(),
                )])
            }
        }
    }

    #[tool(
        name = "command_exec",
        description = "Execute a one-shot shell command on the remote peer and return its exit code, stdout and stderr."
    )]
    async fn command_exec(&self, Parameters(args): Parameters<CommandExecArgs>) -> CallToolResult {
        let session = match self.command_session().await {
            Ok(session) => session,
            Err(error) => return error,
        };
        let output = match session
            .execute(&args.command, args.cwd.as_deref(), args.timeout_ms)
            .await
        {
            Ok(output) => output,
            Err(err) => return tool_error(err.to_string()),
        };
        match serde_json::to_string(&output) {
            Ok(body) => CallToolResult::success(vec![ContentBlock::text(body)]),
            Err(err) => tool_error(format!("failed to serialize command output: {err}")),
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for McpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(rmcp::model::Implementation::new(
                "rustdesk-mcp",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(INSTRUCTIONS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_names_are_the_p1_surface() {
        let names = McpServer::tool_names();
        assert_eq!(
            names,
            vec![
                "clipboard_get",
                "clipboard_set",
                "command_exec",
                "desktop_connect",
                "desktop_disconnect",
                "desktop_screenshot",
                "desktop_state",
                "file_download",
                "file_list",
                "file_mkdir",
                "file_read_text",
                "file_remove",
                "file_rename",
                "file_transfer_cancel",
                "file_transfer_state",
                "file_transfer_wait",
                "file_upload",
                "file_write_text",
                "key_down",
                "key_press",
                "key_up",
                "mouse_click",
                "mouse_double_click",
                "mouse_drag",
                "mouse_move",
                "mouse_scroll",
                "paste_text",
                "type_text",
            ]
        );
    }

    #[test]
    fn server_info_reports_this_crate() {
        use rmcp::ServerHandler;
        let info = McpServer::new().get_info();
        assert_eq!(info.server_info.name, "rustdesk-mcp");
        assert_eq!(info.server_info.version, env!("CARGO_PKG_VERSION"));
    }

    fn text_of(result: &CallToolResult) -> String {
        match &result.content[0] {
            ContentBlock::Text(text) => text.text.clone(),
            other => panic!("expected text content, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn command_exec_without_session_reports_not_connected() {
        let result = McpServer::new()
            .command_exec(Parameters(CommandExecArgs {
                command: "echo hi".to_owned(),
                cwd: None,
                timeout_ms: None,
            }))
            .await;
        assert!(text_of(&result).contains("not connected: call desktop_connect first"));
    }

    #[tokio::test]
    async fn command_exec_checks_peer_feature_before_connecting() {
        let server = McpServer::new();
        *server.session.lock().await = Some(Arc::new(Session::with_peer_info_for_test(Some(
            PeerInfo::default(),
        ))));
        *server.last_config.lock().await = Some(SessionConfig {
            peer_id: "1".to_owned(),
            password: String::new(),
            rendezvous_server: "127.0.0.1:1".to_owned(),
            rendezvous_key: String::new(),
            force_relay: false,
        });
        let result = server
            .command_exec(Parameters(CommandExecArgs {
                command: "echo hi".to_owned(),
                cwd: None,
                timeout_ms: None,
            }))
            .await;
        let text = text_of(&result);
        assert!(
            text.contains("does not support remote command"),
            "text: {text}"
        );
        assert!(server.command_session.lock().await.is_none());
    }

    #[test]
    fn peer_supports_command_requires_feature_flag() {
        use base::message_proto::{Features, PeerInfo};
        assert!(!peer_supports_command(None));
        let no_features = PeerInfo::default();
        assert!(!peer_supports_command(Some(&no_features)));
        let unsupported = PeerInfo {
            features: Some(Features {
                command: false,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        assert!(!peer_supports_command(Some(&unsupported)));
        let supported = PeerInfo {
            features: Some(Features {
                command: true,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        assert!(peer_supports_command(Some(&supported)));
    }

    #[tokio::test]
    async fn desktop_state_reports_disconnected_without_session() {
        let result = McpServer::new().desktop_state().await;
        assert_eq!(result.is_error, Some(false));
        assert_eq!(text_of(&result), "{\"connected\":false}");
    }

    #[tokio::test]
    async fn clipboard_get_without_session_reports_not_connected() {
        let result = McpServer::new().clipboard_get().await;
        assert!(text_of(&result).contains("not connected: call desktop_connect first"));
    }

    #[tokio::test]
    async fn paste_text_without_session_reports_not_connected() {
        let result = McpServer::new()
            .paste_text(Parameters(PasteTextArgs {
                text: "hello".to_owned(),
            }))
            .await;
        assert!(text_of(&result).contains("not connected: call desktop_connect first"));
    }

    #[tokio::test]
    async fn clipboard_set_without_session_reports_not_connected() {
        let result = McpServer::new()
            .clipboard_set(Parameters(ClipboardSetArgs {
                text: "hello".to_owned(),
            }))
            .await;
        assert!(text_of(&result).contains("not connected: call desktop_connect first"));
    }

    #[tokio::test]
    async fn desktop_disconnect_without_session_reports_not_connected() {
        let result = McpServer::new().desktop_disconnect().await;
        assert_eq!(text_of(&result), "not connected");
    }

    #[tokio::test]
    async fn file_list_without_session_reports_not_connected() {
        let result = McpServer::new()
            .file_list(Parameters(FileListArgs {
                path: None,
                include_hidden: false,
                keyword: None,
                offset: None,
                limit: None,
            }))
            .await;
        assert!(text_of(&result).contains("not connected: call desktop_connect first"));
    }

    #[tokio::test]
    async fn file_upload_without_session_reports_not_connected() {
        let result = McpServer::new()
            .file_upload(Parameters(FileUploadArgs {
                local_path: "/tmp/a".to_owned(),
                remote_path: "/tmp/a".to_owned(),
                overwrite: true,
            }))
            .await;
        assert!(text_of(&result).contains("not connected: call desktop_connect first"));
    }

    #[tokio::test]
    async fn file_transfer_state_without_transfers_is_empty() {
        let result = McpServer::new()
            .file_transfer_state(Parameters(TransferIdArgs { transfer_id: None }))
            .await;
        let text = text_of(&result);
        assert!(text.contains("\"count\":0"));
        assert!(text.contains("\"transfers\":[]"));
    }

    #[tokio::test]
    async fn file_transfer_cancel_without_transfers_is_empty() {
        let result = McpServer::new()
            .file_transfer_cancel(Parameters(TransferIdArgs { transfer_id: None }))
            .await;
        let text = text_of(&result);
        assert!(text.contains("\"count\":0"));
        assert!(text.contains("\"cancel_requested\":[]"));
    }

    #[tokio::test]
    async fn file_transfer_wait_unknown_reports_not_found() {
        let result = McpServer::new()
            .file_transfer_wait(Parameters(TransferWaitArgs {
                transfer_id: "missing".to_owned(),
                timeout_ms: Some(100),
            }))
            .await;
        assert!(text_of(&result).contains("transfer not found: missing"));
    }

    #[tokio::test]
    async fn file_text_tools_without_session_report_not_connected() {
        let read = McpServer::new()
            .file_read_text(Parameters(FileTextReadArgs {
                path: "/tmp/a".to_owned(),
                max_bytes: None,
            }))
            .await;
        assert!(text_of(&read).contains("not connected: call desktop_connect first"));
        let write = McpServer::new()
            .file_write_text(Parameters(FileTextWriteArgs {
                path: "/tmp/a".to_owned(),
                text: "hi".to_owned(),
                overwrite: true,
            }))
            .await;
        assert!(text_of(&write).contains("not connected: call desktop_connect first"));
    }
}
