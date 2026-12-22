use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use base::{
    fs::{
        self, can_enable_overwrite_detection, download::validate_download_name, DataSource,
        DigestCheckResult, JobType, TransferJob,
    },
    message_proto::{
        file_action, file_response, file_transfer_send_confirm_request, message, misc, FileAction,
        FileDirCreate, FileDirectory, FileEntry, FileRemoveDir, FileRemoveFile, FileRename,
        FileResponse, FileTransferCancel, FileTransferDigest, FileTransferSendConfirmRequest,
        FileType, Message, Misc, ReadAllFiles, ReadDir,
    },
};
use hbb_common::{
    anyhow::{anyhow, bail},
    config::READ_TIMEOUT,
    get_version_number, log,
    protobuf::Message as _,
    timeout,
    uuid::Uuid,
    ResultType, Stream,
};
use tokio::sync::{mpsc, oneshot};

use crate::{
    rendezvous,
    session::{self, SessionConfig},
};

const IDLE_TIMEOUT_MS: u64 = 60_000;
const INITIAL_DIR_TIMEOUT_MS: u64 = 3_000;
pub const MAX_TEXT_WRITE_BYTES: usize = 1_048_576;

pub struct FileSession {
    tx: mpsc::Sender<Command>,
    alive: Arc<AtomicBool>,
    peer_is_windows: bool,
    overwrite_detection: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferReport {
    pub files: usize,
    pub bytes: u64,
}

#[derive(Default)]
pub struct TransferProgress {
    cancelled: AtomicBool,
    started: AtomicBool,
    transferred: AtomicU64,
    total: AtomicU64,
}

impl TransferProgress {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub fn mark_started(&self) {
        self.started.store(true, Ordering::SeqCst);
    }

    pub fn is_started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    pub fn set_total(&self, total: u64) {
        self.total.store(total, Ordering::SeqCst);
    }

    pub fn add_transferred(&self, bytes: u64) {
        self.transferred.fetch_add(bytes, Ordering::SeqCst);
    }

    pub fn snapshot(&self) -> (u64, u64, bool) {
        (
            self.transferred.load(Ordering::SeqCst),
            self.total.load(Ordering::SeqCst),
            self.cancelled.load(Ordering::SeqCst),
        )
    }
}

enum TransferEvent {
    Message(Box<Message>),
    Closed(String),
}

enum Command {
    Send {
        msg: Box<Message>,
        reply: oneshot::Sender<ResultType<()>>,
    },
    RegisterTransfer {
        id: i32,
        events: mpsc::UnboundedSender<TransferEvent>,
    },
    UnregisterTransfer {
        id: i32,
    },
    Control(ControlCommand),
    Shutdown,
}

enum ControlCommand {
    ListDir {
        path: String,
        include_hidden: bool,
        reply: oneshot::Sender<ResultType<FileDirectory>>,
    },
    FileOp {
        action: FileAction,
        expected_id: i32,
        reply: oneshot::Sender<ResultType<()>>,
    },
    AllFiles {
        id: i32,
        path: String,
        include_hidden: bool,
        reply: oneshot::Sender<ResultType<Vec<FileEntry>>>,
    },
}

enum ControlState {
    ListDir(oneshot::Sender<ResultType<FileDirectory>>),
    FileOp {
        expected_id: i32,
        reply: oneshot::Sender<ResultType<()>>,
    },
    AllFiles {
        id: i32,
        reply: oneshot::Sender<ResultType<Vec<FileEntry>>>,
    },
}

impl ControlCommand {
    fn fail(self, reason: &str) {
        match self {
            ControlCommand::ListDir { reply, .. } => {
                let _ = reply.send(Err(anyhow!("{reason}")));
            }
            ControlCommand::FileOp { reply, .. } => {
                let _ = reply.send(Err(anyhow!("{reason}")));
            }
            ControlCommand::AllFiles { reply, .. } => {
                let _ = reply.send(Err(anyhow!("{reason}")));
            }
        }
    }
}

impl ControlState {
    fn fail(self, reason: &str) {
        match self {
            ControlState::ListDir(reply) => {
                let _ = reply.send(Err(anyhow!("{reason}")));
            }
            ControlState::FileOp { reply, .. } => {
                let _ = reply.send(Err(anyhow!("{reason}")));
            }
            ControlState::AllFiles { reply, .. } => {
                let _ = reply.send(Err(anyhow!("{reason}")));
            }
        }
    }
}

impl FileSession {
    pub async fn connect(cfg: SessionConfig) -> ResultType<Self> {
        let out = rendezvous::connect(
            &cfg.peer_id,
            &cfg.rendezvous_server,
            &cfg.rendezvous_key,
            cfg.force_relay,
        )
        .await?;
        Self::attach(out.conn, cfg, out.signed_id_pk).await
    }

    pub async fn attach(
        mut conn: Stream,
        cfg: SessionConfig,
        signed_id_pk: Vec<u8>,
    ) -> ResultType<Self> {
        conn.set_send_timeout(READ_TIMEOUT);
        session::peer_handshake(&mut conn, &cfg.peer_id, &signed_id_pk, &cfg.rendezvous_key)
            .await?;
        let (peer_info, _permissions) = session::login_file(&mut conn, &cfg).await?;
        if let Some(windows_sessions) = peer_info.windows_sessions.as_ref() {
            let mut msg = Message::new();
            let mut misc = Misc::new();
            misc.set_selected_sid(windows_sessions.current_sid);
            msg.set_misc(misc);
            conn.send(&msg)
                .await
                .map_err(|err| anyhow!("failed to select remote session: {err}"))?;
        }
        consume_initial_dir(&mut conn).await?;
        let peer_is_windows = peer_info.platform.to_ascii_lowercase().contains("windows");
        let overwrite_detection =
            can_enable_overwrite_detection(get_version_number(&peer_info.version));
        let (tx, rx) = mpsc::channel(64);
        let alive = Arc::new(AtomicBool::new(true));
        tokio::spawn(run_actor(conn, rx, alive.clone()));
        Ok(Self {
            tx,
            alive,
            peer_is_windows,
            overwrite_detection,
        })
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn mark_dead(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }

    async fn shutdown(&self) {
        self.mark_dead();
        let _ = self.tx.send(Command::Shutdown).await;
    }

    async fn send_message(&self, msg: Message) -> ResultType<()> {
        if !self.is_alive() {
            bail!("file transfer connection is closed");
        }
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Send {
                msg: Box::new(msg),
                reply,
            })
            .await
            .map_err(|_| anyhow!("file transfer connection is closed"))?;
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(anyhow!("file transfer connection is closed")),
        }
    }

    async fn register_transfer(
        &self,
        id: i32,
        events: mpsc::UnboundedSender<TransferEvent>,
    ) -> ResultType<()> {
        if !self.is_alive() {
            bail!("file transfer connection is closed");
        }
        self.tx
            .send(Command::RegisterTransfer { id, events })
            .await
            .map_err(|_| anyhow!("file transfer connection is closed"))
    }

    async fn unregister_transfer(&self, id: i32) {
        let _ = self.tx.send(Command::UnregisterTransfer { id }).await;
    }

    async fn control(&self, command: ControlCommand) -> ResultType<()> {
        if !self.is_alive() {
            bail!("file transfer connection is closed");
        }
        self.tx
            .send(Command::Control(command))
            .await
            .map_err(|_| anyhow!("file transfer connection is closed"))
    }

    pub async fn list_dir(&self, path: &str, include_hidden: bool) -> ResultType<FileDirectory> {
        let (reply, rx) = oneshot::channel();
        self.control(ControlCommand::ListDir {
            path: path.to_owned(),
            include_hidden,
            reply,
        })
        .await?;
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(anyhow!("file transfer connection is closed")),
        }
    }

    async fn file_op(&self, action: FileAction, expected_id: i32) -> ResultType<()> {
        let (reply, rx) = oneshot::channel();
        self.control(ControlCommand::FileOp {
            action,
            expected_id,
            reply,
        })
        .await?;
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(anyhow!("file transfer connection is closed")),
        }
    }

    pub async fn mkdir(&self, path: &str) -> ResultType<()> {
        let id = fs::get_next_job_id();
        self.file_op(
            FileAction {
                union: Some(file_action::Union::Create(FileDirCreate {
                    id,
                    path: path.to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            id,
        )
        .await
    }

    pub async fn rename(&self, path: &str, new_name: &str) -> ResultType<()> {
        let id = fs::get_next_job_id();
        self.file_op(
            FileAction {
                union: Some(file_action::Union::Rename(FileRename {
                    id,
                    path: path.to_owned(),
                    new_name: new_name.to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            id,
        )
        .await
    }

    async fn remove_file(&self, path: &str) -> ResultType<()> {
        let id = fs::get_next_job_id();
        self.file_op(
            FileAction {
                union: Some(file_action::Union::RemoveFile(FileRemoveFile {
                    id,
                    path: path.to_owned(),
                    file_num: 0,
                    ..Default::default()
                })),
                ..Default::default()
            },
            id,
        )
        .await
    }

    async fn remove_dir(&self, path: &str, recursive: bool) -> ResultType<()> {
        let id = fs::get_next_job_id();
        self.file_op(
            FileAction {
                union: Some(file_action::Union::RemoveDir(FileRemoveDir {
                    id,
                    path: path.to_owned(),
                    recursive,
                    ..Default::default()
                })),
                ..Default::default()
            },
            id,
        )
        .await
    }

    async fn all_files(&self, path: &str, include_hidden: bool) -> ResultType<Vec<FileEntry>> {
        let id = fs::get_next_job_id();
        let (reply, rx) = oneshot::channel();
        self.control(ControlCommand::AllFiles {
            id,
            path: path.to_owned(),
            include_hidden,
            reply,
        })
        .await?;
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(anyhow!("file transfer connection is closed")),
        }
    }

    pub async fn remove(&self, path: &str, recursive: bool) -> ResultType<()> {
        let is_dir = match self.list_dir(path, true).await {
            Ok(_) => true,
            Err(err) if !self.is_alive() => return Err(err),
            Err(_) => false,
        };
        if !is_dir {
            return self.remove_file(path).await;
        }
        if !recursive {
            return self.remove_dir(path, false).await;
        }
        let entries = self.all_files(path, true).await?;
        for entry in entries {
            if entry.name.is_empty() {
                continue;
            }
            let child = join_remote_path(path, &entry.name, self.peer_is_windows);
            self.remove_file(&child).await?;
        }
        self.remove_dir(path, true).await
    }

    pub async fn upload(
        &self,
        local_path: &str,
        remote_path: &str,
        overwrite: bool,
    ) -> ResultType<TransferReport> {
        self.upload_with_progress(local_path, remote_path, overwrite, None)
            .await
    }

    pub async fn upload_with_progress(
        &self,
        local_path: &str,
        remote_path: &str,
        overwrite: bool,
        progress: Option<&TransferProgress>,
    ) -> ResultType<TransferReport> {
        let local_meta = tokio::fs::metadata(local_path)
            .await
            .map_err(|err| anyhow!("cannot read local path {local_path}: {err}"))?;
        if local_meta.is_dir() {
            if self.list_dir(remote_path, true).await.is_err() && self.is_alive() {
                self.mkdir(remote_path).await?;
            } else if !self.is_alive() {
                bail!("file transfer connection is closed");
            }
        }
        let id = fs::get_next_job_id();
        let mut job = TransferJob::new_read(
            id,
            JobType::Generic,
            remote_path.to_owned(),
            DataSource::FilePath(PathBuf::from(local_path)),
            0,
            false,
            false,
            self.overwrite_detection,
        )?;
        job.set_overwrite_strategy(Some(overwrite));
        let files = job.files().clone();
        let total_size = job.total_size();
        if let Some(progress) = progress {
            progress.set_total(total_size);
        }
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        self.register_transfer(id, events_tx).await?;
        let result = async {
            self.send_message(fs::new_receive(
                id,
                remote_path.to_owned(),
                0,
                files,
                total_size,
            ))
            .await?;
            self.upload_loop(id, &mut job, overwrite, progress, &mut events_rx)
                .await
        }
        .await;
        self.unregister_transfer(id).await;
        result
    }

    async fn upload_loop(
        &self,
        id: i32,
        job: &mut TransferJob,
        overwrite: bool,
        progress: Option<&TransferProgress>,
        events: &mut mpsc::UnboundedReceiver<TransferEvent>,
    ) -> ResultType<TransferReport> {
        let mut waiting = false;
        let mut done_sent = false;
        let mut blocks_sent: u32 = 0;
        loop {
            check_cancelled(self, id, progress).await?;
            if done_sent {
                let msg = next_transfer_message(
                    self,
                    events,
                    progress,
                    IDLE_TIMEOUT_MS,
                    "file upload completion",
                    id,
                )
                .await?;
                if let Some(message::Union::FileResponse(resp)) = msg.union {
                    match resp.union {
                        Some(file_response::Union::Done(done)) if done.id == id => break,
                        Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                        _ => {}
                    }
                }
                continue;
            }
            if !waiting {
                if let Some((last_modified, file_size)) = job.init_data_stream_for_cm().await? {
                    let digest = FileTransferDigest {
                        id,
                        file_num: job.file_num(),
                        last_modified,
                        file_size,
                        is_resume: false,
                        ..Default::default()
                    };
                    let resp = FileResponse {
                        union: Some(file_response::Union::Digest(digest)),
                        ..Default::default()
                    };
                    self.send_message(response_message(resp)).await?;
                    waiting = true;
                    continue;
                }
            }
            if waiting {
                let msg = next_transfer_message(
                    self,
                    events,
                    progress,
                    IDLE_TIMEOUT_MS,
                    "file upload confirmation",
                    id,
                )
                .await?;
                match msg.union {
                    Some(message::Union::FileAction(action)) => {
                        if let Some(file_action::Union::SendConfirm(req)) = action.union {
                            job.confirm(&req).await;
                            waiting = false;
                        }
                    }
                    Some(message::Union::FileResponse(resp)) => match resp.union {
                        Some(file_response::Union::Digest(digest))
                            if digest.id == id && digest.is_upload =>
                        {
                            if !overwrite {
                                let _ = self.send_message(cancel_message(id)).await;
                                bail!("remote file already exists");
                            }
                            let req = FileTransferSendConfirmRequest {
                                id,
                                file_num: digest.file_num,
                                union: Some(file_transfer_send_confirm_request::Union::OffsetBlk(
                                    0,
                                )),
                                ..Default::default()
                            };
                            job.confirm(&req).await;
                            self.send_message(fs::new_send_confirm(req)).await?;
                            waiting = false;
                        }
                        Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                        _ => {}
                    },
                    _ => {}
                }
                continue;
            }
            match job.read().await {
                Ok(Some(block)) => {
                    let block_len = block.data.len() as u64;
                    self.send_message(fs::new_block(block)).await?;
                    if let Some(progress) = progress {
                        progress.add_transferred(block_len);
                    }
                    blocks_sent = blocks_sent.wrapping_add(1);
                    if blocks_sent.is_multiple_of(32) {
                        while let Ok(event) = events.try_recv() {
                            match event {
                                TransferEvent::Message(msg) => {
                                    let msg = *msg;
                                    if let Some(message::Union::FileResponse(resp)) = msg.union {
                                        if let Some(file_response::Union::Error(err)) = resp.union {
                                            bail!("{}", err.error);
                                        }
                                    }
                                }
                                TransferEvent::Closed(reason) => bail!("{reason}"),
                            }
                        }
                    }
                }
                Ok(None) => {
                    if job.job_completed() {
                        if let Some(err) = job.job_error() {
                            let _ = self.send_message(cancel_message(id)).await;
                            bail!("upload failed: {err}");
                        }
                        self.send_message(fs::new_done(job.id(), job.file_num()))
                            .await?;
                        done_sent = true;
                    } else {
                        waiting = true;
                    }
                }
                Err(err) => {
                    let _ = self.send_message(cancel_message(id)).await;
                    bail!("{err}");
                }
            }
        }
        Ok(TransferReport {
            files: job.files().len(),
            bytes: job.total_size(),
        })
    }

    pub async fn download(
        &self,
        remote_path: &str,
        local_path: &str,
        overwrite: bool,
    ) -> ResultType<TransferReport> {
        self.download_with_progress(remote_path, local_path, overwrite, None)
            .await
    }

    pub async fn download_with_progress(
        &self,
        remote_path: &str,
        local_path: &str,
        overwrite: bool,
        progress: Option<&TransferProgress>,
    ) -> ResultType<TransferReport> {
        validate_download_name(remote_path, self.peer_is_windows)?;
        let id = fs::get_next_job_id();
        let mut job = TransferJob::new_write(
            id,
            JobType::Generic,
            remote_path.to_owned(),
            DataSource::FilePath(PathBuf::from(local_path)),
            0,
            false,
            true,
            self.overwrite_detection,
        );
        job.set_overwrite_strategy(Some(overwrite));
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        self.register_transfer(id, events_tx).await?;
        let result = async {
            self.send_message(fs::new_send(
                id,
                JobType::Generic,
                remote_path.to_owned(),
                0,
                false,
            ))
            .await?;
            self.download_loop(
                id,
                &mut job,
                local_path,
                overwrite,
                progress,
                &mut events_rx,
            )
            .await
        }
        .await;
        self.unregister_transfer(id).await;
        result
    }

    async fn download_loop(
        &self,
        id: i32,
        job: &mut TransferJob,
        local_path: &str,
        overwrite: bool,
        progress: Option<&TransferProgress>,
        events: &mut mpsc::UnboundedReceiver<TransferEvent>,
    ) -> ResultType<TransferReport> {
        let mut empty_dir = false;
        let mut files_count = 0usize;
        let mut total_size = 0u64;
        loop {
            check_cancelled(self, id, progress).await?;
            let msg =
                next_transfer_message(self, events, progress, IDLE_TIMEOUT_MS, "file download", id)
                    .await?;
            if let Some(message::Union::FileResponse(resp)) = msg.union {
                match resp.union {
                    Some(file_response::Union::Dir(dir)) if dir.id == id => {
                        let entries = dir.entries;
                        if entries.is_empty() {
                            empty_dir = true;
                        } else {
                            files_count = entries.len();
                            total_size = entries.iter().map(|entry| entry.size).sum();
                            if let Some(progress) = progress {
                                progress.set_total(total_size);
                            }
                            if let Err(err) = job.set_files(entries) {
                                let _ = self.send_message(cancel_message(id)).await;
                                return Err(err);
                            }
                            if !overwrite {
                                for index in 0..files_count {
                                    let target = match job.download_target(index as i32) {
                                        Ok(target) => target,
                                        Err(err) => {
                                            let _ = self.send_message(cancel_message(id)).await;
                                            return Err(err);
                                        }
                                    };
                                    if target.exists() {
                                        let _ = self.send_message(cancel_message(id)).await;
                                        bail!("destination exists: {}", target.display());
                                    }
                                }
                            }
                        }
                    }
                    Some(file_response::Union::Digest(digest))
                        if digest.id == id && !digest.is_upload =>
                    {
                        job.set_digest(digest.file_size, digest.last_modified);
                        let check = match job.download_digest(false, &digest) {
                            Ok(check) => check,
                            Err(err) => {
                                let _ = self.send_message(cancel_message(id)).await;
                                return Err(err);
                            }
                        };
                        if !overwrite && !matches!(check, DigestCheckResult::NoSuchFile) {
                            let _ = self.send_message(cancel_message(id)).await;
                            bail!("destination exists");
                        }
                        let req = FileTransferSendConfirmRequest {
                            id,
                            file_num: digest.file_num,
                            union: Some(file_transfer_send_confirm_request::Union::OffsetBlk(0)),
                            ..Default::default()
                        };
                        if overwrite {
                            job.confirm(&req).await;
                        }
                        self.send_message(fs::new_send_confirm(req)).await?;
                    }
                    Some(file_response::Union::Block(block)) if block.id == id => {
                        let block_len = block.data.len() as u64;
                        if let Err(err) = job.write(block).await {
                            let _ = self.send_message(cancel_message(id)).await;
                            return Err(err);
                        }
                        if let Some(progress) = progress {
                            progress.add_transferred(block_len);
                        }
                    }
                    Some(file_response::Union::Done(done)) if done.id == id => {
                        if empty_dir {
                            if let Err(err) = tokio::fs::create_dir_all(local_path).await {
                                let _ = self.send_message(cancel_message(id)).await;
                                bail!("cannot create directory {local_path}: {err}");
                            }
                        } else if files_count > 0 {
                            if let Err(err) = job.finish_download() {
                                let _ = self.send_message(cancel_message(id)).await;
                                return Err(err);
                            }
                        }
                        return Ok(TransferReport {
                            files: files_count,
                            bytes: total_size,
                        });
                    }
                    Some(file_response::Union::Error(err)) => {
                        job.remove_download_file();
                        bail!("{}", err.error);
                    }
                    _ => {}
                }
            }
        }
    }

    pub async fn read_text(&self, remote_path: &str, max_bytes: usize) -> ResultType<String> {
        let temp = std::env::temp_dir().join(format!("rustdesk-mcp-read-{}.tmp", Uuid::new_v4()));
        let temp_str = temp.to_string_lossy().to_string();
        if let Err(err) = self.download(remote_path, &temp_str, true).await {
            let _ = tokio::fs::remove_file(&temp).await;
            return Err(err);
        }
        let metadata = match tokio::fs::metadata(&temp).await {
            Ok(metadata) => metadata,
            Err(err) => {
                let _ = tokio::fs::remove_file(&temp).await;
                return Err(anyhow!("cannot read downloaded file: {err}"));
            }
        };
        if metadata.is_dir() {
            let _ = tokio::fs::remove_dir_all(&temp).await;
            bail!("remote path is not a regular file");
        }
        if metadata.len() > max_bytes as u64 {
            let _ = tokio::fs::remove_file(&temp).await;
            bail!(
                "file is {} bytes, larger than max_bytes {max_bytes}",
                metadata.len()
            );
        }
        let bytes = match tokio::fs::read(&temp).await {
            Ok(bytes) => bytes,
            Err(err) => {
                let _ = tokio::fs::remove_file(&temp).await;
                return Err(anyhow!("cannot read downloaded file: {err}"));
            }
        };
        let _ = tokio::fs::remove_file(&temp).await;
        String::from_utf8(bytes).map_err(|_| anyhow!("file is not valid UTF-8"))
    }

    pub async fn write_text(
        &self,
        remote_path: &str,
        text: &str,
        overwrite: bool,
    ) -> ResultType<TransferReport> {
        if text.len() > MAX_TEXT_WRITE_BYTES {
            bail!(
                "text is {} bytes, larger than {MAX_TEXT_WRITE_BYTES} bytes",
                text.len()
            );
        }
        let temp = std::env::temp_dir().join(format!("rustdesk-mcp-write-{}.tmp", Uuid::new_v4()));
        let temp_str = temp.to_string_lossy().to_string();
        if let Err(err) = tokio::fs::write(&temp, text.as_bytes()).await {
            bail!("cannot write temporary file {}: {err}", temp.display());
        }
        let result = self.upload(&temp_str, remote_path, overwrite).await;
        let _ = tokio::fs::remove_file(&temp).await;
        result
    }
}

async fn check_cancelled(
    session: &FileSession,
    id: i32,
    progress: Option<&TransferProgress>,
) -> ResultType<()> {
    if progress.is_some_and(TransferProgress::is_cancelled) {
        let _ = session.send_message(cancel_message(id)).await;
        bail!("transfer cancelled");
    }
    Ok(())
}

enum WaitEvent {
    Event(Box<TransferEvent>),
    Cancelled,
    Timeout,
}

async fn wait_event(
    events: &mut mpsc::UnboundedReceiver<TransferEvent>,
    progress: Option<&TransferProgress>,
    timeout_ms: u64,
) -> ResultType<WaitEvent> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if progress.is_some_and(TransferProgress::is_cancelled) {
            return Ok(WaitEvent::Cancelled);
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(WaitEvent::Timeout);
        }
        let wait = deadline
            .saturating_duration_since(now)
            .min(Duration::from_millis(50));
        match tokio::time::timeout(wait, events.recv()).await {
            Err(_) => continue,
            Ok(None) => bail!("file transfer connection is closed"),
            Ok(Some(event)) => return Ok(WaitEvent::Event(Box::new(event))),
        }
    }
}

async fn next_transfer_message(
    session: &FileSession,
    events: &mut mpsc::UnboundedReceiver<TransferEvent>,
    progress: Option<&TransferProgress>,
    timeout_ms: u64,
    what: &str,
    id: i32,
) -> ResultType<Message> {
    match wait_event(events, progress, timeout_ms).await? {
        WaitEvent::Event(event) => match *event {
            TransferEvent::Message(msg) => Ok(*msg),
            TransferEvent::Closed(reason) => bail!("{reason}"),
        },
        WaitEvent::Cancelled => {
            let _ = session.send_message(cancel_message(id)).await;
            bail!("transfer cancelled");
        }
        WaitEvent::Timeout => {
            session.shutdown().await;
            bail!("{what} timeout after {timeout_ms} ms");
        }
    }
}

async fn run_actor(mut conn: Stream, mut rx: mpsc::Receiver<Command>, alive: Arc<AtomicBool>) {
    let mut transfers: HashMap<i32, mpsc::UnboundedSender<TransferEvent>> = HashMap::new();
    let mut control: Option<ControlState> = None;
    let mut queue: VecDeque<ControlCommand> = VecDeque::new();
    let reason = loop {
        tokio::select! {
            frame = conn.next() => {
                match frame {
                    Some(Ok(bytes)) => match Message::parse_from_bytes(&bytes) {
                        Ok(msg) => {
                            if let Some(reason) = process_frame(
                                msg,
                                &mut conn,
                                &mut transfers,
                                &mut control,
                                &mut queue,
                            ).await {
                                break reason;
                            }
                        }
                        Err(err) => log::trace!("ignoring malformed file message: {err}"),
                    },
                    Some(Err(err)) => {
                        break format!("file transfer connection error: {err}");
                    }
                    None => {
                        break "connection closed by peer".to_owned();
                    }
                }
            }
            cmd = rx.recv() => {
                match cmd {
                    None => {
                        break "file transfer connection closed".to_owned();
                    }
                    Some(Command::Send { msg, reply }) => {
                        match conn.send(msg.as_ref()).await {
                            Ok(()) => {
                                let _ = reply.send(Ok(()));
                            }
                            Err(err) => {
                                let _ = reply.send(Err(anyhow!("failed to send file message: {err}")));
                                break format!("file transfer connection error: {err}");
                            }
                        }
                    }
                    Some(Command::RegisterTransfer { id, events }) => {
                        transfers.insert(id, events);
                    }
                    Some(Command::UnregisterTransfer { id }) => {
                        transfers.remove(&id);
                    }
                    Some(Command::Control(command)) => {
                        queue.push_back(command);
                        if let Err(reason) = start_next_control(&mut conn, &mut control, &mut queue).await {
                            break reason;
                        }
                    }
                    Some(Command::Shutdown) => {
                        break "file transfer connection closed".to_owned();
                    }
                }
            }
        }
    };
    alive.store(false, Ordering::SeqCst);
    for (_, events) in transfers.drain() {
        let _ = events.send(TransferEvent::Closed(reason.clone()));
    }
    if let Some(state) = control.take() {
        state.fail(&reason);
    }
    while let Some(command) = queue.pop_front() {
        command.fail(&reason);
    }
}

async fn start_next_control(
    conn: &mut Stream,
    control: &mut Option<ControlState>,
    queue: &mut VecDeque<ControlCommand>,
) -> std::result::Result<(), String> {
    if control.is_some() {
        return Ok(());
    }
    let Some(command) = queue.pop_front() else {
        return Ok(());
    };
    match command {
        ControlCommand::ListDir {
            path,
            include_hidden,
            reply,
        } => {
            let action = FileAction {
                union: Some(file_action::Union::ReadDir(ReadDir {
                    path,
                    include_hidden,
                    ..Default::default()
                })),
                ..Default::default()
            };
            if let Err(err) = conn.send(&action_message(action)).await {
                let _ = reply.send(Err(anyhow!("failed to send file list request: {err}")));
                return Err(format!("file transfer connection error: {err}"));
            }
            *control = Some(ControlState::ListDir(reply));
        }
        ControlCommand::FileOp {
            action,
            expected_id,
            reply,
        } => {
            if let Err(err) = conn.send(&action_message(action)).await {
                let _ = reply.send(Err(anyhow!("failed to send file operation: {err}")));
                return Err(format!("file transfer connection error: {err}"));
            }
            *control = Some(ControlState::FileOp { expected_id, reply });
        }
        ControlCommand::AllFiles {
            id,
            path,
            include_hidden,
            reply,
        } => {
            let action = FileAction {
                union: Some(file_action::Union::AllFiles(ReadAllFiles {
                    id,
                    path,
                    include_hidden,
                    ..Default::default()
                })),
                ..Default::default()
            };
            if let Err(err) = conn.send(&action_message(action)).await {
                let _ = reply.send(Err(anyhow!("failed to send file list all request: {err}")));
                return Err(format!("file transfer connection error: {err}"));
            }
            *control = Some(ControlState::AllFiles { id, reply });
        }
    }
    Ok(())
}

async fn process_frame(
    msg: Message,
    conn: &mut Stream,
    transfers: &mut HashMap<i32, mpsc::UnboundedSender<TransferEvent>>,
    control: &mut Option<ControlState>,
    queue: &mut VecDeque<ControlCommand>,
) -> Option<String> {
    match &msg.union {
        Some(message::Union::TestDelay(t)) if !t.from_client => {
            let mut echo = Message::new();
            echo.set_test_delay(t.clone());
            if let Err(err) = conn.send(&echo).await {
                return Some(format!("file transfer connection error: {err}"));
            }
            return None;
        }
        Some(message::Union::Misc(misc)) => {
            if let Some(misc::Union::CloseReason(reason)) = &misc.union {
                if !reason.is_empty() {
                    return Some(format!("peer closed the session: {reason}"));
                }
            }
            return None;
        }
        Some(message::Union::FileResponse(resp)) => {
            if let Some(id) = response_transfer_id(resp) {
                if let Some(events) = transfers.get(&id) {
                    if events
                        .send(TransferEvent::Message(Box::new(msg.clone())))
                        .is_err()
                    {
                        transfers.remove(&id);
                    }
                    return None;
                }
            }
        }
        Some(message::Union::FileAction(action)) => {
            if let Some(id) = action_transfer_id(action) {
                if let Some(events) = transfers.get(&id) {
                    let _ = events.send(TransferEvent::Message(Box::new(msg.clone())));
                }
            }
            return None;
        }
        _ => return None,
    }
    if let Some(Message {
        union: Some(message::Union::FileResponse(resp)),
        ..
    }) = Some(msg)
    {
        if handle_control_response(resp, control) {
            if let Err(reason) = start_next_control(conn, control, queue).await {
                return Some(reason);
            }
        }
    }
    None
}

fn handle_control_response(resp: FileResponse, control: &mut Option<ControlState>) -> bool {
    match control {
        Some(ControlState::ListDir(_)) => {
            let Some(state) = control.take() else {
                return false;
            };
            if let ControlState::ListDir(reply) = state {
                match resp.union {
                    Some(file_response::Union::Dir(dir)) => {
                        let _ = reply.send(Ok(dir));
                    }
                    Some(file_response::Union::Error(err)) => {
                        let _ = reply.send(Err(anyhow!("{}", err.error)));
                    }
                    _ => {
                        let _ = reply.send(Err(anyhow!("unexpected response to file list")));
                    }
                }
            }
            true
        }
        Some(ControlState::FileOp { .. }) => match resp.union {
            Some(file_response::Union::Done(done)) => {
                let Some(state) = control.take() else {
                    return false;
                };
                if let ControlState::FileOp { expected_id, reply } = state {
                    if done.id == expected_id {
                        let _ = reply.send(Ok(()));
                    } else {
                        let _ = reply.send(Err(anyhow!(
                            "unexpected file operation response id {}",
                            done.id
                        )));
                    }
                }
                true
            }
            Some(file_response::Union::Error(err)) => {
                let Some(state) = control.take() else {
                    return false;
                };
                if let ControlState::FileOp { reply, .. } = state {
                    let _ = reply.send(Err(anyhow!("{}", err.error)));
                }
                true
            }
            _ => false,
        },
        Some(ControlState::AllFiles { .. }) => match resp.union {
            Some(file_response::Union::Dir(dir)) => {
                let matches_id = matches!(
                    control,
                    Some(ControlState::AllFiles { id, .. }) if *id == dir.id
                );
                if !matches_id {
                    return false;
                }
                let Some(state) = control.take() else {
                    return false;
                };
                if let ControlState::AllFiles { reply, .. } = state {
                    let _ = reply.send(Ok(dir.entries));
                }
                true
            }
            Some(file_response::Union::Error(err)) => {
                let Some(state) = control.take() else {
                    return false;
                };
                if let ControlState::AllFiles { reply, .. } = state {
                    let _ = reply.send(Err(anyhow!("{}", err.error)));
                }
                true
            }
            _ => false,
        },
        None => false,
    }
}

fn response_transfer_id(resp: &FileResponse) -> Option<i32> {
    match resp.union.as_ref()? {
        file_response::Union::Dir(dir) => Some(dir.id),
        file_response::Union::Block(block) => Some(block.id),
        file_response::Union::Error(err) => Some(err.id),
        file_response::Union::Done(done) => Some(done.id),
        file_response::Union::Digest(digest) => Some(digest.id),
        file_response::Union::EmptyDirs(_) => None,
        _ => None,
    }
}

fn action_transfer_id(action: &FileAction) -> Option<i32> {
    match action.union.as_ref()? {
        file_action::Union::Send(req) => Some(req.id),
        file_action::Union::Receive(req) => Some(req.id),
        file_action::Union::Create(req) => Some(req.id),
        file_action::Union::Cancel(req) => Some(req.id),
        file_action::Union::SendConfirm(req) => Some(req.id),
        _ => None,
    }
}

async fn consume_initial_dir(conn: &mut Stream) -> ResultType<()> {
    let deadline = Instant::now() + Duration::from_millis(INITIAL_DIR_TIMEOUT_MS);
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(now).as_millis().max(1) as u64;
        match timeout(remaining, conn.next()).await {
            Err(_) => return Ok(()),
            Ok(None) => bail!("connection closed by peer"),
            Ok(Some(Err(err))) => bail!("failed to read file session message: {err}"),
            Ok(Some(Ok(bytes))) => {
                let msg = Message::parse_from_bytes(&bytes)?;
                match msg.union {
                    Some(message::Union::TestDelay(t)) if !t.from_client => {
                        let mut echo = Message::new();
                        echo.set_test_delay(t);
                        conn.send(&echo)
                            .await
                            .map_err(|err| anyhow!("failed to reply to TestDelay: {err}"))?;
                    }
                    Some(message::Union::FileResponse(_)) => return Ok(()),
                    Some(message::Union::Misc(misc)) => {
                        if let Some(misc::Union::CloseReason(reason)) = misc.union {
                            if !reason.is_empty() {
                                bail!("peer closed the session: {reason}");
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

fn action_message(action: FileAction) -> Message {
    let mut msg = Message::new();
    msg.set_file_action(action);
    msg
}

fn response_message(response: FileResponse) -> Message {
    let mut msg = Message::new();
    msg.set_file_response(response);
    msg
}

fn cancel_message(id: i32) -> Message {
    action_message(FileAction {
        union: Some(file_action::Union::Cancel(FileTransferCancel {
            id,
            ..Default::default()
        })),
        ..Default::default()
    })
}

pub fn entry_kind(entry: &FileEntry) -> &'static str {
    match entry.entry_type.enum_value() {
        Ok(FileType::Dir) => "dir",
        Ok(FileType::DirLink) => "dir_link",
        Ok(FileType::DirDrive) => "drive",
        Ok(FileType::File) => "file",
        Ok(FileType::FileLink) => "file_link",
        Err(_) => "unknown",
    }
}

pub fn is_dir_entry(entry: &FileEntry) -> bool {
    matches!(
        entry.entry_type.enum_value(),
        Ok(FileType::Dir | FileType::DirLink | FileType::DirDrive)
    )
}

pub fn filter_entries(
    entries: &[FileEntry],
    keyword: Option<&str>,
    offset: usize,
    limit: Option<usize>,
) -> (Vec<FileEntry>, usize, bool, usize, bool) {
    let keyword = keyword.map(str::trim).filter(|value| !value.is_empty());
    let matched: Vec<&FileEntry> = entries
        .iter()
        .filter(|entry| match keyword {
            Some(needle) => entry
                .name
                .to_ascii_lowercase()
                .contains(&needle.to_ascii_lowercase()),
            None => true,
        })
        .collect();
    let total = matched.len();
    let remaining: Vec<&FileEntry> = matched.into_iter().skip(offset).collect();
    let selected: Vec<FileEntry> = match limit {
        Some(limit) => remaining
            .iter()
            .take(limit)
            .map(|entry| (*entry).clone())
            .collect(),
        None => remaining.iter().map(|entry| (*entry).clone()).collect(),
    };
    let has_more = selected.len() < remaining.len();
    let next_offset = offset.saturating_add(selected.len());
    (selected, total, has_more, next_offset, has_more)
}

pub fn join_remote_path(base: &str, name: &str, peer_windows: bool) -> String {
    if name.is_empty() {
        return base.to_owned();
    }
    if base.is_empty() {
        return name.to_owned();
    }
    let sep = if peer_windows || base.contains('\\') {
        '\\'
    } else {
        '/'
    };
    if base.ends_with('/') || base.ends_with('\\') {
        format!("{base}{name}")
    } else {
        format!("{base}{sep}{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(name: &str, kind: FileType) -> FileEntry {
        FileEntry {
            name: name.to_owned(),
            entry_type: kind.into(),
            ..Default::default()
        }
    }

    #[test]
    fn entry_kind_names_match_protocol_variants() {
        assert_eq!(entry_kind(&entry("a", FileType::File)), "file");
        assert_eq!(entry_kind(&entry("a", FileType::Dir)), "dir");
        assert_eq!(entry_kind(&entry("a", FileType::DirLink)), "dir_link");
        assert_eq!(entry_kind(&entry("a", FileType::DirDrive)), "drive");
        assert_eq!(entry_kind(&entry("a", FileType::FileLink)), "file_link");
    }

    #[test]
    fn filter_entries_filters_and_limits() {
        let entries = vec![
            entry("Alpha.txt", FileType::File),
            entry("beta.txt", FileType::File),
            entry("ALPHA2", FileType::Dir),
        ];
        let (all, total, truncated, next, more) = filter_entries(&entries, None, 0, None);
        assert_eq!(
            (all.len(), total, truncated, next, more),
            (3, 3, false, 3, false)
        );
        let (filtered, total, truncated, next, more) =
            filter_entries(&entries, Some("alpha"), 0, None);
        assert_eq!(
            (filtered.len(), total, truncated, next, more),
            (2, 2, false, 2, false)
        );
        assert_eq!(filtered[0].name, "Alpha.txt");
        let (limited, total, truncated, next, more) = filter_entries(&entries, None, 0, Some(2));
        assert_eq!(
            (limited.len(), total, truncated, next, more),
            (2, 3, true, 2, true)
        );
        let (page, total, truncated, next, more) = filter_entries(&entries, None, 2, Some(2));
        assert_eq!(
            (page.len(), total, truncated, next, more),
            (1, 3, false, 3, false)
        );
        assert_eq!(page[0].name, "ALPHA2");
    }

    #[test]
    fn remote_paths_join_with_peer_separator() {
        assert_eq!(join_remote_path("/home/u", "a.txt", false), "/home/u/a.txt");
        assert_eq!(join_remote_path("/", "a.txt", false), "/a.txt");
        assert_eq!(
            join_remote_path("C:\\Users\\u", "a.txt", true),
            "C:\\Users\\u\\a.txt"
        );
        assert_eq!(join_remote_path("C:\\", "a.txt", true), "C:\\a.txt");
        assert_eq!(join_remote_path("/tmp", "", true), "/tmp");
    }

    #[test]
    fn transfer_progress_tracks_bytes_and_cancel() {
        let progress = TransferProgress::new();
        assert!(!progress.is_started());
        progress.mark_started();
        assert!(progress.is_started());
        progress.set_total(100);
        progress.add_transferred(40);
        assert_eq!(progress.snapshot(), (40, 100, false));
        assert!(!progress.is_cancelled());
        progress.cancel();
        assert!(progress.is_cancelled());
        assert_eq!(progress.snapshot(), (40, 100, true));
    }
}
