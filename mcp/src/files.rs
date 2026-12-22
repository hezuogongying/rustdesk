use std::{
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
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
    get_version_number,
    protobuf::Message as _,
    timeout, ResultType, Stream,
};
use tokio::sync::Mutex;

use crate::{
    rendezvous,
    session::{self, SessionConfig},
};

const OP_TIMEOUT_MS: u64 = 30_000;
const IDLE_TIMEOUT_MS: u64 = 60_000;
const INITIAL_DIR_TIMEOUT_MS: u64 = 3_000;

pub struct FileSession {
    inner: Mutex<Option<Stream>>,
    peer_is_windows: bool,
    overwrite_detection: bool,
    alive: AtomicBool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferReport {
    pub files: usize,
    pub bytes: u64,
}

#[derive(Default)]
pub struct TransferProgress {
    cancelled: AtomicBool,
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
        Ok(Self {
            inner: Mutex::new(Some(conn)),
            peer_is_windows,
            overwrite_detection,
            alive: AtomicBool::new(true),
        })
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn mark_dead(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }

    async fn take_stream(&self) -> ResultType<Stream> {
        if !self.is_alive() {
            bail!("file transfer connection is closed");
        }
        let mut guard = self.inner.lock().await;
        match guard.take() {
            Some(conn) => Ok(conn),
            None => bail!("another file operation is in progress"),
        }
    }

    async fn finish_op(&self, conn: Stream) {
        if self.is_alive() {
            *self.inner.lock().await = Some(conn);
        }
    }

    async fn send_msg(&self, conn: &mut Stream, msg: &Message) -> ResultType<()> {
        if let Err(err) = conn.send(msg).await {
            self.mark_dead();
            bail!("failed to send file message: {err}");
        }
        Ok(())
    }

    async fn read_or_fail(
        &self,
        conn: &mut Stream,
        timeout_ms: u64,
        what: &str,
    ) -> ResultType<Message> {
        match next_message(conn, timeout_ms).await {
            Ok(Some(msg)) => Ok(msg),
            Ok(None) => {
                self.mark_dead();
                bail!("{what} timeout after {timeout_ms} ms")
            }
            Err(err) => {
                self.mark_dead();
                Err(err)
            }
        }
    }

    pub async fn list_dir(&self, path: &str, include_hidden: bool) -> ResultType<FileDirectory> {
        let mut conn = self.take_stream().await?;
        let result = async {
            let action = FileAction {
                union: Some(file_action::Union::ReadDir(ReadDir {
                    path: path.to_owned(),
                    include_hidden,
                    ..Default::default()
                })),
                ..Default::default()
            };
            self.send_msg(&mut conn, &action_message(action)).await?;
            loop {
                let msg = self
                    .read_or_fail(&mut conn, OP_TIMEOUT_MS, "file list")
                    .await?;
                if let Some(message::Union::FileResponse(resp)) = msg.union {
                    match resp.union {
                        Some(file_response::Union::Dir(dir)) => return Ok(dir),
                        Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                        _ => {}
                    }
                }
            }
        }
        .await;
        self.finish_op(conn).await;
        result
    }

    async fn file_op(&self, action: FileAction, expected_id: i32) -> ResultType<()> {
        let mut conn = self.take_stream().await?;
        let result = async {
            self.send_msg(&mut conn, &action_message(action)).await?;
            loop {
                let msg = self
                    .read_or_fail(&mut conn, OP_TIMEOUT_MS, "file operation")
                    .await?;
                if let Some(message::Union::FileResponse(resp)) = msg.union {
                    match resp.union {
                        Some(file_response::Union::Done(done)) if done.id == expected_id => {
                            return Ok(());
                        }
                        Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                        _ => {}
                    }
                }
            }
        }
        .await;
        self.finish_op(conn).await;
        result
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
        let mut conn = self.take_stream().await?;
        let result = async {
            let action = FileAction {
                union: Some(file_action::Union::AllFiles(ReadAllFiles {
                    id,
                    path: path.to_owned(),
                    include_hidden,
                    ..Default::default()
                })),
                ..Default::default()
            };
            self.send_msg(&mut conn, &action_message(action)).await?;
            loop {
                let msg = self
                    .read_or_fail(&mut conn, IDLE_TIMEOUT_MS, "file list all")
                    .await?;
                if let Some(message::Union::FileResponse(resp)) = msg.union {
                    match resp.union {
                        Some(file_response::Union::Dir(dir)) if dir.id == id => {
                            return Ok(dir.entries);
                        }
                        Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                        _ => {}
                    }
                }
            }
        }
        .await;
        self.finish_op(conn).await;
        result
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
        let files_count = files.len();
        let total_size = job.total_size();
        if let Some(progress) = progress {
            progress.set_total(total_size);
        }
        let mut conn = self.take_stream().await?;
        let result = async {
            self.send_msg(
                &mut conn,
                &fs::new_receive(id, remote_path.to_owned(), 0, files, total_size),
            )
            .await?;
            let mut waiting = false;
            let mut done_sent = false;
            let mut blocks_sent: u32 = 0;
            loop {
                if progress.is_some_and(|progress| progress.is_cancelled()) {
                    let _ = self.send_msg(&mut conn, &cancel_message(id)).await;
                    self.mark_dead();
                    bail!("transfer cancelled");
                }
                if done_sent {
                    let msg = self
                        .read_or_fail(&mut conn, IDLE_TIMEOUT_MS, "file upload completion")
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
                        self.send_msg(&mut conn, &response_message(resp)).await?;
                        waiting = true;
                        continue;
                    }
                }
                if waiting {
                    let msg = self
                        .read_or_fail(&mut conn, IDLE_TIMEOUT_MS, "file upload confirmation")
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
                                    let cancel = cancel_message(id);
                                    let _ = self.send_msg(&mut conn, &cancel).await;
                                    bail!("remote file already exists");
                                }
                                let req = FileTransferSendConfirmRequest {
                                    id,
                                    file_num: digest.file_num,
                                    union: Some(
                                        file_transfer_send_confirm_request::Union::OffsetBlk(0),
                                    ),
                                    ..Default::default()
                                };
                                job.confirm(&req).await;
                                self.send_msg(&mut conn, &fs::new_send_confirm(req)).await?;
                                waiting = false;
                            }
                            Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                            _ => {}
                        },
                        _ => {}
                    }
                    continue;
                }
                match job.read().await? {
                    Some(block) => {
                        let block_len = block.data.len() as u64;
                        self.send_msg(&mut conn, &fs::new_block(block)).await?;
                        if let Some(progress) = progress {
                            progress.add_transferred(block_len);
                        }
                        blocks_sent = blocks_sent.wrapping_add(1);
                        if blocks_sent.is_multiple_of(32) {
                            if let Some(msg) = next_message(&mut conn, 1).await? {
                                if let Some(message::Union::FileResponse(resp)) = msg.union {
                                    if let Some(file_response::Union::Error(err)) = resp.union {
                                        bail!("{}", err.error);
                                    }
                                }
                            }
                        }
                    }
                    None => {
                        if job.job_completed() {
                            if let Some(err) = job.job_error() {
                                let _ = self.send_msg(&mut conn, &cancel_message(id)).await;
                                bail!("upload failed: {err}");
                            }
                            self.send_msg(&mut conn, &fs::new_done(job.id(), job.file_num()))
                                .await?;
                            done_sent = true;
                        } else {
                            waiting = true;
                        }
                    }
                }
            }
            Ok(TransferReport {
                files: files_count,
                bytes: total_size,
            })
        }
        .await;
        self.finish_op(conn).await;
        result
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
        let mut conn = self.take_stream().await?;
        let result = async {
            self.send_msg(
                &mut conn,
                &fs::new_send(id, JobType::Generic, remote_path.to_owned(), 0, false),
            )
            .await?;
            let mut empty_dir = false;
            let mut files_count = 0usize;
            let mut total_size = 0u64;
            loop {
                if progress.is_some_and(|progress| progress.is_cancelled()) {
                    let _ = self.send_msg(&mut conn, &cancel_message(id)).await;
                    self.mark_dead();
                    bail!("transfer cancelled");
                }
                let msg = self
                    .read_or_fail(&mut conn, IDLE_TIMEOUT_MS, "file download")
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
                                job.set_files(entries)?;
                                if !overwrite {
                                    for index in 0..files_count {
                                        let target = job.download_target(index as i32)?;
                                        if target.exists() {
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
                            let check = job.download_digest(false, &digest)?;
                            if !overwrite && !matches!(check, DigestCheckResult::NoSuchFile) {
                                bail!("destination exists");
                            }
                            let req = FileTransferSendConfirmRequest {
                                id,
                                file_num: digest.file_num,
                                union: Some(file_transfer_send_confirm_request::Union::OffsetBlk(
                                    0,
                                )),
                                ..Default::default()
                            };
                            if overwrite {
                                job.confirm(&req).await;
                            }
                            self.send_msg(&mut conn, &fs::new_send_confirm(req)).await?;
                        }
                        Some(file_response::Union::Block(block)) if block.id == id => {
                            let block_len = block.data.len() as u64;
                            job.write(block).await?;
                            if let Some(progress) = progress {
                                progress.add_transferred(block_len);
                            }
                        }
                        Some(file_response::Union::Done(done)) if done.id == id => {
                            if empty_dir {
                                tokio::fs::create_dir_all(local_path).await.map_err(|err| {
                                    anyhow!("cannot create directory {local_path}: {err}")
                                })?;
                            } else if files_count > 0 {
                                job.finish_download()?;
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
        .await;
        if result.is_err() && self.is_alive() {
            let cancel = cancel_message(id);
            let _ = self.send_msg(&mut conn, &cancel).await;
        }
        self.finish_op(conn).await;
        result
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

async fn next_message(conn: &mut Stream, timeout_ms: u64) -> ResultType<Option<Message>> {
    loop {
        let bytes = match timeout(timeout_ms.max(1), conn.next()).await {
            Err(_) => return Ok(None),
            Ok(None) => bail!("connection closed by peer"),
            Ok(Some(Err(err))) => bail!("file session connection error: {err}"),
            Ok(Some(Ok(bytes))) => bytes,
        };
        let msg = Message::parse_from_bytes(&bytes)?;
        if let Some(message::Union::TestDelay(t)) = &msg.union {
            if !t.from_client {
                let mut echo = Message::new();
                echo.set_test_delay(t.clone());
                conn.send(&echo)
                    .await
                    .map_err(|err| anyhow!("failed to reply to TestDelay: {err}"))?;
                continue;
            }
        }
        if let Some(message::Union::Misc(misc)) = &msg.union {
            if let Some(misc::Union::CloseReason(reason)) = &misc.union {
                if !reason.is_empty() {
                    bail!("peer closed the session: {reason}");
                }
            }
        }
        return Ok(Some(msg));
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
    let remaining = matched.into_iter().skip(offset);
    let selected: Vec<FileEntry> = match limit {
        Some(limit) => remaining.take(limit).cloned().collect(),
        None => remaining.cloned().collect(),
    };
    let next_offset = offset.saturating_add(selected.len());
    let has_more = next_offset < total;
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
        let (past, total, truncated, next, more) = filter_entries(&entries, None, 10, Some(2));
        assert_eq!(
            (past.len(), total, truncated, next, more),
            (0, 3, false, 10, false)
        );
    }

    #[test]
    fn transfer_progress_tracks_bytes_and_cancel() {
        let progress = TransferProgress::new();
        progress.set_total(100);
        progress.add_transferred(25);
        assert_eq!(progress.snapshot(), (25, 100, false));
        progress.cancel();
        assert!(progress.is_cancelled());
        assert_eq!(progress.snapshot(), (25, 100, true));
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
}
