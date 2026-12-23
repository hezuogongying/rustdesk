mod common;

use base::message_proto::{
    file_action, file_response, file_transfer_send_confirm_request, message, FileAction,
    FileDirectory, FileEntry, FileResponse, FileTransferBlock, FileTransferDigest,
    FileTransferDone, FileTransferSendConfirmRequest, FileType, Message,
};
use hbb_common::{
    anyhow::{anyhow, bail},
    base64::{engine::general_purpose::STANDARD, Engine},
    compress::decompress,
    protobuf::Message as _,
    Stream,
};
use rustdesk_mcp::{
    files::{FileSession, TransferProgress},
    session::SessionConfig,
};

fn config() -> SessionConfig {
    SessionConfig {
        peer_id: common::peer_id().to_owned(),
        password: "pw".to_owned(),
        rendezvous_server: "127.0.0.1:0".to_owned(),
        rendezvous_key: STANDARD.encode(common::rs_keypair().0),
        force_relay: false,
    }
}

async fn attach(stub: &common::SessionStub) -> hbb_common::ResultType<FileSession> {
    let stream = tokio::net::TcpStream::connect(stub.addr).await.unwrap();
    FileSession::attach(
        Stream::from(stream, stub.addr),
        config(),
        stub.signed_id_pk.clone(),
    )
    .await
}

async fn read_msg(conn: &mut Stream) -> hbb_common::ResultType<Message> {
    let bytes = conn
        .next_timeout(3000)
        .await
        .ok_or_else(|| anyhow!("timed out waiting for controller message"))??;
    Ok(Message::parse_from_bytes(&bytes)?)
}

fn entry(name: &str, kind: FileType) -> FileEntry {
    FileEntry {
        name: name.to_owned(),
        entry_type: kind.into(),
        ..Default::default()
    }
}

fn response(response: FileResponse) -> Message {
    let mut msg = Message::new();
    msg.set_file_response(response);
    msg
}

fn read_dir_action(action: &FileAction) -> Option<(String, bool)> {
    match action.union.as_ref() {
        Some(file_action::Union::ReadDir(rd)) => Some((rd.path.clone(), rd.include_hidden)),
        _ => None,
    }
}

fn action_message(action: FileAction) -> Message {
    let mut msg = Message::new();
    msg.set_file_action(action);
    msg
}

#[tokio::test]
async fn file_list_sends_read_dir_and_returns_entries() {
    let stub = common::spawn_file_stub(|mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected FileAction");
        };
        let Some((path, include_hidden)) = read_dir_action(&action) else {
            bail!("expected ReadDir");
        };
        if path != "/tmp" || include_hidden {
            bail!("unexpected ReadDir: {path} {include_hidden}");
        }
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Dir(FileDirectory {
                id: 0,
                path: "/tmp".to_owned(),
                entries: vec![entry("a.txt", FileType::File), entry("sub", FileType::Dir)],
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();
    let dir = session.list_dir("/tmp", false).await.unwrap();
    assert_eq!(dir.path, "/tmp");
    assert_eq!(dir.entries.len(), 2);
    assert_eq!(dir.entries[0].name, "a.txt");
    assert_eq!(dir.entries[1].name, "sub");
}

#[tokio::test]
async fn mkdir_rename_and_remove_file() {
    let stub = common::spawn_file_stub(|mut conn, received| async move {
        let mut steps = 0;
        loop {
            let msg = read_msg(&mut conn).await?;
            common::record(&received, &msg);
            let Some(message::Union::FileAction(action)) = msg.union else {
                bail!("expected FileAction");
            };
            let id = match action.union {
                Some(file_action::Union::Create(create)) => {
                    if create.path != "/tmp/newdir" {
                        bail!("unexpected Create path {}", create.path);
                    }
                    create.id
                }
                Some(file_action::Union::Rename(rename)) => {
                    if rename.path != "/tmp/a.txt" || rename.new_name != "b.txt" {
                        bail!("unexpected Rename");
                    }
                    rename.id
                }
                Some(file_action::Union::ReadDir(rd)) => {
                    if rd.path != "/tmp/file" {
                        bail!("unexpected probe path {}", rd.path);
                    }
                    conn.send(&response(FileResponse {
                        union: Some(file_response::Union::Error(
                            base::message_proto::FileTransferError {
                                id: 0,
                                error: "not a directory".to_owned(),
                                file_num: -1,
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }))
                    .await?;
                    continue;
                }
                Some(file_action::Union::RemoveFile(remove)) => {
                    if remove.path != "/tmp/file" {
                        bail!("unexpected RemoveFile path {}", remove.path);
                    }
                    remove.id
                }
                _ => bail!("unexpected file action"),
            };
            conn.send(&response(FileResponse {
                union: Some(file_response::Union::Done(
                    base::message_proto::FileTransferDone {
                        id,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }))
            .await?;
            steps += 1;
            if steps == 3 {
                return Ok(());
            }
        }
    })
    .await;
    let session = attach(&stub).await.unwrap();
    session.mkdir("/tmp/newdir").await.unwrap();
    session.rename("/tmp/a.txt", "b.txt").await.unwrap();
    session.remove("/tmp/file", false).await.unwrap();
}

#[tokio::test]
async fn remove_recursive_lists_files_and_removes_them() {
    let stub = common::spawn_file_stub(|mut conn, received| async move {
        let mut remove_steps = 0;
        loop {
            let msg = read_msg(&mut conn).await?;
            common::record(&received, &msg);
            let Some(message::Union::FileAction(action)) = msg.union else {
                bail!("expected FileAction");
            };
            match action.union {
                Some(file_action::Union::ReadDir(rd)) => {
                    if rd.path != "/data" {
                        bail!("unexpected probe path {}", rd.path);
                    }
                    conn.send(&response(FileResponse {
                        union: Some(file_response::Union::Dir(FileDirectory {
                            id: 0,
                            path: "/data".to_owned(),
                            entries: vec![entry("a.txt", FileType::File)],
                            ..Default::default()
                        })),
                        ..Default::default()
                    }))
                    .await?;
                }
                Some(file_action::Union::AllFiles(all)) => {
                    if all.path != "/data" || !all.include_hidden {
                        bail!("unexpected AllFiles");
                    }
                    conn.send(&response(FileResponse {
                        union: Some(file_response::Union::Dir(FileDirectory {
                            id: all.id,
                            path: "/data".to_owned(),
                            entries: vec![
                                entry("a.txt", FileType::File),
                                entry("sub/b.txt", FileType::File),
                            ],
                            ..Default::default()
                        })),
                        ..Default::default()
                    }))
                    .await?;
                }
                Some(file_action::Union::RemoveFile(remove)) => {
                    let expected = match remove_steps {
                        0 => "/data/a.txt",
                        1 => "/data/sub/b.txt",
                        _ => bail!("too many RemoveFile calls"),
                    };
                    if remove.path != expected {
                        bail!("unexpected RemoveFile path {}", remove.path);
                    }
                    remove_steps += 1;
                    conn.send(&response(FileResponse {
                        union: Some(file_response::Union::Done(
                            base::message_proto::FileTransferDone {
                                id: remove.id,
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }))
                    .await?;
                }
                Some(file_action::Union::RemoveDir(remove)) => {
                    if remove.path != "/data" || !remove.recursive || remove_steps != 2 {
                        bail!("unexpected RemoveDir");
                    }
                    conn.send(&response(FileResponse {
                        union: Some(file_response::Union::Done(
                            base::message_proto::FileTransferDone {
                                id: remove.id,
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    }))
                    .await?;
                    return Ok(());
                }
                _ => bail!("unexpected file action"),
            }
        }
    })
    .await;
    let session = attach(&stub).await.unwrap();
    session.remove("/data", true).await.unwrap();
}

#[tokio::test]
async fn file_list_error_is_reported() {
    let stub = common::spawn_file_stub(|mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Error(
                base::message_proto::FileTransferError {
                    id: 0,
                    error: "Permission denied".to_owned(),
                    file_num: -1,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();
    let err = session.list_dir("/secret", false).await.unwrap_err();
    assert!(err.to_string().contains("Permission denied"));
}

#[tokio::test]
async fn upload_single_file_sends_digest_blocks_and_done() {
    let content = b"hello upload from mcp";
    let local_path = std::env::temp_dir().join(format!(
        "rustdesk-mcp-upload-{}-{}.txt",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&local_path, content).unwrap();
    let local_string = local_path.to_string_lossy().to_string();
    let stub = common::spawn_file_stub(move |mut conn, received| async move {
        let mut id = 0;
        let mut collected = Vec::new();
        let mut got_digest = false;
        let mut saw_receive = false;
        loop {
            let msg = read_msg(&mut conn).await?;
            common::record(&received, &msg);
            match msg.union {
                Some(message::Union::FileAction(action)) => match action.union {
                    Some(file_action::Union::Receive(receive)) => {
                        if receive.path != "/remote.txt"
                            || receive.files.len() != 1
                            || receive.total_size != content.len() as u64
                        {
                            bail!("unexpected Receive request");
                        }
                        id = receive.id;
                        saw_receive = true;
                    }
                    _ => bail!("expected Receive FileAction"),
                },
                Some(message::Union::FileResponse(resp)) => match resp.union {
                    Some(file_response::Union::Digest(digest)) => {
                        if digest.id != id || digest.file_size != content.len() as u64 {
                            bail!("unexpected Digest");
                        }
                        got_digest = true;
                        let req = FileTransferSendConfirmRequest {
                            id,
                            file_num: digest.file_num,
                            union: Some(file_transfer_send_confirm_request::Union::OffsetBlk(0)),
                            ..Default::default()
                        };
                        conn.send(&action_message(FileAction {
                            union: Some(file_action::Union::SendConfirm(req)),
                            ..Default::default()
                        }))
                        .await?;
                    }
                    Some(file_response::Union::Block(block)) => {
                        if block.id != id {
                            bail!("unexpected block id");
                        }
                        let data = if block.compressed {
                            decompress(&block.data)
                        } else {
                            block.data.to_vec()
                        };
                        collected.extend_from_slice(&data);
                    }
                    Some(file_response::Union::Done(done)) => {
                        if !saw_receive || !got_digest || done.id != id {
                            bail!("unexpected Done");
                        }
                        conn.send(&response(FileResponse {
                            union: Some(file_response::Union::Done(done)),
                            ..Default::default()
                        }))
                        .await?;
                        break;
                    }
                    Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                    _ => {}
                },
                _ => {}
            }
        }
        if collected != content {
            bail!("uploaded bytes differ: {collected:?}");
        }
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();
    let report = session
        .upload(&local_string, "/remote.txt", true)
        .await
        .unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(report.bytes, content.len() as u64);
    let _ = std::fs::remove_file(&local_path);
}

#[tokio::test]
async fn download_single_file_writes_local_file() {
    let content = b"downloaded from remote";
    let local_path = std::env::temp_dir().join(format!(
        "rustdesk-mcp-download-{}-{}.txt",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&local_path);
    let local_string = local_path.to_string_lossy().to_string();
    let stub = common::spawn_file_stub(move |mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected FileAction");
        };
        let Some(file_action::Union::Send(send)) = action.union else {
            bail!("expected Send");
        };
        if send.path != "/remote.txt" {
            bail!("unexpected Send path {}", send.path);
        }
        let id = send.id;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Dir(FileDirectory {
                id,
                path: "/remote.txt".to_owned(),
                entries: vec![FileEntry {
                    entry_type: FileType::File.into(),
                    name: String::new(),
                    size: content.len() as u64,
                    modified_time: 0,
                    ..Default::default()
                }],
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Digest(FileTransferDigest {
                id,
                file_num: 0,
                last_modified: 0,
                file_size: content.len() as u64,
                is_upload: false,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected SendConfirm");
        };
        let Some(file_action::Union::SendConfirm(req)) = action.union else {
            bail!("expected SendConfirm");
        };
        if req.id != id
            || !matches!(
                req.union,
                Some(file_transfer_send_confirm_request::Union::OffsetBlk(0))
            )
        {
            bail!("unexpected SendConfirm");
        }
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Block(
                base::message_proto::FileTransferBlock {
                    id,
                    file_num: 0,
                    data: content.to_vec().into(),
                    compressed: false,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Done(
                base::message_proto::FileTransferDone {
                    id,
                    file_num: 0,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();
    let report = session
        .download("/remote.txt", &local_string, true)
        .await
        .unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(report.bytes, content.len() as u64);
    assert_eq!(std::fs::read(&local_path).unwrap(), content);
    let _ = std::fs::remove_file(&local_path);
}

#[tokio::test]
async fn list_dir_works_while_download_is_pending() {
    let content = b"concurrent".to_vec();
    let stub_content = content.clone();
    let stub = common::spawn_file_stub(move |mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected send");
        };
        let Some(file_action::Union::Send(send)) = action.union else {
            bail!("expected send");
        };
        let id = send.id;

        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected read_dir");
        };
        let Some(file_action::Union::ReadDir(read_dir)) = action.union else {
            bail!("expected read_dir");
        };
        assert_eq!(read_dir.path, "/dir");
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Dir(FileDirectory {
                id: 0,
                path: "/dir".to_owned(),
                entries: vec![entry("a.txt", FileType::File)],
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;

        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Dir(FileDirectory {
                id,
                path: "/remote.txt".to_owned(),
                entries: vec![FileEntry {
                    name: String::new(),
                    entry_type: FileType::File.into(),
                    size: stub_content.len() as u64,
                    ..Default::default()
                }],
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Digest(FileTransferDigest {
                id,
                file_num: 0,
                file_size: stub_content.len() as u64,
                is_upload: false,
                is_resume: false,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected send_confirm");
        };
        assert!(matches!(
            action.union,
            Some(file_action::Union::SendConfirm(req))
                if req.id == id
                    && matches!(
                        req.union,
                        Some(file_transfer_send_confirm_request::Union::OffsetBlk(0))
                    )
        ));
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Block(FileTransferBlock {
                id,
                file_num: 0,
                data: stub_content.clone().into(),
                compressed: false,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Done(FileTransferDone {
                id,
                file_num: 0,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = std::sync::Arc::new(attach(&stub).await.unwrap());
    let dl_session = session.clone();
    let local_path = std::env::temp_dir().join(format!(
        "rustdesk-mcp-concurrent-{}-{}.tmp",
        std::process::id(),
        hbb_common::uuid::Uuid::new_v4()
    ));
    let local_string = local_path.to_string_lossy().to_string();
    let download_task = tokio::spawn(async move {
        dl_session
            .download("/remote.txt", &local_string, true)
            .await
    });
    assert!(common::wait_for(&stub.received, |msg| {
        matches!(
            &msg.union,
            Some(message::Union::FileAction(action))
                if matches!(action.union, Some(file_action::Union::Send(_)))
        )
    })
    .await
    .is_some());
    let dir = session.list_dir("/dir", false).await.unwrap();
    assert_eq!(dir.path, "/dir");
    assert_eq!(dir.entries.len(), 1);
    assert_eq!(dir.entries[0].name, "a.txt");
    let report = download_task.await.unwrap().unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(std::fs::read(&local_path).unwrap(), content);
    let _ = std::fs::remove_file(&local_path);
}

#[tokio::test]
async fn cancel_keeps_file_connection_alive() {
    let stub = common::spawn_file_stub(|mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected send");
        };
        let Some(file_action::Union::Send(send)) = action.union else {
            bail!("expected send");
        };
        let id = send.id;
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected cancel");
        };
        match action.union {
            Some(file_action::Union::Cancel(cancel)) => assert_eq!(cancel.id, id),
            _ => bail!("expected cancel"),
        }
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected read_dir");
        };
        assert!(matches!(
            action.union,
            Some(file_action::Union::ReadDir(read_dir)) if read_dir.path == "/dir"
        ));
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Dir(FileDirectory {
                id: 0,
                path: "/dir".to_owned(),
                entries: vec![entry("still-here.txt", FileType::File)],
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = std::sync::Arc::new(attach(&stub).await.unwrap());
    let progress = std::sync::Arc::new(TransferProgress::new());
    let dl_session = session.clone();
    let task_progress = progress.clone();
    let local_path = std::env::temp_dir().join(format!(
        "rustdesk-mcp-cancel-{}-{}.tmp",
        std::process::id(),
        hbb_common::uuid::Uuid::new_v4()
    ));
    let local_string = local_path.to_string_lossy().to_string();
    let download_task = tokio::spawn(async move {
        dl_session
            .download_with_progress("/remote.txt", &local_string, true, Some(&task_progress))
            .await
    });
    assert!(common::wait_for(&stub.received, |msg| {
        matches!(
            &msg.union,
            Some(message::Union::FileAction(action))
                if matches!(action.union, Some(file_action::Union::Send(_)))
        )
    })
    .await
    .is_some());
    progress.cancel();
    let err = download_task.await.unwrap().unwrap_err();
    assert!(err.to_string().contains("transfer cancelled"));
    assert!(session.is_alive());
    let dir = session.list_dir("/dir", false).await.unwrap();
    assert_eq!(dir.entries[0].name, "still-here.txt");
}

#[tokio::test]
async fn read_text_downloads_and_decodes_utf8() {
    let text = "remote text\n你好".as_bytes().to_vec();
    let stub_text = text.clone();
    let stub = common::spawn_file_stub(move |mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected send");
        };
        let Some(file_action::Union::Send(send)) = action.union else {
            bail!("expected send");
        };
        assert_eq!(send.path, "/remote.txt");
        let id = send.id;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Dir(FileDirectory {
                id,
                path: "/remote.txt".to_owned(),
                entries: vec![FileEntry {
                    name: String::new(),
                    entry_type: FileType::File.into(),
                    size: stub_text.len() as u64,
                    ..Default::default()
                }],
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Digest(FileTransferDigest {
                id,
                file_num: 0,
                file_size: stub_text.len() as u64,
                is_upload: false,
                is_resume: false,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        assert!(matches!(
            &msg.union,
            Some(message::Union::FileAction(action))
                if matches!(
                    &action.union,
                    Some(file_action::Union::SendConfirm(req))
                        if req.id == id
                            && matches!(
                                req.union,
                                Some(file_transfer_send_confirm_request::Union::OffsetBlk(0))
                            )
                )
        ));
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Block(FileTransferBlock {
                id,
                file_num: 0,
                data: stub_text.clone().into(),
                compressed: false,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(FileResponse {
            union: Some(file_response::Union::Done(FileTransferDone {
                id,
                file_num: 0,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();
    let got = session.read_text("/remote.txt", 1024).await.unwrap();
    assert_eq!(got, String::from_utf8(text).unwrap());
}

#[tokio::test]
async fn write_text_uploads_utf8() {
    let text = "hello 你好".to_owned();
    let expected = text.as_bytes().to_vec();
    let stub_expected = expected.clone();
    let stub = common::spawn_file_stub(move |mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        let Some(message::Union::FileAction(action)) = msg.union else {
            bail!("expected receive");
        };
        let Some(file_action::Union::Receive(receive)) = action.union else {
            bail!("expected receive");
        };
        assert_eq!(receive.path, "/remote.txt");
        assert_eq!(receive.total_size, stub_expected.len() as u64);
        let id = receive.id;
        let mut data = Vec::new();
        loop {
            let msg = read_msg(&mut conn).await?;
            common::record(&received, &msg);
            if let Some(message::Union::FileResponse(resp)) = msg.union {
                match resp.union {
                    Some(file_response::Union::Digest(digest)) => {
                        assert_eq!(digest.id, id);
                        assert_eq!(digest.file_size, stub_expected.len() as u64);
                        let req = FileTransferSendConfirmRequest {
                            id,
                            file_num: 0,
                            union: Some(file_transfer_send_confirm_request::Union::OffsetBlk(0)),
                            ..Default::default()
                        };
                        conn.send(&action_message(FileAction {
                            union: Some(file_action::Union::SendConfirm(req)),
                            ..Default::default()
                        }))
                        .await?;
                    }
                    Some(file_response::Union::Block(block)) => {
                        assert_eq!(block.id, id);
                        if block.compressed {
                            data.extend_from_slice(&decompress(&block.data));
                        } else {
                            data.extend_from_slice(&block.data);
                        }
                    }
                    Some(file_response::Union::Done(done_resp)) => {
                        assert_eq!(done_resp.id, id);
                        conn.send(&response(FileResponse {
                            union: Some(file_response::Union::Done(done_resp)),
                            ..Default::default()
                        }))
                        .await?;
                        break;
                    }
                    Some(file_response::Union::Error(err)) => bail!("{}", err.error),
                    _ => {}
                }
            }
        }
        assert_eq!(data, stub_expected);
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();
    let report = session
        .write_text("/remote.txt", &text, true)
        .await
        .unwrap();
    assert_eq!(report.files, 1);
    assert_eq!(report.bytes, expected.len() as u64);
}
