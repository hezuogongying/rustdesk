mod common;

use base::message_proto::{
    file_action, file_response, file_transfer_send_confirm_request, message, FileAction,
    FileDirectory, FileEntry, FileResponse, FileTransferDigest, FileTransferSendConfirmRequest,
    FileType, Message,
};
use hbb_common::{
    anyhow::{anyhow, bail},
    base64::{engine::general_purpose::STANDARD, Engine},
    compress::decompress,
    protobuf::Message as _,
    Stream,
};
use rustdesk_mcp::{files::FileSession, session::SessionConfig};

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
