mod common;

use std::time::{Duration, Instant};

use base::message_proto::{login_request, message, ExecCommandResponse, Message, TestDelay};
use hbb_common::{
    anyhow::{anyhow, bail},
    base64::{engine::general_purpose::STANDARD, Engine},
    protobuf::Message as _,
    Stream,
};
use rustdesk_mcp::{
    command::{CommandOutput, CommandSession},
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

async fn attach(stub: &common::SessionStub) -> hbb_common::ResultType<CommandSession> {
    let stream = tokio::net::TcpStream::connect(stub.addr).await.unwrap();
    CommandSession::attach(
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

fn response(response: ExecCommandResponse) -> Message {
    let mut msg = Message::new();
    msg.set_exec_command_response(response);
    msg
}

fn exec_count(stub: &common::SessionStub) -> usize {
    stub.received
        .lock()
        .unwrap()
        .iter()
        .filter(|msg| matches!(msg.union, Some(message::Union::ExecCommand(_))))
        .count()
}

#[tokio::test]
async fn login_terminal_sends_terminal_union() {
    let stub = common::spawn_terminal_stub(true, |_conn, _received| async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();

    let login = common::wait_for(&stub.received, |msg| {
        matches!(&msg.union, Some(message::Union::LoginRequest(_)))
    })
    .await
    .expect("the stub should have read the login request");
    let Some(message::Union::LoginRequest(lr)) = login.union else {
        panic!("expected LoginRequest, got {login:?}");
    };
    match lr.union {
        Some(login_request::Union::Terminal(terminal)) => {
            assert!(terminal.service_id.is_empty());
        }
        other => panic!("expected Terminal login union, got {other:?}"),
    }
    session.shutdown().await;
}

#[tokio::test]
async fn rejects_peer_without_command_feature() {
    let stub = common::spawn_terminal_stub(false, |_conn, _received| async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(())
    })
    .await;
    match attach(&stub).await {
        Ok(_) => panic!("a peer without the command feature must be rejected"),
        Err(err) => {
            assert!(
                err.to_string().contains("does not support remote command"),
                "unexpected error: {err}"
            );
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(exec_count(&stub), 0);
}

#[tokio::test]
async fn executes_command_and_maps_response() {
    let stub = common::spawn_terminal_stub(true, |mut conn, received| async move {
        for _ in 0..3 {
            let msg = read_msg(&mut conn).await?;
            common::record(&received, &msg);
            let Some(message::Union::ExecCommand(request)) = msg.union else {
                bail!("expected ExecCommand");
            };
            let reply = match request.command.as_str() {
                "echo hi" => {
                    assert_eq!(request.cwd, "/tmp");
                    assert_eq!(request.timeout_ms, 1234);
                    assert!(request.id > 0);
                    ExecCommandResponse {
                        id: request.id,
                        exit_code: 7,
                        stdout: "out\n".to_owned(),
                        stderr: "err\n".to_owned(),
                        stdout_truncated: true,
                        ..Default::default()
                    }
                }
                "fail" => ExecCommandResponse {
                    id: request.id,
                    error: "boom".to_owned(),
                    exit_code: 3,
                    ..Default::default()
                },
                "slow" => ExecCommandResponse {
                    id: request.id,
                    timed_out: true,
                    exit_code: -1,
                    ..Default::default()
                },
                other => bail!("unexpected command: {other}"),
            };
            conn.send(&response(reply)).await?;
        }
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();

    let out = session
        .execute("echo hi", Some("/tmp"), Some(1234))
        .await
        .unwrap();
    assert_eq!(out.exit_code, Some(7));
    assert_eq!(out.stdout, "out\n");
    assert_eq!(out.stderr, "err\n");
    assert!(out.stdout_truncated);
    assert!(!out.stderr_truncated);
    assert!(!out.timed_out);
    assert_eq!(out.error, None);

    let out = session.execute("fail", None, None).await.unwrap();
    assert_eq!(out.exit_code, None);
    assert_eq!(out.error.as_deref(), Some("boom"));

    let out = session.execute("slow", None, Some(500)).await.unwrap();
    assert_eq!(out.exit_code, None);
    assert!(out.timed_out);
    assert_eq!(out.error, None);
}

#[tokio::test]
async fn serializes_requests_and_ignores_unrelated_messages() {
    let stub = common::spawn_terminal_stub(true, |mut conn, received| async move {
        let first = read_msg(&mut conn).await?;
        common::record(&received, &first);
        let Some(message::Union::ExecCommand(first)) = first.union else {
            bail!("expected first ExecCommand");
        };
        let mut delay = Message::new();
        delay.set_test_delay(TestDelay {
            time: 42,
            from_client: false,
            ..Default::default()
        });
        conn.send(&delay).await?;
        let echo = read_msg(&mut conn).await?;
        common::record(&received, &echo);
        let Some(message::Union::TestDelay(echo)) = echo.union else {
            bail!("expected TestDelay echo, got {echo:?}");
        };
        assert_eq!(echo.time, 42);
        conn.send(&response(ExecCommandResponse {
            id: first.id,
            exit_code: 1,
            stdout: "first".to_owned(),
            ..Default::default()
        }))
        .await?;

        let second = read_msg(&mut conn).await?;
        common::record(&received, &second);
        let Some(message::Union::ExecCommand(second)) = second.union else {
            bail!("expected second ExecCommand");
        };
        assert!(second.id > first.id);
        conn.send(&response(ExecCommandResponse {
            id: second.id + 100,
            exit_code: 99,
            stdout: "stale".to_owned(),
            ..Default::default()
        }))
        .await?;
        conn.send(&response(ExecCommandResponse {
            id: second.id,
            exit_code: 2,
            stdout: "second".to_owned(),
            ..Default::default()
        }))
        .await?;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();

    let first = session.execute("first", None, None).await.unwrap();
    assert_eq!(first.exit_code, Some(1));
    assert_eq!(first.stdout, "first");
    let second = session.execute("second", None, None).await.unwrap();
    assert_eq!(second.exit_code, Some(2));
    assert_eq!(second.stdout, "second");

    let ids: Vec<i32> = stub
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|msg| match &msg.union {
            Some(message::Union::ExecCommand(request)) => Some(request.id),
            _ => None,
        })
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids[1] > ids[0]);
}

#[tokio::test]
async fn network_timeout_drops_connection() {
    let stub = common::spawn_terminal_stub(true, |mut conn, received| async move {
        let msg = read_msg(&mut conn).await?;
        common::record(&received, &msg);
        tokio::time::sleep(Duration::from_secs(12)).await;
        Ok(())
    })
    .await;
    let session = attach(&stub).await.unwrap();

    let started = Instant::now();
    let result = session.execute("hang", None, Some(10)).await;
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("timed out waiting for command response"));
    assert!(started.elapsed() >= Duration::from_secs(10));
    assert!(!session.is_alive());

    let again = session.execute("after", None, Some(10)).await;
    assert!(again.is_err());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(exec_count(&stub), 1);
}

#[test]
fn command_output_json_maps_exit_error_and_timeout() {
    let success = CommandOutput {
        exit_code: Some(7),
        stdout: "out".to_owned(),
        stderr: "err".to_owned(),
        timed_out: false,
        stdout_truncated: true,
        stderr_truncated: false,
        error: None,
    };
    let value = serde_json::to_value(&success).unwrap();
    assert_eq!(value["exit_code"], 7);
    assert_eq!(value["stdout"], "out");
    assert_eq!(value["stderr"], "err");
    assert_eq!(value["timed_out"], false);
    assert_eq!(value["stdout_truncated"], true);
    assert_eq!(value["stderr_truncated"], false);
    assert!(value["error"].is_null());

    let failed = CommandOutput {
        exit_code: None,
        error: Some("boom".to_owned()),
        ..success.clone()
    };
    let value = serde_json::to_value(&failed).unwrap();
    assert!(value["exit_code"].is_null());
    assert_eq!(value["error"], "boom");

    let timed_out = CommandOutput {
        exit_code: None,
        timed_out: true,
        error: None,
        ..success.clone()
    };
    let value = serde_json::to_value(&timed_out).unwrap();
    assert!(value["exit_code"].is_null());
    assert_eq!(value["timed_out"], true);
    assert!(value["error"].is_null());
}
