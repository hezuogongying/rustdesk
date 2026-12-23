use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use base::message_proto::{message, misc, ExecCommand, ExecCommandResponse, Message};
use hbb_common::{
    anyhow::{anyhow, bail},
    config::READ_TIMEOUT,
    log,
    protobuf::Message as _,
    ResultType, Stream,
};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::{
    rendezvous,
    session::{self, SessionConfig},
};

const DEFAULT_TIMEOUT_MS: u32 = 30_000;
const MAX_TIMEOUT_MS: u32 = 300_000;
const NETWORK_GRACE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CommandOutput {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub timed_out: bool,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub error: Option<String>,
}

pub struct CommandSession {
    tx: mpsc::Sender<Command>,
    alive: Arc<AtomicBool>,
}

enum Command {
    Execute {
        command: String,
        cwd: Option<String>,
        timeout_ms: Option<u32>,
        reply: oneshot::Sender<ResultType<CommandOutput>>,
    },
    Shutdown,
}

impl CommandSession {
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
        let (peer_info, _permissions) = session::login_terminal(&mut conn, &cfg).await?;
        if !peer_info
            .features
            .as_ref()
            .map(|features| features.command)
            .unwrap_or(false)
        {
            bail!("peer does not support remote command execution; upgrade RustDesk on the peer");
        }
        let (tx, rx) = mpsc::channel(8);
        let alive = Arc::new(AtomicBool::new(true));
        tokio::spawn(run_actor(conn, rx, alive.clone()));
        Ok(Self { tx, alive })
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    pub async fn shutdown(&self) {
        self.alive.store(false, Ordering::SeqCst);
        let _ = self.tx.send(Command::Shutdown).await;
    }

    pub async fn execute(
        &self,
        command: &str,
        cwd: Option<&str>,
        timeout_ms: Option<u32>,
    ) -> ResultType<CommandOutput> {
        if !self.is_alive() {
            bail!("command connection is closed");
        }
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Execute {
                command: command.to_owned(),
                cwd: cwd.map(str::to_owned),
                timeout_ms,
                reply,
            })
            .await
            .map_err(|_| anyhow!("command connection is closed"))?;
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(anyhow!("command connection is closed")),
        }
    }
}

fn normalize_timeout(timeout_ms: Option<u32>) -> u32 {
    let timeout_ms = timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    if timeout_ms == 0 {
        DEFAULT_TIMEOUT_MS
    } else {
        timeout_ms.min(MAX_TIMEOUT_MS)
    }
}

fn map_response(response: ExecCommandResponse) -> CommandOutput {
    let error = (!response.error.is_empty()).then_some(response.error);
    let exit_code = if error.is_some() || response.timed_out {
        None
    } else {
        Some(response.exit_code)
    };
    CommandOutput {
        exit_code,
        stdout: response.stdout,
        stderr: response.stderr,
        timed_out: response.timed_out,
        stdout_truncated: response.stdout_truncated,
        stderr_truncated: response.stderr_truncated,
        error,
    }
}

fn exec_command_message(id: i32, command: String, cwd: Option<String>, timeout_ms: u32) -> Message {
    let mut msg = Message::new();
    msg.set_exec_command(ExecCommand {
        id,
        command,
        cwd: cwd.unwrap_or_default(),
        timeout_ms,
        ..Default::default()
    });
    msg
}

async fn echo_test_delay(
    conn: &mut Stream,
    delay: base::message_proto::TestDelay,
) -> ResultType<()> {
    let mut echo = Message::new();
    echo.set_test_delay(delay);
    conn.send(&echo)
        .await
        .map_err(|err| anyhow!("failed to reply to TestDelay: {err}"))
}

fn close_reason(msg: &Message) -> Option<String> {
    if let Some(message::Union::Misc(misc)) = &msg.union {
        if let Some(misc::Union::CloseReason(reason)) = &misc.union {
            if !reason.is_empty() {
                return Some(format!("peer closed the session: {reason}"));
            }
        }
    }
    None
}

async fn run_actor(mut conn: Stream, mut rx: mpsc::Receiver<Command>, alive: Arc<AtomicBool>) {
    let mut next_id: i32 = 1;
    let reason = 'outer: loop {
        let exec = tokio::select! {
            frame = conn.next() => {
                match frame {
                    Some(Ok(bytes)) => match Message::parse_from_bytes(&bytes) {
                        Ok(msg) => {
                            if let Some(message::Union::TestDelay(t)) = &msg.union {
                                if !t.from_client {
                                    if let Err(err) = echo_test_delay(&mut conn, t.clone()).await {
                                        break err.to_string();
                                    }
                                }
                            } else if let Some(reason) = close_reason(&msg) {
                                break reason;
                            }
                        }
                        Err(err) => log::trace!("ignoring malformed command message: {err}"),
                    },
                    Some(Err(err)) => break format!("command connection error: {err}"),
                    None => break "connection closed by peer".to_owned(),
                }
                continue;
            }
            cmd = rx.recv() => match cmd {
                None => break "command connection closed".to_owned(),
                Some(Command::Shutdown) => break "command connection closed".to_owned(),
                Some(Command::Execute {
                    command,
                    cwd,
                    timeout_ms,
                    reply,
                }) => (command, cwd, timeout_ms, reply),
            },
        };
        let (command, cwd, timeout_ms, reply) = exec;
        let timeout_ms = normalize_timeout(timeout_ms);
        let id = next_id;
        next_id = next_id.wrapping_add(1).max(1);
        let msg = exec_command_message(id, command, cwd, timeout_ms);
        if let Err(err) = conn.send(&msg).await {
            let _ = reply.send(Err(anyhow!("failed to send command: {err}")));
            break format!("command connection error: {err}");
        }
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(timeout_ms as u64) + NETWORK_GRACE;
        loop {
            match tokio::time::timeout_at(deadline, conn.next()).await {
                Err(_) => {
                    let _ = reply.send(Err(anyhow!("timed out waiting for command response")));
                    break 'outer "command connection timed out".to_owned();
                }
                Ok(None) => {
                    let _ = reply.send(Err(anyhow!("connection closed by peer")));
                    break 'outer "connection closed by peer".to_owned();
                }
                Ok(Some(Err(err))) => {
                    let _ = reply.send(Err(anyhow!("command connection error: {err}")));
                    break 'outer format!("command connection error: {err}");
                }
                Ok(Some(Ok(bytes))) => match Message::parse_from_bytes(&bytes) {
                    Ok(msg) => match msg.union {
                        Some(message::Union::TestDelay(t)) if !t.from_client => {
                            if let Err(err) = echo_test_delay(&mut conn, t).await {
                                let _ = reply.send(Err(err));
                                break 'outer "command connection error".to_owned();
                            }
                        }
                        Some(message::Union::ExecCommandResponse(response))
                            if response.id == id =>
                        {
                            let _ = reply.send(Ok(map_response(response)));
                            break;
                        }
                        Some(_) => {
                            if let Some(reason) = close_reason(&msg) {
                                let _ = reply.send(Err(anyhow!("{reason}")));
                                break 'outer reason;
                            }
                        }
                        None => {}
                    },
                    Err(err) => log::trace!("ignoring malformed command message: {err}"),
                },
            }
        }
    };
    alive.store(false, Ordering::SeqCst);
    while let Ok(cmd) = rx.try_recv() {
        if let Command::Execute { reply, .. } = cmd {
            let _ = reply.send(Err(anyhow!("{reason}")));
        }
    }
}
