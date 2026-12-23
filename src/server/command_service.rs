use base::message_proto::{ExecCommand, ExecCommandResponse};
#[cfg(unix)]
use std::process::Stdio;
use std::{
    io::Read,
    thread,
    time::{Duration, Instant},
};

use super::terminal_service::UserToken;

pub const MAX_COMMAND_BYTES: usize = 64 * 1024;
pub const MAX_CWD_BYTES: usize = 4096;
pub const MAX_OUTPUT_BYTES: usize = 256 * 1024;
pub const DEFAULT_TIMEOUT_MS: u32 = 30_000;
pub const MAX_TIMEOUT_MS: u32 = 300_000;

pub async fn execute(request: ExecCommand, user_token: Option<UserToken>) -> ExecCommandResponse {
    let id = request.id;
    hbb_common::tokio::task::spawn_blocking(move || execute_blocking(request, user_token))
        .await
        .unwrap_or_else(|err| error_response(id, format!("command task failed: {err}")))
}

fn execute_blocking(request: ExecCommand, user_token: Option<UserToken>) -> ExecCommandResponse {
    let id = request.id;
    if request.command.trim().is_empty() {
        return error_response(id, "command is empty");
    }
    if request.command.len() > MAX_COMMAND_BYTES {
        return error_response(id, "command too long");
    }
    if request.cwd.len() > MAX_CWD_BYTES {
        return error_response(id, "working directory path too long");
    }
    let timeout_ms = normalize_timeout(request.timeout_ms);
    match run_command(&request.command, &request.cwd, timeout_ms, user_token) {
        Ok(output) => ExecCommandResponse {
            id,
            exit_code: output.exit_code,
            stdout: decode_output(&output.stdout, cfg!(windows)),
            stderr: decode_output(&output.stderr, cfg!(windows)),
            stdout_truncated: output.stdout_truncated,
            stderr_truncated: output.stderr_truncated,
            timed_out: output.timed_out,
            ..Default::default()
        },
        Err(err) => {
            hbb_common::log::warn!("command execution failed: {err}");
            error_response(id, err)
        }
    }
}

fn normalize_timeout(timeout_ms: u32) -> u32 {
    match timeout_ms {
        0 => DEFAULT_TIMEOUT_MS,
        value if value > MAX_TIMEOUT_MS => MAX_TIMEOUT_MS,
        value => value,
    }
}

fn decode_output(bytes: &[u8], windows: bool) -> String {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return text.to_owned();
    }
    #[cfg(windows)]
    if windows {
        if let Some(text) = decode_code_page(bytes, windows::Win32::Globalization::CP_OEMCP) {
            return text;
        }
    }
    let _ = windows;
    String::from_utf8_lossy(bytes).into_owned()
}

#[cfg(windows)]
fn decode_code_page(bytes: &[u8], codepage: u32) -> Option<String> {
    use windows::Win32::Globalization::{MultiByteToWideChar, MULTI_BYTE_TO_WIDE_CHAR_FLAGS};

    unsafe {
        let len = MultiByteToWideChar(codepage, MULTI_BYTE_TO_WIDE_CHAR_FLAGS(0), bytes, None);
        if len <= 0 {
            return None;
        }
        let mut wide = vec![0u16; len as usize];
        let written = MultiByteToWideChar(
            codepage,
            MULTI_BYTE_TO_WIDE_CHAR_FLAGS(0),
            bytes,
            Some(&mut wide),
        );
        if written <= 0 {
            return None;
        }
        Some(String::from_utf16_lossy(&wide[..written as usize]))
    }
}

fn error_response(id: i32, message: impl Into<String>) -> ExecCommandResponse {
    ExecCommandResponse {
        id,
        error: message.into(),
        exit_code: -1,
        ..Default::default()
    }
}

struct RunOutput {
    exit_code: i32,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    stdout_truncated: bool,
    stderr_truncated: bool,
    timed_out: bool,
}

fn spawn_reader<R: Read + Send + 'static>(mut reader: R) -> thread::JoinHandle<(Vec<u8>, bool)> {
    thread::spawn(move || {
        let mut output = Vec::new();
        let mut truncated = false;
        let mut chunk = [0u8; 8192];
        loop {
            match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    let remaining = MAX_OUTPUT_BYTES.saturating_sub(output.len());
                    if remaining > 0 {
                        let take = remaining.min(n);
                        output.extend_from_slice(&chunk[..take]);
                        if take < n {
                            truncated = true;
                        }
                    } else {
                        truncated = true;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        (output, truncated)
    })
}

fn join_reader(handle: thread::JoinHandle<(Vec<u8>, bool)>) -> (Vec<u8>, bool) {
    handle.join().unwrap_or_else(|_| (Vec::new(), false))
}

struct Readers {
    stdout: thread::JoinHandle<(Vec<u8>, bool)>,
    stderr: thread::JoinHandle<(Vec<u8>, bool)>,
}

impl Readers {
    fn new(stdout: impl Read + Send + 'static, stderr: impl Read + Send + 'static) -> Self {
        Self {
            stdout: spawn_reader(stdout),
            stderr: spawn_reader(stderr),
        }
    }

    fn wait_until(&self, deadline: Instant) -> bool {
        while !(self.stdout.is_finished() && self.stderr.is_finished()) {
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(10));
        }
        true
    }

    fn join(self) -> ((Vec<u8>, bool), (Vec<u8>, bool)) {
        (join_reader(self.stdout), join_reader(self.stderr))
    }
}

#[cfg(unix)]
fn run_command(
    command: &str,
    cwd: &str,
    timeout_ms: u32,
    _user_token: Option<UserToken>,
) -> Result<RunOutput, String> {
    use std::{
        os::unix::process::{CommandExt, ExitStatusExt},
        process::Command,
    };

    let mut cmd = Command::new("/bin/sh");
    cmd.arg("-c")
        .arg(command)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    if !cwd.is_empty() {
        cmd.current_dir(cwd);
    }
    let mut child = cmd
        .spawn()
        .map_err(|err| format!("failed to spawn command: {err}"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "stdout pipe unavailable".to_owned())?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| "stderr pipe unavailable".to_owned())?;
    let readers = Readers::new(stdout, stderr);
    let pid = child.id() as i32;

    let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
    let mut timed_out = false;
    let status = loop {
        match child
            .try_wait()
            .map_err(|err| format!("failed to wait for command: {err}"))?
        {
            Some(status) => break status,
            None => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    unsafe {
                        hbb_common::libc::kill(-pid, hbb_common::libc::SIGKILL);
                    }
                    let _ = child.kill();
                    break child
                        .wait()
                        .map_err(|err| format!("failed to reap command: {err}"))?;
                }
                thread::sleep(Duration::from_millis(10));
            }
        }
    };

    if !timed_out && !readers.wait_until(deadline) {
        timed_out = true;
        unsafe {
            hbb_common::libc::kill(-pid, hbb_common::libc::SIGKILL);
        }
    }
    let ((stdout, stdout_truncated), (stderr, stderr_truncated)) = readers.join();
    let exit_code = if timed_out {
        -1
    } else {
        status
            .code()
            .or_else(|| status.signal().map(|signal| 128 + signal))
            .unwrap_or(-1)
    };
    Ok(RunOutput {
        exit_code,
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
        timed_out,
    })
}

#[cfg(windows)]
fn run_command(
    command: &str,
    cwd: &str,
    timeout_ms: u32,
    user_token: Option<UserToken>,
) -> Result<RunOutput, String> {
    match user_token {
        Some(token) => run_with_user_token(command, cwd, timeout_ms, token),
        None => run_as_self(command, cwd, timeout_ms),
    }
}

#[cfg(windows)]
fn comspec() -> std::ffi::OsString {
    std::env::var_os("COMSPEC")
        .or_else(|| {
            std::env::var_os("SystemRoot").map(|root| {
                std::path::Path::new(&root)
                    .join("System32")
                    .join("cmd.exe")
                    .into()
            })
        })
        .unwrap_or_else(|| "cmd.exe".into())
}

#[cfg(windows)]
fn wide_os(value: &std::ffi::OsStr) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    value.encode_wide().chain(std::iter::once(0)).collect()
}

#[cfg(windows)]
fn cmd_command_line(comspec: &std::ffi::OsStr, command: &str) -> String {
    format!("\"{}\" /d /s /c \"{}\"", comspec.to_string_lossy(), command)
}

#[cfg(windows)]
fn run_as_self(command: &str, cwd: &str, timeout_ms: u32) -> Result<RunOutput, String> {
    use std::os::windows::io::FromRawHandle;
    use windows::{
        core::{PCWSTR, PWSTR},
        Win32::{
            Foundation::{CloseHandle, WAIT_OBJECT_0},
            System::{
                JobObjects::{AssignProcessToJobObject, TerminateJobObject},
                Threading::{
                    CreateProcessW, GetExitCodeProcess, ResumeThread, TerminateProcess,
                    WaitForSingleObject, CREATE_NO_WINDOW, CREATE_SUSPENDED, PROCESS_INFORMATION,
                    STARTF_USESTDHANDLES, STARTUPINFOW,
                },
            },
        },
    };

    let (stdin_read, stdin_write) = create_pipe()?;
    let stdin_read = OwnedHandle::new(stdin_read);
    unsafe {
        let _ = CloseHandle(stdin_write);
    }
    let (stdout_read, stdout_write) = create_pipe()?;
    let stdout_read = OwnedHandle::new(stdout_read);
    let stdout_write = OwnedHandle::new(stdout_write);
    let (stderr_read, stderr_write) = create_pipe()?;
    let stderr_read = OwnedHandle::new(stderr_read);
    let stderr_write = OwnedHandle::new(stderr_write);
    let job = OwnedHandle::new(create_job()?);

    let comspec = comspec();
    let app_wide = wide_os(&comspec);
    let cmd_line = cmd_command_line(&comspec, command);
    let mut cmd_wide = wide_os(std::ffi::OsStr::new(&cmd_line));
    let cwd_wide = if cwd.is_empty() {
        None
    } else {
        Some(wide_os(std::ffi::OsStr::new(cwd)))
    };
    let cwd_ptr = cwd_wide
        .as_ref()
        .map(|wide| PCWSTR::from_raw(wide.as_ptr()))
        .unwrap_or_else(PCWSTR::null);

    let mut si = unsafe { std::mem::zeroed::<STARTUPINFOW>() };
    si.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = stdin_read.get();
    si.hStdOutput = stdout_write.get();
    si.hStdError = stderr_write.get();
    let mut pi = unsafe { std::mem::zeroed::<PROCESS_INFORMATION>() };

    let created = unsafe {
        CreateProcessW(
            PCWSTR::from_raw(app_wide.as_ptr()),
            Some(PWSTR::from_raw(cmd_wide.as_mut_ptr())),
            None,
            None,
            true,
            CREATE_NO_WINDOW | CREATE_SUSPENDED,
            None,
            cwd_ptr,
            &si,
            &mut pi,
        )
    };
    if let Err(err) = created {
        return Err(format!("failed to create process: {err}"));
    }
    let thread_handle = OwnedHandle::new(pi.hThread);
    let process_handle = OwnedHandle::new(pi.hProcess);
    if let Err(err) = unsafe { AssignProcessToJobObject(job.get(), process_handle.get()) } {
        unsafe {
            let _ = TerminateProcess(process_handle.get(), 1);
            let _ = WaitForSingleObject(process_handle.get(), 5000);
        }
        return Err(format!("failed to assign command to job: {err}"));
    }
    if unsafe { ResumeThread(thread_handle.get()) } == u32::MAX {
        unsafe {
            let _ = TerminateJobObject(job.get(), 1);
            let _ = WaitForSingleObject(process_handle.get(), 5000);
        }
        return Err("failed to resume command process".to_owned());
    }
    drop(thread_handle);
    drop(stdin_read);
    drop(stdout_write);
    drop(stderr_write);

    let stdout_file = unsafe { std::fs::File::from_raw_handle(stdout_read.release().0) };
    let stderr_file = unsafe { std::fs::File::from_raw_handle(stderr_read.release().0) };
    let readers = Readers::new(stdout_file, stderr_file);

    let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
    let mut timed_out = false;
    let exit_code = loop {
        if unsafe { WaitForSingleObject(process_handle.get(), 0) } == WAIT_OBJECT_0 {
            let mut code = 0u32;
            unsafe { GetExitCodeProcess(process_handle.get(), &mut code) }
                .map_err(|err| format!("failed to get exit code: {err}"))?;
            break code as i32;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            unsafe {
                let terminated = TerminateJobObject(job.get(), 1).is_ok();
                if !terminated {
                    let _ = TerminateProcess(process_handle.get(), 1);
                }
                let _ = WaitForSingleObject(process_handle.get(), 5000);
            }
            break -1;
        }
        thread::sleep(Duration::from_millis(10));
    };

    if !timed_out && !readers.wait_until(deadline) {
        timed_out = true;
        unsafe {
            if TerminateJobObject(job.get(), 1).is_err() {
                let _ = TerminateProcess(process_handle.get(), 1);
            }
        }
    }
    let ((stdout, stdout_truncated), (stderr, stderr_truncated)) = readers.join();
    Ok(RunOutput {
        exit_code: if timed_out { -1 } else { exit_code },
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
        timed_out,
    })
}

#[cfg(windows)]
struct OwnedHandle(windows::Win32::Foundation::HANDLE);

#[cfg(windows)]
impl OwnedHandle {
    fn new(handle: windows::Win32::Foundation::HANDLE) -> Self {
        Self(handle)
    }

    fn get(&self) -> windows::Win32::Foundation::HANDLE {
        self.0
    }

    fn release(mut self) -> windows::Win32::Foundation::HANDLE {
        let handle = self.0;
        self.0 = windows::Win32::Foundation::HANDLE::default();
        handle
    }
}

#[cfg(windows)]
impl Drop for OwnedHandle {
    fn drop(&mut self) {
        if !self.0.is_invalid() {
            unsafe {
                let _ = windows::Win32::Foundation::CloseHandle(self.0);
            }
        }
    }
}

#[cfg(windows)]
fn create_job() -> Result<windows::Win32::Foundation::HANDLE, String> {
    use windows::{core::PCWSTR, Win32::System::JobObjects::CreateJobObjectW};
    unsafe { CreateJobObjectW(None, PCWSTR::null()) }
        .map_err(|err| format!("failed to create job: {err}"))
}

#[cfg(windows)]
fn create_pipe() -> Result<
    (
        windows::Win32::Foundation::HANDLE,
        windows::Win32::Foundation::HANDLE,
    ),
    String,
> {
    use windows::Win32::{
        Foundation::HANDLE, Security::SECURITY_ATTRIBUTES, System::Pipes::CreatePipe,
    };
    let mut read = HANDLE::default();
    let mut write = HANDLE::default();
    let attrs = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: std::ptr::null_mut(),
        bInheritHandle: true.into(),
    };
    unsafe { CreatePipe(&mut read, &mut write, Some(&attrs), 0) }
        .map_err(|err| format!("failed to create pipe: {err}"))?;
    Ok((read, write))
}

#[cfg(windows)]
struct EnvironmentBlockGuard {
    ptr: *mut std::ffi::c_void,
}

#[cfg(windows)]
impl Drop for EnvironmentBlockGuard {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe {
                let _ = windows::Win32::System::Environment::DestroyEnvironmentBlock(self.ptr);
            }
        }
    }
}

#[cfg(windows)]
fn run_with_user_token(
    command: &str,
    cwd: &str,
    timeout_ms: u32,
    token: UserToken,
) -> Result<RunOutput, String> {
    use std::{ffi::c_void, os::windows::io::FromRawHandle, ptr};
    use windows::{
        core::{PCWSTR, PWSTR},
        Win32::{
            Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0},
            System::{
                Environment::CreateEnvironmentBlock,
                JobObjects::{AssignProcessToJobObject, TerminateJobObject},
                Threading::{
                    CreateProcessAsUserW, GetExitCodeProcess, ResumeThread, TerminateProcess,
                    WaitForSingleObject, CREATE_NO_WINDOW, CREATE_SUSPENDED,
                    CREATE_UNICODE_ENVIRONMENT, PROCESS_CREATION_FLAGS, PROCESS_INFORMATION,
                    STARTF_USESTDHANDLES, STARTUPINFOW,
                },
            },
        },
    };

    let (stdin_read, stdin_write) = create_pipe()?;
    let stdin_read = OwnedHandle::new(stdin_read);
    unsafe {
        let _ = CloseHandle(stdin_write);
    }
    let (stdout_read, stdout_write) = create_pipe()?;
    let stdout_read = OwnedHandle::new(stdout_read);
    let stdout_write = OwnedHandle::new(stdout_write);
    let (stderr_read, stderr_write) = create_pipe()?;
    let stderr_read = OwnedHandle::new(stderr_read);
    let stderr_write = OwnedHandle::new(stderr_write);
    let job = OwnedHandle::new(create_job()?);

    let comspec = comspec();
    let app_wide = wide_os(&comspec);
    let cmd_line = cmd_command_line(&comspec, command);
    let mut cmd_wide = wide_os(std::ffi::OsStr::new(&cmd_line));
    let cwd_wide = if cwd.is_empty() {
        None
    } else {
        Some(wide_os(std::ffi::OsStr::new(cwd)))
    };

    let mut si = unsafe { std::mem::zeroed::<STARTUPINFOW>() };
    si.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = stdin_read.get();
    si.hStdOutput = stdout_write.get();
    si.hStdError = stderr_write.get();
    let mut pi = unsafe { std::mem::zeroed::<PROCESS_INFORMATION>() };

    let mut environment: *mut c_void = ptr::null_mut();
    let env_ok = unsafe {
        CreateEnvironmentBlock(&mut environment, Some(HANDLE(token.as_raw() as _)), true)
    }
    .is_ok();
    let _env_guard = if env_ok && !environment.is_null() {
        Some(EnvironmentBlockGuard { ptr: environment })
    } else {
        None
    };
    let creation_flags = CREATE_NO_WINDOW
        | CREATE_SUSPENDED
        | if env_ok {
            CREATE_UNICODE_ENVIRONMENT
        } else {
            PROCESS_CREATION_FLAGS(0)
        };
    let cwd_ptr = cwd_wide
        .as_ref()
        .map(|wide| PCWSTR::from_raw(wide.as_ptr()))
        .unwrap_or_else(PCWSTR::null);

    let created = unsafe {
        CreateProcessAsUserW(
            Some(HANDLE(token.as_raw() as _)),
            PCWSTR::from_raw(app_wide.as_ptr()),
            Some(PWSTR::from_raw(cmd_wide.as_mut_ptr())),
            None,
            None,
            true,
            creation_flags,
            if env_ok {
                Some(environment as *const c_void)
            } else {
                None
            },
            cwd_ptr,
            &si,
            &mut pi,
        )
    };
    if let Err(err) = created {
        return Err(format!("failed to create process: {err}"));
    }
    let thread_handle = OwnedHandle::new(pi.hThread);
    let process_handle = OwnedHandle::new(pi.hProcess);
    if let Err(err) = unsafe { AssignProcessToJobObject(job.get(), process_handle.get()) } {
        unsafe {
            let _ = TerminateProcess(process_handle.get(), 1);
            let _ = WaitForSingleObject(process_handle.get(), 5000);
        }
        return Err(format!("failed to assign command to job: {err}"));
    }
    if unsafe { ResumeThread(thread_handle.get()) } == u32::MAX {
        unsafe {
            let _ = TerminateJobObject(job.get(), 1);
            let _ = WaitForSingleObject(process_handle.get(), 5000);
        }
        return Err("failed to resume command process".to_owned());
    }
    drop(thread_handle);
    drop(stdin_read);
    drop(stdout_write);
    drop(stderr_write);

    let stdout_file = unsafe { std::fs::File::from_raw_handle(stdout_read.release().0) };
    let stderr_file = unsafe { std::fs::File::from_raw_handle(stderr_read.release().0) };
    let readers = Readers::new(stdout_file, stderr_file);

    let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
    let mut timed_out = false;
    let exit_code = loop {
        if unsafe { WaitForSingleObject(process_handle.get(), 0) } == WAIT_OBJECT_0 {
            let mut code = 0u32;
            unsafe { GetExitCodeProcess(process_handle.get(), &mut code) }
                .map_err(|err| format!("failed to get exit code: {err}"))?;
            break code as i32;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            unsafe {
                let terminated = TerminateJobObject(job.get(), 1).is_ok();
                if !terminated {
                    let _ = TerminateProcess(process_handle.get(), 1);
                }
                let _ = WaitForSingleObject(process_handle.get(), 5000);
            }
            break -1;
        }
        thread::sleep(Duration::from_millis(10));
    };

    if !timed_out && !readers.wait_until(deadline) {
        timed_out = true;
        unsafe {
            if TerminateJobObject(job.get(), 1).is_err() {
                let _ = TerminateProcess(process_handle.get(), 1);
            }
        }
    }
    let ((stdout, stdout_truncated), (stderr, stderr_truncated)) = readers.join();
    Ok(RunOutput {
        exit_code: if timed_out { -1 } else { exit_code },
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
        timed_out,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::{
        fs,
        path::PathBuf,
        time::{Duration, Instant},
    };

    fn request(command: &str, timeout_ms: u32) -> ExecCommand {
        ExecCommand {
            id: 7,
            command: command.to_owned(),
            cwd: String::new(),
            timeout_ms,
            ..Default::default()
        }
    }

    #[cfg(unix)]
    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "rustdesk-command-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn normalize_timeout_clamps_values() {
        assert_eq!(normalize_timeout(0), DEFAULT_TIMEOUT_MS);
        assert_eq!(normalize_timeout(1500), 1500);
        assert_eq!(normalize_timeout(MAX_TIMEOUT_MS + 1), MAX_TIMEOUT_MS);
    }

    #[test]
    fn rejects_empty_oversized_and_invalid_input() {
        assert!(!execute_blocking(request("   ", 0), None).error.is_empty());
        let oversized = "x".repeat(MAX_COMMAND_BYTES + 1);
        assert!(!execute_blocking(request(&oversized, 0), None)
            .error
            .is_empty());
        let mut long_cwd = request("echo hi", 0);
        long_cwd.cwd = "x".repeat(MAX_CWD_BYTES + 1);
        assert!(!execute_blocking(long_cwd, None).error.is_empty());
        let mut bad_cwd = request("echo hi", 0);
        bad_cwd.cwd = "/definitely/not/a/real/dir/rustdesk-command".to_owned();
        assert!(!execute_blocking(bad_cwd, None).error.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn runs_command_and_splits_stdout_stderr() {
        let response = execute_blocking(
            request("printf 'out\\n'; printf 'err\\n' >&2; exit 7", 0),
            None,
        );
        assert_eq!(response.id, 7);
        assert_eq!(response.error, "");
        assert_eq!(response.exit_code, 7);
        assert_eq!(response.stdout, "out\n");
        assert_eq!(response.stderr, "err\n");
        assert!(!response.timed_out);
        assert!(!response.stdout_truncated);
        assert!(!response.stderr_truncated);
    }

    #[cfg(unix)]
    #[test]
    fn applies_cwd() {
        let dir = temp_dir("cwd");
        let mut req = request("pwd", 0);
        req.cwd = dir.to_string_lossy().into_owned();
        let response = execute_blocking(req, None);
        let expected = fs::canonicalize(&dir).unwrap();
        assert_eq!(response.error, "");
        assert_eq!(response.exit_code, 0);
        assert_eq!(fs::canonicalize(response.stdout.trim()).unwrap(), expected);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn truncates_large_output_without_blocking() {
        let response = execute_blocking(request("yes x | head -c 300000", 0), None);
        assert_eq!(response.error, "");
        assert_eq!(response.exit_code, 0);
        assert_eq!(response.stdout.len(), MAX_OUTPUT_BYTES);
        assert!(response.stdout_truncated);
        assert!(!response.stderr_truncated);
    }

    #[cfg(unix)]
    #[test]
    fn lossy_decodes_invalid_utf8() {
        let response = execute_blocking(request("printf '\\377'", 0), None);
        assert_eq!(response.error, "");
        assert!(response.stdout.contains('\u{FFFD}'));
    }

    #[cfg(unix)]
    #[test]
    fn times_out_and_kills_process_tree() {
        let dir = temp_dir("timeout");
        let pid_file = dir.join("pid");
        let mut req = request(
            &format!("sleep 30 & echo $! > {}; wait", pid_file.display()),
            300,
        );
        req.cwd = dir.to_string_lossy().into_owned();
        let started = Instant::now();
        let response = execute_blocking(req, None);
        assert_eq!(response.error, "");
        assert!(response.timed_out);
        assert_eq!(response.exit_code, -1);
        assert!(started.elapsed() < Duration::from_secs(5));

        let pid = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse::<i32>()
            .unwrap();
        let mut alive = true;
        for _ in 0..50 {
            let ret = unsafe { hbb_common::libc::kill(pid, 0) };
            if ret == -1 {
                alive = false;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if alive {
            unsafe {
                hbb_common::libc::kill(pid, hbb_common::libc::SIGKILL);
            }
        }
        let _ = fs::remove_dir_all(&dir);
        assert!(!alive, "child process {pid} survived timeout");
    }

    #[cfg(unix)]
    #[test]
    fn times_out_when_background_child_holds_pipes() {
        let dir = temp_dir("background");
        let pid_file = dir.join("pid");
        let mut req = request(
            &format!("sleep 5 & echo $! > {}; echo hi", pid_file.display()),
            300,
        );
        req.cwd = dir.to_string_lossy().into_owned();
        let started = Instant::now();
        let response = execute_blocking(req, None);
        assert_eq!(response.error, "");
        assert!(response.timed_out);
        assert_eq!(response.exit_code, -1);
        assert!(started.elapsed() < Duration::from_secs(2));

        let pid = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse::<i32>()
            .unwrap();
        let mut alive = true;
        for _ in 0..50 {
            if unsafe { hbb_common::libc::kill(pid, 0) } == -1 {
                alive = false;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if alive {
            unsafe {
                hbb_common::libc::kill(pid, hbb_common::libc::SIGKILL);
            }
        }
        let _ = fs::remove_dir_all(&dir);
        assert!(!alive, "background child {pid} survived timeout");
    }

    #[cfg(windows)]
    #[test]
    fn runs_quoted_command_path_on_windows() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!(
            "rustdesk command {}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let bat = dir.join("hello.bat");
        fs::write(&bat, "@echo quoted-ok\r\n").unwrap();
        let response = execute_blocking(request(&format!("\"{}\"", bat.display()), 0), None);
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(response.error, "");
        assert_eq!(response.exit_code, 0);
        assert!(
            response.stdout.to_ascii_lowercase().contains("quoted-ok"),
            "stdout: {}",
            response.stdout
        );
    }

    #[cfg(windows)]
    #[test]
    fn runs_command_and_decodes_oem_output_on_windows() {
        let response = execute_blocking(request("echo hello", 0), None);
        assert_eq!(response.error, "");
        assert_eq!(response.exit_code, 0);
        assert!(response.stdout.to_ascii_lowercase().contains("hello"));
        let decoded = decode_output(b"hello", true);
        assert_eq!(decoded, "hello");
        let decoded_gbk = decode_code_page(&[0xD6, 0xD0, 0xCE, 0xC4], 936);
        assert_eq!(decoded_gbk.as_deref(), Some("中文"));
    }
}
