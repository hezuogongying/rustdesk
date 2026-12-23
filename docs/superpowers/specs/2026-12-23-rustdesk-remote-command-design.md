# RustDesk 远程执行命令（ExecCommand）设计

- 日期：2026-12-23
- 分支：`feat/mcp-server`
- 状态：待评审

## 意图和背景

毕工希望 MCP 像向日葵 MCP 的 `control_command` 一样，提供“远程执行命令”的能力，主要用于远程到 Windows 7 机器时执行一次命令并取回输出。RustDesk 已有交互式 Terminal 功能，但它是基于 `portable_pty` 的 PTY 终端；在 Windows 上依赖 ConPTY，而 ConPTY 从 Windows 10 才提供。Windows 7 上 `portable_pty::win::check_support()` 失败，`PeerInfo.features.terminal` 为 `false`，现有终端无法使用。

因此不改现有终端，而是在协议层增加一个一次性的 shell 命令执行 RPC（`ExecCommand`），server 端独立实现进程启动、输出采集、超时与进程树清理；MCP 端新增 `command_exec` 工具。该能力不依赖 ConPTY，可在 Windows 7 上工作。

已选定方案：协议级远程命令执行 RPC + MCP（方案 1）。

## 目标

- 远程执行一条非交互式 shell 命令，支持指定工作目录和超时时间。
- 分别返回 `stdout`、`stderr`、退出码，以及超时和截断标记。
- 在 Windows 7 上可用；Windows 上不依赖 ConPTY。
- 复用现有 Terminal 登录流程、`enable-terminal` 权限和远程认证/用户令牌，不新增权限项、选项键或 Flutter UI。
- 老版本受控端能识别不支持并给出明确错误，不挂起、不误走远程桌面会话。
- 进程按登录上下文执行：与现有 Terminal 一致（Windows 服务模式优先当前登录用户令牌，否则当前进程用户；Unix 当前用户）。
- 新逻辑放在独立模块，`connection.rs` 只加薄钩子。

## 非目标

- 不做交互式 shell、标准输入、流式输出、命令取消、持久 shell 会话或重连恢复。
- 不做后台任务、环境变量注入、工作目录会话保持。
- 不做 UAC 提权或跨用户提权；执行身份沿用 Terminal 登录阶段取得的用户令牌。
- 不新增 MCP 之外的控制端 UI（不修改 Flutter）。
- 不新增独立权限开关或本地化文案；复用 `enable-terminal`（终端本身已授予任意命令执行能力，两者权限等价）。
- 不做端口转发、文件传输或剪贴板相关的改动。

## 反目标（即使技术上可行也不做）

- 不用模拟 GUI 键盘向 CMD/PowerShell 窗口输入命令来绕过 ConPTY 限制：脆弱、依赖窗口焦点、无法可靠分离 stdout/stderr。
- 不把命令文本或完整输出写入日志。日志最多记录失败原因和退出状态，避免泄露命令中的口令或输出中的敏感信息。
- 不让新客户端对不支持该协议的旧服务端误发起远程桌面连接；MCP 必须在发送 `ExecCommand` 前确认 `PeerInfo.features.command == true`。

## 约束

- 协议定义在 `libs/base/protos/message.proto`，由 `libs/base/build.rs` 通过 `protobuf_codegen` 生成 Rust 代码；新增字段必须保持 protobuf 线格式兼容。
- 遵循仓库 `AGENTS.md`：最小 diff、每个 crate 一个 `use` 块、生产代码避免 `unwrap()/expect()`、新业务逻辑放独立模块、不重构无关代码。
- 服务端 `connection.rs` 的已认证连接有消息作用域校验（`is_terminal_scoped_message` 等）；`ExecCommand` 必须显式加入 Terminal 连接允许列表，否则会被拒绝。
- 服务端只在桌面平台（非 Android/iOS）声明支持。
- 响应消息大小受限：每条流最多保留 256 KiB，剩余数据继续读取丢弃并标记截断，避免管道阻塞和内存膨胀。
- 命令执行是阻塞操作，必须放到 `tokio::task::spawn_blocking`，不得在 Tokio worker 上阻塞等待子进程。
- 命令长度上限 64 KiB，`cwd` 长度上限 4096 字节；`timeout_ms` 为 0/缺省按 30000 ms，超过 300000 ms 钳制为 300000 ms。

## 实现方案对比

### 方案 A：MCP 侧驱动远程 GUI 终端（否决）

让 MCP 打开普通远程桌面或终端窗口，用键盘模拟输入命令、读取剪贴板输出。实现快但依赖焦点和窗口状态，难以拿到退出码、难以区分 stdout/stderr，Windows 7 的终端窗口行为也不稳定。否决。

### 方案 B：新增独立登录类型、权限项和 Flutter UI（否决）

新增 `LoginRequest` 的独立 `Command` union、`enable-command` 选项、权限枚举、Flutter 开关和翻译。改动面最大，且旧服务端收到未知 `LoginRequest` union 时可能按普通远程桌面连接处理，兼容性更差。否决。

### 方案 C：复用 Terminal 登录 + 新增 `ExecCommand` 消息对（选定）

MCP 用现有的 `LoginRequest::Terminal` 建立一条专用连接（`service_id` 为空），复用 Terminal 的权限检查、OS 登录/用户令牌认证和连接审计。登录后只发送新的 `ExecCommand` 消息、接收 `ExecCommandResponse`；服务端用新的 `command_service` 模块执行命令。服务端额外在 `PeerInfo.features` 增加 `command` 标志，MCP 据此判断对端是否支持。

选它的原因：不新增权限和 UI；完全避开 ConPTY；协议改动仅新增两个 oneof 分支和一个 feature 位；老客户端不受影响。

需要说明的副作用：复用 Terminal 登录会在登录成功后调用 `init_terminal_service()`。经核对，`terminal_service::new()` 只是创建内存中的服务注册项并启动轮询输出的轻量线程（每 30 ms），不会创建 PTY，也不调用 ConPTY；只有收到 `OpenTerminal` 才会真正调用 `portable_pty`。因此 Windows 7 上不会因 ConPTY 不可用而失败；连接断开时该服务会被清理。这是为最小改动接受的代价，不新增 `Connection` 状态。

## 协议设计

在 `libs/base/protos/message.proto` 增加：

```proto
message Features {
  bool privacy_mode = 1;
  bool terminal = 2;
  bool port_forward_mux = 3;
  bool command = 4;
}
```

在 Terminal 消息附近新增独立消息：

```proto
message ExecCommand {
  int32 id = 1;
  string command = 2;
  string cwd = 3;
  uint32 timeout_ms = 4;
}

message ExecCommandResponse {
  int32 id = 1;
  string error = 2;
  int32 exit_code = 3;
  string stdout = 4;
  string stderr = 5;
  bool stdout_truncated = 6;
  bool stderr_truncated = 7;
  bool timed_out = 8;
}
```

在 `Message.union` 末尾新增：

```proto
ExecCommand exec_command = 35;
ExecCommandResponse exec_command_response = 36;
```

字段语义：

- `id`：请求/响应配对标识，由 MCP 单调递增生成；同一连接一次只跑一条命令。
- `command`：完整 shell 命令字符串，不拆分参数。
- `cwd`：可选工作目录；为空时使用服务进程当前目录。直接作为子进程 `current_dir` 传入，不拼接进命令字符串。
- `timeout_ms`：0 表示使用默认 30000 ms；服务端钳制到 300000 ms。
- `error`：仅表示未能启动/执行命令（参数为空、工作目录不存在、创建进程失败、令牌缺失等）；正常启动后即使退出码非 0 也为空。
- `exit_code`：正常退出时为进程退出码；Unix 被信号杀死时按 `128 + signal`；未正常退出（启动失败或超时）时为 `-1`。MCP 对 `error != ""` 或 `timed_out == true` 时返回 `exit_code: null`。
- `timed_out`：服务端按超时杀掉进程树后置 `true`。
- `stdout`/`stderr`：UTF-8 文本；无效字节用替换字符处理。Windows 输出若不是合法 UTF-8，则按系统 OEM 代码页（`CP_OEMCP`）解码后再转 UTF-8，以兼容中文 Windows 7 的 CMD 输出。
- `stdout_truncated`/`stderr_truncated`：流超过 256 KiB 后继续排空但丢弃额外内容并置 `true`。

## 服务端设计

### 共享文件中的薄钩子（`src/server/connection.rs`）

1. `get_peer_info`：在构造 `Features` 时增加 `command`。桌面平台（`cfg!(not(any(target_os = "android", target_os = "ios")))`）为 `true`，不依赖 `portable_pty::win::check_support()`；即 Windows 7 上 `terminal == false` 但 `command == true`；`terminal` 保持原逻辑不变。Android/iOS 为 `false`。
2. 登录：不改 login 分支。继续走 `login_request::Union::Terminal`：已有权限检查（`OPTION_ENABLE_TERMINAL`）、Windows 安装版检查、预登录检查、`prepare_terminal_login_for_authorization` 填充 `terminal_user_token`。`PeerInfo` 的发送条件 `self.file_transfer.is_some() || self.terminal` 已覆盖该连接。
3. 消息作用域：
   - `is_terminal_scoped_message` 增加 `Some(message::Union::ExecCommand(_)) => true`。
   - 其他连接类型（FileTransfer/PortForward/ViewCamera）仍拒绝该消息。
   - `message_family` 增加 `exec_command` / `exec_command_response` 名称，便于审计/日志。
   - 更新 `connection.rs` 中的作用域测试，覆盖 Terminal 连接允许 `ExecCommand`、其他类型拒绝以及消息族名称。
4. `handle_msg_from_peer` 消息分发：在 `TerminalAction` 分支旁增加
   `Some(message::Union::ExecCommand(req)) => self.handle_exec_command(req).await`（桌面平台 `cfg` 门控，移动端只记录不支持或忽略）。由于该消息只在 Terminal 连接被允许，仍可防御性判断 `self.terminal`。
5. 新增薄方法 `handle_exec_command(&mut self, request: ExecCommand)`：
   - 校验 `self.terminal`、`terminal_user_token` 存在；缺失时返回带 `error` 的 `ExecCommandResponse`。
   - 取得 `user_token.to_terminal_service_token()`，调用 `command_service::execute(request, token).await`。
   - 用 `Message::set_exec_command_response(response)` 发回，即使执行失败也发送响应，避免 MCP 等超时。
   - 执行本身不阻塞 Tokio：`command_service::execute` 内部使用 `tokio::task::spawn_blocking`，JoinError 转为 `error` 响应。

不改 `Drop`、不改 `is_remote()`、不改连接类型枚举：该连接仍是 `AuthConnType::Terminal`。

### 新模块 `src/server/command_service.rs`

对外暴露单一入口，执行细节全部封闭在模块内：

```rust
pub async fn execute(
    request: ExecCommand,
    user_token: Option<terminal_service::UserToken>,
) -> ExecCommandResponse
```

（实际类型以现有 `TerminalUserToken`/`terminal_service::UserToken` 定义为准，避免改动共享类型。）

内部行为：

1. 参数校验：
   - `command.trim()` 为空 -> 返回 `error`（“command is empty”），不启动进程。
   - `command.len() > 64 * 1024` 或 `cwd.len() > 4096` -> 返回 `error`。
   - `timeout_ms` 归一化：`0` -> 30000；`> 300000` -> 300000。
   - `id` 原样回填到响应。
2. 启动进程（在 `spawn_blocking` 线程中）：
   - Unix：`/bin/sh -c <command>`；stdin 设为 `Stdio::null()`；stdout/stderr 各自 `piped()`；`cwd` 非空时设置当前目录；通过 `process_group(0)`（或 `pre_exec` 中 `setpgid(0, 0)`）让子进程自成进程组，便于超时杀掉整个进程树。
   - Windows 自用户（`SelfUser`）：`std::process::Command` 启动 `cmd.exe /d /s /c <command>`（优先 `%COMSPEC%`，否则 `SystemRoot\System32\cmd.exe`），stdin null、stdout/stderr 管道，`cwd` 非空时设置当前目录；使用 `CREATE_NO_WINDOW`，不弹控制台窗口。
   - Windows 指定用户令牌（`CurrentLogonUser`）：沿用 `terminal_helper.rs` 已有的 `CreateProcessAsUserW` + 环境块 + 可继承管道模式，但不需要 ConPTY/helper 的 PTY 部分；创建进程时挂入 Job Object（`CreateJobObjectW` + `AssignProcessToJobObject`，必要时 `CREATE_SUSPENDED` 后 `ResumeThread`），用于超时终止整个进程树；stdin 同样为空（`NUL` 或 null 句柄）。
   - 上述 Windows API 在 Windows 7 均可用（Job Object 自 Vista 起支持）。
3. 输出采集：
   - 启动后为 stdout、stderr 各开一个读取线程，持续读取直到 EOF；每路最多保留 `MAX_OUTPUT_BYTES = 256 * 1024` 字节，超出部分继续读取丢弃并记录截断标志。用 `Vec<u8>` 保存原始字节，结束时统一解码。
   - 子进程退出后 join 读取线程；若超时被杀，关闭/杀死进程后仍应 join 并丢弃管道剩余数据，避免僵尸线程。
4. 超时与退出：
   - 使用 `wait_timeout` 思路轮询 wait 或使用通道+`recv_timeout` 等待子进程结束；超时后：
     - Unix：向进程组发送 `SIGKILL`（`kill(-pid, SIGKILL)`），再 `wait` 回收。
     - Windows：`TerminateJobObject`（失败时回退 `TerminateProcess`），再等待句柄并关闭。
   - 记录 `timed_out = true`，`exit_code = -1`。
   - 正常退出：Unix `ExitStatus::code()`；若为信号则 `128 + signal`；Windows 使用进程退出码。
5. 解码：
   - 优先 `String::from_utf8`；失败时 Unix 用 `String::from_utf8_lossy`，Windows 先尝试 `MultiByteToWideChar(CP_OEMCP)` 转 UTF-16 再 `String::from_utf16_lossy`，失败则 `from_utf8_lossy`。
6. 错误处理：不 panic；所有启动/等待错误转成 `error` 字符串并记录一条不含命令正文和输出内容的日志（如 “failed to spawn command: {io error}”）。

## MCP 设计

### 连接管理：`mcp/src/command.rs`

沿用 `mcp/src/files.rs` 的 `FileSession` 模式实现 `CommandSession`：

- 独立于桌面会话和文件会话，按需建立第三条 RustDesk 连接（使用 `desktop_connect` 保存的 `SessionConfig`）。
- 建立命令连接之前，先检查当前桌面会话已经从 `desktop_connect` 登录响应拿到的 `PeerInfo.features.command`。如果缺失或为 `false`，直接返回明确错误（例如 “peer does not support remote command execution; upgrade RustDesk on the peer”），**完全不发起 Terminal 登录连接**。这样连不支持 `LoginRequest::Terminal` 的老版本受控端也不会被误当成普通远程桌面登录（旧服务端解析未知 union 时会走远程桌面分支）。新服务端的所有桌面登录响应 `PeerInfo.features` 都带 `command` 位，因此该前置校验可行。
- 新增 `session::login_terminal(conn, cfg)`：与 `login_with` 相同，但 `LoginRequest.union = Some(login_request::Union::Terminal(Terminal { service_id: String::new() }))`。提取 `login_with` 的 union 参数即可，不复用 `FileTransfer` 特定逻辑。
- 命令连接登录返回 `PeerInfo` 后再次检查 `peer_info.features.command == true` 作为兜底；否则关闭连接并返回同样的错误。注意不要检查 `features.terminal`（Win7 上它为 false）。
- actor 持有一条 `Stream`，通过 mpsc 串行处理请求：生成递增 `id`，发送 `ExecCommand`，读取消息直到匹配 `id` 的 `ExecCommandResponse`；忽略无关 keepalive/其他消息或用现有 session 的处理方式（需要处理 `TestDelay` 回显，避免服务端等待）。若等不到响应（网络超时 = `timeout_ms + 10s` 余量），丢弃该连接并返回传输错误，防止下一次命令读到过期响应。
- `CommandSession::execute(command, cwd, timeout_ms) -> Result<CommandOutput>`，其中服务端返回的 `error` 字段作为业务结果返回（不是传输错误），以便 MCP 输出 JSON 中带上错误信息。

### 工具：`mcp/src/tools.rs`

- `McpServer` 增加 `command_session: Mutex<Option<Arc<CommandSession>>>`，构造函数初始化为 `None`。
- 增加 lazy helper `command_session()`，参考 `file_session()`：有则复用，无则用当前桌面会话的配置建立并缓存；登录/连接失败映射为 `CallToolResult::error`。
- 新增 tool：

```
name = "command_exec"
args:
  command: String            // 必填
  cwd: Option<String>        // 可选
  timeout_ms: Option<u32>    // 可选，默认 30000，最大 300000
```

- 返回 JSON（紧凑或 pretty 均可）固定包含字段：

```json
{
  "exit_code": 0,
  "stdout": "...",
  "stderr": "...",
  "timed_out": false,
  "stdout_truncated": false,
  "stderr_truncated": false,
  "error": null
}
```

  - `error` 为服务端启动/执行错误字符串，正常为 `null`。
  - 服务端响应 `error != null` 或 `timed_out == true` 时 `exit_code` 输出为 `null`。
  - 传输错误、未连接、权限拒绝走 `CallToolResult::error`（与其他工具一致），不伪装成 JSON 成功结果。
- 未调用 `desktop_connect` 时调用 `command_exec` 返回与其他工具一致的 not-connected 错误（依赖 `session()` 或显式检查）。
- `desktop_disconnect` 同时清空并断开 `command_session`（`drop(...take())`）。
- 更新 `INSTRUCTIONS`：说明 `command_exec` 复用连接凭据打开单独的终端权限连接，受 `enable-terminal` 权限控制，老版本对端不支持。
- 更新 `mcp/README.md` 工具表和 “Known limits / Roadmap”：移除 P2 中“terminal”作为唯一路线或补充说明 command exec 已作为远程命令原语提供；注明 Windows 7 可用、依赖对端版本、非交互式限制。
- 更新 `mcp/src/tools.rs` 中精确工具名列表测试：新增 `"command_exec"`（共 28 个工具）。

## 安全与权限

- 连接复用 Terminal 登录的认证链路：密码/公钥认证、`enable-terminal` 权限、Windows 安装版限制、预登录限制、OS 登录失败限流与连接审计全部生效。
- 没有 `enable-terminal` 权限时登录直接失败（已有 “No permission of terminal”），不会到达 `ExecCommand`。
- 命令以 Terminal 登录取得的用户令牌运行，不提供额外提权路径；Windows 指定 OS 登录账号仍受管理员检查限制。
- 只有 `AuthConnType::Terminal` 连接允许 `ExecCommand`；普通远程桌面、文件传输、端口转发连接发送会被作用域校验拒绝。
- 服务端不写命令文本和输出到日志；MCP 只把结果返回给调用方。

## 兼容性

- 新字段全部是 protobuf 新字段/新 oneof 分支，旧客户端/服务端解析时忽略未知字段。
- 老版本受控端：不发送 `features.command`，MCP 在建立命令专用连接前就检查桌面会话的 `PeerInfo.features.command` 并返回明确升级提示，不会挂起，也不会向旧端发送它不认识的 `LoginRequest::Terminal`。
- 旧版本 MCP/客户端连接到新服务端：不调用 `command_exec`，行为不变；`Features.command` 对旧客户端是未知字段。
- 新服务端新增的 `ExecCommandResponse` 只在有连接发送 `ExecCommand` 时产生，不影响现有远程桌面会话。

## 验证计划

### 服务端（尽量在本地 macOS/Linux 与 CI Windows runner 覆盖）

- `command_service` 单元测试（`#[cfg(test)]` 置于模块内）：
  - 简单命令退出码 0 与 stdout 内容。
  - 非零退出码与 stderr 分离。
  - 指定 `cwd` 生效；无效 `cwd` 返回 `error`。
  - 超过 256 KiB 输出时截断标志为 true 且返回内容不超过上限，进程不因管道写满卡死。
  - 超时命令被杀掉、`timed_out == true`、未留下子进程（Unix 用短 `sleep` 或fork 子进程验证进程组清理）。
  - 空命令/超长命令被拒绝。
  - Windows 特有代码在 Windows runner `cargo check/test` 编译通过；必要时加 `#[cfg(windows)]` 单测覆盖 `cmd /c echo` 与中文输出解码。
- `connection.rs` 现有作用域测试更新：Terminal 连接允许 `ExecCommand`，其他连接拒绝；消息族名称包含新分支。

### MCP

- `mcp` 现有测试更新工具名列表为 28 个。
- 使用现有 stub peer 测试模式（`mcp/tests/`）：
  - 对端 `features.command = true` 时，`command_exec` 返回正确 JSON（exit_code/stdout/stderr/truncated/timed_out/error 映射）。
  - 对端 `features.command` 缺失或 false 时（无论出现在桌面会话 `PeerInfo` 还是命令连接登录响应中）返回明确错误，且桌面会话判定不支持时不发起 Terminal 登录连接、不发送 `ExecCommand`。
  - 对端返回 `error` 响应时 JSON 正确映射；传输超时不挂死。
  - 未连接时调用返回 not-connected。
- 在支持的平台上跑 `mcp` 的 `cargo test`；注意 `mcp/` 是独立 workspace（本机使用 rustup stable 工具链，`cd mcp && cargo test`）。

### 端到端验收

- 在 Windows 7 测试机（`client_list.env.md` 中的 财务电脑 446271316）安装包含本改动的 RustDesk 客户端后，通过 MCP `desktop_connect` + `command_exec` 验证：
  - `echo hello`、`ver` 返回正确输出和退出码；
  - 中文输出（如 `dir` 或 `echo 中文`，按代码页编码场景）可读；
  - 指定 `cwd` 生效；
  - 超时命令（如 `ping -n 30 127.0.0.1 >NUL` 或 `timeout`）按 `timeout_ms` 返回 `timed_out: true` 并终止进程；
  - 对端关闭 `enable-terminal` 时拒绝连接/执行。
- 若本机没有 Windows 构建环境，使用 CI Windows runner 产生安装包；Win7 不是 GitHub-hosted runner 镜像，最终验收需在该测试机安装构建产物执行，并在交付说明中记录客户端版本/构建来源与结果。

## 留待实现者决定

- `command_service` 内部函数拆分、Windows 句柄/管道 RAII 封装细节、进程等待与超时实现方式（`wait_timeout` crate 不便新增依赖时可用通道或轮询）。
- Windows `cmd.exe /d /s /c` 参数转义细节（确保命令字符串作为一个参数传给 cmd，不额外解释引号）；可用 `std::process::Command` 自带转义或手写命令行。
- 日志具体文案和位置（遵守仓库日志频率规则，不在循环中 debug 级刷日志）。
- 单元测试具体命令和跨平台 `cfg` 组织方式。
- 是否把命令支持状态加入 `desktop_state` 输出（非必需；若加入需同步更新测试和文档）。
