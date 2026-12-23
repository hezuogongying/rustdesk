# RustDesk 远程执行命令（ExecCommand）实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 subagent-driven-development（推荐）或 executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 新增协议级一次性远程命令执行 RPC（`ExecCommand`/`ExecCommandResponse`）和 MCP `command_exec` 工具，在 Windows 7 受控端也可用。

**架构：** 复用现有 Terminal 登录、`enable-terminal` 权限与用户令牌建立专用连接；服务端新增独立 `command_service` 模块执行进程并采集输出；MCP 新增 `CommandSession`，并在建立命令连接前用桌面会话 `PeerInfo.features.command` 做前置校验。

**技术栈：** Rust、RustDesk protobuf（`libs/base/protos/message.proto`）、Tokio、Win32 API（`windows`/`winapi`）、rmcp MCP server、Rust `std::process`。

**规格：** `docs/superpowers/specs/2026-12-23-rustdesk-remote-command-design.md`

## 全局约束

- 协议字段只新增，不改已有字段编号；`Features.command = 4`，`Message` 新增 `exec_command = 35`、`exec_command_response = 36`。
- 服务端只在桌面平台（非 Android/iOS）声明 `Features.command = true`，Windows 不依赖 ConPTY。
- 复用 Terminal 登录与 `OPTION_ENABLE_TERMINAL` 权限；不新增权限项、选项键、Flutter UI。
- 命令长度上限 64 KiB，`cwd` 上限 4096 字节；输出每路最多保留 256 KiB 且继续排空；`timeout_ms` 默认 30000、上限 300000。
- 阻塞执行必须放在 `tokio::task::spawn_blocking`；不得在 Tokio worker 上等待子进程。
- 不把命令正文或完整输出写入日志；生产代码避免 `unwrap()/expect()`。
- 每个 crate 的 `use` 合并为一个 braced block；新逻辑放独立模块，共享文件只加薄钩子。
- MCP 在建立命令专用连接前先检查桌面会话 `PeerInfo.features.command`；不支持时不得发送 Terminal 登录。
- MCP 工具名列表更新为 28 个（新增 `command_exec`）。

## 审查重点（Review Focus）

- **Windows 7 中文/非 UTF-8 输出**：CMD 输出 GBK 等 OEM 代码页时 UTF-8 解码失败，用户期待中文可读而不是乱码或空白；由命令服务解码测试覆盖（Windows 条件测试 + Unix 无效字节 lossy 测试）。
- **超时后残留子进程树**：命令派生孙进程并占住管道时，用户期待超时后整个进程树被杀且 MCP 及时返回；由超时杀进程组/Job Object 测试覆盖。
- **老版本受控端被误当远程桌面登录**：对端没有 `features.command` 时，用户期待立即提示升级，而不是弹接受确认或开启远程桌面会话；由 MCP 前置校验测试（断言未发生任何连接/登录）覆盖。
- **输出超过上限或命令过长/为空**：用户期待内存有界、管道不阻塞、返回截断标记；由截断测试、参数校验测试覆盖。
- **同一命令连接上的并发/超时后陈旧响应**：多次调用或网络超时时，用户期待响应与请求 id 对应、不串结果、不死锁；由 MCP 串行 actor 与网络超时丢弃连接测试覆盖。

---

### Task 1：协议定义与 `command_service` 核心执行模块

**文件：**
- 修改：`libs/base/protos/message.proto`
- 创建：`src/server/command_service.rs`
- 修改：`src/server.rs`（若 `mod command_service;` 不在现有 server 模块声明处则在此声明，按现有 `terminal_service` 声明方式加一行）

- [ ] **步骤 1：在 `message.proto` 增加协议字段**

在 `Features` 增加 `bool command = 4;`；在 Terminal 消息附近新增 `ExecCommand`、`ExecCommandResponse`（字段编号按规格 1-4 / 1-8）；在 `Message.oneof union` 末尾增加 `ExecCommand exec_command = 35;` 和 `ExecCommandResponse exec_command_response = 36;`。用 `pad` 核对字段编号无冲突。不要修改已有字段。

- [ ] **步骤 2：编写失败的 `command_service` 单元测试**

在 `src/server/command_service.rs` 的 `#[cfg(test)] mod tests` 中编写测试，先引用还不存在的 `execute_blocking`（或 `execute` 的同步内核）：

```rust
#[test] fn runs_command_and_splits_stdout_stderr() // sh -c echo out; echo err >&2; exit 7 -> exit_code 7, stdout "out\n", stderr "err\n"
#[test] fn applies_cwd() // 在 tempdir 执行 pwd -> 输出目录
#[test] fn rejects_empty_and_oversized_input() // command="" / 超 64KiB -> error 非空
#[test] fn truncates_large_output_without_blocking() // 生成 > 256 KiB stdout -> truncated flag true, len == cap
#[test] fn times_out_and_kills_process_tree() // 超时命令派生后台子进程，timed_out true，子进程被清理
```

Windows 下额外 `#[cfg(windows)]` 测试：`cmd /c echo hello` 退出码 0、stdout；以及非 UTF-8 OEM 解码辅助函数测试（给定 GBK 字节解码为中文）。

- [ ] **步骤 3：运行测试确认失败**

运行：`PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --lib server::command_service`
预期：编译失败或测试失败，指出 `command_service`/执行函数未实现。

- [ ] **步骤 4：实现 `src/server/command_service.rs`**

对外入口：

```rust
pub async fn execute(
    request: base::message_proto::ExecCommand,
    user_token: Option<super::terminal_service::UserToken>,
) -> base::message_proto::ExecCommandResponse
```

内部在 `tokio::task::spawn_blocking` 调用同步实现；参数校验、超时钳制、shell 选择、管道读取线程、256 KiB 截断排空、进程树清理、退出码/解码、错误转 `ExecCommandResponse` 均按规格实现：

- Unix 使用 `/bin/sh -c`、stdin null、stdout/stderr piped、`cwd` 交给子进程 current_dir、独立进程组超时 `SIGKILL` 进程组；无 `libc` 依赖时用现有依赖或 `std::os::unix::process::CommandExt::process_group(0)`。
- Windows `SelfUser` 用 `std::process::Command` 启动 `%COMSPEC%`/`SystemRoot\System32\cmd.exe` 加 `/d /s /c <command>` 和 `CREATE_NO_WINDOW`；指定用户令牌复用 `terminal_helper` 的 `CreateProcessAsUserW` 模式与可继承管道，并用 Job Object 超时终止；不使用 ConPTY。
- 解码：UTF-8 优先；Unix lossy；Windows 失败时按 `CP_OEMCP` 转 UTF-16 再 lossy。
- 日志只记录不含命令正文/输出的错误原因。

- [ ] **步骤 5：运行测试确认通过**

运行：`PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --lib server::command_service`
预期：全部 PASS（macOS/Linux 跑 Unix 用例；Windows 用例在 Windows 上生效）。

- [ ] **步骤 6：Commit**

```bash
git add libs/base/protos/message.proto src/server/command_service.rs src/server.rs
git commit -m "feat(server): add remote command execution service"
```

### Task 2：服务端连接钩子与协议接入

**文件：**
- 修改：`src/server/connection.rs`（`get_peer_info` ~2192-2205；登录分支 3091-3111 保持不改；消息分发 ~4280；`is_terminal_scoped_message` ~6296；`message_family` ~6430；新增 `handle_exec_command` ~6599；作用域测试 ~7980-8180）
- 测试：`src/server/connection.rs` 现有 `#[cfg(test)]` 模块

- [ ] **步骤 1：编写失败测试**

在 `session_scope_allows_only_messages_for_authenticated_session_type` 增加：
- `AuthConnType::Terminal` 下 `msg(|m| m.set_exec_command(ExecCommand::new()))` 返回 `None`。
- `AuthConnType::FileTransfer` / `PortForward` / `ViewCamera` 下同一消息返回 `Some("exec_command")`。
- `message_family` 相关断言（如有）覆盖 `exec_command` / `exec_command_response`。

- [ ] **步骤 2：运行测试确认失败**

运行：`PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --lib session_scope_allows_only_messages_for_authenticated_session_type`
预期：FAIL（`exec_command` 被拒绝或匹配不到消息族）。

- [ ] **步骤 3：实现 `connection.rs` 薄钩子**

- `get_peer_info` 构造 `Features` 时增加 `command: !cfg!(any(target_os = "android", target_os = "ios"))`（或桌面 `cfg` 常量），不改变 `terminal` 逻辑；确保远程桌面登录、Terminal 登录的 `PeerInfo` 都带该位。
- `is_terminal_scoped_message` 允许 `message::Union::ExecCommand(_)`。
- `message_family` 增加 `ExecCommand => "exec_command"`、`ExecCommandResponse => "exec_command_response"`。
- `handle_msg_from_peer` 桌面平台分发 `message::Union::ExecCommand(req) => self.handle_exec_command(req).await`；移动端忽略/记录不支持。
- 新增 `handle_exec_command`：防御性检查 `self.terminal` 与 `terminal_user_token`；取 `to_terminal_service_token()`；调用 `command_service::execute(req, token).await`；无论成功失败都发送带 `ExecCommandResponse` 的 `Message`；缺失 token 时返回 `error` 响应而不是静默丢弃。

- [ ] **步骤 4：运行服务端测试确认通过**

运行：`PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --lib session_scope_allows_only_messages_for_authenticated_session_type`
以及：`PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --lib server::command_service`
预期：全部 PASS。

- [ ] **步骤 5：Commit**

```bash
git add src/server/connection.rs
git commit -m "feat(server): handle ExecCommand on terminal connections"
```

### Task 3：MCP `CommandSession` 与 Terminal 登录支持

**文件：**
- 修改：`mcp/src/session.rs`（`login_with` ~402-435 抽象 union 参数；新增 `pub(crate) async fn login_terminal`）
- 创建：`mcp/src/command.rs`
- 修改：`mcp/src/lib.rs`（如模块声明在 lib.rs 则加 `pub mod command;`）
- 修改：`mcp/tests/common/mod.rs`（新增 terminal/command stub 辅助，按现有 `spawn_file_stub` 模式）
- 创建：`mcp/tests/command.rs`

- [ ] **步骤 1：编写失败的集成测试**

在 `mcp/tests/command.rs` 使用 stub peer 测试：

```rust
#[tokio::test] async fn login_terminal_sends_terminal_union() // 断言 LoginRequest.union 为 Terminal
#[tokio::test] async fn rejects_peer_without_command_feature() // PeerInfo.features 无 command -> 错误且未发送 ExecCommand
#[tokio::test] async fn executes_command_and_maps_response() // ExecCommand 响应 id 匹配，返回 exit_code/stdout/stderr/flags/error
#[tokio::test] async fn serializes_requests_and_ignores_unrelated_messages() // 连续两条命令 id 递增且结果对应；中间夹 TestDelay/其他消息不串
#[tokio::test] async fn network_timeout_drops_connection() // 对端不回响应 -> 超时错误，后续调用不会读陈旧响应
```

- [ ] **步骤 2：运行测试确认失败**

运行：`cd mcp && PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --test command`
预期：编译失败（`command` 模块/`login_terminal` 未实现）。

- [ ] **步骤 3：实现 `session::login_terminal` 与 `mcp/src/command.rs`**

- `session.rs`：把 `login_with(conn, cfg, file_transfer: Option<FileTransfer>)` 改为接收 `union: Option<login_request::Union>`（桌面登录传 `None`，文件登录传 `Some(Union::FileTransfer(..))`），新增 `login_terminal` 传 `Some(Union::Terminal(Terminal { service_id: String::new() }))`。保持现有 login_file 行为不变。
- `command.rs`：
  - `CommandOutput { exit_code: Option<i32>, stdout: String, stderr: String, timed_out: bool, stdout_truncated: bool, stderr_truncated: bool, error: Option<String> }`。
  - `CommandSession::connect(cfg: SessionConfig)`：`rendezvous::connect` → `peer_handshake` → `login_terminal`；检查登录返回 `PeerInfo.features.command == true`，否则返回明确错误；spawn actor 持有 `Stream` 和 mpsc。
  - actor 串行处理 `Execute { request, reply }`：递增 `id`（从 1 开始），发送 `ExecCommand`，接收消息时回显 `TestDelay`（复制 session actor 逻辑），匹配 `ExecCommandResponse.id` 的响应通过 oneshot 返回；等待加网络余量（`timeout_ms + 10s`）；其他消息忽略；超时/连接断开时退出 actor、标记 dead，避免陈旧响应。
  - `CommandSession::execute(command, cwd, timeout_ms) -> ResultType<CommandOutput>`；`is_alive()`；`shutdown()`；服务端 `error` 字段映射为 `CommandOutput.error = Some(err)`、`exit_code = None`；`timed_out` 时 `exit_code = None`。

- [ ] **步骤 4：运行测试确认通过**

运行：`cd mcp && PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --test command`
预期：全部 PASS。

- [ ] **步骤 5：Commit**

```bash
git add mcp/src/session.rs mcp/src/command.rs mcp/src/lib.rs mcp/tests/common/mod.rs mcp/tests/command.rs
git commit -m "feat(mcp): add command session over terminal login"
```

### Task 4：MCP `command_exec` 工具、前置校验、文档与测试

**文件：**
- 修改：`mcp/src/tools.rs`（`INSTRUCTIONS`、`McpServer` 字段、lazy helper、新 tool、`desktop_disconnect`、`tool_names` 测试）
- 修改：`mcp/README.md`
- 测试：`mcp/src/tools.rs` 现有测试、`mcp/tests/command.rs`

- [ ] **步骤 1：更新失败的测试**

- `mcp/src/tools.rs` 的 `tool_names_are_the_p1_surface` 列表加入 `"command_exec"`（排序后 28 个）。
- 增加测试 `command_exec_without_session_reports_not_connected`。
- 在 `mcp/tests/command.rs` 增加“前置校验”测试：构造含 `SessionState` / 桌面 stub 的路径，验证 `features.command` 缺失/false 时返回不支持错误且不会打开第二条连接（可通过断言 stub 只收到桌面 LoginRequest 一次）。
- 增加响应 JSON 映射测试：`exit_code`/`error`/`timed_out` → JSON 字段（成功为数字，失败/超时为 null，`error` 为字符串或 null）。

- [ ] **步骤 2：运行测试确认失败**

运行：`cd mcp && PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test`
预期：FAIL（缺少工具/字段/断言）。

- [ ] **步骤 3：实现 `command_exec` 工具与前置校验**

- `McpServer` 增加 `command_session: Mutex<Option<Arc<CommandSession>>>`；`new()` 初始化为 `None`。
- 新增 `command_session()` lazy helper：先通过 `self.session().await?` 获取桌面会话并读取 `state().peer_info` 的 `features.command`；缺失/`false` 直接返回 `tool_error("peer does not support remote command execution; upgrade RustDesk on the peer")`，不建立命令连接；检查通过后若有存活 `CommandSession` 复用，否则用 `last_config` 调用 `CommandSession::connect` 并缓存。
- 工具：

```rust
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct CommandExecArgs {
    pub command: String,
    pub cwd: Option<String>,
    pub timeout_ms: Option<u32>,
}
```

`name = "command_exec"`，描述说明非交互式单条命令、复用终端权限连接；返回 JSON 固定字段 `exit_code`(number|null)、`stdout`、`stderr`、`timed_out`、`stdout_truncated`、`stderr_truncated`、`error`(string|null)；传输/权限/未连接错误用 `CallToolResult::error`。
- `desktop_disconnect` 与 `desktop_connect` 重连前清空并关闭旧 `command_session`（`drop(self.command_session.lock().await.take())`）。
- 更新 `INSTRUCTIONS` 说明 `command_exec` 及 `enable-terminal` 权限/老对端不支持。
- 更新 `mcp/README.md`：工具表加入 `command_exec`，补充 Windows 7 可用、非交互式限制、依赖对端支持与 `enable-terminal` 权限的说明；更新 Roadmap/Known limits 避免与现状矛盾。

- [ ] **步骤 4：运行 MCP 全部测试**

运行：`cd mcp && PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test`
预期：全部 PASS。

- [ ] **步骤 5：Commit**

```bash
git add mcp/src/tools.rs mcp/README.md mcp/tests/command.rs
git commit -m "feat(mcp): add command_exec tool"
```

### Task 5：整体验证与收尾

**文件：**
- 如测试暴露问题，只修对应模块；补充必要文档。

- [ ] **步骤 1：运行服务端相关测试**

运行：`PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test --lib server::command_service` 和 `cargo test --lib session_scope_allows_only_messages_for_authenticated_session_type`。
预期：PASS。

- [ ] **步骤 2：运行 MCP 全量测试**

运行：`cd mcp && PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" cargo test`
预期：PASS。

- [ ] **步骤 3：Windows 编译验证**

在可用环境运行 `cargo check --target x86_64-pc-windows-msvc`（或 CI Windows runner）检查 `#[cfg(windows)]` 代码编译；若本机无 target/工具链，记录未本地验证并说明需 CI/Windows runner 覆盖，不得假称已验证。

- [ ] **步骤 4：检查回归面并提交剩余改动**

`git diff --stat` 核对只改设计涉及的文件；确认没有把 `client_list.env.md` 等未跟踪文件加入提交；最后 `git status` 干净（除原有未跟踪文件）。

- [ ] **步骤 5：端到端验收说明**

记录待 Win7 测试机（446271316）安装新构建后的验收项：`echo hello`、`ver`、中文输出、`cwd`、超时终止、关闭 `enable-terminal` 拒绝。若本轮无法在 Win7 上安装执行，明确报告未完成端到端验证及所需步骤。
