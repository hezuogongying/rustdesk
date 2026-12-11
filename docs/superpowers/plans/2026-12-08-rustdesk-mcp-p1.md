# RustDesk MCP P1（会话 + 截图 + 键鼠 + 剪贴板）实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 subagent-driven-development（推荐）或 executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 做一个独立的 stdio MCP 服务器（`mcp/` crate），自己讲 RustDesk 协议当主控端，让 AI 能连到一台被控机并做截图、鼠标、键盘、剪贴板操作。

**架构：** `mcp/` 是自带 `[workspace]` 的独立 crate，**不修改仓库任何既有文件**。它依赖 in-tree 的 `libs/hbb_common`（传输/加密/配置常量）和 `libs/base`（`message_proto`），自己实现 rendezvous（打洞 / 中继）→ peer 握手 → 登录 → 消息泵。连接由一个 actor 任务独占 `hbb_common::Stream`（读循环 + `mpsc` 命令队列，`tokio::select!`），MCP 工具只发命令并等 `oneshot` 回包；会话快照（显示器、权限、最近剪贴板）放 `Arc<std::sync::Mutex<SessionState>>`，绝不跨 `.await` 持锁。

**技术栈：** Rust 2021、tokio、`rmcp 3`（`server` + `macros` + `transport-io` + `schemars`）、`hbb_common`（`Stream`/`FramedStream`/`Encrypt`/`sodiumoxide`/`sha2`/`base64`/`compress`）、`base::message_proto`、`hbb_common::rendezvous_proto`。

**规格：** 本计划实现对话中已获用户批准的 P1 方案（工具集：`desktop_connect` / `desktop_state` / `desktop_disconnect` / `desktop_screenshot` / `mouse_move` / `mouse_click` / `mouse_double_click` / `mouse_drag` / `mouse_scroll` / `key_press` / `key_down` / `key_up` / `type_text` / `clipboard_set` / `clipboard_get`）。无独立设计文档；P2（终端 / 端口转发 / 远端 agent 提供的 RPA 原语）不在本计划内。**范围裁定（2026-12-08）：本项目的唯一目标是把 RustDesk 能力暴露成外部 skill 可接入的 MCP 原语层。"对一个新 GUI 程序的探索学习"、操作序列编译/回放、业务流程 skill 全部属于外部 skill 的职责，MCP 不实现，也不内置操作日志。**

## 全局约束

- 工具链必须用 rustup：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"`（homebrew 的 cargo/rustc 已坏；`protoc` 也坏但不需要，`hbb_common` 与 `base` 的 build.rs 都用 `protobuf_codegen::Codegen::new().pure()`）。
- 只新增 `mcp/` 目录与本计划文件；**禁止修改** `libs/hbb_common`（与 server 共享的 submodule）、根 `Cargo.toml`、根 `Cargo.lock`、客户端 `src/**`、任何既有文件。本计划完工时的回归面必须为零。
- `mcp/Cargo.toml` 自带空 `[workspace]`，不参与根 workspace，不继承根的 `[patch.crates-io]`。
- 依赖只用 `hbb_common` / `base` 已 re-export 的 crate（`sodiumoxide`、`sha2`、`uuid`、`bytes`、`protobuf`、`base64`、`log`、`anyhow`、`serde`、`serde_json`、`tokio`、`futures`、`rand`）；唯一新增第三方依赖是 `rmcp`。不引入 `image`、`reqwest` 等。
- 生产代码禁止 `unwrap()` / `expect()`（`#[cfg(test)]` 内允许）；不得静默忽略错误。
- 一个 crate 一个 `use` 块（`use base::{message_proto::*, ...};`，不要一条 `use` 一个项）；`#[cfg]` 门禁不同的项才单独成句。
- 高频日志（每帧 / 每包 / 每输入事件 / 每循环）必须用 `log::trace!` 或 `hbb_common::throttled_log!`，不得无节流 `debug!` 及以上。
- Tokio：假设 runtime 已存在（`main.rs` 用 `#[tokio::main]`）；禁止嵌套 runtime、禁止 `block_on`、禁止跨 `.await` 持锁、async 代码里禁止 `std::thread::sleep`。
- stdio 协议：**任何日志/调试输出不得写 stdout**，统一走 `log`（`env_logger` 默认 stderr）。
- 工具命名 `snake_case`、动词开头；每个参数带 `#[schemars(description = "...")]`；工具级失败用 `CallToolResult::error(...)`（调用方能看到文本），只有协议级错误才 `Err(ErrorData)`。
- 坐标：工具默认归一化 `0.0–1.0`（相对目标显示器的宽高），`normalized = false` 时按像素（相对该显示器原点）；最终发到协议里的是**远端桌面绝对像素坐标** = `display.x/y + 归一化后的偏移`。
- 单测放代码旁 `#[cfg(test)] mod tests`；集成测试放 `mcp/tests/`。
- **SOLID / 单一职责（用户指定理由）：** 每个工具只暴露一条远端原语（一个动作、一次读状态），不封装业务流程、不组合多步、不内置探索或学习逻辑；需要多步编排的地方一律留给外部 skill。新增工具的判据：它描述的是"RustDesk 协议能做的一件事"，而不是"某类界面工作流的一步"。
- 每个任务结束必须 commit（`git add` 精确列文件）。

## 审查重点（Review Focus）

1. **登录失败路径不能挂死、不能留下半连接会话。** 密码错（`Wrong Password`）、空密码（`Empty Password`）、`2FA Required`、`No Password Access`、`Offline`、未知错误串：都必须返回可操作的中文/英文错误文本并让会话回到"未连接"，`desktop_state` 反映未连接。
2. **被控端关掉权限时必须报错而不是静默丢弃。** 收到 `Misc{permission_info}` 把 Keyboard / Clipboard 关掉后，键鼠 / `type_text` / `clipboard_set` 必须返回明确错误（"被控端已禁用键盘权限"），不能假装成功。
3. **坐标与显示器参数越界。** 归一化值 `< 0`、`> 1`、`NaN`；`display` 索引不存在；`DisplayInfo.online == false` 或宽高为 0：必须报错，不得发出畸形坐标。
4. **截图关联与超时。** `ScreenshotResponse` 用 `sid` 关联；响应丢失、迟到超过超时、或 `msg` 非空（失败）时必须报错并清掉 pending 表项，不能永久挂起，也不能把 A 请求的图给 B 请求。
5. **读写交错不丢帧。** 主控端在持续收 `VideoFrame` / `TestDelay` / 剪贴板推送的同时发截图请求、键鼠事件，不能丢消息、不能把加密计数器弄乱（读与写必须共用同一个 `Encrypt` 状态，即同一个 `Stream`）。
6. **连接被动断开后的行为。** peer 关闭连接或发 `Misc{close_reason}` 之后，所有工具必须返回"未连接"错误，`desktop_state` 显示断开原因，`desktop_connect` 可以重新连接。

---

## 文件结构

| 文件 | 职责 |
|---|---|
| `mcp/Cargo.toml` | 独立 workspace 的 crate 清单（lib + bin） |
| `mcp/.gitignore` | `/target` |
| `mcp/src/lib.rs` | `pub mod crypto; pub mod input; pub mod rendezvous; pub mod session; pub mod tools;` |
| `mcp/src/main.rs` | `#[tokio::main]`，初始化 stderr 日志，`tools::McpServer::new().serve(rmcp::transport::stdio())` |
| `mcp/src/crypto.rs` | `get_rs_pk` / `decode_id_pk` / `decode_id_pk_dtls` / `create_symmetric_key_msg` / `hash_password` / `key_exchange`（对 hbbs） |
| `mcp/src/rendezvous.rs` | `connect`：hbbs 连接 → 可选密钥交换 → `PunchHoleRequest` → 直连或中继 |
| `mcp/src/session.rs` | peer 握手、登录、actor 消息泵、截图 sid 关联、权限/显示器/剪贴板快照 |
| `mcp/src/input.rs` | 鼠标 mask、坐标换算、键名 → `KeyEvent`、组合键展开、文本事件 |
| `mcp/src/tools.rs` | rmcp 工具定义（15 个工具）与参数结构体 |
| `mcp/tests/common/mod.rs` | 共享测试夹具：stub peer、fake hbbs、fake relay |
| `mcp/tests/rendezvous.rs` | fake hbbs / fake relay 的端到端连接测试 |
| `mcp/tests/session.rs` | stub peer 的握手 / 登录 / 截图 / 键鼠 / 剪贴板 / 断开测试 |
| `mcp/README.md` | 工具清单、构建与 opencode 配置、已知限制 |

---

### 任务 1：crate 骨架 + stdio MCP server + `desktop_state`（未连接态）

**文件：**
- 创建：`mcp/Cargo.toml`、`mcp/.gitignore`、`mcp/src/lib.rs`、`mcp/src/main.rs`、`mcp/src/tools.rs`
- 现有 `mcp/src/main.rs` 是 spike，改写；`mcp/Cargo.toml` 补 `base`、`[lib]`、`[[bin]]`、`schemars` feature
- 测试：`mcp/src/tools.rs` 内 `#[cfg(test)] mod tests`

**接口（供后续任务使用）：**
- `tools::McpServer::new() -> Self`；`tools::McpServer::tool_names() -> Vec<String>`（按名字排序，来自 `self.tool_router.list_all()`）
- `session::SessionState`（任务 4 定义）；任务 1 里 `desktop_state` 在没有会话时返回固定 JSON：`{"connected": false}`

- [ ] **步骤 1：写 `mcp/Cargo.toml`**

```toml
[package]
name = "rustdesk-mcp"
version = "0.1.0"
edition = "2021"
publish = false

[workspace]

[lib]
name = "rustdesk_mcp"
path = "src/lib.rs"

[[bin]]
name = "rustdesk-mcp"
path = "src/main.rs"

[dependencies]
base = { path = "../libs/base" }
hbb_common = { path = "../libs/hbb_common" }
rmcp = { version = "3", features = ["server", "macros", "transport-io", "schemars"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["full"] }
anyhow = "1"
```

- [ ] **步骤 2：写失败的测试**（`mcp/src/tools.rs` 的 `#[cfg(test)] mod tests`）

```rust
#[test]
fn tool_names_are_the_p1_surface() {
    let names = McpServer::tool_names();
    assert_eq!(names, vec![
        "clipboard_get", "clipboard_set", "desktop_connect", "desktop_disconnect",
        "desktop_screenshot", "desktop_state", "key_down", "key_press", "key_up",
        "mouse_click", "mouse_double_click", "mouse_drag", "mouse_move", "mouse_scroll",
        "type_text",
    ]);
}
```

- [ ] **步骤 3：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --lib tool_names_are_the_p1_surface`
预期：编译失败（`McpServer` / `tool_names` 不存在）。

- [ ] **步骤 4：实现骨架**

- `mcp/src/lib.rs`：`pub mod crypto; pub mod input; pub mod rendezvous; pub mod session; pub mod tools;`（任务 1 先只建 `tools`，其余模块在各自任务里创建；`lib.rs` 里的 `pub mod` 随任务递增）。
- `mcp/src/tools.rs`：`pub struct McpServer { tool_router: ToolRouter<Self>, session: Arc<tokio::sync::Mutex<Option<session::Session>>> }`。用 `#[tool_router(router = tool_router)]` 定义 15 个 `#[tool(name = "...", description = "...")]` 方法；除 `desktop_state` 外，任务 1 里每个方法体先返回 `CallToolResult::error(vec![ContentBlock::text("not implemented yet")])`。
- `desktop_state`（无参 `async fn desktop_state(&self) -> CallToolResult`）在本任务里返回 `CallToolResult::success(vec![ContentBlock::text("{\"connected\": false}")])`。
- `#[tool_handler(router = self.tool_router)] impl ServerHandler for McpServer {}`，并覆盖 `fn get_info(&self) -> ServerConfig`：`ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(<下面这段 instructions>)`。
- instructions 文案（逐字）：`"RustDesk remote desktop control. Call desktop_connect(id, password) first; every other tool fails with a not-connected error until then. Coordinates are normalized 0.0-1.0 relative to the target display unless normalized=false. desktop_state reports displays, permissions and connection state; check it before acting."`
- `McpServer::tool_names()` 返回 `self.tool_router.list_all().into_iter().map(|t| t.name.to_string()).collect::<Vec<_>>()`（`list_all()` 已按名字排序，断言里按字母序写）。
- `mcp/src/main.rs`：`#[tokio::main] async fn main() -> anyhow::Result<()>`；`env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).target(env_logger::Target::Stderr).init();`；`let service = tools::McpServer::new().serve(rmcp::transport::stdio()).await?; service.waiting().await?; Ok(())`。
- import 形状照 rmcp 3.12.1 官方 fixture：`use rmcp::{ServerHandler, ServiceExt, handler::server::{router::tool::ToolRouter, wrapper::Parameters}, model::{CallToolResult, ContentBlock, ErrorData, ServerCapabilities, ServerConfig}, schemars, tool, tool_handler, tool_router};`

- [ ] **步骤 5：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --lib`
预期：PASS（`tool_names_are_the_p1_surface`）。

- [ ] **步骤 6：确认二进制能起、且不污染 stdout**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo build 2>&1 | tail -5 && echo '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"0"}}}' | ./target/debug/rustdesk-mcp 2>/dev/null | head -c 400`
预期：stdout 出现一行含 `"serverInfo"` 的 JSON；stderr 里没有任何 JSON。

- [ ] **步骤 7：Commit**

```bash
git add mcp/Cargo.toml mcp/.gitignore mcp/src/lib.rs mcp/src/main.rs mcp/src/tools.rs
git commit -m "feat(mcp): stdio MCP server skeleton with P1 tool surface"
```

---

### 任务 2：crypto（身份解析、对称密钥、密码哈希、hbbs 密钥交换）

**文件：**
- 创建：`mcp/src/crypto.rs`
- 修改：`mcp/src/lib.rs`（加 `pub mod crypto;`）
- 测试：`mcp/src/crypto.rs` 内 `#[cfg(test)] mod tests`

**接口（供后续任务使用）：**
```rust
pub fn get_rs_pk(key: &str) -> Option<sodiumoxide::crypto::sign::PublicKey>;
pub fn decode_id_pk(signed: &[u8], key: &sign::PublicKey) -> hbb_common::ResultType<(String, [u8; 32])>;
pub fn decode_id_pk_dtls(signed: &[u8], key: &sign::PublicKey) -> hbb_common::ResultType<(String, [u8; 32], String, u32)>;
pub fn create_symmetric_key_msg(their_pk_b: &[u8; 32]) -> (bytes::Bytes, bytes::Bytes, secretbox::Key);
pub fn hash_password(password: &str, salt: &str, challenge: &str) -> Vec<u8>;
pub async fn key_exchange(conn: &mut hbb_common::Stream, key: &str) -> hbb_common::ResultType<()>;
```

- [ ] **步骤 1：写失败的测试**

```rust
#[test]
fn default_rs_pub_key_decodes() {
    assert!(get_rs_pk(hbb_common::config::RS_PUB_KEY).is_some());
}

#[test]
fn decode_id_pk_dtls_round_trip() {
    let (pk, sk) = sodiumoxide::crypto::sign::gen_keypair();
    let id_pk = hbb_common::rendezvous_proto::IdPk {
        id: "123456789".to_owned(),
        pk: vec![7u8; 32].into(),
        dtls_fingerprint: "fp".to_owned(),
        kx_version: 1,
        ..Default::default()
    };
    let signed = sodiumoxide::crypto::sign::sign(&id_pk.write_to_bytes().unwrap(), &sk);
    let (id, their_pk, fp, kx) = decode_id_pk_dtls(&signed, &pk).unwrap();
    assert_eq!((id.as_str(), their_pk, fp.as_str(), kx), ("123456789", [7u8; 32], "fp", 1));
}

#[test]
fn decode_id_pk_rejects_bad_signature() {
    let (pk, _sk) = sodiumoxide::crypto::sign::gen_keypair();
    assert!(decode_id_pk(&[0u8; 64], &pk).is_err());
}

#[test]
fn hash_password_matches_double_sha256() {
    // h1 = SHA256("pw" || "salt"); out = SHA256(h1 || "challenge")
    let expected = [
        0x4b, 0x17, 0x2e, 0x57, 0x77, 0xfc, 0x5b, 0xd7,
        0x3d, 0x5b, 0xf2, 0x13, 0x90, 0x55, 0x92, 0x1b,
        0x7b, 0xc4, 0x59, 0xbc, 0xba, 0xfd, 0x73, 0xf3,
        0xfc, 0x42, 0x45, 0x9f, 0x4e, 0xa4, 0x8a, 0x64,
    ];
    assert_eq!(hash_password("pw", "salt", "challenge"), expected.to_vec());
}

#[test]
fn create_symmetric_key_msg_is_sealed_for_peer() {
    let (their_pk_b, their_sk_b) = sodiumoxide::crypto::box_::gen_keypair();
    let (our_pk, sealed, key) = create_symmetric_key_msg(&their_pk_b.0);
    let decoded = hbb_common::tcp::Encrypt::decode(&sealed, &our_pk, &their_sk_b).unwrap();
    assert_eq!(decoded.0, key.0);
}
```

- [ ] **步骤 2：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --lib crypto`
预期：编译失败（`crypto` 模块不存在）。

- [ ] **步骤 3：实现 `mcp/src/crypto.rs`**

逐条照根 crate 的实现语义重写（不引用根 crate，代码自包含）：

- `get_rs_pk(key)`：base64 解码 `key`（用 `hbb_common::base64` 的 `engine::general_purpose::STANDARD`），长度必须 32，否则 `None`；返回 `sign::PublicKey::from_slice(&bytes)`。
- `decode_id_pk(signed, key)`：`let bytes = sign::verify(signed, key)?;` → `IdPk::parse_from_bytes(&bytes)?` → `id = id_pk.id`，`pk` 必须是 32 字节（否则 bail `"invalid id pk"`）→ 返回 `(id, pk)`。
- `decode_id_pk_dtls(signed, key)`：同上，额外返回 `(dtls_fingerprint, kx_version)`。
- `create_symmetric_key_msg(their_pk_b)`：`let (our_pk_b, our_sk_b) = box_::gen_keypair(); let key = secretbox::gen_key(); let sealed = box_::seal(&key.0, &Nonce([0u8; 24]), &PublicKey(*their_pk_b), &our_sk_b);` → 返回 `(our_pk_b.0.to_vec().into(), sealed.into(), key)`。
- `hash_password(password, salt, challenge)`：`Sha256::new().update(password.as_bytes()).update(salt.as_bytes())` → `h1`；再 `Sha256::new().update(&h1).update(challenge.as_bytes())` → 返回 32 字节 `Vec<u8>`。salt / challenge 用 proto 里的 `String` 原始字节，不要 base64。
- `key_exchange(conn, key)`（对 hbbs，可失败即报错）：
  1. `let rs_pk = get_rs_pk(key).ok_or_else(|| anyhow!("invalid rendezvous key"))?;`
  2. 读一条 `RendezvousMessage`（`conn.next_timeout(hbb_common::config::READ_TIMEOUT)`，超时或 EOF → bail `"rendezvous server key exchange timeout"`）；必须是 `KeyExchange` 且 `keys.len() == 1`，否则 bail。
  3. `let their_pk_b = get_pk(&sign::verify(&ex.keys[0], &rs_pk)?)?;`（`get_pk` 是私有小工具：`&[u8] -> Option<[u8;32]>`）。
  4. 若 `their_pk_b[31] & 0x80 != 0 || !ex.signed_params.is_empty()`：验签 `ex.signed_params`、剥掉前缀 `hbb_common::tcp::KX_PARAMS_DOMAIN`、parse `KxParams`，要求 `params.pk == their_pk_b && params.version == ex.version`，否则 bail。
  5. `let (asym, sym, key) = create_symmetric_key_msg(&their_pk_b); let picked = hbb_common::tcp::kx_version_for(ex.version);`
  6. 回 `RendezvousMessage::KeyExchange { keys: vec![asym.into(), sym.into()], version: picked }`。
  7. `conn.set_negotiated_key(key, true, &hbb_common::tcp::KxTranscript { initiator_pk: &asym, responder_pk: &their_pk_b, advertised: ex.version, picked })?;`
- 不要 `unwrap()`；`sign::verify` / `parse_from_bytes` 的错误用 `?` 转成 `anyhow`。

- [ ] **步骤 4：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --lib crypto`
预期：PASS（5 个测试）。

- [ ] **步骤 5：Commit**

```bash
git add mcp/src/crypto.rs mcp/src/lib.rs
git commit -m "feat(mcp): protocol crypto helpers (id pk, symmetric key msg, password hash, hbbs key exchange)"
```

---

### 任务 3：rendezvous（打洞 + 中继）

**文件：**
- 创建：`mcp/src/rendezvous.rs`
- 修改：`mcp/src/lib.rs`（加 `pub mod rendezvous;`）
- 创建：`mcp/tests/common/mod.rs`、`mcp/tests/rendezvous.rs`

**接口（供后续任务使用）：**
```rust
pub const PROTOCOL_VERSION: &str = "1.5.4";

pub struct RendezvousOutcome {
    pub conn: hbb_common::Stream,
    pub signed_id_pk: Vec<u8>,
    pub via_relay: bool,
}

pub async fn connect(
    peer_id: &str,
    rendezvous_server: &str,
    key: &str,
    force_relay: bool,
) -> hbb_common::ResultType<RendezvousOutcome>;

pub fn check_relay_uuid(uuid: &str) -> hbb_common::ResultType<()>;
pub async fn next_non_key_exchange(conn: &mut hbb_common::Stream, ms_timeout: u64) -> Option<hbb_common::rendezvous_proto::RendezvousMessage>;
```

- [ ] **步骤 1：写失败的集成测试**（`mcp/tests/rendezvous.rs` + `mcp/tests/common/mod.rs`）

`mcp/tests/common/mod.rs` 提供：
- `pub fn peer_id() -> &'static str` → `"123456789"`。
- `pub fn rs_keypair() -> (sign::PublicKey, sign::SecretKey)`（每个测试自己 `gen_keypair()`，把公钥 base64 后当 `key` 传给被测函数）。
- `pub async fn spawn_stub_peer() -> (SocketAddr, Vec<u8>)`：起 `hbb_common::tcp::new_listener("127.0.0.1:0", false)`，在后台任务里 accept 一条连接并**只做 rendezvous 之后的 peer 握手 + 登录**（握手配方见任务 4 步骤 1 的 stub peer 说明；本任务只断言"能拿到可用的 `Stream`"，因此 stub peer 只需完成 `SignedId` → 读 `PublicKey` → `set_key_split` 并回一条 `Message::Hash{salt:"s",challenge:"c"}` 即可）。返回 `(监听地址, signed_id_pk)`，其中 `signed_id_pk = sign::sign(&IdPk{id: peer_id, pk: sign_pk.0, kx_version: 0}.write_to_bytes()?, &rs_sk)`。
- `pub async fn spawn_fake_hbbs(peer_addr: SocketAddr, signed_id_pk: Vec<u8>, rs_sk: sign::SecretKey) -> SocketAddr`：起 TCP 监听；accept 后**先发** `RendezvousMessage::KeyExchange{ keys: vec![sign::sign(&box_pk.0, &rs_sk)], version: 1, signed_params: vec![] }`（`box_pk` 为一次性 x25519 公钥，服务端需保存对应私钥以解密主控端的 `KeyExchange`——本任务只要求主控端能完成交换并继续，因此服务端**必须**真实解密并 `set_key_split`，否则后续 `PunchHoleRequest` 解不出来）；然后读 `PunchHoleRequest`，回 `PunchHoleResponse{ socket_addr: AddrMangle::encode(peer_addr).into(), pk: signed_id_pk.into(), relay_server: String::new(), ..Default::default() }`。
- `pub async fn spawn_fake_hbbs_offline() -> SocketAddr`：同上，但回 `PunchHoleResponse{ failure: PunchHoleResponse_Failure::OFFLINE, ..Default::default() }`。
- `pub async fn spawn_fake_relay(rs_sk: sign::SecretKey) -> (SocketAddr, SocketAddr)`：返回 `(hbbs_addr, relay_addr)`；fake hbbs 在收到 `PunchHoleRequest` 后回 `PunchHoleResponse{ socket_addr: vec![], relay_server: relay_addr.to_string(), ..Default::default() }`；fake relay 监听 `relay_addr`，accept 后读一条 `RendezvousMessage`（必须是 `RequestRelay`），然后在同一连接上扮演 stub peer（发 `SignedId`、读 `PublicKey`、`set_key_split`、发 `Hash`）。

`mcp/tests/rendezvous.rs` 测试：
```rust
#[tokio::test]
async fn punch_hole_then_direct_connect() { /* connect(peer_id(), hbbs_addr, key, false) → via_relay == false，且 conn 能读到 stub peer 发来的 Message::Hash */ }

#[tokio::test]
async fn force_relay_uses_relay_server() { /* connect(.., force_relay = true) → via_relay == true，conn 能读到 Message::Hash */ }

#[tokio::test]
async fn offline_peer_reports_offline() { /* 期望 Err，错误文本包含 "offline" */ }

#[test]
fn relay_uuid_rules() {
    assert!(check_relay_uuid("abc-DEF_123").is_ok());
    assert!(check_relay_uuid("").is_err());
    assert!(check_relay_uuid("has space").is_err());
    assert!(check_relay_uuid(&"a".repeat(129)).is_err());
}
```

- [ ] **步骤 2：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test rendezvous`
预期：编译失败（`rustdesk_mcp::rendezvous` 不存在）。

- [ ] **步骤 3：实现 `mcp/src/rendezvous.rs`**

流程（每一步的失败都要带上下文 bail，不要吞掉）：
1. `let server = hbb_common::socket_client::check_port(rendezvous_server, hbb_common::config::RENDEZVOUS_PORT);` → `let mut socket = connect_tcp(server, CONNECT_TIMEOUT).await?;`
2. `if !key.is_empty() { crypto::key_exchange(&mut socket, key).await?; }`（公开服务器会发 `KeyExchange`；我们的实现是"发不发都先做"，若服务端直接回业务消息则步骤 3 的 `next_non_key_exchange` 会跳过 `KeyExchange`，因此步骤 2 失败时**不要**立刻 bail：先尝试 `next_non_key_exchange`，若拿到的是业务消息就继续，只有在读超时且没拿到任何消息时才 bail。实现方式：把步骤 2 包在 `if let Ok(()) = ...` 里，并记录 `log::debug!`）。
3. 发 `PunchHoleRequest { id: peer_id.to_owned(), token: String::new(), nat_type: NatType::UNKNOWN_NAT.into(), licence_key: key.to_owned(), conn_type: ConnType::DEFAULT_CONN.into(), version: PROTOCOL_VERSION.to_owned(), udp_port: 0, force_relay, ..Default::default() }`。
4. 读 `next_non_key_exchange(&mut socket, RENDEZVOUS_TIMEOUT)`：
   - `PunchHoleResponse(ph)`：`ph.socket_addr` 为空 → 失败：`!ph.other_failure.is_empty()` → bail 该串；否则按 `ph.failure` 映射：0 → `"peer id not found"`，2 → `"peer is offline"`，3 → `"license key mismatch"`，4 → `"license overuse"`，其他 → `"punch hole failed: {n}"`。成功则 `signed_id_pk = ph.pk.to_vec()`、`relay_server = ph.relay_server.clone()`、`peer_addr = AddrMangle::decode(&ph.socket_addr)`。
   - `RelayResponse(rs)`：`!rs.refuse_reason.is_empty()` → bail；否则 `signed_id_pk = rs.pk.to_vec()`（`union` 为 `pk` 时），`uuid = rs.uuid`，`relay_server = rs.relay_server`，**直接走中继**（跳过直连）。
   - 其他 → bail `"unexpected rendezvous response"`。
5. 直连（`!force_relay` 且有 `peer_addr`）：`connect_tcp_local(peer_addr, None, CONNECT_TIMEOUT)`；成功 → 返回 `via_relay: false`。
6. 中继（直连失败 / `force_relay` / 上一步是 `RelayResponse`）：`relay_server` 为空 → bail `"no relay server available"`；否则 `request_relay(...)`（最多 3 次，每次**新建** socket + 新 uuid：连 hbbs → 发 `RequestRelay{id, token: "", uuid, relay_server, secure: !signed_id_pk.is_empty(), switch_code: "", ..Default::default()}` → 读 `RelayResponse`（`refuse_reason` 非空 → bail）；三次都失败 → bail `"relay request timeout"`），然后 `create_relay`：`let relay = check_port(relay_server, RELAY_PORT);` → `connect_tcp(relay, CONNECT_TIMEOUT)` → 发 `RequestRelay{ licence_key: key.to_owned(), id: peer_id.to_owned(), uuid, conn_type: ConnType::DEFAULT_CONN.into(), ..Default::default() }` → **不读响应**，返回该 `Stream`，`via_relay: true`。
7. `check_relay_uuid(uuid)`：非空、长度 ≤ 128、只含 `[A-Za-z0-9_-]`，否则 bail。
8. `next_non_key_exchange(conn, ms_timeout)`：最多两次 `conn.next_timeout(ms_timeout)`，跳过 `RendezvousMessage::KeyExchange`，其余原样返回（EOF/超时返回 `None`）；解析用 `RendezvousMessage::parse_from_bytes`。

- [ ] **步骤 4：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test rendezvous`
预期：PASS（4 个测试）。

- [ ] **步骤 5：Commit**

```bash
git add mcp/src/rendezvous.rs mcp/src/lib.rs mcp/tests/common/mod.rs mcp/tests/rendezvous.rs
git commit -m "feat(mcp): rendezvous punch hole and relay connection"
```

---

### 任务 4：session（peer 握手 + 登录 + actor 消息泵 + 状态）

**文件：**
- 创建：`mcp/src/session.rs`
- 修改：`mcp/src/lib.rs`（加 `pub mod session;`）
- 创建：`mcp/tests/session.rs`（复用 `mcp/tests/common/mod.rs`）

**接口（供后续任务使用）：**
```rust
pub struct SessionConfig {
    pub peer_id: String,
    pub password: String,
    pub rendezvous_server: String,
    pub rendezvous_key: String,
    pub force_relay: bool,
}

pub struct SessionState {
    pub peer_id: String,
    pub connected: bool,
    pub via_relay: bool,
    pub peer_info: Option<base::message_proto::PeerInfo>,
    pub permissions: std::collections::HashMap<i32, bool>,   // PermissionInfo::Permission -> enabled
    pub last_clipboard: Option<String>,
    pub last_error: Option<String>,
}

pub struct Session { /* tx + state */ }

impl Session {
    pub async fn connect(cfg: SessionConfig) -> hbb_common::ResultType<Session>;
    pub async fn attach(conn: hbb_common::Stream, cfg: SessionConfig, signed_id_pk: Vec<u8>) -> hbb_common::ResultType<Session>;
    pub fn state(&self) -> SessionState;
    pub async fn send_mouse(&self, mask: i32, x: i32, y: i32) -> hbb_common::ResultType<()>;
    pub async fn send_key(&self, evt: base::message_proto::KeyEvent) -> hbb_common::ResultType<()>;
    pub async fn type_text(&self, text: &str) -> hbb_common::ResultType<()>;
    pub async fn set_clipboard(&self, text: &str) -> hbb_common::ResultType<()>;
    pub async fn screenshot(&self, display: Option<i32>, timeout_ms: u64) -> hbb_common::ResultType<bytes::Bytes>;
    pub async fn close(&self) -> hbb_common::ResultType<()>;
    pub fn display(&self, index: Option<i32>) -> hbb_common::ResultType<base::message_proto::DisplayInfo>;
}
```

- [ ] **步骤 1：写失败的集成测试**（`mcp/tests/session.rs`）

stub peer（放在 `mcp/tests/common/mod.rs`，任务 3 已建骨架，此处补全）握手配方——照 `src/client.rs:5832-5945`：
1. `(sign_pk, sign_sk) = sign::gen_keypair()`；`(our_pk_b, our_sk_b) = box_::gen_keypair()`。
2. 接受连接后 `let mut s = FramedStream::from(stream, addr)`（或 `Stream::from`），**先发** `Message::SignedId { id: sign::sign(&IdPk{ id: peer_id, pk: our_pk_b.0.to_vec(), kx_version: 1, ..Default::default() }.write_to_bytes()?, &sign_sk).into() }`。
3. 读主控端的 `Message::PublicKey(pk)`；`let key = Encrypt::decode(&pk.symmetric_value, &pk.asymmetric_value, &our_sk_b)?;`；`let t = KxTranscript { initiator_pk: &pk.asymmetric_value, responder_pk: &our_pk_b.0, advertised: 1, picked: pk.kx_version };` → `if t.picked == 0 { s.set_key(key) } else { s.set_key_split(key, false, &t)? }`。
4. 发 `Message::Hash { salt: "salt".into(), challenge: "challenge".into() }`。
5. 读 `Message::LoginRequest(lr)`，断言 `lr.username == peer_id`、`lr.password == hash_password("pw", "salt", "challenge")`、`lr.version == PROTOCOL_VERSION`。
6. 回 `Message::LoginResponse { peer_info: Some(PeerInfo{ username: "u", hostname: "h", platform: "Windows", displays: vec![DisplayInfo{ x: 0, y: 0, width: 1920, height: 1080, name: "\\\\.\\DISPLAY1".into(), online: true, ..Default::default() }], current_display: 0, version: "1.5.4".into(), ..Default::default() }) }`。
7. 之后进入回声循环：读 `Message`，按需响应（见后续任务），并每收到一条就 `record` 到 `Arc<Mutex<Vec<Message>>>` 供断言。

测试：
```rust
#[tokio::test]
async fn login_with_password_succeeds_and_reports_state() {
    // attach(stub conn, cfg{password:"pw"}, signed_id_pk) → Ok
    // state().connected == true, peer_info.platform == "Windows",
    // state().display(None) 的 width/height == 1920/1080
}

#[tokio::test]
async fn wrong_password_reports_error_and_leaves_no_session() {
    // stub peer 回 LoginResponse{ error: "Wrong Password" }
    // attach(...) → Err，错误文本包含 "Wrong Password"
}

#[tokio::test]
async fn two_fa_required_is_reported_not_hung() {
    // stub peer 回 LoginResponse{ error: "2FA Required" } → Err，文本包含 "2FA"
}

#[tokio::test]
async fn no_password_access_is_reported_not_hung() {
    // stub peer 回 LoginResponse{ error: "No Password Access" } → Err，文本包含 "No Password Access"
}

#[tokio::test]
async fn test_delay_is_echoed_verbatim() {
    // 登录成功后 stub peer 发 TestDelay{ time: 42, from_client: false, .. }
    // stub peer 随后应读到一条 TestDelay{ time: 42, from_client: false }
}

#[tokio::test]
async fn close_reason_marks_disconnected() {
    // stub peer 发 Misc{ close_reason: "by peer" } → state().connected == false，last_error 含 "by peer"
    // 之后 send_key(..) → Err，文本含 "not connected"
}

#[tokio::test]
async fn keyboard_permission_off_rejects_input() {
    // 登录后 stub peer 发 Misc{ permission_info: PermissionInfo{ permission: Keyboard, enabled: false } }
    // send_key(..) → Err，文本含 "keyboard"
}
```

- [ ] **步骤 2：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test session`
预期：编译失败（`rustdesk_mcp::session` 不存在）。

- [ ] **步骤 3：实现 `mcp/src/session.rs`**

**peer 握手**（`async fn peer_handshake(conn: &mut Stream, peer_id: &str, signed_id_pk: &[u8], key: &str) -> ResultType<()>`，照 `src/client.rs:1655-1787`）：
1. `let rs_pk = crypto::get_rs_pk(key).ok_or_else(|| anyhow!("invalid rendezvous key"))?;`
2. `let sign_pk = if signed_id_pk.is_empty() { None } else { match crypto::decode_id_pk(signed_id_pk, &rs_pk) { Ok((id, pk)) if id == peer_id => Some(sign::PublicKey::from_slice(&pk)?), _ => None } };`
3. `sign_pk` 为 `None` → `conn.send(&Message::new()).await?` 并返回 `Ok(())`（未加密继续，与官方客户端一致）。
4. 读第一条消息（`timeout(READ_TIMEOUT, conn.next())`）：`Message::SignedId(si)` → `crypto::decode_id_pk_dtls(&si.id, &sign_pk)`，要求 `id == peer_id`，否则 `log::error!` + 发空 `Message` 并返回；其他类型/EOF → 发空 `Message`；`None` → `bail!("Reset by the peer")`。
5. `(asym, sym, key) = crypto::create_symmetric_key_msg(&their_pk_b)`；`picked = hbb_common::tcp::kx_version_for(kx_version)`；发 `Message::PublicKey{ asymmetric_value: asym.clone(), symmetric_value: sym, kx_version: picked }`。
6. `conn.set_negotiated_key(key, true, &KxTranscript{ initiator_pk: &asym, responder_pk: &their_pk_b, advertised: kx_version, picked })?;`

**登录**：
1. 读第一条应用消息，必须是 `Message::Hash(h)`，否则 bail `"expected hash from peer"`。
2. `let pw = if cfg.password.is_empty() { Vec::new() } else { crypto::hash_password(&cfg.password, &h.salt, &h.challenge) };`
3. 发 `Message::LoginRequest(LoginRequest{ username: cfg.peer_id.clone(), password: pw.into(), my_id: my_id(), my_name: "rustdesk-mcp".to_owned(), my_platform: hbb_common::whoami::platform().to_owned(), version: rendezvous::PROTOCOL_VERSION.to_owned(), session_id: rand_u64(), ..Default::default() })`（`option` 留空；**不要**在登录前发 >128KiB 的消息）。
   - `my_id()`：读环境变量 `RUSTDESK_MCP_ID`，为空则 `"rustdesk-mcp"`（被控端启用 ID 白名单时需要）。
   - `rand_u64()`：用 `hbb_common::rand::random::<u64>()`。
4. 读 `LoginResponse`：
   - `error` 非空 → 映射成错误文本后 bail：`"Empty Password"` → `"peer requires a password (Empty Password)"`；`"Wrong Password"` → `"wrong password (Wrong Password)"`；`"2FA Required"` / `"Wrong 2FA Code"` → `"peer requires 2FA, not supported in P1"`；`"No Password Access"` → `"peer requires manual approval (No Password Access); approve on the remote side, then reconnect"`；`"Offline"` → `"peer is offline (Offline)"`；其他 → 原样带出 `"{error}"`。
   - `peer_info` → 写入 `SessionState`，`connected = true`。
   - 读超时（`READ_TIMEOUT`）→ bail `"login response timeout"`。
5. **2FA / 手动审批在 P1 不支持**，遇到就报错并断开（写进 README 已知限制）。

**actor**（`tokio::spawn`，独占 `Stream`）：
- `enum Command { Mouse{mask,x,y,reply}, Key{evt,reply}, Text{text,reply}, SetClipboard{text,reply}, Screenshot{display,timeout_ms,reply}, CaptureDisplay{index,reply}, Close{reply} }`，`mpsc::channel::<Command>(64)`。
- 循环 `tokio::select! { frame = conn.next() => {...}, cmd = rx.recv() => {...} }`（`conn.next()` 被取消是安全的：帧状态在 `Framed`/`BytesCodec` 结构里；写与读共用同一个 `Encrypt`，计数器不会错乱）。
- 入站处理：
  - `TestDelay(t)` 且 `!t.from_client` → **原样回显**同一条 `Message`（`msg_out.set_test_delay(t)`）。
  - `Misc{permission_info}` → 更新 `state.permissions`。
  - `Misc{close_reason}` 非空 → 记 `last_error`，`connected = false`，退出循环。
  - `Clipboard(cb)` / `MultiClipboards` → `let content = if cb.compress { hbb_common::compress::decompress(&cb.content) } else { cb.content.to_vec() };`；`cb.format == ClipboardFormat::Text` 时 `String::from_utf8` 成功才写 `state.last_clipboard`；其他格式只 `log::trace!`。
  - `ScreenshotResponse(sr)` → 按 `sr.sid` 找 pending：`sr.msg` 非空 → 回 `Err(anyhow!("screenshot failed: {msg}"))`；否则回 `Ok(sr.data)`；无论成败都从 pending 表移除。
  - `VideoFrame` / `AudioFrame` / `CursorData` / `CursorPosition` / `CursorId` / 其他 `Misc` / 其他 → 丢弃，`log::trace!`。
  - `None`（EOF）或 `Err` → `connected = false`，`last_error = Some("connection closed by peer")`，退出循环；退出前把 pending 截图全部以 `Err("connection closed")` 唤醒。
- 命令处理：
  - 权限门禁：发键鼠 / 文本前若 `state.permissions.get(&PermissionInfo_Permission::Keyboard.value()) == Some(&false)` → 回 `Err(anyhow!("keyboard permission is disabled on the peer"))`；`SetClipboard` 前检查 `Clipboard` 权限同理，错误文本 `"clipboard permission is disabled on the peer"`。
  - `Mouse` → `Message{mouse_event: MouseEvent{ mask, x, y, ..Default::default() }}`。
  - `Key` → `Message{key_event: evt}`；`Text` → `Message{key_event: KeyEvent{ seq: text, ..Default::default() }}`（官方 `input_string` 就只设 `seq`）。
  - `SetClipboard` → `Message{clipboard: Clipboard{ compress: false, content: text.into_bytes().into(), format: ClipboardFormat::Text.into(), ..Default::default() }}`。
  - `Screenshot` → `sid = uuid::Uuid::new_v4().to_string()`；若 `display` 不是当前显示器，先发 `Misc{capture_displays: CaptureDisplays{ add: vec![display], ..Default::default() }}`；再发 `Message{screenshot_request: ScreenshotRequest{ display, sid: sid.clone() }}`；登记 `pending.insert(sid, reply)`；超时由调用方在 `Session::screenshot` 里用 `hbb_common::timeout(timeout_ms, rx)` 实现，超时后 actor 侧靠 `ScreenshotResponse` 到达时找不到/已失效的 sender 自然丢弃（`oneshot::Sender::send` 失败即忽略）。
  - `Close` → 回 `Ok(())`，`connected = false`，退出循环（直接丢弃 `Stream`）。
- `Session` 结构体：`tx: mpsc::Sender<Command>`、`state: Arc<std::sync::Mutex<SessionState>>`。`state()` 克隆一份快照；**持锁期间不得 `.await`**。
- `Session::connect(cfg)`：`let out = rendezvous::connect(&cfg.peer_id, &cfg.rendezvous_server, &cfg.rendezvous_key, cfg.force_relay).await?; Session::attach(out.conn, cfg, out.signed_id_pk).await`。
- `Session::display(index)`：从 `state.peer_info` 取 `displays`；`index` 为 `None` 时用 `current_display`；越界 → `bail!("display {index} does not exist")`；`!online` → `bail!("display {index} is offline")`；宽高任一为 0 → `bail!("display {index} has no resolution")`。
- 所有 `Err` 文本用小写英文短语 + 协议原始串（便于 AI 与日志检索）。

- [ ] **步骤 4：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test session`
预期：PASS（7 个测试）。

- [ ] **步骤 5：Commit**

```bash
git add mcp/src/session.rs mcp/src/lib.rs mcp/tests/common/mod.rs mcp/tests/session.rs
git commit -m "feat(mcp): peer handshake, login and session actor"
```

---

### 任务 5：截图

**文件：**
- 修改：`mcp/src/tools.rs`（实现 `desktop_screenshot`）、`mcp/src/session.rs`（若步骤需要微调）
- 测试：`mcp/tests/session.rs`（新增 3 个测试）

- [ ] **步骤 1：写失败的测试**

```rust
#[tokio::test]
async fn screenshot_returns_png_for_current_display() {
    // stub peer 收到 Message::ScreenshotRequest(req) 时断言 req.display == 0、req.sid 非空，
    // 然后回 Message::ScreenshotResponse{ sid: req.sid.clone(), msg: String::new(), data: PNG_BYTES.into() }
    // Session::screenshot(None, 5000) → Ok(bytes) == PNG_BYTES
}

#[tokio::test]
async fn screenshot_of_other_display_requests_capture() {
    // peer_info 带两个显示器；screenshot(Some(1), 5000)
    // stub peer 应先读到 Misc{ capture_displays: { add: [1] } }，再读到 ScreenshotRequest{ display: 1 }
}

#[tokio::test]
async fn screenshot_failure_is_reported() {
    // stub peer 回 ScreenshotResponse{ sid, msg: "not supported".into(), data: vec![] }
    // → Err，文本含 "not supported"
}

#[tokio::test]
async fn screenshot_times_out_without_response() {
    // stub peer 不回响应；screenshot(None, 300) → Err，文本含 "timeout"
}
```

- [ ] **步骤 2：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test session screenshot`
预期：FAIL（`screenshot` 尚未实现 / 断言不满足）。

- [ ] **步骤 3：实现**

- `Session::screenshot`（任务 4 已在接口里声明，此处补全）：取 `display = self.display(index)?` 的下标，发命令，`hbb_common::timeout(timeout_ms, rx)` 包住等待，超时 → `bail!("screenshot timeout after {timeout_ms} ms")`。
- `tools.rs` 的 `desktop_screenshot`：
  - 参数结构体 `ScreenshotRequestArgs { display: Option<i32>, save_path: Option<String> }`，字段描述：`display` = `"display index from desktop_state; default is the peer's current display"`；`save_path` = `"absolute path to also write the PNG to; the image is always returned as content too"`。
  - 成功返回 `CallToolResult::success(vec![ContentBlock::text(meta), ContentBlock::image(base64_png, "image/png")])`，其中 `meta` 是 JSON `{"display": i, "width": w, "height": h, "bytes": n, "saved_to": <path or null>}`；`base64_png` 用 `hbb_common::base64` 的 `engine::general_purpose::STANDARD.encode(&png)`。
  - `save_path` 存在时用 `std::fs::write` 写文件；失败 → `CallToolResult::error`（文本含路径与 io 错误）。
  - 未连接 / 权限 / 超时 → `CallToolResult::error`，文本取自 `Session` 的错误。

- [ ] **步骤 4：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test session`
预期：PASS（任务 4 的 7 个 + 本任务 4 个）。

- [ ] **步骤 5：Commit**

```bash
git add mcp/src/tools.rs mcp/src/session.rs mcp/tests/session.rs
git commit -m "feat(mcp): desktop_screenshot with sid correlation and timeout"
```

---

### 任务 6：键鼠输入（纯逻辑 + 工具）

**文件：**
- 创建：`mcp/src/input.rs`
- 修改：`mcp/src/lib.rs`（加 `pub mod input;`）、`mcp/src/tools.rs`
- 测试：`mcp/src/input.rs` 内 `#[cfg(test)] mod tests`；`mcp/tests/session.rs` 新增 2 个测试

**接口（供后续任务使用）：**
```rust
pub const MOUSE_TYPE_MOVE: i32 = 0;
pub const MOUSE_TYPE_DOWN: i32 = 1;
pub const MOUSE_TYPE_UP: i32 = 2;
pub const MOUSE_TYPE_WHEEL: i32 = 3;
pub const MOUSE_BUTTON_LEFT: i32 = 0x01;
pub const MOUSE_BUTTON_RIGHT: i32 = 0x02;
pub const MOUSE_BUTTON_MIDDLE: i32 = 0x04;

pub fn mouse_mask(event_type: i32, buttons: i32) -> i32;
pub fn button_mask(name: &str) -> hbb_common::ResultType<i32>;                       // "left" | "right" | "middle"
pub fn normalized_to_pixels(x: f64, y: f64, d: &DisplayInfo) -> hbb_common::ResultType<(i32, i32)>;
pub fn pixel_to_absolute(x: i32, y: i32, d: &DisplayInfo) -> hbb_common::ResultType<(i32, i32)>;
pub enum ScrollDirection { Up, Down, Left, Right }
pub fn scroll_delta(dir: ScrollDirection, amount: i32) -> (i32, i32);                 // (x, y) 增量
pub fn key_events_for_name(name: &str, peer_platform: &str) -> hbb_common::ResultType<Vec<KeyEvent>>;   // key_down / key_up 单键
pub fn key_events_for_combo(combo: &str, peer_platform: &str) -> hbb_common::ResultType<Vec<KeyEvent>>; // key_press
pub fn named_key(name: &str) -> Option<base::message_proto::ControlKey>;
```

- [ ] **步骤 1：写失败的单元测试**（`mcp/src/input.rs`）

```rust
#[test]
fn mouse_masks_match_protocol() {
    assert_eq!(mouse_mask(MOUSE_TYPE_MOVE, 0), 0);
    assert_eq!(mouse_mask(MOUSE_TYPE_DOWN, MOUSE_BUTTON_LEFT), 9);
    assert_eq!(mouse_mask(MOUSE_TYPE_UP, MOUSE_BUTTON_LEFT), 10);
    assert_eq!(mouse_mask(MOUSE_TYPE_DOWN, MOUSE_BUTTON_RIGHT), 17);
    assert_eq!(mouse_mask(MOUSE_TYPE_UP, MOUSE_BUTTON_RIGHT), 18);
    assert_eq!(mouse_mask(MOUSE_TYPE_DOWN, MOUSE_BUTTON_MIDDLE), 33);
    assert_eq!(mouse_mask(MOUSE_TYPE_UP, MOUSE_BUTTON_MIDDLE), 34);
    assert_eq!(mouse_mask(MOUSE_TYPE_WHEEL, 0), 3);
}

#[test]
fn normalized_coordinates_use_display_origin() {
    let d = DisplayInfo { x: 100, y: 50, width: 1920, height: 1080, online: true, ..Default::default() };
    assert_eq!(normalized_to_pixels(0.0, 0.0, &d).unwrap(), (100, 50));
    assert_eq!(normalized_to_pixels(1.0, 1.0, &d).unwrap(), (2020, 1130));
    assert_eq!(normalized_to_pixels(0.5, 0.5, &d).unwrap(), (1060, 590));
    assert!(normalized_to_pixels(-0.1, 0.5, &d).is_err());
    assert!(normalized_to_pixels(0.5, 1.1, &d).is_err());
    assert!(normalized_to_pixels(f64::NAN, 0.5, &d).is_err());
}

#[test]
fn pixel_coordinates_are_relative_to_display_origin() {
    let d = DisplayInfo { x: 100, y: 50, width: 1920, height: 1080, online: true, ..Default::default() };
    assert_eq!(pixel_to_absolute(0, 0, &d).unwrap(), (100, 50));
    assert_eq!(pixel_to_absolute(1919, 1079, &d).unwrap(), (2019, 1129));
    assert!(pixel_to_absolute(1920, 0, &d).is_err());
    assert!(pixel_to_absolute(0, -1, &d).is_err());
}

#[test]
fn scroll_direction_matches_official_client() {
    // 官方客户端：滚轮向下（scrollDelta.dy > 0）发 y = -1；向右（dx > 0）发 x = -1
    assert_eq!(scroll_delta(ScrollDirection::Down, 1), (0, -1));
    assert_eq!(scroll_delta(ScrollDirection::Up, 1), (0, 1));
    assert_eq!(scroll_delta(ScrollDirection::Right, 2), (-2, 0));
    assert_eq!(scroll_delta(ScrollDirection::Left, 2), (2, 0));
}

#[test]
fn named_keys_map_to_control_keys() {
    assert_eq!(named_key("enter"), Some(ControlKey::Return));
    assert_eq!(named_key("esc"), Some(ControlKey::Escape));
    assert_eq!(named_key("ctrl"), Some(ControlKey::Control));
    assert_eq!(named_key("f12"), Some(ControlKey::F12));
    assert_eq!(named_key("num0"), Some(ControlKey::Numpad0));
    assert_eq!(named_key("ctrl_alt_del"), Some(ControlKey::CtrlAltDel));
    assert_eq!(named_key("nope"), None);
}

#[test]
fn combo_expands_to_down_press_up() {
    let evts = key_events_for_combo("ctrl+c", "Windows").unwrap();
    assert_eq!(evts.len(), 3);
    assert!(evts[0].down && !evts[0].press);
    assert_eq!(evts[0].control_key(), ControlKey::Control);
    assert!(evts[1].press && !evts[1].down);
    assert_eq!(evts[1].chr(), 'c' as u32);
    assert_eq!(evts[1].modifiers, vec![ControlKey::Control.into()]);
    assert!(!evts[2].down && !evts[2].press);
    assert_eq!(evts[2].control_key(), ControlKey::Control);
    assert_eq!(evts[0].mode.enum_value().unwrap(), KeyboardMode::Legacy);
}

#[test]
fn ctrl_alt_del_is_platform_specific() {
    let win = key_events_for_combo("ctrl+alt+del", "Windows").unwrap();
    assert_eq!(win.len(), 1);
    assert!(win[0].down);
    assert_eq!(win[0].control_key(), ControlKey::CtrlAltDel);

    let mac = key_events_for_combo("ctrl+alt+del", "macOS").unwrap();
    assert!(mac.iter().any(|e| e.press && e.control_key() == ControlKey::Delete));
    assert!(mac.iter().any(|e| e.modifiers.contains(&ControlKey::Alt.into())));
}

#[test]
fn unknown_key_name_is_an_error() {
    assert!(key_events_for_combo("ctrl+nope", "Windows").is_err());
    assert!(key_events_for_name("nope", "Windows").is_err());
}
```

- [ ] **步骤 2：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --lib input`
预期：编译失败（`input` 模块不存在）。

- [ ] **步骤 3：实现 `mcp/src/input.rs`**

- `mouse_mask(event_type, buttons) = (buttons << 3) | event_type`。
- `button_mask(name)`：`"left"`→`MOUSE_BUTTON_LEFT`、`"right"`→`MOUSE_BUTTON_RIGHT`、`"middle"`→`MOUSE_BUTTON_MIDDLE`，其他 bail `"unknown mouse button: {name}"`。
- `normalized_to_pixels(x, y, d)`：`x`/`y` 必须在 `0.0..=1.0` 且非 NaN，否则 bail `"coordinate out of range: {x},{y}"`；`px = d.x + (x * d.width as f64).round() as i32`，`py = d.y + (y * d.height as f64).round() as i32`。
- `pixel_to_absolute(x, y, d)`：`0 <= x < d.width && 0 <= y < d.height`，否则 bail；返回 `(d.x + x, d.y + y)`。
- `scroll_delta(dir, amount)`（`amount` 必须 ≥ 1，否则 bail）：`Up → (0, amount)`、`Down → (0, -amount)`、`Left → (amount, 0)`、`Right → (-amount, 0)`。理由（写进注释）：官方客户端把 `PointerScrollEvent.scrollDelta.dy > 0`（滚轮向下）映射成 `y = -1`，`dx > 0`（向右）映射成 `x = -1`；服务端再按平台取反。
- `named_key(name)`：全部小写匹配，精确名字表：
  - 修饰键：`ctrl`|`control`→`Control`、`alt`→`Alt`、`shift`→`Shift`、`meta`|`win`|`cmd`|`super`→`Meta`
  - `enter`|`return`→`Return`、`esc`|`escape`→`Escape`、`tab`→`Tab`、`space`→`Space`、`backspace`→`Backspace`、`delete`|`del`→`Delete`、`insert`→`Insert`、`home`→`Home`、`end`→`End`、`pageup`→`PageUp`、`pagedown`→`PageDown`、`up`→`UpArrow`、`down`→`DownArrow`、`left`→`LeftArrow`、`right`→`RightArrow`、`capslock`→`CapsLock`
  - `f1`..`f12`→`F1`,`F2`,`F3`,`F4`,`F5`,`F6`,`F7`,`F8`,`F9`,`F10`,`F11`,`F12`
  - `num0`..`num9`→`Numpad0`..`Numpad9`
  - `ctrl_alt_del`→`CtrlAltDel`、`lock_screen`→`LockScreen`
  - 其他 → `None`
- 单键事件构造 `single(name, down, press, modifiers)`：`mode = KeyboardMode::Legacy`；若 `named_key(name)` 命中 → `control_key`；否则若 `name.chars().count() == 1` → `chr = c as u32`；否则 bail `"unknown key: {name}"`。`modifiers` 字段填传入的修饰键列表，但**当事件自身的键就是某个修饰键时，不要把它重复放进 `modifiers`**。
- `key_events_for_name(name, _peer_platform)`（`key_down` / `key_up` 用）：`key_down` → `[single(name, true, false, vec![])]`；`key_up` → `[single(name, false, false, vec![])]`。用一个 `enum KeyAction { Down, Up }` 参数或两个函数 `key_down_event` / `key_up_event`——实现者二选一，但 `tools.rs` 只能调用 `input` 暴露的这两个入口之一。
- `key_events_for_combo(combo, peer_platform)`：
  1. `let parts: Vec<&str> = combo.split('+').map(str::trim).filter(|s| !s.is_empty()).collect();` 空 → bail `"empty key combo"`。
  2. 特殊情况：所有 part 都是修饰键且组合等价于 `ctrl+alt+del`（或名字里出现 `ctrl_alt_del`）→ `peer_platform == "Windows"` 时返回 `[KeyEvent{ down: true, control_key: CtrlAltDel, mode: Legacy, ..Default::default() }]`；否则返回 `ctrl+alt+delete` 的常规展开。
  3. 常规：最后一个 part 是目标键，前面所有 part 必须是修饰键（`named_key` 命中 `Control`/`Alt`/`Shift`/`Meta`），否则 bail `"only modifier keys may precede the final key: {combo}"`。
  4. 事件序列：每个修饰键一个 `down` 事件（`modifiers` = 其余修饰键）→ 目标键一个 `press` 事件（`modifiers` = 全部修饰键）→ 修饰键反序各一个 `up` 事件（`modifiers` = 其余修饰键）。

- [ ] **步骤 4：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --lib input`
预期：PASS（8 个测试）。

- [ ] **步骤 5：写工具层集成测试**（`mcp/tests/session.rs`）

```rust
#[tokio::test]
async fn mouse_click_sends_move_down_up() {
    // 登录后依次调用 Session::send_mouse(mask(MOVE,0), px, py)、(DOWN,LEFT)、(UP,LEFT)
    // stub peer 收到的三条 MouseEvent 的 mask 依次为 0、9、10，x/y 等于 display 原点 + 归一化换算结果
}

#[tokio::test]
async fn key_press_sends_modifier_framed_events() {
    // 通过 tools 层的 key_press("ctrl+c") → stub peer 收到 3 条 KeyEvent，顺序为 ctrl down / c press / ctrl up
}
```

- [ ] **步骤 6：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test session mouse_click`
预期：FAIL。

- [ ] **步骤 7：在 `mcp/src/tools.rs` 实现 5 个鼠标工具 + 3 个键盘工具 + `type_text`**

- 公共参数结构体（都带 `#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]` 与逐字段 `#[schemars(description = "...")]`）：
  - `MousePointArgs { x: f64, y: f64, normalized: bool (default true), display: Option<i32> }` —— 描述：`x`/`y` = `"0.0-1.0 within the target display when normalized (default), otherwise pixels relative to that display's top-left"`；`display` = `"display index from desktop_state; default is the peer's current display"`。
  - `MouseClickArgs { x, y, button: String (default "left"), normalized, display }`
  - `MouseDragArgs { x1, y1, x2, y2, button (default "left"), normalized, display }`
  - `MouseScrollArgs { x, y, direction: String, amount: i32 (default 1), normalized, display }` —— `direction` = `"up" | "down" | "left" | "right"`（滚轮方向：up = 远离用户）；`amount` = `"number of wheel notches, >= 1"`。
  - `KeyComboArgs { keys: String }` —— `"key combo joined by '+', e.g. \"ctrl+alt+del\", \"ctrl+c\", \"enter\""`。
  - `KeyNameArgs { key: String }` —— `"single key name, e.g. \"ctrl\", \"shift\", \"a\", \"f5\""`。
  - `TypeTextArgs { text: String }` —— `"text to type; for CJK text prefer clipboard_set + key_press(\"ctrl+v\")"`。
- 行为：
  - 每个工具先取会话（未连接 → `CallToolResult::error("not connected: call desktop_connect first")`），再 `session.display(args.display)?` 取 `DisplayInfo`，再用 `input::normalized_to_pixels` / `pixel_to_absolute` 换算。
  - `mouse_move`：`send_mouse(mouse_mask(MOVE, 0), px, py)`。
  - `mouse_click`：`MOVE` → `DOWN(button)` → `UP(button)`，三条。
  - `mouse_double_click`：`MOVE` → `DOWN` → `UP` → `DOWN` → `UP`，五条。
  - `mouse_drag`：`MOVE(x1,y1)` → `DOWN` → `MOVE(x2,y2)` → `UP`，四条。
  - `mouse_scroll`：`MOVE(x,y)` → `WHEEL`（x/y 用 `scroll_delta` 的增量，**不再换算成像素**），两条。
  - `key_press`：`input::key_events_for_combo(&args.keys, platform)` → 逐条 `send_key`；`platform` 取 `state.peer_info.platform`（缺失时按 `"Windows"` 处理）。
  - `key_down` / `key_up`：`input::key_events_for_name` 对应入口。
  - `type_text`：`session.type_text(&args.text)`。
  - 成功返回 `CallToolResult::success(vec![ContentBlock::text(json)])`，JSON 形如 `{"sent": ["move", "down", "up"], "x": 1060, "y": 590, "display": 0}`；失败返回 `CallToolResult::error`。

- [ ] **步骤 8：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test`
预期：PASS（lib 单测 + rendezvous + session 全部）。

- [ ] **步骤 9：Commit**

```bash
git add mcp/src/input.rs mcp/src/lib.rs mcp/src/tools.rs mcp/tests/session.rs
git commit -m "feat(mcp): mouse and keyboard input tools"
```

---

### 任务 7：剪贴板 + connect/state/disconnect 收口 + README

**文件：**
- 修改：`mcp/src/tools.rs`
- 创建：`mcp/README.md`
- 测试：`mcp/tests/session.rs`（新增 3 个测试）、`mcp/src/tools.rs` 单测（工具清单不变）

- [ ] **步骤 1：写失败的测试**

```rust
#[tokio::test]
async fn clipboard_set_sends_text_clipboard() {
    // tools 层 clipboard_set("hello") → stub peer 收到 Message::Clipboard{ compress: false, format: Text, content: b"hello" }
}

#[tokio::test]
async fn clipboard_get_returns_latest_pushed_text() {
    // stub peer 主动推 Message::Clipboard{ compress: true, format: Text, content: compress("hi") }
    // clipboard_get → 文本含 "hi"
}

#[tokio::test]
async fn clipboard_get_without_content_is_an_error() {
    // 刚登录、未收到任何剪贴板 → clipboard_get → CallToolResult::error，文本含 "no clipboard"
}

#[tokio::test]
async fn desktop_connect_twice_is_rejected() {
    // 已连接时再调 desktop_connect → CallToolResult::error，文本含 "already connected"
}
```

- [ ] **步骤 2：运行测试确认失败**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test --test session clipboard`
预期：FAIL。

- [ ] **步骤 3：实现**

- `desktop_connect` 参数：`ConnectArgs { id: String, password: String (default ""), relay: bool (default false), rendezvous_server: Option<String>, rendezvous_key: Option<String> }`；描述：`id` = `"remote RustDesk ID"`；`password` = `"remote access password; empty means ask the peer for approval, which is not supported in P1"`；`relay` = `"force relay instead of a direct connection"`；`rendezvous_server`/`rendezvous_key` = `"custom rendezvous server host and its public key; default is the RustDesk public server"`。
  - 默认值：`rendezvous_server` = `hbb_common::config::RENDEZVOUS_SERVERS[0]`，`rendezvous_key` = `hbb_common::config::RS_PUB_KEY`。
  - 已有会话 → `CallToolResult::error("already connected to {peer_id}; call desktop_disconnect first")`。
  - 成功 → 把 `Session` 存进 `McpServer.session`，返回 JSON：`{"connected": true, "id": ..., "hostname": ..., "platform": ..., "version": ..., "via_relay": bool, "current_display": i, "displays": [{"index": i, "name": ..., "width": w, "height": h, "x": x, "y": y, "online": bool}]}`。
- `desktop_state`：未连接 → `{"connected": false}`；已连接 → 上面那份 JSON 再加 `"permissions": {"keyboard": bool, "clipboard": bool, ...}`（只列已知项）与 `"last_clipboard_received": bool`。
- `desktop_disconnect`：无会话 → `CallToolResult::error("not connected")`；否则 `session.close().await`，清空 `McpServer.session`，返回 `{"disconnected": true}`。
- `clipboard_set` 参数 `ClipboardSetArgs { text: String }` → `session.set_clipboard(&text)`；成功返回 `{"sent": true, "bytes": n}`。
- `clipboard_get`：无参；`state().last_clipboard` 为 `None` → `CallToolResult::error("no clipboard content received yet; the peer pushes clipboard changes automatically")`；有则返回 `ContentBlock::text(json)`，JSON 为 `{"text": "..."}`。
- 会话被动断开后（`state().connected == false`），工具层取会话时要清掉 `McpServer.session` 并返回 `not connected: {last_error}`。

- [ ] **步骤 4：运行测试确认通过**

运行：`export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"; cd mcp && cargo test`
预期：PASS（全部测试）。

- [ ] **步骤 5：写 `mcp/README.md`**

必须包含：
- 构建命令（含 rustup PATH 导出）与 `cargo test` 命令。
- 15 个工具的一句话说明表。
- opencode 配置片段（照 `/Users/huahua/.config/opencode/opencode.json` 里 `mcp.servers` 的现有形状写 `rustdesk` 条目：`type: "local"`、`command` 指向 `mcp/target/release/rustdesk-mcp`；实现者必须先读该文件确认字段名再写）。
- 环境变量：`RUSTDESK_MCP_ID`（被控端启用 ID 白名单时用）。
- 已知限制（逐条写明）：P1 只维护单个会话；不支持 2FA；不支持"无密码 + 远端人工批准"（`No Password Access`）；不支持切换被控端当前显示器（只按 `display` 索引做坐标换算与截图，不发 `Misc::SwitchDisplay`）；Linux 被控端会把非修饰键的 `key_down` 当成一次敲击；中文/多字节文本建议走 `clipboard_set` + `key_press("ctrl+v")`（`type_text` 走 `KeyEvent.seq`，在部分被控端可能丢字）；截图依赖被控端 ≥1.4.0；被控端需开启 `enable-keyboard` / `enable-clipboard`。
- 与仓库的关系：`mcp/` 是独立 crate，不改动 RustDesk 客户端；P2/P3 路线说明一句话。

- [ ] **步骤 6：回归面检查并记录**

运行：`git status --porcelain` 与 `git diff --stat master...HEAD -- . ':(exclude)mcp' ':(exclude)docs/superpowers/plans'`
预期：除 `mcp/` 与本计划文件外没有任何文件变更；把结果贴进 commit message 正文。

- [ ] **步骤 7：Commit**

```bash
git add mcp/src/tools.rs mcp/tests/session.rs mcp/README.md
git commit -m "feat(mcp): clipboard, connect/state/disconnect and README"
```

---

## 自检记录

1. **规格覆盖**：P1 工具集 15 个工具分别由任务 1（骨架 + `desktop_state`）、任务 5（截图）、任务 6（键鼠 9 个）、任务 7（剪贴板 2 个 + connect/state/disconnect）覆盖；协议面（rendezvous / 握手 / 登录 / 消息泵）由任务 2–4 覆盖。
2. **步骤扫描**：每个代码步骤都给了确切签名、文件与规格钉死的取值（mask 表、键名表、错误串、坐标公式、滚动符号）；没有"待定/适当处理"类步骤。
3. **类型一致性**：`Session` 的方法名在任务 4 定义、任务 5/6/7 调用（`screenshot` / `send_mouse` / `send_key` / `type_text` / `set_clipboard` / `close` / `display` / `state`）；`input` 的入口与 `tools.rs` 调用一致；`crypto` 的 `hash_password` 签名在任务 2 定义、任务 4 与 stub peer 共用。
4. **审查重点**：6 条都已落成测试——登录失败（任务 4 的 4 个测试）、权限关闭（任务 4）、坐标/显示器越界（任务 6 单测）、截图关联与超时（任务 5 的 4 个测试）、读写交错（任务 5/6 的 stub peer 测试 + actor 设计）、被动断开（任务 4 的 `close_reason_marks_disconnected`）。
5. **比例**：本计划只钉签名、测试名与断言、验证命令与协议常量，不含函数体（键名表、mask 表、错误串属于协议规格，必须逐字给出）。
