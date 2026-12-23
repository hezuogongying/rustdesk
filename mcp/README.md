# rustdesk-mcp

A standalone stdio MCP server that speaks the RustDesk protocol as a controlling
peer. It exposes RustDesk's remote-desktop primitives (screenshot, mouse,
keyboard, clipboard) as MCP tools so an external skill can drive a remote
machine.

`mcp/` is its own Cargo workspace. It does not modify the RustDesk client and
does not participate in the root workspace.

## Build and test

The toolchain must come from rustup; the Homebrew `cargo`/`rustc` on this
machine are broken.

```bash
export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH"
cd mcp
cargo build --release
cargo test
```

The binary is `mcp/target/release/rustdesk-mcp`. It speaks MCP over stdio, so
all logs go to stderr.

## Tools

| Tool | What it does |
|---|---|
| `desktop_connect` | Connect to a remote ID with a password, optionally through a custom rendezvous server or forced relay |
| `desktop_state` | Report connection state, displays, permissions and the last clipboard flag |
| `desktop_disconnect` | Close the current session |
| `desktop_screenshot` | Capture a display as PNG (returned as image content, optionally written to a file) |
| `command_exec` | Run a one-shot shell command on the remote peer and return exit code, stdout and stderr |
| `file_list` | List a remote directory, optionally filtering by `keyword` and paginating with `offset`/`limit` |
| `file_mkdir` | Create a remote directory, including missing parents |
| `file_read_text` | Read a small remote UTF-8 text file (max_bytes default 1 MiB, up to 4 MiB) |
| `file_rename` | Rename a remote file or directory |
| `file_remove` | Remove a remote file or directory (`recursive` for directories) |
| `file_upload` | Start an asynchronous upload of a local file or directory to an exact remote path; returns a `transfer_id` |
| `file_write_text` | Write UTF-8 text to a remote file (up to 1 MiB); failures do not overwrite the original |
| `file_download` | Start an asynchronous download of a remote file or directory to an exact local path; returns a `transfer_id` |
| `file_transfer_state` | Query one file transfer or all transfers (progress, speed, status) |
| `file_transfer_cancel` | Cancel one running file transfer or all running transfers |
| `file_transfer_wait` | Wait for a file transfer to finish or timeout (default 30s, max 300s) and return its state |
| `mouse_move` | Move the pointer to a point |
| `mouse_click` | Move, press and release a button |
| `mouse_double_click` | Move and double-click |
| `mouse_drag` | Move, press, move to the destination and release |
| `mouse_scroll` | Move the pointer and turn the wheel |
| `key_press` | Press and release a key combination such as `ctrl+c` or `ctrl+alt+del` |
| `key_down` | Hold a key down |
| `key_up` | Release a key |
| `type_text` | Type a text string through `KeyEvent.seq` |
| `paste_text` | Put text on the remote clipboard and paste it with Ctrl+V / Command+V |
| `clipboard_set` | Put text on the remote clipboard |
| `clipboard_get` | Read the latest text the peer pushed to the clipboard |

Coordinates are normalized `0.0-1.0` relative to the target display by default.
Pass `normalized: false` to use pixels relative to that display's top-left.
`display` is the index reported by `desktop_state`; the default is the peer's
current display.

The mouse tools (`mouse_move`, `mouse_click`, `mouse_double_click`,
`mouse_drag`, `mouse_scroll`) take an optional `modifiers` array of `ctrl`,
`alt`, `shift` and `meta`/`win`/`cmd` for a single call, for example
Ctrl+click, Shift+drag or Ctrl+wheel. Modifiers held with `key_down` are added
to them; the per-call list does not stay held afterwards.

`key_press` already covers the actions other MCP servers expose separately:
`key_press("ctrl_alt_del")` and `key_press("lock_screen")`.

## Remote command execution

`command_exec(command, cwd?, timeout_ms?)` runs one non-interactive shell
command on the remote peer (`cmd.exe /d /s /c` on Windows, `/bin/sh -c` on
Unix) and returns JSON with `exit_code`, `stdout`, `stderr`, `timed_out`,
`stdout_truncated`, `stderr_truncated` and `error`. `cwd` is optional; stdin is
closed. `timeout_ms` defaults to 30000 and is capped at 300000; on timeout the
process tree is killed and `timed_out` is true with `exit_code: null`. Each
output stream keeps at most 256 KiB and drains the rest, setting its truncated
flag when it overflows. A launch failure there is reported in the `error` field
with `exit_code: null`; transport, permission and not-connected failures are tool
errors.

The tool reuses the `desktop_connect` credentials and opens a separate RustDesk
terminal connection on first use, so the peer must allow remote terminal access
(`enable-terminal`) and report the `command` feature in its `PeerInfo`
(an older peer gets a clear "upgrade RustDesk on the peer" error).
`desktop_disconnect` closes this connection too. The server path does not use
ConPTY, so it also works on Windows 7.

## File operations

The file tools reuse the credentials from `desktop_connect` and open a separate
RustDesk file-transfer connection on first use, just like the official file
manager. The peer must allow file transfer. `desktop_disconnect` closes both
connections. A background actor owns the file-transfer connection and
multiplexes responses by job id, so directory and metadata calls work while
transfers are running. Up to two transfers run concurrently; further transfers
stay `queued` until a slot is free.

`file_upload(local_path, remote_path)` and `file_download(remote_path,
local_path)` use exact destination paths: a file source maps to a file path, a
directory source maps to a directory path. Both start an asynchronous transfer
and return a `transfer_id` immediately. Poll `file_transfer_state` (with or
without a `transfer_id`) for `status` (`queued`, `running`, `done`, `failed`,
`cancelled`), transferred/total bytes, percent, speed, elapsed and remaining
seconds; wait with `file_transfer_wait(transfer_id, timeout_ms)` (default 30000
ms, max 300000 ms); cancel with `file_transfer_cancel` (one id or all running
transfers). Cancelling sends RustDesk's cancel action and keeps the file
connection alive. `overwrite` defaults to true; with `overwrite: false`, an
existing target fails before data is written. The transfer list keeps the 100
most recent entries in memory and is lost when the server restarts.

`file_list` supports `keyword` (case-insensitive substring), `offset` and
`limit`, and returns entries with `name`, `type` (`file`, `dir`, `dir_link`,
`drive`, `file_link`), `is_dir`, `size`, `modified_time` and `hidden`, plus
`path`, `count`, `total`, `truncated`, `offset`, `next_offset` and `has_more`.

`file_read_text` downloads a small UTF-8 file and returns its text (`max_bytes`
defaults to 1 MiB, allowed up to 4 MiB); `file_write_text` uploads UTF-8 text up
to 1 MiB through a temporary file, so a failed write does not replace the
remote file.

Recursive `file_remove` lists all files under the directory, removes the files
one by one, then removes the remaining directories, because RustDesk's own
recursive directory removal only removes empty directories.

## Borrowed from AweSun MCP and PR #16470

From AweSun MCP: asynchronous file transfers (`transfer_id`, state with speed
and remaining time, cancel) and `file_list` paging (`keyword`/`offset`/`limit`).
Not adopted: `control_connect(type=file)` (file tools reuse `desktop_connect`
credentials and open the transfer connection automatically) and a concurrent
transfer queue.

## Borrowed from PR #16470

Two lightweight ideas from the built-in MCP server PR were adopted:

- `paste_text` for long, code-like or non-ASCII text, using the peer's native
  paste shortcut.
- Per-call mouse `modifiers`, so a click, drag or wheel event does not depend on
  a previous `key_down`.

The rest was left out on purpose because it needs state or architecture this
single-session stdio server does not have: multiple sessions, an HTTP listener
with a bearer token, human approval and takeover, screenshot scaling,
`os_password`, and audit trails. The useful `remote_action` cases (`ctrl_alt_del`
and `lock_screen`) already work through `key_press`.

## opencode configuration

```json
{
  "mcp": {
    "servers": {
      "rustdesk": {
        "type": "local",
        "command": ["/Volumes/Project_data/Projects/rustdesk/mcp/target/release/rustdesk-mcp"]
      }
    }
  }
}
```

Set `enabled: false` on the entry when the server should not load by default.
Point `command` at the `rustdesk-mcp` binary from your own checkout; the path
above is this machine's.

## Environment

| Variable | Meaning |
|---|---|
| `RUSTDESK_MCP_ID` | ID this controller presents during login. Set it when the controlled peer uses an ID whitelist. Defaults to `rustdesk-mcp`. |

## Known limits (P1)

- One session at a time.
- No 2FA: `2FA Required` / `Wrong 2FA Code` are reported as errors.
- No "no password + remote approval": `No Password Access` is reported as an
  error with instructions to approve on the remote side and reconnect.
- The peer's current display is not switched. `display` only selects the display
  used for coordinate translation and capture; no `Misc::SwitchDisplay` is sent.
- Linux peers treat a non-modifier `key_down` as a single click.
- For CJK or other multi-byte text prefer `paste_text`; `type_text` uses
  `KeyEvent.seq`, which some peers may drop characters from.
- `paste_text` replaces the remote clipboard and does not get an acknowledgement
  from the peer. Verify the pasted text with a screenshot before submitting it.
  Line breaks are pasted unchanged, so a terminal may run them immediately.
  In terminals where Ctrl+V does not paste, use `type_text`.
- Screenshots require a peer of at least 1.4.0.
- Capturing a display other than the peer's current one adds a `CaptureDisplays`
  subscription that P1 never removes; the session keeps receiving that display's
  video frames for its lifetime.
- A connected session continuously receives the peer's video stream (it is
  parsed and dropped); this is inherent to how RustDesk serves screenshots.
- The controlled peer must have `enable-keyboard` / `enable-clipboard` turned on.
- `command_exec` needs `desktop_connect` first and requires the peer to allow
  terminal access (`enable-terminal`) and support remote command execution
  (`Features.command`). It is one-shot only: no interactive stdin, background
  jobs or session reuse; each call starts a fresh shell. Output is capped at
  256 KiB per stream.
- File tools need `desktop_connect` first and require the peer to allow file
  transfer. Up to two transfers run concurrently and further transfers stay
  `queued`; `file_transfer_state`, `file_transfer_wait` and
  `file_transfer_cancel` control them. Cancelling sends a cancel action and keeps
  the connection alive; a timed-out or protocol-desynced connection reconnects on
  the next call. Transfers are not resumed and transfer history is kept only in
  memory (100 most recent entries).
- Directory transfers recreate files but not empty subdirectories. Leftover
  `.download` / `.digest` files from an interrupted earlier transfer are not
  resumed or removed automatically.
- One-way file transfer peers reject uploads, downloads, deletes, renames and
  directory creation with `one-way-file-transfer-tip`.
- There is no CI job for `mcp/` yet; run `cd mcp && cargo test` manually.

## Roadmap

P2 adds an interactive terminal, port forwarding and remote-agent primitives
(widget tree, widget-level actions, set-of-mark screenshots) — still primitives
only. Remote one-shot command execution is available now through
`command_exec`. Business workflows and GUI exploration belong to external
skills, not to this server.
