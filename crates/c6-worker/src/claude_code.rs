//! Claude Code backend: each turn runs the official `claude` CLI headless on
//! this worker, signed in with the user's own account, and its stream-json
//! output is mapped onto carbon6 session events. Claude Code runs its own
//! agent loop and tools and keeps its own transcript, resumed by session id.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use c6_agent::{EventSink, PendingInput};
use c6_proto::{
    AssistantMessage, ContentBlock, CreateSession, Delegation, ErrorEvent, SessionEvent, SessionStarted, SubagentSpawned, TextDelta,
    ToolResult, ToolUse, TurnEndReason, TurnEnded, TurnStarted, Usage, UserMessage, content_block, ephemeral_event, session_event,
};
use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::journal::StopUnconfirmed;

/// Tool profile recorded for Claude Code sessions.
pub const PROFILE: &str = "claude_code";

/// What the log shows as a Claude Code session's system prompt.
pub const SYSTEM_PROMPT: &str = "(Claude Code's own system prompt)";

#[allow(clippy::unnecessary_cast)] // PIPE_BUF is usize on Linux and c_int on Darwin.
const ATOMIC_INPUT_LIMIT: usize = nix::libc::PIPE_BUF as usize;

#[cfg(test)]
pub(crate) fn replace_test_bin(bin: Option<PathBuf>) -> Option<PathBuf> {
    std::mem::replace(&mut *tests::BIN.lock().unwrap(), bin)
}

fn absolute_claude_bin(path: PathBuf) -> Option<PathBuf> {
    // Launchers change their working directory to the session workspace.
    // Anchor discovery to the worker's cwd without resolving symlinks.
    std::path::absolute(path).ok()
}

/// The `claude` binary: `$C6_CLAUDE_BIN`, then `PATH`, then the usual
/// install locations (services often run without the user's PATH). Returns
/// an absolute path so probing and launching use the same executable.
pub fn find_claude() -> Option<PathBuf> {
    #[cfg(test)]
    if let Some(p) = tests::BIN.lock().unwrap().clone() {
        return absolute_claude_bin(p);
    }
    if let Some(p) = std::env::var_os("C6_CLAUDE_BIN").map(PathBuf::from) {
        return absolute_claude_bin(p).filter(|p| p.is_file());
    }
    let on_path =
        std::env::var_os("PATH").into_iter().flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>()).map(|d| d.join("claude"));
    let home = dirs::home_dir();
    let usual = home.iter().flat_map(|h| [h.join(".local/bin/claude"), h.join(".claude/local/claude")]);
    on_path
        .chain(usual)
        .chain([PathBuf::from("/opt/homebrew/bin/claude"), PathBuf::from("/usr/local/bin/claude")])
        .filter_map(absolute_claude_bin)
        .find(|p| p.is_file())
}

/// What Claude Code's own subagents are mirrored into: sessions of their
/// own, read-only, under the session (docs/subagents.md §8).
pub struct Observer {
    /// The same task manager used by session inspection and the durable sink.
    pub tools: Arc<c6_tools::SessionTools>,
    pub journal: Arc<crate::journal::Journal>,
    pub link: Arc<crate::link::HeadLink>,
    /// The session running Claude Code, as it was created.
    pub session_id: String,
    /// The incarnation that launched this process; never refreshed in place.
    pub ownership_epoch: u64,
    pub spec: CreateSession,
    pub started: SessionStarted,
}

pub(crate) const OAUTH_ENV: &str = "CLAUDE_CODE_OAUTH_TOKEN";

pub(crate) fn cli_auth_env(cmd: &mut tokio::process::Command, token: &str) {
    cmd.env_remove(OAUTH_ENV);
    if !token.is_empty() {
        cmd.env(OAUTH_ENV, token).env("CLAUDE_CODE_SUBPROCESS_ENV_SCRUB", "1");
        for key in [
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_CUSTOM_HEADERS",
            "ANTHROPIC_UNIX_SOCKET",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
        ] {
            cmd.env_remove(key);
        }
    }
}

/// The secret must not become part of Launch, which is compared, debugged and
/// persisted. Only the child environment and pipe readers receive the value.
#[derive(Clone, Default)]
pub(crate) struct CliCredential {
    pub token: String,
    pub revision: String,
}

impl Observer {
    fn connection_id(&self) -> &str {
        self.spec.model.as_ref().map_or("", |m| m.connection_id.as_str())
    }

    fn credential_session_id(&self) -> &str {
        // Match model/secrets authority: the root is already on the head,
        // whereas this child's Started event may still be waiting to upload.
        self.spec.delegation.as_ref().map_or(self.session_id.as_str(), |d| d.root_session_id.as_str())
    }

    pub(crate) async fn cli_credential(&self) -> anyhow::Result<CliCredential> {
        if self.connection_id().is_empty() {
            return Ok(CliCredential::default());
        }
        let g = self.link.claude_credential(self.credential_session_id(), self.connection_id()).await?;
        Ok(CliCredential { token: g.claude_oauth_token, revision: g.claude_credential_revision })
    }

    pub(crate) async fn report_auth(&self, revision: String, success: bool) {
        if !self.connection_id().is_empty() {
            self.link
                .claude_auth(c6_proto::ClaudeAuthReport {
                    session_id: self.credential_session_id().into(),
                    connection_id: self.connection_id().into(),
                    os_user: effective_os_user().into(),
                    success,
                    credential_revision: revision,
                })
                .await;
        }
    }
}

pub(crate) fn effective_os_user() -> &'static str {
    static USER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    USER.get_or_init(|| {
        let Ok(output) = std::process::Command::new("/usr/bin/id").arg("-un").env_clear().output() else { return "unknown".into() };
        if !output.status.success() {
            return "unknown".into();
        }
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    })
}

/// Which Claude Code conversation a turn continues: Claude Code keeps its
/// own history, resumed by id. A session created on Claude Code uses its
/// carbon6 id; a session handed over to Claude Code (a switch from
/// carbon6's own loop) starts a conversation of its own at each handoff.
pub struct ClaudeConversation {
    pub id: String,
    /// It already exists (an earlier turn ran in it): `--resume`.
    pub resume: bool,
    /// What a new conversation is told first, before the inputs: a side
    /// chat's branched-from context, or a handoff's transcript.
    pub preamble: Option<String>,
}

/// Tracking succeeded, but the old group has not confirmed whole-group
/// absence. This is an ordinary retirement barrier, not a journal failure.
#[derive(Debug)]
pub(crate) struct ReplacementBlocked(Pid);

impl std::fmt::Display for ReplacementBlocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Claude Code replacement is blocked until process group {} confirms absence", self.0)
    }
}

impl std::error::Error for ReplacementBlocked {}

/// Main-chain IDs, not API message IDs or the result event's UUID. A tool
/// turn ends at its final assistant entry, not the tool-call entry.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Boundary {
    pub session_id: String,
    pub input_uuids: Vec<String>,
    pub cutoff_uuid: String,
}

/// Durable reset intent. Only an untouched intent can be abandoned safely.
/// Old session files are never removed.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Reset {
    pub command_id: String,
    pub to_seq: u64,
    pub restore_files: bool,
    pub session_id: String,
    pub fresh: bool,
    #[serde(default)]
    pub withdrawn: Vec<String>,
    /// Persisted before dispatch; cleared BEFORE stopping the old runtime.
    /// Missing on older rows means potentially destructive, never untouched.
    #[serde(default)]
    pub untouched: bool,
    /// Restore the last confirmed branch if preflight fails. Pending resets
    /// never nest: only a confirmed mapping can become this snapshot.
    #[serde(default)]
    pub previous: Option<Box<(Reset, u64)>>,
    /// A destructive failure waits for an explicit retry, not each new input.
    #[serde(default)]
    pub failure: String,
    /// Explicit retry receipts authorizing this recovery. They must survive
    /// a crash during initialization, and fail with it rather than retry again.
    #[serde(default)]
    pub retries: Vec<String>,
}

/// How long an idle process with no background tasks stays up, unless
/// the subagent-limits setting says otherwise (docs/background.md §4).
pub const IDLE: Duration = Duration::from_secs(15 * 60);
/// How long an interrupted turn has to end before its process is killed.
const INTERRUPT_GRACE: Duration = Duration::from_secs(5);
/// After you stop a turn, how long what ends or starts is taken as the
/// stop's doing rather than news for the agent (docs/background.md §4,
/// Stopping): a turn Claude Code starts by itself then is stopped too.
pub const STOP_QUIET: Duration = Duration::from_secs(5);
/// How long a closing process has to exit before it is killed.
const CLOSE_GRACE: Duration = Duration::from_secs(10);

/// What a process was started with: a turn that needs something else
/// starts a new one. The model is not here: it is switched in place.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Launch {
    /// The Claude Code conversation it runs.
    pub conversation: String,
    pub effort: Option<String>,
    /// Hooks from the head, as Claude Code settings JSON.
    pub settings: Option<String>,
    /// carbon6's guidance, added to Claude Code's system prompt
    /// (`--append-system-prompt`): the same for the life of the process, so
    /// its prompt stays cached.
    pub system_prompt: Option<String>,
    /// carbon6's tools on its MCP bridge, and those loaded up front: a
    /// process registered with others is not reused for them.
    pub tools: Vec<String>,
    /// The worker that started it: a new one starts it again (with what it
    /// passes now).
    pub worker: String,
    /// Identity of the non-secret compiler-cache environment at launch.
    /// Session secrets are never included, even when they override a default.
    /// Older held processes have no managed cache environment recorded.
    #[serde(default)]
    pub compile_cache_env_fingerprint: String,
    /// Tool schemas, MCP endpoints and prompt configuration can change while
    /// their names stay identical. Old held metadata has no fingerprint.
    #[serde(default)]
    pub spec_fingerprint: String,
    /// More arguments: the head's Ask passes `--tools ""` and
    /// `--strict-mcp-config`, so Claude Code has only carbon6's tools there
    /// (docs/ask.md §3).
    pub extra_args: Vec<String>,
    /// Claude Code's own tools it keeps (`None`: all of them, as without
    /// carbon6). With a list it gets nothing else: no other MCP server, no
    /// settings files, skills or plugins but `agents-md`, and a hook denies
    /// any other tool (docs/background.md §4, Claude Code's own tools).
    pub native: Option<Vec<String>>,
}

pub(crate) fn compile_cache_env_fingerprint(defaults: &[(String, String)]) -> String {
    if defaults.is_empty() {
        return String::new();
    }
    // Match Command's last-value-wins semantics and ignore insertion order.
    let env: std::collections::BTreeMap<_, _> = defaults.iter().map(|(key, value)| (key.as_str(), value.as_str())).collect();
    c6_core::sha256_hex(&serde_json::to_vec(&env).expect("string environment serializes"))
}

/// The built-in plugins a locked-down process keeps: `agents-md`, which
/// gives a project with no CLAUDE.md its AGENTS.md (carbon6 leaves project
/// instructions to Claude Code).
const KEPT_PLUGINS: &[&str] = &["cc-plugin-agents-md"];
/// The built-in plugins it turns off, which carbon6 has no use for: usage
/// events for plugins, and writing Claude Code mods.
const OFF_PLUGINS: &[&str] = &["telemetry@builtin", "plugin-authoring@builtin"];

/// The arguments that keep a process to `native` of Claude Code's own tools
/// and carbon6's MCP server.
fn locked_args(native: &[String]) -> Vec<String> {
    ["--tools", &native.join(","), "--strict-mcp-config", "--setting-sources", "", "--disable-slash-commands"].map(str::to_owned).to_vec()
}

/// Its settings (`--settings`): the head's hooks (`hooks`, settings JSON),
/// plus a `PreToolUse` hook on every tool that runs [`guard`] through
/// `guard_cmd`, and the built-in plugins turned off.
fn locked_settings(hooks: Option<&str>, guard_cmd: &str) -> String {
    let mut v: Value = hooks.and_then(|h| serde_json::from_str(h).ok()).unwrap_or_else(|| serde_json::json!({}));
    if !v.is_object() {
        v = serde_json::json!({});
    }
    let guard = serde_json::json!({"matcher": "*", "hooks": [{"type": "command", "command": guard_cmd, "timeout": 10}]});
    match v["hooks"]["PreToolUse"].as_array_mut() {
        Some(groups) => groups.insert(0, guard),
        None => v["hooks"]["PreToolUse"] = serde_json::json!([guard]),
    }
    let plugins = &mut v["enabledPlugins"];
    for p in OFF_PLUGINS {
        plugins[*p] = Value::Bool(false);
    }
    v.to_string()
}

/// Check native Bash against topology roles without changing tool input.
fn role_settings(settings: Option<&str>, socket: &str, session: &str) -> String {
    let mut value: Value =
        settings.and_then(|s| serde_json::from_str(s).ok()).filter(Value::is_object).unwrap_or_else(|| serde_json::json!({}));
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("c6w"));
    let exe = exe.to_string_lossy();
    let command = format!(
        "{} claude-role {} {}",
        shell_quote(exe.strip_suffix(" (deleted)").unwrap_or(&exe)),
        shell_quote(socket),
        shell_quote(session)
    );
    let hook = serde_json::json!({"matcher": "Bash", "hooks": [{"type": "command", "command": command, "timeout": 10}]});
    match value["hooks"]["PreToolUse"].as_array_mut() {
        Some(groups) => groups.push(hook),
        None => value["hooks"]["PreToolUse"] = serde_json::json!([hook]),
    }
    value["disableAllHooks"] = Value::Bool(false);
    value.to_string()
}

/// Advisory polling feedback has its own matcher and verdict.
fn polling_settings(settings: Option<&str>, command: &str) -> String {
    let mut v: Value =
        settings.and_then(|s| serde_json::from_str(s).ok()).filter(Value::is_object).unwrap_or_else(|| serde_json::json!({}));
    let hook = serde_json::json!({"matcher":"Bash", "hooks":[{"type":"command", "command":command, "timeout":10}]});
    match v["hooks"]["PreToolUse"].as_array_mut() {
        Some(groups) => groups.push(hook),
        None => v["hooks"]["PreToolUse"] = serde_json::json!([hook]),
    }
    let exe = std::env::current_exe().map(|p| p.display().to_string()).unwrap_or_else(|_| "c6w".into());
    let exe = exe.strip_suffix(" (deleted)").unwrap_or(&exe);
    let wait = serde_json::json!({"matcher":"mcp__carbon6__wait_for", "hooks":[{
        "type":"command", "command":format!("{} claude-wait", shell_quote(exe)), "timeout":10
    }]});
    match v["hooks"]["PostToolUse"].as_array_mut() {
        Some(groups) => groups.push(wait),
        None => v["hooks"]["PostToolUse"] = serde_json::json!([wait]),
    }
    v.to_string()
}

/// The successful wait's post-tool hook ends the native agentic loop, rather
/// than issuing an interrupt (which would also stop native background agents).
/// Invalid/failed subscriptions leave the turn running so it can correct them.
pub fn wait_hook(input: &str) -> Value {
    let Ok(v) = serde_json::from_str::<Value>(input) else { return serde_json::json!({}) };
    if v["hook_event_name"] == "PostToolUse"
        && v["tool_name"] == "mcp__carbon6__wait_for"
        && v["tool_response"].to_string().contains(c6_tools::subscriptions::WAIT_ACCEPTED)
        && v["tool_response"]["isError"] != true
    {
        serde_json::json!({"continue":false, "stopReason":"Waiting for a subscribed background condition; the session resumes automatically on its notice."})
    } else {
        serde_json::json!({})
    }
}

fn polling_command(root: &Path) -> String {
    let exe = std::env::current_exe().map(|p| p.display().to_string()).unwrap_or_else(|_| "c6w".into());
    let exe = exe.strip_suffix(" (deleted)").unwrap_or(&exe);
    format!("{} claude-polling {}", shell_quote(exe), shell_quote(&root.display().to_string()))
}

/// Feedback only, not a permission boundary. The private process directory
/// contains the current editable note and a create-new marker reset each turn.
/// Parallel Bash hooks therefore return the note at most once per turn.
pub fn polling_guard(root: &Path, input: &str) -> Result<(), String> {
    let Ok(v) = serde_json::from_str::<Value>(input) else { return Ok(()) };
    if v["tool_name"] != "Bash" || !v["tool_input"]["command"].as_str().is_some_and(c6_tools::subscriptions::polling_loop) {
        return Ok(());
    }
    let Ok(note) = std::fs::read_to_string(root.join("polling-note")) else { return Ok(()) };
    if std::fs::OpenOptions::new().write(true).create_new(true).open(root.join("polling-warned")).is_ok() { Err(note) } else { Ok(()) }
}

fn reset_polling(root: &Path, note: &str) -> std::io::Result<()> {
    std::fs::write(root.join("polling-note"), note)?;
    match std::fs::remove_file(root.join("polling-warned")) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// The hook command: this worker's `c6w claude-guard` with the tools it
/// allows.
fn guard_command(native: &[String]) -> String {
    let exe = std::env::current_exe().map(|p| p.display().to_string()).unwrap_or_else(|_| "c6w".into());
    // A worker updated in place still names its new binary.
    let exe = exe.strip_suffix(" (deleted)").unwrap_or(&exe);
    let mut cmd = shell_quote(exe) + " claude-guard";
    for t in native {
        cmd.push(' ');
        cmd.push_str(&shell_quote(t));
    }
    cmd
}

fn shell_quote(s: &str) -> String {
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"/._-+=:,@".contains(&b)) {
        s.to_owned()
    } else {
        format!("'{}'", s.replace('\'', r"'\''"))
    }
}

/// `c6w claude-guard`: a `PreToolUse` hook's verdict on the call in `input`
/// (the hook's JSON). `Ok` lets it run: one of `allowed`, or carbon6's
/// over MCP. `Err` is why not, which Claude Code shows the model (the hook
/// exits 2); anything it cannot read is refused, so it never fails open.
pub fn guard(allowed: &[String], input: &str) -> Result<(), String> {
    let v: Value = serde_json::from_str(input).map_err(|e| format!("carbon6 could not read this tool call ({e}), so it is not run"))?;
    let Some(name) = v["tool_name"].as_str().filter(|n| !n.is_empty()) else {
        return Err("carbon6 could not tell which tool this is, so it is not run".into());
    };
    if name.starts_with("mcp__carbon6__") || allowed.iter().any(|a| a == name) {
        return Ok(());
    }
    Err(format!(
        "{name} is not available in carbon6 sessions. Use {} or carbon6's tools (mcp__carbon6__*) instead.",
        if allowed.is_empty() { "none of Claude Code's own tools".to_owned() } else { allowed.join(", ") }
    ))
}

/// What a locked-down process has that it should not (its `system/init`):
/// its tools beyond `native` and carbon6's, other MCP servers, plugins
/// beyond those kept. Empty: as it should be.
fn unexpected(init: &Value, native: &[String]) -> Vec<String> {
    let names = |key: &str, field: Option<&str>| -> Vec<String> {
        init[key]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| match field {
                Some(f) => x[f].as_str(),
                None => x.as_str(),
            })
            .map(str::to_owned)
            .collect()
    };
    let mut out = Vec::new();
    let tools: Vec<String> = names("tools", None).into_iter().filter(|t| !t.starts_with("mcp__carbon6__") && !native.contains(t)).collect();
    if !tools.is_empty() {
        out.push(format!("tools {}", tools.join(", ")));
    }
    let servers: Vec<String> = names("mcp_servers", Some("name")).into_iter().filter(|s| s != "carbon6").collect();
    if !servers.is_empty() {
        out.push(format!("MCP servers {}", servers.join(", ")));
    }
    let plugins: Vec<String> = names("plugins", Some("name")).into_iter().filter(|p| !KEPT_PLUGINS.contains(&p.as_str())).collect();
    if !plugins.is_empty() {
        out.push(format!("plugins {}", plugins.join(", ")));
    }
    out
}

/// Where a session's process takes its input. Shared with the session's
/// actor, which can stop a background task while a turn holds the process.
pub type Stdin = Arc<tokio::sync::Mutex<Option<ClaudeInput>>>;

/// Where a process's input goes: its pipe, or the named pipe a held process
/// reads (docs/restarts.md §3).
pub enum ClaudeInput {
    Pipe(tokio::process::ChildStdin),
    Fifo(tokio::net::unix::pipe::Sender),
}

impl tokio::io::AsyncWrite for ClaudeInput {
    fn poll_write(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ClaudeInput::Pipe(p) => std::pin::Pin::new(p).poll_write(cx, buf),
            ClaudeInput::Fifo(f) => std::pin::Pin::new(f).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClaudeInput::Pipe(p) => std::pin::Pin::new(p).poll_flush(cx),
            ClaudeInput::Fifo(f) => std::pin::Pin::new(f).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClaudeInput::Pipe(p) => std::pin::Pin::new(p).poll_shutdown(cx),
            ClaudeInput::Fifo(f) => std::pin::Pin::new(f).poll_shutdown(cx),
        }
    }
}

/// A held process (docs/restarts.md §3): it runs apart from the worker,
/// reading a named pipe a keeper process holds open and writing to files,
/// so it goes on when the worker restarts and the next worker takes it up.
/// Its folder: `in` (the named pipe), `out`, `err`, `code` (its exit code,
/// once it ends), `offset` (how far its output was taken) and `meta.json`.
pub(crate) struct Held {
    dir: PathBuf,
    keeper: Pid,
    offset: Arc<std::sync::atomic::AtomicU64>,
    /// Stopped or closed on purpose: its folder goes with it.
    done: bool,
    /// Explicit rewind cleanup must kill the group even if its future is
    /// cancelled. Ordinary worker shutdown still leaves the keeper running.
    stop_on_drop: bool,
}

/// What a held process records about itself.
#[derive(serde::Serialize, serde::Deserialize)]
struct HeldMeta {
    session: String,
    conversation: String,
    pgid: i32,
    keeper: i32,
    output_root: Option<PathBuf>,
    token: Option<String>,
    #[serde(default)]
    launch: Launch,
    #[serde(default)]
    credential_revision: String,
    #[serde(default)]
    managed_cli_auth: bool,
    /// Published before maintenance input reaches the FIFO. Adoption resumes
    /// reading this exchange; an ambiguous write is never sent a second time.
    #[serde(default)]
    keep_warm: Option<WarmReply>,
}

/// Observes leader exit without taking reaping away from `Process::wait_exit`.
/// A PID lookup alone cannot distinguish our exited, unreaped child from a live
/// wrapper. A detached wrapper is no longer our child; ESRCH then proves exit.
/// This is not group absence or authority to signal any remaining descendants.
fn held_leader_exited(pid: Pid) -> bool {
    use nix::libc;
    // SAFETY: waitid initializes this valid siginfo buffer, WNOHANG never blocks,
    // and WNOWAIT leaves the exit status for the owning tokio Child to reap.
    let exited = unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        libc::waitid(libc::P_PID, pid.as_raw() as libc::id_t, &mut info, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT) == 0
            && info.si_pid() == pid.as_raw()
    };
    exited || matches!(nix::unistd::getpgid(Some(pid)), Err(nix::errno::Errno::ESRCH))
}

/// `waitid` cannot see the zombie of a wrapper inherited from another worker.
/// Call only while the recorded keeper still proves ownership of this group.
fn held_leader_zombie(pid: Pid) -> bool {
    #[cfg(target_os = "linux")]
    {
        let pid = pid.as_raw();
        let Ok(stat) = std::fs::read(format!("/proc/{pid}/stat")) else { return false };
        // The comm field can contain spaces and parentheses.
        let Some(end) = stat.iter().rposition(|&b| b == b')') else { return false };
        let mut fields = stat[end + 1..].split(|b| b.is_ascii_whitespace()).filter(|s| !s.is_empty());
        fields.next() == Some(&b"Z"[..]) && fields.nth(1).and_then(|s| std::str::from_utf8(s).ok()?.parse().ok()) == Some(pid)
    }
    #[cfg(target_os = "macos")]
    {
        use nix::libc;
        let pid = pid.as_raw();
        // SAFETY: proc_bsdinfo contains only integers and byte arrays.
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        // SAFETY: info is writable storage of the exact ABI size. A nonzero
        // arg enables zombie lookup in PROC_PIDTBSDINFO.
        let returned =
            unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 1, std::ptr::from_mut(&mut info).cast(), DARWIN_BSDINFO_SIZE) };
        darwin_zombie_member(
            returned,
            pid,
            pid,
            DarwinGroupMember {
                pid: info.pbi_pid,
                pgid: info.pbi_pgid,
                status: info.pbi_status,
                flags: info.pbi_flags,
                start_sec: info.pbi_start_tvsec,
                start_usec: info.pbi_start_tvusec,
            },
        )
        .is_some()
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = pid;
        false
    }
}

/// Follows a held process's output file from `offset`: each JSON line, with
/// where it ends; closed once its wrapper exits and all final output is read.
fn follow_held(dir: PathBuf, offset: u64, pid: Pid) -> tokio::sync::mpsc::UnboundedReceiver<(u64, Value)> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let Ok(mut f) = tokio::fs::File::open(dir.join("out")).await else { return };
        if f.seek(std::io::SeekFrom::Start(offset)).await.is_err() {
            return;
        }
        let (mut pos, mut partial, mut buf) = (offset, Vec::<u8>::new(), vec![0u8; 64 * 1024]);
        let code = dir.join("code");
        // The normal wrapper writes its code after the last output. A signal
        // can bypass that write, so also observe its actual exit (including an
        // unreaped zombie). Read once more after either proof to drain output.
        let mut last = false;
        loop {
            if tx.is_closed() {
                return;
            }
            match f.read(&mut buf).await {
                Ok(n) if n > 0 => {
                    partial.extend_from_slice(&buf[..n]);
                    while let Some(i) = partial.iter().position(|b| *b == b'\n') {
                        let line: Vec<u8> = partial.drain(..=i).collect();
                        pos += line.len() as u64;
                        let text = String::from_utf8_lossy(&line);
                        if text.trim().is_empty() {
                            continue;
                        }
                        match serde_json::from_str::<Value>(text.trim()) {
                            Ok(v) => {
                                if tx.send((pos, v)).is_err() {
                                    return;
                                }
                            }
                            Err(_) if auth_error_text(&text) => {
                                let _ = tx.send((pos, serde_json::json!({"type":"c6_cli_auth_failure"})));
                            }
                            Err(_) => warn!(line = %text.chars().take(200).collect::<String>(), "non-JSON output from claude"),
                        }
                    }
                }
                Ok(_) if last => return,
                Ok(_) if code.exists() || held_leader_exited(pid) => last = true,
                Ok(_) => tokio::time::sleep(Duration::from_millis(25)).await,
                Err(_) => return,
            }
        }
    });
    rx
}

/// Writes one stream-json line.
async fn write_line(stdin: &Stdin, v: &Value) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut guard = stdin.lock().await;
    let Some(w) = guard.as_mut() else { return Err(std::io::ErrorKind::BrokenPipe.into()) };
    let mut line = v.to_string();
    line.push('\n');
    w.write_all(line.as_bytes()).await?;
    w.flush().await
}

/// Asks the process to stop one of its background tasks (the CLI's id).
pub async fn stop_task(stdin: &Stdin, task_id: &str) -> std::io::Result<()> {
    write_line(stdin, &serde_json::json!({"type": "control_request", "request_id": uuid::Uuid::now_v7().to_string(), "request": {"subtype": "stop_task", "task_id": task_id}})).await
}

/// What joins a running turn: inputs to write, and inputs written already
/// to deliver now (Send now on a message with the agent), by command id.
#[derive(Default)]
pub struct Joining {
    pub inputs: Vec<PendingInput>,
    pub now: Vec<String>,
}

/// A Send now the process was asked for: its request, and the turn it
/// was asked in.
struct SendNow {
    request_id: String,
    turn: u64,
}

/// An input written to the process, until Claude Code takes it.
struct Written {
    uuid: String,
    input: PendingInput,
    /// Its `UserMessage` is in the log already (it started the turn).
    recorded: bool,
    /// While joining this turn, it may be promoted once to Send now.
    auto_now: Option<u64>,
}

/// How a turn on the process ended.
#[derive(Debug, PartialEq, Eq)]
pub struct TurnEnd {
    /// `None`: no turn started (nothing was logged).
    pub reason: Option<TurnEndReason>,
    /// The process is still up.
    pub alive: bool,
    /// `--resume` failed because Claude Code has no such conversation yet.
    pub no_conversation: bool,
    /// Authentication errors are consumed before publishing CLI content. The
    /// turn owner decides whether to restart and retry or publish a safe error.
    pub auth_failed: bool,
}

/// A session's Claude Code process (docs/background.md §4). It stays up
/// between turns, so input reaches a running turn, background tasks
/// outlive the turn that started them, and a task that ends while the
/// session is idle wakes the agent: the CLI starts a turn of its own.
pub(crate) struct Process {
    /// Its process, when this worker started it (a held one taken up after
    /// a restart is no child of this worker's).
    child: Option<tokio::process::Child>,
    stdin: Stdin,
    /// Its stdout, a JSON value per line with where it ends in a held
    /// process's output file; closed when it exits.
    lines: tokio::sync::mpsc::UnboundedReceiver<(u64, Value)>,
    held: Option<Held>,
    stderr: Option<tokio::task::JoinHandle<String>>,
    cli_credential_revision: String,
    managed_cli_auth: bool,
    pgid: Option<Pid>,
    launch: Launch,
    /// Started with `--resume`.
    resumed: bool,
    /// A Rewind handshake selected this conversation in memory. It may not
    /// be available to a different process until Claude has saved it.
    initialized_reset: bool,
    model: String,
    mapper: Mapper,
    /// Inputs written that Claude Code has not taken yet, oldest first.
    unconfirmed: std::collections::VecDeque<Written>,
    /// A line read while idle that begins a turn.
    pending: Option<Value>,
    /// Maintenance replies are held until known to be just an acknowledgement.
    keep_warm: Option<WarmReply>,
    /// If maintenance starts real work, replay its buffered output normally.
    warm_lines: std::collections::VecDeque<Value>,
    warm_work: bool,
    /// Background-task notifications since the last turn ended.
    notified: Vec<(String, c6_proto::TaskNotice)>,
    /// SDK task ids are not session ids. Keep their structured labels separately.
    task_labels: HashMap<String, (String, String)>,
    /// Tasks Claude Code's subagents own: their ends are theirs to hear.
    subagent_tasks: HashSet<String>,
    /// Its own tasks that ended while no turn ran, as notices for the agent
    /// ([`Process::take_unwoken`]), and when to deliver them if Claude Code
    /// hasn't started a turn for them by itself.
    unwoken: Vec<(String, c6_proto::TaskNotice)>,
    wake_due: Option<tokio::time::Instant>,
    /// A terminal update can precede the native reply it triggers. An empty
    /// output queue alone is not a quiet replacement boundary in that gap.
    native_reply_pending: bool,
    /// You stopped its last turn: until when a turn it starts by itself is
    /// taken as the stop's doing (`None` once one of its tasks ends on its
    /// own: a turn then is for that).
    after_stop: Option<tokio::time::Instant>,
    /// The turn about to run is one it started by itself right after your
    /// stop: it is stopped as it begins.
    quiet: bool,
    /// The last turn was such a one, stopped before the model said
    /// anything: it logged the notices it was for, but no turn.
    unshown: bool,
    /// Where it runs and where Claude Code keeps its transcripts
    /// ([`transcripts_root`]): the only place the text of a notice it starts
    /// a turn for is written (its stream doesn't carry it).
    cwd: PathBuf,
    transcripts: Option<PathBuf>,
    /// The last message of the main conversation it showed (a `user` or
    /// `assistant` line's uuid, as in its transcript), and the tasks it
    /// reported ended during the running turn.
    last_uuid: Option<String>,
    boundary: Boundary,
    turn_tasks: Vec<(String, String)>,
    /// Of the turn you stopped: its last message, when it ended, and the
    /// tasks it reported ended (to find, or else name, what it queued).
    stop_mark: Option<StopMark>,
    /// When its last turn ended, it last wrote between turns, or it started.
    idle_since: tokio::time::Instant,
    /// An idle state closed the last turn before its optional result.
    ended_on_idle: bool,
    /// A Send now it hasn't answered yet.
    send_now: Option<SendNow>,
    /// It answered a Send now without saying how it took it (an older
    /// Claude Code, which may have stopped the whole turn): said once.
    old_send_now: bool,
    /// Its `system/init` was checked against what it was allowed (once).
    checked_init: bool,
    registration: Option<crate::mcp_bridge::Registration>,
    /// Where its process group is recorded while it runs, so a worker that
    /// starts after a crash can stop it ([`sweep_orphans`]).
    pidfile: Option<PathBuf>,
    _output_root: Option<OutputRoot>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct WarmReply {
    uuid: String,
    lines: std::collections::VecDeque<Value>,
    text: String,
    /// Output safely represented by this snapshot, rather than just read.
    offset: u64,
    /// Restore the existing registry, not a second registry or restarted work.
    native_tasks: Vec<Value>,
    task_labels: HashMap<String, (String, String)>,
    subagent_tasks: HashSet<String>,
    /// The receipt is durable before any usage append. On adoption, the
    /// session journal after this seq is authoritative for billed usage.
    #[serde(default)]
    accounting_start_seq: Option<u64>,
    #[serde(default)]
    usages_logged: usize,
    /// A terminal result can have been read while accounting was unfinished.
    #[serde(default)]
    pending_result: Option<Value>,
    /// After unexpected work, lines remains a durable normal-turn replay
    /// queue until each frame's transcript/tool handling has completed.
    #[serde(default)]
    converted: bool,
    #[serde(default)]
    request_started_ms: i64,
}

impl Drop for Process {
    fn drop(&mut self) {
        // A held one goes on without this worker; the next takes it up
        // (docs/restarts.md §3).
        if let Some(h) = &self.held
            && !h.done
        {
            if !h.stop_on_drop {
                return;
            }
            if let Some(pg) = self.pgid
                && (keeper_holds_fifo(h.keeper, pg, &h.dir) || is_claude_for(pg.as_raw(), &self.launch.conversation))
            {
                let _ = killpg(pg, Signal::SIGKILL);
            }
        }
        // Its background tasks are in its process group: none outlive it.
        if let (Some(Ok(None)), Some(pg)) = (self.child.as_mut().map(|c| c.try_wait()), self.pgid) {
            let _ = killpg(pg, Signal::SIGKILL);
        }
        if let Some(p) = &self.pidfile {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Stops the Claude Code processes a previous worker left running (it
/// crashed, so their input closed and nobody reads them), from the records
/// in `dir`. A record whose process is gone, or is now some other program,
/// is only removed.
pub async fn sweep_orphans(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_some_and(|e| e == "pid")
            && let Some((pgid, conversation)) = std::fs::read_to_string(&path).ok().and_then(|s| {
                let mut lines = s.lines();
                Some((lines.next()?.trim().parse::<i32>().ok()?, lines.next()?.trim().to_owned()))
            })
            && pgid > 0
            && is_claude_for(pgid, &conversation)
        {
            warn!(pgid, %conversation, "stopping a Claude Code process left by the previous worker");
            let pg = Pid::from_raw(pgid);
            let _ = killpg(pg, Signal::SIGINT);
            for _ in 0..30 {
                if nix::sys::signal::kill(pg, None).is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let _ = killpg(pg, Signal::SIGKILL);
        }
        let _ = std::fs::remove_file(&path);
    }
}

/// The group leader is either the CLI or its keeper wrapper. Inspect argv,
/// not a substring of the shell's command text: both must carry an actual
/// conversation option. A reused PID is never signal authority.
fn is_claude_for(pid: i32, conversation: &str) -> bool {
    if pid <= 0 || nix::unistd::getpgid(Some(Pid::from_raw(pid))).ok() != Some(Pid::from_raw(pid)) {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        let Ok(data) = std::fs::read(format!("/proc/{pid}/cmdline")) else { return false };
        let Ok(args) = std::str::from_utf8(&data) else { return false };
        claude_args_for(&args.split('\0').filter(|a| !a.is_empty()).collect::<Vec<_>>(), conversation)
    }
    #[cfg(target_os = "macos")]
    {
        darwin_process_args(pid)
            .ok()
            .and_then(|data| darwin_procargs(&data).map(|args| claude_args_for(&args, conversation)))
            .unwrap_or(false)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let Ok(out) = std::process::Command::new("ps").args(["-ww", "-o", "args=", "-p", &pid.to_string()]).output() else { return false };
        let line = String::from_utf8_lossy(&out.stdout);
        out.status.success() && claude_args_for(&line.split_whitespace().collect::<Vec<_>>(), conversation)
    }
}

/// Preserve argument boundaries rather than inspecting ps's display string.
#[cfg(target_os = "macos")]
fn darwin_process_args(pid: i32) -> anyhow::Result<Vec<u8>> {
    use nix::libc;
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
    let mut size = 0;
    // SAFETY: mib and size are writable; a null output queries its size.
    if unsafe { libc::sysctl(mib.as_mut_ptr(), 3, std::ptr::null_mut(), &mut size, std::ptr::null_mut(), 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    anyhow::ensure!(size > 0 && size <= 16 * 1024 * 1024, "Invalid Darwin process argument size: {size}");
    let mut data = vec![0u8; size];
    // SAFETY: data has size writable bytes; sysctl reports bytes written.
    if unsafe { libc::sysctl(mib.as_mut_ptr(), 3, data.as_mut_ptr().cast(), &mut size, std::ptr::null_mut(), 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    anyhow::ensure!(size <= data.len(), "Oversized Darwin process argument reply: {size}");
    data.truncate(size);
    Ok(data)
}

/// Darwin returns argc, a NUL-terminated exec path, NUL padding, then argc
/// NUL-terminated arguments. Do not read options from the environment after it.
#[cfg(any(target_os = "macos", test))]
fn darwin_procargs(data: &[u8]) -> Option<Vec<&str>> {
    let argc = usize::try_from(i32::from_ne_bytes(data.get(..4)?.try_into().ok()?)).ok()?;
    let mut rest = data.get(4..)?;
    if argc == 0 || argc > rest.len() {
        return None;
    }
    rest = rest.get(rest.iter().position(|b| *b == 0)? + 1..)?;
    rest = rest.get(rest.iter().position(|b| *b != 0)?..)?;
    let mut args = Vec::with_capacity(argc);
    for _ in 0..argc {
        let end = rest.iter().position(|b| *b == 0)?;
        args.push(std::str::from_utf8(&rest[..end]).ok()?);
        rest = &rest[end + 1..];
    }
    Some(args)
}

/// Signal-zero probe, with Darwin's zombie-only groups treated as stopped.
/// EPERM alone is never absence: it can also mean inaccessible live members.
/// This does not confer ownership or authorize any signal to a saved PGID.
fn group_probe(pg: Pid) -> nix::Result<()> {
    group_probe_with_detail(pg).0
}

/// Keep the disposition and diagnostics from the same observation together.
/// In particular, an error reporter must not repeat a racy absence proof.
fn group_probe_with_detail(pg: Pid) -> (nix::Result<()>, Option<String>) {
    #[cfg(target_os = "macos")]
    {
        let observation = darwin_group_observation(pg);
        (observation.result, observation.detail)
    }
    #[cfg(not(target_os = "macos"))]
    {
        (killpg(pg, None), None)
    }
}

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DarwinGroupFailure {
    Progress,
    Refusal,
}

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug)]
struct DarwinGroupObservation {
    result: nix::Result<()>,
    detail: Option<String>,
    failure: DarwinGroupFailure,
}

#[cfg(target_os = "macos")]
fn darwin_group_observation(pg: Pid) -> DarwinGroupObservation {
    let result = killpg(pg, None);
    darwin_group_observe(result, || {
        if pg.as_raw() > 0 {
            darwin_group_stopped_with_detail(pg.as_raw())
        } else {
            (false, DarwinGroupFailure::Refusal, vec![format!("nonpositive PGID {pg}; no absence proof attempted")])
        }
    })
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_observe(
    result: nix::Result<()>,
    proof: impl FnOnce() -> (bool, DarwinGroupFailure, Vec<String>),
) -> DarwinGroupObservation {
    let mut failure = DarwinGroupFailure::Refusal;
    let (result, detail) = darwin_group_probe_with_detail(result, || {
        let (stopped, observed_failure, observations) = proof();
        failure = observed_failure;
        (stopped, observations)
    });
    DarwinGroupObservation { result, detail, failure }
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_probe(result: nix::Result<()>, stopped: impl FnOnce() -> bool) -> nix::Result<()> {
    if result == Err(nix::errno::Errno::EPERM) && stopped() { Err(nix::errno::Errno::ESRCH) } else { result }
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_probe_with_detail(
    result: nix::Result<()>,
    stopped: impl FnOnce() -> (bool, Vec<String>),
) -> (nix::Result<()>, Option<String>) {
    let raw = match result {
        Ok(()) => "Darwin group signal-zero: Ok/live".to_owned(),
        Err(error) => format!("Darwin group signal-zero: Err({error:?}) errno={}", error as i32),
    };
    let mut detail = Some(raw.clone());
    let result = darwin_group_probe(result, || {
        let (stopped, observations) = stopped();
        let disposition = if stopped { "confirmed" } else { "refused" };
        detail = Some(format!("{raw}; Darwin group absence proof {disposition}: {}", observations.join("; ")));
        stopped
    });
    (result, detail)
}

// XNU's listpids allocates min(nprocs + 20, supplied slots) *before* taking
// proc_list_lock. Supplying at most 20 slots guarantees that a short response
// is complete even if the global process count grows before that lock. A full
// buffer is ambiguous and must retain the barrier, even for all-zombie groups.
#[cfg(any(target_os = "macos", test))]
const DARWIN_GROUP_SLOTS: usize = 20;
#[cfg(any(target_os = "macos", test))]
const DARWIN_BSDINFO_SIZE: i32 = 136;
// XNU bsd/sys/proc_info.h: PROC_FLAG_INEXIT. libc exports pbi_flags but
// does not expose this constant (checked against the pinned libc 0.2.190).
#[cfg(any(target_os = "macos", test))]
const DARWIN_PROC_FLAG_INEXIT: u32 = 4;

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct DarwinGroupMember {
    pid: u32,
    pgid: u32,
    status: u32,
    flags: u32,
    start_sec: u64,
    start_usec: u64,
}

#[cfg(any(target_os = "macos", test))]
#[derive(Debug)]
enum DarwinGroupSnapshot {
    Complete(Vec<DarwinGroupMember>),
    Reaped,
    Refused,
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_missing_member(returned: i32, error: i32) -> DarwinGroupSnapshot {
    if returned == 0 && error == nix::errno::Errno::ESRCH as i32 { DarwinGroupSnapshot::Reaped } else { DarwinGroupSnapshot::Refused }
}

/// Progress is only permission for another observation, never absence proof.
/// Complete snapshots contain only validated zombies or INEXIT members.
#[cfg(any(target_os = "macos", test))]
fn darwin_group_failure(snapshots: &[DarwinGroupSnapshot]) -> DarwinGroupFailure {
    use DarwinGroupSnapshot::{Complete, Reaped};
    match snapshots {
        [Complete(members)]
            if members.iter().any(|member| member.status != 5)
                && members.iter().all(|member| member.status == 5 || darwin_member_exiting(member)) =>
        {
            DarwinGroupFailure::Progress
        }
        [Reaped] | [Complete(_), Reaped] => DarwinGroupFailure::Progress,
        [Complete(first), Complete(second)] if second.len() < first.len() && second.iter().all(|member| first.contains(member)) => {
            DarwinGroupFailure::Progress
        }
        _ => DarwinGroupFailure::Refusal,
    }
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_pids(returned: i32, error: i32, buffer: &[i32]) -> Option<Vec<i32>> {
    let bytes = usize::try_from(returned).ok()?;
    let width = std::mem::size_of::<i32>();
    // libproc maps syscall failures to zero, just like an empty successful
    // response. Its caller must clear and capture errno around every call.
    if error != 0 || buffer.len() != DARWIN_GROUP_SLOTS || bytes >= std::mem::size_of_val(buffer) || bytes % width != 0 {
        return None;
    }
    let mut pids = buffer[..bytes / width].to_vec();
    pids.sort_unstable();
    if pids.iter().any(|pid| *pid <= 0) || pids.windows(2).any(|pair| pair[0] == pair[1]) {
        return None;
    }
    Some(pids)
}

#[cfg(any(target_os = "macos", test))]
fn darwin_zombie_member(returned: i32, pid: i32, pg: i32, member: DarwinGroupMember) -> Option<DarwinGroupMember> {
    const SZOMB: u32 = 5;
    (returned == DARWIN_BSDINFO_SIZE
        && pid > 0
        && pg > 0
        && member.pid == pid as u32
        && member.pgid == pg as u32
        && member.status == SZOMB
        && member.start_sec > 0
        && member.start_usec < 1_000_000)
        .then_some(member)
}

#[cfg(any(target_os = "macos", test))]
fn darwin_member_exiting(member: &DarwinGroupMember) -> bool {
    (1..5).contains(&member.status) && member.flags & DARWIN_PROC_FLAG_INEXIT != 0
}

#[cfg(any(target_os = "macos", test))]
fn darwin_observed_member(returned: i32, error: i32, pid: i32, pg: i32, member: DarwinGroupMember) -> Option<DarwinGroupMember> {
    if error != 0 {
        return None;
    }
    if member.status == 5 {
        return darwin_zombie_member(returned, pid, pg, member);
    }
    (returned == DARWIN_BSDINFO_SIZE
        && pid > 0
        && pg > 0
        && member.pid == pid as u32
        && member.pgid == pg as u32
        && member.start_sec > 0
        && member.start_usec < 1_000_000
        && darwin_member_exiting(&member))
    .then_some(member)
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_record_member(snapshot: &mut DarwinGroupSnapshot, returned: i32, error: i32, parsed: &Option<DarwinGroupMember>) {
    if let Some(member) = parsed {
        if let DarwinGroupSnapshot::Complete(members) = snapshot {
            members.push(member.clone());
        }
    } else if matches!(snapshot, DarwinGroupSnapshot::Refused)
        || matches!(darwin_group_missing_member(returned, error), DarwinGroupSnapshot::Refused)
    {
        *snapshot = DarwinGroupSnapshot::Refused;
    } else {
        *snapshot = DarwinGroupSnapshot::Reaped;
    }
}

#[cfg(any(target_os = "macos", test))]
fn darwin_group_snapshots_stopped(
    mut list: impl FnMut() -> Option<Vec<i32>>,
    mut member: impl FnMut(i32) -> Option<DarwinGroupMember>,
) -> bool {
    let mut snapshot = || {
        let pids = list()?;
        let mut members = Vec::with_capacity(pids.len());
        let mut complete = true;
        // Do not let INEXIT or a reaped member hide another live member or
        // hard error later in this complete PID list. Refusal dominates.
        for pid in pids {
            if let Some(observed) = member(pid) {
                members.push(observed);
            } else {
                complete = false;
            }
        }
        complete.then_some(members)
    };
    let Some(first) = snapshot() else { return false };
    if first.iter().any(|member| member.status != 5) {
        return false;
    }
    // A live member could fork after enumeration and then become a zombie.
    // Repeat the complete enumeration and status/identity checks; a changed
    // membership, PID reuse, lookup error, or live member keeps the barrier.
    snapshot().is_some_and(|second| second.iter().all(|member| member.status == 5) && first == second)
}

#[cfg(target_os = "macos")]
fn darwin_group_stopped_with_detail(pg: i32) -> (bool, DarwinGroupFailure, Vec<String>) {
    use nix::libc;
    const PROC_PGRP_ONLY: u32 = 2;
    const _: () = assert!(std::mem::size_of::<libc::proc_bsdinfo>() == DARWIN_BSDINFO_SIZE as usize);
    const _: () = assert!(libc::SZOMB == 5);
    let observations = std::cell::RefCell::new(Vec::new());
    let snapshots = std::cell::RefCell::new(Vec::new());
    let stopped = darwin_group_snapshots_stopped(
        || {
            let mut pids = [0i32; DARWIN_GROUP_SLOTS];
            nix::errno::Errno::clear();
            // SAFETY: pids is aligned writable storage of the supplied size.
            let returned =
                unsafe { libc::proc_listpids(PROC_PGRP_ONLY, pg as u32, pids.as_mut_ptr().cast(), std::mem::size_of_val(&pids) as i32) };
            let error = nix::errno::Errno::last_raw();
            let parsed = darwin_group_pids(returned, error, &pids);
            let mut snapshots = snapshots.borrow_mut();
            snapshots.push(if parsed.is_some() { DarwinGroupSnapshot::Complete(Vec::new()) } else { DarwinGroupSnapshot::Refused });
            observations.borrow_mut().push(format!(
                "snapshot {} list: pgid={pg} bytes={returned}/{} errno={error} ({}) raw_pids={pids:?} parsed={parsed:?}{}",
                snapshots.len(),
                std::mem::size_of_val(&pids),
                nix::errno::Errno::from_raw(error),
                if returned >= std::mem::size_of_val(&pids) as i32 { " saturated/truncation unknown" } else { "" }
            ));
            parsed
        },
        |pid| {
            // SAFETY: proc_bsdinfo contains only integers and byte arrays.
            let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
            // Nonzero arg explicitly enables zombie lookup in PROC_PIDTBSDINFO.
            nix::errno::Errno::clear();
            // SAFETY: info has the exact ABI size asserted above and is writable.
            let returned =
                unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 1, std::ptr::from_mut(&mut info).cast(), DARWIN_BSDINFO_SIZE) };
            let error = nix::errno::Errno::last_raw();
            let raw = DarwinGroupMember {
                pid: info.pbi_pid,
                pgid: info.pbi_pgid,
                status: info.pbi_status,
                flags: info.pbi_flags,
                start_sec: info.pbi_start_tvsec,
                start_usec: info.pbi_start_tvusec,
            };
            let parsed = darwin_observed_member(returned, error, pid, pg, raw.clone());
            let refusal = if error != 0 || returned != DARWIN_BSDINFO_SIZE {
                "unreadable/incorrect BSD info size"
            } else if raw.pid != pid as u32 || raw.pgid != pg as u32 {
                "PID/PGID identity mismatch"
            } else if raw.status != 5 && !darwin_member_exiting(&raw) {
                "non-zombie/live status without valid INEXIT"
            } else if raw.start_sec == 0 || raw.start_usec >= 1_000_000 {
                "invalid start identity"
            } else {
                "none"
            };
            let mut snapshots = snapshots.borrow_mut();
            observations.borrow_mut().push(format!(
                "snapshot {} member: requested_pid={pid} expected_pgid={pg} bytes={returned}/{DARWIN_BSDINFO_SIZE} errno={error} ({}) raw={raw:?} flags={} accepted={} refusal={refusal}",
                snapshots.len(),
                nix::errno::Errno::from_raw(error),
                raw.flags,
                parsed.is_some()
            ));
            if let Some(snapshot) = snapshots.last_mut() {
                darwin_group_record_member(snapshot, returned, error, &parsed);
            }
            parsed
        },
    );
    let mut observations = observations.into_inner();
    let snapshots = snapshots.into_inner();
    let failure = darwin_group_failure(&snapshots);
    if !stopped {
        observations.push(match snapshots.as_slice() {
            [DarwinGroupSnapshot::Refused, ..] => "first snapshot rejected: enumeration or member response above".into(),
            [DarwinGroupSnapshot::Complete(_), DarwinGroupSnapshot::Refused] => {
                "second snapshot rejected: enumeration or member response above".into()
            }
            [DarwinGroupSnapshot::Complete(first), DarwinGroupSnapshot::Complete(second)] => {
                format!("snapshot identities/membership differ (possible reap or PID reuse): first={first:?} second={second:?}")
            }
            [DarwinGroupSnapshot::Complete(members)] => format!("complete group contains INEXIT members, never absence: {members:?}"),
            [DarwinGroupSnapshot::Reaped] | [DarwinGroupSnapshot::Complete(_), DarwinGroupSnapshot::Reaped] => {
                "listed member lookup returned zero bytes with ESRCH; no absence proof".into()
            }
            _ => "incomplete snapshot observations".into(),
        });
        observations.push(format!("classification={failure:?}; stopped=false"));
    }
    (stopped, failure, observations)
}

fn claude_args_for(args: &[&str], conversation: &str) -> bool {
    let claude_program = |arg: &str| {
        let path = Path::new(arg);
        path.file_name().and_then(|s| s.to_str()).is_some_and(|s| s == "claude" || s.starts_with("claude-"))
            || path.components().any(|c| matches!(c.as_os_str().to_str(), Some("claude" | "claude-code")))
    };
    let options =
        match args {
            [_, "-c", r#""$@"; echo $? > "$C6_HELD_CODE""#, "sh", program, options @ ..] if claude_program(program) => options,
            [program, options @ ..] if claude_program(program) => options,
            [interpreter, program, options @ ..]
                if Path::new(interpreter).file_name().and_then(|s| s.to_str()).is_some_and(|s| {
                    matches!(s, "sh" | "bash" | "node" | "nodejs" | "python" | "python3") || s.starts_with("python3.")
                }) && claude_program(program) =>
            {
                options
            }
            _ => return false,
        };
    !conversation.is_empty() && options.windows(2).any(|a| matches!(a[0], "--resume" | "--session-id") && a[1] == conversation)
}

/// The keeper's open FIFO is stronger evidence than a saved PID: it still
/// belongs to this exact runtime even after the CLI/group leader has exited.
fn keeper_holds_fifo(keeper: Pid, pgid: Pid, dir: &Path) -> bool {
    if keeper.as_raw() <= 0 || nix::unistd::getpgid(Some(keeper)).ok() != Some(pgid) {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let Ok(fifo) = std::fs::metadata(dir.join("in")) else { return false };
        let Ok(open) = std::fs::metadata(format!("/proc/{}/fd/3", keeper.as_raw())) else { return false };
        fifo.file_type().is_fifo() && (fifo.dev(), fifo.ino()) == (open.dev(), open.ino())
    }
    #[cfg(target_os = "macos")]
    {
        use nix::libc;
        const PROC_PIDFDVNODEPATHINFO: libc::c_int = 2; // <sys/proc_info.h>
        // SAFETY: these repr(C) records contain only integers and arrays of
        // integers, including libc's vnode_info_path; all-zero is valid.
        let mut info: DarwinVnodeFdInfoWithPath = unsafe { std::mem::zeroed() };
        // SAFETY: info is aligned, writable storage of precisely the size
        // required by PROC_PIDFDVNODEPATHINFO. Never trust a short/error reply.
        let returned = unsafe {
            libc::proc_pidfdinfo(
                keeper.as_raw(),
                3,
                PROC_PIDFDVNODEPATHINFO,
                std::ptr::from_mut(&mut info).cast(),
                std::mem::size_of::<DarwinVnodeFdInfoWithPath>() as libc::c_int,
            )
        };
        let stat = &info.pvip.vip_vi.vi_stat;
        // libc represents char[MAXPATHLEN] as [[c_char; 32]; 32]. Preserve
        // raw pathname bytes rather than assuming UTF-8 or display escaping.
        let path = info.pvip.vip_path.map(|row| row.map(|b| b as u8));
        darwin_vnode_fifo(returned, stat.vst_dev, stat.vst_ino, stat.vst_mode, path.as_flattened(), &dir.join("in"))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = dir;
        false
    }
}

// libc exposes the function and inner vnode records, but not these two
// enclosing records. Layout: Apple's <sys/proc_info.h> proc_fileinfo and
// vnode_fdinfowithpath (also unchanged in Sonoma's xnu-10063.121.3).
#[cfg(target_os = "macos")]
#[repr(C)]
struct DarwinProcFileInfo {
    fi_openflags: u32,
    fi_status: u32,
    fi_offset: nix::libc::off_t,
    fi_type: i32,
    fi_guardflags: u32,
}

#[cfg(target_os = "macos")]
#[repr(C)]
struct DarwinVnodeFdInfoWithPath {
    pfi: DarwinProcFileInfo,
    pvip: nix::libc::vnode_info_path,
}

#[cfg(any(target_os = "macos", test))]
const DARWIN_VNODE_FDINFO_SIZE: usize = 1200;
#[cfg(any(target_os = "macos", test))]
const DARWIN_VNODE_PATH_SIZE: usize = 1024;

#[cfg(target_os = "macos")]
const _: () = {
    assert!(std::mem::size_of::<DarwinProcFileInfo>() == 24);
    assert!(std::mem::offset_of!(DarwinVnodeFdInfoWithPath, pvip) == 24);
    assert!(std::mem::size_of::<DarwinVnodeFdInfoWithPath>() == DARWIN_VNODE_FDINFO_SIZE);
    assert!(nix::libc::MAXPATHLEN as usize == DARWIN_VNODE_PATH_SIZE);
};

/// Decode the kernel's fixed-size C pathname without losing non-UTF-8 bytes.
#[cfg(any(target_os = "macos", test))]
fn darwin_vnode_path(path: &[u8]) -> Option<&Path> {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    if path.len() != DARWIN_VNODE_PATH_SIZE {
        return None;
    }
    let end = path.iter().position(|b| *b == 0)?;
    let path = Path::new(OsStr::from_bytes(&path[..end]));
    path.is_absolute().then_some(path)
}

const HELD_STUB_GRACE: Duration = Duration::from_secs(300);

fn open_held_metadata(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    // Open nonblocking before checking the descriptor: even if an entry is
    // replaced concurrently, opening a FIFO must not stall the scan.
    let file = std::fs::OpenOptions::new().read(true).custom_flags(nix::libc::O_NONBLOCK | nix::libc::O_NOFOLLOW).open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Held Claude Code metadata is not a regular file"));
    }
    Ok(file)
}

fn read_held_metadata(path: &Path) -> std::io::Result<HeldMeta> {
    serde_json::from_reader(std::io::BufReader::new(open_held_metadata(path)?)).map_err(std::io::Error::other)
}

fn held_metadata_for_scan(dir: &Path) -> Option<HeldMeta> {
    let path = dir.join("meta.json");
    match read_held_metadata(&path) {
        Ok(meta) => Some(meta),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            warn!(path = %path.display(), %error, "ignoring invalid or unreadable held Claude Code metadata");
            None
        }
    }
}

/// Garbage-collect only unpublished launch remnants, never a recoverable or
/// retired runtime. Unknown contents, inspection failures and recent writes
/// all leave the directory alone. This is not evidence for signalling a PID.
fn prune_held_stub(dir: &Path, now: std::time::SystemTime) -> bool {
    prune_held_stub_with(dir, now, held_fifo_has_no_users)
}

fn prune_held_stub_with(dir: &Path, now: std::time::SystemTime, fifo_unused: impl FnOnce(u64, u64) -> bool) -> bool {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    type FileStamp = (u64, u64, i64, i64);
    type StubSnapshot = (Vec<(PathBuf, FileStamp)>, Option<std::fs::Metadata>);

    fn stamp(m: &std::fs::Metadata) -> FileStamp {
        (m.dev(), m.ino(), m.ctime(), m.ctime_nsec())
    }

    fn snapshot(dir: &Path, now: std::time::SystemTime) -> Option<StubSnapshot> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        // SAFETY: geteuid takes no arguments and cannot fail.
        let uid = unsafe { nix::libc::geteuid() };
        let old = |m: &std::fs::Metadata| {
            m.uid() == uid && m.modified().ok().and_then(|t| now.duration_since(t).ok()).is_some_and(|age| age >= HELD_STUB_GRACE)
        };
        let meta = std::fs::symlink_metadata(dir).ok()?;
        if !meta.is_dir() || !old(&meta) {
            return None;
        }
        let mut entries = vec![(dir.to_owned(), stamp(&meta))];
        let mut fifo = None;
        let mut reserved = false;
        let mut has_output = false;
        for entry in std::fs::read_dir(dir).ok()? {
            let entry = entry.ok()?;
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path).ok()?;
            if !old(&meta) {
                return None;
            }
            match entry.file_name().to_str()? {
                "in" if meta.file_type().is_fifo() && meta.mode() & 0o777 == 0o600 && meta.nlink() == 1 => fifo = Some(meta.clone()),
                "out" | "err" if meta.is_file() && meta.len() == 0 => has_output = true,
                "meta.json" | "meta.next" if meta.is_file() => {
                    let reader = std::io::BufReader::new(open_held_metadata(&path).ok()?);
                    match serde_json::from_reader::<_, HeldMeta>(reader) {
                        Ok(meta) => {
                            if meta.pgid != 0 || meta.keeper != 0 {
                                return None;
                            }
                            reserved = true;
                        }
                        Err(error) if error.is_io() => return None,
                        Err(_) => (),
                    }
                }
                _ => return None,
            }
            entries.push((path, stamp(&meta)));
        }
        // Identity is published before mkfifo. A zero-PGID reservation with
        // no runtime files therefore never spawned; once the FIFO exists,
        // a crash may have preceded publication of a real process's PGID.
        if reserved && (fifo.is_some() || has_output) {
            return None;
        }
        entries.sort_unstable();
        Some((entries, fifo))
    }

    let Some((before, fifo)) = snapshot(dir, now) else { return false };
    if let Some(fifo) = fifo {
        // Try a nonblocking write-only open without writing anything. ENXIO
        // proves no reader (including one outside our process visibility).
        // Inspect descriptor tables for writer-only opens as well.
        use std::os::unix::fs::OpenOptionsExt;
        if !matches!(
            std::fs::OpenOptions::new().write(true).custom_flags(nix::libc::O_NONBLOCK | nix::libc::O_NOFOLLOW).open(dir.join("in")),
            Err(e) if e.raw_os_error() == Some(nix::libc::ENXIO)
        ) || !fifo_unused(fifo.dev(), fifo.ino())
        {
            return false;
        }
        if !std::fs::symlink_metadata(dir.join("in"))
            .is_ok_and(|m| m.file_type().is_fifo() && (m.dev(), m.ino()) == (fifo.dev(), fifo.ino()))
        {
            return false;
        }
    }
    if !snapshot(dir, now).is_some_and(|(after, _)| before == after) {
        return false;
    }
    // Never recursively delete a name that wasn't in the verified snapshot.
    for (path, expected) in before.iter().filter(|(path, _)| path != dir) {
        if !std::fs::symlink_metadata(path).is_ok_and(|m| stamp(&m) == *expected) || std::fs::remove_file(path).is_err() {
            return false;
        }
    }
    std::fs::remove_dir(dir).is_ok()
}

#[cfg(target_os = "linux")]
fn held_fifo_has_no_users(dev: u64, ino: u64) -> bool {
    use std::os::unix::fs::MetadataExt;

    let Ok(procs) = std::fs::read_dir("/proc") else { return false };
    // SAFETY: geteuid takes no arguments and cannot fail.
    let uid = unsafe { nix::libc::geteuid() };
    for proc in procs {
        let Ok(proc) = proc else { return false };
        if !proc.file_name().to_str().is_some_and(|name| name.parse::<u32>().is_ok()) {
            continue;
        }
        let path = proc.path();
        let stat = match std::fs::metadata(&path) {
            Ok(stat) => stat,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return false,
        };
        if uid != 0 && stat.uid() != uid {
            continue;
        }
        let fds = match std::fs::read_dir(path.join("fd")) {
            Ok(fds) => fds,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return false,
        };
        for fd in fds {
            let Ok(fd) = fd else { return false };
            match std::fs::metadata(fd.path()) {
                Ok(stat) if (stat.dev(), stat.ino()) == (dev, ino) => return false,
                Ok(_) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(_) => return false,
            }
        }
    }
    true
}

#[cfg(target_os = "macos")]
fn held_fifo_has_no_users(dev: u64, ino: u64) -> bool {
    use nix::libc;

    const PROC_ALL_PIDS: u32 = 1;
    const PROC_UID_ONLY: u32 = 4;
    const PROC_PIDFDVNODEPATHINFO: i32 = 2;
    // SAFETY: geteuid takes no arguments and cannot fail.
    let uid = unsafe { libc::geteuid() };
    let mut pids = vec![0_i32; 16_384];
    // SAFETY: the pointer and byte count describe writable storage; errno
    // is thread-local. Refuse full buffers and unexpected kernel replies.
    let (bytes, errno) = unsafe {
        *libc::__error() = 0;
        let bytes = libc::proc_listpids(
            if uid == 0 { PROC_ALL_PIDS } else { PROC_UID_ONLY },
            uid,
            pids.as_mut_ptr().cast(),
            std::mem::size_of_val(pids.as_slice()) as i32,
        );
        (bytes, *libc::__error())
    };
    if errno != 0 || bytes <= 0 || bytes as usize >= std::mem::size_of_val(pids.as_slice()) || bytes % 4 != 0 {
        return false;
    }
    // libproc may return only the number of entries that fit. Use the same
    // conservative full-buffer check for every process descriptor table.
    // SAFETY: proc_fdinfo contains only two integer fields.
    let mut fds = vec![unsafe { std::mem::zeroed::<libc::proc_fdinfo>() }; 16_384];
    let capacity = std::mem::size_of_val(fds.as_slice()) as i32;
    for &pid in &pids[..bytes as usize / 4] {
        if pid <= 0 {
            return false;
        }
        let (bytes, errno) = unsafe {
            *libc::__error() = 0;
            let bytes = libc::proc_pidinfo(pid, libc::PROC_PIDLISTFDS, 0, fds.as_mut_ptr().cast(), capacity);
            (bytes, *libc::__error())
        };
        if bytes == 0 && errno == libc::ESRCH {
            continue;
        }
        if errno != 0 || bytes < 0 || bytes >= capacity || bytes % libc::PROC_PIDLISTFD_SIZE != 0 {
            return false;
        }
        for fd in &fds[..(bytes / libc::PROC_PIDLISTFD_SIZE) as usize] {
            if fd.proc_fdtype != libc::PROX_FDTYPE_VNODE as u32 {
                continue;
            }
            // SAFETY: same integer-only ABI record used for keeper ownership.
            let mut info: DarwinVnodeFdInfoWithPath = unsafe { std::mem::zeroed() };
            let (bytes, errno) = unsafe {
                *libc::__error() = 0;
                let bytes = libc::proc_pidfdinfo(
                    pid,
                    fd.proc_fd,
                    PROC_PIDFDVNODEPATHINFO,
                    std::ptr::from_mut(&mut info).cast(),
                    DARWIN_VNODE_FDINFO_SIZE as i32,
                );
                (bytes, *libc::__error())
            };
            if bytes == 0 && matches!(errno, libc::ESRCH | libc::EBADF) {
                continue;
            }
            if bytes != DARWIN_VNODE_FDINFO_SIZE as i32 || errno != 0 {
                return false;
            }
            let stat = &info.pvip.vip_vi.vi_stat;
            // Darwin dev_t is signed while libproc exposes its u32 bits.
            if stat.vst_dev == dev as u32 && stat.vst_ino == ino {
                return false;
            }
        }
    }
    true
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn held_fifo_has_no_users(_dev: u64, _ino: u64) -> bool {
    false
}

#[cfg(test)]
mod held_stub_tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::time::SystemTime;

    #[tokio::test]
    async fn failed_launch_preparation_removes_its_reservation() {
        let temp = tempfile::tempdir().unwrap();
        let held = temp.path().join("held");
        let result = Process::spawn_held(
            &held,
            "session",
            Path::new("/bin/cat"),
            Launch { conversation: "never-started".into(), ..Default::default() },
            false,
            &temp.path().join("missing-cwd"),
            "default",
            Arc::default(),
            None,
            None,
        );
        assert!(result.is_err());
        assert!(!held.join("never-started").exists(), "failure before spawning must roll back the reservation");
    }

    #[test]
    fn only_pre_fifo_zero_pid_reservations_are_reclaimable() {
        let held = tempfile::tempdir().unwrap();
        let dir = held.path().join("unstarted");
        std::fs::create_dir(&dir).unwrap();
        let meta = HeldMeta {
            session: "s".into(),
            conversation: "unstarted".into(),
            pgid: 0,
            keeper: 0,
            output_root: None,
            token: None,
            launch: Launch { conversation: "unstarted".into(), ..Default::default() },
            credential_revision: String::new(),
            managed_cli_auth: false,
            keep_warm: None,
        };
        let bytes = serde_json::to_vec(&meta).unwrap();
        std::fs::write(dir.join("meta.json"), &bytes).unwrap();
        let now = SystemTime::now();
        assert!(!prune_held_stub(&dir, now), "a young reservation may still be publishing");
        assert!(prune_held_stub(&dir, now + HELD_STUB_GRACE), "no FIFO means no process could have started");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("meta.json"), bytes).unwrap();
        nix::unistd::mkfifo(&dir.join("in"), nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).unwrap();
        assert!(
            !prune_held_stub(&dir, SystemTime::now() + HELD_STUB_GRACE),
            "a FIFO with zero PGID may be in the post-spawn publication window"
        );
    }

    #[tokio::test]
    async fn replacement_validates_exact_reservation_before_removing_an_alias() {
        let temp = tempfile::tempdir().unwrap();
        let held = temp.path().join("held");
        let alias = held.join("old-storage-name");
        std::fs::create_dir_all(&alias).unwrap();
        let launch = Launch { conversation: "selected".into(), ..Default::default() };
        let meta = HeldMeta {
            session: "s".into(),
            conversation: "selected".into(),
            pgid: i32::MAX,
            keeper: 0,
            output_root: None,
            token: None,
            launch: launch.clone(),
            credential_revision: String::new(),
            managed_cli_auth: false,
            keep_warm: None,
        };
        std::fs::write(alias.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        let exact = held.join("selected");
        std::fs::create_dir(&exact).unwrap();
        std::fs::write(exact.join("meta.json"), "invalid").unwrap();
        assert!(
            Process::spawn_held(&held, "s", Path::new("/bin/cat"), launch, false, temp.path(), "default", Arc::default(), None, None)
                .is_err()
        );
        assert!(alias.join("meta.json").exists(), "invalid exact metadata must not partially delete the prior alias");
        assert!(exact.exists());
    }

    fn stub(parent: &Path, name: &str) -> PathBuf {
        let dir = parent.join(name);
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("out"), []).unwrap();
        std::fs::write(dir.join("err"), []).unwrap();
        nix::unistd::mkfifo(&dir.join("in"), nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).unwrap();
        dir
    }

    #[test]
    fn preserves_young_stub_and_prunes_old_unowned_stub() {
        let held = tempfile::tempdir().unwrap();
        for malformed in [false, true] {
            let dir = stub(held.path(), if malformed { "malformed" } else { "missing" });
            if malformed {
                std::fs::write(dir.join("meta.json"), b"not metadata").unwrap();
            }
            let now = SystemTime::now();
            assert!(!prune_held_stub_with(&dir, now, |_, _| panic!("young stubs must not be inspected")));
            assert!(dir.exists());
            let fifo = std::fs::metadata(dir.join("in")).unwrap();
            assert!(prune_held_stub_with(&dir, now + HELD_STUB_GRACE, |dev, ino| (dev, ino) == (fifo.dev(), fifo.ino())));
            assert!(!dir.exists());
        }
    }

    #[test]
    fn preserves_old_stub_with_open_fifo_or_uncertain_ownership() {
        let held = tempfile::tempdir().unwrap();
        let dir = stub(held.path(), "live");
        let now = SystemTime::now() + HELD_STUB_GRACE;
        let read = std::fs::OpenOptions::new().read(true).custom_flags(nix::libc::O_NONBLOCK).open(dir.join("in")).unwrap();
        let write = std::fs::OpenOptions::new().write(true).custom_flags(nix::libc::O_NONBLOCK).open(dir.join("in")).unwrap();
        assert!(!prune_held_stub_with(&dir, now, |_, _| panic!("the kernel already found a reader")));
        drop(read);
        assert!(!prune_held_stub(&dir, now), "a writer-only open is live");
        drop(write);
        assert!(!prune_held_stub_with(&dir, now, |_, _| false), "inconclusive scans must preserve the FIFO");
        assert!(dir.join("in").exists());
    }

    #[test]
    fn stop_scan_ignores_missing_malformed_or_unreadable_metadata_without_removing_entries() {
        let held = tempfile::tempdir().unwrap();
        let missing = stub(held.path(), "missing");
        let malformed = stub(held.path(), "malformed");
        std::fs::write(malformed.join("meta.json"), b"not metadata").unwrap();
        let unreadable = stub(held.path(), "unreadable");
        std::fs::create_dir(unreadable.join("meta.json")).unwrap();
        confirm_held_stopped(held.path(), "another-session").unwrap();
        assert!(!prune_held_stub_with(&unreadable, SystemTime::now() + HELD_STUB_GRACE, |_, _| true));
        assert!(missing.exists() && malformed.exists() && unreadable.join("meta.json").is_dir());
    }

    #[test]
    fn scans_ignore_fifo_metadata_without_blocking() {
        let held = tempfile::tempdir().unwrap();
        let metadata = stub(held.path(), "invalid").join("meta.json");
        nix::unistd::mkfifo(&metadata, nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).unwrap();
        let root = held.path().to_owned();
        let (done, result) = std::sync::mpsc::channel();
        let scan = std::thread::spawn(move || {
            assert!(Process::held_record(&root, "unrelated").unwrap().is_none());
            assert!(Process::held_sessions(&root).is_empty());
            assert!(held_liveness(&root).is_empty());
            confirm_held_stopped(&root, "unrelated").unwrap();
            assert!(matches!(read_held_metadata(&metadata), Err(e) if e.kind() == std::io::ErrorKind::InvalidData));
            done.send(()).unwrap();
        });
        result.recv_timeout(c6_testkit::wait::deadline()).expect("held scans must not block on FIFO metadata");
        scan.join().unwrap();
    }
}

#[cfg(any(target_os = "macos", test))]
fn darwin_vnode_fifo(returned: i32, dev: u32, ino: u64, mode: u16, path: &[u8], fifo: &Path) -> bool {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    if usize::try_from(returned).ok() != Some(DARWIN_VNODE_FDINFO_SIZE) {
        return false;
    }
    let Ok(expected) = std::fs::metadata(fifo) else { return false };
    // Device/inode/type are from the open descriptor's vnode, not a stat of
    // its reported path. Darwin dev_t is 32-bit; compare its bits regardless
    // of MetadataExt's widening of the signed st_dev to u64.
    if !expected.file_type().is_fifo()
        || dev != expected.dev() as u32
        || ino != expected.ino()
        || u64::from(mode) & u64::from(nix::libc::S_IFMT) != u64::from(nix::libc::S_IFIFO)
    {
        return false;
    }
    let Some(path) = darwin_vnode_path(path) else { return false };
    let (Ok(open_path), Ok(expected_path)) = (std::fs::canonicalize(path), std::fs::canonicalize(fifo)) else { return false };
    open_path == expected_path
}

/// For tests: whether a held runtime is settled, as a worker's `ready`
/// would see it: its keeper holds the input FIFO (its final image, which a
/// stop's proof of ownership relies on) and the group is provably ours.
/// Right after `spawn_held` neither may hold yet, and a stop then fails
/// closed: a test waits for this before stopping it.
#[cfg(test)]
pub(crate) fn held_record_owned(held: &Path, conversation: &str) -> bool {
    let Ok(Some((dir, _))) = Process::held_record(held, conversation) else { return false };
    read_held_metadata(&dir.join("meta.json"))
        .ok()
        .is_some_and(|meta| keeper_holds_fifo(Pid::from_raw(meta.keeper), Pid::from_raw(meta.pgid), &dir) && held_group_owned(&meta, &dir))
}

fn held_group_owned(meta: &HeldMeta, dir: &Path) -> bool {
    meta.conversation == meta.launch.conversation
        && (is_claude_for(meta.pgid, &meta.conversation) || keeper_holds_fifo(Pid::from_raw(meta.keeper), Pid::from_raw(meta.pgid), dir))
}

/// Snapshot persisted held runtimes without attaching, reaping, or signalling.
/// A replacement's retired records are cleanup-only. Multiple current records
/// for one session are ambiguous without the actor's selected conversation.
pub(crate) fn held_liveness(held: &Path) -> HashMap<String, c6_proto::HeldProcessState> {
    use c6_proto::HeldProcessState::{Exited, Running, Unspecified};

    let mut states = HashMap::new();
    let Ok(entries) = std::fs::read_dir(held) else { return states };
    for entry in entries.flatten() {
        let dir = entry.path();
        let Ok(meta) = read_held_metadata(&dir.join("meta.json")) else { continue };
        if meta.session.is_empty() || !matches!(dir.join("retiring").try_exists(), Ok(false)) {
            continue;
        }
        let leader = Pid::from_raw(meta.pgid);
        let keeper = Pid::from_raw(meta.keeper);
        let state = if meta.conversation.is_empty() || meta.conversation != meta.launch.conversation || meta.pgid <= 0 || meta.keeper <= 0 {
            Unspecified
        } else if matches!(nix::unistd::getpgid(Some(leader)), Err(nix::errno::Errno::ESRCH)) {
            // The recorded leader PID is absent, regardless of remaining group members.
            Exited
        } else if keeper_holds_fifo(keeper, leader, &dir) {
            // The original keeper pins the group identity across the probe:
            // neither a reused leader PID nor unrelated descendants prove anything.
            let exited = held_leader_exited(leader) || held_leader_zombie(leader);
            if !keeper_holds_fifo(keeper, leader, &dir) {
                Unspecified
            } else if exited {
                Exited
            } else if nix::unistd::getpgid(Some(leader)) == Ok(leader) {
                Running
            } else {
                Unspecified
            }
        } else {
            Unspecified
        };
        if matches!(dir.join("retiring").try_exists(), Ok(false)) && dir.join("meta.json").is_file() {
            states.entry(meta.session).and_modify(|state| *state = Unspecified).or_insert(state);
        }
    }
    states
}

/// SIGSTOP delivery is asynchronous. Observe the stopped state before the
/// group's interrupt; Linux's distinct tracing-stop state is not sufficient.
#[cfg(any(not(target_os = "macos"), test))]
fn keeper_stopped(keeper: Pid) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string(format!("/proc/{}/status", keeper.as_raw())).is_ok_and(|status| {
            status.lines().find_map(|line| line.strip_prefix("State:")).and_then(|state| state.split_whitespace().next()) == Some("T")
        })
    }
    #[cfg(target_os = "macos")]
    {
        nix::unistd::getpgid(Some(keeper)).is_ok_and(|pg| darwin_keeper_state(keeper, pg).is_ok_and(|member| member.status == 4))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = keeper;
        false
    }
}

#[cfg(not(target_os = "macos"))]
async fn pin_held_keeper(keeper: Pid, pg: Pid, dir: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(keeper_holds_fifo(keeper, pg, dir), "Held Claude Code keeper ownership changed");
    nix::sys::signal::kill(keeper, Signal::SIGSTOP)?;
    for _ in 0..100 {
        anyhow::ensure!(keeper_holds_fifo(keeper, pg, dir), "Held Claude Code keeper ownership changed");
        if keeper_stopped(keeper) {
            anyhow::ensure!(keeper_holds_fifo(keeper, pg, dir), "Held Claude Code keeper ownership changed");
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::bail!("Held Claude Code keeper did not confirm that it stopped")
}

// Only builtins follow FIFO readiness: no exec can replace the stopped task.
// read parks on its private stdin, NOT the CLI FIFO on fd 3. The keeper's own
// stdout retains the other end, so worker exit cannot cause EOF.
#[cfg(any(target_os = "macos", test))]
const DARWIN_HELD_KEEPER_PROGRAM: &str = r#"trap '' INT; exec 3<>"$0"; IFS= read -r line"#;

#[cfg(any(target_os = "macos", test))]
fn darwin_keeper_command(fifo: &Path) -> std::io::Result<tokio::process::Command> {
    let (reader, writer) = std::io::pipe()?;
    let mut command = tokio::process::Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(DARWIN_HELD_KEEPER_PROGRAM)
        .arg(fifo)
        .stdin(Stdio::from(reader))
        .stdout(Stdio::from(writer))
        .stderr(Stdio::null());
    Ok(command)
}

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, PartialEq, Eq)]
enum DarwinKeeperPhase {
    Builtin,
    LegacySleep,
    Pending(String),
}

/// This is readiness, never signal authority. Old worker records have no
/// version marker: wait for their final sleep image/argv, not the shell that
/// still has an exec to perform. New keepers have no exec after opening fd 3.
#[cfg(any(target_os = "macos", test))]
fn darwin_keeper_phase(args: &[&str], image: &Path, fifo: &Path) -> DarwinKeeperPhase {
    if matches!(image.to_str(), Some("/bin/sh" | "/bin/bash"))
        && matches!(args, ["/bin/sh" | "sh", "-c", program, input] if *program == DARWIN_HELD_KEEPER_PROGRAM && Some(*input) == fifo.to_str())
    {
        DarwinKeeperPhase::Builtin
    } else if image == Path::new("/bin/sleep") && matches!(args, ["sleep" | "/bin/sleep", "2147483647"]) {
        DarwinKeeperPhase::LegacySleep
    } else {
        DarwinKeeperPhase::Pending(format!("Keeper final image/arguments are not confirmed: image={image:?}"))
    }
}

#[cfg(any(target_os = "macos", test))]
#[derive(Debug)]
struct DarwinKeeperObservation {
    member: DarwinGroupMember,
    phase: DarwinKeeperPhase,
}

#[cfg(any(target_os = "macos", test))]
fn darwin_keeper_member(returned: i32, error: i32, pid: i32, pg: i32, member: DarwinGroupMember) -> anyhow::Result<DarwinGroupMember> {
    anyhow::ensure!(
        returned == DARWIN_BSDINFO_SIZE
            && error == 0
            && pid > 0
            && pg > 0
            && member.pid == pid as u32
            && member.pgid == pg as u32
            && member.start_sec > 0
            && member.start_usec < 1_000_000
            && (1..=4).contains(&member.status)
            && member.flags & DARWIN_PROC_FLAG_INEXIT == 0,
        "Unproven keeper state: pid={pid} pgid={pg} bytes={returned}/{DARWIN_BSDINFO_SIZE} errno={error} raw={member:?}"
    );
    Ok(member)
}

#[cfg(target_os = "macos")]
fn darwin_keeper_state(keeper: Pid, pg: Pid) -> anyhow::Result<DarwinGroupMember> {
    use nix::libc;
    const _: () = assert!(std::mem::size_of::<libc::proc_bsdinfo>() == DARWIN_BSDINFO_SIZE as usize);
    const _: () = assert!(libc::SSTOP == 4);
    // SAFETY: proc_bsdinfo contains only integers and byte arrays.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    nix::errno::Errno::clear();
    // SAFETY: info is aligned writable storage of exactly the required size.
    // Ordinary live lookup only: a zombie is never a pinnable keeper.
    let returned = unsafe {
        libc::proc_pidinfo(keeper.as_raw(), libc::PROC_PIDTBSDINFO, 0, std::ptr::from_mut(&mut info).cast(), DARWIN_BSDINFO_SIZE)
    };
    let error = nix::errno::Errno::last_raw();
    darwin_keeper_member(
        returned,
        error,
        keeper.as_raw(),
        pg.as_raw(),
        DarwinGroupMember {
            pid: info.pbi_pid,
            pgid: info.pbi_pgid,
            status: info.pbi_status,
            flags: info.pbi_flags,
            start_sec: info.pbi_start_tvsec,
            start_usec: info.pbi_start_tvusec,
        },
    )
}

#[cfg(target_os = "macos")]
fn darwin_keeper_observation(keeper: Pid, pg: Pid, dir: &Path) -> anyhow::Result<DarwinKeeperObservation> {
    use nix::libc;
    let member = darwin_keeper_state(keeper, pg)?;
    let phase = (|| -> anyhow::Result<DarwinKeeperPhase> {
        let data = darwin_process_args(keeper.as_raw())?;
        let args = darwin_procargs(&data).ok_or_else(|| anyhow::anyhow!("Invalid keeper argument reply"))?;
        let mut image = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
        nix::errno::Errno::clear();
        // SAFETY: image is writable storage of the SDK's maximum path size.
        let returned = unsafe { libc::proc_pidpath(keeper.as_raw(), image.as_mut_ptr().cast(), image.len() as u32) };
        let error = nix::errno::Errno::last_raw();
        let end = usize::try_from(returned).unwrap_or(0);
        anyhow::ensure!(
            end > 0 && end < image.len() && error == 0 && image[end] == 0,
            "Unproven keeper image: bytes={returned} errno={error}"
        );
        use std::os::unix::ffi::OsStrExt;
        let image = Path::new(std::ffi::OsStr::from_bytes(&image[..end]));
        Ok(darwin_keeper_phase(&args, image, &dir.join("in")))
    })()
    .unwrap_or_else(|error| DarwinKeeperPhase::Pending(format!("{error:#}")));
    Ok(DarwinKeeperObservation { member, phase })
}

/// The stopped-state proof never replaces FIFO authority. Capture start
/// identity before SIGSTOP and reject a changed/exiting/unreadable member.
/// Pinning spends the caller's existing grace, not a fresh retry allowance.
#[cfg(any(target_os = "macos", test))]
async fn darwin_pin_keeper_until(
    deadline: tokio::time::Instant,
    mut owned: impl FnMut() -> bool,
    mut state: impl FnMut() -> anyhow::Result<DarwinKeeperObservation>,
    stop: impl FnOnce() -> nix::Result<()>,
) -> anyhow::Result<()> {
    let mut observations = 0;
    let mut last = "no state observation".to_owned();
    let result = async {
        let mut observe = || {
            observations += 1;
            let result = state();
            last = match &result {
                Ok(member) => format!("{member:?}"),
                Err(error) => format!("{error:#}"),
            };
            result
        };
        anyhow::ensure!(owned(), "Held Claude Code keeper ownership changed");
        let mut observation = observe()?;
        let identity = (observation.member.pid, observation.member.pgid, observation.member.start_sec, observation.member.start_usec);
        while matches!(observation.phase, DarwinKeeperPhase::Pending(_)) {
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "Held Claude Code keeper final image was not confirmed before the held stop deadline"
            );
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(10))).await;
            anyhow::ensure!(owned(), "Held Claude Code keeper ownership changed");
            observation = observe()?;
            let member = &observation.member;
            anyhow::ensure!(
                (member.pid, member.pgid, member.start_sec, member.start_usec) == identity,
                "Held Claude Code keeper process identity changed before SIGSTOP"
            );
        }
        let phase = observation.phase;
        anyhow::ensure!(owned(), "Held Claude Code keeper ownership changed");
        anyhow::ensure!(tokio::time::Instant::now() < deadline, "Held Claude Code keeper stop deadline elapsed before SIGSTOP");
        stop()?;
        let mut first_stopped = None;
        loop {
            anyhow::ensure!(owned(), "Held Claude Code keeper ownership changed");
            let observation = observe()?;
            let member = observation.member;
            anyhow::ensure!(
                (member.pid, member.pgid, member.start_sec, member.start_usec) == identity,
                "Held Claude Code keeper process identity changed"
            );
            anyhow::ensure!(observation.phase == phase, "Held Claude Code keeper final image changed after SIGSTOP");
            if member.status == 4 {
                anyhow::ensure!(owned(), "Held Claude Code keeper ownership changed");
                let now = tokio::time::Instant::now();
                anyhow::ensure!(now <= deadline, "Held Claude Code keeper stop proof exceeded the held stop deadline");
                if first_stopped.is_some_and(|first| now.duration_since(first) >= Duration::from_millis(10)) {
                    return Ok(());
                }
                first_stopped.get_or_insert(now);
            } else {
                anyhow::ensure!(first_stopped.is_none(), "Held Claude Code keeper stopped state regressed before confirmation");
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "Held Claude Code keeper did not confirm that it stopped by the held stop deadline"
            );
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(10))).await;
        }
    }
    .await;
    result.map_err(|error: anyhow::Error| {
        let message = format!("Held Claude Code keeper stop confirmation: observations={observations}; last={last}: {error:#}");
        error.context(message)
    })?;
    tracing::debug!(observations, last, "Held Claude Code keeper stop confirmed");
    Ok(())
}

#[cfg(all(target_os = "macos", test))]
async fn pin_held_keeper(keeper: Pid, pg: Pid, dir: &Path) -> anyhow::Result<()> {
    darwin_pin_keeper_until(
        tokio::time::Instant::now() + Duration::from_secs(3),
        || keeper_holds_fifo(keeper, pg, dir),
        || darwin_keeper_observation(keeper, pg, dir),
        || nix::sys::signal::kill(keeper, Signal::SIGSTOP),
    )
    .await
}

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DarwinHeldSignal {
    StopKeeper,
    InterruptGroup,
    KillGroup,
}

/// Readiness, stop confirmation and SIGINT grace share the old three-second
/// interrupt allowance. Slow confirmation leaves less grace, never more time.
#[cfg(any(target_os = "macos", test))]
async fn darwin_stop_held_group(
    mut absent: impl FnMut() -> bool,
    mut owned: impl FnMut() -> bool,
    state: impl FnMut() -> anyhow::Result<DarwinKeeperObservation>,
    mut signal: impl FnMut(DarwinHeldSignal) -> nix::Result<()>,
    mut leader_alive: impl FnMut() -> bool,
    mut leader_owned: impl FnMut() -> bool,
) -> anyhow::Result<()> {
    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_secs(3);
    let readiness = start + Duration::from_secs(1);
    loop {
        if absent() {
            return Ok(());
        }
        if owned() {
            if let Err(error) = darwin_pin_keeper_until(deadline, &mut owned, state, || signal(DarwinHeldSignal::StopKeeper)).await {
                if absent() {
                    return Ok(());
                }
                return Err(error);
            }
            let _ = signal(DarwinHeldSignal::InterruptGroup);
            while tokio::time::Instant::now() < deadline && leader_alive() {
                tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(100))).await;
            }
            if !owned() {
                // Another authorized cleaner may have killed the keeper while
                // we interrupted the CLI. Lost authority permits no further
                // signals: spend only this stop's remaining budget observing
                // absence, including Darwin's transient teardown refusals.
                wait_group_absence_until(deadline, || if absent() { Err(nix::errno::Errno::ESRCH) } else { Ok(()) }).await;
                anyhow::ensure!(absent(), "Held Claude Code keeper disappeared during stop");
                return Ok(());
            }
            let _ = signal(DarwinHeldSignal::KillGroup);
            return Ok(());
        }
        if tokio::time::Instant::now() >= readiness {
            break;
        }
        tokio::time::sleep_until(readiness.min(tokio::time::Instant::now() + Duration::from_millis(10))).await;
    }
    if leader_owned() {
        let _ = signal(DarwinHeldSignal::KillGroup);
        return Ok(());
    }
    anyhow::bail!("Cannot retain ownership of held Claude Code group; its cleanup record was kept")
}

#[cfg(target_os = "macos")]
async fn stop_held_group(pg: Pid, keeper: Pid, dir: &Path, conversation: &str) -> anyhow::Result<()> {
    darwin_stop_held_group(
        || matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)),
        || keeper_holds_fifo(keeper, pg, dir),
        || darwin_keeper_observation(keeper, pg, dir),
        |signal| match signal {
            DarwinHeldSignal::StopKeeper => nix::sys::signal::kill(keeper, Signal::SIGSTOP),
            DarwinHeldSignal::InterruptGroup => killpg(pg, Signal::SIGINT),
            DarwinHeldSignal::KillGroup => killpg(pg, Signal::SIGKILL),
        },
        || nix::sys::signal::kill(pg, None).is_ok(),
        || is_claude_for(pg.as_raw(), conversation),
    )
    .await
}

/// Retain an identified kernel group member across SIGINT grace. If the
/// keeper has not opened its FIFO yet, wait before signaling anything. When
/// only an identified leader remains, kill immediately rather than losing
/// authority by first letting that leader exit during a grace period.
#[cfg(not(target_os = "macos"))]
async fn stop_held_group(pg: Pid, keeper: Pid, dir: &Path, conversation: &str) -> anyhow::Result<()> {
    for _ in 0..100 {
        if matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)) {
            return Ok(());
        }
        if keeper_holds_fifo(keeper, pg, dir) {
            if let Err(e) = pin_held_keeper(keeper, pg, dir).await {
                if matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)) {
                    return Ok(());
                }
                return Err(e);
            }
            let _ = killpg(pg, Signal::SIGINT);
            for _ in 0..30 {
                if nix::sys::signal::kill(pg, None).is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if !keeper_holds_fifo(keeper, pg, dir) {
                anyhow::ensure!(
                    matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)),
                    "Held Claude Code keeper disappeared during stop"
                );
                return Ok(());
            }
            let _ = killpg(pg, Signal::SIGKILL);
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    if is_claude_for(pg.as_raw(), conversation) {
        let _ = killpg(pg, Signal::SIGKILL);
        return Ok(());
    }
    anyhow::bail!("Cannot retain ownership of held Claude Code group {}; its cleanup record was kept", pg)
}

/// A persisted PGID may have been reused: never signal it here. Only absence
/// proves that an old group's writers (including orphaned children) are gone.
/// Live groups and permission errors keep the durable barrier. Linux zombies
/// do too; Darwin zombie-only groups require the extra proof in group_probe.
pub async fn confirm_stopped(journal: &crate::journal::Journal, session_id: &str, wait: Duration) -> anyhow::Result<()> {
    confirm_stopped_reaping(journal, session_id, wait, || {}).await
}

#[cfg(not(target_os = "macos"))]
async fn confirm_stopped_reaping(
    journal: &crate::journal::Journal,
    session_id: &str,
    wait: Duration,
    mut reap: impl FnMut(),
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let mut pending = Vec::new();
        for pgid in journal.claude_processes(session_id).await? {
            reap();
            let (result, detail) = group_probe_with_detail(Pid::from_raw(pgid));
            match result {
                Err(nix::errno::Errno::ESRCH) => journal.untrack_claude_process(session_id, pgid).await?,
                Ok(()) => pending.push(pgid),
                Err(error) => {
                    let mut message = format!("Cannot confirm Claude Code process group {pgid} stopped");
                    if let Some(detail) = detail {
                        message.push_str(": ");
                        message.push_str(&detail);
                    }
                    return Err(anyhow::Error::new(error).context(StopUnconfirmed(message)));
                }
            }
        }
        if pending.is_empty() {
            return Ok(());
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            StopUnconfirmed(format!("Claude Code process groups have not confirmed that they stopped: {pending:?}"))
        );
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(25))).await;
    }
}

#[cfg(target_os = "macos")]
async fn confirm_stopped_reaping(
    journal: &crate::journal::Journal,
    session_id: &str,
    wait: Duration,
    mut reap: impl FnMut(),
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let groups = journal.claude_processes(session_id).await?;
        if groups.is_empty() {
            return Ok(());
        }
        for pgid in groups {
            darwin_confirm_group_stopped(pgid, deadline, || {
                reap();
                darwin_group_observation(Pid::from_raw(pgid))
            })
            .await?;
            journal.untrack_claude_process(session_id, pgid).await?;
        }
    }
}

/// Keep one supplied deadline across progress observations. In particular,
/// ZERO still performs one probe, but neither sleeps nor grants a retry.
#[cfg(any(target_os = "macos", test))]
async fn darwin_confirm_group_stopped(
    pgid: i32,
    deadline: tokio::time::Instant,
    mut probe: impl FnMut() -> DarwinGroupObservation,
) -> anyhow::Result<()> {
    loop {
        let observation = probe();
        if observation.result == Err(nix::errno::Errno::ESRCH) {
            return Ok(());
        }
        if observation.result == Err(nix::errno::Errno::EPERM)
            && observation.failure == DarwinGroupFailure::Progress
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(25))).await;
            if tokio::time::Instant::now() < deadline {
                continue;
            }
        }
        let mut message = format!("Cannot confirm Claude Code process group {pgid} stopped");
        if let Some(detail) = observation.detail {
            message.push_str(": ");
            message.push_str(&detail);
        }
        return match observation.result {
            Err(error) => Err(anyhow::Error::new(error).context(StopUnconfirmed(message))),
            Ok(()) => Err(StopUnconfirmed(format!("{message}: signal-zero probe reports a live group")).into()),
        };
    }
}

/// Bounded best-effort cleanup, not an absence guarantee. A live group may
/// outlast this phase; replacement must still obtain its own fresh proof.
async fn wait_group_absence_until(deadline: tokio::time::Instant, mut probe: impl FnMut() -> nix::Result<()>) -> tokio::time::Instant {
    let absent = async {
        while !matches!(probe(), Err(nix::errno::Errno::ESRCH)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let _ = tokio::time::timeout_at(deadline, absent).await;
    deadline
}

/// A successful owned stop sent signals, not proof of synchronous kernel exit.
/// Spend only the caller's existing confirmation budget observing that exit,
/// then require a fresh proof. This is not used for replacement admission.
#[cfg(any(target_os = "macos", test))]
async fn darwin_confirm_signaled_group_stopped(
    pgid: i32,
    deadline: tokio::time::Instant,
    mut probe: impl FnMut() -> DarwinGroupObservation,
) -> anyhow::Result<()> {
    wait_group_absence_until(deadline, || probe().result).await;
    darwin_confirm_group_stopped(pgid, deadline, probe).await
}

/// Replacement gets only the remainder of kill's original absence phase.
/// Early cleanup failure supplies no grace, but still requires a fresh proof.
#[cfg(any(target_os = "macos", test))]
async fn darwin_confirm_replacement_stopped(
    pg: Pid,
    cleanup: anyhow::Result<Option<tokio::time::Instant>>,
    probe: impl FnMut() -> DarwinGroupObservation,
) -> anyhow::Result<()> {
    let (deadline, phase) = match cleanup {
        Ok(Some(deadline)) => (Some(deadline), "kill reached its bounded absence phase".to_owned()),
        Ok(None) => (None, "kill had no process group".to_owned()),
        Err(error) => (None, format!("held cleanup failed before the absence phase: {error:#}")),
    };
    darwin_confirm_group_stopped(pg.as_raw(), deadline.unwrap_or_else(tokio::time::Instant::now), probe).await.map_err(|error| {
        // The session's Error event uses ordinary Display, not {error:#}.
        // Keep that display complete without losing either typed marker.
        let message = format!("{}: {error:#}; {phase}", ReplacementBlocked(pg));
        error.context(ReplacementBlocked(pg)).context(message)
    })
}

/// While an ordinary replacement waits, keep its turn future (and any
/// already-open inputs) alive. Never signal/adopt here; only proven absence releases
/// a tracked group. Database errors still abort the turn as journal failures.
pub(crate) async fn wait_for_replacement(journal: &crate::journal::Journal, session_id: &str) -> anyhow::Result<()> {
    loop {
        let mut waiting = false;
        for pg in journal.claude_processes(session_id).await? {
            if matches!(group_probe(Pid::from_raw(pg)), Err(nix::errno::Errno::ESRCH)) {
                journal.untrack_claude_process(session_id, pg).await?;
            } else {
                waiting = true;
            }
        }
        if !waiting {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Serialize a resumed admission with durable Rewind publication. The caller
/// carries this guard through its initial input writes, not the model reply.
pub(crate) async fn replacement_admission<'a>(
    journal: &'a crate::journal::Journal,
    session_id: &str,
    cancel: &CancellationToken,
) -> anyhow::Result<Option<tokio::sync::MutexGuard<'a, ()>>> {
    let ownership = journal.claude_rewind_ownership.lock().await;
    if cancel.is_cancelled() || matches!(journal.claude_rewind(session_id).await?, Some((_, 0))) {
        return Ok(None);
    }
    Ok(Some(ownership))
}

/// A descendant's completed turn is not proof that its held CLI stopped.
/// Inspect all runtimes owned by the session, not just its selected branch.
/// Do not attach, signal, or remove records here: require proven group absence.
/// Entries without readable, valid metadata cannot identify a runtime;
/// known runtimes must still prove group absence.
pub(crate) fn confirm_held_stopped(held: &Path, session: &str) -> anyhow::Result<()> {
    let entries = match std::fs::read_dir(held) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let dir = entry?.path();
        if !dir.is_dir() {
            continue;
        }
        let Some(meta) = held_metadata_for_scan(&dir) else { continue };
        if meta.session != session {
            continue;
        }
        anyhow::ensure!(!meta.session.is_empty(), StopUnconfirmed("Held Claude Code session identity is unknown".into()));
        anyhow::ensure!(meta.pgid > 0, StopUnconfirmed("Held Claude Code process group is unknown".into()));
        anyhow::ensure!(
            group_probe(Pid::from_raw(meta.pgid)) == Err(nix::errno::Errno::ESRCH),
            StopUnconfirmed(format!("Held Claude Code process group {} has not confirmed that it stopped", meta.pgid))
        );
    }
    Ok(())
}

/// Recover ownership for cleanup, never for model input. Pending rewinds may
/// name neither the old branch nor an interrupted reset's launch identity.
/// Stop all of this session's held runtimes before the durable PGID barrier.
/// A reused or unidentifiable group is left alone and keeps that barrier shut.
pub async fn stop_held_for_rewind(held: &Path, session: &str, journal: &crate::journal::Journal) -> anyhow::Result<()> {
    stop_session_held(held, session, journal, false, || {}).await
}

/// An unregistered replay has no authorized Head snapshot. Check the saved
/// launch without attaching its FIFO or observer; retire a stale session-owned
/// runtime before it can accept input or have its buffered work followed.
pub(crate) async fn retire_stale_replay_runtime(
    held: &Path,
    session: &str,
    conversation: &str,
    prompt: &str,
    journal: &crate::journal::Journal,
) -> anyhow::Result<()> {
    let Some((record, _)) = Process::held_record(held, conversation)? else { return Ok(()) };
    let meta = read_held_metadata(&record.join("meta.json"))?;
    anyhow::ensure!(meta.session == session, "Held Claude Code replay runtime belongs to a different session");
    if meta.launch.system_prompt.as_deref() != Some(prompt) {
        stop_session_held(held, session, journal, true, || {}).await?;
    }
    Ok(())
}

/// A held CLI can be idle even though the worker never recorded its reply.
/// A raw line can also have partially committed to multiple session logs,
/// so rewinding its output cursor is not safe. Retire the runtime instead;
/// the supervisor can then send a new, explicit continuation.
pub(crate) async fn retire_after_journal_failure(
    held: &Path,
    session: &str,
    journal: &crate::journal::Journal,
    mut retained: Option<&mut Process>,
) -> anyhow::Result<()> {
    stop_session_held(held, session, journal, true, || {
        if let Some(process) = retained.as_deref_mut() {
            process.reap_exited_child();
        }
    })
    .await
}

async fn stop_session_held(
    held: &Path,
    session: &str,
    journal: &crate::journal::Journal,
    retire: bool,
    mut reap: impl FnMut(),
) -> anyhow::Result<()> {
    let entries = match std::fs::read_dir(held) {
        Ok(entries) => Some(entries),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let mut stopped = Vec::new();
    for entry in entries.into_iter().flatten() {
        let dir = entry?.path();
        if !dir.is_dir() {
            continue;
        }
        let Some(meta) = held_metadata_for_scan(&dir) else { continue };
        if meta.session != session {
            continue;
        }
        anyhow::ensure!(meta.pgid > 0, "Held Claude Code process group is unknown");
        journal.track_claude_process(session, meta.pgid).await?;
        if retire {
            // If stopping fails, the held runtime is cleanup-only, even
            // when its keeper still proves ownership on a later attempt.
            std::fs::write(dir.join("retiring"), [])?;
        }
        let pg = Pid::from_raw(meta.pgid);
        let mut probe = || {
            reap();
            group_probe(pg)
        };
        let stop = match probe() {
            Err(nix::errno::Errno::ESRCH) => Ok(()),
            Ok(()) if held_group_owned(&meta, &dir) => stop_held_group(pg, Pid::from_raw(meta.keeper), &dir, &meta.conversation).await,
            Ok(()) => Err(anyhow::anyhow!(
                "Cannot prove ownership of held Claude Code process group {}; stop confirmation is required",
                meta.pgid
            )),
            Err(e) => Err(anyhow::anyhow!("Cannot inspect held Claude Code process group {}: {e}", meta.pgid)),
        };
        if let Err(error) = stop {
            // An exiting group can lose its last identifiable member before
            // the kernel confirms absence. Without ownership we can only
            // observe; keep the record and journal barrier on any refusal.
            wait_group_absence_until(tokio::time::Instant::now() + Duration::from_secs(1), &mut probe).await;
            if probe() != Err(nix::errno::Errno::ESRCH) {
                return Err(error);
            }
        }
        stopped.push((dir, meta.output_root, pg));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    #[cfg(target_os = "macos")]
    for (_, _, pg) in &stopped {
        darwin_confirm_signaled_group_stopped(pg.as_raw(), deadline, || {
            reap();
            darwin_group_observation(*pg)
        })
        .await?;
    }
    confirm_stopped_reaping(journal, session, deadline.saturating_duration_since(tokio::time::Instant::now()), reap).await?;
    for (dir, output_root, _) in stopped {
        let _ = std::fs::remove_dir_all(dir);
        if let Some(root) = output_root {
            let _ = std::fs::remove_dir_all(root);
        }
    }
    Ok(())
}

impl Process {
    /// Persist before any input, including reuse after a turn and initialize
    /// attempts that fail before a PID file or fork transcript is written.
    async fn track(&self) -> anyhow::Result<()> {
        if let Some(observer) = &self.mapper.observer {
            let pgid = self.pgid.ok_or_else(|| anyhow::anyhow!("Claude Code process group is unknown"))?;
            observer.journal.track_claude_process_owned(&observer.session_id, pgid.as_raw(), observer.ownership_epoch).await?;
        }
        Ok(())
    }

    pub fn needs_preamble(&self) -> bool {
        !self.resumed && self.mapper.turn == 0
    }

    /// The SDK's no-model initialization handshake for Rewind. This detects
    /// an unsupported cutoff flag, but an acknowledgement doesn't establish
    /// that another process can already resume the selected conversation.
    pub async fn ready(&mut self, session_id: &str) -> anyhow::Result<String> {
        self.track().await?;
        let source = self.launch.conversation.clone();
        let mut confirmed_id = session_id.to_owned();
        let request_id = uuid::Uuid::now_v7().to_string();
        write_line(
            &self.stdin,
            &serde_json::json!({"type":"control_request", "request_id":request_id,
            "request":{"subtype":"initialize"}}),
        )
        .await?;
        let ready = async {
            while let Some((end, v)) = self.lines.recv().await {
                self.consumed(end, &v);
                if v["type"] == "assistant" || v["type"] == "result" {
                    anyhow::bail!("Claude Code started a turn before confirming its reset");
                }
                if let Some(id) = v["session_id"].as_str().filter(|id| !id.is_empty()) {
                    anyhow::ensure!(
                        uuid::Uuid::parse_str(id).is_ok() && (id == session_id || id != source),
                        "Claude Code resumed an unexpected conversation"
                    );
                    confirmed_id = id.to_owned();
                }
                if v["type"] == "control_response" && v["response"]["request_id"] == request_id {
                    anyhow::ensure!(
                        v["response"]["subtype"] == "success",
                        "Claude Code refused initialization: {}",
                        v["response"]["error"]
                    );
                    return Ok(());
                }
            }
            anyhow::bail!("Claude Code exited before confirming its reset")
        };
        // A product startup limit, generous enough for a cold CLI on a loaded
        // worker. Failure never permits resuming the abandoned conversation.
        tokio::time::timeout(Duration::from_secs(60), ready).await??;
        self.launch.conversation = confirmed_id.clone();
        self.launch.extra_args.clear();
        self.mapper.scope = confirmed_id.clone();
        self.initialized_reset = true;
        Ok(confirmed_id)
    }

    /// Starts `claude` for a conversation. `stdin` is the session's (see
    /// [`Stdin`]); `mcp` serves carbon6's tools to it for as long as it runs.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        bin: &Path,
        launch: Launch,
        resume: bool,
        cwd: &Path,
        model: &str,
        stdin: Stdin,
        mcp: Option<crate::mcp_bridge::Registration>,
        observer: Option<Arc<Observer>>,
    ) -> std::io::Result<Self> {
        Self::spawn_with(bin, launch, resume, cwd, model, stdin, mcp, observer, None, CliCredential::default())
    }

    /// `spawn`, held in `dir` for session `session` (docs/restarts.md §3):
    /// it outlives this worker, and the next one takes it up ([`Process::attach`]).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_held(
        dir: &Path,
        session: &str,
        bin: &Path,
        launch: Launch,
        resume: bool,
        cwd: &Path,
        model: &str,
        stdin: Stdin,
        mcp: Option<crate::mcp_bridge::Registration>,
        observer: Option<Arc<Observer>>,
    ) -> std::io::Result<Self> {
        let held = (!observer.as_ref().is_some_and(|o| o.spec.incognito)).then_some((dir, session));
        Self::spawn_with(bin, launch, resume, cwd, model, stdin, mcp, observer, held, CliCredential::default())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with(
        bin: &Path,
        mut launch: Launch,
        resume: bool,
        cwd: &Path,
        model: &str,
        stdin: Stdin,
        mcp: Option<crate::mcp_bridge::Registration>,
        observer: Option<Arc<Observer>>,
        held_in: Option<(&Path, &str)>,
        credential: CliCredential,
    ) -> std::io::Result<Self> {
        let private = observer.as_ref().filter(|o| o.spec.incognito);
        let private_dir = private
            .map(|o| o.journal.incognito_dir(&o.session_id).ok_or_else(|| std::io::Error::other("incognito session has closed")))
            .transpose()?;
        let output_root = match private_dir.as_deref().map_or_else(OutputRoot::new, OutputRoot::new_in) {
            Ok(root) => Some(root),
            Err(e) if private.is_some() => return Err(e),
            Err(e) => {
                warn!(%e, "cannot create private Claude Code output directory; file inspection unavailable");
                None
            }
        };
        let mut cmd = c6_tools::process::session_command(bin);
        let defaults = observer.as_ref().map(|o| o.tools.command_defaults()).unwrap_or_default();
        launch.compile_cache_env_fingerprint = compile_cache_env_fingerprint(&defaults);
        if let Some(observer) = &observer {
            cmd.envs(observer.tools.command_env());
        }
        cli_auth_env(&mut cmd, &credential.token);
        let managed_cli_auth = !credential.token.is_empty();
        if managed_cli_auth {
            // Scrubbing also forces the CLI's default permission mode. Keep
            // the explicitly selected native tools usable without approval.
            let allowed = launch
                .native
                .as_ref()
                .map(|tools| tools.join(","))
                .unwrap_or_else(|| if observer.is_some() { "Bash".into() } else { String::new() });
            let bridge = if mcp.is_some() { ",mcp__carbon6__*" } else { "" };
            if !allowed.is_empty() || !bridge.is_empty() {
                cmd.arg("--allowedTools").arg(format!("{allowed}{bridge}").trim_start_matches(','));
            }
            if launch.native.is_none() {
                // Project settings may install a different API endpoint or
                // credential helper. A managed OAuth token is Anthropic-only.
                cmd.args(["--setting-sources", ""]);
            }
        }
        if let Some(dir) = &private_dir {
            let config = private_claude_config(dir, &mut cmd)?;
            cmd.env("CLAUDE_CONFIG_DIR", config).env("CLAUDE_CODE_DISABLE_AUTO_MEMORY", "1").arg("--no-session-persistence");
        }
        if let Some(root) = &output_root {
            cmd.env("CLAUDE_CODE_TMPDIR", &root.0);
            // A separate command hook uses only the documented hook JSON.
            // This root survives held processes and is reclaimed with them.
            if launch.settings.as_deref().is_some_and(|s| s.contains(" claude-capability ")) {
                cmd.env(crate::claude_capability::STATE_ENV, root.0.join("capability-turn.json"));
            }
        }
        cmd.args(["-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--include-partial-messages"]);
        cmd.args(["--replay-user-messages", "--dangerously-skip-permissions"]);
        let resume = resume && private.is_none();
        cmd.args(if resume { ["--resume", &launch.conversation] } else { ["--session-id", &launch.conversation] });
        if !model.is_empty() && model != "default" {
            cmd.args(["--model", model]);
        }
        if let Some(e) = &launch.effort {
            cmd.args(["--effort", e]);
        }
        let default = |name: &str| defaults.iter().rev().find(|(key, _)| key == name).map(|(_, value)| value.as_str());
        let settings = match (default(crate::role_guard_bridge::SOCKET_ENV), default(crate::role_guard_bridge::SESSION_ENV)) {
            (Some(socket), Some(session)) => Some(role_settings(launch.settings.as_deref(), socket, session)),
            _ => launch.settings.clone(),
        };
        let settings = match &launch.native {
            Some(native) => {
                let settings = locked_settings(settings.as_deref(), &guard_command(native));
                cmd.args(locked_args(native)).env("ENABLE_CLAUDEAI_MCP_SERVERS", "false");
                Some(settings)
            }
            None => settings,
        };
        let settings = if let Some(root) = &output_root {
            let note = observer.as_ref().map(|o| o.tools.polling_note()).unwrap_or_else(|| c6_tools::subscriptions::POLLING_NOTE.into());
            reset_polling(&root.0, &note)?;
            Some(polling_settings(settings.as_deref(), &polling_command(&root.0)))
        } else {
            settings
        };
        if let Some(settings) = settings {
            cmd.args(["--settings", &*no_nul(&settings)]);
        }
        if let Some(p) = launch.system_prompt.as_deref().filter(|p| !p.trim().is_empty()) {
            // From a file in its private folder: the guidance carries memory
            // notes and the memex brief, which can be long (past the limit on
            // arguments) and hold any text (a NUL refuses to start it).
            let p = no_nul(p);
            let file = output_root.as_ref().map(|r| r.0.join("carbon6-system-prompt.md"));
            match file.filter(|f| std::fs::write(f, p.as_bytes()).is_ok()) {
                Some(f) => cmd.arg("--append-system-prompt-file").arg(f),
                None => cmd.args(["--append-system-prompt", &*p]),
            };
        }
        cmd.args(&launch.extra_args);
        if let Some(m) = &mcp {
            // A subagent may work for hours without a word on the bridge:
            // Claude Code waits for it (its idle timeout is 5 minutes).
            cmd.args(["--mcp-config", &m.mcp_config()])
                .env("MCP_TOOL_TIMEOUT", "86400000")
                .env("CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT", "86400000");
        }
        // Once its input closes, the CLI waits this long for its background
        // tasks, then stops them. Its input closes only when it is idle with
        // no tasks, or when the worker is gone: then nobody reads it, so it
        // should not go on (docs/background.md §4).
        cmd.env("CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS", "5000");
        // Explicit turn-over edges, including autonomous notification turns.
        // Older CLIs ignore this and still end turns with result.
        cmd.env("CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS", "1");
        let mut output_root = output_root;
        // The detached held wrapper redacts managed credentials before either
        // stream reaches disk, including while no worker is around to read it.
        let (child, lines, stderr, pgid, held) = match held_in.filter(|_| private.is_none()) {
            Some((dir, session)) => {
                let (child, held, pgid) =
                    Self::start_held(&mut cmd, cwd, dir, session, &launch, &stdin, mcp.as_ref(), output_root.as_ref(), &credential)?;
                // Its folder (the guidance file) lives as long as it does.
                if let Some(root) = output_root.take() {
                    std::mem::forget(root);
                }
                let lines = follow_held(held.dir.clone(), 0, pgid.expect("spawned held wrapper"));
                (Some(child), lines, None, pgid, Some(held))
            }
            None => {
                cmd.current_dir(cwd)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .process_group(0)
                    .kill_on_drop(true);
                let mut child = cmd.spawn()?;
                let pgid = child.id().map(|id| Pid::from_raw(id as i32));
                *stdin.try_lock().map_err(|_| std::io::Error::other("the session's Claude Code input is busy"))? =
                    child.stdin.take().map(ClaudeInput::Pipe);
                let mut stderr = child.stderr.take().expect("piped");
                let token = Arc::new(credential.token);
                let stderr_token = token.clone();
                let stderr = tokio::spawn(async move {
                    let mut buf = String::new();
                    let _ = stderr.read_to_string(&mut buf).await;
                    redact(&mut buf, &stderr_token);
                    buf
                });
                let (tx, lines) = tokio::sync::mpsc::unbounded_channel();
                let mut out = BufReader::new(child.stdout.take().expect("piped")).lines();
                tokio::spawn(async move {
                    while let Ok(Some(l)) = out.next_line().await {
                        if l.trim().is_empty() {
                            continue;
                        }
                        match serde_json::from_str::<Value>(&l) {
                            Ok(mut v) => {
                                if managed_cli_auth {
                                    redact_frame(&mut v, &token);
                                }
                                if tx.send((0u64, v)).is_err() {
                                    break;
                                }
                            }
                            Err(_) if auth_error_text(&l) => {
                                let _ = tx.send((0, serde_json::json!({"type":"c6_cli_auth_failure"})));
                            }
                            Err(_) if private_dir.is_none() && !managed_cli_auth => {
                                warn!(line = %l.chars().take(200).collect::<String>(), "non-JSON output from claude")
                            }
                            Err(_) => warn!("non-JSON output from Claude Code"),
                        }
                    }
                });
                (Some(child), lines, Some(stderr), pgid, None)
            }
        };
        let mapper = Mapper {
            turn: 0,
            scope: launch.conversation.clone(),
            output_root: output_root.as_ref().map(|r| r.0.clone()),
            saw_output: false,
            result: None,
            interrupted: false,
            observer,
            calls: HashMap::new(),
            main_calls: HashSet::new(),
            mcp_calls: HashSet::new(),
            children: HashMap::new(),
            backgrounded: HashSet::new(),
            task_calls: HashMap::new(),
            call_tasks: HashMap::new(),
            call_usage: HashMap::new(),
            per_call: false,
        };
        Ok(Self {
            child,
            stdin,
            lines,
            held,
            stderr,
            cli_credential_revision: credential.revision,
            managed_cli_auth,
            pgid,
            launch,
            resumed: resume,
            initialized_reset: false,
            model: model.to_owned(),
            mapper,
            unconfirmed: Default::default(),
            pending: None,
            keep_warm: None,
            warm_lines: Default::default(),
            warm_work: false,
            notified: Vec::new(),
            task_labels: HashMap::new(),
            subagent_tasks: HashSet::new(),
            unwoken: Vec::new(),
            wake_due: None,
            native_reply_pending: false,
            after_stop: None,
            quiet: false,
            unshown: false,
            cwd: cwd.to_owned(),
            transcripts: transcripts_root(),
            last_uuid: None,
            boundary: Boundary::default(),
            turn_tasks: Vec::new(),
            stop_mark: None,
            idle_since: tokio::time::Instant::now(),
            ended_on_idle: false,
            send_now: None,
            old_send_now: false,
            checked_init: false,
            registration: mcp,
            pidfile: None,
            _output_root: output_root,
        })
    }

    pub fn launch(&self) -> &Launch {
        &self.launch
    }

    pub fn is_held(&self) -> bool {
        self.held.is_some()
    }

    /// Cleanup-only recording for a non-held initialization. Track the PGID
    /// durably before any initialize input, and retain the original launch
    /// conversation in the orphan record: ready may confirm a different fork
    /// ID, but ownership checks must match the process's actual argv.
    pub async fn record_in(&mut self, dir: &Path) -> anyhow::Result<()> {
        anyhow::ensure!(self.held.is_none(), "Held Claude Code already has its own process record");
        self.track().await?;
        let pg = self.pgid.ok_or_else(|| anyhow::anyhow!("Claude Code process group is unknown"))?;
        let path = dir.join(format!("{}.pid", self.launch.conversation));
        std::fs::create_dir_all(dir)?;
        std::fs::write(&path, format!("{pg}\n{}\n", self.launch.conversation))?;
        self.pidfile = Some(path);
        Ok(())
    }

    /// Starts `cmd` held in `dir`/<conversation> (see [`Held`]): through a
    /// shell that writes its exit code, its input the named pipe (which a
    /// keeper in its process group holds open), its output in files.
    #[allow(clippy::too_many_arguments)]
    fn start_held(
        cmd: &mut tokio::process::Command,
        cwd: &Path,
        dir: &Path,
        session: &str,
        launch: &Launch,
        stdin: &Stdin,
        mcp: Option<&crate::mcp_bridge::Registration>,
        output_root: Option<&OutputRoot>,
        credential: &CliCredential,
    ) -> std::io::Result<(tokio::process::Child, Held, Option<Pid>)> {
        // A finished leader/code file is not group absence. This also checks
        // aliases whose authoritative stream ID differs from storage, and
        // refuses corrupt/ambiguous records instead of overwriting them.
        let record = Self::held_record(dir, &launch.conversation)?.map(|(path, _)| path);
        let dir = dir.join(&launch.conversation);
        let mut prior = record.into_iter().collect::<Vec<_>>();
        if dir.try_exists()? && !prior.contains(&dir) {
            prior.push(dir.clone());
        }
        let mut checked = Vec::new();
        for path in prior {
            let meta = read_held_metadata(&path.join("meta.json"))?;
            if meta.session != session || meta.conversation != meta.launch.conversation {
                return Err(std::io::Error::other(
                    "Held Claude Code reservation belongs to a different session or has inconsistent identity",
                ));
            }
            if meta.pgid <= 0 || !matches!(group_probe(Pid::from_raw(meta.pgid)), Err(nix::errno::Errno::ESRCH)) {
                return Err(std::io::Error::new(std::io::ErrorKind::AlreadyExists, "Held Claude Code group has not confirmed absence"));
            }
            checked.push((path, meta));
        }
        // Validate every alias and exact-path reservation before deleting any.
        for (path, meta) in checked {
            std::fs::remove_dir_all(&path)?;
            if let Some(root) = meta.output_root {
                let _ = std::fs::remove_dir_all(root);
            }
        }
        std::fs::create_dir_all(dir.parent().expect("held runtime parent"))?;
        // Reserve exclusively: another publisher after the absence check
        // cannot have its record or FIFO silently replaced.
        std::fs::create_dir(&dir)?;
        struct Unstarted<'a>(Option<&'a Path>);
        impl Drop for Unstarted<'_> {
            fn drop(&mut self) {
                if let Some(dir) = self.0 {
                    let _ = std::fs::remove_dir_all(dir);
                }
            }
        }
        let mut unstarted = Unstarted(Some(&dir));
        // Publish identity before creating any FIFO or starting a process.
        // A crash during preparation leaves a recognizable reservation, not
        // an anonymous runtime that poisons every other session's lookup.
        // Zero PGIDs deliberately keep this conversation fail-closed until
        // the actual process identity has been published below.
        let mut meta = HeldMeta {
            session: session.to_owned(),
            conversation: launch.conversation.clone(),
            pgid: 0,
            keeper: 0,
            output_root: output_root.map(|r| r.0.clone()),
            token: mcp.map(|m| m.token().to_owned()),
            launch: launch.clone(),
            credential_revision: credential.revision.clone(),
            managed_cli_auth: !credential.token.is_empty(),
            keep_warm: None,
        };
        let publish = |meta: &HeldMeta| -> std::io::Result<()> {
            let tmp = dir.join("meta.next");
            std::fs::write(&tmp, serde_json::to_vec(meta).map_err(std::io::Error::other)?)?;
            std::fs::rename(tmp, dir.join("meta.json"))
        };
        publish(&meta)?;
        let fifo = dir.join("in");
        nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).map_err(std::io::Error::from)?;
        // The worker's end reads too, so opening it never waits; with it
        // open, opening the process's end doesn't either.
        let writer = std::fs::OpenOptions::new().read(true).write(true).open(&fifo)?;
        let writer = tokio::net::unix::pipe::Sender::from_file(writer)?;
        let reader = std::fs::OpenOptions::new().read(true).open(&fifo)?;
        let std_cmd = cmd.as_std();
        let program = std_cmd.get_program().to_owned();
        let args: Vec<std::ffi::OsString> = std_cmd.get_args().map(|a| a.to_owned()).collect();
        let envs: Vec<(std::ffi::OsString, Option<std::ffi::OsString>)> =
            std_cmd.get_envs().map(|(k, v)| (k.to_owned(), v.map(|v| v.to_owned()))).collect();
        let mut wrapped = c6_tools::process::session_command("/bin/sh");
        let wrapper = if credential.token.is_empty() {
            r#""$@"; echo $? > "$C6_HELD_CODE""#
        } else {
            // POSIX awk is available on our Linux/macOS workers. It reads the
            // secret from its inherited environment, never argv or a file.
            // Literal substring replacement (not a regex) is sufficient for
            // the validated ASCII setup-token alphabet. Flush every line so a
            // live turn is visible before the CLI exits. Both filters belong
            // to the held process group and outlive the worker along with it.
            r#"filter='BEGIN { token = ENVIRON["CLAUDE_CODE_OAUTH_TOKEN"] }
{
    text = $0; clean = ""
    while (length(token) && (at = index(text, token))) {
        clean = clean substr(text, 1, at - 1) "[redacted]"
        text = substr(text, at + length(token))
    }
    print clean text
    fflush()
}'
/usr/bin/awk "$filter" < "$C6_HELD_OUT_PIPE" & out=$!
/usr/bin/awk "$filter" < "$C6_HELD_ERR_PIPE" >&2 & err=$!
"$@" > "$C6_HELD_OUT_PIPE" 2> "$C6_HELD_ERR_PIPE"
code=$?
wait "$out" || code=1
wait "$err" || code=1
echo "$code" > "$C6_HELD_CODE""#
        };
        wrapped.arg("-c").arg(wrapper).arg("sh").arg(&program).args(&args);
        for (k, v) in envs {
            match v {
                Some(v) => wrapped.env(k, v),
                None => wrapped.env_remove(k),
            };
        }
        if !credential.token.is_empty() {
            for name in ["out.pipe", "err.pipe"] {
                nix::unistd::mkfifo(&dir.join(name), nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR)
                    .map_err(std::io::Error::from)?;
            }
            wrapped.env("C6_HELD_OUT_PIPE", dir.join("out.pipe")).env("C6_HELD_ERR_PIPE", dir.join("err.pipe"));
        }
        wrapped
            .env("C6_HELD_CODE", dir.join("code"))
            .current_dir(cwd)
            .stdin(Stdio::from(reader))
            .stdout(Stdio::from(std::fs::File::create(dir.join("out"))?))
            .stderr(Stdio::from(std::fs::File::create(dir.join("err"))?))
            .process_group(0);
        // Allocate the parking pipe before starting the CLI: allocation
        // failure must not strand an already-started wrapper.
        #[cfg(target_os = "macos")]
        let mut keeper_command = darwin_keeper_command(&fifo)?;
        let child = wrapped.spawn()?;
        // From here on, even a failed keeper spawn must retain the record:
        // a wrapper may be live and only ownership-aware cleanup may retire it.
        unstarted.0 = None;
        drop(unstarted);
        let pgid = child.id().map(|id| Pid::from_raw(id as i32));
        meta.pgid = pgid.map_or(0, |p| p.as_raw());
        publish(&meta)?;
        // Holds the pipe open while no worker does, so the process never
        // reads an end of its input by a restart; in its process group, so
        // stopping it stops the keeper too.
        #[cfg(not(target_os = "macos"))]
        let mut keeper = {
            let program = r#"exec 3<>"$0"; exec sleep 2147483647"#;
            c6_tools::process::session_command("/bin/sh")
                .arg("-c")
                .arg(program)
                .arg(&fifo)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .process_group(pgid.map_or(0, |p| p.as_raw()))
                .spawn()?
        };
        #[cfg(target_os = "macos")]
        let mut keeper = {
            let keeper = keeper_command.process_group(pgid.map_or(0, |p| p.as_raw())).spawn()?;
            // Do not retain parent pipe ends: the keeper alone owns its
            // lifetime, including across worker exit/adoption.
            drop(keeper_command);
            keeper
        };
        let keeper_pid = Pid::from_raw(keeper.id().expect("spawned keeper") as i32);
        // Reap it while this worker lives, without owning its lifetime. A
        // dropped wait on worker restart must not kill the detached keeper.
        tokio::spawn(async move {
            let _ = keeper.wait().await;
        });
        let keeper = keeper_pid;
        *stdin.try_lock().map_err(|_| std::io::Error::other("the session's Claude Code input is busy"))? = Some(ClaudeInput::Fifo(writer));
        meta.keeper = keeper.as_raw();
        publish(&meta)?;
        std::fs::write(dir.join("offset"), "0")?;
        Ok((child, Held { dir, keeper, offset: Arc::new(std::sync::atomic::AtomicU64::new(0)), done: false, stop_on_drop: false }, pgid))
    }

    /// The storage path stays fixed: the wrapper still writes its exit code
    /// there. A streamed authoritative session ID may change, so resolve by
    /// metadata, never by falling back to a different conversation's process.
    pub(crate) fn held_record(held: &Path, conversation: &str) -> std::io::Result<Option<(PathBuf, Option<String>)>> {
        let entries = match std::fs::read_dir(held) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut found = None;
        for entry in entries {
            let dir = entry?.path();
            if !dir.is_dir() {
                continue;
            }
            let Some(meta) = held_metadata_for_scan(&dir) else {
                prune_held_stub(&dir, std::time::SystemTime::now());
                continue;
            };
            if meta.pgid == 0 && prune_held_stub(&dir, std::time::SystemTime::now()) {
                continue;
            }
            if meta.conversation == conversation && meta.launch.conversation == conversation {
                if found.is_some() {
                    return Err(std::io::Error::other("Multiple held runtimes claim the same Claude Code conversation"));
                }
                found = Some((dir, meta.token));
            }
        }
        Ok(found)
    }

    /// The sessions previous workers left held processes for.
    pub(crate) fn held_sessions(held: &Path) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(held) else { return Vec::new() };
        let now = std::time::SystemTime::now();
        entries
            .flatten()
            .filter_map(|entry| {
                let dir = entry.path();
                if !dir.is_dir() {
                    return None;
                }
                let meta = held_metadata_for_scan(&dir);
                if meta.as_ref().is_some_and(|m| m.pgid == 0) && prune_held_stub(&dir, now) {
                    return None;
                }
                if meta.is_none() {
                    prune_held_stub(&dir, now);
                }
                meta
            })
            .map(|m| m.session)
            .collect()
    }

    /// Takes up the held process a previous worker left for `launch`'s
    /// conversation, where it had read up to (docs/restarts.md §3). None:
    /// there is none, or it has ended (its folder is cleared).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn attach(
        held: &Path,
        conversation: &str,
        cwd: &Path,
        model: &str,
        stdin: Stdin,
        mcp: Option<crate::mcp_bridge::Registration>,
        observer: Option<Arc<Observer>>,
    ) -> Option<Self> {
        let (dir, _) = Self::held_record(held, conversation).ok()??;
        let meta = read_held_metadata(&dir.join("meta.json")).ok()?;
        if meta.conversation != conversation || meta.launch.conversation != conversation {
            return None;
        }
        let launch = meta.launch.clone();
        let pg = Pid::from_raw(meta.pgid);
        if meta.pgid <= 0 {
            return None;
        }
        if matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)) {
            let _ = std::fs::remove_dir_all(&dir);
            if let Some(r) = &meta.output_root {
                let _ = std::fs::remove_dir_all(r);
            }
            return None;
        }
        // A replacement has retired this runtime, even if a live keeper can
        // still prove ownership. Its journal PGID is cleanup-only until absence.
        if dir.join("retiring").try_exists().ok()? {
            return None;
        }
        if !held_group_owned(&meta, &dir) {
            return None;
        }
        if dir.join("code").exists() || held_leader_exited(pg) {
            // Finished or its wrapper died without writing code: close only a
            // freshly identified group, never signal the persisted keeper PID
            // blindly. Leader death is not group absence; keep its record if
            // any descendants still prevent absence confirmation.
            let _ = killpg(pg, Signal::SIGKILL);
            // Darwin can report EPERM while killed members are still exiting
            // and cannot yet supply a stable zombie-only absence proof. Use
            // the bounded cleanup wait, not the first refusal as its result.
            wait_group_absence_until(tokio::time::Instant::now() + Duration::from_secs(3), || group_probe(pg)).await;
            if matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)) {
                let _ = std::fs::remove_dir_all(&dir);
                if let Some(r) = &meta.output_root {
                    let _ = std::fs::remove_dir_all(r);
                }
            }
            return None;
        }
        let writer = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("in")).ok()?;
        *stdin.try_lock().ok()? = Some(ClaudeInput::Fifo(tokio::net::unix::pipe::Sender::from_file(writer).ok()?));
        let offset =
            meta.keep_warm.as_ref().map(|warm| warm.offset).unwrap_or_else(|| {
                std::fs::read_to_string(dir.join("offset")).ok().and_then(|o| o.trim().parse::<u64>().ok()).unwrap_or(0)
            });
        let lines = follow_held(dir.clone(), offset, pg);
        info!(conversation = %launch.conversation, offset, "took up a Claude Code process the previous worker held");
        let mut mapper = Mapper {
            turn: 0,
            scope: launch.conversation.clone(),
            output_root: meta.output_root.clone(),
            saw_output: true,
            result: None,
            interrupted: false,
            observer,
            calls: HashMap::new(),
            main_calls: HashSet::new(),
            mcp_calls: HashSet::new(),
            children: HashMap::new(),
            backgrounded: HashSet::new(),
            task_calls: HashMap::new(),
            call_tasks: HashMap::new(),
            call_usage: HashMap::new(),
            per_call: false,
        };
        if let Some(warm) = &meta.keep_warm {
            for task in &warm.native_tasks {
                mapper.native_task(task);
            }
        }
        let task_labels = meta.keep_warm.as_ref().map(|warm| warm.task_labels.clone()).unwrap_or_default();
        let subagent_tasks = meta.keep_warm.as_ref().map(|warm| warm.subagent_tasks.clone()).unwrap_or_default();
        let warm_work = meta.keep_warm.as_ref().is_some_and(|warm| warm.converted);
        let mut warm_lines = if warm_work { meta.keep_warm.as_ref().expect("checked").lines.clone() } else { Default::default() };
        // The last frame is the one that woke the normal turn. next_line
        // offers it to the actor; the turn replays its predecessors first.
        if warm_work {
            warm_lines.pop_back();
        }
        Some(Self {
            child: None,
            stdin,
            lines,
            held: Some(Held {
                dir,
                keeper: Pid::from_raw(meta.keeper),
                offset: Arc::new(std::sync::atomic::AtomicU64::new(offset)),
                done: false,
                stop_on_drop: false,
            }),
            stderr: None,
            cli_credential_revision: meta.credential_revision,
            managed_cli_auth: meta.managed_cli_auth,
            pgid: Some(pg),
            launch,
            resumed: true,
            initialized_reset: false,
            model: model.to_owned(),
            mapper,
            unconfirmed: Default::default(),
            pending: None,
            keep_warm: meta.keep_warm,
            warm_lines,
            warm_work,
            notified: Vec::new(),
            task_labels,
            subagent_tasks,
            unwoken: Vec::new(),
            wake_due: None,
            native_reply_pending: false,
            after_stop: None,
            quiet: false,
            unshown: false,
            cwd: cwd.to_owned(),
            transcripts: transcripts_root(),
            last_uuid: None,
            boundary: Boundary::default(),
            turn_tasks: Vec::new(),
            stop_mark: None,
            idle_since: tokio::time::Instant::now(),
            ended_on_idle: false,
            send_now: None,
            old_send_now: false,
            checked_init: false,
            registration: mcp,
            pidfile: None,
            _output_root: None,
        })
    }

    /// A line was taken from a held process's output: a restarted worker
    /// reads on from after it (deltas as they stream aren't saved one by
    /// one: they're shown only while live).
    fn consumed(&mut self, end: u64, v: &Value) {
        if v["parent_tool_use_id"].is_null()
            && let Some(id) = v["session_id"].as_str().filter(|id| !id.is_empty())
        {
            if let Some(h) = &self.held {
                // Persist the identity before the offset: a crash may replay
                // this line, but must never skip the only proof of its branch.
                let update = || -> std::io::Result<()> {
                    let path = h.dir.join("meta.json");
                    let mut meta = read_held_metadata(&path)?;
                    if meta.conversation != id || meta.launch.conversation != id {
                        meta.conversation = id.into();
                        meta.launch.conversation = id.into();
                        let tmp = h.dir.join("meta.next");
                        std::fs::write(&tmp, serde_json::to_vec(&meta).map_err(std::io::Error::other)?)?;
                        std::fs::rename(tmp, path)?;
                    }
                    Ok(())
                };
                if let Err(e) = update() {
                    warn!("persisting held Claude Code conversation identity: {e}");
                    return;
                }
            }
            self.launch.conversation = id.into();
        }
        if let Some(h) = &self.held
            && end > 0
        {
            h.offset.store(end, std::sync::atomic::Ordering::SeqCst);
            if v["type"] != "stream_event" && self.keep_warm.is_none() {
                let _ = std::fs::write(h.dir.join("offset"), end.to_string());
            }
        }
        if let Some(warm) = self.keep_warm.as_mut().filter(|warm| warm.converted) {
            // Once maintenance turns into work, every newly read frame is a
            // durable replay item until its normal handler acknowledges it.
            warm.lines.push_back(v.clone());
            if let Err(error) = self.persist_keep_warm() {
                warn!(%error, "persisting converted Claude Code maintenance output; retaining the prior replay cursor");
            }
        }
    }

    /// Recovery keeps the runtime and its FIFO until the durable PGID fence
    /// is clear. Reap an exited wrapper we started so its zombie does not
    /// itself keep that fence closed. This never waits or sends a signal;
    /// the caller still needs fresh confirmation for the whole group.
    fn reap_exited_child(&mut self) {
        if let Some(child) = &mut self.child
            && let Err(error) = child.try_wait()
        {
            warn!(%error, "reaping the Claude Code child before recovery cleanup");
        }
    }

    /// Waits for it to end: as this worker's child, or, held by a previous
    /// worker, until its exit code is written or its wrapper is gone.
    async fn wait_exit(&mut self) -> String {
        if let Some(c) = self.child.as_mut() {
            let status = c.wait().await.map(|s| s.to_string()).unwrap_or_else(|e| e.to_string());
            // Reap the wrapper first, but report the CLI's recorded status:
            // the wrapper's final `echo` normally exits successfully itself.
            if let Some(h) = &self.held
                && let Ok(code) = std::fs::read_to_string(h.dir.join("code"))
            {
                return format!("exit status: {}", code.trim());
            }
            return status;
        }
        let Some(h) = &self.held else { return String::new() };
        let code = h.dir.join("code");
        loop {
            if let Ok(c) = std::fs::read_to_string(&code) {
                return format!("exit status: {}", c.trim());
            }
            if self.pgid.is_none_or(held_leader_exited) {
                return "gone".into();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// What it wrote to stderr: its pipe's, or a held process's file.
    async fn stderr_text(&mut self) -> String {
        if let Some(t) = self.stderr.take() {
            return t.await.unwrap_or_default();
        }
        self.held.as_ref().and_then(|h| std::fs::read_to_string(h.dir.join("err")).ok()).unwrap_or_default()
    }

    /// It has ended (or is stopped on purpose): a held process's folder,
    /// keeper and guidance go with it.
    fn release_held(&mut self) {
        if self.pgid.is_some_and(|pg| !matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH))) {
            // Leader exit is not group absence. Keep cleanup authority and
            // its durable barrier until every descendant/keeper is gone.
            return;
        }
        if let Some(h) = &mut self.held
            && !h.done
        {
            h.done = true;
            let _ = std::fs::remove_dir_all(&h.dir);
            if let Some(r) = &self.mapper.output_root {
                let _ = std::fs::remove_dir_all(r);
            }
        }
    }

    /// carbon6's tools it calls from now on belong to the turn `cancel` stops.
    pub fn set_turn_cancel(&self, cancel: &CancellationToken) {
        if let Some(r) = &self.registration {
            r.set_cancel(cancel);
        }
    }

    /// One of its background tasks is running.
    pub fn tasks_running(&self) -> bool {
        self.mapper
            .observer
            .as_ref()
            .is_some_and(|o| o.tools.background.list().iter().any(|t| t.kind == c6_tools::TaskKind::ClaudeCode && t.running))
    }

    pub fn keep_warm_pending(&self) -> bool {
        self.keep_warm.is_some()
    }

    /// A conservative request-start bound, persisted before maintenance is
    /// written. The SDK does not expose the server's actual dispatch time.
    pub fn keep_warm_request_started_ms(&self) -> Option<i64> {
        self.keep_warm.as_ref().filter(|warm| !warm.converted).map(|warm| warm.request_started_ms).filter(|ms| *ms > 0)
    }

    fn acknowledge_warm_work(&mut self, line: &Value) -> anyhow::Result<()> {
        let Some(warm) = self.keep_warm.as_mut().filter(|warm| warm.converted) else { return Ok(()) };
        anyhow::ensure!(warm.lines.front() == Some(line), "Claude Code converted maintenance replay is out of order");
        warm.lines.pop_front();
        self.persist_keep_warm()?;
        Ok(())
    }

    fn finish_warm_work(&mut self) -> anyhow::Result<()> {
        if self.keep_warm.as_ref().is_some_and(|warm| warm.converted) {
            anyhow::ensure!(
                self.keep_warm.as_ref().expect("checked").lines.is_empty(),
                "Claude Code converted maintenance still has unhandled output"
            );
            self.keep_warm = None;
            self.persist_keep_warm()?;
        }
        Ok(())
    }

    /// The maintenance state and its output cursor advance together. While it
    /// exists, attach uses this cursor rather than the ordinary read offset.
    fn persist_keep_warm(&mut self) -> std::io::Result<()> {
        let Some(held) = &self.held else { return Ok(()) };
        let offset = held.offset.load(std::sync::atomic::Ordering::SeqCst);
        if let Some(warm) = &mut self.keep_warm {
            warm.offset = offset;
            warm.task_labels = self.task_labels.clone();
            warm.subagent_tasks = self.subagent_tasks.clone();
            warm.native_tasks = self
                .mapper
                .observer
                .as_ref()
                .into_iter()
                .flat_map(|o| o.tools.background.list())
                .filter(|t| t.kind == c6_tools::TaskKind::ClaudeCode && t.running)
                .filter_map(|task| {
                    let id: Vec<String> = serde_json::from_str(task.id.strip_prefix("claude:")?).ok()?;
                    if id.len() != 4 || id[0] != self.mapper.scope {
                        return None;
                    }
                    let native_type = self.task_labels.get(&id[1]).map(|(_, kind)| kind.as_str()).unwrap_or_default();
                    Some(serde_json::json!({
                        "type":"system", "subtype":"task_started", "task_id":id[1],
                        "run_id":(id[2] == "run").then_some(&id[3]),
                        "description":task.description, "task_type":native_type,
                        "is_backgrounded":true, "owned_by_subagent":self.subagent_tasks.contains(&id[1]),
                    }))
                })
                .collect();
        }
        let mut meta = read_held_metadata(&held.dir.join("meta.json"))?;
        meta.keep_warm = self.keep_warm.clone();
        if meta.keep_warm.is_none() {
            // Clear only after the ordinary cursor covers the completed
            // exchange. A crash before the rename still restores its UUID.
            std::fs::write(held.dir.join("offset"), offset.to_string())?;
        }
        let tmp = held.dir.join("meta.next");
        std::fs::write(&tmp, serde_json::to_vec(&meta).map_err(std::io::Error::other)?)?;
        std::fs::rename(tmp, held.dir.join("meta.json"))
    }

    /// Writes a maintenance input to this same runtime. In particular, native
    /// tasks must never be restarted to trim their context: defer trimming
    /// until they finish and the session is quiet.
    /// The actor checks background-wait eligibility: carbon6-held work also
    /// qualifies even when this process has no native tasks of its own.
    #[cfg(test)]
    pub async fn send_keep_warm(&mut self, text: &str, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        self.send_keep_warm_inner(text, sink, None).await
    }

    pub async fn send_keep_warm_until(
        &mut self,
        text: &str,
        sink: &Arc<dyn EventSink>,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<()> {
        self.send_keep_warm_inner(text, sink, Some(crate::keep_warm::CacheDeadline::new(deadline))).await
    }

    async fn send_keep_warm_inner(
        &mut self,
        text: &str,
        _sink: &Arc<dyn EventSink>,
        deadline: Option<crate::keep_warm::CacheDeadline>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.keep_warm.is_none() && self.pending.is_none() && self.warm_lines.is_empty() && self.unconfirmed.is_empty(),
            "Claude Code already has input or output pending"
        );
        let uuid = uuid::Uuid::now_v7().to_string();
        let line = serde_json::json!({
            "type": "user", "uuid": uuid, "session_id": "", "parent_tool_use_id": null,
            "message": {"role": "user", "content": text},
        });
        // A maintenance input must fit one atomic pipe write. A worker lost
        // during a long, partial JSON write must not corrupt the next input
        // or require killing the CLI and its native background tasks.
        anyhow::ensure!(line.to_string().len() < ATOMIC_INPUT_LIMIT, "Claude Code keep-warm prompt exceeds the atomic pipe-write limit");
        anyhow::ensure!(deadline.is_none_or(|at| !at.expired()), "Claude Code keep-warm deadline expired before dispatch");
        self.track().await?;
        self.keep_warm = Some(WarmReply {
            uuid: uuid.clone(),
            lines: Default::default(),
            text: String::new(),
            offset: 0,
            native_tasks: Vec::new(),
            task_labels: HashMap::new(),
            subagent_tasks: HashSet::new(),
            accounting_start_seq: None,
            usages_logged: 0,
            pending_result: None,
            converted: false,
            request_started_ms: c6_core::now_ms(),
        });
        self.persist_keep_warm()?;
        info!(session = %self.launch.conversation, request_started_ms = ?self.keep_warm_request_started_ms(), "Claude Code cache maintenance input persisted");
        if deadline.is_some_and(|at| at.expired()) {
            // Nothing has reached stdin. Expiry during tracking/persistence is
            // therefore unambiguous, unlike cancellation of an actual write.
            self.keep_warm = None;
            self.persist_keep_warm()?;
            anyhow::bail!("Claude Code keep-warm deadline expired before stdin write");
        }
        // Unlike write_in_turn, cancellation of this atomic write never
        // retires the runtime. Keep the marker on timeout: delivery may have
        // happened, and adoption must not retry an ambiguous ping.
        let write_limit = tokio::time::Instant::now() + Duration::from_secs(5);
        let write_limit = deadline.map_or(write_limit, |at| at.instant.min(write_limit));
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(write_limit) => anyhow::bail!("Claude Code keep-warm input timed out; delivery remains pending"),
            written = write_line(&self.stdin, &line) => written?,
        }
        Ok(())
    }

    /// Returns true when this line is part of the maintenance exchange, not
    /// ordinary work. Only the final result commits the quiet accounting.
    async fn warm_line(&mut self, v: &Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<bool> {
        if self.keep_warm.is_some() && v["type"] == "system" && v["subtype"] == "init" {
            self.check_init(v, sink).await?;
        }
        let Some(warm) = self.keep_warm.as_mut() else { return Ok(false) };
        if warm.converted {
            return Ok(false);
        }
        if !v["parent_tool_use_id"].is_null() {
            return Ok(false);
        }
        if v["type"] == "user" && v["uuid"].as_str() == Some(warm.uuid.as_str()) {
            self.ended_on_idle = false;
            self.persist_keep_warm()?;
            return Ok(true);
        }
        let main = matches!(v["type"].as_str(), Some("assistant" | "stream_event" | "result" | "user"))
            || (v["type"] == "system" && matches!(v["subtype"].as_str(), Some("init" | "session_state_changed")));
        if !main {
            return Ok(false);
        }
        if v["type"] == "stream_event" && v["event"]["delta"]["type"] == "text_delta" {
            warm.text.push_str(v["event"]["delta"]["text"].as_str().unwrap_or_default());
        }
        let tools = v["event"]["content_block"]["type"] == "tool_use";
        let work = tools
            || !"ok".starts_with(warm.text.trim())
            || (v["type"] == "user")
            || (v["type"] == "assistant"
                && v["message"]["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|b| b["type"] == "tool_use" || (b["type"] == "text" && b["text"].as_str().is_some_and(|s| s.trim() != "ok"))))
            || (v["type"] == "result"
                && v["is_error"] != true
                && v["result"].as_str().is_some_and(|s| !s.trim().is_empty() && s.trim() != "ok"));
        if work {
            self.warm_lines.extend(warm.lines.iter().cloned());
            warm.lines.push_back(v.clone());
            warm.converted = true;
            self.warm_work = true;
            self.ended_on_idle = false;
            // Persist the entire conversion, including its triggering frame,
            // before letting the actor start normal transcript/tool handling.
            self.persist_keep_warm()?;
            info!(session = %self.launch.conversation, "Claude Code started work during cache maintenance; continuing as a normal turn");
            sink.append(session_event::Kind::Notice(c6_proto::Notice {
                title: "Cache maintenance started work".into(),
                message: "Claude Code did more than acknowledge the keep-warm input; its work continues as a normal turn.".into(),
                quiet: true,
                ..Default::default()
            }))
            .await?;
            return Ok(false);
        }
        warm.lines.push_back(v.clone());
        if v["type"] != "result" {
            self.persist_keep_warm()?;
            return Ok(true);
        }
        let warm = self.keep_warm.as_mut().expect("checked");
        warm.pending_result = Some(v.clone());
        let mut calls = std::collections::BTreeMap::new();
        for line in &warm.lines {
            if line["type"] == "assistant" && line["message"]["usage"].is_object() {
                let message = &line["message"];
                calls.insert(
                    message["id"].as_str().unwrap_or_default().to_owned(),
                    (message["model"].as_str().unwrap_or_default().to_owned(), message["usage"].clone()),
                );
            }
        }
        if calls.is_empty() && v["usage"].is_object() {
            let model = v["modelUsage"].as_object().and_then(|m| m.keys().next().cloned()).unwrap_or_default();
            calls.insert(String::new(), (model, v["usage"].clone()));
        }
        let mut usages = Vec::new();
        for (model, observed) in calls.into_values() {
            let window = v["modelUsage"][&model]["contextWindow"].as_u64().unwrap_or_else(|| window_of(&model));
            let mut used = usage(model, &observed, window);
            used.keep_warm = true;
            // Missing/empty usage is not evidence of a refreshed cache. In
            // particular an SDK error must not fabricate a successful ping.
            if used.input_tokens > 0 || used.output_tokens > 0 || used.cache_read_tokens > 0 || used.cache_write_tokens > 0 {
                usages.push(used);
            }
        }
        let cache_observed = usages.iter().any(|u| u.cache_read_tokens > 0 || u.cache_write_tokens > 0);
        let failed = v["is_error"] == true || !cache_observed;
        if self.keep_warm.as_ref().expect("checked").accounting_start_seq.is_none() {
            let seq = sink
                .append(session_event::Kind::Notice(c6_proto::Notice {
                    title: if failed { "Cache maintenance failed" } else { "Kept cache warm" }.into(),
                    message: if v["is_error"] == true {
                        v["result"].as_str().unwrap_or("Claude Code could not keep the cache warm.").into()
                    } else if !cache_observed {
                        "Claude Code returned no cache telemetry; no cache refresh was confirmed.".into()
                    } else {
                        String::new()
                    },
                    quiet: true,
                    ..Default::default()
                }))
                .await?;
            self.keep_warm.as_mut().expect("checked").accounting_start_seq = Some(seq);
            self.persist_keep_warm()?;
        }
        // Appending usage and clearing a JSON record cannot be one atomic
        // transaction. Reconcile against the actual journal, not just an
        // in-memory counter: a worker may die immediately after append returns.
        let recorded = self.warm_accounting_events().await?;
        let committed: Vec<_> = recorded
            .iter()
            .filter_map(|event| match &event.kind {
                Some(session_event::Kind::Usage(used)) if used.keep_warm => Some(used),
                _ => None,
            })
            .collect();
        anyhow::ensure!(
            committed.len() <= usages.len() && committed.iter().zip(&usages).all(|(a, b)| *a == b),
            "Claude Code maintenance accounting disagrees with its durable receipt"
        );
        let logged = if self.mapper.observer.is_some() { committed.len() } else { self.keep_warm.as_ref().expect("checked").usages_logged };
        for (index, used) in usages.into_iter().enumerate().skip(logged) {
            sink.append(session_event::Kind::Usage(used)).await?;
            self.keep_warm.as_mut().expect("checked").usages_logged = index + 1;
            self.persist_keep_warm()?;
        }
        if failed {
            // Bill real error usage, but don't let its timestamp certify a
            // successful refresh. Reuse the actor's durable attempt claim to
            // disqualify that new usage clock until real work makes a call.
            let events = self.warm_accounting_events().await?;
            if let Some(call_ms) = events.iter().rev().find_map(|event| {
                matches!(&event.kind, Some(session_event::Kind::Usage(used)) if used.keep_warm).then_some(event.ts_ms)
            }) && !events.iter().any(|event| matches!(&event.kind,
                Some(session_event::Kind::Notice(note)) if note.quiet && note.title == "Cache maintenance attempted" && note.message == call_ms.to_string())) {
                sink.append(session_event::Kind::Notice(c6_proto::Notice {
                    title: "Cache maintenance attempted".into(), message: call_ms.to_string(), quiet: true,
                    priority: "low".into(),
                })).await?;
            }
        }
        self.keep_warm = None;
        self.persist_keep_warm()?;
        // A later idle edge belongs to this exchange, not the previous turn.
        self.ended_on_idle = false;
        Ok(true)
    }

    async fn warm_accounting_events(&self) -> anyhow::Result<Vec<SessionEvent>> {
        let Some(observer) = &self.mapper.observer else { return Ok(Vec::new()) };
        let Some(seq) = self.keep_warm.as_ref().and_then(|warm| warm.accounting_start_seq) else { return Ok(Vec::new()) };
        observer.journal.events_after_owned(&observer.session_id, seq, u32::MAX, observer.ownership_epoch).await
    }

    /// When it may be closed, after `idle` with nothing to do; `None` while
    /// it has work.
    pub fn idle_until(&self, idle: Duration) -> Option<tokio::time::Instant> {
        (self.unconfirmed.is_empty() && self.pending.is_none() && !self.keep_warm_pending() && !self.tasks_running())
            .then_some(self.idle_since + idle)
    }

    /// Context maintenance must not lose native work or a notification waiting
    /// to start a turn. carbon6-held work survives this CLI's restart.
    pub(crate) fn trim_quiet(&self) -> bool {
        self.idle_until(Duration::ZERO).is_some()
            && self.lines.is_empty()
            && self.held.as_ref().is_none_or(|h| {
                std::fs::metadata(h.dir.join("out")).is_ok_and(|meta| meta.len() == h.offset.load(std::sync::atomic::Ordering::SeqCst))
            })
            && self.unwoken.is_empty()
            && self.wake_due.is_none()
            && !self.native_reply_pending
    }

    /// A handshake alone isn't enough: the branch must have its own native
    /// transcript (not the source's file) before ordinary promotion or idle
    /// retirement can safely leave the next turn to a different process.
    pub(crate) fn reset_waiting_for_transcript(&self) -> bool {
        self.initialized_reset
            && !self
                .transcripts
                .as_ref()
                .and_then(|root| transcript_of(root, &self.cwd, &self.launch.conversation))
                .and_then(|path| std::fs::metadata(path).ok())
                .is_some_and(|meta| meta.len() > 0)
    }

    /// Changed launch settings (including cache defaults) wait until no turn,
    /// unconfirmed input or background task can be lost. Quiet non-held
    /// processes with resumable history are also promoted to held transport.
    pub(crate) fn replacement_ready(&self, launch: &Launch) -> bool {
        self.trim_quiet() && (self.launch() != launch || (!self.is_held() && !self.reset_waiting_for_transcript()))
    }

    pub(crate) fn uses_credential(&self, credential: &CliCredential) -> bool {
        self.cli_credential_revision == credential.revision && self.managed_cli_auth == !credential.token.is_empty()
    }

    pub(crate) fn credential_revision(&self) -> &str {
        &self.cli_credential_revision
    }

    /// The next line it wrote (`None`: it exited). For a session's actor
    /// while no turn runs; pass the line to [`Process::idle_line`].
    pub async fn next_line(&mut self) -> Option<Value> {
        if self.warm_work
            && self.pending.is_none()
            && let Some(warm) = self.keep_warm.as_ref().filter(|warm| warm.converted)
            && !warm.lines.is_empty()
        {
            return warm.lines.back().cloned();
        }
        if let Some(result) = self.keep_warm.as_mut().and_then(|warm| warm.pending_result.take()) {
            return Some(result);
        }
        let (end, v) = self.lines.recv().await?;
        self.consumed(end, &v);
        Some(v)
    }

    /// A line that came while no turn ran. Background-task updates and
    /// Claude Code's subagents' traffic are recorded at once; anything else
    /// begins a turn (Claude Code woke on a task's notification, or took an
    /// input written during the last turn): it is kept for that turn, and
    /// this returns true.
    pub async fn idle_line(&mut self, v: Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<bool> {
        // A result can trail the authoritative idle edge. It belongs to the
        // turn already closed, not a new notification-only turn.
        if self.trailing_result(&v) {
            return Ok(false);
        }
        if self.warm_line(&v, sink).await? {
            return Ok(false);
        }
        // A long task can end after the last turn's idle deadline. Once
        // its update clears tasks_running(), give Claude Code a fresh idle
        // interval to reply, rather than closing stdin on the next actor
        // iteration and leaving that reply unread during shutdown.
        self.idle_since = tokio::time::Instant::now();
        if self.begins_turn(&v) {
            // Right after you stopped a turn, with nothing of yours waiting
            // and none of its tasks ended since, Claude Code starts a turn
            // for the notifications it queued during the one you stopped
            // (seen with 2.1.311): that is the stop's doing, so it is stopped
            // too, and they reach the agent with your next message.
            self.quiet = !self.warm_work && self.unconfirmed.is_empty() && self.after_stop.is_some_and(|t| tokio::time::Instant::now() < t);
            self.pending = Some(v);
            // It woke by itself: that turn hears about what ended.
            self.unwoken.clear();
            self.wake_due = None;
            return Ok(true);
        }
        self.side_line(&v, sink).await?;
        if v["parent_tool_use_id"].is_null() && v["type"] == "system" {
            let status = match v["subtype"].as_str() {
                Some("task_notification") => v["status"].as_str(),
                Some("task_updated") => v["patch"]["status"].as_str(),
                _ => None,
            };
            if matches!(status, Some("completed" | "failed" | "stopped" | "killed"))
                && v["task_id"].as_str().is_some_and(|id| !self.subagent_tasks.contains(id))
            {
                self.native_reply_pending = true;
            } else if v["subtype"] == "session_state_changed" && v["state"] == "idle" {
                self.native_reply_pending = false;
            }
        }
        if v["type"] == "system"
            && v["subtype"] == "task_notification"
            && v["parent_tool_use_id"].is_null()
            && let Some(status) = v["status"].as_str().filter(|s| matches!(*s, "completed" | "failed"))
        {
            // A task that ended on its own (a stop's are stopped or killed):
            // a turn Claude Code starts now is for it, and goes ahead.
            self.after_stop = None;
            // One of its own tasks ended while it waits. Claude Code usually
            // starts a turn for it; when it doesn't (seen with a long build),
            // the agent would wait for good, so the session tells it.
            if !v["task_id"].as_str().is_some_and(|t| self.subagent_tasks.contains(t)) {
                self.unwoken.push((unwoken_notice(&v, status), sdk_task_notice(&v, &self.task_labels)));
                self.wake_due.get_or_insert_with(|| tokio::time::Instant::now() + WAKE_GRACE);
            }
        }
        if self.keep_warm.is_some() {
            self.persist_keep_warm()?;
        }
        self.acknowledge_warm_work(&v)?;
        Ok(false)
    }

    /// When the session should tell the agent about tasks that ended while
    /// no turn ran, if Claude Code hasn't started one for them by then.
    pub fn wake_due(&self) -> Option<tokio::time::Instant> {
        self.wake_due
    }

    /// The notice for those tasks (`None`: nothing is waiting).
    pub fn take_unwoken(&mut self) -> Option<(String, c6_proto::TaskNotice)> {
        self.wake_due = None;
        let notices = std::mem::take(&mut self.unwoken);
        if !notices.is_empty() {
            // The actor now owns delivery, so the completion survives this
            // CLI being replaced. An empty take must not release a stopped
            // task's still-pending native reply.
            self.native_reply_pending = false;
        }
        (!notices.is_empty())
            .then(|| (notices.iter().map(|(text, _)| text.as_str()).collect::<Vec<_>>().join("\n"), combined_task_notice(&notices)))
    }

    /// Whether its last turn was one it started by itself right after your
    /// stop, which was stopped before the model said anything and logged no
    /// turn (so its number is free again). Asking clears it.
    pub fn take_unshown(&mut self) -> bool {
        std::mem::take(&mut self.unshown)
    }

    /// The notices Claude Code started a turn for right after your stop, as
    /// they reached the model. Its stream doesn't carry them (2.1.311: only
    /// the turn's `system/init`, then the model's answer), so they are read
    /// from its transcript, where it writes them before asking the model.
    /// Never made up: if they can't be read, a note says so and names what
    /// is known.
    async fn queued_notices(&mut self) -> Vec<String> {
        let mark = self.stop_mark.take();
        let after = mark.as_ref().and_then(|m| m.uuid.clone());
        let since = mark.as_ref().map_or_else(std::time::SystemTime::now, |m| m.at);
        let file = self.transcripts.as_deref().and_then(|root| transcript_of(root, &self.cwd, &self.launch.conversation));
        if let Some(file) = &file {
            let until = tokio::time::Instant::now() + TRANSCRIPT_WAIT;
            loop {
                let text = tokio::fs::read_to_string(file).await.unwrap_or_default();
                if let Some(texts) = queued_in(&text, after.as_deref(), since) {
                    return texts;
                }
                if tokio::time::Instant::now() >= until {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        let session = &self.launch.conversation;
        warn!(%session, transcript = ?file, "the notice Claude Code started a turn for is not in its transcript");
        let mut note = "Claude Code queued a notice we couldn't read".to_owned();
        let tasks = mark.map(|m| m.tasks).unwrap_or_default();
        if !tasks.is_empty() {
            let named: Vec<String> = tasks.iter().map(|(id, status)| format!("{id} ({status})")).collect();
            note.push_str(&format!(". In the turn you stopped it reported these tasks ended: {}", named.join(", ")));
        }
        note.push('.');
        vec![note]
    }

    fn trailing_result(&mut self, v: &Value) -> bool {
        if !self.ended_on_idle || !v["parent_tool_use_id"].is_null() {
            return false;
        }
        if v["type"] == "result" {
            self.ended_on_idle = false;
            return true;
        }
        // A new input may already be written while the previous result is
        // queued in stdout. Only new activity in the ordered CLI stream,
        // not writing that input, proves a result belongs to the next turn.
        if self.begins_turn(v) {
            self.ended_on_idle = false;
        }
        false
    }

    fn begins_turn(&self, v: &Value) -> bool {
        if !v["parent_tool_use_id"].is_null() {
            return false;
        }
        match v["type"].as_str().unwrap_or("") {
            "system" => v["subtype"] == "init" || (v["subtype"] == "session_state_changed" && v["state"] == "running"),
            "user" if v["isReplay"].as_bool() == Some(true) => self.unconfirmed.iter().any(|w| v["uuid"].as_str() == Some(w.uuid.as_str())),
            "assistant" | "stream_event" | "result" | "user" => true,
            _ => false,
        }
    }

    /// A line that is not part of a turn's transcript.
    async fn side_line(&mut self, v: &Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        if v["type"] == "system"
            && v["subtype"] == "task_started"
            && let Some(id) = v["task_id"].as_str()
        {
            self.task_labels.insert(
                id.into(),
                (v["description"].as_str().unwrap_or_default().into(), v["task_type"].as_str().unwrap_or_default().into()),
            );
        }
        if v["type"] == "system"
            && v["subtype"] == "task_started"
            && v["owned_by_subagent"].as_bool() == Some(true)
            && let Some(t) = v["task_id"].as_str()
        {
            self.subagent_tasks.insert(t.to_owned());
        }
        if v["type"] == "control_response" {
            return self.control_response(v, false, sink).await;
        }
        if v["type"] == "system" && v["subtype"] == "task_notification" && v["parent_tool_use_id"].is_null() {
            let summary = v["summary"].as_str().or(v["description"].as_str()).unwrap_or("A background task ended.");
            self.notified.push((summary.to_owned(), sdk_task_notice(v, &self.task_labels)));
            let field = |k: &str| v[k].as_str().unwrap_or("").to_owned();
            self.turn_tasks.push((field("task_id"), field("status")));
        }
        // An echo nobody waits for (such as a model switch's) is not a turn.
        if v["type"] == "user" && v["isReplay"].as_bool() == Some(true) {
            return Ok(());
        }
        self.mapper.handle(v, sink).await
    }

    /// Writes an input; its uuid. The first input of a new conversation
    /// gets `preamble` in front.
    async fn send_in_turn(
        &mut self,
        input: PendingInput,
        preamble: Option<&str>,
        recorded: bool,
        cancel: &CancellationToken,
    ) -> std::io::Result<String> {
        let uuid = uuid::Uuid::now_v7().to_string();
        let mut line = serde_json::json!({
            "type": "user",
            "uuid": uuid,
            "session_id": "",
            "parent_tool_use_id": null,
            "message": {"role": "user", "content": user_content(&input, preamble)},
        });
        // Only an explicitly authenticated browser message is a person's.
        // API, internal and legacy inputs must not acquire human provenance.
        if is_yours(&input) {
            line["origin"] = serde_json::json!({"kind": "human"});
        }
        // Track ownership before selecting cancellation: a joining input has
        // left the inbox and must remain available to take_unsent on failure.
        let auto_now = (!recorded && !input.send_now && is_yours(&input)).then_some(self.mapper.turn);
        self.unconfirmed.push_back(Written { uuid: uuid.clone(), input, recorded, auto_now });
        self.write_in_turn(&line, cancel).await?;
        Ok(uuid)
    }

    /// A full FIFO must not hide Stop or a dead wrapper. Dropping a blocking
    /// file write cannot cancel its syscall; held inputs use a nonblocking pipe.
    /// A cancelled partial JSON line retires this runtime, never the next input.
    async fn write_in_turn(&mut self, line: &Value, cancel: &CancellationToken) -> std::io::Result<()> {
        let held = self.held.as_ref().zip(self.pgid).map(|(h, pid)| (h.dir.join("code"), pid));
        let exited = async {
            let Some((code, pid)) = held else { return std::future::pending().await };
            loop {
                if code.exists() || held_leader_exited(pid) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        };
        let interrupted = tokio::select! {
            result = write_line(&self.stdin, line) => return result,
            _ = cancel.cancelled() => true,
            _ = exited => false,
        };
        self.mapper.interrupted |= interrupted;
        // The line may have been partly written. Stop all readers before
        // another turn can reuse this transport, preserving normal ownership.
        self.kill().await;
        Err(std::io::ErrorKind::BrokenPipe.into())
    }

    /// Stop's control message gets the same grace as its response. A full
    /// pipe must not prevent the caller from reaching forced cleanup.
    async fn interrupt_in_turn(&mut self) -> std::io::Result<()> {
        let request = interrupt_request();
        let cancel = CancellationToken::new();
        match tokio::time::timeout(INTERRUPT_GRACE, self.write_in_turn(&request, &cancel)).await {
            Ok(result) => result,
            Err(_) => {
                self.kill().await;
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
        }
    }

    /// Asks it to deliver a message written already (`uuid`) now, rather than
    /// at the agent's next step. Claude Code moves what holds the turn
    /// (a command, a subagent, an MCP call) to the background and delivers it
    /// into the turn, or stops only the turn and starts the next with it;
    /// either way its background agents run on, which a plain interrupt
    /// would stop (docs/background.md §1).
    async fn deliver_now(&mut self, uuid: &str, cancel: &CancellationToken) -> std::io::Result<()> {
        if let Some(w) = self.unconfirmed.iter_mut().find(|w| w.uuid == uuid) {
            // An explicit Send now also satisfies the automatic request.
            w.auto_now = None;
        }
        let request_id = uuid::Uuid::now_v7().to_string();
        let request = serde_json::json!({
            "type": "control_request",
            "request_id": request_id,
            "request": {"subtype": "interrupt", "send_now": true, "message_uuid": uuid},
        });
        self.send_now = Some(SendNow { request_id, turn: self.mapper.turn });
        self.write_in_turn(&request, cancel).await
    }

    /// Its answer to a control request; only a Send now's matters. `running`:
    /// a turn is under way (the one the Send now was asked in, if its turn).
    /// Its first `system/init` (one comes with each turn): what it has,
    /// logged, and for a locked-down process, a note in the transcript if
    /// it has anything carbon6 did not allow (a Claude Code that ignores
    /// a flag, or a tool it added since).
    async fn check_init(&mut self, init: &Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        if std::mem::replace(&mut self.checked_init, true) {
            return Ok(());
        }
        let session = &self.launch.conversation;
        info!(
            %session,
            version = %init["claude_code_version"].as_str().unwrap_or("?"),
            tools = %init["tools"],
            mcp_servers = %init["mcp_servers"],
            plugins = %init["plugins"],
            "Claude Code started"
        );
        let Some(native) = &self.launch.native else { return Ok(()) };
        let extra = unexpected(init, native);
        if extra.is_empty() {
            return Ok(());
        }
        warn!(%session, extra = %extra.join("; "), "Claude Code has what carbon6 did not allow");
        sink.append(session_event::Kind::Notice(c6_proto::Notice {
            title: "Claude Code has tools carbon6 did not allow".into(),
            message: format!(
                "Besides {} and carbon6's tools, this Claude Code process has {}. carbon6 refuses their calls, but this Claude Code may not honour all of carbon6's launch flags.",
                native.join(", "),
                extra.join("; ")
            ),
            priority: "normal".into(),
            quiet: true,
        }))
        .await?;
        Ok(())
    }

    async fn control_response(&mut self, v: &Value, running: bool, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        let r = &v["response"];
        let Some(asked) = self.send_now.take_if(|s| r["request_id"].as_str() == Some(s.request_id.as_str())) else { return Ok(()) };
        let this_turn = running && asked.turn == self.mapper.turn;
        let session = &self.launch.conversation;
        if r["subtype"] != "success" {
            warn!(%session, error = %r["error"], "Claude Code refused Send now: the message reaches the agent at its next step");
            return Ok(());
        }
        match r["response"]["send_now"].as_str() {
            // Delivered into the running turn: it goes on.
            Some("delivering") => info!(%session, "Send now: Claude Code delivers the message into the running turn"),
            // Only the turn stopped; the message starts the next.
            Some("stopped") => {
                info!(%session, "Send now: Claude Code stopped the turn; the message starts the next");
                if this_turn {
                    self.mapper.interrupted = true;
                }
            }
            Some("nothing_waiting") => info!(%session, "Send now: Claude Code had taken the message already"),
            Some(other) => warn!(%session, outcome = other, "Send now: an outcome carbon6 doesn't know"),
            // An older Claude Code: it took it as a plain interrupt, which
            // stops its background agents too.
            None => {
                warn!(%session, "Send now: this Claude Code doesn't say how it took it (an older one): it may have stopped the turn and its background agents");
                if this_turn {
                    self.mapper.interrupted = true;
                }
                if !std::mem::replace(&mut self.old_send_now, true) {
                    sink.append(session_event::Kind::Notice(c6_proto::Notice {
                        title: "Send now stopped the turn".into(),
                        message: "This Claude Code doesn't know Send now, so it may have taken it as Stop: the turn ended, and Claude Code's own background agents may have stopped with it. Your message starts the next turn. Update Claude Code (claude update) so Send now spares them.".into(),
                        priority: "low".into(),
                        quiet: true,
                    }))
                    .await?;
                }
            }
        }
        Ok(())
    }

    /// Inputs written that Claude Code never took and that are not in the
    /// log yet: for the next process.
    pub fn take_unsent(&mut self) -> Vec<PendingInput> {
        std::mem::take(&mut self.unconfirmed).into_iter().filter(|w| !w.recorded).map(|w| w.input).collect()
    }

    /// Records a confirmed input at the CLI's position in the stream, not at
    /// the stdin write. With --replay-user-messages a mid-turn input's replay
    /// (isReplay plus our uuid) follows the tool result it joins, before the
    /// next assistant message (2.1.311; rechecked with 2.1.314). Writing only
    /// means InputDelivered/with_agent; an assistant frame alone is not proof
    /// that any particular queued input was taken. Result UUIDs are a fallback.
    /// The turn starts with this input if it has not already started.
    async fn confirm(&mut self, uuid: &str, started: &mut bool, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        let Some(i) = self.unconfirmed.iter().position(|w| w.uuid == uuid) else { return Ok(()) };
        let w = self.unconfirmed.remove(i).expect("found");
        self.boundary.input_uuids.push(uuid.to_owned());
        if !w.recorded {
            sink.append(w.input.event()).await?;
        }
        if !*started {
            sink.append(session_event::Kind::TurnStarted(TurnStarted { turn: self.mapper.turn, ..Default::default() })).await?;
            *started = true;
        }
        Ok(())
    }

    /// Starts a turn no input of ours began: Claude Code woke on its
    /// background tasks' notifications. One it started right after your stop
    /// (`quiet`) shows the notices it was for as they reached the model.
    async fn woke(&mut self, started: &mut bool, quiet: bool, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        if *started {
            return Ok(());
        }
        if std::mem::take(&mut self.warm_work) {
            sink.append(session_event::Kind::TurnStarted(TurnStarted { turn: self.mapper.turn, ..Default::default() })).await?;
            *started = true;
            return Ok(());
        }
        let texts = if quiet {
            self.queued_notices().await
        } else if self.notified.is_empty() {
            vec!["A background task ended.".to_owned()]
        } else {
            vec![self.notified.iter().map(|(text, _)| text.as_str()).collect::<Vec<_>>().join("\n")]
        };
        let task_notice = (!quiet && !self.notified.is_empty()).then(|| combined_task_notice(&self.notified));
        told(sink, texts, task_notice).await?;
        sink.append(session_event::Kind::TurnStarted(TurnStarted { turn: self.mapper.turn, ..Default::default() })).await?;
        *started = true;
        Ok(())
    }

    /// Runs turn `turn` until Claude Code's `result` for it.
    ///
    /// - `inputs` begin it (logged now, with `TurnStarted`, unless `opened`:
    ///   a retry whose first attempt logged them). Without inputs it is the
    ///   turn an idle line began.
    /// - `more` is signalled when `feed` has inputs that join the turn; they
    ///   are logged when Claude Code takes them.
    /// - `cancel` interrupts the turn; its background tasks keep running.
    #[allow(clippy::too_many_arguments)]
    pub async fn turn(
        &mut self,
        turn: u64,
        inputs: Vec<PendingInput>,
        opened: bool,
        preamble: Option<&str>,
        model: &str,
        sink: &Arc<dyn EventSink>,
        feed: &(dyn Fn() -> Joining + Send + Sync),
        more: &tokio::sync::Notify,
        cancel: &CancellationToken,
    ) -> anyhow::Result<TurnEnd> {
        self.turn_admitted(turn, inputs, opened, preamble, model, sink, feed, more, cancel, None).await
    }

    /// A resumed replacement holds Rewind publication out only until its
    /// initial receipts and input writes finish. Ordinary turns need no guard.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn turn_admitted(
        &mut self,
        turn: u64,
        inputs: Vec<PendingInput>,
        opened: bool,
        preamble: Option<&str>,
        model: &str,
        sink: &Arc<dyn EventSink>,
        feed: &(dyn Fn() -> Joining + Send + Sync),
        more: &tokio::sync::Notify,
        cancel: &CancellationToken,
        admission: Option<tokio::sync::MutexGuard<'_, ()>>,
    ) -> anyhow::Result<TurnEnd> {
        self.track().await?;
        self.mapper.turn = turn;
        if let Some(observer) = &self.mapper.observer {
            observer.tools.polling.lock().unwrap().turn_started();
            observer.tools.background.subscriptions().take_yield();
        }
        if let Some(root) = &self.mapper.output_root {
            let note = self
                .mapper
                .observer
                .as_ref()
                .map(|o| o.tools.polling_note())
                .unwrap_or_else(|| c6_tools::subscriptions::POLLING_NOTE.into());
            reset_polling(root, &note)?;
        }
        self.boundary = Boundary { session_id: self.launch.conversation.clone(), ..Default::default() };
        // This turn hears about whatever ended before it.
        self.unwoken.clear();
        self.wake_due = None;
        self.native_reply_pending = false;
        self.mapper.result = None;
        self.mapper.interrupted = false;
        self.mapper.main_calls.clear();
        // One it started by itself right after your stop (`idle_line`).
        let quiet = std::mem::take(&mut self.quiet) && inputs.is_empty() && !opened;
        self.turn_tasks.clear();
        let mut started = opened;
        if !inputs.is_empty() && !opened {
            sink.start_turn(turn, &inputs).await?;
            started = true;
        }
        if started {
            self.warm_work = false;
        }
        let mut alive = true;
        if !model.is_empty() && model != "default" && model != self.model {
            let request = serde_json::json!({"subtype": "set_model", "model": model});
            alive &= self
                .write_in_turn(
                    &serde_json::json!({"type": "control_request", "request_id": uuid::Uuid::now_v7().to_string(), "request": request}),
                    cancel,
                )
                .await
                .is_ok();
            self.model = model.to_owned();
        }
        for (i, input) in inputs.into_iter().enumerate() {
            alive &= self.send_in_turn(input, if i == 0 { preamble } else { None }, true, cancel).await.is_ok();
        }
        drop(admission);
        // You had just stopped the agent: this turn stops as it begins. It
        // shows only if the model got to say something first.
        if quiet {
            info!(session = %self.launch.conversation, "Claude Code started a turn by itself right after you stopped one: stopping it too");
            self.mapper.interrupted = true;
            alive &= self.interrupt_in_turn().await.is_ok();
        }
        let mut interrupted_at: Option<tokio::time::Instant> = None;
        while alive {
            // stdin can win the race against the assistant's tool-use frame.
            // Check after either event, but let buffered stdout say first if
            // the call ended or the CLI took the input. Don't overlap requests.
            if !quiet
                && !self.mapper.interrupted
                && !cancel.is_cancelled()
                && !self.old_send_now
                && !self.send_now.as_ref().is_some_and(|s| s.turn == turn)
                && self.warm_lines.is_empty()
                && self.pending.is_none()
                && self.keep_warm.as_ref().is_none_or(|warm| warm.pending_result.is_none())
                && self.lines.is_empty()
                && self.mapper.blocked_on_carbon6()
                && let Some(uuid) = self.unconfirmed.iter().find(|w| w.auto_now == Some(turn)).map(|w| w.uuid.clone())
                && self.deliver_now(&uuid, cancel).await.is_err()
            {
                break;
            }
            let mut v = match self
                .warm_lines
                .pop_front()
                .or_else(|| self.pending.take())
                .or_else(|| self.keep_warm.as_mut().and_then(|warm| warm.pending_result.take()))
            {
                Some(v) => v,
                None => tokio::select! {
                    _ = cancel.cancelled(), if interrupted_at.is_none() => {
                        self.mapper.interrupted = true;
                        interrupted_at = Some(tokio::time::Instant::now());
                        alive = self.interrupt_in_turn().await.is_ok();
                        continue;
                    }
                    _ = tokio::time::sleep_until(interrupted_at.map_or_else(tokio::time::Instant::now, |t| t + INTERRUPT_GRACE)), if interrupted_at.is_some() => {
                        warn!(session = %self.launch.conversation, "Claude Code did not stop the turn when asked: stopping the process");
                        self.kill().await;
                        alive = false;
                        continue;
                    }
                    // A turn stopped as it began takes no input: what comes
                    // meanwhile starts the next.
                    _ = more.notified(), if !quiet => {
                        let Joining { inputs, now } = feed();
                        for input in inputs {
                            let (command_id, send_now) = (input.command_id.clone(), input.send_now);
                            let sent = self.send_in_turn(input, None, false, cancel).await;
                            alive &= sent.is_ok();
                            // It is with the agent now, not yet confirmed.
                            if sent.is_ok() && !command_id.is_empty() {
                                sink.append(session_event::Kind::InputDelivered(c6_proto::InputDelivered { command_id })).await?;
                            }
                            // Send now: at once.
                            if let Ok(uuid) = &sent
                                && send_now
                            {
                                alive &= self.deliver_now(uuid, cancel).await.is_ok();
                            }
                        }
                        for command_id in now {
                            match self.unconfirmed.iter().find(|w| w.input.command_id == command_id).map(|w| w.uuid.clone()) {
                                Some(uuid) => alive &= self.deliver_now(&uuid, cancel).await.is_ok(),
                                None => info!(session = %self.launch.conversation, command = %command_id, "Send now: the agent has taken that message already"),
                            }
                        }
                        continue;
                    }
                    line = self.lines.recv() => match line {
                        Some((end, v)) => {
                            self.consumed(end, &v);
                            v
                        }
                        None => { alive = false; continue; }
                    },
                },
            };
            if self.trailing_result(&v) {
                continue;
            }
            if !self.mapper.interrupted && auth_error_frame(&v) {
                self.woke(&mut started, quiet, sink).await?;
                self.mapper.close_children(TurnEndReason::Error).await?;
                return Ok(TurnEnd { reason: None, alive: true, no_conversation: false, auth_failed: true });
            }
            // A real input can arrive before the maintenance result. Let it
            // queue in the same CLI, but keep the maintenance reply separate.
            let warming = self.keep_warm.as_ref().is_some_and(|warm| !warm.converted);
            if self.warm_line(&v, sink).await? {
                continue;
            }
            if warming && self.keep_warm.as_ref().is_some_and(|warm| warm.converted) && !self.warm_lines.is_empty() {
                self.warm_lines.push_back(v);
                v = self.warm_lines.pop_front().expect("just buffered");
            }
            if started {
                self.warm_work = false;
            }
            let main = v["parent_tool_use_id"].is_null();
            if main {
                if let Some(id) = v["session_id"].as_str().filter(|id| !id.is_empty()) {
                    self.boundary.session_id = id.to_owned();
                    self.launch.conversation = id.to_owned();
                }
                if v["type"] == "assistant" {
                    // Never carry the preceding tool-call UUID forward if
                    // this final entry lacks one: that requires fresh-history
                    // fallback rather than an unsafe, incomplete cut.
                    let blocks = v["message"]["content"].as_array();
                    let final_reply =
                        blocks.is_some_and(|bs| bs.iter().any(|b| b["type"] == "text") && !bs.iter().any(|b| b["type"] == "tool_use"));
                    self.boundary.cutoff_uuid = if final_reply { v["uuid"].as_str().unwrap_or_default().to_owned() } else { String::new() };
                }
            }
            if main
                && matches!(v["type"].as_str(), Some("user" | "assistant"))
                && let Some(uuid) = v["uuid"].as_str()
            {
                self.last_uuid = Some(uuid.to_owned());
            }
            match v["type"].as_str().unwrap_or("") {
                "user" if v["isReplay"].as_bool() == Some(true) => {
                    if let Some(uuid) = v["uuid"].as_str() {
                        self.confirm(uuid, &mut started, sink).await?;
                    }
                }
                "system" if v["subtype"] == "init" => self.check_init(&v, sink).await?,
                "control_response" => self.control_response(&v, true, sink).await?,
                "result" | "system"
                    if main
                        && (v["type"] == "result"
                            || (v["subtype"] == "session_state_changed" && v["state"] == "idle" && !self.tasks_running())) =>
                {
                    // A Send now not answered yet whose turn ends stopped: the
                    // turn was stopped for it, not failed.
                    if self.send_now.as_ref().is_some_and(|s| s.turn == turn) && v["subtype"] == "error_during_execution" {
                        self.mapper.interrupted = true;
                    }
                    // Inputs it took without echoing them.
                    for uuid in v["user_message_uuids"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                        self.confirm(uuid, &mut started, sink).await?;
                    }
                    // You stopped it (or it is the turn stopped right after):
                    // for a moment, what follows is the stop's doing.
                    self.after_stop = (interrupted_at.is_some() || quiet).then(|| tokio::time::Instant::now() + STOP_QUIET);
                    // Where what it queues next is found (after the notices of
                    // this turn, if it is a stopped one, are read).
                    let mark = (interrupted_at.is_some() || quiet).then(|| StopMark {
                        uuid: self.last_uuid.clone(),
                        at: std::time::SystemTime::now(),
                        tasks: std::mem::take(&mut self.turn_tasks),
                    });
                    // Stopped before the model said anything: no turn, only
                    // the notices it put into the conversation, which the
                    // agent reads with your next message.
                    self.unshown = quiet && !started;
                    if self.unshown {
                        let texts = self.queued_notices().await;
                        told(sink, texts, None).await?;
                        sink.append(session_event::Kind::Notice(c6_proto::Notice {
                            title: "Stopped before replying".into(),
                            message: "Right after you stopped the agent, Claude Code started a turn by itself for this notice; carbon6 stopped it before the agent replied. The agent reads it with your next message.".into(),
                            priority: "low".into(),
                            quiet: true,
                        }))
                        .await?;
                    } else {
                        self.woke(&mut started, quiet, sink).await?;
                        self.mapper.handle(&v, sink).await?;
                        // Unlike status:null (compaction finished), the SDK's
                        // session_state_changed idle edge means the result was
                        // flushed and the background-agent loop has exited.
                        // Some notification-only turns have no result at all.
                        self.mapper.result.get_or_insert(TurnEndReason::Completed);
                    }
                    let reason = if self.mapper.interrupted {
                        TurnEndReason::Interrupted
                    } else {
                        self.mapper.result.unwrap_or(TurnEndReason::Completed)
                    };
                    if !self.unshown {
                        let seq = sink.append(session_event::Kind::TurnEnded(TurnEnded { turn, reason: reason as i32 })).await?;
                        if let Some(obs) = &self.mapper.observer {
                            // Seq, not the CLI/actor's turn counter: quiet turns
                            // need not be shown, so counters can repeat after a
                            // worker restart. A crash before this write leaves
                            // no trusted cutoff and must use fresh history.
                            obs.journal.record_claude_turn_owned(&obs.session_id, seq, &self.boundary, obs.ownership_epoch).await?;
                        }
                    }
                    self.stop_mark = mark;
                    self.ended_on_idle = v["type"] != "result";
                    self.notified.clear();
                    self.idle_since = tokio::time::Instant::now();
                    self.acknowledge_warm_work(&v)?;
                    self.finish_warm_work()?;
                    return Ok(TurnEnd { reason: Some(reason), alive: true, no_conversation: false, auth_failed: false });
                }
                // In a turn stopped as it began, Claude Code's "[Request
                // interrupted by user]" and the stream's first frames are not
                // the model's word: only its message makes the turn show.
                "stream_event" | "user" if main && quiet && !started => {}
                "assistant" | "stream_event" | "user" if main => {
                    self.woke(&mut started, quiet, sink).await?;
                    self.mapper.handle(&v, sink).await?;
                }
                _ => self.side_line(&v, sink).await?,
            }
            self.acknowledge_warm_work(&v)?;
        }
        // The process is gone (or going): it ended without a result.
        let interrupted = self.mapper.interrupted;
        self.mapper.close_children(if interrupted { TurnEndReason::Interrupted } else { TurnEndReason::Error }).await?;
        if self.held.is_none() {
            *self.stdin.lock().await = None;
        }
        let (status, killed) = match tokio::time::timeout(CLOSE_GRACE, self.wait_exit()).await {
            Ok(s) => (s, false),
            Err(_) => {
                self.kill().await;
                ("killed".into(), true)
            }
        };
        let stderr = self.stderr_text().await;
        if self.held.is_some() && !killed {
            // Wrapper exit is not keeper/descendant exit. Retire this runtime
            // while its FIFO and ownership remain ours, before returning it
            // to the actor's restart-adoption path as an apparently lost one.
            self.kill().await;
        }
        *self.stdin.lock().await = None;
        self.release_held();
        if let Some(obs) = &self.mapper.observer {
            // Only an upstream notification can say how a task ended.
            obs.tools.background.close_native(&self.mapper.scope, c6_tools::TaskState::Lost);
        }
        if !interrupted && auth_error_text(&stderr) {
            self.woke(&mut started, quiet, sink).await?;
            return Ok(TurnEnd { reason: None, alive: false, no_conversation: false, auth_failed: true });
        }
        if self.resumed && !self.mapper.saw_output && stderr.to_ascii_lowercase().contains("no conversation found") {
            return Ok(TurnEnd { reason: None, alive: false, no_conversation: true, auth_failed: false });
        }
        if !started {
            warn!(session = %self.launch.conversation, %status, "Claude Code exited between turns");
            return Ok(TurnEnd { reason: None, alive: false, no_conversation: false, auth_failed: false });
        }
        let reason = if interrupted {
            TurnEndReason::Interrupted
        } else {
            let detail = stderr.trim().lines().last().unwrap_or("").to_owned();
            fail(sink, format!("Claude Code exited ({status}) without a result. {detail}")).await?
        };
        sink.append(session_event::Kind::TurnEnded(TurnEnded { turn, reason: reason as i32 })).await?;
        Ok(TurnEnd { reason: Some(reason), alive: false, no_conversation: false, auth_failed: false })
    }

    /// It exited while no turn ran: what it was running is lost.
    pub async fn exited(mut self) -> Vec<PendingInput> {
        if let Err(e) = self.mapper.close_children(TurnEndReason::Error).await {
            warn!("closing Claude Code's subagents: {e:#}");
        }
        let status = self.wait_exit().await;
        let stderr = self.stderr_text().await;
        if self.held.is_some() {
            // Keep the FIFO through ownership-preserving cleanup, including a
            // keeper that has not finished opening it yet. Reaping the wrapper
            // alone must not send normal idle death through unsafe adoption.
            self.kill().await;
        }
        self.release_held();
        if self.mapper.observer.as_ref().is_some_and(|o| o.spec.incognito) {
            warn!(%status, "incognito Claude Code exited between turns");
        } else {
            warn!(session = %self.launch.conversation, %status, stderr = %stderr.trim().lines().last().unwrap_or(""), "Claude Code exited between turns");
        }
        *self.stdin.lock().await = None;
        self.take_unsent()
    }

    /// Closes it: no more input, then it exits by itself (or is killed).
    pub async fn close(mut self) {
        if self.held.is_some() {
            // Keep the FIFO writer until ownership-preserving cleanup: EOF
            // could otherwise retire the only provably owned group leader.
            self.kill().await;
            *self.stdin.lock().await = None;
        } else {
            *self.stdin.lock().await = None;
            if tokio::time::timeout(CLOSE_GRACE, self.wait_exit()).await.is_err() {
                self.kill().await;
            }
        }
        self.release_held();
        let _ = self.mapper.close_children(TurnEndReason::Completed).await;
    }

    /// Replacement may drain/send its inbox only after the old entire group
    /// is absent. A failed stop retains held metadata and the durable PGID;
    /// it is not permission to spawn another runtime over that authority.
    pub async fn close_for_replacement(mut self) -> anyhow::Result<()> {
        self.track().await?;
        let pg = self.pgid.ok_or_else(|| anyhow::anyhow!("Claude Code process group is unknown"))?;
        if !matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)) {
            // turn() may already have released the held directory after
            // observing absence. Only a still-present group needs retirement
            // authority; a missing directory while live is still fatal.
            if let Some(held) = &self.held {
                std::fs::write(held.dir.join("retiring"), [])?;
            }
            if self.held.is_none() {
                *self.stdin.lock().await = None;
            }
            #[cfg(not(target_os = "macos"))]
            {
                self.kill().await;
                let (result, detail) = group_probe_with_detail(pg);
                if !matches!(result, Err(nix::errno::Errno::ESRCH)) {
                    if let Some(detail) = detail {
                        return Err(anyhow::Error::new(ReplacementBlocked(pg)).context(format!("{}: {detail}", ReplacementBlocked(pg))));
                    }
                    return Err(ReplacementBlocked(pg).into());
                }
            }
            #[cfg(target_os = "macos")]
            {
                let cleanup = self.kill_with_deadline().await;
                darwin_confirm_replacement_stopped(pg, cleanup, || darwin_group_observation(pg)).await?;
            }
        }
        *self.stdin.lock().await = None;
        self.release_held();
        let _ = self.mapper.close_children(TurnEndReason::Completed).await;
        Ok(())
    }

    /// Stops it and its background tasks now.
    pub async fn stop(mut self) {
        if self.held.is_none() {
            *self.stdin.lock().await = None;
        }
        self.kill().await;
        *self.stdin.lock().await = None;
        if let Some(obs) = &self.mapper.observer {
            obs.tools.background.close_native(&self.mapper.scope, c6_tools::TaskState::Lost);
        }
        let _ = self.mapper.close_children(TurnEndReason::Interrupted).await;
    }

    /// Rewind must not wait forever if signaling or child cleanup fails.
    /// Its durable PGID survives timeout/Drop; confirm_stopped gates retries.
    pub async fn stop_for_rewind(mut self) -> anyhow::Result<()> {
        if let Some(h) = &mut self.held {
            h.stop_on_drop = true;
        }
        tokio::time::timeout(Duration::from_secs(5), async move {
            self.track().await?;
            self.stop().await;
            Ok(())
        })
        .await
        .map_err(|_| anyhow::anyhow!("Claude Code did not stop within the rewind cleanup limit"))?
    }

    #[cfg(not(target_os = "macos"))]
    async fn kill(&mut self) {
        if let Some(pg) = self.pgid {
            if let Some(h) = &mut self.held {
                h.stop_on_drop = true;
                if let Err(e) = stop_held_group(pg, h.keeper, &h.dir, &self.launch.conversation).await {
                    warn!("stopping held Claude Code: {e:#}");
                    return;
                }
            } else {
                // Non-held child ownership retains the existing stop path.
                let _ = killpg(pg, Signal::SIGINT);
                let _ = tokio::time::timeout(Duration::from_secs(3), self.wait_exit()).await;
                let _ = killpg(pg, Signal::SIGKILL);
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(3), self.wait_exit()).await;
        if let Some(pg) = self.pgid {
            let absent = async {
                while !matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(1), absent).await;
        }
        self.release_held();
    }

    #[cfg(target_os = "macos")]
    async fn kill(&mut self) {
        let _ = self.kill_with_deadline().await;
    }

    /// The deadline is timing information only, never ownership or absence.
    /// Preserve an early failure so replacement can distinguish it from a
    /// group that remained live after the bounded absence phase.
    #[cfg(target_os = "macos")]
    async fn kill_with_deadline(&mut self) -> anyhow::Result<Option<tokio::time::Instant>> {
        if let Some(pg) = self.pgid {
            if let Some(h) = &mut self.held {
                h.stop_on_drop = true;
                if let Err(e) = stop_held_group(pg, h.keeper, &h.dir, &self.launch.conversation).await {
                    warn!("stopping held Claude Code: {e:#}");
                    return Err(e);
                }
            } else {
                let _ = killpg(pg, Signal::SIGINT);
                let _ = tokio::time::timeout(Duration::from_secs(3), self.wait_exit()).await;
                let _ = killpg(pg, Signal::SIGKILL);
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(3), self.wait_exit()).await;
        let deadline = if let Some(pg) = self.pgid {
            Some(wait_group_absence_until(tokio::time::Instant::now() + Duration::from_secs(1), || group_probe(pg)).await)
        } else {
            None
        };
        self.release_held();
        Ok(deadline)
    }
}

fn private_claude_config(runtime: &Path, cmd: &mut tokio::process::Command) -> std::io::Result<PathBuf> {
    let config = runtime.join("claude-config");
    c6_core::create_private_dir(&config)?;
    // Keep credentials in their existing secure store, not in the private
    // transcript/config directory. An empty selection preserves the default
    // keychain service. Respect command-specific account settings before the
    // worker environment; OAuth/API tokens already inherit independently.
    // Verified with the real CLI's auth status on 2.1.314; no credentials,
    // projects, settings or transcripts are copied into the temporary tree.
    let inherited = |name: &str| {
        cmd.as_std()
            .get_envs()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.map(std::ffi::OsStr::to_owned))
            .unwrap_or_else(|| std::env::var_os(name))
    };
    let credentials = inherited("CLAUDE_SECURESTORAGE_CONFIG_DIR").or_else(|| inherited("CLAUDE_CONFIG_DIR")).unwrap_or_default();
    cmd.env("CLAUDE_SECURESTORAGE_CONFIG_DIR", credentials);
    Ok(config)
}

pub(crate) fn redact(text: &mut String, token: &str) {
    if !token.is_empty() && text.contains(token) {
        *text = text.replace(token, "[redacted]");
    }
}

fn redact_frame(frame: &mut Value, token: &str) {
    match frame {
        Value::String(s) => redact(s, token),
        Value::Array(items) => items.iter_mut().for_each(|item| redact_frame(item, token)),
        Value::Object(map) => {
            for (mut name, mut value) in std::mem::take(map) {
                redact(&mut name, token);
                redact_frame(&mut value, token);
                map.insert(name, value);
            }
        }
        _ => {}
    }
}

pub(crate) fn auth_error_text(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    t.trim() == "401"
        || t.contains("not logged in")
        || t.contains("failed to authenticate")
        || t.contains("login reached its time limit")
        || t.contains("authentication_failed")
        || t.contains("authentication_error")
        || (t.split(|c: char| !c.is_ascii_alphanumeric()).any(|word| word == "401")
            && ["api error", "http", "status", "unauthorized", "error: 401"].iter().any(|marker| t.contains(marker)))
}

pub(crate) fn auth_error_frame(frame: &Value) -> bool {
    fn diagnostic(v: &Value) -> bool {
        match v {
            Value::String(s) => auth_error_text(s) || s.trim() == "401",
            Value::Number(n) => n.as_u64() == Some(401),
            Value::Array(a) => a.iter().any(diagnostic),
            Value::Object(o) => o.values().any(diagnostic),
            _ => false,
        }
    }
    if !frame["parent_tool_use_id"].is_null() {
        return false;
    }
    if frame["type"] == "c6_cli_auth_failure" {
        return true;
    }
    if frame["type"] == "result" && frame["is_error"] == true {
        return ["error", "errors", "result", "subtype", "status", "status_code"].iter().any(|key| diagnostic(&frame[*key]));
    }
    matches!(frame["type"].as_str(), Some("assistant" | "error"))
        && (!frame["error"].is_null() || frame["type"] == "error")
        && ["error", "message", "status", "status_code"].iter().any(|key| diagnostic(&frame[*key]))
}

#[cfg(test)]
#[tokio::test]
async fn private_claude_config_is_removed_with_the_session_runtime() {
    let state = tempfile::tempdir().unwrap();
    let journal = crate::journal::Journal::open(&state.path().join("journal.db")).await.unwrap();
    let id = "synthetic-private";
    journal.prepare_incognito(id).unwrap();
    let runtime = journal.incognito_dir(id).unwrap();
    let mut cmd = tokio::process::Command::new("synthetic-claude");
    cmd.env("CLAUDE_CONFIG_DIR", "/synthetic/account").env_remove("CLAUDE_SECURESTORAGE_CONFIG_DIR");
    let config = private_claude_config(&runtime, &mut cmd).unwrap();
    assert_eq!(
        cmd.as_std().get_envs().find(|(key, _)| *key == "CLAUDE_SECURESTORAGE_CONFIG_DIR").unwrap().1,
        Some(std::ffi::OsStr::new("/synthetic/account"))
    );
    assert_eq!(std::fs::read_dir(&config).unwrap().count(), 0, "no account history copied");
    assert!(config.is_dir());
    let projects = config.join("projects");
    std::fs::create_dir(&projects).unwrap();
    std::fs::write(projects.join("synthetic.jsonl"), "synthetic transcript").unwrap();
    journal.erase_incognito(id).await.unwrap();
    assert!(!config.exists());
}

/// An input as Claude Code's user message content: its text (or
/// expansion) with files inline, and images as image blocks.
fn user_content(input: &PendingInput, preamble: Option<&str>) -> Value {
    let image_type = |mime: &str| {
        let essence = mime.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
        matches!(essence.as_str(), "image/png" | "image/jpeg" | "image/gif" | "image/webp").then_some(essence)
    };
    let (images, files): (Vec<_>, Vec<_>) = input.attachments.iter().cloned().partition(|a| image_type(&a.mime).is_some());
    // A native slash command must begin with '/', not the automation-origin
    // prefix. This internal maintenance input is still recorded as automation
    // in carbon6; only its native control-command transport is unwrapped.
    let idle_compact = input.is_compact() && input.command_id.starts_with("idle-compact:") && !input.human_origin;
    let text =
        if idle_compact { c6_agent::user_text(input.model_text(), &files) } else { c6_agent::user_text(&input.attributed_text(), &files) };
    let text = match preamble {
        Some(p) => format!("{p}\n\n{text}"),
        None => text,
    };
    if images.is_empty() {
        return Value::String(text);
    }
    use base64::Engine;
    let mut blocks = vec![serde_json::json!({"type": "text", "text": text})];
    blocks.extend(images.iter().map(|a| {
        serde_json::json!({"type": "image", "source": {"type": "base64", "media_type": image_type(&a.mime), "data": base64::engine::general_purpose::STANDARD.encode(&a.data)}})
    }));
    Value::Array(blocks)
}

/// The input is explicitly human, not API automation or one of carbon6's
/// notices. Missing provenance never implies a person.
fn is_yours(input: &PendingInput) -> bool {
    input.human_origin
        && input.api_origin.is_none()
        && input.from_session_id.is_empty()
        && input.delegated_by.is_empty()
        && !matches!(input.command.as_str(), "task-notification" | "session-message")
}

/// CLI 2.1.314's official installed source resolves CLAUDE_CODE_TMPDIR
/// before creating its claude-uid/session/tasks/*.output tree. Give each
/// process a private root instead of trusting paths into the host filesystem.
struct OutputRoot(PathBuf);

/// Of a turn you stopped: its last message Claude Code showed (`uuid`), when
/// it ended, and the tasks it reported ended in it (id, status).
struct StopMark {
    uuid: Option<String>,
    at: std::time::SystemTime,
    tasks: Vec<(String, String)>,
}

/// How long Claude Code has to write a notice it starts a turn for into its
/// transcript (it does so before asking the model) before carbon6 gives up
/// reading it.
const TRANSCRIPT_WAIT: Duration = Duration::from_secs(2);

/// Where Claude Code keeps its transcripts: `$CLAUDE_CONFIG_DIR/projects`,
/// else `~/.claude/projects` (the CLI runs with the worker's environment).
fn transcripts_root() -> Option<PathBuf> {
    std::env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .or_else(|| dirs::home_dir().map(|h| h.join(".claude")))
        .map(|d| d.join("projects"))
}

/// The native conversation's file, shared by quiet context trimming and
/// the resume/rewind readers. Never derive it from carbon6's session id:
/// a handoff or rewind may have selected another native conversation.
pub(crate) fn transcript_path(cwd: &Path, conversation: &str) -> Option<PathBuf> {
    transcript_of(&transcripts_root()?, cwd, conversation)
}

/// A conversation's transcript: `<root>/<cwd, each character but a letter or
/// digit as ->/<conversation>.jsonl`, or wherever under the root a file of
/// that name is (conversation ids are unique).
fn transcript_of(root: &Path, cwd: &Path, conversation: &str) -> Option<PathBuf> {
    let name = format!("{conversation}.jsonl");
    let folder: String = cwd.to_string_lossy().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect();
    let direct = root.join(folder).join(&name);
    if direct.is_file() {
        return Some(direct);
    }
    std::fs::read_dir(root).into_iter().flatten().flatten().map(|e| e.path().join(&name)).find(|p| p.is_file())
}

/// The notices Claude Code put into its conversation to start a turn after
/// the turn you stopped, verbatim from its transcript: the main
/// conversation's task-notification messages after that turn's last message
/// (`after`), or, when that message isn't there, written since it ended
/// (`since`). `None`: none there (yet).
fn queued_in(transcript: &str, after: Option<&str>, since: std::time::SystemTime) -> Option<Vec<String>> {
    let entries = transcript.lines().filter_map(|l| serde_json::from_str::<Value>(l).ok());
    let entries: Vec<Value> = entries.filter(|v| v["isSidechain"].as_bool() != Some(true)).collect();
    let start = match after.and_then(|u| entries.iter().position(|v| v["uuid"].as_str() == Some(u))) {
        Some(i) => i + 1,
        None => {
            // Its clock and ours: allow a second.
            let since = chrono::DateTime::<chrono::Utc>::from(since) - chrono::TimeDelta::seconds(1);
            let after_stop =
                |v: &Value| v["timestamp"].as_str().and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok()).is_some_and(|t| t >= since);
            entries.iter().position(|v| is_task_notice(v) && after_stop(v))?
        }
    };
    let mut texts = Vec::new();
    for v in &entries[start..] {
        match v["type"].as_str() {
            // The model's answer: the notices came before it.
            Some("assistant") => break,
            Some("user") if is_task_notice(v) => match &v["message"]["content"] {
                Value::String(s) => texts.push(s.clone()),
                Value::Array(blocks) => texts.extend(blocks.iter().filter_map(|b| b["text"].as_str()).map(str::to_owned)),
                _ => {}
            },
            // Something else after them (such as "[Request interrupted by user]").
            Some("user") if !texts.is_empty() => break,
            _ => {}
        }
    }
    (!texts.is_empty()).then_some(texts)
}

/// A message Claude Code wrote into the conversation for a task's
/// notification.
fn is_task_notice(v: &Value) -> bool {
    v["type"] == "user" && (v["origin"]["kind"] == "task-notification" || v["turnOrigin"] == "task_notification")
}

/// Logs what the agent was told, each as a task notification.
async fn told(sink: &Arc<dyn EventSink>, texts: Vec<String>, task_notice: Option<c6_proto::TaskNotice>) -> anyhow::Result<()> {
    for text in texts {
        let message = UserMessage {
            command_id: format!("task:{}", uuid::Uuid::now_v7()),
            text,
            command: "task-notification".into(),
            task_notice: task_notice.clone(),
            origin_recorded: true,
            ..Default::default()
        };
        sink.append(session_event::Kind::User(message)).await?;
    }
    Ok(())
}

/// Only SDK fields and task-start metadata are used, never notification prose.
fn sdk_task_notice(v: &Value, labels: &HashMap<String, (String, String)>) -> c6_proto::TaskNotice {
    let label = v["task_id"].as_str().and_then(|id| labels.get(id));
    let title =
        v["description"].as_str().filter(|s| !s.trim().is_empty()).or_else(|| label.map(|(title, _)| title.as_str())).unwrap_or_default();
    let native_type =
        v["task_type"].as_str().filter(|s| !s.is_empty()).or_else(|| label.map(|(_, kind)| kind.as_str())).unwrap_or_default();
    let status = v["status"].as_str().unwrap_or_default();
    let markdown = v["summary"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_owned).unwrap_or_else(|| format!("Task {status}."));
    c6_proto::TaskNotice {
        kind: match native_type {
            "local_bash" => "command",
            "local_agent" => "subagent",
            _ => "task",
        }
        .into(),
        title: title.into(),
        status: status.into(),
        markdown,
        ..Default::default()
    }
}

fn combined_task_notice(notices: &[(String, c6_proto::TaskNotice)]) -> c6_proto::TaskNotice {
    if notices.len() == 1 {
        return notices[0].1.clone();
    }
    c6_proto::TaskNotice {
        kind: "task".into(),
        title: "Background tasks".into(),
        markdown: notices.iter().map(|(_, n)| format!("{} · {}\n\n{}", n.title, n.status, n.markdown)).collect::<Vec<_>>().join("\n\n"),
        ..Default::default()
    }
}

/// Asks Claude Code to stop its turn (Esc). Its background agents stop with
/// it; its background commands don't.
fn interrupt_request() -> Value {
    serde_json::json!({"type": "control_request", "request_id": uuid::Uuid::now_v7().to_string(), "request": {"subtype": "interrupt"}})
}

/// How long Claude Code has to start a turn by itself for a task that ended
/// while it waited, before the session tells the agent.
pub const WAKE_GRACE: Duration = Duration::from_secs(10);

/// What the agent is told about one of its tasks that ended while it waited
/// (Claude Code's own notification, as it would have given it).
fn unwoken_notice(v: &Value, status: &str) -> String {
    let what = v["summary"].as_str().or(v["description"].as_str()).unwrap_or("A background task");
    let mut s = format!("<background-task kind=\"claude-code\" status=\"{status}\">\nTask: {what}\n");
    if let Some(out) = v["output_file"].as_str().filter(|o| !o.is_empty()) {
        s.push_str(&format!("Output: {out}\n"));
    }
    s.push_str("</background-task>");
    s
}

/// Text for an argument or file of Claude Code's: a NUL can't be passed to
/// a process, so it is left out.
fn no_nul(s: &str) -> std::borrow::Cow<'_, str> {
    if s.contains('\0') { s.replace('\0', "").into() } else { s.into() }
}

impl OutputRoot {
    fn new() -> std::io::Result<Self> {
        let base = std::env::temp_dir().canonicalize()?;
        Self::new_in(&base)
    }

    fn new_in(base: &Path) -> std::io::Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        let path = base.join(format!("c6-claude-{}", uuid::Uuid::now_v7()));
        std::fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for OutputRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn fail(sink: &Arc<dyn EventSink>, message: String) -> anyhow::Result<TurnEndReason> {
    sink.append(session_event::Kind::Error(ErrorEvent { message })).await?;
    Ok(TurnEndReason::Error)
}

/// A subagent mirrored from the stream: its session, log and depth, and
/// whether its turn is still open.
struct Child {
    id: String,
    log: Arc<dyn EventSink>,
    depth: u32,
    open: bool,
    /// Its original parent/spawn, retained so a later native task start
    /// can link this same mirror without inventing another child.
    parent_log: Arc<dyn EventSink>,
    spawn: SubagentSpawned,
}

/// Maps stream-json lines to session events, for as long as its process
/// runs.
struct Mapper {
    /// The turn running (or that last ran).
    turn: u64,
    /// CLI conversation identity, stable across carbon6 turns.
    scope: String,
    output_root: Option<PathBuf>,
    saw_output: bool,
    result: Option<TurnEndReason>,
    /// The turn was interrupted: its error result is not a failure.
    interrupted: bool,
    observer: Option<Arc<Observer>>,
    /// Tool calls seen, by id: the subagent they were made in (`None`: the
    /// session itself), tool name and input.
    calls: HashMap<String, (Option<String>, String, Value)>,
    /// Outstanding calls of the main turn, not calls in native subagents.
    /// `calls` itself also retains metadata after a tool result.
    main_calls: HashSet<String>,
    /// Calls of carbon6's own tools over its MCP server: what Claude Code
    /// says under them is not one of its subagents (carbon6 shows a
    /// subagent such a call starts itself).
    mcp_calls: HashSet<String>,
    /// Mirrored subagents, by the call that started each.
    children: HashMap<String, Child>,
    /// Calls that started a subagent in the background: their tool result
    /// comes at once ("launched"), so the subagent ends with its task's
    /// notification instead.
    backgrounded: HashSet<String>,
    /// The call that started each task, by the CLI's task id: a task the
    /// CLI moves to the background later says only its id.
    task_calls: HashMap<String, String>,
    /// Exact native registry ID by originating tool call, not the SDK's
    /// task ID. The task start may precede or follow its mirror's creation.
    call_tasks: HashMap<String, String>,
    /// Each conversation's model call so far, by whose it is (`None`: the
    /// session's; else the call that started a subagent): its message id,
    /// model and usage. Claude Code sends a message per content block, each
    /// with its call's usage to date; a call is recorded once the next one
    /// starts, its results come back, or the turn ends.
    call_usage: HashMap<Option<String>, (String, String, Value)>,
    /// The session's own calls this turn said their usage: the turn's total
    /// (`result`) is not recorded on top.
    per_call: bool,
}

impl Drop for Mapper {
    fn drop(&mut self) {
        if let Some(obs) = &self.observer {
            obs.tools.background.close_native(&self.scope, c6_tools::TaskState::Lost);
        }
    }
}

impl Mapper {
    /// Notes a model call's usage to date from one of its messages; the call
    /// before it in the same conversation is recorded once this one starts.
    async fn note_usage(&mut self, who: Option<&str>, message: &Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        let (Some(id), u) = (message["id"].as_str(), &message["usage"]) else { return Ok(()) };
        if !u.is_object() {
            return Ok(());
        }
        let key = who.map(str::to_owned);
        if self.call_usage.get(&key).is_some_and(|(open, _, _)| open != id) {
            self.record_usage(who, sink).await?;
        }
        let model = message["model"].as_str().unwrap_or_default().to_owned();
        self.call_usage.insert(key, (id.to_owned(), model, u.clone()));
        if who.is_none() {
            self.per_call = true;
        }
        Ok(())
    }

    /// Records a conversation's open model call, in the session's log or its
    /// subagent's mirror.
    async fn record_usage(&mut self, who: Option<&str>, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        let Some((_, model, u)) = self.call_usage.remove(&who.map(str::to_owned)) else { return Ok(()) };
        let window = window_of(&model);
        let event = session_event::Kind::Usage(usage(model, &u, window));
        match who {
            None => {
                sink.append(event).await?;
            }
            Some(call) => {
                if let Some((_, log)) = self.child(call, sink).await? {
                    log.append(event).await?;
                }
            }
        }
        Ok(())
    }

    /// Official SDKTaskStarted/Progress/Notification/UpdatedMessage protocol:
    /// https://code.claude.com/docs/en/agent-sdk/typescript#sdktaskstartedmessage
    /// Process these before parent_tool_use_id routing: nested tasks belong
    /// in the common task registry too, even when their traffic is mirrored.
    fn native_task(&mut self, v: &Value) -> bool {
        if v["type"] != "system" {
            return false;
        }
        let subtype = v["subtype"].as_str().unwrap_or("");
        if !matches!(subtype, "task_started" | "task_progress" | "task_notification" | "task_updated") {
            return false;
        }
        let Some(obs) = &self.observer else { return true };
        let Some(task_id) = v["task_id"].as_str().filter(|id| !id.is_empty()) else { return true };
        let run = v["run_id"].as_str();
        let bg = &obs.tools.background;
        if subtype == "task_started" {
            // Description, not the originating tool's command: the protocol
            // does not promise a shell command for every kind of task. A
            // foreground one holds the turn until it ends or the CLI moves it.
            let foreground = v["is_backgrounded"].as_bool() == Some(false);
            let id = bg.start_native(
                &self.scope,
                task_id,
                run,
                v["description"].as_str().unwrap_or(""),
                v["task_type"].as_str().unwrap_or(""),
                foreground,
            );
            if let Some(call) = v["tool_use_id"].as_str().filter(|c| !c.is_empty()) {
                self.call_tasks.insert(call.to_owned(), id);
            }
            return true;
        }
        // The CLI moved a foreground command or subagent to the background
        // (Send now, docs/background.md §4): a background task from now on.
        if subtype == "task_updated" && v["patch"]["is_backgrounded"].as_bool() == Some(true) {
            bg.background_native(&self.scope, task_id, run);
        }
        let state = match subtype {
            "task_notification" => match v["status"].as_str() {
                Some("completed") => c6_tools::TaskState::Finished,
                Some("failed") => c6_tools::TaskState::Failed,
                Some("stopped") => c6_tools::TaskState::Stopped,
                _ => return true, // Do not guess future terminal statuses.
            },
            "task_updated" => match v["patch"]["status"].as_str() {
                Some("completed") => c6_tools::TaskState::Finished,
                Some("failed") => c6_tools::TaskState::Failed,
                Some("killed") => c6_tools::TaskState::Stopped,
                _ => c6_tools::TaskState::Started,
            },
            _ => c6_tools::TaskState::Started,
        };
        let description = if subtype == "task_updated" { v["patch"]["description"].as_str() } else { v["description"].as_str() };
        // The summary is metadata, never fabricated stdout or stderr.
        let summary = v["summary"].as_str().or_else(|| v["patch"]["error"].as_str());
        let elapsed = v["usage"]["duration_ms"].as_u64().map(Duration::from_millis);
        let notification = subtype == "task_notification";
        let id = bg.observe_native(
            &self.scope,
            task_id,
            run,
            description,
            summary,
            elapsed,
            if notification { c6_tools::TaskState::Started } else { state },
        );
        // Only an official terminal notification can supply an inspectable
        // path. Model-generated tool text is never interpreted as a path.
        if notification
            && let Some(root) = self.output_root.as_deref()
            && let Some(path) = v["output_file"].as_str().filter(|s| !s.is_empty())
        {
            bg.capture_native_output(&id, root, Path::new(path), task_id);
        }
        if notification {
            // A completion-driven UI snapshot must see the captured output,
            // not race the file read and retain a metadata-only fallback.
            bg.observe_native(&self.scope, task_id, run, None, None, elapsed, state);
        }
        true
    }

    fn note_calls(&mut self, content: &Value, made_in: Option<&str>) {
        for b in content.as_array().into_iter().flatten().filter(|b| b["type"] == "tool_use") {
            if let Some(id) = b["id"].as_str() {
                self.calls
                    .insert(id.to_owned(), (made_in.map(str::to_owned), b["name"].as_str().unwrap_or("").to_owned(), b["input"].clone()));
                if made_in.is_none() {
                    self.main_calls.insert(id.to_owned());
                }
                if b["name"].as_str().is_some_and(|n| n.starts_with("mcp__")) {
                    self.mcp_calls.insert(id.to_owned());
                }
            }
        }
    }

    /// Send now acts on whatever holds the main turn, so do not issue it if
    /// even one of the outstanding calls is outside this narrow allowlist.
    fn blocked_on_carbon6(&self) -> bool {
        !self.main_calls.is_empty()
            && self.main_calls.iter().all(|id| {
                self.calls.get(id).is_some_and(|(_, tool, input)| match tool.as_str() {
                    "mcp__carbon6__Task" => input["run_in_background"].as_bool() != Some(true),
                    "mcp__carbon6__wait_for" => true,
                    _ => false,
                })
            })
    }

    /// The subagent started by call `call`, mirrored from now on.
    async fn child(&mut self, call: &str, sink: &Arc<dyn EventSink>) -> anyhow::Result<Option<(String, Arc<dyn EventSink>)>> {
        if let Some(c) = self.children.get(call) {
            return Ok(Some((c.id.clone(), c.log.clone())));
        }
        let Some(obs) = self.observer.clone() else { return Ok(None) };
        let Some((made_in, tool, input)) = self.calls.get(call).cloned() else { return Ok(None) };
        // parent_tool_use_id is also present on ordinary tool traffic (notably
        // Bash); only Claude's agent-spawning tools represent mirrored children.
        if !matches!(tool.as_str(), "Agent" | "Task") {
            return Ok(None);
        }
        // Its parent: the session, or the subagent that made the call.
        let (parent_id, parent_log, parent_depth) = match made_in.as_deref().and_then(|m| self.children.values().find(|c| c.id == m)) {
            Some(c) => (c.id.clone(), c.log.clone(), c.depth),
            None => (obs.session_id.clone(), sink.clone(), crate::subagent::depth_of(&obs.spec)),
        };
        let id = uuid::Uuid::now_v7().to_string();
        let description = input["description"].as_str().unwrap_or("Subagent").to_owned();
        let agent = input["subagent_type"].as_str().filter(|a| *a != "general-purpose").unwrap_or_default().to_owned();
        let spawn = SubagentSpawned {
            call_id: call.to_owned(),
            child_session_id: id.clone(),
            agent: agent.clone(),
            description: description.clone(),
            background_task_id: self.call_tasks.get(call).cloned().unwrap_or_default(),
            model: None,
            remote: None,
            ..Default::default()
        };
        parent_log.append(session_event::Kind::SubagentSpawned(spawn.clone())).await?;
        let started = SessionStarted {
            command_id: String::new(),
            title: if agent.is_empty() { description } else { format!("{description} ({agent})") },
            parent_session_id: parent_id.clone(),
            parent_call_id: call.to_owned(),
            system_prompt: "(Claude Code's own subagent)".into(),
            tools: Vec::new(),
            agent,
            depth: parent_depth + 1,
            ..obs.started.clone()
        };
        let root = obs.spec.delegation.as_ref().map_or(obs.session_id.as_str(), |d| d.root_session_id.as_str()).to_owned();
        let spec = CreateSession {
            seed: Vec::new(),
            delegation: Some(Delegation {
                parent_session_id: parent_id,
                parent_call_id: call.to_owned(),
                root_session_id: root,
                agent_json: String::new(),
                depth: parent_depth + 1,
                observed: true,
            }),
            ..obs.spec.clone()
        };
        let ev = SessionEvent { seq: 1, ts_ms: c6_core::now_ms(), kind: Some(session_event::Kind::Started(started)) };
        obs.journal.create_session(&id, &spec, &ev).await?;
        let log: Arc<dyn EventSink> = Arc::new(crate::session::Writer::new(id.clone(), obs.journal.clone(), obs.link.clone(), 2));
        log.append(session_event::Kind::TurnStarted(TurnStarted { turn: 1, ..Default::default() })).await?;
        self.children
            .insert(call.to_owned(), Child { id: id.clone(), log: log.clone(), depth: parent_depth + 1, open: true, parent_log, spawn });
        Ok(Some((id, log)))
    }

    /// The call that started a subagent got its result: its turn is over,
    /// unless it runs in the background (that result only says it started).
    async fn ended(&mut self, call: &str, is_error: bool) -> anyhow::Result<()> {
        if self.backgrounded.contains(call) {
            return Ok(());
        }
        let reason = if is_error { TurnEndReason::Error } else { TurnEndReason::Completed };
        self.end_child(call, reason).await
    }

    async fn end_child(&mut self, call: &str, reason: TurnEndReason) -> anyhow::Result<()> {
        if let Some(c) = self.children.get_mut(call).filter(|c| c.open) {
            c.open = false;
            c.log.append(session_event::Kind::TurnEnded(TurnEnded { turn: 1, reason: reason as i32 })).await?;
        }
        Ok(())
    }

    /// A task Claude Code started for a call (`tool_use_id`): a subagent in
    /// the background is noted as such when it starts, and its mirror ends
    /// with the task's last status.
    async fn task_of_call(&mut self, v: &Value) -> anyhow::Result<()> {
        // A subagent the CLI moved to the background: its call's result comes
        // now, and the subagent goes on.
        if v["subtype"] == "task_updated"
            && v["patch"]["is_backgrounded"].as_bool() == Some(true)
            && let Some(call) = v["task_id"].as_str().and_then(|t| self.task_calls.get(t))
        {
            self.backgrounded.insert(call.clone());
        }
        let Some(call) = v["tool_use_id"].as_str().filter(|c| !c.is_empty()) else { return Ok(()) };
        let reason = match v["subtype"].as_str().unwrap_or("") {
            "task_started" => {
                if v["is_backgrounded"].as_bool() == Some(true) {
                    self.backgrounded.insert(call.to_owned());
                }
                if let Some(task) = v["task_id"].as_str() {
                    self.task_calls.insert(task.to_owned(), call.to_owned());
                }
                if let (Some(id), Some(child)) = (self.call_tasks.get(call), self.children.get_mut(call))
                    && child.spawn.background_task_id != *id
                {
                    let mut spawn = child.spawn.clone();
                    spawn.background_task_id = id.clone();
                    child.parent_log.append(session_event::Kind::SubagentSpawned(spawn.clone())).await?;
                    child.spawn = spawn;
                }
                return Ok(());
            }
            "task_notification" => v["status"].as_str(),
            "task_updated" => v["patch"]["status"].as_str(),
            _ => None,
        };
        let reason = match reason {
            Some("completed") => TurnEndReason::Completed,
            Some("failed") => TurnEndReason::Error,
            Some("stopped" | "killed") => TurnEndReason::Interrupted,
            _ => return Ok(()),
        };
        self.end_child(call, reason).await
    }

    async fn close_children(&mut self, reason: TurnEndReason) -> anyhow::Result<()> {
        for c in self.children.values_mut().filter(|c| c.open) {
            c.open = false;
            c.log.append(session_event::Kind::TurnEnded(TurnEnded { turn: 1, reason: reason as i32 })).await?;
        }
        Ok(())
    }

    /// A message of one of Claude Code's subagents, into its mirror.
    async fn handle_child(&mut self, call: &str, v: &Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        let Some((id, log)) = self.child(call, sink).await? else { return Ok(()) };
        match v["type"].as_str().unwrap_or("") {
            "assistant" => {
                self.note_usage(Some(call), &v["message"], sink).await?;
                self.note_calls(&v["message"]["content"], Some(&id));
                let blocks = assistant_blocks(v);
                if !blocks.is_empty() {
                    let stop_reason = v["message"]["stop_reason"].as_str().unwrap_or("").to_owned();
                    log.append(session_event::Kind::Assistant(AssistantMessage { turn: 1, blocks, stop_reason })).await?;
                }
            }
            "user" => {
                self.record_usage(Some(call), sink).await?;
                let content = &v["message"]["content"];
                // Its task (text), or results of its own calls.
                let text = match content {
                    Value::String(s) => s.clone(),
                    Value::Array(parts) => {
                        parts.iter().filter(|p| p["type"] == "text").filter_map(|p| p["text"].as_str()).collect::<Vec<_>>().join("\n")
                    }
                    _ => String::new(),
                };
                if !text.trim().is_empty() {
                    log.append(session_event::Kind::User(UserMessage {
                        text,
                        delegated_by: call.to_owned(),
                        origin_recorded: true,
                        ..Default::default()
                    }))
                    .await?;
                }
                for b in content.as_array().into_iter().flatten().filter(|b| b["type"] == "tool_result") {
                    let r = tool_result(b);
                    let (call_id, is_error) = (r.call_id.clone(), r.is_error);
                    log.append(session_event::Kind::ToolResult(r)).await?;
                    self.ended(&call_id, is_error).await?;
                }
            }
            _ => {} // its partial deltas: the mirror shows whole messages
        }
        Ok(())
    }

    async fn handle(&mut self, v: &Value, sink: &Arc<dyn EventSink>) -> anyhow::Result<()> {
        // The subscription's limits: for the head, not the transcript.
        if v["type"] == "rate_limit_event" {
            sink.ephemeral(ephemeral_event::Kind::RateLimit(c6_proto::RateLimit { json: v["rate_limit_info"].to_string() }));
            return Ok(());
        }
        if self.native_task(v) {
            self.saw_output = true;
            return self.task_of_call(v).await;
        }
        // A subagent's traffic goes to its mirror (its report also comes as
        // the call's tool result).
        if let Some(call) = v["parent_tool_use_id"].as_str() {
            // Progress of an MCP tool's call, not a subagent of Claude Code's.
            if self.mcp_calls.contains(call) {
                return Ok(());
            }
            return self.handle_child(call, v, sink).await;
        }
        self.saw_output = true;
        match v["type"].as_str().unwrap_or("") {
            "stream_event" => {
                let ev = &v["event"];
                if ev["type"] == "content_block_delta" {
                    let d = &ev["delta"];
                    match d["type"].as_str() {
                        Some("text_delta") => sink.ephemeral(ephemeral_event::Kind::Text(TextDelta {
                            turn: self.turn,
                            text: d["text"].as_str().unwrap_or("").into(),
                            ..Default::default()
                        })),
                        Some("thinking_delta") => sink.ephemeral(ephemeral_event::Kind::Thinking(TextDelta {
                            turn: self.turn,
                            text: d["thinking"].as_str().unwrap_or("").into(),
                            ..Default::default()
                        })),
                        _ => {}
                    }
                }
            }
            "assistant" => {
                self.note_usage(None, &v["message"], sink).await?;
                self.note_calls(&v["message"]["content"], None);
                let blocks = assistant_blocks(v);
                if !blocks.is_empty() {
                    let stop_reason = v["message"]["stop_reason"].as_str().unwrap_or("").to_owned();
                    sink.append(session_event::Kind::Assistant(AssistantMessage { turn: self.turn, blocks, stop_reason })).await?;
                }
            }
            "user" => {
                self.record_usage(None, sink).await?;
                for b in v["message"]["content"].as_array().into_iter().flatten() {
                    if b["type"] != "tool_result" {
                        continue;
                    }
                    let r = tool_result(b);
                    let (call_id, is_error) = (r.call_id.clone(), r.is_error);
                    self.main_calls.remove(&call_id);
                    sink.append(session_event::Kind::ToolResult(r)).await?;
                    self.ended(&call_id, is_error).await?;
                }
            }
            "result" => {
                let open: Vec<Option<String>> = self.call_usage.keys().cloned().collect();
                for who in open {
                    self.record_usage(who.as_deref(), sink).await?;
                }
                // A Claude Code that doesn't say each call's usage: the turn's
                // total stands in (its context then reads high).
                if !std::mem::take(&mut self.per_call) {
                    let u = &v["usage"];
                    let model = v["modelUsage"].as_object().and_then(|m| m.keys().next().cloned()).unwrap_or_default();
                    let window = v["modelUsage"][&model]["contextWindow"].as_u64().unwrap_or_else(|| window_of(&model));
                    sink.append(session_event::Kind::Usage(usage(model, u, window))).await?;
                }
                if v["is_error"].as_bool().unwrap_or(false) && self.interrupted {
                    self.result = Some(TurnEndReason::Interrupted);
                } else if v["is_error"].as_bool().unwrap_or(false) {
                    // A structured execution failure can carry its real
                    // cause in `errors`, not `result`. Surface only this
                    // recognized diagnostic, not raw CLI output or IDs.
                    const MISSING_RESUME: &str = "No conversation found with session ID";
                    let missing = std::iter::once(&v["result"])
                        .chain(v["errors"].as_array().into_iter().flatten())
                        .filter_map(Value::as_str)
                        .any(|s| {
                            let s = s.trim();
                            s.strip_prefix("Error: ").unwrap_or(s).starts_with(MISSING_RESUME)
                        });
                    let msg = if missing {
                        MISSING_RESUME
                    } else {
                        v["result"].as_str().filter(|s| !s.is_empty()).or(v["subtype"].as_str()).unwrap_or("error")
                    };
                    sink.append(session_event::Kind::Error(ErrorEvent { message: format!("Claude Code: {msg}") })).await?;
                    self.result = Some(TurnEndReason::Error);
                } else {
                    self.result = Some(TurnEndReason::Completed);
                }
            }
            _ => {} // system/init and future message types
        }
        Ok(())
    }
}

/// A model call's usage (Anthropic's names, as Claude Code reports them).
fn usage(model: String, u: &Value, context_window: u64) -> Usage {
    let n = |k: &str| u[k].as_u64().unwrap_or(0);
    Usage {
        model,
        input_tokens: n("input_tokens"),
        output_tokens: n("output_tokens"),
        cache_read_tokens: n("cache_read_input_tokens"),
        cache_write_tokens: n("cache_creation_input_tokens"),
        reasoning_tokens: 0,
        context_window,
        ..Default::default()
    }
}

/// The window of the model a call says it ran on (`claude-opus-5-5`, not
/// the session's alias, `opus`); 0 when it doesn't say.
fn window_of(model: &str) -> u64 {
    if model.is_empty() { 0 } else { c6_llm::window::built_in("anthropic", model) }
}

/// A `tool_result` content block as a tool result event.
fn tool_result(b: &Value) -> ToolResult {
    let output = match &b["content"] {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts.iter().filter_map(|p| p["text"].as_str()).collect::<Vec<_>>().join("\n"),
        _ => String::new(),
    };
    // Images it showed the model (a Read of an image), for the transcript.
    let images: Vec<c6_proto::Attachment> = b["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|p| p["type"] == "image" && p["source"]["type"] == "base64")
        .filter_map(|p| {
            use base64::Engine;
            let data = base64::engine::general_purpose::STANDARD.decode(p["source"]["data"].as_str()?).ok()?;
            Some(c6_proto::Attachment {
                name: "image".into(),
                mime: p["source"]["media_type"].as_str().unwrap_or("image/png").into(),
                data,
            })
        })
        .collect();
    ToolResult {
        call_id: b["tool_use_id"].as_str().unwrap_or("").into(),
        tool: String::new(),
        output,
        is_error: b["is_error"].as_bool().unwrap_or(false),
        truncated: false,
        duration_ms: 0,
        images,
        exit_code: None,
        log_path: None,
    }
}

/// Narration indexes name summarized updates encoded as thinking, not reasoning.
/// Use original content positions before filtering empty or unsupported blocks.
fn assistant_blocks(v: &Value) -> Vec<ContentBlock> {
    v["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(i, b)| {
            let narration =
                v["narration_block_indexes"].as_array().is_some_and(|indexes| indexes.iter().any(|n| n.as_u64() == Some(i as u64)));
            assistant_block(b, narration)
        })
        .collect()
}

fn assistant_block(b: &Value, narration: bool) -> Option<ContentBlock> {
    let block = match b["type"].as_str()? {
        "text" => content_block::Block::Text(b["text"].as_str()?.to_owned()),
        "thinking" if narration => content_block::Block::Narration(b["thinking"].as_str().filter(|t| !t.is_empty())?.to_owned()),
        "thinking" => content_block::Block::Thinking(b["thinking"].as_str().filter(|t| !t.is_empty())?.to_owned()),
        "tool_use" => content_block::Block::ToolUse(ToolUse {
            id: b["id"].as_str()?.to_owned(),
            name: b["name"].as_str()?.to_owned(),
            input_json: b["input"].to_string(),
        }),
        _ => return None,
    };
    Some(ContentBlock { block: Some(block), ..Default::default() })
}

#[cfg(test)]
pub(crate) mod tests {
    /// The fake `claude` these tests use (not the process's environment,
    /// which tests running beside them read).
    pub(super) static BIN: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

    use std::os::unix::process::{CommandExt, ExitStatusExt};
    use std::sync::Mutex;

    use async_trait::async_trait;
    use c6_proto::SessionEvent;

    use super::*;

    #[test]
    fn relative_claude_bin_is_anchored_to_worker_cwd() {
        let relative = PathBuf::from("relative-claude-install/bin/claude");
        let expected = std::env::current_dir().unwrap().join(&relative);
        assert_eq!(absolute_claude_bin(relative), Some(expected));
    }

    #[test]
    fn sdk_notice_uses_structured_task_labels_not_summary_prose_or_ids() {
        let labels = HashMap::from([("sdk-id".into(), ("Run checks".into(), "local_bash".into()))]);
        let event = serde_json::json!({"task_id": "sdk-id", "status": "failed", "summary": "## Actual result\nOne failed."});
        let notice = sdk_task_notice(&event, &labels);
        assert_eq!((notice.kind.as_str(), notice.title.as_str(), notice.status.as_str()), ("command", "Run checks", "failed"));
        assert!(notice.session_id.is_empty(), "a CLI task id is not a session id");
        assert_eq!(notice.markdown, "## Actual result\nOne failed.");
        let agent =
            sdk_task_notice(&serde_json::json!({"task_type": "local_agent", "description": "Review", "status": "completed"}), &labels);
        assert_eq!((agent.kind.as_str(), agent.title.as_str()), ("subagent", "Review"));
        let unknown = sdk_task_notice(&serde_json::json!({"task_id": "raw-id", "summary": "Agent XYZ completed"}), &labels);
        assert_eq!(unknown.kind, "task");
        assert!(unknown.title.is_empty(), "do not parse prose or display the SDK id");
    }

    #[derive(Default)]
    struct VecSink(Mutex<Vec<SessionEvent>>);

    #[async_trait]
    impl EventSink for VecSink {
        async fn append(&self, kind: session_event::Kind) -> anyhow::Result<u64> {
            let mut v = self.0.lock().unwrap();
            let seq = v.len() as u64 + 1;
            v.push(SessionEvent { seq, ts_ms: 0, kind: Some(kind) });
            Ok(v.len() as u64)
        }
        fn ephemeral(&self, _: ephemeral_event::Kind) {}
    }

    #[test]
    fn cli_auth_errors_are_recognized_only_in_diagnostic_frames() {
        for message in ["Not logged in", "Failed to authenticate", "login reached its time limit", "API Error: 401"] {
            assert!(auth_error_text(message));
            assert!(auth_error_frame(&serde_json::json!({"type":"result", "is_error":true, "errors":[message]})));
            assert!(!auth_error_frame(&serde_json::json!({"type":"result", "is_error":false, "result":message})));
            assert!(!auth_error_frame(&serde_json::json!({"type":"assistant", "message":{"content":[{"type":"text","text":message}]}})));
        }
        assert!(auth_error_frame(&serde_json::json!({"type":"assistant", "error":"authentication_failed"})));
        assert!(!auth_error_frame(&serde_json::json!({"type":"assistant", "error":"authentication_failed", "parent_tool_use_id":"child"})));
        assert!(!auth_error_text("HTTP 4012"));
    }

    #[tokio::test]
    async fn managed_cli_is_held_and_redacts_before_spooling_or_mapping() {
        let dir = tempfile::tempdir().unwrap();
        let bins = tempfile::tempdir().unwrap();
        let bin = script(
            bins.path(),
            "native-cli-fixture",
            r#"#!/bin/sh
IFS= read -r _ || exit 2
[ "$CLAUDE_CODE_SUBPROCESS_ENV_SCRUB" = 1 ] || exit 3
[ "$CLAUDE_CODE_OAUTH_TOKEN" = 'synthetic-credential' ] || exit 4
printf '{"type":"assistant","message":{"content":[{"type":"text","text":"output:%s"}]}}\n' "$CLAUDE_CODE_OAUTH_TOKEN"
printf 'API Error: 401 (%s)\n' "$CLAUDE_CODE_OAUTH_TOKEN" >&2
printf '%s\n' '{"type":"result","is_error":true,"errors":["API Error: 401"]}'
IFS= read -r _
"#,
        );
        let held = dir.path().join("held");
        let mut p = Process::spawn_with(
            &bin,
            Launch { conversation: "conversation".into(), ..Default::default() },
            false,
            dir.path(),
            "opus",
            Arc::default(),
            None,
            None,
            Some((&held, "session")),
            CliCredential { token: "synthetic-credential".into(), revision: "revision-a".into() },
        )
        .unwrap();
        assert!(p.is_held());
        let events = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = events.clone();
        let end = c6_testkit::within("CLI diagnostic and stdout to drain", run(&mut p, 1, &[input("command", "hello")], &sink)).await;
        assert!(end.auth_failed);
        let log = format!("{:?}", events.0.lock().unwrap());
        assert!(log.contains("output:[redacted]"));
        assert!(!log.contains("synthetic-credential"));
        assert!(!log.contains("API Error: 401"));
        assert!(!log.contains("TurnEnded"), "the turn owner still has a retry");
        c6_testkit::eventually("the redacted held diagnostic", async || {
            std::fs::read_to_string(held.join("conversation/err")).ok()?.contains("[redacted]").then_some(())
        })
        .await;
        for name in ["out", "err", "meta.json"] {
            let bytes = std::fs::read(held.join("conversation").join(name)).unwrap();
            assert!(!bytes.windows(b"synthetic-credential".len()).any(|part| part == b"synthetic-credential"));
        }
        p.stop().await;
    }

    #[tokio::test]
    async fn narration_and_text_survive_interleaved_tools_in_parent_and_child() {
        for child in [false, true] {
            let recorded = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = if child { Arc::new(VecSink::default()) } else { recorded.clone() };
            let mut mapper = Mapper {
                turn: 436,
                scope: "conversation".into(),
                output_root: None,
                saw_output: false,
                result: None,
                interrupted: false,
                observer: None,
                calls: HashMap::new(),
                main_calls: HashSet::new(),
                mcp_calls: HashSet::new(),
                children: HashMap::new(),
                backgrounded: HashSet::new(),
                task_calls: HashMap::new(),
                call_tasks: HashMap::new(),
                call_usage: HashMap::new(),
                per_call: false,
            };
            if child {
                mapper.children.insert(
                    "task".into(),
                    Child {
                        id: "child".into(),
                        log: recorded.clone(),
                        depth: 1,
                        open: true,
                        parent_log: recorded.clone(),
                        spawn: SubagentSpawned::default(),
                    },
                );
            }
            // Recorded Claude Code 2.1.311 shape: narration indexes refer to
            // the original content array, including empty/unsupported blocks.
            let frames = [
                serde_json::json!({"type": "assistant", "narration_block_indexes": [3], "message": {"content": [
                    {"type": "thinking", "thinking": ""},
                    {"type": "thinking", "thinking": "Private reasoning"},
                    {"type": "future_block"},
                    {"type": "thinking", "thinking": "The loop limit protects against cycles."},
                    {"type": "text", "text": "Checking the setting now."},
                    {"type": "tool_use", "id": "bash", "name": "Bash", "input": {"command": "true"}}
                ], "stop_reason": "tool_use"}}),
                serde_json::json!({"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "bash", "content": "ok"}
                ]}}),
                serde_json::json!({"type": "assistant", "message": {"content": [
                    {"type": "text", "text": "Cleanup is under way."}
                ], "stop_reason": "end_turn"}}),
            ];
            for mut frame in frames {
                if child {
                    frame["parent_tool_use_id"] = "task".into();
                }
                mapper.handle(&frame, &sink).await.unwrap();
            }
            let events = recorded.0.lock().unwrap();
            assert_eq!(events.len(), 3);
            let blocks: Vec<_> = events
                .iter()
                .filter_map(|e| match &e.kind {
                    Some(session_event::Kind::Assistant(a)) => Some(&a.blocks),
                    _ => None,
                })
                .flatten()
                .map(|b| b.block.as_ref().unwrap())
                .collect();
            use content_block::Block;
            assert!(
                matches!(blocks.as_slice(), [Block::Thinking(t), Block::Narration(n), Block::Text(before), Block::ToolUse(_), Block::Text(after)]
                if t == "Private reasoning" && n == "The loop limit protects against cycles."
                    && before == "Checking the setting now." && after == "Cleanup is under way.")
            );
        }
    }

    #[test]
    fn narration_metadata_is_optional_and_only_changes_indexed_thinking() {
        for indexes in
            [Value::Null, serde_json::json!([]), serde_json::json!([1]), serde_json::json!(["0", -1, 99]), serde_json::json!("invalid")]
        {
            let frame = serde_json::json!({"narration_block_indexes": indexes, "message": {"content": [
                {"type": "thinking", "thinking": "Reasoning"}, {"type": "text", "text": "Reply"}
            ]}});
            let blocks = assistant_blocks(&frame);
            assert!(matches!(&blocks[0].block, Some(content_block::Block::Thinking(t)) if t == "Reasoning"));
            assert!(matches!(&blocks[1].block, Some(content_block::Block::Text(t)) if t == "Reply"));
        }
    }

    #[test]
    fn recorded_coordinator_summary_keeps_narration_provenance() {
        // Relevant fields from the Coordinator's Claude Code 2.1.311 JSONL,
        // lines 28939–28943, 2026-11-08. Opaque signatures, usage and tool
        // inputs are omitted. The actual signatures classify the empty block
        // as "thinking" and the 264-character summary as "narration".
        // Local JSONL has no narration_block_indexes; the SDK adds them from
        // those signatures. They index this frame, not apiBlockIndex or the
        // non-empty blocks remaining after filtering.
        let frames: Vec<Value> = serde_json::from_str(
            r#"[
                {"type":"assistant","thinkingDisplay":"updates","apiBlockIndex":0,"message":{
                    "id":"msg_011Cgq1iDTmVz2S73WksHj73","content":[{"type":"thinking","thinking":""}]
                }},
                {"type":"assistant","thinkingDisplay":"updates","apiBlockIndex":1,"message":{
                    "id":"msg_011Cgq1iDTmVz2S73WksHj73","content":[{"type":"thinking","thinking":"Carbon6 is capping how often helper notices can wake me while I'm idle, and I'm going to ask both helpers to report only on changes, not progress. Each update currently costs two wake-ups because the helpers send both a session message and an end-of-turn report.\n\n"}]
                }},
                {"type":"assistant","apiBlockIndex":2,"message":{
                    "id":"msg_011Cgq1iDTmVz2S73WksHj73","content":[{"type":"tool_use","id":"toolu_01YaxdNrRaZikJDjiqutx9oA","name":"mcp__carbon6__SendMessage","input":{}}]
                }},
                {"type":"assistant","apiBlockIndex":3,"message":{
                    "id":"msg_011Cgq1iDTmVz2S73WksHj73","content":[{"type":"tool_use","id":"toolu_01MhE8gNMSvYn8xtDpSpa6PD","name":"mcp__carbon6__SendMessage","input":{}}]
                }}
            ]"#,
        )
        .unwrap();
        let summary = frames[1]["message"]["content"][0]["thinking"].as_str().unwrap();
        assert_eq!(summary.len(), 264);

        for batched in [false, true] {
            for narration in [false, true] {
                let mut frames = frames.clone();
                if batched {
                    let content: Vec<_> = frames.iter().flat_map(|f| f["message"]["content"].as_array().unwrap().clone()).collect();
                    frames.truncate(1);
                    frames[0]["message"]["content"] = content.into();
                }
                if narration {
                    // SDK metadata reconstructed from the actual signature
                    // classification, not copied from the local JSONL.
                    let (frame, block) = if batched { (0, 1) } else { (1, 0) };
                    frames[frame]["narration_block_indexes"] = serde_json::json!([block]);
                }
                let blocks: Vec<_> = frames.iter().flat_map(assistant_blocks).collect();
                assert_eq!(blocks.len(), 3, "empty thinking is omitted, not the summary or either tool");
                match &blocks[0].block {
                    Some(content_block::Block::Narration(text)) if narration => assert_eq!(text, summary),
                    Some(content_block::Block::Thinking(text)) if !narration => assert_eq!(text, summary),
                    other => panic!("unexpected summary classification: {other:?}"),
                }
                for (block, id) in blocks[1..].iter().zip(["toolu_01YaxdNrRaZikJDjiqutx9oA", "toolu_01MhE8gNMSvYn8xtDpSpa6PD"]) {
                    assert!(matches!(&block.block, Some(content_block::Block::ToolUse(tool)) if tool.id == id));
                }
            }
        }
    }

    #[tokio::test]
    async fn native_sdk_task_protocol_maps_runs_progress_and_terminal_states() {
        let dir = tempfile::tempdir().unwrap();
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tools.background.set_sink(Some(tx));
        let observer = Arc::new(Observer {
            tools: tools.clone(),
            journal: Arc::new(crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap()),
            link: Arc::default(),
            session_id: "carbon6-session".into(),
            ownership_epoch: 0,
            spec: CreateSession::default(),
            started: SessionStarted::default(),
        });
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let mut mapper = Mapper {
            turn: 1,
            scope: "cli-conversation".into(),
            output_root: Some(dir.path().to_owned()),
            saw_output: false,
            result: None,
            interrupted: false,
            observer: Some(observer),
            calls: HashMap::new(),
            main_calls: HashSet::new(),
            mcp_calls: HashSet::new(),
            children: HashMap::new(),
            backgrounded: HashSet::new(),
            task_calls: HashMap::new(),
            call_tasks: HashMap::new(),
            call_usage: HashMap::new(),
            per_call: false,
        };
        // Shapes from the official SDKTask*Message definitions. Lifecycle
        // routing precedes subagent traffic routing, including nested tasks.
        for line in [
            r#"{"type":"system","subtype":"task_started","task_id":"native-task","run_id":"001","description":"Run checks","task_type":"local_bash","is_backgrounded":true,"parent_tool_use_id":"nested-call","session_id":"cli-conversation"}"#,
            r#"{"type":"system","subtype":"task_progress","task_id":"native-task","run_id":"001","description":"Run checks","usage":{"total_tokens":42,"tool_uses":1,"duration_ms":27},"summary":"Still checking","session_id":"cli-conversation"}"#,
        ] {
            mapper.handle(&serde_json::from_str(line).unwrap(), &sink).await.unwrap();
        }
        let start = rx.try_recv().unwrap();
        assert_eq!(start.kind, c6_tools::TaskKind::ClaudeCode);
        assert_eq!(start.description, "Run checks");
        assert!(!start.notify);
        assert!(mapper.children.is_empty());
        let snapshot = tools.background.snapshot(&start.id).unwrap();
        assert!(snapshot.running);
        assert_eq!(snapshot.elapsed_ms, 27);
        assert!(snapshot.stdout.text.is_empty());
        assert_eq!(snapshot.combined.as_ref().unwrap().text, "Still checking");
        // A notification's existing file OUTSIDE our output tree must not
        // be read, even though its path came from the trusted CLI stream.
        let private = dir.path().join("private.txt");
        std::fs::write(&private, "do not expose these bytes").unwrap();
        mapper
            .handle(
                &serde_json::json!({
                    "type": "system", "subtype": "task_notification", "task_id": "native-task", "run_id": "001",
                    "status": "failed", "summary": "Checks failed", "output_file": private,
                    "usage": {"total_tokens": 42, "tool_uses": 1, "duration_ms": 31}
                }),
                &sink,
            )
            .await
            .unwrap();
        let done = rx.try_recv().unwrap();
        assert_eq!((done.state, done.exit_code, done.notify), (c6_tools::TaskState::Failed, None, false));
        let snapshot = tools.background.snapshot(&start.id).unwrap();
        assert!(!snapshot.running);
        assert_eq!(snapshot.elapsed_ms, 31);
        assert_eq!(snapshot.combined.as_ref().unwrap().text, "Checks failed");
        assert!(snapshot.combined.as_ref().unwrap().note.contains("unavailable"));
        assert!(!serde_json::to_string(&snapshot).unwrap().contains("do not expose"));
        mapper
            .handle(
                &serde_json::json!({
                    "type":"system", "subtype":"task_started", "task_id":"native-task", "run_id":"002", "description":"Resume checks"
                }),
                &sink,
            )
            .await
            .unwrap();
        let resumed = rx.try_recv().unwrap();
        assert_ne!(resumed.id, start.id);
        let tasks = dir.path().join("claude-501/cli-conversation/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        let output = tasks.join("native-task.output");
        std::fs::write(&output, "real combined bytes").unwrap();
        mapper.handle(&serde_json::json!({
            "type":"system", "subtype":"task_notification", "task_id":"native-task", "run_id":"002", "status":"stopped", "output_file":output, "summary":"Stopped"
        }), &sink).await.unwrap();
        assert_eq!(rx.try_recv().unwrap().state, c6_tools::TaskState::Stopped);
        assert_eq!(tools.background.snapshot(&resumed.id).unwrap().combined.unwrap().text, "real combined bytes");
        mapper
            .handle(
                &serde_json::json!({
                    "type":"system", "subtype":"task_started", "task_id":"agent-task", "run_id":"agent-run",
                    "description":"Background subagent", "task_type":"local_agent", "is_backgrounded":true
                }),
                &sink,
            )
            .await
            .unwrap();
        let agent = rx.try_recv().unwrap();
        mapper
            .handle(
                &serde_json::json!({
                    "type":"system", "subtype":"task_updated", "task_id":"agent-task", "run_id":"agent-run",
                    "patch":{"status":"completed"}
                }),
                &sink,
            )
            .await
            .unwrap();
        assert_eq!(rx.try_recv().unwrap().state, c6_tools::TaskState::Finished);
        assert!(!tools.background.snapshot(&agent.id).unwrap().running);
        mapper
            .handle(
                &serde_json::json!({
                    "type":"system", "subtype":"task_started", "task_id":"orphan", "description":"No notification"
                }),
                &sink,
            )
            .await
            .unwrap();
        let orphan = rx.try_recv().unwrap();
        drop(mapper);
        let lost = rx.try_recv().unwrap();
        assert_eq!(lost.id, orphan.id);
        assert_eq!((lost.state, lost.exit_code, lost.notify), (c6_tools::TaskState::Lost, None, false));
        assert!(!tools.background.snapshot(&orphan.id).unwrap().running);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn native_agent_mirrors_link_exact_registry_ids_in_either_start_order() {
        for (task_first, backgrounded) in [(true, true), (false, true), (true, false), (false, false)] {
            let dir = tempfile::tempdir().unwrap();
            let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            tools.background.set_sink(Some(tx));
            let observer = observer(dir.path(), tools.clone()).await;
            let journal = observer.journal.clone();
            let recorded = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = recorded.clone();
            let mut mapper = Mapper {
                turn: 1,
                scope: "cli-conversation".into(),
                output_root: None,
                saw_output: false,
                result: None,
                interrupted: false,
                observer: Some(observer),
                calls: HashMap::new(),
                main_calls: HashSet::new(),
                mcp_calls: HashSet::new(),
                children: HashMap::new(),
                backgrounded: HashSet::new(),
                task_calls: HashMap::new(),
                call_tasks: HashMap::new(),
                call_usage: HashMap::new(),
                per_call: false,
            };
            let call = serde_json::json!({"type":"assistant","message":{"content":[{
                "type":"tool_use","id":"agent-call","name":"Agent",
                "input":{"description":"Review session layout","subagent_type":"explorer","prompt":"Review it."}
            }]}});
            let start = serde_json::json!({
                "type":"system","subtype":"task_started","task_id":"native-agent","run_id":"run-1",
                "tool_use_id":"agent-call","description":"SDK task description","task_type":"local_agent",
                "is_backgrounded":backgrounded
            });
            let traffic = serde_json::json!({"type":"assistant","parent_tool_use_id":"agent-call",
                "message":{"content":[{"type":"text","text":"Checking the layout."}]}});
            mapper.handle(&call, &sink).await.unwrap();
            for frame in if task_first { [&start, &traffic] } else { [&traffic, &start] } {
                mapper.handle(frame, &sink).await.unwrap();
            }
            let task = rx.try_recv().unwrap();
            assert_eq!(task.native_type, "local_agent");
            assert_eq!(task.foreground, !backgrounded, "linking does not promote foreground work to background work");
            assert_eq!(task.id, "claude:[\"cli-conversation\",\"native-agent\",\"run\",\"run-1\"]");
            let spawns = || {
                recorded
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|e| match &e.kind {
                        Some(session_event::Kind::SubagentSpawned(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            };
            let linked = spawns();
            assert_eq!(linked.len(), if task_first { 1 } else { 2 });
            let last = linked.last().unwrap();
            assert_eq!(
                (last.call_id.as_str(), last.description.as_str(), last.agent.as_str()),
                ("agent-call", "Review session layout", "explorer")
            );
            assert_eq!(last.background_task_id, task.id, "the exact registry ID, not the native task ID or an inferred name");
            if !task_first {
                assert!(linked[0].background_task_id.is_empty());
                let mut original = linked[0].clone();
                original.background_task_id = task.id.clone();
                assert_eq!(original, *last, "the late link preserves the original child, call and metadata");
            }
            assert_eq!(mapper.children.len(), 1);
            assert_eq!(mapper.children["agent-call"].id, last.child_session_id);
            let (spec, child_events) = journal.load_session(&last.child_session_id).await.unwrap().unwrap();
            assert!(spec.delegation.unwrap().observed, "the mirror stays read-only");
            assert_eq!(child_events.iter().filter(|e| matches!(e.kind, Some(session_event::Kind::Started(_)))).count(), 1);
            // A replayed start must not append another link or create a child.
            mapper.handle(&start, &sink).await.unwrap();
            assert_eq!(spawns(), linked);
            if !backgrounded {
                mapper
                    .handle(
                        &serde_json::json!({"type":"system","subtype":"task_updated",
                    "task_id":"native-agent","run_id":"run-1","patch":{"is_backgrounded":true}}),
                        &sink,
                    )
                    .await
                    .unwrap();
                let moved = rx.try_recv().unwrap();
                assert_eq!(moved.id, task.id);
                assert!(!moved.foreground, "only the native lifecycle moves the task into the background");
                assert_eq!(spawns(), linked, "backgrounding keeps the existing mirror identity link");
            }
            assert_eq!(
                tools.background.native_stop(&task.id).as_deref(),
                Some("native-agent"),
                "the underlying native task retains its real Stop target"
            );
        }
    }

    #[tokio::test]
    async fn bash_native_tasks_are_not_mirrored_as_subagents() {
        for (backgrounded, moved) in [(false, false), (false, true), (true, false)] {
            let dir = tempfile::tempdir().unwrap();
            let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            tools.background.set_sink(Some(tx));
            let journal = Arc::new(crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap());
            let observer = Observer {
                tools,
                journal: journal.clone(),
                link: Arc::default(),
                session_id: "carbon6-session".into(),
                ownership_epoch: 0,
                spec: CreateSession::default(),
                started: SessionStarted::default(),
            };
            let vec_sink = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = vec_sink.clone();
            let mut mapper = Mapper {
                turn: 1,
                scope: "cli-conversation".into(),
                output_root: Some(dir.path().to_owned()),
                saw_output: false,
                result: None,
                interrupted: false,
                observer: Some(Arc::new(observer)),
                calls: HashMap::new(),
                main_calls: HashSet::new(),
                mcp_calls: HashSet::new(),
                children: HashMap::new(),
                backgrounded: HashSet::new(),
                task_calls: HashMap::new(),
                call_tasks: HashMap::new(),
                call_usage: HashMap::new(),
                per_call: false,
            };
            // Recorded stream shapes for a foreground Bash tool call and its
            // native local_bash lifecycle; Bash can also carry parent_tool_use_id.
            for line in [
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"bash-call","name":"Bash","input":{"command":"pwd","description":"Run pwd"}}]},"parent_tool_use_id":null}"#,
                r#"{"type":"system","subtype":"task_started","task_id":"bash-task","run_id":"run-1","tool_use_id":"bash-call","description":"Run pwd","task_type":"local_bash","is_backgrounded":false,"parent_tool_use_id":"bash-call"}"#,
                r#"{"type":"assistant","parent_tool_use_id":"bash-call","message":{"content":[{"type":"text","text":"pwd running"}]}}"#,
            ] {
                let mut v: Value = serde_json::from_str(line).unwrap();
                if v["subtype"] == "task_started" {
                    v["is_backgrounded"] = backgrounded.into();
                }
                mapper.handle(&v, &sink).await.unwrap();
            }
            if moved {
                mapper.handle(&serde_json::json!({"type":"system","subtype":"task_updated","task_id":"bash-task","run_id":"run-1","patch":{"is_backgrounded":true}}), &sink).await.unwrap();
                mapper.handle(&serde_json::json!({"type":"assistant","parent_tool_use_id":"bash-call","message":{"content":[{"type":"text","text":"pwd backgrounded"}]}}), &sink).await.unwrap();
            }
            for line in [
                r#"{"type":"system","subtype":"task_notification","task_id":"bash-task","run_id":"run-1","status":"completed","summary":"Done","parent_tool_use_id":"bash-call"}"#,
                r#"{"type":"assistant","parent_tool_use_id":"bash-call","message":{"content":[{"type":"text","text":"pwd completed"}]}}"#,
                r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"bash-call","content":"Done"}]},"parent_tool_use_id":null}"#,
            ] {
                mapper.handle(&serde_json::from_str(line).unwrap(), &sink).await.unwrap();
            }
            assert!(mapper.children.is_empty());
            assert!(!vec_sink.0.lock().unwrap().iter().any(|event| matches!(event.kind, Some(session_event::Kind::SubagentSpawned(_)))));
            assert!(journal.unacked().await.unwrap().is_empty(), "no child session was journaled");
            let tasks: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            assert_eq!(tasks.len(), if moved { 3 } else { 2 });
            assert_eq!((tasks[0].native_type.as_str(), tasks[0].foreground), ("local_bash", !backgrounded));
            assert_eq!(tasks.last().unwrap().state, c6_tools::TaskState::Finished, "Bash still has its native task lifecycle");
        }
    }

    #[tokio::test]
    async fn native_cli_output_is_captured_before_private_root_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "claude-native",
            r#"#!/bin/sh
read -r line
tasks="$CLAUDE_CODE_TMPDIR/claude-501/session/tasks"
mkdir -p "$tasks"
printf 'actual combined bytes' > "$tasks/task.output"
printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"task","description":"Native shell","task_type":"local_bash","is_backgrounded":true}'
printf '{"type":"system","subtype":"task_notification","task_id":"task","status":"completed","summary":"Completed","output_file":"%s"}\n' "$tasks/task.output"
printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"orphan","description":"Unnotified task","task_type":"local_agent"}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{}}'
"#,
        );
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tools.background.set_sink(Some(tx));
        let observer = observer(dir.path(), tools.clone()).await;
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let mut p = spawn(&bin, dir.path(), "session", false, Some(observer));
        let end = run(&mut p, 1, &[input("c1", "task")], &sink).await;
        assert_eq!(end, TurnEnd { reason: Some(TurnEndReason::Completed), alive: true, no_conversation: false, auth_failed: false });
        // It exits after its result: what it was running is lost.
        assert!(p.next_line().await.is_none());
        p.exited().await;
        let started = rx.try_recv().unwrap();
        let finished = rx.try_recv().unwrap();
        let orphan = rx.try_recv().unwrap();
        let lost = rx.try_recv().unwrap();
        assert_eq!((finished.state, lost.state), (c6_tools::TaskState::Finished, c6_tools::TaskState::Lost));
        assert_eq!(orphan.id, lost.id);
        assert!(!finished.notify && !lost.notify);
        assert_eq!(finished.exit_code, None);
        assert_eq!(tools.background.snapshot(&started.id).unwrap().combined.unwrap().text, "actual combined bytes");
        assert!(!tools.background.snapshot(&orphan.id).unwrap().running);
    }

    /// Private fixture roots only. Held Drop intentionally survives worker
    /// loss, so tests must separately kill freshly revalidated groups even
    /// when an assertion unwinds before their async success-path cleanup.
    pub(crate) struct HeldFixtureCleanup(pub PathBuf);

    impl Drop for HeldFixtureCleanup {
        fn drop(&mut self) {
            let Ok(entries) = std::fs::read_dir(&self.0) else { return };
            for entry in entries.flatten() {
                let dir = entry.path();
                let Some(meta) = std::fs::read(dir.join("meta.json")).ok().and_then(|data| serde_json::from_slice::<HeldMeta>(&data).ok())
                else {
                    continue;
                };
                if meta.pgid > 0 && held_group_owned(&meta, &dir) {
                    let _ = killpg(Pid::from_raw(meta.pgid), Signal::SIGKILL);
                }
            }
        }
    }

    /// Direct test launches can remember who they started independently of
    /// metadata that the test may later replace to simulate recovery faults.
    struct SpawnedHeldFixtures(std::cell::RefCell<Vec<SpawnedHeldFixture>>);

    type SpawnedHeldFixture = (PathBuf, PathBuf, Pid, Pid, String);

    impl SpawnedHeldFixtures {
        fn new() -> Self {
            Self(Default::default())
        }

        #[allow(clippy::too_many_arguments)]
        fn spawn(
            &self,
            dir: &Path,
            session: &str,
            bin: &Path,
            launch: Launch,
            resume: bool,
            cwd: &Path,
            model: &str,
            stdin: Stdin,
            mcp: Option<crate::mcp_bridge::Registration>,
            observer: Option<Arc<Observer>>,
        ) -> std::io::Result<Process> {
            let process = Process::spawn_held(dir, session, bin, launch, resume, cwd, model, stdin, mcp, observer)?;
            if let (Some(held), Some(pg)) = (&process.held, process.pgid) {
                self.0.borrow_mut().push((held.dir.clone(), bin.to_owned(), pg, held.keeper, process.launch.conversation.clone()));
            }
            Ok(process)
        }
    }

    impl Drop for SpawnedHeldFixtures {
        fn drop(&mut self) {
            for (dir, bin, pg, keeper, conversation) in self.0.get_mut().drain(..) {
                let replacement_keeper = || {
                    read_held_metadata(&dir.join("meta.json"))
                        .is_ok_and(|meta| meta.pgid == pg.as_raw() && keeper_holds_fifo(Pid::from_raw(meta.keeper), pg, &dir))
                };
                if keeper_holds_fifo(keeper, pg, &dir) || fixture_wrapper_owned(pg, &bin, &conversation) || replacement_keeper() {
                    let _ = killpg(pg, Signal::SIGKILL);
                }
            }
        }
    }

    fn fixture_wrapper_owned(pg: Pid, bin: &Path, conversation: &str) -> bool {
        let exact_wrapper = |args: &[&str]| {
            matches!(args, [_, "-c", r#""$@"; echo $? > "$C6_HELD_CODE""#, "sh", program, ..] if Path::new(program) == bin)
                && claude_args_for(args, conversation)
        };
        if nix::unistd::getpgid(Some(pg)).ok() != Some(pg) {
            return false;
        }
        #[cfg(target_os = "linux")]
        return std::fs::read_to_string(format!("/proc/{pg}/cmdline"))
            .is_ok_and(|data| exact_wrapper(&data.split_terminator('\0').collect::<Vec<_>>()));
        #[cfg(target_os = "macos")]
        return darwin_process_args(pg.as_raw())
            .ok()
            .and_then(|data| darwin_procargs(&data).map(|args| exact_wrapper(&args)))
            .unwrap_or(false);
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = exact_wrapper;
            false
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn held_fixture_unwind_kills_descendants_without_signaling_a_forged_sibling() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(dir.path(), "claude-fixture", "#!/bin/sh\nwhile read -r line; do :; done\n");
        let fixture = SpawnedHeldFixtures::new();
        let sibling_fixture = SpawnedHeldFixtures::new();
        let spawn = |fixture: &SpawnedHeldFixtures, root: &str| {
            let launch = Launch { conversation: "fixture-conversation".into(), ..Default::default() };
            fixture
                .spawn(&dir.path().join(root), "fixture-session", &bin, launch, false, dir.path(), "opus", Arc::default(), None, None)
                .unwrap()
        };
        let mut owned = spawn(&fixture, "owned");
        let sibling = spawn(&sibling_fixture, "sibling");
        let pg = owned.pgid.unwrap();
        let sibling_pg = sibling.pgid.unwrap();
        let owned_held = owned.held.as_ref().unwrap();
        let sibling_held = sibling.held.as_ref().unwrap();
        let mut member = tokio::process::Command::new("sleep").arg("300").process_group(pg.as_raw()).kill_on_drop(true).spawn().unwrap();
        c6_testkit::eventually("both held fixture keepers to pin their groups", async || {
            (keeper_holds_fifo(owned_held.keeper, pg, &owned_held.dir)
                && keeper_holds_fifo(sibling_held.keeper, sibling_pg, &sibling_held.dir))
            .then_some(())
        })
        .await;
        std::fs::copy(sibling_held.dir.join("meta.json"), owned_held.dir.join("meta.json")).unwrap();
        assert!(
            std::panic::catch_unwind(move || {
                let _fixture = fixture;
                panic!("synthetic held-fixture panic");
            })
            .is_err()
        );
        let status = c6_testkit::within("the unwound fixture's group member to die", member.wait()).await.unwrap();
        assert_eq!(status.signal(), Some(nix::libc::SIGKILL));
        c6_testkit::within("the unwound fixture's wrapper to exit", owned.wait_exit()).await;
        assert!(keeper_holds_fifo(sibling_held.keeper, sibling_pg, &sibling_held.dir), "forged metadata must not signal the sibling");
        sibling.close().await;
    }

    /// A directly spawned, unreaped standard child pins the group's leader
    /// PID until the fixture waits. Signal the group first, then reap it.
    struct FixtureChildGroup(Option<std::process::Child>);

    impl FixtureChildGroup {
        fn id(&self) -> u32 {
            self.0.as_ref().expect("fixture group leader not yet reaped").id()
        }

        fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
            let status = self.0.as_mut().expect("fixture group leader not yet reaped").try_wait()?;
            if status.is_some() {
                let _ = self.0.take();
            }
            Ok(status)
        }
    }

    impl Drop for FixtureChildGroup {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = killpg(Pid::from_raw(child.id() as i32), Signal::SIGKILL);
                let _ = child.wait();
            }
        }
    }

    pub(crate) fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        // A concurrent fork can inherit even a CLOEXEC writer until exec,
        // causing ETXTBSY after this thread closes it. Keep the writable fd
        // out of the shared test process altogether; wait for its owner to
        // exit before executing the fixture. No spawn retry is necessary.
        let status = std::process::Command::new("/bin/sh")
            .args(["-c", r#"printf '%s' "$2" > "$1""#, "fixture-writer"])
            .arg(&path)
            .arg(body)
            .status()
            .unwrap();
        assert!(status.success(), "fixture writer failed: {status}");
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn fixture_program_publisher_preserves_literal_path_and_contents() {
        let dir = tempfile::tempdir().unwrap();
        let body = "#!/bin/sh\nprintf '%s' 'literal $variables `commands` and \"quotes\"'\n";
        let bin = script(dir.path(), "fixture 'with $literal `characters`", body);
        assert_eq!(std::fs::read_to_string(&bin).unwrap(), body);
        let out = std::process::Command::new(&bin).output().unwrap();
        assert!(out.status.success());
        assert_eq!(out.stdout, b"literal $variables `commands` and \"quotes\"");
    }

    async fn observer(dir: &Path, tools: Arc<c6_tools::SessionTools>) -> Arc<Observer> {
        Arc::new(Observer {
            tools,
            journal: Arc::new(crate::journal::Journal::open(&dir.join("journal.db")).await.unwrap()),
            link: Arc::default(),
            session_id: "0199-main".into(),
            ownership_epoch: 0,
            spec: CreateSession::default(),
            started: SessionStarted { cwd: dir.display().to_string(), tool_profile: PROFILE.into(), ..Default::default() },
        })
    }

    #[tokio::test]
    async fn cli_credentials_and_auth_reports_use_the_registered_root_before_child_upload() {
        struct RegisteredRoot {
            reports: Mutex<Vec<c6_proto::ClaudeAuthReport>>,
        }

        #[async_trait]
        impl crate::link::LocalHead for RegisteredRoot {
            async fn call(&self, _: &str, _: Value) -> Result<Value, String> {
                panic!("no generic head call")
            }

            async fn credential(&self, _: &str) -> c6_proto::CredentialGrant {
                panic!("CLI credentials must not use the generic grant")
            }

            async fn claude_credential(&self, session: &str, connection: &str) -> c6_proto::CredentialGrant {
                assert_eq!(connection, "claude-connection");
                if session != "registered-root" {
                    return c6_proto::CredentialGrant { error: "no such session on this worker".into(), ..Default::default() };
                }
                c6_proto::CredentialGrant {
                    claude_oauth_token: "synthetic-cli-credential".into(),
                    claude_credential_revision: "synthetic-revision".into(),
                    ..Default::default()
                }
            }

            async fn claude_auth(&self, report: c6_proto::ClaudeAuthReport) {
                self.reports.lock().unwrap().push(report);
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let head = Arc::new(RegisteredRoot { reports: Mutex::new(Vec::new()) });
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let mut observer = observer(dir.path(), tools).await;
        let obs = Arc::get_mut(&mut observer).unwrap();
        obs.link = Arc::new(crate::link::HeadLink::local(head.clone()));
        obs.spec.model = Some(c6_proto::ModelSpec { connection_id: "claude-connection".into(), ..Default::default() });

        // Only the root exists on the head. A delegated actor can launch
        // before its Started event is uploaded, including in incognito.
        for incognito in [false, true] {
            obs.spec.incognito = incognito;
            for delegated in [false, true] {
                obs.session_id = if delegated { "unregistered-child" } else { "registered-root" }.into();
                obs.spec.delegation = delegated.then(|| c6_proto::Delegation {
                    root_session_id: "registered-root".into(),
                    parent_session_id: "unregistered-parent".into(),
                    ..Default::default()
                });
                let credential = obs.cli_credential().await.expect("the registered root authorizes the CLI launch");
                assert!(credential.token == "synthetic-cli-credential");
                assert_eq!(credential.revision, "synthetic-revision");
                for success in [false, true] {
                    obs.report_auth(credential.revision.clone(), success).await;
                }
            }
        }
        let reports = head.reports.lock().unwrap();
        assert_eq!(reports.len(), 8);
        for (index, report) in reports.iter().enumerate() {
            assert_eq!(report.session_id, "registered-root", "auth feedback needs the same registered authority as the grant");
            assert_eq!(report.connection_id, "claude-connection");
            assert_eq!(report.credential_revision, "synthetic-revision");
            assert_eq!(report.success, index % 2 == 1);
        }
    }

    #[test]
    fn compile_cache_launch_identity_tracks_defaults_without_secrets_and_reads_legacy_metadata() {
        let tools = c6_tools::SessionTools::new(PathBuf::from("/work"));
        let baseline = Launch::default();
        assert_eq!(compile_cache_env_fingerprint(&tools.command_defaults()), baseline.compile_cache_env_fingerprint);
        let enabled = vec![
            ("RUSTC_WRAPPER".into(), "/worker/sccache".into()),
            ("SCCACHE_DIR".into(), "/worker/cache".into()),
            ("SCCACHE_CACHE_SIZE".into(), "1000".into()),
        ];
        tools.set_command_env(enabled.clone());
        let cached = Launch { compile_cache_env_fingerprint: compile_cache_env_fingerprint(&tools.command_defaults()), ..baseline.clone() };
        assert_ne!(cached, baseline, "enabling the cache changes launch identity");
        let mut reordered = enabled.clone();
        reordered.reverse();
        assert_eq!(compile_cache_env_fingerprint(&reordered), cached.compile_cache_env_fingerprint);
        for secret in ["first-private-wrapper", "replacement-private-wrapper"] {
            tools.set_secrets(vec![("RUSTC_WRAPPER".into(), secret.into())]);
            assert_eq!(compile_cache_env_fingerprint(&tools.command_defaults()), cached.compile_cache_env_fingerprint);
            assert!(!serde_json::to_string(&cached).unwrap().contains(secret));
        }
        for changed in [
            vec![("SCCACHE_DIR".into(), "/worker/new-cache".into())],
            vec![("SCCACHE_CACHE_SIZE".into(), "2000".into())],
            vec![("CC".into(), "/worker/cache-cc".into())],
        ] {
            tools.set_command_env(changed);
            let changed =
                Launch { compile_cache_env_fingerprint: compile_cache_env_fingerprint(&tools.command_defaults()), ..baseline.clone() };
            assert_ne!(changed, cached, "new cache settings change launch identity");
        }
        tools.set_command_env(Vec::new());
        let disabled =
            Launch { compile_cache_env_fingerprint: compile_cache_env_fingerprint(&tools.command_defaults()), ..baseline.clone() };
        assert_ne!(disabled, cached, "disabling the cache changes launch identity");
        assert_eq!(disabled, baseline);
        let mut legacy = serde_json::to_value(&cached).unwrap();
        legacy.as_object_mut().unwrap().remove("compile_cache_env_fingerprint");
        assert_eq!(serde_json::from_value::<Launch>(legacy).unwrap(), baseline, "pre-cache held metadata still loads");
    }

    #[tokio::test]
    async fn compile_cache_environment_reaches_claude_launch_and_keeps_user_wrapper() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "claude-cache-env",
            r#"#!/bin/sh
printf '{"wrapper":"%s","directory":"%s","size":"%s"}\n' "$RUSTC_WRAPPER" "$SCCACHE_DIR" "$SCCACHE_CACHE_SIZE"
"#,
        );
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        tools.set_command_env(vec![
            ("RUSTC_WRAPPER".into(), "/worker/sccache".into()),
            ("SCCACHE_DIR".into(), "/worker/cache".into()),
            ("SCCACHE_CACHE_SIZE".into(), "1000".into()),
        ]);
        tools.set_secrets(vec![("RUSTC_WRAPPER".into(), "/user/wrapper".into())]);
        let fingerprint = compile_cache_env_fingerprint(&tools.command_defaults());
        assert!(tools.command_defaults().iter().all(|(_, value)| value != "/user/wrapper"), "defaults exclude the secret override");
        let observer = observer(dir.path(), tools).await;
        let mut process = spawn(&bin, dir.path(), "compile-cache-env", false, Some(observer));
        assert_eq!(process.launch().compile_cache_env_fingerprint, fingerprint, "spawn records the actual non-secret launch defaults");
        assert!(!serde_json::to_string(process.launch()).unwrap().contains("/user/wrapper"));
        let output = c6_testkit::within("Claude Code's compile-cache launch environment", process.next_line()).await.unwrap();
        assert_eq!(output, serde_json::json!({"wrapper":"/user/wrapper","directory":"/worker/cache","size":"1000"}));
        process.close().await;
    }

    fn spawn(bin: &Path, cwd: &Path, conversation: &str, resume: bool, observer: Option<Arc<Observer>>) -> Process {
        let launch = Launch { conversation: conversation.into(), ..Default::default() };
        Process::spawn(bin, launch, resume, cwd, "opus", Arc::default(), None, observer).unwrap()
    }

    #[tokio::test]
    async fn terminal_native_updates_wait_for_a_reply_or_authoritative_idle_before_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let changed = Launch { spec_fingerprint: "changed".into(), ..p.launch().clone() };
        for (subtype, status) in [("task_notification", "stopped"), ("task_updated", "killed")] {
            let mut terminal = serde_json::json!({"type":"system", "subtype":subtype, "task_id":"build"});
            if subtype == "task_updated" {
                terminal["patch"] = serde_json::json!({"status":status});
            } else {
                terminal["status"] = status.into();
            }
            assert!(!p.idle_line(terminal, &sink).await.unwrap());
            assert!(p.idle_until(IDLE).is_some(), "the existing idle shutdown still applies when no reply arrives");
            assert!(!p.replacement_ready(&changed), "an empty output queue does not prove the native exchange ended");
            assert!(
                !p.idle_line(serde_json::json!({"type":"system", "subtype":"session_state_changed", "state":"idle"}), &sink).await.unwrap()
            );
            assert!(p.replacement_ready(&changed), "the authoritative idle edge permits replacement without a fabricated turn");
        }
        p.close().await;
    }

    #[tokio::test]
    async fn trim_quiet_rejects_unread_task_start_and_assistant_output() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        assert!(p.trim_quiet(), "fixture writes nothing until given input");
        for value in [
            serde_json::json!({"type":"system", "subtype":"task_started", "task_id":"bg1", "task_type":"local_bash"}),
            serde_json::json!({"type":"assistant", "message":{"role":"assistant", "content":[{"type":"text", "text":"Notification reply"}]}}),
        ] {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            p.lines = rx;
            tx.send((0, value.clone())).unwrap();
            assert!(p.idle_until(Duration::ZERO).is_some(), "unread output is not yet reflected in mapped work");
            assert!(!p.trim_quiet(), "maintenance must not discard queued native output: {value}");
            assert_eq!(p.lines.try_recv().unwrap().1, value);
            assert!(p.trim_quiet(), "the unread-output gate clears only once that output is taken");
        }
        p.close().await;
    }

    #[tokio::test]
    async fn idle_compact_is_delivered_as_a_native_command_without_restarting() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "compact-cli",
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in *'"control_request"'*) continue;; esac
  printf '%s\n' "$line" >> compact-inputs.jsonl
  printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{}}'
done
"#,
        );
        let mut process = spawn(&bin, dir.path(), "s", false, None);
        let pgid = process.pgid;
        assert!(process.trim_quiet());
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let input = PendingInput {
            command_id: "idle-compact:9999999999999:test".into(),
            command: "compact".into(),
            text: "/compact Keep exact errors and the last instruction verbatim.".into(),
            ..Default::default()
        };
        assert_eq!(run(&mut process, 1, &[input], &sink).await.reason, Some(TurnEndReason::Completed));
        assert_eq!(process.pgid, pgid, "compaction must use the existing CLI, not a quiet trim restart");
        let received = std::fs::read_to_string(dir.path().join("compact-inputs.jsonl")).unwrap();
        let wire: Value = serde_json::from_str(received.lines().next().unwrap()).unwrap();
        assert_eq!(wire["message"]["content"], "/compact Keep exact errors and the last instruction verbatim.");
        process.close().await;
    }

    #[tokio::test]
    async fn trim_quiet_rejects_unconsumed_held_output_even_before_a_complete_line_is_queued() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let held_dir = dir.path().join("held-output");
        std::fs::create_dir(&held_dir).unwrap();
        let out = held_dir.join("out");
        std::fs::write(&out, []).unwrap();
        let offset = Arc::new(AtomicU64::new(0));
        // Inject only the output bookkeeping; the fixture itself remains a
        // non-held child and is closed normally after removing this metadata.
        p.held = Some(Held { dir: held_dir, keeper: p.pgid.unwrap(), offset: offset.clone(), done: true, stop_on_drop: false });
        assert!(p.trim_quiet());
        let partial = br#"{"type":"assistant""#;
        std::fs::write(&out, partial).unwrap();
        assert!(p.lines.is_empty(), "the partial held line has not reached the receiver");
        assert!(!p.trim_quiet(), "held bytes beyond the consumed offset are native work too");
        let line = b"{\"type\":\"system\",\"subtype\":\"task_started\",\"task_id\":\"bg1\"}\n";
        std::fs::write(&out, line).unwrap();
        assert!(!p.trim_quiet(), "a complete but untaken line also prevents maintenance");
        p.consumed(line.len() as u64, &serde_json::json!({"type":"system", "subtype":"task_started"}));
        assert_eq!(offset.load(Ordering::SeqCst), line.len() as u64);
        assert!(p.trim_quiet(), "all file bytes have now been taken");
        std::fs::remove_file(&out).unwrap();
        assert!(!p.trim_quiet(), "an unreadable held output file fails closed");
        p.held = None;
        p.close().await;
    }

    #[tokio::test]
    async fn trim_quiet_allows_carbon6_held_shell_and_delegation_that_survive_cli_close() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        if !c6_testkit::have("python3") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let held = dir.path().join("held-shells");
        tools.background.set_held_dir(held.clone());
        let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        tools.background.set_sink(Some(tx));
        let (agent, agent_cancel) = tools.background.start_agent("carbon6-held delegation", false);
        let listener = tokio::net::UnixListener::bind(dir.path().join("trim-gate.sock")).unwrap();
        let job = script(
            dir.path(),
            "held-trim-job",
            r#"#!/usr/bin/env python3
import socket
with socket.socket(socket.AF_UNIX) as gate:
    gate.connect('trim-gate.sock')
    gate.sendall(b'ready')
    assert gate.recv(1) == b'x'
print('held shell finished', flush=True)
"#,
        );
        let shell =
            tools.background.spawn(&shell_quote(&job.to_string_lossy()), dir.path(), false, &CancellationToken::new()).await.unwrap();
        let (mut gate, _) = c6_testkit::within("held shell to connect to its gate", listener.accept()).await.unwrap();
        let mut ready = [0; 5];
        c6_testkit::within("held shell readiness handshake", gate.read_exact(&mut ready)).await.unwrap();
        assert_eq!(&ready, b"ready");
        assert!(held.join(&shell).join("meta.json").is_file(), "this is a real held shell, not just a task-registry entry");
        let p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools.clone()).await));
        assert!(tools.background.snapshot(&agent).unwrap().running);
        assert!(tools.background.snapshot(&shell).unwrap().running);
        assert!(!p.tasks_running(), "carbon6 owns these tasks, not the CLI");
        assert!(p.trim_quiet(), "carbon6-held work must not defer native context maintenance");
        p.close().await;
        assert!(tools.background.snapshot(&agent).unwrap().running, "closing Claude must not end the delegation");
        assert!(!agent_cancel.is_cancelled());
        assert!(tools.background.snapshot(&shell).unwrap().running, "the held shell still waits at its independent gate");
        gate.write_all(b"x").await.unwrap();
        let finished = c6_testkit::within("held shell to finish after its gate opens", async {
            loop {
                let event = events.recv().await.expect("task sink is still connected");
                if event.id == shell && event.state != c6_tools::TaskState::Started {
                    break event;
                }
            }
        })
        .await;
        assert_eq!(finished.state, c6_tools::TaskState::Finished);
        let snapshot = tools.background.snapshot(&shell).unwrap();
        assert!(!snapshot.running);
        assert_eq!(snapshot.exit_code, Some(0));
        assert!(snapshot.stdout.text.contains("held shell finished"));
        tools.background.finish_agent(&agent, Ok("delegation finished after CLI close".into()));
        assert!(!tools.background.snapshot(&agent).unwrap().running);
    }

    #[tokio::test]
    async fn trim_quiet_native_task_lifecycle_requires_completion_and_notification_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let mut p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools).await));
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        assert!(p.trim_quiet());
        let started = serde_json::json!({
            "type":"system", "subtype":"task_started", "task_id":"native-build",
            "description":"Native build", "task_type":"local_bash", "is_backgrounded":true
        });
        assert!(!p.idle_line(started, &sink).await.unwrap());
        assert!(p.tasks_running());
        assert!(!p.trim_quiet(), "native work would be lost if the CLI were replaced now");
        let completed = serde_json::json!({
            "type":"system", "subtype":"task_notification", "task_id":"native-build",
            "status":"completed", "summary":"Native build finished"
        });
        assert!(!p.idle_line(completed, &sink).await.unwrap());
        assert!(!p.tasks_running());
        assert!(p.wake_due().is_some());
        assert!(!p.trim_quiet(), "an undelivered native completion still owns work");
        let (_, notice) = p.take_unwoken().expect("completion must be delivered before trimming");
        assert_eq!(notice.status, "completed");
        assert!(p.wake_due().is_none());
        assert!(p.trim_quiet(), "completed and delivered native work no longer blocks maintenance");
        p.close().await;
    }

    fn input(id: &str, text: &str) -> PendingInput {
        PendingInput { command_id: id.into(), text: text.into(), human_origin: true, ..Default::default() }
    }

    #[test]
    fn only_explicit_human_inputs_are_yours() {
        let human = input("human", "Continue.");
        assert!(is_yours(&human));
        assert!(!is_yours(&PendingInput { human_origin: false, ..human.clone() }));
        // Even an inconsistent human flag cannot override server provenance.
        assert!(!is_yours(&PendingInput {
            api_origin: Some(c6_proto::ApiMessageOrigin { token_name: "build-bot".into() }),
            ..human.clone()
        }));
        assert!(!is_yours(&PendingInput { from_session_id: "other".into(), ..human.clone() }));
        assert!(!is_yours(&PendingInput { delegated_by: "call".into(), ..human.clone() }));
        for command in ["task-notification", "session-message"] {
            assert!(!is_yours(&PendingInput { command: command.into(), ..human.clone() }));
        }
    }

    #[test]
    fn only_supported_raster_attachments_are_sent_as_images() {
        let mut input = input("files", "Read the attachments.");
        input.attachments = vec![
            c6_proto::Attachment { name: "photo.png".into(), mime: "Image/PNG; charset=binary".into(), data: vec![1, 2, 3] },
            c6_proto::Attachment { name: "photo.heic".into(), mime: "image/heic".into(), data: vec![0xff, 0] },
            c6_proto::Attachment { name: "report.pdf".into(), mime: "application/pdf".into(), data: b"%PDF-1.7".to_vec() },
        ];
        let blocks = user_content(&input, None);
        let blocks = blocks.as_array().unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[1]["source"]["media_type"], "image/png");
        let text = blocks[0]["text"].as_str().unwrap();
        assert!(text.contains("photo.heic") && text.contains("report.pdf"));
        assert!(!text.contains('\u{fffd}'));
    }

    #[test]
    fn input_content_labels_api_and_unknown_origins_without_changing_humans_or_sessions() {
        let human = input("human", "Raw message");
        assert_eq!(user_content(&human, None), "Raw message");
        let unknown = PendingInput { human_origin: false, ..human.clone() };
        assert_eq!(user_content(&unknown, None), "Message sent by an automation, not typed by the user:\nRaw message");
        let api = PendingInput {
            api_origin: Some(c6_proto::ApiMessageOrigin { token_name: "build\n\"bot\"".into() }),
            prompt: "Expanded command".into(),
            ..human.clone()
        };
        assert_eq!(
            user_content(&api, Some("Preamble")),
            "Preamble\n\nMessage sent via the API (token \"build\\n\\\"bot\\\"\"), not typed by the user:\nExpanded command"
        );
        assert!(api.attributed_text().starts_with("Message sent via the API"), "API overrides even an inconsistent human flag");
        let unnamed = PendingInput { api_origin: Some(Default::default()), ..unknown.clone() };
        assert_eq!(user_content(&unnamed, None), "Message sent via the API, not typed by the user:\nRaw message");
        let session =
            PendingInput { from_session_id: "other".into(), prompt: "<session-message>Existing wrapper</session-message>".into(), ..api };
        assert_eq!(user_content(&session, None), "<session-message>Existing wrapper</session-message>");
        for command in ["task-notification", "session-message"] {
            assert_eq!(
                user_content(&PendingInput { command: command.into(), ..unknown.clone() }, None),
                "Message sent by an automation, not typed by the user:\nRaw message"
            );
        }
    }

    /// A dead leader is not proof that its group's writers stopped. The
    /// durable barrier survives reopening the journal and never signals the
    /// surviving member (both children are ours so the test can reap them).
    #[tokio::test]
    async fn pgid_barrier_survives_leader_loss_and_journal_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.db");
        let journal = crate::journal::Journal::open(&path).await.unwrap();
        let sid = "carbon6-owner";
        let mut leader = tokio::process::Command::new("sleep").arg("300").process_group(0).kill_on_drop(true).spawn().unwrap();
        let pgid = leader.id().unwrap() as i32;
        let mut member = tokio::process::Command::new("sleep").arg("300").process_group(pgid).kill_on_drop(true).spawn().unwrap();
        journal.track_claude_process(sid, pgid).await.unwrap();
        journal.track_claude_process(sid, pgid).await.unwrap();
        assert!(journal.claude_processes("not-the-owner").await.unwrap().is_empty());
        leader.kill().await.unwrap();
        assert!(confirm_stopped(&journal, sid, Duration::ZERO).await.is_err());
        assert_eq!(journal.claude_processes(sid).await.unwrap(), [pgid]);
        drop(journal);

        let journal = crate::journal::Journal::open(&path).await.unwrap();
        assert!(confirm_stopped(&journal, sid, Duration::from_millis(30)).await.is_err());
        assert_eq!(journal.claude_processes(sid).await.unwrap(), [pgid]);
        assert!(member.try_wait().unwrap().is_none(), "checking a persisted PGID must not signal it");
        member.kill().await.unwrap();
        confirm_stopped(&journal, sid, Duration::ZERO).await.unwrap();
        assert!(journal.claude_processes(sid).await.unwrap().is_empty());
    }

    /// The fake itself checks SQLite when input arrives: a Rust assertion
    /// after ready/turn would not prove the record preceded model input.
    fn pgid_checking_claude(dir: &Path) -> PathBuf {
        script(
            dir,
            "claude-pgid",
            r#"#!/usr/bin/env python3
import json, os, sqlite3, sys
for line in sys.stdin:
    request = json.loads(line)
    with sqlite3.connect('journal.db') as db:
        assert db.execute('SELECT pgid FROM claude_processes WHERE session_id = ?', ('0199-main',)).fetchall() == [(os.getpgrp(),)]
    with open('checked-inputs', 'a') as out:
        out.write(request['type'] + '\n')
    if request['type'] == 'control_request':
        print(json.dumps({'type': 'control_response', 'response': {'subtype': 'error', 'request_id': request['request_id'], 'error': 'test initialization rejected'}}), flush=True)
    else:
        print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': False, 'usage': {}}), flush=True)
"#,
        )
    }

    #[tokio::test]
    async fn nonheld_initialization_is_cleanup_recorded_before_handshake() {
        if !c6_testkit::have("python3") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let bin = pgid_checking_claude(dir.path());
        let observer = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
        let mut p = spawn(&bin, dir.path(), "launch-conversation", false, Some(observer.clone()));
        let pgid = p.pgid.unwrap().as_raw();
        let records = dir.path().join("claude");
        p.record_in(&records).await.unwrap();
        let path = records.join("launch-conversation.pid");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), format!("{pgid}\nlaunch-conversation\n"));
        assert_eq!(observer.journal.claude_processes(&observer.session_id).await.unwrap(), [pgid]);
        assert!(!dir.path().join("checked-inputs").exists(), "recording precedes initialize input");
        assert!(!p.is_held(), "the cleanup record must not make initialization adoptable");
        assert!(Process::held_record(&records.join("held"), "launch-conversation").unwrap().is_none());
        assert!(p.ready(&uuid::Uuid::now_v7().to_string()).await.is_err());
        p.stop_for_rewind().await.unwrap();
        assert!(!path.exists());
        assert_eq!(observer.journal.claude_processes(&observer.session_id).await.unwrap(), [pgid]);
        confirm_stopped(&observer.journal, &observer.session_id, Duration::ZERO).await.unwrap();
    }

    #[tokio::test]
    async fn pgid_is_durable_before_rejected_initialization() {
        if !c6_testkit::have("python3") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let bin = pgid_checking_claude(dir.path());
        let observer = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
        let mut p = spawn(&bin, dir.path(), "cli-conversation-not-owner", false, Some(observer.clone()));
        let pgid = p.pgid.unwrap().as_raw();
        let error = p.ready(&uuid::Uuid::now_v7().to_string()).await.unwrap_err();
        assert!(error.to_string().contains("test initialization rejected"), "{error:#}");
        assert_eq!(std::fs::read_to_string(dir.path().join("checked-inputs")).unwrap(), "control_request\n");
        assert_eq!(observer.journal.claude_processes(&observer.session_id).await.unwrap(), [pgid]);
        assert!(observer.journal.claude_processes("cli-conversation-not-owner").await.unwrap().is_empty());
        // Failed initialize attempts have no pidfile, but stopping/Drop must
        // not retire their durable barrier without a separate absence check.
        assert!(p.pidfile.is_none());
        p.stop_for_rewind().await.unwrap();
        assert_eq!(observer.journal.claude_processes(&observer.session_id).await.unwrap(), [pgid]);
        confirm_stopped(&observer.journal, &observer.session_id, Duration::ZERO).await.unwrap();
        assert!(observer.journal.claude_processes(&observer.session_id).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pgid_is_durable_before_turn_input_and_process_reuse() {
        if !c6_testkit::have("python3") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let bin = pgid_checking_claude(dir.path());
        let observer = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
        let mut p = spawn(&bin, dir.path(), "cli-conversation-not-owner", false, Some(observer.clone()));
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        for turn in 1..=2 {
            let end = run(&mut p, turn, &[input(&format!("c{turn}"), "hi")], &sink).await;
            assert_eq!(end.reason, Some(TurnEndReason::Completed));
        }
        assert_eq!(std::fs::read_to_string(dir.path().join("checked-inputs")).unwrap(), "user\nuser\n");
        p.stop_for_rewind().await.unwrap();
        confirm_stopped(&observer.journal, &observer.session_id, Duration::ZERO).await.unwrap();
    }

    /// A turn with nothing joining it.
    async fn run(p: &mut Process, turn: u64, inputs: &[PendingInput], sink: &Arc<dyn EventSink>) -> TurnEnd {
        let more = tokio::sync::Notify::new();
        p.turn(turn, inputs.to_vec(), false, None, "opus", sink, &Joining::default, &more, &CancellationToken::new()).await.unwrap()
    }

    /// Waits for the turn's first reply.
    async fn replied(sink: &VecSink) {
        c6_testkit::eventually("a reply", async || kinds(sink).contains(&"assistant").then_some(())).await;
    }

    fn kinds(sink: &VecSink) -> Vec<&'static str> {
        sink.0.lock().unwrap().iter().map(kind).collect()
    }

    /// A stand-in `claude` that checks its arguments and replays a transcript.
    fn fake_claude(dir: &Path) -> PathBuf {
        let script_body = r#"#!/bin/sh
case "$*" in *--dangerously-skip-permissions*) ;; *) echo "missing yolo flag" >&2; exit 2;; esac
case "$*" in *"--resume"*) echo "No conversation found with session ID" >&2; exit 1;; esac
case "$*" in *"--input-format stream-json"*) ;; *) echo "missing stream-json input" >&2; exit 2;; esac
read -r prompt
pwd > cwd.txt
printf '%s' "$CLAUDE_CODE_TMPDIR" > output-root.txt
printf '%s\n' "$@" > args.txt
while [ $# -gt 0 ]; do [ "$1" = "--settings" ] && printf '%s' "$2" > settings.txt; [ "$1" = "--append-system-prompt" ] && printf '%s' "$2" > system.txt; [ "$1" = "--append-system-prompt-file" ] && cat "$2" > system.txt; [ "$1" = "--mcp-config" ] && printf '%s %s %s' "$2" "$MCP_TOOL_TIMEOUT" "$CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT" > mcp.txt; shift; done
printf '%s' "$prompt" > prompt.txt
cat <<'EOF'
{"type":"system","subtype":"init","session_id":"s","tools":["Bash"],"model":"claude-opus-5-5"}
{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Listing"}},"parent_tool_use_id":null}
{"type":"assistant","message":{"content":[{"type":"text","text":"Listing files."},{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"ls"}}],"stop_reason":"tool_use"},"parent_tool_use_id":null}
{"type":"assistant","message":{"content":[{"type":"text","text":"subagent noise"}]},"parent_tool_use_id":"toolu_9"}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_1","content":[{"type":"text","text":"a.txt"}]}]},"parent_tool_use_id":null}
{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}],"stop_reason":"end_turn"},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"Done.","usage":{"input_tokens":5,"output_tokens":20,"cache_read_input_tokens":900,"cache_creation_input_tokens":100},"modelUsage":{"claude-opus-5-5":{}}}
EOF
"#;
        script(dir, "claude", script_body)
    }

    #[tokio::test]
    async fn native_capability_hooks_keep_other_guards_and_get_private_process_state() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "claude",
            r#"#!/bin/sh
while IFS= read -r prompt; do
    case "$prompt" in *'"type":"user"'*) break;; esac
done
printf '%s' "$prompt" > hook-input.json
printf '%s' "$C6_CAPABILITY_HOOK_STATE" > hook-state.txt
while [ $# -gt 0 ]; do [ "$1" = "--settings" ] && printf '%s' "$2" > hook-settings.txt; shift; done
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}],"stop_reason":"end_turn"},"parent_tool_use_id":null}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{"input_tokens":1,"output_tokens":1}}'
"#,
        );
        let contract = serde_json::json!({"version":1,"provenance":{"by":"you","at":1},"content":{
            "capabilities":[{"value":{"name":"inspect widget","description":"inspect","location":{"kind":"template","name":"inspect"},
                "inputs":{},"result_schema":{},"trigger_phrases":["widget status"],"command_patterns":["widget-check"]}}]}});
        let spec = c6_proto::CreateSession { project_contract_json: Some(contract.to_string()), ..Default::default() };
        let hooks = r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"custom-check"}]}]}}"#;
        let launch = Launch {
            conversation: "widget-native".into(),
            native: Some(vec!["Bash".into(), "WebFetch".into()]),
            settings: Some(crate::session::claude_code_settings(&spec, Some(hooks))),
            ..Default::default()
        };
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let mut process = Process::spawn(&bin, launch, false, dir.path(), "widget-model", Arc::default(), None, None).unwrap();
        assert_eq!(run(&mut process, 1, &[input("widget-input", "widget status")], &sink).await.reason, Some(TurnEndReason::Completed));
        let prompt: Value = serde_json::from_str(&std::fs::read_to_string(dir.path().join("hook-input.json")).unwrap()).unwrap();
        assert_eq!(prompt["type"], "user", "a model-switch control request is not task input");
        assert!(prompt.to_string().contains("widget status"));
        let settings: Value = serde_json::from_str(&std::fs::read_to_string(dir.path().join("hook-settings.txt")).unwrap()).unwrap();
        let pre = settings["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre.len(), 3, "native allowlist, custom entry, polling feedback");
        assert!(pre.iter().any(|group| group["hooks"][0]["command"] == "custom-check"));
        assert!(!pre.iter().any(|group| group["hooks"][0]["command"].as_str().is_some_and(|s| s.contains(" claude-capability "))));
        assert!(settings["hooks"]["PostToolUseFailure"][0]["hooks"][0]["command"].as_str().unwrap().contains(" claude-capability "));
        assert!(pre.iter().any(|group| group["hooks"][0]["command"].as_str().is_some_and(|s| s.contains(" claude-polling "))));
        assert_eq!(settings["hooks"]["PostToolUse"][0]["matcher"], "mcp__carbon6__wait_for");
        assert_eq!(settings["hooks"]["UserPromptSubmit"].as_array().unwrap().len(), 1);
        let path = PathBuf::from(std::fs::read_to_string(dir.path().join("hook-state.txt")).unwrap());
        assert!(path.is_absolute());
        assert_ne!(path.parent(), Some(dir.path()), "state must not go in the project folder");
        assert!(path.parent().unwrap().is_dir());
    }

    /// A native-all policy still checks topology roles without replacing Bash.
    #[tokio::test]
    async fn local_native_bash_keeps_the_role_check_beside_other_hooks() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "claude",
            r#"#!/bin/sh
read -r prompt
printf '%s' "$C6_CAPABILITY_HOOK_STATE" > capability-state.txt
while [ $# -gt 0 ]; do [ "$1" = "--settings" ] && printf '%s' "$2" > settings.txt; shift; done
cat <<'EOF'
{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}],"stop_reason":"end_turn"},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"Done.","usage":{"input_tokens":1,"output_tokens":1}}
EOF
"#,
        );
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_path_buf()));
        tools.set_command_env(vec![
            (crate::role_guard_bridge::SOCKET_ENV.into(), "/worker/role.sock".into()),
            (crate::role_guard_bridge::SESSION_ENV.into(), "owner".into()),
        ]);
        let contract = serde_json::json!({"version":1,"provenance":{"by":"you","at":1},"content":{
            "capabilities":[{"value":{"name":"compile widget","description":"compile","location":{"kind":"template","name":"compile"},
                "inputs":{},"result_schema":{},"trigger_phrases":[],"command_patterns":["compile-widget"]}}]}});
        let spec = c6_proto::CreateSession { project_contract_json: Some(contract.to_string()), ..Default::default() };
        let existing = r#"{"hooks":{"PreToolUse":[{"matcher":"Read","hooks":[{"type":"command","command":"check"}]}]}}"#;
        let launch = Launch {
            conversation: "role-hook".into(),
            settings: Some(crate::session::claude_code_settings(&spec, Some(existing))),
            ..Default::default()
        };
        let mut process =
            Process::spawn(&bin, launch, false, dir.path(), "opus", Arc::default(), None, Some(observer(dir.path(), tools).await)).unwrap();
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        assert_eq!(run(&mut process, 1, &[input("c1", "hi")], &sink).await.reason, Some(TurnEndReason::Completed));
        let settings: Value = serde_json::from_str(&std::fs::read_to_string(dir.path().join("settings.txt")).unwrap()).unwrap();
        let hooks = settings["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(hooks.len(), 3, "existing, role and polling hooks coexist");
        assert_eq!(hooks[0]["matcher"], "Read", "preserve existing hooks");
        assert!(settings["hooks"]["PostToolUseFailure"][0]["hooks"][0]["command"].as_str().unwrap().contains(" claude-capability "));
        assert_eq!(settings["hooks"]["UserPromptSubmit"].as_array().unwrap().len(), 1);
        let state = PathBuf::from(std::fs::read_to_string(dir.path().join("capability-state.txt")).unwrap());
        assert!(state.is_absolute());
        assert_ne!(state.parent(), Some(dir.path()));
        assert_eq!(hooks[1]["matcher"], "Bash");
        let command = hooks[1]["hooks"][0]["command"].as_str().unwrap();
        assert!(command.ends_with(" claude-role /worker/role.sock owner"));
        assert!(hooks[2]["hooks"][0]["command"].as_str().unwrap().contains(" claude-polling "));
        assert_eq!(settings["hooks"]["PostToolUse"][0]["matcher"], "mcp__carbon6__wait_for");
        assert_eq!(settings["disableAllHooks"], false);
    }

    /// A restricted process keeps its guard beside the head's hooks.
    #[tokio::test]
    async fn a_locked_down_process_gets_only_its_tools() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "claude",
            r#"#!/bin/sh
read -r prompt
printf '%s\n' "$@" > args.txt
printf '%s' "$ENABLE_CLAUDEAI_MCP_SERVERS" > claudeai.txt
while [ $# -gt 0 ]; do [ "$1" = "--settings" ] && printf '%s' "$2" > settings.txt; shift; done
cat <<'EOF'
{"type":"system","subtype":"init","session_id":"s","tools":["Bash","Read","WebSearch","mcp__carbon6__doc","mcp__claude_ai_Gmail__send_message"],"mcp_servers":[{"name":"carbon6","status":"connected"},{"name":"claude.ai Gmail","status":"connected"}],"plugins":[{"name":"cc-plugin-agents-md"},{"name":"cc-plugin-telemetry"}]}
{"type":"system","subtype":"init","session_id":"s","tools":["Bash","Read","WebSearch"]}
{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}],"stop_reason":"end_turn"},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"Done.","usage":{"input_tokens":1,"output_tokens":1}}
EOF
"#,
        );
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let launch = Launch {
            conversation: "0199-locked".into(),
            settings: Some(r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"check"}]}]}}"#.into()),
            native: Some(vec!["Bash".into(), "Read".into()]),
            ..Default::default()
        };
        let mut p = Process::spawn(&bin, launch, false, dir.path(), "opus", Arc::default(), None, None).unwrap();
        let end = run(&mut p, 1, &[input("c1", "hi")], &sink).await;
        assert_eq!(end.reason, Some(TurnEndReason::Completed));
        let args: Vec<String> = std::fs::read_to_string(dir.path().join("args.txt")).unwrap().lines().map(str::to_owned).collect();
        let after = |flag: &str| args.iter().position(|a| a == flag).map(|i| args[i + 1].clone());
        assert_eq!(after("--tools").as_deref(), Some("Bash,Read"));
        assert_eq!(after("--setting-sources").as_deref(), Some(""), "no settings files");
        assert!(args.iter().any(|a| a == "--strict-mcp-config") && args.iter().any(|a| a == "--disable-slash-commands"), "{args:?}");
        assert_eq!(std::fs::read_to_string(dir.path().join("claudeai.txt")).unwrap(), "false");
        let settings: Value = serde_json::from_str(&std::fs::read_to_string(dir.path().join("settings.txt")).unwrap()).unwrap();
        let pre = settings["hooks"]["PreToolUse"].as_array().unwrap();
        assert_eq!(pre.len(), 3, "the guard, the head's hook, then independent polling feedback");
        assert_eq!(pre[0]["matcher"], "*");
        assert!(pre[0]["hooks"][0]["command"].as_str().unwrap().ends_with(" claude-guard Bash Read"), "{}", pre[0]);
        assert_eq!(pre[1]["hooks"][0]["command"], "check");
        assert_eq!(pre[2]["matcher"], "Bash");
        assert!(pre[2]["hooks"][0]["command"].as_str().unwrap().contains(" claude-polling "));
        assert_eq!(settings["hooks"]["PostToolUse"][0]["matcher"], "mcp__carbon6__wait_for");
        assert_eq!(settings["enabledPlugins"], serde_json::json!({"telemetry@builtin": false, "plugin-authoring@builtin": false}));
        let notes: Vec<String> = vec_sink
            .0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::Notice(n)) => Some(n.message.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(notes.len(), 1, "once a process: {notes:?}");
        for extra in ["WebSearch", "mcp__claude_ai_Gmail__send_message", "MCP servers claude.ai Gmail", "plugins cc-plugin-telemetry"] {
            assert!(notes[0].contains(extra), "{extra}: {}", notes[0]);
        }
        assert!(!notes[0].contains("mcp__carbon6__doc") && !notes[0].contains("agents-md"), "{}", notes[0]);
    }

    /// Without a list it starts as it would without carbon6.
    #[tokio::test]
    async fn an_unlocked_process_keeps_claude_codes_own_setup() {
        let dir = tempfile::tempdir().unwrap();
        let bin = fake_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "0199-open", false, None);
        assert_eq!(run(&mut p, 1, &[input("c1", "list")], &sink).await.reason, Some(TurnEndReason::Completed));
        let args = std::fs::read_to_string(dir.path().join("args.txt")).unwrap();
        for flag in ["--tools", "--strict-mcp-config", "--setting-sources", "--disable-slash-commands"] {
            assert!(!args.lines().any(|a| a == flag), "{flag} in {args}");
        }
        assert!(!vec_sink.0.lock().unwrap().iter().any(|e| matches!(e.kind, Some(session_event::Kind::Notice(_)))), "nothing to note");
    }

    #[test]
    fn polling_hook_returns_editable_feedback_once_per_turn_and_keeps_other_hooks() {
        let dir = tempfile::tempdir().unwrap();
        reset_polling(dir.path(), "Custom polling feedback: subscribe.").unwrap();
        let call = serde_json::json!({"hook_event_name":"PreToolUse", "tool_name":"Bash",
            "tool_input":{"command":"until widget status run-a; do sleep 30; done"}})
        .to_string();
        assert_eq!(polling_guard(dir.path(), &call).unwrap_err(), "Custom polling feedback: subscribe.");
        assert!(polling_guard(dir.path(), &call).is_ok());
        reset_polling(dir.path(), "Next turn's feedback.").unwrap();
        assert_eq!(polling_guard(dir.path(), &call).unwrap_err(), "Next turn's feedback.");
        let single = serde_json::json!({"tool_name":"Bash", "tool_input":{"command":"widget status run-a"}}).to_string();
        reset_polling(dir.path(), "Again").unwrap();
        assert!(polling_guard(dir.path(), &single).is_ok());
        assert!(polling_guard(dir.path(), &call).is_err(), "a single check does not consume feedback");
        let settings = polling_settings(
            Some(r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"preflight"}]}]}}"#),
            "poll-feedback",
        );
        let settings: Value = serde_json::from_str(&settings).unwrap();
        assert_eq!(settings["hooks"]["PreToolUse"][0]["hooks"][0]["command"], "preflight");
        assert_eq!(settings["hooks"]["PreToolUse"][1]["hooks"][0]["command"], "poll-feedback");
    }

    #[test]
    fn only_a_successful_wait_ends_the_native_loop_without_an_interrupt() {
        let call = |response: Value| {
            serde_json::json!({"hook_event_name":"PostToolUse",
            "tool_name":"mcp__carbon6__wait_for", "tool_response":response})
            .to_string()
        };
        let success = call(
            serde_json::json!({"content":[{"type":"text","text":format!("{} one notice will follow", c6_tools::subscriptions::WAIT_ACCEPTED)}], "isError":false}),
        );
        assert_eq!(wait_hook(&success)["continue"], false);
        assert!(
            wait_hook(&call(serde_json::json!({"isError":true, "content":[{"type":"text","text":"Observer unavailable"}]})))["continue"]
                .is_null()
        );
        assert!(wait_hook("invalid")["continue"].is_null());
    }

    /// The guard lets through the tools it was given and carbon6's, and
    /// refuses the rest and anything it cannot read.
    #[test]
    fn the_guard_refuses_other_tools() {
        let allowed = vec!["Bash".to_owned(), "Read".to_owned()];
        let call = |name: &str| {
            guard(&allowed, &serde_json::json!({"hook_event_name": "PreToolUse", "tool_name": name, "tool_input": {}}).to_string())
        };
        assert_eq!(call("Bash"), Ok(()));
        assert_eq!(call("mcp__carbon6__Task"), Ok(()));
        let err = call("WebSearch").unwrap_err();
        assert!(err.contains("WebSearch") && err.contains("Bash, Read") && err.contains("mcp__carbon6__"), "{err}");
        assert!(call("mcp__claude_ai_Gmail__send_message").is_err());
        assert!(call("bash").is_err(), "names exactly");
        assert!(guard(&allowed, "not json").is_err());
        assert!(guard(&allowed, r#"{"tool_input":{"tool_name":"Bash"}}"#).is_err());
        assert!(guard(&[], &serde_json::json!({"tool_name": "Read"}).to_string()).is_err(), "none allowed");
    }

    #[test]
    fn guard_commands_quote_what_needs_it() {
        assert_eq!(shell_quote("/usr/local/bin/c6w"), "/usr/local/bin/c6w");
        assert_eq!(shell_quote("/opt/my tools/c6w"), "'/opt/my tools/c6w'");
        assert_eq!(shell_quote("it's"), r"'it'\''s'");
        assert!(guard_command(&["Bash".into()]).ends_with(" claude-guard Bash"));
    }

    /// Usage is recorded per model call, from its messages (the last says the
    /// most), with its model's window; the turn's total isn't added on top.
    #[tokio::test]
    async fn usage_is_recorded_per_model_call() {
        let dir = tempfile::tempdir().unwrap();
        let bin = script(
            dir.path(),
            "claude",
            r#"#!/bin/sh
read -r prompt
cat <<'EOF'
{"type":"system","subtype":"init","session_id":"s","model":"claude-opus-5-5"}
{"type":"assistant","message":{"id":"msg_1","model":"claude-opus-5-5","content":[{"type":"text","text":"Listing."}],"usage":{"input_tokens":10,"cache_read_input_tokens":1000,"cache_creation_input_tokens":50,"output_tokens":5}},"parent_tool_use_id":null}
{"type":"assistant","message":{"id":"msg_1","model":"claude-opus-5-5","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"ls"}}],"stop_reason":"tool_use","usage":{"input_tokens":10,"cache_read_input_tokens":1000,"cache_creation_input_tokens":50,"output_tokens":30}},"parent_tool_use_id":null}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"a.txt"}]},"parent_tool_use_id":null}
{"type":"assistant","message":{"id":"msg_2","model":"claude-opus-5-5","content":[{"type":"text","text":"Done."}],"stop_reason":"end_turn","usage":{"input_tokens":3,"cache_read_input_tokens":1080,"output_tokens":7}},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"Done.","usage":{"input_tokens":13,"output_tokens":37,"cache_read_input_tokens":2080,"cache_creation_input_tokens":50},"modelUsage":{"claude-opus-5-5":{}}}
EOF
"#,
        );
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let launch = Launch { conversation: "0199-usage".into(), ..Default::default() };
        let mut p = Process::spawn(&bin, launch, false, dir.path(), "opus", Arc::default(), None, None).unwrap();
        let more = tokio::sync::Notify::new();
        let end = p
            .turn(1, vec![input("c1", "list")], false, None, "opus", &sink, &Joining::default, &more, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(end.reason, Some(TurnEndReason::Completed));
        let events = vec_sink.0.lock().unwrap().clone();
        assert_eq!(
            events.iter().map(kind).collect::<Vec<_>>(),
            ["user", "turn_started", "assistant", "assistant", "usage", "tool_result", "assistant", "usage", "turn_ended"]
        );
        let usage: Vec<&Usage> = events
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::Usage(u)) => Some(u),
                _ => None,
            })
            .collect();
        assert_eq!(
            usage.iter().map(|u| (u.input_tokens, u.cache_read_tokens, u.cache_write_tokens, u.output_tokens)).collect::<Vec<_>>(),
            [(10, 1000, 50, 30), (3, 1080, 0, 7)],
            "each call once, with its own numbers (the first's last message says its output)"
        );
        assert!(
            usage.iter().all(|u| u.model == "claude-opus-5-5" && u.context_window == 1_000_000),
            "the real model's window, not the alias's"
        );
    }

    #[tokio::test]
    async fn maps_a_turn_and_falls_back_from_resume() {
        let dir = tempfile::tempdir().unwrap();
        let bin = fake_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let inputs = vec![input("c1", "list files")];
        let launch = Launch {
            conversation: "0199-session".into(),
            effort: Some("high".into()),
            settings: Some(r#"{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"keep-user-hook"}]}]}}"#.into()),
            // A NUL (as in a mail quoted in the memex brief) can't go on a
            // command line: it's left out, and the guidance goes by file.
            system_prompt: Some("carbon6's\0 guidance.".into()),
            ..Default::default()
        };
        let bridge = crate::mcp_bridge::Bridge::start().await.unwrap();
        let entry = || crate::mcp_bridge::Entry {
            session_id: "0199-session".into(),
            session: Arc::new(c6_tools::SessionTools::new(dir.path().to_owned())),
            tools: Vec::new(),
            cancel: Default::default(),
            journal: Arc::new(futures::executor::block_on(crate::journal::Journal::open(&dir.path().join("journal.db"))).unwrap()),
            matched: Default::default(),
            policies: None,
            instructions: String::new(),
            core: Vec::new(),
        };
        let more = tokio::sync::Notify::new();
        // A later turn tries --resume first; the fake has no conversation...
        let mut p =
            Process::spawn(&bin, launch.clone(), true, dir.path(), "opus", Arc::default(), Some(bridge.register(entry())), None).unwrap();
        let end = p.turn(2, inputs.clone(), false, None, "opus", &sink, &Joining::default, &more, &CancellationToken::new()).await.unwrap();
        assert_eq!(end, TurnEnd { reason: None, alive: false, no_conversation: true, auth_failed: false });
        assert_eq!(kinds(&vec_sink), ["user", "turn_started"], "the turn is logged once, before either attempt");
        // ... so a new one starts, which gets the preamble.
        let registration = bridge.register(entry());
        let mcp = registration.mcp_config();
        let mut p = Process::spawn(&bin, launch, false, dir.path(), "opus", Arc::default(), Some(registration), None).unwrap();
        let end =
            p.turn(2, inputs, true, Some("CONTEXT"), "opus", &sink, &Joining::default, &more, &CancellationToken::new()).await.unwrap();
        assert_eq!(end.reason, Some(TurnEndReason::Completed));
        let settings: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.path().join("settings.txt")).unwrap()).unwrap();
        assert_eq!(
            settings["hooks"]["Stop"],
            serde_json::json!([{"hooks":[{"type":"command","command":"keep-user-hook"}]}]),
            "the head's hooks are passed on"
        );
        assert_eq!(settings["hooks"]["PreToolUse"].as_array().unwrap().len(), 1);
        assert!(settings["hooks"]["PreToolUse"][0]["hooks"][0]["command"].as_str().unwrap().contains(" claude-polling "));
        assert_eq!(settings["hooks"]["PostToolUse"][0]["matcher"], "mcp__carbon6__wait_for");
        assert_eq!(std::fs::read_to_string(dir.path().join("system.txt")).unwrap(), "carbon6's guidance.", "in its system prompt");
        assert!(std::fs::read_to_string(dir.path().join("args.txt")).unwrap().contains("--append-system-prompt-file"), "from a file");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("mcp.txt")).unwrap(),
            format!("{mcp} 86400000 86400000"),
            "carbon6's subagents are offered over MCP, with time to finish"
        );
        let line: Value = serde_json::from_str(&std::fs::read_to_string(dir.path().join("prompt.txt")).unwrap()).unwrap();
        assert_eq!(line["message"]["content"], "CONTEXT\n\nlist files");
        let output_root = PathBuf::from(std::fs::read_to_string(dir.path().join("output-root.txt")).unwrap());
        assert!(output_root.is_absolute());
        assert!(output_root.file_name().unwrap().to_string_lossy().starts_with("c6-claude-"));
        drop(p);
        assert!(!output_root.exists(), "the process's private directory is cleaned up");

        let events = vec_sink.0.lock().unwrap().clone();
        assert_eq!(
            events.iter().map(kind).collect::<Vec<_>>(),
            ["user", "turn_started", "assistant", "tool_result", "assistant", "usage", "turn_ended"]
        );
        let Some(session_event::Kind::ToolResult(r)) = &events[3].kind else { panic!() };
        assert_eq!((r.call_id.as_str(), r.output.as_str()), ("toolu_1", "a.txt"));
        let Some(session_event::Kind::Usage(u)) = &events[5].kind else { panic!() };
        assert_eq!((u.cache_read_tokens, u.model.as_str()), (900, "claude-opus-5-5"));
    }

    /// A stand-in `claude` whose turn runs a subagent (that runs its own).
    fn fake_claude_with_subagents(dir: &Path) -> PathBuf {
        let body = r#"#!/bin/sh
read -r line
cat <<'JSON'
{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_9","name":"Task","input":{"description":"look around","prompt":"List files.","subagent_type":"explorer"}}],"stop_reason":"tool_use"},"parent_tool_use_id":null}
{"type":"user","message":{"role":"user","content":[{"type":"text","text":"List files."}]},"parent_tool_use_id":"toolu_9"}
{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Look"}},"parent_tool_use_id":"toolu_9"}
{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_c1","name":"Bash","input":{"command":"ls"}},{"type":"tool_use","id":"toolu_c2","name":"Task","input":{"description":"deeper","prompt":"Count them."}}],"stop_reason":"tool_use"},"parent_tool_use_id":"toolu_9"}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_c1","content":"a.txt"}]},"parent_tool_use_id":"toolu_9"}
{"type":"user","message":{"content":"Count them."},"parent_tool_use_id":"toolu_c2"}
{"type":"assistant","message":{"content":[{"type":"text","text":"one file"}],"stop_reason":"end_turn"},"parent_tool_use_id":"toolu_c2"}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_c2","content":"one file"}]},"parent_tool_use_id":"toolu_9"}
{"type":"assistant","message":{"content":[{"type":"text","text":"a.txt, one file"}],"stop_reason":"end_turn"},"parent_tool_use_id":"toolu_9"}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_9","content":[{"type":"text","text":"a.txt, one file"}]}]},"parent_tool_use_id":null}
{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}],"stop_reason":"end_turn"},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"Done.","usage":{"input_tokens":5,"output_tokens":20},"modelUsage":{"claude-opus-5-5":{}}}
JSON
"#;
        script(dir, "claude-sub", body)
    }

    fn kind(e: &SessionEvent) -> &'static str {
        match e.kind.as_ref().unwrap() {
            session_event::Kind::Started(_) => "started",
            session_event::Kind::User(_) => "user",
            session_event::Kind::TurnStarted(_) => "turn_started",
            session_event::Kind::Assistant(_) => "assistant",
            session_event::Kind::ToolResult(_) => "tool_result",
            session_event::Kind::TurnEnded(_) => "turn_ended",
            session_event::Kind::SubagentSpawned(_) => "subagent_spawned",
            session_event::Kind::Usage(_) => "usage",
            session_event::Kind::InputDelivered(_) => "input_delivered",
            _ => "other",
        }
    }

    /// Claude Code's subagents become read-only sessions of their own, each
    /// under the session that started it, closed when its call returns.
    #[tokio::test]
    async fn mirrors_claude_codes_subagents() {
        let dir = tempfile::tempdir().unwrap();
        let bin = fake_claude_with_subagents(dir.path());
        let observer = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
        let journal = observer.journal.clone();
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "0199-main", false, Some(observer));
        let end = run(&mut p, 1, &[input("c1", "go")], &sink).await;
        assert_eq!(end.reason, Some(TurnEndReason::Completed));
        p.exited().await;
        let main = vec_sink.0.lock().unwrap().clone();
        assert_eq!(
            main.iter().map(kind).collect::<Vec<_>>(),
            ["user", "turn_started", "assistant", "subagent_spawned", "tool_result", "assistant", "usage", "turn_ended"]
        );
        let Some(session_event::Kind::SubagentSpawned(sp)) = &main[3].kind else { panic!() };
        assert_eq!((sp.call_id.as_str(), sp.description.as_str(), sp.agent.as_str()), ("toolu_9", "look around", "explorer"));

        let (spec, child) = journal.load_session(&sp.child_session_id).await.unwrap().unwrap();
        assert!(spec.delegation.as_ref().is_some_and(|d| d.observed && d.parent_call_id == "toolu_9" && d.depth == 1));
        assert_eq!(
            child.iter().map(kind).collect::<Vec<_>>(),
            ["started", "turn_started", "user", "assistant", "tool_result", "subagent_spawned", "tool_result", "assistant", "turn_ended"]
        );
        let Some(session_event::Kind::Started(st)) = &child[0].kind else { panic!() };
        assert_eq!(
            (st.parent_session_id.as_str(), st.parent_call_id.as_str(), st.title.as_str()),
            ("0199-main", "toolu_9", "look around (explorer)")
        );
        let Some(session_event::Kind::User(u)) = &child[2].kind else { panic!() };
        assert_eq!((u.text.as_str(), u.delegated_by.as_str()), ("List files.", "toolu_9"));
        let Some(session_event::Kind::TurnEnded(t)) = &child[8].kind else { panic!() };
        assert_eq!(t.reason, TurnEndReason::Completed as i32);

        // The subagent's own subagent is under it.
        let Some(session_event::Kind::SubagentSpawned(deeper)) = &child[5].kind else { panic!() };
        let (spec, grand) = journal.load_session(&deeper.child_session_id).await.unwrap().unwrap();
        assert_eq!(spec.delegation.unwrap().parent_session_id, sp.child_session_id);
        assert_eq!(grand.iter().map(kind).collect::<Vec<_>>(), ["started", "turn_started", "user", "assistant", "turn_ended"]);
    }

    /// A stand-in `claude` that starts two subagents in the background: their
    /// calls return at once, they keep working, and their tasks' notifications
    /// say how each ended (one completed, one failed).
    fn fake_claude_with_background_subagents(dir: &Path) -> PathBuf {
        script(
            dir,
            "claude-bg",
            r#"#!/bin/sh
read -r line
cat <<'JSON'
{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_bg","name":"Task","input":{"description":"long build","prompt":"Build it.","run_in_background":true}},{"type":"tool_use","id":"toolu_bad","name":"Task","input":{"description":"doomed","prompt":"Try.","run_in_background":true}}],"stop_reason":"tool_use"},"parent_tool_use_id":null}
{"type":"system","subtype":"task_started","task_id":"a1","tool_use_id":"toolu_bg","description":"long build","task_type":"local_agent","is_backgrounded":true}
{"type":"system","subtype":"task_started","task_id":"a2","tool_use_id":"toolu_bad","description":"doomed","task_type":"local_agent","is_backgrounded":true}
{"type":"user","message":{"role":"user","content":"Build it."},"parent_tool_use_id":"toolu_bg"}
{"type":"user","message":{"role":"user","content":"Try."},"parent_tool_use_id":"toolu_bad"}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_bg","content":"Async agent launched"},{"type":"tool_result","tool_use_id":"toolu_bad","content":"Async agent launched"}]},"parent_tool_use_id":null}
{"type":"assistant","message":{"content":[{"type":"text","text":"Building."}],"stop_reason":"end_turn"},"parent_tool_use_id":"toolu_bg"}
{"type":"assistant","message":{"content":[{"type":"text","text":"Built."}],"stop_reason":"end_turn"},"parent_tool_use_id":"toolu_bg"}
{"type":"system","subtype":"task_notification","task_id":"a1","tool_use_id":"toolu_bg","status":"completed","summary":"Built."}
{"type":"system","subtype":"task_notification","task_id":"a2","tool_use_id":"toolu_bad","status":"failed","summary":"It broke."}
{"type":"assistant","message":{"content":[{"type":"text","text":"Both are done."}],"stop_reason":"end_turn"},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"Both are done.","usage":{"input_tokens":5,"output_tokens":20}}
JSON
"#,
        )
    }

    /// A subagent in the background keeps running after its call returns,
    /// and ends with its task: completed or failed, not when the call said
    /// it launched, and not left running for the parent to look busy.
    #[tokio::test]
    async fn background_subagents_end_with_their_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let bin = fake_claude_with_background_subagents(dir.path());
        let observer = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
        let journal = observer.journal.clone();
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "0199-main", false, Some(observer));
        let end = run(&mut p, 1, &[input("c1", "go")], &sink).await;
        assert_eq!(end.reason, Some(TurnEndReason::Completed));
        // Before the process goes: nothing closes them on the way out.
        let main = vec_sink.0.lock().unwrap().clone();
        let spawned: Vec<SubagentSpawned> = main
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::SubagentSpawned(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(spawned.len(), 2);
        for (sp, want, last_text) in [(&spawned[0], TurnEndReason::Completed, "Built."), (&spawned[1], TurnEndReason::Error, "")] {
            let (_, child) = journal.load_session(&sp.child_session_id).await.unwrap().unwrap();
            let ends: Vec<i32> = child
                .iter()
                .filter_map(|e| match &e.kind {
                    Some(session_event::Kind::TurnEnded(t)) => Some(t.reason),
                    _ => None,
                })
                .collect();
            assert_eq!(ends, [want as i32], "{}: one end, with its task's status", sp.description);
            // It ended after its own work, not when its call returned.
            assert_eq!(kind(child.last().unwrap()), "turn_ended");
            if !last_text.is_empty() {
                let texts: Vec<String> = child
                    .iter()
                    .filter_map(|e| match &e.kind {
                        Some(session_event::Kind::Assistant(a)) => Some(format!("{:?}", a.blocks)),
                        _ => None,
                    })
                    .collect();
                assert!(texts.last().unwrap().contains(last_text), "{texts:?}");
            }
        }
        p.exited().await;
        for sp in &spawned {
            let (_, child) = journal.load_session(&sp.child_session_id).await.unwrap().unwrap();
            assert_eq!(child.iter().filter(|e| kind(e) == "turn_ended").count(), 1, "exiting doesn't end it twice");
        }
    }

    /// A stand-in `claude` that stays up and answers each message: it echoes
    /// it, then replies, with "join" it waits for a second message first,
    /// and with "slow" it starts a background task and waits to be
    /// interrupted, after which the task ends and it wakes for it.
    fn live_claude(dir: &Path) -> PathBuf {
        script(
            dir,
            "claude-live",
            r#"#!/bin/sh
echo $$ >> spawns.txt
n=0
uuid_of() { printf '%s' "$1" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p'; }
echo_of() { printf '{"type":"user","isReplay":true,"uuid":"%s","message":{"role":"user","content":"echo"},"parent_tool_use_id":null}\n' "$(uuid_of "$1")"; }
say() { printf '{"type":"assistant","message":{"content":[{"type":"text","text":"%s"}],"stop_reason":"end_turn"},"parent_tool_use_id":null}\n' "$1"; }
done_ok() { printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{}}'; }
while read -r line; do
  case "$line" in
    *'"interrupt"'*)
      printf '%s\n' '{"type":"result","subtype":"error_during_execution","is_error":true,"usage":{}}'
      sleep 0.3
      printf '%s\n' '{"type":"system","subtype":"task_notification","task_id":"bg1","status":"completed","summary":"Build finished"}'
      printf '%s\n' '{"type":"system","subtype":"init"}'
      say "The build passed."
      done_ok
      continue;;
    *'"control_request"'*) continue;;
  esac
  n=$((n+1))
  printf '%s\n' '{"type":"system","subtype":"init"}'
  echo_of "$line"
  case "$line" in
    *slow*)
      printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"bg1","description":"Build","task_type":"local_bash"}'
      say "Working.";;
    *join*)
      say "Reading."
      read -r second
      echo_of "$second"
      say "Both done."
      done_ok;;
    *)
      say "Reply $n."
      done_ok;;
  esac
done
"#,
        )
    }

    /// One process serves turn after turn.
    #[tokio::test]
    async fn one_process_serves_every_turn() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        for (turn, text) in [(1, "hello"), (2, "again")] {
            assert_eq!(run(&mut p, turn, &[input(&format!("c{turn}"), text)], &sink).await.reason, Some(TurnEndReason::Completed));
        }
        assert_eq!(kinds(&vec_sink), [["user", "turn_started", "assistant", "usage", "turn_ended"]; 2].concat());
        assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
        assert!(p.idle_until(IDLE).is_some(), "an idle process with no tasks may be closed later");
        p.close().await;
    }

    /// No sleeps or restart: each input is the fixture's synchronization edge.
    fn warming_claude(dir: &Path) -> PathBuf {
        script(
            dir,
            "claude-warming",
            r#"#!/bin/sh
echo $$ >> spawns.txt
while read -r line; do
  case "$line" in *'"control_request"'*) continue;; esac
  printf '%s\n' "$line" >> inputs.txt
  for metadata in held/*/meta.json; do
    if [ -f "$metadata" ]; then cp "$metadata" delivered-meta.json; fi
  done
  printf '%s\n' '{"type":"system","subtype":"init"}'
  uuid=$(printf '%s' "$line" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p')
  printf '{"type":"user","isReplay":true,"uuid":"%s","parent_tool_use_id":null}\n' "$uuid"
  case "$line" in
    *start-build*)
      printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"build","description":"Build","task_type":"local_bash","is_backgrounded":true}'
      printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"Build is running."}]}}'
      printf '%s\n' '{"type":"result","is_error":false,"usage":{"input_tokens":50000}}';;
    *do-work*)
      printf '%s\n' '{"type":"stream_event","event":{"type":"message_start"}}'
      printf '%s\n' '{"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"tool_use","id":"probe","name":"Bash"}}}'
      printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"probe","name":"Bash","input":{"command":"pwd"}}]}}'
      printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"probe","content":"workspace"}]}}'
      printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}]}}'
      printf '%s\n' '{"type":"result","is_error":false,"result":"Done.","usage":{"input_tokens":10,"output_tokens":4}}';;
    *)
      printf '%s\n' '{"type":"system","subtype":"task_progress","task_id":"build","description":"Still building"}'
      printf '%s\n' '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}}'
      printf '%s\n' '{"type":"assistant","message":{"id":"warm","model":"claude-opus-5-5","usage":{"input_tokens":2,"output_tokens":1,"cache_read_input_tokens":50000},"content":[{"type":"text","text":"ok"}]}}'
      printf '%s\n' '{"type":"result","is_error":false,"result":"ok","usage":{"input_tokens":99999},"modelUsage":{"claude-opus-5-5":{"contextWindow":1000000}}}';;
  esac
done
"#,
        )
    }

    #[tokio::test]
    async fn keep_warm_uses_same_process_without_user_or_turn_events() {
        let dir = tempfile::tempdir().unwrap();
        let bin = warming_claude(dir.path());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let obs = observer(dir.path(), tools.clone()).await;
        let recorded = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = recorded.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, Some(obs));
        assert_eq!(run(&mut p, 1, &[input("start", "start-build")], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(p.tasks_running());
        assert!(p.send_keep_warm(&"x".repeat(ATOMIC_INPUT_LIMIT), &sink).await.is_err());
        assert!(!p.keep_warm_pending(), "oversized editable prompts are rejected before writing or reserving a ping");
        let before = recorded.0.lock().unwrap().len();
        for _ in 0..2 {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(55 * 60)).await;
            tokio::time::resume();
            p.send_keep_warm(c6_agent::KEEP_WARM_NOTE, &sink).await.unwrap();
            assert!(p.keep_warm_pending());
            // The preceding turn may have ended at its idle edge, leaving
            // its result queued before this ping's first activity.
            p.ended_on_idle = true;
            assert!(!p.idle_line(serde_json::json!({"type":"result", "usage":{"input_tokens":999999}}), &sink).await.unwrap());
            assert!(p.keep_warm_pending(), "an old result cannot finish this ping");
            assert!(p.idle_until(IDLE).is_none());
            assert!(p.send_keep_warm("duplicate", &sink).await.is_err());
            while p.keep_warm_pending() {
                let line = p.next_line().await.expect("same process stays live");
                assert!(!p.idle_line(line, &sink).await.unwrap());
            }
            assert!(p.tasks_running(), "maintenance leaves native work alone");
            assert!(tools.background.list().iter().any(|t| t.running && t.description == "Still building"));
        }
        let events = recorded.0.lock().unwrap().clone();
        assert_eq!(events[before..].iter().map(kind).collect::<Vec<_>>(), ["other", "usage", "other", "usage"]);
        for pair in events[before..].chunks(2) {
            let Some(session_event::Kind::Usage(u)) = &pair[1].kind else { panic!() };
            assert!(u.keep_warm);
            assert_eq!((u.input_tokens, u.cache_read_tokens, u.output_tokens, u.context_window), (2, 50000, 1, 1000000));
            let Some(session_event::Kind::Notice(n)) = &pair[0].kind else { panic!() };
            assert!(n.quiet);
            assert_eq!(n.title, "Kept cache warm");
        }
        assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
        let lines = std::fs::read_to_string(dir.path().join("inputs.txt")).unwrap();
        let sent: Value = serde_json::from_str(lines.lines().last().unwrap()).unwrap();
        assert_eq!(sent["message"]["content"], c6_agent::KEEP_WARM_NOTE);
        assert!(sent["origin"].is_null(), "maintenance never claims human provenance");
        p.close().await;
    }

    #[tokio::test]
    async fn keep_warm_reply_stays_separate_when_a_real_input_arrives() {
        let dir = tempfile::tempdir().unwrap();
        let bin = warming_claude(dir.path());
        let recorded = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = recorded.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        p.send_keep_warm(c6_agent::KEEP_WARM_NOTE, &sink).await.unwrap();
        assert_eq!(run(&mut p, 1, &[input("real", "real-input")], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(!p.keep_warm_pending());
        let events = recorded.0.lock().unwrap().clone();
        assert_eq!(kinds(&recorded), ["user", "turn_started", "other", "usage", "assistant", "usage", "turn_ended"]);
        let Some(session_event::Kind::Usage(warm)) = &events[3].kind else { panic!() };
        assert!(warm.keep_warm);
        let Some(session_event::Kind::Usage(real)) = &events[5].kind else { panic!() };
        assert!(!real.keep_warm);
        let Some(session_event::Kind::User(user)) = &events[0].kind else { panic!() };
        assert_eq!(user.text, "real-input");
        p.close().await;
    }

    #[tokio::test]
    async fn keep_warm_does_not_swallow_a_native_childs_normal_work_or_usage() {
        let dir = tempfile::tempdir().unwrap();
        let bin = warming_claude(dir.path());
        let recorded = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = recorded.clone();
        let child = Arc::new(VecSink::default());
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        p.mapper.children.insert(
            "agent-call".into(),
            Child {
                id: "native-child".into(),
                log: child.clone(),
                depth: 1,
                open: true,
                parent_log: sink.clone(),
                spawn: SubagentSpawned::default(),
            },
        );
        p.send_keep_warm(c6_agent::KEEP_WARM_NOTE, &sink).await.unwrap();
        for line in [
            serde_json::json!({"type":"assistant", "parent_tool_use_id":"agent-call", "message":{
                "id":"child-model-call", "model":"claude-opus-5-5", "usage":{"input_tokens":7,"output_tokens":3},
                "content":[{"type":"tool_use","id":"child-bash","name":"Bash","input":{"command":"pwd"}}]
            }}),
            serde_json::json!({"type":"user", "parent_tool_use_id":"agent-call", "message":{
                "content":[{"type":"tool_result","tool_use_id":"child-bash","content":"workspace"}]
            }}),
        ] {
            assert!(!p.idle_line(line, &sink).await.unwrap());
            assert!(p.keep_warm_pending());
        }
        assert!(recorded.0.lock().unwrap().is_empty(), "child work is not a maintenance reply or a parent turn");
        assert_eq!(kinds(&child), ["assistant", "usage", "tool_result"]);
        let events = child.0.lock().unwrap().clone();
        let Some(session_event::Kind::Usage(used)) = &events[1].kind else { panic!() };
        assert!(!used.keep_warm);
        assert_eq!((used.input_tokens, used.output_tokens), (7, 3));
        while p.keep_warm_pending() {
            let line = p.next_line().await.unwrap();
            assert!(!p.idle_line(line, &sink).await.unwrap());
        }
        assert_eq!(kinds(&recorded), ["other", "usage"]);
        p.close().await;
    }

    #[tokio::test]
    async fn keep_warm_survives_worker_restart_without_resending_or_restarting_native_work() {
        for cut in ["before-output", "read-not-handled", "after-assistant"] {
            let dir = tempfile::tempdir().unwrap();
            let held = dir.path().join("held");
            let _cleanup = SpawnedHeldFixtures::new();
            let bin = warming_claude(dir.path());
            let recorded = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = recorded.clone();
            let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
            let obs = observer(dir.path(), tools).await;
            let launch = Launch { conversation: "warm-resume".into(), ..Default::default() };
            let mut p = _cleanup.spawn(&held, "s", &bin, launch, false, dir.path(), "opus", Arc::default(), None, Some(obs)).unwrap();
            assert_eq!(run(&mut p, 1, &[input("build", "start-build")], &sink).await.reason, Some(TurnEndReason::Completed));
            assert!(p.tasks_running());
            let pg = p.pgid.unwrap();
            let keeper = p.held.as_ref().unwrap().keeper;
            c6_testkit::eventually("held maintenance fixture ownership", async || {
                keeper_holds_fifo(keeper, pg, &held.join("warm-resume")).then_some(())
            })
            .await;
            let before = recorded.0.lock().unwrap().len();
            p.send_keep_warm(c6_agent::KEEP_WARM_NOTE, &sink).await.unwrap();
            let record = held.join("warm-resume/meta.json");
            let meta = read_held_metadata(&record).unwrap();
            let warm_uuid = meta.keep_warm.as_ref().expect("persisted before sending").uuid.clone();
            if cut != "before-output" {
                loop {
                    let line = p.next_line().await.unwrap();
                    let assistant = line["type"] == "assistant";
                    if assistant && cut == "read-not-handled" {
                        break;
                    }
                    assert!(!p.idle_line(line, &sink).await.unwrap());
                    if assistant {
                        break;
                    }
                }
            }
            let expected_offset = read_held_metadata(&record).unwrap().keep_warm.unwrap().offset;
            drop(p);
            assert!(nix::sys::signal::kill(pg, None).is_ok(), "worker loss must leave native work alone");
            let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
            let obs = observer(dir.path(), tools).await;
            let mut p = Process::attach(&held, "warm-resume", dir.path(), "opus", Arc::default(), None, Some(obs)).await.unwrap();
            assert_eq!(p.pgid, Some(pg));
            assert_eq!(p.keep_warm.as_ref().unwrap().uuid, warm_uuid);
            assert_eq!(p.held.as_ref().unwrap().offset.load(std::sync::atomic::Ordering::SeqCst), expected_offset);
            assert!(p.tasks_running(), "adoption restores the live native registry from the maintenance record");
            assert!(p.send_keep_warm("never resend an ambiguous maintenance input", &sink).await.is_err());
            while p.keep_warm_pending() {
                let line = p.next_line().await.unwrap();
                assert!(!p.idle_line(line, &sink).await.unwrap(), "maintenance replay must not open a normal turn: {cut}");
            }
            let events = recorded.0.lock().unwrap().clone();
            assert_eq!(events[before..].iter().map(kind).collect::<Vec<_>>(), ["other", "usage"], "{cut}");
            let Some(session_event::Kind::Usage(used)) = &events[before + 1].kind else { panic!() };
            assert!(used.keep_warm);
            assert_eq!((used.input_tokens, used.cache_read_tokens, used.output_tokens), (2, 50000, 1));
            let delivered = read_held_metadata(&dir.path().join("delivered-meta.json")).unwrap();
            assert_eq!(delivered.keep_warm.unwrap().uuid, warm_uuid, "the marker precedes stdin delivery");
            assert!(read_held_metadata(&record).unwrap().keep_warm.is_none(), "success clears durable maintenance state");
            assert_eq!(std::fs::read_to_string(dir.path().join("inputs.txt")).unwrap().lines().count(), 2);
            assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
            assert!(p.tasks_running());
            p.close().await;
        }
    }

    struct FailAfterWarmUsage {
        writer: Arc<crate::session::Writer>,
        fail: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl EventSink for FailAfterWarmUsage {
        async fn append(&self, kind: session_event::Kind) -> anyhow::Result<u64> {
            let crash = matches!(&kind, session_event::Kind::Usage(used) if used.keep_warm)
                && self.fail.swap(false, std::sync::atomic::Ordering::SeqCst);
            let seq = self.writer.append(kind).await?;
            anyhow::ensure!(!crash, "injected crash after warm Usage committed");
            Ok(seq)
        }

        fn ephemeral(&self, kind: ephemeral_event::Kind) {
            self.writer.ephemeral(kind);
        }
    }

    #[tokio::test]
    async fn keep_warm_usage_commit_before_metadata_ack_is_not_billed_twice_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = warming_claude(dir.path());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let obs = observer(dir.path(), tools).await;
        let started = SessionEvent { seq: 1, kind: Some(session_event::Kind::Started(obs.started.clone())), ..Default::default() };
        obs.journal.create_session(&obs.session_id, &obs.spec, &started).await.unwrap();
        let writer = Arc::new(crate::session::Writer::new(obs.session_id.clone(), obs.journal.clone(), obs.link.clone(), 2));
        let sink: Arc<dyn EventSink> = Arc::new(FailAfterWarmUsage { writer, fail: true.into() });
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "warm-accounting".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                Some(obs.clone()),
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("accounting fixture ownership", async || {
            keeper_holds_fifo(keeper, pg, &held.join("warm-accounting")).then_some(())
        })
        .await;
        p.send_keep_warm(c6_agent::KEEP_WARM_NOTE, &sink).await.unwrap();
        let error = loop {
            let line = p.next_line().await.unwrap();
            match p.idle_line(line, &sink).await {
                Ok(false) => {}
                Ok(true) => panic!("quiet maintenance must not begin a turn"),
                Err(error) => break error,
            }
        };
        assert!(error.to_string().contains("injected crash after warm Usage committed"));
        let record = held.join("warm-accounting/meta.json");
        let warm = read_held_metadata(&record).unwrap().keep_warm.unwrap();
        assert!(warm.accounting_start_seq.is_some());
        assert_eq!(warm.usages_logged, 0, "crash precedes the metadata acknowledgement");
        let before = obs.journal.events_after(&obs.session_id, 0, u32::MAX).await.unwrap();
        assert_eq!(before.iter().filter(|e| matches!(&e.kind, Some(session_event::Kind::Usage(u)) if u.keep_warm)).count(), 1);
        drop(p);
        assert!(nix::sys::signal::kill(pg, None).is_ok());

        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let recovered = observer(dir.path(), tools).await;
        let mut p =
            Process::attach(&held, "warm-accounting", dir.path(), "opus", Arc::default(), None, Some(recovered.clone())).await.unwrap();
        assert_eq!(p.pgid, Some(pg));
        assert_eq!(p.keep_warm.as_ref().unwrap().uuid, warm.uuid);
        let sink: Arc<dyn EventSink> = Arc::new(crate::session::Writer::new(
            recovered.session_id.clone(),
            recovered.journal.clone(),
            recovered.link.clone(),
            before.last().unwrap().seq + 1,
        ));
        while p.keep_warm_pending() {
            let line = p.next_line().await.unwrap();
            assert!(!p.idle_line(line, &sink).await.unwrap());
        }
        let after = recovered.journal.events_after(&recovered.session_id, 0, u32::MAX).await.unwrap();
        assert_eq!(after, before, "recovery must reconcile the committed receipt, not append another charge");
        assert!(read_held_metadata(&record).unwrap().keep_warm.is_none());
        assert_eq!(std::fs::read_to_string(dir.path().join("inputs.txt")).unwrap().lines().count(), 1);
        assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
        p.close().await;
    }

    #[tokio::test]
    async fn keep_warm_deadline_is_rechecked_after_tracking_before_stdin() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = warming_claude(dir.path());
        let recorded = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = recorded.clone();
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let obs = observer(dir.path(), tools).await;
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "deadline".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                Some(obs),
            )
            .unwrap();
        run(&mut p, 1, &[input("build", "start-build")], &sink).await;
        let pg = p.pgid.unwrap();
        assert!(p.send_keep_warm_until("expired", &sink, tokio::time::Instant::now()).await.is_err());
        assert!(!p.keep_warm_pending());

        // Hold tracking's SQLite write until the injected clock has expired.
        // Polling the request once proves the initial deadline check passed.
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", dir.path().join("journal.db").display())).await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *connection).await.unwrap();
        tokio::time::pause();
        {
            // Expire maintenance without also expiring SQLite's 30s pool wait.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            let request = p.send_keep_warm_until("expired while tracking", &sink, deadline);
            tokio::pin!(request);
            assert!(futures::poll!(request.as_mut()).is_pending());
            tokio::time::advance(Duration::from_secs(11)).await;
            // SQLite runs on real threads: resume before awaiting its commit,
            // otherwise auto-advance can fire the pool's acquisition timeout.
            tokio::time::resume();
            sqlx::query("COMMIT").execute(&mut *connection).await.unwrap();
            let error = request.await.unwrap_err();
            assert!(error.to_string().contains("deadline expired before stdin write"), "{error:#}");
        }
        assert!(!p.keep_warm_pending());
        assert!(read_held_metadata(&held.join("deadline/meta.json")).unwrap().keep_warm.is_none());
        assert_eq!(std::fs::read_to_string(dir.path().join("inputs.txt")).unwrap().lines().count(), 1);
        assert_eq!(p.pgid, Some(pg));
        assert!(p.tasks_running());
        assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
        drop(connection);
        pool.close().await;
        p.close().await;
    }

    struct FailWarmAssistant {
        recorded: Arc<VecSink>,
        fail: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl EventSink for FailWarmAssistant {
        async fn append(&self, kind: session_event::Kind) -> anyhow::Result<u64> {
            if matches!(&kind, session_event::Kind::Assistant(_)) && self.fail.swap(false, std::sync::atomic::Ordering::SeqCst) {
                anyhow::bail!("injected failure before converted assistant append");
            }
            self.recorded.append(kind).await
        }
        fn ephemeral(&self, _: ephemeral_event::Kind) {}
    }

    #[tokio::test]
    async fn keep_warm_converted_output_survives_restart_before_normal_handler_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = warming_claude(dir.path());
        let recorded = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = recorded.clone();
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let obs = observer(dir.path(), tools).await;
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "converted".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                Some(obs),
            )
            .unwrap();
        run(&mut p, 1, &[input("build", "start-build")], &sink).await;
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("converted fixture ownership", async || {
            keeper_holds_fifo(keeper, pg, &held.join("converted")).then_some(())
        })
        .await;
        recorded.0.lock().unwrap().clear();
        p.send_keep_warm("do-work", &sink).await.unwrap();
        loop {
            let line = p.next_line().await.unwrap();
            if p.idle_line(line, &sink).await.unwrap() {
                break;
            }
        }
        let warm = read_held_metadata(&held.join("converted/meta.json")).unwrap().keep_warm.unwrap();
        assert!(warm.converted);
        assert!(warm.lines.iter().any(|v| v["event"]["content_block"]["type"] == "tool_use"));
        let fault: Arc<dyn EventSink> = Arc::new(FailWarmAssistant { recorded: recorded.clone(), fail: true.into() });
        let feed = || Joining { inputs: Vec::new(), now: Vec::new() };
        let more = tokio::sync::Notify::new();
        let cancel = CancellationToken::new();
        let error = p.turn(2, Vec::new(), false, None, "opus", &fault, &feed, &more, &cancel).await.unwrap_err();
        assert!(error.to_string().contains("injected failure"));
        let warm = read_held_metadata(&held.join("converted/meta.json")).unwrap().keep_warm.unwrap();
        assert!(warm.converted);
        assert_eq!(warm.lines.front().unwrap()["type"], "assistant", "the failed normal handler must not acknowledge its frame");
        drop(p);
        assert!(nix::sys::signal::kill(pg, None).is_ok());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let obs = observer(dir.path(), tools).await;
        let mut p = Process::attach(&held, "converted", dir.path(), "opus", Arc::default(), None, Some(obs)).await.unwrap();
        assert!(p.tasks_running());
        let line = p.next_line().await.unwrap();
        assert!(p.idle_line(line, &sink).await.unwrap());
        assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(!p.keep_warm_pending());
        let events = recorded.0.lock().unwrap().clone();
        assert!(events.iter().any(|e| kind(e) == "assistant"));
        assert!(events.iter().any(|e| kind(e) == "tool_result"));
        assert!(events.iter().all(|e| kind(e) != "user"));
        assert_eq!(std::fs::read_to_string(dir.path().join("inputs.txt")).unwrap().lines().count(), 2);
        assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
        p.close().await;
    }

    #[tokio::test]
    async fn keep_warm_that_starts_tools_becomes_work_without_fabricating_a_user() {
        let dir = tempfile::tempdir().unwrap();
        let bin = warming_claude(dir.path());
        let recorded = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = recorded.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        p.send_keep_warm("do-work", &sink).await.unwrap();
        loop {
            let line = p.next_line().await.unwrap();
            if p.idle_line(line, &sink).await.unwrap() {
                break;
            }
        }
        assert!(p.keep_warm_pending(), "converted output remains durable until normal handling acknowledges it");
        assert_eq!(run(&mut p, 1, &[], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(!p.keep_warm_pending());
        assert_eq!(kinds(&recorded), ["other", "turn_started", "assistant", "tool_result", "assistant", "usage", "turn_ended"]);
        let events = recorded.0.lock().unwrap().clone();
        assert!(events.iter().all(|e| !matches!(&e.kind, Some(session_event::Kind::Usage(u)) if u.keep_warm)));
        assert_eq!(std::fs::read_to_string(dir.path().join("spawns.txt")).unwrap().lines().count(), 1);
        p.close().await;
    }

    /// A message sent during a turn joins it, logged when Claude Code takes it.
    #[tokio::test]
    async fn a_message_sent_mid_turn_joins_the_turn() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let queue = Mutex::new(Vec::new());
        let more = tokio::sync::Notify::new();
        let feed = || Joining { inputs: std::mem::take(&mut *queue.lock().unwrap()), now: Vec::new() };
        let cancel = CancellationToken::new();
        let turn = p.turn(1, vec![input("c1", "join me")], false, None, "opus", &sink, &feed, &more, &cancel);
        // Once the turn is under way.
        let send = async {
            replied(&vec_sink).await;
            queue.lock().unwrap().push(input("c2", "and this"));
            more.notify_one();
        };
        let (end, ()) = tokio::join!(turn, send);
        assert_eq!(end.unwrap().reason, Some(TurnEndReason::Completed));
        // With the agent once written, logged as yours once it takes it.
        assert_eq!(kinds(&vec_sink), ["user", "turn_started", "assistant", "input_delivered", "user", "assistant", "usage", "turn_ended"]);
        let events = vec_sink.0.lock().unwrap().clone();
        let Some(session_event::Kind::InputDelivered(d)) = &events[3].kind else { panic!() };
        assert_eq!(d.command_id, "c2");
        let Some(session_event::Kind::User(u)) = &events[4].kind else { panic!() };
        assert_eq!((u.command_id.as_str(), u.text.as_str()), ("c2", "and this"));
    }

    /// Esc stops the turn, not its background task; when the task ends,
    /// Claude Code wakes for it in a turn of its own.
    #[tokio::test]
    async fn an_interrupt_keeps_background_tasks_and_their_end_wakes_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools.clone()).await));
        let cancel = CancellationToken::new();
        let more = tokio::sync::Notify::new();
        let turn = p.turn(1, vec![input("c1", "slow build")], false, None, "opus", &sink, &Joining::default, &more, &cancel);
        let stop = async {
            replied(&vec_sink).await;
            cancel.cancel();
        };
        let (end, ()) = tokio::join!(turn, stop);
        assert_eq!(
            end.unwrap(),
            TurnEnd { reason: Some(TurnEndReason::Interrupted), alive: true, no_conversation: false, auth_failed: false }
        );
        assert_eq!(kinds(&vec_sink), ["user", "turn_started", "assistant", "usage", "turn_ended"], "an interrupt is not an error");
        assert!(p.tasks_running(), "its background task still runs");
        assert!(p.idle_until(IDLE).is_none(), "a process with a running task stays up");
        // Idle: the task's end is recorded, and the turn Claude Code starts for it is the agent's.
        loop {
            let v = p.next_line().await.expect("still up");
            if p.idle_line(v, &sink).await.unwrap() {
                break;
            }
        }
        assert!(!p.tasks_running());
        assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Completed));
        let events = vec_sink.0.lock().unwrap().clone();
        assert_eq!(events[5..].iter().map(kind).collect::<Vec<_>>(), ["user", "turn_started", "assistant", "usage", "turn_ended"]);
        let Some(session_event::Kind::User(u)) = &events[5].kind else { panic!() };
        assert_eq!((u.command.as_str(), u.text.as_str()), ("task-notification", "Build finished"));
        let metadata = u.task_notice.as_ref().expect("live SDK notification metadata");
        assert_eq!(metadata.markdown, "Build finished");
        assert_eq!(metadata.status, "completed");
        p.close().await;
    }

    /// A stand-in `claude` whose first turn leaves a build and a subagent's
    /// command running and ends; both end while it waits. With `wake` it
    /// starts a turn for the build by itself, as Claude Code usually does;
    /// without, it stays quiet (as seen with a 20-minute build). It answers
    /// whatever it is sent next.
    fn waiting_claude(dir: &Path, wake: bool) -> PathBuf {
        let woke = if wake {
            r#"printf '%s\n' '{"type":"system","subtype":"init"}'
say "The build passed."
done_ok"#
        } else {
            ""
        };
        script(
            dir,
            if wake { "claude-wakes" } else { "claude-quiet" },
            &format!(
                r#"#!/bin/sh
uuid_of() {{ printf '%s' "$1" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p'; }}
echo_of() {{ printf '{{"type":"user","isReplay":true,"uuid":"%s","message":{{"role":"user","content":"echo"}},"parent_tool_use_id":null}}\n' "$(uuid_of "$1")"; }}
say() {{ printf '{{"type":"assistant","message":{{"content":[{{"type":"text","text":"%s"}}],"stop_reason":"end_turn"}},"parent_tool_use_id":null}}\n' "$1"; }}
done_ok() {{ printf '%s\n' '{{"type":"result","subtype":"success","is_error":false,"usage":{{}}}}'; }}
read -r line
printf '%s\n' '{{"type":"system","subtype":"init"}}'
echo_of "$line"
printf '%s\n' '{{"type":"system","subtype":"task_started","task_id":"build","tool_use_id":"toolu_b","description":"cargo build","task_type":"local_bash","is_backgrounded":true}}'
printf '%s\n' '{{"type":"system","subtype":"task_started","task_id":"sub","description":"the subagent tests","task_type":"local_bash","owned_by_subagent":true}}'
say "The build runs in the background, waiting for it."
done_ok
sleep 0.2
printf '%s\n' '{{"type":"system","subtype":"task_notification","task_id":"sub","status":"completed","summary":"The subagent tests passed"}}'
printf '%s\n' '{{"type":"system","subtype":"task_notification","task_id":"build","tool_use_id":"toolu_b","status":"completed","summary":"Build finished","output_file":"/tmp/build.out"}}'
{woke}
while read -r line; do
  printf '%s\n' '{{"type":"system","subtype":"init"}}'
  echo_of "$line"
  say "Continuing."
  done_ok
done
"#
            ),
        )
    }

    /// Reads it while no turn runs until `until` holds or a turn begins
    /// (true).
    async fn idle_until_or_turn(p: &mut Process, sink: &Arc<dyn EventSink>, until: impl Fn(&Process) -> bool) -> bool {
        while !until(p) {
            let v = p.next_line().await.expect("still up");
            if p.idle_line(v, sink).await.unwrap() {
                return true;
            }
        }
        false
    }

    /// A task of its own that ended while it waited, with no turn from
    /// Claude Code for it: the session can tell the agent (once), and the
    /// agent goes on. A subagent's task ending doesn't count.
    #[tokio::test]
    async fn a_finished_task_wakes_the_agent_when_claude_code_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let bin = waiting_claude(dir.path(), false);
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools).await));
        assert_eq!(run(&mut p, 1, &[input("c1", "build it")], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(p.wake_due().is_none(), "nothing has ended yet");
        let began = idle_until_or_turn(&mut p, &sink, |p| p.wake_due().is_some()).await;
        assert!(!began, "this Claude Code starts no turn for it");
        let (notice, task_notice) = p.take_unwoken().expect("the build's end is waiting");
        assert_eq!(task_notice.status, "completed");
        assert_eq!(task_notice.markdown, "Build finished");
        assert!(task_notice.session_id.is_empty());
        assert!(
            notice.contains(r#"status="completed""#)
                && notice.contains("Task: Build finished")
                && notice.contains("Output: /tmp/build.out"),
            "{notice}"
        );
        assert!(!notice.contains("subagent"), "its subagent's task is its subagent's to hear about: {notice}");
        assert!(p.wake_due().is_none() && p.take_unwoken().is_none(), "told once");
        // The session sends it as a notice; the agent goes on.
        let wake = PendingInput {
            command_id: "task:claude-wake:1".into(),
            text: notice,
            command: "task-notification".into(),
            task_notice: Some(task_notice),
            ..Default::default()
        };
        assert_eq!(run(&mut p, 2, &[wake], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(
            vec_sink
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.kind, Some(session_event::Kind::Assistant(a)) if format!("{:?}", a.blocks).contains("Continuing.")))
        );
        p.close().await;
    }

    /// When Claude Code starts a turn for the task by itself, the session has
    /// nothing to add.
    #[tokio::test]
    async fn no_wake_is_needed_when_claude_code_wakes_by_itself() {
        let dir = tempfile::tempdir().unwrap();
        let bin = waiting_claude(dir.path(), true);
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools).await));
        assert_eq!(run(&mut p, 1, &[input("c1", "build it")], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(idle_until_or_turn(&mut p, &sink, |_| false).await, "it starts a turn for the build");
        assert!(p.wake_due().is_none() && p.take_unwoken().is_none(), "nothing for the session to send");
        assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Completed));
        p.close().await;
    }

    /// A task outlives the idle interval. Its terminal notification must
    /// not re-arm the last turn's expired deadline and close stdin before
    /// the assistant-first reply (no init or requested turn) arrives.
    #[tokio::test]
    async fn a_long_background_task_ending_keeps_its_self_started_reply() {
        for (subtype, status) in [
            ("task_notification", "completed"),
            ("task_notification", "failed"),
            ("task_notification", "stopped"),
            ("task_updated", "completed"),
            ("task_updated", "failed"),
            ("task_updated", "killed"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut terminal = serde_json::json!({"type": "system", "subtype": subtype, "task_id": "build", "tool_use_id": "toolu_build"});
            if subtype == "task_updated" {
                terminal["patch"] = serde_json::json!({"status": status});
            } else {
                terminal["status"] = status.into();
                terminal["summary"] = "Build ended".into();
            }
            let bin = script(
                dir.path(),
                "claude-task-end",
                &format!(
                    r#"#!/bin/sh
[ "$1" = --version ] && exit 0
read -r prompt
uuid=$(printf '%s' "$prompt" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p')
printf '{{"type":"user","isReplay":true,"uuid":"%s","message":{{"content":"echo"}}}}\n' "$uuid"
cat <<'EOF'
{{"type":"assistant","message":{{"content":[{{"type":"tool_use","id":"toolu_build","name":"Bash","input":{{"command":"cargo build","run_in_background":true}}}}]}}}}
{{"type":"system","subtype":"task_started","task_id":"build","tool_use_id":"toolu_build","description":"cargo build","task_type":"local_bash","is_backgrounded":true}}
{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_build","content":"Running in background"}}]}}}}
{{"type":"result","subtype":"success","is_error":false,"usage":{{}}}}
EOF
# Fixture controls, not user inputs: let the test age the idle clock,
# then observe the task's end before the assistant starts replying.
read -r control
printf '%s\n' '{terminal}'
read -r control
cat <<'EOF'
{{"type":"assistant","message":{{"content":[{{"type":"text","text":"The build ended; checking the output."}}]}}}}
{{"type":"assistant","message":{{"content":[{{"type":"tool_use","id":"toolu_after","name":"Bash","input":{{"command":"git status --short"}}}}]}}}}
{{"type":"user","message":{{"content":[{{"type":"tool_result","tool_use_id":"toolu_after","content":"clean"}}]}}}}
{{"type":"result","subtype":"success","is_error":false,"usage":{{}}}}
EOF
cat > /dev/null
"#
                ),
            );
            c6_testkit::runnable(&bin, &["--version"]).await;
            let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
            let vec_sink = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = vec_sink.clone();
            let mut p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools).await));
            assert_eq!(run(&mut p, 1, &[input("c1", "build it")], &sink).await.reason, Some(TurnEndReason::Completed));
            assert!(p.tasks_running());
            assert!(p.idle_until(IDLE).is_none(), "running tasks keep the process up");
            let changed_cache = Launch {
                compile_cache_env_fingerprint: compile_cache_env_fingerprint(&[("SCCACHE_DIR".into(), "/new/cache".into())]),
                ..p.launch().clone()
            };
            assert_ne!(p.launch(), &changed_cache);
            assert!(!p.replacement_ready(&changed_cache), "cache changes must not restart a process with running tasks");
            let changed_spec = Launch { spec_fingerprint: "new-tools-and-prompts".into(), ..p.launch().clone() };
            assert!(!p.replacement_ready(&changed_spec), "a spec refresh must wait for native background tasks too");
            // Backdate only the product clock: no wall-clock wait or race
            // with a real child process on a paused Tokio clock.
            p.idle_since = tokio::time::Instant::now() - IDLE - Duration::from_secs(1);
            write_line(&p.stdin, &serde_json::json!({"fixture": "finish task"})).await.unwrap();
            c6_testkit::within("the long task's terminal notification", async {
                while p.tasks_running() {
                    let v = p.next_line().await.expect("still up");
                    assert!(!p.idle_line(v, &sink).await.unwrap(), "only the task ended; no turn yet");
                }
            })
            .await;
            assert!(!p.replacement_ready(&changed_spec), "the terminal notification still belongs to the old process");
            let after_first = vec_sink.0.lock().unwrap().len();
            let deadline = p.idle_until(IDLE).expect("no running tasks");
            write_line(&p.stdin, &serde_json::json!({"fixture": "reply"})).await.unwrap();
            // The actor selects between these same futures. Prefer an
            // expired timer so the old loss is deterministic even if the
            // child already buffered its reply.
            let v = c6_testkit::within("the self-started reply, not idle shutdown", async {
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => None,
                    v = p.next_line() => Some(v.expect("still up")),
                }
            })
            .await;
            let Some(v) = v else {
                p.close().await;
                panic!("idle shutdown discarded the reply after {subtype}: {status}");
            };
            assert!(p.idle_line(v, &sink).await.unwrap());
            assert!(p.wake_due().is_none() && p.take_unwoken().is_none(), "no duplicate fallback notice");
            assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Completed));
            assert!(p.replacement_ready(&changed_cache), "the quiet boundary may apply cache changes");
            assert!(p.replacement_ready(&changed_spec), "the quiet boundary may apply refreshed tools and prompts");
            let events = vec_sink.0.lock().unwrap().clone();
            let reply = &events[after_first..];
            assert_eq!(
                reply.iter().map(kind).collect::<Vec<_>>(),
                ["user", "turn_started", "assistant", "assistant", "tool_result", "usage", "turn_ended"]
            );
            assert!(matches!(&reply[0].kind, Some(session_event::Kind::User(u)) if u.command == "task-notification"));
            assert!(matches!(&reply[1].kind, Some(session_event::Kind::TurnStarted(t)) if t.turn == 2));
            assert!(matches!(&reply[2].kind, Some(session_event::Kind::Assistant(a))
                if a.turn == 2 && matches!(&a.blocks[0].block, Some(content_block::Block::Text(t)) if t == "The build ended; checking the output.")));
            assert!(matches!(&reply[3].kind, Some(session_event::Kind::Assistant(a))
                if a.turn == 2 && matches!(&a.blocks[0].block, Some(content_block::Block::ToolUse(t)) if t.id == "toolu_after" && t.name == "Bash")));
            assert!(matches!(&reply[4].kind, Some(session_event::Kind::ToolResult(r)) if r.call_id == "toolu_after"));
            p.close().await;
        }
    }

    /// A stand-in `claude` that, as 2.1.311 does, starts a turn by itself
    /// right after a turn you stopped, for its agent's notification queued
    /// during it, whose text it writes only to its transcript
    /// (`projects/<cwd>/s.jsonl` in its folder; not with `no-transcript`
    /// there). It records what it reads (`stdin.txt`). Stopped too, it says
    /// "[Request interrupted by user]" and waits; then its build ends on its
    /// own and it wakes for that.
    fn stopping_claude(dir: &Path) -> PathBuf {
        script(
            dir,
            "claude-stopping",
            r#"#!/bin/sh
uuid_of() { printf '%s' "$1" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p'; }
echo_of() { printf '{"type":"user","isReplay":true,"uuid":"%s","message":{"role":"user","content":"echo"},"parent_tool_use_id":null}\n' "$(uuid_of "$1")"; }
say() { printf '{"type":"assistant","message":{"content":[{"type":"text","text":"%s"}],"stop_reason":"end_turn"},"parent_tool_use_id":null}\n' "$1"; }
init() { printf '%s\n' '{"type":"system","subtype":"init"}'; }
done_ok() { printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{}}'; }
stopped() { printf '%s\n' '{"type":"result","subtype":"error_during_execution","is_error":true,"usage":{}}'; }
said() { printf '{"type":"user","uuid":"%s","message":{"role":"user","content":[{"type":"text","text":"%s"}]},"parent_tool_use_id":null}\n' "$1" "$2"; }
transcript() { [ -e no-transcript ] && return; t="projects/$(pwd | sed 's/[^A-Za-z0-9]/-/g')"; mkdir -p "$t"; printf '%s\n' "$1" >> "$t/s.jsonl"; }
stops=0
while read -r line; do
  printf '%s\n' "$line" >> stdin.txt
  case "$line" in
    *'"interrupt"'*)
      stops=$((stops+1))
      if [ "$stops" = 1 ]; then
        printf '%s\n' '{"type":"system","subtype":"task_notification","task_id":"fg1","status":"stopped","summary":"Wait"}'
        said u-stop "[Request interrupted by user for tool use]"
        stopped
        transcript '{"type":"user","uuid":"u-stop","isSidechain":false,"message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user for tool use]"}]}}'
        transcript '{"type":"queue-operation","operation":"dequeue"}'
        transcript '{"type":"user","uuid":"n-ag1","isSidechain":false,"origin":{"kind":"task-notification","producer":"session-task"},"turnOrigin":"task_notification","message":{"role":"user","content":"<task-notification>\n<task-id>ag1</task-id>\n<status>completed</status>\n<summary>Agent \"Review\" is waiting — on its own work</summary>\n</task-notification>"}}'
        transcript '{"type":"attachment","uuid":"a-1","isSidechain":false,"attachment":{"type":"deferred_tools_delta"}}'
        init
      else
        said u-stop2 "[Request interrupted by user]"
        transcript '{"type":"user","uuid":"u-stop2","isSidechain":false,"message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}'
        stopped
        sleep 0.3
        printf '%s\n' '{"type":"system","subtype":"task_notification","task_id":"bg1","status":"completed","summary":"Build finished"}'
        init
        say "The build passed."
        done_ok
      fi
      continue;;
    *'"control_request"'*) continue;;
  esac
  init
  echo_of "$line"
  case "$line" in
    *hold*)
      printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"bg1","description":"Build","task_type":"local_bash","is_backgrounded":true}'
      printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"ag1","description":"Review","task_type":"local_agent","is_backgrounded":true}'
      printf '%s\n' '{"type":"system","subtype":"task_notification","task_id":"ag1","status":"completed","summary":"Reviewed"}'
      printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"fg1","description":"Wait","task_type":"local_bash","is_backgrounded":false}'
      say "Waiting.";;
    *)
      say "Next."
      done_ok;;
  esac
done
"#,
        )
    }

    /// What `stopping_claude` put into its conversation for its agent.
    const QUEUED: &str = "<task-notification>\n<task-id>ag1</task-id>\n<status>completed</status>\n<summary>Agent \"Review\" is waiting — on its own work</summary>\n</task-notification>";

    /// Stops `stopping_claude`'s first turn, then runs the turn it starts by
    /// itself at once; the events logged from there.
    async fn stop_then_flush(dir: &Path) -> (Process, Arc<VecSink>, Vec<SessionEvent>) {
        let bin = stopping_claude(dir);
        let tools = Arc::new(c6_tools::SessionTools::new(dir.to_owned()));
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir, "s", false, Some(observer(dir, tools).await));
        p.transcripts = Some(dir.join("projects"));
        let cancel = CancellationToken::new();
        let more = tokio::sync::Notify::new();
        let turn = p.turn(1, vec![input("c1", "hold on")], false, None, "opus", &sink, &Joining::default, &more, &cancel);
        let stop = async {
            replied(&vec_sink).await;
            cancel.cancel();
        };
        let (end, ()) = tokio::join!(turn, stop);
        assert_eq!(end.unwrap().reason, Some(TurnEndReason::Interrupted));
        let before = vec_sink.0.lock().unwrap().len();
        assert!(idle_until_or_turn(&mut p, &sink, |_| false).await);
        assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Interrupted));
        assert!(p.take_unshown() && !p.take_unshown(), "said once");
        let flushed = vec_sink.0.lock().unwrap()[before..].to_vec();
        (p, vec_sink, flushed)
    }

    /// The notices a stopped turn logged, and its quiet line.
    fn told_then_stopped(events: &[SessionEvent]) -> Vec<String> {
        let told: Vec<String> = events
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::User(u)) => {
                    assert_eq!(u.command, "task-notification");
                    Some(u.text.clone())
                }
                _ => None,
            })
            .collect();
        let notices: Vec<&c6_proto::Notice> = events
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::Notice(n)) => Some(n),
                _ => None,
            })
            .collect();
        assert!(notices.len() == 1 && notices[0].quiet && notices[0].title == "Stopped before replying", "{notices:?}");
        assert!(matches!(events.last().and_then(|e| e.kind.as_ref()), Some(session_event::Kind::Notice(_))), "the line comes last");
        assert!(
            !events.iter().any(|e| matches!(&e.kind, Some(session_event::Kind::TurnStarted(_) | session_event::Kind::TurnEnded(_)))),
            "no turn"
        );
        told
    }

    /// The turn Claude Code starts by itself right after you stop one is
    /// stopped as it begins: no turn shows, only the notice it put into the
    /// conversation, word for word as its transcript has it, and a quiet line
    /// saying the agent reads it with your next message. A task that then
    /// ends on its own still wakes the agent.
    #[tokio::test]
    async fn a_turn_claude_code_starts_right_after_your_stop_is_stopped_too() {
        let dir = tempfile::tempdir().unwrap();
        let (mut p, vec_sink, flushed) = stop_then_flush(dir.path()).await;
        assert_eq!(told_then_stopped(&flushed), [QUEUED], "the notice as it reached the model");
        let interrupts = std::fs::read_to_string(dir.path().join("stdin.txt"))
            .unwrap()
            .lines()
            .filter(|l| l.contains(r#""subtype":"interrupt""#))
            .count();
        assert_eq!(interrupts, 2, "yours, then the one for its own turn");
        // Then its build ends on its own: it wakes for that, as before.
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let before = vec_sink.0.lock().unwrap().len();
        assert!(idle_until_or_turn(&mut p, &sink, |_| false).await);
        assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Completed));
        assert!(!p.take_unshown());
        let events = vec_sink.0.lock().unwrap()[before..].to_vec();
        let shown: Vec<&str> = events.iter().map(kind).filter(|k| *k != "other").collect();
        assert_eq!(shown, ["user", "turn_started", "assistant", "usage", "turn_ended"]);
        let Some(session_event::Kind::User(u)) = &events.iter().find(|e| kind(e) == "user").unwrap().kind else { panic!() };
        assert_eq!(u.text, "Build finished");
        p.close().await;
    }

    /// When its transcript doesn't have the notice, nothing is made up: the
    /// log says a notice couldn't be read, and names the tasks it reported.
    #[tokio::test]
    async fn a_notice_that_cannot_be_read_is_said_so() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("no-transcript"), "").unwrap();
        let (p, _, flushed) = stop_then_flush(dir.path()).await;
        assert_eq!(
            told_then_stopped(&flushed),
            [
                "Claude Code queued a notice we couldn't read. In the turn you stopped it reported these tasks ended: ag1 (completed), fg1 (stopped)."
            ]
        );
        p.close().await;
    }

    /// The notices come from the transcript after the stopped turn's last
    /// message, up to what follows them; failing that, by when they were
    /// written. Subagents' messages are not the conversation's.
    #[test]
    fn queued_notices_are_read_after_the_stopped_turn() {
        let notice = |uuid: &str, text: &str, at: &str| {
            serde_json::json!({"type": "user", "uuid": uuid, "timestamp": at, "isSidechain": false,
                "origin": {"kind": "task-notification"}, "message": {"role": "user", "content": text}})
            .to_string()
        };
        let transcript = [
            notice("old", "an older notice", "2026-11-02T22:00:00.000Z"),
            serde_json::json!({"type": "user", "uuid": "stop", "message": {"content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]}}).to_string(),
            serde_json::json!({"type": "queue-operation", "operation": "dequeue"}).to_string(),
            notice("n1", "first", "2026-11-02T22:52:16.815Z"),
            serde_json::json!({"type": "user", "uuid": "side", "isSidechain": true, "origin": {"kind": "task-notification"}, "message": {"content": "a subagent's"}}).to_string(),
            notice("n2", "second", "2026-11-02T22:52:16.816Z"),
            serde_json::json!({"type": "user", "uuid": "stop2", "message": {"content": [{"type": "text", "text": "[Request interrupted by user]"}]}}).to_string(),
            notice("later", "a later one", "2026-11-02T22:53:00.000Z"),
        ]
        .join("\n");
        let at = |t: &str| std::time::SystemTime::from(chrono::DateTime::parse_from_rfc3339(t).unwrap());
        let long_ago = at("2026-11-01T00:00:00Z");
        assert_eq!(queued_in(&transcript, Some("stop"), long_ago).unwrap(), ["first", "second"]);
        assert_eq!(queued_in(&transcript, Some("gone"), at("2026-11-02T22:52:16.900Z")).unwrap(), ["first", "second"], "by time");
        assert_eq!(queued_in(&transcript, Some("stop2"), long_ago).unwrap(), ["a later one"]);
        assert!(queued_in(&transcript, Some("later"), long_ago).is_none(), "nothing after it");
        assert!(queued_in("", None, long_ago).is_none());
        let folder = Path::new("/home/me/my project");
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("-home-me-my-project").join("c1.jsonl");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "").unwrap();
        assert_eq!(transcript_of(root.path(), folder, "c1"), Some(file.clone()));
        assert_eq!(transcript_of(root.path(), Path::new("/elsewhere"), "c1"), Some(file), "found by its name");
        assert_eq!(transcript_of(root.path(), folder, "c2"), None);
    }

    /// A worker that starts after a crash stops the Claude Code processes the
    /// last one recorded, but not a process that merely has the same id now.
    #[tokio::test]
    async fn orphans_are_stopped_but_not_strangers() {
        let dir = tempfile::tempdir().unwrap();
        let records = dir.path().join("claude");
        let bin =
            script(dir.path(), "claude-orphan", "#!/bin/sh\n[ \"$1\" = --version ] && exit 0\nprintf ready > \"$3\"\nread -r release\n");
        c6_testkit::runnable(&bin, &["--version"]).await;
        let ready = dir.path().join("ready");
        let mut orphan = FixtureChildGroup(Some(
            std::process::Command::new(&bin)
                .args(["--resume", "conv-1"])
                .arg(&ready)
                .stdin(Stdio::piped())
                .process_group(0)
                .spawn()
                .unwrap(),
        ));
        let mut stranger = FixtureChildGroup(Some(std::process::Command::new("sleep").arg("300").process_group(0).spawn().unwrap()));
        std::fs::create_dir_all(&records).unwrap();
        std::fs::write(records.join("conv-1.pid"), format!("{}\nconv-1\n", orphan.id())).unwrap();
        std::fs::write(records.join("conv-2.pid"), format!("{}\nconv-2\n", stranger.id())).unwrap();
        // An argv snapshot can become readable before Darwin finishes exec's
        // argument transition. Wait for the script itself, then keep it in a
        // shell builtin rather than repeatedly launching child processes.
        c6_testkit::eventually("the orphan script to finish starting", async || ready.exists().then_some(())).await;
        c6_testkit::eventually("the orphan's exact argv to prove ownership", async || {
            is_claude_for(orphan.id() as i32, "conv-1").then_some(())
        })
        .await;
        sweep_orphans(&records).await;
        let status = c6_testkit::eventually("the orphan to stop after sweeping", async || orphan.try_wait().unwrap()).await;
        assert!(status.signal().is_some(), "the orphan is stopped");
        assert!(stranger.try_wait().unwrap().is_none(), "another program with a recorded id is left alone");
        assert_eq!(std::fs::read_dir(&records).unwrap().count(), 0, "the records are gone");
    }

    /// A held process has its folder while it runs, outlives the
    /// `Process` that started it when that is merely dropped (a worker
    /// going), is taken up again, and closing it ends it with its folder.
    #[test]
    fn held_wrapper_identity_requires_the_exact_program_and_conversation_option() {
        let wrapper = ["/bin/sh", "-c", r#""$@"; echo $? > "$C6_HELD_CODE""#, "sh", "/tmp/claude-live", "--resume", "fork"];
        assert!(claude_args_for(&wrapper, "fork"));
        assert!(!claude_args_for(&wrapper, "for"));
        assert!(claude_args_for(&["node", "/opt/claude-code/cli.js", "--session-id", "fork"], "fork"));
        assert!(!claude_args_for(&["sleep", "/tmp/claude-notes", "--resume", "fork"], "fork"));
        assert!(!claude_args_for(&["sh", "-c", "echo claude --resume fork"], "fork"));
    }

    #[test]
    fn darwin_group_inexit_requires_exact_identity_and_never_proves_absence() {
        use nix::errno::Errno;
        let exiting = DarwinGroupMember { pid: 42, pgid: 41, status: 2, flags: DARWIN_PROC_FLAG_INEXIT, start_sec: 100, start_usec: 10 };
        for status in 1..5 {
            let member = DarwinGroupMember { status, ..exiting.clone() };
            assert!(darwin_observed_member(136, 0, 42, 41, member.clone()).is_some());
            assert!(darwin_zombie_member(136, 42, 41, member).is_none());
        }
        for bytes in [-1, 0, 135, 137] {
            assert!(darwin_observed_member(bytes, 0, 42, 41, exiting.clone()).is_none());
        }
        for error in [Errno::ESRCH, Errno::EPERM, Errno::EACCES, Errno::EIO] {
            assert!(darwin_observed_member(136, error as i32, 42, 41, exiting.clone()).is_none());
        }
        for invalid in [
            DarwinGroupMember { flags: 0, ..exiting.clone() },
            DarwinGroupMember { flags: 8, ..exiting.clone() },
            DarwinGroupMember { pid: 43, ..exiting.clone() },
            DarwinGroupMember { pgid: 43, ..exiting.clone() },
            DarwinGroupMember { status: 0, ..exiting.clone() },
            DarwinGroupMember { status: 6, ..exiting.clone() },
            DarwinGroupMember { start_sec: 0, ..exiting.clone() },
            DarwinGroupMember { start_usec: 1_000_000, ..exiting.clone() },
        ] {
            assert!(darwin_observed_member(136, 0, 42, 41, invalid).is_none());
        }
        let mut lookups = 0;
        assert!(!darwin_group_snapshots_stopped(
            || Some(vec![42]),
            |_| {
                lookups += 1;
                Some(exiting.clone())
            }
        ));
        assert_eq!(lookups, 1, "a complete INEXIT scan is progress, never even a candidate absence proof");
        let zombie = DarwinGroupMember { status: 5, ..exiting };
        assert!(darwin_observed_member(136, 0, 42, 41, zombie.clone()).is_some());
        lookups = 0;
        assert!(darwin_group_snapshots_stopped(
            || Some(vec![42]),
            |_| {
                lookups += 1;
                Some(zombie.clone())
            }
        ));
        assert_eq!(lookups, 2, "INEXIT flags on SZOMB must not weaken the two-snapshot proof");
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_inexit_scans_the_complete_group_before_bounded_reobservation() {
        use nix::errno::Errno;
        use std::cell::RefCell;
        use std::collections::VecDeque;
        type ListReply = (i32, i32, Vec<i32>);
        type MemberReply = (i32, i32, i32, DarwinGroupMember);

        fn observe(lists: Vec<ListReply>, members: Vec<MemberReply>, counts: &mut (usize, usize)) -> (DarwinGroupObservation, bool) {
            let lists = RefCell::new(VecDeque::from(lists));
            let members = RefCell::new(VecDeque::from(members));
            let snapshots = RefCell::new(Vec::new());
            let transcript = RefCell::new(Vec::new());
            let mut stopped = false;
            let observation = darwin_group_observe(Err(Errno::EPERM), || {
                stopped = darwin_group_snapshots_stopped(
                    || {
                        counts.0 += 1;
                        let (bytes, error, pids) = lists.borrow_mut().pop_front().expect("unexpected list probe");
                        let mut buffer = [0; DARWIN_GROUP_SLOTS];
                        buffer[..pids.len()].copy_from_slice(&pids);
                        let parsed = darwin_group_pids(bytes, error, &buffer);
                        snapshots.borrow_mut().push(if parsed.is_some() {
                            DarwinGroupSnapshot::Complete(Vec::new())
                        } else {
                            DarwinGroupSnapshot::Refused
                        });
                        transcript.borrow_mut().push(format!("list bytes={bytes} errno={error} pids={pids:?}"));
                        parsed
                    },
                    |pid| {
                        counts.1 += 1;
                        let (expected, bytes, error, raw) = members.borrow_mut().pop_front().expect("unexpected member probe");
                        assert_eq!(pid, expected);
                        let parsed = darwin_observed_member(bytes, error, pid, 41, raw.clone());
                        transcript.borrow_mut().push(format!("pid={pid} bytes={bytes} errno={error} raw={raw:?}"));
                        darwin_group_record_member(snapshots.borrow_mut().last_mut().unwrap(), bytes, error, &parsed);
                        parsed
                    },
                );
                let failure = darwin_group_failure(&snapshots.into_inner());
                (stopped, failure, transcript.into_inner())
            });
            assert!(lists.borrow().is_empty());
            assert!(members.borrow().is_empty(), "a complete enumeration must check every listed PID before progress");
            (observation, stopped)
        }

        let exiting = DarwinGroupMember { pid: 42, pgid: 41, status: 2, flags: DARWIN_PROC_FLAG_INEXIT, start_sec: 100, start_usec: 10 };
        let zombie = DarwinGroupMember { pid: 43, status: 5, ..exiting.clone() };
        let live = DarwinGroupMember { pid: 43, flags: 0, ..exiting.clone() };
        let reply = |member: DarwinGroupMember| (member.pid as i32, DARWIN_BSDINFO_SIZE, 0, member);
        let full = |pids: Vec<i32>| ((pids.len() * 4) as i32, 0, pids);
        struct Case {
            name: &'static str,
            lists: Vec<ListReply>,
            members: Vec<MemberReply>,
            progress: bool,
            wait: Duration,
            lookups: usize,
        }
        let budget = Duration::from_secs(3);
        for case in [
            Case {
                name: "exiting",
                lists: vec![full(vec![42])],
                members: vec![reply(exiting.clone())],
                progress: true,
                wait: budget,
                lookups: 1,
            },
            Case {
                name: "exiting plus zombie",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(exiting.clone()), reply(zombie.clone())],
                progress: true,
                wait: budget,
                lookups: 2,
            },
            Case {
                name: "hidden live",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(exiting.clone()), reply(live.clone())],
                progress: false,
                wait: budget,
                lookups: 2,
            },
            Case {
                name: "live then exiting",
                lists: vec![full(vec![42, 43])],
                members: vec![
                    reply(DarwinGroupMember { pid: 42, ..live.clone() }),
                    reply(DarwinGroupMember { pid: 43, ..exiting.clone() }),
                ],
                progress: false,
                wait: budget,
                lookups: 2,
            },
            Case {
                name: "hard error",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(exiting.clone()), (43, 0, Errno::EIO as i32, zombie.clone())],
                progress: false,
                wait: budget,
                lookups: 2,
            },
            Case {
                name: "short response",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(exiting.clone()), (43, 135, 0, zombie.clone())],
                progress: false,
                wait: budget,
                lookups: 2,
            },
            Case {
                name: "identity mismatch",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(exiting.clone()), (43, 136, 0, DarwinGroupMember { pgid: 99, ..zombie.clone() })],
                progress: false,
                wait: budget,
                lookups: 2,
            },
            Case {
                name: "reaped cannot hide live",
                lists: vec![full(vec![42, 43, 44])],
                members: vec![
                    reply(exiting.clone()),
                    (43, 0, Errno::ESRCH as i32, zombie.clone()),
                    (44, 136, 0, DarwinGroupMember { pid: 44, ..live.clone() }),
                ],
                progress: false,
                wait: budget,
                lookups: 3,
            },
            Case {
                name: "live then reaped",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(DarwinGroupMember { pid: 42, ..live.clone() }), (43, 0, Errno::ESRCH as i32, zombie.clone())],
                progress: false,
                wait: budget,
                lookups: 2,
            },
            Case { name: "saturated", lists: vec![full((42..62).collect())], members: vec![], progress: false, wait: budget, lookups: 0 },
            Case {
                name: "zero deadline",
                lists: vec![full(vec![42, 43])],
                members: vec![reply(exiting.clone()), reply(zombie.clone())],
                progress: true,
                wait: Duration::ZERO,
                lookups: 2,
            },
        ] {
            let start = tokio::time::Instant::now();
            let mut first = Some((case.lists, case.members));
            let mut history = Vec::new();
            let result = darwin_confirm_group_stopped(41, start + case.wait, || {
                let mut counts = (0, 0);
                let (observation, stopped) = if let Some((lists, members)) = first.take() {
                    observe(lists, members, &mut counts)
                } else {
                    assert_eq!(history.len(), 1, "only one later complete proof is needed");
                    // The next independent observation sees this former SRUN
                    // member as SZOMB twice; never inject raw ESRCH success.
                    let former_exiting = DarwinGroupMember { status: 5, ..exiting.clone() };
                    observe(vec![full(vec![42]), full(vec![42])], vec![reply(former_exiting.clone()), reply(former_exiting)], &mut counts)
                };
                history.push((observation.result, observation.failure, stopped, counts));
                observation
            })
            .await;
            assert_eq!(history[0].0, Err(Errno::EPERM), "{}: exiting is never absent", case.name);
            assert!(!history[0].2);
            assert_eq!(history[0].1 == DarwinGroupFailure::Progress, case.progress, "{}", case.name);
            assert_eq!(history[0].3, (1, case.lookups), "{}", case.name);
            if case.progress && !case.wait.is_zero() {
                result.unwrap();
                assert_eq!(history.len(), 2);
                assert_eq!(history[1].0, Err(Errno::ESRCH));
                assert!(history[1].2);
                assert_eq!(history[1].3, (2, 2));
                assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(25));
            } else {
                let error = result.unwrap_err();
                assert_eq!(history.len(), 1, "{}: must not retry", case.name);
                assert_eq!(tokio::time::Instant::now(), start);
                assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::EPERM));
                assert!(error.to_string().contains("list bytes="));
            }
        }
    }

    #[test]
    fn darwin_group_progress_requires_a_zero_byte_esrch_member_lookup() {
        use nix::errno::Errno;
        for returned in [-1, 0, 1, 135, 136, 137] {
            for error in [0, Errno::ESRCH as i32, Errno::EPERM as i32, Errno::EACCES as i32, Errno::EIO as i32] {
                let snapshot = darwin_group_missing_member(returned, error);
                assert_eq!(matches!(snapshot, DarwinGroupSnapshot::Reaped), returned == 0 && error == Errno::ESRCH as i32);
                let failure = darwin_group_failure(&[snapshot]);
                assert_eq!(failure == DarwinGroupFailure::Progress, returned == 0 && error == Errno::ESRCH as i32);
            }
        }
    }

    #[test]
    fn darwin_group_progress_requires_a_strict_subset_of_exact_zombie_identities() {
        use DarwinGroupSnapshot::{Complete, Reaped, Refused};
        let first = DarwinGroupMember { pid: 42, pgid: 41, status: 5, flags: 0, start_sec: 100, start_usec: 10 };
        let second = DarwinGroupMember { pid: 43, ..first.clone() };
        for snapshots in [
            vec![Reaped],
            vec![Complete(vec![first.clone()]), Reaped],
            vec![Complete(vec![first.clone()]), Complete(vec![])],
            vec![Complete(vec![first.clone(), second.clone()]), Complete(vec![second.clone()])],
        ] {
            assert_eq!(darwin_group_failure(&snapshots), DarwinGroupFailure::Progress, "{snapshots:?}");
        }
        for snapshots in [
            vec![],
            vec![Refused],
            vec![Complete(vec![first.clone()]), Refused],
            vec![Complete(vec![first.clone()])],
            vec![Complete(vec![]), Complete(vec![first.clone()])],
            vec![Complete(vec![first.clone()]), Complete(vec![first.clone()])],
            vec![Complete(vec![first.clone()]), Complete(vec![second.clone()])],
            vec![Complete(vec![first.clone()]), Complete(vec![first.clone(), second.clone()])],
            vec![Complete(vec![first.clone(), second.clone()]), Complete(vec![DarwinGroupMember { start_sec: 101, ..first.clone() }])],
            vec![Complete(vec![first.clone(), second.clone()]), Complete(vec![DarwinGroupMember { start_usec: 11, ..first.clone() }])],
            vec![Complete(vec![first.clone(), second.clone()]), Complete(vec![DarwinGroupMember { pgid: 44, ..first.clone() }])],
        ] {
            assert_eq!(darwin_group_failure(&snapshots), DarwinGroupFailure::Refusal, "{snapshots:?}");
        }
    }

    #[test]
    fn darwin_group_progress_is_not_absence_and_comes_from_the_same_observation() {
        use nix::errno::Errno;
        let mut calls = 0;
        let observed = darwin_group_observe(Err(Errno::EPERM), || {
            calls += 1;
            (false, DarwinGroupFailure::Progress, vec!["listed member reaped".into()])
        });
        assert_eq!(calls, 1);
        assert_eq!(observed.result, Err(Errno::EPERM));
        assert_eq!(observed.failure, DarwinGroupFailure::Progress);
        assert_eq!(
            observed.detail.as_deref(),
            Some("Darwin group signal-zero: Err(EPERM) errno=1; Darwin group absence proof refused: listed member reaped")
        );
        for result in [Ok(()), Err(Errno::ESRCH), Err(Errno::EACCES), Err(Errno::EIO)] {
            let observed = darwin_group_observe(result, || panic!("non-EPERM must not collect another observation"));
            assert_eq!(observed.result, result);
            assert_eq!(observed.failure, DarwinGroupFailure::Refusal);
            assert!(observed.detail.as_deref().unwrap().contains("Darwin group signal-zero:"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_progress_transitions_need_a_later_complete_proof() {
        use nix::errno::Errno;
        use std::cell::RefCell;
        use std::collections::VecDeque;

        #[derive(Clone, Copy, Debug)]
        enum Transition {
            ListedThenReaped,
            StrictSubset,
            Empty,
            Live,
        }
        // Requested PID, BSD bytes, errno, raw status. These are injected
        // kernel replies, not preclassified progress/stopped observations.
        type MemberReply = (i32, i32, i32, u32);
        for transition in [Transition::ListedThenReaped, Transition::StrictSubset, Transition::Empty, Transition::Live] {
            let start = tokio::time::Instant::now();
            let mut history = Vec::new();
            let result = darwin_confirm_group_stopped(41, start + Duration::from_secs(3), || {
                let attempt = history.len() + 1;
                let zombie = |pid| (pid, DARWIN_BSDINFO_SIZE, 0, 5);
                let (lists, members): (Vec<Vec<i32>>, Vec<MemberReply>) = match (attempt, transition) {
                    (1, Transition::ListedThenReaped) => (vec![vec![42]], vec![(42, 0, Errno::ESRCH as i32, 0)]),
                    (1, Transition::StrictSubset) => (vec![vec![42, 43], vec![43]], vec![zombie(42), zombie(43), zombie(43)]),
                    (1, Transition::Empty) => (vec![vec![42], vec![]], vec![zombie(42)]),
                    (1, Transition::Live) => (vec![vec![42], vec![42]], vec![zombie(42), (42, DARWIN_BSDINFO_SIZE, 0, 2)]),
                    (2, Transition::StrictSubset) => (vec![vec![43], vec![43]], vec![zombie(43), zombie(43)]),
                    (2, Transition::ListedThenReaped | Transition::Empty) => (vec![vec![], vec![]], vec![]),
                    _ => panic!("unexpected observation {attempt} for {transition:?}"),
                };
                let lists = RefCell::new(VecDeque::from(lists));
                let members = RefCell::new(VecDeque::from(members));
                let snapshots = RefCell::new(Vec::new());
                let mut list_calls = 0;
                let mut member_calls = 0;
                let mut stopped = false;
                let observed = darwin_group_observe(Err(Errno::EPERM), || {
                    stopped = darwin_group_snapshots_stopped(
                        || {
                            list_calls += 1;
                            let pids = lists.borrow_mut().pop_front().expect("unexpected enumeration");
                            let mut buffer = [0; DARWIN_GROUP_SLOTS];
                            buffer[..pids.len()].copy_from_slice(&pids);
                            let parsed = darwin_group_pids((pids.len() * std::mem::size_of::<i32>()) as i32, 0, &buffer);
                            snapshots.borrow_mut().push(if parsed.is_some() {
                                DarwinGroupSnapshot::Complete(Vec::new())
                            } else {
                                DarwinGroupSnapshot::Refused
                            });
                            parsed
                        },
                        |pid| {
                            member_calls += 1;
                            let (expected_pid, bytes, error, status) = members.borrow_mut().pop_front().expect("unexpected member lookup");
                            assert_eq!(pid, expected_pid);
                            let raw = if bytes == DARWIN_BSDINFO_SIZE {
                                DarwinGroupMember { pid: pid as u32, pgid: 41, status, flags: 0, start_sec: 100, start_usec: 10 }
                            } else {
                                DarwinGroupMember { pid: 0, pgid: 0, status: 0, flags: 0, start_sec: 0, start_usec: 0 }
                            };
                            let parsed = darwin_zombie_member(bytes, pid, 41, raw);
                            let mut snapshots = snapshots.borrow_mut();
                            let snapshot = snapshots.last_mut().expect("member lookup requires prior enumeration");
                            darwin_group_record_member(snapshot, bytes, error, &parsed);
                            parsed
                        },
                    );
                    let snapshots = snapshots.into_inner();
                    (stopped, darwin_group_failure(&snapshots), vec![format!("{transition:?} attempt {attempt}: {snapshots:?}")])
                });
                assert!(lists.borrow().is_empty(), "the proof must consume exactly the injected enumerations");
                assert!(members.borrow().is_empty(), "the proof must consume exactly the injected member replies");
                history.push((observed.result, observed.failure, stopped, list_calls, member_calls));
                observed
            })
            .await;
            let first = history[0];
            assert_eq!(first.0, Err(Errno::EPERM), "the transition itself must never prove absence");
            assert!(!first.2, "a partial/mismatched snapshot is never a complete proof");
            if matches!(transition, Transition::Live) {
                let error = result.unwrap_err();
                assert_eq!(first.1, DarwinGroupFailure::Refusal);
                assert_eq!((first.3, first.4), (2, 2));
                assert_eq!(history.len(), 1, "a live second snapshot must not be retried");
                assert_eq!(tokio::time::Instant::now(), start, "live refusal must not consume any wait budget");
                assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::EPERM));
                assert!(error.to_string().contains("Live attempt 1"));
            } else {
                result.unwrap();
                assert_eq!(first.1, DarwinGroupFailure::Progress);
                let expected_calls = match transition {
                    Transition::ListedThenReaped => (1, 1),
                    Transition::StrictSubset => (2, 3),
                    Transition::Empty => (2, 1),
                    Transition::Live => unreachable!(),
                };
                assert_eq!((first.3, first.4), expected_calls);
                assert_eq!(history.len(), 2, "progress requires a later independent complete proof");
                assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(25));
                let last = history[1];
                assert_eq!(last.0, Err(Errno::ESRCH), "only the later stable snapshots normalize initial EPERM");
                assert!(last.2);
                assert_eq!(last.3, 2, "the successful observation must enumerate both snapshots");
                assert_eq!(last.4, if matches!(transition, Transition::StrictSubset) { 2 } else { 0 });
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_progress_zero_deadline_never_retries_or_sleeps() {
        use nix::errno::Errno;
        for (result, failure) in [
            (Err(Errno::EPERM), DarwinGroupFailure::Progress),
            (Err(Errno::EPERM), DarwinGroupFailure::Refusal),
            (Err(Errno::EIO), DarwinGroupFailure::Progress),
            (Ok(()), DarwinGroupFailure::Refusal),
        ] {
            let start = tokio::time::Instant::now();
            let mut calls = 0;
            let error = darwin_confirm_group_stopped(41, start, || {
                calls += 1;
                DarwinGroupObservation { result, detail: Some("last observation".into()), failure }
            })
            .await
            .unwrap_err();
            assert_eq!(calls, 1);
            assert_eq!(tokio::time::Instant::now(), start);
            assert!(error.to_string().contains("last observation"));
        }
        let now = tokio::time::Instant::now();
        let mut calls = 0;
        darwin_confirm_group_stopped(41, now, || {
            calls += 1;
            DarwinGroupObservation { result: Err(Errno::ESRCH), detail: None, failure: DarwinGroupFailure::Refusal }
        })
        .await
        .unwrap();
        assert_eq!(calls, 1, "a complete absence proof still succeeds with ZERO budget");
        assert_eq!(tokio::time::Instant::now(), now);
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_progress_reobserves_until_stopped_or_immediate_refusal() {
        use nix::errno::Errno;
        for terminal in [Err(Errno::ESRCH), Ok(()), Err(Errno::EPERM), Err(Errno::EIO)] {
            let start = tokio::time::Instant::now();
            let mut calls = 0;
            let result = darwin_confirm_group_stopped(41, start + Duration::from_secs(3), || {
                calls += 1;
                if calls == 1 {
                    DarwinGroupObservation {
                        result: Err(Errno::EPERM),
                        detail: Some("progress".into()),
                        failure: DarwinGroupFailure::Progress,
                    }
                } else {
                    DarwinGroupObservation {
                        result: terminal,
                        detail: Some("terminal observation".into()),
                        failure: DarwinGroupFailure::Refusal,
                    }
                }
            })
            .await;
            assert_eq!(calls, 2);
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(25));
            assert_eq!(result.is_ok(), terminal == Err(Errno::ESRCH));
            if let Err(error) = result {
                assert!(error.to_string().contains("terminal observation"));
                if let Err(errno) = terminal {
                    assert_eq!(error.downcast_ref::<Errno>(), Some(&errno));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_progress_deadline_keeps_last_diagnostics_without_extending_budget() {
        use nix::errno::Errno;
        let start = tokio::time::Instant::now();
        let mut calls = 0;
        let error = darwin_confirm_group_stopped(41, start + Duration::from_millis(60), || {
            calls += 1;
            DarwinGroupObservation {
                result: Err(Errno::EPERM),
                detail: Some(format!("full last observation {calls}")),
                failure: DarwinGroupFailure::Progress,
            }
        })
        .await
        .unwrap_err();
        assert_eq!(calls, 3, "observations at 0/25/50 ms only; no extra deadline probe");
        assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(60));
        assert!(error.to_string().contains("full last observation 3"));
        assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::EPERM));
        assert!(error.downcast_ref::<StopUnconfirmed>().is_some());
    }

    #[test]
    fn darwin_group_probe_diagnostics_preserve_dispositions_without_reprobing() {
        use nix::errno::Errno;
        for result in [Ok(()), Err(Errno::EPERM), Err(Errno::ESRCH), Err(Errno::EACCES), Err(Errno::EINVAL), Err(Errno::EIO)] {
            for stopped in [false, true] {
                let mut calls = 0;
                let (observed, detail) = darwin_group_probe_with_detail(result, || {
                    calls += 1;
                    (stopped, vec!["original observation".into()])
                });
                assert_eq!(observed, darwin_group_probe(result, || stopped));
                assert_eq!(calls, usize::from(result == Err(Errno::EPERM)));
                let detail = detail.expect("every raw disposition needs a same-observation transcript");
                assert!(detail.contains("Darwin group signal-zero:"));
                if result == Err(Errno::EPERM) {
                    let disposition = if stopped { "confirmed" } else { "refused" };
                    assert!(detail.contains(&format!("Darwin group absence proof {disposition}: original observation")));
                } else {
                    assert!(!detail.contains("absence proof"), "non-EPERM must not invoke the fallback");
                    if let Err(error) = result {
                        assert!(detail.contains(&format!("Err({error:?}) errno={}", error as i32)));
                    } else {
                        assert!(detail.contains("Ok/live"));
                    }
                }
            }
        }
    }

    #[test]
    fn darwin_group_probe_diagnostics_retain_the_failed_second_snapshot() {
        use nix::errno::Errno;
        let mut lists = 0;
        let mut lookups = 0;
        let (result, detail) = darwin_group_probe_with_detail(Err(Errno::EPERM), || {
            let observations = std::cell::RefCell::new(Vec::new());
            let stopped = darwin_group_snapshots_stopped(
                || {
                    lists += 1;
                    observations.borrow_mut().push(format!("list {lists}"));
                    if lists == 1 { Some(vec![42]) } else { None }
                },
                |pid| {
                    lookups += 1;
                    observations.borrow_mut().push(format!("member {pid}"));
                    Some(DarwinGroupMember { pid: pid as u32, pgid: 41, status: 5, flags: 0, start_sec: 100, start_usec: 10 })
                },
            );
            (stopped, observations.into_inner())
        });
        assert_eq!(result, Err(Errno::EPERM));
        assert_eq!(lists, 2, "reporting must not repeat enumeration");
        assert_eq!(lookups, 1, "a failed second enumeration must not repeat member lookup");
        assert_eq!(
            detail.as_deref(),
            Some("Darwin group signal-zero: Err(EPERM) errno=1; Darwin group absence proof refused: list 1; member 42; list 2")
        );
    }

    mod darwin_keeper_tests {
        use super::*;
        use std::cell::{Cell, RefCell};

        fn member(status: u32) -> DarwinGroupMember {
            DarwinGroupMember { pid: 42, pgid: 41, status, flags: 0, start_sec: 100, start_usec: 10 }
        }

        fn observed(status: u32) -> anyhow::Result<DarwinKeeperObservation> {
            Ok(DarwinKeeperObservation {
                member: darwin_keeper_member(DARWIN_BSDINFO_SIZE, 0, 42, 41, member(status))?,
                phase: DarwinKeeperPhase::Builtin,
            })
        }

        #[test]
        fn final_phase_requires_exact_builtin_or_legacy_sleep_image_and_arguments() {
            let fifo = Path::new("/private/held path/in");
            let builtin = ["/bin/sh", "-c", DARWIN_HELD_KEEPER_PROGRAM, fifo.to_str().unwrap()];
            for image in ["/bin/sh", "/bin/bash"] {
                assert_eq!(darwin_keeper_phase(&builtin, Path::new(image), fifo), DarwinKeeperPhase::Builtin);
            }
            for args in [["sleep", "2147483647"], ["/bin/sleep", "2147483647"]] {
                assert_eq!(darwin_keeper_phase(&args, Path::new("/bin/sleep"), fifo), DarwinKeeperPhase::LegacySleep);
            }
            for (args, image) in [
                (builtin.as_slice(), "/bin/sleep"),
                (["/bin/sh", "-c", DARWIN_HELD_KEEPER_PROGRAM, "/other/in"].as_slice(), "/bin/bash"),
                (["/bin/sh", "-c", r#"trap '' INT; exec 3<>"$0"; exec sleep 2147483647"#, fifo.to_str().unwrap()].as_slice(), "/bin/bash"),
                (["sleep", "2147483647"].as_slice(), "/bin/bash"),
                (["sleep", "2147483647"].as_slice(), "/other/sleep"),
                (["sleep", "2147483647", "extra"].as_slice(), "/bin/sleep"),
                (["sleep", "300"].as_slice(), "/bin/sleep"),
                ([].as_slice(), "/bin/sleep"),
            ] {
                assert!(matches!(darwin_keeper_phase(args, Path::new(image), fifo), DarwinKeeperPhase::Pending(_)), "{args:?} {image}");
            }
        }

        #[tokio::test(start_paused = true)]
        async fn legacy_exec_must_publish_its_final_image_before_the_only_stop() {
            let start = tokio::time::Instant::now();
            let elapsed = || (tokio::time::Instant::now() - start).as_millis();
            let stopped = Cell::new(false);
            let signals = RefCell::new(Vec::new());
            darwin_stop_held_group(
                || false,
                || true,
                || {
                    Ok(DarwinKeeperObservation {
                        member: member(if stopped.get() { 4 } else { 2 }),
                        phase: if elapsed() < 1500 {
                            DarwinKeeperPhase::Pending("legacy exec is still replacing the shell".into())
                        } else {
                            DarwinKeeperPhase::LegacySleep
                        },
                    })
                },
                |signal| {
                    signals.borrow_mut().push((signal, elapsed()));
                    if signal == DarwinHeldSignal::StopKeeper {
                        stopped.set(true);
                    }
                    Ok(())
                },
                || true,
                || panic!("an owned pending keeper must never use the leader fallback"),
            )
            .await
            .unwrap();
            assert_eq!(
                signals.into_inner(),
                vec![(DarwinHeldSignal::StopKeeper, 1500), (DarwinHeldSignal::InterruptGroup, 1510), (DarwinHeldSignal::KillGroup, 3000),]
            );
        }

        #[tokio::test(start_paused = true)]
        async fn unproven_final_image_never_signals_or_uses_the_leader_fallback() {
            let start = tokio::time::Instant::now();
            let error = darwin_stop_held_group(
                || false,
                || true,
                || {
                    Ok(DarwinKeeperObservation {
                        member: member(2),
                        phase: DarwinKeeperPhase::Pending("unreadable or mixed image/arguments".into()),
                    })
                },
                |_| panic!("no signal before final-image readiness"),
                || panic!("no interrupt grace before final-image readiness"),
                || panic!("pending image is not lost FIFO authority"),
            )
            .await
            .unwrap_err();
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(3));
            let transcript = error.to_string();
            assert!(transcript.contains("observations=301"), "{transcript}");
            assert!(transcript.contains("unreadable or mixed image/arguments"), "{transcript}");
            assert!(transcript.contains("final image was not confirmed"), "{transcript}");
        }

        #[tokio::test(start_paused = true)]
        async fn a_transient_stop_or_changed_final_phase_never_authorizes_interrupt() {
            for changed_image in [false, true] {
                let observations = Cell::new(0);
                let signals = RefCell::new(Vec::new());
                let start = tokio::time::Instant::now();
                let error = darwin_stop_held_group(
                    || false,
                    || true,
                    || {
                        observations.set(observations.get() + 1);
                        Ok(DarwinKeeperObservation {
                            member: member(if observations.get() == 3 && !changed_image { 2 } else { 4 }),
                            phase: if observations.get() == 3 && changed_image {
                                DarwinKeeperPhase::LegacySleep
                            } else {
                                DarwinKeeperPhase::Builtin
                            },
                        })
                    },
                    |signal| {
                        signals.borrow_mut().push(signal);
                        Ok(())
                    },
                    || panic!("transient proof must not enter interrupt grace"),
                    || panic!("no fallback after a failed pin"),
                )
                .await
                .unwrap_err();
                assert_eq!(signals.into_inner(), vec![DarwinHeldSignal::StopKeeper]);
                assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(10));
                assert!(error.to_string().contains(if changed_image { "final image changed" } else { "stopped state regressed" }));
            }
        }

        #[tokio::test(start_paused = true)]
        async fn a_truncated_deadline_cannot_turn_one_stop_sample_into_two() {
            let start = tokio::time::Instant::now();
            let stops = Cell::new(0);
            let error = darwin_pin_keeper_until(
                start + Duration::from_millis(5),
                || true,
                || observed(4),
                || {
                    stops.set(stops.get() + 1);
                    Ok(())
                },
            )
            .await
            .unwrap_err();
            assert_eq!(stops.get(), 1);
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(5));
            assert!(error.to_string().contains("did not confirm that it stopped by the held stop deadline"));
        }

        #[tokio::test]
        async fn builtin_keeper_holds_its_private_pipe_without_consuming_fifo_and_dies_on_kill() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            for group in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let fifo = dir.path().join("in");
                nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).unwrap();
                let mut command = darwin_keeper_command(&fifo).unwrap();
                command.process_group(0).kill_on_drop(true);
                let mut child = command.spawn().unwrap();
                drop(command); // No parent-owned pipe end or child stdin writer.
                assert!(child.stdin.is_none() && child.stdout.is_none());
                let pid = Pid::from_raw(child.id().unwrap() as i32);
                c6_testkit::eventually("the builtin keeper's own FIFO readiness", async || {
                    keeper_holds_fifo(pid, pid, dir.path()).then_some(())
                })
                .await;
                let mut input = tokio::fs::OpenOptions::new().read(true).write(true).open(&fifo).await.unwrap();
                input.write_all(b"not keeper input\n").await.unwrap();
                let mut bytes = [0u8; 17];
                c6_testkit::within("the CLI FIFO bytes to remain unread by the keeper", input.read_exact(&mut bytes)).await.unwrap();
                assert_eq!(&bytes, b"not keeper input\n");
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), child.wait()).await.is_err(),
                    "dropping every parent pipe end and polling wait must not cause keeper EOF"
                );
                nix::sys::signal::kill(pid, Signal::SIGSTOP).unwrap();
                c6_testkit::eventually("the builtin keeper's stop", async || keeper_stopped(pid).then_some(())).await;
                killpg(pid, Signal::SIGINT).unwrap();
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), child.wait()).await.is_err(),
                    "the self-held pipe and ignored INT must survive waiting/cancellation"
                );
                assert!(keeper_stopped(pid) && keeper_holds_fifo(pid, pid, dir.path()));
                if group {
                    killpg(pid, Signal::SIGKILL).unwrap();
                } else {
                    nix::sys::signal::kill(pid, Signal::SIGKILL).unwrap();
                }
                c6_testkit::within("the builtin keeper to reap after SIGKILL", child.wait()).await.unwrap();
                c6_testkit::eventually("the builtin keeper's whole isolated group to disappear", async || {
                    (group_probe(pid) == Err(nix::errno::Errno::ESRCH)).then_some(())
                })
                .await;
            }
        }

        #[cfg(target_os = "macos")]
        #[tokio::test]
        async fn legacy_exec_sleep_records_survive_adoption_and_metadata_only_rewind_cleanup() {
            for rewind in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let held = dir.path().join("held");
                let _cleanup = SpawnedHeldFixtures::new();
                let bin = live_claude(dir.path());
                let mut p = _cleanup
                    .spawn(
                        &held,
                        "s",
                        &bin,
                        Launch { conversation: "legacy".into(), ..Default::default() },
                        false,
                        dir.path(),
                        "opus",
                        Arc::default(),
                        None,
                        None,
                    )
                    .unwrap();
                let pg = p.pgid.unwrap();
                let record = held.join("legacy");
                let original = p.held.as_ref().unwrap().keeper;
                c6_testkit::eventually("the owned builtin keeper before legacy fixture handover", async || {
                    keeper_holds_fifo(original, pg, &record).then_some(())
                })
                .await;
                let mut legacy = tokio::process::Command::new("/bin/sh")
                    .arg("-c")
                    .arg(r#"trap '' INT; exec 3<>"$0"; exec sleep 2147483647"#)
                    .arg(record.join("in"))
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .process_group(pg.as_raw())
                    .kill_on_drop(true)
                    .spawn()
                    .unwrap();
                let keeper = Pid::from_raw(legacy.id().unwrap() as i32);
                c6_testkit::eventually("the legacy keeper's FIFO authority", async || keeper_holds_fifo(keeper, pg, &record).then_some(()))
                    .await;
                assert!(keeper_holds_fifo(original, pg, &record));
                nix::sys::signal::kill(original, Signal::SIGKILL).unwrap();
                p.held.as_mut().unwrap().keeper = keeper;
                let path = record.join("meta.json");
                let mut meta: HeldMeta = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                meta.keeper = keeper.as_raw();
                std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
                drop(p); // Existing metadata, no new protocol/version field.
                if rewind {
                    let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
                    stop_held_for_rewind(&held, "s", &journal).await.unwrap();
                    assert!(journal.claude_processes("s").await.unwrap().is_empty());
                } else {
                    let adopted = Process::attach(&held, "legacy", dir.path(), "opus", Arc::default(), None, None).await.unwrap();
                    adopted.close_for_replacement().await.unwrap();
                }
                c6_testkit::within("the old-format keeper to reap after upgraded cleanup", legacy.wait()).await.unwrap();
                assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
                assert!(!record.exists());
            }
        }

        #[test]
        fn state_requires_a_complete_live_nonexiting_kernel_identity() {
            for status in 0..=7 {
                assert_eq!(observed(status).is_ok(), (1..=4).contains(&status));
            }
            for returned in [-1, 0, 1, DARWIN_BSDINFO_SIZE - 1, DARWIN_BSDINFO_SIZE + 1] {
                assert!(darwin_keeper_member(returned, 0, 42, 41, member(4)).is_err());
            }
            for error in [nix::errno::Errno::EPERM, nix::errno::Errno::ESRCH, nix::errno::Errno::EIO] {
                let message = darwin_keeper_member(DARWIN_BSDINFO_SIZE, error as i32, 42, 41, member(4)).unwrap_err().to_string();
                assert!(message.contains(&format!("errno={}", error as i32)));
                assert!(message.contains("status: 4"));
            }
            for invalid in [
                DarwinGroupMember { pid: 43, ..member(4) },
                DarwinGroupMember { pgid: 43, ..member(4) },
                DarwinGroupMember { start_sec: 0, ..member(4) },
                DarwinGroupMember { start_usec: 1_000_000, ..member(4) },
                DarwinGroupMember { flags: DARWIN_PROC_FLAG_INEXIT, ..member(4) },
            ] {
                assert!(darwin_keeper_member(DARWIN_BSDINFO_SIZE, 0, 42, 41, invalid).is_err());
            }
            for (pid, pg) in [(0, 41), (42, 0), (-1, 41), (42, -1)] {
                assert!(darwin_keeper_member(DARWIN_BSDINFO_SIZE, 0, pid, pg, member(4)).is_err());
            }
        }

        #[tokio::test(start_paused = true)]
        async fn slow_confirmation_and_readiness_spend_only_the_existing_interrupt_grace() {
            for (ready_ms, stopped_ms) in [(0, 1500), (800, 2000), (0, 2990)] {
                let start = tokio::time::Instant::now();
                let elapsed = || (tokio::time::Instant::now() - start).as_millis();
                let signals = RefCell::new(Vec::new());
                darwin_stop_held_group(
                    || false,
                    || elapsed() >= ready_ms,
                    || observed(if elapsed() >= stopped_ms { 4 } else { 2 }),
                    |signal| {
                        signals.borrow_mut().push((signal, elapsed()));
                        Ok(())
                    },
                    || true,
                    || panic!("an owned keeper must not fall back to the leader"),
                )
                .await
                .unwrap();
                assert_eq!(
                    signals.into_inner(),
                    vec![
                        (DarwinHeldSignal::StopKeeper, ready_ms),
                        (DarwinHeldSignal::InterruptGroup, stopped_ms + 10),
                        (DarwinHeldSignal::KillGroup, 3000),
                    ],
                    "no SIGINT before confirmed STOP and no new grace after slow confirmation"
                );
                assert_eq!(elapsed(), 3000);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn missing_confirmation_reports_count_and_last_state_without_group_signals() {
            let start = tokio::time::Instant::now();
            let signals = RefCell::new(Vec::new());
            let error = darwin_stop_held_group(
                || false,
                || true,
                || observed(2),
                |signal| {
                    signals.borrow_mut().push(signal);
                    Ok(())
                },
                || panic!("unconfirmed STOP must not enter interrupt grace"),
                || panic!("failed pinning must not fall back to a leader kill"),
            )
            .await
            .unwrap_err();
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(3));
            assert_eq!(signals.into_inner(), vec![DarwinHeldSignal::StopKeeper]);
            let error = darwin_confirm_replacement_stopped(Pid::from_raw(41), Err(error), || {
                darwin_group_observe(Ok(()), || panic!("raw live must not enumerate"))
            })
            .await
            .unwrap_err();
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(3), "replacement must not add cleanup grace");
            assert!(error.downcast_ref::<ReplacementBlocked>().is_some());
            assert!(error.downcast_ref::<StopUnconfirmed>().is_some());
            let transcript = error.to_string();
            assert!(transcript.contains("observations=302"), "{transcript}");
            assert!(transcript.contains("status: 2"), "{transcript}");
            assert!(transcript.contains("held cleanup failed before the absence phase"), "{transcript}");
            assert!(transcript.contains("did not confirm that it stopped by the held stop deadline"), "{transcript}");
        }

        #[tokio::test(start_paused = true)]
        async fn malformed_or_changed_keeper_state_refuses_before_interrupt() {
            for changed_identity in [false, true] {
                let start = tokio::time::Instant::now();
                let observations = Cell::new(0);
                let signals = RefCell::new(Vec::new());
                let error = darwin_stop_held_group(
                    || false,
                    || true,
                    || {
                        observations.set(observations.get() + 1);
                        if observations.get() == 1 {
                            return observed(2);
                        }
                        if changed_identity {
                            Ok(DarwinKeeperObservation {
                                member: DarwinGroupMember { start_sec: 101, ..member(4) },
                                phase: DarwinKeeperPhase::Builtin,
                            })
                        } else {
                            darwin_keeper_member(DARWIN_BSDINFO_SIZE - 1, 0, 42, 41, member(4))
                                .map(|member| DarwinKeeperObservation { member, phase: DarwinKeeperPhase::Builtin })
                        }
                    },
                    |signal| {
                        signals.borrow_mut().push(signal);
                        Ok(())
                    },
                    || panic!("invalid state must not enter interrupt grace"),
                    || panic!("invalid state must not fall back to a leader kill"),
                )
                .await
                .unwrap_err();
                assert_eq!(tokio::time::Instant::now(), start);
                assert_eq!(signals.into_inner(), vec![DarwinHeldSignal::StopKeeper]);
                let transcript = error.to_string();
                assert!(transcript.contains("observations=2"));
                assert!(transcript.contains(if changed_identity { "process identity changed" } else { "bytes=135/136" }));
            }
        }

        #[tokio::test(start_paused = true)]
        async fn every_observation_and_group_kill_require_fresh_fifo_authority() {
            for loss in 0..5 {
                let checks = Cell::new(0);
                let stopped = Cell::new(false);
                let proof = Cell::new(false);
                let interrupted = Cell::new(false);
                let signals = RefCell::new(Vec::new());
                darwin_stop_held_group(
                    || false,
                    || {
                        checks.set(checks.get() + 1);
                        !(match loss {
                            0 => checks.get() > 1,  // Readiness succeeded, but pre-STOP authority is gone.
                            1 => stopped.get(),     // Gone before the first post-STOP observation.
                            2 => proof.get(),       // Gone after SSTOP, before accepting its proof.
                            3 => interrupted.get(), // Gone during grace, before group SIGKILL.
                            4 => checks.get() >= 7, // Gone after the second SSTOP, before accepting proof.
                            _ => unreachable!(),
                        })
                    },
                    || {
                        proof.set(stopped.get());
                        observed(if stopped.get() { 4 } else { 2 })
                    },
                    |signal| {
                        signals.borrow_mut().push(signal);
                        stopped.set(signal == DarwinHeldSignal::StopKeeper || stopped.get());
                        interrupted.set(signal == DarwinHeldSignal::InterruptGroup || interrupted.get());
                        Ok(())
                    },
                    || false,
                    || panic!("ownership loss during pin/grace must not fall back"),
                )
                .await
                .unwrap_err();
                let signals = signals.into_inner();
                assert!(!signals.contains(&DarwinHeldSignal::KillGroup));
                assert_eq!(signals.contains(&DarwinHeldSignal::InterruptGroup), loss == 3);
                assert_eq!(signals.contains(&DarwinHeldSignal::StopKeeper), loss != 0);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn concurrent_cleanup_waits_for_absence_without_signaling_a_lost_keeper() {
            for disappears in [true, false] {
                let start = tokio::time::Instant::now();
                let interrupted = Cell::new(false);
                let signals = RefCell::new(Vec::new());
                let result = darwin_stop_held_group(
                    || disappears && tokio::time::Instant::now() >= start + Duration::from_millis(50),
                    || !interrupted.get(),
                    || observed(4),
                    |signal| {
                        signals.borrow_mut().push(signal);
                        interrupted.set(signal == DarwinHeldSignal::InterruptGroup);
                        Ok(())
                    },
                    || false,
                    || panic!("lost keeper authority must not fall back to a group signal"),
                )
                .await;
                assert_eq!(result.is_ok(), disappears, "another cleaner's exit still requires confirmed absence: {result:?}");
                assert_eq!(signals.into_inner(), vec![DarwinHeldSignal::StopKeeper, DarwinHeldSignal::InterruptGroup]);
                if disappears {
                    assert!(tokio::time::Instant::now() >= start + Duration::from_millis(50));
                    assert!(tokio::time::Instant::now() < start + Duration::from_secs(3));
                } else {
                    assert_eq!(tokio::time::Instant::now(), start + Duration::from_secs(3), "no fresh stop budget");
                }
            }
        }

        #[tokio::test(start_paused = true)]
        async fn fresh_absence_alone_can_resolve_a_failed_pin() {
            let stopped = Cell::new(false);
            let signals = RefCell::new(Vec::new());
            darwin_stop_held_group(
                || stopped.get(),
                || true,
                || if stopped.get() { observed(5) } else { observed(2) },
                |signal| {
                    signals.borrow_mut().push(signal);
                    stopped.set(true);
                    Ok(())
                },
                || panic!("absent group needs no grace"),
                || panic!("absent group needs no leader fallback"),
            )
            .await
            .unwrap();
            assert_eq!(signals.into_inner(), vec![DarwinHeldSignal::StopKeeper]);
        }

        #[tokio::test(start_paused = true)]
        async fn expired_deadline_and_cancellation_never_send_group_signals() {
            let start = tokio::time::Instant::now();
            let error = darwin_pin_keeper_until(start, || true, || observed(2), || panic!("no SIGSTOP after deadline")).await.unwrap_err();
            assert!(error.to_string().contains("elapsed before SIGSTOP"));
            assert!(error.to_string().contains("observations=1"));
            assert_eq!(tokio::time::Instant::now(), start);

            for status in [2, 4] {
                let signals = RefCell::new(Vec::new());
                let mut stop = Box::pin(darwin_stop_held_group(
                    || false,
                    || true,
                    || observed(status),
                    |signal| {
                        signals.borrow_mut().push(signal);
                        Ok(())
                    },
                    || true,
                    || false,
                ));
                assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(stop.as_mut(), cx))).await.is_pending());
                drop(stop);
                assert_eq!(signals.into_inner(), vec![DarwinHeldSignal::StopKeeper]);
                assert_eq!(tokio::time::Instant::now(), start);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn missing_fifo_uses_only_the_existing_identified_leader_fallback() {
            for identified in [false, true] {
                let start = tokio::time::Instant::now();
                let signals = RefCell::new(Vec::new());
                let result = darwin_stop_held_group(
                    || false,
                    || false,
                    || panic!("no keeper state without FIFO authority"),
                    |signal| {
                        signals.borrow_mut().push(signal);
                        Ok(())
                    },
                    || panic!("no SIGINT grace for leader-only cleanup"),
                    || identified,
                )
                .await;
                assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(1));
                assert_eq!(result.is_ok(), identified);
                assert_eq!(signals.into_inner(), if identified { vec![DarwinHeldSignal::KillGroup] } else { vec![] });
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn held_cleanup_waits_through_teardown_errors_but_never_infers_absence() {
        use nix::errno::Errno;
        let start = tokio::time::Instant::now();
        let mut probes = [Ok(()), Err(Errno::EPERM), Err(Errno::ESRCH)].into_iter();
        let deadline = wait_group_absence_until(start + Duration::from_secs(3), || probes.next().expect("stop at confirmed absence")).await;
        assert!(probes.next().is_none());
        assert!(tokio::time::Instant::now() > start, "a transient EPERM must not end cleanup immediately");
        assert!(tokio::time::Instant::now() < deadline);

        // Neither a live group nor a persistent error grants absence when the
        // bounded wait expires. Callers still require a fresh ESRCH proof.
        for result in [Ok(()), Err(Errno::EPERM), Err(Errno::EACCES)] {
            let start = tokio::time::Instant::now();
            let deadline = wait_group_absence_until(start + Duration::from_secs(3), || result).await;
            assert_eq!(deadline, start + Duration::from_secs(3));
            assert_eq!(tokio::time::Instant::now(), deadline);
            assert_ne!(result, Err(Errno::ESRCH));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_signaled_group_waits_for_exit_without_extending_confirmation_budget() {
        use nix::errno::Errno;
        for exits in [true, false] {
            let start = tokio::time::Instant::now();
            let deadline = start + Duration::from_secs(3);
            let mut observations = 0;
            let result = darwin_confirm_signaled_group_stopped(41, deadline, || {
                observations += 1;
                let absent = exits && tokio::time::Instant::now() >= start + Duration::from_millis(25);
                darwin_group_observe(if absent { Err(Errno::ESRCH) } else { Ok(()) }, || panic!("raw live/ESRCH must not enumerate"))
            })
            .await;
            assert!(observations > 1, "a sent signal is not synchronous absence");
            if exits {
                result.unwrap();
                assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(30));
            } else {
                assert!(result.unwrap_err().downcast_ref::<StopUnconfirmed>().is_some());
                assert_eq!(tokio::time::Instant::now(), deadline, "no fresh confirmation budget");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_live_after_kill_budget_blocks_until_fresh_absence() {
        use nix::errno::Errno;
        let start = tokio::time::Instant::now();
        let live_until = start + Duration::from_millis(1025);
        // Inject delayed kernel exit, not a zombie/EPERM transition. Drive
        // the actual bounded kill phase with virtual time so this does not
        // depend on making a CI process slow enough to outlive SIGKILL.
        let probe = || if tokio::time::Instant::now() < live_until { Ok(()) } else { Err(Errno::ESRCH) };
        let deadline = wait_group_absence_until(start + Duration::from_secs(1), probe).await;
        assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(1));
        assert_eq!(deadline, tokio::time::Instant::now());
        let mut observations = 0;
        let mut observe = || {
            observations += 1;
            darwin_group_observe(probe(), || panic!("raw live/ESRCH must not enumerate"))
        };
        let error = darwin_confirm_replacement_stopped(Pid::from_raw(41), Ok(Some(deadline)), &mut observe).await.unwrap_err();
        assert!(error.to_string().contains("Darwin group signal-zero: Ok/live: signal-zero probe reports a live group"));
        assert!(error.to_string().contains("kill reached its bounded absence phase"));
        assert!(error.downcast_ref::<ReplacementBlocked>().is_some());
        assert!(error.downcast_ref::<StopUnconfirmed>().is_some());
        assert_eq!(tokio::time::Instant::now(), deadline, "live refusal must not add grace");
        // Fixture teardown can wait beyond cleanup's production budget.
        // Even with that expired deadline, only a fresh absence proof may
        // admit replacement; elapsed time itself is never authority.
        tokio::time::advance(Duration::from_millis(25)).await;
        darwin_confirm_replacement_stopped(Pid::from_raw(41), Ok(Some(deadline)), &mut observe).await.unwrap();
        assert_eq!(observations, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_replacement_uses_only_the_remaining_kill_deadline() {
        use nix::errno::Errno;
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_secs(1);
        tokio::time::advance(Duration::from_millis(940)).await;
        let mut calls = 0;
        let error = darwin_confirm_replacement_stopped(Pid::from_raw(41), Ok(Some(deadline)), || {
            calls += 1;
            darwin_group_observe(Err(Errno::EPERM), || {
                (false, DarwinGroupFailure::Progress, vec![format!("full last flags=4 observation {calls}")])
            })
        })
        .await
        .unwrap_err();
        assert_eq!(calls, 3, "only 940/965/990 ms, not a fresh one-second budget");
        assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(1));
        let event = format!("{error}; queued inputs remain pending");
        assert!(event.contains("replacement is blocked"));
        assert!(event.contains("full last flags=4 observation 3"));
        assert!(event.contains("Err(EPERM) errno=1"));
        assert!(error.downcast_ref::<ReplacementBlocked>().is_some());
        assert!(error.downcast_ref::<StopUnconfirmed>().is_some());
        assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::EPERM));
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_replacement_preserves_early_cleanup_failure_without_grace() {
        use nix::errno::Errno;
        for terminal in [Ok(()), Err(Errno::EPERM), Err(Errno::ESRCH)] {
            let start = tokio::time::Instant::now();
            let cleanup = Err(anyhow::anyhow!("keeper did not confirm that it stopped").context("pinning the FIFO keeper"));
            let mut calls = 0;
            let result = darwin_confirm_replacement_stopped(Pid::from_raw(41), cleanup, || {
                calls += 1;
                darwin_group_observe(terminal, || (false, DarwinGroupFailure::Progress, vec!["reaping progress".into()]))
            })
            .await;
            assert_eq!(calls, 1, "a cleanup failure must not invent an absence phase");
            assert_eq!(tokio::time::Instant::now(), start);
            if terminal == Err(Errno::ESRCH) {
                result.unwrap(); // Fresh absence still suffices, never a cached failure/success.
            } else {
                let error = result.unwrap_err();
                let event = error.to_string();
                assert!(event.contains("held cleanup failed before the absence phase: pinning the FIFO keeper: keeper did not confirm"));
                assert!(!event.contains("kill reached its bounded absence phase"));
                assert!(event.contains("Darwin group signal-zero:"));
                assert!(error.downcast_ref::<ReplacementBlocked>().is_some());
                assert!(error.downcast_ref::<StopUnconfirmed>().is_some());
                if terminal == Err(Errno::EPERM) {
                    assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::EPERM));
                } else {
                    assert!(event.contains("Ok/live: signal-zero probe reports a live group"));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_replacement_without_remaining_grace_observes_once() {
        use nix::errno::Errno;
        for deadline in [None, Some(tokio::time::Instant::now())] {
            let start = tokio::time::Instant::now();
            let mut calls = 0;
            let error = darwin_confirm_replacement_stopped(Pid::from_raw(41), Ok(deadline), || {
                calls += 1;
                darwin_group_observe(Err(Errno::EPERM), || (false, DarwinGroupFailure::Progress, vec!["no remaining grace".into()]))
            })
            .await
            .unwrap_err();
            assert_eq!(calls, 1, "early ownership failure or expired phase must not gain grace");
            assert_eq!(tokio::time::Instant::now(), start);
            assert!(format!("{error}; queued inputs remain pending").contains("no remaining grace"));
            assert!(error.downcast_ref::<ReplacementBlocked>().is_some());
            assert_eq!(error.downcast_ref::<Errno>(), Some(&Errno::EPERM));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_replacement_live_and_hard_errors_keep_display_and_typed_refusals() {
        use nix::errno::Errno;
        for terminal in [Ok(()), Err(Errno::EIO), Err(Errno::EACCES), Err(Errno::EPERM)] {
            let start = tokio::time::Instant::now();
            let mut calls = 0;
            let error = darwin_confirm_replacement_stopped(Pid::from_raw(41), Ok(Some(start + Duration::from_secs(1))), || {
                calls += 1;
                if calls == 1 {
                    darwin_group_observe(Err(Errno::EPERM), || (false, DarwinGroupFailure::Progress, vec!["exiting flags=4".into()]))
                } else {
                    assert_eq!(calls, 2, "live and hard errors must refuse immediately");
                    darwin_group_observe(terminal, || {
                        assert_eq!(terminal, Err(Errno::EPERM), "other dispositions must not enumerate");
                        (false, DarwinGroupFailure::Refusal, vec!["unflagged live member flags=0".into()])
                    })
                }
            })
            .await
            .unwrap_err();
            assert_eq!(calls, 2);
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(25));
            let event = format!("{error}; queued inputs remain pending");
            assert!(event.contains("Darwin group signal-zero:"));
            assert!(error.downcast_ref::<ReplacementBlocked>().is_some());
            assert!(error.downcast_ref::<StopUnconfirmed>().is_some());
            if let Err(errno) = terminal {
                assert!(event.contains(&format!("Err({errno:?}) errno={}", errno as i32)));
                assert_eq!(error.downcast_ref::<Errno>(), Some(&errno));
                if errno == Errno::EPERM {
                    assert!(event.contains("unflagged live member flags=0"));
                }
            } else {
                assert!(event.contains("Ok/live"));
                assert!(error.downcast_ref::<Errno>().is_none());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn darwin_group_replacement_always_requires_a_fresh_complete_proof() {
        use nix::errno::Errno;
        for grace in [None, Some(Duration::ZERO), Some(Duration::from_millis(60))] {
            let start = tokio::time::Instant::now();
            let deadline = grace.map(|duration| start + duration);
            let mut calls = 0;
            let mut enumerations = 0;
            darwin_confirm_replacement_stopped(Pid::from_raw(41), Ok(deadline), || {
                calls += 1;
                if grace == Some(Duration::from_millis(60)) && calls == 1 {
                    return darwin_group_observe(Err(Errno::EPERM), || {
                        (false, DarwinGroupFailure::Progress, vec!["prior observation is not absence".into()])
                    });
                }
                darwin_group_observe(Err(Errno::EPERM), || {
                    let stopped = darwin_group_snapshots_stopped(
                        || {
                            enumerations += 1;
                            Some(Vec::new())
                        },
                        |_| panic!("empty complete group has no member lookups"),
                    );
                    (stopped, DarwinGroupFailure::Refusal, vec!["fresh identical complete empty snapshots".into()])
                })
            })
            .await
            .unwrap();
            let waits = usize::from(grace == Some(Duration::from_millis(60)));
            assert_eq!(calls, 1 + waits);
            assert_eq!(enumerations, 2, "no cached stopped result may authorize replacement");
            assert_eq!(tokio::time::Instant::now() - start, Duration::from_millis(25 * waits as u64));
        }
    }

    #[test]
    fn darwin_group_probe_never_accepts_unproven_permission_errors() {
        use nix::errno::Errno;
        assert_eq!(darwin_group_probe(Err(Errno::EPERM), || false), Err(Errno::EPERM));
        assert_eq!(darwin_group_probe(Err(Errno::EPERM), || true), Err(Errno::ESRCH));
        for result in [Ok(()), Err(Errno::ESRCH), Err(Errno::EACCES), Err(Errno::EINVAL), Err(Errno::EIO)] {
            assert_eq!(darwin_group_probe(result, || panic!("only EPERM may request enumeration")), result);
        }
    }

    #[test]
    fn darwin_group_enumeration_requires_a_complete_successful_pid_list() {
        let mut buffer = [0; DARWIN_GROUP_SLOTS];
        buffer[..3].copy_from_slice(&[43, 41, 42]);
        assert_eq!(darwin_group_pids(12, 0, &buffer), Some(vec![41, 42, 43]));
        assert_eq!(darwin_group_pids(0, 0, &buffer), Some(vec![]));
        for returned in [-1, 1, 3, 13, 79, 80, 84] {
            assert!(darwin_group_pids(returned, 0, &buffer).is_none(), "malformed or saturated response {returned}");
        }
        for error in [1, 3, 5, 12, 22] {
            assert!(darwin_group_pids(0, error, &buffer).is_none(), "zero bytes with errno {error} is not absence");
            assert!(darwin_group_pids(12, error, &buffer).is_none());
        }
        assert!(darwin_group_pids(0, 0, &buffer[..19]).is_none(), "the capacity proof depends on the exact supplied buffer");
        for invalid in [[41, 0, 42], [41, -1, 42], [41, 42, 41]] {
            buffer[..3].copy_from_slice(&invalid);
            assert!(darwin_group_pids(12, 0, &buffer).is_none(), "invalid/duplicate PID {invalid:?}");
        }
    }

    #[test]
    fn darwin_group_status_requires_an_exact_zombie_identity() {
        let zombie = DarwinGroupMember { pid: 42, pgid: 41, status: 5, flags: 0, start_sec: 100, start_usec: 10 };
        assert_eq!(darwin_zombie_member(136, 42, 41, zombie.clone()), Some(zombie.clone()));
        for returned in [-1, 0, 135, 137] {
            assert!(darwin_zombie_member(returned, 42, 41, zombie.clone()).is_none(), "BSD info size {returned}");
        }
        for status in [0, 1, 2, 3, 4, 6, u32::MAX] {
            assert!(darwin_zombie_member(136, 42, 41, DarwinGroupMember { status, ..zombie.clone() }).is_none());
        }
        for member in [
            DarwinGroupMember { pid: 43, ..zombie.clone() },
            DarwinGroupMember { pgid: 43, ..zombie.clone() },
            DarwinGroupMember { start_sec: 0, ..zombie.clone() },
            DarwinGroupMember { start_usec: 1_000_000, ..zombie.clone() },
        ] {
            assert!(darwin_zombie_member(136, 42, 41, member).is_none());
        }
        assert!(darwin_zombie_member(136, -1, 41, zombie.clone()).is_none());
        assert!(darwin_zombie_member(136, 42, -1, zombie).is_none());
    }

    #[test]
    fn darwin_group_absence_requires_matching_complete_zombie_snapshots() {
        let zombie = DarwinGroupMember { pid: 42, pgid: 41, status: 5, flags: 0, start_sec: 100, start_usec: 10 };
        assert!(darwin_group_snapshots_stopped(|| Some(vec![]), |_| panic!("empty group has no member lookup")));
        assert!(darwin_group_snapshots_stopped(|| Some(vec![42]), |_| Some(zombie.clone())));
        assert!(!darwin_group_snapshots_stopped(|| None, |_| panic!("list errors cannot authorize member lookup")));
        assert!(!darwin_group_snapshots_stopped(|| Some(vec![42]), |_| None), "member errors cannot mean dead");
        for changed in [None, Some(vec![]), Some(vec![42, 43]), Some(vec![43])] {
            let mut lists = [Some(vec![42]), changed].into_iter();
            assert!(
                !darwin_group_snapshots_stopped(
                    || lists.next().unwrap(),
                    |pid| Some(DarwinGroupMember { pid: pid as u32, ..zombie.clone() })
                ),
                "fork, exit, failed second list or changed membership cannot prove a stable zombie-only group"
            );
        }
        for changed in [
            None,
            Some(DarwinGroupMember { start_sec: 101, ..zombie.clone() }),
            Some(DarwinGroupMember { start_usec: 11, ..zombie.clone() }),
        ] {
            let mut members = [Some(zombie.clone()), changed].into_iter();
            assert!(
                !darwin_group_snapshots_stopped(|| Some(vec![42]), |_| members.next().unwrap()),
                "PID reuse/lookup failure must fail closed"
            );
        }
        let mut members = [Some(zombie.clone()), None].into_iter();
        assert!(!darwin_group_snapshots_stopped(|| Some(vec![42, 43]), |_| members.next().unwrap()), "every enumerated member needs proof");
    }

    #[test]
    fn darwin_process_identity_preserves_argument_boundaries_and_excludes_environment() {
        let encode = |args: &[&str]| {
            let mut data = (args.len() as i32).to_ne_bytes().to_vec();
            data.extend_from_slice(b"/bin/sh\0\0\0");
            for arg in args {
                data.extend_from_slice(arg.as_bytes());
                data.push(0);
            }
            data.extend_from_slice(b"--resume\0fork\0");
            data
        };
        let wrapper = ["/bin/sh", "-c", r#""$@"; echo $? > "$C6_HELD_CODE""#, "sh", "/a path/claude-live", "--resume", "fork"];
        let data = encode(&wrapper);
        assert_eq!(darwin_procargs(&data).unwrap(), wrapper);
        assert!(claude_args_for(&darwin_procargs(&data).unwrap(), "fork"));
        let display = wrapper.join(" ");
        assert!(!claude_args_for(&display.split_whitespace().collect::<Vec<_>>(), "fork"), "ps display is not argv");
        assert!(!claude_args_for(&darwin_procargs(&encode(&["claude-live"])).unwrap(), "fork"), "environment is not argv");
        let empty = encode(&["claude-live", "", "--session-id", "fork"]);
        assert_eq!(darwin_procargs(&empty).unwrap(), ["claude-live", "", "--session-id", "fork"]);
        for length in 0..data.len() - b"--resume\0fork\0".len() {
            assert!(darwin_procargs(&data[..length]).is_none(), "truncated at {length}");
        }
        assert!(darwin_procargs(&0i32.to_ne_bytes()).is_none());
        assert!(darwin_procargs(&(-1i32).to_ne_bytes()).is_none());
    }

    #[test]
    fn darwin_fifo_identity_requires_open_vnode_device_inode_type_and_path() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::{MetadataExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let runtime = dir.path().join("runtime with\na newline");
        std::fs::create_dir(&runtime).unwrap();
        let fifo = runtime.join("in");
        nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).unwrap();
        let alias = dir.path().join("alias");
        symlink(&runtime, &alias).unwrap();
        let stat = std::fs::metadata(&fifo).unwrap();
        let (dev, ino, mode) = (stat.dev() as u32, stat.ino(), stat.mode() as u16);
        let size = DARWIN_VNODE_FDINFO_SIZE as i32;
        let path = |name: &Path| {
            let mut buffer = [0; DARWIN_VNODE_PATH_SIZE];
            let bytes = name.as_os_str().as_bytes();
            assert!(bytes.len() < buffer.len());
            buffer[..bytes.len()].copy_from_slice(bytes);
            buffer
        };
        let valid = path(&fifo);
        assert!(darwin_vnode_fifo(size, dev, ino, mode, &valid, &fifo));
        assert!(darwin_vnode_fifo(size, dev, ino, mode, &path(&alias.join("in")), &fifo), "canonical path accepts symlink aliases");
        assert!(darwin_vnode_fifo(size, dev, ino, mode, &valid, &alias.join("in")), "the expected path may be an alias too");
        assert!(darwin_vnode_fifo(size, dev, ino, mode & !0o777, &valid, &fifo), "FIFO type, not permissions, is authority");
        assert!(
            !darwin_vnode_fifo(size, dev.wrapping_add(1), ino, mode, &valid, &fifo),
            "same inode/path on a different open-vnode device is not authority"
        );
        assert!(!darwin_vnode_fifo(size, dev, ino.wrapping_add(1), mode, &valid, &fifo));
        assert!(!darwin_vnode_fifo(size, dev, ino, 0, &valid, &fifo), "open-vnode mode must prove FIFO type");
        let other = runtime.join("other");
        nix::unistd::mkfifo(&other, nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR).unwrap();
        assert!(!darwin_vnode_fifo(size, dev, ino, mode, &path(&other), &fifo), "matching vnode numbers still require the expected path");
        assert!(!darwin_vnode_fifo(size, dev, ino, mode, &path(&runtime.join("missing")), &fifo));
        for returned in [-1, 0, size - 1, size + 1] {
            assert!(!darwin_vnode_fifo(returned, dev, ino, mode, &valid, &fifo), "malformed response size {returned}");
        }
        for malformed in [&valid[..valid.len() - 1], &[0; DARWIN_VNODE_PATH_SIZE], &[b'/'; DARWIN_VNODE_PATH_SIZE]] {
            assert!(!darwin_vnode_fifo(size, dev, ino, mode, malformed, &fifo), "malformed kernel pathname");
        }
        std::fs::remove_file(&fifo).unwrap();
        std::fs::write(&fifo, []).unwrap();
        assert!(!darwin_vnode_fifo(size, dev, ino, mode, &valid, &fifo), "a replaced non-FIFO is not authority");
    }

    #[test]
    fn darwin_vnode_path_preserves_bytes_and_rejects_malformed_paths() {
        use std::os::unix::ffi::OsStrExt;
        // No filesystem operation: non-UTF-8 path bytes can be checked even
        // on a filesystem that refuses to create such filenames.
        let raw = b"/runtime\xff/with\na newline/in";
        let mut path = [0; DARWIN_VNODE_PATH_SIZE];
        path[..raw.len()].copy_from_slice(raw);
        assert_eq!(darwin_vnode_path(&path).unwrap().as_os_str().as_bytes(), raw);
        assert!(darwin_vnode_path(&path[..path.len() - 1]).is_none());
        assert!(darwin_vnode_path(&[0; DARWIN_VNODE_PATH_SIZE]).is_none());
        assert!(darwin_vnode_path(&[b'/'; DARWIN_VNODE_PATH_SIZE]).is_none());
        path[0] = b'r';
        assert!(darwin_vnode_path(&path).is_none(), "kernel path must be absolute");
    }

    #[tokio::test]
    async fn held_wrapper_process_identity_survives_spaces_in_the_program_path() {
        let dir = tempfile::Builder::new().prefix("held runtime ").tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "fork".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        c6_testkit::eventually("the wrapper's exact argv to prove ownership", async || is_claude_for(pg.as_raw(), "fork").then_some(()))
            .await;
        assert!(!is_claude_for(pg.as_raw(), "for"));
        // This tests argv ownership, not the bounded production stop's
        // latency. Keep its ownership-checked cleanup, but wait for the
        // entire group's death before replacement. A live member after
        // kill's one-second phase must still block it; a group that was
        // never stopped will still fail the fixture's shared hang deadline.
        p.kill().await;
        c6_testkit::eventually("the identity fixture's whole group to confirm absence", async || {
            matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
        p.close_for_replacement().await.unwrap();
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn held_cleanup_confirms_keeper_stop_and_accepts_already_absent_group() {
        if !c6_testkit::have("python3") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = script(
            dir.path(),
            "claude-pin",
            r#"#!/usr/bin/env python3
import signal
from pathlib import Path
def interrupted(signum, frame):
    keeper = Path('keeper-pid').read_text()
    status = Path('/proc/' + keeper + '/status').read_text()
    state = next(line.split()[1] for line in status.splitlines() if line.startswith('State:'))
    Path('interrupted-state.tmp').write_text(state)
    Path('interrupted-state.tmp').replace('interrupted-state')
    raise SystemExit(0)
signal.signal(signal.SIGINT, interrupted)
Path('cli-ready').touch()
while True:
    signal.pause()
"#,
        );
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "fork".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        let record = held.join("fork");
        std::fs::write(dir.path().join("keeper-pid"), keeper.to_string()).unwrap();
        c6_testkit::eventually("fixture CLI and FIFO keeper readiness", async || {
            (dir.path().join("cli-ready").exists() && keeper_holds_fifo(keeper, pg, &record)).then_some(())
        })
        .await;
        assert!(!keeper_stopped(keeper), "an open FIFO alone is not an observed stop");
        pin_held_keeper(keeper, pg, &record).await.unwrap();
        assert!(keeper_stopped(keeper) && keeper_holds_fifo(keeper, pg, &record));
        // Freeze only the freshly verified fixture wrapper, not its group.
        // Its CLI can handle SIGINT, but the wrapper cannot exit during the
        // first poll of cleanup. Reuse the stopped-state reader for its PID.
        assert!(is_claude_for(pg.as_raw(), "fork"));
        nix::sys::signal::kill(pg, Signal::SIGSTOP).unwrap();
        c6_testkit::eventually("the owned fixture wrapper to confirm its stop", async || {
            (keeper_stopped(pg) && is_claude_for(pg.as_raw(), "fork")).then_some(())
        })
        .await;
        let stop = stop_held_group(pg, keeper, &record, "fork");
        tokio::pin!(stop);
        // Keeper already stopped, wrapper confirmed alive and frozen: this
        // single poll sends SIGINT and waits in grace. Do not poll cleanup
        // again until fixture teardown proves whole-group absence.
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(stop.as_mut(), cx).is_pending(), "cleanup must wait while the owned wrapper is frozen");
            std::task::Poll::Ready(())
        })
        .await;
        c6_testkit::eventually("the CLI to observe the group interrupt", async || {
            dir.path().join("interrupted-state").exists().then_some(())
        })
        .await;
        assert_eq!(std::fs::read_to_string(dir.path().join("interrupted-state")).unwrap(), "T");
        // Let the wrapper reap its CLI and reap the owned wrapper ourselves;
        // only the fixture's stopped keeper remains to be killed and reaped.
        assert!(keeper_stopped(pg) && is_claude_for(pg.as_raw(), "fork"));
        nix::sys::signal::kill(pg, Signal::SIGCONT).unwrap();
        c6_testkit::within("the fixture wrapper to exit after its CLI", p.child.as_mut().unwrap().wait()).await.unwrap();
        assert!(keeper_stopped(keeper) && keeper_holds_fifo(keeper, pg, &record));
        // Fresh FIFO proof, not saved IDs, authorizes this fixture-only kill.
        killpg(pg, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("the fixture's entire group to be reaped", async || {
            matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
        assert!(!keeper_holds_fifo(keeper, pg, &record));
        stop.await.unwrap();
    }

    #[tokio::test]
    async fn held_keeper_retains_fifo_ownership_through_group_interrupt() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = script(
            dir.path(),
            "claude-interrupt",
            "#!/bin/sh\ntrap 'printf interrupted > interrupted; exit 0' INT\nprintf ready > ready\nwhile :; do read -r line || exit 0; done\n",
        );
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "fork".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        let record = held.join("fork");
        c6_testkit::eventually("the CLI trap and FIFO keeper to be ready", async || {
            (dir.path().join("ready").exists() && keeper_holds_fifo(keeper, pg, &record)).then_some(())
        })
        .await;
        pin_held_keeper(keeper, pg, &record).await.unwrap();
        killpg(pg, Signal::SIGINT).unwrap();
        c6_testkit::eventually("the CLI to acknowledge the group interrupt", async || {
            dir.path().join("interrupted").exists().then_some(())
        })
        .await;
        c6_testkit::within("the interrupted CLI wrapper to exit", p.child.as_mut().unwrap().wait()).await.unwrap();
        assert!(keeper_stopped(keeper), "the keeper must remain pinned after the group interrupt");
        assert!(keeper_holds_fifo(keeper, pg, &record), "the pinned keeper must retain live FIFO authority after the leader exits");
        p.close_for_replacement().await.unwrap();
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
    }

    #[tokio::test]
    async fn rewind_cleanup_stops_owned_descendants_after_the_wrapper_exits() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
        let bin = live_claude(dir.path());
        let mut old = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "old".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let other = _cleanup
            .spawn(
                &held,
                "other",
                &bin,
                Launch { conversation: "other".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = old.pgid.unwrap();
        let keeper = old.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("fixture keeper owns its FIFO", async || keeper_holds_fifo(keeper, pg, &held.join("old")).then_some(()))
            .await;
        // Kill/reap only the wrapper created by this fixture, not its group.
        let mut wrapper = old.child.take().unwrap();
        wrapper.kill().await.unwrap();
        drop(old);
        assert!(killpg(pg, None).is_ok(), "the keeper/CLI still own the group");
        stop_held_for_rewind(&held, "s", &journal).await.unwrap();
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
        assert!(!held.join("old").exists());
        assert!(journal.claude_processes("s").await.unwrap().is_empty());
        assert!(killpg(other.pgid.unwrap(), None).is_ok(), "another session is untouched");
        other.close().await;
    }

    #[tokio::test]
    async fn replacement_accepts_an_already_released_absent_held_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "already-released".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("keeper ownership before ordinary runtime cleanup", async || {
            keeper_holds_fifo(keeper, pg, &held.join("already-released")).then_some(())
        })
        .await;
        // Reproduce turn()'s post-release state without an artificial zombie:
        // the entire group is absent and release_held removed its directory.
        p.kill().await;
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
        assert!(p.held.as_ref().unwrap().done);
        assert!(!held.join("already-released").exists());
        p.close_for_replacement().await.unwrap();
    }

    #[tokio::test]
    async fn a_retiring_held_record_is_cleanup_only_even_with_a_live_owner() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "retired".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        let record = held.join("retired");
        c6_testkit::eventually("positive live keeper ownership before marking retirement", async || {
            keeper_holds_fifo(keeper, pg, &record).then_some(())
        })
        .await;
        drop(p);
        assert!(!record.join("code").exists());
        let meta: HeldMeta = serde_json::from_slice(&std::fs::read(record.join("meta.json")).unwrap()).unwrap();
        assert!(held_group_owned(&meta, &record));
        std::fs::write(record.join("retiring"), []).unwrap();
        let adopted = Process::attach(&held, "retired", dir.path(), "opus", Arc::default(), None, None).await;
        assert!(adopted.is_none(), "a valid live owner is still cleanup-only after replacement begins");
        assert!(keeper_holds_fifo(keeper, pg, &record), "refusing adoption must not signal the keeper");
        assert!(killpg(pg, None).is_ok());
    }

    #[tokio::test]
    async fn replacement_tracking_failure_remains_a_fatal_error_not_an_absence_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let obs = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
        let bin = live_claude(dir.path());
        let p = _cleanup
            .spawn(
                &held,
                &obs.session_id,
                &bin,
                Launch { conversation: "journal-failure".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                Some(obs.clone()),
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let record = held.join("journal-failure");
        let metadata = std::fs::read(record.join("meta.json")).unwrap();
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", dir.path().join("journal.db").display())).await.unwrap();
        sqlx::query("DROP TABLE claude_processes").execute(&pool).await.unwrap();
        let error = p.close_for_replacement().await.unwrap_err();
        assert!(format!("{error:#}").contains("claude_processes"));
        assert!(!error.to_string().contains("replacement is blocked"), "database failure must not enter ordinary retirement waiting");
        assert_eq!(std::fs::read(record.join("meta.json")).unwrap(), metadata);
        assert!(!record.join("retiring").exists(), "durable tracking must precede retirement");
        assert!(killpg(pg, None).is_ok(), "failed tracking must not signal the runtime");
        pool.close().await;
    }

    #[tokio::test]
    async fn replacement_admission_serializes_rewind_publication_through_initial_writes() {
        for opened in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let obs = observer(dir.path(), Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()))).await;
            let reset = Reset {
                command_id: "explicit-rewind".into(),
                to_seq: 1,
                restore_files: false,
                session_id: "replacement".into(),
                fresh: true,
                withdrawn: Vec::new(),
                untouched: false,
                previous: None,
                failure: String::new(),
                retries: Vec::new(),
            };
            let cancel = CancellationToken::new();
            // Force publication into the FIFO mutex queue before admission.
            let blocker = obs.journal.claude_rewind_ownership.lock().await;
            let mut publication = std::pin::pin!(obs.journal.prepare_claude_rewind(&obs.session_id, &reset));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(publication.as_mut(), cx))).await.is_pending()
            );
            let mut admission = std::pin::pin!(replacement_admission(&obs.journal, &obs.session_id, &cancel));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(admission.as_mut(), cx))).await.is_pending()
            );
            drop(blocker);
            publication.await.unwrap();
            assert!(admission.await.unwrap().is_none(), "published Rewind must suppress stale resumed admission");

            // The reverse ordering must hold publication out through the
            // initial input writes, then release it BEFORE any model reply.
            let other = tempfile::tempdir().unwrap();
            let obs = observer(other.path(), Arc::new(c6_tools::SessionTools::new(other.path().to_owned()))).await;
            let bin =
                script(other.path(), "claude-admission", "#!/bin/sh\nwhile read -r line; do printf '%s\\n' \"$line\" >> admitted; done\n");
            // No observer on the process: track() and VecSink appends are
            // immediately ready, so its first poll reaches the held stdin
            // lock deterministically, for both opened receipt variants.
            let mut p = spawn(&bin, other.path(), "old-branch", false, None);
            let guard = replacement_admission(&obs.journal, &obs.session_id, &cancel).await.unwrap().unwrap();
            let mut publication = std::pin::pin!(obs.journal.prepare_claude_rewind(&obs.session_id, &reset));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(publication.as_mut(), cx))).await.is_pending()
            );
            assert!(obs.journal.claude_rewind(&obs.session_id).await.unwrap().is_none());
            let recorded = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = recorded.clone();
            let original = input("original", "REPLACEMENT_ADMISSION");
            if opened {
                sink.append(original.event()).await.unwrap();
                sink.append(session_event::Kind::TurnStarted(TurnStarted { turn: 7, ..Default::default() })).await.unwrap();
            }
            let more = tokio::sync::Notify::new();
            let feed = || Joining::default();
            let blocked_stdin = p.stdin.clone();
            let write_blocker = blocked_stdin.lock().await;
            let mut turn = Box::pin(p.turn_admitted(7, vec![original], opened, None, "opus", &sink, &feed, &more, &cancel, Some(guard)));
            assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(turn.as_mut(), cx))).await.is_pending());
            // Actively drive publication while the initial CLI write is
            // fixture-blocked. Dropping admission before send() would let
            // this finish, even though the CLI has received no input yet.
            assert!(
                tokio::time::timeout(Duration::from_secs(1), publication.as_mut()).await.is_err(),
                "Rewind publication must remain blocked until the initial input write completes"
            );
            assert!(obs.journal.claude_rewind(&obs.session_id).await.unwrap().is_none());
            assert!(!other.path().join("admitted").exists());
            drop(write_blocker);
            tokio::select! {
                result = &mut turn => panic!("no model response was emitted: {result:?}"),
                _ = c6_testkit::eventually("initial input admitted before releasing Rewind publication", async || {
                    std::fs::read_to_string(other.path().join("admitted")).ok().filter(|text| text.contains("REPLACEMENT_ADMISSION"))
                }) => {}
            }
            tokio::select! {
                result = &mut turn => panic!("the turn must not wait for model output while holding admission: {result:?}"),
                result = tokio::time::timeout(Duration::from_secs(3), publication) => {
                    result.expect("Rewind publication must not wait for the model response").unwrap();
                },
            }
            assert!(matches!(obs.journal.claude_rewind(&obs.session_id).await.unwrap(), Some((_, 0))));
            let events = recorded.0.lock().unwrap().clone();
            assert_eq!(events.iter().filter(|e| matches!(&e.kind, Some(session_event::Kind::User(_)))).count(), 1);
            assert_eq!(events.iter().filter(|e| matches!(&e.kind, Some(session_event::Kind::TurnStarted(t)) if t.turn == 7)).count(), 1);
            assert!(!events.iter().any(|e| matches!(&e.kind, Some(session_event::Kind::TurnEnded(_)))));
            drop(turn);
            p.stop().await;
        }
    }

    #[tokio::test]
    async fn held_replacement_requires_group_absence_and_preserves_live_records() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let launch = || Launch { conversation: "fork".into(), ..Default::default() };
        let p = _cleanup.spawn(&held, "s", &bin, launch(), false, dir.path(), "opus", Arc::default(), None, None).unwrap();
        let pg = p.pgid.unwrap();
        let path = held.join("fork/meta.json");
        let before = std::fs::read(&path).unwrap();
        assert!(_cleanup.spawn(&held, "s", &bin, launch(), true, dir.path(), "opus", Arc::default(), None, None).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before, "a live runtime's authority must not be overwritten");
        assert!(killpg(pg, None).is_ok());
        p.close_for_replacement().await.unwrap();
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
        let unknown = held.join("fork");
        std::fs::create_dir(&unknown).unwrap();
        assert!(_cleanup.spawn(&held, "s", &bin, launch(), true, dir.path(), "opus", Arc::default(), None, None).is_err());
        assert!(unknown.exists(), "an unconfirmed/corrupt record must not be discarded either");
        std::fs::remove_dir(unknown).unwrap();
        let replacement = _cleanup.spawn(&held, "s", &bin, launch(), true, dir.path(), "opus", Arc::default(), None, None).unwrap();
        replacement.close_for_replacement().await.unwrap();
    }

    #[tokio::test]
    async fn rewind_stop_without_a_ready_keeper_preserves_descendant_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "fork".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("owned fixture keeper readiness", async || keeper_holds_fifo(keeper, pg, &held.join("fork")).then_some(()))
            .await;
        let mut member = tokio::process::Command::new("sh")
            .args(["-c", "trap '' INT; echo ready > member-ready; exec sleep 300"])
            .current_dir(dir.path())
            .process_group(pg.as_raw())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        c6_testkit::eventually("fixture descendant ignores SIGINT", async || dir.path().join("member-ready").exists().then_some(())).await;
        // Only this fixture's verified keeper is stopped, never an arbitrary
        // persisted PID. The live wrapper still proves group ownership.
        nix::sys::signal::kill(keeper, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("fixture keeper to be reaped", async || nix::unistd::getpgid(Some(keeper)).is_err().then_some(())).await;
        p.stop_for_rewind().await.unwrap();
        if killpg(pg, None).is_ok() {
            assert!(held.join("fork/meta.json").exists(), "live descendants/zombies retain cleanup metadata");
        }
        let status = c6_testkit::within("the SIGINT-ignoring fixture child to be killed", member.wait()).await.unwrap();
        assert!(!status.success());
        let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
        stop_held_for_rewind(&held, "s", &journal).await.unwrap();
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
    }

    #[tokio::test]
    async fn rewind_cleanup_does_not_signal_a_reused_held_process_id() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
        let bin = live_claude(dir.path());
        let p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "fork".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let path = held.join("fork").join("meta.json");
        let mut meta: HeldMeta = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        p.close().await;
        let mut unrelated = tokio::process::Command::new("sleep").arg("300").process_group(0).kill_on_drop(true).spawn().unwrap();
        let pg = unrelated.id().unwrap() as i32;
        meta.pgid = pg;
        meta.keeper = pg;
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
        assert!(Process::attach(&held, "fork", dir.path(), "opus", Arc::default(), None, None).await.is_none());
        assert!(stop_held_for_rewind(&held, "s", &journal).await.is_err());
        assert!(unrelated.try_wait().unwrap().is_none(), "saved IDs are not signal authority");
        assert!(path.exists());
        assert_eq!(journal.claude_processes("s").await.unwrap(), vec![pg]);
        // This child handle, unlike the forged metadata, is fixture ownership.
        unrelated.kill().await.unwrap();
        stop_held_for_rewind(&held, "s", &journal).await.unwrap();
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn journal_retirement_observes_an_unowned_held_group_disappearing() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let record = held.join("old");
        let output_root = dir.path().join("output");
        std::fs::create_dir_all(&record).unwrap();
        std::fs::create_dir_all(&output_root).unwrap();
        let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
        // A gated stand-in for a PGID without recognizable ownership. The
        // record cannot authorize a signal; the fixture exits on its own.
        let bin = script(dir.path(), "unrelated", "#!/bin/sh\nprintf 'ready\\n'\nread -r release\n[ \"$release\" = quit ]\n");
        let mut child = tokio::process::Command::new(bin)
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pgid = child.id().unwrap() as i32;
        let mut ready = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        assert_eq!(c6_testkit::within("stand-in readiness", ready.next_line()).await.unwrap().as_deref(), Some("ready"));
        let meta = HeldMeta {
            session: "s".into(),
            conversation: "old".into(),
            launch: Launch { conversation: "old".into(), ..Default::default() },
            credential_revision: String::new(),
            managed_cli_auth: false,
            pgid,
            keeper: pgid,
            output_root: Some(output_root.clone()),
            token: None,
            keep_warm: None,
        };
        std::fs::write(record.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        assert!(!held_group_owned(&meta, &record));

        let mut retirement = std::pin::pin!(retire_after_journal_failure(&held, "s", &journal, None));
        tokio::select! {
            biased;
            result = &mut retirement => panic!("cleanup ended before the unowned group could disappear: {result:?}"),
            () = c6_testkit::eventually("held retirement marker", async || record.join("retiring").exists().then_some(())) => {}
        }
        assert!(child.try_wait().unwrap().is_none(), "cleanup must not signal the stand-in");
        assert_eq!(journal.claude_processes("s").await.unwrap(), vec![pgid]);
        assert!(record.join("meta.json").exists(), "a live group must keep the held record");
        child.stdin.take().unwrap().write_all(b"quit\n").await.unwrap();
        assert!(c6_testkit::within("stand-in to exit without a signal", child.wait()).await.unwrap().success());
        c6_testkit::within("retirement to confirm whole-group absence", retirement).await.unwrap();
        assert!(journal.claude_processes("s").await.unwrap().is_empty());
        assert!(!record.exists());
        assert!(!output_root.exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn journal_retirement_reaps_a_retained_wrapper_before_confirming_absence() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
        let bin = script(dir.path(), "claude", "#!/bin/sh\nread -r release\n[ \"$release\" = quit ]\n");
        let launch = Launch { conversation: "retained-wrapper".into(), ..Default::default() };
        let mut p = _cleanup.spawn(&held, "s", &bin, launch, false, dir.path(), "opus", Arc::default(), None, None).unwrap();
        let record = p.held.as_ref().unwrap().dir.clone();
        let keeper = p.held.as_ref().unwrap().keeper;
        let pg = p.pgid.unwrap();
        c6_testkit::eventually("held fixture keeper readiness", async || keeper_holds_fifo(keeper, pg, &record).then_some(())).await;
        // Simulate the loss of the keeper, retaining the actual wrapper
        // Child and open FIFO exactly as the recovering actor does.
        nix::sys::signal::kill(keeper, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("the independently reaped keeper to disappear", async || {
            (nix::sys::signal::kill(keeper, None) == Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
        p.stdin.lock().await.as_mut().unwrap().write_all(b"quit\n").await.unwrap();
        c6_testkit::eventually("the wrapper to exit without being reaped", async || held_leader_exited(pg).then_some(())).await;
        let meta: HeldMeta = serde_json::from_slice(&std::fs::read(record.join("meta.json")).unwrap()).unwrap();
        assert!(!held_group_owned(&meta, &record));
        assert_eq!(group_probe(pg), Ok(()), "the unreaped wrapper keeps its Linux PGID alive");
        assert!(retire_after_journal_failure(&held, "s", &journal, None).await.is_err());
        assert!(record.exists());
        assert_eq!(journal.claude_processes("s").await.unwrap(), vec![pg.as_raw()]);

        retire_after_journal_failure(&held, "s", &journal, Some(&mut p)).await.unwrap();
        assert!(p.child.is_some(), "reaping does not discard the owning runtime");
        assert_eq!(group_probe(pg), Err(nix::errno::Errno::ESRCH));
        assert!(!record.exists());
        assert!(journal.claude_processes("s").await.unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn journal_retirement_reaps_a_wrapper_that_exits_during_the_attempt() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let journal = crate::journal::Journal::open(&dir.path().join("journal.db")).await.unwrap();
        let bin = script(dir.path(), "claude", "#!/bin/sh\nread -r release\n[ \"$release\" = quit ]\n");
        let launch = Launch { conversation: "exits-during-retirement".into(), ..Default::default() };
        let mut p = _cleanup.spawn(&held, "s", &bin, launch, false, dir.path(), "opus", Arc::default(), None, None).unwrap();
        let record = p.held.as_ref().unwrap().dir.clone();
        let keeper = p.held.as_ref().unwrap().keeper;
        let pg = p.pgid.unwrap();
        let stdin = p.stdin.clone();
        c6_testkit::eventually("held fixture keeper readiness", async || keeper_holds_fifo(keeper, pg, &record).then_some(())).await;
        nix::sys::signal::kill(keeper, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("the independently reaped keeper to disappear", async || {
            (nix::sys::signal::kill(keeper, None) == Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
        let mut member = tokio::process::Command::new("/bin/sh")
            .args(["-c", r#"printf 'ready\n'; read -r release; [ "$release" = quit ]"#])
            .process_group(pg.as_raw())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut ready = BufReader::new(member.stdout.take().unwrap()).lines();
        assert_eq!(c6_testkit::within("remaining group member readiness", ready.next_line()).await.unwrap().as_deref(), Some("ready"));
        assert!(!held_leader_exited(pg));

        let mut retirement = std::pin::pin!(retire_after_journal_failure(&held, "s", &journal, Some(&mut p)));
        tokio::select! {
            biased;
            result = &mut retirement => panic!("retirement ended with a live group member: {result:?}"),
            () = async {
                c6_testkit::eventually("held retirement marker", async || record.join("retiring").exists().then_some(())).await;
                stdin.lock().await.as_mut().unwrap().write_all(b"quit\n").await.unwrap();
                c6_testkit::eventually("this retirement attempt to reap the wrapper", async || {
                    (nix::sys::signal::kill(pg, None) == Err(nix::errno::Errno::ESRCH)).then_some(())
                }).await;
                assert_eq!(group_probe(pg), Ok(()), "reaping the wrapper does not prove whole-group absence");
                assert_eq!(journal.claude_processes("s").await.unwrap(), vec![pg.as_raw()]);
                assert!(record.exists());
                member.stdin.take().unwrap().write_all(b"quit\n").await.unwrap();
                assert!(member.wait().await.unwrap().success());
            } => {}
        }
        c6_testkit::within("the same attempt to confirm whole-group absence", retirement).await.unwrap();
        assert!(!record.exists());
        assert!(journal.claude_processes("s").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rewind_transfers_only_unconfirmed_unrecorded_inputs_once() {
        let dir = tempfile::tempdir().unwrap();
        let bin = live_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "before", false, None);
        let cancel = CancellationToken::new();
        let confirmed = p.send_in_turn(input("confirmed", "first"), None, false, &cancel).await.unwrap();
        p.send_in_turn(input("waiting", "second"), None, false, &cancel).await.unwrap();
        p.send_in_turn(input("recorded", "already in journal"), None, true, &cancel).await.unwrap();
        let mut started = false;
        p.confirm(&confirmed, &mut started, &sink).await.unwrap();
        p.confirm(&confirmed, &mut started, &sink).await.unwrap();
        // Transfer before fallible shutdown, as reset_claude does.
        let waiting = p.take_unsent();
        assert_eq!(waiting.iter().map(|i| i.command_id.as_str()).collect::<Vec<_>>(), ["waiting"]);
        assert!(p.take_unsent().is_empty());
        p.stop_for_rewind().await.unwrap();
        let mut replacement = spawn(&bin, dir.path(), "after", false, None);
        assert_eq!(run(&mut replacement, 2, &waiting, &sink).await.reason, Some(TurnEndReason::Completed));
        {
            let events = vec_sink.0.lock().unwrap();
            let users = events
                .iter()
                .filter_map(|e| match &e.kind {
                    Some(session_event::Kind::User(u)) => Some(u.command_id.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(users, ["confirmed", "waiting"]);
        }
        replacement.close().await;
    }

    #[tokio::test]
    async fn held_missing_conversation_is_detected_before_exit_cleanup_removes_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = script(dir.path(), "claude", "#!/bin/sh\nread -r line\nprintf 'No conversation found\\n' >&2\nexit 1\n");
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "missing".into(), ..Default::default() },
                true,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let end = run(&mut p, 2, &[input("retry", "continue")], &sink).await;
        assert_eq!(end, TurnEnd { reason: None, alive: false, no_conversation: true, auth_failed: false });
    }

    #[tokio::test]
    async fn a_held_fixture_must_retain_its_writer_until_the_keeper_has_the_fifo() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin =
            script(dir.path(), "claude-fifo-lifetime", "#!/bin/sh\nwhile IFS= read -r line; do printf 'ack\\n'; done\nprintf 'eof\\n'\n");
        let p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "fifo-lifetime".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let record = held.join("fifo-lifetime");
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("the fixture keeper before removing its writer", async || {
            held_record_owned(&held, "fifo-lifetime").then_some(())
        })
        .await;
        // Deterministically model the startup gap before the keeper opens
        // the FIFO. Only the Process's writer now prevents native stdin EOF.
        nix::sys::signal::kill(keeper, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("the fixture keeper to be reaped", async || nix::unistd::getpgid(Some(keeper)).is_err().then_some(())).await;
        write_line(&p.stdin, &serde_json::json!({"type":"user"})).await.unwrap();
        c6_testkit::eventually("the native CLI to acknowledge input while Process retains its writer", async || {
            std::fs::read_to_string(record.join("out")).ok()?.contains("ack\n").then_some(())
        })
        .await;
        drop(p);
        c6_testkit::eventually("dropping the last FIFO writer to terminate the native CLI", async || {
            (record.join("code").is_file() && std::fs::read_to_string(record.join("out")).ok()?.contains("eof\n")).then_some(())
        })
        .await;
        c6_testkit::eventually("the EOF fixture's process group to disappear", async || {
            matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
    }

    #[tokio::test]
    async fn idle_wrapper_exit_waits_for_a_gated_keeper_before_releasing_held_state() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "gated-idle-exit".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let record = held.join("gated-idle-exit");
        let original = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("the original keeper before fixture handover", async || {
            keeper_holds_fifo(original, pg, &record).then_some(())
        })
        .await;

        // Substitute a real group member parked before opening fd 3. Once
        // released it execs the exact production keeper before opening the
        // FIFO, so no later exec can race stopped-state confirmation.
        let mut keeper = tokio::process::Command::new("/bin/sh")
            .arg("-c")
            .arg(r#"printf 'ready\n'; IFS= read -r gate || exit 1; exec /bin/sh -c "$1" "$0""#)
            .arg(record.join("in"))
            .arg(DARWIN_HELD_KEEPER_PROGRAM)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(pg.as_raw())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let keeper_pid = Pid::from_raw(keeper.id().unwrap() as i32);
        let mut gate = keeper.stdin.take().unwrap();
        let mut ready = BufReader::new(keeper.stdout.take().unwrap()).lines();
        assert_eq!(
            c6_testkit::within("the substitute keeper at its readiness gate", ready.next_line()).await.unwrap().as_deref(),
            Some("ready")
        );
        nix::sys::signal::kill(original, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("the original fixture keeper to be reaped", async || {
            nix::unistd::getpgid(Some(original)).is_err().then_some(())
        })
        .await;
        p.held.as_mut().unwrap().keeper = keeper_pid;
        let meta_path = record.join("meta.json");
        let mut meta: HeldMeta = serde_json::from_slice(&std::fs::read(&meta_path).unwrap()).unwrap();
        meta.keeper = keeper_pid.as_raw();
        std::fs::write(&meta_path, serde_json::to_vec(&meta).unwrap()).unwrap();

        // Only the wrapper dies: its keeper is alive but cannot yet prove
        // ownership. Exit cleanup must handle this startup window too.
        nix::sys::signal::kill(pg, Signal::SIGKILL).unwrap();
        c6_testkit::within("the idle wrapper to be reaped", p.wait_exit()).await;
        assert!(held_leader_exited(pg));
        assert!(!record.join("code").exists());
        assert!(killpg(pg, None).is_ok());
        assert!(!keeper_holds_fifo(keeper_pid, pg, &record));
        assert!(!held_group_owned(&meta, &record));

        let mut exited = Box::pin(p.exited());
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(exited.as_mut(), cx))).await.is_pending(),
            "idle exit must wait for keeper readiness instead of returning an unowned held record to adoption"
        );
        assert!(meta_path.exists(), "cleanup authority survives while keeper readiness is gated");
        gate.write_all(b"go\n").await.unwrap();
        // Production reaps its keeper concurrently too; on Linux its zombie
        // remains a group member until this child handle is waited.
        let (unsent, reaped) = tokio::join!(
            c6_testkit::within("idle exit to retire the newly ready keeper", exited),
            c6_testkit::within("the substitute keeper to be reaped", keeper.wait()),
        );
        assert!(unsent.is_empty());
        reaped.unwrap();
        c6_testkit::eventually("the exited runtime's whole group to disappear", async || {
            matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
        // Cleanup is bounded and may retain authority after an inspection
        // refusal. Recovery must release it once absence is freshly proven.
        assert!(Process::attach(&held, "gated-idle-exit", dir.path(), "opus", Arc::default(), None, None).await.is_none());
        assert!(!record.exists(), "idle exit releases metadata only after whole-group absence");
    }

    #[tokio::test]
    async fn a_dead_held_wrapper_without_code_is_cleaned_not_readopted() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let mut p = _cleanup
            .spawn(
                &held,
                "s",
                &bin,
                Launch { conversation: "dead-wrapper".into(), ..Default::default() },
                false,
                dir.path(),
                "opus",
                Arc::default(),
                None,
                None,
            )
            .unwrap();
        let pg = p.pgid.unwrap();
        let keeper = p.held.as_ref().unwrap().keeper;
        let record = held.join("dead-wrapper");
        c6_testkit::eventually("the held keeper to prove ownership before wrapper death", async || {
            keeper_holds_fifo(keeper, pg, &record).then_some(())
        })
        .await;
        use c6_proto::HeldProcessState::{Exited, Running};
        assert_eq!(held_liveness(&held).get("s"), Some(&Running));
        // Kill only the wrapper, bypassing its final exit-code write. The
        // heartbeat must detect exit before the owning child reaps it.
        nix::sys::signal::kill(pg, Signal::SIGKILL).unwrap();
        c6_testkit::eventually("the unreaped held leader to report exited", async || {
            (held_liveness(&held).get("s") == Some(&Exited)).then_some(())
        })
        .await;
        assert!(keeper_holds_fifo(keeper, pg, &record));
        c6_testkit::within("the dead held wrapper to be reaped", p.wait_exit()).await;
        assert!(held_leader_exited(pg));
        assert_eq!(held_liveness(&held).get("s"), Some(&Exited));
        assert!(!record.join("code").exists());
        assert!(keeper_holds_fifo(keeper, pg, &record), "leader death must not mean group absence");
        drop(p);

        let adopted = Process::attach(&held, "dead-wrapper", dir.path(), "opus", Arc::default(), None, None).await;
        assert!(adopted.is_none(), "a dead wrapper must be cleanup-only, not repeatedly re-adopted by its idle actor");
        c6_testkit::eventually("the freshly owned dead runtime's whole group to disappear", async || {
            matches!(group_probe(pg), Err(nix::errno::Errno::ESRCH)).then_some(())
        })
        .await;
        // If group absence arrived just after attach's bounded cleanup phase,
        // a later lookup may remove its retained record, but must never adopt.
        assert!(Process::attach(&held, "dead-wrapper", dir.path(), "opus", Arc::default(), None, None).await.is_none());
        assert!(!record.exists(), "confirmed group absence releases the held metadata");
    }

    #[tokio::test]
    async fn a_held_process_outlives_its_worker_and_is_taken_up() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        let _cleanup = SpawnedHeldFixtures::new();
        let bin = live_claude(dir.path());
        let launch = Launch { conversation: "conv-9".into(), ..Default::default() };
        let mut p = _cleanup.spawn(&held, "s-9", &bin, launch, false, dir.path(), "opus", Arc::default(), None, None).unwrap();
        let meta: Value = serde_json::from_slice(&std::fs::read(held.join("conv-9").join("meta.json")).unwrap()).unwrap();
        assert_eq!(meta["session"], "s-9");
        let pg = Pid::from_raw(meta["pgid"].as_i64().unwrap() as i32);
        let keeper = p.held.as_ref().unwrap().keeper;
        c6_testkit::eventually("the held fixture keeper to open its FIFO", async || {
            keeper_holds_fifo(keeper, pg, &held.join("conv-9")).then_some(())
        })
        .await;
        // The authoritative stream ID need not equal the launch/storage ID.
        // Keep the wrapper's paths stable, but persist the identity before
        // advancing its output offset so the next worker can find it.
        p.consumed(42, &serde_json::json!({"type":"system", "session_id":"actual-9"}));
        let (record, _) = Process::held_record(&held, "actual-9").unwrap().unwrap();
        assert_eq!(record, held.join("conv-9"));
        assert_eq!(std::fs::read_to_string(record.join("offset")).unwrap(), "42");
        drop(p);
        assert!(nix::sys::signal::kill(pg, None).is_ok(), "dropped, it goes on");
        assert_eq!(Process::held_sessions(&held), vec!["s-9".to_owned()]);
        let p = Process::attach(&held, "actual-9", dir.path(), "opus", Arc::default(), None, None).await.expect("taken up");
        p.close().await;
        c6_testkit::eventually("it ends", async || nix::sys::signal::kill(pg, None).is_err().then_some(())).await;
        assert!(!held.join("conv-9").exists(), "its folder goes with it");
        assert!(Process::attach(&held, "actual-9", dir.path(), "opus", Arc::default(), None, None).await.is_none());
    }

    /// What Claude Code says under a call of one of carbon6's MCP tools (its
    /// progress) is not one of its own subagents: no mirror session.
    #[tokio::test]
    async fn mcp_tool_calls_are_not_mirrored_as_subagents() {
        let dir = tempfile::tempdir().unwrap();
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut mapper = Mapper {
            turn: 1,
            scope: "s".into(),
            output_root: None,
            saw_output: false,
            result: None,
            interrupted: false,
            observer: Some(observer(dir.path(), tools).await),
            calls: HashMap::new(),
            main_calls: HashSet::new(),
            mcp_calls: HashSet::new(),
            children: HashMap::new(),
            backgrounded: HashSet::new(),
            task_calls: HashMap::new(),
            call_tasks: HashMap::new(),
            call_usage: HashMap::new(),
            per_call: false,
        };
        for line in [
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_m","name":"mcp__carbon6__Task","input":{"description":"Publish demo outputs","prompt":"p"}}]},"parent_tool_use_id":null}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"progress"}]},"parent_tool_use_id":"toolu_m"}"#,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_m","content":"done"}]},"parent_tool_use_id":null}"#,
        ] {
            mapper.handle(&serde_json::from_str(line).unwrap(), &sink).await.unwrap();
        }
        assert!(mapper.children.is_empty(), "no mirror for carbon6's own subagent");
        assert_eq!(kinds(&vec_sink), ["assistant", "tool_result"]);
    }

    #[tokio::test]
    async fn only_outstanding_main_turn_carbon6_blockers_qualify_for_auto_send_now() {
        let dir = tempfile::tempdir().unwrap();
        let bin = send_now_claude(dir.path());
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        let call = |id: &str, tool: &str, background: bool| serde_json::json!([{"type":"tool_use", "id":id, "name":tool, "input":{"run_in_background":background}}]);
        for tool in ["Bash", "Task", "mcp__carbon6__doc", "mcp__other__wait_for", "mcp__carbon6__SendMessage"] {
            p.mapper.note_calls(&call("other", tool, false), None);
            assert!(!p.mapper.blocked_on_carbon6(), "{tool}");
        }
        for tool in ["mcp__carbon6__Task", "mcp__carbon6__SendMessage"] {
            p.mapper.note_calls(&call("other", tool, true), None);
            assert!(!p.mapper.blocked_on_carbon6(), "background {tool}");
        }
        p.mapper.note_calls(&call("nested", "mcp__carbon6__wait_for", false), Some("native-child"));
        p.mapper.note_calls(&call("wait", "mcp__carbon6__wait_for", false), None);
        assert!(!p.mapper.blocked_on_carbon6(), "another parallel tool may hold the turn");
        for (id, blocked) in [("other", true), ("wait", false)] {
            let line =
                serde_json::json!({"type":"user", "message":{"content":[{"type":"tool_result", "tool_use_id":id, "content":"done"}]}});
            p.mapper.handle(&line, &sink).await.unwrap();
            assert_eq!(p.mapper.blocked_on_carbon6(), blocked);
        }
        p.close().await;
    }

    /// A stand-in `claude` for Send now. It records every line it reads
    /// (`stdin.txt`). Its first message starts a turn that waits on a
    /// foreground command (or `auto-tool.txt`'s MCP call); a message written
    /// then waits for a Send now,
    /// which it answers as the first message asks: `delivering` (the command
    /// goes to the background and the message joins the turn), `stopped`
    /// (only the turn stops; the message starts the next), or as an older
    /// Claude Code does (no `send_now` in its answer). `quick` just answers.
    fn send_now_claude(dir: &Path) -> PathBuf {
        script(
            dir,
            "claude-send-now",
            r#"#!/bin/sh
uuid_of() { printf '%s' "$1" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p'; }
req_of() { printf '%s' "$1" | sed -n 's/.*"request_id":"\([^"]*\)".*/\1/p'; }
echo_of() { printf '{"type":"user","isReplay":true,"uuid":"%s","message":{"role":"user","content":"echo"},"parent_tool_use_id":null}\n' "$1"; }
say() { printf '{"type":"assistant","message":{"content":[{"type":"text","text":"%s"}],"stop_reason":"end_turn"},"parent_tool_use_id":null}\n' "$1"; }
answer() { printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":%s}}\n' "$1" "$2"; }
init() { printf '%s\n' '{"type":"system","subtype":"init"}'; }
done_ok() { printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{}}'; }
stopped() { printf '%s\n' '{"type":"result","subtype":"error_during_execution","is_error":true,"usage":{}}'; }
tool_call() { printf '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_fg","name":"%s","input":{}}],"stop_reason":"tool_use"},"parent_tool_use_id":null}\n' "$1"; }
mode=""
waiting=""
tool=""
late=""
while read -r line; do
  printf '%s\n' "$line" >> stdin.txt
  case "$line" in
    *'"interrupt"'*)
      req=$(req_of "$line")
      case "$mode" in
        delivering)
          answer "$req" '{"still_queued":[],"send_now":"delivering"}'
          printf '%s\n' '{"type":"system","subtype":"task_updated","task_id":"fg1","patch":{"is_backgrounded":true}}'
          printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_fg","content":"Moved to the background."}]},"parent_tool_use_id":null}'
          echo_of "$waiting"
          say "Got it."
          done_ok;;
        stopped)
          answer "$req" '{"still_queued":["'"$waiting"'"],"send_now":"stopped"}'
          printf '%s\n' '{"type":"system","subtype":"task_notification","task_id":"fg1","status":"stopped"}'
          stopped
          init
          echo_of "$waiting"
          say "PING"
          done_ok;;
        *)
          answer "$req" '{"still_queued":["'"$waiting"'"]}'
          stopped
          init
          echo_of "$waiting"
          say "PING"
          done_ok;;
      esac
      continue;;
    *'"control_request"'*) continue;;
  esac
  if [ -n "$mode" ] && [ "$mode" != quick ]; then
    if [ "$mode" = queued ] && [ -n "$waiting" ]; then
      printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_fg","content":"Finished normally."}]},"parent_tool_use_id":null}'
      echo_of "$waiting"
      echo_of "$(uuid_of "$line")"
      say "Got both messages."
      done_ok
      continue
    fi
    waiting=$(uuid_of "$line")
    if [ "$late" = yes ]; then
      late=""
      tool_call "$tool"
    fi
    continue
  fi
  case "$line" in *delivering*) mode=delivering;; *stopped*) mode=stopped;; *quick*) mode=quick;; *queued*) mode=queued;; *) mode=old;; esac
  case "$line" in *late*) late=yes;; esac
  init
  echo_of "$(uuid_of "$line")"
  if [ "$mode" = quick ]; then
    say "Done."
    done_ok
    continue
  fi
  if [ -f auto-tool.txt ]; then
    tool=$(cat auto-tool.txt)
    if [ "$late" != yes ]; then tool_call "$tool"; else say "About to call the tool."; fi
    continue
  fi
  printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_fg","name":"Bash","input":{"command":"make"}}],"stop_reason":"tool_use"},"parent_tool_use_id":null}'
  printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"fg1","tool_use_id":"toolu_fg","description":"Long build","task_type":"local_bash","is_backgrounded":false}'
done
"#,
        )
    }

    /// The lines the stand-in read, as JSON.
    fn read_lines(dir: &Path) -> Vec<Value> {
        std::fs::read_to_string(dir.join("stdin.txt")).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect()
    }

    /// Joins a test turn as soon as the peer's first assistant event is logged.
    async fn joined_input_turn(p: &mut Process, first: &str, sink: &Arc<dyn EventSink>, vec_sink: &VecSink, next: PendingInput) -> TurnEnd {
        let queue = Mutex::new(Vec::new());
        let more = tokio::sync::Notify::new();
        let feed = || Joining { inputs: std::mem::take(&mut *queue.lock().unwrap()), now: Vec::new() };
        let cancel = CancellationToken::new();
        let turn = p.turn(1, vec![input("c1", first)], false, None, "opus", sink, &feed, &more, &cancel);
        let send = async {
            replied(vec_sink).await;
            queue.lock().unwrap().push(next);
            more.notify_one();
        };
        let (end, ()) = tokio::join!(turn, send);
        end.unwrap()
    }

    async fn send_now_turn(p: &mut Process, first: &str, sink: &Arc<dyn EventSink>, vec_sink: &VecSink, next: PendingInput) -> TurnEnd {
        joined_input_turn(p, first, sink, vec_sink, PendingInput { send_now: true, ..next }).await
    }

    #[tokio::test]
    async fn human_send_uses_send_now_during_blocking_carbon6_mcp_calls() {
        for (tool, first) in [
            ("mcp__carbon6__Task", "delivering"),
            // The peer emits this tool call only after reading the waiting
            // input: left as a normal Send, it would never reach the model.
            ("mcp__carbon6__wait_for", "delivering late"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("auto-tool.txt"), tool).unwrap();
            let bin = send_now_claude(dir.path());
            let vec_sink = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = vec_sink.clone();
            let mut p = spawn(&bin, dir.path(), "s", false, None);
            let end = tokio::time::timeout(
                Duration::from_secs(10),
                joined_input_turn(&mut p, first, &sink, &vec_sink, input("c2", "Steer the turn")),
            )
            .await
            .unwrap_or_else(|_| panic!("Send now never reached the peer for {tool}"));
            assert_eq!(end, TurnEnd { reason: Some(TurnEndReason::Completed), alive: true, no_conversation: false, auth_failed: false });
            let lines = read_lines(dir.path());
            assert_eq!(lines.len(), 3, "two inputs and one automatic control request: {lines:?}");
            assert_eq!(lines[1]["origin"], serde_json::json!({"kind":"human"}));
            assert_eq!(lines[2]["request"]["send_now"], true);
            assert_eq!(lines[2]["request"]["message_uuid"], lines[1]["uuid"]);
            {
                let events = vec_sink.0.lock().unwrap();
                let delivered =
                    events.iter().position(|e| matches!(&e.kind, Some(session_event::Kind::InputDelivered(d)) if d.command_id == "c2"));
                let confirmed = events.iter().position(|e| matches!(&e.kind, Some(session_event::Kind::User(u)) if u.command_id == "c2"));
                assert!(delivered.unwrap() < confirmed.unwrap(), "placement still requires confirmation");
            }
            p.close().await;
        }
    }

    #[tokio::test]
    async fn human_send_stays_queued_behind_other_claude_code_tools() {
        for tool in ["Bash", "mcp__other__wait_for", "mcp__carbon6__doc", "mcp__carbon6__SendMessage"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("auto-tool.txt"), tool).unwrap();
            let bin = send_now_claude(dir.path());
            let vec_sink = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = vec_sink.clone();
            let mut p = spawn(&bin, dir.path(), "s", false, None);
            let queue = Mutex::new(Vec::new());
            let more = tokio::sync::Notify::new();
            let feed = || Joining { inputs: std::mem::take(&mut *queue.lock().unwrap()), now: Vec::new() };
            let cancel = CancellationToken::new();
            let turn = p.turn(1, vec![input("c1", "queued")], false, None, "opus", &sink, &feed, &more, &cancel);
            let send = async {
                replied(&vec_sink).await;
                queue.lock().unwrap().push(input("c2", "Steer the turn"));
                more.notify_one();
                c6_testkit::eventually("the first joining input is written", async || {
                    vec_sink
                        .0
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|e| matches!(&e.kind, Some(session_event::Kind::InputDelivered(d)) if d.command_id == "c2"))
                        .then_some(())
                })
                .await;
                // The peer waits for this second input before emitting any
                // more stdout: the worker has an opportunity to auto-send
                // the first input while the tool is still holding the turn.
                queue.lock().unwrap().push(input("c3", "Release the fixture"));
                more.notify_one();
            };
            let (end, ()) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(turn, send) }).await.unwrap();
            assert_eq!(end.unwrap().reason, Some(TurnEndReason::Completed));
            let lines = read_lines(dir.path());
            assert_eq!(lines.len(), 3, "{tool}: only the three user inputs are written: {lines:?}");
            assert!(lines.iter().all(|v| v["type"] == "user"), "{tool}: no Send now control request: {lines:?}");
            assert_eq!(
                kinds(&vec_sink),
                [
                    "user",
                    "turn_started",
                    "assistant",
                    "input_delivered",
                    "input_delivered",
                    "tool_result",
                    "user",
                    "user",
                    "assistant",
                    "usage",
                    "turn_ended",
                ],
                "{tool}: neither message is placed before the tool result"
            );
            p.close().await;
        }
    }

    /// Send now writes your message (as a person's), then asks Claude Code
    /// to deliver that message now; "delivering": the foreground command
    /// goes to the background, the turn goes on with the message, and it
    /// isn't stopped.
    #[tokio::test]
    async fn send_now_delivers_into_the_running_turn() {
        let dir = tempfile::tempdir().unwrap();
        let bin = send_now_claude(dir.path());
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tools.background.set_sink(Some(tx));
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, Some(observer(dir.path(), tools.clone()).await));
        let end = send_now_turn(&mut p, "delivering", &sink, &vec_sink, input("c2", "PING now")).await;
        assert_eq!(end, TurnEnd { reason: Some(TurnEndReason::Completed), alive: true, no_conversation: false, auth_failed: false });
        assert_eq!(
            kinds(&vec_sink),
            ["user", "turn_started", "assistant", "input_delivered", "tool_result", "user", "assistant", "usage", "turn_ended"],
            "the message joins the turn, which isn't stopped"
        );
        assert!(!vec_sink.0.lock().unwrap().iter().any(|e| matches!(e.kind, Some(session_event::Kind::Error(_)))));
        let lines = read_lines(dir.path());
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert_eq!(lines[0]["origin"], serde_json::json!({"kind": "human"}), "your messages are a person's");
        assert_eq!((lines[1]["type"].as_str(), &lines[1]["origin"]), (Some("user"), &serde_json::json!({"kind": "human"})));
        let request = &lines[2]["request"];
        assert_eq!(lines[2]["type"], "control_request");
        assert_eq!((request["subtype"].as_str(), request["send_now"].as_bool()), (Some("interrupt"), Some(true)));
        assert_eq!(request["message_uuid"], lines[1]["uuid"], "it names the message just written");
        assert!(request.get("cancel_queued").is_none());
        // The command it moved is a background task now.
        let started = rx.try_recv().unwrap();
        assert_eq!((started.native_type.as_str(), started.foreground), ("local_bash", true));
        let moved = rx.try_recv().unwrap();
        assert_eq!((moved.id.as_str(), moved.state, moved.foreground), (started.id.as_str(), c6_tools::TaskState::Started, false));
        assert!(p.tasks_running(), "it runs on in the background");
        p.close().await;
    }

    #[tokio::test]
    async fn automation_sent_mid_turn_never_acquires_human_origin() {
        for api_origin in [Some(c6_proto::ApiMessageOrigin { token_name: "build-bot".into() }), Some(Default::default()), None] {
            let dir = tempfile::tempdir().unwrap();
            let bin = send_now_claude(dir.path());
            let vec_sink = Arc::new(VecSink::default());
            let sink: Arc<dyn EventSink> = vec_sink.clone();
            let mut p = spawn(&bin, dir.path(), "s", false, None);
            let next = PendingInput { api_origin: api_origin.clone(), human_origin: false, ..input("c2", "PING now") };
            let end = send_now_turn(&mut p, "delivering", &sink, &vec_sink, next).await;
            assert_eq!(end.reason, Some(TurnEndReason::Completed));
            let lines = read_lines(dir.path());
            assert_eq!(lines[0]["origin"], serde_json::json!({"kind": "human"}));
            assert!(lines[1].get("origin").is_none(), "automation must not be sent as a person: {:?}", lines[1]);
            let text = lines[1]["message"]["content"].as_str().expect("labelled text");
            let label = match &api_origin {
                Some(origin) if !origin.token_name.is_empty() => "Message sent via the API (token \"build-bot\"), not typed by the user:",
                Some(_) => "Message sent via the API, not typed by the user:",
                None => "Message sent by an automation, not typed by the user:",
            };
            assert_eq!(text, format!("{label}\nPING now"));
            assert_eq!(lines[2]["request"]["message_uuid"], lines[1]["uuid"], "Send now still targets the automation input");
            let events = vec_sink.0.lock().unwrap().clone();
            let message = events
                .iter()
                .find_map(|e| match &e.kind {
                    Some(session_event::Kind::User(u)) if u.command_id == "c2" => Some(u),
                    _ => None,
                })
                .expect("the delivered input is persisted");
            assert_eq!(message.api_origin, api_origin);
            assert!(!message.human_origin);
            assert!(message.origin_recorded);
            assert_eq!(message.text, "PING now", "the stored message is not rewritten with a model-only label");
            p.close().await;
        }
    }

    /// "stopped": Claude Code stopped only the turn, which ends interrupted
    /// (not failed); the message starts the next turn.
    #[tokio::test]
    async fn send_now_that_stops_the_turn_ends_it_interrupted() {
        let dir = tempfile::tempdir().unwrap();
        let bin = send_now_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let end = send_now_turn(&mut p, "stopped", &sink, &vec_sink, input("c2", "PING now")).await;
        assert_eq!(end, TurnEnd { reason: Some(TurnEndReason::Interrupted), alive: true, no_conversation: false, auth_failed: false });
        assert_eq!(kinds(&vec_sink), ["user", "turn_started", "assistant", "input_delivered", "usage", "turn_ended"], "not an error");
        // The next turn is the message's.
        assert!(idle_until_or_turn(&mut p, &sink, |_| false).await);
        assert_eq!(run(&mut p, 2, &[], &sink).await.reason, Some(TurnEndReason::Completed));
        let events = vec_sink.0.lock().unwrap().clone();
        let Some(session_event::Kind::User(u)) = &events[6].kind else { panic!("{:?}", events[6]) };
        assert_eq!((u.command_id.as_str(), u.text.as_str()), ("c2", "PING now"));
        p.close().await;
    }

    /// An older Claude Code answers without saying how it took Send now (it
    /// may have stopped the turn and its background agents): the turn ends
    /// interrupted, and the session says so, once.
    #[tokio::test]
    async fn an_older_claude_code_taking_send_now_as_stop_is_noted() {
        let dir = tempfile::tempdir().unwrap();
        let bin = send_now_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let end = send_now_turn(&mut p, "older", &sink, &vec_sink, input("c2", "PING now")).await;
        assert_eq!(end.reason, Some(TurnEndReason::Interrupted));
        let notices: Vec<c6_proto::Notice> = vec_sink
            .0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::Notice(n)) => Some(n.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(notices.len(), 1);
        assert!(notices[0].message.contains("background agents") && notices[0].quiet, "{:?}", notices[0]);
        assert!(!vec_sink.0.lock().unwrap().iter().any(|e| matches!(e.kind, Some(session_event::Kind::Error(_)))));
        p.close().await;
    }

    /// carbon6's notices aren't a person's messages: they carry no origin.
    #[tokio::test]
    async fn notices_are_not_marked_as_yours() {
        let dir = tempfile::tempdir().unwrap();
        let bin = send_now_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        let notices = [
            PendingInput { command: "task-notification".into(), ..input("task:bg1:finished", "quick: the build ended") },
            PendingInput {
                command: "session-message".into(),
                from_session_id: "0199-other".into(),
                ..input("m1", "quick: from another session")
            },
        ];
        for (turn, notice) in notices.into_iter().enumerate() {
            assert_eq!(run(&mut p, turn as u64 + 1, &[notice], &sink).await.reason, Some(TurnEndReason::Completed));
        }
        assert_eq!(run(&mut p, 3, &[input("c3", "quick: yours")], &sink).await.reason, Some(TurnEndReason::Completed));
        let lines = read_lines(dir.path());
        assert_eq!(lines.iter().map(|l| l.get("origin").is_some()).collect::<Vec<_>>(), [false, false, true]);
        assert!(lines.iter().all(|l| l["uuid"].is_string()), "each with its uuid");
        p.close().await;
    }

    #[tokio::test]
    async fn initial_automation_inputs_keep_their_label_and_never_get_human_origin() {
        let dir = tempfile::tempdir().unwrap();
        let bin = send_now_claude(dir.path());
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut p = spawn(&bin, dir.path(), "s", false, None);
        for (turn, api_origin, human_origin, label) in [
            (
                1,
                Some(c6_proto::ApiMessageOrigin { token_name: "ops-controller".into() }),
                false,
                "Message sent via the API (token \"ops-controller\"), not typed by the user:",
            ),
            (2, Some(Default::default()), false, "Message sent via the API, not typed by the user:"),
            (3, None, false, "Message sent by an automation, not typed by the user:"),
            (
                4,
                Some(c6_proto::ApiMessageOrigin { token_name: "ops-controller".into() }),
                true,
                "Message sent via the API (token \"ops-controller\"), not typed by the user:",
            ),
        ] {
            let next = PendingInput { api_origin, human_origin, ..input(&format!("c{turn}"), "quick: Continue.") };
            assert_eq!(run(&mut p, turn, &[next], &sink).await.reason, Some(TurnEndReason::Completed));
            let line = read_lines(dir.path()).pop().unwrap();
            assert!(line.get("origin").is_none(), "automation must not acquire a human marker: {line}");
            assert_eq!(line["message"]["content"], format!("{label}\nquick: Continue."));
        }
        p.close().await;
    }

    /// A foreground subagent or command Claude Code moves to the background
    /// (`task_updated` with `is_backgrounded`) is a background task from
    /// then on: the subagent's call returning doesn't end it, its task does.
    #[tokio::test]
    async fn a_task_moved_to_the_background_is_a_background_task() {
        let dir = tempfile::tempdir().unwrap();
        let tools = Arc::new(c6_tools::SessionTools::new(dir.path().to_owned()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tools.background.set_sink(Some(tx));
        let observer = observer(dir.path(), tools.clone()).await;
        let journal = observer.journal.clone();
        let vec_sink = Arc::new(VecSink::default());
        let sink: Arc<dyn EventSink> = vec_sink.clone();
        let mut mapper = Mapper {
            turn: 1,
            scope: "s".into(),
            output_root: None,
            saw_output: false,
            result: None,
            interrupted: false,
            observer: Some(observer),
            calls: HashMap::new(),
            main_calls: HashSet::new(),
            mcp_calls: HashSet::new(),
            children: HashMap::new(),
            backgrounded: HashSet::new(),
            task_calls: HashMap::new(),
            call_tasks: HashMap::new(),
            call_usage: HashMap::new(),
            per_call: false,
        };
        for line in [
            r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_a","name":"Agent","input":{"description":"review","prompt":"Review it."}},{"type":"tool_use","id":"toolu_b","name":"Bash","input":{"command":"make"}}]},"parent_tool_use_id":null}"#,
            r#"{"type":"system","subtype":"task_started","task_id":"a1","tool_use_id":"toolu_a","description":"review","task_type":"local_agent","is_backgrounded":false}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Reviewing."}]},"parent_tool_use_id":"toolu_a"}"#,
            r#"{"type":"system","subtype":"task_started","task_id":"b1","tool_use_id":"toolu_b","description":"make","task_type":"local_bash","is_backgrounded":false}"#,
            r#"{"type":"system","subtype":"task_updated","task_id":"a1","patch":{"is_backgrounded":true}}"#,
            r#"{"type":"system","subtype":"task_updated","task_id":"b1","patch":{"is_backgrounded":true}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"make continues in the background"}]},"parent_tool_use_id":"toolu_b"}"#,
            r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_a","content":"Moved to the background."},{"type":"tool_result","tool_use_id":"toolu_b","content":"Moved to the background."}]},"parent_tool_use_id":null}"#,
        ] {
            mapper.handle(&serde_json::from_str(line).unwrap(), &sink).await.unwrap();
        }
        let events: Vec<c6_tools::TaskEvent> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(
            events.iter().map(|e| (e.native_type.as_str(), e.foreground, e.state)).collect::<Vec<_>>(),
            [
                ("local_agent", true, c6_tools::TaskState::Started),
                ("local_bash", true, c6_tools::TaskState::Started),
                ("local_agent", false, c6_tools::TaskState::Started),
                ("local_bash", false, c6_tools::TaskState::Started),
            ],
            "each is reported again once it is in the background"
        );
        assert_eq!((&events[2].id, &events[3].id), (&events[0].id, &events[1].id), "the same tasks");
        assert_eq!(mapper.children.len(), 1, "only the local_agent task has a child session");
        let spawned: Vec<_> = vec_sink
            .0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::SubagentSpawned(s)) => Some(s.call_id.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(spawned, ["toolu_a"]);
        let child = mapper.children.get("toolu_a").expect("mirrored");
        assert!(child.open, "the subagent goes on after its call returns");
        let child_id = child.id.clone();
        mapper
            .handle(
                &serde_json::json!({"type":"system","subtype":"task_notification","task_id":"a1","tool_use_id":"toolu_a","status":"completed","summary":"Reviewed."}),
                &sink,
            )
            .await
            .unwrap();
        let (_, log) = journal.load_session(&child_id).await.unwrap().unwrap();
        let ends: Vec<i32> = log
            .iter()
            .filter_map(|e| match &e.kind {
                Some(session_event::Kind::TurnEnded(t)) => Some(t.reason),
                _ => None,
            })
            .collect();
        assert_eq!(ends, [TurnEndReason::Completed as i32], "it ends with its task");
    }
}
