//! Built-in agent tools and the `Tool` trait.

pub mod agents;
pub mod api_reference;
pub mod apps;
mod background;
pub use background::progress as process_progress;
mod bash;
pub mod batches;
pub mod browser;
pub mod capabilities;
mod files;
pub mod hooks;
pub mod kits;
pub mod knowledge;
pub mod memex;
pub mod memory;
pub mod messages;
mod names;
pub mod notify;
mod patch;
mod plan;
pub mod process;
pub mod profiles;
pub mod publish;
pub mod records;
pub mod remote;
mod search;
pub mod subscriptions;
pub mod templates;
pub mod updates;
mod util;
mod web;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use c6_llm::ToolSpec;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

pub use agents::{AgentDef, ConnectionInfo, ModelChoice, SendMessage, Skill, SkillTool, Subagents, Task, TaskGroup, TemplateInfo};
pub use background::{
    Background, BashOutput, CommandGuard, InspectOptions, KillShell, ShellOwner, TaskEvent, TaskInfo, TaskKind, TaskSink, TaskSnapshot,
    TaskState,
};
pub use bash::Bash;
pub use files::{Edit, Read, Write};
pub use hooks::Hooks;
pub use memory::{Forget, MemoryChange, MemoryLookup, MemorySink, Remember};
pub use names::{is_mcp_tool_name, tool_allowed};
pub use notify::{Notice, NoticeSink, Notify};
pub use patch::ApplyPatch;
pub use plan::Plan;
pub use profiles::tools_for;
pub use publish::{Publish, PublishSink, Published};
pub use search::{Glob, Grep};
pub use subscriptions::WaitFor;
pub use web::{SearchConfig, WebFetch, WebSearch};

/// Output kept inline for the model; the rest is elided from the middle.
pub const MAX_OUTPUT_CHARS: usize = 30_000;

/// Shell output kept inline: a build or test log stays in the conversation
/// and is sent again with every later call, so only its start and (mostly)
/// its end are kept; the whole of it goes to a file the agent can read.
pub const SHELL_INLINE_CHARS: usize = 12_000;
const SHELL_INLINE_HEAD: usize = 3_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Concurrency {
    /// Read-only; may run alongside other shared tools.
    Shared,
    /// Mutates state; runs alone, in the order the model issued it.
    Exclusive,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolOutput {
    pub exit_code: Option<i32>,
    pub log_path: Option<String>,
    pub content: String,
    pub is_error: bool,
    pub truncated: bool,
    /// Images for the model to see: (media type, bytes).
    pub images: Vec<(String, Vec<u8>)>,
}

/// Images larger than this are not shown to the model (providers refuse
/// them); the tool says so instead.
pub const MAX_IMAGE_BYTES: usize = 5 * 1024 * 1024;

impl ToolOutput {
    pub fn ok(content: impl Into<String>) -> Self {
        Self { content: content.into(), is_error: false, truncated: false, images: Vec::new(), exit_code: None, log_path: None }
    }

    pub fn err(content: impl Into<String>) -> Self {
        Self { content: content.into(), is_error: true, truncated: false, images: Vec::new(), exit_code: None, log_path: None }
    }

    /// Applies the inline size limit.
    pub fn limited(content: String, is_error: bool) -> Self {
        let (content, truncated) = util::truncate_middle(&content, MAX_OUTPUT_CHARS);
        Self { content, is_error, truncated, images: Vec::new(), exit_code: None, log_path: None }
    }

    /// Shell output: within [`SHELL_INLINE_CHARS`] as is; longer, its start
    /// and end inline, and all of it in a file (`saved`, when given) that the
    /// result names, so the agent can read or search the rest.
    pub fn shell(content: String, is_error: bool, saved: Option<&std::path::Path>) -> Self {
        let count = content.chars().count();
        if count <= SHELL_INLINE_CHARS {
            return Self {
                content,
                is_error,
                truncated: false,
                images: Vec::new(),
                exit_code: None,
                log_path: saved.map(|p| p.display().to_string()),
            };
        }
        let tail = SHELL_INLINE_CHARS - SHELL_INLINE_HEAD;
        let head: String = content.chars().take(SHELL_INLINE_HEAD).collect();
        let end: String = content.chars().skip(count - tail).collect();
        let omitted = count - SHELL_INLINE_CHARS;
        let note = match saved {
            Some(p) => format!(
                "… [{omitted} characters omitted; the whole output ({count} characters) is in {}: read or grep it rather than running the command again] …",
                p.display()
            ),
            None => format!("… [{omitted} characters omitted; rerun with grep, head or tail to see more] …"),
        };
        Self {
            content: format!("{head}\n\n{note}\n\n{end}"),
            is_error,
            truncated: true,
            images: Vec::new(),
            exit_code: None,
            log_path: saved.map(|p| p.display().to_string()),
        }
    }

    /// With an image for the model to see (PNG, JPEG, GIF or WebP).
    pub fn with_image(mut self, media_type: &str, data: Vec<u8>) -> Self {
        if data.len() > MAX_IMAGE_BYTES {
            self.content.push_str(&format!("\n(The image is {} KB, too large to show; make it smaller.)", data.len() / 1024));
        } else {
            self.images.push((media_type.to_owned(), data));
        }
        self
    }
}

/// A session's secrets, shared with its background tasks.
#[derive(Clone, Default)]
pub struct Secrets(Arc<Mutex<Vec<(String, String)>>>);

impl Secrets {
    pub fn env(&self) -> Vec<(String, String)> {
        self.0.lock().unwrap().clone()
    }

    /// A secret's value, if it applies to the session.
    pub fn get(&self, name: &str) -> Option<String> {
        self.0.lock().unwrap().iter().find(|(n, _)| n == name).map(|(_, v)| v.clone())
    }

    /// `text` with every secret's value replaced by `[secret:NAME]`.
    pub fn redact(&self, text: &str) -> String {
        let secrets = self.0.lock().unwrap();
        let mut out = text.to_owned();
        // Longest first, so a value containing another is replaced whole.
        let mut by_len: Vec<&(String, String)> = secrets.iter().filter(|(_, v)| v.len() >= 4).collect();
        by_len.sort_by_key(|(_, v)| std::cmp::Reverse(v.len()));
        for (name, value) in by_len {
            if out.contains(value.as_str()) {
                out = out.replace(value.as_str(), &format!("[secret:{name}]"));
            }
        }
        out
    }
}

/// Calls the head on the session's behalf (the memex tools use it).
#[async_trait]
pub trait HeadCaller: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String>;
}

/// State shared by every tool call in a session.
pub struct SessionTools {
    pub polling: Mutex<subscriptions::PollingDetector>,
    polling_note: Mutex<String>,
    cwd: Mutex<PathBuf>,
    pub background: Background,
    subagents: Mutex<Option<Arc<dyn Subagents>>>,
    delegation_messages: tokio::sync::watch::Sender<u64>,
    hooks: Mutex<Option<Arc<dyn Hooks>>>,
    /// Secrets: environment variables for shell commands, redacted from
    /// their output.
    secrets: Secrets,
    /// The machine the session works on over SSH, if not this one.
    ssh: Option<Arc<remote::SshHost>>,
    /// Where published files go (the session's log).
    publisher: Mutex<Option<PublishSink>>,
    /// Where memory changes go (the session's log, then the head).
    memory: Mutex<Option<MemorySink>>,
    incognito_dir: std::sync::OnceLock<PathBuf>,
    /// Where notices go (the session's log, then your channels).
    notices: Mutex<Option<NoticeSink>>,
    /// The session's web browser, started on first use.
    pub browser: browser::BrowserSlot,
    head: Mutex<Option<Arc<dyn HeadCaller>>>,
    batch_topology: Mutex<Option<(String, u64)>>,
    /// How many session messages led to what the agent is doing now
    /// (docs/background.md §6): a message it sends is one more.
    message_hops: std::sync::atomic::AtomicU32,
    /// Files read (or written) this session, with the mtime we saw. Writes to
    /// existing files require a prior read and an unchanged mtime, so the
    /// model never clobbers content it has not seen.
    seen: Mutex<HashMap<PathBuf, Option<i64>>>,
}

impl SessionTools {
    pub fn new(cwd: PathBuf) -> Self {
        Self::with_ssh(cwd, None)
    }

    /// A session on another machine (`cwd` is a folder there).
    pub fn with_ssh(cwd: PathBuf, ssh: Option<Arc<remote::SshHost>>) -> Self {
        let secrets = Secrets::default();
        Self {
            polling: Mutex::default(),
            polling_note: Mutex::new(subscriptions::POLLING_NOTE.into()),
            cwd: Mutex::new(cwd),
            seen: Mutex::default(),
            background: Background::with_secrets(secrets.clone(), ssh.clone()),
            subagents: Mutex::default(),
            delegation_messages: tokio::sync::watch::channel(0).0,
            hooks: Mutex::default(),
            secrets,
            ssh,
            publisher: Mutex::default(),
            memory: Mutex::default(),
            incognito_dir: std::sync::OnceLock::new(),
            notices: Mutex::default(),
            browser: Default::default(),
            head: Mutex::default(),
            batch_topology: Mutex::default(),
            message_hops: Default::default(),
        }
    }

    pub fn set_memory(&self, m: Option<MemorySink>) {
        *self.memory.lock().unwrap() = if self.incognito_dir.get().is_some() { None } else { m };
    }

    /// Install before exposing the tool context. Worker-owned artifacts are
    /// confined here; commands can still deliberately write in their workspace.
    pub fn set_incognito(&self, dir: PathBuf) {
        if self.incognito_dir.set(dir.clone()).is_ok() {
            self.set_memory(None);
            self.browser.set_profile(dir.join("browser"));
        }
    }

    pub(crate) fn incognito_dir(&self) -> Option<&std::path::Path> {
        self.incognito_dir.get().map(PathBuf::as_path)
    }

    pub async fn close_incognito(&self) {
        self.background.cancel_shell_contexts();
        for task in self.background.list().into_iter().filter(|task| task.running) {
            self.background.kill(&task.id);
        }
        self.browser.close().await;
    }

    /// Release foreground delegation waits without stopping their children.
    pub fn wake_delegations_for_message(&self) {
        self.delegation_messages.send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    pub(crate) fn delegation_messages(&self) -> tokio::sync::watch::Receiver<u64> {
        self.delegation_messages.subscribe()
    }

    pub fn set_polling_note(&self, note: String) {
        *self.polling_note.lock().unwrap() = note;
    }

    pub fn polling_note(&self) -> String {
        self.polling_note.lock().unwrap().clone()
    }

    pub fn memory(&self) -> Option<MemorySink> {
        self.memory.lock().unwrap().clone()
    }

    pub fn set_head(&self, h: Option<Arc<dyn HeadCaller>>) {
        *self.head.lock().unwrap() = h;
    }

    /// Runtime-applied topology, not an input to the batch tool.
    pub fn set_batch_topology(&self, topology: Option<(String, u64)>) {
        *self.batch_topology.lock().unwrap() = topology;
    }

    /// How many session messages led to the agent's current work.
    pub fn message_hops(&self) -> u32 {
        self.message_hops.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What the agent works on now came from a session message after
    /// `hops` of them (0: from you).
    pub fn set_message_hops(&self, hops: u32) {
        self.message_hops.store(hops, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn head(&self) -> Option<Arc<dyn HeadCaller>> {
        self.head.lock().unwrap().clone()
    }

    pub fn set_notices(&self, n: Option<NoticeSink>) {
        *self.notices.lock().unwrap() = n;
    }

    pub fn notices(&self) -> Option<NoticeSink> {
        self.notices.lock().unwrap().clone()
    }

    pub fn set_publisher(&self, p: Option<PublishSink>) {
        *self.publisher.lock().unwrap() = p;
    }

    pub fn publisher(&self) -> Option<PublishSink> {
        self.publisher.lock().unwrap().clone()
    }

    pub fn ssh(&self) -> Option<Arc<remote::SshHost>> {
        self.ssh.clone()
    }

    /// Reads a file (here or on the SSH target).
    pub(crate) async fn fs_read(&self, path: &Path) -> Result<Vec<u8>, String> {
        match &self.ssh {
            Some(h) => h.read(path).await,
            None => tokio::fs::read(path).await.map_err(|e| e.to_string()),
        }
    }

    /// Writes a file, creating its folder.
    pub(crate) async fn fs_write(&self, path: &Path, data: &[u8]) -> Result<(), String> {
        match &self.ssh {
            Some(h) => h.write(path, data).await,
            None => {
                if let Some(parent) = path.parent() {
                    tokio::fs::create_dir_all(parent).await.map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
                }
                tokio::fs::write(path, data).await.map_err(|e| e.to_string())
            }
        }
    }

    pub(crate) async fn fs_remove(&self, path: &Path) -> Result<(), String> {
        match &self.ssh {
            Some(h) => h.remove(path).await,
            None => tokio::fs::remove_file(path).await.map_err(|e| e.to_string()),
        }
    }

    /// What is at `path`, and its modification time.
    pub(crate) async fn fs_stat(&self, path: &Path) -> (remote::Kind, Option<i64>) {
        match &self.ssh {
            Some(h) => h.stat(path).await.unwrap_or((remote::Kind::Missing, None)),
            None => match tokio::fs::metadata(path).await {
                Err(_) => (remote::Kind::Missing, None),
                Ok(m) => {
                    let mtime = m.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map(|d| d.as_nanos() as i64);
                    (if m.is_dir() { remote::Kind::Dir } else { remote::Kind::File }, mtime)
                }
            },
        }
    }

    /// Sets the secrets shell commands get: (environment variable, value).
    pub fn set_secrets(&self, secrets: Vec<(String, String)>) {
        *self.secrets.0.lock().unwrap() = secrets;
    }

    /// Sets non-secret defaults for local command launches. These values are
    /// not redacted; session secrets with the same name take precedence.
    /// Local defaults are not forwarded to SSH shells.
    pub fn set_command_env(&self, env: Vec<(String, String)>) {
        self.background.set_command_env(env);
    }

    /// Non-secret launch defaults only, without session secret overrides.
    pub fn command_defaults(&self) -> Vec<(String, String)> {
        self.background.command_defaults()
    }

    /// Command defaults merged with the session's secrets (secrets win).
    /// Unlike `secrets()`, this is for launching commands, not redaction.
    pub fn command_env(&self) -> Vec<(String, String)> {
        self.background.command_env()
    }

    pub fn secrets(&self) -> &Secrets {
        &self.secrets
    }

    /// Sets the hooks run around this session's tool calls.
    pub fn set_hooks(&self, h: Option<Arc<dyn Hooks>>) {
        *self.hooks.lock().unwrap() = h;
    }

    pub fn hooks(&self) -> Option<Arc<dyn Hooks>> {
        self.hooks.lock().unwrap().clone()
    }

    /// Whether the session works on another machine (over SSH).
    pub fn is_remote(&self) -> bool {
        self.ssh.is_some()
    }

    pub fn cwd(&self) -> PathBuf {
        self.cwd.lock().unwrap().clone()
    }

    /// Sets who runs `Task` subagents for the current turn.
    pub fn set_subagents(&self, s: Option<Arc<dyn Subagents>>) {
        *self.subagents.lock().unwrap() = s;
    }

    pub fn subagents(&self) -> Option<Arc<dyn Subagents>> {
        self.subagents.lock().unwrap().clone()
    }

    pub(crate) fn set_cwd(&self, cwd: PathBuf) {
        *self.cwd.lock().unwrap() = cwd;
    }

    /// Install a new session workspace at a turn boundary. File observations
    /// from the old workspace cannot authorize writes in the new one.
    pub fn relocate(&self, cwd: PathBuf) {
        self.set_cwd(cwd);
        self.seen.lock().unwrap().clear();
    }

    /// Resolves a model-supplied path against the session's cwd (on the
    /// SSH target, `~` is the remote home).
    pub fn resolve(&self, path: &str) -> PathBuf {
        let home = match &self.ssh {
            Some(h) => Some(PathBuf::from(&h.home)),
            None => dirs::home_dir(),
        };
        let p = if let Some(rest) = path.strip_prefix("~/") {
            home.map(|h| h.join(rest)).unwrap_or_else(|| PathBuf::from(path))
        } else if path == "~" {
            home.unwrap_or_else(|| PathBuf::from(path))
        } else {
            PathBuf::from(path)
        };
        if p.is_absolute() { p } else { self.cwd().join(p) }
    }

    pub(crate) async fn mark_seen(&self, path: &Path) {
        let (_, mtime) = self.fs_stat(path).await;
        self.seen.lock().unwrap().insert(path.to_owned(), mtime);
    }

    /// Err with a message for the model if `path` exists but may not be
    /// overwritten yet.
    pub(crate) async fn check_writable(&self, path: &Path) -> Result<(), String> {
        let (kind, mtime) = self.fs_stat(path).await;
        if kind == remote::Kind::Missing {
            return Ok(());
        }
        match self.seen.lock().unwrap().get(path) {
            None => Err(format!("{} exists but has not been read in this session. Read it first.", path.display())),
            Some(seen) if *seen != mtime => {
                Err(format!("{} has changed on disk since it was last read. Read it again first.", path.display()))
            }
            Some(_) => Ok(()),
        }
    }
}

/// Receives streaming output (e.g. shell output) for live display.
pub type OutputSink = Arc<dyn Fn(&str) + Send + Sync>;

pub struct ToolCtx {
    pub session: Arc<SessionTools>,
    pub cancel: CancellationToken,
    pub output: OutputSink,
    /// The model's id for this call.
    pub call_id: String,
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    fn concurrency(&self) -> Concurrency;
    async fn call(&self, ctx: &ToolCtx, input: Value) -> ToolOutput;
}

/// The generic tool set (for models without a family-specific profile).
pub fn default_tools() -> Vec<Arc<dyn Tool>> {
    tools_for(c6_llm::ToolProfile::Generic)
}

pub(crate) fn parse_input<T: DeserializeOwned>(input: Value) -> Result<T, ToolOutput> {
    serde_json::from_value(input).map_err(|e| ToolOutput::err(format!("invalid input: {e}")))
}
