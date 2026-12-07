//! JSON types for the head's `/api/v1`, shared by `c6h` and the web UI.
//! Must stay wasm-compatible: no tokio, no std-only dependencies.

pub mod citations;
pub mod docs;
pub mod docs_archive;
pub mod labels;
pub mod lines;
pub mod machines;
pub mod marks;
pub mod project_contract;
pub mod projects;
pub mod prompts;
pub mod slides;
pub mod starts;
pub mod topology;
pub mod watchers;
pub mod work;
use serde::{Deserialize, Serialize};

/// How a queued notice makes progress. The head classifies durable reasons
/// (including older journals) before sending this state to clients.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum NoticeHoldReason {
    Collecting,
    Group,
    #[default]
    NeedsYou,
}

impl NoticeHoldReason {
    pub fn parse(reason: &str) -> Self {
        if reason.starts_with("merging ") || reason.starts_with("collecting reports") {
            Self::Collecting
        } else if reason.starts_with("waiting for group ")
            || (reason.starts_with("waiting for ") && reason.contains(" in group "))
            || reason.starts_with("The agent is waiting for its group ")
            || (reason.starts_with("group ") && reason.contains(" finished; waiting for "))
        {
            Self::Group
        } else {
            // Empty/unknown reasons, non-waking watchers, guards and recovery
            // must not promise an automatic wake that may never happen.
            Self::NeedsYou
        }
    }

    pub fn needs_you(self) -> bool {
        matches!(self, Self::NeedsYou)
    }
}

#[cfg(test)]
mod notice_hold_tests {
    use super::NoticeHoldReason;

    #[test]
    fn every_hold_is_either_automatic_or_needs_you() {
        for reason in [
            "merging reports",
            "merging 4 reports",
            "collecting reports, delivering in a few seconds",
            "waiting for group audit",
            "waiting for 5 of 5 in group audit (4 finished)",
            "The agent is waiting for its group audit: 4 of 5 finished; waiting for 1.",
            "group audit: 4 of 5 finished; waiting for 1 (Audit evidence)",
        ] {
            assert!(!NoticeHoldReason::parse(reason).needs_you(), "{reason}");
        }
        for reason in [
            "",
            "paused: no progress",
            "paused: relaunch guard",
            "paused: spending limit",
            "waiting for your next message",
            "recovery stuck",
            "a future unknown hold",
        ] {
            assert!(NoticeHoldReason::parse(reason).needs_you(), "{reason}");
        }
    }
}
pub use uuid::Uuid;

/// Timestamps are Unix milliseconds.
pub type UnixMs = i64;

/// Display only, for this head's user across realms and devices.
/// `GET/PUT /api/v1/settings/transcript`; never sent to models.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TranscriptSettings {
    /// Hidden by default; when shown, thinking starts expanded.
    #[serde(default)]
    pub show_thinking: bool,
    /// When transcript entries show their time (any entry's on hover).
    #[serde(default)]
    pub times: TranscriptTimes,
}

/// Which transcript entries show their time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum TranscriptTimes {
    /// Your messages and what arrives on its own (notices, messages from
    /// other sessions), with day and long-gap dividers.
    #[default]
    Exchanges,
    /// Every entry.
    All,
    /// None (on hover only).
    Off,
}

/// Session identity colour in tile bars; aspect marks keep their colours.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SessionBarColour {
    #[default]
    Tinted,
    DotOnly,
}

/// Display only, for this head's user across realms and devices.
/// `GET/PUT /api/v1/settings/session_bar`; does not change marks or interactions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionBarSettings {
    /// Preserve the current coloured stripe unless the user opts into dot-only colour.
    #[serde(default)]
    pub colour: SessionBarColour,
}

/// Non-destructive inspection of a background shell command, subagent or observed Claude Code task.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskSnapshot {
    pub task_id: String,
    /// "shell", "agent" or "claude_code" (observed, CLI-managed).
    pub kind: String,
    pub command: String,
    pub running: bool,
    /// None while running, or when the upstream runtime provides no numeric exit status.
    pub exit_code: Option<i32>,
    pub elapsed_ms: u64,
    pub stdin: TaskStream,
    pub stdout: TaskStream,
    pub stderr: TaskStream,
    /// Upstream combined output, when separate stdout/stderr are unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combined: Option<TaskStream>,
    /// Present only on request and when the worker can still inspect the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub introspection: Option<TaskIntrospection>,
}

/// Optional, on-demand additions to a task snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskInspectOptions {
    /// Include the process tree, where available.
    #[serde(default)]
    pub processes: bool,
    /// Include files discovered for this task.
    #[serde(default)]
    pub files: bool,
    /// Tail a discovered file. HTTP also accepts `tail_path` and `tail_lines`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<TaskTailRequest>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskTailRequest {
    pub path: String,
    /// Omit for the worker's default; the worker caps the number of lines and bytes read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lines: Option<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskIntrospection {
    pub processes: Vec<TaskProcess>,
    pub files: Vec<TaskFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<TaskTail>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskProcess {
    pub pid: i32,
    pub ppid: i32,
    pub command: String,
    pub elapsed_ms: u64,
    pub cpu_percent: f64,
    pub rss_bytes: u64,
    pub children: Vec<TaskProcess>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskFile {
    pub path: String,
    pub size: u64,
    pub modified_ms: Option<u64>,
    pub source: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskTail {
    pub path: String,
    pub text: String,
    pub truncated: bool,
}

/// Retained stream contents and the number of older bytes discarded.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskStream {
    pub text: String,
    pub dropped_bytes: u64,
    pub note: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkerStatus {
    Online,
    Offline,
    Revoked,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Worker {
    pub id: Uuid,
    pub name: String,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub version: Option<String>,
    pub status: WorkerStatus,
    pub enrolled_at: UnixMs,
    pub last_seen: Option<UnixMs>,
    pub connected_since: Option<UnixMs>,
    pub rtt_us: Option<u32>,
    /// Optional features of a connected worker, e.g. `claude_code`.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// "worker", or "memex" for the knowledge service (which runs no
    /// sessions); empty until it first connects.
    #[serde(default)]
    pub role: String,
    /// The realms it may run sessions for (empty: all).
    #[serde(default)]
    pub realms: Vec<String>,
    /// Your labels for it, which a template's pool picks by
    /// (docs/dev-starts.md §3).
    #[serde(default)]
    pub labels: Vec<String>,
    /// Recent critical disk pressure reported by the worker, without path details.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guardian_warning: Option<String>,
}

/// `PUT /api/v1/workers/{id}/labels`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WorkerLabelsIn {
    pub labels: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CreateEnrollment {
    /// Display name for the worker; defaults to its hostname.
    pub name: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Enrollment {
    pub token: String,
    pub expires_at: UnixMs,
}

/// Messages on `WS /api/v1/live`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LiveEvent {
    /// Full fleet snapshot; sent on connect and whenever anything changes.
    Workers { workers: Vec<Worker> },
    /// Full session list snapshot (not archived); same cadence.
    Sessions { sessions: Vec<Session> },
    /// A document changed (docs/docs.md §6): read it again.
    Doc { change: docs::DocChange },
    /// Every mark given (docs/marks.md); same cadence as the snapshots.
    Marks { marks: marks::Marks },
    /// What needs you may have changed (`GET /api/v1/attention`): read it
    /// again. At most one every half second.
    Attention,
}

pub mod cache;

// --- LLM connections --------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Connection {
    pub id: String,
    pub name: String,
    /// `openai_compat`, `openai`, `anthropic`, `chatgpt`, `claude_code`, or
    /// `pool` (docs/pools.md), or `alias` (a switchable API connection).
    pub kind: String,
    pub base_url: String,
    pub default_model: Option<String>,
    /// Context window in tokens; none means automatic.
    pub context_window: Option<u64>,
    pub has_api_key: bool,
    /// Whether a write-only Claude Code OAuth token is configured.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_oauth_token: bool,
    /// The connection passes a reasoning effort on to the model.
    #[serde(default)]
    pub supports_effort: bool,
    pub created_at: UnixMs,
    /// The realms whose sessions may use it (empty: all).
    #[serde(default)]
    pub realms: Vec<String>,
    /// A pool's members (docs/pools.md).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<PoolMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_target_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_target_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_switched_at: Option<UnixMs>,
    /// The model subagents of sessions on it run on when no routing rule or
    /// session setting names one (a cheaper one saves tokens); none: the
    /// session's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_model: Option<String>,
    /// Percent of the context window at which its sessions compact their
    /// conversation; none: the default (70).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_at: Option<u32>,
}

/// One usage window of a plan's limits (a Claude Code subscription's, a
/// ChatGPT plan's): how much of it is used and when it starts afresh.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct QuotaWindow {
    /// What the window is: "5h", "week", "week (Opus)", "overage"…
    pub name: String,
    /// Percent of it used, 0 to 100.
    pub used_percent: f64,
    /// When it starts afresh; none when the provider didn't say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<UnixMs>,
    /// "allowed", "warning" (near its limit) or "rejected" (used up), as
    /// the provider said; empty when it didn't.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    /// Observation time and provenance; absent in older saved snapshots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<QuotaOrigin>,
}

/// Where a plan snapshot was observed. Worker identity is supplied by the head.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct QuotaOrigin {
    pub source: String,
    pub observed_at: UnixMs,
    #[serde(default)]
    pub worker_id: String,
    #[serde(default)]
    pub worker_name: String,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub plan_type: Option<String>,
    /// Transient identity for conservative merging; never copied into the
    /// quota API or persisted quota history.
    #[serde(skip)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    pub email: Option<String>,
    /// Executable selected on the worker (manual override or discovered).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default)]
    pub command_from_shell: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub unmatched_reason: String,
}

/// Opt-in workers, by id (like session imports, but no session files are read).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CodexLimitsSettings {
    #[serde(default)]
    pub workers: Vec<String>,
    /// Optional absolute executable paths, by worker id. No arguments or
    /// shell expansion; absent/empty discovers Codex through the user's shell.
    #[serde(default)]
    pub commands: std::collections::BTreeMap<String, String>,
}

/// `quotas.codex.report`, carried by the existing JSON HeadCall protocol.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CodexLimitsReport {
    pub observed_at: UnixMs,
    pub account_id: Option<String>,
    pub plan_type: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub command_from_shell: bool,
    pub windows: Vec<CodexPlanWindow>,
    /// A bounded diagnostic, never stderr or credentials.
    #[serde(default)]
    pub error: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CodexPlanWindow {
    pub used_percent: f64,
    pub window_minutes: i64,
    /// Unix seconds.
    pub resets_at: Option<i64>,
}

/// A connection's plan limits, as last seen (docs/analytics.md, "Plan
/// limits"): from Claude Code's own reports as its sessions run, or read
/// from ChatGPT reply headers or an opted-in worker's local Codex.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ConnectionQuota {
    pub connection_id: String,
    /// "claude_code", "chatgpt" (headers/legacy endpoint), or "codex-cli".
    pub source: String,
    pub windows: Vec<QuotaWindow>,
    /// When they were last seen.
    pub updated_at: UnixMs,
    /// Why the last read failed (the windows are the last good ones).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<QuotaOrigin>,
}

impl ConnectionQuota {
    /// The window closest to its limit.
    pub fn tightest(&self) -> Option<&QuotaWindow> {
        self.windows.iter().max_by(|a, b| {
            let rank = |w: &QuotaWindow| if w.status == "rejected" { 1000.0 } else { w.used_percent };
            rank(a).total_cmp(&rank(b))
        })
    }
}

/// A pool's member: one of the other connections, and how many calls it
/// takes at once (docs/pools.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PoolMember {
    /// The connection (its id, or name).
    pub connection_id: String,
    /// Calls at once (1 to 64).
    pub slots: u32,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CreateConnection {
    /// `openai_compat` (default), `openai`, `anthropic`, `claude_code`
    /// (runs Claude Code on the worker), or `pool` (other
    /// connections, for what runs in the head: docs/pools.md), or `alias`
    /// (one switchable API account). ChatGPT connections are created by
    /// signing in instead.
    #[serde(default)]
    pub kind: Option<String>,
    pub name: String,
    #[serde(default)]
    pub base_url: String,
    pub api_key: Option<String>,
    /// Write-only; Claude Code only. An absent, null or empty value uses the worker's own sign-in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("writeOnly" = true)))]
    pub oauth_token: Option<String>,
    pub default_model: Option<String>,
    /// Context window in tokens (1,024 to 100,000,000); none or 0 means automatic.
    pub context_window: Option<u64>,
    /// A pool's members.
    #[serde(default)]
    pub members: Vec<PoolMember>,
    /// For kind `alias`, the ID of its first target. Its provider kind is fixed from then on.
    pub alias_target_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SwitchConnectionAlias {
    pub target_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ConnectionAliasChange {
    /// None for the initial target.
    pub previous_target_id: Option<String>,
    pub target_id: String,
    pub switched_at: UnixMs,
    pub changed_by: String,
}

/// `PATCH /api/v1/connections/{id}`: what changes (what is left out stays).
#[derive(Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct UpdateConnection {
    pub name: Option<String>,
    /// Write-only; Claude Code only. Omit or send null to keep it; send "" to clear it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(extend("writeOnly" = true)))]
    pub oauth_token: Option<String>,
    /// Context window in tokens; omitted or null leaves it unchanged, 0 restores automatic.
    pub context_window: Option<u64>,
    /// A pool's members, all of them.
    pub members: Option<Vec<PoolMember>>,
    /// Subagents' model when nothing else names one; "" restores the
    /// session's own. Omitted or null leaves it unchanged.
    #[serde(default)]
    pub subagent_model: Option<String>,
    /// Percent of the context window at which sessions compact (30 to 95);
    /// 0 restores the default. Omitted or null leaves it unchanged.
    #[serde(default)]
    pub compact_at: Option<u32>,
}

// --- Sessions ---------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    /// Created on the head; the worker has not started it yet.
    Starting,
    Idle,
    Running,
    /// The worker could not start it; see `Session::error`.
    Failed,
}

/// A session-list group's stable key and human-readable label.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionGroup {
    pub value: String,
    pub title: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Session {
    pub id: String,
    pub worker_id: Uuid,
    pub title: String,
    pub cwd: String,
    pub connection_id: String,
    pub model: String,
    pub status: SessionStatus,
    /// Archived sessions remain readable by id; unarchive before sending.
    #[serde(default)]
    pub archived: bool,
    /// A live, non-retained session. Archiving it erases it instead.
    #[serde(default)]
    pub incognito: bool,
    pub error: Option<String>,
    /// Cause of the current head-observed work loss, if any. This is not a
    /// worker event or a startup error; it clears when work resumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_loss: Option<String>,
    /// Current worker-reported dependency: background, schedule, user, or nothing.
    /// Empty when no current, ownership-fenced report is available.
    #[serde(default)]
    pub waiting_on: String,
    /// Next cache-warming request, in absolute Unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_warm_next_ms: Option<i64>,
    pub effort: Option<String>,
    /// Subagent sessions: the parent session and the Task call that ran it.
    #[serde(default)]
    pub parent_id: Option<String>,
    #[serde(default)]
    pub parent_call_id: Option<String>,
    /// Side chats: the parent event they branch from.
    #[serde(default)]
    pub fork_seq: Option<u64>,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
    pub last_seq: u64,
    /// Labels you attached.
    #[serde(default)]
    pub labels: Vec<String>,
    /// Automatic labels: worker:, repo:, folder: (absolute and ~/), model:,
    /// host:.
    #[serde(default)]
    pub auto_labels: Vec<String>,
    /// The machine it works on over SSH (through its worker), if not the
    /// worker itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh: Option<String>,
    /// A tool call is waiting for your approval.
    #[serde(default)]
    pub awaiting_approval: bool,
    /// At least one held notice needs a person rather than an automatic wake.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notices_need_you: bool,
    /// At least one notice is collecting or waiting on its automatic group.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notices_proceeding: bool,
    /// The current owner reports that automatic recovery stopped.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recovery_stuck: bool,
    /// The realm it runs in (docs/os.md §3).
    #[serde(default = "home_realm")]
    pub realm: String,
    /// Subagents: the named agent; empty for a general-purpose one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    /// How its last turn ended; none before one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_reason: Option<TurnEndReason>,
    /// Side chats and subagents: the top-level session of their tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_id: Option<String>,
    /// How many subagents in its tree are working now (top-level sessions).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub subagents_running: u32,
    /// How many descendant side chats are running, excluding subagents.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub side_chats_running: u32,
    /// Its background tasks running now that keep it showing as running
    /// (those that tell the agent when they end, and Claude Code's own).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tasks_running: u32,
    /// Its servers and watchers running now (background tasks started with
    /// notify: false): listed, but they don't keep it showing as running.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub servers_running: u32,
    /// A subagent of Claude Code's, mirrored from its stream: read-only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub observed: bool,
    /// A remote subagent: the template it was started from
    /// (docs/remote-subagents.md); empty for every other session.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub remote_template: String,
    /// It runs in the head itself (the assistant), not on a worker: there
    /// is no worker to be offline.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub on_head: bool,
    /// The app instance it acts as (docs/apps.md §5.3); empty: the realm.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub instance: String,
    /// Its mark (`marks.rs`: a colour, plain or in a pattern): the cue that
    /// tells its tiles apart. Picked when it starts; empty for sessions
    /// from before colours.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub colour: String,
    /// The open work it serves (its tree's top session's, for subagents and
    /// side chats), in the live list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<work::WorkTag>,
    /// Head-computed list grouping: work, project, topology, role, template,
    /// connection, model and realm, when known. The topology value is its ID,
    /// followed by U+001E and the role name when a role is known.
    /// Omitted outside the live list.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub grouping: std::collections::BTreeMap<String, SessionGroup>,
    /// The default for its subagents: a connection (empty: the session's),
    /// a model (empty: the session's) and an effort.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subagent_connection_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subagent_model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subagent_effort: String,
    /// Session-local defaults for Tasks in each topology role.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub topology_models: topology::RoleModels,
    /// Your follow-ups for it not sent yet (docs/capture.md §4).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub followups: u32,
    /// The goal it works toward (docs/goals.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<SessionGoal>,
    /// The schedule for periodic status messages (docs/status-updates.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updates: Option<SessionUpdates>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionUpdates {
    pub every_minutes: u32,
    pub next_due_at: UnixMs,
    /// When the head last queued a status request, not when it was answered.
    pub last_update_at: Option<UnixMs>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct UpdatesSet {
    #[cfg_attr(feature = "schema", schemars(range(min = 5, max = 720)))]
    pub every_minutes: u32,
}

/// A session's goal (docs/goals.md): after each turn a check decides
/// whether it is reached, needs you, or the session keeps going.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionGoal {
    /// What done looks like.
    pub text: String,
    /// active, paused, achieved, needs_you or stopped.
    pub state: String,
    /// Turns it has started toward the goal, and the most it may.
    pub turns: u32,
    pub max_turns: u32,
    /// When it stops trying (`max_hours` after it was set).
    pub deadline: UnixMs,
    /// The last check's reason, and what it said is left.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub why: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub left: String,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
}

/// `PUT /api/v1/sessions/{id}/goal`: sets (or replaces) its goal.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GoalSet {
    pub text: String,
    /// Default 20.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<u32>,
    /// Default 8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hours: Option<u32>,
}

/// `PATCH /api/v1/sessions/{id}/goal`: pause, resume (active) or stop it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GoalPatch {
    pub state: String,
}

/// A session's Keep going setting and the last idle check's status.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionIdle {
    /// Effective setting, including any topology default or session override.
    pub enabled: bool,
    pub state: String,
    pub why: String,
    pub left: String,
}

/// `PUT /api/v1/sessions/{id}/keep-going`: overrides the session's default.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SessionIdleSet {
    pub enabled: bool,
}

impl Session {
    /// Only roots appear in user-facing session lists and counts. Children
    /// (subagents and side chats) remain reachable through their parent.
    /// Archive is also a root action, applied to its entire tree.
    pub fn is_user_session(&self) -> bool {
        self.parent_id.is_none()
    }

    /// The session has an approval, held notice, stuck recovery, or unresolved loss that needs you.
    pub fn needs_you(&self) -> bool {
        self.awaiting_approval || self.notices_need_you || self.recovery_stuck || self.liveness_loss.is_some()
    }

    /// Overall activity for display, not the main turn's operational status.
    /// `needs_you` remains independent; starting and failed sessions
    /// keep their status even when descendants are active.
    pub fn display_status(&self) -> SessionStatus {
        match self.status {
            SessionStatus::Idle
                if self.notices_proceeding || self.side_chats_running > 0 || self.subagents_running > 0 || self.tasks_running > 0 =>
            {
                SessionStatus::Running
            }
            status => status,
        }
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn session_bar_settings_default_and_wire_round_trip() {
        let default = SessionBarSettings::default();
        assert_eq!(default.colour, SessionBarColour::Tinted);
        assert_eq!(serde_json::from_value::<SessionBarSettings>(json!({})).unwrap(), default);
        for (colour, wire) in [(SessionBarColour::Tinted, "tinted"), (SessionBarColour::DotOnly, "dot_only")] {
            let settings = SessionBarSettings { colour };
            let value = serde_json::to_value(settings).unwrap();
            assert_eq!(value, json!({"colour": wire}));
            assert_eq!(serde_json::from_value::<SessionBarSettings>(value).unwrap(), settings);
        }
        for invalid in [json!({"colour": "none"}), json!({"colour": true}), json!({"colour": null})] {
            assert!(serde_json::from_value::<SessionBarSettings>(invalid).is_err());
        }
    }

    #[cfg(feature = "schema")]
    #[test]
    fn session_bar_settings_schema_keeps_tinted_default() {
        let schema = serde_json::to_value(schemars::schema_for!(SessionBarSettings)).unwrap();
        assert_eq!(schema["properties"]["colour"]["default"], "tinted");
        assert_eq!(schema["$defs"]["SessionBarColour"]["enum"], json!(["tinted", "dot_only"]));
    }

    fn session() -> Session {
        // Older servers did not send activity counts or the other optional
        // fields. Keep that wire format readable.
        serde_json::from_value(json!({
            "id": "root", "worker_id": "00000000-0000-0000-0000-000000000000",
            "title": "root", "cwd": "/tmp", "connection_id": "c", "model": "m",
            "status": "idle", "error": null, "effort": null,
            "created_at": 0, "updated_at": 0, "last_seq": 0
        }))
        .unwrap()
    }

    #[test]
    fn session_activity_wire_defaults_and_round_trip() {
        let mut s = session();
        assert!(s.waiting_on.is_empty());
        assert_eq!(s.keep_warm_next_ms, None);
        assert_eq!(s.side_chats_running, 0);
        assert_eq!(s.subagents_running, 0);
        let wire = serde_json::to_value(&s).unwrap();
        assert!(wire.get("side_chats_running").is_none());
        assert!(wire.get("subagents_running").is_none());
        s.side_chats_running = 3;
        s.subagents_running = 2;
        s.waiting_on = "background".into();
        s.keep_warm_next_ms = Some(123_000);
        let wire = serde_json::to_value(&s).unwrap();
        assert_eq!(wire["side_chats_running"], 3);
        assert_eq!(serde_json::from_value::<Session>(wire).unwrap(), s);
    }

    #[test]
    fn only_roots_are_user_sessions() {
        let mut s = session();
        assert!(s.is_user_session());
        s.parent_id = Some("root".into());
        assert!(!s.is_user_session(), "side chats belong under their parent too");
        s.parent_call_id = Some("delegation".into());
        assert!(!s.is_user_session(), "internal subagents never count as sessions");
    }

    #[test]
    fn session_notice_flags_are_optional_and_distinguish_work_from_attention() {
        let mut s = session();
        assert!(!s.needs_you());
        assert!(!s.notices_proceeding);
        let wire = serde_json::to_value(&s).unwrap();
        assert!(wire.get("notices_need_you").is_none());
        assert!(wire.get("notices_proceeding").is_none());
        assert!(wire.get("recovery_stuck").is_none());
        s.recovery_stuck = true;
        assert!(s.needs_you());
        s.recovery_stuck = false;
        s.notices_proceeding = true;
        assert_eq!(s.display_status(), SessionStatus::Running);
        assert!(!s.needs_you());
        s.notices_need_you = true;
        assert!(s.needs_you());
        assert!(!s.awaiting_approval);
        let wire = serde_json::to_value(&s).unwrap();
        assert_eq!(wire["notices_need_you"], true);
        assert_eq!(wire["notices_proceeding"], true);
        assert_eq!(serde_json::from_value::<Session>(wire).unwrap(), s);
    }

    #[test]
    fn session_archived_wire_defaults_and_round_trip() {
        let mut s = session();
        assert!(!s.archived, "older servers omit archived");
        assert_eq!(serde_json::to_value(&s).unwrap()["archived"], false);
        s.archived = true;
        let wire = serde_json::to_value(&s).unwrap();
        assert_eq!(wire["archived"], true);
        assert_eq!(serde_json::from_value::<Session>(wire).unwrap(), s);
    }

    /// Background tasks that tell the agent keep an idle session showing as
    /// running; servers and watchers don't (docs/background.md §4).
    #[test]
    fn background_tasks_keep_an_idle_session_running() {
        let mut s = session();
        s.servers_running = 2;
        assert_eq!(s.display_status(), SessionStatus::Idle, "a server alone");
        s.tasks_running = 1;
        assert_eq!(s.display_status(), SessionStatus::Running);
        s.status = SessionStatus::Failed;
        assert_eq!(s.display_status(), SessionStatus::Failed, "a failed session stays failed");
    }

    #[test]
    fn session_display_status_preserves_main_turn_and_approval() {
        let mut s = session();
        for status in [SessionStatus::Idle, SessionStatus::Running, SessionStatus::Starting, SessionStatus::Failed] {
            for (side_chats, subagents) in [(0, 0), (2, 0), (0, 1), (2, 1)] {
                for awaiting in [false, true] {
                    s.status = status;
                    s.side_chats_running = side_chats;
                    s.subagents_running = subagents;
                    s.awaiting_approval = awaiting;
                    let expected =
                        if status == SessionStatus::Idle && side_chats + subagents > 0 { SessionStatus::Running } else { status };
                    assert_eq!(s.display_status(), expected);
                    assert_eq!(s.status, status);
                    assert_eq!(s.awaiting_approval, awaiting);
                }
            }
        }
    }

    #[cfg(feature = "schema")]
    #[test]
    fn session_activity_schema_is_optional() {
        let schema = serde_json::to_value(schemars::schema_for!(Session)).unwrap();
        let required = schema["required"].as_array().unwrap();
        assert!(!required.contains(&json!("side_chats_running")));
        assert_eq!(schema["properties"]["side_chats_running"]["type"], "integer");
        assert_eq!(schema["properties"]["side_chats_running"]["minimum"], 0);
    }
}

/// `PUT /api/v1/sessions/{id}/subagent-model`: the default connection,
/// model and effort for a session's future subagents. An empty choice
/// clears the selected default.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SetSubagentModel {
    /// Omitted: the session default. Otherwise, update only this Task role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// A connection id; empty: the session's.
    #[serde(default)]
    pub connection_id: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub effort: String,
}

/// Overrides for a subagent target. An empty choice removes a role override.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct SubagentModelChoice {
    pub connection_id: String,
    pub model: String,
    pub effort: String,
}

impl SubagentModelChoice {
    pub fn is_empty(&self) -> bool {
        self.connection_id.trim().is_empty() && self.model.trim().is_empty() && self.effort.trim().is_empty()
    }
}

/// The same connection catalog supplied to the selected worker's Task tool.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SubagentConnectionsQuery {
    pub worker_id: Uuid,
    #[serde(default)]
    pub realm: Option<String>,
    #[serde(default)]
    pub ssh: bool,
}

/// A connection a session's subagents may run on, as the worker is told
/// (`CreateSession.subagent_connections_json`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SubagentConnection {
    pub id: String,
    pub name: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub default_model: String,
}

/// Head-to-worker Task catalog. The plain list is the legacy wire format.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SubagentCatalog {
    WithRoleModels { connections: Vec<SubagentConnection>, role_models: topology::RoleModels },
    Connections(Vec<SubagentConnection>),
}

impl SubagentCatalog {
    pub fn new(connections: Vec<SubagentConnection>, role_models: topology::RoleModels) -> Self {
        if role_models.is_empty() { Self::Connections(connections) } else { Self::WithRoleModels { connections, role_models } }
    }

    pub fn into_parts(self) -> (Vec<SubagentConnection>, topology::RoleModels) {
        match self {
            Self::WithRoleModels { connections, role_models } => (connections, role_models),
            Self::Connections(connections) => (connections, topology::RoleModels::new()),
        }
    }
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

fn home_realm() -> String {
    "home".to_owned()
}

/// `GET /api/v1/settings/prompts`: a prompt carbon6 gives models, with its
/// default (docs/os.md §4.6).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PromptInfo {
    pub name: String,
    /// What it is for, and the placeholders it may use.
    pub description: String,
    pub body: String,
    pub default: String,
    /// Changed from the default (in a realm: set in the realm itself).
    pub edited: bool,
    /// In a realm, root's text it follows unless it sets its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherited: Option<String>,
}

/// `PUT /api/v1/settings/prompts/{name}`: an empty body (or the default's
/// text) returns the prompt to following the default.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PromptIn {
    pub body: String,
}

/// A collection: a typed table in a realm (docs/os.md §4.1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Collection {
    pub realm: String,
    pub name: String,
    pub description: String,
    /// A JSON Schema for its records' fields. Strict: fields it does not
    /// name are rejected.
    pub schema: serde_json::Value,
    pub schema_version: i64,
    /// Fields whose values are unique among its records.
    pub keys: Vec<String>,
    /// carbon6's own (configuration): not mirrored into the memex.
    pub system: bool,
    pub records: i64,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
    /// The app instance that owns it and alone writes it (docs/apps.md §6);
    /// empty: the realm's, written by anything in it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    /// What it says about itself, so any agent can use it (docs/apps.md §8).
    #[serde(default)]
    pub card: DataCard,
}

/// A collection's data card (docs/apps.md §8). With its schema's field
/// descriptions, what an agent that has never seen the app needs to use
/// its data, and to know what it may rely on.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DataCard {
    /// `published` (a contract: changing its schema incompatibly is a
    /// breaking change) or `internal` (readable, but may change without
    /// notice). Default: published.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stability: String,
    /// Where its records come from: inputs, and how they are derived.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sources: String,
    /// What stays true, in words ("a relationship's last contact is the
    /// date of its newest touchpoint").
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invariants: Vec<String>,
    /// How and how often it is updated.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub freshness: String,
    /// Filled in by the head: the owner's package version, and the
    /// operations that change it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operations: Vec<String>,
}

impl DataCard {
    pub fn is_empty(&self) -> bool {
        self.stability.is_empty() && self.sources.is_empty() && self.invariants.is_empty() && self.freshness.is_empty()
    }

    pub fn internal(&self) -> bool {
        self.stability == "internal"
    }
}

/// `POST /api/v1/collections` and `PATCH /api/v1/collections/{name}`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CollectionIn {
    /// Letters, digits, - and _ (creating only).
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    /// An object schema with properties. A new schema must accept every
    /// record already in the collection.
    #[serde(default)]
    pub schema: Option<serde_json::Value>,
    #[serde(default)]
    pub keys: Option<Vec<String>>,
    /// Its data card (docs/apps.md §8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card: Option<DataCard>,
    /// In a package: made as the realm's, not the app's, for what the app
    /// hands off (docs/apps.md §10): it stays, and anything in the realm
    /// writes it, when the app is gone.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub handoff: bool,
}

/// A record in a collection.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Record {
    pub id: String,
    pub realm: String,
    pub collection: String,
    pub fields: serde_json::Value,
    /// Memex things and items it links to (keys like client:acme, or item ids).
    pub links: Vec<String>,
    pub labels: Vec<String>,
    pub version: i64,
    /// you, session:<id>, trigger:<name> or token:<name>.
    pub created_by: String,
    pub updated_by: String,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
    /// What it was derived from: items (`item:<id>`) and records
    /// (`record:<collection>/<id>`), so any agent can check the evidence
    /// (docs/apps.md §8).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub derived_from: Vec<String>,
    /// Who wrote its current version: the app and package version, the
    /// session or operation (docs/apps.md §8).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub provenance: serde_json::Value,
}

/// `POST /api/v1/collections/{name}/records` and `PUT …/records/{id}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RecordIn {
    /// All its fields (a whole record, checked against the schema).
    pub fields: serde_json::Value,
    #[serde(default)]
    pub links: Option<Vec<String>>,
    #[serde(default)]
    pub labels: Option<Vec<String>>,
    /// Updating: the version you read. A newer one means someone else
    /// changed it since, and the write is refused.
    #[serde(default)]
    pub version: Option<i64>,
    /// What it was derived from (`item:<id>`, `record:<collection>/<id>`);
    /// updating without it keeps what it had.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derived_from: Option<Vec<String>>,
}

/// `POST /api/v1/collections/{name}/query`: which records, in what order.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RecordQuery {
    /// field → a value (equal), or an object of comparisons: $eq, $ne, $in,
    /// $nin, $gt, $gte, $lt, $lte, $contains (text, or an item of a list).
    #[serde(default, rename = "where")]
    pub filter: serde_json::Map<String, serde_json::Value>,
    /// Words anywhere in the record.
    #[serde(default)]
    pub text: String,
    /// A field, or -field for descending; also created_at and updated_at.
    /// Default: -updated_at.
    #[serde(default)]
    pub sort: String,
    /// Count the matching records per value of this field instead.
    #[serde(default)]
    pub group_by: String,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub offset: Option<u32>,
    /// A filter that must hold as well (a grant's on some records); set by
    /// the head, never taken from a request.
    #[serde(skip)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    pub within: serde_json::Map<String, serde_json::Value>,
}

/// An object the realm explorer shows (docs/explorer.md): a record, a
/// thing, a session…, by kind and id.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ExRef {
    /// collection, record, series, thing, item, fact, session, decision,
    /// trigger, grant, view, entry, secret, worker, connection, realm.
    pub kind: String,
    /// A record's id is <collection>/<id>; a settings entry's <list>/<name>.
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub sub: String,
    #[serde(default)]
    pub at: Option<UnixMs>,
}

/// One line of a realm's inventory.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ExEntry {
    /// data, knowledge, work, config, flow or infrastructure.
    pub group: String,
    /// What `GET …/list?section=` takes (e.g. collection:deals, things:person).
    pub section: String,
    pub label: String,
    pub count: i64,
    /// Entries inherited from root (settings lists).
    #[serde(default)]
    pub inherited: i64,
    #[serde(default)]
    pub changed_at: Option<UnixMs>,
    /// A page of carbon6 that owns it, when the explorer links out.
    #[serde(default)]
    pub link: Option<String>,
}

/// `GET /api/v1/realms/{id}/summary`: what a realm holds, and what needs
/// attention.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RealmSummary {
    pub realm: Realm,
    #[serde(default)]
    pub app: Option<AppInstall>,
    pub entries: Vec<ExEntry>,
    /// What needs attention, each with what it is about.
    pub health: Vec<ExRef>,
    /// Model spend this month, at today's prices.
    pub spend_month: f64,
    #[serde(default)]
    pub last_activity: Option<UnixMs>,
    /// Whether its knowledge could be read (a memex is connected).
    pub knowledge: bool,
}

/// Related objects, under a heading.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ExGroup {
    pub label: String,
    pub items: Vec<ExRef>,
    /// How many more there are than shown.
    #[serde(default)]
    pub more: i64,
}

/// `GET /api/v1/realms/{id}/object?kind=&id=`: one object and everything
/// connected to it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ExObject {
    pub kind: String,
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub sub: String,
    /// Text to show (Markdown): a document, a summary, a definition.
    #[serde(default)]
    pub body: String,
    /// Its fields, as label and value.
    #[serde(default)]
    pub fields: Vec<(String, String)>,
    /// The page of carbon6 where it is edited.
    #[serde(default)]
    pub open: Option<String>,
    pub connected: Vec<ExGroup>,
    /// The object as its own API returns it.
    #[serde(default)]
    pub data: serde_json::Value,
}

/// A package (docs/packages.md): an app (with a realm and its
/// configuration), a kit (software to build and the tools it offers), a
/// library (configuration added to the realms that require it), or more
/// than one. Written as `package` (or `app`, as packages were first written).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppPackage {
    /// Its name (lowercase letters, digits and -).
    #[serde(rename = "package", alias = "app")]
    pub app: String,
    /// A semantic version (1.2.3).
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub description: String,
    /// An app's realm (an app written with `app` gets its name); none: not
    /// an app.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub realm: String,
    /// Other packages it needs: name → version range (^1.2, ~1.2, >=1.0,
    /// 1.2.3, *).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub requires: std::collections::BTreeMap<String, String>,
    /// Everything it asks for, approved when it is installed.
    #[serde(default)]
    pub permissions: Permissions,
    /// The old name of the realm half of `permissions` (read, not written).
    #[serde(default, skip_serializing_if = "AppNeeds::is_empty")]
    pub needs: AppNeeds,
    /// An app's or a library's configuration.
    #[serde(default, skip_serializing_if = "AppContents::is_empty")]
    pub contents: AppContents,
    /// What an app offers to apps that require it.
    #[serde(default, skip_serializing_if = "Exports::is_empty")]
    pub exports: Exports,
    /// What its instances read in their realm, approved at install
    /// (docs/apps.md §5.2).
    #[serde(default, skip_serializing_if = "Reads::is_empty")]
    pub reads: Reads,
    /// The settings it lets you configure: a JSON Schema of an object
    /// (docs/apps.md §5.4).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub settings: serde_json::Value,
    /// The package this one is a fork of (docs/apps.md §5.6).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub forked_from: String,
    /// How anyone but the app changes what it owns (docs/apps.md §7).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operations: Vec<Operation>,
    /// The OAuth providers its kit jobs sign in with (docs/knowledge.md §6.2).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<OAuthProvider>,
    /// Which of carbon6's stores its accounts feed (`mail`, `calendar`,
    /// `contacts`): the mail client, the calendar and the contacts show
    /// them, and act through its operations (docs/knowledge.md §6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feeds: Vec<String>,
    /// Where its accounts' conversations open on the service's own web,
    /// for "Open in <service>" (a mail app's).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links: Option<AppLinks>,
    /// The labels its claims use, what each means, and the shared label
    /// it maps to (docs/apps.md §9.4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vocabulary: Vec<VocabularyEntry>,
    /// A kit's environment and tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kit: Option<KitPart>,
}

/// Where an app's conversations open on its service's web (`links`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppLinks {
    /// The service's name, as "Open in Gmail" says it.
    pub service: String,
    /// A mail thread's address (https), with `{account}` (the account's
    /// address), `{thread}`, `{message}` (the mailbox's ids for the latest
    /// message's thread and itself) and `{message_id}` (its Message-ID)
    /// filled in.
    #[serde(default)]
    pub thread: String,
}

/// Where a conversation opens on its service's own web.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Link {
    /// "Gmail", "Slack".
    pub service: String,
    pub url: String,
}

/// What a package asks for. For a realm: secrets to set, a worker of its
/// own, grants from other realms. For a kit's runs: files, network, CPU,
/// memory, time, and a shell.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Permissions {
    #[serde(default)]
    pub secrets: Vec<String>,
    /// "any" (default) or "dedicated".
    #[serde(default)]
    pub workers: String,
    #[serde(default)]
    pub grants: Vec<AppGrant>,
    /// Kit runs: "session" (the session's folder, read-write; default) or
    /// "session-ro".
    #[serde(default = "files_default")]
    pub files: String,
    /// Kit runs: "none" (default), "any", or "hosts" (only `hosts`).
    #[serde(default = "network_default")]
    pub network: String,
    #[serde(default = "cpus_default")]
    pub cpus: f64,
    #[serde(default = "memory_default")]
    pub memory_mb: u64,
    #[serde(default = "timeout_default")]
    pub timeout_s: u64,
    /// Whether agents may run any command in the kit.
    #[serde(default)]
    pub shell: bool,
    /// With network `hosts`: the only hosts its runs may reach (through an
    /// egress proxy; docs/knowledge.md §6.2), e.g. gmail.googleapis.com.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<String>,
}

fn files_default() -> String {
    "session".into()
}
fn network_default() -> String {
    "none".into()
}
fn cpus_default() -> f64 {
    1.0
}
fn memory_default() -> u64 {
    1024
}
fn timeout_default() -> u64 {
    120
}

impl Default for Permissions {
    fn default() -> Self {
        Self {
            secrets: Vec::new(),
            workers: String::new(),
            grants: Vec::new(),
            files: files_default(),
            network: network_default(),
            cpus: cpus_default(),
            memory_mb: memory_default(),
            timeout_s: timeout_default(),
            shell: false,
            hosts: Vec::new(),
        }
    }
}

/// An operation an app publishes (docs/apps.md §7): the way anyone but the
/// app changes what it owns. Exactly one of `write`, `template` and `kit`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Operation {
    /// Letters, digits, - and _.
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// A JSON Schema of its input (an object); the input is checked against it.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub input: serde_json::Value,
    /// A record written in one of the app's collections, mapped from the
    /// input; it runs at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<OperationWrite>,
    /// One of the app's templates, started as the app with the input as
    /// `{{input}}`, for changes that need judgment.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub template: String,
    /// A kit tool the app's package requires, run at once with arguments
    /// mapped from the input (docs/knowledge.md §6.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kit: Option<OperationKit>,
    /// `published` (a contract: changing its input incompatibly is a
    /// breaking change) or `internal`. Default: published.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stability: String,
}

/// An OAuth provider a package declares (docs/knowledge.md §6.2, #2): the
/// head runs the sign-in and keeps the refresh token; the app's kit jobs
/// get access tokens (`C6_ACCOUNTS`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OAuthProvider {
    /// Letters, digits and -.
    pub name: String,
    pub authorize_url: String,
    pub token_url: String,
    #[serde(default)]
    pub scopes: Vec<String>,
    /// Where to learn which account was connected (with the access token).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub userinfo_url: String,
    /// Its field naming the account (default: email). Without a userinfo
    /// address, a dotted path into the token response (`team.id`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub account_field: String,
    /// Its field with the account's display name (default: name), as
    /// `account_field`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name_field: String,
    /// Where the tokens are in the token response, if not at its top
    /// (`authed_user`: a user's token beside an app's).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token_path: String,
    /// The authorization parameter carrying the scopes (default: scope),
    /// and what joins them (default: a space).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope_param: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope_separator: String,
    /// The realm secrets holding your OAuth client's id and secret.
    pub client_id_secret: String,
    pub client_secret_secret: String,
    /// More authorization parameters (e.g. access_type: offline).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub params: std::collections::BTreeMap<String, String>,
}

/// An account connected for an app instance.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OAuthAccount {
    pub id: String,
    pub provider: String,
    pub account: String,
    #[serde(default)]
    pub name: String,
    pub added_at: UnixMs,
}

/// A write operation: `"$.path"` strings take the input's values, and
/// `{{$.path}}` inside text is replaced by them.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OperationWrite {
    pub collection: String,
    /// The record to change (`"$.record"`); none: a new record.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub id: serde_json::Value,
    /// The fields it sets (only these change).
    #[serde(default)]
    pub fields: serde_json::Map<String, serde_json::Value>,
    /// What the record must hold first: a filter as in queries.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub when: serde_json::Map<String, serde_json::Value>,
    /// Deletes the record instead.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delete: bool,
    /// What the record is derived from, mapped from the input: a list like
    /// `["item:{{$.email}}"]` (docs/apps.md §8).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub derived_from: serde_json::Value,
}

/// A kit operation's tool and its arguments, mapped from the input.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OperationKit {
    pub kit: String,
    pub tool: String,
    /// The tool's arguments, mapped from the input (they also go, with the
    /// input, to the run as `input.json`).
    #[serde(default)]
    pub args: serde_json::Map<String, serde_json::Value>,
    /// The app's collections the run reads, as `state/<name>.json`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state: Vec<String>,
}

/// `POST /api/v1/apps/{realm}/{instance}/operations/{name}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OperationCall {
    #[serde(default)]
    pub input: serde_json::Value,
}

/// What an app's instances read in their realm (docs/apps.md §5.2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Reads {
    /// Knowledge it reads: item kinds and things in the graph.
    #[serde(default, skip_serializing_if = "ReadItems::is_empty")]
    pub items: ReadItems,
    /// Collections it reads, by name, or `<instance>.*` for everything an
    /// instance owns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collections: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ReadItems {
    #[serde(default)]
    pub kinds: Vec<String>,
}

impl ReadItems {
    pub fn is_empty(&self) -> bool {
        self.kinds.is_empty()
    }
}

impl Reads {
    pub fn is_empty(&self) -> bool {
        self.items.is_empty() && self.collections.is_empty()
    }
}

/// What an app offers to apps that require it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Exports {
    /// Templates they may start (in this app's realm).
    #[serde(default)]
    pub templates: Vec<String>,
}

impl Exports {
    pub fn is_empty(&self) -> bool {
        self.templates.is_empty()
    }
}

/// A kit: how to build its environment, and the tools it offers.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct KitPart {
    #[serde(default)]
    pub build: KitBuild,
    /// A prebuilt image instead (registry/name@sha256:…), for remote
    /// registries later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(default)]
    pub tools: Vec<KitTool>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct KitBuild {
    /// Its Dockerfile, among the package's files. `kit:<name>` in it names
    /// a kit it requires.
    #[serde(default = "dockerfile_default")]
    pub dockerfile: String,
    /// The other files the build uses (paths among the package's files).
    #[serde(default)]
    pub files: Vec<String>,
}

fn dockerfile_default() -> String {
    "Dockerfile".into()
}

impl Default for KitBuild {
    fn default() -> Self {
        Self { dockerfile: dockerfile_default(), files: Vec::new() }
    }
}

/// A command a kit offers to agents.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct KitTool {
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// The command, with {arg} placeholders.
    pub command: Vec<String>,
    /// Its arguments: name → "path" (inside the session's folder) or
    /// "text".
    #[serde(default)]
    pub args: std::collections::BTreeMap<String, String>,
}

/// A package version in the registry.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PackageInfo {
    pub name: String,
    pub version: String,
    pub digest: String,
    /// app, kit, library.
    pub roles: Vec<String>,
    pub description: String,
    /// local, or where it came from.
    pub source: String,
    pub added_at: UnixMs,
    /// Where it is installed (realms; "" for a kit).
    #[serde(default)]
    pub installed_in: Vec<String>,
    #[serde(default)]
    pub requires: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub files: Vec<String>,
}

/// `POST /api/v1/packages`: a package version for the registry.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PackageIn {
    pub manifest: serde_json::Value,
    /// Its files: path → base64.
    #[serde(default)]
    pub files: std::collections::BTreeMap<String, String>,
    /// Text files, as they are (UTF-8): path → text. Packages written by
    /// hand put their Dockerfile and scripts here.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub text_files: std::collections::BTreeMap<String, String>,
}

/// A package installed: in a realm (apps, libraries), or for every worker
/// (kits).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Install {
    pub id: i64,
    pub package: String,
    pub version: String,
    pub digest: String,
    pub roles: Vec<String>,
    /// The realm it is installed in (apps and libraries), or "" (kit).
    pub realm: String,
    /// The instance's name in its realm (docs/apps.md §5): the package's,
    /// unless given. Kits: their package's name.
    #[serde(default)]
    pub name: String,
    /// installing, installed, upgrading or removing.
    pub state: String,
    /// The values of the settings its package declares (docs/apps.md §5.4).
    #[serde(default)]
    pub settings: serde_json::Value,
    /// What its package may read in its realm, as approved (§5.2).
    #[serde(default, skip_serializing_if = "Reads::is_empty")]
    pub reads: Reads,
    /// Where its code no longer matches the package it installed (§5.5).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub problems: Vec<String>,
    /// The OAuth providers its package declares, to connect accounts with.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<String>,
    /// What it requires, locked: name → digest.
    #[serde(default)]
    pub locks: std::collections::BTreeMap<String, String>,
    /// Installs that require it.
    #[serde(default)]
    pub required_by: Vec<i64>,
    #[serde(default)]
    pub decision: Option<i64>,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
}

/// `POST /api/v1/installs`: install a package (and what it requires).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct InstallIn {
    pub package: String,
    /// A version range; default: the newest.
    #[serde(default)]
    pub version: String,
    /// The realm to install an app or library in (default: the one the
    /// package suggests if it exists, else home); kits: none.
    #[serde(default)]
    pub realm: String,
    /// The instance's name in that realm (default: the package's).
    #[serde(default)]
    pub name: String,
}

impl AppNeeds {
    pub fn is_empty(&self) -> bool {
        self.secrets.is_empty() && self.workers.is_empty() && self.grants.is_empty()
    }
}

impl AppContents {
    pub fn is_empty(&self) -> bool {
        self.collections.is_empty()
            && self.series.is_empty()
            && self.triggers.is_empty()
            && self.memory.is_empty()
            && self.records.is_empty()
            && self.lists.is_empty()
    }
}

/// The old name of the realm half of a package's permissions.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppNeeds {
    #[serde(default)]
    pub secrets: Vec<String>,
    /// "any" (default) or "dedicated".
    #[serde(default)]
    pub workers: String,
    #[serde(default)]
    pub grants: Vec<AppGrant>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppGrant {
    pub from_realm: String,
    pub kind: String,
    pub mode: String,
    #[serde(default)]
    pub scope: serde_json::Value,
    #[serde(default)]
    pub note: String,
}

/// An app's contents. Besides these, any settings list by its key (views,
/// skills, agents, commands, hooks, mcp_servers, templates, workflows,
/// policies, routes, prices, budgets), as its entries.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppContents {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collections: Vec<CollectionIn>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub series: Vec<SeriesIn>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub triggers: Vec<AutomationEdit>,
    /// Memory notes: {scope, text}.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<serde_json::Value>,
    /// Records to start with, by collection (an export with data has them).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub records: std::collections::BTreeMap<String, Vec<serde_json::Value>>,
    #[serde(flatten)]
    pub lists: std::collections::BTreeMap<String, Vec<serde_json::Value>>,
}

/// An installed app.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppInstall {
    pub realm: String,
    pub app: String,
    pub version: String,
    pub description: String,
    /// installing, installed, upgrading or removing (the last three wait
    /// for your decision).
    pub state: String,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
    /// The decision waiting for you, if any.
    #[serde(default)]
    pub decision: Option<i64>,
}

/// What installing or upgrading would do.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AppPlan {
    pub realm: String,
    /// What it creates, changes or removes (Markdown).
    pub plan: String,
    /// Why it cannot go ahead.
    #[serde(default)]
    pub problems: Vec<String>,
    /// Upgrades: entries both you and the new version changed.
    #[serde(default)]
    pub conflicts: Vec<String>,
}

/// A view (docs/os.md §4.5): a configured screen of a realm, in its menu.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct View {
    /// Letters, digits, - and _; its address (/views/<name>).
    pub name: String,
    #[serde(default)]
    pub title: String,
    /// table, board, record, chart, feed or page; or, for items of a
    /// shared kind, messages, calendar or gallery.
    pub kind: String,
    /// What it shows: {collection, where?, sort?, limit?} (table, board,
    /// record); {series, agg?, minutes?, bucket?, group_by?} (chart);
    /// {decisions: "open"} or {sessions: {labels}} (feed); {items: kind,
    /// owner?} (messages, calendar, gallery: items of that kind, from the
    /// owner app, by default the app that brings the view, else any). A
    /// page has none.
    #[serde(default)]
    pub source: serde_json::Value,
    /// The fields shown (default: the schema's).
    #[serde(default)]
    pub fields: Vec<String>,
    /// A board's column field (e.g. stage).
    #[serde(default)]
    pub group_by: String,
    /// A board's columns, in order (default: the field's enum, or the
    /// values present).
    #[serde(default)]
    pub columns: Vec<String>,
    /// A page's Markdown; {{view:name}} embeds another view.
    #[serde(default)]
    pub body: String,
    /// Buttons on each record.
    #[serde(default)]
    pub actions: Vec<ViewAction>,
    /// In the realm's menu.
    #[serde(default = "enabled_default")]
    pub menu: bool,
}

/// A button on a view's records: starts a template with the record as its
/// {{input}} (its sessions are labelled record:<id>), and/or sets fields.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ViewAction {
    pub label: String,
    #[serde(default)]
    pub start: String,
    #[serde(default)]
    pub set: serde_json::Map<String, serde_json::Value>,
    /// An operation of the app that owns the view's collection or item
    /// (docs/apps.md §7), with `input` mapped from the record (`"$.id"`,
    /// `"$.fields.x"`) or item (`"$.id"`, `"$.meta.thread_id"`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub operation: String,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub input: serde_json::Map<String, serde_json::Value>,
}

/// `POST /api/v1/views/{name}/act`: one of a view's actions on a record.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ViewAct {
    /// The action's label.
    pub action: String,
    #[serde(default)]
    pub record: String,
    /// In an items view: the item.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub item: String,
}

/// `GET /api/v1/views/{name}/items`: newest first (before a time), or
/// from a time on, oldest first (a calendar's weeks).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ViewItemsQuery {
    #[serde(default)]
    pub realm: Option<String>,
    #[serde(default)]
    pub before: Option<UnixMs>,
    #[serde(default)]
    pub from: Option<UnixMs>,
    #[serde(default)]
    pub to: Option<UnixMs>,
    #[serde(default)]
    pub limit: Option<u32>,
    /// A gallery's other kind (video), when not its own.
    #[serde(default)]
    pub kind: String,
}

/// An item in an items view (`GET /api/v1/views/{name}/items`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ViewItem {
    pub id: String,
    pub kind: String,
    pub title: String,
    /// Its text (the first few thousand characters).
    pub text: String,
    pub created_at: UnixMs,
    /// Who wrote it: `app:<instance>`, or a program of carbon6's.
    pub source: String,
    #[serde(default)]
    pub meta: serde_json::Value,
}

/// A series (docs/os.md §4.4): numbers over time in a realm.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Series {
    pub realm: String,
    pub name: String,
    pub unit: String,
    pub description: String,
    /// The dimensions its points may carry (e.g. service).
    pub dimensions: Vec<String>,
    /// Points older than this many days are dropped; 0: kept.
    pub retention_days: u32,
    /// carbon6's own: host checks, or model usage (computed from the
    /// usage ledger, so not written to).
    pub system: bool,
    #[serde(default)]
    pub computed: bool,
    pub created_by: String,
    pub created_at: UnixMs,
    /// The app instance that owns it (docs/apps.md §6); empty: the realm's.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    /// How many points it has, and the latest.
    #[serde(default)]
    pub points: i64,
    #[serde(default)]
    pub last: Option<Point>,
}

/// `POST /api/v1/series` and `PATCH /api/v1/series/{name}`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SeriesIn {
    /// Letters, digits and _ (creating only).
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub dimensions: Option<Vec<String>>,
    #[serde(default)]
    pub retention_days: Option<u32>,
}

/// A point of a series.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Point {
    /// When; default now.
    #[serde(default)]
    pub ts: UnixMs,
    pub value: f64,
    /// Values of the series' dimensions.
    #[serde(default)]
    pub dims: serde_json::Map<String, serde_json::Value>,
}

/// `POST /api/v1/series/{name}/query`: a summary of a window.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SeriesQuery {
    /// sum (default), avg, min, max, last or count.
    #[serde(default)]
    pub agg: String,
    /// The last this many minutes (default 1440, a day), unless from is given.
    #[serde(default)]
    pub minutes: Option<u64>,
    #[serde(default)]
    pub from: Option<UnixMs>,
    #[serde(default)]
    pub to: Option<UnixMs>,
    /// Only points whose dimensions have these values.
    #[serde(default, rename = "where")]
    pub filter: serde_json::Map<String, serde_json::Value>,
    /// A value per value of this dimension.
    #[serde(default)]
    pub group_by: String,
    /// A value per hour or day.
    #[serde(default)]
    pub bucket: String,
}

/// What a series query found.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SeriesResult {
    pub series: String,
    pub agg: String,
    pub from: UnixMs,
    pub to: UnixMs,
    /// Over the whole window (null: no points).
    pub value: Option<f64>,
    pub points: i64,
    /// With group_by: (dimension value, value), largest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<(serde_json::Value, f64)>,
    /// With bucket: (start, value), oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buckets: Vec<(UnixMs, f64)>,
}

/// The records a query found (or, with group_by, the counts).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RecordPage {
    pub records: Vec<Record>,
    /// All that match.
    pub total: i64,
    /// With group_by: (value, count), most first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<(serde_json::Value, i64)>,
    /// An internal collection of an app: readable, but it may change
    /// without notice (docs/apps.md §8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// A version of a record.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RecordChange {
    pub version: i64,
    /// create, update or delete.
    pub op: String,
    pub fields: serde_json::Value,
    pub changed_by: String,
    pub changed_at: UnixMs,
}

/// `?realm=`: which realm (you; a realm's token is always in its own).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct InRealm {
    #[serde(default)]
    pub realm: Option<String>,
}

/// A grant (docs/os.md §3.7): realm `from`'s data may flow into realm `to`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Grant {
    pub id: String,
    pub from_realm: String,
    pub to_realm: String,
    /// collection, memex, operations, or workers (within a realm too: a
    /// session starting a template beyond its own worker).
    pub kind: String,
    /// collection: {"collection": name, "where": {filter}}; memex: {"kinds": […]}
    /// (empty: every kind but spam); operations: {"methods": ["memex.mail.draft", …]};
    /// workers: {"template": name}.
    pub scope: serde_json::Value,
    /// read, append or snapshot (collections); read (memex); call (operations);
    /// start (workers).
    pub mode: String,
    /// active, requested, revoked or denied.
    pub state: String,
    #[serde(default)]
    pub expires_at: Option<UnixMs>,
    #[serde(default)]
    pub note: String,
    pub created_by: String,
    pub created_at: UnixMs,
    #[serde(default)]
    pub revoked_at: Option<UnixMs>,
    /// Times it was used.
    #[serde(default)]
    pub uses: i64,
}

/// `POST /api/v1/grants`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GrantIn {
    pub from_realm: String,
    pub to_realm: String,
    pub kind: String,
    #[serde(default)]
    pub scope: serde_json::Value,
    pub mode: String,
    #[serde(default)]
    pub expires_at: Option<UnixMs>,
    #[serde(default)]
    pub note: String,
}

/// One use of a grant.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GrantUse {
    pub at: UnixMs,
    pub by: String,
    pub what: String,
}

/// `POST /api/v1/realms` (and `PATCH …/{id}`: name and description).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RealmIn {
    /// Lowercase letters, digits and - (creating only).
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Whether the realm reads commons (updating only; unset: unchanged).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reads_commons: Option<bool>,
}

/// `PUT /api/v1/workers/{id}/realms` and `…/connections/{id}/realms`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RealmsIn {
    /// The realms it is available to (empty: all).
    pub realms: Vec<String>,
}

/// `GET /api/v1/realms`: a realm, which owns sessions, knowledge and data
/// (docs/os.md §3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Realm {
    pub id: String,
    pub name: String,
    pub description: String,
    pub created_at: UnixMs,
    /// system, you, or app:<name>.
    pub created_by: String,
    /// The app it was made for, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    /// Whether it reads commons (docs/os.md §3.3).
    #[serde(default)]
    pub reads_commons: bool,
}

/// A side chat: a new session that branches from `anchor_seq` of a session
/// (with everything up to there as context) on the same worker.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CreateSideChat {
    pub anchor_seq: u64,
    pub connection_id: String,
    pub model: String,
    #[serde(default)]
    pub effort: Option<String>,
    pub prompt: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CreateSession {
    pub worker_id: Uuid,
    /// Start a memory-only session that is erased rather than archived.
    #[serde(default)]
    pub incognito: bool,
    /// Empty or omitted: a per-session scratch workspace on the worker.
    #[serde(default)]
    pub cwd: String,
    /// Empty: the matching routing rule's, or the first connection.
    #[serde(default)]
    pub connection_id: String,
    /// Empty: the matching routing rule's, else the connection's default
    /// model, else the model of your latest session on that connection.
    #[serde(default)]
    pub model: String,
    /// Omitted: keep the routed defaults for subagents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_connection_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_effort: Option<String>,
    /// Session-local defaults for Tasks in non-lead topology roles.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub topology_models: topology::RoleModels,
    pub title: Option<String>,
    /// First message, sent right after creation.
    pub prompt: Option<String>,
    /// Images and text files sent with the first message.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentUpload>,
    /// Your labels for it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    /// Work on another machine over SSH, through the worker: `user@host`
    /// or an alias from the worker's ~/.ssh/config. `cwd` is then a folder
    /// there (default: the home folder).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh: Option<String>,
    /// Reasoning effort: low, medium, high, xhigh, max. Default: per model.
    #[serde(default)]
    pub effort: Option<String>,
    /// Run in a new git worktree on a new `c6/…` branch.
    #[serde(default)]
    pub worktree: bool,
    /// How the new worktree is made (docs/dev-starts.md §2); none: the
    /// defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_options: Option<starts::WorktreeOptions>,
    /// The realm to run in. Default: the API token's realm, else home.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
    /// The work it belongs to (docs/work.md §4): a work item's id, "new",
    /// "none", "guess" (an agent picks, unless the work that holds
    /// `work_refs` does), or "project:<id>" (a quick session in that
    /// project, with no work item: docs/projects.md §3.1). Empty: the work
    /// that holds `work_refs`, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<String>,
    /// What it was started from (a request, a conversation), attached to
    /// its work along with it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub work_refs: Vec<work::WorkRef>,
    /// The to-do of `work` (an item's id) it was started on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub todo: Option<String>,
    /// Or several of its to-dos, started together (docs/batch-starts.md).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub todos: Vec<String>,
    /// Explicit topology ID. Omitted: the project's default, if one is set.
    /// An empty string explicitly starts a plain session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<String>,
}

#[cfg(test)]
mod create_session_tests {
    use super::CreateSession;
    use serde_json::json;

    #[test]
    fn worker_and_model_can_start_in_scratch() {
        let worker = uuid::Uuid::nil();
        let request: CreateSession = serde_json::from_value(json!({"worker_id": worker, "model": "m"})).unwrap();
        assert_eq!(request.worker_id, worker);
        assert_eq!(request.model, "m");
        assert!(request.cwd.is_empty());
        assert!(request.connection_id.is_empty(), "routing still chooses the connection");
        assert!(!request.worktree);
        assert!(!request.incognito);
        assert!(request.ssh.is_none());
        assert!(request.topology.is_none());
    }

    #[test]
    fn explicit_placement_is_preserved() {
        let request: CreateSession = serde_json::from_value(json!({
            "worker_id": uuid::Uuid::nil(), "cwd": "/work/repo", "worktree": true,
            "ssh": "dev", "labels": ["project:acme"], "incognito": true
        }))
        .unwrap();
        assert_eq!(request.cwd, "/work/repo");
        assert!(request.worktree);
        assert!(request.incognito);
        assert_eq!(request.ssh.as_deref(), Some("dev"));
        assert_eq!(request.labels, ["project:acme"]);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct StartChatGptSignIn {
    #[serde(default)]
    pub name: String,
    /// Sign this connection's account in again (its sign-in expired or was
    /// revoked); none: add an account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<String>,
    /// An email to suggest to OpenAI's sign-in page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_hint: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ChatGptSignIn {
    /// Open this in a browser and approve.
    pub authorize_url: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CompleteChatGptSignIn {
    /// The address the browser landed on after approving.
    pub callback_url: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SendMessage {
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentUpload>,
    /// Switch the session to this connection and model from this message
    /// on. Both or neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// To a subagent: when its report comes and its parent is idle, start a
    /// turn there (else the parent hears with its next input).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub wake: bool,
    /// Send now: while the agent works, it gets this at once rather than at
    /// its next step (docs/background.md §4). Claude Code moves what holds
    /// the turn to the background, or stops only that turn, sparing its
    /// background agents; carbon6's own loop stops the turn and this starts
    /// the next. While the agent is idle it is an ordinary message.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub send_now: bool,
}

/// Realm policy for keeping a large session's cache warm while its background work runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct KeepWarmSettings {
    pub enabled: bool,
    /// Compact at an idle user boundary before cache expiry. Unmeasured; opt-in.
    pub idle_compact_enabled: bool,
    /// Compare incoming user messages with recent context using configured models.
    pub task_shift_enabled: bool,
    /// Minimum context size before keeping a cache warm is worthwhile.
    pub threshold_tokens: u64,
    /// Maximum lead time before expiry; the scheduler also caps this at 20% of the lifetime.
    pub margin_seconds: u32,
    /// Maximum duration to keep a cache warm during one background wait.
    pub cap_seconds: u32,
    /// Connection IDs for which keep-warm is disabled.
    pub disabled_connections: Vec<String>,
}

impl Default for KeepWarmSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            idle_compact_enabled: false,
            task_shift_enabled: false,
            threshold_tokens: 50_000,
            margin_seconds: 300,
            cap_seconds: 43_200,
            disabled_connections: Vec::new(),
        }
    }
}

/// `GET`/`PUT /api/v1/settings/subagent-limits`: how far subagents may go
/// (docs/subagents.md §7), and how much agents do on their own
/// (docs/background.md §4-5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SubagentLimits {
    /// Background observation settings: phases [{pattern, phase}] and
    /// stall_seconds (zero disables silence notices). Null uses the defaults.
    #[serde(default)]
    pub background_progress: serde_json::Value,
    #[serde(default)]
    pub keep_warm: KeepWarmSettings,
    /// How deep subagents nest: 1 lets a session start subagents that start
    /// none of their own.
    #[serde(default = "default_subagent_depth")]
    pub max_depth: u32,
    /// How many subagents may work at once below one top-level session. Zero has no count cap.
    #[serde(default = "default_running_subagents")]
    pub max_running: u32,
    /// Collect notices until this many seconds have passed without another notice.
    #[serde(default = "default_notice_quiet_seconds")]
    pub notice_quiet_seconds: u32,
    /// Don't defer a batch longer than this while collecting notices.
    #[serde(default = "default_notice_max_wait_seconds")]
    pub notice_max_wait_seconds: u32,
    /// Repeated evidence without progress before warning about a possible loop.
    /// This is not a cap on notice turns.
    #[serde(default = "default_notice_no_progress_limit")]
    pub notice_no_progress_limit: u32,
    /// Repeated evidence of the same failure before warning about a retry loop.
    #[serde(default = "default_notice_failure_relaunch_limit")]
    pub notice_failure_relaunch_limit: u32,
    /// Backoff rounds for persistent repetition before asking the user.
    #[serde(default = "default_notice_loop_backoff_rounds")]
    pub notice_loop_backoff_rounds: u32,
    /// Maximum delay, in seconds, for any one loop backoff round.
    #[serde(default = "default_notice_loop_backoff_max_seconds")]
    pub notice_loop_backoff_max_seconds: u32,
    /// Optional hourly token cap for automatically started notice turns. Zero disables it.
    #[serde(default = "default_notice_tokens_per_hour")]
    pub notice_tokens_per_hour: u64,
    /// How long an idle Claude Code process with no background tasks stays
    /// up, in minutes.
    #[serde(default = "default_claude_code_idle_minutes")]
    pub claude_code_idle_minutes: u32,
    /// Trim Claude Code context automatically before its context window fills.
    #[serde(default = "default_claude_code_trim_enabled")]
    pub claude_code_trim_enabled: bool,
    /// Context token threshold for trimming. Zero uses min(200,000, half the context window).
    #[serde(default)]
    pub claude_code_trim_at: u64,
    /// Stop retrying automatically after this many seconds of journal recovery.
    /// Resource failures such as a full disk are exempt and keep retrying.
    #[serde(default = "default_session_recovery_seconds")]
    pub session_recovery_seconds: u32,
    /// Initial delay between disk recovery attempts, in seconds.
    #[serde(default = "default_disk_recovery_initial_seconds")]
    pub disk_recovery_initial_seconds: u32,
    /// Maximum delay between disk recovery attempts, in seconds.
    #[serde(default = "default_disk_recovery_max_seconds")]
    pub disk_recovery_max_seconds: u32,
    /// Warn when free disk space falls below this percentage. Zero disables this threshold.
    #[serde(default = "default_disk_warning_percent")]
    pub disk_warning_percent: u32,
    /// Warn when free disk space falls below this many bytes. Zero disables this threshold.
    #[serde(default = "default_disk_warning_bytes")]
    pub disk_warning_bytes: u64,
    /// Interval between liveness checks, in seconds.
    #[serde(default = "default_liveness_sweep_seconds")]
    pub liveness_sweep_seconds: u32,
    /// Give a disconnected worker this many seconds to reconnect.
    #[serde(default = "default_liveness_worker_grace_seconds")]
    pub liveness_worker_grace_seconds: u32,
    /// Bound model silence when no live tool is doing work, in seconds.
    #[serde(default = "default_liveness_model_silence_seconds")]
    pub liveness_model_silence_seconds: u32,
    /// Report pending descendants after this many seconds of tree-wide silence.
    #[serde(default = "default_liveness_tree_silence_seconds")]
    pub liveness_tree_silence_seconds: u32,
    #[serde(default = "default_liveness_process_sample_seconds")]
    pub liveness_process_sample_seconds: u32,
    /// Minimum budget for a wait on a counted shell task. The serialized
    /// field preserves compatibility with existing settings and workers.
    #[serde(default = "default_liveness_process_stall_seconds", alias = "liveness_process_min_budget_seconds")]
    pub liveness_process_stall_seconds: u32,
    #[serde(default = "default_liveness_escalate_seconds")]
    pub liveness_escalate_seconds: u32,
    /// Maximum number of automatic continuation turns for Keep going.
    #[serde(default = "default_idle_check_max_turns")]
    pub idle_check_max_turns: u32,
    /// How long to wait for a Keep going idle check, in seconds.
    #[serde(default = "default_idle_check_timeout_seconds")]
    pub idle_check_timeout_seconds: u32,
    /// Last-resort ceiling on a chain of messages between sessions (default 50). A send adds
    /// one to the last session message delivered; direct UI or HTTP API
    /// input resets the session's count to 0. Sends beyond this limit are refused.
    #[serde(default = "default_max_message_hops")]
    pub max_message_hops: u32,
    /// Deprecated optional cap on messages one session sends per hour. Zero disables it.
    #[serde(default = "default_messages_per_hour")]
    pub messages_per_hour: u32,
}

pub const DEFAULT_SUBAGENT_DEPTH: u32 = 5;
pub const DEFAULT_RUNNING_SUBAGENTS: u32 = 0;
pub const DEFAULT_NOTICE_QUIET_SECONDS: u32 = 3;
pub const DEFAULT_NOTICE_MAX_WAIT_SECONDS: u32 = 30;
pub const DEFAULT_NOTICE_NO_PROGRESS_LIMIT: u32 = 5;
pub const DEFAULT_NOTICE_FAILURE_RELAUNCH_LIMIT: u32 = 3;
pub const DEFAULT_NOTICE_LOOP_BACKOFF_ROUNDS: u32 = 3;
pub const DEFAULT_NOTICE_LOOP_BACKOFF_MAX_SECONDS: u32 = 900;
pub const DEFAULT_NOTICE_TOKENS_PER_HOUR: u64 = 0;
pub const DEFAULT_CLAUDE_CODE_IDLE_MINUTES: u32 = 15;
pub const DEFAULT_SESSION_RECOVERY_SECONDS: u32 = 180;
pub const DEFAULT_LIVENESS_SWEEP_SECONDS: u32 = 30;
pub const DEFAULT_LIVENESS_WORKER_GRACE_SECONDS: u32 = 30;
pub const DEFAULT_LIVENESS_MODEL_SILENCE_SECONDS: u32 = 600;
pub const DEFAULT_LIVENESS_TREE_SILENCE_SECONDS: u32 = 1800;
pub const DEFAULT_LIVENESS_PROCESS_SAMPLE_SECONDS: u32 = 30;
pub const DEFAULT_LIVENESS_PROCESS_STALL_SECONDS: u32 = 600;
pub const DEFAULT_LIVENESS_ESCALATE_SECONDS: u32 = 900;
pub const DEFAULT_IDLE_CHECK_MAX_TURNS: u32 = 12;
pub const DEFAULT_IDLE_CHECK_TIMEOUT_SECONDS: u32 = 90;
pub const DEFAULT_MAX_MESSAGE_HOPS: u32 = 50;
pub const DEFAULT_MESSAGES_PER_HOUR: u32 = 0;

impl SubagentLimits {
    /// Write a storage marker so a new PUT may intentionally choose an old default.
    pub fn to_stored_json(&self) -> serde_json::Result<String> {
        let mut value = serde_json::to_value(self)?;
        value["adaptive_guard_settings"] = true.into();
        serde_json::to_string(&value)
    }

    /// Migrate each old default independently, leaving custom caps and unrelated settings alone.
    pub fn from_stored_json(raw: &str) -> serde_json::Result<Self> {
        let value: serde_json::Value = serde_json::from_str(raw)?;
        let legacy = value.get("adaptive_guard_settings").and_then(serde_json::Value::as_bool) != Some(true);
        let mut limits: Self = serde_json::from_value(value)?;
        if legacy {
            if limits.max_depth == 3 {
                limits.max_depth = DEFAULT_SUBAGENT_DEPTH;
            }
            if limits.max_running == 16 {
                limits.max_running = DEFAULT_RUNNING_SUBAGENTS;
            }
            if limits.notice_tokens_per_hour == 5_000_000 {
                limits.notice_tokens_per_hour = DEFAULT_NOTICE_TOKENS_PER_HOUR;
            }
            if limits.max_message_hops == 4 {
                limits.max_message_hops = DEFAULT_MAX_MESSAGE_HOPS;
            }
            if limits.messages_per_hour == 30 {
                limits.messages_per_hour = DEFAULT_MESSAGES_PER_HOUR;
            }
        }
        Ok(limits)
    }
}

fn default_max_message_hops() -> u32 {
    DEFAULT_MAX_MESSAGE_HOPS
}

fn default_messages_per_hour() -> u32 {
    DEFAULT_MESSAGES_PER_HOUR
}

fn default_notice_quiet_seconds() -> u32 {
    DEFAULT_NOTICE_QUIET_SECONDS
}

fn default_notice_max_wait_seconds() -> u32 {
    DEFAULT_NOTICE_MAX_WAIT_SECONDS
}

fn default_notice_no_progress_limit() -> u32 {
    DEFAULT_NOTICE_NO_PROGRESS_LIMIT
}

fn default_notice_failure_relaunch_limit() -> u32 {
    DEFAULT_NOTICE_FAILURE_RELAUNCH_LIMIT
}

fn default_notice_loop_backoff_rounds() -> u32 {
    DEFAULT_NOTICE_LOOP_BACKOFF_ROUNDS
}

fn default_notice_loop_backoff_max_seconds() -> u32 {
    DEFAULT_NOTICE_LOOP_BACKOFF_MAX_SECONDS
}

fn default_notice_tokens_per_hour() -> u64 {
    DEFAULT_NOTICE_TOKENS_PER_HOUR
}

fn default_claude_code_idle_minutes() -> u32 {
    DEFAULT_CLAUDE_CODE_IDLE_MINUTES
}

fn default_claude_code_trim_enabled() -> bool {
    true
}

fn default_session_recovery_seconds() -> u32 {
    DEFAULT_SESSION_RECOVERY_SECONDS
}

fn default_disk_recovery_initial_seconds() -> u32 {
    5
}

fn default_disk_recovery_max_seconds() -> u32 {
    300
}

fn default_disk_warning_percent() -> u32 {
    10
}

fn default_disk_warning_bytes() -> u64 {
    20 * 1024 * 1024 * 1024
}

fn default_liveness_sweep_seconds() -> u32 {
    DEFAULT_LIVENESS_SWEEP_SECONDS
}

fn default_liveness_worker_grace_seconds() -> u32 {
    DEFAULT_LIVENESS_WORKER_GRACE_SECONDS
}

fn default_liveness_model_silence_seconds() -> u32 {
    DEFAULT_LIVENESS_MODEL_SILENCE_SECONDS
}

fn default_liveness_tree_silence_seconds() -> u32 {
    DEFAULT_LIVENESS_TREE_SILENCE_SECONDS
}

fn default_liveness_process_sample_seconds() -> u32 {
    DEFAULT_LIVENESS_PROCESS_SAMPLE_SECONDS
}

fn default_liveness_process_stall_seconds() -> u32 {
    DEFAULT_LIVENESS_PROCESS_STALL_SECONDS
}

fn default_liveness_escalate_seconds() -> u32 {
    DEFAULT_LIVENESS_ESCALATE_SECONDS
}

fn default_idle_check_max_turns() -> u32 {
    DEFAULT_IDLE_CHECK_MAX_TURNS
}

fn default_idle_check_timeout_seconds() -> u32 {
    DEFAULT_IDLE_CHECK_TIMEOUT_SECONDS
}

fn default_subagent_depth() -> u32 {
    DEFAULT_SUBAGENT_DEPTH
}

fn default_running_subagents() -> u32 {
    DEFAULT_RUNNING_SUBAGENTS
}

impl Default for SubagentLimits {
    fn default() -> Self {
        Self {
            background_progress: serde_json::Value::Null,
            keep_warm: KeepWarmSettings::default(),
            max_depth: DEFAULT_SUBAGENT_DEPTH,
            max_running: DEFAULT_RUNNING_SUBAGENTS,
            notice_quiet_seconds: DEFAULT_NOTICE_QUIET_SECONDS,
            notice_max_wait_seconds: DEFAULT_NOTICE_MAX_WAIT_SECONDS,
            notice_no_progress_limit: DEFAULT_NOTICE_NO_PROGRESS_LIMIT,
            notice_failure_relaunch_limit: DEFAULT_NOTICE_FAILURE_RELAUNCH_LIMIT,
            notice_loop_backoff_rounds: DEFAULT_NOTICE_LOOP_BACKOFF_ROUNDS,
            notice_loop_backoff_max_seconds: DEFAULT_NOTICE_LOOP_BACKOFF_MAX_SECONDS,
            notice_tokens_per_hour: DEFAULT_NOTICE_TOKENS_PER_HOUR,
            claude_code_idle_minutes: DEFAULT_CLAUDE_CODE_IDLE_MINUTES,
            claude_code_trim_enabled: true,
            claude_code_trim_at: 0,
            session_recovery_seconds: DEFAULT_SESSION_RECOVERY_SECONDS,
            disk_recovery_initial_seconds: default_disk_recovery_initial_seconds(),
            disk_recovery_max_seconds: default_disk_recovery_max_seconds(),
            disk_warning_percent: default_disk_warning_percent(),
            disk_warning_bytes: default_disk_warning_bytes(),
            liveness_sweep_seconds: DEFAULT_LIVENESS_SWEEP_SECONDS,
            liveness_worker_grace_seconds: DEFAULT_LIVENESS_WORKER_GRACE_SECONDS,
            liveness_model_silence_seconds: DEFAULT_LIVENESS_MODEL_SILENCE_SECONDS,
            liveness_tree_silence_seconds: DEFAULT_LIVENESS_TREE_SILENCE_SECONDS,
            liveness_process_sample_seconds: DEFAULT_LIVENESS_PROCESS_SAMPLE_SECONDS,
            liveness_process_stall_seconds: DEFAULT_LIVENESS_PROCESS_STALL_SECONDS,
            liveness_escalate_seconds: DEFAULT_LIVENESS_ESCALATE_SECONDS,
            idle_check_max_turns: DEFAULT_IDLE_CHECK_MAX_TURNS,
            idle_check_timeout_seconds: DEFAULT_IDLE_CHECK_TIMEOUT_SECONDS,
            max_message_hops: DEFAULT_MAX_MESSAGE_HOPS,
            messages_per_hour: DEFAULT_MESSAGES_PER_HOUR,
        }
    }
}

#[cfg(test)]
mod notice_settings_tests {
    use super::*;

    #[test]
    fn claude_code_trim_defaults_for_legacy_settings_and_round_trips() {
        let mut settings: SubagentLimits = serde_json::from_str("{}").unwrap();
        assert!(settings.claude_code_trim_enabled);
        assert_eq!(settings.claude_code_trim_at, 0);
        assert_eq!(settings, SubagentLimits::default());
        for (enabled, at) in [(false, 10_000_000_000u64), (true, 0)] {
            settings.claude_code_trim_enabled = enabled;
            settings.claude_code_trim_at = at;
            let json = serde_json::to_value(&settings).unwrap();
            assert_eq!(json["claude_code_trim_enabled"], enabled);
            assert_eq!(json["claude_code_trim_at"], at);
            assert_eq!(serde_json::from_value::<SubagentLimits>(json).unwrap(), settings);
            assert_eq!(SubagentLimits::from_stored_json(&settings.to_stored_json().unwrap()).unwrap(), settings);
        }
    }

    #[test]
    fn keep_warm_defaults_and_explicit_settings_round_trip() {
        let defaults = KeepWarmSettings::default();
        assert!(defaults.enabled);
        assert!(!defaults.idle_compact_enabled, "idle compaction is unmeasured and must remain opt-in");
        assert!(!defaults.task_shift_enabled, "task-shift classification is opt-in");
        assert_eq!((defaults.threshold_tokens, defaults.margin_seconds, defaults.cap_seconds), (50_000, 300, 43_200));
        assert_eq!(serde_json::from_str::<SubagentLimits>("{}").unwrap().keep_warm, defaults);
        let settings: SubagentLimits = serde_json::from_str(r#"{"keep_warm":{"enabled":false,"disabled_connections":["local"]}}"#).unwrap();
        assert_eq!(settings.keep_warm, KeepWarmSettings { enabled: false, disabled_connections: vec!["local".into()], ..defaults });
        assert_eq!(SubagentLimits::from_stored_json(&settings.to_stored_json().unwrap()).unwrap(), settings);
    }

    #[test]
    fn disk_settings_default_for_legacy_settings_and_round_trip_large_bytes() {
        let mut settings: SubagentLimits = serde_json::from_str("{}").unwrap();
        assert_eq!(settings.disk_recovery_initial_seconds, 5);
        assert_eq!(settings.disk_recovery_max_seconds, 300);
        assert_eq!(settings.disk_warning_percent, 10);
        assert_eq!(settings.disk_warning_bytes, 20 * 1024 * 1024 * 1024);
        settings.disk_warning_bytes = 40 * 1024 * 1024 * 1024;
        assert_eq!(SubagentLimits::from_stored_json(&settings.to_stored_json().unwrap()).unwrap(), settings);
        settings.disk_warning_percent = 0;
        settings.disk_warning_bytes = 0;
        assert_eq!(SubagentLimits::from_stored_json(&settings.to_stored_json().unwrap()).unwrap(), settings);
    }

    #[test]
    fn recovery_automatic_defaults_false_and_is_only_serialized_when_true() {
        let mut status: SessionRecovery = serde_json::from_value(serde_json::json!({"incident": "i", "reason": "r"})).unwrap();
        assert!(!status.automatic);
        assert!(serde_json::to_value(&status).unwrap().get("automatic").is_none());
        status.automatic = true;
        let wire = serde_json::to_value(&status).unwrap();
        assert_eq!(wire["automatic"], true);
        assert_eq!(serde_json::from_value::<SessionRecovery>(wire).unwrap(), status);
    }

    #[test]
    fn legacy_notice_limit_is_ignored_and_new_limits_get_defaults() {
        let settings: SubagentLimits = serde_json::from_value(serde_json::json!({
            "auto_turns_per_hour": "even a malformed legacy value is ignored",
            "max_depth": 4
        }))
        .unwrap();
        assert_eq!(settings, SubagentLimits { max_depth: 4, ..Default::default() });
        let mut json = serde_json::to_value(settings).unwrap();
        assert!(json.get("auto_turns_per_hour").is_none());
        assert_eq!(json["notice_quiet_seconds"], 3);
        assert_eq!(json["notice_max_wait_seconds"], 30);
        assert_eq!(json["notice_no_progress_limit"], 5);
        assert_eq!(json["notice_failure_relaunch_limit"], 3);
        assert_eq!(json["notice_loop_backoff_rounds"], 3);
        assert_eq!(json["notice_loop_backoff_max_seconds"], 900);
        assert_eq!(json["notice_tokens_per_hour"], 0);
        assert_eq!(json["liveness_sweep_seconds"], 30);
        assert_eq!(json["liveness_worker_grace_seconds"], 30);
        assert_eq!(json["liveness_model_silence_seconds"], 600);
        assert_eq!(json["liveness_tree_silence_seconds"], 1800);
        assert_eq!(json["liveness_process_sample_seconds"], 30);
        assert_eq!(json["liveness_process_stall_seconds"], 600);
        assert_eq!(json["liveness_escalate_seconds"], 900);
        json["notice_tokens_per_hour"] = 10_000_000_000u64.into();
        assert_eq!(serde_json::from_value::<SubagentLimits>(json).unwrap().notice_tokens_per_hour, 10_000_000_000);
    }

    #[test]
    fn old_fixed_defaults_migrate_without_changing_other_settings() {
        let settings = SubagentLimits::from_stored_json(
            r#"{"max_depth":3,"max_running":16,"notice_tokens_per_hour":5000000,"max_message_hops":4,"messages_per_hour":30,"notice_quiet_seconds":7}"#,
        )
        .unwrap();
        assert_eq!(settings, SubagentLimits { notice_quiet_seconds: 7, ..Default::default() });
        assert_eq!(settings.max_depth, 5);
        assert_eq!(settings.max_running, 0);
        assert_eq!(settings.max_message_hops, 50);
        assert_eq!(settings.messages_per_hour, 0);
        assert_eq!(settings.notice_tokens_per_hour, 0);
    }

    #[test]
    fn custom_caps_survive_migration_and_new_settings_can_choose_old_values() {
        let custom = SubagentLimits::from_stored_json(
            r#"{"max_depth":3,"max_running":12,"notice_tokens_per_hour":999999999999,"max_message_hops":20,"messages_per_hour":90}"#,
        )
        .unwrap();
        assert_eq!(custom.max_depth, 5);
        assert_eq!(custom.max_running, 12);
        assert_eq!(custom.notice_tokens_per_hour, 999_999_999_999);
        assert_eq!(custom.max_message_hops, 20);
        assert_eq!(custom.messages_per_hour, 90);

        let old_values: SubagentLimits = serde_json::from_str(
            r#"{"max_depth":3,"max_running":16,"notice_tokens_per_hour":5000000,"max_message_hops":4,"messages_per_hour":30}"#,
        )
        .unwrap();
        assert_eq!(SubagentLimits::from_stored_json(&old_values.to_stored_json().unwrap()).unwrap(), old_values);
    }

    #[test]
    fn notice_reason_is_optional_for_old_events() {
        let json = serde_json::json!({"type":"notice_queued", "command_id":"notice", "text":"finished"});
        let mut notice: EventKind = serde_json::from_value(json).unwrap();
        assert!(serde_json::to_value(&notice).unwrap().get("reason").is_none());
        let EventKind::NoticeQueued { reason, hold, .. } = &mut notice else { panic!("expected notice") };
        assert_eq!(*hold, NoticeHoldReason::NeedsYou);
        *reason = "paused".into();
        assert_eq!(serde_json::to_value(&notice).unwrap()["reason"], "paused");
    }

    #[test]
    fn queued_task_notice_metadata_is_optional_and_round_trips() {
        let plain = serde_json::json!({"type": "notice_queued", "command_id": "notice", "text": "finished"});
        let mut explicit_null = plain.clone();
        explicit_null["task_notice"] = serde_json::Value::Null;
        for wire in [plain, explicit_null] {
            let notice: EventKind = serde_json::from_value(wire).unwrap();
            assert!(matches!(&notice, EventKind::NoticeQueued { task_notice: None, text, .. } if text == "finished"));
            assert!(serde_json::to_value(&notice).unwrap().get("task_notice").is_none());
        }

        let task = serde_json::json!({"kind": "subagent", "session_id": "child", "status": "progress", "title": "", "markdown": ""});
        let wire = serde_json::json!({"type": "notice_queued", "command_id": "progress", "text": "", "task_notice": task});
        let notice: EventKind = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(&notice, EventKind::NoticeQueued { task_notice: Some(task), text, .. }
            if task.kind == "subagent" && task.session_id == "child" && task.status == "progress" && task.markdown.is_empty() && text.is_empty()));
        assert_eq!(serde_json::to_value(&notice).unwrap()["task_notice"], wire["task_notice"]);
    }
}

/// Extra Claude Code settings when none are set: no Claude co-author or
/// attribution lines in commits and pull requests.
pub const CLAUDE_CODE_SETTINGS_DEFAULT: &str = r#"{"includeCoAuthoredBy":false,"gitAttribution":false}"#;

/// Claude Code settings carbon6 sets itself or that would undo its
/// lockdown (hooks, plugins, MCP servers, environment), so extra settings
/// may not name them.
pub const CLAUDE_CODE_SETTINGS_PROTECTED: &[&str] = &[
    "hooks",
    "disableAllHooks",
    "allowManagedHooksOnly",
    "enabledPlugins",
    "extraKnownMarketplaces",
    "env",
    "mcpServers",
    "enableAllProjectMcpServers",
    "enabledMcpjsonServers",
    "disabledMcpjsonServers",
];

/// What's wrong with `v` as extra Claude Code settings, if anything.
pub fn claude_code_settings_error(v: &serde_json::Value) -> Option<String> {
    let Some(obj) = v.as_object() else { return Some("extra Claude Code settings must be a JSON object".into()) };
    let taken: Vec<&str> = CLAUDE_CODE_SETTINGS_PROTECTED.iter().copied().filter(|k| obj.contains_key(*k)).collect();
    (!taken.is_empty()).then(|| format!("carbon6 sets these Claude Code settings itself: {}", taken.join(", ")))
}

/// `GET`/`PUT /api/v1/settings/claude-code-tools`: carbon6's tools that
/// Claude Code sessions get over carbon6's MCP server (docs/background.md
/// §4). A routing rule's tool list narrows them further.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ClaudeCodeTools {
    /// Every tool the session has in carbon6's own loop, without those
    /// Claude Code has its own of (the default when nothing is set). A list
    /// saved before this existed reads as chosen by hand.
    #[serde(default)]
    pub automatic: bool,
    /// Chosen by hand (not automatic): their names (as Claude Code knows
    /// them, without `mcp__carbon6__`).
    pub tools: Vec<String>,
    /// Those loaded into Claude Code's prompt up front; the rest wait behind
    /// its tool search, which keeps its prompt small. None: the defaults
    /// (subagents, documents, work, memory and task cards).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core: Option<Vec<String>>,
    /// Claude Code's own tools as they are without carbon6: all of them,
    /// with its settings files, MCP servers, skills and plugins (today's
    /// behaviour, an escape hatch for now). Off (the default): only its
    /// coding tools (Bash, Read, Write, Edit, ToolSearch), narrowed by a
    /// routing rule's tool list, and carbon6's over MCP for the rest.
    #[serde(default)]
    pub native_all: bool,
    /// Extra Claude Code settings: a JSON object merged into the settings
    /// carbon6 passes to Claude Code (`--settings`), in either mode. None:
    /// [`CLAUDE_CODE_SETTINGS_DEFAULT`]. The keys carbon6 sets itself
    /// ([`CLAUDE_CODE_SETTINGS_PROTECTED`]) are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<serde_json::Value>,
    /// Every tool that may be chosen, with what it does (ignored when set).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available: Vec<ToolChoice>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ToolChoice {
    pub name: String,
    pub description: String,
}

/// `POST /api/v1/sessions/{id}/resume`: continue a subagent whose turn did
/// not finish, with the realm's `session.subagent_resume` prompt.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ResumeRequest {
    #[serde(default)]
    pub wake: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AttachmentInfo {
    pub name: String,
    pub mime: String,
    pub size: u64,
}

/// An image or file sent with a message.
/// Also returned as a JSON array by
/// `GET /api/v1/sessions/{id}/messages/{command_id}/draft` (read-only;
/// pending or recorded User message; generated `@memex:` context omitted).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AttachmentUpload {
    pub name: String,
    /// The file's declared media type. Any media type is accepted and stored as given.
    pub mime: String,
    /// Base64.
    pub data: String,
}

/// `POST /api/v1/sessions/{id}/rewind`
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RewindRequest {
    /// The user message to rewind to before (its event seq).
    pub to_seq: u64,
    /// Also put files back as they were before that message.
    #[serde(default)]
    pub restore_files: bool,
}

/// `PUT /api/v1/sessions/{id}/queue/{command_id}`: the edited text of a
/// queued input, before it is delivered.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct EditQueuedInput {
    pub text: String,
}

/// Input accepted by the head but not yet recorded by the worker.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct QueuedInput {
    pub command_id: String,
    pub text: String,
    pub created_at: UnixMs,
    /// Set if the worker refused it.
    pub rejected: Option<String>,
    /// The worker handed it to the agent, which reads it at its next step
    /// (after the tool call or reply it is on); not just queued.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub with_agent: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionDetail {
    pub session: Session,
    pub worker_name: String,
    pub worker_online: bool,
    pub queued: Vec<QueuedInput>,
    /// This session has a topology, even if it only has a lead role.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_topology: bool,
    /// Non-lead Task roles, including those without a saved model override.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub topology_roles: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Event {
    pub seq: u64,
    pub ts: UnixMs,
    #[serde(flatten)]
    pub kind: EventKind,
}

/// A model switch between Claude Code and carbon6's own agent loop.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Handoff {
    /// "claude_code", or the tool profile carbon6's loop runs the model with.
    pub tool_profile: String,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub system_prompt: String,
}

impl Handoff {
    /// It handed the session over to Claude Code.
    pub fn into_claude_code(&self) -> bool {
        self.tool_profile == "claude_code"
    }
}

/// Readable background-notice metadata, separate from the exact text the agent
/// received. Absent in old journals and from workers that do not provide it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct TaskNotice {
    pub kind: String,
    pub title: String,
    pub session_id: String,
    pub status: String,
    pub markdown: String,
}

/// Server-recorded message provenance. Only a token's display name is exposed;
/// absence on a historical event is legacy presentation, not proof of a human.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MessageOrigin {
    Human,
    Api {
        token_name: String,
    },
    Session,
    /// Initial prompt of a newly started task-card session.
    TaskCard,
    /// A task-card button's message to its proposing session.
    TaskCardAnswer,
    Unknown,
}

#[cfg(test)]
mod message_origin_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn task_card_origins_are_additive_and_do_not_reclassify_old_answers() {
        for (origin, name) in [(MessageOrigin::TaskCard, "task_card"), (MessageOrigin::TaskCardAnswer, "task_card_answer")] {
            let value = json!({"kind": name});
            assert_eq!(serde_json::to_value(&origin).unwrap(), value);
            assert_eq!(serde_json::from_value::<MessageOrigin>(value).unwrap(), origin);
        }
        for origin in [None, Some(json!({"kind": "unknown"}))] {
            let mut value = json!({"type": "user", "command_id": "old", "command": "card-answer", "text": "Not now: task card #1"});
            if let Some(origin) = origin {
                value["origin"] = origin;
            }
            let event: EventKind = serde_json::from_value(value.clone()).unwrap();
            let EventKind::User { origin, .. } = &event else { panic!("user event") };
            assert!(matches!(origin.as_deref(), None | Some(MessageOrigin::Unknown)));
            assert_eq!(serde_json::to_value(event).unwrap().get("origin"), value.get("origin"));
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionPlace {
    #[serde(default)]
    pub worker_id: String,
    pub cwd: String,
    pub repo: String,
    pub worktree_branch: String,
    pub repo_root: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventKind {
    /// Placement survives conversation rewind; the paths are historical facts.
    PlaceChanged {
        command_id: String,
        from: Box<SessionPlace>,
        to: Box<SessionPlace>,
        copied_paths: Vec<String>,
        uncommitted_files: u32,
        #[serde(default)]
        setup_log: String,
    },
    Started {
        connection_id: String,
        model: String,
        cwd: String,
        system_prompt: String,
        tools: Vec<String>,
        #[serde(default)]
        worktree_branch: String,
        #[serde(default)]
        repo_root: String,
        #[serde(default)]
        context_window: u64,
        /// Reasoning effort; empty for the model's default.
        #[serde(default)]
        effort: String,
    },
    User {
        command_id: String,
        text: String,
        /// Images and files sent with it, and files it mentions (@path).
        /// The bytes: `GET /api/v1/sessions/{id}/attachments/{seq}/{index}`.
        #[serde(default)]
        attachments: Vec<AttachmentInfo>,
        /// The slash command it invoked, if any.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        command: String,
        /// What the model got instead of the text, when a command expanded it.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        prompt: String,
        /// Why a UserPromptSubmit hook blocked it (the model never saw it).
        #[serde(default, skip_serializing_if = "String::is_empty")]
        blocked: String,
        /// In a subagent: the parent's tool call that sent it; empty when
        /// you did.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        delegated_by: String,
        /// Sent to a subagent with "wake the parent".
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        wake: bool,
        /// A message from another session's agent: that session, and its
        /// title then (docs/background.md §6).
        #[serde(default, skip_serializing_if = "String::is_empty")]
        from_session_id: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        from_title: String,
        /// Structured description of a background notice; raw agent-facing
        /// text remains in `text`. Older events need no backfill.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task_notice: Option<Box<TaskNotice>>,
        /// Determined by the server, never by a send request's body. Missing on
        /// legacy events; newly received unprovenanced input is `unknown`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<Box<MessageOrigin>>,
    },
    TurnStarted {
        turn: u64,
        /// The window used by this turn; 0 means an older worker did not say.
        #[serde(default)]
        context_window: u64,
    },
    Assistant {
        turn: u64,
        blocks: Vec<ContentBlock>,
        stop_reason: String,
    },
    ToolResult {
        call_id: String,
        tool: String,
        output: String,
        is_error: bool,
        truncated: bool,
        duration_ms: u64,
        /// How many images the tool returned to the model (served like a
        /// message's attachments, by this event's seq and index).
        #[serde(default)]
        images: usize,
    },
    Usage {
        model: String,
        /// A cache-maintenance call, included in total usage and spending.
        #[serde(default)]
        keep_warm: bool,
        input_tokens: u64,
        output_tokens: u64,
        cache_read_tokens: u64,
        cache_write_tokens: u64,
        reasoning_tokens: u64,
        /// The window of the model that made the call, when known; 0: unknown.
        #[serde(default, skip_serializing_if = "is_zero_u64")]
        context_window: u64,
        /// The account that handled this model call, when reported by the worker.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        resolved_connection_id: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        resolved_connection_name: String,
        /// The selected alias's display name at the time of the call, if any.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        alias_connection_name: String,
    },
    TurnEnded {
        turn: u64,
        reason: TurnEndReason,
    },
    Error {
        message: String,
    },
    /// Earlier conversation was replaced, for the model, by this summary.
    Compaction {
        summary: String,
        tokens_before: u64,
    },
    /// A snapshot of the working directory, before a turn (for rewinding).
    Checkpoint {
        #[serde(default)]
        error: String,
    },
    /// The conversation was rewound to before event `to_seq`; the events in
    /// between no longer count.
    Rewound {
        to_seq: u64,
        restored_files: bool,
        #[serde(default)]
        restore_error: String,
    },
    /// A background task (shell command, subagent or observed CLI task) started or ended.
    BackgroundTask {
        task_id: String,
        /// "shell", "agent" or "claude_code".
        kind: String,
        description: String,
        /// "started", "finished", "failed", "stopped" (by the agent),
        /// "stopped_by_user" or "lost" (the worker or owning CLI exited without an outcome).
        state: String,
        #[serde(default)]
        exit_code: i32,
        #[serde(default)]
        elapsed_ms: u64,
        #[serde(default)]
        notify: bool,
        /// An observed Claude Code task's kind as the CLI names it
        /// ("local_bash", "local_agent", ...); empty otherwise.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        native_type: String,
        /// That task holds Claude Code's turn (a foreground command or
        /// subagent, until the CLI moves it to the background).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        foreground: bool,
    },
    /// A tool call started a subagent (the child session).
    SubagentSpawned {
        call_id: String,
        child_session_id: String,
        /// The named agent; empty for a general-purpose one.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        agent: String,
        description: String,
        /// Set when it runs in the background.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        background_task_id: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        group: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        wake: String,
        /// The connection, model and effort it runs on (empty for logs
        /// from before subagents could pick them).
        #[serde(default, skip_serializing_if = "String::is_empty")]
        connection_id: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        model: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        effort: String,
        /// Set for a remote subagent: a session started from a template,
        /// perhaps on another worker (docs/remote-subagents.md).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        remote: Option<Box<RemoteSubagent>>,
    },
    /// A deliverable the agent published. Its content:
    /// `GET /api/v1/sessions/{id}/outputs/{seq}` (`?download=1` to save).
    Output {
        name: String,
        title: String,
        mime: String,
        size: u64,
    },
    /// A tool call held for your approval by a policy, or its outcome.
    Approval {
        call_id: String,
        /// "requested", "allowed", "denied" or "expired".
        state: String,
        tool: String,
        input: String,
        policy: String,
        message: String,
    },
    /// The agent changed a memory note.
    Memory {
        op: String,
        id: String,
        scope: String,
        text: String,
    },
    /// The assistant asked you for inputs (a form), and what became of it.
    Question {
        call_id: String,
        title: String,
        fields: Vec<QuestionField>,
        /// "asked", "answered" or "cancelled".
        state: String,
        /// Your answers (secret ones as "[secret]").
        #[serde(default)]
        answer: serde_json::Value,
    },
    /// The agent sent you a notification.
    Notice {
        title: String,
        message: String,
        priority: String,
    },
    /// From here on the session runs on this model.
    ModelSwitched {
        connection_id: String,
        model: String,
        #[serde(default)]
        effort: String,
        context_window: u64,
        /// Set when the switch handed the session over between Claude Code
        /// and carbon6's own agent loop: the runtime it runs on from here
        /// ("claude_code", or carbon6's tool profile for the model), with
        /// its tools and system prompt. The conversation so far reached it
        /// as a transcript, without the other runtime's native state.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handoff: Option<Handoff>,
    },
    /// From here on the session's subagents run on this connection and
    /// model by default (all empty: on the session's own).
    SubagentModelSet {
        #[serde(default)]
        connection_id: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        effort: String,
    },
    /// A notice was journaled (a background task's end, a subagent's report,
    /// a session message). A `User` event with the same `command_id` is the
    /// turn that took it. Subagent progress does not hold or start a turn.
    NoticeQueued {
        command_id: String,
        text: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        command: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        from_title: String,
        #[serde(default)]
        deliver_at_ms: i64,
        /// Human-readable explanation of why this notice is waiting, when known.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        reason: String,
        /// How this notice will proceed, independent of its display wording.
        #[serde(default)]
        hold: NoticeHoldReason,
        /// Structured display metadata, including quiet subagent progress.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task_notice: Option<Box<TaskNotice>>,
    },
}

impl EventKind {
    /// How many of the agent's steps this is: each tool call of a reply,
    /// or the reply itself when it called none.
    pub fn steps(&self) -> u64 {
        let EventKind::Assistant { blocks, .. } = self else { return 0 };
        let calls = blocks.iter().filter(|b| matches!(b, ContentBlock::ToolUse { .. })).count() as u64;
        if calls > 0 {
            return calls;
        }
        blocks.iter().any(|b| matches!(b, ContentBlock::Text { text, .. } if !text.trim().is_empty())) as u64
    }

    /// What a window's summary needs from before it (usage, the model,
    /// turns, outputs, tasks, subagents): small, and no transcript.
    pub fn summary(&self) -> bool {
        matches!(
            self,
            EventKind::Started { .. }
                | EventKind::TurnStarted { .. }
                | EventKind::TurnEnded { .. }
                | EventKind::Usage { .. }
                | EventKind::Compaction { .. }
                | EventKind::ModelSwitched { .. }
                | EventKind::SubagentModelSet { .. }
                | EventKind::SubagentSpawned { .. }
                | EventKind::Output { .. }
                | EventKind::BackgroundTask { .. }
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    /// A tool the provider ran itself (e.g. web search), for display.
    ServerTool {
        label: String,
    },
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        citations: Vec<citations::UrlCitation>,
    },
    Thinking {
        text: String,
    },
    /// A visible server-summarized update, distinct from a reply or reasoning.
    Narration {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        input_json: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TurnEndReason {
    Completed,
    Interrupted,
    Error,
    WorkerRestarted,
    Unknown,
}

/// A command to run, and where (a fact's check).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Probe {
    /// A shell command.
    pub command: String,
    /// session (its worker, in its folder; default), worker (by name, e.g.
    /// one inside a private network) or head.
    #[serde(default)]
    pub on: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub worker: String,
    /// Seconds before it is stopped (default 60).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<u64>,
    /// carbon6 secrets to set as environment variables.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<String>,
}

/// A fact about the systems around the code (environment knowledge).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Fact {
    pub id: String,
    pub claim: String,
    /// The systems it is about (thing keys, e.g. ci:argo, repo:github.com/you/app).
    pub about: Vec<String>,
    /// reviewed, verified, observed, inferred, disputed or retired.
    pub status: String,
    /// stable (until contradicted) or slow (re-checked after 30 days).
    pub volatility: String,
    /// It applies only to sessions with these labels; empty: everywhere.
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub conditions: String,
    /// "X does not apply to Y".
    #[serde(default)]
    pub negative: bool,
    /// A command that re-checks it (exit 0: still true), and where it runs.
    #[serde(default)]
    pub check: Option<Probe>,
    #[serde(default)]
    pub evidence: Vec<serde_json::Value>,
    #[serde(default)]
    pub supports: Vec<String>,
    #[serde(default)]
    pub replaced_by: Option<String>,
    pub valid_from: UnixMs,
    #[serde(default)]
    pub valid_to: Option<UnixMs>,
    #[serde(default)]
    pub last_verified: Option<UnixMs>,
    /// Due for a re-check.
    #[serde(default)]
    pub due: bool,
    pub made_by: String,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
}

/// A decision: any time carbon6 needs you (docs/os.md §4.2) — an agent's
/// question, an approval of a tool call or a workflow step, something to
/// confirm or provide, a dispute to settle.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Decision {
    pub id: i64,
    pub realm: String,
    /// approve, choose, confirm, provide, question, dispute, follow_up, or task (a task card, docs/task-cards.md).
    pub kind: String,
    pub title: String,
    /// The case: what is asked, the evidence, what each option does
    /// (Markdown).
    #[serde(default)]
    pub document: String,
    /// Structured, reader-facing case. Older and system cards can omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<DecisionPresentation>,
    /// What it is about: facts, things, sessions, links (JSON).
    #[serde(default)]
    pub context: serde_json::Value,
    /// Who asked: session:<id>, memex, workflow:<run>, you.
    pub source: String,
    /// high, normal or low.
    pub priority: String,
    /// Shown together with others of the same group.
    #[serde(default)]
    pub group: String,
    /// The answers to choose from (none: settle it in your own words).
    #[serde(default)]
    pub options: Vec<DecisionOption>,
    /// What to fill in (for provide and question).
    #[serde(default)]
    pub form: Vec<FormField>,
    /// open, snoozed, answered, dismissed, expired or withdrawn.
    pub state: String,
    #[serde(default)]
    pub snooze_until: Option<UnixMs>,
    /// Unanswered by then: the default answer is taken (else "no").
    #[serde(default)]
    pub deadline: Option<UnixMs>,
    #[serde(default)]
    pub default_answer: Option<String>,
    /// {"option": …, "values": {…}} once answered.
    #[serde(default)]
    pub answer: Option<serde_json::Value>,
    /// Your words with the answer.
    #[serde(default)]
    pub note: String,
    /// Where it was answered: carbon6, a link, the session, expired.
    #[serde(default)]
    pub answered_via: String,
    #[serde(default)]
    pub answered_at: Option<UnixMs>,
    /// Something waits on the answer (an agent, a tool call, a workflow).
    #[serde(default)]
    pub waiting: bool,
    /// Sessions started to settle it.
    #[serde(default)]
    pub sessions: Vec<String>,
    /// Raised again (grouped) this many times.
    #[serde(default)]
    pub count: u32,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
}

/// A card's private, head-run discussion (not a session).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionDiscussion {
    pub messages: Vec<DecisionDiscussionMessage>,
    pub revisions: Vec<DecisionRevision>,
    pub closed: bool,
    pub can_ask_session: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionDiscussionMessage {
    pub role: String,
    pub text: String,
    pub created_at: UnixMs,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionRevision {
    pub before: serde_json::Value,
    pub after: serde_json::Value,
    pub created_at: UnixMs,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionDiscuss {
    pub text: String,
}

/// One answer a decision offers.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionOption {
    pub label: String,
    /// What happens if you choose it.
    #[serde(default)]
    pub does: String,
}

/// The reader-facing case for a structured decision. This explains the
/// decision; the outer options, form and deadline still govern answering.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct DecisionPresentation {
    pub question: String,
    pub situation: String,
    pub impact: String,
    pub options: Vec<DecisionPresentationOption>,
    /// Advice for the user, never an authorization or an expiry action.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<DecisionRecommendation>,
    /// In plain language, what happens without an answer. Not a deadline action.
    pub default_if_unanswered: String,
    /// Supporting evidence and technical specifics (Markdown).
    pub details: String,
    /// The tool moved some original front-of-card wording to details.
    pub rewritten: bool,
    /// Earlier decision IDs that this card replaces.
    pub supersedes: Vec<i64>,
}

/// Explanatory information for an option, keyed by its exact answer label.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct DecisionPresentationOption {
    pub label: String,
    pub does: String,
    pub pros: Vec<String>,
    pub cons: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reversible: Option<DecisionReversibility>,
    /// Explain what can and cannot be undone when reversal is partial.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reversibility_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<String>,
}

/// The author's advice and its basis. A freeform question has no option label.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionRecommendation {
    /// Exact label of the recommended option, if options are offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option: Option<String>,
    pub why: String,
    pub confidence: DecisionConfidence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum DecisionConfidence {
    Low,
    Medium,
    High,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum DecisionReversibility {
    Yes,
    No,
    Partly,
}

/// A field a decision asks you to fill in.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct FormField {
    pub name: String,
    #[serde(default)]
    pub label: String,
    /// text, long or choice.
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub choices: Vec<String>,
    #[serde(default)]
    pub required: bool,
}

/// `POST /api/v1/decisions` (and what agents raise).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionIn {
    #[serde(default = "decision_kind")]
    pub kind: String,
    pub title: String,
    #[serde(default, alias = "detail")]
    pub document: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<DecisionPresentation>,
    #[serde(default)]
    pub context: serde_json::Value,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub priority: String,
    /// Decisions with the same group are one (raised again: its count).
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub options: Vec<DecisionOption>,
    #[serde(default)]
    pub form: Vec<FormField>,
    #[serde(default)]
    pub deadline: Option<UnixMs>,
    /// One of the options, taken at the deadline.
    #[serde(default)]
    pub default_answer: Option<String>,
}

fn decision_kind() -> String {
    "question".into()
}

#[cfg(test)]
mod decision_presentation_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_input_omits_presentation_and_keeps_the_answer_label() {
        let input: DecisionIn = serde_json::from_value(json!({"title": "Pick a room", "options": [{"label": "East"}]})).unwrap();
        assert!(input.presentation.is_none());
        let encoded = serde_json::to_value(input).unwrap();
        assert!(encoded.get("presentation").is_none());
        assert_eq!(encoded["options"], json!([{"label": "East", "does": ""}]));
    }

    #[test]
    fn recommendation_is_advice_not_the_deadline_action() {
        let input: DecisionIn = serde_json::from_value(json!({
            "title": "Pick a room", "default_answer": "West", "options": [{"label": "East"}, {"label": "West"}],
            "presentation": {"recommendation": {"option": "East", "why": "More seats", "confidence": "medium"}, "supersedes": [42]}
        }))
        .unwrap();
        let presentation = input.presentation.as_ref().unwrap();
        assert_eq!(presentation.recommendation.as_ref().unwrap().confidence, DecisionConfidence::Medium);
        let encoded = serde_json::to_value(input).unwrap();
        assert_eq!(encoded["presentation"]["recommendation"], json!({"option": "East", "why": "More seats", "confidence": "medium"}));
        assert_eq!(encoded["presentation"]["supersedes"], json!([42]));
        assert_eq!(encoded["default_answer"], "West");
    }
}

/// `PATCH /api/v1/decisions/{id}`: snooze, dismiss, or reopen.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionEdit {
    /// open, snoozed or dismissed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snooze_until: Option<UnixMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// A task card can explicitly start without isolation after its worktree
/// request was refused. Kept as an answer label for both old and new cards.
pub const TASK_START_WITHOUT_WORKTREE: &str = "Start without worktree";

/// `POST /api/v1/decisions/{id}/answer`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DecisionAnswer {
    /// Optional displayed revision: reject a changed card before applying it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_updated_at: Option<UnixMs>,
    /// Measurement only, honored for browser-user answers from the Review list.
    #[serde(default)]
    pub from_review: bool,
    /// One of its options (when it has options). Task cards also accept
    /// `Add to work:<id>` for an open work item in the card's realm.
    #[serde(default)]
    pub option: Option<String>,
    /// Its form's fields.
    #[serde(default)]
    pub values: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub note: String,
}

/// One input the assistant asks for.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct QuestionField {
    pub name: String,
    #[serde(default)]
    pub label: String,
    /// "text", "longtext", "number", "boolean", "secret" or "choice".
    #[serde(default = "text_field")]
    pub r#type: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub choices: Vec<Choice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<serde_json::Value>,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

fn text_field() -> String {
    "text".into()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Choice {
    pub value: String,
    #[serde(default)]
    pub label: String,
}

/// `POST /api/v1/sessions/{id}/answers/{call_id}`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AnswerIn {
    #[serde(default)]
    pub values: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub cancelled: bool,
}

/// `POST /api/v1/assistant`: a question for the assistant.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AskAssistant {
    pub prompt: String,
    /// Where you are in the UI ("Settings → Memex", "worker build-1").
    #[serde(default)]
    pub context: String,
    /// The realm it works in: what you are looking at; none: root, with
    /// carbon6's administration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
    /// Its connection and model (docs/ask.md §3); none: the assistant's
    /// (Settings → Assistant). Not Claude Code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Let it read your mail, chat and calendar (docs/ask.md §4): the
    /// conversation gets [`ASSISTANT_PERSONAL`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub personal: bool,
}

/// The label that lets an Ask conversation read your mail, chat and
/// calendar (docs/ask.md §4): it adds [`PERSONAL_KINDS`] to its scope.
pub const ASSISTANT_PERSONAL: &str = "assistant:personal";
/// What [`ASSISTANT_PERSONAL`] adds to a conversation's knowledge scope.
pub const PERSONAL_KINDS: [&str; 3] = ["email", "chat", "event"];

/// `GET /api/v1/assistant/claude`: whether Ask can run on Claude Code here
/// (`claude` on the head machine's PATH: docs/ask.md §3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AskClaude {
    pub available: bool,
    /// Why not, in a few words; empty when available.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
}

/// `GET /api/v1/assistant/mentionables?q=&realm=`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MentionQuery {
    /// What you typed after @ (two characters or more).
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub realm: Option<String>,
    /// A session's message box: its realm, and items only of the kinds its
    /// knowledge scope allows.
    #[serde(default)]
    pub session: Option<String>,
}

/// Something to @-mention in an Ask conversation (docs/ask.md §4): read
/// with your access when the message reaches it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Mentionable {
    /// `item:<memex id>`, `project:<id>`, `doc:<id>` or `work:<id>`.
    pub reference: String,
    pub title: String,
    /// What it is: a project, a doc, work, or an item's kind (email, chat,
    /// event, person…).
    pub kind: String,
    /// A line more (who it's from, when).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

/// `GET`/`PUT /api/v1/settings/assistant`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AssistantSettings {
    /// The assistant's model; none: the routes for the label `assistant`,
    /// else the first connection's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<MemexModel>,
}

/// `POST /api/v1/catalog/call` (the CLI).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CatalogCall {
    pub op: String,
    #[serde(default)]
    pub input: serde_json::Value,
    /// Destructive operations need this (the CLI asks you first).
    #[serde(default)]
    pub confirmed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionRecovery {
    pub incident: String,
    pub reason: String,
    /// Recovery continues without user action (for example, waiting for disk space).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub automatic: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionRecoveryRequest {
    pub incident: String,
    pub action: String,
}

/// Messages on `WS /api/v1/sessions/{id}/stream`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamMsg {
    /// A durable event, in seq order with no gaps (from the window's start,
    /// when there is a window).
    Event {
        event: Event,
    },
    /// Live-only deltas, superseded by the next durable event. `seq`: the
    /// log's next event when it streamed; the first reply from there has
    /// this text (0: not said).
    Text {
        turn: u64,
        text: String,
        #[serde(default)]
        seq: u64,
    },
    Thinking {
        turn: u64,
        text: String,
        #[serde(default)]
        seq: u64,
    },
    ToolOutput {
        call_id: String,
        text: String,
    },
    Activity {
        running: bool,
        /// What it's doing when that isn't streaming (waiting to try a
        /// failed model call again); empty: nothing to say.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        status: String,
    },
    /// Live recovery state; a null status clears a previous escalation.
    Recovery {
        status: Option<SessionRecovery>,
    },
    /// A secret an operation returned (a token, a code), for you only:
    /// shown live, never logged or given to the model.
    Secret {
        call_id: String,
        title: String,
        value: String,
        note: String,
    },
    /// Current queued inputs, sent whenever they change.
    Queue {
        queued: Vec<QueuedInput>,
    },
    /// Authoritative pending queue after replay and whenever it changes.
    /// Each notice has its latest event sequence and kind, but its first
    /// effective queue timestamp so updated metadata does not reset grace.
    Notices {
        notices: Vec<Event>,
    },
    /// The history asked for has all been sent; what follows is live.
    Synced,
    /// Asked for a window (`tail`, `at`): the log is sent from event `from`,
    /// a user message's, so its turns show whole. Before it come only the
    /// events [`EventKind::summary`] picks, for totals and the current model.
    /// Sent before any event.
    Window {
        from: u64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ApiError {
    pub error: String,
}

// --- Sign-in ------------------------------------------------------------------

/// `GET /api/v1/auth/status`
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AuthStatus {
    pub authenticated: bool,
    /// The head requires sign-in (`auth = true`, the default).
    pub required: bool,
    /// Passkeys work at the address this page was loaded from (HTTPS with a
    /// host name, or `localhost`).
    pub passkeys_here: bool,
    /// Passkeys exist for this host name.
    pub has_passkeys: bool,
    /// The head serves HTTPS with its own CA, downloadable at `/ca.pem` and
    /// `/ca.mobileconfig` for other devices to trust.
    #[serde(default)]
    pub head_ca: bool,
}

/// `POST /api/v1/auth/link`: redeem a one-time login link.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RedeemLink {
    pub token: String,
}

/// `POST /api/v1/auth/codes`: a one-time code for signing in another device.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct LoginCode {
    /// e.g. "K7QM-2XRD"
    pub code: String,
    pub expires_at: UnixMs,
}

/// `POST /api/v1/auth/code`: sign in with a one-time code.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RedeemCode {
    pub code: String,
}

/// `POST /api/v1/auth/passkeys/register/finish`
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RegisterPasskey {
    pub name: String,
    /// What `navigator.credentials.create` returned, as the UI encodes it.
    pub credential: serde_json::Value,
}

/// `PATCH /api/v1/auth/passkeys/{id}`
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RenamePasskey {
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Passkey {
    pub id: String,
    pub name: String,
    /// The host name it signs in to.
    pub rp_id: String,
    pub created_at: UnixMs,
    pub last_used_at: Option<UnixMs>,
}

/// An API token (for scripts and the `c6` CLI). The secret is only in the
/// response that creates it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ApiToken {
    pub id: String,
    pub name: String,
    /// The one realm it reaches (none: every realm, and administration).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
    pub created_at: UnixMs,
    pub last_used_at: Option<UnixMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CreateApiToken {
    pub name: String,
    /// Limit it to one realm's data (none: every realm, and administration).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
}

/// A hook: a shell command run on the worker at a point in each session
/// (`GET`/`PUT /api/v1/settings/hooks`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Hook {
    /// What it is for, for display.
    #[serde(default)]
    pub name: String,
    /// One of `HOOK_EVENTS`.
    pub event: String,
    /// Tool events: a regular expression over the tool name (Claude Code
    /// names like `Bash` or `Edit` work in every tool set); empty: all.
    #[serde(default)]
    pub matcher: String,
    /// Only sessions in this folder (on the worker) or below; empty: all.
    #[serde(default)]
    pub folder: String,
    pub command: String,
    /// Seconds before it is stopped (default 60).
    #[serde(default)]
    pub timeout_s: Option<u64>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    /// Labels a session must all have for this to apply; empty: everywhere.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applies_to: Vec<String>,
}

fn enabled_default() -> bool {
    true
}

/// A custom slash command (`GET`/`PUT /api/v1/settings/commands`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CommandDef {
    /// Typed as `/name`; letters, digits, `-`, `_`, `:` and `.`.
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Shown after the name while typing, e.g. `<issue> [priority]`.
    #[serde(default)]
    pub argument_hint: String,
    /// The prompt: `$ARGUMENTS` and `$1`…`$9` take the arguments,
    /// `` !`cmd` `` a shell command's output (run in the session's folder),
    /// `@path` attaches a file.
    pub body: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    /// Labels a session must all have for this to apply; empty: everywhere.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applies_to: Vec<String>,
}

/// A named agent the Task tool can launch (`/api/v1/settings/agents`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AgentDef {
    pub name: String,
    /// When to use it; the model reads this to pick an agent.
    #[serde(default)]
    pub description: String,
    /// Comma-separated tool names it may use (Claude Code names work with
    /// every model); empty: all.
    #[serde(default)]
    pub tools: String,
    /// `inherit` (or empty), `opus`, `sonnet`, `haiku` or a model id
    /// (Anthropic connections only).
    #[serde(default)]
    pub model: String,
    /// Its instructions (system prompt).
    pub prompt: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    /// Labels a session must all have for this to apply; empty: everywhere.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applies_to: Vec<String>,
}

/// A skill: instructions the agent loads by name (`/api/v1/settings/skills`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SkillDef {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub body: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    /// Labels a session must all have for this to apply; empty: everywhere.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applies_to: Vec<String>,
}

/// A secret: an environment variable for sessions' commands. Its value is
/// write-only (`PUT /api/v1/settings/secrets/{name}`); lists never show it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SecretInfo {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub applies_to: Vec<String>,
    #[serde(default)]
    pub updated_at: UnixMs,
    /// The realm it is in (root's are every realm's that has none of its
    /// own by that name).
    #[serde(default)]
    pub realm: String,
}

/// `PUT /api/v1/settings/secrets/{name}`: create or update a secret. A
/// missing `value` keeps the current one.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PutSecret {
    #[serde(default)]
    pub value: Option<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub applies_to: Vec<String>,
}

/// Whether `name` can be a secret's name: an environment variable name.
pub fn valid_secret_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_uppercase() || c == '_')
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        && name.len() <= 64
}

/// The web search provider for models whose own provider has none
/// (`GET`/`PUT /api/v1/settings/web-search`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WebSearchSetting {
    /// "brave", "tavily", "searxng"; empty: off.
    #[serde(default)]
    pub provider: String,
    /// SearXNG: the instance's URL.
    #[serde(default)]
    pub url: String,
    /// The secret holding the API key (Brave, Tavily).
    #[serde(default)]
    pub secret: String,
    /// Offer it to every model, even those with a web search of their own.
    #[serde(default)]
    pub always: bool,
}

/// A session template: where and how to start a session (or one per
/// target, a fleet run), and what to ask (`/api/v1/settings/templates`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Template {
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Worker names. Empty: the online worker (the first, if several);
    /// `*`: every online worker (one session each).
    #[serde(default)]
    pub workers: Vec<String>,
    /// SSH targets, reached through the worker(s): one session each.
    #[serde(default)]
    pub ssh: Vec<String>,
    /// Hosts from your inventory with all of these labels (or `*` for every
    /// host): one session each, through the host's worker.
    #[serde(default)]
    pub hosts: Vec<String>,
    /// The folder (on the worker, or on the SSH target); empty: a scratch
    /// workspace (or the home folder there).
    #[serde(default)]
    pub cwd: String,
    /// Connection name or id; empty: the first connection.
    #[serde(default)]
    pub connection: String,
    /// Empty: the connection's default model.
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub effort: String,
    /// Labels for its sessions (they also get template:<name> and
    /// run:<id>).
    #[serde(default)]
    pub labels: Vec<String>,
    /// The first message. {{input}} is what the run was given (a webhook's
    /// body), {{target}} the worker or host, {{date}} and {{time}} now.
    /// A template agents may start may leave it empty: the subagent's task
    /// is the first message.
    #[serde(default)]
    pub prompt: String,
    /// Off: it cannot be run (by hand, schedule or webhook).
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    /// Its sessions run in a new git worktree of `cwd`, made as
    /// `worktree_options` say (by default on a new `c6/…` branch).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub worktree: bool,
    /// How that worktree is made, and what happens to it when the work ends
    /// (docs/dev-starts.md §2).
    #[serde(default, skip_serializing_if = "starts::WorktreeOptions::is_default")]
    pub worktree_options: starts::WorktreeOptions,
    /// Pick one worker (docs/dev-starts.md §3): of `workers` and the workers
    /// with any of `worker_labels` (none named: every one), the online one
    /// running the fewest sessions.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pick: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worker_labels: Vec<String>,
    /// Agents may start it as a remote subagent (`Task` with `template`),
    /// and sessions may start it on the workers, hosts or SSH targets it
    /// names: ticking it is your grant (docs/remote-subagents.md §4).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub agents: bool,
    /// Its sessions' title ({{input}}, {{target}}, {{date}}, {{time}} are
    /// filled in); empty: the template's name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
}

/// Where a remote subagent runs (docs/remote-subagents.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RemoteSubagent {
    pub template: String,
    pub worker_id: String,
    pub worker_name: String,
    /// The SSH target or host it works on through that worker, if any.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub target: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
}

/// A template a session's agent may start as a remote subagent, as `Task`
/// lists it (`CreateSession.subagent_templates_json`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SubagentTemplate {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Where it runs, for the agent: `worker:folder`, an SSH target, and
    /// "(new worktree)".
    pub place: String,
    /// `connection · model`, or empty for routing to choose.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    /// When it names several workers, hosts or SSH targets: the names `on`
    /// picks from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<String>,
}

/// `POST /api/v1/templates/{name}/run`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RunTemplate {
    #[serde(default)]
    pub input: String,
    /// The realm whose template it is (and its sessions run in). Empty: the
    /// caller's; for you, the one realm that has a template of that name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
}

/// `GET /api/v1/templates`: a template and the realm it is in.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RealmTemplate {
    pub realm: String,
    #[serde(flatten)]
    pub template: Template,
}

/// The sessions a template run started (one per target).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TemplateRun {
    /// Its sessions carry the label run:<run_id>.
    pub run_id: String,
    pub sessions: Vec<Session>,
    /// Targets that could not start, and why.
    #[serde(default)]
    pub errors: Vec<String>,
}

/// A trigger (docs/os.md §4.3; called an automation before): an event,
/// an optional filter on it, and an action.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Automation {
    pub id: String,
    pub name: String,
    /// The start action's template or workflow.
    #[serde(default)]
    pub template: String,
    /// The event: "schedule", "webhook", "memex", "record", "decision" or
    /// "session".
    pub trigger: String,
    /// Schedules: five cron fields in the head's local time, or @daily etc.
    /// Memex events: the event and its conditions (mail.received from:…).
    #[serde(default)]
    pub cron: String,
    /// The event's parameters: records {collection, ops}; decisions {ops};
    /// sessions {ops, labels}. ops: created, updated, deleted; opened,
    /// answered, expired; finished, failed, needs_approval.
    #[serde(default)]
    pub event_params: serde_json::Value,
    /// Conditions on the event, by JSONPath: {"$.record.fields.stage":
    /// "won", "$.open_decisions.count": {"$gt": 0}}; all must hold.
    #[serde(default)]
    pub filter: serde_json::Value,
    /// "start" (the template or workflow), "write" (a record), "ask" (a
    /// decision) or "notify".
    #[serde(default = "start_action")]
    pub action: String,
    /// The action's parameters; strings "$.path" take the event's value,
    /// and "{{$.path}}" inside text is replaced by it. write: {collection,
    /// fields, id?}; ask: {title, document, options, priority}; notify:
    /// {title, message, priority}; start: {input?}.
    #[serde(default)]
    pub action_params: serde_json::Value,
    /// Runs in an hour beyond this are skipped, and you are told.
    #[serde(default = "per_hour_default")]
    pub per_hour: u32,
    /// Schedules: the template's {{input}}.
    #[serde(default)]
    pub input: String,
    /// The app instance it belongs to (docs/apps.md §5.5): changed only by
    /// upgrading or removing it. Empty: the realm's own.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    pub enabled: bool,
    pub created_at: UnixMs,
    #[serde(default)]
    pub last_run_at: Option<UnixMs>,
    /// Its sessions carry the label run:<last_run_id>.
    #[serde(default)]
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub last_error: Option<String>,
    /// Schedules: when it runs next.
    #[serde(default)]
    pub next_run_at: Option<UnixMs>,
    /// Webhooks: the URL to call, only in the response that creates the
    /// automation or a new token (it holds the token).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
    /// Switch it off after this many failed runs in a row; 0: never.
    #[serde(default)]
    pub disable_after: u32,
    /// How its latest runs went, newest first (up to 10): "running", "ok",
    /// "failed" or "stopped".
    #[serde(default)]
    pub recent: Vec<String>,
}

/// A workflow (`/api/v1/settings/workflows`): steps that run templates,
/// wait for your approval or notify you, in order, each one able to use
/// earlier steps' results and to run only when they say so.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Workflow {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub steps: Vec<WorkflowStep>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WorkflowStep {
    /// How later steps refer to it ({{steps.<id>.output}}); default: step1,
    /// step2, ….
    #[serde(default)]
    pub id: String,
    /// "run" (a template), "approve" (wait for your yes) or "notify".
    pub kind: String,
    /// run: the template.
    #[serde(default)]
    pub template: String,
    /// run: the template's {{input}}. With {{input}} (the workflow's) and
    /// {{steps.<id>.output}}.
    #[serde(default)]
    pub input: String,
    /// approve, notify: what to tell you (same placeholders).
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub message: String,
    /// Run this step only if this holds; otherwise skip it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<StepCondition>,
    /// run: go on even if its sessions fail.
    #[serde(default)]
    pub continue_on_failure: bool,
}

/// A condition on an earlier step's output. For `changed`, the output's
/// last line starting with `RESULT:` is compared (else all of it), so ask
/// for one.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct StepCondition {
    pub step: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contains: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_contains: Option<String>,
    /// Different from that step's in the workflow's last finished run.
    #[serde(default)]
    pub changed: bool,
}

/// A run of a workflow (`GET /api/v1/workflows/runs`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WorkflowRun {
    pub id: String,
    pub workflow: String,
    #[serde(default)]
    pub input: String,
    pub started_at: UnixMs,
    #[serde(default)]
    pub finished_at: Option<UnixMs>,
    /// "manual", "schedule", "webhook".
    pub trigger: String,
    /// "running", "waiting" (for your approval), "ok", "failed", "denied".
    pub status: String,
    #[serde(default)]
    pub error: Option<String>,
    pub steps: Vec<WorkflowStepRun>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct WorkflowStepRun {
    pub id: String,
    pub kind: String,
    /// "pending", "running", "waiting", "ok", "failed", "skipped",
    /// "denied".
    pub status: String,
    #[serde(default)]
    pub output: String,
    /// run: its sessions.
    #[serde(default)]
    pub sessions: Vec<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub started_at: Option<UnixMs>,
    #[serde(default)]
    pub finished_at: Option<UnixMs>,
}

/// `POST /api/v1/workflows/{name}/run`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RunWorkflow {
    #[serde(default)]
    pub input: String,
}

/// One run of an automation (`GET /api/v1/automations/{id}/runs`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AutomationRun {
    pub run_id: String,
    pub started_at: UnixMs,
    #[serde(default)]
    pub finished_at: Option<UnixMs>,
    /// What fired it: "schedule", "webhook", "memex", "record", "decision",
    /// "session" or "manual".
    pub trigger: String,
    /// The triggers whose actions led to this run, first first.
    #[serde(default)]
    pub cause: Vec<String>,
    /// "running", "ok", "failed" or "stopped" (a turn was interrupted).
    pub outcome: String,
    /// Why it did not start (or why some of its targets did not).
    #[serde(default)]
    pub error: Option<String>,
    pub sessions: Vec<RunSession>,
    /// USD, for models with a price (subagents included).
    pub cost: f64,
    pub calls: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RunSession {
    pub id: String,
    pub title: String,
    /// Empty while its first turn runs; "ok", "failed" or "stopped".
    pub outcome: String,
}

fn start_action() -> String {
    "start".into()
}

fn per_hour_default() -> u32 {
    60
}

/// What triggers are called from now on.
pub type Trigger = Automation;
pub type TriggerEdit = AutomationEdit;

/// `POST /api/v1/automations` (create) and `PATCH /api/v1/automations/{id}`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AutomationEdit {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub event_params: Option<serde_json::Value>,
    #[serde(default)]
    pub filter: Option<serde_json::Value>,
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub action_params: Option<serde_json::Value>,
    #[serde(default)]
    pub per_hour: Option<u32>,
    #[serde(default)]
    pub template: Option<String>,
    #[serde(default)]
    pub trigger: Option<String>,
    #[serde(default)]
    pub cron: Option<String>,
    #[serde(default)]
    pub input: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub disable_after: Option<u32>,
}

/// A memory note: kept across sessions, given to those whose labels match
/// its scope (`/api/v1/memories`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Memory {
    #[serde(default)]
    pub id: String,
    /// A label (e.g. host:db-2, repo:github.com/acme/app, client:acme);
    /// empty: every session.
    #[serde(default)]
    pub scope: String,
    pub text: String,
    /// A single-line preview of at most 240 UTF-8 bytes; empty means use the note text.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
    /// The user pinned this note for full-text inclusion when its scope matches.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub always: bool,
    /// An optional directory topic.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub topic: String,
    /// The session that wrote it, if an agent did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// A standard (docs/watchers.md §7): what checks it, a watcher (by name,
    /// usually `review`) or a mechanical check (`check:<what>`); empty: a
    /// plain note.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub enforced_by: String,
    #[serde(default)]
    pub updated_at: UnixMs,
}

/// Ask the user to share a reviewed copy of this note from root.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemoryRootProposal {
    pub id: String,
}

/// A policy: what happens to matching tool calls in sessions with its
/// labels (`/api/v1/settings/policies`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Policy {
    pub name: String,
    /// Labels a session must all have; empty: every session.
    #[serde(default)]
    pub applies_to: Vec<String>,
    /// A regular expression over tool names (Claude Code's names, like
    /// Bash or Edit, work with every model); empty: every tool.
    #[serde(default)]
    pub tools: String,
    /// A regular expression over the call's input, as JSON and each string in
    /// it as plain text; empty: any.
    #[serde(default)]
    pub pattern: String,
    /// "ask" (wait for your approval) or "deny".
    pub action: String,
    /// Shown to you and to the agent.
    #[serde(default)]
    pub message: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// A routing rule (`/api/v1/settings/routes`): the connection and model for
/// new sessions with its labels that are started without a model. The
/// first enabled rule that matches wins.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Route {
    pub name: String,
    /// Labels a session must all have; empty: every session.
    #[serde(default)]
    pub applies_to: Vec<String>,
    /// A connection name or id; empty: the session's connection (else that
    /// of your latest session, else the first).
    #[serde(default)]
    pub connection: String,
    pub model: String,
    /// Reasoning effort, unless the session asks for one.
    #[serde(default)]
    pub effort: String,
    /// A cheaper model for subagents (Task tool); empty: the session's.
    #[serde(default)]
    pub subagent_model: String,
    /// The connection subagents run on (a name or id); empty: the
    /// session's. Not Claude Code: subagents run in carbon6's own loop.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subagent_connection: String,
    /// Subagents' reasoning effort; empty: the model's default (or the
    /// session's, on its own connection).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subagent_effort: String,
    /// The tools sessions this rule picks get; empty: all tools.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<String>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// A notification channel (`/api/v1/settings/channels`): where the head
/// tells you about events in sessions with its labels.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Channel {
    pub name: String,
    /// "push" (your browsers and phones, see Settings), "ntfy", "slack",
    /// "discord", "webhook" or "email".
    pub kind: String,
    /// ntfy: the topic URL (https://ntfy.sh/my-topic); Slack, Discord,
    /// webhook: the webhook URL; email: the SMTP server, host[:port] (465:
    /// TLS, else STARTTLS).
    #[serde(default)]
    pub url: String,
    /// Email: the SMTP user, also the sender.
    #[serde(default)]
    pub user: String,
    /// Email: the recipient.
    #[serde(default)]
    pub to: String,
    /// The name of a secret (Settings → Secrets): the ntfy access token,
    /// the SMTP password, or a bearer token for a webhook.
    #[serde(default)]
    pub secret: String,
    /// Which events (see `NOTIFY_EVENTS`); empty: approvals, decisions,
    /// failures, notices, automation failures, budgets, hosts and machines.
    #[serde(default)]
    pub events: Vec<String>,
    /// Labels a session must all have; empty: every session.
    #[serde(default)]
    pub applies_to: Vec<String>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// Events a channel can carry: (name, description).
pub const NOTIFY_EVENTS: [(&str, &str); 15] = [
    ("machine", "a machine has low disk space, sustained low memory, or a new OOM kill"),
    ("approval", "a tool call waits for your approval (with Allow / Deny links)"),
    ("decision", "something needs your decision (with a link to answer, when it has options)"),
    ("failed", "a turn ended with an error"),
    ("finished", "a turn finished"),
    ("notice", "the agent sent you a notification (notify)"),
    ("output", "the agent published a file"),
    ("automation", "a trigger's run failed, failures switched one off, or loop protection stopped it"),
    ("trigger", "a trigger's notify action"),
    ("budget", "a budget ran out"),
    ("host", "a host's scheduled check failed, or it is reachable again"),
    ("work", "work you left open went quiet, or has needed you for a while"),
    ("quota", "a plan's usage limit (Claude Code, ChatGPT) passed 80% or 95%, or ran out"),
    ("backup", "backups fell behind, or a test restore failed"),
    ("goal", "a session's goal was reached, needs you, or stopped (docs/goals.md)"),
];

/// The events a channel without a list carries.
pub const DEFAULT_NOTIFY_EVENTS: [&str; 13] =
    ["machine", "approval", "decision", "failed", "notice", "automation", "trigger", "budget", "host", "work", "quota", "backup", "goal"];

/// A machine reached over SSH through a worker (`/api/v1/settings/hosts`).
/// Sessions on it get its labels; templates can target hosts by label.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Host {
    /// A short name (letters, digits, - _ .); you can start a session
    /// with it as the SSH target.
    pub name: String,
    /// `user@host[:port]` or an alias from the worker's ~/.ssh/config.
    pub target: String,
    /// The worker that reaches it (by name); empty: any online worker.
    #[serde(default)]
    pub worker: String,
    /// Labels for its sessions, like role:web, env:prod.
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub description: String,
    /// Check that it is reachable every this many minutes; empty or 0:
    /// only when you ask.
    #[serde(default, deserialize_with = "maybe_number", skip_serializing_if = "Option::is_none")]
    pub check_every: Option<f64>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// A host and its last reachability check (`GET /api/v1/hosts`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct HostStatus {
    pub host: Host,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<HostCheck>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct HostCheck {
    pub at_ms: i64,
    pub ok: bool,
    /// The worker that checked.
    pub worker: String,
    /// The system (OS, kernel) when reachable; why not, when not.
    pub message: String,
    pub latency_ms: u64,
}

/// A model's price in USD per million tokens (`/api/v1/settings/prices`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Price {
    /// A model id, or a prefix ending in `*` (`claude-sonnet-*`).
    pub model: String,
    #[serde(deserialize_with = "number")]
    pub input: f64,
    #[serde(deserialize_with = "number")]
    pub output: f64,
    /// Default: the input price.
    #[serde(default, deserialize_with = "maybe_number", skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<f64>,
    /// Default: the input price.
    #[serde(default, deserialize_with = "maybe_number", skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<f64>,
}

/// A number, or a string holding one (as the settings editor saves it).
fn maybe_number<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
    #[derive(Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[serde(untagged)]
    enum N {
        Num(f64),
        Text(String),
        Null(()),
    }
    match N::deserialize(d)? {
        N::Num(n) => Ok(Some(n)),
        N::Null(()) => Ok(None),
        N::Text(s) if s.trim().is_empty() => Ok(None),
        N::Text(s) => {
            s.trim().trim_start_matches('$').parse().map(Some).map_err(|_| serde::de::Error::custom(format!("{s:?} is not a number")))
        }
    }
}

fn number<'de, D: serde::Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    maybe_number(d)?.ok_or_else(|| serde::de::Error::custom("a number is required"))
}

/// A spending limit for sessions with given labels
/// (`/api/v1/settings/budgets`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Budget {
    pub name: String,
    /// Labels a session must all have; empty: every session.
    #[serde(default)]
    pub applies_to: Vec<String>,
    /// "day", "week" (from Monday) or "month", in the head's time zone.
    pub period: String,
    /// USD.
    #[serde(deserialize_with = "number")]
    pub limit: f64,
    /// "notify" (tell you once per period) or "block" (also stop running
    /// turns and refuse new work until the period ends).
    pub action: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// Tokens and cost for one group of model calls.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct UsageRow {
    /// The group: a day (YYYY-MM-DD), model, connection id, label or
    /// session id.
    pub key: String,
    /// What to show for it (a connection's or session's name).
    pub name: String,
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    /// USD, for calls on models with a price.
    pub cost: f64,
    /// Model calls.
    pub calls: u64,
    /// Calls on models without a price.
    pub unpriced_calls: u64,
}

/// A budget and where it stands this period.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BudgetStatus {
    pub name: String,
    pub period: String,
    pub limit: f64,
    pub spent: f64,
    pub action: String,
    /// Used up and blocking new work.
    pub blocking: bool,
}

/// `GET /api/v1/usage?days=N&labels=a,b`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct UsageReport {
    pub since_ms: i64,
    pub total: UsageRow,
    /// Cache-maintenance calls only; a subset of `total`, not extra spending.
    /// Rewrite savings are unverified, not inferred per ping: several pings
    /// may preserve the same context for one real resume.
    #[serde(default)]
    pub keep_warm: UsageRow,
    pub by_day: Vec<UsageRow>,
    pub by_model: Vec<UsageRow>,
    pub by_connection: Vec<UsageRow>,
    /// Your labels and host:, template:, automation: (most expensive first).
    pub by_label: Vec<UsageRow>,
    /// The most expensive sessions (subagents count toward their parent).
    pub top_sessions: Vec<UsageRow>,
    /// Models used without a price.
    pub unpriced_models: Vec<String>,
    pub budgets: Vec<BudgetStatus>,
}

/// `GET /api/v1/analytics?days=N&labels=a,b&by=key` (docs/analytics.md):
/// who worked when, what it cost, and how much it took of you.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AnalyticsReport {
    pub since_ms: i64,
    /// The label key `by_group` groups by (`repo` unless asked).
    pub by: String,
    pub total: ActivityRow,
    /// Every day of the range (YYYY-MM-DD), oldest first.
    pub by_day: Vec<ActivityRow>,
    /// Most agent time first.
    pub by_model: Vec<ActivityRow>,
    pub by_tool: Vec<ToolRow>,
    /// Sessions by their value for the label key `by` ("": none).
    pub by_group: Vec<ActivityRow>,
    pub waits: Waits,
    /// Models used without a price (their calls count as $0).
    pub unpriced_models: Vec<String>,
}

/// Work in a day, on a model, or in a group of sessions.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ActivityRow {
    pub key: String,
    /// Sessions with activity.
    pub sessions: u64,
    /// Sessions started (their first message).
    pub tasks: u64,
    pub turns: u64,
    pub turns_failed: u64,
    pub turns_interrupted: u64,
    /// Agents working: from each finished turn's start to its end.
    pub agent_ms: u64,
    /// Of that, waiting on model responses.
    pub model_ms: u64,
    /// Of that, running tools (parallel calls each count).
    pub tool_ms: u64,
    pub calls: u64,
    /// Cache-maintenance calls, already included in `calls` and `cost`.
    #[serde(default)]
    pub keep_warm_calls: u64,
    #[serde(default)]
    pub keep_warm_cost: f64,
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    /// USD, for models with a price.
    pub cost: f64,
    /// Your messages.
    pub messages: u64,
    /// Your corrections: messages after a session's first, interrupts and
    /// rewinds.
    pub steers: u64,
    /// Approvals and questions you answered.
    pub answers: u64,
    /// The most turns running at once (days only).
    pub peak_agents: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ToolRow {
    pub key: String,
    pub calls: u64,
    pub failed: u64,
    pub ms: u64,
    pub median_ms: u64,
}

/// How long work waited for you.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Waits {
    /// A finished turn until your next message.
    pub replies: u64,
    pub reply_median_ms: u64,
    pub reply_p90_ms: u64,
    /// An approval or question until you answered.
    pub answers: u64,
    pub answer_median_ms: u64,
    pub answer_p90_ms: u64,
}

/// A browser's push subscription (`POST /api/v1/push/subscriptions`), as
/// `PushSubscription.toJSON()` gives it, plus a name for the device.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PushSubscription {
    pub endpoint: String,
    pub keys: PushKeys,
    #[serde(default)]
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PushKeys {
    pub p256dh: String,
    pub auth: String,
}

/// A subscribed device (`GET /api/v1/push/subscriptions`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PushDevice {
    pub id: String,
    pub name: String,
    /// Where the push service takes its messages (this device's, if it
    /// matches the browser's own subscription).
    pub endpoint: String,
    /// The push service's host (e.g. fcm.googleapis.com).
    pub service: String,
    pub created_at: UnixMs,
    #[serde(default)]
    pub last_sent_at: Option<UnixMs>,
    #[serde(default)]
    pub last_error: Option<String>,
}

/// `GET /api/v1/push/key`: the head's public key for subscribing.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PushKey {
    pub key: String,
}

/// `POST /api/v1/settings/channels/test`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TestChannel {
    pub name: String,
}

/// `GET|PUT /api/v1/system/upgrades/backups`: how many copies of each
/// database the upgrades keep in its `backups/` (older ones are removed).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct UpgradeBackups {
    /// At least 1: the copy the last upgrade made always stays.
    pub keep: u32,
}

/// `GET|PUT /api/v1/system/backups/settings`: backups to a folder and to
/// S3, encrypted to your public key (docs/backups.md).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupSettings {
    /// The public key backups are encrypted to (`c6pub1…`); empty: off.
    #[serde(default)]
    pub recipient: String,
    /// How often changes are sent (seconds).
    #[serde(default = "backup_interval")]
    pub interval_secs: u64,
    /// How often each database starts a new base copy (days).
    #[serde(default = "backup_generation_days")]
    pub generation_days: u32,
    /// How much unsent change a destination may fall behind before it
    /// starts again from a new base copy (MB).
    #[serde(default = "backup_spool_mb")]
    pub spool_limit_mb: u64,
    /// Notify when a destination is this far behind (minutes).
    #[serde(default = "backup_behind_minutes")]
    pub behind_alert_minutes: u32,
    /// How often a test restore runs (days; 0: never).
    #[serde(default = "backup_test_days")]
    pub test_days: u32,
    #[serde(default)]
    pub destinations: Vec<BackupDestination>,
}

fn backup_interval() -> u64 {
    30
}
fn backup_generation_days() -> u32 {
    7
}
fn backup_spool_mb() -> u64 {
    1024
}
fn backup_behind_minutes() -> u32 {
    10
}
fn backup_test_days() -> u32 {
    7
}
fn backup_keep() -> u32 {
    4
}

impl Default for BackupSettings {
    fn default() -> Self {
        Self {
            recipient: String::new(),
            interval_secs: backup_interval(),
            generation_days: backup_generation_days(),
            spool_limit_mb: backup_spool_mb(),
            behind_alert_minutes: backup_behind_minutes(),
            test_days: backup_test_days(),
            destinations: Vec::new(),
        }
    }
}

/// Where backups go.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupDestination {
    pub name: String,
    /// "folder" or "s3".
    pub kind: String,
    /// folder: the folder (an NFS mount, a disk).
    #[serde(default)]
    pub path: String,
    /// s3: the endpoint URL (https://s3.us-east-1.amazonaws.com, an R2 or MinIO URL).
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub bucket: String,
    #[serde(default)]
    pub region: String,
    /// s3: where in the bucket (e.g. "carbon6/").
    #[serde(default)]
    pub prefix: String,
    /// s3: the secrets holding the access key id and the secret key.
    #[serde(default)]
    pub access_key_secret: String,
    #[serde(default)]
    pub secret_key_secret: String,
    /// How many base copies (with their changes) to keep per database.
    #[serde(default = "backup_keep")]
    pub keep: u32,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// `POST /api/v1/system/backups/key`: a new key pair. The private key is
/// shown this once; the public key becomes the one backups are encrypted to.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupKeyPair {
    pub public: String,
    pub private: String,
}

/// `PUT /api/v1/system/backups/restore-key`: the private key, for test
/// restores to decrypt (kept under the head's master key); empty removes it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupRestoreKey {
    #[serde(default)]
    pub key: String,
}

/// `POST /api/v1/system/backups/run`: send changes now; `base`: start new
/// base copies too.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupRun {
    #[serde(default)]
    pub base: bool,
}

/// `GET /api/v1/system/backups`: how backups stand.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupStatus {
    /// A public key is set and a destination is enabled.
    pub on: bool,
    pub recipient: String,
    /// Test restores can decrypt (a restore key is kept).
    pub restore_key: bool,
    pub destinations: Vec<BackupDestinationStatus>,
    pub databases: Vec<BackupDatabaseStatus>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupDestinationStatus {
    pub name: String,
    pub enabled: bool,
    /// When everything was last sent without an error.
    pub last_ok_at: Option<i64>,
    #[serde(default)]
    pub last_error: String,
    /// How long the oldest change not yet sent has waited (ms; none: up to date).
    pub behind_ms: Option<i64>,
    /// Bytes sent since the head started.
    pub sent_bytes: u64,
    /// What it keeps, as last counted (bytes; objects).
    pub stored_bytes: u64,
    pub stored_objects: u64,
    /// Per database: the base copy its changes build on.
    pub generations: Vec<BackupGeneration>,
    pub last_test: Option<BackupTest>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupGeneration {
    pub database: String,
    /// When its base copy was taken.
    pub base_at: i64,
    /// Whether the base copy is complete there.
    pub complete: bool,
    /// Changes sent on top of it.
    pub segments: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupTest {
    pub at: i64,
    pub ok: bool,
    /// Whether it decrypted and checked the databases (with the restore
    /// key), or only that every object is there and whole.
    pub decrypted: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackupDatabaseStatus {
    /// Its path in the head's folder.
    pub path: String,
    /// Changes read from its log so far.
    pub segments: u64,
    /// A base copy is being taken (its checkpoints wait).
    pub base_running: bool,
}

/// `GET /api/v1/system/upgrades`: an upgrade of one of carbon6's
/// databases, newest first (docs/os.md §13).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Upgrade {
    /// head or memex.
    pub service: String,
    pub database: String,
    pub at: i64,
    /// The schema version before (none: the database was created).
    pub from_version: Option<i64>,
    pub to_version: i64,
    /// Where the database was copied before upgrading.
    pub backup: Option<String>,
    /// What changed, as text.
    pub report: String,
}

/// `GET`/`PUT /api/v1/settings/public_url`: the address links in
/// notifications point to.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PublicUrl {
    pub url: String,
}

/// `POST /api/v1/sessions/{id}/approvals/{call_id}`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ApprovalDecision {
    pub allow: bool,
}

/// The commands built into carbon6: (name, description, argument hint).
/// `compact`, `init` and `review` run on the worker; `clear` and `export`
/// in the UI.
pub const BUILTIN_COMMANDS: [(&str, &str, &str); 8] = [
    ("compact", "Summarize the conversation so far to free context", "[what to focus on]"),
    ("init", "Write an AGENTS.md describing this codebase", ""),
    ("review", "Review the changes (uncommitted, or a branch or PR)", "[what to review]"),
    ("clear", "Start a fresh session in the same folder, with the same model", ""),
    ("export", "Download this conversation as Markdown", ""),
    ("todo", "Note a to-do on this session's work, for later (the agent doesn't see it)", "<what to do>"),
    ("next", "Hold a follow-up to send once it's done (Up next; the agent doesn't see it yet)", "<what to ask or tell it>"),
    (
        "goal",
        "Set what done looks like: it keeps going until that's reached, it needs you, or it runs out of turns",
        "<what done looks like>",
    ),
];

/// A command as the composer lists it (`GET /api/v1/commands`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CommandInfo {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub argument_hint: String,
    /// "built-in" or "custom".
    pub source: String,
}

/// Whether `name` can be a slash command's name.
pub fn valid_command_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || "_-:.".contains(c))
}

pub const HOOK_EVENTS: [&str; 6] = ["PreToolUse", "PostToolUse", "UserPromptSubmit", "Stop", "SessionStart", "WorkEnded"];

/// Hook events of carbon6's own, which Claude Code doesn't know.
pub const CARBON6_HOOK_EVENTS: [&str; 1] = ["WorkEnded"];

/// `PUT /api/v1/sessions/{id}/labels`: the labels you attach to a session.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SetLabels {
    pub labels: Vec<String>,
}

/// `PUT /api/v1/sessions/{id}/colour`: a mark (`marks::all`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SetColour {
    pub colour: String,
}

/// `GET /api/v1/sessions/{id}/config`: what applies to a session, from the
/// head's current settings and the session's labels.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct EffectiveConfig {
    pub labels: Vec<String>,
    pub commands: Vec<Applied>,
    pub agents: Vec<Applied>,
    pub skills: Vec<Applied>,
    pub hooks: Vec<Applied>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Applied {
    pub name: String,
    pub applies_to: Vec<String>,
    /// Set when it does not apply here: why (e.g. "needs repo:…", "off",
    /// "replaced by a more specific one").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<String>,
}

/// A signed-in browser.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AuthSession {
    pub id: String,
    /// "passkey", "link" or "code".
    pub method: String,
    pub user_agent: Option<String>,
    pub created_at: UnixMs,
    pub last_seen_at: UnixMs,
    /// The session making this request.
    pub current: bool,
}

// --- Search -------------------------------------------------------------------

/// `GET /api/v1/search`
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SearchQuery {
    /// Words and "quoted phrases" (all must match, as substrings of 3+
    /// characters); `-word` excludes.
    pub q: String,
    /// Comma-separated entry kinds: user, assistant, thinking, tool_call,
    /// tool_result, error, summary. Empty: all.
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub worker: Option<Uuid>,
    /// Sessions to return (default 30).
    /// Comma-separated labels a session must all have (yours or automatic;
    /// `repo:` and `folder:` match path prefixes). Empty: all sessions.
    #[serde(default)]
    pub labels: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SearchResponse {
    /// Sessions, best match first.
    pub results: Vec<SearchResult>,
    /// The terms that were searched for, for highlighting.
    pub terms: Vec<String>,
    /// Words left out of the search for being shorter than 3 characters.
    #[serde(default)]
    pub ignored: Vec<String>,
    /// More matches exist than were read; narrow the search.
    pub truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SearchResult {
    pub session: Session,
    pub worker_name: String,
    /// The best few matches in the session.
    pub hits: Vec<SearchHit>,
    /// Matches in the session (among those read).
    pub total_hits: u32,
    /// For a side chat: open its top-level session with these side chats
    /// expanded, instead of the side chat on its own.
    #[serde(default)]
    pub open_in: Option<OpenIn>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct OpenIn {
    pub session_id: String,
    pub title: String,
    /// Side chat and subagent ids to expand, outermost first; the last is
    /// the result's.
    pub side_chats: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SearchHit {
    /// The transcript element showing the match: `{session}-e{seq}`, or
    /// `call-{id}` for tool output (shown in its call's card).
    pub anchor: String,
    pub seq: u64,
    /// The block within an assistant message.
    pub part: u32,
    pub kind: String,
    pub ts: UnixMs,
    pub snippet: Vec<SnippetPart>,
}

/// A piece of a snippet; `hit` pieces match the query.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SnippetPart {
    pub text: String,
    pub hit: bool,
}

/// `GET /api/v1/sessions/{id}/matches?q=`: find in a session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionMatches {
    /// In transcript order, side chats and subagents included.
    pub matches: Vec<SessionMatch>,
    pub terms: Vec<String>,
    #[serde(default)]
    pub ignored: Vec<String>,
    pub truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionMatch {
    /// The transcript element showing it (see `SearchHit::anchor`).
    pub anchor: String,
    /// The event of the session searched that shows it (for a side chat's
    /// or subagent's, the one it branches from): what a window must reach.
    #[serde(default)]
    pub at: u64,
    /// Its event in its own session (the last of `open`, else this one).
    #[serde(default)]
    pub seq: u64,
    /// Side chats and subagent threads to expand first, outermost first.
    pub open: Vec<String>,
    pub kind: String,
}

// ---------------------------------------------------------------------------
// The memex (knowledge service): see docs/memex.md.
// ---------------------------------------------------------------------------

/// What kinds of items there are. Sessions see the default kinds, plus what
/// their scope rules add.
pub const MEMEX_KINDS: [&str; 16] = [
    "session", "output", "web", "note", "document", "paper", "fact", "record", "email", "chat", "event", "photo", "video", "spam", "doc",
    "deck",
];
/// What every session may search unless a scope rule says more (facts:
/// environment knowledge, for every session).
pub const MEMEX_DEFAULT_SCOPE: [&str; 10] = ["session", "output", "web", "note", "document", "paper", "fact", "record", "doc", "deck"];

/// An item to store (head → memex `memex.ingest`). The same source and
/// external id again replaces it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexItemIn {
    pub kind: String,
    /// Where it comes from: "carbon6", "memory", "you", a session, ….
    pub source: String,
    pub external_id: String,
    pub title: String,
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// When it happened; default: now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<UnixMs>,
    /// carbon6 labels it is about; each becomes (or is) a thing in the graph.
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub meta: serde_json::Value,
}

/// `memex.search` (and `GET /api/v1/memex/search`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexQuery {
    pub query: String,
    /// Only these kinds; empty: all the caller may see.
    #[serde(default)]
    pub kinds: Vec<String>,
    /// Only items about all of these things (labels or thing ids).
    #[serde(default)]
    pub about: Vec<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexHit {
    pub id: String,
    pub kind: String,
    pub title: String,
    /// The best matching passage.
    pub snippet: String,
    pub created_at: UnixMs,
    pub source: String,
    pub external_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub score: f64,
    /// "keyword", "meaning" or both.
    pub matched: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexThingRef {
    pub id: String,
    pub kind: String,
    pub name: String,
    /// The carbon6 label it stands for, if any.
    #[serde(default)]
    pub label: String,
}

/// A claim (docs/apps.md §9): an edge between things and items, with its
/// owner and where it comes from. Anyone may add their own; only the
/// owner retracts it; readers choose whose to believe.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Claim {
    pub id: i64,
    /// `thing:<key>` or `item:<id>`.
    pub from: String,
    #[serde(default)]
    pub from_name: String,
    pub label: String,
    pub to: String,
    #[serde(default)]
    pub to_name: String,
    /// you, app:<name>, realm, or the program that made it.
    pub owner: String,
    /// Exactly who: a session, an operation, a pipeline and its version.
    #[serde(default)]
    pub made_by: String,
    /// observed or inferred.
    #[serde(default)]
    pub basis: String,
    #[serde(default)]
    pub confidence: f64,
    /// Items that support it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
    pub created_at: UnixMs,
    /// What the label means (the shared vocabulary, or its owner's words).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub means: String,
    /// Whether the reader's policy believes it.
    #[serde(default)]
    pub believed: bool,
}

/// `POST /api/v1/memex/claims`: a claim of yours.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ClaimIn {
    /// `thing:<key>` (or a thing's key or id) or `item:<id>`.
    pub from: String,
    pub label: String,
    pub to: String,
    #[serde(default)]
    pub confidence: Option<f64>,
    /// Items that support it.
    #[serde(default)]
    pub evidence: Vec<String>,
}

/// A reader policy (docs/apps.md §9.3): for a label, whose claims to
/// believe, in order (`you`, `app:<name>`, `realm`, a program, `app:*`, or
/// `*` for everyone else); the first owner with claims about something wins.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ClaimPolicy {
    pub label: String,
    pub believe: Vec<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// The shared vocabulary (docs/apps.md §9.4): a label or an item kind, what
/// it means, and (for an owner's own label) the shared one it maps to.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct VocabularyEntry {
    pub name: String,
    /// label or kind.
    pub kind: String,
    pub means: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub maps_to: String,
    /// An item kind's shape: the JSON Schema of its items' `meta`, which
    /// every app's items of the kind are checked against (docs/knowledge.md
    /// §6.2, #6).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub schema: serde_json::Value,
    /// An item kind's data card: what readers may rely on, from any owner.
    #[serde(default, skip_serializing_if = "DataCard::is_empty")]
    pub card: DataCard,
}

/// An item, in full (`memex.get` of an item id).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexItem {
    pub id: String,
    pub kind: String,
    pub title: String,
    pub text: String,
    pub created_at: UnixMs,
    pub added_at: UnixMs,
    pub source: String,
    pub external_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub about: Vec<MemexThingRef>,
    #[serde(default)]
    pub meta: serde_json::Value,
}

/// A thing in the graph with what is known about it (`memex.get` of a
/// thing id or label).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexThing {
    pub thing: MemexThingRef,
    /// Notes about it, newest first.
    pub notes: Vec<MemexHit>,
    /// Items about it, newest first.
    pub items: Vec<MemexHit>,
    /// Things that share items with it, most shared first.
    pub related: Vec<(MemexThingRef, u32)>,
}

/// `memex.brief`: context for a session about these labels.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexBrief {
    pub text: String,
    /// The items it draws on.
    pub refs: Vec<String>,
}

/// The memex's state (`GET /api/v1/memex/status`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexStatus {
    pub connected: bool,
    #[serde(default)]
    pub node: Option<String>,
    /// Items per kind.
    #[serde(default)]
    pub items: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub things: u64,
    #[serde(default)]
    pub passages: u64,
    /// Passages with a vector for the current embedding model.
    #[serde(default)]
    pub embedded: u64,
    #[serde(default)]
    pub embedding_model: String,
    #[serde(default)]
    pub last_error: Option<String>,
    /// Waiting to be sent to the memex.
    #[serde(default)]
    pub outbox: u64,
    /// Items and threads successfully read by the understanding model (this version).
    #[serde(default)]
    pub understood: u64,
    /// Items and threads that failed all three reads by this version.
    #[serde(default)]
    pub understanding_failed: u64,
    /// Model calls in the current day (24 hours from its first call), and
    /// the day's budget.
    #[serde(default)]
    pub calls_today: u64,
    #[serde(default)]
    pub calls_per_day: u64,
    /// Photos and videos, and how many have been looked at.
    #[serde(default)]
    pub media: u64,
    #[serde(default)]
    pub media_seen: u64,
    /// Suggestions waiting for you.
    #[serde(default)]
    pub review: u64,
    /// Files waiting to be read by the c6-extract kit on a worker.
    #[serde(default)]
    pub extracting: u64,
}

/// Who owes what, by when (`/api/v1/memex/commitments`), read from mail and
/// sessions.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Commitment {
    pub id: i64,
    pub item_id: String,
    #[serde(default)]
    pub item_title: String,
    /// "me", or a person's address or name.
    pub who: String,
    pub what: String,
    #[serde(default)]
    pub due: Option<UnixMs>,
    /// When the source item was written.
    #[serde(default)]
    pub said_at: UnixMs,
    /// open, done, dropped or expired.
    pub status: String,
    /// The mail thread it was read from (thread:<account>:<thread>), if mail.
    #[serde(default)]
    pub target: String,
}

/// A suggestion for you to decide (`/api/v1/memex/review`): two things that
/// may be the same (`merge`), or a face to name (`face`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexReview {
    pub id: i64,
    pub kind: String,
    pub a: MemexThingRef,
    #[serde(default)]
    pub b: Option<MemexThingRef>,
    pub reason: String,
    /// A picture to show with it (a face's crop), as a media URL path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub picture: Option<String>,
    pub created_at: UnixMs,
}

/// A thing's neighbourhood (`memex.graph`): things linked to it directly or
/// through items, with how strongly.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexGraph {
    pub center: MemexThingRef,
    pub nodes: Vec<MemexGraphNode>,
    /// Links among the neighbours (ids into `nodes`), for drawing.
    #[serde(default)]
    pub edges: Vec<(String, String, u32)>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexGraphNode {
    pub thing: MemexThingRef,
    /// Direct relations to the centre (e.g. member_of), if any.
    #[serde(default)]
    pub rels: Vec<String>,
    /// Items both are in.
    pub shared: u32,
    /// The most recent of those.
    #[serde(default)]
    pub last: Option<UnixMs>,
}

/// A model for one of the memex's tasks.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexModel {
    /// A connection name or id.
    pub connection: String,
    pub model: String,
    /// How much the model reasons: none, low, medium or high (default: none
    /// for understanding; low for drafting and vision).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

/// `GET`/`PUT /api/v1/settings/memex`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexSettings {
    /// Turns text into vectors for search by meaning; none: keyword search
    /// only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding: Option<MemexModel>,
    /// The size of a session's context brief, in characters (default 4000;
    /// 0: none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brief_chars: Option<u32>,
    /// Write people you correspond with (written to twice, heard from) back
    /// to Google Contacts, in a carbon6 group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contacts_auto: Option<bool>,
    /// Agents' mail_send and calendar invitations wait for your approval
    /// (default on).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_needs_approval: Option<bool>,
    /// Reads mail threads, sessions, documents and papers: summaries,
    /// topics, commitments, claims. None: no understanding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub understanding: Option<MemexModel>,
    /// Writes replies drafted for requests that need you; none: the
    /// understanding model as it is, with its reasoning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drafting: Option<MemexModel>,
    /// Model calls a day: one budget shared by understanding, drafting and
    /// vision (default 500).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calls_per_day: Option<u32>,
    /// How many model calls understanding makes side by side (1 to 64,
    /// default 1); new mail keeps one of them for itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calls_at_once: Option<u32>,
    /// Looks at photos (and video frames): captions, objects, scenes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vision: Option<MemexModel>,
    /// Transcribes videos' speech (an OpenAI-style /audio/transcriptions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcription: Option<MemexModel>,
    /// A GeoNames cities file on the head's machine (e.g. cities1000.txt),
    /// for naming where photos were taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub places_file: Option<String>,
    /// Face models (ONNX files on the head's machine, sent to the
    /// c6-extract kit): a detector (UltraFace-style) and an embedder
    /// (ArcFace or MobileFaceNet-style).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub face_detector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub face_embedder: Option<String>,
}

/// A scope rule (`/api/v1/settings/memex_scopes`): sessions with these
/// labels may also see these kinds of items.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexScope {
    pub name: String,
    #[serde(default)]
    pub applies_to: Vec<String>,
    pub kinds: Vec<String>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// A note you write (`POST /api/v1/memex/notes`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexNoteIn {
    pub text: String,
    /// Labels or thing ids it is about.
    #[serde(default)]
    pub about: Vec<String>,
}

/// An associative trail: a named path through items and things, with
/// comments (`/api/v1/memex/trails`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexTrail {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub made_by: String,
    pub updated_at: UnixMs,
    #[serde(default)]
    pub step_count: u32,
    #[serde(default)]
    pub steps: Vec<MemexTrailStep>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexTrailStep {
    pub id: i64,
    /// An item id, or a thing (id or label).
    pub target: String,
    #[serde(default)]
    pub comment: String,
    pub made_by: String,
    pub created_at: UnixMs,
    /// What the target is now (filled in when read).
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub title: String,
}

/// A file to add (`POST /api/v1/memex/upload`): base64 data.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexUpload {
    pub name: String,
    #[serde(default)]
    pub mime: String,
    pub data: String,
    #[serde(default)]
    pub labels: Vec<String>,
}

/// `memex.ingest`: items to add, each typed by its MIME type and handled by
/// that type's handler (`memex.types`). docs/memex.md §4.5.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexIngest {
    /// Up to 500 items.
    pub items: Vec<IngestItem>,
}

/// One item to add.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct IngestItem {
    /// Its MIME type, e.g. message/rfc822 or application/pdf: picks the
    /// handler.
    #[serde(rename = "type")]
    pub mime: String,
    /// Its bytes in that format, base64.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    /// For text types, the text instead of `data`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Where it comes from.
    pub source: IngestSource,
    /// The source's own id for it: sending it again is harmless.
    pub external_id: String,
    /// Facts that aren't in the bytes (a folder, flags), as the handler's
    /// schema allows.
    #[serde(default)]
    pub attributes: serde_json::Value,
    /// carbon6 labels: which sessions may see it.
    #[serde(default)]
    pub labels: Vec<String>,
}

/// Where ingested items come from, e.g. {kind: "mbox", id: "archive-2009"}.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct IngestSource {
    pub kind: String,
    #[serde(default)]
    pub id: String,
}

/// What became of one ingested item.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct IngestResult {
    /// created, updated (the same source and id, new content), duplicate
    /// (already here: `id` is the existing item) or rejected (see `error`).
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The item's kind: email, document, paper, ….
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A handler in `memex.types`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct IngestType {
    pub name: String,
    /// The MIME types it takes.
    pub types: Vec<String>,
    /// What `attributes` may hold (JSON Schema; other keys are rejected).
    pub attributes: serde_json::Value,
    /// How it recognizes an item it already has.
    pub identity: String,
    /// The largest item, in bytes.
    pub limit: u64,
    /// The item kinds it creates.
    pub produces: Vec<String>,
}

/// A folder the knowledge store watches (`/api/v1/settings/memex_folders`),
/// on a worker: its files stay there and are read there.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MemexFolder {
    pub path: String,
    /// The worker it is on (its name); empty: the worker on the head's
    /// machine.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub worker: String,
    /// Labels for what is found there (e.g. research, client:acme).
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
}

/// Your Google OAuth client (`/api/v1/google/client`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GoogleClient {
    pub client_id: String,
    pub has_secret: bool,
    /// The redirect URI to register with Google for this head.
    #[serde(default)]
    pub redirect_uri: String,
    /// The Google apps installed in home (gmail, google-calendar,
    /// google-contacts), and those waiting for your approval.
    #[serde(default)]
    pub apps: Vec<String>,
    #[serde(default)]
    pub waiting: Vec<String>,
    /// The client is root's (the realm has none of its own).
    #[serde(default)]
    pub from_root: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GoogleClientIn {
    pub client_id: String,
    /// Kept as is when absent.
    #[serde(default)]
    pub client_secret: Option<String>,
}

/// Importing sessions from Claude Code and Codex (`/api/v1/settings/session_imports`,
/// docs/imports.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionImports {
    /// The workers that import their own sessions (names or ids).
    #[serde(default)]
    pub workers: Vec<String>,
    /// `claude_code`, `codex` (empty: both).
    #[serde(default)]
    pub sources: Vec<String>,
    /// Which realm a session goes to, by its folder (the first that
    /// matches; else home).
    #[serde(default)]
    pub rules: Vec<ImportRule>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ImportRule {
    /// A folder on the worker (`~` is its home); sessions in it and below.
    pub folder: String,
    pub realm: String,
}

/// A suggested next message (`/api/v1/sessions/{id}/suggestion`,
/// docs/suggestions.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Suggestion {
    pub text: String,
    /// The session's position it was made for.
    pub for_seq: i64,
}

/// A name for a session, to start from (`/api/v1/sessions/{id}/name/suggestion`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SuggestedName {
    pub title: String,
}

/// You saw a suggestion (and took it, or not).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SuggestionSeen {
    pub for_seq: i64,
    #[serde(default)]
    pub accepted: bool,
}

/// Whether sessions suggest your next message (`/api/v1/settings/suggestions`, per realm)
/// and name themselves after their first turn, and what new sessions start
/// with: the catch-up card and finished turns folded (each session then has
/// its own, `/api/v1/sessions/{id}/view`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SuggestionSettings {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// New sessions show what happened while you were away.
    #[serde(default)]
    pub catchup: bool,
    /// New sessions show each finished turn as one row (`timeline`, its
    /// old name, reads as this).
    #[serde(default, alias = "timeline")]
    pub fold: bool,
    /// Sessions get a short name once their first turn ends.
    #[serde(default = "yes")]
    pub names: bool,
}

fn yes() -> bool {
    true
}

impl Default for SuggestionSettings {
    fn default() -> Self {
        Self { enabled: true, catchup: false, fold: false, names: true }
    }
}

/// How a session shows itself to you (`/api/v1/sessions/{id}/view`), the
/// same on every device: a catch-up card when you come back, and its
/// finished turns folded, one row each. Off unless the realm's defaults for
/// new sessions turned them on when it started.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionViewSettings {
    #[serde(default)]
    pub catchup: bool,
    /// Its transcript shows each finished turn as one row, opened by a
    /// click. Read from `timeline` too (the switch that showed its turns
    /// by hour in place of the transcript).
    #[serde(default, alias = "timeline")]
    pub fold: bool,
}

/// `GET /api/v1/sessions/{id}/catchup`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CatchupQuery {
    /// From after this event (as an earlier answer said); none: since you
    /// last looked, or your last message, whichever is later.
    #[serde(default)]
    pub since: Option<u64>,
    /// With the paragraph (made by a small model now, unless it's made
    /// already).
    #[serde(default)]
    pub summary: bool,
    /// When you last had the session on screen (the page remembers it), in
    /// ms: without `since`, what you last looked at is the later of this
    /// and the last finished turn you saw (a turn still running moves only
    /// this one).
    #[serde(default)]
    pub looked_at: Option<UnixMs>,
}

/// What a session did since you last looked (`GET /api/v1/sessions/{id}/catchup`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Catchup {
    /// The events after this one are new to you: the last you saw, or your
    /// last message to it, whichever is later.
    pub since_seq: u64,
    /// When you looked, or sent that message (0: never).
    pub since_at: UnixMs,
    /// Its last event now.
    pub last_seq: u64,
    /// Its steps since: each tool call, and each reply that called none.
    pub steps: u64,
    /// Worth a card: 5 steps or more, or something waits on you.
    pub offer: bool,
    /// What it did, counted (never written by the model): waiting on you
    /// first; only what isn't zero.
    #[serde(default)]
    pub rows: Vec<CatchupRow>,
    /// The paragraph a small model wrote of it (`summary=true`); empty
    /// until made.
    #[serde(default)]
    pub summary: String,
}

/// A counted row of a catch-up: its kind (`waiting`, `finished`,
/// `changes`, `commands` or `messages`), what it says ("3 finished · 1
/// failed"), and what it counts.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CatchupRow {
    pub kind: String,
    pub text: String,
    #[serde(default)]
    pub items: Vec<CatchupItem>,
}

/// One thing a catch-up row counts, and where it is in the transcript.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CatchupItem {
    pub text: String,
    /// Its event (0: none, e.g. a decision).
    #[serde(default)]
    pub seq: u64,
    /// The tool call it is, if one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub call: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub failed: bool,
}

/// Deterministic input history. Time bounds are inclusive/exclusive; the
/// exclusive (after_ts, after_seq) cursor preserves equal-time messages.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PromptsQuery {
    pub since: Option<UnixMs>,
    pub until: Option<UnixMs>,
    pub after_ts: Option<UnixMs>,
    pub after_seq: Option<u64>,
    pub limit: Option<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionPrompt {
    /// Zero only for an input still Up next (identified by command_id).
    pub seq: u64,
    pub ts: UnixMs,
    pub command_id: String,
    pub text: String,
    pub first_line: String,
    /// user, session, or follow_up. Original server provenance is retained too.
    pub origin: String,
    pub from_session_id: String,
    pub from_title: String,
    pub provenance: Option<Box<MessageOrigin>>,
    pub queued: bool,
    pub turn: Option<u64>,
    pub start: Option<UnixMs>,
    pub end: Option<UnixMs>,
    pub duration_ms: Option<i64>,
    pub reply: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PromptsPage {
    pub prompts: Vec<SessionPrompt>,
    pub queued: Vec<SessionPrompt>,
    pub first_ts: Option<UnixMs>,
    pub last_ts: Option<UnixMs>,
    /// Both set only if another page remains.
    pub next_ts: Option<UnixMs>,
    pub next_seq: Option<u64>,
}

/// `GET /api/v1/sessions/{id}/timeline` (legacy disabled turn outline).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TimelineQuery {
    /// Only the turns that started in the hour from this time (ms), each
    /// with its line from a small model (made now, unless made already).
    #[serde(default)]
    pub hour: Option<UnixMs>,
}

/// A turn of a session, for its timeline (`GET /api/v1/sessions/{id}/timeline`):
/// the glance's outline, and the rows of its folded turns.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TimelineTurn {
    pub turn: u64,
    /// Its first event (the message that started it, if one) and its end
    /// (0 while it runs).
    pub start_seq: u64,
    pub end_seq: u64,
    /// When it started.
    pub at: UnixMs,
    /// Its steps: each tool call, and each reply that called none.
    pub steps: u64,
    /// Who started it: `you`, `session` (another session's message),
    /// `task` (a background task or subagent ended), `doc` (comments on a
    /// document), `agent` (the agent that started this subagent), `api`,
    /// `automation` (unknown/internal origin), or empty
    /// (nothing said).
    #[serde(default)]
    pub by: String,
    /// The session's/document's title, or the API token's display name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub from: String,
    /// The first words of the message that started it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub words: String,
    /// The first sentence of its last reply.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reply: String,
    /// What it did, in a line, from a small model; empty until made.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
}

/// A realm's Slack setup (`GET /api/v1/slack`, docs/slack.md §3, §7).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SlackSetup {
    /// Your Slack app's client ID (the realm's, else root's).
    pub client_id: String,
    pub has_secret: bool,
    /// Where Slack sends you back after signing in.
    pub redirect_uri: String,
    /// Slack wants that address on HTTPS.
    pub https: bool,
    /// The app manifest to make your Slack app from (JSON).
    pub manifest: String,
    /// The slack app is installed in the realm; or waiting for your
    /// approval.
    pub installed: bool,
    pub waiting: bool,
    pub workspaces: Vec<SlackWorkspace>,
}

/// A connected Slack workspace, and how far its sync is.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SlackWorkspace {
    /// The head's id for it (to disconnect it).
    pub id: String,
    /// Slack's id for the workspace, and its name.
    pub team: String,
    pub name: String,
    pub added_at: UnixMs,
    /// Conversations you're in, and how many are imported to their start.
    pub conversations: u64,
    pub imported: u64,
    pub people: u64,
    pub files_waiting: u64,
    /// Slack asked to slow down: syncing again after this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<UnixMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_at: Option<UnixMs>,
}

/// `PUT /api/v1/slack/client`: no secret keeps the one kept.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SlackClientIn {
    pub client_id: String,
    #[serde(default)]
    pub client_secret: Option<String>,
}

/// How many things wait on you in a realm (`GET /api/v1/elsewhere`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RealmWaiting {
    pub id: String,
    pub name: String,
    /// Open decisions, approvals and questions (not task cards).
    pub waiting: u64,
}

/// What needs you (`GET /api/v1/attention`), in the caller's realm: what
/// waits on you (it counts), what's worth a look (it doesn't), and for
/// other realms only how many wait there.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Attention {
    /// Open decisions (including approvals and agents' questions) and
    /// guarded notice queues, newest first; not task cards.
    pub waiting: Vec<AttentionItem>,
    /// Turns that ended or failed since you last saw them, agents' answers
    /// to your comments you haven't seen (one per document), people waiting
    /// on you in the Brief since you last saw it; newest first.
    pub worth: Vec<AttentionItem>,
    /// Other realms with something waiting: a count each, nothing more.
    pub elsewhere: Vec<AttentionElsewhere>,
}

/// One thing that needs you (or an offered task in a session's waiting list).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AttentionItem {
    /// Stable: `decision:<id>`, `notice:<session>`, `session:<id>`,
    /// `doc:<doc>` (a document's answers) or `brief`.
    pub key: String,
    /// Waiting: `approval`, `question`, `decision` or `notice`. Worth a look:
    /// `turn_ended`, `failed`, `comment_answer` or `brief`. The session-scoped
    /// waiting list also includes `task` (never in Attention.waiting).
    pub kind: String,
    pub title: String,
    /// Where it is: the session's title for an approval or a turn. For a
    /// document's answers (`title`: the document's), how many ("3 answers"),
    /// or the one thread's subject.
    #[serde(default)]
    pub detail: String,
    pub at: UnixMs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc_id: Option<String>,
    /// A document's answers: the thread, when there's just one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realm: Option<String>,
    /// How many (the Brief's row: people waiting on you; a document's:
    /// threads with an answer you haven't seen).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
}

/// Another realm, and how many things wait on you there.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AttentionElsewhere {
    pub id: String,
    pub name: String,
    pub waiting: u64,
}

/// `POST /api/v1/attention/seen`: the worth-a-look items you've seen (by
/// key, or `thread:<doc>:<thread>` for one thread's answer); none, every
/// one you see.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AttentionSeen {
    #[serde(default)]
    pub keys: Vec<String>,
}

/// A session you viewed lately (`GET /api/v1/sessions/recent`, newest
/// first): the live feed has the rest of it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RecentView {
    pub session_id: String,
    pub at: UnixMs,
}

/// How the session list is grouped (`/api/v1/settings/session_grouping`):
/// one level per session property or label key, outermost first (`project`, then `repo`).
/// Empty: one flat list.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionGrouping {
    #[serde(default)]
    pub levels: Vec<String>,
}

/// When carbon6 updates itself from GitHub releases
/// (`/api/v1/settings/updates`, docs/updates.md §4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct UpdateSettings {
    /// off (not even looking) · notify · approve (a Decision for each) · auto.
    #[serde(default = "update_mode")]
    pub mode: String,
    /// With auto: the biggest step applied without asking (patch · minor).
    #[serde(default = "update_auto_for")]
    pub auto_for: String,
    /// With auto: when, in the head's local time ("02:00-05:00"); empty: any time.
    #[serde(default)]
    pub window: String,
    /// Versions never to apply.
    #[serde(default)]
    pub skip: Vec<String>,
    /// How long a worker waits for its sessions to go idle before it updates anyway.
    #[serde(default = "update_drain_hours")]
    pub drain_hours: u32,
    /// Workers update all at once instead of one after another.
    #[serde(default)]
    pub parallel: bool,
    /// stable (releases) · edge (also every green commit on main, built by CI).
    #[serde(default = "update_channel")]
    pub channel: String,
}

fn update_channel() -> String {
    "stable".into()
}

fn update_mode() -> String {
    "approve".into()
}
fn update_auto_for() -> String {
    "patch".into()
}
fn update_drain_hours() -> u32 {
    24
}

impl Default for UpdateSettings {
    fn default() -> Self {
        Self {
            mode: update_mode(),
            auto_for: update_auto_for(),
            window: String::new(),
            skip: Vec::new(),
            drain_hours: update_drain_hours(),
            parallel: false,
            channel: update_channel(),
        }
    }
}

/// A release found on GitHub, and how far it is (`/api/v1/system/updates`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Release {
    pub version: String,
    pub date: String,
    pub notes: String,
    /// Steps a person takes; such a release is never applied on its own.
    #[serde(default)]
    pub manual: Option<String>,
    /// available · approved · skipped · applying · done · failed
    pub state: String,
    pub detail: String,
    pub found_at: UnixMs,
}

/// A machine's part in an update.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MachineUpdate {
    /// "head", or the worker's id.
    pub machine: String,
    pub name: String,
    /// The version it runs now.
    pub running: String,
    /// The version it is updating to (empty: none).
    pub version: String,
    /// waiting · downloading · installing · restarting · done · failed · rolled_back
    pub state: String,
    /// brew · deb · tarball · source
    pub method: String,
    pub detail: String,
    pub updated_at: UnixMs,
    /// First wait for quiet, preserved when a newer build supersedes it.
    #[serde(default)]
    pub waiting_since: Option<UnixMs>,
    /// When this waiting machine updates even if work has not ended.
    #[serde(default)]
    pub deadline_ms: Option<UnixMs>,
}

/// `/api/v1/system/updates`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Updates {
    pub version: String,
    pub settings: UpdateSettings,
    /// Releases newer than this one, newest first, and the last few applied.
    pub releases: Vec<Release>,
    pub machines: Vec<MachineUpdate>,
    pub checked_at: Option<UnixMs>,
    /// Why the last look at GitHub failed (empty: it didn't).
    pub check_error: String,
}

/// A connected Google account (`/api/v1/google/accounts`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct GoogleAccount {
    pub id: String,
    pub email: String,
    #[serde(default)]
    pub name: String,
    pub added_at: UnixMs,
}

// --- Mail, calendar and contacts (through the memex) ---

/// A conversation in a mail view (`GET /api/v1/mail/threads`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MailThread {
    pub account: String,
    pub thread_id: String,
    pub subject: String,
    pub snippet: String,
    /// Its latest message's.
    pub date: UnixMs,
    pub count: u32,
    pub unread: bool,
    pub starred: bool,
    pub attachments: bool,
    /// Who wrote in it ("me" for you), in order.
    pub people: Vec<String>,
    /// Gmail label ids of its latest message.
    #[serde(default)]
    pub labels: Vec<String>,
    /// How it was sorted for the brief, if it was (docs/brief.md).
    #[serde(default)]
    pub triage: Option<Triage>,
}

/// What someone needs from you (docs/brief.md §5), from one or more
/// conversations.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Request {
    pub id: i64,
    /// Who asks: an address, or a chat user's id when there's none.
    pub person: String,
    pub person_name: String,
    /// What they need, one line.
    pub title: String,
    pub due: Option<UnixMs>,
    /// needs_you or first_contact.
    pub category: String,
    /// open, snoozed, done or dropped.
    pub status: String,
    /// Snoozed: when it comes back.
    pub until: Option<UnixMs>,
    pub reason: String,
    /// What closed it: you, replied, settled, pitch, calendar.
    pub closed_by: Option<String>,
    pub created_at: UnixMs,
    pub updated_at: UnixMs,
    /// The conversations it came from, oldest first.
    pub sources: Vec<RequestSource>,
    /// Requests that may be the same ask (merge them, or not).
    #[serde(default)]
    pub maybe_same: Vec<i64>,
    /// The reply drafted for it, if any (docs/brief.md §6).
    #[serde(default)]
    pub draft: Option<RequestDraft>,
    /// A draft is being written now. Kept in memory, so it cannot survive a restart.
    #[serde(default)]
    pub drafting: bool,
    /// When you were told it's urgent.
    #[serde(default)]
    pub notified_at: Option<UnixMs>,
}

/// When briefs come and what may interrupt you, per realm
/// (`GET`/`PUT /api/v1/settings/brief`; docs/brief.md §2.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BriefSetting {
    /// A brief is sent at each of these times ("HH:MM", in your primary
    /// calendar's time zone).
    #[serde(default = "brief_times")]
    pub times: Vec<String>,
    /// The close of day's note ("HH:MM"); empty: none.
    #[serde(default = "brief_close")]
    pub close: String,
    /// A request the model calls urgent (by the memex.triage.urgent prompt)
    /// tells you at once.
    #[serde(default = "brief_urgent")]
    pub urgent: bool,
}

fn brief_times() -> Vec<String> {
    vec!["08:30".into(), "13:30".into()]
}

fn brief_close() -> String {
    "17:30".into()
}

fn brief_urgent() -> bool {
    true
}

impl Default for BriefSetting {
    fn default() -> Self {
        Self { times: brief_times(), close: brief_close(), urgent: brief_urgent() }
    }
}

/// A request's draft reply: where to answer, and what to say, with what
/// only you can decide left as choices (`[[one | other]]`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RequestDraft {
    /// One of the request's conversations.
    #[serde(default)]
    pub target: String,
    /// mail or chat.
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub text: String,
    /// Anything to check before sending.
    #[serde(default)]
    pub note: String,
    /// Why it couldn't be drafted.
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub at: UnixMs,
    /// Who wrote it, when not the drafting model: `session:<id>`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub by: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RequestSource {
    /// A triage target: thread:<account>:<thread>, or chat:<workspace>:<channel>[:<thread ts>].
    pub target: String,
    /// mail or chat.
    pub kind: String,
    pub at: UnixMs,
    /// Its subject, or the conversation's name.
    pub title: String,
}

/// A mail thread or chat conversation as sorted for the brief
/// (docs/brief.md §3): its category and why.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Triage {
    /// thread:<account>:<thread>, or chat:<workspace>:<channel>[:<thread ts>].
    pub target: String,
    /// mail or chat.
    pub kind: String,
    /// needs_you, first_contact, fyi, newsletter, notification, pitch, noise, or yours (you wrote last).
    pub category: String,
    pub reason: String,
    /// rule, signals, sequence, mark, model, you, or error.
    pub by: String,
    /// Who wrote last (not you): an address, or a chat user's id.
    pub sender: String,
    pub sender_name: String,
    /// The subject, or the conversation's name.
    pub title: String,
    pub at: UnixMs,
    /// Whether triage knows this mail sender, from your history or mark.
    /// Only on one conversation's sorting; absent when not computed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<bool>,
    /// The open request it is part of (docs/brief.md §5), if any: Mail
    /// settles it with the Brief's actions. Only on one conversation's
    /// (`memex.triage.get`, a mail thread's).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MailMessage {
    pub item_id: String,
    pub gmail_id: String,
    pub from: String,
    pub from_name: String,
    /// (address, name).
    pub to: Vec<(String, String)>,
    pub cc: Vec<(String, String)>,
    pub date: UnixMs,
    pub subject: String,
    pub text: String,
    /// Shown sandboxed, remote images off until you allow them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub html: Option<String>,
    pub attachments: Vec<MailAttachment>,
    pub labels: Vec<String>,
    pub unread: bool,
    /// Its thread on the mailbox's web, as the account's app says (none:
    /// imported mail, or an app without one).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<Link>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MailAttachment {
    pub index: u32,
    pub name: String,
    pub mime: String,
    pub size: u64,
    /// Its Content-ID: a picture the message's HTML shows in place
    /// (`cid:`). Mail read before the extract kit 1.1.0 has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cid: Option<String>,
}

/// A message to send or keep as a draft (`POST /api/v1/mail/send`,
/// `/api/v1/mail/drafts`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MailDraft {
    /// The account's id or address.
    pub account: String,
    #[serde(default)]
    pub to: Vec<String>,
    #[serde(default)]
    pub cc: Vec<String>,
    #[serde(default)]
    pub bcc: Vec<String>,
    #[serde(default)]
    pub subject: String,
    /// Markdown (sent as text and HTML).
    #[serde(default)]
    pub body: String,
    /// The message this answers (an item id): same thread, In-Reply-To.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub attachments: Vec<AttachmentUpload>,
    /// Send later; default: after the undo window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_at: Option<UnixMs>,
    /// Replace this draft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_id: Option<String>,
}

/// A message on its way out (undo while pending).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Outgoing {
    pub id: String,
    pub send_at: UnixMs,
    /// pending, sending, sent, cancelled, failed.
    pub status: String,
    pub subject: String,
    pub to: Vec<String>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Calendar {
    pub account: String,
    pub id: String,
    pub summary: String,
    pub color: String,
    pub primary: bool,
    pub writable: bool,
    pub selected: bool,
}

/// An event, or one instance of a recurring one.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CalendarEvent {
    pub account: String,
    pub calendar_id: String,
    pub event_id: String,
    /// For an instance of a recurring event: its start (to change "this"
    /// or "following").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_start: Option<UnixMs>,
    pub summary: String,
    pub description: String,
    pub location: String,
    pub start: UnixMs,
    pub end: UnixMs,
    pub all_day: bool,
    pub recurring: bool,
    pub attendees: Vec<Attendee>,
    /// Your answer: accepted, declined, tentative, needsAction; "" when not
    /// invited (your own event).
    pub my_status: String,
    pub conference: String,
    pub html_link: String,
    /// Counts as busy (not free time, not declined).
    pub busy: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Attendee {
    pub email: String,
    pub name: String,
    pub response: String,
    pub me: bool,
}

/// Creating or changing an event (`/api/v1/calendar/events`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct EventEdit {
    pub account: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calendar_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    /// "this", "following" or "all" (for recurring events).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_start: Option<UnixMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<UnixMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<UnixMs>,
    #[serde(default)]
    pub all_day: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attendees: Option<Vec<String>>,
    /// RRULE etc. lines.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recurrence: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Contact {
    pub account: String,
    pub resource: String,
    pub name: String,
    pub emails: Vec<String>,
    pub phones: Vec<String>,
    pub orgs: Vec<String>,
    pub photo: String,
    /// The person in the memex's graph.
    #[serde(default)]
    pub thing_id: Option<String>,
}

/// Someone you write to who is not a contact yet.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ContactCandidate {
    pub email: String,
    pub name: String,
    /// Messages you sent them, and they sent you.
    pub sent: u32,
    pub received: u32,
}

/// A quiet offer to start a new session without dropping the old one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskShiftOffer {
    pub command_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskShiftChoice {
    pub command_id: String,
    /// True after starting fresh; false for Keep context.
    pub fresh: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskShiftHandover {
    pub prompt: String,
    pub attachments: Vec<AttachmentUpload>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct TaskShiftStatus {
    pub embedding_configured: bool,
    pub routing_configured: bool,
}
