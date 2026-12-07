//! Session lifecycle on the head: creation, input, sync from workers, and
//! live fan-out to UI subscribers.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use c6_api as api;
use c6_core::{WorkerId, now_ms};
use c6_proto::{
    CommandRejected, CreateSession, CredentialGrant, CredentialRequest, EphemeralEvent, ModelSpec, SessionCommand, SessionEvent,
    SessionEventBatch, UserInput, session_command, session_event,
};
use prost::Message;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::store::{IngestSource, NewCommand, SessionRow};
use crate::{HeadState, bad_request, conflict, convert, not_found};

/// SQL selection for unsolicited work, with `sessions` aliased as `s`.
/// An ended child can still owe a report or have live background work (even
/// an uncounted service). Explicit input/spec pulls don't use this selection.
macro_rules! background_session_sql {
    () => {
        "(s.parent_call_id IS NULL OR s.status NOT IN ('idle', 'failed') \
         OR (s.status = 'idle' AND s.end_reason = '' AND s.observed = 0) \
         OR s.awaiting > 0 OR s.notices_proceeding != 0 \
         OR s.id IN (SELECT child_id FROM remote_delegations WHERE state = 'waiting') \
         OR s.id IN (SELECT session_id FROM running_tasks))"
    };
}
pub(crate) use background_session_sql;

/// The worker could not confirm the request (unreachable, no answer, or
/// unconfirmed ownership): it can be retried (the head answers 503).
#[derive(Debug)]
pub struct WorkerUnreachable(pub String);

impl std::fmt::Display for WorkerUnreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WorkerUnreachable {}

fn unreachable(e: String) -> anyhow::Error {
    anyhow::Error::new(WorkerUnreachable(format!("the worker could not be asked: {e}")))
}

/// Settings keys, included in every new session's configuration.
pub const MCP_SERVERS: &str = "mcp_servers";
pub const SKILLS: &str = "skills";
pub const HOOKS: &str = "hooks";
pub const COMMANDS: &str = "commands";
pub const AGENTS: &str = "agents";
pub const WEB_SEARCH: &str = "web_search";
pub const POLICIES: &str = "policies";
pub const ROUTES: &str = "routes";

/// Per-session broadcast channels for stream subscribers.
#[derive(Default)]
pub struct LiveHub {
    channels: Mutex<HashMap<String, broadcast::Sender<api::StreamMsg>>>,
    recovery: Mutex<RecoveryBook>,
    /// Session → owning worker, to vet ephemeral events cheaply.
    /// Last restore per session, to rate-limit them.
    restores: Mutex<HashMap<String, std::time::Instant>>,
}

struct RecoveryStatus {
    status: api::SessionRecovery,
    worker: WorkerId,
    epoch: i64,
    heard: Instant,
    since: i64,
    expiry_announced: bool,
    parent_reported: bool,
}

#[derive(Default)]
struct RecoveryBook {
    live: HashMap<String, RecoveryStatus>,
    highest: HashMap<(String, WorkerId, i64), (String, Instant)>,
    cleared: HashMap<(String, WorkerId, i64, String), Instant>,
}

const RECOVERY_STATUS_LEASE: Duration = Duration::from_secs(45);
const RECOVERY_HISTORY_TTL: Duration = Duration::from_secs(300);

impl LiveHub {
    fn may_restore(&self, session_id: &str) -> bool {
        let mut r = self.restores.lock().unwrap();
        let now = std::time::Instant::now();
        match r.get(session_id) {
            Some(t) if now.duration_since(*t) < std::time::Duration::from_secs(60) => false,
            _ => {
                r.insert(session_id.to_owned(), now);
                true
            }
        }
    }

    pub fn subscribe(&self, session_id: &str) -> broadcast::Receiver<api::StreamMsg> {
        self.channels.lock().unwrap().entry(session_id.to_owned()).or_insert_with(|| broadcast::channel(1024).0).subscribe()
    }

    fn close(&self, session_id: &str) {
        self.channels.lock().unwrap().remove(session_id);
    }

    pub(crate) fn publish(&self, session_id: &str, msg: api::StreamMsg) {
        let mut channels = self.channels.lock().unwrap();
        if let Some(tx) = channels.get(session_id)
            && tx.send(msg).is_err()
        {
            channels.remove(session_id); // no subscribers left
        }
    }
}

/// Do not replay an old owner's otherwise unexpired status after a move.
pub(crate) async fn recovery_status(st: &HeadState, session_id: &str) -> Option<api::SessionRecovery> {
    let (worker, epoch, status) = st
        .hub
        .recovery
        .lock()
        .unwrap()
        .live
        .get(session_id)
        .filter(|s| s.heard.elapsed() < RECOVERY_STATUS_LEASE)
        .map(|s| (s.worker, s.epoch, s.status.clone()))?;
    st.store.session_routable(session_id, worker, epoch).await.ok()?.then_some(status)
}

pub(crate) struct RecoveryAttention {
    pub id: String,
    pub realm: String,
    pub title: String,
    pub since: i64,
    pub notice_waiting: bool,
}

/// Find current recovery stops with one lookup for the live memory snapshot, not
/// a lookup per session. Read ownership and the move gate just as recovery_status does.
pub(crate) async fn recovery_attention(
    st: &HeadState,
    ids: Option<&std::collections::HashSet<&str>>,
) -> anyhow::Result<Vec<RecoveryAttention>> {
    let candidates: Vec<_> = st
        .hub
        .recovery
        .lock()
        .unwrap()
        .live
        .iter()
        .filter(|(id, s)| {
            !s.status.automatic && s.heard.elapsed() < RECOVERY_STATUS_LEASE && ids.is_none_or(|ids| ids.contains(id.as_str()))
        })
        .map(|(id, s)| (id.clone(), s.worker.to_string(), s.epoch, s.since))
        .collect();
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    Ok(st
        .store
        .recovery_attention(&candidates)
        .await?
        .into_iter()
        .map(|(id, realm, title, since, notice_waiting)| RecoveryAttention { id, realm, title, since, notice_waiting })
        .collect())
}

fn recovery_attention_changed(st: &HeadState) {
    st.registry.bump();
    st.attention.changed();
}

/// Reads always enforce the exact lease; this wakes live lists when a worker
/// disappears without clearing its status. Keep incident history for deduplication.
pub(crate) fn recovery_attention_expired(st: &HeadState) {
    let mut book = st.hub.recovery.lock().unwrap();
    let mut changed = false;
    for s in book.live.values_mut() {
        if !s.expiry_announced && s.heard.elapsed() >= RECOVERY_STATUS_LEASE {
            s.expiry_announced = true;
            changed = true;
        }
    }
    drop(book);
    if changed {
        recovery_attention_changed(st);
    }
}

pub async fn create(st: &HeadState, req: api::CreateSession) -> anyhow::Result<api::Session> {
    create_as(st, req, "").await
}

/// Creates a session with server-authenticated provenance on its first input.
pub async fn create_from(st: &HeadState, req: api::CreateSession, caller: &crate::realms::Caller) -> anyhow::Result<api::Session> {
    create_linked_with_origin(st, req, "", None, caller.api_origin(), caller.human_origin(st.auth.required), false).await
}

/// Only a task-card start records this provenance on its initial command.
pub async fn create_from_task_card(st: &HeadState, req: api::CreateSession) -> anyhow::Result<api::Session> {
    create_linked_with_origin(st, req, "", None, None, false, true).await
}

/// A session acting as an app instance in its realm (docs/apps.md §5.3),
/// or as the realm (`instance` empty). Only the head starts sessions as an
/// instance: from its templates, triggers and operations.
pub async fn create_as(st: &HeadState, req: api::CreateSession, instance: &str) -> anyhow::Result<api::Session> {
    create_linked(st, req, instance, None).await
}

/// What makes a new session a remote subagent (docs/remote-subagents.md):
/// whose call it works for, in which tree, and from which template.
pub struct Link {
    pub parent_id: String,
    pub parent_call_id: String,
    pub root_id: String,
    /// Its depth in the tree (the parent's plus one).
    pub depth: u32,
    pub template: String,
    pub colour: String,
    pub capability: Option<crate::project_contract::RunStart>,
}

/// A session, linked to a parent's call when `link` is set: the parent's
/// call waits on its first turn.
pub async fn create_linked(st: &HeadState, req: api::CreateSession, instance: &str, link: Option<Link>) -> anyhow::Result<api::Session> {
    create_linked_with_origin(st, req, instance, link, None, false, false).await
}

/// The HTTP caller's provenance for the initial prompt, never request-body
/// fields. Internal callers keep using create_linked with unknown origin.
async fn create_linked_with_origin(
    st: &HeadState,
    req: api::CreateSession,
    instance: &str,
    link: Option<Link>,
    api_origin: Option<c6_proto::ApiMessageOrigin>,
    human_origin: bool,
    task_card: bool,
) -> anyhow::Result<api::Session> {
    let worker_id = WorkerId(req.worker_id);
    let worker = st.store.worker(worker_id).await?.ok_or_else(|| bad_request("no such worker"))?;
    if worker.revoked_at.is_some() {
        return Err(bad_request("worker is revoked"));
    }
    if worker.role == "head" {
        return Err(bad_request("that is the head itself; ask the assistant instead (POST /api/v1/assistant)"));
    }
    if worker.role == "memex" {
        return Err(bad_request(format!("{} is the memex, which runs no sessions; pick a worker", worker.name)));
    }
    let mut effort = check_effort(req.effort.clone())?;
    // No folder: the worker gives the session a scratch workspace.
    if req.cwd.trim().is_empty() && req.worktree && req.ssh.is_none() {
        if task_card {
            return Err(bad_request(format!("A Git worktree needs a repository folder. Use {} on the task card.",
                api::TASK_START_WITHOUT_WORKTREE)));
        }
        return Err(bad_request("a git worktree needs a folder"));
    }
    let mut ssh = req.ssh.as_deref().map(str::trim).unwrap_or("").to_owned();
    // A host from the inventory (by name or target): its target and labels.
    let mut req_labels = req.labels.clone();
    if !ssh.is_empty()
        && let Some(h) = crate::hosts::lookup(st, &ssh).await?
    {
        ssh = h.target.trim().to_owned();
        req_labels.extend(h.labels.iter().cloned());
    }
    if !ssh.is_empty() {
        if ssh.starts_with('-') || ssh.contains(char::is_whitespace) {
            return Err(bad_request("an SSH target is user@host or a host alias"));
        }
        if req.worktree {
            return Err(bad_request("git worktrees are for folders on the worker, not SSH targets"));
        }
    }
    let labels = check_labels(&req_labels)?;
    let realm = req.realm.clone().filter(|r| !r.trim().is_empty()).unwrap_or_else(|| crate::realms::HOME.to_owned());
    crate::realms::check_for_sessions(st, &realm).await?;
    if !instance.is_empty() && crate::instances::get(&st.store.pool, &realm, instance).await?.is_none() {
        return Err(bad_request(format!("no app {instance:?} is installed in realm {realm}")));
    }
    if !crate::realms::available(&worker.realms, &realm) {
        return Err(bad_request(format!("{} is not available to realm {realm}", worker.name)));
    }
    let cwd = req.cwd.trim().to_owned();
    // Only an explicit negative probe is conclusive. A disconnected/old worker
    // or an inconclusive probe retains the usual worker-side start checks.
    if task_card
        && req.worktree
        && ssh.is_empty()
        && let Ok(status) = st.registry.call(worker_id, "git.status", json!({"path": cwd}), Duration::from_secs(5)).await
        && status["repo"].as_bool() == Some(false)
    {
        return Err(bad_request(format!(
            "The task's folder is not a Git repository. Use {} on the task card.",
            api::TASK_START_WITHOUT_WORKTREE
        )));
    }
    let (connection_id, model, mut subagent_model, mut subagent_connection_id, mut subagent_effort, tools) = {
        let mut route_labels = labels.clone();
        route_labels.extend(api::labels::auto_labels(&worker.name, "", if cwd.starts_with('/') { &cwd } else { "" }, "", "", &ssh));
        if let Some(why) = crate::usage::blocked(st, &route_labels, &realm).await? {
            return Err(bad_request(format!("not started: {why}")));
        }
        let routed = route(st, &req.connection_id, &req.model, &route_labels, &realm).await?;
        if effort.is_none() {
            effort = check_effort(Some(routed.effort))?;
        }
        (routed.connection, routed.model, routed.subagent_model, routed.subagent_connection, routed.subagent_effort, routed.tools)
    };
    if let Some(c) = st.store.effective_connection(&connection_id).await? {
        if !crate::realms::available(&c.realms, &realm) {
            return Err(bad_request(format!("the connection {} is not available to realm {realm}", c.name)));
        }
        crate::pools::not_for_sessions(&c, "a session")?;
    }
    let selected = normalize_subagent_choice(
        req.subagent_connection_id.as_deref().unwrap_or_default(),
        req.subagent_model.as_deref().unwrap_or_default(),
        req.subagent_effort.as_deref().unwrap_or_default(),
    )?;
    if !selected.is_empty() {
        let base_id = if subagent_connection_id.is_empty() { &connection_id } else { &subagent_connection_id };
        let base_model = if subagent_model.is_empty() { &model } else { &subagent_model };
        let c = validate_subagent_connection(st, worker_id, &realm, !ssh.is_empty(), base_id, &selected).await?;
        subagent_model = default_subagent_model(&c, base_id, base_model, &selected)?;
        subagent_connection_id = c.id;
        if req.subagent_effort.is_some() {
            subagent_effort = selected.effort;
        }
    }
    let now = now_ms();
    let prompt = req.prompt.as_deref().map(str::trim).filter(|p| !p.is_empty());
    let files = attachments(&req.attachments)?;
    if prompt.is_none() && !files.is_empty() {
        return Err(bad_request("attachments need a prompt"));
    }
    let named_by_first_line = req.title.as_deref().is_none_or(|t| t.trim().is_empty());
    let incognito = req.incognito || link.as_ref().is_some_and(|l| st.store.is_incognito(&l.parent_id));
    let title = if incognito {
        "Incognito".into()
    } else {
        req.title.clone().filter(|t| !t.trim().is_empty()).unwrap_or_else(|| default_title(prompt))
    };
    let row = SessionRow {
        incognito,
        id: Uuid::now_v7().to_string(),
        worker_id: worker_id.to_string(),
        ownership_epoch: 0,
        title,
        cwd,
        connection_id,
        model,
        status: "starting".into(),
        error: None,
        effort,
        parent_id: None,
        parent_call_id: None,
        fork_seq: None,
        created_at: now,
        updated_at: now,
        last_seq: 0,
        archived: 0,
        labels: serde_json::to_string(&labels)?,
        worker_name: worker.name.clone(),
        repo: String::new(),
        folder: String::new(),
        home: String::new(),
        ssh_target: ssh.clone(),
        awaiting: 0,
        notice_waiting_at: None,
        notices_proceeding: false,
        subagent_model,
        subagent_connection_id,
        subagent_effort,
        topology_models: "{}".into(),
        tools: serde_json::to_string(&tools)?,
        realm,
        agent: String::new(),
        end_reason: String::new(),
        root_id: None,
        observed: false,
        instance: instance.to_owned(),
        colour: String::new(),
        remote_template: String::new(),
    };
    let mut row = match &link {
        Some(l) => SessionRow {
            parent_id: Some(l.parent_id.clone()),
            parent_call_id: Some(l.parent_call_id.clone()),
            root_id: Some(l.root_id.clone()),
            colour: l.colour.clone(),
            remote_template: l.template.clone(),
            ..row
        },
        None => row,
    };
    let mut spec = session_spec(st, &row, Vec::new(), Some(&req)).await?;
    if incognito && (spec.worktree || !spec.ssh_target.is_empty()) {
        return Err(bad_request(
            "Incognito sessions need a local folder or scratch space; they do not start SSH sessions or make worktrees",
        ));
    }
    if let Some(run) = link.as_ref().and_then(|l| l.capability.as_ref()) {
        spec.running_capabilities.push(run.name.clone());
        crate::project_contract::filter_spec(st, &row.realm, &mut spec, &run.contract).await?;
    }
    if spec.topology_json.is_some() && !worker_supports_topology(st, worker_id) {
        return Err(bad_request(format!("connect or update {} before starting a topology session there", worker.name)));
    }
    if !req.topology_models.is_empty() {
        let json = spec.topology_json.as_deref().ok_or_else(|| bad_request("role models need a topology session"))?;
        let topology: api::topology::Topology = serde_json::from_str(json)?;
        check_role_models_worker(st, worker_id)?;
        let mut models = api::topology::RoleModels::new();
        for (role, choice) in &req.topology_models {
            check_task_role(&topology, role)?;
            let choice = normalize_subagent_choice(&choice.connection_id, &choice.model, &choice.effort)?;
            validate_role_choice(st, &row, worker_id, &choice).await?;
            if !choice.is_empty() {
                models.insert(role.clone(), choice);
            }
        }
        row.topology_models = serde_json::to_string(&models)?;
        let connections = subagent_catalog(&spec.subagent_connections_json)?.0;
        spec.subagent_connections_json = serde_json::to_string(&api::SubagentCatalog::new(connections, models))?;
    }
    spec.depth = link.as_ref().map_or(0, |l| l.depth);
    // How its worktree is made (docs/dev-starts.md §2): {{name}} from its
    // title; the worker fills in {{id}}.
    if spec.worktree {
        let mut o = req.worktree_options.clone().unwrap_or_default();
        o.branch = api::starts::branch_name(&o.branch, &row.title, None);
        api::starts::check_options(&o).map_err(bad_request)?;
        if !incognito && req.worktree_options.is_some() {
            let template = labels.iter().find_map(|l| l.strip_prefix("template:")).unwrap_or("");
            crate::starts::remember(st, &row.id, &o, template).await?;
        }
        spec.worktree_spec = Some(c6_proto::WorktreeSpec {
            branch: o.branch,
            base: o.base.trim().to_owned(),
            fetch: o.fetch,
            track: o.track,
            setup: o.setup,
        });
    }
    // Context from the memex, for what is known at creation.
    let mut brief_labels = labels.clone();
    brief_labels.extend(api::labels::auto_labels(
        &worker.name,
        "",
        if row.cwd.starts_with('/') { &row.cwd } else { "" },
        "",
        "",
        &row.ssh_target,
    ));
    let input_id = Uuid::now_v7().to_string();
    // The parent's call waits on the turn that takes the first message.
    if !incognito && let (Some(l), Some(_)) = (&link, prompt) {
        st.store.add_remote_delegation(&input_id, &row.id, &l.parent_id, &l.parent_call_id).await?;
    }
    let brief = Brief { labels: brief_labels, text: prompt.unwrap_or("").to_owned() };
    // Your session with its first line for a title is named after its
    // first turn (waiting for it before that can end).
    if !incognito && link.is_none() && named_by_first_line {
        crate::naming::expect(st, &row.id).await?;
    }
    let first = prompt.map(|p| UserInput {
        text: p.to_owned(),
        attachments: files,
        api_origin,
        human_origin,
        task_card_origin: if task_card { c6_proto::TaskCardOrigin::Start as i32 } else { 0 },
        ..Default::default()
    });
    insert(st, row, spec, first, input_id, Some(brief), link.and_then(|l| l.capability)).await
}

/// A conversation with the assistant (it runs in the head).
pub async fn create_assistant(st: &HeadState, req: api::AskAssistant) -> anyhow::Result<api::Session> {
    create_assistant_with_origin(st, req, None, false).await
}

pub async fn create_assistant_from(st: &HeadState, req: api::AskAssistant, caller: &crate::realms::Caller) -> anyhow::Result<api::Session> {
    create_assistant_with_origin(st, req, caller.api_origin(), caller.human_origin(st.auth.required)).await
}

/// As create_assistant, carrying only server-authenticated caller provenance.
async fn create_assistant_with_origin(
    st: &HeadState,
    req: api::AskAssistant,
    api_origin: Option<c6_proto::ApiMessageOrigin>,
    human_origin: bool,
) -> anyhow::Result<api::Session> {
    let prompt = req.prompt.trim();
    if prompt.is_empty() {
        return Err(bad_request("ask something"));
    }
    let head_id = st.assistant.head_id().ok_or_else(|| bad_request("the assistant is starting; try again"))?;
    // The realm it works in: the one you are looking at, else root (all
    // realms, with administration).
    let realm = req.realm.as_deref().map(str::trim).filter(|r| !r.is_empty()).unwrap_or(crate::realms::ROOT).to_owned();
    // The model you picked for it, else the assistant's.
    let picked = req.connection.as_deref().map(str::trim).filter(|c| !c.is_empty());
    let (connection_id, model) = match picked {
        Some(c) => {
            let row = st
                .store
                .effective_connections()
                .await?
                .into_iter()
                .find(|x| x.id == c || x.name == c)
                .ok_or_else(|| bad_request(format!("no connection {c:?}")))?;
            let model = req.model.as_deref().map(str::trim).filter(|m| !m.is_empty()).map(str::to_owned).or(row.default_model.clone());
            match model {
                Some(m) => (row.id, m),
                None => route_for(st, &row.id, "", &[crate::assistant::LABEL.to_owned()]).await?,
            }
        }
        None => crate::assistant::model(st, &realm).await?,
    };
    let connection = st.store.effective_connection(&connection_id).await?.ok_or_else(|| bad_request("no such connection"))?;
    if connection.kind == "claude_code" && st.claude_bin().is_none() {
        return Err(bad_request(
            "Ask on Claude Code runs `claude` on the head's machine, and it isn't on its PATH there: install it and sign in, or pick another model",
        ));
    }
    if picked.is_some() && !crate::realms::available(&connection.realms, &realm) {
        return Err(bad_request(format!("the connection {} is not available to realm {realm}", connection.name)));
    }
    if !crate::realms::exists(st, &realm).await? || realm == crate::realms::COMMONS {
        return Err(bad_request(format!("no realm {realm:?} for the assistant")));
    }
    let mut labels = vec![crate::assistant::LABEL.to_owned()];
    if req.personal {
        labels.push(api::ASSISTANT_PERSONAL.to_owned());
    }
    if let Some(why) = crate::usage::blocked(st, &labels, &realm).await? {
        return Err(bad_request(format!("not started: {why}")));
    }
    let now = now_ms();
    let row = SessionRow {
        id: Uuid::now_v7().to_string(),
        incognito: false,
        worker_id: head_id.to_string(),
        ownership_epoch: 0,
        title: default_title(Some(prompt)),
        cwd: String::new(),
        connection_id: connection_id.clone(),
        model: model.clone(),
        status: "starting".into(),
        error: None,
        effort: None,
        parent_id: None,
        parent_call_id: None,
        fork_seq: None,
        created_at: now,
        updated_at: now,
        last_seq: 0,
        archived: 0,
        labels: serde_json::to_string(&labels)?,
        worker_name: "head".into(),
        repo: String::new(),
        folder: String::new(),
        home: String::new(),
        ssh_target: String::new(),
        awaiting: 0,
        notice_waiting_at: None,
        notices_proceeding: false,
        subagent_model: String::new(),
        subagent_connection_id: String::new(),
        subagent_effort: String::new(),
        topology_models: "{}".into(),
        tools: "[]".into(),
        realm: realm.clone(),
        agent: String::new(),
        end_reason: String::new(),
        root_id: None,
        observed: false,
        instance: String::new(),
        colour: String::new(),
        remote_template: String::new(),
    };
    let limits = subagent_limits(st, Some(&realm)).await?;
    let spec = CreateSession {
        model: Some(ModelSpec {
            connection_id,
            model,
            max_output_tokens: 0,
            effort: String::new(),
            compact_at_percent: compact_at(&connection),
            connection_kind: connection.kind,
        }),
        base_prompt: crate::assistant::prompt(st, &req.context, &realm).await,
        keep_warm_json: Some(serde_json::to_string(&limits.keep_warm)?),
        background_progress_json: Some(serde_json::to_string(&limits.background_progress)?),
        liveness_process_sample_seconds: Some(limits.liveness_process_sample_seconds),
        liveness_process_stall_seconds: Some(limits.liveness_process_stall_seconds),
        labels,
        notice_quiet_seconds: limits.notice_quiet_seconds,
        notice_max_wait_seconds: limits.notice_max_wait_seconds,
        notice_no_progress_limit: limits.notice_no_progress_limit,
        notice_failure_relaunch_limit: limits.notice_failure_relaunch_limit,
        notice_tokens_per_hour: limits.notice_tokens_per_hour,
        notice_loop_backoff_rounds: limits.notice_loop_backoff_rounds,
        notice_loop_backoff_max_seconds: limits.notice_loop_backoff_max_seconds,
        session_recovery_seconds: limits.session_recovery_seconds,
        disk_recovery_initial_seconds: limits.disk_recovery_initial_seconds,
        disk_recovery_max_seconds: limits.disk_recovery_max_seconds,
        disk_warning_percent: Some(limits.disk_warning_percent),
        disk_warning_bytes: Some(limits.disk_warning_bytes),
        ..Default::default()
    };
    crate::naming::expect(st, &row.id).await?;
    let first = UserInput { text: prompt.to_owned(), api_origin, human_origin, ..Default::default() };
    let session = insert(st, row, spec, Some(first), Uuid::now_v7().to_string(), None, None).await?;
    crate::assistant::started(&session.id);
    Ok(session)
}

/// The connection and model a new session with these labels gets.
pub async fn route_for(st: &HeadState, connection: &str, model: &str, labels: &[String]) -> anyhow::Result<(String, String)> {
    let r = route(st, connection, model, labels, crate::realms::ROOT).await?;
    Ok((r.connection, r.model))
}

/// A side chat on `parent_id`, branching after event `anchor_seq`.
pub async fn create_side_chat(st: &HeadState, parent_id: &str, req: api::CreateSideChat) -> anyhow::Result<api::Session> {
    create_side_chat_with_origin(st, parent_id, req, None, false).await
}

pub async fn create_side_chat_from(
    st: &HeadState,
    parent_id: &str,
    req: api::CreateSideChat,
    caller: &crate::realms::Caller,
) -> anyhow::Result<api::Session> {
    create_side_chat_with_origin(st, parent_id, req, caller.api_origin(), caller.human_origin(st.auth.required)).await
}

/// As create_side_chat, carrying only server-authenticated caller provenance.
async fn create_side_chat_with_origin(
    st: &HeadState,
    parent_id: &str,
    req: api::CreateSideChat,
    api_origin: Option<c6_proto::ApiMessageOrigin>,
    human_origin: bool,
) -> anyhow::Result<api::Session> {
    let parent = st.store.session(parent_id).await?.ok_or_else(|| not_found("no such session"))?;
    if parent.status == "failed" {
        return Err(bad_request("the session failed to start"));
    }
    let prompt = req.prompt.trim();
    if prompt.is_empty() || req.model.trim().is_empty() {
        return Err(bad_request("a question and a model are required"));
    }
    let effort = check_effort(req.effort.clone())?;
    // The parent's real directory (its worktree, if it has one).
    let started = st.store.events_after(parent_id, 0, 1).await?;
    let cwd = match started.first().and_then(|e| e.kind.as_ref()) {
        Some(session_event::Kind::Started(s)) => s.cwd.clone(),
        _ => return Err(bad_request("the session has not started yet")),
    };
    let now = now_ms();
    let row = SessionRow {
        id: Uuid::now_v7().to_string(),
        incognito: false,
        worker_id: parent.worker_id.clone(),
        ownership_epoch: 0,
        title: default_title(Some(prompt)),
        cwd,
        connection_id: req.connection_id.clone(),
        model: req.model.trim().to_owned(),
        status: "starting".into(),
        error: None,
        effort,
        parent_id: Some(parent.id.clone()),
        parent_call_id: None,
        fork_seq: Some(req.anchor_seq as i64),
        created_at: now,
        updated_at: now,
        last_seq: 0,
        archived: 0,
        // A side chat has its parent's labels.
        labels: parent.labels.clone(),
        worker_name: parent.worker_name.clone(),
        repo: parent.repo.clone(),
        folder: parent.folder.clone(),
        home: parent.home.clone(),
        ssh_target: parent.ssh_target.clone(),
        awaiting: 0,
        notice_waiting_at: None,
        notices_proceeding: false,
        subagent_model: parent.subagent_model.clone(),
        subagent_connection_id: parent.subagent_connection_id.clone(),
        subagent_effort: parent.subagent_effort.clone(),
        topology_models: "{}".into(),
        tools: parent.tools.clone(),
        // A side chat is in its parent's realm.
        realm: parent.realm.clone(),
        agent: String::new(),
        end_reason: String::new(),
        root_id: Some(parent.root_id.clone().unwrap_or_else(|| parent.id.clone())),
        observed: false,
        // And acts as what its parent acts as.
        instance: parent.instance.clone(),
        // A side chat has its parent's colour.
        colour: parent.colour.clone(),
        remote_template: String::new(),
    };
    let seed = fork_seed(st, &parent, req.anchor_seq).await?;
    let spec = session_spec(st, &row, seed, None).await?;
    let first = UserInput { text: prompt.to_owned(), api_origin, human_origin, ..Default::default() };
    insert(st, row, spec, Some(first), Uuid::now_v7().to_string(), None, None).await
}

fn check_effort(effort: Option<String>) -> anyhow::Result<Option<String>> {
    const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];
    let effort = effort.filter(|e| !e.is_empty());
    if let Some(e) = &effort
        && !EFFORTS.contains(&e.as_str())
    {
        return Err(bad_request(format!("effort must be one of {}", EFFORTS.join(", "))));
    }
    Ok(effort)
}

/// The worker-side spec of a session, from its row. `seed` is the branched-
/// from conversation of a side chat.
/// Your policies, after the built-in one: agents' mail and invitations
/// wait for your approval (unless you turned that off).
async fn with_builtin_policies(st: &HeadState, yours: String) -> String {
    let on = crate::memex::settings(st).await.ok().and_then(|s| s.send_needs_approval).unwrap_or(true);
    let mut list: Vec<serde_json::Value> = serde_json::from_str(&yours).unwrap_or_default();
    if on {
        list.insert(
            0,
            serde_json::json!({
                "name": "Sending mail, invitations and chat messages needs your approval",
                "tools": "^(mail_send|MailSend|calendar_create|CalendarCreate|calendar_rsvp|CalendarRsvp|chat_post|ChatPost|chat_edit|ChatEdit|chat_delete|ChatDelete)$",
                "action": "ask",
                "message": "An agent wants to send mail, answer or send an invitation, or post in Slack in your name.",
            }),
        );
    }
    // The guard watcher: calls matching its pattern are judged before they
    // run, and a risky one waits for you (docs/watchers.md §5.6).
    if let Some(g) = crate::watchers::def(st, "guard").await.filter(|g| g.enabled && !g.pattern.is_empty()) {
        list.insert(
            0,
            serde_json::json!({
                "name": "Guard (watcher)",
                "applies_to": g.applies_to,
                "pattern": g.pattern,
                "action": "judge",
                "message": "The guard watcher judged this risky.",
            }),
        );
    }
    serde_json::to_string(&list).unwrap_or(yours)
}

pub(crate) async fn session_project(
    st: &HeadState,
    row: &SessionRow,
    work: Option<&str>,
) -> anyhow::Result<(Option<String>, Option<api::project_contract::ProjectContract>)> {
    // Explicit membership is persisted after creation, so resolve it before
    // the first turn, even for a project without a contract.
    if let Some(work) = work.map(str::trim) {
        let id = match work.strip_prefix("project:") {
            Some(id) => Some(id.to_owned()),
            None => crate::work::project_of(st, work).await,
        };
        if let Some(id) = id
            && let Some(project) = crate::projects::load(st, &id).await?.filter(|p| p.realm == row.realm)
        {
            return Ok((Some(id), project.fields.contract_history.last().cloned()));
        }
    }
    if let Some((id, contract)) = crate::project_contract::for_row(st, row).await? {
        return Ok((Some(id), Some(contract)));
    }
    // for_row returns no ID for a project that has not adopted a contract.
    // Use the same direct membership and same-realm ancestry in that case.
    let mut current = row.clone();
    let mut seen = std::collections::HashSet::new();
    while current.realm == row.realm && seen.insert(current.id.clone()) {
        let mut project = crate::projects::of_session(st, &current.id).await;
        if project.is_none() {
            for work in crate::work::holding(st, &format!("session:{}", current.id)).await? {
                if let Some(id) = crate::work::project_of(st, &work).await {
                    project = Some(id);
                    break;
                }
            }
        }
        if let Some(id) = project
            && crate::projects::load(st, &id).await?.is_some_and(|p| p.realm == row.realm)
        {
            return Ok((Some(id), None));
        }
        let Some(parent) = &current.parent_id else { break };
        let Some(parent) = st.store.session(parent).await? else { break };
        current = parent;
    }
    Ok((None, None))
}

async fn session_spec(
    st: &HeadState,
    row: &SessionRow,
    seed: Vec<SessionEvent>,
    start: Option<&api::CreateSession>,
) -> anyhow::Result<CreateSession> {
    let connection = st.store.effective_connection(&row.connection_id).await?.ok_or_else(|| bad_request("no such connection"))?;
    let (project, contract) = session_project(st, row, start.and_then(|req| req.work.as_deref())).await?;
    let selected = start.and_then(|req| {
        req.topology
            .as_deref()
            // A linked template is an external delegation, not an assignment
            // to the calling project's default topology.
            .or_else(|| contract.as_ref().filter(|_| row.remote_template.is_empty())?.content.default_topology.as_deref())
            .filter(|id| !id.is_empty())
    });
    let (topology_json, topology_role_json, topology_prompt, topology_worktree) = if let Some(id) = selected {
        let topology = crate::topologies::get(st, &row.realm, id).await?;
        let prompt = crate::topologies::render_lead(st, &row.realm, &topology).await;
        let lead = topology.role("lead");
        (
            Some(serde_json::to_string(&topology)?),
            lead.map(serde_json::to_string).transpose()?,
            Some(prompt),
            lead.is_some_and(|role| role.capabilities.own_worktree),
        )
    } else {
        (None, None, None, false)
    };
    if topology_worktree {
        if !row.ssh_target.is_empty() {
            return Err(bad_request("the topology lead requires its own worktree, which is unavailable over SSH"));
        }
        if row.cwd.is_empty() {
            return Err(bad_request("the topology lead requires its own worktree; select a repository folder"));
        }
    }
    let journal_topology = if start.is_none() {
        original_topology(st, row).await?.map(|(_, spec)| journal_topology(&spec)).transpose()?.map(|topology| topology.id)
    } else {
        None
    };
    let topology = selected.or(journal_topology.as_deref());
    let mut config = session_config(st, row, contract.as_ref()).await?;
    config.memories_json = crate::memory::snapshot_for_session(st, row, project.as_deref(), topology, row.last_seq == 0).await?;
    materialize_runtime_settings(&mut config, project.as_deref(), topology);
    let mut spec = CreateSession {
        incognito: row.incognito,
        model: Some(ModelSpec {
            connection_id: row.connection_id.clone(),
            model: row.model.clone(),
            max_output_tokens: 0,
            effort: row.effort.clone().unwrap_or_default(),
            connection_kind: connection.kind.clone(),
            compact_at_percent: compact_at(&connection),
        }),
        cwd: row.cwd.clone(),
        worktree: topology_worktree || start.is_some_and(|req| req.worktree),
        topology_json,
        topology_role_json,
        topology_prompt,
        labels: row.head_labels(),
        ssh_target: row.ssh_target.clone(),
        subagent_model: row.subagent_model.clone(),
        subagent_target: config.subagent_target.clone(),
        subagent_target_explicit: !row.subagent_model.is_empty() || !row.subagent_connection_id.is_empty(),
        seed,
        ..Default::default()
    };
    spec.apply_derived(&config);
    Ok(spec)
}

/// These selectors refer to real membership, not caller-supplied labels.
pub(crate) fn runtime_scope_matches(selector: &str, project: Option<&str>, topology: Option<&str>) -> Option<bool> {
    let (kind, id) = selector.trim().split_once(':')?;
    let actual = match kind {
        "project" => project,
        "topology" => topology,
        _ => return None,
    };
    Some(!id.is_empty() && actual == Some(id))
}

/// The head drops entries with unmatched scopes and replaces matched selectors
/// on the outgoing copy to preserve specificity. The worker still checks
/// ordinary label selectors against its own runtime context.
fn materialize_runtime_settings(spec: &mut CreateSession, project: Option<&str>, topology: Option<&str>) {
    let matches_scope = |selector: &str| runtime_scope_matches(selector, project, topology);
    fn materialize(json: &mut String, retain: impl FnMut(&mut Value) -> bool) {
        if let Ok(mut entries) = serde_json::from_str::<Vec<Value>>(json) {
            entries.retain_mut(retain);
            *json = Value::Array(entries).to_string();
        }
    }
    materialize(&mut spec.memories_json, |note| {
        if note["_memory_scope_verified"].as_bool() == Some(true) {
            return true;
        }
        match note["scope"].as_str().and_then(matches_scope) {
            Some(false) => false,
            Some(true) => {
                note["scope"] = Value::String(String::new());
                true
            }
            None => true,
        }
    });
    for list in [&mut spec.skills_json, &mut spec.hooks_json, &mut spec.policies_json] {
        materialize(list, |entry| {
            let Some(selectors) = entry.get_mut("applies_to").and_then(Value::as_array_mut) else { return true };
            for selector in selectors {
                match selector.as_str().and_then(matches_scope) {
                    Some(false) => return false,
                    Some(true) => *selector = Value::String(api::labels::VERIFIED_SCOPE_SELECTOR.to_owned()),
                    None => {}
                }
            }
            true
        });
    }
}

/// Realm/instance-derived settings, shared by creation and refresh. Session
/// identity, model choices, transcript and runtime state are not settings.
async fn session_config(
    st: &HeadState,
    row: &SessionRow,
    contract: Option<&api::project_contract::ProjectContract>,
) -> anyhow::Result<CreateSession> {
    let running_capabilities = crate::project_contract::running_capabilities(st, row).await?;
    let mut effective = contract.cloned();
    if let Some(contract) = &mut effective {
        contract.content.capabilities.retain(|c| !running_capabilities.contains(&c.value.name));
    }
    let contract = effective.as_ref();
    let project_contract_json = contract.map(crate::project_contract::worker_json).transpose()?;
    let project_contract_prompt = match contract {
        Some(contract) => Some(crate::project_contract::render(st, &row.realm, contract).await),
        None => None,
    };
    let memex = crate::memex::ready(st);
    let scope = crate::memex::scope_for(st, &row.realm, &row.all_labels()).await;
    let connections = st.store.effective_connections().await?;
    let subagent_connections = subagent_connections(&connections, &row.realm, !row.ssh_target.is_empty());
    let limits = subagent_limits(st, Some(&row.realm)).await?;
    // carbon6's prompts as the session's realm has them (docs/os.md §4.6).
    let base = crate::prompts::get(st, "session.base", &row.realm).await;
    let base_prompt =
        if row.fork_seq.is_some() { format!("{base}\n\n{}", crate::prompts::get(st, "session.side_chat", &row.realm).await) } else { base };
    Ok(CreateSession {
        base_prompt,
        project_contract_json,
        project_contract_prompt,
        running_capabilities,
        mcp_servers_json: st.store.setting_in(MCP_SERVERS, &row.realm, &row.instance).await?.unwrap_or_else(|| "[]".into()),
        skills_json: st.store.setting_in(SKILLS, &row.realm, &row.instance).await?.unwrap_or_else(|| "[]".into()),
        hooks_json: st.store.setting_in(HOOKS, &row.realm, &row.instance).await?.unwrap_or_else(|| "[]".into()),
        agents_json: st.store.setting_in(AGENTS, &row.realm, &row.instance).await?.unwrap_or_else(|| "[]".into()),
        // Its realm's secrets, and root's it has none of.
        secrets_json: serde_json::to_string(&st.store.secrets_for(&row.realm).await?)?,
        web_search_json: st.store.setting_for(WEB_SEARCH, &row.realm).await?.unwrap_or_default(),
        policies_json: with_builtin_policies(st, st.store.setting_in(POLICIES, &row.realm, &row.instance).await?.unwrap_or_default()).await,
        // This is the session's saved routing cap, not a newly selected
        // route. Refresh must not widen a delegated session's authority.
        tools: serde_json::from_str(&row.tools)?,
        subagent_target: subagent_target(row, &connections),
        subagent_connections_json: serde_json::to_string(&api::SubagentCatalog::new(
            subagent_connections,
            serde_json::from_str(&row.topology_models)?,
        ))?,
        memex_tools: memex,
        memex_mail: memex && scope.iter().any(|k| k == "email"),
        memex_calendar: memex && scope.iter().any(|k| k == "event"),
        memex_chat: memex && scope.iter().any(|k| k == "chat"),
        prompts_json: crate::prompts::for_worker(st, &row.realm).await,
        max_subagent_depth: limits.max_depth,
        max_running_subagents: limits.max_running,
        subagent_templates_json: serde_json::to_string(&crate::templates::for_subagents(st, &row.realm, &row.instance).await)?,
        auto_turns_per_hour: 0,
        notice_quiet_seconds: limits.notice_quiet_seconds,
        notice_max_wait_seconds: limits.notice_max_wait_seconds,
        notice_no_progress_limit: limits.notice_no_progress_limit,
        notice_failure_relaunch_limit: limits.notice_failure_relaunch_limit,
        notice_tokens_per_hour: limits.notice_tokens_per_hour,
        notice_loop_backoff_rounds: limits.notice_loop_backoff_rounds,
        notice_loop_backoff_max_seconds: limits.notice_loop_backoff_max_seconds,
        claude_code_idle_minutes: limits.claude_code_idle_minutes,
        claude_code_trim_enabled: Some(limits.claude_code_trim_enabled),
        claude_code_trim_at: limits.claude_code_trim_at,
        keep_warm_json: Some(serde_json::to_string(&limits.keep_warm)?),
        background_progress_json: Some(serde_json::to_string(&limits.background_progress)?),
        liveness_process_sample_seconds: Some(limits.liveness_process_sample_seconds),
        liveness_process_stall_seconds: Some(limits.liveness_process_stall_seconds),
        session_recovery_seconds: limits.session_recovery_seconds,
        disk_recovery_initial_seconds: limits.disk_recovery_initial_seconds,
        disk_recovery_max_seconds: limits.disk_recovery_max_seconds,
        disk_warning_percent: Some(limits.disk_warning_percent),
        disk_warning_bytes: Some(limits.disk_warning_bytes),
        claude_code: Some(claude_code_choice(st, &row.realm).await?),
        claude_code_tools: claude_code_tools(st, Some(&row.realm)).await?.tools,
        claude_code_tools_chosen: true,
        ..Default::default()
    })
}

/// Build a settings-only command from the current row. Never give head or
/// observed conversations a normal worker's prompt. The worker preserves
/// its narrower tools and specialized prompt for local delegations.
pub(crate) async fn refresh_spec(st: &HeadState, row: &SessionRow) -> anyhow::Result<Option<SessionCommand>> {
    if row.observed
        || st.assistant.head_id().is_some_and(|id| row.worker_id == id.to_string())
        || row.all_labels().iter().any(|label| label == crate::assistant::LABEL)
    {
        return Ok(None);
    }
    Ok(Some(SessionCommand {
        command_id: Uuid::now_v7().to_string(),
        session_id: row.id.clone(),
        ownership_epoch: row.ownership_epoch as u64,
        kind: Some(session_command::Kind::RefreshSpec(
            crate::store::SETTINGS_REALM
                .scope(row.realm.clone(), async {
                    let (project, contract) = session_project(st, row, None).await?;
                    let mut spec = session_config(st, row, contract.as_ref()).await?;
                    let topology = refresh_topology(st, row, &mut spec).await?;
                    spec.memories_json =
                        crate::memory::snapshot_for_session(st, row, project.as_deref(), topology.as_deref(), false).await?;
                    materialize_runtime_settings(&mut spec, project.as_deref(), topology.as_deref());
                    Ok::<_, anyhow::Error>(spec)
                })
                .await?
                .derived(),
        )),
    }))
}

/// Answers a worker's question about one session's configuration
/// (lazy_specs_v1, docs/control-plane.md §5.3): the current derived snapshot,
/// unless the worker's digest says it already has it. A new local child can
/// pull before its Started event has reached the head: such a pull must not
/// validate a parent snapshot under the child's identity. An imported legacy
/// journal cannot upload its already-acknowledged Started, so permit a
/// detached replay with no head configuration, never a scoped snapshot.
pub async fn spec_reply(st: &HeadState, worker: WorkerId, capabilities: &[String], pull: c6_proto::SpecPull) -> c6_proto::SpecReply {
    // Read before building: a change made meanwhile has a newer revision,
    // so the worker asks again.
    let rev = st.registry.config_rev();
    let mut reply = c6_proto::SpecReply {
        request_id: pull.request_id,
        session_id: pull.session_id.clone(),
        ownership_epoch: pull.ownership_epoch,
        rev,
        ..Default::default()
    };
    let result: anyhow::Result<()> = async {
        let Some(row) = st.store.session(&pull.session_id).await? else {
            if pull.imported_history
                && pull.ownership_epoch == 0
                && st.store.worker(worker).await?.is_some_and(|w| w.revoked_at.is_none() && w.role != "memex")
            {
                return Ok(());
            }
            anyhow::bail!("waiting for the session's Started event");
        };
        if row.worker_id != worker.to_string()
            || row.ownership_epoch as u64 != pull.ownership_epoch
            || !st.store.session_routable(&row.id, worker, row.ownership_epoch).await?
        {
            return Ok(());
        }
        if row.last_seq == 0 {
            anyhow::bail!("waiting for the session's Started event");
        }
        let Some(mut command) = refresh_spec(st, &row).await? else { return Ok(()) };
        prepare_worker_subagents(capabilities, &mut command)?;
        let digest = spec_digest(&command);
        if digest != pull.have_digest {
            reply.refresh = Some(command);
        }
        reply.digest = digest;
        Ok(())
    }
    .await;
    if let Err(e) = result {
        reply.error = format!("{e:#}");
    }
    reply
}

/// What identifies a configuration snapshot: its settings, not the command
/// that carries them.
fn spec_digest(command: &SessionCommand) -> String {
    use prost::Message;
    use sha2::Digest;
    match &command.kind {
        Some(session_command::Kind::RefreshSpec(spec)) => hex::encode(sha2::Sha256::digest(spec.encode_to_vec())),
        _ => String::new(),
    }
}

/// Publish current settings after a successful mutation, including to idle
/// actors whose next turn may be started by worker-local background work.
/// Root edits can affect descendants in any realm; each row resolves its
/// own effective settings rather than inheriting the editing request's scope.
pub async fn refresh_specs(st: &HeadState, worker: Option<WorkerId>) -> anyhow::Result<()> {
    // Lazy workers get one notice and pull per session; the rest below are
    // for workers that predate lazy_specs_v1.
    st.registry.config_changed();
    let rows = background_settings_sessions(st, worker, c6_proto::SESSION_SPEC_REFRESH_CAPABILITY).await?;
    for row in rows {
        if row.last_seq == 0 {
            continue;
        }
        let result: anyhow::Result<()> = async {
            let worker_id: WorkerId = row.worker_id.parse()?;
            if worker.is_some_and(|id| id != worker_id) {
                return Ok(());
            }
            let Some(live) = st.registry.get(worker_id) else { return Ok(()) };
            if live.capabilities.iter().any(|c| c == c6_proto::LAZY_SPECS_CAPABILITY)
                || !live.capabilities.iter().any(|c| c == c6_proto::SESSION_SPEC_REFRESH_CAPABILITY)
                || !st.store.session_routable(&row.id, worker_id, row.ownership_epoch).await?
            {
                return Ok(());
            }
            if let Some(mut command) = refresh_spec(st, &row).await? {
                prepare_worker_subagents(&live.capabilities, &mut command)?;
                // Never send a capability-filtered snapshot to a replacement
                // connection whose runtime support may differ.
                st.registry.send_spec_refresh(worker_id, live.conn_id, command).await;
            }
            Ok(())
        }
        .await;
        // One malformed/stale session must not prevent refreshing the rest;
        // creation, attach and the next durable turn retry current settings.
        if let Err(error) = result {
            warn!(session = %row.id, "refreshing session configuration: {error:#}");
        }
    }
    Ok(())
}

/// Lazy workers get a revision notice instead of a session-by-session push.
/// Restrict the query to connected legacy workers as well as active rows.
async fn background_settings_sessions(st: &HeadState, worker: Option<WorkerId>, capability: &str) -> anyhow::Result<Vec<SessionRow>> {
    let workers: Vec<String> = st
        .registry
        .with_capability(capability)
        .into_iter()
        .filter(|id| worker.is_none_or(|only| only == *id))
        .filter(|id| st.registry.get(*id).is_some_and(|live| !live.capabilities.iter().any(|c| c == c6_proto::LAZY_SPECS_CAPABILITY)))
        .map(|id| id.to_string())
        .collect();
    if workers.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as(concat!(
        "SELECT s.* FROM sessions s WHERE s.worker_id IN (SELECT value FROM json_each(?)) AND s.archived = 0 AND s.observed = 0 AND ",
        background_session_sql!(),
    ))
    .bind(serde_json::to_string(&workers)?)
    .fetch_all(&st.store.pool)
    .await?)
}

/// The connections subagents in `realm` may run on: those the realm may use,
/// but not a pool (only for what runs in the head), nor Claude Code for a
/// session on an SSH target (Claude Code runs on the worker's machine). A
/// subagent on Claude Code runs as a Claude Code session of its own.
fn subagent_connections(connections: &[crate::store::ConnectionRow], realm: &str, ssh: bool) -> Vec<api::SubagentConnection> {
    connections
        .iter()
        .filter(|c| c.kind != crate::pools::KIND && !(ssh && c.kind == "claude_code") && crate::realms::available(&c.realms, realm))
        .map(|c| api::SubagentConnection {
            id: c.id.clone(),
            name: c.name.clone(),
            kind: c.kind.clone(),
            default_model: c.default_model.clone().unwrap_or_default(),
        })
        .collect()
}

fn subagent_catalog(json: &str) -> anyhow::Result<(Vec<api::SubagentConnection>, api::topology::RoleModels)> {
    if json.is_empty() {
        return Ok(Default::default());
    }
    Ok(serde_json::from_str::<api::SubagentCatalog>(json)?.into_parts())
}

fn worker_has_claude_subagents(st: &HeadState, worker: WorkerId) -> bool {
    st.registry.get(worker).is_some_and(|live| claude_code_subagents(&live.capabilities))
}

pub(crate) async fn worker_subagent_connections(
    st: &HeadState,
    worker: WorkerId,
    realm: &str,
    ssh: bool,
) -> anyhow::Result<Vec<api::SubagentConnection>> {
    check_subagent_worker(st, worker, realm).await?;
    let mut catalog = subagent_connections(&st.store.effective_connections().await?, realm, ssh);
    if !worker_has_claude_subagents(st, worker) {
        catalog.retain(|c| c.kind != "claude_code");
    }
    Ok(catalog)
}

async fn check_subagent_worker(st: &HeadState, worker: WorkerId, realm: &str) -> anyhow::Result<()> {
    let enrolled = st.store.worker(worker).await?.ok_or_else(|| not_found("no such worker"))?;
    if enrolled.revoked_at.is_some()
        || matches!(enrolled.role.as_str(), "head" | "memex")
        || !crate::realms::available(&enrolled.realms, realm)
    {
        return Err(bad_request("that worker is not available for sessions in this realm"));
    }
    Ok(())
}

fn normalize_subagent_choice(connection: &str, model: &str, effort: &str) -> anyhow::Result<api::SubagentModelChoice> {
    Ok(api::SubagentModelChoice {
        connection_id: connection.trim().to_owned(),
        model: model.trim().to_owned(),
        effort: check_effort(Some(effort.trim().to_owned()))?.unwrap_or_default(),
    })
}

async fn validate_subagent_connection(
    st: &HeadState,
    worker: WorkerId,
    realm: &str,
    ssh: bool,
    fallback: &str,
    choice: &api::SubagentModelChoice,
) -> anyhow::Result<crate::store::ConnectionRow> {
    let id = if choice.connection_id.is_empty() { fallback } else { &choice.connection_id };
    let c = st.store.effective_connection(id).await?.ok_or_else(|| bad_request("no such subagent connection"))?;
    if !crate::realms::available(&c.realms, realm) {
        return Err(bad_request(format!("the connection {} is not available to realm {realm}", c.name)));
    }
    crate::pools::not_for_sessions(&c, "subagents")?;
    if c.kind == "claude_code" {
        if ssh {
            return Err(bad_request("Claude Code subagents cannot run on an SSH target"));
        }
        if !worker_has_claude_subagents(st, worker) {
            return Err(bad_request(CLAUDE_CODE_SUBAGENTS_UNAVAILABLE));
        }
    }
    Ok(c)
}

fn default_subagent_model(
    connection: &crate::store::ConnectionRow,
    base_id: &str,
    base_model: &str,
    choice: &api::SubagentModelChoice,
) -> anyhow::Result<String> {
    if !choice.model.is_empty() {
        return Ok(choice.model.clone());
    }
    if connection.id == base_id && !base_model.is_empty() {
        return Ok(base_model.to_owned());
    }
    connection
        .default_model
        .clone()
        .filter(|m| !m.trim().is_empty())
        .ok_or_else(|| bad_request(format!("the connection {} has no default model: pick a subagent model", connection.name)))
}

pub(crate) fn check_role_models_worker(st: &HeadState, worker: WorkerId) -> anyhow::Result<()> {
    if !st.registry.get(worker).is_some_and(|live| live.capabilities.iter().any(|c| c == api::topology::ROLE_MODELS_CAPABILITY)) {
        return Err(bad_request("connect or update this session's worker before choosing topology role models"));
    }
    Ok(())
}

fn check_task_role(topology: &api::topology::Topology, role: &str) -> anyhow::Result<()> {
    if role == "lead" || topology.role(role).is_none() {
        return Err(bad_request(format!("{role:?} is not a Task role in this topology")));
    }
    Ok(())
}

async fn validate_role_choice(st: &HeadState, row: &SessionRow, worker: WorkerId, choice: &api::SubagentModelChoice) -> anyhow::Result<()> {
    if choice.is_empty() {
        return Ok(());
    }
    let connections = st.store.effective_connections().await?;
    let base = subagent_target(row, &connections);
    let (base_id, base_model) =
        base.as_ref().map(|m| (m.connection_id.as_str(), m.model.as_str())).unwrap_or((&row.connection_id, &row.model));
    let c = validate_subagent_connection(st, worker, &row.realm, !row.ssh_target.is_empty(), base_id, choice).await?;
    default_subagent_model(&c, base_id, base_model, choice)?;
    Ok(())
}

/// A connection's compaction point for its sessions (0: the default).
fn compact_at(c: &crate::store::ConnectionRow) -> u32 {
    c.compact_at.map_or(0, |n| n.clamp(0, 100) as u32)
}

/// The default for a session's subagents, from its row, else its
/// connection's subagent model: `None` when they run on the session's own
/// model.
fn subagent_target(row: &SessionRow, connections: &[crate::store::ConnectionRow]) -> Option<ModelSpec> {
    let mut model = row.subagent_model.trim();
    let connection_id = row.subagent_connection_id.trim();
    if model.is_empty() && connection_id.is_empty() {
        // The connection's choice, on the same connection.
        let own = connections.iter().find(|c| c.id == row.connection_id)?;
        model = own.subagent_model.as_deref().map(str::trim).filter(|m| !m.is_empty() && *m != row.model)?;
    }
    let connection_id = if connection_id.is_empty() { row.connection_id.as_str() } else { connection_id };
    let c = connections.iter().find(|c| c.id == connection_id)?;
    let model = match model {
        "" if c.id == row.connection_id => row.model.clone(),
        "" => c.default_model.clone().unwrap_or_default(),
        m => m.to_owned(),
    };
    Some(ModelSpec {
        connection_id: c.id.clone(),
        model,
        max_output_tokens: 0,
        effort: row.subagent_effort.trim().to_owned(),
        connection_kind: c.kind.clone(),
        compact_at_percent: compact_at(c),
    })
}

/// The conversation a side chat branching from `session` after `upto` sees:
/// the session's own seed (its ancestors), then its events up to `upto`,
/// plus the results of tool calls made by then, so every call is answered.
async fn fork_seed(st: &HeadState, session: &SessionRow, upto: u64) -> anyhow::Result<Vec<SessionEvent>> {
    let mut seed = match (&session.parent_id, session.fork_seq) {
        (Some(p), Some(f)) => {
            let parent = st.store.session(p).await?.ok_or_else(|| not_found("a parent session is missing"))?;
            Box::pin(fork_seed(st, &parent, f as u64)).await?
        }
        _ => Vec::new(),
    };
    seed.extend(fork_events(st.store.effective_events(&session.id).await?, upto));
    Ok(seed)
}

/// Slice only after applying the parent's complete rewind history. A
/// rewind after the anchor must not be lost along with its withdrawn steps.
fn fork_events(events: Vec<SessionEvent>, upto: u64) -> Vec<SessionEvent> {
    let mut seed = Vec::new();
    let mut calls = std::collections::HashSet::new();
    for ev in events {
        match &ev.kind {
            Some(session_event::Kind::Assistant(a)) if ev.seq <= upto => {
                for b in &a.blocks {
                    if let Some(c6_proto::content_block::Block::ToolUse(u)) = &b.block {
                        calls.insert(u.id.clone());
                    }
                }
                seed.push(ev);
            }
            Some(session_event::Kind::ToolResult(r)) if ev.seq <= upto || calls.contains(&r.call_id) => seed.push(ev),
            _ if ev.seq <= upto => seed.push(ev),
            _ => {}
        }
    }
    seed
}

#[cfg(test)]
mod effective_context_tests {
    use super::*;

    #[tokio::test]
    async fn nested_fork_seeds_apply_each_complete_rewind_log_before_the_anchor() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let events = crate::store::tests::rewind_history();
        crate::store::tests::insert_events(&head.state.store, "session", &events).await;
        let parent = head.state.store.session("session").await.unwrap().unwrap();
        // A historical anchor whose withdrawn turn preceded it: the
        // later rewind must be applied before cutting the seed here.
        let seed = fork_seed(&head.state, &parent, 15).await.unwrap();
        let text = c6_agent::transcript_text(&seed);
        assert!(text.contains("KEEP_ANSWER") && text.contains("KEEP_REPLACEMENT_ANSWER"), "{text}");
        assert!(!text.contains("PRIVATE"), "{text}");

        let mut side = parent.clone();
        side.id = "side".into();
        side.parent_id = Some(parent.id.clone());
        side.fork_seq = Some(15);
        head.state.store.create_session(&side, &[], false).await.unwrap();
        let mut own = events.clone();
        if let Some(session_event::Kind::User(u)) = &mut own[1].kind {
            u.text = "KEEP_SIDE".into();
        }
        crate::store::tests::insert_events(&head.state.store, &side.id, &own).await;
        let nested = fork_seed(&head.state, &side, 15).await.unwrap();
        let text = c6_agent::transcript_text(&nested);
        assert!(text.contains("KEEP_SIDE") && text.contains("KEEP original user question"), "{text}");
        assert_eq!(text.matches("KEEP_REPLACEMENT_ANSWER").count(), 2, "overlapping seqs stay in their own segment: {text}");
        assert!(!text.contains("PRIVATE"), "{text}");
        // Direct model replay, Claude Code's seed text, and handoffs all
        // consume the same filtered nested seed, without native state.
        let messages = format!("{:?}", c6_agent::history_from_events(&nested));
        let handoff = c6_agent::handoff_context(&nested, "carbon6", c6_agent::HANDOFF_BUDGET);
        assert!(!messages.contains("PRIVATE") && !handoff.contains("PRIVATE"));
        head.shutdown().await.unwrap();
    }

    #[test]
    fn fork_seeds_still_answer_tool_calls_after_the_anchor() {
        use c6_proto::{AssistantMessage, ContentBlock, ToolResult, ToolUse, content_block};
        let event = |seq, kind| SessionEvent { seq, ts_ms: 0, kind: Some(kind) };
        let events = vec![
            event(1, session_event::Kind::Started(Default::default())),
            event(
                2,
                session_event::Kind::Assistant(AssistantMessage {
                    blocks: vec![ContentBlock {
                        block: Some(content_block::Block::ToolUse(ToolUse {
                            id: "kept".into(),
                            name: "read".into(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            ),
            event(
                3,
                session_event::Kind::ToolResult(ToolResult { call_id: "kept".into(), output: "KEEP_RESULT".into(), ..Default::default() }),
            ),
            event(
                4,
                session_event::Kind::ToolResult(ToolResult { call_id: "other".into(), output: "NOT_IN_SEED".into(), ..Default::default() }),
            ),
        ];
        let text = c6_agent::transcript_text(&fork_events(events, 2));
        assert!(text.contains("KEEP_RESULT") && !text.contains("NOT_IN_SEED"), "{text}");
    }
}

/// What a new session's memex brief is about.
struct Brief {
    labels: Vec<String>,
    text: String,
}

/// Stores a new session with its Create command (and first input) and
/// tells the worker. With a `brief` to ask the memex for, its commands are
/// held until that is in the Create, in the background, so creating it
/// doesn't wait on the memex.
async fn insert(
    st: &HeadState,
    row: SessionRow,
    spec: CreateSession,
    first: Option<UserInput>,
    input_id: String,
    brief: Option<Brief>,
    capability: Option<crate::project_contract::RunStart>,
) -> anyhow::Result<api::Session> {
    let worker_id: WorkerId = row.worker_id.parse()?;
    let session_id = row.id.clone();
    let labels = row.head_labels();
    let realm = row.realm.clone();
    let create_id = Uuid::now_v7().to_string();
    let create = SessionCommand {
        command_id: create_id.clone(),
        session_id: session_id.clone(),
        kind: Some(session_command::Kind::Create(spec)),
        ownership_epoch: 0,
    };
    if row.incognito {
        anyhow::ensure!(capability.is_none(), "tracked capability runs are not available in incognito sessions");
        let mut live = vec![create];
        if let Some(input) = first {
            live.push(SessionCommand::decode(input_command(&input_id, &session_id, input).as_slice())?);
        }
        crate::remote::private_register_and_send(st, &row, &create_id, &input_id, worker_id, live)?;
        st.registry.bump();
        return Ok(convert::session(&row, st.assistant.head_id()));
    }
    let mut commands = vec![NewCommand { id: &create_id, session_id: &session_id, worker_id, data: create.encode_to_vec(), text: None }];
    let text = first.as_ref().map(|input| input.text.clone());
    if let Some(mut input) = first {
        input.prompt = mentioned(st, &row, &input.text).await;
        commands.push(NewCommand {
            id: &input_id,
            session_id: &session_id,
            worker_id,
            data: input_command(&input_id, &session_id, with_command(st, &realm, labels.clone(), input).await?),
            text: text.as_deref(),
        });
    }
    // Persist the run with the session and its first commands, before dispatch.
    let colour = st.store.create_session_with_capability(&row, &commands, brief.is_some(), capability.as_ref()).await?;
    match brief {
        Some(brief) => hand_over_later(st, worker_id, create, &realm, brief).await,
        None => st.registry.deliver(worker_id),
    }
    st.registry.bump();
    Ok(convert::session(&SessionRow { colour, ..row }, st.assistant.head_id()))
}

/// Runs `hand_over` in the background, as the request would have: with its
/// settings realm and memex scope.
async fn hand_over_later(st: &HeadState, worker_id: WorkerId, create: SessionCommand, realm: &str, brief: Brief) {
    let Some(arc) = st.arc() else { return hand_over(st, worker_id, create, realm, brief).await };
    let settings_realm = crate::store::SETTINGS_REALM.try_with(Clone::clone).ok();
    let scope = crate::memex::SCOPE.try_with(Clone::clone).ok();
    let realm = realm.to_owned();
    tokio::spawn(async move {
        let run = hand_over(&arc, worker_id, create, &realm, brief);
        let run = async {
            match scope {
                Some(s) => crate::memex::SCOPE.scope(s, run).await,
                None => run.await,
            }
        };
        match settings_realm {
            Some(r) => crate::store::SETTINGS_REALM.scope(r, run).await,
            None => run.await,
        }
    });
}

/// Puts the memex's brief in a held session's Create and hands the
/// session to its worker. If that can't be stored, the session fails.
async fn hand_over(st: &HeadState, worker_id: WorkerId, mut create: SessionCommand, realm: &str, brief: Brief) {
    let session_id = create.session_id.clone();
    if let Some(session_command::Kind::Create(spec)) = &mut create.kind {
        spec.memex_brief = crate::memex::brief(st, realm, &brief.labels, &brief.text).await;
    }
    match st.store.release_held(&session_id, Some((&create.command_id, &create.encode_to_vec()))).await {
        Ok(_) => st.registry.deliver(worker_id),
        Err(e) => {
            warn!(session = %session_id, "handing the session to its worker: {e:#}");
            match st.store.fail_held(&session_id, &format!("could not hand it to its worker: {e:#}")).await {
                Ok(()) => {
                    publish_queue(st, &session_id).await;
                    st.attention.changed();
                    crate::triggers::session_ended(st, &session_id, "failed").await;
                }
                // Left held: the next start hands it over.
                Err(e) => warn!(session = %session_id, "failing the session: {e:#}"),
            }
        }
    }
    st.registry.bump();
}

/// Hands over the sessions the head stopped starting (while it asked the
/// memex for their brief), without one. At start-up, before workers
/// connect.
pub async fn release_held(st: &HeadState) {
    let ids = match st.store.held_sessions().await {
        Ok(ids) => ids,
        Err(e) => {
            warn!("finding sessions left starting: {e:#}");
            return;
        }
    };
    for id in ids {
        match st.store.release_held(&id, None).await {
            Ok(_) => info!(session = %id, "handed a session left starting to its worker, without a memex brief"),
            Err(e) => {
                warn!(session = %id, "handing a session left starting to its worker: {e:#}");
                if let Err(e) = st.store.fail_held(&id, &format!("could not hand it to its worker: {e:#}")).await {
                    warn!(session = %id, "failing the session: {e:#}");
                }
            }
        }
    }
}

fn default_title(prompt: Option<&str>) -> String {
    let Some(p) = prompt else { return "New session".into() };
    let line = p.lines().next().unwrap_or(p).trim();
    if line.chars().count() <= 60 { line.to_owned() } else { format!("{}…", line.chars().take(59).collect::<String>()) }
}

/// An input (which may also switch the model or carry attachments).
pub(crate) fn input_command(command_id: &str, session_id: &str, input: UserInput) -> Vec<u8> {
    SessionCommand {
        command_id: command_id.to_owned(),
        session_id: session_id.to_owned(),
        kind: Some(session_command::Kind::Input(input)),
        ownership_epoch: 0,
    }
    .encode_to_vec()
}

/// Only an explicitly upgraded worker can decode prompt at tag 16. Older
/// fork workers used that tag for a bool; omit it entirely on their wire.
/// Keep the enriched prompt in the saved command for later delivery/recovery.
pub(crate) fn prepare_worker_input(capabilities: &[String], input: &mut UserInput) {
    if !capabilities.iter().any(|c| c == "user_input_prompt_v1") {
        input.prompt.clear();
    }
}

const CLAUDE_CODE_SUBAGENTS: &str = "claude_code_subagents_v1";
const CLAUDE_CODE_SUBAGENTS_UNAVAILABLE: &str = "Claude Code subagents need a connected worker advertising claude_code_subagents_v1: update this session's worker and install/sign in to Claude Code, or pick an API connection for subagents";

fn claude_code_subagents(capabilities: &[String]) -> bool {
    capabilities.iter().any(|c| c == CLAUDE_CODE_SUBAGENTS)
}

/// Prepare only the wire copy, against the receiving connection's Hello.
/// An old worker would run a Claude Code target in the wrong runtime: refuse
/// an explicit target, never erase it or silently inherit another model.
pub(crate) fn prepare_worker_subagents(capabilities: &[String], command: &mut SessionCommand) -> anyhow::Result<()> {
    let spec = match &mut command.kind {
        Some(session_command::Kind::Create(spec) | session_command::Kind::RefreshSpec(spec)) => Some(spec),
        Some(session_command::Kind::Restore(restore)) => restore.spec.as_mut(),
        Some(session_command::Kind::SetSubagentModel(change)) => {
            check_worker_subagent_target(capabilities, change.model.as_ref())?;
            None
        }
        _ => None,
    };
    if let Some(spec) = spec {
        check_worker_subagent_target(capabilities, spec.subagent_target.as_ref())?;
        if !spec.subagent_connections_json.is_empty() {
            let (mut connections, roles) = subagent_catalog(&spec.subagent_connections_json)?;
            if !roles.is_empty() && !capabilities.iter().any(|c| c == api::topology::ROLE_MODELS_CAPABILITY) {
                return Err(bad_request("update this session's worker to use topology role models"));
            }
            if !claude_code_subagents(capabilities) {
                if roles.values().any(|target| connections.iter().any(|c| c.id == target.connection_id && c.kind == "claude_code")) {
                    return Err(bad_request(CLAUDE_CODE_SUBAGENTS_UNAVAILABLE));
                }
                connections.retain(|c| c.kind != "claude_code");
                spec.subagent_connections_json = serde_json::to_string(&api::SubagentCatalog::new(connections, roles))?;
            }
        }
    }
    Ok(())
}

fn check_worker_subagent_target(capabilities: &[String], target: Option<&ModelSpec>) -> anyhow::Result<()> {
    if !claude_code_subagents(capabilities) && target.is_some_and(|t| t.connection_kind == "claude_code") {
        return Err(bad_request(CLAUDE_CODE_SUBAGENTS_UNAVAILABLE));
    }
    Ok(())
}

/// A refused restore or model-setting command must not let a later input
/// run with the worker's previous default. The durable target stays saved.
pub(crate) async fn check_worker_subagent_input(st: &HeadState, capabilities: &[String], session_id: &str) -> anyhow::Result<()> {
    if (!claude_code_subagents(capabilities) || !capabilities.iter().any(|c| c == api::topology::ROLE_MODELS_CAPABILITY))
        && let Some(row) = st.store.session(session_id).await?
    {
        let connections = st.store.effective_connections().await?;
        check_worker_subagent_target(capabilities, subagent_target(&row, &connections).as_ref())?;
        let roles: api::topology::RoleModels = serde_json::from_str(&row.topology_models)?;
        if !roles.is_empty() && !capabilities.iter().any(|c| c == api::topology::ROLE_MODELS_CAPABILITY) {
            return Err(bad_request("update this session's worker to use topology role models"));
        }
        if !claude_code_subagents(capabilities)
            && roles.values().any(|role| connections.iter().any(|c| c.id == role.connection_id && c.kind == "claude_code"))
        {
            return Err(bad_request(CLAUDE_CODE_SUBAGENTS_UNAVAILABLE));
        }
    }
    Ok(())
}

const MAX_ATTACHMENT: usize = 10 * 1024 * 1024;
const MAX_ATTACHMENTS: usize = 20 * 1024 * 1024;

/// Decode uploaded bytes within size limits without changing their metadata.
fn attachments(uploads: &[api::AttachmentUpload]) -> anyhow::Result<Vec<c6_proto::Attachment>> {
    use base64::Engine;
    // Bound per-file metadata and the derived worker notes as well as bytes.
    // Otherwise many empty files can expand a small upload into an event too
    // large to sync over the head–worker channel.
    if uploads.len() > 64 {
        return Err(bad_request("at most 64 attachments per message"));
    }
    let mut out = Vec::new();
    let mut total = 0;
    for u in uploads {
        if u.name.len() > 1024 || u.mime.len() > 256 {
            return Err(bad_request("attachment names must be at most 1024 bytes and MIME types at most 256 bytes"));
        }
        let data = base64::engine::general_purpose::STANDARD
            .decode(u.data.trim())
            .map_err(|_| bad_request(format!("{}: not valid base64", u.name)))?;
        if data.len() > MAX_ATTACHMENT {
            return Err(bad_request(format!("{} is larger than 10 MB", u.name)));
        }
        total += data.len();
        if total > MAX_ATTACHMENTS {
            return Err(bad_request("attachments total more than 20 MB"));
        }
        out.push(c6_proto::Attachment { name: u.name.clone(), mime: u.mime.clone(), data });
    }
    Ok(out)
}

/// The enabled custom slash commands `realm` uses.
pub async fn custom_commands(st: &HeadState, realm: &str) -> anyhow::Result<Vec<api::CommandDef>> {
    let raw = st.store.setting_for(COMMANDS, realm).await?.unwrap_or_else(|| "[]".into());
    Ok(serde_json::from_str::<Vec<api::CommandDef>>(&raw).unwrap_or_default().into_iter().filter(|c| c.enabled).collect())
}

/// Attaches the variants of the custom command the text invokes, if any,
/// and the session's labels, so the worker can pick the variant for the
/// session: commands apply as they are when the message is sent.
async fn with_command(st: &HeadState, realm: &str, labels: Vec<String>, mut input: UserInput) -> anyhow::Result<UserInput> {
    input.labels = labels;
    // Claude Code's tools as set now, for sessions started before a change.
    input.claude_code = Some(claude_code_choice(st, realm).await?);
    // @memex:<label or id>: what the memex knows about it, attached.
    for key in crate::memex::mentions(&input.text) {
        if input.attachments.iter().any(|a| a.name == format!("@memex:{key}")) {
            continue;
        }
        match crate::memex::card(st, &key).await {
            Ok(text) => input.attachments.push(c6_proto::Attachment {
                name: format!("@memex:{key}"),
                mime: "text/markdown".into(),
                data: text.into_bytes(),
            }),
            Err(e) => debug!(%key, "memex mention: {e:#}"),
        }
    }
    let Some(rest) = input.text.strip_prefix('/') else { return Ok(input) };
    let name = rest.split(char::is_whitespace).next().unwrap_or("");
    if !api::valid_command_name(name) {
        return Ok(input);
    }
    let variants: Vec<serde_json::Value> = custom_commands(st, realm)
        .await?
        .into_iter()
        .filter(|c| c.name == name)
        .map(|c| serde_json::json!({"applies_to": c.applies_to, "body": c.body}))
        .collect();
    if !variants.is_empty() {
        input.command = name.to_owned();
        input.command_candidates_json = serde_json::to_string(&variants)?;
    }
    Ok(input)
}

/// An "applies to" list: labels, deduplicated (automatic keys allowed).
pub fn check_selector(labels: &[String]) -> anyhow::Result<Vec<String>> {
    let mut out: Vec<String> = Vec::new();
    for l in labels.iter().map(|l| l.trim()).filter(|l| !l.is_empty()) {
        if l.contains(char::is_whitespace) || l.contains(',') {
            return Err(bad_request(format!("{l:?} is not a label")));
        }
        if !out.iter().any(|x| x == l) {
            out.push(l.to_owned());
        }
    }
    Ok(out)
}

/// Your labels, checked and deduplicated.
pub fn check_labels(labels: &[String]) -> anyhow::Result<Vec<String>> {
    let mut out: Vec<String> = Vec::new();
    for l in labels.iter().map(|l| l.trim()).filter(|l| !l.is_empty()) {
        c6_api::labels::check_user_label(l).map_err(bad_request)?;
        if !out.iter().any(|x| x == l) {
            out.push(l.to_owned());
        }
    }
    Ok(out)
}

/// Sets a session's mark (`api::marks`).
pub async fn set_colour(st: &HeadState, session_id: &str, colour: &str) -> anyhow::Result<api::Session> {
    if !api::marks::is_mark(colour) {
        return Err(bad_request(crate::marks::not_a_mark(colour)));
    }
    if !st.store.set_session_colour(session_id, colour).await? {
        return Err(not_found("no such session"));
    }
    st.registry.bump();
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    Ok(crate::convert::session(&row, st.assistant.head_id()))
}

/// Sets the default for a session's subagents from now on: its row (for
/// the UI and a restored spec) and, through a queued command, the worker.
pub async fn set_subagent_model(st: &HeadState, session_id: &str, req: &api::SetSubagentModel) -> anyhow::Result<api::Session> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    if session.observed {
        return Err(bad_request("this is Claude Code's own subagent: it is shown here, and Claude Code runs it"));
    }
    let worker_id: WorkerId = session.worker_id.parse()?;
    check_subagent_worker(st, worker_id, &session.realm).await?;
    let choice = normalize_subagent_choice(&req.connection_id, &req.model, &req.effort)?;
    if let Some(role) = &req.role {
        return set_topology_role_model(st, session, worker_id, role, choice).await;
    }
    let spec = if choice.is_empty() {
        None
    } else {
        let c =
            validate_subagent_connection(st, worker_id, &session.realm, !session.ssh_target.is_empty(), &session.connection_id, &choice)
                .await?;
        let model = default_subagent_model(&c, &session.connection_id, &session.model, &choice)?;
        Some(ModelSpec {
            compact_at_percent: compact_at(&c),
            connection_id: c.id,
            model,
            max_output_tokens: 0,
            effort: choice.effort,
            connection_kind: c.kind,
        })
    };
    let (c, m, e) = spec.as_ref().map(|s| (s.connection_id.as_str(), s.model.as_str(), s.effort.as_str())).unwrap_or_default();
    st.store.set_subagent_model(session_id, c, m, e).await?;
    let id = Uuid::now_v7().to_string();
    let data = SessionCommand {
        command_id: id.clone(),
        session_id: session_id.to_owned(),
        kind: Some(session_command::Kind::SetSubagentModel(c6_proto::SetSubagentModel { model: spec })),
        ownership_epoch: 0,
    }
    .encode_to_vec();
    st.store.enqueue_command(&NewCommand { id: &id, session_id, worker_id, data, text: None }).await?;
    st.registry.deliver(worker_id);
    st.registry.bump();
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    Ok(crate::convert::session(&row, st.assistant.head_id()))
}

async fn set_topology_role_model(
    st: &HeadState,
    mut session: SessionRow,
    worker: WorkerId,
    role: &str,
    choice: api::SubagentModelChoice,
) -> anyhow::Result<api::Session> {
    check_role_models_worker(st, worker)?;
    let topology = topology_for_role_models(st, &session).await?.ok_or_else(|| bad_request("role models need a topology session"))?;
    // Additions to an already refreshed topology are also valid choices;
    // allow clearing a saved override even if the definition removed it.
    let previous = session.topology_models.clone();
    let mut models: api::topology::RoleModels = serde_json::from_str(&previous)?;
    if !choice.is_empty() || !models.contains_key(role) {
        check_task_role(&topology, role)?;
    }
    validate_role_choice(st, &session, worker, &choice).await?;
    if choice.is_empty() {
        models.remove(role);
    } else {
        models.insert(role.to_owned(), choice);
    }
    session.topology_models = serde_json::to_string(&models)?;
    // Use the same derived snapshot as a normal refresh, but queue it even
    // for a worker that normally pulls settings at the start of a turn.
    let command = refresh_spec(st, &session).await?.ok_or_else(|| bad_request("this session cannot refresh its role models"))?;
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let changed = sqlx::query("UPDATE sessions SET topology_models = ? WHERE id = ? AND topology_models = ? AND ownership_epoch = ?")
        .bind(&session.topology_models)
        .bind(&session.id)
        .bind(previous)
        .bind(session.ownership_epoch)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if changed == 0 {
        return Err(crate::conflict("the session's models or worker changed; refresh and try again"));
    }
    crate::store::insert_command(
        &mut tx,
        &NewCommand { id: &command.command_id, session_id: &session.id, worker_id: worker, data: command.encode_to_vec(), text: None },
        false,
    )
    .await?;
    tx.commit().await?;
    st.registry.config_changed();
    st.registry.deliver(worker);
    st.registry.bump();
    Ok(crate::convert::session(&session, st.assistant.head_id()))
}

/// Replaces the labels you attached to a session (and its side chats keep
/// theirs).
pub async fn set_labels(st: &HeadState, session_id: &str, labels: &[String]) -> anyhow::Result<api::Session> {
    let labels = check_labels(labels)?;
    if !st.store.set_session_labels(session_id, &labels).await? {
        return Err(not_found("no such session"));
    }
    st.registry.config_changed();
    st.registry.bump();
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    Ok(crate::convert::session(&row, st.assistant.head_id()))
}

/// What applies to a session now: the head's current settings matched
/// against its labels.
pub async fn effective_config(st: &HeadState, session_id: &str) -> anyhow::Result<api::EffectiveConfig> {
    use c6_api::labels::{applies, best};
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let labels = row.all_labels();
    let realm = row.realm.as_str();
    let setting = |key: &'static str| async move {
        anyhow::Ok(
            serde_json::from_str::<serde_json::Value>(&st.store.setting_for(key, realm).await?.unwrap_or_else(|| "[]".into()))
                .unwrap_or_default(),
        )
    };
    // (name, enabled, applies_to) of each item, in order.
    type Item = (String, bool, Vec<String>);
    fn items(v: &serde_json::Value, name_key: &str) -> Vec<(String, bool, Vec<String>)> {
        v.as_array()
            .into_iter()
            .flatten()
            .map(|i| {
                let mut applies_to: Vec<String> =
                    i["applies_to"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(str::to_owned)).collect();
                if let Some(f) = i["folder"].as_str().filter(|f| !f.trim().is_empty()) {
                    applies_to.push(format!("folder:{}", f.trim()));
                }
                let name = i[name_key].as_str().unwrap_or("").to_owned();
                (name, i["enabled"].as_bool().unwrap_or(true), applies_to)
            })
            .collect()
    }
    let judge = |list: Vec<(String, bool, Vec<String>)>, named: bool| -> Vec<api::Applied> {
        let indexed: Vec<(usize, &Item)> = list.iter().enumerate().collect();
        list.iter()
            .enumerate()
            .map(|(i, (name, enabled, applies_to))| {
                let skipped = if !enabled {
                    Some("off".to_owned())
                } else if !applies(applies_to, &labels) {
                    let missing: Vec<&str> =
                        applies_to.iter().filter(|s| !c6_api::labels::label_matches(s, &labels)).map(String::as_str).collect();
                    Some(format!("needs {}", missing.join(", ")))
                } else if named
                    && best(indexed.iter().filter(|(_, (n, e, _))| n == name && *e), |x| &x.1.2, &labels).is_some_and(|(j, _)| *j != i)
                {
                    Some("replaced by a more specific one".to_owned())
                } else {
                    None
                };
                api::Applied { name: name.clone(), applies_to: applies_to.clone(), skipped }
            })
            .collect()
    };
    let hooks = items(&setting(HOOKS).await?, "event")
        .into_iter()
        .zip(setting(HOOKS).await?.as_array().cloned().unwrap_or_default())
        .map(|((event, enabled, applies_to), h)| {
            let name = h["name"].as_str().filter(|n| !n.is_empty()).map(|n| format!("{n} ({event})")).unwrap_or(event);
            (name, enabled, applies_to)
        })
        .collect();
    Ok(api::EffectiveConfig {
        labels: c6_api::labels::display_labels(&labels),
        commands: judge(items(&setting(COMMANDS).await?, "name"), true),
        agents: judge(items(&setting(AGENTS).await?, "name"), true),
        skills: judge(items(&setting(SKILLS).await?, "name"), true),
        hooks: judge(hooks, false),
    })
}

/// Kept distinct so a non-blocking question can still be answered when
/// only its delivery is refused because the asking session was archived.
pub(crate) const ARCHIVED_INPUT_MESSAGE: &str = "this session is archived; unarchive it before sending a message";
pub(crate) const UNARCHIVED_CONTINUE_NOTE: &str = "unarchived to continue";

pub async fn send_input(st: &HeadState, session_id: &str, req: &api::SendMessage) -> anyhow::Result<api::QueuedInput> {
    send_input_as(st, session_id, req, Uuid::now_v7().to_string(), "", None, false).await
}

/// A Yes click requests the draft from the original session, with no routing
/// or model switch. Queue it only at an idle boundary, without @ expansion or
/// reclassification of the internal prompt.
pub(crate) async fn queue_task_handover(
    st: &HeadState,
    session: &SessionRow,
    offered_for: &str,
    id: &str,
    text: String,
) -> anyhow::Result<()> {
    takes_input(session)?;
    if let Some(why) = crate::usage::blocked(st, &session.all_labels(), &session.realm).await? {
        return Err(bad_request(format!("handover not sent: {why}")));
    }
    let worker_id = session.worker_id.parse()?;
    let data = input_command(id, &session.id, UserInput { text, labels: session.head_labels(), ..Default::default() });
    let command = NewCommand { id, session_id: &session.id, worker_id, data, text: Some("Preparing a handover note") };
    if !st.store.enqueue_task_handover(&command, offered_for).await? {
        return Err(conflict(
            "The old session is not idle or the offer has changed. Wait for the current turn before asking for a handover.",
        ));
    }
    publish_queue(st, &session.id).await;
    st.registry.deliver(worker_id);
    Ok(())
}

/// A button sends your message as typed, marked so Watchers do not mistake
/// the card's title for a correction. A closed proposer need not hear it.
pub async fn card_answer(st: &HeadState, session_id: &str, text: String) -> anyhow::Result<()> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    if session.archived != 0 || session.status == "stopped" {
        return Err(bad_request("the proposing session is archived or stopped"));
    }
    task_card_input(st, session_id, text, "card-answer").await
}

/// Includes "Do it here", whose task prompt keeps ordinary input rendering.
pub async fn task_card_input(st: &HeadState, session_id: &str, text: String, command: &str) -> anyhow::Result<()> {
    send_input_with(
        st,
        session_id,
        &api::SendMessage { text, ..Default::default() },
        Uuid::now_v7().to_string(),
        UserInput { command: command.into(), task_card_origin: c6_proto::TaskCardOrigin::Answer as i32, ..Default::default() },
        false,
    )
    .await?;
    Ok(())
}

/// Queues an input as command `id`; `delegated_by`: a remote subagent's
/// parent's call that sent it (docs/remote-subagents.md).
pub async fn send_input_as(
    st: &HeadState,
    session_id: &str,
    req: &api::SendMessage,
    id: String,
    delegated_by: &str,
    api_origin: Option<c6_proto::ApiMessageOrigin>,
    human_origin: bool,
) -> anyhow::Result<api::QueuedInput> {
    send_input_with(
        st,
        session_id,
        req,
        id,
        UserInput { delegated_by: delegated_by.to_owned(), api_origin, human_origin, ..Default::default() },
        false,
    )
    .await
}

/// The public send route is external input, even on an unauthenticated head
/// where the input carries neither browser nor API token provenance.
pub(crate) async fn send_requested_input(
    st: &HeadState,
    session_id: &str,
    req: &api::SendMessage,
    api_origin: Option<c6_proto::ApiMessageOrigin>,
    human_origin: bool,
) -> anyhow::Result<api::QueuedInput> {
    send_input_with(st, session_id, req, Uuid::now_v7().to_string(), UserInput { api_origin, human_origin, ..Default::default() }, true)
        .await
}

/// What the model gets for `text` in `session`: the text with what it
/// @-mentions, within the session's knowledge scope ("": nothing mentioned,
/// or an Ask conversation, which reads its own; docs/ask.md §4).
// Boxed: reading what it mentions runs operations, which may start sessions.
fn mentioned<'a>(
    st: &'a HeadState,
    session: &'a SessionRow,
    text: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    Box::pin(async move {
        let on_head = st.assistant.head_id().is_some_and(|h| h.to_string() == session.worker_id);
        if on_head || crate::assistant::mention_refs(text).is_empty() {
            return String::new();
        }
        let scope = crate::fabric::session_scope(st, session).await.unwrap_or_default();
        crate::assistant::with_mentions_in(st, &session.realm, text, Some(&scope)).await
    })
}

async fn send_input_with(
    st: &HeadState,
    session_id: &str,
    req: &api::SendMessage,
    id: String,
    input: UserInput,
    external: bool,
) -> anyhow::Result<api::QueuedInput> {
    let text = req.text.trim();
    let files = attachments(&req.attachments)?;
    if text.is_empty() && files.is_empty() {
        return Err(bad_request("message is empty"));
    }
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    if session.archived != 0 {
        return Err(bad_request(ARCHIVED_INPUT_MESSAGE));
    }
    if session.observed {
        return Err(bad_request("this is Claude Code's own subagent: it is shown here, and Claude Code runs it"));
    }
    if let Some(why) = crate::usage::blocked(st, &session.all_labels(), &session.realm).await? {
        return Err(bad_request(format!("not sent: {why}")));
    }
    if session.status == "failed" {
        return Err(bad_request(format!("session failed to start: {}", session.error.unwrap_or_default())));
    }
    let model = match (&req.connection_id, &req.model) {
        (Some(c), Some(m)) if !m.trim().is_empty() => Some(model_switch(st, &session, c, m.trim(), req.effort.clone()).await?),
        (None, None) => None,
        _ => return Err(bad_request("a model switch needs both a connection and a model")),
    };
    let worker_id: WorkerId = session.worker_id.parse()?;
    let names: Vec<&str> = files.iter().map(|f| f.name.as_str()).collect();
    let shown = if names.is_empty() { text.to_owned() } else { format!("{text} [{}]", names.join(", ")).trim().to_owned() };
    // To a subagent: whether its report should wake its parent.
    let wake = req.wake && session.parent_call_id.is_some();
    if session.incognito {
        let input = UserInput { text: text.to_owned(), model, attachments: files, wake, send_now: req.send_now, ..input };
        let command = SessionCommand::decode(input_command(&id, session_id, input).as_slice())?;
        if !st.registry.send_incognito(worker_id, vec![command]) {
            return Err(conflict("the incognito session's worker is not available"));
        }
        st.store.incognito.touch(session_id, now_ms());
        return Ok(api::QueuedInput { command_id: id, text: shown, created_at: now_ms(), rejected: None, with_agent: false });
    }
    let input = with_command(
        st,
        &session.realm,
        session.head_labels(),
        UserInput { text: text.to_owned(), model, attachments: files, wake, send_now: req.send_now, ..input },
    )
    .await?;
    let mut input = UserInput { prompt: mentioned(st, &session, text).await, ..input };
    let shift = match crate::task_shift::classify(st, &session, &input).await {
        Ok(shift) => shift,
        Err(e) => {
            debug!(%session_id, "task shift unavailable: {e:#}");
            None
        }
    };
    input.trim_context = matches!(shift, Some(crate::task_shift::Shift::New | crate::task_shift::Shift::Unrelated));
    // Send now to a connected worker that doesn't know it (an older one):
    // as before, the turn stops and this starts the next.
    if req.send_now && !sends_now(st, worker_id) {
        interrupt_on(st, &session, String::new()).await?;
    }
    let user_input = external || input.human_origin || input.api_origin.is_some();
    let data = input_command(&id, session_id, input);
    let command = NewCommand { id: &id, session_id, worker_id, data, text: Some(&shown) };
    if user_input {
        crate::idle::enqueue_user(st, &command).await?;
    } else {
        st.store.enqueue_command(&command).await?;
    }
    if let Some(shift) = shift
        && let Err(e) = crate::task_shift::record(st, &session, &id, shift).await
    {
        warn!(%session_id, "saving task shift: {e:#}");
    }
    publish_queue(st, session_id).await;
    st.registry.deliver(worker_id);
    Ok(api::QueuedInput { command_id: id, text: shown, created_at: now_ms(), rejected: None, with_agent: false })
}

/// A session that takes input (the checks `send_input` and the queue
/// operations share).
fn takes_input(session: &SessionRow) -> anyhow::Result<()> {
    if session.observed {
        return Err(bad_request("this is Claude Code's own subagent: it is shown here, and Claude Code runs it"));
    }
    if session.status == "failed" {
        return Err(bad_request(format!("session failed to start: {}", session.error.as_deref().unwrap_or_default())));
    }
    Ok(())
}

/// A connected worker that cannot edit or cancel its queued inputs (an
/// older one): 409, naming what to do. The head's own worker (assistant
/// sessions) is never "older" than the head: it is the head.
async fn queue_owner_gate(st: &HeadState, session: &SessionRow, worker_id: WorkerId) -> anyhow::Result<()> {
    if !st.store.session_routable(&session.id, worker_id, session.ownership_epoch).await? {
        return Err(conflict("the session's worker is changing"));
    }
    queue_gate(st, worker_id, &session.worker_name)
}

fn queue_gate(st: &HeadState, worker_id: WorkerId, worker_name: &str) -> anyhow::Result<()> {
    if st.assistant.head_id() == Some(worker_id) {
        return Ok(());
    }
    match st.registry.get(worker_id) {
        Some(live) if !live.capabilities.iter().any(|c| c == "queue_ops") => Err(crate::queue_unsupported(worker_name)),
        _ => Ok(()),
    }
}

/// The pending input a queue operation names: its creation time and the
/// check that the command is this session's.
async fn pending_of(st: &HeadState, session_id: &str, command_id: &str) -> anyhow::Result<Option<(i64, c6_proto::UserInput)>> {
    Ok(match st.store.pending_input(command_id).await? {
        Some((_text, created_at, data)) => {
            let Some(cmd) = c6_proto::decode_stored_command(&data).ok() else {
                return Ok(None);
            };
            if cmd.session_id != session_id {
                return Ok(None);
            }
            let input = match cmd.kind {
                Some(session_command::Kind::Input(i)) => i,
                _ => return Ok(None),
            };
            Some((created_at, input))
        }
        None => None,
    })
}

/// Edits a queued input before it is delivered: its text (and the command
/// and memex attachments that go with it). 409 once it is in flight, 409
/// when a connected worker cannot do it (an older one), 503 while the
/// worker cannot be reached (the row stays as it is).
pub async fn edit_queued(
    st: &HeadState,
    session_id: &str,
    command_id: &str,
    text: &str,
    caller: &crate::realms::Caller,
) -> anyhow::Result<api::QueuedInput> {
    let text = text.trim();
    if text.is_empty() {
        return Err(bad_request("message is empty"));
    }
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    takes_input(&session)?;
    let Some((created_at, input)) = pending_of(st, session_id, command_id).await? else {
        return Err(not_found("no such queued input"));
    };
    let worker_id: WorkerId = session.worker_id.parse()?;
    // A connected worker says whether it can edit or cancel its queued
    // inputs; one that is away gets asked and says so then (503).
    queue_owner_gate(st, &session, worker_id).await?;
    // The change the worker makes to its inbox, if the input is there.
    let new_input = {
        // @memex: attachments were the old text's: the new text's, attached
        // again below. A command was the old text's too.
        let mut input = input;
        input.text = text.to_owned();
        // This caller wrote the replacement, not the original sender.
        input.api_origin = caller.api_origin();
        input.human_origin = caller.human_origin(st.auth.required);
        input.task_card_origin = 0;
        input.trim_context = false; // This text was not the one classified.
        input.attachments.retain(|a| !a.name.starts_with("@memex:"));
        input.command.clear();
        input.command_candidates_json.clear();
        let input = with_command(st, &session.realm, session.head_labels(), input).await?;
        UserInput { prompt: mentioned(st, &session, text).await, ..input }
    };
    let call = st
        .registry
        .call_with_params(
            worker_id,
            "session.queue_op",
            |live| {
                use base64::Engine;
                let mut wire_input = new_input.clone();
                prepare_worker_input(&live.capabilities, &mut wire_input);
                let data = base64::engine::general_purpose::STANDARD.encode(wire_input.encode_to_vec());
                serde_json::json!({ "session_id": session_id, "ownership_epoch": session.ownership_epoch, "command_id": command_id, "op": "update", "data": data })
            },
            std::time::Duration::from_secs(5),
        )
        .await;
    let state = match call {
        Ok(r) => r["state"].as_str().unwrap_or_default().to_owned(),
        Err(e) => return Err(unreachable(e)),
    };
    match state.as_str() {
        "updated" | "pending" => {}
        "in_flight" | "delivered" => {
            return Err(conflict("that message is on its way to the agent now; wait for its turn"));
        }
        _ => return Err(anyhow::anyhow!("the worker answered {state:?}")),
    }
    // The row, in place (same id: what is settled by it settles by the
    // rewritten row too). `pending` re-delivers the rewrite; a worker
    // without the method (an older one) never answers, so it stays as it
    // was.
    let names: Vec<&str> = new_input.attachments.iter().filter(|a| !a.name.starts_with("@memex:")).map(|a| a.name.as_str()).collect();
    let shown = if names.is_empty() { text.to_owned() } else { format!("{text} [{}]", names.join(", ")).trim().to_owned() };
    if !st.store.update_pending_command(command_id, &input_command(command_id, session_id, new_input), Some(&shown)).await? {
        return Err(conflict("that message is on its way to the agent now; wait for its turn"));
    }
    crate::task_shift::invalidate(st, session_id, command_id).await;
    publish_queue(st, session_id).await;
    st.registry.deliver(worker_id);
    Ok(api::QueuedInput { command_id: command_id.to_owned(), text: shown, created_at, rejected: None, with_agent: false })
}

/// Cancels a queued input before it is delivered: it is never sent. 409
/// once it is in flight, 409 when a connected worker cannot do it (an
/// older one), 503 while the worker cannot be reached (the row stays as
/// it is).
pub async fn cancel_queued(st: &HeadState, session_id: &str, command_id: &str) -> anyhow::Result<()> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    takes_input(&session)?;
    if pending_of(st, session_id, command_id).await?.is_none() {
        return Err(not_found("no such queued input"));
    }
    let worker_id: WorkerId = session.worker_id.parse()?;
    queue_owner_gate(st, &session, worker_id).await?;
    let call = st
        .registry
        .call(
            worker_id,
            "session.queue_op",
            serde_json::json!({ "session_id": session_id, "ownership_epoch": session.ownership_epoch, "command_id": command_id, "op": "cancel" }),
            std::time::Duration::from_secs(5),
        )
        .await;
    let state = match call {
        Ok(r) => r["state"].as_str().unwrap_or_default().to_owned(),
        Err(e) => return Err(unreachable(e)),
    };
    match state.as_str() {
        "cancelled" => {}
        "in_flight" | "delivered" | "pending" => {
            return Err(conflict("The agent has this message"));
        }
        _ => return Err(anyhow::anyhow!("the worker answered {state:?}")),
    }
    if !st.store.cancel_pending_command(command_id).await? {
        return Err(conflict("that message is on its way to the agent now; wait for its turn"));
    }
    crate::task_shift::invalidate(st, session_id, command_id).await;
    publish_queue(st, session_id).await;
    Ok(())
}

/// Withdraws exactly one input command, never a queue tail or a rewind.
/// An already recorded UserMessage is owned by the worker, even if the
/// pending metadata is stale. Neither text nor a browser's queue snapshot
/// is evidence of ownership. Only an inbox removal confirms cancellation:
/// `pending` may still be in transit to
/// the actor, and cannot promise that the agent will never receive it.
pub async fn take_back_message(st: &HeadState, session_id: &str, command_id: &str) -> anyhow::Result<()> {
    const TAKEN: &str = "The agent has this message";
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    takes_input(&session)?;
    if command_id.is_empty()
        || pending_of(st, session_id, command_id).await?.is_none()
        || st.store.input_recorded(session_id, command_id).await?
    {
        return Err(conflict(TAKEN));
    }
    let worker_id: WorkerId = session.worker_id.parse()?;
    // The head's assistant has no queue_ops cancellation RPC. Unlike
    // pulling its head-held queue, this needs confirmed inbox ownership.
    if st.assistant.head_id() == Some(worker_id) {
        return Err(conflict("this session's worker cannot confirm message withdrawal"));
    }
    queue_owner_gate(st, &session, worker_id).await?;
    let reply = st
        .registry
        .call(
            worker_id,
            "session.queue_op",
            json!({ "session_id": session_id, "ownership_epoch": session.ownership_epoch, "command_id": command_id, "op": "cancel" }),
            std::time::Duration::from_secs(5),
        )
        .await
        .map_err(unreachable)?;
    match reply["state"].as_str().unwrap_or_default() {
        "cancelled" => {}
        "in_flight" | "delivered" | "pending" => return Err(conflict(TAKEN)),
        state => return Err(anyhow::anyhow!("the worker answered {state:?}")),
    }
    // Delivery/another operation may have changed the durable row while
    // the RPC was in flight. Never claim success over that lost race.
    if !st.store.take_back_pending_input(session_id, command_id).await? {
        return Err(conflict(TAKEN));
    }
    crate::task_shift::invalidate(st, session_id, command_id).await;
    publish_queue(st, session_id).await;
    Ok(())
}

/// Pulls a queued input and everything queued after it out of the queue,
/// to be re-sent edited, reordered or dropped: the messages are canceled
/// (never delivered as they were) and returned, oldest first. 409 once
/// the anchor is on its way to the agent, 409 when a connected worker
/// cannot do it (an older one), 503 while the worker cannot be asked
/// (the rows stay as they are).
pub async fn pull_queued(st: &HeadState, session_id: &str, command_id: &str) -> anyhow::Result<Vec<api::QueuedInput>> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    takes_input(&session)?;
    let worker_id: WorkerId = session.worker_id.parse()?;
    // The head's own worker (assistant sessions) is never asked: its
    // connection answers none of the head's RPCs.
    let head_worker = st.assistant.head_id() == Some(worker_id);
    queue_owner_gate(st, &session, worker_id).await?;
    let rows = st.store.pending_tail(session_id, command_id).await?.ok_or_else(|| not_found("no such queued input"))?;
    // The anchor first: if it is on its way, nothing is pulled.
    for row in &rows {
        if !head_worker {
            let call = st
                .registry
                .call(
                    worker_id,
                    "session.queue_op",
                    serde_json::json!({ "session_id": session_id, "ownership_epoch": session.ownership_epoch, "command_id": row.id, "op": "cancel" }),
                    std::time::Duration::from_secs(5),
                )
                .await;
            let state = match call {
                Ok(r) => r["state"].as_str().unwrap_or_default().to_owned(),
                Err(e) => return Err(unreachable(e)),
            };
            match state.as_str() {
                "cancelled" => {}
                "in_flight" | "delivered" | "pending" => {
                    return Err(conflict("The agent has this message"));
                }
                _ => return Err(anyhow::anyhow!("the worker answered {state:?}")),
            }
        }
        if !st.store.cancel_pending_command(&row.id).await? {
            return Err(conflict("that message is on its way to the agent now; wait for its turn"));
        }
        crate::task_shift::invalidate(st, session_id, &row.id).await;
    }
    publish_queue(st, session_id).await;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let text = row.text?;
            Some(api::QueuedInput { command_id: row.id, text, created_at: row.created_at, rejected: None, with_agent: false })
        })
        .collect())
}

/// The most text one session message carries.
const MAX_MESSAGE_CHARS: usize = 20_000;

/// One session's agent sends another session in its realm a message
/// (docs/background.md §6). It goes like your messages, through the
/// command queue to the target's worker (kept while that worker is
/// offline), which delivers it to the agent as a notice.
pub async fn message_from(st: &HeadState, from: &SessionRow, params: &Value) -> anyhow::Result<Value> {
    let to_id = params["to"].as_str().unwrap_or_default().trim();
    let text = params["message"].as_str().unwrap_or_default().trim();
    let hops = params["hops"].as_u64().unwrap_or(1).min(u32::MAX as u64) as u32;
    if text.is_empty() {
        return Err(bad_request("the message is empty"));
    }
    if text.chars().count() > MAX_MESSAGE_CHARS {
        return Err(bad_request(format!("the message is longer than {MAX_MESSAGE_CHARS} characters")));
    }
    let to =
        st.store.session(to_id).await?.ok_or_else(|| bad_request(format!("no session {to_id:?}; the list-sessions tool lists them")))?;
    if to.id == from.id {
        return Err(bad_request("that is this session"));
    }
    if to.realm != from.realm {
        return Err(bad_request("that session is in another realm: messages go only to sessions in this one"));
    }
    // A related agent may reopen the whole shared tree to continue the
    // conversation. All other message restrictions still apply.
    check_message_target(&to)?;
    let limits = subagent_limits(st, Some(&from.realm)).await?;
    if hops > limits.max_message_hops {
        return Err(bad_request(format!(
            "not sent: this would be message {hops} in a chain of messages between sessions, and the limit is {}. Tell the user instead.",
            limits.max_message_hops
        )));
    }
    if limits.messages_per_hour != 0 {
        let now = now_ms();
        let mut sent = st.messages_sent.lock().unwrap();
        let times = sent.entry(from.id.clone()).or_default();
        while times.front().is_some_and(|t| now - t > 3_600_000) {
            times.pop_front();
        }
        if times.len() >= limits.messages_per_hour as usize {
            return Err(bad_request(format!(
                "not sent: this session already sent {} messages to other sessions in the last hour",
                limits.messages_per_hour
            )));
        }
        times.push_back(now);
    }
    let unarchived = to.archived != 0 && unarchive_to_continue(st, from, &to).await?;
    let mut sent = enqueue_message(st, &to, text, &from.id, &from.title, hops).await?;
    sent["unarchived"] = json!(unarchived);
    sent["note"] = json!(unarchived.then_some(UNARCHIVED_CONTINUE_NOTE));
    Ok(sent)
}

pub(crate) async fn unarchive_to_continue(st: &HeadState, from: &SessionRow, to: &SessionRow) -> anyhow::Result<bool> {
    let unarchived = st.store.unarchive_to_continue(&from.id, &to.id).await?.ok_or_else(|| bad_request(ARCHIVED_INPUT_MESSAGE))?;
    if unarchived {
        st.registry.bump();
        st.attention.changed();
    }
    Ok(unarchived)
}

/// The console's assistant messages a session in a realm, once you approve
/// it (docs/assistant.md §Realms): as a message from that conversation, so
/// its agent knows it is not yours, under the session's realm's budgets.
pub async fn message_from_console(st: &HeadState, to_id: &str, text: &str, from_id: &str) -> anyhow::Result<Value> {
    let text = text.trim();
    if text.is_empty() {
        return Err(bad_request("the message is empty"));
    }
    let to = st.store.session(to_id).await?.ok_or_else(|| not_found("no such session"))?;
    takes_messages(&to)?;
    if let Some(why) = crate::usage::blocked(st, &to.all_labels(), &to.realm).await? {
        return Err(bad_request(format!("not sent: {why}")));
    }
    enqueue_message(st, &to, text, from_id, crate::assistant::FROM_CONSOLE, 1).await
}

/// A watcher's note to the session it follows (docs/watchers.md): as a
/// message from the watcher's session, so the agent knows it isn't yours.
pub async fn message_from_watcher(st: &HeadState, to_id: &str, text: &str, from_id: &str, from_title: &str) -> anyhow::Result<Value> {
    let to = st.store.session(to_id).await?.ok_or_else(|| not_found("no such session"))?;
    takes_messages(&to)?;
    enqueue_message(st, &to, text, from_id, from_title, 1).await
}

/// A session another session's agent (or the console's) may message.
pub fn takes_messages(to: &SessionRow) -> anyhow::Result<()> {
    if to.archived != 0 {
        return Err(bad_request("that session is archived"));
    }
    check_message_target(to)
}

fn check_message_target(to: &SessionRow) -> anyhow::Result<()> {
    if to.observed || to.parent_call_id.is_some() {
        return Err(bad_request("that is a subagent: only the agent that started it talks to it"));
    }
    if to.status == "failed" {
        return Err(bad_request("that session failed to start"));
    }
    Ok(())
}

/// Queues a message from another session for `to`'s agent, through the
/// command queue to its worker, which delivers it as a notice.
async fn enqueue_message(st: &HeadState, to: &SessionRow, text: &str, from_id: &str, from_title: &str, hops: u32) -> anyhow::Result<Value> {
    let worker_id: WorkerId = to.worker_id.parse()?;
    let id = Uuid::now_v7().to_string();
    let input = UserInput {
        text: text.to_owned(),
        labels: to.head_labels(),
        from_session_id: from_id.to_owned(),
        from_title: from_title.to_owned(),
        hops,
        ..Default::default()
    };
    let shown = format!("from \"{from_title}\": {text}");
    let data = input_command(&id, &to.id, input);
    st.store.enqueue_command(&NewCommand { id: &id, session_id: &to.id, worker_id, data, text: Some(&shown) }).await?;
    publish_queue(st, &to.id).await;
    st.registry.deliver(worker_id);
    info!(from = %from_id, to = %to.id, hops, "session message");
    Ok(json!({"to": to.id, "title": to.title, "queued": st.registry.get(worker_id).is_none()}))
}

/// The sessions an agent may message: its realm's top-level sessions, not
/// archived, most recently active first, each followed by its side chats
/// (those whose parent is not listed come last), without itself.
pub async fn sessions_for(st: &HeadState, from: &SessionRow, params: &Value) -> anyhow::Result<Value> {
    let query = params["query"].as_str().unwrap_or_default().trim().to_lowercase();
    let matches = |r: &SessionRow| {
        r.id != from.id
            && !r.observed
            && (query.is_empty()
                || r.title.to_lowercase().contains(&query)
                || r.cwd.to_lowercase().contains(&query)
                || r.all_labels().iter().any(|l| l.to_lowercase().contains(&query)))
    };
    let top: Vec<SessionRow> = st.store.sessions(Some(&from.realm), 500).await?.into_iter().filter(|r| matches(r)).take(50).collect();
    let mut sides: Vec<SessionRow> = st.store.side_chats(&from.realm, 200).await?.into_iter().filter(|r| matches(r)).take(50).collect();
    let row = |r: &SessionRow, parent: Option<&SessionRow>| {
        let online = r.worker_id.parse::<WorkerId>().ok().is_some_and(|w| st.registry.get(w).is_some());
        let state = if !online {
            "offline"
        } else if r.status == "running" {
            "running"
        } else {
            "idle"
        };
        let mut v = json!({"id": r.id, "title": r.title, "state": state, "worker": r.worker_name, "labels": r.user_labels()});
        if let Some(p) = parent {
            v["side_chat_of"] = json!({"id": p.id, "title": p.title});
        }
        v
    };
    let mut out = Vec::new();
    for t in &top {
        out.push(row(t, None));
        for s in sides.iter().filter(|s| s.parent_id.as_deref() == Some(t.id.as_str())) {
            out.push(row(s, Some(t)));
        }
        sides.retain(|s| s.parent_id.as_deref() != Some(t.id.as_str()));
    }
    for s in &sides {
        let parent = match &s.parent_id {
            Some(p) => st.store.session(p).await?,
            None => None,
        };
        out.push(row(s, parent.as_ref()));
    }
    Ok(json!({"sessions": out}))
}

/// The claude-code-tools setting.
pub const CLAUDE_CODE_TOOLS: &str = "claude_code_tools";

/// The carbon6 tools Claude Code sessions in `realm` get (its own setting,
/// else root's, else automatic), or in the realm of the Settings request
/// (`None`). Automatic lists every tool, for workers that predate it.
pub async fn claude_code_tools(st: &HeadState, realm: Option<&str>) -> anyhow::Result<api::ClaudeCodeTools> {
    let raw = match realm {
        Some(r) => st.store.setting_for(CLAUDE_CODE_TOOLS, r).await?,
        None => st.store.setting(CLAUDE_CODE_TOOLS).await?,
    };
    let mut t = raw.and_then(|raw| serde_json::from_str::<api::ClaudeCodeTools>(&raw).ok()).unwrap_or(api::ClaudeCodeTools {
        automatic: true,
        tools: Vec::new(),
        core: None,
        native_all: false,
        settings: None,
        available: Vec::new(),
    });
    if t.automatic {
        t.tools = c6_worker::session::claude_code_tool_names().into_iter().map(|(n, _)| n).collect();
    }
    Ok(t)
}

/// The same, as a session is told it (at its start and with each message).
pub async fn claude_code_choice(st: &HeadState, realm: &str) -> anyhow::Result<c6_proto::ClaudeCodeToolChoice> {
    let t = claude_code_tools(st, Some(realm)).await?;
    Ok(c6_proto::ClaudeCodeToolChoice {
        automatic: t.automatic,
        tools: if t.automatic { Vec::new() } else { t.tools },
        core_chosen: t.core.is_some(),
        core: t.core.unwrap_or_default(),
        native_all: t.native_all,
        settings_json: t.settings.map(|v| v.to_string()).unwrap_or_default(),
    })
}

/// The subagent-limits setting.
pub const SUBAGENT_LIMITS: &str = "subagent_limits";

/// The limits in `realm` (its own, else root's), or in the realm of the
/// Settings request (`None`).
pub async fn subagent_limits(st: &HeadState, realm: Option<&str>) -> anyhow::Result<api::SubagentLimits> {
    let raw = match realm {
        Some(r) => st.store.setting_for(SUBAGENT_LIMITS, r).await?,
        None => st.store.setting(SUBAGENT_LIMITS).await?,
    };
    Ok(raw.and_then(|raw| api::SubagentLimits::from_stored_json(&raw).ok()).unwrap_or_default())
}

/// Refresh every live session, including descendants. Resolve each realm's
/// effective setting separately so a root edit cannot overwrite an override.
pub async fn refresh_notice_limits(st: &HeadState, worker: Option<WorkerId>) -> anyhow::Result<()> {
    // A settings change, not one worker's attach or move: lazy workers check.
    if worker.is_none() {
        st.registry.config_changed();
    }
    let sessions = background_settings_sessions(st, worker, "notice_settings_v1").await?;
    for session in sessions {
        let worker_id: WorkerId = session.worker_id.parse()?;
        // Lazy workers take notice settings with each session's pulled configuration.
        if worker.is_some_and(|id| id != worker_id)
            || !st.registry.get(worker_id).is_some_and(|live| {
                live.capabilities.iter().any(|c| c == "notice_settings_v1")
                    && !live.capabilities.iter().any(|c| c == c6_proto::LAZY_SPECS_CAPABILITY)
            })
        {
            continue;
        }
        let limits = subagent_limits(st, Some(&session.realm)).await?;
        let command = SessionCommand {
            command_id: Uuid::now_v7().to_string(),
            session_id: session.id.clone(),
            ownership_epoch: session.ownership_epoch as u64,
            kind: Some(session_command::Kind::UpdateNoticeLimits(c6_proto::NoticeLimits {
                notice_quiet_seconds: limits.notice_quiet_seconds,
                notice_max_wait_seconds: limits.notice_max_wait_seconds,
                notice_no_progress_limit: limits.notice_no_progress_limit,
                notice_failure_relaunch_limit: limits.notice_failure_relaunch_limit,
                notice_tokens_per_hour: limits.notice_tokens_per_hour,
                notice_loop_backoff_rounds: limits.notice_loop_backoff_rounds,
                notice_loop_backoff_max_seconds: limits.notice_loop_backoff_max_seconds,
                max_subagent_depth: Some(limits.max_depth),
                max_running_subagents: Some(limits.max_running),
                claude_code_trim_enabled: Some(limits.claude_code_trim_enabled),
                claude_code_trim_at: Some(limits.claude_code_trim_at),
                keep_warm_json: Some(serde_json::to_string(&limits.keep_warm)?),
                background_progress_json: Some(serde_json::to_string(&limits.background_progress)?),
                liveness_process_sample_seconds: Some(limits.liveness_process_sample_seconds),
                liveness_process_stall_seconds: Some(limits.liveness_process_stall_seconds),
            })),
        };
        // Offline sessions receive the latest settings when restored. Do not
        // fail a durable Settings edit merely because one worker disconnected.
        if st.store.session_routable(&session.id, worker_id, session.ownership_epoch).await? {
            st.registry.send_settings(worker_id, command).await;
        }
    }
    Ok(())
}

/// Continues a subagent whose last turn did not finish, with the realm's
/// resume prompt.
pub async fn resume(
    st: &HeadState,
    session_id: &str,
    req: &api::ResumeRequest,
    api_origin: Option<c6_proto::ApiMessageOrigin>,
) -> anyhow::Result<api::QueuedInput> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    if session.parent_call_id.is_none() {
        return Err(bad_request("only subagents are resumed; send the session a message instead"));
    }
    if session.observed {
        return Err(bad_request("this is Claude Code's own subagent: Claude Code continues it"));
    }
    if !matches!(session.end_reason.as_str(), "interrupted" | "error" | "worker_restarted") || session.status == "running" {
        return Err(bad_request("its last turn finished; send it a message instead"));
    }
    if let Some(why) = crate::usage::blocked(st, &session.all_labels(), &session.realm).await? {
        return Err(bad_request(format!("not sent: {why}")));
    }
    let text = crate::prompts::get(st, "session.subagent_resume", &session.realm).await;
    let worker_id: WorkerId = session.worker_id.parse()?;
    let id = Uuid::now_v7().to_string();
    let input = UserInput {
        text: text.clone(),
        command: "resume".into(),
        wake: req.wake,
        labels: session.head_labels(),
        api_origin,
        ..Default::default()
    };
    let data = input_command(&id, session_id, input);
    st.store.enqueue_command(&NewCommand { id: &id, session_id, worker_id, data, text: Some(&text) }).await?;
    publish_queue(st, session_id).await;
    st.registry.deliver(worker_id);
    Ok(api::QueuedInput { command_id: id, text, created_at: now_ms(), rejected: None, with_agent: false })
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum PlacementRequest {
    /// The complete destination, submitted and approved as one change.
    Target {
        expected_place_seq: u64,
        worker: String,
        cwd: String,
        #[serde(default)]
        clone: bool,
        #[serde(default)]
        worktree: Option<api::starts::WorktreeOptions>,
        #[serde(default)]
        copy_scratch: bool,
    },
    Folder {
        expected_place_seq: u64,
        cwd: String,
        #[serde(default)]
        copy_scratch: bool,
    },
    Worktree {
        expected_place_seq: u64,
        #[serde(default)]
        options: api::starts::WorktreeOptions,
    },
    LeaveWorktree {
        expected_place_seq: u64,
        #[serde(default)]
        merge: bool,
    },
    Back {
        expected_place_seq: u64,
        place_seq: u64,
    },
    Worker {
        expected_place_seq: u64,
        worker: String,
        #[serde(default)]
        clone: bool,
    },
}

#[derive(serde::Serialize)]
pub(crate) struct Placement {
    seq: u64,
    worker_id: String,
    cwd: String,
    worktree_branch: String,
    repo_root: String,
    copied_paths: Vec<String>,
    uncommitted_files: u32,
}

impl Placement {
    fn from_event(event: SessionEvent, worker: &mut String) -> Option<Self> {
        let seq = event.seq;
        match event.kind {
            Some(session_event::Kind::Started(s)) => Some(Self {
                seq,
                worker_id: worker.clone(),
                cwd: s.cwd,
                worktree_branch: s.worktree_branch,
                repo_root: s.repo_root,
                copied_paths: Vec::new(),
                uncommitted_files: 0,
            }),
            Some(session_event::Kind::PlaceChanged(p)) => p.to.map(|s| {
                if !s.worker_id.is_empty() {
                    worker.clone_from(&s.worker_id);
                }
                Self {
                    seq,
                    worker_id: worker.clone(),
                    cwd: s.cwd,
                    worktree_branch: s.worktree_branch,
                    repo_root: s.repo_root,
                    copied_paths: p.copied_paths,
                    uncommitted_files: p.uncommitted_files,
                }
            }),
            _ => None,
        }
    }

    pub(crate) fn in_worktree(&self) -> bool {
        !self.worktree_branch.is_empty()
    }

    /// Starts from the source repository when the session has a worktree,
    /// not from that session's checked-out branch.
    pub(crate) fn start_folder(&self) -> &str {
        if self.in_worktree() && !self.repo_root.is_empty() { &self.repo_root } else { &self.cwd }
    }
}

/// Find the latest durable placement in the raw journal without loading the
/// whole transcript. The watermark comes from the same session row as its
/// current route, so a concurrent move cannot mix the two placements.
pub(crate) async fn latest_placement_event(st: &HeadState, id: &str, at: u64) -> anyhow::Result<Option<SessionEvent>> {
    let mut through = i64::try_from(at)?;
    while through > 0 {
        let page = sqlx::query_scalar::<_, Vec<u8>>("SELECT data FROM events WHERE session_id = ? AND seq <= ? ORDER BY seq DESC LIMIT 32")
            .bind(id)
            .bind(through)
            .fetch_all(&st.store.pool)
            .await?;
        if page.is_empty() {
            break;
        }
        for row in page {
            let ev = SessionEvent::decode(row.as_slice())?;
            if matches!(ev.kind, Some(session_event::Kind::Started(_) | session_event::Kind::PlaceChanged(_))) {
                return Ok(Some(ev));
            }
            through = i64::try_from(ev.seq)? - 1;
        }
    }
    Ok(None)
}

pub(crate) async fn current_placement(st: &HeadState, session: &SessionRow) -> anyhow::Result<Option<Placement>> {
    let event = latest_placement_event(st, &session.id, u64::try_from(session.last_seq)?).await?;
    let mut worker = session.worker_id.clone();
    Ok(event.and_then(|event| Placement::from_event(event, &mut worker)))
}

/// Current and previous places, newest first. This reads raw events because
/// conversation rewind must neither undo placement nor erase its history.
pub(crate) async fn placements(st: &HeadState, session_id: &str) -> anyhow::Result<Vec<Placement>> {
    let events = st.store.events_after(session_id, 0, i64::MAX).await?;
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let mut worker = events
        .iter()
        .find_map(|event| match &event.kind {
            Some(session_event::Kind::PlaceChanged(p)) => p.from.as_ref().filter(|s| !s.worker_id.is_empty()).map(|s| s.worker_id.clone()),
            _ => None,
        })
        .unwrap_or(session.worker_id);
    Ok(events
        .into_iter()
        .filter_map(|event| Placement::from_event(event, &mut worker))
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect())
}

/// Queues a user-authorized same-worker change. `session` must already have
/// been resolved in the caller's realm. Only its worker can commit the move.
/// Picker candidates use exactly the same recorded folders as move preflight.
/// The worker validates repository identity; head paths are hints, not trust.
pub(crate) async fn known_placement_folders(st: &HeadState, worker_id: WorkerId) -> anyhow::Result<Vec<String>> {
    let worker = st.store.worker(worker_id).await?.ok_or_else(|| not_found("no such worker"))?;
    let mut folders: std::collections::BTreeSet<String> =
        sqlx::query_scalar::<_, String>("SELECT DISTINCT cwd FROM sessions WHERE worker_id = ? AND ssh_target = '' AND cwd != ''")
            .bind(worker_id.to_string())
            .fetch_all(&st.store.pool)
            .await?
            .into_iter()
            .collect();
    for template in crate::templates::all(st, &crate::realms::Caller::root()).await?.into_iter().map(|t| t.template) {
        if template.ssh.is_empty()
            && !template.cwd.is_empty()
            && (template.workers.is_empty() || template.workers.iter().any(|w| w == "*" || w == &worker.name || w == &worker.id))
        {
            folders.insert(template.cwd);
        }
    }
    Ok(folders.into_iter().collect())
}

pub(crate) async fn placement_candidates(st: &HeadState, session: &SessionRow, target: &str) -> anyhow::Result<serde_json::Value> {
    let target_id: WorkerId = target.parse().map_err(|_| bad_request("Worker: choose a destination worker"))?;
    let worker = st.store.worker(target_id).await?.ok_or_else(|| not_found("Worker: destination worker not found"))?;
    if worker.revoked_at.is_some() || !crate::realms::available(&worker.realms, &session.realm) {
        return Err(crate::forbidden("Worker: this session's realm may not use that worker"));
    }
    let source_id: WorkerId = session.worker_id.parse()?;
    let source = st
        .registry
        .call(source_id, "repos.list", serde_json::json!({"cwd": session.cwd}), Duration::from_secs(30))
        .await
        .map_err(|e| conflict(format!("Folder: cannot inspect the current repository: {e}")))?;
    if source["remote"].as_str().is_none_or(str::is_empty) {
        // Scratch has no repository identity. Never auto-select an unrelated
        // checkout merely because the destination happens to know one.
        return Ok(serde_json::json!({"remote": null, "folders": []}));
    }
    let folders = known_placement_folders(st, target_id).await?;
    st.registry
        .call(target_id, "repos.list", serde_json::json!({"remote": source["remote"], "known_folders": folders}), Duration::from_secs(30))
        .await
        .map_err(|e| conflict(format!("Folder: cannot list repositories on {}: {e}", worker.name)))
}

pub(crate) async fn change_place(st: &HeadState, session: &SessionRow, req: &PlacementRequest) -> anyhow::Result<String> {
    use crate::{conflict, forbidden};
    let worker_id: WorkerId = session.worker_id.parse()?;
    let worker = st.store.worker(worker_id).await?.ok_or_else(|| not_found("no such worker"))?;
    if !crate::realms::available(&worker.realms, &session.realm) {
        return Err(forbidden("the session's realm may not use this worker"));
    }
    let live = st.registry.get(worker_id).ok_or_else(|| conflict("worker is not connected"))?;
    if let PlacementRequest::Target { worker, cwd, clone, worktree, .. } = req {
        worker.parse::<WorkerId>().map_err(|_| bad_request("Worker: choose a destination worker"))?;
        if cwd.trim().is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
            return Err(bad_request("Folder: choose an absolute destination folder on the selected worker"));
        }
        if *clone && worker == &session.worker_id {
            return Err(bad_request("Folder: cloning is only supported when moving to another worker"));
        }
        if let Some(options) = worktree {
            api::starts::check_options(options).map_err(|e| bad_request(format!("Worktree: {e}")))?;
            if options.cleanup_mode() != "off" {
                return Err(bad_request("Worktree: placement worktrees are kept for Move back; choose cleanup off"));
            }
        }
    }
    let destination = match req {
        PlacementRequest::Target { expected_place_seq, worker, clone, cwd, .. } if worker != &session.worker_id => {
            Some((*expected_place_seq, worker.clone(), *clone, Some(cwd.clone())))
        }
        PlacementRequest::Worker { expected_place_seq, worker, clone } => Some((*expected_place_seq, worker.clone(), *clone, None)),
        PlacementRequest::Back { expected_place_seq, place_seq } => {
            let earlier = placements(st, &session.id)
                .await?
                .into_iter()
                .skip(1)
                .find(|p| p.seq == *place_seq)
                .ok_or_else(|| bad_request("choose an earlier place from this session's placement history"))?;
            (earlier.worker_id != session.worker_id).then_some((*expected_place_seq, earlier.worker_id, false, Some(earlier.cwd)))
        }
        _ => None,
    };
    if let Some((expected, target, clone, previous)) = destination {
        if matches!(worker.role.as_str(), "head" | "memex") {
            return Err(bad_request("only sessions on ordinary workers can move between workers"));
        }
        let target_id: WorkerId = target.parse().map_err(|_| bad_request("choose a destination worker"))?;
        let target_worker = st.store.worker(target_id).await?.ok_or_else(|| not_found("no such destination worker"))?;
        if matches!(target_worker.role.as_str(), "head" | "memex") {
            return Err(bad_request("choose a session worker, not the head or memex"));
        }
        if !crate::realms::available(&target_worker.realms, &session.realm) || target_worker.revoked_at.is_some() {
            return Err(forbidden("the session's realm may not use the destination worker"));
        }
        let target_live = st.registry.get(target_id).ok_or_else(|| conflict("destination worker is not connected"))?;
        if matches!(req, PlacementRequest::Target { .. })
            && !target_live.capabilities.iter().any(|c| c == c6_proto::SESSION_MOVE_TARGET_CAPABILITY)
        {
            return Err(conflict("Worker: update the destination worker before selecting a folder or worktree there"));
        }
        if !live.capabilities.iter().any(|c| c == c6_proto::SESSION_MOVE_CAPABILITY)
            || !target_live.capabilities.iter().any(|c| c == c6_proto::SESSION_MOVE_CAPABILITY)
        {
            return Err(conflict("both workers must support fenced session moves"));
        }
        let mut request = serde_json::json!({"clone": clone, "previous_cwd": previous,
            "known_folders": known_placement_folders(st, target_id).await?,
            "notice_template": crate::prompts::get(st, "session.place_changed", &session.realm).await});
        if let PlacementRequest::Target { cwd, worktree, copy_scratch, .. } = req {
            request["cwd"] = serde_json::json!(cwd);
            let worktree = worktree.as_ref().map(|options| api::starts::WorktreeOptions {
                branch: api::starts::branch_name(&options.branch, &session.title, Some(&session.id)),
                ..options.clone()
            });
            request["worktree"] = serde_json::json!(worktree);
            request["copy_scratch"] = serde_json::json!(copy_scratch);
        }
        return crate::session_moves::start(st, &session.id, worker_id, target_id, expected, request).await;
    }
    if !live.capabilities.iter().any(|c| c == "same_worker_placement_v1") {
        return Err(conflict("this worker does not support changing place"));
    }
    if session.parent_id.is_some()
        || session.root_id.is_some()
        || !session.remote_template.is_empty()
        || session.observed
        || !session.ssh_target.is_empty()
        || st.store.connection(&session.connection_id).await?.is_some_and(|c| c.kind == "claude_code")
    {
        return Err(bad_request("changing place is only supported for top-level local sessions in carbon6's own loop"));
    }
    if session.status != "idle" || session.archived != 0 {
        return Err(conflict("only an idle, unarchived session can change place"));
    }
    let mut change = c6_proto::ChangePlace {
        notice_template: crate::prompts::get(st, "session.place_changed", &session.realm).await,
        ..Default::default()
    };
    match req {
        PlacementRequest::Target { expected_place_seq, cwd, worktree, copy_scratch, .. } => {
            change.expected_place_seq = *expected_place_seq;
            change.cwd.clone_from(cwd);
            change.copy_scratch = *copy_scratch;
            change.action = "target".into();
            if let Some(options) = worktree {
                change.worktree_spec = Some(c6_proto::WorktreeSpec {
                    branch: api::starts::branch_name(&options.branch, &session.title, None),
                    base: options.base.clone(),
                    fetch: options.fetch,
                    track: options.track,
                    setup: options.setup.clone(),
                });
            }
        }
        PlacementRequest::Worker { .. } => unreachable!("worker move handled above"),
        PlacementRequest::Folder { expected_place_seq, cwd, copy_scratch } => {
            if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
                return Err(bad_request("choose a destination folder"));
            }
            change.expected_place_seq = *expected_place_seq;
            change.cwd.clone_from(cwd);
            change.copy_scratch = *copy_scratch;
        }
        PlacementRequest::Worktree { expected_place_seq, options } => {
            api::starts::check_options(options).map_err(bad_request)?;
            // A placement worktree is retained for Move back; archival policy
            // needs to cover all retained places before it can remove one.
            if options.cleanup_mode() != "off" {
                return Err(bad_request("placement worktrees are kept for Move back; automatic cleanup is not supported yet"));
            }
            change.expected_place_seq = *expected_place_seq;
            change.action = "worktree".into();
            change.worktree_spec = Some(c6_proto::WorktreeSpec {
                branch: api::starts::branch_name(&options.branch, &session.title, None),
                base: options.base.clone(),
                fetch: options.fetch,
                track: options.track,
                setup: options.setup.clone(),
            });
        }
        PlacementRequest::LeaveWorktree { expected_place_seq, merge } => {
            change.expected_place_seq = *expected_place_seq;
            change.action = "leave_worktree".into();
            change.merge = *merge;
        }
        PlacementRequest::Back { expected_place_seq, place_seq } => {
            change.expected_place_seq = *expected_place_seq;
            change.action = "back".into();
            change.previous_place_seq = *place_seq;
        }
    }
    let current = placements(st, &session.id).await?;
    if current.first().is_none_or(|p| p.seq != change.expected_place_seq) {
        return Err(conflict("the session's place changed; refresh and try again"));
    }
    if change.action == "back" && !current.iter().skip(1).any(|p| p.seq == change.previous_place_seq) {
        return Err(bad_request("choose an earlier place from this session's placement history"));
    }
    let id = Uuid::now_v7().to_string();
    let data = SessionCommand {
        command_id: id.clone(),
        session_id: session.id.clone(),
        kind: Some(session_command::Kind::ChangePlace(change)),
        ownership_epoch: 0,
    }
    .encode_to_vec();
    if !st.store.enqueue_placement_command(&NewCommand { id: &id, session_id: &session.id, worker_id, data, text: None }).await? {
        return Err(conflict("wait for the session's pending commands before changing place"));
    }
    st.registry.deliver(worker_id);
    Ok(id)
}

/// Queues a rewind (applied after a running turn is interrupted). Commands
/// keep their order, so a message sent right after lands on the rewound
/// conversation.
pub async fn rewind(st: &HeadState, session_id: &str, req: &api::RewindRequest) -> anyhow::Result<()> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    if st.store.connection(&session.connection_id).await?.is_some_and(|c| c.kind == "claude_code") {
        let worker: WorkerId = session.worker_id.parse()?;
        if !st.registry.get(worker).is_some_and(|w| w.capabilities.iter().any(|c| c == "claude_rewind")) {
            return Err(bad_request("This worker cannot confirm a Claude Code memory rewind. Connect an updated worker before rewinding."));
        }
    }
    if session.parent_call_id.is_some() {
        return Err(bad_request("subagent sessions cannot be rewound"));
    }
    let target = st.store.events_after(session_id, req.to_seq.saturating_sub(1), 1).await?;
    // Unknown provenance is not evidence against the person. Only positive
    // nonhuman provenance (including agent notices) prevents rewind.
    if !matches!(target.first().and_then(|e| e.kind.as_ref()), Some(session_event::Kind::User(u))
        if u.api_origin.is_none() && u.from_session_id.is_empty() && u.delegated_by.is_empty()
            && !matches!(u.command.as_str(), "task-notification" | "stop-hook"))
        || target[0].seq != req.to_seq
    {
        return Err(bad_request("can only rewind to before one of your messages"));
    }
    // A handoff to or from Claude Code cannot be taken back: the other
    // runtime's conversation would not follow.
    let since = st.store.events_after(session_id, req.to_seq.saturating_sub(1), i64::MAX).await?;
    if since.iter().any(|e| matches!(&e.kind, Some(session_event::Kind::ModelSwitched(m)) if m.handoff.is_some())) {
        return Err(bad_request(
            "can only rewind to a message after the last switch between Claude Code and carbon6's agent: the other runtime's conversation cannot be taken back",
        ));
    }
    let worker_id: WorkerId = session.worker_id.parse()?;
    let id = Uuid::now_v7().to_string();
    let data = SessionCommand {
        command_id: id.clone(),
        session_id: session_id.to_owned(),
        kind: Some(session_command::Kind::Rewind(c6_proto::Rewind { to_seq: req.to_seq, restore_files: req.restore_files })),
        ownership_epoch: 0,
    }
    .encode_to_vec();
    st.store.enqueue_command(&NewCommand { id: &id, session_id, worker_id, data, text: None }).await?;
    st.registry.deliver(worker_id);
    Ok(())
}

/// The spec for switching `session` to another model. A switch between
/// Claude Code and other connections hands the session over to the other
/// runtime (docs/architecture.md, "Model switching"): the worker rebuilds
/// its tools and prompt and passes the conversation on as a transcript.
/// Claude Code runs only top-level sessions on a worker that has it.
async fn model_switch(
    st: &HeadState,
    session: &SessionRow,
    connection_id: &str,
    model: &str,
    effort: Option<String>,
) -> anyhow::Result<ModelSpec> {
    let effort = check_effort(effort)?;
    let to = st.store.effective_connection(connection_id).await?.ok_or_else(|| bad_request("no such connection"))?;
    crate::pools::not_for_sessions(&to, "a session")?;
    if !crate::realms::available(&to.realms, &session.realm) {
        return Err(bad_request(format!("the connection {} is not available to realm {}", to.name, session.realm)));
    }
    let from = st.store.effective_connection(&session.connection_id).await?.map(|c| c.kind).unwrap_or_default();
    if to.kind == "claude_code" && from != "claude_code" {
        let worker: Option<WorkerId> = session.worker_id.parse().ok();
        let refusal = if session.parent_call_id.is_some() {
            Some("subagents run in carbon6's own loop, not on Claude Code".to_owned())
        } else if !session.ssh_target.is_empty() {
            Some("Claude Code runs on the worker itself, not over SSH: this session works on another machine".to_owned())
        } else if worker.is_some() && worker == st.assistant.head_id() {
            // Ask runs Claude Code on the head's machine (docs/ask.md §3).
            st.claude_bin().is_none().then(|| "Claude Code (`claude`) is not on the head machine's PATH".to_owned())
        } else {
            // A connected worker says whether it has Claude Code; one that
            // is away gets the switch with the message, and says so then.
            match worker.and_then(|w| st.registry.get(w)) {
                Some(live) if !live.capabilities.iter().any(|c| c == "claude_code") => Some(format!(
                    "Claude Code (`claude`) is not installed on {}: install it there and sign in, or pick another connection",
                    if session.worker_name.is_empty() { "this session's worker" } else { &session.worker_name }
                )),
                _ => None,
            }
        };
        if let Some(why) = refusal {
            return Err(bad_request(format!("this session cannot switch to Claude Code: {why}")));
        }
    }
    Ok(ModelSpec {
        connection_id: connection_id.to_owned(),
        model: model.to_owned(),
        max_output_tokens: 0,
        effort: effort.unwrap_or_default(),
        compact_at_percent: compact_at(&to),
        connection_kind: to.kind,
    })
}

/// Interrupts are not queued: they only make sense while the worker is
/// connected and running the turn.
pub async fn interrupt(st: &HeadState, session_id: &str) -> anyhow::Result<bool> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    interrupt_on(st, &session, String::new()).await
}

/// Send now for a message already with the agent (`command_id`): it gets it
/// at once (docs/background.md §4). Not queued, like an interrupt; an older
/// worker takes it as one.
pub async fn send_queued_now(st: &HeadState, session_id: &str, command_id: &str) -> anyhow::Result<bool> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    interrupt_on(st, &session, command_id.to_owned()).await
}

async fn send_control(st: &HeadState, session: &SessionRow, mut cmd: SessionCommand) -> anyhow::Result<bool> {
    let worker_id = session.worker_id.parse()?;
    if !st.store.session_routable(&session.id, worker_id, session.ownership_epoch).await? {
        return Err(crate::conflict("the session's worker is changing"));
    }
    cmd.ownership_epoch = session.ownership_epoch as u64;
    if session.incognito {
        return Ok(st.registry.send_incognito(worker_id, vec![cmd]));
    }
    Ok(st.registry.send_command(worker_id, cmd))
}

/// Only live state exists; erasing an already-closed session is harmless.
pub(crate) async fn erase_incognito(st: &HeadState, id: &str) -> anyhow::Result<bool> {
    let removed = crate::remote::private_erase_tree(st, id);
    if removed.is_empty() {
        return Ok(false);
    }
    crate::decisions::erase_live(st, &removed);
    for row in removed {
        st.hub.close(&row.id);
        stop_incognito_worker(st, row.worker_id.parse()?, &row.id, row.ownership_epoch as u64);
    }
    st.registry.bump();
    Ok(true)
}

pub(crate) fn stop_incognito_worker(st: &HeadState, worker: WorkerId, id: &str, epoch: u64) {
    st.registry.send_incognito(
        worker,
        vec![SessionCommand {
            command_id: Uuid::now_v7().to_string(),
            session_id: id.to_owned(),
            kind: Some(session_command::Kind::CloseIncognito(c6_proto::CloseIncognito {})),
            ownership_epoch: epoch,
        }],
    );
}

async fn interrupt_on(st: &HeadState, session: &SessionRow, send_now: String) -> anyhow::Result<bool> {
    let cmd = SessionCommand {
        command_id: Uuid::now_v7().to_string(),
        session_id: session.id.clone(),
        kind: Some(session_command::Kind::Interrupt(c6_proto::Interrupt { send_now })),
        ..Default::default()
    };
    send_control(st, session, cmd).await
}

/// The worker takes Send now itself (`UserInput.send_now`), or isn't
/// connected to say. The head's own (assistant conversations) does.
fn sends_now(st: &HeadState, worker_id: WorkerId) -> bool {
    st.assistant.head_id() == Some(worker_id)
        || st.registry.get(worker_id).is_none_or(|live| live.capabilities.iter().any(|c| c == "send_now"))
}

/// Your answer to a tool call waiting for approval. `false`: its worker is
/// not connected.
pub async fn decide(st: &HeadState, session_id: &str, call_id: &str, allow: bool) -> anyhow::Result<bool> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let cmd = SessionCommand {
        command_id: Uuid::now_v7().to_string(),
        session_id: session_id.to_owned(),
        kind: Some(session_command::Kind::Approve(c6_proto::Approve { call_id: call_id.to_owned(), allow })),
        ownership_epoch: 0,
    };
    send_control(st, &session, cmd).await
}

/// Answers the assistant's question `call_id` in a conversation. Whether
/// it reached the conversation.
pub async fn answer_question(
    st: &HeadState,
    session_id: &str,
    call_id: &str,
    values: serde_json::Map<String, serde_json::Value>,
    cancelled: bool,
) -> anyhow::Result<bool> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let cmd = SessionCommand {
        command_id: Uuid::now_v7().to_string(),
        session_id: session_id.to_owned(),
        ownership_epoch: 0,
        kind: Some(session_command::Kind::Answer(c6_proto::Answer {
            call_id: call_id.to_owned(),
            values_json: serde_json::Value::Object(values).to_string(),
            cancelled,
        })),
    };
    send_control(st, &session, cmd).await
}

/// Where a new session runs: the connection, model, effort and subagent
/// model.
#[derive(Debug, Default)]
struct Routed {
    connection: String,
    model: String,
    effort: String,
    subagent_model: String,
    /// The subagents' connection (an id; empty: the session's) and effort.
    subagent_connection: String,
    subagent_effort: String,
    tools: Vec<String>,
}

/// Fills in what a new session left out. A model given: as is (on the
/// given connection, or the first). Otherwise the first enabled routing
/// rule matching `labels` on that connection (any, if none was given);
/// then the connection of your latest session (if none was given) and
/// its default model, or the model of your latest session on it.
/// The connection and model for a new session in `realm` with these
/// labels: the realm's routing rules first, then root's.
async fn route(st: &HeadState, connection: &str, model: &str, labels: &[String], realm: &str) -> anyhow::Result<Routed> {
    let connections = st.store.effective_connections().await?;
    let connection = connection.trim();
    let model = model.trim();
    if !connection.is_empty() && !connections.iter().any(|c| c.id == connection) {
        return Err(bad_request("no such connection"));
    }
    // Not a pool: sessions dial their connection.
    let first = || {
        connections
            .iter()
            .find(|c| c.kind != crate::pools::KIND)
            .map(|c| c.id.clone())
            .ok_or_else(|| bad_request("add a connection first (Settings → Connections)"))
    };
    if !model.is_empty() {
        let connection = if connection.is_empty() { first()? } else { connection.to_owned() };
        return Ok(Routed { connection, model: model.to_owned(), ..Default::default() });
    }
    let routes: Vec<api::Route> = serde_json::from_str(&st.store.setting_for(ROUTES, realm).await?.unwrap_or_default()).unwrap_or_default();
    // A rule's connection, by name or id: None when it names one that is gone.
    let rule_connection = |r: &api::Route| -> Option<String> {
        let want = r.connection.trim();
        if want.is_empty() {
            return Some(String::new());
        }
        connections.iter().find(|c| c.id == want || c.name == want).map(|c| c.id.clone())
    };
    let hit = routes.into_iter().filter(|r| r.enabled && api::labels::applies(&r.applies_to, labels)).find_map(|r| {
        let rc = rule_connection(&r)?;
        (connection.is_empty() || rc.is_empty() || rc == connection).then_some((rc, r))
    });
    if let Some((rc, r)) = hit {
        let connection = match (connection, rc.as_str()) {
            ("", "") => match st.store.latest_model("").await? {
                Some((latest, _)) => latest,
                None => first()?,
            },
            ("", rc) => rc.to_owned(),
            (c, _) => c.to_owned(),
        };
        // A subagent connection that is gone: the session's.
        let subagent_connection = connections
            .iter()
            .find(|c| {
                !r.subagent_connection.trim().is_empty() && (c.id == r.subagent_connection.trim() || c.name == r.subagent_connection.trim())
            })
            .map(|c| c.id.clone())
            .unwrap_or_default();
        return Ok(Routed {
            connection,
            model: r.model.trim().to_owned(),
            effort: r.effort,
            subagent_model: r.subagent_model.trim().to_owned(),
            subagent_connection,
            subagent_effort: r.subagent_effort.trim().to_owned(),
            tools: r.tools,
        });
    }
    let connection = match (connection, st.store.latest_model("").await?) {
        ("", Some((latest, _))) => latest,
        ("", None) => first()?,
        (c, _) => c.to_owned(),
    };
    let row = connections.iter().find(|c| c.id == connection);
    if let Some(m) = row.and_then(|c| c.default_model.clone()).filter(|m| !m.trim().is_empty()) {
        return Ok(Routed { connection, model: m.trim().to_owned(), ..Default::default() });
    }
    if let Some((_, m)) = st.store.latest_model(&connection).await? {
        return Ok(Routed { connection, model: m, ..Default::default() });
    }
    Err(bad_request("pick a model: there is no routing rule for this session and the connection has no default model"))
}

/// Checks routing rules before they are saved.
pub async fn check_routes(st: &HeadState, routes: &[api::Route]) -> anyhow::Result<()> {
    let connections = st.store.effective_connections().await?;
    let valid_tools: Vec<String> = [c6_llm::ToolProfile::Generic, c6_llm::ToolProfile::Claude, c6_llm::ToolProfile::Codex]
        .into_iter()
        .flat_map(c6_worker::session::builtin_tool_names)
        .collect();
    for r in routes {
        if r.name.trim().is_empty() {
            return Err(bad_request("a routing rule needs a name"));
        }
        if r.model.trim().is_empty() {
            return Err(bad_request(format!("routing rule {:?}: a model is required", r.name)));
        }
        let want = r.connection.trim();
        if !want.is_empty() {
            let c = connections
                .iter()
                .find(|c| c.id == want || c.name == want)
                .ok_or_else(|| bad_request(format!("routing rule {:?}: no connection {want:?}", r.name)))?;
            // A pool only for what runs in the head (the assistant and
            // model-backed tasks, including work and projects).
            let head_side = r.applies_to.iter().any(|l| {
                [
                    crate::assistant::LABEL,
                    crate::suggestions::ROUTE_LABEL,
                    crate::catchup::ROUTE_LABEL,
                    crate::timeline::ROUTE_LABEL,
                    crate::naming::ROUTE_LABEL,
                    crate::work::ROUTE_LABEL,
                    crate::projects::ROUTE_LABEL,
                    "task:transcribe",
                    "task:tidy",
                    "task:shift",
                ]
                .contains(&l.as_str())
            });
            if !head_side {
                crate::pools::not_for_sessions(
                    c,
                    &format!(
                        "routing rule {:?} (unless it applies to assistant, task:suggest, task:catchup, task:timeline, task:name, \
                         task:work, task:projects, task:transcribe, task:tidy or task:shift)",
                        r.name
                    ),
                )?;
            }
        }
        check_effort(Some(r.effort.clone())).map_err(|e| bad_request(format!("routing rule {:?}: {e}", r.name)))?;
        let sub = r.subagent_connection.trim();
        if !sub.is_empty() {
            match connections.iter().find(|c| c.id == sub || c.name == sub) {
                None => return Err(bad_request(format!("routing rule {:?}: no connection {sub:?} for subagents", r.name))),
                Some(c) if c.kind == "claude_code" => {
                    return Err(bad_request(format!(
                        "routing rule {:?}: subagents run in carbon6's own loop, not on Claude Code; pick an API connection for them",
                        r.name
                    )));
                }
                Some(c) => crate::pools::not_for_sessions(c, &format!("routing rule {:?}: subagents", r.name))?,
            }
            if r.subagent_model.trim().is_empty() {
                return Err(bad_request(format!("routing rule {:?}: a subagent connection needs a subagent model", r.name)));
            }
        }
        check_effort(Some(r.subagent_effort.clone())).map_err(|e| bad_request(format!("routing rule {:?}: subagent {e}", r.name)))?;
        for tool in &r.tools {
            if !c6_tools::tool_allowed(&valid_tools, tool) && !c6_tools::is_mcp_tool_name(tool) {
                let names = c6_worker::session::builtin_tool_names(c6_llm::ToolProfile::Generic);
                return Err(bad_request(format!(
                    "routing rule {:?}: unknown tool {tool:?}; valid tools: {} (names in other profiles also accepted), or mcp__<server>__<tool>",
                    r.name,
                    names.join(", ")
                )));
            }
        }
        check_selector(&r.applies_to)?;
    }
    Ok(())
}

/// Checks policies before they are saved.
pub fn check_policies(policies: &[api::Policy]) -> anyhow::Result<()> {
    for p in policies {
        if p.name.trim().is_empty() {
            return Err(bad_request("a policy needs a name"));
        }
        if !matches!(p.action.as_str(), "ask" | "deny") {
            return Err(bad_request(format!("policy {:?}: the action is ask or deny", p.name)));
        }
        for (what, re) in [("tools", &p.tools), ("pattern", &p.pattern)] {
            if !re.trim().is_empty()
                && let Err(e) = regex::Regex::new(re)
            {
                return Err(bad_request(format!("policy {:?}: {what} is not a valid regular expression: {e}", p.name)));
            }
        }
    }
    Ok(())
}

/// Inspect without loading an actor, waking a model, or consuming its output cursor.
/// Lifecycle metadata survives a worker restart; in-memory stream buffers do not.
pub async fn task_snapshot(st: &HeadState, session_id: &str, task_id: &str) -> anyhow::Result<api::TaskSnapshot> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    task_snapshot_with_options(st, &session, task_id, &api::TaskInspectOptions::default()).await
}

pub(crate) async fn task_snapshot_with_options(
    st: &HeadState,
    session: &SessionRow,
    task_id: &str,
    options: &api::TaskInspectOptions,
) -> anyhow::Result<api::TaskSnapshot> {
    let mut params = json!({"session_id": session.id, "task_id": task_id});
    if options.processes || options.files || options.tail.is_some() {
        params["options"] = serde_json::to_value(options)?;
    }
    if let Ok(value) = st.registry.call(session.worker_id.parse()?, "session.task", params, Duration::from_secs(5)).await
        && !value.is_null()
    {
        if let Some(error) = value.get("inspection_error") {
            let message = error["message"].as_str().unwrap_or("task inspection failed");
            return Err(match error["code"].as_str() {
                Some("forbidden") => crate::forbidden(message),
                Some("invalid") => bad_request(message),
                Some("not_found") => not_found(message),
                _ => anyhow::anyhow!("worker task inspection failed: {message}"),
            });
        }
        let snapshot: api::TaskSnapshot = serde_json::from_value(value)?;
        if options.tail.is_some() && snapshot.introspection.as_ref().and_then(|i| i.tail.as_ref()).is_none() {
            return Err(conflict("file tail is unavailable from this worker"));
        }
        return Ok(snapshot);
    }
    let events = st.store.events_after(&session.id, 0, i64::MAX).await?;
    let (event, task) = events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            Some(session_event::Kind::BackgroundTask(task)) if task.task_id == task_id => Some((event, task)),
            _ => None,
        })
        .ok_or_else(|| not_found("no such task"))?;
    if options.tail.is_some() {
        return Err(conflict("file tail is unavailable without the live task on its worker"));
    }
    let running = task.state == "started";
    let unavailable = api::TaskStream {
        note: "Stream unavailable: task output is held in worker memory, which is not reachable or was cleared by a restart.".into(),
        ..Default::default()
    };
    Ok(api::TaskSnapshot {
        task_id: task.task_id.clone(),
        kind: task.kind.clone(),
        command: task.description.clone(),
        running,
        exit_code: (!running && task.state != "lost" && task.kind != "claude_code").then_some(task.exit_code),
        elapsed_ms: if running { c6_core::now_ms().saturating_sub(event.ts_ms).max(0) as u64 } else { task.elapsed_ms },
        stdin: api::TaskStream { note: "Input was not recorded; no interactive stdin is available.".into(), ..Default::default() },
        stdout: unavailable.clone(),
        stderr: unavailable.clone(),
        combined: (task.kind == "claude_code").then_some(unavailable),
        introspection: None,
    })
}

/// Delivers a session's held notices now and refreshes its notice limits
/// (docs/background.md §5). `false`: its worker is not connected.
pub async fn release_notices(st: &HeadState, session_id: &str) -> anyhow::Result<bool> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let limits = subagent_limits(st, Some(&session.realm)).await?;
    let cmd = SessionCommand {
        command_id: Uuid::now_v7().to_string(),
        session_id: session_id.to_owned(),
        ownership_epoch: 0,
        kind: Some(session_command::Kind::ReleaseNotices(c6_proto::ReleaseNotices {
            limits: Some(c6_proto::NoticeLimits {
                notice_quiet_seconds: limits.notice_quiet_seconds,
                notice_max_wait_seconds: limits.notice_max_wait_seconds,
                notice_no_progress_limit: limits.notice_no_progress_limit,
                notice_failure_relaunch_limit: limits.notice_failure_relaunch_limit,
                notice_tokens_per_hour: limits.notice_tokens_per_hour,
                notice_loop_backoff_rounds: limits.notice_loop_backoff_rounds,
                notice_loop_backoff_max_seconds: limits.notice_loop_backoff_max_seconds,
                max_subagent_depth: Some(limits.max_depth),
                max_running_subagents: Some(limits.max_running),
                claude_code_trim_enabled: Some(limits.claude_code_trim_enabled),
                claude_code_trim_at: Some(limits.claude_code_trim_at),
                keep_warm_json: Some(serde_json::to_string(&limits.keep_warm)?),
                background_progress_json: Some(serde_json::to_string(&limits.background_progress)?),
                liveness_process_sample_seconds: Some(limits.liveness_process_sample_seconds),
                liveness_process_stall_seconds: Some(limits.liveness_process_stall_seconds),
            }),
        })),
    };
    send_control(st, &session, cmd).await
}

pub async fn recovery_action(st: &HeadState, session: &SessionRow, request: api::SessionRecoveryRequest) -> anyhow::Result<()> {
    if recovery_status(st, &session.id).await.is_some_and(|s| s.automatic) {
        return Err(conflict("recovery continues automatically; no action is needed"));
    }
    let worker_id = session.worker_id.parse()?;
    if session.archived != 0 || !st.store.session_routable(&session.id, worker_id, session.ownership_epoch).await? {
        return Err(conflict("this session cannot be recovered on its current worker"));
    }
    st.registry
        .call(
            worker_id,
            "session.recovery_action",
            json!({
                "session_id": session.id, "ownership_epoch": session.ownership_epoch,
                "incident": request.incident, "action": request.action,
            }),
            Duration::from_secs(5),
        )
        .await
        .map_err(conflict)?;
    Ok(())
}

/// Recovery can outlive the worker journal. Accept status only from the
/// current owner; use the head's existing notification and report delivery.
pub(crate) async fn report_recovery(st: &HeadState, worker: WorkerId, session: &SessionRow, params: &Value) -> anyhow::Result<Value> {
    let epoch = params["ownership_epoch"].as_i64().ok_or_else(|| bad_request("ownership_epoch is required"))?;
    if !st.store.session_routable(&session.id, worker, epoch).await? {
        // A move gate is temporary. Do not acknowledge a status or clear
        // without taking it while this incarnation still owns the session.
        // Re-read ownership as the move may have completed since dispatch.
        return match st.store.session(&session.id).await? {
            // No retry is useful once this incarnation is superseded.
            None => Ok(Value::Null),
            Some(owner) if owner.ownership_epoch > epoch => Ok(Value::Null),
            Some(owner) if owner.worker_id != worker.to_string() => Err(bad_request("that session is not on this worker")),
            Some(owner) if owner.ownership_epoch == epoch => Err(conflict("session is moving; retry the recovery status")),
            Some(_) => Err(conflict("that recovery status does not match the current ownership epoch")),
        };
    }
    let id = params["incident"].as_str().and_then(|s| Uuid::parse_str(s).ok()).ok_or_else(|| bad_request("invalid incident"))?.to_string();
    let reason = params["reason"].as_str().map(|r| r.chars().take(1000).collect::<String>());
    let automatic = params
        .get("automatic")
        .map(|v| v.as_bool().ok_or_else(|| bad_request("automatic must be a boolean")))
        .transpose()?
        .unwrap_or(false);
    let (status, first, parent_pending) = {
        let mut book = st.hub.recovery.lock().unwrap();
        let owner = (session.id.clone(), worker, epoch);
        let key = (session.id.clone(), worker, epoch, id.clone());
        let now = Instant::now();
        let same_owner = |s: &&RecoveryStatus| s.worker == worker && s.epoch == epoch;
        if let Some(reason) = reason {
            if book.cleared.get(&key).is_some_and(|at| now.duration_since(*at) < RECOVERY_HISTORY_TTL)
                || book.highest.get(&owner).is_some_and(|(highest, at)| *highest > id && now.duration_since(*at) < RECOVERY_HISTORY_TTL)
                || book.live.get(&session.id).is_some_and(|s| s.epoch > epoch)
            {
                return Ok(Value::Null);
            }
            let current = book.live.get(&session.id).filter(same_owner);
            if current.is_some_and(|s| s.status.incident > id) {
                return Ok(Value::Null);
            }
            let first = current.is_none_or(|s| s.status.incident != id);
            let parent_reported = !first && current.is_some_and(|s| s.parent_reported);
            let status = api::SessionRecovery { incident: id.clone(), reason, automatic };
            let since = current.filter(|_| !first).map_or_else(c6_core::now_ms, |s| s.since);
            if current.is_none_or(|s| s.status != status || s.heard.elapsed() >= RECOVERY_STATUS_LEASE) {
                st.hub.publish(&session.id, api::StreamMsg::Recovery { status: Some(status.clone()) });
                recovery_attention_changed(st);
            }
            if first {
                book.live.retain(|key, s| key == &session.id || now.duration_since(s.heard) < RECOVERY_HISTORY_TTL);
                book.highest.retain(|_, (_, at)| now.duration_since(*at) < RECOVERY_HISTORY_TTL);
            }
            book.highest.insert(owner, (id.clone(), now));
            book.live.insert(
                session.id.clone(),
                RecoveryStatus { status: status.clone(), worker, epoch, heard: now, since, expiry_announced: false, parent_reported },
            );
            (status, first, !parent_reported)
        } else {
            // A timed-out report can arrive after its clear, even if the
            // head has not seen this incident. Never clear a different one.
            book.cleared.retain(|_, at| now.duration_since(*at) < RECOVERY_HISTORY_TTL);
            book.cleared.insert(key, now);
            // Clearing the accepted high-water incident must not make an
            // older timeout visible again. An unseen clear sets no watermark.
            if let Some((_, at)) = book.highest.get_mut(&owner).filter(|(highest, _)| *highest == id) {
                *at = now;
            }
            if book.live.get(&session.id).filter(same_owner).is_some_and(|s| s.status.incident == id) {
                book.live.remove(&session.id);
                st.hub.publish(&session.id, api::StreamMsg::Recovery { status: None });
                recovery_attention_changed(st);
            }
            return Ok(Value::Null);
        }
    };
    if first {
        let prompt = if status.automatic { "session.recovery_waiting_notification" } else { "session.recovery_notification" };
        let message = crate::prompts::get(st, prompt, &session.realm).await.replace("{{reason}}", &status.reason);
        st.notifier.send(crate::notify::Note {
            event: "failed",
            title: format!("Session recovery {}: {}", if status.automatic { "waiting" } else { "stuck" }, session.title),
            message,
            priority: if status.automatic { "normal" } else { "high" },
            session_id: Some(session.id.clone()),
            labels: session.all_labels(),
            ..Default::default()
        });
    }
    if parent_pending {
        if let Some(parent) = session.parent_id.as_deref().filter(|_| session.parent_call_id.is_some()) {
            crate::remote::recovery_notice(st, session, parent, &status).await?;
        }
        if let Some(s) = st
            .hub
            .recovery
            .lock()
            .unwrap()
            .live
            .get_mut(&session.id)
            .filter(|s| s.status.incident == id && s.worker == worker && s.epoch == epoch)
        {
            s.parent_reported = true;
        }
    }
    Ok(Value::Null)
}

/// Stops a session's background task (one of Claude Code's too: its
/// process is asked to). `false`: its worker is not connected.
pub async fn stop_task(st: &HeadState, session_id: &str, task_id: &str) -> anyhow::Result<bool> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let cmd = SessionCommand {
        command_id: Uuid::now_v7().to_string(),
        session_id: session_id.to_owned(),
        kind: Some(session_command::Kind::StopTask(c6_proto::StopTask { task_id: task_id.to_owned() })),
        ownership_epoch: 0,
    };
    send_control(st, &session, cmd).await
}

pub async fn publish_queue(st: &HeadState, session_id: &str) {
    match st.store.queued_inputs(session_id).await {
        Ok(rows) => st.hub.publish(session_id, api::StreamMsg::Queue { queued: rows.iter().map(convert::queued).collect() }),
        Err(e) => warn!("loading queue: {e:#}"),
    }
}

/// Stores a batch from a worker and returns the cumulative ack, if any.
pub async fn ingest(st: &HeadState, worker_id: WorkerId, batch: SessionEventBatch) -> anyhow::Result<Option<u64>> {
    ingest_batch(st, worker_id, batch, IngestSource::Worker).await
}

/// Stores events generated in-process by Ask or a watcher. Their provider
/// attribution comes from the head's own model client, not a worker grant.
pub(crate) async fn ingest_from_head(st: &HeadState, session_id: &str, events: Vec<SessionEvent>) -> anyhow::Result<Option<u64>> {
    let head = st.assistant.head_id().ok_or_else(|| anyhow::anyhow!("the head is starting"))?;
    let batch = SessionEventBatch { session_id: session_id.to_owned(), events, ownership_epoch: 0 };
    ingest_batch(st, head, batch, IngestSource::Head).await
}

async fn ingest_batch(
    st: &HeadState,
    worker_id: WorkerId,
    mut batch: SessionEventBatch,
    source: IngestSource,
) -> anyhow::Result<Option<u64>> {
    // At most one lookup per batch, and none for batches without command input.
    let command_ids: Vec<&str> = batch
        .events
        .iter()
        .filter_map(|ev| match &ev.kind {
            Some(session_event::Kind::User(u)) if !u.command_id.is_empty() => Some(u.command_id.as_str()),
            _ => None,
        })
        .collect();
    let origins = st.store.input_origins(&batch.session_id, &command_ids).await?;
    // A new event from an older worker can lack provenance. Record that as
    // unknown, not as legacy/human input. Only incoming events are marked:
    // store.ingest ignores replayed sequences without rewriting saved history.
    for ev in &mut batch.events {
        if let Some(session_event::Kind::User(u)) = &mut ev.kind {
            u.origin_recorded = true;
            // Old workers can omit human provenance. Recover it from the
            // saved command without erasing an explicitly attributed durable
            // event (imports/recovery can have no command row). Task-card
            // provenance remains exclusively head-authored.
            let origin = origins.get(&u.command_id).copied().unwrap_or_default();
            u.human_origin |= origin.human;
            u.task_card_origin = origin.task_card;
        }
    }
    let Some(ing) = st.store.ingest_batch(worker_id, &batch.session_id, batch.ownership_epoch, &batch.events, source).await? else {
        debug!(session = %batch.session_id, worker = %worker_id, "events for unknown session ignored");
        return Ok(None);
    };
    for ev in &ing.events {
        if let Some(event) = convert::event(ev) {
            st.hub.publish(&batch.session_id, api::StreamMsg::Event { event });
        }
    }
    if ing.incognito {
        crate::remote::private_events(st, &batch.session_id, &ing.events);
        crate::decisions::on_events(st, &batch.session_id, &ing.events).await;
        crate::usage::incognito_events(st, &batch.session_id, &ing.events).await;
        if !ing.events.is_empty() {
            st.registry.bump();
        }
        return Ok(Some(ing.last_seq));
    }
    if ing.pending_notices_changed {
        // A stream subscriber reads the committed snapshot, not a buffered
        // payload that might predate its initial history replay.
        st.hub.publish(&batch.session_id, api::StreamMsg::Notices { notices: Vec::new() });
    }
    if !ing.done_commands.is_empty() || !ing.delivered_commands.is_empty() {
        publish_queue(st, &batch.session_id).await;
    }
    let subagent = !ing.events.is_empty()
        && sqlx::query_scalar::<_, bool>("SELECT parent_call_id IS NOT NULL FROM sessions WHERE id = ?")
            .bind(&batch.session_id)
            .fetch_optional(&st.store.pool)
            .await
            .ok()
            .flatten()
            .unwrap_or(false);
    if !ing.events.is_empty() {
        if ing.events.iter().any(|event| !c6_proto::is_keep_warm_event(event)) {
            crate::liveness::progress(st, &batch.session_id).await;
        }
        for event in &ing.events {
            if let Some(session_event::Kind::SubagentReported(r)) = &event.kind
                && r.status == "waiting"
                && r.command_id.starts_with(crate::remote::LOCAL_WAIT_PREFIX)
            {
                // This wait is new work for the child, even if its mailbox
                // never acknowledged it. Don't reuse an earlier stop report.
                crate::liveness::progress(st, &r.child_session_id).await;
            }
        }
        // The child transcript already gets its stream events. Only a
        // change to its projected activity should invalidate the fleet list.
        if !subagent || subagent_list_change(&ing.events) {
            st.registry.bump();
        }
    }
    // Turns and notice queue updates can both change what needs a look.
    use session_event::Kind;
    if ing.events.iter().any(|e| match &e.kind {
        Some(Kind::NoticeQueued(n)) => !crate::store::is_subagent_progress(n),
        Some(Kind::TurnEnded(_) | Kind::TurnStarted(_) | Kind::User(_) | Kind::Rewound(_)) => true,
        _ => false,
    }) {
        st.attention.changed();
    }
    notify_events(st, &batch.session_id, &ing.events).await;
    crate::watchers::on_events(st, &batch.session_id, subagent, &ing.events).await;
    crate::memex::on_events(st, &batch.session_id, &ing.events).await;
    crate::decisions::on_events(st, &batch.session_id, &ing.events).await;
    crate::idle::on_activity(st, &batch.session_id, &ing.events).await;
    crate::goals::on_events(st, &batch.session_id, &ing.events).await;
    crate::naming::on_events(st, &batch.session_id, &ing.events).await;
    crate::starts::on_events(st, &batch.session_id, &ing.events).await;
    // How a run's session went: its first turn's end.
    for ev in &ing.events {
        if matches!(ev.kind, Some(c6_proto::session_event::Kind::TurnStarted(_))) {
            crate::project_contract::observe(st, &batch.session_id).await?;
        }
        if let Some(c6_proto::session_event::Kind::TurnEnded(t)) = &ev.kind {
            let outcome = match c6_proto::TurnEndReason::try_from(t.reason) {
                Ok(c6_proto::TurnEndReason::Completed) => "ok",
                Ok(c6_proto::TurnEndReason::Error) => "failed",
                _ => "stopped",
            };
            crate::remote::turn_ended(st, &batch.session_id, ev.seq, t.reason).await;
            crate::quotas::turn_ended(st, &batch.session_id, ev.seq).await;
            crate::triggers::session_ended(st, &batch.session_id, outcome).await;
            match outcome {
                "ok" => crate::triggers::on_session(st, &batch.session_id, "finished", "").await,
                "failed" => crate::triggers::on_session(st, &batch.session_id, "failed", "").await,
                _ => {}
            }
        }
    }
    if ing.events.iter().any(|e| matches!(&e.kind, Some(Kind::BackgroundTask(t)) if t.state != "started")) {
        crate::remote::background_ended(st, &batch.session_id).await;
    } else if ing
        .events
        .iter()
        .any(|e| matches!(&e.kind, Some(Kind::NoticeQueued(n)) if crate::remote::is_completion_notice(&n.command_id)))
    {
        crate::remote::revisit_pending_turn(st, &batch.session_id).await;
    }
    if ing.events.iter().any(|e| matches!(e.kind, Some(c6_proto::session_event::Kind::Usage(_)))) {
        crate::usage::after_calls(st, &batch.session_id).await;
    }
    let ended: Vec<u64> =
        ing.events.iter().filter(|e| matches!(e.kind, Some(c6_proto::session_event::Kind::TurnEnded(_)))).map(|e| e.seq).collect();
    if st.otlp.is_some() && !ended.is_empty() {
        export_turns(st, worker_id, &batch.session_id, ended).await;
    }
    if let Err(error) = crate::lines::sync(st, &batch.session_id, c6_core::now_ms()).await {
        tracing::warn!(session = %batch.session_id, %error, "line ledger reconciliation failed");
    }
    Ok(Some(ing.last_seq))
}

fn subagent_list_change(events: &[SessionEvent]) -> bool {
    use session_event::Kind;
    events
        .iter()
        .any(|event| matches!(event.kind, Some(Kind::TurnStarted(_) | Kind::TurnEnded(_) | Kind::Rewound(_) | Kind::BackgroundTask(_))))
}

/// Queues notifications for new events: approvals, notices, outputs, and
/// turns that finished or failed (in your sessions, not subagents').
async fn notify_events(st: &HeadState, session_id: &str, events: &[SessionEvent]) {
    use c6_proto::session_event::Kind;
    use c6_proto::{ContentBlock, TurnEndReason, content_block};
    let interesting = events.iter().any(|e| {
        matches!(&e.kind, Some(Kind::Approval(a)) if a.state == "requested")
            || matches!(e.kind, Some(Kind::Notice(_) | Kind::Output(_) | Kind::TurnEnded(_)))
    });
    if !interesting {
        return;
    }
    let Ok(Some(session)) = st.store.session(session_id).await else { return };
    let labels = session.all_labels();
    let base = crate::notify::Note { session_id: Some(session_id.to_owned()), labels, priority: "normal", ..Default::default() };
    let title = |what: &str| format!("{what}: {}", session.title);
    let text_of = |blocks: &[ContentBlock]| -> String {
        blocks.iter().filter_map(|b| if let Some(content_block::Block::Text(t)) = &b.block { Some(t.as_str()) } else { None }).collect()
    };
    for ev in events {
        let note = match &ev.kind {
            Some(Kind::Approval(a)) if a.state == "requested" => crate::notify::Note {
                event: "approval",
                title: title("Approval needed"),
                message: format!(
                    "{}{}: {}",
                    if a.message.is_empty() { String::new() } else { format!("{}\n", a.message) },
                    a.tool,
                    a.input.chars().take(600).collect::<String>()
                ),
                priority: "high",
                call_id: Some(a.call_id.clone()),
                ..base.clone()
            },
            Some(Kind::Notice(n)) if n.quiet => continue,
            Some(Kind::Notice(n)) => crate::notify::Note {
                event: "notice",
                title: n.title.clone(),
                message: n.message.clone(),
                priority: match n.priority.as_str() {
                    "low" => "low",
                    "high" => "high",
                    _ => "normal",
                },
                ..base.clone()
            },
            Some(Kind::Output(o)) => crate::notify::Note {
                event: "output",
                title: title("Published"),
                message: if o.title.is_empty() { o.name.clone() } else { format!("{} ({})", o.title, o.name) },
                ..base.clone()
            },
            Some(Kind::TurnEnded(t)) if session.parent_call_id.is_none() => {
                // What the turn ended with: its error, or the last reply.
                let turn = st.store.turn_events(session_id, ev.seq).await.unwrap_or_default();
                let before = turn.as_slice();
                match TurnEndReason::try_from(t.reason) {
                    Ok(TurnEndReason::Error) => crate::notify::Note {
                        event: "failed",
                        title: title("Failed"),
                        message: before
                            .iter()
                            .rev()
                            .find_map(|e| if let Some(Kind::Error(x)) = &e.kind { Some(x.message.clone()) } else { None })
                            .unwrap_or_default(),
                        priority: "high",
                        ..base.clone()
                    },
                    Ok(TurnEndReason::Completed) => {
                        let reply = before
                            .iter()
                            .rev()
                            .find_map(|e| match &e.kind {
                                Some(Kind::Assistant(m)) => Some(text_of(&m.blocks)).filter(|t| !t.trim().is_empty()),
                                _ => None,
                            })
                            .unwrap_or_default();
                        let mut message: String = reply.trim().chars().take(500).collect();
                        if reply.trim().chars().count() > 500 {
                            message.push('…');
                        }
                        // What you meant to ask it once done (docs/capture.md §4).
                        match crate::followups::list(st, session_id).await.map(|f| f.len()).unwrap_or(0) {
                            0 => {}
                            1 => message.push_str("\n\n1 follow-up of yours is waiting to be sent."),
                            n => message.push_str(&format!("\n\n{n} follow-ups of yours are waiting to be sent.")),
                        }
                        crate::notify::Note { event: "finished", title: title("Done"), message, ..base.clone() }
                    }
                    _ => continue,
                }
            }
            _ => continue,
        };
        st.notifier.send(note);
    }
}

async fn export_turns(st: &HeadState, worker_id: WorkerId, session_id: &str, ended: Vec<u64>) {
    let Some(otlp) = &st.otlp else { return };
    let (Ok(Some(session)), worker) = (st.store.session(session_id).await, st.store.worker(worker_id).await) else { return };
    let provider = match st.store.effective_connection(&session.connection_id).await {
        Ok(Some(c)) => match c.kind.as_str() {
            "anthropic" | "claude_code" => "anthropic",
            "openai" | "chatgpt" | "openai_compat" => "openai",
            other => other,
        }
        .to_owned(),
        _ => "unknown".to_owned(),
    };
    let worker_name = worker.ok().flatten().map(|w| w.name).unwrap_or_default();
    for seq in ended {
        match st.store.turn_events(session_id, seq).await {
            Ok(events) => {
                if let Some(req) = crate::telemetry::turn_spans(&session, &provider, &worker_name, &events) {
                    otlp.export(req).await;
                }
            }
            Err(e) => warn!("loading turn for telemetry: {e:#}"),
        }
    }
}

pub async fn on_ephemeral(st: &HeadState, worker_id: WorkerId, ev: EphemeralEvent) {
    let Ok(epoch) = i64::try_from(ev.ownership_epoch) else { return };
    if !st.store.session_routable(&ev.session_id, worker_id, epoch).await.unwrap_or(false) {
        return;
    }
    let incognito = st.store.is_incognito(&ev.session_id);
    if !incognito {
        crate::liveness::progress(st, &ev.session_id).await;
    }
    match &ev.kind {
        // Claude Code's report of its subscription's limits.
        Some(c6_proto::ephemeral_event::Kind::RateLimit(r)) if !incognito => {
            crate::quotas::from_claude_code(st, &ev.session_id, &r.json).await
        }
        Some(kind) => {
            if let Some(msg) = convert::ephemeral(kind) {
                st.hub.publish(&ev.session_id, msg);
            }
        }
        None => {}
    }
}

pub async fn on_rejected(st: &HeadState, worker_id: WorkerId, r: CommandRejected) -> anyhow::Result<()> {
    let Ok(epoch) = i64::try_from(r.ownership_epoch) else { return Ok(()) };
    if !st.store.session_routable(&r.session_id, worker_id, epoch).await? {
        return Ok(());
    }
    if st.store.is_incognito(&r.session_id) {
        if crate::remote::private_rejected(st, &r.session_id, &r.command_id) || r.reason.contains("unknown session") {
            erase_incognito(st, &r.session_id).await?;
        }
        return Ok(());
    }
    // The worker lost (or trimmed) this session: send it the log, then the
    // input again. At most once a minute per session, so a worker that
    // cannot restore does not loop.
    if r.reason.contains("unknown session") && st.hub.may_restore(&r.session_id) {
        match restore(st, worker_id, epoch, &r.session_id, &r.command_id).await {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(e) => warn!(session = %r.session_id, "restoring session: {e:#}"),
        }
    }
    if let Some(session_id) = st.store.reject_command_at_epoch(worker_id, &r.command_id, Some(&r.session_id), epoch, &r.reason).await? {
        warn!(session = %session_id, reason = %r.reason, "worker rejected command");
        crate::remote::rejected(st, &session_id, &r.command_id, &r.reason).await;
        publish_queue(st, &session_id).await;
        st.registry.bump();
        if st.store.session(&session_id).await?.is_some_and(|s| s.status == "failed") {
            st.attention.changed();
            crate::triggers::session_ended(st, &session_id, "failed").await;
        }
    }
    Ok(())
}

pub(crate) fn worker_supports_topology(st: &HeadState, worker: WorkerId) -> bool {
    st.registry.get(worker).is_some_and(|live| live.capabilities.iter().any(|c| c == c6_proto::TOPOLOGY_CAPABILITY))
}

fn started_role(events: &[SessionEvent]) -> Option<&str> {
    match events.first().and_then(|e| e.kind.as_ref()) {
        Some(session_event::Kind::Started(started)) => Some(&started.topology_role),
        _ => None,
    }
}

fn journal_topology(spec: &CreateSession) -> anyhow::Result<api::topology::Topology> {
    Ok(serde_json::from_str(spec.topology_json.as_deref().unwrap_or_default())?)
}

/// A local role inherits its topology owner's pin unless it has an explicit
/// choice of its own. An empty value is an explicit follow-latest override.
async fn pinned_topology(st: &HeadState, session: &SessionRow, owner: &str) -> anyhow::Result<Option<api::topology::Topology>> {
    let mut row = session.clone();
    let mut seen = std::collections::HashSet::new();
    loop {
        anyhow::ensure!(seen.insert(row.id.clone()), "cycle in session topology ancestry");
        let pin: Option<String> = sqlx::query_scalar("SELECT topology_json FROM session_topology_pins WHERE session_id=?")
            .bind(&row.id)
            .fetch_optional(&st.store.pool)
            .await?;
        if let Some(pin) = pin {
            return if pin.is_empty() { Ok(None) } else { Ok(Some(serde_json::from_str(&pin)?)) };
        }
        if row.id == owner {
            return Ok(None);
        }
        let Some(parent) = row.parent_id.as_deref() else { return Ok(None) };
        row = st.store.session(parent).await?.ok_or_else(|| not_found("no topology parent"))?;
    }
}

pub async fn topology_pin(st: &HeadState, session_id: &str) -> anyhow::Result<bool> {
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let Some((owner, _)) = original_topology(st, &row).await? else { return Ok(false) };
    Ok(pinned_topology(st, &row, &owner).await?.is_some())
}

/// Freeze the acknowledged assignment, never a newer catalog revision that
/// has merely been offered to a busy worker. The worker's monotonic revision
/// guard also prevents an in-flight acknowledgement from being rolled back.
pub async fn set_topology_pin(st: &HeadState, session_id: &str, pinned: bool) -> anyhow::Result<bool> {
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    if original_topology(st, &row).await?.is_none() {
        return Err(bad_request("this session has no topology"));
    }
    let json = if pinned {
        let events = st.store.events_after(session_id, 0, i64::MAX).await?;
        let mut applied = CreateSession::default();
        restore_topology(st, &row, &events, &mut applied).await?;
        applied.topology_json.ok_or_else(|| bad_request("no acknowledged topology"))?
    } else {
        String::new()
    };
    sqlx::query("INSERT INTO session_topology_pins(session_id,topology_json) VALUES (?,?) ON CONFLICT(session_id) DO UPDATE SET topology_json=excluded.topology_json")
        .bind(session_id)
        .bind(json)
        .execute(&st.store.pool)
        .await?;
    refresh_specs(st, None).await?;
    st.registry.bump();
    Ok(pinned)
}

/// The journal's topology still determines membership if a role was removed
/// and we leave the worker's last applied role unchanged.
async fn refresh_topology(st: &HeadState, row: &SessionRow, spec: &mut CreateSession) -> anyhow::Result<Option<String>> {
    let Some((owner, original)) = original_topology(st, row).await? else { return Ok(None) };
    let original = journal_topology(&original)?;
    let topology = match pinned_topology(st, row, &owner).await? {
        Some(topology) if topology.id == original.id => topology,
        _ => crate::topologies::get(st, &row.realm, &original.id).await?,
    };
    let (role, prompt) = if owner == row.id {
        // A removed lead retains its last applied policy, not unrestricted access.
        if original.role("lead").is_some() && topology.role("lead").is_none() {
            return Ok(Some(original.id));
        }
        (topology.role("lead"), crate::topologies::render_lead(st, &row.realm, &topology).await)
    } else {
        let events = st.store.events_after(&row.id, 0, 1).await?;
        let Some(name) = started_role(&events) else { return Ok(Some(original.id)) };
        if name.is_empty() {
            (None, crate::topologies::render_lead(st, &row.realm, &topology).await)
        } else {
            let Some(role) = topology.role(name) else { return Ok(Some(original.id)) };
            let prompt = crate::topologies::render_role(st, &row.realm, role).await;
            (Some(role), format!("{prompt}\n\n# Topology playbook\n\n{}", topology.playbook))
        }
    };
    spec.topology_json = Some(serde_json::to_string(&topology)?);
    spec.topology_role_json = role.map(serde_json::to_string).transpose()?;
    spec.topology_prompt = Some(prompt);
    Ok(Some(original.id))
}

pub(crate) async fn session_memory_topology(st: &HeadState, row: &SessionRow) -> anyhow::Result<Option<String>> {
    Ok(original_topology(st, row).await?.map(|(_, spec)| journal_topology(&spec)).transpose()?.map(|topology| topology.id))
}

/// Local Tasks were created by the worker. Walk only local delegations to
/// the head-created spec that owns their frozen topology, not a live project
/// default, a side chat's parent, or a remote template's caller.
async fn original_topology(st: &HeadState, session: &SessionRow) -> anyhow::Result<Option<(String, CreateSession)>> {
    let mut row = session.clone();
    let mut seen = std::collections::HashSet::new();
    loop {
        anyhow::ensure!(seen.insert(row.id.clone()), "cycle in session topology ancestry");
        if let Some(spec) = st.store.created_spec(&row.id).await? {
            return Ok(spec.topology_json.is_some().then_some((row.id, spec)));
        }
        let Some(parent) = row.parent_id.as_ref().filter(|_| row.parent_call_id.is_some() && row.remote_template.is_empty()) else {
            return Ok(None);
        };
        let Some(parent) = st.store.session(parent).await? else { return Ok(None) };
        // A legacy cross-realm link is an inheritance boundary, not a
        // reason to break refreshes for otherwise plain sessions. Never
        // read the other realm's topology; an applied role stays in the
        // worker's snapshot and session_requires_topology checks its marker.
        if parent.realm != session.realm {
            return Ok(None);
        }
        row = parent;
    }
}

pub(crate) async fn topology_for_role_models(st: &HeadState, row: &SessionRow) -> anyhow::Result<Option<api::topology::Topology>> {
    let Some((owner, spec)) = original_topology(st, row).await? else { return Ok(None) };
    let original: api::topology::Topology = serde_json::from_str(spec.topology_json.as_deref().unwrap_or_default())?;
    let latest = match pinned_topology(st, row, &owner).await? {
        Some(topology) if topology.id == original.id => topology,
        _ => match crate::topologies::get(st, &row.realm, &original.id).await {
            Ok(latest) => latest,
            Err(error) if matches!(error.downcast_ref::<crate::UserError>(), Some(crate::UserError::NotFound(_))) => {
                return Ok(Some(original));
            }
            Err(error) => return Err(error),
        },
    };
    // Fall back to the saved definition when refresh would remove this
    // session's own role rather than publish the newer topology to it.
    let assigned = if owner == row.id {
        original.role("lead").map(|role| role.name.clone())
    } else {
        started_role(&st.store.events_after(&row.id, 0, 1).await?).map(str::to_owned)
    };
    if assigned.as_deref().is_some_and(|name| !name.is_empty() && latest.role(name).is_none()) {
        return Ok(Some(original));
    }
    Ok(Some(latest))
}

pub(crate) async fn topology_roles(st: &HeadState, row: &SessionRow) -> anyhow::Result<Vec<String>> {
    Ok(topology_for_role_models(st, row)
        .await?
        .into_iter()
        .flat_map(|topology| topology.roles)
        .filter_map(|role| (role.name != "lead").then_some(role.name))
        .collect())
}

pub(crate) async fn session_requires_topology(st: &HeadState, id: &str) -> anyhow::Result<bool> {
    let Some(session) = st.store.session(id).await? else { return Ok(false) };
    if session.incognito {
        // No durable spec to consult. Until a Started event proves this is
        // a plain session, refuse standalone tools that would bypass a role.
        return Ok(started_role(&st.store.incognito.events(id, 0, usize::MAX).unwrap_or_default()).is_none_or(|role| !role.is_empty()));
    }
    if original_topology(st, &session).await?.is_some() {
        return Ok(true);
    }
    // A role marker without its original spec is not permission to send a
    // plain session to an older worker.
    let events = st.store.events_after(id, 0, 1).await?;
    Ok(started_role(&events).is_some_and(|name| !name.is_empty()))
}

async fn restore_topology(st: &HeadState, session: &SessionRow, events: &[SessionEvent], spec: &mut CreateSession) -> anyhow::Result<()> {
    let name = started_role(events);
    // Only a worker-journaled refresh is proof that a revision took effect.
    // Never substitute an edit merely because the head sent it or saved it.
    if let Some(assignment) = events.iter().rev().find_map(|event| match event.kind.as_ref() {
        Some(session_event::Kind::SpecRefreshed(refresh)) => refresh.spec.as_ref()?.topology_assignment(),
        _ => None,
    }) {
        spec.set_topology_assignment(assignment);
        return Ok(());
    }
    if let Some(session_event::Kind::Started(started)) = events.first().and_then(|event| event.kind.as_ref())
        && let Some(assignment) = &started.topology_assignment
    {
        spec.set_topology_assignment(assignment.clone());
        return Ok(());
    }
    let Some((owner, initial)) = original_topology(st, session).await? else {
        anyhow::ensure!(name.is_none_or(str::is_empty), "cannot restore topology role without its original topology snapshot");
        return Ok(());
    };
    spec.topology_json = initial.topology_json;
    if owner == session.id {
        spec.topology_role_json = initial.topology_role_json;
        spec.topology_prompt = initial.topology_prompt;
        return Ok(());
    }
    let name = name.ok_or_else(|| anyhow::anyhow!("cannot restore a topology Task without its original Started event"))?;
    if name.is_empty() {
        // A role-less Task can only have come from an unassigned parent.
        let parent = session.parent_id.as_deref().expect("original topology found through a parent");
        let parent_events = st.store.events_after(parent, 0, 1).await?;
        anyhow::ensure!(
            started_role(&parent_events) == Some("") && (parent != owner || initial.topology_role_json.is_none()),
            "cannot restore a Task with a missing inherited topology role"
        );
        return Ok(());
    }
    let topology: api::topology::Topology = serde_json::from_str(spec.topology_json.as_deref().unwrap_or_default())?;
    let role =
        topology.role(name).ok_or_else(|| anyhow::anyhow!("cannot restore role {name:?}: absent from original topology snapshot"))?;
    spec.topology_role_json = Some(serde_json::to_string(role)?);
    spec.topology_prompt = Some(crate::topologies::render_role(st, &session.realm, role).await);
    Ok(())
}

/// Queues a `Restore` and a fresh copy of the rejected input, in that order.
async fn restore(st: &HeadState, worker_id: WorkerId, epoch: i64, session_id: &str, command_id: &str) -> anyhow::Result<bool> {
    let Some(session) = st.store.session(session_id).await? else { return Ok(false) };
    if session.status == "failed" || session.observed || session.worker_id != worker_id.to_string() || session.ownership_epoch != epoch {
        return Ok(false);
    }
    let Some((text, _created_at, data)) = st.store.pending_input(command_id).await? else { return Ok(false) };
    // The same input (model switch, attachments and all), under a new id.
    let input = match c6_proto::decode_stored_command(&data).ok().and_then(|c| c.kind) {
        Some(session_command::Kind::Input(i)) => i,
        _ => UserInput { text: text.clone(), ..Default::default() },
    };
    let events = st.store.events_after(session_id, 0, i64::MAX).await?;
    if events.is_empty() {
        return Ok(false);
    }
    // An imported session has no connection until its first message here
    // picks one (docs/imports.md).
    let mut session = session;
    if session.connection_id.is_empty() {
        let Some(m) = &input.model else { return Ok(false) };
        session.connection_id = m.connection_id.clone();
        session.model = m.model.clone();
    }
    let seed = match (&session.parent_id, session.fork_seq) {
        (Some(p), Some(f)) => match st.store.session(p).await? {
            Some(parent) => fork_seed(st, &parent, f as u64).await?,
            None => return Ok(false),
        },
        _ => Vec::new(),
    };
    let mut spec = session_spec(st, &session, seed, None).await?;
    restore_topology(st, &session, &events, &mut spec).await?;
    anyhow::ensure!(
        spec.topology_json.is_none() || worker_supports_topology(st, worker_id),
        "cannot restore a topology session to a worker without topology support"
    );
    // A remote subagent is a session of its own; it keeps its depth.
    if !session.remote_template.is_empty() {
        spec.depth = match events.first().and_then(|e| e.kind.as_ref()) {
            Some(session_event::Kind::Started(s)) => s.depth.max(1),
            _ => 1,
        };
    } else if let (Some(parent), Some(call)) = (&session.parent_id, &session.parent_call_id) {
        // A subagent's spec says whose it is; its tools and prompt come
        // from its log.
        let depth = match events.first().and_then(|e| e.kind.as_ref()) {
            Some(session_event::Kind::Started(s)) => s.depth.max(1),
            _ => 1,
        };
        spec.delegation = Some(c6_proto::Delegation {
            parent_session_id: parent.clone(),
            parent_call_id: call.clone(),
            root_session_id: session.root_id.clone().unwrap_or_else(|| parent.clone()),
            agent_json: String::new(),
            depth,
            observed: session.observed,
        });
    }
    let restore_id = Uuid::now_v7().to_string();
    let cmd = SessionCommand {
        command_id: restore_id.clone(),
        session_id: session_id.to_owned(),
        kind: Some(session_command::Kind::Restore(c6_proto::Restore { spec: Some(spec), events })),
        ownership_epoch: 0,
    };
    let input_id = Uuid::now_v7().to_string();
    let data = input_command(&input_id, session_id, input);
    let replaced = st
        .store
        .replace_with_restore(
            command_id,
            &NewCommand { id: &restore_id, session_id, worker_id, data: cmd.encode_to_vec(), text: None },
            &NewCommand { id: &input_id, session_id, worker_id, data, text: Some(&text) },
            epoch,
        )
        .await?;
    if !replaced {
        return Ok(false);
    }
    // A parent's call waiting on that input waits on its copy.
    st.store.rename_delegation(command_id, &input_id).await?;
    warn!(session = %session_id, "worker no longer had this session; restoring it from the head's log");
    publish_queue(st, session_id).await;
    st.registry.deliver(worker_id);
    Ok(true)
}

/// A secret's value for one of a worker's sessions, as a credential:
/// `name@session`, from the session's realm (else root's). A secret scoped
/// to `worker:` labels is only given to those workers.
async fn secret_credential(
    st: &HeadState,
    worker_id: WorkerId,
    worker_name: &str,
    name: &str,
    asking: &str,
    grant: CredentialGrant,
) -> CredentialGrant {
    // Workers before sessions said who asks used a bare name, for home's.
    let Some((name, session_id)) = name.split_once('@') else {
        return refused(grant, worker_name, asking, "a secret is asked for as name@session: update this worker");
    };
    if !asking.is_empty() && asking != session_id {
        return refused(grant, worker_name, asking, "a session asks only for its own secrets");
    }
    let realm = match live_session(st, worker_id, session_id).await {
        Ok(s) => s.realm,
        Err(why) => return refused(grant, worker_name, session_id, why),
    };
    let (blob, applies_to) = match st.store.secret(&realm, name).await {
        Ok(Some((blob, applies_to, _))) => (blob, applies_to),
        Ok(None) => return refused(grant, worker_name, session_id, format!("no secret named {name} in realm {realm} (or root)")),
        Err(e) => {
            warn!("loading secret: {e:#}");
            return refused(grant, worker_name, session_id, "internal error");
        }
    };
    let worker_scopes: Vec<&String> = applies_to.iter().filter(|l| l.starts_with("worker:")).collect();
    if !worker_scopes.is_empty() && !worker_scopes.iter().any(|l| l.as_str() == format!("worker:{worker_name}")) {
        return refused(grant, worker_name, session_id, format!("secret {name} is not for this worker"));
    }
    let mut grant = grant;
    match st.secrets.decrypt(&blob) {
        Ok(v) => {
            info!(worker = %worker_name, session = %session_id, secret = %name, "secret given");
            grant.kind = "secret".into();
            grant.bearer = v;
            // Short-lived on the worker, so changes reach running sessions.
            grant.expires_at_ms = now_ms() + 5 * 60 * 1000;
        }
        Err(e) => {
            warn!(secret = %name, "decrypting: {e:#}");
            grant.error = "secret unavailable".into();
        }
    }
    grant
}

/// A refused credential, logged with who asked for what.
fn refused(mut grant: CredentialGrant, worker_name: &str, session_id: &str, why: impl Into<String>) -> CredentialGrant {
    grant.error = why.into();
    warn!(worker = %worker_name, session = %session_id, connection = %grant.connection_id, "credentials refused: {}", grant.error);
    grant
}

/// One of a worker's sessions that can still run. Err: why not.
async fn live_session(st: &HeadState, worker_id: WorkerId, session_id: &str) -> Result<SessionRow, String> {
    match st.store.session(session_id).await {
        Ok(Some(s)) if s.worker_id == worker_id.to_string() && s.status != "failed" => Ok(s),
        Ok(_) => Err("no such session on this worker".into()),
        Err(e) => {
            warn!("loading session: {e:#}");
            Err("internal error".into())
        }
    }
}

/// The connections a session's tree uses: each session's (its subagents
/// run on its connection), and those of model switches not yet reported
/// (the worker asks for the new connection before the head sees the switch),
/// held ones too.
async fn connections_used(st: &HeadState, root: &str) -> anyhow::Result<std::collections::HashSet<String>> {
    let mut used: std::collections::HashSet<String> =
        sqlx::query_scalar("SELECT connection_id FROM sessions WHERE id = ?1 OR root_id = ?1")
            .bind(root)
            .fetch_all(&st.store.pool)
            .await?
            .into_iter()
            .collect();
    let pending: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT data FROM commands WHERE state IN ('pending', 'held') AND session_id IN (SELECT id FROM sessions WHERE id = ?1 OR root_id = ?1)",
    )
    .bind(root)
    .fetch_all(&st.store.pool)
    .await?;
    for data in pending {
        if let Ok(SessionCommand { kind: Some(session_command::Kind::Input(UserInput { model: Some(m), .. })), .. }) =
            c6_proto::decode_stored_command(&data)
        {
            used.insert(m.connection_id);
        }
    }
    Ok(used)
}

/// Whether a worker's session may use a connection: the session is live
/// and on that worker, its tree uses the connection or its subagents may
/// run on it (they pick theirs on the worker: `subagent_connections`), and
/// the connection is available to its realm. Err: why not.
async fn may_use(st: &HeadState, worker_id: WorkerId, session_id: &str, conn: &crate::store::ConnectionRow) -> Result<String, String> {
    let s = live_session(st, worker_id, session_id).await?;
    may_use_connection(st, &s, conn).await
}

/// Shared by credential requests and the session's cache-lifetime query. The
/// caller has already checked worker ownership; do not resolve a pinned target
/// back through its alias, whose next regular call may use a different account.
pub(crate) async fn may_use_connection(st: &HeadState, s: &SessionRow, conn: &crate::store::ConnectionRow) -> Result<String, String> {
    if s.status == "failed" {
        return Err("no live session".into());
    }
    let root = s.root_id.as_deref().unwrap_or(&s.id);
    let used = if s.incognito {
        st.store
            .incognito
            .rows()
            .into_iter()
            .filter(|row| row.id == root || row.root_id.as_deref() == Some(root))
            .map(|row| row.connection_id)
            .collect()
    } else {
        connections_used(st, root).await.map_err(|e| {
            warn!(session = %s.id, "connections of session: {e:#}");
            "internal error".to_owned()
        })?
    };
    if !crate::realms::available(&conn.realms, &s.realm) {
        return Err(format!("the connection {} is not available to realm {}", conn.name, s.realm));
    }
    if !used.contains(&conn.id) {
        let granted = crate::aliases::prior_target_allowed(&st.store, s, conn).await.map_err(|e| {
            warn!(session = %s.id, "previous alias target permission: {e:#}");
            "internal error".to_owned()
        })?;
        if !granted && subagent_connections(std::slice::from_ref(conn), &s.realm, !s.ssh_target.is_empty()).is_empty() {
            return Err(format!("session {} does not use the connection {}, and its subagents may not run on it", s.id, conn.name));
        }
    }
    Ok(root.to_owned())
}

/// For a worker that doesn't say which session asks (older than the head):
/// one of its sessions that may use the connection. Deprecated, and only
/// for a worker that serves every realm: one kept to some (an agent VM) is
/// as new as this and says.
async fn some_session_may_use(st: &HeadState, worker_id: WorkerId, conn: &crate::store::ConnectionRow) -> Result<String, String> {
    let realms = st.store.worker(worker_id).await.map_err(|e| format!("{e:#}"))?.map(|w| w.realms).unwrap_or_default();
    if !serde_json::from_str::<Vec<String>>(&realms).unwrap_or_default().is_empty() {
        return Err("a worker kept to some realms says which session asks: update it".into());
    }
    let roots: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT COALESCE(root_id, id) FROM sessions WHERE worker_id = ?1 AND status != 'failed' \
         AND (connection_id = ?2 OR id IN (SELECT session_id FROM commands WHERE worker_id = ?1 AND state IN ('pending', 'held')))",
    )
    .bind(worker_id.to_string())
    .bind(&conn.id)
    .fetch_all(&st.store.pool)
    .await
    .map_err(|e| format!("{e:#}"))?;
    for root in roots {
        if let Ok(root) = may_use(st, worker_id, &root, conn).await {
            return Ok(root);
        }
    }
    Err(format!("no session on this worker may use the connection {}", conn.name))
}

pub async fn credential(st: &HeadState, worker_id: WorkerId, req: CredentialRequest) -> CredentialGrant {
    let worker_name = st.store.worker(worker_id).await.ok().flatten().map(|w| w.name).unwrap_or_default();
    credential_for(st, Some(worker_id), &worker_name, req).await
}

/// Credentials for a node (`worker_id`: a fabric node; none: the head's
/// own knowledge store and assistant, docs/knowledge.md). A worker gets only
/// a connection some realm it serves may use, and only what the session it
/// asks for uses or its subagents may run on, as the session's realm allows.
pub async fn credential_for(st: &HeadState, worker_id: Option<WorkerId>, worker_name: &str, req: CredentialRequest) -> CredentialGrant {
    credential_in(st, worker_id, worker_name, None, req).await
}

pub(crate) async fn head_credential(st: &HeadState, realm: &str, connection_id: &str) -> CredentialGrant {
    let req = CredentialRequest { connection_id: connection_id.to_owned(), ..Default::default() };
    credential_in(st, None, "head", Some(realm), req).await
}

pub(crate) async fn head_claude_credential(st: &HeadState, realm: &str, connection_id: &str) -> CredentialGrant {
    let req = CredentialRequest { connection_id: connection_id.to_owned(), claude_cli: true, ..Default::default() };
    credential_in(st, None, "head", Some(realm), req).await
}

async fn credential_in(
    st: &HeadState,
    worker_id: Option<WorkerId>,
    worker_name: &str,
    realm: Option<&str>,
    req: CredentialRequest,
) -> CredentialGrant {
    let mut grant = CredentialGrant { request_id: req.request_id, connection_id: req.connection_id.clone(), ..Default::default() };
    if let Some(name) = req.connection_id.strip_prefix("secret:") {
        if req.claude_cli {
            return refused(grant, worker_name, &req.session_id, "not a Claude Code connection");
        }
        let Some(worker_id) = worker_id else {
            grant.error = "secrets are for workers' sessions".into();
            return grant;
        };
        return secret_credential(st, worker_id, worker_name, name, &req.session_id, grant).await;
    }
    let resolved = match st.store.resolve_connection(&req.connection_id).await {
        Ok(Some(c)) => c,
        Ok(None) => return refused(grant, worker_name, &req.session_id, "no such connection"),
        Err(e) => {
            warn!("loading connection: {e:#}");
            grant.error = "internal error".into();
            return grant;
        }
    };
    let conn = resolved.row;
    if req.claude_cli && conn.kind != "claude_code" {
        return refused(grant, worker_name, &req.session_id, "not a Claude Code connection");
    }
    let provider_id = resolved.resolved_connection_id.as_deref().unwrap_or(&conn.id);
    if worker_id.is_some() && resolved.resolved_connection_id.is_some() && !req.supports_alias {
        return refused(grant, worker_name, &req.session_id, "update this worker to use connection aliases");
    }
    if let Some(realm) = realm
        && !crate::realms::available(&conn.realms, realm)
    {
        return refused(grant, worker_name, &req.session_id, format!("the connection {} is not available to realm {realm}", conn.name));
    }
    // A pool's calls are spread in the head (pools.rs): it has no credentials.
    if conn.kind == crate::pools::KIND {
        return refused(grant, worker_name, &req.session_id, format!("{} is a pool, which only what runs in the head uses", conn.name));
    }
    if req.claude_cli && worker_id.is_some() && req.session_id.is_empty() {
        return refused(grant, worker_name, &req.session_id, "a Claude CLI credential requires a session");
    }
    let authorized = if let Some(w) = worker_id {
        let asked = if req.session_id.is_empty() {
            warn!(worker = %worker_name, connection = %conn.id, "this worker doesn't say which session asks for credentials: update it");
            some_session_may_use(st, w, &conn).await
        } else {
            may_use(st, w, &req.session_id, &conn).await
        };
        let root = match asked {
            Ok(root) => root,
            Err(why) => return refused(grant, worker_name, &req.session_id, why),
        };
        if !worker_may_use(st, w, &conn.realms).await {
            let why = format!("the connection {} is not available to any realm this worker serves", conn.name);
            return refused(grant, worker_name, &req.session_id, why);
        }
        Some((w, root))
    } else {
        None
    };
    if let Some(id) = resolved.resolved_connection_id.as_deref() {
        grant.is_alias = true;
        grant.resolved_connection_id = id.into();
        grant.resolved_connection_name = resolved.resolved_connection_name.unwrap_or_default();
        grant.alias_connection_name = conn.name.clone();
    }
    grant.context_window = conn.context_window.unwrap_or_default() as u64;
    grant.kind = conn.kind.clone();
    grant.base_url = conn.base_url.clone();
    if conn.kind == "chatgpt" {
        match chatgpt_tokens_now(st, provider_id, req.refresh).await {
            Ok(t) => {
                grant.bearer = t.access_token;
                grant.expires_at_ms = t.expires_at_ms;
                if !t.workspace.is_empty() {
                    grant.headers.insert("chatgpt-account-id".into(), t.workspace);
                }
            }
            Err(e) => {
                warn!(connection = %provider_id, "ChatGPT credentials: {e:#}");
                grant.error = format!("ChatGPT sign-in needs attention: {e}");
            }
        }
    } else if conn.kind == "claude_code" {
        if req.claude_cli {
            let Ok(ciphertext) = st.store.claude_code_oauth_token(&conn.id).await else {
                return refused(grant, worker_name, &req.session_id, "Claude Code credential unavailable");
            };
            let Ok(token) = ciphertext.as_deref().map(|k| st.secrets.decrypt(k)).transpose() else {
                return refused(grant, worker_name, &req.session_id, "Claude Code credential unavailable");
            };
            grant.claude_oauth_token = token.unwrap_or_default();
            grant.claude_credential_revision = claude_credential_revision(ciphertext.as_deref());
        }
    } else {
        match conn.api_key.as_deref().map(|k| st.secrets.decrypt(k)).transpose() {
            Ok(k) => grant.bearer = k.unwrap_or_default(),
            Err(e) => {
                warn!(connection = %conn.id, "decrypting API key: {e:#}");
                grant.error = "credential unavailable".into();
            }
        }
    }
    if let Some((worker, root)) = authorized
        && grant.error.is_empty()
    {
        if grant.is_alias
            && let Err(e) = crate::aliases::record_grant(&st.store, worker, &root, &grant).await
        {
            warn!(worker = %worker_name, %root, connection = %conn.id, "recording alias credential grant: {e:#}");
            let denied = CredentialGrant { request_id: req.request_id, connection_id: req.connection_id, ..Default::default() };
            return refused(denied, worker_name, &req.session_id, "credential unavailable");
        }
        info!(worker = %worker_name, session = %req.session_id, root = %root, request_id = req.request_id, connection = %conn.id, "credentials given");
    }
    grant
}

pub(crate) fn claude_credential_revision(ciphertext: Option<&[u8]>) -> String {
    use sha2::Digest as _;
    // Use randomized ciphertext rather than a digest of the secret. No key
    // material crosses the wire in auth reports, and replacing a credential
    // invalidates reports from any processes still on the previous grant.
    hex::encode(sha2::Sha256::digest(ciphertext.unwrap_or_default()))
}

pub(crate) async fn on_claude_auth(st: &HeadState, worker_id: WorkerId, report: c6_proto::ClaudeAuthReport) {
    if report.credential_revision.len() != 64 || report.session_id.len() > 256 || report.connection_id.len() > 256 {
        return;
    }
    let Ok(s) = live_session(st, worker_id, &report.session_id).await else { return };
    let Ok(Some(conn)) = st.store.connection(&report.connection_id).await else { return };
    if conn.kind != "claude_code" || may_use_connection(st, &s, &conn).await.is_err() {
        return;
    }
    let Ok(Some(worker)) = st.store.worker(worker_id).await else { return };
    if worker.revoked_at.is_some() || !worker_may_use(st, worker_id, &conn.realms).await {
        return;
    }
    let Ok(ciphertext) = st.store.claude_code_oauth_token(&conn.id).await else { return };
    if report.credential_revision != claude_credential_revision(ciphertext.as_deref()) {
        return;
    }
    // This value is an OS identity, not CLI text. Do not relay arbitrary
    // diagnostics from a worker into an operator-facing notification.
    let user = report.os_user.as_str();
    let user = if !user.is_empty()
        && user.len() <= 64
        && !user.starts_with("sk-ant-")
        && user.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'@'))
    {
        user
    } else {
        "the worker service user"
    };
    use crate::claude_auth::Outcome;
    let outcome = if report.success { Outcome::Accepted } else { Outcome::Rejected };
    crate::claude_auth::record(st, &conn.id, &report.credential_revision, outcome, &s.realm, &worker.name, user).await;
}

/// Whether a worker serves a realm a connection kept to `connection_realms`
/// (JSON; empty: every realm) is available to.
async fn worker_may_use(st: &HeadState, worker_id: WorkerId, connection_realms: &str) -> bool {
    let kept: Vec<String> = serde_json::from_str(connection_realms).unwrap_or_default();
    if kept.is_empty() {
        return true;
    }
    match st.store.worker(worker_id).await {
        Ok(Some(w)) => {
            let serves: Vec<String> = serde_json::from_str(&w.realms).unwrap_or_default();
            serves.is_empty() || serves.iter().any(|r| kept.contains(r))
        }
        // The head's own nodes and unknown ones: as before.
        _ => true,
    }
}

/// Current ChatGPT tokens for a connection, refreshed here (never on
/// workers) when close to expiry.
pub async fn chatgpt_tokens(st: &HeadState, connection_id: &str) -> anyhow::Result<crate::oauth::ChatGptTokens> {
    chatgpt_tokens_now(st, connection_id, false).await
}

/// When ChatGPT refused a token before its time (`refused`), it is
/// refreshed anyway, at most once a minute per connection (the workers
/// that all got the same refusal share the one refresh).
async fn chatgpt_tokens_now(st: &HeadState, connection_id: &str, refused: bool) -> anyhow::Result<crate::oauth::ChatGptTokens> {
    static FORCED: std::sync::LazyLock<std::sync::Mutex<HashMap<String, i64>>> = std::sync::LazyLock::new(Default::default);
    let lock = st.oauth.lock_for(connection_id);
    let _guard = lock.lock().await;
    // Read under the lock so a refresh that just finished is seen.
    let row = st.store.connection(connection_id).await?.ok_or_else(|| not_found("no such connection"))?;
    let blob = row.api_key.ok_or_else(|| bad_request("connection has no stored sign-in"))?;
    let tokens: crate::oauth::ChatGptTokens = serde_json::from_str(&st.secrets.decrypt(&blob)?)?;
    let force = refused && {
        let mut f = FORCED.lock().unwrap();
        let now = now_ms();
        let recent = f.get(connection_id).is_some_and(|t| now - t < 60_000);
        if !recent {
            f.insert(connection_id.to_owned(), now);
        }
        !recent
    };
    if !force && !crate::oauth::OAuth::needs_refresh(&tokens) {
        return Ok(tokens);
    }
    if force {
        info!(connection = %connection_id, "ChatGPT refused its token early; refreshing it");
    }
    let refreshed = st.oauth.refresh(&st.http, tokens).await?;
    st.store.set_connection_secret(connection_id, &st.secrets.encrypt(&serde_json::to_string(&refreshed)?)?).await?;
    Ok(refreshed)
}

#[cfg(test)]
mod input_compatibility_tests {
    use super::*;
    use crate::store::tests::legacy_input_command;

    #[test]
    fn full_placement_target_round_trips_for_exact_consent() {
        let value = json!({"kind": "target", "expected_place_seq": 27,
            "worker": "destination", "cwd": "/srv/workspaces/widget", "clone": false,
            "worktree": {"branch": "fix/dialog"}, "copy_scratch": false});
        let request: PlacementRequest = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(request).unwrap(), value);
        let mut unknown = value;
        unknown["ignored_destination"] = json!("must not be dropped from consent");
        assert!(serde_json::from_value::<PlacementRequest>(unknown).is_err());
    }

    fn upload(name: &str, mime: &str, bytes: &[u8]) -> api::AttachmentUpload {
        use base64::Engine;
        api::AttachmentUpload { name: name.into(), mime: mime.into(), data: base64::engine::general_purpose::STANDARD.encode(bytes) }
    }

    #[test]
    fn uploaded_attachments_preserve_name_mime_and_bytes() {
        for (name, mime, bytes) in [
            ("Résumé.pdf", "application/pdf", b"%PDF-1.7\n\xff".as_slice()),
            ("report.docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", b"PK\x03\x04\x00\xff"),
            ("frames.heic", "image/heic", b"\x00\xff"),
            ("source.rs", "Text/X-Rust; charset=UTF-8", b"fn main() {}"),
            ("unknown", "application/octet-stream", b"\xff\x00"),
            ("no-declared-type", "", b"\x00\xff"),
        ] {
            let files = attachments(&[upload(name, mime, bytes)]).unwrap();
            assert_eq!(files, vec![c6_proto::Attachment { name: name.into(), mime: mime.into(), data: bytes.to_vec() }]);
        }
    }

    #[test]
    fn uploaded_attachments_bound_count_and_metadata() {
        let empty = upload("empty.bin", "application/octet-stream", b"");
        assert_eq!(attachments(&vec![empty.clone(); 64]).unwrap().len(), 64);
        assert!(attachments(&vec![empty; 65]).unwrap_err().to_string().contains("64 attachments"));
        assert!(attachments(&[upload(&"n".repeat(1025), "text/plain", b"")]).is_err());
        assert!(attachments(&[upload("name", &"m".repeat(257), b"")]).is_err());
        assert!(attachments(&[upload(&"n".repeat(1024), &"m".repeat(256), b"")]).is_ok());
    }

    #[test]
    fn uploaded_attachments_require_base64_and_enforce_decoded_byte_limits() {
        let malformed = api::AttachmentUpload { name: "malformed.bin".into(), mime: "application/octet-stream".into(), data: "%%%".into() };
        assert!(attachments(&[malformed]).unwrap_err().to_string().contains("not valid base64"));

        let bytes = vec![0xff; MAX_ATTACHMENT + 1];
        let exact = upload("exact.bin", "application/octet-stream", &bytes[..MAX_ATTACHMENT]);
        assert_eq!(attachments(&[exact.clone(), exact.clone()]).unwrap().iter().map(|a| a.data.len()).sum::<usize>(), MAX_ATTACHMENTS);
        let one_byte = upload("one.bin", "application/octet-stream", &bytes[..1]);
        assert!(attachments(&[exact.clone(), exact, one_byte]).unwrap_err().to_string().contains("attachments total more than 20 MB"));
        let oversize = upload("big.bin", "application/octet-stream", &bytes);
        assert!(attachments(&[oversize]).unwrap_err().to_string().contains("big.bin is larger than 10 MB"));
    }

    // A real old fork input decoder: a string at 16 must fail, rather than
    // merely being absent from a new-schema round trip's assertions.
    #[derive(Clone, PartialEq, prost::Message)]
    struct ForkInput {
        #[prost(bool, tag = "16")]
        human_origin: bool,
    }

    async fn assign_worker(st: &HeadState, worker: WorkerId) {
        sqlx::query("UPDATE sessions SET worker_id = ? WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
    }

    #[test]
    fn runtime_settings_consume_only_matching_reserved_scopes() {
        let notes = json!([
            {"id":"project", "scope":"project:p"},
            {"id":"other", "scope":"project:other"},
            {"id":"topology", "scope":"topology:t"},
            {"id":"label", "scope":"repo:notes"},
            {"id":"global", "scope":""}
        ]);
        let entries = json!([
            {"name":"both", "applies_to":["project:p", "repo:notes", "topology:t", "model:m"], "extra":42},
            {"name":"one mismatch", "applies_to":["project:p", "topology:other"]},
            {"name":"ordinary", "applies_to":["folder:~/work"]},
            {"name":"global"}
        ]);
        let original = CreateSession {
            memories_json: notes.to_string(),
            skills_json: entries.to_string(),
            hooks_json: entries.to_string(),
            policies_json: entries.to_string(),
            ..Default::default()
        };
        let mut matching = original.clone();
        materialize_runtime_settings(&mut matching, Some("p"), Some("t"));
        let actual: Value = serde_json::from_str(&matching.memories_json).unwrap();
        assert_eq!(
            actual,
            json!([
                {"id":"project", "scope":""},
                {"id":"topology", "scope":""},
                notes[3].clone(),
                notes[4].clone()
            ])
        );
        for list in [&matching.skills_json, &matching.hooks_json, &matching.policies_json] {
            let actual: Value = serde_json::from_str(list).unwrap();
            let verified = api::labels::VERIFIED_SCOPE_SELECTOR;
            assert_eq!(
                actual,
                json!([
                    {"name":"both", "applies_to":[verified, "repo:notes", verified, "model:m"], "extra":42},
                    entries[2].clone(),
                    entries[3].clone()
                ])
            );
        }
        let mut unrelated = original.clone();
        unrelated.labels = vec!["project:p".into(), "topology:t".into()];
        materialize_runtime_settings(&mut unrelated, None, None);
        let actual: Value = serde_json::from_str(&unrelated.memories_json).unwrap();
        assert_eq!(actual, json!([notes[3].clone(), notes[4].clone()]));
        let actual: Value = serde_json::from_str(&unrelated.skills_json).unwrap();
        assert_eq!(actual, json!([entries[2].clone(), entries[3].clone()]));
    }

    #[test]
    fn materialized_project_skill_wins_over_generic_in_either_order() {
        let generic = json!({"name":"review", "body":"generic", "applies_to":[]});
        let scoped = json!({"name":"review", "body":"scoped", "applies_to":["project:p"]});
        for entries in [[generic.clone(), scoped.clone()], [scoped.clone(), generic.clone()]] {
            for (project, expected_count, expected_body) in [("p", 2, "scoped"), ("other", 1, "generic")] {
                let mut spec = CreateSession { skills_json: json!(entries).to_string(), ..Default::default() };
                materialize_runtime_settings(&mut spec, Some(project), None);
                let skills: Vec<api::SkillDef> = serde_json::from_str(&spec.skills_json).unwrap();
                assert_eq!(skills.len(), expected_count);
                let best = api::labels::best(&skills, |skill| &skill.applies_to, &[]).unwrap();
                assert_eq!(best.body, expected_body);
            }
        }
    }

    #[tokio::test]
    async fn disk_recovery_settings_preserve_legacy_defaults_and_explicit_disabled_warnings() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let session = st.store.session("session").await.unwrap().unwrap();
        st.store.set_setting(SUBAGENT_LIMITS, "{}").await.unwrap();
        let spec = session_spec(st, &session, Vec::new(), None).await.unwrap();
        assert_eq!(spec.disk_recovery_initial_seconds, 5);
        assert_eq!(spec.disk_recovery_max_seconds, 300);
        assert_eq!(spec.disk_warning_percent, Some(10));
        assert_eq!(spec.disk_warning_bytes, Some(20 * 1024 * 1024 * 1024));
        st.store.set_setting(SUBAGENT_LIMITS, r#"{"disk_warning_percent":0,"disk_warning_bytes":0}"#).await.unwrap();
        let spec = session_spec(st, &session, Vec::new(), None).await.unwrap();
        assert_eq!(spec.disk_warning_percent, Some(0));
        assert_eq!(spec.disk_warning_bytes, Some(0));
    }

    #[tokio::test]
    async fn session_spec_includes_effective_keep_warm_settings() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let session = st.store.session("session").await.unwrap().unwrap();
        st.store.set_setting(SUBAGENT_LIMITS, "{}").await.unwrap();
        let spec = session_spec(st, &session, Vec::new(), None).await.unwrap();
        let policy: api::KeepWarmSettings = serde_json::from_str(spec.keep_warm_json.as_deref().unwrap()).unwrap();
        assert_eq!(policy, api::KeepWarmSettings::default());
        st.store.set_setting(SUBAGENT_LIMITS, r#"{"keep_warm":{"enabled":false,"disabled_connections":["local"]}}"#).await.unwrap();
        let spec = session_spec(st, &session, Vec::new(), None).await.unwrap();
        let policy: api::KeepWarmSettings = serde_json::from_str(spec.keep_warm_json.as_deref().unwrap()).unwrap();
        assert!(!policy.enabled);
        assert_eq!(policy.disabled_connections, ["local"]);
    }

    #[tokio::test]
    async fn claude_token_grants_are_scoped_to_the_cli_session_and_realm() {
        const OAUTH: &str = "sk-ant-oat01-EXAMPLE";
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "fixture-worker",
                    hostname: "localhost",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "claude-cli-credential-fixture",
                },
                "unused",
                now_ms(),
            )
            .await
            .unwrap();
        assign_worker(st, worker).await;
        let row = st.store.session("session").await.unwrap().unwrap();
        let realms = serde_json::to_string(&[row.realm.as_str()]).unwrap();
        sqlx::query("UPDATE connections SET realms=? WHERE id=?")
            .bind(&realms)
            .bind(&row.connection_id)
            .execute(&st.store.pool)
            .await
            .unwrap();
        let ciphertext = st.secrets.encrypt(OAUTH).unwrap();
        sqlx::query("INSERT INTO claude_code_oauth_tokens (connection_id, ciphertext) VALUES (?, ?)")
            .bind(&row.connection_id)
            .bind(&ciphertext)
            .execute(&st.store.pool)
            .await
            .unwrap();
        let req = CredentialRequest {
            connection_id: row.connection_id.clone(),
            session_id: row.id.clone(),
            claude_cli: true,
            ..Default::default()
        };
        let grant = credential(st, worker, req.clone()).await;
        assert!(grant.error.is_empty());
        assert!(grant.claude_oauth_token == OAUTH);
        assert!(grant.bearer.is_empty());
        assert!(!grant.claude_credential_revision.is_empty());
        let generic = credential(st, worker, CredentialRequest { claude_cli: false, ..req.clone() }).await;
        assert!(generic.error.is_empty());
        assert!(generic.claude_oauth_token.is_empty() && generic.bearer.is_empty());
        let missing_session = credential(st, worker, CredentialRequest { session_id: String::new(), ..req.clone() }).await;
        assert!(!missing_session.error.is_empty() && missing_session.claude_oauth_token.is_empty());
        let wrong_worker = credential(st, WorkerId::new(), req.clone()).await;
        assert!(!wrong_worker.error.is_empty() && wrong_worker.claude_oauth_token.is_empty());
        let head_grant = head_claude_credential(st, &row.realm, &row.connection_id).await;
        assert!(head_grant.claude_oauth_token == OAUTH);
        assert!(head_credential(st, &row.realm, &row.connection_id).await.claude_oauth_token.is_empty());
        let other_realm = head_claude_credential(st, "test-forbidden-realm", &row.connection_id).await;
        assert!(!other_realm.error.is_empty() && other_realm.claude_oauth_token.is_empty());
        let mut private = row.clone();
        private.id = "private-example".into();
        private.incognito = true;
        st.store.incognito.insert(private.clone());
        let private_grant = credential(st, worker, CredentialRequest { session_id: private.id, ..req.clone() }).await;
        assert!(private_grant.error.is_empty() && private_grant.claude_oauth_token == OAUTH);
        sqlx::query("DELETE FROM claude_code_oauth_tokens WHERE connection_id=?")
            .bind(&row.connection_id)
            .execute(&st.store.pool)
            .await
            .unwrap();
        let cleared = credential(st, worker, req).await;
        assert!(cleared.error.is_empty() && cleared.claude_oauth_token.is_empty());
        assert_ne!(cleared.claude_credential_revision, grant.claude_credential_revision);
        let report = c6_proto::ClaudeAuthReport {
            session_id: row.id,
            connection_id: row.connection_id.clone(),
            os_user: "fixture-user".into(),
            credential_revision: cleared.claude_credential_revision,
            success: false,
        };
        on_claude_auth(st, WorkerId::new(), report.clone()).await;
        on_claude_auth(st, worker, c6_proto::ClaudeAuthReport { credential_revision: grant.claude_credential_revision, ..report.clone() })
            .await;
        assert!(!crate::claude_auth::status(st, &row.connection_id).await.unwrap());
        on_claude_auth(st, worker, report.clone()).await;
        assert!(crate::claude_auth::status(st, &row.connection_id).await.unwrap());
        let status: Vec<(String, String)> = sqlx::query_as("SELECT worker, os_user FROM claude_code_auth_failures WHERE connection_id = ?")
            .bind(&row.connection_id)
            .fetch_all(&st.store.pool)
            .await
            .unwrap();
        assert_eq!(status.len(), 1);
        assert_eq!((&*status[0].0, &*status[0].1), ("fixture-worker", "fixture-user"));
        on_claude_auth(st, worker, c6_proto::ClaudeAuthReport { success: true, ..report }).await;
        assert!(!crate::claude_auth::status(st, &row.connection_id).await.unwrap());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn subagent_form_catalog_matches_task_delivery_and_preserves_display_names() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let mut row = st.store.session("session").await.unwrap().unwrap();
        let worker = WorkerId::new();
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "sample-worker",
                    hostname: "localhost",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "subagent-catalog-test",
                },
                "unused",
                now_ms(),
            )
            .await
            .unwrap();
        row.worker_id = worker.to_string();
        sqlx::query("UPDATE connections SET name='Sample API label' WHERE id='api'").execute(&st.store.pool).await.unwrap();
        for (id, name, kind, realms) in [
            ("native", "Sample native label", "claude_code", "[]"),
            ("private", "Other realm label", "openai_compat", r#"["other"]"#),
            ("pool", "Sample pool label", crate::pools::KIND, "[]"),
        ] {
            sqlx::query("INSERT INTO connections (id,name,kind,base_url,realms,created_at) VALUES (?,?,?,'',?,0)")
                .bind(id)
                .bind(name)
                .bind(kind)
                .bind(realms)
                .execute(&st.store.pool)
                .await
                .unwrap();
        }
        for capabilities in [vec![], vec![CLAUDE_CODE_SUBAGENTS.into()]] {
            let (tx, _rx) = crate::registry::HeadTx::new();
            let _live = st.registry.attach(worker, now_ms(), tx, capabilities.clone(), "worker").await;
            for ssh in [false, true] {
                row.ssh_target = if ssh { "sample-host".into() } else { String::new() };
                let form = worker_subagent_connections(st, worker, &row.realm, ssh).await.unwrap();
                let spec = session_spec(st, &row, Vec::new(), None).await.unwrap();
                let mut command = SessionCommand { kind: Some(session_command::Kind::Create(spec)), ..Default::default() };
                prepare_worker_subagents(&capabilities, &mut command).unwrap();
                let Some(session_command::Kind::Create(spec)) = command.kind else { unreachable!() };
                let task = subagent_catalog(&spec.subagent_connections_json).unwrap().0;
                assert_eq!(form, task, "the form and Task must expose the same authorized connections");
                assert_eq!(form.iter().find(|c| c.id == "api").unwrap().name, "Sample API label");
                assert!(!form.iter().any(|c| matches!(c.id.as_str(), "private" | "pool")));
                let native = form.iter().find(|c| c.id == "native");
                assert_eq!(native.is_some(), !ssh && claude_code_subagents(&capabilities));
                if let Some(native) = native {
                    assert_eq!(native.name, "Sample native label");
                }
            }
        }
        sqlx::query("UPDATE workers SET realms='[\"other\"]' WHERE id=?").bind(&row.worker_id).execute(&st.store.pool).await.unwrap();
        assert!(worker_subagent_connections(st, worker, &row.realm, false).await.is_err());
        sqlx::query("UPDATE workers SET realms='[]',revoked_at=1 WHERE id=?").bind(&row.worker_id).execute(&st.store.pool).await.unwrap();
        assert!(worker_subagent_connections(st, worker, &row.realm, false).await.is_err());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn topology_start_snapshots_default_and_honors_explicit_selection_and_plain() {
        use api::topology::{Role, Topology};

        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        let caller = crate::realms::Caller { browser: true, authenticated_browser: true, ..crate::realms::Caller::in_realm(realm) };
        let worker = WorkerId::new();
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "widget-worker",
                    hostname: "localhost",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "topology-test",
                },
                "unused",
                now_ms(),
            )
            .await
            .unwrap();

        let mut edit: Topology = serde_json::from_value(json!({
            "id": "", "name": "Widget review", "kind": "review", "playbook": "Check all widget labels.",
            "roles": [{"name": "lead", "prompt": "Plan the checks.", "count": 1, "capabilities": {}},
                      {"name": "reviewer", "prompt": "Check the labels.", "count": 2, "capabilities": {"read_only": true}}]
        }))
        .unwrap();
        let first = crate::topologies::save(st, realm, None, &edit, &caller).await.unwrap();
        let req = |work: Option<&str>, topology: Option<&str>| {
            serde_json::from_value(json!({
                "worker_id": worker.0, "connection_id": "api", "model": "m", "realm": realm,
                "title": "Widget review", "work": work, "topology": topology
            }))
            .unwrap()
        };
        let project =
            crate::projects::create(st, &caller, &api::projects::ProjectNew { title: "Widget".into(), ..Default::default() }, "you")
                .await
                .unwrap();
        let work = format!("project:{}", project.id);
        let skills = json!([
            {"name":"widget-project", "body":"Project skill.", "applies_to":[work.clone()]},
            {"name":"widget-review", "body":"Topology skill.", "applies_to":[format!("topology:{}", first.id)]},
            {"name":"unrelated-project", "body":"Unrelated skill.", "applies_to":["project:other"]}
        ]);
        st.store.set_setting(SKILLS, &skills.to_string()).await.unwrap();
        let has_skill = |spec: &CreateSession, name: &str| {
            serde_json::from_str::<Vec<Value>>(&spec.skills_json).unwrap().iter().any(|skill| skill["name"] == name)
        };
        let plain_row = st.store.session("session").await.unwrap().unwrap();
        let spec = session_spec(st, &plain_row, Vec::new(), Some(&req(Some(&work), None))).await.unwrap();
        assert!(has_skill(&spec, "widget-project"), "project membership does not require a contract");
        assert!(!has_skill(&spec, "widget-review") && !has_skill(&spec, "unrelated-project"));
        let change = api::project_contract::ContractSet {
            expected_version: 0,
            contract: api::project_contract::ContractContent { default_topology: Some(first.id.clone()), ..Default::default() },
        };
        crate::project_contract::set(st, &project.id, &change, &caller).await.unwrap();
        let (tx, _old_rx) = crate::registry::HeadTx::new();
        let _old = st.registry.attach(worker, now_ms(), tx, Vec::new(), "worker").await;
        let error = create(st, req(Some(&work), None)).await.unwrap_err();
        assert!(error.to_string().contains("before starting a topology session"));
        let plain = create(st, req(Some(&work), Some(""))).await.unwrap();
        assert!(st.store.created_spec(&plain.id).await.unwrap().unwrap().topology_json.is_none());
        assert!(plain.topology_models.is_empty(), "legacy starts have no role overrides");
        let plain_row = st.store.session(&plain.id).await.unwrap().unwrap();
        assert!(topology_roles(st, &plain_row).await.unwrap().is_empty());
        let catalog = worker_subagent_connections(st, worker, realm, false).await.unwrap();
        assert_eq!(catalog.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(), ["api"]);

        let mut start: api::CreateSession = req(None, Some(&first.id));
        start.subagent_connection_id = Some("cc".into());
        start.subagent_model = Some("m".into());
        assert!(create(st, start.clone()).await.unwrap_err().to_string().contains(CLAUDE_CODE_SUBAGENTS));
        start.subagent_connection_id = Some("api".into());
        start.subagent_effort = Some("low".into());
        start.topology_models.insert("reviewer".into(), api::SubagentModelChoice { model: "role-model".into(), ..Default::default() });

        let (tx, _capable_rx) = crate::registry::HeadTx::new();
        let _capable = st.registry.attach(worker, now_ms(), tx, vec![c6_proto::TOPOLOGY_CAPABILITY.into()], "worker").await;
        assert!(create(st, start.clone()).await.unwrap_err().to_string().contains("before choosing topology role models"));
        let (tx, _models_rx) = crate::registry::HeadTx::new();
        let _models = st
            .registry
            .attach(
                worker,
                now_ms(),
                tx,
                vec![c6_proto::TOPOLOGY_CAPABILITY.into(), api::topology::ROLE_MODELS_CAPABILITY.into()],
                "worker",
            )
            .await;
        let with_models = create(st, start).await.unwrap();
        assert_eq!(with_models.subagent_effort, "low");
        assert_eq!(with_models.topology_models["reviewer"].model, "role-model");
        let initial = st.store.created_spec(&with_models.id).await.unwrap().unwrap();
        assert_eq!(subagent_catalog(&initial.subagent_connections_json).unwrap().1, with_models.topology_models);
        let update = api::SetSubagentModel { role: Some("reviewer".into()), model: "new-role-model".into(), ..Default::default() };
        let updated = set_subagent_model(st, &with_models.id, &update).await.unwrap();
        assert_eq!(updated.topology_models["reviewer"].model, "new-role-model");
        let old = st.store.created_spec(&with_models.id).await.unwrap().unwrap();
        assert_eq!(subagent_catalog(&old.subagent_connections_json).unwrap().1["reviewer"].model, "role-model");
        let bad_role = api::SetSubagentModel { role: Some("lead".into()), ..update };
        assert!(set_subagent_model(st, &with_models.id, &bad_role).await.unwrap_err().to_string().contains("not a Task role"));

        sqlx::query("INSERT INTO connections (id, name, kind, base_url, created_at) VALUES ('sub', 'sub', 'openai_compat', '', 0)")
            .execute(&st.store.pool)
            .await
            .unwrap();
        st.store
            .set_setting(
                ROUTES,
                &json!([{"name":"route", "enabled":true, "connection":"api", "model":"lead-model",
            "subagent_connection":"sub", "subagent_model":"route-model", "subagent_effort":"low"}])
                .to_string(),
            )
            .await
            .unwrap();
        let mut partial = req(None, Some(""));
        partial.model.clear();
        partial.subagent_effort = Some("high".into());
        let effort_only = create(st, partial.clone()).await.unwrap();
        assert_eq!(
            (effort_only.subagent_connection_id.as_str(), effort_only.subagent_model.as_str(), effort_only.subagent_effort.as_str()),
            ("sub", "route-model", "high")
        );
        partial.subagent_effort = None;
        partial.subagent_model = Some("form-model".into());
        let model_only = create(st, partial).await.unwrap();
        assert_eq!(
            (model_only.subagent_connection_id.as_str(), model_only.subagent_model.as_str(), model_only.subagent_effort.as_str()),
            ("sub", "form-model", "low")
        );

        let default = create(st, req(Some(&work), None)).await.unwrap();
        crate::projects::add_session(st, &project.id, &default.id, "you").await.unwrap();
        assert!(default.topology_models.is_empty());
        let default_row = st.store.session(&default.id).await.unwrap().unwrap();
        assert_eq!(topology_roles(st, &default_row).await.unwrap(), ["reviewer"]);
        let target = WorkerId::new();
        let (tx, _move_rx) = crate::registry::HeadTx::new();
        let _old_target = st.registry.attach(target, now_ms(), tx, vec![c6_proto::SESSION_MOVE_CAPABILITY.into()], "worker").await;
        let error = crate::session_moves::start(st, &default.id, worker, target, 1, json!({})).await.unwrap_err();
        assert!(error.to_string().contains("both workers must support topology sessions"));
        edit = first.clone();
        edit.playbook = "Edited playbook".into();
        edit.roles[1].prompt = "Edited reviewer prompt".into();
        edit.roles[1].capabilities.read_only = false;
        edit.roles[1].capabilities.may_build = true;
        let edited = crate::topologies::save(st, realm, Some(&first.id), &edit, &caller).await.unwrap();
        assert_eq!(edited.revision, first.revision + 1);
        let spec = st.store.created_spec(&default.id).await.unwrap().unwrap();
        assert!(has_skill(&spec, "widget-project") && has_skill(&spec, "widget-review"));
        assert!(!has_skill(&spec, "unrelated-project"));
        assert_eq!(serde_json::from_str::<Topology>(spec.topology_json.as_deref().unwrap()).unwrap(), first);
        assert_eq!(serde_json::from_str::<Role>(spec.topology_role_json.as_deref().unwrap()).unwrap().name, "lead");
        let prompt = spec.topology_prompt.unwrap();
        assert!(prompt.contains("Check all widget labels.") && prompt.contains("reviewer"));
        let projected: Value = serde_json::from_str(spec.project_contract_json.as_deref().unwrap()).unwrap();
        assert_eq!(projected["version"], 1);
        assert!(projected["content"].get("default_topology").is_none());
        edit.playbook = "A different playbook".into();
        let explicit = crate::topologies::save(st, realm, None, &edit, &caller).await.unwrap();
        let selected = create(st, req(Some(&work), Some(&explicit.id))).await.unwrap();
        let spec = st.store.created_spec(&selected.id).await.unwrap().unwrap();
        assert!(has_skill(&spec, "widget-project") && !has_skill(&spec, "widget-review"));
        assert_eq!(serde_json::from_str::<Topology>(spec.topology_json.as_deref().unwrap()).unwrap(), explicit);
        let change = api::project_contract::ContractSet {
            expected_version: 1,
            contract: api::project_contract::ContractContent { default_topology: Some(explicit.id.clone()), ..Default::default() },
        };
        crate::project_contract::set(st, &project.id, &change, &caller).await.unwrap();
        let row = st.store.session(&default.id).await.unwrap().unwrap();
        let refresh = refresh_spec(st, &row).await.unwrap().unwrap();
        let Some(session_command::Kind::RefreshSpec(refresh)) = refresh.kind else { panic!("expected refresh spec") };
        assert!(has_skill(&refresh, "widget-project"));
        assert!(has_skill(&refresh, "widget-review"), "refresh uses journaled topology, not the new project default");
        let mut refreshed = CreateSession::default();
        refresh_topology(st, &row, &mut refreshed).await.unwrap();
        assert_eq!(serde_json::from_str::<Topology>(refreshed.topology_json.as_deref().unwrap()).unwrap(), edited);
        assert!(refreshed.topology_prompt.as_deref().unwrap().contains("Edited playbook"));
        let mut child = row;
        child.id = "review-child".into();
        child.parent_id = Some(default.id.clone());
        child.root_id = Some(default.id.clone());
        child.parent_call_id = Some("task-call".into());
        st.store.create_session(&child, &[], false).await.unwrap();
        let mut events = [SessionEvent {
            seq: 1,
            ts_ms: 1,
            kind: Some(session_event::Kind::Started(c6_proto::SessionStarted { topology_role: "reviewer".into(), ..Default::default() })),
        }];
        let mut restored = CreateSession::default();
        restore_topology(st, &child, &events, &mut restored).await.unwrap();
        assert_eq!(serde_json::from_str::<Topology>(restored.topology_json.as_deref().unwrap()).unwrap(), first);
        let role: Role = serde_json::from_str(restored.topology_role_json.as_deref().unwrap()).unwrap();
        assert!(role.capabilities.read_only && !role.capabilities.may_build);
        assert!(restored.topology_prompt.unwrap().contains("Check the labels."));
        crate::store::tests::insert_events(&st.store, &child.id, &events).await;
        let mut refreshed_child = CreateSession::default();
        refresh_topology(st, &child, &mut refreshed_child).await.unwrap();
        assert_eq!(serde_json::from_str::<Topology>(refreshed_child.topology_json.as_deref().unwrap()).unwrap(), edited);
        let role: Role = serde_json::from_str(refreshed_child.topology_role_json.as_deref().unwrap()).unwrap();
        assert!(role.capabilities.may_build && !role.capabilities.read_only);
        let prompt = refreshed_child.topology_prompt.as_deref().unwrap();
        assert!(prompt.contains("Edited reviewer prompt") && prompt.contains("Edited playbook"));
        // Pin the acknowledged revision 1, not revision 2 which has only
        // been offered above. Local roles inherit it at their own boundary.
        assert!(!topology_pin(st, &default.id).await.unwrap());
        assert!(set_topology_pin(st, &default.id, true).await.unwrap());
        assert!(topology_pin(st, &child.id).await.unwrap());
        let mut pinned = CreateSession::default();
        refresh_topology(st, &st.store.session(&default.id).await.unwrap().unwrap(), &mut pinned).await.unwrap();
        assert_eq!(journal_topology(&pinned).unwrap(), first);
        let mut pinned_child = CreateSession::default();
        refresh_topology(st, &child, &mut pinned_child).await.unwrap();
        assert_eq!(journal_topology(&pinned_child).unwrap(), first);
        assert!(serde_json::from_str::<Role>(pinned_child.topology_role_json.as_deref().unwrap()).unwrap().capabilities.read_only);
        assert!(!set_topology_pin(st, &child.id, false).await.unwrap());
        refresh_topology(st, &child, &mut pinned_child).await.unwrap();
        assert_eq!(journal_topology(&pinned_child).unwrap(), edited);
        assert!(!set_topology_pin(st, &default.id, false).await.unwrap());
        refresh_topology(st, &st.store.session(&default.id).await.unwrap().unwrap(), &mut pinned).await.unwrap();
        assert_eq!(journal_topology(&pinned).unwrap(), edited);
        let mut newest = edited.clone();
        newest.playbook = "Saved but not applied".into();
        let newest = crate::topologies::save(st, realm, Some(&first.id), &newest, &caller).await.unwrap();
        assert!(newest.revision > edited.revision);
        let acknowledged = [
            events[0].clone(),
            SessionEvent {
                seq: 2,
                ts_ms: 2,
                kind: Some(session_event::Kind::SpecRefreshed(c6_proto::SpecRefreshed {
                    spec: Some(refreshed_child.derived()),
                    ..Default::default()
                })),
            },
        ];
        let mut restored = CreateSession::default();
        restore_topology(st, &child, &acknowledged, &mut restored).await.unwrap();
        assert_eq!(restored.topology_assignment(), refreshed_child.topology_assignment());
        crate::store::tests::insert_events(&st.store, &child.id, &acknowledged[1..]).await;
        assert!(set_topology_pin(st, &child.id, true).await.unwrap());
        let mut pinned_after_ack = CreateSession::default();
        refresh_topology(st, &child, &mut pinned_after_ack).await.unwrap();
        assert_eq!(journal_topology(&pinned_after_ack).unwrap(), edited, "pin freezes the acknowledgement, not the newer saved revision");
        assert!(!set_topology_pin(st, &child.id, false).await.unwrap());
        let mut removed = newest;
        removed.roles.retain(|role| role.name != "reviewer");
        crate::topologies::save(st, realm, Some(&first.id), &removed, &caller).await.unwrap();
        let mut refresh_after_removal = CreateSession::default();
        refresh_topology(st, &child, &mut refresh_after_removal).await.unwrap();
        assert!(refresh_after_removal.topology_json.is_none(), "a removed role must not receive a replacement policy");
        restored.apply_derived(&refresh_after_removal);
        assert_eq!(restored.topology_assignment(), refreshed_child.topology_assignment());
        assert!(session_requires_topology(st, &child.id).await.unwrap());
        assert!(restore_topology(st, &child, &[], &mut CreateSession::default()).await.is_err());
        if let Some(session_event::Kind::Started(started)) = &mut events[0].kind {
            started.topology_role.clear();
        }
        assert!(restore_topology(st, &child, &events, &mut CreateSession::default()).await.is_err());
    }

    #[tokio::test]
    async fn automatic_recovery_is_live_but_never_needs_user_action() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let owner = WorkerId::new();
        assign_worker(st, owner).await;
        let incident = Uuid::now_v7().to_string();
        let mut live = st.hub.subscribe("session");
        let mut report = json!({
            "session_id": "session", "ownership_epoch": 0, "incident": incident,
            "reason": "Waiting for disk space on /data: 0 free. Recovery continues automatically; no action needed.",
            "automatic": true,
        });
        for _ in 0..2 {
            crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.unwrap();
        }
        let api::StreamMsg::Recovery { status: Some(status) } = live.try_recv().unwrap() else { panic!("expected automatic status") };
        assert!(status.automatic);
        assert_eq!(recovery_status(st, "session").await, Some(status));
        assert!(live.try_recv().is_err(), "heartbeats do not duplicate the live status");
        assert!(recovery_attention(st, None).await.unwrap().is_empty());
        assert_eq!(crate::work::session_live(st, "home", "session").await.unwrap().state, "running");
        let session = st.store.session("session").await.unwrap().unwrap();
        let mut display = crate::convert::session(&session, None);
        crate::api::project_session_health(st, std::slice::from_mut(&mut display)).await.unwrap();
        assert!(!display.recovery_stuck && !display.needs_you());
        for action in ["retry", "restart"] {
            assert!(
                recovery_action(st, &session, api::SessionRecoveryRequest { incident: incident.clone(), action: action.into() })
                    .await
                    .is_err()
            );
        }
        report["automatic"] = json!("yes");
        assert!(crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.is_err());
        report["automatic"] = json!(true);
        report["reason"] = Value::Null;
        crate::fabric::handle(st, owner, "session.recovery_status", report).await.unwrap();
        assert!(recovery_status(st, "session").await.is_none());
        assert!(matches!(live.try_recv().unwrap(), api::StreamMsg::Recovery { status: None }));
    }

    #[tokio::test]
    async fn automatic_recovery_parent_notice_is_editable_waiting_not_failure_or_completion() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let owner = WorkerId::new();
        assign_worker(st, owner).await;
        let mut child = st.store.session("session").await.unwrap().unwrap();
        child.id = "disk-child".into();
        child.parent_id = Some("session".into());
        child.parent_call_id = Some("still-pending-call".into());
        st.store.create_session(&child, &[], false).await.unwrap();
        crate::prompts::set(st, "session.subagent_recovery_waiting", "Edited wait for {{child}}: {{reason}}").await.unwrap();
        let params = json!({
            "session_id": child.id, "ownership_epoch": 0, "incident": Uuid::now_v7().to_string(),
            "reason": "Recovery continues automatically; no action needed.", "automatic": true,
        });
        for _ in 0..2 {
            crate::fabric::handle(st, owner, "session.recovery_status", params.clone()).await.unwrap();
        }
        let pending = st.store.pending_commands(owner, 0).await.unwrap();
        assert_eq!(pending.len(), 1);
        let notice = SessionCommand::decode(pending[0].data.as_slice()).unwrap();
        let Some(session_command::Kind::DelegationEnded(ended)) = notice.kind else { panic!("expected a parent notice") };
        assert!(ended.call_id.is_empty(), "resource waits never settle the real call");
        assert_eq!(
            ended.reason,
            c6_proto::TurnEndReason::Completed as i32,
            "a neutral success envelope avoids failed-relaunch classification"
        );
        assert!(ended.wake);
        let task = ended.task_notice.unwrap();
        assert_eq!(task.kind, "recovery");
        assert_eq!(task.status, "waiting");
        assert_eq!(task.markdown, "Edited wait for disk-child: Recovery continues automatically; no action needed.");
        assert_eq!(ended.report, task.markdown);
        assert!(ended.said[0].contains("no subagent completion"));
        assert!(!task.markdown.contains("failed") && !task.markdown.contains("stopped") && !task.markdown.contains("Retry"));
    }

    #[tokio::test]
    async fn recovery_escalation_is_owner_fenced_and_queues_one_editable_parent_notice() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let owner = WorkerId::new();
        assign_worker(st, owner).await;
        let mut child = st.store.session("session").await.unwrap().unwrap();
        child.id = "child".into();
        child.parent_id = Some("session".into());
        child.parent_call_id = Some("parent-call".into());
        st.store.create_session(&child, &[], false).await.unwrap();
        crate::prompts::set(st, "session.subagent_recovery_stuck", "Edited warning for {{child}}: {{reason}}.").await.unwrap();
        crate::prompts::set(st, "session.recovery_notification", "Edited user warning: {{reason}}.").await.unwrap();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let hook = axum::Router::new().route(
            "/",
            axum::routing::post(move |axum::Json(value): axum::Json<Value>| {
                let sent = sent.clone();
                async move {
                    sent.send(value).unwrap();
                    "ok"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hook_server = tokio::spawn(async { axum::serve(listener, hook).await.unwrap() });
        let channels = json!([{ "name": "test", "kind": "webhook", "url": url, "events": ["failed"] }]);
        crate::notify::check_channels(&serde_json::from_value::<Vec<api::Channel>>(channels.clone()).unwrap()).unwrap();
        st.store.set_setting(crate::notify::CHANNELS, &channels.to_string()).await.unwrap();
        let mut live = st.hub.subscribe("child");
        let incident = Uuid::now_v7().to_string();
        let mut report = json!({"session_id": "child", "ownership_epoch": 0, "incident": incident, "reason": "write unavailable"});
        assert!(crate::fabric::handle(st, WorkerId::new(), "session.recovery_status", report.clone()).await.is_err());
        report["ownership_epoch"] = json!(1);
        assert!(crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.is_err());
        assert!(live.try_recv().is_err());
        assert!(st.store.pending_commands(owner, 0).await.unwrap().is_empty());

        report["ownership_epoch"] = json!(0);
        for _ in 0..2 {
            crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.unwrap();
        }
        let api::StreamMsg::Recovery { status: Some(status) } = live.try_recv().unwrap() else { panic!("expected escalation") };
        assert_eq!(status, api::SessionRecovery { incident: incident.clone(), reason: "write unavailable".into(), automatic: false });
        assert_eq!(recovery_status(st, "child").await, Some(status));
        assert!(live.try_recv().is_err(), "a repeat heartbeat must not broadcast another escalation");
        let pending = st.store.pending_commands(owner, 0).await.unwrap();
        assert_eq!(pending.len(), 1, "a repeated report must not duplicate the parent's command");
        let notice = SessionCommand::decode(pending[0].data.as_slice()).unwrap();
        assert_eq!(notice.session_id, "session");
        let Some(session_command::Kind::DelegationEnded(ended)) = notice.kind else { panic!("expected a parent notice") };
        assert!(ended.call_id.is_empty(), "a recovery warning must not replace a real delegation outcome");
        assert!(ended.wake);
        assert_eq!(ended.digest, "Edited warning for child: write unavailable.");
        let task_notice = ended.task_notice.expect("a recovery warning displays as a failed subagent notice");
        assert_eq!(task_notice.kind, "subagent");
        assert_eq!(task_notice.session_id, "child");
        assert_eq!(task_notice.status, "failed");
        assert_eq!(task_notice.markdown, "Subagent failed.\n\nEdited warning for child: write unavailable.");

        report["reason"] = Value::Null;
        report["incident"] = json!(Uuid::now_v7().to_string());
        crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.unwrap();
        assert!(recovery_status(st, "child").await.is_some(), "only the current incident may be cleared");
        report["reason"] = json!("the head had not seen this incident before its clear");
        crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.unwrap();
        assert_eq!(recovery_status(st, "child").await.unwrap().incident, incident);
        assert!(live.try_recv().is_err());
        report["reason"] = Value::Null;
        report["incident"] = json!(incident);
        crate::fabric::handle(st, owner, "session.recovery_status", report.clone()).await.unwrap();
        assert!(matches!(live.try_recv().unwrap(), api::StreamMsg::Recovery { status: None }));
        assert!(recovery_status(st, "child").await.is_none());
        report["reason"] = json!("old request that arrived late");
        crate::fabric::handle(st, owner, "session.recovery_status", report).await.unwrap();
        assert!(recovery_status(st, "child").await.is_none());
        assert!(live.try_recv().is_err());

        // The notifier delivers in order. This marker checks for duplicates
        // from replay or stale controls without racing the webhook task.
        st.notifier.send(crate::notify::Note { event: "failed", title: "notification barrier".into(), ..Default::default() });
        let note = c6_testkit::within("the recovery webhook notification", received.recv()).await.unwrap();
        assert_eq!(note["event"], "failed");
        assert_eq!(note["session_id"], "child");
        assert_eq!(note["priority"], "high");
        assert_eq!(note["message"], "Edited user warning: write unavailable.");
        let marker = c6_testkit::within("the notification barrier", received.recv()).await.unwrap();
        assert_eq!(marker["title"], "notification barrier");
        hook_server.abort();
    }

    #[tokio::test]
    async fn recovery_status_clear_before_report_and_ownership_change() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let old_worker = WorkerId::new();
        let new_worker = WorkerId::new();
        assign_worker(st, old_worker).await;
        let old_high_id = "ffffffff-ffff-7fff-8fff-ffffffffffff";
        let new_low_id = "00000000-0000-7000-8000-000000000001";
        let mut status = json!({"session_id": "session", "ownership_epoch": 0, "incident": new_low_id, "reason": null});
        crate::fabric::handle(st, old_worker, "session.recovery_status", status.clone()).await.unwrap();
        status["reason"] = json!("late report after clear before the first report");
        crate::fabric::handle(st, old_worker, "session.recovery_status", status.clone()).await.unwrap();
        assert!(recovery_status(st, "session").await.is_none());

        status["incident"] = json!(old_high_id);
        crate::fabric::handle(st, old_worker, "session.recovery_status", status.clone()).await.unwrap();
        assert_eq!(recovery_status(st, "session").await.unwrap().incident, old_high_id);
        sqlx::query("UPDATE sessions SET worker_id = ?, ownership_epoch = 1 WHERE id = 'session'")
            .bind(new_worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        assert!(recovery_status(st, "session").await.is_none(), "an open WebSocket or a new viewer must not see the old owner's status");
        status["ownership_epoch"] = json!(1);
        status["incident"] = json!(new_low_id);
        crate::fabric::handle(st, new_worker, "session.recovery_status", status.clone()).await.unwrap();
        assert_eq!(recovery_status(st, "session").await.unwrap().incident, new_low_id, "neither old UUID order nor its tombstones apply");
        status["ownership_epoch"] = json!(0);
        status["incident"] = json!(old_high_id);
        assert_eq!(crate::fabric::handle(st, old_worker, "session.recovery_status", status).await.unwrap(), Value::Null);
        assert_eq!(recovery_status(st, "session").await.unwrap().incident, new_low_id);
    }

    #[tokio::test]
    async fn recovery_status_retains_highest_accepted_incident_through_clear() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        assign_worker(st, worker).await;
        let send = |incident, reason: Option<&str>| {
            crate::fabric::handle(
                st,
                worker,
                "session.recovery_status",
                json!({"session_id": "session", "ownership_epoch": 0, "incident": incident, "reason": reason}),
            )
        };
        let older = "00000000-0000-7000-8000-000000000001";
        let newer = "00000000-0000-7000-8000-000000000002";
        let next = "00000000-0000-7000-8000-000000000003";
        let unseen = "00000000-0000-7000-8000-000000000004";
        let mut live = st.hub.subscribe("session");
        send(older, Some("older warning")).await.unwrap();
        send(newer, Some("newer warning")).await.unwrap();
        send(newer, None).await.unwrap();
        for _ in 0..3 {
            live.try_recv().unwrap();
        }
        send(older, Some("the old clear was lost; a late report arrives")).await.unwrap();
        assert!(recovery_status(st, "session").await.is_none());
        assert!(live.try_recv().is_err(), "a superseded report must not reopen the banner");

        send(unseen, None).await.unwrap();
        send(next, Some("accepted despite the unrelated unseen clear")).await.unwrap();
        send(unseen, Some("unseen clear still tombstones its exact report")).await.unwrap();
        assert_eq!(recovery_status(st, "session").await.unwrap().incident, next);
    }

    #[tokio::test]
    async fn recovery_status_reports_and_clears_retry_while_owner_is_move_gated() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let owner = WorkerId::new();
        assign_worker(st, owner).await;
        sqlx::query("INSERT INTO session_moves (id,session_id,source_worker_id,target_worker_id,source_epoch,target_epoch,state,request_json,created_at,updated_at) \
                    VALUES ('move','session',?,?,0,1,'requested','{}',1,1)")
            .bind(owner.to_string()).bind(WorkerId::new().to_string()).execute(&st.store.pool).await.unwrap();
        let incident = Uuid::now_v7().to_string();
        let send = |reason: Option<&str>| {
            crate::fabric::handle(
                st,
                owner,
                "session.recovery_status",
                json!({"session_id": "session", "ownership_epoch": 0, "incident": incident, "reason": reason}),
            )
        };
        let move_state = |state: &'static str| async move {
            sqlx::query("UPDATE session_moves SET state = ? WHERE id = 'move'").bind(state).execute(&st.store.pool).await.unwrap();
        };
        let error = send(Some("warning while move is gated")).await.unwrap_err();
        assert!(error.to_string().contains("session is moving"));
        assert!(recovery_status(st, "session").await.is_none());
        move_state("failed").await;
        send(Some("retried after move did not proceed")).await.unwrap();
        assert_eq!(recovery_status(st, "session").await.unwrap().incident, incident);
        let row = st.store.session("session").await.unwrap().unwrap();
        let mut displayed = crate::convert::session(&row, None);
        crate::api::project_session_health(st, std::slice::from_mut(&mut displayed)).await.unwrap();
        assert!(displayed.recovery_stuck && displayed.needs_you());
        assert_eq!(crate::work::session_live(st, &row.realm, "session").await.unwrap().state, "needs_you");
        let attention = crate::attention::get(st, &crate::realms::Caller::in_realm(&row.realm)).await.unwrap();
        assert!(attention.waiting.iter().any(|i| i.title == "Session recovery needs you" && i.session_id.as_deref() == Some("session")));

        move_state("requested").await;
        assert!(recovery_attention(st, None).await.unwrap().is_empty());
        let error = send(None).await.unwrap_err();
        assert!(error.to_string().contains("session is moving"));
        move_state("failed").await;
        assert_eq!(recovery_status(st, "session").await.unwrap().incident, incident, "the gated clear wasn't applied");
        st.hub.recovery.lock().unwrap().live.get_mut("session").unwrap().heard -= RECOVERY_STATUS_LEASE;
        assert!(recovery_status(st, "session").await.is_none());
        assert!(recovery_attention(st, None).await.unwrap().is_empty());
        send(None).await.unwrap();
        assert!(recovery_status(st, "session").await.is_none());
    }

    #[tokio::test]
    async fn first_prompt_and_sent_messages_resolve_memex_and_links_with_the_same_scope() {
        let (_dir, head, _mock, work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "mentions",
                    hostname: "localhost",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "mentions",
                },
                "unused",
                now_ms(),
            )
            .await
            .unwrap();
        let mut ids = Vec::new();
        for (kind, text) in [("note", "ALLOWED_NOTE_CONTEXT"), ("document", "DOCUMENT_CONTEXT")] {
            let item = api::MemexItemIn {
                kind: kind.into(),
                source: "test".into(),
                external_id: kind.into(),
                title: kind.into(),
                text: text.into(),
                ..Default::default()
            };
            let result = crate::memex::call(st, "memex.ingest", json!(item)).await.unwrap();
            ids.push(result["id"].as_str().unwrap().to_owned());
        }
        let package = crate::packages::add(
            st,
            json!({
                "package": "mention-scope", "version": "1.0.0", "description": "Mention scope fixture",
                "settings": {"type": "object", "properties": {}},
            }),
            Default::default(),
            "local",
        )
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO installs (package, version, digest, realm, name, state, approved, created_at, updated_at) \
             VALUES ('mention-scope', '1.0.0', ?, ?, 'mention-scope', 'installed', ?, 0, 0)",
        )
        .bind(&package.digest)
        .bind(crate::realms::HOME)
        .bind(json!({"reads": {"items": {"kinds": ["note"]}}}).to_string())
        .execute(&st.store.pool)
        .await
        .unwrap();
        let text = format!("Read @memex:{} [@note](c6:item:{}) [@document](c6:item:{}) [@work](c6:work:{work})", ids[0], ids[0], ids[1]);
        let upload = upload("Résumé.pdf", "application/pdf", b"%PDF-1.7\n\xff");
        for app in [false, true] {
            let req = serde_json::from_value(json!({
                "worker_id": worker.0, "cwd": "", "connection_id": "api", "model": "m",
                "title": "Mention parity", "prompt": text, "attachments": [upload],
            }))
            .unwrap();
            let session = if app { create_as(st, req, "mention-scope").await } else { create(st, req).await }.unwrap();
            // Creation holds both commands until its background brief is saved.
            // Observe that handover boundary before inspecting either input.
            let commands = c6_testkit::eventually("the create and its first input handed over", async || {
                let commands: Vec<_> =
                    st.store.pending_commands(worker, 0).await.ok()?.into_iter().filter(|c| c.session_id == session.id).collect();
                (commands.len() == 2).then_some(commands)
            })
            .await;
            let first = commands
                .into_iter()
                .find_map(|c| match c6_proto::decode_stored_command(&c.data).unwrap().kind {
                    Some(session_command::Kind::Input(input)) => Some(input),
                    _ => None,
                })
                .unwrap();
            let sent = send_input(
                st,
                &session.id,
                &api::SendMessage { text: text.clone(), attachments: vec![upload.clone()], ..Default::default() },
            )
            .await
            .unwrap();
            let (_, later) = pending_of(st, &session.id, &sent.command_id).await.unwrap().unwrap();
            assert_eq!(first.text, text);
            assert_eq!(later.text, text);
            assert_eq!(first.attachments, later.attachments);
            assert_eq!(first.attachments.len(), 2, "original upload plus generated memex card");
            assert_eq!(first.attachments[0].name, "Résumé.pdf");
            assert_eq!(first.attachments[0].mime, "application/pdf");
            assert_eq!(first.attachments[0].data, b"%PDF-1.7\n\xff");
            assert_eq!(first.attachments[1].name, format!("@memex:{}", ids[0]));
            assert!(String::from_utf8_lossy(&first.attachments[1].data).contains("ALLOWED_NOTE_CONTEXT"));
            assert!(first.prompt.contains("ALLOWED_NOTE_CONTEXT"), "{}", first.prompt);
            assert!(first.prompt.contains("Fix the pager"), "{}", first.prompt);
            assert!(later.prompt.contains("Fix the pager"), "{}", later.prompt);
            // Work's summary includes a clock-dependent age; compare the
            // knowledge blocks, not two snapshots of that live summary.
            let knowledge = |prompt: &str| prompt.split("\n\n<mentioned ref=\"work:").next().unwrap().to_owned();
            assert_eq!(
                knowledge(&first.prompt),
                knowledge(&later.prompt),
                "first and later inputs must use the same knowledge scope (app={app})"
            );
            assert_eq!(first.prompt.contains("DOCUMENT_CONTEXT"), !app, "{}", first.prompt);
            assert_eq!(first.prompt.contains("could not read it"), app, "{}", first.prompt);
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn old_worker_events_recover_saved_origins_preserve_explicit_human_and_leave_history_unchanged() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        assign_worker(st, worker).await;
        for (id, human, task) in [
            ("historical", true, 0),
            ("fork-human", true, 0),
            ("current-human", true, 0),
            ("automation", false, 0),
            ("card", false, c6_proto::TaskCardOrigin::Start as i32),
        ] {
            let input = UserInput {
                text: "identical prose is not provenance".into(),
                human_origin: human,
                task_card_origin: task,
                ..Default::default()
            };
            let data = if id == "current-human" { input_command(id, "session", input) } else { legacy_input_command(id, "session", input) };
            st.store
                .enqueue_command(&NewCommand { id, session_id: "session", worker_id: worker, data, text: Some("input") })
                .await
                .unwrap();
        }
        let historical = SessionEvent {
            seq: 1,
            ts_ms: 1,
            kind: Some(session_event::Kind::User(c6_proto::UserMessage { command_id: "historical".into(), ..Default::default() })),
        };
        st.store.ingest(worker, "session", std::slice::from_ref(&historical)).await.unwrap().unwrap();
        sqlx::query("UPDATE commands SET state = 'done' WHERE session_id = 'session'").execute(&st.store.pool).await.unwrap();
        let mut events = vec![historical.clone()];
        for (i, id) in ["fork-human", "current-human", "automation", "card", "no-command", "worker-human"].into_iter().enumerate() {
            events.push(SessionEvent {
                seq: i as u64 + 2,
                ts_ms: i as i64 + 2,
                kind: Some(session_event::Kind::User(c6_proto::UserMessage {
                    command_id: id.into(),
                    text: "identical prose is not provenance".into(),
                    command: if id == "automation" { "task-notification".into() } else { String::new() },
                    // Omitted on old workers; explicit durable provenance
                    // still survives when recovery has no saved command.
                    human_origin: id == "worker-human",
                    ..Default::default()
                })),
            });
        }
        let notice = SessionEvent {
            seq: 8,
            ts_ms: 8,
            kind: Some(session_event::Kind::NoticeQueued(c6_proto::NoticeQueued {
                command_id: "fork-human".into(),
                text: "a system notice is not a user event".into(),
                ..Default::default()
            })),
        };
        events.push(notice.clone());
        let mut update = notice.clone();
        update.seq = 9;
        update.ts_ms = 9;
        let Some(session_event::Kind::NoticeQueued(queued)) = &mut update.kind else { unreachable!() };
        queued.reason = "paused: spending limit".into();
        events.push(update.clone());
        assert_eq!(
            ingest(st, worker, SessionEventBatch { session_id: "session".into(), events, ownership_epoch: 0 }).await.unwrap(),
            Some(9)
        );
        let stored = st.store.events_after("session", 0, 10).await.unwrap();
        assert_eq!(stored[0], historical, "replayed history must remain legacy/neutral");
        assert_eq!(stored[7], notice, "user command provenance must not be copied onto a notice");
        assert_eq!(stored[8], update, "a repeated command ID may update the wait metadata");
        assert!(
            matches!(convert::event(&stored[8]).unwrap().kind, api::EventKind::NoticeQueued { reason, .. } if reason == "paused: spending limit")
        );
        assert!(matches!(convert::event(&stored[0]).unwrap().kind, api::EventKind::User { origin: None, .. }));
        for (event, expected) in stored[1..7].iter().zip([
            api::MessageOrigin::Human,
            api::MessageOrigin::Human,
            api::MessageOrigin::Unknown,
            api::MessageOrigin::TaskCard,
            api::MessageOrigin::Unknown,
            api::MessageOrigin::Human,
        ]) {
            let api::EventKind::User { origin, .. } = convert::event(event).unwrap().kind else { panic!("user event") };
            assert_eq!(origin.as_deref(), Some(&expected));
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn queued_edits_gate_prompt_for_old_workers_and_recompute_mentions_without_changing_display_text() {
        use base64::Engine;

        let (_dir, head, _mock, work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let attachment = c6_proto::Attachment { name: "original.txt".into(), mime: "text/plain".into(), data: b"original".to_vec() };
        for capable in [false, true] {
            let worker = WorkerId::new();
            assign_worker(st, worker).await;
            let id = if capable { "new-worker" } else { "old-worker" };
            let input =
                UserInput { text: "old text".into(), human_origin: true, attachments: vec![attachment.clone()], ..Default::default() };
            let data = legacy_input_command(id, "session", input);
            st.store
                .enqueue_command(&NewCommand { id, session_id: "session", worker_id: worker, data, text: Some("old text") })
                .await
                .unwrap();
            let (tx, mut rx) = crate::registry::HeadTx::new();
            let mut capabilities = vec!["queue_ops".into(), "send_now".into()];
            if capable {
                capabilities.push("user_input_prompt_v1".into());
            }
            let guard = st.registry.attach(worker, now_ms(), tx, capabilities, "worker").await;
            for (has_mention, text) in [(true, format!("Read [@Pager](c6:work:{work})")), (false, "No reference any more".into())] {
                let caller = crate::realms::Caller { browser: true, ..Default::default() };
                let reply = async {
                    let message = rx.recv().await.unwrap().unwrap();
                    let Some(c6_proto::head_msg::Msg::RpcRequest(request)) = message.msg else { panic!("queue RPC") };
                    let args: Value = serde_json::from_slice(&request.params_json).unwrap();
                    assert_eq!(request.method, "session.queue_op");
                    assert_eq!(args["command_id"], id);
                    let bytes = base64::engine::general_purpose::STANDARD.decode(args["data"].as_str().unwrap()).unwrap();
                    let input = UserInput::decode(bytes.as_slice()).unwrap();
                    assert_eq!(input.text, text);
                    assert_eq!(input.attachments, vec![attachment.clone()]);
                    assert!(input.human_origin);
                    if capable && has_mention {
                        assert!(input.prompt.contains("Fix the pager"), "{}", input.prompt);
                    } else {
                        assert!(input.prompt.is_empty());
                        ForkInput::decode(bytes.as_slice()).expect("old fork wire decoder must accept an omitted tag 16");
                    }
                    guard.rpc_response(c6_proto::RpcResponse {
                        id: request.id,
                        result_json: br#"{"state":"updated"}"#.to_vec(),
                        error: String::new(),
                    });
                };
                let (result, ()) = c6_testkit::within("the queued edit and its worker RPC", async {
                    tokio::join!(edit_queued(st, "session", id, &text, &caller), reply)
                })
                .await;
                let row = result.unwrap();
                assert_eq!(row.text, format!("{text} [original.txt]"));
                let (_, saved) = pending_of(st, "session", id).await.unwrap().unwrap();
                assert_eq!(saved.text, text);
                assert_eq!(saved.attachments, vec![attachment.clone()]);
                assert!(saved.human_origin);
                assert_eq!(saved.task_card_origin, 0);
                assert_eq!(!saved.prompt.is_empty(), has_mention, "stored enrichment is independent of worker support");
            }
            drop(guard);
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn fork_input_take_back_and_rejected_session_restore_preserve_original_uploads_model_and_origin() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        assign_worker(st, worker).await;
        let input = UserInput {
            text: "original [@link](c6:work:kept)".into(),
            human_origin: true,
            model: Some(ModelSpec { connection_id: "api".into(), model: "m".into(), ..Default::default() }),
            attachments: vec![c6_proto::Attachment { name: "original.txt".into(), mime: "text/plain".into(), data: b"upload".to_vec() }],
            ..Default::default()
        };
        st.store
            .ingest(worker, "session", &[SessionEvent { seq: 1, ts_ms: 1, kind: Some(session_event::Kind::Started(Default::default())) }])
            .await
            .unwrap()
            .unwrap();
        for id in ["take", "recover"] {
            let data = legacy_input_command(id, "session", input.clone());
            st.store
                .enqueue_command(&NewCommand { id, session_id: "session", worker_id: worker, data, text: Some(&input.text) })
                .await
                .unwrap();
        }
        assert_eq!(pending_of(st, "session", "take").await.unwrap().unwrap().1, input);
        assert_eq!(st.store.message_attachments("session", "take").await.unwrap(), Some(input.attachments.clone()));
        let (tx, mut rx) = crate::registry::HeadTx::new();
        let guard = st.registry.attach(worker, now_ms(), tx, vec!["queue_ops".into()], "worker").await;
        let reply = async {
            let message = rx.recv().await.unwrap().unwrap();
            let Some(c6_proto::head_msg::Msg::RpcRequest(request)) = message.msg else { panic!("queue RPC") };
            let args: Value = serde_json::from_slice(&request.params_json).unwrap();
            assert_eq!(args["command_id"], "take");
            assert_eq!(args["op"], "cancel");
            guard.rpc_response(c6_proto::RpcResponse {
                id: request.id,
                result_json: br#"{"state":"cancelled"}"#.to_vec(),
                error: String::new(),
            });
        };
        let (result, ()) = c6_testkit::within("confirmed take-back and its worker RPC", async {
            tokio::join!(take_back_message(st, "session", "take"), reply)
        })
        .await;
        result.unwrap();
        assert!(pending_of(st, "session", "take").await.unwrap().is_none());
        assert!(pending_of(st, "session", "recover").await.unwrap().is_some(), "taking back one input cannot pull its tail");
        // This is the path used when the worker rejects an unknown session.
        assert!(restore(st, worker, 0, "session", "recover").await.unwrap());
        let pending = st.store.pending_commands(worker, 0).await.unwrap();
        assert_eq!(pending.len(), 2);
        assert!(matches!(c6_proto::decode_stored_command(&pending[0].data).unwrap().kind, Some(session_command::Kind::Restore(_))));
        let Some(session_command::Kind::Input(restored)) = c6_proto::decode_stored_command(&pending[1].data).unwrap().kind else {
            panic!("restored input")
        };
        assert_eq!(restored, input, "recovery must not fall back to a text-only input");
        drop(guard);
        head.shutdown().await.unwrap();
    }
}
