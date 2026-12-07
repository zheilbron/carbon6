//! Watchers (docs/watchers.md): standing agents with their own agenda that
//! follow sessions and act on what they see as things happen.
//!
//! A watcher is dormant between wakes. The head notes the events it cares
//! about; a wake reads what changed since its position, and calls a model
//! only when something matched what wakes it. Each wake that calls a model
//! is a turn of the watcher's own session, which you can open, read and
//! write to like any other. Its position and notes live in
//! `watcher_state`, so compaction and restarts lose nothing. What it may do
//! (a note to the watched agent, a mark, a memory note, a decision, a task
//! card, a ledger line, a document) is code; what it looks for is its
//! agenda, an editable prompt; its definition is a setting.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use base64::Engine;
use c6_api as api;
use c6_api::watchers::{Finding, SessionWatch, Watcher, WatcherDef, preinstalled, severity_rank};
use c6_core::now_ms;
use c6_llm::{Accumulator, Block, Message, ModelRequest, Role};
use c6_proto::session_event::Kind;
use c6_proto::{SessionEvent, TurnEndReason, content_block};
use futures::StreamExt;
use prost::Message as _;
use serde_json::{Value, json};
use sqlx::Row;
use tracing::{info, warn};

use crate::store::SessionRow;
use crate::{HeadState, bad_request, not_found};

/// Your watcher definitions (edited shipped ones and your own).
pub const SETTING: &str = "watchers";
/// Every watcher session has this label, and `watcher:<name>`.
pub const LABEL: &str = "watcher";
/// Events read back from a watched session's position, at most.
const WINDOW: i64 = 400;
/// A digest's length, at most (the newest is kept).
const DIGEST_CHARS: usize = 12_000;
/// A diff's, for review.
const DIFF_CHARS: usize = 12_000;
/// What a watcher's notes may grow to.
const MEMORY_CHARS: usize = 4_000;
const RETRO_WEEKLY: &str = "retro-weekly";
const WEEKLY_REALM_PREFIX: &str = "realm:";
const WEEK_MS: i64 = 7 * 86_400_000;

/// What runs now in this head: which watcher sessions are watchers', and
/// which wakes are under way (with what came in meanwhile).
#[derive(Default)]
pub struct Runtime {
    sessions: Mutex<HashSet<String>>,
    running: Mutex<HashMap<String, Vec<String>>>,
    /// Wakes under way or queued, for tests to wait on.
    busy: std::sync::atomic::AtomicUsize,
}

/// Whether any wake is under way (tests wait for none).
pub fn busy(st: &HeadState) -> bool {
    st.watchers.busy.load(std::sync::atomic::Ordering::SeqCst) > 0
}

// --- Definitions -------------------------------------------------------------

async fn stored(st: &HeadState) -> Vec<WatcherDef> {
    st.store.setting(SETTING).await.ok().flatten().and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()
}

/// Every watcher: the shipped ones (yours where you changed them), then
/// your own.
pub async fn defs(st: &HeadState) -> Vec<WatcherDef> {
    let mine = stored(st).await;
    let as_shipped = st.watchers_as_shipped;
    let mut out: Vec<WatcherDef> = preinstalled()
        .into_iter()
        .map(|mut d| match mine.iter().find(|m| m.name == d.name) {
            Some(m) => m.clone(),
            None => {
                d.enabled &= as_shipped;
                d
            }
        })
        .collect();
    let shipped: HashSet<String> = out.iter().map(|d| d.name.clone()).collect();
    out.extend(mine.into_iter().filter(|m| !shipped.contains(&m.name)));
    out
}

pub async fn def(st: &HeadState, name: &str) -> Option<WatcherDef> {
    defs(st).await.into_iter().find(|d| d.name == name)
}

/// The watchers with how they're doing.
pub async fn list(st: &HeadState) -> anyhow::Result<Vec<Watcher>> {
    let mine = stored(st).await;
    let mut shipped = preinstalled();
    for d in &mut shipped {
        d.enabled &= st.watchers_as_shipped;
    }
    let day = today();
    let mut out = Vec::new();
    for d in defs(st).await {
        let stats = sqlx::query(
            "SELECT COUNT(*) AS n, COALESCE(SUM(wakes), 0) AS w, COALESCE(SUM(skips), 0) AS s FROM watcher_state WHERE watcher = ?",
        )
        .bind(&d.name)
        .fetch_one(&st.store.pool)
        .await?;
        let tokens: i64 = sqlx::query_scalar("SELECT tokens FROM watcher_spend WHERE watcher = ? AND day = ?")
            .bind(&d.name)
            .bind(&day)
            .fetch_optional(&st.store.pool)
            .await?
            .unwrap_or(0);
        let findings: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM watcher_findings WHERE watcher = ?").bind(&d.name).fetch_one(&st.store.pool).await?;
        let original = shipped.iter().find(|s| s.name == d.name);
        let edited = mine.iter().any(|m| m.name == d.name);
        out.push(Watcher {
            preinstalled: original.is_some(),
            edited: edited && original.is_some(),
            newer_default: edited && original.is_some_and(|o| *o != d),
            woke: stats.get("w"),
            skipped: stats.get("s"),
            tokens_today: tokens,
            sessions: stats.get("n"),
            findings,
            def: d,
        });
    }
    Ok(out)
}

fn check(d: &WatcherDef) -> anyhow::Result<()> {
    if d.name.is_empty() || !d.name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Err(bad_request("a watcher's name is letters, digits and -"));
    }
    if d.agenda.trim().is_empty() {
        return Err(bad_request("a watcher needs an agenda (a prompt's name)"));
    }
    if !matches!(d.scope.as_str(), "session" | "all") {
        return Err(bad_request("scope is session or all"));
    }
    if !api::watchers::SEVERITIES.contains(&d.note_severity.as_str()) {
        return Err(bad_request("note_severity is info, important or urgent"));
    }
    if !d.pattern.is_empty() && regex::Regex::new(&d.pattern).is_err() {
        return Err(bad_request("the pattern is not a valid regular expression"));
    }
    Ok(())
}

/// Saves a watcher: yours from now on (a shipped one you change keeps your
/// version through updates).
pub async fn save(st: &HeadState, d: WatcherDef) -> anyhow::Result<WatcherDef> {
    check(&d)?;
    let mut mine = stored(st).await;
    mine.retain(|m| m.name != d.name);
    mine.push(d.clone());
    st.store.set_setting(SETTING, &serde_json::to_string(&mine)?).await?;
    Ok(d)
}

/// Takes back your version: a shipped watcher returns to its default, one
/// of your own is gone.
pub async fn reset(st: &HeadState, name: &str) -> anyhow::Result<()> {
    let mut mine = stored(st).await;
    let before = mine.len();
    mine.retain(|m| m.name != name);
    if before == mine.len() {
        return Err(not_found("you haven't changed that watcher"));
    }
    st.store.set_setting(SETTING, &serde_json::to_string(&mine)?).await
}

fn today() -> String {
    let secs = now_ms() / 1000;
    format!("{}", secs / 86_400)
}

pub(crate) async fn spent(st: &HeadState, watcher: &str) -> i64 {
    sqlx::query_scalar("SELECT tokens FROM watcher_spend WHERE watcher = ? AND day = ?")
        .bind(watcher)
        .bind(today())
        .fetch_optional(&st.store.pool)
        .await
        .ok()
        .flatten()
        .unwrap_or(0)
}

pub(crate) async fn spend(st: &HeadState, watcher: &str, tokens: i64) {
    let _ = sqlx::query(
        "INSERT INTO watcher_spend (watcher, day, tokens) VALUES (?, ?, ?) ON CONFLICT(watcher, day) DO UPDATE SET tokens = tokens + excluded.tokens",
    )
    .bind(watcher)
    .bind(today())
    .bind(tokens)
    .execute(&st.store.pool)
    .await;
}

// --- State and sessions ------------------------------------------------------

#[derive(Clone, Debug)]
struct State {
    key: String,
    realm: String,
    session_id: String,
    position: i64,
    memory: String,
    turn: i64,
    ended: bool,
}

async fn load(st: &HeadState, watcher: &str, key: &str) -> anyhow::Result<Option<State>> {
    let r = sqlx::query("SELECT * FROM watcher_state WHERE watcher = ? AND key = ?")
        .bind(watcher)
        .bind(key)
        .fetch_optional(&st.store.pool)
        .await?;
    Ok(r.map(|r| State {
        key: r.get("key"),
        realm: r.get("realm"),
        session_id: r.get("session_id"),
        position: r.get("position"),
        memory: r.get("memory"),
        turn: r.get("turn"),
        ended: r.get::<Option<i64>, _>("ended_at").is_some(),
    }))
}

/// Whether `id` is a watcher's session.
pub fn owns(st: &HeadState, id: &str) -> bool {
    st.watchers.sessions.lock().unwrap().contains(id)
}

pub fn is_watcher(row: &SessionRow) -> bool {
    row.all_labels().iter().any(|l| l == LABEL)
}

/// The connection and model a watcher uses: a routing rule for
/// `task:watch:<name>`, else the watched session's (if the head can ask
/// it), else the assistant's.
pub(crate) async fn model_for(
    st: &HeadState,
    d: &WatcherDef,
    realm: &str,
    watched: Option<&SessionRow>,
) -> anyhow::Result<(String, String)> {
    let mut fallback = None;
    if let Some(w) = watched
        && crate::pools::cannot_answer(st, &w.connection_id).await.is_none()
        && !w.connection_id.is_empty()
    {
        fallback = Some((w.connection_id.clone(), w.model.clone()));
    }
    if fallback.is_none() {
        fallback = crate::assistant::model(st, realm).await.ok().filter(|(c, _)| !c.is_empty());
    }
    // Else what a new session would get (your latest session's, else the
    // first connection's).
    if fallback.is_none() {
        fallback = crate::sessions::route_for(st, "", "", &[format!("task:watch:{}", d.name)]).await.ok().filter(|(c, _)| !c.is_empty());
    }
    crate::work::model_for_route(st, realm, &format!("task:watch:{}", d.name), fallback)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no model to ask: add a routing rule for task:watch:{} (Settings → Model routing)", d.name))
}

/// The watcher's state for `key`, making its session the first time.
async fn state_for(st: &HeadState, d: &WatcherDef, key: &str, realm: &str, watched: Option<&SessionRow>) -> anyhow::Result<State> {
    if let Some(s) = load(st, &d.name, key).await? {
        return Ok(s);
    }
    let head_id = st.assistant.head_id().ok_or_else(|| anyhow::anyhow!("the head is starting"))?;
    let (connection_id, model) = model_for(st, d, realm, watched).await.unwrap_or_default();
    let now = now_ms();
    let title = match watched {
        Some(w) => format!("{} · {}", if d.title.is_empty() { &d.name } else { &d.title }, w.title),
        None => {
            if d.title.is_empty() {
                d.name.clone()
            } else {
                d.title.clone()
            }
        }
    };
    let labels = vec![LABEL.to_owned(), format!("{LABEL}:{}", d.name)];
    let row = SessionRow {
        incognito: false,
        id: uuid::Uuid::now_v7().to_string(),
        worker_id: head_id.to_string(),
        ownership_epoch: 0,
        title: title.clone(),
        cwd: String::new(),
        connection_id: connection_id.clone(),
        model: model.clone(),
        status: "starting".into(),
        error: None,
        effort: None,
        // Shown off the watched session, like a side chat.
        parent_id: watched.map(|w| w.id.clone()),
        parent_call_id: None,
        fork_seq: watched.map(|_| 0),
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
        realm: realm.to_owned(),
        agent: String::new(),
        end_reason: String::new(),
        root_id: None,
        observed: false,
        instance: String::new(),
        colour: String::new(),
        remote_template: String::new(),
    };
    st.store.create_session(&row, &[], false).await?;
    st.watchers.sessions.lock().unwrap().insert(row.id.clone());
    let started = c6_proto::SessionStarted {
        model: Some(c6_proto::ModelSpec { connection_id, model, ..Default::default() }),
        title,
        system: format!("Watcher {} (docs/watchers.md)", d.name),
        parent_session_id: watched.map(|w| w.id.clone()).unwrap_or_default(),
        ..Default::default()
    };
    append(st, &row.id, vec![Kind::Started(started)]).await?;
    // A per-session watcher starts reading where the session is now, not
    // from its beginning: what happened before it came isn't its news.
    let position = match watched {
        Some(w) if d.scope == "session" => (w.last_seq - WINDOW / 4).max(0),
        _ => 0,
    };
    sqlx::query("INSERT OR IGNORE INTO watcher_state (watcher, key, realm, session_id, position, last_wake_at) VALUES (?, ?, ?, ?, ?, 0)")
        .bind(&d.name)
        .bind(key)
        .bind(realm)
        .bind(&row.id)
        .bind(position)
        .execute(&st.store.pool)
        .await?;
    st.registry.bump();
    load(st, &d.name, key).await?.ok_or_else(|| anyhow::anyhow!("the watcher's state is gone"))
}

/// Adds events to a watcher's session.
async fn append(st: &HeadState, session_id: &str, kinds: Vec<Kind>) -> anyhow::Result<u64> {
    let row = st.store.session(session_id).await?.ok_or_else(|| anyhow::anyhow!("the watcher's session is gone"))?;
    let mut seq = row.last_seq as u64;
    let events = kinds
        .into_iter()
        .map(|k| {
            seq += 1;
            SessionEvent { seq, ts_ms: now_ms(), kind: Some(k) }
        })
        .collect();
    crate::sessions::ingest_from_head(st, session_id, events).await?;
    Ok(seq)
}

// --- What wakes a watcher ----------------------------------------------------

/// Words that, at the start of your message, usually redirect the agent.
fn corrects(text: &str) -> bool {
    static RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)^\s*(no\b|nope|don'?t|do not|stop|wrong|not that|that's not|thats not|instead|actually|undo|revert|why did you|you (should|shouldn'?t|forgot|missed))|\b(instead of|i said|i asked|not what i|make sure|always|never)\b",
        )
        .unwrap()
    });
    RE.is_match(text)
}

const EDIT_TOOLS: [&str; 10] =
    ["edit", "write", "multiedit", "multi_edit", "apply_patch", "notebookedit", "str_replace", "create_file", "replace", "patch"];

fn tool_uses(e: &SessionEvent) -> Vec<&c6_proto::ToolUse> {
    match &e.kind {
        Some(Kind::Assistant(a)) => a
            .blocks
            .iter()
            .filter_map(|b| match &b.block {
                Some(content_block::Block::ToolUse(t)) => Some(t),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether a shell tool's output ends with a non-zero exit code.
fn failed_exit(output: &str) -> bool {
    static RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"\[exit code [1-9][0-9]*\]\s*$").unwrap());
    RE.is_match(output)
}

/// What in these events (since a watcher's position) may wake it.
fn reasons(events: &[SessionEvent]) -> Vec<&'static str> {
    let mut out = Vec::new();
    let mut add = |r: &'static str| {
        if !out.contains(&r) {
            out.push(r);
        }
    };
    let mut calls: HashMap<String, (String, String)> = HashMap::new();
    let mut same: HashMap<String, u32> = HashMap::new();
    let mut errors_by_tool: HashMap<String, u32> = HashMap::new();
    let mut last_results: Vec<bool> = Vec::new();
    for e in events {
        for t in tool_uses(e) {
            calls.insert(t.id.clone(), (t.name.clone(), t.input_json.clone()));
            let n = same.entry(format!("{}|{}", t.name, t.input_json)).or_default();
            *n += 1;
            if *n >= 3 {
                add("loop");
            }
        }
        match &e.kind {
            Some(Kind::TurnEnded(t)) => {
                add("turn_end");
                if t.reason == TurnEndReason::Interrupted as i32 {
                    add("correction");
                }
            }
            Some(Kind::User(u))
                if u.from_session_id.is_empty()
                    && u.delegated_by.is_empty()
                    && u.human_origin
                    && u.api_origin.is_none()
                    && !matches!(u.command.as_str(), "task-notification" | "stop-hook" | "card-answer")
                    && corrects(&u.text) =>
            {
                add("correction")
            }
            Some(Kind::Rewound(_)) => add("correction"),
            Some(Kind::Approval(a)) if a.state == "denied" => add("correction"),
            Some(Kind::ToolResult(r)) => {
                // A shell command that exits non-zero failed too, though
                // the tool call didn't.
                let failed = r.is_error || failed_exit(&r.output);
                last_results.push(failed);
                if failed {
                    *errors_by_tool.entry(r.tool.clone()).or_default() += 1;
                    continue;
                }
                let (name, input) = calls.get(&r.call_id).cloned().unwrap_or_else(|| (r.tool.clone(), String::new()));
                let lower = name.to_lowercase();
                if input.contains("git commit") || input.contains("\\\"commit\\\"") {
                    add("commit");
                }
                if EDIT_TOOLS.iter().any(|t| lower == *t || lower.ends_with(&format!("__{t}"))) {
                    add("edits");
                }
            }
            _ => {}
        }
    }
    let tail_errors = last_results.iter().rev().take_while(|e| **e).count();
    if tail_errors >= 3 || errors_by_tool.values().any(|n| *n >= 3) {
        add("tool_failures");
    }
    out
}

/// Provenance, not the authority to send: old and internal input stays neutral.
fn input_source(input: &c6_proto::UserMessage) -> String {
    if let Some(origin) = &input.api_origin {
        if origin.token_name.is_empty() { "API".into() } else { format!("API (token {:?})", origin.token_name) }
    } else if input.human_origin {
        "user".into()
    } else {
        "input of unknown origin".into()
    }
}

/// The events since a watcher's position, as the model reads them.
pub(crate) fn digest(events: &[SessionEvent]) -> String {
    let clip = |s: &str, n: usize| -> String {
        let s = s.trim();
        if s.chars().count() > n { format!("{}…", s.chars().take(n).collect::<String>()) } else { s.to_owned() }
    };
    let mut lines: Vec<String> = Vec::new();
    for e in events {
        match &e.kind {
            Some(Kind::User(u)) if !u.from_session_id.is_empty() => {
                lines.push(format!("[{}] message from \"{}\": {}", e.seq, u.from_title, clip(&u.text, 600)))
            }
            Some(Kind::User(u)) if u.command == "task-notification" => {
                lines.push(format!("[{}] agent notice: {}", e.seq, clip(&u.text, 800)))
            }
            Some(Kind::User(u)) => lines.push(format!("[{}] {}: {}", e.seq, input_source(u), clip(&u.text, 800))),
            Some(Kind::Assistant(a)) => {
                for b in &a.blocks {
                    match &b.block {
                        Some(content_block::Block::Text(t)) if !t.trim().is_empty() => {
                            lines.push(format!("[{}] agent: {}", e.seq, clip(&api::citations::clean(t), 600)))
                        }
                        Some(content_block::Block::Narration(t)) if !t.trim().is_empty() => {
                            lines.push(format!("[{}] agent (summarized update): {}", e.seq, clip(t, 600)))
                        }
                        Some(content_block::Block::ToolUse(t)) => {
                            lines.push(format!("[{}] agent calls {} {}", e.seq, t.name, clip(&t.input_json, 400)))
                        }
                        _ => {}
                    }
                }
            }
            Some(Kind::ToolResult(r)) if r.is_error || failed_exit(&r.output) => {
                lines.push(format!("[{}]   ✗ {} failed: {}", e.seq, r.tool, clip(&r.output, 400)))
            }
            Some(Kind::ToolResult(r)) => lines.push(format!("[{}]   ✓ {}: {}", e.seq, r.tool, clip(&r.output, 160))),
            Some(Kind::Approval(a)) if a.state != "requested" => lines.push(format!("[{}] approval of {}: {}", e.seq, a.tool, a.state)),
            Some(Kind::Rewound(_)) => lines.push(format!("[{}] the user rewound the conversation", e.seq)),
            Some(Kind::TurnEnded(t)) if t.reason == TurnEndReason::Interrupted as i32 => {
                lines.push(format!("[{}] the user interrupted the turn", e.seq))
            }
            Some(Kind::TurnEnded(t)) if t.reason == TurnEndReason::Error as i32 => {
                lines.push(format!("[{}] the turn ended with an error", e.seq))
            }
            Some(Kind::TurnEnded(_)) => lines.push(format!("[{}] (turn ended)", e.seq)),
            Some(Kind::Error(x)) => lines.push(format!("[{}] error: {}", e.seq, clip(&x.message, 400))),
            _ => {}
        }
    }
    let mut out = String::new();
    for l in lines.iter().rev() {
        if out.len() + l.len() > DIGEST_CHARS {
            out.insert_str(0, "(earlier events left out)\n");
            break;
        }
        out.insert_str(0, &format!("{l}\n"));
    }
    out
}

/// After new events in a session: wake the watchers that follow it, when
/// something they wake on may have happened.
pub async fn on_events(st: &HeadState, session_id: &str, subagent: bool, events: &[SessionEvent]) {
    if st.store.is_incognito(session_id) {
        return;
    }
    // carbon6's own tools failing, for the improvement watcher.
    for e in events {
        if let Some(Kind::ToolResult(r)) = &e.kind
            && r.is_error
            && carbon6_tool(&r.tool)
        {
            signal(st, "tool", &format!("{}: {}", r.tool, r.output.lines().next().unwrap_or(""))).await;
        }
    }
    let boundary = events
        .iter()
        .any(|e| matches!(e.kind, Some(Kind::TurnEnded(_) | Kind::User(_) | Kind::ToolResult(_) | Kind::Rewound(_) | Kind::Approval(_))));
    if subagent || !boundary || owns(st, session_id) {
        return;
    }
    let Ok(Some(row)) = st.store.session(session_id).await else { return };
    // Its own sessions, and subagents (their parent's watchers follow the
    // parent).
    if is_watcher(&row) || row.parent_call_id.is_some() || row.archived != 0 {
        return;
    }
    let labels = row.all_labels();
    for d in defs(st).await {
        if d.enabled && d.scope == "session" && api::labels::applies(&d.applies_to, &labels) && !d.wakes.is_empty() {
            poke(st, &d.name, &row.id, Vec::new(), None);
        }
    }
}

/// A session that ended (archived): its watchers take a last turn if they
/// wake on that, and end with it.
pub async fn session_ended(st: &HeadState, session_id: &str) {
    if st.store.is_incognito(session_id) {
        return;
    }
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT watcher, session_id FROM watcher_state WHERE key = ? AND ended_at IS NULL")
        .bind(session_id)
        .fetch_all(&st.store.pool)
        .await
        .unwrap_or_default();
    for (watcher, own) in rows {
        // A last turn for those that wake on it; the rest just end.
        match def(st, &watcher).await {
            Some(d) if d.enabled && d.wakes.iter().any(|w| w == "session_end") => {
                poke(st, &watcher, session_id, vec!["session_end".into()], None)
            }
            _ => end(st, &watcher, session_id, &own).await,
        }
    }
    // A watcher session you archived: it stops following.
    if owns(st, session_id) {
        let _ = sqlx::query("UPDATE watcher_state SET ended_at = ? WHERE session_id = ? AND ended_at IS NULL")
            .bind(now_ms())
            .bind(session_id)
            .execute(&st.store.pool)
            .await;
    }
}

/// Asks for a wake of `watcher` on `key` (a session, `*`, or the weekly
/// roll-up's realm): one at a time per watcher and key; what comes in
/// while one runs is looked at after it.
fn poke(st: &HeadState, watcher: &str, key: &str, forced: Vec<String>, message: Option<c6_proto::UserMessage>) {
    let Some(arc) = st.arc() else { return };
    let id = format!("{watcher}\u{1}{key}");
    {
        let mut running = st.watchers.running.lock().unwrap();
        if let Some(queued) = running.get_mut(&id) {
            queued.extend(forced);
            queued.push(String::new());
            if let Some(message) = message {
                queued.push(format!("\u{2}{}", base64::engine::general_purpose::STANDARD.encode(message.encode_to_vec())));
            }
            return;
        }
        running.insert(id.clone(), Vec::new());
    }
    st.watchers.busy.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let (watcher, key) = (watcher.to_owned(), key.to_owned());
    tokio::spawn(async move {
        let (mut forced, mut message) = (forced, message);
        loop {
            if let Err(e) = wake(&arc, &watcher, &key, &forced, message.as_ref()).await {
                warn!(watcher = %watcher, key = %key, "watcher: {e:#}");
            }
            let mut running = arc.watchers.running.lock().unwrap();
            let queued = running.get_mut(&id).map(std::mem::take).unwrap_or_default();
            if queued.is_empty() {
                running.remove(&id);
                break;
            }
            message = queued.iter().rev().find_map(|q| {
                let data = base64::engine::general_purpose::STANDARD.decode(q.strip_prefix('\u{2}')?).ok()?;
                c6_proto::UserMessage::decode(data.as_slice()).ok()
            });
            forced = queued.into_iter().filter(|q| !q.is_empty() && !q.starts_with('\u{2}')).collect();
        }
        arc.watchers.busy.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    });
}

async fn skip(st: &HeadState, watcher: &str, key: &str) {
    let _ = sqlx::query("UPDATE watcher_state SET skips = skips + 1 WHERE watcher = ? AND key = ?")
        .bind(watcher)
        .bind(key)
        .execute(&st.store.pool)
        .await;
}

/// One wake: read what's new; if it holds something this watcher wakes on
/// (or it was asked to, or you wrote to it), one turn of its session.
async fn wake(st: &HeadState, name: &str, key: &str, forced: &[String], message: Option<&c6_proto::UserMessage>) -> anyhow::Result<()> {
    let Some(d) = def(st, name).await else { return Ok(()) };
    if !d.enabled && message.is_none() && forced.is_empty() {
        return Ok(());
    }
    // Fan out the built-in roll-up, not the general `all` watcher scope.
    // Keep its old `*` session in root; never reuse that transcript or memory
    // for a realm, since its historical input included findings across realms.
    let weekly_realm = if name == RETRO_WEEKLY && d.scope == "all" {
        if key == "*" { Some(crate::realms::ROOT) } else { key.strip_prefix(WEEKLY_REALM_PREFIX) }
    } else {
        None
    };
    let watched = if key == "*" || weekly_realm.is_some() { None } else { st.store.session(key).await? };
    if key != "*" && watched.is_none() && weekly_realm.is_none() {
        return Ok(());
    }
    if watched.as_ref().is_some_and(|s| s.incognito) {
        return Ok(());
    }
    if name == "throughput" {
        if let Some(watched) = &watched {
            crate::throughput::run(st, &d, watched, now_ms()).await?;
        }
        return Ok(());
    }
    let realm = match &watched {
        Some(w) => w.realm.clone(),
        None => weekly_realm.unwrap_or(crate::realms::ROOT).to_owned(),
    };
    // A watcher that hasn't anything to say keeps no session for it.
    let existing = load(st, name, key).await?;
    if existing.as_ref().is_some_and(|s| s.ended) && message.is_none() {
        return Ok(());
    }
    let mut events = Vec::new();
    let mut matched: Vec<String> = forced.iter().filter(|f| !f.is_empty()).cloned().collect();
    let position =
        existing.as_ref().map(|s| s.position).unwrap_or_else(|| watched.as_ref().map_or(0, |w| (w.last_seq - WINDOW / 4).max(0)));
    if let Some(w) = &watched {
        let from = position.max(w.last_seq - WINDOW);
        events = st.store.events_after(&w.id, from.max(0) as u64, WINDOW).await?;
        for r in reasons(&events) {
            if d.wakes.iter().any(|x| x == r) && !matched.iter().any(|m| m == r) {
                matched.push(r.to_owned());
            }
        }
    }
    if matched.is_empty() && message.is_none() {
        if existing.is_some() {
            skip(st, name, key).await;
        }
        return Ok(());
    }
    if d.daily_tokens > 0 && spent(st, name).await >= d.daily_tokens as i64 && message.is_none() {
        let s = state_for(st, &d, key, &realm, watched.as_ref()).await?;
        skip(st, name, &s.key).await;
        info!(watcher = %name, "over its daily budget: skipped");
        return Ok(());
    }
    let selected_model = model_for(st, &d, &realm, watched.as_ref()).await;
    if message.is_none()
        && let Ok((connection, _)) = &selected_model
        && let Err(e) = crate::claude_auth::ensure_ready(st, connection).await
    {
        // Don't create a failed turn or advance the cursor for an automatic
        // wake; the watcher can read this event on its next wake after retry.
        return if e.is::<crate::claude_auth::Paused>() { Ok(()) } else { Err(e) };
    }
    // What the agenda reads.
    let mut values: Vec<(&str, String)> = Vec::new();
    let reason = if matched.is_empty() { "you wrote to it".to_owned() } else { matched.join(", ") };
    values.push(("reason", reason.clone()));
    let mut input_shown = String::new();
    let mut weekly_notes = None;
    match d.name.as_str() {
        "improve" => {
            let groups = signal_groups(st, d.threshold.max(1)).await?;
            if groups.is_empty() && message.is_none() {
                if existing.is_some() {
                    skip(st, name, key).await;
                }
                return Ok(());
            }
            let text = groups.iter().map(|(k, n, sample)| format!("- {n}× {k}\n  e.g. {sample}")).collect::<Vec<_>>().join("\n");
            input_shown = text.clone();
            values.push(("signals", text));
        }
        RETRO_WEEKLY if weekly_realm.is_some() => {
            let text = week_findings(st, &realm).await?;
            let (notes, presented) = notes_text(st, &realm, None).await;
            // A realm with notes can review them even in a quiet week.
            if text.is_empty() && presented.is_empty() && message.is_none() && !forced.iter().any(|f| f == "now") {
                return Ok(());
            }
            input_shown = text.clone();
            values.push(("findings", if text.is_empty() { "(nothing this week)".into() } else { text }));
            values.push(("notes", notes));
            weekly_notes = Some(presented);
        }
        _ => {}
    }
    let s = state_for(st, &d, key, &realm, watched.as_ref()).await?;
    if weekly_notes.is_some() {
        let session_realm = crate::realms::of_session(st, &s.session_id).await?;
        anyhow::ensure!(
            s.realm == realm && session_realm.as_deref() == Some(realm.as_str()),
            "the weekly watcher session is not in its report's realm"
        );
    }
    let mut diff = String::new();
    if let Some(w) = &watched {
        // Wake reasons and the cursor describe the raw audit stream. The
        // new model context describes only the surviving conversation;
        // even a rewind beyond this window can withdraw text inside it.
        let from = position.max(w.last_seq - WINDOW).max(0) as u64;
        let through = events.last().map_or(w.last_seq.max(0) as u64, |e| e.seq);
        let dig = current_digest(st, &w.id, from, through).await?;
        input_shown = dig.clone();
        values.push(("digest", if dig.is_empty() { "(nothing new)".into() } else { dig }));
        values.push(("title", w.title.clone()));
        values.push((
            "labels",
            w.user_labels().into_iter().chain(w.all_labels()).collect::<HashSet<_>>().into_iter().collect::<Vec<_>>().join(", "),
        ));
        values.push(("goal", goal(st, &w.id).await));
        values.push(("notes", notes_text(st, &w.realm, Some(&w.all_labels())).await.0));
        let standards = crate::memory::enforced_by(st, &w.realm, &d.name, &w.all_labels()).await?;
        values.push((
            "standards",
            if standards.is_empty() {
                "(none)".into()
            } else {
                standards.iter().map(|m| format!("- {}", m.text)).collect::<Vec<_>>().join("\n")
            },
        ));
        if d.outputs.iter().any(|o| o == "ledger") {
            values.push(("ledger", ledger_text(st, w).await));
        }
        if matched.iter().any(|m| m == "commit" || m == "edits") {
            diff = changes(st, w).await;
            values.push(("diff", if diff.is_empty() { "(none, or not readable)".into() } else { diff.clone() }));
        }
    }
    values.push(("memory", if s.memory.is_empty() { "(none yet)".into() } else { s.memory.clone() }));
    let agenda = crate::prompts::get(st, &d.agenda, &realm).await;
    let pairs: Vec<(&str, &str)> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let mut prompt = api::prompts::fill(&agenda, &pairs);
    if let Some((_, contract)) = crate::project_contract::for_session(st, &s.session_id).await? {
        prompt.push_str("\n\n");
        prompt.push_str(&crate::project_contract::render(st, &realm, &contract).await);
    }
    if let Some(input) = message {
        prompt.push_str(&format!("\n\nMessage from {}: {}", input_source(input), input.text));
    }
    prompt.push_str("\n\n");
    prompt.push_str(&crate::prompts::get(st, "watch.answer", &realm).await);

    // The turn, in its session.
    let turn = (s.turn + 1) as u64;
    let shown_input = match message {
        Some(input) => input.text.clone(),
        None => {
            let mut t = format!("Woke on: {reason}");
            if !input_shown.is_empty() {
                t.push_str(&format!("\n\n{}", clip_end(&input_shown, 6000)));
            }
            if !diff.is_empty() {
                t.push_str(&format!("\n\nChanges:\n{}", clip_end(&diff, 3000)));
            }
            t
        }
    };
    let input = message.cloned().unwrap_or_else(|| c6_proto::UserMessage { text: shown_input, ..Default::default() });
    append(st, &s.session_id, vec![Kind::TurnStarted(c6_proto::TurnStarted { turn, ..Default::default() }), Kind::User(input)]).await?;
    let (connection, model) = match selected_model {
        Ok(m) => m,
        Err(e) => {
            end_turn(st, &s, turn, Some(format!("{e:#}"))).await?;
            return Err(e);
        }
    };
    let answer = ask(st, &realm, &d.name, &connection, &model, prompt).await;
    let (v, usage) = match answer {
        Ok(x) => x,
        Err(e) => {
            end_turn(st, &s, turn, Some(format!("{e:#}"))).await?;
            return Err(e);
        }
    };
    let tokens = (usage.input_tokens + usage.output_tokens) as i64;
    spend(st, &d.name, tokens).await;
    let findings: Vec<Value> = v["findings"].as_array().cloned().unwrap_or_default();
    let reply = v["reply"].as_str().unwrap_or("").trim().to_owned();
    let mut said = String::new();
    if !reply.is_empty() {
        said.push_str(&reply);
        said.push_str("\n\n");
    }
    if findings.is_empty() {
        said.push_str("Nothing to report.");
    } else {
        for f in &findings {
            said.push_str(&format!(
                "- **{}** ({}): {}\n",
                f["kind"].as_str().unwrap_or("finding"),
                f["severity"].as_str().unwrap_or("info"),
                f["text"].as_str().or(f["note"].as_str()).unwrap_or("")
            ));
        }
    }
    let seq = append(
        st,
        &s.session_id,
        vec![
            Kind::Assistant(c6_proto::AssistantMessage {
                turn,
                blocks: vec![c6_proto::ContentBlock { block: Some(content_block::Block::Text(said)), ..Default::default() }],
                stop_reason: "end_turn".into(),
            }),
            Kind::Usage(usage),
        ],
    )
    .await?;
    let mut notices = Vec::new();
    for f in &findings {
        match act(st, &d, &s, watched.as_ref(), seq as i64, f, weekly_notes.as_ref()).await {
            Ok(Some(n)) => notices.push(n),
            Ok(None) => {}
            Err(e) => notices.push(format!("couldn't act on a finding: {e:#}")),
        }
    }
    let mut kinds: Vec<Kind> = notices
        .into_iter()
        .map(|n| Kind::Notice(c6_proto::Notice { title: d.title.clone(), message: n, priority: "low".into(), quiet: true }))
        .collect();
    kinds.push(Kind::TurnEnded(c6_proto::TurnEnded { turn, reason: TurnEndReason::Completed as i32 }));
    append(st, &s.session_id, kinds).await?;
    let memory: String = v["memory"].as_str().map(|m| m.trim().chars().take(MEMORY_CHARS).collect()).unwrap_or(s.memory.clone());
    let new_position = watched.as_ref().map_or(s.position, |w| events.last().map_or(w.last_seq, |e| e.seq as i64));
    sqlx::query(
        "UPDATE watcher_state SET position = ?, memory = ?, wakes = wakes + 1, turn = ?, last_wake_at = ? WHERE watcher = ? AND key = ?",
    )
    .bind(new_position)
    .bind(&memory)
    .bind(turn as i64)
    .bind(now_ms())
    .bind(name)
    .bind(key)
    .execute(&st.store.pool)
    .await?;
    if matched.iter().any(|m| m == "session_end") {
        end(st, name, key, &s.session_id).await;
    }
    if d.name == "improve" {
        sqlx::query("UPDATE watch_signals SET reported = count WHERE count >= ?")
            .bind(d.threshold.max(1) as i64)
            .execute(&st.store.pool)
            .await?;
    }
    Ok(())
}

async fn current_digest(st: &HeadState, session_id: &str, after: u64, through: u64) -> anyhow::Result<String> {
    let events = st.store.effective_events(session_id).await?;
    let window: Vec<_> = events.into_iter().filter(|e| e.seq > after && e.seq <= through).take(WINDOW as usize).collect();
    Ok(digest(&window))
}

fn clip_end(s: &str, n: usize) -> String {
    if s.len() <= n {
        return s.to_owned();
    }
    let mut cut = s.len() - n;
    while !s.is_char_boundary(cut) {
        cut += 1;
    }
    format!("…{}", &s[cut..])
}

async fn end_turn(st: &HeadState, s: &State, turn: u64, error: Option<String>) -> anyhow::Result<()> {
    let mut kinds = Vec::new();
    if let Some(message) = error {
        kinds.push(Kind::Error(c6_proto::ErrorEvent { message }));
    }
    kinds.push(Kind::TurnEnded(c6_proto::TurnEnded { turn, reason: TurnEndReason::Error as i32 }));
    append(st, &s.session_id, kinds).await?;
    sqlx::query("UPDATE watcher_state SET turn = ? WHERE session_id = ?")
        .bind(turn as i64)
        .bind(&s.session_id)
        .execute(&st.store.pool)
        .await?;
    Ok(())
}

/// A per-session watcher ends with its session: archived with it.
async fn end(st: &HeadState, name: &str, key: &str, session_id: &str) {
    let _ = sqlx::query("UPDATE watcher_state SET ended_at = ? WHERE watcher = ? AND key = ?")
        .bind(now_ms())
        .bind(name)
        .bind(key)
        .execute(&st.store.pool)
        .await;
    let _ = sqlx::query("UPDATE sessions SET archived = 1 WHERE id = ?").bind(session_id).execute(&st.store.pool).await;
    st.registry.bump();
}

/// The work a session serves, as its goal.
async fn goal(st: &HeadState, session_id: &str) -> String {
    let ids = crate::work::holding(st, &format!("session:{session_id}")).await.unwrap_or_default();
    let mut out = Vec::new();
    for id in ids {
        if let Some((title, done_when)) = crate::work::title_and_goal(st, &id).await {
            out.push(if done_when.is_empty() { title } else { format!("{title} (done when: {done_when})") });
        }
    }
    if out.is_empty() { "(not said)".into() } else { out.join("; ") }
}

/// The memory notes sessions here get, with who wrote each (for lessons not
/// to repeat them, and the weekly roll-up to find stale ones).
async fn notes_text(st: &HeadState, realm: &str, labels: Option<&[String]>) -> (String, HashMap<String, String>) {
    let rows = sqlx::query(
        "SELECT id, fields, created_by FROM records WHERE collection = 'memory' AND realm = ? ORDER BY updated_at DESC LIMIT 200",
    )
    .bind(realm)
    .fetch_all(&st.store.pool)
    .await
    .unwrap_or_default();
    let mut out = Vec::new();
    let mut presented = HashMap::new();
    for r in rows {
        let f: Value = serde_json::from_str(&r.get::<String, _>("fields")).unwrap_or(Value::Null);
        let scope = f["scope"].as_str().unwrap_or("");
        if let Some(l) = labels
            && !scope.is_empty()
            && !api::labels::label_matches(scope, l)
        {
            continue;
        }
        let id: String = r.get("id");
        let text = f["text"].as_str().unwrap_or("");
        out.push(format!(
            "- [{id}] ({}; by {}) {text}",
            if scope.is_empty() { "every session" } else { scope },
            r.get::<String, _>("created_by"),
        ));
        if labels.is_none() {
            presented.insert(id, text.to_owned());
        }
    }
    (if out.is_empty() { "(none)".into() } else { out.join("\n") }, presented)
}

/// A session's uncommitted changes, from its worker (empty when it can't
/// be read).
async fn changes(st: &HeadState, w: &SessionRow) -> String {
    let Ok(worker) = w.worker_id.parse::<c6_core::WorkerId>() else { return String::new() };
    if w.cwd.is_empty() || st.registry.get(worker).is_none() {
        return String::new();
    }
    match st.registry.call(worker, "git.diff", json!({"path": w.cwd}), std::time::Duration::from_secs(20)).await {
        Ok(v) => v["diff"].as_str().map(|d| clip_end(d, DIFF_CHARS)).unwrap_or_default(),
        Err(_) => String::new(),
    }
}

// --- Acting on findings ------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn record(
    st: &HeadState,
    d: &WatcherDef,
    s: &State,
    watched: Option<&SessionRow>,
    seq: i64,
    f: &Value,
    kind: &str,
    done: &str,
    reference: &str,
) -> anyhow::Result<i64> {
    let text = f["text"].as_str().or(f["note"].as_str()).unwrap_or("").trim().chars().take(2000).collect::<String>();
    let severity = f["severity"].as_str().filter(|x| api::watchers::SEVERITIES.contains(x)).unwrap_or("info");
    let id = sqlx::query(
        "INSERT INTO watcher_findings (watcher, realm, watched, session_id, seq, severity, kind, text, done, ref, at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&d.name)
    .bind(&s.realm)
    .bind(watched.map(|w| w.id.as_str()).unwrap_or(""))
    .bind(&s.session_id)
    .bind(seq)
    .bind(severity)
    .bind(kind)
    .bind(&text)
    .bind(done)
    .bind(reference)
    .bind(now_ms())
    .execute(&st.store.pool)
    .await?
    .last_insert_rowid();
    st.registry.bump();
    Ok(id)
}

async fn set_done(st: &HeadState, id: i64, done: &str, reference: &str) {
    let _ = sqlx::query("UPDATE watcher_findings SET done = ?, ref = ? WHERE id = ?")
        .bind(done)
        .bind(reference)
        .bind(id)
        .execute(&st.store.pool)
        .await;
}

/// Notes this watcher sent this session in the last hour.
async fn sent_lately(st: &HeadState, watcher: &str, watched: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM watcher_findings WHERE watcher = ? AND watched = ? AND done = 'sent' AND at > ?")
        .bind(watcher)
        .bind(watched)
        .bind(now_ms() - 3_600_000)
        .fetch_one(&st.store.pool)
        .await
        .unwrap_or(0)
}

/// Does what a finding asks, as far as the watcher may. What happened, for
/// its transcript.
async fn act(
    st: &HeadState,
    d: &WatcherDef,
    s: &State,
    watched: Option<&SessionRow>,
    seq: i64,
    f: &Value,
    weekly_notes: Option<&HashMap<String, String>>,
) -> anyhow::Result<Option<String>> {
    let kind = f["kind"].as_str().unwrap_or("note").to_owned();
    let may = |o: &str| d.outputs.iter().any(|x| x == o);
    let severity = f["severity"].as_str().unwrap_or("info");
    let text = f["text"].as_str().unwrap_or("").trim().to_owned();
    match kind.as_str() {
        "note" | "issue" => {
            let note = f["note"].as_str().filter(|n| !n.trim().is_empty()).unwrap_or(&text).trim().to_owned();
            let Some(w) = watched else {
                record(st, d, s, None, seq, f, &kind, "noted", "").await?;
                return Ok(None);
            };
            let id = record(st, d, s, Some(w), seq, f, &kind, "marked", "").await?;
            let wants = may("note") && !d.to_you && severity_rank(severity) >= severity_rank(&d.note_severity);
            if !wants {
                return Ok(Some(if may("mark") { format!("Marked the session: {note}") } else { format!("Noted: {note}") }));
            }
            if sent_lately(st, &d.name, &w.id).await >= d.notes_per_hour as i64 {
                set_done(st, id, "over limit", "").await;
                return Ok(Some(format!("Not sent (already {} notes this hour); marked: {note}", d.notes_per_hour)));
            }
            let from_title = format!("{} (watcher)", if d.title.is_empty() { &d.name } else { &d.title });
            match crate::sessions::message_from_watcher(st, &w.id, &note, &s.session_id, &from_title).await {
                Ok(_) => {
                    set_done(st, id, "sent", &format!("session:{}", w.id)).await;
                    Ok(Some(format!("Told the agent: {note}")))
                }
                Err(e) => Ok(Some(format!("Couldn't tell the agent ({e:#}); marked: {note}"))),
            }
        }
        "lesson" if may("lesson") => {
            let note = f["note"].as_str().unwrap_or("").trim().to_owned();
            if note.is_empty() {
                return Ok(None);
            }
            let scope = f["scope"].as_str().unwrap_or("").trim().to_owned();
            // Scoped to one repo or one worker: applied, and in the weekly
            // roll-up to undo; wider ones ask you.
            let narrow = (scope.starts_with("repo:") || scope.starts_with("worker:")) && !scope.contains(char::is_whitespace);
            let f2 = json!({"severity": severity, "text": format!("{note} ({})", if scope.is_empty() { "every session".into() } else { scope.clone() })});
            if narrow {
                let m = crate::memory::put_as(
                    st,
                    api::Memory { scope: scope.clone(), text: note.clone(), ..Default::default() },
                    &s.realm,
                    &format!("watcher:{}", d.name),
                )
                .await?;
                record(st, d, s, watched, seq, &f2, "lesson", "applied", &format!("memory:{}", m.id)).await?;
                return Ok(Some(format!("Remembered for {scope}: {note}")));
            }
            let id = record(st, d, s, watched, seq, &f2, "lesson", "asked", "").await?;
            let dec =
                ask_you(st, s, id, lesson_case(&scope, &note, text, &d.title), json!({"what": "lesson", "scope": scope, "note": note}))
                    .await?;
            set_done(st, id, "asked", &format!("decision:{dec}")).await;
            Ok(Some(format!("Asked you about a memory note (decision {dec}): {note}")))
        }
        "directive" if may("directive") => {
            let directive = f["directive"].as_str().unwrap_or(&text).trim().to_owned();
            let scope = f["scope"].as_str().unwrap_or("").trim().to_owned();
            let checkable = watched.is_some() && f["checkable"].as_bool() == Some(true);
            let id = record(st, d, s, watched, seq, f, "directive", "asked", "").await?;
            let dec = ask_you(
                st,
                s,
                id,
                directive_case(&scope, &directive, &text, watched.is_some(), checkable),
                json!({"what": "directive", "directive": directive, "scope": scope, "checkable": checkable,
                       "audit": f["audit"].as_str().unwrap_or(""), "watched": watched.map(|w| w.id.clone())}),
            )
            .await?;
            set_done(st, id, "asked", &format!("decision:{dec}")).await;
            Ok(Some(format!("Asked you how far to take a directive (decision {dec})")))
        }
        "card" if may("card") => {
            let (title, prompt) = (f["title"].as_str().unwrap_or("").trim(), f["prompt"].as_str().unwrap_or("").trim());
            if title.is_empty() || prompt.is_empty() {
                return Ok(None);
            }
            let source = match watched {
                Some(w) => w.id.clone(),
                None => card_source(st, &s.realm).await.unwrap_or_else(|| s.session_id.clone()),
            };
            let params = json!({"title": title, "why": f["why"].as_str().unwrap_or(&text), "prompt": prompt});
            let v = crate::decisions::task_card(st, &source, "task_propose", &params).await?;
            record(
                st,
                d,
                s,
                watched,
                seq,
                &json!({"severity": severity, "text": title}),
                "card",
                "carded",
                &format!("decision:{}", v["id"]),
            )
            .await?;
            Ok(Some(format!("Proposed a task card: {title}")))
        }
        "change" if may("change") => {
            let what = f["what"].as_str().unwrap_or("setting").to_owned();
            let change = f["change"].as_str().unwrap_or(&text).trim().to_owned();
            let retire = if let ("memory", Some(note)) = (what.as_str(), f["id"].as_str())
                && weekly_notes.is_none_or(|presented| presented.contains_key(note))
                && memory_in_realm(st, &s.realm, note).await?
            {
                Some(note)
            } else {
                None
            };
            if weekly_notes.is_some() && what == "memory" && retire.is_none() {
                return Ok(None);
            }
            let id =
                record(st, d, s, watched, seq, &json!({"severity": severity, "text": format!("{what}: {change}")}), "change", "asked", "")
                    .await?;
            let mut case = change_case(&what, &change, &text, &d.title, retire.is_some());
            let mut context = json!({"what": "change", "kind": what, "change": change, "retire": retire});
            if let Some(id) = retire
                && let Some(note) = weekly_notes.and_then(|presented| presented.get(id))
            {
                case.details = format!("Memory note `{id}` in this realm:\n\n> {}\n\n{text}", note.replace('\n', "\n> "));
                context["weekly_retirement"] = json!(true);
            }
            let dec = ask_you(st, s, id, case, context).await?;
            set_done(st, id, "asked", &format!("decision:{dec}")).await;
            Ok(Some(format!("Asked you about a change (decision {dec})")))
        }
        "ledger" if may("ledger") => {
            let entry = f["entry"].as_str().unwrap_or(&text).trim().to_owned();
            if entry.is_empty() {
                return Ok(None);
            }
            let Some(w) = watched else { return Ok(None) };
            let doc = ledger_doc(st, w).await?;
            let batch: api::docs::DocBatch = serde_json::from_value(json!({"ops": [{"op": "insert", "markdown": format!("- {entry}")}]}))?;
            crate::docs::apply(st, &w.realm, &doc, &batch, &format!("watcher:{}", d.name), None).await?;
            record(st, d, s, watched, seq, &json!({"severity": "info", "text": entry}), "ledger", "ledger", &format!("doc:{doc}")).await?;
            Ok(Some(format!("Added to the decisions ledger: {entry}")))
        }
        "doc" if may("doc") => {
            let markdown = f["doc"].as_str().unwrap_or("").trim().to_owned();
            if markdown.is_empty() {
                return Ok(None);
            }
            let title = f["title"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{} — {}", d.title, chrono::Utc::now().format("%Y-%m-%d")));
            if weekly_notes.is_some() && s.realm == crate::realms::ROOT {
                // Root has no document store. Do not put its report in home.
                let report = json!({"severity": "info", "text": format!("{title}\n\n{markdown}")});
                record(st, d, s, watched, seq, &report, "doc", "noted", "").await?;
                return Ok(Some(format!("Recorded \"{title}\" as a root finding")));
            }
            let n = api::docs::DocNew { kind: "doc".into(), title: title.clone(), markdown, ..Default::default() };
            // Root keeps no documents: a watcher over everything writes in home.
            let realm = if s.realm == crate::realms::ROOT { crate::realms::HOME } else { s.realm.as_str() };
            let (doc, _) = crate::docs::create(st, realm, &n, &format!("watcher:{}", d.name)).await?;
            record(st, d, s, watched, seq, &json!({"severity": "info", "text": title}), "doc", "doc", &format!("doc:{}", doc.summary.id))
                .await?;
            Ok(Some(format!("Wrote \"{title}\"")))
        }
        "risky" => {
            record(st, d, s, watched, seq, f, "risky", "asked", "").await?;
            Ok(None)
        }
        _ => {
            record(st, d, s, watched, seq, f, &kind, "noted", "").await?;
            Ok(None)
        }
    }
}

/// The session a card about carbon6 starts from: the newest one in a
/// carbon6 checkout, if any.
async fn card_source(st: &HeadState, realm: &str) -> Option<String> {
    let rows = st.store.sessions(Some(realm), 200).await.ok()?;
    rows.into_iter()
        .find(|r| !r.incognito && !is_watcher(r) && r.all_labels().iter().any(|l| l.starts_with("repo:") && l.ends_with("/carbon6")))
        .map(|r| r.id)
}

const AGREE_IN_SETTINGS: &str = "Agree (I'll change it in Settings)";
const RETIRE_MEMORY: &str = "Retire memory note";

struct ReviewCase {
    title: String,
    situation: String,
    impact: &'static str,
    details: String,
    options: Vec<(&'static str, &'static str)>,
    recommendation: (&'static str, &'static str),
}

fn lesson_case(scope: &str, note: &str, details: String, watcher: &str) -> ReviewCase {
    ReviewCase {
        title: format!("Remember this for {}?", if scope.is_empty() { "every session" } else { scope }),
        situation: format!("{watcher} found a lesson worth keeping:\n\n> {note}"),
        impact: "Future sessions in this scope will receive the note as guidance.",
        details,
        options: vec![("Allow", "Adds the memory note."), ("Not this", "Does not add the note.")],
        recommendation: ("Allow", "The watcher found a lesson that could help future sessions in this scope."),
    }
}

fn directive_case(scope: &str, directive: &str, text: &str, watched: bool, checkable: bool) -> ReviewCase {
    let mut options = vec![("Here only", "Does not create a task or a standing standard.")];
    if watched {
        options.push(("Audit now", "Proposes a task card to check for this in the codebase; does not start it."));
    }
    options.push((
        "From now on",
        if watched && checkable {
            "Saves a standing review standard and proposes a task card to add an automatic check."
        } else {
            "Saves a standing standard for the review watcher to check."
        },
    ));
    ReviewCase {
        title: "Should this instruction apply beyond this session?".into(),
        situation: format!("You asked for this in one place:\n\n> {directive}"),
        impact: if scope.is_empty() {
            "A standing standard would guide review for every session."
        } else {
            "A standing standard would guide review for sessions in the scope below."
        },
        details: format!("Scope: {}.\n\n{text}", if scope.is_empty() { "every session" } else { scope }),
        options,
        recommendation: ("Here only", "The instruction was given for one session; wider use needs an explicit choice."),
    }
}

fn change_case(what: &str, change: &str, evidence: &str, watcher: &str, retire: bool) -> ReviewCase {
    let (title, impact, label, does, why) = if retire {
        (
            "Retire this memory note?".into(),
            "Future sessions will no longer receive this note as guidance.",
            RETIRE_MEMORY,
            "Deletes the named memory note.",
            "The watcher marked the note as no longer useful.",
        )
    } else {
        let does = match what {
            "policy" => "Records agreement only. Edit the policy separately in [Settings → Policies](/settings/rules).",
            "routing" | "routing rule" => {
                "Records agreement only. Edit the route separately in [Settings → Model routing](/settings/routing)."
            }
            "prompt" => "Records agreement only. Edit the prompt separately in [Settings → Prompts](/settings/prompts).",
            "memory" => "Records agreement only. Edit the note separately in [Settings → Memory](/settings/memory).",
            _ => "Records agreement only. Does not change [Settings](/settings).",
        };
        (
            "Agree with this proposed change?".into(),
            "Agreement is recorded here; the change must be made separately in [Settings](/settings).",
            AGREE_IN_SETTINGS,
            does,
            "Review the proposed change first; agreement records support without applying it.",
        )
    };
    ReviewCase {
        title,
        situation: format!("{watcher} proposed a change to {what}:\n\n> {change}"),
        impact,
        details: evidence.to_owned(),
        options: vec![(label, does), ("Not this", "Declines the proposal; nothing changes.")],
        recommendation: (label, why),
    }
}

impl ReviewCase {
    fn presentation(&self, options: &[api::DecisionOption]) -> api::DecisionPresentation {
        let (option, why) = self.recommendation;
        api::DecisionPresentation {
            question: self.title.clone(),
            situation: self.situation.clone(),
            impact: self.impact.into(),
            options: options
                .iter()
                .map(|o| api::DecisionPresentationOption { label: o.label.clone(), does: o.does.clone(), ..Default::default() })
                .collect(),
            recommendation: Some(api::DecisionRecommendation {
                option: Some(option.into()),
                why: why.into(),
                confidence: api::DecisionConfidence::Medium,
            }),
            default_if_unanswered: "No change is made.".into(),
            details: self.details.clone(),
            ..Default::default()
        }
    }
}

/// Propose a revision of an open legacy `watch:` card. No answers, writes or
/// watcher actions occur here. Keep the source, context and original document;
/// every bound option stays byte-for-byte intact; only its presentation is revised.
pub(crate) fn backfill_card(d: &api::Decision) -> Option<api::DecisionIn> {
    if d.kind != "approve" || d.state != "open" || d.answer.is_some() || d.answered_at.is_some() || d.presentation.is_some() {
        return None;
    }
    // Historical watcher cards have neither a deadline nor a default. Do not
    // implicitly move a default action to a new label if an odd row does.
    if d.deadline.is_some() || d.default_answer.is_some() {
        return None;
    }
    let c = &d.context;
    let what = c["what"].as_str()?;
    let scope = c["scope"].as_str().unwrap_or("");
    let old = format!("**Original card title**\n\n{}\n\n**Original card document**\n\n{}", d.title, d.document);
    let watched = c["watched"].is_string();
    let case = match what {
        "lesson" => lesson_case(scope, c["note"].as_str()?, old, "A watcher"),
        "directive" => directive_case(scope, c["directive"].as_str()?, &old, watched, c["checkable"].as_bool() == Some(true)),
        "change" => change_case(c["kind"].as_str().unwrap_or("setting"), c["change"].as_str()?, &old, "A watcher", c["retire"].is_string()),
        _ => return None,
    };
    let display_options = d
        .options
        .iter()
        .map(|o| {
            let label = if what == "change" && o.label == "Allow" { case.recommendation.0 } else { o.label.as_str() };
            let does = if what == "directive" && !watched && label == "Audit now" {
                // Older cards offered this even without the source needed to
                // create a task. Keep the historical action (no task) honest.
                "No audit task can be proposed because this card has no source session."
            } else {
                case.options.iter().find_map(|&(offered, does)| (offered == label).then_some(does))?
            };
            Some(api::DecisionOption { label: o.label.clone(), does: does.into() })
        })
        .collect::<Option<Vec<_>>>()?;
    let recommended = if what == "change" { "Allow" } else { case.recommendation.0 };
    if !d.options.iter().any(|o| o.label == recommended) {
        return None;
    }
    let mut presentation = case.presentation(&display_options);
    presentation.recommendation.as_mut()?.option = Some(recommended.into());
    presentation.rewritten = true;
    let mut revised = crate::decision_clarity::legacy_input(d);
    revised.title = case.title;
    revised.presentation = Some(presentation);
    Some(revised)
}

async fn memory_in_realm(st: &HeadState, realm: &str, id: &str) -> anyhow::Result<bool> {
    Ok(sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM records WHERE collection = ? AND realm = ? AND id = ?)")
        .bind(crate::lists::MEMORY)
        .bind(realm)
        .bind(id)
        .fetch_one(&st.store.pool)
        .await?)
}

async fn ask_you(st: &HeadState, s: &State, finding: i64, case: ReviewCase, context: Value) -> anyhow::Result<i64> {
    let mut context = context;
    context["finding"] = json!(finding);
    context["watcher_session"] = json!(s.session_id);
    let options = case.options.iter().map(|&(l, does)| api::DecisionOption { label: l.into(), does: does.into() }).collect::<Vec<_>>();
    let presentation = case.presentation(&options);
    let d = api::DecisionIn {
        kind: "approve".into(),
        title: case.title,
        document: format!("{}\n\n{}\n\n{}", case.situation, case.impact, case.details),
        presentation: Some(presentation),
        context,
        source: format!("session:{}", s.session_id),
        group: "Watchers".into(),
        options,
        ..Default::default()
    };
    Ok(crate::decisions::open(st, &d, &s.realm, &format!("watch:{finding}:{}", uuid::Uuid::now_v7())).await?.id)
}

/// Your answer to a watcher's card (`watch:…`).
pub async fn decided(st: &HeadState, d: &api::Decision, option: Option<&str>, by_user: bool) -> anyhow::Result<()> {
    let c = &d.context;
    let finding = c["finding"].as_i64().unwrap_or(0);
    let realm = d.realm.clone();
    let mut done = format!("you: {}", option.unwrap_or("dismissed"));
    match (c["what"].as_str(), option) {
        (Some("lesson"), Some("Allow")) => {
            let m = crate::memory::put_as(
                st,
                api::Memory {
                    scope: c["scope"].as_str().unwrap_or("").into(),
                    text: c["note"].as_str().unwrap_or("").into(),
                    ..Default::default()
                },
                &realm,
                "you",
            )
            .await?;
            done = "applied".into();
            set_done(st, finding, &done, &format!("memory:{}", m.id)).await;
            return Ok(());
        }
        (Some("directive"), Some("Audit now")) => {
            let directive = c["directive"].as_str().unwrap_or("");
            let audit = c["audit"].as_str().filter(|a| !a.trim().is_empty()).map(str::to_owned).unwrap_or_else(|| {
                format!("Check the codebase for this quality, consistently, and report or fix what falls short: {directive}")
            });
            if let Some(source) = c["watched"].as_str() {
                crate::decisions::task_card(st, source, "task_propose", &json!({"title": format!("Audit: {}", directive.chars().take(80).collect::<String>()), "why": "You asked for this in one place; it may hold more widely.", "prompt": audit})).await?;
                done = "carded".into();
            } else {
                // Some older decisions offered Audit even without a source.
                done = "no audit task: no source session".into();
            }
        }
        (Some("directive"), Some("From now on")) => {
            let directive = c["directive"].as_str().unwrap_or("").to_owned();
            let scope = c["scope"].as_str().unwrap_or("").to_owned();
            let m = crate::memory::put_as(
                st,
                api::Memory { scope: scope.clone(), text: directive.clone(), enforced_by: "review".into(), ..Default::default() },
                &realm,
                "you",
            )
            .await?;
            if c["checkable"].as_bool() == Some(true)
                && let Some(source) = c["watched"].as_str()
            {
                crate::decisions::task_card(
                    st,
                    source,
                    "task_propose",
                    &json!({"title": format!("Add a check for: {}", directive.chars().take(80).collect::<String>()),
                            "why": "A standard you set; a mechanical check is cheaper and surer than review.",
                            "prompt": format!("Add a mechanical check (a lint rule, a test or a CI step) that enforces this standard across the codebase, and fix what it finds: {directive}")}),
                )
                .await?;
            }
            done = "standard".into();
            set_done(st, finding, &done, &format!("memory:{}", m.id)).await;
            return Ok(());
        }
        // `Allow` remains accepted for already-open cards using the old label.
        (Some("change"), Some(RETIRE_MEMORY | "Allow")) if c["retire"].is_string() => {
            if c["weekly_retirement"].as_bool() == Some(true) && !by_user {
                return Err(crate::forbidden("only the user may approve a weekly memory retirement"));
            }
            let id = c["retire"].as_str().unwrap_or_default();
            crate::memory::delete_in_realm(st, id, &realm).await?;
            done = "retired".into();
        }
        (Some("change"), Some(AGREE_IN_SETTINGS | "Allow")) => {
            done = "agreed".into();
        }
        _ => {}
    }
    set_done(st, finding, &done, "").await;
    Ok(())
}

// --- The decisions ledger ------------------------------------------------------

/// The ledger document for a session's project (else its realm).
async fn ledger_doc(st: &HeadState, w: &SessionRow) -> anyhow::Result<String> {
    let project = project_of(st, &w.id).await;
    let key = format!("ledger:{}", project.clone().unwrap_or_else(|| w.realm.clone()));
    if let Some(id) = sqlx::query_scalar::<_, String>("SELECT memory FROM watcher_state WHERE watcher = 'consistency' AND key = ?")
        .bind(&key)
        .fetch_optional(&st.store.pool)
        .await?
        && crate::docs::title_of(st, &w.realm, &id).await.is_some()
    {
        return Ok(id);
    }
    let title = match &project {
        Some(p) => {
            format!("Decisions ledger · {}", crate::projects::load(st, p).await.ok().flatten().map(|r| r.fields.title).unwrap_or_default())
        }
        None => "Decisions ledger".into(),
    };
    let n = api::docs::DocNew {
        kind: "doc".into(),
        title,
        markdown: "Decisions sessions made (names, APIs, conventions, choices), kept by the consistency watcher (docs/watchers.md §5).\n"
            .into(),
        ..Default::default()
    };
    let (doc, _) = crate::docs::create(st, &w.realm, &n, "watcher:consistency").await?;
    if let Some(p) = &project
        && let Ok(Some(row)) = crate::projects::load(st, p).await
    {
        let _ = crate::projects::add_doc_in(
            st,
            &row,
            &api::projects::ProjectDocIn { doc: doc.summary.id.clone(), role: "notes".into() },
            "watcher:consistency",
        )
        .await;
    }
    sqlx::query("INSERT OR REPLACE INTO watcher_state (watcher, key, realm, session_id, memory) VALUES ('consistency', ?, ?, '', ?)")
        .bind(&key)
        .bind(&w.realm)
        .bind(&doc.summary.id)
        .execute(&st.store.pool)
        .await?;
    Ok(doc.summary.id)
}

async fn project_of(st: &HeadState, session_id: &str) -> Option<String> {
    for w in crate::work::holding(st, &format!("session:{session_id}")).await.unwrap_or_default() {
        if let Some(p) = crate::work::project_of(st, &w).await {
            return Some(p);
        }
    }
    crate::projects::of_session(st, session_id).await
}

async fn ledger_text(st: &HeadState, w: &SessionRow) -> String {
    let Ok(doc) = ledger_doc(st, w).await else { return "(none yet)".into() };
    let q: api::docs::DocRead = serde_json::from_value(json!({"view": "markdown"})).unwrap_or_default();
    match crate::docs::read(st, &w.realm, &doc, &q).await {
        Ok(v) => clip_end(v["markdown"].as_str().unwrap_or(""), 8000),
        Err(_) => "(none yet)".into(),
    }
}

// --- The weekly roll-up ------------------------------------------------------

async fn week_findings(st: &HeadState, realm: &str) -> anyhow::Result<String> {
    let rows = sqlx::query(
        "SELECT watcher, severity, kind, text, done FROM watcher_findings WHERE realm = ? AND at > ? AND watcher != ? ORDER BY at",
    )
    .bind(realm)
    .bind(now_ms() - WEEK_MS)
    .bind(RETRO_WEEKLY)
    .fetch_all(&st.store.pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| {
            format!(
                "- {} · {} {} ({}): {}",
                r.get::<String, _>("watcher"),
                r.get::<String, _>("kind"),
                r.get::<String, _>("severity"),
                r.get::<String, _>("done"),
                r.get::<String, _>("text")
            )
        })
        .collect::<Vec<_>>()
        .join("\n"))
}

/// The roll-up runs where there is something to review: notes or recent
/// findings. A realm id from a finding is not a substitute for a live realm.
async fn weekly_keys(st: &HeadState) -> anyhow::Result<Vec<String>> {
    let realms: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM realms WHERE id IN (SELECT realm FROM records WHERE collection = ? \
         UNION SELECT realm FROM watcher_findings WHERE at > ? AND watcher != ?) ORDER BY id",
    )
    .bind(crate::lists::MEMORY)
    .bind(now_ms() - WEEK_MS)
    .bind(RETRO_WEEKLY)
    .fetch_all(&st.store.pool)
    .await?;
    Ok(realms
        .into_iter()
        .map(|realm| if realm == crate::realms::ROOT { "*".into() } else { format!("{WEEKLY_REALM_PREFIX}{realm}") })
        .collect())
}

// --- carbon6's own failures --------------------------------------------------

const CARBON6_TOOLS: [&str; 12] = [
    "carbon6",
    "Carbon6",
    "work",
    "Work",
    "doc",
    "app_call",
    "AppCall",
    "template_start",
    "TemplateStart",
    "message_session",
    "MessageSession",
    "Carbon6Api",
];

fn carbon6_tool(name: &str) -> bool {
    name.starts_with("mcp__carbon6__") || CARBON6_TOOLS.contains(&name)
}

/// A failure's key: its source and message with ids, numbers and quoted
/// values taken out, so the same failure counts as one.
fn signal_key(source: &str, message: &str) -> String {
    static IDS: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r#"[0-9a-fA-F]{8}-[0-9a-fA-F-]{27,}|\b[0-9a-f]{12,}\b|"[^"]{0,80}"|\d+"#).unwrap());
    let m: String = message.trim().chars().take(240).collect();
    format!("{source}: {}", IDS.replace_all(&m, "#"))
}

/// One of carbon6's failures: a warning or error in its log, a crash the
/// web UI reported, a call to its tools that failed.
pub async fn signal(st: &HeadState, source: &str, message: &str) {
    if message.trim().is_empty() {
        return;
    }
    let key = signal_key(source, message);
    let now = now_ms();
    let sample: String = message.trim().chars().take(600).collect();
    let _ = sqlx::query(
        "INSERT INTO watch_signals (key, source, sample, count, first_at, last_at) VALUES (?, ?, ?, 1, ?, ?) \
         ON CONFLICT(key) DO UPDATE SET count = count + 1, last_at = excluded.last_at, sample = excluded.sample",
    )
    .bind(&key)
    .bind(source)
    .bind(&sample)
    .bind(now)
    .bind(now)
    .execute(&st.store.pool)
    .await;
}

/// Log lines the head's tracing layer caught, until a head takes them in.
static LOGGED: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// A tracing layer that keeps the head's warnings and errors for the
/// improvement watcher (none of it calls a model).
pub struct SignalLayer;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for SignalLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let level = *event.metadata().level();
        if level > tracing::Level::WARN || !event.metadata().target().starts_with("c6") {
            return;
        }
        struct Msg(String);
        impl tracing::field::Visit for Msg {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                } else if self.0.len() < 400 {
                    self.0.push_str(&format!(" {}={value:?}", field.name()));
                }
            }
        }
        let mut m = Msg(String::new());
        event.record(&mut m);
        let mut logged = LOGGED.lock().unwrap();
        if logged.len() < 2000 {
            logged.push((event.metadata().target().to_owned(), m.0));
        }
    }
}

async fn take_logged(st: &HeadState) {
    let lines = std::mem::take(&mut *LOGGED.lock().unwrap());
    for (target, message) in lines {
        signal(st, "log", &format!("{target}: {message}")).await;
    }
}

/// Failures that happened at least `threshold` times and grew since they
/// were last given to the watcher: (key, count, a sample).
async fn signal_groups(st: &HeadState, threshold: u32) -> anyhow::Result<Vec<(String, i64, String)>> {
    take_logged(st).await;
    let rows =
        sqlx::query("SELECT key, count, sample FROM watch_signals WHERE count >= ? AND count > reported ORDER BY count DESC LIMIT 30")
            .bind(threshold as i64)
            .fetch_all(&st.store.pool)
            .await?;
    Ok(rows.iter().map(|r| (r.get("key"), r.get("count"), r.get("sample"))).collect())
}

// --- The guard -----------------------------------------------------------------

/// Whether a tool call a guard policy matched is risky (docs/watchers.md
/// §5.6): `Some(why)` if so. Without an enabled guard or a model, nothing
/// is judged risky here: the policy's pattern already matched, and the
/// worker asks you when the head can't answer.
pub async fn guard(st: &HeadState, session: &SessionRow, tool: &str, input: &str) -> anyhow::Result<Option<String>> {
    let Some(d) = def(st, "guard").await.filter(|d| d.enabled) else { return Ok(None) };
    if session.incognito {
        return Ok(Some("the guard cannot inspect an incognito session, so it asks you".into()));
    }
    if d.daily_tokens > 0 && spent(st, "guard").await >= d.daily_tokens as i64 {
        return Ok(Some("the guard is over its daily budget, so it asks you".into()));
    }
    let s = state_for(st, &d, "*", crate::realms::ROOT, None).await?;
    let agenda = crate::prompts::get(st, &d.agenda, &session.realm).await;
    let labels = session.all_labels().join(", ");
    let input: String = input.chars().take(4000).collect();
    let mut prompt = api::prompts::fill(
        &agenda,
        &[
            ("title", &session.title),
            ("labels", &labels),
            ("tool", tool),
            ("input", &input),
            ("memory", if s.memory.is_empty() { "(none)" } else { &s.memory }),
        ],
    );
    prompt.push_str("\n\n");
    prompt.push_str(&crate::prompts::get(st, "watch.answer", &session.realm).await);
    let turn = (s.turn + 1) as u64;
    append(
        st,
        &s.session_id,
        vec![
            Kind::TurnStarted(c6_proto::TurnStarted { turn, ..Default::default() }),
            Kind::User(c6_proto::UserMessage {
                text: format!("\"{}\" wants to run {tool}:\n{input}", session.title),
                ..Default::default()
            }),
        ],
    )
    .await?;
    sqlx::query("UPDATE watcher_state SET turn = ?, wakes = wakes + 1, last_wake_at = ? WHERE session_id = ?")
        .bind(turn as i64)
        .bind(now_ms())
        .bind(&s.session_id)
        .execute(&st.store.pool)
        .await?;
    let (connection, model) = model_for(st, &d, &session.realm, Some(session)).await?;
    let (v, usage) = match ask(st, &session.realm, "guard", &connection, &model, prompt).await {
        Ok(x) => x,
        Err(e) => {
            end_turn(st, &s, turn, Some(format!("{e:#}"))).await?;
            return Err(e);
        }
    };
    spend(st, "guard", (usage.input_tokens + usage.output_tokens) as i64).await;
    let risky = v["findings"].as_array().into_iter().flatten().find(|f| f["kind"] == "risky" || f["severity"] != "info").cloned();
    let said = match &risky {
        Some(f) => format!("Risky: {}", f["text"].as_str().unwrap_or("")),
        None => "Not risky: it runs.".into(),
    };
    let seq = append(
        st,
        &s.session_id,
        vec![
            Kind::Assistant(c6_proto::AssistantMessage {
                turn,
                blocks: vec![c6_proto::ContentBlock { block: Some(content_block::Block::Text(said)), ..Default::default() }],
                stop_reason: "end_turn".into(),
            }),
            Kind::Usage(usage),
            Kind::TurnEnded(c6_proto::TurnEnded { turn, reason: TurnEndReason::Completed as i32 }),
        ],
    )
    .await?;
    if let Some(f) = &risky {
        record(st, &d, &s, Some(session), seq as i64, f, "risky", "held", "").await?;
    }
    Ok(risky.map(|f| f["text"].as_str().unwrap_or("the guard judged it risky").to_owned()))
}

// --- The model -------------------------------------------------------------------

async fn ask(
    st: &HeadState,
    realm: &str,
    watcher: &str,
    connection: &str,
    model: &str,
    prompt: String,
) -> anyhow::Result<(Value, c6_proto::Usage)> {
    ask_json(st, realm, &format!("watcher {watcher}"), watcher, connection, model, prompt).await
}

/// One model call answered in JSON, shown on Activity as `what` (about
/// `about`): a watcher's wake, a goal's check.
pub(crate) async fn ask_json(
    st: &HeadState,
    realm: &str,
    what: &str,
    about: &str,
    connection: &str,
    model: &str,
    prompt: String,
) -> anyhow::Result<(Value, c6_proto::Usage)> {
    let req = ModelRequest {
        model: model.to_owned(),
        system: String::new(),
        messages: vec![Message { role: Role::User, blocks: vec![Block::Text(prompt)] }],
        tools: Vec::new(),
        // Room for a thinking model's reasoning before its answer.
        max_output_tokens: Some(8192),
        cache_key: None,
        effort: Some("low".into()),
        web_search: false,
        json: true,
    };
    let (msg, usage) = ask_message(st, realm, what, about, connection, &req).await?;
    let text: String = msg.blocks.iter().filter_map(|b| if let Block::Text(t) = b { Some(t.as_str()) } else { None }).collect();
    let v = json_of(&text).ok_or_else(|| anyhow::anyhow!("{model} gave no JSON: {}", text.chars().take(200).collect::<String>()))?;
    Ok((v, usage))
}

/// One bounded head model call, shared by JSON checks and card tool turns.
pub(crate) async fn ask_message(
    st: &HeadState,
    realm: &str,
    what: &str,
    about: &str,
    connection: &str,
    req: &ModelRequest,
) -> anyhow::Result<(Message, c6_proto::Usage)> {
    let origin = c6_llm::activity::Origin {
        what: what.to_owned(),
        about: about.to_owned(),
        connection: connection.to_owned(),
        realm: realm.to_owned(),
        via: String::new(),
    };
    let client = crate::pools::client(st, connection, realm, origin).await?;
    let mut stream = client.stream(req).await?;
    let mut acc = Accumulator::default();
    while let Some(ev) = stream.next().await {
        acc.push(&ev?);
    }
    let mut usage = c6_proto::Usage {
        model: req.model.clone(),
        input_tokens: acc.usage.input_tokens,
        output_tokens: acc.usage.output_tokens,
        cache_read_tokens: acc.usage.cache_read_tokens,
        cache_write_tokens: acc.usage.cache_write_tokens,
        reasoning_tokens: acc.usage.reasoning_tokens,
        ..Default::default()
    };
    if let Some(account) = acc.account.take() {
        usage.resolved_connection_id = account.resolved_connection_id;
        usage.resolved_connection_name = account.resolved_connection_name;
        usage.alias_connection_name = account.alias_connection_name;
    }
    let msg = acc.finish(true);
    Ok((msg, usage))
}

fn json_of(text: &str) -> Option<Value> {
    let (start, end) = (text.find('{')?, text.rfind('}')?);
    (start < end).then(|| serde_json::from_str(&text[start..=end]).ok()).flatten()
}

// --- Commands to a watcher's session -------------------------------------------

/// A command for one of the watchers' sessions (you wrote to it): a turn
/// with your message.
pub fn command(st: &HeadState, cmd: c6_proto::SessionCommand) {
    let Some(arc) = st.arc() else { return };
    tokio::spawn(async move {
        let Some(c6_proto::session_command::Kind::Input(input)) = cmd.kind else { return };
        let row: Option<(String, String)> = sqlx::query_as("SELECT watcher, key FROM watcher_state WHERE session_id = ?")
            .bind(&cmd.session_id)
            .fetch_optional(&arc.store.pool)
            .await
            .ok()
            .flatten();
        let Some((watcher, key)) = row else { return };
        poke(
            &arc,
            &watcher,
            &key,
            Vec::new(),
            Some(c6_proto::UserMessage {
                command_id: cmd.command_id,
                text: input.text,
                api_origin: input.api_origin,
                human_origin: input.human_origin,
                ..Default::default()
            }),
        );
    });
}

// --- API helpers -----------------------------------------------------------------

/// Wakes a watcher now: for a session (a per-session watcher), or its
/// whole scope. Returns once the wake is done.
pub async fn run_now(st: &HeadState, name: &str, session: Option<&str>) -> anyhow::Result<()> {
    let d = def(st, name).await.ok_or_else(|| not_found("no such watcher"))?;
    let keys = match (d.scope.as_str(), session) {
        ("session", Some(s)) => vec![s.to_owned()],
        ("session", None) => return Err(bad_request("this watcher follows sessions: say which")),
        _ if name == RETRO_WEEKLY => weekly_keys(st).await?,
        _ => vec!["*".to_owned()],
    };
    // Finish the other realms even if one cannot run (for example, no model
    // available there). Report the first failure back to the administrator.
    let mut failure = None;
    for key in keys {
        if st.store.is_incognito(&key) {
            return Err(bad_request("watchers cannot follow incognito sessions"));
        }
        if let Err(e) = wake(st, name, &key, &["now".to_owned()], None).await {
            let e = if e.downcast_ref::<crate::UserError>().is_some() { e } else { bad_request(format!("{e:#}")) };
            failure.get_or_insert(e);
        }
    }
    failure.map_or(Ok(()), Err)
}

pub async fn findings(st: &HeadState, q: &api::watchers::FindingsQuery, realm: Option<&str>) -> anyhow::Result<Vec<Finding>> {
    let rows = sqlx::query(
        "SELECT * FROM watcher_findings WHERE (? IS NULL OR watcher = ?) AND (? IS NULL OR watched = ?) AND (? IS NULL OR realm = ?) \
         ORDER BY id DESC LIMIT ?",
    )
    .bind(&q.watcher)
    .bind(&q.watcher)
    .bind(&q.session)
    .bind(&q.session)
    .bind(realm)
    .bind(realm)
    .bind(q.limit.unwrap_or(100).clamp(1, 500))
    .fetch_all(&st.store.pool)
    .await?;
    Ok(rows.iter().map(finding).collect())
}

fn finding(r: &sqlx::sqlite::SqliteRow) -> Finding {
    Finding {
        id: r.get("id"),
        watcher: r.get("watcher"),
        watched: r.get("watched"),
        session_id: r.get("session_id"),
        seq: r.get("seq"),
        severity: r.get("severity"),
        kind: r.get("kind"),
        text: r.get("text"),
        done: r.get("done"),
        reference: r.get("ref"),
        at: r.get("at"),
    }
}

/// Who watches a session, and what they found.
pub async fn of_session(st: &HeadState, session_id: &str) -> anyhow::Result<SessionWatch> {
    let watchers: Vec<(String, String)> = sqlx::query_as("SELECT watcher, session_id FROM watcher_state WHERE key = ? ORDER BY watcher")
        .bind(session_id)
        .fetch_all(&st.store.pool)
        .await?;
    let rows = sqlx::query("SELECT * FROM watcher_findings WHERE watched = ? ORDER BY id DESC LIMIT 50")
        .bind(session_id)
        .fetch_all(&st.store.pool)
        .await?;
    Ok(SessionWatch { watchers, findings: rows.iter().map(finding).collect() })
}

// --- Start, and the schedule ------------------------------------------------------

/// Never-woken watchers become due one period after the head first saw
/// them on, not on startup. Keep that time across restarts.
async fn first_on(st: &HeadState, name: &str) -> i64 {
    let key = format!("watchers.first_on.{name}");
    if let Some(t) = st.store.setting(&key).await.ok().flatten().and_then(|v| v.parse().ok()) {
        t
    } else {
        let t = now_ms();
        let _ = st.store.set_setting(&key, &t.to_string()).await;
        t
    }
}

/// Takes up where watchers were: knows their sessions again, wakes those
/// whose sessions moved while the head was down, and runs the scheduled
/// ones when due.
pub fn spawn(st: std::sync::Arc<HeadState>) {
    tokio::spawn(async move {
        let rows: Vec<(String, String, String, bool)> = sqlx::query_as(concat!(
            "SELECT w.watcher, w.key, w.session_id, COALESCE(s.last_seq > w.position, 0) \
             FROM watcher_state w LEFT JOIN sessions s ON s.id = w.key \
             WHERE w.ended_at IS NULL AND w.session_id != '' AND \
             (w.key = '*' OR (w.watcher = 'retro-weekly' AND w.key LIKE 'realm:%') OR (s.id IS NOT NULL AND ",
            crate::sessions::background_session_sql!(),
            "))",
        ))
        .fetch_all(&st.store.pool)
        .await
        .unwrap_or_default();
        for (_, _, sid, _) in &rows {
            st.watchers.sessions.lock().unwrap().insert(sid.clone());
        }
        for (watcher, key, _, moved) in rows {
            if key != "*" && moved {
                poke(&st, &watcher, &key, Vec::new(), None);
            }
        }
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = st.shutdown.cancelled() => break,
                _ = tick.tick() => {}
            }
            take_logged(&st).await;
            if def(&st, "throughput").await.is_some_and(|d| d.enabled) {
                // Cadence and deterministic gates live in throughput::run. The
                // ordinary watcher queue serializes a board's concurrent wakes.
                let leads: Vec<String> =
                    sqlx::query_scalar("SELECT DISTINCT b.lead FROM topology_batches b JOIN sessions s ON s.id=b.lead WHERE s.archived=0")
                        .fetch_all(&st.store.pool)
                        .await
                        .unwrap_or_default();
                for lead in leads {
                    poke(&st, "throughput", &lead, vec!["batches".into()], None);
                }
            }
            for d in defs(&st).await {
                if !d.enabled || d.scope != "all" {
                    continue;
                }
                let period = if d.wakes.iter().any(|w| w == "hourly") {
                    3_600_000
                } else if d.wakes.iter().any(|w| w == "daily") {
                    86_400_000
                } else if d.wakes.iter().any(|w| w == "weekly") {
                    WEEK_MS
                } else {
                    continue;
                };
                let reason = d.wakes.iter().find(|w| matches!(w.as_str(), "hourly" | "daily" | "weekly")).cloned().unwrap_or_default();
                let keys = if d.name == RETRO_WEEKLY {
                    match weekly_keys(&st).await {
                        Ok(keys) => keys,
                        Err(e) => {
                            warn!(watcher = %d.name, "could not find realms for the roll-up: {e:#}");
                            continue;
                        }
                    }
                } else {
                    vec!["*".to_owned()]
                };
                if keys.is_empty() {
                    first_on(&st, &d.name).await;
                }
                for key in keys {
                    let last: i64 = sqlx::query_scalar("SELECT last_wake_at FROM watcher_state WHERE watcher = ? AND key = ?")
                        .bind(&d.name)
                        .bind(&key)
                        .fetch_optional(&st.store.pool)
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or(0);
                    let last = if last == 0 { first_on(&st, &d.name).await } else { last };
                    if now_ms() - last < period {
                        continue;
                    }
                    poke(&st, &d.name, &key, vec![reason.clone()], None);
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn legacy_review(context: Value, labels: &[&str]) -> api::Decision {
        api::Decision {
            state: "open".into(),
            kind: "approve".into(),
            title: "Original sample title".into(),
            document: "  Original sample context.\n\nExact evidence.  ".into(),
            context,
            source: "session:example-watcher".into(),
            group: "Watchers".into(),
            options: labels.iter().map(|&label| api::DecisionOption { label: label.into(), does: "Old wording.".into() }).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn legacy_watcher_distinguishes_agreement_from_a_real_change() {
        let mut old = legacy_review(json!({"what": "change", "kind": "policy", "change": "Use the sample policy"}), &["Not this", "Allow"]);
        let migrated = backfill_card(&old).unwrap();
        let p = migrated.presentation.as_ref().unwrap();
        assert_eq!(migrated.document, old.document);
        assert_eq!(migrated.context, old.context);
        assert_eq!(migrated.source, old.source);
        assert!(p.rewritten && p.details.ends_with(&old.document));
        assert_eq!(migrated.options, old.options);
        assert_eq!(p.options[1].label, "Allow");
        assert!(p.options[1].does.contains("agreement only"));
        assert_eq!(p.recommendation.as_ref().unwrap().option.as_deref(), Some("Allow"));
        assert_eq!(old.options[1].label, "Allow");

        old.context = json!({"what": "change", "kind": "memory", "change": "Retire sample note", "retire": "example-note"});
        let migrated = backfill_card(&old).unwrap();
        assert_eq!(migrated.options, old.options);
        assert_eq!(migrated.presentation.as_ref().unwrap().options[1].label, "Allow");
        assert!(migrated.presentation.as_ref().unwrap().options[1].does.contains("Deletes"));

        old.state = "answered".into();
        assert!(backfill_card(&old).is_none());
        old.state = "open".into();
        old.default_answer = Some("Allow".into());
        assert!(backfill_card(&old).is_none());
    }

    #[test]
    fn legacy_watcher_uses_lesson_and_directive_recommendations() {
        let lesson = legacy_review(json!({"what": "lesson", "scope": "repo:example", "note": "A sample lesson."}), &["Allow", "Not this"]);
        let p = backfill_card(&lesson).unwrap().presentation.unwrap();
        assert!(p.question.contains("repo:example"));
        assert_eq!(p.recommendation.unwrap().option.as_deref(), Some("Allow"));

        let directive = legacy_review(
            json!({"what": "directive", "scope": "repo:example", "directive": "Keep sample records", "checkable": true}),
            &["Here only", "Audit now", "From now on"],
        );
        let p = backfill_card(&directive).unwrap().presentation.unwrap();
        assert_eq!(p.recommendation.unwrap().option.as_deref(), Some("Here only"));
        assert!(p.details.contains("repo:example"));
        assert!(p.options[1].does.contains("no source session"));
        assert!(!p.options[2].does.contains("automatic check"));
    }

    #[tokio::test]
    async fn a_manual_settings_recommendation_records_agreement_without_applying_a_change() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        let s = State {
            key: String::new(),
            realm: realm.into(),
            session_id: "session".into(),
            position: 0,
            memory: String::new(),
            turn: 0,
            ended: false,
        };
        let case = change_case("routing", "Use a different review model", "Review tasks took longer", "Improve", false);
        let id =
            ask_you(st, &s, 0, case, json!({"what": "change", "kind": "routing", "change": "Use a different review model"})).await.unwrap();
        let d = crate::decisions::get(st, id).await.unwrap().unwrap();
        let p = d.presentation.unwrap();
        assert_eq!(d.options[0].label, AGREE_IN_SETTINGS);
        assert!(d.options[0].does.contains("/settings/routing"));
        assert_eq!(p.recommendation.unwrap().option.as_deref(), Some(AGREE_IN_SETTINGS));
        assert!(p.impact.contains("[Settings](/settings)"));
        assert_eq!(d.context["decision_class"], "housekeeping");
        assert!(!d.waiting);
        let before = st.store.setting_for(crate::sessions::ROUTES, realm).await.unwrap();
        let caller = crate::realms::Caller { browser: true, authenticated_browser: true, ..crate::realms::Caller::in_realm(realm) };
        let batch = crate::decisions::ReviewBatch { ids: vec![id], expected_updated_at: [(id, d.updated_at)].into() };
        let answered = crate::decisions::review_recommended(st, &batch, &caller).await.unwrap();
        assert_eq!(answered[0].answer.as_ref().unwrap()["option"], AGREE_IN_SETTINGS);
        assert_eq!(st.store.setting_for(crate::sessions::ROUTES, realm).await.unwrap(), before);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn watcher_alias_usage_preserves_head_attribution_but_rejects_worker_claim() {
        let (_dir, head, mock, _id) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let head_id = st.assistant.head_id().unwrap();
        let target = st.store.connection("api").await.unwrap().unwrap();
        let alias = crate::store::ConnectionRow {
            id: "alias".into(),
            name: "Stable".into(),
            kind: crate::aliases::KIND.into(),
            base_url: String::new(),
            ..target
        };
        crate::aliases::create(&st.store, &alias, "api", "test").await.unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm) \
             VALUES ('watch', ?, '', '', 'alias', 'test-model', 'idle', 0, 0, ?)",
        )
        .bind(head_id.to_string())
        .bind(crate::realms::HOME)
        .execute(&st.store.pool)
        .await
        .unwrap();

        let prompt = "record watcher alias usage";
        mock.push_about(prompt, c6_testkit::Reply::Text(r#"{"findings":[]}"#.into()));
        let (_, usage) = ask(st, crate::realms::HOME, "test", "alias", "test-model", prompt.into()).await.unwrap();
        assert_eq!(usage.resolved_connection_id, "api");
        assert_eq!(append(st, "watch", vec![Kind::Usage(usage.clone())]).await.unwrap(), 1);

        // A wire-path batch still needs a grant, even if its worker ID
        // matches the in-process writer for the same session.
        let batch = c6_proto::SessionEventBatch {
            session_id: "watch".into(),
            events: vec![SessionEvent { seq: 2, ts_ms: now_ms(), kind: Some(Kind::Usage(usage.clone())) }],
            ownership_epoch: 0,
        };
        assert_eq!(crate::sessions::ingest(st, head_id, batch).await.unwrap(), Some(2));
        let events = st.store.events_after("watch", 0, 2).await.unwrap();
        assert_eq!(events[0].kind, Some(Kind::Usage(usage)));
        let Some(Kind::Usage(forged)) = &events[1].kind else { panic!("expected usage") };
        assert!(forged.resolved_connection_id.is_empty());
        assert!(forged.resolved_connection_name.is_empty());
        assert!(forged.alias_connection_name.is_empty());
        let accounted: Vec<String> = sqlx::query_scalar("SELECT connection_id FROM usage WHERE session_id = 'watch' ORDER BY seq")
            .fetch_all(&st.store.pool)
            .await
            .unwrap();
        assert_eq!(accounted, ["api", "alias"]);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn current_digest_projects_before_windowing_but_rewinds_still_wake() {
        let (_dir, head, _mock, _id) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let events = crate::store::tests::rewind_history();
        crate::store::tests::insert_events(&st.store, "session", &events).await;
        let text = current_digest(st, "session", 0, 19).await.unwrap();
        assert!(text.contains("KEEP_ANSWER"), "{text}");
        assert!(text.contains("KEEP_REPLACEMENT_ANSWER"), "{text}");
        assert!(!text.contains("PRIVATE"), "{text}");
        assert!(!text.contains("DROP"), "{text}");
        // The rewind is outside this window, not outside its meaning.
        assert!(current_digest(st, "session", 5, 11).await.unwrap().is_empty());
        let raw = st.store.events_after("session", 0, i64::MAX).await.unwrap();
        assert!(reasons(&raw).contains(&"correction"));
        assert_eq!(raw.last().unwrap().seq, 19);
        assert_eq!(raw, events);
        head.shutdown().await.unwrap();
    }

    fn result(output: &str, is_error: bool) -> SessionEvent {
        SessionEvent {
            seq: 1,
            ts_ms: 0,
            kind: Some(Kind::ToolResult(c6_proto::ToolResult {
                tool: "bash".into(),
                output: output.into(),
                is_error,
                ..Default::default()
            })),
        }
    }

    #[test]
    fn failed_commands_count_as_failures() {
        let three = vec![result("No such file\n[exit code 1]", false); 3];
        assert!(reasons(&three).contains(&"tool_failures"));
        let fine = vec![result("ok\n[exit code 0]", false); 3];
        assert!(!reasons(&fine).contains(&"tool_failures"));
    }

    #[test]
    fn corrections_are_recognized() {
        assert!(corrects("no, use pnpm"));
        assert!(corrects("Don't do that"));
        assert!(corrects("please make sure memory is accounted for"));
        assert!(!corrects("thanks, looks good"));
    }

    #[test]
    fn digest_cleans_citations_without_changing_annotated_events() {
        let text = "Use the documented flag.\u{e200}cite\u{e202}turn0search0\u{e201}";
        let event = SessionEvent {
            seq: 2,
            kind: Some(Kind::Assistant(c6_proto::AssistantMessage {
                blocks: vec![c6_proto::ContentBlock {
                    block: Some(content_block::Block::Text(text.into())),
                    annotations_json:
                        r#"[{"type":"url_citation","url":"https://example.com/flag","title":"Flag","start_index":24,"end_index":49}]"#
                            .into(),
                }],
                ..Default::default()
            })),
            ..Default::default()
        };
        let original = event.clone();
        assert_eq!(digest(std::slice::from_ref(&event)), "[2] agent: Use the documented flag.\n");
        assert_eq!(event, original);
    }

    #[test]
    fn notices_and_card_buttons_are_not_corrections() {
        let events = [
            SessionEvent {
                kind: Some(Kind::NoticeQueued(c6_proto::NoticeQueued {
                    text: "Don't do that; the task card was declined".into(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            SessionEvent {
                kind: Some(Kind::Notice(c6_proto::Notice {
                    message: "Don't do that; the task card was declined".into(),
                    quiet: true,
                    ..Default::default()
                })),
                ..Default::default()
            },
        ];
        assert!(reasons(&events).is_empty());
        assert!(digest(&events).is_empty());

        // A task notification is agent context, not a human correction.
        let mut consumed = SessionEvent {
            seq: 3,
            kind: Some(Kind::User(c6_proto::UserMessage {
                text: "Don't do that; the task card was declined".into(),
                command: "task-notification".into(),
                human_origin: true,
                ..Default::default()
            })),
            ..Default::default()
        };
        assert!(reasons(std::slice::from_ref(&consumed)).is_empty());
        assert_eq!(digest(std::slice::from_ref(&consumed)), "[3] agent notice: Don't do that; the task card was declined\n");
        let Some(Kind::User(u)) = &mut consumed.kind else { unreachable!() };
        u.command = "card-answer".into();
        assert!(reasons(std::slice::from_ref(&consumed)).is_empty());
        assert_eq!(digest(std::slice::from_ref(&consumed)), "[3] user: Don't do that; the task card was declined\n");
        let Some(Kind::User(u)) = &mut consumed.kind else { unreachable!() };
        u.command = "stop-hook".into();
        assert!(reasons(std::slice::from_ref(&consumed)).is_empty());
        let Some(Kind::User(u)) = &mut consumed.kind else { unreachable!() };
        u.command.clear();
        assert!(reasons(&[consumed]).contains(&"correction"));
    }

    #[test]
    fn only_known_human_inputs_are_corrections() {
        let mut input = c6_proto::UserMessage { text: "Don't do that".into(), ..Default::default() };
        for (human_origin, token_name, correction, source) in [
            (false, None, false, "input of unknown origin"), // Old events/workers and internal calls.
            (true, None, true, "user"),
            (false, Some("ops-controller"), false, "API (token \"ops-controller\")"),
            (true, Some(""), false, "API"), // API always takes precedence.
        ] {
            input.human_origin = human_origin;
            input.api_origin = token_name.map(|name| c6_proto::ApiMessageOrigin { token_name: name.into() });
            let event = SessionEvent { seq: 1, kind: Some(Kind::User(input.clone())), ..Default::default() };
            assert_eq!(reasons(std::slice::from_ref(&event)).contains(&"correction"), correction);
            assert_eq!(digest(&[event]), format!("[1] {source}: Don't do that\n"));
        }
    }

    #[test]
    fn browser_corrections_follow_the_heads_signin_policy_not_body_or_token_claims() {
        use crate::realms::Caller;
        for auth_required in [false, true] {
            for authenticated_browser in [false, true] {
                for browser in [false, true] {
                    for api_token_name in [None, Some("ops-controller".to_owned())] {
                        let caller = Caller { browser, authenticated_browser, api_token_name, ..Caller::root() };
                        let human = browser && (!auth_required || authenticated_browser) && caller.api_token_name.is_none();
                        assert_eq!(caller.human_origin(auth_required), human);
                        let input = c6_proto::UserMessage {
                            text: "Don't do that".into(),
                            human_origin: caller.human_origin(auth_required),
                            api_origin: caller.api_origin(),
                            origin_recorded: true,
                            ..Default::default()
                        };
                        let event = SessionEvent { kind: Some(Kind::User(input.clone())), ..Default::default() };
                        assert_eq!(reasons(&[event]).contains(&"correction"), human);
                        for input in [
                            c6_proto::UserMessage { from_session_id: "another-session".into(), ..input.clone() },
                            c6_proto::UserMessage { delegated_by: "parent-call".into(), ..input.clone() },
                        ] {
                            let event = SessionEvent { kind: Some(Kind::User(input)), ..Default::default() };
                            assert!(!reasons(&[event]).contains(&"correction"), "nonhuman provenance overrides the browser");
                        }
                    }
                }
            }
        }
    }
}
