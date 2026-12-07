//! The implicit objective at the top of an autonomous session's tree.
//! SQLite fences the check, the continuation, and a person's intervening input.

use std::collections::HashMap;

use c6_api as api;
use c6_core::now_ms;
use c6_proto::{SessionEvent, TurnEndReason, UserInput, UserMessage, content_block, session_event::Kind};
use serde_json::{Value, json};
use sqlx::{Row, SqliteConnection};

use crate::store::{NewCommand, SessionRow};
use crate::{HeadState, bad_request, not_found};

#[derive(Clone, Debug, Default, sqlx::FromRow)]
struct Idle {
    enabled: Option<bool>,
    state: String,
    why: String,
    left_to_do: String,
    checked_seq: i64,
    check_until: i64,
    deferred_check: Option<String>,
    generation: i64,
    turns: i64,
    card_requested: bool,
}

async fn row(st: &HeadState, id: &str) -> anyhow::Result<Option<Idle>> {
    Ok(sqlx::query_as("SELECT * FROM session_idle WHERE session_id = ?").bind(id).fetch_optional(st.store.pool()).await?)
}

fn eligible(s: &SessionRow) -> bool {
    !s.incognito && s.parent_call_id.is_none() && !s.observed && s.archived == 0 && !crate::watchers::is_watcher(s)
}

pub async fn get(st: &HeadState, id: &str) -> anyhow::Result<api::SessionIdle> {
    let s = st.store.session(id).await?.ok_or_else(|| not_found("no such session"))?;
    let r = row(st, id).await?.unwrap_or_default();
    let enabled = eligible(&s)
        && match r.enabled {
            Some(enabled) => enabled,
            None => crate::sessions::topology_for_role_models(st, &s).await?.is_some_and(|t| t.autonomous),
        };
    let state = if !enabled {
        "off"
    } else if s.status == "running" {
        "working"
    } else if r.state.is_empty() {
        "ready"
    } else {
        &r.state
    };
    Ok(api::SessionIdle { enabled, state: state.into(), why: r.why, left: r.left_to_do })
}

pub async fn set(st: &HeadState, id: &str, enabled: bool) -> anyhow::Result<api::SessionIdle> {
    let s = st.store.session(id).await?.ok_or_else(|| not_found("no such session"))?;
    if s.incognito {
        return Err(bad_request("Keep going is unavailable in incognito sessions"));
    }
    if !eligible(&s) {
        return Err(bad_request("Keep going is for top-level sessions, not subagents, watchers, or archived sessions"));
    }
    let mut tx = st.store.pool().begin_with("BEGIN IMMEDIATE").await?;
    let changed = sqlx::query(
        "INSERT INTO session_idle (session_id, enabled) VALUES (?, ?) ON CONFLICT(session_id) DO UPDATE SET enabled = excluded.enabled, \
         state = 'ready', why = '', left_to_do = '', turns = 0, card_requested = 0, checked_seq = 0, check_until = 0, deferred_check = NULL, \
         generation = generation + 1 \
         WHERE session_idle.enabled IS NOT excluded.enabled OR (excluded.enabled AND state = 'stopped')",
    )
    .bind(id).bind(enabled).execute(&mut *tx).await?.rows_affected() > 0;
    if changed {
        interval(&mut tx, id, None, now_ms()).await?;
    }
    tx.commit().await?;
    if enabled && changed {
        on_turn_end(st, id).await;
    }
    st.registry.bump();
    get(st, id).await
}

/// The wait behind a settled turn. A pending decision on a child belongs to
/// the same tree; side chats (forks with no parent call) do not.
const BLOCKERS_SQL: &str = "WITH RECURSIVE tree(id) AS (SELECT ?1 UNION SELECT s.id FROM sessions s JOIN tree t ON s.parent_id = t.id \
         WHERE s.parent_call_id IS NOT NULL AND +s.realm = (SELECT realm FROM sessions WHERE id = ?1)) \
         SELECT EXISTS(SELECT 1 FROM sessions s JOIN tree t ON t.id = s.id WHERE s.archived = 0 AND \
           (s.notices_proceeding OR (s.id != ?1 AND s.status IN ('running', 'waiting', 'starting')))) \
         OR EXISTS(SELECT 1 FROM running_tasks WHERE counted = 1 AND session_id IN tree) \
         OR EXISTS(SELECT 1 FROM remote_delegations WHERE state = 'waiting' AND parent_id IN tree) \
         OR EXISTS(SELECT 1 FROM commands WHERE session_id IN tree AND state IN ('pending', 'held') AND text IS NOT NULL), \
         EXISTS(SELECT 1 FROM decisions d WHERE d.realm = (SELECT realm FROM sessions WHERE id = ?1) \
           AND d.state IN ('open', 'snoozed') AND d.ref NOT LIKE 'watch:%' AND d.kind != 'task' \
           AND (json_extract(d.context, '$.session') IN tree OR EXISTS(SELECT 1 FROM json_each(d.sessions) WHERE value IN tree)))";

async fn blockers(db: &mut SqliteConnection, id: &str) -> anyhow::Result<(bool, bool)> {
    Ok(sqlx::query_as(BLOCKERS_SQL).bind(id).fetch_one(db).await?)
}

fn subscribed(events: &[SessionEvent]) -> bool {
    use c6_tools::subscriptions::{WAIT_ACCEPTED, WAIT_ALREADY};
    let Some((i, result)) = events.iter().enumerate().rev().find_map(|(i, event)| match &event.kind {
        Some(Kind::ToolResult(r))
            if matches!(r.tool.as_str(), "wait_for" | "mcp__carbon6__wait_for")
                && !r.is_error
                && r.output.contains(WAIT_ACCEPTED)
                && !r.output.contains(WAIT_ALREADY) =>
        {
            Some((i, r))
        }
        _ => None,
    }) else {
        return false;
    };
    let id = format!("subscription:{}", result.call_id);
    !events[i + 1..].iter().any(|event| match &event.kind {
        Some(Kind::NoticeQueued(n)) => n.command_id == id || n.task_notice.as_ref().is_some_and(|notice| notice.wait_command_id == id),
        Some(Kind::User(u)) => u.command_id == id,
        _ => false,
    })
}

async fn interval(db: &mut SqliteConnection, id: &str, reason: Option<&str>, now: i64) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE session_idle_intervals SET ended_at = MAX(started_at, ?2) WHERE session_id = ?1 AND ended_at IS NULL AND reason IS NOT ?3",
    )
    .bind(id)
    .bind(now)
    .bind(reason)
    .execute(&mut *db)
    .await?;
    if let Some(reason) = reason {
        sqlx::query("INSERT OR IGNORE INTO session_idle_intervals (session_id, started_at, reason) VALUES (?, ?, ?)")
            .bind(id)
            .bind(now)
            .bind(reason)
            .execute(db)
            .await?;
    }
    Ok(())
}

/// A human/external message and its miss measurement share the same queue
/// transaction. A second nudge, a decision answer, or our own input isn't a miss.
pub(crate) async fn enqueue_user(st: &HeadState, c: &NewCommand<'_>) -> anyhow::Result<()> {
    let mut tx = st.store.pool().begin_with("BEGIN IMMEDIATE").await?;
    let reason: Option<String> = sqlx::query_scalar(
        "SELECT m.reason FROM sessions s JOIN session_idle i ON i.session_id = s.id \
         JOIN session_idle_intervals m ON m.session_id = s.id AND m.ended_at IS NULL \
         WHERE s.id = ? AND s.status = 'idle' AND s.archived = 0 AND i.enabled IS NOT 0 \
         AND NOT EXISTS(SELECT 1 FROM goals g WHERE g.session_id = s.id AND g.state = 'active')",
    )
    .bind(c.session_id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(reason) = reason
        && blockers(&mut tx, c.session_id).await? == (false, false)
    {
        sqlx::query("UPDATE session_idle SET misses = misses + ?, turns = 0, card_requested = 0, left_to_do = '', generation = generation + 1, state = 'ready', why = '', deferred_check = NULL WHERE session_id = ?")
            .bind(i64::from(reason != "waiting_on_person")).bind(c.session_id).execute(&mut *tx).await?;
        interval(&mut tx, c.session_id, None, now_ms()).await?;
    }
    crate::store::insert_command(&mut tx, c, false).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn on_turn_end(st: &HeadState, id: &str) {
    if let Err(error) = observe(st, id, now_ms()).await {
        tracing::warn!(session = id, %error, "observing idle session");
    }
}

pub(crate) async fn on_activity(st: &HeadState, id: &str, events: &[SessionEvent]) {
    if st.store.is_incognito(id) {
        return;
    }
    if let Some(start) = events.iter().rev().find(|e| matches!(e.kind, Some(Kind::TurnStarted(_)))) {
        let result = sqlx::query(
            "UPDATE session_idle_intervals SET ended_at = MAX(started_at, ?2) WHERE session_id = ?1 AND ended_at IS NULL \
             AND EXISTS(SELECT 1 FROM session_idle WHERE session_id = ?1 AND checked_seq < ?3)",
        )
        .bind(id)
        .bind(now_ms())
        .bind(start.seq as i64)
        .execute(st.store.pool())
        .await;
        if let Err(error) = result {
            tracing::warn!(session = id, %error, "closing idle interval");
        }
    }
    if events
        .iter()
        .any(|e| matches!(e.kind, Some(Kind::BackgroundTask(_) | Kind::SubagentReported(_) | Kind::TurnEnded(_) | Kind::NoticeQueued(_))))
        && let Ok(Some(s)) = st.store.session(id).await
    {
        let owner = s.root_id.as_deref().filter(|_| s.parent_call_id.is_some()).unwrap_or(id);
        if (owner != id || !events.iter().any(|e| matches!(e.kind, Some(Kind::TurnEnded(_)))))
            && row(st, owner).await.is_ok_and(|r| r.is_some())
        {
            on_turn_end(st, owner).await;
        }
    }
}

/// A background-only completion, decision resolution, or lost check can
/// leave no new TurnEnded. Revisit only sessions enrolled by a turn or toggle.
pub(crate) async fn sweep_at(st: &HeadState, now: i64) -> anyhow::Result<()> {
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT i.session_id FROM session_idle i JOIN sessions s ON s.id = i.session_id WHERE i.enabled IS NOT 0 \
         AND (i.state IN ('waiting_work', 'waiting_person', 'checking', 'ready') OR EXISTS(SELECT 1 FROM session_idle_intervals m \
         WHERE m.session_id = i.session_id AND m.ended_at IS NULL AND (s.archived != 0 OR s.status != 'idle')))",
    )
    .fetch_all(st.store.pool())
    .await?;
    for id in ids {
        if let Err(error) = observe(st, &id, now).await {
            tracing::warn!(session = id, %error, "revisiting idle session");
        }
    }
    Ok(())
}

fn clip(text: &str, chars: usize) -> String {
    let text = text.trim();
    match text.char_indices().nth(chars) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

async fn related_context(st: &HeadState, s: &SessionRow) -> anyhow::Result<(String, String)> {
    let work = match crate::work::of_session(st, &s.id).await?.filter(|(work, _)| !work.is_empty()) {
        Some((work, _)) => crate::work::fields_in(st, &s.realm, &work).await?.unwrap_or_default(),
        None => api::work::WorkFields::default(),
    };
    let attachments = |prefix: &'static str| work.attached.iter().rev().filter_map(move |a| Some((a.reference.strip_prefix(prefix)?, a)));
    let mut evidence = String::new();
    let recorded = |out: &mut String, a: &api::work::Attached| {
        // The agent attach route writes these fields even on refs originally
        // added by the user; `by` describes who first attached the ref.
        if !a.status.is_empty() {
            out.push_str(&format!("  Status recorded by an agent: {}\n", clip(&a.status, 40)));
        }
        if !a.detail.is_empty() {
            out.push_str(&format!("  Detail recorded by an agent: {}\n", clip(&a.detail, 350)));
        }
    };
    for (id, a) in attachments("doc:").take(4) {
        if let Some((title, _, _)) = crate::docs::title_of(st, &s.realm, id).await {
            evidence.push_str(&format!("Attached document (doc:{}): {}\n", clip(id, 80), clip(&title, 200)));
            recorded(&mut evidence, a);
        }
    }
    for (id, a) in attachments("session:").filter(|(id, _)| *id != s.id.as_str()).take(4) {
        if let Some(peer) = st.store.session(id).await?.filter(|peer| peer.realm == s.realm) {
            let title = if peer.title.trim().is_empty() { &a.title } else { &peer.title };
            let status = if peer.archived != 0 { "archived" } else { &peer.status };
            evidence.push_str(&format!(
                "Attached session (session:{}): {}\n  Session status: {}\n",
                clip(id, 80),
                clip(title, 200),
                clip(status, 40)
            ));
            recorded(&mut evidence, a);
        }
    }
    let decisions: Vec<i64> = attachments("decision:").filter_map(|(id, _)| id.parse().ok()).collect();
    for d in crate::decisions::recent_idle_answers(st, &s.realm, &s.id, &decisions).await? {
        evidence.push_str(&format!(
            "Related answered decision (decision:{}): {}\n  Answer origin: {}\n",
            d.id,
            clip(&d.title, 200),
            d.origin
        ));
        if !d.option.is_empty() {
            evidence.push_str(&format!("  Chosen option: {}\n", clip(&d.option, 200)));
        }
        if !d.note.trim().is_empty() {
            evidence.push_str(&format!("  Answer note: {}\n", clip(&d.note, 400)));
        }
    }
    Ok((clip(&work.done_when, 1000), evidence))
}

fn direct_input(event: &SessionEvent) -> Option<&UserMessage> {
    match &event.kind {
        Some(Kind::User(u))
            if !u.text.trim().is_empty()
                && u.blocked.is_empty()
                && u.from_session_id.is_empty()
                && u.delegated_by.is_empty()
                && u.task_notice.is_none()
                && !matches!(u.command.as_str(), "task-notification" | "stop-hook")
                && !u.command_id.starts_with("idle:") =>
        {
            Some(u)
        }
        _ => None,
    }
}

/// Separate the baseline from directions the person gave later. Provenance
/// decides which evidence can revise the objective, not where a User event
/// happened to fall relative to TurnStarted.
fn scope(events: &[SessionEvent], first: Option<&UserMessage>, lead_brief: &str, done: &str) -> (String, String) {
    let opening = clip(first.map_or(lead_brief, |u| &u.text), 1000);
    let is_user = |u: &UserMessage| u.human_origin && u.api_origin.is_none();
    let later = || events.iter().rev().filter_map(direct_input).filter(|&u| !first.is_some_and(|first| std::ptr::eq(u, first)));
    let mut directions = later().filter(|u| is_user(u)).peekable();
    let latest = directions.peek().map(|u| clip(&u.text, 1200));
    let mut context = String::new();
    let (mut budget, mut shown, mut omitted) = (6000, 0, 0);
    for direction in directions {
        let (prefix, limit) = if shown == 0 { ("Latest user direction: ", 1200) } else { ("Earlier user direction: ", 800) };
        if shown == 20 || budget <= prefix.len() + 2 {
            omitted += 1;
            continue;
        }
        // Reserve room for a possible ellipsis and the newline too.
        let text = clip(&direction.text, limit.min(budget - prefix.len() - 2));
        budget -= prefix.len() + text.chars().count() + 1;
        context.push_str(&format!("{prefix}{text}\n"));
        shown += 1;
    }
    if omitted != 0 {
        context.push_str(&format!("({omitted} earlier user messages not shown)\n"));
    }
    for other in later().filter(|u| !is_user(u)).take(2) {
        let source = if other.api_origin.is_some() { "API" } else { "unknown sender" };
        context.push_str(&format!("Other recent input ({source}): {}\n", clip(&other.text, 600)));
    }
    if !opening.is_empty() {
        context.push_str(&format!("Opening brief (background): {opening}\n"));
    }
    if !done.is_empty() {
        context.push_str(&format!("Work item's done when (background): {done}\n"));
    }
    // A short go-ahead is not itself an objective. Keep both the opening
    // scope and the latest direction as a fallback for a check with no summary.
    let one_line = |s: &str, n| clip(&s.split_whitespace().collect::<Vec<_>>().join(" "), n);
    let fallback = match latest {
        Some(latest) => format!("{} — latest user direction: {}", one_line(&opening, 300), one_line(&latest, 150)),
        None if first.is_some_and(is_user) || done.is_empty() => one_line(&opening, 500),
        None => one_line(done, 500),
    };
    (fallback, context)
}

fn is_send(tool: &str) -> bool {
    matches!(tool, "message_session" | "MessageSession" | "mcp__carbon6__message_session" | "mcp__carbon6__MessageSession")
}

/// Successful outbound calls and received inputs survive both the latest-turn
/// boundary and the general digest's truncation. A successful send may still
/// be queued; keep the receipt rather than implying delivery or agreement.
fn message_evidence(events: &[SessionEvent]) -> String {
    const LIMIT: usize = 4;
    let mut receipts = HashMap::new();
    let (mut sent, mut received) = (0, 0);
    let mut evidence = String::new();
    for event in events.iter().rev() {
        match &event.kind {
            Some(Kind::ToolResult(r)) if sent < LIMIT && is_send(&r.tool) && !r.is_error => {
                receipts.insert(r.call_id.as_str(), r.output.as_str());
            }
            Some(Kind::Assistant(a)) if sent < LIMIT => {
                for block in a.blocks.iter().rev() {
                    let Some(content_block::Block::ToolUse(call)) = &block.block else { continue };
                    if !is_send(&call.name) {
                        continue;
                    }
                    let Some(receipt) = receipts.remove(call.id.as_str()) else { continue };
                    let Ok(args) = serde_json::from_str::<Value>(&call.input_json) else { continue };
                    let (Some(to), Some(message)) = (args["to"].as_str(), args["message"].as_str()) else { continue };
                    evidence.push_str(&format!(
                        "[{}] Session message accepted for {}: {}\n  Tool receipt: {}\n",
                        event.seq,
                        clip(to, 80),
                        clip(message, 650),
                        clip(receipt, 200),
                    ));
                    sent += 1;
                    if sent == LIMIT {
                        break;
                    }
                }
            }
            Some(Kind::User(u)) if received < LIMIT && !u.from_session_id.is_empty() && u.blocked.is_empty() => {
                let from = clip(&u.from_session_id, 80);
                let title = if u.from_title.is_empty() { String::new() } else { format!(" ({})", clip(&u.from_title, 100)) };
                evidence.push_str(&format!("[{}] Session message received from {from}{title}: {}\n", event.seq, clip(&u.text, 650)));
                received += 1;
            }
            _ => {}
        }
        if sent == LIMIT && received == LIMIT {
            break;
        }
    }
    evidence
}

async fn close_snapshot_interval(st: &HeadState, s: &SessionRow, old: &Idle, now: i64) -> anyhow::Result<()> {
    // The turn can settle and open a check while this observer waits for a
    // writer. An older running/disabled snapshot must not close that interval.
    sqlx::query(
        "UPDATE session_idle_intervals SET ended_at = MAX(started_at, ?2) WHERE session_id = ?1 AND ended_at IS NULL \
         AND EXISTS(SELECT 1 FROM sessions WHERE id = ?1 AND last_seq = ?3 AND ownership_epoch = ?4 AND worker_id = ?5) \
         AND EXISTS(SELECT 1 FROM session_idle WHERE session_id = ?1 AND generation = ?6 AND checked_seq = ?7)",
    )
    .bind(&s.id)
    .bind(now)
    .bind(s.last_seq)
    .bind(s.ownership_epoch)
    .bind(&s.worker_id)
    .bind(old.generation)
    .bind(old.checked_seq)
    .execute(st.store.pool())
    .await?;
    Ok(())
}

async fn observe(st: &HeadState, id: &str, now: i64) -> anyhow::Result<()> {
    let Some(s) = st.store.session(id).await? else { return Ok(()) };
    let old = row(st, id).await?;
    let goal_active = crate::goals::get(st, id).await?.is_some_and(|g| g.state == "active");
    if !eligible(&s) || s.status != "idle" || goal_active {
        if let Some(old) = &old {
            close_snapshot_interval(st, &s, old, now).await?;
        }
        return Ok(());
    }
    let topology = crate::sessions::topology_for_role_models(st, &s).await?;
    if !old.as_ref().and_then(|r| r.enabled).unwrap_or_else(|| topology.as_ref().is_some_and(|t| t.autonomous)) {
        if let Some(old) = &old {
            close_snapshot_interval(st, &s, old, now).await?;
        }
        return Ok(());
    }
    let events = st.store.effective_events(id).await?;
    let Some((end_index, end, reason)) = end_of(&events) else { return Ok(()) };
    let seq = end.seq as i64;
    if reason == TurnEndReason::WorkerRestarted {
        return Ok(());
    }
    let limits = crate::sessions::subagent_limits(st, Some(&s.realm)).await?;
    let seconds = limits.idle_check_timeout_seconds.clamp(1, 3_600);
    let mut tx = st.store.pool().begin_with("BEGIN IMMEDIATE").await?;
    if !at_boundary(&mut tx, &s).await? {
        return Ok(());
    }
    sqlx::query("INSERT OR IGNORE INTO session_idle (session_id) VALUES (?)").bind(id).execute(&mut *tx).await?;
    let r: Idle = sqlx::query_as("SELECT * FROM session_idle WHERE session_id = ?").bind(id).fetch_one(&mut *tx).await?;
    if r.enabled == Some(false) || old.as_ref().is_some_and(|old| old.generation != r.generation) {
        return Ok(());
    }
    let (work, person) = blockers(&mut tx, id).await?;
    let work = work || subscribed(&events);
    if r.checked_seq >= seq {
        // An expired check may have been interrupted by a head restart. Don't
        // spend a second model call for this end; make the failure visible.
        if r.state == "checking" && now >= r.check_until {
            stop(&mut tx, id, "the idle check did not finish", now).await?;
            tx.commit().await?;
            st.registry.bump();
            crate::goals::tell(st, &s, "Keep going stopped", "the idle check did not finish", true);
        } else if work || person {
            interval(&mut tx, id, (!work && person && r.state != "done").then_some("waiting_on_person"), now).await?;
            tx.commit().await?;
        } else if r.checked_seq == seq
            && r.state != "checking"
            && let Some(saved) = &r.deferred_check
        {
            // A blocker that appeared during the check won the race. Use
            // the completed verdict if its turn is still the latest one.
            let result: Result<(String, Value), String> = serde_json::from_str(saved)?;
            sqlx::query("UPDATE session_idle SET state = 'checking', check_until = ? WHERE session_id = ?")
                .bind(now.saturating_add(i64::from(seconds) * 1_000 + 5_000))
                .bind(id)
                .execute(&mut *tx)
                .await?;
            interval(&mut tx, id, Some("no_work_in_flight"), now).await?;
            tx.commit().await?;
            finish(st, &s, &r, seq, i64::from(limits.idle_check_max_turns.clamp(1, 1_000)), result.map_err(anyhow::Error::msg)).await?;
        }
        return Ok(());
    }
    if work || person {
        let state = if work { "waiting_work" } else { "waiting_person" };
        sqlx::query("UPDATE session_idle SET state = ?, why = '' WHERE session_id = ?").bind(state).bind(id).execute(&mut *tx).await?;
        interval(&mut tx, id, (!work).then_some("waiting_on_person"), now).await?;
        tx.commit().await?;
        if r.state != state {
            st.registry.bump();
        }
        return Ok(());
    }
    if matches!(reason, TurnEndReason::Interrupted | TurnEndReason::Error | TurnEndReason::Unspecified) {
        let why = if reason == TurnEndReason::Interrupted { "you stopped the turn" } else { "the turn ended with an error" };
        sqlx::query("UPDATE session_idle SET checked_seq = ? WHERE session_id = ?").bind(seq).bind(id).execute(&mut *tx).await?;
        stop(&mut tx, id, why, now).await?;
        tx.commit().await?;
        st.registry.bump();
        if reason != TurnEndReason::Interrupted {
            crate::goals::tell(st, &s, "Keep going stopped", why, true);
        }
        return Ok(());
    }
    let Some(arc) = st.arc() else { return Ok(()) };
    sqlx::query("UPDATE session_idle SET checked_seq = ?, check_until = ?, state = 'checking', why = '', deferred_check = NULL WHERE session_id = ?")
        .bind(seq).bind(now.saturating_add(i64::from(seconds) * 1_000 + 5_000)).bind(id).execute(&mut *tx).await?;
    interval(&mut tx, id, Some("no_work_in_flight"), now).await?;
    tx.commit().await?;
    st.registry.bump();
    let cap = i64::from(limits.idle_check_max_turns.clamp(1, 1_000));
    tokio::spawn(async move {
        let check = tokio::time::timeout(std::time::Duration::from_secs(seconds.into()), async {
            let events = &events[..=end_index];
            let start = events[..end_index].iter().rposition(|e| matches!(e.kind, Some(Kind::TurnStarted(_)))).unwrap_or(0);
            let mut digest = crate::watchers::digest(&events[start..]);
            let (done, related) = related_context(&arc, &s).await?;
            let first = events.iter().find_map(direct_input);
            let lead_brief = match topology {
                Some(t) if first.is_none() => crate::topologies::render_lead(&arc, &s.realm, &t).await,
                _ => String::new(),
            };
            let (fallback, context) = scope(events, first, &lead_brief, &done);
            let messages = message_evidence(events);
            // Use the existing prompt placeholders: edited realm prompts
            // already showing the turn also get the evidence before it.
            if !related.is_empty() || !messages.is_empty() {
                digest = format!("Related evidence (decisions and session messages newest first within each):\n{related}{messages}\nLatest turn:\n{digest}");
            }
            let template = crate::prompts::get(&arc, "session.idle_check", &s.realm).await;
            let prompt = api::prompts::fill(&template, &[("objective", &context), ("turn", &digest), ("previous", &r.left_to_do)]);
            let (connection, model) = crate::goals::model_for(&arc, &s).await?;
            let (v, _) = crate::watchers::ask_json(&arc, &s.realm, "idle check", &s.id, &connection, &model, prompt).await?;
            Ok::<_, anyhow::Error>((fallback, v))
        })
        .await;
        let result = match check {
            Ok(result) => result,
            Err(_) => Err(anyhow::anyhow!("the idle check timed out")),
        };
        if let Err(error) = finish(&arc, &s, &r, seq, cap, result).await {
            tracing::warn!(session = %s.id, %error, "applying idle check");
        }
    });
    Ok(())
}

fn end_of(events: &[SessionEvent]) -> Option<(usize, &SessionEvent, TurnEndReason)> {
    for (i, e) in events.iter().enumerate().rev() {
        match &e.kind {
            Some(Kind::TurnEnded(t)) => return Some((i, e, TurnEndReason::try_from(t.reason).unwrap_or_default())),
            Some(Kind::TurnStarted(_) | Kind::User(_)) => return None,
            _ => {}
        }
    }
    None
}

async fn at_boundary(db: &mut SqliteConnection, s: &SessionRow) -> anyhow::Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1 AND last_seq = ?2 AND ownership_epoch = ?3 AND worker_id = ?4 AND archived = 0 AND status = 'idle') \
         AND NOT EXISTS(SELECT 1 FROM goals WHERE session_id = ?1 AND state = 'active') \
         AND NOT EXISTS(SELECT 1 FROM session_moves WHERE session_id = ?1 AND state NOT IN ('done', 'failed'))",
    ).bind(&s.id).bind(s.last_seq).bind(s.ownership_epoch).bind(&s.worker_id).fetch_one(db).await?)
}

async fn stop(db: &mut SqliteConnection, id: &str, why: &str, now: i64) -> anyhow::Result<()> {
    sqlx::query("UPDATE session_idle SET state = 'stopped', why = ?, check_until = 0, deferred_check = NULL WHERE session_id = ?")
        .bind(why)
        .bind(id)
        .execute(&mut *db)
        .await?;
    interval(db, id, Some("after_failure"), now).await
}

enum Next {
    Done,
    Wait,
    Continue,
    Card,
    Stop(String),
}

fn next(verdict: &str, old: &Idle, left: &str, cap: i64) -> Next {
    match verdict {
        "done" => Next::Done,
        "wait" => Next::Wait,
        "needs_you" if old.card_requested => Next::Stop("the session did not open a decision card".into()),
        "needs_you" => Next::Card,
        "continue" if old.turns > 0 && crate::goals::same(&old.left_to_do, left) => {
            Next::Stop(format!("no progress in two checks: {left}"))
        }
        "continue" => Next::Continue,
        _ => Next::Stop("the idle check returned an unknown verdict".into()),
    }
    .bounded(old.turns, cap, left)
}

impl Next {
    fn bounded(self, turns: i64, cap: i64, left: &str) -> Self {
        // A card request is useful even on the last turn. A stagnant session
        // stops early; changing evidence can earn the full realm budget.
        if matches!(self, Self::Continue) && turns >= cap {
            Self::Stop(format!("used {cap} continuation turns; left: {left}"))
        } else {
            self
        }
    }
}

async fn finish(
    st: &HeadState,
    s: &SessionRow,
    old: &Idle,
    seq: i64,
    cap: i64,
    result: anyhow::Result<(String, Value)>,
) -> anyhow::Result<()> {
    let id = &s.id;
    let now = now_ms();
    let saved = serde_json::to_string(&result.as_ref().map_err(ToString::to_string))?;
    let (fallback, v, failed) = match result {
        Ok((fallback, v)) => (fallback, v, None),
        Err(error) => (String::new(), Value::Null, Some(error.to_string())),
    };
    let brief = |field: &str| v[field].as_str().unwrap_or_default().trim().chars().take(500).collect::<String>();
    let (why, left) = (brief("why"), brief("left"));
    let mut next = failed.map_or_else(|| next(v["verdict"].as_str().unwrap_or_default(), old, &left, cap), Next::Stop);
    if matches!(next, Next::Continue | Next::Card)
        && let Some(reason) = crate::usage::blocked(st, &s.all_labels(), &s.realm).await?
    {
        next = Next::Stop(reason);
    }
    let dispatch = match next {
        Next::Continue => Some("session.idle_continue"),
        Next::Card => Some("session.idle_needs_card"),
        _ => None,
    };
    let message = if let Some(prompt) = dispatch {
        let template = crate::prompts::get(st, prompt, &s.realm).await;
        // Resolve the optional summary here so new and deferred verdicts
        // use the same bound and the same deterministic fallback.
        let objective = v["objective"]
            .as_str()
            .and_then(|s| s.trim().lines().next())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(500).collect::<String>())
            .unwrap_or(fallback);
        Some(api::prompts::fill(&template, &[("objective", &objective), ("why", &why), ("left", &left)]))
    } else {
        None
    };
    // A harmless journal suffix (usage or a quiet notice) does not invalidate
    // a verdict. A new turn, rewind, updated subscription, or owner does.
    let Some(current) = st.store.session(id).await? else { return Ok(()) };
    let enabled = eligible(&current)
        && match old.enabled {
            Some(enabled) => enabled,
            None => crate::sessions::topology_for_role_models(st, &current).await?.is_some_and(|t| t.autonomous),
        };
    let (same_end, wait) = if current.last_seq == s.last_seq {
        (true, false)
    } else {
        let events = st.store.effective_events(id).await?;
        (end_of(&events).is_some_and(|(_, end, _)| end.seq as i64 == seq), subscribed(&events))
    };
    let mut tx = st.store.pool().begin_with("BEGIN IMMEDIATE").await?;
    let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_idle WHERE session_id = ? AND checked_seq = ? AND generation = ? AND state = 'checking' AND enabled IS NOT 0)")
        .bind(id).bind(seq).bind(old.generation).fetch_one(&mut *tx).await?;
    if !valid {
        return Ok(());
    }
    if !enabled {
        sqlx::query("UPDATE session_idle SET state = 'ready', check_until = 0, deferred_check = NULL WHERE session_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        interval(&mut tx, id, None, now).await?;
        tx.commit().await?;
        return Ok(());
    }
    let (work, person) = blockers(&mut tx, id).await?;
    let work = work || wait;
    if !same_end
        || current.ownership_epoch != s.ownership_epoch
        || current.worker_id != s.worker_id
        || !at_boundary(&mut tx, &current).await?
        || work
        || person
    {
        // New work or input wins. If there is no newer turn after the wait,
        // reuse the verdict; never run this end's model check twice.
        let state = if person && !work { "waiting_person" } else { "waiting_work" };
        sqlx::query("UPDATE session_idle SET state = ?, deferred_check = ?, check_until = 0 WHERE session_id = ?")
            .bind(state)
            .bind(same_end.then_some(saved))
            .bind(id)
            .execute(&mut *tx)
            .await?;
        interval(&mut tx, id, (state == "waiting_person").then_some("waiting_on_person"), now).await?;
        tx.commit().await?;
        st.registry.bump();
        if person && !work && matches!(next, Next::Card) {
            crate::goals::tell(st, s, "Keep going is waiting for you", &why, true);
        }
        return Ok(());
    }
    let notice = match next {
        Next::Done => {
            sqlx::query("UPDATE session_idle SET state = 'done', why = ?, left_to_do = '', turns = 0, card_requested = 0, check_until = 0, deferred_check = NULL WHERE session_id = ?")
                .bind(&why).bind(id).execute(&mut *tx).await?;
            interval(&mut tx, id, None, now).await?;
            Some(("Keep going finished", why, false))
        }
        Next::Wait => {
            sqlx::query("UPDATE session_idle SET state = 'waiting_person', why = ?, left_to_do = '', turns = 0, card_requested = 0, check_until = 0, deferred_check = NULL WHERE session_id = ?")
                .bind(&why).bind(id).execute(&mut *tx).await?;
            interval(&mut tx, id, Some("waiting_on_person"), now).await?;
            None
        }
        Next::Stop(why) => {
            stop(&mut tx, id, &why, now).await?;
            Some(("Keep going stopped", why, true))
        }
        Next::Continue | Next::Card => {
            let text = message.unwrap_or_default();
            anyhow::ensure!(!text.trim().is_empty(), "empty idle continuation prompt");
            let worker_id = s.worker_id.parse()?;
            let command = format!("idle:{id}:{seq}:{}", old.generation);
            let data = crate::sessions::input_command(
                &command,
                id,
                UserInput { text: text.clone(), labels: s.head_labels(), ..Default::default() },
            );
            crate::store::insert_command(&mut tx, &NewCommand { id: &command, session_id: id, worker_id, data, text: Some(&text) }, false)
                .await?;
            sqlx::query("UPDATE session_idle SET state = ?, why = ?, left_to_do = ?, turns = turns + 1, card_requested = ?, check_until = 0, deferred_check = NULL WHERE session_id = ?")
            .bind(if matches!(next, Next::Card) { "needs_card" } else { "continuing" }).bind(&why).bind(&left).bind(matches!(next, Next::Card)).bind(id).execute(&mut *tx).await?;
            interval(&mut tx, id, None, now).await?;
            tx.commit().await?;
            crate::sessions::publish_queue(st, id).await;
            st.registry.deliver(worker_id);
            st.registry.bump();
            return Ok(());
        }
    };
    tx.commit().await?;
    st.registry.bump();
    if let Some((title, why, high)) = notice {
        crate::goals::tell(st, s, title, &why, high);
    }
    Ok(())
}

pub(crate) async fn metrics(st: &HeadState, session: Option<&str>) -> anyhow::Result<Vec<Value>> {
    let rows = sqlx::query(
        "SELECT session_id, state, misses, (SELECT json_group_array(json_object('started_at', started_at, 'ended_at', ended_at, 'reason', reason)) \
          FROM (SELECT started_at, ended_at, reason FROM session_idle_intervals WHERE session_id = i.session_id ORDER BY id DESC LIMIT 50)) AS intervals \
         FROM session_idle i WHERE (?1 IS NULL OR i.session_id = ?1) ORDER BY (SELECT MAX(id) FROM session_idle_intervals WHERE session_id = i.session_id) DESC LIMIT 200",
    ).bind(session).fetch_all(st.store.pool()).await?;
    Ok(rows
        .iter()
        .map(|r| {
            json!({
                "session_id": r.get::<String, _>("session_id"), "state": r.get::<String, _>("state"), "misses": r.get::<i64, _>("misses"),
                "intervals": serde_json::from_str::<Value>(&r.get::<String, _>("intervals")).unwrap_or_default(),
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use c6_proto::{AssistantMessage, ContentBlock, ToolResult, ToolUse, TurnEnded, TurnStarted, UserMessage, content_block::Block};
    use c6_testkit::{MockLlm, Reply, eventually_or};

    fn user(text: &str) -> Kind {
        Kind::User(UserMessage { text: text.into(), human_origin: true, origin_recorded: true, ..Default::default() })
    }

    fn agent(text: &str) -> Kind {
        Kind::Assistant(AssistantMessage {
            blocks: vec![ContentBlock { block: Some(Block::Text(text.into())), ..Default::default() }],
            ..Default::default()
        })
    }

    fn start() -> Kind {
        Kind::TurnStarted(TurnStarted::default())
    }

    fn end() -> Kind {
        Kind::TurnEnded(TurnEnded { reason: TurnEndReason::Completed as i32, ..Default::default() })
    }

    fn send(tool: &str, call: &str, message: &str, error: bool) -> [Kind; 2] {
        [
            Kind::Assistant(AssistantMessage {
                blocks: vec![ContentBlock {
                    block: Some(Block::ToolUse(ToolUse {
                        id: call.into(),
                        name: tool.into(),
                        input_json: json!({"to": "successor", "message": message}).to_string(),
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            Kind::ToolResult(ToolResult {
                call_id: call.into(),
                tool: tool.into(),
                output: "Message receipt".into(),
                is_error: error,
                ..Default::default()
            }),
        ]
    }

    #[tokio::test]
    async fn keep_going_sees_unattached_rulings_and_a_handoff_requested_by_the_successor() {
        let (_dir, head, mock, work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let home = crate::realms::HOME;
        sqlx::query("UPDATE records SET fields = json_set(fields, '$.done_when', 'Publish the parser PR.') WHERE id = ?")
            .bind(&work)
            .execute(st.store.pool())
            .await
            .unwrap();
        for (id, parent, title) in [("successor", None, "Parser review successor"), ("child", Some("session"), "Review child")] {
            sqlx::query(
                "INSERT INTO sessions (id, parent_id, parent_call_id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm) \
                         VALUES (?, ?, ?, '', ?, '', 'api', 'fixture', 'idle', 2, 2, ?)",
            )
            .bind(id)
            .bind(parent)
            .bind(parent.map(|_| "delegate"))
            .bind(title)
            .bind(home)
            .execute(st.store.pool())
            .await
            .unwrap();
        }
        crate::work::attach_by(
            st,
            &work,
            &api::work::WorkRef { reference: "session:successor".into(), ..Default::default() },
            "session:session",
        )
        .await
        .unwrap();
        // Use persisted answer fields without delivering a decision wake-up to
        // the test session (the replay supplies the turns explicitly).
        let local = "Local review before any PR.";
        let default = "Leave the fixture unchanged.";
        let answers = [
            (home, "session", "Where should we review?", "answered", "carbon6", json!({"_browser_note": local, "option": null}), local),
            (home, "child", "What if the deadline passes?", "expired", "its deadline", json!({"option": default}), ""),
            (home, "successor", "Unrelated answer must not leak", "answered", "token", json!({"option": "unrelated"}), ""),
            ("other-realm", "session", "Foreign answer must not leak", "answered", "token", json!({"option": "foreign"}), ""),
            (home, "child", "Which fixture should we use?", "answered", "carbon6", json!({"option": "Local fixture"}), ""),
        ];
        for (i, (realm, source, title, state, via, answer, note)) in answers.into_iter().enumerate() {
            sqlx::query(
                "INSERT INTO decisions (kind, title, document, context, source, realm, ref, created_at, updated_at, \
                        state, answered_via, answer, note, answered_at) VALUES ('question', ?, '', ?, ?, ?, ?, 0, 0, ?, ?, ?, ?, ?)",
            )
            .bind(title)
            .bind(json!({"session": source}).to_string())
            .bind(format!("session:{source}"))
            .bind(realm)
            .bind(format!("session:{source}:fixture-{i}"))
            .bind(state)
            .bind(via)
            .bind(answer.to_string())
            .bind(note)
            .bind(i as i64 + 1)
            .execute(st.store.pool())
            .await
            .unwrap();
        }
        let old = "Publish just the parser PR.";
        let takeover = "The user asked me to take over the parser work. Please send the handoff.";
        let handoff = "Here are the parser changes. You're taking over the local review.";
        let mut events = vec![
            user(old),
            start(),
            agent("The parser change is ready."),
            end(),
            Kind::User(UserMessage {
                text: takeover.into(),
                from_session_id: "successor".into(),
                from_title: "Parser review successor".into(),
                ..Default::default()
            }),
            start(),
        ];
        events.extend(send("message_session", "handoff", handoff, false));
        events.extend([agent("I sent the handoff."), end()]);
        let (r, prompt) = checked(st, &mock, events, "done", "The successor took over.").await;
        assert!(prompt.contains(local), "the check missed the session's unattached ruling: {prompt}");
        assert!(prompt.contains(old), "the earlier scope was lost: {prompt}");
        assert!(prompt.contains(takeover) && prompt.contains(handoff), "the check missed the handoff exchange: {prompt}");
        assert!(
            prompt.contains("Attached session (session:successor): Parser review successor"),
            "the check missed the attached successor: {prompt}"
        );
        assert!(
            prompt.contains("Answer origin: deadline default (not a user ruling)") && prompt.contains(default),
            "distinguish default from ruling: {prompt}"
        );
        assert!(prompt.contains("Answer origin: API/internal or unverified"), "do not mistake API answers for user rulings: {prompt}");
        assert!(
            !prompt.contains("Unrelated answer") && !prompt.contains("Foreign answer"),
            "exclude unrelated and foreign decisions: {prompt}"
        );
        assert_eq!(r.state, "done");
        assert_eq!(r.turns, 0);
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM commands WHERE session_id = 'session' AND id LIKE 'idle:%'")
            .fetch_one(st.store.pool())
            .await
            .unwrap();
        assert_eq!(pending, 0, "a completed handoff must not start a turn");
    }

    async fn checked(st: &HeadState, mock: &MockLlm, kinds: impl IntoIterator<Item = Kind>, verdict: &str, why: &str) -> (Idle, String) {
        checked_reply(st, mock, kinds, json!({"verdict": verdict, "why": why, "left": ""})).await
    }

    async fn checked_reply(st: &HeadState, mock: &MockLlm, kinds: impl IntoIterator<Item = Kind>, reply: Value) -> (Idle, String) {
        let worker = c6_core::WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ?, connection_id = 'api' WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(st.store.pool())
            .await
            .unwrap();
        let events: Vec<_> = kinds
            .into_iter()
            .enumerate()
            .map(|(i, kind)| SessionEvent { seq: i as u64 + 1, kind: Some(kind), ..Default::default() })
            .collect();
        assert!(st.store.ingest(worker, "session", &events).await.unwrap().is_some());
        mock.push_about("Previous work left:", Reply::Text(reply.to_string()));
        set(st, "session", true).await.unwrap();
        eventually_or(
            "the idle check to settle",
            async || {
                let r = row(st, "session").await.unwrap()?;
                let prompt = mock
                    .requests()
                    .into_iter()
                    .map(|request| request["messages"].to_string())
                    .find(|prompt| prompt.contains("Previous work left:"))?;
                (r.checked_seq == events.len() as i64 && r.state != "checking").then_some((r, prompt))
            },
            || mock.log(),
        )
        .await
    }

    #[tokio::test]
    async fn keep_going_retains_standing_directions_through_short_follow_ups() {
        let (_dir, head, mock, _work) = crate::work::tests::routing_fixture().await;
        let opening = "Fix the parser and publish a PR after review.";
        let standing = "No PR until I've deployed and tested the fix locally.";
        let mut events = vec![user(opening), start(), agent("I started on the parser."), end()];
        for i in 0..22 {
            events.extend([user(&format!("Progress update {i}")), start(), agent("I noted the update."), end()]);
        }
        for text in [standing, "Yes.", "Go ahead.", "It's ready.", "Thanks.", "I see it.", "The update is done."] {
            events.extend([user(text), start(), agent("I noted the update."), end()]);
        }
        let (_, prompt) = checked(&head.state, &mock, events, "done", "The fixture is settled.").await;
        assert!(prompt.contains(standing), "short follow-ups hid a standing instruction: {prompt}");
        assert_eq!(prompt.matches(opening).count(), 1, "show the opening only once: {prompt}");
        assert!(prompt.contains("9 earlier user messages not shown"), "report how much older context was omitted: {prompt}");
        assert!(prompt.find("The update is done.").unwrap() < prompt.find(standing).unwrap(), "newest directions first: {prompt}");
    }

    async fn parser_reminder(reply: Value) -> String {
        let (_dir, head, mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let (r, _) = checked_reply(
            st,
            &mock,
            [
                user("Fix the parser fixture."),
                start(),
                agent("The fix is ready for review."),
                end(),
                user("Go."),
                start(),
                agent("I haven't tested it."),
                end(),
            ],
            reply,
        )
        .await;
        assert_eq!(r.state, "continuing");
        sqlx::query_scalar("SELECT text FROM commands WHERE session_id = 'session' AND id LIKE 'idle:%'")
            .fetch_one(st.store.pool())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn keep_going_reminder_uses_the_objective_returned_by_the_check() {
        let reminder = parser_reminder(json!({
            "verdict": "continue", "why": "Verification remains", "left": "Run the fixture locally",
            "objective": "Verify the parser locally before publication\nThis second line isn't part of the objective."
        }))
        .await;
        assert!(
            reminder.contains("Objective: Verify the parser locally before publication\n"),
            "use the check's one-line objective: {reminder}"
        );
        assert!(!reminder.contains("This second line"), "only the first line belongs in the reminder: {reminder}");
    }

    #[tokio::test]
    async fn keep_going_reminder_falls_back_to_the_opening_scope_and_latest_direction() {
        let legacy = json!({"verdict": "continue", "why": "Verification remains", "left": "Run the fixture locally"});
        let mut empty = legacy.clone();
        empty["objective"] = json!("  \n  ");
        for reply in [legacy, empty] {
            let reminder = parser_reminder(reply).await;
            let objective = reminder.lines().next().unwrap();
            assert!(objective.contains("Fix the parser fixture."), "the fallback objective lost the opening scope: {reminder}");
            assert!(objective.contains("Go."), "the fallback objective lost the latest user direction: {reminder}");
        }
    }

    #[tokio::test]
    async fn keep_going_checks_the_current_scope_and_attached_evidence_after_handoff() {
        let (_dir, head, mock, work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        sqlx::query("UPDATE records SET fields = json_set(fields, '$.done_when', 'Publish the parser PR.') WHERE id = ?")
            .bind(&work)
            .execute(st.store.pool())
            .await
            .unwrap();
        let (doc, _) =
            crate::docs::create(st, realm, &api::docs::DocNew { title: "Parser rollout design".into(), ..Default::default() }, "you")
                .await
                .unwrap();
        let decision = crate::decisions::open(
            st,
            &api::DecisionIn { kind: "question".into(), title: "How should we review the rollout?".into(), ..Default::default() },
            realm,
            "",
        )
        .await
        .unwrap();
        crate::decisions::answer(
            st,
            decision.id,
            &api::DecisionAnswer { note: "Review in a local checkout.".into(), ..Default::default() },
            "carbon6",
        )
        .await
        .unwrap();
        for reference in [format!("doc:{}", doc.summary.id), format!("decision:{}", decision.id)] {
            crate::work::attach_by(st, &work, &api::work::WorkRef { reference, ..Default::default() }, "you").await.unwrap();
        }

        let direction = "Include the lexer, review locally, and hand everything off to the successor. Do not publish.";
        let sent = "I handed you the parser and lexer changes and attached the rollout design.";
        let mut events = vec![user("Publish just the parser PR."), start(), agent("The parser is fixed."), end(), user(direction), start()];
        events.extend(send("MessageSession", "handoff", sent, false));
        events.extend([agent("The handoff is complete."), end()]);
        let (r, prompt) = checked(st, &mock, events, "done", "The successor owns the work.").await;
        assert!(prompt.contains(direction), "the check missed the user's revised scope: {prompt}");
        assert!(prompt.contains("Parser rollout design"), "the check missed the attached design: {prompt}");
        assert!(prompt.contains("Review in a local checkout."), "the check missed the attached decision's answer: {prompt}");
        assert!(prompt.contains("Work item's done when (background)"), "the old done-when was not demoted to context: {prompt}");
        assert!(prompt.contains(sent), "the check missed the handoff message: {prompt}");
        assert_eq!(r.state, "done");
        assert_eq!(r.turns, 0, "a completed handoff must not start a turn");
    }

    #[tokio::test]
    async fn keep_going_checks_session_messages_beyond_the_latest_turn() {
        let (_dir, head, mock, _work) = crate::work::tests::routing_fixture().await;
        let request = "Please send me the handoff inventory.";
        let reply = "Handoff inventory: the lexer fixture is ready.";
        let mut events = vec![user("Take over and ask for a handoff."), start()];
        events.extend(send("message_session", "request", request, false));
        events.extend(send("message_session", "failed", "This failed attempt is not a sent message.", true));
        events.extend([
            agent("The handoff request is out."),
            end(),
            Kind::User(UserMessage {
                text: reply.into(),
                from_session_id: "previous-owner".into(),
                from_title: "Previous owner".into(),
                ..Default::default()
            }),
            start(),
            agent("I received the inventory."),
            end(),
            user("Only check the lexer fixture now."),
            start(),
            agent("The lexer fixture is checked."),
            end(),
        ]);
        let (_, prompt) = checked(&head.state, &mock, events, "done", "Checked the lexer fixture.").await;
        assert!(prompt.contains(request), "the check missed the request already sent in an earlier turn: {prompt}");
        assert!(prompt.contains(reply), "the check missed the reply already received in an earlier turn: {prompt}");
        assert!(!prompt.contains("This failed attempt"), "failed calls are not evidence of a send: {prompt}");
        assert!(
            prompt.contains("Latest user direction: Only check the lexer fixture now."),
            "the first instruction still claims precedence: {prompt}"
        );
    }

    #[tokio::test]
    async fn keep_going_honors_a_turn_that_is_already_waiting_for_the_user() {
        let (_dir, head, mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let why = "Waiting for the user to confirm the local checkout is ready.";
        let (r, _) = checked(
            st,
            &mock,
            [
                user("Set up the test fixture."),
                start(),
                agent("The fixture is prepared."),
                end(),
                user("I'll prepare the checkout; wait until I say go."),
                start(),
                agent("Please say go when the checkout is ready."),
                end(),
            ],
            "wait",
            why,
        )
        .await;
        assert_eq!(r.state, "waiting_person", "an intentional wait should not be treated as a failure or enqueue a reminder");
        assert_eq!(r.why, why);
        assert_eq!(r.turns, 0);
        sweep_at(st, now_ms()).await.unwrap();
        assert_eq!(row(st, "session").await.unwrap().unwrap().state, "waiting_person");
        let pending: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM commands WHERE session_id = 'session'").fetch_one(st.store.pool()).await.unwrap();
        assert_eq!(pending, 0);

        let session = st.store.session("session").await.unwrap().unwrap();
        let text = "Go ahead; the checkout is ready.";
        let id = "user-go";
        enqueue_user(
            st,
            &NewCommand {
                id,
                session_id: &session.id,
                worker_id: session.worker_id.parse().unwrap(),
                data: crate::sessions::input_command(
                    id,
                    &session.id,
                    UserInput { text: text.into(), human_origin: true, ..Default::default() },
                ),
                text: Some(text),
            },
        )
        .await
        .unwrap();
        assert_eq!(row(st, "session").await.unwrap().unwrap().state, "ready");
        assert_eq!(metrics(st, Some("session")).await.unwrap()[0]["misses"], 0, "the requested go-ahead is not a nudge");
    }

    #[tokio::test]
    async fn blocker_walk_uses_parent_index() {
        crate::store::tests::assert_parent_walk_plan(BLOCKERS_SQL, &[Some("fixture")]).await;
    }

    #[test]
    fn process_receipt_settles_only_its_own_subscription() {
        let mut events = vec![SessionEvent {
            kind: Some(Kind::ToolResult(c6_proto::ToolResult {
                tool: "wait_for".into(),
                call_id: "fixture-wait".into(),
                output: c6_tools::subscriptions::WAIT_ACCEPTED.into(),
                ..Default::default()
            })),
            ..Default::default()
        }];
        assert!(subscribed(&events));
        events.push(SessionEvent {
            kind: Some(Kind::NoticeQueued(c6_proto::NoticeQueued {
                command_id: "liveness:fixture".into(),
                task_notice: Some(c6_proto::TaskNotice { wait_command_id: "subscription:other".into(), ..Default::default() }),
                ..Default::default()
            })),
            ..Default::default()
        });
        assert!(subscribed(&events));
        let Some(Kind::NoticeQueued(notice)) = events.last_mut().unwrap().kind.as_mut() else { unreachable!() };
        notice.task_notice.as_mut().unwrap().wait_command_id = "subscription:fixture-wait".into();
        assert!(!subscribed(&events));
    }

    #[test]
    fn repeated_left_and_the_turn_budget_stop_continuations() {
        assert!(matches!(next("continue", &Idle::default(), "Fix the test", 2), Next::Continue));
        let old = Idle { turns: 1, left_to_do: "Fix the test".into(), ..Idle::default() };
        assert!(matches!(next("continue", &old, "fix  the test", 2), Next::Stop(why) if why.contains("no progress")));
        assert!(matches!(next("continue", &old, "Write the guide", 2), Next::Continue));
        assert!(matches!(next("continue", &old, "Write the guide", 1), Next::Stop(why) if why.contains("1 continuation")));
        assert!(matches!(next("done", &old, "", 1), Next::Done));
    }

    #[test]
    fn asks_for_a_card_once_instead_of_repeating_the_blocker() {
        let mut state = Idle::default();
        assert!(matches!(next("needs_you", &state, "confirm scope", 1), Next::Card));
        state.card_requested = true;
        assert!(matches!(next("needs_you", &state, "confirm scope", 1), Next::Stop(why) if why.contains("decision card")));
    }

    #[tokio::test]
    async fn an_old_observer_cannot_close_a_new_checks_interval() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let s = st.store.session("session").await.unwrap().unwrap();
        sqlx::query("INSERT INTO session_idle (session_id, enabled) VALUES ('session', 1)").execute(st.store.pool()).await.unwrap();
        let old = row(st, "session").await.unwrap().unwrap();
        let mut tx = st.store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("UPDATE session_idle SET checked_seq = checked_seq + 1 WHERE session_id = 'session'").execute(&mut *tx).await.unwrap();
        interval(&mut tx, "session", Some("no_work_in_flight"), 20).await.unwrap();
        tx.commit().await.unwrap();
        close_snapshot_interval(st, &s, &old, 10).await.unwrap();
        assert!(metrics(st, Some("session")).await.unwrap()[0]["intervals"][0]["ended_at"].is_null());
        let current = row(st, "session").await.unwrap().unwrap();
        close_snapshot_interval(st, &s, &current, 25).await.unwrap();
        assert_eq!(metrics(st, Some("session")).await.unwrap()[0]["intervals"][0]["ended_at"], 25);
    }

    #[tokio::test]
    async fn idle_intervals_track_reason_changes_without_duplicate_samples() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let mut tx = st.store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("INSERT INTO session_idle (session_id, enabled) VALUES ('session', 0)").execute(&mut *tx).await.unwrap();
        interval(&mut tx, "session", Some("no_work_in_flight"), 10).await.unwrap();
        interval(&mut tx, "session", Some("no_work_in_flight"), 11).await.unwrap();
        interval(&mut tx, "session", Some("waiting_on_person"), 15).await.unwrap();
        interval(&mut tx, "session", None, 25).await.unwrap();
        tx.commit().await.unwrap();
        let data = metrics(st, Some("session")).await.unwrap();
        assert_eq!(
            data[0]["intervals"],
            json!([
                {"started_at": 15, "ended_at": 25, "reason": "waiting_on_person"},
                {"started_at": 10, "ended_at": 15, "reason": "no_work_in_flight"},
            ])
        );
        assert_eq!(data[0]["misses"], 0);
    }
}
