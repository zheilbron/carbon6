//! Decisions (docs/os.md §4.2): every time carbon6 needs you, in one list.
//! An agent's question (asked without stopping: the answer comes back to
//! its session as a message), a tool call or workflow step waiting for
//! approval, a question from the assistant, something to confirm or
//! provide, a dispute to settle. A decision with `ref` has something
//! waiting on it: answering it here answers that, and answering that
//! elsewhere (the session, a link) settles the decision. With a deadline,
//! an unanswered decision takes its default answer (else "no").

use std::sync::Arc;
use std::time::Duration;

use c6_api as api;
use c6_core::now_ms;
use c6_proto::{SessionEvent, session_event};
use prost::Message;
use serde_json::{Value, json};
use sqlx::Row;
use tracing::{info, warn};

use crate::realms::Caller;
use crate::{HeadState, bad_request, not_found};

const KINDS: [&str; 8] = ["approve", "choose", "confirm", "provide", "question", "dispute", "follow_up", "task"];
/// How long a tool call waits for approval on the worker (then it is "no").
const APPROVAL_WAIT_MS: i64 = 60 * 60 * 1000;
// The routing reference, never caller-supplied display context, determines
// watcher housekeeping. Task offers stay out of attention, as before.
pub(crate) const HOUSEKEEPING: &str = "(kind = 'task' OR ref LIKE 'watch:%')";
#[cfg(test)]
const STALE_MS: i64 = 7 * 86_400_000;
const SELECT_DECISION: &str = "SELECT d.*, s.status AS source_status, s.title AS source_title, s.archived AS source_archived, \
    root.id AS root_session, root.title AS root_session_title, \
    COALESCE((SELECT value FROM settings WHERE key = 'decision_stale_days@' || d.realm), \
             (SELECT value FROM settings WHERE key = 'decision_stale_days'), '7') AS stale_days, \
    EXISTS (SELECT 1 FROM records w WHERE w.realm = d.realm AND w.collection = 'work' \
      AND json_extract(w.fields, '$.status') IN ('done', 'dropped') \
      AND (w.id = json_extract(d.context, '$.work') OR EXISTS (SELECT 1 FROM json_each(w.fields, '$.attached') a \
        WHERE json_extract(a.value, '$.ref') = 'decision:' || d.id))) AS work_closed FROM decisions d \
    LEFT JOIN sessions s ON s.realm = d.realm AND s.id = CASE WHEN d.ref LIKE 'watch:%' \
    THEN json_extract(d.context, '$.watcher_session') ELSE json_extract(d.context, '$.session') END \
    LEFT JOIN sessions root ON root.realm = s.realm AND root.id = (\
        WITH RECURSIVE ancestors(id, parent_id, parent_call_id) AS (\
            SELECT s.id, s.parent_id, s.parent_call_id UNION \
            SELECT p.id, p.parent_id, p.parent_call_id FROM sessions p JOIN ancestors a ON p.id = a.parent_id \
            WHERE a.parent_call_id IS NOT NULL AND p.realm = s.realm\
        ) SELECT a.id FROM ancestors a WHERE a.parent_call_id IS NULL OR NOT EXISTS \
            (SELECT 1 FROM sessions p WHERE p.id = a.parent_id AND p.realm = s.realm) LIMIT 1)";

#[allow(clippy::too_many_arguments)] // Pure predicate with an injected clock and threshold.
fn stale_reason(
    d: &api::Decision,
    reference: &str,
    source_status: Option<&str>,
    source_archived: bool,
    work_closed: bool,
    now: i64,
    days: u32,
) -> Option<&'static str> {
    if !matches!(d.state.as_str(), "open" | "snoozed")
        || d.deadline.is_some()
        || d.answer.is_some()
        || !(reference.starts_with("watch:") || ordinary_request(d, reference))
    {
        return None;
    }
    if source_archived {
        Some("The raising session was archived.")
    } else if matches!(source_status, Some("failed" | "cancelled" | "stopped" | "ended")) {
        Some("The raising session ended.")
    } else if work_closed {
        Some("The referenced work was closed.")
    } else if decision_activity_at(d) <= now.saturating_sub(i64::from(days.clamp(1, 3650)) * 86_400_000) {
        Some("The request has had no activity for the configured stale threshold.")
    } else {
        None
    }
}

fn decision_activity_at(d: &api::Decision) -> i64 {
    let backfill = &d.context["_decision_backfill"];
    if backfill["revised_at"].as_i64() == Some(d.updated_at) {
        backfill["activity_at"].as_i64().unwrap_or(d.updated_at)
    } else {
        d.updated_at
    }
}

fn ordinary_request(d: &api::Decision, reference: &str) -> bool {
    reference.starts_with("session:") && matches!(d.kind.as_str(), "question" | "choose" | "confirm" | "follow_up")
}

fn request_raiser(reference: &str) -> Option<&str> {
    let (session, _) = reference.strip_prefix("session:")?.split_once(':')?;
    Some(session)
}

/// Keep live IDs disjoint from SQLite's normal sequence while remaining
/// exactly representable in the browser. No lookup ever falls back to SQL.
const LIVE_ID: i64 = 1 << 52;

pub(crate) fn is_live(id: i64) -> bool {
    id >= LIVE_ID
}

#[derive(Default)]
pub(crate) struct LiveDecisions(std::sync::Mutex<std::collections::HashMap<i64, LiveDecision>>);

#[derive(Clone)]
struct LiveDecision {
    decision: api::Decision,
    reference: String,
    session: String,
    worker: c6_core::WorkerId,
    epoch: i64,
    connection: u64,
}

impl LiveDecision {
    async fn available(&self, st: &HeadState) -> bool {
        st.store.session(&self.session).await.ok().flatten().is_some_and(|s| {
            s.incognito
                && s.archived == 0
                && !matches!(s.status.as_str(), "stopped" | "failed")
                && s.worker_id == self.worker.to_string()
                && s.ownership_epoch == self.epoch
                && s.realm == self.decision.realm
        }) && st.registry.connection_stamp(self.worker).live == Some(self.connection)
    }
}

fn live_changed(st: &HeadState) {
    st.registry.bump();
    st.attention.changed();
}

async fn live_get(st: &HeadState, id: i64) -> Option<LiveDecision> {
    let card = st.live_decisions.0.lock().unwrap().get(&id).cloned()?;
    if card.available(st).await {
        Some(card)
    } else {
        live_remove(st, id);
        None
    }
}

fn live_remove(st: &HeadState, id: i64) {
    if st.live_decisions.0.lock().unwrap().remove(&id).is_some() {
        live_changed(st);
    }
}

async fn live_cards(st: &HeadState, realm: Option<&str>) -> Vec<LiveDecision> {
    let ids: Vec<_> = st
        .live_decisions
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, c)| realm.is_none_or(|r| r == c.decision.realm))
        .map(|(id, _)| *id)
        .collect();
    let mut out = Vec::new();
    for id in ids {
        if let Some(card) = live_get(st, id).await {
            out.push(card);
        }
    }
    out.sort_by_key(|c| (std::cmp::Reverse(c.decision.updated_at), c.decision.id));
    out
}

async fn open_live(
    st: &HeadState,
    d: &api::DecisionIn,
    realm: &str,
    reference: &str,
    replaces: &[i64],
    session: &str,
) -> anyhow::Result<api::Decision> {
    validate_case(d)?;
    if !matches!(reference.split(':').next(), Some("session" | "approval" | "question")) {
        return Err(crate::forbidden("this decision is not available in incognito"));
    }
    let row = st
        .store
        .session(session)
        .await?
        .filter(|s| s.incognito && s.realm == realm && s.archived == 0)
        .ok_or_else(|| not_found("no such incognito session"))?;
    let worker = row.worker_id.parse()?;
    let connection = st.registry.connection_stamp(worker).live.ok_or_else(|| bad_request("the session is not connected"))?;
    let now = now_ms();
    let mut cards = st.live_decisions.0.lock().unwrap();
    if !st.store.is_incognito(session) {
        return Err(not_found("no such incognito session"));
    }
    if let Some(c) = cards.values().find(|c| c.reference == reference && c.session == session && c.connection == connection) {
        return Ok(c.decision.clone());
    }
    if replaces.iter().any(|id| !cards.get(id).is_some_and(|c| c.session == session && c.connection == connection)) {
        return Err(bad_request("the replaced incognito request is no longer open"));
    }
    let id = loop {
        let id = LIVE_ID | (uuid::Uuid::now_v7().as_u128() as i64 & (LIVE_ID - 1));
        if !cards.contains_key(&id) {
            break id;
        }
    };
    if cards.len() >= 1024 {
        return Err(bad_request("too many open incognito requests"));
    }
    let mut context = d.context.as_object().cloned().unwrap_or_default();
    context.insert("session".into(), json!(session));
    context.insert("incognito".into(), json!(true));
    context.insert("decision_class".into(), json!("blocking"));
    if !replaces.is_empty() {
        context.insert("supersedes".into(), json!(replaces));
    }
    let decision = api::Decision {
        id,
        realm: realm.into(),
        kind: if KINDS.contains(&d.kind.as_str()) { d.kind.clone() } else { "question".into() },
        title: d.title.trim().into(),
        document: d.document.trim().into(),
        presentation: d.presentation.clone(),
        context: Value::Object(context),
        source: format!("session:{session}"),
        priority: if matches!(d.priority.as_str(), "high" | "low") { d.priority.clone() } else { "normal".into() },
        group: d.group.clone(),
        options: d.options.clone(),
        form: d.form.clone(),
        state: "open".into(),
        snooze_until: None,
        // In incognito an answer must come from the console, never a default.
        deadline: d.deadline,
        default_answer: None,
        answer: None,
        note: String::new(),
        answered_via: String::new(),
        answered_at: None,
        waiting: true,
        sessions: Vec::new(),
        count: 1,
        created_at: now,
        updated_at: now,
    };
    for old in replaces {
        cards.remove(old);
    }
    cards.insert(
        id,
        LiveDecision {
            decision: decision.clone(),
            reference: reference.into(),
            session: session.into(),
            worker,
            epoch: row.ownership_epoch,
            connection,
        },
    );
    drop(cards);
    live_changed(st);
    let approval = reference.starts_with("approval:");
    st.notifier.send(crate::notify::Note {
        event: if approval { "approval" } else { "decision" },
        title: "An incognito session needs your attention".into(),
        priority: "normal",
        ..Default::default()
    });
    Ok(decision)
}

fn decision_of(r: &sqlx::sqlite::SqliteRow) -> api::Decision {
    let json_col = |c: &str| serde_json::from_str::<Value>(&r.get::<String, _>(c)).unwrap_or(Value::Null);
    let reference: String = r.get("ref");
    let mut context = json_col("context");
    if !context.is_object() {
        context = json!({});
    }
    for key in ["stale_reason", "source_session_status", "source_session_title", "root_session", "root_session_title"] {
        context.as_object_mut().unwrap().remove(key);
    }
    let presentation = context.as_object_mut().and_then(|c| c.remove("_presentation")).and_then(|v| serde_json::from_value(v).ok());
    let source_status = r.try_get::<Option<String>, _>("source_status").ok().flatten();
    let source_archived = r.try_get::<Option<i64>, _>("source_archived").ok().flatten() == Some(1);
    let work_closed = r.try_get::<i64, _>("work_closed").ok() == Some(1);
    let stale_days = r.try_get::<String, _>("stale_days").ok().and_then(|v| v.parse::<u32>().ok()).unwrap_or(7);
    context["decision_class"] =
        json!(if reference.starts_with("watch:") || r.get::<String, _>("kind") == "task" { "housekeeping" } else { "blocking" });
    if let Some(status) = &source_status {
        context["source_session_status"] = json!(if source_archived { "archived" } else { status.as_str() });
    }
    if let Ok(Some(title)) = r.try_get::<Option<String>, _>("source_title") {
        context["source_session_title"] = json!(title);
    }
    for key in ["root_session", "root_session_title"] {
        if let Ok(Some(value)) = r.try_get::<Option<String>, _>(key) {
            context[key] = json!(value);
        }
    }
    let mut d = api::Decision {
        id: r.get("id"),
        realm: r.get("realm"),
        kind: r.get("kind"),
        title: r.get("title"),
        document: r.get("document"),
        context,
        presentation,
        source: r.get("source"),
        priority: r.get("priority"),
        group: r.get("grp"),
        options: serde_json::from_value(json_col("options")).unwrap_or_default(),
        form: serde_json::from_value(json_col("form")).unwrap_or_default(),
        state: r.get("state"),
        snooze_until: r.get("snooze_until"),
        deadline: r.get("deadline"),
        default_answer: r.get("default_answer"),
        answer: r.get::<Option<String>, _>("answer").and_then(|a| {
            let mut answer: Value = serde_json::from_str(&a).ok()?;
            if let Some(fields) = answer.as_object_mut() {
                fields.remove("_browser_note");
                fields.remove("_review_batch");
            }
            Some(answer)
        }),
        note: r.get("note"),
        answered_via: r.get("answered_via"),
        answered_at: r.get("answered_at"),
        // Watcher suggestions and task offers do not block the raising agent.
        waiting: !reference.is_empty() && !reference.starts_with("task:") && !reference.starts_with("watch:"),
        sessions: serde_json::from_str(&r.get::<String, _>("sessions")).unwrap_or_default(),
        count: r.get::<i64, _>("count") as u32,
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    };
    if let Some(reason) = stale_reason(&d, &reference, source_status.as_deref(), source_archived, work_closed, now_ms(), stale_days) {
        d.context["stale_reason"] = json!(reason);
    }
    d
}

/// Opens a decision in `realm`, with `reference` naming what waits on it
/// (empty: nothing). An open one of the same group there is raised again
/// instead; so is an open one with the same reference.
pub async fn open(st: &HeadState, d: &api::DecisionIn, realm: &str, reference: &str) -> anyhow::Result<api::Decision> {
    open_replacing(st, d, realm, reference, &[]).await
}

fn validate_case(d: &api::DecisionIn) -> anyhow::Result<()> {
    if d.title.trim().is_empty() || d.title.trim().len() > 500 {
        return Err(bad_request("a decision needs a title (up to 500 characters)"));
    }
    let mut labels = std::collections::HashSet::new();
    if d.options.iter().any(|o| o.label.trim().is_empty() || !labels.insert(&o.label)) {
        return Err(bad_request("every option needs a distinct nonempty label"));
    }
    if let Some(def) = &d.default_answer
        && !d.options.iter().any(|o| &o.label == def)
    {
        return Err(bad_request(format!("the default answer {def:?} is not one of the options")));
    }
    if let Some(label) = d.presentation.as_ref().and_then(|p| p.recommendation.as_ref()).and_then(|r| r.option.as_ref())
        && !d.options.iter().any(|o| &o.label == label)
    {
        return Err(bad_request("the recommendation must name an exact offered option"));
    }
    Ok(())
}

async fn open_replacing(
    st: &HeadState,
    d: &api::DecisionIn,
    realm: &str,
    reference: &str,
    replaces: &[i64],
) -> anyhow::Result<api::Decision> {
    validate_case(d)?;
    let session = reference
        .split_once(':')
        .and_then(|(kind, rest)| matches!(kind, "session" | "approval" | "question").then(|| rest.split(':').next()).flatten());
    for source in [session, d.source.strip_prefix("session:"), d.context["session"].as_str()].into_iter().flatten() {
        if st.store.is_incognito(source) {
            return open_live(st, d, realm, reference, replaces, source).await;
        }
    }
    let mut context = d.context.as_object().cloned().unwrap_or_default();
    for key in [
        "_presentation",
        "_decision_metrics",
        "_decision_backfill",
        "supersede_candidates",
        "closed_without_answer",
        "supersedes",
        "superseded_by",
        "decision_class",
        "stale_reason",
        "source_session_status",
        "source_session_title",
        "root_session",
        "root_session_title",
    ] {
        context.remove(key);
    }
    if let Some(presentation) = &d.presentation {
        let mut presentation = presentation.clone();
        presentation.supersedes = replaces.to_vec();
        context.insert("_presentation".into(), serde_json::to_value(presentation)?);
    }
    if !replaces.is_empty() {
        context.insert("supersedes".into(), json!(replaces));
    }
    let context = Value::Object(context).to_string();
    let title = d.title.trim();
    let kind = if KINDS.contains(&d.kind.as_str()) { d.kind.as_str() } else { "question" };
    let priority = if matches!(d.priority.as_str(), "high" | "low") { d.priority.as_str() } else { "normal" };
    let now = now_ms();
    let same: Option<i64> = if !reference.is_empty() {
        sqlx::query_scalar("SELECT id FROM decisions WHERE ref = ? AND realm = ? AND state IN ('open', 'snoozed') ORDER BY id LIMIT 1")
            .bind(reference)
            .bind(realm)
            .fetch_optional(&st.store.pool)
            .await?
    } else if !d.group.is_empty() {
        sqlx::query_scalar("SELECT id FROM decisions WHERE grp = ? AND realm = ? AND state IN ('open', 'snoozed') LIMIT 1")
            .bind(&d.group)
            .bind(realm)
            .fetch_optional(&st.store.pool)
            .await?
    } else {
        None
    };
    if let Some(id) = same {
        let _guard = crate::card_chat::lock(st, id).await;
        if reference.starts_with(crate::fabric::CLEANUP_REFERENCE) {
            let prior_priority = get(st, id).await?.map(|decision| decision.priority);
            // Keep the display, inventory, and selection revision together.
            // An answer uses the same lock while it spends the selection.
            let updated = sqlx::query(
                "UPDATE decisions SET count = count + 1, updated_at = MAX(?, updated_at + 1), document = ?, context = ?, options = ?, form = ?, \
                 priority = CASE WHEN priority = 'high' THEN priority ELSE ? END \
                 WHERE id = ? AND state IN ('open', 'snoozed')",
            )
            .bind(now)
            .bind(&d.document)
            .bind(&context)
            .bind(serde_json::to_string(&d.options)?)
            .bind(serde_json::to_string(&d.form)?)
            .bind(priority)
            .bind(id)
            .execute(&st.store.pool)
            .await?;
            if updated.rows_affected() > 0 {
                st.registry.bump();
                st.attention.changed();
                let updated = get(st, id).await?.ok_or_else(|| anyhow::anyhow!("decision gone"))?;
                if priority == "high" && prior_priority.as_deref() != Some("high") {
                    announce(st, &updated, reference).await;
                }
                return Ok(updated);
            }
            // This card was answered while the refresh waited; open a new one.
        } else {
            // A structured case is one snapshot: do not combine its original
            // recommendation/trade-offs with a later producer's document.
            // A changed question should explicitly supersede this request.
            let updated = sqlx::query(
                "UPDATE decisions SET count = count + 1, updated_at = MAX(?, updated_at + 1), \
                 document = CASE WHEN json_type(context, '$._presentation') = 'object' OR ? = '' THEN document ELSE ? END \
                 WHERE id = ? AND state IN ('open', 'snoozed')",
            )
            .bind(now)
            .bind(&d.document)
            .bind(&d.document)
            .bind(id)
            .execute(&st.store.pool)
            .await?;
            if updated.rows_affected() > 0 {
                st.registry.bump();
                st.attention.changed();
                return get(st, id).await?.ok_or_else(|| anyhow::anyhow!("decision gone"));
            }
        }
    }
    let mut tx = st.store.pool.begin().await?;
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO decisions (kind, title, document, context, source, priority, grp, created_at, updated_at, realm, options, form, \
         deadline, default_answer, ref) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
    )
    .bind(kind)
    .bind(title)
    .bind(d.document.trim())
    .bind(context)
    .bind(if d.source.is_empty() { "you" } else { d.source.as_str() })
    .bind(priority)
    .bind(&d.group)
    .bind(now)
    .bind(now)
    .bind(realm)
    .bind(serde_json::to_string(&d.options)?)
    .bind(serde_json::to_string(&d.form)?)
    .bind(d.deadline)
    .bind(&d.default_answer)
    .bind(reference)
    .fetch_one(&mut *tx)
    .await?;
    for &old in replaces {
        let reason = format!("Replaced by decision #{id}.");
        close_row(&mut tx, old, "superseded", &reason, Some(id)).await?;
    }
    // Commit the quiet observation with the new card, never on refresh, answer
    // or closure. The existing progress path journals it without waking a turn.
    let notice_worker = if reference.starts_with("session:") {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT_DECISION} WHERE d.id = ?"))).bind(id).fetch_one(&mut *tx).await?;
        queue_root_notice(&mut tx, &decision_of(&row)).await?
    } else {
        None
    };
    tx.commit().await?;
    if let Some(worker) = notice_worker {
        st.registry.deliver(worker);
    }
    st.registry.bump();
    st.attention.changed();
    let decision = get(st, id).await?.ok_or_else(|| anyhow::anyhow!("decision gone"))?;
    for &old in replaces {
        publish_closed(st, old).await;
    }
    announce(st, &decision, reference).await;
    crate::triggers::on_decision(st, &decision, "opened").await;
    if let Some(session) = reference.strip_prefix("approval:").and_then(|r| r.split(':').next()) {
        crate::triggers::on_session(st, session, "needs_approval", &decision.title).await;
    }
    Ok(decision)
}

async fn queue_root_notice(tx: &mut sqlx::SqliteConnection, d: &api::Decision) -> anyhow::Result<Option<c6_core::WorkerId>> {
    let (Some(source), Some(root)) = (d.context["session"].as_str(), d.context["root_session"].as_str()) else {
        return Ok(None);
    };
    if source == root {
        return Ok(None);
    }
    let worker: String = sqlx::query_scalar("SELECT worker_id FROM sessions WHERE id = ? AND realm = ?")
        .bind(root)
        .bind(&d.realm)
        .fetch_one(&mut *tx)
        .await?;
    let worker = worker.parse()?;
    let title = d.context["source_session_title"].as_str().filter(|t| !t.is_empty()).unwrap_or(source);
    let text = format!("subagent {title} is waiting on the user: {}", d.title);
    let id = format!("subagent:decision:{}:waiting", d.id);
    let command = c6_proto::SessionCommand {
        command_id: id.clone(),
        session_id: root.into(),
        ownership_epoch: 0,
        kind: Some(c6_proto::session_command::Kind::DelegationEnded(c6_proto::DelegationEnded {
            child_session_id: source.into(),
            reason: c6_proto::TurnEndReason::Completed as i32,
            report: text.clone(),
            wake: false,
            task_notice: Some(c6_proto::TaskNotice {
                kind: "subagent".into(),
                title: title.into(),
                session_id: source.into(),
                status: "progress".into(),
                markdown: text,
                ..Default::default()
            }),
            ..Default::default()
        })),
    };
    crate::store::insert_command(
        tx,
        &crate::store::NewCommand { id: &id, session_id: root, worker_id: worker, data: command.encode_to_vec(), text: None },
        false,
    )
    .await?;
    Ok(Some(worker))
}

/// Tells you about a new decision (approvals have their own notification,
/// with their link; those you raised yourself, and task cards, need none).
async fn announce(st: &HeadState, d: &api::Decision, reference: &str) {
    // Task cards aren't urgent: they wait in their session and in Decisions.
    if reference.starts_with("approval:")
        || reference.starts_with("workflow:")
        || d.source == "you"
        || d.context["decision_class"] == "housekeeping"
    {
        return;
    }
    let cleanup = reference.starts_with(crate::fabric::CLEANUP_REFERENCE);
    let memory_publish = reference.starts_with(crate::memory::PUBLISH_REF);
    let actionable = !d.options.is_empty()
        && !cleanup
        && !memory_publish
        && !reference.starts_with("contract:")
        && !reference.starts_with("line:")
        && !reference.starts_with("topology:")
        && !reference.starts_with("settings-proposal:");
    st.notifier.send(crate::notify::Note {
        event: "decision",
        title: format!("Decision needed: {}", d.title),
        message: if cleanup {
            d.presentation
                .as_ref()
                .map(|p| {
                    format!(
                        "{}\n\n{}\n\nOpen the review card to choose output to remove, or keep it and investigate Machines.",
                        p.situation, p.impact
                    )
                })
                .unwrap_or_else(|| "Storage is low. Review the storage inventory in Decisions and Machines in your console.".into())
        } else if memory_publish {
            "Review the exact proposed copy in your admin console. Nothing is shared without your approval.".into()
        } else {
            d.document.chars().take(600).collect()
        },
        priority: if d.priority == "high" { "high" } else { "normal" },
        // Policy acceptance needs the browser's authenticated origin, not
        // an actionable notification bearer link.
        session_id: actionable.then(|| "dc:".to_owned()),
        call_id: actionable.then(|| d.id.to_string()),
        labels: if cleanup { serde_json::from_value(d.context["worker_labels"].clone()).unwrap_or_default() } else { Vec::new() },
        // Cleanup requires the console's authenticated origin. Link to the
        // actual card without minting an approval bearer for file deletion.
        path: decision_root_path(d).or_else(|| (cleanup || memory_publish).then(|| format!("/admin/decisions/{}", d.id))),
    });
}

fn decision_root_path(d: &api::Decision) -> Option<String> {
    let root = d.context["root_session"].as_str()?;
    (d.context["session"].as_str()? != root).then(|| format!("/sessions/{root}#decision-{}", d.id))
}

pub async fn get(st: &HeadState, id: i64) -> anyhow::Result<Option<api::Decision>> {
    if is_live(id) {
        return Ok(live_get(st, id).await.map(|card| card.decision));
    }
    Ok(sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT_DECISION} WHERE d.id = ?")))
        .bind(id)
        .fetch_optional(&st.store.pool)
        .await?
        .as_ref()
        .map(decision_of))
}

pub(crate) struct IdleAnswer {
    pub id: i64,
    pub title: String,
    pub origin: String,
    pub option: String,
    pub note: String,
}

/// Scope evidence for Keep going. Trust the session-assigned routing ref, not
/// caller-supplied context. Use the ref index per tree member and primary keys
/// for attachments; UNION deduplicates before the shared newest-first limit.
pub(crate) async fn recent_idle_answers(st: &HeadState, realm: &str, session: &str, attached: &[i64]) -> anyhow::Result<Vec<IdleAnswer>> {
    let rows = sqlx::query_as::<_, (i64, String, String, String, String)>(
        "WITH RECURSIVE tree(id) AS (
            SELECT ?1 UNION SELECT s.id FROM sessions s JOIN tree t ON s.parent_id = t.id
            WHERE s.parent_call_id IS NOT NULL AND s.realm = ?2
         ), candidates(id) AS (
            SELECT d.id FROM tree t CROSS JOIN decisions d INDEXED BY decisions_ref
              WHERE d.ref >= ('session:' || t.id || ':') AND d.ref < ('session:' || t.id || ';')
            UNION SELECT value FROM json_each(?3)
         )
         SELECT d.id, d.title,
             CASE WHEN d.state = 'expired' THEN 'deadline default (not a user ruling)'
                  WHEN json_type(d.answer, '$._browser_note') = 'text' THEN 'user (verified browser answer)'
                  ELSE 'API/internal or unverified' END,
             CASE WHEN json_type(d.answer, '$.option') = 'text' THEN d.answer ->> '$.option' ELSE '' END, d.note
         FROM candidates c JOIN decisions d ON d.id = c.id
         WHERE d.realm = ?2 AND d.answered_at IS NOT NULL
           AND (d.state = 'answered' OR (d.state = 'expired' AND d.answered_via = 'its deadline'))
           AND d.kind IN ('choose', 'question', 'confirm', 'follow_up')
           AND (d.ref = '' OR d.ref LIKE 'session:%')
           AND (length(trim(d.note)) > 0 OR json_type(d.answer, '$.option') = 'text')
         ORDER BY d.answered_at DESC, d.id DESC LIMIT 4",
    )
    .bind(session)
    .bind(realm)
    .bind(serde_json::to_string(attached)?)
    .fetch_all(st.store.pool())
    .await?;
    Ok(rows.into_iter().map(|(id, title, origin, option, note)| IdleAnswer { id, title, origin, option, note }).collect())
}

/// Decisions in a state ("open" includes snoozed ones whose time has
/// come), that the caller may see.
pub async fn list(st: &HeadState, state: &str, caller: &Caller) -> anyhow::Result<Vec<api::Decision>> {
    let now = now_ms();
    let rows =
        match state {
            "" | "open" => sqlx::query(sqlx::AssertSqlSafe(format!(
                "{SELECT_DECISION} WHERE (d.state = 'open' OR (d.state = 'snoozed' AND d.snooze_until <= ?)) AND (? IS NULL OR d.realm = ?) \
                 ORDER BY {HOUSEKEEPING}, (d.ref = '' OR d.ref LIKE 'task:%'), CASE d.priority WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END, d.grp, d.updated_at DESC, d.id DESC",
            )))
            .bind(now)
            .bind(caller.listing_realm())
            .bind(caller.listing_realm())
            .fetch_all(&st.store.pool)
            .await?,
            s => {
                sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT_DECISION} WHERE d.state = ? AND (? IS NULL OR d.realm = ?) ORDER BY d.updated_at DESC, d.id DESC LIMIT 200")))
                    .bind(s)
                    .bind(caller.listing_realm())
                    .bind(caller.listing_realm())
                    .fetch_all(&st.store.pool)
                    .await?
            }
        };
    let mut out: Vec<_> = rows.iter().map(decision_of).collect();
    if matches!(state, "" | "open") && caller.human_origin(st.auth.required) {
        out.splice(0..0, live_cards(st, caller.listing_realm()).await.into_iter().map(|c| c.decision));
    }
    Ok(out)
}

/// A session's and its delegated descendants' open decisions, to answer
/// without opening nested threads. Tool approvals and questions remain in
/// their source logs and the waiting list. Side chats are independent.
fn of_session_sql() -> String {
    format!(
        "WITH RECURSIVE agents(id) AS (\
             SELECT id FROM sessions WHERE id = ?1 \
             UNION SELECT s.id FROM sessions s JOIN agents a ON s.parent_id = a.id \
             WHERE s.parent_call_id IS NOT NULL AND +s.realm = (SELECT realm FROM sessions WHERE id = ?1)\
         ) {SELECT_DECISION} WHERE (d.state = 'open' OR (d.state = 'snoozed' AND d.snooze_until <= ?2)) AND (?3 IS NULL OR d.realm = ?3) \
         AND (json_extract(d.context, '$.session') IN (SELECT id FROM agents) OR EXISTS (SELECT 1 FROM json_each(d.sessions) WHERE value = ?1)) \
         AND d.ref NOT LIKE 'approval:%' AND d.ref NOT LIKE 'question:%' ORDER BY d.created_at, d.id",
    )
}

pub async fn of_session(st: &HeadState, session_id: &str, caller: &Caller) -> anyhow::Result<Vec<api::Decision>> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(of_session_sql()))
        .bind(session_id)
        .bind(now_ms())
        .bind(caller.listing_realm())
        .fetch_all(&st.store.pool)
        .await?;
    let mut out: Vec<_> = rows.iter().map(decision_of).collect();
    for card in live_for_session(st, session_id, caller).await? {
        if card.reference.starts_with("session:") {
            out.push(card.decision);
        }
    }
    Ok(out)
}

async fn live_for_session(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<Vec<LiveDecision>> {
    if !caller.human_origin(st.auth.required) {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for card in live_cards(st, caller.listing_realm()).await {
        let mut session = card.session.clone();
        loop {
            if session == id {
                out.push(card);
                break;
            }
            let Some(row) = st.store.session(&session).await? else { break };
            let Some(parent) = row.parent_id.filter(|_| row.parent_call_id.is_some() && row.realm == card.decision.realm) else { break };
            session = parent;
        }
    }
    Ok(out)
}

pub(crate) async fn live_attention(st: &HeadState, caller: &Caller, id: Option<&str>) -> anyhow::Result<Vec<api::AttentionItem>> {
    if !caller.human_origin(st.auth.required) {
        return Ok(Vec::new());
    }
    let cards = if let Some(id) = id { live_for_session(st, id, caller).await? } else { live_cards(st, caller.listing_realm()).await };
    Ok(cards
        .into_iter()
        .map(|c| {
            let d = c.decision;
            let mut parts = c.reference.splitn(3, ':');
            let (kind, call_id) = match (parts.next(), parts.next(), parts.next()) {
                (Some("approval"), _, Some(call)) => ("approval", Some(call.into())),
                (Some("question"), _, Some(call)) => ("question", Some(call.into())),
                _ => ("decision", None),
            };
            api::AttentionItem {
                key: format!("decision:{}", d.id),
                kind: kind.into(),
                title: d.title,
                at: d.updated_at,
                session_id: Some(c.session),
                call_id,
                decision_id: Some(d.id),
                realm: Some(d.realm),
                ..Default::default()
            }
        })
        .collect())
}

pub(crate) fn erase_live(st: &HeadState, ids: &[crate::store::SessionRow]) {
    let mut cards = st.live_decisions.0.lock().unwrap();
    let before = cards.len();
    cards.retain(|_, c| !ids.iter().any(|row| row.id == c.session));
    let changed = before != cards.len();
    drop(cards);
    if changed {
        live_changed(st);
    }
}

pub async fn open_count(st: &HeadState, caller: &Caller) -> anyhow::Result<i64> {
    let stored: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM decisions WHERE (state = 'open' OR (state = 'snoozed' AND snooze_until <= ?)) AND NOT {HOUSEKEEPING} AND (? IS NULL OR realm = ?)"
    )))
    .bind(now_ms())
    .bind(caller.listing_realm())
    .bind(caller.listing_realm())
    .fetch_one(&st.store.pool)
    .await?;
    Ok(stored + if caller.human_origin(st.auth.required) { live_cards(st, caller.listing_realm()).await.len() as i64 } else { 0 })
}

pub(crate) async fn review_count(st: &HeadState, caller: &Caller) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM decisions WHERE (state = 'open' OR (state = 'snoozed' AND snooze_until <= ?)) AND {HOUSEKEEPING} AND (? IS NULL OR realm = ?)"
    )))
    .bind(now_ms())
    .bind(caller.listing_realm())
    .bind(caller.listing_realm())
    .fetch_one(&st.store.pool)
    .await?)
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct DecisionBatch {
    pub ids: Vec<i64>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct ReviewBatch {
    pub ids: Vec<i64>,
    /// The displayed `updated_at` of each selected decision, keyed by ID.
    pub expected_updated_at: std::collections::BTreeMap<i64, i64>,
}

fn checked_ids(ids: &[i64]) -> anyhow::Result<Vec<i64>> {
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.len() != ids.len() || !(1..=50).contains(&sorted.len()) || sorted[0] <= 0 {
        return Err(bad_request("choose 1 to 50 distinct decision IDs"));
    }
    Ok(sorted)
}

async fn reference_of(st: &HeadState, id: i64) -> anyhow::Result<String> {
    if is_live(id) {
        return live_get(st, id).await.map(|c| c.reference).ok_or_else(|| not_found("no such decision"));
    }
    Ok(sqlx::query_scalar("SELECT ref FROM decisions WHERE id = ?").bind(id).fetch_one(&st.store.pool).await?)
}

async fn close_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: i64,
    state: &str,
    reason: &str,
    replacement: Option<i64>,
) -> anyhow::Result<()> {
    let now = now_ms();
    let changed = sqlx::query(
        "UPDATE decisions SET state = ?, answer = NULL, answered_via = '', answered_at = NULL, note = ?, updated_at = ?, \
         snooze_until = NULL, context = json_set(context, '$.closed_without_answer', ?, '$.superseded_by', ?) \
         WHERE id = ? AND answer IS NULL AND state IN ('open', 'snoozed')",
    )
    .bind(state)
    .bind(reason)
    .bind(now)
    .bind(reason)
    .bind(replacement)
    .bind(id)
    .execute(&mut **tx)
    .await?;
    if changed.rows_affected() == 0 {
        return Err(bad_request(format!("decision {id} is not an unanswered open or snoozed request")));
    }
    Ok(())
}

async fn publish_closed(st: &HeadState, id: i64) {
    st.registry.bump();
    st.attention.changed();
    if let Ok(Some(d)) = get(st, id).await {
        // In particular, never call act() or dispatch an answered decision.
        crate::triggers::on_decision(st, &d, &d.state).await;
        let reference = reference_of(st, id).await.unwrap_or_default();
        if let Some(session) = request_raiser(&reference) {
            let text = format!("Decision #{} ({}) closed without an answer: {}\nNo user ruling was made.", d.id, d.title, d.note);
            if let Err(e) = crate::sessions::send_input(st, session, &api::SendMessage { text, ..Default::default() }).await {
                warn!(decision = id, %session, "delivering closure notice: {e:#}");
            }
        }
    }
}

pub(crate) async fn close_stale(st: &HeadState, ids: &[i64], caller: &Caller) -> anyhow::Result<Vec<api::Decision>> {
    if !caller.human_origin(st.auth.required) {
        return Err(crate::forbidden("only the user may close stale decisions"));
    }
    let mut guards = Vec::new();
    for id in checked_ids(ids)? {
        guards.push(crate::card_chat::lock(st, id).await);
    }
    let mut eligible = Vec::new();
    for &id in ids {
        let d = get(st, id).await?.filter(|d| caller.sees(&d.realm)).ok_or_else(|| not_found("no such decision"))?;
        let reason = d.context["stale_reason"]
            .as_str()
            .ok_or_else(|| bad_request(format!("decision {id} is not stale or cannot be closed in bulk")))?;
        eligible.push((id, reason.to_owned()));
    }
    let mut tx = st.store.pool.begin().await?;
    for (id, reason) in eligible {
        close_row(&mut tx, id, "closed", &reason, None).await?;
    }
    tx.commit().await?;
    drop(guards);
    let mut closed = Vec::new();
    for &id in ids {
        publish_closed(st, id).await;
        closed.push(get(st, id).await?.ok_or_else(|| not_found("no such decision"))?);
    }
    Ok(closed)
}

pub(crate) async fn review_recommended(st: &HeadState, req: &ReviewBatch, caller: &Caller) -> anyhow::Result<Vec<api::Decision>> {
    if !caller.human_origin(st.auth.required) {
        return Err(crate::forbidden("only the user may apply recommendations"));
    }
    let order = checked_ids(&req.ids)?;
    if !order.iter().copied().eq(req.expected_updated_at.keys().copied()) {
        return Err(bad_request("include the displayed updated_at for each selected decision"));
    }
    let mut guards = Vec::new();
    for id in order {
        guards.push(crate::card_chat::lock(st, id).await);
    }
    let mut eligible = Vec::new();
    for &id in &req.ids {
        let d = get(st, id).await?.filter(|d| caller.sees(&d.realm)).ok_or_else(|| not_found("no such decision"))?;
        if req.expected_updated_at.get(&id) != Some(&d.updated_at) {
            return Err(crate::conflict(format!("decision {id} changed; refresh and review it before applying its recommendation")));
        }
        let reference = reference_of(st, id).await?;
        let option = d
            .presentation
            .as_ref()
            .and_then(|p| p.recommendation.as_ref())
            .and_then(|r| r.option.as_ref())
            .filter(|label| d.options.iter().any(|o| &o.label == *label));
        if !reference.starts_with("watch:")
            || d.state != "open"
            || !d.form.is_empty()
            || d.deadline.is_some()
            || d.context["stale_reason"].is_string()
            || option.is_none()
        {
            return Err(bad_request(format!("decision {id} has no batch-applicable recommendation")));
        }
        eligible.push((id, api::DecisionAnswer { option: option.cloned(), ..Default::default() }));
    }
    // Preflight the whole batch before invoking any per-card action. Those
    // callbacks are existing accepted-action paths, not one transaction.
    let mut answered = Vec::new();
    for (id, answer) in eligible {
        answered.push(answer_locked(st, id, &answer, "review", Some(caller), true).await?);
    }
    Ok(answered)
}

pub(crate) async fn stats(st: &HeadState, caller: &Caller) -> anyhow::Result<Value> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT state, {HOUSEKEEPING} AS housekeeping, created_at, answered_at, \
         (state = 'open' OR (state = 'snoozed' AND snooze_until <= ?)) AS actionable, \
         json_type(answer, '$._from_review') AS review_batch, \
         json_type(context, '$._decision_metrics.reversed_at') AS reversal, \
         json_extract(context, '$._presentation.rewritten') AS rewritten FROM decisions WHERE (? IS NULL OR realm = ?)"
    )))
    .bind(now_ms())
    .bind(caller.listing_realm())
    .bind(caller.listing_realm())
    .fetch_all(&st.store.pool)
    .await?;
    let (mut blocking, mut housekeeping, mut individual, mut review, mut stale, mut superseded, mut withdrawn, mut reversed, mut rewritten) =
        (0, 0, 0, 0, 0, 0, 0, 0, 0);
    let mut times = Vec::new();
    for row in rows {
        if row.get::<Option<i64>, _>("actionable") == Some(1) {
            if row.get::<i64, _>("housekeeping") == 1 {
                housekeeping += 1;
            } else {
                blocking += 1;
            }
        }
        if row.get::<Option<i64>, _>("rewritten") == Some(1) {
            rewritten += 1;
        }
        if row.get::<Option<String>, _>("reversal").as_deref() == Some("integer") {
            reversed += 1;
        }
        match row.get::<String, _>("state").as_str() {
            "answered" => {
                if row.get::<Option<String>, _>("review_batch").as_deref() == Some("true") {
                    review += 1;
                } else {
                    individual += 1;
                }
                if let Some(at) = row.get::<Option<i64>, _>("answered_at") {
                    times.push((at - row.get::<i64, _>("created_at")).max(0));
                }
            }
            "closed" => stale += 1,
            "superseded" => superseded += 1,
            "withdrawn" => withdrawn += 1,
            _ => {}
        }
    }
    times.sort_unstable();
    let median = if times.is_empty() {
        None
    } else {
        let lo = times[(times.len() - 1) / 2];
        Some(lo + (times[times.len() / 2] - lo) / 2)
    };
    Ok(json!({"open": blocking + housekeeping, "blocking": blocking, "housekeeping": housekeeping,
        "answered": individual + review, "answered_individually": individual, "answered_in_review": review,
        "closed_without_answer": stale + superseded + withdrawn, "closed_stale": stale, "superseded": superseded,
        "withdrawn": withdrawn, "reversed": reversed, "rewritten": rewritten, "median_resolution_ms": median}))
}

/// Snoozes, dismisses or reopens a decision (answering is `answer`).
pub async fn edit(st: &HeadState, id: i64, e: &api::DecisionEdit) -> anyhow::Result<api::Decision> {
    if is_live(id) {
        return Err(bad_request("incognito decisions can only be answered or withdrawn"));
    }
    let _guard = crate::card_chat::lock(st, id).await;
    let mut d = get(st, id).await?.ok_or_else(|| not_found("no such decision"))?;
    let mut reopen_answer = None;
    if let Some(s) = &e.state {
        if d.context["closed_without_answer"].is_string() && s != &d.state {
            return Err(bad_request("this request was closed without an answer; raise a fresh request instead"));
        }
        if matches!(s.as_str(), "open" | "snoozed")
            && d.context["op"] == "docs.archive_many"
            && (d.state == "answered" || !d.context["archive_consumed"].is_null())
        {
            return Err(bad_request("a document cleanup approval is one-use and cannot be reopened; ask for a new exact selection"));
        }
        if d.state == "answered" && matches!(s.as_str(), "open" | "snoozed") {
            let reference: String = sqlx::query_scalar("SELECT ref FROM decisions WHERE id = ?").bind(id).fetch_one(&st.store.pool).await?;
            if reference.starts_with(crate::fabric::CLEANUP_REFERENCE) {
                return Err(bad_request("a build-folder cleanup card is one-use; review the next inventory instead"));
            }
            if reference.starts_with(crate::memory::PUBLISH_REF) {
                return Err(bad_request("a global memory approval is one-use; make a new proposal instead"));
            }
            reopen_answer = d.answered_at;
        }
        if !matches!(s.as_str(), "open" | "snoozed" | "dismissed") {
            return Err(bad_request("a decision is opened, snoozed or dismissed here; answer it with …/answer"));
        }
        if d.waiting && s == "dismissed" {
            return Err(bad_request("something waits on this decision: answer it instead"));
        }
        d.state = s.clone();
    }
    if let Some(n) = &e.note {
        d.note = n.trim().to_owned();
    }
    if d.state == "snoozed" {
        d.snooze_until = Some(e.snooze_until.unwrap_or_else(|| now_ms() + 86_400_000));
    }
    let now = now_ms().max(d.updated_at.saturating_add(1));
    sqlx::query(
        "UPDATE decisions SET state = ?, note = ?, snooze_until = ?, updated_at = ?, \
         context = CASE WHEN ? IS NULL THEN context ELSE json_set(context, '$._decision_metrics.reopened_answered_at', ?) END WHERE id = ?",
    )
    .bind(&d.state)
    .bind(&d.note)
    .bind(d.snooze_until)
    .bind(now)
    .bind(reopen_answer)
    .bind(reopen_answer)
    .bind(id)
    .execute(&st.store.pool)
    .await?;
    st.registry.bump();
    st.attention.changed();
    get(st, id).await?.ok_or_else(|| not_found("no such decision"))
}

/// Answers a decision: records it, then answers what waits on it.
pub async fn answer(st: &HeadState, id: i64, a: &api::DecisionAnswer, via: &str) -> anyhow::Result<api::Decision> {
    answer_as(st, id, a, via, None).await
}

pub(crate) async fn answer_as(
    st: &HeadState,
    id: i64,
    a: &api::DecisionAnswer,
    via: &str,
    caller: Option<&Caller>,
) -> anyhow::Result<api::Decision> {
    let _guard = crate::card_chat::lock(st, id).await;
    answer_locked(st, id, a, via, caller, false).await
}

async fn answer_locked(
    st: &HeadState,
    id: i64,
    a: &api::DecisionAnswer,
    via: &str,
    caller: Option<&Caller>,
    in_review: bool,
) -> anyhow::Result<api::Decision> {
    let live = if is_live(id) {
        let card = live_get(st, id).await.ok_or_else(|| not_found("no such decision"))?;
        if in_review || !caller.is_some_and(|c| c.human_origin(st.auth.required) && c.sees(&card.decision.realm)) {
            return Err(not_found("no such decision"));
        }
        Some(card)
    } else {
        None
    };
    let d = match &live {
        Some(card) => card.decision.clone(),
        None => get(st, id).await?.ok_or_else(|| not_found("no such decision"))?,
    };
    if !matches!(d.state.as_str(), "open" | "snoozed") {
        return Err(bad_request(format!("decision {id} is already {}", d.state)));
    }
    if a.expected_updated_at.is_some_and(|version| version != d.updated_at) {
        return Err(crate::conflict("this decision changed; refresh and review it before answering"));
    }
    let option = a.option.as_deref();
    let reference = match &live {
        Some(card) => card.reference.clone(),
        None => reference_of(st, id).await?,
    };
    // Plain starts and specific work destinations are chosen at answer time,
    // including for older cards. The work writer checks the target and realm.
    let task_card = d.kind == "task" && reference.starts_with("task:");
    let task_extra = task_card && option.is_some_and(|o| o == api::TASK_START_WITHOUT_WORKTREE || o.starts_with(TASK_TO_WORK_PREFIX));
    let task_new_work = task_card && option == Some(TASK_TO_NEW_WORK);
    match option {
        Some(o) if !task_extra && !d.options.iter().any(|x| x.label == o) => {
            return Err(bad_request(format!("{o:?} is not one of its options")));
        }
        None if !d.options.is_empty() => return Err(bad_request("choose one of its options")),
        _ => {}
    }
    for f in &d.form {
        let v = a.values.get(&f.name);
        if f.required && v.is_none_or(|v| v.is_null() || v.as_str().is_some_and(|s| s.trim().is_empty())) {
            return Err(bad_request(format!("{} is required", if f.label.is_empty() { &f.name } else { &f.label })));
        }
        if !f.choices.is_empty()
            && let Some(s) = v.and_then(Value::as_str)
            && !f.choices.iter().any(|c| c == s)
        {
            return Err(bad_request(format!("{}: {s:?} is not one of its choices", f.name)));
        }
    }
    if a.values.keys().any(|k| !(task_new_work && k == "work_title") && !d.form.iter().any(|f| &f.name == k)) {
        return Err(bad_request("answer only the fields it asks for"));
    }
    let mut answer = json!({"option": option, "values": a.values});
    if let Some(card) = live {
        return answer_live(st, card, a, answer, via).await;
    }
    let browser_user = caller.is_some_and(|c| c.human_origin(st.auth.required) && c.sees(&d.realm));
    let reversed = browser_user && !in_review && is_reversal(&d, &answer, &a.note);
    if in_review {
        answer["_review_batch"] = json!(true);
    }
    if in_review || (browser_user && a.from_review) {
        answer["_from_review"] = json!(true);
    }
    let mut note = a.note.clone();
    // What waits on it first: if that fails, the decision stays open.
    if reference.starts_with(crate::fabric::CLEANUP_REFERENCE) {
        if let Some(outcome) = crate::fabric::answer_build_folder_cleanup(st, &d, &reference, option, a, caller).await? {
            if !note.is_empty() {
                note.push_str("\n\n");
            }
            note.push_str(&outcome);
        }
    } else if reference.starts_with(crate::memory::PUBLISH_REF) {
        crate::memory::answer_root(st, &d, &reference, option, caller).await?;
    } else if reference.starts_with("topology:")
        || (reference.starts_with("settings-proposal:") && d.source == "topology-throughput-setting")
        || (reference.starts_with("contract:")
            && d.source.starts_with("topology-throughput:")
            && d.context["topology_proposal"].is_object())
    {
        crate::throughput::decided(st, &d, option, caller).await?;
    } else {
        let origin =
            if browser_user || (caller.is_none() && via == "a notification link") { AnswerOrigin::Human } else { AnswerOrigin::Other };
        act(st, &d, &reference, option, &a.values, &a.note, origin).await?;
    }
    if reference.starts_with("session:") && browser_user {
        // Present (even if empty) only for a browser-user answer, not for
        // a token named `carbon6`. Unlike the display note it is immutable.
        answer["_browser_note"] = json!(a.note);
    }
    record_with_reversal(st, id, "answered", &answer, &note, via, reversed).await?;
    info!(decision = id, ?option, via, "decision answered");
    get(st, id).await?.ok_or_else(|| anyhow::anyhow!("decision gone"))
}

async fn answer_live(
    st: &HeadState,
    card: LiveDecision,
    a: &api::DecisionAnswer,
    answer: Value,
    via: &str,
) -> anyhow::Result<api::Decision> {
    use c6_proto::session_command::Kind;
    if card.decision.deadline.is_some_and(|at| at <= now_ms()) {
        live_remove(st, card.decision.id);
        return Err(bad_request("the incognito decision expired"));
    }
    let (kind, rest) = card.reference.split_once(':').ok_or_else(|| bad_request("invalid incognito decision"))?;
    let (_, call) = rest.split_once(':').ok_or_else(|| bad_request("invalid incognito decision"))?;
    let command = match kind {
        "approval" => Kind::Approve(c6_proto::Approve { call_id: call.into(), allow: a.option.as_deref() == Some("Allow") }),
        "question" => {
            if card.decision.kind == "provide" && card.decision.form.is_empty() {
                return Err(bad_request("this asks for a secret: answer it in the conversation"));
            }
            Kind::Answer(c6_proto::Answer { call_id: call.into(), values_json: json!(a.values).to_string(), cancelled: false })
        }
        "session" => {
            let mut text = answer_heading(&card.decision, AnswerOrigin::Human);
            if let Some(option) = &a.option {
                text.push_str(&format!("\nAnswer: {option}"));
            }
            for (k, v) in &a.values {
                text.push_str(&format!("\n{k}: {}", v.as_str().map(str::to_owned).unwrap_or_else(|| v.to_string())));
            }
            if !a.note.is_empty() {
                text.push_str(&format!("\nNote: {}", a.note));
            }
            Kind::Input(c6_proto::UserInput { text, human_origin: true, ..Default::default() })
        }
        _ => return Err(bad_request("invalid incognito decision")),
    };
    if !st.store.session_routable(&card.session, card.worker, card.epoch).await?
        || !st.registry.send_incognito_on(
            card.worker,
            Some(card.connection),
            vec![c6_proto::SessionCommand {
                command_id: uuid::Uuid::now_v7().to_string(),
                session_id: card.session,
                kind: Some(command),
                ownership_epoch: card.epoch as u64,
            }],
        )
    {
        return Err(bad_request("the incognito session could not receive the answer"));
    }
    let mut decision = card.decision;
    live_remove(st, decision.id);
    let now = now_ms();
    decision.state = "answered".into();
    decision.answer = Some(answer);
    decision.note = a.note.clone();
    decision.answered_at = Some(now);
    decision.answered_via = via.into();
    decision.updated_at = now;
    Ok(decision)
}

fn is_reversal(d: &api::Decision, answer: &Value, note: &str) -> bool {
    let Some(old) = d
        .answer
        .as_ref()
        .filter(|_| d.answered_at.is_some() && d.context["_decision_metrics"]["reopened_answered_at"].as_i64() == d.answered_at)
    else {
        return false;
    };
    let has_current_values = answer["values"].as_object().is_some_and(|v| !v.is_empty());
    let had_values = old["values"].as_object().is_some_and(|v| !v.is_empty());
    old["option"] != answer["option"]
        || ((has_current_values || had_values) && old["values"] != answer["values"])
        || (d.options.is_empty() && d.form.is_empty() && matches!(note.trim(), "I reverse this decision" | "I changed my mind"))
}

async fn record(st: &HeadState, id: i64, state: &str, answer: &Value, note: &str, via: &str) -> anyhow::Result<()> {
    record_with_reversal(st, id, state, answer, note, via, false).await
}

async fn record_with_reversal(
    st: &HeadState,
    id: i64,
    state: &str,
    answer: &Value,
    note: &str,
    via: &str,
    reversed: bool,
) -> anyhow::Result<()> {
    let now = now_ms();
    sqlx::query(
        "UPDATE decisions SET state = ?, answer = ?, note = CASE WHEN ? = '' THEN note ELSE ? END, answered_via = ?, answered_at = ?, \
         updated_at = MAX(?, updated_at + 1), context = CASE WHEN ? THEN \
           json_set(json_remove(context, '$._decision_metrics.reopened_answered_at'), '$._decision_metrics.reversed_at', ?) \
           ELSE json_remove(context, '$._decision_metrics.reopened_answered_at') END WHERE id = ?",
    )
    .bind(state)
    .bind(answer.to_string())
    .bind(note)
    .bind(note)
    .bind(via)
    .bind(now)
    .bind(now)
    .bind(reversed)
    .bind(now)
    .bind(id)
    .execute(&st.store.pool)
    .await?;
    st.registry.bump();
    st.attention.changed();
    if let Ok(Some(d)) = get(st, id).await {
        crate::triggers::on_decision(st, &d, state).await;
    }
    Ok(())
}

/// Answers what waits on a decision.
#[derive(Clone, Copy)]
enum AnswerOrigin {
    Human,
    Other,
    Deadline,
}

fn answer_heading(d: &api::Decision, origin: AnswerOrigin) -> String {
    match origin {
        AnswerOrigin::Deadline => {
            format!("Decision #{} ({}) reached its deadline. No user ruling was made; the configured default applies.", d.id, d.title)
        }
        AnswerOrigin::Human => format!("Your question was answered (decision #{}: {}). This is the user's ruling.", d.id, d.title),
        AnswerOrigin::Other => format!(
            "Your question was answered (decision #{}: {}) through an API or internal caller. This is not a verified user ruling.",
            d.id, d.title
        ),
    }
}

async fn act(
    st: &HeadState,
    d: &api::Decision,
    reference: &str,
    option: Option<&str>,
    values: &serde_json::Map<String, Value>,
    note: &str,
    origin: AnswerOrigin,
) -> anyhow::Result<()> {
    let mut parts = reference.splitn(3, ':');
    match (parts.next(), parts.next(), parts.next()) {
        (Some("approval"), Some(session), Some(call)) => {
            let allow = option == Some("Allow");
            if !crate::sessions::decide(st, session, call, allow).await? {
                return Err(anyhow::Error::new(crate::UserError::BadRequest(
                    "the session's worker is not connected; try again when it is back".into(),
                )));
            }
        }
        (Some("docwrite"), Some(_), Some(_)) => crate::docs::session::decided(st, reference, option).await?,
        (Some("contract"), Some(_), Some(_)) => crate::project_contract::decided(st, d, option).await?,
        (Some("line"), Some(_), Some(_)) => crate::lines::decided(st, d, option).await?,
        (Some("agentop"), Some(_), Some(_)) => crate::agent_ops::decided(st, d, option).await?,
        (Some("watch"), Some(_), Some(_)) => crate::watchers::decided(st, d, option, matches!(origin, AnswerOrigin::Human)).await?,
        (Some("workflow"), Some(run), Some(step)) => {
            if !crate::workflows::decide(st, run, step, option == Some("Go ahead")).await? {
                return Err(bad_request("that step is not waiting any more"));
            }
        }
        (Some("question"), Some(session), Some(call)) => {
            if d.kind == "provide" && d.form.is_empty() {
                return Err(bad_request("this asks for a secret: answer it in the conversation"));
            }
            if !crate::sessions::answer_question(st, session, call, values.clone(), false).await? {
                return Err(bad_request("the conversation is not running"));
            }
        }
        (Some("grant"), Some(id), _) => {
            let allow = option == Some("Allow");
            crate::grants::answer_request(st, id, allow).await?;
            // The session that asked hears the answer.
            if let Some(session) = d.context["session"].as_str() {
                let text =
                    format!("Your grant request was {} (decision #{}: {}).", if allow { "allowed" } else { "denied" }, d.id, d.title);
                if let Err(e) = crate::sessions::send_input(st, session, &api::SendMessage { text, ..Default::default() }).await {
                    warn!(decision = d.id, "telling the session: {e:#}");
                }
            }
        }
        (Some("force"), Some(_), _) => {
            crate::collections::answer_force(st, d, option).await?;
        }
        (Some("app" | "package"), Some(_), Some(_)) => {
            crate::packages::answer(st, reference, option, values).await?;
        }
        (Some("update"), Some(version), _) => {
            crate::updates::answer(st, version, option).await?;
        }
        (Some("task"), Some(_), Some(_)) => match option {
            Some(TASK_START | api::TASK_START_WITHOUT_WORKTREE) => {
                let session = start_task(st, d, option == Some(api::TASK_START_WITHOUT_WORKTREE)).await?;
                task_answer_message(st, d, format!("Start session: task card #{} {:?}. session:{session}", d.id, d.title)).await;
            }
            Some(TASK_HERE) => do_task_here(st, d).await?,
            Some(o) if matches!(o, TASK_TO_WORK | TASK_TO_NEW_WORK) || o.starts_with(TASK_TO_WORK_PREFIX) => {
                // The name is data, never part of an action identifier. Old
                // clients/cards without a name still use the card's title.
                let title = if o == TASK_TO_NEW_WORK {
                    values.get("work_title").map(|v| v.as_str().ok_or_else(|| bad_request("work_title must be text"))).transpose()?
                } else {
                    None
                };
                let id = crate::work::keep_todo(st, d, o == TASK_TO_WORK, o.strip_prefix(TASK_TO_WORK_PREFIX), title).await?;
                let work = crate::work::get(st, &id, &Caller::root()).await?;
                task_answer_message(
                    st,
                    d,
                    format!("Save for later: task card #{} {:?} (to-do on {:?}).", d.id, d.title, work.fields.title),
                )
                .await;
            }
            Some("Not now") => {
                task_answer_message(st, d, format!("Not now: task card #{} {:?}.", d.id, d.title)).await;
            }
            _ => {}
        },
        (Some("worktree"), Some(_), Some(_)) => crate::starts::decided(st, d, option).await?,
        (Some("publish"), _, _) => {
            crate::commons::answer(st, d, option == Some("Publish")).await?;
        }
        (Some("session"), Some(session), _) => {
            // An agent asked without stopping: its answer, as a message.
            let mut text = answer_heading(d, origin);
            if let Some(o) = option {
                text.push_str(&format!("\nAnswer: {o}"));
            }
            for (k, v) in values {
                text.push_str(&format!("\n{k}: {}", v.as_str().map(str::to_owned).unwrap_or_else(|| v.to_string())));
            }
            if !note.is_empty() {
                text.push_str(&format!("\nNote: {note}"));
            }
            if let Err(e) = crate::sessions::send_input(st, session, &api::SendMessage { text, ..Default::default() }).await {
                // The answer still belongs on the card if its agent has
                // since been archived. All other delivery failures keep
                // the decision open, as before.
                if matches!(e.downcast_ref::<crate::UserError>(), Some(crate::UserError::BadRequest(m)) if m == crate::sessions::ARCHIVED_INPUT_MESSAGE)
                {
                    warn!(decision = d.id, %session, "telling the archived session: {e:#}");
                } else {
                    return Err(e);
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// What waits on `reference` was answered elsewhere (in its session, by
/// a link, or it gave up): its open decision follows.
pub async fn settle_ref(st: &HeadState, reference: &str, state: &str, answer: Value, via: &str) {
    let live = {
        let mut cards = st.live_decisions.0.lock().unwrap();
        let before = cards.len();
        cards.retain(|_, c| c.reference != reference);
        before != cards.len()
    };
    if live {
        live_changed(st);
    }
    if reference.split(':').nth(1).is_some_and(|id| st.store.is_incognito(id)) {
        return;
    }
    let open: Vec<i64> = sqlx::query_scalar("SELECT id FROM decisions WHERE ref = ? AND state IN ('open', 'snoozed')")
        .bind(reference)
        .fetch_all(&st.store.pool)
        .await
        .unwrap_or_default();
    for id in open {
        if let Err(e) = record(st, id, state, &answer, "", via).await {
            warn!(decision = id, "settling: {e:#}");
        }
    }
}

/// Opens and settles decisions for what a session's events ask and
/// answer: tool calls waiting for approval, and the assistant's questions.
pub async fn on_events(st: &HeadState, session_id: &str, events: &[SessionEvent]) {
    use session_event::Kind;
    if st.store.is_incognito(session_id) {
        for event in events {
            match &event.kind {
                Some(Kind::Notice(n)) if !n.quiet => st.notifier.send(crate::notify::Note {
                    event: "notice",
                    title: "An incognito session has a notification".into(),
                    priority: "normal",
                    ..Default::default()
                }),
                _ => {}
            }
        }
    }
    let relevant = events.iter().any(|e| matches!(e.kind, Some(Kind::Approval(_) | Kind::Question(_))));
    if !relevant {
        return;
    }
    let Ok(Some(session)) = st.store.session(session_id).await else { return };
    for ev in events {
        match &ev.kind {
            Some(Kind::Approval(a)) => {
                let reference = format!("approval:{session_id}:{}", a.call_id);
                if a.state == "requested" {
                    let mut d = approval_decision(&session.title, session_id, a, ev.ts_ms);
                    d.context["session_event_seq"] = json!(ev.seq);
                    let result = if session.incognito {
                        open_live(st, &d, &session.realm, &reference, &[], session_id).await
                    } else {
                        open(st, &d, &session.realm, &reference).await
                    };
                    if let Err(e) = result {
                        warn!(session = %session_id, "opening an approval decision: {e:#}");
                    }
                } else {
                    let option = match a.state.as_str() {
                        "allowed" => Some("Allow"),
                        "denied" => Some("Deny"),
                        _ => None,
                    };
                    let state = if option.is_some() { "answered" } else { "expired" };
                    settle_ref(st, &reference, state, json!({"option": option}), "the session").await;
                }
            }
            Some(Kind::Question(q)) => {
                let reference = format!("question:{session_id}:{}", q.call_id);
                if q.state == "asked" {
                    let mut d = question_decision(&session.title, session_id, q);
                    d.context["session_event_seq"] = json!(ev.seq);
                    let result = if session.incognito {
                        open_live(st, &d, &session.realm, &reference, &[], session_id).await
                    } else {
                        open(st, &d, &session.realm, &reference).await
                    };
                    if let Err(e) = result {
                        warn!(session = %session_id, "opening a question decision: {e:#}");
                    }
                } else {
                    let state = if q.state == "answered" { "answered" } else { "withdrawn" };
                    settle_ref(
                        st,
                        &reference,
                        state,
                        json!({"values": serde_json::from_str::<Value>(&q.answer_json).unwrap_or(Value::Null)}),
                        "the conversation",
                    )
                    .await;
                }
            }
            _ => {}
        }
    }
}

fn approval_decision(title: &str, session_id: &str, a: &c6_proto::Approval, at: i64) -> api::DecisionIn {
    let mut document = format!("**{}** wants to run **{}**", title, a.tool);
    if !a.policy.is_empty() {
        document.push_str(&format!(" (policy: {})", a.policy));
    }
    document.push_str(".\n\n");
    if !a.message.is_empty() {
        document.push_str(&format!("{}\n\n", a.message));
    }
    document.push_str(&format!("```\n{}\n```", a.input.chars().take(4000).collect::<String>()));
    api::DecisionIn {
        kind: "approve".into(),
        title: format!("Allow {}?", a.tool),
        document,
        context: json!({"session": session_id, "call_id": a.call_id, "tool": a.tool}),
        source: format!("session:{session_id}"),
        priority: "high".into(),
        options: vec![
            api::DecisionOption { label: "Allow".into(), does: "The call runs.".into() },
            api::DecisionOption { label: "Deny".into(), does: "The agent is told you said no.".into() },
        ],
        deadline: Some(if at > 0 { at } else { now_ms() } + APPROVAL_WAIT_MS),
        default_answer: Some("Deny".into()),
        ..Default::default()
    }
}

fn question_decision(title: &str, session_id: &str, q: &c6_proto::Question) -> api::DecisionIn {
    let fields: Vec<Value> = serde_json::from_str(&q.fields_json).unwrap_or_default();
    let secret = fields.iter().any(|f| f["type"] == "secret");
    // A secret is never kept in a decision: it is answered in the conversation.
    let form: Vec<api::FormField> = if secret {
        Vec::new()
    } else {
        fields
            .iter()
            .map(|f| {
                let kind = f["type"].as_str().unwrap_or("text");
                let choices: Vec<String> = match kind {
                    "boolean" => vec!["yes".into(), "no".into()],
                    _ => f["choices"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|c| c["value"].as_str().or_else(|| c.as_str()).map(str::to_owned))
                        .collect(),
                };
                api::FormField {
                    name: f["name"].as_str().unwrap_or("").to_owned(),
                    label: f["label"].as_str().unwrap_or("").to_owned(),
                    kind: match kind {
                        "longtext" => "long".into(),
                        _ if !choices.is_empty() => "choice".into(),
                        _ => "text".into(),
                    },
                    choices,
                    required: f["required"].as_bool().unwrap_or(false),
                }
            })
            .collect()
    };
    api::DecisionIn {
        kind: if secret { "provide".into() } else { "question".into() },
        title: if q.title.is_empty() { format!("A question from {title}") } else { q.title.clone() },
        document: if secret {
            format!("**{title}** asks for something secret. Answer it in the conversation; secrets are never kept here.")
        } else {
            format!("Asked in **{title}**.")
        },
        context: json!({"session": session_id, "call_id": q.call_id}),
        source: format!("session:{session_id}"),
        priority: "high".into(),
        form,
        ..Default::default()
    }
}

/// Opens decisions for what already waits without one (after an upgrade,
/// or a head that was down): tool calls waiting for approval, and workflow
/// steps waiting at an approve step.
pub async fn reconcile(st: &HeadState) -> anyhow::Result<()> {
    let waiting: Vec<(String,)> = sqlx::query_as("SELECT id FROM sessions WHERE awaiting > 0").fetch_all(&st.store.pool).await?;
    for (session_id,) in waiting {
        let events = st.store.events_after(&session_id, 0, i64::MAX).await?;
        let mut pending: Vec<SessionEvent> = Vec::new();
        for e in events {
            if let Some(session_event::Kind::Approval(a)) = &e.kind {
                pending.retain(|p| !matches!(&p.kind, Some(session_event::Kind::Approval(x)) if x.call_id == a.call_id));
                if a.state == "requested" {
                    pending.push(e);
                }
            }
        }
        on_events(st, &session_id, &pending).await;
    }
    for (run, step, title, message, workflow, realm) in crate::workflows::all_waiting(st).await? {
        let reference = format!("workflow:{run}:{step}");
        if let Err(e) = open(st, &workflow_decision(&run, &step, &title, &message, &workflow), &realm, &reference).await {
            warn!(run = %run, "opening a workflow decision: {e:#}");
        }
    }
    Ok(())
}

/// The decision for a workflow's approve step.
pub fn workflow_decision(run: &str, step: &str, title: &str, message: &str, workflow: &str) -> api::DecisionIn {
    api::DecisionIn {
        kind: "approve".into(),
        title: if title.is_empty() { format!("Go ahead with {workflow}?") } else { title.to_owned() },
        document: format!("Workflow **{workflow}** waits for your go-ahead at step `{step}`.\n\n{message}"),
        context: json!({"workflow": workflow, "run": run, "step": step}),
        source: format!("workflow:{run}"),
        priority: "high".into(),
        options: vec![
            api::DecisionOption { label: "Go ahead".into(), does: "The workflow continues.".into() },
            api::DecisionOption { label: "Stop".into(), does: "The run ends here.".into() },
        ],
        ..Default::default()
    }
}

/// Takes the default answer of decisions past their deadline, every half
/// minute.
pub fn spawn_sweeper(st: Arc<HeadState>) {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = st.shutdown.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(30)) => {}
            }
            sweep(&st).await;
        }
    });
}

/// Decisions past their deadline take their default answer (else "no"),
/// and what waits on them gets it.
pub async fn sweep(st: &HeadState) {
    for card in live_cards(st, None).await {
        if card.decision.deadline.is_some_and(|deadline| deadline <= now_ms()) {
            live_remove(st, card.decision.id);
        }
    }
    let due: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM decisions WHERE state IN ('open', 'snoozed') AND deadline IS NOT NULL AND deadline <= ?")
            .bind(now_ms())
            .fetch_all(&st.store.pool)
            .await
            .unwrap_or_default();
    for id in due {
        let _guard = crate::card_chat::lock(st, id).await;
        let Ok(Some(d)) = get(st, id).await else { continue };
        if !matches!(d.state.as_str(), "open" | "snoozed") {
            continue;
        }
        let reference: String =
            sqlx::query_scalar("SELECT ref FROM decisions WHERE id = ?").bind(id).fetch_one(&st.store.pool).await.unwrap_or_default();
        let option = d.default_answer.clone();
        if option.is_none() && ordinary_request(&d, &reference) && d.answer.is_none() {
            let expired = async {
                let mut tx = st.store.pool.begin().await?;
                close_row(&mut tx, id, "expired", "The deadline passed with no configured default.", None).await?;
                tx.commit().await?;
                Ok::<(), anyhow::Error>(())
            }
            .await;
            if let Err(e) = expired {
                warn!(decision = id, "expiring an unanswered request: {e:#}");
            } else {
                publish_closed(st, id).await;
            }
            continue;
        }
        if let Some(o) = &option
            && let Err(e) = act(st, &d, &reference, Some(o), &serde_json::Map::new(), "", AnswerOrigin::Deadline).await
        {
            warn!(decision = id, "taking the default answer: {e:#}");
        }
        let _ = record(st, id, "expired", &json!({"option": option}), "", "its deadline").await;
    }
    if let Err(e) = crate::agent_ops::sweep_placement_notices(st).await {
        warn!("delivering placement decision notices: {e:#}");
    }
    // A snoozed one whose time came since the last sweep waits on you again
    // (a little overlap: a ping too many is harmless, one missed isn't).
    let woke: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM decisions WHERE state = 'snoozed' AND snooze_until > ? AND snooze_until <= ?")
        .bind(now_ms() - 35_000)
        .bind(now_ms())
        .fetch_one(&st.store.pool)
        .await
        .unwrap_or(0);
    if woke > 0 {
        st.attention.changed();
    }
}

/// Starts a session to help you settle a decision: on the worker its
/// context names, else the first one online; in its realm, with its prompt.
pub async fn start_session(st: &HeadState, id: i64) -> anyhow::Result<api::Session> {
    if is_live(id) {
        return Err(bad_request("an incognito decision cannot start another session"));
    }
    let d = get(st, id).await?.ok_or_else(|| not_found("no such decision"))?;
    let workers = st.store.workers().await?;
    let online: Vec<_> = workers
        .iter()
        .filter(|w| {
            w.revoked_at.is_none()
                && w.role != "memex"
                && w.role != "head"
                && w.id.parse().ok().is_some_and(|id| st.registry.get(id).is_some())
        })
        .collect();
    let wanted = d.context["worker"].as_str().unwrap_or("");
    let worker = online
        .iter()
        .find(|w| !wanted.is_empty() && (w.name == wanted || w.id == wanted))
        .or_else(|| online.first())
        .ok_or_else(|| bad_request("no worker is online to work on it"))?;
    let template = crate::prompts::get(st, "todo.session", &d.realm).await;
    let (id_text, context) = (d.id.to_string(), serde_json::to_string_pretty(&d.context).unwrap_or_default());
    let prompt = c6_api::prompts::fill(
        &template,
        &[("id", &id_text), ("kind", &d.kind), ("title", &d.title), ("detail", &d.document), ("context", &context)],
    );
    let req: api::CreateSession = serde_json::from_value(json!({
        "worker_id": worker.id, "cwd": "", "connection_id": "", "model": "", "realm": d.realm,
        "prompt": prompt, "title": format!("Decision: {}", crate::util_clip(&d.title, 60)), "labels": ["decision"],
    }))?;
    let session = crate::sessions::create(st, req).await?;
    let mut sessions = d.sessions.clone();
    sessions.push(session.id.clone());
    sqlx::query("UPDATE decisions SET sessions = ?, updated_at = ? WHERE id = ?")
        .bind(serde_json::to_string(&sessions)?)
        .bind(now_ms())
        .bind(id)
        .execute(&st.store.pool)
        .await?;
    st.registry.bump();
    Ok(session)
}

/// An agent's calls, in its session's realm: raise something for later
/// (`todo`), settle what it was started for (`todo_resolve`), or ask and
/// carry on (`decision`: the answer comes back as a message).
pub async fn from_session(st: &HeadState, session_id: &str, what: &str, params: &Value) -> anyhow::Result<Value> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let private = session.incognito;
    let realm = session.realm;
    match what {
        "todo" | "decision" => {
            let mut d: api::DecisionIn = serde_json::from_value(params.clone()).map_err(|e| bad_request(format!("{e}")))?;
            d.source = format!("session:{session_id}");
            if let Some(m) = params["deadline_minutes"].as_i64().filter(|m| *m > 0) {
                d.deadline = Some(now_ms().saturating_add(m.saturating_mul(60_000)));
            }
            let mut ctx = if d.context.is_object() { d.context.clone() } else { json!({}) };
            ctx["session"] = json!(session_id);
            ctx.as_object_mut().unwrap().remove("session_event_seq");
            if let Some(session) = st.store.session(session_id).await?.filter(|s| s.last_seq > 0) {
                ctx["session_event_seq"] = json!(session.last_seq);
            }
            d.context = ctx;
            if what == "decision" && !d.options.is_empty() && d.kind == "question" {
                d.kind = "choose".into();
            }
            let reference = if what == "decision" { format!("session:{session_id}:{}", uuid::Uuid::now_v7()) } else { String::new() };
            let mut replaces = d.presentation.as_ref().map(|p| p.supersedes.clone()).unwrap_or_default();
            if !params["supersedes"].is_null() {
                let top: Vec<i64> = serde_json::from_value(params["supersedes"].clone())
                    .map_err(|_| bad_request("supersedes must be an array of decision IDs"))?;
                if !replaces.is_empty() && top != replaces {
                    return Err(bad_request("conflicting supersedes lists"));
                }
                replaces = top;
            }
            validate_case(&d)?;
            if !replaces.is_empty() {
                if what != "decision" || !matches!(d.kind.as_str(), "question" | "choose" | "confirm" | "follow_up") {
                    return Err(bad_request("only a session question can supersede earlier requests"));
                }
                for id in checked_ids(&replaces)? {
                    let old = get(st, id).await?.filter(|old| old.realm == realm).ok_or_else(|| not_found("no such decision"))?;
                    let reference = reference_of(st, id).await?;
                    if !ordinary_request(&old, &reference)
                        || request_raiser(&reference) != Some(session_id)
                        || !matches!(old.state.as_str(), "open" | "snoozed")
                        || old.answer.is_some()
                    {
                        return Err(bad_request(format!("decision {id} is not an open request raised by this session")));
                    }
                }
            }
            // Validate authority before spending on a clarity pass; never hold
            // card locks across the model call. The commit rechecks below.
            if what == "decision" && !private {
                crate::decision_clarity::maybe_rewrite(st, &realm, session_id, &mut d).await;
            }
            let mut guards = Vec::new();
            if !replaces.is_empty() {
                for id in checked_ids(&replaces)? {
                    guards.push(crate::card_chat::lock(st, id).await);
                    let old = get(st, id).await?.filter(|old| old.realm == realm).ok_or_else(|| not_found("no such decision"))?;
                    let reference = reference_of(st, id).await?;
                    if !ordinary_request(&old, &reference) || request_raiser(&reference) != Some(session_id) {
                        return Err(bad_request(format!("decision {id} is not a request raised by this session")));
                    }
                }
            }
            let decision = if private {
                open_live(st, &d, &realm, &reference, &replaces, session_id).await?
            } else {
                open_replacing(st, &d, &realm, &reference, &replaces).await?
            };
            Ok(json!({"id": decision.id, "count": decision.count}))
        }
        "decision_withdraw" => {
            let id = params["id"].as_i64().ok_or_else(|| bad_request("id is required"))?;
            let reason = params["reason"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.chars().count() <= 1000)
                .ok_or_else(|| bad_request("give a reason up to 1000 characters"))?;
            let guard = crate::card_chat::lock(st, id).await;
            let d = get(st, id).await?.filter(|d| d.realm == realm).ok_or_else(|| not_found("no such decision"))?;
            let reference = reference_of(st, id).await?;
            let source = request_raiser(&reference)
                .filter(|_| ordinary_request(&d, &reference))
                .ok_or_else(|| bad_request("this is not a withdrawable session request"))?;
            if source != session_id
                && !st.store.session(source).await?.is_some_and(|row| row.realm == realm && row.parent_id.as_deref() == Some(session_id))
            {
                return Err(crate::forbidden("only the raising session or its parent can withdraw this request"));
            }
            if is_live(id) {
                live_remove(st, id);
                return Ok(json!({"id": id, "state": "withdrawn"}));
            }
            if private {
                return Err(crate::forbidden("an incognito session cannot withdraw a durable request"));
            }
            let mut tx = st.store.pool.begin().await?;
            close_row(&mut tx, id, "withdrawn", reason, None).await?;
            tx.commit().await?;
            drop(guard);
            publish_closed(st, id).await;
            Ok(json!({"id": id, "state": "withdrawn"}))
        }
        "todo_resolve" => {
            let id = params["id"].as_i64().ok_or_else(|| bad_request("id is required"))?;
            let _guard = crate::card_chat::lock(st, id).await;
            let d = get(st, id).await?.filter(|d| d.realm == realm).ok_or_else(|| not_found("no such decision"))?;
            if !reference_of(st, id).await?.is_empty() || !matches!(d.state.as_str(), "open" | "snoozed") {
                return Err(bad_request("something waits on this decision; the user answers it"));
            }
            let note = params["resolution"].as_str().unwrap_or("").trim().to_owned();
            record(st, id, "answered", &json!({"option": Value::Null}), &note, &format!("session:{session_id}")).await?;
            Ok(json!({"id": id, "state": "answered"}))
        }
        other => Err(bad_request(format!("a worker may not call session.{other}"))),
    }
}

const PUSH_TREE_DECISIONS_SQL: &str = "WITH RECURSIVE tree(id) AS (
    SELECT ?1 UNION SELECT s.id FROM sessions s JOIN tree t ON s.parent_id = t.id WHERE +s.realm = ?2
  )
  SELECT d.*, t.id AS source_session, json_extract(d.answer, '$._browser_note') AS browser_note FROM decisions d JOIN tree t
    ON d.source = 'session:' || t.id AND instr(d.ref, 'session:' || t.id || ':') = 1
  WHERE d.realm = ?2 AND d.state = 'answered' AND json_type(d.answer, '$._browser_note') = 'text'
    AND (instr(lower(d.title), ?3) > 0 OR instr(lower(d.document), ?3) > 0)
  ORDER BY d.answered_at DESC, d.id DESC";

/// Read evidence from the existing conversation and decisions; the agent
/// must still interpret the user's words or selected option in context.
pub(crate) async fn push_approval(st: &HeadState, session: &crate::store::SessionRow, p: &Value) -> anyhow::Result<Value> {
    const RECENT_MESSAGES: usize = 12;
    const OLDER_EXACT_MESSAGES: usize = 4;
    const MESSAGE_CHARS: usize = 2500;
    let field = |name: &str, max: usize| {
        p[name]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= max && !s.chars().any(|c| c.is_whitespace() || c.is_control() || c == '`'))
            .ok_or_else(|| bad_request(format!("{name} must be a single nonempty value")))
    };
    let repository = field("repository", 512)?;
    let branch = field("branch", 255)?;
    let sha = field("sha", 64)?;
    if branch == "refs/heads/" {
        return Err(bad_request("use a destination branch name"));
    }
    if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad_request("use the full commit SHA (40 or 64 hexadecimal characters)"));
    }
    let sha = sha.to_ascii_lowercase();
    let root: Option<String> = sqlx::query_scalar(
        "WITH RECURSIVE ancestors(id, parent_id) AS (
           SELECT id, parent_id FROM sessions WHERE id = ?1 AND realm = ?2
           UNION SELECT s.id, s.parent_id FROM sessions s JOIN ancestors a ON s.id = a.parent_id WHERE s.realm = ?2
         ) SELECT id FROM ancestors WHERE parent_id IS NULL",
    )
    .bind(&session.id)
    .bind(&session.realm)
    .fetch_optional(&st.store.pool)
    .await?;

    let mut messages = Vec::new();
    let mut decisions = Vec::new();
    let mut root_context_bounded = false;
    if let Some(root) = &root {
        let mut older_exact = 0;
        for e in st.store.effective_events(root).await?.into_iter().rev() {
            if let Some(session_event::Kind::User(u)) = e.kind
                && u.human_origin
                && u.api_origin.is_none()
                && u.from_session_id.is_empty()
                && u.delegated_by.is_empty()
                && u.command.is_empty()
                && u.blocked.is_empty()
                && u.task_notice.is_none()
            {
                let exact_branch_sha = exact_branch(&u.text, branch) && exact_token(&u.text.to_ascii_lowercase(), &sha);
                let recent = messages.len() < RECENT_MESSAGES;
                root_context_bounded |= !recent;
                if !recent && !exact_branch_sha {
                    continue;
                }
                let mut chars = u.text.chars();
                let text: String = chars.by_ref().take(MESSAGE_CHARS).collect();
                messages.push(json!({"seq": e.seq, "at": e.ts_ms, "text": text, "recent": recent,
                    "exact_branch_sha": exact_branch_sha, "truncated": chars.next().is_some()}));
                if !recent {
                    older_exact += 1;
                    if older_exact == OLDER_EXACT_MESSAGES {
                        break;
                    }
                }
            }
        }
        // `source` and context on generic HTTP-created cards are caller
        // supplied. The reference is assigned only by the session route.
        let rows = sqlx::query(PUSH_TREE_DECISIONS_SQL).bind(root).bind(&session.realm).bind(&sha).fetch_all(&st.store.pool).await?;
        for row in rows {
            let d = decision_of(&row);
            if (exact_branch(&d.title, branch) || exact_branch(&d.document, branch))
                && (exact_token(&d.title.to_ascii_lowercase(), &sha) || exact_token(&d.document.to_ascii_lowercase(), &sha))
            {
                decisions.push(json!({"session": row.get::<String, _>("source_session"), "id": d.id, "at": d.answered_at,
                    "title": d.title, "document": d.document, "options": d.options,
                    "option": d.answer.as_ref().and_then(|a| a["option"].as_str()), "answer_text": row.get::<Option<String>, _>("browser_note")}));
            }
        }
    }
    Ok(json!({"root": root, "repository": repository, "branch": branch, "sha": sha, "root_user_messages": messages,
            "root_context_bounded": root_context_bounded, "user_answered_decisions": decisions}))
}

fn exact_token(text: &str, token: &str) -> bool {
    let boundary = |c: char| !c.is_alphanumeric() && !matches!(c, '_' | '-' | '/' | '.');
    text.match_indices(token).any(|(start, _)| {
        let after = &text[start + token.len()..];
        let after = after.strip_prefix('.').filter(|s| s.chars().next().is_none_or(char::is_whitespace)).unwrap_or(after);
        text[..start].chars().next_back().is_none_or(boundary) && after.chars().next().is_none_or(boundary)
    })
}

fn exact_branch(text: &str, branch: &str) -> bool {
    let short = branch.strip_prefix("refs/heads/").unwrap_or(branch);
    exact_token(text, short) || exact_token(text, &format!("refs/heads/{short}"))
}

/// A task card's answers (docs/task-cards.md §4).
pub const TASK_START: &str = "Start it";
pub const TASK_HERE: &str = "Do it here";
pub const TASK_TO_WORK: &str = "Add to this work";
pub const TASK_TO_NEW_WORK: &str = "Add as new work";
pub const TASK_TO_WORK_PREFIX: &str = "Add to work:";

#[derive(PartialEq, Eq)]
struct TaskPlace {
    worker: String,
    cwd: String,
    ssh: String,
}

impl TaskPlace {
    async fn current(st: &HeadState, row: crate::store::SessionRow) -> anyhow::Result<(Self, bool)> {
        let placement = crate::sessions::current_placement(st, &row).await?;
        let worktree = placement.as_ref().is_some_and(crate::sessions::Placement::in_worktree);
        let cwd = placement.as_ref().map(crate::sessions::Placement::start_folder).filter(|p| !p.is_empty());
        Ok((Self { worker: row.worker_id, cwd: cwd.map(str::to_owned).unwrap_or(row.cwd), ssh: row.ssh_target }, worktree))
    }

    async fn for_card(st: &HeadState, d: &api::Decision) -> anyhow::Result<(Self, bool)> {
        let c = &d.context;
        let stored_worktree = c["worktree"].as_bool().unwrap_or(false);
        let s = |k: &str| c[k].as_str().unwrap_or("");
        if let Some(row) = st.store.session(s("session")).await? {
            let (place, in_worktree) = Self::current(st, row).await?;
            // Older cards did not record whether their saved choice was explicit.
            let worktree = if c["worktree_default"].as_bool() == Some(true) { in_worktree } else { stored_worktree };
            Ok((place, worktree))
        } else {
            Ok((Self { worker: s("worker").into(), cwd: s("cwd").into(), ssh: s("ssh").into() }, stored_worktree))
        }
    }
}

/// An agent proposes a task for a separate session, or withdraws one
/// (docs/task-cards.md): a card in its session and in Decisions.
pub async fn task_card(st: &HeadState, session_id: &str, what: &str, params: &Value) -> anyhow::Result<Value> {
    let realm = crate::realms::of_session(st, session_id).await?.unwrap_or_else(|| crate::realms::HOME.to_owned());
    let prefix = format!("task:{session_id}:");
    if what == "task_withdraw" {
        let id = params["id"].as_i64().ok_or_else(|| bad_request("id is required"))?;
        let reference: Option<String> =
            sqlx::query_scalar("SELECT ref FROM decisions WHERE id = ?").bind(id).fetch_optional(&st.store.pool).await?;
        let reference =
            reference.filter(|r| r.starts_with(&prefix)).ok_or_else(|| not_found("no open task card of this session by that id"))?;
        let d = get(st, id).await?.ok_or_else(|| not_found("no such task card"))?;
        if d.state == "answered" {
            let option = d.answer.as_ref().and_then(|a| a["option"].as_str()).unwrap_or("(no option)");
            return Ok(json!({"id": id, "message": format!("task card #{id} already closed: {option}, nothing to do")}));
        }
        if !matches!(d.state.as_str(), "open" | "snoozed") {
            return Err(bad_request(format!("Task card #{id} was already {}.", d.state)));
        }
        let why = params["why"].as_str().unwrap_or("").trim().to_owned();
        settle_ref(st, &reference, "withdrawn", json!({"why": why}), &format!("session:{session_id}")).await;
        return Ok(json!({"id": id}));
    }
    let s = |k: &str| params[k].as_str().unwrap_or("").trim().to_owned();
    let (title, why, prompt) = (s("title"), s("why"), s("prompt"));
    if title.is_empty() || prompt.is_empty() {
        return Err(bad_request("a task card has a title and a prompt"));
    }
    // The same title, still open in this session: the same card.
    let same: Option<(i64, i64)> = sqlx::query_as(
        "SELECT id, count FROM decisions WHERE ref LIKE ? AND title = ? AND state IN ('open', 'snoozed') ORDER BY id LIMIT 1",
    )
    .bind(format!("{prefix}%"))
    .bind(&title)
    .fetch_optional(&st.store.pool)
    .await?;
    if let Some((id, count)) = same {
        sqlx::query("UPDATE decisions SET count = count + 1, updated_at = ? WHERE id = ?")
            .bind(now_ms())
            .bind(id)
            .execute(&st.store.pool)
            .await?;
        return Ok(json!({"id": id, "count": count + 1}));
    }
    let row = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let (place, in_worktree) = TaskPlace::current(st, row).await?;
    let worktree = params["worktree"].as_bool();
    let labels: Vec<String> = params["labels"].as_array().into_iter().flatten().filter_map(|l| l.as_str().map(str::to_owned)).collect();
    let d = api::DecisionIn {
        kind: "task".into(),
        title,
        document: why,
        context: json!({"session": session_id, "prompt": prompt, "worker": place.worker, "cwd": place.cwd, "ssh": place.ssh,
            "worktree": worktree.unwrap_or(in_worktree), "worktree_default": worktree.is_none(), "labels": labels}),
        source: format!("session:{session_id}"),
        priority: "low".into(),
        group: "Suggested tasks".into(),
        options: vec![
            api::DecisionOption { label: TASK_START.into(), does: "A new session does it, with the prompt below.".into() },
            api::DecisionOption {
                label: TASK_HERE.into(),
                does: "The session that proposed it does it, after what it's doing now.".into(),
            },
            api::DecisionOption {
                label: TASK_TO_WORK.into(),
                does: "A to-do in the session's work, to pick up later (new work if the session belongs to none).".into(),
            },
            api::DecisionOption { label: TASK_TO_NEW_WORK.into(), does: "A new piece of work holding this to-do.".into() },
            api::DecisionOption { label: "Not now".into(), does: "The card goes away.".into() },
        ],
        ..Default::default()
    };
    let decision = open(st, &d, &realm, &format!("{prefix}{}", uuid::Uuid::now_v7())).await?;
    Ok(json!({"id": decision.id, "count": decision.count}))
}

/// How many task cards or to-dos start together at most
/// (docs/batch-starts.md §4).
pub const MAX_BATCH: usize = 10;

/// Open task cards `ids`: 2 to [`MAX_BATCH`], each visible to `caller`.
/// Their placement is checked when starting a new session together.
async fn batch_cards(st: &HeadState, ids: &[i64], caller: &Caller) -> anyhow::Result<Vec<api::Decision>> {
    let mut seen = std::collections::HashSet::new();
    if ids.len() < 2 || ids.len() > MAX_BATCH || !ids.iter().all(|i| seen.insert(*i)) {
        return Err(bad_request(format!("choose 2 to {MAX_BATCH} different task cards")));
    }
    let mut cards = Vec::new();
    for &id in ids {
        let d = get(st, id).await?.filter(|d| caller.sees(&d.realm)).ok_or_else(|| not_found(format!("no task card #{id}")))?;
        let reference: String = sqlx::query_scalar("SELECT ref FROM decisions WHERE id = ?").bind(id).fetch_one(&st.store.pool).await?;
        if d.kind != "task" || !reference.starts_with("task:") {
            return Err(bad_request(format!("#{id} is not a task card")));
        }
        if !matches!(d.state.as_str(), "open" | "snoozed") {
            return Err(bad_request(format!("task card #{id} is already {}", d.state)));
        }
        cards.push(d);
    }
    Ok(cards)
}

/// Starts several task cards together (docs/batch-starts.md §3): `how`
/// "start" in one new session (by `session.task_batch`), or "here" in the
/// session that proposed them all. Each card is answered once, and each
/// proposing session hears once about its cards. Nothing is answered if
/// the start fails. Returns the new session's id, for "start".
pub async fn task_batch(st: &HeadState, ids: &[i64], how: &str, caller: &Caller, via: &str) -> anyhow::Result<Option<String>> {
    if ids.len() < 2 || ids.len() > MAX_BATCH {
        return Err(bad_request(format!("choose 2 to {MAX_BATCH} different task cards")));
    }
    // A stable order avoids deadlocks between overlapping batches; dedup
    // before locking, leaving batch_cards to reject repeated selections.
    let mut lock_ids = ids.to_vec();
    lock_ids.sort_unstable();
    lock_ids.dedup();
    let mut _guards = Vec::with_capacity(lock_ids.len());
    for id in lock_ids {
        _guards.push(crate::card_chat::lock(st, id).await);
    }
    let cards = batch_cards(st, ids, caller).await?;
    let list = |d: &api::Decision| format!("#{} {:?}", d.id, d.title);
    let proposers: Vec<String> = {
        let mut v: Vec<String> = Vec::new();
        for d in &cards {
            let s = d.context["session"].as_str().unwrap_or("").to_owned();
            if !s.is_empty() && !v.contains(&s) {
                v.push(s);
            }
        }
        v
    };
    match how {
        "start" => {
            let (place, mut worktree) = TaskPlace::for_card(st, &cards[0]).await?;
            for d in &cards[1..] {
                let (other, wants_worktree) = TaskPlace::for_card(st, d).await?;
                if other != place || d.realm != cards[0].realm {
                    return Err(bad_request(
                        "these task cards would run in different places: start together only those in the same folder",
                    ));
                }
                worktree |= wants_worktree;
            }
            let tasks = cards
                .iter()
                .enumerate()
                .map(|(i, d)| {
                    format!("{}. {} (task card #{})\n{}", i + 1, d.title, d.id, d.context["prompt"].as_str().unwrap_or("").trim())
                })
                .collect::<Vec<_>>()
                .join("\n\n");
            let template = crate::prompts::get(st, "session.task_batch", &cards[0].realm).await;
            let prompt = api::prompts::fill(&template, &[("tasks", &tasks)]);
            let title = format!("{} + {} more", cards[0].title, cards.len() - 1);
            let launch = TaskLaunch { place, worktree, without_worktree: false };
            let session = start_task_with(st, &cards[0], &prompt, &title, &proposers, launch).await?;
            let answer = json!({"option": TASK_START, "values": {}});
            for d in &cards {
                if d.id != cards[0].id {
                    let mut sessions = d.sessions.clone();
                    sessions.push(session.clone());
                    sqlx::query("UPDATE decisions SET sessions = ? WHERE id = ?")
                        .bind(serde_json::to_string(&sessions)?)
                        .bind(d.id)
                        .execute(&st.store.pool)
                        .await?;
                }
                record(st, d.id, "answered", &answer, "", via).await?;
            }
            for p in &proposers {
                let mine: Vec<String> = cards.iter().filter(|d| d.context["session"].as_str() == Some(p)).map(list).collect();
                let text = format!("Start session: task cards {} (together). session:{session}", mine.join(", "));
                if let Err(e) = crate::sessions::card_answer(st, p, text).await {
                    warn!(%p, "telling the session about its task cards: {e:#}");
                }
            }
            info!(cards = ?ids, %session, "task cards started together");
            Ok(Some(session))
        }
        "here" => {
            let [session] = proposers.as_slice() else {
                return Err(bad_request("Do them here needs task cards all from one session"));
            };
            let tasks = cards
                .iter()
                .map(|d| format!("Task card #{}: {}\n{}", d.id, d.title, d.context["prompt"].as_str().unwrap_or("").trim()))
                .collect::<Vec<_>>()
                .join("\n\n");
            let text = format!(
                "Do these tasks you proposed here, in this session, in this order ({}).\n\n\
                 These task cards are already closed as Do it here; nothing more is needed from you to close or withdraw them.\n\n{tasks}",
                cards.iter().map(list).collect::<Vec<_>>().join(", ")
            );
            crate::sessions::task_card_input(st, session, text, "").await?;
            let answer = json!({"option": TASK_HERE, "values": {}});
            for d in &cards {
                record(st, d.id, "answered", &answer, "", via).await?;
            }
            Ok(None)
        }
        other => Err(bad_request(format!("{other:?}: start or here"))),
    }
}

/// The button sends your answer as a message; a closed proposer cannot
/// prevent the card's action from succeeding.
async fn task_answer_message(st: &HeadState, d: &api::Decision, text: String) {
    if let Some(session) = d.context["session"].as_str()
        && let Err(e) = crate::sessions::card_answer(st, session, text).await
    {
        warn!(decision = d.id, %session, "telling the session about its task card: {e:#}");
    }
}

/// "Do it here": the card's task, as a message to the session that
/// proposed it (queued behind its current turn).
async fn do_task_here(st: &HeadState, d: &api::Decision) -> anyhow::Result<()> {
    let session = d.context["session"].as_str().ok_or_else(|| bad_request("the card names no session"))?;
    let text = format!(
        "Do the task you proposed here, in this session (task card #{}: {}).\n\n\
         This task card is already closed as Do it here; nothing more is needed from you to close or withdraw it.\n\n{}",
        d.id,
        d.title,
        d.context["prompt"].as_str().unwrap_or("").trim()
    );
    crate::sessions::task_card_input(st, session, text, "").await?;
    info!(decision = d.id, %session, "task card done in its session");
    Ok(())
}

/// "Start it": a session that does the card's task, where its session worked.
/// A task card's labels a new session can take. An agent may copy automatic
/// ones (`folder:`, `worker:`…) from its own session, and the session sets those itself.
fn card_labels(labels: &Value) -> Vec<String> {
    labels
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| l.as_str())
        .filter(|l| c6_api::labels::check_user_label(l).is_ok())
        .map(str::to_owned)
        .collect()
}

struct TaskLaunch {
    place: TaskPlace,
    worktree: bool,
    without_worktree: bool,
}

async fn start_task(st: &HeadState, d: &api::Decision, without_worktree: bool) -> anyhow::Result<String> {
    let (place, worktree) = TaskPlace::for_card(st, d).await?;
    let launch = TaskLaunch { place, worktree, without_worktree };
    start_task_with(st, d, d.context["prompt"].as_str().unwrap_or(""), &d.title, &[], launch).await
}

/// Starts a session where card `d`'s session worked, on `prompt`, titled
/// `title`, labelled also `from` each of `also` (other proposing sessions).
async fn start_task_with(
    st: &HeadState,
    d: &api::Decision,
    prompt: &str,
    title: &str,
    also: &[String],
    launch: TaskLaunch,
) -> anyhow::Result<String> {
    let TaskLaunch { place, worktree, without_worktree } = launch;
    let c = &d.context;
    let s = |k: &str| c[k].as_str().unwrap_or("").to_owned();
    let workers = st.store.workers().await?;
    let online = |w: &&crate::store::WorkerRow| {
        w.revoked_at.is_none() && w.role == "worker" && w.id.parse().ok().is_some_and(|id| st.registry.get(id).is_some())
    };
    let worker = workers
        .iter()
        .filter(online)
        .find(|w| w.id == place.worker)
        .or_else(|| workers.iter().find(online))
        .ok_or_else(|| bad_request("no worker is online to start it"))?;
    let mut labels = card_labels(&c["labels"]);
    labels.extend(["task-card".to_owned(), format!("from:{}", s("session"))]);
    for other in also {
        let l = format!("from:{other}");
        if !labels.contains(&l) {
            labels.push(l);
        }
    }
    let mut req: api::CreateSession = serde_json::from_value(json!({
        "worker_id": worker.id, "cwd": place.cwd, "connection_id": "", "model": "", "realm": d.realm,
        "ssh": if place.ssh.is_empty() { None } else { Some(place.ssh) },
        "worktree": worktree,
        "prompt": prompt, "title": title, "labels": labels,
    }))?;
    // A card raised in some work's session starts as that work does: back
    // in its worktree, or with its template (docs/dev-starts.md §4).
    let mut work = crate::work::holding(st, &format!("session:{}", s("session"))).await?.into_iter().next();
    let mut planned = false;
    if let Some(w) = &work {
        let q = api::starts::StartQuery { work: w.clone(), text: title.to_owned(), ..Default::default() };
        match crate::starts::plan(st, &Caller::root(), &q).await {
            Ok(p) if (p.reuse || !p.template.is_empty()) && !p.offline && p.worker_id.is_some() => {
                req.worker_id = p.worker_id.unwrap_or(req.worker_id);
                req.cwd = p.cwd;
                req.ssh = None;
                req.worktree = p.worktree;
                req.worktree_options = p.worktree.then_some(p.options);
                req.connection_id = p.connection_id;
                req.model = p.model;
                req.effort = Some(p.effort).filter(|e| !e.is_empty());
                req.labels.extend(p.labels);
                planned = true;
            }
            Ok(_) => {}
            Err(e) => warn!(decision = d.id, "planning its start: {e:#}"),
        }
    }
    if without_worktree {
        req.worktree = false;
        req.worktree_options = None;
    }
    let session = crate::sessions::create_from_task_card(st, req).await?;
    // It joins that work only when it starts as the work does.
    if !planned {
        work = None;
    }
    if let Some(w) = &work {
        crate::work::on_new_session(st, &session, Some(w), &[], prompt, &[]).await;
        crate::starts::record_place(st, &session.id).await;
    }
    let mut sessions = d.sessions.clone();
    sessions.push(session.id.clone());
    sqlx::query("UPDATE decisions SET sessions = ?, updated_at = ? WHERE id = ?")
        .bind(serde_json::to_string(&sessions)?)
        .bind(now_ms())
        .bind(d.id)
        .execute(&st.store.pool)
        .await?;
    info!(decision = d.id, session = %session.id, "task card started");
    Ok(session.id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn of_session_walk_uses_parent_index() {
        crate::store::tests::assert_parent_walk_plan(&of_session_sql(), &[Some("fixture"), Some("0"), Some("home")]).await;
    }

    #[tokio::test]
    async fn push_approval_walk_uses_parent_index() {
        crate::store::tests::assert_parent_walk_plan(PUSH_TREE_DECISIONS_SQL, &[Some("fixture"), Some("home"), Some("fixture-sha")]).await;
    }

    #[test]
    fn delivered_answer_heading_preserves_verified_origin() {
        let card = api::Decision { id: 7, title: "Which room?".into(), ..Default::default() };
        assert!(answer_heading(&card, AnswerOrigin::Human).contains("This is the user's ruling."));
        assert!(answer_heading(&card, AnswerOrigin::Other).contains("not a verified user ruling"));
        assert!(!answer_heading(&card, AnswerOrigin::Other).contains("This is the user's ruling."));
        assert!(answer_heading(&card, AnswerOrigin::Deadline).contains("No user ruling was made"));
    }

    #[test]
    fn presentation_migration_preserves_inactivity_until_real_activity() {
        let now = STALE_MS + 100;
        let mut card = api::Decision {
            kind: "question".into(),
            state: "open".into(),
            updated_at: now,
            context: json!({"_decision_backfill":{"activity_at":100,"revised_at":now}}),
            ..Default::default()
        };
        let reference = "session:sample:request";
        assert!(stale_reason(&card, reference, Some("running"), false, false, now, 7).is_some());
        card.updated_at += 1;
        assert_eq!(stale_reason(&card, reference, Some("running"), false, false, now + 1, 7), None);
    }

    #[test]
    fn stale_sweep_uses_injected_time_and_keeps_gated_cards_out() {
        let now = STALE_MS + 100;
        let mut card = api::Decision { kind: "question".into(), state: "open".into(), updated_at: 101, ..Default::default() };
        let reference = "session:sample:request";
        assert_eq!(stale_reason(&card, reference, Some("running"), false, false, now, 7), None);
        card.updated_at = 100;
        assert_eq!(
            stale_reason(&card, reference, Some("running"), false, false, now, 7),
            Some("The request has had no activity for the configured stale threshold.")
        );
        assert_eq!(stale_reason(&card, reference, Some("running"), false, false, now, 8), None);
        assert!(stale_reason(&card, reference, Some("running"), false, false, now, 1).is_some());
        card.updated_at = now;
        assert_eq!(stale_reason(&card, reference, Some("running"), true, false, now, 7), Some("The raising session was archived."));
        assert_eq!(stale_reason(&card, reference, Some("ended"), false, false, now, 7), Some("The raising session ended."));
        assert_eq!(stale_reason(&card, reference, Some("running"), false, true, now, 7), Some("The referenced work was closed."));
        card.deadline = Some(now + 1);
        assert_eq!(stale_reason(&card, reference, Some("ended"), true, true, now, 7), None);
        card.deadline = None;
        assert_eq!(stale_reason(&card, "approval:sample:request", Some("ended"), true, true, now, 7), None);
    }

    async fn question_head() -> (tempfile::TempDir, crate::Head) {
        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            auth: false,
            ..Default::default()
        })
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm) \
             VALUES ('session', ?, 'Asking agent', '', 'c', 'm', 'idle', 0, 0, ?)",
        )
        .bind(c6_core::WorkerId::new().to_string())
        .bind(crate::realms::HOME)
        .execute(&head.state.store.pool)
        .await
        .unwrap();
        (dir, head)
    }

    #[tokio::test]
    async fn depth_two_decision_is_answerable_at_root_but_delivers_only_to_raiser() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        for (id, parent, call, realm) in [
            ("child", "session", Some("task-1"), "home"),
            ("grandchild", "child", Some("task-2"), "home"),
            ("side", "session", None, "home"),
            ("foreign", "session", Some("task-3"), "root"),
        ] {
            sqlx::query(
                "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, parent_id, parent_call_id) \
                 SELECT ?, worker_id, ?, cwd, connection_id, model, 'idle', 0, 0, ?, ?, ? FROM sessions WHERE id = 'session'",
            )
            .bind(id)
            .bind(format!("Synthetic {id}"))
            .bind(realm)
            .bind(parent)
            .bind(call)
            .execute(&st.store.pool)
            .await
            .unwrap();
        }
        let raised = from_session(
            st,
            "grandchild",
            "decision",
            &json!({
                "title":"Retry the synthetic job?", "options":[{"label":"Retry"}],
                "context":{"root_session":"foreign", "root_session_title":"Untrusted title"}
            }),
        )
        .await
        .unwrap();
        let id = raised["id"].as_i64().unwrap();
        let caller = Caller::in_realm("home");
        let cards = of_session(st, "session", &caller).await.unwrap();
        assert_eq!(cards.len(), 1);
        let card = &cards[0];
        assert_eq!(card.id, id);
        assert_eq!(card.context["session"], "grandchild");
        assert_eq!(card.context["source_session_title"], "Synthetic grandchild");
        assert_eq!(card.context["root_session"], "session");
        assert_eq!(card.context["root_session_title"], "Asking agent");
        assert_eq!(decision_root_path(card), Some(format!("/sessions/session#decision-{id}")));
        let waiting = crate::attention::of_session(st, "session", &caller).await.unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].decision_id, Some(id));
        assert_eq!(waiting[0].session_id.as_deref(), Some("session"));
        let attention = crate::attention::get(st, &caller).await.unwrap();
        assert_eq!(attention.waiting[0].session_id.as_deref(), Some("session"));
        assert_eq!(attention.waiting[0].detail, "Asking agent");

        // A refresh of the same request does not enqueue another root notice.
        let reference = reference_of(st, id).await.unwrap();
        open(
            st,
            &api::DecisionIn {
                title: card.title.clone(),
                context: card.context.clone(),
                source: card.source.clone(),
                ..Default::default()
            },
            "home",
            &reference,
        )
        .await
        .unwrap();
        let commands: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT data FROM commands WHERE session_id = 'session'").fetch_all(&st.store.pool).await.unwrap();
        assert_eq!(commands.len(), 1);
        let notice = c6_proto::SessionCommand::decode(commands[0].as_slice()).unwrap();
        let Some(c6_proto::session_command::Kind::DelegationEnded(notice)) = notice.kind else { panic!("quiet report") };
        assert!(!notice.wake);
        assert!(notice.call_id.is_empty());
        assert_eq!(notice.child_session_id, "grandchild");
        assert_eq!(notice.report, "subagent Synthetic grandchild is waiting on the user: Retry the synthetic job?");
        assert_eq!(notice.task_notice.unwrap().status, "progress");

        // Answer through the root's card, not a second request or a root input.
        let http = reqwest::Client::new();
        let response = http
            .post(format!("http://127.0.0.1:{}/api/v1/decisions/{id}/answer", head.ui_addrs[0].port()))
            .json(&json!({"option":"Retry"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert!(of_session(st, "session", &caller).await.unwrap().is_empty());
        assert!(crate::attention::of_session(st, "session", &caller).await.unwrap().is_empty());
        let commands: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT session_id, text FROM commands ORDER BY created_at, id").fetch_all(&st.store.pool).await.unwrap();
        assert_eq!(commands.len(), 2, "answer adds no extra root notice");
        assert!(
            commands.iter().any(|(session, text)| session == "grandchild" && text.as_deref().is_some_and(|t| t.contains("Answer: Retry")))
        );

        for source in ["side", "foreign"] {
            let raised = from_session(st, source, "decision", &json!({"title":"Independent question"})).await.unwrap();
            let card = get(st, raised["id"].as_i64().unwrap()).await.unwrap().unwrap();
            assert_eq!(card.context["root_session"], source);
            assert!(decision_root_path(&card).is_none());
        }
        assert!(of_session(st, "session", &caller).await.unwrap().is_empty(), "no side-chat or cross-realm descendants");
        let old = from_session(st, "grandchild", "decision", &json!({"title":"Use the first synthetic plan?"})).await.unwrap();
        let next = from_session(
            st,
            "grandchild",
            "decision",
            &json!({
                "title":"Use the revised synthetic plan?", "supersedes":[old["id"]]
            }),
        )
        .await
        .unwrap();
        let cards = of_session(st, "session", &caller).await.unwrap();
        assert_eq!(cards.len(), 1);
        assert_eq!(cards[0].id, next["id"].as_i64().unwrap());
        assert_eq!(get(st, old["id"].as_i64().unwrap()).await.unwrap().unwrap().state, "superseded");
        from_session(st, "grandchild", "decision_withdraw", &json!({"id":next["id"], "reason":"The synthetic plan is obsolete."}))
            .await
            .unwrap();
        assert!(of_session(st, "session", &caller).await.unwrap().is_empty());
        let notices: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM commands WHERE session_id = 'session'").fetch_one(&st.store.pool).await.unwrap();
        assert_eq!(notices, 3, "only opening each new descendant request queues a quiet notice");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reraised_structured_case_keeps_its_original_evidence_and_recommendation_together() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        let mut input: api::DecisionIn = serde_json::from_value(json!({
            "title":"Use the sample?", "document":"Original evidence", "group":"Synthetic grouping",
            "options":[{"label":"Keep","does":"Keep the sample"}],
            "presentation":{"question":"Use the sample?","situation":"Original situation",
                "recommendation":{"option":"Keep","why":"Original reason","confidence":"medium"}}
        }))
        .unwrap();
        let before = open(st, &input, crate::realms::HOME, "watch:0:snapshot").await.unwrap();
        input.document = "Replacement evidence".into();
        input.presentation.as_mut().unwrap().situation = "Replacement situation".into();
        let after = open(st, &input, crate::realms::HOME, "watch:0:snapshot").await.unwrap();
        assert_eq!(after.id, before.id);
        assert_eq!(after.document, before.document);
        assert_eq!(after.presentation, before.presentation);
        assert!(after.count > before.count);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn supersession_preserves_bidirectional_links_and_requires_the_same_raiser() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        sqlx::query("UPDATE sessions SET last_seq = 17 WHERE id = 'session'").execute(&st.store.pool).await.unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, parent_id) \
             SELECT 'child', worker_id, 'Synthetic child', cwd, connection_id, model, status, 0, 0, realm, id FROM sessions WHERE id = 'session'",
        )
        .execute(&st.store.pool)
        .await
        .unwrap();
        let req = |title| json!({"title": title, "presentation": {"question": title}});
        let old = from_session(st, "session", "decision", &req("First synthetic question?")).await.unwrap()["id"].as_i64().unwrap();
        let mut replacement = req("Second synthetic question?");
        replacement["supersedes"] = json!([old]);
        assert!(from_session(st, "different-agent", "decision", &replacement).await.is_err());
        assert_eq!(get(st, old).await.unwrap().unwrap().state, "open");
        let new = from_session(st, "session", "decision", &replacement).await.unwrap()["id"].as_i64().unwrap();
        let before = get(st, old).await.unwrap().unwrap();
        let after = get(st, new).await.unwrap().unwrap();
        assert_eq!(before.state, "superseded");
        assert_eq!(before.answer, None);
        assert_eq!(before.context["superseded_by"], json!(new));
        assert_eq!(after.context["session_event_seq"], json!(17));
        assert_eq!(after.presentation.unwrap().supersedes, vec![old]);
        assert!(from_session(st, "different-agent", "decision_withdraw", &json!({"id": new, "reason": "No longer needed"})).await.is_err());
        from_session(st, "session", "decision_withdraw", &json!({"id": new, "reason": "No longer needed"})).await.unwrap();
        assert_eq!(get(st, new).await.unwrap().unwrap().answer, None);
        let child_request = from_session(st, "child", "decision", &req("Synthetic child question?")).await.unwrap()["id"].as_i64().unwrap();
        from_session(st, "session", "decision_withdraw", &json!({"id": child_request, "reason": "Parent withdrew this request"}))
            .await
            .unwrap();
        assert_eq!(get(st, child_request).await.unwrap().unwrap().state, "withdrawn");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn review_preflights_exact_recommendations_and_stale_closure_has_no_ruling() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        let user = Caller { browser: true, ..Caller::in_realm(realm) };
        let card: api::DecisionIn = serde_json::from_value(json!({
            "kind": "approve", "title": "Synthetic review", "options": [{"label": "Record agreement"}],
            "presentation": {"recommendation": {"option": "Record agreement", "why": "Fixture", "confidence": "high"}}
        }))
        .unwrap();
        let review = open(st, &card, realm, "watch:0:review").await.unwrap();
        let age = now_ms() - STALE_MS - 1;
        let stale = open(st, &card, realm, "watch:0:stale").await.unwrap();
        sqlx::query("UPDATE decisions SET updated_at = ? WHERE id = ?").bind(age).bind(stale.id).execute(&st.store.pool).await.unwrap();
        let blocking = open(st, &card, realm, "").await.unwrap();
        assert_eq!(open_count(st, &user).await.unwrap(), 1);
        assert_eq!(list(st, "open", &user).await.unwrap()[0].id, blocking.id);
        let mixed = ReviewBatch {
            ids: vec![review.id, blocking.id],
            expected_updated_at: [(review.id, review.updated_at), (blocking.id, blocking.updated_at)].into(),
        };
        assert!(review_recommended(st, &mixed, &user).await.is_err());
        assert_eq!(get(st, review.id).await.unwrap().unwrap().state, "open");
        let stale_batch =
            ReviewBatch { ids: vec![review.id, stale.id], expected_updated_at: [(review.id, review.updated_at), (stale.id, age)].into() };
        assert!(review_recommended(st, &stale_batch, &user).await.is_err());
        assert_eq!(get(st, review.id).await.unwrap().unwrap().state, "open");
        assert_eq!(get(st, stale.id).await.unwrap().unwrap().state, "open");
        let wrong = api::DecisionAnswer { option: Some(" Record agreement".into()), ..Default::default() };
        assert!(answer(st, review.id, &wrong, "test").await.is_err());
        let mut batch = ReviewBatch { ids: vec![review.id], expected_updated_at: [(review.id, review.updated_at)].into() };
        let revised =
            edit(st, review.id, &api::DecisionEdit { note: Some("Synthetic revision".into()), ..Default::default() }).await.unwrap();
        assert!(review_recommended(st, &batch, &user).await.is_err());
        assert_eq!(get(st, review.id).await.unwrap().unwrap().state, "open");
        let outdated_individual = api::DecisionAnswer {
            option: Some("Record agreement".into()),
            expected_updated_at: Some(review.updated_at),
            from_review: true,
            ..Default::default()
        };
        assert!(answer_as(st, review.id, &outdated_individual, "browser", Some(&user)).await.is_err());
        assert_eq!(get(st, review.id).await.unwrap().unwrap().state, "open");
        batch.expected_updated_at.insert(review.id, revised.updated_at);
        let applied = review_recommended(st, &batch, &user).await.unwrap();
        assert_eq!(applied[0].answer.as_ref().unwrap()["option"], "Record agreement");
        let closed = close_stale(st, &[stale.id], &user).await.unwrap();
        assert_eq!(closed[0].state, "closed");
        assert_eq!(closed[0].answer, None);
        assert_eq!(closed[0].answered_at, None);
        assert!(closed[0].context["closed_without_answer"].is_string());
        let summary = stats(st, &user).await.unwrap();
        assert_eq!(summary["answered_in_review"], 1);
        assert_eq!(summary["closed_stale"], 1);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reversal_requires_a_changed_browser_ruling_on_a_reopened_answer() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        let user = Caller { browser: true, ..Caller::in_realm(realm) };
        let token = Caller { api_token_name: Some("carbon6".into()), ..Caller::in_realm(realm) };
        let card: api::DecisionIn = serde_json::from_value(json!({
            "title": "Synthetic choice", "options": [{"label": "North"}, {"label": "South"}]
        }))
        .unwrap();
        let id = open(st, &card, realm, "").await.unwrap().id;
        let reopen = api::DecisionEdit { state: Some("open".into()), ..Default::default() };
        let north = api::DecisionAnswer { option: Some("North".into()), ..Default::default() };
        let south = api::DecisionAnswer { option: Some("South".into()), ..Default::default() };
        let reversal = |d: api::Decision| d.context["_decision_metrics"]["reversed_at"].as_i64();
        assert_eq!(reversal(answer_as(st, id, &north, "carbon6", Some(&user)).await.unwrap()), None);
        edit(st, id, &reopen).await.unwrap();
        assert_eq!(reversal(answer_as(st, id, &north, "carbon6", Some(&user)).await.unwrap()), None);
        edit(st, id, &reopen).await.unwrap();
        assert_eq!(reversal(answer_as(st, id, &south, "carbon6", Some(&token)).await.unwrap()), None);
        edit(st, id, &reopen).await.unwrap();
        let final_answer = answer_as(st, id, &north, "carbon6", Some(&user)).await.unwrap();
        assert!(final_answer.answered_at.is_some());
        assert_eq!(reversal(final_answer.clone()), final_answer.answered_at);
        assert_eq!(stats(st, &user).await.unwrap()["reversed"], 1);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn push_approval_requires_a_matching_user_answer_in_the_session_tree() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        let root = st.store.session("session").await.unwrap().unwrap();
        let worker = root.worker_id.parse::<c6_core::WorkerId>().unwrap();
        for (id, parent, realm) in [
            ("child", Some("session"), crate::realms::HOME),
            ("grandchild", Some("child"), crate::realms::HOME),
            ("integrator", Some("session"), crate::realms::HOME),
            ("unrelated", None, crate::realms::HOME),
            ("other-realm", Some("session"), "test-other"),
        ] {
            sqlx::query(
                "INSERT INTO sessions (id, parent_id, realm, worker_id, title, cwd, connection_id, model, status, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, '', 'c', 'm', 'idle', 0, 0)",
            )
            .bind(id)
            .bind(parent)
            .bind(realm)
            .bind(&root.worker_id)
            .bind(id)
            .execute(&st.store.pool)
            .await
            .unwrap();
        }
        let repo = "https://example.org/acme/widget.git";
        let branch = "integration";
        let sha = "a".repeat(40);
        let input = |session: &str, branch: &str, sha: &str| json!({"session_id": session, "push_approval": {"repository": repo, "branch": branch, "sha": sha}});
        let rpc = |p| crate::fabric::handle(st, worker, "session.decision", p);
        let check = |session: &str| rpc(input(session, branch, &sha));
        let approval = api::DecisionAnswer { option: Some("Go ahead".into()), note: "Only this commit".into(), ..Default::default() };
        let request = json!({"title": "Approve this push?", "document": format!("Push `{sha}` to `{branch}` in `{repo}`?"),
            "options": [{"label": "Go ahead"}, {"label": "Wait"}]});
        st.store.set_archived(&root.id, true).await.unwrap();
        let token_card = from_session(st, "session", "decision", &request).await.unwrap()["id"].as_i64().unwrap();
        let token = Caller { api_token_name: Some("carbon6".into()), ..Caller::in_realm(crate::realms::HOME) };
        answer_as(st, token_card, &approval, "carbon6", Some(&token)).await.unwrap();
        assert_eq!(check("grandchild").await.unwrap()["user_answered_decisions"], json!([]));

        let text = format!("I approve pushing {sha} to {branch} in {repo}.");
        let event = |seq, text: &str, human_origin, from_session_id: &str| SessionEvent {
            seq,
            ts_ms: seq as i64,
            kind: Some(session_event::Kind::User(c6_proto::UserMessage {
                text: text.into(),
                human_origin,
                from_session_id: from_session_id.into(),
                ..Default::default()
            })),
        };
        let approve = "Push the branch so I can start CI.";
        let withdraw = "Stop, do not push.";
        crate::store::tests::insert_events(
            &st.store,
            "session",
            &[
                event(1, &text, false, ""),
                event(2, approve, true, ""),
                event(3, &text, true, "child"),
                event(4, &text, true, ""),
                event(5, withdraw, true, ""),
            ],
        )
        .await;
        let expected_chat = json!([
            {"seq": 5, "at": 5, "text": withdraw, "recent": true, "exact_branch_sha": false, "truncated": false},
            {"seq": 4, "at": 4, "text": text, "recent": true, "exact_branch_sha": true, "truncated": false},
            {"seq": 2, "at": 2, "text": approve, "recent": true, "exact_branch_sha": false, "truncated": false}
        ]);
        let direct = check("grandchild").await.unwrap();
        assert_eq!(direct["root_user_messages"], expected_chat);
        assert_eq!(direct["user_answered_decisions"], json!([]));

        // An ordinary decision asked in a sibling, answered on the Decisions page.
        let id = from_session(st, "integrator", "decision", &request).await.unwrap()["id"].as_i64().unwrap();
        let url = format!("http://127.0.0.1:{}/api/v1/decisions/{id}/answer", head.ui_addrs[0].port());
        let response = reqwest::Client::new().post(url).header("x-c6-realm", crate::realms::HOME).json(&approval).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        edit(st, id, &api::DecisionEdit { note: Some("Editable card note".into()), ..Default::default() }).await.unwrap();
        let result = check("grandchild").await.unwrap();
        assert_eq!(result["root"], "session");
        assert_eq!(result["root_user_messages"], expected_chat);
        let decisions = result["user_answered_decisions"].as_array().unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0]["session"], "integrator");
        assert_eq!(decisions[0]["id"], id);
        assert_eq!(decisions[0]["option"], "Go ahead");
        assert_eq!(decisions[0]["answer_text"], "Only this commit");
        for result in [check("unrelated").await.unwrap(), check("other-realm").await.unwrap()] {
            assert_eq!(result["root_user_messages"], json!([]));
            assert_eq!(result["user_answered_decisions"], json!([]));
        }
        for result in
            [rpc(input("child", "other-branch", &sha)).await.unwrap(), rpc(input("child", branch, &"b".repeat(40))).await.unwrap()]
        {
            let chat = result["root_user_messages"].as_array().unwrap();
            assert_eq!(chat.len(), 3);
            assert!(chat.iter().all(|m| m["exact_branch_sha"] == false));
            assert_eq!(result["user_answered_decisions"], json!([]));
        }
        let later: Vec<_> = (6..=20).map(|seq| event(seq, "A separate message.", true, "")).collect();
        crate::store::tests::insert_events(&st.store, "session", &later).await;
        let bounded = check("grandchild").await.unwrap();
        assert_eq!(bounded["root_context_bounded"], true);
        let chat = bounded["root_user_messages"].as_array().unwrap();
        assert_eq!(chat.len(), 13);
        assert_eq!(chat[12]["seq"], 4);
        assert_eq!(chat[12]["recent"], false);
        assert_eq!(chat[12]["exact_branch_sha"], true);
        assert!(rpc(input("child", branch, "abcdef")).await.is_err());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn archived_question_answers_are_recorded_but_other_delivery_failures_stay_open() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        let http = reqwest::Client::new();
        let api = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
        let card = from_session(
            st,
            "session",
            "decision",
            &json!({"title": "Which region?", "options": [{"label": "Keep"}],
                "form": [{"name": "region", "label": "Region", "required": true}]}),
        )
        .await
        .unwrap();
        let id = card["id"].as_i64().unwrap();
        assert!(st.store.set_archived("session", true).await.unwrap());
        let response = http
            .post(format!("{api}/decisions/{id}/answer"))
            .json(&json!({"option": "Keep", "values": {"region": "us-east"}, "note": "Leave staging here"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let answered: api::Decision = response.json().await.unwrap();
        assert_eq!(answered.state, "answered");
        assert_eq!(answered.answer, Some(json!({"option": "Keep", "values": {"region": "us-east"}})));
        assert_eq!(answered.note, "Leave staging here");
        assert_eq!(answered.answered_via, "carbon6");
        assert!(answered.answered_at.is_some());
        assert_eq!(get(st, id).await.unwrap().unwrap(), answered);
        assert_eq!(st.store.session("session").await.unwrap().unwrap().archived, 1);
        let commands: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM commands WHERE session_id = 'session'").fetch_one(&st.store.pool).await.unwrap();
        assert_eq!(commands, 0, "recording an answer must not enqueue input or unarchive its session");

        // A different bad request and a missing session must still fail,
        // rather than turning all question-delivery errors into warnings.
        st.store.set_archived("session", false).await.unwrap();
        sqlx::query("UPDATE sessions SET observed = 1 WHERE id = 'session'").execute(&st.store.pool).await.unwrap();
        for (session, status) in [("session", reqwest::StatusCode::BAD_REQUEST), ("missing", reqwest::StatusCode::NOT_FOUND)] {
            if session == "missing" {
                // An erased or unknown caller cannot create a durable card.
                assert!(from_session(st, session, "decision", &json!({"title":"Late request"})).await.is_err());
                sqlx::query(
                    "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at) \
                     SELECT 'missing', worker_id, 'Temporary question fixture', cwd, connection_id, model, 'idle', 0, 0 \
                     FROM sessions WHERE id = 'session'",
                )
                .execute(&st.store.pool)
                .await
                .unwrap();
            }
            let card = from_session(st, session, "decision", &json!({"title": format!("Question from {session}")})).await.unwrap();
            let id = card["id"].as_i64().unwrap();
            if session == "missing" {
                // Exercise a session disappearing *after* its question exists,
                // without weakening the caller-existence/privacy fence.
                sqlx::query("DELETE FROM sessions WHERE id = 'missing'").execute(&st.store.pool).await.unwrap();
            }
            let response = http.post(format!("{api}/decisions/{id}/answer")).json(&json!({"note": "An answer"})).send().await.unwrap();
            assert_eq!(response.status(), status);
            let pending = get(st, id).await.unwrap().unwrap();
            assert_eq!(pending.state, "open");
            assert!(pending.answer.is_none() && pending.answered_at.is_none());
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_archived_task_refuses_do_it_here_but_can_still_be_put_away() {
        let (_dir, head) = question_head().await;
        let st = &head.state;
        let card = task_card(st, "session", "task_propose", &json!({"title": "Clean up", "prompt": "Remove dead code"})).await.unwrap();
        let id = card["id"].as_i64().unwrap();
        st.store.set_archived("session", true).await.unwrap();
        let http = reqwest::Client::new();
        let url = format!("http://127.0.0.1:{}/api/v1/decisions/{id}/answer", head.ui_addrs[0].port());
        let response = http.post(&url).json(&json!({"option": TASK_HERE})).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        let error: api::ApiError = response.json().await.unwrap();
        assert_eq!(error.error, crate::sessions::ARCHIVED_INPUT_MESSAGE);
        assert_eq!(get(st, id).await.unwrap().unwrap().state, "open");
        let response = http.post(&url).json(&json!({"option": "Not now"})).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let answered: api::Decision = response.json().await.unwrap();
        assert_eq!(answered.state, "answered");
        assert_eq!(answered.answer.unwrap()["option"], "Not now");
        assert!(st.store.queued_inputs("session").await.unwrap().is_empty());
        head.shutdown().await.unwrap();
    }

    #[test]
    fn a_card_drops_automatic_labels_its_agent_copied() {
        let labels = json!(["vpn", "folder:~/projects/mainland-vpn", "worker:zmbp", "client:acme", 7]);
        assert_eq!(card_labels(&labels), ["vpn", "client:acme"]);
        assert!(card_labels(&Value::Null).is_empty());
    }
}
