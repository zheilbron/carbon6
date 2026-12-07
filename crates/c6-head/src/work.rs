//! Work: what you've left open (docs/work.md). A work item is something
//! you mean to finish, with the sessions, requests, conversations,
//! decisions and outside things attached to it. Items are records of the
//! system collection `work` in their realm, each with its history; their
//! state is worked out from what's attached when they're read.
//!
//! Agents do three things, each with an editable prompt: guess which work
//! a session you start belongs to (`work.attach`), keep each item's "where
//! was I" note and offer "looks done" (`work.summary`), and group what's
//! open into work once (`work.propose`). Only you close work.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use c6_api as api;
use c6_api::work::{
    Attached, LiveAttached, Quote, Todo, TodoNew, TodoPatch, TodoStart, Told, WorkFields, WorkItem, WorkNote, WorkOffer, WorkProposal,
    WorkRef, WorkSettings,
};
use c6_core::now_ms;
use c6_llm::{Accumulator, Block, Message, ModelRequest, Role};
use futures::StreamExt;
use serde_json::{Value, json};
use sqlx::Row;
use tracing::{info, warn};

use crate::realms::Caller;
use crate::{HeadState, bad_request, not_found};

/// The system collection.
pub const WORK: &str = "work";
/// The per-realm setting (`api::work::WorkSettings`).
pub const SETTING: &str = "work";
/// The routing label a rule names to pick the model for work's agent steps.
pub const ROUTE_LABEL: &str = "task:work";
const MAX_TITLE: usize = 200;
const MAX_ATTACHED: usize = 200;
const MAX_OPEN_TODOS: usize = 50;
/// Bounds the live checklist, including ticked entries; work bypasses the generic record-size limit.
const MAX_TOTAL_TODOS: usize = 500;
const MAX_TODO_TEXT: usize = 300;
const MAX_TODO_PROMPT: usize = 20_000;
/// What a note's model call reads at most (about 8,000 tokens).
const MAX_INPUT_CHARS: usize = 32_000;
const DAY: i64 = 24 * 3600 * 1000;

pub async fn settings(st: &HeadState, realm: &str) -> WorkSettings {
    st.store.setting_for(SETTING, realm).await.ok().flatten().and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()
}

// --- Records ----------------------------------------------------------------

struct Stored {
    id: String,
    realm: String,
    version: i64,
    fields: WorkFields,
    labels: Vec<String>,
    created_at: i64,
    updated_at: i64,
    created_by: String,
}

fn stored(r: &sqlx::sqlite::SqliteRow) -> Stored {
    Stored {
        id: r.get("id"),
        realm: r.get("realm"),
        version: r.get("version"),
        fields: serde_json::from_str(&r.get::<String, _>("fields")).unwrap_or_default(),
        labels: serde_json::from_str(&r.get::<String, _>("labels")).unwrap_or_default(),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
        created_by: r.try_get("created_by").unwrap_or_default(),
    }
}

async fn load(st: &HeadState, id: &str) -> anyhow::Result<Option<Stored>> {
    Ok(sqlx::query("SELECT * FROM records WHERE collection = ? AND id = ?")
        .bind(WORK)
        .bind(id)
        .fetch_optional(&st.store.pool)
        .await?
        .as_ref()
        .map(stored))
}

/// A work item the caller may see.
async fn visible(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<Stored> {
    match load(st, id).await? {
        Some(r) if caller.sees(&r.realm) => Ok(r),
        _ => Err(not_found(format!("no work item {id}"))),
    }
}

/// Open items (and snoozed ones), or closed ones, of a realm (None: all).
async fn rows(st: &HeadState, realm: Option<&str>, closed: bool) -> anyhow::Result<Vec<Stored>> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT * FROM records WHERE collection = ? AND (? IS NULL OR realm = ?) AND json_extract(fields, '$.status') {} 'open' \
         ORDER BY updated_at DESC LIMIT {}",
        if closed { "!=" } else { "=" },
        if closed { 200 } else { 2000 }
    )))
    .bind(WORK)
    .bind(realm)
    .bind(realm)
    .fetch_all(&st.store.pool)
    .await?;
    Ok(rows.iter().map(stored).collect())
}

/// Puts a work item in a project of its realm (with a phase), or takes it
/// out (`project` ""). A work item is in one project at most.
pub async fn set_project(st: &HeadState, id: &str, realm: &str, project: &str, phase: &str, by: &str) -> anyhow::Result<()> {
    let w = load(st, id).await?.ok_or_else(|| not_found(format!("no work item {id}")))?;
    if w.realm != realm {
        return Err(bad_request(format!("that work is in realm {}, the project in {realm}", w.realm)));
    }
    let before = w.fields.project.clone();
    modify(st, id, by, None, |f| {
        if f.project == project && f.phase == phase && f.project_guess == (!project.is_empty() && by.starts_with("agent:")) {
            return Ok(false);
        }
        f.project = project.to_owned();
        f.phase = if project.is_empty() { String::new() } else { phase.to_owned() };
        f.project_guess = !project.is_empty() && by.starts_with("agent:");
        Ok(true)
    })
    .await?;
    // Both projects moved: their notes are brought up to date.
    let now = now_ms();
    for p in [before.as_str(), project] {
        if !p.is_empty() {
            crate::projects::touch(st, p, now).await?;
            crate::projects::refresh(st, p);
        }
    }
    Ok(())
}

/// The connection and model of a work item's latest session.
pub(crate) async fn latest_model(st: &HeadState, id: &str) -> Option<(String, String)> {
    let r = load(st, id).await.ok()??;
    let mut latest: Option<crate::store::SessionRow> = None;
    for a in &r.fields.attached {
        if let Some(sid) = a.reference.strip_prefix("session:")
            && let Ok(Some(s)) = st.store.session(sid).await
            && latest.as_ref().is_none_or(|l| l.updated_at < s.updated_at)
        {
            latest = Some(s);
        }
    }
    latest.map(|s| (s.connection_id, s.model)).filter(|(c, _)| !c.is_empty())
}

/// A work item's next step, from its note.
pub(crate) async fn next_step(st: &HeadState, id: &str) -> Option<String> {
    load(st, id).await.ok()??.fields.note.map(|n| n.next).filter(|n| !n.is_empty())
}

/// The project a work item is in.
/// A work item's title and "done when".
pub async fn title_and_goal(st: &HeadState, id: &str) -> Option<(String, String)> {
    load(st, id).await.ok().flatten().map(|r| (r.fields.title, r.fields.done_when))
}

pub(crate) async fn fields_in(st: &HeadState, realm: &str, id: &str) -> anyhow::Result<Option<WorkFields>> {
    Ok(load(st, id).await?.filter(|r| r.realm == realm).map(|r| r.fields))
}

pub async fn project_of(st: &HeadState, id: &str) -> Option<String> {
    load(st, id).await.ok().flatten().map(|r| r.fields.project).filter(|p| !p.is_empty())
}

/// The phase of its project a work item is in.
pub async fn phase_of(st: &HeadState, id: &str) -> Option<String> {
    load(st, id).await.ok().flatten().map(|r| r.fields.phase).filter(|p| !p.is_empty())
}

/// A work item's title.
pub async fn title_of(st: &HeadState, id: &str) -> Option<String> {
    load(st, id).await.ok().flatten().map(|r| r.fields.title)
}

/// The ids of the work items in a project (open and closed).
pub async fn in_project(st: &HeadState, project: &str) -> anyhow::Result<Vec<String>> {
    Ok(sqlx::query_scalar("SELECT id FROM records WHERE collection = ? AND json_extract(fields, '$.project') = ? ORDER BY updated_at DESC")
        .bind(WORK)
        .bind(project)
        .fetch_all(&st.store.pool)
        .await?)
}

/// The work items in a project, as they are now.
pub async fn items_in_project(st: &HeadState, project: &str) -> anyhow::Result<Vec<WorkItem>> {
    let rows = sqlx::query(
        "SELECT * FROM records WHERE collection = ? AND json_extract(fields, '$.project') = ? ORDER BY updated_at DESC LIMIT 1000",
    )
    .bind(WORK)
    .bind(project)
    .fetch_all(&st.store.pool)
    .await?;
    view(st, rows.iter().map(stored).collect()).await
}

/// Whether a work item holds a ref.
pub async fn holds(st: &HeadState, id: &str, reference: &str) -> bool {
    load(st, id).await.ok().flatten().is_some_and(|r| r.fields.attached.iter().any(|a| a.reference == reference))
}

/// The refs a work item holds.
pub async fn refs(st: &HeadState, id: &str) -> Vec<String> {
    load(st, id).await.ok().flatten().map(|r| r.fields.attached.into_iter().map(|a| a.reference).collect()).unwrap_or_default()
}

/// Attaches a ref to a work item as `by` (a session: what it made).
pub async fn attach_by(st: &HeadState, id: &str, r: &WorkRef, by: &str) -> anyhow::Result<()> {
    modify(st, id, by, None, |f| attach_to(f, r, by)).await?;
    refresh(st, id);
    joined(st, std::slice::from_ref(r)).await;
    Ok(())
}

/// Sessions now serving work are no project's quick sessions.
async fn joined(st: &HeadState, refs: &[WorkRef]) {
    for r in refs {
        if let Some(s) = r.reference.strip_prefix("session:") {
            crate::projects::session_joined_work(st, s).await;
        }
    }
}

/// The open items something is attached to.
pub async fn holding(st: &HeadState, reference: &str) -> anyhow::Result<Vec<String>> {
    holding_in(st, reference, None).await
}

/// The open work each session serves, for the live list: the item that
/// moved last, when it is in several.
pub async fn session_tags(st: &HeadState, realm: Option<&str>) -> anyhow::Result<HashMap<String, api::work::WorkTag>> {
    let rows = sqlx::query(
        "SELECT substr(json_extract(a.value, '$.ref'), 9) AS session, r.id, coalesce(json_extract(r.fields, '$.title'), '') AS title, \
         coalesce(p.id, '') AS project, coalesce(json_extract(p.fields, '$.title'), '') AS project_title \
         FROM records r JOIN json_each(r.fields, '$.attached') a \
         LEFT JOIN records p ON p.collection = ? AND p.realm = r.realm AND p.id = json_extract(r.fields, '$.project') \
         WHERE r.collection = ? AND json_extract(r.fields, '$.status') = 'open' \
         AND (? IS NULL OR r.realm = ?) AND json_extract(a.value, '$.ref') LIKE 'session:%' ORDER BY r.updated_at",
    )
    .bind(crate::projects::PROJECTS)
    .bind(WORK)
    .bind(realm)
    .bind(realm)
    .fetch_all(&st.store.pool)
    .await?;
    // Quick sessions (docs/projects.md §3.1): a project and no work.
    let quick = sqlx::query(
        "SELECT json_extract(q.value, '$.session') AS session, r.id AS project, coalesce(json_extract(r.fields, '$.title'), '') AS title \
         FROM records r, json_each(r.fields, '$.sessions') q WHERE r.collection = ? AND (? IS NULL OR r.realm = ?) ORDER BY r.updated_at",
    )
    .bind(crate::projects::PROJECTS)
    .bind(realm)
    .bind(realm)
    .fetch_all(&st.store.pool)
    .await?;
    let mut tags: HashMap<String, api::work::WorkTag> = quick
        .iter()
        .map(|r| {
            let tag = api::work::WorkTag { project: r.get("project"), project_title: r.get("title"), ..Default::default() };
            (r.get("session"), tag)
        })
        .collect();
    // Later rows (moved last) win; work wins over a quick session.
    tags.extend(rows.iter().map(|r| {
        let tag =
            api::work::WorkTag { id: r.get("id"), title: r.get("title"), project: r.get("project"), project_title: r.get("project_title") };
        (r.get("session"), tag)
    }));
    Ok(tags)
}

async fn holding_in(st: &HeadState, reference: &str, realm: Option<&str>) -> anyhow::Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT r.id FROM records r WHERE r.collection = ? AND json_extract(r.fields, '$.status') = 'open' \
         AND (? IS NULL OR r.realm = ?) \
         AND EXISTS (SELECT 1 FROM json_each(r.fields, '$.attached') a WHERE json_extract(a.value, '$.ref') = ?) ORDER BY r.updated_at DESC",
    )
    .bind(WORK)
    .bind(realm)
    .bind(realm)
    .bind(reference)
    .fetch_all(&st.store.pool)
    .await?)
}

async fn history(
    tx: &mut sqlx::SqliteConnection,
    id: &str,
    version: i64,
    op: &str,
    fields: &Value,
    by: &str,
    at: i64,
) -> anyhow::Result<()> {
    sqlx::query("INSERT OR REPLACE INTO record_history (record_id, version, op, fields, changed_by, changed_at) VALUES (?, ?, ?, ?, ?, ?)")
        .bind(id)
        .bind(version)
        .bind(op)
        .bind(fields.to_string())
        .bind(by)
        .bind(at)
        .execute(&mut *tx)
        .await?;
    Ok(())
}

fn check_title(t: &str) -> anyhow::Result<String> {
    let t = t.trim();
    if t.is_empty() || t.chars().count() > MAX_TITLE {
        return Err(bad_request(format!("work needs a title (up to {MAX_TITLE} characters)")));
    }
    Ok(t.to_owned())
}

/// A ref names what it points at: `session:`, `request:`, `thread:`,
/// `chat:`, `decision:`, or an http(s) URL.
fn check_ref(r: &str) -> anyhow::Result<String> {
    let r = r.trim();
    let ok = ["session:", "request:", "thread:", "chat:", "decision:", "doc:", "http://", "https://"]
        .iter()
        .any(|p| r.strip_prefix(p).is_some_and(|rest| !rest.is_empty()))
        && r.len() <= 2000
        && !r.contains(char::is_whitespace);
    if !ok {
        return Err(bad_request(format!(
            "{r:?}: attach session:<id>, request:<id>, thread:<account>:<thread>, chat:<workspace>:<channel>, decision:<id>, doc:<id> or a URL"
        )));
    }
    Ok(r.to_owned())
}

/// Creates a work item in `realm`.
async fn insert(st: &HeadState, realm: &str, fields: &WorkFields, labels: &[String], by: &str) -> anyhow::Result<String> {
    let id = uuid::Uuid::now_v7().to_string();
    let now = now_ms();
    let value = serde_json::to_value(fields)?;
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    sqlx::query(
        "INSERT INTO records (id, realm, collection, fields, labels, version, created_by, updated_by, created_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(realm)
    .bind(WORK)
    .bind(value.to_string())
    .bind(serde_json::to_string(labels)?)
    .bind(by)
    .bind(by)
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    history(&mut tx, &id, 1, "create", &value, by, now).await?;
    tx.commit().await?;
    if project_sessions(fields).next().is_some() {
        st.registry.config_changed();
    }
    st.registry.bump();
    Ok(id)
}

/// Only open work assigned to a project can supply project scope to its sessions.
fn project_sessions(f: &WorkFields) -> impl Iterator<Item = &str> {
    f.attached.iter().filter(|_| f.status == "open" && !f.project.is_empty()).filter_map(|a| a.reference.strip_prefix("session:"))
}

/// Changes a work item: reads it, applies `change`, and writes a new
/// version with its history, in one transaction. `change` returns false
/// for nothing to write.
async fn modify(
    st: &HeadState,
    id: &str,
    by: &str,
    labels: Option<Vec<String>>,
    change: impl FnOnce(&mut WorkFields) -> anyhow::Result<bool>,
) -> anyhow::Result<()> {
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let r = sqlx::query("SELECT * FROM records WHERE collection = ? AND id = ?").bind(WORK).bind(id).fetch_optional(&mut *tx).await?;
    let Some(r) = r.as_ref().map(stored) else { return Err(not_found(format!("no work item {id}"))) };
    let mut f = r.fields.clone();
    if !change(&mut f)? && labels.is_none() {
        return Ok(());
    }
    let membership_changed = if f.project == r.fields.project {
        project_sessions(&f).ne(project_sessions(&r.fields))
    } else {
        project_sessions(&f).next().is_some() || project_sessions(&r.fields).next().is_some()
    };
    let now = now_ms();
    let value = serde_json::to_value(&f)?;
    let labels = match labels {
        Some(l) => serde_json::to_string(&crate::sessions::check_labels(&l)?)?,
        None => serde_json::to_string(&r.labels)?,
    };
    sqlx::query("UPDATE records SET fields = ?, labels = ?, version = ?, updated_by = ?, updated_at = ? WHERE id = ?")
        .bind(value.to_string())
        .bind(labels)
        .bind(r.version + 1)
        .bind(by)
        .bind(now)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    history(&mut tx, id, r.version + 1, "update", &value, by, now).await?;
    tx.commit().await?;
    // Invalidate after the commit so a worker that pulls the new revision sees
    // the new membership. Descendants can inherit it, so use the global revision.
    if membership_changed {
        st.registry.config_changed();
    }
    st.registry.bump();
    Ok(())
}

/// Something attached moved: when, without a new version (it's not a
/// change you or an agent made).
async fn touch(st: &HeadState, id: &str, at: i64) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE records SET fields = json_set(fields, '$.moved_at', ?) WHERE collection = ? AND id = ? \
         AND coalesce(json_extract(fields, '$.moved_at'), 0) < ?",
    )
    .bind(at)
    .bind(WORK)
    .bind(id)
    .bind(at)
    .execute(&st.store.pool)
    .await?;
    Ok(())
}

fn attach_to(f: &mut WorkFields, r: &WorkRef, by: &str) -> anyhow::Result<bool> {
    let reference = check_ref(&r.reference)?;
    if f.attached.iter().any(|a| a.reference == reference) {
        if let Some(a) = f.attached.iter_mut().find(|a| a.reference == reference && a.title.is_empty() && !r.title.is_empty()) {
            a.title = r.title.trim().to_owned();
            return Ok(true);
        }
        return Ok(false);
    }
    if f.attached.len() >= MAX_ATTACHED {
        return Err(bad_request(format!("a work item holds at most {MAX_ATTACHED} things")));
    }
    let now = now_ms();
    f.attached.push(Attached {
        reference,
        title: r.title.trim().chars().take(300).collect(),
        by: by.to_owned(),
        at: now,
        ..Default::default()
    });
    f.moved_at = f.moved_at.max(now);
    Ok(true)
}

// --- What you do ----------------------------------------------------------

pub async fn create(st: &HeadState, caller: &Caller, w: &api::work::WorkNew, by: &str) -> anyhow::Result<WorkItem> {
    let realm = caller.realm_for_new(None)?;
    let mut f = WorkFields {
        title: check_title(&w.title)?,
        done_when: w.done_when.trim().to_owned(),
        status: "open".into(),
        moved_at: now_ms(),
        ..Default::default()
    };
    for r in &w.attach {
        attach_to(&mut f, r, by)?;
    }
    let labels = crate::sessions::check_labels(&w.labels)?;
    let id = insert(st, &realm, &f, &labels, by).await?;
    refresh(st, &id);
    guess_project(st, &id);
    get(st, &id, caller).await
}

/// New work made for a project (planning, an accepted proposal): no guess.
pub(crate) async fn create_in_project(
    st: &HeadState,
    caller: &Caller,
    w: &api::work::WorkNew,
    project: &str,
    phase: &str,
    by: &str,
) -> anyhow::Result<WorkItem> {
    let realm = caller.realm_for_new(None)?;
    let f = WorkFields {
        title: check_title(&w.title)?,
        done_when: w.done_when.trim().to_owned(),
        status: "open".into(),
        moved_at: now_ms(),
        ..Default::default()
    };
    let id = insert(st, &realm, &f, &crate::sessions::check_labels(&w.labels)?, by).await?;
    set_project(st, &id, &realm, project, phase, by).await?;
    refresh(st, &id);
    get(st, &id, caller).await
}

pub async fn get(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<WorkItem> {
    let r = visible(st, id, caller).await?;
    let mut items = view(st, vec![r]).await?;
    Ok(items.remove(0))
}

/// Open work (with snoozed), or closed work, the way it's listed: by state,
/// then what moved last.
pub async fn list(st: &HeadState, caller: &Caller, closed: bool) -> anyhow::Result<Vec<WorkItem>> {
    let mut items = view(st, rows(st, caller.listing_realm(), closed).await?).await?;
    let rank = |s: &str| api::work::STATES.iter().position(|x| *x == s).unwrap_or(99);
    items.sort_by(|a, b| rank(&a.state).cmp(&rank(&b.state)).then(moved(b).cmp(&moved(a))));
    Ok(items)
}

/// The open work something belongs to.
pub async fn of(st: &HeadState, reference: &str, caller: &Caller) -> anyhow::Result<Vec<WorkItem>> {
    let mut found = Vec::new();
    for id in holding(st, reference).await? {
        if let Some(r) = load(st, &id).await?.filter(|r| caller.sees(&r.realm)) {
            found.push(r);
        }
    }
    view(st, found).await
}

/// A work item's realm and fields.
pub(crate) async fn fields_of(st: &HeadState, id: &str) -> Option<(String, WorkFields)> {
    load(st, id).await.ok().flatten().map(|r| (r.realm, r.fields))
}

/// Records where a work item's work lives, or forgets it (`None`). With
/// `first`, only when it has none yet; returns whether it changed.
pub(crate) async fn set_place(st: &HeadState, id: &str, place: Option<api::starts::WorkPlace>, first: bool) -> anyhow::Result<bool> {
    let mut changed = false;
    modify(st, id, "carbon6", None, |f| {
        if (first && f.place.is_some()) || f.place == place {
            return Ok(false);
        }
        f.place = place;
        changed = true;
        Ok(true)
    })
    .await?;
    Ok(changed)
}

pub async fn patch(st: &HeadState, id: &str, p: &api::work::WorkPatch, caller: &Caller) -> anyhow::Result<WorkItem> {
    visible(st, id, caller).await?;
    if let Some(t) = p.start_with.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
        let realm = visible(st, id, caller).await?.realm;
        crate::starts::check_template(st, &realm, t).await?;
    }
    let mut ended = false;
    let title = p.title.as_deref().map(check_title).transpose()?;
    if let Some(s) = &p.status
        && !matches!(s.as_str(), "open" | "done" | "dropped")
    {
        return Err(bad_request("work is open, done or dropped"));
    }
    // Into or out of a project, and its phase there.
    if p.project.is_some() || p.phase.is_some() {
        let row = visible(st, id, caller).await?;
        let project = p.project.clone().unwrap_or(row.fields.project.clone());
        let phase = p.phase.clone().unwrap_or(row.fields.phase.clone());
        if !project.is_empty() {
            let pr = crate::projects::load(st, &project).await?.filter(|x| x.realm == row.realm);
            let pr = pr.ok_or_else(|| bad_request(format!("no project {project} in realm {}", row.realm)))?;
            if !phase.is_empty() && !pr.fields.phases.iter().any(|x| x.id == phase) {
                return Err(bad_request(format!("the project has no phase {phase}")));
            }
        }
        set_project(st, id, &row.realm, &project, &phase, &crate::agent_ops::by("you")).await?;
    }
    modify(st, id, &crate::agent_ops::by("you"), p.labels.clone(), |f| {
        if let Some(t) = title {
            f.title = t;
        }
        if let Some(d) = &p.done_when {
            f.done_when = d.trim().to_owned();
        }
        if let Some(s) = &p.status {
            if s != &f.status {
                f.closed_at = (s != "open").then(now_ms);
                if s == "open" {
                    f.moved_at = now_ms();
                }
                // Its place goes as its template says (docs/dev-starts.md §5).
                ended = s != "open" && f.place.is_some();
            }
            f.status = s.clone();
            f.offer = None;
        }
        if let Some(t) = &p.start_with {
            f.start_with = t.trim().to_owned();
        }
        if p.forget_place {
            f.place = None;
        }
        if let Some(until) = p.snooze_until {
            f.snoozed_until = (until > now_ms()).then_some(until);
        }
        if p.dismiss_offer {
            f.offer = None;
        }
        Ok(true)
    })
    .await?;
    if ended {
        crate::starts::work_ended(st, id).await;
    }
    // Work opening or closing moves its project.
    if p.status.is_some()
        && let Some(project) = project_of(st, id).await
    {
        crate::projects::refresh(st, &project);
    }
    get(st, id, caller).await
}

pub async fn attach(st: &HeadState, id: &str, r: &WorkRef, caller: &Caller, by: &str) -> anyhow::Result<WorkItem> {
    let row = visible(st, id, caller).await?;
    if let Some(session) = r.reference.strip_prefix("session:")
        && let Some(s) = st.store.session(session).await?
        && s.realm != row.realm
    {
        return Err(bad_request(format!("that session is in realm {}, the work in {}", s.realm, row.realm)));
    }
    modify(st, id, by, None, |f| attach_to(f, r, by)).await?;
    refresh(st, id);
    joined(st, std::slice::from_ref(r)).await;
    get(st, id, caller).await
}

pub async fn detach(st: &HeadState, id: &str, r: &WorkRef, caller: &Caller) -> anyhow::Result<WorkItem> {
    visible(st, id, caller).await?;
    modify(st, id, &crate::agent_ops::by("you"), None, |f| {
        let before = f.attached.len();
        f.attached.retain(|a| a.reference != r.reference.trim());
        Ok(f.attached.len() != before)
    })
    .await?;
    get(st, id, caller).await
}

/// You've seen how a session stood at `at` (you opened it, or sent it a
/// message): a turn end or failure before then no longer makes its work
/// need you.
pub async fn seen_session(st: &HeadState, session_id: &str, at: i64) -> anyhow::Result<()> {
    if st.store.mark_seen(session_id, at).await? {
        st.registry.bump();
        st.attention.changed();
    }
    Ok(())
}

/// Marks a piece of work seen: each of its sessions' last turn end or
/// failure. What else asks (a question, an open decision, a reply you owe,
/// "looks done", an answered comment) still does, until it's answered.
pub async fn seen(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<WorkItem> {
    let r = visible(st, id, caller).await?;
    let now = now_ms();
    let mut any = false;
    for a in &r.fields.attached {
        if let Some(s) = a.reference.strip_prefix("session:") {
            any |= st.store.mark_seen(s, now).await?;
        }
    }
    if any {
        st.registry.bump();
        st.attention.changed();
    }
    get(st, id, caller).await
}

/// `from` joins `id`: what's attached to it, and its done-when if `id` has
/// none; `from` is gone (its history stays).
pub async fn merge(st: &HeadState, id: &str, from: &str, caller: &Caller) -> anyhow::Result<WorkItem> {
    if id == from {
        return Err(bad_request("work is already itself"));
    }
    let into = visible(st, id, caller).await?;
    let other = visible(st, from, caller).await?;
    if into.realm != other.realm {
        return Err(bad_request("work merges only within a realm"));
    }
    modify(st, id, &crate::agent_ops::by("you"), None, |f| {
        check_todo_capacity(f, other.fields.todos.iter().filter(|t| t.done_at.is_none()).count(), other.fields.todos.len())?;
        let new: Vec<Attached> =
            other.fields.attached.iter().filter(|a| !f.attached.iter().any(|x| x.reference == a.reference)).cloned().collect();
        f.attached.extend(new);
        f.todos.extend(other.fields.todos.iter().cloned());
        if f.done_when.is_empty() {
            f.done_when = other.fields.done_when.clone();
        }
        f.moved_at = f.moved_at.max(other.fields.moved_at);
        Ok(true)
    })
    .await?;
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let removed = sqlx::query("DELETE FROM records WHERE collection = ? AND id = ? RETURNING *")
        .bind(WORK)
        .bind(from)
        .fetch_optional(&mut *tx)
        .await?;
    history(&mut tx, from, other.version + 1, "delete", &serde_json::to_value(&other.fields)?, &crate::agent_ops::by("you"), now_ms())
        .await?;
    tx.commit().await?;
    if removed.as_ref().is_some_and(|row| project_sessions(&stored(row).fields).next().is_some()) {
        st.registry.config_changed();
    }
    refresh(st, id);
    get(st, id, caller).await
}

// --- To-dos -------------------------------------------------------------------

fn new_todo(text: &str, prompt: &str, by: &str) -> anyhow::Result<Todo> {
    Ok(Todo {
        id: uuid::Uuid::now_v7().simple().to_string()[20..].to_owned(),
        text: check_todo_text(text)?,
        prompt: check_todo_prompt(prompt)?,
        by: by.to_owned(),
        at: now_ms(),
        ..Default::default()
    })
}

fn check_todo_text(t: &str) -> anyhow::Result<String> {
    let t = t.split_whitespace().collect::<Vec<_>>().join(" ");
    if t.is_empty() || t.chars().count() > MAX_TODO_TEXT {
        return Err(bad_request(format!("a to-do is a line of up to {MAX_TODO_TEXT} characters")));
    }
    Ok(t)
}

fn check_todo_prompt(p: &str) -> anyhow::Result<String> {
    let p = p.trim();
    if p.len() > MAX_TODO_PROMPT {
        return Err(bad_request(format!("a to-do's prompt is at most {MAX_TODO_PROMPT} bytes")));
    }
    Ok(p.to_owned())
}

/// Checks only increases, so legacy over-limit lists can still be edited or reduced.
/// For existing work, call inside modify's writer lock, before changing the checklist.
fn check_todo_capacity(f: &WorkFields, added_open: usize, added_total: usize) -> anyhow::Result<()> {
    if added_total > 0 && f.todos.len() + added_total > MAX_TOTAL_TODOS {
        return Err(bad_request(format!(
            "A work item can have at most {MAX_TOTAL_TODOS} to-dos in total, including ticked ones. \
             Remove old to-dos or choose another work item."
        )));
    }
    if added_open > 0 && f.todos.iter().filter(|t| t.done_at.is_none()).count() + added_open > MAX_OPEN_TODOS {
        return Err(bad_request(format!(
            "A work item can have at most {MAX_OPEN_TODOS} open to-dos. Tick off or remove open to-dos, or choose another work item."
        )));
    }
    Ok(())
}

/// Adds a to-do; one with the same text still open is that one.
fn add_todo_to(f: &mut WorkFields, t: Todo) -> anyhow::Result<bool> {
    if f.todos.iter().any(|x| x.done_at.is_none() && x.text.eq_ignore_ascii_case(&t.text)) {
        return Ok(false);
    }
    check_todo_capacity(f, usize::from(t.done_at.is_none()), 1)?;
    f.todos.push(t);
    f.moved_at = now_ms();
    Ok(true)
}

fn todo_mut<'a>(f: &'a mut WorkFields, todo: &str) -> anyhow::Result<&'a mut Todo> {
    f.todos.iter_mut().find(|t| t.id == todo).ok_or_else(|| not_found(format!("no to-do {todo} in this work")))
}

/// Ticks a to-do off (or not), saying who and why.
fn tick(t: &mut Todo, done: bool, by: &str, evidence: &str) -> bool {
    if t.done_at.is_some() == done {
        return false;
    }
    t.done_at = done.then(now_ms);
    t.done_by = if done { by.to_owned() } else { String::new() };
    t.evidence = if done { evidence.trim().chars().take(500).collect() } else { String::new() };
    true
}

/// A quote of a session's transcript, as kept: the words trimmed to a
/// readable length (docs/capture.md §5).
pub(crate) fn check_quote(q: Option<&Quote>) -> anyhow::Result<Option<Quote>> {
    let Some(q) = q else { return Ok(None) };
    if q.session.trim().is_empty() {
        return Err(bad_request("a quote names its session"));
    }
    let text: String = q.text.trim().chars().take(MAX_QUOTE).collect();
    Ok(Some(Quote { session: q.session.trim().to_owned(), seq: q.seq, text }))
}

/// The most of a quote kept with a to-do or follow-up.
const MAX_QUOTE: usize = 1_000;

pub async fn todo_add(st: &HeadState, id: &str, n: &TodoNew, caller: &Caller) -> anyhow::Result<WorkItem> {
    visible(st, id, caller).await?;
    let mut t = new_todo(&n.text, &n.prompt, &crate::agent_ops::by("you"))?;
    t.quote = check_quote(n.quote.as_ref())?;
    // An agent's to-do starts from its session's worker and folder.
    if let Some(s) = crate::agent_ops::actor().as_deref().and_then(|a| a.strip_prefix("session:")) {
        t.origin = s.to_owned();
    }
    modify(st, id, &crate::agent_ops::by("you"), None, |f| add_todo_to(f, t)).await?;
    get(st, id, caller).await
}

pub async fn todo_edit(st: &HeadState, id: &str, todo: &str, p: &TodoPatch, caller: &Caller) -> anyhow::Result<WorkItem> {
    visible(st, id, caller).await?;
    let text = p.text.as_deref().map(check_todo_text).transpose()?;
    let prompt = p.prompt.as_deref().map(check_todo_prompt).transpose()?;
    let mut ticked = false;
    modify(st, id, &crate::agent_ops::by("you"), None, |f| {
        if p.done == Some(false) && todo_mut(f, todo)?.done_at.is_some() {
            check_todo_capacity(f, 1, 0)?;
        }
        let t = todo_mut(f, todo)?;
        if let Some(text) = text {
            t.text = text;
        }
        if let Some(prompt) = prompt {
            t.prompt = prompt;
        }
        if let Some(done) = p.done {
            ticked = tick(t, done, &crate::agent_ops::by("you"), "");
        }
        f.moved_at = now_ms();
        Ok(true)
    })
    .await?;
    if ticked {
        refresh(st, id);
    }
    get(st, id, caller).await
}

pub async fn todo_remove(st: &HeadState, id: &str, todo: &str, caller: &Caller) -> anyhow::Result<WorkItem> {
    visible(st, id, caller).await?;
    modify(st, id, &crate::agent_ops::by("you"), None, |f| {
        todo_mut(f, todo)?;
        f.todos.retain(|t| t.id != todo);
        Ok(true)
    })
    .await?;
    get(st, id, caller).await
}

// --- State ------------------------------------------------------------------

fn moved(w: &WorkItem) -> i64 {
    w.live.iter().map(|l| l.at).max().unwrap_or(0).max(w.fields.moved_at)
}

/// Each item as it is now: what's attached, its state and why.
async fn view(st: &HeadState, rows: Vec<Stored>) -> anyhow::Result<Vec<WorkItem>> {
    view_at(st, rows, now_ms()).await
}

/// As they are at `now`.
async fn view_at(st: &HeadState, rows: Vec<Stored>, now: i64) -> anyhow::Result<Vec<WorkItem>> {
    let mut line_states = crate::lines::work_states(st, &rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>()).await?;
    // The memex's requests, per realm, in one call each.
    let mut requests: HashMap<(String, i64), Value> = HashMap::new();
    let mut wanted: HashMap<String, Vec<i64>> = HashMap::new();
    for r in &rows {
        for a in &r.fields.attached {
            if let Some(id) = a.reference.strip_prefix("request:").and_then(|i| i.parse::<i64>().ok()) {
                wanted.entry(r.realm.clone()).or_default().push(id);
            }
        }
    }
    for (realm, ids) in wanted {
        if !crate::memex::has_memex(&realm) {
            continue;
        }
        match crate::memex::call_in(st, &realm, "memex.requests.some", json!({"ids": ids})).await {
            Ok(Value::Array(found)) => {
                for q in found {
                    if let Some(id) = q["id"].as_i64() {
                        requests.insert((realm.clone(), id), q);
                    }
                }
            }
            Ok(_) => {}
            Err(e) => warn!(%realm, "reading requests for work: {e:#}"),
        }
    }
    let mut settings_of: HashMap<String, WorkSettings> = HashMap::new();
    let mut out = Vec::new();
    for r in rows {
        let mut live = Vec::new();
        for a in &r.fields.attached {
            live.push(live_of(st, &r.realm, a, &requests).await?);
        }
        if !settings_of.contains_key(&r.realm) {
            settings_of.insert(r.realm.clone(), settings(st, &r.realm).await);
        }
        let (state, why) = state_of(&r.fields, &live, now, &settings_of[&r.realm]);
        let project_title = match r.fields.project.as_str() {
            "" => String::new(),
            p => crate::projects::title_of(st, &r.realm, p).await.unwrap_or_default(),
        };
        out.push(WorkItem {
            line_state: line_states.remove(&r.id),
            project_title,
            id: r.id,
            realm: r.realm,
            version: r.version,
            fields: r.fields,
            state,
            why,
            live,
            labels: r.labels,
            created_at: r.created_at,
            updated_at: r.updated_at,
            made_by: crate::agent_ops::made_by(&r.created_by),
        });
    }
    Ok(out)
}

/// One carbon6 thing as it is now (a ref chip in a document): a session,
/// request, decision, document, work item or project of the realm, or a
/// URL as it is.
pub async fn describe(st: &HeadState, realm: &str, reference: &str) -> anyhow::Result<LiveAttached> {
    let mut requests = HashMap::new();
    if let Some(id) = reference.strip_prefix("request:").and_then(|i| i.parse::<i64>().ok())
        && crate::memex::has_memex(realm)
        && let Ok(Value::Array(found)) = crate::memex::call_in(st, realm, "memex.requests.some", json!({"ids": [id]})).await
    {
        for q in found {
            if let Some(id) = q["id"].as_i64() {
                requests.insert((realm.to_owned(), id), q);
            }
        }
    }
    if let Some(id) = reference.strip_prefix("work:") {
        let mut l =
            LiveAttached { reference: reference.to_owned(), title: reference.to_owned(), state: "gone".into(), ..Default::default() };
        if let Some(r) = load(st, id).await?.filter(|r| r.realm == realm) {
            let item = view(st, vec![r]).await?.remove(0);
            (l.title, l.state, l.at) = (item.fields.title, item.state, item.fields.moved_at);
        }
        return Ok(l);
    }
    if let Some(id) = reference.strip_prefix("project:") {
        let mut l =
            LiveAttached { reference: reference.to_owned(), title: reference.to_owned(), state: "gone".into(), ..Default::default() };
        if let Some(r) = crate::projects::load(st, id).await?.filter(|r| r.realm == realm) {
            let item = crate::projects::view(st, vec![r]).await?.remove(0);
            (l.title, l.state, l.at) = (item.fields.title, item.state, item.fields.moved_at);
        }
        return Ok(l);
    }
    let a = Attached { reference: reference.to_owned(), ..Default::default() };
    live_of(st, realm, &a, &requests).await
}

/// A session as work sees it (running, needs_you, failed, idle, archived
/// or gone).
pub async fn session_live(st: &HeadState, realm: &str, session: &str) -> anyhow::Result<LiveAttached> {
    let a = Attached { reference: format!("session:{session}"), ..Default::default() };
    live_of(st, realm, &a, &HashMap::new()).await
}

async fn live_of(st: &HeadState, realm: &str, a: &Attached, requests: &HashMap<(String, i64), Value>) -> anyhow::Result<LiveAttached> {
    let mut l = LiveAttached { reference: a.reference.clone(), title: a.title.clone(), state: a.status.clone(), ..Default::default() };
    if let Some(id) = a.reference.strip_prefix("session:") {
        match st.store.session(id).await? {
            Some(s) => {
                l.title = if s.title.trim().is_empty() { "Untitled session".into() } else { s.title.clone() };
                l.at = s.updated_at;
                let recovery = crate::sessions::recovery_status(st, id).await;
                l.state = if s.archived != 0 {
                    "archived".into()
                } else if s.awaiting > 0
                    || s.notice_waiting_at.is_some()
                    || crate::liveness::is_lost(st, id).await?
                    || recovery.as_ref().is_some_and(|s| !s.automatic)
                    || asks(st, id).await?
                {
                    "needs_you".into()
                } else if recovery.as_ref().is_some_and(|s| s.automatic)
                    || s.notices_proceeding
                    || matches!(s.status.as_str(), "running" | "starting")
                {
                    "running".into()
                } else if s.status == "failed" || s.end_reason == "error" {
                    "failed".into()
                } else {
                    "idle".into()
                };
                // Its turn ended (or it failed) before you last saw it.
                if matches!(l.state.as_str(), "idle" | "failed") {
                    let (ended, seen) = st.store.turn_seen(id).await?;
                    l.seen = ended <= seen;
                }
            }
            None => l.state = "gone".into(),
        }
    } else if let Some(id) = a.reference.strip_prefix("request:").and_then(|i| i.parse::<i64>().ok()) {
        match requests.get(&(realm.to_owned(), id)) {
            Some(q) => {
                let who = q["person_name"].as_str().filter(|n| !n.is_empty()).or(q["person"].as_str()).unwrap_or("");
                let title = q["title"].as_str().unwrap_or("");
                l.title = if who.is_empty() { title.to_owned() } else { format!("{who}: {title}") };
                l.state = q["status"].as_str().unwrap_or("").to_owned();
                l.at = q["updated_at"].as_i64().unwrap_or(0);
            }
            None if crate::memex::has_memex(realm) => l.state = "gone".into(),
            None => {}
        }
    } else if let Some(id) = a.reference.strip_prefix("decision:").and_then(|i| i.parse::<i64>().ok())
        && let Some(d) =
            sqlx::query("SELECT title, state, updated_at FROM decisions WHERE id = ?").bind(id).fetch_optional(&st.store.pool).await?
    {
        l.title = d.get("title");
        l.state = d.get("state");
        l.at = d.get("updated_at");
    }
    if let Some(id) = a.reference.strip_prefix("doc:") {
        match crate::docs::title_of(st, realm, id).await {
            Some((title, _, at)) => {
                // An agent answered a comment on it: your move.
                if crate::docs::archived_at(st, realm, id).await.is_some() {
                    l.state = "archived".into();
                } else if crate::docs::comments::answered(st, realm, id).await > 0 {
                    l.state = "needs_you".into();
                }
                l.title = title;
                l.at = at;
            }
            None => l.state = "gone".into(),
        }
    }
    if l.title.is_empty() {
        l.title = a.reference.clone();
    }
    Ok(l)
}

/// Whether something in a session waits on you: a question, a decision.
async fn asks(st: &HeadState, session_id: &str) -> anyhow::Result<bool> {
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM decisions WHERE state = 'open' AND kind != 'task' \
         AND (json_extract(context, '$.session') = ? OR EXISTS (SELECT 1 FROM json_each(decisions.sessions) WHERE value = ?))",
    )
    .bind(session_id)
    .bind(session_id)
    .fetch_one(&st.store.pool)
    .await?;
    Ok(n > 0)
}

/// Its state and why, first that holds: closed; snoozed; something asks
/// you (looks done, a question, a failure, a reply you owe); a session
/// runs; others are on it; nothing moved for a while (gone quiet); an
/// agent finished its turn (your move); else open. A failure or a turn end
/// you've seen since doesn't ask any more; the rest ask until answered.
fn state_of(f: &WorkFields, live: &[LiveAttached], now: i64, s: &WorkSettings) -> (String, String) {
    let r = |state: &str, why: String| (state.to_owned(), why);
    if f.status != "open" {
        return r(&f.status, String::new());
    }
    if let Some(until) = f.snoozed_until.filter(|u| *u > now) {
        return r("snoozed", format!("Snoozed until {}", when(until)));
    }
    if let Some(o) = &f.offer {
        return r("needs_you", format!("Looks done: {}", o.evidence));
    }
    let find = |states: &[&str]| live.iter().find(|l| states.contains(&l.state.as_str()));
    if let Some(l) = live.iter().find(|l| l.state == "needs_you") {
        return r("needs_you", format!("{} waits for your answer", l.title));
    }
    if let Some(l) = live.iter().find(|l| l.state == "failed" && !l.seen) {
        return r("needs_you", format!("{} failed", l.title));
    }
    if let Some(l) = live.iter().find(|l| l.reference.starts_with("request:") && l.state == "open") {
        return r("needs_you", format!("You owe a reply: {}", l.title));
    }
    if let Some(l) = live.iter().find(|l| l.reference.starts_with("decision:") && l.state == "open") {
        return r("needs_you", format!("Decide: {}", l.title));
    }
    if let Some(l) = live.iter().find(|l| l.reference.starts_with("session:") && l.state == "running") {
        return r("moving", format!("{} is running", l.title));
    }
    if let Some(l) = find(&["waiting", "running"]).filter(|l| !l.reference.starts_with("session:")) {
        return r("waiting", format!("Waiting on {}", l.title));
    }
    if let Some(l) = live.iter().find(|l| l.reference.starts_with("request:") && l.state == "snoozed") {
        return r("waiting", format!("{} is snoozed in the Brief", l.title));
    }
    let last = live.iter().map(|l| l.at).max().unwrap_or(0).max(f.moved_at);
    let quiet = i64::from(s.quiet_days.max(1)) * DAY;
    if now - last > quiet {
        let days = (now - last) / DAY;
        return r("quiet", format!("Nothing has moved for {days} days"));
    }
    let ended = |seen: bool| {
        live.iter().filter(move |l| l.reference.starts_with("session:") && l.state == "idle" && l.seen == seen).max_by_key(|l| l.at)
    };
    if let Some(l) = ended(false) {
        return r("needs_you", format!("{} finished its turn: your move", l.title));
    }
    let open: Vec<&Todo> = f.todos.iter().filter(|t| t.done_at.is_none()).collect();
    if let Some(next) = open.first() {
        let left = if open.len() == 1 { "1 to-do left".to_owned() } else { format!("{} of {} to-dos left", open.len(), f.todos.len()) };
        return r("open", format!("{left}: {}", next.text));
    }
    // Seen: still your move, but nothing new asks.
    if let Some(l) = live.iter().find(|l| l.state == "failed") {
        return r("open", format!("{} failed (seen)", l.title));
    }
    if let Some(l) = ended(true) {
        return r("open", format!("{} finished its turn (seen)", l.title));
    }
    r("open", if f.attached.is_empty() { "Nothing started yet".into() } else { String::new() })
}

// --- Events -----------------------------------------------------------------

/// Something attached moved (a session's turn ended, a request changed, a
/// decision opened or was answered): its work's note is brought up to date.
pub async fn moved_ref(st: &HeadState, reference: &str) {
    moved_ref_in(st, reference, None).await;
}

async fn moved_ref_in(st: &HeadState, reference: &str, realm: Option<&str>) {
    let ids = match holding_in(st, reference, realm).await {
        Ok(ids) => ids,
        Err(e) => {
            warn!(%reference, "finding its work: {e:#}");
            return;
        }
    };
    let now = now_ms();
    for id in ids {
        if let Err(e) = touch(st, &id, now).await {
            warn!(work = %id, "noting that it moved: {e:#}");
        }
        refresh(st, &id);
    }
    if !reference.is_empty() {
        st.registry.bump();
    }
}

/// A session's turn ended or it asks for something (from the triggers'
/// hook). A subagent's or side chat's moves its parent's work.
pub async fn on_session(st: &HeadState, session_id: &str) {
    let target = match st.store.session(session_id).await {
        Ok(Some(s)) => s.root_id.clone().or(s.parent_id.clone()).unwrap_or(s.id),
        _ => return,
    };
    moved_ref(st, &format!("session:{target}")).await;
    crate::projects::quick_session_moved(st, &target).await;
}

pub async fn on_decision(st: &HeadState, d: &api::Decision) {
    moved_ref(st, &format!("decision:{}", d.id)).await;
    if let Some(s) = d.context["session"].as_str() {
        on_session(st, s).await;
    }
}

/// The memex's events: a request opened, changed or got a new message.
pub async fn on_memex_event(st: &HeadState, realm: &str, kind: &str, data: &Value) {
    if kind.starts_with("request.") {
        // The Brief's count of people waiting on you may have changed.
        st.attention.changed();
        let mut ids: Vec<i64> = data["request_ids"].as_array().into_iter().flatten().filter_map(Value::as_i64).collect();
        ids.extend(data["request_id"].as_i64());
        ids.sort_unstable();
        ids.dedup();
        for id in ids {
            // Request ids (including merge redirects) are local to a realm.
            moved_ref_in(st, &format!("request:{id}"), Some(realm)).await;
        }
    }
}

/// A session you started (through the API, not a template, trigger or
/// subagent): attached to the work you chose (`work`: an item's id, "new"
/// or "none"), else to the work that already holds what it was started
/// from (`refs`), else, when asked (`work`: "guess", the new-session
/// form's default), to an agent's guess. Without "guess" no model is
/// called: API and CLI sessions cost what they did. Started on one of an
/// item's to-dos (`todo`), the to-do names it.
pub async fn on_new_session(st: &HeadState, s: &api::Session, work: Option<&str>, refs: &[WorkRef], prompt: &str, todos: &[String]) {
    let session = WorkRef { reference: format!("session:{}", s.id), title: s.title.clone() };
    let mut all = vec![session];
    for r in refs {
        if check_ref(&r.reference).is_ok() {
            all.push(r.clone());
        }
    }
    let asked = work.map(str::trim).unwrap_or("");
    let result = match asked {
        "none" => Ok(()),
        // A quick session in a project (docs/projects.md §3.1).
        p if p.starts_with("project:") => {
            crate::projects::add_session(st, &p["project:".len()..], &s.id, &crate::agent_ops::by("you")).await
        }
        "new" => {
            let title = first_line(if s.title.trim().is_empty() { prompt } else { &s.title });
            new_with(st, &s.realm, &title, "", &all, &crate::agent_ops::by("you")).await.map(|_| ())
        }
        "" | "guess" => {
            let mut held = None;
            for r in refs {
                if let Ok(ids) = holding(st, &r.reference).await
                    && let Some(id) = ids.into_iter().next()
                {
                    held = Some(id);
                    break;
                }
            }
            match held {
                Some(id) => add_all(st, &id, &all, &crate::agent_ops::by("you")).await,
                None if asked == "guess" && settings(st, &s.realm).await.guess => {
                    if let Some(arc) = st.arc() {
                        let (s, prompt) = (s.clone(), prompt.to_owned());
                        tokio::spawn(async move {
                            if let Err(e) = guess(&arc, &s, &all, &prompt).await {
                                warn!(session = %s.id, "guessing its work: {e:#}");
                            }
                        });
                    }
                    Ok(())
                }
                None => Ok(()),
            }
        }
        id => match load(st, id).await {
            Ok(Some(r)) if r.realm == s.realm => match add_all(st, id, &all, &crate::agent_ops::by("you")).await {
                Ok(()) if todos.iter().any(|t| !t.trim().is_empty()) => {
                    modify(st, id, &crate::agent_ops::by("you"), None, |f| {
                        for t in todos.iter().map(|t| t.trim()).filter(|t| !t.is_empty()) {
                            todo_mut(f, t)?.session = s.id.clone();
                        }
                        Ok(true)
                    })
                    .await
                }
                Ok(()) => Ok(()),
                Err(e) => Err(e),
            },
            _ => Err(bad_request(format!("no work item {id} in realm {}", s.realm))),
        },
    };
    if let Err(e) = result {
        warn!(session = %s.id, "attaching it to work: {e:#}");
    }
}

/// A task card kept as a to-do (docs/task-cards.md §4.1): added to the
/// work its session belongs to (`into_session_work`), else to new work
/// named after it (or with the explicitly confirmed `new_title`). An explicit
/// target must be open and in the card's realm
/// (the answer endpoint already checks the caller can see that realm).
/// Returns the work item's id.
pub async fn keep_todo(
    st: &HeadState,
    d: &api::Decision,
    into_session_work: bool,
    destination: Option<&str>,
    new_title: Option<&str>,
) -> anyhow::Result<String> {
    let origin = d.context["session"].as_str().unwrap_or("").to_owned();
    let mut target = match destination {
        Some(id) => {
            load(st, id).await?.filter(|w| w.realm == d.realm).ok_or_else(|| not_found("no such work item in this realm"))?;
            Some(id.to_owned())
        }
        None => None,
    };
    if target.is_none() && into_session_work && !origin.is_empty() {
        let root = match st.store.session(&origin).await? {
            Some(s) => s.root_id.clone().or(s.parent_id.clone()).unwrap_or(s.id),
            None => origin.clone(),
        };
        for id in holding(st, &format!("session:{root}")).await? {
            if load(st, &id).await?.is_some_and(|r| r.realm == d.realm) {
                target = Some(id);
                break;
            }
        }
    }
    let mut todo = new_todo(&d.title, d.context["prompt"].as_str().unwrap_or(""), &crate::agent_ops::by("you"))?;
    todo.from = format!("decision:{}", d.id);
    todo.origin = origin;
    let id = match target {
        Some(id) => {
            modify(st, &id, &crate::agent_ops::by("you"), None, |f| {
                // Recheck under the writer lock: it may have been closed
                // since the chooser loaded (or this target was resolved).
                if f.status != "open" {
                    return Err(bad_request("choose an open work item"));
                }
                add_todo_to(f, todo)
            })
            .await?;
            id
        }
        None => {
            let mut f = WorkFields { title: check_title(new_title.unwrap_or(&d.title))?, status: "open".into(), ..Default::default() };
            add_todo_to(&mut f, todo)?;
            insert(st, &d.realm, &f, &[], &crate::agent_ops::by("you")).await?
        }
    };
    Ok(id)
}

/// The open work a session belongs to (its root's, for a subagent or side
/// chat), in its realm.
pub async fn of_session(st: &HeadState, session: &str) -> anyhow::Result<Option<(String, crate::store::SessionRow)>> {
    let Some(s) = st.store.session(session).await? else { return Ok(None) };
    let root = s.root_id.clone().or(s.parent_id.clone()).unwrap_or(s.id.clone());
    for id in holding(st, &format!("session:{root}")).await? {
        if load(st, &id).await?.is_some_and(|r| r.realm == s.realm) {
            return Ok(Some((id, s)));
        }
    }
    Ok(Some((String::new(), s)))
}

/// A to-do you note while a session runs (`/todo`, or from its transcript;
/// docs/capture.md §3): on the session's work, else on new work named
/// after the session, which then holds it. Returns the work.
pub async fn session_todo(
    st: &HeadState,
    session: &str,
    text: &str,
    prompt: &str,
    quote: Option<&Quote>,
    by: &str,
) -> anyhow::Result<(String, String)> {
    let (work, s) = of_session(st, session).await?.ok_or_else(|| not_found("no such session"))?;
    let root = s.root_id.clone().or(s.parent_id.clone()).unwrap_or(s.id.clone());
    let mut todo = new_todo(text, prompt, by)?;
    todo.origin = root.clone();
    todo.quote = check_quote(quote)?;
    let id = if work.is_empty() {
        let title = match st.store.session(&root).await? {
            Some(r) if !r.title.trim().is_empty() => first_line(&r.title),
            _ => first_line(text),
        };
        let mut f = WorkFields { title: check_title(&title)?, status: "open".into(), ..Default::default() };
        add_todo_to(&mut f, todo)?;
        let refs = [WorkRef { reference: format!("session:{root}"), title: title.clone() }];
        let id = insert(st, &s.realm, &f, &[], by).await?;
        add_all(st, &id, &refs, by).await?;
        id
    } else {
        modify(st, &work, by, None, |f| add_todo_to(f, todo)).await?;
        work
    };
    let title = load(st, &id).await?.map(|r| r.fields.title).unwrap_or_default();
    Ok((id, title))
}

/// The open task cards raised by the sessions a work item holds (their
/// subagents' and side chats' too), to start with its to-dos
/// (docs/batch-starts.md §2).
pub async fn cards(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<Vec<api::Decision>> {
    let w = visible(st, id, caller).await?;
    let held: HashSet<String> = w.fields.attached.iter().filter_map(|a| a.reference.strip_prefix("session:")).map(str::to_owned).collect();
    if held.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, ref FROM decisions WHERE kind = 'task' AND ref LIKE 'task:%' AND state IN ('open', 'snoozed') AND realm = ? \
         ORDER BY id",
    )
    .bind(&w.realm)
    .fetch_all(&st.store.pool)
    .await?;
    let mut out = Vec::new();
    for (did, reference) in rows {
        let session = reference.split(':').nth(1).unwrap_or("");
        let root = match st.store.session(session).await? {
            Some(s) => s.root_id.clone().or(s.parent_id.clone()).unwrap_or(s.id),
            None => continue,
        };
        if (held.contains(session) || held.contains(&root))
            && let Some(d) = crate::decisions::get(st, did).await?
        {
            out.push(d);
        }
    }
    Ok(out)
}

/// Task cards of this work's sessions kept as its to-dos (each answered as
/// Save for later to this work), for a batch start. Returns their to-dos.
pub async fn from_cards(st: &HeadState, id: &str, ids: &[i64], caller: &Caller) -> anyhow::Result<Vec<String>> {
    let offered: HashSet<i64> = cards(st, id, caller).await?.iter().map(|d| d.id).collect();
    if ids.is_empty() || ids.len() > crate::decisions::MAX_BATCH {
        return Err(bad_request(format!("choose 1 to {} task cards", crate::decisions::MAX_BATCH)));
    }
    if let Some(d) = ids.iter().find(|d| !offered.contains(d)) {
        return Err(bad_request(format!("task card #{d} is not an open card of this work's sessions")));
    }
    let mut out = Vec::new();
    for &d in ids {
        let a = api::DecisionAnswer { option: Some(format!("{}{id}", crate::decisions::TASK_TO_WORK_PREFIX)), ..Default::default() };
        crate::decisions::answer(st, d, &a, "carbon6").await?;
        let from = format!("decision:{d}");
        let todo = load(st, id)
            .await?
            .and_then(|r| r.fields.todos.into_iter().find(|t| t.from == from && t.done_at.is_none()))
            .ok_or_else(|| anyhow::anyhow!("task card #{d} was kept, but its to-do is not on this work"))?;
        out.push(todo.id);
    }
    Ok(out)
}

/// A time as you read it, in the head's time zone.
fn when(ms: i64) -> String {
    use chrono::TimeZone;
    chrono::Local.timestamp_millis_opt(ms).single().map(|t| t.format("%a %-d %b %H:%M").to_string()).unwrap_or_default()
}

fn first_line(text: &str) -> String {
    let line = text.lines().map(str::trim).find(|l| !l.is_empty()).unwrap_or("New work");
    let mut t: String = line.chars().take(80).collect();
    if line.chars().count() > 80 {
        t.push('…');
    }
    t
}

async fn new_with(st: &HeadState, realm: &str, title: &str, done_when: &str, refs: &[WorkRef], by: &str) -> anyhow::Result<String> {
    let mut f = WorkFields {
        title: check_title(title)?,
        done_when: done_when.trim().to_owned(),
        status: "open".into(),
        moved_at: now_ms(),
        ..Default::default()
    };
    for r in refs {
        attach_to(&mut f, r, by)?;
    }
    let id = insert(st, realm, &f, &[], by).await?;
    refresh(st, &id);
    joined(st, refs).await;
    guess_project(st, &id);
    Ok(id)
}

async fn add_all(st: &HeadState, id: &str, refs: &[WorkRef], by: &str) -> anyhow::Result<()> {
    modify(st, id, by, None, |f| {
        let mut changed = false;
        for r in refs {
            changed |= attach_to(f, r, by)?;
        }
        Ok(changed)
    })
    .await?;
    refresh(st, id);
    joined(st, refs).await;
    Ok(())
}

// --- Agents' steps ----------------------------------------------------------

/// The connection and model for work in a realm: a routing rule for
/// `task:work` (the realm's, then root's), else `fallback` (a session's).
async fn model_for(st: &HeadState, realm: &str, fallback: Option<(String, String)>) -> anyhow::Result<Option<(String, String)>> {
    model_for_route(st, realm, ROUTE_LABEL, fallback).await
}

/// The connection and model a routing rule for `label` picks (the realm's,
/// then root's), else `fallback`.
pub(crate) async fn model_for_route(
    st: &HeadState,
    realm: &str,
    label: &str,
    fallback: Option<(String, String)>,
) -> anyhow::Result<Option<(String, String)>> {
    let route_label = label;
    let connections = st.store.effective_connections().await?;
    let labels = vec![route_label.to_owned()];
    // The realm's rules, then root's (setting_for merges them). A rule
    // whose connection the realm may not use is passed over.
    let routes: Vec<api::Route> =
        serde_json::from_str(&st.store.setting_for(crate::sessions::ROUTES, realm).await?.unwrap_or_default()).unwrap_or_default();
    let usable = |c: &crate::store::ConnectionRow| realm == crate::realms::ROOT || crate::realms::available(&c.realms, realm);
    for route in routes.iter().filter(|x| x.enabled && x.applies_to.iter().any(|l| l == route_label)) {
        // The new suggestion fallback has suggestions' any-task semantics;
        // leave the existing work/project selectors unchanged.
        let selectors: Vec<String> = route
            .applies_to
            .iter()
            .filter(|l| route_label != crate::suggestions::ROUTE_LABEL || !l.trim().starts_with("task:"))
            .cloned()
            .collect();
        if !api::labels::applies(&selectors, &labels) {
            continue;
        }
        let want = route.connection.trim();
        let connection = if want.is_empty() {
            fallback.as_ref().map(|f| f.0.clone())
        } else {
            connections.iter().find(|c| (c.id == want || c.name == want) && usable(c)).map(|c| c.id.clone())
        };
        if let Some(c) = connection {
            // One the head can't ask itself: the next rule, or the fallback.
            if let Some(why) = crate::pools::cannot_answer(st, &c).await {
                warn!(rule = %route.name, "{label}: passing over a rule: {why}");
                continue;
            }
            let model = route.model.trim();
            let model = if model.is_empty() { fallback.as_ref().map(|f| f.1.clone()).unwrap_or_default() } else { model.to_owned() };
            return Ok(Some((c, model)));
        }
    }
    let Some((c, m)) = fallback.filter(|(c, _)| !c.is_empty()) else { return Ok(None) };
    if let Some(why) = crate::pools::cannot_answer(st, &c).await {
        warn!("{label}: skipped: {why}; add a routing rule for {label} with another connection");
        return Ok(None);
    }
    Ok(Some((c, m)))
}

/// Notes retain their existing rules and session choice before trying the
/// small model configured for suggestions. Claude Code remains askable
/// wherever the head has `claude`.
pub(crate) async fn model_for_note(
    st: &HeadState,
    realm: &str,
    label: &str,
    fallback: Option<(String, String)>,
) -> anyhow::Result<(String, String)> {
    if label != ROUTE_LABEL
        && let Some(model) = model_for_route(st, realm, label, None).await?
    {
        return Ok(model);
    }
    if let Some(model) = model_for_route(st, realm, ROUTE_LABEL, fallback.clone()).await? {
        return Ok(model);
    }
    if let Some(model) = model_for_route(st, realm, crate::suggestions::ROUTE_LABEL, None).await? {
        return Ok(model);
    }
    let why = match fallback {
        Some((connection, _)) => crate::pools::cannot_answer(st, &connection).await,
        None => None,
    }
    .unwrap_or_else(|| "no attached session supplies a model the head can ask".into());
    let rules = if label == ROUTE_LABEL { "task:work or task:suggest" } else { "task:projects, task:work or task:suggest" };
    anyhow::bail!(
        "no note was written: {why}; no askable {rules} rule; \
         add a task:suggest rule with an API connection in Settings → Model routing, or install claude on the head"
    )
}

/// Asks the model, for JSON. Its tokens count in the realm's usage, as
/// `work:<about>`.
async fn ask(st: &HeadState, realm: &str, model: (String, String), what: &str, about: &str, prompt: String) -> anyhow::Result<Value> {
    ask_as(st, realm, model, "work", what, about, prompt).await
}

/// Asks the model for JSON; its tokens count in the realm's usage as
/// `<area>:<what>`.
pub(crate) async fn ask_as(
    st: &HeadState,
    realm: &str,
    (connection, model): (String, String),
    area: &str,
    what: &str,
    about: &str,
    prompt: String,
) -> anyhow::Result<Value> {
    let origin = c6_llm::activity::Origin {
        what: what.into(),
        about: about.chars().take(80).collect(),
        connection: connection.clone(),
        realm: realm.to_owned(),
        via: String::new(),
    };
    let client = crate::pools::client(st, &connection, realm, origin).await?;
    let req = ModelRequest {
        model: model.clone(),
        system: String::new(),
        messages: vec![Message { role: Role::User, blocks: vec![Block::Text(prompt)] }],
        tools: Vec::new(),
        // Room for a thinking model's reasoning (more for a project's
        // note, which reads all of its work).
        max_output_tokens: Some(if area == "projects" { 8192 } else { 2048 }),
        cache_key: None,
        effort: Some("low".into()),
        web_search: false,
        json: true,
    };
    let mut stream = client.stream(&req).await?;
    let mut acc = Accumulator::default();
    while let Some(ev) = stream.next().await {
        acc.push(&ev?);
    }
    let usage = acc.usage;
    let connection = acc.account.take().map(|a| a.resolved_connection_id).filter(|id| !id.is_empty()).unwrap_or(connection);
    let msg = acc.finish(true);
    sqlx::query(
        "INSERT OR REPLACE INTO usage (session_id, seq, ts, connection_id, model, input, output, cache_read, cache_write, realm) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(format!("{area}:{what}"))
    .bind(-now_ms())
    .bind(now_ms())
    .bind(&connection)
    .bind(&model)
    .bind(usage.input_tokens as i64)
    .bind(usage.output_tokens as i64)
    .bind(usage.cache_read_tokens as i64)
    .bind(usage.cache_write_tokens as i64)
    .bind(realm)
    .execute(&st.store.pool)
    .await?;
    let text: String = msg.blocks.iter().filter_map(Block::text).collect();
    json_of(&text).ok_or_else(|| anyhow::anyhow!("{model} gave no JSON: {}", text.chars().take(200).collect::<String>()))
}

/// The JSON object in a model's answer (fenced, or with words around it).
fn json_of(text: &str) -> Option<Value> {
    let (start, end) = (text.find('{')?, text.rfind('}')?);
    (start < end).then(|| serde_json::from_str(&text[start..=end]).ok()).flatten()
}

/// Which work a new session belongs to, by `work.attach`.
async fn guess(st: &HeadState, s: &api::Session, refs: &[WorkRef], prompt: &str) -> anyhow::Result<()> {
    let Some(model) = model_for(st, &s.realm, Some((s.connection_id.clone(), s.model.clone()))).await? else { return Ok(()) };
    let open = rows(st, Some(&s.realm), false).await?;
    let lines: Vec<String> = open
        .iter()
        .take(60)
        .map(|r| {
            let next = r.fields.note.as_ref().map(|n| n.next.as_str()).filter(|n| !n.is_empty()).unwrap_or(&r.fields.done_when);
            format!("{}: {} — {}", r.id, r.fields.title, next)
        })
        .collect();
    let mut about = format!("Title: {}\nFolder: {}\n", s.title, s.cwd);
    if refs.len() > 1 {
        about.push_str(&format!("Started from: {}\n", refs[1..].iter().map(|r| r.title.as_str()).collect::<Vec<_>>().join("; ")));
    }
    about.push_str(&format!("First message: {}", prompt.chars().take(4000).collect::<String>()));
    let template = crate::prompts::get(st, "work.attach", &s.realm).await;
    let open_text = if lines.is_empty() { "(none yet)".to_owned() } else { lines.join("\n") };
    let projects = crate::projects::rows(st, Some(&s.realm), false).await?;
    let projects: Vec<_> = projects.into_iter().filter(|p| p.fields.status == "active").collect();
    let project_lines: Vec<String> =
        projects.iter().take(40).map(|p| format!("{}: {} — {}", p.id, p.fields.title, p.fields.purpose)).collect();
    let projects_text = if project_lines.is_empty() { "(none)".to_owned() } else { project_lines.join("\n") };
    let ask_text = api::prompts::fill(&template, &[("session", &about), ("open", &open_text), ("projects", &projects_text)]);
    let v = ask(st, &s.realm, model, "work: which work", &s.title, ask_text).await?;
    // A quick task in a project: the project, no work item.
    if let Some(p) = v["project"].as_str()
        && projects.iter().any(|r| r.id == p)
    {
        return crate::projects::add_session(st, p, &s.id, "guess").await;
    }
    if let Some(id) = v["work"].as_str()
        && open.iter().any(|r| r.id == id)
    {
        return add_all(st, id, refs, "guess").await;
    }
    if let Some(title) = v["new"].as_str().filter(|t| !t.trim().is_empty()) {
        new_with(st, &s.realm, title, v["done_when"].as_str().unwrap_or(""), refs, "guess").await?;
    }
    Ok(())
}

/// Guesses a new work item's project (docs/projects.md §5), in the
/// background, by `project.attach`: only when the realm has active
/// projects and lets agents pick, and only if nobody has put it in one by
/// the time the answer comes.
pub fn guess_project(st: &HeadState, id: &str) {
    let Some(arc) = st.arc() else { return };
    let id = id.to_owned();
    GUESSING.lock().unwrap().insert(id.clone());
    tokio::spawn(async move {
        if let Err(e) = project_guess(&arc, &id).await {
            warn!(work = %id, "guessing its project: {e:#}");
        }
        GUESSING.lock().unwrap().remove(&id);
    });
}

static GUESSING: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

/// Whether a project guess is under way (for tests).
pub async fn guessing(st: &HeadState) -> bool {
    let ids: Vec<String> = GUESSING.lock().unwrap().iter().cloned().collect();
    any_here(st, ids).await
}

/// Whether any of these work items is this head's (the sets above are the
/// process's, and tests run several heads side by side).
async fn any_here(st: &HeadState, ids: Vec<String>) -> bool {
    for id in ids {
        if load(st, &id).await.ok().flatten().is_some() {
            return true;
        }
    }
    false
}

async fn project_guess(st: &HeadState, id: &str) -> anyhow::Result<()> {
    let Some(r) = load(st, id).await? else { return Ok(()) };
    if !r.fields.project.is_empty() || !settings(st, &r.realm).await.guess {
        return Ok(());
    }
    let projects = crate::projects::active_in(st, &r.realm).await?;
    if projects.is_empty() {
        return Ok(());
    }
    let fallback = latest_model(st, id).await;
    let model = match model_for_route(st, &r.realm, crate::projects::ROUTE_LABEL, None).await? {
        Some(m) => m,
        None => match model_for_route(st, &r.realm, ROUTE_LABEL, fallback).await? {
            Some(m) => m,
            None => return Ok(()),
        },
    };
    let mut work =
        format!("{}\nDone when: {}", r.fields.title, if r.fields.done_when.is_empty() { "(not said)" } else { &r.fields.done_when });
    let from: Vec<&str> =
        r.fields.attached.iter().map(|a| if a.title.is_empty() { a.reference.as_str() } else { a.title.as_str() }).collect();
    if !from.is_empty() {
        work.push_str(&format!("\nMade from: {}", from.join("; ")));
    }
    let lines: Vec<String> = projects
        .iter()
        .map(|p| {
            let phase = p.fields.phases.iter().find(|x| x.state == "current").map(|x| x.title.as_str()).unwrap_or("no phases");
            format!("{}: {}: {}; {phase}", p.id, p.fields.title, p.fields.purpose.replace('\n', " "))
        })
        .collect();
    let template = crate::prompts::get(st, "project.attach", &r.realm).await;
    let text = api::prompts::fill(&template, &[("work", &work), ("projects", &lines.join("\n"))]);
    let v = ask_as(st, &r.realm, model, "projects", "project guess", &r.fields.title, text).await?;
    let Some(pid) = v["project"].as_str().filter(|p| projects.iter().any(|x| x.id == *p)) else { return Ok(()) };
    // Someone put it somewhere meanwhile: theirs stands.
    if load(st, id).await?.is_some_and(|r| r.fields.project.is_empty()) {
        set_project(st, id, &r.realm, pid, "", "agent:project.attach").await?;
    }
    Ok(())
}

/// Items whose note is being written, and those to write again after.
static WRITING: LazyLock<Mutex<(HashSet<String>, HashSet<String>)>> = LazyLock::new(Default::default);

/// Brings an item's note up to date, in the background; one at a time per
/// item (a change while it's written writes it again after).
pub fn refresh(st: &HeadState, id: &str) {
    {
        let mut w = WRITING.lock().unwrap();
        if w.0.contains(id) {
            w.1.insert(id.to_owned());
            return;
        }
        w.0.insert(id.to_owned());
    }
    let Some(arc) = st.arc() else { return };
    let id = id.to_owned();
    tokio::spawn(async move {
        loop {
            if let Err(e) = note(&arc, &id).await
                && !e.is::<crate::claude_auth::Paused>()
            {
                warn!(work = %id, "writing its note: {e:#}");
            }
            let mut w = WRITING.lock().unwrap();
            if !w.1.remove(&id) {
                w.0.remove(&id);
                return;
            }
        }
    });
}

/// Whether one of this head's work items has its note being written (for tests).
pub async fn writing(st: &HeadState) -> bool {
    let ids: Vec<String> = WRITING.lock().unwrap().0.iter().cloned().collect();
    any_here(st, ids).await
}

/// Writes "where was I", and an offer if it looks done, by `work.summary`.
async fn note(st: &HeadState, id: &str) -> anyhow::Result<()> {
    let Some(r) = load(st, id).await? else { return Ok(()) };
    if r.fields.status != "open" || r.fields.attached.is_empty() || !settings(st, &r.realm).await.notes {
        return Ok(());
    }
    // The model: the rule's, else that of the session that moved last
    // whose connection the head can ask itself.
    let mut sessions: Vec<crate::store::SessionRow> = Vec::new();
    for a in &r.fields.attached {
        if let Some(sid) = a.reference.strip_prefix("session:")
            && let Some(s) = st.store.session(sid).await?
        {
            sessions.push(s);
        }
    }
    sessions.sort_by_key(|s| std::cmp::Reverse(s.updated_at));
    let mut fallback = None;
    for s in &sessions {
        match crate::pools::cannot_answer(st, &s.connection_id).await {
            Some(why) => info!(work = %id, session = %s.id, "its note passes over this session's model: {why}"),
            None => {
                fallback = Some((s.connection_id.clone(), s.model.clone()));
                break;
            }
        }
    }
    let fallback = fallback.or_else(|| sessions.first().map(|s| (s.connection_id.clone(), s.model.clone())));
    let model = model_for_note(st, &r.realm, ROUTE_LABEL, fallback).await?;
    crate::claude_auth::ensure_ready(st, &model.0).await?;
    let item = view(st, vec![r]).await?.remove(0);
    let attached = described(st, &item).await?;
    let previous = match &item.fields.note {
        Some(n) => format!("Done: {}\nLeft: {}\nNext: {}", n.done, n.left, n.next),
        None => "(none yet)".into(),
    };
    let template = crate::prompts::get(st, "work.summary", &item.realm).await;
    let prompt = api::prompts::fill(
        &template,
        &[("title", &item.fields.title), ("done_when", &item.fields.done_when), ("note", &previous), ("attached", &attached)],
    );
    let v = ask(st, &item.realm, model, "work: where was I", &item.fields.title, prompt).await?;
    let s = |k: &str| v[k].as_str().unwrap_or("").trim().chars().take(1000).collect::<String>();
    let note = WorkNote { done: s("done"), left: s("left"), next: s("next"), at: now_ms() };
    let offer = (v["finished"] == true && !s("evidence").is_empty()).then(|| WorkOffer { evidence: s("evidence"), at: now_ms() });
    let by = "agent:work.summary";
    modify(st, id, by, None, |f| {
        if f.status != "open" {
            return Ok(false);
        }
        f.note = Some(note);
        // An offer you dismissed isn't made again for the same evidence,
        // and none is made while a to-do is left.
        if let Some(o) = offer
            && f.offer.as_ref().is_none_or(|x| x.evidence != o.evidence)
            && f.todos.iter().all(|t| t.done_at.is_some())
        {
            f.offer = Some(o);
        }
        Ok(true)
    })
    .await
}

/// What's attached, for the note: each thing as it is now, and for
/// sessions their last exchanges.
async fn described(st: &HeadState, item: &WorkItem) -> anyhow::Result<String> {
    let mut out = String::new();
    let mut sessions: Vec<&LiveAttached> = item.live.iter().filter(|l| l.reference.starts_with("session:")).collect();
    sessions.sort_by_key(|l| -l.at);
    for l in &item.live {
        let when = if l.at > 0 { format!(", {}", when(l.at)) } else { String::new() };
        out.push_str(&format!("- {} ({}{when}): {}\n", l.reference, if l.state.is_empty() { "linked" } else { &l.state }, l.title));
        if let Some(a) = item.fields.attached.iter().find(|a| a.reference == l.reference && !a.detail.is_empty()) {
            out.push_str(&format!("  {}\n", a.detail));
        }
    }
    if !item.fields.todos.is_empty() {
        out.push_str(&format!("\nTo-dos ([x] done, [ ] left):\n{}\n", checklist(&item.fields.todos)));
    }
    // The newest sessions' last exchanges, while there's room.
    for l in sessions.iter().take(4) {
        let Some(id) = l.reference.strip_prefix("session:") else { continue };
        let Some(s) = st.store.session(id).await? else { continue };
        let ex = crate::suggestions::exchanges(st, id, s.last_seq as u64).await.unwrap_or_default();
        if ex.trim().is_empty() || out.len() + ex.len() > MAX_INPUT_CHARS {
            continue;
        }
        out.push_str(&format!("\nLately in {} ({}):\n{}\n", l.title, l.reference, ex.trim()));
    }
    Ok(out)
}

/// The first message of a session that picks the work up again, by
/// `work.pickup`.
pub async fn pickup(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<String> {
    let w = get(st, id, caller).await?;
    let note = match &w.fields.note {
        Some(n) => format!("Done: {}\nLeft: {}\nNext: {}", n.done, n.left, n.next),
        None => "(no note yet)".into(),
    };
    let attached: Vec<String> = w
        .live
        .iter()
        .map(|l| format!("- {} ({}{})", l.title, l.reference, if l.state.is_empty() { String::new() } else { format!(", {}", l.state) }))
        .collect();
    let mut attached = if attached.is_empty() { "(nothing yet)".to_owned() } else { attached.join("\n") };
    if !w.fields.todos.is_empty() {
        attached.push_str(&format!("\n\nTo-dos:\n{}", checklist(&w.fields.todos)));
    }
    let done_when = if w.fields.done_when.is_empty() { "(not said)" } else { &w.fields.done_when };
    let template = crate::prompts::get(st, "work.pickup", &w.realm).await;
    Ok(api::prompts::fill(&template, &[("title", &w.fields.title), ("done_when", done_when), ("note", &note), ("attached", &attached)]))
}

/// The to-dos as a checklist, for agents to read.
fn checklist(todos: &[Todo]) -> String {
    todos
        .iter()
        .map(|t| {
            let mark = if t.done_at.is_some() { "x" } else { " " };
            let session = if t.session.is_empty() { String::new() } else { format!(" (started in session:{})", t.session) };
            format!("- [{mark}] {}{session} [{}]", t.text, t.id)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A to-do's text, if `work` holds it.
pub async fn todo_text(st: &HeadState, work: &str, todo: &str) -> Option<String> {
    load(st, work).await.ok().flatten()?.fields.todos.into_iter().find(|t| t.id == todo).map(|t| t.text)
}

/// A session's first message for a to-do (by `work.todo`), and the
/// session to start from: the one that raised it, else the work's latest.
pub async fn todo_start(st: &HeadState, id: &str, todo: &str, caller: &Caller) -> anyhow::Result<TodoStart> {
    let w = get(st, id, caller).await?;
    let t = w.fields.todos.iter().find(|t| t.id == todo).ok_or_else(|| not_found(format!("no to-do {todo} in this work")))?;
    let note = match &w.fields.note {
        Some(n) => format!("Done: {}\nLeft: {}\nNext: {}", n.done, n.left, n.next),
        None => "(no note yet)".into(),
    };
    let done_when = if w.fields.done_when.is_empty() { "(not said)" } else { &w.fields.done_when };
    let template = crate::prompts::get(st, "work.todo", &w.realm).await;
    let text = api::prompts::fill(
        &template,
        &[("todo", &todo_ask(t)), ("id", &t.id), ("title", &w.fields.title), ("done_when", done_when), ("note", &note)],
    );
    let seed = start_seed(st, &w, &t.origin).await?;
    Ok(TodoStart { text, seed })
}

/// What a to-do asks a session: its prompt (else its text), with what
/// prompted it, when it was quoted from a transcript.
fn todo_ask(t: &Todo) -> String {
    let what = if t.prompt.trim().is_empty() { &t.text } else { &t.prompt };
    match &t.quote {
        Some(q) if !q.text.is_empty() => format!("{}\n\nWhat prompted it, from session:{}:\n{}", what.trim(), q.session, quoted(&q.text)),
        _ => what.trim().to_owned(),
    }
}

/// Text as a Markdown quote.
pub(crate) fn quoted(text: &str) -> String {
    text.lines().map(|l| format!("> {l}")).collect::<Vec<_>>().join("\n")
}

/// Several to-dos started together (docs/batch-starts.md §3): the first
/// message (by `work.todos`) and the session to start from.
pub async fn todos_start(st: &HeadState, id: &str, todos: &[String], caller: &Caller) -> anyhow::Result<TodoStart> {
    let w = get(st, id, caller).await?;
    let mut seen = HashSet::new();
    if todos.len() < 2 || todos.len() > crate::decisions::MAX_BATCH || !todos.iter().all(|t| seen.insert(t)) {
        return Err(bad_request(format!("choose 2 to {} different to-dos", crate::decisions::MAX_BATCH)));
    }
    let mut chosen = Vec::new();
    for id in todos {
        let t = w.fields.todos.iter().find(|t| &t.id == id).ok_or_else(|| not_found(format!("no to-do {id} in this work")))?;
        if t.done_at.is_some() {
            return Err(bad_request(format!("{:?} is already done", t.text)));
        }
        chosen.push(t);
    }
    let list = chosen
        .iter()
        .enumerate()
        .map(|(i, t)| {
            // What it asks beyond its line: its prompt, or what prompted it.
            let ask = todo_ask(t);
            let more = ask.strip_prefix(t.text.trim()).unwrap_or(&ask).trim().to_owned();
            let more = if more.is_empty() { String::new() } else { format!("\n{more}") };
            format!("{}. {} (to-do id {}){more}", i + 1, t.text, t.id)
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    let note = match &w.fields.note {
        Some(n) => format!("Done: {}\nLeft: {}\nNext: {}", n.done, n.left, n.next),
        None => "(no note yet)".into(),
    };
    let done_when = if w.fields.done_when.is_empty() { "(not said)" } else { &w.fields.done_when };
    let template = crate::prompts::get(st, "work.todos", &w.realm).await;
    let text = api::prompts::fill(&template, &[("todos", &list), ("title", &w.fields.title), ("done_when", done_when), ("note", &note)]);
    let seed = start_seed(st, &w, &chosen[0].origin).await?;
    Ok(TodoStart { text, seed })
}

/// The session a to-do's session starts from: the one that raised it,
/// else the work's latest.
async fn start_seed(st: &HeadState, w: &WorkItem, origin: &str) -> anyhow::Result<Option<String>> {
    let latest = w.live.iter().filter(|l| l.reference.starts_with("session:") && l.state != "gone").max_by_key(|l| l.at);
    let mut seed = None;
    for s in [origin, latest.and_then(|l| l.reference.strip_prefix("session:")).unwrap_or("")] {
        if !s.is_empty() && st.store.session(s).await?.is_some() {
            seed = Some(s.to_owned());
            break;
        }
    }
    Ok(seed)
}

/// Groups what's open into work, by `work.propose`: top-level sessions of
/// the last two weeks and open requests that belong to no work yet.
pub async fn propose(st: &HeadState, caller: &Caller) -> anyhow::Result<Vec<WorkProposal>> {
    let realm = caller.realm_for_new(None)?;
    let since = now_ms() - 14 * DAY;
    let sessions = sqlx::query(concat!(
        "SELECT id, title, connection_id, model FROM sessions WHERE realm = ? AND ",
        crate::store::user_session_sql!(),
        " AND archived = 0 AND instance = '' AND observed = 0 AND updated_at > ? ORDER BY updated_at DESC LIMIT 150",
    ))
    .bind(&realm)
    .bind(since)
    .fetch_all(&st.store.pool)
    .await?;
    let held: HashSet<String> =
        rows(st, Some(&realm), false).await?.iter().flat_map(|r| r.fields.attached.iter().map(|a| a.reference.clone())).collect();
    let mut things = Vec::new();
    let mut titles: HashMap<String, String> = HashMap::new();
    let mut fallback = None;
    for s in &sessions {
        let id: String = s.get("id");
        let r = format!("session:{id}");
        if held.contains(&r) {
            continue;
        }
        if fallback.is_none() {
            fallback = Some((s.get::<String, _>("connection_id"), s.get::<String, _>("model")));
        }
        let title: String = s.get("title");
        let first = st
            .store
            .effective_events(&id)
            .await
            .unwrap_or_default()
            .into_iter()
            .find_map(|e| match e.kind {
                Some(c6_proto::session_event::Kind::User(u)) => Some(u.text),
                _ => None,
            })
            .unwrap_or_default();
        things.push(format!("{r} — session \"{title}\": {}", first.chars().take(300).collect::<String>().replace('\n', " ")));
        titles.insert(r, title);
    }
    if crate::memex::has_memex(&realm)
        && let Ok(Value::Array(open)) =
            crate::memex::call_in(st, &realm, "memex.requests.list", json!({"status": "open", "limit": 100})).await
    {
        for q in open {
            let r = format!("request:{}", q["id"].as_i64().unwrap_or(0));
            if held.contains(&r) {
                continue;
            }
            let title = format!("{}: {}", q["person_name"].as_str().unwrap_or(""), q["title"].as_str().unwrap_or(""));
            things.push(format!("{r} — request from {title}"));
            titles.insert(r, title);
        }
    }
    if things.is_empty() {
        return Ok(Vec::new());
    }
    let Some(model) = model_for(st, &realm, fallback).await? else {
        return Err(bad_request("no model to ask: start a session first, or add a routing rule for task:work"));
    };
    let template = crate::prompts::get(st, "work.propose", &realm).await;
    let prompt = api::prompts::fill(&template, &[("things", &things.join("\n"))]);
    // You asked: what the model said goes back to you, not "internal error".
    let v = ask(st, &realm, model, "work: what's open", "what's open", prompt)
        .await
        .map_err(|e| bad_request(format!("the model couldn't group what's open: {e:#}")))?;
    let mut used = HashSet::new();
    let mut out = Vec::new();
    for w in v["work"].as_array().into_iter().flatten() {
        let title = w["title"].as_str().unwrap_or("").trim();
        let attach: Vec<WorkRef> = w["refs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|r| titles.contains_key(*r) && used.insert(r.to_string()))
            .map(|r| WorkRef { reference: r.to_owned(), title: titles[r].clone() })
            .collect();
        if !title.is_empty() && !attach.is_empty() {
            out.push(WorkProposal {
                title: title.chars().take(MAX_TITLE).collect(),
                done_when: w["done_when"].as_str().unwrap_or("").to_owned(),
                attach,
            });
        }
    }
    Ok(out)
}

// --- Nudges -----------------------------------------------------------------

/// Tells you about work that went quiet, or has needed you for a while,
/// once per state it reaches (where its realm's setting allows).
pub async fn sweep(st: &HeadState, now: i64) -> anyhow::Result<usize> {
    let items = view_at(st, rows(st, None, false).await?, now).await?;
    let mut told = 0;
    let mut settings_of: HashMap<String, WorkSettings> = HashMap::new();
    for w in items {
        if !settings_of.contains_key(&w.realm) {
            settings_of.insert(w.realm.clone(), settings(st, &w.realm).await);
        }
        let s = &settings_of[&w.realm];
        let since = moved(&w);
        let due = match w.state.as_str() {
            "quiet" => true,
            "needs_you" => now - since > i64::from(s.needs_hours.max(1)) * 3600 * 1000,
            _ => false,
        };
        // Once per state, until it moves again.
        let already = w.fields.told.as_ref().is_some_and(|t| t.state == w.state && t.at >= since);
        if !s.nudge || !due || already {
            continue;
        }
        let title = match w.state.as_str() {
            "quiet" => format!("Gone quiet: {}", w.fields.title),
            _ => format!("Still needs you: {}", w.fields.title),
        };
        let next = w.fields.note.as_ref().map(|n| n.next.clone()).filter(|n| !n.is_empty());
        st.notifier.send(crate::notify::Note {
            event: "work",
            title,
            message: match next {
                Some(n) => format!("{}. Next: {n}", w.why),
                None => w.why.clone(),
            },
            priority: "normal",
            labels: w.labels.clone(),
            path: Some(format!("/r/{}/work/{}", w.realm, w.id)),
            ..Default::default()
        });
        let state = w.state.clone();
        sqlx::query("UPDATE records SET fields = json_set(fields, '$.told', json(?)) WHERE collection = ? AND id = ?")
            .bind(serde_json::to_string(&Told { state, at: now })?)
            .bind(WORK)
            .bind(&w.id)
            .execute(&st.store.pool)
            .await?;
        told += 1;
    }
    Ok(told)
}

pub fn spawn_sweeper(st: std::sync::Arc<HeadState>) {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = st.shutdown.cancelled() => return,
                _ = tokio::time::sleep(std::time::Duration::from_secs(300)) => {}
            }
            if let Err(e) = sweep(&st, now_ms()).await {
                warn!("nudging about work: {e:#}");
            }
            if let Err(e) = crate::projects::sweep(&st).await {
                warn!("nudging about projects: {e:#}");
            }
        }
    });
}

// --- Sessions' tool -----------------------------------------------------------

/// The `work` tool: what the session's work is, attaching what it made
/// (a pull request, a CI run, a document) with how it stands.
pub async fn for_session(st: &HeadState, session_id: &str, p: &Value) -> anyhow::Result<Value> {
    // New work, or another work item: by your rule for agents (docs/agent-actions.md).
    if p["action"] == "create" || p["work"].as_str().is_some_and(|w| !w.trim().is_empty()) {
        return crate::agent_ops::work_tool(st, session_id, p).await;
    }
    let ids = holding(st, &format!("session:{session_id}")).await?;
    // Changing or removing a to-do goes by the same rule as on any work
    // item: the session's work is its own, so it's free there.
    if matches!(p["action"].as_str(), Some("todo_edit" | "todo_remove")) {
        let todo = p["id"].as_str().unwrap_or("").trim();
        let mut holder = None;
        for id in &ids {
            if load(st, id).await?.is_some_and(|r| r.fields.todos.iter().any(|t| t.id == todo)) {
                holder = Some(id.clone());
                break;
            }
        }
        let holder = holder
            .ok_or_else(|| not_found(format!("no to-do {todo:?} in this session's work; for another work item, give work: its id")))?;
        let mut p = p.clone();
        p["work"] = json!(holder);
        return crate::agent_ops::work_tool(st, session_id, &p).await;
    }
    if ids.is_empty() {
        return Ok(json!({"work": [], "note": "This session belongs to no work item; the user can add it to one in its header."}));
    }
    let by = format!("session:{session_id}");
    match p["action"].as_str().unwrap_or("get") {
        "get" => {}
        // What it made, for the project (docs/projects.md §8): it outlives the work.
        "attach" if p["to"] == "project" => {
            let reference = p["ref"].as_str().unwrap_or_default().trim().to_owned();
            let mut done = false;
            for id in &ids {
                let Some(project) = project_of(st, id).await else { continue };
                let Some(row) = crate::projects::load(st, &project).await? else { continue };
                if let Some(doc) = reference.strip_prefix("doc:") {
                    let role = p["role"].as_str().unwrap_or("").to_owned();
                    crate::projects::add_doc_in(st, &row, &c6_api::projects::ProjectDocIn { doc: doc.to_owned(), role }, &by).await?;
                } else {
                    let l = c6_api::projects::ProjectLinkIn {
                        reference: reference.clone(),
                        title: p["title"].as_str().unwrap_or("").to_owned(),
                    };
                    crate::projects::add_link_in(st, &row, &l, &by).await?;
                }
                done = true;
                break;
            }
            if !done {
                return Err(bad_request("this session's work is in no project: attach it to the work instead"));
            }
        }
        "attach" => {
            let reference = check_ref(p["ref"].as_str().unwrap_or_default())?;
            let status = p["status"].as_str().unwrap_or("").trim().to_owned();
            if !status.is_empty() && !matches!(status.as_str(), "running" | "waiting" | "done" | "failed") {
                return Err(bad_request("status is running, waiting, done or failed"));
            }
            let title: String = p["title"].as_str().unwrap_or("").trim().chars().take(300).collect();
            let detail: String = p["detail"].as_str().unwrap_or("").trim().chars().take(500).collect();
            for id in &ids {
                modify(st, id, &by, None, |f| {
                    let r = WorkRef { reference: reference.clone(), title: title.clone() };
                    attach_to(f, &r, &by)?;
                    if let Some(a) = f.attached.iter_mut().find(|a| a.reference == reference) {
                        if !title.is_empty() {
                            a.title = title.clone();
                        }
                        a.status = status.clone();
                        a.detail = detail.clone();
                    }
                    f.moved_at = now_ms();
                    Ok(true)
                })
                .await?;
                refresh(st, id);
            }
        }
        // A piece of work for its project, for you to accept (planning a phase).
        "propose" => {
            let title = p["title"].as_str().unwrap_or("").trim();
            if title.is_empty() {
                return Err(bad_request("propose takes the work's title, and done_when"));
            }
            let mut made = None;
            for id in &ids {
                if project_of(st, id).await.is_some() {
                    made = Some(crate::projects::propose(st, id, title, p["done_when"].as_str().unwrap_or(""), &by).await?);
                    break;
                }
            }
            let made = made.ok_or_else(|| bad_request("propose is for work that is in a project; this session's isn't"))?;
            return Ok(json!({"did": "proposed", "proposal": made, "note": "The user accepts or dismisses it on the project's page."}));
        }
        "todo" => {
            let mut t = new_todo(p["text"].as_str().unwrap_or(""), p["prompt"].as_str().unwrap_or(""), &by)?;
            t.origin = session_id.to_owned();
            // One piece of work holds it: the one updated last.
            modify(st, &ids[0], &by, None, |f| add_todo_to(f, t)).await?;
        }
        "todo_done" => {
            let todo = p["id"].as_str().unwrap_or("").trim().to_owned();
            let evidence = p["evidence"].as_str().unwrap_or("").trim().to_owned();
            if todo.is_empty() || evidence.is_empty() {
                return Err(bad_request("todo_done takes the to-do's id and the evidence that it's done"));
            }
            let mut found = None;
            for id in &ids {
                if load(st, id).await?.is_some_and(|r| r.fields.todos.iter().any(|t| t.id == todo)) {
                    found = Some(id.clone());
                    break;
                }
            }
            let id = found.ok_or_else(|| not_found(format!("no to-do {todo} in this session's work")))?;
            modify(st, &id, &by, None, |f| {
                let ticked = tick(todo_mut(f, &todo)?, true, &by, &evidence);
                if ticked {
                    f.moved_at = now_ms();
                }
                Ok(ticked)
            })
            .await?;
            refresh(st, &id);
        }
        other => {
            return Err(bad_request(format!(
                "work's actions are get, attach, todo, todo_done, todo_edit, todo_remove, propose, create and edit, not {other:?}"
            )));
        }
    }
    let mut out = Vec::new();
    for id in ids {
        if let Some(r) = load(st, &id).await? {
            let f = r.fields;
            let project = match f.project.as_str() {
                "" => Value::Null,
                pid => match crate::projects::load(st, pid).await? {
                    Some(p) => {
                        let mut docs = Vec::new();
                        for d in &p.fields.documents {
                            if let Some((title, kind, _)) = crate::docs::title_of(st, &p.realm, &d.doc).await {
                                docs.push(json!({"ref": format!("doc:{}", d.doc), "title": title, "kind": kind, "role": d.role}));
                            }
                        }
                        json!({"id": p.id, "title": p.fields.title, "purpose": p.fields.purpose,
                               "where_we_are": p.fields.note.map(|n| n.text), "documents": docs})
                    }
                    None => Value::Null,
                },
            };
            out.push(json!({
                "id": r.id, "title": f.title, "done_when": f.done_when, "note": f.note, "project": project,
                "attached": f.attached.iter().map(|a| json!({"ref": a.reference, "title": a.title, "status": a.status})).collect::<Vec<_>>(),
                "todos": f.todos.iter().map(|t| json!({"id": t.id, "text": t.text, "done": t.done_at.is_some(), "session": t.session}))
                    .collect::<Vec<_>>(),
            }));
        }
    }
    Ok(json!({"work": out}))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// No worker is needed: these are one-off calls made by the head.
    pub(crate) async fn routing_fixture() -> (tempfile::TempDir, crate::Head, c6_testkit::MockLlm, String) {
        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            claude_bin: Some(dir.path().join("no-claude-here")),
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            auth: false,
            ..Default::default()
        })
        .await
        .unwrap();
        let mock = c6_testkit::MockLlm::start().await;
        for (id, kind) in [("cc", "claude_code"), ("api", "openai_compat")] {
            sqlx::query("INSERT INTO connections (id, name, kind, base_url, created_at) VALUES (?, ?, ?, ?, 0)")
                .bind(id)
                .bind(id)
                .bind(kind)
                .bind(mock.base_url())
                .execute(&head.state.store.pool)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, labels) \
             VALUES ('session', '', 'Fix the pager', '', 'cc', 'opus', 'idle', 1, 1, ?, '[\"repo:notes\"]')",
        )
        .bind(crate::realms::HOME)
        .execute(&head.state.store.pool)
        .await
        .unwrap();
        let fields = WorkFields {
            title: "Fix the pager".into(),
            status: "open".into(),
            attached: vec![Attached { reference: "session:session".into(), ..Default::default() }],
            ..Default::default()
        };
        let id = insert(&head.state, crate::realms::HOME, &fields, &[], "you").await.unwrap();
        (dir, head, mock, id)
    }

    #[tokio::test]
    async fn project_membership_invalidates_inherited_scoped_specs() {
        async fn check(st: &HeadState, previous_rev: u64, expected: Option<&str>) -> u64 {
            let rev = st.registry.config_rev();
            assert!(rev > previous_rev, "the cached spec must become stale");
            let child = st.store.session("child").await.unwrap().unwrap();
            let command = crate::sessions::refresh_spec(st, &child).await.unwrap().unwrap();
            let Some(c6_proto::session_command::Kind::RefreshSpec(spec)) = command.kind else { panic!("expected spec refresh") };
            let skills: Vec<Value> = serde_json::from_str(&spec.skills_json).unwrap();
            assert_eq!(skills.iter().map(|s| s["name"].as_str().unwrap()).collect::<Vec<_>>(), expected.into_iter().collect::<Vec<_>>());
            rev
        }

        let (_dir, head, _mock, work) = routing_fixture().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        let caller = Caller::in_realm(realm);
        let settings = WorkSettings { notes: false, ..Default::default() };
        st.store.set_setting(SETTING, &serde_json::to_string(&settings).unwrap()).await.unwrap();
        let mut projects = Vec::new();
        for title in ["First project", "Second project"] {
            let n = api::projects::ProjectNew { title: title.into(), ..Default::default() };
            projects.push(crate::projects::create(st, &caller, &n, "you").await.unwrap().id);
        }
        let [first, second] = projects.as_slice() else { unreachable!() };
        let skills = json!([
            {"name":"first", "body":"First skill.", "applies_to":[format!("project:{first}")]},
            {"name":"second", "body":"Second skill.", "applies_to":[format!("project:{second}")]}
        ]);
        st.store.set_setting(crate::sessions::SKILLS, &skills.to_string()).await.unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, parent_id) \
             SELECT 'child', worker_id, 'Child', cwd, connection_id, model, status, 1, 1, realm, id FROM sessions WHERE id = 'session'",
        )
        .execute(&st.store.pool)
        .await
        .unwrap();

        let rev = st.registry.config_rev();
        crate::projects::add_session(st, first, "session", "you").await.unwrap();
        let rev = check(st, rev, Some("first")).await;
        crate::projects::add_session(st, first, "session", "you").await.unwrap();
        assert_eq!(st.registry.config_rev(), rev, "duplicate quick membership is a no-op");
        crate::projects::add_session(st, second, "session", "you").await.unwrap();
        let rev = check(st, rev, Some("second")).await;

        // The fixture's existing work attachment takes over from quick membership.
        set_project(st, &work, realm, first, "", "you").await.unwrap();
        let rev = check(st, rev, Some("second")).await;
        let session = WorkRef { reference: "session:session".into(), ..Default::default() };
        attach(st, &work, &session, &caller, "you").await.unwrap();
        let rev = check(st, rev, Some("first")).await;
        set_project(st, &work, realm, second, "", "you").await.unwrap();
        let rev = check(st, rev, Some("second")).await;
        patch(st, &work, &api::work::WorkPatch { status: Some("done".into()), ..Default::default() }, &caller).await.unwrap();
        let rev = check(st, rev, None).await;
        patch(st, &work, &api::work::WorkPatch { status: Some("open".into()), ..Default::default() }, &caller).await.unwrap();
        let rev = check(st, rev, Some("second")).await;
        detach(st, &work, &session, &caller).await.unwrap();
        let rev = check(st, rev, None).await;
        attach(st, &work, &session, &caller, "you").await.unwrap();
        let rev = check(st, rev, Some("second")).await;

        let outside = insert(st, realm, &WorkFields { title: "Outside".into(), status: "open".into(), ..Default::default() }, &[], "you")
            .await
            .unwrap();
        merge(st, &outside, &work, &caller).await.unwrap();
        let rev = check(st, rev, None).await;
        crate::projects::add_session(st, second, "session", "you").await.unwrap();
        let rev = check(st, rev, Some("second")).await;
        crate::projects::merge(st, first, &api::projects::ProjectMerge { from: second.clone() }, &caller).await.unwrap();
        check(st, rev, None).await;
        head.shutdown().await.unwrap();
    }

    pub(crate) async fn note_routes(st: &HeadState, routes: &[(&str, &str)]) {
        let routes: Vec<Value> = routes
            .iter()
            .map(|(label, model)| json!({"name": model, "applies_to": [label], "connection": "api", "model": model, "enabled": true}))
            .collect();
        st.store.set_setting(crate::sessions::ROUTES, &serde_json::to_string(&routes).unwrap()).await.unwrap();
    }

    #[tokio::test]
    async fn note_evidence_excludes_withdrawn_exchanges() {
        let (_dir, head, _mock, id) = routing_fixture().await;
        let st = &head.state;
        let events = crate::store::tests::rewind_history();
        crate::store::tests::insert_events(&st.store, "session", &events).await;
        sqlx::query("UPDATE sessions SET last_seq = ? WHERE id = 'session'")
            .bind(events.last().unwrap().seq as i64)
            .execute(&st.store.pool)
            .await
            .unwrap();
        let item = get(st, &id, &Caller::root()).await.unwrap();
        let evidence = described(st, &item).await.unwrap();
        assert!(evidence.contains("KEEP original user question"), "{evidence}");
        assert!(evidence.contains("KEEP_REPLACEMENT_ANSWER"), "{evidence}");
        assert!(!evidence.contains("PRIVATE"), "{evidence}");
        assert!(!evidence.contains("DROP"), "{evidence}");
        assert_eq!(st.store.events_after("session", 0, i64::MAX).await.unwrap(), events);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn proposals_read_the_first_effective_message_after_the_raw_prefix() {
        use c6_proto::{SessionEvent, session_event::Kind};
        let (_dir, head, mock, _id) = routing_fixture().await;
        let st = &head.state;
        let mut events = crate::store::tests::rewind_history();
        events.extend([
            SessionEvent { seq: 20, kind: Some(Kind::Notice(Default::default())), ..Default::default() },
            SessionEvent {
                seq: 21,
                kind: Some(Kind::Rewound(c6_proto::Rewound { to_seq: 2, ..Default::default() })),
                ..Default::default()
            },
            SessionEvent {
                seq: 22,
                kind: Some(Kind::User(c6_proto::UserMessage { text: "CURRENT_FIRST_MESSAGE".into(), ..Default::default() })),
                ..Default::default()
            },
        ]);
        crate::store::tests::insert_events(&st.store, "session", &events).await;
        // Root keeps no memex requests; only the session contributes here.
        sqlx::query("UPDATE sessions SET realm = ?, updated_at = ? WHERE id = 'session'")
            .bind(crate::realms::ROOT)
            .bind(now_ms())
            .execute(&st.store.pool)
            .await
            .unwrap();
        note_routes(st, &[(ROUTE_LABEL, "small")]).await;
        mock.push(c6_testkit::Reply::Text(json!({"work": []}).to_string()));
        assert!(propose(st, &Caller::in_realm(crate::realms::ROOT)).await.unwrap().is_empty());
        let request = mock.requests().last().unwrap()["messages"].to_string();
        assert!(request.contains("CURRENT_FIRST_MESSAGE"), "{request}");
        assert!(!request.contains("KEEP original"), "{request}");
        assert!(!request.contains("PRIVATE"), "{request}");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn note_suggest_fallback_accepts_shared_task_rules_and_skips_unaskable_choices() {
        let (_dir, head, mock, _id) = routing_fixture().await;
        let st = &head.state;
        let routes = json!([
            {"name": "no claude", "applies_to": ["task:suggest", "task:name"], "connection": "cc", "model": "opus", "enabled": true},
            {"name": "other context", "applies_to": ["task:suggest", "repo:elsewhere"], "connection": "api", "model": "wrong", "enabled": true},
            {"name": "shared", "applies_to": ["task:suggest", "task:name"], "connection": "api", "model": "small", "enabled": true}
        ]);
        st.store.set_setting(crate::sessions::ROUTES, &routes.to_string()).await.unwrap();
        let model = model_for_note(st, crate::realms::HOME, ROUTE_LABEL, Some(("cc".into(), "opus".into()))).await.unwrap();
        assert_eq!(model, ("api".into(), "small".into()));
        assert!(mock.requests().is_empty());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn work_note_uses_suggest_only_after_upstream_choices_and_explains_no_model() {
        let (_dir, head, mock, id) = routing_fixture().await;
        let st = &head.state;
        assert!(st.claude_bin().is_none());
        let suggest = (crate::suggestions::ROUTE_LABEL, "suggest");
        note_routes(st, &[suggest]).await;
        mock.push(c6_testkit::Reply::Text(json!({"done": "Read logs", "left": "fix", "next": "suggest", "finished": false}).to_string()));
        note(st, &id).await.unwrap();
        assert_eq!(mock.requests().last().unwrap()["model"], "suggest");
        assert_eq!(load(st, &id).await.unwrap().unwrap().fields.note.unwrap().next, "suggest");

        note_routes(st, &[]).await;
        let before = mock.requests().len();
        let error = note(st, &id).await.unwrap_err().to_string();
        assert!(error.contains("no note was written"), "{error}");
        assert!(error.contains("Claude Code (`claude`) is not on the head machine's PATH"), "{error}");
        assert!(error.contains("task:suggest rule with an API connection in Settings → Model routing"), "{error}");
        assert_eq!(mock.requests().len(), before);
        assert_eq!(load(st, &id).await.unwrap().unwrap().fields.note.unwrap().next, "suggest");

        // Even with a suggest rule, the older askable session still wins.
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm) \
             VALUES ('older', '', 'API session', '', 'api', 'session', 'idle', 0, 0, ?)",
        )
        .bind(crate::realms::HOME)
        .execute(&st.store.pool)
        .await
        .unwrap();
        modify(st, &id, "test", None, |f| {
            f.attached.push(Attached { reference: "session:older".into(), ..Default::default() });
            Ok(true)
        })
        .await
        .unwrap();
        for (routes, expected) in [(vec![suggest], "session"), (vec![suggest, (ROUTE_LABEL, "work")], "work")] {
            note_routes(st, &routes).await;
            mock.push(c6_testkit::Reply::Text(json!({"next": expected, "finished": false}).to_string()));
            note(st, &id).await.unwrap();
            assert_eq!(mock.requests().last().unwrap()["model"], expected);
            assert_eq!(load(st, &id).await.unwrap().unwrap().fields.note.unwrap().next, expected);
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn task_card_new_work_name_is_structured_validated_and_optional() {
        let (_dir, head, _mock, original) = routing_fixture().await;
        let st = &head.state;
        let card_title = "Review \"quoted\" cards: \\ <config> & 日本語";
        let card = crate::decisions::task_card(
            st,
            "session",
            "task_propose",
            &json!({"title": card_title, "prompt": "Review the config safely."}),
        )
        .await
        .unwrap();
        let id = card["id"].as_i64().unwrap();
        let url = format!("http://127.0.0.1:{}/api/v1/decisions/{id}/answer", head.ui_addrs[0].port());
        let http = reqwest::Client::new();
        let initial = rows(st, Some(crate::realms::HOME), false).await.unwrap().len();
        for value in [json!(null), json!(false), json!({"title": "bad"}), json!("  "), json!("x".repeat(MAX_TITLE + 1))] {
            let response =
                http.post(&url).json(&json!({"option": "Add as new work", "values": {"work_title": value}})).send().await.unwrap();
            assert!(response.status().is_client_error(), "{}", response.text().await.unwrap());
            assert_eq!(crate::decisions::get(st, id).await.unwrap().unwrap().state, "open");
            assert_eq!(rows(st, Some(crate::realms::HOME), false).await.unwrap().len(), initial);
        }
        // This reserved field is accepted only for task-card New work.
        let response =
            http.post(&url).json(&json!({"option": "Add to this work", "values": {"work_title": "not allowed"}})).send().await.unwrap();
        assert!(response.status().is_client_error());
        let name = "My \"work\": \\ <script> & 日本語\nsecond line";
        let response = http.post(&url).json(&json!({"option": "Add as new work", "values": {"work_title": name}})).send().await.unwrap();
        assert!(response.status().is_success(), "{}", response.text().await.unwrap());
        let saved = rows(st, Some(crate::realms::HOME), false).await.unwrap().into_iter().find(|w| w.fields.title == name).unwrap();
        assert_eq!(saved.fields.todos.len(), 1);
        let todo = &saved.fields.todos[0];
        assert_eq!(todo.text, card_title, "the work name must not rename the selected card's to-do");
        assert_eq!(todo.prompt, "Review the config safely.");
        assert_eq!(todo.origin, "session");
        assert_eq!(todo.from, format!("decision:{id}"));
        assert!(load(st, &original).await.unwrap().unwrap().fields.todos.is_empty());
        let answered = crate::decisions::get(st, id).await.unwrap().unwrap();
        assert_eq!(answered.answer.unwrap()["values"]["work_title"], name);

        // Old clients retain the existing option and card-title fallback.
        let card = crate::decisions::task_card(st, "session", "task_propose", &json!({"title": "Legacy card", "prompt": "Keep it"}))
            .await
            .unwrap();
        crate::decisions::answer(
            st,
            card["id"].as_i64().unwrap(),
            &api::DecisionAnswer { option: Some(crate::decisions::TASK_TO_NEW_WORK.into()), ..Default::default() },
            "test",
        )
        .await
        .unwrap();
        assert!(rows(st, Some(crate::realms::HOME), false).await.unwrap().iter().any(|w| w.fields.title == "Legacy card"));
        let question = crate::decisions::open(
            st,
            &api::DecisionIn {
                title: "Not a task".into(),
                options: vec![api::DecisionOption { label: crate::decisions::TASK_TO_NEW_WORK.into(), ..Default::default() }],
                ..Default::default()
            },
            crate::realms::HOME,
            "",
        )
        .await
        .unwrap();
        assert!(
            crate::decisions::answer(
                st,
                question.id,
                &api::DecisionAnswer {
                    option: Some(crate::decisions::TASK_TO_NEW_WORK.into()),
                    values: serde_json::from_value(json!({"work_title": name})).unwrap(),
                    ..Default::default()
                },
                "test"
            )
            .await
            .is_err()
        );
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn task_card_saves_elsewhere_only_to_open_work_in_its_realm() {
        let (_dir, head, _mock, original) = routing_fixture().await;
        let st = &head.state;
        let realm = crate::realms::HOME;
        crate::realms::create(st, &api::RealmIn { id: "elsewhere".into(), ..Default::default() }, "you").await.unwrap();
        let mut destinations = Vec::new();
        for (realm, status) in [(realm, "open"), (realm, "done"), ("elsewhere", "open")] {
            let fields = WorkFields { title: "Another work item".into(), status: status.into(), ..Default::default() };
            destinations.push(insert(st, realm, &fields, &[], "you").await.unwrap());
        }
        let card = crate::decisions::task_card(
            st,
            "session",
            "task_propose",
            &json!({
                "title": "Split the config", "prompt": "Split src/config.rs into load.rs and check.rs."
            }),
        )
        .await
        .unwrap();
        let id = card["id"].as_i64().unwrap();
        // This card has only the original options, like a card saved before
        // the chooser existed. An arbitrary destination still works.
        let url = format!("http://127.0.0.1:{}/api/v1/decisions/{id}/answer", head.ui_addrs[0].port());
        let http = reqwest::Client::new();
        for target in ["", "missing", &destinations[1], &destinations[2]] {
            let response = http.post(&url).json(&json!({"option": format!("Add to work:{target}")})).send().await.unwrap();
            assert!(response.status().is_client_error(), "{}", response.text().await.unwrap());
            assert_eq!(crate::decisions::get(st, id).await.unwrap().unwrap().state, "open");
        }
        let response = http.post(&url).json(&json!({"option": format!("Add to work:{}", destinations[0])})).send().await.unwrap();
        assert!(response.status().is_success(), "{}", response.text().await.unwrap());
        let saved = load(st, &destinations[0]).await.unwrap().unwrap();
        let todo = &saved.fields.todos[0];
        assert_eq!(saved.fields.todos.len(), 1);
        assert_eq!(todo.text, "Split the config");
        assert_eq!(todo.prompt, "Split src/config.rs into load.rs and check.rs.");
        assert_eq!(todo.origin, "session");
        assert_eq!(todo.from, format!("decision:{id}"));
        assert!(todo.done_at.is_none());
        assert!(load(st, &original).await.unwrap().unwrap().fields.todos.is_empty());
        for id in &destinations[1..] {
            assert!(load(st, id).await.unwrap().unwrap().fields.todos.is_empty());
        }
        assert_eq!(crate::decisions::get(st, id).await.unwrap().unwrap().state, "answered");
        // Other kinds of decision cannot use the task-only dynamic option.
        let question =
            crate::decisions::open(st, &api::DecisionIn { title: "A question".into(), ..Default::default() }, realm, "").await.unwrap();
        let result = crate::decisions::answer(
            st,
            question.id,
            &api::DecisionAnswer { option: Some(format!("Add to work:{}", destinations[0])), ..Default::default() },
            "test",
        )
        .await;
        assert!(result.is_err());
        head.shutdown().await.unwrap();
    }

    fn todo_list(open: usize, done: usize) -> WorkFields {
        let todos = (0..open + done)
            .map(|i| {
                let mut t = new_todo(&format!("Step {i}"), "", "you").unwrap();
                if i >= open {
                    tick(&mut t, true, "session:test", "Verified");
                }
                t
            })
            .collect();
        WorkFields { title: "Checklist".into(), status: "open".into(), todos, ..Default::default() }
    }

    #[test]
    fn todo_limit_counts_open_not_ticked_entries() {
        let mut f = todo_list(49, 60);
        let completed = f.todos[49..].to_vec();
        assert!(add_todo_to(&mut f, new_todo("Next step", "", "you").unwrap()).unwrap());
        assert_eq!(&f.todos[49..109], completed);
        assert!(!add_todo_to(&mut f, new_todo("next STEP", "", "you").unwrap()).unwrap(), "duplicates need no slot");
        let before = f.clone();
        let error = add_todo_to(&mut f, new_todo("One too many", "", "you").unwrap()).unwrap_err().to_string();
        assert_eq!(error, "A work item can have at most 50 open to-dos. Tick off or remove open to-dos, or choose another work item.");
        assert_eq!(f, before);
    }

    #[test]
    fn todo_total_ceiling_retains_history_and_allows_removal() {
        let mut f = todo_list(0, 499);
        assert!(add_todo_to(&mut f, new_todo("Next step", "", "you").unwrap()).unwrap());
        assert!(!add_todo_to(&mut f, new_todo("Next step", "", "you").unwrap()).unwrap());
        let before = f.clone();
        let error = add_todo_to(&mut f, new_todo("One too many", "", "you").unwrap()).unwrap_err().to_string();
        assert_eq!(
            error,
            "A work item can have at most 500 to-dos in total, including ticked ones. Remove old to-dos or choose another work item."
        );
        assert_eq!(f, before);
        f.todos.remove(0);
        assert!(add_todo_to(&mut f, new_todo("One too many", "", "you").unwrap()).unwrap());
    }

    #[tokio::test]
    async fn todo_reopen_checks_open_capacity_without_changing_history() {
        let (_dir, head, _mock, _) = routing_fixture().await;
        let st = &head.state;
        let fields = todo_list(50, 1);
        let todo = fields.todos.last().unwrap().id.clone();
        let id = insert(st, crate::realms::HOME, &fields, &[], "you").await.unwrap();
        let before = load(st, &id).await.unwrap().unwrap();
        let patch = TodoPatch { done: Some(false), text: Some("Changed while reopening".into()), ..Default::default() };
        let error = todo_edit(st, &id, &todo, &patch, &Caller::root()).await.map(|_| ()).unwrap_err().to_string();
        assert_eq!(error, "A work item can have at most 50 open to-dos. Tick off or remove open to-dos, or choose another work item.");
        let after = load(st, &id).await.unwrap().unwrap();
        assert_eq!((after.fields, after.version), (before.fields, before.version));

        // Editing an existing open entry (including done:false) needs no slot.
        let first = &fields.todos[0].id;
        todo_edit(st, &id, first, &TodoPatch { done: Some(false), ..Default::default() }, &Caller::root()).await.unwrap();
        todo_edit(st, &id, first, &TodoPatch { done: Some(true), ..Default::default() }, &Caller::root()).await.unwrap();
        let reopened = todo_edit(st, &id, &todo, &patch, &Caller::root()).await.unwrap();
        let t = reopened.fields.todos.last().unwrap();
        assert_eq!(t.text, "Changed while reopening");
        assert!(t.done_at.is_none() && t.done_by.is_empty() && t.evidence.is_empty());
        assert_eq!(reopened.fields.todos.iter().filter(|t| t.done_at.is_none()).count(), 50);

        // Reopening does not add history, even at the total ceiling.
        let history = todo_list(0, 500);
        let id = insert(st, crate::realms::HOME, &history, &[], "you").await.unwrap();
        let reopened = todo_edit(st, &id, &history.todos[0].id, &TodoPatch { done: Some(false), ..Default::default() }, &Caller::root())
            .await
            .unwrap();
        assert_eq!(reopened.fields.todos.len(), 500);
        assert!(reopened.fields.todos[0].done_at.is_none());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn todo_merge_enforces_open_and_total_limits_without_losing_either_work() {
        let (_dir, head, _mock, _) = routing_fixture().await;
        let st = &head.state;
        for (left, right, succeeds, reason) in [
            (todo_list(25, 30), todo_list(25, 30), true, ""),
            (todo_list(26, 0), todo_list(25, 0), false, "50 open to-dos"),
            (todo_list(0, 250), todo_list(0, 250), true, ""),
            (todo_list(0, 250), todo_list(0, 251), false, "500 to-dos in total"),
        ] {
            let into = insert(st, crate::realms::HOME, &left, &[], "you").await.unwrap();
            let from = insert(st, crate::realms::HOME, &right, &[], "you").await.unwrap();
            let result = merge(st, &into, &from, &Caller::root()).await;
            if succeeds {
                let merged = result.unwrap();
                let expected: Vec<_> = left.todos.into_iter().chain(right.todos).collect();
                assert_eq!(merged.fields.todos, expected, "preserve completed entries and same-text entries with distinct ids");
                assert!(load(st, &from).await.unwrap().is_none());
            } else {
                let error = result.map(|_| ()).unwrap_err().to_string();
                assert!(error.contains(reason), "{error}");
                for (id, fields) in [(&into, left), (&from, right)] {
                    let saved = load(st, id).await.unwrap().unwrap();
                    assert_eq!((saved.fields, saved.version), (fields, 1));
                }
            }
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn todo_task_card_accepts_fifteen_open_and_thirty_five_ticked() {
        let (_dir, head, _mock, _) = routing_fixture().await;
        let st = &head.state;
        let fields = todo_list(15, 35);
        let work = insert(st, crate::realms::HOME, &fields, &[], "you").await.unwrap();
        let card = crate::decisions::task_card(st, "session", "task_propose", &json!({"title": "Next step", "prompt": "Check next step"}))
            .await
            .unwrap();
        let id = card["id"].as_i64().unwrap();
        let url = format!("http://{}/api/v1/decisions/{id}/answer", head.ui_addrs[0]);
        let response = reqwest::Client::new().post(&url).json(&json!({"option": format!("Add to work:{work}")})).send().await.unwrap();
        assert!(response.status().is_success(), "{}", response.text().await.unwrap());
        let saved = load(st, &work).await.unwrap().unwrap();
        assert_eq!(&saved.fields.todos[..50], fields.todos);
        assert_eq!(saved.fields.todos.len(), 51);
        assert_eq!(saved.fields.todos.iter().filter(|t| t.done_at.is_none()).count(), 16);
        assert_eq!(crate::decisions::get(st, id).await.unwrap().unwrap().state, "answered");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn todo_task_card_limit_is_actionable_and_leaves_card_open() {
        let (_dir, head, _mock, _) = routing_fixture().await;
        let st = &head.state;
        let fields = todo_list(50, 0);
        let work = insert(st, crate::realms::HOME, &fields, &[], "you").await.unwrap();
        let card = crate::decisions::task_card(st, "session", "task_propose", &json!({"title": "Next step", "prompt": "Check next step"}))
            .await
            .unwrap();
        let id = card["id"].as_i64().unwrap();
        let http = reqwest::Client::new();
        let url = format!("http://{}/api/v1/decisions/{id}/answer", head.ui_addrs[0]);
        let answer = json!({"option": format!("Add to work:{work}")});
        let response = http.post(&url).json(&answer).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert_eq!(
            response.json::<api::ApiError>().await.unwrap().error,
            "A work item can have at most 50 open to-dos. Tick off or remove open to-dos, or choose another work item."
        );
        assert_eq!(crate::decisions::get(st, id).await.unwrap().unwrap().state, "open");
        assert_eq!(load(st, &work).await.unwrap().unwrap().fields, fields);

        // Once there is a slot, the same card can be saved with its provenance intact.
        todo_edit(st, &work, &fields.todos[0].id, &TodoPatch { done: Some(true), ..Default::default() }, &Caller::root()).await.unwrap();
        let response = http.post(&url).json(&answer).send().await.unwrap();
        assert!(response.status().is_success(), "{}", response.text().await.unwrap());
        let saved = load(st, &work).await.unwrap().unwrap();
        assert_eq!(saved.fields.todos.len(), 51);
        let t = saved.fields.todos.last().unwrap();
        assert_eq!((t.text.as_str(), t.prompt.as_str(), t.origin.as_str()), ("Next step", "Check next step", "session"));
        assert_eq!(t.from, format!("decision:{id}"));
        assert_eq!(crate::decisions::get(st, id).await.unwrap().unwrap().state, "answered");
        head.shutdown().await.unwrap();
    }

    fn live(reference: &str, state: &str, at: i64) -> LiveAttached {
        LiveAttached { reference: reference.into(), title: reference.into(), state: state.into(), at, ..Default::default() }
    }

    #[test]
    fn its_state_comes_from_what_is_attached() {
        let s = WorkSettings::default();
        let now = 100 * DAY;
        let f = WorkFields { title: "x".into(), status: "open".into(), moved_at: now - 1000, ..Default::default() };
        let st = |l: &[LiveAttached]| state_of(&f, l, now, &s).0;
        assert_eq!(st(&[]), "open");
        assert_eq!(st(&[live("session:a", "running", now)]), "moving");
        assert_eq!(st(&[live("session:a", "idle", now)]), "needs_you");
        assert_eq!(st(&[live("session:a", "running", now), live("session:b", "needs_you", now)]), "needs_you");
        assert_eq!(st(&[live("https://pr", "waiting", 0), live("session:a", "idle", now)]), "waiting");
        assert_eq!(st(&[live("request:1", "open", now)]), "needs_you");
        assert_eq!(st(&[live("request:1", "done", now)]), "open");
        // To-dos left: open, saying how many and the next.
        let mut a = new_todo("Bump  the lockfile", "", "you").unwrap();
        let b = new_todo("Split the config", "Split src/config.rs.", "you").unwrap();
        assert_eq!(a.text, "Bump the lockfile");
        let mut listed = f.clone();
        assert!(add_todo_to(&mut listed, a.clone()).unwrap() && add_todo_to(&mut listed, b.clone()).unwrap());
        assert!(!add_todo_to(&mut listed, new_todo("bump the lockfile", "", "you").unwrap()).unwrap(), "the same open to-do");
        assert_eq!(state_of(&listed, &[], now, &s), ("open".into(), "2 of 2 to-dos left: Bump the lockfile".into()));
        assert!(tick(&mut a, true, "session:x", "cargo update ran") && !tick(&mut a, true, "you", ""));
        assert_eq!((a.done_by.as_str(), a.evidence.as_str()), ("session:x", "cargo update ran"));
        listed.todos[0] = a;
        assert_eq!(state_of(&listed, &[], now, &s), ("open".into(), "1 to-do left: Split the config".into()));
        assert_eq!(
            checklist(&listed.todos),
            format!("- [x] Bump the lockfile [{}]\n- [ ] Split the config [{}]", listed.todos[0].id, b.id)
        );
        assert!(new_todo(" ", "", "you").is_err() && new_todo(&"x".repeat(MAX_TODO_TEXT + 1), "", "you").is_err());
        // Nothing moved for longer than the setting: gone quiet, even with
        // a finished turn.
        let old = WorkFields { moved_at: now - 4 * DAY, ..f.clone() };
        assert_eq!(state_of(&old, &[live("session:a", "idle", now - 4 * DAY)], now, &s).0, "quiet");
        // But a question still asks.
        assert_eq!(state_of(&old, &[live("session:a", "needs_you", now - 4 * DAY)], now, &s).0, "needs_you");
        let offered = WorkFields { offer: Some(WorkOffer { evidence: "merged".into(), at: now }), ..f.clone() };
        assert_eq!(state_of(&offered, &[], now, &s), ("needs_you".into(), "Looks done: merged".into()));
        let snoozed = WorkFields { snoozed_until: Some(now + DAY), ..f.clone() };
        assert_eq!(state_of(&snoozed, &[live("session:a", "idle", now)], now, &s).0, "snoozed");
        let done = WorkFields { status: "done".into(), ..f };
        assert_eq!(state_of(&done, &[live("session:a", "running", now)], now, &s).0, "done");
    }

    #[test]
    fn a_turn_end_you_have_seen_stops_asking() {
        let s = WorkSettings::default();
        let now = 100 * DAY;
        let f = WorkFields { title: "x".into(), status: "open".into(), moved_at: now - 1000, ..Default::default() };
        let seen = |reference: &str, state: &str| LiveAttached { seen: true, ..live(reference, state, now) };
        // Unseen: your move. Seen: still open, saying so.
        assert_eq!(state_of(&f, &[live("session:a", "idle", now)], now, &s).0, "needs_you");
        assert_eq!(state_of(&f, &[seen("session:a", "idle")], now, &s), ("open".into(), "session:a finished its turn (seen)".into()));
        assert_eq!(state_of(&f, &[seen("session:a", "failed")], now, &s), ("open".into(), "session:a failed (seen)".into()));
        // Another session's turn you haven't seen still asks.
        let two = [seen("session:a", "idle"), live("session:b", "idle", now - 5)];
        assert_eq!(state_of(&f, &two, now, &s), ("needs_you".into(), "session:b finished its turn: your move".into()));
        // A question, an open decision and a reply you owe ask until answered.
        assert_eq!(state_of(&f, &[seen("session:a", "idle"), live("session:b", "needs_you", now)], now, &s).0, "needs_you");
        assert_eq!(state_of(&f, &[seen("session:a", "idle"), live("decision:1", "open", now)], now, &s).0, "needs_you");
        assert_eq!(state_of(&f, &[seen("session:a", "idle"), live("request:1", "open", now)], now, &s).0, "needs_you");
        let offered = WorkFields { offer: Some(WorkOffer { evidence: "merged".into(), at: now }), ..f.clone() };
        assert_eq!(state_of(&offered, &[seen("session:a", "idle")], now, &s).0, "needs_you");
        // Open to-dos say what's next.
        let mut listed = f.clone();
        add_todo_to(&mut listed, new_todo("Split the config", "", "you").unwrap()).unwrap();
        assert_eq!(state_of(&listed, &[seen("session:a", "idle")], now, &s), ("open".into(), "1 to-do left: Split the config".into()));
    }

    #[test]
    fn refs_name_what_they_point_at() {
        for ok in [
            "doc:01a18f50",
            "session:abc",
            "request:12",
            "thread:me@x.com:t1",
            "chat:T1:C2:1.2",
            "decision:4",
            "https://github.com/o/r/pull/1",
        ] {
            assert!(check_ref(ok).is_ok(), "{ok}");
        }
        for bad in ["", "session:", "ftp://x", "a b", "notes"] {
            assert!(check_ref(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn json_in_an_answer() {
        assert_eq!(json_of("```json\n{\"work\": \"a\"}\n```"), Some(json!({"work": "a"})));
        assert_eq!(json_of("no"), None);
    }
}
