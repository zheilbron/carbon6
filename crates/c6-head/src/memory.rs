//! Memory: durable notes, each scoped by a label (or none: every session).
//! Sessions get the notes for their labels in their system prompt, and
//! agents keep them current with remember/forget (as MemoryUpdate events,
//! applied here when ingested). Notes are records of the system collection
//! `memory` in their realm (docs/os.md §12.2), each with its history.

use std::collections::{HashMap, HashSet};

use c6_api as api;
use c6_core::{MEMORY_SUMMARY_BYTES, now_ms, valid_memory_summary};
use serde_json::{Value, json};
use sqlx::Row;

use crate::lists::MEMORY;
use crate::realms::{Caller, ROOT};
use crate::store::SessionRow;
use crate::{HeadState, bad_request, forbidden, not_found};

// Wire ceiling, not the worker's prompt budget. It leaves room for the full
// bodies behind hundreds of typical preview rows, without replacing those
// rows with an omission marker merely because the prompt will show previews.
const MAX_SNAPSHOT_BYTES: usize = 1_000_000;
const PIN_BUDGET: usize = 4000;
pub const MAX_TEXT: usize = 2000;
const MAX_TOPIC: usize = 96;
const ROOT_APPROVED: &str = "root_approved";
pub(crate) const PUBLISH_REF: &str = "memory-root-publish:";
const PUBLISH: &str = "Publish globally";

fn row(r: &sqlx::sqlite::SqliteRow) -> api::Memory {
    let fields: Value = serde_json::from_str(&r.get::<String, _>("fields")).unwrap_or(Value::Null);
    api::Memory {
        id: r.get("id"),
        scope: fields["scope"].as_str().unwrap_or("").to_owned(),
        text: fields["text"].as_str().unwrap_or("").to_owned(),
        summary: fields["summary"].as_str().unwrap_or_default().to_owned(),
        always: fields["always"].as_bool().unwrap_or_default(),
        topic: fields["topic"].as_str().unwrap_or_default().to_owned(),
        session_id: fields["session_id"].as_str().map(str::to_owned),
        enforced_by: fields["enforced_by"].as_str().unwrap_or("").to_owned(),
        updated_at: r.get("updated_at"),
    }
}

/// The notes the caller may see.
pub async fn list(st: &HeadState, caller: &Caller) -> anyhow::Result<Vec<api::Memory>> {
    let rows = sqlx::query(
        "SELECT * FROM records WHERE collection = ? AND (? IS NULL OR realm = ?) \
         ORDER BY json_extract(fields, '$.scope'), updated_at DESC",
    )
    .bind(MEMORY)
    .bind(&caller.realm)
    .bind(&caller.realm)
    .fetch_all(&st.store.pool)
    .await?;
    Ok(rows.iter().map(row).collect())
}

/// Resolve a live lookup from its authorized source session ID, never from
/// realm, app, label or membership data supplied by the model.
pub async fn visible_for_session(st: &HeadState, session_id: &str) -> anyhow::Result<Vec<api::Memory>> {
    let session = st.store.session(session_id).await?.ok_or_else(|| not_found("no such session"))?;
    let (project, _) = crate::sessions::session_project(st, &session, None).await?;
    let topology = crate::sessions::session_memory_topology(st, &session).await?;
    visible(st, &session, project.as_deref(), topology.as_deref(), false).await
}

fn pending_scope(scope: &str) -> bool {
    scope.trim().starts_with("repo:") || scope.trim().starts_with("folder:")
}

async fn visible(
    st: &HeadState,
    session: &SessionRow,
    project: Option<&str>,
    topology: Option<&str>,
    provisional: bool,
) -> anyhow::Result<Vec<api::Memory>> {
    let mut labels = session.all_labels();
    // Neither a user label spoofing an account nor a prior alias target is
    // the current resolved account. Resolve with intersected realm access.
    labels.retain(|label| !label.starts_with("account:") && !label.starts_with("app:"));
    if !session.instance.is_empty() {
        labels.push(format!("app:{}", session.instance));
    }
    if let Some(conn) = st.store.resolve_connection(&session.connection_id).await?
        && crate::realms::available(&conn.row.realms, &session.realm)
    {
        labels.push(format!("account:{}", conn.row.id));
        if let Some(target) = conn.resolved_connection_id {
            labels.push(format!("account:{target}"));
        }
    }
    let eligible = |m: &api::Memory| {
        crate::sessions::runtime_scope_matches(&m.scope, project, topology).unwrap_or_else(|| {
            m.scope.is_empty()
                || (provisional && pending_scope(&m.scope))
                || (m.scope != api::labels::VERIFIED_SCOPE_SELECTOR && api::labels::label_matches(&m.scope, &labels))
        })
    };
    let rows = sqlx::query(
        "SELECT * FROM records WHERE collection = ? AND (realm = ? OR \
         (realm = ? AND json_type(fields, '$.root_approved') = 'true')) \
         ORDER BY updated_at DESC, realm != ?, id",
    )
    .bind(MEMORY)
    .bind(&session.realm)
    .bind(ROOT)
    .bind(&session.realm)
    .fetch_all(&st.store.pool)
    .await?;
    let mut notes: Vec<_> = rows.iter().map(row).filter(&eligible).collect();
    if !session.instance.is_empty()
        && let Some(i) = crate::instances::get(&st.store.pool, &session.realm, &session.instance).await?
    {
        // Old installs can already have copied package notes into their
        // realm. There is no instance provenance on those records: match
        // the same local scope/body, never a persisted/global note's ID.
        let local: HashSet<_> =
            rows.iter().filter(|r| r.get::<String, _>("realm") == session.realm).map(row).map(|m| (m.scope, m.text)).collect();
        let mut synthetic = HashSet::new();
        let ids: HashSet<_> = notes.iter().map(|m| m.id.clone()).collect();
        for (n, m) in i.package.contents.memory.iter().enumerate() {
            let m = crate::instances::fill_settings(m, &i.settings);
            let note = api::Memory {
                id: format!("app:{}:{n}", session.instance),
                scope: m["scope"].as_str().unwrap_or_default().to_owned(),
                text: m["text"].as_str().unwrap_or_default().to_owned(),
                summary: m["summary"].as_str().unwrap_or_default().to_owned(),
                topic: m["topic"].as_str().unwrap_or_default().to_owned(),
                enforced_by: m["enforced_by"].as_str().unwrap_or_default().to_owned(),
                // A package cannot pin a note on behalf of the user.
                ..Default::default()
            };
            let key = (note.scope.clone(), note.text.clone());
            if eligible(&note) && !ids.contains(&note.id) && !local.contains(&key) && synthetic.insert(key) {
                notes.push(note);
            }
        }
    }
    // Apply the same stable topic key to old/local and package notes before
    // either live filtering or snapshot counting. Do not rewrite their records.
    for note in &mut notes {
        let key = note.topic.trim();
        note.topic = if valid_topic(key) { key.to_owned() } else { String::new() };
        if !valid_memory_summary(&note.summary) {
            note.summary.clear();
        }
    }
    Ok(notes)
}

/// Keep the existing array wire shape and never trim pins. If a bounded
/// snapshot cannot carry all eligible rows, send the complete compact topic
/// directory instead of giving a misleading partial directory to the worker.
pub(crate) async fn snapshot_for_session(
    st: &HeadState,
    session: &SessionRow,
    project: Option<&str>,
    topology: Option<&str>,
    provisional: bool,
) -> anyhow::Result<String> {
    let notes = visible(st, session, project, topology, provisional).await?;
    let wire = |m: &api::Memory| {
        let mut value = json!(m);
        // Before Started only the worker knows its discovered repo/cwd.
        // Older workers retain runtime matching; lazy workers replace this
        // provisional snapshot with an authoritative one before a turn.
        if !provisional || !pending_scope(&m.scope) {
            value["_memory_scope_verified"] = json!(true);
        }
        value
    };
    // Enforce an actual encoded limit rather than a row count: sufficiently
    // short notes can still fit in the full prompt even past 500 rows.
    let mut full = String::from("[");
    for m in &notes {
        let row = wire(m).to_string();
        if full.len().saturating_add(row.len()).saturating_add(2) > MAX_SNAPSHOT_BYTES {
            full.clear();
            break;
        }
        if full.len() > 1 {
            full.push(',');
        }
        full.push_str(&row);
    }
    if !full.is_empty() {
        full.push(']');
        return Ok(full);
    }
    let mut rows: Vec<_> = notes.iter().filter(|n| n.always).map(wire).collect();
    let mut counts = HashMap::<&str, usize>::new();
    let mut total = 0;
    let labels = session.all_labels();
    for m in
        notes.iter().filter(|m| !m.always && (!provisional || !pending_scope(&m.scope) || api::labels::label_matches(&m.scope, &labels)))
    {
        total += 1;
        if !m.topic.is_empty() {
            *counts.entry(&m.topic).or_default() += 1;
        }
    }
    if total > 0 {
        let mut counts: Vec<_> = counts.into_iter().collect();
        counts.sort_unstable_by_key(|&(topic, count)| (std::cmp::Reverse(count), topic));
        counts.truncate(12);
        let other = total - counts.iter().map(|(_, count)| count).sum::<usize>();
        rows.push(json!({ "id": "", "text": "", "_memory_snapshot_omitted": total,
            "_memory_snapshot_topics": counts.into_iter().map(|(topic, count)| json!({ "topic": topic, "count": count })).collect::<Vec<_>>(),
            "_memory_snapshot_other": other }));
    }
    Ok(serde_json::to_string(&rows)?)
}

fn valid_topic(topic: &str) -> bool {
    topic.len() <= MAX_TOPIC && !topic.chars().any(char::is_control)
}

fn check(m: &api::Memory, same_body: bool) -> anyhow::Result<()> {
    if !same_body && (m.text.trim().is_empty() || m.text.len() > MAX_TEXT) {
        return Err(bad_request(format!("a note has 1 to {MAX_TEXT} UTF-8 bytes")));
    }
    if m.scope.contains(char::is_whitespace) || m.scope.contains(',') {
        return Err(bad_request("a note's scope is one label"));
    }
    if !valid_memory_summary(&m.summary) {
        return Err(bad_request(format!("a memory summary must be one line of at most {MEMORY_SUMMARY_BYTES} UTF-8 bytes")));
    }
    if !valid_topic(&m.topic) {
        return Err(bad_request(format!("a memory topic has at most {MAX_TOPIC} UTF-8 bytes and no control characters")));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Editor {
    Agent,
    Remember,
    User,
    Publish,
}

async fn stored(tx: &mut sqlx::SqliteConnection, id: &str) -> anyhow::Result<Option<sqlx::sqlite::SqliteRow>> {
    Ok(sqlx::query("SELECT * FROM records WHERE collection = ? AND id = ?").bind(MEMORY).bind(id).fetch_optional(tx).await?)
}

fn stored_fields(r: &sqlx::sqlite::SqliteRow) -> Value {
    serde_json::from_str(&r.get::<String, _>("fields")).unwrap_or(Value::Null)
}

fn protected(r: &sqlx::sqlite::SqliteRow) -> bool {
    let fields = stored_fields(r);
    fields[ROOT_APPROVED].as_bool() == Some(true) || fields["always"].as_bool() == Some(true)
}

fn root_published(r: &sqlx::sqlite::SqliteRow) -> bool {
    r.get::<String, _>("realm") == ROOT && stored_fields(r)[ROOT_APPROVED].as_bool() == Some(true)
}

fn pin_bytes(m: &api::Memory) -> usize {
    // `- [ID] (SCOPE_OR_all) TEXT_WITH_LF_REPLACED_BY_SPACE\n`.
    // LF and SPACE are both one byte; no allocation or normalization needed.
    "- [] () \n".len() + m.id.len() + if m.scope.is_empty() { 3 } else { m.scope.len() } + m.text.len()
}

/// Validate a hypothetical transaction's most inclusive scope match. For a
/// global root pin, every realm may inherit it; otherwise only the owning
/// realm's budget changes. A root note is counted exactly once in root.
async fn check_pins(tx: &mut sqlx::SqliteConnection, realm: &str, global: bool) -> anyhow::Result<()> {
    let rows = sqlx::query(
        "SELECT * FROM records WHERE collection = ? AND json_type(fields, '$.always') = 'true' \
         AND (? OR realm = ? OR realm = ?) ORDER BY realm, id",
    )
    .bind(MEMORY)
    .bind(global)
    .bind(realm)
    .bind(ROOT)
    .fetch_all(&mut *tx)
    .await?;
    let mut locals: std::collections::BTreeMap<String, usize> = Default::default();
    locals.insert(realm.to_owned(), 0);
    let mut inherited = 0;
    for r in &rows {
        let owner: String = r.get("realm");
        let size = pin_bytes(&row(r));
        if owner == ROOT && stored_fields(r)[ROOT_APPROVED].as_bool() == Some(true) {
            inherited += size;
        }
        *locals.entry(owner).or_default() += size;
    }
    for (owner, local) in locals {
        if !global && owner != realm {
            continue;
        }
        let added = if owner == ROOT { 0 } else { inherited };
        let total = local + added;
        if total > PIN_BUDGET {
            return Err(bad_request(format!(
                "Pinned notes would use {total} UTF-8 rendered bytes in realm {owner:?} ({local} local + {added} approved root; limit {PIN_BUDGET}). Unpin or shorten a note before trying again."
            )));
        }
    }
    Ok(())
}

/// Adds or replaces a note (by id). A new note goes in `realm`; an edited
/// one stays where it is.
pub async fn put(st: &HeadState, m: api::Memory, realm: &str) -> anyhow::Result<api::Memory> {
    put_as(st, m, realm, &crate::agent_ops::by("you")).await
}

/// `put`, written by `by` (a watcher applying a lesson: `watcher:<name>`).
pub async fn put_as(st: &HeadState, m: api::Memory, realm: &str, by: &str) -> anyhow::Result<api::Memory> {
    put_owned(st, m, Some(realm), realm, by, Editor::Agent, false).await
}

pub(crate) async fn put_from_settings(st: &HeadState, m: api::Memory, caller: &Caller, update: bool) -> anyhow::Result<api::Memory> {
    let realm = caller.realm_for_new(None)?;
    let editor = if caller.human_origin(st.auth.required) { Editor::User } else { Editor::Agent };
    put_owned(st, m, if update { caller.realm.as_deref() } else { Some(&realm) }, &realm, &crate::agent_ops::by("you"), editor, update)
        .await
}

async fn put_owned(
    st: &HeadState,
    mut m: api::Memory,
    expected: Option<&str>,
    default_realm: &str,
    by: &str,
    editor: Editor,
    update: bool,
) -> anyhow::Result<api::Memory> {
    if m.id.is_empty() {
        m.id = uuid::Uuid::now_v7().simple().to_string()[20..].to_owned();
    }
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let current = stored(&mut tx, &m.id).await?;
    let realm = match &current {
        Some(r) => r.get::<String, _>("realm"),
        None if update => return Err(not_found("no such note")),
        None => default_realm.to_owned(),
    };
    if expected.is_some_and(|expected| expected != realm) {
        return Err(not_found("no such note"));
    }
    if editor != Editor::Publish && current.as_ref().is_some_and(root_published) {
        return Err(forbidden("globally published notes cannot be edited; revoke this copy and propose an updated note for approval"));
    }
    if editor == Editor::Agent && (m.always || current.as_ref().is_some_and(protected)) {
        return Err(forbidden("only the user can pin or edit pinned notes"));
    }
    if editor == Editor::Publish && current.as_ref().is_some_and(|r| stored_fields(r)[ROOT_APPROVED].as_bool() != Some(true)) {
        return Err(crate::conflict("cannot publish: that note ID already exists"));
    }
    if editor == Editor::Publish
        && let Some(r) = &current
    {
        // The same decision can be retried after the note transaction commits.
        return Ok(row(r));
    }
    m = upsert(&mut tx, m, current.as_ref(), None, &realm, by, editor).await?;
    tx.commit().await?;
    st.registry.config_changed();
    if crate::memex::has_memex(&realm) {
        let item = json!(crate::memex::memory_item(&m.id, &m.scope, &m.text));
        crate::memex::enqueue(st, "memex.ingest", crate::memex::in_realm(item, &realm)).await;
    }
    Ok(m)
}

pub async fn delete(st: &HeadState, id: &str) -> anyhow::Result<()> {
    delete_with_owner(st, id, None, false).await
}

/// A watcher approval is bound to its own realm. Check the owner in the
/// same write transaction that deletes the note.
pub(crate) async fn delete_in_realm(st: &HeadState, id: &str, realm: &str) -> anyhow::Result<()> {
    delete_with_owner(st, id, Some(realm), false).await
}

pub(crate) async fn delete_from_settings(st: &HeadState, id: &str, caller: &Caller) -> anyhow::Result<()> {
    delete_with_owner(st, id, caller.realm.as_deref(), caller.human_origin(st.auth.required)).await
}

async fn delete_with_owner(st: &HeadState, id: &str, expected: Option<&str>, human: bool) -> anyhow::Result<()> {
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let current = stored(&mut tx, id).await?.ok_or_else(|| not_found("no such note"))?;
    let realm: String = current.get("realm");
    if expected.is_some_and(|expected| expected != realm) {
        return Err(not_found("no such note"));
    }
    if !human && protected(&current) {
        return Err(forbidden("only the user can delete pinned or globally published notes"));
    }
    remove(&mut tx, id, &crate::agent_ops::by("you")).await?;
    tx.commit().await?;
    st.registry.config_changed();
    if crate::memex::has_memex(&realm) {
        let params = json!({"source": "memory", "external_id": id});
        crate::memex::enqueue(st, "memex.delete", crate::memex::in_realm(params, &realm)).await;
    }
    Ok(())
}

/// Creates the note, or changes its scope and text (keeping who wrote it
/// first, and its realm); either way a version in its history.
async fn upsert(
    tx: &mut sqlx::SqliteConnection,
    mut m: api::Memory,
    current: Option<&sqlx::sqlite::SqliteRow>,
    session: Option<&str>,
    realm: &str,
    by: &str,
    editor: Editor,
) -> anyhow::Result<api::Memory> {
    let now = now_ms();
    let old = current.map(row);
    // Metadata-only edits preserve even a legacy body that exceeds the
    // current limit or that did not use current whitespace normalization.
    if editor != Editor::Publish {
        if !old.as_ref().is_some_and(|old| old.text == m.text) {
            m.text = m.text.trim().to_owned();
        }
        m.scope = m.scope.trim().to_owned();
        m.enforced_by = m.enforced_by.trim().to_owned();
        m.topic = m.topic.trim().to_owned();
    }
    if let Some(old) = &old {
        if editor != Editor::Remember && m.text != old.text && m.summary == old.summary {
            m.summary.clear();
        }
        if m.enforced_by.is_empty() {
            m.enforced_by.clone_from(&old.enforced_by);
        }
    }
    check(&m, editor == Editor::Publish || old.as_ref().is_some_and(|old| old.text == m.text))?;
    if editor != Editor::Publish {
        m.summary = m.summary.trim().to_owned();
    }
    m.session_id = session.map(str::to_owned).or_else(|| old.and_then(|old| old.session_id));
    m.updated_at = now;
    crate::throughput::settings_guard::check(tx, realm, MEMORY).await?;
    let mut fields = json!({"scope":m.scope, "text":m.text, "session_id":m.session_id});
    let approved = realm == ROOT && editor == Editor::Publish;
    if approved {
        fields[ROOT_APPROVED] = json!(true);
    }
    if m.always {
        fields["always"] = json!(true);
    }
    for (key, value) in [("enforced_by", &m.enforced_by), ("summary", &m.summary), ("topic", &m.topic)] {
        if !value.is_empty() {
            fields[key] = json!(value);
        }
    }
    let version = match current {
        Some(r) => {
            let version: i64 = r.get("version");
            sqlx::query("UPDATE records SET fields = ?, version = ?, updated_by = ?, updated_at = ? WHERE id = ?")
                .bind(fields.to_string())
                .bind(version + 1)
                .bind(by)
                .bind(now)
                .bind(&m.id)
                .execute(&mut *tx)
                .await?;
            version + 1
        }
        None => {
            sqlx::query(
                "INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)",
            )
            .bind(&m.id)
            .bind(realm)
            .bind(MEMORY)
            .bind(fields.to_string())
            .bind(by)
            .bind(by)
            .bind(now)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            1
        }
    };
    if m.always {
        check_pins(tx, realm, approved).await?;
    }
    history(tx, &m.id, version, if version == 1 { "create" } else { "update" }, &fields, by, now).await?;
    crate::throughput::settings_guard::attributed(tx, realm, MEMORY).await?;
    Ok(m)
}

async fn remove(tx: &mut sqlx::SqliteConnection, id: &str, by: &str) -> anyhow::Result<()> {
    let current: Option<(String, i64, String)> =
        sqlx::query_as("SELECT fields, version, realm FROM records WHERE collection = ? AND id = ?")
            .bind(MEMORY)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
    if let Some((fields, version, realm)) = current {
        crate::throughput::settings_guard::check(tx, &realm, MEMORY).await?;
        sqlx::query("DELETE FROM records WHERE id = ?").bind(id).execute(&mut *tx).await?;
        let fields: Value = serde_json::from_str(&fields).unwrap_or(Value::Null);
        history(tx, id, version + 1, "delete", &fields, by, now_ms()).await?;
        crate::throughput::settings_guard::attributed(tx, &realm, MEMORY).await?;
    } else if crate::throughput::settings_guard::TRIAL.try_with(|_| ()).is_ok() {
        return Err(crate::conflict("the proposed memory note no longer exists"));
    }
    Ok(())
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

pub(crate) async fn propose_root(st: &HeadState, caller: &Caller, id: &str) -> anyhow::Result<api::Decision> {
    let mut tx = st.store.pool.begin().await?;
    let source =
        stored(&mut tx, id).await?.filter(|r| caller.sees(&r.get::<String, _>("realm"))).ok_or_else(|| not_found("no such note"))?;
    let mut note = row(&source);
    if stored_fields(&source)[ROOT_APPROVED].as_bool() == Some(true) {
        return Err(bad_request("that note is already published globally"));
    }
    tx.commit().await?;
    // Approve immutable content, not a reference to mutable local text.
    // Attribution stays in the source realm: no session ID is copied to root.
    note.id = uuid::Uuid::now_v7().simple().to_string()[20..].to_owned();
    note.session_id = None;
    note.updated_at = 0;
    note.enforced_by.clear();
    check(&note, false)?;
    let reviewed = serde_json::to_string_pretty(&note)?.lines().map(|line| format!("    {line}")).collect::<Vec<_>>().join("\n");
    let card = api::DecisionIn {
        kind: "approve".into(),
        title: "Publish this memory note to every realm?".into(),
        document: format!(
            "This makes the exact copy below visible across realms to sessions matching its scope. The original stays local.\n\n{reviewed}"
        ),
        source: "memory-root-publish".into(),
        context: json!({"memory_root_note": note}),
        options: vec![
            api::DecisionOption { label: PUBLISH.into(), does: "Share this exact copy from root".into() },
            api::DecisionOption { label: "Keep local".into(), does: "Leave all notes unchanged".into() },
        ],
        ..Default::default()
    };
    crate::decisions::open(st, &card, ROOT, &format!("{PUBLISH_REF}{}", note.id)).await
}

pub(crate) async fn answer_root(
    st: &HeadState,
    d: &api::Decision,
    reference: &str,
    option: Option<&str>,
    caller: Option<&Caller>,
) -> anyhow::Result<()> {
    if !caller.is_some_and(|c| c.human_origin(st.auth.required) && c.realm.is_none()) {
        return Err(forbidden("only the user in the admin console can answer a global memory proposal"));
    }
    if option != Some(PUBLISH) {
        return Ok(());
    }
    let note: api::Memory = serde_json::from_value(d.context["memory_root_note"].clone())?;
    if d.realm != ROOT || d.source != "memory-root-publish" || reference.strip_prefix(PUBLISH_REF) != Some(note.id.as_str()) {
        return Err(forbidden("not a valid global memory proposal"));
    }
    put_owned(st, note, Some(ROOT), ROOT, "you", Editor::Publish, false).await?;
    Ok(())
}

/// Applies an agent's MemoryUpdate (while its event is stored).
pub async fn apply(tx: &mut sqlx::SqliteConnection, session_id: &str, u: &c6_proto::MemoryUpdate) -> anyhow::Result<()> {
    if !matches!(u.op.as_str(), "remember" | "forget") || u.id.is_empty() {
        return Ok(());
    }
    // Incognito sessions have no durable row, even if an event reaches this path.
    let realm: Option<String> =
        sqlx::query_scalar("SELECT realm FROM sessions WHERE id = ?").bind(session_id).fetch_optional(&mut *tx).await?;
    let Some(realm) = realm else {
        return Ok(());
    };
    let current = stored(tx, &u.id).await?;
    // A rejected update is inert, rather than poisoning the reliable event
    // stream with an endless retry (or revealing a foreign note's existence).
    if current.as_ref().is_some_and(|r| r.get::<String, _>("realm") != realm || protected(r)) {
        return Ok(());
    }
    let by = format!("session:{session_id}");
    match u.op.as_str() {
        "remember" if !u.text.trim().is_empty() => {
            let scope = u.scope.trim();
            if scope.contains(char::is_whitespace) || scope.contains(',') {
                return Ok(());
            }
            // Ignore clashes with other collections too: record IDs are global.
            if current.is_none()
                && (u.id.starts_with("app:")
                    || sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM records WHERE id=?)")
                        .bind(&u.id)
                        .fetch_one(&mut *tx)
                        .await?)
            {
                return Ok(());
            }
            let text = u.text.trim();
            let mut bytes = text.len().min(MAX_TEXT);
            while !text.is_char_boundary(bytes) {
                bytes -= 1;
            }
            let mut m = current.as_ref().map(row).unwrap_or_default();
            m.id.clone_from(&u.id);
            m.scope = scope.to_owned();
            let text = text[..bytes].trim();
            if let Some(summary) = u.summary.as_deref().filter(|summary| valid_memory_summary(summary)) {
                m.summary = summary.trim().to_owned();
            } else if m.text != text || !valid_memory_summary(&m.summary) {
                // Treat an invalid direct wire preview like an absent one.
                // It must not poison event ingestion or keep a stale preview.
                m.summary.clear();
            }
            if !valid_topic(m.topic.trim()) {
                m.topic.clear();
            }
            m.text = text.to_owned();
            upsert(tx, m, current.as_ref(), Some(session_id), &realm, &by, Editor::Remember).await?;
            Ok(())
        }
        "forget" if current.is_some() => remove(tx, &u.id, &by).await,
        _ => Ok(()),
    }
}

/// The standards a watcher enforces for a session (docs/watchers.md §7):
/// notes of its realm whose `enforced_by` names the watcher and whose scope
/// is one of the session's labels (or none).
pub async fn enforced_by(st: &HeadState, realm: &str, watcher: &str, labels: &[String]) -> anyhow::Result<Vec<api::Memory>> {
    let rows = sqlx::query(
        "SELECT * FROM records WHERE collection = ? AND realm = ? AND json_extract(fields, '$.enforced_by') = ? ORDER BY updated_at DESC",
    )
    .bind(MEMORY)
    .bind(realm)
    .bind(watcher)
    .fetch_all(&st.store.pool)
    .await?;
    Ok(rows.iter().map(row).filter(|m| m.scope.is_empty() || api::labels::label_matches(&m.scope, labels)).collect())
}

#[cfg(test)]
mod trial_tests {
    use super::*;

    #[tokio::test]
    async fn missing_note_is_a_noop_for_editors_but_conflicts_for_trials() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let mut tx = head.state.store.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        remove(&mut tx, "missing-synthetic-note", "you").await.unwrap();
        let trial = crate::throughput::settings_guard::Trial {
            realm: crate::realms::HOME.into(),
            collection: MEMORY.into(),
            expected: Value::Null,
            decision: 1,
            applied_at: 42,
        };
        crate::throughput::settings_guard::TRIAL
            .scope(trial, async {
                let error = remove(&mut tx, "missing-synthetic-note", "you").await.unwrap_err();
                assert!(error.to_string().contains("no longer exists"));
            })
            .await;
        tx.rollback().await.unwrap();
        head.shutdown().await.unwrap();
    }
}

#[cfg(test)]
mod index_tests {
    use super::*;

    async fn snapshot(st: &HeadState) -> Vec<Value> {
        let row = st.store.session("session").await.unwrap().unwrap();
        let command = crate::sessions::refresh_spec(st, &row).await.unwrap().unwrap();
        let Some(c6_proto::session_command::Kind::RefreshSpec(spec)) = command.kind else { panic!("expected RefreshSpec") };
        serde_json::from_str(&spec.memories_json).unwrap()
    }

    #[tokio::test]
    async fn snapshot_carries_155_notes_with_max_length_bodies_for_the_preview_index() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let body = "\\\"".repeat(MAX_TEXT / 2);
        let summary = "Review the current production deployment. ".repeat(3);
        sqlx::query(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<155) \
             INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
             SELECT 'note-'||i,'home','memory',json_object('text', ?1, 'summary', ?2, 'topic', 'Operations'),1,'you','you',1,i FROM n",
        )
        .bind(&body)
        .bind(summary.trim())
        .execute(&st.store.pool)
        .await
        .unwrap();
        let notes = snapshot(st).await;
        assert_eq!(notes.len(), 155);
        for n in &notes {
            assert!(n.get("_memory_snapshot_omitted").is_none());
            assert_eq!(n["text"], body);
            assert_eq!(n["summary"], summary.trim());
            assert_eq!(n["topic"], "Operations");
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn large_snapshot_counts_topics_from_the_entire_eligible_set() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        sqlx::query(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<550) \
             INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
             SELECT 'topic-'||i,'home','memory',json_object('text', ?1, 'topic', CASE WHEN i = 550 THEN char(2) ELSE CASE WHEN i < 20 THEN ' oldest ' ELSE 'large' END END),1,'you','you',1,i FROM n",
        )
        .bind("x".repeat(1980)).execute(&st.store.pool).await.unwrap();
        let notes = snapshot(st).await;
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0]["_memory_snapshot_omitted"], 550);
        assert_eq!(notes[0]["_memory_snapshot_topics"], json!([{"topic":"large","count":530},{"topic":"oldest","count":19}]));
        assert_eq!(notes[0]["_memory_snapshot_other"], 1);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_uses_the_current_account_alias_not_a_label_or_previous_target() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        sqlx::query("INSERT INTO connections(id,name,kind,base_url,created_at) VALUES ('route','Alias','alias','',0),('other','Other account','openai_compat','',0)")
            .execute(&st.store.pool).await.unwrap();
        sqlx::query("INSERT INTO connection_aliases(alias_id,target_id,target_kind,switched_at) VALUES ('route','api','openai_compat',0)")
            .execute(&st.store.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE sessions SET connection_id='route', labels='[\"account:private\"]' WHERE id='session'")
            .execute(&st.store.pool)
            .await
            .unwrap();
        for id in ["route", "api", "other", "private"] {
            put(st, api::Memory { id: id.into(), text: id.into(), scope: format!("account:{id}"), ..Default::default() }, "home")
                .await
                .unwrap();
        }
        let ids = |notes: Vec<Value>| notes.iter().map(|m| m["id"].as_str().unwrap().to_owned()).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ids(snapshot(st).await), std::collections::BTreeSet::from(["api".to_owned(), "route".to_owned()]));
        crate::aliases::switch(&st.store, "route", "other", "you").await.unwrap();
        assert_eq!(ids(snapshot(st).await), std::collections::BTreeSet::from(["other".to_owned(), "route".to_owned()]));
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_cap_is_applied_after_scope_filtering() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        sqlx::query(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<501) \
             INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
             SELECT 'unrelated-'||i,'home','memory','{\"text\":\"unrelated\",\"scope\":\"unmatched\"}',1,'you','you',1,2 FROM n",
        )
        .execute(&st.store.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
             VALUES ('scoped','home','memory','{\"text\":\"matching\",\"scope\":\"repo:notes\"}',1,'you','you',1,1)",
        )
        .execute(&st.store.pool)
        .await
        .unwrap();
        let notes = snapshot(st).await;
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0]["id"], "scoped");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn first_spec_pull_waits_for_discovered_repo_and_uses_real_project_membership() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = c6_core::WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id=?, labels='[\"project:fake\",\"topology:fake\"]', status='starting' WHERE id='session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        for (id, scope) in [
            ("discovered", "repo:github.com/example"),
            ("wrong", "repo:github.com/other"),
            ("fake-project", "project:fake"),
            ("fake-topology", "topology:fake"),
        ] {
            put(st, api::Memory { id: id.into(), text: id.into(), scope: scope.into(), ..Default::default() }, "home").await.unwrap();
        }
        let pull = || c6_proto::SpecPull { session_id: "session".into(), ..Default::default() };
        let caps = vec![c6_proto::LAZY_SPECS_CAPABILITY.to_owned()];
        let early = crate::sessions::spec_reply(st, worker, &caps, pull()).await;
        assert!(!early.error.is_empty() && early.refresh.is_none(), "an early pull must not validate an incomplete identity");
        st.store
            .ingest(
                worker,
                "session",
                &[c6_proto::SessionEvent {
                    seq: 1,
                    ts_ms: 1,
                    kind: Some(c6_proto::session_event::Kind::Started(c6_proto::SessionStarted {
                        repo: "github.com/example/project".into(),
                        cwd: "/work".into(),
                        ..Default::default()
                    })),
                }],
            )
            .await
            .unwrap()
            .unwrap();
        let notes = snapshot(st).await;
        assert_eq!(notes.iter().map(|n| n["id"].as_str().unwrap()).collect::<Vec<_>>(), ["discovered"]);
        let actual = crate::sessions::spec_reply(st, worker, &caps, pull()).await;
        assert!(actual.error.is_empty() && actual.refresh.is_some(), "Started must unlock the first authoritative snapshot");
        sqlx::query(
            "INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
             VALUES ('fake','home','projects','{\"title\":\"Actual Project\",\"status\":\"active\",\"sessions\":[{\"session\":\"session\",\"by\":\"you\",\"at\":1}]}',1,'you','you',1,1)",
        ).execute(&st.store.pool).await.unwrap();
        let actual = snapshot(st).await;
        assert!(actual.iter().any(|n| n["id"] == "fake-project"), "actual membership admits the scoped note");
        assert!(!actual.iter().any(|n| n["id"] == "fake-topology"));
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn replay_spec_pull_gives_no_snapshot_and_does_not_bypass_started_or_ownership() {
        use prost::Message;

        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = c6_core::WorkerId::new();
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "replay worker",
                    hostname: "localhost",
                    os: "",
                    arch: "",
                    version: "",
                    cert_serial: "01",
                },
                "",
                1,
            )
            .await
            .unwrap();
        sqlx::query("UPDATE sessions SET worker_id=?, status='starting' WHERE id='session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        let pull = |id: &str, epoch: u64, imported: bool| {
            let mut bytes = c6_proto::SpecPull { session_id: id.into(), ownership_epoch: epoch, ..Default::default() }.encode_to_vec();
            if imported {
                // SpecPull tag 5: use wire bytes so this test builds before the fix.
                bytes.extend_from_slice(&[0x28, 1]);
            }
            c6_proto::SpecPull::decode(bytes.as_slice()).unwrap()
        };
        let caps = vec![c6_proto::LAZY_SPECS_CAPABILITY.to_owned()];
        let fresh = crate::sessions::spec_reply(st, worker, &caps, pull("local-child", 0, false)).await;
        assert!(!fresh.error.is_empty() && fresh.refresh.is_none(), "a fresh child must wait for its own Started projection");
        let pending = crate::sessions::spec_reply(st, worker, &caps, pull("session", 0, true)).await;
        assert!(!pending.error.is_empty() && pending.refresh.is_none(), "replay cannot bypass the owned pending row fence");
        let wrong_epoch = crate::sessions::spec_reply(st, worker, &caps, pull("local-child", 1, true)).await;
        assert!(!wrong_epoch.error.is_empty(), "only detached legacy epoch-zero replay is eligible");
        let unregistered = crate::sessions::spec_reply(st, c6_core::WorkerId::new(), &caps, pull("local-child", 0, true)).await;
        assert!(!unregistered.error.is_empty(), "replay fallback requires an enrolled worker");
        let replay = crate::sessions::spec_reply(st, worker, &caps, pull("local-child", 0, true)).await;
        assert!(replay.error.is_empty() && replay.refresh.is_none() && replay.digest.is_empty(), "detached replay must not get a snapshot");
        assert!(visible_for_session(st, "local-child").await.is_err(), "replay does not authorize live memory");

        for id in ["session", "local-child"] {
            st.store
                .ingest(
                    worker,
                    id,
                    &[c6_proto::SessionEvent {
                        seq: 1,
                        ts_ms: 1,
                        kind: Some(c6_proto::session_event::Kind::Started(c6_proto::SessionStarted {
                            parent_session_id: if id == "local-child" { "session".into() } else { String::new() },
                            repo: format!("github.com/example/{id}"),
                            cwd: "/work".into(),
                            ..Default::default()
                        })),
                    }],
                )
                .await
                .unwrap()
                .unwrap();
            put(
                st,
                api::Memory { id: id.into(), text: id.into(), scope: format!("repo:github.com/example/{id}"), ..Default::default() },
                "home",
            )
            .await
            .unwrap();
        }
        let foreign = crate::sessions::spec_reply(st, c6_core::WorkerId::new(), &caps, pull("local-child", 0, true)).await;
        assert!(foreign.refresh.is_none() && foreign.digest.is_empty(), "a replay hint cannot grant access to a foreign row");
        let started = crate::sessions::spec_reply(st, worker, &caps, pull("local-child", 0, false)).await;
        assert!(started.error.is_empty() && !started.digest.is_empty());
        let Some(c6_proto::session_command::Kind::RefreshSpec(spec)) = started.refresh.and_then(|cmd| cmd.kind) else {
            panic!("expected the child's authoritative snapshot");
        };
        let notes: Vec<Value> = serde_json::from_str(&spec.memories_json).unwrap();
        assert_eq!(notes.iter().map(|n| n["id"].as_str().unwrap()).collect::<Vec<_>>(), ["local-child"]);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn session_memory_events_cannot_replace_or_forget_foreign_notes() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        for realm in [crate::realms::HOME, crate::realms::ROOT, "private"] {
            put(st, api::Memory { id: format!("{realm}-note"), text: realm.into(), ..Default::default() }, realm).await.unwrap();
        }
        let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        for (id, op) in [("root-note", "remember"), ("private-note", "forget"), ("home-note", "remember")] {
            apply(
                &mut tx,
                "session",
                &c6_proto::MemoryUpdate { id: id.into(), op: op.into(), text: "edited".into(), ..Default::default() },
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
        let notes = list(st, &Caller::root()).await.unwrap();
        for (id, expected) in [("root-note", "root"), ("private-note", "private"), ("home-note", "edited")] {
            assert_eq!(notes.iter().find(|m| m.id == id).map(|m| m.text.as_str()), Some(expected), "{id}");
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn authored_memory_summary_wire_refresh_and_invalid_data_are_backward_compatible() {
        use prost::Message;

        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        for (body, summary, expected) in [
            ("initial", Some("rule"), "rule"),
            ("changed, intentionally refreshed", Some("rule"), "rule"),
            ("changed, intentionally refreshed", None, "rule"),
            ("changed again without summary", None, ""),
            ("changed again without summary", Some("new rule"), "new rule"),
            ("changed with invalid preview", Some("bad\nrule"), ""),
            ("changed with invalid preview", Some("good"), "good"),
            ("changed with invalid preview", Some(""), ""),
        ] {
            let mut wire = c6_proto::MemoryUpdate { op: "remember".into(), id: "authored".into(), text: body.into(), ..Default::default() }
                .encode_to_vec();
            // Encode optional summary as raw field 5 so test-only still
            // compiles against the baseline generated struct. All fixtures
            // are shorter than a one-byte protobuf length prefix.
            if let Some(s) = summary {
                wire.extend([0x2a, s.len() as u8]);
                wire.extend(s.as_bytes());
            }
            let update = c6_proto::MemoryUpdate::decode(wire.as_slice()).unwrap();
            apply(&mut tx, "session", &update).await.unwrap();
            let fields: String = sqlx::query_scalar("SELECT fields FROM records WHERE id='authored'").fetch_one(&mut *tx).await.unwrap();
            let value: Value = serde_json::from_str(&fields).unwrap();
            assert_eq!(value["text"], body);
            assert_eq!(value["summary"].as_str().unwrap_or_default(), expected, "{body}");
        }
        tx.commit().await.unwrap();
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn root_publication_requires_the_user_and_preserves_private_legacy_notes() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        put(st, api::Memory { id: "legacy".into(), text: "private legacy root note".into(), ..Default::default() }, "root").await.unwrap();
        // An internal/no-browser caller may propose but cannot approve. The proposal reviews an exact copy.
        let base = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
        let client = reqwest::Client::new();
        let proposed = client.post(format!("{base}/memory-root-proposals")).json(&json!({"id":"legacy"})).send().await.unwrap();
        assert!(proposed.status().is_success(), "{}", proposed.text().await.unwrap());
        let decision: Value = proposed.json().await.unwrap();
        let answer = format!("{base}/decisions/{}/answer", decision["id"]);
        let approval = json!({"option":"Publish globally"});
        let rejected = client.post(&answer).json(&approval).send().await.unwrap();
        assert_eq!(rejected.status(), 403, "{}", rejected.text().await.unwrap());
        assert_eq!(list(st, &Caller::in_realm("root")).await.unwrap().len(), 1);
        let approved = client.post(&answer).header("x-c6-realm", "admin").json(&approval).send().await.unwrap();
        assert!(approved.status().is_success(), "{}", approved.text().await.unwrap());
        let globals = list(st, &Caller::in_realm("root")).await.unwrap();
        let global = globals.iter().find(|m| m.id != "legacy").unwrap();
        put(st, api::Memory { id: "local-duplicate".into(), text: global.text.clone(), ..Default::default() }, "home").await.unwrap();
        let visible = snapshot(st).await;
        assert!(visible.iter().any(|m| m["id"].as_str() == Some(&global.id)));
        assert!(visible.iter().any(|m| m["id"] == "local-duplicate"));
        assert!(!visible.iter().any(|m| m["id"] == "legacy"));
        let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        apply(&mut tx, "session", &c6_proto::MemoryUpdate { id: global.id.clone(), op: "forget".into(), ..Default::default() })
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let fields: Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT fields FROM records WHERE id=?")
                .bind(&global.id)
                .fetch_one(&st.store.pool)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(fields["root_approved"], true);
        let legacy: String = sqlx::query_scalar("SELECT fields FROM records WHERE id='legacy'").fetch_one(&st.store.pool).await.unwrap();
        assert!(serde_json::from_str::<Value>(&legacy).unwrap().get("root_approved").is_none());
        let global_url = format!("{base}/memories/{}", global.id);
        let edit =
            client.put(&global_url).header("x-c6-realm", "admin").json(&json!({"text":"unapproved replacement"})).send().await.unwrap();
        assert_eq!(edit.status(), 403);
        assert!(edit.text().await.unwrap().contains("revoke this copy"));
        assert!(snapshot(st).await.iter().any(|m| m["id"] == global.id && m["text"] == global.text));
        let revoke = client.delete(&global_url).header("x-c6-realm", "admin").send().await.unwrap();
        assert_eq!(revoke.status(), 204);
        assert!(!snapshot(st).await.iter().any(|m| m["id"] == global.id));
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn summaries_use_the_single_line_240_byte_preview_limit() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let base = format!("http://127.0.0.1:{}/api/v1/memories", head.ui_addrs[0].port());
        let client = reqwest::Client::new();
        for (summary, status) in [("é".repeat(121), 400_u16), ("a\nb".into(), 400), ("é".repeat(120), 200)] {
            let response =
                client.post(&base).header("x-c6-realm", "home").json(&json!({"text":"body","summary":summary})).send().await.unwrap();
            assert_eq!(response.status(), status, "{}", response.text().await.unwrap());
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn browser_pins_enforce_exact_utf8_budget_and_clear_stale_summary() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let base = format!("http://127.0.0.1:{}/api/v1/memories", head.ui_addrs[0].port());
        let client = reqwest::Client::new();
        let forged = client.post(&base).json(&json!({"text":"injected pin","always":true,"root_approved":true})).send().await.unwrap();
        assert_eq!(forged.status(), 403, "{}", forged.text().await.unwrap());
        let mut notes = Vec::new();
        for size in [990, 986] {
            let response = client
                .post(&base)
                .header("x-c6-realm", "home")
                .json(&json!({"text":"é".repeat(size), "always":true, "summary":"reviewed", "topic":"pager", "root_approved":true}))
                .send()
                .await
                .unwrap();
            assert!(response.status().is_success(), "{}", response.text().await.unwrap());
            let note: Value = response.json().await.unwrap();
            assert_eq!(note["always"], true);
            assert_eq!(note["topic"], "pager");
            assert!(note.get("root_approved").is_none());
            notes.push(note);
        }
        let url = format!("{base}/{}", notes[1]["id"].as_str().unwrap());
        let mut edit = notes.pop().unwrap();
        edit["text"] = json!("é".repeat(987));
        let overflow = client.put(&url).header("x-c6-realm", "home").json(&edit).send().await.unwrap();
        assert_eq!(overflow.status(), 400);
        let reason = overflow.text().await.unwrap();
        assert!(reason.contains("4000") && reason.contains("home") && reason.contains("4002"), "{reason}");
        edit["text"] = json!("changed");
        let updated: Value = client.put(&url).header("x-c6-realm", "home").json(&edit).send().await.unwrap().json().await.unwrap();
        assert_eq!(updated["text"], "changed");
        assert!(updated["summary"].as_str().unwrap_or_default().is_empty());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn publishing_a_root_pin_checks_the_local_and_root_union() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let base = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
        let client = reqwest::Client::new();
        let note = client
            .post(format!("{base}/memories"))
            .header("x-c6-realm", "home")
            .json(&json!({"text":"é".repeat(990),"always":true}))
            .send()
            .await
            .unwrap();
        assert!(note.status().is_success(), "{}", note.text().await.unwrap());
        let source: Value = note.json().await.unwrap();
        let proposal = client
            .post(format!("{base}/memory-root-proposals"))
            .header("x-c6-realm", "home")
            .json(&json!({"id":source["id"]}))
            .send()
            .await
            .unwrap();
        assert!(proposal.status().is_success(), "{}", proposal.text().await.unwrap());
        let proposal: Value = proposal.json().await.unwrap();
        let response = client
            .post(format!("{base}/decisions/{}/answer", proposal["id"]))
            .header("x-c6-realm", "admin")
            .json(&json!({"option":"Publish globally"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        let error = response.text().await.unwrap();
        assert!(error.contains("home") && error.contains("2004 local + 2004 approved root"), "{error}");
        let roots = list(&head.state, &Caller::in_realm("root")).await.unwrap();
        assert!(roots.is_empty(), "failed publication must not leave the note behind");
        head.shutdown().await.unwrap();
    }
}
