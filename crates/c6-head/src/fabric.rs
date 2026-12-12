//! Calls nodes make to the head (`HeadCall`), by role. Workers reach the
//! memex through here, with their session's scope stamped on by the head;
//! the memex asks for its settings and to notify you.

use c6_api::machines::MachineBuildFolder;
use c6_core::WorkerId;
use serde_json::{Value, json};

use crate::{HeadState, bad_request};

/// What a session's tools may ask the memex.
const SESSION_METHODS: [&str; 30] = [
    "memex.search",
    // Claims (docs/apps.md §9): owned by the session's app, or the realm.
    "memex.claims.add",
    "memex.claims.retract",
    "memex.claims.list",
    "memex.things.create",
    // Environment knowledge.
    "memex.knowledge.record",
    "memex.knowledge.verify",
    "memex.knowledge.set",
    "memex.knowledge.list",
    "memex.knowledge.page",
    "memex.get",
    "memex.related",
    "memex.note",
    "memex.timeline",
    "memex.trail_append",
    "memex.trail",
    // Mail and calendars: within the session's scope (email, event).
    // What people need from you (docs/brief.md §5).
    "memex.requests.list",
    // A reply box's draft, which the session replaces (docs/conversations.md §3).
    "memex.drafts.get",
    "memex.drafts.set",
    "memex.chat.messages",
    "memex.chat.thread",
    "memex.chat.post",
    "memex.mail.threads",
    "memex.mail.thread",
    "memex.mail.draft",
    "memex.mail.send",
    "memex.calendar.events",
    "memex.calendar.busy",
    "memex.calendar.create",
    "memex.calendar.rsvp",
];

/// What the memex asks of the head (docs/memex.md §2.4): its settings,
/// events for triggers, decisions, notifications.
pub async fn memex_call(st: &HeadState, method: &str, params: Value) -> anyhow::Result<Value> {
    match method {
        "config.get" => crate::memex::config(st).await,
        "event" => {
            let kind = params["type"].as_str().unwrap_or_default().to_owned();
            let realm = params["realm"].as_str().unwrap_or(crate::realms::HOME).to_owned();
            crate::triggers::on_memex_event(st, &realm, &kind, &params["data"]).await;
            crate::work::on_memex_event(st, &realm, &kind, &params["data"]).await;
            // Realms granted reads of that knowledge hear it too.
            let item_kind = match kind.as_str() {
                "mail.received" => "email",
                other => other.split('.').next().unwrap_or(other),
            };
            for (grant, to) in crate::grants::memex_readers(st, &realm, item_kind).await {
                crate::grants::log_memex_read(st, &grant, "memex event", &kind).await;
                crate::triggers::on_memex_event(st, &to, &kind, &params["data"]).await;
            }
            Ok(json!({}))
        }
        // An app's operation, for the knowledge store's mail, calendar and
        // contacts: what the account's app does (docs/knowledge.md §6).
        "app.call" => {
            let s = |k: &str| params[k].as_str().unwrap_or_default().to_owned();
            let realm = params["realm"].as_str().unwrap_or(crate::realms::HOME).to_owned();
            let by = params["by"].as_str().filter(|b| !b.is_empty()).unwrap_or("you");
            crate::operations::call(st, &realm, &s("app"), &s("operation"), &params["input"], by).await
        }
        // A disputed fact, for you to settle.
        "todo.add" => {
            // From the memex, about one realm's knowledge.
            let realm = params["realm"].as_str().unwrap_or(crate::realms::HOME).to_owned();
            let d: c6_api::DecisionIn = serde_json::from_value(params).map_err(|e| bad_request(format!("{e}")))?;
            Ok(json!({"id": crate::decisions::open(st, &d, &realm, "").await?.id}))
        }
        "notify" => {
            let s = |k: &str| params[k].as_str().unwrap_or_default().to_owned();
            st.notifier.send(crate::notify::Note {
                event: "notice",
                title: s("title"),
                message: s("message"),
                priority: if s("priority") == "high" { "high" } else { "normal" },
                labels: vec!["memex".into()],
                path: params["path"].as_str().filter(|p| p.starts_with('/')).map(str::to_owned),
                ..Default::default()
            });
            Ok(json!({}))
        }
        other => Err(bad_request(format!("the memex may not call {other}"))),
    }
}

/// The item kinds a session's knowledge calls may see: what its labels'
/// memex scopes allow, or for an app's session what its install approved
/// (docs/apps.md §5.2).
pub async fn session_scope(st: &HeadState, session: &crate::store::SessionRow) -> anyhow::Result<Vec<String>> {
    // The first prompt is resolved before its session is inserted. Its row
    // already names the app: a database lookup by session id would miss it
    // and give that first input the realm's broader knowledge scope.
    if !session.instance.is_empty()
        && let Some(i) = crate::instances::get(&st.store.pool, &session.realm, &session.instance).await?
    {
        return Ok(crate::instances::approved_reads(&st.store.pool, i.id).await?.items.kinds);
    }
    Ok(crate::memex::scope_for(st, &session.realm, &session.all_labels()).await)
}

fn memory_not_found() -> anyhow::Error {
    crate::not_found("memory note not found")
}

fn memory_excerpt(value: &str, bytes: usize) -> &str {
    &value[..value.floor_char_boundary(bytes.min(value.len()))]
}

async fn memory_open(st: &HeadState, session: &str, params: &Value) -> anyhow::Result<Value> {
    let id = params["id"].as_str().filter(|id| !id.is_empty()).ok_or_else(|| bad_request("id is required"))?;
    let note = crate::memory::visible_for_session(st, session).await?.into_iter().find(|n| n.id == id).ok_or_else(memory_not_found)?;
    // Check access before checking the offset against the text. A forged
    // offset must not let a caller distinguish a hidden note from a missing one.
    let invalid_offset = || bad_request("offset must be a UTF-8 byte boundary within the note; use the returned next_offset");
    let offset = match &params["offset"] {
        Value::Null => 0,
        value => value.as_u64().and_then(|n| usize::try_from(n).ok()).ok_or_else(invalid_offset)?,
    };
    let remaining = note.text.get(offset..).ok_or_else(invalid_offset)?;
    // Authored notes usually fit in full. Read even a very large legacy
    // or substituted package body in bounded, resumable UTF-8 chunks.
    let text = memory_excerpt(remaining, 8 * 1024);
    let next_offset = (text.len() < remaining.len()).then_some(offset + text.len());
    Ok(json!({
        "id": note.id, "scope": memory_excerpt(&note.scope, 256), "topic": memory_excerpt(&note.topic, 256),
        "summary": memory_excerpt(&note.summary, 600), "text": text, "next_offset": next_offset
    }))
}

async fn memory_search(st: &HeadState, session: &str, params: Value) -> anyhow::Result<Value> {
    #[derive(serde::Deserialize)]
    struct Search {
        query: Option<String>,
        topic: Option<String>,
        offset: Option<usize>,
    }
    const PAGE_SIZE: usize = 10;
    let input: Search =
        serde_json::from_value(params).map_err(|_| bad_request("query and topic must be strings and offset a non-negative integer"))?;
    let query = input.query.unwrap_or_default();
    if query.len() > 512 || input.topic.as_ref().is_some_and(|t| t.len() > 256) {
        return Err(bad_request("query or topic is too long"));
    }
    let query = query.to_lowercase();
    let words: Vec<_> = query.split_whitespace().collect();
    let offset = input.offset.unwrap_or(0);

    // The selector orders all eligible notes deterministically. Page after
    // visibility and query filtering; never take the prompt snapshot's cap.
    let notes = crate::memory::visible_for_session(st, session).await?;
    let mut matching = notes
        .into_iter()
        .filter(|n| {
            if input.topic.as_deref().is_some_and(|topic| n.topic != topic) {
                return false;
            }
            if words.is_empty() {
                return true;
            }
            let fields = [&n.text, &n.summary, &n.topic, &n.scope].map(|field| field.to_lowercase());
            words.iter().all(|word| fields.iter().any(|field| field.contains(*word)))
        })
        .skip(offset);
    let notes: Vec<_> = matching
        .by_ref()
        .take(PAGE_SIZE)
        .map(|n| {
            let preview = if n.summary.is_empty() { &n.text } else { &n.summary };
            json!({"id":n.id, "scope":memory_excerpt(&n.scope, 256), "topic":memory_excerpt(&n.topic, 256),
            "preview":memory_excerpt(preview, 240)})
        })
        .collect();
    let next_offset = matching.next().and_then(|_| offset.checked_add(notes.len()));
    Ok(json!({"notes":notes, "next_offset":next_offset}))
}

pub async fn handle(st: &HeadState, from: WorkerId, method: &str, mut params: Value) -> anyhow::Result<Value> {
    let role = st.registry.get(from).map(|l| l.role).unwrap_or_default();
    if role == "memex" {
        return memex_call(st, method, params).await;
    }
    // Sessions this worker imports from Claude Code and Codex (docs/imports.md).
    match method {
        "disk.pressure" => return disk_pressure(st, from, &params).await,
        "resource_guardian.pressure" => return resource_guardian_pressure(st, from, &params).await,
        "build_folders.context" => return build_folder_context(st, from, &params).await,
        "build_folders.cleaned" => return build_folders_cleaned(st, from, &params).await,
        "build_folders.cleanup_card" => return build_folder_cleanup_card(st, from, &params).await,
        "quotas.codex.config" => return crate::quotas::codex_config(st, from).await,
        "quotas.codex.report" => {
            crate::quotas::from_codex(st, from, serde_json::from_value(params)?).await?;
            return Ok(json!({}));
        }
        "imports.config" => return crate::imports::config(st, from).await,
        // How its update goes (docs/updates.md §5).
        "update.status" => return crate::updates::worker_status(st, from, &params).await,
        "imports.status" => return crate::imports::status(st, from, params["id"].as_str().unwrap_or_default()).await,
        "imports.append" => return crate::imports::append(st, from, &params).await,
        _ => {}
    }
    // Action items and the API reference, for one of this worker's sessions.
    if let Some(what) = method.strip_prefix("session.") {
        let memory_read = matches!(what, "memory_open" | "memory_search");
        let session_id = params["session_id"]
            .as_str()
            .ok_or_else(|| if memory_read { memory_not_found() } else { bad_request("session_id is required") })?
            .to_owned();
        let session = st
            .store
            .session(&session_id)
            .await?
            .ok_or_else(|| if memory_read { memory_not_found() } else { bad_request("no such session") })?;
        if what == "recovery_status" {
            return crate::sessions::report_recovery(st, from, &session, &params).await;
        }
        if session.worker_id != from.to_string() {
            return Err(if memory_read { memory_not_found() } else { bad_request("that session is not on this worker") });
        }
        let private = session.incognito || session.parent_id.as_deref().is_some_and(|id| st.store.is_incognito(id));
        if private && !incognito_session_call(what, &params) {
            return Err(crate::forbidden("this tool is unavailable in incognito because it may persist or disclose session data"));
        }
        // Memory uses the actual session, even for a delegated child. Its
        // realm, application, and scope are resolved by the same head
        // selector as the prompt, never from request fields.
        match what {
            "memory_open" => return memory_open(st, &session.id, &params).await,
            "memory_search" => return memory_search(st, &session.id, params).await,
            _ => {}
        }
        // Its own remote subagents (docs/remote-subagents.md).
        if let Some(what) = what.strip_prefix("subagent_") {
            return crate::remote::for_session(st, &session, what, &params).await;
        }
        // A side chat or subagent works for its parent's conversation.
        let target = session.parent_id.clone().unwrap_or(session_id);
        return match what {
            "batches" => crate::batches::for_session(st, from, &session, &params).await,
            "capability" => crate::project_contract::capability(st, &session, &params).await,
            "contract_failure" => crate::project_contract::failure(st, &session, &params).await,
            "updates" => match (params.get("every_minutes"), params.get("off")) {
                (None, Some(Value::Bool(true))) => {
                    crate::status_updates::clear(st, &session.id).await?;
                    Ok(Value::Null)
                }
                (Some(value), None) => {
                    let minutes = value.as_u64().and_then(|n| u32::try_from(n).ok()).ok_or_else(|| bad_request("invalid interval"))?;
                    Ok(serde_json::to_value(crate::status_updates::set(st, &session.id, minutes).await?)?)
                }
                _ => Err(bad_request("supply every_minutes or off: true")),
            },
            "cache_lifetime" => Ok(serde_json::to_value(crate::cache_lifetime::for_session(st, &session, &params).await?)?),
            "decision" if !params["push_approval"].is_null() => {
                crate::decisions::push_approval(st, &session, &params["push_approval"]).await
            }
            "decision" | "decision_withdraw" => crate::decisions::from_session(st, &session.id, what, &params).await,
            "todo" | "todo_resolve" => crate::decisions::from_session(st, &target, what, &params).await,
            // Task cards (docs/task-cards.md).
            "task_propose" | "task_withdraw" => crate::decisions::task_card(st, &target, what, &params).await,
            // The API reference, for agents writing integrations.
            "api" => {
                let urls = crate::notify::api_urls(st).await;
                let text = crate::catalog::reference(params["query"].as_str().unwrap_or(""), params["op"].as_str().unwrap_or(""), &urls)
                    .map_err(bad_request)?;
                Ok(json!({"text": text}))
            }
            // Kits the session's realm may use (docs/packages.md §5).
            "kits" | "kit_spec" => {
                let realm = crate::realms::of_session(st, &target).await?.unwrap_or_else(|| crate::realms::HOME.to_owned());
                if what == "kits" {
                    crate::packages::kits_text(st, &realm).await
                } else {
                    crate::packages::kit_spec(st, &realm, params["kit"].as_str().unwrap_or_default()).await
                }
            }
            // A template, in the session's realm or one whose app exports it
            // to this one (docs/packages.md §6).
            "template_start" => {
                if crate::sessions::session_requires_topology(st, &session.id).await? {
                    return Err(crate::forbidden("topology sessions cannot use standalone template_start"));
                }
                let own = if session.incognito {
                    session.realm.clone()
                } else {
                    crate::realms::of_session(st, &target).await?.unwrap_or_else(|| crate::realms::HOME.to_owned())
                };
                let realm = params["realm"].as_str().filter(|r| !r.is_empty()).unwrap_or(&own).to_owned();
                let template = params["template"].as_str().unwrap_or_default();
                if realm != own
                    && (session.incognito || !crate::grants::may_start(st, &realm, &own, template, &format!("session:{target}")).await)
                {
                    return Err(bad_request(format!("realm {own} may not start {realm}'s template {template:?}; no grant allows it")));
                }
                let run = crate::templates::run_for_session(
                    st,
                    template,
                    params["input"].as_str().unwrap_or_default(),
                    &[format!("started-by:{target}")],
                    &realm,
                    &session,
                )
                .await?;
                Ok(
                    json!({"run_id": run.run_id, "realm": realm, "sessions": run.sessions.iter().map(|s| &s.id).collect::<Vec<_>>(), "errors": run.errors}),
                )
            }
            // An app's operation (docs/apps.md §7).
            "app_call" => crate::operations::for_session(st, &target, &params).await,
            // Series, in the session's realm (docs/os.md §4.4).
            "series_record" | "series_query" => {
                let realm = crate::realms::of_session(st, &target).await?.unwrap_or_else(|| crate::realms::HOME.to_owned());
                crate::series::for_session(st, &realm, &target, what, &params).await
            }
            // Asking for another realm's data (docs/os.md §3.7).
            "grant_request" => {
                let realm = crate::realms::of_session(st, &target).await?.unwrap_or_else(|| crate::realms::HOME.to_owned());
                crate::grants::request(st, &target, &realm, &params).await
            }
            // Proposing a record or fact for commons (docs/os.md §3.3).
            "commons_publish" => {
                let realm = crate::realms::of_session(st, &target).await?.unwrap_or_else(|| crate::realms::HOME.to_owned());
                crate::commons::from_session(st, &target, &realm, &params).await
            }
            "openapi" => Ok(crate::catalog::openapi(&crate::notify::api_urls(st).await)),
            // Messages to other sessions in its realm (docs/background.md §6),
            // from the session that calls (a subagent's calls come as its
            // top-level session's).
            "message" => crate::sessions::message_from(st, &session, &params).await,
            "sessions" => crate::sessions::sessions_for(st, &session, &params).await,
            // The work it belongs to (docs/work.md §4).
            "work" => crate::work::for_session(st, &target, &params).await,
            // Anything you can do, by your rule for agents (docs/agent-actions.md).
            "op" => crate::agent_ops::for_session(st, if session.incognito { &session.id } else { &target }, &params).await,
            // Documents (docs/docs.md §9).
            "doc" => match params["action"].as_str().unwrap_or("") {
                "archive" | "unarchive" | "archive_many" => crate::docs::archive::for_session(st, &target, &params).await,
                _ => crate::docs::session::for_session(st, &target, &params).await,
            },
            // The guard watcher judges a call a policy matched (docs/watchers.md §5.6).
            "guard" => {
                let row = st.store.session(&target).await?.ok_or_else(|| bad_request("no such session"))?;
                let why =
                    crate::watchers::guard(st, &row, params["tool"].as_str().unwrap_or(""), params["input"].as_str().unwrap_or("")).await?;
                Ok(json!({"risky": why.is_some(), "why": why.unwrap_or_default()}))
            }
            // Collections, in the session's realm (docs/os.md §4.1).
            "collections" | "records_query" | "records_get" | "records_put" | "records_delete" => {
                let realm = crate::realms::of_session(st, &target).await?.unwrap_or_else(|| crate::realms::HOME.to_owned());
                crate::collections::for_session(st, &realm, &target, what, &params).await
            }
            other => Err(bad_request(format!("a worker may not call session.{other}"))),
        };
    }
    if !SESSION_METHODS.contains(&method) {
        return Err(bad_request(format!("a worker may not call {method}")));
    }
    // On behalf of one of this worker's sessions, which decides the scope.
    let session_id = params["session_id"].as_str().ok_or_else(|| bad_request("session_id is required"))?.to_owned();
    let session = st.store.session(&session_id).await?.ok_or_else(|| bad_request("no such session"))?;
    if session.worker_id != from.to_string() {
        return Err(bad_request("that session is not on this worker"));
    }
    let private = session.incognito || session.parent_id.as_deref().is_some_and(|id| st.store.is_incognito(id));
    if private && !incognito_memex_read(method) {
        return Err(crate::forbidden("this tool is unavailable in incognito because it may persist or disclose session data"));
    }
    let labels = session.all_labels();
    params["scope"] = json!(session_scope(st, &session).await?);
    params["made_by"] = json!(format!("session:{session_id}"));
    let owner = crate::claims::owner_of_session(st, &session_id).await;
    if method.starts_with("memex.claims.") || method == "memex.things.create" {
        return crate::claims::call(st, &session.realm, method, params, &owner, &format!("session:{session_id}")).await;
    }
    params["owner"] = json!(owner);
    if method == "memex.note" && params["labels"].as_array().is_none_or(|a| a.is_empty()) {
        params["labels"] = json!(labels.into_iter().filter(|l| !l.starts_with("model:")).collect::<Vec<_>>());
    }
    // Cross-realm forwarding records grant use (including search text).
    // Private reads stay in their realm and omit the private session ID.
    if private {
        let fields = params.as_object_mut().unwrap();
        fields.remove("made_by");
        fields.remove("session_id");
        return crate::memex::call_in(st, &session.realm, method, params).await;
    }
    let by = format!("session:{session_id}");
    // Another realm's operation, through a grant (docs/os.md §3.7): it runs
    // there, as that realm (mail drafted through home's accounts).
    if let Some(owner) = crate::grants::caller_of(st, &session.realm, method, &by).await {
        if let Some(kinds) = params["scope"].as_array_mut() {
            kinds.extend([json!("email"), json!("event")]);
        }
        return crate::memex::call_in(st, &owner, method, params).await;
    }
    match method {
        "memex.search" => search_granted(st, &session.realm, &by, params).await,
        "memex.get" => get_granted(st, &session.realm, &by, params).await,
        _ => crate::memex::call_in(st, &session.realm, method, params).await,
    }
}

/// An allowlist protects new session tool methods by default. Catalog calls
/// have their own effect check; direct put/write routes never run here.
fn incognito_session_call(method: &str, params: &Value) -> bool {
    match method {
        "decision" => params["push_approval"].is_null(),
        "memory_open" | "memory_search" | "api" | "openapi" | "decision_withdraw" | "op" | "sessions" | "kits" | "kit_spec"
        | "collections" | "records_query" | "records_get" | "series_query" | "template_start" | "subagent_start" | "subagent_continue"
        | "subagent_message" | "subagent_interrupt" | "subagent_state" | "subagent_peek" => true,
        _ => false,
    }
}

fn incognito_memex_read(method: &str) -> bool {
    matches!(
        method,
        "memex.search"
            | "memex.get"
            | "memex.related"
            | "memex.timeline"
            | "memex.trail"
            | "memex.claims.list"
            | "memex.knowledge.list"
            | "memex.knowledge.page"
            | "memex.requests.list"
            | "memex.drafts.get"
            | "memex.chat.messages"
            | "memex.chat.thread"
            | "memex.mail.threads"
            | "memex.mail.thread"
            | "memex.calendar.events"
            | "memex.calendar.busy"
    )
}

/// The worker owns threshold transitions and hysteresis; the head routes only
/// active transitions through the existing user notification channels.
async fn disk_pressure(st: &HeadState, from: WorkerId, params: &Value) -> anyhow::Result<Value> {
    let worker = st.store.worker(from).await?.filter(|w| w.revoked_at.is_none()).ok_or_else(|| bad_request("unknown or revoked worker"))?;
    if st.registry.get(from).is_none() {
        return Err(bad_request("disk pressure must come from a connected worker"));
    }
    let active = params["active"].as_bool().ok_or_else(|| bad_request("active must be a boolean"))?;
    let mount = params["mount"].as_str().filter(|s| !s.is_empty() && s.len() <= 4096).ok_or_else(|| bad_request("mount is required"))?;
    let free = params["free_bytes"].as_u64().ok_or_else(|| bad_request("free_bytes is required"))?;
    let total =
        params["total_bytes"].as_u64().filter(|total| *total > 0 && free <= *total).ok_or_else(|| bad_request("invalid total_bytes"))?;
    if active {
        st.notifier.send(crate::notify::Note {
            event: "failed",
            title: format!("Low disk space on {}", worker.name),
            message: format!("Mount {mount} on {}: {free} bytes free of {total} bytes. Sessions wait for disk space and recover automatically if the disk fills.", worker.name),
            priority: "high",
            labels: serde_json::from_str(&worker.labels).unwrap_or_default(),
            ..Default::default()
        });
    }
    Ok(Value::Null)
}

async fn build_folder_context(st: &HeadState, from: WorkerId, params: &Value) -> anyhow::Result<Value> {
    use sqlx::Row;
    require_build_folder_worker(st, from).await?;
    let ids: Vec<String> = serde_json::from_value(params["session_ids"].clone())?;
    if ids.len() > 512 || ids.iter().any(|id| id.is_empty() || id.len() > 128) {
        return Err(bad_request("invalid build folder session ids"));
    }
    // A build-folder reference belongs to the conversation, even when its
    // child was placed on a different worker or has a legacy archive flag.
    let rows = sqlx::query(concat!(
        "WITH RECURSIVE owners(requested, id, parent_id, realm, archived, archived_at_ms) AS (\
             SELECT id, id, parent_id, realm, archived, archived_at_ms FROM sessions \
             WHERE worker_id = ? AND id IN (SELECT value FROM json_each(?)) \
             UNION SELECT o.requested, s.id, s.parent_id, s.realm, s.archived, s.archived_at_ms \
             FROM owners o JOIN sessions s ON s.id = o.parent_id AND s.realm = o.realm\
         ) SELECT requested AS id, archived, archived_at_ms FROM owners WHERE ",
        crate::store::user_session_sql!(),
    ))
    .bind(from.to_string())
    .bind(serde_json::to_string(&ids)?)
    .fetch_all(&st.store.pool)
    .await?;
    let sessions: Vec<_> = ids
        .into_iter()
        .map(|id| {
            // Null means a verified unarchived local owner. An unavailable
            // owner is not actionable, and its archive age is unknown: use a
            // future timestamp so neither waking nor automatic cleanup is safe.
            let archived = match rows.iter().find(|row| row.get::<String, _>("id") == id) {
                Some(row) if row.get::<i64, _>("archived") == 0 => None,
                Some(row) => Some(row.get::<Option<i64>, _>("archived_at_ms").unwrap_or(i64::MAX)),
                None => Some(i64::MAX),
            };
            json!({"session_id": id, "archived_at_ms": archived})
        })
        .collect();
    Ok(json!({"sessions": sessions}))
}

async fn require_build_folder_worker(st: &HeadState, from: WorkerId) -> anyhow::Result<crate::store::WorkerRow> {
    let worker = st.store.worker(from).await?.filter(|w| w.revoked_at.is_none()).ok_or_else(|| bad_request("unknown or revoked worker"))?;
    if !st.registry.get(from).is_some_and(|live| live.role == "worker") {
        return Err(bad_request("build folder reports require a connected worker"));
    }
    Ok(worker)
}

async fn build_folders_cleaned(st: &HeadState, from: WorkerId, params: &Value) -> anyhow::Result<Value> {
    let worker = require_build_folder_worker(st, from).await?;
    let message = params["message"]
        .as_str()
        .filter(|m| !m.is_empty() && m.len() <= 4096)
        .ok_or_else(|| bad_request("cleanup message is required"))?;
    st.notifier.send(crate::notify::Note {
        event: "notice",
        title: format!("Build folders cleaned on {}", worker.name),
        message: message.into(),
        priority: "normal",
        labels: serde_json::from_str(&worker.labels).unwrap_or_default(),
        ..Default::default()
    });
    Ok(Value::Null)
}

fn guardian_folders(params: &Value) -> anyhow::Result<Vec<MachineBuildFolder>> {
    let folders = &params["folders"];
    if folders.as_array().is_none_or(|items| items.len() > 256) || serde_json::to_vec(folders)?.len() > 64 * 1024 {
        return Err(bad_request("invalid cleanup inventory"));
    }
    let folders: Vec<MachineBuildFolder> = serde_json::from_value(folders.clone()).map_err(|_| bad_request("invalid cleanup inventory"))?;
    if folders.iter().any(|f| f.path.is_empty() || f.path.len() > 4096) {
        return Err(bad_request("invalid cleanup inventory path"));
    }
    Ok(folders)
}

fn guardian_episode_id(id: &Value) -> anyhow::Result<&str> {
    id.as_str()
        .filter(|id| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control))
        .ok_or_else(|| bad_request("invalid guardian episode id"))
}

fn guardian_episode(params: &Value) -> anyhow::Result<Option<c6_api::machines::MachineGuardian>> {
    let Some(value) = params.get("episode").filter(|v| !v.is_null()) else { return Ok(None) };
    guardian_episode_id(&value["id"])?;
    let episode: c6_api::machines::MachineGuardian =
        serde_json::from_value(value.clone()).map_err(|_| bad_request("invalid guardian episode"))?;
    if episode.since_ms <= 0
        || episode.mount.is_empty()
        || episode.mount.len() > 4096
        || episode.card_id.is_some_and(|id| id <= 0)
        || episode.asked.len() > 256
        || episode.asked.iter().any(|id| !safe_session_id(id))
    {
        return Err(bad_request("invalid guardian episode metadata"));
    }
    Ok(Some(episode))
}

fn safe_session_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

async fn resource_guardian_pressure(st: &HeadState, from: WorkerId, params: &Value) -> anyhow::Result<Value> {
    require_build_folder_worker(st, from).await?;
    let critical = params["critical"].as_bool().ok_or_else(|| bad_request("critical must be a boolean"))?;
    let warning =
        params.get("warning").map(|v| v.as_bool().ok_or_else(|| bad_request("warning must be a boolean"))).transpose()?.unwrap_or(false);
    if !critical && !warning {
        let id = params
            .get("episode_id")
            .or_else(|| params.get("episode").and_then(|episode| episode.get("id")))
            .map(guardian_episode_id)
            .transpose()?;
        let mount = params
            .get("mount")
            .map(|value| value.as_str().filter(|s| !s.is_empty() && s.len() <= 4096).ok_or_else(|| bad_request("invalid guardian mount")))
            .transpose()?;
        if st.machines.clear_guardian_pressure(from, id, mount) {
            st.registry.bump();
        }
        return Ok(Value::Null);
    }
    let message = params["message"]
        .as_str()
        .map(str::trim)
        .filter(|m| !m.is_empty() && m.len() <= 4096)
        .ok_or_else(|| bad_request("pressure message is required"))?;
    let folders = guardian_folders(params)?;
    let mut episode = guardian_episode(params)?;
    if let Some(episode) = &mut episode {
        // Links are head-authored, never accepted from telemetry.
        episode.owner_links.clear();
        for id in &episode.asked {
            if let Some(session) = st.store.session(id).await?.filter(|session| session.worker_id == from.to_string()) {
                let place = if session.realm == crate::realms::ROOT { "/admin".into() } else { format!("/r/{}", session.realm) };
                episode.owner_links.insert(id.clone(), format!("{place}/sessions/{id}"));
            }
        }
    }
    if st.machines.report_guardian_pressure(from, critical, message.to_owned(), folders, episode) {
        st.registry.bump();
    }
    Ok(Value::Null)
}

pub(crate) const CLEANUP_REFERENCE: &str = "worker-cleanup:";
const CLEANUP_REMOVE: &str = "Remove selected folders";
const CLEANUP_KEEP: &str = "Keep folders";
const CLEANUP_FIELD: &str = "folder_numbers";
const CLEANUP_MAX_SELECTED: usize = 5;

fn offered_for_cleanup(folder: &MachineBuildFolder) -> bool {
    folder.cargo_target
        && !folder.partial
        && !folder.active
        && folder.path.starts_with('/')
        && folder.path.len() > 1
        && folder.path.split('/').skip(1).all(|part| !matches!(part, "" | "." | ".."))
        && !folder.path.chars().any(char::is_control)
}

fn cleanup_selection<'a>(folders: &'a [MachineBuildFolder], numbers: &str) -> anyhow::Result<Vec<&'a MachineBuildFolder>> {
    let mut selected: Vec<&MachineBuildFolder> = Vec::new();
    for number in numbers.split(',') {
        let folder = number
            .trim()
            .parse::<usize>()
            .ok()
            .and_then(|n| n.checked_sub(1))
            .and_then(|i| folders.get(i))
            .filter(|f| offered_for_cleanup(f))
            .ok_or_else(|| bad_request("enter only folder numbers marked removable"))?;
        let path = std::path::Path::new(&folder.path);
        if selected.iter().any(|f| {
            let other = std::path::Path::new(&f.path);
            path.starts_with(other) || other.starts_with(path)
        }) {
            return Err(bad_request("select distinct, non-overlapping folders"));
        }
        if selected.len() >= CLEANUP_MAX_SELECTED {
            return Err(bad_request(format!("select no more than {CLEANUP_MAX_SELECTED} folders at a time")));
        }
        selected.push(folder);
    }
    Ok(selected)
}

async fn build_folder_cleanup_card(st: &HeadState, from: WorkerId, params: &Value) -> anyhow::Result<Value> {
    let worker = require_build_folder_worker(st, from).await?;
    let folders = guardian_folders(params)?;
    let episode = guardian_episode(params)?;
    if folders.is_empty() && params["pressure"].as_bool() != Some(true) {
        return Err(bad_request("invalid cleanup inventory"));
    }
    let actionable = folders.iter().any(offered_for_cleanup);
    let instructions = if folders.is_empty() {
        "Resource pressure was observed, but the read-only inventory has not identified a consumer yet. Review Machines and local storage; incomplete or unavailable attribution does not mean storage has recovered."
    } else if actionable {
        "To permanently remove specific Cargo build output, enter the numbers marked **removable** and choose **Remove selected folders**. The worker checks the paths and whether they are in use again before removing them."
    } else {
        "No folders in this report qualify for removal from this card. Use Machines to investigate before removing anything yourself."
    };
    let document = format!(
        "Worker storage needs review. Nothing listed here was automatically deleted. {instructions}\n\n{}",
        folders
            .iter()
            .enumerate()
            .map(|(i, f)| format!(
                "- **{}**: `{}` — {}{} bytes{}; {}",
                i + 1,
                serde_json::to_string(&f.path).unwrap_or_default().replace('`', "\\u0060"),
                if f.partial { "at least " } else { "" },
                f.bytes,
                if f.partial { " (scan incomplete)" } else { "" },
                if offered_for_cleanup(f) { "removable" } else { "review only (active, unidentified, or partial)" }
            ))
            .collect::<Vec<_>>()
            .join("\n")
    );
    let mut options = Vec::new();
    let mut presented = Vec::new();
    let mut form = Vec::new();
    if actionable {
        options.push(c6_api::DecisionOption {
            label: CLEANUP_REMOVE.into(),
            does: "Permanently remove only the selected Cargo output after the worker rechecks each path.".into(),
        });
        presented.push(c6_api::DecisionPresentationOption {
            label: CLEANUP_REMOVE.into(),
            does: "Enter the numbers marked **removable** in Details. The worker rechecks each selected folder before removal.".into(),
            pros: vec!["Can free space without touching the other reported folders.".into()],
            cons: vec!["Removed build output may need to be rebuilt.".into()],
            reversible: Some(c6_api::DecisionReversibility::No),
            ..Default::default()
        });
        form.push(c6_api::FormField {
            // An already rendered card must never select a different folder
            // by its old number when the worker publishes an updated scan.
            name: cleanup_field_name(&folders)?,
            label: format!("Removable folder numbers, separated by commas (up to {CLEANUP_MAX_SELECTED})"),
            kind: "text".into(),
            ..Default::default()
        });
    }
    options.push(c6_api::DecisionOption { label: CLEANUP_KEEP.into(), does: "Leave every folder untouched.".into() });
    presented.push(c6_api::DecisionPresentationOption {
        label: CLEANUP_KEEP.into(),
        does: "Leave every reported folder untouched and close this card.".into(),
        pros: vec!["Nothing is deleted by this decision.".into()],
        cons: vec!["Does not free space; investigation or manual cleanup may still be needed.".into()],
        ..Default::default()
    });
    let mut situation = "The worker reported storage pressure. Check [Machines](/admin/machines) for current readings.".to_owned();
    if params["critical"].as_bool() == Some(true) {
        situation.push_str(" Space is critically low; writes may fail now.");
    }
    if params["escalated"].as_array().is_some_and(|owners| !owners.is_empty()) {
        situation
            .push_str(" Owner sessions were asked to clean up, but free space did not increase by the follow-up. Your review is needed.");
    } else if episode.as_ref().is_none_or(|episode| episode.asked.is_empty()) {
        situation.push_str(" No owner session is handling the reported space; your review is needed.");
    }
    if let Some(available) = episode.as_ref().and_then(|e| e.available) {
        situation.push_str(&format!(" The affected filesystem had {available} bytes available at the last reading."));
    }
    if let Some(episode) = &episode {
        let mut owners = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let worker_id = from.to_string();
        for id in &episode.asked {
            if seen.insert(id)
                && let Some(session) = st.store.session(id).await?.filter(|s| s.worker_id == worker_id)
            {
                let place = if session.realm == crate::realms::ROOT { "/admin".into() } else { format!("/r/{}", session.realm) };
                owners.push(format!("{place}/sessions/{id}"));
            }
        }
        if !owners.is_empty() {
            situation.push_str("\n\nAsked to free space: ");
            situation.push_str(
                &owners.iter().enumerate().map(|(i, url)| format!("[Owner session {}]({url})", i + 1)).collect::<Vec<_>>().join(", "),
            );
            situation.push('.');
        }
    }
    let presentation = c6_api::DecisionPresentation {
        question: format!("How should we handle storage pressure on {}?", worker.name),
        situation,
        impact: "The worker may run out of space for builds and other writes. No folders were removed by this card.".into(),
        options: presented,
        recommendation: Some(c6_api::DecisionRecommendation {
            option: Some(if actionable { CLEANUP_REMOVE } else { CLEANUP_KEEP }.into()),
            why: if actionable {
                "Remove only output you recognize and can afford to rebuild. If unsure, leave it untouched and inspect Machines first."
            } else {
                "The inventory does not support safe removal from this card. Check Machines for current readings and investigate locally."
            }
            .into(),
            confidence: if actionable { c6_api::DecisionConfidence::Medium } else { c6_api::DecisionConfidence::High },
        }),
        default_if_unanswered: "This card will not remove anything without your approval.".into(),
        details: document.clone(),
        ..Default::default()
    };
    // A worker can report separate subsets (e.g. one owner's inventory and
    // unattributed output); refreshing one must not overwrite another.
    let reference = match params.get("group") {
        None => format!("{CLEANUP_REFERENCE}{from}"),
        Some(group) => {
            let group =
                group.as_str().filter(|g| !g.is_empty() && g.len() <= 256).ok_or_else(|| bad_request("invalid cleanup inventory group"))?;
            format!("{CLEANUP_REFERENCE}{from}:{}", c6_core::sha256_hex(group.as_bytes()))
        }
    };
    let decision = c6_api::DecisionIn {
        kind: "follow_up".into(),
        title: format!("Review worker storage: {}", worker.name),
        document,
        presentation: Some(presentation),
        source: "resource guardian".into(),
        priority: if params["critical"].as_bool() == Some(true) { "high" } else { "normal" }.into(),
        group: reference.clone(),
        context: json!({"worker_id": from.to_string(), "folders": folders,
            "worker_labels": serde_json::from_str::<Vec<String>>(&worker.labels).unwrap_or_default()}),
        options,
        form,
        ..Default::default()
    };
    let card = crate::decisions::open(st, &decision, crate::realms::ROOT, &reference).await?;
    Ok(json!({"id": card.id}))
}

fn cleanup_field_name(folders: &[MachineBuildFolder]) -> anyhow::Result<String> {
    let selection: Vec<_> = folders.iter().map(|f| (&f.path, offered_for_cleanup(f), f.incremental)).collect();
    Ok(format!("{CLEANUP_FIELD}_{}", c6_core::sha256_hex(&serde_json::to_vec(&selection)?)))
}

pub(crate) async fn answer_build_folder_cleanup(
    st: &HeadState,
    d: &c6_api::Decision,
    reference: &str,
    option: Option<&str>,
    answer: &c6_api::DecisionAnswer,
    caller: Option<&crate::realms::Caller>,
) -> anyhow::Result<Option<String>> {
    if option != Some(CLEANUP_REMOVE) {
        return Ok(None);
    }
    if !caller.is_some_and(|c| c.realm.is_none() && c.human_origin(st.auth.required)) || crate::agent_ops::actor().is_some() {
        return Err(crate::forbidden("only the user in the console may remove build folders"));
    }
    let worker: WorkerId = reference
        .strip_prefix(CLEANUP_REFERENCE)
        .and_then(|r| r.split(':').next())
        .ok_or_else(|| bad_request("invalid cleanup card"))?
        .parse()?;
    require_build_folder_worker(st, worker).await?;
    let folders = guardian_folders(&d.context)?;
    let selected =
        cleanup_selection(&folders, answer.values.get(&cleanup_field_name(&folders)?).and_then(Value::as_str).unwrap_or_default())?;
    let mut outcomes = Vec::new();
    for folder in selected {
        let result = st
            .registry
            .call(
                worker,
                "machine.build_folders.remove",
                json!({"path": folder.path, "incremental_only": folder.incremental, "confirmed": true}),
                std::time::Duration::from_secs(120),
            )
            .await;
        let outcome = match result {
            Ok(value)
                if value["removed"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|path| path.as_str() == Some(folder.path.as_str())))
                    && value["errors"].as_array().is_some_and(Vec::is_empty) =>
            {
                "removed".to_owned()
            }
            Ok(value) => format!("removal not confirmed: {}", value["errors"].to_string().chars().take(512).collect::<String>()),
            Err(e) => format!("removal not confirmed: {}", e.to_string().chars().take(512).collect::<String>()),
        };
        outcomes.push(format!("{}: {outcome}", folder.path));
    }
    Ok(Some(outcomes.join("\n")))
}

/// The scope a read grant allows: its kinds, else what the session may see.
fn granted_scope(params: &Value, kinds: &[String]) -> Value {
    if kinds.is_empty() { params["scope"].clone() } else { json!(kinds) }
}

/// A search over the session's realm and the realms that granted it reads
/// of their knowledge; hits from those say which realm they are from.
pub async fn search_granted(st: &HeadState, realm: &str, by: &str, params: Value) -> anyhow::Result<Value> {
    let mut hits: Vec<Value> = match crate::memex::call_in(st, realm, "memex.search", params.clone()).await? {
        Value::Array(h) => h,
        other => return Ok(other),
    };
    let grants = crate::grants::memex_reads(st, realm).await;
    if grants.is_empty() {
        return Ok(json!(hits));
    }
    for (grant, from, kinds) in grants {
        let mut p = params.clone();
        p["scope"] = granted_scope(&params, &kinds);
        match crate::memex::call_in(st, &from, "memex.search", p).await {
            Ok(Value::Array(found)) => {
                if !found.is_empty() {
                    crate::grants::log_memex_read(
                        st,
                        &grant,
                        by,
                        &format!("search {:?}: {} hits", params["query"].as_str().unwrap_or(""), found.len()),
                    )
                    .await;
                }
                hits.extend(found.into_iter().map(|mut h| {
                    h["realm"] = json!(from);
                    h
                }));
            }
            Ok(_) => {}
            Err(e) => tracing::warn!("searching realm {from} through grant {grant}: {e:#}"),
        }
    }
    hits.sort_by(|a, b| b["score"].as_f64().unwrap_or(0.0).total_cmp(&a["score"].as_f64().unwrap_or(0.0)));
    hits.truncate(params["limit"].as_u64().unwrap_or(10).clamp(1, 50) as usize);
    Ok(json!(hits))
}

/// An item or thing by id: the session's realm's, else one a granting
/// realm lets it read.
pub async fn get_granted(st: &HeadState, realm: &str, by: &str, params: Value) -> anyhow::Result<Value> {
    let own = crate::memex::call_in(st, realm, "memex.get", params.clone()).await;
    if own.as_ref().is_ok_and(|v| !v.is_null() && v.as_object().is_none_or(|o| !o.is_empty())) {
        return own;
    }
    for (grant, from, kinds) in crate::grants::memex_reads(st, realm).await {
        let mut p = params.clone();
        p["scope"] = granted_scope(&params, &kinds);
        if let Ok(mut v) = crate::memex::call_in(st, &from, "memex.get", p).await
            && v.as_object().is_some_and(|o| !o.is_empty())
        {
            crate::grants::log_memex_read(st, &grant, by, &format!("get {}", params["id"].as_str().unwrap_or(""))).await;
            v["realm"] = json!(from);
            return Ok(v);
        }
    }
    own
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_lookup_reaches_the_oldest_of_501_eligible_notes() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ?, realm = ?, folder = '/synthetic/repo/subdir' WHERE id = 'session'")
            .bind(worker.to_string())
            .bind(crate::realms::HOME)
            .execute(&st.store.pool)
            .await
            .unwrap();
        sqlx::query(
            "WITH RECURSIVE ids(n) AS (VALUES(0) UNION ALL SELECT n + 1 FROM ids WHERE n < 500) \
             INSERT INTO records(id, realm, collection, fields, created_by, updated_by, created_at, updated_at) \
             SELECT 'memory-fixture-' || n, ?, ?, json_object('text','Synthetic paging test ' || n, \
             'scope','folder:/synthetic/repo','topic',CASE n WHEN 0 THEN 'tail-only-fixture' WHEN 500 THEN 'Tail-Only-Fixture' ELSE '' END), \
             'fixture','fixture',n,n FROM ids",
        )
        .bind(crate::realms::HOME)
        .bind(crate::lists::MEMORY)
        .execute(&st.store.pool)
        .await
        .unwrap();
        let opened = handle(st, worker, "session.memory_open", json!({"session_id":"session","id":"memory-fixture-0"})).await;
        assert_eq!(opened.unwrap_or_else(|e| panic!("could not open the oldest matching note: {e:#}"))["text"], "Synthetic paging test 0");
        let mut params = json!({"session_id":"session"});
        let mut seen = Vec::new();
        loop {
            let page = handle(st, worker, "session.memory_search", params.clone()).await.unwrap();
            let hits = page["notes"].as_array().unwrap();
            assert!(!hits.is_empty() && hits.len() <= 10, "{page}");
            seen.extend(hits.iter().map(|hit| hit["id"].as_str().unwrap().to_owned()));
            assert!(seen.len() <= 501, "too many notes while following next_offset");
            let next = &page["next_offset"];
            if next.is_null() {
                break;
            }
            assert_eq!(next.as_u64(), Some(seen.len() as u64), "{page}");
            params["offset"] = next.clone();
        }
        let expected: Vec<_> = (0..=500).rev().map(|n| format!("memory-fixture-{n}")).collect();
        assert_eq!(seen, expected, "browsing from the first page should visit all 501 IDs in order, without gaps or repeats");
        for (topic, ids) in [
            ("tail-only-fixture", json!(["memory-fixture-0"])),
            ("Tail-Only-Fixture", json!(["memory-fixture-500"])),
            ("tail-only", json!([])),
        ] {
            let page = handle(st, worker, "session.memory_search", json!({"session_id":"session","topic":topic})).await.unwrap();
            let hits: Vec<_> = page["notes"].as_array().unwrap().iter().map(|hit| &hit["id"]).collect();
            assert_eq!(json!(hits), ids, "an exact topic filter should reach even the oldest eligible note: {page}");
            assert!(page["next_offset"].is_null(), "{page}");
        }
    }

    #[tokio::test]
    async fn memory_open_reassembles_long_preexisting_text_from_utf8_byte_offsets() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ?, realm = ? WHERE id = 'session'")
            .bind(worker.to_string())
            .bind(crate::realms::HOME)
            .execute(&st.store.pool)
            .await
            .unwrap();
        // Pre-existing notes can be longer than the current settings editor's
        // limit. The first 8 KiB would end inside a four-byte codepoint.
        let text = format!("{}a{}TAIL", "é".repeat(4095), "🧪".repeat(2050));
        sqlx::query(
            "INSERT INTO records(id, realm, collection, fields, created_by, updated_by, created_at, updated_at) \
             VALUES ('memory-fixture-long', ?, ?, ?, 'fixture', 'fixture', 1, 1)",
        )
        .bind(crate::realms::HOME)
        .bind(crate::lists::MEMORY)
        .bind(json!({"text":text}).to_string())
        .execute(&st.store.pool)
        .await
        .unwrap();
        let mut params = json!({"session_id":"session","id":"memory-fixture-long"});
        let mut reconstructed = String::new();
        let mut chunks = 0;
        loop {
            let note = handle(st, worker, "session.memory_open", params.clone()).await.unwrap();
            assert_eq!(note["id"], "memory-fixture-long");
            let chunk = note["text"].as_str().unwrap();
            assert!(!chunk.is_empty() && chunk.len() <= 8192);
            reconstructed.push_str(chunk);
            chunks += 1;
            assert!(reconstructed.len() <= text.len());
            if note["next_offset"].is_null() {
                break;
            }
            assert_eq!(note["next_offset"].as_u64(), Some(reconstructed.len() as u64));
            assert!(text.is_char_boundary(reconstructed.len()));
            params["offset"] = note["next_offset"].clone();
        }
        assert_eq!(chunks, 3);
        assert!(reconstructed == text, "opening each chunk must reconstruct the entire note byte for byte");
        params["offset"] = json!(1);
        let err = handle(st, worker, "session.memory_open", params).await.unwrap_err();
        assert!(err.to_string().contains("UTF-8"), "{err:#}");
    }

    fn synthetic_folder(path: &str, bytes: u64, partial: bool, active: bool) -> MachineBuildFolder {
        MachineBuildFolder { path: path.into(), bytes, partial, active, cargo_target: true, ..Default::default() }
    }

    async fn guardian_worker(st: &HeadState) -> WorkerId {
        let worker = WorkerId::new();
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "synthetic-worker",
                    hostname: "synthetic-host",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "synthetic-cert",
                },
                "",
                0,
            )
            .await
            .unwrap();
        worker
    }

    #[tokio::test]
    async fn cleanup_card_refresh_binds_choices_to_inventory_and_only_forwards_selected_targets() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = guardian_worker(st).await;
        let (tx, mut rx) = crate::registry::HeadTx::new();
        let live = st.registry.attach(worker, 1, tx, vec![], "worker").await;
        let target = synthetic_folder("/synthetic/scope/cargo-a", 40, false, false);
        let other = synthetic_folder("/synthetic/scope/cargo-b", 30, false, false);
        let generic = synthetic_folder("/synthetic/scope/unidentified", 100, true, false);
        let active = synthetic_folder("/synthetic/scope/active", 20, false, true);
        let first = handle(st, worker, "build_folders.cleanup_card", json!({"folders":[generic, target]})).await.unwrap();
        let id = first["id"].as_i64().unwrap();
        let old = crate::decisions::get(st, id).await.unwrap().unwrap();
        assert_eq!(old.options[0].label, CLEANUP_REMOVE);
        let refreshed =
            handle(st, worker, "build_folders.cleanup_card", json!({"folders":[target, other, generic, active]})).await.unwrap();
        assert_eq!(refreshed["id"], id);
        let updated = crate::decisions::get(st, id).await.unwrap().unwrap();
        assert_ne!(old.form[0].name, updated.form[0].name);
        let console = crate::realms::Caller { browser: true, authenticated_browser: true, ..crate::realms::Caller::root() };
        let answer = |name: &str, numbers: &str| c6_api::DecisionAnswer {
            option: Some(CLEANUP_REMOVE.into()),
            values: [(name.to_owned(), json!(numbers))].into_iter().collect(),
            ..Default::default()
        };
        for a in [
            answer(&old.form[0].name, "2"),
            answer(&updated.form[0].name, "3"),
            answer(&updated.form[0].name, "4"),
            answer(&updated.form[0].name, "1,1"),
        ] {
            assert!(crate::decisions::answer_as(st, id, &a, "test", Some(&console)).await.is_err());
        }
        let a = answer(&updated.form[0].name, "2");
        assert!(crate::decisions::answer_as(st, id, &a, "test", Some(&crate::realms::Caller::root())).await.is_err());
        assert!(rx.try_recv().is_err());
        let respond = async {
            let message = rx.recv().await.unwrap().unwrap();
            let Some(c6_proto::head_msg::Msg::RpcRequest(request)) = message.msg else { panic!("expected removal RPC") };
            assert_eq!(request.method, "machine.build_folders.remove");
            let params: Value = serde_json::from_slice(&request.params_json).unwrap();
            assert_eq!(params, json!({"path": other.path, "incremental_only": false, "confirmed": true}));
            live.rpc_response(c6_proto::RpcResponse {
                id: request.id,
                result_json: serde_json::to_vec(&json!({"removed": [other.path], "errors": []})).unwrap(),
                error: String::new(),
            });
        };
        let (answered, ()) = c6_testkit::within("synthetic selected cleanup", async {
            tokio::join!(crate::decisions::answer_as(st, id, &a, "test", Some(&console)), respond)
        })
        .await;
        assert!(answered.unwrap().note.contains("cargo-b: removed"));
        assert!(rx.try_recv().is_err(), "unselected folders must not receive RPCs");
    }

    #[tokio::test]
    async fn old_or_unidentified_inventory_never_authorizes_cleanup() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = guardian_worker(st).await;
        let (tx, _rx) = crate::registry::HeadTx::new();
        let _live = st.registry.attach(worker, 1, tx, vec![], "worker").await;
        let mut old = serde_json::to_value(synthetic_folder("/synthetic/unknown", 123, false, false)).unwrap();
        old.as_object_mut().unwrap().remove("cargo_target");
        let decoded: MachineBuildFolder = serde_json::from_value(old.clone()).unwrap();
        assert!(!decoded.cargo_target && !offered_for_cleanup(&decoded));
        let partial = synthetic_folder("/synthetic/partial", 456, true, false);
        let card = handle(st, worker, "build_folders.cleanup_card", json!({"folders": [old, partial], "pressure": true})).await.unwrap();
        let decision = crate::decisions::get(st, card["id"].as_i64().unwrap()).await.unwrap().unwrap();
        assert!(!decision.options.iter().any(|option| option.label == CLEANUP_REMOVE));
        assert!(decision.form.is_empty());
        assert!(decision.document.contains("at least 456 bytes (scan incomplete)"));
    }

    #[tokio::test]
    async fn warning_pressure_without_attribution_is_visible_and_has_a_non_deleting_card() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = guardian_worker(st).await;
        let (tx, _rx) = crate::registry::HeadTx::new();
        let _live = st.registry.attach(worker, 1, tx, vec![], "worker").await;
        let report = json!({"critical": false, "warning": true, "notify": false,
            "message": "Synthetic warning; attribution unavailable", "folders": []});
        handle(st, worker, "resource_guardian.pressure", report.clone()).await.unwrap();
        assert!(st.machines.guardian_warning(worker).is_some(), "a warning report is not a recovery report");
        let populated = json!({"folders": [synthetic_folder("/synthetic/output", 100, false, false)]});
        let original = handle(st, worker, "build_folders.cleanup_card", populated.clone()).await.unwrap();
        let card = handle(
            st,
            worker,
            "build_folders.cleanup_card",
            json!({
                "folders": [], "pressure": true, "group": "review:inventory-unavailable"
            }),
        )
        .await
        .unwrap();
        assert_ne!(card["id"], original["id"], "an empty scan must not overwrite actionable inventory");
        let decision = crate::decisions::get(st, card["id"].as_i64().unwrap()).await.unwrap().unwrap();
        assert!(!decision.options.iter().any(|option| option.label == CLEANUP_REMOVE));
        assert!(decision.form.is_empty());
        assert!(decision.document.contains("has not identified a consumer"));
        let restored = handle(st, worker, "build_folders.cleanup_card", populated).await.unwrap();
        assert_eq!(restored["id"], original["id"]);
        let original = crate::decisions::get(st, original["id"].as_i64().unwrap()).await.unwrap().unwrap();
        assert!(original.options.iter().any(|option| option.label == CLEANUP_REMOVE));
        handle(st, worker, "resource_guardian.pressure", report).await.unwrap();
        assert!(st.machines.guardian_warning(worker).is_some());
        handle(st, worker, "resource_guardian.pressure", json!({"critical": false})).await.unwrap();
        assert!(st.machines.guardian_warning(worker).is_none());
    }

    #[tokio::test]
    async fn critical_pressure_is_worker_fenced_private_in_realms_and_clearable() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = guardian_worker(st).await;
        let mut report = json!({"critical": true, "message": "Synthetic threshold", "episode": {
            "id": "synthetic-episode-1", "since_ms": 1000, "mount": "/synthetic", "available": 20, "asked": ["synthetic-owner"]
        }, "folders": [
            synthetic_folder("/synthetic/first", 5, false, false), synthetic_folder("/synthetic/largest", 20, true, false)
        ]});
        assert!(handle(st, worker, "resource_guardian.pressure", report.clone()).await.is_err());
        let (tx, _rx) = crate::registry::HeadTx::new();
        let _live = st.registry.attach(worker, 1, tx, vec![], "worker").await;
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
        let server = tokio::spawn(async { axum::serve(listener, hook).await.unwrap() });
        st.store.set_setting(crate::notify::PUBLIC_URL, "https://console.example.test").await.unwrap();
        st.store
            .set_setting(
                crate::notify::CHANNELS,
                &json!([{"name":"synthetic-guardian", "kind":"webhook", "url":url, "events":["failed", "decision"]}]).to_string(),
            )
            .await
            .unwrap();
        handle(st, worker, "resource_guardian.pressure", report.clone()).await.unwrap();
        let console = crate::realms::Caller::root();
        let machine = async |caller: &crate::realms::Caller| {
            crate::machines::inventory(st, caller).await.unwrap().into_iter().find(|m| m.id == worker.to_string()).unwrap()
        };
        let displayed = machine(&console).await;
        assert!(displayed.warnings[2].contains("/synthetic/largest"));
        assert_eq!(displayed.guardian[0].since_ms, 1000);
        assert_eq!(displayed.guardian[0].asked, ["synthetic-owner"]);
        let scoped = machine(&crate::realms::Caller::in_realm(crate::realms::HOME)).await;
        assert_eq!(scoped.warnings.len(), 1);
        assert!(!scoped.warnings[0].contains("Synthetic threshold"));
        assert!(scoped.guardian.is_empty());

        sqlx::query("INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at) VALUES ('synthetic-owner', ?, 'Owner fixture', '', 'cc', 'test', 'idle', 1, 1)")
            .bind(worker.to_string()).execute(st.store.pool()).await.unwrap();
        let request = json!({"folders": report["folders"], "episode": report["episode"], "group": "synthetic-episode-1"});
        let card = handle(st, worker, "build_folders.cleanup_card", request.clone()).await.unwrap();
        let card_id = card["id"].as_i64().unwrap();
        let card_link = format!("https://console.example.test/admin/decisions/{card_id}");
        let decision = crate::decisions::get(st, card_id).await.unwrap().unwrap();
        let case = decision.presentation.unwrap();
        assert!(case.question.contains("synthetic-worker"));
        assert!(case.situation.contains("[Machines](/admin/machines)"));
        assert!(case.situation.contains("[Owner session 1](/r/home/sessions/synthetic-owner)"));
        assert!(case.situation.contains("20 bytes available"));
        assert!(!case.impact.is_empty());
        assert_eq!(case.options.len(), 2);
        assert_eq!(case.recommendation.unwrap().option.as_deref(), Some(CLEANUP_REMOVE));
        let note = c6_testkit::within("guardian decision notification", received.recv()).await.unwrap();
        assert_eq!(note["title"], "Decision needed: Review worker storage: synthetic-worker");
        assert_eq!(note["session_url"].as_str(), Some(card_link.as_str()));
        assert!(note["approve_url"].is_null());
        assert_eq!(handle(st, worker, "build_folders.cleanup_card", request.clone()).await.unwrap()["id"], card["id"]);
        let mut critical_review = request;
        critical_review["critical"] = json!(true);
        assert_eq!(handle(st, worker, "build_folders.cleanup_card", critical_review.clone()).await.unwrap()["id"], card["id"]);
        let urgent = c6_testkit::within("guardian critical escalation", received.recv()).await.unwrap();
        assert_eq!(urgent["priority"], "high");
        assert!(urgent["message"].as_str().unwrap().contains("critically low"));
        assert_eq!(handle(st, worker, "build_folders.cleanup_card", critical_review).await.unwrap()["id"], card["id"]);

        handle(st, worker, "resource_guardian.pressure", report.clone()).await.unwrap();
        report["message"] = json!("Refreshed synthetic inventory");
        report["episode"]["card_id"] = json!(card_id);
        handle(st, worker, "resource_guardian.pressure", report.clone()).await.unwrap();
        let refreshed = machine(&console).await;
        assert!(refreshed.warnings.iter().any(|w| w == "Refreshed synthetic inventory"));
        assert_eq!(refreshed.guardian[0].card_id, Some(card_id));
        report["episode"] = json!({"id": "synthetic-episode-2", "since_ms": 2000, "mount": "/another", "available": 0});
        handle(st, worker, "resource_guardian.pressure", report).await.unwrap();
        assert_eq!(machine(&console).await.guardian.len(), 2);
        handle(st, worker, "resource_guardian.pressure", json!({"critical": false, "mount": "/synthetic"})).await.unwrap();
        let remaining = machine(&console).await;
        assert_eq!(remaining.guardian.len(), 1);
        assert_eq!(remaining.guardian[0].available, Some(0));
        assert_eq!(remaining.guardian[0].mount, "/another");
        handle(st, worker, "resource_guardian.pressure", json!({"critical": false, "mount": "/another"})).await.unwrap();
        assert!(machine(&console).await.warnings.is_empty());
        assert!(st.machines.guardian_warning(worker).is_none());
        st.notifier.send(crate::notify::Note { event: "decision", title: "guardian barrier".into(), ..Default::default() });
        let next = c6_testkit::within("guardian notification barrier", received.recv()).await.unwrap();
        assert_eq!(next["title"], "guardian barrier", "card refresh and ordinary telemetry must not notify");
        server.abort();
    }

    #[tokio::test]
    async fn topology_lead_and_local_role_cannot_escape_through_template_start() {
        use prost::Message as _;

        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ? WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        let command = c6_proto::SessionCommand {
            command_id: "topology-create".into(),
            session_id: "session".into(),
            kind: Some(c6_proto::session_command::Kind::Create(c6_proto::CreateSession {
                topology_json: Some(
                    json!({
                        "id": "widget", "revision": 1, "name": "Widget", "kind": "development",
                        "playbook": "Review changes", "roles": [{"name": "lead", "count": 1, "prompt": "Plan reviews", "capabilities": {}}]
                    })
                    .to_string(),
                ),
                ..Default::default()
            })),
            ..Default::default()
        };
        st.store
            .enqueue_command(&crate::store::NewCommand {
                id: &command.command_id,
                session_id: "session",
                worker_id: worker,
                data: command.encode_to_vec(),
                text: None,
            })
            .await
            .unwrap();
        sqlx::query("INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, parent_id, parent_call_id) VALUES ('role-child', ?, 'Writer', '', 'cc', 'opus', 'idle', 1, 1, ?, 'session', 'task-call')")
            .bind(worker.to_string()).bind(crate::realms::HOME).execute(&st.store.pool).await.unwrap();
        for session in ["session", "role-child"] {
            let error =
                handle(st, worker, "session.template_start", json!({"session_id": session, "template": "widget-check"})).await.unwrap_err();
            assert!(error.to_string().contains("standalone template_start"), "{error:#}");
        }
    }

    #[tokio::test]
    async fn build_folder_context_and_cleanup_notice_are_worker_scoped_and_notify_without_a_session() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        let params =
            json!({"session_ids": ["session", "synthetic-foreign", "synthetic-missing", "synthetic-active", "synthetic-unknown-archive"]});
        assert!(handle(st, worker, "build_folders.context", params.clone()).await.is_err());
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "build-test",
                    hostname: "host",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "build-test",
                },
                "",
                0,
            )
            .await
            .unwrap();
        assert!(handle(st, worker, "build_folders.context", params.clone()).await.is_err());
        let (tx, _rx) = crate::registry::HeadTx::new();
        let _live = st.registry.attach(worker, 1, tx, vec![], "worker").await;
        sqlx::query("UPDATE sessions SET worker_id = ?, archived = 1, archived_at_ms = 123 WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, archived, archived_at_ms) VALUES \
            ('synthetic-foreign', 'other', 'Foreign', '', 'cc', 'opus', 'idle', 1, 1, 1, 999), \
            ('synthetic-active', ?, 'Active', '', 'cc', 'opus', 'idle', 1, 1, 0, NULL), \
            ('synthetic-unknown-archive', ?, 'Archived', '', 'cc', 'opus', 'idle', 1, 1, 1, NULL)")
            .bind(worker.to_string()).bind(worker.to_string()).execute(&st.store.pool).await.unwrap();
        let context = handle(st, worker, "build_folders.context", params.clone()).await.unwrap();
        assert_eq!(context["sessions"][0]["archived_at_ms"], 123);
        assert_eq!(context["sessions"][1]["archived_at_ms"], json!(i64::MAX), "foreign archive state is not disclosed");
        assert_eq!(context["sessions"][2]["archived_at_ms"], json!(i64::MAX), "missing is indistinguishable from foreign");
        assert!(context["sessions"][3]["archived_at_ms"].is_null(), "a verified local unarchived owner is available");
        assert_eq!(context["sessions"][4]["archived_at_ms"], json!(i64::MAX), "unknown archive age is protected");
        sqlx::query("UPDATE sessions SET parent_id = 'session', realm = (SELECT realm FROM sessions WHERE id = 'session') WHERE id = 'synthetic-active'")
            .execute(&st.store.pool).await.unwrap();
        let context = handle(st, worker, "build_folders.context", params.clone()).await.unwrap();
        assert_eq!(context["sessions"][3]["archived_at_ms"], 123, "the child inherits the root clock, not its own flag");
        sqlx::query("UPDATE sessions SET archived = 0, archived_at_ms = NULL WHERE id = 'session'").execute(&st.store.pool).await.unwrap();
        sqlx::query("UPDATE sessions SET archived = 1, archived_at_ms = 456 WHERE id = 'synthetic-active'")
            .execute(&st.store.pool)
            .await
            .unwrap();
        let context = handle(st, worker, "build_folders.context", params.clone()).await.unwrap();
        assert!(context["sessions"][3]["archived_at_ms"].is_null(), "the legacy child flag does not make an open tree cleanable");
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
        let server = tokio::spawn(async { axum::serve(listener, hook).await.unwrap() });
        st.store
            .set_setting(
                crate::notify::CHANNELS,
                &json!([{"name":"cleanup", "kind":"webhook", "url":url, "events":["notice"]}]).to_string(),
            )
            .await
            .unwrap();
        assert!(handle(st, worker, "build_folders.cleaned", json!({"message":""})).await.is_err());
        handle(st, worker, "build_folders.cleaned", json!({"message":"Removed archived build output"})).await.unwrap();
        st.notifier.send(crate::notify::Note { event: "notice", title: "cleanup barrier".into(), ..Default::default() });
        let note = c6_testkit::within("machine cleanup notification", received.recv()).await.unwrap();
        assert_eq!(note["title"], "Build folders cleaned on build-test");
        assert_eq!(note["message"], "Removed archived build output");
        assert_eq!(c6_testkit::within("cleanup notice barrier", received.recv()).await.unwrap()["title"], "cleanup barrier");
        sqlx::query("UPDATE workers SET revoked_at = 1 WHERE id = ?").bind(worker.to_string()).execute(&st.store.pool).await.unwrap();
        assert!(handle(st, worker, "build_folders.context", params).await.is_err());
        assert!(handle(st, worker, "build_folders.cleaned", json!({"message":"not allowed"})).await.is_err());
        server.abort();
    }

    #[tokio::test]
    async fn disk_pressure_notifies_only_active_transitions_from_known_live_workers() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        let mut params = json!({"active": true, "mount": "/data", "free_bytes": 7, "total_bytes": 100});
        assert!(handle(st, worker, "disk.pressure", params.clone()).await.is_err());
        st.store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "disk-test",
                    hostname: "host",
                    os: "test",
                    arch: "test",
                    version: "test",
                    cert_serial: "disk-test",
                },
                "",
                0,
            )
            .await
            .unwrap();
        assert!(handle(st, worker, "disk.pressure", params.clone()).await.is_err(), "offline workers cannot report");
        let (tx, _rx) = crate::registry::HeadTx::new();
        let _live = st.registry.attach(worker, 1, tx, vec![], "worker").await;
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
        let server = tokio::spawn(async { axum::serve(listener, hook).await.unwrap() });
        st.store
            .set_setting(
                crate::notify::CHANNELS,
                &json!([
                    {"name": "disk-test", "kind": "webhook", "url": url, "events": ["failed"]}
                ])
                .to_string(),
            )
            .await
            .unwrap();
        params["active"] = json!(false);
        handle(st, worker, "disk.pressure", params.clone()).await.unwrap();
        params["active"] = json!(true);
        params["free_bytes"] = json!(101);
        assert!(handle(st, worker, "disk.pressure", params.clone()).await.is_err());
        params["free_bytes"] = json!(7);
        handle(st, worker, "disk.pressure", params.clone()).await.unwrap();
        st.notifier.send(crate::notify::Note { event: "failed", title: "disk barrier".into(), ..Default::default() });
        let note = c6_testkit::within("disk pressure notification", received.recv()).await.unwrap();
        assert_eq!(note["title"], "Low disk space on disk-test");
        assert!(note["message"].as_str().unwrap().contains("/data on disk-test: 7 bytes free of 100 bytes"));
        let barrier = c6_testkit::within("disk notification barrier", received.recv()).await.unwrap();
        assert_eq!(barrier["title"], "disk barrier", "clear and invalid reports must not notify");
        sqlx::query("UPDATE workers SET revoked_at = 1 WHERE id = ?").bind(worker.to_string()).execute(st.store.pool()).await.unwrap();
        assert!(handle(st, worker, "disk.pressure", params).await.is_err());
        server.abort();
    }
}
