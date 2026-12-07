//! Memory: durable notes, each scoped by a label (or none: every session).
//! Sessions get the notes for their labels in their system prompt, and
//! agents keep them current with remember/forget (as MemoryUpdate events,
//! applied here when ingested). Notes are records of the system collection
//! `memory` in their realm (docs/os.md §12.2), each with its history.

use c6_api as api;
use c6_core::now_ms;
use serde_json::{Value, json};
use sqlx::Row;

use crate::lists::MEMORY;
use crate::realms::Caller;
use crate::{HeadState, bad_request, not_found};

/// Notes given to a new session at most (the newest).
const MAX_NOTES: i64 = 500;
pub const MAX_TEXT: usize = 2000;

fn row(r: &sqlx::sqlite::SqliteRow) -> api::Memory {
    let fields: Value = serde_json::from_str(&r.get::<String, _>("fields")).unwrap_or(Value::Null);
    api::Memory {
        id: r.get("id"),
        scope: fields["scope"].as_str().unwrap_or("").to_owned(),
        text: fields["text"].as_str().unwrap_or("").to_owned(),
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

/// The newest notes of `realm`, for a new session's spec there.
pub async fn for_sessions(st: &HeadState, realm: &str) -> anyhow::Result<String> {
    let rows = sqlx::query("SELECT * FROM records WHERE collection = ? AND realm = ? ORDER BY updated_at DESC LIMIT ?")
        .bind(MEMORY)
        .bind(realm)
        .bind(MAX_NOTES)
        .fetch_all(&st.store.pool)
        .await?;
    Ok(serde_json::to_string(&rows.iter().map(row).collect::<Vec<_>>())?)
}

/// The notes for a new session: its realm's, and, for an app instance's
/// session, the notes its package ships (docs/apps.md §5.3).
pub async fn for_sessions_of(st: &HeadState, realm: &str, instance: &str) -> anyhow::Result<String> {
    let mut notes: Vec<api::Memory> = serde_json::from_str(&for_sessions(st, realm).await?)?;
    if !instance.is_empty()
        && let Some(i) = crate::instances::get(&st.store.pool, realm, instance).await?
    {
        for (n, m) in i.package.contents.memory.iter().enumerate() {
            let m = crate::instances::fill_settings(m, &i.settings);
            // Apps installed before instances copied their notes into the realm.
            if notes.iter().any(|x| Some(x.text.as_str()) == m["text"].as_str()) {
                continue;
            }
            notes.push(api::Memory {
                id: format!("app:{instance}:{n}"),
                scope: m["scope"].as_str().unwrap_or("").to_owned(),
                text: m["text"].as_str().unwrap_or("").to_owned(),
                session_id: None,
                enforced_by: m["enforced_by"].as_str().unwrap_or("").to_owned(),
                updated_at: 0,
            });
        }
    }
    Ok(serde_json::to_string(&notes)?)
}

fn check(m: &api::Memory) -> anyhow::Result<()> {
    if m.text.trim().is_empty() || m.text.len() > MAX_TEXT {
        return Err(bad_request(format!("a note has 1 to {MAX_TEXT} characters")));
    }
    if m.scope.contains(char::is_whitespace) || m.scope.contains(',') {
        return Err(bad_request("a note's scope is one label"));
    }
    Ok(())
}

/// Adds or replaces a note (by id). A new note goes in `realm`; an edited
/// one stays where it is.
pub async fn put(st: &HeadState, m: api::Memory, realm: &str) -> anyhow::Result<api::Memory> {
    put_as(st, m, realm, &crate::agent_ops::by("you")).await
}

/// `put`, written by `by` (a watcher applying a lesson: `watcher:<name>`).
pub async fn put_as(st: &HeadState, mut m: api::Memory, realm: &str, by: &str) -> anyhow::Result<api::Memory> {
    m.text = m.text.trim().to_owned();
    m.enforced_by = m.enforced_by.trim().to_owned();
    m.scope = m.scope.trim().to_owned();
    check(&m)?;
    if m.id.is_empty() {
        m.id = uuid::Uuid::now_v7().simple().to_string()[20..].to_owned();
    }
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    // An edit that doesn't say keeps what enforces it.
    upsert(&mut tx, &m.id, &m.scope, &m.text, None, Some(m.enforced_by.as_str()).filter(|e| !e.is_empty()), realm, by).await?;
    tx.commit().await?;
    let realm = realm_of(st, &m.id).await?.unwrap_or_else(|| realm.to_owned());
    if crate::memex::has_memex(&realm) {
        let item = json!(crate::memex::memory_item(&m.id, &m.scope, &m.text));
        crate::memex::enqueue(st, "memex.ingest", crate::memex::in_realm(item, &realm)).await;
    }
    Ok(list(st, &Caller::root()).await?.into_iter().find(|x| x.id == m.id).unwrap_or(m))
}

async fn realm_of(st: &HeadState, id: &str) -> anyhow::Result<Option<String>> {
    Ok(sqlx::query_scalar("SELECT realm FROM records WHERE collection = ? AND id = ?")
        .bind(MEMORY)
        .bind(id)
        .fetch_optional(&st.store.pool)
        .await?)
}

pub async fn delete(st: &HeadState, id: &str) -> anyhow::Result<()> {
    delete_with_owner(st, id, None).await
}

/// A watcher approval is bound to its own realm. Check the owner in the
/// same write transaction that deletes the note.
pub(crate) async fn delete_in_realm(st: &HeadState, id: &str, realm: &str) -> anyhow::Result<()> {
    delete_with_owner(st, id, Some(realm)).await
}

async fn delete_with_owner(st: &HeadState, id: &str, expected: Option<&str>) -> anyhow::Result<()> {
    let mut tx = st.store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let realm: String = sqlx::query_scalar("SELECT realm FROM records WHERE collection = ? AND id = ?")
        .bind(MEMORY)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .filter(|realm: &String| expected.is_none_or(|expected| realm == expected))
        .ok_or_else(|| not_found("no such note"))?;
    remove(&mut tx, id, &crate::agent_ops::by("you")).await?;
    tx.commit().await?;
    if crate::memex::has_memex(&realm) {
        let params = json!({"source": "memory", "external_id": id});
        crate::memex::enqueue(st, "memex.delete", crate::memex::in_realm(params, &realm)).await;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
/// Creates the note, or changes its scope and text (keeping who wrote it
/// first, and its realm); either way a version in its history.
async fn upsert(
    tx: &mut sqlx::SqliteConnection,
    id: &str,
    scope: &str,
    text: &str,
    session: Option<&str>,
    enforced_by: Option<&str>,
    realm: &str,
    by: &str,
) -> anyhow::Result<()> {
    let now = now_ms();
    let current: Option<(String, i64, String)> =
        sqlx::query_as("SELECT fields, version, realm FROM records WHERE collection = ? AND id = ?")
            .bind(MEMORY)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
    let effective_realm = current.as_ref().map_or_else(|| realm.to_owned(), |(_, _, realm)| realm.clone());
    let realm = effective_realm.as_str();
    crate::throughput::settings_guard::check(tx, realm, MEMORY).await?;
    let (fields, version) = match current {
        Some((old, version, _)) => {
            let old: Value = serde_json::from_str(&old).unwrap_or(Value::Null);
            let session = session.map(str::to_owned).or_else(|| old["session_id"].as_str().map(str::to_owned));
            let enforced = enforced_by.map(str::to_owned).unwrap_or_else(|| old["enforced_by"].as_str().unwrap_or("").to_owned());
            let mut fields = json!({"scope": scope, "text": text, "session_id": session});
            if !enforced.is_empty() {
                fields["enforced_by"] = json!(enforced);
            }
            sqlx::query("UPDATE records SET fields = ?, version = ?, updated_by = ?, updated_at = ? WHERE id = ?")
                .bind(fields.to_string())
                .bind(version + 1)
                .bind(by)
                .bind(now)
                .bind(id)
                .execute(&mut *tx)
                .await?;
            (fields, version + 1)
        }
        None => {
            let mut fields = json!({"scope": scope, "text": text, "session_id": session});
            if let Some(e) = enforced_by.filter(|e| !e.is_empty()) {
                fields["enforced_by"] = json!(e);
            }
            sqlx::query(
                "INSERT INTO records (id, realm, collection, fields, version, created_by, updated_by, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)",
            )
            .bind(id)
            .bind(realm)
            .bind(MEMORY)
            .bind(fields.to_string())
            .bind(by)
            .bind(by)
            .bind(now)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            (fields, 1)
        }
    };
    history(tx, id, version, if version == 1 { "create" } else { "update" }, &fields, by, now).await?;
    crate::throughput::settings_guard::attributed(tx, realm, MEMORY).await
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

/// Applies an agent's MemoryUpdate (while its event is stored).
pub async fn apply(tx: &mut sqlx::SqliteConnection, session_id: &str, u: &c6_proto::MemoryUpdate) -> anyhow::Result<()> {
    // Only an existing durable session can change stored memory. Incognito
    // sessions have no row, even if an event reaches this path by mistake.
    let Some(realm) =
        sqlx::query_scalar::<_, String>("SELECT realm FROM sessions WHERE id = ?").bind(session_id).fetch_optional(&mut *tx).await?
    else {
        return Ok(());
    };
    let by = format!("session:{session_id}");
    match u.op.as_str() {
        "remember" if !u.id.is_empty() && !u.text.trim().is_empty() => {
            let text: String = u.text.trim().chars().take(MAX_TEXT).collect();
            // A session's notes belong to its realm.
            upsert(tx, &u.id, u.scope.trim(), &text, Some(session_id), None, &realm, &by).await
        }
        "forget" => remove(tx, &u.id, &by).await,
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
