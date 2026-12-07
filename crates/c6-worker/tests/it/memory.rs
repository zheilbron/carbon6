//! Memory: notes reach sessions whose labels match their scope; agents
//! add, correct and remove them; the next session sees the change.

use c6_api::Connection;
use c6_head::HeadConfig;
use c6_testkit::eventually;
use c6_testkit::{MockLlm, Reply};
use c6_worker::{ConnState, Identity, Worker, conn, enroll};
use serde_json::json;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn memory_carries_across_sessions() {
    let mock = MockLlm::start().await;
    let (head_dir, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let head = c6_head::start(HeadConfig {
        data_dir: head_dir.path().to_owned(),
        bind: vec!["127.0.0.1".parse().unwrap()],
        ui_port: 0,
        worker_port: 0,
        auth: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
    let http = reqwest::Client::new();
    let e = c6_head::api::new_enrollment(&head.state, None).await.unwrap();
    enroll::enroll(&e.token).await.unwrap().save(state.path()).unwrap();
    let worker = Worker::open(state.path(), Identity::load(state.path()).unwrap()).await.unwrap();
    let (tx, mut rx) = watch::channel(ConnState::Connecting);
    let stop = CancellationToken::new();
    tokio::spawn(conn::run(worker.clone(), tx, stop.clone()));
    c6_testkit::within("the worker to attach", rx.wait_for(|s| matches!(s, ConnState::Attached { .. }))).await.unwrap();
    let conn: Connection = http
        .post(format!("{api}/connections"))
        .json(&json!({"name": "m", "base_url": mock.base_url()}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let note = |v: serde_json::Value| {
        let (http, url) = (http.clone(), format!("{api}/memories"));
        async move { http.post(url).json(&v).send().await.unwrap() }
    };
    assert_eq!(note(json!({"text": "", "scope": ""})).await.status(), reqwest::StatusCode::BAD_REQUEST);
    note(json!({"text": "The user likes short answers.", "scope": ""})).await;
    note(json!({"text": "Acme's staging is at staging.acme.test.", "scope": "client:acme"})).await;
    let py: serde_json::Value = note(json!({"text": "Use uv for Python.", "scope": "python"})).await.json().await.unwrap();
    let py_id = py["id"].as_str().unwrap().to_owned();

    let wid = worker.identity.meta.worker_id.0;
    mock.push(Reply::ToolCalls(vec![
        (
            "remember".into(),
            r#"{"text":"Acme's database listens on port 5433.","scope":"client:acme","summary":"Acme DB: use 5433"}"#.into(),
        ),
        ("forget".into(), format!(r#"{{"id":"{py_id}"}}"#)),
    ]));
    mock.push(Reply::Text("Noted.".into()));
    let start = |prompt: &str| {
        let (http, url) = (http.clone(), format!("{api}/sessions"));
        let body =
            json!({"worker_id": wid, "cwd": "", "connection_id": conn.id, "model": "m", "prompt": prompt, "labels": ["client:acme"]});
        async move { http.post(url).json(&body).send().await.unwrap() }
    };
    start("set up").await;
    eventually("first session", async || (mock.requests().len() == 2).then_some(())).await;
    let system = mock.requests()[0]["messages"][0]["content"].as_str().unwrap().to_owned();
    assert!(system.contains("# Memory") && system.contains("(client:acme) Acme's staging is at staging.acme.test."), "{system}");
    assert!(system.contains("(all) The user likes short answers.") && !system.contains("Use uv"), "{system}");

    // The agent's changes reach the head.
    let notes: serde_json::Value = eventually("notes updated", async || {
        let n: serde_json::Value = http.get(format!("{api}/memories")).send().await.ok()?.json().await.ok()?;
        (n.to_string().contains("port 5433") && !n.to_string().contains("Use uv")).then_some(n)
    })
    .await;
    let new = notes.as_array().unwrap().iter().find(|n| n["text"].as_str().unwrap().contains("5433")).unwrap();
    assert_eq!(new["scope"], "client:acme");
    assert_eq!(new["summary"], "Acme DB: use 5433");
    assert!(new["session_id"].is_string(), "remembers who wrote it");

    // The next session starts with it.
    mock.push(Reply::Text("ok".into()));
    start("next").await;
    eventually("second session", async || (mock.requests().len() == 3).then_some(())).await;
    let system = mock.requests()[2]["messages"][0]["content"].as_str().unwrap().to_owned();
    assert!(system.contains("Acme's database listens on port 5433."), "{system}");

    stop.cancel();
    head.shutdown().await.unwrap();
}

#[tokio::test]
async fn memory_lookup_reads_live_notes_with_session_scope_and_bounded_pages() {
    use c6_api::{Event, EventKind, Memory, Session};
    use serde_json::Value;

    let mock = MockLlm::start().await;
    let (data, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let head = c6_head::start(HeadConfig {
        data_dir: data.path().to_owned(),
        bind: vec!["127.0.0.1".parse().unwrap()],
        ui_port: 0,
        worker_port: 0,
        auth: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
    let http = reqwest::Client::new();
    let e = c6_head::api::new_enrollment(&head.state, None).await.unwrap();
    enroll::enroll(&e.token).await.unwrap().save(state.path()).unwrap();
    let worker = Worker::open(state.path(), Identity::load(state.path()).unwrap()).await.unwrap();
    let wid = worker.identity.meta.worker_id;
    let (tx, mut rx) = watch::channel(ConnState::Connecting);
    let stop = CancellationToken::new();
    let run = tokio::spawn(conn::run(worker, tx, stop.clone()));
    c6_testkit::within("the worker to attach", rx.wait_for(|s| matches!(s, ConnState::Attached { .. }))).await.unwrap();
    let connection: Connection = http
        .post(format!("{api}/connections"))
        .json(&json!({"name": "memory lookup mock", "base_url": mock.base_url()}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let note = async |value: Value| -> Memory {
        http.post(format!("{api}/memories")).json(&value).send().await.unwrap().error_for_status().unwrap().json().await.unwrap()
    };
    let first = note(json!({"text":"Old synthetic lookup value", "scope":"client:lookup"})).await;
    let hidden = note(json!({"text":"synthetic lookup different label", "scope":"client:hidden", "topic":"lookup"})).await;
    let project = note(json!({"text":"synthetic lookup private project", "scope":"project:lookup-only", "topic":"lookup"})).await;
    let topology = note(json!({"text":"synthetic lookup private topology", "scope":"topology:lookup-only", "topic":"lookup"})).await;
    let foreign = c6_head::memory::put(
        &head.state,
        Memory { text: "synthetic lookup different realm".into(), ..Default::default() },
        "lookup-foreign",
    )
    .await
    .unwrap();

    mock.push(Reply::Text("Ready.".into()));
    let session: Session = http
        .post(format!("{api}/sessions"))
        .json(&json!({"worker_id":wid.0,"cwd":"","connection_id":connection.id,"model":"m",
            "labels":["client:lookup","project:lookup-only","topology:lookup-only"],"prompt":"Start the lookup test"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_url = format!("{api}/sessions/{}", session.id);
    let turns_ended = async |n: usize| {
        eventually("lookup turn ended", async || {
            let events: Vec<Event> = http.get(format!("{session_url}/events")).send().await.ok()?.json().await.ok()?;
            (events.iter().filter(|e| matches!(e.kind, EventKind::TurnEnded { .. })).count() >= n).then_some(())
        })
        .await;
    };
    turns_ended(1).await;
    let reqs = mock.requests();
    let tools = reqs[0]["tools"].as_array().unwrap();
    for name in ["memory_open", "memory_search"] {
        assert!(tools.iter().any(|t| t["function"]["name"] == name), "missing built-in tool {name}");
    }

    let call = async |turn: usize, name: &str, args: Value| -> String {
        let requests = mock.requests().len();
        mock.push(Reply::ToolCalls(vec![(name.into(), args.to_string())]));
        mock.push(Reply::Text("Done.".into()));
        http.post(format!("{session_url}/messages"))
            .json(&json!({"text":format!("Look up synthetic case {turn}")}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        turns_ended(turn).await;
        let log = mock.requests();
        log[requests + 1]["messages"].as_array().unwrap().iter().rev().find(|m| m["role"] == "tool").unwrap()["content"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    let first_url = format!("{api}/memories/{}", first.id);
    let live_text = format!("New synthetic lookup value {}", "x".repeat(700));
    http.put(&first_url)
        .json(&json!({"text":live_text,"scope":"client:lookup","topic":"lookup"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let opened = call(2, "memory_open", json!({"id":first.id})).await;
    let opened: Value = serde_json::from_str(&opened).unwrap_or_else(|_| panic!("open did not return a note: {opened}"));
    assert_eq!(opened["text"], live_text);

    for i in 0..11 {
        note(json!({"text":format!("synthetic lookup {i}"),"topic":"lookup"})).await;
    }
    note(json!({"text":"synthetic lookup wrong topic","topic":"other"})).await;
    let query = json!({"query":"SYNTHETIC Lookup","topic":"lookup"});
    let page = call(3, "memory_search", query.clone()).await;
    assert_eq!(page, call(4, "memory_search", query.clone()).await, "unchanged live queries should page deterministically");
    let page: Value = serde_json::from_str(&page).unwrap();
    let mut next = query;
    next["offset"] = page["next_offset"].clone();
    assert_eq!(next["offset"], 10);
    let tail = call(5, "memory_search", next).await;
    let tail: Value = serde_json::from_str(&tail).unwrap();
    assert!(tail["next_offset"].is_null());
    let mut hits = page["notes"].as_array().unwrap().clone();
    assert_eq!(hits.len(), 10);
    hits.extend(tail["notes"].as_array().unwrap().iter().cloned());
    assert_eq!(hits.len(), 12);
    assert_eq!(hits.iter().map(|n| n["id"].as_str().unwrap()).collect::<std::collections::HashSet<_>>().len(), 12);
    let edited = hits.iter().find(|n| n["id"] == first.id).unwrap();
    assert!(edited["preview"].as_str().unwrap().contains("New synthetic lookup value"));
    assert!(edited["preview"].as_str().unwrap().len() < live_text.len() && edited.get("text").is_none());
    assert!(hits.iter().all(|n| !n.to_string().contains("different label") && !n.to_string().contains("wrong topic")));

    http.delete(&first_url).send().await.unwrap().error_for_status().unwrap();
    let missing = call(6, "memory_open", json!({"id":first.id})).await;
    assert!(missing.to_lowercase().contains("not found"), "deleted note: {missing}");
    assert_eq!(missing, call(7, "memory_open", json!({"id":hidden.id,"labels":["client:hidden"]})).await);
    assert_eq!(missing, call(8, "memory_open", json!({"id":foreign.id,"realm":"lookup-foreign"})).await);
    assert_eq!(missing, call(9, "memory_open", json!({"id":project.id,"project":"lookup-only"})).await);
    assert_eq!(missing, call(10, "memory_open", json!({"id":topology.id,"topology":"lookup-only"})).await);
    let after = call(11, "memory_search", json!({"query":"New synthetic lookup value"})).await;
    assert_eq!(serde_json::from_str::<Value>(&after).unwrap()["notes"], json!([]));

    // The RPC follows the worker/session binding before using the note id.
    let mine = json!({"session_id":session.id,"id":hidden.id});
    let absent = json!({"session_id":"unknown-session","id":hidden.id});
    let wrong_worker = c6_head::fabric::handle(&head.state, c6_core::WorkerId::new(), "session.memory_open", mine).await.unwrap_err();
    let unknown = c6_head::fabric::handle(&head.state, wid, "session.memory_open", absent).await.unwrap_err();
    assert_eq!(wrong_worker.to_string(), unknown.to_string());

    stop.cancel();
    run.await.unwrap().unwrap();
    head.shutdown().await.unwrap();
}

#[tokio::test]
async fn first_worktree_request_and_live_lookup_use_actual_placement() {
    let mock = MockLlm::start().await;
    let (head_dir, state, repo) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let checkout = repo.path().join("scope-test-repo");
    std::fs::create_dir_all(checkout.join("sub")).unwrap();
    std::fs::write(checkout.join("sub/file"), "worktree fixture").unwrap();
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "sub/file"],
        &["-c", "user.name=Test", "-c", "user.email=test@example.test", "-c", "commit.gpgSign=false", "commit", "-qm", "init"],
        &["remote", "add", "origin", "https://example.test/acme/actual.git"],
    ] {
        let git = tokio::process::Command::new("git").current_dir(&checkout).args(args).output().await.unwrap();
        assert!(git.status.success(), "{}", String::from_utf8_lossy(&git.stderr));
    }

    let head = c6_head::start(HeadConfig {
        data_dir: head_dir.path().to_owned(),
        bind: vec!["127.0.0.1".parse().unwrap()],
        ui_port: 0,
        worker_port: 0,
        auth: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
    let http = reqwest::Client::new();
    let post = |path: &str, body| {
        let (http, url) = (http.clone(), format!("{api}/{path}"));
        async move {
            let r = http.post(url).json(&body).send().await.unwrap();
            assert!(r.status().is_success(), "{}", r.text().await.unwrap());
            r.json::<serde_json::Value>().await.unwrap()
        }
    };
    let enrollment = c6_head::api::new_enrollment(&head.state, None).await.unwrap();
    enroll::enroll(&enrollment.token).await.unwrap().save(state.path()).unwrap();
    let worker = crate::open_worker(state.path()).await;
    let (tx, mut rx) = watch::channel(ConnState::Connecting);
    let stop = CancellationToken::new();
    let worker_task = tokio::spawn(conn::run(worker.clone(), tx, stop.clone()));
    c6_testkit::within("the placement-test worker to attach", rx.wait_for(|s| matches!(s, ConnState::Attached { .. }))).await.unwrap();
    let connection = post("connections", json!({"name":"m", "base_url":mock.base_url()})).await;

    let actual_folder = state.path().canonicalize().unwrap().join("worktrees/scope-test-repo");
    let source_folder = checkout.canonicalize().unwrap();
    let repo_note = "placement-witness: from the real repo";
    let worktree_note = "placement-witness: from the actual worktree folder";
    let wrong_repo = "placement-witness: from a lookalike repo";
    let wrong_folder = "placement-witness: from the source checkout only";
    let mut ids = Vec::new();
    for (text, scope) in [
        (repo_note, "repo:example.test/acme/actual".to_owned()),
        (worktree_note, format!("folder:{}", actual_folder.display())),
        (wrong_repo, "repo:example.test/acme/act".to_owned()),
        (wrong_folder, format!("folder:{}", source_folder.display())),
    ] {
        let row = post("memories", json!({"text":text, "scope":scope})).await;
        ids.push(row["id"].as_str().unwrap().to_owned());
    }

    mock.push(Reply::ToolCalls(vec![
        ("memory_search".into(), json!({"query":"placement-witness"}).to_string()),
        ("memory_open".into(), json!({"id":ids[1]}).to_string()),
    ]));
    mock.push(Reply::Text("The placement notes match.".into()));
    post(
        "sessions",
        json!({"worker_id":worker.identity.meta.worker_id.0, "cwd":source_folder.join("sub"), "connection_id":connection["id"],
            "model":"m", "prompt":"Check my placement notes.", "worktree":true}),
    )
    .await;

    // Inspect the first actual provider request, not the persisted session
    // prompt or a later turn. No caller labels were supplied.
    let first = eventually("the first worktree provider request", async || mock.requests().into_iter().next()).await;
    let system = first["messages"][0]["content"].as_str().unwrap();
    assert!(system.contains(&format!("(folder:{}) {worktree_note}", actual_folder.display())), "{system}");
    assert!(system.contains(repo_note), "{system}");
    assert!(!system.contains(wrong_repo) && !system.contains(wrong_folder), "{system}");
    let followup = eventually("the live lookup tool results", async || mock.requests().into_iter().nth(1)).await;
    let results: Vec<_> = followup["messages"].as_array().unwrap().iter().filter(|m| m["role"] == "tool").collect();
    assert_eq!(results.len(), 2, "{followup}");
    let parsed: Vec<serde_json::Value> = results
        .iter()
        .map(|r| serde_json::from_str(r["content"].as_str().unwrap()).unwrap_or_else(|e| panic!("invalid live memory result: {e}: {r}")))
        .collect();
    let search = parsed.iter().find_map(|r| r["notes"].as_array()).expect("the live search result");
    let mut found: Vec<_> = search.iter().map(|r| r["id"].as_str().unwrap()).collect();
    found.sort_unstable();
    let mut expected = [ids[0].as_str(), ids[1].as_str()];
    expected.sort_unstable();
    assert_eq!(found.as_slice(), expected.as_slice(), "{parsed:?}");
    assert!(parsed.iter().any(|r| r["id"] == ids[1].as_str() && r["text"] == worktree_note), "{parsed:?}");

    stop.cancel();
    c6_testkit::within("the placement-test worker to stop", worker_task).await.unwrap().unwrap();
    head.shutdown().await.unwrap();
}
