//! Which of carbon6's tools a Claude Code session gets over carbon6's MCP
//! server is a setting (docs/background.md §4): automatic unless chosen by
//! hand (in any profile's naming), some loaded up front, with carbon6's
//! guidance for them in Claude Code's system prompt. A running session
//! takes a change up at its next quiet turn: its process starts again,
//! resuming the conversation, never while a background task runs. Claude
//! Code keeps only its coding tools unless the setting says all.
//! A binary of its own: it sets C6_CLAUDE_BIN.

#[path = "support/held_worker.rs"]
mod held_worker;

use std::path::Path;

use c6_api::{Event, EventKind};
use c6_head::HeadConfig;
use c6_testkit::eventually;
use c6_worker::enroll;
use serde_json::{Value, json};

/// A `claude` that stays up between turns and records each start (its
/// arguments), its system prompt, and what carbon6's MCP server offers it.
/// "BGSTART" starts a background task, "BGEND" ends it.
fn fake_claude(dir: &Path) -> std::path::PathBuf {
    let script = r#"#!/bin/sh
[ "$1" = --version ] && exit 0
printf '%s\n' "$(printf '%s' "$*" | tr '\n' ' ')" >> spawns.txt
url=""
while [ $# -gt 0 ]; do
  case "$1" in
    --mcp-config) url=$(printf '%s' "$2" | sed 's/.*"url":"\([^"]*\)".*/\1/');;
    --append-system-prompt) printf '%s' "$2" > system.txt;;
    --append-system-prompt-file) cat "$2" > system.txt;;
  esac
  shift
done
post() { curl -s -X POST -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' --data "$1" "$url"; }
post '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"fake","version":"0"}}}' > init.json
post '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' > tools.json
uuid_of() { printf '%s' "$1" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p'; }
echo_of() { printf '{"type":"user","isReplay":true,"uuid":"%s","message":{"role":"user","content":"echo"},"parent_tool_use_id":null}\n' "$(uuid_of "$1")"; }
say() { printf '{"type":"assistant","message":{"content":[{"type":"text","text":"%s"}],"stop_reason":"end_turn"},"parent_tool_use_id":null}\n' "$1"; }
done_ok() { printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"usage":{"input_tokens":1,"output_tokens":1}}'; }
while read -r line; do
  case "$line" in *'"control_request"'*) continue;; esac
  printf '%s\n' '{"type":"system","subtype":"init"}'
  echo_of "$line"
  case "$line" in
    *LOOKUP*)
      post '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"MemorySearch","arguments":{"query":"build runs"}}}' > memory-search.json
      post "$(printf '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"MemoryOpen","arguments":{"id":"%s"}}}' "$(cat memory-id.txt)")" > memory-open.json
      say "Looked up the note."; done_ok;;
    *BGSTART*)
      printf '%s\n' '{"type":"system","subtype":"task_started","task_id":"bg1","description":"Build","task_type":"local_bash"}'
      say "Started."; done_ok;;
    *BGEND*)
      printf '%s\n' '{"type":"system","subtype":"task_notification","task_id":"bg1","status":"completed","summary":"Built"}'
      say "Finished."; done_ok;;
    *) say "Reply."; done_ok;;
  esac
done
"#;
    let path = dir.join("claude");
    std::fs::write(&path, script).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[tokio::test]
async fn claude_code_gets_carbon6s_tools_and_takes_up_changes() {
    if !c6_testkit::have("curl") {
        return;
    }
    let bins = tempfile::tempdir().unwrap();
    let claude = fake_claude(bins.path());
    // SAFETY: this binary has one test; nothing else reads the variable.
    unsafe { std::env::set_var("C6_CLAUDE_BIN", &claude) };
    c6_testkit::runnable(&claude, &["--version"]).await;
    let (head_dir, state, project) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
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
    let worker = held_worker::HeldWorker::start(state.path()).await;
    let cc: Value = http
        .post(format!("{api}/connections"))
        .json(&json!({"kind": "claude_code", "name": "cc", "base_url": ""}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Automatic by default, with the defaults up front, and what may be chosen.
    let setting: Value = http.get(format!("{api}/settings/claude-code-tools")).send().await.unwrap().json().await.unwrap();
    assert_eq!(setting["automatic"], true);
    assert_eq!(setting["native_all"], false, "Claude Code keeps only its coding tools by default");
    assert_eq!(setting["settings"], json!({"includeCoAuthoredBy": false, "gitAttribution": false}), "no co-author lines by default");
    // Extra settings must be an object, without the keys carbon6 sets.
    for (bad, says) in [
        (json!({"automatic": true, "tools": [], "settings": [1]}), "JSON object"),
        (json!({"automatic": true, "tools": [], "settings": {"hooks": {}, "env": {}}}), "hooks, env"),
    ] {
        let r = http.put(format!("{api}/settings/claude-code-tools")).json(&bad).send().await.unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(r.text().await.unwrap().contains(says));
    }
    assert_eq!(
        setting["core"],
        json!([
            "Task",
            "SendMessage",
            "doc",
            "Work",
            "Carbon6",
            "Remember",
            "Forget",
            "TaskPropose",
            "TaskWithdraw",
            "wait_for",
            "Updates"
        ])
    );
    let available: Vec<&str> = setting["available"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert!(available.contains(&"PublishFile") && !available.contains(&"Bash"), "{available:?}");
    // Not carbon6's to offer: Claude Code has its own (also not up front).
    for bad in [json!({"tools": ["doc", "Bash"]}), json!({"automatic": true, "tools": [], "core": ["Bash"]})] {
        let r = http.put(format!("{api}/settings/claude-code-tools")).json(&bad).send().await.unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(r.text().await.unwrap().contains("Bash"));
    }
    // Chosen by hand, in either naming, two of them up front.
    let choose = async |body: Value| {
        let r = http.put(format!("{api}/settings/claude-code-tools")).json(&body).send().await.unwrap();
        assert!(r.status().is_success(), "{}", r.status());
    };
    choose(json!({"tools": ["doc", "publish_file", "remember", "Forget"], "core": ["doc", "remember"]})).await;
    // A note for the memory guidance to carry.
    let r = http.post(format!("{api}/memories")).json(&json!({"text": "The build runs on thalassa."})).send().await.unwrap();
    assert!(r.status().is_success(), "{}", r.status());
    let note: Value = r.json().await.unwrap();
    std::fs::write(project.path().join("memory-id.txt"), note["id"].as_str().unwrap()).unwrap();

    let s: Value = http
        .post(format!("{api}/sessions"))
        .json(&json!({"worker_id": worker.id, "cwd": project.path().display().to_string(),
            "connection_id": cc["id"], "model": "opus", "prompt": "look around"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = s["id"].as_str().unwrap().to_owned();
    let events = async || -> Vec<Event> { http.get(format!("{api}/sessions/{id}/events")).send().await.unwrap().json().await.unwrap() };
    let turns_ended = async |n: usize| {
        eventually("the turn to end", async || {
            let evs: Vec<Event> = http.get(format!("{api}/sessions/{id}/events")).send().await.ok()?.json().await.ok()?;
            (evs.iter().filter(|e| matches!(e.kind, EventKind::TurnEnded { .. })).count() >= n).then_some(())
        })
        .await
    };
    let send = async |text: &str| {
        let r = http.post(format!("{api}/sessions/{id}/messages")).json(&json!({"text": text})).send().await.unwrap();
        assert!(r.status().is_success(), "{}", r.status());
    };
    let file = |f: &str| std::fs::read_to_string(project.path().join(f)).unwrap();
    let spawns = || file("spawns.txt").lines().count();
    let offered = || -> Vec<(String, bool)> {
        let tools: Value = serde_json::from_str(&file("tools.json")).unwrap();
        tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| (t["name"].as_str().unwrap().to_owned(), t["_meta"]["anthropic/alwaysLoad"] == true))
            .collect()
    };
    let restarts = async || {
        events().await.iter().filter(|e| matches!(&e.kind, EventKind::Notice { title, .. } if title == "Claude Code started again")).count()
    };
    turns_ended(1).await;

    let up_front = |names: &[&str]| -> Vec<(String, bool)> {
        ["doc", "PublishFile", "Remember", "Forget"].iter().map(|n| (n.to_string(), names.contains(n))).collect()
    };
    assert_eq!(offered(), up_front(&["doc", "Remember"]), "only those chosen (no connection for subagents here), two up front");
    let system = file("system.txt");
    assert!(system.starts_with(c6_agent::CLAUDE_CODE_NOTE), "{system}");
    assert!(
        system.contains("# Memory") && system.contains("The build runs on thalassa."),
        "the guidance is in its system prompt: {system}"
    );
    assert_eq!(spawns(), 1, "{}", file("spawns.txt"));
    let first = file("spawns.txt").lines().next().unwrap().to_owned();
    for flag in ["--tools Bash,Read,Write,Edit,ToolSearch ", "--strict-mcp-config", "--setting-sources ", "--disable-slash-commands"] {
        assert!(first.contains(flag), "only its coding tools: {flag} in {first}");
    }
    assert!(first.contains("claude-guard Bash Read Write Edit ToolSearch"), "the guard hook: {first}");
    assert!(first.contains(r#""gitAttribution":false"#) && first.contains(r#""includeCoAuthoredBy":false"#), "the default extras: {first}");

    // Nothing changed: the same process.
    send("again").await;
    turns_ended(2).await;
    assert_eq!(spawns(), 1);

    // A background task runs: a change waits for it.
    send("BGSTART").await;
    turns_ended(3).await;
    choose(json!({"tools": ["doc", "publish_file", "remember", "Forget"], "core": ["doc"]})).await;
    send("hello").await;
    turns_ended(4).await;
    assert_eq!(spawns(), 1, "not while its task runs");
    send("BGEND").await;
    turns_ended(5).await;
    assert_eq!(spawns(), 1);

    // Quiet now: started again with the change, the conversation resumed.
    send("after").await;
    turns_ended(6).await;
    assert_eq!(spawns(), 2);
    assert!(file("spawns.txt").lines().nth(1).unwrap().contains("--resume"), "the conversation continues");
    assert_eq!(offered(), up_front(&["doc"]));
    assert_eq!(restarts().await, 1, "said in the transcript");

    // Automatic: every carbon6 tool the session has.
    choose(json!({"automatic": true, "tools": []})).await;
    send("auto LOOKUP").await;
    turns_ended(7).await;
    assert_eq!(spawns(), 3);
    let names: Vec<String> = offered().into_iter().map(|(n, _)| n).collect();
    assert!(names.len() > 4 && names.contains(&"TaskPropose".to_owned()) && names.contains(&"Work".to_owned()), "{names:?}");
    for name in ["MemoryOpen", "MemorySearch"] {
        assert!(names.iter().any(|n| n == name), "missing Claude Code MCP tool {name}: {names:?}");
    }
    let memory_result = |name| -> Value {
        let reply: Value = serde_json::from_str(&file(name)).unwrap();
        assert_ne!(reply["result"]["isError"], true, "{reply}");
        serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap_or_else(|| panic!("{reply}"))).unwrap()
    };
    let opened = memory_result("memory-open.json");
    let searched = memory_result("memory-search.json");
    assert_eq!(opened["text"], "The build runs on thalassa.");
    assert_eq!(searched["notes"][0]["id"], note["id"]);
    assert!(offered().iter().any(|(n, up)| n == "TaskPropose" && *up), "the defaults up front");
    assert_eq!(restarts().await, 2);

    // The escape hatch: all of Claude Code's own tools, as without carbon6.
    // The extra settings apply there too.
    choose(json!({"automatic": true, "tools": [], "native_all": true, "settings": {"effortLevel": "high"}})).await;
    send("all").await;
    turns_ended(8).await;
    assert_eq!(spawns(), 4);
    let last = file("spawns.txt").lines().last().unwrap().to_owned();
    for flag in ["--tools", "--strict-mcp-config", "--setting-sources", "claude-guard", "includeCoAuthoredBy"] {
        assert!(!last.contains(flag), "{flag} in {last}");
    }
    let settings = last.split_once("--settings ").unwrap().1;
    let settings = serde_json::Deserializer::from_str(settings).into_iter::<Value>().next().unwrap().unwrap();
    assert_eq!(settings["effortLevel"], "high");
    assert_eq!(settings["disableAllHooks"], false);
    let pre = settings["hooks"]["PreToolUse"].as_array().unwrap();
    assert_eq!(pre.len(), 2, "role checks and advisory polling stay independent in native-all mode");
    assert_eq!(pre[0]["matcher"], "Bash");
    assert!(pre[0]["hooks"][0]["command"].as_str().unwrap().contains(" claude-role "));
    assert_eq!(pre[1]["matcher"], "Bash");
    assert!(pre[1]["hooks"][0]["command"].as_str().unwrap().contains(" claude-polling "));
    assert_eq!(settings["hooks"]["PostToolUse"][0]["matcher"], "mcp__carbon6__wait_for");
    // Start from a real template, then attach a contract while idle. This is
    // not a capability runner: only template identity can exempt its commands.
    let template_dir = tempfile::tempdir().unwrap();
    let r = http
        .put(format!("{api}/settings/templates"))
        .json(&json!([{
            "name":"tool-observer", "workers":[worker.name()], "cwd":template_dir.path(),
            "connection":cc["id"], "model":"opus", "agents":true, "prompt":"{{input}}"
        }]))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let launched = c6_head::templates::run(&head.state, "tool-observer", "Template ready", &[], "home").await.unwrap();
    assert!(launched.errors.is_empty());
    let ordinary = &launched.sessions[0];
    let template_turns = async |count: usize| {
        eventually("the ordinary template turn", async || {
            let events: Vec<Event> = http.get(format!("{api}/sessions/{}/events", ordinary.id)).send().await.ok()?.json().await.ok()?;
            (events.iter().filter(|e| matches!(e.kind, EventKind::TurnEnded { .. })).count() >= count).then_some(())
        })
        .await;
    };
    template_turns(1).await;
    assert!(ordinary.labels.iter().any(|label| label == "template:tool-observer"));
    let r = http.post(format!("{api}/projects")).json(&json!({"title":"Hook fixture", "plan":false})).send().await.unwrap();
    assert!(r.status().is_success());
    let project: Value = r.json().await.unwrap();
    let pid = project["id"].as_str().unwrap();
    let browser = reqwest::Client::builder()
        .default_headers(
            [(reqwest::header::HeaderName::from_static("x-c6-realm"), reqwest::header::HeaderValue::from_static("home"))]
                .into_iter()
                .collect(),
        )
        .build()
        .unwrap();
    let capability = |name: &str, template: &str, pattern: &str| {
        json!({"value":{
            "name":name, "description":"Synthetic command observer",
            "location":{"kind":"template", "name":template}, "command_patterns":[pattern],
        "inputs":{"type":"object", "properties":{}}, "result_schema":{"type":"object", "properties":{}}
        }})
    };
    let r = browser
        .put(format!("{api}/projects/{pid}/contract"))
        .json(&json!({
            "expected_version":0, "contract":{"capabilities":[
                capability("own observer", "tool-observer", "fixture-own-command"),
                capability("other observer", "different-template", "fixture-other-command")
            ]}
        }))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{}", r.text().await.unwrap());
    let r = http.post(format!("{api}/projects/{pid}/sessions")).json(&json!({"session":ordinary.id})).send().await.unwrap();
    assert!(r.status().is_success());
    let r =
        http.post(format!("{api}/sessions/{}/messages", ordinary.id)).json(&json!({"text":"Check template hooks"})).send().await.unwrap();
    assert!(r.status().is_success());
    template_turns(2).await;
    let args = std::fs::read_to_string(template_dir.path().join("spawns.txt")).unwrap();
    let settings = args.lines().last().unwrap().split_once("--settings ").unwrap().1;
    let settings = serde_json::Deserializer::from_str(settings).into_iter::<Value>().next().unwrap().unwrap();
    assert!(settings["hooks"]["PreToolUse"].as_array().unwrap().iter().all(|group| {
        group["hooks"].as_array().unwrap().iter().all(|hook| !hook["command"].as_str().unwrap_or_default().contains(" claude-capability "))
    }));
    let command = settings["hooks"]["PostToolUseFailure"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|group| group["hooks"].as_array().unwrap())
        .filter_map(|hook| hook["command"].as_str())
        .find(|command| command.contains(" claude-capability "))
        .expect("unrelated capability keeps its failure-advice hook");
    // Decode configure's single-quoted JSON argument, then exercise the same
    // handler the command hook dispatches to (the test executable is not c6w).
    let policy = command.split_once(" claude-capability '").unwrap().1.strip_suffix('\'').unwrap().replace("'\\''", "'");
    let policy: c6_worker::claude_capability::Policy = serde_json::from_str(&policy).unwrap();
    assert_eq!(policy.capabilities.len(), 1);
    assert_eq!(policy.capabilities[0].name, "other observer");
    let hook_state = template_dir.path().join("hook-state.json");
    let hook = |event: &str, command: &str| {
        c6_worker::claude_capability::handle(
            &policy,
            &hook_state,
            &json!({
                "hook_event_name":event, "session_id":ordinary.id, "tool_name":"Bash", "tool_input":{"command":command},
                "error":"Exit code 3\nSynthetic failure", "is_interrupt":false
            })
            .to_string(),
        )
        .unwrap()
    };
    for event in ["PreToolUse", "PostToolUse"] {
        assert!(hook(event, "fixture-other-command").is_none(), "no verdict before execution or advice on success");
    }
    assert!(hook("PostToolUseFailure", "fixture-own-command").is_none(), "template's own failure stays exempt");
    let advice = hook("PostToolUseFailure", "fixture-other-command").expect("unrelated capability still offers advice");
    assert!(advice["hookSpecificOutput"]["additionalContext"].as_str().unwrap().contains("other observer"));
    for field in ["permissionDecision", "permissionDecisionReason", "decision", "continue"] {
        assert!(advice.get(field).is_none() && advice["hookSpecificOutput"].get(field).is_none(), "advice must never carry {field}");
    }
    assert!(hook("PostToolUseFailure", "fixture-other-command").is_none(), "second failure in the same turn is silent");
    worker.stop();
    head.shutdown().await.unwrap();
}
