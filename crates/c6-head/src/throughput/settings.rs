//! Human-reviewed throughput trials for realm-owned settings. The existing
//! editor writers check the snapshot token and attribute the accepted trial
//! in the same transaction as the change.

use anyhow::{Result, ensure};
use c6_api::{Decision, DecisionIn, DecisionOption, Hook, Memory, Policy, SkillDef, topology::Topology};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};

use super::{Evidence, evidence_key, proposals, repeated, scope, settings_guard};
use crate::realms::{Caller, ROOT};
use crate::store::{SETTINGS_REALM, SessionRow};
use crate::{HeadState, bad_request, forbidden, lists, memory, prompts, sessions};

pub(super) const SOURCE: &str = "topology-throughput-setting";
pub(super) const REF_PREFIX: &str = "settings-proposal:";
const MAX_SETTING: usize = 32_000;
const MAX_CONTEXT: usize = 12_000;
// Only these generic prompts may be proposed, never throughput's own prompt
// or executable decision handling. Decision wording remains human-reviewed
// through the same snapshot/CAS and accepted-writer paths as session guidance.
const GUIDANCE_KEYS: &[&str] =
    &["session.carbon6", "session.task_batch", "topology.lead", "topology.role", "decision.rewrite", "decision.guidance"];

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Target {
    Memory {
        #[serde(default)]
        id: String,
    },
    Policy,
    Hook,
    Skill,
    ToolGuidance {
        key: String,
    },
}

impl Target {
    fn kind(&self) -> &'static str {
        match self {
            Self::Memory { .. } => "memory",
            Self::Policy => "policy",
            Self::Hook => "hook",
            Self::Skill => "skill",
            Self::ToolGuidance { .. } => "tool_guidance",
        }
    }

    fn collection(&self) -> &'static str {
        match self {
            Self::Memory { .. } => lists::MEMORY,
            Self::Policy => sessions::POLICIES,
            Self::Hook => sessions::HOOKS,
            Self::Skill => sessions::SKILLS,
            Self::ToolGuidance { .. } => prompts::PROMPTS,
        }
    }

    fn is_list(&self) -> bool {
        matches!(self, Self::Policy | Self::Hook | Self::Skill)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    target: Target,
    before: Value,
    after: Value,
    expected_version: Value,
}

fn string<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_default()
}

fn guidance(key: &str) -> Result<&'static prompts::Prompt> {
    prompts::DEFAULTS
        .iter()
        .find(|p| p.name == key && GUIDANCE_KEYS.contains(&p.name))
        .ok_or_else(|| bad_request("unknown or unsupported tool guidance prompt"))
}

/// Read only local content, never root/instance overlays. A prompt without
/// a local override is null even when its effective body is nonempty.
async fn snapshot(conn: &mut SqliteConnection, realm: &str, target: &Target) -> Result<Value> {
    let collection = target.collection();
    match target {
        Target::Memory { id } => {
            let row = sqlx::query("SELECT realm, fields FROM records WHERE collection=? AND id=?")
                .bind(collection)
                .bind(id)
                .fetch_optional(conn)
                .await?;
            let Some(row) = row else { return Ok(Value::Null) };
            if row.get::<String, _>("realm") != realm {
                return Err(bad_request("the memory target is not owned by this realm"));
            }
            let f: Value = serde_json::from_str(&row.get::<String, _>("fields"))?;
            if f["always"].as_bool() == Some(true) || f["root_approved"].as_bool() == Some(true) {
                return Err(bad_request("throughput trials cannot edit pinned or globally published notes"));
            }
            Ok(json!(Memory {
                id: id.clone(),
                scope: string(&f, "scope").into(),
                text: string(&f, "text").into(),
                session_id: f["session_id"].as_str().map(str::to_owned),
                enforced_by: string(&f, "enforced_by").into(),
                updated_at: 0, // Compare content; a write changes the timestamp.
                summary: string(&f, "summary").into(),
                topic: string(&f, "topic").into(),
                ..Default::default()
            }))
        }
        Target::ToolGuidance { key } => {
            let default = guidance(key)?.default;
            let body: Option<String> = sqlx::query_scalar(
                "SELECT json_extract(fields,'$.body') FROM records WHERE realm=? AND collection=? AND json_extract(fields,'$.name')=?",
            )
            .bind(realm)
            .bind(collection)
            .bind(key)
            .fetch_optional(conn)
            .await?;
            Ok(json!(body.filter(|body| realm != ROOT || body != default)))
        }
        _ => {
            let rows: Vec<String> =
                sqlx::query_scalar("SELECT fields FROM records WHERE realm=? AND collection=? ORDER BY position, created_at, id")
                    .bind(realm)
                    .bind(collection)
                    .fetch_all(conn)
                    .await?;
            Ok(Value::Array(rows.iter().map(|row| serde_json::from_str(row)).collect::<serde_json::Result<_>>()?))
        }
    }
}

async fn read(st: &HeadState, realm: &str, target: &Target) -> Result<(Value, Value)> {
    let mut tx = st.store.pool.begin().await?;
    let value = snapshot(&mut tx, realm, target).await?;
    let version = settings_guard::version(&mut tx, realm, target.collection()).await?;
    tx.commit().await?;
    Ok((value, version))
}

fn label(scope: &str, project: Option<&str>, topology: &str) -> Result<String> {
    let (kind, id) = match scope {
        "project" => ("project", project.ok_or_else(|| bad_request("no project for this session"))?),
        "topology" if project.is_none() => ("topology", topology),
        _ => return Err(bad_request("settings proposal scope must be project or topology")),
    };
    if id.is_empty() || id.contains(char::is_whitespace) || id.contains(',') {
        return Err(bad_request("invalid settings proposal scope id"));
    }
    Ok(format!("{kind}:{id}"))
}

fn editable_entry(target: &Target, entry: &Value, required: &str) -> bool {
    // WorkEnded runs on a separate path that does not consume the
    // session-spec selectors. Never originate or modify such hooks here.
    if matches!(target, Target::Hook) && entry["event"] == "WorkEnded" {
        return false;
    }
    let selectors = entry["applies_to"].as_array().into_iter().flatten().filter_map(Value::as_str);
    let mut exact = false;
    for selector in selectors {
        exact |= selector == required;
        let trimmed = selector.trim();
        if (trimmed.starts_with("project:") || trimmed.starts_with("topology:")) && trimmed != required {
            // A multi-scope entry may reveal another project's settings.
            return false;
        }
    }
    exact
}

fn scoped_entries(target: &Target, full: &Value, required: &str) -> Vec<Value> {
    full.as_array().into_iter().flatten().filter(|x| editable_entry(target, x, required)).cloned().collect()
}

fn merge_slice(target: &Target, before: &Value, proposed: &Value, required: &str) -> Result<Value> {
    let slice = proposed.as_array().ok_or_else(|| bad_request("a list setting needs its complete scoped slice as an array"))?;
    if slice.iter().any(|x| !editable_entry(target, x, required)) {
        return Err(bad_request("list proposals may only replace entries in the exact scope; WorkEnded hooks cannot be proposed"));
    }
    let entries = before.as_array().ok_or_else(|| bad_request("invalid stored settings list"))?;
    let last = entries.iter().rposition(|x| editable_entry(target, x, required));
    let mut remaining = slice.iter().cloned();
    let mut merged = Vec::new();
    for (i, entry) in entries.iter().enumerate() {
        if editable_entry(target, entry, required) {
            merged.extend(remaining.next());
            if Some(i) == last {
                merged.extend(remaining.by_ref());
            }
        } else {
            merged.push(entry.clone());
        }
    }
    merged.extend(remaining);
    Ok(Value::Array(merged))
}

/// Scope filtering must leave the same values, order and multiplicity for
/// all out-of-scope sessions. Compare against the exact editor output; it
/// must not silently normalize unrelated legacy entries, either.
fn scoped_list<T: for<'de> Deserialize<'de> + Serialize>(target: &Target, before: &Value, after: &Value, required: &str) -> Result<Value> {
    let normalized = serde_json::to_value(serde_json::from_value::<Vec<T>>(after.clone())?)?;
    let outside =
        |v: &Value| v.as_array().into_iter().flatten().filter(|x| !editable_entry(target, x, required)).cloned().collect::<Vec<_>>();
    let immutable = outside(before);
    if immutable != outside(&normalized) {
        return Err(bad_request("the settings editor cannot preserve unrelated list entries exactly"));
    }
    if &normalized != before {
        let list = lists::list(target.collection()).ok_or_else(|| bad_request("invalid settings collection"))?;
        let identities = immutable.iter().map(|x| lists::identity(list, x)).collect::<std::collections::HashSet<_>>();
        if [before, &normalized].into_iter().any(|v| {
            v.as_array()
                .into_iter()
                .flatten()
                .filter(|x| editable_entry(target, x, required))
                .any(|x| identities.contains(&lists::identity(list, x)))
        }) {
            return Err(bad_request("an in-scope entry shares its editor identity with an unrelated entry"));
        }
    }
    Ok(normalized)
}

fn normalize(realm: &str, target: &Target, before: &Value, after: &Value, required: &str) -> Result<Value> {
    match target {
        Target::Policy => scoped_list::<Policy>(target, before, after, required),
        Target::Hook => scoped_list::<Hook>(target, before, after, required),
        Target::Skill => scoped_list::<SkillDef>(target, before, after, required),
        Target::Memory { id } => {
            if id.is_empty() || (!before.is_null() && before["scope"] != required) {
                return Err(bad_request("the memory target must be owned by the exact scope"));
            }
            if !string(before, "enforced_by").is_empty() {
                return Err(bad_request("throughput trials cannot edit enforced memory standards"));
            }
            if after.is_null() {
                if !before["session_id"].is_null() {
                    return Err(bad_request("deleting a session-authored note would prevent exact restoration"));
                }
                return Ok(Value::Null);
            }
            let mut m: Memory = serde_json::from_value(after.clone())?;
            if (!m.id.is_empty() && m.id != *id) || m.scope != required || !m.enforced_by.trim().is_empty() || m.always {
                return Err(bad_request("memory must be a plain note with the matching id and exact scope"));
            }
            let session_id = before["session_id"].as_str().map(str::to_owned);
            if m.session_id.is_some() && m.session_id != session_id {
                return Err(bad_request("cannot change memory session attribution"));
            }
            m.session_id = session_id;
            m.id = id.clone();
            m.updated_at = 0;
            m.enforced_by.clear();
            m.text = m.text.trim().to_owned();
            m.summary = m.summary.trim().to_owned();
            m.topic = m.topic.trim().to_owned();
            if m.text != string(before, "text") && m.summary == string(before, "summary") {
                m.summary.clear();
            }
            if m.text.is_empty() || m.text.len() > memory::MAX_TEXT {
                return Err(bad_request("invalid memory text length"));
            }
            Ok(json!(m))
        }
        Target::ToolGuidance { key } => {
            let prompt = guidance(key)?;
            if !required.starts_with("topology:") {
                return Err(bad_request("tool guidance is realm-wide; use project memory or a project skill instead"));
            }
            if after.is_null() {
                return Ok(Value::Null);
            }
            let body = after.as_str().ok_or_else(|| bad_request("tool guidance must be a prompt body string or null"))?;
            if body.trim().is_empty() || (realm == ROOT && body == prompt.default) {
                return Ok(Value::Null);
            }
            let placeholders: &[&str] = match key.as_str() {
                "topology.lead" => &["{{name}}", "{{playbook}}", "{{roles}}"],
                "topology.role" => &["{{role}}", "{{prompt}}", "{{capabilities}}"],
                "session.task_batch" => &["{{tasks}}"],
                _ => &[],
            };
            if placeholders.iter().any(|p| !body.contains(*p)) {
                return Err(bad_request("tool guidance must keep the prompt's required placeholders"));
            }
            Ok(json!(body))
        }
    }
}

fn hash(v: &Value) -> [u8; 32] {
    Sha256::digest(v.to_string().as_bytes()).into()
}

fn reference(realm: &str, topology: &str, required: &str, edit: &Edit, reverting: Option<i64>) -> String {
    // Stable open-card deduplication, including the snapshot version. UUID
    // v8 is reserved for application-defined UUIDs.
    let mut id = [0; 16];
    id.copy_from_slice(&hash(&json!([realm, topology, required, edit, reverting]))[..16]);
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    format!("{REF_PREFIX}{}", uuid::Uuid::from_bytes(id))
}

pub(super) async fn propose(st: &HeadState, lead: &SessionRow, e: &Evidence, answer: &Value, offered: &Value, now: i64) -> Result<bool> {
    let kind = string(answer, "kind");
    if !matches!(kind, "memory" | "policy" | "hook" | "skill" | "tool_guidance") {
        if answer.get("target").is_some() {
            return Err(bad_request("unknown settings proposal kind"));
        }
        return Ok(false);
    }
    let scope_name = string(answer, "scope");
    let (project, contract) = sessions::session_project(st, lead, None).await?;
    let project = project.as_deref().filter(|_| scope_name == "project");
    let required = label(scope_name, project, &e.topology.id)?;
    let mut target: Target = serde_json::from_value(answer["target"].clone())?;
    if target.kind() != kind {
        return Err(bad_request("settings proposal kind must match its target"));
    }
    let scope_offered =
        offered["scope_labels"].as_array().is_some_and(|labels| labels.iter().any(|v| v.as_str() == Some(required.as_str())));
    let target_offered = match &target {
        Target::Memory { id } => {
            id.is_empty() || offered["memory"].as_array().is_some_and(|notes| notes.iter().any(|n| n["id"].as_str() == Some(id.as_str())))
        }
        Target::ToolGuidance { key } => offered["tool_guidance"].as_object().is_some_and(|values| values.contains_key(key)),
        _ => offered["list_slices"][required.as_str()][target.kind()].is_array(),
    };
    if !scope_offered || !target_offered {
        return Err(bad_request("the setting target or scope was not offered in this wording context"));
    }
    let after = answer.get("after").ok_or_else(|| bad_request("missing settings proposal after value"))?;
    let effect = string(answer, "effect").trim();
    if effect.is_empty() || effect.len() > 4_000 || after.to_string().len() > MAX_SETTING {
        return Err(bad_request("settings proposals need a bounded edit and a nonempty expected effect"));
    }
    let mut allocated = false;
    if let Target::Memory { id } = &mut target
        && id.is_empty()
    {
        *id = format!("trial-{}", hex::encode(&hash(&json!([lead.realm, required, string(after, "text").trim()]))[..16]));
        allocated = true;
    }
    let (before, expected_version) = read(st, &lead.realm, &target).await?;
    if expected_version != offered["versions"][target.collection()] {
        return Err(bad_request("the setting changed while this proposal was being worded; request fresh evidence"));
    }
    if matches!(target, Target::Memory { .. }) && before.is_null() && !allocated {
        return Err(bad_request("unknown memory target; use an empty id to create a note"));
    }
    let candidate = if target.is_list() { merge_slice(&target, &before, after, &required)? } else { after.clone() };
    let after = normalize(&lead.realm, &target, &before, &candidate, &required)?;
    if before != after && normalize(&lead.realm, &target, &after, &before, &required)? != before {
        return Err(bad_request("the settings editor cannot restore the previous value exactly"));
    }
    let (display_before, display_after, _) = display_change(&target, &required, &before, &after);
    if scope_name == "topology" && is_project_setting(lead, e, contract.as_ref().map(|c| &c.content), &display_before, &display_after)? {
        return Err(bad_request(
            "project-specific settings need project scope; use a project skill or memory for project-specific tool guidance",
        ));
    }
    open(st, &lead.realm, &lead.id, e, scope_name, project, &required, Edit { target, before, after, expected_version }, effect, None, now)
        .await?;
    Ok(true)
}

fn is_project_setting(
    lead: &SessionRow,
    e: &Evidence,
    contract: Option<&c6_api::project_contract::ContractContent>,
    before: &Value,
    after: &Value,
) -> Result<bool> {
    // Inspect only changed fragments. Existing project-specific entries on a
    // whole-list target are not reclassified when they are left untouched.
    let mut old = e.topology.clone();
    let mut new = e.topology.clone();
    old.playbook = serde_json::to_string_pretty(before)?;
    new.playbook = serde_json::to_string_pretty(after)?;
    Ok(scope::is_project_edit(
        &old,
        &new,
        contract,
        &lead.repo,
        &lead.cwd,
        &lead.folder,
        e.details.iter().filter_map(|d| d.batch.branch.as_deref()),
    ))
}

fn display_change(target: &Target, required: &str, before: &Value, after: &Value) -> (Value, Value, Option<usize>) {
    if !target.is_list() {
        return (before.clone(), after.clone(), None);
    }
    let before = scoped_entries(target, before, required);
    let after = scoped_entries(target, after, required);
    let prefix = before.iter().zip(&after).take_while(|(a, b)| a == b).count();
    let suffix = before[prefix..].iter().rev().zip(after[prefix..].iter().rev()).take_while(|(a, b)| a == b).count();
    (json!(&before[prefix..before.len() - suffix]), json!(&after[prefix..after.len() - suffix]), Some(prefix + 1))
}

fn diff(edit: &Edit, label: &str) -> Result<String> {
    let (before, after, start) = display_change(&edit.target, label, &edit.before, &edit.after);
    let target = serde_json::to_string(&edit.target)?;
    let before = serde_json::to_string_pretty(&before)?;
    let after = serde_json::to_string_pretty(&after)?;
    ensure!(before.len() <= MAX_SETTING && after.len() <= MAX_SETTING, "settings proposal exceeds its review bound");
    let mut out = format!("```diff\n--- {target} ({label})\n+++ {target} ({label})\n");
    if let Some(start) = start {
        out.push_str(&format!("@@ scoped slice starting at entry {start} @@\n"));
    }
    for (prefix, value) in [('-', before), ('+', after)] {
        for line in value.lines() {
            out.push(prefix);
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str("```");
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn open(
    st: &HeadState,
    realm: &str,
    board_lead: &str,
    e: &Evidence,
    scope_name: &str,
    project: Option<&str>,
    required: &str,
    edit: Edit,
    effect: &str,
    reverting: Option<i64>,
    now: i64,
) -> Result<()> {
    if edit.before == edit.after {
        return Ok(());
    }
    let edit_diff = diff(&edit, required)?;
    let key = evidence_key(e);
    let cards = proposals(st, realm, &e.topology.id).await?;
    if (reverting.is_none() && repeated(&cards, &edit_diff, &key, project, now))
        || cards.iter().any(|d| {
            let p = &d.context["topology_proposal"];
            d.source == SOURCE
                && ((reverting.is_some() && p["reverting"].as_i64() == reverting)
                    || (matches!(d.state.as_str(), "open" | "snoozed")
                        && p["edit_diff"] == edit_diff
                        && p["setting"]["expected_version"] == edit.expected_version))
        })
    {
        return Ok(());
    }
    let baseline = if project.is_some() && reverting.is_none() {
        let batches = e.details.iter().filter(|d| d.batch.lead == board_lead).map(|d| d.batch.clone()).collect::<Vec<_>>();
        let cycles = e.cycles.iter().filter(|c| c.lead == board_lead).cloned().collect::<Vec<_>>();
        let mut stats = crate::batches::batch_stats(&e.topology.id, e.topology.revision, realm, &batches, now);
        crate::batches::add_cycle_stats(&mut stats, &batches, &cycles, now);
        stats
    } else {
        e.current.clone()
    };
    let impact = if matches!(edit.target, Target::ToolGuidance { .. }) {
        if realm == ROOT {
            "Realm-wide prompt: this changes root and every realm that inherits this prompt. The topology only supplies trial evidence."
        } else {
            "Realm-wide prompt: this affects sessions using this prompt throughout the realm, not just this topology."
        }
    } else {
        "Only sessions matching the exact scope (and any other selectors on the entries) use the changed setting."
    };
    let reference = reference(realm, &e.topology.id, required, &edit, reverting);
    let kind = edit.target.kind();
    let collection = edit.target.collection();
    let effect = effect.lines().map(|line| format!("> {line}")).collect::<Vec<_>>().join("\n");
    let card = DecisionIn {
        kind: "approve".into(),
        title: format!("{} throughput {kind} setting", if reverting.is_some() { "Revert" } else { "Trial" }),
        document: format!(
            "Realm: `{realm}`. Evidence scope: `{required}`. {impact}\n\n{edit_diff}\n\nExpected settings version: `{}`\n\nExpected effect:\n{effect}\n\nThe trial compares batches by time and scope; it does not confirm individual workers received this setting.\n\nThroughput evidence:\n{}\n\n```json\n{}\n```",
            edit.expected_version,
            e.checks.join("\n"),
            serde_json::to_string_pretty(&baseline)?,
        ),
        context: json!({"suggested_by":SOURCE,"topology_proposal":{
            "before":e.topology,"after":e.topology,"scope":scope_name,"project":project,"board_lead":board_lead,
            "kind":kind,"setting":edit,"setting_realm":realm,"setting_collection":collection,
            "baseline":baseline,"checks":e.checks,"evidence_key":key,"edit_diff":edit_diff,"reverting":reverting,"contrast":e.contrast,
        }}),
        source: SOURCE.into(),
        options: vec![
            DecisionOption { label: "Accept".into(), does: "Apply exactly the displayed edit if the setting has not changed.".into() },
            DecisionOption { label: "Reject".into(), does: "Keep the setting unchanged.".into() },
        ],
        ..Default::default()
    };
    crate::decisions::open(st, &card, realm, &reference).await?;
    Ok(())
}

fn decode(d: &Decision) -> Result<(Edit, String)> {
    ensure!(d.source == SOURCE, "not a throughput settings decision");
    let p = &d.context["topology_proposal"];
    let edit: Edit = serde_json::from_value(p["setting"].clone())?;
    let required = label(string(p, "scope"), p["project"].as_str(), string(&p["before"], "id"))?;
    ensure!(
        edit.target.kind() == string(p, "kind")
            && p["before"] == p["after"]
            && p["setting_realm"] == d.realm
            && p["setting_collection"] == edit.target.collection(),
        "invalid throughput settings destination"
    );
    Ok((edit, required))
}

pub(super) async fn decided(st: &HeadState, d: &Decision, caller: &Caller) -> Result<()> {
    if !caller.human_origin(st.auth.required) || !caller.sees(&d.realm) {
        return Err(forbidden("only the user may accept throughput settings edits"));
    }
    let (edit, required) = decode(d)?;
    if !d.context["topology_proposal"]["applied_setting_version"].is_null() {
        refresh(st).await;
        return Ok(());
    }
    let (before, version) = read(st, &d.realm, &edit.target).await?;
    if version != edit.expected_version || before != edit.before {
        return Err(bad_request("the setting changed since this proposal; open a fresh proposal instead"));
    }
    let after = normalize(&d.realm, &edit.target, &before, &edit.after, &required)?;
    ensure!(after == edit.after && before != after, "invalid settings proposal change");
    let trial = settings_guard::Trial {
        realm: d.realm.clone(),
        collection: edit.target.collection().into(),
        expected: edit.expected_version,
        decision: d.id,
        applied_at: c6_core::now_ms(),
    };
    settings_guard::TRIAL.scope(trial, SETTINGS_REALM.scope(d.realm.clone(), write(st, &d.realm, &edit.target, after))).await?;
    refresh(st).await;
    Ok(())
}

async fn refresh(st: &HeadState) {
    if let Err(error) = sessions::refresh_specs(st, None).await {
        // The setting has already committed. A disconnected worker must not
        // turn a durable acceptance into a failed or repeated write.
        tracing::warn!("refreshing session configurations after an accepted throughput setting: {error:#}");
    }
    st.registry.bump();
    st.attention.changed();
}

async fn write(st: &HeadState, realm: &str, target: &Target, value: Value) -> Result<()> {
    match target {
        Target::Memory { id } if value.is_null() => memory::delete_in_realm(st, id, realm).await,
        Target::Memory { .. } => {
            memory::put(st, serde_json::from_value(value)?, realm).await?;
            Ok(())
        }
        Target::Policy => crate::api::write_policies(st, serde_json::from_value(value)?).await,
        Target::Hook => crate::api::write_hooks(st, serde_json::from_value(value)?).await,
        Target::Skill => crate::api::write_skills(st, serde_json::from_value(value)?).await,
        Target::ToolGuidance { key } => prompts::set(st, key, value.as_str().unwrap_or_default()).await,
    }
}

pub(super) async fn current_matches(st: &HeadState, d: &Decision) -> Result<bool> {
    let (edit, _) = decode(d)?;
    let applied = &d.context["topology_proposal"]["applied_setting_version"];
    if applied.is_null() {
        return Ok(false);
    }
    let mut tx = st.store.pool.begin().await?;
    let version = settings_guard::version(&mut tx, &d.realm, edit.target.collection()).await?;
    if &version != applied {
        tx.commit().await?;
        return Ok(false);
    }
    if let Target::Memory { id } = &edit.target {
        // A deleted note's globally unique ID could have been reused in
        // another realm. That blocks exact restoration, even though this
        // realm's collection generation has not changed.
        let elsewhere: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM records WHERE id=? AND (realm!=? OR collection!=?))")
            .bind(id)
            .bind(&d.realm)
            .bind(lists::MEMORY)
            .fetch_one(&mut *tx)
            .await?;
        if elsewhere {
            tx.commit().await?;
            return Ok(false);
        }
    }
    let value = snapshot(&mut tx, &d.realm, &edit.target).await?;
    tx.commit().await?;
    Ok(value == edit.after)
}

pub(super) async fn revert(st: &HeadState, d: &Decision, e: &Evidence, now: i64) -> Result<()> {
    if !current_matches(st, d).await? {
        return Ok(());
    }
    let (edit, required) = decode(d)?;
    let p = &d.context["topology_proposal"];
    let reverse =
        Edit { target: edit.target, before: edit.after, after: edit.before, expected_version: p["applied_setting_version"].clone() };
    open(
        st,
        &d.realm,
        string(p, "board_lead"),
        e,
        string(p, "scope"),
        p["project"].as_str(),
        &required,
        reverse,
        "Restore the previous setting after a measured regression.",
        Some(d.id),
        now,
    )
    .await
}

/// Offer only realm-owned editable values. Omit, rather than truncate, a
/// scoped slice that the model must send back intact.
pub(super) async fn context(st: &HeadState, lead: &SessionRow, topology: &Topology) -> Result<Value> {
    let (project, _) = sessions::session_project(st, lead, None).await?;
    let mut labels = vec![label("topology", None, &topology.id)?];
    if let Some(project) = project.as_deref() {
        labels.push(label("project", Some(project), &topology.id)?);
    }
    let mut out = json!({"scope_labels":labels,"memory":[],"tool_guidance":{},"list_slices":{},
        "list_after":"For policy, hook, or skill, replace only the complete slice under list_slices[scope_label][kind]. The server preserves all other entries. Never use a slice missing from the context. WorkEnded hooks cannot be changed here.",
        "target_forms":{
        "memory":{"kind":"memory","id":""},
    }});
    let mut remaining = MAX_CONTEXT;
    let mut tx = st.store.pool.begin().await?;
    for target in
        [Target::Memory { id: String::new() }, Target::Policy, Target::Hook, Target::Skill, Target::ToolGuidance { key: String::new() }]
    {
        out["versions"][target.collection()] = settings_guard::version(&mut tx, &lead.realm, target.collection()).await?;
    }
    for target in [Target::Policy, Target::Hook, Target::Skill] {
        let own = snapshot(&mut tx, &lead.realm, &target).await?;
        for required in &labels {
            let slice = Value::Array(scoped_entries(&target, &own, required));
            let bytes = slice.to_string().len() + required.len() + target.kind().len();
            if bytes <= remaining {
                remaining -= bytes;
                out["list_slices"][required.as_str()][target.kind()] = slice;
                out["target_forms"][target.kind()] = serde_json::to_value(&target)?;
            }
        }
    }
    for key in GUIDANCE_KEYS {
        let own = snapshot(&mut tx, &lead.realm, &Target::ToolGuidance { key: (*key).into() }).await?;
        let bytes = key.len() + own.to_string().len();
        if bytes <= remaining {
            remaining -= bytes;
            out["tool_guidance"][*key] = own;
            if out["target_forms"]["tool_guidance"].is_null() {
                out["target_forms"]["tool_guidance"] = json!({"kind":"tool_guidance","key":key});
            }
        }
    }
    for required in &labels {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM records WHERE realm=? AND collection=? AND json_extract(fields,'$.scope')=? \
             AND coalesce(json_extract(fields,'$.enforced_by'),'')='' ORDER BY updated_at DESC,id LIMIT 8",
        )
        .bind(&lead.realm)
        .bind(lists::MEMORY)
        .bind(required)
        .fetch_all(&mut *tx)
        .await?;
        for id in ids {
            let own = snapshot(&mut tx, &lead.realm, &Target::Memory { id }).await?;
            let bytes = own.to_string().len() + 1;
            if bytes <= remaining {
                remaining -= bytes;
                if let Some(notes) = out["memory"].as_array_mut() {
                    notes.push(own);
                }
            }
        }
    }
    tx.commit().await?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::realms::HOME;

    async fn propose(st: &HeadState, lead: &SessionRow, e: &Evidence, answer: &Value, now: i64) -> Result<bool> {
        let offered = context(st, lead, &e.topology).await?;
        super::propose(st, lead, e, answer, &offered, now).await
    }

    fn evidence() -> Evidence {
        let topology = Topology {
            id: "trial-board".into(),
            name: "Trial board".into(),
            kind: "development".into(),
            autonomous: true,
            revision: 1,
            playbook: String::new(),
            roles: vec![],
        };
        Evidence {
            current: crate::batches::batch_stats(&topology.id, topology.revision, HOME, &[], 100),
            topology,
            previous: None,
            details: vec![],
            cycles: vec![],
            roles: Default::default(),
            checks: vec!["Synthetic queue wait".into()],
            lessons: vec![],
            idle_liveness: None,
            project: None,
            contrast: None,
        }
    }

    fn proposal(target: Value, after: Value) -> Value {
        json!({"kind":target["kind"],"scope":"topology","target":target,"after":after,"effect":"Reduce queue wait."})
    }

    fn human() -> Caller {
        Caller { browser: true, authenticated_browser: true, ..Caller::in_realm(HOME) }
    }

    fn accept() -> c6_api::DecisionAnswer {
        c6_api::DecisionAnswer { option: Some("Accept".into()), ..Default::default() }
    }

    #[tokio::test]
    async fn setting_cards_apply_and_restore_through_existing_writers() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let required = "topology:trial-board";
        let human = human();
        let token = Caller { api_token_name: Some("agent".into()), ..human.clone() };
        for input in [
            proposal(json!({"kind":"memory","id":""}), json!({"scope":required,"text":"Review the oldest batch first."})),
            proposal(json!({"kind":"policy"}), json!([{"name":"trial","action":"ask","tools":"^Edit$","applies_to":[required]}])),
            proposal(json!({"kind":"hook"}), json!([{"name":"trial","event":"SessionStart","command":"true","applies_to":[required]}])),
            proposal(json!({"kind":"skill"}), json!([{"name":"trial","body":"Review the oldest batch first.","applies_to":[required]}])),
            proposal(json!({"kind":"tool_guidance","key":"session.carbon6"}), json!("Review the oldest batch first.")),
            proposal(json!({"kind":"tool_guidance","key":"decision.rewrite"}), json!("Explain consequences without changing actions.")),
            proposal(
                json!({"kind":"tool_guidance","key":"decision.guidance"}),
                json!("Ask one plain-language question and recommend an option."),
            ),
        ] {
            assert!(propose(st, &lead, &e, &input, 100).await.unwrap());
            assert!(propose(st, &lead, &e, &input, 100).await.unwrap());
            let mut open_cards = proposals(st, HOME, &e.topology.id).await.unwrap().into_iter().filter(|d| d.state == "open");
            let d = open_cards.next().unwrap();
            assert!(open_cards.next().is_none());
            assert!(d.document.contains("```diff") && d.document.contains("Synthetic queue wait"));
            let (edit, _) = decode(&d).unwrap();
            assert_eq!(read(st, HOME, &edit.target).await.unwrap(), (edit.before.clone(), edit.expected_version));
            assert!(crate::decisions::answer_as(st, d.id, &accept(), "api", Some(&token)).await.is_err());
            let applied = crate::decisions::answer_as(st, d.id, &accept(), "browser", Some(&human)).await.unwrap();
            let p = &applied.context["topology_proposal"];
            assert_eq!(p["trial_decision"], d.id);
            assert!(p["applied_at"].is_i64() && p["applied_setting_version"].is_object());
            assert!(current_matches(st, &applied).await.unwrap());
            revert(st, &applied, &e, 101).await.unwrap();
            let r = proposals(st, HOME, &e.topology.id).await.unwrap().into_iter().find(|r| r.state == "open").unwrap();
            assert_eq!(r.context["topology_proposal"]["reverting"], d.id);
            assert_eq!(read(st, HOME, &edit.target).await.unwrap().0, edit.after);
            crate::decisions::answer_as(st, r.id, &accept(), "browser", Some(&human)).await.unwrap();
            assert!(!current_matches(st, &applied).await.unwrap());
            assert_eq!(read(st, HOME, &edit.target).await.unwrap().0, edit.before);
        }
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn wording_cannot_replace_a_scoped_slice_changed_during_the_model_call() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let offered = context(st, &lead, &e.topology).await.unwrap();
        let concurrent = json!([{"name":"new-entry","body":"Keep this new entry.","applies_to":["topology:trial-board"]}]);
        SETTINGS_REALM.scope(HOME.to_owned(), write(st, HOME, &Target::Skill, concurrent.clone())).await.unwrap();
        let concurrent = read(st, HOME, &Target::Skill).await.unwrap().0;
        let input = proposal(json!({"kind":"skill"}), json!([]));
        let error = super::propose(st, &lead, &e, &input, &offered, 100).await.unwrap_err();
        assert!(error.to_string().contains("being worded"));
        assert!(proposals(st, HOME, &e.topology.id).await.unwrap().is_empty());
        assert_eq!(read(st, HOME, &Target::Skill).await.unwrap().0, concurrent);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn topology_revision_change_ends_an_incomplete_setting_trial() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let input = proposal(json!({"kind":"memory"}), json!({"scope":"topology:trial-board","text":"Review oldest work first."}));
        propose(st, &lead, &e, &input, 100).await.unwrap();
        let d = proposals(st, HOME, &e.topology.id).await.unwrap().remove(0);
        let applied = crate::decisions::answer_as(st, d.id, &accept(), "browser", Some(&human())).await.unwrap();
        let mut changed = e.topology.clone();
        changed.revision += 1;
        super::super::measure(st, &changed, HOME, &[], &[], 2, c6_core::now_ms()).await.unwrap();
        let measured = crate::decisions::get(st, d.id).await.unwrap().unwrap();
        assert_eq!(measured.context["topology_proposal"]["measurement"]["result"], "superseded");
        assert!(current_matches(st, &applied).await.unwrap());
        assert_eq!(proposals(st, HOME, &e.topology.id).await.unwrap().len(), 1);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rejecting_a_setting_changes_neither_value_nor_version() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let target = Target::Skill;
        let before = read(st, HOME, &target).await.unwrap();
        let input = proposal(
            json!({"kind":"skill"}),
            json!([{"name":"trial","body":"Review oldest work first.","applies_to":["topology:trial-board"]}]),
        );
        propose(st, &lead, &e, &input, 100).await.unwrap();
        let d = proposals(st, HOME, &e.topology.id).await.unwrap().remove(0);
        let answer = c6_api::DecisionAnswer { option: Some("Reject".into()), ..Default::default() };
        let rejected = crate::decisions::answer_as(st, d.id, &answer, "browser", Some(&human())).await.unwrap();
        assert!(rejected.context["topology_proposal"]["applied_setting_version"].is_null());
        assert_eq!(before, read(st, HOME, &target).await.unwrap());
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn settings_decisions_fail_closed_on_scope_editor_validation_and_staleness() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let human = human();
        let hook =
            |event: &str, scope: &str| proposal(json!({"kind":"hook"}), json!([{"event":event,"command":"true","applies_to":[scope]}]));
        assert!(propose(st, &lead, &e, &hook("SessionStart", "topology:other"), 100).await.is_err());
        propose(st, &lead, &e, &hook("UnknownEvent", "topology:trial-board"), 100).await.unwrap();
        let card = proposals(st, HOME, &e.topology.id).await.unwrap().remove(0);
        let err = crate::decisions::answer_as(st, card.id, &accept(), "browser", Some(&human)).await.unwrap_err();
        assert!(err.to_string().contains("unknown event"));
        assert!(read(st, HOME, &Target::Hook).await.unwrap().0.as_array().unwrap().is_empty());

        propose(st, &lead, &e, &hook("SessionStart", "topology:trial-board"), 100).await.unwrap();
        let card = proposals(st, HOME, &e.topology.id).await.unwrap().remove(0);
        let input = json!([{"name":"other","event":"SessionStart","command":"true","applies_to":["topology:other"]}]);
        SETTINGS_REALM.scope(HOME.to_owned(), write(st, HOME, &Target::Hook, input)).await.unwrap();
        let err = crate::decisions::answer_as(st, card.id, &accept(), "browser", Some(&human)).await.unwrap_err();
        assert!(err.to_string().contains("changed since"));
        assert_eq!(read(st, HOME, &Target::Hook).await.unwrap().0[0]["name"], "other");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn model_and_card_do_not_disclose_unrelated_list_entries() {
        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let required = "topology:trial-board";
        let initial = json!([
            {"name":"private-first","event":"SessionStart","command":"true","applies_to":["project:elsewhere"]},
            {"name":"trial","event":"SessionStart","command":"true","applies_to":[required]},
            {"name":"private-overlap","event":"SessionStart","command":"true","applies_to":[required,"project:elsewhere"]},
            {"name":"private-work-ended","event":"WorkEnded","command":"true","applies_to":[required]},
        ]);
        SETTINGS_REALM.scope(HOME.to_owned(), write(st, HOME, &Target::Hook, initial)).await.unwrap();
        let model = context(st, &lead, &e.topology).await.unwrap();
        assert_eq!(model["list_slices"][required]["hook"].as_array().unwrap().len(), 1);
        assert!(!model.to_string().contains("private-"));
        let invalid = proposal(json!({"kind":"hook"}), json!([{"event":"WorkEnded","command":"true","applies_to":[required]}]));
        assert!(propose(st, &lead, &e, &invalid, 100).await.is_err());
        let (before, _) = read(st, HOME, &Target::Hook).await.unwrap();
        let input = proposal(
            json!({"kind":"hook"}),
            json!([{"name":"trial","event":"SessionStart","command":"true","timeout_s":10,"applies_to":[required]}]),
        );
        assert!(propose(st, &lead, &e, &input, 100).await.unwrap());
        let d = proposals(st, HOME, &e.topology.id).await.unwrap().remove(0);
        assert!(!d.document.contains("private-"));
        assert!(d.document.contains("\"timeout_s\": 10"));
        crate::decisions::answer_as(st, d.id, &accept(), "browser", Some(&human())).await.unwrap();
        let (after, _) = read(st, HOME, &Target::Hook).await.unwrap();
        assert_eq!(after[0], before[0]);
        assert_eq!(after[2], before[2]);
        assert_eq!(after[3], before[3]);
        assert_eq!(after[1]["timeout_s"], 10);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn measured_regression_opens_a_settings_revert_without_mutating_the_setting() {
        use c6_api::topology::{Batch, BatchChange, BatchState as State};

        let (_dir, head, _mock, _) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let mut e = evidence();
        let lead = st.store.session("session").await.unwrap().unwrap();
        let topology = &e.topology;
        let batch = |id: &str, outcome: State, at: i64| Batch {
            id: id.into(),
            lead: lead.id.clone(),
            owner: lead.id.clone(),
            topology_id: Some(topology.id.clone()),
            topology_revision: Some(topology.revision),
            cycle: None,
            title: id.into(),
            branch: None,
            commits: vec![],
            state: outcome,
            note: String::new(),
            evidence: vec![],
            created_at: at,
            updated_at: at + 4,
            history: [State::Writing, State::Submitted, State::Accepted, State::Integrating, outcome]
                .into_iter()
                .enumerate()
                .map(|(i, state)| BatchChange { state, at: at + i as i64, note: String::new(), evidence: vec![] })
                .collect(),
            findings: vec![],
        };
        let baseline = batch("pre-trial", State::Green, 10);
        e.current = crate::batches::batch_stats(&topology.id, topology.revision, HOME, std::slice::from_ref(&baseline), 100);
        let input = proposal(json!({"kind":"memory"}), json!({"scope":"topology:trial-board","text":"Review the oldest batch first."}));
        propose(st, &lead, &e, &input, 100).await.unwrap();
        let d = proposals(st, HOME, &topology.id).await.unwrap().remove(0);
        let applied = crate::decisions::answer_as(st, d.id, &accept(), "browser", Some(&human())).await.unwrap();
        let at = applied.context["topology_proposal"]["applied_at"].as_i64().unwrap();
        let red = batch("during-trial", State::Red, at + 1);
        super::super::measure(st, topology, HOME, &[baseline, red], &[], 1, at + 10).await.unwrap();
        let mut cards = proposals(st, HOME, &topology.id).await.unwrap();
        assert_eq!(cards.len(), 2);
        let r = cards.remove(0);
        assert_eq!(r.state, "open");
        assert_eq!(r.source, SOURCE);
        assert_eq!(r.context["topology_proposal"]["reverting"], d.id);
        let measured = &cards[0].context["topology_proposal"]["measurement"];
        assert_eq!(measured["result"], "worse");
        assert_eq!(measured["after_batches"], 1);
        assert!(current_matches(st, &applied).await.unwrap());
        head.shutdown().await.unwrap();
    }
}
