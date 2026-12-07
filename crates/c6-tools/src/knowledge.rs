//! Environment knowledge and action items (docs/follow-through.md §6–7):
//! agents record what they learn about the systems around the code (with
//! how they know it), re-check facts they rely on, and raise questions for
//! the user instead of stopping to ask.

use async_trait::async_trait;
use c6_llm::ToolSpec;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Concurrency, Tool, ToolCtx, ToolOutput};

async fn call(ctx: &ToolCtx, method: &str, params: Value) -> Result<Value, String> {
    let head = ctx.session.head().ok_or("carbon6's head is not reachable from here")?;
    head.call(method, params).await
}

macro_rules! simple_tool {
    ($name:ident, $plain:literal, $claude:literal, $desc:expr, $params:expr, $conc:expr, |$ctx:ident, $input:ident| $body:block) => {
        pub struct $name {
            claude: bool,
        }

        impl $name {
            pub fn new(claude: bool) -> Self {
                Self { claude }
            }
        }

        #[async_trait]
        impl Tool for $name {
            fn spec(&self) -> ToolSpec {
                ToolSpec { name: if self.claude { $claude } else { $plain }.into(), description: $desc.into(), parameters: $params }
            }

            fn concurrency(&self) -> Concurrency {
                $conc
            }

            async fn call(&self, $ctx: &ToolCtx, $input: Value) -> ToolOutput $body
        }
    };
}

fn result(r: Result<Value, String>, ok: impl FnOnce(&Value) -> String) -> ToolOutput {
    match r {
        Ok(v) => ToolOutput::ok(ok(&v)),
        Err(e) => ToolOutput::err(e),
    }
}

simple_tool!(
    KnowledgeRecord,
    "knowledge_record",
    "KnowledgeRecord",
    "Records something you figured out about the environment around this code (CI, clusters, networks, hosts, services, how to do \
     things there) so later sessions start with it. Record everything you learn, honestly labelled: status observed (you saw it: give \
     evidence, the command and an excerpt of its output, or the file you read) or inferred (you concluded it: name the facts it rests on \
     in supports). Volatility: stable (structural; true until someone redesigns something) or slow (addresses, versions, which machine \
     reaches what; re-checked after 30 days). Current states (\"CI is red now\") are not facts. Give a check command that proves it when \
     you can, where it applies (labels such as repo:…, conditions) and negative: true for \"this does not apply to …\". The same claim \
     again adds evidence. If it contradicts a fact you were given, pass contradicts with that fact's id (the user settles it later); if it \
     replaces an outdated one, pass replaces.",
    json!({"type": "object", "properties": {
        "claim": {"type": "string", "description": "One plain statement, e.g. CI runs as Argo Workflows in namespace ci, labelled git-sha=<commit>"},
        "about": {"type": "array", "items": {"type": "string"}, "description": "The systems it is about, as keys kind:name, e.g. [\"ci:argo@internal\", \"repo:github.com/you/app\"]"},
        "status": {"type": "string", "enum": ["observed", "inferred"]},
        "volatility": {"type": "string", "enum": ["stable", "slow"]},
        "evidence": {"type": "object", "properties": {
            "command": {"type": "string"}, "excerpt": {"type": "string"}, "source": {"type": "string", "description": "a file or page you read"}, "where": {"type": "string", "description": "the machine"}
        }},
        "check": {"type": "object", "properties": {"command": {"type": "string"}, "on": {"type": "string", "enum": ["session", "worker", "head"]}, "worker": {"type": "string"}}},
        "labels": {"type": "array", "items": {"type": "string"}, "description": "Applies only to sessions with these labels"},
        "conditions": {"type": "string", "description": "And only when, e.g. for release builds"},
        "negative": {"type": "boolean"},
        "supports": {"type": "array", "items": {"type": "string"}, "description": "Fact ids an inference rests on"},
        "replaces": {"type": "string"},
        "contradicts": {"type": "string"}
    }, "required": ["claim", "about"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "memex.knowledge.record", input).await, |v| {
            let how = if v["merged"] == true { "added evidence to" } else { "recorded" };
            let note = v["note"].as_str().filter(|n| !n.is_empty()).map(|n| format!(" ({n})")).unwrap_or_default();
            format!("{how} fact {} ({}){note}", v["id"].as_str().unwrap_or(""), v["status"].as_str().unwrap_or(""))
        })
    }
);

simple_tool!(
    KnowledgeVerify,
    "knowledge_verify",
    "KnowledgeVerify",
    "Reports that you re-checked a fact (by its id), with the evidence: holds true marks it verified (and when); false marks it \
     disputed and raises an action item for the user. Re-check facts that are due or only observed/inferred before relying on them for \
     something that matters.",
    json!({"type": "object", "properties": {
        "id": {"type": "string"},
        "holds": {"type": "boolean"},
        "evidence": {"type": "object", "properties": {"command": {"type": "string"}, "excerpt": {"type": "string"}, "where": {"type": "string"}}},
        "note": {"type": "string"}
    }, "required": ["id", "holds"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "memex.knowledge.verify", input).await, |v| {
            format!("fact {} is now {}", v["id"].as_str().unwrap_or(""), v["status"].as_str().unwrap_or(""))
        })
    }
);

simple_tool!(
    KnowledgeList,
    "knowledge_list",
    "KnowledgeList",
    "Lists environment knowledge: facts about systems (by key, e.g. ci:argo or repo:github.com/you/app), with status, where they \
     apply, their check and evidence. Filter by status or due (re-check due). Use memex_search to find facts by words.",
    json!({"type": "object", "properties": {
        "about": {"type": "array", "items": {"type": "string"}},
        "status": {"type": "string"},
        "due": {"type": "boolean"}
    }, "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "memex.knowledge.list", input).await, |v| {
            let facts = v.as_array().cloned().unwrap_or_default();
            if facts.is_empty() {
                return "No facts.".into();
            }
            facts
                .iter()
                .map(|f| {
                    format!(
                        "[fact {}] ({}, {}{}) {}{} — about {}{}{}",
                        f["id"].as_str().unwrap_or(""),
                        f["status"].as_str().unwrap_or(""),
                        f["volatility"].as_str().unwrap_or(""),
                        if f["due"] == true { ", due" } else { "" },
                        if f["negative"] == true { "NOT: " } else { "" },
                        f["claim"].as_str().unwrap_or(""),
                        f["about"]
                            .as_array()
                            .map(|a| a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(", "))
                            .unwrap_or_default(),
                        f["check"]["command"].as_str().map(|c| format!(" · check: `{c}`")).unwrap_or_default(),
                        f["labels"]
                            .as_array()
                            .filter(|a| !a.is_empty())
                            .map(|a| format!(" · only {}", a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(",")))
                            .unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
    }
);

simple_tool!(
    KnowledgeSet,
    "knowledge_set",
    "KnowledgeSet",
    "Records the user's decision about a fact: reviewed (they confirmed it), retired (no longer true), a corrected claim (replaces it, \
     reviewed), or where it applies (labels, conditions). Only for what the user decided in this conversation.",
    json!({"type": "object", "properties": {
        "id": {"type": "string"},
        "status": {"type": "string", "enum": ["reviewed", "retired", "disputed"]},
        "claim": {"type": "string"},
        "labels": {"type": "array", "items": {"type": "string"}},
        "conditions": {"type": "string"}
    }, "required": ["id"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "memex.knowledge.set", input).await, |v| {
            format!("fact {} is now {}", v["id"].as_str().unwrap_or(""), v["status"].as_str().unwrap_or(""))
        })
    }
);

simple_tool!(
    TodoAdd,
    "todo_add",
    "TodoAdd",
    "Raises an action item for the user to settle when they want to, instead of stopping to ask: a question you could not answer, \
     something to confirm, a credential they need to provide, a follow-up. Carry on with your best assumption and say it in detail. \
     Give context (fact ids, systems, links) so they can settle it later; the same group again counts as one item.",
    json!({"type": "object", "properties": {
        "kind": {"type": "string", "enum": ["confirm", "provide", "question", "follow_up"]},
        "title": {"type": "string"},
        "detail": {"type": "string", "description": "What you assumed meanwhile, and why it matters"},
        "context": {"type": "object", "description": "e.g. {\"facts\": [ids], \"things\": [keys], \"worker\": \"build-1\", \"links\": [urls]}"},
        "priority": {"type": "string", "enum": ["high", "normal", "low"]},
        "group": {"type": "string", "description": "Items with the same group are one item"}
    }, "required": ["title"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.todo", input).await, |v| format!("action item #{} raised (seen {} time(s))", v["id"], v["count"]))
    }
);

simple_tool!(
    TaskPropose,
    "task_propose",
    "TaskPropose",
    "Proposes a task for a separate session, as a card the user can start with one click: work worth doing that does not belong \
     in what you are doing now. You carry on without it. Your conversation is not forwarded automatically: make prompt stand \
     alone (what to do, where, file paths, why, how to check it). The new session also gets its session instructions and environment. \
     Returns the card's id.",
    json!({"type": "object", "properties": {
        "title": {"type": "string", "description": "The task, as an imperative (e.g. \"Remove the dead retry module\")"},
        "why": {"type": "string", "description": "One or two sentences: what you noticed, and why it is worth doing"},
        "prompt": {"type": "string", "description": "The new session's first message, standing on its own"},
        "worktree": {"type": "boolean", "description": "Start it in a fresh git worktree (default: yes when this session works in one)"},
        "labels": {"type": "array", "items": {"type": "string"}}
    }, "required": ["title", "why", "prompt"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.task_propose", input).await, |v| {
            format!(
                "task card #{} proposed{}; carry on with your work",
                v["id"],
                if v["count"].as_i64().unwrap_or(1) > 1 { " (it was already open)" } else { "" }
            )
        })
    }
);

simple_tool!(
    TaskWithdraw,
    "task_withdraw",
    "TaskWithdraw",
    "Withdraws a task card you proposed that no longer needs doing (you did it after all).",
    json!({"type": "object", "properties": {
        "id": {"type": "integer"},
        "why": {"type": "string"}
    }, "required": ["id", "why"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.task_withdraw", input).await, |v| {
            v["message"].as_str().map(str::to_owned).unwrap_or_else(|| format!("task card #{} withdrawn", v["id"]))
        })
    }
);

/// Whether `name` is a task-card tool (subagents don't get them: what they
/// find goes back to their parent).
pub fn is_task_card(name: &str) -> bool {
    matches!(name, "task_propose" | "TaskPropose" | "task_withdraw" | "TaskWithdraw")
}

simple_tool!(
    DecisionRequest,
    "decision_request",
    "DecisionRequest",
    "Asks the user to decide something, without stopping: carry on with what you can meanwhile, and the answer arrives later in \
     this conversation as a message (\"Your question was answered (decision #N …)\"). Lead with one short, plain-language question. \
     Give the situation, the practical impact, and what happens without an answer (even if nothing changes). Put precise identifiers, \
     technical evidence and longer context in details. Offer at least two distinct options with concrete outcomes for a choice; \
     otherwise invite an answer in the user's own words or add a form. Give a recommendation with why and confidence; for a choice \
     name the exact option label, and for a freeform question omit the label. \
     With a choice deadline, give the option taken at expiry separately as default_answer. If replacing an earlier card, give its ID \
     in supersedes. For a push that requires user approval, use push_approval alone to read recent lead-chat context from the user, \
     tagged branch/SHA mentions, and matching user-answered decisions in this tree. These are evidence, not an approval verdict. \
     If there is no clear approval, ask with a normal decision and put the exact repository, branch and full SHA in details.",
    json!({"type": "object", "properties": {
        "kind": {"type": "string", "enum": ["choose", "question"], "description": "Optional; inferred from whether options are offered"},
        "question": {"type": "string", "description": "One short question or decision to make"},
        "situation": {"type": "string", "description": "What is happening and why this is being asked now, in plain language"},
        "impact": {"type": "string", "description": "Who or what is affected and what matters about the outcome"},
        "default_if_unanswered": {"type": "string", "description": "What happens if the user does nothing, in plain language"},
        "details": {"type": "string", "description": "Supporting evidence, technical identifiers, and longer context (Markdown)"},
        "options": {"type": "array", "items": {"type": "object", "properties": {
            "label": {"type": "string"}, "does": {"type": "string", "description": "What happens if chosen"},
            "pros": {"type": "array", "items": {"type": "string"}}, "cons": {"type": "array", "items": {"type": "string"}},
            "reversible": {"type": "string", "enum": ["yes", "no", "partly"], "description": "Whether this choice can be undone, if known; explain the limits in reversibility_note"},
            "reversibility_note": {"type": "string", "description": "Explain partial reversibility, or any conditions on undoing it"},
            "cost": {"type": "string", "description": "Meaningful time, money or effort this option costs, if known"}
        }, "required": ["label", "does", "pros", "cons"], "additionalProperties": false}},
        "recommendation": {"type": "object", "properties": {
            "option": {"type": "string", "description": "Exact recommended option label for a choice; omit for a question"},
            "why": {"type": "string", "description": "Why you advise this choice or what would be most useful in the answer"},
            "confidence": {"type": "string", "enum": ["low", "medium", "high"]}
        }, "required": ["why", "confidence"], "additionalProperties": false},
        "form": {"type": "array", "items": {"type": "object", "properties": {
            "name": {"type": "string"}, "label": {"type": "string"}, "kind": {"type": "string", "enum": ["text", "long", "choice"]},
            "choices": {"type": "array", "items": {"type": "string"}}, "required": {"type": "boolean"}
        }, "required": ["name"], "additionalProperties": false}},
        "priority": {"type": "string", "enum": ["high", "normal", "low"]},
        "deadline_minutes": {"type": "integer", "minimum": 1, "maximum": 2147483647, "description": "Answer needed within this many minutes"},
        "default_answer": {"type": "string", "description": "Exact option label taken at the deadline; requires deadline_minutes"},
        "group": {"type": "string", "description": "Shown together with others of the same group"},
        "context": {"type": "object"},
        "supersedes": {"type": "array", "items": {"type": "integer", "minimum": 1}, "uniqueItems": true,
            "description": "IDs of earlier decision cards this replaces"},
        "push_approval": {"type": "object", "properties": {
            "repository": {"type": "string", "description": "Exact destination repository push URL, without credentials"},
            "branch": {"type": "string", "description": "Exact destination branch name"},
            "sha": {"type": "string", "description": "Full commit SHA, not a ref or abbreviation"}
        }, "required": ["repository", "branch", "sha"], "additionalProperties": false}
    }, "oneOf": [
        {"required": ["question", "situation", "impact", "default_if_unanswered", "recommendation"], "not": {"required": ["push_approval"]}},
        {"required": ["push_approval"], "maxProperties": 1}
    ], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        let push = !input["push_approval"].is_null();
        let input = match decision_params(input) {
            Ok(params) => params,
            Err(error) => return ToolOutput::err(format!("decision_request: {error}")),
        };
        result(call(ctx, "session.decision", input).await, |v| {
            if push { v.to_string() } else { format!("decision #{} asked; carry on, and its answer will arrive as a message", v["id"]) }
        })
    }
);

// The tool's authoring input is flat; the session RPC consumes a DecisionIn
// with the richer fields nested under presentation and legacy answer labels.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DecisionRequestInput {
    kind: Option<String>,
    question: String,
    situation: String,
    impact: String,
    default_if_unanswered: String,
    details: Option<String>,
    #[serde(default)]
    options: Vec<DecisionRequestOption>,
    recommendation: DecisionRequestRecommendation,
    #[serde(default)]
    form: Vec<DecisionRequestField>,
    priority: Option<String>,
    deadline_minutes: Option<i32>,
    default_answer: Option<String>,
    group: Option<String>,
    context: Option<serde_json::Map<String, Value>>,
    #[serde(default)]
    supersedes: Vec<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DecisionRequestOption {
    label: String,
    does: String,
    pros: Vec<String>,
    cons: Vec<String>,
    reversible: Option<String>,
    reversibility_note: Option<String>,
    cost: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DecisionRequestRecommendation {
    option: Option<String>,
    why: String,
    confidence: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DecisionRequestField {
    name: String,
    label: Option<String>,
    kind: Option<String>,
    #[serde(default)]
    choices: Vec<String>,
    #[serde(default)]
    required: bool,
}

fn decision_params(input: Value) -> Result<Value, String> {
    let object = input.as_object().ok_or("expected an object")?;
    if object.contains_key("push_approval") {
        if object.len() != 1 || !input["push_approval"].is_object() {
            return Err("use push_approval alone, with repository, branch and full SHA".into());
        }
        // The head already validates the exact destination identifiers.
        return Ok(input);
    }

    let has_text = |value: &Value| value.as_str().is_some_and(|s| !s.trim().is_empty());
    let mut required = Vec::new();
    for field in ["question", "situation", "impact", "default_if_unanswered"] {
        if !has_text(&input[field]) {
            required.push(field.to_owned());
        }
    }
    if !input["recommendation"].is_object() {
        required.push("recommendation (with why and confidence)".to_owned());
    } else {
        for field in ["why", "confidence"] {
            if !has_text(&input["recommendation"][field]) {
                required.push(format!("recommendation.{field}"));
            }
        }
    }
    if let Some(options) = input["options"].as_array() {
        for (index, option) in options.iter().enumerate() {
            for field in ["label", "does"] {
                if !has_text(&option[field]) {
                    required.push(format!("options[{index}].{field}"));
                }
            }
            for field in ["pros", "cons"] {
                if !option[field].is_array() {
                    required.push(format!("options[{index}].{field} (an array; use [] if none)"));
                }
            }
        }
    }
    if !required.is_empty() {
        return Err(format!("missing or invalid required fields: {}", required.join(", ")));
    }
    let mut draft: DecisionRequestInput = serde_json::from_value(input).map_err(|e| format!("invalid decision fields: {e}"))?;
    let kind = draft.kind.as_deref().unwrap_or(if draft.options.is_empty() { "question" } else { "choose" });
    match kind {
        "choose" if draft.options.len() < 2 => return Err("a choose decision needs at least two options with label and does".into()),
        "question" if !draft.options.is_empty() => return Err("a question cannot offer options; use kind choose for a choice".into()),
        "choose" | "question" => {}
        _ => return Err("kind must be choose or question".into()),
    }

    let mut labels = std::collections::HashSet::new();
    for (index, option) in draft.options.iter().enumerate() {
        if let Some(level) = option.reversible.as_deref()
            && !matches!(level, "yes" | "no" | "partly")
        {
            return Err(format!("options[{index}].reversible must be yes, no or partly"));
        }
        if option.reversible.as_deref() == Some("partly") && option.reversibility_note.as_deref().is_none_or(|note| note.trim().is_empty())
        {
            return Err(format!("options[{index}].reversibility_note must explain what can and cannot be undone"));
        }
        if option.label.trim() != option.label || option.label.chars().any(char::is_control) {
            return Err(format!("options[{index}].label must be single-line text without surrounding whitespace"));
        }
        if !labels.insert(option.label.to_lowercase()) {
            return Err(format!("option labels must be distinct; repeated label: {:?}", option.label));
        }
    }
    let check_label = |field: &str, label: Option<&str>| -> Result<(), String> {
        if let Some(label) = label
            && !draft.options.iter().any(|option| option.label == label)
        {
            return Err(format!("{field} must exactly match an offered option label"));
        }
        Ok(())
    };
    if kind == "choose" && draft.recommendation.option.is_none() {
        return Err("a choose decision needs recommendation.option with the exact offered label".into());
    }
    if kind == "question" && draft.recommendation.option.is_some() {
        return Err("omit recommendation.option for a freeform question".into());
    }
    check_label("recommendation.option", draft.recommendation.option.as_deref())?;
    if !matches!(draft.recommendation.confidence.as_str(), "low" | "medium" | "high") {
        return Err("recommendation.confidence must be low, medium or high".into());
    }
    check_label("default_answer", draft.default_answer.as_deref())?;
    match (draft.deadline_minutes, draft.default_answer.as_ref()) {
        (Some(minutes), _) if minutes <= 0 => return Err("deadline_minutes must be positive".into()),
        (None, Some(_)) => return Err("default_answer requires deadline_minutes".into()),
        (Some(_), None) if kind == "choose" => return Err("a choice with a deadline needs default_answer".into()),
        _ => {}
    }
    let priority = draft.priority.as_deref().unwrap_or("normal");
    if !matches!(priority, "high" | "normal" | "low") {
        return Err("priority must be high, normal or low".into());
    }
    let mut supersedes = std::collections::HashSet::new();
    if draft.supersedes.iter().any(|&id| id < 1 || !supersedes.insert(id)) {
        return Err("supersedes must contain distinct positive decision IDs".into());
    }
    let mut fields = std::collections::HashSet::new();
    for field in &mut draft.form {
        field.name = field.name.trim().to_owned();
        if field.name.is_empty() || !fields.insert(field.name.clone()) {
            return Err("form fields must have nonempty, distinct names".into());
        }
        match field.kind.get_or_insert_with(|| "text".into()).as_str() {
            "text" | "long" => {}
            "choice" if !field.choices.is_empty() && field.choices.iter().all(|s| !s.trim().is_empty()) => {}
            "choice" => return Err(format!("form field {:?} needs nonempty choices", field.name)),
            _ => return Err(format!("form field {:?} kind must be text, long or choice", field.name)),
        }
        // FormField.label is a string, not nullable on the wire.
        field.label.get_or_insert_with(|| field.name.clone());
    }

    let mut details = draft.details.unwrap_or_default().trim().to_owned();
    let mut rewritten = false;
    let mut brief = |field: &str, original: &str, max: usize| {
        let (text, changed) = decision_brief(field, original, max, &mut details);
        rewritten |= changed;
        text
    };
    let question = brief("question", &draft.question, 140);
    let situation = brief("situation", &draft.situation, 600);
    let impact = brief("impact", &draft.impact, 240);
    let default_if_unanswered = brief("default if unanswered", &draft.default_if_unanswered, 240);
    // Outcomes describe the user's authority. Never shorten or replace their
    // identifiers: doing so could conceal the exact action being approved.

    let mut document = format!("{situation}\n\n**Impact:** {impact}\n\n**If unanswered:** {default_if_unanswered}");
    if !details.is_empty() {
        document.push_str("\n\n**Details**\n\n");
        document.push_str(&details);
    }
    let options: Vec<_> = draft.options.iter().map(|o| json!({"label": o.label, "does": o.does})).collect();
    Ok(json!({
        "kind": kind, "title": question, "document": document, "options": options, "form": draft.form,
        "priority": priority, "deadline_minutes": draft.deadline_minutes, "default_answer": draft.default_answer,
        "group": draft.group.unwrap_or_default(), "context": draft.context.unwrap_or_default(),
        "presentation": {
            "question": question, "situation": situation, "impact": impact, "default_if_unanswered": default_if_unanswered,
            "options": draft.options, "recommendation": draft.recommendation, "details": details, "rewritten": rewritten,
            "supersedes": draft.supersedes
        }
    }))
}

/// Soft limits for the front of the card. Preserve the entire original in
/// details; never rewrite labels (they are used to answer the card).
fn decision_brief(field: &str, original: &str, limit: usize, details: &mut String) -> (String, bool) {
    let original = original.trim();
    let words: Vec<_> = original.split_whitespace().collect();
    let readable_words = words.iter().any(|word| !decision_identifier(word) && word.chars().any(char::is_alphanumeric));
    let text = if readable_words {
        words
            .iter()
            .map(|word| {
                if decision_identifier(word) {
                    // Show that technical scope has been moved out of this preview.
                    match word.chars().next_back() {
                        Some('?') => "…?",
                        Some('.') => "….",
                        Some(',') => "…,",
                        _ => "…",
                    }
                } else {
                    word
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        // Keep a readable preview even if the original is only identifiers.
        words.join(" ")
    };
    // The head also caps the legacy title at 500 bytes, which can be fewer
    // than 140 characters with four-byte Unicode text.
    let max_bytes = if field == "question" { 500 } else { usize::MAX };
    let shortened = if text.chars().count() > limit || text.len() > max_bytes {
        let mut prefix: String = text
            .char_indices()
            .take(limit - 1)
            .take_while(|&(idx, c)| idx + c.len_utf8() <= max_bytes - '…'.len_utf8())
            .map(|(_, c)| c)
            .collect();
        if let Some((idx, _)) = prefix.rmatch_indices(' ').next() {
            prefix.truncate(idx);
        }
        format!("{prefix}…")
    } else {
        text
    };
    if shortened == original {
        return (shortened, false);
    }
    if !details.is_empty() {
        details.push_str("\n\n");
    }
    details.push_str(&format!("**Original {field}**\n\n{original}"));
    (shortened, true)
}

fn decision_identifier(word: &str) -> bool {
    let token = word.trim_matches(|c: char| !c.is_alphanumeric() && !matches!(c, '/' | '.' | '#')).trim_end_matches('.');
    let is_hash = (token.len() >= 16 && token.bytes().all(|b| b.is_ascii_hexdigit()))
        || (token.len() == 36
            && token.split('-').map(str::len).eq([8, 4, 4, 4, 12])
            && token.bytes().all(|b| b == b'-' || b.is_ascii_hexdigit()));
    let numbered_reference = token.strip_prefix('#').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
    let ticket = token.rsplit_once('-').is_some_and(|(prefix, number)| {
        !prefix.is_empty()
            && prefix.bytes().all(|b| b.is_ascii_uppercase() || b == b'-')
            && !number.is_empty()
            && number.bytes().all(|b| b.is_ascii_digit())
    });
    is_hash
        || numbered_reference
        || ticket
        || token.contains("://")
        || token.starts_with('/')
        || token.starts_with("./")
        || token.starts_with("refs/")
}

#[cfg(test)]
mod decision_request_tests {
    use super::*;

    fn choice() -> Value {
        json!({
            "question": "Which room should host the workshop?",
            "situation": "We have two rooms available.",
            "impact": "The room determines how many guests can attend.",
            "options": [
                {"label": "Larger room", "does": "Seat all 20 guests.", "pros": ["More seats"], "cons": ["Longer walk"],
                 "reversible": "yes", "cost": "No extra charge"},
                {"label": "Smaller room", "does": "Seat 12 guests.", "pros": [], "cons": ["Eight guests cannot attend"]}
            ],
            "recommendation": {"option": "Larger room", "why": "Everyone can attend.", "confidence": "high"},
            "default_if_unanswered": "Book the smaller room in one hour.",
            "default_answer": "Smaller room", "deadline_minutes": 60, "supersedes": [3, 8]
        })
    }

    #[test]
    fn choice_preserves_labels_and_separates_advice_from_expiry() {
        let params = decision_params(choice()).unwrap();
        assert_eq!(params["kind"], "choose");
        assert_eq!(params["title"], "Which room should host the workshop?");
        assert_eq!(params["options"][0], json!({"label": "Larger room", "does": "Seat all 20 guests."}));
        assert_eq!(params["presentation"]["options"][0]["pros"], json!(["More seats"]));
        assert_eq!(params["presentation"]["recommendation"]["option"], "Larger room");
        assert_eq!(params["presentation"]["recommendation"]["confidence"], "high");
        assert_eq!(params["default_answer"], "Smaller room");
        assert_eq!(params["presentation"]["supersedes"], json!([3, 8]));
        assert_eq!(params["presentation"]["rewritten"], false);
    }

    #[test]
    fn technical_scope_moves_to_details_but_never_changes_option_effects() {
        let mut draft = choice();
        draft["question"] = json!("Should we use SAMPLE-123 from PR #456?");
        draft["situation"] = json!("The workshop in SAMPLE-123 is ready.");
        let action =
            format!("Use exact revision {} for SAMPLE-123, not #456. {}", "a".repeat(40), "Keep this consequence visible. ".repeat(12));
        draft["options"][0]["does"] = json!(action);
        let params = decision_params(draft).unwrap();
        assert!(!params["title"].as_str().unwrap().contains("SAMPLE-123"));
        assert!(!params["title"].as_str().unwrap().contains("#456"));
        assert!(params["presentation"]["details"].as_str().unwrap().contains("SAMPLE-123"));
        assert_eq!(params["options"][0]["does"], action);
        assert_eq!(params["presentation"]["options"][0]["does"], action);
    }

    #[test]
    fn question_preserves_original_evidence_and_form() {
        let original = "Which name should appear on the badge for 0123456789abcdef0123456789abcdef01234567?";
        let situation = format!("The label is blank. {}", "The print shop is waiting. ".repeat(30));
        let params = decision_params(json!({
            "question": original, "situation": situation, "impact": "The badge cannot be printed without it.",
            "recommendation": {"why": "Give the name exactly as it should be printed.", "confidence": "medium"},
            "default_if_unanswered": "Nothing prints.", "details": "One badge is already reserved.",
            "form": [{"name": "name", "required": true}]
        }))
        .unwrap();
        assert_eq!(params["kind"], "question");
        assert_eq!(params["options"], json!([]));
        assert_eq!(params["form"][0]["kind"], "text");
        let presentation = &params["presentation"];
        assert_eq!(presentation["rewritten"], true);
        assert!(!params["title"].as_str().unwrap().contains("0123456789abcdef"));
        let details = presentation["details"].as_str().unwrap();
        assert!(details.contains(original) && details.contains(situation.trim()) && details.contains("One badge is already reserved."));
        assert!(presentation["situation"].as_str().unwrap().chars().count() <= 600);
        assert!(params["document"].as_str().unwrap().contains(original));
    }

    #[test]
    fn shape_errors_identify_fields_and_reject_ambiguous_choices() {
        let mut input = choice();
        input["impact"] = json!(" ");
        input["recommendation"]["why"] = Value::Null;
        input["options"][1]["pros"] = Value::Null;
        let error = decision_params(input).unwrap_err();
        for field in ["impact", "recommendation.why", "options[1].pros"] {
            assert!(error.contains(field), "{error}");
        }

        for (key, value, error) in [
            ("options", json!([]), "at least two options"),
            ("kind", json!("question"), "a question cannot offer options"),
            ("recommendation", json!({"why": "The room is available.", "confidence": "medium"}), "recommendation.option"),
            ("default_answer", json!("Other room"), "default_answer"),
            ("supersedes", json!([8, 8]), "distinct positive"),
        ] {
            let mut input = choice();
            // An explicit choice is needed for the no-options case.
            input["kind"] = json!("choose");
            input[key] = value;
            assert!(decision_params(input).unwrap_err().contains(error), "{key}");
        }
    }

    #[test]
    fn push_approval_is_a_separate_passthrough() {
        let push = json!({"push_approval": {"repository": "https://example.test/workshop", "branch": "main", "sha": "a".repeat(40)}});
        assert_eq!(decision_params(push.clone()).unwrap(), push);
        let mut combined = choice();
        combined["push_approval"] = push["push_approval"].clone();
        assert!(decision_params(combined).unwrap_err().contains("use push_approval alone"));
    }
}

simple_tool!(
    GrantRequest,
    "grant_request",
    "GrantRequest",
    "Asks the user to let this realm use another realm's data, without stopping: the request comes to them as a decision, and \
     its answer arrives as a message. kind collection with mode read (its records; scope {collection, where?}), append (add \
     records; scope {collection}, from_realm may be its exact display name) or snapshot (a copy once); kind memex with mode \
     read (its knowledge; scope {kinds?}); kind operations with mode \
     call (scope {methods: [\"memex.mail.draft\", …]}); kind workers with mode start (scope {template}; from_realm: the \
     template's, this realm's too) to start a template on the other workers, hosts or SSH targets it names, where \
     template_start otherwise runs only on this session's worker unless its same-realm Agents may start it approval allows more. \
     Once append is allowed, use carbon6 operation collections.append_targets with input {target: destination} to find the \
     granted name, write schema and realm ID. Give the realm ID on records_* calls; memex searches include the granted \
     knowledge, and granted operations run in the realm that owns them.",
    json!({"type": "object", "properties": {
        "from_realm": {"type": "string", "description": "The realm whose data you need"},
        "kind": {"type": "string", "enum": ["collection", "memex", "operations", "workers"]},
        "mode": {"type": "string", "enum": ["read", "append", "snapshot", "call", "start"]},
        "scope": {"type": "object"},
        "why": {"type": "string", "description": "What you need it for, for the user"}
    }, "required": ["from_realm", "kind", "mode", "scope", "why"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.grant_request", input).await, |v| {
            format!(
                "grant {} requested (decision #{}); carry on, and the answer will arrive as a message",
                v["grant"].as_str().unwrap_or(""),
                v["decision"]
            )
        })
    }
);

simple_tool!(
    CommonsPublish,
    "commons_publish",
    "CommonsPublish",
    "Proposes something for commons, shared knowledge realms read by default (each realm can turn reads off): a fact of this realm's knowledge (its id), or a record \
     for one of commons' collections (collection and fields, matching its schema). The user reviews each proposal before it is \
     published; this realm needs their append grant to commons. Read commons with records_query (realm commons); its facts \
     come up in searches and briefs.",
    json!({"type": "object", "properties": {
        "fact": {"type": "string", "description": "A fact's id"},
        "collection": {"type": "string"},
        "fields": {"type": "object"},
        "links": {"type": "array", "items": {"type": "string"}},
        "labels": {"type": "array", "items": {"type": "string"}}
    }, "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.commons_publish", input).await, |v| {
            format!("proposed for commons (decision #{}); it is published once the user reviews it", v["decision"])
        })
    }
);

simple_tool!(
    TodoResolve,
    "todo_resolve",
    "TodoResolve",
    "Marks an action item settled, with a one-line resolution (when the user and you settled it in this conversation).",
    json!({"type": "object", "properties": {"id": {"type": "integer"}, "resolution": {"type": "string"}}, "required": ["id", "resolution"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.todo_resolve", input).await, |v| {
            format!("action item #{} is {}", v["id"], v["state"].as_str().unwrap_or(""))
        })
    }
);

simple_tool!(
    DecisionWithdraw,
    "decision_withdraw",
    "DecisionWithdraw",
    "Withdraws an unanswered request raised by this session or by its immediate child, with a reason. This closes it without a ruling; it does not answer the question or apply any option.",
    json!({"type": "object", "properties": {"id": {"type": "integer", "minimum": 1},
        "reason": {"type": "string", "minLength": 1, "maxLength": 1000}},
        "required": ["id", "reason"], "additionalProperties": false}),
    Concurrency::Shared,
    |ctx, input| {
        result(call(ctx, "session.decision_withdraw", input).await, |v| format!("decision #{} withdrawn without a ruling", v["id"]))
    }
);
