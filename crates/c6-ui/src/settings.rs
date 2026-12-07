//! Settings: LLM connections, MCP servers, skills and hooks.

use c6_api::{Connection, CreateConnection, Hook, PoolMember};
use leptos::prelude::*;
use leptos::task::spawn_local;

use crate::api;
use crate::components::SELECT;
use crate::models::ModelInput;
use crate::util::{BUTTON, BUTTON_QUIET, ErrorBox, INPUT};
use crate::when::compact as when;

/// Settings: groups of pages, (id, title, what is on it). The id is the
/// page's address (/settings/<id>); the first page is "models".
/// A page: (id, title, what is on it).
type Page = (&'static str, &'static str, &'static str);

const GROUPS: &[(&str, &[Page])] = &[
    (
        "General",
        &[
            ("appearance", "Appearance", "Theme, motion, and what sessions show"),
            ("account", "Sign-in", "Passkeys, signed-in browsers, API tokens"),
            ("notifications", "Notifications", "Channels, push on this device, links"),
        ],
    ),
    (
        "Models",
        &[
            ("models", "Connections", "The model providers carbon6 uses"),
            ("routing", "Model routing", "Which connection and model a new session gets"),
            ("assistant", "Assistant", "The in-app assistant's model and abilities"),
            ("spending", "Prices", "What model calls cost"),
            ("budgets", "Budgets", "Spending limits"),
        ],
    ),
    (
        "Agents and tools",
        &[
            ("tools", "MCP servers", "Connectors started for each session"),
            ("commands", "Slash commands", "Your own /commands"),
            ("agents", "Agents", "Subagents the model can launch, and their limits"),
            ("skills", "Skills", "Instructions loaded when they apply"),
            ("hooks", "Hooks", "Commands run around the agent's actions"),
            ("web-search", "Web search", "How agents search the web"),
            ("suggestions", "Suggestions", "Suggested next messages"),
            ("decision-clarity", "Decision clarity", "Question rewrites, backfill, and stale requests"),
            ("secrets", "Secrets", "Tokens and passwords, used by name"),
            ("prompts", "Prompts", "What carbon6 tells models: sessions, the assistant, the memex"),
            ("topologies", "Topologies", "Lead playbooks and roles for sessions"),
            ("rules", "Policies", "Ask or deny the agent's tool calls"),
        ],
    ),
    (
        "Automation",
        &[
            ("automation", "Templates", "Saved ways to start sessions"),
            ("workflows", "Workflows", "Steps of templates, approvals and notices"),
            ("triggers", "Triggers", "Schedules, webhooks and events that start work"),
            ("views", "Views", "Tables, boards, charts, feeds and pages of each realm"),
            ("work", "Work", "What you've left open: guesses, notes, nudges"),
            ("docs", "Docs", "Which documents sessions write without asking"),
            ("decks", "Decks", "Themes for decks"),
        ],
    ),
    (
        "Memory and memex",
        &[
            ("memory", "Memory", "Notes kept across sessions"),
            ("memex", "Memex", "Your knowledge store"),
            ("memex-folders", "Memex folders", "Folders the memex keeps in sync"),
            ("memex-scopes", "Memex scopes", "What sessions may see in the memex"),
            ("mail", "Mail and calendar", "Google accounts"),
            ("slack", "Slack", "Workspaces mirrored into the memex"),
            ("brief", "Brief", "When the brief comes, and what may interrupt you"),
        ],
    ),
    (
        "System",
        &[
            ("updates", "Updates", "Releases, the channel, and when carbon6 updates itself"),
            ("system", "Realms", "Realms and which workers and connections serve each"),
            ("apps", "Apps", "Installed apps and their providers"),
            ("grants", "Grants", "What realms may use of each other"),
            ("hosts", "Hosts", "Machines reached over SSH"),
            ("imports", "Imports", "Sessions from Claude Code and Codex"),
            ("backups", "Backups", "Encrypted copies to a folder and S3, kept current"),
            ("upgrades", "Upgrades", "carbon6's databases, their upgrades and backups"),
            ("watchers", "Watchers", "Standing agents that follow sessions: retrospectives, review, stuck detection, the guard"),
        ],
    ),
];

fn page(id: &str) -> Option<(&'static str, &'static str, &'static str)> {
    GROUPS.iter().find_map(|(g, pages)| pages.iter().find(|p| p.0 == id).map(|p| (*g, p.1, p.2)))
}

/// Settings pages of the console (carbon6's administration, and the
/// defaults every realm inherits); the rest are each realm's own.
const CONSOLE_PAGES: &[&str] = &[
    "models", "routing", "spending", "account", "updates", "system", "apps", "grants", "imports", "backups", "upgrades", "memex",
    "watchers",
];

pub fn in_console(id: &str) -> bool {
    CONSOLE_PAGES.contains(&id)
}

/// Pages of lists a realm inherits from root (and adds its own to).
const LIST_PAGES: &[&str] =
    &["notifications", "budgets", "tools", "commands", "agents", "skills", "hooks", "secrets", "rules", "automation", "workflows", "views"];

/// Each realm's alone: the console has no such defaults to inherit.
const REALM_ONLY: &[&str] = &["memory", "memex-folders", "memex-scopes", "mail", "slack", "views", "triggers", "workflows"];

/// Whether a page is shown on this page: a realm's own pages in a realm;
/// in the console, its own and the defaults realms inherit.
fn here(id: &str) -> bool {
    match crate::place::is_console() {
        true => !REALM_ONLY.contains(&id),
        false => !in_console(id),
    }
}

/// A page's title, for column headers.
pub fn section_title(id: &str) -> Option<&'static str> {
    page(id).map(|p| p.1)
}

#[component]
/// `note`: a notice after a redirect ("chatgpt": signed in with ChatGPT;
/// "link": signed in with a login link). `section`: which page is shown
/// ("" for the first).
pub fn SettingsPage(note: Option<String>, section: String) -> impl IntoView {
    let col = crate::workspace::use_column();
    let auth_required = LocalResource::new(api::auth_status);
    let first = GROUPS.iter().flat_map(|(_, pages)| pages.iter()).map(|p| p.0).find(|id| here(id)).unwrap_or("appearance");
    let current = RwSignal::new(if page(&section).is_some() && here(&section) { section } else { first.to_owned() });
    let note = StoredValue::new(note);
    // Whose routing rules the console edits: root's, or one realm's own.
    let routes_realm = RwSignal::new("root".to_owned());
    // Switching pages keeps this column and updates its address.
    let go = move |id: String| {
        current.set(id.clone());
        if let Some(c) = col {
            c.replace(crate::workspace::View::Settings { note: None, section: id });
        }
    };
    let visible = move |id: &str| here(id) && (id != "account" || auth_required.get().and_then(Result::ok).is_some_and(|s| s.required));
    let heading = move || current.with(|c| page(c)).unwrap_or(("", "", ""));
    view! {
        <main class="mx-auto max-w-5xl px-4 py-6 @4xl/view:flex @4xl/view:gap-8">
            // A narrow pane reuses the phone selector, even in a wide window.
            <select class=format!("{INPUT} mb-4 @4xl/view:hidden") prop:value=move || current.get() on:change=move |ev| go(event_target_value(&ev))>
                {GROUPS.iter().filter(|(_, pages)| pages.iter().any(|p| here(p.0))).map(|(g, pages)| view! {
                    <optgroup label=*g>
                        {pages.iter().filter(|p| visible(p.0)).map(|p| view! { <option value=p.0>{p.1}</option> }).collect_view()}
                    </optgroup>
                }).collect_view()}
            </select>
            <nav class="hidden text-sm @4xl/view:sticky @4xl/view:top-4 @4xl/view:block @4xl/view:w-52 @4xl/view:shrink-0 @4xl/view:self-start @4xl/view:space-y-4">
                {GROUPS.iter().filter(|(_, pages)| pages.iter().any(|p| here(p.0))).map(|(g, pages)| view! {
                    <div>
                        <div class="px-3 pb-1 text-[11px] font-semibold uppercase tracking-wide text-muted">{*g}</div>
                        {pages.iter().map(|(id, t, w)| {
                            let id = *id;
                            view! {
                                <button class=move || format!("block w-full rounded-md px-3 py-1 text-left {}", if current.with(|c| c == id) {
                                        "bg-zinc-200 font-medium text-zinc-900 dark:bg-zinc-800 dark:text-zinc-100"
                                    } else {
                                        "text-zinc-600 hover:bg-zinc-100 dark:text-zinc-400 dark:hover:bg-zinc-900"
                                    })
                                    class:hidden=move || !visible(id)
                                    title=*w on:click=move |_| go(id.to_owned())>{*t}</button>
                            }
                        }).collect_view()}
                    </div>
                }).collect_view()}
            </nav>
            <div class="@container/settings min-w-0 flex-1 space-y-5 wrap-anywhere">
                <div class="border-b border-zinc-200 pb-4 dark:border-zinc-800">
                    <p class="text-xs text-muted">{move || heading().0}</p>
                    <h1 class="text-lg font-semibold">{move || heading().1}</h1>
                    <p class="text-sm text-muted">{move || heading().2}</p>
                    {move || LIST_PAGES.contains(&current.get().as_str()).then(|| {
                        let text = match crate::place::realm() {
                            Some(r) => format!("Lists here are realm {r}'s own. It also uses root's (the console's): its own replace root's of the same name, and policies and budgets from root always apply."),
                            None => "Lists here are root's: the defaults every realm inherits (a realm's own entry of the same name replaces one; policies and budgets from root always apply).".to_owned(),
                        };
                        view! { <p class="mt-2 rounded-md bg-sky-50 px-3 py-2 text-sm text-sky-900 dark:bg-sky-950 dark:text-sky-200">{text}</p> }
                    })}
                </div>
                {move || match current.get().as_str() {
                    "appearance" => view! {
                        <AppearanceSetting />
                        <SessionBarSetting />
                        <TranscriptSetting />
                        <crate::aspects::FacetsSetting />
                    }.into_any(),
                    "account" => view! {
                        {move || match auth_required.get().and_then(Result::ok) {
                            Some(s) if s.required => view! { <crate::auth::SignInSettings after_link=note.get_value().as_deref() == Some("link") /> }.into_any(),
                            Some(_) => view! { <p class="text-sm text-muted">"Sign-in is off on this head (it is started without authentication)."</p> }.into_any(),
                            None => ().into_any(),
                        }}
                    }.into_any(),
                    "notifications" => view! {
                    <ListSetting
                        name="channels"
                        title="Notifications"
                        noun="channel"
                        help="Where carbon6 tells you about your sessions while you are away: push (your browsers and phones, turned on below on each device), ntfy (a phone app; the URL is your topic, e.g. https://ntfy.sh/a-long-random-name), a Slack or Discord webhook, any webhook (JSON), or email over SMTP. Events: approval (with a link to Allow or Deny that works without signing in, for an hour), failed, finished, notice (the agent's notify tool), output, automation, budget; empty means approval, failed, notice, automation and budget. Applies to: only sessions with these labels. Tokens and SMTP passwords are secrets (Settings → Secrets)."
                        fields=CHANNEL_FIELDS
                        examples=channel_examples
                    />
                        <NotifyExtras />
                        <crate::push::PushSetting />
                    }.into_any(),
                    "routing" => view! {
                    <RulesFor realm=routes_realm />
                    <ListSetting
                        name="routes"
                        title="Model routing"
                        noun="rule"
                        help="Which connection and model a new session gets when it is started without one (from the Sessions page, c6 run, templates or automations), by its labels: yours, worker:, folder:, host:, template:. The first enabled rule that matches wins. Without a match: the connection's default model, else the model of your latest session on it. A subagent connection and model, if set, run the Task tool's subagents, on any API connection whatever the session runs on (a named agent's model, or one a Task call asks for, still wins; you can also change it in the session). Tools lists only the tools to send to the model, in any profile's naming; empty means all. Sessions keep their starting list; side chats and carbon6 subagents inherit it. The assistant and Claude Code's own tools are unaffected. MCP tools use their full mcp__<server>__<tool> names. A rule for task:suggest picks the model for suggested next messages, task:name for a session's name, task:catchup for its catch-up card, task:timeline for its timeline's lines, task:work for work's model calls and task:projects for projects' model calls (on a connection the realm may use). The microphone uses task:transcribe, else Settings → Memex's transcription model; Tidy uses task:tidy, else the suggestion model (prompt: voice.tidy). These head-side tasks and the assistant can use pools; sessions and subagents cannot. Rules for a realm are its own: its sessions use them before root's."
                        fields=ROUTE_FIELDS
                        examples=route_examples
                        realm=routes_realm
                    />
                    }.into_any(),
                    "assistant" => view! {
                        <OwnOrRoot name="assistant" />
                        <crate::assistant::AssistantSettings />
                    }.into_any(),
                    "spending" => view! {
                    <ListSetting
                        name="prices"
                        title="Prices"
                        noun="price"
                        help="What model calls cost, in USD per million tokens, for Usage. A model is an exact id or a prefix ending in * (claude-sonnet-*); the most specific entry wins. Cache read and write default to the input price. Copy the numbers from your provider's price list; models without a price count as $0 (Usage lists them)."
                        fields=PRICE_FIELDS
                        examples=price_examples
                    />
                    }.into_any(),
                    "budgets" => view! {
                    <ListSetting
                        name="budgets"
                        title="Budgets"
                        noun="budget"
                        help="Spending limits per day, week (from Monday) or month, for sessions with given labels (e.g. automation:, template:triage, client:acme; empty: everything). Notify tells you once per period when one is used up (as a budget notification); block also stops running turns and refuses new sessions and messages until the period ends. See where each stands under Usage."
                        fields=BUDGET_FIELDS
                        examples=budget_examples
                    />
                    }.into_any(),
                    "tools" => view! {
                    <JsonSetting
                        name="mcp-servers"
                        title="MCP servers (connectors)"
                        help="Started for each new session: stdio servers run on the worker in the session's directory; HTTP servers are reached from the worker. Their tools appear as mcp__<server>__<tool>. ${NAME} in a command, argument, env value, URL or bearer token is replaced by that secret (Settings → Secrets); \"applies_to\": [labels] limits a server to matching sessions. Start from a connector preset below."
                        presets=connector_presets
                        example=r#"[
          {"name": "github", "transport": "stdio", "command": "npx", "args": ["-y", "@modelcontextprotocol/server-github"], "env": {"GITHUB_TOKEN": "…"}},
          {"name": "docs", "transport": "http", "url": "http://10.0.0.5:8080/mcp"}
        ]"#
                    />
                    }.into_any(),
                    "commands" => view! {
                    <ListSetting
                        name="commands"
                        title="Slash commands"
                        noun="command"
                        help="Your own /commands, offered when you type / in a message. Changes apply to the next message. In the prompt, $ARGUMENTS (or $1…$9) takes what follows the command, !`cmd` the output of a shell command run in the session's folder, and @path attaches a file. A command named like a built-in one replaces it."
                        fields=COMMAND_FIELDS
                        examples=command_examples
                    />
                    }.into_any(),
                    "agents" => view! {
                    <ListSetting
                        name="agents"
                        title="Agents"
                        noun="agent"
                        help="Specialized subagents the model can launch (with the Task tool), each with its own instructions and, optionally, a limited set of tools. The model picks one by its description. New sessions pick up changes."
                        fields=AGENT_FIELDS
                        examples=agent_examples
                    />
                        <OwnOrRoot name="subagent-limits" />
                        <SubagentLimitsSetting />
                        <OwnOrRoot name="claude-code-tools" />
                        <ClaudeCodeToolsSetting />
                    }.into_any(),
                    "skills" => view! {
                    <ListSetting
                        name="skills"
                        title="Skills"
                        noun="skill"
                        help="Instructions the agent loads by name when they apply; only the name and description sit in its prompt until then. New sessions pick up changes."
                        fields=SKILL_FIELDS
                        examples=skill_examples
                    />
                    }.into_any(),
                    "hooks" => view! {
                        <HooksSetting />
                    }.into_any(),
                    "web-search" => view! {
                        <OwnOrRoot name="web-search" />
                        <WebSearchSetting />
                    }.into_any(),
                    "work" => view! {
                        <OwnOrRoot name="work" />
                        <WorkSetting />
                    }.into_any(),
                    "docs" => view! {
                        <OwnOrRoot name="docs" />
                        <DocsSetting />
                    }.into_any(),
                    "decks" => view! { <crate::deck::BringIn /> <crate::deck::ThemesSetting /> }.into_any(),
                    "suggestions" => view! {
                        <OwnOrRoot name="suggestions" />
                        <SuggestionsSetting />
                    }.into_any(),
                    "decision-clarity" => view! {
                        <OwnOrRoot name="decision-clarity" />
                        <DecisionClaritySetting />
                    }.into_any(),
                    "secrets" => view! {
                        <SecretsSetting />
                    }.into_any(),
                    "prompts" => view! {
                        <Prompts />
                    }.into_any(),
                    "topologies" => view! {
                        <crate::topologies::TopologySettings realm=crate::place::realm().unwrap_or_else(|| "home".into()) />
                    }.into_any(),
                    "rules" => view! {
                    <ListSetting
                        name="policies"
                        title="Policies"
                        noun="policy"
                        help="Rules for the agent's tool calls in sessions with given labels: deny them, or have them wait for your approval (in the transcript, the inbox and a notification; an hour without an answer means no). Tools is a regular expression over tool names (Bash, Edit, Write, … work with every model); Pattern one over the call's input. The first matching policy applies. Claude Code sessions are not covered."
                        fields=POLICY_FIELDS
                        examples=policy_examples
                    />
                    }.into_any(),
                    "automation" => view! {
                    <ListSetting
                        name="templates"
                        title="Templates"
                        noun="template"
                        help="Saved ways to start a session: where (a worker, every online worker with *, or SSH hosts through a worker), how (connection, model, labels) and what to ask. Several targets make a fleet run: one session each, sharing a run: label, so mission control shows them together. Run them from the Sessions page, with c6 run -t, on a schedule or from a webhook. In the prompt, {{input}} is what the run was given, {{target}} the worker or host, {{date}} and {{time}} now. With Agents may start it, any session's agent can start the template as a remote subagent (Task with template): a session of its own where the template says, whose report comes back to the agent, which it can continue with SendMessage (Save as template on a session's details makes one from it)."
                        fields=TEMPLATE_FIELDS
                        examples=template_examples
                    />
                    }.into_any(),
                    "workflows" => view! {
                    <JsonSetting
                        name="workflows"
                        title="Workflows"
                        help="Steps in order: run a template (its sessions' last replies are the step's output), approve (wait for your go-ahead: in the panel below, or from the notification's link), or notify. In inputs, titles and messages, {{input}} is the workflow's input and {{steps.<id>.output}} an earlier step's output. when: {\"step\": id, \"contains\" / \"not_contains\": text, or \"changed\": true} runs a step only if that holds (changed compares the output's last RESULT: line with the previous run's, so ask the template for one). A failed run step ends the run unless continue_on_failure. Run workflows by hand below, or from an automation (choose the workflow as its template)."
                        presets=workflow_presets
                        example=r#"[
          {"name": "disk-watch", "steps": [
            {"id": "check", "kind": "run", "template": "disk-check", "input": "{{input}}"},
            {"id": "tell", "kind": "notify", "title": "Disks changed", "message": "{{steps.check.output}}", "when": {"step": "check", "changed": true}}
          ]}
        ]"#
                    />
                        <WorkflowRunsPanel />
                    }.into_any(),
                    "triggers" => view! {
                        <AutomationsSetting />
                    }.into_any(),
                    "views" => view! {
                    <ListSetting
                        name="views"
                        title="Views"
                        noun="view"
                        help="The screens of this realm's Views menu, built from its data: a table or board of a collection's records (a board's columns are a field's values, and moving a card sets the field), one record with its history and sessions, a chart of a series, a feed of open decisions or of sessions, or a page of Markdown embedding other views with {{view:name}}. Actions are buttons on each record: they set fields and/or start a template with the record as its input. Pick the realm in the header to edit its views."
                        fields=VIEW_FIELDS
                        examples=view_examples
                    />
                    }.into_any(),
                    "memory" => view! {
                        <MemorySetting />
                    }.into_any(),
                    "memex" => view! {
                        <crate::memex::MemexSettings />
                    }.into_any(),
                    "memex-folders" => view! {
                    <ListSetting
                        name="memex_folders"
                        title="Memex folders"
                        noun="folder"
                        help="Folders on a worker that the memex keeps in sync: documents and papers (PDF, Word, Markdown, HTML, text), photos and videos in them and their subfolders are read where they are, by the c6-extract kit on that worker (it needs Docker or Podman); changes are picked up every few minutes, and removed files leave the memex. Hidden files are skipped."
                        fields=FOLDER_FIELDS
                        examples=folder_examples
                    />
                    }.into_any(),
                    "memex-scopes" => view! {
                    <ListSetting
                        name="memex_scopes"
                        title="Memex scopes"
                        noun="rule"
                        help="What sessions may see in the memex. Every session sees sessions, outputs, web pages, notes, documents and papers; a rule lets sessions with its labels also see more kinds (email, photo). You, in the UI, see everything."
                        fields=SCOPE_FIELDS
                        examples=scope_examples
                    />
                    }.into_any(),
                    "mail" => (move || { api::realm().track(); view! { <crate::mail::GoogleSettings /> <crate::mail::SenderMarks /> } }).into_any(),
                    "slack" => view! { <crate::chat::SlackSettings /> }.into_any(),
                    "brief" => view! {
                        <OwnOrRoot name="brief" />
                        <BriefSetting />
                    }.into_any(),
                    "updates" => view! {
                        <UpdatesSetting />
                    }.into_any(),
                    "system" => view! {
                        <Realms />
                    }.into_any(),
                    "apps" => view! {
                        <Apps />
                    }.into_any(),
                    "grants" => view! {
                        <Grants />
                    }.into_any(),
                    "hosts" => view! {
                    <ListSetting
                        name="hosts"
                        title="Hosts"
                        noun="host"
                        help="Machines your workers reach over SSH (keys and ~/.ssh/config on the worker; carbon6 never handles SSH keys). Start a session on one by its name; it gets the host's labels (so policies, budgets, routing and memory for env:prod apply). Templates can run on every host with given labels. Check every N minutes to be told when one stops answering (a host notification). See them on the Machines page."
                        fields=HOST_FIELDS
                        examples=host_examples
                    />
                    }.into_any(),
                    "imports" => view! {
                        <SessionImportsSetting />
                    }.into_any(),
                    "backups" => view! {
                        <crate::backups::BackupsSetting />
                    }.into_any(),
                    "upgrades" => view! {
                        <Upgrades />
                    }.into_any(),
                    "watchers" => view! {
                        <crate::watchers::WatchersSettings />
                    }.into_any(),
                    _ => view! {
                        <Connections signed_in=note.get_value().as_deref() == Some("chatgpt") />
                    }.into_any(),
                }}
            </div>
        </main>
    }
}

#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = c6Theme, js_name = get)]
    fn theme_get() -> String;
    #[wasm_bindgen(js_namespace = c6Theme, js_name = set)]
    fn theme_set(choice: &str);
    #[wasm_bindgen(js_namespace = c6Motion, js_name = get)]
    fn motion_get() -> String;
    #[wasm_bindgen(js_namespace = c6Motion, js_name = set)]
    fn motion_set(choice: &str);
}

// Native radio groups span the document, including hidden retained tiles.
// Each mounted setting needs its own group, not just its own checked signal.
fn radio_name(group: &str) -> String {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    format!("{group}-{}", NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

/// Light, dark, or as the system is: kept in this browser.
#[component]
fn AppearanceSetting() -> impl IntoView {
    let theme_name = radio_name("theme");
    let motion_name = radio_name("motion");
    let choice = RwSignal::new(theme_get());
    let theme = window_event_listener(leptos::ev::Custom::new("c6-theme"), move |_: web_sys::Event| {
        let next = theme_get();
        if choice.get_untracked() != next {
            choice.set(next);
        }
    });
    on_cleanup(move || theme.remove());
    let motion = RwSignal::new(motion_get());
    let motion_choice = window_event_listener(leptos::ev::Custom::new("c6-motion-choice"), move |_: web_sys::Event| {
        let next = motion_get();
        if motion.get_untracked() != next {
            motion.set(next);
        }
    });
    on_cleanup(move || motion_choice.remove());
    let option = move |value: &'static str, label: &'static str, what: &'static str| {
        view! {
            <label class="flex cursor-pointer items-start gap-3 rounded-md border border-zinc-200 px-3 py-2 has-checked:border-blue-500 has-checked:bg-blue-50 dark:border-zinc-800 dark:has-checked:border-blue-400 dark:has-checked:bg-blue-950">
                <input type="radio" name=theme_name.clone() class="mt-1 shrink-0" prop:checked=move || choice.get() == value
                    on:change=move |_| { theme_set(value); choice.set(value.to_owned()); } />
                <span class="min-w-0">
                    <span class="block text-sm font-medium">{label}</span>
                    <span class="block text-xs text-muted">{what}</span>
                </span>
            </label>
        }
    };
    let motion_option = move |value: &'static str, label: &'static str, what: &'static str| {
        view! {
            <label class="flex cursor-pointer items-start gap-3 rounded-md border border-zinc-200 px-3 py-2 has-checked:border-blue-500 has-checked:bg-blue-50 dark:border-zinc-800 dark:has-checked:border-blue-400 dark:has-checked:bg-blue-950">
                <input type="radio" name=motion_name.clone() class="mt-1 shrink-0" prop:checked=move || motion.get() == value
                    on:change=move |_| { motion_set(value); motion.set(value.to_owned()); } />
                <span class="min-w-0"><span class="block text-sm font-medium">{label}</span><span class="block text-xs text-muted">{what}</span></span>
            </label>
        }
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Theme"</h2>
            <div class="grid gap-2 @lg/settings:grid-cols-2 @4xl/settings:grid-cols-3">
                {option("system", "System", "Follows your device's setting")}
                {option("light", "Light", "Always light")}
                {option("dark", "Dark", "Always dark")}
            </div>
            <h2 class="font-medium">"Motion"</h2>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                {motion_option("system", "System", "Follows your device's setting")}
                {motion_option("full", "Full", "All motion, regardless of the device setting")}
                {motion_option("reduced", "Reduced", "Short fades; no travel, spinning or pulsing")}
                {motion_option("off", "Off", "No transitions or animations")}
            </div>
            <p class="text-xs text-muted">"Kept in this browser, so each device can have its own."</p>
        </section>
    }
}

/// The user's identity colour preference, shared by every mounted session bar.
#[derive(Clone, Copy)]
pub struct SessionBarDisplay {
    pub colour: RwSignal<c6_api::SessionBarColour>,
    loaded: RwSignal<bool>,
    error: RwSignal<Option<String>>,
}

impl SessionBarDisplay {
    /// Load once in Main and provide as context before rendering bars or Appearance.
    pub fn load() -> Self {
        let display = Self {
            colour: RwSignal::new(c6_api::SessionBarSettings::default().colour),
            loaded: RwSignal::new(false),
            error: RwSignal::new(None),
        };
        spawn_local(async move {
            match api::session_bar_settings().await {
                Ok(settings) => {
                    display.colour.set(settings.colour);
                    display.loaded.set(true);
                }
                Err(e) => display.error.set(Some(e)),
            }
        });
        display
    }
}

#[component]
fn SessionBarSetting() -> impl IntoView {
    use c6_api::SessionBarColour;
    let display = expect_context::<SessionBarDisplay>();
    let busy = RwSignal::new(false);
    let save = move |on: bool| {
        let colour = if on { SessionBarColour::Tinted } else { SessionBarColour::DotOnly };
        let previous = display.colour.get_untracked();
        display.colour.set(colour);
        busy.set(true);
        display.error.set(None);
        spawn_local(async move {
            if let Err(e) = api::put_session_bar_settings(c6_api::SessionBarSettings { colour }).await {
                display.colour.set(previous);
                display.error.set(Some(e));
            }
            busy.set(false);
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Session bar colour"</h2>
            <crate::components::Switch on=move || display.colour.get() == SessionBarColour::Tinted
                on_change=save disabled=move || !display.loaded.get() || busy.get() label="Coloured stripe"
                hint="On: a coloured stripe along the bar. Off: Dot only, with a neutral bar." />
            <p class="text-xs text-muted">"Aspect marks keep their colours. Existing hover behaviour and click actions stay the same. Kept in carbon6 across realms and devices."</p>
            {move || display.error.get().map(|e| view! { <ErrorBox message=e /> })}
        </section>
    }
}

/// The user's display preference, shared by every mounted transcript.
#[derive(Clone, Copy)]
pub struct TranscriptDisplay {
    pub show_thinking: RwSignal<bool>,
    pub times: RwSignal<c6_api::TranscriptTimes>,
    loaded: RwSignal<bool>,
    error: RwSignal<Option<String>>,
}

impl TranscriptDisplay {
    pub fn load() -> Self {
        let display = Self {
            show_thinking: RwSignal::new(c6_api::TranscriptSettings::default().show_thinking),
            times: RwSignal::new(c6_api::TranscriptTimes::default()),
            loaded: RwSignal::new(false),
            error: RwSignal::new(None),
        };
        spawn_local(async move {
            match api::transcript_settings().await {
                Ok(settings) => {
                    display.show_thinking.set(settings.show_thinking);
                    display.times.set(settings.times);
                    display.loaded.set(true);
                }
                Err(e) => display.error.set(Some(e)),
            }
        });
        display
    }
}

pub fn show_thinking() -> RwSignal<bool> {
    expect_context::<TranscriptDisplay>().show_thinking
}

/// Which transcript entries show their time.
pub fn transcript_times() -> RwSignal<c6_api::TranscriptTimes> {
    expect_context::<TranscriptDisplay>().times
}

#[component]
fn TranscriptSetting() -> impl IntoView {
    let display = expect_context::<TranscriptDisplay>();
    let busy = RwSignal::new(false);
    let toggle = move |show_thinking| {
        let previous = display.show_thinking.get_untracked();
        display.show_thinking.set(show_thinking);
        busy.set(true);
        display.error.set(None);
        spawn_local(async move {
            let times = display.times.get_untracked();
            if let Err(e) = api::put_transcript_settings(c6_api::TranscriptSettings { show_thinking, times }).await {
                display.show_thinking.set(previous);
                display.error.set(Some(e));
            }
            busy.set(false);
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Session transcripts"</h2>
            <crate::components::Switch on=move || display.show_thinking.get() on_change=toggle
                disabled=move || !display.loaded.get() || busy.get() label="Show thinking"
                hint="Show model reasoning expanded, labelled Thinking; otherwise hide it from transcripts." />
            <label class="block space-y-1">
                <span class="block text-sm font-medium">"Times"</span>
                <select class=INPUT disabled=move || !display.loaded.get() || busy.get()
                    on:change=move |ev| {
                        let times = match event_target_value(&ev).as_str() {
                            "all" => c6_api::TranscriptTimes::All,
                            "off" => c6_api::TranscriptTimes::Off,
                            _ => c6_api::TranscriptTimes::Exchanges,
                        };
                        let previous = display.times.get_untracked();
                        display.times.set(times);
                        busy.set(true);
                        display.error.set(None);
                        spawn_local(async move {
                            let show_thinking = display.show_thinking.get_untracked();
                            if let Err(e) = api::put_transcript_settings(c6_api::TranscriptSettings { show_thinking, times }).await {
                                display.times.set(previous);
                                display.error.set(Some(e));
                            }
                            busy.set(false);
                        });
                    }>
                    <option value="exchanges" selected=move || display.times.get() == c6_api::TranscriptTimes::Exchanges>"On your messages and what arrives on its own"</option>
                    <option value="all" selected=move || display.times.get() == c6_api::TranscriptTimes::All>"On every entry"</option>
                    <option value="off" selected=move || display.times.get() == c6_api::TranscriptTimes::Off>"Off"</option>
                </select>
                <span class="block text-xs text-muted">"Days and long pauses are marked between entries; any entry shows its time when you point at it."</span>
            </label>
            <p class="text-xs text-muted">"Kept in carbon6 across realms and devices; does not change what models receive."</p>
            {move || display.error.get().map(|e| view! { <ErrorBox message=e /> })}
        </section>
    }
}

/// In a realm, whether a setting is its own or follows root's (set in the
/// console); changing it here gives the realm its own.
#[component]
fn OwnOrRoot(name: &'static str) -> impl IntoView {
    let Some(realm) = crate::place::realm() else { return ().into_any() };
    let own = LocalResource::new(move || api::own_setting(name));
    let error = RwSignal::new(None::<String>);
    let reset = move |_| {
        spawn_local(async move {
            match api::drop_own_setting(name).await {
                Ok(()) => {
                    let _ = window().location().reload();
                }
                Err(e) => error.set(Some(e)),
            }
        });
    };
    view! {
        {move || own.get().and_then(Result::ok).map(|own| {
            let realm = realm.clone();
            view! {
                <div class="flex flex-wrap items-center gap-2 rounded-md bg-zinc-100 px-3 py-2 text-sm text-zinc-700 dark:bg-zinc-900 dark:text-zinc-300">
                    <span class="flex-1">{if own {
                        format!("Realm {realm} sets this itself.")
                    } else {
                        format!("Realm {realm} follows root's (set in the console). Changing it here gives {realm} its own.")
                    }}</span>
                    {own.then(|| view! { <button class=format!("{BUTTON_QUIET} text-xs") on:click=reset>"Use root's"</button> })}
                </div>
            }
        })}
        {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
    }
    .into_any()
}

/// In a realm (or one the console picked, `realm`), root's entries of a
/// list it uses as well as its own (read-only here: they are edited as
/// root's). A realm's own entry of the same name replaces root's, so those
/// aren't listed.
#[component]
fn Inherited(name: &'static str, #[prop(optional_no_strip)] realm: Option<RwSignal<String>>) -> impl IntoView {
    let picked = move || realm.map(|r| r.get()).filter(|r| r != "root");
    if realm.is_none() && crate::place::realm().is_none() {
        return ().into_any();
    }
    let key = name.replace('-', "_");
    let entries = LocalResource::new(move || {
        let (realm, key) = (picked().or_else(crate::place::realm), key.clone());
        async move {
            match realm {
                Some(r) => api::effective_list(r, key).await,
                None => Ok(Vec::new()),
            }
        }
    });
    let label = |e: &serde_json::Value| {
        ["name", "model", "title", "event"]
            .iter()
            .find_map(|k| e[*k].as_str().filter(|s| !s.is_empty()).map(str::to_owned))
            .unwrap_or_else(|| "(entry)".into())
    };
    let what = |e: &serde_json::Value| {
        ["description", "help", "url", "kind"]
            .iter()
            .find_map(|k| e[*k].as_str().filter(|s| !s.is_empty()).map(str::to_owned))
            .unwrap_or_default()
    };
    view! {
        {move || entries.get().and_then(Result::ok).map(|all| {
            let from_root: Vec<serde_json::Value> = all.into_iter().filter(|x| x["from"] != "realm").collect();
            (!from_root.is_empty()).then(|| view! {
                <details class="rounded-md border border-dashed border-zinc-300 px-3 py-2 text-sm dark:border-zinc-700">
                    <summary class="cursor-pointer text-zinc-600 dark:text-zinc-400">
                        {match realm {
                            Some(_) => format!("Also in use, from root ({}): edit them under root", from_root.len()),
                            None => format!("Also in use, from root ({}): set in the console", from_root.len()),
                        }}
                    </summary>
                    <ul class="mt-2 space-y-1">
                        {from_root.into_iter().map(|x| {
                            let e = &x["entry"];
                            let from = x["from"].as_str().unwrap_or("root").to_owned();
                            let applies: Vec<String> = e["applies_to"].as_array().map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect()).unwrap_or_default();
                            view! {
                                <li class="flex flex-wrap items-baseline gap-2" title=serde_json::to_string_pretty(e).unwrap_or_default()>
                                    <span class="font-mono text-xs">{label(e)}</span>
                                    <span class="min-w-0 flex-1 truncate text-xs text-muted">{what(e)}</span>
                                    {applies.into_iter().map(|l| view! { <crate::labels::LabelChip label=l auto=true stay=true /> }).collect_view()}
                                    {(from != "root").then(|| view! { <span class="rounded bg-zinc-100 px-1 text-[11px] text-muted dark:bg-zinc-800">{from.clone()}</span> })}
                                </li>
                            }
                        }).collect_view()}
                    </ul>
                </details>
            })
        })}
    }
    .into_any()
}

/// Which realm's own routing rules the console edits: root's (every
/// realm's defaults) or one realm's, which it uses before root's and no
/// other realm uses.
#[component]
fn RulesFor(realm: RwSignal<String>) -> impl IntoView {
    let realms = LocalResource::new(move || {
        crate::api::realms_changed().track();
        crate::api::realms()
    });
    view! {
        <div class="flex flex-wrap items-center gap-3 text-sm">
            <label class="text-zinc-600 dark:text-zinc-400" for="routes-realm">"Rules for"</label>
            <select id="routes-realm" class=format!("{INPUT} w-auto!") prop:value=move || realm.get()
                on:change=move |ev| realm.set(event_target_value(&ev))>
                <option value="root">"root: every realm's defaults"</option>
                {move || realms.get().and_then(Result::ok).unwrap_or_default().into_iter()
                    .filter(|r| r.id != "root" && r.id != "commons")
                    .map(|r| {
                        let text = if r.name == r.id { r.id.clone() } else { format!("{} ({})", r.id, r.name) };
                        view! { <option value=r.id.clone()>{text}</option> }
                    })
                    .collect_view()}
            </select>
            {move || (realm.get() != "root").then(|| view! {
                <p class="w-full rounded-md bg-sky-50 px-3 py-2 text-sky-900 dark:bg-sky-950 dark:text-sky-200">
                    {format!("Rules here are realm {}'s own: its sessions use them before root's, and no other realm uses them.", realm.get())}
                </p>
            })}
        </div>
    }
}

/// Realms (docs/os.md §3): yours, and which workers and connections serve
/// each.
#[component]
fn Realms() -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let realms = LocalResource::new(move || {
        tick.track();
        crate::api::realms_changed().track();
        crate::api::realms()
    });
    let connections = crate::resources::connections();
    let live = crate::api::live();
    let (id, name, description) = (RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()));
    let error = RwSignal::new(None::<String>);
    let run = move |f: std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>>>>| {
        spawn_local(async move {
            match f.await {
                Ok(()) => {
                    error.set(None);
                    tick.update(|t| *t += 1);
                    connections.refetch();
                }
                Err(e) => error.set(Some(e)),
            }
        });
    };
    let create = move |_| {
        let r = c6_api::RealmIn {
            id: id.get_untracked(),
            name: name.get_untracked(),
            description: description.get_untracked(),
            reads_commons: None,
        };
        run(Box::pin(async move {
            crate::api::create_realm(r).await?;
            id.set(String::new());
            name.set(String::new());
            description.set(String::new());
            Ok(())
        }));
    };
    // "a, b": a list of realms (empty: all).
    let parse = |s: String| s.split(',').map(|x| x.trim().to_owned()).filter(|x| !x.is_empty()).collect::<Vec<_>>();
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Realms"</h2>
            <p class="text-sm text-muted">"A realm organises an app or a project: its own sessions, collections, decisions, secrets, memory and settings. Root is carbon6's administration, home is yours; create more as needed. A realm inherits root's settings. Realms read commons by default; each can turn reads off. Realms publish into it, and you review each item (Decisions) before it is there."</p>
            <p class="text-sm text-muted">"Realms organise your work. They aren't a security boundary: sessions on a shared worker can reach each other's files. A worker limited to one realm doesn't prevent delegation to agents with wider access."</p>
            {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
            {move || realms.get().and_then(Result::ok).map(|rs| rs.into_iter().map(|r| {
                let rid = r.id.clone();
                let removable = r.id != "root" && r.id != "home" && r.id != "commons";
                let holds = r.id != "root" && r.id != "commons";
                let (cid, cname, cdesc, reads) = (r.id.clone(), r.name.clone(), r.description.clone(), r.reads_commons);
                view! {
                    <div class="flex items-center gap-2 rounded-md border border-zinc-200 px-3 py-2 text-sm dark:border-zinc-800">
                        <span class="font-mono font-medium">{r.id.clone()}</span>
                        <span>{r.name.clone()}</span>
                        <span class="min-w-0 flex-1 truncate text-muted">{r.description.clone()}</span>
                        <crate::workspace::Go to=crate::workspace::View::Explore { realm: r.id.clone(), section: String::new(), kind: String::new(), id: String::new() } class=format!("{BUTTON_QUIET} text-xs")>"Explore"</crate::workspace::Go>
                        {holds.then(|| view! {
                            <div class="shrink-0">
                                <crate::components::Switch on=move || reads label="reads commons"
                                    title="Every realm reads commons, the knowledge shared by all, unless you turn it off"
                                    on_change=move |on| {
                                        let r = c6_api::RealmIn { id: String::new(), name: cname.clone(), description: cdesc.clone(), reads_commons: Some(on) };
                                        let cid = cid.clone();
                                        run(Box::pin(async move { crate::api::update_realm(cid, r).await.map(|_| ()) }));
                                    } />
                            </div>
                        })}
                        {removable.then(|| view! {
                            <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| {
                                let rid = rid.clone();
                                if window().confirm_with_message(&format!("Delete realm {rid}? Only a realm that owns nothing can be deleted.")).unwrap_or(false) {
                                    run(Box::pin(async move { crate::api::delete_realm(rid).await }));
                                }
                            }>"Delete"</button>
                        })}
                    </div>
                }
            }).collect_view())}
            <div class="flex flex-wrap gap-2">
                <input class=format!("{INPUT} w-32") placeholder="id (e.g. factory)" prop:value=move || id.get() on:input=move |ev| id.set(event_target_value(&ev)) />
                <input class=format!("{INPUT} w-40") placeholder="Name" prop:value=move || name.get() on:input=move |ev| name.set(event_target_value(&ev)) />
                <input class=format!("{INPUT} min-w-0 flex-1") placeholder="What it is for" prop:value=move || description.get() on:input=move |ev| description.set(event_target_value(&ev)) />
                <button class=BUTTON on:click=create>"Create a realm"</button>
            </div>
            <h3 class="pt-2 text-sm font-medium">"Which realms each worker and connection serves"</h3>
            <p class="text-xs text-muted">"Empty: every realm. A list limits which realms may use that worker or connection; it does not isolate their files or delegated work."</p>
            <div class="space-y-1 text-sm">
                {move || live.workers.get().into_iter().filter(|w| w.role != "memex" && w.role != "head").map(|w| {
                    let text = RwSignal::new(w.realms.join(", "));
                    let wid = w.id.to_string();
                    view! {
                        <div class="flex items-center gap-2">
                            <span class="w-48 truncate">{format!("Worker {}", w.name)}</span>
                            <input class=format!("{INPUT} min-w-0 flex-1 py-1") placeholder="every realm" prop:value=move || text.get() on:input=move |ev| text.set(event_target_value(&ev)) />
                            <button class=BUTTON_QUIET on:click=move |_| {
                                let (wid, realms) = (wid.clone(), parse(text.get_untracked()));
                                run(Box::pin(async move { crate::api::set_availability("workers", wid, realms).await }));
                            }>"Save"</button>
                        </div>
                    }
                }).collect_view()}
                {move || connections.get().and_then(Result::ok).map(|cs| cs.into_iter().map(|c| {
                    let text = RwSignal::new(c.realms.join(", "));
                    let cid = c.id.clone();
                    view! {
                        <div class="flex items-center gap-2">
                            <span class="w-48 truncate">{format!("Connection {}", c.name)}</span>
                            <input class=format!("{INPUT} min-w-0 flex-1 py-1") placeholder="every realm" prop:value=move || text.get() on:input=move |ev| text.set(event_target_value(&ev)) />
                            <button class=BUTTON_QUIET on:click=move |_| {
                                let (cid, realms) = (cid.clone(), parse(text.get_untracked()));
                                run(Box::pin(async move { crate::api::set_availability("connections", cid, realms).await }));
                            }>"Save"</button>
                        </div>
                    }
                }).collect_view())}
            </div>
        </section>
    }
}

/// Packages (docs/packages.md): the local registry, and what is
/// installed; installing, upgrading and removing wait for your decision.
#[component]
fn Apps() -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let registry = LocalResource::new(move || {
        tick.track();
        crate::api::packages()
    });
    let installed = LocalResource::new(move || {
        tick.track();
        crate::api::installs()
    });
    let text = RwSignal::new(String::new());
    let realm = RwSignal::new(String::new());
    let inst_name = RwSignal::new(String::new());
    let error = RwSignal::new(None::<String>);
    // The instance whose settings are open, and their text.
    let editing = RwSignal::new(None::<(i64, String)>);
    let note = RwSignal::new(None::<String>);
    let done = move |r: Result<String, String>| match r {
        Ok(n) => {
            error.set(None);
            note.set(Some(n));
            tick.update(|t| *t += 1);
        }
        Err(e) => error.set(Some(e)),
    };
    // A manifest, or {manifest, files}.
    let parsed = move || -> Result<c6_api::PackageIn, String> {
        let v: serde_json::Value = serde_json::from_str(&text.get_untracked()).map_err(|e| format!("The package is not JSON: {e}"))?;
        if v.get("manifest").is_some() {
            serde_json::from_value(v).map_err(|e| e.to_string())
        } else {
            Ok(c6_api::PackageIn { manifest: v, ..Default::default() })
        }
    };
    let add = move |then_install: bool| {
        let p = match parsed() {
            Ok(p) => p,
            Err(e) => return error.set(Some(e)),
        };
        spawn_local(async move {
            let r = async {
                let info = crate::api::add_package(p).await?;
                text.set(String::new());
                if !then_install {
                    return Ok(format!("Added {} {} to the registry.", info.name, info.version));
                }
                let i = crate::api::install_package(c6_api::InstallIn {
                    package: info.name,
                    version: info.version,
                    realm: realm.get_untracked(),
                    name: inst_name.get_untracked(),
                })
                .await?;
                Ok(format!("Installing waits for your decision (#{}) in the console's Decisions.", i.decision.unwrap_or_default()))
            }
            .await;
            done(r);
        });
    };
    // Choosing a package file: on this device, the head or a worker.
    let picking = RwSignal::new(false);
    let picked = Callback::new(move |(name, content): (String, String)| {
        picking.set(false);
        error.set(None);
        text.set(content);
        note.set(Some(format!("Loaded `{name}`. Add it to the registry, or add and install it.")));
    });
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Packages"</h2>
            <p class="text-sm text-muted">"Everything you install is a package: an app (it owns data: collections, triggers, settings), a library (configuration that owns nothing), or a kit (software that workers build and run in a sandbox, with tools for agents). An app or library is installed in a realm you choose, as an instance with a name; one package can be installed many times. Its code is its package's and changes only by upgrading (or switching to a fork); what it owns is written only by it. Installing asks you once for everything it and what it requires need. The registry below is local to this head."</p>
            {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
            {move || note.get().map(|n| view! { <div class="md rounded-md bg-zinc-50 p-3 text-sm dark:bg-zinc-900" on:click=crate::mentions::link_clicks() inner_html=crate::markdown::to_html(&n)></div> })}
            <h3 class="text-sm font-medium">"Installed"</h3>
            {move || installed.get().and_then(Result::ok).map(|list| {
                if list.is_empty() {
                    return view! { <p class="text-sm text-muted">"Nothing yet."</p> }.into_any();
                }
                let names: std::collections::HashMap<i64, String> = list.iter().map(|i| (i.id, i.package.clone())).collect();
                list.into_iter().map(|i| {
                    let (id1, id2, id3) = (i.id, i.id, i.id);
                    let in_realm = !i.realm.is_empty();
                    let (realm, inst) = (i.realm.clone(), i.name.clone());
                    let settings_text = serde_json::to_string_pretty(&i.settings).unwrap_or_default();
                    let has_settings = i.settings.as_object().is_some_and(|o| !o.is_empty());
                    let by: Vec<String> = i.required_by.iter().filter_map(|b| names.get(b).cloned()).collect();
                    let title = if i.name.is_empty() || i.name == i.package { i.package.clone() } else { format!("{} ({})", i.name, i.package) };
                    let (prealm, pinst, providers) = (i.realm.clone(), i.name.clone(), i.providers.clone());
                    view! {
                        <div class="flex flex-wrap items-center gap-2 rounded-md border border-zinc-200 px-3 py-2 text-sm dark:border-zinc-800">
                            <span class="font-medium">{title}</span>
                            <span class="text-xs text-muted">{format!("{} · {}{} · {}", i.version, i.roles.join(" and "), if i.realm.is_empty() { " for workers".to_owned() } else { format!(" in {}", i.realm) }, i.state)}</span>
                            <span class="min-w-0 flex-1 truncate text-xs text-muted">{(!by.is_empty()).then(|| format!("required by {}", by.join(", ")))}</span>
                            // Waiting on your answer: in the console's Decisions.
                            {matches!(i.state.as_str(), "installing" | "upgrading" | "removing").then(|| view! {
                                <a rel="external" href="/admin/decisions" class="rounded bg-amber-100 px-1.5 text-xs text-amber-900 hover:underline dark:bg-amber-950 dark:text-amber-200">
                                    {format!("Waiting for your answer{}", i.decision.map(|d| format!(" (#{d})")).unwrap_or_default())}" "{crate::icons::icon(crate::icons::Icon::ArrowUpRight, crate::icons::Size::S14)}
                                </a>
                            })}
                            {(!i.problems.is_empty()).then(|| view! { <span class="w-full text-xs text-red-600">{i.problems.join("; ")}</span> })}
                            {has_settings.then(|| view! {
                                <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| {
                                    if editing.get_untracked().is_some_and(|(e, _)| e == id3) { editing.set(None) } else { editing.set(Some((id3, settings_text.clone()))) }
                                }>"Settings"</button>
                            })}
                            {in_realm.then(|| view! {
                                <a class=format!("{BUTTON_QUIET} text-xs") href=crate::api::export_url(&realm, &inst, "", false) download=format!("{inst}.json")>"Export"</a>
                                <a class=format!("{BUTTON_QUIET} text-xs") href=crate::api::export_url(&realm, &inst, "", true) download=format!("{inst}-with-data.json")>"Export with data"</a>
                                <a class=format!("{BUTTON_QUIET} text-xs") title="As a new package forked from it, to change and install" href=crate::api::export_url(&realm, &inst, &format!("{inst}-fork"), false) download=format!("{inst}-fork.json")>"Export as fork"</a>
                            })}
                            <button class=format!("{BUTTON_QUIET} text-xs") title="To the newest version in the registry" on:click=move |_| spawn_local(async move {
                                done(crate::api::upgrade_install(id1).await.map(|i| format!("Upgrading waits for your decision (#{}) in Decisions.", i.decision.unwrap_or_default())));
                            })>"Upgrade…"</button>
                            <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| spawn_local(async move {
                                done(crate::api::remove_install(id2).await.map(|i| format!("Removing waits for your decision (#{}) in Decisions.", i.decision.unwrap_or_default())));
                            })>"Remove…"</button>
                            {(!providers.is_empty()).then(|| view! { <Accounts realm=prealm.clone() instance=pinst.clone() providers=providers.clone() /> })}
                            {move || editing.get().filter(|(e, _)| *e == id3).map(|(_, t)| view! {
                                <div class="w-full space-y-2 pt-1">
                                    <textarea class=format!("{INPUT} min-h-24 font-mono text-xs") prop:value=t on:input=move |ev| editing.set(Some((id3, event_target_value(&ev))))></textarea>
                                    <button class=format!("{BUTTON} text-xs") on:click=move |_| {
                                        let text = editing.get_untracked().map(|(_, t)| t).unwrap_or_default();
                                        spawn_local(async move {
                                            let r = match serde_json::from_str::<serde_json::Value>(&text) {
                                                Ok(v) => crate::api::set_install_settings(id3, v).await.map(|_| { editing.set(None); "Settings saved.".to_owned() }),
                                                Err(e) => Err(format!("The settings are not JSON: {e}")),
                                            };
                                            done(r);
                                        });
                                    }>"Save settings"</button>
                                </div>
                            })}
                        </div>
                    }
                }).collect_view().into_any()
            })}
            <h3 class="text-sm font-medium">"Registry"</h3>
            {move || registry.get().and_then(Result::ok).map(|list| list.into_iter().map(|p| {
                let (name, version) = (p.name.clone(), p.version.clone());
                let installed = !p.installed_in.is_empty();
                view! {
                    <div class="flex flex-wrap items-center gap-2 px-1 text-sm">
                        <span class="font-mono">{format!("{} {}", p.name, p.version)}</span>
                        <span class="rounded bg-zinc-100 px-1.5 text-xs dark:bg-zinc-800">{p.roles.join(", ")}</span>
                        <span class="min-w-0 flex-1 truncate text-xs text-muted">{p.description.clone()}</span>
                        {(!p.requires.is_empty()).then(|| view! { <span class="text-xs text-muted">{format!("requires {}", p.requires.iter().map(|(n, r)| format!("{n} {r}")).collect::<Vec<_>>().join(", "))}</span> })}
                        {(!installed).then(|| view! {
                            <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| {
                                let (name, version) = (name.clone(), version.clone());
                                spawn_local(async move {
                                    done(crate::api::install_package(c6_api::InstallIn { package: name, version, realm: realm.get_untracked(), name: inst_name.get_untracked() }).await
                                        .map(|i| format!("Installing waits for your decision (#{}) in Decisions.", i.decision.unwrap_or_default())));
                                });
                            }>"Install…"</button>
                        })}
                    </div>
                }
            }).collect_view())}
            <textarea class=format!("{INPUT} min-h-32 font-mono text-xs") placeholder=r#"{"package": "crm", "version": "1.0.0", "realm": "crm", "requires": {...}, "contents": {...}} — or {"manifest": {...}, "files": {"Dockerfile": "<base64>"}} for a kit"#
                prop:value=move || text.get() on:input=move |ev| text.set(event_target_value(&ev))></textarea>
            <div class="flex flex-wrap items-center gap-2">
                <button class=BUTTON_QUIET on:click=move |_| picking.set(true)>"Choose a file…"</button>
                {move || picking.get().then(|| view! {
                    <crate::files::FilePicker title="Choose a package file" extensions=&[".json"] on_pick=picked on_cancel=Callback::new(move |()| picking.set(false)) />
                })}
                <span class="flex-1"></span>
                <input class=format!("{INPUT} w-40 py-1 text-sm") title="The realm to install it in; it must exist" placeholder="realm (default: home)" prop:value=move || realm.get() on:input=move |ev| realm.set(event_target_value(&ev)) />
                <input class=format!("{INPUT} w-40 py-1 text-sm") title="The instance's name in that realm" placeholder="name (default: the package's)" prop:value=move || inst_name.get() on:input=move |ev| inst_name.set(event_target_value(&ev)) />
                <button class=BUTTON_QUIET on:click=move |_| add(false)>"Add to registry"</button>
                <button class=BUTTON on:click=move |_| add(true)>"Add and install…"</button>
            </div>
        </section>
    }
}

/// An app's connected accounts (docs/knowledge.md §6.2): connect one per
/// provider it declares (you sign in there), or disconnect.
#[component]
fn Accounts(realm: String, instance: String, providers: Vec<String>) -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let error = RwSignal::new(None::<String>);
    let (r1, i1) = (realm.clone(), instance.clone());
    let list = LocalResource::new(move || {
        tick.track();
        let (r, i) = (r1.clone(), i1.clone());
        async move { crate::api::app_accounts(&r, &i).await }
    });
    let (r2, i2) = (StoredValue::new(realm), StoredValue::new(instance));
    view! {
        <div class="w-full space-y-1 pt-1 text-xs">
            {move || list.get().and_then(Result::ok).map(|accts| accts.into_iter().map(|a| {
                let id = a.id.clone();
                view! {
                    <div class="flex items-center gap-2">
                        <span>{format!("{} · {}", a.provider, a.account)}</span>
                        <button class="underline" on:click=move |_| {
                            let id = id.clone();
                            spawn_local(async move {
                                match crate::api::remove_account(&r2.get_value(), &i2.get_value(), &id).await {
                                    Ok(()) => tick.update(|t| *t += 1),
                                    Err(e) => error.set(Some(e)),
                                }
                            });
                        }>"Disconnect"</button>
                    </div>
                }
            }).collect_view())}
            <div class="flex flex-wrap gap-2">
                {providers.into_iter().map(|p| {
                    let label = format!("Connect a {p} account");
                    view! {
                        <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| {
                            let p = p.clone();
                            spawn_local(async move {
                                match crate::api::connect_account(&r2.get_value(), &i2.get_value(), &p).await {
                                    Ok(url) => { let _ = window().location().set_href(&url); }
                                    Err(e) => error.set(Some(e)),
                                }
                            });
                        }>{label}</button>
                    }
                }).collect_view()}
            </div>
            {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
        </div>
    }
}

/// Grants (docs/os.md §3.7): how data may flow between realms, each use
/// logged; requests from agents arrive as decisions.
#[component]
fn Grants() -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let grants = LocalResource::new(move || {
        tick.track();
        crate::api::grants()
    });
    let (from, to, kind, mode) = (
        RwSignal::new(String::new()),
        RwSignal::new(String::new()),
        RwSignal::new("collection".to_owned()),
        RwSignal::new("read".to_owned()),
    );
    let (what, filter, note) = (RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()));
    let error = RwSignal::new(None::<String>);
    let shown = RwSignal::new(None::<(String, Vec<c6_api::GrantUse>)>);
    let after = move |r: Result<(), String>| match r {
        Ok(()) => {
            error.set(None);
            tick.update(|t| *t += 1);
        }
        Err(e) => error.set(Some(e)),
    };
    let create = move |_| {
        let list: Vec<String> = what.get_untracked().split(',').map(|x| x.trim().to_owned()).filter(|x| !x.is_empty()).collect();
        let scope = match kind.get_untracked().as_str() {
            "collection" => {
                let mut s = serde_json::json!({"collection": list.first().cloned().unwrap_or_default()});
                let f = filter.get_untracked();
                if !f.trim().is_empty() {
                    match serde_json::from_str::<serde_json::Value>(&f) {
                        Ok(w) => s["where"] = w,
                        Err(e) => return error.set(Some(format!("the filter is not JSON: {e}"))),
                    }
                }
                s
            }
            "memex" => serde_json::json!({"kinds": list}),
            _ => serde_json::json!({"methods": list}),
        };
        let g = c6_api::GrantIn {
            from_realm: from.get_untracked(),
            to_realm: to.get_untracked(),
            kind: kind.get_untracked(),
            scope,
            mode: mode.get_untracked(),
            expires_at: None,
            note: note.get_untracked(),
        };
        spawn_local(async move {
            let r = crate::api::create_grant(g).await.map(|_| {
                what.set(String::new());
                filter.set(String::new());
                note.set(String::new());
            });
            after(r);
        });
    };
    let modes = move || match kind.get().as_str() {
        "collection" => vec!["read", "append", "snapshot"],
        "memex" => vec!["read"],
        _ => vec!["call"],
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Grants"</h2>
            <p class="text-sm text-muted">"Realms share nothing unless you grant it: one realm reading another's collection (or some of its records), adding to it, taking a copy once, reading its knowledge, or calling its operations (drafting mail through home's accounts). Every use is logged; revoking stops the flow, and what already crossed stays. Agents ask for grants as decisions."</p>
            {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
            {move || grants.get().and_then(Result::ok).map(|gs| {
                if gs.is_empty() {
                    return view! { <p class="text-sm text-muted">"No grants."</p> }.into_any();
                }
                gs.into_iter().map(|g| {
                    let (gid, gid2) = (g.id.clone(), g.id.clone());
                    let live = g.state == "active" || g.state == "requested";
                    let summary = match g.kind.as_str() {
                        "collection" => format!("collection {}{}", g.scope["collection"].as_str().unwrap_or("?"), g.scope.get("where").map(|w| format!(" where {w}")).unwrap_or_default()),
                        "memex" => format!("knowledge {}", g.scope["kinds"].as_array().filter(|k| !k.is_empty()).map(|k| k.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(", ")).unwrap_or_else(|| "(all kinds)".into())),
                        _ => format!("operations {}", g.scope["methods"].as_array().map(|k| k.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(", ")).unwrap_or_default()),
                    };
                    view! {
                        <div class="rounded-md border border-zinc-200 px-3 py-2 text-sm dark:border-zinc-800">
                            <div class="flex flex-wrap items-center gap-2">
                                <span class="font-mono">{format!("{} → {}", g.from_realm, g.to_realm)}</span>
                                <span class="rounded bg-zinc-100 px-1.5 text-xs dark:bg-zinc-800">{g.mode.clone()}</span>
                                <span class="min-w-0 flex-1 truncate">{summary}</span>
                                <span class=if g.state == "active" { "text-xs text-emerald-600" } else { "text-xs text-muted" }>{g.state.clone()}</span>
                                <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| {
                                    let gid = gid.clone();
                                    if shown.get_untracked().is_some_and(|(s, _)| s == gid) {
                                        return shown.set(None);
                                    }
                                    spawn_local(async move {
                                        match crate::api::grant_uses(gid.clone()).await {
                                            Ok(u) => shown.set(Some((gid, u))),
                                            Err(e) => error.set(Some(e)),
                                        }
                                    });
                                }>{format!("{} uses", g.uses)}</button>
                                {live.then(|| view! {
                                    <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| {
                                        let gid = gid2.clone();
                                        spawn_local(async move { after(crate::api::revoke_grant(gid).await) });
                                    }>"Revoke"</button>
                                })}
                            </div>
                            {(!g.note.is_empty()).then(|| view! { <p class="text-xs text-muted">{g.note.clone()}</p> })}
                            {
                                let id = g.id.clone();
                                move || shown.get().filter(|(s, _)| *s == id).map(|(_, uses)| view! {
                                    <ul class="mt-1 space-y-0.5 text-xs text-muted">
                                        {uses.into_iter().map(|u| view! {
                                            <li>{format!("{} · {} · {}", crate::util::ago(crate::util::now_ms() - u.at), u.by, u.what)}</li>
                                        }).collect_view()}
                                    </ul>
                                })
                            }
                        </div>
                    }
                }).collect_view().into_any()
            })}
            <div class="flex flex-wrap gap-2">
                <input class=format!("{INPUT} w-28") placeholder="from realm" prop:value=move || from.get() on:input=move |ev| from.set(event_target_value(&ev)) />
                <input class=format!("{INPUT} w-28") placeholder="to realm" prop:value=move || to.get() on:input=move |ev| to.set(event_target_value(&ev)) />
                <select class=SELECT prop:value=move || kind.get() on:change=move |ev| {
                    let k = event_target_value(&ev);
                    mode.set(if k == "operations" { "call" } else { "read" }.to_owned());
                    kind.set(k);
                }>
                    <option value="collection">"collection"</option>
                    <option value="memex">"knowledge"</option>
                    <option value="operations">"operations"</option>
                </select>
                <select class=SELECT prop:value=move || mode.get() on:change=move |ev| mode.set(event_target_value(&ev))>
                    {move || modes().into_iter().map(|m| view! { <option value=m selected=move || mode.get() == m>{m}</option> }).collect_view()}
                </select>
                <input class=format!("{INPUT} min-w-0 flex-1") prop:value=move || what.get() on:input=move |ev| what.set(event_target_value(&ev))
                    placeholder=move || match kind.get().as_str() { "collection" => "collection name", "memex" => "kinds (e.g. note, document; empty: all)", _ => "operations (e.g. memex.mail.draft)" } />
            </div>
            <div class="flex flex-wrap gap-2">
                {move || (kind.get() == "collection").then(|| view! {
                    <input class=format!("{INPUT} w-64") placeholder=r#"only records where (JSON, e.g. {"tier": "gold"})"# prop:value=move || filter.get() on:input=move |ev| filter.set(event_target_value(&ev)) />
                })}
                <input class=format!("{INPUT} min-w-0 flex-1") placeholder="Why (a note)" prop:value=move || note.get() on:input=move |ev| note.set(event_target_value(&ev)) />
                <button class=BUTTON on:click=create>"Grant"</button>
            </div>
        </section>
    }
}

/// carbon6's prompts (docs/os.md §4.6): each editable, with its default.
#[component]
fn Prompts() -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let list = LocalResource::new(move || {
        tick.track();
        crate::api::prompts()
    });
    // A realm's own text replaces root's; root's replaces carbon6's default.
    let in_realm = crate::place::realm().is_some();
    view! {
        <section class="space-y-3">
            <p class="text-sm text-muted">"Everything carbon6 tells a model is here: what agent sessions start with, how conversations are compacted, what subagents and the assistant are told, how action items are worked on, and how the memex reads your records. Change any of them; {{placeholders}} are filled in. A prompt you have not changed follows carbon6's default when a new version improves it."</p>
            {in_realm.then(|| view! { <p class="text-sm text-muted">"This realm uses root's text (set in the console) unless it sets its own here."</p> })}
            {move || list.get().map(|r| match r {
                Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                Ok(ps) => ps.into_iter().map(|p| {
                    let body = RwSignal::new(p.body.clone());
                    let error = RwSignal::new(None::<String>);
                    let name = StoredValue::new(p.name.clone());
                    let save = move |text: String| {
                        spawn_local(async move {
                            match crate::api::set_prompt(name.get_value(), text).await {
                                Ok(()) => { error.set(None); tick.update(|t| *t += 1); }
                                Err(e) => error.set(Some(e)),
                            }
                        });
                    };
                    view! {
                        <details class="rounded-md border border-zinc-200 px-3 py-2 dark:border-zinc-800">
                            <summary class="cursor-pointer select-none text-sm">
                                <span class="font-mono font-medium">{p.name.clone()}</span>
                                {p.edited.then(|| view! { <span class="ml-2 rounded bg-amber-100 px-1 text-xs text-amber-800 dark:bg-amber-900/40 dark:text-amber-300">{if in_realm { "set here" } else { "edited" }}</span> })}
                                <span class="ml-2 text-muted">{p.description.clone()}</span>
                            </summary>
                            <div class="mt-2 space-y-2">
                                <crate::components::CopyButton text=Signal::derive(move || body.get()) label="Copy prompt" />
                                <textarea class=format!("{INPUT} h-48 font-mono text-xs") prop:value=move || body.get() on:input=move |ev| body.set(event_target_value(&ev))></textarea>
                                {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
                                <div class="flex gap-2">
                                    <button class=BUTTON on:click=move |_| save(body.get_untracked())>"Save"</button>
                                    {p.edited.then(|| view! { <button class=BUTTON_QUIET on:click=move |_| save(String::new())>{if in_realm { "Use root's" } else { "Back to the default" }}</button> })}
                                </div>
                            </div>
                        </details>
                    }
                }).collect_view().into_any(),
            })}
        </section>
    }
}

/// Upgrades of the head's and the memex's databases, newest first.
/// Importing sessions from Claude Code and Codex (docs/imports.md): which
/// workers read theirs, from which tools, and which realm a folder's go to.
#[component]
fn SessionImportsSetting() -> impl IntoView {
    let s = RwSignal::new(c6_api::SessionImports::default());
    let loaded = LocalResource::new(api::session_imports);
    let summary = LocalResource::new(api::imports);
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            s.set(v);
        }
    });
    let note = RwSignal::new(None::<Result<&'static str, String>>);
    let save = move |_| {
        let v = s.get_untracked();
        spawn_local(async move {
            note.set(Some(api::set_session_imports(v).await.map(|_| "Saved. Workers look within a minute.")));
            summary.refetch();
        });
    };
    let workers = crate::api::live().workers;
    let toggle = |list: Vec<String>, x: &str, on: bool| {
        let mut l: Vec<String> = list.into_iter().filter(|y| y != x).collect();
        if on {
            l.push(x.to_owned());
        }
        l
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Sessions from Claude Code and Codex"</h2>
                <p class="text-sm text-muted">"A worker you turn this on for brings in the sessions it has in ~/.claude and ~/.codex, and new ones as you go on using those tools: in the Sessions list, searchable, in the memex, and continued here with a message (a Claude Code session through a Claude Code connection keeps Claude Code's own memory of it). Once you continue one here, it is carbon6's."</p>
            </div>
            <div class="flex flex-wrap gap-3 text-sm">
                <span class="text-muted">"Workers:"</span>
                {move || workers.get().into_iter().filter(|w| w.role != "memex").map(|w| {
                    let name = w.name.clone();
                    let n2 = name.clone();
                    view! {
                        <label class="flex items-center gap-1">
                            <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || s.get().workers.contains(&name)
                                on:change=move |ev| { let on = event_target_checked(&ev); s.update(|v| v.workers = toggle(v.workers.clone(), &n2, on)); } />
                            {w.name.clone()}
                        </label>
                    }
                }).collect_view()}
            </div>
            <div class="flex flex-wrap gap-3 text-sm">
                <span class="text-muted">"From:"</span>
                {[("claude_code", "Claude Code"), ("codex", "Codex")].into_iter().map(|(k, label)| view! {
                    <label class="flex items-center gap-1">
                        <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || { let v = s.get(); v.sources.is_empty() || v.sources.iter().any(|x| x == k) }
                            on:change=move |ev| {
                                let on = event_target_checked(&ev);
                                s.update(|v| {
                                    let all = if v.sources.is_empty() { vec!["claude_code".to_owned(), "codex".to_owned()] } else { v.sources.clone() };
                                    v.sources = toggle(all, k, on);
                                });
                            } />
                        {label}
                    </label>
                }).collect_view()}
            </div>
            <div class="space-y-1">
                <p class="text-xs text-muted">"Which realm a session goes to, by its folder (the first rule that matches; else home):"</p>
                {move || s.get().rules.into_iter().enumerate().map(|(i, r)| view! {
                    <div class="flex items-center gap-2">
                        <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="~/work" prop:value=r.folder.clone()
                            on:change=move |ev| { let f = event_target_value(&ev); s.update(|v| v.rules[i].folder = f); } />
                        <span class="text-xs text-muted">{crate::icons::chevron_right()}</span>
                        <input class=format!("{INPUT} w-32 py-1 font-mono text-xs") placeholder="work" prop:value=r.realm.clone()
                            on:change=move |ev| { let x = event_target_value(&ev); s.update(|v| v.rules[i].realm = x); } />
                        <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| s.update(|v| { v.rules.remove(i); })>"Remove"</button>
                    </div>
                }).collect_view()}
                <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| s.update(|v| v.rules.push(c6_api::ImportRule::default()))>"Add a rule"</button>
            </div>
            <div class="flex items-center justify-end gap-3">
                {move || note.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
            {move || summary.get().and_then(Result::ok).and_then(|v| v.as_array().cloned()).filter(|a| !a.is_empty()).map(|rows| view! {
                <p class="text-xs text-muted">"Imported: "{rows.iter().map(|r| format!("{} {} session{} in {}",
                    r["sessions"], if r["source"] == "codex" { "Codex" } else { "Claude Code" },
                    if r["sessions"] == 1 { "" } else { "s" }, r["realm"].as_str().unwrap_or(""))).collect::<Vec<_>>().join(", ")}</p>
            })}
        </section>
    }
}

#[component]
fn DecisionClaritySetting() -> impl IntoView {
    let shown = RwSignal::new(None::<bool>);
    let pending = RwSignal::new(false);
    let error = RwSignal::new(None::<String>);
    let loaded = LocalResource::new(move || {
        api::realm().track();
        api::decision_clarity()
    });
    Effect::new(move || match loaded.get() {
        Some(Ok(enabled)) => {
            shown.set(Some(enabled));
            error.set(None);
        }
        Some(Err(err)) => {
            shown.set(None);
            error.set(Some(err));
        }
        None => shown.set(None),
    });
    let change = move |enabled| {
        pending.set(true);
        spawn_local(async move {
            match api::set_decision_clarity(enabled).await {
                Ok(()) => {
                    shown.set(Some(enabled));
                    error.set(None);
                }
                Err(err) => error.set(Some(err)),
            }
            pending.set(false);
        });
    };
    view! {
        <section class="space-y-2 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Decision clarity"</h2>
            <p class="text-sm text-muted">"Allow one clarity pass on dense agent questions. This requires a "
                <a class="underline" href="/settings/routing">"task:decision routing rule"</a>
                ". Edit decision.rewrite in "<a class="underline" href="/settings/prompts">"Prompts"</a>
                ". The original wording stays in Details; options and actions do not change."</p>
            <crate::components::Switch on=move || shown.get().unwrap_or(false) on_change=change
                disabled=move || shown.get().is_none() || pending.get() label="Allow clarity rewrites" />
            {move || error.get().map(|err| view! { <p class="text-sm text-red-600">{err}</p> })}
            <DecisionBackfillSettings />
        </section>
    }
}

#[component]
fn DecisionBackfillSettings() -> impl IntoView {
    let realm = api::realm();
    let loaded = LocalResource::new(move || {
        realm.track();
        api::decision_backfill_settings()
    });
    let pending = RwSignal::new(false);
    let saved = RwSignal::new(false);
    let error = RwSignal::new(None::<String>);
    Effect::new(move || {
        realm.track();
        saved.set(false);
        error.set(None);
    });
    view! {
        <div class="space-y-2 border-t border-zinc-200 pt-3 dark:border-zinc-800">
            <h3 class="font-medium">"Backfill and stale requests"</h3>
            <p class="text-sm text-muted">"Once a task:decision model is routed, Decisions can retry skipped rewrites for cards that were already open at upgrade. Changing these settings does not start a retry. These settings apply to this realm."</p>
            {move || loaded.get().map(|result| match result {
                Err(message) => view! { <ErrorBox message /> }.into_any(),
                Ok(settings) => {
                    let enabled = NodeRef::<leptos::html::Input>::new();
                    let batch = NodeRef::<leptos::html::Input>::new();
                    let cap = NodeRef::<leptos::html::Input>::new();
                    let stale = NodeRef::<leptos::html::Input>::new();
                    let save = move |ev: leptos::ev::SubmitEvent| {
                        ev.prevent_default();
                        if pending.get_untracked() {
                            return;
                        }
                        let number = |field: NodeRef<leptos::html::Input>| field.get_untracked()?.value().parse::<u64>().ok();
                        let (Some(enabled), Some(batch_size), Some(model_call_cap), Some(stale_days)) =
                            (enabled.get_untracked().map(|input| input.checked()), number(batch), number(cap), number(stale)) else {
                            error.set(Some("Enter whole numbers for the backfill and stale-request limits.".into()));
                            return;
                        };
                        pending.set(true);
                        saved.set(false);
                        error.set(None);
                        let name = realm.get_untracked();
                        let request = api::set_decision_backfill_settings(api::DecisionBackfillSettings { enabled, batch_size, model_call_cap, stale_days });
                        spawn_local(async move {
                            let result = request.await;
                            if realm.try_get_untracked().as_ref() == Some(&name) {
                                match result {
                                    Ok(()) => { saved.try_set(true); }
                                    Err(message) => { error.try_set(Some(message)); }
                                }
                            }
                            pending.try_set(false);
                        });
                    };
                    view! {
                        <form on:submit=save on:input=move |_| { saved.set(false); error.set(None); }>
                            <fieldset class="space-y-2" disabled=move || pending.get()>
                                <label class="flex items-center gap-2 text-sm">
                                    <input type="checkbox" class=crate::components::CHECKBOX node_ref=enabled prop:checked=settings.enabled />
                                    "Allow upgrade backfill and on-demand retries"
                                </label>
                                <div class="grid gap-2 @lg/settings:grid-cols-3">
                                    <label class="space-y-0.5 text-sm">
                                        <span>"Cards per batch"</span>
                                        <input type="number" min="1" max="50" required node_ref=batch class=format!("{INPUT} py-1") prop:value=settings.batch_size.to_string() />
                                    </label>
                                    <label class="space-y-0.5 text-sm">
                                        <span>"Backfill model-call limit"</span>
                                        <input type="number" min="0" max="10000" required node_ref=cap class=format!("{INPUT} py-1") prop:value=settings.model_call_cap.to_string() />
                                    </label>
                                    <label class="space-y-0.5 text-sm">
                                        <span>"Days without activity before suggesting stale closure"</span>
                                        <input type="number" min="1" max="3650" required node_ref=stale class=format!("{INPUT} py-1") prop:value=settings.stale_days.to_string() />
                                    </label>
                                </div>
                                <button type="submit" class=BUTTON>"Save backfill and stale settings"</button>
                            </fieldset>
                        </form>
                    }.into_any()
                }
            })}
            <Show when=move || saved.get()><p class="text-sm text-muted" role="status">"Settings saved."</p></Show>
            {move || error.get().map(|message| view! { <ErrorBox message /> })}
        </div>
    }
}

/// Suggested next messages and session names (docs/suggestions.md), and
/// what new sessions start with (the catch-up card, finished turns folded),
/// per realm.
#[component]
fn SuggestionsSetting() -> impl IntoView {
    let shown = RwSignal::new(c6_api::SuggestionSettings::default());
    let loaded = LocalResource::new(move || {
        api::realm().track();
        api::suggestion_settings()
    });
    Effect::new(move || {
        if let Some(Ok(s)) = loaded.get() {
            shown.set(s);
        }
    });
    let error = RwSignal::new(None::<String>);
    let set = move |change: fn(&mut c6_api::SuggestionSettings, bool), on: bool| {
        shown.update(|s| change(s, on));
        let s = shown.get_untracked();
        spawn_local(async move {
            error.set(api::set_suggestion_settings(s).await.err());
        });
    };
    view! {
        <section class="space-y-2 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Suggested next messages"</h2>
            <p class="text-sm text-muted">"When a turn finishes, the message box offers what you'd likely type next; Tab takes it. A small model call per finished turn, only while you're looking at the session: a routing rule with the label task:suggest picks the model (else the session's own), and the prompt is session.suggest. Names: once a session's first turn finishes, one call gives it a short name in place of its first line; a name you give it stays (task:name, else task:suggest; session.name)."</p>
            <crate::components::Switch on=move || shown.with(|s| s.enabled) label="Suggest next messages"
                on_change=move |on| set(|s, on| s.enabled = on, on) />
            <crate::components::Switch on=move || shown.with(|s| s.names) label="Name sessions"
                hint="a short name after the first turn" on_change=move |on| set(|s, on| s.names = on, on) />
            <h3 class="pt-2 text-sm font-medium">"New sessions start with"</h3>
            <p class="text-sm text-muted">"Each session has its own switches in its "{crate::icons::ellipsis()}" menu; these are what a new one starts with. Catch-up: when you come back to a session that did 5 steps or more (or waits on you), a card says what happened since you looked, counted, and in a paragraph from a small model (a routing rule with the label task:catchup picks it, else task:suggest's, else the session's own; the prompt is session.catchup). Fold finished turns: the transcript shows each finished turn as one row (who started it, what it did, its steps), opened in place by a click; what it did is written when you open its hour in the glance's timeline (task:timeline, else task:suggest; session.timeline)."</p>
            <crate::components::Switch on=move || shown.with(|s| s.catchup) label="Catch-up"
                hint="a card when you come back" on_change=move |on| set(|s, on| s.catchup = on, on) />
            {crate::timeline::SHOWN.then(|| view! {
                <crate::components::Switch on=move || shown.with(|s| s.fold) label="Fold finished turns"
                    hint="one row per finished turn" on_change=move |on| set(|s, on| s.fold = on, on) />
            })}
            {move || error.get().map(|e| view! { <p class="text-sm text-red-600">{e}</p> })}
        </section>
    }
}

/// How documents behave (docs/docs.md §9): which documents sessions may
/// write without asking.
#[component]
fn DocsSetting() -> impl IntoView {
    let write_name = radio_name("docs-write");
    let shown = RwSignal::new(None::<c6_api::docs::DocsSettings>);
    let loaded = crate::resources::local(move || {
        api::realm().track();
        api::get_setting("docs")
    });
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            shown.set(serde_json::from_value(v).ok());
        }
    });
    let error = RwSignal::new(None::<String>);
    let set = move |write: &'static str| {
        let s = c6_api::docs::DocsSettings { write: write.into() };
        shown.set(Some(s.clone()));
        spawn_local(async move {
            error.set(api::put_setting("docs", serde_json::to_value(&s).unwrap_or_default()).await.err());
        });
    };
    let choice = move |value: &'static str, text: &'static str| {
        view! {
            <label class="flex items-start gap-2 text-sm">
                <input type="radio" name=write_name.clone() class="mt-1" prop:checked=move || shown.get().is_some_and(|s| s.write == value)
                    on:change=move |_| set(value) />
                <span>{text}</span>
            </label>
        }
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Docs"</h2>
            <p class="text-sm text-muted">"Docs and decks you and agents write together (the Docs page). Sessions have a doc tool; how they write is the prompt docs.style (Settings → Prompts). Every session reads any document of the realm."</p>
            <p class="text-sm font-medium">"Which documents a session edits without asking"</p>
            {choice("work", "The ones it made and its work's. Any other, once you allow it (a decision per document). The default.")}
            {choice("realm", "Any document in this realm.")}
            {choice("own", "Only the ones it made; never others.")}
            {move || error.get().map(|e| view! { <p class="text-sm text-red-600">{e}</p> })}
            <DocsGoogle />
        </section>
    }
}

/// The Google accounts documents export to (Google Docs and Slides), with
/// the drive.file scope only.
#[component]
fn DocsGoogle() -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let accounts = LocalResource::new(move || {
        api::realm().track();
        tick.track();
        api::docs_google_accounts()
    });
    let error = RwSignal::new(None::<String>);
    let connect = move |_| {
        spawn_local(async move {
            match api::docs_google_connect(window().location().pathname().unwrap_or_default(), true).await {
                Ok(u) => {
                    let _ = window().location().set_href(&u);
                }
                Err(e) => error.set(Some(e)),
            }
        });
    };
    let remove = move |id: String| {
        spawn_local(async move {
            error.set(api::docs_google_remove(id).await.err());
            tick.update(|t| *t += 1);
        });
    };
    view! {
        <p class="text-sm font-medium">"Google Docs and Slides"</p>
        <p class="text-sm text-muted">"Exports to Google go to an account here. It is asked only for drive.file: carbon6 reaches the files it makes, nothing else in your Drive. It uses your Google OAuth client (Settings → Mail & calendar), with the Google Drive API enabled for it."</p>
        {move || accounts.get().and_then(Result::ok).map(|list| view! {
            <ul class="space-y-1 text-sm">
                {list.into_iter().map(|a| {
                    let id = a.id.clone();
                    view! {
                        <li class="flex items-center gap-2">
                            <span class="min-w-0 flex-1 truncate">{a.account.clone()}</span>
                            <button class=BUTTON_QUIET on:click=move |_| remove(id.clone())>"Disconnect"</button>
                        </li>
                    }
                }).collect_view()}
            </ul>
        })}
        <button class=BUTTON_QUIET on:click=connect>"Connect a Google account"</button>
        {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
    }
}

/// How work behaves (docs/work.md): the agent's guesses and notes, when
/// work has gone quiet, and nudges.
#[component]
fn WorkSetting() -> impl IntoView {
    let shown = RwSignal::new(None::<c6_api::work::WorkSettings>);
    let loaded = crate::resources::local(move || {
        api::realm().track();
        api::get_setting("work")
    });
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            shown.set(serde_json::from_value(v).ok());
        }
    });
    let error = RwSignal::new(None::<String>);
    let save = move |change: &dyn Fn(&mut c6_api::work::WorkSettings)| {
        let Some(mut s) = shown.get_untracked() else { return };
        change(&mut s);
        shown.set(Some(s.clone()));
        spawn_local(async move {
            error.set(api::put_setting("work", serde_json::to_value(&s).unwrap_or_default()).await.err());
        });
    };
    let number = |v: String| v.trim().parse::<u32>().ok().filter(|n| *n > 0);
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Work"</h2>
            <p class="text-sm text-muted">"What you mean to finish, with the sessions, requests and links that belong to it (the Work panel). A small model call when you start a session (which work it serves) and when something attached moves (where it stands, and whether it looks done): a routing rule with the label task:work picks the model, else the session's own. The prompts are work.attach, work.summary, work.pickup and work.propose."</p>
            {move || shown.get().map(|s| view! {
                <crate::components::Switch on=move || shown.with(|s| s.as_ref().is_some_and(|s| s.guess))
                    label="An agent picks the work each new session serves (you can change it in the session's header)"
                    on_change=move |on| save(&|s| s.guess = on) />
                <crate::components::Switch on=move || shown.with(|s| s.as_ref().is_some_and(|s| s.notes))
                    label="An agent keeps each piece of work's \"where was I\" note and says when it looks done"
                    on_change=move |on| save(&|s| s.notes = on) />
                <crate::components::Switch on=move || shown.with(|s| s.as_ref().is_some_and(|s| s.project_context))
                    label="A session started in work that is in a project is told the project's purpose, phase, where it stands and its documents (the prompt project.context)"
                    on_change=move |on| save(&|s| s.project_context = on) />
                <label class="flex items-center gap-2 text-sm">
                    "Gone quiet after"
                    <input type="number" min="1" max="90" class=format!("{INPUT} w-20!") prop:value=s.quiet_days.to_string()
                        on:change=move |ev| if let Some(n) = number(event_target_value(&ev)) { save(&|s| s.quiet_days = n) } />
                    "days without movement"
                </label>
                <crate::components::Switch on=move || shown.with(|s| s.as_ref().is_some_and(|s| s.nudge))
                    label="Notify me when work goes quiet or needs me"
                    on_change=move |on| save(&|s| s.nudge = on) />
                <label class="flex items-center gap-2 text-sm">
                    "Notify after work has needed me for"
                    <input type="number" min="1" max="720" class=format!("{INPUT} w-20!") prop:value=s.needs_hours.to_string()
                        on:change=move |ev| if let Some(n) = number(event_target_value(&ev)) { save(&|s| s.needs_hours = n) } />
                    "hours"
                </label>
            })}
            {move || error.get().map(|e| view! { <p class="text-sm text-red-600">{e}</p> })}
        </section>
    }
}

/// Updating carbon6 from GitHub releases (docs/updates.md): when, what's
/// out, and how far each machine is.
#[component]
fn UpdatesSetting() -> impl IntoView {
    let live = crate::api::live();
    let shown = RwSignal::new(None::<c6_api::Updates>);
    let error = RwSignal::new(None::<String>);
    // Reloads as machines come and go (and as an update moves along).
    let loaded = LocalResource::new(move || {
        live.workers.track();
        api::updates()
    });
    Effect::new(move || match loaded.get() {
        Some(Ok(v)) => shown.set(Some(v)),
        Some(Err(e)) => error.set(Some(e)),
        None => {}
    });
    // The form: the saved settings, until you change one. The status above
    // reloads every few seconds (workers' heartbeats); that must not undo
    // what you picked before you press Save.
    let s = RwSignal::new(c6_api::UpdateSettings::default());
    let saved = RwSignal::new(None::<c6_api::UpdateSettings>);
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            let untouched = saved.with_untracked(|b| b.as_ref().is_none_or(|b| *b == s.get_untracked()));
            if untouched {
                s.set(v.settings.clone());
            }
            saved.set(Some(v.settings));
        }
    });
    let unsaved = move || saved.with(|b| b.as_ref().is_some_and(|b| *b != s.get()));
    let busy = RwSignal::new(false);
    let act = move |f: std::pin::Pin<Box<dyn std::future::Future<Output = Result<c6_api::Updates, String>>>>| {
        busy.set(true);
        spawn_local(async move {
            match f.await {
                Ok(v) => {
                    shown.set(Some(v));
                    error.set(None);
                }
                Err(e) => error.set(Some(e)),
            }
            busy.set(false);
        });
    };
    let save = move |_| {
        let v = s.get_untracked();
        spawn_local(async move {
            match api::set_update_settings(v).await {
                Ok(()) => {
                    error.set(None);
                    loaded.refetch();
                }
                Err(e) => error.set(Some(e)),
            }
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div class="flex items-start justify-between gap-3">
                <div>
                    <h2 class="font-medium">"Updates"</h2>
                    <p class="text-sm text-muted">"carbon6 looks for releases on GitHub every 15 minutes and installs only what carbon6's release key signed. The head updates first; then each worker, once its sessions are idle. A version that doesn't start is rolled back."</p>
                </div>
                <button class=format!("{BUTTON_QUIET} shrink-0 whitespace-nowrap") disabled=move || busy.get() on:click=move |_| act(Box::pin(api::check_updates()))>"Look now"</button>
            </div>
            {move || error.get().map(|e| view! { <p class="text-sm text-red-600">{e}</p> })}
            {move || shown.get().map(|u| {
                let checked = match (u.checked_at, u.check_error.is_empty()) {
                    (_, false) => format!("The last look failed: {}", u.check_error),
                    (Some(t), true) => format!("Looked {}.", crate::util::ago(crate::util::now_ms() - t)),
                    (None, true) => String::new(),
                };
                view! {
                    <p class="text-sm">"This is carbon6 " <span class="font-medium">{u.version.clone()}</span>". " <span class="text-muted">{checked}</span></p>
                    {u.releases.into_iter().filter(|r| r.state != "done" || r.version == u.version).take(3).map(|r| {
                        let (v1, v2) = (r.version.clone(), r.version.clone());
                        let open = matches!(r.state.as_str(), "available" | "failed");
                        view! {
                            <details class="rounded-md border border-zinc-200 px-3 py-2 dark:border-zinc-800" open=open>
                                <summary class="cursor-pointer select-none text-sm">
                                    <span class="font-medium">{format!("carbon6 {}", r.version)}</span>
                                    <span class="ml-2 text-muted">{r.state.replace('_', " ")}</span>
                                    {(!r.detail.is_empty() && r.detail != "auto").then(|| view! { <span class="ml-2 text-xs text-muted">{r.detail.clone()}</span> })}
                                </summary>
                                {r.manual.clone().map(|m| view! { <p class="mt-2 text-sm"><span class="font-medium">"Before updating: "</span>{m}</p> })}
                                <pre class="mt-2 overflow-auto whitespace-pre-wrap font-sans text-xs text-zinc-600 dark:text-zinc-400">{r.notes.clone()}</pre>
                                {open.then(|| view! {
                                    <div class="mt-2 flex gap-2">
                                        <button class=BUTTON disabled=move || busy.get() on:click=move |_| act(Box::pin(api::update_release(v1.clone(), "apply")))>"Update now"</button>
                                        <button class=BUTTON_QUIET disabled=move || busy.get() on:click=move |_| act(Box::pin(api::update_release(v2.clone(), "skip")))>"Skip this version"</button>
                                    </div>
                                })}
                            </details>
                        }
                    }).collect_view()}
                    <table class="w-full text-left text-sm">
                        <thead class="text-xs text-muted"><tr><th class="py-1">"Machine"</th><th>"Runs"</th><th>"Installed with"</th><th>"Update"</th></tr></thead>
                        <tbody>
                            {u.machines.into_iter().map(|m| view! {
                                <tr class="border-t border-zinc-100 dark:border-zinc-800">
                                    <td class="py-1">{m.name.clone()}</td>
                                    <td class="font-mono text-xs">{m.running.clone()}</td>
                                    <td class="text-xs text-muted">{if m.method.is_empty() { "—".to_owned() } else { m.method.clone() }}</td>
                                    <td class="text-xs">{if m.state.is_empty() { String::new() } else { format!("{} {}", m.version, m.state.replace('_', " ")) }}
                                        {(!m.detail.is_empty() || m.waiting_since.is_some()).then(|| {
                                            let now = crate::util::now_ms();
                                            let duration = |ms| crate::util::ago(ms).trim_end_matches(" ago").to_owned();
                                            let detail = match (m.waiting_since, m.deadline_ms) {
                                                (Some(since), Some(deadline)) => {
                                                    let on = m.detail.strip_prefix("waiting ").unwrap_or(&m.detail);
                                                    let end = if deadline <= now { "updates anyway now".to_owned() }
                                                        else { format!("updates anyway in {}", duration(deadline - now)) };
                                                    format!("waiting {} {on} · {end}", duration(now - since))
                                                }
                                                _ => m.detail.clone(),
                                            };
                                            view! { <span class="ml-1 text-muted">{format!("({detail})")}</span> }
                                        })}
                                        {(m.state == "waiting" && m.machine != "head").then(|| {
                                            let id = m.machine.clone();
                                            view! {
                                                <button class="ml-2 text-xs text-amber-700 hover:underline dark:text-amber-400" disabled=move || busy.get()
                                                    title="Restart it now with the update, cutting short the work it waits on"
                                                    on:click=move |_| act(Box::pin(api::update_machine_now(id.clone())))>"Update now"</button>
                                            }
                                        })}</td>
                                </tr>
                            }).collect_view()}
                        </tbody>
                    </table>
                }
            })}
            <div class="grid gap-3 text-sm @lg/settings:grid-cols-2">
                <label class="space-y-1">
                    <span class="block text-xs text-muted">"Channel"</span>
                    <select class=SELECT prop:value=move || s.get().channel on:change=move |ev| { let c = event_target_value(&ev); s.update(|v| v.channel = c); }>
                        <option value="stable">"Stable: releases"</option>
                        <option value="edge">"Edge: every green commit on main"</option>
                    </select>
                </label>
                <label class="space-y-1">
                    <span class="block text-xs text-muted">"When a release is out"</span>
                    <select class=SELECT prop:value=move || s.get().mode on:change=move |ev| { let m = event_target_value(&ev); s.update(|v| v.mode = m); }>
                        <option value="approve">"Ask me (a decision)"</option>
                        <option value="auto">"Update on its own"</option>
                        <option value="notify">"Just show it here"</option>
                        <option value="off">"Don't look"</option>
                    </select>
                </label>
                {move || (s.get().mode == "auto").then(|| view! {
                    <label class="space-y-1">
                        <span class="block text-xs text-muted">"On its own for (bigger ones ask)"</span>
                        <select class=SELECT prop:value=move || s.get().auto_for on:change=move |ev| { let m = event_target_value(&ev); s.update(|v| v.auto_for = m); }>
                            <option value="patch">"Patch releases (0.3.3 → 0.3.4)"</option>
                            <option value="minor">"Minor releases too (0.3 → 0.4)"</option>
                        </select>
                    </label>
                    <label class="space-y-1">
                        <span class="block text-xs text-muted">"Only between (the head's time; empty: any time)"</span>
                        <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="02:00-05:00" prop:value=move || s.get().window
                            on:change=move |ev| { let w = event_target_value(&ev); s.update(|v| v.window = w); } />
                    </label>
                })}
                <label class="space-y-1">
                    <span class="block text-xs text-muted">"A busy worker waits at most (hours)"</span>
                    <input type="number" min="0" class=format!("{INPUT} w-24 py-1") prop:value=move || s.get().drain_hours.to_string()
                        on:change=move |ev| { let h = event_target_value(&ev).parse().unwrap_or(24); s.update(|v| v.drain_hours = h); } />
                </label>
                <label class="flex items-center gap-2">
                    <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || s.get().parallel on:change=move |ev| { let on = event_target_checked(&ev); s.update(|v| v.parallel = on); } />
                    "Update workers all at once (else one after another)"
                </label>
            </div>
            <div class="flex items-center justify-end gap-3">
                {move || unsaved().then(|| view! { <span class="text-xs text-amber-700 dark:text-amber-400">"Not saved yet"</span> })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
        </section>
    }
}

#[component]
fn Upgrades() -> impl IntoView {
    let list = LocalResource::new(crate::api::upgrades);
    let keep = LocalResource::new(crate::api::upgrade_backups);
    let error = RwSignal::new(None::<String>);
    let save = move |n: u32| {
        leptos::task::spawn_local(async move {
            match crate::api::put_upgrade_backups(c6_api::UpgradeBackups { keep: n }).await {
                Ok(()) => error.set(None),
                Err(e) => error.set(Some(e)),
            }
            keep.refetch();
        })
    };
    let keep_changed = move |v: String| match v.trim().parse::<u32>() {
        Ok(n) if n >= 1 => save(n),
        _ => error.set(Some("keep at least 1".into())),
    };
    view! {
        <section class="space-y-2 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Upgrades"</h2>
            <p class="text-sm text-muted">"Each new version of carbon6 upgrades its databases when it starts (or with c6h upgrade). The database is copied to backups/ next to it first; a failed upgrade puts the copy back, so nothing changes. To go back to an earlier version, stop carbon6 and put the backup in place of the database. To see what an upgrade would do first: c6h upgrade --check."</p>
            {move || keep.get().and_then(Result::ok).map(|k| view! {
                <label class="flex items-center gap-2 text-sm">
                    "Keep the newest"
                    <input type="number" min="1" max="100" class=format!("{INPUT} w-20!") prop:value=k.keep.to_string()
                        on:change=move |ev| keep_changed(event_target_value(&ev)) />
                    "copies of each database; older ones are removed"
                </label>
            })}
            {move || error.get().map(|e| view! { <p class="text-sm text-red-600">{e}</p> })}
            {move || list.get().map(|r| match r {
                Err(e) => view! { <p class="text-sm text-red-600">{e}</p> }.into_any(),
                Ok(v) if v.is_empty() => view! { <p class="text-sm text-muted">"No upgrades yet."</p> }.into_any(),
                Ok(v) => v.into_iter().map(|u| {
                    let what = match u.from_version {
                        None => format!("created at version {}", u.to_version),
                        Some(f) => format!("version {f} → {}", u.to_version),
                    };
                    view! {
                        <details class="rounded-md border border-zinc-200 px-3 py-2 dark:border-zinc-800">
                            <summary class="cursor-pointer select-none text-sm">
                                <span class="font-medium">{format!("{} · {}", u.service, u.database)}</span>
                                <span class="ml-2 text-muted">{what}</span>
                                <span class="ml-2 text-xs text-muted">{crate::util::ago(crate::util::now_ms() - u.at)}</span>
                            </summary>
                            <pre class="mt-2 overflow-auto whitespace-pre-wrap font-mono text-[11px]">{u.report}</pre>
                        </details>
                    }
                }).collect_view().into_any(),
            })}
        </section>
    }
}

/// LLM connections: the list, adding one, signing in with ChatGPT.
#[component]
fn Connections(signed_in: bool) -> AnyView {
    let connections = crate::resources::connections();
    let all = Signal::derive(move || connections.get().and_then(Result::ok).unwrap_or_default());
    let error = RwSignal::new(None::<String>);
    view! {
            <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
                <div>
                    <h2 class="font-medium">"LLM connections"</h2>
                    <p class="text-sm text-muted">
                        "Model providers for sessions. Keys and sign-ins are encrypted on the head; workers fetch short-lived credentials when they call the model and keep them only in memory."
                    </p>
                </div>
                {connection_error(error)}
                <div class="divide-y divide-zinc-200 rounded-lg border border-zinc-200 dark:divide-zinc-800 dark:border-zinc-800">
                    <Suspense fallback=|| ()>
                        {move || connections.get().map(|r| match r {
                            Ok(cs) if cs.is_empty() => view! { <p class="px-4 py-6 text-center text-sm text-muted">"No connections yet."</p> }.into_any(),
                            Ok(cs) => cs.into_iter().map(|c| view! { <ConnectionRow c all on_change=move || connections.refetch() error /> }).collect_view().into_any(),
                            Err(e) => view! { <div class="p-3"><ErrorBox message=e /></div> }.into_any(),
                        })}
                    </Suspense>
                    <crate::quota::UnmatchedCodexLimits list_rows=true />
                </div>
            </section>
            {signed_in.then(|| view! {
                <div class="rounded-md border border-emerald-300 bg-emerald-50 px-3 py-2 text-sm text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950 dark:text-emerald-200">
                    "Signed in with ChatGPT."
                </div>
            })}
            <AddConnection all on_added=move || connections.refetch() />
            <ChatGptSignIn on_added=Callback::new(move |_| connections.refetch()) />
    }.into_any()
}

fn kind_label(kind: &str) -> &'static str {
    match kind {
        "anthropic" => "Anthropic",
        "openai" => "OpenAI",
        "chatgpt" => "ChatGPT plan",
        "claude_code" => "Claude Code",
        "pool" => "Pool",
        "alias" => "Alias",
        _ => "OpenAI-compatible",
    }
}

// Keep the concrete button and event types shared across Connection settings.
#[inline(never)]
fn connection_button(
    class: String,
    title: Option<&'static str>,
    label: Signal<&'static str>,
    visible: Signal<bool>,
    disabled: Signal<bool>,
    action: Callback<()>,
) -> AnyView {
    view! {
        <button type="button" class=class title=title hidden=move || !visible.get() disabled=move || disabled.get()
            on:click=move |_| action.run(())>{move || label.get()}</button>
    }
    .into_any()
}

fn connection_action(class: String, label: &'static str, title: Option<&'static str>, action: Callback<()>) -> AnyView {
    connection_button(class, title, Signal::stored(label), Signal::stored(true), Signal::stored(false), action)
}

#[derive(Default)]
struct ConnectionInput {
    kind: Option<&'static str>,
    title: Option<&'static str>,
    range: Option<(&'static str, &'static str)>,
    autocomplete: Option<&'static str>,
}

#[inline(never)]
fn connection_input(value: RwSignal<String>, placeholder: Signal<&'static str>, class: String, input: ConnectionInput) -> AnyView {
    view! {
        <input class=class placeholder=placeholder type=input.kind title=input.title autocomplete=input.autocomplete
            min=input.range.map(|(min, _)| min) max=input.range.map(|(_, max)| max) step=input.range.map(|_| "1")
            prop:value=move || value.get() on:input=move |ev| value.set(event_target_value(&ev)) />
    }
    .into_any()
}

#[inline(never)]
fn connection_field(
    label: &'static str,
    value: RwSignal<String>,
    placeholder: Signal<&'static str>,
    input: ConnectionInput,
    wide: bool,
) -> AnyView {
    view! {
        <label class=if wide { "block min-w-40 flex-1 text-xs text-muted" } else { "block text-xs text-muted" }>
            {label}{connection_input(value, placeholder, format!("mt-1 {INPUT}"), input)}
        </label>
    }
    .into_any()
}

#[inline(never)]
fn claude_code_token_field(value: RwSignal<String>, placeholder: &'static str) -> AnyView {
    connection_field(
        "Claude Code OAuth token",
        value,
        Signal::stored(placeholder),
        ConnectionInput { kind: Some("password"), autocomplete: Some("off"), ..Default::default() },
        false,
    )
}

#[inline(never)]
fn claude_code_auth_status(id: String, error: RwSignal<Option<String>>) -> AnyView {
    let needs_login = RwSignal::new(false);
    let status = api::claude_connection_needs_login(&id);
    spawn_local(async move {
        if let Ok(paused) = status.await {
            needs_login.set(paused);
        }
    });
    let pending = RwSignal::new(false);
    let retry = connection_button(
        BUTTON_QUIET.into(),
        Some("After fixing sign-in, let the next call try again"),
        Signal::stored("Retry authentication"),
        needs_login.into(),
        pending.into(),
        Callback::new(move |_| {
            let id = id.clone();
            pending.set(true);
            spawn_local(async move {
                match api::retry_claude_connection_auth(&id).await {
                    Ok(()) => {
                        needs_login.set(false);
                        error.set(None);
                    }
                    Err(e) => error.set(Some(e)),
                }
                pending.set(false);
            });
        }),
    );
    view! {
        <div class="flex items-center gap-2 text-xs" hidden=move || !needs_login.get()>
            <span class="text-red-600 dark:text-red-400">"Needs login"</span>
            {retry}
        </div>
    }
    .into_any()
}

#[inline(never)]
fn connection_error(error: RwSignal<Option<String>>) -> AnyView {
    (move || error.get().map(|e| view! { <ErrorBox message=e /> })).into_any()
}

#[inline(never)]
fn connection_test_result(result: Result<Vec<String>, String>, adding: bool) -> AnyView {
    let (ok, text, model_hint) = match result {
        Ok(models) if adding => {
            let n = models.len();
            (true, format!("Connected · {n} model{} available", if n == 1 { "" } else { "s" }), n != 0)
        }
        Ok(models) => (true, format!("Connected · {} models", models.len()), false),
        Err(error) => (false, error, false),
    };
    let color = match (adding, ok) {
        (true, true) => "text-sm text-emerald-700 dark:text-emerald-400",
        (false, true) => "text-xs text-emerald-700 dark:text-emerald-400",
        (true, false) => "text-sm text-red-600",
        (false, false) => "text-xs text-red-600",
    };
    let icon = if ok { crate::icons::check() } else { crate::icons::icon(crate::icons::Icon::CircleX, crate::icons::Size::S14) };
    view! {
        <div class=color>
            {icon}" "{text}
            {model_hint.then_some(view! { <span class="text-muted">" (listed in the model field)"</span> })}
        </div>
    }
    .into_any()
}

/// Creation offers real API connections; a switch is limited to the original provider kind.
fn alias_choices<'a>(all: &'a [Connection], kind: Option<&'a str>, current: Option<&'a str>) -> impl Iterator<Item = &'a Connection> {
    all.iter().filter(move |c| {
        matches!(c.kind.as_str(), "anthropic" | "openai" | "openai_compat" | "chatgpt")
            && kind.is_none_or(|kind| c.kind == kind)
            && current != Some(c.id.as_str())
    })
}

type ConnectionChoices = Vec<(String, String)>;

#[inline(never)]
fn connection_options(choices: ConnectionChoices, selected: &str) -> AnyView {
    choices.into_iter().map(|(id, label)| view! { <option selected=id == selected value=id>{label}</option> }).collect_view().into_any()
}

fn alias_options(all: &[Connection], kind: Option<&str>, current: Option<&str>) -> ConnectionChoices {
    alias_choices(all, kind, current).map(|c| (c.id.clone(), format!("{} · {}", c.name, kind_label(&c.kind)))).collect()
}

fn valid_alias_target(choices: &[(String, String)], selected: &str) -> bool {
    !selected.is_empty() && choices.iter().any(|(id, _)| id == selected)
}

fn alias_switch_request(choices: &[(String, String)], target: String, pending: bool) -> Option<c6_api::SwitchConnectionAlias> {
    (!pending && valid_alias_target(choices, &target)).then_some(c6_api::SwitchConnectionAlias { target_id: target })
}

fn alias_create_request(name: String, target: String, choices: &[(String, String)]) -> Result<CreateConnection, String> {
    if name.trim().is_empty() {
        return Err("Enter a name for the alias.".into());
    }
    if !valid_alias_target(choices, &target) {
        return Err("Choose an eligible target connection.".into());
    }
    Ok(CreateConnection { kind: Some("alias".into()), name, alias_target_id: Some(target), ..Default::default() })
}

#[derive(Clone, Copy)]
struct AliasPicker {
    choices: Memo<ConnectionChoices>,
    value: RwSignal<String>,
    pending: RwSignal<bool>,
}

impl AliasPicker {
    fn new(choices: Memo<ConnectionChoices>) -> Self {
        Self { choices, value: RwSignal::new(String::new()), pending: RwSignal::new(false) }
    }

    fn disabled(self) -> bool {
        self.pending.get() || self.choices.with(|cs| self.value.with(|v| !valid_alias_target(cs, v)))
    }
}

#[inline(never)]
fn alias_target_view(picker: AliasPicker, label: &'static str) -> AnyView {
    let AliasPicker { choices, value, pending } = picker;
    view! {
        <label class="block min-w-0 flex-1 text-xs text-muted">
            {label}
            <select class=format!("mt-1 {INPUT}") disabled=move || pending.get() || choices.with(Vec::is_empty)
                prop:value=move || value.get()
                on:change=move |ev| value.set(event_target_value(&ev))>
                <option value="" selected=move || !choices.with(|cs| value.with(|v| valid_alias_target(cs, v)))>
                    {move || if choices.with(Vec::is_empty) { "No eligible connections" } else { "Choose a connection" }}
                </option>
                {move || value.with_untracked(|v| connection_options(choices.get(), v))}
            </select>
        </label>
    }
    .into_any()
}

#[inline(never)]
fn alias_switch_view(
    id: String,
    provider_kind: Option<String>,
    current_target: Option<String>,
    switched_at: Option<i64>,
    all: Signal<Vec<Connection>>,
    on_change: Callback<()>,
) -> AnyView {
    let current = RwSignal::new((current_target, switched_at));
    let provider = provider_kind.as_deref().map(kind_label);
    let picker = AliasPicker::new(Memo::new(move |_| {
        all.with(|cs| {
            current
                .with(|(target, _)| provider_kind.as_deref().map_or_else(Vec::new, |kind| alias_options(cs, Some(kind), target.as_deref())))
        })
    }));
    let AliasPicker { choices, value: selected, pending } = picker;
    let error = RwSignal::new(None);
    let switch = move |_| {
        let Some(req) = choices.with_untracked(|cs| alias_switch_request(cs, selected.get_untracked(), pending.get_untracked())) else {
            return;
        };
        pending.set(true);
        error.set(None);
        let id = id.clone();
        spawn_local(async move {
            match api::switch_connection_alias(id, req).await {
                Ok(c) => {
                    current.try_set((c.alias_target_id, c.alias_switched_at));
                    selected.try_set(String::new());
                    on_change.run(());
                }
                Err(e) => {
                    error.try_set(Some(e));
                }
            }
            pending.try_set(false);
        });
    };
    view! {
        <div class="space-y-2 px-4 pb-3">
            <p class="break-words text-xs text-muted">
                {move || current.with(|(target, at)| {
                    let target_name = target.as_ref().map_or_else(|| "Unavailable".to_owned(), |id| {
                        all.with(|cs| cs.iter().find(|c| c.id == *id).map(|c| c.name.clone())).unwrap_or_else(|| id.clone())
                    });
                    let provider = provider.map(|p| format!(" ({p})")).unwrap_or_default();
                    let since = at.map(|ms| format!(" · Since {}", crate::when::full(ms))).unwrap_or_default();
                    format!("Current target: {target_name}{provider}{since}")
                })}
            </p>
            <div class="flex items-end gap-2">
                {alias_target_view(picker, "Switch to")}
                {connection_button(BUTTON.into(), None, Signal::derive(move || if pending.get() { "Switching…" } else { "Switch" }),
                    Signal::stored(true), Signal::derive(move || picker.disabled()), Callback::new(switch))}
            </div>
            {connection_error(error)}
        </div>
    }
    .into_any()
}

/// A pool's members (docs/pools.md): each connection and its calls at once.
#[component]
fn PoolMembers(members: RwSignal<Vec<PoolMember>>, all: Signal<Vec<Connection>>) -> impl IntoView {
    let choices = move || {
        all.with(|cs| {
            cs.iter()
                .filter(|c| !matches!(c.kind.as_str(), "alias" | "pool" | "claude_code"))
                .map(|c| (c.id.clone(), c.name.clone()))
                .collect::<ConnectionChoices>()
        })
    };
    view! {
        <div class="space-y-2">
            {move || members.get().into_iter().enumerate().map(|(i, m)| view! {
                <div class="flex items-center gap-2">
                    <select class=INPUT prop:value=m.connection_id.clone()
                        on:change=move |ev| members.update(|ms| ms[i].connection_id = event_target_value(&ev))>
                        <option value="">"Choose a connection"</option>
                        {connection_options(choices(), &m.connection_id)}
                    </select>
                    <label class="flex shrink-0 items-center gap-1 text-xs text-muted">
                        "Calls at once"
                        <input type="number" min="1" max="64" class="w-16 rounded-md border border-zinc-300 bg-white px-2 py-1.5 text-sm dark:border-zinc-700 dark:bg-zinc-900"
                            prop:value=m.slots.to_string()
                            on:change=move |ev| members.update(|ms| ms[i].slots = event_target_value(&ev).parse().unwrap_or(1)) />
                    </label>
                    {connection_action(format!("{BUTTON_QUIET} text-muted hover:text-red-600"), "Remove", None, Callback::new(move |_| members.update(|ms| { ms.remove(i); })))}
                </div>
            }).collect_view()}
            {connection_action(format!("{BUTTON_QUIET} text-muted"), "Add a member", None,
                Callback::new(move |_| members.update(|ms| ms.push(PoolMember { connection_id: String::new(), slots: 1 }))))}
            <p class="text-xs text-muted">
                "Each call goes to the least busy member with a free slot, else waits its turn; a member that fails rests and the call goes to another. Pools are for head-side model calls (the memex, the assistant, suggestions, work and projects), not sessions or subagents. Set Settings → Memex → calls at once to about the total of the members' calls at once."
            </p>
        </div>
    }
}

#[component]
fn ContextWindow(value: RwSignal<String>) -> AnyView {
    connection_field(
        "Context window",
        value,
        Signal::stored("empty: automatic"),
        ConnectionInput { kind: Some("number"), range: Some(("1024", "100000000")), ..Default::default() },
        false,
    )
}

/// Observations only: changing this display cannot change provider cache TTLs.
#[component]
fn CacheLifetimes(id: String) -> AnyView {
    let lifetimes = LocalResource::new(move || api::cache_lifetimes(&id));
    view! {
        <Suspense fallback=|| ()>
            {move || lifetimes.get().map(|result| match result {
                Ok(rows) => rows.into_iter().map(|row| {
                    let e = row.estimate;
                    let lifetime = e.lifetime_seconds.map(|s| format!("{}m {}s", s / 60, s % 60)).unwrap_or_else(|| "unknown".into());
                    let source = if e.learned { "learned" } else if e.lifetime_seconds.is_some() { "provider default" } else { "no provider default" };
                    let observed = if e.cache_observed { "cache observed" } else { "cache not yet observed" };
                    let price = e.read_to_rewrite_ratio.map(|r| format!(" · read/rewrite price {:.2}", r)).unwrap_or_default();
                    let model = if row.model.is_empty() { "default".into() } else { row.model };
                    view! { <div class="mt-1 text-xs text-muted">{format!("Cache · {model}: {lifetime} ({source}; {observed}){price}")}</div> }
                }).collect_view().into_any(),
                Err(error) => view! { <div class="mt-1 text-xs text-muted">{format!("Cache estimates unavailable: {error}")}</div> }.into_any(),
            })}
        </Suspense>
    }.into_any()
}

/// What sessions on a connection do by default to spend fewer tokens.
#[component]
fn SessionDefaults(subagent_model: RwSignal<String>, compact_at: RwSignal<String>) -> AnyView {
    view! {
        <div class="grid gap-2 @lg/settings:grid-cols-2">
            {connection_field("Subagent model", subagent_model, Signal::stored("empty: the session's own"), ConnectionInput {
                title: Some("Subagents of sessions on this connection run on this model unless a routing rule or the session names another. A smaller model costs far less for searching and reading."), ..Default::default()
            }, false)}
            {connection_field("Compact at (% of context window)", compact_at, Signal::stored("empty: 70 for large windows, else 85"), ConnectionInput {
                kind: Some("number"), range: Some(("30", "95")),
                title: Some("Sessions summarize their conversation once it fills this share of the window. Every call sends the whole conversation, so compacting sooner spends fewer tokens per step."), ..Default::default()
            }, false)}
        </div>
    }.into_any()
}

#[component]
fn ConnectionRow(
    c: Connection,
    all: Signal<Vec<Connection>>,
    on_change: impl Fn() + Copy + Send + Sync + 'static,
    error: RwSignal<Option<String>>,
) -> AnyView {
    let pool = c.kind == "pool";
    let alias = c.kind == "alias";
    let claude_code = c.kind == "claude_code";
    let editable = !alias && !claude_code;
    let has_oauth_token = c.has_oauth_token;
    let oauth_token = RwSignal::new(String::new());
    let clear_oauth_token = RwSignal::new(false);
    let context_window = RwSignal::new(c.context_window.map(|n| n.to_string()).unwrap_or_default());
    let subagent_model = RwSignal::new(c.subagent_model.clone().unwrap_or_default());
    let compact_at = RwSignal::new(c.compact_at.map(|n| n.to_string()).unwrap_or_default());
    // What sessions on it do: not for pools (head-side only) or Claude Code.
    let sessions_on = !pool && editable;
    let members = RwSignal::new(c.members.clone());
    let editing = RwSignal::new(false);
    let save_id = c.id.clone();
    let save = move |_| {
        let id = save_id.clone();
        let window = context_window.get_untracked();
        let window = if window.trim().is_empty() { Ok(0) } else { window.parse::<u64>() };
        let Ok(window) = window else {
            error.set(Some("context window must be a whole number".into()));
            return;
        };
        let compact = compact_at.get_untracked();
        let compact = if compact.trim().is_empty() { Ok(0) } else { compact.trim().parse::<u32>() };
        let Ok(compact) = compact else {
            error.set(Some("compact at must be a whole percentage".into()));
            return;
        };
        let req = c6_api::UpdateConnection {
            name: None,
            members: pool.then(|| members.get_untracked()),
            context_window: editable.then_some(window),
            subagent_model: sessions_on.then(|| subagent_model.get_untracked()),
            compact_at: sessions_on.then_some(compact),
            oauth_token: if clear_oauth_token.get_untracked() {
                Some(String::new())
            } else {
                Some(oauth_token.get_untracked()).filter(|token| !token.is_empty())
            },
        };
        oauth_token.set(String::new());
        clear_oauth_token.set(false);
        spawn_local(async move {
            match api::update_connection(id, req).await {
                Ok(_) => {
                    editing.set(false);
                    error.set(None);
                    on_change();
                }
                Err(e) => error.set(Some(e)),
            }
        });
    };
    // "mac ×2, worker-b ×1"
    let shown = c.members.clone();
    let members_text = move || {
        let names = all.get();
        shown
            .iter()
            .map(|m| {
                let name =
                    names.iter().find(|c| c.id == m.connection_id).map(|c| c.name.clone()).unwrap_or_else(|| m.connection_id.clone());
                format!("{name} ×{}", m.slots)
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let id = c.id.clone();
    let name = c.name.clone();
    let remove = move |_| {
        if !window().confirm_with_message(&format!("Delete connection {name}?")).unwrap_or(false) {
            return;
        }
        let id = id.clone();
        spawn_local(async move {
            match api::delete_connection(id).await {
                Ok(()) => on_change(),
                Err(e) => error.set(Some(e)),
            }
        });
    };
    let check = RwSignal::new(None::<Result<Vec<String>, String>>);
    let reauth = RwSignal::new(false);
    let chatgpt = c.kind == "chatgpt";
    let again_id = c.id.clone();
    let test_id = c.id.clone();
    let alias_id = c.id.clone();
    let provider_kind = c.alias_target_kind.clone();
    let current_target = c.alias_target_id.clone();
    let switched_at = c.alias_switched_at;
    let test = move |_| {
        let id = test_id.clone();
        check.set(None);
        spawn_local(async move { check.set(Some(api::check_models(id).await)) });
    };
    view! {
      <div>
        <div class="flex items-center gap-3 px-4 py-3">
            <div class="min-w-0 flex-1">
                <div class="font-medium">{c.name.clone()}</div>
                {move || check.get().map(|r| connection_test_result(r, false))}
                <div class="truncate font-mono text-xs text-muted">
                    {kind_label(&c.kind)} {(!matches!(c.kind.as_str(), "alias" | "claude_code" | "pool")).then(|| format!(" · {}", c.base_url))}
                    <crate::components::CopyButton text=c.base_url.clone() label="Copy connection URL" />
                    {pool.then_some(move || format!(" · {}", members_text()))}
                    {c.default_model.clone().map(|m| format!(" · {m}"))}
                    {c.subagent_model.clone().map(|m| format!(" · subagents: {m}"))}
                    {c.compact_at.map(|n| format!(" · compacts at {n}%"))}
                    {match (c.kind.as_str(), c.has_api_key) { ("alias" | "chatgpt" | "claude_code" | "pool", _) => "", (_, true) => " · key set", _ => " · no key" }}
                    {claude_code.then_some(if has_oauth_token { " · token set" } else { " · worker sign-in" })}
                </div>
                {claude_code.then(|| claude_code_auth_status(c.id.clone(), error))}
                {
                    let id = c.id.clone();
                    move || crate::quota::of(&id).map(|q| view! { <div class="mt-1"><crate::quota::QuotaBars q /></div> })
                }
                <CacheLifetimes id=c.id.clone() />
            </div>
            {(!alias).then(|| connection_action(format!("{BUTTON_QUIET} text-muted"), "Edit", None, Callback::new(move |_| {
                oauth_token.set(String::new());
                clear_oauth_token.set(false);
                editing.update(|e| *e = !*e);
            })))}
            {chatgpt.then(|| connection_action(format!("{BUTTON_QUIET} text-muted"), "Sign in again", Some("Sign this account in again"),
                Callback::new(move |_| reauth.update(|r| *r = !*r))))}
            {connection_action(format!("{BUTTON_QUIET} text-muted"), "Test", None, Callback::new(test))}
            {connection_action(format!("{BUTTON_QUIET} text-muted hover:text-red-600"), "Delete", None, Callback::new(remove))}
        </div>
        {alias.then(|| alias_switch_view(alias_id, provider_kind, current_target, switched_at, all, Callback::new(move |_| on_change())))}
        {move || reauth.get().then(|| view! { <ChatGptSignIn on_added=Callback::new(move |_| { reauth.set(false); on_change(); }) again=again_id.clone() /> })}
        {move || editing.get().then(|| view! {
            <div class="space-y-2 px-4 pb-3">
                {pool.then(|| view! { <PoolMembers members all /> })}
                {editable.then(|| view! { <ContextWindow value=context_window /> })}
                {sessions_on.then(|| view! { <SessionDefaults subagent_model compact_at /> })}
                {claude_code.then(|| claude_code_token_field(oauth_token, "Leave blank to keep unchanged"))}
                {(claude_code && has_oauth_token).then(|| view! {
                    <label class="block text-xs text-muted">
                        <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || clear_oauth_token.get()
                            on:change=move |ev| clear_oauth_token.set(event_target_checked(&ev)) />
                        " Clear token and use worker sign-in"
                    </label>
                })}
                <div class="flex justify-end">{connection_action(BUTTON.into(), "Save", None, Callback::new(save.clone()))}</div>
            </div>
        })}
      </div>
    }.into_any()
}

#[component]
fn AddConnection(all: Signal<Vec<Connection>>, on_added: impl Fn() + Copy + Send + Sync + 'static) -> AnyView {
    let kind = RwSignal::new("anthropic".to_owned());
    let members = RwSignal::new(vec![PoolMember { connection_id: String::new(), slots: 1 }]);
    let alias = move || kind.with(|k| k == "alias");
    let providers_hidden = move || kind.with(|k| matches!(k.as_str(), "pool" | "alias"));
    let picker = AliasPicker::new(Memo::new(move |_| all.with(|cs| alias_options(cs, None, None))));
    let AliasPicker { choices, value: alias_target, pending } = picker;
    let name = RwSignal::new(String::new());
    let base_url = RwSignal::new(String::new());
    let api_key = RwSignal::new(String::new());
    let oauth_token = RwSignal::new(String::new());
    let default_model = RwSignal::new(String::new());
    let context_window = RwSignal::new(String::new());
    let error = RwSignal::new(None::<String>);
    // Result of "Test connection": the server's models, or why it failed.
    let tested = RwSignal::new(None::<Result<Vec<String>, String>>);
    let testing = RwSignal::new(false);
    // Any edit invalidates an earlier test.
    Effect::new(move || {
        kind.track();
        base_url.track();
        api_key.track();
        tested.set(None);
    });
    let test = move |_| {
        testing.set(true);
        let (k, url, key) = (kind.get_untracked(), base_url.get_untracked(), api_key.get_untracked());
        spawn_local(async move {
            let r = api::test_connection(k, url, Some(key).filter(|k| !k.is_empty()), None).await;
            if let Ok(models) = &r
                && default_model.get_untracked().is_empty()
                && models.len() == 1
            {
                default_model.set(models[0].clone());
            }
            tested.set(Some(r));
            testing.set(false);
        });
    };

    let add = move |_| {
        if pending.get_untracked() {
            return;
        }
        let k = kind.get_untracked();
        let n = name.get_untracked();
        let req = if k == "alias" {
            match choices.with_untracked(|cs| alias_create_request(n, alias_target.get_untracked(), cs)) {
                Ok(req) => req,
                Err(e) => {
                    error.set(Some(e));
                    return;
                }
            }
        } else {
            let window = context_window.get_untracked();
            let window = if k == "claude_code" || window.trim().is_empty() { Ok(None) } else { window.parse::<u64>().map(Some) };
            let Ok(window) = window else {
                error.set(Some("context window must be a whole number".into()));
                return;
            };
            CreateConnection {
                members: if k == "pool" { members.get_untracked() } else { Vec::new() },
                api_key: (k != "claude_code").then(|| api_key.get_untracked()).filter(|key| !key.is_empty()),
                oauth_token: (k == "claude_code").then(|| oauth_token.get_untracked()).filter(|token| !token.is_empty()),
                kind: Some(k),
                name: n,
                base_url: base_url.get_untracked(),
                default_model: Some(default_model.get_untracked()).filter(|m| !m.is_empty()),
                context_window: window,
                ..Default::default()
            }
        };
        oauth_token.set(String::new());
        pending.set(true);
        spawn_local(async move {
            match api::create_connection(req).await {
                Ok(_) => {
                    error.set(None);
                    name.set(String::new());
                    base_url.set(String::new());
                    api_key.set(String::new());
                    default_model.set(String::new());
                    context_window.set(String::new());
                    alias_target.set(String::new());
                    members.set(vec![PoolMember { connection_id: String::new(), slots: 1 }]);
                    tested.set(None);
                    on_added();
                }
                Err(e) => error.set(Some(e)),
            }
            pending.set(false);
        });
    };

    let field = |label, value, placeholder, kind| {
        connection_field(
            label,
            value,
            placeholder,
            ConnectionInput { kind: Some(kind), autocomplete: Some("off"), ..Default::default() },
            false,
        )
    };
    let by_kind = move |anthropic: &'static str, openai: &'static str, compat: &'static str| {
        Signal::derive(move || match kind.get().as_str() {
            "anthropic" => anthropic,
            "openai" => openai,
            "claude_code" => "",
            _ => compat,
        })
    };

    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">"Add a connection"</h2>
            <label class="block text-xs text-muted">
                "Kind"
                <select class=format!("mt-1 {INPUT}") prop:value=move || kind.get() on:change=move |ev| {
                    oauth_token.set(String::new());
                    kind.set(event_target_value(&ev));
                }>
                    <option value="anthropic">"Anthropic API (Claude)"</option>
                    <option value="openai">"OpenAI API (Responses)"</option>
                    <option value="openai_compat">"OpenAI-compatible (Chat Completions: Ollama, vLLM, OpenRouter, …)"</option>
                    <option value="claude_code">"Claude Code (CLI on the worker)"</option>
                    <option value="pool">"Pool (other connections, for the memex and head-side tasks)"</option>
                    <option value="alias">"Alias (a connection you can switch between accounts)"</option>
                </select>
            </label>
            {move || providers_hidden().then(|| view! {
                <div class="space-y-3">
                    {field("Name", name, Signal::stored(if alias() { "ChatGPT" } else { "Ollamas" }), "text")}
                    {if alias() { alias_target_view(picker, "Initial target") } else { view! { <PoolMembers members all /> }.into_any() }}
                    {alias().then_some(view! { <p class="text-xs text-muted">"Use this name in sessions and routing. Later, you can switch it to another connection of the same kind."</p> })}
                </div>
            }.into_any())}
            {move || (kind.get() == "claude_code").then(|| view! {
                <p class="text-sm text-muted">
                    "Install Claude Code on each worker. Use a connection token or leave it blank to keep each worker's own sign-in."
                </p>
            })}
            <div class="grid gap-3 @lg/settings:grid-cols-2" class:hidden=providers_hidden>
                {field("Name", name, by_kind("Anthropic", "OpenAI", "Ollama"), "text")}
                {move || (kind.get() == "claude_code").then(|| claude_code_token_field(oauth_token, "Optional · from claude setup-token"))}
                <div class=move || if kind.get() == "claude_code" { "hidden" } else { "contents" }>
                    {field("Base URL", base_url, by_kind("https://api.anthropic.com (default)", "https://api.openai.com/v1 (default)", "http://127.0.0.1:11434/v1"), "url")}
                    {field("API key", api_key, by_kind("sk-ant-…", "sk-…", "optional for local servers"), "password")}
                </div>
                <label class="block text-xs text-muted">
                    "Default model (optional)"
                    // The server's models after a test; any name can be typed.
                    <div class="mt-1"><ModelInput connection=Signal::stored(String::new()) value=default_model on_set=move |v| default_model.set(v) class=INPUT.to_owned()
                        list=Signal::derive(move || tested.get())
                        placeholder=Signal::derive(move || if matches!(tested.get(), Some(Ok(_))) { "pick or type a model".to_owned() } else { by_kind("claude-opus-5-5", "gpt-5.5", "qwen3.6:27b").get().to_owned() }) /></div>
                </label>
            </div>
            {move || (!alias() && kind.get() != "claude_code").then(|| view! { <ContextWindow value=context_window /> })}
            {move || if alias() { None } else { tested.get().map(|r| connection_test_result(r, true)) }}
            {connection_error(error)}
            <div class="flex justify-end gap-2">
                {connection_button(BUTTON_QUIET.into(), None, Signal::derive(move || if testing.get() { "Testing…" } else { "Test connection" }),
                    Signal::derive(move || !providers_hidden()), testing.into(), Callback::new(test))}
                {connection_button(BUTTON.into(), None, Signal::stored("Add connection"), Signal::stored(true),
                    Signal::derive(move || if alias() { picker.disabled() } else { pending.get() }), Callback::new(add))}
            </div>
        </section>
    }.into_any()
}

/// Sign in with ChatGPT: opens OpenAI's consent page; the redirect lands on
/// the head directly when this browser runs on the head machine, otherwise
/// the user pastes the address it ended on.
#[component]
fn ChatGptSignIn(
    on_added: Callback<()>,
    /// Sign this connection's account in again (instead of adding one).
    #[prop(optional)]
    again: Option<String>,
) -> AnyView {
    let again = StoredValue::new(again);
    let name = RwSignal::new(String::new());
    let email = RwSignal::new(String::new());
    let url = RwSignal::new(None::<String>);
    let callback = RwSignal::new(String::new());
    let pending = RwSignal::new(false);
    let error = RwSignal::new(None::<String>);

    let start = move |_| {
        pending.set(true);
        spawn_local(async move {
            let hint = Some(email.get_untracked()).filter(|e| !e.trim().is_empty());
            match api::start_chatgpt(name.get_untracked(), again.get_value(), hint).await {
                Ok(r) => {
                    let _ = window().open_with_url_and_target(&r.authorize_url, "_blank");
                    url.set(Some(r.authorize_url));
                    error.set(None);
                }
                Err(e) => error.set(Some(e)),
            }
            pending.set(false);
        });
    };
    let complete = move |_| {
        pending.set(true);
        spawn_local(async move {
            match api::complete_chatgpt(callback.get_untracked()).await {
                Ok(_) => {
                    url.set(None);
                    callback.set(String::new());
                    error.set(None);
                    on_added.run(());
                }
                Err(e) => error.set(Some(e)),
            }
            pending.set(false);
        });
    };

    let adding = again.with_value(Option::is_none);
    view! {
        <section class=if adding { "space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800" } else { "space-y-2 px-4 pb-3" }>
            {adding.then(|| view! {
                <div>
                    <h2 class="font-medium">"Add a ChatGPT account"</h2>
                    <p class="text-sm text-muted">"Use a ChatGPT plan for OpenAI models; add as many accounts and workspaces as you like, each its own connection. The head keeps and refreshes each sign-in; workers only ever get short-lived tokens. To add a different account than the one signed in at chatgpt.com in this browser, give its email, or sign out there first."</p>
                </div>
            })}
            {move || match url.get() {
                None => view! {
                    <div class=if adding { "flex flex-wrap items-end gap-2" } else { "flex items-center gap-2 text-sm" }>
                        {adding.then(|| view! {
                            {connection_field("Connection name", name, Signal::stored("ChatGPT (your email)"), ConnectionInput::default(), true)}
                            {connection_field("Account email (optional)", email, Signal::stored("to pick the account"), ConnectionInput {
                                kind: Some("email"), ..Default::default()
                            }, true)}
                        })}
                        {(!adding).then_some(view! { <span class="flex-1 text-muted">"Sign this account in again (if its sign-in expired or was revoked)."</span> })}
                        {connection_button(BUTTON.into(), None, Signal::stored(if adding { "Sign in" } else { "Sign in again" }),
                            Signal::stored(true), pending.into(), Callback::new(start))}
                    </div>
                }.into_any(),
                Some(u) => view! {
                    <div class="space-y-2 text-sm">
                        <p class="text-zinc-600 dark:text-zinc-400">
                            "Approve access in the tab that opened (or " <a class="underline" href=u target="_blank">"open it again "{crate::icons::icon(crate::icons::Icon::ExternalLink, crate::icons::Size::S14)}</a> "). "
                            "If this browser runs on the head's machine, you'll come straight back here. Otherwise the tab ends on a page that "
                            "fails to load: copy its full address and paste it below."
                        </p>
                        <div class="flex gap-2">
                            {connection_input(callback, Signal::stored("http://127.0.0.1:…/callback?code=…"), format!("{INPUT} font-mono text-xs"), ConnectionInput::default())}
                            {connection_button(BUTTON.into(), None, Signal::stored("Finish"), Signal::stored(true), pending.into(), Callback::new(complete))}
                        </div>
                    </div>
                }.into_any(),
            }}
            {connection_error(error)}
        </section>
    }.into_any()
}

/// A ready-made entry: (label, what it needs, the entry).
type Preset = (&'static str, &'static str, serde_json::Value);

/// Ready-made MCP servers: (label, the secrets it needs, its config).
fn workflow_presets() -> Vec<Preset> {
    use serde_json::json;
    vec![
        (
            "Tell me only when a check's result changes",
            "a template (here check) whose reply ends with a RESULT: line",
            json!({"name": "watch", "steps": [
                {"id": "check", "kind": "run", "template": "check", "input": "{{input}}"},
                {"id": "tell", "kind": "notify", "title": "Something changed", "message": "{{steps.check.output}}", "when": {"step": "check", "changed": true}}
            ]}),
        ),
        (
            "Check, ask me, then fix",
            "templates check (ending with RESULT: OK or RESULT: PROBLEM) and fix",
            json!({"name": "check-and-fix", "steps": [
                {"id": "check", "kind": "run", "template": "check", "input": "{{input}}"},
                {"id": "approve", "kind": "approve", "title": "Fix it?", "message": "{{steps.check.output}}", "when": {"step": "check", "contains": "RESULT: PROBLEM"}},
                {"id": "fix", "kind": "run", "template": "fix", "input": "{{steps.check.output}}", "when": {"step": "check", "contains": "RESULT: PROBLEM"}},
                {"id": "done", "kind": "notify", "title": "Fixed", "message": "{{steps.fix.output}}", "when": {"step": "check", "contains": "RESULT: PROBLEM"}}
            ]}),
        ),
        (
            "Research, then write it up",
            "templates research and write-up",
            json!({"name": "brief", "steps": [
                {"id": "research", "kind": "run", "template": "research", "input": "{{input}}"},
                {"id": "write", "kind": "run", "template": "write-up", "input": "Write a one-page brief from these notes:\n{{steps.research.output}}"},
                {"id": "tell", "kind": "notify", "title": "Brief ready", "message": "{{steps.write.output}}"}
            ]}),
        ),
    ]
}

fn step_tone(status: &str) -> &'static str {
    match status {
        "ok" => "bg-emerald-100 text-emerald-800 dark:bg-emerald-950 dark:text-emerald-300",
        "failed" | "denied" => "bg-red-100 text-red-800 dark:bg-red-950 dark:text-red-300",
        "running" => "bg-sky-100 text-sky-800 dark:bg-sky-950 dark:text-sky-300",
        "waiting" => "bg-amber-100 text-amber-900 dark:bg-amber-950 dark:text-amber-200",
        _ => "bg-zinc-100 text-muted dark:bg-zinc-800",
    }
}

/// Run workflows and follow their runs; answer approve steps.
#[component]
fn WorkflowRunsPanel() -> impl IntoView {
    let flows = LocalResource::new(api::workflows);
    let runs = LocalResource::new(api::workflow_runs);
    let (pick, input) = (RwSignal::new(String::new()), RwSignal::new(String::new()));
    let status = RwSignal::new(None::<Result<String, String>>);
    let ws = crate::workspace::use_workspace();
    // Follow runs while any is unfinished.
    let busy =
        move || runs.get().and_then(Result::ok).is_some_and(|v| v.iter().any(|r| matches!(r.status.as_str(), "running" | "waiting")));
    let tick = leptos::prelude::set_interval_with_handle(
        move || {
            if busy() {
                runs.refetch();
            }
        },
        std::time::Duration::from_secs(3),
    )
    .ok();
    on_cleanup(move || {
        if let Some(t) = tick {
            t.clear();
        }
    });
    let start = move |_| {
        let name = pick.get_untracked();
        if name.is_empty() {
            status.set(Some(Err("Choose a workflow".into())));
            return;
        }
        spawn_local(async move {
            match api::run_workflow(name.clone(), input.get_untracked()).await {
                Ok(_) => {
                    status.set(Some(Ok(format!("Started {name}."))));
                    runs.refetch();
                }
                Err(e) => status.set(Some(Err(e))),
            }
        });
    };
    let decide = move |run: String, step: String, allow: bool| {
        spawn_local(async move {
            if let Err(e) = api::decide_workflow_step(run, step, allow).await {
                status.set(Some(Err(e)));
            }
            runs.refetch();
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 text-sm dark:border-zinc-800">
            <div class="flex flex-wrap items-end gap-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Run a workflow"</span>
                    <select class=format!("{INPUT} py-1") prop:value=move || pick.get() on:change=move |ev| pick.set(event_target_value(&ev))>
                        <option value="">"Choose…"</option>
                        {move || flows.get().and_then(Result::ok).unwrap_or_default().into_iter().filter(|w| w.enabled).map(|w| view! { <option value=w.name.clone()>{w.name.clone()}</option> }).collect_view()}
                    </select>
                </label>
                <label class="min-w-0 flex-1 space-y-0.5">
                    <span class="text-xs text-muted">"Input ({{input}})"</span>
                    <input class=format!("{INPUT} py-1") placeholder="optional" prop:value=move || input.get() on:input=move |ev| input.set(event_target_value(&ev)) />
                </label>
                <button class=BUTTON on:click=start>"Run"</button>
            </div>
            {move || status.get().map(|r| match r {
                Ok(m) => view! { <p class="text-sm text-emerald-600">{m}</p> }.into_any(),
                Err(e) => view! { <p class="text-sm text-red-600">{e}</p> }.into_any(),
            })}
            <div class="divide-y divide-zinc-200 dark:divide-zinc-800">
                {move || runs.get().map(|r| match r {
                    Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                    Ok(v) if v.is_empty() => view! { <p class="py-1 text-xs text-muted">"No workflow runs yet."</p> }.into_any(),
                    Ok(v) => v.into_iter().map(|run| {
                        let rid = run.id.clone();
                        view! {
                            <div class="space-y-1 py-2">
                                <div class="flex flex-wrap items-center gap-2">
                                    <span class="font-medium">{run.workflow.clone()}</span>
                                    <span class=format!("rounded px-1.5 text-[11px] {}", step_tone(&run.status))>{run.status.clone()}</span>
                                    <span class="text-xs text-muted">{format!("{} · {}", when(run.started_at), run.trigger)}</span>
                                    {run.error.clone().map(|e| view! { <span class="text-xs text-red-600">{e}</span> })}
                                </div>
                                <div class="flex flex-wrap items-center gap-1">
                                    {run.steps.into_iter().map(|s| {
                                        let (r1, r2, s1, s2) = (rid.clone(), rid.clone(), s.id.clone(), s.id.clone());
                                        let sessions = s.sessions.clone();
                                        let waiting = s.status == "waiting";
                                        let tip: String = s.output.chars().take(600).collect();
                                        view! {
                                            <span class=format!("inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[11px] {}", step_tone(&s.status))
                                                title=tip>
                                                {format!("{} · {}", s.id, s.status)}
                                                {sessions.into_iter().map(|sid| view! {
                                                    <button class="underline" title="Open the session" on:click=move |_| ws.open(None, crate::workspace::View::session(sid.clone()), crate::workspace::How::Beside)>{crate::icons::icon(crate::icons::Icon::ArrowUpRight, crate::icons::Size::S14)}</button>
                                                }).collect_view()}
                                            </span>
                                            {waiting.then(|| view! {
                                                <span class="flex gap-1">
                                                    <button class="rounded bg-emerald-600 px-2 text-xs text-white" on:click=move |_| decide(r1.clone(), s1.clone(), true)>"Go ahead"</button>
                                                    <button class="rounded bg-red-600 px-2 text-xs text-white" on:click=move |_| decide(r2.clone(), s2.clone(), false)>"Stop"</button>
                                                </span>
                                            })}
                                        }
                                    }).collect_view()}
                                </div>
                            </div>
                        }
                    }).collect_view().into_any(),
                })}
            </div>
        </section>
    }
}

fn connector_presets() -> Vec<Preset> {
    use serde_json::json;
    vec![
        (
            "GitHub (issues, PRs, code)",
            "GITHUB_TOKEN: a personal access token",
            json!({"name": "github", "transport": "stdio", "command": "npx", "args": ["-y", "@modelcontextprotocol/server-github"],
                   "env": {"GITHUB_PERSONAL_ACCESS_TOKEN": "${GITHUB_TOKEN}"}}),
        ),
        (
            "Slack (read and post messages)",
            "SLACK_BOT_TOKEN (xoxb-…) and SLACK_TEAM_ID",
            json!({"name": "slack", "transport": "stdio", "command": "npx", "args": ["-y", "@modelcontextprotocol/server-slack"],
                   "env": {"SLACK_BOT_TOKEN": "${SLACK_BOT_TOKEN}", "SLACK_TEAM_ID": "${SLACK_TEAM_ID}"}}),
        ),
        (
            "PostgreSQL (read-only queries)",
            "DATABASE_URL: postgres://user:password@host/db",
            json!({"name": "postgres", "transport": "stdio", "command": "npx", "args": ["-y", "@modelcontextprotocol/server-postgres", "${DATABASE_URL}"]}),
        ),
        (
            "Browser (headless Chromium, for research and web tasks)",
            "nothing (needs Node on the worker; downloads a browser on first use)",
            json!({"name": "browser", "transport": "stdio", "command": "npx", "args": ["-y", "@playwright/mcp@latest", "--headless", "--isolated"]}),
        ),
        (
            "Remote MCP server (HTTP, bearer token)",
            "a secret with the server's token, e.g. MCP_TOKEN",
            json!({"name": "remote", "transport": "http", "url": "https://example.com/mcp", "bearer": "${MCP_TOKEN}"}),
        ),
    ]
}

/// A JSON-array setting edited as text, validated by the head on save.
#[component]
fn JsonSetting(
    name: &'static str,
    title: &'static str,
    help: &'static str,
    example: &'static str,
    /// Entries to add from a menu: (label, what it needs, entry).
    #[prop(optional)]
    presets: Option<fn() -> Vec<Preset>>,
) -> impl IntoView {
    let text = RwSignal::new(String::new());
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let loaded = crate::resources::setting(name);
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            let pretty = serde_json::to_string_pretty(&v).unwrap_or_default();
            text.set(if pretty == "[]" { String::new() } else { pretty });
        }
    });
    let save = move |_| {
        let raw = text.get_untracked();
        let value = if raw.trim().is_empty() {
            Ok(serde_json::json!([]))
        } else {
            serde_json::from_str::<serde_json::Value>(&raw).map_err(|e| format!("Not valid JSON: {e}"))
        };
        spawn_local(async move {
            let r = match value {
                Ok(v) => api::put_setting(name, v).await.map(|_| "Saved. New sessions will use it."),
                Err(e) => Err(e),
            };
            status.set(Some(r));
        });
    };
    view! {
        <section class="space-y-2 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <h2 class="font-medium">{title}</h2>
            <Inherited name />
            <p class="text-sm text-muted">{help}</p>
            <textarea class=format!("{INPUT} min-h-40 font-mono text-xs") placeholder=example
                prop:value=move || text.get() on:input=move |ev| text.set(event_target_value(&ev))></textarea>
            {presets.map(|presets| {
                let needs = RwSignal::new(None::<String>);
                view! {
                    <div class="flex flex-wrap items-center gap-2">
                        <select class=format!("{INPUT} w-auto! py-1 text-sm") on:change=move |ev| {
                            let label = event_target_value(&ev);
                            if let Some((l, need, entry)) = presets().into_iter().find(|(l, _, _)| *l == label) {
                                // Append to the list being edited.
                                let mut list = serde_json::from_str::<Vec<serde_json::Value>>(&text.get_untracked()).unwrap_or_default();
                                list.push(entry);
                                text.set(serde_json::to_string_pretty(&list).unwrap_or_default());
                                needs.set(Some(format!("Added {l}. It needs {need}. Save to use it in new sessions.")));
                            }
                        }>
                            <option value="">"Add a connector…"</option>
                            {presets().into_iter().map(|(l, _, _)| view! { <option value=l>{l}</option> }).collect_view()}
                        </select>
                        {move || needs.get().map(|n| view! { <span class="text-xs text-muted">{n}</span> })}
                    </div>
                }
            })}
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
        </section>
    }
}

/// Starting points for a new hook: (label, hook).
fn hook_examples() -> Vec<(&'static str, Hook)> {
    let h = |name: &str, event: &str, matcher: &str, command: &str| Hook {
        name: name.into(),
        event: event.into(),
        matcher: matcher.into(),
        folder: String::new(),
        command: command.into(),
        timeout_s: None,
        enabled: true,
        applies_to: Vec::new(),
    };
    vec![
        ("Empty", h("", "PreToolUse", "", "")),
        (
            "Refuse rm -rf",
            h(
                "Refuse rm -rf",
                "PreToolUse",
                "Bash",
                "grep -q 'rm -rf' && { echo 'Do not use rm -rf; delete specific files instead.' >&2; exit 2; }; exit 0",
            ),
        ),
        (
            "Protect .env files",
            h(
                "Protect .env files",
                "PreToolUse",
                "Edit|Write",
                "grep -qE '\"(file_)?path\": *\"[^\"]*\\.env' && { echo 'Do not edit .env files.' >&2; exit 2; }; exit 0",
            ),
        ),
        ("Format Rust after edits", h("Format Rust after edits", "PostToolUse", "Edit|Write", "cargo fmt --quiet 2>&1 || exit 2")),
        (
            "Tell the agent the git branch",
            h("Git branch", "UserPromptSubmit", "", "echo \"Current git branch: $(git branch --show-current 2>/dev/null)\""),
        ),
        (
            "Keep going until tests pass",
            h(
                "Tests must pass",
                "Stop",
                "",
                "grep -q '\"stop_hook_active\":true' && exit 0; cargo test --quiet >/dev/null 2>&1 || { echo 'The tests fail; fix them before finishing.' >&2; exit 2; }",
            ),
        ),
        ("Project status at start", h("Project status", "SessionStart", "", "git status --short 2>/dev/null | head -50")),
    ]
}

fn is_tool_event(event: &str) -> bool {
    matches!(event, "PreToolUse" | "PostToolUse")
}

/// Settings: hooks, edited as a list.
#[component]
fn HooksSetting() -> impl IntoView {
    let rows = RwSignal::new(Vec::<(u64, RwSignal<Hook>)>::new());
    let next = StoredValue::new(0u64);
    let add = move |h: Hook| {
        let id = next.get_value();
        next.set_value(id + 1);
        rows.update(|r| r.push((id, RwSignal::new(h))));
    };
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let loaded = crate::resources::setting("hooks");
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            rows.set(Vec::new());
            for mut h in serde_json::from_value::<Vec<Hook>>(v).unwrap_or_default() {
                // A folder is now a folder: label.
                if !h.folder.trim().is_empty() {
                    h.applies_to.push(format!("folder:{}", h.folder.trim()));
                    h.folder.clear();
                }
                add(h);
            }
        }
    });
    let save = move |_| {
        let hooks: Vec<Hook> = rows.get_untracked().iter().map(|(_, h)| h.get_untracked()).collect();
        spawn_local(async move {
            let r = match serde_json::to_value(&hooks) {
                Ok(v) => api::put_setting("hooks", v).await.map(|_| "Saved. New sessions will use them."),
                Err(e) => Err(e.to_string()),
            };
            status.set(Some(r));
        });
    };
    let example = RwSignal::new(String::new());
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Hooks"</h2>
                <p class="text-sm text-muted">
                    "Shell commands run on the worker, in the session's folder, at points in every session: to refuse risky tool calls, check work after edits, add context to your messages, or keep the agent going until something passes. New sessions pick up changes."
                </p>
                <Inherited name="hooks" />
                <details class="mt-1 text-sm text-muted">
                    <summary class="cursor-pointer select-none">"How a hook works"</summary>
                    <ul class="mt-1 list-disc space-y-1 pl-5">
                        <li>"The event arrives as JSON on stdin: "<code>"tool_name"</code>", "<code>"tool_input"</code>" (tool events), "<code>"tool_response"</code>" (after a tool), "<code>"prompt"</code>" (your message), "<code>"stop_hook_active"</code>" (Stop), plus "<code>"session_id"</code>" and "<code>"cwd"</code>". "<code>"$C6_PROJECT_DIR"</code>" is the repository root."</li>
                        <li><b>"Exit 0"</b>": carry on. For "<i>"UserPromptSubmit"</i>" and "<i>"SessionStart"</i>", what it prints is given to the agent as context."</li>
                        <li><b>"Exit 2"</b>": block, with stderr as the reason. "<i>"PreToolUse"</i>": the call is refused and the agent told why. "<i>"UserPromptSubmit"</i>": your message is not sent. "<i>"Stop"</i>": the agent keeps working. "<i>"PostToolUse"</i>": stderr is added to the tool's result."</li>
                        <li>"Other exit codes are errors and block nothing. Printing "<code>"{\"decision\": \"block\", \"reason\": \"…\"}"</code>" also blocks."</li>
                        <li>"The matcher is a regular expression over tool names; Claude Code's names ("<code>"Bash"</code>", "<code>"Edit"</code>", "<code>"Write"</code>", "<code>"Read"</code>") work with every model."</li>
                    </ul>
                </details>
            </div>
            <div class="space-y-3">
                <For each=move || rows.get() key=|(id, _)| *id let:row>
                    <HookRow hook=row.1 on_remove=move || rows.update(|r| r.retain(|(id, _)| *id != row.0)) />
                </For>
                {move || rows.with(Vec::is_empty).then(|| view! { <p class="text-sm text-muted">"No hooks."</p> })}
            </div>
            <div class="flex flex-wrap items-center justify-between gap-3">
                <select class=format!("{INPUT} w-auto!") prop:value=move || example.get()
                    on:change=move |ev| {
                        let label = event_target_value(&ev);
                        if let Some((_, h)) = hook_examples().into_iter().find(|(l, _)| *l == label) {
                            add(h);
                        }
                        example.set(String::new());
                    }>
                    <option value="">"Add a hook…"</option>
                    {hook_examples().into_iter().map(|(l, _)| view! { <option value=l>{l}</option> }).collect_view()}
                </select>
                <div class="flex items-center gap-3">
                    {move || status.get().map(|r| match r {
                        Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                        Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                    })}
                    <button class=BUTTON on:click=save>"Save"</button>
                </div>
            </div>
        </section>
    }
}

#[component]
fn HookRow(hook: RwSignal<Hook>, on_remove: impl Fn() + Copy + Send + Sync + 'static) -> impl IntoView {
    let label = "text-xs text-muted";
    view! {
        <div class=move || format!("space-y-2 rounded-md border border-zinc-200 p-3 dark:border-zinc-800 {}", if hook.with(|h| h.enabled) { "" } else { "opacity-60" })>
            <div class="flex flex-wrap items-center gap-2">
                <input type="checkbox" class=crate::components::CHECKBOX title="Enabled" prop:checked=move || hook.with(|h| h.enabled)
                    on:change=move |ev| hook.update(|h| h.enabled = event_target_checked(&ev)) />
                <input class=format!("{INPUT} w-auto! min-w-0 flex-1 py-1") placeholder="Name (what it is for)" prop:value=move || hook.with(|h| h.name.clone())
                    on:input=move |ev| hook.update(|h| h.name = event_target_value(&ev)) />
                <select class=format!("{INPUT} w-auto! py-1") prop:value=move || hook.with(|h| h.event.clone())
                    on:change=move |ev| hook.update(|h| h.event = event_target_value(&ev))>
                    {c6_api::HOOK_EVENTS.into_iter().map(|e| view! { <option value=e>{e}</option> }).collect_view()}
                </select>
                <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| on_remove()>"Remove"</button>
            </div>
            <div class="grid gap-2 @xl/settings:grid-cols-[1fr_1fr_6rem]">
                <label class="space-y-0.5">
                    <span class=label>"Tools (regex)"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs")
                        prop:disabled=move || !hook.with(|h| is_tool_event(&h.event))
                        placeholder=move || if hook.with(|h| is_tool_event(&h.event)) { "all tools, or e.g. Bash|Edit" } else { "not used by this event" }
                        prop:value=move || hook.with(|h| h.matcher.clone())
                        on:input=move |ev| hook.update(|h| h.matcher = event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class=label>"Applies to"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="everywhere, or labels, e.g. repo:github.com/me/app"
                        title="Sessions with all of these labels: yours, or worker:, repo:, folder: (a path prefix) and model:"
                        prop:value=move || hook.with(|h| h.applies_to.join(", "))
                        on:change=move |ev| hook.update(|h| h.applies_to = c6_api::labels::parse_labels(&event_target_value(&ev))) />
                </label>
                <label class="space-y-0.5">
                    <span class=label>"Timeout (s)"</span>
                    <input class=format!("{INPUT} py-1 text-xs") type="number" min="1" max="3600" placeholder="60"
                        prop:value=move || hook.with(|h| h.timeout_s.map(|t| t.to_string()).unwrap_or_default())
                        on:input=move |ev| hook.update(|h| h.timeout_s = event_target_value(&ev).trim().parse().ok()) />
                </label>
            </div>
            <label class="block space-y-0.5">
                <span class=label>"Command (sh)"</span>
                <textarea class=format!("{INPUT} min-h-16 font-mono text-xs") rows="2" placeholder="./scripts/check.sh"
                    prop:value=move || hook.with(|h| h.command.clone())
                    on:input=move |ev| hook.update(|h| h.command = event_target_value(&ev))></textarea>
            </label>
        </div>
    }
}

#[derive(Clone, Copy, PartialEq)]
enum FieldKind {
    /// One line.
    Line,
    /// One line, monospace.
    Mono,
    /// Several lines.
    Text,
    /// Labels, typed separated by commas; stored as a list.
    Labels,
    /// Names, typed separated by commas; stored as a list.
    List,
    /// One of these values.
    Choice(&'static [&'static str]),
    /// A connection, by name (empty: the placeholder's default).
    Connection,
    /// A model id, from the item's connection's models (or every
    /// connection's when it has none).
    Model,
    /// JSON (an object or a list), several lines.
    Json,
    /// Yes or no (a checkbox); the placeholder says what it does.
    Check,
    /// Lines (e.g. shell commands), one per line; stored as a list.
    Lines,
}

/// A field of a list setting's items. The first is the item's name, shown
/// in its header.
struct Field {
    key: &'static str,
    label: &'static str,
    placeholder: &'static str,
    kind: FieldKind,
}

const COMMAND_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "name, typed as /name", kind: FieldKind::Mono },
    Field { key: "description", label: "Description", placeholder: "shown in the / list", kind: FieldKind::Line },
    Field { key: "argument_hint", label: "Arguments hint", placeholder: "e.g. <issue> [priority]", kind: FieldKind::Mono },
    Field {
        key: "applies_to",
        label: "Applies to",
        placeholder: "everywhere, or labels: e.g. repo:github.com/me/app, client:acme",
        kind: FieldKind::Labels,
    },
    Field { key: "body", label: "Prompt", placeholder: "Fix issue #$1. Here it is: !`gh issue view $1`", kind: FieldKind::Text },
];

const AGENT_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. code-reviewer", kind: FieldKind::Mono },
    Field { key: "description", label: "When to use it", placeholder: "the model reads this to pick the agent", kind: FieldKind::Line },
    Field { key: "tools", label: "Tools", placeholder: "all, or e.g. Read, Grep, Glob", kind: FieldKind::Mono },
    Field {
        key: "model",
        label: "Model",
        placeholder: "same as the session (or opus, sonnet, haiku on Anthropic)",
        kind: FieldKind::Model,
    },
    Field {
        key: "applies_to",
        label: "Applies to",
        placeholder: "everywhere, or labels: e.g. repo:github.com/me/app, client:acme",
        kind: FieldKind::Labels,
    },
    Field { key: "prompt", label: "Instructions", placeholder: "You are a … Your job is …", kind: FieldKind::Text },
];

const POLICY_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. Ask before changes on prod", kind: FieldKind::Line },
    Field { key: "applies_to", label: "Applies to", placeholder: "everywhere, or labels, e.g. env:prod", kind: FieldKind::Labels },
    Field { key: "action", label: "Action", placeholder: "", kind: FieldKind::Choice(&["ask", "deny"]) },
    Field { key: "tools", label: "Tools (regex)", placeholder: "every tool, or e.g. Bash|Write|Edit", kind: FieldKind::Mono },
    Field { key: "pattern", label: "Input pattern (regex)", placeholder: "any input, or e.g. rm\\s+-rf", kind: FieldKind::Mono },
    Field { key: "message", label: "Message", placeholder: "why (shown to you and the agent)", kind: FieldKind::Line },
];

fn policy_examples() -> Vec<(&'static str, serde_json::Value)> {
    let p = |name: &str, labels: &[&str], action: &str, tools: &str, pattern: &str, message: &str| {
        let mut v = item(&[("name", name), ("action", action), ("tools", tools), ("pattern", pattern), ("message", message)]);
        v["applies_to"] = serde_json::json!(labels);
        v
    };
    vec![
        ("Empty", p("", &[], "ask", "", "", "")),
        (
            "Ask before any change on prod",
            p("Ask before changes on prod", &["env:prod"], "ask", "Bash|Write|Edit", "", "Production: every command and edit needs a yes."),
        ),
        (
            "Never rm -rf or wipe disks on prod",
            p(
                "No destructive commands on prod",
                &["env:prod"],
                "deny",
                "Bash",
                r"rm\s+-[a-zA-Z]*r[a-zA-Z]*f|mkfs|dd\s+if=|DROP\s+(TABLE|DATABASE)",
                "Too destructive for production; do it by hand.",
            ),
        ),
        (
            "Ask before installing or removing packages",
            p(
                "Ask before package changes",
                &[],
                "ask",
                "Bash",
                r"(apt|apt-get|dnf|yum|brew|pip|npm)\s+(-\S+\s+)*(install|remove|purge|uninstall|upgrade)",
                "",
            ),
        ),
        ("Ask before git push", p("Ask before git push", &[], "ask", "Bash", r"git\s+push", "")),
        (
            "Ask before the browser fills in forms",
            p(
                "Ask before browser input",
                &[],
                "ask",
                "browser|Browser",
                r#""action":"(type|select)""#,
                "The agent wants to type into a web page.",
            ),
        ),
        (
            "Read-only research sessions",
            p("Research is read-only", &["research"], "deny", "Write|Edit|Bash", "", "Research sessions only read and report."),
        ),
    ]
}

const PRICE_FIELDS: &[Field] = &[
    Field { key: "model", label: "Model", placeholder: "e.g. claude-sonnet-* or gpt-5.5", kind: FieldKind::Model },
    Field { key: "input", label: "Input ($/M tokens)", placeholder: "e.g. 3", kind: FieldKind::Mono },
    Field { key: "output", label: "Output ($/M tokens)", placeholder: "e.g. 15", kind: FieldKind::Mono },
    Field { key: "cache_read", label: "Cache read ($/M)", placeholder: "the input price", kind: FieldKind::Mono },
    Field { key: "cache_write", label: "Cache write ($/M)", placeholder: "the input price", kind: FieldKind::Mono },
];

fn price_examples() -> Vec<(&'static str, serde_json::Value)> {
    let p = |model: &str, i: &str, o: &str, cr: &str, cw: &str| {
        item(&[("model", model), ("input", i), ("output", o), ("cache_read", cr), ("cache_write", cw)])
    };
    vec![
        ("Empty", p("", "", "", "", "")),
        ("A family by prefix (fill in its prices)", p("claude-sonnet-*", "", "", "", "")),
        ("Local models are free", p("qwen*", "0", "0", "", "")),
    ]
}

const BUDGET_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. Automations per day", kind: FieldKind::Line },
    Field { key: "applies_to", label: "Applies to", placeholder: "everything, or labels, e.g. automation:", kind: FieldKind::Labels },
    Field { key: "period", label: "Period", placeholder: "", kind: FieldKind::Choice(&["day", "week", "month"]) },
    Field { key: "limit", label: "Limit (USD)", placeholder: "e.g. 5", kind: FieldKind::Mono },
    Field { key: "action", label: "When used up", placeholder: "", kind: FieldKind::Choice(&["notify", "block"]) },
];

fn budget_examples() -> Vec<(&'static str, serde_json::Value)> {
    let b = |name: &str, labels: &[&str], period: &str, limit: &str, action: &str| {
        let mut v = item(&[("name", name), ("period", period), ("limit", limit), ("action", action)]);
        v["applies_to"] = serde_json::json!(labels);
        v
    };
    vec![
        ("Empty", b("", &[], "day", "", "notify")),
        ("Automations: $5 a day, then stop", b("Automations per day", &["automation:"], "day", "5", "block")),
        ("Everything: tell me past $100 a month", b("Monthly total", &[], "month", "100", "notify")),
        ("A client: $50 a week", b("Acme per week", &["client:acme"], "week", "50", "block")),
    ]
}

const FOLDER_FIELDS: &[Field] = &[
    Field { key: "path", label: "Folder", placeholder: "e.g. ~/Documents/Papers (on its worker)", kind: FieldKind::Mono },
    Field { key: "worker", label: "Worker", placeholder: "its name; empty: the worker on the head's machine", kind: FieldKind::Mono },
    Field { key: "labels", label: "Labels", placeholder: "e.g. research", kind: FieldKind::Labels },
];

fn folder_examples() -> Vec<(&'static str, serde_json::Value)> {
    let f = |path: &str, labels: &[&str]| {
        let mut v = item(&[("path", path)]);
        v["labels"] = serde_json::json!(labels);
        v
    };
    vec![("Empty", f("", &[])), ("Research papers", f("~/Documents/Papers", &["research"])), ("Notes", f("~/Documents/Notes", &[]))]
}

const SCOPE_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. Mail sessions see email", kind: FieldKind::Line },
    Field { key: "applies_to", label: "Sessions with labels", placeholder: "e.g. mail", kind: FieldKind::Labels },
    Field { key: "kinds", label: "May also see", placeholder: "email, photo", kind: FieldKind::Labels },
];

fn scope_examples() -> Vec<(&'static str, serde_json::Value)> {
    let r = |name: &str, labels: &[&str], kinds: &[&str]| {
        let mut v = item(&[("name", name)]);
        v["applies_to"] = serde_json::json!(labels);
        v["kinds"] = serde_json::json!(kinds);
        v
    };
    vec![
        ("Empty", r("", &[], &[])),
        ("Mail sessions see email", r("Mail sessions see email", &["mail"], &["email"])),
        ("Photo sessions see photos", r("Photo sessions see photos", &["photos"], &["photo"])),
    ]
}

const CHANNEL_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. phone", kind: FieldKind::Line },
    Field {
        key: "kind",
        label: "Kind",
        placeholder: "",
        kind: FieldKind::Choice(&["push", "ntfy", "slack", "discord", "webhook", "email"]),
    },
    Field {
        key: "url",
        label: "URL (email: SMTP server)",
        placeholder: "https://ntfy.sh/your-topic, a webhook URL, or smtp.example.com:587",
        kind: FieldKind::Mono,
    },
    Field {
        key: "secret",
        label: "Token or password (a secret's name)",
        placeholder: "none; or e.g. NTFY_TOKEN, SMTP_PASSWORD",
        kind: FieldKind::Mono,
    },
    Field { key: "user", label: "Email: user (and sender)", placeholder: "only for email: you@example.com", kind: FieldKind::Mono },
    Field { key: "to", label: "Email: to", placeholder: "only for email: you@example.com", kind: FieldKind::Mono },
    Field { key: "events", label: "Events", placeholder: "approval, failed, notice, automation, budget", kind: FieldKind::Labels },
    Field {
        key: "applies_to",
        label: "Applies to",
        placeholder: "every session, or labels, e.g. env:prod, automation:",
        kind: FieldKind::Labels,
    },
];

fn channel_examples() -> Vec<(&'static str, serde_json::Value)> {
    let c = |name: &str, kind: &str, url: &str, secret: &str, events: &[&str], labels: &[&str]| {
        let mut v = item(&[("name", name), ("kind", kind), ("url", url), ("secret", secret), ("user", ""), ("to", "")]);
        v["events"] = serde_json::json!(events);
        v["applies_to"] = serde_json::json!(labels);
        v
    };
    let mut email = c("email", "email", "smtp.gmail.com:587", "SMTP_PASSWORD", &["failed", "automation", "budget"], &[]);
    email["user"] = "you@gmail.com".into();
    email["to"] = "you@gmail.com".into();
    vec![
        ("Empty", c("", "ntfy", "", "", &[], &[])),
        ("This browser and phone (web push): approvals and problems", c("devices", "push", "", "", &[], &[])),
        ("Phone (ntfy): approvals and problems", c("phone", "ntfy", "https://ntfy.sh/pick-a-long-random-topic", "", &[], &[])),
        (
            "Slack: automation results",
            c("slack", "slack", "https://hooks.slack.com/services/…", "", &["finished", "failed", "notice"], &["automation:"]),
        ),
        (
            "Discord: everything on prod",
            c(
                "discord",
                "discord",
                "https://discord.com/api/webhooks/…",
                "",
                &["approval", "failed", "finished", "notice", "output"],
                &["env:prod"],
            ),
        ),
        ("Email: failures and budgets", email),
        ("Webhook (JSON) for your own tools", c("hook", "webhook", "https://example.com/carbon6", "HOOK_TOKEN", &[], &[])),
    ]
}

#[component]
fn NotifyExtras() -> impl IntoView {
    let url = RwSignal::new(String::new());
    let loaded = crate::resources::setting("public_url");
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            url.set(v["url"].as_str().unwrap_or_default().to_owned());
        }
    });
    let channels = crate::resources::setting("channels");
    let test_name = RwSignal::new(String::new());
    let status = RwSignal::new(None::<Result<String, String>>);
    let save = move |_| {
        let v = serde_json::json!({"url": url.get_untracked()});
        spawn_local(async move {
            status.set(Some(api::put_setting("public_url", v).await.map(|_| "Saved.".to_owned())));
        });
    };
    let test = move |_| {
        let name = test_name.get_untracked();
        if name.is_empty() {
            status.set(Some(Err("Save a channel, then pick it to test".into())));
            return;
        }
        status.set(Some(Ok("Sending…".into())));
        spawn_local(async move {
            status.set(Some(api::test_channel(name.clone()).await.map(|_| format!("Sent a test to {name}."))));
        });
    };
    view! {
        <section class="space-y-2 rounded-lg border border-zinc-200 p-4 text-sm dark:border-zinc-800">
            <label class="block space-y-0.5">
                <span class="text-xs text-muted">"Links in notifications open"</span>
                <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="https://head.example:7700 (set when you first save a channel)"
                    prop:value=move || url.get() on:input=move |ev| url.set(event_target_value(&ev)) />
            </label>
            <p class="text-xs text-muted">"The address your phone or other devices reach this head at. Approval links work there without signing in, for an hour."</p>
            <div class="flex flex-wrap items-center justify-end gap-2">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON_QUIET on:click=save>"Save address"</button>
                <select class=format!("{INPUT} w-auto py-1") prop:value=move || test_name.get() on:change=move |ev| test_name.set(event_target_value(&ev))
                    on:focus=move |_| channels.refetch()>
                    <option value="">"Channel to test…"</option>
                    {move || channels.get().and_then(Result::ok).and_then(|v| v.as_array().cloned()).unwrap_or_default().into_iter().filter_map(|c| {
                        let n = c["name"].as_str()?.to_owned();
                        Some(view! { <option value=n.clone()>{n.clone()}</option> })
                    }).collect_view()}
                </select>
                <button class=BUTTON on:click=test>"Send a test"</button>
            </div>
        </section>
    }
}

const ROUTE_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. Ops on the cheap model", kind: FieldKind::Line },
    Field {
        key: "applies_to",
        label: "Applies to",
        placeholder: "every session, or labels, e.g. host:, template:triage",
        kind: FieldKind::Labels,
    },
    Field { key: "connection", label: "Connection", placeholder: "the session's (or your latest)", kind: FieldKind::Connection },
    Field { key: "model", label: "Model", placeholder: "e.g. claude-sonnet-5-5", kind: FieldKind::Model },
    Field { key: "effort", label: "Effort", placeholder: "the model's default; or low, medium, high, xhigh, max", kind: FieldKind::Mono },
    Field {
        key: "tools",
        label: "Tools",
        placeholder: "empty = all tools; e.g. mail_threads, mail_thread, memex_search",
        kind: FieldKind::List,
    },
    Field {
        key: "subagent_connection",
        label: "Subagent connection",
        placeholder: "the session's (not Claude Code: carbon6 runs subagents itself)",
        kind: FieldKind::Connection,
    },
    Field {
        key: "subagent_model",
        label: "Subagent model",
        placeholder: "the session's; or e.g. claude-haiku-4-5",
        kind: FieldKind::Model,
    },
    Field { key: "subagent_effort", label: "Subagent effort", placeholder: "the model's default; or low … max", kind: FieldKind::Mono },
];

fn route_examples() -> Vec<(&'static str, serde_json::Value)> {
    let r = |name: &str, labels: &[&str], model: &str, effort: &str, sub: &str| {
        let mut v = item(&[("name", name), ("connection", ""), ("model", model), ("effort", effort), ("subagent_model", sub)]);
        v["applies_to"] = serde_json::json!(labels);
        v
    };
    vec![
        ("Empty", r("", &[], "", "", "")),
        ("Default: Opus, Haiku subagents", r("Default", &[], "claude-opus-5-5", "", "claude-haiku-4-5")),
        ("Remote hosts on a fast model", r("Ops over SSH", &["host:"], "claude-sonnet-5-5", "low", "")),
        ("Research at high effort", r("Research", &["research"], "claude-opus-5-5", "high", "claude-sonnet-5-5")),
        ("A template on a local model", r("Triage locally", &["template:triage"], "qwen3.6:27b", "", "")),
        ("Suggested next messages on a small model", r("Suggestions", &["task:suggest"], "claude-haiku-4-5", "", "")),
        ("Session names on a small model", r("Names", &["task:name"], "claude-haiku-4-5", "", "")),
        ("Catch-up cards on a small model", r("Catch-up", &["task:catchup"], "claude-haiku-4-5", "", "")),
    ]
}

const HOST_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. web1", kind: FieldKind::Mono },
    Field { key: "target", label: "SSH target", placeholder: "user@host[:port] or an ssh_config alias", kind: FieldKind::Mono },
    Field { key: "worker", label: "Through worker", placeholder: "any online worker", kind: FieldKind::Mono },
    Field { key: "check_every", label: "Check every (minutes)", placeholder: "only when asked", kind: FieldKind::Mono },
    Field { key: "labels", label: "Labels", placeholder: "e.g. role:web, env:prod", kind: FieldKind::Labels },
    Field { key: "description", label: "Description", placeholder: "what it is", kind: FieldKind::Line },
];

fn host_examples() -> Vec<(&'static str, serde_json::Value)> {
    let h = |name: &str, target: &str, labels: &[&str], every: &str, description: &str| {
        let mut v = item(&[("name", name), ("target", target), ("worker", ""), ("check_every", every), ("description", description)]);
        v["labels"] = serde_json::json!(labels);
        v
    };
    vec![
        ("Empty", h("", "", &[], "", "")),
        (
            "A production web server, checked every 15 minutes",
            h("web1", "deploy@web1.example.com", &["role:web", "env:prod"], "15", "nginx + app"),
        ),
        ("A database server", h("db1", "admin@db1.example.com", &["role:db", "env:prod"], "15", "Postgres primary")),
        ("A home lab box (ssh_config alias)", h("nas", "nas", &["env:home"], "", "")),
    ]
}

const TEMPLATE_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. disk-check", kind: FieldKind::Mono },
    Field { key: "description", label: "Description", placeholder: "what it is for", kind: FieldKind::Line },
    Field { key: "workers", label: "Workers", placeholder: "the online one; or names; * for every online worker", kind: FieldKind::Labels },
    Field { key: "ssh", label: "SSH hosts", placeholder: "none; or user@host, … (one session each)", kind: FieldKind::Labels },
    Field {
        key: "hosts",
        label: "Hosts by label",
        placeholder: "none; or e.g. role:web, env:prod (or * for all); one session each",
        kind: FieldKind::Labels,
    },
    Field { key: "cwd", label: "Folder", placeholder: "scratch workspace (or home on SSH hosts)", kind: FieldKind::Mono },
    Field { key: "title", label: "Title", placeholder: "the template's name (or the subagent's task)", kind: FieldKind::Line },
    Field { key: "connection", label: "Connection", placeholder: "by routing rules", kind: FieldKind::Connection },
    Field { key: "model", label: "Model", placeholder: "by routing rules (Settings → Model routing)", kind: FieldKind::Model },
    Field { key: "effort", label: "Effort", placeholder: "", kind: FieldKind::Choice(&["", "low", "medium", "high", "xhigh", "max"]) },
    Field { key: "labels", label: "Labels", placeholder: "e.g. ops, daily", kind: FieldKind::Labels },
    Field {
        key: "pick",
        label: "Pick one worker",
        placeholder: "One session, on the least busy online worker of Workers and Worker labels (both empty: any worker)",
        kind: FieldKind::Check,
    },
    Field {
        key: "worker_labels",
        label: "Worker labels",
        placeholder: "with Pick one: workers with any of these labels (set on the Machines page)",
        kind: FieldKind::Labels,
    },
    Field {
        key: "worktree",
        label: "New git worktree",
        placeholder: "Each session works in a new worktree of the folder, made as below (by default on a new c6/… branch from HEAD)",
        kind: FieldKind::Check,
    },
    Field {
        key: "worktree_options.branch",
        label: "Branch",
        placeholder: "c6/{{id}}; {{name}} is the work's title in snake_case, e.g. me/{{name}}",
        kind: FieldKind::Mono,
    },
    Field { key: "worktree_options.base", label: "Base", placeholder: "HEAD; or a branch, e.g. origin/main", kind: FieldKind::Mono },
    Field {
        key: "worktree_options.fetch",
        label: "Fetch the base first",
        placeholder: "git fetch its remote before branching, so the branch starts from the latest",
        kind: FieldKind::Check,
    },
    Field {
        key: "worktree_options.track",
        label: "Track the base",
        placeholder: "The new branch tracks the base (off: --no-track)",
        kind: FieldKind::Check,
    },
    Field {
        key: "worktree_options.cleanup",
        label: "When the work ends",
        placeholder: "Keep the worktree (off)",
        kind: FieldKind::Choice(&["", "ask", "auto"]),
    },
    Field {
        key: "worktree_options.setup",
        label: "Setup commands",
        placeholder: "one per line, run in the new worktree before the first turn; e.g. git submodule update --init --recursive",
        kind: FieldKind::Lines,
    },
    Field {
        key: "agents",
        label: "Agents may start it",
        placeholder: "Sessions' agents may start it as a remote subagent (Task with template), on the workers, hosts or SSH targets it names; ticking it is your permission",
        kind: FieldKind::Check,
    },
    Field {
        key: "prompt",
        label: "Prompt",
        placeholder: "Check {{target}} for … {{input}}  (for agents: standing instructions; the task fills {{input}}, or follows)",
        kind: FieldKind::Text,
    },
];

fn template_examples() -> Vec<(&'static str, serde_json::Value)> {
    let t = |pairs: &[(&str, &str)], lists: &[(&str, &[&str])]| {
        let mut v = item(pairs);
        for (k, l) in lists {
            v[*k] = serde_json::json!(l);
        }
        v
    };
    vec![
        ("Empty", item(&[("name", ""), ("prompt", "")])),
        (
            "Health check across hosts",
            t(
                &[
                    ("name", "health-check"),
                    ("description", "Disk, memory, failed services and pending updates on each host"),
                    (
                        "prompt",
                        "Check the health of {{target}}: disk usage (flag anything over 85%), memory, load, failed systemd services, and pending security updates. Do not change anything. Start your reply with OK if all is well, otherwise with ATTENTION and what needs doing.",
                    ),
                ],
                &[("ssh", &["admin@host1", "admin@host2"]), ("labels", &["ops"])],
            ),
        ),
        (
            "Update packages on every worker",
            t(
                &[
                    ("name", "update-workers"),
                    (
                        "prompt",
                        "Update the system packages on this machine ({{target}}) with its package manager, non-interactively. Report what was upgraded and whether a reboot is needed; do not reboot.",
                    ),
                ],
                &[("workers", &["*"]), ("labels", &["ops"])],
            ),
        ),
        ("Dev work in its own worktree, on the least busy dev worker", {
            let mut v = t(
                &[
                    ("name", "dev"),
                    ("description", "A worktree per piece of work, from the latest main line"),
                    ("cwd", "~/src/app"),
                    ("prompt", "Work on this in the worktree you are in, on its branch."),
                ],
                &[("worker_labels", &["dev"])],
            );
            v["pick"] = serde_json::json!(true);
            v["worktree"] = serde_json::json!(true);
            v["worktree_options"] = serde_json::json!({
                "branch": "me/{{name}}", "base": "origin/main", "fetch": true, "cleanup": "ask",
                "setup": ["git submodule update --init --recursive"],
            });
            v
        }),
        (
            "Research digest",
            t(
                &[
                    ("name", "digest"),
                    ("description", "A short digest of news on a topic"),
                    (
                        "prompt",
                        "Research what happened in the last week on: {{input}}. Search the web, read the best sources, and write digest.md: five bullet points with links, newest first, then a one-paragraph summary. Publish it.",
                    ),
                ],
                &[("labels", &["research"])],
            ),
        ),
    ]
}

const SKILL_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. release", kind: FieldKind::Mono },
    Field { key: "description", label: "When to use it", placeholder: "the agent reads this to decide to load it", kind: FieldKind::Line },
    Field {
        key: "applies_to",
        label: "Applies to",
        placeholder: "everywhere, or labels: e.g. repo:github.com/me/app, client:acme",
        kind: FieldKind::Labels,
    },
    Field { key: "body", label: "Instructions", placeholder: "1. …", kind: FieldKind::Text },
];

fn item(pairs: &[(&str, &str)]) -> serde_json::Value {
    let mut m = serde_json::Map::new();
    for (k, v) in pairs {
        m.insert((*k).into(), serde_json::Value::String((*v).into()));
    }
    m.insert("enabled".into(), serde_json::Value::Bool(true));
    serde_json::Value::Object(m)
}

fn command_examples() -> Vec<(&'static str, serde_json::Value)> {
    vec![
        ("Empty", item(&[("name", ""), ("body", "")])),
        (
            "Fix a GitHub issue",
            item(&[
                ("name", "fix-issue"),
                ("description", "Fix a GitHub issue"),
                ("argument_hint", "<issue number>"),
                ("body", "Fix GitHub issue #$1.\n\n!`gh issue view $1`\n\nFind the cause, fix it, add a test, and run the tests."),
            ]),
        ),
        (
            "Write a commit message",
            item(&[
                ("name", "commit-message"),
                ("description", "Write a commit message for the staged changes"),
                ("body", "Write a commit message for these staged changes: a short summary line, then why.\n\n!`git diff --staged`"),
            ]),
        ),
        (
            "Explain code",
            item(&[
                ("name", "explain"),
                ("description", "Explain a file or function"),
                ("argument_hint", "<file or symbol>"),
                ("body", "Explain how $ARGUMENTS works: its purpose, the main flow, and anything surprising. Read the code first."),
            ]),
        ),
    ]
}

fn agent_examples() -> Vec<(&'static str, serde_json::Value)> {
    vec![
        ("Empty", item(&[("name", ""), ("prompt", "")])),
        (
            "Code reviewer",
            item(&[
                ("name", "code-reviewer"),
                ("description", "Reviews changes for bugs, security problems and missing tests. Use after writing code."),
                ("tools", "Read, Grep, Glob, Bash"),
                (
                    "prompt",
                    "You are a careful code reviewer. Read the changes (git diff) and enough surrounding code to be sure. Report real problems only, most severe first, each with file, line, what goes wrong and a fix. Do not edit files.",
                ),
            ]),
        ),
        (
            "Test runner",
            item(&[
                ("name", "test-runner"),
                ("description", "Runs the tests and fixes failures. Use when tests need running or are failing."),
                ("tools", "Bash, Read, Edit, Grep, Glob"),
                (
                    "prompt",
                    "Run the project's tests. For each failure, find the cause and fix the code (not the test, unless the test is wrong). Report what failed and what you changed.",
                ),
            ]),
        ),
        (
            "Researcher",
            item(&[
                ("name", "researcher"),
                ("description", "Answers questions about the codebase or the web without changing anything."),
                ("tools", "Read, Grep, Glob, WebFetch"),
                (
                    "prompt",
                    "Investigate the question thoroughly and report what you found, with file paths and links. Do not change anything.",
                ),
            ]),
        ),
    ]
}

fn skill_examples() -> Vec<(&'static str, serde_json::Value)> {
    vec![
        ("Empty", item(&[("name", ""), ("body", "")])),
        (
            "Cut a release",
            item(&[
                ("name", "release"),
                ("description", "How to cut a release of this project"),
                ("body", "1. Update CHANGELOG.md.\n2. Bump the version.\n3. Tag vX.Y.Z and push the tag."),
            ]),
        ),
        (
            "Slide deck (HTML)",
            item(&[
                ("name", "slide-deck"),
                ("description", "Making a slide deck or presentation"),
                (
                    "body",
                    "Make the deck as ONE self-contained HTML file (deck.html): no external scripts, fonts or images, so it works offline and in a sandbox (embed images as data: URLs or inline SVG).\n\n\
                     - Each slide is a <section> sized 16:9 (e.g. 1280x720), centered, one idea per slide: a title and at most 5 short bullets, or one chart or diagram.\n\
                     - A clean theme with CSS variables, large type (title 48px, body 28px), generous spacing, consistent accent colour.\n\
                     - Navigation: arrow keys and space move between slides, a slide counter in a corner, the URL hash tracks the slide.\n\
                     - Printing: @media print puts each slide on its own landscape page, so Print → Save as PDF gives a PDF deck.\n\
                     - Start with a title slide, end with a summary or next steps; put details in speaker notes (<aside class=notes>, hidden).\n\n\
                     Check it renders (the HTML is valid and every slide fits), then publish it with the publish tool, titled after the talk. On changes, edit the same file and publish again.",
                ),
            ]),
        ),
        (
            "Research report",
            item(&[
                ("name", "research-report"),
                ("description", "Researching a topic and writing up the findings"),
                (
                    "body",
                    "1. Restate the question and what a good answer needs; split it into 3-6 sub-questions.\n\
                     2. For each, search the web (several phrasings), read the most promising primary sources with the fetch tool, and note facts with their URLs. For independent sub-questions, use background subagents.\n\
                     3. Cross-check important claims in at least two sources; note disagreements and dates.\n\
                     4. Write report.md: a summary up front (the answer in a few sentences), then a section per sub-question, numbered citations [1] after the claims they support, and a Sources list (title, URL, date) at the end. Say plainly what is uncertain.\n\
                     5. Publish report.md with the publish tool.",
                ),
            ]),
        ),
    ]
}

/// A list setting (commands, agents, skills) edited item by item and saved
/// to the head, which checks it. `realm`: in the console, whose own list
/// it edits (root's, or one realm's); else this page's.
/// Keep the typed editor behind one shared view boundary rather than
/// expanding its render state into every settings section that uses it.
#[component]
fn ListSetting(
    name: &'static str,
    title: &'static str,
    noun: &'static str,
    help: &'static str,
    fields: &'static [Field],
    examples: fn() -> Vec<(&'static str, serde_json::Value)>,
    #[prop(optional)] realm: Option<RwSignal<String>>,
) -> AnyView {
    let rows = RwSignal::new(Vec::<(u64, RwSignal<serde_json::Map<String, serde_json::Value>>)>::new());
    let next = StoredValue::new(0u64);
    let add = move |v: serde_json::Value| {
        let serde_json::Value::Object(m) = v else { return };
        let id = next.get_value();
        next.set_value(id + 1);
        rows.update(|r| r.push((id, RwSignal::new(m))));
    };
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let loaded = crate::resources::local(move || {
        let chosen = realm.map(|r| r.get());
        async move {
            match chosen {
                Some(r) => api::get_setting_in(name, r).await,
                None => api::get_setting(name).await,
            }
        }
    });
    Effect::new(move || {
        if let Some(Ok(serde_json::Value::Array(items))) = loaded.get() {
            rows.set(Vec::new());
            for v in items {
                add(v);
            }
        }
    });
    let save = move |_| {
        let items: Vec<serde_json::Value> =
            rows.get_untracked().iter().map(|(_, m)| serde_json::Value::Object(m.get_untracked())).collect();
        let chosen = realm.map(|r| r.get_untracked());
        spawn_local(async move {
            let value = serde_json::Value::Array(items);
            let r = match chosen {
                Some(r) => api::put_setting_in(name, r, value).await,
                None => api::put_setting(name, value).await,
            };
            status.set(Some(r.map(|_| "Saved.")));
        });
    };
    let picked = RwSignal::new(String::new());
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">{title}</h2>
                <p class="text-sm text-muted">{help}</p>
            </div>
            <Inherited name realm />
            <div class="space-y-3">
                <For each=move || rows.get() key=|(id, _)| *id let:row>
                    <ListItem item=row.1 fields on_remove=move || rows.update(|r| r.retain(|(id, _)| *id != row.0)) />
                </For>
                {move || rows.with(Vec::is_empty).then(|| view! { <p class="text-sm text-muted">{format!("No {noun}s.")}</p> })}
            </div>
            <div class="flex flex-wrap items-center justify-between gap-3">
                <select class=format!("{INPUT} w-auto!") prop:value=move || picked.get()
                    on:change=move |ev| {
                        let label = event_target_value(&ev);
                        if let Some((_, v)) = examples().into_iter().find(|(l, _)| *l == label) {
                            add(v);
                        }
                        picked.set(String::new());
                    }>
                    <option value="">{format!("Add {} {noun}…", if noun.starts_with(['a', 'e', 'i', 'o', 'u']) { "an" } else { "a" })}</option>
                    {examples().into_iter().map(|(l, _)| view! { <option value=l>{l}</option> }).collect_view()}
                </select>
                <div class="flex items-center gap-3">
                    {move || status.get().map(|r| match r {
                        Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                        Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                    })}
                    <button class=BUTTON on:click=save>"Save"</button>
                </div>
            </div>
        </section>
    }
    .into_any()
}

/// An item's field: `a.b` is field b of the object in a.
fn field_value<'a>(m: &'a serde_json::Map<String, serde_json::Value>, k: &str) -> Option<&'a serde_json::Value> {
    match k.split_once('.') {
        Some((a, b)) => m.get(a)?.get(b),
        None => m.get(k),
    }
}

fn set_field(m: &mut serde_json::Map<String, serde_json::Value>, k: &str, v: serde_json::Value) {
    match k.split_once('.') {
        Some((a, b)) => {
            let o = m.entry(a.to_owned()).or_insert_with(|| serde_json::json!({}));
            if !o.is_object() {
                *o = serde_json::json!({});
            }
            o[b] = v;
        }
        None => {
            m.insert(k.into(), v);
        }
    }
}

#[component]
fn ListItem(
    item: RwSignal<serde_json::Map<String, serde_json::Value>>,
    fields: &'static [Field],
    on_remove: impl Fn() + Copy + Send + Sync + 'static,
) -> impl IntoView {
    // Labels fields hold lists, shown as comma-separated text.
    let get = move |k: &'static str| {
        let json = fields.iter().any(|f| f.key == k && f.kind == FieldKind::Json);
        let lines = fields.iter().any(|f| f.key == k && f.kind == FieldKind::Lines);
        move || {
            item.with(|m| match field_value(m, k) {
                Some(v) if json => serde_json::to_string_pretty(v).unwrap_or_default(),
                Some(serde_json::Value::Array(a)) if lines => a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join("\n"),
                Some(serde_json::Value::Array(a)) => a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join(", "),
                Some(serde_json::Value::Number(n)) => n.to_string(),
                Some(v) => v.as_str().unwrap_or("").to_owned(),
                None => String::new(),
            })
        }
    };
    let set = move |k: &'static str, v: String| {
        let labels = fields.iter().any(|f| f.key == k && f.kind == FieldKind::Labels);
        let list = fields.iter().any(|f| f.key == k && f.kind == FieldKind::List);
        let json = fields.iter().any(|f| f.key == k && f.kind == FieldKind::Json);
        let lines = fields.iter().any(|f| f.key == k && f.kind == FieldKind::Lines);
        item.update(|m| {
            let value = if lines {
                serde_json::Value::Array(
                    v.lines()
                        .map(str::trim_end)
                        .filter(|l| !l.trim().is_empty())
                        .map(|l| serde_json::Value::String(l.to_owned()))
                        .collect(),
                )
            } else if json {
                // Kept as text until it parses (the head then says what is wrong).
                serde_json::from_str(&v).unwrap_or(serde_json::Value::String(v))
            } else if labels {
                serde_json::Value::Array(c6_api::labels::parse_labels(&v).into_iter().map(serde_json::Value::String).collect())
            } else if list {
                serde_json::Value::Array(
                    v.split(',').map(str::trim).filter(|s| !s.is_empty()).map(|s| serde_json::Value::String(s.to_owned())).collect(),
                )
            } else {
                serde_json::Value::String(v)
            };
            set_field(m, k, value);
        })
    };
    let enabled = move || item.with(|m| m.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true));
    let (first, rest) = fields.split_first().expect("a name field");
    let lines: Vec<&'static Field> =
        rest.iter().filter(|f| !matches!(f.kind, FieldKind::Text | FieldKind::Json | FieldKind::Lines)).collect();
    let texts: Vec<&'static Field> =
        rest.iter().filter(|f| matches!(f.kind, FieldKind::Text | FieldKind::Json | FieldKind::Lines)).collect();
    let input_class = |f: &Field| {
        format!(
            "{INPUT} py-1 {}",
            if matches!(f.kind, FieldKind::Mono | FieldKind::Labels | FieldKind::List | FieldKind::Model) {
                "font-mono text-xs"
            } else {
                "text-sm"
            }
        )
    };
    let connections = crate::resources::connections();
    view! {
        <div class=move || format!("space-y-2 rounded-md border border-zinc-200 p-3 dark:border-zinc-800 {}", if enabled() { "" } else { "opacity-60" })>
            <div class="flex items-center gap-2">
                <input type="checkbox" class=crate::components::CHECKBOX title="Enabled" prop:checked=enabled
                    on:change=move |ev| item.update(|m| { m.insert("enabled".into(), serde_json::Value::Bool(event_target_checked(&ev))); }) />
                <input class=format!("{} w-auto! min-w-0 flex-1", input_class(first)) placeholder=first.placeholder prop:value=get(first.key)
                    on:input=move |ev| set(first.key, event_target_value(&ev)) />
                <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| on_remove()>"Remove"</button>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                {lines.into_iter().map(|f| if f.kind == FieldKind::Check {
                    let checked = move || item.with(|m| field_value(m, f.key).and_then(|v| v.as_bool()).unwrap_or(false));
                    view! {
                        <label class="flex items-start gap-2 text-sm @lg/settings:col-span-2" title=f.placeholder>
                            <input type="checkbox" class=crate::components::CHECKBOX class:mt-1=true prop:checked=checked
                                on:change=move |ev| item.update(|m| set_field(m, f.key, serde_json::Value::Bool(event_target_checked(&ev)))) />
                            <span>{f.label}<span class="block text-xs text-muted">{f.placeholder}</span></span>
                        </label>
                    }.into_any()
                } else if let FieldKind::Choice(options) = f.kind {
                    view! {
                        <label class="space-y-0.5">
                            <span class="text-xs text-muted">{f.label}</span>
                            <select class=format!("{INPUT} py-1 text-sm") prop:value=get(f.key) on:change=move |ev| set(f.key, event_target_value(&ev))>
                                {options.iter().map(|o| view! { <option value=*o>{if o.is_empty() { f.placeholder } else { *o }}</option> }).collect_view()}
                            </select>
                        </label>
                    }.into_any()
                } else if f.kind == FieldKind::Connection {
                    view! {
                        <label class="space-y-0.5">
                            <span class="text-xs text-muted">{f.label}</span>
                            <select class=format!("{INPUT} py-1 text-sm") prop:value=get(f.key) on:change=move |ev| set(f.key, event_target_value(&ev))>
                                <option value="">{format!("Default: {}", f.placeholder)}</option>
                                {move || {
                                    let all = connections.get().and_then(Result::ok).unwrap_or_default();
                                    // A connection named here that no longer exists stays shown.
                                    let current = get(f.key)();
                                    let gone = (!current.is_empty() && !all.iter().any(|c| c.name == current || c.id == current)).then_some(current);
                                    all.into_iter().map(|c| c.name).chain(gone).map(|n| view! { <option value=n.clone()>{n.clone()}</option> }).collect_view()
                                }}
                            </select>
                        </label>
                    }.into_any()
                } else if f.kind == FieldKind::Model {
                    // The subagent model lists its own connection's models, once one is picked.
                    let connection = Signal::derive(move || {
                        item.with(|m| {
                            let s = |k: &str| m.get(k).and_then(|v| v.as_str()).unwrap_or("").to_owned();
                            let sub = s("subagent_connection");
                            if f.key == "subagent_model" && !sub.is_empty() { sub } else { s("connection") }
                        })
                    });
                    view! {
                        <label class="space-y-0.5">
                            <span class="text-xs text-muted">{f.label}</span>
                            <ModelInput connection value=Signal::derive(get(f.key)) on_set=move |v| set(f.key, v) class=input_class(f) placeholder=f.placeholder />
                        </label>
                    }.into_any()
                } else if matches!(f.kind, FieldKind::Labels | FieldKind::List) {
                    // Parsed when you leave the field, so typing is not reformatted.
                    view! {
                        <label class="space-y-0.5 @lg/settings:col-span-2">
                            <span class="text-xs text-muted">{f.label}</span>
                            <input class=input_class(f) placeholder=f.placeholder prop:value=get(f.key)
                                title=if f.kind == FieldKind::Labels { "Sessions with all of these labels: yours, or worker:, repo:, folder: (a path prefix) and model:" } else { "Comma-separated tool names, in any profile's naming; empty: all tools" }
                                on:change=move |ev| set(f.key, event_target_value(&ev)) />
                        </label>
                    }.into_any()
                } else {
                    view! {
                        <label class="space-y-0.5">
                            <span class="text-xs text-muted">{f.label}</span>
                            <input class=input_class(f) placeholder=f.placeholder prop:value=get(f.key) on:input=move |ev| set(f.key, event_target_value(&ev)) />
                        </label>
                    }.into_any()
                }).collect_view()}
            </div>
            {texts.into_iter().map(|f| view! {
                <label class="block space-y-0.5">
                    <span class="text-xs text-muted">{f.label}</span>
                    <textarea class=format!("{INPUT} min-h-24 font-mono text-xs") placeholder=f.placeholder prop:value=get(f.key)
                        on:input=move |ev| set(f.key, event_target_value(&ev))></textarea>
                </label>
            }).collect_view()}
        </div>
    }
}

/// Settings: secrets, as environment variables for sessions' commands.
/// Values are write-only.
#[component]
fn SecretsSetting() -> impl IntoView {
    let list = LocalResource::new(move || {
        api::realm().track();
        api::secrets()
    });
    let name = RwSignal::new(String::new());
    let value = RwSignal::new(String::new());
    let description = RwSignal::new(String::new());
    let applies = RwSignal::new(String::new());
    // Editing an existing secret (its value can be left blank to keep it).
    let editing = RwSignal::new(false);
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let reset = move || {
        name.set(String::new());
        value.set(String::new());
        description.set(String::new());
        applies.set(String::new());
        editing.set(false);
    };
    let save = move |_| {
        let n = name.get_untracked().trim().to_owned();
        let req = c6_api::PutSecret {
            value: Some(value.get_untracked()).filter(|v| !v.is_empty()),
            description: description.get_untracked(),
            applies_to: c6_api::labels::parse_labels(&applies.get_untracked()),
        };
        spawn_local(async move {
            match api::put_secret(n, req).await {
                Ok(()) => {
                    status.set(Some(Ok("Saved. Sessions get it from their next turn.")));
                    reset();
                    list.refetch();
                }
                Err(e) => status.set(Some(Err(e))),
            }
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Secrets"</h2>
                <p class="text-sm text-muted">
                    "API keys, tokens and passwords for the agent's shell commands. Each is an environment variable (e.g. $GITHUB_TOKEN) in the sessions it applies to. Prompts list names and descriptions; command output uses best-effort literal-value redaction ([secret:NAME]). This is not isolation from an agent that can use the credentials. Values stay encrypted on the head and can't be read back here, only replaced."
                </p>
                <p class="text-sm text-muted">{move || {
                    let r = api::realm().get();
                    if r.is_empty() {
                        "Every realm's secrets. Pick a realm in the header to set one there (new ones here go to home); root's are every realm's that has none of its own by that name.".to_owned()
                    } else {
                        format!("Realm {r}'s secrets, and root's it uses. Setting one here sets {r}'s own (the same name can hold another value in each realm).")
                    }
                }}</p>
            </div>
            <div class="divide-y divide-zinc-200 dark:divide-zinc-800">
                {move || list.get().map(|r| match r {
                    Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                    Ok(v) if v.is_empty() => view! { <p class="py-2 text-sm text-muted">"No secrets."</p> }.into_any(),
                    Ok(v) => v.into_iter().map(|s| {
                        let (edit, del, del_realm) = (s.clone(), s.name.clone(), s.realm.clone());
                        let looking = api::realm().get_untracked();
                        let inherited = !looking.is_empty() && s.realm != looking;
                        let whose = if looking.is_empty() || inherited { s.realm.clone() } else { String::new() };
                        view! {
                            <div class="flex flex-wrap items-center gap-2 py-2 text-sm">
                                <span class="font-mono">{format!("${}", s.name)}</span>
                                {(!whose.is_empty()).then(|| view! {
                                    <span class="rounded bg-zinc-100 px-1.5 text-xs text-zinc-600 dark:bg-zinc-800 dark:text-zinc-400">
                                        {if inherited { format!("from {whose}") } else { whose.clone() }}
                                    </span>
                                })}
                                <span class="min-w-0 flex-1 truncate text-muted">{s.description.clone()}</span>
                                {s.applies_to.iter().cloned().map(|l| view! { <crate::labels::LabelChip label=l auto=true stay=true /> }).collect_view()}
                                <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| {
                                    name.set(edit.name.clone());
                                    description.set(edit.description.clone());
                                    applies.set(edit.applies_to.join(", "));
                                    value.set(String::new());
                                    editing.set(true);
                                }>"Edit"</button>
                                {(!inherited).then(|| view! { <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| {
                                    let (n, r) = (del.clone(), del_realm.clone());
                                    spawn_local(async move {
                                        match api::delete_secret(n, r).await {
                                            Ok(()) => list.refetch(),
                                            Err(e) => status.set(Some(Err(e))),
                                        }
                                    });
                                }>"Delete"</button> })}
                            </div>
                        }
                    }).collect_view().into_any(),
                })}
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Name"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="GITHUB_TOKEN" prop:disabled=move || editing.get()
                        prop:value=move || name.get() on:input=move |ev| name.set(event_target_value(&ev).to_ascii_uppercase()) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Value"</span>
                    <input type="password" autocomplete="off" class=format!("{INPUT} py-1 font-mono text-xs")
                        placeholder=move || if editing.get() { "leave empty to keep the current value" } else { "the secret" }
                        prop:value=move || value.get() on:input=move |ev| value.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Description (shown to the agent)"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="GitHub token with repo scope"
                        prop:value=move || description.get() on:input=move |ev| description.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Applies to"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="everywhere, or labels, e.g. repo:github.com/me/app"
                        prop:value=move || applies.get() on:input=move |ev| applies.set(event_target_value(&ev)) />
                </label>
            </div>
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                {move || editing.get().then(|| view! { <button class=BUTTON_QUIET on:click=move |_| reset()>"Cancel"</button> })}
                <button class=BUTTON on:click=save>{move || if editing.get() { "Save changes" } else { "Add secret" }}</button>
            </div>
        </section>
    }
}

/// Settings: how deep subagents nest and how many work at once, how often
/// notices wake a session, how long an idle Claude Code process stays up, and
/// how far messages between sessions go.
#[component]
fn SubagentLimitsSetting() -> impl IntoView {
    let setting = RwSignal::new(c6_api::SubagentLimits::default());
    let shift_status = LocalResource::new(move || {
        let _ = api::realm().get();
        api::task_shift_status()
    });
    // Reuse the shared input renderer; parse the draft values only when saving.
    let threshold_tokens = RwSignal::new(setting.with_untracked(|s| s.keep_warm.threshold_tokens.to_string()));
    let margin_seconds = RwSignal::new(setting.with_untracked(|s| s.keep_warm.margin_seconds.to_string()));
    let cap_seconds = RwSignal::new(setting.with_untracked(|s| s.keep_warm.cap_seconds.to_string()));
    let disabled_connections = RwSignal::new(String::new());
    let loaded = crate::resources::setting("subagent-limits");
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            let limits: c6_api::SubagentLimits = serde_json::from_value(v).unwrap_or_default();
            threshold_tokens.set(limits.keep_warm.threshold_tokens.to_string());
            margin_seconds.set(limits.keep_warm.margin_seconds.to_string());
            cap_seconds.set(limits.keep_warm.cap_seconds.to_string());
            disabled_connections.set(limits.keep_warm.disabled_connections.join(", "));
            setting.set(limits);
        }
    });
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let save = move |_| {
        let mut limits = setting.get_untracked();
        limits.keep_warm.threshold_tokens = threshold_tokens.get_untracked().trim().parse().unwrap_or(0);
        limits.keep_warm.margin_seconds = margin_seconds.get_untracked().trim().parse().unwrap_or(0);
        limits.keep_warm.cap_seconds = cap_seconds.get_untracked().trim().parse().unwrap_or(0);
        limits.keep_warm.disabled_connections =
            disabled_connections.get_untracked().split(',').map(str::trim).filter(|id| !id.is_empty()).map(str::to_owned).collect();
        let v = serde_json::to_value(limits).unwrap_or_default();
        spawn_local(async move {
            status.set(Some(
                api::put_setting("subagent-limits", v)
                    .await
                    .map(|_| "Saved. Running sessions take up the new agent limits and context-economy settings."),
            ));
        });
    };
    let number = |ev: &leptos::ev::Event| event_target_value(ev).trim().parse::<u32>().unwrap_or(0);
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Limits"</h2>
                <p class="text-sm text-muted">
                    "Subagents can start subagents of their own, up to a depth of 5 by default. A depth of 1 lets a session start subagents that start none. There is no default count cap on subagents working at once."
                </p>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Depth (1–8)"</span>
                    <input type="number" min="1" max="8" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.max_depth.to_string()) on:input=move |ev| setting.update(|s| s.max_depth = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Working at once per session tree (0 = no count cap)"</span>
                    <input type="number" min="0" max="64" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.max_running.to_string()) on:input=move |ev| setting.update(|s| s.max_running = number(&ev)) />
                </label>
            </div>
            <div>
                <h3 class="font-medium">"Keep the context cache warm"</h3>
                <p class="text-sm text-muted">
                    "While a session waits on its own background work, make a minimal request before its cache expires. Never runs while waiting on you. The expiry margin is at most 20% of the cache lifetime, with at least 60 seconds between requests."
                </p>
            </div>
            <label class="flex items-center gap-2 text-sm">
                <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || setting.with(|s| s.keep_warm.enabled)
                    on:change=move |ev| setting.update(|s| s.keep_warm.enabled = event_target_checked(&ev)) />
                "Keep large contexts warm during background work"
            </label>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                {connection_field("Minimum context tokens", threshold_tokens, Signal::stored(""), ConnectionInput {
                    kind: Some("number"), range: Some(("0", "")), ..Default::default()
                }, false)}
                {connection_field("Maximum expiry margin (seconds)", margin_seconds, Signal::stored(""), ConnectionInput {
                    kind: Some("number"), range: Some(("0", "")), ..Default::default()
                }, false)}
                {connection_field("Maximum keep-warm duration per wait (seconds)", cap_seconds, Signal::stored(""), ConnectionInput {
                    kind: Some("number"), range: Some(("0", "")), ..Default::default()
                }, false)}
                {connection_field("Disabled connection IDs (comma separated)", disabled_connections, Signal::stored(""), ConnectionInput::default(), false)}
            </div>
            <div>
                <h3 class="font-medium">"Context economy at task boundaries"</h3>
                <p class="text-sm text-muted">
                    "Cold resumes apply pending tool-output trimming before the first request, using the existing trim threshold and at least 20% savings. Claude Code is never restarted while its native tasks or agents run. Full history remains available to Rewind."
                </p>
            </div>
            <label class="flex items-center gap-2 text-sm">
                <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || setting.with(|s| s.keep_warm.idle_compact_enabled)
                    on:change=move |ev| setting.update(|s| s.keep_warm.idle_compact_enabled = event_target_checked(&ev)) />
                "Compact while idle on me (experimental, off by default)"
            </label>
            <p class="text-xs text-muted">
                "Uses the session's own model before its learned cache lifetime expires, only after a normally completed turn with nothing running. The margin is 20% of the lifetime, capped at 5 minutes and at least 1 minute. Uses the minimum context size above. This has not been measured; enabling it spends a model call. Edit session.idle_compact in Prompts."
            </p>
            <label class="flex items-center gap-2 text-sm">
                <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || setting.with(|s| s.keep_warm.task_shift_enabled)
                    on:change=move |ev| setting.update(|s| s.keep_warm.task_shift_enabled = event_target_checked(&ev)) />
                "Detect new tasks and offer a handover (experimental, off by default)"
            </label>
            <p class="text-xs text-muted">
                "Inactive without a Memex embedding model and a task:shift or task:suggest API routing rule. Only borderline matches use that small model. A new task can trim old tool output; only your Yes starts a fresh session. Keep context preserves everything. Edit session.task_shift and session.handover in Prompts."
            </p>
            {move || shift_status.get().map(|result| {
                let text = match result {
                    Ok(s) if s.embedding_configured && s.routing_configured => "Embedding and routing configured (session-label routing rules still apply).".to_owned(),
                    Ok(s) => format!("Task detection inactive: {}{}{}.",
                        if s.embedding_configured { "" } else { "choose a Memex embedding model" },
                        if !s.embedding_configured && !s.routing_configured { "; " } else { "" },
                        if s.routing_configured { "" } else { "add a task:shift or task:suggest API routing rule" }),
                    Err(e) => format!("Task detection configuration could not be checked: {e}"),
                };
                view! { <p class="text-xs text-muted" role="status">{text}</p> }
            })}
            <div>
                <h3 class="font-medium">"Automatic notice delivery"</h3>
                <p class="text-sm text-muted">
                    "An idle session collects task completions, subagent reports and other notices into one turn. Distinct reports can keep waking a busy session; there is no fixed turn cap."
                </p>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Quiet period (seconds)"</span>
                    <input type="number" min="1" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_quiet_seconds.to_string()) on:input=move |ev| setting.update(|s| s.notice_quiet_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Maximum time to collect a batch (seconds)"</span>
                    <input type="number" min="1" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_max_wait_seconds.to_string()) on:input=move |ev| setting.update(|s| s.notice_max_wait_seconds = number(&ev)) />
                </label>
            </div>
            <div>
                <h3 class="font-medium">"Runaway guard"</h3>
                <p class="text-sm text-muted">
                    "When the same pattern repeats without progress, the guard warns the agent first. Slowed means it is waiting longer between automatic wakes; no action is needed and notices are kept. Paused means the repetition continued despite slowing down, or an optional token cap was reached. Open the session to see why and continue."
                </p>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Repeated evidence without progress before warning"</span>
                    <input type="number" min="1" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_no_progress_limit.to_string()) on:input=move |ev| setting.update(|s| s.notice_no_progress_limit = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Repeated evidence of the same failure before warning"</span>
                    <input type="number" min="1" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_failure_relaunch_limit.to_string()) on:input=move |ev| setting.update(|s| s.notice_failure_relaunch_limit = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Backoff rounds before pausing a persistent loop (1–10)"</span>
                    <input type="number" min="1" max="10" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_loop_backoff_rounds.to_string()) on:input=move |ev| setting.update(|s| s.notice_loop_backoff_rounds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Maximum delay per backoff round (seconds)"</span>
                    <input type="number" min="1" max="3600" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_loop_backoff_max_seconds.to_string()) on:input=move |ev| setting.update(|s| s.notice_loop_backoff_max_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Hourly token cap on automatic wakes (0 = off)"</span>
                    <input type="number" min="0" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.notice_tokens_per_hour.to_string()) on:input=move |ev| setting.update(|s| s.notice_tokens_per_hour = event_target_value(&ev).trim().parse::<u64>().unwrap_or(0)) />
                </label>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Claude Code idle minutes (1–1440)"</span>
                    <input type="number" min="1" max="1440" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.claude_code_idle_minutes.to_string()) on:input=move |ev| setting.update(|s| s.claude_code_idle_minutes = number(&ev)) />
                </label>
                <label class="flex items-center gap-2 text-sm">
                    <input type="checkbox" class=crate::components::CHECKBOX
                        prop:checked=move || setting.with(|s| s.claude_code_trim_enabled)
                        on:change=move |ev| setting.update(|s| s.claude_code_trim_enabled = event_target_checked(&ev)) />
                    "Automatically trim Claude Code context"
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Claude Code trim threshold (tokens; 0 = min(200,000, half the context window))"</span>
                    <input type="number" min="0" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.claude_code_trim_at.to_string())
                        on:input=move |ev| setting.update(|s| s.claude_code_trim_at = event_target_value(&ev).trim().parse::<u64>().unwrap_or(0)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Automatic journal recovery for new sessions (seconds; disk space waits are exempt)"</span>
                    <input type="number" min="1" max="3600" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.session_recovery_seconds.to_string()) on:input=move |ev| setting.update(|s| s.session_recovery_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Initial disk recovery delay (seconds)"</span>
                    <input type="number" min="1" max="3600" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.disk_recovery_initial_seconds.to_string()) on:input=move |ev| setting.update(|s| s.disk_recovery_initial_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Maximum disk recovery delay (seconds)"</span>
                    <input type="number" min="1" max="86400" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.disk_recovery_max_seconds.to_string()) on:input=move |ev| setting.update(|s| s.disk_recovery_max_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Warn below free disk percentage (0 = off)"</span>
                    <input type="number" min="0" max="100" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.disk_warning_percent.to_string()) on:input=move |ev| setting.update(|s| s.disk_warning_percent = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Warn below free disk bytes (0 = off)"</span>
                    <input type="number" min="0" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.disk_warning_bytes.to_string()) on:input=move |ev| setting.update(|s| s.disk_warning_bytes = event_target_value(&ev).trim().parse::<u64>().unwrap_or(0)) />
                </label>
            </div>
            <p class="text-sm text-muted">
                "Disk settings apply to new sessions. Recovery keeps retrying until disk space returns, even after the journal recovery deadline. Warnings use either enabled threshold; set both thresholds to 0 to disable warnings. The maximum retry delay must be at least the initial delay."
            </p>
            <p class="text-sm text-muted">
                "Agents can message other sessions in their realm. The chain ceiling (50 by default) is a last resort. Each send adds one to the last session message received; your next direct message resets the chain. The hourly cap is a legacy option, off by default."
            </p>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Message chain ceiling (1–1000)"</span>
                    <input type="number" min="1" max="1000" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.max_message_hops.to_string()) on:input=move |ev| setting.update(|s| s.max_message_hops = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Legacy hourly messages cap per session (0 = off)"</span>
                    <input type="number" min="0" max="1000" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.messages_per_hour.to_string()) on:input=move |ev| setting.update(|s| s.messages_per_hour = number(&ev)) />
                </label>
            </div>
            <div>
                <h3 class="font-medium">"Session liveness"</h3>
                <p class="text-sm text-muted">"The head checks whether sessions still have live work. A live tool is not model silence."</p>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Time between liveness checks (seconds)"</span>
                    <input type="number" min="1" max="3600" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.liveness_sweep_seconds.to_string()) on:input=move |ev| setting.update(|s| s.liveness_sweep_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Worker reconnection grace period (seconds)"</span>
                    <input type="number" min="1" max="3600" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.liveness_worker_grace_seconds.to_string()) on:input=move |ev| setting.update(|s| s.liveness_worker_grace_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Model silence limit (seconds)"</span>
                    <input type="number" min="1" max="86400" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.liveness_model_silence_seconds.to_string()) on:input=move |ev| setting.update(|s| s.liveness_model_silence_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Tree silence before reporting pending work (seconds)"</span>
                    <input type="number" min="1" max="86400" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.liveness_tree_silence_seconds.to_string()) on:input=move |ev| setting.update(|s| s.liveness_tree_silence_seconds = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Keep going turn limit"</span>
                    <input type="number" min="1" max="1000" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.idle_check_max_turns.to_string()) on:input=move |ev| setting.update(|s| s.idle_check_max_turns = number(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Keep going idle check timeout (seconds)"</span>
                    <input type="number" min="1" max="3600" class=format!("{INPUT} py-1")
                        prop:value=move || setting.with(|s| s.idle_check_timeout_seconds.to_string()) on:input=move |ev| setting.update(|s| s.idle_check_timeout_seconds = number(&ev)) />
                </label>
            </div>
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
        </section>
    }
}

/// Settings: carbon6's tools that Claude Code sessions get over carbon6's
/// MCP server (docs/background.md §4).
#[component]
fn ClaudeCodeToolsSetting() -> impl IntoView {
    let native_name = radio_name("cc-native");
    let tools_name = radio_name("cc-tools");
    let setting = RwSignal::new(None::<c6_api::ClaudeCodeTools>);
    // The extra Claude Code settings, as typed (JSON).
    let extra = RwSignal::new(String::new());
    let loaded = crate::resources::setting("claude-code-tools");
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            let s: Option<c6_api::ClaudeCodeTools> = serde_json::from_value(v).ok();
            extra.set(s.as_ref().and_then(|s| s.settings.as_ref()).and_then(|v| serde_json::to_string_pretty(v).ok()).unwrap_or_default());
            setting.set(s);
        }
    });
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let save = move |_| {
        let Some(mut v) = setting.get_untracked() else { return };
        v.available.clear();
        if v.automatic {
            v.tools.clear();
        }
        let text = extra.get_untracked();
        let parsed = if text.trim().is_empty() { Ok(serde_json::json!({})) } else { serde_json::from_str::<serde_json::Value>(&text) };
        match parsed.map_err(|e| format!("Extra Claude Code settings: not JSON ({e})")).and_then(|x| {
            match c6_api::claude_code_settings_error(&x) {
                Some(e) => Err(format!("Extra Claude Code settings: {e}")),
                None => Ok(x),
            }
        }) {
            Ok(x) => v.settings = Some(x),
            Err(e) => {
                status.set(Some(Err(e)));
                return;
            }
        }
        let v = serde_json::to_value(v).unwrap_or_default();
        spawn_local(async move {
            status.set(Some(api::put_setting("claude-code-tools", v).await.map(|_| "Saved. Sessions take it up with their next message.")));
        });
    };
    let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b) || a.replace('_', "").eq_ignore_ascii_case(&b.replace('_', ""));
    // Turns `name` on or off in the offered list (`core`: in those up front).
    let toggle = move |name: String, on: bool, core: bool| {
        setting.update(|s| {
            let Some(s) = s else { return };
            let list = if core { s.core.get_or_insert_with(Vec::new) } else { &mut s.tools };
            list.retain(|t| !same(t, &name));
            if on {
                list.push(name);
            }
        })
    };
    let native_all = move |on: bool| setting.update(|s| s.iter_mut().for_each(|s| s.native_all = on));
    let automatic = move |on: bool| {
        setting.update(|s| {
            if let Some(s) = s {
                // Chosen by hand starts from every tool, to take some away.
                if !on && s.automatic {
                    s.tools = s.available.iter().map(|t| t.name.clone()).collect();
                }
                s.automatic = on;
            }
        })
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Tools in Claude Code sessions"</h2>
                <p class="text-sm text-muted">
                    "Claude Code keeps its own tools for files and the shell. The rest are carbon6's, offered to it as mcp__carbon6__…; carbon6's policies apply to them, and its guidance for them goes into Claude Code's system prompt. A routing rule's tool list narrows both. Running sessions take changes up with their next message (Claude Code starts again, resuming its conversation, once it has nothing running)."
                </p>
            </div>
            {move || setting.get().map(|s| {
                let auto = s.automatic;
                let all = s.native_all;
                let offered = s.tools.clone();
                let core = s.core.clone().unwrap_or_default();
                view! {
                    <h3 class="text-sm font-medium">"Claude Code's own tools"</h3>
                    <div class="flex flex-wrap gap-4 text-sm">
                        <label class="flex items-center gap-2">
                            <input type="radio" name=native_name.clone() prop:checked=!all on:change=move |_| native_all(false) />
                            "Coding tools only: Bash, Read, Write, Edit and its tool search"
                        </label>
                        <label class="flex items-center gap-2">
                            <input type="radio" name=native_name.clone() prop:checked=all on:change=move |_| native_all(true) />
                            "All, as without carbon6"
                        </label>
                    </div>
                    <p class="text-xs text-muted">
                        "Coding tools only: nothing else of Claude Code's (its subagents, web, schedules, artifacts), no MCP server but carbon6's, no settings files, skills or plugins, and a hook refuses any other tool. All: its own tools, settings, MCP servers, skills and plugins, out of carbon6's reach; for now, while coding tools only is new."
                    </p>
                    <h3 class="text-sm font-medium">"Extra Claude Code settings"</h3>
                    <p class="text-xs text-muted">
                        {format!(
                            "A JSON object merged into the settings carbon6 passes to Claude Code, in either mode (Claude Code reads no settings files of its own with coding tools only). The default turns off Claude's co-author and attribution lines in commits and pull requests; empty means none. carbon6 sets these itself, so they are refused: {}.",
                            c6_api::CLAUDE_CODE_SETTINGS_PROTECTED.join(", ")
                        )}
                    </p>
                    <textarea class=format!("{INPUT} h-24 font-mono text-xs") aria-label="Extra Claude Code settings" spellcheck="false"
                        prop:value=move || extra.get() on:input=move |ev| extra.set(event_target_value(&ev))></textarea>
                    <h3 class="text-sm font-medium">"carbon6's tools"</h3>
                    <div class="flex flex-wrap gap-4 text-sm">
                        <label class="flex items-center gap-2">
                            <input type="radio" name=tools_name.clone() prop:checked=auto on:change=move |_| automatic(true) />
                            "Automatic: every carbon6 tool the session has"
                        </label>
                        <label class="flex items-center gap-2">
                            <input type="radio" name=tools_name.clone() prop:checked=!auto on:change=move |_| automatic(false) />
                            "Chosen by hand"
                        </label>
                    </div>
                    <p class="text-xs text-muted">"Up front: loaded into Claude Code's prompt from the start. The rest it finds with its tool search when it needs them, which keeps every turn's prompt small."</p>
                    <div class="grid gap-1 @lg/settings:grid-cols-2">
                        {s.available.into_iter().map(|t| {
                            let on = auto || offered.iter().any(|c| same(c, &t.name));
                            let up = core.iter().any(|c| same(c, &t.name));
                            let (name, name2) = (t.name.clone(), t.name.clone());
                            view! {
                                <div class="flex items-start gap-2 text-sm" title=t.description.clone()>
                                    <input type="checkbox" class=crate::components::CHECKBOX class:mt-1=true aria-label=format!("Offer {}", t.name) prop:checked=on prop:disabled=auto
                                        on:change=move |ev| toggle(name.clone(), event_target_checked(&ev), false) />
                                    <span class="min-w-0 flex-1"><span class="font-mono text-xs">{t.name.clone()}</span>" "<span class="text-xs text-muted">{t.description.clone()}</span></span>
                                    <label class="flex shrink-0 items-center gap-1 text-[11px] text-muted">
                                        <input type="checkbox" class=crate::components::CHECKBOX prop:checked=up prop:disabled=!on
                                            on:change=move |ev| toggle(name2.clone(), event_target_checked(&ev), true) />
                                        "up front"
                                    </label>
                                </div>
                            }
                        }).collect_view()}
                    </div>
                }
            })}
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
        </section>
    }
}

/// Settings: when the brief comes, the close of day, and whether urgent
/// requests tell you at once (docs/brief.md §2.3).
#[component]
fn BriefSetting() -> impl IntoView {
    let setting = RwSignal::new(c6_api::BriefSetting::default());
    let times = RwSignal::new(String::new());
    let loaded = crate::resources::setting("brief");
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            let s: c6_api::BriefSetting = serde_json::from_value(v).unwrap_or_default();
            times.set(s.times.join(", "));
            setting.set(s);
        }
    });
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let save = move |_| {
        let mut s = setting.get_untracked();
        s.times = times.get_untracked().split(',').map(|t| t.trim().to_owned()).filter(|t| !t.is_empty()).collect();
        let v = serde_json::to_value(s).unwrap_or_default();
        spawn_local(async move {
            status.set(Some(api::put_setting("brief", v).await.map(|_| "Saved.")));
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Brief"</h2>
                <p class="text-sm text-muted">
                    "The brief (Mail & chat's home) sorts this realm's mail and Slack, and notifies you at these times with what needs you. Times are in your primary calendar's time zone. Urgent requests (by the memex.triage.urgent prompt, under Prompts) can tell you at once. Notifications go to the channels under Notifications."
                </p>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Brief times (HH:MM, comma-separated)"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="08:30, 13:30"
                        prop:value=move || times.get() on:input=move |ev| times.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Close of day (HH:MM, empty: none)"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="17:30"
                        prop:value=move || setting.with(|s| s.close.clone()) on:input=move |ev| setting.update(|s| s.close = event_target_value(&ev)) />
                </label>
            </div>
            <label class="flex items-center gap-2 text-sm">
                <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || setting.with(|s| s.urgent) on:change=move |ev| setting.update(|s| s.urgent = event_target_checked(&ev)) />
                "Tell me at once about urgent requests"
            </label>
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
        </section>
    }
}

/// Settings: the web search provider for models without one of their own.
#[component]
fn WebSearchSetting() -> impl IntoView {
    let setting = RwSignal::new(c6_api::WebSearchSetting::default());
    let loaded = crate::resources::setting("web-search");
    Effect::new(move || {
        if let Some(Ok(v)) = loaded.get() {
            setting.set(serde_json::from_value(v).unwrap_or_default());
        }
    });
    let secrets = LocalResource::new(api::secrets);
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let save = move |_| {
        let v = serde_json::to_value(setting.get_untracked()).unwrap_or_default();
        spawn_local(async move {
            status.set(Some(api::put_setting("web-search", v).await.map(|_| "Saved. New sessions will use it.")));
        });
    };
    let provider = move || setting.with(|s| s.provider.clone());
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Web search"</h2>
                <p class="text-sm text-muted">
                    "Claude and OpenAI models search the web through their own provider. Others (Ollama, other OpenAI-compatible servers) get a web_search tool through the provider chosen here. Brave and Tavily need an API key, kept as a secret (it must apply to the sessions that search); SearXNG is self-hosted and needs only its URL (with the JSON format enabled)."
                </p>
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Provider"</span>
                    <select class=format!("{INPUT} py-1") prop:value=provider on:change=move |ev| setting.update(|s| s.provider = event_target_value(&ev))>
                        <option value="">"Off"</option>
                        <option value="brave">"Brave Search API"</option>
                        <option value="tavily">"Tavily"</option>
                        <option value="searxng">"SearXNG (self-hosted)"</option>
                    </select>
                </label>
                {move || match provider().as_str() {
                    "searxng" => view! {
                        <label class="space-y-0.5">
                            <span class="text-xs text-muted">"Instance URL"</span>
                            <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="http://10.0.0.5:8888"
                                prop:value=move || setting.with(|s| s.url.clone()) on:input=move |ev| setting.update(|s| s.url = event_target_value(&ev)) />
                        </label>
                    }.into_any(),
                    "brave" | "tavily" => view! {
                        <label class="space-y-0.5">
                            <span class="text-xs text-muted">"API key (a secret)"</span>
                            <select class=format!("{INPUT} py-1 font-mono text-xs") prop:value=move || setting.with(|s| s.secret.clone())
                                on:change=move |ev| setting.update(|s| s.secret = event_target_value(&ev))>
                                <option value="">"Choose a secret…"</option>
                                {move || secrets.get().and_then(Result::ok).unwrap_or_default().into_iter().map(|s| {
                                    let n = s.name.clone();
                                    view! { <option value=n.clone()>{format!("${n}")}</option> }
                                }).collect_view()}
                            </select>
                        </label>
                    }.into_any(),
                    _ => ().into_any(),
                }}
            </div>
            <label class="flex items-center gap-2 text-sm" class:hidden=move || provider().is_empty()>
                <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || setting.with(|s| s.always) on:change=move |ev| setting.update(|s| s.always = event_target_checked(&ev)) />
                "Offer it to every model, even those with a web search of their own"
            </label>
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON on:click=save>"Save"</button>
            </div>
        </section>
    }
}

const SCHEDULE_PRESETS: &[(&str, &str)] = &[
    ("Every hour", "0 * * * *"),
    ("Every day at 8:00", "0 8 * * *"),
    ("Weekdays at 9:00", "0 9 * * mon-fri"),
    ("Mondays at 7:30", "30 7 * * mon"),
    ("Every 15 minutes", "*/15 * * * *"),
];

const VIEW_FIELDS: &[Field] = &[
    Field { key: "name", label: "Name", placeholder: "e.g. pipeline (its address: /views/pipeline)", kind: FieldKind::Mono },
    Field { key: "title", label: "Title", placeholder: "e.g. Pipeline", kind: FieldKind::Line },
    Field { key: "kind", label: "Kind", placeholder: "", kind: FieldKind::Choice(&["table", "board", "record", "chart", "feed", "page"]) },
    Field { key: "group_by", label: "Board: the column field", placeholder: "e.g. stage", kind: FieldKind::Mono },
    Field { key: "fields", label: "Fields shown (empty: all)", placeholder: "name, stage, value", kind: FieldKind::Labels },
    Field {
        key: "columns",
        label: "Board: columns in order (empty: the field's values)",
        placeholder: "new, talking, won, lost",
        kind: FieldKind::Labels,
    },
    Field {
        key: "source",
        label: "Source (JSON)",
        placeholder: r#"{"collection": "deals", "where": {"stage": {"$ne": "lost"}}, "sort": "-updated_at"}  ·  {"series": "revenue", "bucket": "day", "minutes": 43200}  ·  {"decisions": "open"}"#,
        kind: FieldKind::Json,
    },
    Field {
        key: "actions",
        label: "Actions (JSON)",
        placeholder: r#"[{"label": "Draft follow-up", "start": "follow-up"}, {"label": "Won", "set": {"stage": "won"}}]"#,
        kind: FieldKind::Json,
    },
    Field { key: "body", label: "Page: Markdown ({{view:name}} embeds a view)", placeholder: "", kind: FieldKind::Text },
];

fn view_examples() -> Vec<(&'static str, serde_json::Value)> {
    vec![
        (
            "Board of a collection by stage",
            serde_json::json!({"name": "pipeline", "title": "Pipeline", "kind": "board", "group_by": "stage", "source": {"collection": "deals"}, "actions": []}),
        ),
        (
            "Table of a collection",
            serde_json::json!({"name": "clients", "title": "Clients", "kind": "table", "source": {"collection": "clients", "sort": "name"}}),
        ),
        (
            "Daily model spend",
            serde_json::json!({"name": "spend", "title": "Model spend", "kind": "chart", "source": {"series": "model_spend", "bucket": "day", "minutes": 43200, "group_by": "model"}}),
        ),
        (
            "Open decisions",
            serde_json::json!({"name": "waiting", "title": "Waiting for me", "kind": "feed", "source": {"decisions": "open"}}),
        ),
        (
            "Dashboard page",
            serde_json::json!({"name": "today", "title": "Today", "kind": "page", "body": "## What needs me\n{{view:waiting}}\n\n## Spend\n{{view:spend}}"}),
        ),
    ]
}

/// Settings: triggers (automations before): an event, a filter, an
/// action.
#[component]
fn AutomationsSetting() -> impl IntoView {
    let list = LocalResource::new(api::automations);
    let templates = LocalResource::new(api::templates);
    let workflow_list = LocalResource::new(api::workflows);
    let filter = crate::labels::use_filter().0;
    let ws = crate::workspace::use_workspace();
    let (name, template, trigger, cron, input) = (
        RwSignal::new(String::new()),
        RwSignal::new(String::new()),
        RwSignal::new("schedule".to_owned()),
        RwSignal::new(String::new()),
        RwSignal::new(String::new()),
    );
    let disable_after = RwSignal::new(3u32);
    let (collection, ops, labels) = (RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()));
    let (action, params, conditions) = (RwSignal::new("start".to_owned()), RwSignal::new(String::new()), RwSignal::new(String::new()));
    let per_hour = RwSignal::new(60u32);
    let threshold = RwSignal::new(String::new());
    let digest = move |_| {
        name.set("Morning digest of open decisions".into());
        trigger.set("schedule".into());
        cron.set("0 8 * * *".into());
        action.set("notify".into());
        params.set(r#"{"title": "{{$.open_decisions.count}} open decisions", "message": "{{$.open_decisions.text}}"}"#.into());
        conditions.set(r#"{"$.open_decisions.count": {"$gt": 0}}"#.into());
    };
    // The automation whose run history is open.
    let history = RwSignal::new(None::<String>);
    let status = RwSignal::new(None::<Result<String, String>>);
    // A webhook's URL, shown once (after creating it or a new token).
    let url = RwSignal::new(None::<String>);
    let origin = StoredValue::new(window().location().origin().unwrap_or_default());
    let show_url = move |a: &c6_api::Automation| {
        if let Some(p) = &a.webhook_url {
            url.set(Some(format!("{}{p}", origin.get_value())));
        }
    };
    let create = move |_| {
        let parse = |what: &str, s: String| -> Result<serde_json::Value, String> {
            if s.trim().is_empty() {
                Ok(serde_json::json!({}))
            } else {
                serde_json::from_str(&s).map_err(|e| format!("{what} is not JSON: {e}"))
            }
        };
        let (filter_json, params_json) =
            match (parse("The filter", conditions.get_untracked()), parse("The action's parameters", params.get_untracked())) {
                (Ok(f), Ok(p)) => (f, p),
                (Err(e), _) | (_, Err(e)) => return status.set(Some(Err(e))),
            };
        let list_of = |s: String| s.split(',').map(|x| x.trim().to_owned()).filter(|x| !x.is_empty()).collect::<Vec<_>>();
        let ev = trigger.get_untracked();
        let mut event_params = serde_json::json!({"ops": list_of(ops.get_untracked())});
        if ev == "record" {
            event_params["collection"] = serde_json::json!(collection.get_untracked());
        }
        if ev == "session" {
            event_params["labels"] = serde_json::json!(list_of(labels.get_untracked()));
        }
        if ev == "series" {
            match parse("The threshold", threshold.get_untracked()) {
                Ok(serde_json::Value::Object(t)) => event_params.as_object_mut().into_iter().for_each(|e| e.extend(t.clone())),
                Ok(_) => {}
                Err(e) => return status.set(Some(Err(e))),
            }
        }
        let e = c6_api::AutomationEdit {
            name: Some(name.get_untracked()),
            template: Some(template.get_untracked()),
            trigger: Some(ev),
            cron: Some(cron.get_untracked()),
            input: Some(input.get_untracked()),
            enabled: Some(true),
            disable_after: Some(disable_after.get_untracked()),
            event_params: Some(event_params),
            filter: Some(filter_json),
            action: Some(action.get_untracked()),
            action_params: Some(params_json),
            per_hour: Some(per_hour.get_untracked()),
        };
        spawn_local(async move {
            match api::create_automation(e).await {
                Ok(a) => {
                    show_url(&a);
                    status.set(Some(Ok(format!("Added {}.", a.name))));
                    name.set(String::new());
                    input.set(String::new());
                    list.refetch();
                }
                Err(e) => status.set(Some(Err(e))),
            }
        });
    };
    let open_run = move |run: String| {
        filter.set(vec![format!("run:{run}")]);
        ws.open(None, crate::workspace::View::Mission, crate::workspace::How::Beside);
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Triggers"</h2>
                <p class="text-sm text-muted">
                    "When something happens (a schedule in the head's local time, a webhook call, mail arriving, a record changing, a decision being answered, a session finishing or failing), do something: start a template or workflow, write a record, ask you a decision, or notify you. A filter picks which events count, and parameters take the event's values: \"$.path\" is the value, {{$.path}} puts it in text. A webhook's URL is its only credential, so keep it private. Loop protection stops chains of triggers deeper than five and triggers that run more than their limit an hour."
                </p>
            </div>
            {move || url.get().map(|u| view! {
                <div class="space-y-1 rounded-md bg-amber-50 p-3 text-sm dark:bg-amber-950">
                    <p class="font-medium">"The webhook's URL (shown once; make a new one if it leaks):"</p>
                    <div class="select-all break-all font-mono text-xs">{u.clone()}</div>
                    <crate::components::CopyButton text=u.clone() label="Copy webhook URL" />
                    <div class="select-all break-all font-mono text-xs text-muted">{format!("curl -X POST --data '{{\"alert\":\"…\"}}' {u}")}</div>
                </div>
            })}
            <div class="divide-y divide-zinc-200 dark:divide-zinc-800">
                {move || list.get().map(|r| match r {
                    Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                    Ok(v) if v.is_empty() => view! { <p class="py-2 text-sm text-muted">"No triggers."</p> }.into_any(),
                    Ok(v) => v.into_iter().map(|a| {
                        let (id1, id2, id3, id4) = (a.id.clone(), a.id.clone(), a.id.clone(), a.id.clone());
                        let (id5, id6, id7) = (a.id.clone(), a.id.clone(), a.id.clone());
                        let recent = a.recent.clone();
                        let streak = a.disable_after;
                        let enabled = a.enabled;
                        let ops = a.event_params["ops"].as_array().filter(|o| !o.is_empty())
                            .map(|o| format!(" ({})", o.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(", "))).unwrap_or_default();
                        let what = match a.trigger.as_str() {
                            "schedule" => format!("{} · {}", a.cron, a.next_run_at.map(|t| format!("next {}", when(t))).unwrap_or_else(|| "off".into())),
                            "memex" => a.cron.clone(),
                            "record" => format!("records of {}{ops}", a.event_params["collection"].as_str().unwrap_or("?")),
                            other => format!("{other}{ops}"),
                        };
                        let does = if a.action == "start" { format!("start {}", a.template) } else { a.action.clone() };
                        let last = a.last_run_id.clone();
                        view! {
                            <div class=format!("space-y-1 py-2 text-sm {}", if enabled { "" } else { "opacity-60" })>
                                <crate::components::Switch on=move || enabled label=a.name.clone() title="On" on_change=move |on| {
                                    let id = id1.clone();
                                    spawn_local(async move {
                                        let _ = api::update_automation(id, c6_api::AutomationEdit { enabled: Some(on), ..Default::default() }).await;
                                        list.refetch();
                                    });
                                } />
                                <div class="flex flex-wrap items-center gap-2">
                                    <span class="font-mono text-xs text-muted">{format!("{what} → {does}")}</span>
                                    <span class="flex-1"></span>
                                    <button class=format!("{BUTTON_QUIET} text-xs") on:click=move |_| {
                                        let id = id2.clone();
                                        spawn_local(async move {
                                            match api::run_automation(id).await {
                                                Ok(r) => { list.refetch(); open_run(r.run_id); }
                                                Err(e) => status.set(Some(Err(e))),
                                            }
                                        });
                                    }>"Run now"</button>
                                    {(a.trigger == "webhook").then(|| view! {
                                        <button class=format!("{BUTTON_QUIET} text-xs") title="A new URL; the old one stops working" on:click=move |_| {
                                            let id = id3.clone();
                                            spawn_local(async move {
                                                match api::rotate_automation(id).await {
                                                    Ok(a) => show_url(&a),
                                                    Err(e) => status.set(Some(Err(e))),
                                                }
                                            });
                                        }>"New URL"</button>
                                    })}
                                    <button class=format!("{BUTTON_QUIET} text-xs text-red-600") on:click=move |_| {
                                        let id = id4.clone();
                                        spawn_local(async move {
                                            let _ = api::delete_automation(id).await;
                                            list.refetch();
                                        });
                                    }>"Delete"</button>
                                </div>
                                <div class="flex flex-wrap items-center gap-2 pl-6 text-xs text-muted">
                                    {a.last_run_at.map(|t| format!("last ran {}", when(t)))}
                                    {last.map(|run| {
                                        let r = run.clone();
                                        view! { <button class="underline" on:click=move |_| open_run(r.clone())>{format!("see run:{run}")}</button> }
                                    })}
                                    {a.last_error.clone().map(|e| view! { <span class="text-red-600">{e}</span> })}
                                </div>
                                <div class="flex flex-wrap items-center gap-2 pl-6 text-xs text-muted">
                                    {(!recent.is_empty()).then(|| view! {
                                        <span class="flex items-center gap-0.5" title="Latest runs, oldest to newest">
                                            {recent.iter().rev().map(|o| view! { <span class=format!("h-2 w-2 rounded-full {}", outcome_dot(o)) title=o.clone()></span> }).collect_view()}
                                        </span>
                                        <button class="underline" on:click=move |_| history.update(|h| *h = if h.as_deref() == Some(id5.as_str()) { None } else { Some(id5.clone()) })>
                                            {let id = id6.clone(); move || if history.get().as_deref() == Some(id.as_str()) { "hide history" } else { "history" }}
                                        </button>
                                    })}
                                    <label class="flex items-center gap-1">
                                        "switch off after"
                                        <select class="rounded border border-zinc-300 bg-transparent px-1 dark:border-zinc-700" prop:value=streak.to_string() on:change=move |ev| {
                                            let (id, n) = (id7.clone(), event_target_value(&ev).parse().unwrap_or(0));
                                            spawn_local(async move {
                                                let _ = api::update_automation(id, c6_api::AutomationEdit { disable_after: Some(n), ..Default::default() }).await;
                                                list.refetch();
                                            });
                                        }>
                                            {[0u32, 1, 2, 3, 5, 10].into_iter().map(|n| view! { <option value=n.to_string()>{if n == 0 { "never".to_owned() } else { format!("{n} failed runs") }}</option> }).collect_view()}
                                        </select>
                                    </label>
                                </div>
                                {let id = a.id.clone(); move || (history.get().as_deref() == Some(id.as_str())).then(|| view! { <RunHistory id=id.clone() /> })}
                            </div>
                        }
                    }).collect_view().into_any(),
                })}
            </div>
            <div class="grid gap-2 @lg/settings:grid-cols-2">
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Name"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="e.g. Morning health check" prop:value=move || name.get() on:input=move |ev| name.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"When"</span>
                    <select class=format!("{INPUT} py-1 text-sm") prop:value=move || trigger.get() on:change=move |ev| trigger.set(event_target_value(&ev))>
                        <option value="schedule">"On a schedule"</option>
                        <option value="webhook">"When a webhook is called"</option>
                        <option value="memex">"When mail arrives (memex)"</option>
                        <option value="record">"When a record changes"</option>
                        <option value="decision">"When a decision is opened or answered"</option>
                        <option value="session">"When a session finishes, fails or needs approval"</option>
                        <option value="series">"When a series crosses a threshold"</option>
                    </select>
                </label>
                <label class="space-y-0.5 @lg/settings:col-span-2" class:hidden=move || trigger.get() != "series">
                    <span class="text-xs text-muted">"Threshold (JSON): agg over minutes compared with value, or silent_minutes for points that stop arriving"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder=r#"{"series": "model_spend", "agg": "sum", "minutes": 1440, "op": ">", "value": 5}"#
                        prop:value=move || threshold.get() on:input=move |ev| threshold.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5" class:hidden=move || trigger.get() != "record">
                    <span class="text-xs text-muted">"Collection"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="e.g. clients" prop:value=move || collection.get() on:input=move |ev| collection.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5" class:hidden=move || !matches!(trigger.get().as_str(), "record" | "decision" | "session" | "series")>
                    <span class="text-xs text-muted">"Which (empty: all)"</span>
                    <input class=format!("{INPUT} py-1 text-sm") prop:value=move || ops.get() on:input=move |ev| ops.set(event_target_value(&ev))
                        placeholder=move || match trigger.get().as_str() { "record" => "created, updated, deleted", "decision" => "opened, answered, expired", "series" => "crossed, cleared", _ => "finished, failed, needs_approval" } />
                </label>
                <label class="space-y-0.5" class:hidden=move || trigger.get() != "session">
                    <span class="text-xs text-muted">"Sessions with these labels (empty: all)"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="e.g. template:deploy" prop:value=move || labels.get() on:input=move |ev| labels.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5" class:hidden=move || trigger.get() != "schedule">
                    <span class="text-xs text-muted">"Schedule (cron: minute hour day month weekday)"</span>
                    <div class="flex gap-1">
                        <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="0 8 * * mon-fri" prop:value=move || cron.get() on:input=move |ev| cron.set(event_target_value(&ev)) />
                        <select class=format!("{INPUT} w-auto! py-1 text-xs") on:change=move |ev| { let v = event_target_value(&ev); if !v.is_empty() { cron.set(v); } }>
                            <option value="">"Presets…"</option>
                            {SCHEDULE_PRESETS.iter().map(|(l, c)| view! { <option value=*c>{*l}</option> }).collect_view()}
                        </select>
                    </div>
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Switch it off after"</span>
                    <select class=format!("{INPUT} py-1 text-sm") prop:value=move || disable_after.get().to_string()
                        on:change=move |ev| disable_after.set(event_target_value(&ev).parse().unwrap_or(0))>
                        {[0u32, 1, 2, 3, 5, 10].into_iter().map(|n| view! { <option value=n.to_string()>{if n == 0 { "never".to_owned() } else { format!("{n} failed runs in a row") }}</option> }).collect_view()}
                    </select>
                </label>
                <label class="space-y-0.5 @lg/settings:col-span-2" class:hidden=move || trigger.get() != "memex">
                    <span class="text-xs text-muted">"Which mail (the message becomes the template's {{input}})"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="mail.received from:@acme.com subject:invoice (from:, to:, subject:, account:)"
                        prop:value=move || cron.get() on:input=move |ev| cron.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"Then"</span>
                    <select class=format!("{INPUT} py-1 text-sm") prop:value=move || action.get() on:change=move |ev| action.set(event_target_value(&ev))>
                        <option value="start">"Start a template or workflow"</option>
                        <option value="write">"Write a record"</option>
                        <option value="ask">"Ask (open a decision)"</option>
                        <option value="notify">"Notify"</option>
                        <option value="record">"Record a value in a series"</option>
                    </select>
                </label>
                <label class="space-y-0.5" class:hidden=move || action.get() != "start">
                    <span class="text-xs text-muted">"Template or workflow"</span>
                    <select class=format!("{INPUT} py-1 text-sm") prop:value=move || template.get() on:change=move |ev| template.set(event_target_value(&ev))>
                        <option value="">"Choose…"</option>
                        {move || templates.get().and_then(Result::ok).unwrap_or_default().into_iter().map(|t| view! { <option value=t.name.clone()>{t.name.clone()}</option> }).collect_view()}
                        {move || workflow_list.get().and_then(Result::ok).unwrap_or_default().into_iter().map(|w| view! { <option value=w.name.clone()>{format!("{} (workflow)", w.name)}</option> }).collect_view()}
                    </select>
                </label>
                <label class="space-y-0.5 @lg/settings:col-span-2">
                    <span class="text-xs text-muted">"Only when (JSONPath conditions on the event; optional)"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder=r#"{"$.record.fields.stage": "won"}"# prop:value=move || conditions.get() on:input=move |ev| conditions.set(event_target_value(&ev)) />
                </label>
                <label class="space-y-0.5 @lg/settings:col-span-2" class:hidden=move || action.get() == "start">
                    <span class="text-xs text-muted">"What to do (JSON; \"$.path\" and {{$.path}} take the event's values)"</span>
                    <textarea class=format!("{INPUT} py-1 font-mono text-xs") rows="3" prop:value=move || params.get() on:input=move |ev| params.set(event_target_value(&ev))
                        placeholder=move || match action.get().as_str() {
                            "write" => r#"{"collection": "payments", "fields": {"amount": "$.body.amount", "from": "$.body.customer"}}"#,
                            "ask" => r#"{"title": "Follow up with {{$.record.fields.name}}?", "options": [{"label": "Yes"}, {"label": "No"}]}"#,
                            "record" => r#"{"series": "revenue", "value": "$.body.amount", "dims": {"service": "$.body.service"}}"#,
                            _ => r#"{"title": "{{$.session.title}} failed", "message": "{{$.message}}"}"#,
                        }></textarea>
                </label>
                <label class="space-y-0.5">
                    <span class="text-xs text-muted">"At most, runs an hour"</span>
                    <input type="number" min="0" class=format!("{INPUT} py-1 text-sm") prop:value=move || per_hour.get().to_string() on:input=move |ev| per_hour.set(event_target_value(&ev).parse().unwrap_or(60)) />
                </label>
                <label class="space-y-0.5 @lg/settings:col-span-2" class:hidden=move || trigger.get() != "schedule" || action.get() != "start">
                    <span class="text-xs text-muted">"Input (the template's {{input}})"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="optional" prop:value=move || input.get() on:input=move |ev| input.set(event_target_value(&ev)) />
                </label>
            </div>
            <div class="flex items-center justify-end gap-3">
                {move || status.get().map(|r| match r {
                    Ok(m) => view! { <span class="text-sm text-emerald-600">{m}</span> }.into_any(),
                    Err(e) => view! { <span class="text-sm text-red-600">{e}</span> }.into_any(),
                })}
                <button class=BUTTON_QUIET on:click=digest title="A schedule that notifies you of open decisions">"Digest preset"</button>
                <button class=BUTTON on:click=create>"Add trigger"</button>
            </div>
        </section>
    }
}

fn outcome_dot(outcome: &str) -> &'static str {
    match outcome {
        "ok" => "bg-emerald-500",
        "failed" => "bg-red-500",
        "stopped" => "bg-amber-500",
        _ => "bg-sky-400 animate-pulse",
    }
}

/// An automation's latest runs: when, how, what they cost, their sessions.
#[component]
fn RunHistory(id: String) -> impl IntoView {
    let runs = LocalResource::new(move || api::automation_runs(id.clone()));
    let ws = crate::workspace::use_workspace();
    view! {
        <div class="ml-6 mt-1 rounded-md border border-zinc-200 text-xs dark:border-zinc-800">
            {move || runs.get().map(|r| match r {
                Err(e) => view! { <div class="p-2"><ErrorBox message=e /></div> }.into_any(),
                Ok(v) if v.is_empty() => view! { <p class="p-2 text-muted">"No runs yet."</p> }.into_any(),
                Ok(v) => v.into_iter().map(|run| {
                    let took = run.finished_at.map(|f| format!(" · {}s", (f - run.started_at) / 1000)).unwrap_or_default();
                    let cost = if run.calls == 0 { String::new() } else { format!(" · {} calls · ${:.2}", run.calls, run.cost) };
                    let cause = if run.cause.is_empty() { String::new() } else { format!(" · after {} other trigger(s)", run.cause.len()) };
                    view! {
                        <div class="space-y-0.5 border-t border-zinc-100 px-2 py-1.5 first:border-t-0 dark:border-zinc-800/60">
                            <div class="flex flex-wrap items-center gap-2">
                                <span class=format!("h-2 w-2 rounded-full {}", outcome_dot(&run.outcome))></span>
                                <span>{when(run.started_at)}</span>
                                <span class="text-muted">{format!("{} · {}{took}{cost}{cause}", run.trigger, run.outcome)}</span>
                            </div>
                            {run.error.clone().map(|e| view! { <p class="pl-4 text-red-600">{e}</p> })}
                            <div class="flex flex-wrap gap-x-3 pl-4">
                                {run.sessions.into_iter().map(|s| {
                                    let sid = s.id.clone();
                                    view! {
                                        <button class="flex items-center gap-1 hover:underline" on:click=move |_| ws.open(None, crate::workspace::View::session(sid.clone()), crate::workspace::How::Beside)>
                                            <span class=format!("h-1.5 w-1.5 rounded-full {}", outcome_dot(&s.outcome))></span>
                                            {if s.title.is_empty() { s.id.clone() } else { s.title.clone() }}
                                        </button>
                                    }
                                }).collect_view()}
                            </div>
                        </div>
                    }
                }).collect_view().into_any(),
            })}
        </div>
    }
}

/// Settings: memory notes, by scope.
#[component]
fn MemorySetting() -> impl IntoView {
    let list = LocalResource::new(api::memories);
    // Start an edit from the full saved note, not just the visible fields.
    let draft = RwSignal::new(c6_api::Memory::default());
    let editing = move || draft.with(|m| !m.id.is_empty());
    let busy = RwSignal::new(false);
    let status = RwSignal::new(None::<Result<&'static str, String>>);
    let save = move |_| {
        if busy.get_untracked() {
            return;
        }
        let m = draft.get_untracked();
        busy.set(true);
        status.set(None);
        spawn_local(async move {
            let result = api::save_memory(m).await;
            if busy.try_get_untracked().is_none() {
                return;
            }
            busy.set(false);
            match result {
                Ok(_) => {
                    draft.set(c6_api::Memory::default());
                    status.set(Some(Ok("Saved.")));
                    list.refetch();
                }
                Err(e) => status.set(Some(Err(e))),
            }
        });
    };
    view! {
        <section class="space-y-3 rounded-lg border border-zinc-200 p-4 dark:border-zinc-800">
            <div>
                <h2 class="font-medium">"Memory"</h2>
                <p class="text-sm text-muted">
                    "Notes kept across sessions. A scope is one label, or blank for any session that can see the note. When there are too many notes to include in full, sessions get a short index instead."
                </p>
            </div>
            {move || list.get().map(|r| match r {
                Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                Ok(v) if v.is_empty() => view! { <p class="py-2 text-sm text-muted">"No notes yet."</p> }.into_any(),
                Ok(v) => view! {
                    <ul class="divide-y divide-zinc-200 dark:divide-zinc-800" role="list" aria-label="Saved notes">
                        {v.into_iter().map(|m| {
                            let (edit, del) = (m.clone(), m.id);
                            view! {
                                <li class="flex flex-wrap items-start justify-end gap-x-2 gap-y-1 py-2 text-sm">
                                    <div class="min-w-0 flex-[1_1_12rem] space-y-0.5 break-words">
                                        <div class="flex flex-wrap items-center gap-x-2 gap-y-1">
                                            {if m.scope.is_empty() {
                                                view! { <span class="rounded bg-zinc-100 px-1.5 py-0.5 text-[11px] text-muted dark:bg-zinc-800">"all"</span> }.into_any()
                                            } else {
                                                view! { <crate::labels::LabelChip label=m.scope auto=true stay=true /> }.into_any()
                                            }}
                                            {(!m.topic.is_empty()).then(|| view! { <span class="min-w-0 text-xs text-muted">{m.topic}</span> })}
                                            {m.always.then(|| view! { <span class="rounded bg-sky-100 px-1.5 py-0.5 text-[11px] text-sky-800 dark:bg-sky-900 dark:text-sky-100">"Always"</span> })}
                                            {m.session_id.map(|s| view! { <crate::workspace::Go to=crate::workspace::View::session(s) class="shrink-0 text-xs text-muted underline">"by an agent"</crate::workspace::Go> })}
                                        </div>
                                        {(!m.summary.is_empty()).then(|| view! { <p class="font-medium">{m.summary}</p> })}
                                        <p class="whitespace-pre-wrap">{m.text}</p>
                                    </div>
                                    <div class="flex gap-1">
                                        <button class=format!("{BUTTON_QUIET} text-xs") disabled=move || busy.get() on:click=move |_| {
                                            draft.set(edit.clone());
                                            status.set(None);
                                        }>"Edit"</button>
                                        <button class=format!("{BUTTON_QUIET} text-xs text-red-600") disabled=move || busy.get() on:click=move |_| {
                                            if busy.get_untracked() {
                                                return;
                                            }
                                            let id = del.clone();
                                            busy.set(true);
                                            status.set(None);
                                            spawn_local(async move {
                                                let result = api::delete_memory(id.clone()).await;
                                                if busy.try_get_untracked().is_none() {
                                                    return;
                                                }
                                                busy.set(false);
                                                match result {
                                                    Ok(()) => {
                                                        if draft.with_untracked(|m| m.id == id) {
                                                            draft.set(c6_api::Memory::default());
                                                        }
                                                        status.set(Some(Ok("Deleted.")));
                                                        list.refetch();
                                                    }
                                                    Err(e) => status.set(Some(Err(e))),
                                                }
                                            });
                                        }>"Delete"</button>
                                    </div>
                                </li>
                            }
                        }).collect_view()}
                    </ul>
                }.into_any(),
            })}
            <fieldset class="grid min-w-0 gap-2 @xl/settings:grid-cols-2" disabled=move || busy.get()>
                <label class="min-w-0 space-y-0.5">
                    <span class="block text-xs text-muted">"Scope"</span>
                    <input class=format!("{INPUT} py-1 font-mono text-xs") placeholder="One label, or blank for all" prop:value=move || draft.with(|m| m.scope.clone())
                        on:input=move |ev| draft.update(|m| m.scope = event_target_value(&ev)) />
                </label>
                <label class="min-w-0 space-y-0.5">
                    <span class="block text-xs text-muted">"Topic"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="Optional group, e.g. Harvest" prop:value=move || draft.with(|m| m.topic.clone())
                        on:input=move |ev| draft.update(|m| m.topic = event_target_value(&ev)) />
                </label>
                <label class="min-w-0 space-y-0.5 @xl/settings:col-span-2">
                    <span class="block text-xs text-muted">"Short rule or summary"</span>
                    <input class=format!("{INPUT} py-1 text-sm") placeholder="Optional one-line preview" prop:value=move || draft.with(|m| m.summary.clone())
                        on:input=move |ev| draft.update(|m| m.summary = event_target_value(&ev)) />
                </label>
                <label class="min-w-0 space-y-0.5 @xl/settings:col-span-2">
                    <span class="block text-xs text-muted">"Full note"</span>
                    <textarea class=format!("{INPUT} min-h-10 text-sm") rows="2" placeholder="e.g. Label the sample crate before moving it."
                        prop:value=move || draft.with(|m| m.text.clone()) on:input=move |ev| draft.update(|m| m.text = event_target_value(&ev))></textarea>
                </label>
                <div class="space-y-0.5 @xl/settings:col-span-2">
                    <label class="inline-flex items-center gap-2 text-sm">
                        <input type="checkbox" class=crate::components::CHECKBOX prop:checked=move || draft.with(|m| m.always)
                            on:change=move |ev| draft.update(|m| m.always = event_target_checked(&ev)) />
                        <span>"Always"</span>
                    </label>
                    <p class="text-xs text-muted">"Include the full note in matching sessions, even in index mode. Pinned notes share a 4,000-byte budget."</p>
                </div>
            </fieldset>
            <div class="flex items-center justify-end gap-3">
                {move || editing().then(|| view! {
                    <button class=BUTTON_QUIET disabled=move || busy.get() on:click=move |_| {
                        draft.set(c6_api::Memory::default());
                        status.set(None);
                    }>"Cancel"</button>
                })}
                <button class=BUTTON disabled=move || busy.get() on:click=save>{move || if editing() { "Save note" } else { "Add note" }}</button>
            </div>
            {move || status.get().and_then(Result::err).map(|e| view! { <p role="alert" class="text-sm text-red-600">{e}</p> })}
            <div role="status" class="text-sm text-emerald-600 empty:hidden">
                {move || status.get().and_then(Result::ok)}
            </div>
        </section>
    }
}

#[cfg(test)]
#[cfg(not(target_arch = "wasm32"))]
mod alias_tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> Vec<Connection> {
        [
            ("first", "chatgpt"),
            ("second", "chatgpt"),
            ("compatible", "openai_compat"),
            ("openai", "openai"),
            ("anthropic", "anthropic"),
            ("another-alias", "alias"),
            ("pooled", "pool"),
            ("native", "claude_code"),
        ]
        .into_iter()
        .map(|(id, kind)| {
            serde_json::from_value(json!({"id": id, "name": id, "kind": kind, "base_url": "", "created_at": 1, "has_api_key": false}))
                .unwrap()
        })
        .collect()
    }

    #[test]
    fn creation_needs_a_name_and_real_target_and_sends_no_provider_details() {
        let all = fixture();
        let choices = alias_options(&all, None, None);
        assert_eq!(choices.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), ["first", "second", "compatible", "openai", "anthropic"]);
        assert!(alias_create_request(" ".into(), "first".into(), &choices).is_err());
        for invalid in ["", "missing", "another-alias", "pooled", "native"] {
            assert!(alias_create_request("My alias".into(), invalid.into(), &choices).is_err(), "accepted {invalid:?}");
        }
        let req = alias_create_request("My alias".into(), "first".into(), &choices).unwrap();
        assert_eq!(req.kind.as_deref(), Some("alias"));
        assert_eq!(req.name, "My alias");
        assert_eq!(req.alias_target_id.as_deref(), Some("first"));
        assert!(req.base_url.is_empty() && req.api_key.is_none() && req.members.is_empty());
        assert!(req.default_model.is_none() && req.context_window.is_none());
    }

    #[test]
    fn switch_accepts_only_a_different_target_of_the_same_kind_and_blocks_duplicate_submissions() {
        let all = fixture();
        let choices = alias_options(&all, Some("chatgpt"), Some("first"));
        assert_eq!(choices.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), ["second"]);
        for invalid in ["", "first", "compatible", "another-alias", "missing"] {
            assert!(alias_switch_request(&choices, invalid.into(), false).is_none(), "accepted {invalid:?}");
        }
        assert!(alias_switch_request(&choices, "second".into(), true).is_none());
        let req = alias_switch_request(&choices, "second".into(), false).unwrap();
        assert_eq!(serde_json::to_value(req).unwrap(), json!({"target_id": "second"}));
        assert_eq!(alias_choices(&all, Some("chatgpt"), Some("second")).next().unwrap().id, "first");
    }

    #[test]
    fn switch_row_shows_current_target_without_offering_it_or_other_provider_kinds() {
        Owner::new().with(|| {
            let all = Signal::stored(fixture());
            let html = untrack(|| {
                alias_switch_view("stable".into(), Some("chatgpt".into()), Some("first".into()), None, all, Callback::new(|_| ())).to_html()
            });
            assert!(html.contains("Current target:") && html.contains("first"), "{html}");
            assert!(html.contains("Switch to") && html.contains("value=\"second\""), "{html}");
            for hidden in ["first", "compatible", "openai", "anthropic", "another-alias", "pooled", "native"] {
                assert!(!html.contains(&format!("value=\"{hidden}\"")), "offered {hidden}: {html}");
            }
            let button = html.split("<button").nth(1).unwrap().split('>').next().unwrap();
            assert!(button.contains("disabled"), "switch must not submit a blank selection: {html}");
        });
    }
}

#[cfg(test)]
#[cfg(not(target_arch = "wasm32"))]
mod session_bar_tests {
    use super::*;

    #[test]
    fn radio_groups_are_unique_across_mounted_settings() {
        for group in ["theme", "motion", "docs-write", "cc-native", "cc-tools"] {
            let first = radio_name(group);
            let second = radio_name(group);
            assert!(first.starts_with(&format!("{group}-")));
            assert_ne!(first, second);
        }
    }

    #[test]
    fn session_bar_appearance_uses_shared_context_and_reports_loading_errors() {
        let owner = Owner::new();
        owner.with(|| {
            let display = SessionBarDisplay {
                colour: RwSignal::new(c6_api::SessionBarSettings::default().colour),
                loaded: RwSignal::new(false),
                error: RwSignal::new(None),
            };
            provide_context(display);
            let render = || untrack(|| view! { <SessionBarSetting /> }.to_html());
            let disabled_buttons = |html: &str| {
                html.split("<button")
                    .skip(1)
                    .filter(|button| {
                        button
                            .split('>')
                            .next()
                            .unwrap()
                            .split_ascii_whitespace()
                            .any(|attr| attr == "disabled" || attr.starts_with("disabled="))
                    })
                    .count()
            };
            let html = render();
            for text in ["Session bar colour", "Coloured stripe", "Dot only", "Aspect marks keep their colours", "Existing hover behaviour"]
            {
                assert!(html.contains(text), "{text} missing: {html}");
            }
            assert_eq!(disabled_buttons(&html), 1, "don't overwrite a preference before loading it: {html}");
            assert!(
                html.contains("role=\"switch\"") && html.contains("aria-checked=\"true\""),
                "use the shared immediate-setting switch: {html}"
            );
            display.loaded.set(true);
            assert_eq!(disabled_buttons(&render()), 0);
            display.colour.set(c6_api::SessionBarColour::DotOnly);
            assert!(render().contains("aria-checked=\"false\""));
            assert_eq!(expect_context::<SessionBarDisplay>().colour.get_untracked(), c6_api::SessionBarColour::DotOnly);
            display.error.set(Some("Could not save session bar colour".to_owned()));
            assert!(render().contains("Could not save session bar colour"));
        });
    }
}
