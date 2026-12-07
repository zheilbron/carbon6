//! Decisions (docs/os.md §4.2): every time carbon6 needs you, in one list —
//! agents' questions, approvals of tool calls and workflow steps, the
//! assistant's questions, facts to confirm, disputes. Answer one here
//! (an option, a form, a note), snooze or dismiss it, or start a session
//! that helps you settle it.

use c6_api::{Decision, DecisionConfidence, DecisionPresentation};
use leptos::prelude::*;
use leptos::task::spawn_local;
use serde_json::json;

use crate::api;
use crate::icons::{Icon, Size, icon};
use crate::util::{BUTTON, BUTTON_QUIET, ErrorBox, INPUT, ago, now_ms};
use crate::word_diff::{WordChange, word_diff};
use crate::workspace::{Go, How, Target, View, use_column, use_workspace};

/// The header link, with how many are open.
#[component]
pub fn DecisionLink(class: &'static str) -> impl IntoView {
    let live = api::live();
    let tick = ticking();
    let count = LocalResource::new(move || {
        tick.track();
        live.sessions.track();
        api::decision_count()
    });
    view! {
        <Go to=View::Decisions class=class>
            "Decisions"
            {move || count.get().and_then(Result::ok).map(|(n, _)| n).filter(|n| *n > 0).map(|n| view! {
                <span data-header-count class="ml-1 rounded-full bg-sky-600 px-1.5 text-[10px] font-semibold text-white">{n}</span>
            })}
            {move || count.get().and_then(Result::ok).map(|(_, n)| n).filter(|n| *n > 0).map(|n| view! {
                <span data-review-count title="Housekeeping in Review; not blocking" class="ml-1 text-[10px] text-muted">{format!("Review {n}")}</span>
            })}
        </Go>
    }
}

/// A tick every 30 seconds while the view that asks lives: what waits on you
/// (a decision, something in another realm) can change without the live
/// feed saying so.
pub(crate) fn ticking() -> RwSignal<u32> {
    let tick = RwSignal::new(0u32);
    let handle = set_interval_with_handle(move || tick.update(|t| *t += 1), std::time::Duration::from_secs(30)).ok();
    on_cleanup(move || {
        if let Some(h) = handle {
            h.clear();
        }
    });
    tick
}

/// How long a change in the live feed waits before the list loads again.
const QUIET: std::time::Duration = std::time::Duration::from_secs(10);

/// Whether you're typing (a field has the focus): a reload waits.
/// You're typing in a page that reloads quietly: a decision, or a page
/// marked `data-hold-reloads` (a project, a work item, their lists). A reload
/// would rebuild what you're typing in and take the focus from it. A field
/// elsewhere (a session's message box in another tile, say) doesn't hold
/// reloads.
fn typing() -> bool {
    document().active_element().is_some_and(|el| {
        (matches!(el.tag_name().as_str(), "INPUT" | "TEXTAREA" | "SELECT") || el.has_attribute("contenteditable"))
            && el.closest("[data-decisions], [data-hold-reloads]").ok().flatten().is_some()
    })
}

/// Loads a list again (`tick`) once sessions change, which may mean its
/// decisions did (the live feed says only that sessions did): at most once
/// every 10 seconds, and not while you type.
pub(crate) fn reload_quietly(tick: RwSignal<u32>) {
    let live = api::live();
    let due = StoredValue::new(false);
    Effect::new(move |seen: Option<()>| {
        live.sessions.track();
        // Work/project references and their attention state also change
        // when a linked doc is archived or unarchived in another tile.
        live.doc.track();
        if seen.is_some() {
            later(due, tick);
        }
    });
}

/// Loads again now (`tick`), or once you stop typing in the page: for a
/// page's own timer, which must not rebuild what you're typing in either.
pub(crate) fn tick_quietly(tick: RwSignal<u32>, due: StoredValue<bool>) {
    if typing() { later(due, tick) } else { tick.update(|t| *t += 1) }
}

fn later(due: StoredValue<bool>, tick: RwSignal<u32>) {
    if due.get_value() {
        return;
    }
    due.set_value(true);
    set_timeout(
        move || {
            // Not once the view that asked has gone.
            if due.try_set_value(false).is_some() {
                return;
            }
            if typing() { later(due, tick) } else { tick.update(|t| *t += 1) }
        },
        QUIET,
    );
}

type DecisionResult = Option<Result<Vec<Decision>, String>>;

/// Keep the last result until the next load so the cards don't blink.
fn retained_decisions(list: LocalResource<Result<Vec<Decision>, String>>) -> Signal<DecisionResult> {
    let shown = RwSignal::new(None);
    Effect::new(move || {
        if let Some(result) = list.get() {
            shown.set(Some(result));
        }
    });
    shown.into()
}

/// An unchanged card keeps what you typed in it.
#[component]
fn Cards(shown: Signal<DecisionResult>, refresh: Callback<()>, #[prop(optional)] in_session: bool) -> impl IntoView {
    // A revision changes the card's version and rebuilds it. Keep its thread
    // expanded while the fresh card and durable history load.
    let discussions = RwSignal::new(std::collections::BTreeSet::<i64>::new());
    // A failed turn can still revise the card. Its error must survive the
    // version-keyed remount when we fetch that latest proposal.
    let discussion_errors = RwSignal::new(std::collections::BTreeMap::<i64, String>::new());
    let overrides = RwSignal::new(ReviewOverrides::new());
    let review_busy = RwSignal::new(false);
    // In order, each group's decisions together under its name.
    let groups = Memo::new(move |_| {
        card_groups(
            shown.get().and_then(Result::ok).unwrap_or_default().into_iter().filter(|d| in_session || !housekeeping(d)),
            !in_session,
        )
    });
    let review = Memo::new(move |_| {
        shown.get().and_then(Result::ok).unwrap_or_default().into_iter().filter(|d| !in_session && housekeeping(d)).collect::<Vec<_>>()
    });
    let replacements = Memo::new(move |_| {
        shown.with(|result| match result {
            Some(Ok(cards)) if !in_session => replacement_pairs(cards),
            _ => Vec::new(),
        })
    });
    // Which of loading, an error, none, or some: what changes the frame.
    let state = Memo::new(move |_| match shown.get() {
        None => 0,
        Some(Err(_)) => 1,
        Some(Ok(v)) if v.is_empty() => 2,
        Some(Ok(_)) => 3,
    });
    // Within a session: only what waits, under its heading.
    move || {
        match state.get() {
            1 if !in_session => view! { <ErrorBox message=shown.get_untracked().and_then(Result::err).unwrap_or_default() /> }.into_any(),
            2 if !in_session => view! { <p class="text-sm text-muted">"Nothing here."</p> }.into_any(),
            3 => view! {
                <div class=if in_session { "space-y-2" } else { "space-y-4" } data-decisions="">
                    {waiting_heading(in_session, groups)}
                    <Show when=move || !in_session && !groups.with(Vec::is_empty) && !review.with(Vec::is_empty)>
                        <h2 class="text-base font-semibold">"Decisions and requests"</h2>
                    </Show>
                    <CardGroups groups refresh in_session discussions discussion_errors />
                    <Show when=move || !in_session && (!replacements.with(Vec::is_empty) || shown.with(|r| r.as_ref().and_then(|r| r.as_ref().ok()).is_some_and(|ds|
                        ds.iter().any(|d| housekeeping(d) || d.context["stale_reason"].is_string()))))>
                        <section aria-label="Review" class="space-y-3 border-t border-zinc-200 pt-4 dark:border-zinc-800">
                            <h2 class="text-base font-semibold">"Review"</h2>
                            <p class="text-sm text-muted">"Housekeeping does not keep agents waiting. Changed selections are skipped by Apply all recommended; apply them on their own rows."</p>
                            <ReviewActions shown refresh overrides busy=review_busy replacements />
                            <ul class="space-y-2">
                                <For each=move || review.get() key=review_key let:d>
                                    <ReviewRow d refresh overrides busy=review_busy discussions discussion_errors />
                                </For>
                            </ul>
                        </section>
                    </Show>
                </div>
            }.into_any(),
            _ => ().into_any(),
        }
    }
}

// Root ID (scoped by realm), with the real batch group kept separate.
type GroupKey = (Option<(String, String)>, String);
type Groups = Vec<(GroupKey, Vec<Decision>)>;

fn housekeeping(d: &Decision) -> bool {
    // Task offers have their own grouping and Start together workflow.
    d.kind != "task"
        && match d.context["decision_class"].as_str() {
            Some("housekeeping") => true,
            Some("blocking") => false,
            _ => {
                !d.waiting
                    && (d.context["watcher_session"].is_string()
                        || d.group == "Watchers"
                        || d.kind == "housekeeping"
                        || d.source.starts_with("watch:")
                        || d.source.starts_with("watcher:"))
            }
        }
}

fn decision_source(d: &Decision) -> Option<&str> {
    d.context["session"].as_str().or_else(|| d.context["watcher_session"].as_str()).or_else(|| d.source.strip_prefix("session:"))
}

fn decision_root(d: &Decision) -> Option<&str> {
    d.context["root_session"].as_str().filter(|id| !id.is_empty())
}

fn descendant_root(d: &Decision) -> Option<&str> {
    decision_root(d).filter(|root| decision_source(d).is_some_and(|source| source != *root))
}

fn card_groups(decisions: impl Iterator<Item = Decision>, by_root: bool) -> Groups {
    let mut groups: Groups = Vec::new();
    let mut decisions: Vec<_> = decisions.collect();
    decisions.sort_by_key(|d| !d.waiting);
    let roots = if by_root {
        decisions.iter().filter_map(|d| Some((d.realm.clone(), descendant_root(d)?.to_owned()))).collect::<std::collections::BTreeSet<_>>()
    } else {
        Default::default()
    };
    for d in decisions {
        let root =
            decision_root(&d).or_else(|| decision_source(&d)).map(|id| (d.realm.clone(), id.to_owned())).filter(|r| roots.contains(r));
        let key = (root, d.group.clone());
        match groups.iter_mut().find(|(g, _)| *g == key) {
            Some((_, ds)) => ds.push(d),
            None => groups.push((key, vec![d])),
        }
    }
    groups
}

#[component]
fn CardGroups(
    groups: Memo<Groups>,
    refresh: Callback<()>,
    in_session: bool,
    discussions: RwSignal<std::collections::BTreeSet<i64>>,
    discussion_errors: RwSignal<std::collections::BTreeMap<i64, String>>,
) -> impl IntoView {
    view! {
                <For each=move || groups.get() key=|(g, _)| g.clone() let:group>
                    <div class="space-y-2">
                        {(group.0.0.is_some() || !group.0.1.is_empty()).then(|| {
                            let g = group.0.clone();
                            let root = g.0.clone().map(|(_, id)| {
                                let g = g.clone();
                                let fallback = id.clone();
                                let title = move || groups.with(|gs| {
                                    gs.iter().filter(|(key, _)| key.0 == g.0).flat_map(|(_, ds)| ds).find_map(|d| {
                                        d.context["root_session_title"].as_str().filter(|t| !t.trim().is_empty()).map(str::to_owned)
                                    }).unwrap_or_else(|| fallback.clone())
                                });
                                view! { <Go to=View::session(id) class="underline">{title}</Go> }
                            });
                            let label = move || groups.with(|gs| {
                                let ds = gs.iter().find(|(x, _)| *x == g).map(|(_, ds)| ds.as_slice()).unwrap_or_default();
                                let name = match (g.0.is_some(), g.1.is_empty()) {
                                    (true, false) => format!(" · {}", g.1),
                                    (_, true) => String::new(),
                                    (false, false) => g.1.clone(),
                                };
                                format!("{name} ({})", ds.len())
                            });
                            // Task cards can start several together (docs/batch-starts.md).
                            let g2 = group.0.clone();
                            let tasks = Signal::derive(move || {
                                groups.with(|gs| gs.iter().find(|(x, _)| *x == g2).map(|(_, ds)| ds.iter().filter(|d| d.kind == "task").cloned().collect()).unwrap_or_default())
                            });
                            view! {
                                <div class="flex items-baseline gap-3">
                                    <h2 class="min-w-0 break-words text-xs font-medium uppercase tracking-wide text-muted">{root}{label}</h2>
                                    <crate::capture::CardsTogether cards=tasks refresh />
                                </div>
                            }
                        })}
                        {
                            let g = group.0.clone();
                            view! {
                                <For each=move || groups.with(|gs| gs.iter().find(|(x, _)| *x == g).map(|(_, ds)| ds.clone()).unwrap_or_default())
                                    key=review_key let:d>
                                    <DecisionCard d refresh in_session discussions discussion_errors />
                                </For>
                            }
                        }
                    </div>
                </For>
    }
}

fn recommended_option(d: &Decision) -> Option<&str> {
    d.presentation.as_ref()?.recommendation.as_ref()?.option.as_deref().filter(|label| d.options.iter().any(|o| o.label == *label))
}

fn card_question(d: &Decision) -> &str {
    d.presentation.as_ref().map(|p| p.question.as_str()).filter(|q| !q.trim().is_empty()).unwrap_or(&d.title)
}

type ReplacementPairs = Vec<(i64, String, i64, String, String)>;

fn replacement_pairs(cards: &[Decision]) -> ReplacementPairs {
    let open = cards
        .iter()
        .filter(|d| d.state == "open" && d.source.starts_with("session:"))
        .map(|d| (d.id, d))
        .collect::<std::collections::BTreeMap<_, _>>();
    open.values()
        .flat_map(|newer| {
            let open = &open;
            newer.context["supersede_candidates"].as_array().into_iter().flatten().filter_map(move |candidate| {
                let older = open.get(&candidate["id"].as_i64()?)?;
                if older.id >= newer.id || older.realm != newer.realm || older.source != newer.source {
                    return None;
                }
                Some((
                    newer.id,
                    card_question(newer).to_owned(),
                    older.id,
                    card_question(older).to_owned(),
                    candidate["reason"].as_str()?.to_owned(),
                ))
            })
        })
        .collect()
}

type ReviewOverrides = std::collections::BTreeMap<i64, (i64, String)>;

fn review_key(d: &Decision) -> (i64, i64, Option<String>, Option<String>, Option<String>) {
    let text = |key: &str| d.context[key].as_str().map(str::to_owned);
    (d.id, d.updated_at, text("source_session_status"), text("source_session_title"), text("stale_reason"))
}

fn can_apply_on_review_row(d: &Decision) -> bool {
    d.state == "open" && d.form.is_empty() && d.deadline.is_none() && d.context["stale_reason"].is_null() && !d.options.is_empty()
}

#[component]
fn ReviewRow(
    d: Decision,
    refresh: Callback<()>,
    overrides: RwSignal<ReviewOverrides>,
    busy: RwSignal<bool>,
    discussions: RwSignal<std::collections::BTreeSet<i64>>,
    discussion_errors: RwSignal<std::collections::BTreeMap<i64, String>>,
) -> impl IntoView {
    let (id, version) = (d.id, d.updated_at);
    let question = card_question(&d).to_owned();
    let recommendation = recommended_option(&d).unwrap_or_default().to_owned();
    let default = StoredValue::new(recommendation.clone());
    let selected = Signal::derive(move || {
        overrides
            .with(|xs| xs.get(&id).filter(|(at, _)| *at == version).map(|(_, label)| label.clone()).unwrap_or_else(|| default.get_value()))
    });
    let expanded = RwSignal::new(false);
    let error = RwSignal::new(None::<String>);
    let labels: Vec<_> = d.options.iter().map(|o| o.label.clone()).collect();
    let compact_action = can_apply_on_review_row(&d);
    let details_id = format!("review-details-{id}");
    let d = StoredValue::new(d);
    let apply = move |_| {
        let label = selected.get_untracked();
        if label.is_empty() || busy.get_untracked() {
            return;
        }
        busy.set(true);
        error.set(None);
        spawn_local(async move {
            // Individual answers still use the answer endpoint. Recheck the
            // displayed revision before sending a potentially stale override.
            let result = async {
                let latest = api::decision(id).await?;
                if latest.updated_at != version || !can_apply_on_review_row(&latest) || !latest.options.iter().any(|o| o.label == label) {
                    return Err("This card changed. Review the refreshed options before applying.".to_owned());
                }
                api::answer_decision(
                    id,
                    c6_api::DecisionAnswer {
                        option: Some(label),
                        expected_updated_at: Some(version),
                        from_review: true,
                        ..Default::default()
                    },
                )
                .await
            }
            .await;
            if let Err(message) = result {
                error.try_set(Some(message));
            } else {
                overrides.try_update(|xs| {
                    xs.remove(&id);
                });
            }
            refresh.try_run(());
            busy.try_set(false);
        });
    };
    view! {
        <li data-review-row=id class="min-w-0 rounded-lg border border-zinc-200 p-2 dark:border-zinc-800">
            <div class="flex min-w-0 flex-wrap items-center gap-2">
                <button class="min-w-0 flex-1 truncate text-left text-sm font-medium hover:underline pointer-coarse:min-h-11"
                    title=question.clone() aria-controls=details_id.clone() aria-expanded=move || expanded.get().to_string()
                    on:click=move |_| expanded.update(|open| *open = !*open)>{question.clone()}</button>
                {compact_action.then(|| view! {
                    <div class="flex min-w-0 max-w-full flex-1 basis-full items-center gap-2 @sm/view:basis-auto">
                        <select class=format!("{INPUT} min-w-0 flex-1 truncate py-1 text-sm pointer-coarse:min-h-11")
                            aria-label=format!("Answer: {question}") prop:value=move || selected.get() disabled=move || busy.get()
                            on:change=move |ev| {
                                let label = event_target_value(&ev);
                                overrides.update(|xs| if label == default.get_value() { xs.remove(&id); } else { xs.insert(id, (version, label)); });
                            }>
                            {recommendation.is_empty().then(|| view! { <option value="" disabled=true selected=true>"Choose an option"</option> })}
                            {labels.into_iter().map(|label| {
                                let recommended = label == recommendation;
                                let text = if recommended { format!("{label} (recommended)") } else { label.clone() };
                                view! { <option value=label selected=recommended>{text}</option> }
                            }).collect_view()}
                        </select>
                        <button class=format!("{BUTTON_QUIET} shrink-0 pointer-coarse:min-h-11")
                            disabled=move || busy.get() || selected.with(String::is_empty) on:click=apply>"Apply"</button>
                    </div>
                })}
            </div>
            {move || error.get().map(|message| view! { <ErrorBox message /> })}
            <div id=details_id hidden=move || !expanded.get()>
                <Show when=move || expanded.get()>
                    <div class="mt-2"><DecisionCard d=d.get_value() refresh discussions discussion_errors from_review=true /></div>
                </Show>
            </div>
        </li>
    }
}

#[component]
fn ReviewActions(
    shown: Signal<DecisionResult>,
    refresh: Callback<()>,
    overrides: RwSignal<ReviewOverrides>,
    busy: RwSignal<bool>,
    replacements: Memo<ReplacementPairs>,
) -> impl IntoView {
    let error = RwSignal::new(None::<String>);
    let recommended = Memo::new(move |_| {
        shown
            .get()
            .and_then(Result::ok)
            .unwrap_or_default()
            .into_iter()
            .filter(|d| {
                housekeeping(d)
                    && can_apply_on_review_row(d)
                    && !overrides.with(|xs| xs.get(&d.id).is_some_and(|(at, _)| *at == d.updated_at))
            })
            .filter_map(|d| Some((d.id, d.updated_at, card_question(&d).to_owned(), recommended_option(&d)?.to_owned())))
            .collect::<Vec<_>>()
    });
    let stale = Memo::new(move |_| {
        shown
            .get()
            .and_then(Result::ok)
            .unwrap_or_default()
            .into_iter()
            .filter(|d| matches!(d.state.as_str(), "open" | "snoozed"))
            .filter_map(|d| Some((d.id, d.updated_at, card_question(&d).to_owned(), d.context["stale_reason"].as_str()?.to_owned())))
            .collect::<Vec<_>>()
    });
    let run = move |close: bool| {
        if busy.get_untracked() {
            return;
        }
        let ids: Vec<_> =
            (if close { stale } else { recommended }).get_untracked().into_iter().map(|(id, updated_at, _, _)| (id, updated_at)).collect();
        if ids.is_empty() {
            return;
        }
        busy.set(true);
        error.set(None);
        spawn_local(async move {
            for chunk in ids.chunks(50) {
                if let Err(e) = api::decision_batch(close, chunk).await {
                    error.try_set(Some(format!("Batch stopped; some cards may already have changed. {e}")));
                    break;
                }
            }
            refresh.try_run(());
            busy.try_set(false);
        });
    };
    view! {
        <Show when=move || !recommended.get().is_empty()>
            <details class="space-y-2 rounded border border-zinc-200 p-3 text-sm dark:border-zinc-800">
                <summary class="cursor-pointer font-medium">{move || format!("Recommended actions ({})", recommended.with(Vec::len))}</summary>
                <ul class="list-disc space-y-1 pl-5">{move || recommended.get().into_iter().map(|(id, _, title, label)| view! {
                    <li class="[overflow-wrap:anywhere]"><Go to={View::Decision { id }} class="underline">{title}</Go>": "<strong>{label}</strong></li>
                }).collect_view()}</ul>
                <button class=format!("{BUTTON} pointer-coarse:min-h-11") disabled=move || busy.get() on:click=move |_| run(false)>"Apply all recommended"</button>
            </details>
        </Show>
        <Show when=move || !stale.get().is_empty()>
            <details class="space-y-2 rounded border border-zinc-200 p-3 text-sm dark:border-zinc-800">
                <summary class="cursor-pointer font-medium">{move || format!("Stale requests ({})", stale.with(Vec::len))}</summary>
                <p class="text-muted">"Closing removes these requests without answering or approving them."</p>
                <ul class="list-disc space-y-1 pl-5">{move || stale.get().into_iter().map(|(id, _, title, reason)| view! {
                    <li class="[overflow-wrap:anywhere]"><Go to={View::Decision { id }} class="underline">{title}</Go>": "{reason}</li>
                }).collect_view()}</ul>
                <button class=format!("{BUTTON} pointer-coarse:min-h-11") disabled=move || busy.get() on:click=move |_| run(true)>"Close stale without answering"</button>
            </details>
        </Show>
        <Show when=move || !replacements.with(Vec::is_empty)>
            <details class="space-y-2 rounded border border-zinc-200 p-3 text-sm dark:border-zinc-800">
                <summary class="cursor-pointer font-medium">{move || format!("Possible replacements ({})", replacements.with(Vec::len))}</summary>
                <p class="text-muted">"Compare the requests before deciding what to keep. These suggestions do not close or answer either card and aren't part of Apply all recommended."</p>
                <ul class="list-disc space-y-2 pl-5">{move || replacements.get().into_iter().map(|(newer, newer_title, older, older_title, reason)| view! {
                    <li class="[overflow-wrap:anywhere]">
                        <div>"Older: "<Go to={View::Decision { id: older }} class="underline">{older_title}</Go></div>
                        <div>"Newer: "<Go to={View::Decision { id: newer }} class="underline">{newer_title}</Go></div>
                        <p class="text-muted">{reason}</p>
                    </li>
                }).collect_view()}</ul>
            </details>
        </Show>
        {move || error.get().map(|message| view! { <ErrorBox message /> })}
    }
}

/// Task offers have their own heading; they are not waiting for an answer.
fn waiting_heading(in_session: bool, groups: Memo<Groups>) -> impl IntoView {
    view! {
        <Show when=move || in_session && groups.with(|gs| gs.iter().any(|(_, ds)| ds.iter().any(|d| d.kind != "task")))>
            <p class="text-xs font-medium uppercase tracking-wide text-muted">"Waiting for you"</p>
        </Show>
    }
}

#[component]
pub fn DecisionsPage() -> impl IntoView {
    let state = RwSignal::new("open".to_owned());
    let tick = RwSignal::new(0u32);
    let list = LocalResource::new(move || {
        tick.track();
        let s = state.get();
        let realm = api::realm().get();
        async move { api::decisions(s).await.map(|ds| ds.into_iter().filter(|d| realm.is_empty() || d.realm == realm).collect::<Vec<_>>()) }
    });
    let stats = LocalResource::new(move || {
        tick.track();
        api::realm().track();
        api::decision_stats()
    });
    reload_quietly(tick);
    let refresh = Callback::new(move |()| tick.update(|t| *t += 1));
    let due = StoredValue::new(false);
    let refresh_after_backfill = Callback::new(move |()| tick_quietly(tick, due));
    view! {
        <main class="mx-auto max-w-3xl space-y-4 px-4 py-6">
            <div class="flex flex-wrap items-center gap-2">
                <h1 class="text-lg font-semibold">"Decisions"</h1>
                <span class="basis-full text-sm text-muted">"Decisions that need your input come first. Agents can keep working while a question is open; your answer is delivered to the agent."</span>
                <select aria-label="Decision status" class=format!("{INPUT} w-auto py-1 text-sm") prop:value=move || state.get() on:change=move |ev| state.set(event_target_value(&ev))>
                    <option value="open">"Open"</option>
                    <option value="snoozed">"Snoozed"</option>
                    <option value="answered">"Answered"</option>
                    <option value="expired">"Expired"</option>
                    <option value="dismissed">"Dismissed"</option>
                    <option value="withdrawn">"Withdrawn"</option>
                    <option value="closed">"Closed as stale"</option>
                    <option value="superseded">"Superseded"</option>
                </select>
            </div>
            <Show when=move || state.with(|s| s == "open")>
                <DecisionBackfill refresh=refresh_after_backfill />
            </Show>
            <details class="text-sm text-muted">
                <summary class="cursor-pointer font-medium">"Decision statistics"</summary>
                <p class="mt-2">"For the current realm."</p>
                {move || stats.get().map(|result| match result {
                    Ok(stats) => decision_stats_view(stats).into_any(),
                    Err(message) => view! { <ErrorBox message /> }.into_any(),
                })}
            </details>
            <Cards shown=retained_decisions(list) refresh />
        </main>
    }
}

#[component]
fn DecisionBackfill(refresh: Callback<()>) -> impl IntoView {
    let realm = api::realm();
    let shown = RwSignal::new(None::<(String, api::DecisionBackfillStatus)>);
    let submitting = RwSignal::new(false);
    let error = RwSignal::new(None::<String>);
    let poll = RwSignal::new(0u32);
    let idle_tick = ticking();
    let loaded = LocalResource::new(move || {
        let name = realm.get();
        poll.track();
        idle_tick.track();
        let request = api::decision_backfill_status();
        async move { (name, request.await) }
    });
    Effect::new(move || {
        let Some((name, Ok(status))) = loaded.get() else { return };
        if realm.get_untracked() != name || submitting.get_untracked() {
            return;
        }
        let finished = !status.running
            && shown.with_untracked(|current| current.as_ref().is_some_and(|(old_name, old)| *old_name == name && old.running));
        shown.set(Some((name, status)));
        if finished {
            refresh.run(());
        }
    });
    let handle = set_interval_with_handle(
        move || {
            if shown.with_untracked(|current| current.as_ref().is_some_and(|(_, status)| status.running)) && !submitting.get_untracked() {
                poll.update(|n| *n += 1);
            }
        },
        std::time::Duration::from_secs(2),
    )
    .ok();
    on_cleanup(move || {
        if let Some(handle) = handle {
            handle.clear();
        }
    });
    let start = move |_| {
        if submitting.get_untracked() {
            return;
        }
        submitting.set(true);
        error.set(None);
        let name = realm.get_untracked();
        let request = api::rewrite_open_decisions();
        spawn_local(async move {
            let result = request.await;
            if realm.try_get_untracked().as_ref() == Some(&name) {
                match result {
                    Ok(status) => {
                        if !status.running {
                            refresh.try_run(());
                        }
                        shown.try_set(Some((name, status)));
                    }
                    Err(message) => {
                        error.try_set(Some(message));
                    }
                }
            }
            submitting.try_set(false);
            poll.try_update(|n| *n += 1);
        });
    };
    view! {
        {move || {
            let name = realm.get();
            let (shown_realm, status) = shown.get()?;
            if shown_realm != name || (!status.running && (!status.enabled || !status.route_available || status.pending_rewrite == 0)) {
                return None;
            }
            let remaining = status.model_call_cap.saturating_sub(status.model_calls);
            let count = status.pending_rewrite.min(status.batch_size).min(remaining);
            let pending = status.pending_rewrite;
            let running = status.running;
            Some(view! {
                <section aria-label="Rewrite open cards" class="space-y-2 rounded border border-zinc-200 p-3 text-sm dark:border-zinc-800">
                    <p class="text-muted">{format!("{pending} open {} still eligible for a clarity rewrite.", if pending == 1 { "card is" } else { "cards are" })}
                        " Rewriting changes wording only. It does not answer or close cards."
                    </p>
                    <p class="text-xs text-muted">{format!("Backfill model calls in this realm: {} of {} used.", status.model_calls, status.model_call_cap)}</p>
                    {if running {
                        view! { <p role="status">"Rewriting open cards…"</p> }.into_any()
                    } else if count > 0 {
                        let label = format!("Rewrite {count} open {}", if count == 1 { "card" } else { "cards" });
                        view! { <button class=format!("{BUTTON} pointer-coarse:min-h-11") disabled=move || submitting.get() on:click=start>{label}</button> }.into_any()
                    } else {
                        view! { <p>"The backfill model-call limit has been reached. You can change it in Settings → Decision clarity."</p> }.into_any()
                    }}
                </section>
            })
        }}
        {move || error.get().map(|message| view! { <ErrorBox message /> })}
    }
}

fn decision_stats_view(stats: serde_json::Value) -> impl IntoView {
    let count = |key: &str| stats[key].as_u64().map(|n| n.to_string()).unwrap_or_else(|| "—".into());
    let median = stats["median_resolution_ms"].as_i64().map(|ms| ago(ms).trim_end_matches(" ago").to_owned()).unwrap_or_else(|| "—".into());
    let rows = [
        ("Open decisions", count("blocking")),
        ("Open Review items and task offers", count("housekeeping")),
        ("Answered individually", count("answered_individually")),
        ("Answered from Review", count("answered_in_review")),
        ("Closed as stale", count("closed_stale")),
        ("Superseded", count("superseded")),
        ("Withdrawn", count("withdrawn")),
        ("Rewritten for clarity", count("rewritten")),
        ("Later reversed", count("reversed")),
        ("Median time to answer", median),
    ];
    view! { <dl class="mt-2 grid grid-cols-[1fr_auto] gap-x-4 gap-y-1">
        {rows.into_iter().map(|(label, value)| view! { <dt>{label}</dt><dd>{value}</dd> }).collect_view()}
    </dl> }
}

#[component]
pub fn DecisionPage(id: i64) -> impl IntoView {
    let tick = RwSignal::new(0u32);
    let decision = LocalResource::new(move || {
        tick.track();
        api::decision(id)
    });
    let shown = RwSignal::new(None::<Result<Decision, String>>);
    Effect::new(move || {
        if let Some(result) = decision.get() {
            shown.set(Some(result));
        }
    });
    reload_quietly(tick);
    let refresh = Callback::new(move |()| tick.update(|t| *t += 1));
    let discussions = RwSignal::new(std::collections::BTreeSet::<i64>::new());
    let discussion_errors = RwSignal::new(std::collections::BTreeMap::<i64, String>::new());
    view! {
        <main class="mx-auto max-w-3xl space-y-4 px-4 py-6" data-decisions>
            <Go to=View::Decisions class="text-sm text-sky-700 hover:underline dark:text-sky-400">"All decisions"</Go>
            <For each=move || shown.get().and_then(Result::ok) key=review_key let:d>
                <DecisionCard d refresh discussions discussion_errors />
            </For>
            {move || shown.get().and_then(Result::err).map(|message| view! { <ErrorBox message /> })}
        </main>
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SessionDecisionList {
    descendants: Signal<DecisionResult>,
    own: Signal<DecisionResult>,
    refresh: Callback<()>,
}

impl SessionDecisionList {
    pub(crate) fn has_descendants(self) -> bool {
        self.descendants.with(|result| matches!(result, Some(Ok(ds)) if !ds.is_empty()))
    }

    pub(crate) fn is_pinned(self, id: i64) -> bool {
        self.descendants.with_untracked(|result| matches!(result, Some(Ok(ds)) if ds.iter().any(|d| d.id == id)))
    }
}

/// A session's open decisions, answered where you are (Decisions lists
/// them too). Reloads as sessions change (at most every 10 seconds), and
/// every 30 seconds, not while you type.
pub(crate) fn session_decision_list(session: String) -> SessionDecisionList {
    let tick = RwSignal::new(0u32);
    let handle = set_interval_with_handle(
        move || {
            if !typing() {
                tick.update(|t| *t += 1)
            }
        },
        std::time::Duration::from_secs(30),
    )
    .ok();
    on_cleanup(move || {
        if let Some(h) = handle {
            h.clear();
        }
    });
    let session = StoredValue::new(session);
    let live = api::live();
    let due = StoredValue::new(false);
    Effect::new(move |seen: Option<()>| {
        live.attention.track();
        live.connected.track();
        if seen.is_some() {
            tick_quietly(tick, due);
        }
    });
    let list = LocalResource::new(move || {
        tick.track();
        api::session_decisions(session.get_value())
    });
    reload_quietly(tick);
    let refresh = Callback::new(move |()| tick.update(|t| *t += 1));
    let shown = retained_decisions(list);
    let partition = |pinned| {
        Signal::derive(move || {
            shown.get().map(|result| {
                result.map(|mut ds| {
                    session.with_value(|id| ds.retain(|d| (descendant_root(d) == Some(id.as_str())) == pinned));
                    ds
                })
            })
        })
    };
    SessionDecisionList { own: partition(false), descendants: partition(true), refresh }
}

#[component]
pub(crate) fn SessionDecisions(
    session: String,
    #[prop(optional)] list: Option<SessionDecisionList>,
    #[prop(optional)] pinned: bool,
) -> impl IntoView {
    let list = list.unwrap_or_else(|| session_decision_list(session));
    let shown = if pinned { list.descendants } else { list.own };
    view! { <Cards shown refresh=list.refresh in_session=true /> }
}

pub(crate) fn card_id(id: i64) -> String {
    format!("decision-{id}")
}

#[component]
pub(crate) fn DecisionCard(
    d: Decision,
    refresh: Callback<()>,
    discussions: RwSignal<std::collections::BTreeSet<i64>>,
    discussion_errors: RwSignal<std::collections::BTreeMap<i64, String>>,
    #[prop(optional)] in_session: bool,
    #[prop(optional)] from_review: bool,
) -> impl IntoView {
    let ws = use_workspace();
    let col = use_column();
    let task = d.kind == "task";
    let id = d.id;
    let version = d.updated_at;
    let expanded = Signal::derive(move || discussions.with(|ids| ids.contains(&id)));
    let toggle = Callback::new(move |()| {
        discussions.update(|ids| {
            if !ids.remove(&id) {
                ids.insert(id);
            }
        })
    });
    let note = RwSignal::new(String::new());
    let error = RwSignal::new(None::<String>);
    let busy = RwSignal::new(false);
    let values: Vec<(c6_api::FormField, RwSignal<String>)> = d.form.iter().map(|f| (f.clone(), RwSignal::new(String::new()))).collect();
    let values = StoredValue::new(values);
    let set = move |body: serde_json::Value| {
        spawn_local(async move {
            match api::edit_decision(id, body).await {
                Ok(_) => refresh.run(()),
                Err(e) => error.set(Some(e)),
            }
        });
    };
    let submit = move |option: Option<String>, work_title: Option<String>| {
        let start_task =
            task && option.as_deref().is_some_and(|o| o == TaskAction::Start.option() || o == c6_api::TASK_START_WITHOUT_WORKTREE);
        let mut fields = serde_json::Map::new();
        for (f, v) in values.get_value() {
            let text = v.get_untracked();
            if !text.trim().is_empty() {
                fields.insert(f.name.clone(), json!(text));
            }
        }
        if let Some(title) = work_title {
            fields.insert("work_title".into(), json!(title));
        }
        let a =
            c6_api::DecisionAnswer { option, values: fields, note: note.get_untracked(), expected_updated_at: Some(version), from_review };
        busy.set(true);
        spawn_local(async move {
            match api::answer_decision(id, a).await {
                Ok(d) => {
                    // The head appends the created session after the proposing
                    // sessions. Other answers must not open those older ones.
                    if start_task && let Some(id) = d.sessions.last() {
                        let view = View::session(id.clone());
                        match col {
                            Some(c) => ws.open_after(c.tile, c.col, view),
                            None => ws.open(None, view, How::OwnTile),
                        }
                    }
                    refresh.run(());
                }
                Err(e) => error.set(Some(e)),
            }
            busy.set(false);
        });
    };
    let answer = move |option| submit(option, None);
    let start = move |_| {
        busy.set(true);
        spawn_local(async move {
            match api::decision_session(id).await {
                Ok(s) => {
                    ws.open(None, View::session(s.id), How::Beside);
                    refresh.run(());
                }
                Err(e) => error.set(Some(e)),
            }
            busy.set(false);
        });
    };
    let facts: Vec<String> =
        d.context["facts"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect()).unwrap_or_default();
    let things: Vec<String> =
        d.context["things"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect()).unwrap_or_default();
    let session = decision_source(&d).map(str::to_owned);
    let task_session = StoredValue::new(session.clone());
    let session_event = d.context["session_event_seq"].as_u64().filter(|seq| *seq > 0);
    let session_status = d.context["source_session_status"].as_str().map(str::to_owned);
    let titled_source = d.context["source_session_title"].as_str().filter(|title| !title.trim().is_empty());
    let source_title = titled_source.unwrap_or("raising session").to_owned();
    let subagent = descendant_root(&d).is_some();
    let origin = session.as_ref().map(|id| {
        let to = View::Session {
            id: id.clone(),
            target: session_event.map(|at| Target { at: Some(at), anchor: Some(format!("{id}-e{at}")), ..Default::default() }),
        };
        (to, format!("from subagent {}", titled_source.unwrap_or(id)))
    });
    let open = matches!(d.state.as_str(), "open" | "snoozed");
    let source_activity = session_status.as_deref().map(|status| match status {
        "archived" | "failed" | "cancelled" | "stopped" | "ended" => "Ended",
        "running" | "starting" => "Still working",
        _ if open && d.waiting => "Waiting for this answer",
        _ => "Not currently running",
    });
    let tone = match (d.waiting && open, d.priority.as_str()) {
        (true, _) => "border-sky-300 dark:border-sky-900",
        (_, "high") => "border-amber-300 dark:border-amber-900",
        _ => "border-zinc-200 dark:border-zinc-800",
    };
    let has_form = !d.form.is_empty();
    let deadline = d.deadline.filter(|_| open).map(|t| {
        let left = t - now_ms();
        let default = d.default_answer.clone().map(|a| format!(" (then: {a})")).unwrap_or_else(|| " (then: no)".into());
        if left > 0 {
            format!("Answer by {} ({}){default}", crate::when::quote(t), ago(left).trim_end_matches(" ago"))
        } else {
            format!("Due now{default}")
        }
    });
    let answered = d.answer.as_ref().map(|a| {
        let mut parts: Vec<String> = a["option"].as_str().map(str::to_owned).into_iter().collect();
        if let Some(vs) = a["values"].as_object() {
            parts.extend(vs.iter().map(|(k, v)| format!("{k}: {}", v.as_str().map(str::to_owned).unwrap_or_else(|| v.to_string()))));
        }
        format!("{} {}", parts.join(" · "), if d.answered_via.is_empty() { String::new() } else { format!("(via {})", d.answered_via) })
    });
    let archive_docs = (d.context["op"] == "docs.archive_many")
        .then(|| serde_json::from_value::<Vec<c6_api::docs_archive::ArchiveDocCandidate>>(d.context["archive_docs"].clone()).ok())
        .flatten();
    let cleanup = archive_docs.is_some();
    let presentation = d.presentation.as_ref().filter(|_| !cleanup && !task);
    let structured = presentation.is_some();
    let question = presentation.map(|p| p.question.as_str()).filter(|q| !q.trim().is_empty()).unwrap_or(&d.title).to_owned();
    let recommended = recommended_option(&d).filter(|_| structured).map(str::to_owned);
    let closure = d.context["closed_without_answer"]
        .as_str()
        .or_else(|| matches!(d.state.as_str(), "closed" | "withdrawn" | "superseded").then_some(d.note.as_str()))
        .filter(|reason| !reason.is_empty())
        .map(str::to_owned);
    let has_closure = closure.is_some();
    view! {
        <section id=card_id(id) class=format!("min-w-0 space-y-2 rounded-lg border p-3 [overflow-wrap:anywhere] {tone}")>
            <div class="flex flex-wrap items-center gap-2">
                <span class="rounded bg-zinc-100 px-1.5 text-[11px] dark:bg-zinc-800">{d.kind.clone()}</span>
                {(d.waiting && open).then(|| view! { <span class="rounded bg-sky-100 px-1.5 text-[11px] text-sky-800 dark:bg-sky-950 dark:text-sky-300">"waiting"</span> })}
                <h2 class="min-w-0 flex-1 basis-full font-medium @sm/view:basis-0">{question}</h2>
                {presentation.is_some_and(|p| p.rewritten).then(|| view! { <span class="text-xs text-muted">"Rewritten for clarity"</span> })}
                {(d.count > 1).then(|| view! { <span class="text-xs text-muted">{format!("raised {}×", d.count)}</span> })}
                <span class="text-xs text-muted">{ago(now_ms() - d.updated_at)}</span>
            </div>
            {(d.waiting && open).then(|| view! { <p class="text-xs text-muted">
                {format!("Blocking {source_title} · asked {}", ago(now_ms() - d.created_at))}
            </p> })}
            {archive_docs.map(|docs| view! {
                <div on:click=crate::mentions::link_clicks()>
                    {archive_cleanup_body(docs, d.context["reason"].as_str().unwrap_or("").to_owned(), d.realm.clone())}
                    {archive_cleanup_outcome(d.context.clone(), d.realm.clone())}
                </div>
            })}
            {presentation.map(|p| structured_case(&d, p, recommended.as_deref(), deadline.as_deref()))}
            {(!structured && !cleanup && !d.document.is_empty()).then(|| view! { <div class="md text-sm text-zinc-700 dark:text-zinc-300" on:click=crate::mentions::link_clicks() inner_html=crate::markdown::to_html(&d.document)></div> })}
            {(!structured && !d.document.is_empty()).then(|| view! { <crate::components::CopyButton text=d.document.clone() label="Copy decision as Markdown" /> })}
            // A task card: exactly what the new session would be told.
            {(d.kind == "task").then(|| d.context["prompt"].as_str().map(str::to_owned)).flatten().map(|p| view! {
                <details class="text-xs">
                    <summary class="cursor-pointer select-none text-muted">"What the new session is told"</summary>
                    <crate::components::CopyButton text=p.clone() label="Copy task prompt" />
                    <pre class="mt-1 max-h-64 overflow-auto whitespace-pre-wrap rounded bg-zinc-50 p-2 font-mono text-[11px] dark:bg-zinc-900">{p}</pre>
                </details>
            })}
            <div class="flex flex-wrap items-center gap-2 text-xs text-muted">
                {origin.filter(|_| subagent).map(|(to, name)| view! {
                    <Go to class="text-sky-700 hover:underline dark:text-sky-400">{name} " " {icon(Icon::ArrowUpRight, Size::S14)}</Go>
                })}
                {(!in_session && session.is_none()).then(|| view! { <span>{format!("from {}", d.source)}</span> })}
                {session.as_ref().filter(|_| !in_session && !subagent).map(|s| view! { <Go to=View::session(s.clone()) class="text-sky-700 hover:underline dark:text-sky-400">"Source session "{icon(Icon::ArrowUpRight, Size::S14)}</Go> })}
                {session.zip(session_event).filter(|_| !subagent).map(|(id, at)| {
                    let anchor = Some(format!("{id}-e{at}"));
                    view! { <Go to={View::Session { id, target: Some(Target { at: Some(at), anchor, ..Default::default() }) }}
                        class="text-sky-700 hover:underline dark:text-sky-400">"Where it was asked "{icon(Icon::ArrowUpRight, Size::S14)}</Go> }
                })}
                {session_status.map(|status| view! { <span>{format!("Session status: {status}")}</span> })}
                {source_activity.map(|activity| view! { <span>{activity}</span> })}
                {structured.then(|| view! {
                    <Go to={View::Decision { id }} class="text-sky-700 hover:underline dark:text-sky-400">{format!("Decision #{id}")}</Go>
                })}
                {things.into_iter().map(|k| view! { <span class="rounded bg-violet-100 px-1 font-mono text-violet-800 dark:bg-violet-950 dark:text-violet-300">{k}</span> }).collect_view()}
                {d.sessions.iter().map(|s| view! { <Go to=View::session(s.clone()) class="text-sky-700 hover:underline dark:text-sky-400">"working session "{icon(Icon::ArrowUpRight, Size::S14)}</Go> }).collect_view()}
                {deadline.filter(|_| !structured).map(|t| view! { <span class="text-amber-700 dark:text-amber-400">{t}</span> })}
            </div>
            {(!facts.is_empty()).then(|| view! { <FactList ids=facts on_change=refresh /> })}
            {open.then(|| d.context["stale_reason"].as_str().map(|reason| view! { <p class="text-sm text-amber-800 dark:text-amber-300">{format!("May be stale: {reason}")}</p> })).flatten()}
            {closure.map(|reason| view! { <p class="text-sm text-muted">{format!("Closed without an answer: {reason}")}</p> })}
            {d.context["superseded_by"].as_i64().map(|replacement| view! {
                <p class="text-xs text-muted">"Replaced by "<Go to={View::Decision { id: replacement }} class="underline">{format!("decision #{replacement}")}</Go></p>
            })}
            {answered.map(|a| view! { <p class="text-sm text-emerald-700 dark:text-emerald-400">{format!("Answered: {a}")}</p> })}
            {(!has_closure && !d.note.is_empty()).then(|| view! { <p class="text-sm text-zinc-600 dark:text-zinc-400">{format!("Note: {}", d.note)}</p> })}
            {move || error.get().map(|e| {
                let retry_plain = task && open && e.contains(c6_api::TASK_START_WITHOUT_WORKTREE);
                view! {
                    <ErrorBox message=e />
                    {retry_plain.then(|| view! {
                        <button class=format!("{BUTTON_QUIET} {TASK_SECONDARY} pointer-coarse:min-h-11") disabled=move || busy.get()
                            on:click=move |_| submit(Some(c6_api::TASK_START_WITHOUT_WORKTREE.into()), None)>
                            {c6_api::TASK_START_WITHOUT_WORKTREE}
                        </button>
                    })}
                }
            })}
            {open.then(|| if d.kind == "task" {
                let live = api::live();
                let proposing = Memo::new(move |_| live.sessions.with(|ss| ss.iter().find(|s| Some(&s.id) == task_session.read_value().as_ref()).cloned()));
                let session_title = Signal::derive(move || proposing.get().map(|s| s.title).filter(|t| !t.is_empty())
                    .or_else(|| task_session.get_value()).unwrap_or_else(|| "the proposing session".into()));
                let work_title = Signal::derive(move || proposing.get().and_then(|s| s.work).map(|w| w.title));
                view! { <TaskActions busy session_title work_title card_title=d.title.clone() realm=d.realm.clone() discussion=(id, expanded, toggle)
                    answer=Callback::new(move |(o, title)| submit(Some(o), title)) /> }.into_any()
            } else { view! {
                {values.get_value().into_iter().map(|(f, v)| {
                    let label = format!("{}{}", if f.label.is_empty() { f.name.clone() } else { f.label.clone() }, if f.required { " *" } else { "" });
                    let input = if !f.choices.is_empty() {
                        let choices = f.choices.iter().map(|c| (c.clone(), c.clone())).collect();
                        view! { <crate::util::Choices choices value=v optional=true /> }.into_any()
                    } else if f.kind == "long" {
                        view! { <textarea class=format!("{INPUT} h-20 text-sm") prop:value=move || v.get() on:input=move |ev| v.set(event_target_value(&ev))></textarea> }.into_any()
                    } else {
                        view! { <input class=INPUT prop:value=move || v.get() on:input=move |ev| v.set(event_target_value(&ev)) /> }.into_any()
                    };
                    view! { <label class="block space-y-1"><span class="text-xs text-muted">{label}</span>{input}</label> }
                }).collect_view()}
                <input class=format!("{INPUT} py-1 text-sm") placeholder="A note with your answer (optional)"
                    prop:value=move || note.get() on:input=move |ev| note.set(event_target_value(&ev)) />
                <div class="flex flex-wrap items-center gap-2">
                    {recommended.clone().map(|label| view! {
                        <button class=format!("{BUTTON} pointer-coarse:min-h-11") title=format!("Selects: {label}")
                            disabled=move || busy.get() on:click=move |_| answer(Some(label.clone()))>"Do what you recommend"</button>
                    })}
                    {d.options.iter().map(|o| {
                        let label = o.label.clone();
                        view! {
                            <button class=if structured { format!("{BUTTON_QUIET} pointer-coarse:min-h-11 max-w-full whitespace-normal") }
                                else if cleanup { format!("{BUTTON} min-h-11") } else { BUTTON.to_owned() }
                                title=o.does.clone() disabled=move || busy.get() on:click=move |_| answer(Some(label.clone()))>
                                {o.label.clone()}
                            </button>
                        }
                    }).collect_view()}
                    {(d.options.is_empty()).then(|| view! {
                        <button class=BUTTON disabled=move || busy.get() on:click=move |_| answer(None)>{if has_form { "Send" } else { "Settled" }}</button>
                    })}
                    {(!cleanup && !d.waiting && d.kind != "task").then(|| view! {
                        <button class=BUTTON_QUIET disabled=move || busy.get() on:click=start title="A session that helps you settle it, with its context">"Work on it"</button>
                        <button class=BUTTON_QUIET on:click=move |_| set(json!({"state": "snoozed", "snooze_until": now_ms() + 86_400_000}))>"Tomorrow"</button>
                        <button class=format!("{BUTTON_QUIET} text-muted") on:click=move |_| set(json!({"state": "dismissed"}))>"Dismiss"</button>
                    })}
                    {discussion_button(id, expanded, toggle, if structured { "Ask a question" } else { "Discuss" })}
                </div>
            }.into_any() })}
            {(!open && d.state == "dismissed").then(|| view! { <button class=BUTTON_QUIET on:click=move |_| set(json!({"state": "open"}))>"Reopen"</button> })}
            {(!open).then(|| discussion_toggle(id, expanded, toggle))}
            <CardDiscussion id open busy refresh expanded errors=discussion_errors />
        </section>
    }
}

fn case_markdown(text: &str) -> impl IntoView + use<> {
    view! { <div class="md min-w-0 text-zinc-700 dark:text-zinc-300" on:click=crate::mentions::link_clicks()
    inner_html=crate::markdown::to_html(text)></div> }
}

fn case_field(label: &'static str, text: &str) -> impl IntoView + use<> {
    let text = (!text.trim().is_empty()).then(|| case_markdown(text));
    text.map(|body| {
        view! {
            <div class="space-y-1"><h3 class="font-semibold">{label}</h3>{body}</div>
        }
    })
}

fn structured_case(d: &Decision, p: &DecisionPresentation, recommended: Option<&str>, deadline: Option<&str>) -> impl IntoView + use<> {
    let options = d.options.iter().map(|action| {
        let label = action.label.clone();
        let option = p.options.iter().find(|o| o.label == label);
        let does = option.map(|o| o.does.as_str()).filter(|s| !s.trim().is_empty()).unwrap_or(&action.does);
        let is_recommended = recommended == Some(label.as_str());
        let metadata = option.map(|option| {
            let reversibility = match (option.reversible, option.reversibility_note.as_deref()) {
                (Some(c6_api::DecisionReversibility::Yes), _) => Some("Yes"),
                (Some(c6_api::DecisionReversibility::No), _) => Some("No"),
                (Some(c6_api::DecisionReversibility::Partly), _) => Some("Partly"),
                (None, Some(_)) => Some("Partly"),
                (None, None) => None,
            };
            let cost = option.cost.clone();
            view! {
                {[ ("Pros", &option.pros), ("Cons", &option.cons) ].into_iter().filter(|(_, items)| !items.is_empty()).map(|(heading, items)| view! {
                    <div><span class="font-medium">{heading}</span>
                        <ul class="list-disc pl-5">{items.iter().map(|item| view! { <li>{item.clone()}</li> }).collect_view()}</ul>
                    </div>
                }).collect_view()}
                {reversibility.map(|r| view! { <div><span class="font-medium">"Reversible: "</span>{r}
                    {option.reversibility_note.as_ref().map(|note| format!(" — {note}"))}</div> })}
                {cost.map(|cost| view! { <div><span class="font-medium">"Cost: "</span>{cost}</div> })}
            }
        });
        view! {
            <li class="space-y-1 rounded border border-zinc-200 p-2 dark:border-zinc-800">
                <div class="flex flex-wrap items-baseline gap-x-2">
                    <span class="font-medium">{label}</span>
                    {is_recommended.then(|| view! { <span class="rounded bg-sky-100 px-1.5 text-xs text-sky-800 dark:bg-sky-950 dark:text-sky-200">"Recommended"</span> })}
                </div>
                {(!does.trim().is_empty()).then(|| case_markdown(does))}
                {metadata}
            </li>
        }
    }).collect_view();
    let recommendation = p.recommendation.as_ref().map(|r| {
        let confidence = match r.confidence {
            DecisionConfidence::Low => "Low confidence",
            DecisionConfidence::Medium => "Medium confidence",
            DecisionConfidence::High => "High confidence",
        };
        view! {
            <div class="space-y-1">
                <h3 class="font-semibold">"Recommendation"</h3>
                {recommended.map(|label| view! { <p class="font-medium">{label.to_owned()}</p> })}
                {(!r.why.trim().is_empty()).then(|| case_markdown(&r.why))}
                <p class="text-xs text-muted">{confidence}</p>
            </div>
        }
    });
    let details = p.details.trim();
    let legacy_document = d.document.trim();
    view! {
        <div data-decision-presentation="" class="space-y-3 text-sm">
            {case_field("Situation", &p.situation)}
            {case_field("Impact", &p.impact)}
            {(!d.options.is_empty()).then(|| view! {
                <div class="space-y-1"><h3 class="font-semibold">"Options"</h3><ul class="space-y-2">{options}</ul></div>
            })}
            {recommendation}
            {(!p.default_if_unanswered.trim().is_empty() || deadline.is_some()).then(|| view! {
                <div class="space-y-1">
                    <h3 class="font-semibold">"Default if unanswered"</h3>
                    {(!p.default_if_unanswered.trim().is_empty()).then(|| case_markdown(&p.default_if_unanswered))}
                    {deadline.map(|text| view! { <p class="text-amber-700 dark:text-amber-400">{text.to_owned()}</p> })}
                </div>
            })}
            {(!details.is_empty() || !legacy_document.is_empty() || !p.supersedes.is_empty()).then(|| view! {
                <details class="space-y-2">
                    <summary class="cursor-pointer font-medium">"Details"</summary>
                    {(!details.is_empty()).then(|| case_markdown(details))}
                    {(!legacy_document.is_empty() && legacy_document != details).then(|| case_markdown(legacy_document))}
                    {(!p.supersedes.is_empty()).then(|| view! { <p class="flex flex-wrap gap-x-2 text-xs text-muted">"Replaces"
                        {p.supersedes.iter().copied().map(|id| view! { <Go to={View::Decision { id }} class="underline">{format!("#{id}")}</Go> }).collect_view()}
                    </p> })}
                </details>
            })}
        </div>
    }
}

/// Shared by every kind of card, including closed cards. The history is loaded
/// even when collapsed so a revision remains visible without opening the thread.
#[component]
fn CardDiscussion(
    id: i64,
    open: bool,
    busy: RwSignal<bool>,
    refresh: Callback<()>,
    expanded: Signal<bool>,
    errors: RwSignal<std::collections::BTreeMap<i64, String>>,
) -> impl IntoView {
    let ws = use_workspace();
    let col = use_column();
    let thread = LocalResource::new(move || api::decision_discussion(id));
    let shown = RwSignal::new(None::<c6_api::DecisionDiscussion>);
    let error = Signal::derive(move || errors.with(|errors| errors.get(&id).cloned()));
    let text = RwSignal::new(String::new());
    Effect::new(move || {
        if let Some(Ok(d)) = thread.get() {
            shown.set(Some(d));
        }
    });
    let closed = Signal::derive(move || !open || shown.with(|d| d.as_ref().is_none_or(|d| d.closed)));
    let ask_session = Signal::derive(move || shown.with(|d| d.as_ref().is_some_and(|d| d.can_ask_session)));
    let send = Callback::new(move |side_chat: bool| {
        if busy.get_untracked() || closed.get_untracked() || text.with_untracked(|s| s.trim().is_empty()) {
            return;
        }
        let message = text.get_untracked();
        errors.update(|errors| {
            errors.remove(&id);
        });
        busy.set(true);
        spawn_local(async move {
            if side_chat {
                match api::decision_discussion_session(id, message).await {
                    Ok(s) => {
                        let view = View::session(s.id);
                        match col {
                            Some(c) => ws.open_after(c.tile, c.col, view),
                            None => ws.open(None, view, How::Beside),
                        }
                        text.set(String::new());
                    }
                    Err(e) => errors.update(|errors| {
                        errors.insert(id, e);
                    }),
                }
            } else {
                match api::discuss_decision(id, message).await {
                    Ok(d) => {
                        shown.set(Some(d));
                        text.set(String::new());
                        // Revisions change the proposal, never its answer.
                        refresh.run(());
                    }
                    Err(e) => discussion_failed(id, e, errors, Callback::new(move |()| thread.refetch()), refresh),
                }
            }
            busy.set(false);
        });
    });
    view! {
        <div class="space-y-2">
            {move || shown.get().filter(|d| !d.revisions.is_empty()).map(|d| discussion_revisions(d.revisions, now_ms()))}
            <Show when=move || expanded.get()>
                <div id=format!("decision-discussion-{id}") class="space-y-3 border-t border-zinc-200 pt-3 dark:border-zinc-800" aria-label="Card discussion">
                    <p class="text-xs text-muted">"Discuss the proposal or revise it. Only the answer buttons settle this card."</p>
                    <Suspense fallback=|| view! { <p class="text-xs text-muted">"Loading discussion…"</p> }>
                        {move || thread.get().and_then(Result::err).map(|e| view! { <ErrorBox message=e />
                            <button class=BUTTON_QUIET on:click=move |_| thread.refetch()>"Retry"</button> })}
                    </Suspense>
                    <div on:click=crate::mentions::link_clicks()>
                        {move || shown.get().map(|d| discussion_messages(d.messages, now_ms()))}
                    </div>
                    {move || error.get().map(|e| view! { <ErrorBox message=e /> })}
                    <Show when=move || shown.with(|d| d.is_some())>
                        {discussion_composer(closed, busy, text, ask_session, send)}
                    </Show>
                </div>
            </Show>
        </div>
    }
}

/// A revision or user message may have committed before the model failed.
/// Reload both durable history and the current proposal without losing why
/// the turn failed when the card's new version replaces its old component.
fn discussion_failed(
    id: i64,
    error: String,
    errors: RwSignal<std::collections::BTreeMap<i64, String>>,
    refetch: Callback<()>,
    refresh: Callback<()>,
) {
    errors.update(|errors| {
        errors.insert(id, error);
    });
    refetch.run(());
    refresh.run(());
}

fn discussion_toggle(id: i64, expanded: Signal<bool>, toggle: Callback<()>) -> impl IntoView {
    discussion_button(id, expanded, toggle, "Discuss")
}

fn discussion_button(id: i64, expanded: Signal<bool>, toggle: Callback<()>, label: &'static str) -> impl IntoView {
    view! {
        <button class=format!("{BUTTON_QUIET} text-muted pointer-coarse:min-h-11") aria-controls=format!("decision-discussion-{id}")
            aria-expanded=move || expanded.get().to_string() on:click=move |_| toggle.run(())>{label}</button>
    }
}

fn discussion_messages(messages: Vec<c6_api::DecisionDiscussionMessage>, now: i64) -> impl IntoView {
    view! {
        <div class="max-h-80 space-y-3 overflow-y-auto" role="log" aria-label="Discussion messages">
            {messages.into_iter().map(|m| view! {
                <div class="space-y-1">
                    <p class="text-xs text-muted">{if m.role == "user" { "You" } else { "Assistant" }}" · "{ago(now - m.created_at)}</p>
                    <div class="md text-sm" inner_html=crate::markdown::to_html(&m.text)></div>
                    <crate::components::CopyButton text=m.text.clone() label="Copy discussion message" />
                </div>
            }).collect_view()}
        </div>
    }
}

struct RevisionField {
    label: String,
    before: String,
    after: String,
    long: bool,
}

fn revision_fields(before: &serde_json::Value, after: &serde_json::Value) -> Vec<RevisionField> {
    let text = |value: Option<&serde_json::Value>| match value {
        Some(serde_json::Value::String(s)) if !s.is_empty() => s.clone(),
        Some(serde_json::Value::Bool(b)) => if *b { "Yes" } else { "No" }.into(),
        Some(serde_json::Value::Array(a)) if !a.is_empty() => a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>().join(", "),
        _ => "None".into(),
    };
    let mut fields: Vec<_> = [
        ("Title", "/title", false),
        ("Why", "/document", true),
        ("What the new session is told", "/context/prompt", true),
        ("Labels", "/context/labels", false),
        ("Worktree", "/context/worktree", false),
        // Ordinary decisions may revise explanatory context, never action data.
        ("Context", "/context/discussion", true),
    ]
    .into_iter()
    .filter_map(|(label, path, long)| {
        let (old, new) = (before.pointer(path), after.pointer(path));
        (old != new).then(|| RevisionField { label: label.into(), before: text(old), after: text(new), long })
    })
    .collect();
    let mut changed = |label: String, path: &str, long| {
        let (old, new) = (text(before.pointer(path)), text(after.pointer(path)));
        if old != new {
            fields.push(RevisionField { label, before: old, after: new, long });
        }
    };
    let option_count =
        |path| [before, after].into_iter().filter_map(|v| v.pointer(path)?.as_array().map(Vec::len)).max().unwrap_or_default();
    for i in 0..option_count("/options") {
        for (field, label, long) in [("label", "label", false), ("does", "effect", true)] {
            changed(format!("Option {} {label}", i + 1), &format!("/options/{i}/{field}"), long);
        }
    }
    // Backfill records the structured presentation alongside the original
    // case. Show readable fields, not the entire context or bound action data.
    for (label, path, long) in [
        ("Question", "/presentation/question", false),
        ("Situation", "/presentation/situation", true),
        ("Impact", "/presentation/impact", true),
        ("Recommended option", "/presentation/recommendation/option", false),
        ("Recommendation rationale", "/presentation/recommendation/why", true),
        ("Recommendation confidence", "/presentation/recommendation/confidence", false),
        ("Default if unanswered", "/presentation/default_if_unanswered", true),
        ("Details", "/presentation/details", true),
    ] {
        changed(label.into(), path, long);
    }
    for i in 0..option_count("/presentation/options") {
        for (field, label) in [
            ("pros", "pros"),
            ("cons", "cons"),
            ("reversible", "reversibility"),
            ("reversibility_note", "reversibility note"),
            ("cost", "cost"),
        ] {
            changed(format!("Option {} {label}", i + 1), &format!("/presentation/options/{i}/{field}"), true);
        }
    }
    fields
}

const REVISION_REMOVED: &str = "text-red-700/75 dark:text-red-300/75";
const REVISION_ADDED: &str = "rounded bg-emerald-50 text-emerald-800 dark:bg-emerald-950 dark:text-emerald-200";

fn revision_comparison(field: RevisionField) -> impl IntoView {
    let comparison = if !field.long {
        view! {
            <p class="leading-relaxed"><del class="text-muted">{field.before}</del>" → "<span>{field.after}</span></p>
        }
        .into_any()
    } else if let Some(words) = word_diff(&field.before, &field.after) {
        // Own the words before constructing the retained view. Text nodes,
        // not inner_html: model-supplied markup must remain escaped.
        let words = words
            .into_iter()
            .enumerate()
            .map(|(i, change)| {
                let word = match change {
                    WordChange::Same(s) => view! { <span>{s.to_owned()}</span> }.into_any(),
                    WordChange::Removed(s) => view! { <del class=REVISION_REMOVED>{s.to_owned()}</del> }.into_any(),
                    WordChange::Added(s) => view! { <ins class=format!("{REVISION_ADDED} no-underline")>{s.to_owned()}</ins> }.into_any(),
                };
                view! { {if i == 0 { "" } else { " " }}{word} }
            })
            .collect_view();
        view! { <p class="leading-relaxed">{words}</p> }.into_any()
    } else {
        view! {
            <div class="max-h-48 space-y-2 overflow-auto" role="region" aria-label="Long text comparison" tabindex="0">
                <p class=format!("whitespace-pre-wrap {REVISION_REMOVED}")><span class="font-medium">"Before: "</span>{field.before}</p>
                <p class=format!("whitespace-pre-wrap {REVISION_ADDED}")><span class="font-medium">"After: "</span>{field.after}</p>
            </div>
        }
        .into_any()
    };
    view! { <div class="space-y-1"><p class="font-medium">{field.label}</p>{comparison}</div> }
}

fn discussion_revisions(mut revisions: Vec<c6_api::DecisionRevision>, now: i64) -> impl IntoView {
    revisions.reverse();
    revisions.sort_by_key(|r| std::cmp::Reverse(r.created_at));
    view! {
        <details class="text-xs">
            <summary class="cursor-pointer text-muted">"Card revisions"</summary>
            <ol class="mt-2 space-y-2" aria-label="Card revision history">
                {revisions.into_iter().enumerate().map(|(i, r)| view! {
                    <li>
                        <details open=i == 0 class="rounded border border-zinc-200 p-2 dark:border-zinc-800">
                            <summary class="cursor-pointer text-muted">{ago(now - r.created_at)}</summary>
                            <div class="mt-2 space-y-3">
                                {{
                                    let fields = revision_fields(&r.before, &r.after);
                                    if fields.is_empty() {
                                        view! { <p class="text-muted">"No wording changes to display."</p> }.into_any()
                                    } else {
                                        fields.into_iter().map(revision_comparison).collect_view().into_any()
                                    }
                                }}
                            </div>
                        </details>
                    </li>
                }).collect_view()}
            </ol>
        </details>
    }
}

fn discussion_composer(
    closed: Signal<bool>,
    busy: RwSignal<bool>,
    text: RwSignal<String>,
    ask_session: Signal<bool>,
    send: Callback<bool>,
) -> impl IntoView {
    view! {
        <Show when=move || !closed.get() fallback=|| view! { <p class="text-xs text-muted">"This discussion is read-only."</p> }>
            <form class="space-y-2" on:submit=move |ev| { ev.prevent_default(); send.run(false); }>
                <textarea class=format!("{INPUT} h-20 text-sm") aria-label="Message about this card" placeholder="Ask about the proposal or suggest a change…"
                    disabled=move || busy.get() prop:value=move || text.get() on:input=move |ev| text.set(event_target_value(&ev))></textarea>
                <div class="flex flex-wrap items-center gap-2">
                    <button type="submit" class=BUTTON disabled=move || busy.get() || text.with(|s| s.trim().is_empty())>
                        {move || if busy.get() { "Working…" } else { "Send to discussion" }}
                    </button>
                    <Show when=move || ask_session.get()>
                        <button type="button" class=BUTTON_QUIET disabled=move || busy.get() || text.with(|s| s.trim().is_empty())
                            title="Open a side chat that re-reads the source session's full context, with this message" on:click=move |_| send.run(true)>"Ask the session that raised it"</button>
                    </Show>
                </div>
            </form>
        </Show>
    }
}

/// The approval's frozen selection, not a fresh query. Keep only the list
/// scrollable so the question and the answer buttons remain reachable.
fn archive_cleanup_body(docs: Vec<c6_api::docs_archive::ArchiveDocCandidate>, reason: String, realm: String) -> impl IntoView {
    view! {
        <div class="min-w-0 space-y-2 text-sm [overflow-wrap:anywhere]">
            <p>{format!("{} documents. {}", docs.len(), reason)}</p>
            <div class="max-h-64 overflow-y-auto rounded-md border border-zinc-200 outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-sky-500 dark:border-zinc-800"
                role="region" aria-label="Documents to archive" tabindex="0">
                <ul class="divide-y divide-zinc-200 dark:divide-zinc-800">
                    {docs.into_iter().map(|doc| {
                        let href = format!("/r/{realm}/docs/{}", doc.id);
                        view! {
                            <li class="min-h-11 space-y-1 px-3 py-2">
                                <a href=href class="block break-words font-medium text-sky-700 hover:underline dark:text-sky-400">{doc.title}</a>
                                {if doc.reasons.is_empty() {
                                    view! { <p class="text-xs text-muted">"Not used anywhere else"</p> }.into_any()
                                } else {
                                    view! { <p class="break-words text-xs text-amber-700 dark:text-amber-400">{doc.reasons.join("; ")}</p> }.into_any()
                                }}
                            </li>
                        }
                    }).collect_view()}
                </ul>
            </div>
            <p class="text-xs text-muted">"Allow archives only these documents, once. Gone or already archived docs are skipped and reported. Not now archives nothing. No ongoing permission is granted."</p>
        </div>
    }
}

/// Keep the execution report on the saved card, even when the asking session
/// was archived and correctly refuses the usual result notification.
fn archive_cleanup_outcome(context: serde_json::Value, realm: String) -> impl IntoView {
    let result = serde_json::from_value::<c6_api::docs_archive::ArchiveDocsResult>(context["archive_result"].clone()).ok();
    let error = context["archive_error"].as_str().map(str::to_owned);
    let docs =
        serde_json::from_value::<Vec<c6_api::docs_archive::ArchiveDocCandidate>>(context["archive_docs"].clone()).unwrap_or_default();
    view! {
        {result.map(|result| {
            let summary = format!("Cleanup result: {} archived; {} not archived.", result.archived.len(), result.skipped.len());
            let rows = result.archived.into_iter().map(|id| (id, "Archived".to_owned()))
                .chain(result.skipped.into_iter().map(|doc| (doc.id, doc.reason)));
            view! {
                <div class="mt-3 min-w-0 space-y-2 text-sm [overflow-wrap:anywhere]" role="status">
                    <p class="font-medium">{summary}</p>
                    <ul class="max-h-64 space-y-1 overflow-y-auto rounded-md outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-sky-500" aria-label="Document cleanup results" tabindex="0">
                        {rows.map(|(id, outcome)| {
                            let title = docs.iter().find(|doc| doc.id == id).map(|doc| doc.title.clone()).unwrap_or_else(|| id.clone());
                            view! {
                                <li class="break-words">
                                    <a href=format!("/r/{realm}/docs/{id}") class="text-sky-700 hover:underline dark:text-sky-400">{title}</a>
                                    {format!(": {outcome}")}
                                </li>
                            }
                        }).collect_view()}
                    </ul>
                </div>
            }
        })}
        {error.map(|message| view! { <div class="mt-3"><ErrorBox message=format!("Document cleanup failed: {message}") /></div> })}
    }
}

/// Task labels are presentation only: keep the existing answers understood by
/// the head, including cards raised before the controls were restyled.
#[derive(Clone, Copy)]
enum TaskAction {
    Start,
    Here,
    Save,
    SaveNew,
    NotNow,
}

impl TaskAction {
    fn option(self) -> &'static str {
        match self {
            Self::Start => "Start it",
            Self::Here => "Do it here",
            Self::Save => "Add to this work",
            Self::SaveNew => "Add as new work",
            Self::NotNow => "Not now",
        }
    }
}

// An inset outline keeps secondary buttons exactly as tall as the primary.
const TASK_SECONDARY: &str = "ring-1 ring-inset ring-zinc-300 disabled:opacity-50 dark:ring-zinc-600";

/// One wrapping action row in the transcript and Decisions. The uncommon
/// destination picker lives in a portal, outside the tile and composer.
#[component]
fn TaskActions(
    busy: RwSignal<bool>,
    session_title: Signal<String>,
    work_title: Signal<Option<String>>,
    card_title: String,
    realm: String,
    answer: Callback<(String, Option<String>)>,
    discussion: (i64, Signal<bool>, Callback<()>),
) -> impl IntoView {
    let chooser = RwSignal::new(false);
    let realm = StoredValue::new(realm);
    let card_title = StoredValue::new(card_title);
    let trigger = NodeRef::<leptos::html::Button>::new();
    let close = Callback::new(move |()| {
        chooser.set(false);
        if let Some(button) = trigger.get() {
            let _ = button.focus();
        }
    });
    view! {
        {task_actions(busy, session_title, work_title, Callback::new(move |o| answer.run((o, None))), chooser, trigger, Some(discussion))}
        <Show when=move || chooser.get()>
            <TaskWorkChooser busy realm=realm.get_value() card_title=card_title.get_value() answer=Callback::new(move |option| {
                close.run(());
                answer.run(option);
            }) close />
        </Show>
    }
}

fn task_actions(
    busy: RwSignal<bool>,
    session_title: Signal<String>,
    work_title: Signal<Option<String>>,
    answer: Callback<String>,
    chooser: RwSignal<bool>,
    trigger: NodeRef<leptos::html::Button>,
    discussion: Option<(i64, Signal<bool>, Callback<()>)>,
) -> impl IntoView {
    let act = move |action: TaskAction| answer.run(action.option().into());
    let save_title = move || {
        work_title
            .get()
            .map(|w| format!("A to-do in “{w}”, to start later"))
            .unwrap_or_else(|| "A to-do in the session's work, to start later (new work if it belongs to none)".into())
    };
    view! {
        <div class="flex flex-wrap items-center gap-2">
            <button class=format!("{BUTTON} pointer-coarse:min-h-11") disabled=move || busy.get()
                title="A new session does it, with the prompt shown above"
                on:click=move |_| act(TaskAction::Start)>"Start session"</button>
            <button class=format!("{BUTTON_QUIET} {TASK_SECONDARY} pointer-coarse:min-h-11") disabled=move || busy.get()
                title=move || format!("The session that proposed it, {}, does it after what it's doing now", session_title.get())
                on:click=move |_| act(TaskAction::Here)>"Do it here"</button>
            <button class=format!("{BUTTON_QUIET} {TASK_SECONDARY} pointer-coarse:min-h-11") disabled=move || busy.get()
                title=save_title on:click=move |_| act(TaskAction::Save)>"Save for later"</button>
            <button class=format!("{BUTTON_QUIET} text-muted pointer-coarse:min-h-11") disabled=move || busy.get()
                title="Put this card away" on:click=move |_| act(TaskAction::NotNow)>"Not now"</button>
            <button node_ref=trigger class="rounded-md px-1 py-1.5 text-xs text-muted hover:underline disabled:opacity-50 pointer-coarse:min-h-11"
                disabled=move || busy.get() aria-haspopup="dialog" aria-expanded=move || chooser.get().to_string()
                on:click=move |_| chooser.set(true)>"Save elsewhere…"</button>
            {discussion.map(|(id, expanded, toggle)| discussion_toggle(id, expanded, toggle))}
        </div>
    }
}

#[component]
fn TaskWorkChooser(
    busy: RwSignal<bool>,
    realm: String,
    card_title: String,
    answer: Callback<(String, Option<String>)>,
    close: Callback<()>,
) -> impl IntoView {
    let realm = StoredValue::new(realm);
    let works = crate::resources::local(move || api::task_work_list(realm.get_value()));
    let query = RwSignal::new(String::new());
    let search = NodeRef::<leptos::html::Input>::new();
    let naming = RwSignal::new(false);
    let title = RwSignal::new(card_title);
    let name = NodeRef::<leptos::html::Input>::new();
    Effect::new(move || {
        if let Some(input) = search.get() {
            let _ = input.focus();
        }
    });
    Effect::new(move || {
        if let Some(input) = name.get() {
            let _ = input.focus();
            input.select();
        }
    });
    let rows =
        Signal::derive(move || task_work_options(&works.get().and_then(Result::ok).unwrap_or_default(), &realm.get_value(), &query.get()));
    view! {
        <leptos::portal::Portal>
            <div class="fixed inset-0 z-50 flex items-center justify-center bg-black/40 p-4" on:click=move |_| close.run(())
                on:keydown=move |ev| if ev.key() == "Escape" { ev.stop_propagation(); close.run(()); }>
                <div role="dialog" aria-modal="true" aria-label="Save elsewhere"
                    class="flex max-h-[80dvh] w-full max-w-lg flex-col gap-3 overflow-hidden rounded-lg bg-white p-4 text-left shadow-xl dark:bg-zinc-900"
                    on:click=|ev| ev.stop_propagation()>
                    <div class="flex shrink-0 items-center gap-2">
                        <h2 class="flex-1 font-medium">"Save elsewhere"</h2>
                        <button class=format!("{BUTTON_QUIET} pointer-coarse:min-h-11") aria-label="Close" on:click=move |_| close.run(())>{crate::icons::x()}</button>
                    </div>
                    <Show when=move || naming.get() fallback=move || view! {
                    <input node_ref=search class=format!("{INPUT} shrink-0") type="search" aria-label="Search open work" placeholder="Search open work…"
                        prop:value=move || query.get() on:input=move |ev| query.set(event_target_value(&ev)) />
                    <div class="min-h-0 overflow-y-auto">
                        {task_work_choices(busy, rows, Callback::new(move |o| answer.run((o, None))), Callback::new(move |()| naming.set(true)))}
                        <Suspense fallback=|| view! { <p class="p-2 text-sm text-muted">"Loading work…"</p> }>
                            {move || works.get().map(|r| match r {
                                Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                                Ok(_) => view! { <Show when=move || rows.get().is_empty()><p class="p-2 text-sm text-muted">"No matching open work."</p></Show> }.into_any(),
                            })}
                        </Suspense>
                    </div>
                    }>
                        <form class="min-h-0 space-y-3 overflow-y-auto" on:submit=move |ev| {
                            ev.prevent_default();
                            if !busy.get_untracked() && !title.with_untracked(|t| t.trim().is_empty()) {
                                answer.run((TaskAction::SaveNew.option().into(), Some(title.get_untracked())));
                            }
                        }>
                            <label class="block space-y-1 text-sm">
                                <span>"Work name"</span>
                                <input node_ref=name class=format!("{INPUT} w-full") type="text" aria-label="Work name"
                                    prop:value=move || title.get() on:input=move |ev| title.set(event_target_value(&ev)) />
                            </label>
                            <div class="flex flex-wrap gap-2">
                                <button type="submit" class=format!("{BUTTON} pointer-coarse:min-h-11")
                                    disabled=move || busy.get() || title.with(|t| t.trim().is_empty())>"Create work"</button>
                                <button type="button" class=format!("{BUTTON_QUIET} pointer-coarse:min-h-11") on:click=move |_| close.run(())>"Cancel"</button>
                            </div>
                        </form>
                    </Show>
                </div>
            </div>
        </leptos::portal::Portal>
    }
}

fn task_work_options(works: &[c6_api::work::WorkItem], realm: &str, query: &str) -> Vec<(String, String)> {
    let query = query.trim().to_lowercase();
    works
        .iter()
        .filter(|w| w.realm == realm && w.fields.status == "open" && w.fields.title.to_lowercase().contains(&query))
        .map(|w| (format!("Add to work:{}", w.id), w.fields.title.clone()))
        .collect()
}

fn task_work_choices(
    busy: RwSignal<bool>,
    rows: Signal<Vec<(String, String)>>,
    answer: Callback<String>,
    new: Callback<()>,
) -> impl IntoView {
    let class = "block w-full break-words rounded-md px-3 py-2 text-left text-sm hover:bg-zinc-100 disabled:opacity-50 pointer-coarse:min-h-11 dark:hover:bg-zinc-800";
    view! {
        <button class=class disabled=move || busy.get() on:click=move |_| new.run(())>"New work"</button>
        <For each=move || rows.get() key=|(option, _)| option.clone() let:row>
            <button class=class disabled=move || busy.get() on:click=move |_| answer.run(row.0.clone())>{row.1}</button>
        </For>
    }
}

/// Facts (by id) with what to do about each: confirm, retire, correct.
#[component]
pub fn FactList(ids: Vec<String>, #[prop(optional)] on_change: Option<Callback<()>>) -> impl IntoView {
    let ids = StoredValue::new(ids);
    let tick = RwSignal::new(0u32);
    let facts = LocalResource::new(move || {
        tick.track();
        api::rpc_as::<Vec<c6_api::Fact>>("memex.knowledge.get", json!({"ids": ids.get_value()}))
    });
    let changed = move || {
        tick.update(|t| *t += 1);
        if let Some(c) = on_change {
            c.run(());
        }
    };
    view! {
        <Suspense fallback=|| ()>
            {move || facts.get().map(|r| match r {
                Err(e) => view! { <ErrorBox message=e /> }.into_any(),
                Ok(fs) => view! {
                    <ul class="space-y-2">{fs.into_iter().map(|f| view! { <FactRow f on_change=Callback::new(move |()| changed()) /> }).collect_view()}</ul>
                }.into_any(),
            })}
        </Suspense>
    }
}

pub fn status_tone(status: &str) -> &'static str {
    match status {
        "reviewed" => "bg-emerald-100 text-emerald-800 dark:bg-emerald-950 dark:text-emerald-300",
        "verified" => "bg-sky-100 text-sky-800 dark:bg-sky-950 dark:text-sky-300",
        "observed" => "bg-zinc-100 text-zinc-700 dark:bg-zinc-800 dark:text-zinc-300",
        "inferred" => "bg-violet-100 text-violet-800 dark:bg-violet-950 dark:text-violet-300",
        "disputed" => "bg-amber-100 text-amber-900 dark:bg-amber-950 dark:text-amber-200",
        _ => "bg-zinc-100 text-muted line-through dark:bg-zinc-900",
    }
}

#[component]
pub fn FactRow(f: c6_api::Fact, on_change: Callback<()>) -> impl IntoView {
    let id = StoredValue::new(f.id.clone());
    let fixing = RwSignal::new(false);
    let text = RwSignal::new(f.claim.clone());
    let error = RwSignal::new(None::<String>);
    let send = move |body: serde_json::Value| {
        spawn_local(async move {
            let mut b = body;
            b["id"] = json!(id.get_value());
            match api::rpc("memex.knowledge.set", b).await {
                Ok(_) => on_change.run(()),
                Err(e) => error.set(Some(e)),
            }
        });
    };
    let current = f.valid_to.is_none();
    let last = f.evidence.last().cloned().unwrap_or_default();
    view! {
        <li class="space-y-1 rounded-md bg-zinc-50 p-2 text-sm dark:bg-zinc-900">
            <div class="flex flex-wrap items-center gap-2">
                <span class=format!("rounded px-1.5 text-[11px] {}", status_tone(&f.status))>{f.status.clone()}</span>
                <span class="text-[11px] text-muted">{f.volatility.clone()}{f.due.then_some(" · due")}</span>
                {(!f.labels.is_empty()).then(|| view! { <span class="text-[11px] text-muted">{format!("only {}", f.labels.join(", "))}</span> })}
            </div>
            <p>{f.negative.then_some("NOT: ")}{f.claim.clone()}</p>
            {(!f.conditions.is_empty()).then(|| view! { <p class="text-xs text-muted">{format!("when: {}", f.conditions)}</p> })}
            {f.check.clone().map(|c| view! { <p class="font-mono text-[11px] text-muted">{format!("check: {}", c.command)}</p> })}
            {(!last.is_null()).then(|| {
                let what = [last["command"].as_str(), last["source"].as_str()].into_iter().flatten().filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" · ");
                view! {
                    <details class="text-xs text-muted">
                        <summary class="cursor-pointer">{format!("evidence ({}) {}", f.evidence.len(), last["by"].as_str().unwrap_or(""))}</summary>
                        <p class="font-mono">{what}</p>
                        <pre class="max-h-40 overflow-auto whitespace-pre-wrap">{last["excerpt"].as_str().unwrap_or("").to_owned()}</pre>
                    </details>
                }
            })}
            {move || error.get().map(|e| view! { <p class="text-xs text-red-600">{e}</p> })}
            {current.then(|| view! {
                <div class="flex flex-wrap gap-2 text-xs">
                    {(f.status != "reviewed").then(|| view! { <button class="text-emerald-700 hover:underline dark:text-emerald-400" on:click=move |_| send(json!({"status": "reviewed"}))>"Confirm"</button> })}
                    <button class="text-sky-700 hover:underline dark:text-sky-400" on:click=move |_| fixing.update(|x| *x = !*x)>"Correct"</button>
                    <button class="text-red-600 hover:underline" on:click=move |_| send(json!({"status": "retired"}))>"No longer true"</button>
                </div>
            })}
            {move || fixing.get().then(|| view! {
                <div class="flex gap-2">
                    <input class=format!("{INPUT} min-w-0 flex-1 py-1 text-sm") prop:value=move || text.get() on:input=move |ev| text.set(event_target_value(&ev)) />
                    <button class=BUTTON on:click=move |_| send(json!({"claim": text.get_untracked()}))>"Save"</button>
                </div>
            })}
        </li>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_discussion_refetches_history_and_card_without_losing_its_error() {
        let owner = Owner::new();
        owner.with(|| {
            let errors = RwSignal::new(std::collections::BTreeMap::from([(7, "Another card's error".to_owned())]));
            let fetched = RwSignal::new(Vec::<&str>::new());
            discussion_failed(
                42,
                "Model failed after revising the card".into(),
                errors,
                Callback::new(move |()| fetched.update(|calls| calls.push("history"))),
                Callback::new(move |()| {
                    assert_eq!(
                        errors.with_untracked(|errors| errors.get(&42).cloned()).as_deref(),
                        Some("Model failed after revising the card")
                    );
                    fetched.update(|calls| calls.push("card"));
                }),
            );
            assert_eq!(fetched.get_untracked(), ["history", "card"]);
            // A replacement card reads the same parent-owned state.
            let replacement_error = Signal::derive(move || errors.with(|errors| errors.get(&42).cloned()));
            assert_eq!(replacement_error.get_untracked().as_deref(), Some("Model failed after revising the card"));
            assert_eq!(errors.with_untracked(|errors| errors.get(&7).cloned()).as_deref(), Some("Another card's error"));
        });
    }

    #[test]
    fn discussion_control_is_quiet_and_exposes_its_inline_thread() {
        for expanded in [false, true] {
            let owner = Owner::new();
            let html = owner.with(|| discussion_toggle(42, Signal::stored(expanded), Callback::new(|()| ())).to_html());
            assert!(html.contains(">Discuss</button>"));
            assert!(html.contains("text-muted"));
            assert!(html.contains("pointer-coarse:min-h-11"));
            assert!(html.contains("aria-controls=\"decision-discussion-42\""));
            assert!(html.contains(&format!("aria-expanded=\"{expanded}\"")));
        }
    }

    #[test]
    fn word_diff_handles_replacements_insertions_deletions_and_repeated_words() {
        use WordChange::{Added, Removed, Same};
        assert_eq!(word_diff("keep old shim", "keep public shim"), Some(vec![Same("keep"), Removed("old"), Added("public"), Same("shim")]));
        assert_eq!(word_diff("", "new words"), Some(vec![Added("new"), Added("words")]));
        assert_eq!(word_diff("old words", ""), Some(vec![Removed("old"), Removed("words")]));
        assert_eq!(word_diff("", ""), Some(vec![]));
        assert_eq!(word_diff("a b a", "a a"), Some(vec![Same("a"), Removed("b"), Same("a")]));
        assert_eq!(word_diff("garder café", "garder thé"), Some(vec![Same("garder"), Removed("café"), Added("thé")]));
        assert_eq!(word_diff("same words", "same words"), Some(vec![Same("same"), Same("words")]));
    }

    #[test]
    fn word_diff_bounds_lcs_work_by_characters_in_either_input() {
        let limit = "é".repeat(4000);
        assert!(word_diff(&limit, "short").is_some());
        let long = format!("{limit}é");
        assert_eq!(word_diff(&long, "short"), None);
        assert_eq!(word_diff("short", &long), None);
        let owner = Owner::new();
        let html = owner.with(|| {
            revision_comparison(RevisionField { label: "Why".into(), before: long.clone(), after: "short".into(), long: true }).to_html()
        });
        assert!(html.contains("Before: ") && html.contains("After: "));
        assert!(html.contains("Long text comparison") && html.contains("tabindex=\"0\""));
        assert!(!html.contains("<del") && !html.contains("<ins"));
    }

    #[test]
    fn whitespace_only_revisions_keep_the_original_formatting_visible() {
        let before = "Run:\n    first\n    second";
        let after = "Run: first second";
        assert_eq!(word_diff(before, after), None);
        let fields = revision_fields(&json!({"context":{"prompt":before}}), &json!({"context":{"prompt":after}}));
        assert_eq!(fields.len(), 1);
        let owner = Owner::new();
        let html = owner.with(|| revision_comparison(fields.into_iter().next().unwrap()).to_html());
        assert!(html.contains(before) && html.contains(after));
        assert_eq!(html.matches("whitespace-pre-wrap").count(), 2);
    }

    #[test]
    fn revision_fields_select_only_changed_editable_fields_with_plain_labels() {
        let before = json!({"title":"Old", "document":"Why", "context":{"prompt":"Prompt", "labels":["cleanup"], "worktree":false, "session":"one"}});
        let mut after = before.clone();
        assert!(revision_fields(&before, &after).is_empty());
        after["context"]["session"] = json!("two");
        assert!(revision_fields(&before, &after).is_empty(), "unchanged wording must not repeat action data");
        after["title"] = json!("New");
        after["document"] = json!("New why");
        after["context"]["prompt"] = json!("New prompt");
        after["context"]["labels"] = json!(["compatibility", "retry"]);
        after["context"]["worktree"] = json!(true);
        let fields = revision_fields(&before, &after);
        assert_eq!(
            fields.iter().map(|f| f.label.as_str()).collect::<Vec<_>>(),
            ["Title", "Why", "What the new session is told", "Labels", "Worktree"]
        );
        assert_eq!(fields.iter().map(|f| f.long).collect::<Vec<_>>(), [false, true, true, false, false]);
        assert_eq!((&fields[3].before[..], &fields[3].after[..]), ("cleanup", "compatibility, retry"));
        assert_eq!((&fields[4].before[..], &fields[4].after[..]), ("No", "Yes"));
        let ordinary = revision_fields(&json!({}), &json!({"context":{"discussion":"Explanation"}}));
        assert_eq!(ordinary.len(), 1);
        assert_eq!(
            (ordinary[0].label.as_str(), ordinary[0].before.as_str(), ordinary[0].after.as_str()),
            ("Context", "None", "Explanation")
        );
    }

    #[test]
    fn backfill_revision_shows_option_and_presentation_changes_without_action_context() {
        let before = json!({
            "options": [
                {"label":"Allow", "does":"Record an agreement", "action":"internal-action-1"},
                {"label":"Keep", "does":"Leave settings alone"}
            ],
            "presentation": null,
            "context": {"action":"internal-context-1"}
        });
        let after = json!({
            "options": [
                {"label":"Agree in Settings", "does":"Record agreement only", "action":"internal-action-2"},
                {"label":"Keep", "does":"Leave settings alone"}
            ],
            "presentation": {
                "question":"Record agreement?", "situation":"A setting needs review.", "impact":"No policy will change.",
                "recommendation":{"option":"Agree in Settings", "why":"This records intent.", "confidence":"medium"},
                "default_if_unanswered":"Keep current settings.", "details":"<script>sample</script>",
                "options":[{"pros":["Leaves permission intact"], "cons":[], "cost":null}]
            },
            "context": {"action":"internal-context-2"}
        });
        let fields = revision_fields(&before, &after);
        assert_eq!(
            fields.iter().map(|f| f.label.as_str()).collect::<Vec<_>>(),
            [
                "Option 1 label",
                "Option 1 effect",
                "Question",
                "Situation",
                "Impact",
                "Recommended option",
                "Recommendation rationale",
                "Recommendation confidence",
                "Default if unanswered",
                "Details",
                "Option 1 pros",
            ]
        );
        assert_eq!((fields[0].before.as_str(), fields[0].after.as_str()), ("Allow", "Agree in Settings"));
        assert_eq!((fields[1].before.as_str(), fields[1].after.as_str()), ("Record an agreement", "Record agreement only"));
        let owner = Owner::new();
        let html = owner.with(|| discussion_revisions(vec![c6_api::DecisionRevision { before, after, created_at: 1 }], 2).to_html());
        assert!(html.contains("Option 1 effect") && html.contains("Recommendation rationale"));
        assert!(html.contains("&lt;script&gt;sample&lt;/script&gt;"));
        assert!(!html.contains("<script>") && !html.contains("internal-action") && !html.contains("internal-context"));
    }

    #[test]
    fn discussion_revision_history_is_readable_escaped_and_newest_first() {
        let owner = Owner::new();
        let html = owner.with(|| {
            discussion_revisions(
                vec![
                    c6_api::DecisionRevision {
                        before: json!({"title": "Old <title>", "context": {"prompt": "Original task"}}),
                        after: json!({"title": "New title", "context": {"prompt": "Revised task"}}),
                        created_at: 1,
                    },
                    c6_api::DecisionRevision {
                        before: json!({"title": "New title", "document":"Keep old <script>shim</script>"}),
                        after: json!({"title": "Latest title", "document":"Keep public shim"}),
                        created_at: 2000,
                    },
                ],
                3000,
            )
            .to_html()
        });
        assert!(html.contains("Card revisions"));
        assert!(html.contains("Card revision history"));
        assert!(html.contains(">Title</p>") && html.contains(">Why</p>"));
        assert!(html.contains("What the new session is told"));
        assert!(html.contains("Old &lt;title&gt;"));
        assert!(html.contains("&lt;script&gt;shim&lt;/script&gt;"));
        assert!(!html.contains("<script>") && !html.contains("<pre"));
        assert!(html.contains("<del") && html.contains("<ins") && html.contains(" → "));
        assert!(html.contains(REVISION_REMOVED) && html.contains(REVISION_ADDED));
        assert!(html.find("Latest title").unwrap() < html.find("Old &lt;title&gt;").unwrap());
        let details: Vec<_> = html.split("<details").skip(1).map(|s| s.split('>').next().unwrap()).collect();
        assert_eq!(details.len(), 3);
        assert!(!details[0].contains("open"), "the marker starts collapsed");
        assert!(details[1].contains("open"), "the latest revision starts expanded within the marker");
        assert!(!details[2].contains("open"), "older revisions start collapsed");
    }

    #[test]
    fn discussion_history_keeps_both_speakers_and_renders_safe_markdown() {
        let owner = Owner::new();
        let html = owner.with(|| {
            discussion_messages(
                vec![
                    c6_api::DecisionDiscussionMessage { role: "user".into(), text: "Why **this task**?".into(), created_at: 1 },
                    c6_api::DecisionDiscussionMessage {
                        role: "assistant".into(),
                        text: "Because `<script>` is only text.".into(),
                        created_at: 2,
                    },
                ],
                1000,
            )
            .to_html()
        });
        assert!(html.contains("Discussion messages"));
        assert!(html.contains("You"));
        assert!(html.contains("Assistant"));
        assert!(html.contains("<strong>this task</strong>"));
        assert!(html.contains("&lt;script&gt;"));
        assert!(!html.contains("<script>"));
    }

    #[test]
    fn task_card_discuss_sits_with_the_existing_answer_buttons() {
        let owner = Owner::new();
        let html = owner.with(|| {
            untrack(|| {
                task_actions(
                    RwSignal::new(false),
                    Signal::stored("Proposer".into()),
                    Signal::stored(None),
                    Callback::new(|_| ()),
                    RwSignal::new(false),
                    NodeRef::new(),
                    Some((42, Signal::stored(false), Callback::new(|()| ()))),
                )
                .to_html()
            })
        });
        for label in ["Start session", "Do it here", "Save for later", "Not now", "Save elsewhere…", "Discuss"] {
            assert!(html.contains(label), "missing {label}: {html}");
        }
        assert_eq!(html.matches(">Discuss</button>").count(), 1);
        assert!(!html.contains("<form"), "discussion must not turn a task card into an answer form");
    }

    #[test]
    fn discussion_composer_respects_closure_session_availability_and_pending_turns() {
        let html = |closed, busy, ask_session, text: &str| {
            let owner = Owner::new();
            owner.with(|| {
                untrack(|| {
                    discussion_composer(
                        Signal::stored(closed),
                        RwSignal::new(busy),
                        RwSignal::new(text.to_owned()),
                        Signal::stored(ask_session),
                        Callback::new(|_| ()),
                    )
                    .to_html()
                })
            })
        };
        let closed = html(true, false, true, "A question");
        assert!(closed.contains("read-only"));
        assert!(!closed.contains("textarea"));
        assert!(!closed.contains("Ask the session"));
        let open = html(false, false, true, "A question");
        assert!(open.contains("Send to discussion"));
        assert!(open.contains("Ask the session that raised it"));
        assert!(open.contains("re-reads the source session"));
        assert!(open.contains("full context"));
        assert!(!open.contains(" disabled"));
        assert!(!html(false, false, false, "A question").contains("Ask the session"));
        let pending = html(false, true, true, "A question");
        assert!(pending.contains("Working…"));
        assert_eq!(pending.matches(" disabled").count(), 3);
        assert_eq!(html(false, false, true, "  ").matches(" disabled").count(), 2);
    }

    #[test]
    fn cleanup_approval_keeps_the_exact_linked_selection_scrollable_and_explains_its_limits() {
        let owner = Owner::new();
        let html = owner.with(|| {
            untrack(|| {
                archive_cleanup_body(
                    vec![
                        c6_api::docs_archive::ArchiveDocCandidate {
                            id: "first".into(),
                            title: "A draft <not markup>".into(),
                            ..Default::default()
                        },
                        c6_api::docs_archive::ArchiveDocCandidate {
                            id: "second".into(),
                            title: "The plan".into(),
                            reasons: vec!["Open work refers to it".into(), "You wrote in it".into()],
                            ..Default::default()
                        },
                    ],
                    "Finished drafts".into(),
                    "home".into(),
                )
                .to_html()
            })
        });
        assert!(html.contains("2 documents. Finished drafts"));
        assert!(html.contains("max-h-64 overflow-y-auto"));
        assert!(html.contains("[overflow-wrap:anywhere]"), "long document titles must wrap within a narrow tile");
        assert!(html.contains("aria-label=\"Documents to archive\""));
        assert!(html.contains("tabindex=\"0\""), "the list remains keyboard-scrollable: {html}");
        assert!(html.contains("outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-sky-500"));
        assert!(!html.contains("autofocus"), "appearing must not take focus: {html}");
        assert_eq!(html.matches("<li ").count(), 2);
        assert!(html.contains("href=\"/r/home/docs/first\""));
        assert!(html.contains("href=\"/r/home/docs/second\""));
        assert!(html.contains("A draft &lt;not markup&gt;"));
        assert!(html.contains("Open work refers to it; You wrote in it"));
        assert!(html.contains("Not used anywhere else"));
        assert!(html.contains("Not now archives nothing"));
        assert!(html.contains("No ongoing permission is granted"));
        assert!(!html.contains("checkbox"));
    }

    #[test]
    fn cleanup_outcome_keeps_successes_skips_and_failures_visible_on_the_saved_card() {
        let owner = Owner::new();
        let html = owner.with(|| {
            archive_cleanup_outcome(
                json!({
                    "archive_docs": [{"id": "first", "title": "Draft <one>", "kind": "doc", "reasons": []}],
                    "archive_result": {
                        "archived": ["first"],
                        "skipped": [{"id": "gone", "reason": "gone"}, {"id": "broken", "reason": "database write failed <details>"}]
                    }
                }),
                "home".into(),
            )
            .to_html()
        });
        assert!(html.contains("Cleanup result: 1 archived; 2 not archived."));
        assert!(html.contains("aria-label=\"Document cleanup results\""));
        assert!(html.contains("[overflow-wrap:anywhere]"), "long result titles and errors must wrap within a narrow tile");
        assert!(html.contains("href=\"/r/home/docs/first\""));
        assert!(html.contains("Draft &lt;one&gt;"));
        assert!(html.contains(": Archived"));
        assert!(html.contains(": gone"));
        assert!(html.contains("database write failed &lt;details&gt;"));
    }

    #[test]
    fn cleanup_outcome_renders_top_level_errors_but_no_report_before_execution() {
        let owner = Owner::new();
        owner.with(|| {
            let html = archive_cleanup_outcome(json!({"archive_error": "Realm unavailable <home>"}), "home".into()).to_html();
            assert!(html.contains("Document cleanup failed: Realm unavailable &lt;home&gt;"));
            let pending = archive_cleanup_outcome(json!({}), "home".into()).to_html();
            assert!(!pending.contains("Cleanup result:"));
            assert!(!pending.contains("Document cleanup failed:"));
        });
    }

    #[test]
    fn delegation_groups_by_root_identity_without_mixing_batch_groups_or_realms() {
        let card = |id, realm: &str, session: &str, root: Option<&str>, group: &str| Decision {
            id,
            realm: realm.into(),
            context: json!({ "session": session, "root_session": root }),
            group: group.into(),
            ..Default::default()
        };
        let cards = [
            card(1, "home", "root", None, ""),
            card(2, "home", "grandchild", Some("root"), ""),
            card(3, "home", "child", Some("root"), "Batch"),
            card(4, "other", "root", None, ""),
        ];
        assert_eq!(descendant_root(&cards[0]), None);
        assert_eq!(descendant_root(&cards[1]), Some("root"));
        let groups = card_groups(cards.into_iter(), true);
        assert_eq!(
            groups.iter().map(|(_, ds)| ds.iter().map(|d| d.id).collect::<Vec<_>>()).collect::<Vec<_>>(),
            [vec![1, 2], vec![3], vec![4]]
        );
    }

    #[test]
    fn waiting_heading_requires_a_non_task_decision_in_the_session() {
        let html = |in_session: bool, kinds: &[&str]| {
            let owner = Owner::new();
            owner.with(|| {
                untrack(|| {
                    let decisions: Vec<Decision> = kinds.iter().map(|k| Decision { kind: (*k).into(), ..Default::default() }).collect();
                    let groups = Memo::new(move |_| vec![((None, "Suggested tasks".into()), decisions.clone())]);
                    waiting_heading(in_session, groups).to_html()
                })
            })
        };
        for kinds in [vec![], vec!["task"], vec!["task", "task"]] {
            assert!(!html(true, &kinds).contains("Waiting for you"));
        }
        for kinds in [vec!["question"], vec!["task", "approve"], vec!["confirm", "task"]] {
            assert!(html(true, &kinds).contains("Waiting for you"));
            assert!(!html(false, &kinds).contains("Waiting for you"));
        }
    }

    #[test]
    fn task_actions_keep_the_existing_head_answers() {
        for (action, expected) in [
            (TaskAction::Start, "Start it"),
            (TaskAction::Here, "Do it here"),
            (TaskAction::Save, "Add to this work"),
            (TaskAction::SaveNew, "Add as new work"),
            (TaskAction::NotNow, "Not now"),
        ] {
            assert_eq!(action.option(), expected);
        }
    }

    fn actions_html(busy: bool, work: Option<&str>) -> String {
        let owner = Owner::new();
        owner.with(|| {
            untrack(|| {
                let busy = RwSignal::new(busy);
                let session_title = Signal::stored("The proposing session".to_owned());
                let work_title = Signal::stored(work.map(str::to_owned));
                task_actions(busy, session_title, work_title, Callback::new(|_| ()), RwSignal::new(false), NodeRef::new(), None).to_html()
            })
        })
    }

    #[test]
    fn task_actions_have_one_primary_and_no_general_decision_controls() {
        let html = actions_html(false, Some("Improve C6"));
        for label in ["Start session", "Do it here", "Save for later", "Not now", "Save elsewhere…"] {
            assert!(html.contains(label), "missing {label}: {html}");
        }
        for removed in [
            "Start it",
            "Add to this work",
            "Add as new work",
            "Work on it",
            "Tomorrow",
            "Dismiss",
            "<input",
            "<textarea",
            "▾",
            "<svg",
            "absolute",
            "role=\"menu\"",
        ] {
            assert!(!html.contains(removed), "unexpected {removed}: {html}");
        }
        assert_eq!(html.matches(BUTTON).count(), 1);
        assert_eq!(html.matches(TASK_SECONDARY).count(), 2);
        assert_eq!(html.matches("<button").count(), 5);
        assert_eq!(html.matches("pointer-coarse:min-h-11").count(), 5);
        assert_eq!(html.matches("flex flex-wrap items-center gap-2").count(), 1);
        assert!(html.contains("The session that proposed it, The proposing session, does it after"));
        assert!(html.contains("A to-do in “Improve C6”, to start later"));
        assert!(html.contains("aria-haspopup=\"dialog\""));
        assert!(html.contains("aria-expanded=\"false\""));
        assert!(!html.contains("role=\"menu\""));
    }

    #[test]
    fn task_actions_are_disabled_together_while_answering_and_explain_no_work_fallback() {
        let html = actions_html(true, None);
        assert_eq!(html.matches("<button").count(), 5);
        for button in html.split("<button").skip(1) {
            let opening = button.split('>').next().unwrap();
            assert!(opening.split_whitespace().any(|a| matches!(a, "disabled" | "disabled=\"\"" | "disabled=\"true\"")), "{opening}");
        }
        assert!(html.contains("new work if it belongs to none"));
    }

    #[test]
    fn task_work_chooser_offers_new_work_and_searchable_open_work_in_its_realm() {
        let work = |id: &str, realm: &str, title: &str, status: &str| c6_api::work::WorkItem {
            id: id.into(),
            realm: realm.into(),
            fields: c6_api::work::WorkFields { title: title.into(), status: status.into(), ..Default::default() },
            ..Default::default()
        };
        let works = vec![
            work("one", "home", "Improve C6", "open"),
            work("two", "home", "Fix the pager", "open"),
            work("closed", "home", "Old C6", "done"),
            work("private", "other", "Other C6", "open"),
        ];
        let all = task_work_options(&works, "home", "");
        assert_eq!(all, [("Add to work:one".into(), "Improve C6".into()), ("Add to work:two".into(), "Fix the pager".into())]);
        assert_eq!(task_work_options(&works, "home", " C6 "), all[..1]);
        assert!(task_work_options(&works, "home", "missing").is_empty());
        let owner = Owner::new();
        let html = owner.with(|| {
            untrack(|| task_work_choices(RwSignal::new(false), Signal::stored(all), Callback::new(|_| ()), Callback::new(|_| ())).to_html())
        });
        assert_eq!(html.matches("New work").count(), 1);
        assert!(html.contains("Improve C6") && html.contains("Fix the pager"));
        assert_eq!(html.matches("<button").count(), 3);
        assert!(!html.contains("Save for later"));
    }
}
