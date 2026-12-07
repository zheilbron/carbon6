//! HTTP API (`/api/v1`) and the embedded web UI.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Extension, Json, Router};
use c6_api as api;
use c6_core::{WorkerId, now_ms};

use crate::HeadState;
use crate::realms::Caller;

pub fn router(state: Arc<HeadState>) -> Router {
    Router::new()
        .route("/api/v1/transcribe", post(crate::voice::transcribe).layer(axum::extract::DefaultBodyLimit::max(crate::voice::MAX_AUDIO)))
        .route("/api/v1/voice/tidy", post(crate::voice::tidy))
        .route("/api/v1/machines", get(list_machines))
        .route("/api/v1/machines/{id}/samples", get(machine_samples))
        .route("/api/v1/machines/{id}/disk_scan", post(machine_disk_scan))
        .route("/api/v1/machines/{id}/compile_cache", get(machine_compile_cache_status).put(machine_compile_cache_configure))
        .route("/api/v1/machines/{id}/build_folders/remove", post(machine_build_folder_remove))
        .route("/api/v1/workers", get(list_workers))
        .route("/api/v1/workers/enrollments", post(create_enrollment))
        .route("/api/v1/workers/{id}/revoke", post(revoke_worker))
        .route("/api/v1/workers/{id}", delete(delete_worker))
        .route("/api/v1/connections", get(list_connections).post(create_connection))
        .route("/api/v1/connections/test", post(test_connection))
        .route("/api/v1/connections/{id}", delete(delete_connection).patch(update_connection))
        .route("/api/v1/connections/{id}/claude-auth", get(claude_connection_needs_login).post(retry_claude_connection_auth))
        .route("/api/v1/connections/{id}/alias/switch", post(switch_connection_alias))
        .route("/api/v1/connections/{id}/alias/history", get(connection_alias_history))
        .route("/api/v1/connections/{id}/models", get(connection_models))
        .route("/api/v1/connections/{id}/cache_lifetimes", get(connection_cache_lifetimes))
        .route("/api/v1/connections/chatgpt/start", post(chatgpt_start))
        .route("/api/v1/connections/chatgpt/complete", post(chatgpt_complete))
        .route("/callback", get(chatgpt_callback))
        // Google's apps sign in through the address registered before they were apps.
        .route("/auth/google/callback", get(crate::providers::callback))
        .route("/auth/oauth/callback", get(crate::providers::callback))
        .route("/api/v1/google/client", get(get_google_client).put(put_google_client))
        .route("/api/v1/slack", get(slack_setup))
        .route("/api/v1/slack/client", put(slack_client))
        .route("/api/v1/slack/install", post(slack_install))
        .route("/api/v1/slack/connect", post(slack_connect))
        .route("/api/v1/slack/sync", post(slack_sync))
        .route("/api/v1/slack/accounts/{id}", delete(slack_remove))
        .route("/api/v1/google/connect", post(google_connect))
        .route("/api/v1/google/install", post(google_install))
        .route("/api/v1/settings/session_imports", get(get_session_imports).put(put_session_imports))
        .route("/api/v1/settings/codex_limits", get(get_codex_limits).put(put_codex_limits))
        .route("/api/v1/imports", get(list_imports))
        .route("/api/v1/google/accounts", get(google_accounts))
        .route("/api/v1/google/accounts/{id}", delete(google_remove))
        .route("/ca.pem", get(ui_ca_pem))
        .route("/ca.crt", get(ui_ca_crt))
        .route("/ca.mobileconfig", get(ui_ca_profile))
        .route("/api/v1/sessions", get(list_sessions).post(create_session).layer(axum::extract::DefaultBodyLimit::max(ATTACHED_BODY)))
        .route("/api/v1/sessions/{id}", get(get_session).patch(update_session))
        .route("/api/v1/sessions/{id}/erase", post(erase_session))
        .route("/api/v1/sessions/{id}/topology-pin", get(get_topology_pin).put(put_topology_pin))
        .route("/api/v1/sessions/{id}/events", get(session_events))
        .route("/api/v1/sessions/{id}/children", get(session_children))
        .route("/api/v1/sessions/{id}/side-chats", post(create_side_chat))
        .route("/api/v1/settings/mcp-servers", get(get_mcp_servers).put(put_mcp_servers))
        .route("/api/v1/settings/skills", get(get_skills).put(put_skills))
        .route("/api/v1/settings/hooks", get(get_hooks).put(put_hooks))
        .route("/api/v1/settings/secrets", get(list_secrets))
        .route("/api/v1/settings/templates", get(get_templates).put(put_templates))
        .route("/api/v1/templates", get(all_templates))
        .route("/api/v1/templates/{name}/run", post(run_template))
        .route("/api/v1/memories", get(list_memories).post(create_memory))
        .route("/api/v1/memories/{id}", put(update_memory).delete(delete_memory))
        .route("/api/v1/memory-root-proposals", post(propose_root_memory))
        .route("/api/v1/automations", get(list_automations).post(create_automation))
        .route("/api/v1/automations/{id}", axum::routing::patch(update_automation).delete(delete_automation))
        .route("/api/v1/automations/{id}/run", post(run_automation))
        .route("/api/v1/automations/{id}/runs", get(automation_runs))
        .route("/api/v1/automations/{id}/rotate", post(rotate_automation))
        // Triggers (docs/os.md §4.3): what automations are called now.
        .route("/api/v1/triggers", get(list_automations).post(create_automation))
        .route("/api/v1/triggers/{id}", axum::routing::patch(update_automation).delete(delete_automation))
        .route("/api/v1/triggers/{id}/run", post(run_automation))
        .route("/api/v1/triggers/{id}/runs", get(automation_runs))
        .route("/api/v1/triggers/{id}/rotate", post(rotate_automation))
        .route("/api/v1/webhooks/{id}/{token}", post(call_webhook))
        .route("/api/v1/settings/web-search", get(get_web_search).put(put_web_search))
        .route("/api/v1/settings/brief", get(get_brief).put(put_brief))
        .route("/api/v1/settings/subagent-limits", get(get_subagent_limits).put(put_subagent_limits))
        .route("/api/v1/settings/capability-dedupe-seconds", get(get_capability_dedupe_seconds).put(put_capability_dedupe_seconds))
        .route("/api/v1/settings/incognito-idle-erase-minutes", get(get_incognito_idle_erase_minutes).put(put_incognito_idle_erase_minutes))
        .route("/api/v1/settings/claude-code-tools", get(get_claude_code_tools).put(put_claude_code_tools))
        .route("/api/v1/settings/secrets/{name}", put(put_secret).delete(delete_secret))
        .route("/api/v1/settings/commands", get(get_commands_setting).put(put_commands))
        .route("/api/v1/settings/agents", get(get_agents).put(put_agents))
        .route("/api/v1/commands", get(list_commands))
        .route("/api/v1/sessions/{id}/messages", post(send_message).layer(axum::extract::DefaultBodyLimit::max(ATTACHED_BODY)))
        .route("/api/v1/sessions/{id}/messages/{command_id}/draft", get(message_draft))
        .route("/api/v1/sessions/{id}/messages/{command_id}/take-back", post(take_back_message))
        .route("/api/v1/sessions/{id}/seen", post(seen_session))
        .route("/api/v1/sessions/{id}/viewed", post(viewed_session))
        .route("/api/v1/sessions/recent", get(recent_sessions))
        .route("/api/v1/sessions/{id}/interrupt", post(interrupt_session))
        .route("/api/v1/sessions/{id}/resume", post(resume_session))
        .route("/api/v1/sessions/{id}/rewind", post(rewind_session))
        .route("/api/v1/sessions/{id}/placement", get(session_placement).post(change_session_placement))
        .route("/api/v1/sessions/{id}/placement/candidates", get(session_placement_candidates))
        .route("/api/v1/sessions/{id}/moves/{move_id}", get(session_move_status))
        .route("/api/v1/sessions/{id}/attachments/{seq}/{index}", get(attachment))
        .route("/api/v1/sessions/{id}/export", get(export_session))
        .route("/api/v1/sessions/{id}/outputs/{seq}", get(output))
        .route("/api/v1/sessions/{id}/labels", put(set_session_labels))
        .route("/api/v1/sessions/{id}/colour", put(set_session_colour))
        .route("/api/v1/sessions/{id}/todos", post(add_session_todo))
        .route("/api/v1/sessions/{id}/goal", get(get_goal).put(set_goal).patch(patch_goal).delete(clear_goal))
        .route("/api/v1/sessions/{id}/updates", get(get_session_updates).put(set_session_updates).delete(clear_session_updates))
        .route("/api/v1/sessions/{id}/keep-going", get(get_keep_going).put(set_keep_going))
        .route("/api/v1/sessions/{id}/followups", get(list_followups).post(add_followup))
        .route("/api/v1/sessions/{id}/followups/send", post(send_followups))
        .route("/api/v1/sessions/{id}/followups/{followup}", axum::routing::patch(edit_followup).delete(remove_followup))
        .route("/api/v1/sessions/{id}/followups/{followup}/todo", post(followup_to_todo))
        .route("/api/v1/sessions/{id}/subagent-model", put(set_subagent_model))
        .route("/api/v1/sessions/subagent-connections", get(subagent_connections))
        .route("/api/v1/sessions/{id}/tasks/{task}", get(task_snapshot))
        .route("/api/v1/sessions/{id}/tasks/{task}/stop", post(stop_task))
        .route("/api/v1/sessions/{id}/notices/deliver", post(deliver_notices))
        .route("/api/v1/sessions/{id}/recovery", post(session_recovery_action))
        .route("/api/v1/sessions/{id}/approvals/{call_id}", post(decide_approval))
        .route("/api/v1/settings/policies", get(get_policies).put(put_policies))
        .route("/api/v1/settings/routes", get(get_routes).put(put_routes))
        .route("/api/v1/settings/channels", get(get_channels).put(put_channels))
        .route("/api/v1/settings/prices", get(get_prices).put(put_prices))
        .route("/api/v1/settings/hosts", get(get_hosts_setting).put(put_hosts))
        .route("/api/v1/settings/workflows", get(get_workflows).put(put_workflows))
        .route("/api/v1/settings/memex", get(get_memex_settings).put(put_memex_settings))
        .route("/api/v1/settings/memex_scopes", get(get_memex_scopes).put(put_memex_scopes))
        .route("/api/v1/settings/claim_policies", get(get_claim_policies).put(put_claim_policies))
        .route("/api/v1/settings/vocabulary", get(get_vocabulary).put(put_vocabulary))
        .route("/api/v1/memex/claims", get(list_claims).post(add_claim))
        .route("/api/v1/memex/claims/{id}", axum::routing::delete(retract_claim))
        .route("/api/v1/memex/things", post(create_thing))
        .route("/api/v1/memex/status", get(memex_status))
        .route("/api/v1/memex/search", get(memex_search))
        .route("/api/v1/memex/get", get(memex_get))
        .route("/api/v1/memex/mentions", get(memex_mentions))
        .route("/api/v1/memex/notes", post(memex_note))
        .route("/api/v1/memex/items/{id}", delete(memex_delete))
        .route("/api/v1/memex/items/{id}/content", get(memex_content))
        .route("/api/v1/memex/upload", post(memex_upload).layer(axum::extract::DefaultBodyLimit::max(80 * 1024 * 1024)))
        .route("/api/v1/memex/scan", post(memex_scan))
        .route("/api/v1/memex/media/{id}/thumb", get(memex_thumb))
        .route("/api/v1/memex/face/{id}", get(memex_face))
        .route("/api/v1/memex/rpc", post(memex_rpc).layer(axum::extract::DefaultBodyLimit::max(40 * 1024 * 1024)))
        .route("/api/v1/mail/attachment", get(mail_attachment))
        .route("/api/v1/memex/file", get(memex_file))
        .route("/api/v1/memex/trails", get(memex_trails).post(memex_trail_append))
        .route("/api/v1/memex/trails/{id}", get(memex_trail).patch(memex_trail_update).delete(memex_trail_delete))
        .route("/api/v1/memex/trails/{id}/steps/{step}", delete(memex_trail_remove_step))
        .route("/api/v1/settings/memex_folders", get(get_memex_folders).put(put_memex_folders))
        .route("/api/v1/workflows/runs", get(list_workflow_runs))
        .route("/api/v1/workflows/runs/{id}", get(get_workflow_run))
        .route("/api/v1/workflows/runs/{id}/steps/{step}/decide", post(decide_workflow_step))
        .route("/api/v1/workflows/{name}/run", post(run_workflow))
        .route("/api/v1/hosts", get(list_hosts))
        .route("/api/v1/hosts/{name}/check", post(check_host))
        .route("/api/v1/settings/budgets", get(get_budgets).put(put_budgets))
        .route("/api/v1/usage", get(get_usage))
        .route("/api/v1/analytics", get(get_analytics))
        .route("/api/v1/settings/channels/test", post(test_channel))
        .route("/api/v1/push/key", get(push_key))
        .route("/api/v1/push/subscriptions", get(push_devices).post(push_subscribe))
        .route("/api/v1/push/subscriptions/{id}", delete(push_unsubscribe))
        .route("/api/v1/settings/public_url", get(get_public_url).put(put_public_url))
        .route("/approve/{token}", get(crate::notify::approve_page).post(crate::notify::approve_answer))
        .route("/api/v1/sessions/{id}/config", get(session_config))
        .route("/api/v1/sessions/{id}/queue/rejected", delete(dismiss_rejected))
        .route("/api/v1/sessions/{id}/queue/{command_id}", put(edit_queued).delete(cancel_queued))
        .route("/api/v1/sessions/{id}/queue/{command_id}/pull", post(pull_queued))
        .route("/api/v1/sessions/{id}/queue/{command_id}/now", post(send_queued_now))
        .route("/api/v1/sessions/{id}/stream", get(session_stream))
        .route("/api/v1/head/fs/list", get(head_fs_list))
        .route("/api/v1/head/fs/read", get(head_fs_read))
        .route("/api/v1/workers/{id}/fs/list", get(fs_list))
        .route("/api/v1/workers/{id}/fs/read", get(fs_read))
        .route("/api/v1/workers/{id}/fs/download", get(fs_download))
        .route("/api/v1/workers/{id}/fs/find", get(fs_find))
        .route("/api/v1/workers/{id}/fs/mkdir", post(fs_mkdir))
        .route("/api/v1/workers/{id}/git/status", get(git_status))
        .route("/api/v1/workers/{id}/git/diff", get(git_diff))
        .route("/api/v1/workers/{id}/git/log", get(git_log))
        .route("/api/v1/workers/{id}/terminals", get(list_terminals).post(open_terminal))
        .route("/api/v1/workers/{id}/terminals/{tid}", delete(close_terminal))
        .route("/api/v1/workers/{id}/terminals/{tid}/attach", get(attach_terminal))
        .route("/api/v1/live", get(live))
        .route("/api/v1/ui/error", post(ui_error))
        .route("/api/v1/search", get(search))
        .route("/api/v1/sessions/{id}/matches", get(session_matches))
        .route("/api/v1/sessions/{id}/decisions", get(session_decisions))
        .route("/api/v1/sessions/{id}/waiting", get(session_waiting))
        .route("/api/v1/sessions/{id}/suggestion", get(session_suggestion))
        .route("/api/v1/sessions/{id}/suggestion/seen", post(suggestion_seen))
        .route("/api/v1/sessions/{id}/task-shift", get(task_shift_offer).post(task_shift_choice))
        .route("/api/v1/sessions/{id}/task-shift/{command_id}/handover", post(task_shift_handover))
        .route("/api/v1/sessions/{id}/name/suggestion", get(session_name_suggestion))
        .route("/api/v1/sessions/{id}/catchup", get(session_catchup))
        .route("/api/v1/sessions/{id}/timeline", get(session_timeline))
        .route("/api/v1/sessions/{id}/prompts", get(session_prompts))
        .route("/api/v1/sessions/{id}/view", get(get_session_view).put(put_session_view))
        .route("/api/v1/settings/suggestions", get(get_suggestion_settings).put(put_suggestion_settings))
        .route("/api/v1/settings/decision-clarity", get(get_decision_clarity).put(put_decision_clarity))
        .route("/api/v1/settings/decision-backfill", get(get_decision_backfill_config).put(put_decision_backfill_config))
        .route("/api/v1/settings/task-shift/status", get(task_shift_status))
        .route("/api/v1/settings/session_grouping", get(get_session_grouping).put(put_session_grouping))
        .route("/api/v1/settings/session_facets", get(get_session_facets).put(put_session_facets))
        .route("/api/v1/settings/transcript", get(get_transcript_settings).put(put_transcript_settings))
        .route("/api/v1/settings/session_bar", get(get_session_bar_settings).put(put_session_bar_settings))
        .route("/api/v1/marks", get(get_marks).put(put_mark))
        .route("/api/v1/settings/own/{name}", get(get_own_setting).delete(drop_own_setting))
        .route("/api/v1/work", get(list_work).post(add_work))
        .route("/api/v1/work/of", get(work_of))
        .route("/api/v1/work/proposals", post(propose_work))
        .route("/api/v1/work/{id}", get(get_work).patch(patch_work))
        .route("/api/v1/work/{id}/attach", post(attach_work))
        .route("/api/v1/work/{id}/detach", post(detach_work))
        .route("/api/v1/work/{id}/merge", post(merge_work))
        .route("/api/v1/work/{id}/refresh", post(refresh_work))
        .route("/api/v1/work/{id}/seen", post(seen_work))
        .route("/api/v1/work/{id}/pickup", get(pickup_work))
        .route("/api/v1/work/{id}/todos", post(add_work_todo))
        .route("/api/v1/work/{id}/todos/{todo}", axum::routing::patch(edit_work_todo).delete(remove_work_todo))
        .route("/api/v1/work/{id}/todos/{todo}/start", get(start_work_todo))
        .route("/api/v1/work/{id}/todos/start", get(start_work_todos))
        .route("/api/v1/work/{id}/todos/from-cards", post(work_todos_from_cards))
        .route("/api/v1/work/{id}/cards", get(work_cards))
        .route("/api/v1/settings/work", get(get_work_settings).put(put_work_settings))
        .route("/api/v1/decisions", get(list_decisions).post(add_decision))
        .route("/api/v1/decisions/count", get(count_decisions))
        .route("/api/v1/decisions/stats", get(decision_stats))
        .route("/api/v1/decisions/backfill", get(decision_backfill_status).post(start_decision_backfill))
        .route("/api/v1/decisions/review-recommended", post(review_decisions))
        .route("/api/v1/decisions/close-stale", post(close_stale_decisions))
        .route("/api/v1/decisions/task-batch", post(task_batch))
        .route("/api/v1/decisions/{id}", get(get_decision).patch(edit_decision))
        .route("/api/v1/decisions/{id}/answer", post(answer_decision))
        .route("/api/v1/decisions/{id}/session", post(decision_session))
        .route("/api/v1/decisions/{id}/discussion", get(decision_discussion).post(discuss_decision))
        .route("/api/v1/decisions/{id}/discussion/session", post(decision_discussion_session))
        .route("/api/v1/attention", get(get_attention))
        .route("/api/v1/attention/seen", post(attention_seen))
        .route("/api/v1/assistant", post(ask_assistant))
        .route("/api/v1/assistant/mentionables", get(ask_mentionables))
        .route("/api/v1/assistant/claude", get(ask_claude))
        .route("/api/v1/settings/assistant", get(get_assistant_settings).put(put_assistant_settings))
        .route("/api/v1/catalog", get(get_catalog))
        .route("/api/v1/openapi.json", get(get_openapi))
        .route("/api/v1/system/upgrades", get(get_upgrades))
        .route("/api/v1/watchers", get(list_watchers))
        .route("/api/v1/watchers/findings", get(watcher_findings))
        .route("/api/v1/watchers/{name}", put(put_watcher).delete(reset_watcher))
        .route("/api/v1/watchers/{name}/run", post(run_watcher))
        .route("/api/v1/sessions/{id}/watch", get(session_watch))
        .route("/api/v1/system/upgrades/backups", get(get_upgrade_backups).put(put_upgrade_backups))
        .route("/api/v1/system/backups", get(get_backups))
        .route("/api/v1/system/backups/settings", get(get_backup_settings).put(put_backup_settings))
        .route("/api/v1/system/backups/key", post(new_backup_key))
        .route("/api/v1/system/backups/restore-key", put(put_backup_restore_key))
        .route("/api/v1/system/backups/run", post(run_backups))
        .route("/api/v1/system/backups/test", post(test_backups))
        .route("/api/v1/system/updates", get(get_updates))
        .route("/api/v1/system/activity", get(get_activity))
        .route("/api/v1/system/activity/counts", get(get_activity_counts))
        .route("/api/v1/system/activity/calls/{id}", get(get_activity_call))
        .route("/api/v1/liveness", get(get_liveness))
        .route("/api/v1/version", get(get_version))
        .route("/api/v1/elsewhere", get(get_elsewhere))
        .route("/api/v1/locate/sessions/{id}", get(locate_session))
        .route("/api/v1/system/updates/check", post(check_updates))
        .route("/api/v1/system/updates/{version}/apply", post(apply_update))
        .route("/api/v1/system/updates/{version}/skip", post(skip_update))
        .route("/api/v1/system/updates/machines/{machine}/now", post(update_machine_now))
        .route("/api/v1/settings/updates", get(get_update_settings).put(put_update_settings))
        .route("/api/v1/realms", get(list_realms).post(create_realm))
        .route("/api/v1/realms/{id}", axum::routing::patch(update_realm).delete(delete_realm))
        .route("/api/v1/explorer/map", get(explorer_map))
        .route("/api/v1/realms/{id}/summary", get(realm_summary))
        .route("/api/v1/realms/{id}/activity", get(realm_activity))
        .route("/api/v1/realms/{id}/list", get(realm_list))
        .route("/api/v1/realms/{id}/object", get(realm_object))
        .route("/api/v1/realms/{id}/search", get(realm_search))
        .route("/api/v1/realms/{id}/neighborhood", get(realm_neighborhood))
        .route("/api/v1/packages", get(list_packages).post(add_package))
        .route("/api/v1/packages/{name}/{version}", get(get_package).delete(delete_package))
        .route("/api/v1/packages/{name}/{version}/files/{*path}", get(package_file))
        .route("/api/v1/installs", get(list_installs).post(add_install))
        .route("/api/v1/installs/plan", post(plan_install))
        .route("/api/v1/installs/{id}/upgrade", post(upgrade_install))
        .route("/api/v1/installs/{id}/settings", get(install_settings).put(put_install_settings))
        .route("/api/v1/realms/{id}/effective/{key}", get(effective_list))
        .route("/api/v1/apps/{realm}/{instance}/operations", get(list_operations))
        .route("/api/v1/apps/{realm}/{instance}/accounts", get(list_accounts))
        .route("/api/v1/apps/{realm}/{instance}/accounts/{id}", axum::routing::delete(remove_account))
        .route("/api/v1/apps/{realm}/{instance}/providers/{provider}/connect", post(connect_account))
        .route("/api/v1/apps/{realm}/{instance}/operations/{name}", post(call_operation))
        .route("/api/v1/installs/{id}", axum::routing::delete(remove_install))
        .route("/api/v1/apps", get(list_apps).post(install_app))
        .route("/api/v1/apps/plan", post(plan_app))
        .route("/api/v1/apps/export", get(export_app))
        .route("/api/v1/apps/{realm}", axum::routing::delete(remove_app))
        .route("/api/v1/apps/{realm}/upgrade", post(upgrade_app))
        .route("/api/v1/settings/views", get(get_views_setting).put(put_views))
        .route("/api/v1/views", get(list_views))
        .route("/api/v1/views/{name}/act", post(view_act))
        .route("/api/v1/views/{name}/items", get(view_items))
        .route("/api/v1/views/{name}/items/{id}/thumb", get(view_item_thumb))
        .route("/api/v1/series", get(list_series).post(create_series))
        .route("/api/v1/series/{name}", get(get_series).patch(update_series).delete(delete_series))
        .route("/api/v1/series/{name}/points", post(record_point))
        .route("/api/v1/series/{name}/query", post(query_series))
        .route("/api/v1/grants", get(list_grants).post(create_grant))
        .route("/api/v1/grants/{id}", get(get_grant).delete(revoke_grant))
        .route("/api/v1/grants/{id}/uses", get(grant_uses))
        .route("/api/v1/workers/{id}/realms", put(set_worker_realms))
        .route("/api/v1/workers/{id}/labels", put(set_worker_labels))
        .route("/api/v1/starts", get(start_plan))
        .route("/api/v1/connections/{id}/realms", put(set_connection_realms))
        .route("/api/v1/settings/prompts", get(list_prompts))
        .route("/api/v1/settings/prompts/{name}", put(put_prompt))
        .route("/api/v1/collections", get(list_collections).post(create_collection))
        .route("/api/v1/collection-append-targets", get(collection_append_targets))
        .route("/api/v1/collections/{name}", get(get_collection).patch(update_collection).delete(drop_collection))
        .route("/api/v1/collections/{name}/query", post(query_records))
        .route("/api/v1/collections/{name}/records", get(list_records).post(create_record))
        .route("/api/v1/collections/{name}/records/{id}", get(get_record).put(put_record).delete(delete_record))
        .route("/api/v1/collections/{name}/records/{id}/history", get(record_history))
        .route("/api/v1/catalog/call", post(call_catalog))
        .route("/api/v1/sessions/{id}/answers/{call_id}", post(answer_question))
        .merge(crate::auth::routes())
        .merge(crate::docs::http::routes())
        .merge(crate::docs::archive::routes())
        .merge(crate::projects::routes())
        .merge(crate::lines::routes())
        .merge(crate::topologies::routes())
        .merge(crate::batches::routes())
        .merge(crate::quotas::routes())
        .merge(crate::decks::routes())
        .fallback(static_asset)
        .layer(axum::middleware::from_fn_with_state(state.clone(), settings_realm))
        .layer(axum::middleware::from_fn_with_state(state.clone(), crate::auth::require))
        .layer(crate::assets::json_compression())
        .with_state(state)
}

pub struct ApiErr(pub StatusCode, pub String);

impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        (self.0, Json(api::ApiError { error: self.1 })).into_response()
    }
}

impl From<anyhow::Error> for ApiErr {
    fn from(e: anyhow::Error) -> Self {
        match e.downcast_ref::<crate::UserError>() {
            Some(crate::UserError::BadRequest(m)) => return Self(StatusCode::BAD_REQUEST, m.clone()),
            Some(crate::UserError::NotFound(m)) => return Self(StatusCode::NOT_FOUND, m.clone()),
            Some(crate::UserError::Forbidden(m)) => return Self(StatusCode::FORBIDDEN, m.clone()),
            Some(crate::UserError::Conflict(m)) => return Self(StatusCode::CONFLICT, m.clone()),
            None => {}
        }
        // The worker could not be reached (or did not answer): the request
        // was fine, and it can be retried.
        if let Some(m) = e.downcast_ref::<crate::sessions::WorkerUnreachable>() {
            return Self(StatusCode::SERVICE_UNAVAILABLE, m.0.clone());
        }
        tracing::warn!("api error: {e:#}");
        Self(StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    }
}

pub(crate) type ApiResult<T> = Result<T, ApiErr>;

fn parse_worker_id(id: &str) -> ApiResult<WorkerId> {
    id.parse().map_err(|_| ApiErr(StatusCode::BAD_REQUEST, "invalid worker id".into()))
}

async fn list_machines(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<Vec<api::machines::Machine>>> {
    Ok(Json(crate::machines::inventory(&st, &caller).await?))
}

async fn machine_samples(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(query): Query<api::machines::MachineSamplesQuery>,
) -> ApiResult<Json<Vec<api::machines::MachineSample>>> {
    crate::machines::authorize(&st, &caller, &id).await?;
    Ok(Json(st.machines.sample_history(&id, query, now_ms(), Some((st.store.pool(), caller.realm.as_deref()))).await?))
}

async fn machine_disk_scan(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::machines::MachineDiskScan>> {
    // An explicit machine operation, not a free agent read. Filesystem paths
    // span realms: only the console may request investigation.
    if caller.realm.is_some() || crate::agent_ops::actor().is_some() {
        return Err(crate::forbidden("disk investigation requires the console").into());
    }
    crate::machines::authorize(&st, &caller, &id).await?;
    if id != "head" {
        let worker = parse_worker_id(&id)?;
        let result = st
            .registry
            .call(worker, "machine.disk_scan", serde_json::json!({}), Duration::from_secs(15))
            .await
            .map_err(|e| ApiErr(StatusCode::CONFLICT, e))?;
        return Ok(Json(serde_json::from_value(result).map_err(anyhow::Error::from)?));
    }
    let data = st.data_dir.clone();
    let permit = st.machines.disk_scan.clone().try_acquire_owned().map_err(|_| crate::conflict("disk investigation already running"))?;
    let scan = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        crate::machines::investigate_disk(&data, dirs::home_dir().as_deref(), &std::env::temp_dir())
    })
    .await
    .map_err(anyhow::Error::from)?;
    Ok(Json(scan))
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompileCacheConfig {
    pub enabled: bool,
    pub directory: Option<String>,
    pub max_bytes: Option<u64>,
    pub rust: bool,
    pub c_cpp: bool,
    pub archived_grace_days: u32,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct BuildFolderRemove {
    pub path: String,
    pub incremental_only: bool,
    pub confirmed: bool,
}

async fn machine_console_worker(st: &HeadState, caller: &Caller, id: &str) -> ApiResult<WorkerId> {
    // Like disk investigation, cache administration and build-folder removal
    // expose paths across realms and must never be callable by an agent.
    if caller.realm.is_some() || crate::agent_ops::actor().is_some() {
        return Err(crate::forbidden("machine build administration requires the console").into());
    }
    crate::machines::authorize(st, caller, id).await?;
    if id == "head" {
        return Err(crate::bad_request("machine build administration is unsupported on the head; select a worker").into());
    }
    parse_worker_id(id)
}

async fn machine_compile_cache_status(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let worker = machine_console_worker(&st, &caller, &id).await?;
    let result = st
        .registry
        .call(worker, "machine.compile_cache.status", serde_json::json!({}), Duration::from_secs(15))
        .await
        .map_err(|e| ApiErr(StatusCode::CONFLICT, e))?;
    Ok(Json(result))
}

async fn machine_compile_cache_configure(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(config): Json<CompileCacheConfig>,
) -> ApiResult<Json<serde_json::Value>> {
    let worker = machine_console_worker(&st, &caller, &id).await?;
    let result = st
        .registry
        .call(
            worker,
            "machine.compile_cache.configure",
            serde_json::to_value(config).map_err(anyhow::Error::from)?,
            Duration::from_secs(15),
        )
        .await
        .map_err(|e| ApiErr(StatusCode::CONFLICT, e))?;
    Ok(Json(result))
}

async fn machine_build_folder_remove(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(request): Json<BuildFolderRemove>,
) -> ApiResult<Json<serde_json::Value>> {
    let worker = machine_console_worker(&st, &caller, &id).await?;
    if !request.confirmed {
        return Err(crate::bad_request("build-folder removal requires explicit confirmation").into());
    }
    let result = st
        .registry
        .call(worker, "machine.build_folders.remove", serde_json::to_value(request).map_err(anyhow::Error::from)?, Duration::from_secs(120))
        .await
        .map_err(|e| ApiErr(StatusCode::CONFLICT, e))?;
    Ok(Json(result))
}

pub async fn workers_snapshot(st: &HeadState) -> anyhow::Result<Vec<api::Worker>> {
    let rows = st.store.workers().await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| {
            let id = r.worker_id()?;
            let live = st.registry.get(id);
            let status = match (&r.revoked_at, &live) {
                (Some(_), _) => api::WorkerStatus::Revoked,
                (None, Some(_)) => api::WorkerStatus::Online,
                (None, None) => api::WorkerStatus::Offline,
            };
            let guardian_warning = r.revoked_at.is_none().then(|| st.machines.guardian_warning(id)).flatten();
            Some(api::Worker {
                id: id.0,
                name: r.name,
                hostname: r.hostname,
                os: r.os,
                arch: r.arch,
                version: r.version,
                status,
                enrolled_at: r.enrolled_at,
                last_seen: live.as_ref().map(|l| l.last_seen).or(r.last_seen),
                connected_since: live.as_ref().map(|l| l.connected_since),
                rtt_us: live.as_ref().and_then(|l| l.rtt_us),
                capabilities: live.map(|l| l.capabilities).unwrap_or_default(),
                role: r.role,
                realms: serde_json::from_str(&r.realms).unwrap_or_default(),
                labels: serde_json::from_str(&r.labels).unwrap_or_default(),
                guardian_warning,
            })
        })
        .collect())
}

async fn list_workers(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::Worker>>> {
    Ok(Json(workers_for(&st, &caller).await?))
}

/// The workers a caller may use: a realm's, those serving it.
async fn workers_for(st: &HeadState, caller: &Caller) -> anyhow::Result<Vec<api::Worker>> {
    let mut workers = workers_snapshot(st).await?;
    if let Some(realm) = &caller.realm {
        workers.retain(|w| crate::realms::serves(&w.realms, realm));
    }
    Ok(workers)
}

/// Creates a one-time enrollment and returns its token.
pub async fn new_enrollment(st: &HeadState, name: Option<&str>) -> anyhow::Result<api::Enrollment> {
    crate::create_enrollment(&st.store, st.pki.ca_sha256(), &st.worker_url, name).await
}

async fn create_enrollment(
    State(st): State<Arc<HeadState>>,
    body: Option<Json<api::CreateEnrollment>>,
) -> ApiResult<Json<api::Enrollment>> {
    let name = body.and_then(|Json(b)| b.name).map(|n| n.trim().to_owned()).filter(|n| !n.is_empty());
    Ok(Json(new_enrollment(&st, name.as_deref()).await?))
}

async fn revoke_worker(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    let id = parse_worker_id(&id)?;
    if !st.store.revoke_worker(id, now_ms()).await? {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such worker".into()));
    }
    st.registry.kick(id);
    st.registry.bump();
    Ok(StatusCode::NO_CONTENT)
}

/// Revokes and forgets a worker.
async fn delete_worker(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    let id = parse_worker_id(&id)?;
    if !st.store.delete_worker(id).await? {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such worker".into()));
    }
    st.registry.kick(id);
    st.registry.bump();
    Ok(StatusCode::NO_CONTENT)
}

async fn live(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |socket| live_socket(st, caller, socket))
}

/// The fleet and the sessions as they change: a realm's page gets its own
/// sessions and the workers it may use.
async fn live_socket(st: Arc<HeadState>, caller: Caller, mut socket: WebSocket) {
    let mut changes = st.registry.subscribe();
    let mut docs = st.docs.live.subscribe();
    let mut attention = st.attention.subscribe();
    loop {
        changes.borrow_and_update();
        let Ok(workers) = workers_for(&st, &caller).await else { return };
        let Ok(sessions) = sessions_snapshot(&st, &caller).await else { return };
        let Ok(marks) = crate::marks::book(&st, &caller).await else { return };
        for ev in [api::LiveEvent::Workers { workers }, api::LiveEvent::Sessions { sessions }, api::LiveEvent::Marks { marks }] {
            let Ok(text) = serde_json::to_string(&ev) else { return };
            if socket.send(Message::Text(text.into())).await.is_err() {
                return;
            }
        }
        // Documents' changes go out as they happen, between snapshots, and
        // so does word that what needs you may have changed (already
        // coalesced: `attention::Pings`).
        loop {
            tokio::select! {
                _ = st.shutdown.cancelled() => return,
                r = attention.changed() => {
                    if r.is_err() { return }
                    let Ok(text) = serde_json::to_string(&api::LiveEvent::Attention) else { return };
                    if socket.send(Message::Text(text.into())).await.is_err() {
                        return;
                    }
                }
                r = changes.changed() => {
                    if r.is_err() { return }
                    // Coalesce bursts (e.g. many heartbeats) into one snapshot.
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    break;
                }
                c = docs.recv() => match c {
                    Ok(change) if crate::docs::visible_to(&caller, &change) => {
                        let Ok(text) = serde_json::to_string(&api::LiveEvent::Doc { change }) else { return };
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            return;
                        }
                    }
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => return,
                },
                msg = socket.recv() => match msg {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                    Some(Ok(_)) => {}
                },
            }
        }
    }
}

// --- Connections ----------------------------------------------------------------

fn connection_view(c: crate::store::ConnectionRow) -> api::Connection {
    api::Connection {
        members: crate::pools::members(&c),
        alias_target_id: None,
        alias_target_kind: None,
        alias_switched_at: None,
        supports_effort: c6_llm::supports_effort(&c.kind, &c.base_url),
        id: c.id,
        name: c.name,
        kind: c.kind,
        base_url: c.base_url,
        default_model: c.default_model,
        context_window: c.context_window.map(|n| n as u64),
        has_api_key: c.api_key.is_some(),
        has_oauth_token: false,
        created_at: c.created_at,
        realms: serde_json::from_str(&c.realms).unwrap_or_default(),
        subagent_model: c.subagent_model,
        compact_at: c.compact_at.map(|n| n as u32),
    }
}

async fn alias_view(st: &HeadState, mut c: api::Connection, alias: crate::aliases::Alias) -> ApiResult<api::Connection> {
    if let Some(target) = st.store.connection(&alias.target_id).await? {
        c.supports_effort = c6_llm::supports_effort(&target.kind, &target.base_url);
        c.default_model = c.default_model.or(target.default_model);
    }
    c.alias_target_id = Some(alias.target_id);
    c.alias_target_kind = Some(alias.target_kind);
    c.alias_switched_at = Some(alias.switched_at);
    Ok(c)
}

/// The connections a caller may use: a realm's, those serving it.
async fn list_connections(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::Connection>>> {
    #[derive(sqlx::FromRow)]
    struct Listed {
        #[sqlx(flatten)]
        row: crate::store::ConnectionRow,
        target_id: Option<String>,
        target_kind: Option<String>,
        switched_at: Option<i64>,
        effective_realms: String,
        effective_base_url: String,
        effective_default_model: Option<String>,
        has_oauth_token: bool,
    }
    // Authorize and return metadata from the same snapshot: a concurrent
    // switch must not expose a target from a different realm.
    let rows: Vec<Listed> = sqlx::query_as(
        "SELECT c.*, a.target_id, a.target_kind, a.switched_at, e.realms AS effective_realms, e.base_url AS effective_base_url, \
         e.default_model AS effective_default_model, t.connection_id IS NOT NULL AS has_oauth_token \
         FROM connections c JOIN effective_connections e ON e.id = c.id \
         LEFT JOIN connection_aliases a ON a.alias_id = c.id \
         LEFT JOIN claude_code_oauth_tokens t ON t.connection_id = c.id AND c.kind = 'claude_code' ORDER BY c.name",
    )
    .fetch_all(&st.store.pool)
    .await
    .map_err(anyhow::Error::from)?;
    let out = rows
        .into_iter()
        .filter(|c| caller.realm.as_deref().is_none_or(|r| crate::realms::available(&c.effective_realms, r)))
        .map(|c| {
            let mut view = connection_view(c.row);
            view.has_oauth_token = c.has_oauth_token;
            if let Some(kind) = &c.target_kind {
                view.supports_effort = c6_llm::supports_effort(kind, &c.effective_base_url);
                view.default_model = c.effective_default_model;
            }
            view.alias_target_id = c.target_id;
            view.alias_target_kind = c.target_kind;
            view.alias_switched_at = c.switched_at;
            view
        })
        .collect();
    Ok(Json(out))
}

fn connection_actor(caller: &Caller) -> String {
    let fallback = caller.api_token_name.as_deref().filter(|s| !s.is_empty()).map(|s| format!("token:{s}"));
    crate::agent_ops::by(fallback.as_deref().unwrap_or("user"))
}

const CLAUDE_CODE_OAUTH_PREFIX: &str = "sk-ant-oat01-";

/// `None` means untouched, `Some(None)` means clear. Errors must not quote
/// the submitted value, even for accidentally pasted API keys or multiline input.
fn claude_code_oauth_change(st: &HeadState, kind: &str, token: Option<&str>) -> anyhow::Result<Option<Option<Vec<u8>>>> {
    let Some(token) = token else { return Ok(None) };
    if kind != "claude_code" {
        return Err(crate::bad_request("oauth_token is only supported for Claude Code connections"));
    }
    if token.is_empty() {
        return Ok(Some(None));
    }
    let valid = token.len() <= 4096
        && token
            .strip_prefix(CLAUDE_CODE_OAUTH_PREFIX)
            .is_some_and(|suffix| suffix.len() >= 16 && suffix.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')));
    if !valid {
        return Err(crate::bad_request("oauth_token must be a Claude Code setup-token value without spaces or line breaks"));
    }
    Ok(Some(Some(st.secrets.encrypt(token)?)))
}

async fn create_connection(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<api::CreateConnection>,
) -> ApiResult<Json<api::Connection>> {
    let context_window = checked_context_window(req.context_window)?;
    let kind = req.kind.as_deref().map(str::trim).filter(|k| !k.is_empty()).unwrap_or("openai_compat");
    let oauth_token = claude_code_oauth_change(&st, kind, req.oauth_token.as_deref())?.flatten();
    if kind == crate::aliases::KIND {
        let target = req.alias_target_id.as_deref().ok_or_else(|| crate::bad_request("an alias needs a target connection"))?;
        if req.name.trim().is_empty() || req.api_key.is_some() || !req.base_url.trim().is_empty() || !req.members.is_empty() {
            return Err(crate::bad_request("an alias needs a name and target; its URL and credentials come from the target").into());
        }
        let row = crate::store::ConnectionRow {
            id: uuid::Uuid::now_v7().to_string(),
            name: req.name.trim().into(),
            kind: kind.into(),
            base_url: String::new(),
            api_key: None,
            default_model: req.default_model.as_deref().map(str::trim).filter(|m| !m.is_empty()).map(str::to_owned),
            context_window,
            created_at: now_ms(),
            realms: "[]".into(),
            members: "[]".into(),
            subagent_model: None,
            compact_at: None,
        };
        let alias = crate::aliases::create(&st.store, &row, target, &connection_actor(&caller)).await?;
        return Ok(Json(alias_view(&st, connection_view(row), alias).await?));
    }
    if req.alias_target_id.is_some() {
        return Err(crate::bad_request("only aliases have an alias target").into());
    }
    if kind == crate::pools::KIND {
        return Ok(Json(create_pool(&st, &req).await?));
    }
    let default_url = match kind {
        "openai_compat" => None,
        "claude_code" => Some("local"),
        "openai" => Some("https://api.openai.com/v1"),
        "anthropic" => Some("https://api.anthropic.com"),
        "chatgpt" => return Err(ApiErr(StatusCode::BAD_REQUEST, "ChatGPT connections are created with Sign in with ChatGPT".into())),
        _ => {
            return Err(ApiErr(
                StatusCode::BAD_REQUEST,
                "kind must be openai_compat, openai, anthropic, claude_code, pool or alias".into(),
            ));
        }
    };
    let name = req.name.trim();
    let base_url = Some(req.base_url.trim().trim_end_matches('/')).filter(|u| !u.is_empty()).or(default_url).unwrap_or("");
    if name.is_empty() {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "name is required".into()));
    }
    let base_url = if kind == "claude_code" { "local" } else { base_url };
    if kind != "claude_code" && !(base_url.starts_with("http://") || base_url.starts_with("https://")) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "base URL must start with http:// or https://".into()));
    }
    let api_key = req.api_key.as_deref().map(str::trim).filter(|k| !k.is_empty()).map(|k| st.secrets.encrypt(k)).transpose()?;
    if api_key.is_none() && !matches!(kind, "openai_compat" | "claude_code") {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "an API key is required for this kind of connection".into()));
    }
    let row = crate::store::ConnectionRow {
        id: uuid::Uuid::now_v7().to_string(),
        name: name.to_owned(),
        kind: kind.to_owned(),
        base_url: base_url.to_owned(),
        api_key,
        context_window,
        default_model: req.default_model.map(|m| m.trim().to_owned()).filter(|m| !m.is_empty()),
        created_at: now_ms(),
        realms: "[]".into(),
        members: "[]".into(),
        subagent_model: None,
        compact_at: None,
    };
    if let Some(ciphertext) = &oauth_token {
        let mut tx = st.store.pool.begin().await.map_err(anyhow::Error::from)?;
        crate::store::Store::insert_connection_on(&mut tx, &row).await?;
        crate::store::Store::set_claude_code_oauth_token_on(&mut tx, &row.id, Some(ciphertext)).await?;
        tx.commit().await.map_err(anyhow::Error::from)?;
    } else {
        st.store.insert_connection(&row).await?;
    }
    st.models.clear();
    let mut view = connection_view(row);
    view.has_oauth_token = oauth_token.is_some();
    Ok(Json(view))
}

/// The share of the context window a connection may set for compaction.
const COMPACT_AT_RANGE: std::ops::RangeInclusive<u32> = 30..=95;

/// Zero restores automatic; other values are token counts.
fn checked_context_window(n: Option<u64>) -> anyhow::Result<Option<i64>> {
    let n = n.filter(|n| *n != 0);
    anyhow::ensure!(
        n.is_none_or(|n| (1_024..=100_000_000).contains(&n)),
        crate::bad_request("context window must be between 1,024 and 100,000,000 tokens, or 0 for automatic")
    );
    Ok(n.map(|n| n as i64))
}

/// A pool (docs/pools.md): other connections, each with its calls at once.
async fn create_pool(st: &HeadState, req: &api::CreateConnection) -> anyhow::Result<api::Connection> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(crate::bad_request("name is required"));
    }
    let id = uuid::Uuid::now_v7().to_string();
    let members = crate::pools::check_members(st, &id, &req.members).await?;
    let row = crate::store::ConnectionRow {
        id,
        name: name.to_owned(),
        kind: crate::pools::KIND.into(),
        base_url: String::new(),
        api_key: None,
        context_window: checked_context_window(req.context_window)?,
        default_model: req.default_model.as_deref().map(str::trim).filter(|m| !m.is_empty()).map(str::to_owned),
        created_at: now_ms(),
        realms: "[]".into(),
        members: serde_json::to_string(&members)?,
        subagent_model: None,
        compact_at: None,
    };
    st.store.insert_connection(&row).await?;
    st.models.clear();
    Ok(connection_view(row))
}

/// Changes a connection's settings or Claude Code credential.
async fn update_connection(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(req): Json<api::UpdateConnection>,
) -> ApiResult<Json<api::Connection>> {
    let c = st.store.connection(&id).await?.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such connection".into()))?;
    let oauth_change = claude_code_oauth_change(&st, &c.kind, req.oauth_token.as_deref())?;
    let name = req.name.as_deref().map(str::trim).unwrap_or(&c.name).to_owned();
    if name.is_empty() {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "name is required".into()));
    }
    let members = match &req.members {
        Some(_) if c.kind != crate::pools::KIND => {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{} is not a pool: only pools have members", c.name)));
        }
        Some(m) => {
            let members = crate::pools::check_members(&st, &c.id, m).await?;
            crate::memex::check_pool_use(&st, &c.id, &members).await?;
            serde_json::to_string(&members).map_err(anyhow::Error::from)?
        }
        None => c.members.clone(),
    };
    let context_window = match req.context_window {
        Some(n) => checked_context_window(Some(n))?,
        None => c.context_window,
    };
    let subagent_model = match &req.subagent_model {
        Some(m) if c.kind == "claude_code" && !m.trim().is_empty() => {
            return Err(ApiErr(StatusCode::BAD_REQUEST, "subagents run in carbon6's own loop, not on Claude Code".into()));
        }
        Some(m) => Some(m.trim().to_owned()).filter(|m| !m.is_empty()),
        None => c.subagent_model.clone(),
    };
    let compact_at = match req.compact_at {
        Some(0) => None,
        Some(n) if !(COMPACT_AT_RANGE).contains(&n) => {
            return Err(ApiErr(StatusCode::BAD_REQUEST, "compact at must be between 30 and 95 percent, or 0 for the default".into()));
        }
        Some(n) => Some(i64::from(n)),
        None => c.compact_at,
    };
    let row = crate::store::ConnectionRow { name, members, context_window, subagent_model, compact_at, ..c };
    if let Some(ciphertext) = &oauth_change {
        let mut tx = st.store.pool.begin().await.map_err(anyhow::Error::from)?;
        crate::store::Store::update_connection_on(&mut tx, &row).await?;
        crate::store::Store::set_claude_code_oauth_token_on(&mut tx, &id, ciphertext.as_deref()).await?;
        sqlx::query("DELETE FROM claude_code_auth_failures WHERE connection_id = ?")
            .bind(&id)
            .execute(&mut *tx)
            .await
            .map_err(anyhow::Error::from)?;
        tx.commit().await.map_err(anyhow::Error::from)?;
    } else {
        let mut db = st.store.pool.acquire().await.map_err(anyhow::Error::from)?;
        crate::store::Store::update_connection_on(&mut db, &row).await?;
    }
    st.models.clear();
    if let Some(link) = st.local_link.get() {
        link.forget_connection(&id);
    }
    let row = st.store.connection(&id).await?.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such connection".into()))?;
    let mut view = connection_view(row);
    if view.kind == "claude_code" {
        view.has_oauth_token = st.store.has_claude_code_oauth_token(&id).await?;
    }
    Ok(Json(match crate::aliases::get(&st.store, &id).await? {
        Some(alias) => alias_view(&st, view, alias).await?,
        None => view,
    }))
}

async fn require_claude_connection(st: &HeadState, id: &str) -> ApiResult<()> {
    if st.store.connection(id).await?.is_none_or(|c| c.kind != "claude_code") {
        return Err(crate::not_found("no such Claude Code connection").into());
    }
    Ok(())
}

async fn claude_connection_needs_login(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<bool>> {
    require_claude_connection(&st, &id).await?;
    Ok(Json(crate::claude_auth::status(&st, &id).await?))
}

async fn retry_claude_connection_auth(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    require_claude_connection(&st, &id).await?;
    crate::claude_auth::clear(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn switch_connection_alias(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::SwitchConnectionAlias>,
) -> ApiResult<Json<api::Connection>> {
    let alias = crate::aliases::switch(&st.store, &id, &req.target_id, &connection_actor(&caller)).await?;
    st.registry.config_changed(); // Account-scoped memory follows the effective alias target.
    let row = st.store.connection(&id).await?.ok_or_else(|| crate::not_found("no such connection alias"))?;
    Ok(Json(alias_view(&st, connection_view(row), alias).await?))
}

async fn connection_alias_history(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<api::ConnectionAliasChange>>> {
    Ok(Json(crate::aliases::history(&st.store, &id).await?))
}

async fn chatgpt_start(State(st): State<Arc<HeadState>>, Json(req): Json<api::StartChatGptSignIn>) -> ApiResult<Json<api::ChatGptSignIn>> {
    let name = req.name.trim().to_owned();
    // Signing an account in again uses its own client id (each account has
    // one); a new account registers afresh.
    let reauth = match req.connection_id.as_deref().filter(|c| !c.is_empty()) {
        Some(id) => {
            let tokens = chatgpt_saved(&st, id).await?.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such ChatGPT connection".into()))?;
            Some(crate::oauth::Reauth {
                connection_id: id.to_owned(),
                client_id: tokens.client_id,
                id_token: tokens.id_token,
                sub: tokens.sub,
                workspace: tokens.workspace,
            })
        }
        None => None,
    };
    let host_id = chatgpt_host_id(&st).await?;
    Ok(Json(api::ChatGptSignIn { authorize_url: st.oauth.start(&name, st.ui_port, reauth, &host_id, req.login_hint.as_deref()) }))
}

/// A ChatGPT connection's saved sign-in.
async fn chatgpt_saved(st: &HeadState, id: &str) -> anyhow::Result<Option<crate::oauth::ChatGptTokens>> {
    let Some(c) = st.store.connection(id).await?.filter(|c| c.kind == "chatgpt") else { return Ok(None) };
    let Some(blob) = c.api_key.as_deref() else { return Ok(None) };
    Ok(serde_json::from_str(&st.secrets.decrypt(blob)?).ok())
}

/// This head's `ext_agent_host_id` for ChatGPT sign-in: made once, then kept
/// (OpenAI requires it to stay the same across sign-ins and restarts).
async fn chatgpt_host_id(st: &HeadState) -> anyhow::Result<String> {
    const KEY: &str = "chatgpt_host_id";
    if let Some(id) = st.store.setting(KEY).await?.filter(|s| !s.is_empty()) {
        return Ok(id);
    }
    let id = format!("urn:uuid:{}", uuid::Uuid::new_v4());
    st.store.set_setting(KEY, &id).await?;
    Ok(id)
}

/// Saves a sign-in: to the connection signed in again, to the connection
/// already holding this account (and workspace), or as a new connection.
async fn finish_chatgpt(st: &HeadState, callback: &str) -> anyhow::Result<api::Connection> {
    let done = st.oauth.complete(&st.http, callback).await?;
    let secret = st.secrets.encrypt(&serde_json::to_string(&done.tokens)?)?;
    let mut existing = done.reauth.as_ref().map(|r| r.connection_id.clone());
    if existing.is_none() {
        for c in st.store.connections().await?.into_iter().filter(|c| c.kind == "chatgpt") {
            if let Some(t) = chatgpt_saved(st, &c.id).await?
                && !t.sub.is_empty()
                && t.sub == done.tokens.sub
                && t.workspace == done.tokens.workspace
            {
                existing = Some(c.id);
                break;
            }
        }
    }
    if let Some(id) = existing {
        st.store.set_connection_secret(&id, &secret).await?;
        st.models.clear();
        let row = st.store.connection(&id).await?.ok_or_else(|| anyhow::anyhow!("the connection went away"))?;
        return Ok(connection_view(row));
    }
    let who = if done.tokens.email.is_empty() { done.tokens.sub.clone() } else { done.tokens.email.clone() };
    let name = if done.name.is_empty() || done.name == "ChatGPT" { format!("ChatGPT ({who})") } else { done.name };
    let row = crate::store::ConnectionRow {
        id: uuid::Uuid::now_v7().to_string(),
        name,
        kind: "chatgpt".into(),
        base_url: crate::oauth::RESOURCE.into(),
        api_key: Some(secret),
        default_model: None,
        context_window: None,
        created_at: now_ms(),
        realms: "[]".into(),
        members: "[]".into(),
        subagent_model: None,
        compact_at: None,
    };
    st.store.insert_connection(&row).await?;
    st.models.clear();
    Ok(connection_view(row))
}

async fn chatgpt_complete(
    State(st): State<Arc<HeadState>>,
    Json(req): Json<api::CompleteChatGptSignIn>,
) -> ApiResult<Json<api::Connection>> {
    Ok(Json(finish_chatgpt(&st, &req.callback_url).await?))
}

/// The OAuth redirect lands here when the browser runs on the head machine.
async fn chatgpt_callback(State(st): State<Arc<HeadState>>, uri: Uri) -> Response {
    let query = uri.query().unwrap_or_default();
    match finish_chatgpt(&st, query).await {
        Ok(_) => axum::response::Redirect::to("/settings?signed_in=chatgpt").into_response(),
        Err(e) => {
            let msg =
                e.downcast_ref::<crate::UserError>().map(|u| u.to_string()).unwrap_or_else(|| "sign-in failed; see the head's log".into());
            let html = format!(
                "<!doctype html><meta charset=utf-8><title>carbon6</title><p style=\"font-family:sans-serif\">ChatGPT sign-in failed: {}</p><p><a href=\"/settings\">Back to settings</a></p>",
                html_escape(&msg)
            );
            (StatusCode::BAD_REQUEST, axum::response::Html(html)).into_response()
        }
    }
}

/// A body that may carry attachments: up to 20 MB of them (sessions.rs),
/// as base64 (a third more) in JSON. The default 2 MB refused a screenshot.
const ATTACHED_BODY: usize = 32 * 1024 * 1024;

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

async fn delete_connection(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    let deleted = match st.store.delete_connection(&id).await {
        Err(e)
            if e.downcast_ref::<sqlx::Error>().and_then(sqlx::Error::as_database_error).is_some_and(|e| e.is_foreign_key_violation()) =>
        {
            return Err(ApiErr(
                StatusCode::CONFLICT,
                "this connection is an active alias target; switch or delete its aliases first".into(),
            ));
        }
        result => result?,
    };
    if !deleted {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such connection".into()));
    }
    st.models.clear();
    if let Some(link) = st.local_link.get() {
        link.forget_connection(&id);
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Lists models from the provider. The head calls the provider directly here;
/// all model calls for sessions happen on workers.
#[derive(Default, serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct ModelQuery {
    /// Test the saved connection without reading or populating the cache.
    #[serde(default)]
    fresh: bool,
}

async fn connection_models(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<ModelQuery>,
) -> ApiResult<Json<Vec<String>>> {
    let generation = st.models.generation();
    let c = model_connection(&st, &id, caller.realm.as_deref()).await?;
    if c.kind == crate::pools::KIND {
        // The cheap union uses each member's cache. Caching it again
        // would make a stale member list fresh for another ten minutes.
        return Ok(Json(crate::pools::models(&st, &c, q.fresh).await?));
    }
    if q.fresh {
        return list_connection_models(&st, &c).await.map(Json);
    }
    connection_models_of(&st, &c, generation).await.map(Json)
}

async fn connection_cache_lifetimes(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<api::cache::ModelCacheLifetime>>> {
    Ok(Json(crate::cache_lifetime::list(&st, &id, caller.realm.as_deref()).await?))
}

async fn model_connection(st: &HeadState, id: &str, realm: Option<&str>) -> ApiResult<crate::store::ConnectionRow> {
    let resolved = st
        .store
        .resolve_connection(id)
        .await?
        .filter(|c| realm.is_none_or(|r| crate::realms::available(&c.row.realms, r)))
        .ok_or_else(|| crate::not_found("no such connection"))?;
    let mut row = resolved.row;
    if let Some(id) = resolved.resolved_connection_id {
        row.id = id;
    }
    Ok(row)
}

/// A (non-pool) connection's models, from its provider.
pub(crate) async fn connection_models_of(st: &HeadState, c: &crate::store::ConnectionRow, generation: u64) -> ApiResult<Vec<String>> {
    let cache = st.models.clone();
    let st = st.arc().ok_or_else(|| anyhow::anyhow!("head has stopped"))?;
    let c = c.clone();
    cache
        .get(c.id.clone(), generation, move || async move { list_connection_models(&st, &c).await })
        .await
        .map_err(|(status, message)| ApiErr(status, message))
}

pub(crate) async fn list_connection_models(st: &HeadState, c: &crate::store::ConnectionRow) -> ApiResult<Vec<String>> {
    let key = match c.kind.as_str() {
        "chatgpt" => crate::sessions::chatgpt_tokens(st, &c.id).await?.access_token,
        _ => c.api_key.as_deref().map(|k| st.secrets.decrypt(k)).transpose()?.unwrap_or_default(),
    };
    list_models(&c.kind, &c.base_url, &key).await
}

/// Lists a provider's models; this doubles as the connection check, since it
/// needs the server to be reachable and the key to be accepted.
async fn list_models(kind: &str, base_url: &str, key: &str) -> ApiResult<Vec<String>> {
    let models = match kind {
        // Claude Code model aliases; full model ids work too.
        "claude_code" => return Ok(["opus", "sonnet", "haiku", "fable"].map(String::from).to_vec()),
        "anthropic" => c6_llm::anthropic::list_models(base_url, key).await,
        _ => c6_llm::openai_chat::list_models(base_url, key).await,
    };
    models.map_err(|e| {
        let msg = match &e {
            c6_llm::LlmError::Http { status: 401 | 403, .. } => "the server rejected the API key".to_owned(),
            c6_llm::LlmError::Http { status: 404, .. } => "the server has no model list at this URL (check the base URL)".to_owned(),
            c6_llm::LlmError::Network(n) => format!("cannot reach the server: {n}"),
            other => other.to_string(),
        };
        ApiErr(StatusCode::BAD_GATEWAY, msg)
    })
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct TestConnection {
    kind: Option<String>,
    #[serde(default)]
    base_url: String,
    api_key: Option<String>,
    /// Test a saved connection, optionally with a new key.
    connection_id: Option<String>,
}

/// Checks connection details before (or after) saving and returns the
/// models the server offers.
async fn test_connection(State(st): State<Arc<HeadState>>, Json(req): Json<TestConnection>) -> ApiResult<Json<Vec<String>>> {
    if req.api_key.is_none()
        && let Some(id) = &req.connection_id
        && (req.base_url.trim().is_empty() || crate::aliases::get(&st.store, id).await?.is_some())
    {
        let c = model_connection(&st, id, None).await?;
        if c.kind == crate::pools::KIND {
            return Ok(Json(crate::pools::models(&st, &c, true).await?));
        }
        return list_connection_models(&st, &c).await.map(Json);
    }
    let kind = req.kind.as_deref().filter(|k| !k.is_empty()).unwrap_or("openai_compat");
    let base = match (req.base_url.trim(), kind) {
        ("", "anthropic") => "https://api.anthropic.com",
        ("", "openai") => "https://api.openai.com/v1",
        ("", "claude_code") => "local",
        ("", _) => return Err(ApiErr(StatusCode::BAD_REQUEST, "enter a base URL".into())),
        (u, _) => u,
    };
    let mut key = req.api_key.unwrap_or_default().trim().to_owned();
    if key.is_empty()
        && let Some(id) = req.connection_id
        && let Some(c) = st.store.connection(&id).await?
    {
        key = c.api_key.as_deref().map(|k| st.secrets.decrypt(k)).transpose()?.unwrap_or_default();
    }
    Ok(Json(list_models(kind, base.trim_end_matches('/'), &key).await?))
}

// --- Sessions -------------------------------------------------------------------

const SESSION_LIST_LIMIT: i64 = 200;
const EVENT_PAGE: i64 = 1000;

/// The session list a caller sees: its realm's, or (you, root) every
/// realm's most recent.
pub async fn sessions_snapshot(st: &HeadState, caller: &Caller) -> anyhow::Result<Vec<api::Session>> {
    let rows = st.store.sessions(caller.realm.as_deref(), SESSION_LIST_LIMIT).await?;
    let rows: Vec<_> = rows.iter().filter(|r| !crate::watchers::is_watcher(r)).collect();
    let working = st.store.session_activity(caller.realm.as_deref()).await?;
    let work = crate::work::session_tags(st, caller.realm.as_deref()).await?;
    let ids: Vec<_> = rows.iter().map(|row| row.id.as_str()).collect();
    let followups = crate::followups::counts(st, &ids).await?;
    let goals = crate::goals::all(st).await?;
    let updates = crate::status_updates::all(st).await?;
    let mut grouping = session_group_sources(st, &ids).await?;
    let mut sessions: Vec<_> = rows
        .into_iter()
        .map(|r| {
            // Subagents and side chats serve their tree's work.
            let tag = work.get(&r.id).or_else(|| r.root_id.as_ref().and_then(|root| work.get(root)));
            api::Session {
                work: tag.cloned(),
                grouping: session_groups(r, tag, grouping.remove(&r.id).unwrap_or_default()),
                followups: followups.get(&r.id).copied().unwrap_or(0),
                goal: goals.get(&r.id).cloned(),
                updates: updates.get(&r.id).cloned(),
                ..crate::convert::session_with_activity(r, working.get(&r.id), st.assistant.head_id())
            }
        })
        .collect();
    project_session_health(st, &mut sessions).await?;
    Ok(sessions)
}

#[derive(Default, sqlx::FromRow)]
struct SessionGroupSource {
    id: String,
    realm_title: Option<String>,
    connection_title: Option<String>,
    create_spec: Option<Vec<u8>>,
    started: Option<Vec<u8>>,
}

async fn session_group_sources(st: &HeadState, ids: &[&str]) -> anyhow::Result<HashMap<String, SessionGroupSource>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    // Fetch only the authorized list's rows, in one query. Use the creation
    // command for sessions still starting and the initial journal event for
    // imported sessions without a head-authored creation spec.
    let sources = sqlx::query_as::<_, SessionGroupSource>(
        "SELECT s.id, r.name AS realm_title, c.name AS connection_title, \
         (SELECT data FROM commands WHERE session_id = s.id ORDER BY seq LIMIT 1) AS create_spec, \
         e.data AS started \
         FROM sessions s LEFT JOIN realms r ON r.id = s.realm LEFT JOIN connections c ON c.id = s.connection_id \
         LEFT JOIN events e ON e.session_id = s.id AND e.seq = 1 \
         WHERE s.id IN (SELECT value FROM json_each(?))",
    )
    .bind(serde_json::to_string(ids)?)
    .fetch_all(&st.store.pool)
    .await?;
    Ok(sources.into_iter().map(|source| (source.id.clone(), source)).collect())
}

fn session_groups(
    row: &crate::store::SessionRow,
    work: Option<&api::work::WorkTag>,
    source: SessionGroupSource,
) -> BTreeMap<String, api::SessionGroup> {
    use prost::Message as _;

    let mut groups = BTreeMap::new();
    let mut add = |key: &str, value: &str, title: &str| {
        if !value.is_empty() {
            let title = if title.is_empty() { value } else { title };
            groups.insert(key.to_owned(), api::SessionGroup { value: value.to_owned(), title: title.to_owned() });
        }
    };
    if let Some(work) = work {
        add("work", &work.id, &work.title);
        add("project", &work.project, &work.project_title);
    }
    add("realm", &row.realm, source.realm_title.as_deref().unwrap_or_default());
    add("connection", &row.connection_id, source.connection_title.as_deref().unwrap_or_default());
    add("model", &row.model, "");
    let labels = row.user_labels();
    let template = if row.remote_template.is_empty() {
        labels.iter().filter_map(|label| label.strip_prefix("template:")).find(|name| !name.is_empty()).unwrap_or_default()
    } else {
        &row.remote_template
    };
    add("template", template, "");

    let spec = source.create_spec.as_deref().and_then(|data| match c6_proto::decode_stored_command(data).ok()?.kind? {
        c6_proto::session_command::Kind::Create(spec) => Some(spec),
        _ => None,
    });
    let started = source.started.as_deref().and_then(|data| match c6_proto::SessionEvent::decode(data).ok()?.kind? {
        c6_proto::session_event::Kind::Started(started) => Some(started),
        _ => None,
    });
    let assignment = started
        .as_ref()
        .and_then(|s| s.topology_assignment.as_ref())
        .map(|a| (a.topology_json.as_str(), a.role_json.as_deref()))
        .or_else(|| spec.as_ref().and_then(|s| Some((s.topology_json.as_deref()?, s.topology_role_json.as_deref()))));
    let role = started.as_ref().map(|s| s.topology_role.clone()).filter(|role| !role.is_empty()).or_else(|| {
        let role: api::topology::Role = serde_json::from_str(assignment?.1?).ok()?;
        (!role.name.is_empty()).then_some(role.name)
    });
    if let Some(role) = role.as_deref() {
        add("role", role, "");
    }
    if let Some(topology) =
        assignment.and_then(|(json, _)| serde_json::from_str::<api::topology::Topology>(json).ok()).filter(|t| !t.id.is_empty())
    {
        let name = if topology.name.is_empty() { &topology.id } else { &topology.name };
        if let Some(role) = role.as_deref() {
            add("topology", &format!("{}\u{1e}{role}", topology.id), &format!("{name} · {role}"));
        } else {
            add("topology", &topology.id, name);
        }
    }
    groups
}

/// Project losses, leased recovery stops, and current actor waits on authorized rows.
/// These do not appear in the worker-authored session journal.
pub(crate) async fn project_session_health(st: &HeadState, sessions: &mut [api::Session]) -> anyhow::Result<()> {
    if sessions.is_empty() {
        return Ok(());
    }
    crate::liveness::hydrate_sessions(st, sessions).await?;
    let ids = serde_json::to_string(&sessions.iter().map(|s| &s.id).collect::<Vec<_>>())?;
    let losses: std::collections::HashMap<String, String> = sqlx::query_as::<_, (String, String)>(
        "SELECT session_id, cause FROM active_liveness_losses \
         WHERE session_id IN (SELECT value FROM json_each(?)) \
         ORDER BY observed_at, id",
    )
    .bind(ids)
    .fetch_all(&st.store.pool)
    .await?
    .into_iter()
    .collect();
    let ids = sessions.iter().map(|s| s.id.as_str()).collect();
    let recovering: std::collections::HashSet<_> =
        crate::sessions::recovery_attention(st, Some(&ids)).await?.into_iter().map(|s| s.id).collect();
    for session in sessions {
        session.liveness_loss = losses.get(&session.id).cloned();
        session.recovery_stuck = recovering.contains(&session.id);
    }
    Ok(())
}

/// The web UI broke (a panic, or an error that leaves it unable to answer):
/// what it said, for the head's log, since nobody reads a browser's console.
async fn ui_error(State(st): State<Arc<HeadState>>, Json(e): Json<serde_json::Value>) -> StatusCode {
    let text = |k: &str| e[k].as_str().unwrap_or("").chars().take(2000).collect::<String>();
    tracing::warn!(page = %text("page"), message = %text("message"), stack = %text("stack"), "the web UI broke");
    crate::watchers::signal(&st, "ui", &format!("{} ({})", text("message"), text("page"))).await;
    StatusCode::NO_CONTENT
}

// --- Watchers (docs/watchers.md) ---

async fn list_watchers(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::watchers::Watcher>>> {
    Ok(Json(crate::watchers::list(&st).await?))
}

async fn put_watcher(
    State(st): State<Arc<HeadState>>,
    Path(name): Path<String>,
    Json(mut d): Json<api::watchers::WatcherDef>,
) -> ApiResult<Json<api::watchers::WatcherDef>> {
    d.name = name;
    Ok(Json(crate::watchers::save(&st, d).await?))
}

async fn reset_watcher(State(st): State<Arc<HeadState>>, Path(name): Path<String>) -> ApiResult<StatusCode> {
    crate::watchers::reset(&st, &name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn run_watcher(
    State(st): State<Arc<HeadState>>,
    Path(name): Path<String>,
    Json(r): Json<api::watchers::WatcherRun>,
) -> ApiResult<StatusCode> {
    crate::watchers::run_now(&st, &name, r.session.as_deref()).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn watcher_findings(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<api::watchers::FindingsQuery>,
) -> ApiResult<Json<Vec<api::watchers::Finding>>> {
    Ok(Json(crate::watchers::findings(&st, &q, caller.realm.as_deref()).await?))
}

async fn session_watch(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::watchers::SessionWatch>> {
    Ok(Json(crate::watchers::of_session(&st, &id).await?))
}

async fn list_sessions(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::Session>>> {
    Ok(Json(sessions_snapshot(&st, &caller).await?))
}

async fn create_session(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    Json(mut req): Json<api::CreateSession>,
) -> ApiResult<Json<api::Session>> {
    check_session_source(&st, &caller, &headers, "start a new session like this one").await?;
    req.realm = Some(caller.realm_for_new(req.realm.as_deref())?);
    if req.incognito {
        if req.work.as_deref().is_some_and(|w| !matches!(w.trim(), "" | "none"))
            || !req.work_refs.is_empty()
            || req.todo.is_some()
            || !req.todos.is_empty()
        {
            return Err(crate::bad_request("Incognito sessions cannot be attached to work or to-dos").into());
        }
        req.work = None;
        return Ok(Json(crate::sessions::create_from(&st, req, &caller).await?));
    }
    let (work, refs, prompt) = (req.work.take(), std::mem::take(&mut req.work_refs), req.prompt.clone().unwrap_or_default());
    let mut todos = std::mem::take(&mut req.todos);
    if let Some(t) = req.todo.take() {
        todos.insert(0, t);
    }
    // Started on to-dos: named after the first (and how many more), unless
    // you named it.
    if let (Some(w), Some(t)) = (work.as_deref(), todos.first())
        && req.title.as_deref().is_none_or(|t| t.trim().is_empty())
    {
        req.title = crate::work::todo_text(&st, w, t).await.map(|first| match todos.len() {
            1 => first,
            n => format!("{first} + {} more", n - 1),
        });
    }
    // In a project: the project's context follows the first message.
    if let Some(p) = crate::projects::with_context(&st, work.as_deref(), &prompt).await {
        req.prompt = Some(p);
    }
    // Preserve explicit membership long enough to build the first session
    // spec, before on_new_session stores the attachment below.
    req.work = work.clone();
    let s = crate::sessions::create_from(&st, req, &caller).await?;
    // The work it belongs to (docs/work.md §4), and the to-do it's on.
    crate::work::on_new_session(&st, &s, work.as_deref(), &refs, &prompt, &todos).await;
    if crate::project_contract::for_session(&st, &s.id).await?.is_some()
        && let Err(error) = crate::sessions::refresh_specs(&st, None).await
    {
        tracing::warn!("refreshing project membership after session creation: {error:#}");
    }
    // Its worktree may be its work's place (docs/dev-starts.md §4).
    crate::starts::record_place(&st, &s.id).await;
    Ok(Json(s))
}

async fn create_side_chat(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<api::CreateSideChat>,
) -> ApiResult<Json<api::Session>> {
    require_retained(&visible_session(&st, &caller, &id).await?, "fork a side chat")?;
    Ok(Json(crate::sessions::create_side_chat_from(&st, &id, req, &caller).await?))
}

/// The web UI's CA, for devices to trust (public: it is a certificate).
async fn ui_ca_pem(State(st): State<Arc<HeadState>>) -> Response {
    match &st.ui_ca {
        Some(ca) => (
            [(header::CONTENT_TYPE, "application/x-pem-file"), (header::CONTENT_DISPOSITION, "attachment; filename=\"carbon6-ca.pem\"")],
            ca.cert_pem().to_owned(),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "this head does not issue its own HTTPS certificate").into_response(),
    }
}

/// The same CA in DER, as Android's certificate installer wants it.
async fn ui_ca_crt(State(st): State<Arc<HeadState>>) -> Response {
    match &st.ui_ca {
        Some(ca) => (
            [
                (header::CONTENT_TYPE, "application/x-x509-ca-cert"),
                (header::CONTENT_DISPOSITION, "attachment; filename=\"carbon6-ca.crt\""),
            ],
            ca.cert_der().to_vec(),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "this head does not issue its own HTTPS certificate").into_response(),
    }
}

/// The same CA as an Apple configuration profile (iPhone, iPad, Mac).
async fn ui_ca_profile(State(st): State<Arc<HeadState>>) -> Response {
    match &st.ui_ca {
        Some(ca) => (
            [
                (header::CONTENT_TYPE, "application/x-apple-aspen-config"),
                (header::CONTENT_DISPOSITION, "attachment; filename=\"carbon6-ca.mobileconfig\""),
            ],
            ca.mobileconfig(),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "this head does not issue its own HTTPS certificate").into_response(),
    }
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct FindQuery {
    q: String,
}

async fn session_matches(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Query(f): Query<FindQuery>,
) -> ApiResult<Json<api::SessionMatches>> {
    Ok(Json(crate::search::session_matches(&st.store, &id, &f.q).await?))
}

/// The session's open decisions, to answer in it.
async fn session_decisions(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<api::Decision>>> {
    Ok(Json(crate::decisions::of_session(&st, &id, &caller).await?))
}

/// What waits on you here and in this session's subagents.
async fn session_waiting(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<api::AttentionItem>>> {
    Ok(Json(crate::attention::of_session(&st, &id, &caller).await?))
}

/// What you'd likely type next (docs/suggestions.md): 204 when there's none.
async fn session_suggestion(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Response> {
    Ok(match crate::suggestions::get(&st, &id, &caller).await? {
        Some(s) => Json(s).into_response(),
        None => StatusCode::NO_CONTENT.into_response(),
    })
}

async fn task_shift_offer(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Option<api::TaskShiftOffer>>> {
    let row = visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::task_shift::get(&st, &row).await?))
}

async fn task_shift_status(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(target): Query<api::InRealm>,
) -> ApiResult<Json<api::TaskShiftStatus>> {
    let realm = realm_for(&st, &caller, &target).await?;
    Ok(Json(crate::task_shift::status(&st, &realm).await?))
}

async fn task_shift_choice(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(choice): Json<api::TaskShiftChoice>,
) -> ApiResult<StatusCode> {
    let row = visible_session(&st, &caller, &id).await?;
    if !caller.human_origin(st.auth.required) {
        return Err(crate::forbidden("Only the browser can answer a fresh-start offer").into());
    }
    crate::task_shift::choose(&st, &row, choice).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn task_shift_handover(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, command_id)): Path<(String, String)>,
) -> ApiResult<Json<api::TaskShiftHandover>> {
    let row = visible_session(&st, &caller, &id).await?;
    if !caller.human_origin(st.auth.required) {
        return Err(crate::forbidden("Only the browser can request a handover").into());
    }
    Ok(Json(crate::task_shift::handover(&st, &row, &command_id).await?))
}

/// A name for the session to start from (the Rename box's Suggest).
async fn session_name_suggestion(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::SuggestedName>> {
    let row = st
        .store
        .session(&id)
        .await?
        .filter(|r| caller.sees(&r.realm))
        .ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such session".into()))?;
    match crate::naming::suggest(&st, &row).await {
        Ok(title) => Ok(Json(api::SuggestedName { title })),
        Err(e) => Err(ApiErr(StatusCode::BAD_GATEWAY, format!("no name to suggest: {e:#}"))),
    }
}

async fn suggestion_seen(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(s): Json<api::SuggestionSeen>,
) -> ApiResult<StatusCode> {
    if st.store.is_incognito(&id) {
        return Ok(StatusCode::NO_CONTENT);
    }
    crate::suggestions::seen(&st, &id, s.for_seq, s.accepted).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// What a session did since you last looked: 204 while its catch-up is off.
async fn session_catchup(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<api::CatchupQuery>,
) -> ApiResult<Response> {
    if visible_session(&st, &caller, &id).await?.incognito {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    Ok(match crate::catchup::get(&st, &id, &q, &caller).await? {
        Some(c) => Json(c).into_response(),
        None => StatusCode::NO_CONTENT.into_response(),
    })
}

/// A session's turns, for its timeline (the glance's outline, the rows of
/// folded turns).
async fn session_timeline(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<api::TimelineQuery>,
) -> ApiResult<Json<Vec<api::TimelineTurn>>> {
    Ok(Json(crate::timeline::get(&st, &id, &q, &caller).await?))
}

async fn session_prompts(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<api::PromptsQuery>,
) -> ApiResult<Json<api::PromptsPage>> {
    Ok(Json(crate::session_history::get(&st, &id, &q, &caller).await?))
}

async fn get_session_view(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::SessionViewSettings>> {
    Ok(Json(crate::catchup::view(&st, &id, &caller).await?))
}

async fn put_session_view(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(v): Json<api::SessionViewSettings>,
) -> ApiResult<StatusCode> {
    if visible_session(&st, &caller, &id).await?.incognito {
        return Ok(StatusCode::NO_CONTENT);
    }
    crate::catchup::set_view(&st, &id, &v, &caller).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_suggestion_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::SuggestionSettings>> {
    let raw = st.store.setting(crate::suggestions::KEY).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

async fn put_suggestion_settings(State(st): State<Arc<HeadState>>, Json(s): Json<api::SuggestionSettings>) -> ApiResult<StatusCode> {
    st.store.set_setting(crate::suggestions::KEY, &serde_json::to_string(&s).unwrap_or_default()).await?;
    Ok(StatusCode::NO_CONTENT)
}

const SESSION_GROUPING: &str = "session_grouping";

async fn get_decision_clarity(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<bool>> {
    let raw = match caller.realm {
        Some(realm) => st.store.setting_for(crate::decision_clarity::SETTING, &realm).await?,
        None => st.store.setting(crate::decision_clarity::SETTING).await?,
    };
    Ok(Json(crate::decision_clarity::enabled(raw.as_deref())))
}

async fn put_decision_clarity(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(enabled): Json<bool>,
) -> ApiResult<StatusCode> {
    let write = st.store.set_setting(crate::decision_clarity::SETTING, if enabled { "true" } else { "false" });
    match caller.realm {
        Some(realm) => crate::store::SETTINGS_REALM.scope(realm, write).await?,
        None => write.await?,
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn get_decision_backfill_config(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<crate::decision_backfill::Config>> {
    Ok(Json(crate::decision_backfill::get_config(&st, &caller).await?))
}

async fn put_decision_backfill_config(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(config): Json<crate::decision_backfill::Config>,
) -> ApiResult<StatusCode> {
    crate::decision_backfill::put_config(&st, &caller, config).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The single per-realm setting behind a Settings page's name. Decision
/// backfill uses grouped keys and does not have a page-wide inheritance toggle.
fn per_realm_key(name: &str) -> ApiResult<&'static str> {
    match name {
        "suggestions" => Ok(crate::suggestions::KEY),
        "decision-clarity" => Ok(crate::decision_clarity::SETTING),
        "web-search" => Ok(crate::sessions::WEB_SEARCH),
        "assistant" => Ok(crate::assistant::SETTING),
        "subagent-limits" => Ok(crate::sessions::SUBAGENT_LIMITS),
        "capability-dedupe-seconds" => Ok(crate::project_contract::CAPABILITY_DEDUPE_SECONDS),
        "incognito-idle-erase-minutes" => Ok(crate::incognito::IDLE_ERASE_SETTING),
        "claude-code-tools" => Ok(crate::sessions::CLAUDE_CODE_TOOLS),
        "brief" => Ok(crate::memex::BRIEF),
        "work" => Ok(crate::work::SETTING),
        "docs" => Ok(crate::docs::session::SETTING),
        _ => Err(ApiErr(StatusCode::NOT_FOUND, format!("{name:?} is not a setting a realm sets for itself"))),
    }
}

/// Whether the caller's realm sets this itself (else root's applies).
async fn get_own_setting(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let key = per_realm_key(&name)?;
    let own = match &caller.realm {
        Some(r) => st.store.has_own_setting(key, r).await?,
        None => true,
    };
    Ok(Json(serde_json::json!({ "own": own })))
}

/// The caller's realm goes back to root's value.
async fn drop_own_setting(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    let key = per_realm_key(&name)?;
    let Some(r) = &caller.realm else {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "root's is the default every realm inherits; change it instead".into()));
    };
    st.store.drop_own_setting(key, r).await?;
    if key == crate::sessions::SUBAGENT_LIMITS {
        crate::sessions::refresh_notice_limits(&st, None).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Each realm groups its own list.
fn grouping_key(caller: &Caller) -> String {
    match &caller.realm {
        Some(r) => format!("{SESSION_GROUPING}:{r}"),
        None => SESSION_GROUPING.to_owned(),
    }
}

async fn get_session_grouping(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<api::SessionGrouping>> {
    let raw = st.store.setting(&grouping_key(&caller)).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

/// Each level is a session property or label key (`project`, `repo`), at most once.
async fn put_session_grouping(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(mut g): Json<api::SessionGrouping>,
) -> ApiResult<StatusCode> {
    for l in &mut g.levels {
        *l = l.trim().trim_end_matches(':').to_owned();
    }
    let mut seen = std::collections::HashSet::new();
    for l in &g.levels {
        if l.is_empty() || l.len() > 64 || !l.chars().all(|c| c.is_alphanumeric() || "-_.".contains(c)) || !seen.insert(l.clone()) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{l:?} is not a valid grouping key (letters, digits, - _ ., each once)")));
        }
    }
    st.store.set_setting(&grouping_key(&caller), &serde_json::to_string(&g).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

const SESSION_FACETS: &str = "session_facets";

/// One user per head: this preference is global, not realm-scoped.
async fn get_transcript_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::TranscriptSettings>> {
    let raw = st.store.setting("transcript_display").await?;
    Ok(Json(raw.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()))
}

async fn put_transcript_settings(State(st): State<Arc<HeadState>>, Json(settings): Json<api::TranscriptSettings>) -> ApiResult<StatusCode> {
    st.store.set_setting("transcript_display", &serde_json::to_string(&settings).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Like transcript display, one preference for the head's user, not per realm.
async fn get_session_bar_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::SessionBarSettings>> {
    let raw = st.store.setting("session_bar_display").await?;
    Ok(Json(raw.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()))
}

async fn put_session_bar_settings(
    State(st): State<Arc<HeadState>>,
    Json(settings): Json<api::SessionBarSettings>,
) -> ApiResult<StatusCode> {
    st.store.set_setting("session_bar_display", &serde_json::to_string(&settings).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn facets_key(caller: &Caller) -> String {
    match &caller.realm {
        Some(r) => format!("{SESSION_FACETS}:{r}"),
        None => SESSION_FACETS.to_owned(),
    }
}

/// Which aspects a session's header shows: each realm chooses its own.
async fn get_session_facets(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<api::marks::SessionFacets>> {
    let raw = st.store.setting(&facets_key(&caller)).await?;
    Ok(Json(raw.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()))
}

async fn put_session_facets(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(f): Json<api::marks::SessionFacets>,
) -> ApiResult<StatusCode> {
    if let Some(a) = f.shown.iter().find(|a| !api::marks::ASPECTS.contains(&a.as_str())) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{a:?} is not an aspect (one of {})", api::marks::ASPECTS.join(", "))));
    }
    // In the aspects' own order, each once.
    let shown = api::marks::ASPECTS.into_iter().filter(|a| f.shown.iter().any(|x| x == a)).map(str::to_owned).collect();
    let value = serde_json::to_string(&api::marks::SessionFacets { shown, tile_bars: f.tile_bars }).map_err(anyhow::Error::from)?;
    st.store.set_setting(&facets_key(&caller), &value).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_marks(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<api::marks::Marks>> {
    Ok(Json(crate::marks::book(&st, &caller).await?))
}

async fn put_mark(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(m): Json<api::marks::SetMark>,
) -> ApiResult<Json<api::marks::Marks>> {
    Ok(Json(crate::marks::set(&st, &caller, &m).await?))
}

async fn search(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<api::SearchQuery>,
) -> ApiResult<Json<api::SearchResponse>> {
    let mut found = crate::search::search(&st.store, &q, st.assistant.head_id()).await?;
    found.results.retain(|r| caller.sees(&r.session.realm));
    Ok(Json(found))
}

async fn get_session(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::SessionDetail>> {
    let row = st.store.session(&id).await?.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such session".into()))?;
    let working = st.store.session_activity(Some(&row.realm)).await?;
    let worker_id: Option<WorkerId> = row.worker_id.parse().ok();
    let worker = match worker_id {
        Some(w) => st.store.worker(w).await?,
        None => None,
    };
    let queued = st.store.queued_inputs(&id).await?.iter().map(crate::convert::queued).collect();
    let mut session = crate::convert::session_with_activity(&row, working.get(&row.id), st.assistant.head_id());
    session.updates = crate::status_updates::get(&st, &id).await?;
    project_session_health(&st, std::slice::from_mut(&mut session)).await?;
    let topology_roles = crate::sessions::topology_roles(&st, &row).await?;
    let has_topology = !topology_roles.is_empty() || crate::sessions::session_requires_topology(&st, &id).await?;
    Ok(Json(api::SessionDetail {
        session,
        worker_name: worker.map(|w| w.name).unwrap_or_else(|| "(removed)".into()),
        worker_online: worker_id.is_some_and(|w| st.registry.get(w).is_some()),
        queued,
        has_topology,
        topology_roles,
    }))
}

async fn get_topology_pin(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<bool>> {
    let session = visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::sessions::topology_pin(&st, &session.id).await?))
}

async fn put_topology_pin(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(pinned): Json<bool>,
) -> ApiResult<Json<bool>> {
    let session = visible_session(&st, &caller, &id).await?;
    if !caller.human_origin(st.auth.required) {
        return Err(crate::forbidden("Only the user can pin or unpin a topology revision").into());
    }
    Ok(Json(crate::sessions::set_topology_pin(&st, &session.id, pinned).await?))
}

/// The longest name a session can be given.
const MAX_TITLE: usize = 120;

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct UpdateSession {
    title: Option<String>,
    archived: Option<bool>,
    /// The user's explicit selection from archive-docs. Agents archive
    /// documents separately, through their document permission gate.
    #[serde(default)]
    archive_docs: Vec<String>,
}

async fn update_session(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<UpdateSession>,
) -> ApiResult<StatusCode> {
    if req.archived.is_some() {
        let session = visible_session(&st, &caller, &id).await?;
        if session.parent_id.is_some() {
            return Err(crate::bad_request("archive or unarchive the top-level conversation instead").into());
        }
        if session.incognito {
            if req.archived != Some(true) {
                return Err(crate::bad_request("Incognito sessions are erased, not archived, and cannot be restored").into());
            }
            if !req.archive_docs.is_empty() || req.title.is_some() {
                return Err(crate::bad_request("Erasing an incognito session cannot rename it or archive documents").into());
            }
            return erase_session(State(st), Extension(caller), Path(id)).await;
        }
    }
    let selected = if req.archive_docs.is_empty() {
        Vec::new()
    } else {
        if crate::agent_ops::actor().is_some() {
            return Err(crate::forbidden(
                "archiving a session leaves its documents alone; use docs.archive_many to ask for a document cleanup",
            )
            .into());
        }
        if req.archived != Some(true) {
            return Err(crate::bad_request("archive_docs is only a selection for archiving a session").into());
        }
        let session = st.store.session(&id).await?.ok_or_else(|| crate::not_found("no such session"))?;
        if !caller.sees(&session.realm) {
            return Err(crate::not_found("no such session").into());
        }
        let selected = crate::docs::archive::selection(&req.archive_docs)?;
        let family = crate::docs::archive::family(&st, &id).await?;
        let pool = crate::docs::pool(&st, &session.realm).await?;
        // Validate every id before changing either the session or any doc.
        // Soft-deleted/already archived docs may have changed since the
        // dialog opened: archive_many skips those without widening it.
        for doc in &selected {
            let maker: Option<String> = sqlx::query_scalar("SELECT created_by FROM docs WHERE id = ?")
                .bind(doc)
                .fetch_optional(&pool)
                .await
                .map_err(anyhow::Error::from)?;
            if !maker.is_some_and(|by| family.contains(&crate::agent_ops::made_by(&by))) {
                return Err(crate::bad_request(format!("document {doc} wasn't made by this session or its subagents")).into());
            }
        }
        selected
    };
    let mut found = true;
    if let Some(t) = req.title.as_deref().map(str::trim) {
        if t.is_empty() {
            return Err(ApiErr(StatusCode::BAD_REQUEST, "a session's name can't be empty".into()));
        }
        if t.chars().count() > MAX_TITLE {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("a session's name can be at most {MAX_TITLE} characters")));
        }
        found &= st.store.set_title(&id, t).await?;
        // Your name wins: never named by itself (an Undo of its name too).
        crate::naming::forget(&st, &id).await?;
    }
    if let Some(a) = req.archived {
        let cleanup = if a && !selected.is_empty() {
            let realm = crate::realms::of_session(&st, &id).await?.ok_or_else(|| crate::not_found("no such session"))?;
            let result = crate::docs::archive::archive_many(&st, &realm, &selected, &crate::docs::by_of(&caller)).await?;
            let failures: Vec<_> = result.skipped.iter().filter(|s| !matches!(s.reason.as_str(), "gone" | "already archived")).collect();
            if !failures.is_empty() {
                // Stale selections are harmless, but do not announce that
                // cleanup succeeded when a document could not be changed.
                // Earlier successes remain archived and are reported too.
                return Err(ApiErr(
                    StatusCode::CONFLICT,
                    format!(
                        "Session kept open: some documents could not be archived. Archived ids: {}. Failures: {}",
                        result.archived.join(", "),
                        failures.iter().map(|s| format!("{}: {}", s.id, s.reason)).collect::<Vec<_>>().join("; ")
                    ),
                ));
            }
            Some(result)
        } else {
            None
        };
        let updated = st.store.set_archived(&id, a).await;
        if let Some(cleanup) = cleanup {
            let failure = match &updated {
                Err(e) => Some(format!("{e:#}")),
                Ok(false) => Some("no such session".into()),
                Ok(true) => None,
            };
            if let Some(failure) = failure {
                return Err(ApiErr(
                    StatusCode::CONFLICT,
                    format!("Session kept open: could not archive the session: {failure}. Archived ids: {}.", cleanup.archived.join(", ")),
                ));
            }
        }
        found &= updated?;
        if a && found {
            crate::followups::on_archived(&st, &id).await;
            crate::starts::session_archived(&st, &id).await;
            crate::watchers::session_ended(&st, &id).await;
        }
    }
    if !found {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such session".into()));
    }
    st.registry.bump();
    // An archived session's turn isn't worth a look any more.
    if req.archived.is_some() {
        st.attention.changed();
    }
    Ok(StatusCode::NO_CONTENT)
}

/// An explicit, retryable close for memory-only sessions. Never affects a retained session.
async fn erase_session(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    if crate::agent_ops::actor().is_some() {
        return Err(crate::forbidden("Only the user can erase an incognito session").into());
    }
    let Some(session) = st.store.session(&id).await?.filter(|s| caller.sees(&s.realm)) else {
        return Ok(StatusCode::NO_CONTENT);
    };
    if !session.incognito || session.parent_id.is_some() {
        return Err(crate::bad_request("Only a top-level incognito session can be erased").into());
    }
    crate::sessions::erase_incognito(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct After {
    #[serde(default)]
    after: u64,
    /// Instead, the events before this one: about `limit` of them, from the
    /// start of a turn (or back to `at`, if that's earlier).
    #[serde(default)]
    before: Option<u64>,
    #[serde(default)]
    limit: Option<u64>,
    #[serde(default)]
    at: Option<u64>,
}

/// How far back a window looks for the start of a turn, in windows.
const TURN_LOOKBACK: u64 = 4;

async fn session_events(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Query(q): Query<After>,
) -> ApiResult<Json<Vec<api::Event>>> {
    let Some(before) = q.before else {
        let events = st.store.events_after(&id, q.after, EVENT_PAGE).await?;
        return Ok(Json(events.iter().filter_map(crate::convert::event).collect()));
    };
    let limit = q.limit.unwrap_or(EVENT_PAGE as u64).clamp(1, EVENT_PAGE as u64);
    let want = before.saturating_sub(limit).min(q.at.unwrap_or(u64::MAX));
    let from = st.store.turn_start(&id, want, limit * TURN_LOOKBACK).await?;
    let mut out = Vec::new();
    let mut last = from.saturating_sub(1);
    while last + 1 < before {
        let page = st.store.events_after(&id, last, (before - 1 - last).min(EVENT_PAGE as u64) as i64).await?;
        let Some(end) = page.last() else { break };
        last = end.seq;
        out.extend(page.iter().filter_map(crate::convert::event));
    }
    Ok(Json(out))
}

#[derive(serde::Deserialize)]
struct ChildrenQuery {
    /// `1` (or `true`): the whole tree below the session, not just its
    /// children.
    #[serde(default)]
    tree: String,
}

async fn session_children(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Query(q): Query<ChildrenQuery>,
) -> ApiResult<Json<Vec<api::Session>>> {
    let tree = matches!(q.tree.as_str(), "1" | "true");
    let rows = if tree { st.store.descendant_sessions(&id).await? } else { st.store.child_sessions(&id).await? };
    let mut sessions: Vec<_> = rows.iter().map(|r| crate::convert::session(r, st.assistant.head_id())).collect();
    project_session_health(&st, &mut sessions).await?;
    Ok(Json(sessions))
}

/// MCP servers and skills are stored as validated JSON arrays and included in
/// each new session's configuration.
async fn get_setting(st: &HeadState, key: &str) -> ApiResult<Json<serde_json::Value>> {
    let raw = st.store.setting(key).await?.unwrap_or_else(|| "[]".into());
    Ok(Json(serde_json::from_str(&raw).unwrap_or_else(|_| serde_json::json!([]))))
}

async fn get_mcp_servers(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    get_setting(&st, crate::sessions::MCP_SERVERS).await
}

async fn put_mcp_servers(State(st): State<Arc<HeadState>>, Json(servers): Json<Vec<c6_mcp::ServerConfig>>) -> ApiResult<StatusCode> {
    let mut names = std::collections::HashSet::new();
    for s in &servers {
        if s.name.trim().is_empty() || !names.insert(s.name.clone()) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, "each MCP server needs a unique, non-empty name".into()));
        }
    }
    st.store.set_setting(crate::sessions::MCP_SERVERS, &serde_json::to_string(&servers).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_skills(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    get_setting(&st, crate::sessions::SKILLS).await
}

/// Names in a list must be valid, and two items of the same name must apply
/// to different labels (the more specific one wins where both match).
fn check_names<'a>(what: &str, items: impl Iterator<Item = (&'a str, &'a [String])>, valid: impl Fn(&str) -> bool) -> ApiResult<()> {
    let mut seen = std::collections::HashSet::new();
    for (n, applies_to) in items {
        if !valid(n) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{what} name {n:?} is not valid")));
        }
        let mut key: Vec<String> = applies_to.iter().map(|s| s.trim().trim_end_matches('/').to_owned()).filter(|s| !s.is_empty()).collect();
        key.sort();
        key.dedup();
        if !seen.insert((n, key)) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("two {what}s named {n:?} apply to the same labels")));
        }
    }
    Ok(())
}

fn plain_name(n: &str) -> bool {
    !n.trim().is_empty() && n.len() <= 80 && n.chars().all(|c| c.is_alphanumeric() || "_-:.".contains(c))
}

async fn put_skills(State(st): State<Arc<HeadState>>, Json(skills): Json<Vec<api::SkillDef>>) -> ApiResult<StatusCode> {
    write_skills(&st, skills).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The editor and human-accepted proposals share validation and persistence.
pub(crate) async fn write_skills(st: &HeadState, skills: Vec<api::SkillDef>) -> anyhow::Result<()> {
    check_names("skill", skills.iter().map(|s| (s.name.as_str(), s.applies_to.as_slice())), plain_name)
        .map_err(|e| crate::bad_request(e.1))?;
    if let Some(s) = skills.iter().find(|s| s.body.trim().is_empty()) {
        return Err(crate::bad_request(format!("skill {:?} needs instructions", s.name)));
    }
    st.store.set_setting(crate::sessions::SKILLS, &serde_json::to_string(&skills)?).await
}

async fn get_commands_setting(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    get_setting(&st, crate::sessions::COMMANDS).await
}

async fn put_commands(State(st): State<Arc<HeadState>>, Json(commands): Json<Vec<api::CommandDef>>) -> ApiResult<StatusCode> {
    check_names("command", commands.iter().map(|c| (c.name.as_str(), c.applies_to.as_slice())), api::valid_command_name)?;
    if let Some(c) = commands.iter().find(|c| c.body.trim().is_empty()) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, format!("/{} needs a prompt", c.name)));
    }
    st.store.set_setting(crate::sessions::COMMANDS, &serde_json::to_string(&commands).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_agents(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    get_setting(&st, crate::sessions::AGENTS).await
}

async fn put_agents(State(st): State<Arc<HeadState>>, Json(agents): Json<Vec<api::AgentDef>>) -> ApiResult<StatusCode> {
    check_names("agent", agents.iter().map(|a| (a.name.as_str(), a.applies_to.as_slice())), |n| plain_name(n) && n != "general-purpose")?;
    if let Some(a) = agents.iter().find(|a| a.prompt.trim().is_empty()) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, format!("agent {:?} needs instructions", a.name)));
    }
    st.store.set_setting(crate::sessions::AGENTS, &serde_json::to_string(&agents).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The slash commands the composer offers: built-ins and the enabled custom
/// ones (a custom command replaces a built-in of the same name).
#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ForSession {
    #[serde(default)]
    session: Option<String>,
}

/// `?session=`: only the commands that apply to that session (by its labels),
/// the most specific variant of each name.
async fn list_commands(State(st): State<Arc<HeadState>>, Query(q): Query<ForSession>) -> ApiResult<Json<Vec<api::CommandInfo>>> {
    // A session's realm's commands; otherwise home's.
    let realm = match &q.session {
        Some(id) => crate::realms::of_session(&st, id).await?.unwrap_or_else(|| crate::realms::HOME.to_owned()),
        None => crate::realms::HOME.to_owned(),
    };
    let all = crate::sessions::custom_commands(&st, &realm).await?;
    let custom: Vec<api::CommandDef> = match &q.session {
        Some(id) => {
            let row = st.store.session(id).await?.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such session".into()))?;
            let labels = row.all_labels();
            let mut names: Vec<&str> = all.iter().map(|c| c.name.as_str()).collect();
            names.dedup();
            let mut out = Vec::new();
            for n in names {
                if !out.iter().any(|c: &api::CommandDef| c.name == n)
                    && let Some(c) = c6_api::labels::best(all.iter().filter(|c| c.name == n), |c| &c.applies_to, &labels)
                {
                    out.push(c.clone());
                }
            }
            out
        }
        None => {
            let mut out: Vec<api::CommandDef> = Vec::new();
            for c in &all {
                if !out.iter().any(|x| x.name == c.name) {
                    out.push(c.clone());
                }
            }
            out
        }
    };
    let mut out: Vec<api::CommandInfo> = api::BUILTIN_COMMANDS
        .iter()
        .filter(|(n, _, _)| !custom.iter().any(|c| c.name == *n))
        .map(|(n, d, h)| api::CommandInfo {
            name: (*n).into(),
            description: (*d).into(),
            argument_hint: (*h).into(),
            source: "built-in".into(),
        })
        .collect();
    out.extend(custom.into_iter().map(|c| {
        let description = if c.description.trim().is_empty() {
            c.body.lines().find(|l| !l.trim().is_empty()).unwrap_or("").trim_start_matches('#').trim().chars().take(100).collect()
        } else {
            c.description
        };
        api::CommandInfo { name: c.name, description, argument_hint: c.argument_hint, source: "custom".into() }
    }));
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Json(out))
}

async fn get_brief(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::BriefSetting>> {
    let raw = st.store.setting(crate::memex::BRIEF).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

async fn put_brief(State(st): State<Arc<HeadState>>, Json(mut s): Json<api::BriefSetting>) -> ApiResult<StatusCode> {
    let hhmm = |t: &str| chrono::NaiveTime::parse_from_str(t.trim(), "%H:%M").map(|t| t.format("%H:%M").to_string());
    let mut times = Vec::new();
    for t in s.times.iter().filter(|t| !t.trim().is_empty()) {
        times.push(hhmm(t).map_err(|_| ApiErr(StatusCode::BAD_REQUEST, format!("{t:?}: times are HH:MM")))?);
    }
    times.sort();
    times.dedup();
    s.times = times;
    if !s.close.trim().is_empty() {
        s.close = hhmm(&s.close).map_err(|_| ApiErr(StatusCode::BAD_REQUEST, "the close of day is HH:MM".into()))?;
    }
    st.store.set_setting(crate::memex::BRIEF, &serde_json::to_string(&s).unwrap_or_default()).await?;
    crate::memex::reload(&st).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_web_search(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::WebSearchSetting>> {
    let raw = st.store.setting(crate::sessions::WEB_SEARCH).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

async fn put_web_search(State(st): State<Arc<HeadState>>, Json(mut s): Json<api::WebSearchSetting>) -> ApiResult<StatusCode> {
    s.provider = s.provider.trim().to_owned();
    s.url = s.url.trim().to_owned();
    s.secret = s.secret.trim().to_owned();
    let bad = |m: &str| Err(ApiErr(StatusCode::BAD_REQUEST, m.into()));
    match s.provider.as_str() {
        "" => {}
        "brave" | "tavily" if s.secret.is_empty() => return bad("choose the secret that holds the API key"),
        "brave" | "tavily" => {
            if !st.store.secrets(None).await?.iter().any(|x| x.name == s.secret) {
                return bad("no secret by that name (add it under Secrets first)");
            }
        }
        "searxng" if !(s.url.starts_with("http://") || s.url.starts_with("https://")) => {
            return bad("SearXNG needs the instance's http(s) URL");
        }
        "searxng" => {}
        _ => return bad("the provider is brave, tavily or searxng"),
    }
    st.store.set_setting(crate::sessions::WEB_SEARCH, &serde_json::to_string(&s).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_claude_code_tools(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::ClaudeCodeTools>> {
    let available =
        c6_worker::session::claude_code_tool_names().into_iter().map(|(name, description)| api::ToolChoice { name, description }).collect();
    let mut t = crate::sessions::claude_code_tools(&st, None).await?;
    t.core.get_or_insert_with(|| c6_worker::session::CLAUDE_CODE_CORE_TOOLS.iter().map(|n| (*n).to_owned()).collect());
    t.settings.get_or_insert_with(|| serde_json::from_str(api::CLAUDE_CODE_SETTINGS_DEFAULT).unwrap_or_default());
    t.available = available;
    Ok(Json(t))
}

async fn put_claude_code_tools(State(st): State<Arc<HeadState>>, Json(t): Json<api::ClaudeCodeTools>) -> ApiResult<StatusCode> {
    let known: Vec<String> = c6_worker::session::claude_code_tool_names().into_iter().map(|(n, _)| n).collect();
    let named = if t.automatic { Vec::new() } else { t.tools.clone() };
    let core = t.core.clone().unwrap_or_default();
    let unknown: Vec<&String> =
        named.iter().chain(core.iter()).filter(|n| !known.iter().any(|k| c6_tools::tool_allowed(&[(*n).clone()], k))).collect();
    if !unknown.is_empty() {
        return Err(ApiErr(
            StatusCode::BAD_REQUEST,
            format!(
                "not carbon6 tools Claude Code sessions can get: {}. They are: {}",
                unknown.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", "),
                known.join(", ")
            ),
        ));
    }
    if let Some(e) = t.settings.as_ref().and_then(api::claude_code_settings_error) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, e));
    }
    let v = api::ClaudeCodeTools {
        automatic: t.automatic,
        tools: named,
        core: t.core,
        native_all: t.native_all,
        settings: t.settings,
        available: Vec::new(),
    };
    st.store.set_setting(crate::sessions::CLAUDE_CODE_TOOLS, &serde_json::to_string(&v).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_subagent_limits(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::SubagentLimits>> {
    Ok(Json(crate::sessions::subagent_limits(&st, None).await?))
}

async fn get_capability_dedupe_seconds(State(st): State<Arc<HeadState>>) -> ApiResult<Json<u32>> {
    use crate::project_contract::{CAPABILITY_DEDUPE_SECONDS, DEFAULT_CAPABILITY_DEDUPE_SECONDS};
    let raw = st.store.setting(CAPABILITY_DEDUPE_SECONDS).await?;
    Ok(Json(raw.and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_CAPABILITY_DEDUPE_SECONDS)))
}

async fn put_capability_dedupe_seconds(State(st): State<Arc<HeadState>>, Json(seconds): Json<u32>) -> ApiResult<StatusCode> {
    st.store.set_setting(crate::project_contract::CAPABILITY_DEDUPE_SECONDS, &seconds.to_string()).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_incognito_idle_erase_minutes(State(st): State<Arc<HeadState>>) -> ApiResult<Json<u32>> {
    Ok(Json(crate::incognito::idle_minutes(st.store.setting(crate::incognito::IDLE_ERASE_SETTING).await?)))
}

async fn put_incognito_idle_erase_minutes(State(st): State<Arc<HeadState>>, Json(minutes): Json<u32>) -> ApiResult<StatusCode> {
    if minutes == 0 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "The timeout must be at least one minute".into()));
    }
    st.store.set_setting(crate::incognito::IDLE_ERASE_SETTING, &minutes.to_string()).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn put_subagent_limits(State(st): State<Arc<HeadState>>, Json(l): Json<api::SubagentLimits>) -> ApiResult<StatusCode> {
    if !(1..=8).contains(&l.max_depth) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the depth is 1 to 8".into()));
    }
    if l.max_running > 64 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the number running at once is 0 (no count cap) to 64".into()));
    }
    if l.notice_quiet_seconds == 0 || l.notice_max_wait_seconds < l.notice_quiet_seconds {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the notice quiet period must be positive and no longer than the maximum wait".into()));
    }
    if l.notice_no_progress_limit == 0 || l.notice_failure_relaunch_limit == 0 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the loop warning evidence thresholds must be positive".into()));
    }
    if !(1..=10).contains(&l.notice_loop_backoff_rounds) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the notice loop guard uses 1 to 10 backoff rounds".into()));
    }
    if !(1..=3600).contains(&l.notice_loop_backoff_max_seconds) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the notice loop backoff maximum is 1 to 3600 seconds".into()));
    }
    if !(1..=1440).contains(&l.claude_code_idle_minutes) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "an idle Claude Code process stays up 1 to 1440 minutes".into()));
    }
    if !(1..=3600).contains(&l.session_recovery_seconds) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "automatic journal recovery lasts 1 to 3600 seconds".into()));
    }
    if !(1..=3600).contains(&l.disk_recovery_initial_seconds)
        || !(l.disk_recovery_initial_seconds..=86400).contains(&l.disk_recovery_max_seconds)
    {
        return Err(ApiErr(
            StatusCode::BAD_REQUEST,
            "disk recovery delays must start at 1 to 3600 seconds and have a maximum between the initial delay and 86400 seconds".into(),
        ));
    }
    if l.disk_warning_percent > 100 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the disk warning percentage is 0 (off) to 100".into()));
    }
    for (seconds, label, max) in [
        (l.liveness_sweep_seconds, "the liveness sweep interval", 3600),
        (l.liveness_worker_grace_seconds, "the worker reconnection grace period", 3600),
        (l.liveness_model_silence_seconds, "the model silence limit", 86400),
        (l.liveness_tree_silence_seconds, "the session tree silence limit", 86400),
        (l.liveness_process_sample_seconds, "the background process observation interval", 3600),
        (l.liveness_process_stall_seconds, "the minimum background wait budget", 86400),
        (l.liveness_escalate_seconds, "the background incident escalation interval", 86400),
        (l.idle_check_timeout_seconds, "the Keep going idle check timeout", 3600),
    ] {
        if !(1..=max).contains(&seconds) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{label} is 1 to {max} seconds")));
        }
    }
    if !(1..=1000).contains(&l.idle_check_max_turns) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the Keep going turn limit is 1 to 1000 turns".into()));
    }
    if !(1..=1000).contains(&l.max_message_hops) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "a chain of session messages is 1 to 1000 long".into()));
    }
    if l.messages_per_hour > 1000 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "the hourly session message cap is 0 (off) to 1000".into()));
    }
    st.store.set_setting(crate::sessions::SUBAGENT_LIMITS, &l.to_stored_json().map_err(anyhow::Error::from)?).await?;
    crate::sessions::refresh_notice_limits(&st, None).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_templates(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Template>>> {
    Ok(Json(crate::templates::templates(&st).await?))
}

async fn put_templates(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    Json(templates): Json<Vec<api::Template>>,
) -> ApiResult<StatusCode> {
    check_session_source(&st, &caller, &headers, "save a template from this session").await?;
    crate::templates::check(&templates)?;
    st.store.set_setting(crate::templates::TEMPLATES, &serde_json::to_string(&templates).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_memories(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::Memory>>> {
    Ok(Json(crate::memory::list(&st, &caller).await?))
}

async fn create_memory(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(mut m): Json<api::Memory>,
) -> ApiResult<Json<api::Memory>> {
    m.id = String::new();
    Ok(Json(crate::memory::put_from_settings(&st, m, &caller, false).await?))
}

async fn update_memory(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(mut m): Json<api::Memory>,
) -> ApiResult<Json<api::Memory>> {
    m.id = id;
    Ok(Json(crate::memory::put_from_settings(&st, m, &caller, true).await?))
}

async fn delete_memory(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    crate::memory::delete_from_settings(&st, &id, &caller).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn propose_root_memory(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(p): Json<api::MemoryRootProposal>,
) -> ApiResult<Json<api::Decision>> {
    Ok(Json(crate::memory::propose_root(&st, &caller, &p.id).await?))
}

/// Triggers the caller may see; `?realm=`: one realm's.
async fn list_automations(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::Automation>>> {
    let caller = match r.realm.as_deref().filter(|x| !x.is_empty()) {
        Some(x) => Caller::in_realm(&caller.realm_for_new(Some(x))?),
        None => caller,
    };
    Ok(Json(crate::triggers::list(&st, &caller).await?))
}

/// A new trigger in `?realm=` (default: the caller's, else home).
async fn create_automation(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(e): Json<api::AutomationEdit>,
) -> ApiResult<Json<api::Automation>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::triggers::create(&st, e, &realm).await?))
}

async fn update_automation(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(e): Json<api::AutomationEdit>,
) -> ApiResult<Json<api::Automation>> {
    crate::triggers::check_edit(&st, &id, Some(&e)).await?;
    Ok(Json(crate::triggers::update(&st, &id, e).await?))
}

async fn delete_automation(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    crate::triggers::check_edit(&st, &id, None).await?;
    crate::triggers::delete(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn run_automation(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::TemplateRun>> {
    Ok(Json(crate::triggers::run_now(&st, &id).await?))
}

async fn rotate_automation(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::Automation>> {
    Ok(Json(crate::triggers::rotate(&st, &id).await?))
}

/// A webhook call from outside (no sign-in: the token in the URL is the
/// credential). 404 for a wrong token, so URLs cannot be probed.
async fn call_webhook(
    State(st): State<Arc<HeadState>>,
    Path((id, token)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> ApiResult<(StatusCode, Json<api::TemplateRun>)> {
    if body.len() > crate::triggers::MAX_WEBHOOK_BODY {
        return Err(ApiErr(StatusCode::PAYLOAD_TOO_LARGE, "the body is too large".into()));
    }
    match crate::triggers::webhook(&st, &id, &token, &body).await? {
        Some(run) => Ok((StatusCode::ACCEPTED, Json(run))),
        None => Err(ApiErr(StatusCode::NOT_FOUND, "not found".into())),
    }
}

async fn run_template(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    body: Option<Json<api::RunTemplate>>,
) -> ApiResult<Json<api::TemplateRun>> {
    let body = body.map(|Json(b)| b).unwrap_or_default();
    let realm = match body.realm.as_deref().map(str::trim).filter(|r| !r.is_empty()) {
        Some(r) => caller.realm_for_new(Some(r))?,
        // You: the realm that has it (an app's template is in the app's).
        None if caller.realm.is_none() => crate::templates::realm_of(&st, &name).await?,
        None => caller.realm_for_new(None)?,
    };
    // The console's assistant's: its sessions say so.
    let labels = if caller.console { vec![crate::assistant::STARTED_FROM_CONSOLE.to_owned()] } else { Vec::new() };
    Ok(Json(crate::templates::run(&st, &name, &body.input, &labels, &realm).await?))
}

async fn all_templates(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::RealmTemplate>>> {
    Ok(Json(crate::templates::all(&st, &caller).await?))
}

/// Secrets: a realm's own and root's it has none of (`?realm=`), or every
/// realm's.
async fn list_secrets(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::SecretInfo>>> {
    // A realm's caller sees its own realm's; you, every realm's.
    Ok(Json(match (r.realm.as_deref().filter(|x| !x.trim().is_empty()), &caller.realm) {
        (Some(_), _) | (None, Some(_)) => st.store.secrets_for(&realm_for(&st, &caller, &r).await?).await?,
        (None, None) => st.store.secrets(None).await?,
    }))
}

/// A secret of a realm (`?realm=`, default home).
async fn put_secret(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Path(name): Path<String>,
    Json(req): Json<api::PutSecret>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    if !api::valid_secret_name(&name) {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "a secret's name is an environment variable name: A-Z, 0-9 and _".into()));
    }
    let applies_to = crate::sessions::check_selector(&req.applies_to)?;
    let value = match req.value.as_deref().filter(|v| !v.is_empty()) {
        Some(v) => Some(st.secrets.encrypt(v)?),
        None => None,
    };
    if !st.store.put_secret(&realm, &name, value, req.description.trim(), &applies_to).await? {
        return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{name} is new: give it a value")));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_secret(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    if !st.store.delete_secret(&realm, &name).await? {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such secret".into()));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn get_hooks(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    get_setting(&st, crate::sessions::HOOKS).await
}

async fn put_hooks(State(st): State<Arc<HeadState>>, Json(hooks): Json<Vec<api::Hook>>) -> ApiResult<StatusCode> {
    write_hooks(&st, hooks).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn write_hooks(st: &HeadState, hooks: Vec<api::Hook>) -> anyhow::Result<()> {
    for (i, h) in hooks.iter().enumerate() {
        let which = if h.name.trim().is_empty() { format!("hook {}", i + 1) } else { format!("hook {:?}", h.name) };
        if !api::HOOK_EVENTS.contains(&h.event.as_str()) {
            return Err(crate::bad_request(format!("{which}: unknown event {:?}", h.event)));
        }
        if h.command.trim().is_empty() {
            return Err(crate::bad_request(format!("{which} needs a command")));
        }
        if h.timeout_s.is_some_and(|t| t == 0 || t > 3600) {
            return Err(crate::bad_request(format!("{which}: the timeout must be 1 to 3600 seconds")));
        }
    }
    st.store.set_setting(crate::sessions::HOOKS, &serde_json::to_string(&hooks)?).await
}

async fn send_message(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<crate::realms::Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::SendMessage>,
) -> ApiResult<Json<api::QueuedInput>> {
    // You answered: you'd seen how it stood (docs/work.md §3), not the
    // turn this starts.
    let at = now_ms();
    let queued = crate::sessions::send_requested_input(&st, &id, &req, caller.api_origin(), caller.human_origin(st.auth.required)).await?;
    // The message is queued: failing to note this mustn't make the send
    // look failed (and get it sent twice).
    if let Err(e) = crate::work::seen_session(&st, &id, at).await {
        tracing::warn!(session = %id, "noting it seen: {e:#}");
    }
    Ok(Json(queued))
}

/// You've seen how a session stands: its last turn end stops asking for you.
async fn seen_session(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    let row = st.store.session(&id).await?.ok_or_else(|| crate::not_found("no such session"))?;
    if !row.incognito {
        crate::work::seen_session(&st, &id, now_ms()).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// You viewed a session: it goes first in its realm's recently viewed.
async fn viewed_session(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    if st.store.session(&id).await?.is_some_and(|s| s.incognito) {
        return Ok(StatusCode::NO_CONTENT);
    }
    crate::recent::view(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The sessions you viewed lately in the caller's realm, newest first.
async fn recent_sessions(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::RecentView>>> {
    let realm = realm_for(&st, &caller, &q).await?;
    Ok(Json(crate::recent::list(&st, &realm).await?))
}

/// An attachment of a user message, as sent.
async fn attachment(State(st): State<Arc<HeadState>>, Path((id, seq, index)): Path<(String, u64, usize)>) -> ApiResult<Response> {
    let ev = st.store.events_after(&id, seq.saturating_sub(1), 1).await?;
    let a = match ev.first().filter(|e| e.seq == seq).and_then(|e| e.kind.as_ref()) {
        Some(c6_proto::session_event::Kind::User(u)) => u.attachments.get(index).cloned(),
        Some(c6_proto::session_event::Kind::ToolResult(r)) => r.images.get(index).cloned(),
        _ => None,
    };
    let Some(a) = a else { return Err(ApiErr(StatusCode::NOT_FOUND, "no such attachment".into())) };
    Ok(attachment_response(a))
}

fn attachment_response(a: c6_proto::Attachment) -> Response {
    let declared = a.mime.parse::<mime_guess::Mime>().ok().zip(header::HeaderValue::from_str(&a.mime).ok());
    let (mime, kind) = match declared {
        Some((parsed, value)) => {
            let kind = match parsed.essence_str() {
                "image/png" | "image/jpeg" | "image/gif" | "image/webp" => "inline",
                _ => "attachment",
            };
            (value, kind)
        }
        None => (header::HeaderValue::from_static("application/octet-stream"), "attachment"),
    };
    (
        [
            (header::CONTENT_TYPE, mime),
            (header::CONTENT_DISPOSITION, attachment_disposition(kind, &a.name)),
            (header::CACHE_CONTROL, header::HeaderValue::from_static("private, max-age=31536000, immutable")),
            (header::X_CONTENT_TYPE_OPTIONS, header::HeaderValue::from_static("nosniff")),
            (
                header::CONTENT_SECURITY_POLICY,
                header::HeaderValue::from_static("sandbox; default-src 'none'; img-src data:; style-src 'unsafe-inline'"),
            ),
        ],
        a.data,
    )
        .into_response()
}

fn attachment_disposition(kind: &str, name: &str) -> header::HeaderValue {
    use std::fmt::Write;

    // A download name is a basename on both Unix and Windows. Keep a safe
    // ASCII fallback and send the actual Unicode name using filename*.
    let name = name.rsplit(['/', '\\']).next().unwrap_or_default();
    let name = if matches!(name.trim(), "" | "." | "..") { "attachment" } else { name };
    let name: String = name.chars().map(|c| if c.is_control() { '_' } else { c }).collect();
    let ascii: String =
        name.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, ' ' | '-' | '_' | '.') { c } else { '_' }).collect();
    let mut disposition = format!("{kind}; filename=\"{ascii}\"; filename*=UTF-8''");
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            disposition.push(char::from(byte));
        } else {
            write!(disposition, "%{byte:02X}").expect("writing to String cannot fail");
        }
    }
    header::HeaderValue::from_str(&disposition).expect("disposition values are safe ASCII")
}

async fn set_session_labels(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(req): Json<api::SetLabels>,
) -> ApiResult<Json<api::Session>> {
    Ok(Json(crate::sessions::set_labels(&st, &id, &req.labels).await?))
}

async fn set_session_colour(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(req): Json<api::SetColour>,
) -> ApiResult<Json<api::Session>> {
    Ok(Json(crate::sessions::set_colour(&st, &id, &req.colour).await?))
}

async fn set_subagent_model(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(req): Json<api::SetSubagentModel>,
) -> ApiResult<Json<api::Session>> {
    Ok(Json(crate::sessions::set_subagent_model(&st, &id, &req).await?))
}

async fn subagent_connections(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<api::SubagentConnectionsQuery>,
) -> ApiResult<Json<Vec<api::SubagentConnection>>> {
    let realm = caller.realm_for_new(query.realm.as_deref())?;
    Ok(Json(crate::sessions::worker_subagent_connections(&st, WorkerId(query.worker_id), &realm, query.ssh).await?))
}

async fn session_config(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::EffectiveConfig>> {
    Ok(Json(crate::sessions::effective_config(&st, &id).await?))
}

#[derive(serde::Deserialize)]
struct Download {
    #[serde(default)]
    download: Option<String>,
}

/// A published output's content. Pages the agent wrote (HTML, SVG) are
/// served sandboxed: an origin of their own, so they cannot act as you.
async fn output(State(st): State<Arc<HeadState>>, Path((id, seq)): Path<(String, u64)>, Query(q): Query<Download>) -> ApiResult<Response> {
    let ev = st.store.events_after(&id, seq.saturating_sub(1), 1).await?;
    let Some(c6_proto::session_event::Kind::Output(o)) = ev.into_iter().find(|e| e.seq == seq).and_then(|e| e.kind) else {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such output".into()));
    };
    let file = o.name.rsplit('/').next().unwrap_or("output").replace('"', "");
    let mut headers = vec![
        (header::CONTENT_TYPE, if o.mime.starts_with("text/") { format!("{}; charset=utf-8", o.mime) } else { o.mime.clone() }),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
        (header::CACHE_CONTROL, "private, max-age=31536000, immutable".to_owned()),
    ];
    // Anything that could run script (HTML, SVG, unknown types) gets an
    // origin of its own. PDFs, images and text cannot, and Chrome does not
    // show PDFs in a sandbox.
    let inert = o.mime == "application/pdf" || (o.mime.starts_with("image/") && o.mime != "image/svg+xml") || o.mime == "text/plain";
    if !inert {
        headers.push((
            header::CONTENT_SECURITY_POLICY,
            "sandbox allow-scripts allow-popups allow-forms allow-modals allow-downloads".to_owned(),
        ));
    }
    if q.download.is_some() {
        headers.push((header::CONTENT_DISPOSITION, format!("attachment; filename=\"{file}\"")));
    }
    let mut resp = o.data.into_response();
    for (k, v) in headers {
        resp.headers_mut().insert(k, v.parse().map_err(anyhow::Error::from)?);
    }
    Ok(resp)
}

/// The session as a Markdown file.
async fn export_session(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Response> {
    let session = st.store.session(&id).await?.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such session".into()))?;
    require_retained(&session, "export its transcript")?;
    let mut events = Vec::new();
    loop {
        let page = st.store.events_after(&id, events.last().map_or(0, |e: &c6_proto::SessionEvent| e.seq), EVENT_PAGE).await?;
        let done = (page.len() as i64) < EVENT_PAGE;
        events.extend(page);
        if done {
            break;
        }
    }
    let name: String = session
        .title
        .chars()
        .map(|c| if c.is_alphanumeric() || c == '-' { c } else { '-' })
        .collect::<String>()
        .trim_matches('-')
        .chars()
        .take(60)
        .collect();
    let name = if name.is_empty() { "session".to_owned() } else { name };
    Ok((
        [
            (header::CONTENT_TYPE, "text/markdown; charset=utf-8".to_owned()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}.md\"")),
        ],
        crate::export::markdown(&session, &events),
    )
        .into_response())
}

async fn rewind_session(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(req): Json<api::RewindRequest>,
) -> ApiResult<StatusCode> {
    crate::sessions::rewind(&st, &id, &req).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn session_placement(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<crate::sessions::Placement>>> {
    let session = visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::sessions::placements(&st, &session.id).await?))
}

async fn change_session_placement(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(request): Json<crate::sessions::PlacementRequest>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let session = visible_session(&st, &caller, &id).await?;
    require_retained(&session, "move it")?;
    let command_id = crate::sessions::change_place(&st, &session, &request).await?;
    Ok((StatusCode::ACCEPTED, Json(serde_json::json!({ "command_id": command_id }))))
}

async fn session_placement_candidates(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Params,
) -> ApiResult<Json<serde_json::Value>> {
    let session = visible_session(&st, &caller, &id).await?;
    require_retained(&session, "find a move destination")?;
    let target = q.get("worker").ok_or_else(|| crate::bad_request("Worker: choose a destination worker"))?;
    Ok(Json(crate::sessions::placement_candidates(&st, &session, target).await?))
}

async fn session_move_status(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, move_id)): Path<(String, String)>,
) -> ApiResult<Json<crate::session_moves::MoveStatus>> {
    let session = visible_session(&st, &caller, &id).await?;
    let status = crate::session_moves::status(&st, &move_id)
        .await?
        .filter(|s| s.session_id == session.id)
        .ok_or_else(|| crate::not_found("no such session move"))?;
    Ok(Json(status))
}

#[derive(serde::Deserialize)]
struct TaskSnapshotQuery {
    #[serde(default)]
    processes: bool,
    #[serde(default)]
    files: bool,
    tail: Option<String>,
    #[serde(alias = "tail[path]", alias = "tail.path")]
    tail_path: Option<String>,
    #[serde(alias = "tail[lines]", alias = "tail.lines")]
    tail_lines: Option<usize>,
}

impl TaskSnapshotQuery {
    fn options(self) -> ApiResult<api::TaskInspectOptions> {
        let tail = match (self.tail, self.tail_path, self.tail_lines) {
            (Some(tail), None, None) => Some(
                serde_json::from_str::<api::TaskTailRequest>(&tail)
                    .map_err(|_| ApiErr(StatusCode::BAD_REQUEST, "tail must be an object with path and optional lines".into()))?,
            ),
            (None, Some(path), lines) => Some(api::TaskTailRequest { path, lines }),
            (None, None, None) => None,
            (None, None, Some(_)) => return Err(ApiErr(StatusCode::BAD_REQUEST, "tail_lines requires tail_path".into())),
            _ => return Err(ApiErr(StatusCode::BAD_REQUEST, "specify tail only once".into())),
        };
        if tail.as_ref().is_some_and(|tail| tail.path.is_empty()) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, "tail path must not be empty".into()));
        }
        Ok(api::TaskInspectOptions { processes: self.processes, files: self.files, tail })
    }
}

async fn task_snapshot(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, task)): Path<(String, String)>,
    query: Result<Query<TaskSnapshotQuery>, axum::extract::rejection::QueryRejection>,
) -> ApiResult<Json<api::TaskSnapshot>> {
    let session = visible_session(&st, &caller, &id).await?;
    let Query(query) = query.map_err(|err| ApiErr(StatusCode::BAD_REQUEST, err.body_text()))?;
    let options = query.options()?;
    Ok(Json(crate::sessions::task_snapshot_with_options(&st, &session, &task, &options).await?))
}

async fn deliver_notices(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    if crate::sessions::release_notices(&st, &id).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "worker is not connected".into()))
    }
}

async fn session_recovery_action(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::SessionRecoveryRequest>,
) -> ApiResult<StatusCode> {
    let session = visible_session(&st, &caller, &id).await?;
    if !matches!(req.action.as_str(), "retry" | "restart") || uuid::Uuid::parse_str(&req.incident).is_err() {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "invalid recovery incident or action".into()));
    }
    crate::sessions::recovery_action(&st, &session, req).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn stop_task(State(st): State<Arc<HeadState>>, Path((id, task)): Path<(String, String)>) -> ApiResult<StatusCode> {
    if crate::sessions::stop_task(&st, &id, &task).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "worker is not connected".into()))
    }
}

async fn decide_approval(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, call_id)): Path<(String, String)>,
    Json(d): Json<api::ApprovalDecision>,
) -> ApiResult<StatusCode> {
    private_answer_access(&st, &caller, &id)?;
    if crate::sessions::decide(&st, &id, &call_id, d.allow).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "worker is not connected".into()))
    }
}

async fn get_memex_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::MemexSettings>> {
    Ok(Json(crate::memex::settings(&st).await?))
}

async fn put_memex_settings(State(st): State<Arc<HeadState>>, Json(s): Json<api::MemexSettings>) -> ApiResult<StatusCode> {
    crate::memex::check_settings(&st, &s).await?;
    st.store.set_setting(crate::memex::SETTINGS, &serde_json::to_string(&s).map_err(anyhow::Error::from)?).await?;
    crate::memex::reload(&st).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_memex_scopes(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::MemexScope>>> {
    Ok(Json(crate::memex::scopes(&st).await?))
}

async fn put_memex_scopes(State(st): State<Arc<HeadState>>, Json(s): Json<Vec<api::MemexScope>>) -> ApiResult<StatusCode> {
    crate::memex::check_scopes(&s)?;
    st.store.set_setting(crate::memex::SCOPES, &serde_json::to_string(&s).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_claim_policies(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::ClaimPolicy>>> {
    Ok(Json(st.store.setting(crate::claims::POLICIES).await?.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()))
}

async fn put_claim_policies(State(st): State<Arc<HeadState>>, Json(p): Json<Vec<api::ClaimPolicy>>) -> ApiResult<StatusCode> {
    crate::claims::check_policies(&p)?;
    st.store.set_setting(crate::claims::POLICIES, &serde_json::to_string(&p).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_vocabulary(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::VocabularyEntry>>> {
    Ok(Json(st.store.setting(crate::claims::VOCABULARY).await?.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()))
}

async fn put_vocabulary(State(st): State<Arc<HeadState>>, Json(v): Json<Vec<api::VocabularyEntry>>) -> ApiResult<StatusCode> {
    crate::claims::check_vocabulary(&v)?;
    st.store.set_setting(crate::claims::VOCABULARY, &serde_json::to_string(&v).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Claims about a thing or an item (docs/apps.md §9): `about`
/// (`thing:<key>` or `item:<id>`), `label`, `owner`, `policy` (`all`: every
/// claim, each saying whether the realm's policies believe it), `same_as`.
#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ClaimsQuery {
    about: String,
    #[serde(default)]
    label: String,
    #[serde(default)]
    owner: String,
    #[serde(default)]
    policy: String,
    #[serde(default)]
    same_as: bool,
    #[serde(default)]
    realm: Option<String>,
}

/// Who asserts what you or a token add: you, or the token's realm.
fn claim_owner(caller: &Caller) -> (&'static str, String) {
    match &caller.realm {
        Some(r) => ("realm", format!("token:{r}")),
        None => ("you", "you".into()),
    }
}

async fn list_claims(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<ClaimsQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &api::InRealm { realm: q.realm.clone() }).await?;
    let (owner, by) = claim_owner(&caller);
    let params = serde_json::json!({"about": q.about, "label": q.label, "filter_owner": q.owner, "policy": q.policy, "same_as": q.same_as});
    Ok(Json(crate::claims::call(&st, &realm, "memex.claims.list", params, owner, &by).await?))
}

async fn add_claim(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(c): Json<api::ClaimIn>,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &r).await?;
    let (owner, by) = claim_owner(&caller);
    let params = serde_json::to_value(&c).map_err(anyhow::Error::from)?;
    Ok(Json(crate::claims::call(&st, &realm, "memex.claims.add", params, owner, &by).await?))
}

/// Retracts a claim of yours (only the owner retracts).
async fn retract_claim(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<i64>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &r).await?;
    let (owner, by) = claim_owner(&caller);
    Ok(Json(crate::claims::call(&st, &realm, "memex.claims.retract", serde_json::json!({"id": id}), owner, &by).await?))
}

/// A thing anyone may make (`{kind, name, key?}`).
async fn create_thing(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(t): Json<serde_json::Value>,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &r).await?;
    let (owner, by) = claim_owner(&caller);
    Ok(Json(crate::claims::call(&st, &realm, "memex.things.create", t, owner, &by).await?))
}

async fn memex_status(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::MemexStatus>> {
    Ok(Json(crate::memex::status(&st).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct MemexSearchQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    kinds: String,
    #[serde(default)]
    about: String,
    #[serde(default)]
    limit: Option<u32>,
}

/// Comma-separated list.
fn list_param(s: &str) -> Vec<String> {
    s.split(',').map(str::trim).filter(|x| !x.is_empty()).map(str::to_owned).collect()
}

async fn memex_search(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<MemexSearchQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let query = api::MemexQuery { query: q.q, kinds: list_param(&q.kinds), about: list_param(&q.about), limit: q.limit };
    let params = serde_json::to_value(query).map_err(anyhow::Error::from)?;
    // A realm's token: with what other realms granted it (docs/os.md §3.7).
    Ok(Json(match &caller.realm {
        Some(realm) => crate::fabric::search_granted(&st, realm, &format!("token:{realm}"), params).await?,
        None => crate::memex::call_in(&st, caller.memex_realm(), "memex.search", params).await?,
    }))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct IdQuery {
    #[serde(default)]
    id: String,
    #[serde(default)]
    q: String,
}

async fn memex_get(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<IdQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let params = serde_json::json!({"id": q.id});
    Ok(Json(match &caller.realm {
        Some(realm) => crate::fabric::get_granted(&st, realm, &format!("token:{realm}"), params).await?,
        None => crate::memex::call_in(&st, caller.memex_realm(), "memex.get", params).await?,
    }))
}

async fn memex_mentions(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<IdQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.mention", serde_json::json!({"q": q.q})).await?))
}

async fn memex_note(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(n): Json<api::MemexNoteIn>,
) -> ApiResult<Json<serde_json::Value>> {
    if n.text.trim().is_empty() {
        return Err(crate::bad_request("a note needs text").into());
    }
    let params = serde_json::json!({"text": n.text, "labels": n.about, "made_by": "you"});
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.note", params).await?))
}

async fn get_google_client(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    headers: HeaderMap,
) -> ApiResult<Json<api::GoogleClient>> {
    let realm = realm_for(&st, &caller, &r).await?;
    let mut c = crate::google::get_client(&st, &realm).await?;
    c.redirect_uri = crate::google::redirect_uri(&st, page_origin(&st, &headers).as_deref()).await;
    Ok(Json(c))
}

/// The page's origin, from Host (GET requests carry no Origin): HTTPS when
/// a proxy says so, or when the head serves its UI over HTTPS itself.
fn origin_of(st: &HeadState, headers: &HeaderMap) -> Option<String> {
    let host = headers.get(header::HOST)?.to_str().ok()?;
    let tls = st.ui_urls.get().and_then(|u| u.first()).is_some_and(|u| u.starts_with("https://"));
    let proto = headers.get("x-forwarded-proto").and_then(|p| p.to_str().ok()).unwrap_or(if tls { "https" } else { "http" });
    Some(format!("{proto}://{host}"))
}

/// A realm's Google OAuth client (its own); from the console or a root
/// token without `?realm=`, root's (every realm's that has none).
async fn put_google_client(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(c): Json<api::GoogleClientIn>,
) -> ApiResult<StatusCode> {
    if c.client_id.trim().is_empty() {
        return Err(crate::bad_request("the client ID is required").into());
    }
    let realm = match (&caller.realm, r.realm.as_deref().filter(|x| !x.trim().is_empty())) {
        (None, None) => crate::realms::ROOT.to_owned(),
        _ => realm_for(&st, &caller, &r).await?,
    };
    crate::google::set_client(&st, &realm, &c).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn google_connect(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    headers: HeaderMap,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(serde_json::json!({"authorize_url": crate::google::connect(&st, &realm, page_origin(&st, &headers).as_deref()).await?})))
}

/// Where a page is, for the address providers send you back to: the
/// head's public address (`ui_public_url`, a proxy's) when set, else what
/// the page says, else from Host.
pub(crate) fn page_origin(st: &HeadState, headers: &HeaderMap) -> Option<String> {
    st.public_ui
        .clone()
        .or_else(|| headers.get(header::ORIGIN).and_then(|o| o.to_str().ok()).map(str::to_owned))
        .or_else(|| origin_of(st, headers))
}

/// Slack (docs/slack.md): a realm's setup, client, app, workspaces.
async fn slack_setup(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    headers: HeaderMap,
) -> ApiResult<Json<api::SlackSetup>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::slack::setup(&st, &realm, page_origin(&st, &headers).as_deref()).await?))
}

async fn slack_client(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(c): Json<api::SlackClientIn>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    crate::slack::set_client(&st, &realm, &c).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn slack_install(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Option<api::Install>>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::slack::install(&st, &realm).await?))
}

async fn slack_connect(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    headers: HeaderMap,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(serde_json::json!({"authorize_url": crate::slack::connect(&st, &realm, page_origin(&st, &headers).as_deref()).await?})))
}

async fn slack_sync(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    crate::slack::sync_now(&st, &realm).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn slack_remove(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    crate::slack::remove(&st, &realm, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Importing sessions from Claude Code and Codex (docs/imports.md).
async fn get_session_imports(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::SessionImports>> {
    Ok(Json(crate::imports::settings(&st).await?))
}

async fn get_codex_limits(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::CodexLimitsSettings>> {
    Ok(Json(crate::quotas::codex_settings(&st).await?))
}

async fn put_codex_limits(State(st): State<Arc<HeadState>>, Json(s): Json<api::CodexLimitsSettings>) -> ApiResult<StatusCode> {
    for id in s.workers.iter().chain(s.commands.keys()) {
        let id = parse_worker_id(id)?;
        if st.store.worker(id).await?.is_none() {
            return Err(crate::bad_request("worker not found").into());
        }
    }
    for command in s.commands.values() {
        if !command.trim().is_empty() && !std::path::Path::new(command).is_absolute() {
            return Err(
                crate::bad_request("Codex command must be an absolute path to an executable, without arguments or ~ expansion").into()
            );
        }
    }
    st.store.set_setting(crate::quotas::CODEX_SETTINGS, &serde_json::to_string(&s).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn put_session_imports(State(st): State<Arc<HeadState>>, Json(s): Json<api::SessionImports>) -> ApiResult<StatusCode> {
    crate::imports::set_settings(&st, &s).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// What waits on you in each realm (docs/realms-ux.md §6): counts only,
/// for the realm switcher. A realm's token learns only about its own.
async fn get_elsewhere(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::RealmWaiting>>> {
    Ok(Json(crate::attention::places(&st, &caller).await?))
}

/// What needs you here, and how many wait in each other realm.
async fn get_attention(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<api::Attention>> {
    Ok(Json(crate::attention::get(&st, &caller).await?))
}

/// You've seen these worth-a-look items (none named: all of them).
async fn attention_seen(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    body: Option<Json<api::AttentionSeen>>,
) -> ApiResult<StatusCode> {
    let keys = body.map(|Json(b)| b.keys).unwrap_or_default();
    crate::attention::seen(&st, &caller, &keys).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The realm a session is in, for links from before realms had their own
/// pages (`/sessions/<id>`).
async fn locate_session(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    match crate::realms::of_session(&st, &id).await? {
        Some(realm) if caller.sees_others() || caller.sees(&realm) => Ok(Json(serde_json::json!({"realm": realm}))),
        _ => Err(ApiErr(StatusCode::NOT_FOUND, "no such session".into())),
    }
}

async fn get_version() -> Json<serde_json::Value> {
    Json(serde_json::json!({"version": c6_core::build()}))
}

/// Updating carbon6 from GitHub releases (docs/updates.md).
async fn get_activity(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<serde_json::Value>> {
    let mut activity = crate::activity::get(&st).await?;
    if let Some(realm) = caller.listing_realm()
        && let Some(runs) = activity["decision_backfill"].as_array_mut()
    {
        runs.retain(|run| run["realm"].as_str() == Some(realm));
    }
    Ok(Json(activity))
}

async fn get_liveness(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<serde_json::Value>> {
    let mut snapshot = crate::liveness::snapshot(&st).await?;
    if let Some(realm) = caller.realm {
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM sessions WHERE realm = ?")
            .bind(realm)
            .fetch_all(&st.store.pool)
            .await
            .map_err(anyhow::Error::from)?;
        let ids: std::collections::HashSet<&str> = ids.iter().map(String::as_str).collect();
        // Only return the explicitly filtered collections to scoped callers.
        // This also avoids leaking information if the snapshot adds new keys.
        let mut visible = |key: &str| {
            let Some(serde_json::Value::Array(mut rows)) = snapshot.get_mut(key).map(std::mem::take) else {
                return Vec::new();
            };
            rows.retain(|r| r["session_id"].as_str().is_some_and(|id| ids.contains(id)));
            rows
        };
        snapshot = serde_json::json!({"incidents": visible("incidents"), "sessions": visible("sessions"), "idle": visible("idle")});
    }
    Ok(Json(snapshot))
}

async fn get_activity_counts(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::activity::counts(&st).await?))
}

async fn get_activity_call(State(st): State<Arc<HeadState>>, Path(id): Path<u64>) -> ApiResult<Json<serde_json::Value>> {
    crate::activity::call(&st, id)
        .await?
        .map(Json)
        .ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such call (they're kept in memory, the last 200)".into()))
}

async fn get_updates(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::Updates>> {
    Ok(Json(crate::updates::status(&st).await?))
}

async fn check_updates(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::Updates>> {
    // A failed look is in the status (check_error), not an error here.
    let _ = crate::updates::check(&st).await;
    Ok(Json(crate::updates::status(&st).await?))
}

async fn apply_update(State(st): State<Arc<HeadState>>, Path(version): Path<String>) -> ApiResult<Json<api::Updates>> {
    crate::updates::apply(&st, &version).await?;
    Ok(Json(crate::updates::status(&st).await?))
}

async fn update_machine_now(State(st): State<Arc<HeadState>>, Path(machine): Path<String>) -> ApiResult<Json<api::Updates>> {
    crate::updates::now(&st, &machine).await?;
    Ok(Json(crate::updates::status(&st).await?))
}

async fn skip_update(State(st): State<Arc<HeadState>>, Path(version): Path<String>) -> ApiResult<Json<api::Updates>> {
    crate::updates::skip(&st, &version).await?;
    Ok(Json(crate::updates::status(&st).await?))
}

async fn get_update_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::UpdateSettings>> {
    Ok(Json(crate::updates::settings(&st).await?))
}

async fn put_update_settings(State(st): State<Arc<HeadState>>, Json(s): Json<api::UpdateSettings>) -> ApiResult<StatusCode> {
    crate::updates::set_settings(&st, &s).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// What was imported: sessions by source and realm.
async fn list_imports(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::imports::summary(&st).await?))
}

/// Asks you to install the Gmail, Calendar and Contacts apps in a realm.
async fn google_install(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::Install>>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::google::install(&st, &realm).await?))
}

async fn google_accounts(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::GoogleAccount>>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::google::accounts(&st, &realm).await?))
}

async fn google_remove(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    crate::google::remove(&st, &realm, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(serde::Deserialize)]
struct RpcIn {
    method: String,
    #[serde(default)]
    params: serde_json::Value,
}

/// The mail client, calendar, contacts, photos and the memex's review,
/// commitments and graph call the memex through here (you, signed in:
/// everything is in scope).
async fn memex_rpc(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(asked): Query<api::InRealm>,
    Json(r): Json<RpcIn>,
) -> ApiResult<Json<serde_json::Value>> {
    // The realm you look at (a realm's token: its own); home by default.
    let realm = match &asked.realm {
        Some(x) if !x.trim().is_empty() => realm_for(&st, &caller, &asked).await?,
        _ => caller.memex_realm().to_owned(),
    };
    let ok = ["memex.mail.", "memex.calendar.", "memex.contacts.", "memex.knowledge.", "memex.chat.", "memex.triage.", "memex.requests.", "memex.relations.", "memex.drafts.", "memex.compose."]
        .iter()
        .any(|p| r.method.starts_with(p))
        // What apps' kits say about chat is theirs to write.
        && r.method != "memex.chat.put"
        || r.method.starts_with("memex.media.")
        || matches!(
            r.method.as_str(),
            "memex.google"
                | "memex.google_sync"
                | "memex.feeds"
                | "memex.commitments"
                | "memex.commitment"
                | "memex.review"
                | "memex.review_decide"
                | "memex.merge"
                | "memex.summarize"
                | "memex.graph"
                | "memex.months"
                | "memex.timeline"
                | "memex.related"
                | "memex.ingest"
                | "memex.types"
        );
    if !ok {
        return Err(crate::bad_request(format!("{} is not callable here", r.method)).into());
    }
    Ok(Json(crate::memex::call_as(&st, &realm, &r.method, r.params, "you").await?))
}

#[derive(serde::Deserialize)]
struct AttachmentQuery {
    item: String,
    #[serde(default)]
    index: u32,
    #[serde(default)]
    realm: Option<String>,
}

/// A mail attachment, served like an output (nosniff; sandboxed when it
/// could run script) and as a download unless it is an image or PDF.
async fn mail_attachment(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<AttachmentQuery>,
) -> ApiResult<Response> {
    let realm = match &q.realm {
        Some(r) if !r.trim().is_empty() => realm_for(&st, &caller, &api::InRealm { realm: q.realm.clone() }).await?,
        _ => caller.memex_realm().to_owned(),
    };
    let v = crate::memex::call_in(&st, &realm, "memex.mail.attachment", serde_json::json!({"item_id": q.item, "index": q.index})).await?;
    file_response(&v)
}

#[derive(serde::Deserialize)]
struct FileQuery {
    external_id: String,
    #[serde(default)]
    realm: Option<String>,
}

/// A file an app kept, by its source's id (a chat's picture or document):
/// served as mail attachments are.
async fn memex_file(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<FileQuery>,
) -> ApiResult<Response> {
    let realm = match &q.realm {
        Some(r) if !r.trim().is_empty() => realm_for(&st, &caller, &api::InRealm { realm: q.realm.clone() }).await?,
        _ => caller.memex_realm().to_owned(),
    };
    let v = crate::memex::call_in(&st, &realm, "memex.file", serde_json::json!({"external_id": q.external_id})).await?;
    file_response(&v)
}

/// A file's bytes (`data`, base64) as a response: nosniff, sandboxed, and
/// a download unless it is a picture or a PDF.
fn file_response(v: &serde_json::Value) -> ApiResult<Response> {
    use base64::Engine;
    let data = base64::engine::general_purpose::STANDARD.decode(v["data"].as_str().unwrap_or("")).map_err(anyhow::Error::from)?;
    let name = v["name"].as_str().filter(|n| !n.is_empty()).unwrap_or("attachment").replace(['"', '\\', '\n', '\r'], "_");
    let mime = v["mime"].as_str().unwrap_or("application/octet-stream").to_owned();
    let inline = mime.starts_with("image/") && !mime.contains("svg") || mime == "application/pdf";
    let disposition = format!("{}; filename=\"{name}\"", if inline { "inline" } else { "attachment" });
    let mut resp = (
        [
            (header::CONTENT_TYPE, mime),
            (header::CONTENT_DISPOSITION, disposition),
            (header::HeaderName::from_static("x-content-type-options"), "nosniff".to_owned()),
        ],
        data,
    )
        .into_response();
    resp.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        header::HeaderValue::from_static("sandbox; default-src 'none'; img-src data:; style-src 'unsafe-inline'"),
    );
    Ok(resp)
}

async fn memex_upload(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(u): Json<api::MemexUpload>,
) -> ApiResult<Json<serde_json::Value>> {
    crate::sessions::check_labels(&u.labels)?;
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.upload", serde_json::to_value(u).map_err(anyhow::Error::from)?).await?))
}

#[derive(serde::Deserialize)]
struct FrameQuery {
    frame: Option<u32>,
}

/// A photo's thumbnail (or a video's keyframe), as JPEG.
async fn memex_thumb(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<FrameQuery>,
) -> ApiResult<Response> {
    let v = crate::memex::call_in(&st, caller.memex_realm(), "memex.media.thumb", serde_json::json!({"id": id, "frame": q.frame})).await?;
    jpeg_response(&v)
}

/// The clearest face of a person, as JPEG.
async fn memex_face(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>, Path(id): Path<String>) -> ApiResult<Response> {
    let v = crate::memex::call_in(&st, caller.memex_realm(), "memex.media.face", serde_json::json!({"id": id})).await?;
    jpeg_response(&v)
}

fn jpeg_response(v: &serde_json::Value) -> ApiResult<Response> {
    use base64::Engine;
    let data = base64::engine::general_purpose::STANDARD.decode(v["data"].as_str().unwrap_or_default()).map_err(anyhow::Error::from)?;
    Ok(([(header::CONTENT_TYPE, "image/jpeg"), (header::CACHE_CONTROL, "private, max-age=3600")], data).into_response())
}

async fn memex_scan(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.scan", serde_json::json!({})).await?))
}

/// An item's original (a document's file), served like an output: never
/// sniffed, and sandboxed when it could run script.
async fn memex_content(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<std::collections::HashMap<String, String>>,
) -> ApiResult<Response> {
    use base64::Engine;
    let v = crate::memex::call_in(&st, caller.memex_realm(), "memex.content", serde_json::json!({"id": id})).await?;
    let data = base64::engine::general_purpose::STANDARD.decode(v["data"].as_str().unwrap_or("")).map_err(anyhow::Error::from)?;
    let name = v["name"].as_str().unwrap_or("file").replace(['"', '\\', '\n', '\r'], "_");
    let mime = v["mime"].as_str().unwrap_or("application/octet-stream").to_owned();
    let disposition =
        if q.contains_key("download") { format!("attachment; filename=\"{name}\"") } else { format!("inline; filename=\"{name}\"") };
    let mut resp = (
        [
            (header::CONTENT_TYPE, mime.clone()),
            (header::CONTENT_DISPOSITION, disposition),
            (header::HeaderName::from_static("x-content-type-options"), "nosniff".to_owned()),
        ],
        data,
    )
        .into_response();
    if mime.contains("html") || mime.contains("svg") || mime == "application/octet-stream" {
        resp.headers_mut().insert(
            header::CONTENT_SECURITY_POLICY,
            header::HeaderValue::from_static("sandbox; default-src 'none'; img-src data:; style-src 'unsafe-inline'"),
        );
    }
    Ok(resp)
}

async fn memex_trails(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.trails", serde_json::json!({})).await?))
}

async fn memex_trail(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.trail", serde_json::json!({"id": id})).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct TrailStepIn {
    trail: String,
    target: String,
    #[serde(default)]
    comment: String,
}

async fn memex_trail_append(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(s): Json<TrailStepIn>,
) -> ApiResult<Json<serde_json::Value>> {
    let params = serde_json::json!({"trail": s.trail, "target": s.target, "comment": s.comment, "made_by": "you"});
    Ok(Json(crate::memex::call_in(&st, caller.memex_realm(), "memex.trail_append", params).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct TrailEdit {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
}

async fn memex_trail_update(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(e): Json<TrailEdit>,
) -> ApiResult<StatusCode> {
    crate::memex::call_in(
        &st,
        caller.memex_realm(),
        "memex.trail_update",
        serde_json::json!({"id": id, "name": e.name, "description": e.description}),
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn memex_trail_delete(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    crate::memex::call_in(&st, caller.memex_realm(), "memex.trail_delete", serde_json::json!({"id": id})).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn memex_trail_remove_step(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((_, step)): Path<(String, i64)>,
) -> ApiResult<StatusCode> {
    crate::memex::call_in(&st, caller.memex_realm(), "memex.trail_remove_step", serde_json::json!({"step": step})).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_memex_folders(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::MemexFolder>>> {
    Ok(Json(serde_json::from_str(&st.store.setting(crate::memex::FOLDERS).await?.unwrap_or_default()).unwrap_or_default()))
}

async fn put_memex_folders(State(st): State<Arc<HeadState>>, Json(f): Json<Vec<api::MemexFolder>>) -> ApiResult<StatusCode> {
    crate::memex::check_folders(&f)?;
    st.store.set_setting(crate::memex::FOLDERS, &serde_json::to_string(&f).map_err(anyhow::Error::from)?).await?;
    crate::memex::reload(&st).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn memex_delete(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    let v = crate::memex::call_in(&st, caller.memex_realm(), "memex.delete", serde_json::json!({"id": id})).await?;
    if v["deleted"].as_bool() == Some(true) { Ok(StatusCode::NO_CONTENT) } else { Err(crate::not_found("no such item").into()) }
}

async fn get_workflows(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Workflow>>> {
    Ok(Json(crate::workflows::workflows(&st).await?))
}

async fn put_workflows(State(st): State<Arc<HeadState>>, Json(w): Json<Vec<api::Workflow>>) -> ApiResult<StatusCode> {
    crate::workflows::check(&st, &w).await?;
    st.store.set_setting(crate::workflows::WORKFLOWS, &serde_json::to_string(&w).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Runs a workflow of the caller's realm (yours: home's).
async fn run_workflow(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Json(r): Json<api::RunWorkflow>,
) -> ApiResult<Json<api::WorkflowRun>> {
    let realm = caller.realm_for_new(None)?;
    let trigger = if caller.console { crate::assistant::BY_CONSOLE } else { "manual" };
    Ok(Json(crate::workflows::start(&st, &name, &r.input, trigger, &realm).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct WorkflowRunsQuery {
    #[serde(default)]
    workflow: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
}

async fn list_workflow_runs(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<WorkflowRunsQuery>,
) -> ApiResult<Json<Vec<api::WorkflowRun>>> {
    let workflow = q.workflow.as_deref().filter(|w| !w.is_empty());
    Ok(Json(crate::workflows::runs(&st, workflow, caller.realm.as_deref(), q.limit.unwrap_or(20)).await?))
}

async fn get_workflow_run(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::WorkflowRun>> {
    Ok(Json(crate::workflows::get(&st, &id).await?))
}

async fn decide_workflow_step(
    State(st): State<Arc<HeadState>>,
    Path((id, step)): Path<(String, String)>,
    Json(d): Json<api::ApprovalDecision>,
) -> ApiResult<StatusCode> {
    if crate::workflows::decide(&st, &id, &step, d.allow).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "that step is not waiting for an answer".into()))
    }
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct RunsQuery {
    #[serde(default)]
    limit: Option<u32>,
}

async fn automation_runs(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Query(q): Query<RunsQuery>,
) -> ApiResult<Json<Vec<api::AutomationRun>>> {
    Ok(Json(crate::triggers::runs(&st, &id, q.limit.unwrap_or(20)).await?))
}

async fn get_hosts_setting(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Host>>> {
    Ok(Json(crate::hosts::hosts(&st).await?))
}

async fn put_hosts(State(st): State<Arc<HeadState>>, Json(h): Json<Vec<api::Host>>) -> ApiResult<StatusCode> {
    crate::hosts::check_hosts(&h)?;
    st.store.set_setting(crate::hosts::HOSTS, &serde_json::to_string(&h).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_hosts(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::HostStatus>>> {
    Ok(Json(crate::hosts::list(&st).await?))
}

async fn check_host(State(st): State<Arc<HeadState>>, Path(name): Path<String>) -> ApiResult<Json<api::HostCheck>> {
    Ok(Json(crate::hosts::check_now(&st, &name).await?))
}

async fn get_prices(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Price>>> {
    Ok(Json(crate::usage::prices(&st).await?))
}

async fn put_prices(State(st): State<Arc<HeadState>>, Json(p): Json<Vec<api::Price>>) -> ApiResult<StatusCode> {
    crate::usage::check_prices(&p)?;
    st.store.set_setting(crate::usage::PRICES, &serde_json::to_string(&p).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_budgets(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Budget>>> {
    Ok(Json(crate::usage::budgets(&st).await?))
}

async fn put_budgets(State(st): State<Arc<HeadState>>, Json(b): Json<Vec<api::Budget>>) -> ApiResult<StatusCode> {
    crate::usage::check_budgets(&b)?;
    st.store.set_setting(crate::usage::BUDGETS, &serde_json::to_string(&b).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct UsageQuery {
    #[serde(default)]
    days: Option<u32>,
    #[serde(default)]
    labels: String,
}

async fn get_usage(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<UsageQuery>,
) -> ApiResult<Json<api::UsageReport>> {
    let filter = api::labels::parse_labels(&q.labels);
    Ok(Json(crate::usage::report(&st, q.days.unwrap_or(30), &filter, caller.realm.as_deref()).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct AnalyticsQuery {
    #[serde(default)]
    days: Option<u32>,
    #[serde(default)]
    labels: String,
    /// The label key to group sessions by (default `repo`).
    #[serde(default)]
    by: String,
}

async fn get_analytics(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<AnalyticsQuery>,
) -> ApiResult<Json<api::AnalyticsReport>> {
    let filter = api::labels::parse_labels(&q.labels);
    Ok(Json(crate::analytics::report(&st, q.days.unwrap_or(30), &filter, &q.by, caller.realm.as_deref()).await?))
}

async fn get_channels(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Channel>>> {
    Ok(Json(crate::notify::channels(&st).await?))
}

/// Saving channels for the first time also takes the page's address as the
/// one links point to, unless one is set.
async fn put_channels(State(st): State<Arc<HeadState>>, headers: HeaderMap, Json(c): Json<Vec<api::Channel>>) -> ApiResult<StatusCode> {
    crate::notify::check_channels(&c)?;
    st.store.set_setting(crate::notify::CHANNELS, &serde_json::to_string(&c).map_err(anyhow::Error::from)?).await?;
    let unset = st.store.setting(crate::notify::PUBLIC_URL).await?.is_none_or(|u| u.trim().is_empty());
    if unset && let Some(origin) = headers.get(axum::http::header::ORIGIN).and_then(|o| o.to_str().ok()) {
        st.store.set_setting(crate::notify::PUBLIC_URL, origin).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn push_key(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::PushKey>> {
    Ok(Json(api::PushKey { key: crate::push::public_key(&st).await? }))
}

async fn push_devices(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::PushDevice>>> {
    Ok(Json(crate::push::devices(&st).await?))
}

async fn push_subscribe(State(st): State<Arc<HeadState>>, Json(s): Json<api::PushSubscription>) -> ApiResult<Json<api::PushDevice>> {
    Ok(Json(crate::push::subscribe(&st, &s).await?))
}

async fn push_unsubscribe(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    if crate::push::unsubscribe(&st, &id).await? { Ok(StatusCode::NO_CONTENT) } else { Err(crate::not_found("no such device").into()) }
}

async fn test_channel(State(st): State<Arc<HeadState>>, Json(t): Json<api::TestChannel>) -> ApiResult<StatusCode> {
    crate::notify::test(&st, &t.name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_public_url(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::PublicUrl>> {
    Ok(Json(api::PublicUrl { url: st.store.setting(crate::notify::PUBLIC_URL).await?.unwrap_or_default() }))
}

async fn put_public_url(State(st): State<Arc<HeadState>>, Json(p): Json<api::PublicUrl>) -> ApiResult<StatusCode> {
    let url = p.url.trim().trim_end_matches('/');
    if !url.is_empty() && !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(crate::bad_request("the address is http(s)://host[:port]").into());
    }
    st.store.set_setting(crate::notify::PUBLIC_URL, url).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_routes(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Route>>> {
    let raw = st.store.setting(crate::sessions::ROUTES).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

async fn put_routes(State(st): State<Arc<HeadState>>, Json(r): Json<Vec<api::Route>>) -> ApiResult<StatusCode> {
    crate::sessions::check_routes(&st, &r).await?;
    st.store.set_setting(crate::sessions::ROUTES, &serde_json::to_string(&r).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_policies(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Policy>>> {
    let raw = st.store.setting(crate::sessions::POLICIES).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

async fn put_policies(State(st): State<Arc<HeadState>>, Json(p): Json<Vec<api::Policy>>) -> ApiResult<StatusCode> {
    write_policies(&st, p).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn write_policies(st: &HeadState, p: Vec<api::Policy>) -> anyhow::Result<()> {
    crate::sessions::check_policies(&p)?;
    st.store.set_setting(crate::sessions::POLICIES, &serde_json::to_string(&p)?).await
}

async fn resume_session(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<crate::realms::Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::ResumeRequest>,
) -> ApiResult<Json<api::QueuedInput>> {
    Ok(Json(crate::sessions::resume(&st, &id, &req, caller.api_origin()).await?))
}

async fn interrupt_session(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    if crate::sessions::interrupt(&st, &id).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "worker is not connected".into()))
    }
}

async fn send_queued_now(State(st): State<Arc<HeadState>>, Path((id, command_id)): Path<(String, String)>) -> ApiResult<StatusCode> {
    if crate::sessions::send_queued_now(&st, &id, &command_id).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "worker is not connected".into()))
    }
}

async fn dismiss_rejected(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    st.store.dismiss_rejected(&id).await?;
    crate::sessions::publish_queue(&st, &id).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn edit_queued(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, command_id)): Path<(String, String)>,
    Json(req): Json<api::EditQueuedInput>,
) -> ApiResult<Json<api::QueuedInput>> {
    Ok(Json(crate::sessions::edit_queued(&st, &id, &command_id, &req.text, &caller).await?))
}

async fn cancel_queued(State(st): State<Arc<HeadState>>, Path((id, command_id)): Path<(String, String)>) -> ApiResult<StatusCode> {
    crate::sessions::cancel_queued(&st, &id, &command_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Read-only draft uploads, including when delivery won the prefetch race.
/// Session ownership is enforced by the same realm middleware as its events.
async fn message_draft(
    State(st): State<Arc<HeadState>>,
    Path((id, command_id)): Path<(String, String)>,
) -> ApiResult<Json<Vec<api::AttachmentUpload>>> {
    use base64::Engine;

    let files = st.store.message_attachments(&id, &command_id).await?.ok_or_else(|| crate::not_found("no such message"))?;
    Ok(Json(
        files
            .into_iter()
            // These are generated context, not uploads; sending again resolves
            // them from the draft's mentions, just like editing the queue.
            .filter(|a| !a.name.starts_with("@memex:"))
            .map(|a| api::AttachmentUpload { name: a.name, mime: a.mime, data: base64::engine::general_purpose::STANDARD.encode(a.data) })
            .collect(),
    ))
}

async fn take_back_message(State(st): State<Arc<HeadState>>, Path((id, command_id)): Path<(String, String)>) -> ApiResult<StatusCode> {
    crate::sessions::take_back_message(&st, &id, &command_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn pull_queued(
    State(st): State<Arc<HeadState>>,
    Path((id, command_id)): Path<(String, String)>,
) -> ApiResult<Json<Vec<api::QueuedInput>>> {
    Ok(Json(crate::sessions::pull_queued(&st, &id, &command_id).await?))
}

async fn session_stream(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Query(q): Query<StreamQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.on_upgrade(move |socket| stream_socket(st, id, q, socket))
}

#[derive(serde::Deserialize)]
struct StreamQuery {
    #[serde(default)]
    after: u64,
    /// From the start: only about the last `tail` events, from the start of
    /// a turn (a window; see `StreamMsg::Window`).
    #[serde(default)]
    tail: Option<u64>,
    /// With `tail`: a window reaching back to this event, too.
    #[serde(default)]
    at: Option<u64>,
}

/// Recorded events after `after` (gap-free, in order), then live updates.
/// Or a window: the summary's events before it, then the same from its start.
async fn stream_socket(st: Arc<HeadState>, session_id: String, q: StreamQuery, socket: WebSocket) {
    // Subscribe before reading history so nothing falls between the two.
    let live = st.hub.subscribe(&session_id);
    let mut changes = st.registry.subscribe();
    let Ok(Some(row)) = st.store.session(&session_id).await else { return };
    if row.incognito {
        let erased = async {
            // Watch revisions may coalesce, but removal is permanent for
            // this id. Subscribe before the first check to avoid a gap.
            while st.store.is_incognito(&session_id) && changes.changed().await.is_ok() {}
        };
        tokio::select! {
            biased;
            _ = erased => {},
            _ = stream_session(&st, &session_id, q, socket, live) => {},
        }
    } else {
        stream_session(&st, &session_id, q, socket, live).await;
    }
}

async fn stream_session(
    st: &HeadState,
    session_id: &str,
    q: StreamQuery,
    mut socket: WebSocket,
    mut live: tokio::sync::broadcast::Receiver<api::StreamMsg>,
) {
    let mut last = q.after;

    async fn send(socket: &mut WebSocket, msg: &api::StreamMsg) -> bool {
        match serde_json::to_string(msg) {
            Ok(text) => socket.send(Message::Text(text.into())).await.is_ok(),
            Err(_) => false,
        }
    }
    async fn catch_up(st: &HeadState, session_id: &str, last: &mut u64, socket: &mut WebSocket) -> bool {
        loop {
            let Ok(events) = st.store.events_after(session_id, *last, EVENT_PAGE).await else { return false };
            if events.is_empty() {
                return true;
            }
            for ev in &events {
                *last = ev.seq;
                if let Some(event) = crate::convert::event(ev)
                    && !send(socket, &api::StreamMsg::Event { event }).await
                {
                    return false;
                }
            }
        }
    }
    async fn send_notices(st: &HeadState, session_id: &str, socket: &mut WebSocket) -> bool {
        match st.store.pending_notices(session_id).await {
            Ok(notices) => send(socket, &api::StreamMsg::Notices { notices }).await,
            Err(error) => {
                tracing::warn!(session_id, %error, "loading pending notices for stream");
                false
            }
        }
    }

    if let Ok(rows) = st.store.queued_inputs(session_id).await
        && !send(&mut socket, &api::StreamMsg::Queue { queued: rows.iter().map(crate::convert::queued).collect() }).await
    {
        return;
    }
    if let Some(tail) = q.tail.filter(|_| q.after == 0) {
        let tail = tail.clamp(1, EVENT_PAGE as u64);
        let Ok(end) = st.store.last_seq(session_id).await else { return };
        let want = (end + 1).saturating_sub(tail).min(q.at.unwrap_or(u64::MAX));
        let Ok(from) = st.store.turn_start(session_id, want, tail * TURN_LOOKBACK).await else { return };
        if !send(&mut socket, &api::StreamMsg::Window { from }).await {
            return;
        }
        while last + 1 < from {
            let Ok(page) = st.store.events_after(session_id, last, (from - 1 - last).min(EVENT_PAGE as u64) as i64).await else { return };
            let Some(end) = page.last() else { break };
            last = end.seq;
            for event in page.iter().filter_map(crate::convert::event).filter(|e| e.kind.summary()) {
                if !send(&mut socket, &api::StreamMsg::Event { event }).await {
                    return;
                }
            }
        }
        last = from - 1;
    }
    if !catch_up(st, session_id, &mut last, &mut socket).await {
        return;
    }
    // Restore health before publishing pending notices or declaring replay
    // current: an older automatic hold must never conceal a recovery stop.
    let status = crate::sessions::recovery_status(st, session_id).await;
    let mut showing_recovery = status.is_some();
    if !send(&mut socket, &api::StreamMsg::Recovery { status }).await
        || !send_notices(st, session_id, &mut socket).await
        || !send(&mut socket, &api::StreamMsg::Synced).await
    {
        return;
    }
    let mut recovery_lease = tokio::time::interval(Duration::from_secs(15));
    loop {
        tokio::select! {
            _ = st.shutdown.cancelled() => return,
            _ = recovery_lease.tick(), if showing_recovery => {
                // A worker can go away without sending an explicit clear.
                if crate::sessions::recovery_status(st, session_id).await.is_none() {
                    showing_recovery = false;
                    if !send(&mut socket, &api::StreamMsg::Recovery { status: None }).await { return }
                }
            }
            msg = live.recv() => match msg {
                Ok(api::StreamMsg::Event { event }) => {
                    if event.seq <= last { continue }
                    if event.seq != last + 1 {
                        if !catch_up(st, session_id, &mut last, &mut socket).await { return }
                        let status = crate::sessions::recovery_status(st, session_id).await;
                        showing_recovery = status.is_some();
                        if !send(&mut socket, &api::StreamMsg::Recovery { status }).await
                            || !send_notices(st, session_id, &mut socket).await { return }
                        continue;
                    }
                    last = event.seq;
                    if !send(&mut socket, &api::StreamMsg::Event { event }).await { return }
                }
                Ok(api::StreamMsg::Recovery { .. }) => {
                    // Use the current state, not a stale broadcast from catch-up.
                    let status = crate::sessions::recovery_status(st, session_id).await;
                    showing_recovery = status.is_some();
                    if !send(&mut socket, &api::StreamMsg::Recovery { status }).await { return }
                }
                Ok(api::StreamMsg::Notices { .. }) => {
                    if !send_notices(st, session_id, &mut socket).await { return }
                }
                Ok(other) => if !send(&mut socket, &other).await { return },
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    if !catch_up(st, session_id, &mut last, &mut socket).await { return }
                    let status = crate::sessions::recovery_status(st, session_id).await;
                    showing_recovery = status.is_some();
                    if !send(&mut socket, &api::StreamMsg::Recovery { status }).await
                        || !send_notices(st, session_id, &mut socket).await { return }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            },
            msg = socket.recv() => match msg {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

// --- Worker files, git, terminals (proxied to the worker) ----------------------

const RPC_TIMEOUT: Duration = Duration::from_secs(30);

async fn worker_call(st: &HeadState, id: &str, method: &str, params: serde_json::Value) -> ApiResult<Json<serde_json::Value>> {
    let worker_id = parse_worker_id(id)?;
    match st.registry.call(worker_id, method, params, RPC_TIMEOUT).await {
        Ok(v) => Ok(Json(v)),
        Err(e) if e.contains("not connected") || e.contains("disconnected") => Err(ApiErr(StatusCode::CONFLICT, e)),
        Err(e) => Err(ApiErr(StatusCode::BAD_REQUEST, e)),
    }
}

type Params = Query<std::collections::HashMap<String, String>>;

fn params_json(q: std::collections::HashMap<String, String>) -> serde_json::Value {
    let mut m = serde_json::Map::new();
    for (k, v) in q {
        let v = match v.as_str() {
            "true" => serde_json::Value::Bool(true),
            "false" => serde_json::Value::Bool(false),
            _ => serde_json::Value::String(v),
        };
        m.insert(k, v);
    }
    serde_json::Value::Object(m)
}

#[derive(serde::Deserialize)]
struct HeadFsQuery {
    #[serde(default)]
    path: String,
    #[serde(default)]
    hidden: String,
}

async fn head_fs_list(Query(q): Query<HeadFsQuery>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::files::list(&q.path, matches!(q.hidden.as_str(), "true" | "1")).await?))
}

async fn head_fs_read(State(st): State<Arc<HeadState>>, Query(q): Query<HeadFsQuery>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::files::read(&st, &q.path).await?))
}

async fn fs_list(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Params) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "fs.list", params_json(q)).await
}

async fn fs_find(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Params) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "fs.find", params_json(q)).await
}

async fn fs_read(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Params) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "fs.read", params_json(q)).await
}

#[derive(serde::Deserialize)]
struct FsDownloadQuery {
    path: String,
}

async fn fs_download(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Query<FsDownloadQuery>) -> ApiResult<Response> {
    use base64::Engine;

    // The worker's existing whole-file RPC carries base64 inside a 64 MiB
    // message. Keep a fixed cap (independent of the caller), not a partial file.
    const MAX_DOWNLOAD: usize = 40 * 1024 * 1024;
    let Json(result) = worker_call(&st, &id, "fs.read_file", serde_json::json!({"path": q.path, "max": MAX_DOWNLOAD})).await?;
    let invalid = || ApiErr(StatusCode::BAD_GATEWAY, "invalid file response from worker".into());
    let encoded = result["data"].as_str().filter(|data| data.len() <= MAX_DOWNLOAD.div_ceil(3) * 4).ok_or_else(invalid)?;
    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded).map_err(|_| invalid())?;
    if bytes.len() > MAX_DOWNLOAD {
        return Err(invalid());
    }
    let name = std::path::Path::new(&q.path).file_name().and_then(|name| name.to_str()).unwrap_or("download");
    Ok((
        [
            (header::CONTENT_TYPE, download_mime(name).to_owned()),
            (header::CONTENT_DISPOSITION, download_disposition(name)),
            (header::CACHE_CONTROL, "private, no-store".to_owned()),
            (header::HeaderName::from_static("x-content-type-options"), "nosniff".to_owned()),
            (header::CONTENT_SECURITY_POLICY, "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data: blob:".to_owned()),
        ],
        bytes,
    )
        .into_response())
}

// The decoded path is a filesystem path, not a URL. Only allow known MIME
// types by filename extension; source code gets no executable MIME type.
fn download_mime(name: &str) -> &'static str {
    let extension = std::path::Path::new(name).extension().and_then(|ext| ext.to_str()).unwrap_or_default();
    match extension.to_ascii_lowercase().as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "svg" => "image/svg+xml",
        "pdf" => "application/pdf",
        "csv" => "text/csv",
        "tsv" => "text/tab-separated-values",
        "json" => "application/json",
        "md" | "markdown" => "text/markdown",
        "txt" | "text" | "log" | "jsonl" | "ndjson" | "diff" | "patch" | "mmd" | "mermaid" | "rs" | "go" | "py" | "rb" | "php" | "js"
        | "mjs" | "cjs" | "jsx" | "ts" | "tsx" | "css" | "scss" | "xml" | "yaml" | "yml" | "toml" | "ini" | "sh" | "bash" | "zsh"
        | "fish" | "ps1" | "c" | "h" | "cc" | "cpp" | "cxx" | "hpp" | "cs" | "java" | "kt" | "kts" | "swift" | "sql" | "lua" | "zig" => {
            "text/plain"
        }
        _ => "application/octet-stream",
    }
}

fn download_disposition(name: &str) -> String {
    use std::fmt::Write;

    let name: String = name.chars().map(|c| if c.is_control() || c == '\\' { '_' } else { c }).collect();
    let fallback: String = name.chars().map(|c| if !c.is_ascii() || matches!(c, '"' | '%') { '_' } else { c }).collect();
    let mut disposition = format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''");
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            disposition.push(char::from(b));
        } else {
            let _ = write!(disposition, "%{b:02X}");
        }
    }
    disposition
}

async fn fs_mkdir(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "fs.mkdir", body).await
}

async fn git_status(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Params) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "git.status", params_json(q)).await
}

async fn git_diff(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Params) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "git.diff", params_json(q)).await
}

async fn git_log(State(st): State<Arc<HeadState>>, Path(id): Path<String>, Query(q): Params) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "git.log", params_json(q)).await
}

async fn list_terminals(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "pty.list", serde_json::json!({})).await
}

async fn open_terminal(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "pty.open", body).await
}

async fn close_terminal(State(st): State<Arc<HeadState>>, Path((id, tid)): Path<(String, String)>) -> ApiResult<Json<serde_json::Value>> {
    worker_call(&st, &id, "pty.close", serde_json::json!({ "terminal_id": tid })).await
}

/// Browser ↔ terminal: binary frames carry bytes both ways; text frames are
/// control messages (`{"type":"resize","cols":..,"rows":..}` in,
/// `{"type":"exit","code":..}` / `{"type":"error",..}` out).
async fn attach_terminal(State(st): State<Arc<HeadState>>, Path((id, tid)): Path<(String, String)>, ws: WebSocketUpgrade) -> Response {
    let Ok(worker_id) = parse_worker_id(&id) else { return StatusCode::BAD_REQUEST.into_response() };
    ws.on_upgrade(move |socket| terminal_socket(st, worker_id, tid, socket))
}

async fn terminal_socket(st: Arc<HeadState>, worker_id: WorkerId, tid: String, mut socket: WebSocket) {
    use c6_proto::{PtyFrame, PtySize, pty_frame};
    let control = |v: serde_json::Value| Message::Text(v.to_string().into());

    let (token, waiting) = st.terminals.expect(worker_id);
    if let Err(e) =
        st.registry.call(worker_id, "pty.attach", serde_json::json!({"terminal_id": tid, "token": token}), Duration::from_secs(10)).await
    {
        st.terminals.forget(&token);
        let _ = socket.send(control(serde_json::json!({"type": "error", "message": e}))).await;
        return;
    }
    let (mut inbound, tx) = match tokio::time::timeout(Duration::from_secs(10), waiting).await {
        Ok(Ok(pair)) => pair,
        _ => {
            st.terminals.forget(&token);
            let _ =
                socket.send(control(serde_json::json!({"type": "error", "message": "the worker did not open the terminal stream"}))).await;
            return;
        }
    };
    let frame = |f| Ok(PtyFrame { frame: Some(f) });
    loop {
        tokio::select! {
            _ = st.shutdown.cancelled() => return,
            msg = socket.recv() => match msg {
                Some(Ok(Message::Binary(b))) => if tx.send(frame(pty_frame::Frame::Data(b.to_vec()))).await.is_err() { return },
                Some(Ok(Message::Text(t))) => {
                    let v: serde_json::Value = serde_json::from_str(&t).unwrap_or_default();
                    if v["type"] == "resize" {
                        let size = PtySize { cols: v["cols"].as_u64().unwrap_or(0) as u32, rows: v["rows"].as_u64().unwrap_or(0) as u32 };
                        if tx.send(frame(pty_frame::Frame::Resize(size))).await.is_err() { return }
                    }
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                Some(Ok(_)) => {}
            },
            f = inbound.message() => match f {
                Ok(Some(PtyFrame { frame: Some(pty_frame::Frame::Data(d)) })) => {
                    if socket.send(Message::Binary(d.into())).await.is_err() { return }
                }
                Ok(Some(PtyFrame { frame: Some(pty_frame::Frame::Exit(e)) })) => {
                    let _ = socket.send(control(serde_json::json!({"type": "exit", "code": e.code}))).await;
                    return;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return,
            },
        }
    }
}

async fn static_asset(uri: Uri, method: axum::http::Method, headers: HeaderMap) -> Response {
    if uri.path().trim_start_matches('/').starts_with("api/") {
        return ApiErr(StatusCode::NOT_FOUND, "not found".into()).into_response();
    }
    crate::assets::static_asset(uri, method, headers).await
}

// --- The assistant and the operation catalog ----------------------------------

/// An assistant conversation: a realm's page gets that realm's assistant.
async fn ask_assistant(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(mut req): Json<api::AskAssistant>,
) -> ApiResult<Json<api::Session>> {
    if let Some(realm) = &caller.realm {
        req.realm = Some(realm.clone());
    }
    Ok(Json(crate::sessions::create_assistant_from(&st, req, &caller).await?))
}

/// Whether Ask can run on Claude Code on this machine (docs/ask.md §3).
async fn ask_claude(State(st): State<Arc<HeadState>>) -> Json<api::AskClaude> {
    Json(match st.claude_bin() {
        Some(_) => api::AskClaude { available: true, reason: String::new() },
        None => api::AskClaude { available: false, reason: "needs `claude` on the head machine's PATH".into() },
    })
}

/// What @ offers in an Ask conversation (docs/ask.md §4).
async fn ask_mentionables(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<api::MentionQuery>,
) -> ApiResult<Json<Vec<api::Mentionable>>> {
    // A session's message box: its realm and knowledge scope.
    if let Some(row) = match q.session.as_deref().filter(|s| !s.is_empty()) {
        Some(id) => st.store.session(id).await?.filter(|r| st.assistant.head_id().is_none_or(|h| h.to_string() != r.worker_id)),
        None => None,
    } {
        let scope = crate::fabric::session_scope(&st, &row).await?;
        return Ok(Json(crate::assistant::mentionables_in(&st, &row.realm, &q.q, Some(scope)).await?));
    }
    let realm = caller.realm.clone().or(q.realm.filter(|r| !r.trim().is_empty())).unwrap_or_else(|| crate::realms::ROOT.to_owned());
    Ok(Json(crate::assistant::mentionables(&st, &realm, &q.q).await?))
}

async fn get_assistant_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::AssistantSettings>> {
    Ok(Json(serde_json::from_str(&st.store.setting(crate::assistant::SETTING).await?.unwrap_or_default()).unwrap_or_default()))
}

async fn put_assistant_settings(State(st): State<Arc<HeadState>>, Json(s): Json<api::AssistantSettings>) -> ApiResult<StatusCode> {
    crate::assistant::check_settings(&st, &s).await?;
    st.store.set_setting(crate::assistant::SETTING, &serde_json::to_string(&s).map_err(anyhow::Error::from)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Every operation (for the CLI).
async fn get_catalog() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "areas": crate::catalog::areas().iter().map(|(a, d)| serde_json::json!({"area": a, "what": d})).collect::<Vec<_>>(),
        "operations": crate::catalog::ops().iter().map(crate::catalog::describe).collect::<Vec<_>>(),
    }))
}

/// `?realm=` on a Settings request: its lists are that realm's own.
async fn settings_realm(State(st): State<Arc<HeadState>>, req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let path = req.uri().path();
    let refresh = refreshes_session_specs(req.method(), path);
    // A private transcript or attachment must not survive in HTTP caches.
    // The session list and state stream may mix private and retained sessions.
    let private = matches!(path, "/api/v1/sessions" | "/api/v1/live")
        || path.strip_prefix("/api/v1/sessions/").is_some_and(|rest| st.store.is_incognito(rest.split('/').next().unwrap_or_default()));
    let realm = (req.uri().path().starts_with("/api/v1/settings/"))
        .then(|| req.uri().query().and_then(|q| q.split('&').find_map(|p| p.strip_prefix("realm=")).map(str::to_owned)))
        .flatten()
        .filter(|r| !r.is_empty());
    let mut response = match realm {
        None => next.run(req).await,
        Some(realm) => {
            // A realm's caller stays in its realm.
            if let Some(mine) = req.extensions().get::<Caller>().and_then(|c| c.realm.clone())
                && mine != realm
            {
                return ApiErr(StatusCode::FORBIDDEN, format!("this is limited to realm {mine}")).into_response();
            }
            match crate::realms::exists(&st, &realm).await {
                Ok(true) => crate::store::SETTINGS_REALM.scope(realm, next.run(req)).await,
                _ => ApiErr(StatusCode::BAD_REQUEST, format!("no realm {realm:?}")).into_response(),
            }
        }
    };
    if refresh
        && response.status().is_success()
        && let Err(error) = crate::sessions::refresh_specs(&st, None).await
    {
        // The mutation already committed. Do not turn it into a failed edit
        // merely because a worker disconnected or a refresh read failed.
        tracing::warn!("refreshing session configurations after an API edit: {error:#}");
    }
    if private {
        response.headers_mut().insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    }
    response
}

/// Configuration may be edited through Settings or directly through the
/// collections behind its lists. Reads and unrelated record writes must not
/// broadcast snapshots (in particular, normal agent activity is not an edit).
fn refreshes_session_specs(method: &axum::http::Method, path: &str) -> bool {
    if !matches!(method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE") {
        return false;
    }
    if matches!(path, "/api/v1/connections/test" | "/api/v1/installs/plan" | "/api/v1/settings/channels/test")
        || path.strip_prefix("/api/v1/connections/").is_some_and(|tail| tail.ends_with("/claude-auth"))
    {
        return false;
    }
    if path.starts_with("/api/v1/settings/") {
        return true;
    }
    if method == axum::http::Method::POST && path == "/api/v1/topologies"
        || method == axum::http::Method::PUT
            && path.strip_prefix("/api/v1/topologies/").is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return true;
    }
    // Moving sessions or work between projects also changes inherited policy.
    if let Some(tail) = path.strip_prefix("/api/v1/projects/") {
        let operation = tail.split_once('/').map(|(_, op)| op).unwrap_or_default();
        if matches!(operation, "sessions" | "work" | "detach" | "merge") || operation.ends_with("/promote") {
            return true;
        }
    }
    if let Some(tail) = path.strip_prefix("/api/v1/work/")
        && (!tail.contains('/') && method == axum::http::Method::PATCH || tail.ends_with("/attach") || tail.ends_with("/detach"))
    {
        return true;
    }
    for prefix in ["/api/v1/connections", "/api/v1/memories", "/api/v1/installs", "/api/v1/realms", "/api/v1/grants"] {
        if path == prefix || path.strip_prefix(prefix).is_some_and(|tail| tail.starts_with('/')) {
            return true;
        }
    }
    if let Some(tail) = path.strip_prefix("/api/v1/collections/") {
        let name = tail.split('/').next().unwrap_or_default();
        return !tail.ends_with("/query") && (name == crate::lists::MEMORY || crate::lists::list(name).is_some());
    }
    if let Some(tail) = path.strip_prefix("/api/v1/sessions/") {
        return tail.ends_with("/labels");
    }
    // The older app lifecycle endpoints also replace instance settings.
    (path == "/api/v1/apps" && method == axum::http::Method::POST)
        || path.strip_prefix("/api/v1/apps/").is_some_and(|tail| {
            !tail.contains('/') && method == axum::http::Method::DELETE || tail.ends_with("/upgrade") && method == axum::http::Method::POST
        })
}

// --- Collections (docs/os.md §4.1) ---------------------------------------------

/// The realm a collection request is for: `?realm=` (you), the token's
/// realm, else home; it must exist.
async fn realm_for(st: &HeadState, caller: &Caller, asked: &api::InRealm) -> anyhow::Result<String> {
    let realm = caller.realm_for_new(asked.realm.as_deref())?;
    if !crate::realms::exists(st, &realm).await? {
        return Err(crate::bad_request(format!("no realm {realm:?}")));
    }
    Ok(realm)
}

/// A collection request that may reach another realm's collection through
/// a grant (`?realm=` from a realm-scoped token).
async fn reach(st: &HeadState, caller: &Caller, asked: &api::InRealm, name: &str, mode: &str) -> anyhow::Result<crate::grants::Reach> {
    match &caller.realm {
        Some(mine) => crate::grants::reach(st, mine, asked.realm.as_deref(), name, mode, &writer(caller)).await,
        None => Ok(crate::grants::Reach { realm: realm_for(st, caller, asked).await?, within: None, grant: None }),
    }
}

/// Who a write is by, for history.
fn writer(caller: &Caller) -> String {
    if let Some(a) = crate::agent_ops::actor() {
        return a;
    }
    match &caller.realm {
        _ if caller.console => crate::assistant::BY_CONSOLE.into(),
        Some(r) => format!("token:{r}"),
        None => "you".into(),
    }
}

async fn list_collections(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::Collection>>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::collections::list(&st, &realm).await?))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct AppendTargetQuery {
    /// The destination's ID or exact display name, not the calling realm.
    target: String,
}

async fn collection_append_targets(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<AppendTargetQuery>,
) -> ApiResult<Json<crate::grants::AppendTargets>> {
    let to = caller.realm.as_deref().ok_or_else(|| crate::forbidden("append target discovery requires a realm-scoped caller"))?;
    Ok(Json(crate::grants::append_targets(&st, to, &q.target, &writer(&caller)).await?))
}

async fn create_collection(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(c): Json<api::CollectionIn>,
) -> ApiResult<Json<api::Collection>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::collections::create(&st, &realm, &c, &writer(&caller), false).await?))
}

async fn get_collection(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<api::Collection>> {
    let to = reach(&st, &caller, &r, &name, "read").await?;
    Ok(Json(crate::collections::get(&st, &to.realm, &name).await?))
}

async fn update_collection(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
    Json(c): Json<api::CollectionIn>,
) -> ApiResult<Json<api::Collection>> {
    let realm = realm_for(&st, &caller, &r).await?;
    crate::collections::check_code(&crate::collections::get(&st, &realm, &name).await?)?;
    Ok(Json(crate::collections::update(&st, &realm, &name, &c).await?))
}

async fn drop_collection(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    crate::collections::check_code(&crate::collections::get(&st, &realm, &name).await?)?;
    crate::collections::drop(&st, &realm, &name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn query_records(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
    Json(mut q): Json<api::RecordQuery>,
) -> ApiResult<Json<api::RecordPage>> {
    let to = reach(&st, &caller, &r, &name, "read").await?;
    if let Some(w) = &to.within {
        crate::grants::narrow(&mut q, w);
    }
    Ok(Json(crate::collections::query(&st, &to.realm, &name, &q).await?))
}

async fn list_records(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<api::RecordPage>> {
    let to = reach(&st, &caller, &r, &name, "read").await?;
    let mut q = api::RecordQuery::default();
    if let Some(w) = &to.within {
        crate::grants::narrow(&mut q, w);
    }
    Ok(Json(crate::collections::query(&st, &to.realm, &name, &q).await?))
}

/// `?force=true`: you, writing an app's collection anyway; it asks you
/// first, as a decision (docs/apps.md §6).
#[derive(Default, serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct ForceQuery {
    #[serde(default)]
    realm: Option<String>,
    #[serde(default)]
    force: bool,
}

/// A forced write: only you, never a token; answered with the decision.
async fn forced(
    st: &HeadState,
    caller: &Caller,
    internal: bool,
    realm: &str,
    name: &str,
    id: Option<&str>,
    rec: Option<&api::RecordIn>,
) -> ApiResult<axum::response::Response> {
    use axum::response::IntoResponse;
    if caller.realm.is_some() || internal {
        return Err(crate::forbidden("only you can force a write to an app's collection").into());
    }
    let d = crate::collections::ask_force(st, realm, name, id, rec).await?;
    Ok((StatusCode::ACCEPTED, Json(serde_json::json!({"forced": "asked", "decision": d.id}))).into_response())
}

async fn create_record(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    internal: Option<Extension<crate::assistant::InternalCall>>,
    Path(name): Path<String>,
    Query(f): Query<ForceQuery>,
    Json(rec): Json<api::RecordIn>,
) -> ApiResult<axum::response::Response> {
    use axum::response::IntoResponse;
    let r = api::InRealm { realm: f.realm.clone() };
    if f.force {
        let realm = realm_for(&st, &caller, &r).await?;
        return forced(&st, &caller, internal.is_some(), &realm, &name, None, Some(&rec)).await;
    }
    let to = reach(&st, &caller, &r, &name, "append").await?;
    // Another realm's record for commons waits for your review.
    if to.realm == crate::realms::COMMONS && to.grant.is_some() {
        let d = crate::commons::propose_record(&st, caller.realm.as_deref().unwrap_or_default(), &writer(&caller), &name, &rec).await?;
        return Ok((StatusCode::ACCEPTED, Json(serde_json::json!({"proposed": true, "decision": d.id}))).into_response());
    }
    let by = match &to.grant {
        Some(g) => format!("{} grant:{g}", writer(&caller)),
        None => writer(&caller),
    };
    Ok(Json(crate::collections::put(&st, &to.realm, &name, None, &rec, &by).await?).into_response())
}

async fn get_record(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((name, id)): Path<(String, String)>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<api::Record>> {
    let to = reach(&st, &caller, &r, &name, "read").await?;
    crate::grants::check_within(&st, &to, &name, &id).await?;
    Ok(Json(crate::collections::record(&st, &to.realm, &name, &id).await?))
}

async fn put_record(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    internal: Option<Extension<crate::assistant::InternalCall>>,
    Path((name, id)): Path<(String, String)>,
    Query(f): Query<ForceQuery>,
    Json(rec): Json<api::RecordIn>,
) -> ApiResult<axum::response::Response> {
    use axum::response::IntoResponse;
    let realm = realm_for(&st, &caller, &api::InRealm { realm: f.realm.clone() }).await?;
    if f.force {
        return forced(&st, &caller, internal.is_some(), &realm, &name, Some(&id), Some(&rec)).await;
    }
    Ok(Json(crate::collections::put(&st, &realm, &name, Some(&id), &rec, &writer(&caller)).await?).into_response())
}

async fn delete_record(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    internal: Option<Extension<crate::assistant::InternalCall>>,
    Path((name, id)): Path<(String, String)>,
    Query(f): Query<ForceQuery>,
) -> ApiResult<axum::response::Response> {
    use axum::response::IntoResponse;
    let realm = realm_for(&st, &caller, &api::InRealm { realm: f.realm.clone() }).await?;
    if f.force {
        return forced(&st, &caller, internal.is_some(), &realm, &name, Some(&id), None).await;
    }
    crate::collections::delete(&st, &realm, &name, &id, &writer(&caller)).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn record_history(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((name, id)): Path<(String, String)>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::RecordChange>>> {
    let to = reach(&st, &caller, &r, &name, "read").await?;
    crate::grants::check_within(&st, &to, &name, &id).await?;
    Ok(Json(crate::collections::changes(&st, &to.realm, &name, &id).await?))
}

/// carbon6's prompts, with their defaults.
async fn list_prompts(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::PromptInfo>>> {
    Ok(Json(crate::prompts::list(&st).await?))
}

async fn put_prompt(State(st): State<Arc<HeadState>>, Path(name): Path<String>, Json(p): Json<api::PromptIn>) -> ApiResult<StatusCode> {
    crate::prompts::set(&st, &name, &p.body).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn create_realm(State(st): State<Arc<HeadState>>, Json(r): Json<api::RealmIn>) -> ApiResult<Json<api::Realm>> {
    Ok(Json(crate::realms::create(&st, &r, "you").await?))
}

async fn update_realm(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(r): Json<api::RealmIn>,
) -> ApiResult<Json<api::Realm>> {
    Ok(Json(crate::realms::update(&st, &id, &r).await?))
}

async fn delete_realm(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    crate::realms::delete(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

// --- The realm explorer (docs/explorer.md) -----------------------------------

async fn explorer_map(State(st): State<Arc<HeadState>>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::explorer::map(&st).await?))
}

/// The realm asked for, if the caller may see it.
async fn explored(st: &HeadState, caller: &Caller, id: &str) -> anyhow::Result<()> {
    if !caller.sees(id) {
        return Err(crate::forbidden(format!("this token is limited to realm {}", caller.realm.as_deref().unwrap_or(""))));
    }
    if !crate::realms::exists(st, id).await? {
        return Err(crate::not_found("no such realm"));
    }
    Ok(())
}

async fn realm_summary(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::RealmSummary>> {
    explored(&st, &caller, &id).await?;
    Ok(Json(crate::explorer::summary(&st, &id).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ActivityQuery {
    /// ms; default a day ago.
    #[serde(default)]
    since: Option<i64>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn realm_activity(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<ActivityQuery>,
) -> ApiResult<Json<Vec<api::ExRef>>> {
    explored(&st, &caller, &id).await?;
    let since = q.since.unwrap_or_else(|| c6_core::now_ms() - 86_400_000);
    Ok(Json(crate::explorer::activity(&st, &id, since, q.limit.unwrap_or(100).clamp(1, 500)).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ExListQuery {
    /// From the summary's entries: collection:<name>, series, things:<kind>, items:<kind>, facts:<status>, sessions, decisions:open, decisions:closed, triggers, list:<key>, memory, secrets, grants:in, grants:out, workers, connections.
    section: String,
    #[serde(default)]
    q: String,
}

async fn realm_list(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<ExListQuery>,
) -> ApiResult<Json<Vec<api::ExRef>>> {
    explored(&st, &caller, &id).await?;
    Ok(Json(crate::explorer::list(&st, &id, &q.section, &q.q).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ExObjectQuery {
    kind: String,
    id: String,
}

async fn realm_object(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<ExObjectQuery>,
) -> ApiResult<Json<api::ExObject>> {
    explored(&st, &caller, &id).await?;
    Ok(Json(crate::explorer::object(&st, &id, &q.kind, &q.id).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ExSearchQuery {
    q: String,
}

async fn realm_search(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<ExSearchQuery>,
) -> ApiResult<Json<Vec<api::ExGroup>>> {
    explored(&st, &caller, &id).await?;
    Ok(Json(crate::explorer::search(&st, &id, &q.q).await?))
}

async fn realm_neighborhood(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<ExObjectQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    explored(&st, &caller, &id).await?;
    Ok(Json(crate::explorer::neighborhood(&st, &id, &q.kind, &q.id).await?))
}

// --- Apps (docs/os.md §5) ----------------------------------------------------

async fn list_apps(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::AppInstall>>> {
    Ok(Json(crate::packages::apps(&st).await?))
}

/// `?realm=`: the realm to install it in (default: the one it suggests if
/// it exists, else home).
async fn plan_app(
    State(st): State<Arc<HeadState>>,
    Query(r): Query<api::InRealm>,
    Json(p): Json<serde_json::Value>,
) -> ApiResult<Json<api::AppPlan>> {
    Ok(Json(crate::packages::plan_manifest(&st, p, r.realm.as_deref().unwrap_or("")).await?))
}

async fn install_app(
    State(st): State<Arc<HeadState>>,
    Query(r): Query<api::InRealm>,
    Json(p): Json<serde_json::Value>,
) -> ApiResult<Json<api::AppInstall>> {
    Ok(Json(crate::packages::install_manifest(&st, p, r.realm.as_deref().unwrap_or("")).await?))
}

async fn upgrade_app(
    State(st): State<Arc<HeadState>>,
    Path(realm): Path<String>,
    Json(p): Json<serde_json::Value>,
) -> ApiResult<Json<api::AppInstall>> {
    Ok(Json(crate::packages::upgrade_manifest(&st, &realm, p).await?))
}

async fn remove_app(State(st): State<Arc<HeadState>>, Path(realm): Path<String>) -> ApiResult<Json<api::AppInstall>> {
    Ok(Json(crate::packages::remove_app(&st, &realm).await?))
}

// --- Packages (docs/packages.md) ---------------------------------------------

async fn list_packages(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::PackageInfo>>> {
    Ok(Json(crate::packages::list(&st).await?))
}

async fn add_package(State(st): State<Arc<HeadState>>, Json(p): Json<api::PackageIn>) -> ApiResult<Json<api::PackageInfo>> {
    Ok(Json(crate::packages::add_in(&st, p).await?))
}

async fn get_package(
    State(st): State<Arc<HeadState>>,
    Path((name, version)): Path<(String, String)>,
) -> ApiResult<Json<serde_json::Value>> {
    let (manifest, info) = crate::packages::get(&st, &name, &version).await?;
    Ok(Json(serde_json::json!({"manifest": manifest, "info": info})))
}

async fn package_file(
    State(st): State<Arc<HeadState>>,
    Path((name, version, path)): Path<(String, String, String)>,
) -> ApiResult<Response> {
    let (_, info) = crate::packages::get(&st, &name, &version).await?;
    let data = crate::packages::file(&st, &info.digest, &path).await?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], data).into_response())
}

async fn delete_package(State(st): State<Arc<HeadState>>, Path((name, version)): Path<(String, String)>) -> ApiResult<StatusCode> {
    crate::packages::delete(&st, &name, &version).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_installs(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Install>>> {
    Ok(Json(crate::packages::installs(&st).await?))
}

async fn plan_install(State(st): State<Arc<HeadState>>, Json(i): Json<api::InstallIn>) -> ApiResult<Json<api::AppPlan>> {
    Ok(Json(crate::packages::plan(&st, &i).await?))
}

async fn add_install(State(st): State<Arc<HeadState>>, Json(i): Json<api::InstallIn>) -> ApiResult<Json<api::Install>> {
    Ok(Json(crate::packages::install(&st, &i).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct UpgradeIn {
    /// A version range (an exact older version downgrades); default: the
    /// newest.
    #[serde(default)]
    version: String,
    /// A fork of its package to switch to (docs/apps.md §5.6); default:
    /// its own package.
    #[serde(default)]
    package: String,
}

async fn upgrade_install(State(st): State<Arc<HeadState>>, Path(id): Path<i64>, Json(u): Json<UpgradeIn>) -> ApiResult<Json<api::Install>> {
    Ok(Json(crate::packages::upgrade_to(&st, id, &u.package, &u.version).await?))
}

/// A settings list as a realm's sessions use it (or, `?instance=`, as an
/// app instance's sessions do): each entry with where it comes from (root,
/// the realm, or `app:<name>`), docs/apps.md §5.3.
#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct EffectiveQuery {
    #[serde(default)]
    instance: String,
}

async fn effective_list(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((realm, key)): Path<(String, String)>,
    Query(q): Query<EffectiveQuery>,
) -> ApiResult<Json<Vec<serde_json::Value>>> {
    if !caller.sees(&realm) || !crate::realms::exists(&st, &realm).await? {
        return Err(crate::not_found("no such realm").into());
    }
    if crate::lists::list(&key).is_none() {
        return Err(crate::bad_request(format!("{key} is not a settings list")).into());
    }
    let inst = Some(q.instance.as_str()).filter(|i| !i.is_empty());
    let out = crate::lists::effective_tagged(&st.store.pool, &key, &realm, inst)
        .await?
        .into_iter()
        .map(|(entry, layer)| {
            let from = match layer {
                crate::lists::Layer::Root => "root".to_owned(),
                crate::lists::Layer::Realm => "realm".to_owned(),
                crate::lists::Layer::Instance(n) => format!("app:{n}"),
            };
            serde_json::json!({"from": from, "entry": entry})
        })
        .collect();
    Ok(Json(out))
}

/// An app instance's operations (docs/apps.md §7).
async fn list_operations(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((realm, instance)): Path<(String, String)>,
) -> ApiResult<Json<Vec<api::Operation>>> {
    if !caller.sees(&realm) {
        return Err(crate::not_found("no such realm").into());
    }
    Ok(Json(crate::operations::list(&st, &realm, &instance).await?))
}

/// The accounts connected for an app's OAuth providers (docs/knowledge.md §6.2).
async fn list_accounts(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((realm, instance)): Path<(String, String)>,
) -> ApiResult<Json<Vec<api::OAuthAccount>>> {
    if caller.realm.is_some() {
        return Err(crate::forbidden("connecting accounts is yours").into());
    }
    Ok(Json(crate::providers::accounts(&st, &realm, &instance).await?))
}

/// Starts a sign-in to one of an app's providers: where to send you.
async fn connect_account(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    Path((realm, instance, provider)): Path<(String, String, String)>,
) -> ApiResult<Json<serde_json::Value>> {
    if caller.realm.is_some() {
        return Err(crate::forbidden("connecting accounts is yours").into());
    }
    Ok(Json(
        serde_json::json!({"authorize_url": crate::providers::connect(&st, &realm, &instance, &provider, page_origin(&st, &headers).as_deref()).await?}),
    ))
}

async fn remove_account(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((realm, instance, id)): Path<(String, String, String)>,
) -> ApiResult<StatusCode> {
    if caller.realm.is_some() {
        return Err(crate::forbidden("connecting accounts is yours").into());
    }
    crate::providers::remove(&st, &realm, &instance, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Calls an operation: the app does the work, and who asked is kept with it.
async fn call_operation(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((realm, instance, name)): Path<(String, String, String)>,
    Json(c): Json<api::OperationCall>,
) -> ApiResult<Json<serde_json::Value>> {
    if !caller.sees(&realm) {
        return Err(crate::not_found("no such realm").into());
    }
    Ok(Json(crate::operations::call(&st, &realm, &instance, &name, &c.input, &writer(&caller)).await?))
}

/// The values of an instance's settings (docs/apps.md §5.4).
async fn install_settings(State(st): State<Arc<HeadState>>, Path(id): Path<i64>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::packages::install_by_id(&st, id).await?.settings))
}

async fn put_install_settings(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<i64>,
    Json(v): Json<serde_json::Value>,
) -> ApiResult<Json<api::Install>> {
    Ok(Json(crate::packages::set_settings(&st, id, &v).await?))
}

async fn remove_install(State(st): State<Arc<HeadState>>, Path(id): Path<i64>) -> ApiResult<Json<api::Install>> {
    Ok(Json(crate::packages::remove(&st, id).await?))
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct ExportQuery {
    realm: String,
    /// An app instance in the realm: its package (default: the realm's own
    /// configuration).
    #[serde(default)]
    instance: String,
    /// With `instance`: as a new package of this name, forked from it.
    #[serde(default)]
    fork: String,
    /// Its records too.
    #[serde(default)]
    data: bool,
}

async fn export_app(State(st): State<Arc<HeadState>>, Query(q): Query<ExportQuery>) -> ApiResult<Json<api::AppPackage>> {
    if !q.instance.is_empty() {
        return Ok(Json(crate::apps::export_instance(&st, &q.realm, &q.instance, &q.fork, q.data).await?));
    }
    Ok(Json(crate::apps::export(&st, &q.realm, q.data).await?))
}

// --- Views (docs/os.md §4.5) -------------------------------------------------

async fn get_views_setting(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::View>>> {
    Ok(Json(crate::views::views(&st).await?))
}

async fn put_views(State(st): State<Arc<HeadState>>, Json(v): Json<Vec<api::View>>) -> ApiResult<StatusCode> {
    crate::views::check_views(&v)?;
    st.store.set_setting(crate::views::KEY, &serde_json::to_string(&v).map_err(anyhow::Error::from)?).await?;
    st.registry.bump();
    Ok(StatusCode::NO_CONTENT)
}

/// The views a realm shows (root's and its own).
async fn list_views(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::View>>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::views::effective(&st, &realm).await?))
}

async fn view_items(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(q): Query<api::ViewItemsQuery>,
) -> ApiResult<Json<Vec<api::ViewItem>>> {
    let realm = realm_for(&st, &caller, &api::InRealm { realm: q.realm.clone() }).await?;
    Ok(Json(crate::views::items(&st, &realm, &name, &q).await?))
}

async fn view_item_thumb(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((name, id)): Path<(String, String)>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<axum::response::Response> {
    use axum::response::IntoResponse;
    let realm = realm_for(&st, &caller, &r).await?;
    let data = crate::views::thumb(&st, &realm, &name, &id).await?;
    Ok(([(axum::http::header::CONTENT_TYPE, "image/jpeg"), (axum::http::header::CACHE_CONTROL, "private, max-age=3600")], data)
        .into_response())
}

async fn view_act(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
    Json(a): Json<api::ViewAct>,
) -> ApiResult<Json<serde_json::Value>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::views::act(&st, &realm, &name, &a, &writer(&caller)).await?))
}

// --- Series (docs/os.md §4.4) ------------------------------------------------

async fn list_series(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<Vec<api::Series>>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::series::list(&st, &realm).await?))
}

async fn create_series(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(s): Json<api::SeriesIn>,
) -> ApiResult<Json<api::Series>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::series::create(&st, &realm, &s, &writer(&caller)).await?))
}

async fn get_series(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<Json<api::Series>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::series::get(&st, &realm, &name).await?))
}

async fn update_series(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
    Json(s): Json<api::SeriesIn>,
) -> ApiResult<Json<api::Series>> {
    let realm = realm_for(&st, &caller, &r).await?;
    series_code(&crate::series::get(&st, &realm, &name).await?)?;
    Ok(Json(crate::series::update(&st, &realm, &name, &s).await?))
}

async fn delete_series(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
) -> ApiResult<StatusCode> {
    let realm = realm_for(&st, &caller, &r).await?;
    series_code(&crate::series::get(&st, &realm, &name).await?)?;
    crate::series::delete(&st, &realm, &name).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// An app's series changes with the app (docs/apps.md §5.5).
fn series_code(s: &api::Series) -> anyhow::Result<()> {
    if s.owner.is_empty() {
        return Ok(());
    }
    Err(crate::bad_request(format!("{} is the app {}'s: it changes when the app is upgraded", s.name, s.owner)))
}

async fn record_point(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
    Json(p): Json<api::Point>,
) -> ApiResult<Json<api::Point>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::series::record(&st, &realm, &name, &p, &writer(&caller)).await?))
}

async fn query_series(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(name): Path<String>,
    Query(r): Query<api::InRealm>,
    Json(q): Json<api::SeriesQuery>,
) -> ApiResult<Json<api::SeriesResult>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::series::query(&st, &realm, &name, &q).await?))
}

/// `?realm=`: the grants given by or to one realm.
async fn list_grants(State(st): State<Arc<HeadState>>, Query(r): Query<api::InRealm>) -> ApiResult<Json<Vec<api::Grant>>> {
    Ok(Json(crate::grants::list(&st, r.realm.as_deref().filter(|r| !r.is_empty())).await?))
}

async fn create_grant(State(st): State<Arc<HeadState>>, Json(g): Json<api::GrantIn>) -> ApiResult<Json<api::Grant>> {
    Ok(Json(crate::grants::create(&st, &g, "you", "active").await?))
}

async fn get_grant(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<api::Grant>> {
    Ok(Json(crate::grants::get(&st, &id).await?.ok_or_else(|| crate::not_found("no such grant"))?))
}

async fn revoke_grant(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    crate::grants::revoke(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn grant_uses(State(st): State<Arc<HeadState>>, Path(id): Path<String>) -> ApiResult<Json<Vec<api::GrantUse>>> {
    Ok(Json(crate::grants::uses(&st, &id).await?))
}

async fn set_worker_realms(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(r): Json<api::RealmsIn>,
) -> ApiResult<StatusCode> {
    crate::realms::set_availability(&st, "workers", &id, &r.realms).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Your labels for a worker (docs/dev-starts.md §3).
async fn set_worker_labels(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(r): Json<api::WorkerLabelsIn>,
) -> ApiResult<StatusCode> {
    let labels = crate::sessions::check_labels(&r.labels)?;
    if !st.store.set_worker_labels(&id, &labels).await? {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such worker".into()));
    }
    st.registry.bump();
    Ok(StatusCode::NO_CONTENT)
}

/// What a new session for some work starts with (docs/dev-starts.md §4).
async fn start_plan(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<api::starts::StartQuery>,
) -> ApiResult<Json<api::starts::StartPlan>> {
    Ok(Json(crate::starts::plan(&st, &caller, &q).await?))
}

async fn set_connection_realms(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<String>,
    Json(r): Json<api::RealmsIn>,
) -> ApiResult<StatusCode> {
    crate::realms::set_availability(&st, "connections", &id, &r.realms).await?;
    st.models.clear();
    Ok(StatusCode::NO_CONTENT)
}

/// The realms the caller may see.
async fn list_realms(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<Vec<api::Realm>>> {
    Ok(Json(crate::realms::list(&st, &caller).await?))
}

/// Upgrades of the head's database and, if one is connected, the memex's.
async fn get_upgrades(State(st): State<Arc<HeadState>>) -> ApiResult<Json<Vec<api::Upgrade>>> {
    let as_api = |service: &str, r: c6_core::upgrade::Report| api::Upgrade {
        service: service.to_owned(),
        database: r.database.clone(),
        at: r.at,
        from_version: r.from_version,
        to_version: r.to_version,
        backup: r.backup.clone(),
        report: r.text(),
    };
    let mut out: Vec<api::Upgrade> = st.store.upgrades().await?.into_iter().map(|r| as_api("head", r)).collect();
    if let Ok(v) = crate::memex::call(&st, "memex.upgrades", serde_json::json!({})).await {
        let memex: Vec<c6_core::upgrade::Report> = serde_json::from_value(v).unwrap_or_default();
        out.extend(memex.into_iter().map(|r| as_api("memex", r)));
    }
    out.sort_by_key(|u| std::cmp::Reverse(u.at));
    Ok(Json(out))
}

async fn get_upgrade_backups(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::UpgradeBackups>> {
    Ok(Json(api::UpgradeBackups { keep: st.store.keep_backups().await? as u32 }))
}

async fn put_upgrade_backups(State(st): State<Arc<HeadState>>, Json(b): Json<api::UpgradeBackups>) -> ApiResult<StatusCode> {
    if b.keep == 0 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "keep at least 1 (the copy the last upgrade made)".into()));
    }
    st.store.set_keep_backups(b.keep as usize).await?;
    crate::store::prune_backups(&st.data_dir, b.keep as usize);
    Ok(StatusCode::NO_CONTENT)
}

async fn get_backups(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::BackupStatus>> {
    Ok(Json(crate::backups::status(&st).await?))
}

async fn get_backup_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::BackupSettings>> {
    Ok(Json(crate::backups::settings(&st).await))
}

async fn put_backup_settings(State(st): State<Arc<HeadState>>, Json(s): Json<api::BackupSettings>) -> ApiResult<StatusCode> {
    crate::backups::put_settings(&st, s).await.map_err(|e| ApiErr(StatusCode::BAD_REQUEST, format!("{e:#}")))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn new_backup_key(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::BackupKeyPair>> {
    Ok(Json(crate::backups::new_key(&st).await?))
}

async fn put_backup_restore_key(State(st): State<Arc<HeadState>>, Json(k): Json<api::BackupRestoreKey>) -> ApiResult<StatusCode> {
    crate::backups::set_restore_key(&st, &k.key).await.map_err(|e| ApiErr(StatusCode::BAD_REQUEST, format!("{e:#}")))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn run_backups(State(st): State<Arc<HeadState>>, body: Option<Json<api::BackupRun>>) -> ApiResult<Json<api::BackupStatus>> {
    let base = body.map(|b| b.0.base).unwrap_or(false);
    Ok(Json(crate::backups::run(&st, base).await?))
}

async fn test_backups(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::BackupStatus>> {
    Ok(Json(crate::backups::test_now(&st, None).await?))
}

/// The API as OpenAPI 3.1, for code generation.
async fn get_openapi(State(st): State<Arc<HeadState>>) -> Json<serde_json::Value> {
    Json(crate::catalog::openapi(&crate::notify::api_urls(&st).await))
}

/// Runs an operation (the CLI): destructive ones need `confirmed`.
async fn call_catalog(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(c): Json<api::CatalogCall>,
) -> ApiResult<Json<serde_json::Value>> {
    let op = crate::catalog::find(&c.op).ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, format!("no operation {:?}", c.op)))?;
    if let Some(realm) = c.input.get("realm") {
        if !crate::catalog::accepts_input_realm(op) {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{} does not accept a top-level realm; see its input schema", op.name)));
        }
        if crate::catalog::realm_id(realm).is_none() {
            return Err(ApiErr(StatusCode::BAD_REQUEST, format!("{} requires a non-empty realm ID when realm is supplied", op.name)));
        }
    }
    if op.effect == crate::catalog::Effect::Destructive && !c.confirmed {
        return Err(ApiErr(StatusCode::CONFLICT, format!("{} is destructive ({}); confirm to run it", op.name, op.summary)));
    }
    Ok(Json(crate::assistant::execute_for_caller(&st, op, c.input, "you", caller).await?))
}

/// Your answers to the assistant's question (a form).
async fn answer_question(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, call_id)): Path<(String, String)>,
    Json(a): Json<api::AnswerIn>,
) -> ApiResult<StatusCode> {
    private_answer_access(&st, &caller, &id)?;
    if crate::sessions::answer_question(&st, &id, &call_id, a.values, a.cancelled).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiErr(StatusCode::CONFLICT, "the conversation is not running".into()))
    }
}

fn private_answer_access(st: &HeadState, caller: &Caller, id: &str) -> ApiResult<()> {
    if let Some(row) = st.store.incognito.get(id)
        && !(caller.human_origin(st.auth.required) && caller.sees(&row.realm))
    {
        return Err(ApiErr(StatusCode::NOT_FOUND, "no such session".into()));
    }
    Ok(())
}

// --- Work (docs/work.md) -----------------------------------------------------

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct WorkQuery {
    /// Closed work (done or dropped) instead of open.
    #[serde(default)]
    closed: bool,
}

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct WorkOfQuery {
    /// What it holds: session:<id>, request:<id>, thread:…, chat:…, decision:<id> or a URL.
    #[serde(rename = "ref")]
    reference: String,
}

async fn list_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<WorkQuery>,
) -> ApiResult<Json<Vec<api::work::WorkItem>>> {
    Ok(Json(crate::work::list(&st, &caller, q.closed).await?))
}

async fn add_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(w): Json<api::work::WorkNew>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::create(&st, &caller, &w, &crate::agent_ops::by("you")).await?))
}

async fn work_of(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<WorkOfQuery>,
) -> ApiResult<Json<Vec<api::work::WorkItem>>> {
    Ok(Json(crate::work::of(&st, &q.reference, &caller).await?))
}

async fn get_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::get(&st, &id, &caller).await?))
}

async fn patch_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(p): Json<api::work::WorkPatch>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::patch(&st, &id, &p, &caller).await?))
}

async fn attach_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(r): Json<api::work::WorkRef>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::attach(&st, &id, &r, &caller, &crate::agent_ops::by("you")).await?))
}

async fn detach_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(r): Json<api::work::WorkRef>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::detach(&st, &id, &r, &caller).await?))
}

async fn merge_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(m): Json<api::work::WorkMerge>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::merge(&st, &id, &m.from, &caller).await?))
}

async fn refresh_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    crate::work::get(&st, &id, &caller).await?;
    crate::work::refresh(&st, &id);
    Ok(StatusCode::ACCEPTED)
}

async fn seen_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::seen(&st, &id, &caller).await?))
}

async fn pickup_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(serde_json::json!({"text": crate::work::pickup(&st, &id, &caller).await?})))
}

async fn add_work_todo(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(n): Json<api::work::TodoNew>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::todo_add(&st, &id, &n, &caller).await?))
}

async fn edit_work_todo(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, todo)): Path<(String, String)>,
    Json(p): Json<api::work::TodoPatch>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::todo_edit(&st, &id, &todo, &p, &caller).await?))
}

async fn remove_work_todo(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, todo)): Path<(String, String)>,
) -> ApiResult<Json<api::work::WorkItem>> {
    Ok(Json(crate::work::todo_remove(&st, &id, &todo, &caller).await?))
}

async fn start_work_todo(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, todo)): Path<(String, String)>,
) -> ApiResult<Json<api::work::TodoStart>> {
    Ok(Json(crate::work::todo_start(&st, &id, &todo, &caller).await?))
}

async fn start_work_todos(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Query(q): Query<api::work::TodosStartQuery>,
) -> ApiResult<Json<api::work::TodoStart>> {
    let todos: Vec<String> = q.todos.split(',').map(str::trim).filter(|t| !t.is_empty()).map(str::to_owned).collect();
    Ok(Json(crate::work::todos_start(&st, &id, &todos, &caller).await?))
}

async fn work_cards(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<api::Decision>>> {
    Ok(Json(crate::work::cards(&st, &id, &caller).await?))
}

async fn work_todos_from_cards(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::work::FromCards>,
) -> ApiResult<Json<api::work::FromCardsKept>> {
    Ok(Json(api::work::FromCardsKept { todos: crate::work::from_cards(&st, &id, &req.ids, &caller).await? }))
}

/// A session the caller may see (its realm's), or not found.
async fn visible_session(st: &HeadState, caller: &Caller, id: &str) -> ApiResult<crate::store::SessionRow> {
    match st.store.session(id).await? {
        Some(s) if caller.sees(&s.realm) => Ok(s),
        _ => Err(ApiErr(StatusCode::NOT_FOUND, "no such session".into())),
    }
}

fn require_retained(session: &crate::store::SessionRow, action: &str) -> ApiResult<()> {
    if session.incognito {
        return Err(crate::forbidden(format!("Incognito sessions do not allow this action: {action}")).into());
    }
    Ok(())
}

/// Named derivatives declare their origin. A generic create or settings edit
/// without a source is not a session-copy API.
async fn check_session_source(st: &HeadState, caller: &Caller, headers: &HeaderMap, action: &str) -> ApiResult<()> {
    if let Some(source) = headers.get("x-c6-source-session") {
        let id = source.to_str().map_err(|_| crate::bad_request("Invalid source session id"))?;
        require_retained(&visible_session(st, caller, id).await?, action)?;
    }
    Ok(())
}

async fn add_session_todo(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::work::SessionTodo>,
) -> ApiResult<Json<api::work::SessionTodoAdded>> {
    require_retained(&visible_session(&st, &caller, &id).await?, "add a work to-do")?;
    let (work, title) = crate::work::session_todo(&st, &id, &req.text, "", req.quote.as_ref(), &crate::agent_ops::by("you")).await?;
    Ok(Json(api::work::SessionTodoAdded { work, title }))
}

async fn get_goal(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Option<api::SessionGoal>>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::goals::get(&st, &id).await?))
}

async fn set_goal(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::GoalSet>,
) -> ApiResult<Json<api::SessionGoal>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::goals::set(&st, &id, &req).await?))
}

async fn patch_goal(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::GoalPatch>,
) -> ApiResult<Json<api::SessionGoal>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::goals::patch(&st, &id, &req).await?))
}

async fn clear_goal(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    visible_session(&st, &caller, &id).await?;
    crate::goals::clear(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_session_updates(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Option<api::SessionUpdates>>> {
    let session = visible_session(&st, &caller, &id).await?;
    crate::status_updates::top_level(&session)?;
    Ok(Json(crate::status_updates::get(&st, &id).await?))
}

async fn set_session_updates(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::UpdatesSet>,
) -> ApiResult<Json<api::SessionUpdates>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::status_updates::set(&st, &id, req.every_minutes).await?))
}

async fn clear_session_updates(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    visible_session(&st, &caller, &id).await?;
    crate::status_updates::clear(&st, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_keep_going(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<api::SessionIdle>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::idle::get(&st, &id).await?))
}

async fn set_keep_going(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::SessionIdleSet>,
) -> ApiResult<Json<api::SessionIdle>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::idle::set(&st, &id, req.enabled).await?))
}

async fn list_followups(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<api::work::Followup>>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::followups::list(&st, &id).await?))
}

async fn add_followup(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::work::FollowupNew>,
) -> ApiResult<Json<api::work::Followup>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::followups::add(&st, &id, &req).await?))
}

async fn edit_followup(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, followup)): Path<(String, String)>,
    Json(req): Json<api::work::FollowupNew>,
) -> ApiResult<Json<api::work::Followup>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::followups::edit(&st, &id, &followup, &req.text).await?))
}

async fn remove_followup(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, followup)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    visible_session(&st, &caller, &id).await?;
    crate::followups::remove(&st, &id, &followup).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn send_followups(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(req): Json<api::work::FollowupSend>,
) -> ApiResult<Json<api::QueuedInput>> {
    visible_session(&st, &caller, &id).await?;
    Ok(Json(crate::followups::send(&st, &id, &req.ids).await?))
}

async fn followup_to_todo(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path((id, followup)): Path<(String, String)>,
) -> ApiResult<Json<api::work::SessionTodoAdded>> {
    visible_session(&st, &caller, &id).await?;
    let (work, title) = crate::followups::to_todo(&st, &id, &followup).await?;
    Ok(Json(api::work::SessionTodoAdded { work, title }))
}

async fn task_batch(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<api::work::TaskBatch>,
) -> ApiResult<Json<api::work::TaskBatchStarted>> {
    let session = crate::decisions::task_batch(&st, &req.ids, &req.how, &caller, "carbon6").await?;
    Ok(Json(api::work::TaskBatchStarted { session }))
}

async fn propose_work(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<Vec<api::work::WorkProposal>>> {
    Ok(Json(crate::work::propose(&st, &caller).await?))
}

async fn get_work_settings(State(st): State<Arc<HeadState>>) -> ApiResult<Json<api::work::WorkSettings>> {
    let raw = st.store.setting(crate::work::SETTING).await?.unwrap_or_default();
    Ok(Json(serde_json::from_str(&raw).unwrap_or_default()))
}

async fn put_work_settings(State(st): State<Arc<HeadState>>, Json(s): Json<api::work::WorkSettings>) -> ApiResult<StatusCode> {
    if s.quiet_days == 0 || s.quiet_days > 90 || s.needs_hours == 0 || s.needs_hours > 24 * 30 {
        return Err(ApiErr(StatusCode::BAD_REQUEST, "quiet days are 1 to 90, hours needing you 1 to 720".into()));
    }
    st.store.set_setting(crate::work::SETTING, &serde_json::to_string(&s).unwrap_or_default()).await?;
    Ok(StatusCode::NO_CONTENT)
}

// --- Decisions (docs/os.md §4.2) ---------------------------------------------

#[derive(schemars::JsonSchema, serde::Deserialize)]
pub(crate) struct DecisionQuery {
    /// open (default; includes due snoozes), snoozed, answered, dismissed, expired, closed, superseded or withdrawn.
    #[serde(default)]
    state: String,
}

async fn list_decisions(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<DecisionQuery>,
) -> ApiResult<Json<Vec<api::Decision>>> {
    Ok(Json(crate::decisions::list(&st, &q.state, &caller).await?))
}

async fn add_decision(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Query(r): Query<api::InRealm>,
    Json(d): Json<api::DecisionIn>,
) -> ApiResult<Json<api::Decision>> {
    let realm = realm_for(&st, &caller, &r).await?;
    Ok(Json(crate::decisions::open(&st, &d, &realm, "").await?))
}

async fn count_decisions(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(serde_json::json!({
        "open": crate::decisions::open_count(&st, &caller).await?,
        "review": crate::decisions::review_count(&st, &caller).await?,
    })))
}

async fn decision_stats(State(st): State<Arc<HeadState>>, Extension(caller): Extension<Caller>) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::decisions::stats(&st, &caller).await?))
}

async fn decision_backfill_status(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::decision_backfill::status(&st, &caller).await?))
}

async fn start_decision_backfill(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<serde_json::Value>> {
    Ok(Json(crate::decision_backfill::start(st.clone(), &caller).await?))
}

async fn review_decisions(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<crate::decisions::ReviewBatch>,
) -> ApiResult<Json<Vec<api::Decision>>> {
    Ok(Json(crate::decisions::review_recommended(&st, &req, &caller).await?))
}

async fn close_stale_decisions(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<crate::decisions::DecisionBatch>,
) -> ApiResult<Json<Vec<api::Decision>>> {
    Ok(Json(crate::decisions::close_stale(&st, &req.ids, &caller).await?))
}

async fn get_decision(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<i64>,
) -> ApiResult<Json<api::Decision>> {
    let decision = crate::decisions::get(&st, id)
        .await?
        .filter(|d| !crate::decisions::is_live(id) || (caller.human_origin(st.auth.required) && caller.sees(&d.realm)));
    Ok(Json(decision.ok_or_else(|| ApiErr(StatusCode::NOT_FOUND, "no such decision".into()))?))
}

async fn edit_decision(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<i64>,
    Json(e): Json<api::DecisionEdit>,
) -> ApiResult<Json<api::Decision>> {
    Ok(Json(crate::decisions::edit(&st, id, &e).await?))
}

async fn answer_decision(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<i64>,
    Json(a): Json<api::DecisionAnswer>,
) -> ApiResult<Json<api::Decision>> {
    // Realm scope is not an auth origin: browsers can be in a realm,
    // while root API tokens have no realm. Auth supplies names, not secrets.
    let is_contract: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM decisions WHERE id = ? AND (ref LIKE 'contract:%' OR ref LIKE 'line:%'))")
            .bind(id)
            .fetch_one(&st.store.pool)
            .await
            .map_err(anyhow::Error::from)?;
    if is_contract && !caller.human_origin(st.auth.required) {
        return Err(crate::forbidden("only the user may accept project policy or stage approvals").into());
    }
    let via = match caller.api_token_name.as_deref() {
        Some(name) => {
            let name = name.trim();
            if !name.is_empty() && name.chars().count() <= 80 && !name.chars().any(char::is_control) { name } else { "an API token" }
        }
        None => "carbon6",
    };
    Ok(Json(crate::decisions::answer_as(&st, id, &a, via, Some(&caller)).await?))
}

/// Starts a session that helps you settle the decision.
async fn decision_session(State(st): State<Arc<HeadState>>, Path(id): Path<i64>) -> ApiResult<Json<api::Session>> {
    Ok(Json(crate::decisions::start_session(&st, id).await?))
}

// Like the card's get/answer routes, these are checked for exact decision
// realm ownership by realms::admit in the authentication middleware.
async fn decision_discussion(State(st): State<Arc<HeadState>>, Path(id): Path<i64>) -> ApiResult<Json<api::DecisionDiscussion>> {
    Ok(Json(crate::card_chat::get(&st, id).await?))
}

async fn discuss_decision(
    State(st): State<Arc<HeadState>>,
    Path(id): Path<i64>,
    Json(req): Json<api::DecisionDiscuss>,
) -> ApiResult<Json<api::DecisionDiscussion>> {
    Ok(Json(crate::card_chat::discuss(&st, id, &req).await?))
}

async fn decision_discussion_session(
    State(st): State<Arc<HeadState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<i64>,
    Json(req): Json<api::DecisionDiscuss>,
) -> ApiResult<Json<api::Session>> {
    Ok(Json(crate::card_chat::ask_session(&st, id, req, &caller).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn claude_auth_routes_report_and_reset_only_one_connection_without_credentials() {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;

        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let app = router(head.state.clone());
        let pool = &head.state.store.pool;
        sqlx::query(
            "INSERT INTO connections (id, name, kind, base_url, created_at) VALUES ('other', 'Other fixture', 'claude_code', '', 0)",
        )
        .execute(pool)
        .await
        .unwrap();
        for id in ["cc", "other"] {
            sqlx::query(
                "INSERT INTO claude_code_auth_failures \
                 (connection_id, credential_revision, worker, os_user, rejected_at_ms) VALUES (?, ?, '', '', 42)",
            )
            .bind(id)
            .bind(crate::sessions::claude_credential_revision(None))
            .execute(pool)
            .await
            .unwrap();
        }
        let call = |method, id, realm_scoped| {
            let app = app.clone();
            async move {
                let mut req =
                    Request::builder().method(method).uri(format!("/api/v1/connections/{id}/claude-auth")).body(Body::empty()).unwrap();
                if realm_scoped {
                    req.extensions_mut().insert(crate::assistant::InternalCall { caller: Caller::in_realm("home") });
                }
                let res = app.oneshot(req).await.unwrap();
                (res.status(), to_bytes(res.into_body(), 1024).await.unwrap())
            }
        };
        for method in ["GET", "POST"] {
            assert_eq!(call(method, "cc", true).await.0, StatusCode::FORBIDDEN);
            assert_eq!(call(method, "api", false).await.0, StatusCode::NOT_FOUND);
        }
        let (status, body) = call("GET", "cc", false).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"true");
        let (status, body) = call("POST", "cc", false).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(body.is_empty());
        assert_eq!(call("GET", "cc", false).await.1.as_ref(), b"false");
        assert_eq!(call("GET", "other", false).await.1.as_ref(), b"true");
    }

    #[tokio::test]
    async fn claude_code_oauth_token_is_write_only_and_can_be_rotated_or_cleared() {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;

        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let app = router(st.clone());
        let first = format!("{CLAUDE_CODE_OAUTH_PREFIX}fixture_only_first_not_a_credential");
        let second = format!("{CLAUDE_CODE_OAUTH_PREFIX}fixture_only_second_not_a_credential");
        let malformed = format!("{first}\n");
        let path = "/api/v1/connections";

        let call = |method: &'static str, uri: String, body: serde_json::Value| {
            let app = app.clone();
            let first = &first;
            let second = &second;
            async move {
                let req = Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap();
                let res = app.oneshot(req).await.unwrap();
                let status = res.status();
                let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
                let text = std::str::from_utf8(&body).unwrap();
                assert!(!text.contains(first.as_str()) && !text.contains(second.as_str()), "response exposed a submitted token");
                let body: serde_json::Value = serde_json::from_str(text).unwrap_or_default();
                (status, body)
            }
        };

        for (kind, bad) in [("claude_code", malformed.as_str()), ("openai_compat", first.as_str())] {
            let (status, _) = call(
                "POST",
                path.into(),
                json!({"name": "Invalid fixture", "kind": kind, "base_url": "http://example.test", "oauth_token": bad}),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
        let (status, created) = call("POST", path.into(), json!({"name": "Fixture", "kind": "claude_code", "oauth_token": first})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(created["has_oauth_token"], true);
        assert_eq!(created["has_api_key"], false);
        assert!(created.get("oauth_token").is_none());
        let id = created["id"].as_str().unwrap();
        let one = format!("{path}/{id}");
        let encrypted = st.store.claude_code_oauth_token(id).await.unwrap().unwrap();
        assert!(!encrypted.windows(first.len()).any(|w| w == first.as_bytes()));
        assert!(st.secrets.decrypt(&encrypted).unwrap() == first);

        let (status, listed) = call("GET", path.into(), serde_json::Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        let listed = listed.as_array().unwrap().iter().find(|c| c["id"] == id).unwrap();
        assert_eq!(listed["has_oauth_token"], true);
        assert!(listed.get("oauth_token").is_none());

        let (status, _) = call("PATCH", format!("{path}/api"), json!({"oauth_token": ""})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = call("PATCH", one.clone(), json!({"name": "Must not change", "oauth_token": malformed})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(st.store.connection(id).await.unwrap().unwrap().name, "Fixture");
        for patch in [json!({"name": "Renamed fixture"}), json!({"oauth_token": null})] {
            let (status, updated) = call("PATCH", one.clone(), patch).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(updated["has_oauth_token"], true);
            assert!(updated.get("oauth_token").is_none());
            assert!(st.store.claude_code_oauth_token(id).await.unwrap().as_ref() == Some(&encrypted));
        }

        let (status, updated) = call("PATCH", one.clone(), json!({"oauth_token": second})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(updated["has_oauth_token"], true);
        let replaced = st.store.claude_code_oauth_token(id).await.unwrap().unwrap();
        assert!(st.secrets.decrypt(&replaced).unwrap() == second);
        let (status, cleared) = call("PATCH", one.clone(), json!({"oauth_token": ""})).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!cleared["has_oauth_token"].as_bool().unwrap_or(false));
        assert!(st.store.claude_code_oauth_token(id).await.unwrap().is_none());
        let (status, listed) = call("GET", path.into(), serde_json::Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        let listed = listed.as_array().unwrap().iter().find(|c| c["id"] == id).unwrap();
        assert!(!listed["has_oauth_token"].as_bool().unwrap_or(false));

        assert_eq!(call("PATCH", one.clone(), json!({"oauth_token": first})).await.0, StatusCode::OK);
        assert_eq!(call("DELETE", one, serde_json::Value::Null).await.0, StatusCode::NO_CONTENT);
        assert!(!st.store.has_claude_code_oauth_token(id).await.unwrap(), "deleting a connection must remove its ciphertext");
    }

    #[tokio::test]
    async fn session_list_groups_use_stable_values_and_readable_titles() {
        use c6_proto::{CreateSession, SessionCommand, session_command};
        use prost::Message as _;

        let (_dir, head, _mock, work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let pool = &st.store.pool;
        sqlx::query("UPDATE connections SET name = 'Fixture connection' WHERE id = 'cc'").execute(pool).await.unwrap();
        sqlx::query(r#"UPDATE sessions SET labels = '["template:review-kit"]' WHERE id = 'session'"#).execute(pool).await.unwrap();
        sqlx::query(
            "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm) \
             VALUES ('quick', '', 'Quick', '', '', '', 'starting', 1, 1, 'home')",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO records (id, realm, collection, fields, created_by, updated_by, created_at, updated_at) \
             VALUES ('project-id', 'home', 'projects', ?, 'you', 'you', 1, 1)",
        )
        .bind(json!({"title": "Fixture project", "sessions": [{"session": "quick"}]}).to_string())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("UPDATE records SET fields = json_set(fields, '$.project', 'project-id') WHERE id = ?")
            .bind(&work)
            .execute(pool)
            .await
            .unwrap();
        let lead = json!({"name": "lead", "count": 1, "prompt": "", "capabilities": {}});
        let topology = json!({"id": "topology-id", "name": "Review", "kind": "", "playbook": "", "roles": [&lead]});
        let create = SessionCommand {
            session_id: "session".into(),
            kind: Some(session_command::Kind::Create(CreateSession {
                topology_json: Some(topology.to_string()),
                topology_role_json: Some(lead.to_string()),
                ..Default::default()
            })),
            ..Default::default()
        };
        sqlx::query("INSERT INTO commands (id, session_id, worker_id, data, created_at, state) VALUES ('create-fixture', 'session', '', ?, 1, 'done')")
            .bind(create.encode_to_vec())
            .execute(pool)
            .await
            .unwrap();

        let list = sessions_snapshot(st, &Caller::in_realm("home")).await.unwrap();
        let groups = &list.iter().find(|s| s.id == "session").unwrap().grouping;
        for (key, value, title) in [
            ("work", work.as_str(), "Fix the pager"),
            ("project", "project-id", "Fixture project"),
            ("topology", "topology-id\u{1e}lead", "Review · lead"),
            ("role", "lead", "lead"),
            ("template", "review-kit", "review-kit"),
            ("connection", "cc", "Fixture connection"),
            ("model", "opus", "opus"),
            ("realm", "home", "Home"),
        ] {
            assert_eq!(groups[key], api::SessionGroup { value: value.into(), title: title.into() }, "{key}");
        }
        let quick = &list.iter().find(|s| s.id == "quick").unwrap().grouping;
        assert_eq!(quick["project"], groups["project"]);
        assert!(!quick.contains_key("work"));
        assert!(!quick.contains_key("topology"));

        // Non-list/older responses omit grouping and still deserialize.
        let detail = crate::convert::session(&st.store.session("session").await.unwrap().unwrap(), None);
        let encoded = serde_json::to_value(detail).unwrap();
        assert!(encoded.get("grouping").is_none());
        assert!(serde_json::from_value::<api::Session>(encoded).unwrap().grouping.is_empty());
    }

    #[tokio::test]
    async fn topology_pin_route_uses_json_booleans_and_only_accepts_human_writes() {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;

        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let app = router(head.state.clone());
        let request = |method, body| {
            Request::builder()
                .method(method)
                .uri("/api/v1/sessions/session/topology-pin")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-c6-realm", "home")
                .body(Body::from(body))
                .unwrap()
        };

        let read = app.clone().oneshot(request("GET", "")).await.unwrap();
        assert_eq!(read.status(), StatusCode::OK);
        assert_eq!(to_bytes(read.into_body(), 10).await.unwrap().as_ref(), b"false");

        let wrong_shape = app.clone().oneshot(request("PUT", r#"{"pinned":true}"#)).await.unwrap();
        assert_eq!(wrong_shape.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let plain = app.clone().oneshot(request("PUT", "true")).await.unwrap();
        assert_eq!(plain.status(), StatusCode::BAD_REQUEST, "a plain session has no revision to pin");

        let mut agent = request("PUT", "true");
        agent.extensions_mut().insert(crate::assistant::InternalCall { caller: Caller { console: true, ..Caller::in_realm("home") } });
        let denied = app.clone().oneshot(agent).await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);

        let mut other_realm = request("GET", "");
        other_realm.extensions_mut().insert(crate::assistant::InternalCall { caller: Caller::in_realm("other") });
        let hidden = app.oneshot(other_realm).await.unwrap();
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn conversation_list_and_running_count_exclude_children_without_hiding_the_threads() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ?, status = 'running' WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        for (id, call, fork) in [("task-child", Some("call"), None), ("side-child", None, Some(1_i64))] {
            sqlx::query("INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, parent_id, parent_call_id, fork_seq, root_id) \
                SELECT ?1, worker_id, ?1, cwd, connection_id, model, status, 1, 1, realm, id, ?2, ?3, id FROM sessions WHERE id = 'session'")
                .bind(id).bind(call).bind(fork).execute(&st.store.pool).await.unwrap();
        }
        let views = sessions_snapshot(st, &Caller::in_realm("home")).await.unwrap();
        let worker_views: Vec<_> = views.iter().filter(|s| s.worker_id == worker.0).collect();
        assert_eq!(worker_views.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(), ["session"]);
        assert_eq!(crate::activity::counts(st).await.unwrap()["sessions"], 1);
        let Json(children) = session_children(State(st.clone()), Path("session".into()), Query(ChildrenQuery { tree: "1".into() }))
            .await
            .unwrap_or_else(|e| panic!("children response {}: {}", e.0, e.1));
        let ids: std::collections::BTreeSet<_> = children.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, std::collections::BTreeSet::from(["side-child", "task-child"]));
        let mut from = st.store.session("session").await.unwrap().unwrap();
        from.id = "synthetic-caller".into();
        let listed = crate::sessions::sessions_for(st, &from, &serde_json::json!({})).await.unwrap();
        let listed = listed["sessions"].as_array().unwrap();
        assert!(listed.iter().all(|r| r["id"] != "task-child"));
        let side = listed.iter().find(|r| r["id"] == "side-child").unwrap();
        assert_eq!(side["side_chat_of"]["id"], "session");
    }

    #[tokio::test]
    async fn archived_conversation_refuses_outsiders_and_reports_same_tree_continuation() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let worker = WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ? WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        for (id, parent) in [("task-child", Some("session")), ("outside", None)] {
            sqlx::query("INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm, parent_id, parent_call_id) \
                SELECT ?1, worker_id, ?1, cwd, connection_id, model, status, 1, 1, realm, ?2, CASE WHEN ?2 IS NULL THEN NULL ELSE 'call' END \
                FROM sessions WHERE id = 'session'")
                .bind(id).bind(parent).execute(&st.store.pool).await.unwrap();
        }
        let direct_child_archive = update_session(
            State(st.clone()),
            Extension(Caller::in_realm("home")),
            Path("task-child".into()),
            Json(UpdateSession { title: None, archived: Some(true), archive_docs: vec![] }),
        )
        .await;
        assert!(direct_child_archive.is_err());
        st.store.set_archived("session", true).await.unwrap();
        let req = api::SendMessage { text: "continue".into(), ..Default::default() };
        assert!(crate::sessions::send_input(st, "session", &req).await.unwrap_err().to_string().contains("archived"));
        let denied = crate::fabric::handle(
            st,
            worker,
            "session.message",
            serde_json::json!({"session_id": "outside", "to": "session", "message": "continue"}),
        )
        .await;
        assert!(denied.unwrap_err().to_string().contains("archived"));
        assert!(st.store.session("session").await.unwrap().unwrap().archived != 0);
        let continued = crate::fabric::handle(
            st,
            worker,
            "session.subagent_continue",
            serde_json::json!({"session_id": "session", "to": "task-child"}),
        )
        .await
        .unwrap();
        assert_eq!(continued["note"], "unarchived to continue");
        assert_eq!(st.store.session("session").await.unwrap().unwrap().archived, 0);
        assert_eq!(st.store.session("task-child").await.unwrap().unwrap().archived, 0);
    }

    #[tokio::test]
    async fn machine_build_routes_authorize_and_forward_worker_operations() {
        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            auth: false,
            ..Default::default()
        })
        .await
        .unwrap();
        let worker = WorkerId::new();
        head.state
            .store
            .insert_worker(
                &crate::store::NewWorker {
                    id: worker,
                    name: "build worker",
                    hostname: "build-host",
                    os: "linux",
                    arch: "aarch64",
                    version: "test",
                    cert_serial: "test",
                },
                "test-secret-hash",
                0,
            )
            .await
            .unwrap();
        let (tx, mut rx) = crate::registry::HeadTx::new();
        let connection = head.state.registry.attach(worker, 0, tx, vec![], "worker").await;
        let config =
            json!({"enabled": false, "directory": null, "max_bytes": null, "rust": true, "c_cpp": false, "archived_grace_days": 3});
        let removal = json!({"path": "/work/repo/target", "incremental_only": true, "confirmed": true});
        let client = reqwest::Client::new();
        let base = format!("http://{}/api/v1/machines", head.ui_addrs[0]);
        for (method, suffix, params, rpc_method) in [
            (reqwest::Method::GET, "compile_cache", json!({}), "machine.compile_cache.status"),
            (reqwest::Method::PUT, "compile_cache", config, "machine.compile_cache.configure"),
            (reqwest::Method::POST, "build_folders/remove", removal, "machine.build_folders.remove"),
        ] {
            for id in ["head".to_owned(), WorkerId::new().to_string(), worker.to_string()] {
                let response = client
                    .request(method.clone(), format!("{base}/{id}/{suffix}"))
                    .header("x-c6-realm", "home")
                    .json(&params)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::FORBIDDEN);
            }
            let response = client.request(method.clone(), format!("{base}/head/{suffix}")).json(&params).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert!(response.text().await.unwrap().contains("unsupported on the head"));
            let response =
                client.request(method.clone(), format!("{base}/{}/{suffix}", WorkerId::new())).json(&params).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            let expected_result = json!({"forwarded": rpc_method});
            let responder = async {
                let message = rx.recv().await.unwrap().unwrap();
                let Some(c6_proto::head_msg::Msg::RpcRequest(request)) = message.msg else { panic!("expected worker RPC") };
                assert_eq!(request.method, rpc_method);
                assert_eq!(serde_json::from_slice::<serde_json::Value>(&request.params_json).unwrap(), params);
                connection.rpc_response(c6_proto::RpcResponse {
                    id: request.id,
                    result_json: serde_json::to_vec(&expected_result).unwrap(),
                    error: String::new(),
                });
            };
            let request = client.request(method, format!("{base}/{worker}/{suffix}")).json(&params).send();
            let (response, ()) = c6_testkit::within("machine build RPC forwarding", async { tokio::join!(request, responder) }).await;
            let response = response.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.json::<serde_json::Value>().await.unwrap(), expected_result);
        }
        let response = client
            .post(format!("{base}/{worker}/build_folders/remove"))
            .json(&json!({"path": "/work/repo/target", "incremental_only": false, "confirmed": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(rx.try_recv().is_err(), "unconfirmed removal must not reach the worker");
        for (method, suffix) in [
            (reqwest::Method::GET, "build_slots"),
            (reqwest::Method::PUT, "build_slots"),
            (reqwest::Method::POST, "build_slots/reset_estimate"),
        ] {
            let response = client.request(method, format!("{base}/{worker}/{suffix}")).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
        }
        assert!(rx.try_recv().is_err(), "retired build scheduling routes must not reach the worker");
        let error = crate::agent_ops::ACTOR
            .scope("session:test".into(), machine_console_worker(&head.state, &Caller::root(), &worker.to_string()))
            .await
            .err()
            .unwrap();
        assert_eq!(error.0, StatusCode::FORBIDDEN);
        drop(connection);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn disk_recovery_settings_validate_delays_and_allow_disabled_warning_thresholds() {
        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        sqlx::query("UPDATE sessions SET worker_id = ? WHERE id = 'session'")
            .bind(WorkerId::new().to_string())
            .execute(head.state.store.pool())
            .await
            .unwrap();
        for (initial, max, percent) in [(0, 300, 10), (3601, 3601, 10), (5, 4, 10), (5, 86401, 10), (5, 300, 101)] {
            let limits = api::SubagentLimits {
                disk_recovery_initial_seconds: initial,
                disk_recovery_max_seconds: max,
                disk_warning_percent: percent,
                ..Default::default()
            };
            assert!(matches!(put_subagent_limits(State(head.state.clone()), Json(limits)).await, Err(ApiErr(StatusCode::BAD_REQUEST, _))));
        }
        let limits = api::SubagentLimits { disk_warning_percent: 0, disk_warning_bytes: 0, ..Default::default() };
        assert!(matches!(put_subagent_limits(State(head.state.clone()), Json(limits)).await, Ok(StatusCode::NO_CONTENT)));
        let saved = crate::sessions::subagent_limits(&head.state, Some("home")).await.unwrap();
        assert_eq!(saved.disk_warning_percent, 0);
        assert_eq!(saved.disk_warning_bytes, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn session_notice_stream_replays_recovery_and_pending_holds_before_sync() {
        use c6_proto::{NoticeQueued, SessionEvent, SessionEventBatch, UserMessage, session_event::Kind};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpStream;

        // A minimal client for the real HTTP upgrade and unmasked server text
        // frames; no client frames or extra WebSocket dependency are needed.
        async fn connect(addr: std::net::SocketAddr, query: &str) -> BufReader<TcpStream> {
            c6_testkit::within("the session WebSocket upgrade", async {
                let mut socket = BufReader::new(TcpStream::connect(addr).await.unwrap());
                let request = format!(
                    "GET /api/v1/sessions/session/stream?{query} HTTP/1.1\r\nHost: {addr}\r\nConnection: upgrade\r\n\
                     Upgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
                );
                socket.write_all(request.as_bytes()).await.unwrap();
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert!(line.starts_with("HTTP/1.1 101"), "WebSocket upgrade failed: {line:?}");
                loop {
                    line.clear();
                    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0, "truncated upgrade response");
                    if line == "\r\n" {
                        return socket;
                    }
                }
            })
            .await
        }

        async fn read(socket: &mut BufReader<TcpStream>) -> api::StreamMsg {
            c6_testkit::within("the next session WebSocket frame", async {
                assert_eq!(socket.read_u8().await.unwrap(), 0x81, "expected a final text frame");
                let size = socket.read_u8().await.unwrap();
                assert_eq!(size & 0x80, 0, "server frames are unmasked");
                let size = match size {
                    126 => u64::from(socket.read_u16().await.unwrap()),
                    127 => socket.read_u64().await.unwrap(),
                    size => u64::from(size),
                };
                assert!(size < 64 * 1024, "unexpectedly large test frame: {size}");
                let mut text = vec![0; size as usize];
                socket.read_exact(&mut text).await.unwrap();
                serde_json::from_slice(&text).unwrap()
            })
            .await
        }

        fn assert_notice(msg: api::StreamMsg, expected_seq: u64, expected_hold: api::NoticeHoldReason) {
            let api::StreamMsg::Notices { notices } = msg else { panic!("expected a notice snapshot, got {msg:?}") };
            let [notice] = notices.as_slice() else { panic!("expected one pending notice, got {notices:?}") };
            assert_eq!((notice.seq, notice.ts), (expected_seq, 10), "latest sequence, original grace timestamp");
            let api::EventKind::NoticeQueued { command_id, hold, .. } = &notice.kind else { panic!("not a queued notice: {notice:?}") };
            assert_eq!((command_id.as_str(), *hold), ("notice", expected_hold));
        }

        let (_dir, head, _mock, _work) = crate::work::tests::routing_fixture().await;
        let st = &head.state;
        let addr = head.ui_addrs[0];
        let worker = WorkerId::new();
        sqlx::query("UPDATE sessions SET worker_id = ? WHERE id = 'session'")
            .bind(worker.to_string())
            .execute(&st.store.pool)
            .await
            .unwrap();
        let session = st.store.session("session").await.unwrap().unwrap();
        let queued = |seq, ts_ms, reason: &str| SessionEvent {
            seq,
            ts_ms,
            kind: Some(Kind::NoticeQueued(NoticeQueued { command_id: "notice".into(), reason: reason.into(), ..Default::default() })),
        };
        let user = |seq, command: &str| SessionEvent {
            seq,
            ts_ms: (seq as i64) * 10,
            kind: Some(Kind::User(UserMessage { command_id: command.into(), ..Default::default() })),
        };
        let ingest =
            |events| crate::sessions::ingest(st, worker, SessionEventBatch { session_id: "session".into(), ownership_epoch: 0, events });
        assert_eq!(ingest(vec![queued(1, 10, "waiting for group audits"), user(2, "other")]).await.unwrap(), Some(2));
        let incident = uuid::Uuid::now_v7().to_string();
        let mut recovery = json!({"ownership_epoch": 0, "incident": incident, "reason": "journal unavailable"});
        crate::sessions::report_recovery(st, worker, &session, &recovery).await.unwrap();

        let mut socket = connect(addr, "tail=1").await;
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Queue { .. }));
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Window { from: 2 }));
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Event { event } if event.seq == 2));
        let running_recovery = |msg| {
            assert!(matches!(msg, api::StreamMsg::Recovery { status: Some(status) } if status.incident == incident));
        };
        running_recovery(read(&mut socket).await);
        assert_notice(read(&mut socket).await, 1, api::NoticeHoldReason::Group);
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Synced));

        // The head runs on this single-threaded runtime. Without yielding,
        // overflow its 1024-slot broadcast before the socket task can drain it.
        for _ in 0..2048 {
            st.hub.publish("session", api::StreamMsg::Activity { running: false, status: String::new() });
        }
        running_recovery(read(&mut socket).await);
        assert_notice(read(&mut socket).await, 1, api::NoticeHoldReason::Group);
        drop(socket);

        // Clear recovery and update the hold while disconnected. Reconnect
        // using the last transcript sequence, not the pre-window notice's seq.
        recovery["reason"] = serde_json::Value::Null;
        crate::sessions::report_recovery(st, worker, &session, &recovery).await.unwrap();
        assert_eq!(ingest(vec![queued(3, 30, "paused: spending limit")]).await.unwrap(), Some(3));
        let mut socket = connect(addr, "after=2").await;
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Queue { .. }));
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Event { event } if event.seq == 3));
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Recovery { status: None }));
        assert_notice(read(&mut socket).await, 3, api::NoticeHoldReason::NeedsYou);
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Synced));

        assert_eq!(ingest(vec![user(4, "notice")]).await.unwrap(), Some(4));
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Event { event } if event.seq == 4));
        assert!(matches!(read(&mut socket).await, api::StreamMsg::Notices { notices } if notices.is_empty()));
        drop(socket);
        head.shutdown().await.unwrap();
    }

    #[test]
    fn attachment_download_headers_are_safe_and_only_raster_images_inline() {
        for (mime, expected_mime, inline) in [
            ("image/png", "image/png", true),
            ("Image/JPEG", "Image/JPEG", true),
            ("image/gif", "image/gif", true),
            ("image/webp", "image/webp", true),
            ("image/svg+xml", "image/svg+xml", false),
            ("text/html; charset=UTF-8", "text/html; charset=UTF-8", false),
            ("application/pdf", "application/pdf", false),
            ("", "application/octet-stream", false),
            ("invalid-type", "application/octet-stream", false),
            ("image/png\r\nx-injected: yes", "application/octet-stream", false),
        ] {
            let response = attachment_response(c6_proto::Attachment {
                name: "../folder\\Résumé \"100%\"\r\n.txt".into(),
                mime: mime.into(),
                data: vec![0, 128, 255],
            });
            let headers = response.headers();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(headers[header::CONTENT_TYPE], expected_mime);
            assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
            assert!(headers[header::CONTENT_SECURITY_POLICY].to_str().unwrap().starts_with("sandbox;"));
            assert!(!headers.contains_key("x-injected"));
            let kind = if inline { "inline" } else { "attachment" };
            assert_eq!(
                headers[header::CONTENT_DISPOSITION],
                format!("{kind}; filename=\"R_sum_ _100____.txt\"; filename*=UTF-8''R%C3%A9sum%C3%A9%20%22100%25%22__.txt")
            );
        }
    }

    #[test]
    fn download_mime_only_uses_allowlisted_filename_extensions() {
        for (name, mime) in [
            ("image.PNG", "image/png"),
            ("image.jpg", "image/jpeg"),
            ("image.JPEG", "image/jpeg"),
            ("image.gif", "image/gif"),
            ("image.WebP", "image/webp"),
            ("image.avif", "image/avif"),
            ("image.svg", "image/svg+xml"),
            ("report.PDF", "application/pdf"),
            ("table.csv", "text/csv"),
            ("table.tsv", "text/tab-separated-values"),
            ("data.json", "application/json"),
            ("README.md", "text/markdown"),
            ("README.Markdown", "text/markdown"),
            ("notes.txt", "text/plain"),
            ("main.RS", "text/plain"),
            ("script.js", "text/plain"),
            ("page.HTML", "application/octet-stream"),
            ("image.png.htm", "application/octet-stream"),
            ("page.xhtml", "application/octet-stream"),
            ("blob.bin", "application/octet-stream"),
            ("no_extension", "application/octet-stream"),
            (".png", "application/octet-stream"),
            ("image.png?fake=query", "application/octet-stream"),
        ] {
            assert_eq!(download_mime(name), mime, "{name}");
        }
    }

    #[tokio::test]
    async fn worker_fs_download_serves_binary_to_a_browser_in_the_workers_realm() {
        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        let st = &head.state;
        crate::realms::create(st, &api::RealmIn { id: "lab".into(), name: "Lab".into(), ..Default::default() }, "you").await.unwrap();
        let worker = WorkerId::new();
        sqlx::query(
            "INSERT INTO workers (id, name, hostname, os, arch, version, cert_serial, enrolled_at, realms) \
             VALUES (?, 'Download', 'test', '', '', '', 'test', 0, '[\"home\"]')",
        )
        .bind(worker.to_string())
        .execute(&st.store.pool)
        .await
        .unwrap();
        let (tx, mut requests) = crate::registry::HeadTx::new();
        let conn = st.registry.attach(worker, now_ms(), tx, vec![], "worker").await;
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();
        let url = format!("http://{}/api/v1", head.ui_addrs[0]);
        let link = st.store.create_login_link().await.unwrap();
        let login = http.post(format!("{url}/auth/link")).json(&json!({"token": link})).send().await.unwrap();
        assert_eq!(login.status(), StatusCode::NO_CONTENT);
        let cookie = login.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap();
        let download = format!("{url}/workers/{worker}/fs/download");
        let file = "~/report # ü\".bin";
        let get = |path, realm| http.get(&download).query(&[("path", path), ("c6_realm", realm)]);

        assert_eq!(get(file, "home").send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let denied = get(file, "lab").header("cookie", cookie).send().await.unwrap();
        assert_eq!(denied.status(), StatusCode::NOT_FOUND);
        assert_eq!(denied.json::<serde_json::Value>().await.unwrap()["error"], "no such worker");
        let token = st.store.create_api_token("lab", Some("lab")).await.unwrap().token.unwrap();
        assert_eq!(get(file, "home").bearer_auth(token).send().await.unwrap().status(), StatusCode::NOT_FOUND);
        assert!(requests.try_recv().is_err(), "denied requests must not reach the worker");

        let bytes = [0, 255, 128, 1];
        for (path, mime) in [
            (file, "application/octet-stream"),
            ("~/image.PNG", "image/png"),
            ("~/report.pdf", "application/pdf"),
            ("~/image.svg", "image/svg+xml"),
            ("~/page.html", "application/octet-stream"),
        ] {
            let reply = async {
                use c6_proto::head_msg::Msg;
                let request = tokio::time::timeout(Duration::from_secs(5), requests.recv()).await.unwrap().unwrap().unwrap();
                let Some(Msg::RpcRequest(request)) = request.msg else { panic!("expected a worker RPC") };
                assert_eq!(request.method, "fs.read_file");
                let params: serde_json::Value = serde_json::from_slice(&request.params_json).unwrap();
                assert_eq!(params["path"], path);
                use base64::Engine;
                conn.rpc_response(c6_proto::RpcResponse {
                    id: request.id,
                    result_json: serde_json::to_vec(&json!({"data": base64::engine::general_purpose::STANDARD.encode(bytes)})).unwrap(),
                    error: String::new(),
                });
            };
            let (response, ()) = tokio::join!(get(path, "home").header("cookie", cookie).send(), reply);
            let response = response.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(response.headers()["content-type"], mime, "{path}");
            assert_eq!(response.headers()["cache-control"], "private, no-store");
            assert_eq!(response.headers()["x-content-type-options"], "nosniff");
            assert_eq!(
                response.headers()["content-security-policy"],
                "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data: blob:"
            );
            let disposition = response.headers()["content-disposition"].to_str().unwrap();
            assert!(disposition.starts_with("attachment;"));
            if path == file {
                assert!(disposition.contains("filename*=UTF-8''report%20%23%20%C3%BC%22.bin"));
            }
            assert_eq!(response.bytes().await.unwrap().as_ref(), bytes);
        }

        drop(conn);
        assert_eq!(get(file, "home").header("cookie", cookie).send().await.unwrap().status(), StatusCode::CONFLICT);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn card_discussion_routes_require_the_cards_exact_realm() {
        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        let st = &head.state;
        crate::realms::create(st, &api::RealmIn { id: "lab".into(), name: "Lab".into(), ..Default::default() }, "you").await.unwrap();
        let decision =
            crate::decisions::open(st, &api::DecisionIn { title: "Home card".into(), ..Default::default() }, "home", "").await.unwrap();
        let token = st.store.create_api_token("lab", Some("lab")).await.unwrap().token.unwrap();
        let http = reqwest::Client::new();
        let url = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
        let link = st.store.create_login_link().await.unwrap();
        let login = http.post(format!("{url}/auth/link")).json(&json!({"token": link})).send().await.unwrap();
        assert_eq!(login.status(), StatusCode::NO_CONTENT);
        let cookie = login.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_owned();

        for (method, suffix) in [
            (axum::http::Method::GET, "discussion"),
            (axum::http::Method::POST, "discussion"),
            (axum::http::Method::POST, "discussion/session"),
        ] {
            let path = format!("/api/v1/decisions/{}/{suffix}", decision.id);
            assert!(crate::realms::admit(st, &Caller::in_realm("home"), &method, &path).await.is_ok());
            assert!(crate::realms::admit(st, &Caller::root(), &method, &path).await.is_ok());
            for browser in [false, true] {
                // Neither a browser's cross-realm overview nor an explicit
                // realm query grants access to the card's private thread.
                let request = http.request(method.clone(), format!("{url}/decisions/{}/{suffix}?realm=home", decision.id));
                let request =
                    if browser { request.header("cookie", &cookie).header("x-c6-realm", "lab") } else { request.bearer_auth(&token) };
                let response = request.json(&json!({"text": "Revise this card"})).send().await.unwrap();
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {suffix}, browser={browser}");
            }
        }
        assert_eq!(crate::decisions::get(st, decision.id).await.unwrap().unwrap(), decision);
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn message_draft_roundtrips_pending_and_durable_uploads_with_realm_scope() {
        use base64::Engine;
        use c6_proto::{Attachment, SessionCommand, SessionEvent, UserInput, UserMessage, session_command, session_event};
        use prost::Message;

        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        let st = &head.state;
        crate::realms::create(st, &api::RealmIn { id: "lab".into(), name: "Lab".into(), ..Default::default() }, "you").await.unwrap();
        let worker = WorkerId::new();
        for (id, realm) in [("draft-home", "home"), ("draft-lab", "lab")] {
            sqlx::query(
                "INSERT INTO sessions (id, worker_id, title, cwd, connection_id, model, status, created_at, updated_at, realm) \
                 VALUES (?, ?, 'Draft', '', 'c', 'm', 'idle', 0, 0, ?)",
            )
            .bind(id)
            .bind(worker.to_string())
            .bind(realm)
            .execute(&st.store.pool)
            .await
            .unwrap();
        }
        let uploads = vec![
            Attachment { name: "original image.png".into(), mime: "image/png".into(), data: vec![0, 255, 128, 1] },
            Attachment { name: "notes ü.txt".into(), mime: "text/plain".into(), data: "original\ntext ü".as_bytes().to_vec() },
            Attachment { name: "Résumé.pdf".into(), mime: "application/pdf".into(), data: b"%PDF-1.7\n\xff".to_vec() },
        ];
        let mut source = uploads.clone();
        source.push(Attachment { name: "@memex:project:test".into(), mime: "text/markdown".into(), data: b"generated context".to_vec() });
        for (id, files) in [("draft-input", source.clone()), ("empty-input", Vec::new())] {
            st.store
                .enqueue_command(&crate::store::NewCommand {
                    id,
                    session_id: "draft-lab",
                    worker_id: worker,
                    data: SessionCommand {
                        command_id: id.into(),
                        session_id: "draft-lab".into(),
                        ownership_epoch: 0,
                        kind: Some(session_command::Kind::Input(UserInput {
                            text: "draft".into(),
                            attachments: files,
                            ..Default::default()
                        })),
                    }
                    .encode_to_vec(),
                    text: Some("draft"),
                })
                .await
                .unwrap();
        }
        let lab = st.store.create_api_token("lab", Some("lab")).await.unwrap().token.unwrap();
        let home = st.store.create_api_token("home", Some("home")).await.unwrap().token.unwrap();
        let root = st.store.create_api_token("root", None).await.unwrap().token.unwrap();
        let url = format!("http://{}/api/v1/sessions", head.ui_addrs[0]);
        let expected: Vec<_> = uploads
            .iter()
            .map(|a| json!({"name": a.name, "mime": a.mime, "data": base64::engine::general_purpose::STANDARD.encode(&a.data)}))
            .collect();
        let before = st.store.pending_input("draft-input").await.unwrap().unwrap();
        // First pending, then taken: the same contract survives a late fetch.
        for durable in [false, true] {
            if durable {
                let mut recorded = source.clone();
                recorded.push(Attachment {
                    name: "worker-mentioned.txt".into(),
                    mime: "text/plain".into(),
                    data: b"not an upload".to_vec(),
                });
                st.store
                    .ingest(
                        worker,
                        "draft-lab",
                        &[SessionEvent {
                            seq: 1,
                            ts_ms: now_ms(),
                            kind: Some(session_event::Kind::User(UserMessage {
                                command_id: "draft-input".into(),
                                attachments: recorded,
                                ..Default::default()
                            })),
                        }],
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert!(st.store.pending_input("draft-input").await.unwrap().is_none());
            }
            for token in [&lab, &root] {
                let response = st.http.get(format!("{url}/draft-lab/messages/draft-input/draft")).bearer_auth(token).send().await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.json::<serde_json::Value>().await.unwrap(), json!(expected));
            }
            for (token, session, command) in [
                (&home, "draft-lab", "draft-input"),
                (&lab, "draft-home", "draft-input"),
                (&root, "draft-home", "draft-input"),
                (&lab, "draft-lab", "missing"),
                (&root, "missing", "draft-input"),
            ] {
                let response = st.http.get(format!("{url}/{session}/messages/{command}/draft")).bearer_auth(token).send().await.unwrap();
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{session}/{command}");
            }
            let response = st.http.get(format!("{url}/draft-lab/messages/empty-input/draft")).bearer_auth(&lab).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.json::<serde_json::Value>().await.unwrap(), json!([]));
        }
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT data FROM commands WHERE id = 'draft-input'").fetch_one(&st.store.pool).await.unwrap();
        assert_eq!(stored, before.2, "reads preserve the original command and generated context");
        // Old/imported events can have no retained source command at all.
        st.store
            .ingest(
                worker,
                "draft-lab",
                &[SessionEvent {
                    seq: 2,
                    ts_ms: now_ms(),
                    kind: Some(session_event::Kind::User(UserMessage {
                        command_id: "source-less".into(),
                        attachments: source,
                        ..Default::default()
                    })),
                }],
            )
            .await
            .unwrap()
            .unwrap();
        let response = st.http.get(format!("{url}/draft-lab/messages/source-less/draft")).bearer_auth(&lab).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.json::<serde_json::Value>().await.unwrap(), json!(expected));
        let pdf = st.http.get(format!("{url}/draft-lab/attachments/2/2")).bearer_auth(&lab).send().await.unwrap();
        assert_eq!(pdf.status(), StatusCode::OK);
        assert_eq!(pdf.headers()[header::CONTENT_TYPE], "application/pdf");
        assert_eq!(
            pdf.headers()[header::CONTENT_DISPOSITION],
            "attachment; filename=\"R_sum_.pdf\"; filename*=UTF-8''R%C3%A9sum%C3%A9.pdf"
        );
        assert_eq!(pdf.bytes().await.unwrap().as_ref(), uploads[2].data.as_slice());
        assert_eq!(st.store.events_after("draft-lab", 0, 10).await.unwrap().len(), 2, "draft reads never append or delete events");
        head.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn decision_answer_attribution_uses_auth_origin_not_realm() {
        let dir = tempfile::tempdir().unwrap();
        let head = crate::start(crate::HeadConfig {
            data_dir: dir.path().to_owned(),
            bind: vec!["127.0.0.1".parse().unwrap()],
            ui_port: 0,
            worker_port: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        let st = &head.state;
        crate::realms::create(st, &api::RealmIn { id: "lab".into(), name: "Lab".into(), ..Default::default() }, "you").await.unwrap();
        let http = reqwest::Client::new();
        let url = format!("http://127.0.0.1:{}/api/v1", head.ui_addrs[0].port());
        let link = st.store.create_login_link().await.unwrap();
        let login = http.post(format!("{url}/auth/link")).json(&json!({"token": link})).send().await.unwrap();
        assert_eq!(login.status(), StatusCode::NO_CONTENT);
        let cookie = login.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_owned();

        // Exercise the real auth middleware and handler, then reload the
        // decision: neither realm scope nor a token's secret is attribution.
        for (place, realm) in [("admin", "root"), ("home", "home"), ("lab", "lab")] {
            let decision = crate::decisions::open(st, &api::DecisionIn { title: "Browser answer".into(), ..Default::default() }, realm, "")
                .await
                .unwrap();
            let response = http
                .post(format!("{url}/decisions/{}/answer", decision.id))
                .header("cookie", &cookie)
                .header("x-c6-realm", place)
                .json(&json!({"note": "Answered in the browser"}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "browser in {place}");
            let answered: api::Decision = response.json().await.unwrap();
            assert_eq!(answered.answered_via, "carbon6", "browser in {place}");
            assert_eq!(answered.state, "answered");
            assert_eq!(crate::decisions::get(st, decision.id).await.unwrap().unwrap(), answered);
        }

        for (realm, name, expected) in [
            (Some("lab"), "Lab automation", "Lab automation"),
            (None, "Root automation", "Root automation"),
            (Some("lab"), "  Trimmed name  ", "Trimmed name"),
            (None, "", "an API token"),
            (Some("lab"), "   ", "an API token"),
            (None, "line\nbreak", "an API token"),
            (Some("lab"), "control\u{7}name", "an API token"),
            (None, &"x".repeat(81), "an API token"),
        ] {
            let token = st.store.create_api_token(name, realm).await.unwrap().token.unwrap();
            let decision = crate::decisions::open(
                st,
                &api::DecisionIn { title: "Token answer".into(), ..Default::default() },
                realm.unwrap_or("home"),
                "",
            )
            .await
            .unwrap();
            let response = http
                .post(format!("{url}/decisions/{}/answer", decision.id))
                .bearer_auth(&token)
                .json(&json!({"note": "Answered through the API"}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "token in {realm:?}");
            let answered: api::Decision = response.json().await.unwrap();
            assert_eq!(answered.answered_via, expected, "token in {realm:?}");
            assert!(!serde_json::to_string(&answered).unwrap().contains(&token), "never persist or return the token secret");
            assert_eq!(answered.state, "answered");
            assert_eq!(crate::decisions::get(st, decision.id).await.unwrap().unwrap(), answered);
        }
        head.shutdown().await.unwrap();
    }
}
