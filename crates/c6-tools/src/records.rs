//! Collections (docs/os.md §4.1): typed tables of records in the session's
//! realm, for anything an app or agent keeps. Records always match their
//! collection's schema; updates give the version they read.

use async_trait::async_trait;
use c6_llm::ToolSpec;
use serde_json::{Value, json};

use crate::{Concurrency, Tool, ToolCtx, ToolOutput};

async fn call(ctx: &ToolCtx, method: &str, params: Value) -> ToolOutput {
    let Some(head) = ctx.session.head() else { return ToolOutput::err("carbon6's head is not reachable from here") };
    match head.call(method, params).await {
        Ok(v) => ToolOutput::limited(serde_json::to_string_pretty(&v).unwrap_or_default(), false),
        Err(e) => ToolOutput::err(e),
    }
}

macro_rules! records_tool {
    ($name:ident, $plain:literal, $claude:literal, $conc:expr, $desc:expr, $params:expr, |$ctx:ident, $input:ident| $body:block) => {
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

records_tool!(
    RecordsQuery,
    "records_query",
    "RecordsQuery",
    Concurrency::Shared,
    "Finds records in a collection (a typed table in your realm). Without a collection: lists the collections, with their \
     descriptions and schemas. A query filters by field (where: {field: value} or {field: {$gt: 3}}; also $ne, $in, $nin, $gte, \
     $lt, $lte, $contains), by words (text), sorts (sort: field or -field), pages (limit, offset), or counts per value (group_by).",
    json!({"type": "object", "properties": {
        "collection": {"type": "string"},
        "realm": {"type": "string", "description": "Another realm's collection, through a grant it gave yours"},
        "query": {"type": "object", "properties": {
            "where": {"type": "object"}, "text": {"type": "string"}, "sort": {"type": "string"}, "group_by": {"type": "string"},
            "limit": {"type": "integer"}, "offset": {"type": "integer"}
        }}
    }, "additionalProperties": false}),
    |ctx, input| {
        let collection = input["collection"].as_str().unwrap_or_default();
        if collection.is_empty() {
            return call(ctx, "session.collections", json!({})).await;
        }
        call(
            ctx,
            "session.records_query",
            json!({"collection": collection, "realm": input.get("realm"), "query": input.get("query").cloned().unwrap_or(json!({}))}),
        )
        .await
    }
);

records_tool!(
    RecordsGet,
    "records_get",
    "RecordsGet",
    Concurrency::Shared,
    "A record by its id, with its version (give the version back when you update it).",
    json!({"type": "object", "properties": {"collection": {"type": "string"},
        "realm": {"type": "string", "description": "Another realm's collection, through a grant it gave yours"}, "id": {"type": "string"}}, "required": ["collection", "id"], "additionalProperties": false}),
    |ctx, input| { call(ctx, "session.records_get", input).await }
);

records_tool!(
    RecordsPut,
    "records_put",
    "RecordsPut",
    Concurrency::Exclusive,
    "Adds a record to a collection (no id) or replaces one (its id, and the version you read). fields is the whole record and \
     must match the collection's schema exactly: no fields it does not name, every required one, the right types. For an \
     append grant to another realm, use carbon6 operation collections.append_targets with input {target: destination} to \
     find the granted name, write schema and realm ID, then omit id to create the record. links names \
     things and items it is about (e.g. client:acme); labels are labels; derived_from names the evidence it came from \
     (item:<id> for a memex item, record:<collection>/<id> for a record), so others can check it. An app's collection is \
     written only by the app: use app_call for its operations.",
    json!({"type": "object", "properties": {
        "collection": {"type": "string"},
        "realm": {"type": "string", "description": "Another realm's collection, through a grant it gave yours"},
        "id": {"type": "string"},
        "fields": {"type": "object"},
        "version": {"type": "integer"},
        "links": {"type": "array", "items": {"type": "string"}},
        "labels": {"type": "array", "items": {"type": "string"}},
        "derived_from": {"type": "array", "items": {"type": "string"}}
    }, "required": ["collection", "fields"], "additionalProperties": false}),
    |ctx, input| { call(ctx, "session.records_put", input).await }
);

records_tool!(
    RecordsDelete,
    "records_delete",
    "RecordsDelete",
    Concurrency::Exclusive,
    "Deletes a record (its history is kept).",
    json!({"type": "object", "properties": {"collection": {"type": "string"},
        "realm": {"type": "string", "description": "Another realm's collection, through a grant it gave yours"}, "id": {"type": "string"}}, "required": ["collection", "id"], "additionalProperties": false}),
    |ctx, input| { call(ctx, "session.records_delete", input).await }
);

records_tool!(
    SeriesRecord,
    "series_record",
    "SeriesRecord",
    Concurrency::Shared,
    "Adds a point to a series (numbers over time in your realm, such as revenue or a service's uptime): value, and dims for \
     the series' dimensions (e.g. {\"service\": \"invoicer\"}); ts in ms, default now.",
    json!({"type": "object", "properties": {
        "series": {"type": "string"},
        "value": {"type": "number"},
        "dims": {"type": "object"},
        "ts": {"type": "integer"}
    }, "required": ["series", "value"], "additionalProperties": false}),
    |ctx, input| { call(ctx, "session.series_record", input).await }
);

records_tool!(
    SeriesQuery,
    "series_query",
    "SeriesQuery",
    Concurrency::Shared,
    "Summarizes a series over a window: agg (sum, avg, min, max, last, count), minutes (default a day) or from/to (ms), where \
     (dimension values), group_by (a dimension), bucket (hour or day). Without a series: lists your realm's series, including \
     model_spend, model_tokens and model_calls.",
    json!({"type": "object", "properties": {
        "series": {"type": "string"},
        "query": {"type": "object", "properties": {
            "agg": {"type": "string"}, "minutes": {"type": "integer"}, "from": {"type": "integer"}, "to": {"type": "integer"},
            "where": {"type": "object"}, "group_by": {"type": "string"}, "bucket": {"type": "string"}
        }}
    }, "additionalProperties": false}),
    |ctx, input| { call(ctx, "session.series_query", input).await }
);

records_tool!(
    Work,
    "work",
    "Work",
    Concurrency::Shared,
    "The user's work this session belongs to (docs/work.md): what they mean to finish, what's attached, its to-dos, and where it \
     stands. action get (default) shows it. action attach adds something you made or found that belongs to it, so the user sees it \
     with the work: ref (a URL, such as a pull request or CI run, or doc:<id> for a carbon6 document), title, status (running, waiting, done or failed, as you \
     last saw it) and detail (one line). Attach again to update its status. With to: \"project\", what you made goes on \
     the work's project instead (a doc:<id> with a role: plan, spec, notes or review; or a link), so it outlives this work; get shows \
     the project, its purpose, where it stands and its documents. action todo adds a to-do the user can start as a session \
     later: text (one line) and prompt (what that session is told; make it stand alone). action todo_done ticks one off when it is \
     done: id and evidence (one line). action todo_edit changes a to-do's text and/or prompt (id; the work's history keeps the \
     earlier ones), and todo_remove takes one off that is no longer wanted (id), rather than ticking it. action propose (work in a project only, when planning a phase): a piece of work for the \
     project, for the user to accept: title and done_when. action create makes a new work item: title, done_when, and project (its \
     name or id) to put it in a project; it returns the new work's id. With work (a work item's id), get, todo, todo_done, \
     todo_edit, todo_remove, attach and edit (title, done_when, status) act on that work item instead of this session's: free on work this session made, else the \
     user is asked once.",
    json!({"type": "object", "properties": {
        "action": {"type": "string", "enum": ["get", "attach", "todo", "todo_done", "todo_edit", "todo_remove", "propose", "create", "edit"]},
        "work": {"type": "string", "description": "Another work item's id (default: this session's work)"},
        "project": {"type": "string", "description": "create: the project to put it in (name or id)"},
        "ref": {"type": "string"},
        "title": {"type": "string"},
        "status": {"type": "string", "enum": ["running", "waiting", "done", "failed"]},
        "detail": {"type": "string"},
        "text": {"type": "string"},
        "prompt": {"type": "string"},
        "id": {"type": "string"},
        "evidence": {"type": "string"},
        "done_when": {"type": "string"},
        "to": {"type": "string", "enum": ["work", "project"]},
        "role": {"type": "string", "enum": ["plan", "spec", "notes", "review"]}
    }, "additionalProperties": false}),
    |ctx, input| { call(ctx, "session.work", input).await }
);

records_tool!(
    Carbon6,
    "carbon6",
    "Carbon6",
    Concurrency::Exclusive,
    "Does in carbon6 what the user can do from its pages, in this session's realm (docs/agent-actions.md): work and its to-dos, \
     projects, documents, collections and records, series, triggers, decisions, memory notes, knowledge. find (words, e.g. \
     \"new work in a project\" or \"add a to-do\") lists the operations that match, the first in full, with what each may do. \
     op and input run one: path parameters at the top of input, the body under \"body\" (describe: true shows one in full). Making \
     things is free, even inside the user's (new work in their project, a to-do on their work item). Changing or deleting what this \
     session made is free. Changing the user's things asks them once per thing, deleting them asks each time: the call says so, \
     nothing changes, and you get a message when they answer. Settings, sign-in, connections, workers, realms and approvals are the \
     user's alone. Prefer work and doc for this session's own work and documents.",
    json!({"type": "object", "properties": {
        "find": {"type": "string", "description": "Words for what you want to do"},
        "op": {"type": "string", "description": "An operation's name, e.g. projects.work"},
        "input": {"type": "object", "description": "Path parameters, then the body under \"body\" (or query parameters)"},
        "describe": {"type": "boolean", "description": "Show the operation in full instead of running it"}
    }, "additionalProperties": false}),
    |ctx, input| {
        let Some(head) = ctx.session.head() else { return ToolOutput::err("carbon6's head is not reachable from here") };
        match head.call("session.op", input).await {
            Ok(v) if v["text"].is_string() => ToolOutput::limited(v["text"].as_str().unwrap_or("").to_owned(), false),
            Ok(v) => ToolOutput::limited(serde_json::to_string_pretty(&v).unwrap_or_default(), false),
            Err(e) => ToolOutput::err(e),
        }
    }
);

records_tool!(
    Doc,
    "doc",
    "Doc",
    Concurrency::Shared,
    "carbon6 documents (docs and decks) that you and the user write together and keep (docs/docs.md); they open in a panel the \
     user watches. Markdown in and out; non-text parts are <?c6 block k?> tokens with their values in blocks {k: {...}}. Blocks have \
     stable ids. action guide: how to write one (read it before your first document). action create: kind (doc, deck), title, \
     markdown (a deck's slides separated by ---), blocks; start with a pending block per section ({type: pending, intent}), then fill \
     each with one edit. action read: id, view (outline, block with block=<id>, slide, search with q, since with rev, markdown). \
     action edit: id, ops [{op: insert|replace|delete|move|table|set|add_tab|delete_tab, ...}]; replace a whole block (markdown) or \
     delete one with ifRev and ifHash from your read; replace words with find and with. A refused guard means someone else changed it: \
     read again. action comment: op list, create, reply or resolve threads (a thread sent to you says what to do). action look: pictures of slides (first, last; a doc's pages) to check them by eye. action export: a file (format md, html, pdf, docx, odt, pptx, odp, png), kept with the document; format google: to Google Docs or Slides, updating its Google file (new: true for another). action list: documents of your work first (q, kind; archived: true includes archived docs). action history and restore (id, rev, block). action archive or unarchive: id; your own docs are free, others ask once per document, even your work's. action archive_many: ids and reason; one approval for that exact selection if any isn't yours, no future permission. For cleanup, use archive_many instead of one archive call per doc. Skips gone/already archived docs and reports per-document failures. The documents \
     you made and your work's you edit freely; others need the user's OK once.",
    json!({"type": "object", "properties": {
        "action": {"type": "string", "enum": ["guide", "list", "create", "read", "edit", "comment", "look", "export", "history", "restore", "archive", "unarchive", "archive_many"]},
        "op": {"type": "string", "description": "comment: list, create (block, quote, text), reply (thread, text), resolve (thread; only threads you began)"},
        "thread": {"type": "string"},
        "text": {"type": "string", "description": "comment create and reply: what you say"},
        "quote": {"type": "string", "description": "comment create: a few words of the block"},
        "id": {"type": "string", "description": "The document (its id, or doc:<id>)"},
        "ids": {"type": "array", "items": {"type": "string"}, "description": "archive_many: exact document ids to archive, never expanded"},
        "reason": {"type": "string", "description": "archive_many: why this selection should be archived"},
        "archived": {"type": "boolean", "description": "list: include archived documents (default false)"},
        "kind": {"type": "string", "enum": ["doc", "deck"]},
        "title": {"type": "string"},
        "markdown": {"type": "string"},
        "blocks": {"type": "object", "description": "Values of the <?c6 block k?> tokens: {k: {type: pending, intent}}, chips"},
        "theme": {"type": "string"},
        "labels": {"type": "array", "items": {"type": "string"}},
        "view": {"type": "string", "enum": ["outline", "block", "slide", "search", "since", "markdown", "full"]},
        "block": {"type": "string", "description": "A block or slide id"},
        "q": {"type": "string"},
        "rev": {"type": "integer"},
        "tab": {"type": "string"},
        "ops": {"type": "array", "description": "For edit: operations, applied all or none"},
        "answering": {"type": "string"},
        "first": {"type": "integer", "description": "look: the first slide (from 1)"},
        "last": {"type": "integer", "description": "look: the last slide (at most 12 at once)"},
        "format": {"type": "string", "enum": ["md", "html", "pdf", "docx", "odt", "pptx", "odp", "png", "google"]},
        "new": {"type": "boolean", "description": "export google: make a new Google file, not update the one it has"}
    }, "required": ["action"], "additionalProperties": false})
    .tap_ops(),
    |ctx, input| { doc_call(ctx, input).await }
);

/// The `doc` tool's schema, with what each of `ops` takes (too deep for
/// one `json!`).
trait TapOps {
    fn tap_ops(self) -> Value;
}

impl TapOps for Value {
    fn tap_ops(mut self) -> Value {
        self["properties"]["ops"]["items"] = json!({"type": "object", "properties": {
            "op": {"type": "string", "enum": ["insert", "replace", "delete", "move", "table", "set", "add_tab", "delete_tab"]},
            "id": {"type": "string", "description": "The block or slide it acts on (not the document's id)"},
            "markdown": {"type": "string"},
            "blocks": {"type": "object"},
            "ifRev": {"type": "integer", "description": "The document version you read (whole-block replace and delete)"},
            "ifHash": {"type": "string", "description": "The block's hash when you read it"},
            "find": {"type": "string"}, "with": {"type": "string"}, "nth": {"type": "integer"},
            "after": {"type": "string"}, "before": {"type": "string"}, "section": {"type": "string"},
            "slide": {"type": "string"}, "region": {"type": "string"}, "tab": {"type": "string"},
            "cell": {"type": "array", "items": {"type": "integer"}}, "text": {"type": "string"},
            "layout": {"type": "string"}, "notes": {"type": "string"}, "hidden": {"type": "boolean"},
            "action": {"type": "string"}, "at": {"type": "integer"}, "cells": {"type": "array", "items": {"type": "string"}},
            "title": {"type": "string"}, "theme": {"type": "string"}, "tab_title": {"type": "string"}
        }, "required": ["op"]});
        self
    }
}

/// The doc tool's call: `look`'s pictures go to the model as images.
async fn doc_call(ctx: &ToolCtx, input: Value) -> ToolOutput {
    use base64::Engine as _;
    let Some(head) = ctx.session.head() else { return ToolOutput::err("carbon6's head is not reachable from here") };
    match head.call("session.doc", input).await {
        Ok(mut v) => {
            let images: Vec<Vec<u8>> = v
                .get("images")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter().filter_map(|i| i.as_str()).filter_map(|i| base64::engine::general_purpose::STANDARD.decode(i).ok()).collect()
                })
                .unwrap_or_default();
            if let Some(o) = v.as_object_mut() {
                o.remove("images");
            }
            let mut out = ToolOutput::limited(serde_json::to_string_pretty(&v).unwrap_or_default(), false);
            for img in images {
                out = out.with_image("image/png", img);
            }
            out
        }
        Err(e) => ToolOutput::err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doc_tool_exposes_archive_selection_and_archived_list_for_both_names() {
        for claude in [false, true] {
            let spec = Doc::new(claude).spec();
            let properties = &spec.parameters["properties"];
            for action in ["archive", "unarchive", "archive_many"] {
                assert!(properties["action"]["enum"].as_array().unwrap().contains(&json!(action)));
            }
            assert_eq!(properties["ids"]["items"]["type"], "string");
            assert_eq!(properties["reason"]["type"], "string");
            assert_eq!(properties["archived"]["type"], "boolean");
            assert_eq!(spec.parameters["additionalProperties"], false);
        }
    }
}
