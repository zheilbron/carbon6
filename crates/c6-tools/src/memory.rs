//! remember / forget: the agent keeps durable notes across sessions. Each
//! note has a scope (one label, e.g. host:db-2; empty for every session);
//! sessions get the notes for their labels in their system prompt.

use async_trait::async_trait;
use c6_llm::ToolSpec;
use serde_json::{Value, json};

use crate::{Concurrency, Tool, ToolCtx, ToolOutput};

/// A change to a note, for the runtime to record.
#[derive(Clone, Debug, PartialEq)]
pub struct MemoryChange {
    /// "remember" or "forget".
    pub op: String,
    pub id: String,
    pub scope: String,
    pub text: String,
    pub summary: Option<String>,
}

pub type MemorySink = tokio::sync::mpsc::UnboundedSender<MemoryChange>;

const MAX_TEXT: usize = 2000;

fn new_id() -> String {
    let mut b = [0u8; 6];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        use std::io::Read;
        let _ = f.read_exact(&mut b);
    }
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub struct Remember {
    claude: bool,
}

impl Remember {
    pub fn new(claude: bool) -> Self {
        Self { claude }
    }
}

#[async_trait]
impl Tool for Remember {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: if self.claude { "Remember" } else { "remember" }.into(),
            description: "Saves a note to memory, kept across sessions: durable facts worth knowing next time (how a machine is set \
                          up, where things are, conventions, the user's preferences), not this task's progress. Give it a scope: \
                          one of this session's labels (e.g. host:web1, repo:github.com/acme/app) to keep it to matching sessions, \
                          or empty for every session. To correct a note, pass its id as replaces."
                .into(),
            parameters: json!({"type": "object", "properties": {
                "text": {"type": "string", "description": "The note: one fact, self-contained"},
                "scope": {"type": "string", "description": "A label, or empty for every session"},
                "replaces": {"type": "string", "description": "The id of a note this one replaces"},
                "summary": {"type": "string", "description": "An optional single-line preview or short rule (up to 240 UTF-8 bytes). An empty string clears it."}
            }, "required": ["text"], "additionalProperties": false}),
        }
    }

    fn concurrency(&self) -> Concurrency {
        Concurrency::Shared
    }

    async fn call(&self, ctx: &ToolCtx, input: Value) -> ToolOutput {
        let Some(sink) = ctx.session.memory() else { return ToolOutput::err("memory is not available here") };
        let text = input["text"].as_str().unwrap_or("").trim();
        if text.is_empty() || text.len() > MAX_TEXT {
            return ToolOutput::err(format!("a note has 1 to {MAX_TEXT} characters"));
        }
        let scope = input["scope"].as_str().unwrap_or("").trim().to_owned();
        if scope.contains(char::is_whitespace) || scope.contains(',') {
            return ToolOutput::err("scope is a single label (or empty)");
        }
        let summary = match &input["summary"] {
            Value::Null => None,
            Value::String(s) if c6_core::valid_memory_summary(s) => Some(s.trim().to_owned()),
            _ => {
                return ToolOutput::err(format!(
                    "a memory summary must be one line of at most {} UTF-8 bytes",
                    c6_core::MEMORY_SUMMARY_BYTES
                ));
            }
        };
        let id = input["replaces"].as_str().map(str::trim).filter(|r| !r.is_empty()).map(str::to_owned).unwrap_or_else(new_id);
        let change = MemoryChange { op: "remember".into(), id: id.clone(), scope: scope.clone(), text: text.to_owned(), summary };
        if sink.send(change).is_err() {
            return ToolOutput::err("memory is not available here");
        }
        ToolOutput::ok(format!("Saved note {id} ({}).", if scope.is_empty() { "every session".to_owned() } else { scope }))
    }
}

pub struct Forget {
    claude: bool,
}

impl Forget {
    pub fn new(claude: bool) -> Self {
        Self { claude }
    }
}

#[async_trait]
impl Tool for Forget {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: if self.claude { "Forget" } else { "forget" }.into(),
            description: "Removes a memory note that is wrong or no longer true, by its id (shown in brackets in the Memory section)."
                .into(),
            parameters: json!({"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"], "additionalProperties": false}),
        }
    }

    fn concurrency(&self) -> Concurrency {
        Concurrency::Shared
    }

    async fn call(&self, ctx: &ToolCtx, input: Value) -> ToolOutput {
        let Some(sink) = ctx.session.memory() else { return ToolOutput::err("memory is not available here") };
        let Some(id) = input["id"].as_str().map(str::trim).filter(|i| !i.is_empty()) else { return ToolOutput::err("id is required") };
        let change = MemoryChange { op: "forget".into(), id: id.to_owned(), scope: String::new(), text: String::new(), summary: None };
        if sink.send(change).is_err() {
            return ToolOutput::err("memory is not available here");
        }
        ToolOutput::ok(format!("Forgot note {id}."))
    }
}

/// Read live notes using the session-bound head connection, not the memory
/// snapshot that was delivered with the system prompt.
pub struct MemoryLookup {
    claude: bool,
    search: bool,
}

impl MemoryLookup {
    pub fn open(claude: bool) -> Self {
        Self { claude, search: false }
    }

    pub fn search(claude: bool) -> Self {
        Self { claude, search: true }
    }
}

#[async_trait]
impl Tool for MemoryLookup {
    fn spec(&self) -> ToolSpec {
        let (name, description, parameters) = if self.search {
            (
                if self.claude { "MemorySearch" } else { "memory_search" },
                "Searches live memory visible to this session, returning a page of note IDs and short previews. Omit query and topic \
                 to browse all visible notes; pass the returned next_offset with the same filters for another page, or stop at null. \
                 Pages reflect live edits and are not a snapshot.",
                json!({"type":"object", "properties": {
                    "query":{"type":"string", "description":"Words to match, case-insensitively; omit to browse"},
                    "topic":{"type":"string", "description":"An exact, case-sensitive topic; omit for any topic"},
                    "offset":{"type":"integer", "minimum":0, "description":"The preceding page's next_offset; omit for the first page"}
                }, "additionalProperties":false}),
            )
        } else {
            (
                if self.claude { "MemoryOpen" } else { "memory_open" },
                "Opens a live note visible to this session by its ID, from the Memory section or a memory search. If next_offset is not \
                 null, pass it as offset with the same ID to read the rest of the text. Chunks reflect live edits and are not a snapshot.",
                json!({"type":"object", "properties":{
                    "id":{"type":"string"},
                    "offset":{"type":"integer", "minimum":0, "description":"UTF-8 byte offset from the preceding chunk's next_offset; omit to start"}
                }, "required":["id"], "additionalProperties":false}),
            )
        };
        ToolSpec { name: name.into(), description: description.into(), parameters }
    }

    fn concurrency(&self) -> Concurrency {
        Concurrency::Shared
    }

    async fn call(&self, ctx: &ToolCtx, input: Value) -> ToolOutput {
        let Some(head) = ctx.session.head() else { return ToolOutput::err("carbon6's head is not reachable from here") };
        // Never forward model-supplied routing or identity fields, including
        // when a bridge or provider does not enforce additionalProperties.
        let (method, keys): (_, &[&str]) =
            if self.search { ("session.memory_search", &["query", "topic", "offset"]) } else { ("session.memory_open", &["id", "offset"]) };
        let args = Value::Object(keys.iter().filter_map(|&key| input.get(key).map(|v| (key.to_owned(), v.clone()))).collect());
        match head.call(method, args).await {
            Ok(page) => ToolOutput::ok(page.to_string()),
            Err(error) => ToolOutput::err(error),
        }
    }
}
