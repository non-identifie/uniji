//! The terminals an agent owns, for an editor that speaks v1, which has no update for one.
//!
//! An editor declaring `_meta.terminal_output` draws a display-only terminal from `_meta` keys
//! on the call that names it, as Zed does and claude-agent-acp sends them; any other editor
//! reads the output as a `console` code block in the call's content.

use std::cell::Cell;
use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Map, Value, json};

/// A terminal's output up to this size is resent whole as a `console` block on every chunk.
const RESENT_WHOLE: usize = 8 * 1024;

/// Full reset: a display terminal cannot take written bytes back, so a replaced output starts
/// from a cleared one.
const RESET: &str = "\u{1b}c";

#[derive(Debug, Default)]
pub(super) struct Terminals {
    held: HashMap<String, Terminal>,
    by_entry: HashMap<u64, String>,
}

#[derive(Debug, Default)]
struct Terminal {
    cwd: Option<String>,
    output: Vec<u8>,
    exit: Option<Exit>,
    call: Option<u64>,
    announced: bool,
    exit_sent: bool,
    sent: usize,
    reset: bool,
    shown: Cell<usize>,
}

#[derive(Debug)]
struct Exit {
    code: Option<i64>,
    signal: Option<String>,
}

/// The ids of the terminals a call's content names.
pub(super) fn named(content: &[Value]) -> impl Iterator<Item = &str> {
    content
        .iter()
        .filter(|item| item["type"] == "terminal")
        .filter_map(|item| item["terminalId"].as_str())
}

impl Terminals {
    /// Holds the terminal `entry` was added as; its id.
    pub(super) fn add(&mut self, entry: u64, body: &Value) -> Option<String> {
        let id = body["terminalId"].as_str()?.to_owned();
        let mut terminal = Terminal::default();
        terminal.absorb(body);
        self.held.insert(id.clone(), terminal);
        self.by_entry.insert(entry, id.clone());
        Some(id)
    }

    /// Joins `chunk`'s bytes to the terminal `entry` holds; its id.
    pub(super) fn grow(&mut self, entry: u64, chunk: &Value) -> Option<String> {
        let id = self.by_entry.get(&entry)?;
        if chunk["terminalId"].as_str() != Some(id) {
            return None;
        }
        let bytes = BASE64.decode(chunk["data"].as_str()?).ok()?;
        self.held.get_mut(id)?.output.extend(bytes);
        Some(id.clone())
    }

    /// Applies `patch` to the terminal `entry` holds; its id, and whether its output was
    /// replaced.
    pub(super) fn patch(&mut self, entry: u64, patch: &Value) -> Option<(String, bool)> {
        let id = self.by_entry.get(&entry)?;
        let replaced = self.held.get_mut(id)?.absorb(patch);
        Some((id.clone(), replaced))
    }

    pub(super) fn link(&mut self, id: &str, call: u64) {
        if let Some(terminal) = self.held.get_mut(id) {
            terminal.call = Some(call);
        }
    }

    pub(super) fn call(&self, id: &str) -> Option<u64> {
        self.held.get(id)?.call
    }

    /// Whether the editor was told of `id`; Zed refuses a call naming one it was not.
    pub(super) fn announced(&self, id: &str) -> bool {
        self.held.get(id).is_some_and(|terminal| terminal.announced)
    }

    /// The `_meta` that names `id` to the editor, once.
    pub(super) fn announce(&mut self, id: &str) -> Option<Value> {
        let terminal = self.held.get_mut(id)?;
        if std::mem::replace(&mut terminal.announced, true) {
            return None;
        }
        let mut info = json!({"terminal_id": id});
        if let Some(cwd) = &terminal.cwd {
            info["cwd"] = cwd.clone().into();
        }
        Some(json!({"terminal_info": info}))
    }

    /// What the editor has not been sent of `id`, as the `_meta` keys it reads: the output
    /// since the last reading, and the exit once.
    pub(super) fn reading(&mut self, id: &str) -> Option<Map<String, Value>> {
        let terminal = self.held.get_mut(id)?;
        let mut meta = Map::new();
        let data = terminal.unsent();
        if !data.is_empty() {
            meta.insert(
                "terminal_output".into(),
                json!({"terminal_id": id, "data": data}),
            );
        }
        if !terminal.exit_sent
            && let Some(exit) = &terminal.exit
        {
            terminal.exit_sent = true;
            meta.insert(
                "terminal_exit".into(),
                json!({"terminal_id": id, "exit_code": exit.code, "signal": exit.signal}),
            );
        }
        (!meta.is_empty()).then_some(meta)
    }

    /// The output of `id` as call content, none while it is blank.
    pub(super) fn console(&self, id: &str) -> Option<Value> {
        let terminal = self.held.get(id)?;
        terminal.shown.set(terminal.output.len());
        let block = uniji_server::fold::console_block(&String::from_utf8_lossy(&terminal.output))?;
        Some(json!({"type": "content", "content": {"type": "text", "text": block}}))
    }

    /// Whether the call's content is worth resending with `id`'s output: always for a small
    /// output, and past that once it has grown by an eighth or exited, so the cost of a long
    /// output is not quadratic in its chunks.
    pub(super) fn console_due(&self, id: &str, replaced: bool) -> bool {
        let Some(terminal) = self.held.get(id) else {
            return false;
        };
        let (len, shown) = (terminal.output.len(), terminal.shown.get());
        replaced
            || (len != shown
                && (terminal.exit.is_some()
                    || len <= RESENT_WHOLE
                    || len.abs_diff(shown) >= shown / 8))
    }
}

impl Terminal {
    /// Whether the update replaced the output.
    fn absorb(&mut self, update: &Value) -> bool {
        if let Some(cwd) = update["cwd"].as_str() {
            self.cwd = Some(cwd.to_owned());
        }
        let status = &update["exitStatus"];
        if status.is_object() {
            self.exit = Some(Exit {
                code: status["exitCode"].as_i64(),
                signal: status["signal"].as_str().map(str::to_owned),
            });
        }
        let replacement = match update.get("output") {
            None => return false,
            Some(Value::Null) => Vec::new(),
            Some(output) => match output["data"]
                .as_str()
                .and_then(|data| BASE64.decode(data).ok())
            {
                Some(data) => data,
                None => return false,
            },
        };
        if replacement == self.output {
            return false;
        }
        if !replacement.starts_with(&self.output[..self.sent]) {
            self.reset |= self.sent > 0;
            self.sent = 0;
        }
        self.output = replacement;
        true
    }

    fn unsent(&mut self) -> String {
        let (text, held) = lossy_prefix(&self.output[self.sent..], self.exit.is_some());
        self.sent = self.output.len() - held;
        if std::mem::take(&mut self.reset) {
            format!("{RESET}{text}")
        } else {
            text
        }
    }
}

/// `bytes` as text with each invalid sequence replaced, up to a trailing partial character the
/// next chunk may complete, unless `finished`; and how many bytes were held back.
fn lossy_prefix(mut bytes: &[u8], finished: bool) -> (String, usize) {
    let mut text = String::new();
    while !bytes.is_empty() {
        match std::str::from_utf8(bytes) {
            Ok(valid) => {
                text.push_str(valid);
                bytes = &[];
            }
            Err(error) => {
                let (valid, after) = bytes.split_at(error.valid_up_to());
                text.push_str(&String::from_utf8_lossy(valid));
                match error.error_len() {
                    Some(invalid) => {
                        text.push(char::REPLACEMENT_CHARACTER);
                        bytes = &after[invalid..];
                    }
                    None if finished => {
                        text.push_str(&String::from_utf8_lossy(after));
                        bytes = &[];
                    }
                    None => {
                        bytes = after;
                        break;
                    }
                }
            }
        }
    }
    (text, bytes.len())
}
