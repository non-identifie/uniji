//! A tool call read into a row: its mark, where its tool comes from, what it
//! acted on, the one fact its kind owns, and what it opens to.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::Value;

use uniji_protocol::entry::v2::{
    ContentBlock, DiffChangeOperation, TerminalUpdate, ToolCallContent, ToolCallStatus,
    ToolCallUpdate, ToolKind,
};
use uniji_protocol::meta::key;

use crate::rows::{Body, DiffLine, Level, Marked, Name};
use crate::text::{Run, printable};
use crate::theme::Role;

/// How many lines an opened call shows of what it holds.
pub(crate) const PREVIEW: usize = 16;

/// The plain marks: one cell each, of characters every monospace font carries.
pub(crate) mod mark {
    pub(crate) const EXECUTE: char = '$';
    pub(crate) const READ: char = '≡';
    pub(crate) const EDIT: char = '±';
    pub(crate) const DELETE: char = '×';
    pub(crate) const MOVE: char = '→';
    pub(crate) const SEARCH: char = '∗';
    pub(crate) const FETCH: char = '↗';
    pub(crate) const AGENT: char = '&';
    pub(crate) const PLAN: char = '¶';
    pub(crate) const OTHER: char = '•';
    pub(crate) const BUILTIN: char = '▪';
    pub(crate) const MCP: char = '◊';
    pub(crate) const SKILL: char = '§';
    pub(crate) const ASK: char = '?';
    pub(crate) const NOTICE: char = '‼';
    pub(crate) const THOUGHT: char = '∴';
    pub(crate) const ERROR: char = '!';
    pub(crate) const UNREADABLE: char = '□';
}

/// What the wire says of a call beyond ACP's members.
#[derive(Debug, Default)]
struct Told<'a> {
    source: Option<&'a Value>,
    role: Option<&'a Value>,
    query: Option<&'a str>,
    url: Option<&'a str>,
    last_line: Option<u64>,
    steps: Option<&'a Vec<Value>>,
}

impl<'a> Told<'a> {
    fn of(call: &'a ToolCallUpdate) -> Self {
        let Some(told) = call.meta.value().and_then(|meta| meta.get(key::TOOL_CALL)) else {
            return Self::default();
        };
        Self {
            source: told.get("source"),
            role: told.get("role"),
            query: told.get("query").and_then(Value::as_str),
            url: told.get("url").and_then(Value::as_str),
            last_line: told.get("lastLine").and_then(Value::as_u64),
            steps: told.get("steps").and_then(Value::as_array),
        }
    }

    fn source_type(&self) -> Option<&'a str> {
        typed(self.source)
    }

    fn role_type(&self) -> Option<&'a str> {
        typed(self.role)
    }
}

fn typed(tagged: Option<&Value>) -> Option<&str> {
    tagged?.get("type")?.as_str()
}

fn word<'a>(of: Option<&'a Value>, name: &str) -> Option<&'a str> {
    of?.get(name)?.as_str()
}

fn kind_mark(kind: &ToolKind) -> char {
    match kind {
        ToolKind::Execute => mark::EXECUTE,
        ToolKind::Read => mark::READ,
        ToolKind::Edit => mark::EDIT,
        ToolKind::Delete => mark::DELETE,
        ToolKind::Move => mark::MOVE,
        ToolKind::Search => mark::SEARCH,
        ToolKind::Fetch => mark::FETCH,
        ToolKind::Think => mark::AGENT,
        ToolKind::SwitchMode => mark::PLAN,
        _ => mark::OTHER,
    }
}

fn source_mark(source: Option<&str>) -> Option<char> {
    match source? {
        "mcp" => Some(mark::MCP),
        "skill" => Some(mark::SKILL),
        "agent" => Some(mark::AGENT),
        _ => None,
    }
}

/// A question put to a person shows through every fold.
pub(crate) fn is_question(call: &ToolCallUpdate) -> bool {
    Told::of(call).role_type() == Some("question")
}

/// A notice reports on a call that came before it, so it is no work of its own.
pub(crate) fn is_notice(call: &ToolCallUpdate) -> bool {
    Told::of(call).role_type() == Some("task_report")
}

/// The kind of work a call started, as a word: a call from an agent source is
/// a `sub-agent` and an `execute` call a `shell`. A tool's own name is never parsed.
pub(crate) fn work_word(call: &ToolCallUpdate) -> String {
    if Told::of(call).source_type() == Some("agent") {
        return "sub-agent".to_string();
    }
    match call.kind.value().cloned().unwrap_or_default() {
        ToolKind::Execute => "shell".to_string(),
        kind => serde_json::to_value(kind)
            .ok()
            .and_then(|word| word.as_str().map(|word| word.replace('_', " ")))
            .unwrap_or_else(|| "call".to_string()),
    }
}

/// The role wins over the source, and the source over the kind.
pub(crate) fn mark_of(call: &ToolCallUpdate) -> char {
    let told = Told::of(call);
    let kind = call.kind.value().cloned().unwrap_or_default();
    match told.role_type() {
        Some("question") => return mark::ASK,
        Some("task_report") => return mark::NOTICE,
        _ => {}
    }
    if let Some(sourced) = source_mark(told.source_type()) {
        return sourced;
    }
    if told.source_type() == Some("builtin") && kind == ToolKind::Other {
        return mark::BUILTIN;
    }
    kind_mark(&kind)
}

/// What a call's row needs from around it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Around<'a> {
    pub(crate) terminals: &'a HashMap<String, &'a TerminalUpdate>,
    pub(crate) cwd: Option<&'a Path>,
    pub(crate) level: Level,
}

pub(crate) fn row(call: &ToolCallUpdate, around: Around<'_>) -> Marked {
    let told = Told::of(call);
    let kind = call.kind.value().cloned().unwrap_or_default();
    let open = around.level == Level::Full;
    let terminal = terminal_of(call, around.terminals);

    let mut row = Marked::new(mark_of(call), Role::Faint, Name::Text(Vec::new()));
    row.source = source_of(&told);
    row.name = name_of(call, &told, &kind, terminal, around, open);
    if matches!(row.name, Name::Path(_)) {
        row.link = file_of(call, &kind, around.cwd);
    }
    row.note = note_of(call, &told, &kind, terminal, around.cwd);
    if told.role_type() == Some("question") {
        row.answer = answer_of(&told);
    }
    row.note.extend(status_word(call, &kind));
    if open {
        row.body = body_of(call, &told, &kind, terminal, around);
    }
    row
}

/// The file a call on files names first, made absolute against `cwd`.
fn file_of(call: &ToolCallUpdate, kind: &ToolKind, cwd: Option<&Path>) -> Option<PathBuf> {
    if !matches!(
        kind,
        ToolKind::Read | ToolKind::Edit | ToolKind::Delete | ToolKind::Move
    ) {
        return None;
    }
    let path = &call.locations.value()?.first()?.path.0;
    let file = match cwd {
        Some(cwd) if path.is_relative() => cwd.join(path),
        _ => path.clone(),
    };
    file.is_absolute().then_some(file)
}

fn terminal_of<'a>(
    call: &ToolCallUpdate,
    terminals: &'a HashMap<String, &'a TerminalUpdate>,
) -> Option<&'a TerminalUpdate> {
    call.content.value()?.iter().find_map(|item| match item {
        ToolCallContent::Terminal(named) => terminals.get(&*named.terminal_id.0).copied(),
        _ => None,
    })
}

fn source_of(told: &Told<'_>) -> Option<String> {
    match told.source_type()? {
        "mcp" => word(told.source, "server").map(str::to_string),
        "skill" => word(told.source, "name")
            .and_then(|name| name.rsplit_once(':'))
            .map(|(scope, _)| scope.to_string()),
        "agent" => word(told.source, "agentType").map(str::to_string),
        _ => None,
    }
}

fn first_line(call: &ToolCallUpdate) -> Option<u32> {
    let location = call.locations.value()?.first()?;
    Some(location.line?.get())
}

fn name_of(
    call: &ToolCallUpdate,
    told: &Told<'_>,
    kind: &ToolKind,
    terminal: Option<&TerminalUpdate>,
    around: Around<'_>,
    open: bool,
) -> Name {
    let title = call.title.value().map_or("", String::as_str);
    let label = |text: &str| Name::Text(vec![Run::of(Role::Faint, text)]);
    let first_path = || {
        let location = call.locations.value()?.first()?;
        Some(shown_path(&location.path.0, around.cwd))
    };
    match told.role_type() {
        Some("question") => return label(&question_of(told).unwrap_or_else(|| title.to_string())),
        Some("task_report" | "tool_search") => return label(title),
        _ => {}
    }
    match told.source_type() {
        Some("mcp") => {
            let tool = word(told.source, "tool").unwrap_or(title);
            return label(&in_words(tool));
        }
        Some("skill") => {
            let name = word(told.source, "name").unwrap_or(title);
            let bare = name.rsplit_once(':').map_or(name, |(_, bare)| bare);
            return label(&in_words(bare));
        }
        _ => {}
    }
    match kind {
        ToolKind::Execute => {
            let command = terminal
                .and_then(|terminal| terminal.command.value())
                .map_or(title, String::as_str);
            if open {
                Name::Verbatim(printable(command))
            } else {
                Name::Command(command_lines(command))
            }
        }
        ToolKind::Read | ToolKind::Edit | ToolKind::Delete | ToolKind::Move => {
            first_path().map_or_else(|| label(title), Name::Path)
        }
        ToolKind::Search => told
            .query
            .map_or_else(|| label(title), |query| Name::Path(query.to_string())),
        ToolKind::Fetch => told.url.map_or_else(
            || label(title),
            |url| {
                let bare = url.split_once("://").map_or(url, |(_, bare)| bare);
                Name::Path(bare.to_string())
            },
        ),
        ToolKind::SwitchMode => label("Plan"),
        ToolKind::Other if told.source_type() == Some("builtin") => {
            let named = call.name.value().map_or(title, String::as_str);
            label(&in_words(named))
        }
        _ => label(title),
    }
}

fn question_of(told: &Told<'_>) -> Option<String> {
    let questions = told.role?.get("questions")?.as_array()?;
    match questions.as_slice() {
        [] => None,
        [one] => one.get("question")?.as_str().map(str::to_string),
        several => Some(format!("{} questions", several.len())),
    }
}

fn answer_of(told: &Told<'_>) -> Option<String> {
    if told.role?.get("declined").and_then(Value::as_bool) == Some(true) {
        return Some("declined".to_string());
    }
    let answers: Vec<&str> = told
        .role?
        .get("questions")?
        .as_array()?
        .iter()
        .filter_map(|question| question.get("answer")?.as_str())
        .collect();
    (!answers.is_empty()).then(|| answers.join(" · "))
}

fn note_of(
    call: &ToolCallUpdate,
    told: &Told<'_>,
    kind: &ToolKind,
    terminal: Option<&TerminalUpdate>,
    cwd: Option<&Path>,
) -> Vec<Run> {
    let faint = |text: String| Run::of(Role::Faint, text);
    match kind {
        ToolKind::Execute => {
            let Some(exit) = terminal.and_then(|terminal| terminal.exit_status.value()) else {
                return Vec::new();
            };
            match (&exit.signal, exit.exit_code) {
                (Some(signal), _) => vec![Run::of(Role::Attention, signal.clone())],
                (None, Some(code)) if code != 0 => {
                    vec![Run::of(Role::Attention, format!("exit {code}"))]
                }
                _ => Vec::new(),
            }
        }
        ToolKind::Read => {
            let first = u64::from(first_line(call).unwrap_or(1));
            told.last_line
                .filter(|last| *last >= first)
                .map(|last| vec![faint(format!("L{first}–{last}"))])
                .unwrap_or_default()
        }
        ToolKind::Edit => edit_note(&diffs(call, None)),
        ToolKind::Move => call
            .locations
            .value()
            .and_then(|locations| locations.get(1))
            .map(|second| vec![faint(format!("→ {}", shown_path(&second.path.0, cwd)))])
            .unwrap_or_default(),
        ToolKind::Think => told
            .steps
            .map(|steps| vec![faint(format!("{} tools", steps.len()))])
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn edit_note(lines: &[DiffLine]) -> Vec<Run> {
    let files = lines
        .iter()
        .filter(|line| matches!(line, DiffLine::File(_)))
        .count();
    let count = |wanted: char| {
        lines
            .iter()
            .filter(|line| matches!(line, DiffLine::Line { op, .. } if *op == wanted))
            .count()
    };
    let (added, removed) = (count('+'), count('-'));
    let mut note = Vec::new();
    if files > 1 {
        note.push(Run::of(Role::Faint, format!("{files} files ")));
    }
    if added + removed > 0 {
        note.push(Run::of(Role::Added, format!("+{added}")));
        note.push(Run::of(Role::Removed, format!(" −{removed}")));
    }
    note
}

fn status_word(call: &ToolCallUpdate, kind: &ToolKind) -> Option<Run> {
    let status = call.status.value().cloned().unwrap_or_default();
    let plan = *kind == ToolKind::SwitchMode;
    let (word, role) = match status {
        ToolCallStatus::Completed if plan => ("approved".to_string(), Role::Faint),
        ToolCallStatus::Pending | ToolCallStatus::InProgress if plan => {
            ("awaiting approval".to_string(), Role::Attention)
        }
        ToolCallStatus::Pending => ("pending".to_string(), Role::Ghost),
        ToolCallStatus::InProgress => ("running".to_string(), Role::Working),
        ToolCallStatus::Paused => ("paused".to_string(), Role::Attention),
        ToolCallStatus::Failed => ("failed".to_string(), Role::Attention),
        ToolCallStatus::Cancelled => ("cancelled".to_string(), Role::Ghost),
        ToolCallStatus::Other(other) => (other, Role::Ghost),
        _ => return None,
    };
    Some(Run::of(role, word))
}

fn body_of(
    call: &ToolCallUpdate,
    told: &Told<'_>,
    kind: &ToolKind,
    terminal: Option<&TerminalUpdate>,
    around: Around<'_>,
) -> Vec<Body> {
    let text = text_of(call);
    if told.role_type() == Some("question") {
        return questions_body(told);
    }
    match kind {
        ToolKind::Execute => {
            let mut body = Vec::new();
            let elsewhere = terminal
                .and_then(|terminal| terminal.cwd.value())
                .filter(|cwd| Some(cwd.0.as_path()) != around.cwd);
            if let Some(cwd) = elsewhere {
                let ghost = Run::of(Role::Ghost, format!("in {}", cwd.0.display()));
                body.push(Body::Lines(vec![vec![ghost]]));
            }
            match terminal.map(output_of) {
                Some(Err(error)) => {
                    let said = format!("output not decoded: {error}");
                    body.push(Body::Lines(vec![vec![Run::of(Role::Failure, said)]]));
                }
                Some(Ok(output)) if !output.is_empty() => body.extend(log(&output, true)),
                // An agent that owns no terminal sends a command's output as the call's text.
                _ => body.extend(log(&text, true)),
            }
            body
        }
        ToolKind::Read => {
            let first = usize::try_from(first_line(call).unwrap_or(1)).unwrap_or(1);
            let lines: Vec<String> = unfenced(&text).lines().map(printable).collect();
            if lines.is_empty() {
                return Vec::new();
            }
            let hidden = lines.len().saturating_sub(PREVIEW);
            let shown = lines.into_iter().take(PREVIEW).collect();
            more(
                Body::Code {
                    lines: shown,
                    first,
                },
                hidden,
            )
        }
        ToolKind::Edit | ToolKind::Delete => {
            let lines = diffs(call, around.cwd);
            if lines.is_empty() {
                return log(&text, false);
            }
            let hidden = lines.len().saturating_sub(PREVIEW);
            more(
                Body::Diff(lines.into_iter().take(PREVIEW).collect()),
                hidden,
            )
        }
        ToolKind::Fetch | ToolKind::SwitchMode => prose(&text),
        ToolKind::Think => match told.steps {
            Some(steps) => vec![Body::Steps(steps.iter().map(step_line).collect())],
            None => prose(&text),
        },
        _ => log(&text, false),
    }
}

fn more(body: Body, hidden: usize) -> Vec<Body> {
    if hidden == 0 {
        vec![body]
    } else {
        vec![body, Body::More(hidden)]
    }
}

/// A command's output is read from its tail, and any other text from its head.
fn log(text: &str, from_tail: bool) -> Vec<Body> {
    let shown = printable(text);
    let lines: Vec<&str> = shown.trim_end().lines().collect();
    if lines.is_empty() {
        return Vec::new();
    }
    let hidden = lines.len().saturating_sub(PREVIEW);
    let kept = if from_tail {
        &lines[hidden..]
    } else {
        &lines[..lines.len() - hidden]
    };
    let body = Body::Log(kept.join("\n"));
    match (hidden, from_tail) {
        (0, _) => vec![body],
        (_, true) => vec![Body::More(hidden), body],
        (_, false) => vec![body, Body::More(hidden)],
    }
}

fn prose(text: &str) -> Vec<Body> {
    if text.trim().is_empty() {
        Vec::new()
    } else {
        vec![Body::Prose(text.to_string())]
    }
}

/// Adjacent text items are one text, joined with nothing between.
fn text_of(call: &ToolCallUpdate) -> String {
    call.content
        .value()
        .into_iter()
        .flatten()
        .filter_map(|item| match item {
            ToolCallContent::Content(held) => match &held.content {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn output_of(terminal: &TerminalUpdate) -> Result<String, base64::DecodeError> {
    let Some(output) = terminal.output.value() else {
        return Ok(String::new());
    };
    BASE64
        .decode(&output.data)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
}

/// A backend may fence what it read as Markdown code: the fence is not the file's.
fn unfenced(text: &str) -> &str {
    let trimmed = text.trim_end();
    let Some(after) = trimmed.strip_prefix("```") else {
        return text;
    };
    let Some((_, body)) = after.split_once('\n') else {
        return text;
    };
    body.strip_suffix("```").map_or(text, str::trim_end)
}

fn step_line(step: &Value) -> (char, Vec<Run>) {
    let kind: ToolKind = step
        .get("kind")
        .cloned()
        .and_then(|kind| serde_json::from_value(kind).ok())
        .unwrap_or_default();
    let source = step.get("source");
    let mark = source_mark(typed(source)).unwrap_or_else(|| kind_mark(&kind));
    let mut line = Vec::new();
    if let Some(server) = word(source, "server") {
        line.push(Run::of(Role::Ghost, format!("{server} ")));
    }
    let name = step.get("name").and_then(Value::as_str).unwrap_or_default();
    let said = step
        .get("title")
        .and_then(Value::as_str)
        .map_or_else(|| in_words(name), str::to_string);
    line.push(Run::of(Role::Faint, said));
    (mark, line)
}

fn questions_body(told: &Told<'_>) -> Vec<Body> {
    let Some(questions) = told
        .role
        .and_then(|role| role.get("questions"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    for question in questions {
        let asked = question.get("question").and_then(Value::as_str);
        lines.push(vec![Run::of(Role::Dim, asked.unwrap_or_default())]);
        let options = question.get("options").and_then(Value::as_array);
        for option in options.into_iter().flatten() {
            let label = option
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or_default();
            lines.push(vec![Run::of(Role::Faint, format!("  · {label}"))]);
        }
        if let Some(answer) = question.get("answer").and_then(Value::as_str) {
            lines.push(vec![
                Run::of(Role::Ghost, "  → "),
                Run::prose(answer.to_string()),
            ]);
        }
    }
    vec![Body::Lines(lines)]
}

/// A lone bracket or shell keyword says nothing of what ran, so its line is
/// walked past, and each kept line drops its indent.
fn command_lines(command: &str) -> Vec<String> {
    const EMPTY: [&str; 9] = ["(", "{", ")", "}", "do", "then", "else", "fi", "done"];
    let shown = printable(command);
    let kept: Vec<String> = shown
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !EMPTY.contains(line))
        .map(str::to_string)
        .collect();
    if kept.is_empty() {
        vec![shown.trim().to_string()]
    } else {
        kept
    }
}

pub(crate) fn shown_path(path: &Path, cwd: Option<&Path>) -> String {
    cwd.and_then(|cwd| path.strip_prefix(cwd).ok())
        .filter(|inside| !inside.as_os_str().is_empty())
        .unwrap_or(path)
        .display()
        .to_string()
}

/// Split at `_`, `-` and a capital after a small letter, the first letter raised.
pub(crate) fn in_words(name: &str) -> String {
    let mut words = String::new();
    let mut before: Option<char> = None;
    for letter in name.chars() {
        let separator = matches!(letter, '_' | '-' | ' ');
        let boundary =
            separator || (letter.is_uppercase() && before.is_some_and(char::is_lowercase));
        if boundary && !words.is_empty() && !words.ends_with(' ') {
            words.push(' ');
        }
        if !separator {
            if words.is_empty() {
                words.extend(letter.to_uppercase());
            } else {
                words.extend(letter.to_lowercase());
            }
        }
        before = Some(letter);
    }
    words
}

/// The call's diffs as lines. A file is named only once there are several.
pub(crate) fn diffs(call: &ToolCallUpdate, cwd: Option<&Path>) -> Vec<DiffLine> {
    let mut lines = Vec::new();
    for item in call.content.value().into_iter().flatten() {
        let ToolCallContent::Diff(diff) = item else {
            continue;
        };
        let unplaced: Vec<&Path> = diff
            .changes
            .iter()
            .filter(|change| {
                let marked = change
                    .meta
                    .as_ref()
                    .and_then(|meta| meta.get(key::DIFF_CHANGE));
                marked.and_then(|marked| marked.get("unplaced")) == Some(&Value::Bool(true))
            })
            .filter_map(|change| match &change.operation {
                DiffChangeOperation::Add(at)
                | DiffChangeOperation::Delete(at)
                | DiffChangeOperation::Modify(at) => Some(at.path.0.as_path()),
                DiffChangeOperation::Move(pair) | DiffChangeOperation::Copy(pair) => {
                    Some(pair.path.0.as_path())
                }
                _ => None,
            })
            .collect();
        if let Some(patch) = &diff.patch {
            read_patch(&patch.text, &unplaced, cwd, &mut lines);
        }
    }
    let files = lines
        .iter()
        .filter(|line| matches!(line, DiffLine::File(_)))
        .count();
    if files < 2 {
        lines.retain(|line| !matches!(line, DiffLine::File(_)));
    }
    lines
}

fn hunk_starts(header: &str) -> (u32, u32) {
    let mut starts = header.split(' ').take(2).map(|range| {
        let digits = range.trim_start_matches(['-', '+']);
        digits.split(',').next().and_then(|at| at.parse().ok())
    });
    let old = starts.next().flatten().unwrap_or(1);
    let new = starts.next().flatten().unwrap_or(1);
    (old, new)
}

/// The path a `diff --git` line names twice with a space between, when it
/// does: a patch with no `---` or `+++` line, as a rename's, names it nowhere else.
fn named_twice(header: &str) -> &str {
    let half = header.len() / 2;
    match (header.get(..half), header.get(half + 1..)) {
        (Some(first), Some(second)) if first == second => first,
        _ => header,
    }
}

fn read_patch(patch: &str, unplaced: &[&Path], cwd: Option<&Path>, lines: &mut Vec<DiffLine>) {
    let (mut old, mut new) = (0_u32, 0_u32);
    let mut placed = true;
    let mut in_hunk = false;
    let mut hunks = 0;
    for line in patch.lines() {
        let named = line
            .strip_prefix("--- ")
            .or_else(|| line.strip_prefix("+++ "))
            .filter(|named| !in_hunk && *named != "/dev/null");
        if let Some(twice) = line.strip_prefix("diff --git ") {
            let file = Path::new(named_twice(twice));
            placed = !unplaced.contains(&file);
            lines.push(DiffLine::File(shown_path(file, cwd)));
            in_hunk = false;
            hunks = 0;
        } else if let Some(named) = named {
            // A path may hold spaces, and only these two lines carry it alone.
            let file = Path::new(named);
            placed = !unplaced.contains(&file);
            if let Some(DiffLine::File(shown)) = lines.last_mut() {
                *shown = shown_path(file, cwd);
            }
        } else if let Some(header) = line.strip_prefix("@@ ") {
            (old, new) = hunk_starts(header);
            if hunks > 0 {
                lines.push(DiffLine::Gap);
            }
            hunks += 1;
            in_hunk = true;
        } else if in_hunk {
            let (op, text) = match line.chars().next() {
                Some(op @ ('+' | '-' | ' ')) => (op, &line[1..]),
                Some('\\') => continue,
                _ => (' ', line),
            };
            let at = if op == '-' { old } else { new };
            lines.push(DiffLine::Line {
                number: placed.then_some(at),
                op,
                text: printable(text),
            });
            if op != '+' {
                old += 1;
            }
            if op != '-' {
                new += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn call(sent: Value) -> ToolCallUpdate {
        serde_json::from_value(sent).expect("a call decodes")
    }

    fn drawn(sent: Value, level: Level) -> Marked {
        let terminals = HashMap::new();
        row(
            &call(sent),
            Around {
                terminals: &terminals,
                cwd: Some(Path::new("/work/uniji")),
                level,
            },
        )
    }

    fn said(runs: &[Run]) -> String {
        runs.iter().map(|run| run.text.as_str()).collect()
    }

    fn label(text: &str) -> Name {
        Name::Text(vec![Run::of(Role::Faint, text)])
    }

    #[test]
    fn a_terminal_whose_output_does_not_decode_says_so() {
        let sent = json!({
            "toolCallId": "c1", "title": "ls", "kind": "execute", "status": "completed",
            "content": [
                {"type": "terminal", "terminalId": "t1"},
                {"type": "content", "content": {"type": "text", "text": "the call's text"}},
            ],
        });
        let shown = |data: &str| {
            let terminal: TerminalUpdate = serde_json::from_value(json!({
                "terminalId": "t1", "output": {"data": data},
            }))
            .expect("a terminal decodes");
            let terminals = HashMap::from([("t1".to_string(), &terminal)]);
            let around = Around {
                terminals: &terminals,
                cwd: Some(Path::new("/work/uniji")),
                level: Level::Full,
            };
            row(&call(sent.clone()), around).body
        };

        assert_eq!(shown("b2sK"), [Body::Log("ok".to_string())]);
        let refused = shown("not base64!");
        let [Body::Lines(lines)] = refused.as_slice() else {
            panic!("one line says the output did not decode");
        };
        assert_eq!(lines[0][0].ink.role, Some(Role::Failure));
        assert!(
            said(&lines[0]).starts_with("output not decoded: "),
            "{lines:?}"
        );
    }

    #[test]
    fn a_name_in_words_splits_at_marks_and_capitals() {
        assert_eq!(in_words("evaluate_javascript"), "Evaluate javascript");
        assert_eq!(in_words("RenderPreview"), "Render preview");
        assert_eq!(in_words("atomic-commits"), "Atomic commits");
        assert_eq!(in_words("search"), "Search");
        assert_eq!(in_words(""), "");
    }

    #[test]
    fn a_read_names_its_path_from_the_session_and_notes_its_range() {
        let row = drawn(
            json!({
                "toolCallId": "c1", "title": "Read src/lib.rs (40 - 79)", "kind": "read",
                "status": "completed",
                "locations": [{"path": "/work/uniji/src/lib.rs", "line": 40}],
                "_meta": {"sh.uniji/toolCall": {"lastLine": 79, "source": {"type": "builtin"}}},
            }),
            Level::Detailed,
        );
        assert_eq!(row.mark, mark::READ);
        assert_eq!(row.name, Name::Path("src/lib.rs".to_string()));
        assert_eq!(said(&row.note), "L40–79");
        assert_eq!(row.source, None);
        assert_eq!(row.body, []);
    }

    #[test]
    fn a_source_outranks_the_kind_and_a_role_the_source() {
        let mcp = drawn(
            json!({
                "toolCallId": "c1", "title": "mcp__notes__search_notes", "kind": "other",
                "status": "failed",
                "_meta": {"sh.uniji/toolCall": {"source": {
                    "type": "mcp", "server": "notes", "tool": "search_notes",
                }}},
            }),
            Level::Detailed,
        );
        assert_eq!(mcp.mark, mark::MCP);
        assert_eq!(mcp.source.as_deref(), Some("notes"));
        assert_eq!(mcp.name, label("Search notes"));
        assert_eq!(said(&mcp.note), "failed");

        let question = drawn(
            json!({
                "toolCallId": "c2", "title": "Asking for your input", "kind": "other",
                "status": "completed",
                "_meta": {"sh.uniji/toolCall": {
                    "source": {"type": "builtin"},
                    "role": {"type": "question", "questions": [
                        {"question": "Does the line stay?", "answer": "Works"},
                    ]},
                }},
            }),
            Level::Minimal,
        );
        assert_eq!(question.mark, mark::ASK);
        assert_eq!(question.name, label("Does the line stay?"));
        assert_eq!(question.answer.as_deref(), Some("Works"));

        let builtin = drawn(
            json!({
                "toolCallId": "c3", "name": "ToolSearch", "title": "ToolSearch", "kind": "other",
                "_meta": {"sh.uniji/toolCall": {"source": {"type": "builtin"}}},
            }),
            Level::Detailed,
        );
        assert_eq!(builtin.mark, mark::BUILTIN);
        assert_eq!(builtin.name, label("Tool search"));
        assert_eq!(said(&builtin.note), "pending");
    }

    #[test]
    fn a_command_closes_to_the_lines_that_carry_content() {
        let script = "(\n  cd crates/uniji-tui\n  cargo test --test integration\n)";
        let sent =
            json!({"toolCallId": "c1", "title": script, "kind": "execute", "status": "completed"});
        let closed = drawn(sent.clone(), Level::Detailed);
        assert_eq!(
            closed.name,
            Name::Command(vec![
                "cd crates/uniji-tui".to_string(),
                "cargo test --test integration".to_string(),
            ])
        );
        let open = drawn(sent, Level::Full);
        assert_eq!(open.name, Name::Verbatim(script.to_string()));
    }

    #[test]
    fn an_edit_counts_its_lines_and_opens_to_its_diff() {
        let patch = [
            "diff --git /work/uniji/a.rs /work/uniji/a.rs",
            "--- /work/uniji/a.rs",
            "+++ /work/uniji/a.rs",
            "@@ -41,3 +41,4 @@",
            " if warm {",
            "-    wait();",
            "+    wait_for(600);",
            "+    say();",
            " }",
            "@@ -90,1 +91,1 @@",
            "-old",
            "+new",
            "\\ No newline at end of file",
        ]
        .join("\n");
        let sent = json!({
            "toolCallId": "c1", "title": "Edit a.rs", "kind": "edit", "status": "completed",
            "locations": [{"path": "/work/uniji/a.rs"}],
            "content": [{
                "type": "diff",
                "changes": [{"operation": "modify", "path": "/work/uniji/a.rs", "fileType": "text"}],
                "patch": {"format": "git_patch", "text": patch},
            }],
        });
        let closed = drawn(sent.clone(), Level::Detailed);
        assert_eq!(closed.name, Name::Path("a.rs".to_string()));
        assert_eq!(said(&closed.note), "+3 −2");

        let open = drawn(sent.clone(), Level::Full);
        let [Body::Diff(lines)] = open.body.as_slice() else {
            panic!("one diff: {:?}", open.body);
        };
        let numbered: Vec<(Option<u32>, char)> = lines
            .iter()
            .filter_map(|line| match line {
                DiffLine::Line { number, op, .. } => Some((*number, *op)),
                _ => None,
            })
            .collect();
        assert_eq!(
            numbered,
            [
                (Some(41), ' '),
                (Some(42), '-'),
                (Some(42), '+'),
                (Some(43), '+'),
                (Some(44), ' '),
                (Some(90), '-'),
                (Some(91), '+'),
            ]
        );
        assert!(matches!(lines[5], DiffLine::Gap), "a gap parts two hunks");

        let mut unplaced = sent.clone();
        unplaced["content"][0]["changes"][0]["_meta"] =
            json!({"sh.uniji/diffChange": {"unplaced": true}});
        let numbered = diffs(&call(unplaced), None)
            .into_iter()
            .filter(|line| {
                matches!(
                    line,
                    DiffLine::Line {
                        number: Some(_),
                        ..
                    }
                )
            })
            .count();
        assert_eq!(
            numbered, 0,
            "a change the wire marks unplaced numbers no line"
        );
    }

    #[test]
    fn a_diff_names_a_path_that_holds_spaces() {
        let changed = |name: &str, unplaced: bool| {
            let file = format!("/work/uniji/My Project/{name}");
            let patch = [
                format!("diff --git {file} {file}"),
                format!("--- {file}"),
                format!("+++ {file}"),
                "@@ -3,1 +3,1 @@".to_string(),
                "--- a removed line that reads as a header".to_string(),
                "+new".to_string(),
            ]
            .join("\n");
            let mut change = json!({"operation": "modify", "path": file});
            if unplaced {
                change["_meta"] = json!({"sh.uniji/diffChange": {"unplaced": true}});
            }
            json!({
                "type": "diff", "changes": [change],
                "patch": {"format": "git_patch", "text": patch},
            })
        };
        let lines = diffs(
            &call(json!({
                "toolCallId": "c1", "kind": "edit",
                "content": [changed("a.rs", false), changed("b c.rs", true)],
            })),
            Some(Path::new("/work/uniji")),
        );
        let read: Vec<(String, Option<u32>)> = lines
            .iter()
            .map(|line| match line {
                DiffLine::File(path) => (path.clone(), None),
                DiffLine::Line { number, op, .. } => (op.to_string(), *number),
                DiffLine::Gap => ("gap".to_string(), None),
            })
            .collect();
        assert_eq!(
            read,
            [
                ("My Project/a.rs".to_string(), None),
                ("-".to_string(), Some(3)),
                ("+".to_string(), Some(3)),
                ("My Project/b c.rs".to_string(), None),
                ("-".to_string(), None),
                ("+".to_string(), None),
            ],
            "each file is named whole, and the unplaced one numbers no line"
        );
        assert_eq!(named_twice("/a b/c.rs /a b/c.rs"), "/a b/c.rs");
        assert_eq!(named_twice("/old.rs /new.rs"), "/old.rs /new.rs");
    }

    #[test]
    fn a_read_opens_to_its_text_unfenced_and_cut_to_the_preview() {
        let lines: Vec<String> = (1..=20).map(|line| format!("line {line}")).collect();
        let text = lines.join("\n") + "\n";
        let open = drawn(
            json!({
                "toolCallId": "c1", "title": "Read a.rs", "kind": "read", "status": "completed",
                "locations": [{"path": "/elsewhere/a.rs", "line": 7}],
                "content": [{"type": "content", "content": {
                    "type": "text", "text": format!("```rust\n{text}```"),
                }}],
            }),
            Level::Full,
        );
        assert_eq!(open.name, Name::Path("/elsewhere/a.rs".to_string()));
        let [Body::Code { lines, first }, Body::More(hidden)] = open.body.as_slice() else {
            panic!("code and what it leaves out: {:?}", open.body);
        };
        assert_eq!((lines.len(), *first, *hidden), (PREVIEW, 7, 4));
        assert_eq!(lines[0], "line 1");
    }
}
