//! The calls ending background work that can follow a bot's answer without making it commentary.
//! `extendTaskTeardown` in Orca's `turn-reply-task-teardown.ts`

use std::collections::HashSet;

use serde_json::Value;

enum Step {
    KillTask(String),
    LookUpTask(String),
    ListTasks,
    KillSubagents,
    ListSubagents,
    Stop,
    FindStop,
}

#[derive(Debug, Default)]
struct Subagents {
    killed: bool,
    listed: bool,
}

/// The calls read so far, from the run's end backwards.
#[derive(Debug, Default)]
pub(crate) struct Teardown {
    killed: HashSet<String>,
    awaiting_kill: HashSet<String>,
    listed_tasks: bool,
    subagents: Subagents,
    stopped: bool,
}

impl Teardown {
    /// Takes the call before those held, or answers `false` for one that is other work.
    pub(crate) fn takes(&mut self, call: &Value) -> bool {
        let succeeded = call["state"] == "completed"
            && call["exitCode"].as_i64().unwrap_or_default() == 0
            && call["mcpIdentity"].is_null();
        let Some(step) = step(call).filter(|_| succeeded) else {
            return false;
        };
        match step {
            Step::KillTask(task) => {
                self.awaiting_kill.remove(&task);
                self.killed.insert(task);
            }
            Step::LookUpTask(task) => {
                if !self.killed.contains(&task) {
                    self.awaiting_kill.insert(task);
                }
            }
            Step::ListTasks => self.listed_tasks = true,
            Step::KillSubagents => self.subagents.killed = true,
            Step::ListSubagents => self.subagents.listed = true,
            Step::Stop => self.stopped = true,
            Step::FindStop => return self.stopped,
        }
        true
    }

    /// Whether a lookup among the calls has no kill of its kind, which makes it other work.
    pub(crate) fn only_looks(&self) -> bool {
        !self.awaiting_kill.is_empty()
            || (self.listed_tasks && self.killed.is_empty())
            || (self.subagents.listed && !self.subagents.killed)
    }
}

fn step(call: &Value) -> Option<Step> {
    let name = call["name"].as_str()?.trim().to_lowercase();
    let name = name.strip_prefix("default_api:").unwrap_or(&name);
    if matches!(name, "taskstop" | "task_stop" | "killshell" | "kill_shell") {
        return Some(Step::Stop);
    }
    let input = &call["input"];
    if matches!(name, "toolsearch" | "tool_search") {
        let query = input["query"].as_str()?.trim().to_lowercase();
        let found = query.strip_prefix("select:")?.trim();
        return matches!(found, "taskstop" | "task_stop" | "killshell" | "kill_shell")
            .then_some(Step::FindStop);
    }
    let action = input["Action"].as_str().or(input["action"].as_str())?;
    let action = action.trim().to_lowercase();
    // `Kill task <id>` and `Task status: <id>` name what they act on.
    let titled = |title: &str| {
        name.strip_prefix(title)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', ':']))
    };
    let managed = name.replace(['_', '-', ' '], "");
    if managed == "managetask"
        || name == "list tasks"
        || titled("task status")
        || titled("kill task")
    {
        let task = ["TaskId", "taskId", "task_id"]
            .iter()
            .find_map(|key| input[key].as_str())
            .map(|task| task.trim().to_string())
            .filter(|task| !task.is_empty());
        return match action.as_str() {
            "list" => Some(Step::ListTasks),
            "kill" => task.map(Step::KillTask),
            "status" => task.map(Step::LookUpTask),
            _ => None,
        };
    }
    let subagents = matches!(managed.as_str(), "managesubagent" | "managesubagents")
        || name == "list subagents"
        || [
            "kill subagent",
            "kill subagents",
            "kill all subagent",
            "kill all subagents",
        ]
        .iter()
        .any(|title| titled(title));
    match action.as_str() {
        "kill" | "kill_all" if subagents => Some(Step::KillSubagents),
        "list" if subagents => Some(Step::ListSubagents),
        _ => None,
    }
}
