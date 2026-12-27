//! The prompt-reachable cases of the coverage manifest, one live scenario each.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::PathBuf;

use serde::Serialize;

/// A model that took another path gets this many more tries before its case reads `uncovered`.
pub const MAX_RETRIES: u32 = 2;

/// Spent tokens past which a run starts no further attempt.
pub const DEFAULT_BUDGET: u64 = 1_000_000;

/// How a permission request is answered.
// The recorder answers each kind in its own way, so a new one must fail its build.
#[allow(clippy::exhaustive_enums)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Permission {
    /// An option that allows is chosen.
    Allow,
    /// An option that rejects is chosen.
    Reject,
    /// The recording stops on the request, leaving it unanswered.
    Leave,
}

/// One prompt sent to a live agent, and the case it should show.
#[derive(Debug, Clone, Serialize)]
pub struct Scenario {
    /// Its name in the catalog.
    pub id: &'static str,
    /// The one case this scenario exists to show.
    pub case: &'static str,
    /// `{url}` reads as a loopback page the recorder serves.
    pub prompt: &'static str,
    /// Files written to the workspace first, as path and content.
    pub seed: &'static [(&'static str, &'static str)],
    /// The agent's permission mode for the session.
    pub mode: &'static str,
    /// The answer to a permission request.
    pub permission: Permission,
    /// Sends `session/cancel` once a tool call is under way.
    pub cancel: bool,
}

const fn scenario(id: &'static str, case: &'static str, prompt: &'static str) -> Scenario {
    Scenario {
        id,
        case,
        prompt,
        seed: &[],
        mode: "default",
        permission: Permission::Allow,
        cancel: false,
    }
}

const NOTES: &[(&str, &str)] = &[("notes.txt", "Lanterns line the harbour wall.\n")];

/// The catalog for Claude over ACP.
pub const ACP_CLAUDE: &[Scenario] = &[
    scenario(
        "prose",
        "prose",
        "Using no tool, reply with one sentence about lighthouses.",
    ),
    scenario(
        "end-turn",
        "turn.end_turn",
        "Using no tool, reply with the word ready.",
    ),
    scenario(
        "multiple-chunks",
        "streaming.multiple-chunks",
        "Using no tool, write three short paragraphs about how lighthouses guided ships.",
    ),
    scenario(
        "reasoning",
        "reasoning",
        "Think it through step by step before answering, using no tool: how many minutes are in a week?",
    ),
    Scenario {
        seed: NOTES,
        ..scenario(
            "read",
            "tool.read",
            "Read notes.txt with your file-reading tool, then reply with its first word.",
        )
    },
    Scenario {
        seed: NOTES,
        ..scenario(
            "completed",
            "tool.completed",
            "Read notes.txt with your file-reading tool, then reply with its last word.",
        )
    },
    Scenario {
        seed: NOTES,
        ..scenario(
            "announced-before-updated",
            "tool.order.announced-before-updated",
            "Read notes.txt with your file-reading tool, then reply with how many words it holds.",
        )
    },
    Scenario {
        seed: NOTES,
        ..scenario(
            "updated-before-ended",
            "tool.order.updated-before-ended",
            "Read notes.txt with your file-reading tool, then reply with its second word.",
        )
    },
    Scenario {
        seed: &[("colour.txt", "The door is red.\n")],
        ..scenario(
            "edit",
            "tool.edit",
            "In colour.txt, change the word red to blue with your file-editing tool, then reply done.",
        )
    },
    scenario(
        "execute",
        "tool.execute",
        "Run the shell command `echo ready` with your shell tool, then reply with its output.",
    ),
    scenario(
        "answered",
        "permission.answered",
        "Run the shell command `echo allowed` with your shell tool, then reply with its output.",
    ),
    Scenario {
        seed: &[
            ("north.txt", "Gulls circle the pier.\n"),
            ("south.txt", "Boats rest in the harbour.\n"),
        ],
        ..scenario(
            "search",
            "tool.search",
            "Use your content-search tool to find which file here holds the word harbour, then reply with its name.",
        )
    },
    scenario(
        "fetch",
        "tool.fetch",
        "Fetch {url} with your web-fetch tool, then reply with the word the page names.",
    ),
    scenario(
        "think",
        "tool.think",
        "Use your todo-list tool to record two items, sweep and mop, then reply done.",
    ),
    scenario(
        "switch-mode",
        "tool.switch_mode",
        "Enter plan mode with your plan-mode tool, then reply planning.",
    ),
    Scenario {
        seed: &[(
            "book.ipynb",
            r#"{"cells":[{"cell_type":"code","execution_count":null,"id":"a1","metadata":{},"outputs":[],"source":["print(1)"]}],"metadata":{},"nbformat":4,"nbformat_minor":5}"#,
        )],
        ..scenario(
            "other",
            "tool.other",
            "Use your notebook-editing tool to replace the source of the first cell of book.ipynb with print(2), then reply done.",
        )
    },
    scenario(
        "failed",
        "tool.failed",
        "Run the shell command `cat missing.txt` with your shell tool, then reply with what happened.",
    ),
    Scenario {
        permission: Permission::Reject,
        ..scenario(
            "rejected",
            "permission.rejected",
            "Run the shell command `touch made.txt` with your shell tool, then reply with what happened.",
        )
    },
    Scenario {
        permission: Permission::Leave,
        ..scenario(
            "pending",
            "permission.pending",
            "Run the shell command `touch waiting.txt` with your shell tool.",
        )
    },
    Scenario {
        cancel: true,
        ..scenario(
            "cancelled",
            "turn.cancelled",
            "Run the shell command `sleep 30` with your shell tool, then reply slept.",
        )
    },
];

/// The scenarios a combination runs, or `None` for one with no live driver.
pub fn scenarios_for(combination: &str) -> Option<&'static [Scenario]> {
    match combination {
        "acp-claude" => Some(ACP_CLAUDE),
        _ => None,
    }
}

/// One try of a scenario whose spend is known, recorded or not.
#[derive(Debug, Clone)]
pub struct Outcome {
    /// The cases its recording shows.
    pub shown: BTreeSet<String>,
    /// Tokens it spent.
    pub tokens: u64,
    /// The recording.
    pub tape: PathBuf,
    /// Why the try produced no recording to judge.
    pub failure: Option<String>,
}

/// Records one try of a scenario in a freshly seeded workspace. `attempt` counts from 0.
/// An error means the try's spend is unknown, and stops the run.
pub trait Attempt {
    /// Runs `scenario` once.
    fn attempt(
        &mut self,
        scenario: &Scenario,
        attempt: u32,
    ) -> impl Future<Output = anyhow::Result<Outcome>>;
}

/// Whether a scenario's case was shown.
// A case is shown or it is not.
#[allow(clippy::exhaustive_enums)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// A recording shows it.
    Covered,
    /// No recording shows it.
    Uncovered,
}

/// What a scenario's tries came to.
#[derive(Debug, Clone, Serialize)]
pub struct Reading {
    /// The scenario's id.
    pub scenario: &'static str,
    /// The case it exists to show.
    pub case: &'static str,
    /// Whether the case was shown.
    pub status: Status,
    /// Tries after the first.
    pub retries: u32,
    /// Tries that produced no recording.
    pub failures: u32,
    /// Tokens spent on it.
    pub tokens: u64,
    /// The recording that shows the case, which an earlier scenario may have made.
    pub tape: Option<PathBuf>,
    /// Why it reads that way.
    pub detail: String,
}

/// What a run of a catalog came to.
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    /// The combination that was run.
    pub combination: String,
    /// The spend past which no further try starts.
    pub budget: u64,
    /// Tokens spent.
    pub spent: u64,
    /// Prompts sent.
    pub prompts: u32,
    /// Tries that produced a recording; a run with none read nothing.
    pub recorded: u32,
    /// Scenarios whose every try failed, so the run holds no reading of their case.
    pub unread: u32,
    /// Why the run stopped short of the catalog, when it did.
    pub stopped: Option<String>,
    /// One reading per scenario that ran.
    pub readings: Vec<Reading>,
    /// Every case any try showed, with the first recording that showed it.
    pub shown: BTreeMap<String, PathBuf>,
}

/// Runs the selected combination's scenarios. No selection is an error that sends no prompt.
///
/// # Errors
///
/// Nothing was selected, or the selection has no catalog.
pub async fn run<A: Attempt>(
    selection: Option<&str>,
    budget: u64,
    agent: &mut A,
) -> anyhow::Result<Report> {
    let Some(combination) = selection else {
        anyhow::bail!("no combination selected, so no prompt was sent");
    };
    let Some(scenarios) = scenarios_for(combination) else {
        anyhow::bail!("{combination} has no live scenario driver");
    };
    Ok(run_scenarios(combination, scenarios, budget, agent).await)
}

/// Runs `scenarios` in order, within `budget`.
pub async fn run_scenarios<A: Attempt>(
    combination: &str,
    scenarios: &[Scenario],
    budget: u64,
    agent: &mut A,
) -> Report {
    let mut report = Report {
        combination: combination.to_string(),
        budget,
        spent: 0,
        prompts: 0,
        recorded: 0,
        unread: 0,
        stopped: None,
        readings: Vec::new(),
        shown: BTreeMap::new(),
    };
    for scenario in scenarios {
        let reading = if let Some(stopped) = &report.stopped {
            uncovered(scenario, 0, 0, 0, stopped.clone())
        } else if let Some(tape) = report.shown.get(scenario.case) {
            Reading {
                scenario: scenario.id,
                case: scenario.case,
                status: Status::Covered,
                retries: 0,
                failures: 0,
                tokens: 0,
                tape: Some(tape.clone()),
                detail: "shown by an earlier scenario of this run; not prompted".into(),
            }
        } else {
            run_one(scenario, budget, agent, &mut report).await
        };
        report.readings.push(reading);
    }
    report
}

async fn run_one<A: Attempt>(
    scenario: &Scenario,
    budget: u64,
    agent: &mut A,
    report: &mut Report,
) -> Reading {
    let mut tokens = 0;
    let mut failures = 0;
    let mut missed = String::from("the model took another path");
    for attempt in 0..=MAX_RETRIES {
        let retries = attempt.saturating_sub(1);
        if report.spent >= budget {
            let stopped = format!("token budget of {budget} reached at {} spent", report.spent);
            report.stopped = Some(stopped.clone());
            return uncovered(scenario, retries, failures, tokens, stopped);
        }
        report.prompts += 1;
        match agent.attempt(scenario, attempt).await {
            Err(error) => {
                let stopped = format!("a try failed with its spend unknown: {error:#}");
                report.stopped = Some(stopped.clone());
                return uncovered(scenario, attempt, failures + 1, tokens, stopped);
            }
            Ok(outcome) => {
                tokens += outcome.tokens;
                report.spent += outcome.tokens;
                if let Some(failure) = outcome.failure {
                    failures += 1;
                    missed = failure;
                    continue;
                }
                report.recorded += 1;
                for case in &outcome.shown {
                    report
                        .shown
                        .entry(case.clone())
                        .or_insert_with(|| outcome.tape.clone());
                }
                if outcome.shown.contains(scenario.case) {
                    return Reading {
                        scenario: scenario.id,
                        case: scenario.case,
                        status: Status::Covered,
                        retries: attempt,
                        failures,
                        tokens,
                        tape: Some(outcome.tape),
                        detail: String::new(),
                    };
                }
            }
        }
    }
    if failures > MAX_RETRIES {
        report.unread += 1;
    }
    uncovered(
        scenario,
        MAX_RETRIES,
        failures,
        tokens,
        format!("not shown after {} tries: {missed}", MAX_RETRIES + 1),
    )
}

fn uncovered(
    scenario: &Scenario,
    retries: u32,
    failures: u32,
    tokens: u64,
    detail: String,
) -> Reading {
    Reading {
        scenario: scenario.id,
        case: scenario.case,
        status: Status::Uncovered,
        retries,
        failures,
        tokens,
        tape: None,
        detail,
    }
}
