use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;

use uniji_probe::scenarios::{
    ACP_CLAUDE, Attempt, MAX_RETRIES, Outcome, Scenario, Status, run, run_scenarios,
};

enum Try {
    Shows(Vec<&'static str>),
    /// Failed with its spend known.
    Fails(&'static str),
    /// Failed with its spend unknown.
    Lost(&'static str),
}

/// Answers each try from a script, in order.
#[derive(Default)]
struct FakeWire {
    script: VecDeque<Try>,
    tokens: u64,
    tries: Vec<(&'static str, u32)>,
}

impl FakeWire {
    fn new(script: Vec<Try>, tokens: u64) -> Self {
        Self {
            script: script.into(),
            tokens,
            tries: Vec::new(),
        }
    }
}

impl Attempt for FakeWire {
    fn attempt(
        &mut self,
        scenario: &Scenario,
        attempt: u32,
    ) -> impl Future<Output = anyhow::Result<Outcome>> {
        self.tries.push((scenario.id, attempt));
        let tokens = self.tokens;
        let tape = PathBuf::from(format!("{}-{attempt}.tape.jsonl", scenario.id));
        let outcome = |shown: Vec<&str>, failure: Option<&str>| Outcome {
            shown: shown.into_iter().map(String::from).collect(),
            tokens,
            tape,
            failure: failure.map(String::from),
        };
        std::future::ready(
            match self.script.pop_front().unwrap_or(Try::Shows(Vec::new())) {
                Try::Shows(shown) => Ok(outcome(shown, None)),
                Try::Fails(why) => Ok(outcome(Vec::new(), Some(why))),
                Try::Lost(why) => Err(anyhow::anyhow!(why)),
            },
        )
    }
}

fn only(id: &str) -> Vec<Scenario> {
    ACP_CLAUDE.iter().filter(|s| s.id == id).cloned().collect()
}

#[tokio::test]
async fn no_selection_sends_no_prompt() {
    let mut wire = FakeWire::default();
    let error = run(None, 1_000_000, &mut wire).await.expect_err("refused");
    assert!(error.to_string().contains("no prompt was sent"), "{error}");
    assert_eq!(wire.tries, Vec::new());
}

#[tokio::test]
async fn a_combination_without_a_driver_sends_no_prompt() {
    let mut wire = FakeWire::default();
    assert!(
        run(Some("hermes-native"), 1_000_000, &mut wire)
            .await
            .is_err()
    );
    assert_eq!(wire.tries, Vec::new());
}

#[tokio::test]
async fn a_case_shown_on_retry_reads_covered_with_its_retry_count() {
    let mut wire = FakeWire::new(
        vec![Try::Shows(vec!["prose"]), Try::Shows(vec!["tool.read"])],
        10,
    );
    let report = run_scenarios("acp-claude", &only("read"), 1_000, &mut wire).await;
    let reading = &report.readings[0];
    assert_eq!(reading.status, Status::Covered);
    assert_eq!(reading.retries, 1);
    assert_eq!(reading.tokens, 20);
    assert_eq!(reading.tape, Some(PathBuf::from("read-1.tape.jsonl")));
    assert_eq!(report.prompts, 2);
}

#[tokio::test]
async fn a_case_still_missing_after_the_retries_reads_uncovered() {
    let mut wire = FakeWire::new(
        vec![
            Try::Shows(vec!["prose"]),
            Try::Fails("agent exited"),
            Try::Shows(vec![]),
        ],
        10,
    );
    let report = run_scenarios("acp-claude", &only("read"), 1_000, &mut wire).await;
    let reading = &report.readings[0];
    assert_eq!(reading.status, Status::Uncovered);
    assert_eq!(reading.retries, MAX_RETRIES);
    assert!(
        reading.detail.starts_with("not shown after 3 tries"),
        "{}",
        reading.detail
    );
    assert_eq!(wire.tries.len(), 3);
    assert_eq!(report.recorded, 2);
    assert_eq!(reading.failures, 1);
    assert_eq!(report.spent, 30);
    assert_eq!(report.unread, 0);
}

#[tokio::test]
async fn a_scenario_whose_every_try_failed_is_unread() {
    let mut wire = FakeWire::new(
        vec![
            Try::Fails("no recipe"),
            Try::Fails("no recipe"),
            Try::Fails("no recipe"),
        ],
        5,
    );
    let report = run_scenarios("acp-claude", &only("read"), 1_000, &mut wire).await;
    assert_eq!(report.unread, 1);
    assert_eq!(report.spent, 15);
    assert!(
        report.readings[0].detail.ends_with("no recipe"),
        "{}",
        report.readings[0].detail
    );
}

#[tokio::test]
async fn a_try_whose_spend_is_unknown_stops_the_run() {
    let scenarios: Vec<Scenario> = [only("read"), only("edit")].concat();
    let mut wire = FakeWire::new(vec![Try::Lost("the recorder passed its deadline")], 5);
    let report = run_scenarios("acp-claude", &scenarios, 1_000, &mut wire).await;
    assert_eq!(wire.tries, vec![("read", 0)]);
    let stopped = report.stopped.expect("stopped");
    assert!(stopped.contains("spend unknown"), "{stopped}");
    assert_eq!(report.readings[1].detail, stopped);
}

#[tokio::test]
async fn a_case_an_earlier_scenario_showed_is_not_prompted() {
    let scenarios: Vec<Scenario> = [only("prose"), only("end-turn")].concat();
    let mut wire = FakeWire::new(vec![Try::Shows(vec!["prose", "turn.end_turn"])], 10);
    let report = run_scenarios("acp-claude", &scenarios, 1_000, &mut wire).await;
    assert_eq!(wire.tries, vec![("prose", 0)]);
    assert_eq!(report.readings[1].status, Status::Covered);
    assert_eq!(
        report.readings[1].tape,
        Some(PathBuf::from("prose-0.tape.jsonl"))
    );
}

#[tokio::test]
async fn a_run_stops_and_reports_once_its_budget_is_spent() {
    let scenarios: Vec<Scenario> = [only("prose"), only("read"), only("edit")].concat();
    let mut wire = FakeWire::new(vec![Try::Shows(vec!["prose"])], 600);
    let report = run_scenarios("acp-claude", &scenarios, 500, &mut wire).await;
    assert_eq!(wire.tries, vec![("prose", 0)]);
    assert_eq!(report.spent, 600);
    let stopped = report.stopped.expect("stopped");
    assert!(stopped.contains("token budget of 500"), "{stopped}");
    for reading in &report.readings[1..] {
        assert_eq!(reading.status, Status::Uncovered);
        assert_eq!(reading.detail, stopped);
    }
}

#[test]
fn each_scenario_shows_one_case_and_no_two_share_one() {
    let cases: BTreeSet<&str> = ACP_CLAUDE.iter().map(|s| s.case).collect();
    assert_eq!(cases.len(), ACP_CLAUDE.len());
    let ids: BTreeSet<&str> = ACP_CLAUDE.iter().map(|s| s.id).collect();
    assert_eq!(ids.len(), ACP_CLAUDE.len());
}
