//! Every case of `fold-cases.json`, which another client's fold can be held to as well.

use serde::Deserialize;
use serde_json::Value;
use uniji_protocol::entry::{BodyPatch, ChunkTarget, EntryBody};

#[derive(Deserialize)]
struct Case {
    name: String,
    held: EntryBody,
    updates: Vec<Folding>,
    /// The body after every update, or `None` when the updates are refused.
    folded: Option<EntryBody>,
}

#[derive(Deserialize)]
struct Folding {
    op: String,
    update: Value,
}

fn fold(body: &mut EntryBody, Folding { op, update }: Folding) -> bool {
    match op.as_str() {
        "append" => ChunkTarget::of_update(&update).is_some_and(|target| {
            let chunk = update.get(target.member());
            chunk.is_some_and(|chunk| body.append(&target, chunk).is_ok())
        }),
        "patch" => serde_json::from_value::<BodyPatch>(update)
            .is_ok_and(|patch| body.patch(&patch).is_ok()),
        op => panic!("no fold step {op}"),
    }
}

#[test]
fn every_fold_case_holds() {
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("fold-cases.json")).expect("the cases decode");
    assert!(!cases.is_empty());
    for case in cases {
        let mut body = case.held.clone();
        let mut took = true;
        for update in case.updates {
            took &= fold(&mut body, update);
        }
        assert_eq!(took, case.folded.is_some(), "{}", case.name);
        assert_eq!(body, case.folded.unwrap_or(case.held), "{}", case.name);
    }
}
