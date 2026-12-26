//! A comparison that finds nothing to compare reports agreement forever: each test below is one
//! way this guard could stop comparing anything.

use super::*;

fn verify(snapshot: &Snapshot, golden: &str) -> Result<(), String> {
    golden::verify(snapshot, golden, MIN_SPECIMENS, REGENERATE)
}

/// A snapshot big enough to clear the floor, so these tests exercise the
/// check they are aimed at rather than tripping the floor first.
fn padded(entries: &[(&str, &str)]) -> Snapshot {
    let mut snap = Snapshot::default();
    for (name, shape) in entries {
        snap.insert(name, (*shape).to_string());
    }
    for i in 0..MIN_SPECIMENS {
        snap.insert(&format!("pad{i}"), "{}".to_string());
    }
    snap
}

fn golden_of(snapshot: &Snapshot) -> String {
    snapshot.render(GOLDEN_HEADER)
}

#[test]
fn a_matching_snapshot_passes() {
    let snapshot = padded(&[("A", "{a:string}")]);
    verify(&snapshot, &golden_of(&snapshot)).expect("identical shapes must agree");
}

#[test]
fn an_empty_golden_fails() {
    let snapshot = padded(&[("A", "{a:string}")]);
    let problem = verify(&snapshot, "").expect_err("an empty golden pins nothing");
    assert!(problem.contains("pins no shapes"), "{problem}");
}

/// The nastiest case: a golden that *has* content, all of it commentary.
/// A parser that only checked for a non-empty file would call this fine.
#[test]
fn a_comments_only_golden_fails() {
    let snapshot = padded(&[("A", "{a:string}")]);
    let problem = verify(&snapshot, "# just a header\n\n# and a note\n")
        .expect_err("a golden of pure commentary pins nothing");
    assert!(problem.contains("pins no shapes"), "{problem}");
}

#[test]
fn an_empty_snapshot_fails() {
    let snapshot = Snapshot::default();
    let problem =
        verify(&snapshot, "A = {a:string}\n").expect_err("a snapshot of nothing compares nothing");
    assert!(problem.contains("recorded no specimens"), "{problem}");
}

/// Both sides empty is the exact permanently-green trap: the sets agree,
/// and nothing was compared to reach that agreement.
#[test]
fn an_empty_snapshot_against_an_empty_golden_fails() {
    let problem =
        verify(&Snapshot::default(), "").expect_err("two empty sides agree about nothing");
    assert!(problem.contains("pins no shapes"), "{problem}");
}

/// A snapshot gutted down to a handful of specimens, with a golden
/// regenerated from it, agrees perfectly. Only the floor catches it.
#[test]
fn a_gutted_snapshot_fails_even_against_its_own_golden() {
    let mut snapshot = Snapshot::default();
    snapshot.insert("A", "{a:string}".to_string());
    let golden = golden_of(&snapshot);
    let problem = verify(&snapshot, &golden).expect_err("a gutted guard must not launder itself");
    assert!(problem.contains("below the floor"), "{problem}");
}

#[test]
fn an_unparsable_golden_line_fails() {
    let snapshot = padded(&[("A", "{a:string}")]);
    let problem = verify(&snapshot, "A = {a:string}\nthis line is not a pin\n")
        .expect_err("an unparsable line is a pin that stopped being compared");
    assert!(problem.contains("does not parse"), "{problem}");
}

#[test]
fn a_repeated_golden_name_fails() {
    let snapshot = padded(&[("A", "{a:string}")]);
    let problem = verify(&snapshot, "A = {a:string}\nA = {b:string}\n")
        .expect_err("a repeated name leaves one pin uncompared");
    assert!(problem.contains("repeats"), "{problem}");
}

#[test]
fn an_added_field_fails() {
    let before = padded(&[("A", "{a:string}")]);
    let after = padded(&[("A", "{a:string,b:number}")]);
    let problem = verify(&after, &golden_of(&before)).expect_err("an added key must redden");
    assert!(problem.contains("~ A"), "{problem}");
}

#[test]
fn a_renamed_field_fails() {
    let before = padded(&[("A", "{a:string}")]);
    let after = padded(&[("A", "{renamed:string}")]);
    let problem = verify(&after, &golden_of(&before)).expect_err("a rename must redden");
    assert!(problem.contains("~ A"), "{problem}");
}

#[test]
fn a_removed_specimen_fails() {
    let before = padded(&[("A", "{a:string}"), ("B", "{b:string}")]);
    let after = padded(&[("A", "{a:string}")]);
    let problem = verify(&after, &golden_of(&before)).expect_err("a dropped specimen must redden");
    assert!(problem.contains("- B"), "{problem}");
}

/// The reduction that makes the golden stable: a specimen's filler values
/// are not part of the wire shape, so changing them must not move it.
#[test]
fn changing_a_scalar_value_does_not_move_the_shape() {
    assert_eq!(
        render_shape(&json!({"a": "one", "b": 1})),
        render_shape(&json!({"a": "two", "b": 2})),
    );
}

/// The spike this guard was designed around: `#[serde(flatten)]` makes one
/// type's key set depend on its variant, so the four `SessionConfigKind`
/// shapes must be four distinct pins rather than one.
#[test]
fn the_flattened_config_variants_are_distinguishable() {
    let snap = specimens();
    let shapes = [
        &snap.0["SessionConfigOption::Select::Ungrouped"],
        &snap.0["SessionConfigOption::Select::Grouped"],
        &snap.0["SessionConfigOption::Boolean"],
        &snap.0["SessionConfigOption::Other"],
    ];
    for (i, a) in shapes.iter().enumerate() {
        for b in &shapes[i + 1..] {
            assert_ne!(a, b, "two flattened variants pinned the same shape");
        }
    }
}

/// The other half of the spike: untagged variants that serialize as bare
/// scalars carry no keys at all, so a key-set-only guard would pin nothing
/// for them. Reducing to a JSON type is what keeps them covered.
#[test]
fn untagged_scalar_variants_are_distinguishable() {
    let snap = specimens();
    assert_ne!(snap.0["RequestId::Number"], snap.0["RequestId::Text"]);
    assert_ne!(
        snap.0["SessionConfigOptionValue::Id"],
        snap.0["SessionConfigOptionValue::Boolean"]
    );
}

/// The variant set `SessionState` is pinned on, spelled out here so adding
/// one fails in two places: this list, and the golden.
#[test]
fn every_session_status_variant_is_pinned() {
    let snap = specimens();
    for variant in [
        "Running",
        "RequiresAction",
        "Idle",
        "Asleep",
        "Lost",
        "Other",
    ] {
        assert!(
            snap.0.contains_key(&format!("SessionState::{variant}")),
            "SessionState::{variant} is not pinned"
        );
    }
    let pinned = snap
        .0
        .keys()
        .filter(|k| k.starts_with("SessionState::"))
        .count();
    assert_eq!(
        pinned, 6,
        "SessionState gained or lost a variant — every client switches on \
         this set, so decide what each of them does with the new one \
         before regenerating the golden"
    );
}
