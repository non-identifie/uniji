//! What the daemon reads of ACP, recorded per field.
//!
//! `SessionUpdate` and every ACP struct the daemon translates is
//! `#[non_exhaustive]`, so upstream adding a variant or a field can never break
//! this build, since the daemon keeps a transcript vocabulary of its own rather
//! than mirroring ACP's. The cost is that a mirror's failure mode is a compile
//! error where a daemon-owned vocabulary's is silent semantic drift. `handle_update`'s
//! warn-once catch-all is the runtime half of the answer, and it only speaks
//! when an adapter actually sends the variant and somebody reads the log.
//!
//! This is the build-time half. It derives the field-and-variant set from the
//! SDK's own `JsonSchema` — never a hand-kept list, which would drift the same
//! way the code did — and holds it against a golden that records, per field,
//! whether the daemon reads it. A field upstream adds is a key the golden lacks, and
//! the lane reddens with no daemon file touched. Updating the golden is where the
//! judgment gets made, which is the point of the whole exercise: a `drop`
//! without a reason fails exactly like an unknown field does.
//!
//! It sits beside `fixtures/acp/tool-call-lifecycle.json` rather than replacing
//! it: that one asserts behaviour through the real `handle_update`, this
//! one asserts surface. Different failures, both wanted.
//!
//! The daemon→clients counterpart is the protocol crate's wire snapshot: same shape of
//! guard, opposite direction, deliberately separate golden.

use std::collections::{BTreeMap, BTreeSet};

use agent_client_protocol::v1::schema::{
    CreateElicitationRequest, CreateElicitationResponse, RequestPermissionRequest,
    RequestPermissionResponse, SessionUpdate,
};
use serde_json::Value;

/// The golden. Read through `include_str!` so a missing file fails the build
/// rather than the assertion — there is no path where this test runs against a
/// file that is not there.
const GOLDEN: &str = include_str!("fixtures/acp/coverage.json");

/// `_meta` hangs off 29 of the types in the walked graph and carries the same
/// answer on every one of them, so it is recorded once under this key instead
/// of 29 times. Per-type entries would be the bulk of the golden and would say
/// nothing a reader has to decide.
const META_KEY: &str = "*._meta";

/// Types whose *variants* are pinned but whose bodies are not walked.
///
/// `ContentBlock` is the MCP content zoo — text, image, audio, `resource_link`,
/// resource, and under them `Annotations`, `BlobResourceContents`,
/// `TextResourceContents` and the rest. The daemon has exactly one content policy
/// (`is_kept_block` keeps text, links and text resources and discards the rest), so enumerating
/// forty fields underneath would restate one decision forty times and train
/// whoever bumps the SDK to stamp the golden rather than read it. The variant
/// list still has to be pinned: a *new kind* of content is a real silent drop.
const LEAF_TYPES: &[&str] = &["ContentBlock"];

/// One golden entry: does the daemon read this, and if not, why not.
#[derive(Debug, PartialEq, Eq)]
enum Coverage {
    Read,
    Drop(String),
}

/// Parses the golden, rejecting every shape that could make the guard vacuous.
///
/// A `drop` with no reason is the failure this is really guarding: it is what a
/// hurried update looks like, and accepting it would turn the golden into a
/// list of names rather than a record of decisions.
fn parse_golden(text: &str) -> Result<BTreeMap<String, Coverage>, String> {
    let raw: BTreeMap<String, Value> =
        serde_json::from_str(text).map_err(|err| format!("golden is not valid JSON: {err}"))?;

    if raw.is_empty() {
        return Err("golden is empty — it would agree with anything".to_string());
    }

    let mut parsed = BTreeMap::new();
    for (key, value) in raw {
        let entry = match &value {
            Value::String(s) if s == "read" => Coverage::Read,
            Value::String(s) => {
                return Err(format!("{key}: expected \"read\", found \"{s}\""));
            }
            Value::Object(map) => {
                let reason = map
                    .get("drop")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("{key}: a drop entry needs a `drop` string"))?;
                if reason.trim().is_empty() {
                    return Err(format!(
                        "{key}: dropped with no reason — say why the daemon does not read it"
                    ));
                }
                Coverage::Drop(reason.to_string())
            }
            other => {
                return Err(format!(
                    "{key}: expected \"read\" or {{drop}}, found {other}"
                ));
            }
        };
        parsed.insert(key, entry);
    }
    Ok(parsed)
}

/// The walk over one root's schema, accumulating the keys it covers.
struct Walk<'a> {
    defs: &'a serde_json::Map<String, Value>,
    keys: BTreeSet<String>,
    visited: BTreeSet<String>,
}

impl<'a> Walk<'a> {
    fn new(defs: &'a serde_json::Map<String, Value>) -> Self {
        Self {
            defs,
            keys: BTreeSet::new(),
            visited: BTreeSet::new(),
        }
    }

    /// Every `$ref` target named anywhere beneath a schema fragment.
    ///
    /// Deliberately a blind recursive scan rather than a shape-aware one: a
    /// property reaches its type through `$ref`, `anyOf` (that is how an
    /// `Option` is spelled), `items`, or a nesting of those, and a walker that
    /// enumerated the shapes it knew would quietly miss the one upstream
    /// introduces next.
    fn refs_in(value: &Value) -> Vec<String> {
        let mut found = Vec::new();
        match value {
            Value::Object(map) => {
                for (key, child) in map {
                    if key == "$ref" {
                        if let Some(name) = child.as_str().and_then(|r| r.rsplit('/').next()) {
                            found.push(name.to_string());
                        }
                    } else {
                        found.extend(Self::refs_in(child));
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    found.extend(Self::refs_in(item));
                }
            }
            _ => {}
        }
        found
    }

    /// The variants of a discriminated union, as (tag, variant schema).
    ///
    /// Detected from a `const`-valued property rather than from the
    /// `discriminator` keyword alone, so a union upstream spells without one
    /// still enumerates instead of silently contributing nothing.
    fn variants(schema: &'a Value) -> Option<Vec<(String, &'a Value)>> {
        let branches = schema.get("oneOf")?.as_array()?;
        let mut variants = Vec::new();
        for branch in branches {
            variants.push((Self::tag_of(branch)?.to_string(), branch));
        }
        (!variants.is_empty()).then_some(variants)
    }

    fn tag_of(branch: &Value) -> Option<&str> {
        branch
            .get("properties")?
            .as_object()?
            .values()
            .find_map(|p| p.get("const").and_then(Value::as_str))
    }

    fn walk(&mut self, name: &str, schema: &'a Value) {
        if !self.visited.insert(name.to_string()) {
            return;
        }

        let leaf = LEAF_TYPES.contains(&name);
        let properties = schema.get("properties").and_then(Value::as_object);
        let variants = Self::variants(schema);

        // Fields and variants are not alternatives: `SessionConfigOption` carries fields *and* a
        // payload union, so stopping at the union would leave its fields unrecorded.
        if let Some(properties) = properties {
            for (field, field_schema) in properties {
                if field == "_meta" || field_schema.get("const").is_some() {
                    continue;
                }
                self.keys.insert(format!("{name}.{field}"));
                self.follow(field_schema);
            }
        }

        if let Some(variants) = variants {
            for (tag, branch) in variants {
                self.keys.insert(format!("{name}::{tag}"));
                if leaf {
                    continue;
                }
                // A variant that inlines fields beside its tag would otherwise
                // be invisible: the tag is recorded, the fields are not.
                if let Some(properties) = branch.get("properties").and_then(Value::as_object) {
                    for (field, field_schema) in properties {
                        if field == "_meta" || field_schema.get("const").is_some() {
                            continue;
                        }
                        self.keys.insert(format!("{name}::{tag}.{field}"));
                        self.follow(field_schema);
                    }
                }
                self.follow(branch);
            }
            return;
        }

        // A `#[serde(flatten)]`ed enum, which schemars spells as an `anyOf`
        // beside `properties`: `CreateElicitationRequest`'s mode, for one.
        if let Some(branches) = properties
            .and(schema.get("anyOf"))
            .and_then(Value::as_array)
        {
            for branch in branches {
                if let Some(tag) = Self::tag_of(branch) {
                    self.keys.insert(format!("{name}::{tag}"));
                }
                self.follow(branch);
            }
        }

        if properties.is_none() {
            // An untagged union (`SessionConfigSelectOptions`, `AvailableCommandInput`): nothing to
            // record here, but stopping would hide the types underneath while looking like success.
            self.follow(schema);
        }
    }

    fn follow(&mut self, fragment: &'a Value) {
        for name in Self::refs_in(fragment) {
            if let Some(schema) = self.defs.get(&name) {
                self.walk(&name, schema);
            }
        }
    }
}

/// Everything reachable from a leaf type, which the walk deliberately skips.
fn under_leaves(defs: &serde_json::Map<String, Value>) -> BTreeSet<String> {
    let mut covered = BTreeSet::new();
    let mut queue: Vec<String> = LEAF_TYPES
        .iter()
        .filter(|n| defs.contains_key(**n))
        .map(ToString::to_string)
        .collect();
    while let Some(name) = queue.pop() {
        let Some(schema) = defs.get(&name) else {
            continue;
        };
        for next in Walk::refs_in(schema) {
            if covered.insert(next.clone()) {
                queue.push(next);
            }
        }
    }
    covered
}

/// A type carrying neither fields nor variants — a newtype over a string, an
/// enum of bare constants. There is nothing per-field to decide about it, so it
/// is not an omission when the walk records no key for it.
fn is_scalar(schema: &Value) -> bool {
    schema.get("properties").is_none() && Walk::variants(schema).is_none()
}

/// The roots. Each is a surface where ACP pushes and the daemon either translates or
/// drops: the session fold, and the two halves of a permission request and of
/// an elicitation. The handshake types are left out on purpose — they are negotiated
/// once and largely consumed by the SDK, and their fields would be drops with
/// thin reasons.
fn roots() -> Vec<(&'static str, Value)> {
    vec![
        (
            "SessionUpdate",
            serde_json::to_value(schemars::schema_for!(SessionUpdate)).unwrap(),
        ),
        (
            "RequestPermissionRequest",
            serde_json::to_value(schemars::schema_for!(RequestPermissionRequest)).unwrap(),
        ),
        (
            "RequestPermissionResponse",
            serde_json::to_value(schemars::schema_for!(RequestPermissionResponse)).unwrap(),
        ),
        (
            "CreateElicitationRequest",
            serde_json::to_value(schemars::schema_for!(CreateElicitationRequest)).unwrap(),
        ),
        (
            "CreateElicitationResponse",
            serde_json::to_value(schemars::schema_for!(CreateElicitationResponse)).unwrap(),
        ),
    ]
}

/// Walks one root, returning its keys and the types it reached.
fn walk_root(name: &str, schema: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
    let empty = serde_json::Map::new();
    let defs = schema
        .get("$defs")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let mut walk = Walk::new(defs);
    walk.walk(name, schema);
    (walk.keys, walk.visited)
}

/// The coverage surface: every key the golden must classify.
fn surface() -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    keys.insert(META_KEY.to_string());
    for (name, schema) in roots() {
        keys.extend(walk_root(name, &schema).0);
    }
    keys
}

#[test]
fn golden_classifies_every_acp_field_uniji_can_see() {
    let golden = parse_golden(GOLDEN).expect("golden");
    let surface = surface();
    let recorded: BTreeSet<String> = golden.keys().cloned().collect();

    let unclassified: Vec<_> = surface.difference(&recorded).collect();
    let stale: Vec<_> = recorded.difference(&surface).collect();

    assert!(
        unclassified.is_empty(),
        "ACP carries {} field(s)/variant(s) the golden does not classify — upstream added \
         them, or the walk reaches further than it did. Decide for each whether the daemon reads \
         it, and record a reason when it does not:\n  {}",
        unclassified.len(),
        unclassified
            .iter()
            .map(|k| k.as_str())
            .collect::<Vec<_>>()
            .join("\n  ")
    );
    assert!(
        stale.is_empty(),
        "the golden classifies {} key(s) ACP no longer has — upstream removed them, or they \
         were never spelled the way the schema spells them:\n  {}",
        stale.len(),
        stale
            .iter()
            .map(|k| k.as_str())
            .collect::<Vec<_>>()
            .join("\n  ")
    );
}

/// The guard against the guard: a walk that resolves nothing would agree with
/// an empty golden and stay green forever. The answer is to derive what
/// *should* have been reached and fail on the difference rather than to trust a
/// count written down by hand.
#[test]
fn every_reachable_type_is_walked_or_deliberately_not() {
    for (name, schema) in roots() {
        let empty = serde_json::Map::new();
        let defs = schema
            .get("$defs")
            .and_then(Value::as_object)
            .unwrap_or(&empty);
        let (keys, visited) = walk_root(name, &schema);

        assert!(
            !keys.is_empty(),
            "{name} contributed no keys — the walk resolved nothing"
        );

        let leafed = under_leaves(defs);
        let unaccounted: Vec<&String> = defs
            .keys()
            .filter(|type_name| {
                !visited.contains(*type_name)
                    && !leafed.contains(*type_name)
                    && !LEAF_TYPES.contains(&type_name.as_str())
                    && !is_scalar(&defs[*type_name])
            })
            .collect();

        assert!(
            unaccounted.is_empty(),
            "{name}: {} type(s) in the schema were neither walked nor deliberately left \
             under a leaf. The walk stops short of them, which means their fields are \
             invisible to this guard:\n  {}",
            unaccounted.len(),
            unaccounted
                .iter()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .join("\n  ")
        );
    }
}

#[cfg(test)]
mod guard_fails_when_it_should {
    use super::*;

    #[test]
    fn empty_golden_is_rejected() {
        assert!(parse_golden("{}").unwrap_err().contains("empty"));
    }

    #[test]
    fn unparsable_golden_is_rejected() {
        assert!(parse_golden("not json").unwrap_err().contains("valid JSON"));
    }

    #[test]
    fn drop_without_a_reason_is_rejected() {
        let err = parse_golden(r#"{"ToolCall.title": {"drop": ""}}"#).unwrap_err();
        assert!(err.contains("no reason"), "{err}");
    }

    #[test]
    fn drop_without_the_drop_key_is_rejected() {
        let err = parse_golden(r#"{"ToolCall.title": {"why": "because"}}"#).unwrap_err();
        assert!(err.contains("needs a `drop` string"), "{err}");
    }

    #[test]
    fn a_misspelled_verdict_is_rejected() {
        let err = parse_golden(r#"{"ToolCall.title": "reads"}"#).unwrap_err();
        assert!(err.contains("expected \"read\""), "{err}");
    }

    /// The acceptance criterion this whole file exists for, as a test rather
    /// than a demonstration someone has to remember to re-run: a variant
    /// upstream adds shows up as a key the golden does not classify.
    #[test]
    fn a_variant_upstream_adds_shows_up_unclassified() {
        let schema = serde_json::json!({
            "oneOf": [
                {"properties": {"sessionUpdate": {"const": "tool_call"}},
                 "$ref": "#/$defs/ToolCall"},
                {"properties": {"sessionUpdate": {"const": "brand_new_update"}},
                 "$ref": "#/$defs/BrandNew"}
            ],
            "$defs": {
                "ToolCall": {"properties": {"toolCallId": {"type": "string"}}},
                "BrandNew": {"properties": {"somethingNew": {"type": "string"}}}
            }
        });
        let (keys, _) = walk_root("SessionUpdate", &schema);

        assert!(keys.contains("SessionUpdate::brand_new_update"));
        assert!(keys.contains("BrandNew.somethingNew"));

        // A golden written before the addition classifies neither.
        let golden: BTreeSet<String> = ["SessionUpdate::tool_call", "ToolCall.toolCallId"]
            .into_iter()
            .map(String::from)
            .collect();
        let unclassified: Vec<_> = keys.difference(&golden).collect();
        assert_eq!(unclassified.len(), 2, "{unclassified:?}");
    }

    /// A field added to a type the daemon already reads is the quieter half of the
    /// same failure, and the one seen in practice.
    #[test]
    fn a_field_upstream_adds_shows_up_unclassified() {
        let schema = serde_json::json!({
            "properties": {"toolCallId": {"type": "string"}, "brandNewField": {"type": "string"}}
        });
        let (keys, _) = walk_root("ToolCall", &schema);
        assert!(keys.contains("ToolCall.brandNewField"));
    }

    /// `_meta` is recorded once globally, so it must never reach the surface as
    /// a per-type key — otherwise the fold silently stops applying and the
    /// golden grows twenty-nine entries the next time someone regenerates it.
    #[test]
    fn meta_is_never_a_per_type_key() {
        let per_type: Vec<String> = surface()
            .into_iter()
            .filter(|k| k != META_KEY && k.ends_with("._meta"))
            .collect();
        assert!(
            per_type.is_empty(),
            "per-type `_meta` keys reached the surface: {per_type:?}"
        );
    }
}
