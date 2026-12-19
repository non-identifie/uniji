//! The absolute path a diff or a location carries, whatever the agent sent.
//!
//! ACP requires these paths absolute, and an agent may still send one relative
//! to the directory it runs in. That directory resolves it; without one, the
//! diff or location is dropped rather than sent relative or made up.
//!
//! The protocol specification's *Transcript* page, § Diffs, states the rules.

use std::path::{Path, PathBuf};

use agent_client_protocol::v1::schema::{
    SessionUpdate, ToolCallContent, ToolCallLocation, ToolCallUpdate,
};

/// `path` as an absolute path: itself when absolute, joined to `dir` when
/// relative, and `None` when relative with no `dir`.
#[must_use]
pub fn absolute(path: &Path, dir: Option<&Path>) -> Option<PathBuf> {
    if path.is_absolute() {
        return Some(path.to_path_buf());
    }
    dir.filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(path))
}

/// Resolves the paths of a tool call `update` announces or patches.
pub fn resolve_update(update: &mut SessionUpdate, dir: Option<&Path>) {
    match update {
        SessionUpdate::ToolCall(call) => {
            resolve_content(&mut call.content, dir);
            resolve_locations(&mut call.locations, dir);
        }
        SessionUpdate::ToolCallUpdate(update) => resolve_call(update, dir),
        _ => {}
    }
}

/// Resolves the paths of `call`, as a permission request's subject carries it.
pub fn resolve_call(call: &mut ToolCallUpdate, dir: Option<&Path>) {
    if let Some(content) = call.fields.content.as_mut() {
        resolve_content(content, dir);
    }
    if let Some(locations) = call.fields.locations.as_mut() {
        resolve_locations(locations, dir);
    }
}

fn resolve_content(content: &mut Vec<ToolCallContent>, dir: Option<&Path>) {
    content.retain_mut(|item| match item {
        ToolCallContent::Diff(diff) => resolved(&mut diff.path, dir),
        _ => true,
    });
}

fn resolve_locations(locations: &mut Vec<ToolCallLocation>, dir: Option<&Path>) {
    locations.retain_mut(|location| resolved(&mut location.path, dir));
}

fn resolved(path: &mut PathBuf, dir: Option<&Path>) -> bool {
    match absolute(path, dir) {
        Some(absolute) => {
            *path = absolute;
            true
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::{Diff, ToolCall, ToolCallUpdateFields};

    use super::*;

    fn edit(path: &str) -> SessionUpdate {
        SessionUpdate::ToolCall(
            ToolCall::new("t1", "Edit")
                .content(vec![ToolCallContent::Diff(Diff::new(path, "new\n"))])
                .locations(vec![ToolCallLocation::new(path)]),
        )
    }

    fn paths(update: &SessionUpdate) -> (Vec<PathBuf>, Vec<PathBuf>) {
        let SessionUpdate::ToolCall(call) = update else {
            panic!("a tool call");
        };
        let diffs = call
            .content
            .iter()
            .filter_map(|item| match item {
                ToolCallContent::Diff(diff) => Some(diff.path.clone()),
                _ => None,
            })
            .collect();
        let locations = call.locations.iter().map(|l| l.path.clone()).collect();
        (diffs, locations)
    }

    #[test]
    fn a_relative_path_joins_the_directory() {
        let mut update = edit("src/lib.rs");
        resolve_update(&mut update, Some(Path::new("/repo")));
        let path = PathBuf::from("/repo/src/lib.rs");
        assert_eq!(paths(&update), (vec![path.clone()], vec![path]));
    }

    #[test]
    fn an_absolute_path_is_kept_without_a_directory() {
        let mut update = edit("/repo/src/lib.rs");
        resolve_update(&mut update, None);
        let path = PathBuf::from("/repo/src/lib.rs");
        assert_eq!(paths(&update), (vec![path.clone()], vec![path]));
    }

    #[test]
    fn a_relative_path_without_a_directory_is_dropped() {
        let mut update = edit("src/lib.rs");
        resolve_update(&mut update, None);
        assert_eq!(paths(&update), (vec![], vec![]));
    }

    #[test]
    fn a_relative_directory_resolves_nothing() {
        assert_eq!(absolute(Path::new("a"), Some(Path::new("rel"))), None);
    }

    #[test]
    fn a_patched_call_and_a_permission_subject_resolve_too() {
        let mut call = ToolCallUpdate::new(
            "t1",
            ToolCallUpdateFields::new()
                .locations(vec![ToolCallLocation::new("a.rs")])
                .content(vec![ToolCallContent::Diff(Diff::new("a.rs", "x"))]),
        );
        resolve_call(&mut call, Some(Path::new("/w")));
        let locations = call.fields.locations.expect("kept");
        assert_eq!(locations[0].path, PathBuf::from("/w/a.rs"));
        let Some(ToolCallContent::Diff(diff)) = call.fields.content.expect("kept").pop() else {
            panic!("a diff");
        };
        assert_eq!(diff.path, PathBuf::from("/w/a.rs"));
    }
}
