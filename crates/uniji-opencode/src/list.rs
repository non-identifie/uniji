//! A `GET /api/session` row as a Uniji protocol session row.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::prompt::{PromptCapabilities, PromptImageCapabilities};
use uniji_protocol::session::{
    Checkout, ForkCapability, ForkHistory, RewindCapability, RewindMode, SessionInfo,
    SessionInfoCapabilities, SessionInfoMeta, SessionMark, SessionOrigin, SessionState,
    WorktreeKind,
};

use crate::options::{Catalogue, Settings};

pub(crate) const ADAPTER: &str = "opencode";

/// The listing's rows are the sessions a person started: a subagent's child session
/// (`parentID`) stays out. The `OpenCode` backend page § Sessions
pub(crate) fn shown(row: &Value) -> bool {
    row["parentID"].is_null()
}

/// `OpenCode` takes any file in a prompt, an image among them.
pub(crate) fn prompt_capabilities() -> PromptCapabilities {
    PromptCapabilities::new().image(PromptImageCapabilities::new())
}

/// The repository name of each git project, by project id.
pub(crate) type Repos = HashMap<String, String>;

/// The directory a row runs in, which is the location its models and agents are read for.
pub(crate) fn location(row: &Value) -> Option<&str> {
    row["location"]["directory"].as_str()
}

fn directory(row: &Value) -> Option<PathBuf> {
    location(row).map(PathBuf::from)
}

/// The models and agents of each location, keyed as [`location`] reads a row.
pub(crate) type Catalogues = HashMap<Option<String>, Arc<Catalogue>>;

/// A row carries the session's `model` and `agent`, so it reads as an opened session's options
/// do, over its location's catalogue. The `OpenCode` backend page § Sessions
fn settings(
    row: &Value,
    catalogues: &Catalogues,
) -> Option<Vec<uniji_protocol::session::SettingReading>> {
    let catalogue = catalogues.get(&location(row).map(ToString::to_string))?;
    Some(Settings::read(Arc::clone(catalogue), row).readings())
}

/// Each git project of a `GET /api/project` answer named by its `canonical` root, which is the
/// main checkout's, whichever worktree a session runs in. The server answers it rather than git,
/// since the translator may run on a device that holds none of these directories.
pub(crate) fn repos(projects: &Value) -> Repos {
    projects
        .as_array()
        .into_iter()
        .flatten()
        .filter(|project| project["vcs"].as_str() == Some("git"))
        .filter_map(|project| {
            let id = project["id"].as_str()?;
            let name = Path::new(project["canonical"].as_str()?).file_name()?;
            Some((id.to_string(), name.to_str()?.to_string()))
        })
        .collect()
}

/// A worktree this translator cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cut {
    /// The project root it was cut from.
    pub root: PathBuf,
    pub project_id: String,
    /// Why `OpenCode` kept it when its session was archived.
    pub kept: Option<String>,
}

/// Worktrees this translator cut, by directory.
pub(crate) type Managed = HashMap<PathBuf, Cut>;

/// Only a worktree cut by this translator reads as one: a listed row carries no worktree field.
/// The `OpenCode` backend page § Sessions
fn checkout(cwd: Option<&Path>, managed: &Managed, archived: bool) -> Option<Checkout> {
    let cut = managed.get(cwd?)?;
    Some(Checkout {
        is_git: true,
        repo: None,
        branch: None,
        dirty: None,
        worktree: Some(WorktreeKind::Managed),
        main_checkout: Some(cut.root.to_string_lossy().into_owned()),
        base: None,
        upstream: None,
        kept: cut.kept.clone().filter(|_| archived),
    })
}

/// `OpenCode` copies the settled history under new message ids, so the fork holds it as it is.
/// The `OpenCode` backend page § Fork and rewind
pub(crate) fn rewind_capability() -> RewindCapability {
    RewindCapability {
        modes: vec![RewindMode::Conversation, RewindMode::Both],
        during_turn: uniji_protocol::session::RewindDuringTurn::Refuse,
    }
}

pub(crate) fn fork_capability() -> ForkCapability {
    ForkCapability {
        history: vec![ForkHistory::Verbatim],
    }
}

/// `time.idle` is the latest turn end, and a session no one has viewed since reads unread.
/// The `OpenCode` backend page § Read state
pub(crate) fn unread_since(row: &Value) -> Option<u64> {
    let idle = row["time"]["idle"].as_u64()?;
    row["time"]["viewed"]
        .as_u64()
        .is_none_or(|viewed| viewed < idle)
        .then_some(idle)
}

pub(crate) fn summary(
    row: &Value,
    managed: &Managed,
    repos: &Repos,
    catalogues: &Catalogues,
) -> Option<SessionInfo> {
    let id = row["id"].as_str().filter(|id| !id.is_empty())?.to_string();
    let created_at = row["time"]["created"].as_u64()?;
    let last_activity_at = row["time"]["updated"].as_u64();
    let cwd = directory(row);
    let archived_at = row["time"]["archived"].as_u64();
    let checkout = checkout(cwd.as_deref(), managed, archived_at.is_some());
    let summary = uniji_server::grants::bound_only(SessionInfo {
        id,
        title: row["title"].as_str().unwrap_or_default().to_string(),
        cwd,
        updated_at: last_activity_at.map(uniji_server::rfc3339_from_millis),
        additional_directories: Vec::new(),
        archived: Some(archived_at.is_some()),
        uniji: SessionInfoMeta {
            adapter: ADAPTER.to_string(),
            created_at,
            checkout: Checkout::of(
                checkout,
                row["projectID"]
                    .as_str()
                    .and_then(|project| repos.get(project))
                    .cloned(),
            ),
            state: Some(SessionState::Asleep),
            last_error: None,
            headline: None,
            capabilities: SessionInfoCapabilities {
                rewind: Some(rewind_capability()),
                fork: Some(fork_capability()),
                ..SessionInfoCapabilities::bound(true)
            },
            prompt_capabilities: Box::new(prompt_capabilities()),
            archived_at,
            usage: None,
            account: None,
            settings: settings(row, catalogues),
            last_prompt_at: None,
            turn_started_at: None,
            agent_session_id: None,
            background: None,
            background_paused: None,
            unread_since: unread_since(row),
            mark: SessionMark::Unmarked,
            needs_user: None,
            attention: None,
            pending_archive: None,
            unattended: false,
            parent: None,
            origin: None,
            subagent: false,
        },
        extensions: serde_json::Map::new(),
    });
    let source = row["fork"]["sessionID"].as_str().map(SessionOrigin::forked);
    Some(uniji_server::origin::starts_under(summary, source))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(extra: &Value) -> Value {
        let mut row = json!({
            "id": "ses_1",
            "projectID": "prj_1",
            "title": "Fix the parser",
            "time": {"created": 1_762_600_000_000_u64, "updated": 1_762_600_500_000_u64},
            "location": {"directory": "/Users/demo/Code/app"},
        });
        for (key, value) in extra.as_object().into_iter().flatten() {
            row[key] = value.clone();
        }
        row
    }

    #[test]
    fn a_row_maps_its_directory_title_and_times() {
        let summary = summary(
            &row(&json!({})),
            &Managed::new(),
            &Repos::new(),
            &Catalogues::new(),
        )
        .expect("a row");

        assert_eq!(summary.id, "ses_1");
        assert_eq!(summary.title, "Fix the parser");
        assert_eq!(summary.cwd, Some(PathBuf::from("/Users/demo/Code/app")));
        assert_eq!(summary.uniji.created_at, 1_762_600_000_000);
        assert_eq!(
            summary.updated_at,
            Some(uniji_server::rfc3339_from_millis(1_762_600_500_000))
        );
        assert_eq!(*summary.status(), SessionState::Asleep);
    }

    #[test]
    fn a_row_in_a_worktree_this_translator_cut_reads_managed() {
        let managed = Managed::from([(
            PathBuf::from("/data/worktree/prj_1/a"),
            Cut {
                root: PathBuf::from("/Users/demo/Code/app"),
                project_id: "prj_1".to_string(),
                kept: None,
            },
        )]);
        let cut = summary(
            &row(&json!({"location": {"directory": "/data/worktree/prj_1/a"}})),
            &managed,
            &Repos::new(),
            &Catalogues::new(),
        )
        .expect("a row")
        .uniji
        .checkout
        .expect("a checkout");

        assert_eq!(cut.worktree, Some(WorktreeKind::Managed));
        assert_eq!(cut.main_checkout.as_deref(), Some("/Users/demo/Code/app"));
        assert!(
            summary(
                &row(&json!({})),
                &managed,
                &Repos::new(),
                &Catalogues::new()
            )
            .expect("a row")
            .uniji
            .checkout
            .is_none()
        );
    }

    #[test]
    fn a_row_without_a_creation_time_is_dropped() {
        assert!(
            summary(
                &json!({"id": "ses_1", "time": {}}),
                &Managed::new(),
                &Repos::new(),
                &Catalogues::new()
            )
            .is_none()
        );
    }

    #[test]
    fn a_turn_end_past_the_viewed_mark_reads_unread() {
        let idle = 1_762_600_400_000_u64;
        let unread = |time: Value| {
            let mut session = row(&json!({}));
            session["time"] = time;
            summary(&session, &Managed::new(), &Repos::new(), &Catalogues::new())
                .expect("a row")
                .uniji
                .unread_since
        };

        assert_eq!(unread(json!({"created": 1, "idle": idle})), Some(idle));
        assert_eq!(
            unread(json!({"created": 1, "idle": idle, "viewed": idle - 1})),
            Some(idle)
        );
        assert_eq!(
            unread(json!({"created": 1, "idle": idle, "viewed": idle})),
            None
        );
        assert_eq!(unread(json!({"created": 1})), None);
    }

    #[test]
    fn a_child_session_is_not_shown() {
        assert!(shown(&row(&json!({}))));
        assert!(!shown(&row(&json!({"parentID": "ses_0"}))));
    }

    #[test]
    fn an_archived_row_reads_archived_at_its_archive_time() {
        let mut archived = row(&json!({}));
        archived["time"]["archived"] = json!(1_762_700_000_000_u64);

        let summary = summary(
            &archived,
            &Managed::new(),
            &Repos::new(),
            &Catalogues::new(),
        )
        .expect("a row");

        assert!(shown(&archived));
        assert_eq!(summary.uniji.archived_at, Some(1_762_700_000_000));
        assert_eq!(summary.archived, Some(true));
        assert_eq!(
            super::summary(
                &row(&json!({})),
                &Managed::new(),
                &Repos::new(),
                &Catalogues::new()
            )
            .expect("a row")
            .uniji
            .archived_at,
            None
        );
    }

    fn listed_repo(project: &str) -> Option<String> {
        let repos = repos(&json!([
            {"id": "prj_app", "canonical": "/Users/demo/Code/app", "vcs": "git"},
            {"id": "prj_home", "canonical": "/Users/demo"},
        ]));
        let row = row(&json!({
            "projectID": project,
            "location": {"directory": "/data/worktree/prj_app/quiet-tiger"},
        }));
        summary(&row, &Managed::new(), &repos, &Catalogues::new())
            .expect("a row")
            .repo()
            .map(ToString::to_string)
    }

    #[test]
    fn a_row_in_a_git_project_carries_its_root_name_wherever_it_runs() {
        assert_eq!(listed_repo("prj_app").as_deref(), Some("app"));
    }

    #[test]
    fn a_row_in_a_project_without_git_or_unknown_has_no_repo() {
        assert_eq!(listed_repo("prj_home"), None);
        assert_eq!(listed_repo("prj_gone"), None);
    }
}
