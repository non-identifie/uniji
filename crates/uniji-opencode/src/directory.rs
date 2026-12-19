//! `GET /api/project` and `GET /api/fs/list` as a Uniji protocol `DirectoryListing`.
//! The `OpenCode` backend page § Directories

use std::path::{Component, Path, PathBuf};

use serde_json::Value;
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing};

/// A project the server knows: the directory it is rooted at, and whether its `vcs` is git.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Project {
    pub id: Option<String>,
    pub root: PathBuf,
    pub is_git: bool,
}

/// The projects of a `GET /api/project` answer, in the server's order. A row without an absolute
/// `canonical` is dropped, and a root named twice is kept once.
pub(crate) fn projects(answer: &Value) -> Vec<Project> {
    let mut projects: Vec<Project> = Vec::new();
    for row in answer.as_array().into_iter().flatten() {
        let Some(root) = row["canonical"]
            .as_str()
            .map(PathBuf::from)
            .filter(|root| root.is_absolute() && lexical(root))
        else {
            continue;
        };
        if projects.iter().all(|known| known.root != root) {
            projects.push(Project {
                id: row["id"].as_str().map(ToString::to_string),
                root,
                is_git: row["vcs"].as_str() == Some("git"),
            });
        }
    }
    projects
}

/// Whether `path` holds no `..`, which would climb out of a root the text starts with.
fn lexical(path: &Path) -> bool {
    path.components()
        .all(|component| component != Component::ParentDir)
}

/// The innermost project holding `path`, equal to its root or below it.
pub(crate) fn holding<'a>(projects: &'a [Project], path: &Path) -> Option<&'a Project> {
    if !lexical(path) {
        return None;
    }
    projects
        .iter()
        .filter(|project| path.starts_with(&project.root))
        .max_by_key(|project| project.root.components().count())
}

/// `Some(true)` for the root of a project whose `vcs` is git, and unknown for any other path,
/// since `OpenCode` never says a directory is not one.
fn repo_root(projects: &[Project], path: &Path) -> Option<bool> {
    projects
        .iter()
        .any(|project| project.is_git && project.root == path)
        .then_some(true)
}

/// Every project root as one entry named by its full path.
pub(crate) fn root_set(projects: &[Project]) -> DirectoryListing {
    DirectoryListing {
        path: None,
        parent: None,
        entries: projects
            .iter()
            .map(|project| DirectoryEntry {
                name: project.root.to_string_lossy().into_owned(),
                path: project.root.clone(),
                browsable: true,
                is_repo_root: repo_root(projects, &project.root),
            })
            .collect(),
        is_git: None,
        truncated: None,
    }
}

/// The rows of `GET /api/fs/list` for `directory`, whose entry paths are relative to it.
pub(crate) fn listing(projects: &[Project], directory: &Path, answer: &Value) -> DirectoryListing {
    let mut entries: Vec<DirectoryEntry> = answer["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let name = row["path"].as_str().filter(|name| !name.is_empty())?;
            let path = directory.join(name);
            let browsable = row["type"].as_str() == Some("directory");
            Some(DirectoryEntry {
                name: name.to_string(),
                is_repo_root: repo_root(projects, &path).filter(|_| browsable),
                path,
                browsable,
            })
        })
        .collect();
    entries.sort_by(|a, b| {
        b.browsable
            .cmp(&a.browsable)
            .then_with(|| a.name.cmp(&b.name))
    });
    DirectoryListing {
        path: Some(directory.to_path_buf()),
        parent: directory
            .parent()
            .filter(|parent| holding(projects, parent).is_some())
            .map(Path::to_path_buf),
        entries,
        is_git: holding(projects, directory)
            .filter(|project| project.is_git)
            .map(|_| true),
        truncated: None,
    }
}

/// `path` as the components it names, so a trailing slash or a `.` does not make it another path.
pub(crate) fn normal(path: &Path) -> PathBuf {
    path.components().collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn known() -> Vec<Project> {
        projects(&json!([
            {"id": "prj_1", "canonical": "/work/app", "vcs": "git"},
            {"id": "prj_2", "canonical": "/work/app/vendor/lib"},
            {"id": "prj_3", "canonical": "/srv/site"},
        ]))
    }

    #[test]
    fn projects_keep_the_servers_order_and_say_which_are_git() {
        let projects = known();

        assert_eq!(
            projects
                .iter()
                .map(|project| (project.root.to_str().expect("utf-8"), project.is_git))
                .collect::<Vec<_>>(),
            [
                ("/work/app", true),
                ("/work/app/vendor/lib", false),
                ("/srv/site", false)
            ]
        );
    }

    #[test]
    fn a_root_named_twice_is_kept_once_and_a_relative_one_is_dropped() {
        let projects = projects(&json!([
            {"canonical": "/work/app"},
            {"canonical": "/work/app", "vcs": "git"},
            {"canonical": "work/other"},
            {"id": "prj_9"},
        ]));

        assert_eq!(projects.len(), 1);
        assert!(!projects[0].is_git);
    }

    #[test]
    fn the_innermost_project_holds_a_path() {
        let projects = known();

        assert_eq!(
            holding(&projects, Path::new("/work/app/vendor/lib/src")).map(|p| p.root.as_path()),
            Some(Path::new("/work/app/vendor/lib"))
        );
        assert_eq!(
            holding(&projects, Path::new("/work/app/src")).map(|p| p.root.as_path()),
            Some(Path::new("/work/app"))
        );
    }

    #[test]
    fn a_sibling_that_shares_a_prefix_of_text_is_not_held() {
        assert!(holding(&known(), Path::new("/work/app-two")).is_none());
        assert!(holding(&known(), Path::new("/work")).is_none());
    }

    #[test]
    fn a_parent_traversal_is_never_held() {
        assert!(holding(&known(), Path::new("/work/app/../secret")).is_none());
    }

    #[test]
    fn directories_sort_before_files_by_code_point() {
        let listed = listing(
            &known(),
            Path::new("/work/app"),
            &json!({"data": [
                {"path": "alpha", "type": "directory"},
                {"path": "notes.md", "type": "file"},
                {"path": "Zeta", "type": "directory"},
                {"path": ".env", "type": "file"},
            ]}),
        );

        assert_eq!(
            listed
                .entries
                .iter()
                .map(|entry| entry.name.as_str())
                .collect::<Vec<_>>(),
            ["Zeta", "alpha", ".env", "notes.md"]
        );
        assert_eq!(listed.entries[0].path, Path::new("/work/app/Zeta"));
        assert!(listed.entries[0].browsable);
        assert!(!listed.entries[3].browsable);
    }

    #[test]
    fn up_stops_at_the_top_of_a_root() {
        let at_root = listing(&known(), Path::new("/work/app"), &json!({"data": []}));
        let below = listing(&known(), Path::new("/work/app/src"), &json!({"data": []}));

        assert_eq!(at_root.parent, None);
        assert_eq!(below.parent.as_deref(), Some(Path::new("/work/app")));
    }

    #[test]
    fn a_nested_root_goes_up_into_the_root_around_it() {
        let nested = listing(
            &known(),
            Path::new("/work/app/vendor/lib"),
            &json!({"data": []}),
        );

        assert_eq!(
            nested.parent.as_deref(),
            Some(Path::new("/work/app/vendor"))
        );
    }

    #[test]
    fn is_git_is_only_what_the_holding_project_says() {
        let git = listing(&known(), Path::new("/work/app/src"), &json!({"data": []}));
        let plain = listing(&known(), Path::new("/srv/site"), &json!({"data": []}));

        assert_eq!(git.is_git, Some(true));
        assert_eq!(plain.is_git, None);
    }

    #[test]
    fn the_root_set_names_each_root_by_its_full_path() {
        let set = root_set(&known());

        assert_eq!(set.path, None);
        assert_eq!(set.parent, None);
        assert_eq!(set.entries[2].name, "/srv/site");
        assert!(set.entries.iter().all(|entry| entry.browsable));
    }

    #[test]
    fn a_nested_git_projects_row_in_its_parents_listing_is_a_repository_root() {
        let projects = projects(&json!([
            {"canonical": "/work/app"},
            {"canonical": "/work/app/vendor/lib", "vcs": "git"},
        ]));

        let listed = listing(
            &projects,
            Path::new("/work/app/vendor"),
            &json!({"data": [
                {"path": "lib", "type": "directory"},
                {"path": "other", "type": "directory"},
            ]}),
        );

        assert_eq!(
            listed
                .entries
                .iter()
                .map(|entry| entry.is_repo_root)
                .collect::<Vec<_>>(),
            [Some(true), None]
        );
    }

    #[test]
    fn a_trailing_slash_names_the_same_path() {
        assert_eq!(normal(Path::new("/work/app/")), Path::new("/work/app"));
        assert_eq!(normal(Path::new("/work/./app")), Path::new("/work/app"));
    }
}
