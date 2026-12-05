//! The vault a wikilink resolves in, and the index of names inside it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::browse::Roots;

const OBSIDIAN_DIR: &str = ".obsidian";

/// The nearest ancestor of `dir`, `dir` included, holding `.obsidian/` and
/// inside a root; else the root holding `dir`. `None` when no root holds it.
pub(crate) async fn vault_of(roots: &Roots, dir: &Path) -> Option<PathBuf> {
    let canonical = tokio::fs::canonicalize(dir).await.ok()?;
    let root = roots
        .as_slice()
        .iter()
        .filter(|root| canonical.starts_with(root))
        .max_by_key(|root| root.components().count())?;
    for ancestor in canonical.ancestors() {
        if tokio::fs::metadata(ancestor.join(OBSIDIAN_DIR))
            .await
            .is_ok_and(|meta| meta.is_dir())
        {
            return Some(ancestor.to_path_buf());
        }
        if ancestor == root {
            break;
        }
    }
    Some(root.clone())
}

/// Every file of a vault by name, found by walking it: hidden entries and
/// symbolic links are left out, so nothing in it points outside.
#[derive(Debug, Default)]
pub(crate) struct Index {
    by_name: HashMap<String, Vec<PathBuf>>,
}

impl Index {
    #[must_use]
    pub(crate) fn named(&self, name: &str) -> &[PathBuf] {
        self.by_name.get(name).map_or(&[], Vec::as_slice)
    }

    fn walk(vault: &Path) -> Self {
        let mut index = Self::default();
        let mut pending = vec![vault.to_path_buf()];
        while let Some(dir) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let (Ok(kind), Ok(name)) = (entry.file_type(), entry.file_name().into_string())
                else {
                    continue;
                };
                if name.starts_with('.') {
                    continue;
                }
                if kind.is_dir() {
                    pending.push(entry.path());
                } else if kind.is_file() {
                    index.by_name.entry(name).or_default().push(entry.path());
                }
            }
        }
        index
    }
}

/// One name index per vault, kept until a lookup that misses asks for a new one, and where
/// Obsidian lists the vaults it has opened.
#[derive(Debug)]
pub struct Vaults {
    held: Mutex<HashMap<PathBuf, Arc<Index>>>,
    registry: Mutex<Option<PathBuf>>,
}

impl Default for Vaults {
    fn default() -> Self {
        Self {
            held: Mutex::default(),
            registry: Mutex::new(platform_registry()),
        }
    }
}

impl Vaults {
    #[cfg(any(test, feature = "testing"))]
    /// Reads Obsidian's list from `path` in place of the platform's.
    pub fn read_registry_at(&self, path: PathBuf) {
        *self
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(path);
    }

    /// The vaults Obsidian has opened on this host that lie inside a root, by the
    /// name an `obsidian://` link gives them: their folder's. Empty when Obsidian
    /// is not installed or its list cannot be read.
    pub(crate) async fn registered(&self, roots: &Roots) -> HashMap<String, PathBuf> {
        let registry = self
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let roots = roots.clone();
        tokio::task::spawn_blocking(move || {
            registry
                .and_then(|path| std::fs::read_to_string(path).ok())
                .map(|text| vaults_in(&text, &roots))
                .unwrap_or_default()
        })
        .await
        .unwrap_or_default()
    }

    /// The held index, built when there is none; the flag says this call built it.
    pub(crate) async fn index(&self, vault: &Path) -> (Arc<Index>, bool) {
        if let Some(held) = self.get(vault) {
            return (held, false);
        }
        (self.rebuild(vault).await, true)
    }

    pub(crate) async fn rebuild(&self, vault: &Path) -> Arc<Index> {
        let root = vault.to_path_buf();
        let built = tokio::task::spawn_blocking(move || Index::walk(&root))
            .await
            .unwrap_or_default();
        let built = Arc::new(built);
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(vault.to_path_buf(), Arc::clone(&built));
        built
    }

    fn get(&self, vault: &Path) -> Option<Arc<Index>> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(vault)
            .cloned()
    }
}

/// Nearest to `from` first: the fewest directories to climb and descend, then
/// the shorter path, then the path itself, so a tie always breaks the same way.
#[must_use]
pub(crate) fn by_proximity(from: &Path, mut matches: Vec<PathBuf>) -> Vec<PathBuf> {
    matches.sort_by_cached_key(|path| {
        (
            distance(from, path),
            path.components().count(),
            path.clone(),
        )
    });
    matches
}

fn distance(from: &Path, file: &Path) -> usize {
    let there = file.parent().unwrap_or(file);
    let shared = from
        .components()
        .zip(there.components())
        .take_while(|(a, b)| a == b)
        .count();
    (from.components().count() - shared) + (there.components().count() - shared)
}

/// Obsidian's own list of the vaults it has opened, under the platform's
/// configuration directory on macOS and Linux alike.
fn platform_registry() -> Option<PathBuf> {
    Some(dirs::config_dir()?.join("obsidian").join("obsidian.json"))
}

/// A name two vaults share is left out, since a link naming it cannot say
/// which one it means.
fn vaults_in(registry: &str, roots: &Roots) -> HashMap<String, PathBuf> {
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(registry) else {
        return HashMap::new();
    };
    let mut found: HashMap<String, Vec<PathBuf>> = HashMap::new();
    let listed = parsed["vaults"].as_object().into_iter().flatten();
    for path in listed.filter_map(|(_, vault)| vault["path"].as_str()) {
        let Ok(canonical) = std::fs::canonicalize(path) else {
            continue;
        };
        if !roots
            .as_slice()
            .iter()
            .any(|root| canonical.starts_with(root))
        {
            continue;
        }
        let Some(name) = canonical.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let folders = found.entry(name.to_string()).or_default();
        if !folders.contains(&canonical) {
            folders.push(canonical);
        }
    }
    found
        .into_iter()
        .filter_map(|(name, mut folders)| (folders.len() == 1).then(|| (name, folders.remove(0))))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry_of(paths: &[PathBuf]) -> String {
        let vaults: serde_json::Map<_, _> = paths
            .iter()
            .enumerate()
            .map(|(id, path)| {
                (
                    format!("v{id}"),
                    serde_json::json!({ "path": path, "ts": 1 }),
                )
            })
            .collect();
        serde_json::json!({ "vaults": vaults }).to_string()
    }

    #[test]
    fn a_registered_vault_inside_a_root_is_named_by_its_folder() {
        let tree = Tree::new();
        let roots = tree.roots(&["root"]);
        std::fs::create_dir_all(tree.path("root/journal/.obsidian")).expect("vault");
        std::fs::create_dir_all(tree.path("elsewhere/notes")).expect("outside");
        let registry = registry_of(&[
            tree.path("root/journal"),
            tree.path("elsewhere/notes"),
            tree.path("root/gone"),
        ]);
        assert_eq!(
            vaults_in(&registry, &roots),
            HashMap::from([("journal".to_string(), tree.path("root/journal"))])
        );
    }

    #[test]
    fn two_vaults_sharing_a_name_are_both_left_out() {
        let tree = Tree::new();
        let roots = tree.roots(&["root"]);
        std::fs::create_dir_all(tree.path("root/a/notes")).expect("a");
        std::fs::create_dir_all(tree.path("root/b/notes")).expect("b");
        std::fs::create_dir_all(tree.path("root/journal")).expect("journal");
        let registry = registry_of(&[
            tree.path("root/a/notes"),
            tree.path("root/b/notes"),
            tree.path("root/journal"),
            tree.path("root/journal"),
        ]);
        assert_eq!(
            vaults_in(&registry, &roots).into_keys().collect::<Vec<_>>(),
            vec!["journal".to_string()]
        );
    }

    #[test]
    fn an_unreadable_registry_names_no_vault() {
        let tree = Tree::new();
        let roots = tree.roots(&["root"]);
        assert!(vaults_in("not json", &roots).is_empty());
        assert!(vaults_in(r#"{"vaults": []}"#, &roots).is_empty());
    }

    struct Tree {
        _dir: tempfile::TempDir,
        base: PathBuf,
    }

    impl Tree {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("temp dir");
            let base = std::fs::canonicalize(dir.path()).expect("canonical");
            Self { _dir: dir, base }
        }

        fn path(&self, relative: &str) -> PathBuf {
            self.base.join(relative)
        }

        fn touch(&self, relative: &str) -> PathBuf {
            let path = self.path(relative);
            std::fs::create_dir_all(path.parent().expect("parent")).expect("parents");
            std::fs::write(&path, b"x").expect("file");
            path
        }

        fn roots(&self, relative: &[&str]) -> Roots {
            let roots: Vec<_> = relative.iter().map(|r| self.path(r)).collect();
            for root in &roots {
                std::fs::create_dir_all(root).expect("root");
            }
            Roots::resolve_visible(&roots).expect("roots resolve")
        }
    }

    #[tokio::test]
    async fn the_vault_is_the_nearest_obsidian_ancestor_inside_the_root() {
        let tree = Tree::new();
        let roots = tree.roots(&["root"]);
        std::fs::create_dir_all(tree.path("root/outer/.obsidian")).expect("outer");
        std::fs::create_dir_all(tree.path("root/outer/inner/.obsidian")).expect("inner");
        std::fs::create_dir_all(tree.path("root/outer/inner/deep")).expect("deep");
        assert_eq!(
            vault_of(&roots, &tree.path("root/outer/inner/deep")).await,
            Some(tree.path("root/outer/inner"))
        );
        assert_eq!(
            vault_of(&roots, &tree.path("root/outer/inner")).await,
            Some(tree.path("root/outer/inner"))
        );
    }

    #[tokio::test]
    async fn without_an_obsidian_directory_the_root_is_the_vault() {
        let tree = Tree::new();
        let roots = tree.roots(&["root"]);
        std::fs::create_dir_all(tree.path("root/a/b")).expect("dirs");
        assert_eq!(
            vault_of(&roots, &tree.path("root/a/b")).await,
            Some(tree.path("root"))
        );
    }

    #[tokio::test]
    async fn an_obsidian_directory_above_the_root_does_not_count() {
        let tree = Tree::new();
        std::fs::create_dir_all(tree.path(".obsidian")).expect("above");
        let roots = tree.roots(&["root"]);
        assert_eq!(
            vault_of(&roots, &tree.path("root")).await,
            Some(tree.path("root"))
        );
    }

    #[tokio::test]
    async fn a_directory_outside_every_root_has_no_vault() {
        let tree = Tree::new();
        let roots = tree.roots(&["root"]);
        std::fs::create_dir_all(tree.path("elsewhere")).expect("dir");
        assert_eq!(vault_of(&roots, &tree.path("elsewhere")).await, None);
        assert_eq!(vault_of(&roots, &tree.path("absent")).await, None);
    }

    #[tokio::test]
    async fn the_index_lists_files_by_name_and_skips_hidden_entries_and_links() {
        let tree = Tree::new();
        let kept = tree.touch("v/a/note.md");
        let other = tree.touch("v/note.md");
        tree.touch("v/.obsidian/note.md");
        tree.touch("v/.hidden/note.md");
        tree.touch("outside/note.md");
        std::os::unix::fs::symlink(tree.path("outside"), tree.path("v/link")).expect("symlink");
        std::os::unix::fs::symlink(tree.path("outside/note.md"), tree.path("v/note-link.md"))
            .expect("file link");
        let (index, built) = Vaults::default().index(&tree.path("v")).await;
        assert!(built);
        let mut found = index.named("note.md").to_vec();
        found.sort();
        let mut expected = vec![kept, other];
        expected.sort();
        assert_eq!(found, expected);
        assert_eq!(index.named("note-link.md"), Vec::<PathBuf>::new());
    }

    #[tokio::test]
    async fn a_held_index_is_reused_until_it_is_rebuilt() {
        let tree = Tree::new();
        tree.touch("v/a.md");
        let vaults = Vaults::default();
        let (_, first) = vaults.index(&tree.path("v")).await;
        let added = tree.touch("v/b.md");
        let (held, second) = vaults.index(&tree.path("v")).await;
        assert!(first && !second);
        assert_eq!(held.named("b.md"), Vec::<PathBuf>::new());
        assert_eq!(vaults.rebuild(&tree.path("v")).await.named("b.md"), [added]);
    }

    #[test]
    fn the_same_folder_comes_first_then_the_fewest_steps_then_the_shorter_path() {
        let from = Path::new("/v/a/b");
        let same = PathBuf::from("/v/a/b/n.md");
        let parent = PathBuf::from("/v/a/n.md");
        let top = PathBuf::from("/v/n.md");
        let sibling = PathBuf::from("/v/a/c/n.md");
        let far = PathBuf::from("/v/x/y/z/n.md");
        assert_eq!(
            by_proximity(
                from,
                vec![
                    far.clone(),
                    sibling.clone(),
                    top.clone(),
                    parent.clone(),
                    same.clone()
                ]
            ),
            vec![same, parent, top, sibling, far]
        );
    }

    #[test]
    fn a_tie_breaks_on_the_path() {
        let from = Path::new("/v/a");
        let left = PathBuf::from("/v/a/b/n.md");
        let right = PathBuf::from("/v/a/c/n.md");
        assert_eq!(
            by_proximity(from, vec![right.clone(), left.clone()]),
            vec![left, right]
        );
    }
}
