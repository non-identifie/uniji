//! The directories a client may browse, and the check that keeps it to them.
//!
//! The daemon lists only inside directories the operator declared browsable, so the verb
//! must stay safe on any network, not only a trusted one.
//!
//! ## Containment is checked after canonicalization, never lexically
//!
//! This is the whole of the module's care. A lexical prefix test — does the
//! requested string start with a root's string — is defeated twice over:
//!
//! - `..` walks out. `/root/../etc` is textually under `/root`.
//! - A symlink walks out without any suspicious text at all. A link at
//!   `/root/anywhere` pointing at `/` makes `/root/anywhere/etc/shadow` a path
//!   that passes every string check and reads the host.
//!
//! The second is the one that matters, because the first is easy to remember
//! and normalizing `..` feels like enough. It is not: normalization operates
//! on the path, and a symlink is a fact about the filesystem. So every path —
//! the roots at startup, and every requested path on every request — goes
//! through [`std::fs::canonicalize`], which resolves both, and the prefix test
//! runs on the results. A root enforced lexically is not a root.
//!
//! ## A refusal says one thing
//!
//! Outside a root, not a directory, unreadable, or absent all refuse
//! identically. Splitting them would let a caller map the filesystem outside
//! the roots by reading which refusal came back, and the ability to do that is
//! exactly what the roots exist to remove. It also falls out of the
//! canonicalize-first rule: a path that does not resolve cannot be tested for
//! containment at all, so "absent" and "outside" are not separable without
//! reintroducing the lexical reasoning this module refuses.

use std::path::{Path, PathBuf};

use uniji_config::Instance;
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing};

/// A configured root the daemon could not take up.
///
/// Startup fails on one rather than dropping it: the operator wrote the path
/// down, and a daemon that quietly serves a subset of the roots asked for is
/// one whose picker is missing a directory for no visible reason. This is the
/// same posture as the rest of the config surface — a file that asks for
/// something specific and cannot get it stops, rather than degrading.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("browsable root {} cannot be used: {detail}", .root.display())]
pub struct UnusableRoot {
    /// The configured path that could not be taken up.
    pub root: PathBuf,
    /// Why the path was refused.
    pub detail: String,
}

/// Why a requested path did not list.
///
/// A relative path is a malformed request, so refusing it apart discloses
/// nothing about the host; every filesystem reason stays one
/// [`Refusal::NotBrowsable`] (see the module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    Relative,
    NotBrowsable,
}

/// The browsable roots, canonical.
///
/// Canonicalized once at startup rather than per request, because that is when
/// a bad root should be reported — and because a root re-resolved on every
/// request would let the browsable surface move under a running daemon if
/// someone swapped a symlink.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Roots {
    declared: Vec<PathBuf>,
    hidden: Option<Hidden>,
    /// Never browsed or fetched from: an agent may only attach a file out of it.
    temp: Option<PathBuf>,
}

/// Every instance's data directory, refused even under a root that contains it:
/// each holds transcripts and credentials. This daemon's own `worktrees/` is
/// session working copies, user code the session already runs in, so it stays
/// reachable.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Hidden {
    data_dir: PathBuf,
    worktrees: PathBuf,
    instances_parent: Option<PathBuf>,
}

impl Hidden {
    fn new(instance: &Instance, instances_parent: Option<&Path>) -> Self {
        Self {
            data_dir: canonical_even_if_absent(instance.data_dir()),
            worktrees: canonical_even_if_absent(&instance.worktrees_dir()),
            instances_parent: instances_parent.map(canonical_even_if_absent),
        }
    }

    fn covers(&self, canonical: &Path) -> bool {
        if canonical.starts_with(&self.worktrees) {
            return false;
        }
        canonical.starts_with(&self.data_dir) || self.in_any_instance(canonical)
    }

    /// By name rather than by listing, so an instance created later is hidden too.
    fn in_any_instance(&self, canonical: &Path) -> bool {
        let Some(parent) = &self.instances_parent else {
            return false;
        };
        canonical
            .strip_prefix(parent)
            .ok()
            .and_then(|rest| rest.components().next())
            .is_some_and(|first| uniji_config::is_instance_dir_name(first.as_os_str()))
    }
}

/// The data directory may not exist yet when roots resolve, and the daemon
/// creates it afterwards under the canonical form of its nearest existing ancestor.
fn canonical_even_if_absent(path: &Path) -> PathBuf {
    let mut missing = Vec::new();
    let mut existing = path;
    loop {
        if let Ok(canonical) = std::fs::canonicalize(existing) {
            return missing
                .iter()
                .rev()
                .fold(canonical, |acc, part| acc.join(part));
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                missing.push(name.to_owned());
                existing = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

impl Roots {
    /// Take up the configured roots, defaulting to the daemon's own directory.
    ///
    /// An empty configuration is not "browse nothing" — it is the single root
    /// an operator who never wrote a config already had, so the daemon's reach is
    /// unchanged by this verb existing. Deduplicated after canonicalization,
    /// since two configured paths may name one directory through a symlink and
    /// a picker should not offer it twice.
    ///
    /// # Errors
    ///
    /// [`UnusableRoot`] for the first configured path that does not resolve to a
    /// readable directory.
    pub fn resolve(configured: &[PathBuf], instance: &Instance) -> Result<Self, UnusableRoot> {
        let parent = uniji_config::instances_parent().ok();
        Ok(Self::resolve_visible(configured)?
            .hiding(instance, parent.as_deref())
            .attaching_from(&std::env::temp_dir()))
    }

    /// A temporary folder that does not resolve is left out: it is the host's, not the
    /// operator's, so it stops no start.
    pub(crate) fn attaching_from(self, temp: &Path) -> Self {
        Self {
            temp: std::fs::canonicalize(temp).ok(),
            ..self
        }
    }

    fn hiding(self, instance: &Instance, instances_parent: Option<&Path>) -> Self {
        Self {
            hidden: Some(Hidden::new(instance, instances_parent)),
            ..self
        }
    }

    pub(crate) fn resolve_visible(configured: &[PathBuf]) -> Result<Self, UnusableRoot> {
        let mut declared: Vec<PathBuf> = configured.to_vec();
        if declared.is_empty() {
            declared.push(std::env::current_dir().map_err(|err| UnusableRoot {
                root: PathBuf::from("."),
                detail: format!("the daemon's own working directory is unreadable ({err})"),
            })?);
        }

        let mut roots = Vec::with_capacity(declared.len());
        for root in declared {
            let canonical = std::fs::canonicalize(&root).map_err(|err| UnusableRoot {
                root: root.clone(),
                detail: err.to_string(),
            })?;
            if !canonical.is_dir() {
                return Err(UnusableRoot {
                    root,
                    detail: "not a directory".to_string(),
                });
            }
            if !roots.contains(&canonical) {
                roots.push(canonical);
            }
        }
        Ok(Self {
            declared: roots,
            hidden: None,
            temp: None,
        })
    }

    /// The canonical roots, in the order the operator declared them.
    #[must_use]
    pub fn as_slice(&self) -> &[PathBuf] {
        &self.declared
    }

    /// Whether an **already-canonical** path is inside some root.
    ///
    /// Takes a canonical path rather than canonicalizing here, so a caller
    /// cannot accidentally ask this about a path it has not resolved — the one
    /// mistake the whole module exists to prevent. A root contains itself; no
    /// root contains the hidden data directory.
    #[must_use]
    fn contains(&self, canonical: &Path) -> bool {
        self.declared.iter().any(|root| canonical.starts_with(root)) && !self.hides(canonical)
    }

    fn hides(&self, canonical: &Path) -> bool {
        self.hidden
            .as_ref()
            .is_some_and(|hidden| hidden.covers(canonical))
    }

    /// The directories [`Self::attachable`] takes a file from.
    pub(crate) fn attachable_dirs(&self) -> impl Iterator<Item = &Path> {
        self.declared.iter().chain(&self.temp).map(PathBuf::as_path)
    }

    /// Canonicalize a requested path and check it is browsable.
    ///
    /// A relative path is refused before anything resolves it: it would resolve
    /// against the daemon's own working directory, which the client cannot
    /// know. Every other failure is one [`Refusal::NotBrowsable`].
    async fn browsable(&self, requested: &Path) -> Result<PathBuf, Refusal> {
        self.contained(requested, std::fs::Metadata::is_dir, |path| {
            self.contains(path)
        })
        .await
    }

    /// Canonicalize a requested path and check it is a regular file inside a
    /// root, refusing exactly as `Roots::browsable` does.
    pub(crate) async fn file(&self, requested: &Path) -> Result<PathBuf, Refusal> {
        self.contained(requested, std::fs::Metadata::is_file, |path| {
            self.contains(path)
        })
        .await
    }

    /// Like [`Self::file`], the host's temporary folder included: agents write there what they
    /// hand over, and the daemon keeps a copy.
    pub(crate) async fn attachable(&self, requested: &Path) -> Result<PathBuf, Refusal> {
        self.contained(requested, std::fs::Metadata::is_file, |path| {
            self.attachable_dirs().any(|dir| path.starts_with(dir)) && !self.hides(path)
        })
        .await
    }

    async fn contained(
        &self,
        requested: &Path,
        kind: fn(&std::fs::Metadata) -> bool,
        allowed: impl Fn(&Path) -> bool,
    ) -> Result<PathBuf, Refusal> {
        if !requested.is_absolute() {
            return Err(Refusal::Relative);
        }
        let canonical = tokio::fs::canonicalize(requested)
            .await
            .map_err(|_| Refusal::NotBrowsable)?;
        if !allowed(&canonical) {
            return Err(Refusal::NotBrowsable);
        }
        tokio::fs::metadata(&canonical)
            .await
            .ok()
            .filter(kind)
            .map(|_| canonical)
            .ok_or(Refusal::NotBrowsable)
    }

    /// List one directory, or the picker's entry screen when no path is named.
    ///
    /// The verb turns [`Refusal::NotBrowsable`] into the single
    /// [`uniji_protocol::RpcError::path_not_browsable`].
    pub(crate) async fn list(&self, requested: Option<&Path>) -> Result<DirectoryListing, Refusal> {
        let Some(requested) = requested else {
            return Ok(self.entry_screen().await);
        };
        self.listing_of(requested).await
    }

    /// What a bare `_sh.uniji/directory/list` answers with.
    ///
    /// The root set, **except when there is exactly one root** — then it is
    /// that root's contents. A one-row screen whose only row leads to the only
    /// place a client can go is a tap that asks a question with one answer, and
    /// the no-config default is precisely that case: absent a `roots` key the
    /// daemon's own working directory is the single root, so the collapse is
    /// what most operators meet.
    ///
    /// Decided here rather than in each client, for the reason [`sort`] is:
    /// otherwise every picker re-implements the same judgment, and they drift.
    /// The listing stays self-describing either way — `path` present means "you
    /// are in a directory", absent means "this is the root set" — so a client
    /// reads which screen it got rather than having to know the operator's
    /// configuration.
    ///
    /// Falls back to the root set when the single root will not list, so a root
    /// that has since become unreadable degrades exactly as it did before the
    /// collapse existed: an empty screen rather than a refusal.
    async fn entry_screen(&self) -> DirectoryListing {
        if let [only] = self.declared.as_slice()
            && let Ok(listing) = self.listing_of(only).await
        {
            return listing;
        }
        self.root_set().await
    }

    /// One directory's contents, containment re-checked.
    async fn listing_of(&self, requested: &Path) -> Result<DirectoryListing, Refusal> {
        let canonical = self.browsable(requested).await?;
        let mut entries = Vec::new();
        let mut read = tokio::fs::read_dir(&canonical)
            .await
            .map_err(|_| Refusal::NotBrowsable)?;
        while let Ok(Some(entry)) = read.next_entry().await {
            // A non-UTF-8 name is skipped: a lossily rendered one would not resolve when sent back.
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let here = canonical.join(&name);
            // `browsable` means this row opens, so it runs the next request's containment check: a
            // symlink may point out of the root, and `file_type` does not follow one.
            let target = tokio::fs::canonicalize(&here).await.ok();
            let opens = match &target {
                Some(target) => {
                    self.contains(target)
                        && tokio::fs::metadata(target)
                            .await
                            .is_ok_and(|meta| meta.is_dir())
                }
                None => false,
            };
            entries.push(DirectoryEntry {
                // An openable row carries its canonical target, the path it would resolve to
                // anyway.
                is_repo_root: match (&target, opens) {
                    (Some(target), true) => repo_root(target).await,
                    _ => None,
                },
                path: if opens { target.unwrap_or(here) } else { here },
                name,
                browsable: opens,
            });
        }
        uniji_server::directory::sort(&mut entries);

        // Offered only when browsable: at a root's top the parent is outside.
        let parent = match canonical.parent() {
            Some(parent) if self.contains(parent) => Some(parent.to_path_buf()),
            _ => None,
        };
        let is_git = crate::worktree::main_checkout(&canonical).await.is_some();
        Ok(DirectoryListing {
            path: Some(canonical),
            parent,
            entries,
            is_git: Some(is_git),
            truncated: None,
        })
    }

    /// The roots as a listing — a picker's first screen when there is more
    /// than one of them, and the fallback when the only one will not list.
    ///
    /// Carries no `path`, because the set is not a directory and there is
    /// nothing above it. A root that has since become unreadable is dropped
    /// rather than refused: the other roots are still browsable, and failing
    /// the whole screen over one would leave a picker with nothing at all.
    async fn root_set(&self) -> DirectoryListing {
        let mut entries = Vec::with_capacity(self.declared.len());
        for root in &self.declared {
            // Contained before opened, since a root replaced by a symlink would lead outside.
            let Ok(canonical) = self.browsable(root).await else {
                continue;
            };
            // Listed, not stat'd: a directory without read permission stats fine and lists nothing.
            if tokio::fs::read_dir(&canonical).await.is_err() {
                continue;
            }
            // The full path, since two roots often share a last component (`~/src/app`,
            // `~/work/app`).
            let name = root.display().to_string();
            entries.push(DirectoryEntry {
                name,
                path: root.clone(),
                browsable: true,
                is_repo_root: repo_root(&canonical).await,
            });
        }
        DirectoryListing {
            path: None,
            parent: None,
            entries,
            is_git: None,
            truncated: None,
        }
    }
}

/// Whether a canonical, contained `directory` holds a `.git` directory or regular file, the file
/// being a linked worktree's or a submodule's. Its own symlink is not followed, so the answer
/// never depends on a target outside the roots. `None` when it cannot be read.
async fn repo_root(directory: &Path) -> Option<bool> {
    match tokio::fs::symlink_metadata(directory.join(".git")).await {
        Ok(meta) => Some(meta.is_dir() || meta.is_file()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(false),
        Err(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A root with a subdirectory, a file, and an escape hatch of each kind.
    ///
    /// ```text
    /// tmp/
    ///   root/
    ///     inside/
    ///     note.txt
    ///     escape -> tmp/outside        (the symlink escape)
    ///   outside/
    ///     secret.txt
    /// ```
    fn fixture() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().expect("temp dir");
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).expect("root");
        std::fs::create_dir(root.join("inside")).expect("inside");
        std::fs::write(root.join("note.txt"), b"hi").expect("file");
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).expect("outside");
        std::fs::write(outside.join("secret.txt"), b"shh").expect("secret");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, root.join("escape")).expect("symlink");
        (tmp, root)
    }

    fn roots_of(root: &Path) -> Roots {
        Roots::resolve_visible(&[root.to_path_buf()]).expect("root resolves")
    }

    #[tokio::test]
    async fn a_directory_under_a_root_lists_its_children() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        let listing = roots.list(Some(&root)).await.expect("lists");

        let names: Vec<&str> = listing.entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"inside"), "subdirectory listed: {names:?}");
        assert!(names.contains(&"note.txt"), "file listed too: {names:?}");
        let inside = listing
            .entries
            .iter()
            .find(|e| e.name == "inside")
            .expect("inside");
        assert!(inside.browsable);
        let note = listing
            .entries
            .iter()
            .find(|e| e.name == "note.txt")
            .expect("note");
        assert!(!note.browsable, "a file is not a directory");
    }

    #[tokio::test]
    async fn directories_sort_before_files() {
        let (_tmp, root) = fixture();
        std::fs::write(root.join("a-file-first-alphabetically"), b"").expect("file");
        let roots = roots_of(&root);

        let listing = roots.list(Some(&root)).await.expect("lists");

        let first_file = listing
            .entries
            .iter()
            .position(|e| !e.browsable)
            .expect("some file");
        let last_dir = listing
            .entries
            .iter()
            .rposition(|e| e.browsable)
            .expect("some directory");
        assert!(
            last_dir < first_file,
            "every directory precedes every file: {:?}",
            listing.entries
        );
    }

    /// The `..` escape: textually under the root, actually above it.
    #[tokio::test]
    async fn a_parent_traversal_out_of_the_root_is_refused() {
        let (tmp, root) = fixture();
        let roots = roots_of(&root);

        let climbed = root.join("..").join("outside");
        assert!(
            climbed.starts_with(&root),
            "the lexical check this defeats has to actually pass: {}",
            climbed.display()
        );

        assert!(
            roots.list(Some(&climbed)).await.is_err(),
            "`..` must not walk out of the root"
        );
        assert!(
            roots.list(Some(&tmp.path().join("outside"))).await.is_err(),
            "and the same directory named directly is refused too"
        );
    }

    /// A row a client would tap has to be one it can open. A link out of the
    /// root is listed — its name really is in there — but never as a
    /// destination, or the picker offers a tap that can only ever refuse.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_out_of_the_root_is_listed_but_not_openable() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        let listing = roots.list(Some(&root)).await.expect("lists");

        let escape = listing
            .entries
            .iter()
            .find(|e| e.name == "escape")
            .expect("the link is listed");
        assert!(
            !escape.browsable,
            "a link out of the root is not somewhere this picker can go"
        );
        assert!(
            roots.list(Some(&escape.path)).await.is_err(),
            "and the row's own path is refused, consistently with how it drew"
        );
    }

    /// A link that stays inside the root is an ordinary directory, so the check
    /// above is containment and not "symlinks are suspicious".
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_within_the_root_opens_like_any_directory() {
        let (_tmp, root) = fixture();
        std::os::unix::fs::symlink(root.join("inside"), root.join("shortcut")).expect("symlink");
        let roots = roots_of(&root);

        let listing = roots.list(Some(&root)).await.expect("lists");

        let shortcut = listing
            .entries
            .iter()
            .find(|e| e.name == "shortcut")
            .expect("listed");
        assert!(shortcut.browsable);
        assert_eq!(
            shortcut.path,
            std::fs::canonicalize(root.join("inside")).expect("canonical"),
            "and it opens at what it points at, already resolved"
        );
        assert!(roots.list(Some(&shortcut.path)).await.is_ok());
    }

    /// The symlink escape: no suspicious text anywhere in the path.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_pointing_out_of_the_root_is_refused() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        let through_link = root.join("escape");
        assert!(
            through_link.starts_with(&root),
            "nothing in this path looks like an escape: {}",
            through_link.display()
        );

        assert!(
            roots.list(Some(&through_link)).await.is_err(),
            "a symlink out of the root must not be followed out of it"
        );
    }

    /// Canonicalization is not just `..`-normalization: the root itself may be
    /// reached through a link, and a path under it must still resolve inside.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_root_reached_through_a_symlink_still_contains_its_children() {
        let (tmp, root) = fixture();
        let linked_root = tmp.path().join("link-to-root");
        std::os::unix::fs::symlink(&root, &linked_root).expect("symlink");
        let roots = Roots::resolve_visible(std::slice::from_ref(&linked_root)).expect("resolves");

        assert_eq!(
            roots.as_slice(),
            [std::fs::canonicalize(&root).expect("canonical")],
            "the root is stored canonical, not as the link"
        );
        assert!(
            roots.list(Some(&linked_root.join("inside"))).await.is_ok(),
            "a child reached through the link is inside the root"
        );
    }

    #[tokio::test]
    async fn a_path_that_does_not_exist_is_refused_like_any_other() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        assert!(roots.list(Some(&root.join("nope"))).await.is_err());
    }

    #[tokio::test]
    async fn a_file_is_not_listable() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        assert!(
            roots.list(Some(&root.join("note.txt"))).await.is_err(),
            "listing is for directories; a file is read through `file`"
        );
    }

    #[tokio::test]
    async fn a_file_under_a_root_is_readable() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        assert_eq!(
            roots.file(&root.join("note.txt")).await,
            Ok(std::fs::canonicalize(root.join("note.txt")).expect("canonical"))
        );
    }

    #[tokio::test]
    async fn a_directory_is_not_a_readable_file() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        assert_eq!(
            roots.file(&root.join("inside")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[tokio::test]
    async fn a_parent_traversal_out_of_the_root_is_not_readable() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        let climbed = root.join("..").join("outside").join("secret.txt");

        assert_eq!(roots.file(&climbed).await, Err(Refusal::NotBrowsable));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_out_of_the_root_is_not_readable() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        assert_eq!(
            roots.file(&root.join("escape").join("secret.txt")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[tokio::test]
    async fn a_relative_file_path_is_refused_as_relative() {
        let roots = Roots::resolve_visible(&[]).expect("resolves");

        assert_eq!(
            roots.file(Path::new("note.txt")).await,
            Err(Refusal::Relative)
        );
    }

    #[tokio::test]
    async fn an_absent_file_is_refused_like_any_other() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        assert_eq!(
            roots.file(&root.join("nope.txt")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[tokio::test]
    async fn up_stops_at_the_top_of_a_root() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root);

        let top = roots.list(Some(&root)).await.expect("lists");
        assert_eq!(top.parent, None, "the root's own parent is outside it");

        let inside = roots.list(Some(&root.join("inside"))).await.expect("lists");
        assert_eq!(
            inside.parent,
            Some(std::fs::canonicalize(&root).expect("canonical")),
            "a directory below the top can still go up"
        );
    }

    #[tokio::test]
    async fn no_path_lists_the_roots_themselves() {
        let (tmp, root) = fixture();
        let second = tmp.path().join("second-root");
        std::fs::create_dir(&second).expect("second root");
        let roots = Roots::resolve_visible(&[root.clone(), second.clone()]).expect("resolves");

        let listing = roots.list(None).await.expect("lists");

        assert_eq!(listing.path, None, "the root set is not itself a directory");
        assert_eq!(listing.parent, None);
        assert_eq!(listing.entries.len(), 2);
        assert!(listing.entries.iter().all(|e| e.browsable));
        assert_eq!(
            listing.entries[0].path,
            std::fs::canonicalize(&root).expect("canonical"),
            "declared order is kept"
        );
    }

    /// The no-config default is a single root, so this is the screen most
    /// operators actually meet: the root's contents, not a one-row menu
    /// leading to them.
    #[tokio::test]
    async fn one_root_lists_its_contents_rather_than_itself() {
        let (_tmp, root) = fixture();
        let roots = Roots::resolve_visible(std::slice::from_ref(&root)).expect("resolves");

        let listing = roots.list(None).await.expect("lists");

        assert_eq!(
            listing.path,
            Some(std::fs::canonicalize(&root).expect("canonical")),
            "a collapsed entry screen says which directory it is showing"
        );
        assert_eq!(
            listing.parent, None,
            "the only root's parent is outside it, so there is no way up"
        );
        assert!(
            listing.entries.iter().any(|entry| entry.name == "inside"),
            "the root's own children are what a one-root picker opens onto, got {:?}",
            listing.entries.iter().map(|e| &e.name).collect::<Vec<_>>()
        );
    }

    /// The collapse is decided by the root *count*, so a second root brings the
    /// root set back — and with it the `path: None` a client reads to tell the
    /// two screens apart.
    #[tokio::test]
    async fn a_second_root_restores_the_root_set() {
        let (tmp, root) = fixture();
        let second = tmp.path().join("second-root");
        std::fs::create_dir(&second).expect("second root");

        let one = Roots::resolve_visible(std::slice::from_ref(&root)).expect("resolves");
        let two = Roots::resolve_visible(&[root, second]).expect("resolves");

        assert!(
            one.list(None).await.expect("lists").path.is_some(),
            "one root collapses onto itself"
        );
        assert_eq!(
            two.list(None).await.expect("lists").path,
            None,
            "two roots are a set, which is not a directory"
        );
    }

    /// A single root that has gone away degrades the way it did before the
    /// collapse existed — an empty screen, not a refusal, so the picker still
    /// draws something a person can read.
    #[tokio::test]
    async fn an_unlistable_only_root_falls_back_to_the_root_set() {
        let (tmp, root) = fixture();
        let roots = Roots::resolve_visible(std::slice::from_ref(&root)).expect("resolves");
        std::fs::remove_dir_all(&root).expect("remove the only root");
        drop(tmp);

        let listing = roots
            .list(None)
            .await
            .expect("the entry screen never refuses");

        assert_eq!(listing.path, None);
        assert!(
            listing.entries.is_empty(),
            "a root that will not list is dropped, leaving nothing to browse"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_only_root_it_may_not_read_leaves_an_empty_root_set() {
        use std::os::unix::fs::PermissionsExt;

        let (_tmp, root) = fixture();
        let roots = Roots::resolve_visible(std::slice::from_ref(&root)).expect("resolves");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        if std::fs::read_dir(&root).is_ok() {
            // A process that bypasses permissions, root among them, still reads it.
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755))
                .expect("chmod back");
            return;
        }

        let listing = roots.list(None).await;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755))
            .expect("chmod back");

        let listing = listing.expect("the entry screen never refuses");
        assert_eq!(listing.path, None);
        assert!(
            listing.entries.is_empty(),
            "a root whose listing failed is not offered as browsable"
        );
    }

    #[test]
    fn no_configured_roots_means_the_daemon_s_own_directory() {
        let roots = Roots::resolve_visible(&[]).expect("resolves");

        assert_eq!(
            roots.as_slice(),
            [std::fs::canonicalize(std::env::current_dir().expect("cwd")).expect("canonical")],
            "an operator who wrote no config browses exactly where the daemon runs"
        );
    }

    #[tokio::test]
    async fn with_no_configured_roots_nothing_above_the_daemon_s_directory_lists() {
        let (tmp, _root) = fixture();
        let roots = Roots::resolve_visible(&[]).expect("resolves");

        assert!(
            roots.list(Some(tmp.path())).await.is_err(),
            "the default root contains no unrelated temp directory"
        );
        assert!(
            roots.list(Some(Path::new("/"))).await.is_err(),
            "and certainly not the filesystem root"
        );
    }

    #[tokio::test]
    async fn a_relative_path_is_refused_even_where_it_would_resolve_inside_a_root() {
        let roots = Roots::resolve_visible(&[]).expect("resolves");

        assert_eq!(
            roots.list(Some(Path::new("."))).await.map(|_| ()),
            Err(Refusal::Relative),
            "`.` names the daemon's own directory, the default root, and is still refused"
        );
    }

    #[test]
    fn a_root_that_is_not_there_fails_startup() {
        let tmp = tempfile::tempdir().expect("temp dir");

        let err = Roots::resolve_visible(&[tmp.path().join("absent")]).expect_err("refused");

        assert!(
            err.to_string().contains("absent"),
            "the message names the root the operator wrote: {err}"
        );
    }

    #[test]
    fn a_root_that_is_a_file_fails_startup() {
        let tmp = tempfile::tempdir().expect("temp dir");
        let file = tmp.path().join("not-a-dir");
        std::fs::write(&file, b"").expect("file");

        assert!(Roots::resolve_visible(&[file]).is_err());
    }

    #[test]
    fn two_roots_naming_one_directory_are_offered_once() {
        let (_tmp, root) = fixture();

        let roots = Roots::resolve_visible(&[root.clone(), root.join("inside").join("..")])
            .expect("both resolve to the root");

        assert_eq!(roots.as_slice().len(), 1);
    }

    /// ```text
    /// root/
    ///   .uniji/
    ///     devices.json
    ///     worktrees/repo/
    ///       main.rs
    /// ```
    fn data_dir_under(root: &Path) -> PathBuf {
        let data = root.join(".uniji");
        let worktree = data.join("worktrees").join("repo");
        std::fs::create_dir_all(&worktree).expect("worktree");
        std::fs::write(data.join("devices.json"), b"{}").expect("devices");
        std::fs::write(worktree.join("main.rs"), b"fn main() {}").expect("source");
        data
    }

    #[tokio::test]
    async fn the_data_directory_is_not_browsable_under_a_root_that_contains_it() {
        let (_tmp, root) = fixture();
        let data = data_dir_under(&root);
        let roots = roots_of(&root).hiding(&Instance::at(&data), None);

        assert_eq!(roots.list(Some(&data)).await, Err(Refusal::NotBrowsable));
        assert_eq!(
            roots.file(&data.join("devices.json")).await,
            Err(Refusal::NotBrowsable)
        );
        let listing = roots.list(Some(&root)).await.expect("lists");
        let row = listing
            .entries
            .iter()
            .find(|e| e.name == ".uniji")
            .expect("the row is still drawn");
        assert!(!row.browsable, "the data directory is not offered");
    }

    #[tokio::test]
    async fn a_data_directory_in_the_temporary_folder_is_not_attachable() {
        let tmp = tempfile::tempdir().expect("temp dir");
        let root = tmp.path().join("root");
        let scratch = tmp.path().join("temp");
        let data = scratch.join("instance");
        std::fs::create_dir(&root).expect("root");
        std::fs::create_dir_all(&data).expect("data");
        std::fs::write(data.join("session.json"), "{}").expect("a session");
        std::fs::write(scratch.join("page.html"), "<p>x").expect("a page");
        let roots = roots_of(&root)
            .hiding(&Instance::at(&data), None)
            .attaching_from(&scratch);

        assert!(roots.attachable(&scratch.join("page.html")).await.is_ok());
        assert_eq!(
            roots.attachable(&data.join("session.json")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_into_the_data_directory_is_refused() {
        let (_tmp, root) = fixture();
        let data = data_dir_under(&root);
        std::os::unix::fs::symlink(data.join("devices.json"), root.join("tokens.json"))
            .expect("symlink");
        let roots = roots_of(&root).hiding(&Instance::at(&data), None);

        assert_eq!(
            roots.file(&root.join("tokens.json")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[tokio::test]
    async fn session_worktrees_in_the_data_directory_stay_reachable() {
        let (_tmp, root) = fixture();
        let data = data_dir_under(&root);
        let roots = roots_of(&root).hiding(&Instance::at(&data), None);
        let worktree = data.join("worktrees").join("repo");

        assert!(roots.list(Some(&worktree)).await.is_ok());
        assert!(roots.file(&worktree.join("main.rs")).await.is_ok());
    }

    /// ```text
    /// root/                  the home every instance's directory sits in
    ///   .uniji/sessions/a.jsonl
    ///   .uniji-other/translator/listener-token
    ///   .uniji-other/worktrees/repo/main.rs
    ///   .uniji-mine/worktrees/repo/main.rs   this daemon's
    ///   .unijis/notes.txt                    not an instance
    /// ```
    fn instances_under(root: &Path) -> Instance {
        let write = |path: PathBuf| {
            std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
            std::fs::write(path, b"x").expect("file");
        };
        write(root.join(".uniji/sessions/a.jsonl"));
        write(root.join(".uniji-other/translator/listener-token"));
        write(root.join(".uniji-other/worktrees/repo/main.rs"));
        write(root.join(".uniji-mine/worktrees/repo/main.rs"));
        write(root.join(".unijis/notes.txt"));
        Instance::at(root.join(".uniji-mine"))
    }

    #[tokio::test]
    async fn a_named_instance_hides_every_instance_s_data_directory() {
        let (_tmp, root) = fixture();
        let mine = instances_under(&root);
        let roots = roots_of(&root).hiding(&mine, Some(&root));

        for dir in [".uniji", ".uniji-other", ".uniji-mine"] {
            assert_eq!(
                roots.list(Some(&root.join(dir))).await,
                Err(Refusal::NotBrowsable),
                "{dir}"
            );
        }
        for file in [
            ".uniji/sessions/a.jsonl",
            ".uniji-other/translator/listener-token",
            ".uniji-other/worktrees/repo/main.rs",
        ] {
            assert_eq!(
                roots.file(&root.join(file)).await,
                Err(Refusal::NotBrowsable),
                "{file}"
            );
        }
        let listing = roots.list(Some(&root)).await.expect("lists");
        for entry in listing
            .entries
            .iter()
            .filter(|e| e.name.starts_with(".uniji"))
        {
            assert_eq!(entry.browsable, entry.name == ".unijis", "{}", entry.name);
        }
        assert!(
            roots
                .file(&mine.worktrees_dir().join("repo/main.rs"))
                .await
                .is_ok()
        );
        assert!(roots.file(&root.join(".unijis/notes.txt")).await.is_ok());
    }

    #[tokio::test]
    async fn an_instance_created_later_is_hidden_too() {
        let (_tmp, root) = fixture();
        let roots = roots_of(&root).hiding(&Instance::at(root.join(".uniji")), Some(&root));
        std::fs::create_dir_all(root.join(".uniji-later")).expect("created later");
        std::fs::write(root.join(".uniji-later/devices.json"), b"{}").expect("devices");

        assert_eq!(
            roots.file(&root.join(".uniji-later/devices.json")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[tokio::test]
    async fn a_data_directory_given_elsewhere_hides_it_and_every_instance() {
        let (tmp, root) = fixture();
        instances_under(&root);
        let elsewhere = Instance::at(tmp.path().join("outside/data"));
        std::fs::create_dir_all(elsewhere.data_dir()).expect("data dir");
        std::fs::write(elsewhere.data_dir().join("devices.json"), b"{}").expect("devices");
        let roots = Roots::resolve_visible(&[root.clone(), tmp.path().join("outside")])
            .expect("resolves")
            .hiding(&elsewhere, Some(&root));

        assert_eq!(
            roots.file(&elsewhere.data_dir().join("devices.json")).await,
            Err(Refusal::NotBrowsable)
        );
        assert_eq!(
            roots.file(&root.join(".uniji/sessions/a.jsonl")).await,
            Err(Refusal::NotBrowsable)
        );
    }

    #[tokio::test]
    async fn a_child_holding_a_git_file_or_directory_is_a_repository_root() {
        let (_tmp, root) = fixture();
        std::fs::create_dir_all(root.join("checkout").join(".git")).expect("checkout");
        std::fs::create_dir(root.join("linked")).expect("linked");
        std::fs::write(root.join("linked").join(".git"), b"gitdir: /elsewhere\n").expect("file");
        std::fs::create_dir(root.join("pointing-out")).expect("pointing-out");
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            root.parent().expect("tmp").join("outside"),
            root.join("pointing-out").join(".git"),
        )
        .expect("symlinked .git");
        let roots = roots_of(&root);

        let listing = roots.list(Some(&root)).await.expect("lists");
        let marked = |name: &str| {
            listing
                .entries
                .iter()
                .find(|entry| entry.name == name)
                .map(|entry| entry.is_repo_root)
        };

        assert_eq!(marked("checkout"), Some(Some(true)));
        assert_eq!(marked("linked"), Some(Some(true)));
        assert_eq!(marked("inside"), Some(Some(false)));
        assert_eq!(
            marked("pointing-out"),
            Some(Some(false)),
            "a symlinked `.git` is not followed out of the root"
        );
        assert_eq!(marked("note.txt"), Some(None), "a file says nothing");
        assert_eq!(
            marked("escape"),
            Some(None),
            "a row that does not open says nothing"
        );
    }

    #[tokio::test]
    async fn a_root_in_the_root_set_says_whether_it_is_a_repository_root() {
        let (tmp, root) = fixture();
        std::fs::create_dir(root.join(".git")).expect("checkout");
        let second = tmp.path().join("second");
        std::fs::create_dir(&second).expect("second");
        let roots = Roots::resolve_visible(&[root.clone(), second]).expect("roots resolve");

        let listing = roots.list(None).await.expect("lists");

        let marks: Vec<Option<bool>> = listing.entries.iter().map(|e| e.is_repo_root).collect();
        assert_eq!(marks, [Some(true), Some(false)]);
    }

    #[test]
    fn a_data_directory_not_yet_created_is_hidden_at_its_canonical_path() {
        let (tmp, root) = fixture();
        let linked_root = tmp.path().join("link-to-root");
        std::os::unix::fs::symlink(&root, &linked_root).expect("symlink");
        let roots = roots_of(&root).hiding(
            &Instance::at(linked_root.join("later").join(".uniji")),
            None,
        );
        std::fs::create_dir_all(root.join("later").join(".uniji")).expect("created later");

        let canonical =
            std::fs::canonicalize(root.join("later").join(".uniji")).expect("canonical");
        assert!(!roots.contains(&canonical));
        assert!(roots.contains(canonical.parent().expect("parent")));
    }
}
