//! Which Uniji a process belongs to: a data directory, and every path under it.

use std::ffi::{OsStr, OsString};
use std::path::{Component, Path, PathBuf};

use crate::paths::{DEFAULT_DIR_NAME, NoDataDir, data_dir};

/// The variable that names an instance for every command started from one shell.
pub(crate) const INSTANCE_ENV: &str = "UNIJI_INSTANCE";

/// One Uniji's data directory, the only place a path on disk is derived from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instance {
    data_dir: PathBuf,
    credentials_dir: PathBuf,
}

/// An instance that cannot be resolved.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InstanceError {
    /// The platform reports no home directory to anchor a data directory to.
    #[error(transparent)]
    NoDataDir(#[from] NoDataDir),
    /// An instance name carries a character outside letters, digits, `.`, `_` and `-`.
    #[error("instance {0:?}: expected a name of letters, digits, '.', '_' or '-'")]
    BadName(String),
    /// `--data-dir` could not be made absolute.
    #[error("resolving --data-dir {}: {source}", path.display())]
    DataDir {
        /// The path as given.
        path: PathBuf,
        /// The underlying error.
        source: std::io::Error,
    },
}

impl Instance {
    /// The instance whose data directory is `data_dir`, taken as given.
    #[must_use]
    pub fn at(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        Self {
            credentials_dir: data_dir.clone(),
            data_dir,
        }
    }

    /// The instance a command runs in: `--data-dir` when given, else the name
    /// `--instance` gives, else the one `UNIJI_INSTANCE` names, else the default instance.
    ///
    /// # Errors
    ///
    /// Fails when the name is not a valid instance name, when `--data-dir`
    /// cannot be made absolute, or when there is no home directory.
    pub fn resolve(name: Option<&str>, data_dir: Option<&Path>) -> Result<Self, InstanceError> {
        Self::resolve_from(
            name,
            data_dir,
            std::env::var_os(INSTANCE_ENV),
            crate::paths::data_dir,
        )
    }

    fn resolve_from(
        name: Option<&str>,
        explicit: Option<&Path>,
        env: Option<OsString>,
        default_dir: impl FnOnce() -> Result<PathBuf, NoDataDir>,
    ) -> Result<Self, InstanceError> {
        if let Some(path) = explicit {
            return std::path::absolute(path)
                .map(|absolute| Self::at(resolved_through_existing(&absolute)))
                .map_err(|source| InstanceError::DataDir {
                    path: path.to_path_buf(),
                    source,
                });
        }
        let name = match (name, env) {
            (Some(name), _) => Some(name.to_owned()),
            (None, Some(env)) => Some(
                env.into_string()
                    .map_err(|raw| InstanceError::BadName(raw.to_string_lossy().into_owned()))?,
            ),
            (None, None) => None,
        };
        let base = default_dir()?;
        let dir = match name.as_deref().map(slug).transpose()?.flatten() {
            None => base.clone(),
            Some(slug) => {
                let mut dir = base.clone().into_os_string();
                dir.push("-");
                dir.push(slug);
                PathBuf::from(dir)
            }
        };
        Ok(Self {
            data_dir: resolved_through_existing(&dir),
            credentials_dir: resolved_through_existing(&base),
        })
    }

    /// The instance's data directory.
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// The daemon's socket.
    #[must_use]
    pub fn socket(&self) -> PathBuf {
        self.data_dir.join("uniji.sock")
    }

    /// Where the daemon keeps its sessions.
    #[must_use]
    pub fn sessions_dir(&self) -> PathBuf {
        self.data_dir.join("sessions")
    }

    /// Where the daemon creates session worktrees.
    #[must_use]
    pub fn worktrees_dir(&self) -> PathBuf {
        self.data_dir.join("worktrees")
    }

    /// The paired devices.
    #[must_use]
    pub fn devices_file(&self) -> PathBuf {
        self.data_dir.join("devices.json")
    }

    /// A client's backend secrets: the default instance's for every named one, since
    /// `[servers]` is shared; a `--data-dir` keeps its own.
    #[must_use]
    pub fn credentials(&self) -> crate::CredentialStore {
        crate::CredentialStore::at(
            self.credentials_dir
                .join(crate::credentials::CREDENTIALS_FILE),
        )
    }

    /// The lock a running daemon holds.
    #[must_use]
    pub fn lock_file(&self) -> PathBuf {
        self.data_dir.join("daemon.lock")
    }

    /// Where a daemon a client started logs; a supervised daemon logs elsewhere.
    #[must_use]
    pub fn daemon_log(&self) -> PathBuf {
        self.data_dir.join("daemon.log")
    }

    /// The adapter hosts' sockets, logs and records.
    #[must_use]
    pub fn hosts_dir(&self) -> PathBuf {
        self.data_dir.join("hosts")
    }

    /// The push registration.
    #[must_use]
    pub fn push_file(&self) -> PathBuf {
        self.data_dir.join("push.json")
    }

    /// The commands a session can run.
    #[must_use]
    pub fn commands_file(&self) -> PathBuf {
        self.data_dir.join("commands.json")
    }

    /// Where `uniji agent add` installs a registry binary.
    #[must_use]
    pub fn adapters_dir(&self) -> PathBuf {
        self.data_dir.join("adapters")
    }

    /// What the translator of server kind `kind` keeps: its listener token, and anything
    /// else of its own.
    #[must_use]
    pub fn translator_dir(&self, kind: &str) -> PathBuf {
        self.data_dir.join(kind)
    }

    /// The registered launchd or systemd job that runs this instance's daemon, if one exists.
    /// A client never starts a daemon of its own beside it, since that daemon would take
    /// the lock the supervised one needs.
    #[must_use]
    pub fn supervisor_job(&self) -> Option<PathBuf> {
        self.supervisor_job_under(std::env::var_os("XDG_CONFIG_HOME"))
    }

    fn supervisor_job_under(&self, xdg_config_home: Option<OsString>) -> Option<PathBuf> {
        let home = self.data_dir.parent()?;
        let dir_name = self.data_dir.file_name()?;
        if !is_instance_dir_name(dir_name) {
            return None;
        }
        let instance = dir_name
            .to_str()?
            .strip_prefix(DEFAULT_DIR_NAME)?
            .strip_prefix('-');
        supervisor_job_files(home, instance, xdg_config_home)
            .into_iter()
            .find(|job| job.exists())
    }
}

/// The job files `lifecycle/uniji-service` and Homebrew's `service do` write for an instance's
/// daemon, under the supervisor this platform runs.
fn supervisor_job_files(
    home: &Path,
    instance: Option<&str>,
    xdg_config_home: Option<OsString>,
) -> Vec<PathBuf> {
    let label = match instance {
        None => "sh.uniji.daemon".to_owned(),
        Some(slug) => format!("sh.uniji.{slug}.daemon"),
    };
    let (dir, extension, brew_label) = if cfg!(target_os = "macos") {
        (
            home.join("Library/LaunchAgents"),
            "plist",
            "homebrew.mxcl.uniji",
        )
    } else {
        let config = xdg_config_home.map_or_else(|| home.join(".config"), PathBuf::from);
        (config.join("systemd/user"), "service", "homebrew.uniji")
    };
    let mut files = vec![dir.join(format!("{label}.{extension}"))];
    if instance.is_none() {
        files.push(dir.join(format!("{brew_label}.{extension}")));
    }
    files
}

/// The directory every instance's data directory sits in: `.uniji` and each
/// `.uniji-<name>` beside it.
///
/// # Errors
///
/// Fails when the platform reports no home directory.
pub fn instances_parent() -> Result<PathBuf, NoDataDir> {
    let default = data_dir()?;
    Ok(default
        .parent()
        .map_or_else(PathBuf::new, Path::to_path_buf))
}

/// Whether `name` is an instance's data directory in [`instances_parent`]:
/// `.uniji`, or `.uniji-` followed by a name [`Instance::resolve`] accepts.
#[must_use]
pub fn is_instance_dir_name(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    match name.strip_prefix(DEFAULT_DIR_NAME) {
        Some("") => true,
        Some(suffix) => suffix
            .strip_prefix('-')
            .is_some_and(|slug_part| slug(slug_part).ok().flatten() == Some(slug_part)),
        None => false,
    }
}

/// Every process derives byte-identical paths from one instance: a wedged
/// adapter host is identified by the socket path on its command line. The
/// nearest existing ancestor resolves through the filesystem, so `..` after a
/// symbolic link follows it, and only the missing rest folds.
fn resolved_through_existing(path: &Path) -> PathBuf {
    let components: Vec<Component<'_>> = path.components().collect();
    for existing in (1..=components.len()).rev() {
        let prefix: PathBuf = components[..existing].iter().collect();
        let Ok(mut resolved) = std::fs::canonicalize(&prefix) else {
            continue;
        };
        for component in &components[existing..] {
            match component {
                Component::CurDir => {}
                Component::ParentDir => {
                    resolved.pop();
                }
                other => resolved.push(other),
            }
        }
        return resolved;
    }
    path.to_path_buf()
}

/// The service script's rule for an instance name: surrounding whitespace trimmed, then letters, digits, `.`, `_` and `-`, and
/// neither `.` nor `..`. An empty name is the default instance.
fn slug(raw: &str) -> Result<Option<&str>, InstanceError> {
    if raw.is_empty() {
        return Ok(None);
    }
    let slug = raw.trim();
    let allowed = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    if slug.is_empty() || slug == "." || slug == ".." || !slug.chars().all(allowed) {
        return Err(InstanceError::BadName(raw.to_owned()));
    }
    Ok(Some(slug))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolved(
        name: Option<&str>,
        explicit: Option<&str>,
        env: Option<&str>,
    ) -> Result<PathBuf, InstanceError> {
        Instance::resolve_from(
            name,
            explicit.map(Path::new),
            env.map(OsString::from),
            data_dir,
        )
        .map(|instance| instance.data_dir)
    }

    fn resolved_under(home: &Path, name: Option<&str>, explicit: Option<&Path>) -> Instance {
        Instance::resolve_from(name, explicit, None, || Ok(home.join(DEFAULT_DIR_NAME))).unwrap()
    }

    #[test]
    fn a_named_instance_reads_the_credentials_the_default_one_wrote() {
        let home = tempfile::tempdir().unwrap();
        let default = resolved_under(home.path(), None, None);
        let named = resolved_under(home.path(), Some("work"), None);
        assert_ne!(named.data_dir(), default.data_dir());
        assert_eq!(
            named.credentials().path(),
            default.data_dir().join("credentials.json")
        );

        let credential = crate::Credential {
            token: Some("t".into()),
            ..crate::Credential::default()
        };
        default
            .credentials()
            .set("server", credential.clone())
            .unwrap();
        assert_eq!(named.credentials().get("server").unwrap(), Some(credential));
    }

    #[test]
    fn a_data_directory_keeps_its_own_credentials() {
        let home = tempfile::tempdir().unwrap();
        let elsewhere = home.path().join("elsewhere");
        let instance = resolved_under(home.path(), Some("work"), Some(&elsewhere));
        assert_eq!(
            instance.credentials().path(),
            instance.data_dir().join("credentials.json")
        );
        assert_eq!(
            Instance::at("/d").credentials().path(),
            Path::new("/d/credentials.json")
        );
    }

    fn home() -> PathBuf {
        resolved_through_existing(&data_dir().expect("this platform has a home directory"))
    }

    fn sibling(suffix: &str) -> PathBuf {
        PathBuf::from(format!("{}{suffix}", home().display()))
    }

    #[test]
    fn no_name_is_the_default_instance() {
        assert_eq!(resolved(None, None, None).unwrap(), home());
        assert_eq!(resolved(None, None, Some("")).unwrap(), home());
        assert_eq!(resolved(Some(""), None, Some("feat-x")).unwrap(), home());
    }

    #[test]
    fn a_name_is_a_sibling_data_directory() {
        assert_eq!(
            resolved(None, None, Some("feat-x")).unwrap(),
            sibling("-feat-x")
        );
        assert_eq!(
            resolved(Some("a.b_c"), None, None).unwrap(),
            sibling("-a.b_c")
        );
    }

    #[test]
    fn the_flag_wins_over_the_environment() {
        assert_eq!(
            resolved(Some("flag"), None, Some("env")).unwrap(),
            sibling("-flag")
        );
    }

    #[test]
    fn a_data_directory_wins_over_any_name() {
        assert_eq!(
            resolved(Some("flag"), Some("/srv/u"), Some("env")).unwrap(),
            PathBuf::from("/srv/u")
        );
    }

    #[test]
    fn a_relative_data_directory_is_made_absolute() {
        let dir = resolved(None, Some("rel/dir"), None).unwrap();
        assert!(dir.is_absolute(), "{}", dir.display());
        assert!(dir.ends_with("rel/dir"), "{}", dir.display());
    }

    #[test]
    fn a_parent_component_after_a_symlink_follows_the_link() {
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real");
        std::fs::create_dir_all(real.join("sub")).unwrap();
        std::os::unix::fs::symlink(real.join("sub"), root.path().join("link")).unwrap();

        let given = root.path().join("link/../x");
        assert_eq!(
            resolved(None, Some(given.to_str().unwrap()), None).unwrap(),
            std::fs::canonicalize(&real).unwrap().join("x")
        );
    }

    #[test]
    fn an_existing_ancestor_resolves_to_its_canonical_form() {
        let root = tempfile::tempdir().unwrap();
        let given = root.path().join("a/../b/c");
        assert_eq!(
            resolved(None, Some(given.to_str().unwrap()), None).unwrap(),
            std::fs::canonicalize(root.path()).unwrap().join("b/c")
        );
    }

    #[test]
    fn instance_directory_names_follow_the_slug_rules() {
        for name in [".uniji", ".uniji-work", ".uniji-feat.x_1"] {
            assert!(is_instance_dir_name(OsStr::new(name)), "{name}");
        }
        for name in [
            ".unijis",
            ".uniji-",
            ".uniji-a b",
            ".uniji-..",
            "uniji",
            ".uniji-a/b",
        ] {
            assert!(!is_instance_dir_name(OsStr::new(name)), "{name}");
        }
    }

    #[test]
    fn a_data_directory_is_free_of_dot_components() {
        assert_eq!(
            resolved(None, Some("/srv/new/../u/./d"), None).unwrap(),
            PathBuf::from("/srv/u/d")
        );
    }

    /// The cases `scripts/uniji-service.test.ts` pins for the service script.
    #[test]
    fn a_name_follows_the_service_script_s_slug_rules() {
        assert_eq!(
            resolved(None, None, Some("  feat-x \t")).unwrap(),
            sibling("-feat-x")
        );
        for bad in [" ", "a/b", "a b", ".", "..", "é", "a:b"] {
            assert!(
                matches!(
                    resolved(None, None, Some(bad)),
                    Err(InstanceError::BadName(_))
                ),
                "{bad:?} must be refused"
            );
        }
    }

    #[test]
    fn every_path_lives_under_the_data_directory() {
        let instance = Instance::at("/d");
        for path in [
            instance.socket(),
            instance.sessions_dir(),
            instance.worktrees_dir(),
            instance.devices_file(),
            instance.lock_file(),
            instance.daemon_log(),
            instance.hosts_dir(),
            instance.push_file(),
            instance.commands_file(),
            instance.adapters_dir(),
            instance.translator_dir("kind"),
        ] {
            assert_eq!(path.parent(), Some(Path::new("/d")), "{}", path.display());
        }
    }

    fn registered(home: &Path, job: &Path) -> PathBuf {
        let job = home.join(job);
        std::fs::create_dir_all(job.parent().unwrap()).unwrap();
        std::fs::write(&job, "").unwrap();
        job
    }

    #[test]
    fn an_instance_without_a_registered_job_is_unsupervised() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(
            Instance::at(home.path().join(".uniji")).supervisor_job_under(None),
            None
        );
    }

    #[test]
    fn each_instance_reads_its_own_job() {
        let home = tempfile::tempdir().unwrap();
        let default_job = &supervisor_job_files(home.path(), None, None)[0];
        let job = registered(home.path(), default_job);

        assert_eq!(
            Instance::at(home.path().join(".uniji")).supervisor_job_under(None),
            Some(job)
        );
        assert_eq!(
            Instance::at(home.path().join(".uniji-work")).supervisor_job_under(None),
            None,
            "the default instance's job does not run a named instance's daemon"
        );

        let named = registered(
            home.path(),
            &supervisor_job_files(home.path(), Some("work"), None)[0],
        );
        assert_eq!(
            Instance::at(home.path().join(".uniji-work")).supervisor_job_under(None),
            Some(named)
        );
    }

    #[test]
    fn homebrew_supervises_only_the_default_instance() {
        let home = tempfile::tempdir().unwrap();
        let brew_job = registered(
            home.path(),
            &supervisor_job_files(home.path(), None, None)[1],
        );

        assert_eq!(
            Instance::at(home.path().join(".uniji")).supervisor_job_under(None),
            Some(brew_job)
        );
        assert_eq!(
            supervisor_job_files(home.path(), Some("work"), None).len(),
            1
        );
    }

    #[test]
    fn a_data_directory_outside_the_instance_names_has_no_job() {
        let home = tempfile::tempdir().unwrap();
        registered(
            home.path(),
            &supervisor_job_files(home.path(), None, None)[0],
        );
        assert_eq!(
            Instance::at(home.path().join("elsewhere")).supervisor_job_under(None),
            None
        );
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn a_systemd_job_follows_the_configuration_home() {
        let home = tempfile::tempdir().unwrap();
        let xdg = tempfile::tempdir().unwrap();
        let job = registered(
            xdg.path(),
            Path::new("systemd/user/sh.uniji.daemon.service"),
        );
        let instance = Instance::at(home.path().join(".uniji"));

        assert_eq!(
            instance.supervisor_job_under(Some(xdg.path().into())),
            Some(job)
        );
        assert_eq!(instance.supervisor_job_under(None), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_launchd_job_is_the_service_script_s_plist() {
        assert_eq!(
            supervisor_job_files(Path::new("/h"), Some("work"), None),
            [PathBuf::from(
                "/h/Library/LaunchAgents/sh.uniji.work.daemon.plist"
            )]
        );
        assert_eq!(
            supervisor_job_files(Path::new("/h"), None, None),
            [
                PathBuf::from("/h/Library/LaunchAgents/sh.uniji.daemon.plist"),
                PathBuf::from("/h/Library/LaunchAgents/homebrew.mxcl.uniji.plist"),
            ]
        );
    }
}
