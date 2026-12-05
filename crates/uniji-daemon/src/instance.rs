//! One daemon per data directory, and only its owner can reach it.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Seek, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use uniji_config::Instance;

pub(crate) const SOCKET_MODE: u32 = 0o600;

/// The data directory this daemon holds. Dropping it releases the lock.
#[derive(Debug)]
pub(crate) struct Claim {
    _lock: File,
    pub(crate) sessions_dir: PathBuf,
}

/// Makes the data directory private, takes its lock, and clears the socket
/// path for binding — refusing when another daemon holds either.
pub(crate) fn claim(instance: &Instance) -> Result<Claim> {
    let data_dir = instance.data_dir();
    uniji_config::create_private_dir(data_dir)
        .with_context(|| format!("creating data dir {}", data_dir.display()))?;
    let lock = lock(instance)?;

    let sessions_dir = instance.sessions_dir();
    uniji_config::create_private_dir(&sessions_dir).context("creating sessions dir")?;
    clear_socket(&instance.socket())?;

    Ok(Claim {
        _lock: lock,
        sessions_dir,
    })
}

fn lock(instance: &Instance) -> Result<File> {
    let path = instance.lock_file();
    // Not truncated on open: the holder's pid and socket are the refusal message.
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            let mut holder = String::new();
            let _ = file.read_to_string(&mut holder);
            bail!(
                "another Uniji daemon already uses {} ({}); stop it before starting this one",
                instance.data_dir().display(),
                describe_holder(&holder),
            );
        }
        Err(TryLockError::Error(err)) => {
            return Err(err).with_context(|| format!("locking {}", path.display()));
        }
    }
    file.set_len(0)?;
    file.rewind()?;
    writeln!(
        file,
        "pid={}\nsocket={}",
        std::process::id(),
        instance.socket().display()
    )?;
    Ok(file)
}

fn describe_holder(contents: &str) -> String {
    let field = |key: &str| {
        contents
            .lines()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
            .unwrap_or("unknown")
    };
    format!("pid {}, socket {}", field("pid"), field("socket"))
}

/// A socket file nobody answers on is a crashed daemon's leftover; one that
/// answers belongs to a live daemon and is never taken over.
fn clear_socket(socket_path: &Path) -> Result<()> {
    if std::fs::symlink_metadata(socket_path).is_err() {
        return Ok(());
    }
    if UnixStream::connect(socket_path).is_ok() {
        bail!(
            "a Uniji daemon is already serving {}; stop it, or start this one with another --instance",
            socket_path.display()
        );
    }
    std::fs::remove_file(socket_path)
        .with_context(|| format!("removing stale socket {}", socket_path.display()))
}

/// Narrows a freshly bound socket to its owner.
pub(crate) fn make_socket_private(socket_path: &Path) -> Result<()> {
    std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(SOCKET_MODE))
        .with_context(|| format!("setting the mode of {}", socket_path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// A child another test is spawning holds a copy of every descriptor until
    /// it execs, so a dropped lock or socket can outlive its owner for a moment.
    fn claimed_once_free(instance: &Instance) -> Claim {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match claim(instance) {
                Ok(claim) => return claim,
                Err(error) => assert!(std::time::Instant::now() < deadline, "{error:#}"),
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn the_data_and_sessions_directories_are_private() {
        let root = tempfile::tempdir().unwrap();
        let instance = Instance::at(root.path().join("uniji"));
        let claim = claim(&instance).unwrap();
        assert_eq!(mode(instance.data_dir()), uniji_config::PRIVATE_DIR_MODE);
        assert_eq!(mode(&claim.sessions_dir), uniji_config::PRIVATE_DIR_MODE);
        assert_eq!(mode(&instance.lock_file()), 0o600);
    }

    #[test]
    fn a_wider_existing_data_directory_is_narrowed() {
        let root = tempfile::tempdir().unwrap();
        let instance = Instance::at(root.path().join("uniji"));
        std::fs::create_dir(instance.data_dir()).unwrap();
        std::fs::set_permissions(instance.data_dir(), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        let _claim = claim(&instance).unwrap();
        assert_eq!(mode(instance.data_dir()), uniji_config::PRIVATE_DIR_MODE);
    }

    #[test]
    fn a_second_daemon_on_the_same_data_directory_names_the_first() {
        let root = tempfile::tempdir().unwrap();
        let instance = Instance::at(root.path().join("uniji"));
        let _first = claim(&instance).unwrap();

        let err = claim(&instance).unwrap_err().to_string();
        assert!(err.contains("another Uniji daemon"), "{err}");
        assert!(
            err.contains(&format!("pid {}", std::process::id())),
            "{err}"
        );
        assert!(
            err.contains(&instance.socket().display().to_string()),
            "{err}"
        );
    }

    #[test]
    fn the_lock_is_released_with_the_instance() {
        let root = tempfile::tempdir().unwrap();
        let instance = Instance::at(root.path().join("uniji"));
        drop(claim(&instance).unwrap());
        claimed_once_free(&instance);
    }

    #[test]
    fn two_data_directories_are_two_daemons() {
        let root = tempfile::tempdir().unwrap();
        let _a = claim(&Instance::at(root.path().join("a"))).unwrap();
        let _b = claim(&Instance::at(root.path().join("b"))).unwrap();
    }

    #[test]
    fn a_live_socket_is_never_taken_over() {
        let root = tempfile::tempdir().unwrap();
        let instance = Instance::at(root.path().join("uniji"));
        uniji_config::create_private_dir(instance.data_dir()).unwrap();
        let _live = std::os::unix::net::UnixListener::bind(instance.socket()).unwrap();

        let err = claim(&instance).unwrap_err().to_string();
        assert!(err.contains("already serving"), "{err}");
        assert!(instance.socket().exists());
    }

    #[test]
    fn a_stale_socket_is_cleared() {
        let root = tempfile::tempdir().unwrap();
        let instance = Instance::at(root.path().join("uniji"));
        uniji_config::create_private_dir(instance.data_dir()).unwrap();
        drop(std::os::unix::net::UnixListener::bind(instance.socket()).unwrap());
        assert!(instance.socket().exists());

        let _claim = claimed_once_free(&instance);
        assert!(!instance.socket().exists());
    }

    #[tokio::test]
    async fn the_bound_socket_is_private() {
        let root = tempfile::tempdir().unwrap();
        let socket = root.path().join("uniji.sock");
        let _listener = crate::ipc::bind(&socket).unwrap();
        assert_eq!(mode(&socket), SOCKET_MODE);
    }
}
