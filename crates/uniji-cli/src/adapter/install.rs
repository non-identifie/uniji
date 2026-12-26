//! Downloading a registry binary, checking its `sha256`, and unpacking it.

use std::io::{Cursor, Read};
use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};

use super::registry::BinaryTarget;

/// Why a [`Fetch`] failed, as the message to print.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct FetchError(pub String);

/// Where bytes come from; the network sits behind it so tests run offline.
pub trait Fetch {
    /// The bytes at `url`.
    ///
    /// # Errors
    ///
    /// When they cannot be fetched whole.
    fn get(&self, url: &str) -> Result<Vec<u8>, FetchError>;
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum InstallError {
    #[error("refusing {url}: archives are fetched over https only")]
    NotHttps { url: String },
    #[error("fetching the archive: {0}")]
    Fetch(#[from] FetchError),
    #[error(
        "{url} does not match the registry's sha256 (expected {expected}, got {actual}); nothing was installed"
    )]
    ChecksumMismatch {
        url: String,
        expected: String,
        actual: String,
    },
    #[error("{url} is not a .tar.gz, .tar.bz2 or .zip archive")]
    UnknownArchive { url: String },
    #[error("unpacking the archive: {0}")]
    Unpack(String),
    #[error("{name:?} is not usable as a directory name")]
    BadName { name: String },
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// `<adapters_dir>/<id>/<version>`.
pub(crate) fn install_root(
    adapters_dir: &Path,
    id: &str,
    version: &str,
) -> Result<PathBuf, InstallError> {
    for name in [id, version] {
        if name.is_empty() || name == ".." || name.contains(['/', '\\']) {
            return Err(InstallError::BadName {
                name: name.to_string(),
            });
        }
    }
    Ok(adapters_dir.join(id).join(version))
}

/// Download, verify, unpack beside `install_root`, then rename into place.
/// Returns the absolute path of the adapter's executable.
pub(crate) fn install_binary(
    fetch: &dyn Fetch,
    target: &BinaryTarget,
    install_root: &Path,
) -> Result<PathBuf, InstallError> {
    if !target.archive.starts_with("https://") {
        return Err(InstallError::NotHttps {
            url: target.archive.clone(),
        });
    }
    let archive = Format::of(&target.archive)?;
    let bytes = fetch.get(&target.archive)?;
    let actual = hex(&Sha256::digest(&bytes));
    if !actual.eq_ignore_ascii_case(&target.sha256) {
        return Err(InstallError::ChecksumMismatch {
            url: target.archive.clone(),
            expected: target.sha256.clone(),
            actual,
        });
    }

    let relative_cmd = Path::new(target.cmd.trim_start_matches("./"));
    if relative_cmd.as_os_str().is_empty()
        || relative_cmd
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(InstallError::Unpack(format!(
            "the registry's cmd {:?} leaves the install directory",
            target.cmd
        )));
    }
    let command = install_root.join(relative_cmd);
    let partial = partial_dir(install_root);
    match std::fs::remove_dir_all(&partial) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    std::fs::create_dir_all(&partial)?;
    let placed = unpack(archive, &bytes, &partial)
        .and_then(|()| make_executable(&partial, relative_cmd))
        .and_then(|()| {
            if install_root.exists() {
                std::fs::remove_dir_all(install_root)?;
            }
            std::fs::rename(&partial, install_root).map_err(InstallError::from)
        });
    if let Err(error) = placed {
        let _ = std::fs::remove_dir_all(&partial);
        return Err(error);
    }
    Ok(command)
}

fn partial_dir(install_root: &Path) -> PathBuf {
    let name = install_root
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    install_root.with_file_name(format!("{name}.partial-{}", std::process::id()))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

#[derive(Clone, Copy)]
enum Format {
    TarGz,
    TarBz2,
    Zip,
}

impl Format {
    fn of(url: &str) -> Result<Self, InstallError> {
        let url_lower = url.to_ascii_lowercase();
        let has = |suffix: &str| url_lower.ends_with(suffix);
        if has(".tar.gz") || has(".tgz") {
            Ok(Self::TarGz)
        } else if has(".tar.bz2") {
            Ok(Self::TarBz2)
        } else if has(".zip") {
            Ok(Self::Zip)
        } else {
            Err(InstallError::UnknownArchive {
                url: url.to_string(),
            })
        }
    }
}

fn unpack(format: Format, bytes: &[u8], into: &Path) -> Result<(), InstallError> {
    match format {
        Format::TarGz => unpack_tar(flate2::read::GzDecoder::new(Cursor::new(bytes)), into),
        Format::TarBz2 => unpack_tar(bzip2::read::BzDecoder::new(Cursor::new(bytes)), into),
        Format::Zip => unpack_zip(bytes, into),
    }
}

fn unpack_tar(reader: impl Read, into: &Path) -> Result<(), InstallError> {
    let mut archive = tar::Archive::new(reader);
    let entries = archive
        .entries()
        .map_err(|error| InstallError::Unpack(error.to_string()))?;
    for entry in entries {
        let mut entry = entry.map_err(|error| InstallError::Unpack(error.to_string()))?;
        let name = entry.path().map(|path| path.display().to_string());
        // `unpack_in` answers false for an entry that would land outside `into`.
        let inside = entry
            .unpack_in(into)
            .map_err(|error| InstallError::Unpack(error.to_string()))?;
        if !inside {
            return Err(InstallError::Unpack(format!(
                "entry {} leaves the install directory",
                name.unwrap_or_default()
            )));
        }
    }
    Ok(())
}

fn unpack_zip(bytes: &[u8], into: &Path) -> Result<(), InstallError> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes))
        .map_err(|error| InstallError::Unpack(error.to_string()))?;
    for index in 0..archive.len() {
        let mut file = archive
            .by_index(index)
            .map_err(|error| InstallError::Unpack(error.to_string()))?;
        let Some(relative) = file.enclosed_name() else {
            return Err(InstallError::Unpack(format!(
                "entry {} leaves the install directory",
                file.name().unwrap_or_default()
            )));
        };
        if relative
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return Err(InstallError::Unpack(format!(
                "entry {} leaves the install directory",
                relative.display()
            )));
        }
        let destination = into.join(&relative);
        if file.is_dir() {
            std::fs::create_dir_all(&destination)?;
            continue;
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut out = {
            use std::os::unix::fs::OpenOptionsExt as _;
            std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(file.unix_mode().map_or(0o666, |mode| mode & 0o777))
                .open(&destination)?
        };
        std::io::copy(&mut file, &mut out)?;
    }
    Ok(())
}

/// `cmd` must be a regular file inside `root`, not a link out of it.
fn make_executable(root: &Path, cmd: &Path) -> Result<(), InstallError> {
    use std::os::unix::fs::PermissionsExt as _;
    let path = root.join(cmd);
    let missing = || InstallError::Unpack(format!("the archive has no {}", cmd.display()));
    let metadata = std::fs::symlink_metadata(&path).map_err(|_| missing())?;
    let inside = path
        .canonicalize()
        .ok()
        .zip(root.canonicalize().ok())
        .is_some_and(|(path, root)| path.starts_with(root));
    if !metadata.is_file() || !inside {
        return Err(InstallError::Unpack(format!(
            "{} is not a regular file inside the install directory",
            cmd.display()
        )));
    }
    let mut permissions = metadata.permissions();
    permissions.set_mode(permissions.mode() | 0o755);
    std::fs::set_permissions(&path, permissions)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    struct Fixed(Vec<u8>);

    impl Fetch for Fixed {
        fn get(&self, _: &str) -> Result<Vec<u8>, FetchError> {
            Ok(self.0.clone())
        }
    }

    struct Never;

    impl Fetch for Never {
        fn get(&self, url: &str) -> Result<Vec<u8>, FetchError> {
            panic!("fetched {url}");
        }
    }

    fn sha(bytes: &[u8]) -> String {
        hex(&Sha256::digest(bytes))
    }

    fn target(url: &str, bytes: &[u8]) -> BinaryTarget {
        BinaryTarget {
            archive: url.to_string(),
            cmd: "./agent".to_string(),
            sha256: sha(bytes),
            args: Vec::new(),
            env: std::collections::BTreeMap::default(),
        }
    }

    fn tar_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for (name, data) in entries {
            let mut header = tar::Header::new_gnu();
            let gnu = header.as_gnu_mut().expect("gnu header");
            gnu.name[..name.len()].copy_from_slice(name.as_bytes());
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, *data).expect("appends");
        }
        builder.into_inner().expect("finishes")
    }

    fn tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&tar_bytes(entries)).expect("writes");
        encoder.finish().expect("finishes")
    }

    fn tar_bz2(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut encoder = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::fast());
        encoder.write_all(&tar_bytes(entries)).expect("writes");
        encoder.finish().expect("finishes")
    }

    fn zip_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, data) in entries {
            writer
                .start_file(*name, zip::write::SimpleFileOptions::default())
                .expect("starts");
            writer.write_all(data).expect("writes");
        }
        writer.finish().expect("finishes").into_inner()
    }

    fn root(dir: &tempfile::TempDir) -> PathBuf {
        install_root(dir.path(), "x", "1").expect("a clean root")
    }

    fn is_empty_or_absent(path: &Path) -> bool {
        std::fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_none()) || !path.exists()
    }

    #[test]
    fn a_checksum_mismatch_writes_nothing() {
        let dir = tempfile::tempdir().expect("dir");
        let bytes = tar_gz(&[("agent", b"#!/bin/sh\n")]);
        let mut wrong = target("https://example.com/a.tar.gz", &bytes);
        wrong.sha256 = "0".repeat(64);
        let root = root(&dir);

        let err = install_binary(&Fixed(bytes), &wrong, &root).expect_err("refused");

        assert!(
            matches!(err, InstallError::ChecksumMismatch { .. }),
            "{err}"
        );
        assert!(is_empty_or_absent(root.parent().expect("parent")));
        assert!(!root.exists());
    }

    #[test]
    fn an_http_archive_is_refused_before_any_fetch() {
        let dir = tempfile::tempdir().expect("dir");
        let plain = target("http://example.com/a.tar.gz", b"");
        let err = install_binary(&Never, &plain, &root(&dir)).expect_err("refused");
        assert!(matches!(err, InstallError::NotHttps { .. }));
    }

    #[test]
    fn each_registry_archive_format_unpacks_and_the_command_is_executable() {
        use std::os::unix::fs::PermissionsExt as _;
        let content: &[(&str, &[u8])] = &[("agent", b"#!/bin/sh\n")];
        for (url, bytes) in [
            ("https://example.com/a.tar.gz", tar_gz(content)),
            ("https://example.com/a.tar.bz2", tar_bz2(content)),
            ("https://example.com/a.zip", zip_bytes(content)),
        ] {
            let dir = tempfile::tempdir().expect("dir");
            let root = root(&dir);
            let command =
                install_binary(&Fixed(bytes.clone()), &target(url, &bytes), &root).expect(url);
            assert_eq!(command, root.join("agent"), "{url}");
            let mode = std::fs::metadata(&command)
                .expect("exists")
                .permissions()
                .mode();
            assert_ne!(mode & 0o111, 0, "{url}");
        }
    }

    #[test]
    fn a_zip_keeps_each_entry_mode_and_not_only_the_commands() {
        let entries = [
            ("agent", 0o755),
            ("claude", 0o755),
            ("notes.txt", 0o644),
            ("shared.txt", 0o666),
        ];
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, mode) in entries {
            let options = zip::write::SimpleFileOptions::default().unix_permissions(mode);
            writer.start_file(name, options).expect("starts");
            writer.write_all(b"#!/bin/sh\n").expect("writes");
        }
        let bytes = writer.finish().expect("finishes").into_inner();
        let url = "https://example.com/a.zip";
        let dir = tempfile::tempdir().expect("dir");
        let root = root(&dir);

        install_binary(&Fixed(bytes.clone()), &target(url, &bytes), &root).expect("installs");

        let mode = |name: &str| {
            std::fs::metadata(root.join(name))
                .expect("exists")
                .permissions()
                .mode()
                & 0o777
        };
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o777)
                .open(root.join("umasked"))
                .expect("creates");
        }
        let allowed = mode("umasked");
        assert_eq!(
            mode("agent"),
            0o755,
            "make_executable sets the command's mode"
        );
        for (name, archived) in &entries[1..] {
            assert_eq!(mode(name), archived & allowed, "{name}");
        }
    }

    #[test]
    fn an_archive_entry_outside_the_root_is_refused_and_nothing_escapes() {
        let tar = tar_gz(&[("../escape", b"x"), ("agent", b"y")]);
        let zip = zip_bytes(&[("../escape", b"x"), ("agent", b"y")]);
        for (url, bytes) in [
            ("https://example.com/a.tar.gz", tar),
            ("https://example.com/a.zip", zip),
        ] {
            let dir = tempfile::tempdir().expect("dir");
            let root = root(&dir);
            let err =
                install_binary(&Fixed(bytes.clone()), &target(url, &bytes), &root).expect_err(url);
            assert!(matches!(err, InstallError::Unpack(_)), "{url}: {err}");
            assert!(!dir.path().join("adapters/x/escape").exists(), "{url}");
            assert!(!dir.path().join("adapters/escape").exists(), "{url}");
            assert!(!root.exists(), "{url}");
            assert!(is_empty_or_absent(root.parent().expect("parent")), "{url}");
        }
    }

    #[test]
    fn a_failed_unpack_leaves_nothing_and_a_retry_succeeds() {
        let dir = tempfile::tempdir().expect("dir");
        let root = root(&dir);
        let good = tar_gz(&[("agent", b"#!/bin/sh\n")]);
        let truncated = good[..good.len() / 2].to_vec();
        let url = "https://example.com/a.tar.gz";

        let mut broken = target(url, &truncated);
        broken.sha256 = sha(&truncated);
        install_binary(&Fixed(truncated), &broken, &root).expect_err("truncated");
        assert!(is_empty_or_absent(root.parent().expect("parent")));

        install_binary(&Fixed(good.clone()), &target(url, &good), &root).expect("retry");
        assert!(root.join("agent").exists());
    }

    #[test]
    fn a_cmd_outside_the_install_root_is_refused_and_chmods_nothing() {
        let outside = tempfile::tempdir().expect("dir");
        let victim = outside.path().join("secret");
        std::fs::write(&victim, "k").expect("writes");
        for cmd in ["../../secret".to_string(), victim.display().to_string()] {
            let dir = tempfile::tempdir().expect("dir");
            let bytes = tar_gz(&[("agent", b"x")]);
            let mut bad = target("https://example.com/a.tar.gz", &bytes);
            bad.cmd = cmd.clone();
            let err = install_binary(&Fixed(bytes), &bad, &root(&dir)).expect_err(&cmd);
            assert!(matches!(err, InstallError::Unpack(_)), "{cmd}: {err}");
        }
        let mode = std::fs::metadata(&victim)
            .expect("exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o111, 0, "the file outside was not made executable");
    }

    #[test]
    fn a_cmd_that_is_a_symlink_out_of_the_root_is_refused() {
        let outside = tempfile::tempdir().expect("dir");
        let victim = outside.path().join("secret");
        std::fs::write(&victim, "k").expect("writes");
        let mut builder = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_size(0);
        header.set_mode(0o777);
        builder
            .append_link(&mut header, "agent", &victim)
            .expect("appends");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder
            .write_all(&builder.into_inner().expect("tar"))
            .expect("writes");
        let bytes = encoder.finish().expect("gzip");
        let dir = tempfile::tempdir().expect("dir");

        let err = install_binary(
            &Fixed(bytes.clone()),
            &target("https://example.com/a.tar.gz", &bytes),
            &root(&dir),
        )
        .expect_err("refused");

        assert!(matches!(err, InstallError::Unpack(_)), "{err}");
        let mode = std::fs::metadata(&victim)
            .expect("exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o111, 0);
    }

    #[test]
    fn a_stale_staging_directory_that_cannot_be_removed_stops_the_install() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("dir");
        let root = root(&dir);
        let locked = partial_dir(&root).join("locked");
        std::fs::create_dir_all(&locked).expect("creates");
        std::fs::write(locked.join("leftover"), b"stale").expect("writes");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555)).expect("locks");
        let bytes = tar_gz(&[("agent", b"new")]);
        let installed = install_binary(
            &Fixed(bytes.clone()),
            &target("https://example.com/a.tar.gz", &bytes),
            &root,
        );
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).expect("unlocks");

        assert!(
            matches!(installed, Err(InstallError::Io(_))),
            "{installed:?}"
        );
        assert!(!root.exists());
    }

    #[test]
    fn an_existing_install_root_is_replaced() {
        let dir = tempfile::tempdir().expect("dir");
        let root = root(&dir);
        let url = "https://example.com/a.tar.gz";
        let first = tar_gz(&[("agent", b"one"), ("old", b"stale")]);
        install_binary(&Fixed(first.clone()), &target(url, &first), &root).expect("first");
        let second = tar_gz(&[("agent", b"two")]);
        install_binary(&Fixed(second.clone()), &target(url, &second), &root).expect("second");

        assert_eq!(std::fs::read(root.join("agent")).expect("reads"), b"two");
        assert!(!root.join("old").exists());
    }
}
