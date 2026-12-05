//! How a configured adapter is installed, read from its command line.

use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Install {
    Npx(Package),
    Uvx(Package),
    Binary(Binary),
    Own(Own),
}

/// What `npx` or `uvx` runs; `name` is absent when the command's flags hide it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Package {
    pub(crate) name: Option<String>,
    pub(crate) pin: Option<Pin>,
}

/// The word that pins a version, as `<prefix><version>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pin {
    pub(crate) word: usize,
    pub(crate) prefix: String,
    pub(crate) version: String,
}

/// A binary unpacked under `<adapters_dir>/<id>/<version>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Binary {
    pub(crate) word: usize,
    pub(crate) id: String,
    pub(crate) version: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Own {
    pub(crate) program: String,
    /// The npm package the program is the entry point of.
    pub(crate) npm: Option<String>,
    /// The command that upgrades it, when its path says who installed it.
    pub(crate) upgrade: Option<String>,
}

/// One version replaced in a command line, and the text that changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommandEdit {
    pub(crate) before: String,
    pub(crate) after: String,
    pub(crate) from: String,
    pub(crate) to: String,
}

impl CommandEdit {
    /// Replaces the whole word where its text is the word itself, else only the span of it
    /// that changes; `None` when neither reads back as the edited command.
    pub(crate) fn new(command: &str, word: usize, to: &str) -> Option<Self> {
        let mut words = shell_words::split(command).ok()?;
        let whole = std::mem::replace(words.get_mut(word)?, to.to_string());
        let reads_back =
            |candidate: &str| shell_words::split(candidate).is_ok_and(|read| read == words);
        let (from, to) = [(whole.as_str(), to), changed_span(&whole, to)]
            .into_iter()
            .find(|(from, to)| {
                !from.is_empty() && replace_where(command, from, to, reads_back).is_some()
            })?;
        Some(Self {
            before: command.to_string(),
            after: replace_where(command, from, to, reads_back)?,
            from: from.to_string(),
            to: to.to_string(),
        })
    }
}

/// The parts of `from` and `to` left once their common prefix and suffix are cut.
fn changed_span<'a>(from: &'a str, to: &'a str) -> (&'a str, &'a str) {
    let prefix = from
        .char_indices()
        .zip(to.chars())
        .find(|((_, a), b)| a != b)
        .map_or(from.len().min(to.len()), |((at, _), _)| at);
    let suffix = from[prefix..]
        .chars()
        .rev()
        .zip(to[prefix..].chars().rev())
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a.len_utf8())
        .sum::<usize>();
    (
        &from[prefix..from.len() - suffix],
        &to[prefix..to.len() - suffix],
    )
}

/// `text` with the one occurrence of `from` replaced that `accept` takes.
pub(crate) fn replace_where(
    text: &str,
    from: &str,
    to: &str,
    accept: impl Fn(&str) -> bool,
) -> Option<String> {
    text.match_indices(from)
        .map(|(at, _)| format!("{}{to}{}", &text[..at], &text[at + from.len()..]))
        .find(|candidate| accept(candidate))
}

/// `None` for a command line with no program in it.
pub(crate) fn read(
    command: &str,
    adapters_dir: &Path,
    on_path: &dyn Fn(&str) -> Option<PathBuf>,
) -> Option<Install> {
    let words = shell_words::split(command).ok()?;
    let at = program_word(&words)?;
    let program = &words[at];
    Some(match file_name(program) {
        "npx" => Install::Npx(npx_package(&words, at + 1)),
        "uvx" => Install::Uvx(uvx_package(&words, at + 1)),
        _ => match downloaded(program, adapters_dir) {
            Some((id, version)) => Install::Binary(Binary {
                word: at,
                id,
                version,
            }),
            None => Install::Own(own(program, on_path(program).as_deref())),
        },
    })
}

fn file_name(program: &str) -> &str {
    Path::new(program)
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or(program)
}

/// The program's index, past an `env` prefix of assignments. Another `env` option may take a
/// word, so `env` is then the program.
fn program_word(words: &[String]) -> Option<usize> {
    if file_name(words.first()?) != "env" {
        return Some(0);
    }
    let found = words
        .iter()
        .enumerate()
        .skip(1)
        .find(|(_, word)| !is_assignment(word) && *word != "-i")
        .map(|(at, _)| at)?;
    Some(if words[found].starts_with('-') {
        0
    } else {
        found
    })
}

fn is_assignment(word: &str) -> bool {
    word.split_once('=').is_some_and(|(name, _)| {
        !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    })
}

const NPX_SWITCHES: &[&str] = &[
    "-y",
    "--yes",
    "-q",
    "--quiet",
    "-s",
    "--silent",
    "--prefer-offline",
    "--prefer-online",
    "--ignore-scripts",
];
const UVX_SWITCHES: &[&str] = &["-q", "--quiet", "-n", "--no-cache", "--isolated"];
const UVX_VALUES: &[&str] = &["-p", "--python", "--with"];

fn npx_package(words: &[String], from: usize) -> Package {
    spec_word(words, from, &["-p", "--package"], NPX_SWITCHES, &[])
        .map_or_else(Package::default, |spec| spec.package(npm_spec))
}

fn uvx_package(words: &[String], from: usize) -> Package {
    spec_word(words, from, &["--from"], UVX_SWITCHES, UVX_VALUES)
        .map_or_else(Package::default, |spec| spec.package(uvx_spec))
}

struct Spec<'a> {
    word: usize,
    flag: &'a str,
    text: &'a str,
}

impl Spec<'_> {
    fn package(&self, read: impl Fn(&str) -> Option<NamedSpec>) -> Package {
        let Some((name, pin)) = read(self.text) else {
            return Package::default();
        };
        Package {
            name: Some(name),
            pin: pin.map(|(prefix, version)| Pin {
                word: self.word,
                prefix: format!("{}{prefix}", self.flag),
                version,
            }),
        }
    }
}

/// The word naming the package: the `naming` flag's value, else the first that is no flag.
/// An unlisted flag may take a word or change the index, so it reads as no package.
fn spec_word<'a>(
    words: &'a [String],
    from: usize,
    naming: &[&str],
    switches: &[&str],
    values: &[&str],
) -> Option<Spec<'a>> {
    let mut named: Option<Spec<'a>> = None;
    let mut at = from;
    while let Some(word) = words.get(at).map(String::as_str) {
        let flag = word.split_once('=').map(|(flag, _)| flag);
        let found = if naming.contains(&word) {
            at += 1;
            Some(Spec {
                word: at,
                flag: "",
                text: words.get(at)?,
            })
        } else if flag.is_some_and(|flag| naming.contains(&flag)) {
            let (prefix, text) = word.split_at(word.find('=')? + 1);
            Some(Spec {
                word: at,
                flag: prefix,
                text,
            })
        } else if values.contains(&word) {
            at += 1;
            None
        } else if switches.contains(&word) {
            None
        } else if word.starts_with('-') && word != "--" {
            return None;
        } else {
            let plain = at + usize::from(word == "--");
            return named.or(Some(Spec {
                word: plain,
                flag: "",
                text: words.get(plain)?,
            }));
        };
        if found.is_some() {
            if named.is_some() {
                return None;
            }
            named = found;
        }
        at += 1;
    }
    None
}

/// A package's name, and the prefix and version of its pin.
pub(crate) type NamedSpec = (String, Option<(String, String)>);

fn npm_spec(spec: &str) -> Option<NamedSpec> {
    let (name, version) = match spec.rfind('@').filter(|at| *at > 0) {
        Some(at) => (&spec[..at], Some(&spec[at + 1..])),
        None => (spec, None),
    };
    if !is_npm_name(name) {
        return None;
    }
    let pin = version
        .filter(|version| is_npm_version(version))
        .map(|version| (format!("{name}@"), version.to_string()));
    Some((name.to_string(), pin))
}

pub(crate) fn uvx_spec(spec: &str) -> Option<NamedSpec> {
    let (named, separator, version) = if let Some((named, version)) = spec.split_once("==") {
        (named, "==", version)
    } else if let Some((named, version)) = spec.split_once('@') {
        (named, "@", version)
    } else {
        (spec, "", "")
    };
    let name = named.split('[').next().unwrap_or(named);
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    if name.is_empty() || !name.chars().all(plain) {
        return None;
    }
    let pin =
        is_python_version(version).then(|| (format!("{named}{separator}"), version.to_string()));
    Some((name.to_string(), pin))
}

pub(crate) fn is_npm_name(name: &str) -> bool {
    let part = |part: &str| {
        !part.is_empty()
            && !part.starts_with('.')
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~'))
    };
    match name.strip_prefix('@') {
        Some(scoped) => scoped
            .split_once('/')
            .is_some_and(|(scope, name)| part(scope) && part(name)),
        None => part(name),
    }
}

pub(crate) fn is_npm_version(version: &str) -> bool {
    semver::Version::parse(version).is_ok()
}

fn is_python_version(version: &str) -> bool {
    version.starts_with(|c: char| c.is_ascii_digit())
        && version
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '+'))
}

fn downloaded(program: &str, adapters_dir: &Path) -> Option<(String, String)> {
    let inside = Path::new(program).strip_prefix(adapters_dir).ok()?;
    let mut parts = inside.components().map(|part| match part {
        Component::Normal(name) => name.to_str().map(String::from),
        _ => None,
    });
    let id = parts.next()??;
    let version = parts.next()??;
    parts.next()??;
    Some((id, version))
}

/// A program that runs another: its own path says nothing of who installed the adapter.
const RUNNERS: &[&str] = &[
    "env", "node", "bun", "bunx", "deno", "python", "python3", "uv", "npm", "pnpm", "yarn", "sh",
    "bash", "zsh", "ssh", "docker", "mise",
];

fn own(program: &str, found: Option<&Path>) -> Own {
    let mut own = Own {
        program: program.to_string(),
        ..Own::default()
    };
    if RUNNERS.contains(&file_name(program)) {
        return own;
    }
    let Some(real) = found.and_then(|path| path.canonicalize().ok()) else {
        return own;
    };
    let parts: Vec<&str> = real.iter().filter_map(OsStr::to_str).collect();
    own.npm = npm_package(&parts);
    own.upgrade = upgrade_command(&parts, file_name(program), own.npm.as_deref());
    own
}

fn npm_package(parts: &[&str]) -> Option<String> {
    let at = parts.iter().rposition(|part| *part == "node_modules")?;
    let first = parts.get(at + 1)?;
    let name = if first.starts_with('@') {
        format!("{first}/{}", parts.get(at + 2)?)
    } else {
        (*first).to_string()
    };
    is_npm_name(&name).then_some(name)
}

fn upgrade_command(parts: &[&str], program: &str, npm: Option<&str>) -> Option<String> {
    let under = |dirs: &[&str]| {
        parts
            .windows(dirs.len() + 1)
            .find(|window| window.starts_with(dirs))
            .and_then(|window| window.last().copied())
    };
    // A version manager's shim resolves to the manager, under another name.
    let itself = parts.last() == Some(&program);
    if let Some(formula) = under(&["Cellar"]).filter(|_| itself || npm.is_some()) {
        return Some(format!("brew upgrade {formula}"));
    }
    if let Some(tool) = under(&["uv", "tools"]).filter(|_| itself) {
        return Some(format!("uv tool upgrade {tool}"));
    }
    let npm = npm?;
    if under(&["install", "global", "node_modules"]).is_some() {
        return Some(format!("bun add -g {npm}@latest"));
    }
    if under(&["mise", "installs"]).is_some_and(|tool| tool.starts_with("npm-")) {
        return Some(format!("mise upgrade npm:{npm}"));
    }
    under(&["lib", "node_modules"]).map(|_| format!("npm install -g {npm}@latest"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ADAPTERS: &str = "/home/p/.uniji/adapters";

    fn install(command: &str) -> Install {
        read(command, Path::new(ADAPTERS), &|_| None).expect("a program")
    }

    fn pinned(install: Install) -> (Option<String>, Option<String>) {
        let (Install::Npx(package) | Install::Uvx(package)) = install else {
            panic!("not a package: {install:?}");
        };
        (package.name, package.pin.map(|pin| pin.version))
    }

    #[test]
    fn a_pinned_npx_command_names_its_package_and_version() {
        for command in [
            "npx -y @a/b@1.0.0",
            "/opt/homebrew/bin/npx @a/b@1.0.0 acp",
            "/usr/bin/env X=1 Y=2 npx -y @a/b@1.0.0 --flag",
            "npx -y --package @a/b@1.0.0 b-acp",
            "npx -y --package=@a/b@1.0.0 b-acp",
            "npx -y -- @a/b@1.0.0",
        ] {
            assert_eq!(
                pinned(install(command)),
                (Some("@a/b".to_string()), Some("1.0.0".to_string())),
                "{command}"
            );
        }
    }

    #[test]
    fn a_tag_a_range_or_no_version_is_no_pin() {
        for command in ["npx -y @a/b", "npx -y @a/b@latest", "npx -y @a/b@^1"] {
            assert_eq!(
                pinned(install(command)),
                (Some("@a/b".to_string()), None),
                "{command}"
            );
        }
        for command in ["uvx fast", "uvx fast@latest", "uvx fast==1.*"] {
            assert_eq!(
                pinned(install(command)),
                (Some("fast".to_string()), None),
                "{command}"
            );
        }
    }

    #[test]
    fn a_pinned_uvx_command_names_its_package_and_version() {
        for command in [
            "uvx fast==1.0.0 acp",
            "uvx fast@1.0.0",
            "uvx --python 3.13 --from fast[x]==1.0.0 fast-acp",
            "uvx --from=fast==1.0.0 fast-acp",
        ] {
            assert_eq!(
                pinned(install(command)),
                (Some("fast".to_string()), Some("1.0.0".to_string())),
                "{command}"
            );
        }
    }

    #[test]
    fn a_flag_that_may_change_what_runs_names_no_package() {
        for command in [
            "npx --registry https://npm.example.com @a/b@1.0.0",
            "npx -p a@1.0.0 -p b@1.0.0 a",
            "npx ../local",
            "uvx --index-url https://pypi.example.com fast==1.0.0",
        ] {
            assert_eq!(pinned(install(command)), (None, None), "{command}");
        }
    }

    #[test]
    fn a_program_under_the_adapters_directory_is_a_downloaded_binary() {
        assert_eq!(
            install("/usr/bin/env X=1 /home/p/.uniji/adapters/kimi/1.2.0/bin/kimi acp"),
            Install::Binary(Binary {
                word: 2,
                id: "kimi".to_string(),
                version: "1.2.0".to_string(),
            })
        );
    }

    #[test]
    fn any_other_program_is_the_persons_own() {
        for (command, program) in [
            ("/opt/kimi acp", "/opt/kimi"),
            ("/usr/bin/env -u X npx -y a@1.0.0", "/usr/bin/env"),
            ("bunx a@1.0.0", "bunx"),
        ] {
            let Install::Own(own) = install(command) else {
                panic!("{command}");
            };
            assert_eq!(own.program, program);
            assert_eq!(own.upgrade, None);
        }
    }

    /// The program a link at `bin/<name>` leads to, under a temporary directory.
    fn linked(real: &str, name: &str) -> Own {
        let dir = tempfile::tempdir().expect("dir");
        let target = dir.path().join(real);
        std::fs::create_dir_all(target.parent().expect("parent")).expect("dir");
        std::fs::write(&target, "").expect("writes");
        let link = dir.path().join(name);
        std::os::unix::fs::symlink(&target, &link).expect("links");
        own(&link.display().to_string(), Some(&link))
    }

    #[test]
    fn an_own_programs_path_names_its_package_and_its_upgrade() {
        for (real, name, npm, upgrade) in [
            (
                ".bun/install/global/node_modules/@a/b/dist/index.js",
                "b",
                Some("@a/b"),
                Some("bun add -g @a/b@latest"),
            ),
            (
                "usr/lib/node_modules/b/cli.js",
                "b",
                Some("b"),
                Some("npm install -g b@latest"),
            ),
            (
                "mise/installs/npm-a-b/1.0.0/lib/node_modules/@a/b/cli.js",
                "b",
                Some("@a/b"),
                Some("mise upgrade npm:@a/b"),
            ),
            (
                "Cellar/kimi-code/1.0/bin/kimi",
                "kimi",
                None,
                Some("brew upgrade kimi-code"),
            ),
            (
                "uv/tools/fast/bin/fast-acp",
                "fast-acp",
                None,
                Some("uv tool upgrade fast"),
            ),
            ("project/node_modules/b/cli.js", "b", Some("b"), None),
            ("Cellar/mise/1.0/bin/mise", "kimi", None, None),
            ("opt/kimi", "kimi", None, None),
        ] {
            let own = linked(real, name);
            assert_eq!(own.npm.as_deref(), npm, "{real}");
            assert_eq!(own.upgrade.as_deref(), upgrade, "{real}");
        }
    }

    #[test]
    fn an_interpreter_is_not_what_to_upgrade() {
        assert_eq!(linked("Cellar/node/24/bin/node", "node").upgrade, None);
    }

    #[test]
    fn an_edit_changes_the_pinned_word_and_no_other() {
        let edit = CommandEdit::new(
            "/usr/bin/env  X=p@1.0.0 npx -y 'p@1.0.0'  --was p@1.0.0",
            4,
            "p@2.0.0",
        )
        .expect("edits");
        assert_eq!(
            edit.after,
            "/usr/bin/env  X=p@1.0.0 npx -y 'p@2.0.0'  --was p@1.0.0"
        );
    }

    #[test]
    fn a_word_written_in_pieces_is_edited_where_it_changes() {
        let edit = CommandEdit::new("npx p'@'1.0.0", 1, "p@2.0.0").expect("edits");
        assert_eq!(edit.after, "npx p'@'2.0.0");
        assert_eq!((edit.from.as_str(), edit.to.as_str()), ("1", "2"));
    }

    #[test]
    fn a_downloaded_path_with_an_apostrophe_is_edited_at_its_version() {
        let old = "/Users/O'Brien/adapters/claude-acp/0.107.0/claude-agent-acp";
        let new = "/Users/O'Brien/adapters/claude-acp/0.108.0/claude-agent-acp";
        let command = shell_words::join([old, "", "a b"]);
        let edit = CommandEdit::new(&command, 0, new).expect("edits");
        assert_eq!(
            shell_words::split(&edit.after).expect("splits"),
            [new, "", "a b"]
        );
        assert_eq!((edit.from.as_str(), edit.to.as_str()), ("7", "8"));
    }

    #[test]
    fn a_word_that_does_not_change_reads_back_unedited() {
        assert_eq!(
            CommandEdit::new("npx p@1.0.0", 1, "p@1.0.0").map(|e| e.after),
            Some("npx p@1.0.0".into())
        );
    }
}
