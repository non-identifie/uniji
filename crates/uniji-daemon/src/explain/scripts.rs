//! The scripts a shell command itself runs, and what of them a model is given.

use std::collections::HashMap;
use std::fs::File;
use std::io::Read as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use rustix::fs::OFlags;
use uniji_server::shell::{SHELLS, SimpleCommand, Word, commands, past_options};

/// The scripts whose text is sent.
const MOST: usize = 3;
/// The most text sent for them all, in characters.
const LIMIT: usize = 24_000;
/// How far `sh -c` is followed into the command lines it holds.
const DEEPEST: usize = 4;

/// Where a machine keeps its programs, none of which is a script of the session's.
const PROGRAMS: [&str; 7] = [
    "/bin/",
    "/sbin/",
    "/usr/",
    "/opt/",
    "/nix/",
    "/System/",
    "/Library/",
];

/// A program that runs the file its first argument names.
struct Interpreter {
    names: &'static [&'static str],
    /// The options that take the next word.
    valued: &'static [&'static str],
    /// The options after which the program is no file: its text, or a module.
    inline: &'static [&'static str],
    /// The letters a cluster of short options ends with to the same effect.
    clusters: &'static [char],
}

const INTERPRETERS: [Interpreter; 6] = [
    Interpreter {
        names: &SHELLS,
        valued: &["-o", "+o", "-O", "+O", "--rcfile", "--init-file"],
        inline: &["-s"],
        clusters: &['c'],
    },
    Interpreter {
        names: &["python", "python3", "pypy", "pypy3"],
        valued: &["-W", "-X"],
        inline: &["-c", "-m", "-"],
        clusters: &['c', 'm'],
    },
    Interpreter {
        names: &["node", "nodejs", "tsx", "ts-node"],
        valued: &["-r", "--require", "--import", "--loader", "-C"],
        inline: &["-e", "-p", "-pe", "--eval", "--print", "-"],
        clusters: &[],
    },
    Interpreter {
        names: &["ruby"],
        valued: &["-I", "-r", "-C"],
        inline: &["-"],
        clusters: &['e'],
    },
    Interpreter {
        names: &["perl"],
        valued: &["-I"],
        inline: &["-"],
        clusters: &['e', 'E'],
    },
    Interpreter {
        names: &["php", "lua", "osascript", "Rscript"],
        valued: &["-l", "-d", "-c"],
        inline: &["-e", "-r", "-"],
        clusters: &[],
    },
];

/// Programs that run a file after an optional `run`, and else a task or a tool by its name.
const RUNNERS: [&str; 3] = ["bun", "deno", "uv"];

/// What a model is given of a command's scripts.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Scripts {
    pub(super) sent: Vec<Script>,
    /// Each script left out or cut, as a person reads it.
    pub(super) left_out: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Script {
    /// As the command names it.
    pub(super) name: String,
    pub(super) text: String,
}

impl Scripts {
    pub(super) fn names(&self) -> Vec<String> {
        self.sent.iter().map(|script| script.name.clone()).collect()
    }
}

/// Reads the scripts `command` runs from `directory`, the session's own.
pub(super) fn read(command: &str, directory: &Path) -> Scripts {
    let mut scripts = Scripts::default();
    let mut left = LIMIT;
    let root = std::fs::canonicalize(directory);
    for (place, named) in named(command, directory).into_iter().enumerate() {
        let name = named.name;
        let text = match (&named.path, &root) {
            _ if place >= MOST => Err(format!("only the first {MOST} scripts are sent")),
            (Some(path), Ok(root)) => text_of(path, root),
            (None, _) => Err("the command does not say where it is".to_string()),
            (_, Err(_)) => Err("the session's directory cannot be read".to_string()),
        };
        match text {
            Err(why) => scripts
                .left_out
                .push(format!("`{name}` was not sent: {why}")),
            Ok(_) if left == 0 => scripts.left_out.push(format!(
                "`{name}` was not sent: the scripts before it are too long"
            )),
            Ok(whole) => {
                let text: String = whole.chars().take(left).collect();
                left -= text.chars().count();
                if text.len() < whole.len() {
                    scripts.left_out.push(format!(
                        "`{name}` was cut: only its first {} characters were sent",
                        text.chars().count()
                    ));
                }
                scripts.sent.push(Script { name, text });
            }
        }
    }
    scripts
}

fn text_of(path: &Path, root: &Path) -> Result<String, String> {
    let unread = |error: std::io::Error| match error.kind() {
        std::io::ErrorKind::NotFound => "there is no such file".to_string(),
        _ => "it cannot be read".to_string(),
    };
    let resolved = std::fs::canonicalize(path).map_err(unread)?;
    if !resolved.starts_with(root) {
        return Err("it is outside the session's directory".to_string());
    }
    if [path, &resolved].into_iter().any(is_environment) {
        return Err("it may hold secrets".to_string());
    }
    // Without `NONBLOCK`, opening a named pipe waits for a writer.
    let flags = OFlags::NONBLOCK | OFlags::NOFOLLOW;
    let file = File::options()
        .read(true)
        .custom_flags(flags.bits().cast_signed())
        .open(&resolved)
        .map_err(unread)?;
    if !file.metadata().map_err(unread)?.is_file() {
        return Err("it is not a regular file".to_string());
    }
    // One character past the limit, at UTF-8's longest, is enough to say that a file was cut.
    let most = (LIMIT + 1) * 4;
    let mut bytes = Vec::new();
    file.take(most as u64)
        .read_to_end(&mut bytes)
        .map_err(unread)?;
    text(bytes, most).ok_or_else(|| "it is not a text file".to_string())
}

/// `None` for what is no text. A character the read stopped inside of is dropped.
fn text(mut bytes: Vec<u8>, most: usize) -> Option<String> {
    if bytes.len() == most
        && let Err(error) = std::str::from_utf8(&bytes)
        && error.error_len().is_none()
    {
        bytes.truncate(error.valid_up_to());
    }
    String::from_utf8(bytes)
        .ok()
        .filter(|text| !text.contains('\0'))
}

fn is_environment(path: &Path) -> bool {
    path.file_name().is_some_and(|name| {
        let name = name.to_string_lossy();
        name.starts_with(".env") || name.ends_with(".env")
    })
}

#[derive(Debug, PartialEq, Eq)]
struct Named {
    name: String,
    /// `None` when the command leaves it to an expansion.
    path: Option<PathBuf>,
}

/// The scripts `command` names, in the order it runs them, each once.
fn named(command: &str, directory: &Path) -> Vec<Named> {
    let mut found = Vec::new();
    collect(command, Some(directory.to_path_buf()), 0, &mut found);
    found
}

fn collect(line: &str, start: Option<PathBuf>, depth: usize, found: &mut Vec<Named>) {
    let mut directories: HashMap<Vec<usize>, Option<PathBuf>> = HashMap::new();
    directories.insert(Vec::new(), start);
    for command in commands(line) {
        let directory = (0..=command.scope.len())
            .rev()
            .find_map(|outer| directories.get(&command.scope[..outer]))
            .cloned()
            .flatten();
        let words = command.program();
        if let [program, arguments @ ..] = words
            && ["cd", "pushd", "popd"].contains(&program.text.as_str())
        {
            let to = past_options(arguments, &[])
                .first()
                .filter(|_| program.text != "popd")
                .and_then(|to| located(to, directory.as_deref()));
            directories.insert(command.scope.clone(), to);
            continue;
        }
        directories.insert(command.scope.clone(), directory.clone());
        if let Some(inner) = command.script() {
            if !inner.expanded && depth < DEEPEST {
                collect(&inner.text, directory, depth + 1, found);
            }
            continue;
        }
        let Some(word) = script(&command, words) else {
            continue;
        };
        let named = Named {
            name: word.text.clone(),
            path: located(word, directory.as_deref()),
        };
        if !named.name.is_empty() && !found.contains(&named) {
            found.push(named);
        }
    }
}

/// Where the file `word` names is, `None` when only the shell knows.
fn located(word: &Word, directory: Option<&Path>) -> Option<PathBuf> {
    if word.expanded {
        return None;
    }
    if let Some(at_home) = word.text.strip_prefix("~/") {
        return std::env::home_dir().map(|home| home.join(at_home));
    }
    let path = Path::new(&word.text);
    if path.is_absolute() {
        return Some(path.to_path_buf());
    }
    directory.map(|directory| directory.join(path))
}

fn script<'a>(command: &'a SimpleCommand, words: &'a [Word]) -> Option<&'a Word> {
    let (program, arguments) = words.split_first()?;
    if ["source", "."].contains(&program.text.as_str()) {
        return arguments.first();
    }
    let name = program.name();
    if RUNNERS.contains(&name) {
        let arguments = past_options(arguments, &[]);
        let arguments = match arguments.split_first() {
            Some((first, rest)) if first.text == "run" => past_options(rest, &[]),
            _ => arguments,
        };
        let is_a_file = |word: &&Word| word.text.contains('/') || word.text.contains('.');
        return arguments.first().filter(is_a_file);
    }
    let interpreter = INTERPRETERS
        .iter()
        .find(|interpreter| interpreter.names.contains(&name));
    if let Some(interpreter) = interpreter {
        return match interpreter.runs(arguments) {
            Runs::File(word) => Some(word),
            Runs::Input => command.input.as_ref(),
            Runs::Inline => None,
        };
    }
    let is_a_path = program.text.contains('/') || program.expanded;
    let is_a_program = PROGRAMS
        .iter()
        .any(|folder| program.text.starts_with(folder));
    (is_a_path && !is_a_program).then_some(program)
}

enum Runs<'a> {
    File(&'a Word),
    Input,
    Inline,
}

impl Interpreter {
    fn runs<'a>(&self, arguments: &'a [Word]) -> Runs<'a> {
        let mut arguments = arguments.iter();
        while let Some(word) = arguments.next() {
            let text = word.text.as_str();
            if self.valued.contains(&text) {
                arguments.next();
            } else if self.is_inline(text) {
                return Runs::Inline;
            } else if !text.starts_with('-') {
                return Runs::File(word);
            }
        }
        Runs::Input
    }

    fn is_inline(&self, option: &str) -> bool {
        let is_a_cluster = |letters: &str| {
            !letters.is_empty()
                && letters.chars().all(|c| c.is_ascii_alphabetic())
                && !letters.starts_with(['I', 'M', 'r'])
                && letters.ends_with(self.clusters)
        };
        self.inline.contains(&option) || option.strip_prefix('-').is_some_and(is_a_cluster)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use tempfile::TempDir;

    use super::*;

    fn names(command: &str) -> Vec<String> {
        named(command, Path::new("/work"))
            .into_iter()
            .map(|named| match named.path {
                Some(path) => path.display().to_string(),
                None => format!("?{}", named.name),
            })
            .collect()
    }

    #[track_caller]
    fn assert_names(command: &str, expected: &[&str]) {
        assert_eq!(names(command), expected, "{command}");
    }

    #[test]
    fn a_script_is_read_however_the_command_runs_it() {
        for command in [
            "./a.sh",
            "bash a.sh --now",
            "bash -eux -o pipefail ./a.sh",
            "/bin/bash a.sh",
            "source a.sh",
            ". ./a.sh",
            "sh < a.sh",
            "bash -c './a.sh; ls'",
            "set -e; ENV=1 sudo -u me nohup ./a.sh > out 2>&1 &",
            "if ./a.sh; then echo ok; fi",
            "echo \"$(./a.sh)\"",
            "/work/a.sh",
        ] {
            let read = names(command);
            assert!(
                read == ["/work/./a.sh"] || read == ["/work/a.sh"],
                "{command}: {read:?}"
            );
        }
        assert_names("python3 -W error tools/b.py x.txt", &["/work/tools/b.py"]);
        assert_names("node --require ./hook.js b.js", &["/work/b.js"]);
        assert_names("bun run scripts/b.ts", &["/work/scripts/b.ts"]);
        assert_names("uv run b.py", &["/work/b.py"]);
        assert_names("ruby -w b.rb", &["/work/b.rb"]);
    }

    #[test]
    fn what_is_no_script_is_not_taken_for_one() {
        for command in [
            "ls -la a.sh",
            "cat ./a.sh",
            "/usr/bin/git status",
            "/opt/homebrew/bin/rg x",
            "python3 -m http.server",
            "python3 -c 'print(1)'",
            "python3 - <<'EOF'\nimport os\nEOF",
            "perl -pi -e 's/a/b/' x.txt",
            "ruby -ne 'puts $_' x.txt",
            "node -e 'x' y.js",
            "bun run build",
            "bun install",
            "bash -c 'echo hi' ./a.sh",
            "echo './a.sh' # ./b.sh",
            "cat <<EOF\n./a.sh\nEOF",
        ] {
            assert_names(command, &[]);
        }
    }

    #[test]
    fn a_script_is_looked_for_where_cd_left_its_shell() {
        assert_names("cd deploy && ./a.sh", &["/work/deploy/./a.sh"]);
        assert_names(
            "(cd deploy; ./a.sh); ./b.sh",
            &["/work/deploy/./a.sh", "/work/./b.sh"],
        );
        assert_names("cd /srv && sh -c 'cd app; ./a.sh'", &["/srv/app/./a.sh"]);
        assert_names(
            "cd \"$DIR\" && ./a.sh && /work/b.sh",
            &["?./a.sh", "/work/b.sh"],
        );
        assert_names("cd - && ./a.sh", &["?./a.sh"]);
    }

    #[test]
    fn a_cd_in_a_pipeline_or_left_running_moves_nothing_after_it() {
        assert_names(
            "cd deploy | ./a.sh; ./b.sh",
            &["/work/./a.sh", "/work/./b.sh"],
        );
        assert_names(
            "cd deploy && ./a.sh & ./b.sh",
            &["/work/deploy/./a.sh", "/work/./b.sh"],
        );
        assert_names("cd deploy && ./a.sh | tee log", &["/work/deploy/./a.sh"]);
        assert_names(
            "cd deploy || exit\n./a.sh |&\ncat",
            &["/work/deploy/./a.sh"],
        );
    }

    #[test]
    fn a_script_only_the_shell_can_name_is_kept_as_it_is_written() {
        assert_names("bash \"$SCRIPT\"", &["?$SCRIPT"]);
        assert_names("for f in *.sh; do bash $f; done", &["?$f"]);
        assert_names("$HOME/run.sh", &["?$HOME/run.sh"]);
    }

    #[test]
    fn a_script_named_twice_is_read_once() {
        assert_names("./a.sh; ./b.sh; ./a.sh", &["/work/./a.sh", "/work/./b.sh"]);
    }

    fn holding(files: &[(&str, &str)]) -> TempDir {
        let folder = tempfile::tempdir().expect("temp dir");
        for (name, text) in files {
            let path = folder.path().join(name);
            fs::create_dir_all(path.parent().expect("a parent")).expect("makes");
            fs::write(path, text).expect("writes");
        }
        folder
    }

    fn sent(scripts: &Scripts) -> Vec<(&str, &str)> {
        let pairs = scripts.sent.iter();
        pairs
            .map(|script| (script.name.as_str(), script.text.as_str()))
            .collect()
    }

    #[test]
    fn the_first_three_scripts_are_sent_and_a_fourth_is_named() {
        let folder = holding(&[("a.sh", "A"), ("b.sh", "B"), ("c.sh", "C"), ("d.sh", "D")]);
        let read = read("./a.sh; bash b.sh; ./c.sh; ./d.sh", folder.path());
        assert_eq!(
            sent(&read),
            [("./a.sh", "A"), ("b.sh", "B"), ("./c.sh", "C")]
        );
        assert_eq!(
            read.left_out,
            ["`./d.sh` was not sent: only the first 3 scripts are sent"]
        );
    }

    #[test]
    fn a_script_outside_the_sessions_directory_is_not_sent_even_through_a_link() {
        let outside = holding(&[("key.sh", "SECRET")]);
        let folder = holding(&[("inside.sh", "ok")]);
        let key = outside.path().join("key.sh");
        symlink(&key, folder.path().join("link.sh")).expect("links");
        symlink(outside.path(), folder.path().join("linked")).expect("links");
        symlink("inside.sh", folder.path().join("alias.sh")).expect("links");

        let line = format!("{}; ./link.sh; linked/key.sh", key.display());
        let refused = read(&line, folder.path());
        assert_eq!(refused.sent, []);
        assert_eq!(refused.left_out.len(), 3);
        for left_out in &refused.left_out {
            let why = "was not sent: it is outside the session's directory";
            assert!(left_out.ends_with(why), "{left_out}");
        }
        assert_eq!(
            sent(&read("./alias.sh", folder.path())),
            [("./alias.sh", "ok")]
        );
        let up = format!(
            "../{}/key.sh",
            outside.path().file_name().expect("a name").display()
        );
        assert_eq!(read(&up, folder.path()).sent, []);
    }

    #[test]
    fn what_is_not_a_regular_text_file_is_not_sent() {
        let folder = holding(&[("zero", "a\0b"), (".env", "TOKEN=1"), ("dir/x", "")]);
        fs::write(folder.path().join("binary"), [0x7f, 0xff, 0xfe]).expect("writes");
        let pipe = folder.path().join("pipe");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.expect("runs").success());

        for (command, why) in [
            ("./zero", "it is not a text file"),
            ("./binary", "it is not a text file"),
            ("bash dir", "it is not a regular file"),
            ("./pipe", "it is not a regular file"),
            ("./gone.sh", "there is no such file"),
            ("source .env", "it may hold secrets"),
            ("bash $X", "the command does not say where it is"),
        ] {
            let read = read(command, folder.path());
            assert_eq!(read.sent, [], "{command}");
            assert_eq!(read.left_out.len(), 1, "{command}");
            assert!(read.left_out[0].ends_with(why), "{:?}", read.left_out);
        }
    }

    #[test]
    fn the_scripts_are_cut_together_at_the_limit() {
        let long = "é".repeat(LIMIT - 10);
        let folder = holding(&[("a.sh", &long), ("b.sh", "0123456789abc"), ("c.sh", "c")]);
        let read = read("./a.sh; ./b.sh; ./c.sh", folder.path());
        assert_eq!(
            sent(&read),
            [("./a.sh", long.as_str()), ("./b.sh", "0123456789")]
        );
        assert_eq!(
            read.left_out,
            [
                "`./b.sh` was cut: only its first 10 characters were sent",
                "`./c.sh` was not sent: the scripts before it are too long",
            ]
        );

        let folder = holding(&[("a.sh", &"é".repeat(LIMIT * 5))]);
        let read = super::read("./a.sh", folder.path());
        assert_eq!(read.sent[0].text.chars().count(), LIMIT);
        assert_eq!(read.left_out.len(), 1);
    }
}
