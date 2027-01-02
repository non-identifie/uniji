//! The simple commands of a shell command line, so far as naming what it runs takes.

use std::iter::Peekable;
use std::vec::IntoIter;

/// A nesting no real command line reaches, past which nothing more is read.
const DEEPEST: usize = 64;

/// Words a command can follow.
const KEYWORDS: [&str; 9] = [
    "!", "{", "do", "elif", "else", "if", "then", "until", "while",
];
/// Programs that run the command after their own words: how many come ahead of it, and the options
/// that take the next word.
const WRAPPERS: [(&str, usize, &[&str]); 11] = [
    ("caffeinate", 0, &["-t", "-w"]),
    ("command", 0, &[]),
    ("env", 0, &["-u", "--unset", "-C", "--chdir"]),
    ("exec", 0, &["-a"]),
    ("gtimeout", 1, &["-k", "--kill-after", "-s", "--signal"]),
    ("nice", 0, &["-n"]),
    ("nohup", 0, &[]),
    ("rtk", 0, &[]),
    ("sudo", 0, &["-u", "-g", "-h", "-p", "-C", "-D", "-R", "-T"]),
    ("time", 0, &[]),
    ("timeout", 1, &["-k", "--kill-after", "-s", "--signal"]),
];

/// The shells whose `-c` runs a command line.
pub const SHELLS: [&str; 6] = ["bash", "sh", "zsh", "dash", "ksh", "fish"];

/// One word of a command, its quotes removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Word {
    /// The text, without what a command substitution in it would give.
    pub text: String,
    /// Whether the shell would expand something in it, so `text` is not what the command gets.
    pub expanded: bool,
}

impl Word {
    /// The last component of the word read as a path.
    #[must_use]
    pub fn name(&self) -> &str {
        self.text.rsplit('/').next().unwrap_or(&self.text)
    }
}

/// One command a line runs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SimpleCommand {
    /// The command's words, in order.
    pub words: Vec<Word>,
    /// The file its input is read from.
    pub input: Option<Word>,
    /// The subshells it runs in, outermost first; empty in the line's own shell. Each part of a
    /// pipeline has one, and so has what `&` leaves running.
    pub scope: Vec<usize>,
}

impl SimpleCommand {
    /// The words from the program on, past the keywords, the assignments and the wrappers that
    /// come before it.
    #[must_use]
    pub fn program(&self) -> &[Word] {
        program(&self.words)
    }

    /// What a shell's `-c` runs.
    #[must_use]
    pub fn script(&self) -> Option<&Word> {
        let words = self.program();
        if !SHELLS.contains(&words.first()?.name()) {
            return None;
        }
        let takes_script = |word: &Word| {
            word.text.starts_with('-') && !word.text.starts_with("--") && word.text.ends_with('c')
        };
        let at = words.iter().position(takes_script)?;
        words.get(at + 1)
    }
}

fn program(words: &[Word]) -> &[Word] {
    let is_ahead = |word: &Word| {
        KEYWORDS.contains(&word.text.as_str())
            || word.text.split_once('=').is_some_and(|(name, _)| {
                !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            })
    };
    let start = words.iter().position(|word| !is_ahead(word));
    let words = &words[start.unwrap_or(words.len())..];
    let wrapper = words.first().and_then(|word| {
        WRAPPERS
            .iter()
            .find(|(wrapper, ..)| *wrapper == word.name())
    });
    match wrapper {
        Some((_, ahead, valued)) => {
            let rest = past_options(&words[1..], valued);
            program(rest.get(*ahead..).unwrap_or_default())
        }
        None => words,
    }
}

/// `words` from the first that is no option, nor the value of one of `valued`.
#[must_use]
pub fn past_options<'a>(mut words: &'a [Word], valued: &[&str]) -> &'a [Word] {
    while let Some(option) = words.first().filter(|word| word.text.starts_with('-')) {
        let taken = if valued.contains(&option.text.as_str()) {
            2
        } else {
            1
        };
        words = words.get(taken..).unwrap_or_default();
    }
    words
}

/// Each simple command `line` runs: those of a list, a pipeline, a subshell and a command
/// substitution, but not the text of a string, a comment or a here-document.
#[must_use]
pub fn commands(line: &str) -> Vec<SimpleCommand> {
    let mut scan = Scan {
        rest: line.chars().collect::<Vec<_>>().into_iter().peekable(),
        found: Vec::new(),
        scope: Vec::new(),
        subshells: 0,
        depth: 0,
    };
    scan.list(None);
    scan.found
}

struct Scan {
    rest: Peekable<IntoIter<char>>,
    found: Vec<SimpleCommand>,
    scope: Vec<usize>,
    subshells: usize,
    depth: usize,
}

struct HereDocument {
    delimiter: String,
    tabs_stripped: bool,
}

/// The command being read.
#[derive(Default)]
struct Command {
    words: Vec<Word>,
    word: Option<Word>,
    input: Option<Word>,
}

impl Command {
    fn push(&mut self, c: char) {
        self.word.get_or_insert_default().text.push(c);
    }

    fn expand(&mut self) {
        self.word.get_or_insert_default().expanded = true;
    }

    fn is_begun(&self) -> bool {
        self.word.is_some() || !self.words.is_empty()
    }

    fn end_word(&mut self) {
        self.words.extend(self.word.take());
    }
}

impl Scan {
    fn end(&mut self, command: &mut Command, piped: bool) {
        command.end_word();
        let words = std::mem::take(&mut command.words);
        let input = command.input.take();
        if !words.is_empty() {
            let mut scope = self.scope.clone();
            if piped {
                self.subshells += 1;
                scope.push(self.subshells);
            }
            self.found.push(SimpleCommand {
                words,
                input,
                scope,
            });
        }
    }

    /// Puts what was found from `since` on in one subshell of the list being read.
    fn background(&mut self, since: usize) {
        self.subshells += 1;
        for command in &mut self.found[since..] {
            command.scope.insert(self.scope.len(), self.subshells);
        }
    }

    fn take(&mut self, c: char) -> bool {
        self.rest.next_if_eq(&c).is_some()
    }

    fn subshell(&mut self, until: char) {
        self.subshells += 1;
        self.scope.push(self.subshells);
        self.list(Some(until));
        self.scope.pop();
    }

    /// Reads commands up to `until`, or to the end.
    fn list(&mut self, until: Option<char>) {
        self.depth += 1;
        if self.depth > DEEPEST {
            self.rest = Vec::new().into_iter().peekable();
        }
        let mut command = Command::default();
        let mut awaited: Vec<HereDocument> = Vec::new();
        let mut piped = false;
        let mut since = self.found.len();
        while let Some(c) = self.rest.next() {
            if Some(c) == until {
                break;
            }
            match c {
                ' ' | '\t' | '\r' => command.end_word(),
                '\n' => {
                    // After an operator, the list goes on past the line's end.
                    if command.is_begun() {
                        self.end(&mut command, piped);
                        (piped, since) = (false, self.found.len());
                    }
                    for document in awaited.drain(..) {
                        self.skip(&document);
                    }
                }
                '&' if self.rest.peek() == Some(&'>') => command.end_word(),
                '|' if !self.take('|') => {
                    self.take('&');
                    self.end(&mut command, true);
                    piped = true;
                }
                '&' if !self.take('&') => {
                    self.end(&mut command, piped);
                    self.background(since);
                    (piped, since) = (false, self.found.len());
                }
                '|' | '&' => {
                    self.end(&mut command, piped);
                    piped = false;
                }
                ';' | ')' => {
                    self.end(&mut command, piped);
                    (piped, since) = (false, self.found.len());
                }
                '(' => {
                    self.end(&mut command, piped);
                    self.subshell(')');
                }
                '<' | '>' => awaited.extend(self.redirection(c, &mut command)),
                '#' if command.word.is_none() => {
                    while self.rest.next_if(|c| *c != '\n').is_some() {}
                }
                _ => self.in_word(c, &mut command),
            }
        }
        self.end(&mut command, piped);
        self.depth -= 1;
    }

    fn in_word(&mut self, c: char, command: &mut Command) {
        match c {
            '\\' => match self.rest.next() {
                Some('\n') | None => {}
                Some(escaped) => command.push(escaped),
            },
            '\'' => {
                command.word.get_or_insert_default();
                while let Some(c) = self.rest.next().filter(|c| *c != '\'') {
                    command.push(c);
                }
            }
            '"' => self.double_quoted(command),
            '`' => self.substitution('`', command),
            '$' if self.take('(') => self.substitution(')', command),
            '$' if self.take('\'') => {
                command.word.get_or_insert_default();
                while let Some(c) = self.rest.next().filter(|c| *c != '\'') {
                    let escaped = if c == '\\' { self.rest.next() } else { None };
                    command.push(escaped.unwrap_or(c));
                }
            }
            c => {
                if "$*?[".contains(c) {
                    command.expand();
                }
                command.push(c);
            }
        }
    }

    fn double_quoted(&mut self, command: &mut Command) {
        command.word.get_or_insert_default();
        while let Some(c) = self.rest.next() {
            match c {
                '"' => return,
                '\\' => match self.rest.next() {
                    Some('\n') | None => {}
                    Some(escaped) => command.push(escaped),
                },
                '`' => self.substitution('`', command),
                '$' if self.take('(') => self.substitution(')', command),
                c => {
                    if c == '$' {
                        command.expand();
                    }
                    command.push(c);
                }
            }
        }
    }

    fn substitution(&mut self, until: char, command: &mut Command) {
        command.expand();
        self.subshell(until);
    }

    /// Reads past a redirection and its target, which are no words of the command.
    fn redirection(&mut self, first: char, command: &mut Command) -> Option<HereDocument> {
        if command
            .word
            .as_ref()
            .is_some_and(|word| word.text.chars().all(|c| c.is_ascii_digit()))
        {
            command.word = None;
        }
        command.end_word();
        if self.take('(') {
            self.subshell(')');
            return None;
        }
        let here = first == '<' && self.take('<');
        let here_string = here && self.take('<');
        let tabs_stripped = here && !here_string && self.take('-');
        if !here {
            while self.rest.next_if(|c| "<>&|".contains(*c)).is_some() {}
        }
        while self.rest.next_if(|c| " \t".contains(*c)).is_some() {}
        let mut target = Command::default();
        while let Some(c) = self.rest.next_if(|c| !" \t\r\n;&|()<>`".contains(*c)) {
            self.in_word(c, &mut target);
        }
        if first == '<' && !here {
            command.input = target.word;
            return None;
        }
        (here && !here_string).then(|| HereDocument {
            delimiter: target.word.unwrap_or_default().text,
            tabs_stripped,
        })
    }

    fn skip(&mut self, document: &HereDocument) {
        while self.rest.peek().is_some() {
            let line: String = std::iter::from_fn(|| self.rest.next_if(|c| *c != '\n')).collect();
            self.rest.next();
            let line = if document.tabs_stripped {
                line.trim_start_matches('\t')
            } else {
                &line
            };
            if line == document.delimiter {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[track_caller]
    fn assert_runs(line: &str, expected: &[&[&str]]) {
        let read: Vec<Vec<String>> = commands(line)
            .into_iter()
            .map(|command| command.words.into_iter().map(|word| word.text).collect())
            .collect();
        assert_eq!(read, expected, "{line}");
    }

    #[test]
    fn a_word_the_shell_would_expand_says_so() {
        for (line, expected) in [
            ("a $b", true),
            ("a \"$b/c\"", true),
            ("a x`b`", true),
            ("a *.sh", true),
            ("a '$b'", false),
            ("a \\$b", false),
            ("a \"*\"", false),
        ] {
            let read = commands(line);
            let last = read.last().and_then(|command| command.words.last());
            assert_eq!(last.map(|word| word.expanded), Some(expected), "{line}");
        }
    }

    #[test]
    fn a_pipelines_parts_and_what_is_left_running_have_scopes_of_their_own() {
        let scopes = |line: &str| -> Vec<Vec<usize>> {
            let found = commands(line).into_iter();
            found.map(|command| command.scope).collect()
        };
        assert_eq!(scopes("a | b |& c; d"), [vec![1], vec![2], vec![3], vec![]]);
        assert_eq!(scopes("a || b && c"), vec![Vec::<usize>::new(); 3]);
        assert_eq!(
            scopes("a; b &&\n c & d"),
            [vec![], vec![1], vec![1], vec![]]
        );
        assert_eq!(scopes("(a | b &) 2>&1"), [vec![1, 4, 2], vec![1, 4, 3]]);
    }

    #[test]
    fn a_subshell_has_a_scope_of_its_own() {
        let scopes: Vec<_> = commands("a; (b; $(c)); (d)")
            .into_iter()
            .map(|command| (command.words[0].text.clone(), command.scope))
            .collect();
        assert_eq!(
            scopes,
            [
                ("a".to_string(), vec![]),
                ("b".to_string(), vec![1]),
                ("c".to_string(), vec![1, 2]),
                (String::new(), vec![1]),
                ("d".to_string(), vec![3]),
            ]
        );
    }

    #[test]
    fn a_program_is_past_what_runs_it() {
        let program = |line: &str| {
            let read = commands(line);
            let words = read.first().map(|command| command.program().to_vec());
            let texts = words.unwrap_or_default().into_iter().map(|word| word.text);
            texts.collect::<Vec<_>>().join(" ")
        };
        assert_eq!(program("A=1 sudo -u me env -i B=2 ./x y"), "./x y");
        assert_eq!(program("then timeout -k 5 30 ./x"), "./x");
        assert_eq!(program("A=1"), "");
    }

    #[test]
    fn a_command_keeps_the_file_its_input_is_read_from() {
        let read = commands("bash < run.sh > out; a <<<b");
        let inputs: Vec<_> = read
            .iter()
            .map(|command| command.input.as_ref().map(|word| word.text.as_str()))
            .collect();
        assert_eq!(inputs, [Some("run.sh"), None]);
    }

    #[test]
    fn a_list_and_a_pipeline_are_several_commands() {
        assert_runs(
            "cd x && a 1; b | c || d &\ne",
            &[&["cd", "x"], &["a", "1"], &["b"], &["c"], &["d"], &["e"]],
        );
    }

    #[test]
    fn quoted_text_is_one_word_and_runs_nothing() {
        assert_runs(
            r#"echo "a; b" 'c && d' e\;f $'g\'; h' ''"#,
            &[&["echo", "a; b", "c && d", "e;f", "g'; h", ""]],
        );
    }

    #[test]
    fn a_substitution_runs_wherever_it_is_expanded() {
        assert_runs(
            r#"x=$(a 1) echo "is `b`" '$(c)' <(d)"#,
            &[&["a", "1"], &["b"], &["d"], &["x=", "echo", "is ", "$(c)"]],
        );
    }

    #[test]
    fn a_here_document_and_a_comment_are_text() {
        assert_runs(
            "a <<'EOF' # b\nc's \"d\nEOF\ne \"$(cat <<-F\n\tg `h\n\tF\n)\" i",
            &[&["a"], &["cat"], &["e", "", "i"]],
        );
    }

    #[test]
    fn a_redirection_is_no_word() {
        assert_runs(
            "a 2>&1 >out 2>/dev/null b &>log <<<c d",
            &[&["a", "b", "d"]],
        );
    }

    #[test]
    fn an_unclosed_line_ends_where_it_ends() {
        assert_runs("a \"b", &[&["a", "b"]]);
        assert_runs("a <<EOF\nb", &[&["a"]]);
        assert_runs("a \\", &[&["a"]]);
        assert_runs(&"(".repeat(100_000), &[]);
    }
}
