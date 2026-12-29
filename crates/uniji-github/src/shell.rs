//! The simple commands of a shell command line, so far as naming what it runs takes.

/// A nesting no real command line reaches, past which nothing more is read.
const DEEPEST: usize = 64;

/// Each simple command `line` runs, as its words with their quotes removed: those of a list, a
/// pipeline, a subshell and a command substitution, but not the text of a string, a comment or a
/// here-document. An expansion is left out of its word.
pub(crate) fn commands(line: &str) -> Vec<Vec<String>> {
    let mut scan = Scan {
        rest: line.chars().collect::<Vec<_>>().into_iter().peekable(),
        found: Vec::new(),
        depth: 0,
    };
    scan.list(None);
    scan.found
}

struct Scan {
    rest: std::iter::Peekable<std::vec::IntoIter<char>>,
    found: Vec<Vec<String>>,
    depth: usize,
}

struct HereDocument {
    delimiter: String,
    tabs_stripped: bool,
}

/// The command being read.
#[derive(Default)]
struct Command {
    words: Vec<String>,
    word: Option<String>,
}

impl Command {
    fn push(&mut self, c: char) {
        self.word.get_or_insert_default().push(c);
    }

    fn end_word(&mut self) {
        self.words.extend(self.word.take());
    }
}

impl Scan {
    fn end(&mut self, command: &mut Command) {
        command.end_word();
        let words = std::mem::take(&mut command.words);
        if !words.is_empty() {
            self.found.push(words);
        }
    }

    fn take(&mut self, c: char) -> bool {
        self.rest.next_if_eq(&c).is_some()
    }

    /// Reads commands up to `until`, or to the end.
    fn list(&mut self, until: Option<char>) {
        self.depth += 1;
        if self.depth > DEEPEST {
            self.rest = Vec::new().into_iter().peekable();
        }
        let mut command = Command::default();
        let mut awaited: Vec<HereDocument> = Vec::new();
        while let Some(c) = self.rest.next() {
            if Some(c) == until {
                break;
            }
            match c {
                ' ' | '\t' | '\r' => command.end_word(),
                '\n' => {
                    self.end(&mut command);
                    for document in awaited.drain(..) {
                        self.skip(&document);
                    }
                }
                '&' if self.rest.peek() == Some(&'>') => command.end_word(),
                ';' | '&' | '|' | ')' => self.end(&mut command),
                '(' => {
                    self.end(&mut command);
                    self.list(Some(')'));
                }
                '<' | '>' => awaited.extend(self.redirection(c, &mut command)),
                '#' if command.word.is_none() => {
                    while self.rest.next_if(|c| *c != '\n').is_some() {}
                }
                _ => self.in_word(c, &mut command),
            }
        }
        self.end(&mut command);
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
            c => command.push(c),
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
                c => command.push(c),
            }
        }
    }

    fn substitution(&mut self, until: char, command: &mut Command) {
        command.word.get_or_insert_default();
        self.list(Some(until));
    }

    /// Reads past a redirection and its target, which are no words of the command.
    fn redirection(&mut self, first: char, command: &mut Command) -> Option<HereDocument> {
        if command
            .word
            .as_ref()
            .is_some_and(|word| word.chars().all(|c| c.is_ascii_digit()))
        {
            command.word = None;
        }
        command.end_word();
        if self.take('(') {
            self.list(Some(')'));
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
        (here && !here_string).then(|| HereDocument {
            delimiter: target.word.unwrap_or_default(),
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
        assert_eq!(commands(line), expected, "{line}");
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
