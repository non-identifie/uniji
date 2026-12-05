//! Reading a `[[…]]` wikilink out of a turn's text.

/// One `[[…]]`, read from its opening brackets.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Wikilink<'a> {
    /// Bytes from the opening `[[` through the closing `]]`.
    pub(crate) len: usize,
    /// Before any `#` or `|`, trimmed; empty for a link to a heading of the same file.
    pub(crate) target: &'a str,
    /// What `#heading` names; a `#^block` names none.
    pub(crate) heading: Option<&'a str>,
}

/// `None` unless `text` opens with a well-formed wikilink on its first line.
#[must_use]
pub(crate) fn parse(text: &str) -> Option<Wikilink<'_>> {
    let inner_and_rest = text.strip_prefix("[[")?;
    let close = inner_and_rest.find("]]")?;
    let inner = &inner_and_rest[..close];
    if inner.is_empty() || inner.contains(['[', ']', '\n']) {
        return None;
    }
    let reference = inner
        .split_once('|')
        .map_or(inner, |(reference, _)| reference);
    let (target, fragment) = reference
        .split_once('#')
        .map_or((reference, None), |(target, fragment)| {
            (target, Some(fragment))
        });
    Some(Wikilink {
        len: close + 4,
        target: target.trim(),
        heading: fragment.and_then(heading_of),
    })
}

fn heading_of(fragment: &str) -> Option<&str> {
    let last = fragment.rsplit('#').next()?.trim();
    (!last.is_empty() && !last.starts_with('^')).then_some(last)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Option<(&str, Option<&str>)> {
        parse(text).map(|link| (link.target, link.heading))
    }

    #[test]
    fn a_bare_target() {
        assert_eq!(read("[[note]]"), Some(("note", None)));
        assert_eq!(parse("[[note]] after").map(|link| link.len), Some(8));
    }

    #[test]
    fn an_alias_is_not_part_of_the_target() {
        assert_eq!(read("[[note|the note]]"), Some(("note", None)));
    }

    #[test]
    fn a_heading_is_kept_and_a_block_is_not() {
        assert_eq!(read("[[note#Setup]]"), Some(("note", Some("Setup"))));
        assert_eq!(read("[[note#^abc123]]"), Some(("note", None)));
        assert_eq!(read("[[note#One#Two]]"), Some(("note", Some("Two"))));
        assert_eq!(read("[[note#One#^abc]]"), Some(("note", None)));
        assert_eq!(read("[[note#Setup|alias]]"), Some(("note", Some("Setup"))));
    }

    #[test]
    fn a_link_to_a_heading_of_the_same_file_has_an_empty_target() {
        assert_eq!(read("[[#Setup]]"), Some(("", Some("Setup"))));
    }

    #[test]
    fn a_target_is_trimmed() {
        assert_eq!(read("[[ note ]]"), Some(("note", None)));
    }

    #[test]
    fn malformed_text_is_not_a_wikilink() {
        assert_eq!(parse("[[]]"), None);
        assert_eq!(parse("[[open"), None);
        assert_eq!(parse("[[a[b]]"), None);
        assert_eq!(parse("[[a\nb]]"), None);
        assert_eq!(parse("[note]]"), None);
    }
}
