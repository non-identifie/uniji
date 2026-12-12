//! Reading the `file://` URLs a Markdown text links to.

use std::ops::Range;

use percent_encoding::percent_decode_str;

use super::url_span;

const SCHEME: &str = "file";

/// Each URL's bytes as the text spells it, with the absolute path it names, in no order.
#[must_use]
pub(crate) fn in_markdown(text: &str) -> Vec<(Range<usize>, String)> {
    url_span::in_markdown(text, SCHEME, parse)
}

/// The absolute path a `file://` URL names, percent-decoded; `None` for one naming another
/// host, since its file is not on the server's, or a directory, as a trailing `/` does.
fn parse(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case(SCHEME) {
        return None;
    }
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let (host, path) = rest.split_at(rest.find('/')?);
    if !(host.is_empty() || host.eq_ignore_ascii_case("localhost")) {
        return None;
    }
    let path = percent_decode_str(path).decode_utf8().ok()?;
    (path.len() > 1 && !path.ends_with('/') && !path.contains('\0')).then(|| path.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spelled(text: &str) -> Vec<(&str, String)> {
        let mut found = in_markdown(text);
        found.sort_by_key(|(span, _)| span.start);
        found
            .into_iter()
            .map(|(span, path)| (&text[span], path))
            .collect()
    }

    #[test]
    fn a_path_is_read_decoded_without_its_query_or_fragment() {
        assert_eq!(parse("file:///a/b%20c.rs").as_deref(), Some("/a/b c.rs"));
        assert_eq!(parse("FILE://localhost/a.rs#L3").as_deref(), Some("/a.rs"));
        assert_eq!(
            parse("file:///a/caf%C3%A9.md?x=1").as_deref(),
            Some("/a/café.md")
        );
    }

    #[test]
    fn another_host_scheme_or_shape_names_none() {
        for url in [
            "file://server/a.rs",
            "file:///",
            "file://",
            "file:/a.rs",
            "file:///a%FF.rs",
            "file:///a%00b",
            "file:///a/b.rs/",
            "file:///a/b.rs%2F",
            "https:///a.rs",
        ] {
            assert_eq!(parse(url), None, "{url}");
        }
    }

    #[test]
    fn the_span_is_the_url_wherever_markdown_draws_a_link() {
        let url = "file:///w/src/main.rs";
        for text in [
            format!("[main]({url}) after"),
            format!("[main](<{url}>)"),
            format!("<{url}>"),
            format!("see [main][m]\n\n[m]: {url}\n"),
        ] {
            assert_eq!(
                spelled(&text),
                [(url, "/w/src/main.rs".to_string())],
                "{text}"
            );
        }
    }

    #[test]
    fn a_url_markdown_does_not_link_is_left() {
        let url = "file:///w/a.rs";
        for text in [
            url.to_string(),
            format!("`[n]({url})`"),
            format!("![n]({url})"),
        ] {
            assert_eq!(spelled(&text), [], "{text}");
        }
    }
}
