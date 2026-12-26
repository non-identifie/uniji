//! A prompt as the one text a backend without content blocks takes.

use uniji_protocol::prompt::{ContentBlock, ResourceLink, upload_id};

/// A link to a file or page the agent opens itself, as a line of the prompt's text.
#[must_use]
pub fn link_line(link: &ResourceLink) -> String {
    format!("{}: {}", link.name, link.uri)
}

/// The text blocks of `prompt` and its links in their order, a blank line between them. An
/// upload's link is left out, since only its server can open it.
#[must_use]
pub fn text_with_links(prompt: &[ContentBlock]) -> String {
    text_with_uploads(prompt, |_| None)
}

/// [`text_with_links`], with the line `named` gives for an upload's link where it stood.
#[must_use]
pub fn text_with_uploads(
    prompt: &[ContentBlock],
    named: impl Fn(&ResourceLink) -> Option<String>,
) -> String {
    let parts: Vec<String> = prompt
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.clone()),
            ContentBlock::ResourceLink(link) if upload_id(&link.uri).is_none() => {
                Some(link_line(link))
            }
            ContentBlock::ResourceLink(link) => named(link),
            _ => None,
        })
        .collect();
    parts.join("\n\n")
}

#[cfg(test)]
mod tests {
    use uniji_protocol::prompt::{ImageContent, upload_uri};

    use super::*;

    #[test]
    fn a_link_joins_the_text_and_an_upload_does_not() {
        let prompt = [
            ContentBlock::from("read this"),
            ContentBlock::ResourceLink(ResourceLink::new("spec", "https://example.com/spec")),
            ContentBlock::ResourceLink(ResourceLink::new("trace.log", upload_uri("u7"))),
            ContentBlock::Image(ImageContent::new("AAAA", "image/webp")),
            ContentBlock::from("then answer"),
        ];

        assert_eq!(
            text_with_links(&prompt),
            "read this\n\nspec: https://example.com/spec\n\nthen answer"
        );
    }
}
