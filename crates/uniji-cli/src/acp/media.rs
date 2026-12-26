//! A transcript's images for an editor that cannot resolve `uniji://media/` links. The
//! transcript carries an image as a `resource_link` (`docs/protocol/transcript.md`, Media),
//! and v1's `image` block carries its bytes, which `_sh.uniji/file/fetch` returns.

use serde_json::{Value, json};

const MEDIA_SCHEME: &str = "uniji://media/";

/// The image links among an update's `content`, a block, a tool call's content item or a list
/// of either, in the order they sit.
pub(super) fn image_links(content: &mut Value) -> Vec<&mut Value> {
    let mut found = Vec::new();
    reach(content, &mut found);
    found
}

fn reach<'a>(item: &'a mut Value, found: &mut Vec<&'a mut Value>) {
    if let Value::Array(items) = item {
        for item in items {
            reach(item, found);
        }
    } else if item["type"] == "content" {
        reach(&mut item["content"], found);
    } else if is_image_link(item) {
        found.push(item);
    }
}

fn is_image_link(block: &Value) -> bool {
    block["type"] == "resource_link"
        && block["uri"]
            .as_str()
            .is_some_and(|uri| uri.starts_with(MEDIA_SCHEME))
        && block["mimeType"]
            .as_str()
            .is_some_and(|kind| kind.starts_with("image/"))
}

/// The v1 `image` block holding what a fetch of `link` returned, none when the daemon says it
/// is not an image: the file the link names was replaced.
pub(super) fn image(link: &Value, fetched: &Value) -> Option<Value> {
    let data = fetched["blob"].as_str()?;
    let kind = fetched["mimeType"]
        .as_str()
        .or_else(|| link["mimeType"].as_str())
        .filter(|kind| kind.starts_with("image/"))?;
    Some(json!({"type": "image", "data": data, "mimeType": kind}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link(uri: &str, kind: &str) -> Value {
        json!({"type": "resource_link", "name": "a", "uri": uri, "mimeType": kind})
    }

    #[test]
    fn only_an_image_the_daemon_issued_is_reached_and_in_order() {
        let mut content = json!([
            {"type": "text", "text": "a"},
            link("uniji://media/one", "image/png"),
            {"type": "content", "content": link("uniji://media/two", "image/jpeg")},
            link("uniji://media/sound", "audio/wav"),
            link("https://example.com/a.png", "image/png"),
        ]);
        let uris: Vec<_> = image_links(&mut content)
            .iter()
            .map(|link| link["uri"].clone())
            .collect();
        assert_eq!(
            uris,
            [json!("uniji://media/one"), json!("uniji://media/two")]
        );
    }

    #[test]
    fn a_fetched_image_keeps_the_type_the_daemon_read() {
        let link = link("uniji://media/one", "image/png");
        let fetched = json!({"uri": "uniji://media/one", "blob": "AAAA", "mimeType": "image/webp"});
        assert_eq!(
            image(&link, &fetched),
            Some(json!({"type": "image", "data": "AAAA", "mimeType": "image/webp"}))
        );
        let typeless = json!({"uri": "uniji://media/one", "blob": "AAAA"});
        assert_eq!(
            image(&link, &typeless).map(|block| block["mimeType"].clone()),
            Some(json!("image/png"))
        );
        assert_eq!(image(&link, &json!({})), None);
        let replaced =
            json!({"uri": "uniji://media/one", "blob": "AAAA", "mimeType": "text/plain"});
        assert_eq!(image(&link, &replaced), None);
    }
}
