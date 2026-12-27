//! What `read_reply` answers.

use std::path::Path;

use anyhow::Result;

use crate::session::{Turns, tail};

/// The most characters of a session's text one answer holds.
pub(super) const ANSWERED: usize = 50_000;

/// `text` led by `notes` in parentheses. Past [`ANSWERED`] its start is cut, since a reply
/// concludes at its end, and a note names `whole`, the command that prints it all.
fn noted(mut notes: Vec<String>, text: &str, whole: &str) -> String {
    let over = text.chars().count().saturating_sub(ANSWERED);
    let start = text.char_indices().nth(over).map_or(0, |(at, _)| at);
    if over > 0 {
        notes.push(format!(
            "the first {over} characters are cut; `{whole}` prints them all"
        ));
    }
    let kept = &text[start..];
    if notes.is_empty() {
        kept.to_string()
    } else {
        format!("({})\n\n{kept}", notes.join("; "))
    }
}

pub(super) async fn last_reply(socket: &Path, id: &str) -> Result<String> {
    let (mut out, mut note) = (Vec::new(), Vec::new());
    tail(socket, id, None, false, &mut out, &mut note).await?;
    let notes = String::from_utf8_lossy(&note)
        .lines()
        .map(str::to_string)
        .collect();
    let reply = String::from_utf8_lossy(&out);
    let whole = format!("uniji session tail {id}");
    Ok(noted(notes, reply.trim_end(), &whole))
}

pub(super) fn turns_answer(turns: &Turns, id: &str) -> String {
    let mut notes = Vec::new();
    if turns.running {
        notes.push("the last turn is still running".to_string());
    }
    if turns.earlier {
        notes.push("earlier turns exist".to_string());
    }
    let whole = format!("uniji session tail {id} --turns {}", turns.count());
    noted(notes, &turns.text(), &whole)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_that_fits_is_whole_and_a_longer_one_keeps_its_end() {
        let fits = "é".repeat(ANSWERED);
        assert_eq!(noted(Vec::new(), &fits, "read"), fits);

        let cut = noted(vec!["so far".to_string()], &format!("ab{fits}"), "read");

        assert_eq!(
            cut,
            format!("(so far; the first 2 characters are cut; `read` prints them all)\n\n{fits}")
        );
        assert_eq!(noted(Vec::new(), "", "read"), "");
    }
}
