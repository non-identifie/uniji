//! The references a prompt and a reply mark, drawn by their labels.

use serde_json::{Value, json};
use uniji_tui::keymap::Action;
use uniji_tui::rows::Level;
use uniji_tui::{Capabilities, FLOOR, Shell};

use crate::frames::{
    Frame, HEIGHT, at_every_width_and_depth, at_every_width_and_depth_of, drawn, message,
    opened_on, reading, transcript_rows, turn_end, write,
};
use crate::support::{loaded, session};

const RUN: &str = "https://github.com/acme/garden/actions/runs/42";

/// A message whose text names each of `named`, an address and its label.
fn referring(id: u64, kind: &str, text: &str, named: &[(&str, &str)]) -> Value {
    let links: Vec<Value> = named
        .iter()
        .map(|(url, label)| {
            let start = text.find(url).expect("the text names it");
            json!({
                "start": start, "end": start + url.len(), "url": url, "label": label,
                "glyph": "github", "rule": "github-run",
            })
        })
        .collect();
    let mut entry = message(id, 0, kind, text);
    entry["body"]["_meta"] = json!({"sh.uniji/message": {"externalLinks": links}});
    entry
}

fn replying(text: &str, named: &[(&str, &str)]) -> [Value; 3] {
    [
        message(1, 0, "user_message", "Why is it red?"),
        referring(2, "agent_message", text, named),
        turn_end(3, 0, "end_turn"),
    ]
}

const LINKING: Capabilities = Capabilities {
    hyperlinks: true,
    ..Capabilities::FLOOR
};

fn osc8(target: &str, text: &str) -> String {
    format!("\u{1b}]8;;{target}\u{1b}\\{text}\u{1b}]8;;\u{1b}\\")
}

/// Every link of a frame: the row and column it starts at, and what it sends.
fn links(frame: &Frame) -> Vec<(u16, u16, String)> {
    let cells = frame.buffer.content().iter().enumerate();
    cells
        .filter(|(_, cell)| cell.symbol().contains('\u{1b}'))
        .map(|(at, cell)| {
            let (x, y) = frame.buffer.pos_of(at);
            (y, x, cell.symbol().to_string())
        })
        .collect()
}

#[test]
fn a_reference_is_its_label_as_an_osc8_link_or_before_its_address() {
    let text = format!("Red: {RUN}.");
    let shell = reading(&replying(&text, &[(RUN, "garden · run")]), Level::Minimal);
    at_every_width_and_depth_of(&shell, HEIGHT, LINKING, |width, _, frame| {
        let found = links(frame);
        let [(_, x, sent)] = found.as_slice() else {
            panic!("{width} columns: one link, not {found:?}");
        };
        assert_eq!((*x, sent), (6, &osc8(RUN, "garden · run")));
    });
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        assert!(links(frame).is_empty(), "{width} columns");
        let said = format!(" Red: garden · run ({RUN}).");
        let rows = transcript_rows(frame);
        assert!(rows.contains(&said), "{width} columns: {rows:?}");
    });
}

#[test]
fn a_reference_on_another_backend_is_still_a_link() {
    let mut elsewhere = session("Terminal client brief", &json!({}));
    elsewhere.key.backend = "studio".into();
    let shell = opened_on(
        loaded(vec![elsewhere]),
        &replying(RUN, &[(RUN, "garden · run")]),
    );
    at_every_width_and_depth_of(&shell, HEIGHT, LINKING, |width, _, frame| {
        assert_eq!(links(frame).len(), 1, "{width} columns");
    });
}

#[test]
fn a_markdown_link_keeps_its_words_and_an_address_in_code_stays_raw() {
    let text = format!("See [the **red** run]({RUN}).\n\n`{RUN}`");
    let shell = reading(&replying(&text, &[(RUN, "garden · run")]), Level::Minimal);
    at_every_width_and_depth_of(&shell, HEIGHT, LINKING, |width, _, frame| {
        let sent: Vec<String> = links(frame).into_iter().map(|(_, _, sent)| sent).collect();
        assert_eq!(
            sent,
            ["the ", "red", " run"].map(|words| osc8(RUN, words)),
            "{width} columns"
        );
        let code = format!(" {RUN}");
        assert!(transcript_rows(frame).contains(&code), "{width} columns");
    });
    at_every_width_and_depth(&shell, HEIGHT, false, |width, _, frame| {
        let rows = transcript_rows(frame);
        for said in [format!(" See the red run ({RUN})."), format!(" {RUN}")] {
            assert!(rows.contains(&said), "{width} columns: {rows:?}");
        }
    });
}

#[test]
fn a_label_over_two_lines_opens_its_address_from_both() {
    let text = format!("The nightly build that broke is {RUN}");
    let shell = reading(&replying(&text, &[(RUN, "garden · run")]), Level::Minimal);
    let frame = drawn(&shell, FLOOR.width, HEIGHT, LINKING);
    let found = links(&frame);
    let [(first, _, led), (second, x, rest)] = found.as_slice() else {
        panic!("a link on each line, not {found:?}");
    };
    assert_eq!((second - first, *x), (1, 1));
    assert_eq!(*led, osc8(RUN, "garden"));
    assert_eq!(*rest, osc8(RUN, "· run"));
}

#[test]
fn a_prompt_draws_its_references_as_a_reply_does() {
    let text = format!("Look at {RUN} first");
    let shell = reading(
        &[
            referring(1, "user_message", &text, &[(RUN, "garden · run")]),
            turn_end(2, 0, "end_turn"),
        ],
        Level::Minimal,
    );
    at_every_width_and_depth_of(&shell, HEIGHT, LINKING, |width, _, frame| {
        let sent: Vec<String> = links(frame).into_iter().map(|(_, _, sent)| sent).collect();
        assert_eq!(sent, [osc8(RUN, "garden · run")], "{width} columns");
    });
    let mut shell = shell;
    shell.run(Action::CopyBlock);
    assert_eq!(shell.take_copy(), Some(text), "copied as it was written");
}

#[test]
fn a_search_lands_on_its_hit_among_lines_labels_made_shorter() {
    let paragraphs: Vec<String> = (0..60)
        .map(|at| match at {
            20 => "the needle".to_string(),
            _ => format!("{RUN}/{at}"),
        })
        .collect();
    let named: Vec<String> = (0..60)
        .filter(|at| *at != 20)
        .map(|at| format!("{RUN}/{at}\n"))
        .collect();
    let text = paragraphs.join("\n\n") + "\n";
    let named: Vec<(&str, &str)> = named.iter().map(|url| (url.trim_end(), "run")).collect();
    let mut shell = reading(&replying(&text, &named), Level::Minimal);
    shell.hyperlinking(true);
    shell.resize(FLOOR);
    shell.run(Action::SearchTranscript);
    write(&mut shell, "needle");
    let frame = drawn(&shell, FLOOR.width, FLOOR.height, LINKING);
    assert!(
        transcript_rows(&frame).contains(&"│the needle".to_string()),
        "{}",
        frame.text()
    );
}

#[test]
fn a_dialog_covers_the_links_under_it() {
    let named: Vec<String> = (10..22).map(|at| format!("{RUN}{at}")).collect();
    let text = named.join("\n\n");
    let label = "a label wide enough to start left of a dialog and to run on under it";
    let named: Vec<(&str, &str)> = named.iter().map(|url| (url.as_str(), label)).collect();
    let mut shell = reading(&replying(&text, &named), Level::Minimal);
    let whole = |shell: &Shell, capabilities| {
        drawn(shell, 80, HEIGHT, capabilities)
            .rows()
            .iter()
            .filter(|row| row.matches('│').count() == 2)
            .count()
    };
    assert!(links(&drawn(&shell, 80, HEIGHT, LINKING)).len() > 5);
    shell.run(Action::Palette);
    assert!(whole(&shell, Capabilities::FLOOR) > 10);
    assert_eq!(
        whole(&shell, LINKING),
        whole(&shell, Capabilities::FLOOR),
        "each of the dialog's rows keeps its edges"
    );
}
