//! Canonical frames written as one JSON file each, and checked against the committed copies.

// Each test binary that includes this module uses a different part of it.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::Value;

pub(crate) fn render(frame: &Value) -> String {
    let mut text = serde_json::to_string_pretty(frame).expect("frame must render");
    text.push('\n');
    text
}

pub(crate) fn committed(dir: &Path) -> BTreeMap<String, String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeMap::new();
    };
    entries
        .map(|entry| entry.expect("frames dir must list").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .map(|path| {
            let stem = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .expect("frame names are UTF-8")
                .to_string();
            let text = std::fs::read_to_string(&path).expect("frame must read");
            (stem, text)
        })
        .collect()
}

/// Rewrites `dir` from `frames` under `UPDATE_FRAMES`, then fails on any frame that drifted.
pub(crate) fn check_frames(dir: &Path, frames: &BTreeMap<String, Value>, regenerate: &str) {
    let written: BTreeMap<String, String> = frames
        .iter()
        .map(|(name, frame)| (name.clone(), render(frame)))
        .collect();

    if std::env::var_os("UPDATE_FRAMES").is_some() {
        std::fs::create_dir_all(dir).expect("frames dir must be creatable");
        for stale in committed(dir)
            .keys()
            .filter(|name| !written.contains_key(*name))
        {
            std::fs::remove_file(dir.join(format!("{stale}.json")))
                .expect("stale frame must be removable");
        }
        for (name, text) in &written {
            std::fs::write(dir.join(format!("{name}.json")), text).expect("frame must write");
        }
    }

    let on_disk = committed(dir);
    let mut problems = Vec::new();
    for (name, text) in &written {
        match on_disk.get(name) {
            None => problems.push(format!("+ {name}.json is not committed")),
            Some(held) if held != text => problems.push(format!("~ {name}.json drifted")),
            Some(_) => {}
        }
    }
    for name in on_disk.keys().filter(|name| !written.contains_key(*name)) {
        problems.push(format!("- {name}.json is no longer generated"));
    }
    assert!(
        problems.is_empty(),
        "{} drifted from the types:\n\n{}\n\nEach line is a frame a client now decodes \
         differently. If intended, regenerate and update the clients:\n\n    {regenerate}",
        dir.display(),
        problems.join("\n")
    );
}
