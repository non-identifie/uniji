//! The daemon never reads the ACP registry: only `uniji agent list|add` does.

use std::path::Path;

fn sources(dir: &Path, found: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            sources(&path, found);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            found.extend(std::fs::read_to_string(&path));
        }
    }
}

#[test]
fn no_daemon_code_or_dependency_reaches_the_registry() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let cargo = std::fs::read_to_string(manifest.join("Cargo.toml")).expect("manifest");
    assert!(!cargo.contains("ureq"), "the daemon has no registry client");

    let mut files = Vec::new();
    sources(&manifest.join("src"), &mut files);
    assert_ne!(files.len(), 0, "found no daemon sources");
    let needle = format!("{}/registry", "agentclientprotocol.com");
    assert!(
        files.iter().all(|source| !source.contains(&needle)),
        "the registry URL lives in uniji-cli only"
    );
}
