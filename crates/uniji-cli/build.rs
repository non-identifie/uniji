//! Stamps the commit a binary was built from into its `--version` line.
//!
//! An update script decides whether the installed daemon is current by asking the
//! binary what it is, rather than by trusting a file written beside it at
//! install time — a stamp file keeps claiming the last supervised install after
//! a bare `cargo install` replaces the binary under it, and the whole point of
//! the comparison is that it cannot lie.
//!
//! Builds from a source tarball have no repository to ask, so the sha reads
//! `unknown` and every update reinstalls. That is the safe direction: the
//! failure mode is redundant work, never a false "already current". A debug build reads `dev`.

use std::process::Command;

fn main() {
    // An explicit value wins, so a packager building outside a checkout can
    // still stamp the commit it packaged.
    println!("cargo:rerun-if-env-changed=UNIJI_BUILD_SHA");
    if let Ok(sha) = std::env::var("UNIJI_BUILD_SHA")
        && !sha.is_empty()
    {
        println!("cargo:rustc-env=UNIJI_BUILD_SHA={sha}");
        return;
    }

    // Only an installed or released binary is asked for its commit. Stamped, a debug build would
    // recompile this crate and all that links it after every commit.
    if std::env::var("PROFILE").is_ok_and(|profile| profile == "debug") {
        println!("cargo:rustc-env=UNIJI_BUILD_SHA=dev");
        return;
    }

    // Both HEAD and the ref it points at: on a branch a commit moves only the ref, and a
    // switch only HEAD; detached, a commit moves HEAD itself.
    for path in ["HEAD", "@"].iter().filter_map(|r| git_path(r)) {
        println!("cargo:rerun-if-changed={path}");
    }

    let sha = git(&["rev-parse", "--short", "HEAD"]).unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=UNIJI_BUILD_SHA={sha}");
}

/// Where git keeps a ref, as an absolute path — `--git-path` resolves the
/// worktree indirection, so this is right in a linked worktree too, where
/// `.git` is a file and the refs live in the common directory.
fn git_path(rev: &str) -> Option<String> {
    let file = match rev {
        "HEAD" => "HEAD".to_owned(),
        _ => git(&["symbolic-ref", "-q", "HEAD"])?,
    };
    git(&["rev-parse", "--git-path", &file])
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let value = String::from_utf8(out.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}
