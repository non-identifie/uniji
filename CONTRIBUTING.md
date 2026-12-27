# Contributing to Uniji

## Licensing of contributions

Unless you state otherwise, any contribution you intentionally submit for inclusion in
this project is licensed as the project is, under `MIT OR Apache-2.0`, without any
additional terms or conditions. There is no contributor licence agreement (CLA) to sign
and no Developer Certificate of Origin (DCO) sign-off to add.

## AI-assisted contributions

AI-assisted contributions are accepted. Disclose the assistance with an
`Assisted-by: <tool>` trailer in the commit message. The submitter is the author of the
change: they have read and understood every line, can answer review questions about it,
and answer for its licensing. Unreviewed generated output is closed.

## Commits and pull requests

Write commits and titles as you like; no format is required. One logical change per
commit makes a pull request easier to review.

`main` keeps a linear history, with [gitmoji](https://gitmoji.dev/) titles in the
sentence case imperative (`✨ Add a rate limiter`). A pull request whose commits already
read that way is rebased onto `main` as written; any other is squashed into one commit,
titled that way at merge.

## Checks

`just check` runs what CI runs: formatting, Clippy, rustdoc, the tests and `cargo deny`,
on the toolchain `rust-toolchain.toml` pins. The tests need
[cargo-nextest](https://nexte.st) at the version `mise.toml` pins, which `mise install`
provides. A test listed in `.config/nextest.toml` is known to fail now and then: it runs again
when it fails, and the summary names it as flaky.

## The README demo

`just demo` redraws `assets/demo-dark.gif` and `assets/demo-light.gif` from the
[VHS](https://github.com/charmbracelet/vhs) tapes in `demo/`. It needs `vhs`, `ttyd` and
`uniji` on `PATH`, and the `uniji://server/add` link of a daemon that plays a demo session,
read from `~/.config/uniji/demo-link` or the file `UNIJI_DEMO_LINK_FILE` names. Print a fresh
pairing link with `uniji pair <address> --json` on the daemon's host: it expires in minutes,
while a token link does not and shows in the process list as `uniji server add` runs. A link
carries a credential, so it stays out of the repository.

## Minimum supported Rust version

The floor is the workspace `rust-version` in `Cargo.toml`, built by `just msrv`. While
the crates are 0.x it is raised freely, in a commit of its own that says why. From 1.0
it stays within the latest stable release minus two, and a raise is a minor release.

## Names

Write about the code in general terms. A change that names an internal tool, project,
host or organization, or carries a personal address or path, is rephrased before it
lands, as [AGENTS.md](AGENTS.md) sets out.
