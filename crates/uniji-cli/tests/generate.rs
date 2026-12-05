//! `uniji completions` and `uniji man` print what the command line defines.

use clap::ValueEnum;
use uniji_cli::generate::Shell;

fn completions(shell: Shell) -> String {
    let mut out = Vec::new();
    uniji_cli::public_completions(shell, &mut out).unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn every_shell_completes_the_verbs() {
    for shell in Shell::value_variants() {
        let script = completions(*shell);
        for verb in ["daemon", "session", "completions", "man"] {
            assert!(script.contains(verb), "{shell:?} script lacks `{verb}`");
        }
    }
}

#[test]
fn the_man_page_names_the_command_and_its_verbs() {
    let mut out = Vec::new();
    uniji_cli::public_man_page(&mut out).unwrap();
    let page = String::from_utf8(out).unwrap();
    assert!(page.contains(".TH uniji 1"), "no man header");
    assert!(
        page.contains("uniji\\-session(1)"),
        "no session subcommand entry"
    );
}
