//! `uniji server` as the command line gives it, handed to what this module does.

use anyhow::Result;

use crate::BackendAction;
use crate::server_kind::ServerKind;

pub(crate) fn run(
    action: BackendAction,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
) -> Result<()> {
    let out = &mut std::io::stdout().lock();
    let credentials = instance.credentials();
    let secrets = instance.secrets();
    match action {
        BackendAction::Add {
            source,
            kind,
            address,
            id,
            name,
            username,
            command,
            password_stdin,
            relay,
        } => {
            let ask = |what: &str| {
                if password_stdin {
                    crate::secret_prompt::read_line(&mut std::io::stdin().lock())
                } else {
                    crate::secret_prompt::ask_terminal(what)
                }
            };
            super::add(
                super::AddRequest {
                    source,
                    kind,
                    address,
                    id,
                    name,
                    username,
                    command,
                    relay,
                    secret_given: password_stdin,
                },
                &super::AddContext {
                    config_path: &crate::config::config_file()?,
                    credentials: &credentials,
                    secrets: &secrets,
                    pairing: &super::UreqPairing::new(),
                    translator: &crate::tui::Translator {
                        program: crate::translator::program(),
                        data_dir: instance.data_dir().to_path_buf(),
                    },
                    ask: &ask,
                    device_name: &crate::secret_prompt::device_name(),
                    ssh: &super::OpenSsh,
                    kinds,
                },
                out,
            )
        }
        BackendAction::List(output) => super::list(
            &uniji_config::UserConfig::load()?,
            &credentials,
            &secrets,
            output.json,
            out,
        ),
        BackendAction::Remove { id } => super::remove(
            &id,
            &crate::config::config_file()?,
            &credentials,
            &secrets,
            out,
        ),
    }
}
