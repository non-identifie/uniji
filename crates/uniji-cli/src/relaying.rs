//! What the daemon serves beside its own sessions: the servers it relays, how their agents call
//! the session tools, and how it finds the servers on its machine it could relay.

use uniji_config::layers::{Layered, Setting};
use uniji_daemon::discover::Discoverer;
use uniji_daemon::hub::Relaying;

use crate::discover;
use crate::server_kind::ServerKind;
use crate::tui::Translator;

/// The daemon's relaying, read from `config` and `instance` with the build's `kinds`. The
/// discovery look rereads the declared servers by `settings`, as the agents' reread does.
pub(crate) fn relaying(
    config: &uniji_config::UserConfig,
    instance: &uniji_config::Instance,
    kinds: &[ServerKind],
    settings: Vec<Setting>,
) -> Relaying {
    let translator = Translator {
        program: crate::translator::program(),
        data_dir: instance.data_dir().to_path_buf(),
        open_within: Some(uniji_client::hub::RELAYED_OPEN_WITHIN),
    };
    Relaying {
        relays: uniji_client::hub::Relays::read(
            std::sync::Arc::new(crate::tui::connectors(&translator, kinds)),
            &config.backends,
            &instance.secrets(),
        ),
        declared: config.backends.keys().cloned().collect(),
        tool_callers: kinds
            .iter()
            .filter_map(|kind| kind.session_tools.map(|caller| (kind.kind(), caller)))
            .collect(),
        discoverer: kinds
            .iter()
            .any(|kind| kind.recognise.is_some() || kind.present.is_some())
            .then(|| discoverer(settings, kinds)),
    }
}

/// Looks as `uniji server discover` does; a file that no longer reads leaves nothing found.
fn discoverer(settings: Vec<Setting>, kinds: &[ServerKind]) -> Discoverer {
    let kinds = kinds.to_vec();
    Discoverer::new(move || {
        let Ok(layered) = Layered::load(&settings) else {
            return Vec::new();
        };
        discover::undeclared(
            &kinds,
            &discover::lsof,
            &layered.config.backends,
            discover::LOOK,
        )
    })
}
