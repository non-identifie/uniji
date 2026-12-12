//! The daemon's core for one in-process client, with nothing left behind.
//!
//! What [`crate::run`] owns and this leaves out: the instance lock, the socket,
//! adapter hosts, restore, push, extensions and watchers. The adapter is a child
//! of this process, and every store persists nothing.

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use tokio::net::UnixStream;
use tokio::task::JoinHandle;

use crate::adapter::AdapterRegistry;
use crate::adapter_env::AdapterEnv;
use crate::hosted::AdapterSpawn;
use crate::session_meta::SessionMeta;
use crate::state::{Parts, SharedState};
use crate::transport::{ByteLines, ByteSink};
use uniji_config::DeclaredAdapter;
use uniji_protocol::initialize::AdvertisedAgent;

/// Beneath a device file, so no store can create anything under it.
const NOWHERE: &str = "/dev/null/uniji-ephemeral";

/// The client's end of a connection to a core that keeps nothing on disk, and
/// the task serving it. Dropping the client end ends the task.
///
/// # Errors
///
/// When an adapter's name is malformed, or the socketpair cannot be made.
pub fn serve_in_process(
    declared: Vec<DeclaredAdapter>,
    session_meta: SessionMeta,
    adapter_env: &AdapterEnv,
    product_version: semver::Version,
) -> Result<(UnixStream, JoinHandle<()>)> {
    serve_under(
        declared,
        session_meta,
        adapter_env,
        Path::new(NOWHERE),
        product_version,
    )
}

/// [`serve_in_process`] with the core's stores pointed under `data_dir`, so a
/// test can watch that nothing lands there.
///
/// # Errors
///
/// When an adapter's name is malformed, or the socketpair cannot be made.
pub fn serve_under(
    declared: Vec<DeclaredAdapter>,
    session_meta: SessionMeta,
    adapter_env: &AdapterEnv,
    data_dir: &Path,
    product_version: semver::Version,
) -> Result<(UnixStream, JoinHandle<()>)> {
    let state = core(
        crate::advertised(declared),
        session_meta,
        adapter_env,
        data_dir,
        product_version,
    )?;
    let (client, server) = UnixStream::pair()?;
    let serving = tokio::spawn(async move {
        let (read_half, write_half) = server.into_split();
        if let Err(err) =
            crate::ipc::serve_connection(ByteLines::new(read_half), ByteSink(write_half), state)
                .await
        {
            tracing::warn!(?err, "the in-process connection ended with an error");
        }
    });
    Ok((client, serving))
}

fn core(
    specs: Vec<AdvertisedAgent>,
    session_meta: SessionMeta,
    adapter_env: &AdapterEnv,
    data_dir: &Path,
    product_version: semver::Version,
) -> Result<Arc<SharedState>> {
    let adapters = AdapterRegistry::new(crate::acp::command_runners(
        &specs,
        adapter_env,
        &data_dir.join("uniji.sock"),
        &AdapterSpawn::Direct,
    ))?;
    let push = crate::push::Push::new(data_dir.join("push.json"), crate::push::Timings::default());
    Ok(SharedState::new(Parts {
        session_meta,
        ..Parts::new(
            data_dir.join("sessions"),
            adapters,
            specs,
            push,
            product_version,
        )
    }))
}
