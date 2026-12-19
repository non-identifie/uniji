//! Remote access through an embedded `OpenTunnel` client.
//!
//! The client ends TLS in this process and dials a TCP target for each visitor, so the
//! tunnel's apex route points at a [`ProxiedListener`](crate::proxied::ProxiedListener),
//! which reads the visitor's address from the PROXY v1 header the route writes.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ::opentunnel::{Client, ClientOptions, ProxyProtocol, Route, Routes, Storage};
use anyhow::{Context, Result, bail};
use url::Url;

const PROFILE: &str = "daemon";
const APEX_ROUTE: &str = "@";
const FIRST_RETRY: Duration = Duration::from_secs(5);
const LAST_RETRY: Duration = Duration::from_secs(300);
const PROVISION_WITHIN: Duration = Duration::from_secs(180);

/// A tunnel to keep up, whose visitors arrive at `target`.
#[derive(Debug)]
pub struct Tunnel {
    client: Client,
    address_file: PathBuf,
    target: SocketAddr,
}

impl Tunnel {
    /// The tunnel's identity lives under `dir`, one per server, and its `wss://` address
    /// in `address_file` while it is attached. `server` is the `OpenTunnel` server's base
    /// URL, the crate's default when `None`.
    ///
    /// # Errors
    ///
    /// When `server` is not an `http` or `https` URL with a host.
    pub fn new(
        dir: &Path,
        address_file: PathBuf,
        server: Option<&str>,
        target: SocketAddr,
    ) -> Result<Self> {
        let api = Url::parse(server.unwrap_or(::opentunnel::protocol::api::DEFAULT_API))
            .context("reading opentunnel.server")?;
        let Some(host) = api
            .host_str()
            .filter(|_| matches!(api.scheme(), "http" | "https"))
        else {
            bail!("opentunnel.server must be an http or https URL with a host, not {api}");
        };
        let scope = match api.port() {
            Some(port) => format!("{host}_{port}"),
            None => host.to_owned(),
        };
        let client = Client::new(ClientOptions {
            api: Some(api),
            storage: Some(Storage::at(dir.join("identity").join(scope))),
            ca_cert: None,
        });
        Ok(Self {
            client,
            address_file,
            target,
        })
    }

    /// Keeps the tunnel up for as long as the future is polled: provisions it on first use,
    /// reuses its identity after that, and retries with a growing delay whenever the server
    /// cannot be reached or stops the tunnel. Dropping the future stops the tunnel and
    /// withdraws its address.
    pub async fn run(self) {
        let _withdraw = Withdraw(&self.address_file);
        let mut delay = FIRST_RETRY;
        loop {
            match self.attach().await {
                Ok(()) => delay = FIRST_RETRY,
                Err(err) => {
                    tracing::warn!(retry_in = ?delay, "the tunnel is down: {err:#}");
                }
            }
            withdraw(&self.address_file);
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(LAST_RETRY);
        }
    }

    /// `Ok` once a tunnel that attached has stopped.
    async fn attach(&self) -> Result<()> {
        let identity = tokio::time::timeout(PROVISION_WITHIN, self.client.ensure(PROFILE))
            .await
            .map_err(|_| anyhow::anyhow!("no answer within {PROVISION_WITHIN:?}"))
            .and_then(|ensured| ensured.map_err(anyhow::Error::from))
            .context("provisioning the tunnel")?;
        let routes: Routes = [(
            APEX_ROUTE.to_owned(),
            Route::new(self.target.to_string()).with_proxy_protocol(Some(ProxyProtocol::V1)),
        )]
        .into();
        let mut tunnel = self
            .client
            .connect(PROFILE, routes)
            .context("starting the tunnel")?;
        tunnel.ready().await.context("attaching the tunnel")?;
        let address = format!("wss://{}", identity.hostname);
        publish(&self.address_file, &address)?;
        tracing::info!(%address, "the tunnel is up; `uniji pair` prints a code for it");
        tunnel.wait().await.context("the tunnel stopped")?;
        Ok(())
    }
}

/// Written whole, so `uniji pair` never reads a partial address.
fn publish(file: &Path, address: &str) -> Result<()> {
    let staged = file.with_extension("new");
    std::fs::write(&staged, address)
        .and_then(|()| std::fs::rename(&staged, file))
        .with_context(|| format!("writing the tunnel's address to {}", file.display()))
}

fn withdraw(file: &Path) {
    match std::fs::remove_file(file) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => tracing::warn!(file = %file.display(), "removing the tunnel's address: {err}"),
    }
}

struct Withdraw<'a>(&'a Path);

impl Drop for Withdraw<'_> {
    fn drop(&mut self) {
        withdraw(self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tunnel(server: Option<&str>) -> Result<Tunnel> {
        Tunnel::new(
            Path::new("/nonexistent"),
            PathBuf::from("/nonexistent/address"),
            server,
            SocketAddr::from(([127, 0, 0, 1], 1)),
        )
    }

    #[test]
    fn a_server_that_is_not_an_http_url_is_refused_naming_the_key() {
        for server in ["mailto:admin@example.com", "ftp://example.com", "not a url"] {
            let err = tunnel(Some(server)).expect_err(server);
            assert!(
                format!("{err:#}").contains("opentunnel.server"),
                "{server}: {err:#}"
            );
        }
        tunnel(None).expect("the default server");
        tunnel(Some("http://127.0.0.1:8080")).expect("a local server");
    }
}
