//! The newest version of an installed adapter, and how two versions compare.

use std::cell::OnceCell;
use std::cmp::Ordering;

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;

use super::command::{Binary, Install, is_npm_name, is_npm_version, uvx_spec};
use super::fetch_registry;
use super::install::Fetch;
use super::registry::{Agent, Registry};

/// Where npm says which version of a package is its latest.
pub const NPM_REGISTRY_URL: &str = "https://registry.npmjs.org";

pub(crate) struct Latest<'a> {
    fetch: &'a dyn Fetch,
    registry: OnceCell<Result<Registry, String>>,
}

#[derive(Deserialize)]
struct NpmLatest {
    version: String,
}

impl<'a> Latest<'a> {
    pub(crate) fn new(fetch: &'a dyn Fetch) -> Self {
        Self {
            fetch,
            registry: OnceCell::new(),
        }
    }

    pub(crate) fn version(&self, id: &str, install: &Install) -> Result<String> {
        match install {
            Install::Npx(package) => {
                let name = package
                    .name
                    .as_deref()
                    .context("the npx command's package cannot be read")?;
                self.npm(name)
            }
            Install::Uvx(package) => {
                let name = package
                    .name
                    .as_deref()
                    .context("the uvx command's package cannot be read")?;
                self.uvx(name)
            }
            Install::Binary(binary) => Ok(self.binary(binary)?.version.clone()),
            Install::Own(own) => match &own.npm {
                Some(name) => self.npm(name),
                None => Ok(self.listed(id)?.version.clone()),
            },
        }
    }

    pub(crate) fn binary(&self, binary: &Binary) -> Result<&Agent> {
        self.listed(&binary.id)
    }

    fn registry(&self) -> Result<&Registry> {
        self.registry
            .get_or_init(|| fetch_registry(self.fetch).map_err(|error| format!("{error:#}")))
            .as_ref()
            .map_err(|error| anyhow!("{error}"))
    }

    fn listed(&self, id: &str) -> Result<&Agent> {
        self.registry()?
            .agents
            .iter()
            .find(|agent| agent.id == id)
            .with_context(|| format!("the registry has no agent {id:?}"))
    }

    fn npm(&self, name: &str) -> Result<String> {
        if !is_npm_name(name) {
            bail!("{name:?} is not an npm package name");
        }
        let url = format!("{NPM_REGISTRY_URL}/{name}/latest");
        let bytes = self
            .fetch
            .get(&url)
            .with_context(|| format!("asking npm for {name}"))?;
        let latest: NpmLatest = serde_json::from_slice(&bytes)
            .with_context(|| format!("npm's answer for {name} is not the shape expected"))?;
        if !is_npm_version(&latest.version) {
            bail!("npm's latest {name} is {:?}, not a version", latest.version);
        }
        Ok(latest.version)
    }

    fn uvx(&self, name: &str) -> Result<String> {
        self.registry()?
            .agents
            .iter()
            .filter_map(|agent| uvx_spec(&agent.distribution.uvx.as_ref()?.package))
            .find_map(|(listed, pin)| pin.filter(|_| listed == name))
            .map(|(_, version)| version)
            .with_context(|| format!("the registry pins no uvx package {name:?}"))
    }
}

/// `None` when the two are not versions of one scheme.
pub(crate) fn compare(a: &str, b: &str) -> Option<Ordering> {
    let (a, b) = (a.trim_start_matches('v'), b.trim_start_matches('v'));
    if a == b {
        return Some(Ordering::Equal);
    }
    if let (Ok(a), Ok(b)) = (semver::Version::parse(a), semver::Version::parse(b)) {
        return Some(a.cmp_precedence(&b));
    }
    Some(numbers(a)?.cmp(&numbers(b)?))
}

/// Dotted numbers semver refuses, as a date with leading zeros; trailing zeros are dropped.
fn numbers(version: &str) -> Option<Vec<u64>> {
    let mut read: Vec<u64> = version
        .split('.')
        .map(|part| part.parse().ok())
        .collect::<Option<_>>()?;
    while read.last() == Some(&0) {
        read.pop();
    }
    Some(read)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compare_by_number_and_unlike_ones_do_not() {
        assert_eq!(compare("0.9.4", "0.10.0"), Some(Ordering::Less));
        assert_eq!(compare("v1.0.0", "1.0.0"), Some(Ordering::Equal));
        assert_eq!(compare("1.0.0-rc.1", "1.0.0"), Some(Ordering::Less));
        assert_eq!(compare("2026.09.30", "2026.10.01"), Some(Ordering::Less));
        assert_eq!(compare("1.0", "1.0.0"), Some(Ordering::Equal));
        assert_eq!(compare("nightly", "1.0.0"), None);
        assert_eq!(compare("", "1.0.0"), None);
    }
}
