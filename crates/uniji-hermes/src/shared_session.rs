//! One dashboard login for every translator of a machine: the access cookie in a private file,
//! since a dashboard admits ten password logins a minute from one address.

use std::fs::File;
use std::io::{Read as _, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::login::{Login, LoginError};

/// A file holding the access cookie translators of one dashboard share.
#[derive(Debug, Clone)]
pub struct SharedSession {
    path: PathBuf,
}

#[derive(Deserialize, Serialize)]
struct Kept {
    url: String,
    username: String,
    cookie: String,
}

impl SharedSession {
    /// The session shared through a file in `dir`, which must exist and be private, named for
    /// the dashboard `login` reaches.
    #[must_use]
    pub fn in_dir(dir: &Path, login: &Login) -> Self {
        let name: String = format!("{}-{}", login.url, login.username)
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        Self {
            path: dir.join(format!("session-{name}.json")),
        }
    }

    /// The cookie another translator left, unless it is `lapsed`; else a fresh login's, kept
    /// for the next. Translators starting together wait here, so one of them logs in.
    pub(crate) async fn cookie(
        &self,
        login: &Login,
        lapsed: Option<&str>,
    ) -> Result<String, LoginError> {
        let shared = self.clone();
        let (file, kept) = tokio::task::spawn_blocking(move || shared.locked())
            .await
            .map_err(|error| LoginError::Unreachable(error.into()))?
            .map_err(|error| LoginError::Unreachable(error.into()))?;
        let still_good = kept.filter(|kept| {
            kept.url == login.url
                && kept.username == login.username
                && lapsed != Some(kept.cookie.as_str())
        });
        if let Some(kept) = still_good {
            return Ok(kept.cookie);
        }
        let cookie = login.cookie().await?;
        let kept = Kept {
            url: login.url.clone(),
            username: login.username.clone(),
            cookie: cookie.clone(),
        };
        if let Err(error) = replace(file, &kept) {
            tracing::warn!("the dashboard login is not shared: {error}");
        }
        Ok(cookie)
    }

    /// The file, locked until it is dropped, and what it holds; anything unreadable is nothing.
    fn locked(&self) -> std::io::Result<(File, Option<Kept>)> {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&self.path)?;
        file.lock()?;
        let mut held = String::new();
        let kept = file
            .read_to_string(&mut held)
            .ok()
            .and_then(|_| serde_json::from_str(&held).ok());
        Ok((file, kept))
    }
}

fn replace(mut file: File, kept: &Kept) -> std::io::Result<()> {
    use std::io::Seek as _;
    file.set_len(0)?;
    file.rewind()?;
    file.write_all(&serde_json::to_vec(kept)?)
}

/// A hub's session with the dashboard, its login shared when there is a file to share it in.
pub(crate) struct SignedIn {
    shared: Option<SharedSession>,
    cookie: Mutex<Cookie>,
}

/// The access cookie in use, and the last one the dashboard stopped honouring.
#[derive(Default)]
struct Cookie {
    current: Option<String>,
    lapsed: Option<String>,
}

impl SignedIn {
    pub(crate) fn through(shared: Option<SharedSession>) -> Self {
        Self {
            shared,
            cookie: Mutex::default(),
        }
    }

    /// The access cookie, logging in for one when none is held.
    pub(crate) async fn cookie(&self, login: &Login) -> Result<String, LoginError> {
        let mut cookie = self.cookie.lock().await;
        if let Some(current) = cookie.current.clone() {
            return Ok(current);
        }
        let fresh = match &self.shared {
            Some(shared) => shared.cookie(login, cookie.lapsed.as_deref()).await?,
            None => login.cookie().await?,
        };
        Ok(cookie.current.insert(fresh).clone())
    }

    /// Drops `lapsed` unless a later login already replaced it.
    pub(crate) async fn forget(&self, lapsed: &str) {
        let mut cookie = self.cookie.lock().await;
        if cookie.current.as_deref() == Some(lapsed) {
            cookie.lapsed = cookie.current.take();
        }
    }

    /// A ticket for the gateway socket, logging in again once when the cookie has lapsed.
    pub(crate) async fn ticket(&self, login: &Login) -> Result<String, LoginError> {
        let current = self.cookie(login).await?;
        match login.ticket_with(&current).await {
            Err(LoginError::Unexpected(401 | 403)) => {
                self.forget(&current).await;
                login.ticket_with(&self.cookie(login).await?).await
            }
            answered => answered,
        }
    }
}
