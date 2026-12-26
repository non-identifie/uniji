//! Following a merge held behind an `Arc`, whose [`Merge::changed`] needs `&mut`.

use tokio::sync::watch;

use super::Merge;

/// [`Merge::changed`]'s signal, held apart from the merge.
#[derive(Debug, Clone)]
pub struct Changes(watch::Receiver<u64>);

impl Changes {
    /// Waits as [`Merge::changed`] does.
    pub async fn changed(&mut self) {
        wait(&mut self.0).await;
    }
}

impl Merge {
    /// The signal [`Self::changed`] waits on.
    pub fn changes(&self) -> Changes {
        Changes(self.changed.clone())
    }
}

pub(super) async fn wait(changed: &mut watch::Receiver<u64>) {
    // The sender outlives every reader task, which end only once every link
    // is down; nothing changes after that.
    if changed.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}
