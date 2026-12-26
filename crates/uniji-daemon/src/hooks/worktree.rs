//! `PostWorktreeCreate`, which runs in a worktree the daemon made before an agent starts there.

use std::path::Path;

use uniji_config::{HookEvent, PostWorktreeCreateInput, RaisedEnvelope};

use super::command::Failure;
use super::contributed::Step;
use super::{Hooks, Objected, fed};
use crate::worktree::ManagedWorktree;

impl Hooks {
    /// Runs every `PostWorktreeCreate` hook in order, in the tree, stopping at the
    /// first that refuses it.
    ///
    /// # Errors
    ///
    /// Which hook refused the tree, and why.
    pub(crate) async fn worktree_made(
        &self,
        agent: &str,
        worktree: &ManagedWorktree,
        recreated: bool,
    ) -> Result<(), String> {
        let event = HookEvent::PostWorktreeCreate;
        let hooks = self.steps(event);
        if hooks.is_empty() {
            return Ok(());
        }
        let path = worktree.path.to_string_lossy().into_owned();
        let asked = PostWorktreeCreateInput {
            envelope: RaisedEnvelope {
                agent: agent.to_owned(),
                cwd: Some(path.clone()),
                ..RaisedEnvelope::default()
            },
            path,
            branch: crate::worktree::checked_out_branch(&worktree.path).await,
            main_checkout: worktree.main_checkout.to_string_lossy().into_owned(),
            recreated,
        };
        let input = fed(event, &asked).map_err(|error| error.to_string())?;
        let cwd: &Path = &worktree.path;
        let failed = |step: &Step<'_>, failure: &Failure| {
            let hook = step.spelling();
            tracing::warn!(%event, hook, path = %cwd.display(), "a hook {failure}");
        };
        let objected = self
            .guarded(event, &hooks, &input, || Some(cwd), failed)
            .await;
        let Some((step, objected)) = objected else {
            return Ok(());
        };
        let spelled = step.spelling();
        Err(match objected {
            Objected::Denied(reason) | Objected::Check(reason) => {
                format!("the {event} hook `{spelled}` refused it: {reason}")
            }
            Objected::Failed(failure) => format!("the {event} hook `{spelled}` {failure}"),
        })
    }
}
