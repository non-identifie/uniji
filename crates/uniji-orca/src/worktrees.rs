//! A new session in a new worktree of the repository holding its folder.
//! The Orca backend page § Worktrees

use std::path::{Component, Path};

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;

use crate::files::browse;
use crate::fork::answer_lost;
use crate::hub::{Hub, failure};
use crate::link::LinkError;

#[derive(Debug)]
pub(crate) struct Made {
    pub(crate) path: String,
}

impl Made {
    pub(crate) fn left_behind(self, mut refused: RpcError) -> RpcError {
        refused.message = format!(
            "{} The worktree at {} was made and is left for Orca to manage.",
            refused.message, self.path
        );
        in_detail(refused)
    }
}

impl Hub {
    pub(crate) async fn cut_worktree(&self, cwd: &Path, agent: &str) -> Result<Made, RpcError> {
        let shown = cwd.display();
        let unknown = || {
            let message = format!("Orca knows no repository holding {shown}: add it in Orca");
            RpcError::worktree_failed(&shown, message, None)
        };
        let no_repository =
            || RpcError::not_a_repository(&shown, format!("{shown} is in no git repository"));
        // The host follows a symlink before it climbs, so `..` cannot be resolved here.
        if cwd.components().any(|part| part == Component::ParentDir) {
            return Err(unknown());
        }
        let known = self
            .workspaces()
            .await
            .map_err(|error| undiscovered(cwd, &error.message))?;
        let (holding, depth) = known.holding(cwd).ok_or_else(unknown)?;
        if holding.starts_with("folder:") {
            return Err(no_repository());
        }
        self.refuse_unlisted_checkout(cwd, depth).await?;
        let checkout = self
            .asked(
                cwd,
                "worktree.show",
                &json!({"worktree": format!("id:{holding}")}),
            )
            .await?;
        let checkout = &checkout["worktree"];
        let repo_id = checkout["repoId"].as_str().ok_or_else(unknown)?;
        let repos = self.asked(cwd, "repo.list", &json!({})).await?;
        let repo = repos["repos"]
            .as_array()
            .and_then(|repos| repos.iter().find(|repo| repo["id"] == repo_id))
            .ok_or_else(unknown)?;
        if repo["kind"] == "folder" {
            return Err(no_repository());
        }
        // Orca leaves `head` empty when it could not read the checkout.
        let head = checkout["head"]
            .as_str()
            .filter(|head| !head.is_empty())
            .ok_or_else(|| {
                let message = format!("Orca could not read the checkout holding {shown}");
                RpcError::worktree_failed(&shown, message, None)
            })?;
        // An unborn branch's head is all zeros.
        if head.bytes().all(|digit| digit == b'0') {
            let message = format!("{shown} is in a repository with no commit");
            return Err(RpcError::no_commits(&shown, message));
        }
        let branch = checkout["branch"].as_str().filter(|name| !name.is_empty());
        self.make_worktree(cwd, repo_id, branch.unwrap_or(head), agent)
            .await
    }

    /// `worktree.ps` leaves out worktrees Orca's sidebar hides, so a checkout nearer to `cwd`
    /// than the listed one would be passed over.
    async fn refuse_unlisted_checkout(&self, cwd: &Path, depth: usize) -> Result<(), RpcError> {
        for folder in cwd.ancestors().take(depth) {
            let listed = browse(&self.link, &folder.to_string_lossy(), true)
                .await
                .map_err(|error| undiscovered(cwd, &error.to_string()))?;
            if listed["isGitRepo"] == true {
                let message = format!(
                    "{} is a checkout Orca does not list: add it in Orca",
                    folder.display()
                );
                return Err(RpcError::worktree_failed(cwd.display(), message, None));
            }
        }
        Ok(())
    }

    /// Orca opens a terminal in a worktree made for no agent, ahead of the chat started there.
    async fn make_worktree(
        &self,
        cwd: &Path,
        repo_id: &str,
        base: &str,
        agent: &str,
    ) -> Result<Made, RpcError> {
        let name = uniji_server::worktree::new_branch();
        let params = json!({"repo": format!("id:{repo_id}"), "name": name, "baseBranch": base,
            "createdWithAgent": agent});
        let made = self
            .link
            .request("worktree.create", &params)
            .await
            .map_err(|error| uncut(cwd, &name, &error))?;
        let path = made["worktree"]["path"]
            .as_str()
            .ok_or_else(|| failure("Orca made a worktree without naming it"))?;
        Ok(Made {
            path: path.to_string(),
        })
    }

    async fn asked(&self, cwd: &Path, method: &str, params: &Value) -> Result<Value, RpcError> {
        self.link
            .request(method, params)
            .await
            .map_err(|error| undiscovered(cwd, &error.to_string()))
    }
}

fn uncut(cwd: &Path, name: &str, error: &LinkError) -> RpcError {
    let said = match error {
        LinkError::Connect(_) => return failure(error),
        LinkError::Refused(refused) => refused.message.clone(),
        LinkError::TimedOut(..) => error.to_string(),
    };
    let message = if answer_lost(error) {
        format!(
            "Orca did not answer: it may still have made the worktree {name}, which is left \
             for Orca to manage"
        )
    } else {
        format!("Orca could not make a worktree: {said}")
    };
    in_detail(RpcError::worktree_failed(cwd.display(), message, None))
}

fn undiscovered(cwd: &Path, said: &str) -> RpcError {
    let message = format!("Orca could not say what holds {}: {said}", cwd.display());
    in_detail(RpcError::worktree_failed(cwd.display(), message, None))
}

/// The app words a refusal itself and shows only its `detail` beside that.
fn in_detail(refused: RpcError) -> RpcError {
    let message = refused.message.clone();
    refused.with_member("detail", message)
}
