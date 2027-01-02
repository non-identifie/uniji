//! `_sh.uniji/session/diff`: what a session's worktree changed since its base, or since its last
//! turn began. The protocol specification's *Session diff* page states the rules.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
use uniji_protocol::RpcError;
use uniji_protocol::session::{
    ChangedFile, ChangedFileStatus, Compared, ComparedKind, DiffComparison, HeldBack,
    SessionDiffRequest, SessionDiffResponse, SessionId,
};
use uniji_server::session_diff::{
    MAX_CHANGED_LINES, MAX_FILES, MAX_PATCH, MAX_PATCHES, is_lock_file,
};

use crate::checkpoint::{self, TempIndex, git, git_bytes, git_command};
use crate::path_turns::PathTurns;
use crate::session_home::holder_of;
use crate::state::SharedState;

/// The options both readings of a comparison take, so they agree whatever the person's settings.
const DIFF_TREE: &[&str] = &[
    "diff-tree",
    "-r",
    "-M",
    "-l1000",
    "--no-color",
    "--no-ext-diff",
    "--no-textconv",
    "--diff-algorithm=myers",
    "--ignore-submodules=none",
    "--submodule=short",
];

/// How long a reading may take, waiting its turn included: a client gives up at 30 seconds.
const DEADLINE: Duration = Duration::from_secs(30);

/// The readings under way, by repository: each hashes every changed file again.
static READING: PathTurns = PathTurns::new();

/// The longest piece of a line read at once.
const PIECE: u64 = 64 * 1024;

/// # Errors
///
/// When the session is unknown, its directory is gone, or git refuses a step.
pub(crate) async fn answer(
    params: SessionDiffRequest,
    state: &SharedState,
) -> Result<Value, RpcError> {
    let read = read(&params, state).await?;
    crate::ipc::encode_result(&read)
}

async fn read(
    params: &SessionDiffRequest,
    state: &SharedState,
) -> Result<SessionDiffResponse, RpcError> {
    let Some(cwd) = directory(state, &params.session_id).await? else {
        return Ok(SessionDiffResponse::default());
    };
    if let Err(error) = tokio::fs::read_dir(&cwd).await {
        return Err(RpcError::cwd_unavailable(
            cwd.display(),
            format!("{} cannot be read", cwd.display()),
            Some(&error.to_string()),
        ));
    }
    let Some(root) = repository_root(&cwd).await.map_err(unread)? else {
        return Ok(SessionDiffResponse::default());
    };
    let reading = async {
        let _turn = READING.take(&root).await;
        read_in(&root, params, state).await
    };
    tokio::time::timeout(DEADLINE, reading)
        .await
        .unwrap_or_else(|_| Err(format!("it took over {} seconds", DEADLINE.as_secs())))
        .map_err(unread)
}

async fn read_in(
    root: &Path,
    params: &SessionDiffRequest,
    state: &SharedState,
) -> Result<SessionDiffResponse, String> {
    let last_turn = last_turn(state, &params.session_id, root).await;
    let mut offers = vec![DiffComparison::Base];
    offers.extend(last_turn.is_some().then_some(DiffComparison::LastTurn));
    let point = match last_turn {
        Some(checkpoint) if params.comparison == Some(DiffComparison::LastTurn) => Point {
            compared: compared(ComparedKind::LastTurn, None, None),
            from: checkpoint,
        },
        _ => base(root).await?,
    };

    let scratch = checkpoint::scratch_dir(&state.sessions_dir);
    let index = TempIndex::apart(root, &scratch).await?;
    let to = checkpoint::tree_in(root, &index, &[]).await?;
    let revision = format!("{}-{to}", point.from);
    let mut answer = SessionDiffResponse::default();
    answer.offers = offers;
    answer.compared = Some(point.compared);
    answer.outdated = params.check.as_ref().map(|held| *held != revision);
    if params.check.is_none() {
        let diff = Diff {
            root,
            index: &index,
            from: &point.from,
            to: &to,
        };
        let changes = diff.changes().await?;
        let (wanted, truncated) = Wanted::of(&changes, params.path.as_deref());
        answer.files = Some(diff.files(&changes, &wanted).await?);
        answer.truncated = truncated;
    }
    answer.revision = Some(revision);
    answer.root = Some(root.to_path_buf());
    Ok(answer)
}

#[expect(clippy::needless_pass_by_value, reason = "taken by map_err")]
fn unread(error: String) -> RpcError {
    RpcError::internal_error(format!("reading the diff: {error}"))
}

/// Where a session works; a sub-agent works where its root does.
async fn directory(state: &SharedState, id: &SessionId) -> Result<Option<PathBuf>, RpcError> {
    let root = crate::subagent_sessions::root_of(state, id);
    let sessions = state.sessions.lock().await;
    sessions
        .get(root.as_ref().unwrap_or(id))
        .map(|entry| entry.cwd.clone())
        .ok_or_else(|| RpcError::unknown_session(id))
}

/// `None` where `cwd` is in no git worktree.
async fn repository_root(cwd: &Path) -> Result<Option<PathBuf>, String> {
    let asked = git_bytes(cwd, &["rev-parse", "--show-toplevel"], None, None).await;
    let mut root = match asked {
        Ok(root) => root,
        Err(said)
            if said.contains("not a git repository")
                || said.contains("must be run in a work tree") =>
        {
            return Ok(None);
        }
        Err(said) => return Err(said),
    };
    if root.last() == Some(&b'\n') {
        root.pop();
    }
    Ok((!root.is_empty()).then(|| PathBuf::from(OsStr::from_bytes(&root))))
}

/// What the files are compared with.
struct Point {
    compared: Compared,
    /// The commit or the tree they are read against.
    from: String,
}

fn compared(kind: ComparedKind, name: Option<String>, commit: Option<String>) -> Compared {
    Compared { kind, name, commit }
}

/// The checkpoint taken before the prompt that began the last turn, where the files are this
/// session's alone: a worktree the daemon made, that no other session works in.
async fn last_turn(state: &SharedState, id: &SessionId, root: &Path) -> Option<String> {
    let (worktree, transcript) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(id)?;
        let worktree = entry.worktree.as_ref()?.path.clone();
        (worktree, entry.transcript.clone())
    };
    let mut names = vec![worktree.clone()];
    names.extend(tokio::fs::canonicalize(&worktree).await.ok());
    if !names.iter().any(|name| name == root) {
        return None;
    }
    let shared = state.sessions.lock().await.iter().any(|(other, entry)| {
        let works_there = entry
            .cwd
            .as_deref()
            .is_some_and(|cwd| names.iter().any(|name| cwd.starts_with(name)));
        other != id && entry.archived_at.is_none() && works_there
    });
    if shared || holder_of(state, &names).is_some() {
        return None;
    }
    let message_id = {
        let transcript = transcript.lock().await;
        let at = (0..transcript.len()).rev().find(|&at| {
            transcript[at].body.is_prompt() && !crate::fork::steered(&transcript, at)
        })?;
        transcript[at].body.prompt_message_id()?.to_string()
    };
    checkpoint::find(&worktree, id, &message_id).await
}

/// Where `root`'s branch parted from the default one, or from its upstream when it is the default
/// one; its last commit when there is neither.
async fn base(root: &Path) -> Result<Point, String> {
    let head = git(
        root,
        &["rev-parse", "--verify", "--quiet", "HEAD^{commit}"],
        None,
    )
    .await
    .ok();
    let Some(head) = head else {
        let empty = git(root, &["hash-object", "-t", "tree", "--stdin"], None).await?;
        return Ok(Point {
            compared: compared(ComparedKind::Uncommitted, None, None),
            from: empty,
        });
    };
    Ok(match parting(root).await {
        Some((name, commit)) => Point {
            compared: compared(ComparedKind::Base, Some(name), Some(commit.clone())),
            from: commit,
        },
        None => Point {
            compared: compared(ComparedKind::Uncommitted, None, Some(head.clone())),
            from: head,
        },
    })
}

/// The branch `HEAD` is compared with, and the commit where they part.
async fn parting(root: &Path) -> Option<(String, String)> {
    let remote = "refs/remotes/origin/";
    let default = git(
        root,
        &["symbolic-ref", "--quiet", "refs/remotes/origin/HEAD"],
        None,
    )
    .await
    .ok()?
    .strip_prefix(remote)?
    .to_owned();
    if crate::worktree::checked_out_branch(root).await.as_ref() == Some(&default) {
        let branch = format!("refs/heads/{default}");
        let format = "--format=%(upstream) %(upstream:short)";
        let upstream = git(root, &["for-each-ref", format, &branch], None)
            .await
            .ok()?;
        let (full, short) = upstream.split_once(' ')?;
        return Some((short.to_owned(), merge_base(root, full).await?));
    }
    let local = merge_base(root, &format!("refs/heads/{default}")).await;
    let fetched = merge_base(root, &format!("{remote}{default}")).await;
    let commit = match (local, fetched) {
        (Some(local), Some(fetched)) => {
            let later = ["merge-base", "--is-ancestor", &fetched, &local];
            if git(root, &later, None).await.is_ok() {
                local
            } else {
                fetched
            }
        }
        (local, fetched) => local.or(fetched)?,
    };
    Some((default, commit))
}

async fn merge_base(root: &Path, name: &str) -> Option<String> {
    let commit = format!("{name}^{{commit}}");
    git(root, &["merge-base", "HEAD", &commit], None)
        .await
        .ok()?
        .lines()
        .next()
        .map(str::to_owned)
}

/// One entry of `git diff-tree --raw`.
struct Change {
    path: Vec<u8>,
    previous: Option<Vec<u8>>,
    /// The status letter, without a rename's score.
    status: u8,
    old: String,
    new: String,
    /// `None` for a binary file.
    lines: Option<(u64, u64)>,
}

impl Change {
    /// How many `diff --git` sections its patch takes: a change of type is a removal, then an
    /// addition.
    fn sections(&self) -> usize {
        if self.status == b'T' { 2 } else { 1 }
    }

    fn is_long(&self) -> bool {
        self.lines
            .is_some_and(|(added, removed)| added.saturating_add(removed) > MAX_CHANGED_LINES)
    }
}

/// Which changes an answer holds, and how much of each.
enum Wanted {
    First(usize),
    One(usize),
    None,
}

impl Wanted {
    /// What a request naming `path`, or none, is answered, and whether files are left out.
    fn of(changes: &[Change], path: Option<&str>) -> (Self, bool) {
        let Some(path) = path else {
            let sent = changes.len().min(MAX_FILES);
            return (Self::First(sent), sent < changes.len());
        };
        let at = changes
            .iter()
            .position(|change| String::from_utf8_lossy(&change.path) == path);
        (at.map_or(Self::None, Self::One), false)
    }

    fn range(&self) -> std::ops::Range<usize> {
        match self {
            Self::First(sent) => 0..*sent,
            Self::One(at) => *at..at + 1,
            Self::None => 0..0,
        }
    }
}

/// A patch as git wrote it, and its length as it is sent: a byte that is no UTF-8 becomes three.
#[derive(Default)]
struct Kept {
    bytes: Vec<u8>,
    length: usize,
}

/// One comparison of two trees.
struct Diff<'a> {
    root: &'a Path,
    index: &'a TempIndex,
    from: &'a str,
    to: &'a str,
}

impl Diff<'_> {
    async fn changes(&self) -> Result<Vec<Change>, String> {
        let mut args = DIFF_TREE.to_vec();
        args.extend([
            "--raw",
            "--no-abbrev",
            "--numstat",
            "-z",
            self.from,
            self.to,
        ]);
        let listed = git_bytes(self.root, &args, Some(self.index), None).await?;
        parsed(&listed).ok_or_else(|| "git listed the changes in an unknown form".to_owned())
    }

    async fn files(&self, changes: &[Change], wanted: &Wanted) -> Result<Vec<ChangedFile>, String> {
        let range = wanted.range();
        let sent = &changes[range.clone()];
        if sent.is_empty() {
            return Ok(Vec::new());
        }
        let (patches, sizes, generated) = tokio::try_join!(
            self.patches(changes, wanted),
            self.sizes(sent),
            self.generated(sent),
        )?;
        Ok(sent
            .iter()
            .zip(patches)
            .zip(sizes.into_iter().zip(generated))
            .map(|((change, patch), (size, generated))| {
                let status = match change.status {
                    b'A' => ChangedFileStatus::Added,
                    b'D' => ChangedFileStatus::Deleted,
                    b'R' => ChangedFileStatus::Renamed,
                    _ => ChangedFileStatus::Modified,
                };
                let mut file = ChangedFile::new(String::from_utf8_lossy(&change.path), status);
                file.previous_path = change
                    .previous
                    .as_deref()
                    .map(|path| String::from_utf8_lossy(path).into_owned());
                file.generated = generated;
                if let Some((added, removed)) = change.lines {
                    file.additions = Some(added);
                    file.deletions = Some(removed);
                    match patch {
                        Ok(patch) => file.patch = Some(patch),
                        Err(held) => file.held_back = Some(held),
                    }
                } else {
                    file.binary = true;
                    file.size = size;
                }
                file
            })
            .collect())
    }

    /// The patch of each wanted change, or why it is held back.
    async fn patches(
        &self,
        changes: &[Change],
        wanted: &Wanted,
    ) -> Result<Vec<Result<String, HeldBack>>, String> {
        let range = wanted.range();
        let alone = matches!(wanted, Wanted::One(_));
        let mut kept: Vec<Result<Kept, HeldBack>> = changes[range.clone()]
            .iter()
            .map(|change| {
                if change.is_long() && !alone {
                    Err(HeldBack::OnRequest)
                } else {
                    Ok(Kept::default())
                }
            })
            .collect();
        let owner: Vec<usize> = changes
            .iter()
            .enumerate()
            .flat_map(|(at, change)| std::iter::repeat_n(at, change.sections()))
            .collect();
        let last = owner.iter().rposition(|at| range.contains(at));

        let mut args = DIFF_TREE.to_vec();
        args.extend(["-p", "-U3", self.from, self.to]);
        let mut child = git_command(self.root, &args, Some(self.index))
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|error| format!("running git: {error}"))?;
        let stdout = child.stdout.take().ok_or("git has no output")?;
        let mut stdout = BufReader::new(stdout);

        let mut spent = 0;
        let mut section: Option<usize> = None;
        let (mut line_start, mut in_hunks) = (true, false);
        let mut piece = Vec::new();
        loop {
            piece.clear();
            let read = (&mut stdout)
                .take(PIECE)
                .read_until(b'\n', &mut piece)
                .await
                .map_err(|error| format!("reading from git: {error}"))?;
            if read == 0 {
                let status = child
                    .wait()
                    .await
                    .map_err(|error| format!("running git: {error}"))?;
                if !status.success() || section.map_or(0, |at| at + 1) != owner.len() {
                    return Err("git did not write every patch it listed".to_owned());
                }
                break;
            }
            if line_start && piece.starts_with(b"diff --git ") {
                if section >= last {
                    break;
                }
                section = Some(section.map_or(0, |at| at + 1));
                in_hunks = false;
            } else if line_start && piece.starts_with(b"@@ ") {
                in_hunks = true;
            }
            line_start = piece.ends_with(b"\n");
            let Some(at) = section.and_then(|section| owner.get(section)) else {
                continue;
            };
            if !in_hunks || !range.contains(at) {
                continue;
            }
            let slot = &mut kept[at - range.start];
            let Ok(patch) = slot else { continue };
            let limit = if alone { MAX_PATCHES } else { MAX_PATCH };
            let length = String::from_utf8_lossy(&piece).len();
            if patch.length + length > limit || spent + length > MAX_PATCHES {
                spent -= patch.length;
                *slot = Err(if alone {
                    HeldBack::Unavailable
                } else {
                    HeldBack::OnRequest
                });
            } else {
                spent += length;
                patch.length += length;
                patch.bytes.extend_from_slice(&piece);
            }
        }
        Ok(kept
            .into_iter()
            .map(|patch| patch.map(|kept| String::from_utf8_lossy(&kept.bytes).into_owned()))
            .collect())
    }

    /// The bytes of each binary change, a deleted one's as it was.
    async fn sizes(&self, changes: &[Change]) -> Result<Vec<Option<u64>>, String> {
        let object = |change: &Change| {
            let id = if change.status == b'D' {
                &change.old
            } else {
                &change.new
            };
            change.lines.is_none().then(|| id.clone())
        };
        let mut asked: Vec<String> = changes.iter().filter_map(object).collect();
        if asked.is_empty() {
            return Ok(vec![None; changes.len()]);
        }
        asked.push(String::new());
        let args = ["cat-file", "--batch-check=%(objectname) %(objectsize)"];
        let input = asked.join("\n");
        let answered =
            git_bytes(self.root, &args, Some(self.index), Some(input.as_bytes())).await?;
        let answered = String::from_utf8_lossy(&answered);
        let sizes: HashMap<&str, u64> = answered
            .lines()
            .filter_map(|line| line.split_once(' '))
            .filter_map(|(id, size)| Some((id, size.parse().ok()?)))
            .collect();
        Ok(changes
            .iter()
            .map(|change| sizes.get(object(change)?.as_str()).copied())
            .collect())
    }

    /// Whether a tool wrote each change's file: what `.gitattributes` says, else its name.
    async fn generated(&self, changes: &[Change]) -> Result<Vec<bool>, String> {
        let mut input = Vec::new();
        for change in changes {
            input.extend_from_slice(&change.path);
            input.push(0);
        }
        let args = ["check-attr", "-z", "--stdin", "linguist-generated"];
        let answered = git_bytes(self.root, &args, Some(self.index), Some(&input)).await?;
        let mut said = answered.split(|&byte| byte == 0).skip(2).step_by(3);
        Ok(changes
            .iter()
            .map(|change| match said.next() {
                Some(b"set" | b"true") => true,
                Some(b"unset" | b"false") => false,
                _ => is_lock_file(&String::from_utf8_lossy(&change.path)),
            })
            .collect())
    }
}

/// `git diff-tree --raw --numstat -z`: every raw entry, then every count, in the same order.
fn parsed(listed: &[u8]) -> Option<Vec<Change>> {
    let mut fields = listed.split(|&byte| byte == 0).peekable();
    let mut changes = Vec::new();
    while let Some(header) = fields.next_if(|field| field.starts_with(b":")) {
        let header = std::str::from_utf8(header).ok()?;
        let mut words = header.split(' ').skip(2);
        let (old, new) = (words.next()?, words.next()?);
        let status = *words.next()?.as_bytes().first()?;
        let first = fields.next()?.to_vec();
        let (path, previous) = if status == b'R' {
            (fields.next()?.to_vec(), Some(first))
        } else {
            (first, None)
        };
        changes.push(Change {
            path,
            previous,
            status,
            old: old.to_owned(),
            new: new.to_owned(),
            lines: None,
        });
    }
    for change in &mut changes {
        let mut counts = fields.next()?.splitn(3, |&byte| byte == b'\t');
        let mut count = || std::str::from_utf8(counts.next()?).ok();
        let (added, removed) = (count()?, count()?);
        let path = if change.previous.is_some() {
            fields.next()?;
            fields.next()?
        } else {
            counts.next()?
        };
        if path != change.path {
            return None;
        }
        change.lines = added.parse().ok().zip(removed.parse().ok());
    }
    Some(changes)
}
