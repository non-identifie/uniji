//! What the session tools say to an agent.

pub(super) const SESSION_INSTRUCTIONS: &str = "attach_file shows the user a file, an HTML page \
    included: use it, not just a path. request_attention: last call of a turn that waits on them. \
    archive_session: only when asked. The rest work with other sessions. `uniji docs` prints the \
    CLI.";

pub(super) const ARCHIVE: &str = "Archive this session when this turn ends. Call it last, and only when the user asked. \
    A cancelled or failed turn, or a new prompt, keeps the session. A refusal or a check \
    comes back as the result: act on it, then call again with a `note`.";

pub(super) const CLOSE: &str = "Stop another session's agent and any running turn. It stays listed, and its next prompt \
    restarts the agent. Call it when the user asks, or once a session this one started is \
    done.";

pub(super) const REQUEST_ATTENTION: &str = "Tell the user this session waits on them, as the \
    last tool call of a turn ending on something only they can do (a review, merge, command or \
    open question), once checks settle. Not in a live back-and-forth, for a choice the question \
    tool asks, or a question their newest message answered. A later tool call or turn clears it: \
    call again if it still holds. A watcher may run on. `reason` stands alone. Reword it \
    only for a new thing, never past a dismissal.";

pub(super) const RENAME: &str = "Title this session in a few words saying what it is about, \
    replacing any title. With no title, one is generated, which leaves the user's in place.";

pub(super) const FORK: &str = "Start a new session from this session's history and answer its \
    id. Call it only when the user asked for a fork.";

pub(super) const START: &str = "Start a new session, this one's child, and answer its id. Call it \
    when the user asks for work in another session or agent. It runs under its agent's \
    own settings, not this session's. A worktree is cut from the `HEAD` of the checkout at `cwd`.";

pub(super) const WAIT: &str = "Wait for another session's turn to end, and say how.";

pub(super) const READ_REPLY: &str = "Read another session's last reply or turns. Says when a turn still runs, or \
    the answer is cut.";

pub(super) const LIST: &str = "List the daemon's sessions: id, agent, state, title, cwd, \
    parent, origin, `this_session` on yours. At most 100, awake first, then latest; \
    `left_out` counts the rest: pass `cwd`, or run `uniji session list` (`--archived --limit N`).";

pub(super) const GET: &str = "Read one session's details: state, last error, settings such as model and effort, \
    context usage, git checkout, parent, and background work seen running.";

pub(super) const CONFIGURE: &str = "Change a session's model, effort, mode or other options, even mid-turn. Call it when the \
    user asks, or for a session this one started. A mode asking less than this session's \
    waits for the user.";

pub(super) const SEND: &str = "Send another session its next prompt, without waiting for its \
    reply. Call it when the user asks, or to answer a message from another session, which \
    names its id. It runs under that session's own settings.";

pub(super) const ATTACH: &str = "Hand the user a file you made or found, such as a video, PDF or HTML page: it joins \
    this turn's media, kept with the session. Call it for anything to look at. HTML runs its \
    script with no network, so inline what it loads.";

pub(super) const NOTICE_COMING: &str = "A message arrives here when its turn ends: do not wait for it or \
    poll it, and end your turn once nothing else is left to do.";

pub(super) const ATTENTION_REQUESTED: &str = "The user is notified. End the turn now with the message saying \
    what they need to do. Give your pick on any choice.";

pub(super) const ATTENTION_DISMISSED: &str = "The user put this request aside: nothing shows, \
    and it stays quiet until they write. End the turn now with the message saying what they need \
    to do.";
