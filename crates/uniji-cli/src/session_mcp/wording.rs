//! What the session tools say to an agent.

pub(super) const SESSION_INSTRUCTIONS: &str = "attach_file hands the person a file to open: use \
    it, not just a path. request_attention: last call of a turn that waits on them. \
    archive_session: only when asked. The rest work with other sessions. `uniji docs` prints the \
    CLI.";

pub(super) const ARCHIVE: &str = "Archive this session when the current turn ends. Call it \
    last, and only when the person asked. A cancelled or failed turn, or a new prompt, keeps \
    the session. A refusal or a check comes back as the result: act on it, then call again \
    with a `note`.";

pub(super) const CLOSE: &str = "Stop another session's agent and any running turn. The session \
    stays listed, and its next prompt starts the agent again. Call it when the person asks, or \
    when a session this one started has finished its work.";

pub(super) const REQUEST_ATTENTION: &str = "Tell the person this session is waiting on them. \
    Call it as the last tool call of a turn that ends on something only they can do (a review, \
    a merge, a command, an open question), once checks have settled, then end with the message \
    saying what they need to do. Do not call it in a live back-and-forth, for a choice the \
    question tool asks, or for a question their newest message answered. A later tool call in \
    the turn clears it, though a running watcher may continue. The next turn clears it too, so \
    call it again if it still holds.";

pub(super) const RENAME: &str = "Title this session in a few words saying what it is about, \
    replacing any title. With no title, one is generated, which leaves a person's in place. \
    Answers the title kept.";

pub(super) const FORK: &str = "Start a new session from this session's history and answer its \
    id. Call it only when the person asked for a fork.";

pub(super) const START: &str = "Start a new session, with this one as its parent, and answer \
    its id. Call it when the person asks for work in another session or on another agent. It \
    runs under its agent's own settings, not this session's.";

pub(super) const WAIT: &str = "Wait for another session's turn to end, and answer how it ended. \
    Call it again if the timeout passed.";

pub(super) const READ_REPLY: &str = "Read another session's last reply. While a turn runs, it \
    says whether this is the reply so far or the previous turn's.";

pub(super) const LIST: &str = "List the daemon's sessions: id, agent, state, title, cwd, and \
    parent, the session that started it. Call it to find a session's id. At most 100, not \
    asleep first, then latest; `left_out` counts the rest: pass `cwd`, or run `uniji session \
    list` (`--archived --limit N`).";

pub(super) const SEND: &str = "Send another session its next prompt, without waiting for its \
    reply. Call it when the person asks, or to answer a message from another session, which \
    names its id. It runs under that session's own settings, and a long exchange with no person \
    writing is refused.";

pub(super) const ATTACH: &str = "Hand the person a file you made or found, such as a video, a \
    screenshot or a PDF: it joins this turn's media and stays with the session. Call it when \
    the file is something to look at; a path in text is not attached.";

pub(super) const NOTICE_COMING: &str = "A message arrives here when its turn ends: do not wait for it or \
    poll it, and end your turn once nothing else is left to do.";

pub(super) const ATTENTION_REQUESTED: &str = "The person is notified. End the turn now with the message saying \
    what they need to do. Give your pick on any choice.";
