# The tools an agent gets

The daemon hands every session it runs a small MCP (Model Context Protocol) server named
`uniji`. Through it an agent can manage its own session, hand you a file, tell you it is
waiting on you, and work with the daemon's other sessions, whichever agent runs them:
Claude Code can start a Codex session, wait for it and read its reply.

Nothing has to be installed in the agent. The server is on by default, and reaches a
session each time the daemon starts or resumes its agent.

## The tools

| Tool | What the agent does with it |
| --- | --- |
| `attach_file` | Puts a file it made or found in the turn, for you to open; an HTML page runs its script, with no network |
| `request_attention` | Marks the session as waiting on you, with a one-line reason and, optionally, details in Markdown; the agent is told when you dismissed that reason |
| `rename_session` | Titles its session; with no title, has one generated, which leaves a title of yours alone |
| `archive_session` | Archives its session when the turn ends, or another one at once |
| `fork_session` | Starts a session from its own history |
| `start_session` | Starts a session: agent, directory, worktree, model, effort, mode, first prompt, whether to be told when it finishes, and experimentally a later time |
| `list_sessions` | Lists the daemon's sessions |
| `get_session` | Reads one session's details, its own included: state, last error, model and other settings, context usage, git checkout, parent, background work |
| `configure_session` | Changes the model, effort, mode or another option of a session, its own included, while a turn runs too |
| `send_message` | Sends another session its next prompt, naming the sender |
| `wait_session` | Waits for another session's turn to end, or for it to need you |
| `read_reply` | Reads another session's last reply, or its last turns: prompts, replies and tool calls |
| `close_session` | Stops another session's agent; the session stays listed |

Their descriptions tell the agent to archive or fork only when you asked for it. The same
actions are there for scripts as `uniji session` verbs, which `uniji docs` prints.

## What to ask for

You ask in your own words, and the agent picks the tools. A few requests to try:

**A second opinion from another agent.** In a Claude Code session:

> Start a Codex session in read-only mode to review this branch against main. Wait for it,
> then tell me which of its findings you agree with.

The agent calls `start_session`, `wait_session` and `read_reply`, and Codex never sees the
conversation that produced the code.

**Work set aside without losing your place.**

> The flaky login test is a separate problem. Start a session in a new worktree to fix it,
> and carry on here.

The new session has its own branch and directory, and you open it from the session list
when you want to.

**Several tasks at once.**

> Start one session per package to move it to the new logger, each in its own worktree.
> Tell me when they are all done, and which ones need me.

The agent asks to be notified by each one (`notify_on_finish`), ends its turn, and is woken by a
message as each finishes.

**A result you can look at.**

> Record the new onboarding in the simulator and attach the video.

`attach_file` puts the recording in the turn, where a path in the reply would leave you to
find it.

**A long run that calls you back.**

> Get the test suite green, then ask for my attention when the branch is ready to review.

The session is marked as waiting on you, with the reason, so it stands out among the ones
still working.

**A tidy list.**

> Rename this session after what we ended up doing, then archive it.

## What they can reach

**These tools act on every session the daemon holds, not only the ones the agent started.**
An agent can read another session's turns, send it a prompt, change its model and other
options, stop it or archive it. A message runs under the receiving session's own settings, so it
can ask an agent with wider permissions to act. When an agent starts or messages a session in a
mode that asks for your approval less than its own does, or puts one in such a mode, its own
session included, the daemon asks you first. The daemon refuses a long exchange between agents in which no person
writes. Whether an agent asks you before calling a tool is that agent's own permission
setting.

## What they cost

Tool definitions take up context. What the `uniji` server adds to a request:

| Agent | Tokens |
| --- | --- |
| Codex | 61 |
| Claude Code, with tool search | 280 |
| Claude Code, with tool search off | 2,843 |

Codex and Claude Code's tool search load a tool's full definition only when the agent
reaches for it, which adds that tool's share then. An agent that loads every definition up
front pays something near the last row on each request, mostly at the
cached-input price.

*Measured 2026-12-28 on macOS, as the difference in reported input tokens with and without
the server on a one-line prompt: Claude Code 2.1.358 with Claude Opus 5.5, and Codex CLI
0.180.0 with its default model. Other models count tokens differently.*

A result costs tokens too. `list_sessions` answers at most 100 sessions, about 200 characters
each, and says how many it left out. An agent reaches those by naming a directory, or with
`uniji session list`, which takes `--archived --limit <N>` for archived ones. `read_reply`
answers at most 50,000 characters, the newest, and says how many it cut.

## Turning them off

In `~/.config/uniji/config.toml`, then restart the daemon:

```toml
[tools.uniji]
off = true
```

No session is handed the server after that, and the daemon refuses calls from an agent that
still holds it.
