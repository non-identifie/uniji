# Fork

`session/fork` makes a new session from an existing one, holding the source
session up to now or up to before one of its prompts. The source session is
never changed. What the fork carries of its source differs between agents,
so a session says which kinds it serves
([Which sessions can fork](#which-sessions-can-fork)).

**`session/fork` is ACP's unstable method, extended**.
The request takes the shape of ACP's
[session fork RFD](https://agentclientprotocol.com/rfds/session-fork), with
Uniji's `messageId`, `prompt`, `history` and `sideChat` in one object under
`_meta["sh.uniji/sessionFork"]`. ACP forks at an earlier position
through an unstable [session cursor](https://agentclientprotocol.com/protocol/v2/draft/prompt-lifecycle#session-cursors-unstable)
the server announces ([rewind.md](./rewind.md#cursors)); Uniji takes one, and
still takes a prompt's `messageId` until every server announces cursors. Should
ACP stabilise either, ACP's logic wins.

## `session/fork`

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "session/fork",
  "params": {
    "sessionId": "sess_123",
    "configOptions": [{"configId": "model", "type": "id", "value": "fast"}],
    "_meta": {"sh.uniji/sessionFork": {
      "messageId": "msg_7",
      "prompt": [{"type": "text", "text": "Try it with a queue"}],
      "history": "verbatim"
    }}
  }
}
```

```json
{ "jsonrpc": "2.0", "id": 1, "result": {
  "sessionId": "sess_456",
  "configOptions": [{"configId": "model", "type": "select", "...": "..."}],
  "_meta": {"sh.uniji/sessionFork": {"history": "verbatim"}}
} }
```

| `session/fork` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The source session. ACP's |
| `cursorId` | params | string | `null`: the fork holds everything up to now | a cursor whose `capabilities.fork` is set | ACP's draft: the fork holds the session up to this [cursor](./rewind.md#cursors) |
| `cwd` | params | string | where the source runs | as on `session/new` | Where the fork runs, checked as `session/new` checks one ([session-setup.md](./session-setup.md#creating-a-session)). ACP's, which ACP requires as `session/load` does ([D1](./departures.md#d1)) |
| `configOptions` | params | array of `InitialSessionConfigOption` | the source's values | only with `capabilities.session.options` | ACP's [starting values](./session-config-options.md#starting-values): the values the fork starts with, over those it takes from its source, in effect before its first prompt. Refused as ACP refuses them, with nothing forked; a value the agent does not take leaves its option as it was, and the fork is made all the same |
| `additionalDirectories` | params | array of strings | the source's roots | as on `session/new` | ACP's. Replaces the source's roots, where ACP's omitted list activates none ([session-setup.md](./session-setup.md#mcp-servers-and-directories)) |
| `mcpServers` | params | array of `McpServer` | the source's servers | as on `session/new` | ACP's. Replaces the source's servers |
| `systemPrompt` | params | `SystemPrompt` | the source's | as on `session/new` | ACP's: instructions for the fork's agent ([session-setup.md](./session-setup.md#a-system-prompt)) |
| `_meta["sh.uniji/sessionFork"]` | params | object | every member absent | | Below |
| `sessionId` | result | string | required | | The new session's id, once it exists |
| `configOptions` | result | array of `SessionConfigOption` | `[]` | | ACP's: the options the fork declares and their values |
| `availableCommands` | result | array of `AvailableCommand` | `[]` | | ACP's: the commands the fork offers |
| `_meta["sh.uniji/sessionFork"]` | result | object | required | | Below |

| `sh.uniji/sessionFork` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `messageId` | params | string | absent: the fork holds everything up to now | the `messageId` of a `user_message` entry in the source's transcript | The fork holds the session up to before that prompt, as [`_sh.uniji/session/rewind`](./rewind.md) means it |
| `prompt` | params | array of `ContentBlock` | absent: no first turn | as on `session/prompt`; an empty array reads as absent | The fork's first prompt. A `context` fork requires it |
| `history` | params | `"verbatim"`, `"summary"`, `"context"` | the server's choice | | The [kind of history](#history-kinds) the client prefers |
| `sideChat` | params | `{messageId?, selection?}` | absent: an ordinary fork | only where [`capabilities.fork.sideChat`](#which-sessions-can-fork) is `true`; requires `prompt` | Makes the fork a [side chat](#side-chats) |
| `history` | result | `"verbatim"`, `"summary"`, `"context"` | required | | The kind of history the fork carries |

- The fork is a session like any other. Creating it publishes what a
  `session/new` publishes, `_sh.uniji/session/changed` on the `sessions` topic,
  and it appears in `session/list`.
- The fork's `origin` is its source, of kind `forked`, or `side_chat` for a
  [side chat](#side-chats), and it starts under it, as
  its `parent` ([session-state.md](./session-state.md#origin)). A server whose
  agent keeps no source omits both. A `forked` origin's `throughMessageId` names the last
  message the fork inherited, where the server knows it.
- The source session's transcript and row are unchanged by the fork.
- A fork starts with no background work, as ACP has it: calls and terminals
  copied into its history are not live.
- With `prompt`, the fork's first turn starts on it, as a `session/prompt`
  would. Its `messageId` is not in the result; a client reads it off the
  fork's transcript.
- An unknown source session is refused with `RESOURCE_NOT_FOUND` (-32002).
- A `cwd`, a `systemPrompt`, servers or roots `session/new` would refuse are
  refused as it refuses them, with the same reason: `cwdUnavailable`,
  `systemPromptUnsupported`, `mcpServerUnsupported`, `mcpServerNameTaken` or
  `additionalDirectoriesUnsupported`. A `prompt` `session/prompt` would refuse
  is refused as it refuses it, a link to an upload the server no longer holds
  with reason `uploadGone`.
- A `cursorId` the server did not issue is refused with `INVALID_PARAMS`
  (-32602), and no session is made. So is a request naming both a `cursorId` and
  a `messageId`. Absent and `null` fork as if it were not sent.
- A `messageId` that names no prompt in the source's transcript, or a point
  the agent cannot cut at, is refused with `INVALID_PARAMS` (-32602), reason
  `noForkPoint`, and no session is made.
- An agent that fails to fork is `AGENT_UNAVAILABLE` (-31004), and no session
  is made: reason `notConfigured` when the server no longer declares the
  source's agent, `cannotRun` when it cannot start, `hooksNotLoaded` when it
  would run none of the hooks the server holds its tool calls to, `unreachable` when
  it did not answer, and `agentFailed` when it refused.
- A refused fork makes no session and publishes nothing, except one whose
  `prompt` a check on the server denies: the fork is made by then and stays,
  without the prompt, and the refusal has reason `promptDenied`.

### Side chats

A side chat is a question asked beside a session: its agent holds the source's
history, and **its own transcript starts empty**, at its `prompt`. `sideChat` asks
for one.

| `sideChat` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `messageId` | string | absent: asked about the session up to now | the `messageId` of a message in the source's transcript, a person's or the agent's | The message asked about. The agent holds the source through that message's turn, the turn included, one [still running](#side-chats) as text |
| `selection` | string | absent: nothing is quoted | a blank one reads as absent | The text selected in the source. The server quotes it to the agent ahead of the first prompt |

- No entry of the source is in the side chat's transcript, whichever kind of history
  its agent was given, and a server that restarts still shows none.
- The `selection` is not in the prompt's entry. It is kept in the side chat's
  [`origin`](./session-state.md#origin), with the `messageId`.
- **A side chat is taken while a turn runs**, asked about now or about a message of that
  turn, and it neither steers, queues nor stops anything in the source. A server whose agent
  cannot fork an unfinished turn MUST fork after the last finished one, and send the agent the
  running turn so far as text ahead of the first prompt, before a `selection`. It MAY cut that
  text to its end. The text is in no entry of the side chat's transcript. With no finished turn
  to fork after, the side chat is a new session that runs where the source does with its
  options, its model among them, and is sent the same text.
- A side chat starts in the agent's lowest-risk mode, a read-only one where it offers
  one, rather than in its source's, since the two share a directory. The request's
  `configOptions` are set after, so one that names a mode wins. A server MUST NOT send
  the prompt of a side chat whose agent refused that lowest-risk mode: it refuses the fork with
  `AGENT_UNAVAILABLE` (-31004), reason `agentFailed`, and keeps no session.
- It is a session like any other in what follows: it is listed, prompted and followed,
  and its permission requests reach clients.
- A server MAY tie it to its source, which it then follows into the archive, out of it and into
  deletion until it is detached ([session-setup.md](./session-setup.md#detaching-a-side-chat)).
- A side chat without a `prompt`, or from a session that does not serve one, is refused
  with `INVALID_PARAMS` (-32602), reason `forkUnsupported`.
- `sideChat` beside `sh.uniji/sessionFork`'s own `messageId` or a `cursorId`, which
  name a prompt to cut before, is refused with `INVALID_PARAMS` (-32602).
- A `sideChat.messageId` that names no message in the source, or a side chat to be cut after
  a finished turn the agent cannot cut after, is refused as `noForkPoint`.

### History kinds

| Kind | The fork carries |
| --- | --- |
| `verbatim` | The source's transcript, copied |
| `summary` | A summary of it, which the agent writes |
| `context` | The transcript as text, attached to the fork's first prompt |

A `context` fork first exists when its prompt is sent, which is why it needs
`prompt`.

- When a session lists several kinds, which one a fork carries is the
  server's, except that a fork without `prompt` never carries `context`.
- A server carries the kind the request's `history` names when the session
  lists it and this fork can carry it. Otherwise it picks one as if `history`
  were absent: a preference refuses no fork. The result's `history` says which
  it carries, and a client reads it rather than assuming its preference held.
- A client MUST tolerate a kind it does not know.

## Which sessions can fork

A server that implements `session/fork` MUST declare ACP's
`capabilities.session.fork`, as `{}`, at `initialize`
([initialization.md](./initialization.md#the-servers-capabilities)), even
while none of its sessions grants a fork: one server runs several agents, and
whether a session's agent forks is known only once the session is bound. A
server that makes no fork, as a read-only one, declares none. The capability
grants no session a fork.

`capabilities.fork` ([session-state.md](./session-state.md#capabilities))
is `{"history": [...], "sideChat": true}`. `history` lists the kinds a fork of the
session can carry, and is never empty. `sideChat`, absent when `false`, says a fork
can be a [side chat](#side-chats). An absent or `null` `fork` means the session cannot
fork.

- A client MUST offer fork only on a session whose member is present, and a side
  chat only on one whose `sideChat` is `true`.
- A fork the session does not grant is refused with `INVALID_PARAMS`
  (-32602), reason `forkUnsupported`, with nothing sent to the agent. So is a fork without `prompt`
  from a session whose only kind is `context`.
- The member is absent while the session is unbound, as `steer` is, so an
  asleep session is forked only after a bind.
