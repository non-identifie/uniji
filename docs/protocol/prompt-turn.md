# Prompt turn

A **turn** is one exchange on a session: a prompt goes in, the agent works and
answers, and the turn ends. The Uniji protocol's `session/prompt` is ACP v2's
([Prompt Lifecycle](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle)):
it is answered with the inserted message's id as soon as the prompt reaches
the agent, everything the turn produces arrives afterwards as notifications,
and the turn ends with a stop reason. This page specifies what Uniji adds: a
queue in front of the agent, the turn as a unit a server counts and records,
and how its end reaches a Uniji client.

Before prompting, a client MUST have completed [initialization](./initialization.md)
and hold a session id from [session setup](./session-setup.md).

## Sending a prompt

`session/prompt` takes ACP v2's
[`PromptRequest`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#1-user-message),
with Uniji's session id in place of the agent's: a `prompt` of ACP v2
[content blocks](https://agentclientprotocol.com/protocol/v2/content). It
answers ACP's
[`PromptResponse`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#2-prompt-accepted),
`{messageId}`, once the prompt is inserted.

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "session/prompt",
  "params": {
    "sessionId": "sess_123",
    "prompt": [
      { "type": "text", "text": "Why does the parser reject this header?" },
      { "type": "image", "data": "UklGRh4AAABXRUJQ…", "mimeType": "image/webp" },
      { "type": "resource_link", "name": "trace.log", "uri": "uniji://upload/u7", "mimeType": "text/plain", "size": 4211 }
    ]
  }
}
```

```json
{ "jsonrpc": "2.0", "id": 1, "result": { "messageId": "msg_7" } }
```

| `session/prompt` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | a session active on the connection | |
| `prompt` | params | array of `ContentBlock` | required | at least one block; blocks the session's `promptCapabilities` grant; the [message size](./transports.md#message-size) | |
| `idempotencyKey` | params | string | absent: no retry is recognised | 1 to 255 characters | [Retrying a prompt](#retrying-a-prompt) |
| `_meta["sh.uniji/prompt"]` | params | object | every member absent | | Below |
| `messageId` | result | string | required | | The inserted `user_message` entry's |

| `sh.uniji/prompt` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `delivery` | `"steer"` | absent: queued behind a running turn | a value the server knows | [steering.md](./steering.md) |
| `sender` | `{sessionId}` | absent: a person's prompt | a session the server lists | [Taking a prompt](#taking-a-prompt) |

### Accepted, queued and inserted

A prompt a server does not refuse is in one of three states, in this order:

| State | From | What holds |
| --- | --- | --- |
| **Accepted** | The server has checked the prompt, bound the session if it had to, and takes the prompt | The session reads `running`. `session/prompt` is unanswered and nothing is recorded |
| **Queued** | Accepted while a turn runs, or behind another accepted prompt | As accepted, until the turn ahead of it ends ([Queueing](#queueing)). A [steer](./steering.md) waits for the running turn instead |
| **Inserted** | The server hands the prompt to the agent | The `user_message` entry is recorded, `session/prompt` is answered with its `messageId`, and the prompt's turn runs, or the turn a steer joined |

**Insertion is the hand-off.** A prompt is inserted when the server hands it
to the agent, which is also the moment it records the prompt's
`user_message` entry ([Where the prompt is recorded](#where-the-prompt-is-recorded)).
`messageId` is that entry's. A prompt that leaves before it is inserted is
answered `REQUEST_CANCELLED` (-32800), and no turn begins or ends for it.

### Queueing

A session runs one turn at a time, and a server holds the prompts that wait.

- A prompt accepted while a turn is running, including a turn the agent
  [started on its own](#a-turn-the-agent-starts-on-its-own), MUST be queued and
  handed to the agent after that turn ends, in the order the prompts were
  accepted. A [steer](./steering.md#delivery) is not queued: it joins the turn,
  or passes the queue when it misses it.
- A queued prompt is not inserted, so its `session/prompt` stays unanswered
  until it is handed over, and is then answered with its `messageId`.
- Nothing announces that a given prompt is queued. A client that has to know
  sends another request for the session behind it, such as `session/resume`:
  [requests are served in order](./transports.md#ordering) and a queued prompt
  holds none up, so that answer arriving while the prompt has none says the
  prompt is queued. A `running` state does not, since another client's prompt
  causes it too.
- A prompt discarded before it is inserted is answered `REQUEST_CANCELLED`
  (-32800) and records nothing. A client withdraws one with
  [`$/cancel_request`](./cancellation.md#withdrawing-a-queued-prompt), and a
  [`session/cancel`](./cancellation.md#which-turn-a-cancel-stops) sent while no
  turn runs withdraws the one accepted first. A
  [rewind that stops a turn](./rewind.md#a-running-turn), a
  [close](./session-setup.md) and the agent
  [going away](#an-agent-that-exits) each discard every
  one. A cancel that stops a turn discards none ([D2](./departures.md#d2)).
- A server does not limit how many prompts wait. A client that wants at most
  one follow-up holds it itself.

ACP v2 lets a prompt "start or contribute to" foreground work, leaving to the
agent whether a prompt sent while it runs joins that work. A Uniji server
lets one join only when the client asks for it, with
`_meta["sh.uniji/prompt"].delivery` set to `steer` ([steering.md](./steering.md)).
Any other mid-turn prompt waits for its own turn.

### Taking a prompt

- A server MUST refuse a prompt with `INVALID_PARAMS` (-32602), recording
  nothing, when `prompt` is empty, or when it carries a block the session's
  [`promptCapabilities`](./session-state.md#the-row) do not grant, reason
  `unsupportedContent`. A prompt over the server's size bound is refused with
  reason `tooLarge` (`what: "prompt"`), and a `resource_link` to an upload the
  server no longer holds with reason `uploadGone`. One a check on the server
  denies has reason `promptDenied`, with the check's own in `detail`. Which
  block needs which capability is ACP's rule; a session's own
  `promptCapabilities` is Uniji's member, typed as ACP v2's, because the
  agents behind one server accept different content.
- A client restricts what it sends to those capabilities, as ACP requires of
  it, and SHOULD say why it withholds a source.
- A client run inside another session MAY name it as `_meta["sh.uniji/prompt"].sender`,
  `{sessionId}`, so the prompt is recorded as a `session_message` from that session
  rather than a person's `user_message`
  ([transcript.md](./transcript.md#messages-from-another-session)). A sender
  that does not decode names none, and leaves `delivery` readable.
- A `resource_link` whose `uri` came from [`_sh.uniji/file/upload`](./files.md#uploading-a-file)
  reaches the agent as something it can open on its own host, never as that
  URI.
- A prompt whose text is `/name args` runs the agent's command `name`, as
  ACP's [slash commands](https://agentclientprotocol.com/protocol/v2/slash-commands#running-commands)
  do. A server passes it on as prompt text: a session's commands are the
  agent's, as ACP carries them.
- A server MUST answer `session/prompt` once the prompt is inserted, and MUST
  NOT answer it before. It MUST NOT hold the answer until the turn ends. The
  answer says the prompt was inserted, not that the agent has started or will
  succeed.
- From acceptance until the turn ends, the turn counts as running: the
  session's state is `running` (or `requires_action`), read where
  [session-state.md](./session-state.md#where-a-client-reads-it) says, and
  it can be [cancelled](./cancellation.md).
- A server MUST publish `_sh.uniji/session/changed` for the session when it
  accepts the prompt, and send a `state_update` with state `running` unless
  that is the state it last sent.
- A failure before insertion is an error answer, as in ACP. An unknown
  session is refused with `RESOURCE_NOT_FOUND` (-32002). A session whose agent
  cannot be reached is refused with `AGENT_UNAVAILABLE` (-31004), reason
  `unreachable`, or `agentFailed` when it answered with a failure, and nothing
  is recorded ([errors.md](./errors.md)). A session the agent will not let
  this connection drive is refused with `INVALID_PARAMS`, reason
  `sessionReadOnly`. A steer to a turn that takes no message is refused with
  reason `steeringUnsupported` ([steering.md](./steering.md#which-sessions-can-be-steered)).

### Skills

A skill is invoked by a `skill` content block, not by prompt text. The wire
carries ACP v2's unstable
[agent skills](https://agentclientprotocol.com/protocol/v2/draft/slash-commands#skills-unstable)
(`unstable_agent_skills`) as ACP defines them.

- A session's `availableCommands` (`session/new`, `_sh.uniji/session/open`,
  `session/resume`, `available_commands_update`) may hold
  `type: "skill"` entries beside `type: "command"` ones:
  `{type, name, description, path?}`. `path` is the absolute path of the file
  defining the skill, normally its `SKILL.md`, on the agent's host; omitted or
  `null` means it has none, as with a skill built into the agent or served by
  an MCP server.
- A client offers a skill entry for invocation, never as a `/name` command. It
  MUST ignore an entry whose `type` it does not know, and MUST NOT fail the
  frame or result carrying it.
- A prompt invokes a skill with `{"type": "skill", "name": "<entry name>"}`.
  A client reads two capabilities from the session's `promptCapabilities`
  before sending one:
  - `skill` (`session.prompt.skill` in ACP's naming): the prompt may hold
    **one** `skill` block, and it MUST be the **first** block.
  - `skill.inline` (`session.prompt.skill.inline`): the prompt may hold any
    number of `skill` blocks, at **any** position.
- A server MUST refuse a `skill` block the session does not grant, or one
  placed against the position rule, with `INVALID_PARAMS` (-32602), reason
  `unsupportedContent` and `kind` `skill` ([errors.md](./errors.md)).

### Prompting an asleep or lost session

A session with no agent behind it (state `_sh.uniji/asleep` or `_sh.uniji/lost`)
is bound to an agent before its prompt is inserted.

- A server MUST bind an agent session to the Uniji session first, resuming
  the agent's own session where it can.
- When the agent could not resume its own session, the fresh session holds
  none of the conversation the transcript shows. A server MUST say so: the
  session's next turn records an [`_sh.uniji/error`](./transcript.md#_shunijierror) with
  `code` `context_lost` right after its `user_message`, naming why. A client
  reads it as the point where the agent's memory starts over; the turn itself
  runs normally.
- When the bind had to recreate a working directory's deleted branch, the
  session's next turn records an `_sh.uniji/error` with `code` `worktree_recut` right
  after its `user_message` (and after any `context_lost`), naming the branch:
  commits made on the old branch are not on the new one.
- When the bind rebuilt a working directory but could not put back the
  changes it was archived with, the session's next turn records an
  `_sh.uniji/error` with `code` `worktree_unrestored` after any
  `worktree_recut`, naming why and where the changes are kept.
- A bind that fails is refused with `AGENT_UNAVAILABLE` (-31004): reason
  `notConfigured` when the server no longer declares the session's agent,
  `cannotRun` when it cannot start, and `hooksNotLoaded` when it would run none of
  the hooks the server holds its tool calls to. The prompt is not inserted and
  nothing is recorded.
- The prompt is checked against `promptCapabilities` after the bind, since an
  unbound session grants none until an agent is behind it.
- Two prompts racing to bind the same session MUST produce one binding.
- The bind publishes its own `_sh.uniji/session/changed` (and
  `config_option_update` when the agent declares options) ahead of the
  prompt's events.

### Retrying a prompt

A client that lost the answer to a prompt sends it again under the same
`idempotencyKey`. The key, its form, what each attempt is answered and how long
a key is recognised are ACP's
([Retrying a prompt](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt)).
Uniji adds:

- A [steer](./steering.md#delivery)'s key counts as any prompt's does, and an
  attempt is the same submission whatever `delivery` it names.
- A server MUST answer an attempt whose key it recognises with its prompt's
  answer, whatever else the attempt carries, and MUST NOT check it as a new
  prompt: an upload it links may be gone, and the server may be stopping.
- A keyed prompt stays accepted when the connection that sent it closes.
- A server MAY forget the key of a message a [rewind](./rewind.md) dropped.
- A server MUST forget the keys of a session it deletes.
- A key answered `AGENT_UNAVAILABLE` (-31004) with reason `unanswered` is
  unused, as after any error, though the agent may hold the message: a client
  MUST NOT send it again unprompted
  ([steering.md](./steering.md#when-a-steer-fails)).

> **Divergence.** A server whose agent keeps the conversation forgets every key
> when it restarts, and answers an error for a prompt its agent had taken when
> its connection there was lost first. A retry is then a new prompt.

### Where the prompt is recorded

The prompt becomes a `user_message` entry
([transcript.md](./transcript.md#messages-and-thoughts)), in the turn the agent
reads it in. Its `content` is the prompt's blocks, in order, each non-text
block stored and carried as a [`resource_link`](./transcript.md#media) block.
The entry stands for the user message ACP has the agent report under the
returned id; a server records it itself, since an agent may not echo it.

- A server MUST record the prompt when it is inserted, before answering
  `session/prompt`, so a client MAY retire its echo of the prompt on the
  answer. A queued prompt is therefore the first entry of the turn it opens,
  not of the turn it waited behind.
- A queued prompt is handed to the agent with every block it was accepted
  with.
- A server MUST NOT record a prompt it does not then run as a turn, or that no
  turn took as a steer.

> **Divergence.** A server whose agent runs a slash command only between
> turns refuses one sent mid-turn with `TURN_RUNNING` (-31020) rather than
> queueing it. For a prompt older than what
> its server retains, a reopened transcript records the user message the
> agent keeps, which can carry a line per linked file beside the prompt's
> text and drops its images.

## The notifications of a turn

```mermaid
sequenceDiagram
    participant C as client
    participant S as server
    participant A as agent
    C->>S: session/prompt {sessionId, prompt}
    S-->>C: _sh.uniji/session/changed {turnStartedAt, no state}
    S-->>C: session/update {state_update, state: running}
    S->>A: session/prompt
    S-->>C: session/update {user_message, sh.uniji/entry {id, op: add}}
    S-->>C: {messageId} (inserted)
    A-->>S: agent_message_chunk
    S-->>C: session/update {agent_message, sh.uniji/entry {id, op: add}}
    A-->>S: agent_message_chunk
    S-->>C: session/update {agent_message_chunk, sh.uniji/entry {id, op: append}}
    A-->>S: tool_call
    S-->>C: session/update {tool_call_update, sh.uniji/entry {id, op: add}}
    A-->>S: tool_call_update
    S-->>C: session/update {tool_call_update patch, sh.uniji/entry {id, op: patch}}
    A-->>S: stopReason: end_turn
    S-->>C: session/update {_sh.uniji/turn_end, stopReason: end_turn}
    S-->>C: session/update {state_update, state: idle, stopReason: end_turn}
    S-->>C: _sh.uniji/session/changed {turnStartedAt: null, no state}
```

While the turn runs, a server folds the agent's session updates into
transcript entries, and every connection receives each as ACP's
`session/update`: an entry whole, a chunk or a patch, with the entry's envelope
in `_meta["sh.uniji/entry"]`
([transcript.md](./transcript.md#one-stream-for-every-client)).
A turn MAY also carry `_sh.uniji/permission/requested` and `_sh.uniji/permission/resolved`
([permissions.md](./permissions.md)), a `config_option_update`
([session-config-options.md](./session-config-options.md)),
`_sh.uniji/session/changed` ([session-state.md](./session-state.md)) and
a [`notice`](#notices).

- Every event of a turn carries the session's id. Events are delivered to
  every connection the session is active on
  ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)), so
  a client MUST filter on the session id.
- The answer to `session/prompt` and the events travel separately; a client
  MUST NOT rely on the answer arriving before or after any particular event,
  as ACP has it.

### Notices

An agent's ACP [`notice`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-notices)
is relayed live and never recorded, since ACP says it is not history. Every
connection the session is active on receives it as ACP's `session/update`
([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)):

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_123",
    "update": {
      "sessionUpdate": "notice",
      "severity": "warning",
      "title": "MCP server unavailable",
      "description": "Continuing without it."
    }
  }
}
```

- `update` is ACP's notice, unchanged, with no `sh.uniji/entry`. It carries no
  `seq` and is never replayed.
- A notice may arrive at any time, a turn running or not. What a client does
  with one is ACP's rule.

### Prompt suggestions

An agent may predict the prompt a person will send next. ACP drafts this as
the `prompt_suggestions_update` session update, sent only to a client that
declares the `session.promptSuggestions` client capability
([Prompt suggestions](https://agentclientprotocol.com/protocol/v2/draft/prompt-lifecycle#prompt-suggestions-unstable)).
A client that declares it receives the list as it now stands in that
update, ACP's `session/update`, for every session active on its connection
([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_123",
    "update": {
      "sessionUpdate": "prompt_suggestions_update",
      "suggestions": [{ "prompt": [{ "type": "text", "text": "Run the tests again" }] }]
    }
  }
}
```

- Each suggestion is ACP's `PromptSuggestion`: a `prompt` a client can send as
  `session/prompt`'s, unchanged. An empty `suggestions` clears what a client
  holds.
- A server MUST NOT send it to a connection that did not declare
  `session.promptSuggestions`.
- It carries no `seq`, is never recorded and is never replayed. A client that
  opens the session later reads the list from `_sh.uniji/session/open`'s
  `promptSuggestions`, absent when empty.
- A server clears the list when a turn starts, prompted or the agent's own,
  when a rewind cuts the conversation, when the session closes and when its
  agent goes away, whether or not the agent sends the clear itself. When a
  turn the agent took on its own ends, the server sends again the last list
  the agent sent, unless that turn cleared it: an agent that does not resend
  an unchanged prediction would otherwise leave the person with none.
- A server drops a suggestion whose text repeats the session's last prompt
  from a person: it predicts nothing the person has not just sent.
- A session whose agent predicts nothing never receives one.

## Ending a turn

### Session state

ACP v2 reports a session's foreground state with `session/update`
[`state_update`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-states):
`running`, `requires_action`, or `idle`, which ends foreground work with its
[`stopReason`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#stop-reasons).
Every connection receives it as ACP has it, with no `sh.uniji/entry`, for every
session active on it ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)). It is the only way a
Uniji client learns a turn's state live, as
[session-state.md](./session-state.md#where-a-client-reads-it) says.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_123",
    "update": { "sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn" }
  }
}
```

`sessionId` names the session whose state moved. `update` holds:

| Member | Type | |
| --- | --- | --- |
| `sessionUpdate` | string | `state_update` |
| `state` | string | `running`, `requires_action` or `idle` |
| `stopReason` | string, optional | ACP's stop reason, on the `idle` that ends a turn |
| `error` | object, optional | ACP's `error` object, present when `stopReason` is `error` ([A turn that fails](#a-turn-that-fails)) |

- A server MUST send `running` when a session's turn starts,
  `requires_action` while that turn waits on a permission or an elicitation,
  `running` again once answered, and `idle` when it has no foreground work
  left. A request raised by background work sends no state: the session stays
  as it was ([session-state.md](./session-state.md#state)).
- Every turn's end MUST be an `idle` carrying the turn's stop reason.
- A server MUST send every update of a turn before that turn's `idle`, as
  ACP requires
  ([Report completion](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#4-report-completion)).
- A server sends neither ACP's `unknown` state nor its `background` list: a
  session's background work is the `background` count on its row
  ([session-state.md](./session-state.md#background-and-unread)).
- A server MUST NOT send the same state twice in a row for a session, and
  sends nothing for a session first seen idle.
- It is live state, on the session's topic: it carries no `seq`. A client that
  missed it reads the state from
  `_sh.uniji/session/open`'s `state` and the `state` of the row
  `session/list` answers. A `session/resume` replaying from the start sends
  the current one after the entries
  ([transcript.md](./transcript.md#one-stream-for-every-client)).

> **Divergence.** A server that reads its
> agent's state by polling can miss a short `running` or
> `requires_action`.

### The end of a turn

A Uniji client receives a turn's end twice: as an entry in the transcript, and
live, as the `idle` [`state_update`](#session-state) carrying
its stop reason. Uniji sends no turn-end notification of its own.

- Every turn that ends while the server runs MUST end with exactly one
  `_sh.uniji/turn_end` entry, followed by exactly one `idle` `state_update` whose
  `stopReason` is the entry's `stopReason`. The entry is the last entry of
  the turn it closes; the turn index of every later entry depends on it
  ([transcript.md](./transcript.md)). A turn a restart cut off is settled when
  the session is restored, with the entry and no `idle`
  ([A turn a restart cut off](#a-turn-a-restart-cut-off)).
- After the turn ends, a server publishes `_sh.uniji/session/changed` for the
  session.
- A client MUST close the turn on that `idle`, whatever its stop reason. It
  needs no other notification to do so.

### Stop reasons

A stop reason is ACP v2's
[`StopReason`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#stop-reasons),
spelled as ACP spells it: `end_turn`, `max_tokens`, `max_turn_requests`,
`refusal`, `cancelled` or `error`. Uniji adds none of its own: a turn that
stopped because the server did ends `cancelled`
([A turn a restart cut off](#a-turn-a-restart-cut-off)), a stop on the client
side, which a client offers to resume as it does any cancelled turn.

- A server MUST relay the agent's stop reason as it is, and MUST end a turn
  the agent could not end with `error` ([A turn that fails](#a-turn-that-fails),
  [When the agent goes away](#an-agent-that-exits)).
- A client MUST accept a stop reason it does not recognise and treat the turn
  as ended, as ACP has it for custom and future values.

### A turn that fails

A turn that fails ends with ACP's stop reason `error` and its
[`error` object](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#failures),
without ending the session. Expired credentials, rate limits and exhausted
quotas arrive this way. Since a server inserts a prompt when it hands it
over, an agent that answers that hand-off with a JSON-RPC error has failed
after insertion, and its error ends the turn rather than the
`session/prompt`.

- The `error` object MUST carry the agent's own `code` and `message`. A
  failure the agent gave no JSON-RPC code ends with `INTERNAL_ERROR`
  (-32603) and the agent's own code, when it has one, as `data.code`.
- A server MUST record the failure as an `_sh.uniji/error` entry in the turn, keeping
  the code, before its `_sh.uniji/turn_end` entry ([transcript.md](./transcript.md#_shunijierror)).
  The `_sh.uniji/error`'s `code` is the `error` object's integer code in decimal, or
  the agent's own code when it has one.
- The session MUST stay bound: its state returns to `idle`, and
  `SessionInfo.lastError` carries the `error` object's message until a later
  turn ends with another stop reason
  ([session-state.md](./session-state.md#the-row)). Prompts
  queued behind the turn run as usual.

### An agent that exits

The connection to the agent behind a session can end, taking every session
bound to it with it. ACP leaves a lost agent for its client to detect; a
Uniji server is that client, and tells its own peers with an `_sh.uniji/lost`
row whose `lastError` says why, in the order
[session-state.md](./session-state.md#when-an-agents-connection-ends)
gives. For the turn:

- If the session had a turn running, a server MUST end it with stop reason
  `error`, whose `error` object carries `AGENT_UNAVAILABLE` (-31004) and the
  reason: the reason before the consequence. It MUST record the same code in
  the turn's `_sh.uniji/error`, which is how a client that opens the session later
  tells a lost agent from a failed turn. A session with no turn running has
  no turn to end.
- The `_sh.uniji/lost` row rides the `sessions` topic and the turn's end the
  session's own, so a client reading both can receive either first, and the
  row's `lastError` and the turn's message need not match: an agent lost before
  the prompt was handed over ends the turn with its own message. A client
  SHOULD treat the two as one ending whichever arrives first, keyed on the
  state and on `AGENT_UNAVAILABLE`, not on either message.
- Prompts queued behind the running turn are discarded with it, each
  answered `REQUEST_CANCELLED` (-32800). They are not recorded and produce no
  turn of their own.
- The permissions and elicitations the running turn raised are resolved
  with it, as at any turn's end; background work's stay pending.
- The session reads `_sh.uniji/lost`, and its next prompt binds it again
  ([Prompting an asleep or lost session](#prompting-an-asleep-or-lost-session)).

> **Divergence.** A server whose agent can be taken back from a session, with
> nothing having failed, ends the running turn `cancelled`. One whose connection
> to the agent can drop while the agent keeps the turn sends an `idle` with no
> stop reason and records no end, and replaces the transcript once connected
> again. Either way the session reads `_sh.uniji/asleep`, not `_sh.uniji/lost`.

### A turn a restart cut off

A server that stops mid-turn leaves the turn open in what it keeps, with
nothing left to end it. Restoring the session ends it.

- On restoring a session whose last turn has no `_sh.uniji/turn_end`, a server MUST
  settle the turn's open calls as cancelled and record a `_sh.uniji/turn_end` with stop
  reason `cancelled`.
- The entry MUST carry the time of the turn's last activity rather than the
  restart's, so the restart neither lengthens the turn nor moves its row.
- No `idle` follows it, as no client is connected yet. A client reads the
  entry when it opens the session, or through the replay of a resume.
- A server MUST NOT do this for a closed session, since a close released the
  agent on purpose.
- A server MUST NOT do this for a turn the agent is still running on a
  connection that outlived the server. The turn reads as `running` and ends with the agent's own stop reason. An
  [unprompted turn](#a-turn-the-agent-starts-on-its-own) is kept the same way,
  and ends as any unprompted turn does.
- Background work a cleanly ended turn left running dies with the server
  too. Such a turn keeps its own end; a server settles the calls that were
  still running and records the `cancelled` end as a turn of its own, the
  clean turn's plus one.
- A server MUST NOT do that for a session whose agent's connection outlived
  it, since the agent's background work lives on with that connection. Its calls
  stay running, and the agent's own updates end them. A call the server knows
  no background task for has nothing to end it, and ends `cancelled`.

> **Divergence.** A server whose agent keeps no turn end cannot settle a turn the
> agent's own restart cut off, and its restored session reads the turn as ended
> normally.

## A turn the agent starts on its own

An agent MAY start work with no `session/prompt` behind it, for example when a
background task it launched finishes. ACP v2 calls that foreground work, with
the lifecycle a prompted turn has: `state_update` `running`, then `idle` with
a stop reason
([Foreground and background work](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#foreground-and-background-work)).
Uniji calls that foreground work a turn.

- An agent held to `state_update` opens an **unprompted turn** with its
  `running`, or a `requires_action` its work started in, while no turn runs,
  and ends it with its `idle`. Its output while idle is background work and
  opens no turn, though an update to a call the transcript holds still
  amends it. An agent is held to `state_update`
  once it negotiated ACP v2, where sending it is a MUST, or once a server has
  seen it send one.
- For any other agent, agent output arriving while no turn runs (a message or
  thought chunk, a tool call or its update, a plan) MUST open an unprompted
  turn.
- An unprompted turn counts like an inserted prompt: the session reads
  `running`, and the turn can be cancelled and steered.
- Its updates MUST be folded exactly as a prompted turn's are. It has no user
  message: its first entry is the agent's. The agent's `state_update` is read,
  not recorded.
- It ends, through the same `_sh.uniji/turn_end` entry and notification as any turn,
  when the agent reports its end. A server whose agent is not held to
  `state_update` and marks no end of its own infers the end from the agent
  going quiet, and a pending permission or elicitation holds it open while it
  waits.
- It ends with the stop reason the agent reports. A server that infers the end
  MUST end it `cancelled` when it sent the agent a cancel for that turn, and
  `end_turn` otherwise. A cancel sent for one turn never ends the next.
- A prompt accepted while it runs queues behind it.
- Other updates between turns, such as a title the agent volunteers, do not
  open a turn. Neither does an update to the call of a background task that
  already ended: that is bookkeeping on the call, not the agent at work.

### A compaction between turns

An agent MAY compact its context with no prompt running, for example on its
own once a session with a large context has sat idle for a while. For an agent
not held to `state_update`:

- A `compaction_update` or `compaction_summary_chunk` naming a compaction the
  transcript does not hold, arriving while no turn runs, MUST open an
  unprompted turn, recorded as one `compaction_update` entry.
- That turn ends when the compaction reaches `completed`, `failed` or
  `cancelled`, with the inferred stop reason. It does not go quiet while the
  compaction runs, since a compaction can stay silent longer than the quiet
  window, unless a cancel was sent for it.
- It marks the session neither unread nor pushes to a phone: keeping the
  agent's context is not the agent finishing work for the person. The session
  reads `running` while it runs, and `idle` after.
- Agent output during it makes it an ordinary unprompted turn, which ends,
  marks unread and pushes as any other.
- A prompt accepted while it runs queues behind it, as behind any unprompted
  turn.
- A later update to a compaction the transcript already holds amends that
  entry and opens no turn.
- A client MUST NOT assume a turn begins with a user message; the entry's
  `turn` is what groups a transcript ([transcript.md](./transcript.md)).
