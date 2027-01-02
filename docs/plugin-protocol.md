# The plugin protocol

What a program exchanges with the Uniji daemon to extend it: the commands, hooks and items it
contributes, and what a client is shown of them.

**This surface is experimental.** Nothing on this page is promised between versions: a method,
a member or a rule may change or leave in any release, with no migration. It is **not part of the
[Uniji protocol's specification](./protocol/README.md)**, and the protocol's version says nothing
about it. The released `uniji` serves it, and starts a plugin only once the person
[approves it](./security.md#plugins).

A **plugin** is a program the daemon starts in order to extend Uniji. It
connects with the `trusted` profile, over the same wire clients use. In
addition, it can **contribute**: it can add commands that every client's
composer offers, receive lifecycle hooks and answer them, and publish what a session works on.

ACP has no plugins. A server serves this page only when it advertises the
`sh.uniji/plugins` capability, an empty object in `capabilities._meta`. The one exception is
[installing a push companion](#installing-a-push-companion), which has a capability of its own.

The JSON Schema of every message is
[`crates/uniji-plugins/schema/`](../crates/uniji-plugins/schema/), generated from the Rust types of
`crates/uniji-plugins`, which serves this page. Where the two disagree on a shape, the schema is
right; where they disagree on behaviour, this page is.

## The connection

A plugin initializes with a profile, which the daemon reads beside the protocol's own members in
[`initialize`](./protocol/initialization.md#shunijiinitialize)'s params:

```json
"_meta": {"sh.uniji/initialize": {"profile": "trusted", "version": "0.1.0", "pluginToken": "9f2c…"}}
```

A connection that names no profile is a `client`. A `trusted` one can list, read, start, prompt and
fork sessions, set their options and titles, and answer their permission requests and elicitations. It
is refused what ends or files a session, with `METHOD_NOT_GRANTED` (-31009): closing, archiving,
deleting and rewinding one, among others. Beside the protocol's methods there are nine of the plugin surface's:

| Method | `client` | `trusted` |
| --- | :---: | :---: |
| `list_plugins`, `list_commands`, `invoke_command`, `invoke_control` | yes | yes |
| `subscribe_hooks`, `register_hooks`, `register_commands`, `request_attention`, `publish_items` | `-31005` | yes |

| Notification the server sends | `client` | `trusted` |
| --- | :---: | :---: |
| `commands_changed` | yes | yes |
| `hook_event`, for the hooks the connection subscribed to | no | yes |
| `command_invoked`, for a command the connection registered | no | yes |

| Request the server sends | `client` | `trusted` |
| --- | :---: | :---: |
| `hook_event`, for the events the connection registered to answer | no | yes |
| `control_invoked`, for a control of an item the connection published | no | yes |

The codes are `PLUGIN_PROFILE_REQUIRED` (-31005), `UNKNOWN_COMMAND` (-31006),
`AMBIGUOUS_COMMAND` (-31007), `UNKNOWN_CONTROL` (-31021), `CONTROL_REFUSED` (-31022) and
`CONTROL_UNANSWERED` (-31023), which the protocol reserves
([errors.md](./protocol/errors.md)).

A plugin the daemon spawned is handed a token
([Installing and spawning](#installing-and-spawning)), which it presents as
`pluginToken` in `initialize`'s `_meta["sh.uniji/initialize"]`. A connection that
presents one is pinned to `trusted`: the daemon MUST refuse that `initialize`
with `INVALID_PARAMS` (-32602) when its profile is anything else, and when the
token is not one it handed out. The member is read on its own, so an undecodable
sibling does not drop it. A connection that presented one ends with the process it was minted for.

A connection that presents no token is trusted with the
profile it declares, so the token binds a plugin that presents it, not one that
withholds it: anything that can reach the socket can still connect as `client`
([security.md](./security.md#principals)).
Approving a plugin means agreeing to run it with this access. Nothing sandboxes
a plugin ([security.md](./security.md#plugins)).

### Writes to a plugin are time-limited

The daemon closes a `trusted` connection that does not accept a write within 5
seconds, whatever the message: a hook, an invocation, an ordinary event or a
reply. A plugin that stops reading loses its connection and costs nothing else. The code that emits the `hook_event`
notification never waits on a plugin.

## Installing and spawning

A plugin is an [agent plugin](https://agent-plugins.org): a folder with a `plugin.json`, in the
person's folder of plugins, `~/.agents/plugins`. Its `extensions["app.uniji"]` holds what only the
daemon serves, and names the process:

```json
{
  "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
  "name": "recap",
  "version": "0.1.0",
  "extensions": {
    "app.uniji": {
      "requires": ">=0.2.0, <0.3.0",
      "process": { "command": "recap-plugin", "args": ["run"] }
    }
  }
}
```

`requires` is the range of `uniji` versions the plugin works with. It is required beside a process,
hooks or linkifier rules, since this surface promises nothing between versions, and outside it nothing of the part is
loaded. `command` is a name to look up on `PATH`, or a `./` path inside the folder.

**No program of the `app.uniji` part runs until the person approves it**, with `uniji plugin approve
<folder>`. A changed command asks again.

The daemon looks at the folder once its socket is bound, before it accepts a connection, and every five
seconds after. It starts the process of each approved plugin, so a
plugin's first connection always finds the socket. It does not wait for the plugin to connect. A
process that fails is started again after a wait, five times at most, a count that begins again once
it has stayed up for 10 minutes. One that exits with 0 is left ended.

The process runs in the plugin's folder and gets the daemon's own environment plus these. Its `PATH` is the
daemon's, then that of the shell the plugin was approved in.

| Variable | Value |
| --- | --- |
| `UNIJI_SOCKET` | The path of the Unix socket of the daemon that started it. |
| `UNIJI_PLUGIN_TOKEN` | A token minted for this start. It ends with the process, and the daemon closes each connection that presented it. |
| `UNIJI_PLUGIN_SETTINGS` | What the person set for the plugin in `config.toml`, as one JSON object, with the defaults its `plugin.json` gives. |
| `PLUGIN_ROOT`, `PLUGIN_DATA` | The plugin's folder, and the directory it keeps its data in. |

A plugin's process MUST connect to the socket named by `UNIJI_SOCKET`, not to the
default socket path, because another daemon may own the default path. It then
sends `initialize` with `"profile": "trusted"` and SHOULD present
`UNIJI_PLUGIN_TOKEN` as `pluginToken`. From there it follows the ordinary
connection lifecycle ([transports.md](./protocol/transports.md)). It MUST end when the daemon refuses
its `initialize`, which is how one that outlived a crashed daemon ends.

### Linkifier rules a plugin brings

The `app.uniji` part may hold `linkifiers`, at most 64 rules that mark [external links](./protocol/external-links.md) in
prompts and replies:

```json
{
  "name": "tracker",
  "glyph": "jira",
  "url": "https://acme\\.example/browse/(?P<key>[A-Z]+-\\d+)",
  "key": "\\b(?P<key>OPS-\\d+)\\b",
  "href": "https://acme.example/browse/{key}",
  "label": "{key}"
}
```

`url` is a pattern of the Rust `regex` crate for a whole address, and `key` one for text. A rule has either or both. `label`,
and `href` for a `key`, are filled from their named groups. A pattern may compile to 1 MiB at most. A match of `url` keeps its address, so an `href` with no `key` is
refused.

They need no approval and no process. The daemon's own rules are tried first, then those of each plugin in the order of
the folders. They are read for each message, so a change to them holds from the next one.

### Hooks a plugin contributes

The `app.uniji` part may also hold `hooks`, each with the members
[`register_hooks`](#register_hooks) takes and a `command` with its `args`. They run after the person's own and those of
every `hooks.json`, each once approved, whether the plugin's process runs or not. They are read at the same
look as the process, so a change to them holds within five seconds. A failure names one as
`<folder>: <command>`.

**Order among plugins is folder order**, wherever this page says the order they are installed in.

### `list_plugins`

Any connection may ask. The request takes no parameters, and the answer is the last look at the folder:

| Member | Type | Meaning |
| --- | --- | --- |
| `plugins` | array | One entry per plugin, in folder order: `folder`, `name`, `version` when it has one, `state`, `detail` when the state alone does not say why, and `unapproved`, the commands waiting for a yes |
| `problems` | array | What else is not loaded, where no plugin's own state says it: `of`, a folder, and `detail` |

`state` is one of these, each described in the schema: `running`,
`restarting`, `ended`, `failed`, `not_running`, `loaded`, `disabled`, `waiting_for_approval`,
`waiting_for_setting`, `other_version` or `left_out`. `uniji plugin list` prints it, and works the answer out
from the folder itself, with `not_running` for a process, when no daemon serves the method.

## Commands

A plugin can add **commands**: names that clients offer in the composer, in the
style of slash commands. When a person invokes one, the daemon passes the
request to the plugin that owns it.

These are not the agent's commands. Those are ACP's `availableCommands`,
carried on the session and run as prompt text
([session-setup.md](./protocol/session-setup.md#creating-a-session)). The plugin
registry is Uniji's own, beside them. It departs from ACP, which carries a
session's commands only as the agent's `available_commands_update`, and is
expected to take the shape of ACP's `AvailableCommand`.

### `register_commands`

Sent by a plugin to declare its commands.

| Param | Type | Required | Meaning |
| --- | --- | --- | --- |
| `plugin` | string | yes | The plugin's name, which the plugin chooses itself. |
| `commands` | array of `{name, description?}` | no | The commands. A missing `description` becomes `""`. |

```json
{ "jsonrpc": "2.0", "id": 2, "method": "register_commands",
  "params": { "plugin": "recap", "commands": [{ "name": "summarize", "description": "Recap the session" }] } }
```

```json
{ "jsonrpc": "2.0", "id": 2, "result": { "commands": [
  { "plugin": "recap", "command": "summarize", "invoke_as": "summarize", "description": "Recap the session" }
] } }
```

- **It replaces the connection's commands.** Each call replaces everything
  that connection registered before. An empty or missing `commands` withdraws
  all of them. Repeating a name within one call has the same effect as listing
  it once.
- **Commands belong to the connection.** The registry is keyed on the
  connection, not on `plugin`. A plugin cannot withdraw another plugin's
  commands by using its name. When the connection ends, for any reason, the
  daemon MUST remove its commands. This is the only way commands are removed
  other than registering an empty set.
- **The name is not verified.** `plugin` is whatever the plugin says. Nothing
  checks it against the `plugin.json` that named the process.
- **Refused names.** The daemon MUST refuse the whole call with `INVALID_PARAMS`
  (-32602), and record nothing, if any of these is true:
  - `plugin` is empty, or any command `name` is empty;
  - a plugin or command name contains `:`, the separator used in the qualified
    form;
  - a plugin or command name contains whitespace, which a composer would treat
    as the start of the arguments;
  - another connection has registered under the same `plugin` and is still
    open. A plugin name belongs to one connection at a time, so a qualified
    name always names one command; it frees when that connection ends.
  - `commands` holds more than 64 entries, a plugin or command name is longer
    than 64 characters, or a `description` is longer than 256 characters.
- **The result** contains only this plugin's commands, with `invoke_as`
  resolved as the registry now offers them. This lets a plugin see that a
  collision has made one of its names qualified.
- After every successful registration, the daemon MUST send
  [`commands_changed`](#commands_changed).

### `list_commands`

A **client** verb, which takes no params. It returns `{commands}`, the whole
registry as an array of `RegisteredCommand`:

| Field | Meaning |
| --- | --- |
| `plugin` | The name the contributing plugin gave itself. |
| `command` | The name the plugin registered. |
| `invoke_as` | The name a client shows and sends back to `invoke_command`. See [Name collisions](#name-collisions). |
| `description` | One line of text to show next to the name. |

The daemon MUST sort the registry by `(plugin, command)`, so the order never
depends on which plugin connected first.

### `commands_changed`

A notification carrying `{commands}`: the whole registry, in the same form
`list_commands` returns. The daemon MUST send it to **every** promoted
connection whenever the registry changes: a registration, or a connection that
had commands going away. It does not belong to any topic, so `_sh.uniji/subscribe` does
not filter it out ([subscriptions.md](./protocol/subscriptions.md)). A client MUST
replace its copy of the registry with the notification's contents.

The daemon computes each snapshot and sends it while holding the registry's
lock. So the most recent `commands_changed` on the wire is never older than the
most recent change.

### `invoke_command`

A **client** verb, which asks for a registered command to run.

| Param | Type | Required | Meaning |
| --- | --- | --- | --- |
| `name` | string | yes | The `invoke_as` the registry offered. |
| `session_id` | string | no | The session the composer was in, if any. |
| `args` | string | no | Everything the person typed after the command name, unparsed. Defaults to `""`. |

```json
{ "jsonrpc": "2.0", "id": 9, "method": "invoke_command",
  "params": { "name": "summarize", "session_id": "claude:7f3a", "args": "last 3 turns" } }
```

The result is an empty object. It **acknowledges that the invocation reached
the owning plugin**, not that the plugin did anything. The command has its
effect later, through the ordinary session verbs the plugin calls on its own
connection. There is no reply path specific to commands.

| Condition | Code |
| --- | --- |
| No command matches `name`, or its plugin disconnected before delivery | `UNKNOWN_COMMAND` (-31006) |
| `name` matches more than one command | `AMBIGUOUS_COMMAND` (-31007), with `data: {"candidates": [<qualified names>]}` |

The daemon passes `session_id` along without checking it against the session
list. A plugin MUST NOT assume it names a session that exists.

### `command_invoked`

A notification that the daemon sends **only to the connection that owns the
command**. It is never broadcast. It is not part of any topic and carries no
`seq`.

```json
{ "jsonrpc": "2.0", "method": "command_invoked",
  "params": { "command": "summarize", "session_id": "claude:7f3a", "args": "last 3 turns" } }
```

`command` is always the **bare** name the plugin registered, even when the
client invoked it by its qualified name. `session_id` is left out when the
invocation had none. `args` is passed through unchanged.

### Name collisions

A command can always be addressed as `plugin:command`. **The bare name is
offered only while exactly one plugin claims it.**

- If two or more plugins register the same command name, the daemon MUST stop
  offering the bare name for **all** of them. Each one's `invoke_as` becomes its
  qualified form, `alpha:recap` and `beta:recap`. Invoking the bare `recap` then
  fails with `AMBIGUOUS_COMMAND`, and the error's `data.candidates` lists the
  qualified names.
- When the collision ends because a plugin re-registers or disconnects, the
  remaining plugin gets the bare name back.
- A name containing `:` is looked up only as a qualified name, and a name
  without `:` only as a bare name. This is unambiguous because neither half of a
  qualified name may contain `:`.
- The rule depends only on what is registered at that moment. It never depends
  on the order plugins connected in.

A client that offers `invoke_as` and sends it back is always correct, without
having to know this rule.

**Every `invoke_as` in a listing MUST resolve to exactly one command.** A
qualified name does by construction, since a plugin name is held by one
connection at a time ([`register_commands`](#register_commands)).

## `request_attention`

Sent by a plugin to file a session under *Needs you*, as the session's own agent can. It sets
[`needsUser`](./protocol/session-state.md#background-and-unread) on the row to `reason`. The session's
next turn clears it, and a reason the person dismissed stays quiet until they write.

| Param | Type | Required | Meaning |
| --- | --- | --- | --- |
| `session_id` | string | yes | The session a person is asked to look at. |
| `reason` | string | yes | What the person is asked to do. Only its first line is kept, cut to 200 characters. |

```json
{ "jsonrpc": "2.0", "id": 4, "method": "request_attention",
  "params": { "session_id": "claude:7f3a", "reason": "Checks still fail after 3 tries" } }
```

The result is an empty object. A session the daemon does not hold is refused.

## Lifecycle hooks

A hook tells a plugin about something that happened in the daemon, including
events that ACP cannot see. A plugin **subscribes** to be told of an event, and **registers** to
answer one. The two are apart: a connection that does both on one event gets a notification and a
request.

### `subscribe_hooks`

Sent by a plugin to choose the hook events it receives.

| Param | Type | Meaning |
| --- | --- | --- |
| `events` | array of hook names | The events wanted. Defaults to `[]`. |

```json
{ "jsonrpc": "2.0", "id": 3, "method": "subscribe_hooks", "params": { "events": ["Stop", "DaemonStart"] } }
```

```json
{ "jsonrpc": "2.0", "id": 3, "result": { "events": ["DaemonStart", "Stop"] } }
```

- **It replaces the connection's subscription.** Each call replaces whatever
  that connection subscribed to before. An empty list subscribes to nothing.
- **The result** echoes what the daemon recorded, without duplicates and in a
  fixed order: `DaemonStart`, `SessionStart`, `SessionEnd`,
  `Stop`, `PostArchive`.
- **Unknown names.** If any name is not a hook this daemon delivers, the daemon
  MUST refuse the whole call with `INVALID_PARAMS` (-32602). A refused call
  changes nothing, and delivers nothing.
- **Only subscriptions route hooks.** A plugin receives only the events its
  connection has subscribed to. The `hooks` of its `plugin.json` are run, and subscribe
  to nothing.

### `hook_event`

A notification carrying one hook. The daemon sends it only to connections
subscribed to that event. It is never broadcast, and it carries no `seq`. Its
params are tagged by `hook_event_name`, and each event carries only its own fields, spelled
in `snake_case` as Agent Plugins spells them, unlike the rest of the wire. A wire type a field carries keeps its own
casing: `SessionStart`'s `session` is a `SessionInfo`, with `sessionId` and `updatedAt`. The names and payloads are the ones a `[[hooks]]` entry of
`config.toml` has: an event has one payload wherever it is delivered.

| `hook_event_name` | Fields | When |
| --- | --- | --- |
| `DaemonStart` | `protocol_version`: the Uniji protocol `version` agreed with *this* connection | Right after a successful `subscribe_hooks` reply whose set includes `DaemonStart`. It is sent once per such call, on that connection only. |
| `SessionStart` | `agent`, `session_id`, `agent_session_id?`, `cwd?`, `transcript_path?`, `title?`, `title_source?`, `source` (`new`, `fork` or `resume`), `session`: its [`SessionInfo`](./protocol/session-state.md) | A `session/new` or a fork created a session, or an agent was bound again to one that already was: the one payload a `SessionStart` command reads. It is sent as soon as the agent has the session: starting values the agent takes on `session/new` are applied by then, any others after. A session restored from disk at startup sends it once an agent is bound, and not when its agent outlived the daemon. |
| `SessionEnd` | `session_id`, `reason` | A bound session released its agent. See the reasons below. |
| `Stop` | `agent`, `session_id`, `agent_session_id?`, `cwd?`, `transcript_path?`, `title?`, `title_source?`, `stop_reason`, `continuation_active`, `armed` | A turn ended, however it ended: the one payload a `Stop` command reads too, though a command does not run on a cancelled or failed one. `stop_reason` is ACP's, the same string a client's `idle` `state_update` carries ([prompt-turn.md](./protocol/prompt-turn.md#stop-reasons)). `transcript_path` is the session file, which a plugin may read and must not write. `armed` is true when an archive waits on the turn's `end_turn`. |
| `PostArchive` | `agent`, `session_id`, `agent_session_id?`, `cwd?`, `transcript_path?`, `title?`, `title_source?`, `worktree?`, `removal` (`removed`, `kept` or `none`), `kept_because?` | A session was archived and what becomes of its worktree is settled: the one payload a `PostArchive` command reads. |

```json
{ "jsonrpc": "2.0", "method": "hook_event",
  "params": { "hook_event_name": "SessionEnd", "session_id": "claude:7f3a", "reason": "adapter_exited" } }
```

`SessionEnd` `reason` values:

| `reason` | Meaning |
| --- | --- |
| `adapter_exited` | The process of the session's agent exited. The session stays in the session list with its transcript, and its status becomes `_sh.uniji/lost`. |
| `client_requested` | A client called `session/close` or `session/archive` on a session that had an agent bound. Either on a session with no agent bound sends no hook. |

In neither case is the session deleted. The next prompt binds an agent again,
resuming a closed session first ([session-setup.md](./protocol/session-setup.md)).

Hook delivery is **fire-and-forget**. Emitting a hook never waits on a plugin,
and never fails because of one. If a plugin falls too far behind, it loses the
hooks it missed but keeps its connection, though one that stops reading its socket is
disconnected ([above](#writes-to-a-plugin-are-time-limited)). This is unlike the ordinary event
stream, where falling behind closes the connection
([subscriptions.md](./protocol/subscriptions.md)).

A plugin MUST ignore fields it does not recognise in a hook's params. A plugin
MUST accept a `reason` it does not recognise, and handle it as a session that
closed for an unknown reason. The `uniji-plugins` crate decodes one as
`SessionCloseReason::Other`, keeping the value as received.

## Answering an event

A plugin can answer an event as a `[[hooks]]` command does: refuse a tool call, rewrite a prompt,
title a session, send the agent on.

### What each event reads and takes

Every event carries the envelope: `hook_event_name`, `agent`, and where there is one `session_id`,
`agent_session_id`, `cwd`, `transcript_path`, `title` and `title_source`. The schema's
`HookEventRequest` holds each payload whole.

| Event | It reads, beside the envelope | An answer may hold | No answer is read as |
| --- | --- | --- | --- |
| `PreToolUse` | `tool_use_id`, `tool_name`, `tool_input`, `tool_profile?` | `decision`: `allow`, `deny` or `ask`; `reason`; `updated_input`, the tool's new input; `additional_context` | `allow` |
| `PostToolUse` | as above, plus `tool_result` | `additional_context` | nothing |
| `UserPromptSubmit` | `prompt` | `decision`: `allow` or `deny`; `reason`; `updated_input`, the prompt's new text; `additional_context` | `allow` |
| `SessionStart` | `source`, `session?` | `decision`: `continue`, with a `reason` | nothing |
| `Stop` | `stop_reason`, `continuation_active`, `armed` | `decision`: `continue`, with a `reason` | nothing |
| `PreArchive` | `worktree?`, `origin`, `caller?`, `note?`, `running`, `background_tasks` | `decision`: `allow`, `deny`, or `continue`, with a `reason` | `deny` |
| `PostWorktreeCreate` | `path`, `branch?`, `main_checkout`, `recreated`; no `session_id` yet | `decision`: `allow` or `deny`; `reason` | `deny` |
| `SessionTitle` | `current_title` | `title`; or `decision`: `deny`, with a `reason` | `deny` |
| `PostArchive` | `worktree?`, `removal`, `kept_because?` | nothing | nothing |

- **`tool_profile` is a portable view of the call**, one of Agent Plugins'
  [tool profiles](https://agent-plugins.org/specification), and is absent for a call of no known kind.
- **`continue` sends the session's agent its `reason`** as a prompt, once in a chain of turns: a turn a hook
  started has `continuation_active` set, and a `continue` on it is dropped. So is one on a `SessionStart` whose
  `source` is `resume`.
- **`Stop` is not asked after a turn that was cancelled or failed.** A connection that
  [subscribed](#subscribe_hooks) to it is told of every ending.
- **`ask` puts the call to the person** as a permission request.
- **The last column is the event's own default**, which `on_failure` replaces. `PostToolUse` and `PostArchive`
  run after the fact and take no `deny`: a registration with one is refused whole. On `Stop`, `deny` holds
  the archive that was to follow the turn.

### `register_hooks`

Sent by a plugin to say which events it answers.

| Param | Type | Required | Meaning |
| --- | --- | --- | --- |
| `plugin` | string | yes | The plugin's name, which the plugin chooses itself. A failure is told under it. |
| `hooks` | array | yes | The events, in the order the plugin is asked. |

Each hook has the members of a `[[hooks]]` entry but its handler, in `snake_case`:

| Member | Required | Meaning |
| --- | --- | --- |
| `event` | yes | Any event but `DaemonStart` and `SessionEnd`, which wait on no answer. |
| `tool` | no | Narrows `PreToolUse` or `PostToolUse` to one kind of call. |
| `source` | no | Narrows `SessionStart` to one source. |
| `timeout` | no | Seconds the daemon waits. Defaults to 30, or 300 for `PostArchive` and `PostToolUse`. |
| `on_failure` | no | `allow` or `deny`, over the event's own default. |

```json
{ "jsonrpc": "2.0", "id": 4, "method": "register_hooks",
  "params": { "plugin": "policy", "hooks": [{ "event": "PreToolUse", "tool": "shell", "timeout": 5 }] } }
```

```json
{ "jsonrpc": "2.0", "id": 4, "result": { "hooks": [
  { "event": "PreToolUse", "tool": "shell", "timeout": 5, "on_failure": "allow" }
] } }
```

- **It replaces what the connection answered**, and an empty `hooks` withdraws all of it. The
  registration belongs to the connection and goes with it, which the daemon logs with the events
  nothing answers any more.
- **The result** echoes the registration with each `timeout` and `on_failure` filled in.
- **Refused registrations.** The daemon MUST refuse the whole call with `INVALID_PARAMS` (-32602),
  and record nothing, when `config.toml` would refuse a hook's `event`, `tool`, `source`, `timeout`
  or `on_failure`, when a member is unknown, when `hooks` holds more than 64, and when `plugin` is
  a name `register_commands` would refuse or another open connection registered hooks under.
- **Order.** After the person's hooks and those of every `hooks.json` come each plugin's: those of its
  `app.uniji` part, then those of the connection that registered under its manifest's `name`. A
  connection under a name no manifest has comes last, in the order connections were opened.
- **On `PreArchive` every hook is asked**, at the same time as the others, whatever they answer. A
  plugin's objection is told beside theirs, under its `plugin` name.
- **A registration refuses no session.** The daemon refuses to start an agent that would skip a tool
  hook the person declared; a plugin's is not one they declared.

### `hook_event`, as a request

The daemon asks one connection, with the object a command is fed as its params: the event in
`hook_event_name`, the envelope and the event's own fields, in `snake_case` as the notification's.

```json
{ "jsonrpc": "2.0", "id": "request-7", "method": "hook_event",
  "params": { "hook_event_name": "PreToolUse", "agent": "claude", "session_id": "claude:7f3a",
    "tool_use_id": "t1", "tool_name": "Bash", "tool_input": { "command": "rm -r build" },
    "tool_profile": { "name": "shell", "input": { "command": "rm -r build" } } } }
```

The result is the object a command prints. An empty one, or `null`, is no opinion:

```json
{ "jsonrpc": "2.0", "id": "request-7", "result": { "decision": "deny", "reason": "build is shared" } }
```

- **A plugin that gives no answer takes the hook's failure policy**: an error in place of a result,
  a result that is no object, that the event cannot take or that is over 64 KiB, a connection that ends first, or nothing within
  `timeout`. `PostArchive` reads nothing of an object, as from a command. The hooks after it run as they would after a command that failed.
- **The daemon withdraws a request it stopped waiting on** with `$/cancel_request` and its
  `requestId`. The plugin owes no answer then, and one that comes is dropped.
- **A plugin that hangs holds up its own event alone.** Other sessions, connections and events are
  served meanwhile, and two events may be asked at once, answered in any order.
- **While it answers, a plugin MUST NOT wait on what its answer holds up**: a prompt to the session
  whose `UserPromptSubmit` it is answering, or a title generated for the one whose `SessionTitle` it
  is. The daemon cannot tell that call from a person's, so it waits for the answer, or asks again.

## Items

An **item** is one thing a session works on outside Uniji, published by a plugin: a proposed
change, a task. The plugin publishes values, and each client draws them in its own way.

### `publish_items`

Sent by a plugin to say what sessions work on.

| Param | Type | Required | Meaning |
| --- | --- | --- | --- |
| `plugin` | string | yes | The plugin's name, which the plugin chooses itself. A client sends it back to use a control. |
| `items` | array | no | Everything the plugin has to show, for every session. Defaults to `[]`. |

Each item is an object, in `snake_case`, and every time in it is in milliseconds:

| Member | Type | Required | Limit | Meaning |
| --- | --- | --- | --- | --- |
| `session_id` | string | yes | | The session it is for |
| `id` | string | yes | 128 characters | The plugin's own name for it, unique among those it publishes for the session |
| `kind` | string | yes | 64 | `change_request` or `task` |
| `name` | string | yes | 64 | What such a thing is called: *Pull request* |
| `label` | string | yes | 200 | Which one it is: *shop #41* |
| `url` | string | yes | 2048 | Where it opens |
| `state.word` | string | yes | 64 | The state in words |
| `state.mark` | string | yes | 64 | `conflict`, `failed`, `changes`, `running`, `draft`, `ready`, `merged`, `closed` or `none` |
| `state.urgency` | string | yes | 64 | `blocked`, `active`, `ready` or `done`, most urgent first |
| `state.changed_at` | integer | yes | Unix epoch | When the state last changed |
| `facts` | array of `{label, value}` | no | 6; 64 and 200 characters | More about it, in the order shown |
| `read_at` | integer | yes | Unix epoch | When it was read |
| `holds_for` | integer | yes | a duration | How long after `read_at` the reading is good for |
| `controls` | array | no | 8 | What a person may do about it, in the order shown |

Each control:

| Member | Type | Required | Limit | Meaning |
| --- | --- | --- | --- | --- |
| `id` | string | yes | 128 characters | The plugin's own name for it, unique in the item |
| `type` | string | yes | 64 | `switch` or `button` |
| `label` | string | yes | 200 | What it says |
| `group` | string | no | 64 | The heading it goes under. Controls next to each other with the same one share it |
| `value` | boolean | on a `switch`, and never on a `button` | | What the switch is set to |

```json
{ "jsonrpc": "2.0", "id": 5, "method": "publish_items",
  "params": { "plugin": "changes", "items": [{
    "session_id": "claude:1:7f3a",
    "id": "shop#41",
    "kind": "change_request",
    "name": "Pull request",
    "label": "shop #41",
    "url": "https://example.com/shop/pull/41",
    "state": { "word": "checks failing", "mark": "failed", "urgency": "blocked", "changed_at": 1798451000000 },
    "facts": [{ "label": "Checks", "value": "1 failed, 6 passed" }],
    "read_at": 1798452000000,
    "holds_for": 600000,
    "controls": [
      { "id": "failures", "type": "switch", "label": "Failing checks and conflicts",
        "group": "Wake this session for", "value": true },
      { "id": "send", "type": "button", "label": "Send the failure to the session" }
    ]
  }] } }
```

```json
{ "jsonrpc": "2.0", "id": 5, "result": { "unknown_sessions": [] } }
```

- **It replaces the connection's items.** Each call replaces everything that connection published,
  for every session, and an empty `items` withdraws all of it. Two connections' items never touch.
- **Items belong to the connection.** When it ends, for any reason, the daemon MUST remove them.
  They are not stored, so a plugin publishes again when it starts.
- **An unknown word is kept.** A `kind`, `mark`, `urgency` or control `type` outside its list is
  accepted and reaches the clients as it came. So is the `value` of a control of an unknown
  type, any JSON of at most 1024 bytes. A member this page does not list is dropped.
- **Refused publications.** The daemon MUST refuse the whole call with `INVALID_PARAMS` (-32602),
  and keep what was published before, when:
  - `plugin` is a name [`register_commands`](#register_commands) would refuse, or another open
    connection publishes under it;
  - `items` holds more than 512, or more than 16 for one session;
  - two items of one session, or two controls of one item, have the same `id`;
  - a text is empty, over its limit, or holds a control character such as a newline;
  - there are more facts or controls than the limit, or a `value` its control does not take.
- **A session the daemon does not hold** is no reason to refuse. Its items are kept and shown
  nowhere, and the result names it in `unknown_sessions`, for the plugin to leave out next time.
  A session on a [relayed server](./protocol/servers.md) is one of them, and so is a sub-agent's.
- **An archived session** is held, so its items are on its row like any other's.

### On the session's row

A session's items are on its row ([session-state.md](./protocol/session-state.md#the-row)), in
one object under `_meta["sh.uniji/items"]`, beside `sh.uniji/session`:

```json
{
  "sessionId": "claude:1:7f3a",
  "title": "Read the archive again",
  "cwd": "/home/user/shop",
  "_meta": {
    "sh.uniji/session": { "agent": "claude", "state": "idle" },
    "sh.uniji/items": { "items": [{
      "plugin": "changes",
      "id": "shop#41",
      "kind": "change_request",
      "name": "Pull request",
      "label": "shop #41",
      "url": "https://example.com/shop/pull/41",
      "state": { "word": "checks failing", "mark": "failed", "urgency": "blocked", "changed_at": 1798451000000 },
      "facts": [{ "label": "Checks", "value": "1 failed, 6 passed" }],
      "read_at": 1798452000000,
      "holds_for": 600000,
      "controls": [
        { "id": "failures", "type": "switch", "label": "Failing checks and conflicts",
          "group": "Wake this session for", "value": true },
        { "id": "send", "type": "button", "label": "Send the failure to the session" }
      ]
    }] }
  }
}
```

(`sh.uniji/session` is cut short here.)

- **An item is as published**, with the publishing `plugin` in place of `session_id`. `facts` and
  `controls` are absent when empty. `plugin` and `id` together name one item of a session.
- **The key is absent when the session has no item**, and never holds an empty list. A client
  reads a pushed row without it as a session whose items are gone.
- **Every row carries it**: `session/list`'s, and each `_sh.uniji/session/changed`. The daemon
  MUST send that notification for each session whose items a publication, or the end of a
  connection, moved. A row whose items did not move is not sent again.
- **The order** is by plugin name, then the plugin's own. Which item speaks for the session is
  the client's to work out, from `urgency`, `changed_at` and whether the reading still holds.
- **A client MUST accept a word it does not know**, showing `state.word`. It draws a plain glyph
  for the `kind`, no shape for the `mark`, ranks an unknown `urgency` last, and draws nothing for
  a control whose `type` it does not know.
- **A relayed daemon's rows keep theirs**, so the items its own plugins published show. Their
  controls do not work from here ([below](#invoke_control)).

### Among a session's references

A session's items are among [its references](./protocol/session-references.md), each of the kind
`item`: its `label` and its `url`, as `uri`, with which item it is under
`_meta["sh.uniji/item"]`:

```json
{ "kind": "item", "label": "shop #41", "uri": "https://example.com/shop/pull/41",
  "entryId": 41, "at": 1765000004000,
  "_meta": { "sh.uniji/item": { "plugin": "changes", "id": "shop#41" } } }
```

- **It carries no state.** A client reads that off the session's row, which is live, so a state
  that changes leaves the list up to date.
- **It stands for a link with its address**, and has that link's last mention. `entryId` and `at`
  are absent when no message names the item: a client then dates it by its `state.changed_at`.
- **It leaves with its plugin**, and a link it stood for is listed again.

### `invoke_control`

A **client** verb, sent when a person uses a control. It names the control as the row held it:

| Param | Type | Required | Meaning |
| --- | --- | --- | --- |
| `session_id` | string | yes | The session whose row held the item |
| `plugin` | string | yes | The item's `plugin` |
| `item` | string | yes | The item's `id` |
| `control` | string | yes | The control's `id` |
| `value` | boolean | for a `switch`, and never for a `button` | What to set the switch to |

```json
{ "jsonrpc": "2.0", "id": 9, "method": "invoke_control",
  "params": { "session_id": "claude:1:7f3a", "plugin": "changes", "item": "shop#41",
    "control": "failures", "value": false } }
```

The result is an empty object, sent once the plugin took it. The new value then comes on the row,
with the item the plugin publishes next, before or after the result. A client MUST NOT keep a
switch where the person put it when the row does not follow. Otherwise the answer is an error:

| Condition | Code | `message` |
| --- | --- | --- |
| The plugin refused | `CONTROL_REFUSED` (-31022) | The plugin's own sentence, one line of at most 200 characters, which a client shows as it is |
| No such item or control now, or its plugin is gone: nothing was asked | `UNKNOWN_CONTROL` (-31021) | For a log. A client says it in its own words |
| The plugin was asked and gave no answer in 20 seconds, or its connection ended first | `CONTROL_UNANSWERED` (-31023) | For a log, as above. What was asked may have been done |
| A `switch` without a boolean `value`, or a `button` with a `value` | `INVALID_PARAMS` (-32602) | |

```json
{ "jsonrpc": "2.0", "id": 9, "error": { "code": -31022, "message": "The session is archived." } }
```

None carries `data`. A session on a relayed server gets `UNKNOWN_CONTROL`, since this call is not
relayed. A client therefore SHOULD draw no control for a session whose agent is a relayed
server's ([servers.md](./protocol/servers.md)).

### `control_invoked`

The request the daemon then sends **only to the connection that published the item**: the client's
params without `plugin`.

```json
{ "jsonrpc": "2.0", "id": "request-3", "method": "control_invoked",
  "params": { "session_id": "claude:1:7f3a", "item": "shop#41", "control": "failures", "value": false } }
```

- **Any result takes it**, and the daemon reads nothing of it: an empty object will do.
- **An error refuses it.** Its `message` MUST be a sentence for the person, of which the first line
  is passed on, cut to 200 characters. Its code and `data` are not.
- **The plugin answers within 20 seconds**, short of the 30 a client waits on a request. Past that
  the daemon withdraws the request with `$/cancel_request` and its `requestId`, as it does when the
  client gives up, and drops a later answer.
- **A control waiting on its plugin holds up none of the client's other requests**, and two sent
  together may reach the plugin in either order: a client SHOULD wait for the answer before it
  sends the same control again.
- **A plugin that took a switch publishes its items again** with the new `value`. The daemon
  changes no item itself.

## Installing a push companion

`_sh.uniji/push/install` `{}` → `{ version }` asks a server that advertises
`sh.uniji/pushInstall` `{ source }` in `capabilities._meta` to install and enable
the companion it serves [push](./protocol/push.md) through, from `source`. The
daemon serves push itself and advertises neither, whatever it links. A server
that does stands in front of a host whose plugins are its own.

A client MUST name `source` to the person and have them confirm before sending
it, since the server's host then runs code from there. A server that does not
advertise it answers `METHOD_NOT_FOUND`, and so does any server to a `trusted`
connection.

- **On success** the server serves push from then on, and `version` is what
  `sh.uniji/push` declares. A connection keeps the capabilities it was greeted
  with, so a client reconnects to read `sh.uniji/push`.
- **On failure** (the source cannot be read, the host needs a restart to load
  the companion, or the companion does not answer once installed) the server
  answers `AGENT_UNAVAILABLE` with reason `agentFailed`, and the host's own
  words in `detail` for a client to show.
- **An install can take minutes**: the host fetches the companion, possibly more
  than once. A client SHOULD set it no request deadline, and leave a dead
  connection to its heartbeat.
