# Session config options

An agent can declare settings for a session: a model, a mode, a reasoning
level, a toggle. A server relays them. This is the one part of the protocol
where the vocabulary belongs to the **agent**, not to Uniji: the protocol names
no models, modes or reasoning levels. The agent declares a set of options, the
server passes them to clients, a client picks a value, and the server passes
the choice back to the agent. A server MAY rearrange how a `model` select is
presented, never which model a pick reaches.

The Uniji protocol carries ACP's
[session config options](https://agentclientprotocol.com/protocol/v2/session-config-options):
an option, its set request and the set's value are ACP v2's own types, so
every one of them is a valid ACP value, and what their members mean is ACP's.
This page specifies only what Uniji adds: marks on a choice and on an option,
a preview before a session exists, options a session cannot change, and the set
outliving the agent. A change reaches every connection the session is active
on as ACP's [`config_option_update`](#config_option_update), with the whole set
and no `sh.uniji/entry`, because options are session state rather than history.

## The option set

A session's options travel as one ordered array of ACP's `SessionConfigOption`
objects, as in ACP's
[initial state](https://agentclientprotocol.com/protocol/v2/session-config-options#initial-state).
The array always carries the **whole** set, never a delta.

- The result of [`session/new`](./session-setup.md#creating-a-session) carries
  the options the agent declared when the session was created.
- The results of [`_sh.uniji/session/open`](./session-setup.md#opening-a-session)
  and [`session/resume`](./session-setup.md#resuming-a-session) carry the
  options as they are now.
- Every later change arrives as a
  [`config_option_update`](#config_option_update).
- Before a session exists, [`session/options`](#before-a-session-exists)
  carries the options a new one would start with, where the server serves it.

In each of those results, `configOptions` is left out when the set is empty. A
client MUST read a missing `configOptions` as an empty set. An empty set is an
ordinary session: most agents declare nothing. A client MUST NOT treat an
empty set as an error, and SHOULD show no picker for it.

A Uniji client accepts every option type ACP defines, booleans included.

## Option shape

An option is ACP's
[`ConfigOption`](https://agentclientprotocol.com/protocol/v2/session-config-options#sessionconfigoption):
a [`select`](https://agentclientprotocol.com/protocol/v2/session-config-options#grouped-select-options),
whose choices are flat or in one level of groups, or a
[`boolean`](https://agentclientprotocol.com/protocol/v2/session-config-options#boolean-config-options).
Uniji adds these rules:

- A server MUST keep groups as groups and MUST NOT flatten them, because the
  headings are the agent's own words about its values.
- Groups are a presentation hint. A server that derives a select from an
  agent with no groups of its own MAY group the choices it derives, such as
  current models apart from older ones, and the headings are then the server's
  words. A client MAY draw a group collapsed or nested under another by its own
  reading, and MUST still offer every choice.
- A select's choices come in declared order, across its groups when it has
  them, and a client SHOULD show them in it, as it shows the options in ACP's
  [order](https://agentclientprotocol.com/protocol/v2/session-config-options#option-ordering).
  The choices' order carries no meaning except under one category:
- In a select whose `category` is `thought_level`, choices run from the least
  reasoning to the most, and a client MAY read a choice's rank from its
  position, for example to draw a level it does not know by name. A choice
  that names no level, such as one leaving the agent's default in place, comes
  before them, and a client cannot tell it from the lowest level. A server that
  derives the select itself MUST order it so. A server that relays an agent's select MUST
  NOT reorder it, so there the order is the agent's, which ACP asks to run
  from lowest to highest
  ([Option categories](https://agentclientprotocol.com/protocol/v2/session-config-options#option-categories)).

### The marks a client reads

ACP marks no choice as a default, a recommendation or a rung of a ladder, in v2
or its draft as of 2026-10-18, so Uniji annotates a choice under
`_meta["sh.uniji/choice"]` ([extensibility.md](./extensibility.md)). Each mark
is read by the same rules: only `true`, or for `ladder` and `effort` a string, marks a
choice; at most one choice of a select carries `default`, or of each group of a
`model` select grouped by vendor, and at most one
`recommended`; `effort` may sit on many choices; and a client MUST read a missing mark,
or any other value, as the fact being unknown, never as its absence. One choice
MAY carry several marks. The one mark on an option itself,
`_meta["sh.uniji/option"].readOnly`, is under
[Options a session cannot change](#options-a-session-cannot-change).

| `sh.uniji/choice` | Type | Default | Limit |
| --- | --- | --- | --- |
| `default` | boolean | absent: unknown | at most one per select, or per vendor group of a `model` select |
| `recommended` | boolean | absent: unknown | at most one per select |
| `ladder` | string | absent: unknown | |
| `effort` | string | absent: unknown | |

- **`default`** is the value the agent starts at when none is chosen, such as
  a model's default reasoning level. It says nothing about the current value. A
  server that derives a select from an agent naming its default SHOULD mark it,
  on the level that is the default where the agent names one, else on the
  choice that names no level.
  A `model` select grouped by vendor MAY carry one `default` per group: the
  model that vendor's family starts on, which choosing the vendor selects.

```json
{ "value": "medium", "name": "Medium", "_meta": { "sh.uniji/choice": { "default": true } } }
```

- **`recommended`**, in a `thought_level` select, is the level advised for the
  session's model; in a `model` select, it is the model the agent advises, the
  one its own default stands for. It is a separate fact from the default: a
  model can start below the level advised for it. A server MUST keep a
  recommendation the agent already marked, and MAY mark one
  from its own knowledge where none is marked. A server that marks none says
  nothing about whether advice exists.

```json
{ "value": "high", "name": "High", "_meta": { "sh.uniji/choice": { "recommended": true } } }
```

- **`ladder`** marks a stop on a `model` select ranked from the cheapest and
  least capable model to the most, its value the family name a client shows
  at the stop. A select whose stops carry the mark is a ladder, its stops in
  rank order; a client MUST read a select with no `ladder` mark as a plain
  list. Which models a server ranks, and how it groups the rest, is the
  server's.

```json
{ "value": "provider-a:model-large-2", "name": "Large 2", "_meta": { "sh.uniji/choice": { "ladder": "Large" } } }
```

- **`effort`**, on a `model` choice, is that model's default effort, drawn
  faint beside the row: the agent's own where it declares one, else the level
  the server knows the vendor advises, in the words of the level select where
  it offers that level. It is absent when the server knows neither. It is not the session's current level, and many choices of one select
  may carry it. A client MUST read a missing mark, or any value that is not a
  string, as no word beside the row.

```json
{ "value": "provider-a:model-large", "name": "Large", "_meta": { "sh.uniji/choice": { "effort": "Medium" } } }
```

### Categories

`category` is ACP's
[category](https://agentclientprotocol.com/protocol/v2/session-config-options#option-categories),
a display hint a client never depends on for correctness. Uniji defines no
category of its own and names no option: an option an agent adds, such as a
speed toggle or a persona, reaches a client as an option like any other, drawn
by its `type`.

- A server MUST pass `category` through unchanged, including values it does
  not recognise.
- A client MUST show an option with an unknown or missing category using its
  generic rendering. It MUST NOT drop the option.

### Unknown shapes

An option whose `type` is neither `select` nor `boolean` is a custom or future
shape, which ACP asks a receiver to
[preserve](https://agentclientprotocol.com/protocol/v2/session-config-options#default-values-and-graceful-degradation).
A server MUST keep that option and MUST NOT drop it. The option reaches
clients with its `configId`, `name`, `description`, `category` and `type`
spelled as usual. Every other field the agent sent is **relayed exactly as
the agent wrote it**.

```json
{ "configId": "budget", "name": "Token budget", "type": "_example_slider", "currentValue": 42, "max": 100 }
```

- A client that understands the shape MAY use it.
- A client that does not understand it SHOULD still show the option's `name`,
  and MUST leave it out of any value it sends back.
- A `type` of `select` or `boolean` is always a modelled shape. A server MUST
  NOT take a malformed `select` or `boolean` as an unknown shape.
- If a server cannot read a declared option at all, it drops that option and
  keeps the others. One bad option costs only that option, never the whole set
  or the session.

## Setting an option

A client changes an option with ACP's
[`session/set_config_option`](https://agentclientprotocol.com/protocol/v2/session-config-options#from-the-client),
and the result is ACP's: the session's **whole** option set after the change.

```json
{ "jsonrpc": "2.0", "id": 1, "method": "session/set_config_option",
  "params": { "sessionId": "s1", "configId": "model", "type": "id", "value": "fast" } }
```

| `session/set_config_option` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | a session active on the connection |
| `configId` | params | string | required | |
| `type` | params | string | required | `id` for a select, `boolean`, or an unknown shape's own |
| `value` | params | any | required | |
| `_meta["sh.uniji/sessionSetConfigOption"]` | params | object | every member absent | [below](#a-set-the-agent-holds) |
| `configOptions` | result | array of `SessionConfigOption` | required | |

Uniji adds these rules:

- **A server does not validate the request.** It MUST NOT reject a
  `configId` or `value` because it does not recognise it. Whether the option
  exists and whether the value is allowed are for the agent to decide.
- **The request is accepted in any session state.** ACP lets an option be
  changed "at any point during a session", so a server MUST NOT hold back or
  refuse a set because a turn is running. A change that waited for the turn
  to end would silently miss the turn the person was watching.
- **An unbound session is bound first.** If no agent is bound to the session,
  the server binds one before it relays the set, as a prompt would.
- **The result replaces the whole set.** A server MUST replace its record
  with the set the agent returns. A client MUST replace its view with the
  `configOptions` in the result, and MUST NOT patch only the option it set,
  since one change can move others.
- **Everyone else is told.** After a successful set, a server MUST send
  a `config_option_update` with the same set. The client that made the set
  receives it too.

Errors:

| Condition | Code |
| --- | --- |
| `sessionId` is not in the session list | `RESOURCE_NOT_FOUND` (-32002) |
| No agent could be bound: the server no longer declares it, or it cannot start | `AGENT_UNAVAILABLE` (-31004), reason `notConfigured` or `cannotRun` |
| The agent bound would run none of the hooks the server holds its tool calls to | `AGENT_UNAVAILABLE` (-31004), reason `hooksNotLoaded` |
| The agent's connection closed before it answered | `AGENT_UNAVAILABLE` (-31004), reason `unreachable` |
| The agent needs a login | `AUTH_REQUIRED` (-32000), relayed |
| The agent refuses the set | `INVALID_PARAMS` (-32602), reason `optionRefused` |

**An agent refusing the set is not the same as the agent being unavailable.**
A server answers any error the agent returns, other than a login it needs,
as `INVALID_PARAMS` (-32602) carrying the agent's message, whatever code the
agent used: an agent may refuse with `INTERNAL_ERROR` (-32603), so the agent's
code cannot say whether it refused. `AGENT_UNAVAILABLE` (-31004) means the
server has no working connection to the agent ([errors.md](./errors.md)).

A client MAY set an option of an [unknown shape](#unknown-shapes) that it
understands, with the `type` that shape takes, which ACP's request carries as
a custom value. A server relays `type` and `value` without inspecting them,
whatever JSON type `value` has. An agent that cannot take it refuses the set.

### A set the agent holds

An agent may take a value only once a person has confirmed it: a model that
costs more, or one that re-reads a long session uncached. The server refuses
the set as `optionRefused`, with the agent's words in `detail` and a `confirm`
beside it:

```json
{ "code": -32602, "message": "…",
  "data": { "reason": "optionRefused", "detail": "This session holds ~144,307 tokens…",
            "confirm": "9f2c" } }
```

A client that has shown `detail` to a person, and had their yes, sends the same
set again with that `confirm`:

```json
{ "jsonrpc": "2.0", "id": 2, "method": "session/set_config_option",
  "params": { "sessionId": "s1", "configId": "model", "type": "id", "value": "large",
              "_meta": { "sh.uniji/sessionSetConfigOption": { "confirm": "9f2c" } } } }
```

| `sh.uniji/sessionSetConfigOption` | Type | Default | Limit |
| --- | --- | --- | --- |
| `confirm` | string | absent: nothing is confirmed | the refusal's own, opaque |

- A client MUST NOT send a `confirm` no person agreed to, and MUST send it only
  with the `configId` and `value` it was given for.
- A server MAY refuse the second set with a new `confirm`, when what was
  confirmed no longer stands. The client asks again.
- A client that does not read `confirm` shows a refusal, and the option stays
  where it was.

### Options a session cannot change

Some agents fix an option once the session exists: a task whose model is
chosen when it is created, or an agent with no way to switch models. ACP has
no read-only flag, so Uniji marks the option:

```json
{ "configId": "fast", "name": "Fast mode", "type": "boolean", "currentValue": true,
  "_meta": { "sh.uniji/option": { "readOnly": true } } }
```

| `sh.uniji/option` | Type | Default | Limit |
| --- | --- | --- | --- |
| `readOnly` | boolean | `false`: the session can change it | |

- An option the session cannot change MUST carry
  `_meta["sh.uniji/option"].readOnly: true`, and keeps its own type: a `boolean`
  stays a `boolean`, and a `select` stays a `select`.
- A server MUST NOT list a choice that a set would not apply, so a read-only
  `select` lists its current value alone. An agent that accepts a set and
  ignores it is the case this rule exists for: the client would show a value the
  session is not running with.
- A client SHOULD draw a read-only option, and a select of one choice, as a
  setting it shows and does not offer to change. Only `true` marks an option,
  and a client MUST read a missing mark, or any other value, as an option the
  session can change.
- The same option MAY carry no mark in the
  [preview](#before-a-session-exists) and one in the session. That is an
  option fixed at creation, and the preview is where it is chosen.

A set naming a read-only option is the agent's to refuse, as any other set is.

## Before a session exists

A person picks a model or a mode while creating a session, before any agent
has declared anything. A client asks with ACP's `session/options` and starts the session with ACP's `configOptions` on
[`session/new`](./session-setup.md#creating-a-session), as
[starting values](#starting-values). Uniji adds one thing to
each: the agent, and on the preview the starting values, which let a preview
follow a choice.

A server that serves both declares ACP's `capabilities.session.options`, `{}`,
in `initialize`'s result ([initialization.md](./initialization.md)). A server
whose preview takes an agent and starting values also declares
`capabilities.session._meta["sh.uniji/sessionOptions"]`, `{}`.

- A server that does not declare `options` MUST answer `session/options` with
  `METHOD_NOT_FOUND` (-32601), and a client MUST NOT send `configOptions` on
  `session/new`, `session/resume` or `session/fork` to it. A client learns a session's options from
  `session/new`'s result instead, and changes them afterwards.
- A client MUST NOT send starting values on a preview to a server that does
  not declare `_meta["sh.uniji/sessionOptions"]`; that server answers the
  preview for the agent and `cwd` alone.

### `session/options`

| `session/options` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `cwd` | params | string | the server's choice | as on `session/new` | Where ACP requires it ([D1](./departures.md#d1)). Options can depend on the directory, through its project configuration |
| `additionalDirectories` | params | array of strings | `[]` | as on `session/new` | Passed to an agent that takes them, refused otherwise ([session-setup.md](./session-setup.md#mcp-servers-and-directories)) |
| `sessionId` | params | string | absent: a new session's set | a listed session | Asks for that session's current set rather than a new session's |
| `_meta["sh.uniji/sessionOptions"]` | params | object | every member absent | | Below |
| `configOptions` | result | array of `SessionConfigOption` | `[]` | | The set a `session/new` with the same params would start with |
| `availableCommands` | result | array of `AvailableCommand` | `[]` | | The commands its session is expected to offer |

| `sh.uniji/sessionOptions` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `agent` | string | the default agent | as on `session/new` | The agent previewed |
| `configOptions` | array of `{configId, type, value}` | `[]` | | [Starting values](#starting-values), as `session/new` would take them |

```json
{ "jsonrpc": "2.0", "id": 2, "method": "session/options",
  "params": { "cwd": "/work/project",
              "_meta": { "sh.uniji/sessionOptions": { "agent": "agent-a" } } } }
```

The result is ACP's `{configOptions?, availableCommands?}`: the whole set a
`session/new` with the same params would start with, each option at the
value it would start at, and the commands its session is expected to offer.
As everywhere on this page, a missing `configOptions` is an empty set, and a
missing `availableCommands` is no commands.

- The agent and `cwd` are checked as `session/new` checks them, with the
  same errors: `INVALID_PARAMS` with reason `unknownAgent`, `noDefault` or
  `cwdUnavailable`. An agent that cannot be reached is `AGENT_UNAVAILABLE`
  (-31004), reason `cannotRun`, `noProvider`, `unreachable` or `agentFailed`.
- The call creates no session. Nothing it does is listed, published or
  persisted.
- The preview is a forecast. A session's own set, from its `session/new`
  result on, is the authority on what it offers.
- An empty preview promises nothing about the session: a server with no way
  to ask answers with an empty set.

**`availableCommands`** lets a client offer `/` before the first prompt. No
agent lists its commands without a session, so it is a forecast, answered
from a record: the latest non-empty list a session of the same agent
announced, in its `session/new` result or an `available_commands_update`, for
the same `cwd`, else the agent's latest in any directory, else none. An
empty list never replaces a record, since a `session/new` sent before the
agent announced its commands carries none. Starting values do not affect it.
A session's own `availableCommands`, from `session/new`'s result on, is the
authority.

**Starting values** are what let a preview follow a choice. Choosing a model
can replace the reasoning levels on offer, so a client that changes a value in
its new-session sheet SHOULD preview again with the values chosen so far, and
offer what that answer lists. A server MUST apply them as `session/new`
would, in array order, and a value it would not take leaves its option at the
agent's choice in the answer too. A value that moves the `model`-category
select also moves the recommended level: the answer drops every
`thought_level` recommendation the set carried, the agent's included, since
each was for the model it was declared at, and marks the level advised for the
new model, or none.

**A record.** A server MAY answer from a record rather than asking the agent
each time. The record is what a session declared **when it was created**, for
the same agent, `cwd` and starting values, never a set a session reached
later by a change. A server SHOULD replace it whenever a new session declares
one. With no record for the `cwd`, it MAY answer the most recent record for
the same agent and starting values in another directory, and with none for
those values, the agent's most recent record with the values applied where
it lists them.

**A session's current set.** A `session/options` naming a `sessionId` is
answered with that session's options and commands as `_sh.uniji/session/open`
would read them; the agent and starting values are ignored. A session the
server does not hold is `RESOURCE_NOT_FOUND` (-32002). A server that cannot read
a session's set without binding it MAY refuse the `sessionId` of a session it
holds, and of no other, with `INVALID_PARAMS` (-32602).

### Starting values

`session/new`, `session/resume` and `session/fork` take ACP's optional
`configOptions`, an array of `{configId, type, value}`, under ACP's
[initial-value rules](https://agentclientprotocol.com/protocol/v2/draft/session-config-options#initial-values):
what fails the request with `INVALID_PARAMS` (-32602), what is ignored, the
order values apply in, when a resume applies them, and which connections hear
of them.

```json
{ "jsonrpc": "2.0", "id": 3, "method": "session/new",
  "params": { "cwd": "/work/project",
              "configOptions": [ { "configId": "model", "type": "id", "value": "fast" } ],
              "_meta": { "sh.uniji/sessionNew": { "agent": "agent-a" } } } }
```

Uniji adds these rules:

- **A custom value `type` is relayed**, as a [set](#setting-an-option) relays
  it, so a server never refuses a value for its `type` alone. A value the agent
  does not take is ignored, as ACP ignores a refused one.
- **One rule for every server.** The refusals are checked before the server
  asks the agent for anything, so a refused request creates, resumes or forks
  nothing.
- **A value reaches the agent before the session's first turn.** A server MAY
  pass the values to the agent as part of creating the session, or set them one
  by one straight after.
- **The requester is told by the result.** As ACP has, a server SHOULD NOT
  send the connection that made the request a `config_option_update` the values
  raise.
- **Other connections are told** with a `config_option_update`, as for any
  change ([below](#config_option_update)).

## `config_option_update`

A server sends ACP's `session/update` `config_option_update` to every
connection the session is active on ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection))
whenever a session's option set changes, for any reason:

- a client set an option;
- the agent changed an option itself;
- a bind declared a set, for example when the first prompt after a restart
  binds an agent.

```json
{ "jsonrpc": "2.0", "method": "session/update",
  "params": { "sessionId": "s1",
    "update": { "sessionUpdate": "config_option_update", "configOptions": [] },
    "_meta": { "sh.uniji/seq": { "seq": 19, "topic": "session:s1" } } } }
```

- `configOptions` MUST be the whole set as it is after the change. A change
  the server recorded is sequenced ([subscriptions.md](./subscriptions.md)).
- A client MUST replace its view of the session's options with it.
- The update belongs to the session's topic, `session:<id>`, and not to
  `sessions` ([subscriptions.md](./subscriptions.md)). A client that shows a
  session's options keeps them up to date by subscribing to that session.
- A bind that declares an empty set sends no notification.

### Agent-initiated changes

An agent can change its own options at any time, including in the middle of a
turn, and reports it with ACP's
[`config_option_update`](https://agentclientprotocol.com/protocol/v2/session-config-options#from-the-agent).
A server MUST fold it into its record and send the whole set as a
`config_option_update`.
It is not a transcript entry: options describe what the session is configured
as, not something that happened in the conversation.

## Modes

ACP v2 has no separate session modes: a mode is a config option whose
`category` is `mode`, as ACP's
[migration guide](https://agentclientprotocol.com/protocol/v2/migration#session-modes-become-config-options)
puts it. A server whose agent still declares modes the older way presents
them as such an option and routes a set of it to whatever the agent
expects, so a client sees one vocabulary.

## Across close and restart

- **Close.** [`session/close`](./session-setup.md#closing-a-session) releases
  the agent but keeps the session's options. A closed session keeps offering
  the set it had.
- **Restart.** A server that keeps sessions across a restart offers, for a
  restored session, the last set it recorded, with the values as they were,
  even though no agent is bound yet.
- **Rebind.** The next bind replaces the replayed set with whatever the agent
  declares then, whether it binds with a new session, by loading the old one or
  by forking it for a rewind. If a load declares nothing at all, the server
  keeps the replayed set and does not empty it.
- **Kept choices.** An agent binding again may declare its own defaults
  rather than what the session had chosen. So after the bind, a server sets
  back each value the replayed set had chosen that the new declaration still
  offers at another value, the model first since a model can reset the levels
  it offers. A value the agent refuses is left at the agent's.

A replayed set can be out of date in the same way the transcript beside it can
be. A client SHOULD treat it as the session's last known configuration.

**Coming back.** A client that reconnects reads the current option set from
`_sh.uniji/session/open`, and drops a `config_option_update` at or below that
snapshot's `seq`
([subscriptions.md](./subscriptions.md#reconciling-a-snapshot-with-the-live-stream)).
