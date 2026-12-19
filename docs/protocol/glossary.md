# Glossary

The words these pages use in a sense of their own, and what each means. A word
ACP defines and the pages use as ACP does, such as *content block*, *tool call*
or *stop reason*, is ACP's, and is not repeated here.

## Parties

- **Agent.** What a server starts a session on: the program it speaks ACP, or
  another protocol, to, with the coding agent and model behind it
  ([overview.md](./overview.md#roles)).
- **Server**, or **agent server.** Whatever serves the Uniji protocol: the
  program that owns the sessions, starts the agents and keeps the transcripts.
  It plays ACP's agent role towards its clients. No page describes one server
  in particular.
- **Client.** A program that connects to a server to read and drive sessions.
- **Uniji client.** A client whose latest successful `initialize` carried
  `_meta["sh.uniji/initialize"]`. It receives the `sessions` topic and the
  events that belong to it; a client that sent none is an **ACP client**, served
  as ACP has it ([subscriptions.md](./subscriptions.md#what-a-connection-receives)).
- **Peer.** Either party on a connection. A rule about a message binds whoever
  sends it.

## Connections

- **Connection.** One transport link between a client and a server, from open
  to close ([transports.md](./transports.md)).
- **Promoted.** Said of a connection whose `initialize` succeeded. Before it, a
  server answers every request but `initialize` with an error; after it, the
  connection is served and receives events
  ([transports.md](./transports.md#connection-lifecycle)).
- **Capability.** A member of `initialize`'s answer that says a server serves
  something optional. A client offers only what is advertised
  ([extensibility.md](./extensibility.md)).

## Sessions

- **Session.** The server's, not the agent's: an id the server mints, a title,
  the agent it runs on, and a transcript the server keeps. The ACP session
  behind it can come and go while it stays listed
  ([session-setup.md](./session-setup.md)).
- **Bound.** Said of a session while an ACP session on its agent backs it.
  Only a bound session runs a turn. Creating a session binds it; closing or
  archiving it, or losing its agent, leaves it unbound until a prompt or a
  config option set on it **binds** it again. Reading a session never binds it
  ([session-setup.md](./session-setup.md#binding-at-a-glance)).
- **Active on a connection.** ACP's notion: a session is active on the
  connection that created, forked or resumed it there, until it closes it
  there. That connection receives the session's events and may prompt it
  ([session-setup.md](./session-setup.md#a-session-active-on-a-connection)).
- **Row.** One session as the list holds it: ACP's `SessionInfo`, with
  Uniji's members under `_meta["sh.uniji/session"]`. `session/list` answers
  rows, and `_sh.uniji/session/changed` pushes one whole when it changes
  ([session-state.md](./session-state.md#the-row)). `SessionInfo` is the
  type's name and *row* the pages' word for a value of it.
- **Sessions.** The list of sessions, and the topic that carries its rows.
- **Session state.** What a session is doing, the row's `state`: ACP's
  `running`, `requires_action` and `idle` while it is bound, Uniji's
  `_sh.uniji/asleep` and `_sh.uniji/lost` while it is not
  ([session-state.md](./session-state.md#state)).
- **Headline.** What a session is doing in one phrase, read off its latest
  transcript entry that has something to say
  ([session-state.md](./session-state.md#headline)).
- **Archived.** Filed away: a session with `archivedAt` set, still listed to a
  client that asks for archived sessions
  ([session-setup.md](./session-setup.md#archiving-a-session)).

## Turns

- **Turn.** Uniji's word for what ACP calls a session's foreground work: what
  the agent does for an inserted prompt, or of its own accord, until it stops.
  A turn starts with a `running` `state_update`, or a `requires_action` one
  for a turn the agent starts already waiting on a question, and ends with one
  `_sh.uniji/turn_end` entry followed by an `idle` `state_update` carrying its
  stop reason. The server numbers a session's turns from 0
  ([prompt-turn.md](./prompt-turn.md),
  [transcript.md](./transcript.md#turns)).
- **Accepted, queued, inserted.** The states of a prompt the server does not
  refuse. It is **inserted** when the server hands it to the agent, which is
  when its `user_message` entry is recorded and `session/prompt` is answered
  ([prompt-turn.md](./prompt-turn.md#accepted-queued-and-inserted)).
- **Steer.** A prompt delivered into the running turn rather than queued
  behind it ([steering.md](./steering.md)).
- **Question.** A permission request or an elicitation: something the agent
  asks a person, raised to every connection and answered by the first valid
  answer. It is **pending** until it is **resolved**, exactly once
  ([permissions.md](./permissions.md#the-life-of-a-request)).

## Transcripts and streams

- **Transcript.** The server's ordered record of a session, the same for every
  client ([transcript.md](./transcript.md)).
- **Entry.** One item of a transcript: a message, a tool call, a question, a
  turn's end. It has an `id` from 1, the `turn` it belongs to, its times, and a
  `body`. It grows by chunks and changes by patches, keeping its id
  ([transcript.md](./transcript.md#entries)).
- **Add, append, patch.** What a `session/update` does to an entry, its
  `sh.uniji/entry` `op`: add an entry whole, append a chunk to one, or patch
  some of its members ([transcript.md](./transcript.md#notifications)).
- **Record.** One step of what the server keeps of a session, in order: an
  entry added, a chunk appended or a patch applied. An entry can take many
  records. *To record* an entry is to add it to the transcript, which a server
  does before it sends it.
- **Topic.** A stream of events a connection receives: `session:<id>` for one
  session's events, `sessions` for the list's, `accounts` for account usage,
  `auth` for agents' sign-ins
  ([subscriptions.md](./subscriptions.md#topics)).
- **Follows.** A session's topic follows its activity: a connection receives a
  session's events while the session is active on it, with no subscription to
  ask for ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)).
- **`seq`.** The ordinal of a record on its topic. On `session:<id>` the first
  record is 1. A `seq` is not an entry's id: a chunk or a patch takes a new
  `seq` and no new id ([subscriptions.md](./subscriptions.md#sequence-numbers)).
- **Snapshot.** A session's transcript as `_sh.uniji/session/open` answers it,
  with the last `seq` it reflects, so a client can tell which live events it
  already holds
  ([subscriptions.md](./subscriptions.md#reconciling-a-snapshot-with-the-live-stream)).

## The specification

- **Extension names.** Uniji's methods and values are named `_sh.uniji/<name>`,
  and its keys under `_meta` `sh.uniji/<name>`, in the places ACP leaves for
  extensions ([extensibility.md](./extensibility.md)).
- **Departure.** A place where the protocol deliberately differs from ACP,
  listed with its reason in [departures.md](./departures.md).
- **Divergence.** A note where a server does not yet honour a rule, saying what
  such a server does instead ([README.md](./README.md#conventions)).
- **Frame.** One whole JSON-RPC message. The
  [canonical frames](./schema.md#the-canonical-frames) are shape fixtures; the
  [worked session](./worked-session.md) is one session's frames.

## Words the pages do not use

A reader may meet these words elsewhere. The pages say instead:

| Word | The pages say |
| --- | --- |
| `backend` | *server*, for what speaks this protocol; *agent*, or *the agent's side*, for what is behind it. The wire keeps it in `sh.uniji/backends` and `backend`, which name [listed servers](./servers.md) |
| `translator` | *server*: a program that serves this protocol in front of another is one more server |
| `adapter host` | nothing: how a server runs its agents is its own, and no page specifies it |
| `paired device` | *client* |
| `companion` | nothing: it belongs to a plugin surface specified apart from this protocol |
| `summary`, for a session | *row* |
