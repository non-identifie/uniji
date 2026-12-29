# Architecture

How the code in this repository is put together: the crates, the seams between them, and
the path one turn takes from a client's prompt to the frames a client draws. The wire
itself is specified in [protocol/](./protocol/README.md); this page is about the code
that speaks it.

## The shape in one paragraph

The daemon is an ACP client towards agents and a server towards Uniji clients. It starts
each agent's ACP adapter under an adapter host, a process that outlives the daemon, and
talks ACP to it over a Unix socket. It folds what the agent sends into a transcript,
appends every entry to the session's file, and pushes each change to every connected
client over the Uniji protocol, on a Unix socket and, when given an address, on
WebSocket. The terminal client and the command line are two such clients. Both reach
the daemon through one client library, which can follow several servers at once and
merge their session lists.

## The crates

Eleven crates make up the `uniji` binary, from the wire up; `uniji-translator` ships beside it and `uniji-github` is installed apart. Size is a rough T-shirt over `src/`, tests excluded:
S under 5,000 lines, M up to 15,000, L up to 30,000, XL beyond.

| Crate | Owns | Size |
| --- | --- | --- |
| `uniji-protocol` | The wire: the JSON-RPC envelope, every request, response and notification, transcript entries, error codes, and the wire's time unit, milliseconds since the epoch. Generates the JSON Schema. | M |
| `uniji-config` | What is read from disk: `config.toml`, the declared adapters and backends, credentials, where an instance keeps its data. | S |
| `uniji-server` | The half of a server that does not depend on what backs it: transports and framing, device pairing and listener credentials, the ACP fold, delivery order, model and usage rules, the `Backend` trait and a connection loop over it. | L |
| `uniji-usage` | Account sources: reading each provider's allowance from an outside command. | S |
| `uniji-adapter-host` | The adapter host: the process that holds one adapter outside the daemon and relays its stdio, its handshake with the daemon, and the daemon's side of starting, reaching and acknowledging a host. | S |
| `uniji-ahp` | A translator in front of an Agent Host Protocol host: a `Backend` over `uniji-server`, which the command line links and runs in-process, behind an in-memory pipe. | M |
| `uniji-daemon` | The daemon: the ACP connection, turns, asks, the session file, worktrees, files, push, and the `Backend` its connections are served through. | XL |
| `uniji-client` | Reaching a server: finding or starting the local daemon, the links (Unix socket, WebSocket, a child process over `ssh`), the handshake, the merge of several servers' lists, and the fold of the open session. | M |
| `uniji-tui` | The terminal client: the shell's state, the session list, the transcript's rows, the composer. | L |
| `uniji-cli` | The command line: what the arguments mean and which crate they reach. `run_with` is where another build links extensions in. | L |
| `uniji-translator` | A second binary, released beside `uniji`: the translators that serve the Uniji protocol from another daemon's sessions. The command line starts it as a child process, one per server it relays or connects to. | S |
| `uniji-plugins` | The experimental [plugin surface](./plugin-protocol.md), linked into the daemon through [the extension seam](#the-extension-seam): the plugins' processes, and the commands, hooks and items they contribute. | M |
| `uniji-github` | A plugin, built as a program of its own and installed apart: which session owns which GitHub pull request, and what wakes it. The daemon starts it once a person approves it. | M |
| `uniji` | The binary: an async runtime around `uniji_cli::run_with`, which it hands the plugin surface. | S |

An arrow reads "depends on". Left out to keep it readable: every crate below `uniji`
but `uniji-config` and `uniji-adapter-host` also depends on `uniji-protocol`, the terminal
client and the command line also depend on `uniji-config`, and the command line on
`uniji-adapter-host`, whose `uniji agent-host` stages it runs.

```mermaid
flowchart TD
    uniji --> cli[uniji-cli]
    uniji --> plugins[uniji-plugins]
    plugins --> daemon
    plugins --> config
    cli --> tui[uniji-tui]
    cli --> daemon[uniji-daemon]
    cli --> client[uniji-client]
    cli --> server[uniji-server]
    cli --> ahp[uniji-ahp]
    ahp --> server
    tui --> client
    daemon --> host[uniji-adapter-host]
    daemon --> usage[uniji-usage]
    daemon --> server
    daemon --> config[uniji-config]
    daemon --> client
    host --> server
    host --> config
    client --> config
    server --> protocol[uniji-protocol]
```

Outside their tests, `uniji-client` and `uniji-tui` depend on neither the daemon nor the
server crate. The daemon depends on `uniji-client` only to relay the servers marked for it,
through its hub. `uniji-config` depends on no other Uniji crate: it reads the declared
adapters into a type of its own, which the daemon maps to what it advertises. Every crate's Rust API carries no stability promise; what a release
promises is the wire and the command line, within the beta's limits: the wire and the
session files change between releases, so clients and the daemon are upgraded together,
and the `uniji session` verbs are experimental.

## The seams

### The listener

The daemon always listens on a Unix socket, private to its user, and on WebSocket when
given an address (`--listen` or `listener.address`); a bare port binds loopback. Both
hand a connection to `uniji-server`'s connection loop with the daemon as its backend, so a
socket client and a phone are served by one implementation, the one every translator uses.

On WebSocket, `uniji-server`'s `http` reads the request head. A `POST /pair`
trades a pairing code for a device token over plain HTTP and closes. Anything else is a
protocol upgrade, which `uniji-server`'s `pair` admits only with a known device token. Device tokens live in a store the
command line writes (`uniji pair`) and the daemon watches, so a revoked device is cut
off without a restart.

Beside a WebSocket listener, the daemon binds a second one on `127.0.0.1`, at the next
port, whatever address the first binds. It serves only the MCP endpoints, the tools the
daemon hands its agents, over HTTP.

### The adapter hosts

An agent's adapter does not run under the daemon. The daemon starts `uniji agent-host
launch`, which starts a host in a session of its own and exits once it is ready. The
host starts the adapter as its child and relays its stdio to a Unix socket under the
data directory, one per adapter and generation. Both halves live in `uniji-adapter-host`, which knows
nothing of the daemon: the `uniji agent-host` stages, and the daemon's side of starting
one, attaching to it and acknowledging what it relayed.

Between them the daemon and the host speak ACP, plus methods of their own: attach,
resume, acknowledge, and the news of a turn that ended or an adapter that exited while
no daemon was attached. The host keeps a replay buffer of what the daemon has not
yet acknowledged as written to disk and a ledger of requests still open, so a daemon
that restarts mid-turn attaches to the same host, receives what it missed and carries
the turn on. A host with no daemon and nothing left unanswered ends itself after ten
minutes.

`uniji run --ephemeral` is the one path that starts an adapter directly, with no host.

### The ACP connection and the fold

`uniji-daemon`'s `acp` module holds one task per session that takes prompts in order
and runs each turn against the agent over the host's socket. What the agent sends back
goes through `uniji-server`'s `fold`, which turns ACP `session/update` notifications into
transcript entries and session changes (a mode, config options, usage, commands, a
title). The fold writes only through `TranscriptSink`; the daemon implements it as
`DaemonSink`, over its own state.

Permission requests and elicitations are not folded: they stay in the daemon, which
holds each until a client answers it.

### The session file

Each session is one append-only JSON Lines file under the data directory: a header,
then one record per entry, and later records that patch earlier ones. The stored types
are in `uniji-daemon`'s `stored` module; the writing and the per-file sequence lock
are in its `transcript` module. On start, `restore` reads every file back and rebuilds
the session list, and the daemon reattaches to the hosts still running: a turn whose host
survived carries on, and one cut off with its host is closed as cancelled. The file's schema is generated
beside the crate, and the gate refuses a change an older file would not survive.

### The extension seam

`DaemonExtension` lets another build add to the daemon in-process: take over methods,
answer `initialize` with a capability, gate admission, hand agents extra MCP servers,
annotate entries, and hear of a fork, a rewind, a delete or a close. The released `uniji`
links one, `uniji-plugins`, which serves the experimental
[plugin surface](./plugin-protocol.md). `uniji_cli::run_with` takes the factories, so a build that wants
others passes them there. The seam carries no stability promise and is not
part of the protocol.

### The `Backend` seam

Every server is a `Backend` (handshake facts, one method per verb, the event streams), and
`uniji-server`'s `serve` runs the connection loop, framing and ordering over it. The daemon
implements it in its `backend` module, and so does each translator. What the daemon needs
that a translator does not is a hook on the trait with a default: who a connection is and
what it may send, a bound on its writes, notices and work owed after a reply, and the
stopping notice.

### The client side

`uniji-client` connects to the instance's daemon, starting it when nothing listens, and
checks that a daemon already listening runs what the client asked for. Its `Merge`
holds one link per declared server, merges their session lists by the rules every
client shares (a session is named by its server and its id, a lost link keeps its rows
as last known, a capability is offered only where it is advertised), and folds what the
open session's server pushes into one transcript. `uniji-tui` and `uniji-cli` are built
on it.

## The path of a turn

1. **The terminal client sends.** The composer's text becomes a `session/prompt`
   request, which `Merge` writes to the link of the session's server.
2. **The connection admits it.** `serve` reads the line, puts the prompt in its
   session's lane so effects keep their order, checks for a repeated submission, and
   holds the answer back.
3. **The prompt is handed over.** The session's turn control counts it, the session row
   is published, and the prompt goes to the session's task in `acp`.
4. **The turn starts.** That task writes the user's message to the session file,
   answers `session/prompt` with the message's id, and sends an ACP `session/prompt`
   to the agent through the host.
5. **The agent streams.** Each `session/update` from the agent goes through the fold
   into the transcript: an entry is added, appended to or patched, written to the
   session file, then published. Only then is the host told it may drop the update
   from its replay buffer.
6. **The turn ends.** The agent's answer to its `session/prompt` ends the turn. The
   daemon links the files the turn touched, writes a turn-end entry and publishes a
   state update that frees the composer.
7. **The daemon pushes.** Each connection's forwarder in `serve` reads the published changes in
   order, judges which this connection should receive, and writes each as a
   notification. A transcript change is a `session/update` whose `_meta` says whether
   it adds, appends to or patches an entry; the same method carries turn state, and a
   changed session row goes as `session/changed`.
8. **The client folds and draws.** `Merge` folds the notification into the open
   session's transcript, dropping anything at or below the sequence it holds, and the
   terminal client redraws the rows that changed.

A turn the agent starts on its own, with no prompt, follows the same path from step 5,
and ends on the signals described in [prompt-turn.md](./protocol/prompt-turn.md).
