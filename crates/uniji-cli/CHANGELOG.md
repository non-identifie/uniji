# Changelog

## Unreleased

- `uniji server add -` reads the `uniji://server/add` link from the first line of stdin, so one that
  carries a token stays out of the process list.
- `uniji config check` prints `explain.agent` and `explain.model` when the file sets them.
- `ServerKind::vscode` is this machine's VS Code, relayed by default, and `ServerKind::present`
  finds a kind that has no port to answer on (**breaking**: a literal names it).
- `uniji server add --kind vscode` takes no `--address`, and `uniji server discover` lists VS Code
  when it is installed. `discover::Found` holds where a server listens in `listens`, a `Listens`
  that is `None` for VS Code, and `address` and `port` are `null` for it in `--json`
  (**breaking**).
- The daemon logs nothing of the WebSocket library, whose lines hold the URLs it connects to.
- `session::named`, `session::every`, `session::is_archived` and `InstanceArgs`: what a verb a build
  adds needs to read the daemon's sessions, in the instance it was started for.
- `uniji session tail --turns <N>` prints the last N turns, a running one marked, with a line per
  tool call. The session server's `read_reply` takes `turns` too, and answers at most 50,000
  characters, saying what it cut. `session::tail` takes the turns asked for (**breaking**).
- `uniji session answer <ID>` prints what a session waits on a person for and answers it, by option,
  by form field, or declined or dismissed. It is refused inside a session (exit `6`), and a request
  no longer pending exits `11`, a new kind, `notPending`. `session::requests` and `session::answer`
  are the verb.
- The session server's `get_session` reads one session's details, the caller's without an `id`:
  state, last error, settings, usage, checkout, parent and background work.
- `uniji session set [ID]` changes a session's model, effort, mode or any other option, a running
  one's included, and exits 6 on a value only a person can confirm. `session::set` is the verb.
- The session server's `configure_session` changes the same options, the caller's own without an
  `id`.
- The session server's tools refuse an argument they do not take, naming it and those they take, and
  their schemas say `additionalProperties: false` (**breaking**).
- The session server's `list_sessions` answers `{sessions, left_out}` rather than an array
  (**breaking**): at most 100 sessions, those not asleep first, then the most recently active. Its
  `cwd` keeps only the sessions in that directory.
- `uniji hooks install` and `uninstall` add and remove Uniji's hook in an agent's own
  configuration, Claude Code's so far, and `uniji agent add` installs it unless given
  `--no-hooks`. `uniji hook`, hidden, is what the agent runs. It carries tool calls, prompts and
  session starts, and is silent on the last two in a session the daemon hosts.
- The session server's `rename_session` takes no `title` too, and then has one generated, which
  leaves a person's in place.
- `uniji --server` connects to that server alone, and takes an SSH host nothing declares
  (`ssh://user@host:2222`, `user@host` or `host`); it no longer narrows a list of every server
  (**breaking**).
- Bare `uniji` opens on a running daemon whose agents differ from the configuration's.
- A session's state is named as the wire names it, with no alias (**breaking**): `session list
  --state` replaces `--status` and takes `_sh.uniji/asleep` and `_sh.uniji/lost`; `session wait
  --until requires_action` and `wait_session` replace `needs-user`; the `STATE` column, `session
  show` and `list_sessions` say `state`; exit `6` is the error kind `requiresAction`, replacing
  `permissionNeeded`.
- `uniji session stop` is renamed `uniji session cancel`, ACP's word for ending the running
  turn, with no alias (**breaking**).
- `uniji session send`, `uniji session cancel` and a continued run resume the session on their
  connection before prompting or cancelling it.
- The `start_session` tool's refusal names the `model` and `effort` it could not check
  against the agent's preview.
- `uniji session start --unattended`, `uniji run --unattended` and the `start_session` tool's
  `unattended` start an unattended session, and `session show` prints it. An unattended
  `uniji run` keeps the pushes that need a person.
- `session show --json` and the session's MCP server read and write the `sh.uniji/` keys, such
  as `_meta["sh.uniji/session"]` (**breaking**).
- The session's MCP server gains `send_message`, which sends a message to another session as its
  next prompt, naming this one as the sender, and returns without waiting for its reply.
- `session show --json` holds `scripted` at `_meta["sh.uniji/daemon"].scripted`, the daemon's own
  key, rather than in `_meta["sh.uniji/session"]` (**breaking**).
- The session's MCP server gains `start_session`, which starts a session on any agent with
  the caller as its parent, `list_sessions`, which lists every session the daemon
  holds (archived ones with `archived: true`), `close_session`, and an `id` on `archive_session` that archives another session at
  once.
- Opened in the public source. The Rust API carries no stability promise.
- A build registers the server kinds it connects to, and `uniji server add` reads a pairing link through the kind it names.
- A row the CLI prints as JSON carries the wire's `archivedAt` and `controls`
  (**breaking**: `closedAt` and `turnCapabilities` are gone).
- The session server's `archive_session` takes no arguments (**breaking**: `note` and
  `force` are gone).
- `uniji session send --steer` opens a turn when none runs, or when the running one ends first, and
  returns once the message is in a turn (**breaking**).
- `uniji agent-host list` has no `older` state, in `--json` too: a live host with no status socket
  reads `silent` (**breaking**).
- `print::run` and `start::run` run over a connection, which `print::connect` opens, and `print::run`
  fills a `print::Seen` (**breaking**).
- `public_completions`, `public_man_page`, `backend::link_kind` and `discover::Listener::pid` are
  gone: `backend::link::read` reads a link and its kind (**breaking**).
- `daemon_link::Link::call` is gone: `Link::call_method` takes the method and its params
  (**breaking**).
- `adapter::install::Fetch`, `backend::SshProbe` and `discover::Listeners` are function types, not
  traits. `backend::ssh_version` and `discover::lsof` replace `OpenSsh` and `Lsof` (**breaking**).
- `backend::select` answers `uniji-client`'s `Declared`, or `None` for this instance's own daemon:
  `backend::Selection` and `backend::Remote` are gone (**breaking**).
