# Changelog

## Unreleased

- `WebSocketLink::connect` names its crypto provider, `ring`, so a `wss://` dial no longer panics in a
  binary that links two.
- `Merge` and `hub::serve` hold a link whose task panics as lost, with the panic as its reason, and
  dial it again.
- `Away` is the error of a connector whose server is looked up and is not there: `hub::serve` lists
  the server down with that reason and looks again, on the wait of a lost link.
- `merge::Missing::away` marks a relayed server that is only closed (**breaking**: a literal names it).
- `hub::Relays::read` relays a server whose kind needs no credential without one.
- `LinkState::is_redialled` tells whether a link is being dialled again.
- `Merge::is_whole` tells whether a backend's last list was whole.
- `hub::serve` takes a `hub::Attentions`, which holds what relayed sessions' agents ask of a person.
  The hub writes it on their rows, answers its dismissal, and declares `sh.uniji/attention` on every
  relayed server's entry (**breaking**).
- `hub::serve` takes a `hub::PersonPrompted`, told the session of each prompt a person sends a
  relayed server, as it is sent and as the server takes it (**breaking**).
- `hub::relayed_row` gives a relayed server's row as a client of the hub reads it.
- `hub::serve` takes a `hub::RefuseStart`, asked before a `session/new` goes to a relayed server
  (**breaking**).
- `WebSocketLink::connect` fails with `Refused` for a device token `ws://` would carry in
  cleartext, so `Merge` and `hub::serve` no longer dial that server again.
- `questions::Questions::holds` tells whether a question still waits for an answer.
- `Merge::send` resolves once a request is written, to a future of its answer.
- `hub::serve` labels a relayed agent that has no `label` with the name its own server gives it,
  since its `name` carries the server's id.
- `hub::serve` lists each relayed server under `sh.uniji/backends` after the core's own
  entry, one that never answered included, names it on each of its agents, and sends
  `_sh.uniji/backend/changed` to a Uniji client when its link moves.
- `hub::serve` serves one client connection from a daemon core and the servers `hub::Relays`
  names, each reached through its kind's connector: a session-routed request goes to the
  server whose list holds its session, `session/list` concatenates every server's rows with a
  later server's row under an id already listed left out and logged, and a server's requests
  to the client are renumbered so two servers' ids never meet.
- `ChannelLink`: an in-memory link, and `ChannelLink::pair` two joined to each other.
- A session's turn state is its `state_update`'s where the session is active on the link, and
  its pushed row's elsewhere.
- `questions::Questions` holds the question requests a server sends, answers one it withdraws
  with ACP's dismissal and refuses any other request `-32601`; `Merge` and `DaemonWriter::reply`
  use it.
- `Merge::request` and `Merge::cancel` resume a session not active on the link before a
  prompt, an option change or a cancellation naming it.
- Speaks the `_sh.uniji/` and `sh.uniji/` names, and no longer the `_uniji/` and `uniji/` ones
  (**breaking**).
- `daemon::connect_or_spawn`: finds a running daemon or starts one, and refuses a
  daemon running other adapters than the client asked for.
- `daemon::LocalDaemon` reaches a running daemon whatever agents it runs, and refuses only
  one that advertises none while the client wants some; `Wanted::differs_from` tells the two
  apart.
- `Unanswered`: the error of a handshake nothing answered, with the last line the program
  carrying the link printed, which `LineSource::last_said` gives; `InitializeRefused`: the
  error of one the server answered with an error.
- `handshake` on a link that closed before `initialize` was sent reports what it closed on.
- `daemon::connect_existing`: connects to a daemon already listening, and never
  starts one.
- `daemon::Wanted`: what a client asks of its daemon, resolved from the configuration,
  and the `Implementation` the handshake announces it as.
- `handshake` and `DaemonWriter`: the `initialize` handshake, announcing the
  `Implementation` the caller names, and the writer that mints request ids.
- `Link`: what carries protocol lines to a backend, split into a `LineSink` and a
  `LineSource`. `handshake` takes a link and returns the `daemon::Connection`;
  `UnixLink` is the socket to a local daemon.
- `WebSocketLink`: a `ws://` or `wss://` link to a `uniji` backend, presenting the
  device token `uniji server add` kept, or none to a server that asks for none. A
  refused token is an error naming `uniji server add`.
- `merge::Merge`: several backends' connections, their session lists merged. The
  list is loaded once any backend has answered and failed only when every one has;
  a session is named by its backend and id, the declared order picking on a shared
  id; a down link keeps its rows as last known; and a capability is offered only
  where its backend advertises it.
- `Merge::request`: sends a request on one backend's link and resolves to its
  answer, failing on a down link and with the backend's message on a refusal.
  `Merge::backends` and `Merge::initialized` say which backends it holds and what
  each answered to `initialize`. `DaemonWriter::next_id` names the id the next
  request is sent under.
- `backends::Connectors`: one connector per backend kind, a function from a declared
  backend to a link, handed in by the binary, so the crate knows no translator.
  `Connectors::dial` opens the link and completes the handshake, and fails naming
  the kind when no connector serves it. `backends::uniji` is the connector for
  `uniji` backends, over `WebSocketLink`.
- `backends::Declarations`: what the configuration file declares, sorted into the
  backends a client connects to and those it leaves out, off or with no credential.
- `Merge::reaching`: a merge over backends some of which are still being dialled,
  as `merge::Reach::Dialling`. Each dial is awaited on its backend's own task; its
  link reads `LinkState::Connecting` until it resolves, and a dial that fails is a
  down link with the error as its reason. `Merge::initialized` is `None` until
  then, and `Merge::list_on` reads the list as one backend alone would.
- `Link` is implemented for `Box<dyn Link>`, so `handshake` takes a connector's link.
- `Merge::open`, `Merge::opened` and `merge::Opened`: the one session a client
  has open. Its backend is asked for its transcript, and what the backend pushes
  for it is folded in, an update the snapshot already holds dropped by its
  sequence number. A link that goes down keeps the transcript as last read, and
  one its backend replaced is discarded and read again.
- `transcript::Transcript`: a transcript read one entry at a time. An entry that
  does not decode keeps its stamps and holds what was sent as an unknown body.
- `Merge::accounts`: every backend's accounts as one, in the order they arrived,
  or `None` while no backend advertises `sh.uniji/accounts`. An update replaces its
  account whole, an account two backends report keeps the newer reading, and a
  usage server's account yields to a backend's own for the same provider.
- `asks::Asks` and `Merge::asks`: the open session's pending permissions and
  questions, oldest first. They are rebuilt from what the session's open
  returns, a push for the session raises one and its resolution ends it, and a
  down link holds none.
- `merge::Reach::Redialled`: a backend dialled again each time its link is lost,
  a quarter of a second after the loss and doubling to eight seconds between
  dials, its link reading `LinkState::Reconnecting` meanwhile. Once back, its list
  and the open session are read afresh, and an account it no longer sends is
  dropped. `merge::Redial` makes the connection
  again, and `Connectors::redial` makes one for a declared backend.
- `Refused`: a dial that dialling again only repeats, which ends a redial with the
  link `LinkState::Down`. A refused device token, a kind no connector serves and a
  local daemon running other adapters are refusals.
- `daemon::LocalDaemon`: the instance's daemon and whether this client started it.
  `LocalDaemon::redial` starts it again only when this client started the one it
  lost; any other is waited for.
- **Changed**: `LinkState` gains `Reconnecting`, and `Merge::down` names a
  reconnecting link too. A row is last known from its link's loss until its
  backend lists it again.
- `merge::Refusal`: a backend's refusal of a request, its error code beside its
  message. `Merge::request` fails with one, which still reads as the message.
- `Merge::options`: the open session's config options, read from its open
  answer and replaced whole by each `config_option_update` and each
  `session/set_config_option` result, in the order the link carries them. A
  pushed set the open answer already covers is dropped by its `seq`.
- `Merge::commands`: the open session's commands and skills, from its open
  answer and every `available_commands_update` after it.
- The Rust API carries no stability promise.
- `Merge` subscribes to the accounts of a backend that reports them and lists them, instead
  of reading the ones a server pushed.
- `send_presence` takes the time since a person last did something, for the instant of it
  (**breaking**).
- `merge::Refusal` carries the refusal's `reason` (**breaking**).
