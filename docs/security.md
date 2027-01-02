# Security model

What the daemon defends against, and what it does not. The daemon listens on a network,
holds credentials, and starts agents that run commands on the machine it runs on, so the
first question about it is who can reach it and what they can do once there. This page
answers that for the released `uniji` build. How to report a vulnerability is in the
repository's `SECURITY.md`.

Each guard below names the source that implements it and the test that proves it.

## Principals

| Principal | Reaches the daemon through | Trusted as |
| --- | --- | --- |
| A local process of the same user | The Unix socket | A full operator |
| A paired device | The WebSocket listener, with its device token | A full operator |
| A peer that has not paired | The WebSocket listener or the tunnel, without a device token | `POST /pair` |
| An approved plugin | The Unix socket, with a token of its own, and whatever its own code reaches | A full operator; see [Plugins](#plugins) |
| An agent | Its adapter's stdio, its session's MCP token, and whatever its own tools reach | Its session's tools; see [Agents](#agents) |
| Another account on the machine | The filesystem | Nothing |
| A link or QR code maker | A person who opens it | Nothing it does not show first |

**There is one level of operator.** A paired device or a socket peer can do anything a
person at the machine can do through Uniji: start sessions in any directory, approve any
permission, read the text files, images and PDFs under the browsing roots, and start any command as an MCP
server of a new session (`mcpServers`, [session-setup](./protocol/session-setup.md)).
A paired device is therefore a shell on the host. Device tokens have no scope and no expiry;
revoking one is the only way to end it.

**A profile is not a boundary.** A connection declares its profile in `initialize`.
`trusted` is narrower than the default `client`, and the daemon's own tools use it so a
mistake in them cannot reach a lifecycle verb. A peer can declare either; the boundary is
the transport that admitted it.

## The listeners

**The Unix socket** is always on. It has no authentication of its own: the data directory
is `0700` and the socket `0600`, so only the same user reaches it.
`crates/uniji-daemon/src/instance.rs`, tests `the_bound_socket_is_private` and
`the_data_and_sessions_directories_are_private`.

**The WebSocket listener** is off unless an address is given. A bare port binds
`127.0.0.1`; any other address is the operator's choice, and the daemon logs a warning for
one that is not loopback. Every WebSocket upgrade must carry a device token, checked
against the hashed store before the protocol starts
(`crates/uniji-server/src/pair.rs`, `devices.rs`; tests
`a_handshake_without_the_token_is_refused_from_loopback`,
`a_refused_peer_never_reaches_the_protocol` and `a_wrong_token_is_refused` in
`crates/uniji-daemon/src/ws/tests.rs`). Before admission a peer is bounded: 64 peers awaiting
admission at once and 8 from one source, an 8 KiB request head, 10 seconds for the head,
5 for a pairing body and 10 for `initialize`, and 64 MiB per message
(`a_connection_past_the_pending_cap_is_closed_and_a_slot_frees_on_admission`,
`a_forwarded_source_at_its_share_is_refused_while_another_is_served`,
`a_trade_body_has_a_deadline_of_its_own_shorter_than_the_heads`,
`an_upgraded_connection_that_never_initializes_is_closed_at_the_deadline`). A source is the
socket peer, or the `X-Forwarded-For` address when the peer is loopback, which is where
`tailscale serve` forwards from; an IPv6 /64 counts as one source
(`a_non_loopback_peer_is_its_own_source_whatever_it_forwards`, `an_ipv6_source_is_its_64_prefix`).

**The MCP endpoints** under `/mcp/` are how an agent on the same machine reaches its
session's tools over HTTP. They listen on a port of their own, the WebSocket port's
next, bound to `127.0.0.1` whatever the WebSocket listener binds, so no proxy route to
the listener reaches them, and the WebSocket port serves none
(`the_websocket_port_serves_no_mcp_endpoint_to_a_valid_token` in
`crates/uniji-daemon/src/ws/tests.rs`,
`a_daemon_on_every_interface_serves_its_mcp_endpoints_on_loopback_only` in
`crates/uniji-daemon/src/mcp_http.rs`). They take a session token instead of a
device token (`the_session_tools_endpoint_refuses_a_token_it_did_not_mint` in
`crates/uniji-cli/src/mcp_endpoints.rs`).

**The tunnel**, when `[opentunnel]` is on, reaches the same listener through a relay, so
anyone on the internet can reach the pairing address and the protocol. It holds every peer
to the same device gate, counts refused codes per visitor from the relay's PROXY header
rather than per relay connection, and serves no MCP endpoint
(`wrong_codes_through_the_tunnel_are_throttled_per_visitor` in
`crates/uniji-daemon/src/opentunnel.rs`). It is off until turned on; `uniji pair --tunnel`
turns it on ([install](./install.md)).

**A translator's listener** admits a peer
holding its listener token, compared in constant time and re-read from its file on every
handshake (`crates/uniji-server/src/listener_token.rs`, tests
`admits_only_the_matching_bearer` and `a_missing_file_admits_nobody`).

## Pairing

A device pairs by trading a one-time code for a device token over `POST /pair`.

| Property | Guard | Test |
| --- | --- | --- |
| A code carries 50 bits from the OS's random source and lives 300 seconds | `devices.rs` | `the_total_limit_leaves_a_code_unguessable_within_its_lifetime`, `a_code_is_refused_at_its_expiry_instant` |
| A code redeems once, compared in constant time under the store's lock | `devices.rs` | `a_code_redeems_once_under_a_race` |
| Ten refused codes per source in five minutes, an IPv6 /64 counting as one source, and 10,000 across all sources | `devices.rs` | `a_source_is_throttled_after_the_failure_limit_until_the_window_passes`, `every_source_is_throttled_once_refusals_reach_the_total_limit`, `addresses_in_one_ipv6_64_share_a_budget` |
| A browser cannot spend the throttle: a trade with an `Origin`, or not typed JSON, is refused before it counts | `pair.rs` | `browser_trades_are_refused_without_spending_the_throttle` |
| A trade is at most 4 KiB, and its body arrives within 5 seconds of its head | `pair.rs` | `an_oversized_or_unframed_trade_is_refused`, `a_trade_whose_body_never_arrives_is_dropped_at_the_deadline`, `a_trade_body_has_a_deadline_of_its_own_shorter_than_the_heads` |
| A device token is 32 random bytes, kept only as its SHA-256 and compared in constant time | `devices.rs` | `the_written_store_never_holds_a_token_in_clear` |
| An unreadable store admits nobody | `devices.rs` | `an_unreadable_store_admits_nobody` |
| Revoking a device refuses its next handshake and closes its open connections within a second | `devices.rs`, `crates/uniji-daemon/src/revocation.rs` | `revoking_closes_only_that_devices_connection`, `revoking_closes_a_connection_whose_request_is_unanswered` |

Minting, listing and revoking are command-line verbs on the store file; no protocol method
reaches them. Behind `tailscale serve` every peer reads as `127.0.0.1`, so the throttle
counts the `X-Forwarded-For` address Serve sets instead. A process on this machine can
write that header itself, so a local peer is not held to one budget.

## Credentials at rest

Every file below is written `0600` inside the `0700` data directory, by a staged write and
a rename. These modes keep out **other accounts**. They do not keep out an agent, which runs
as the same user.

| Secret | Where | Kept as | Test |
| --- | --- | --- | --- |
| Device tokens and pending pairing codes | `devices.json` | Tokens hashed; a code in clear while it is good, and an expired one only as a hash once another code is minted or traded | `open_creates_an_empty_0600_store`, `the_written_store_never_holds_a_token_in_clear`, `an_expired_code_is_kept_only_as_a_hash` |
| A translator's listener token | `<kind>/listener-token` | Clear, since the listener compares it | `ensure_mints_a_0600_file_of_64_hex_chars` |
| The command line's credentials for its backends | `credentials.json` | Clear | `a_credential_is_kept_by_id_in_a_0600_file` |
| Secrets for declared MCP servers | `secrets.json` | Clear | `the_file_is_0600_and_stays_so_across_a_rewrite` |
| Session MCP tokens | `session-tokens.json` | Clear, 128 bits, valid until the session is archived or deleted | `the_token_file_is_private` |
| Push bindings: each send token and the phone's encryption key | `push.json` | Clear | `the_file_is_private` in `crates/uniji-daemon/src/push/bindings.rs` |

A translator's upstream password is read from the environment, a file
or a prompt, never from the command line, and never logged. A dial that carries one refuses
cleartext to a public host (`crates/uniji-server/src/credential.rs`). `uniji server add` refuses
to trade a pairing code over `ws://` by the same rule, before the code is spent
(`a_link_to_a_plain_host_over_ws_spends_no_code`).

The daemon holds no agent's sign-in; `authenticate` and `logout` are relayed to the agent,
which keeps its own.

## Files a client reaches

The daemon reads and writes files on a client's behalf only through these paths. What an
agent's own tools do is the agent's business, below.

| Path | Who | Guard | Test |
| --- | --- | --- | --- |
| List a directory | Operator | Canonicalized, then inside a browsing root; every instance's data directory is hidden, symlinks included (`crates/uniji-daemon/src/browse.rs`) | `every_escape_is_refused_and_none_of_them_says_why`, `a_symlink_into_the_data_directory_is_refused` |
| Fetch a file by `uniji://file/` | Operator | The same roots, a regular file, only text, a PNG, JPEG, GIF or WebP image, or a PDF, told by its bytes | `a_path_outside_every_root_is_not_read`, `a_symlink_in_a_root_pointing_out_is_not_read`, `an_image_outside_every_root_or_linked_out_of_one_is_not_read`, `a_file_named_as_an_image_is_served_as_what_its_bytes_are` |
| Fetch a file the agent linked, by `uniji://media/` | Operator | Only a path the agent linked as a resource in that session (`media.rs`) | `a_path_a_client_put_in_its_own_prompt_is_not_read`, `a_path_linked_only_by_another_session_is_not_found` |
| Fetch an upload or a stored media blob by `uniji://upload/` or `uniji://media/` and its content hash | Operator | A hash name inside the data directory, so no other file is named; an upload only in the session that uploaded it or one whose prompt carried it | `an_unknown_upload_or_media_is_resource_not_found`, `an_upload_is_fetched_only_in_a_session_that_holds_it` |
| Upload | Operator | A held session, a size and type check, and a quota whose check and write are serialized | `simultaneous_uploads_past_the_quota_admit_one`, `another_sessions_upload_is_refused_and_its_own_resolves` |
| Attach a file to the transcript | The session's agent | Inside the roots or the host's temporary folder, symlinks resolved and the data directory hidden, bounded in size; that folder is neither listed nor fetched from by path | `a_file_outside_the_roots_is_refused_naming_them`, `the_temporary_folder_is_neither_listed_nor_read_by_path`, `a_link_in_the_temporary_folder_to_a_file_elsewhere_is_refused`, `a_data_directory_in_the_temporary_folder_is_not_attachable` |
| Start a session in a directory | Operator, or an agent for a new session | An absolute path to a directory; **not** bounded by the roots | `a_cwd_that_is_not_an_absolute_directory_is_refused` |
| Create, rewind and remove a worktree | Operator | Branch names minted by the daemon; git run with its environment scrubbed; a worktree a person unlocked is never removed | `the_scrub_list_matches_git`, `a_tree_a_person_unlocked_is_not_removed` |
| Name a session's file | An adapter's session id | Path separators escaped | `path_separators_from_an_adapter_supplied_id_are_escaped` |

**The browsing roots default to the daemon's working directory**, which is the home
directory under `uniji-service`. A paired device can then read any text file, image or PDF in it,
SSH keys and cloud credentials included. Set `[files].roots` to narrow it.

Git runs in the directories it lists and in each session's worktree, so a repository's own
hooks and configuration run as the user. That is git's model, not one Uniji changes.

## Processes a client starts

| Path | Who | Guard | Test |
| --- | --- | --- | --- |
| Start an agent | Operator, or an agent for a new session | Only an adapter declared in `config.toml`, by name; a client cannot name a binary | `an_unknown_adapter_name_is_an_error_not_a_fallback`, `adopting_an_undeclared_adapter_is_refused` |
| Start an MCP server with a session | Operator | An absolute command; anything the operator names | `a_clients_servers_reach_its_agent_beside_the_daemons_and_again_at_each_rebind` |
| Answer a permission | Operator | Only an option the agent offered, first answer wins | `a_permission_is_asked_where_its_session_is_active_and_the_first_answer_wins` |
| Install an adapter | The command line only | HTTPS, a SHA-256 from the registry, every archive entry and the command inside the install root | `an_archive_entry_outside_the_root_is_refused_and_nothing_escapes`, `a_cmd_that_is_a_symlink_out_of_the_root_is_refused` |

No protocol method installs an adapter, writes a configuration file or edits the list of
declared adapters.

## Agents

**An agent is not contained by the daemon.** Its adapter runs as the user, inherits the
daemon's environment, and is told the daemon's socket in `UNIJI_SOCKET`. Whatever its
tools are allowed to run can reach that socket as an operator and read every file above.
Containing an agent is the agent's own sandbox and permission mode, which the person
chooses; Uniji relays the agent's permission requests and adds one rule of its own: a
start, a message or a scheduled start through the session tools that reaches a mode asking
less than the caller's waits on the caller's permission card, and fails on a refusal
(`a_start_in_a_looser_mode_the_person_refuses_fails_and_starts_nothing` in
`crates/uniji-daemon/tests/mode_escalation.rs`).

Each session gets a token for the daemon's session tools. With it the agent can start,
fork, title and archive its own session, attach files to it, list the other sessions, send
a message to one, and close or archive one. The token acts as its session and no other
(`an_unbound_token_sends_nothing`, `a_message_to_itself_an_archived_or_unknown_session_is_refused`
in `crates/uniji-daemon/tests/self_send.rs`). A message it sends is recorded as that
session's, not a person's. Which tools a session gets is set in `config.toml`
([agent tools](./agent-tools.md)).

## Push

A paired device registers a push binding: the service URL, a send token, and its own public
key. The daemon refuses a URL that is not HTTPS (loopback excepted) or that carries a
query or fragment (`register_refuses_a_push_url_that_would_expose_the_token`), and a device
that is no longer paired (`a_revoked_device_cannot_register_after_its_bindings_are_dropped`).
Revoking a device drops its bindings. What a notification says — a session's title, a
headline, a pending permission's title — is sealed to the phone's key with RFC 8291, so
the push service relays it without reading it (`a_wrong_key_or_a_flipped_byte_reads_nothing`).
The daemon reads only the response's status and follows no redirect
(`an_endless_response_body_is_not_read`). See [push](./protocol/push.md).

## Plugins

**Plugins are experimental.** Nothing about them is promised between versions
([the plugin protocol](./plugin-protocol.md)).

A plugin is a folder in `~/.agents/plugins`. Part of it may be for Uniji alone: a process the daemon
keeps running, and hooks on the daemon's own events. That part runs only once the person approves it,
with `uniji plugin approve <folder>`, which shows each command and where its program was found.

**Nothing sandboxes a plugin, before or after.** What approving one grants:

- **It runs as you.** Its process and its hooks read and write your files, use your network, and get the
  daemon's environment. Its process starts with the daemon, stays, and is started again when it fails.
- **It reaches every session**: it connects to the daemon as `trusted`, reads them, sends messages to
  them, starts new ones and answers their permission requests. Its hooks can refuse a tool call,
  or let one go on without asking you.
- **It is given its settings**, the secrets you set for it included.

`trusted` withholds closing, archiving and deleting a session. That limits a mistake and stops no
plugin that means harm, since a process of yours can connect as a `client`
([Principals](#principals)). **Approve only what you would run as yourself.**

| Property | Guard | Test |
| --- | --- | --- |
| Nothing of that part runs before the approval, or once it is taken back | `crates/uniji-daemon/src/agent_plugins/approvals.rs`, `crates/uniji-plugins/src/host.rs` | `nothing_of_a_part_runs_before_it_is_approved_or_once_revoked`, `a_process_waits_for_its_approval_and_starts_once_it_has_it`, `a_revoked_approval_ends_the_process` |
| A changed command asks again, and does not run meanwhile | `approvals.rs`, `host.rs` | `a_changed_component_asks_again_and_the_others_keep_running`, `a_changed_command_ends_the_process_and_asks_again` |
| Approvals are kept `0600`, one file for each daemon | `approvals.rs` | `approvals_are_the_owners_alone` |
| A token is minted for each start, ends with the process, and holds its connection to `trusted` | `crates/uniji-plugins/src/lib.rs` | `a_token_this_daemon_never_handed_out_is_refused`, `a_plugin_holding_its_token_cannot_initialize_as_client` |

**The approval is about the command, not the program.** An update that replaces the program under the same
command runs unasked: what can replace it can already run code as you. `uniji plugin approve --yes` asks
nothing, so any process of yours, an agent included, can approve a plugin. `uniji plugin list` shows what is
approved and what runs, and `uniji plugin revoke <folder>` stops it within five seconds.

A plugin's `hooks.json` is another part, written for any agent, and **runs with no approval**: see
[Not defended against](#not-defended-against).

## Extensions

The daemon has a private, in-process seam for code linked into it at build time. The
released build links one extension, the [plugin surface](#plugins). A method an extension owns is
admitted by that extension's own rule, not by the profile table.

## Not defended against

- A paired device, or a process of the same user, acting against the user: both are
  operators.
- A plugin the person approved.
- An agent acting through its own tools, beyond what its own permission mode stops.
- A repository's git hooks and configuration.
- A tool call an agent makes without asking its hooks. One agent Uniji installs its hooks in drops
  them while it reloads its own plugins, seen in the first turn after a fresh install, so a
  `PreToolUse` guard can miss a call there and nothing says so.
- A tool call in a session on a relayed server. Hooks run on the machine the agent runs on, from the
  configuration there, and this daemon runs none of its own for that session. While a `PreToolUse` guard is
  declared here, it refuses to start a session there
  (`a_guard_on_calls_refuses_a_session_tools_start_on_a_relayed_server`,
  `a_guard_on_calls_refuses_a_clients_start_on_a_relayed_server` in
  `crates/uniji-daemon/tests/relayed_tools.rs`), but one already there, and a fork of it, goes on
  without the guard.
- An agent plugin another program puts in `~/.agents/plugins`: its hooks run as the user, in every
  agent, and any of them can approve a tool call on the person's behalf: where no `[[hooks]]` entry
  of the person's decided, its `allow` lets the agent go on without asking. `folder = false` under
  `[plugins]` turns them off.
