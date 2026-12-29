<p align="center">
  <img src="assets/monogram.svg" alt="" width="96">
</p>

<h1 align="center">Uniji</h1>

<p align="center">
  Run Claude Code, Codex and other agents in one place. They keep going when you leave,
  and can work together.
</p>

<p align="center">
  <a href="https://github.com/non-identifie/uniji/actions/workflows/ci.yml"><img src="https://github.com/non-identifie/uniji/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="#licence"><img src="https://img.shields.io/badge/licence-MIT%20OR%20Apache--2.0-blue" alt="Licence: MIT OR Apache-2.0"></a>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/demo-dark.gif">
    <img src="assets/demo-light.gif" alt="The terminal client: a prompt, a streamed reply and a permission request answered" width="720">
  </picture>
</p>

Like tmux, for AI agents: a daemon holds the sessions, and any number of clients attach to
them at once. They speak the Uniji protocol, an extension of the
[Agent Client Protocol](https://agentclientprotocol.com) (ACP). Towards the agents it
starts, the daemon is an ACP client, so it runs any agent that speaks ACP, whether the
agent writes code or does something else entirely. The terminal client (TUI) and the command
line are two clients of the daemon, and closing either one leaves the sessions running.

This repository holds the daemon, both clients and the protocol's specification. The app
for iPhone, iPad and Mac is on [uniji.app](https://uniji.app).

## What it does

- **Reach it from anywhere.** The terminal client, `uniji run` and the app for iPhone, iPad
  and Mac attach to a daemon on this machine or on a server, over its Unix socket, `ssh` or a
  paired WebSocket that Tailscale or OpenTunnel carries. One terminal client follows several
  servers at once. [Where clients reach it](docs/install.md#where-clients-reach-it).
- **A hub, if you want one.** Marked `relay = true`, another agent server you added is
  served by the daemon through its translator, beside the daemon's own sessions, so every
  client reaches it at the one address it already has. Off by default:
  [`uniji server add --relay`](https://uniji.sh/docs/cli#uniji-server-add).
- **Agents that work together.** Every session gets a small set of
  [tools](docs/agent-tools.md) to start, message, wait on and read other sessions, across
  agents, and to hand you a file or say it is waiting on you. They are on by default, and
  one setting turns them off.
- **Upgrade without stopping your agents.** Upgrade Uniji mid-turn and the turn carries on.
  Upgrade an agent and its running work finishes on the old version, then the session's next
  prompt uses the new one. The [install page](docs/install.md#upgrade) has the exceptions.
- **Any agent from the [ACP registry](https://agentclientprotocol.com/get-started/registry)**,
  added with `uniji agent add`. Signing in stays the agent's own step, and Uniji never sees
  the credentials.
- **Steer, queue, fork and rewind.** While a turn runs, a prompt steers it or queues behind
  it. Where the agent supports it, a session forks or rewinds from an earlier prompt.
- **Script it.** `uniji run` sends one prompt and prints the reply, so it pipes. The
  `uniji session` verbs split that into steps: start a session, optionally in a new git
  worktree, send a prompt, wait until the turn ends or needs a person, read the reply. With
  `--json`, a command prints one object per run. [The command line](https://uniji.sh/docs/cli).

How it is wired:

- The terminal client, bare `uniji`, lists every session, streams replies as they arrive
  and holds each permission request until you answer it.
- The daemon listens on a Unix socket, and on `127.0.0.1:8450` when supervised (or
  wherever `--listen` or `listener.address` puts it). A client on another machine
  reaches the socket over `ssh` through `uniji connect`, or pairs with `uniji pair` and
  dials the listener at a `ws://` or `wss://` address.
- Each agent runs under an agent host of its own, outside the daemon's process tree, which
  is why a restart or an upgrade of the daemon leaves its turn running.
- The protocol is specified in [docs/protocol/](docs/protocol/), with a JSON Schema
  generated from the wire types, so other clients can be written against it.

## Install

Releases are built for Macs with Apple silicon and for Linux on x86_64 and aarch64:

```sh
brew install non-identifie/tap/uniji
```

Without Homebrew, the installer fetches the same release tarballs:

```sh
curl -fsSL https://uniji.sh | sh
```

Each release is immutable and attested by GitHub, which vouches for a download on any
platform. With `gh` 2.93.0 or later, `gh release verify -R non-identifie/uniji` checks
the release, and `gh release verify-asset <tag> <tarball> -R non-identifie/uniji` a
tarball you downloaded. The Mac binary is also signed with a Developer ID and notarized:
`codesign --verify --check-notarization -R=notarized -v "$(command -v uniji)"`. The
installer runs both checks when it can, and [Check a
download](https://uniji.sh/install#check-a-download) has the details.

## Quickstart

List the registry, add an agent you have an account for, start the daemon under a
supervisor and open the terminal client. `claude-acp` is Claude Code's id in the
registry, and it uses the sign-in of the `claude` command, so sign in there first.

```sh
uniji agent list
uniji agent add claude-acp
brew services start uniji   # or `uniji-service install` after the installer
uniji
```

Press Ctrl-N, confirm the agent and directory with Return, then type a prompt and press
Return. From a script, send one
prompt and print the reply:

```sh
uniji run "Summarise this directory's README"
```

[Install and run the daemon](docs/install.md) covers both install paths, keeping the
daemon running on Linux, upgrading and removing it; [Your first session](docs/quickstart.md)
walks through the first prompt.

## Why not Uniji

- It ships no agent and no model. You bring an ACP agent and whatever account that agent
  needs.
- It is not a hosted service. The daemon runs on a machine you operate, and any route to
  it from another machine is one you set up.
- There is no Windows build and no build for Intel Macs.
- It is in beta. The wire format and the session files change between releases without
  migration, so clients and the daemon have to be upgraded together, and the
  `uniji session` verbs and [plugins](docs/plugin-protocol.md) are still marked experimental.

## Documentation

- [Install and run the daemon](docs/install.md): Homebrew or the installer, on a Mac or Linux.
- [Your first session](docs/quickstart.md): from a running daemon to a first prompt.
- [The tools an agent gets](docs/agent-tools.md): what they do, reach and cost, and how to
  turn them off.
- [The protocol](docs/protocol/): the normative specification.
- `uniji docs` prints every command, and `uniji config docs` every configuration key.
- [Release notes](https://github.com/non-identifie/uniji/releases), one entry per
  release.

## Contributing

Pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the checks to run, and
[SECURITY.md](SECURITY.md) says how to report a vulnerability.

## Licence

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
