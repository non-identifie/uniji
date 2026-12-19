# Your first session

From a running daemon to a first prompt, in a terminal on the same machine. If the daemon
is not installed yet, [Install and run the daemon](install.md) comes first.

You need an account with an agent that speaks the
[Agent Client Protocol](https://agentclientprotocol.com) (ACP), such as Claude Code or
Codex. Uniji ships no agent.

## Add an agent

Agents come from the [ACP registry](https://agentclientprotocol.com/get-started/registry).
List it, then add the one you have an account for: Claude Code is `claude-acp`.

```sh
uniji agent list
uniji agent add claude-acp
```

`add` uses a program already on your `PATH`, else the registry's binary for this machine,
else a pinned `npx` or `uvx` command, which needs Node 22 or later, or `uv`. It writes the
agent into `~/.config/uniji/config.toml` and checks that it answers before writing.

The daemon reads its configuration when it starts, so restart it now: `brew services
restart uniji` with Homebrew, `uniji-service restart` with the installer.

## Sign in

Signing in is the agent's own step, done with its own tool before the first prompt:
`claude-acp` uses the sign-in of the `claude` command
([Claude Code authentication](https://code.claude.com/docs/en/authentication)). Uniji
never sees your credentials.

## Send a prompt

```sh
uniji
```

The terminal client lists the sessions the daemon holds. Press Ctrl-N, confirm the agent
and directory with Return, then type a prompt and press Return. The agent's reply streams
in, and its permission requests wait for you there.

## From a script

`uniji run` sends one prompt, prints the reply and exits when the turn ends:

```sh
uniji run "Summarise this directory's README"
```

The `uniji session` verbs split that into steps: start a session, send a prompt, wait until
the turn ends or needs a person, read the reply.

## Next

Your agent can start and follow other sessions, or hand you a file, when you ask it to:
[The tools an agent gets](agent-tools.md) has examples.

`uniji docs` prints every command and what it prints, and `uniji config docs` every
configuration key.
