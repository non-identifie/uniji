# Install and run the daemon

Uniji keeps agent sessions in a daemon. This page installs it on a Mac with Apple silicon,
or on Linux on x86_64 or aarch64, and keeps it running under the machine's own supervisor:
launchd on a Mac, a systemd user manager on Linux. [Your first session](quickstart.md)
takes it from there.

There is no build for an Intel Mac; on one, the installer and the formula stop with a message.

Install with Homebrew, or without it through the installer. Pick one: each comes with its
own supervisor, and the commands below differ between them.

## Install

### With Homebrew

```sh
brew install non-identifie/tap/uniji
uniji --version
```

Naming the formula in full trusts the tap, so no `brew trust` is needed.

### With the installer

```sh
curl -fsSL https://uniji.sh | sh
uniji --version
```

The installer downloads the release for this machine, checks it against the release's
checksums, and puts `uniji`, `uniji-translator` and `uniji-service` in `~/.local/bin`. It says so when that
directory is not on your `PATH`. `UNIJI_BIN_DIR` installs them elsewhere, and
`UNIJI_VERSION` picks a release other than the latest.

Two more checks run when they can. With [`gh`](https://cli.github.com) installed and
signed in, the installer verifies the download against the release's attestation and,
from 0.1.1 on, against the build's: that the public repository's release workflow built it
from the release's tag. On a Mac, it checks the binary's Developer ID signature with
`codesign`. Any check failing
stops the install before anything is replaced. One that cannot run, because `gh` is
missing, signed out or older than 2.93.0, or `codesign` is
missing, is printed as *not verified* or *not checked* and the install goes on:
[check the download](#check-a-download) yourself.

### Check a download

The checksums prove a download is whole, not who published it, since they are served
beside the tarballs. What vouches for a release:

- **On any platform**, GitHub's attestation of the release: each release is immutable and
  attested, listing every file's SHA-256 digest. Use `gh` 2.93.0 or later: an older one
  sends its token outside GitHub's API while it verifies
  ([GHSA-8xvp-7hj6-mcj9](https://github.com/cli/cli/security/advisories/GHSA-8xvp-7hj6-mcj9)).
  For the latest release:

  ```sh
  gh release verify -R non-identifie/uniji
  ```

  It prints `Release <tag> verified!` and each file's digest; a tag, such as `v0.1.0`,
  before `-R` checks another release. That reads no local file. To check a tarball you
  downloaded before unpacking it:

  ```sh
  gh release verify-asset <tag> <tarball> -R non-identifie/uniji
  ```

  That says GitHub published the file, not what it was built from.

- **On any platform, from 0.1.1 on**, the build's attestation: the public repository's
  release workflow built the tarball from the tagged commit, which anyone can read. To check
  a tarball you downloaded:

  ```sh
  gh attestation verify <tarball> --repo non-identifie/uniji \
    --signer-workflow non-identifie/uniji/.github/workflows/release.yml \
    --source-ref refs/tags/<tag>
  ```

  It passes only for a build of that tag's commit, and `--format json` prints the commit.
  Releases before 0.1.1 were built elsewhere and
  carry no build attestation. On Linux, where the binaries are not signed, these two are the
  only proofs beyond the checksum.

- **On a Mac**, the binary's signature as well: it is signed with a Developer ID and
  notarized by Apple.

  ```sh
  codesign --verify --check-notarization -R=notarized -v ~/.local/bin/uniji
  ```

  It answers `valid on disk` and `explicit requirement satisfied`. A Homebrew install's
  binary is the same file, at `$(brew --prefix)/bin/uniji`.

Homebrew installs the shell completions and the man page. With the installer,
`uniji completions <bash|zsh|fish>` prints a completion script and `uniji man` prints the man
page:

```sh
uniji man > uniji.1
man ./uniji.1
```

## Keep the daemon running

The supervisor starts the daemon now and at every login, and restarts it if it stops.

| | Homebrew | Installer |
|---|---|---|
| Start, and at every login | `brew services start uniji` | `uniji-service install` |
| Restart | `brew services restart uniji` | `uniji-service restart` |
| Stop | `brew services stop uniji` | `uniji-service down` |
| State | `brew services info uniji` | `uniji-service status` |

`uniji agent add` and `uniji agent upgrade` hand the agent to the running daemon. Restart
it after any other change to the configuration file.

On Linux, a systemd user unit stops at logout and does not start at boot unless lingering
is on for your user:

```sh
loginctl enable-linger
```

## Upgrade

With Homebrew:

```sh
brew upgrade uniji
```

With the installer, which replaces the binaries in place:

```sh
curl -fsSL https://uniji.sh | sh
```

A running daemon notices its binary change within a few seconds and exits without waiting
for a turn to end, and the supervisor starts the new build. Running turns carry over,
since each agent runs under a host that outlives the daemon. When an upgrade changes how
the daemon talks to that host, a running turn closes as interrupted, and is cut short if
its agent asks anything before it ends. A daemon `uniji` started without a
supervisor is not restarted: it stays down after an installer upgrade, and may keep
running the old build after `brew upgrade`.

Agents upgrade on their own schedule:

```sh
uniji agent outdated
uniji agent upgrade
```

`uniji agent upgrade` hands the new version to the running daemon, with no restart. Running
turns and background work finish on the old version, with any prompt queued behind them. A
session moves to the new one at its first prompt after that.

`uniji agent upgrade` leaves an agent you installed yourself alone, and prints the command
to run when it knows it. Otherwise, upgrade it the way you installed it.

A reboot is not an upgrade: it ends every agent, and the turns that were running with it.

## Remove

The agents keep running after the daemon stops, so that it can pick their sessions up
again. To remove Uniji, end them before the binaries go. With Homebrew:

```sh
brew services stop uniji
uniji-service uninstall
brew uninstall uniji
```

With the installer:

```sh
uniji-service uninstall
rm ~/.local/bin/uniji ~/.local/bin/uniji-translator ~/.local/bin/uniji-service
```

## Where clients reach it

The supervised daemon listens on a Unix socket only your user can open, and the terminal
clients, `uniji` and `uniji run`, attach to it. A client on the same machine needs no
pairing: the socket belongs to your user, and any process you run is trusted with it. If no
daemon answers, `uniji` starts one itself, but that one is not supervised.

Pairing is for another device. The daemon also listens on `127.0.0.1:8450`, and pairing
gives a device, such as a phone or another computer, a token
for that listener. A paired device can run agents and read files on this
machine as you. `uniji pair` prints the link and QR code a device pairs from,
and the address and code to type instead:
[its reference](https://uniji.sh/docs/cli#uniji-pair) has the arguments.

That listener stays on loopback, so the device needs a route to it. There are two, and
`uniji pair` prints a code for the one that is set up:

- **Tailscale** (recommended): a private network only your own devices join, with an account
  on this machine and on the device. `tailscale serve --bg 8450` gives the listener an
  address over TLS.
- **OpenTunnel**: no account, and nothing to install on the device. opentunnel.xyz, a relay
  Uniji does not run, carries traffic it cannot read: encryption ends on this machine. Anyone
  on the internet can reach the pairing address, and only a code from `uniji pair` gets a
  device in. It stays off until you agree: with no route yet, `uniji pair` asks on a
  terminal, and `uniji pair --tunnel` turns it on without asking.

To turn the tunnel off, set `on = false` under `[opentunnel]` in the file
`uniji config path` prints. `server = "https://..."` in the same table uses another relay.
Restart the daemon after either.

OpenTunnel, and `uniji pair` with no address, need 0.1.2 or later: [upgrade](#upgrade) an
older install first.
