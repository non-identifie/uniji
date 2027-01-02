# Directories

`_sh.uniji/directory/list` lets a client choose where a new session will run.
The server usually runs on a different machine from the client, so the
client's own file picker would browse the wrong filesystem. The server lists
only directories inside **browsable roots**, which its operator declares. Each
request is a question about those roots, never about the whole host. The
roots bound browsing, not where a session may run ([Browsable roots](#browsable-roots)).

The chosen directory is used as `session/new`'s `cwd`
([session-setup.md](./session-setup.md)), which Uniji makes optional
([departure D1](./departures.md#d1)). ACP has no counterpart: an ACP
client names its
[working directory](https://agentclientprotocol.com/protocol/v2/session-setup#working-directory)
itself, on the machine it shares with the agent. Browsable roots are not
ACP's `additionalDirectories`, a session's workspace roots: they bound only
what this method lists.

## Capability

A server that serves `_sh.uniji/directory/list` MUST advertise
`sh.uniji/directories` in `capabilities._meta`
([initialization.md](./initialization.md#the-servers-capabilities)). A server
with no filesystem a client could browse advertises nothing.

A client that finds `sh.uniji/directories` absent MUST NOT call
`_sh.uniji/directory/list`. It can still offer a `cwd` it already knows, such as
the `cwd` of a listed session, or send none, so the session runs in the
server's default directory.

A server that lists others under `sh.uniji/backends` says on each one's entry
whether that one serves this method ([servers.md](./servers.md#capabilities)), and a
client asks it by naming one of its agents ([below](#naming-an-agent)).

## Browsable roots

A server's operator declares its roots. At least one is always declared, every
root is an absolute directory, and the same directory is never offered twice. A
root that can no longer be read is left out of what is offered, which may then be
empty ([The entry screen](#the-entry-screen)).

- The roots bound what any connection can list.
- **A root exposes everything under it, dotfiles included.** Every connection the
  server admits can list every name below a root, and on a server whose
  `sh.uniji/fetch` has [`paths`](./files.md#reading-a-file-in-a-browsable-root) can
  read every text file, image and PDF there: a `.env`, an `.ssh` directory's configuration, a
  repository's `.git/config`. Neither method hides one, so an operator declares
  roots that hold nothing the connections must not read. A server MAY keep its
  own data out of them.
- The roots bound what `_sh.uniji/directory/list` shows and which files
  [`_sh.uniji/file/fetch`](./files.md#reading-a-file-in-a-browsable-root) reads
  by path, and nothing else. They are a picker's reach, not an access
  boundary: `session/new` accepts any absolute directory, inside a root or not
  ([session-setup.md](./session-setup.md)), so a client that skips the picker
  can start a session anywhere the server can. The access boundary is who can
  reach the server at all.

## `_sh.uniji/directory/list`

`params` MAY be omitted entirely. A request with no `params` means the same as
one with no `path`. The result is a `DirectoryListing`.

| `_sh.uniji/directory/list` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `path` | params | string | absent: the [entry screen](#the-entry-screen) | an absolute path ([Containment](#containment)) | The directory to list |
| `agent` | params | string | absent: the server itself | a `name` the server advertises | Whose server is asked. See [Naming an agent](#naming-an-agent) |
| `path` | result | string | absent: the set of roots | | The canonical path of the directory listed |
| `parent` | result | string | absent: the top of a root, or the set of roots | | Where "up" leads |
| `entries` | result | array of entries | `[]` | | Rows, [ordered](#ordering) by the server |
| `isGit` | result | boolean | absent: not said | | Whether `path` is inside a git repository. Absent when the server does not say, and for the set of roots. A server that advertises `capabilities.session._meta["sh.uniji/worktree"]` SHOULD send it, and a client MUST NOT offer a new worktree for a directory listed with `isGit: false`, since `session/new` refuses one there. |
| `truncated` | result | boolean | `false` | | `true` when the directory holds entries the server left out to bound the listing. Absent means none was left out for its size. A client MUST NOT read a name's absence from a truncated listing as its absence from the directory. |

Each entry is `{name, path, browsable}`, with an optional `isRepoRoot`:

| Field | Type | Meaning |
| --- | --- | --- |
| `name` | string | What to show. For a row inside a directory, this is its name there, a symbolic link's own name included. For a root in the root set, it is the root's full path. |
| `path` | string | The absolute path to send back as the next request's `path`. |
| `browsable` | boolean | Whether this row can be opened. See [Entries](#entries). |
| `isRepoRoot` | boolean, optional | Whether this directory is a repository root. See [Entries](#entries). Absent means the server does not say, never `false`. |

```json
{ "jsonrpc": "2.0", "id": 31, "method": "_sh.uniji/directory/list", "params": { "path": "/home/u/Code" } }
```

```json
{
  "jsonrpc": "2.0",
  "id": 31,
  "result": {
    "path": "/home/u/Code",
    "entries": [
      { "name": "app", "path": "/home/u/Code/app", "browsable": true },
      { "name": "notes.md", "path": "/home/u/Code/notes.md", "browsable": false }
    ]
  }
}
```

There is no `parent` in this result because `/home/u/Code` is a root, and the
directory above it is outside every root.

## Naming an agent

A path means nothing without its machine, and no session exists yet to say which
one. `agent` is the `name` of an agent under
[`sh.uniji/agents`](./initialization.md#the-servers-capabilities), and the request is
answered by the server that runs it, from that server's own roots.

- A client choosing a directory for an agent whose `backend` is another listed
  server MUST send `agent`. It MAY send it for any agent.
- A server that lists no other MUST answer from its own roots whatever `agent`
  names.
- A server that lists others MUST pass the request to the one that runs the agent
  named, and answers from its own roots when `agent` is absent or names none it
  advertises.

## Containment

On every request, the server MUST canonicalize the requested `path` before
it decides anything. Canonicalizing resolves `..` and every symbolic link. The
server then checks whether the canonical result is inside some root, meaning
equal to a root or below it. The server MUST NOT decide containment by
comparing the path as text. A text comparison lets `..` escape, and it lets a
symbolic link pointing out of a root escape with no suspicious text in the path
at all.

A client can build a path by joining a name onto a listing's `path`. The server
MUST NOT assume a client did this safely, and applies the same check to every
path.

A client MUST send an absolute `path`. A server MUST refuse a relative `path`
with `INVALID_PARAMS` (-32602), reason `notAbsolute` and the path in
`data.path` ([errors.md](./errors.md)), before resolving it: resolved, it would depend on
the server's own working directory, which the client cannot know. This refusal
is apart from [the one below](#refusal) because it is read off the request
alone and says nothing about the filesystem.

## Refusal

If an absolute `path` cannot be listed, the server MUST answer
`PATH_NOT_BROWSABLE` (-31011), with no `data`.

The server MUST give the same refusal for every reason: the path is outside
every root, does not exist, is not a directory, cannot be read, or points out of
a root through a symbolic link. If the refusals differed, a caller could map the
filesystem outside the roots by comparing them. The message MAY echo the path
exactly as the client sent it, never the canonical path, and two refusals
differ in nothing else. See [errors.md](./errors.md).

## The entry screen

A `_sh.uniji/directory/list` with no `path` returns the entry screen. The entry
screen never fails.

- With **two or more** roots, it is the set of roots. The listing has no `path`
  and no `parent`. Each root is one entry with `browsable: true`, named by its
  full path, in the order the operator declared. A root that can no longer be
  read is left out instead of failing the whole screen.
- With **exactly one** root, it is that root's contents, as for a request
  naming that root. `path` is present and `parent` is absent. If that single
  root cannot be listed, the server falls back to the root set, which is then
  empty.

A client MUST use the presence of `path` to tell which kind of screen it
received. It MUST NOT guess how many roots the server has.

## Entries

- **The server never filters.** A directory's files appear as entries with
  `browsable: false`, and entries starting with `.` are listed too. The
  server MUST NOT leave an entry out because of its kind or its name, except a
  name that is not valid UTF-8 (**Names** below), since it cannot know what the
  client is picking for. One that bounds a listing's size
  says so with `truncated`. A client filters for what it
  picks: a directory picker may draw directories only, or grey files out. A
  client that hides entries SHOULD say how many it hid, so a directory that
  renders empty does not read as the wrong directory.
- **`browsable` means the row can be opened.** The server MUST set it to
  true only when the entry's canonical target is a directory **inside a root**.
  It uses the same check the next request would run, so a client can open every
  row marked `browsable: true`.
- **Symbolic links.** A link whose target is a directory inside a root is an
  ordinary directory row. Its `path` is the canonical target, so opening it lists
  the target. A link that points out of every root, or that cannot be resolved,
  is still listed, because its name is in the directory, but it has
  `browsable: false`, and its `path` is where the link sits, not where it
  points. Requesting that path is refused.
- **Identity.** A link and its target in one directory are two rows with the same
  `path`. A `name` appears once in a listing, so a client that identifies rows MUST
  do it by `name`, compared byte for byte: a host may hold two names that differ
  only in their Unicode normalization.
- **Paths.** For a row that can be opened, `path` is canonical. A client MUST
  send it back unchanged, and SHOULD NOT build paths by itself.
- **Names.** The server leaves out an entry whose name is not valid UTF-8. It
  MUST NOT replace invalid bytes with other characters, because the altered
  name would not resolve when the client sent it back.
- **Repository roots.** `isRepoRoot: true` means the directory holds a `.git`
  entry, a directory or a file, so a linked worktree's and a submodule's
  checkout count. A server sends it only on a row with `browsable: true`, and
  `false` only when it looked and found none. A client MUST NOT read an absent
  `isRepoRoot` as `false`: a row with none is unknown, as every row is from a
  server that never sends the field. It says nothing about a directory inside
  a repository but below its root; the listing's own `isGit` covers that for
  the directory listed.
- **Nothing else.** An entry has only `name`, `path`, `browsable` and
  `isRepoRoot`. There is no size, time, permission or link target.

## Parent

`parent` is included only when the directory above the listed one is itself
inside a root. At the top of a root, `parent` is absent. A client MUST NOT work
out "up" by removing the last part of the path. At a root's top, that directory
is outside every root and would be refused.

## Ordering

The server sorts the entries, and a client MUST keep that order. Entries with
`browsable: true` come first, then the rest. Each group is sorted by `name`,
comparing Unicode code points. This is not a locale-aware sort, so `Zeta` comes
before `alpha`. The filesystem's own order is arbitrary and can change between
two reads, so the server never uses it.
