# Session diff

`_sh.uniji/session/diff` answers what a session's worktree changed, as files and
the lines that differ in each, so a client can show the work without asking the
agent. The server computes it, from the git repository the session's directory is
in. Reading one changes nothing: not the files, not the index, not `HEAD`.

ACP has no counterpart. A [tool call's diff](./tool-calls.md) is what one edit
did, as the agent reported it; this is what the files hold now, whoever wrote
them.

## Capability

A server that serves `_sh.uniji/session/diff` MUST advertise `sh.uniji/diff` in
`capabilities.session._meta`
([initialization.md](./initialization.md#the-servers-capabilities)). A client that
finds it absent MUST NOT call the method, and shows no diff.

A server that relays others passes the request to the server that holds the
session, whose own capability decides ([servers.md](./servers.md#capabilities)).

## `_sh.uniji/session/diff`

```json
{"jsonrpc": "2.0", "id": 21, "method": "_sh.uniji/session/diff",
 "params": {"sessionId": "7"}}
```

```json
{"jsonrpc": "2.0", "id": 21, "result": {
  "offers": ["base", "last_turn"],
  "compared": {"kind": "base", "name": "main",
    "commit": "0a1b2c3d4e5f60718293a4b5c6d7e8f901234567"},
  "root": "/work/app",
  "revision": "r1",
  "files": [
    {"path": "Cargo.lock", "status": "modified", "additions": 4000, "deletions": 12,
     "generated": true, "heldBack": "on_request"},
    {"path": "src/lib.rs", "previousPath": "src/main.rs", "status": "renamed",
     "additions": 1, "deletions": 1, "patch": "@@ -1 +1 @@\n-a\n+b\n"}
  ]
}}
```

| `_sh.uniji/session/diff` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The session whose files are compared |
| `comparison` | params | string | `"base"` | `"base"` or `"last_turn"` | [What to compare with](#what-is-compared) |
| `path` | params | string | absent: every file | | Answer with [this file alone](#a-file-held-back) |
| `check` | params | string | absent: send the files | a `revision` | [Whether an earlier answer is out of date](#an-answer-out-of-date) |
| `offers` | result | array of strings | required | empty: no diff | The comparisons the session can be asked for now |
| `compared` | result | object | absent: no diff | | [What the files were compared with](#what-is-compared) |
| `root` | result | string | absent: no diff | an absolute path | The repository, which every `path` is relative to |
| `revision` | result | string | absent: no diff | opaque | Names this answer, for a later `check` |
| `outdated` | result | boolean | absent: no `check` was sent | | Whether the diff has changed since the `check` |
| `files` | result | array of objects | absent: no diff, or a `check` was sent | [5,000](#a-file-held-back) | [The files that changed](#files), in the order of their paths |
| `truncated` | result | boolean | `false` | | More files changed than `files` holds |

**A session whose directory is in no git repository has no diff.** The answer is
`{"offers": []}` and nothing else, not an error.

A request naming a session the server does not list is refused with
`RESOURCE_NOT_FOUND`, and one whose directory is gone or cannot be read with
`INVALID_PARAMS`, reason `cwdUnavailable` ([errors.md](./errors.md)). A
sub-agent's session is answered for the directory of the session it works for. A
repository the server cannot read, or not in the time it allows, is an
`INTERNAL_ERROR`, never an absent diff.

A server MUST NOT hold up the connection's other requests while it computes a
diff, so its answer MAY come after those of later requests.

## What is compared

One side is always the files as they are: uncommitted changes and untracked files
are in, and files git ignores are left out. So is a file git cannot read, such as one
the server has no permission for, or a nested repository with no commit yet; the rest is
answered. The whole repository is compared,
whichever of its directories the session runs in. Work another session did in the same checkout
is in the answer too, since git cannot tell the two apart.

`compared` says what the other side was:

| `kind` | `name` | `commit` | Compared with |
| --- | --- | --- | --- |
| `base` | the branch | the commit | Where the branch parted from the one named |
| `uncommitted` | absent | the last commit; absent when there is none | The last commit, since no base was found |
| `last_turn` | absent | absent | The files as they were when the last turn's prompt was sent |

A `kind` a client does not know is a point it cannot describe; the files are still
what differs from it.

A server that does not learn the commit leaves `commit` out.

### Since the base

`offers` holds `base` for every session that has a diff. The server MUST NOT fetch
to answer, neither a branch nor an object a partial clone left behind; a comparison
that needs such an object is an `INTERNAL_ERROR`.

- **The base is the repository's default branch**, which is the one `origin` names
  as its own. The files are compared with the commit where the two histories part.
  The server reads the local copy of the default branch and `origin`'s as last
  fetched, and takes the later parting, so a stale copy never shows others' merged
  work as the session's. `name` is the branch's, such as `main`.
- **On the default branch itself, the base is its upstream**, so the answer is what
  is not pushed. `name` is the upstream's, such as `origin/main`.
- **Where neither is found**, with no default branch known, no upstream or no
  history in common, `kind` is `uncommitted`: the answer is only what is not committed, and a
  client SHOULD say so.

### The last turn

`last_turn` compares with the files as they were just before the prompt that
started the last turn. A [steer](./steering.md) belongs to its turn and does not
move that point.

A server MUST offer it only where every change since then is the session's own: in a
worktree the server made, which no other session works in. A
[fork](./fork.md) that shares its parent's worktree is not offered it, and neither is
the parent while the fork is in the list. Nor is any session while a server this one
relays has yet to say whether it has one there. `offers` can therefore change from one answer to the
next.

A `comparison` the session is not offered, or the server does not know, is answered
as `base`, which `compared` says.

## Files

| Member | Type | Absent | |
| --- | --- | --- | --- |
| `path` | string | never | Where the file is, or was when it was deleted |
| `previousPath` | string | not renamed | Where a renamed file was |
| `status` | string | never | `added`, `modified`, `deleted` or `renamed`. Read any other as `modified` |
| `additions`, `deletions` | integer | binary, or not counted | Lines added and removed |
| `binary` | boolean | `false` | The file is no text, and has no `patch` |
| `size` | integer | not binary, or not learned | A binary file's bytes; a deleted one's as it was |
| `generated` | boolean | `false` | [A tool wrote it](#generated-files) |
| `heldBack` | string | the changes are sent | [Why a text file has no `patch`](#a-file-held-back) |
| `patch` | string | binary, or held back | The changes |

`patch` holds the hunks of a unified diff with three lines of context, from the
first `@@`, with no file header above them. It is empty where no line changed, as
for a file only moved or made executable. Bytes that are not UTF-8 are replaced
by U+FFFD, in `patch` and in `path`.

A server that cannot tell a binary file's size leaves `size` out, and a client
shows the file without it.

### Generated files

A file is `generated` when the repository marks it `linguist-generated` in
`.gitattributes`, or when it is a lock file a package manager writes, such as
`Cargo.lock` or `package-lock.json`. The repository's word wins: a lock file marked
`-linguist-generated` is not. A client can keep them apart from the work.

### A file held back

A server keeps an answer to a size a phone can take. A text file whose changes it
leaves out has `heldBack` in place of `patch`, with its counts where they are known:

| `heldBack` | Meaning |
| --- | --- |
| `on_request` | The changes are long. A request with this file's `path` answers them |
| `unavailable` | The server cannot send them. Read any other value so |

| Limit | Value |
| --- | --- |
| A file's changed lines, before it is held back | 3,000 |
| A file's `patch`, before it is held back | 256 KiB |
| Every `patch` of one answer | 8 MiB; the files past it are `on_request` |
| The `patch` of a file asked for alone | 8 MiB; past it the file is `unavailable` |
| `files` | 5,000; past it `truncated` is `true` |

Sizes are of the text as sent, in UTF-8. A server MAY send less, never more. One whose source gives it no changes for a file
it lists sends `unavailable` at once.

**A request with a `path`** answers with that file alone in `files`, matched against
the `path` of an earlier answer, and its `patch` whatever held it back `on_request`. `files` is
empty when the file no longer differs. The client sends the `comparison` it asked
the list with.

## An answer out of date

The server sends no event when files change. A client that shows a diff sends its
`revision` back as `check`, with the same `comparison`, when it has reason to, such
as the end of a turn or the person returning to it. The answer carries `outdated`,
the `revision` as it is now, and no `files`, whatever `path` says. A client SHOULD
then offer the newer diff rather than replace the one being read.

A `revision` is good for as long as the client keeps it: one the server never
issued, or issued before it restarted, is out of date unless nothing differs.
