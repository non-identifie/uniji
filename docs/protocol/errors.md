# Errors

A refused request is answered with a JSON-RPC error response, as ACP's are.
The Uniji protocol uses ACP's codes for ACP's meanings: the five JSON-RPC 2.0
reserves, and the five ACP defines beside them. Uniji's own codes sit in
`-31999` to `-31000`, outside the two ranges ACP
[reserves](https://agentclientprotocol.com/protocol/v2/error) for JSON-RPC and
for itself, `-32768` to `-32000` and `-32899` to `-32800`, so ACP can claim no
number of Uniji's and an ACP client never reads one of Uniji's codes as ACP's.

```json
{"jsonrpc": "2.0", "id": 7, "error": {
  "code": -32002,
  "message": "unknown session s-1",
  "data": {"sessionId": "s-1"}
}}
```

| Member | Type | |
| --- | --- | --- |
| `code` | integer | What went wrong. With `data.reason` where it has one, the only thing a peer acts on |
| `message` | string | A sentence for a developer to read, in English |
| `data` | any | OPTIONAL. Structured detail, defined per code or on the method's page. See [Who an error is for](#who-an-error-is-for) |

## Rules

- The server MUST answer every request it receives with exactly one response,
  a result or an error. A message too malformed to carry a recoverable `id` is
  answered with `"id": null`; see [transports.md](./transports.md#malformed-messages).
- A peer MUST decide what to do from `code` and `data.reason`, and for `-32002`
  from [`data.sessionId`](#-32002-resource_not_found), and MUST NOT parse
  `message`. The wording of a message MAY change in any release.
- A peer MUST treat a code it does not know as a refusal of that one request,
  as ACP's generic failure ([ACP](https://agentclientprotocol.com/protocol/v2/error#error-codes)).
  An unknown code is never a reason to close the connection, and it MUST
  survive decoding: `code` is an integer, not a closed set, as ACP's
  `ErrorCode` is.
- A peer MUST ignore members of `data` it does not recognise.
- **ACP's codes keep ACP's meanings.** Uniji sends an ACP code only for what
  ACP means by it, and never takes a number in ACP's reserved ranges for a code
  of its own.
- **A refusal that names an existing method is never `-32601`.** `-32601` means
  the method does not exist. A method that exists but is refused (the caller
  has not completed `initialize`, or this connection is not granted the method)
  is refused with another code, because `-32601` sends a caller looking for a
  typo it did not make. A capability-gated method the server did not
  advertise does not exist for that connection, and is answered `-32601`, as
  ACP has it ([Unknown methods](https://agentclientprotocol.com/protocol/v2/error#unknown-methods)).
- One code is one meaning. Where several causes share a code (`-31008`,
  `-31011`), it is because a caller can act on none of them differently, or
  must not be able to tell them apart. Where a person can, `data.reason` names
  the cause under the one code. ACP gives `-32600` and `-32002` more than one
  case each; `data.reason` and `data.sessionId` tell them apart.
- A new code is an addition: it takes the next unused number in the Uniji
  range, `-31999` to `-31000`. A retired code's number is never reused,
  and an existing code's meaning MUST NOT change. See
  [extensibility.md](./extensibility.md).

### Precedence

When a request could be refused for more than one reason, the server checks in
this order and answers with the first that applies:

1. The message does not decode as JSON (`-32700`), or not as an envelope
   (`-32600`, with no reason).
2. The connection has not completed `initialize`, and the method is anything
   but `initialize`, including a method this server does not know (`-32600`,
   reason `initializeRequired`); or the method is `initialize` and the
   connection has had [another request](./initialization.md#repeating-initialize)
   since it completed one (`-32600`, reason `alreadyInitialized`).
3. The connection is not granted the method (`-31009`).
4. The method does not exist (`-32601`).
5. The params do not decode (`-32602`). `initialize` reads `protocolVersion`
   first, and refuses one below those it speaks before reading the rest
   (`-32022`).
6. The method's own refusals, in the order its page gives.

## Who an error is for

An error is either for the user, to understand the issue and at best to fix it,
or for a developer, to diagnose it. A client localizes the first and does not
localize the second. The code, with `data.reason` where it has one, says which,
so a client never has to guess from a message whether a person can act on it.

```json
{"jsonrpc": "2.0", "id": 7, "error": {
  "code": -32602,
  "message": "photo.png is 31457280 bytes, over the 20971520 an upload may be",
  "data": {"reason": "tooLarge", "what": "upload", "name": "photo.png", "size": 31457280, "limit": 20971520}
}}
```

- A client MUST choose what it tells a person from `code` and `data.reason`,
  and for `-32002` from `data.sessionId`, filling the sentence from the other
  members of `data`. `message` is developer text: a client MUST NOT show it as
  the explanation.
- When a client tells a person of a code or a reason it does not know, or of a
  developer code, it MUST use a generic localized sentence, with `message` as an
  expandable, copyable detail.
- `data.detail`, where the table allows it, is the agent's own words, such as
  its remedy or its refusal. It stays in English, as agent output does, and a
  client MAY show it under the localized sentence.
- A reason is stable as a code is: a new one is an addition, a retired one's name
  is never reused, and an existing one's meaning MUST NOT change.
- An agent that fails to serve a request is not a bug in the server. A
  server MUST answer it with `-31004`, and keep `-32603` for its own broken
  invariants. A refusal a method's page specifies keeps its own code, and a
  failed turn's `error` follows [prompt-turn.md](./prompt-turn.md#a-turn-that-fails).

| For | Codes |
| --- | --- |
| The user, by the code alone | `-32000`, `-32002`, `-32004`, `-32022`, `-32800`, `-31001`, `-31008`, `-31011`, `-31013`, `-31020` |
| The user, by `data.reason` | `-31004`; `-32602` when it carries one |
| A developer | `-32700`, `-32600`, `-32601`, `-32603`, `-31009`; `-32602` when it carries no `data.reason` |

The reasons, with the members each carries (`?` marks an optional one). Those
under `-32600` are for a developer:

| Code | `data.reason` | Other members | Means | Raised by |
| --- | --- | --- | --- | --- |
| `-32600` | `initializeRequired` | | A request other than `initialize` arrived before `initialize` completed | Any request before `initialize` |
| `-32600` | `alreadyInitialized` | | `initialize` followed [another request](./initialization.md#repeating-initialize) on a connection that had completed one | `initialize` |
| `-31004` | `unreachable` | | The agent did not answer, its connection is gone, or the server is stopping. On a method that gives `unanswered`, what was asked was not done | `session/new`, `session/options`, `session/prompt`, `session/resume`, `session/fork`, `session/set_config_option`, `_sh.uniji/session/rewind`, `_sh.uniji/permission/respond`, `_sh.uniji/elicitation/respond`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout` |
| `-31004` | `unanswered` | | The request was sent and no answer came, so what it asked may have been done. Only on a method whose page gives it | A steering `session/prompt`, `_sh.uniji/session/rewind`, `_sh.uniji/permission/respond`, `_sh.uniji/elicitation/respond` |
| `-31004` | `agentFailed` | `detail?` | The agent answered, with a failure no method's page specifies as a refusal | `session/new`, `session/options`, `session/prompt`, `session/resume`, `session/fork`, `_sh.uniji/session/rewind`, `_sh.uniji/permission/respond`, `_sh.uniji/elicitation/respond`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout` |
| `-31004` | `cannotRun` | `name`, `detail?` | The named agent is installed wrongly or cannot start | `session/new`, `session/options`, `session/prompt`, `session/resume`, `session/fork`, `session/set_config_option`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout` |
| `-31004` | `hooksNotLoaded` | `name`, `detail?` | The named agent would run none of the hooks the server requires on its tool calls; `detail` says why and what to do | `session/new`, `session/prompt`, `session/resume`, `session/fork`, `session/set_config_option`, `_sh.uniji/session/rewind` |
| `-31004` | `signedOut` | `name`, `resource?`, `detail?` | The named agent needs a sign-in. With `resource`, a URL, it is one to that resource which the server does not hold; without it, the person signs the agent in where it runs, and `detail` says where | `session/new` |
| `-31004` | `notConfigured` | `name` | The server's configuration no longer declares the session's agent | `session/prompt`, `session/fork`, `session/set_config_option` |
| `-31004` | `noProvider` | | The server has no agent it can run | `session/new`, `session/options` |
| `-32602` | `unknownAgent` | `name`, `available?` | The server offers no agent by that name | `session/new`, `session/options`, `_sh.uniji/auth/status`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout` |
| `-32602` | `noDefault` | `what` (`agent`, `cwd`) | The request named none, and the server has no usable default | `session/new`, `session/options` |
| `-32602` | `cwdUnavailable` | `cwd`, `detail?` | The directory is relative, missing, unreadable or not a directory | `session/new`, `session/options`, `session/fork`, `_sh.uniji/session/diff` |
| `-32602` | `notAbsolute` | `path` | The path a directory listing was asked for is relative | `session/new`, `_sh.uniji/directory/list` |
| `-32602` | `notARepository` | `cwd` | The directory is not in a git repository, so it has no worktree to make | `session/new` |
| `-32602` | `noCommits` | `cwd` | The directory is in a git repository with no commit to cut a worktree from | `session/new` |
| `-32602` | `worktreeFailed` | `cwd`, `detail?` | The server makes worktrees, and could not make one from this directory | `session/new` |
| `-32602` | `noWorktrees` | `detail?` | The server makes no worktrees | `session/new` |
| `-32602` | `tooLarge` | `what` (`fetch`, `preview`, `upload`, `prompt`, `pushUrl`, `sendToken`), `limit`, `size?`, `name?` | Over a size limit, in bytes | `session/prompt`, `_sh.uniji/file/upload`, `_sh.uniji/file/fetch`, `_sh.uniji/push/register` |
| `-32602` | `noPreview` | | The server cannot draw a still of this file, so a client shows its type instead | `_sh.uniji/file/fetch` |
| `-32602` | `unsupportedContent` | `kind?`, `mime?`, `name?` | The session's agent does not take this content | `session/prompt` |
| `-32602` | `systemPromptUnsupported` | `mode?` | The session's agent cannot apply this `systemPrompt`, or its `mode` | `session/new`, `session/resume`, `session/fork` |
| `-32602` | `systemPromptBound` | | The session is bound to an agent holding another `systemPrompt` | `session/resume` |
| `-32602` | `mcpServerUnsupported` | `name`, `transport` | The session's agent, or the server, takes no MCP server of this transport | `session/new`, `session/resume`, `session/fork` |
| `-32602` | `mcpServerNameTaken` | `name` | An MCP server of this name is the server's own, or given twice | `session/new`, `session/resume`, `session/fork` |
| `-32602` | `additionalDirectoriesUnsupported` | | The session's agent, or the server, takes no `additionalDirectories` | `session/new`, `session/resume`, `session/fork` |
| `-32602` | `setupBound` | `member` | The session is bound to an agent holding other `mcpServers` or `additionalDirectories` | `session/resume` |
| `-32602` | `uploadGone` | `name` | The server no longer holds the upload | `session/prompt`, `session/fork` |
| `-32602` | `steeringUnsupported` | | The session, as it is bound now, has a turn running that takes no message | `session/prompt` |
| `-32602` | `rewindUnsupported` | | The session's `capabilities.rewind` does not list the mode asked for | `_sh.uniji/session/rewind` |
| `-32602` | `forkUnsupported` | | The session's `capabilities.fork` is absent, or lists only `context` and the fork has no `prompt`; or the fork is a side chat, and `capabilities.fork.sideChat` is not `true` or it has no `prompt` | `session/fork` |
| `-32602` | `noForkPoint` | `detail?` | The session cannot be cut at the point asked for | `session/fork`, `_sh.uniji/session/rewind` |
| `-32602` | `explainUnsupported` | | The session's `capabilities.explain` is absent: the server has no agent to explain its commands | `_sh.uniji/session/explain` |
| `-32602` | `answerRequired` | `key` | An elicitation's answer leaves out a required field | `_sh.uniji/elicitation/respond` |
| `-32602` | `answerRefused` | `key?`, `detail?` | The server or the agent refused the answer to an elicitation, over the field `key` when it names one | `_sh.uniji/elicitation/respond` |
| `-32602` | `optionRefused` | `detail?`, `confirm?` | The agent refused the value of a config option, or with `confirm` takes it only once a person confirms it ([session-config-options.md](./session-config-options.md#a-set-the-agent-holds)) | `session/set_config_option` |
| `-32602` | `archiveHeld` | `detail`, `hook?` | A guard of `PreArchive` refused the archive, or failed where a failure reads as a refusal; `detail` is its reason and `hook` its command. With several objections, `detail` lists each with its hook and `hook` is the first that refused. Also when the agent was already asked to check and the session is still open, with no `hook` | `session/archive` |
| `-32602` | `promptDenied` | `detail` | A guard of `UserPromptSubmit` refused the prompt; `detail` is its reason. Nothing was recorded | `session/prompt`, `session/fork` |
| `-32602` | `titleEmpty` | | The title is empty after trimming | `session/set_title` |
| `-32602` | `titleTooLong` | `limit` | The title is over the limit, in characters | `session/set_title` |
| `-32602` | `titleRefused` | `detail`, `hook?` | No title was generated: a `SessionTitle` hook refused or failed, `hook` its command or prompt, or the session's agent wrote none; `detail` says why | `session/set_title` |
| `-32602` | `titleSuperseded` | `title` | The session was titled while a title was generated for it; `title` is the one it has | `session/set_title` |
| `-32602` | `nothingToName` | | The session has no message to generate a title from | `session/set_title` |
| `-32602` | `sessionAsleep` | | No agent is bound to the session, and the request needs one | `session/set_title` |
| `-32602` | `sessionReadOnly` | `detail?` | The agent will not let this connection drive the session | `session/prompt` |
| `-32602` | `sessionArchived` | | The session is archived, and takes no such request until it is unarchived | `session/resume`, `_sh.uniji/session/set_mark`, `_sh.uniji/session/set_parent`, `_sh.uniji/session/detach` |
| `-32602` | `notDetachable` | | The session is not a side chat tied to its parent, or its server cannot detach it | `_sh.uniji/session/detach` |
| `-32602` | `tooManyBindings` | `limit` | The server holds as many push bindings as it takes | `_sh.uniji/push/register` |
| `-32602` | `accessRevoked` | | The access the connection was admitted with has been revoked since | `_sh.uniji/push/register` |

## ACP's codes

ACP's [error codes](https://agentclientprotocol.com/protocol/v2/error#error-codes),
JSON-RPC's five among them, mean what ACP says. Uniji narrows six:

- `-32603` is a broken invariant of the server's own. An agent's failure is
  [`-31004`](#-31004-agent_unavailable).
- `-32800` answers a `session/prompt` withdrawn or discarded before it is
  inserted ([prompt-turn.md](./prompt-turn.md#accepted-queued-and-inserted)).
- `-32000` only relays an agent's refusal ([below](#-32000-auth_required)).
- `-32004` only relays an agent's overload ([below](#-32004-overloaded)).
- `-32002` has two cases, a session and a file ([below](#-32002-resource_not_found)).
- `-32022`'s `data` holds `requested`, the caller's version, and `supported`,
  the versions the server speaks ([initialization.md](./initialization.md#protocol-version)).

`-32602` covers params that fail to decode for any method, and these refusals
of params that decode:

| Method | Refused |
| --- | --- |
| `session/list` | A relative `cwd`; an `archived` other than `"exclude"`, `"only"` and `"include"`; a non-null `cursor`, which the server never issues ([session-setup.md](./session-setup.md#listing-sessions)) |
| `session/new` | An `agent` the server was not started with; a `cwd` that is relative, missing, unreadable or not a directory; a `systemPrompt` the session's agent cannot apply (`systemPromptUnsupported`); an MCP server or roots it does not take (`mcpServerUnsupported`, `additionalDirectoriesUnsupported`), a server name already held (`mcpServerNameTaken`), or a relative root or stdio `command` (`notAbsolute`) |
| `session/options` | An agent, a `cwd` or `additionalDirectories` that `session/new` would refuse; `additionalDirectories` other than those of the session `sessionId` names; the `sessionId` of a listed session whose set the server does not read ([session-config-options.md](./session-config-options.md#before-a-session-exists)) |
| `tool_call/cancel`, `terminal/cancel` | A tool call or terminal that does not advertise `capabilities.cancel`, as ACP has it |
| `session/prompt` | An empty `prompt`; a block the session's `promptCapabilities` do not grant; a `resource_link` to an upload the server no longer holds; a `_meta["sh.uniji/prompt"].sender` naming a session the server does not list; a `_meta["sh.uniji/prompt"].delivery` the server does not know; a steer to a running turn that takes no message (`steeringUnsupported`) |
| `session/rewind` | A `cursorId` the server did not issue, or one a rewind dropped (`noForkPoint`); a `mode` the session does not list (`rewindUnsupported`) |
| `_sh.uniji/session/rewind` | A `mode` the session's `capabilities.rewind` does not list (`rewindUnsupported`); a `messageId` that names no prompt, or one the agent cannot cut before (`noForkPoint`) |
| `session/fork` | A fork the session's `capabilities.fork` does not grant (`forkUnsupported`); a `cwd` `session/new` would refuse; a `cursorId` the server did not issue, or one beside a `messageId`; a `sideChat` beside either; a `messageId` that names no prompt, a `sideChat.messageId` that names no message, or a point the agent cannot cut at (`noForkPoint`); a `prompt` `session/prompt` would refuse, unless it is empty; a `systemPrompt` the agent cannot apply (`systemPromptUnsupported`); servers or roots `session/new` would refuse |
| `session/resume` | An archived session (`sessionArchived`); a `replayFrom` cursor the server does not know; a `systemPrompt` the session's agent cannot apply (`systemPromptUnsupported`), or another than the bound agent holds (`systemPromptBound`); servers or roots `session/new` would refuse, or others than the bound agent holds (`setupBound`) |
| `_sh.uniji/file/upload` | `data` that is not base64, or larger once decoded than the advertised `maxSize` |
| `_sh.uniji/file/fetch` | A `uri` outside the schemes the server issues; a file over `maxSize`; a `preview` of a file the server cannot draw a still of |
| `session/set_title` | A title empty after trimming, or longer than 200 characters; no `title`, on a server that generates none; [a title that could not be generated](./session-setup.md#asking-for-a-title) |
| `_sh.uniji/session/set_mark` | A mark the server does not know or does not serve; an archived session (`sessionArchived`) |
| `_sh.uniji/session/set_parent` | A `parent` the server does not list, that is the session itself or under it, or that is a sub-agent; a sub-agent or a side chat still tied to its parent as the session; either one archived (`sessionArchived`) ([session-setup.md](./session-setup.md#moving-a-session)) |
| `_sh.uniji/session/detach` | A session that is not a tied side chat, or one the server cannot detach (`notDetachable`); an archived one (`sessionArchived`) ([session-setup.md](./session-setup.md#detaching-a-side-chat)) |
| `_sh.uniji/session/diff` | A session whose directory is gone or cannot be read (`cwdUnavailable`) ([session-diff.md](./session-diff.md)) |
| `_sh.uniji/session/explain` | A session that lists no `capabilities.explain` (`explainUnsupported`); a `toolCallId` the session does not hold, or one of a call that runs no command, or whose agent has not said its command yet ([tool-calls.md](./tool-calls.md#explaining-a-command)) |
| `_sh.uniji/permission/respond` | An `optionId` the agent did not offer for that permission; an outcome other than `selected` or `cancelled`; `cancelled` on a server whose agent takes only an offered option ([permissions.md](./permissions.md#cancelling)) |
| `_sh.uniji/elicitation/respond` | A response that does not fit the form (`answerRefused`); a required field left out, where the server checks it (`answerRequired`); a response the agent refused (`answerRefused`) |
| `session/set_config_option` | Beyond [ACP's own](https://agentclientprotocol.com/protocol/v2/error#invalid-parameters): a value not of `type` `id` for the synthesised legacy `mode` option; a refusal by the agent, carrying its message ([session-config-options.md](./session-config-options.md)) |
| `_sh.uniji/push/register` | A `pushUrl`, `sendToken` or `key` the page does not allow; a `pushUrl` or `sendToken` over the server's bound (`tooLarge`); a connection whose access was revoked (`accessRevoked`); one binding more than the server holds (`tooManyBindings`) ([push.md](./push.md#_shunijipushregister)) |
| `_sh.uniji/subscribe` | A topic that is none of `sessions`, `accounts`, `auth` and `session:<id>`; a topic the server's `sh.uniji/subscriptions` does not list, such as `accounts` on a server that does not advertise it |
| `_sh.uniji/auth/status`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout` | An `agent` the server does not list (`unknownAgent`); a login's `methodId` the agent does not list, or of a kind the server cannot run ([accounts.md](./accounts.md#_shunijiauthlogin)) |
| `_sh.uniji/directory/list` | A relative `path` ([directories.md](./directories.md#containment)) |

## Uniji codes

| Code | Name | Meaning | Raised by |
| --- | --- | --- | --- |
| `-31001` | `UNSUPPORTED_PROTOCOL_VERSION` | The caller's Uniji protocol `version` (in `_meta["sh.uniji/initialize"]`, not ACP's `protocolVersion`) is not the one the server speaks | `initialize` |
| `-31004` | `AGENT_UNAVAILABLE` | The agent side could not serve the method: the agent would not start or is advertised as unavailable, or its connection is gone | `session/new`, `session/options`, `session/prompt`, `session/resume`, `session/cancel`, `_sh.uniji/session/rewind`, `session/fork`, `session/set_config_option`, `_sh.uniji/permission/respond`, `_sh.uniji/elicitation/respond`; and a failed turn's `error` ([prompt-turn.md](./prompt-turn.md#a-turn-that-fails)) |
| `-31005`, `-31006`, `-31007` | | Reserved for a surface outside this specification | |
| `-31008` | `UNKNOWN_PERMISSION` | The permission is not pending: it never existed, it was already answered, or it was already resolved as cancelled. `data.outcome?` is what it resolved with | `_sh.uniji/permission/respond` |
| `-31009` | `METHOD_NOT_GRANTED` | The method exists, but this connection is not granted it | Any method a server withholds from a connection of its own kind, such as a write to a read-only server |
| `-31011` | `PATH_NOT_BROWSABLE` | The server will not list that path | `_sh.uniji/directory/list` |
| `-31013` | `UNKNOWN_ELICITATION` | The elicitation is not pending: it never existed, it was already answered, or it was already resolved as `cancel`. `data.response?` is what it resolved with | `_sh.uniji/elicitation/respond` |
| `-31020` | `TURN_RUNNING` | The session is at work, on a turn or on the agent's own work, and the method needs it between turns | `_sh.uniji/session/rewind` on a session whose `capabilities.rewind.duringTurn` is `refuse`; `session/prompt` for a slash command, from a server that runs one only between turns ([prompt-turn.md](./prompt-turn.md#where-the-prompt-is-recorded)) |
| `-31021`, `-31022`, `-31023` | | Reserved for a surface outside this specification | |

What each method raises, and when, is specified on the method's own page. The
notes below cover what a code means across methods.

### `-32000` AUTH_REQUIRED

An agent that needs a login answers ACP's `-32000`. The server MAY relay it
with the agent's message, so a client can tell a person the login failed, and
otherwise answers `AGENT_UNAVAILABLE`. A client renews it with
[`_sh.uniji/auth/login`](./accounts.md#_shunijiauthlogin) on a server that advertises
`sh.uniji/auth`, and tells the person to renew it on the server's host on one that
does not. The server never sends `-32000` for a reason of its own.

### `-32002` RESOURCE_NOT_FOUND

ACP's code for a named resource that does not exist. `data.sessionId` tells its
two cases apart:

- **A session.** A request that names a session the server does not list MUST be
  refused with `-32002` whose `data.sessionId` is the id the request named, as
  ACP has it
  ([Unknown sessions](https://agentclientprotocol.com/protocol/v2/error#unknown-sessions)).
  ACP's other case holds too: a session-scoped request naming a session not
  active on the connection is refused the same way
  ([session-setup.md](./session-setup.md#a-session-active-on-a-connection)).
  ACP's two exceptions hold: `session/close` and `session/delete` answer `{}`
  ([session-setup.md](./session-setup.md#closing-a-session)).
- **A file.** `_sh.uniji/file/fetch` of a `uri` in a scheme the server issues that
  resolves to nothing ([files.md](./files.md#fetching-a-file)) is refused with
  `-32002` without `data.sessionId`, even when the request's own `sessionId`
  names a session the server does not list.

A failed turn's `_sh.uniji/error` keeps an agent's code and not its `data`
([transcript.md](./transcript.md#_shunijierror)), so a client MUST NOT read either
case from a `-32002` there.

### `-32004` OVERLOADED

ACP's code, unstable: the agent, or a service it depends on, is at capacity, and a
later attempt can succeed. A server that receives it from an agent MUST answer the
client with `-32004` and the agent's message, both as a method's refusal and as a
failed turn's `error`, rather than `-31004`. The server never sends `-32004` for a
reason of its own. A client SHOULD tell a person to try again, distinctly from a
generic failure.

An overload an agent reports only as a typed failure
([transcript.md](./transcript.md#typed-failures)) stays one, told by its category and
actions.

### `-31004` AGENT_UNAVAILABLE

The request was well formed and named a session that exists, and the failure
is on the agent's side of the server. A `session/prompt` or
`session/set_config_option` on a session with no agent behind it binds an ACP
session first, starting the agent if needed, so either can raise it for a
session that was asleep. A session restored from disk whose agent the server
no longer runs is refused this way too, because the caller named no agent
and has no params to correct.

Where a page gives `unanswered` ([steering.md](./steering.md#when-a-steer-fails),
[rewind.md](./rewind.md#when-a-rewind-fails),
[permissions.md](./permissions.md#_shunijipermissionrespond),
[elicitation.md](./elicitation.md#_shunijielicitationrespond)), the reason also
says whether what was asked may have been done: `unreachable` says it was not,
and `unanswered` that it may have been.

An agent's refusal takes another code only where a method's page assigns one: its refusal of
`session/set_config_option` is `-32602`
([session-config-options.md](./session-config-options.md)), and so is its refusal of an
elicitation's response ([elicitation.md](./elicitation.md#_shunijielicitationrespond)).

### `-31008` UNKNOWN_PERMISSION

One code for an id that never existed, one another connection already
answered, and one the server already resolved as `cancelled` (a turn
cancelled, a session closed, or the agent withdrawing the request). Whichever
it was, the correct handling is the same: dismiss the prompt. `data.outcome`,
where it is there, says what won. See [permissions.md](./permissions.md).

### `-31013` UNKNOWN_ELICITATION

One code for an id that never existed, one another connection already answered,
and one the server already resolved as `cancel`, as `-31008` is for
permissions. The correct handling is the same: dismiss the elicitation.
`data.response`, where it is there, says what won. See
[elicitation.md](./elicitation.md).

### `rewindUnsupported` and `-31020` TURN_RUNNING

`-31020` means *not now*: retry when no turn runs. `-32602` with the reason
`rewindUnsupported` means *never on this session as it is bound now*.
`_sh.uniji/session/rewind` checks the mode first, so a mode a session does not
list is refused `rewindUnsupported` whatever runs on it.
See [rewind.md](./rewind.md).

### `-31011` PATH_NOT_BROWSABLE

One code for every reason a path is refused: outside every browsable root,
not a directory, unreadable, or missing. The message MAY echo the path the
caller sent, and says nothing else. The server MUST NOT
distinguish these reasons in any member of the error, because a caller that
could tell them apart could map the filesystem outside the roots. See
[directories.md](./directories.md).
