# Tool calls

A tool call reaches a client as a [`tool_call_update`](./transcript.md#tool_call_update)
entry: ACP v2's
[`ToolCallUpdate`](https://agentclientprotocol.com/protocol/v2/tool-calls#reporting),
whose members ACP defines.

## What Uniji adds, and why

ACP says that a call happened, not how to show it. `name` is the agent's own
spelling, `kind` is a coarse category, and each agent fills `title`,
`content` and `locations` its own way. A client that drew calls from that
alone would have to recognise every agent's tool names. The server knows
which agent it runs, so Uniji has it read the call once and write down what
it understood:

| Addition | What it says | Why |
| --- | --- | --- |
| [The profile of each `kind`](#what-each-kind-carries) | What a server puts in `title`, `content` and `locations` for each kind | One shape per kind, whatever the agent |
| [`source`](#where-a-call-comes-from) | Where the tool comes from: an MCP server, a skill, a sub-agent, the agent's own set | Only the server can decode an agent's spelling of `name` |
| [`role`](#what-a-call-is) | What the call is for: a question to a person, a report on earlier work, a load of tools | A client draws these for what they are, without matching tool names |
| A few per-kind members and [a location's address](#a-locations-address) | A fetch's `url`, a sub-agent's `steps`, a `uniji://file/` address | A client does not share the server's file system |

The profile adds nothing to the wire. The rest sits under
`_meta["sh.uniji/toolCall"]` (and `_meta["sh.uniji/location"]` on a location),
one key holding one typed object, so an ACP client that ignores it still reads
a valid call. A server unsure how to read a call sends no annotation rather
than a guess. [Background work](#background-work) adds nothing: it is
how Uniji serves what ACP defines.

| `sh.uniji/toolCall` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `source` | tagged object | absent: not known | | [Where a call comes from](#where-a-call-comes-from) |
| `role` | tagged object | absent: an ordinary call | | [What a call is](#what-a-call-is) |
| `lastLine` | integer | absent | 1 or more; a `read` call only | [What each kind carries](#what-each-kind-carries) |
| `description` | string | absent | an `execute` call only; never empty | [What each kind carries](#what-each-kind-carries) |
| `explanation` | tagged object | absent: nobody asked | an `execute` call only | [Explaining a command](#explaining-a-command) |
| `query` | string | absent | a `search` call only | [What each kind carries](#what-each-kind-carries) |
| `url` | string | absent | a `fetch` call only | [What each kind carries](#what-each-kind-carries) |
| `steps` | array of steps | absent | a `think` call only; never empty | [What each kind carries](#what-each-kind-carries) |

| `sh.uniji/location` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `uri` | string | absent: not a readable text file in a browsable root | a `uniji://file/` address | [A location's address](#a-locations-address) |

## What each kind carries

Every call carries `name`, the tool's own name (`run_command`, `edit_file`),
when its agent supplies one. `rawInput` and `rawOutput` hold the payload
the tool was given and the payload it returned, and only that: a server
that holds only an agent's summary of a call leaves both absent, rather than
passing that summary off as the raw payload.

A `title` is display text. The titles below are what a server typically
writes, given as examples: a client MUST NOT parse one, and reads what a call
acted on from the members named for it.

- **`execute`**: a command run in a shell. The call's `title` is the command,
  and its `content` names one terminal, `{type: "terminal", terminalId}`, whose
  [`terminal_update`](./transcript.md#terminal_update) entry holds the command, its working
  directory, its output and its exit status. The output is in the terminal,
  never in the call's own content, including the error text of a call that
  failed. A client shows the terminal's output as the call's. A server relaying
  an ACP agent's call keeps the content the agent sent, so a call can instead
  hold its output as text and name no terminal; a client then shows that text.
  What the agent wrote the command does, in its own words, is in
  `_meta["sh.uniji/toolCall"].description` when it wrote any.
- **`read`**: a file read. The call's one location is the file, with `line`
  the first line read when the read started at an offset, and absent for a
  read from the top. Its `content` is one text block holding the text read,
  which an agent may fence as Markdown code; a client shows it as code either
  way. A read that returned no text, such as an image, has no `content`, and a
  failed read's `content` is its error text. The `title` names the file, and
  the range read when one was asked for, for example `(40 - 79)`, or
  `(from line 40)` with no limit. When a range was asked for and the read returned text, the last
  line it returned, 1-based and inclusive, is in `_meta["sh.uniji/toolCall"].lastLine`. That
  is the end of what came back, not of what was asked for: a read past the
  end of a file returns fewer lines than its limit.
- **`edit`**: a change to a file, including a write that replaces or creates
  one. The call's one location is the file, with no `line`, and its `content`
  holds one [diff](./transcript.md#diffs) of the change, kept when the call fails, beside the
  error text. The `title` is, for example, `Edit <path>`, or `Write <path>` for a write.
  A server given the change only as the replaced text and its
  replacement diffs the two as whole lines, so the hunk is numbered from line
  1 and does not say where in the file the change sits; its change is
  [marked unplaced](./transcript.md#diffs). A write over a file that existed is
  a [`modify`](./transcript.md#diffs) when its agent sends the old content, and
  an `add` holding the whole new content when it does not.
- **`search`**: a search over files or the web. The `title` says which, for example
  `grep "<pattern>"`, `Find <pattern>` for a file-name search, or
  `Search "<query>"` for a web search. Its `content` is one text block
  holding what the search found: the matching lines, else the paths found,
  one per line, else a web search's hits as `Title (url)` lines followed by
  its notes, closed by `(Results are truncated.)` when the agent says the
  list was cut short. A search whose results its agent did not report has no
  `content`. It has no locations: the paths a search found are its result,
  not files it touched. What was searched for (the pattern, the glob or the
  web query, without the title's wording) is in `_meta["sh.uniji/toolCall"].query` when its
  agent reports one.
- **`fetch`**: a web page read. The `title` is, for example, `Fetch <url>`. Its `content`
  is one text block holding what the fetch returned, or, until the agent
  reports that, the prompt the page was read with, as some agents show it
  before the answer arrives; the two are not told apart. It has no
  locations: a location is a file. The address read is in `_meta["sh.uniji/toolCall"].url`
  when its agent reports one.
- **`think`**: work handed to a sub-agent. ACP's `think` is internal
  reasoning, and ACP models a sub-agent as a child session; `think` is
  Uniji's mapping for the call that delegates to one, whether or not the
  server also serves the sub-agent as a session (below). The `title` is the task it was
  given, else the kind of agent, else the tool's name. The steps the
  sub-agent has taken are in `_meta["sh.uniji/toolCall"].steps` when the server can read
  them (below), and the call then carries no text block of them. Otherwise
  its `content` is one text block holding what the sub-agent has done, one
  line per step, or the report it returned. A sub-agent the agent reports
  nothing of has no `content` and no `steps`. It has no locations.
- **`switch_mode`**: a plan put to a person for approval before the agent
  leaves plan mode. The `title` is, for example, `Approve Plan` until the plan is
  approved, then `Exited Plan Mode`. Its `content` is one text block holding the plan as
  Markdown, followed by the refusal's text when a refused call carries one. A
  refused plan is `failed`. It has no locations.
- **`other`**: any other tool, an MCP tool included. The `title` is the
  tool's name, with these exceptions: a question put to a person is titled
  with the question, or a phrase such as `Asking for your input` when it asks
  several; a skill is titled with the skill it loads; and an agent's note on a background task
  is titled with the note's summary. Its `content` is one text block holding
  the tool's result: text as returned, structured output as fenced JSON. A
  failed call's content is its error text, a skill shows the text it loaded
  when the server can read it and nothing otherwise, and a
  background-task note shows the event or the report it carries. `rawInput`
  and `rawOutput` are filled when the server holds the payload. It has no
  locations.

ACP's `delete` and `move`, and a kind ACP adds later, carry whatever the
server's mapping supplies until they are listed here. A client draws a kind
it does not know as `other`, as ACP has it.

A client names a search by `_meta["sh.uniji/toolCall"].query` and a fetch by
`_meta["sh.uniji/toolCall"].url` when the call carries them, and by its `title` when it
does not. A server MUST NOT send either on another kind, nor send either as
an empty string, and a client MUST ignore either on another kind.

A call's `_meta["sh.uniji/toolCall"].description` is the agent's claim, not a reading of the
command: it can leave out an effect, so a client MUST NOT show it as what ran. A server
MUST NOT send it on another kind, nor as an empty string, nor from a text it does not know
to be the agent's own account, such as the reason a command was held for approval. Once
sent, it stays through the call's later updates, its output's included. A
[permission request](./permissions.md#the-subjects-call) whose subject is the call carries
it too. A client MUST ignore it on another kind.

A client takes a read's range from its location's `line`, else line 1, to
`_meta["sh.uniji/toolCall"].lastLine`, and never from its `title`. A server MUST NOT send
`lastLine` on another kind, nor send one before the read's first line, and a
client MUST ignore it on another kind.

A `think` call lists the steps its sub-agent has taken, in order, in
`_meta["sh.uniji/toolCall"].steps`, one object per tool call. A server MAY hold steps back
while the sub-agent runs, to send several at once, and MUST have sent them all once the call
ends:

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_1",
  "name": "delegate",
  "title": "Map how the parser handles comments",
  "kind": "think",
  "status": "in_progress",
  "_meta": { "sh.uniji/toolCall": {
    "source": { "type": "agent", "agentType": "explorer" },
    "steps": [
      { "name": "run_command", "kind": "execute", "title": "git status",
        "source": { "type": "builtin" } },
      { "name": "read_file", "kind": "read", "source": { "type": "builtin" } }
    ]
  } }
}
```

| Field | Type | Meaning |
|---|---|---|
| `name` | string | The tool's name, in the agent's spelling, verbatim |
| `kind` | string | The step's `ToolKind`, as for a call |
| `title` | string, optional | What the step acted on, as the agent summarized it |
| `source` | object, optional | Where the step's tool comes from, as in [Where a call comes from](#where-a-call-comes-from) |

A step's `kind` is an open vocabulary, as a call's is: a custom kind begins
with `_`, and a client draws one it does not know as `other`. Its `source` is
one of the tagged objects below.

A server sends `steps` only on a `think` call, never empty, and never
together with a text block of the same steps. It sends them only when it
can read every step, and otherwise falls back to that text block. A failed
call's error text stays in its `content` beside its `steps`. A client
MUST ignore a step it cannot decode and any field it does not know. A peer that
stores or relays a call keeps both as received.

A `think` call whose sub-agent the server serves as a session of its own
([session-state.md](./session-state.md#sub-agent)) names it with ACP's
`ToolCallContent::session`, first in its `content`, ahead of any report:

```json
{ "type": "session", "sessionId": "agent-a:1:child-7" }
```

A sub-agent's own sub-agent is named the same way, by a `think` call on the
transcript of the sub-agent that started it. A client opens the sub-agent's transcript from it with
`_sh.uniji/session/open`, while the sub-agent runs and after it ended. As in
ACP, the item grants no control over the session it names. A client that does
not know the item draws the call without it.

### A location's address

A location a server resolved carries `_meta["sh.uniji/location"].uri`: the
[`uniji://file/` address](./files.md#reading-a-file-in-a-browsable-root) of its
canonical path, which a client opens in a file reader. A server that
marks file links MUST write it when the turn that holds the call
ends, for a location that resolves, by the rules of
[file-links.md](./file-links.md#resolving-a-candidate), to a readable text file inside a browsable
root. A location outside every root, absent, a directory or not text carries
none, and so does every location from a server that marks no file links.

## Explaining a command

`_sh.uniji/session/explain` has a model say what a shell command does, for a person about to
allow one or reading what one did. The answer is kept on the call, under
`_meta["sh.uniji/toolCall"].explanation`, so every client shows it and nobody asks twice. ACP
has no counterpart.

```json
{"jsonrpc": "2.0", "id": 22, "method": "_sh.uniji/session/explain",
 "params": {"sessionId": "7", "toolCallId": "call_9"}}
```

```json
{"jsonrpc": "2.0", "id": 22, "result": {}}
```

| `_sh.uniji/session/explain` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The session that holds the call |
| `toolCallId` | params | string | required | an `execute` call | The call whose `title` is the command |

The result is empty and comes at once. The explanation arrives as updates of the call's
[`tool_call_update` entry](./transcript.md#tool_call_update), like any other change to it:

```json
{"sessionUpdate": "tool_call_update", "toolCallId": "call_9",
 "title": "bash scripts/clean.sh && git push", "kind": "execute", "status": "pending",
 "_meta": {"sh.uniji/toolCall": {"explanation": {
   "type": "done",
   "summary": "Deletes the build output, then pushes the branch.",
   "deletes": ["target/ and dist/"],
   "leavesMachine": ["the branch's commits, to git.example.com"],
   "couldNotTell": ["`$EXTRA` in scripts/clean.sh names more to delete"],
   "model": "Small 2",
   "scripts": ["scripts/clean.sh"]
 }}}}
```

| `type` | Means | Members |
| --- | --- | --- |
| `running` | A model is reading the command | `scripts` |
| `done` | It answered | `summary`, `deletes`, `leavesMachine`, `changesOutside`, `couldNotTell`, `model`, `scripts` |
| `failed` | No answer came in time, or none that could be read | none |

| Member | Type | Default | |
| --- | --- | --- | --- |
| `summary` | string | required | What the command does, in one sentence |
| `deletes` | array of strings | empty | What it deletes |
| `leavesMachine` | array of strings | empty | What it sends off the machine |
| `changesOutside` | array of strings | empty | What else it changes outside the session's directory |
| `couldNotTell` | array of strings | empty | What the account leaves open: each script the model was not given whole, then what the model could not settle |
| `model` | string | absent: its agent names none | The model that answered, by its display name |
| `scripts` | array of strings | empty | The scripts the model was given, as the command names them |

- A server that explains the commands of a session MUST list `explain` in the row's
  [`capabilities`](./session-state.md#capabilities), and MUST refuse the request for any
  other session with `explainUnsupported`. A client that finds it absent MUST NOT ask.
- A server SHOULD refuse with `INVALID_PARAMS` a call whose agent has not said its command yet,
  since its `title` is then a placeholder.
- A server MUST NOT send a command, nor a script's text, to another agent than the session's
  unless the person configured that agent for it.
- The model MUST have no tool to run and no server to call, since the text it reads can address
  it, and the person's hooks MUST NOT run in its session. The server MUST give it no file from
  outside the session's directory, a link that leads out of it included, and MUST name each script
  it left out or cut in `couldNotTell`.
- A request for a call that is `running` or `done` joins what is there and starts nothing. One
  for a `failed` call asks again.
- A server MUST turn `running` to `failed` when nothing will answer any more, a restart included.
- An explanation stays through the call's later updates while its `title` is the same command, and
  goes when the `title` changes. It is not sent on a
  [permission request](./permissions.md#the-subjects-call): a client reads it off the call.
- A client MUST show an explanation as a model's account, naming the `model` when it has one, and
  MUST NOT show it as what ran, nor draw the choices of a request from it. It MUST read a `type`
  it does not know as no explanation.

## A call as it moves

A call's `title` is its current account of itself. A server that holds an
account of what the call will do and another of what it did sends the first
while the call runs and replaces it with the second once the call ends: the
protocol carries one title, and a client draws that one. A title is plain
text, so a server given one as Markdown sends it with each link read as its
text, or as the name of the file an empty link names.

`rawInput` is the input once whole. A server sends none while the input is
still streaming, nor for input it holds only as a reference to a resource it
does not read.

A failed call is `failed`, and its error text sits where its kind above puts
it: in its `content` after any output, or in its terminal for an `execute`
call that names one. A relayed `execute` call that names no terminal carries
it in its `content`, as any other kind does. No member carries the error on its
own.

A turn's duration is no member either: a client reads it from the
`recordedAt` of the turn's first entry to that of its `_sh.uniji/turn_end`
([Time](./transcript.md#time)). A server told when a turn started and how
long it ran records the turn's prompt at that start and its end that long
after.

## Where a call comes from

ACP's `name` is an opaque string: each agent reports the tool by its own
spelling, and ACP defines no namespacing scheme
([Reporting](https://agentclientprotocol.com/protocol/v2/tool-calls#reporting)).
A call from something other than the agent's own tool set says where it comes
from in `_meta["sh.uniji/toolCall"].source`, so a client never takes `name`
apart: a name's spelling differs per agent, and only the server, which knows
the agent, can read it:

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_2",
  "name": "notes-kit.notes.search",
  "title": "notes-kit.notes.search",
  "kind": "other",
  "_meta": { "sh.uniji/toolCall": { "source": {
    "type": "mcp", "server": "notes", "tool": "search",
    "plugin": "notes-kit"
  } } }
}
```

| `type` | Fields | The call is |
|---|---|---|
| `mcp` | `server`, `tool`, `plugin` optional | A tool an MCP server provides. `server` is the server's name as the agent configured it, and is the same whether a plugin supplied the server or the person configured it directly. `plugin` names the plugin that supplied it, when the agent says so |
| `skill` | `name` | A skill loaded by name. `name` is the whole spelling the agent used, a scope prefix included (`notes:summarize`), since a prefix may name a plugin or a directory and the spelling does not say which |
| `agent` | `agentType` optional | Work handed to a sub-agent. `agentType` is the kind of agent, spelled whole as for a skill, when the agent names one |
| `builtin` | none | A tool from the agent's own tool set, whatever its `kind` |

- A call whose origin the server cannot read carries no `source`, and a
  client reads nothing more into its absence: an absent `source` does not
  mean "the agent's own".
- A server MUST NOT send a `source` read from a spelling that is ambiguous in
  practice. A spelling that can collide only in a rare case is not, and the
  server's own documentation lists the collision as a known limit.
- The set of types is open. A client MUST treat a call whose `type` it does not
  know, or whose members it cannot read, as if it carried no `source`, and MUST
  ignore any field it does not know. A peer that stores or relays the call keeps
  such a `source` whole, its own members included.

A server reads a source off what its agent says of the call: the agent's own
spelling of the tool's name, or a source the agent names itself, which
outranks a reading of the name. How an agent's spelling decodes is outside this
specification.

## What a call is

A call put to a person, one reporting on earlier work, or one that only
loads the agent's own tools says so in `_meta["sh.uniji/toolCall"].role`, so a client draws it for what it
is without recognising a tool by name. Its role is independent of where it comes from: a
question can come from the agent's own tool set or, in principle, from an
MCP tool.

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_3",
  "name": "ask_user",
  "title": "Does the line stay above the fade?",
  "kind": "other",
  "_meta": { "sh.uniji/toolCall": {
    "source": { "type": "builtin" },
    "role": { "type": "question" }
  } }
}
```

| `type` | Fields | The call is |
|---|---|---|
| `question` | `questions`, `declined` optional | A question put to a person, or several. `questions` holds what was asked and what the person chose, below. `declined` is `true` when the person refused to answer |
| `task_report` | `origin` optional | A report the agent's host makes when background work settles. No tool was called, so it carries no `source`. `origin` is the `toolCallId` of the call whose work it reports on, when the agent names one. It is a call, and history |
| `tool_search` | `matches` or `loaded` | The agent loading tools it has deferred, which acts on nothing. The call's `title` names the tools it loaded, or the query it searched by. `matches` is how many tools that query found, 0 included. `loaded` replaces it when the call loaded the tools it named, one entry per tool, [below](#the-tools-a-search-loaded) |

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_4",
  "name": "task_notification",
  "title": "Run the full test suite with the fix",
  "kind": "other",
  "status": "completed",
  "_meta": { "sh.uniji/toolCall": {
    "role": { "type": "task_report", "origin": "call_6" }
  } }
}
```

A question's `questions` are in the order asked, one object each:

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_5",
  "name": "ask_user",
  "title": "Asking for your input",
  "kind": "other",
  "status": "completed",
  "_meta": { "sh.uniji/toolCall": {
    "source": { "type": "builtin" },
    "role": {
      "type": "question",
      "questions": [
        { "question": "Does the line stay above the fade?", "header": "Scroll",
          "options": [{ "label": "Works", "description": "The box stays above the fade." }],
          "answer": "Works" },
        { "question": "Which targets ship first?", "multiSelect": true,
          "options": [{ "label": "iOS" }, { "label": "macOS" }] }
      ]
    }
  } }
}
```

| Field | |
|---|---|
| `question` | The question's text |
| `header` | A short label for it, optional |
| `options` | The choices offered, each a `label` and an optional `description`. Empty when the question takes free text |
| `multiSelect` | `true` when several options may be chosen. Absent reads as `false` |
| `answer` | What the person answered, as one string. Absent until they answer, and on a question they left unanswered |

- An `answer` is the agent's string whole: several picks arrive joined as
  the agent joins them, and typed text arrives in place of a label or after
  the labels. A client shows it whole. It MAY match option labels in it to
  mark what was chosen, longest label first, since a label may hold the
  separator.
- `questions` is absent when the agent does not report what was asked. A
  client then has only the call's `title`.
- A server MUST NOT send `declined` with any `answer`. A question cut short
  without the person refusing, as when its session ends first, is `failed`
  and not declined.
- A client reads answers from the role alone, never from the call's
  `content` or `rawOutput`, which hold the agent's own wording of them.
- A call that is none of these carries no `role`.
- A client MAY draw a task report whose `origin` names a call it holds as part
  of that call, which then shows the report's `status`. A task report with no
  `origin`, or whose `origin` names no call the client holds, is drawn on its
  own: the origin may predate the transcript, as after a session restarts.
  Either way the report stays an entry, so a folded transcript still equals
  the server's.
- The set of roles is open. A client MUST treat a role whose `type` it does not
  know, or whose members it cannot read, as no role, and MUST ignore any field
  it does not know. A peer that stores or relays the call keeps such a role
  whole, its own members included.

### The tools a search loaded

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_7",
  "name": "find_tools",
  "title": "Loaded notes.search, calendar",
  "kind": "other",
  "status": "completed",
  "_meta": { "sh.uniji/toolCall": {
    "source": { "type": "builtin" },
    "role": { "type": "tool_search", "loaded": [
      { "name": "notes.search",
        "source": { "type": "mcp", "server": "notes", "tool": "search" } },
      { "name": "calendar" }
    ] }
  } }
}
```

| Field | Type | Meaning |
|---|---|---|
| `name` | string | The tool's name, in the agent's spelling, verbatim |
| `source` | object, optional | Where the tool comes from, as in [Where a call comes from](#where-a-call-comes-from), when that spelling decodes as a tool's origin |

The entries are in the order the call named the tools. A client draws a tool by
its `source` when it has one it knows, else by its `name`, and ignores an entry
it cannot decode.

## Background work

ACP v2 defines three things for any call
([Tool Calls](https://agentclientprotocol.com/protocol/v2/tool-calls)), one in
the foreground as much as one whose work outlives its turn. A server passes
`paused` and `capabilities.cancel` through on any call whenever its agent
offers them, and serves `tool_call/cancel` for it. Not every agent offers
them, so a client MUST NOT expect them on a call.

- **`status: "paused"`**: the call has started, is not running now, and will
  not continue until something resumes it. It may return to `in_progress` any
  number of times. A paused call is still live work, so
  [`background`](./session-state.md#background-and-unread) counts a paused
  task as it does a running one, as ACP does
  ([Background work](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle)).
- **`capabilities.cancel`**: `{}` means a client may stop this call. Absent or
  `null` means it may not. A `null` `capabilities` clears what was advertised,
  and a server sends one when the call reaches a final status. A call's
  `paused` status says nothing about whether it can be stopped.
- **`tool_call/cancel`**: the method that stops the call. A client MUST NOT
  send it unless the call currently advertises `capabilities.cancel`.

| `tool_call/cancel` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | a session active on the connection |
| `toolCallId` | params | string | required | a call advertising `capabilities.cancel` |
| (none) | result | `{}` | | |

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_6",
  "title": "sleep 60",
  "kind": "execute",
  "status": "paused",
  "capabilities": { "cancel": {} }
}
```

The reply is `{}`, and says the cancellation was accepted, not that the work
stopped. The call's final status arrives as its `tool_call_update`: normally
`cancelled`, or `completed` or `failed` if the work finished first. Cancelling
a call does not change the session's state by itself, so stopping one long step
of a running turn leaves the turn running. The agent hears of the end from its
own host.

- A call that is unknown, already final or not cancellable is refused with
  `INVALID_PARAMS` (-32602), as is one whose agent declines to stop it. A
  client treats the refusal as nothing to stop: a call read from before a
  server restart may still advertise `cancel`, since its task is gone and
  nothing can report that it ended.
- A session that closes, or whose agent ends, ends the calls of its live
  tasks `cancelled`, since nothing can report their end.
- An unknown session is refused with `RESOURCE_NOT_FOUND` (-32002).
- An agent that cannot be reached is answered Uniji's `AGENT_UNAVAILABLE`
  ([-31004](./errors.md#-31004-agent_unavailable)).

### Cancelling a terminal

A terminal the agent owns, served as a `terminal_update` entry, is stopped on
its own the same way: ACP v2's
[`terminal/cancel`](https://agentclientprotocol.com/protocol/v2/tool-calls#cancelling-terminals).

| `terminal/cancel` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | a session active on the connection |
| `terminalId` | params | string | required | a terminal advertising `capabilities.cancel`, with no `exitStatus` |
| (none) | result | `{}` | | |

- **`capabilities.cancel`** on a `terminal_update`: `{}` means a client may
  stop this terminal. Absent or `null` means it may not, and a server stops
  advertising it once the terminal reports `exitStatus`.
- A client MUST NOT send `terminal/cancel` unless the terminal currently
  advertises `capabilities.cancel` and has no `exitStatus`.

```json
{
  "sessionUpdate": "terminal_update",
  "terminalId": "term_6",
  "command": "npm run dev",
  "capabilities": { "cancel": {} }
}
```

The reply is `{}`, and says the cancellation was accepted, not that the
process stopped. The stop arrives as a `terminal_update` that sets
`exitStatus`. Cancelling a terminal does not cancel the turn, release the
terminal, or change the status of a call that references it.

- A terminal that is unknown, has already exited or is not cancellable is
  refused with `INVALID_PARAMS` (-32602), as is one whose agent declines to
  stop it.
- An unknown session is refused with `RESOURCE_NOT_FOUND` (-32002).
- An agent that cannot be reached is answered Uniji's `AGENT_UNAVAILABLE`
  ([-31004](./errors.md#-31004-agent_unavailable)).
