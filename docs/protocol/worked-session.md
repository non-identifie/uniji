# A worked session

One session from the first byte to the end of its first turn, as a Uniji client
sees it: every frame the client sends and every frame the server sends it, in
the order they travel. The client connects, starts a session, and asks for a
change; the agent asks permission to edit a file, the client allows it, and
the turn ends.

The frames are held in
[`worked-session.json`](./worked-session.json), which this page shows in full,
and each one is checked against the [schema](./schema.md): a request's params,
a response's result and a notification's params against the type `meta.json`
names for its method, and every `sh.uniji/` key under a `_meta` against
`meta_keys`. Unlike the [canonical frames](./schema.md#the-canonical-frames),
which are shape fixtures, these frames belong to one session: their ids,
`seq`s, turns and times follow from one another as the pages require.

Words such as *row*, *entry*, *record* and *topic* are defined in the
[glossary](./glossary.md). The session's id is `sess_7f3a`; its agent is
`agent-a`. Times are milliseconds since the epoch, but for the row's
`updatedAt`, which is ACP's RFC 3339 string.

## Connecting

The client opens a connection ([transports.md](./transports.md)) and sends
ACP's `initialize`. Its `sh.uniji/initialize` names the version of the Uniji
protocol it speaks, which makes it a Uniji client
([initialization.md](./initialization.md)).

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "initialize",
  "params": {
    "protocolVersion": 2,
    "info": {
      "name": "example-client",
      "version": "0.4.0"
    },
    "_meta": {
      "sh.uniji/initialize": {
        "version": "0.1.1"
      }
    }
  }
}
```

The server answers with ACP's `InitializeResponse`, its capabilities, and the
version both sides now speak. It lists the one agent it starts sessions on.
It serves the `sessions` topic and no other, so the client receives the
session list's events from here on
([subscriptions.md](./subscriptions.md#topics)).

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "protocolVersion": 2,
    "info": {
      "name": "example-server",
      "version": "0.4.0"
    },
    "capabilities": {
      "session": {
        "prompt": {
          "image": {},
          "embeddedContext": {}
        }
      },
      "_meta": {
        "sh.uniji/agents": [
          {
            "name": "agent-a",
            "command": "agent-a-acp"
          }
        ],
        "sh.uniji/subscriptions": {
          "topics": [
            "sessions"
          ]
        }
      }
    },
    "_meta": {
      "sh.uniji/initialize": {
        "version": "0.1.1"
      }
    }
  }
}
```

## Starting a session

The client creates a session in a directory. It names no agent, so the server
starts its default ([session-setup.md](./session-setup.md)).

```json
{
  "jsonrpc": "2.0",
  "id": 2,
  "method": "session/new",
  "params": {
    "cwd": "/home/someone/project"
  }
}
```

Before it answers, the server records the session and pushes its row on the
`sessions` topic: `seq` 1 on that topic. The agent is bound, so the row states
no `state`, which a client reads as `idle`. It has no entry yet, so it
carries no `updatedAt`, and its `headline` is `null`
([session-state.md](./session-state.md#the-row)).

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/session/changed",
  "params": {
    "session": {
      "sessionId": "sess_7f3a",
      "title": "New session",
      "cwd": "/home/someone/project",
      "_meta": {
        "sh.uniji/session": {
          "agent": "agent-a",
          "createdAt": 1797235201000,
          "lastError": null,
          "headline": null,
          "capabilities": {
            "cancel": {}
          },
          "promptCapabilities": {
            "image": {},
            "embeddedContext": {}
          },
          "archivedAt": null,
          "usage": null,
          "account": null,
          "settings": null,
          "checkout": null,
          "lastPromptAt": null,
          "turnStartedAt": null,
          "agentSessionId": "a91c"
        }
      }
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 1,
        "topic": "sessions"
      }
    }
  }
}
```

The answer names the session. From here the session is active on this
connection, and the connection receives its events
([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)).

```json
{
  "jsonrpc": "2.0",
  "id": 2,
  "result": {
    "sessionId": "sess_7f3a"
  }
}
```

## Prompting

The client sends a prompt ([prompt-turn.md](./prompt-turn.md)).

```json
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "session/prompt",
  "params": {
    "sessionId": "sess_7f3a",
    "prompt": [
      {
        "type": "text",
        "text": "Add a --verbose flag to the CLI."
      }
    ]
  }
}
```

The server accepts it, and the row says the session is `running`, with when
its turn started.

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/session/changed",
  "params": {
    "session": {
      "sessionId": "sess_7f3a",
      "title": "Add a verbose flag",
      "cwd": "/home/someone/project",
      "_meta": {
        "sh.uniji/session": {
          "agent": "agent-a",
          "createdAt": 1797235201000,
          "lastError": null,
          "headline": null,
          "capabilities": {
            "cancel": {}
          },
          "promptCapabilities": {
            "image": {},
            "embeddedContext": {}
          },
          "archivedAt": null,
          "usage": null,
          "account": null,
          "settings": null,
          "checkout": null,
          "lastPromptAt": 1797235260000,
          "turnStartedAt": 1797235260000,
          "agentSessionId": "a91c",
          "state": "running"
        }
      }
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 2,
        "topic": "sessions"
      }
    }
  }
}
```

ACP's `state_update` says the same on the session's own topic. It is live
state and carries no `seq`.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "state_update",
      "state": "running"
    }
  }
}
```

The server hands the prompt to the agent, which is the moment it is inserted:
it records the `user_message` entry. This is entry 1, in turn 0, and the first
record on `session:sess_7f3a`, so `seq` 1 there
([transcript.md](./transcript.md#entries)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "user_message",
      "messageId": "msg_1",
      "content": [
        {
          "type": "text",
          "text": "Add a --verbose flag to the CLI."
        }
      ]
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 1,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 1,
        "op": "add",
        "turn": 0,
        "recordedAt": 1797235260020,
        "updatedAt": 0
      }
    }
  }
}
```

Only now does `session/prompt` answer, with that entry's `messageId`. The turn
runs on; its output reaches the client as `session/update`s, not in this
answer.

```json
{
  "jsonrpc": "2.0",
  "id": 3,
  "result": {
    "messageId": "msg_1"
  }
}
```

## The agent's answer streams

The agent starts a message. The server records it as entry 2, whole as it
stands.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "agent_message",
      "messageId": "msg_2",
      "content": [
        {
          "type": "text",
          "text": "I'll add the flag"
        }
      ]
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 2,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 2,
        "op": "add",
        "turn": 0,
        "recordedAt": 1797235262100,
        "updatedAt": 0
      }
    }
  }
}
```

More text arrives as a chunk, which the client appends to entry 2. A chunk
takes a new `seq` and no new id, and carries `at` rather than the entry's
times ([transcript.md](./transcript.md#notifications)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "agent_message_chunk",
      "messageId": "msg_2",
      "content": {
        "type": "text",
        "text": " in src/cli.rs."
      }
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 3,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 2,
        "op": "append",
        "at": 1797235262300
      }
    }
  }
}
```

## The agent asks

The agent asks permission to edit a file, naming the tool call it would make.
The server applies the request's `subject` to that call first. No entry holds
`call_1` yet, so the call becomes entry 3
([permissions.md](./permissions.md#the-subjects-call)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "tool_call_update",
      "toolCallId": "call_1",
      "title": "Edit src/cli.rs",
      "kind": "edit",
      "status": "pending",
      "locations": [
        {
          "path": "/home/someone/project/src/cli.rs"
        }
      ]
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 4,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 3,
        "op": "add",
        "turn": 0,
        "recordedAt": 1797235264000,
        "updatedAt": 0
      }
    }
  }
}
```

It records the request as a pending `_sh.uniji/permission` entry, with no
`outcome` yet.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "_sh.uniji/permission",
      "permissionId": "sess_7f3a/perm-1",
      "title": "Edit src/cli.rs",
      "subject": {
        "type": "tool_call",
        "toolCall": {
          "toolCallId": "call_1",
          "title": "Edit src/cli.rs",
          "kind": "edit",
          "status": "pending",
          "locations": [
            {
              "path": "/home/someone/project/src/cli.rs"
            }
          ]
        }
      },
      "options": [
        {
          "optionId": "allow",
          "name": "Allow",
          "kind": "allow_once"
        },
        {
          "optionId": "reject",
          "name": "Reject",
          "kind": "reject_once"
        }
      ],
      "requestedAt": 1797235264000
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 5,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 4,
        "op": "add",
        "turn": 0,
        "recordedAt": 1797235264000,
        "updatedAt": 0
      }
    }
  }
}
```

Then it publishes the request to every connection the session is active on.
`permissionId` carries the session's id
([permissions.md](./permissions.md#a-questions-id)).

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/permission/requested",
  "params": {
    "sessionId": "sess_7f3a",
    "permissionId": "sess_7f3a/perm-1",
    "title": "Edit src/cli.rs",
    "subject": {
      "type": "tool_call",
      "toolCall": {
        "toolCallId": "call_1",
        "title": "Edit src/cli.rs",
        "kind": "edit",
        "status": "pending",
        "locations": [
          {
            "path": "/home/someone/project/src/cli.rs"
          }
        ]
      }
    },
    "options": [
      {
        "optionId": "allow",
        "name": "Allow",
        "kind": "allow_once"
      },
      {
        "optionId": "reject",
        "name": "Reject",
        "kind": "reject_once"
      }
    ]
  }
}
```

The row says the session `requires_action`, and its `headline` is now read
off the permission entry ([session-state.md](./session-state.md#headline)).

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/session/changed",
  "params": {
    "session": {
      "sessionId": "sess_7f3a",
      "title": "Add a verbose flag",
      "cwd": "/home/someone/project",
      "updatedAt": "2026-12-14T08:01:04.000Z",
      "_meta": {
        "sh.uniji/session": {
          "agent": "agent-a",
          "createdAt": 1797235201000,
          "lastError": null,
          "headline": "Edit src/cli.rs",
          "capabilities": {
            "cancel": {}
          },
          "promptCapabilities": {
            "image": {},
            "embeddedContext": {}
          },
          "archivedAt": null,
          "usage": null,
          "account": null,
          "settings": null,
          "checkout": null,
          "lastPromptAt": 1797235260000,
          "turnStartedAt": 1797235260000,
          "agentSessionId": "a91c",
          "state": "requires_action"
        }
      }
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 3,
        "topic": "sessions"
      }
    }
  }
}
```

The server also asks with ACP's own request, as it asks every connection. Its
`id` is the server's, which the client treats as opaque
([permissions.md](./permissions.md#asking-every-connection)).

```json
{
  "jsonrpc": "2.0",
  "id": "q1",
  "method": "session/request_permission",
  "params": {
    "sessionId": "sess_7f3a",
    "title": "Edit src/cli.rs",
    "subject": {
      "type": "tool_call",
      "toolCall": {
        "toolCallId": "call_1",
        "title": "Edit src/cli.rs",
        "kind": "edit",
        "status": "pending",
        "locations": [
          {
            "path": "/home/someone/project/src/cli.rs"
          }
        ]
      }
    },
    "options": [
      {
        "optionId": "allow",
        "name": "Allow",
        "kind": "allow_once"
      },
      {
        "optionId": "reject",
        "name": "Reject",
        "kind": "reject_once"
      }
    ],
    "_meta": {
      "sh.uniji/permission": {
        "permissionId": "sess_7f3a/perm-1"
      }
    }
  }
}
```

The turn waits on the answer, which the session's topic says live.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "state_update",
      "state": "requires_action"
    }
  }
}
```

## The client answers

The client answers ACP's request with ACP's response. A client could answer
with `_sh.uniji/permission/respond` instead, to be told of a refusal
([permissions.md](./permissions.md#_shunijipermissionrespond)).

```json
{
  "jsonrpc": "2.0",
  "id": "q1",
  "result": {
    "outcome": {
      "outcome": "selected",
      "optionId": "allow"
    }
  }
}
```

The agent takes the answer, and the server publishes it as resolved
([permissions.md](./permissions.md#the-life-of-a-request)). No other request
was sent for it, so there is nothing to withdraw.

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/permission/resolved",
  "params": {
    "sessionId": "sess_7f3a",
    "permissionId": "sess_7f3a/perm-1",
    "outcome": {
      "outcome": "selected",
      "optionId": "allow"
    }
  }
}
```

The turn runs again, live and on the row.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "state_update",
      "state": "running"
    }
  }
}
```

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/session/changed",
  "params": {
    "session": {
      "sessionId": "sess_7f3a",
      "title": "Add a verbose flag",
      "cwd": "/home/someone/project",
      "updatedAt": "2026-12-14T08:01:04.000Z",
      "_meta": {
        "sh.uniji/session": {
          "agent": "agent-a",
          "createdAt": 1797235201000,
          "lastError": null,
          "headline": "Edit src/cli.rs",
          "capabilities": {
            "cancel": {}
          },
          "promptCapabilities": {
            "image": {},
            "embeddedContext": {}
          },
          "archivedAt": null,
          "usage": null,
          "account": null,
          "settings": null,
          "checkout": null,
          "lastPromptAt": 1797235260000,
          "turnStartedAt": 1797235260000,
          "agentSessionId": "a91c",
          "state": "running"
        }
      }
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 4,
        "topic": "sessions"
      }
    }
  }
}
```

The server patches the permission entry with its outcome. A patch carries only
the members it changes ([transcript.md](./transcript.md#a-patch)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "_sh.uniji/permission",
      "permissionId": "sess_7f3a/perm-1",
      "outcome": {
        "outcome": "selected",
        "optionId": "allow"
      },
      "decidedAt": 1797235273000
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 6,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 4,
        "op": "patch",
        "at": 1797235273000
      }
    }
  }
}
```

## The tool call runs

The agent reports the call running, then done with the change it made, as a
Git patch naming the file by its absolute path
([transcript.md](./transcript.md#diffs)). Each report is a patch to entry 3.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "tool_call_update",
      "toolCallId": "call_1",
      "status": "in_progress"
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 7,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 3,
        "op": "patch",
        "at": 1797235273100
      }
    }
  }
}
```

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "tool_call_update",
      "toolCallId": "call_1",
      "status": "completed",
      "content": [
        {
          "type": "diff",
          "changes": [
            {
              "operation": "modify",
              "path": "/home/someone/project/src/cli.rs"
            }
          ],
          "patch": {
            "format": "git_patch",
            "text": "diff --git /home/someone/project/src/cli.rs /home/someone/project/src/cli.rs\n--- /home/someone/project/src/cli.rs\n+++ /home/someone/project/src/cli.rs\n@@ -12,2 +12,4 @@\n     #[arg(long)]\n     quiet: bool,\n+    #[arg(long)]\n+    verbose: bool,\n"
          }
        }
      ]
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 8,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 3,
        "op": "patch",
        "at": 1797235273800
      }
    }
  }
}
```

## The turn ends

The agent's last message is entry 5.

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "agent_message",
      "messageId": "msg_3",
      "content": [
        {
          "type": "text",
          "text": "Added `--verbose` beside `--quiet`."
        }
      ]
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 9,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 5,
        "op": "add",
        "turn": 0,
        "recordedAt": 1797235275500,
        "updatedAt": 0
      }
    }
  }
}
```

The server records the turn's end as entry 6. It closes turn 0, so the next
entry will open turn 1 ([transcript.md](./transcript.md#turns)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "_sh.uniji/turn_end",
      "stopReason": "end_turn"
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 10,
        "topic": "session:sess_7f3a"
      },
      "sh.uniji/entry": {
        "id": 6,
        "op": "add",
        "turn": 0,
        "recordedAt": 1797235275550,
        "updatedAt": 0
      }
    }
  }
}
```

The `idle` `state_update` carries the same stop reason, and is what closes the
turn on the client ([prompt-turn.md](./prompt-turn.md#the-end-of-a-turn)).

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_7f3a",
    "update": {
      "sessionUpdate": "state_update",
      "state": "idle",
      "stopReason": "end_turn"
    }
  }
}
```

Last, the row: `idle`, no turn started, and a `headline` read off the last
message, since a turn end says nothing.

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/session/changed",
  "params": {
    "session": {
      "sessionId": "sess_7f3a",
      "title": "Add a verbose flag",
      "cwd": "/home/someone/project",
      "updatedAt": "2026-12-14T08:01:15.550Z",
      "_meta": {
        "sh.uniji/session": {
          "agent": "agent-a",
          "createdAt": 1797235201000,
          "lastError": null,
          "headline": "Added `--verbose` beside `--quiet`.",
          "capabilities": {
            "cancel": {}
          },
          "promptCapabilities": {
            "image": {},
            "embeddedContext": {}
          },
          "archivedAt": null,
          "usage": null,
          "account": null,
          "settings": null,
          "checkout": null,
          "lastPromptAt": 1797235260000,
          "turnStartedAt": null,
          "agentSessionId": "a91c",
          "state": "idle"
        }
      }
    },
    "_meta": {
      "sh.uniji/seq": {
        "seq": 5,
        "topic": "sessions"
      }
    }
  }
}
```
