# claude-agent-acp 0.120.1 → 0.120.1 ✅ green

Checked on 2026-12-27 by [this run](https://github.com/non-identifie/uniji/actions/runs/52139682647).

| Case | Result | Detail |
| --- | --- | --- |
| initialize | ✅ |  |
| session | ✅ | `4 config options` |
| tool | ✅ | `a tool row completed; the turn ended end_turn` |
| permission | ✅ | `one permission asked and answered; the allowed write happened; the turn ended end_turn` |
| background | ✅ | `a row completed after its turn ended; the row could be stopped; the session counted background work; and counted none at the end; the turn ended end_turn` |
| stop | ✅ | `the row stopped through the adapter was cancelled; and the session counts no background work; the turn ended end_turn` |
| subagent | ✅ | `the sub-agent reached the model; its row completed; the turn ended end_turn` |
| fork | ✅ | `the fork's first request carried the history before the cut; and none carried anything from after it; the turn ended end_turn` |
| rewind | ✅ | `the session's first request carried the history before the cut; and none carried anything from after it; the turn ended end_turn` |
| frames | ✅ | `263 kept` |
