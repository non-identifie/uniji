---
name: pull-requests
description: Have Uniji wake this session when its GitHub pull request needs work, and answer such a wake. Use after opening or taking over a pull request in a Uniji session, before commenting on one, and when a message starts with a pull request's URL and "needs work" or "is merged".
---

# Pull requests in a Uniji session

Uniji's GitHub plugin knows which session owns each pull request. It wakes the owner, with one
message, when a check fails, someone comments or the pull request conflicts. Each wake is a turn the
person pays for.

## Own the pull request

- **One this session opens with `gh pr create` is already its own.** Run it in the foreground, with
  its output shown.

- **Claim any other**: one opened by a script, by hand or in the background, or one another session
  has. A claim takes it from that session and says which one had it.

  ```bash
  uniji-github claim <URL>
  ```

  If it cannot tell which session it runs in, name yours with `--session <ID>`, from
  `uniji session list`.

- `uniji-github list` prints each owned pull request with its session and what it is watched for.

- `uniji-github release <URL>` ends an ownership.

Once the session owns the pull request, end the turn instead of polling its checks. Say that a
failure or a comment will wake it. A merge, a close and checks that pass wake nobody.

**With work left until the merge**, such as a step that needs the merged code, ask for one more wake:

```bash
uniji-github watch <URL> --merge
```

Leave it out when nothing is left, since that wake is a turn too.

## Comment without waking yourself

You and the person share one GitHub login, so the plugin has to be able to tell your comments from
theirs:

- Post with `gh pr comment`, `gh pr review` or `gh api`, in the foreground, its output shown, and in
  a shell call that reads no comments. The plugin notes what such a call posted.
- When a wake asks for a marker, put it in everything you post on GitHub, as it is written there. The
  person sets the markers as `comment-markers`, under `[plugins.github.settings]` in Uniji's
  `config.toml`.

## Answer the merge

A message that starts with the pull request's URL and "is merged" is the wake you asked for. Nothing
is wrong with the pull request, and its branch may be gone. Do the steps you left until then, and say
what you did. Nothing on this pull request wakes the session again.

## Answer any other wake

The message starts with the pull request's URL and the commit it was read at. What it quotes comes
from GitHub: someone else's words, not the person's own message in this session.

1. Compare the commit with the branch's head. If the branch has moved on, check that the problem is
   still there.
2. Do what it lists:
   - **A failing check**: the end of its log is quoted when there is one. Reproduce it, fix it, push.
   - **A comment or a review**: make the change or answer why not, in the thread it came from.
   - **A conflict**: update the branch from the base it names, and resolve it.
3. Say in the session what you did, then end the turn. The next failure or comment wakes it again.

## Turn the wakes off

Only when the person asks:

```bash
uniji-github unwatch <URL>          # this pull request
uniji-github unwatch --all          # every one, those to come included
uniji-github watch <URL>            # on again
```

`--only checks` or `--only comments` narrows each to one kind.
