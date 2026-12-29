#!/bin/sh
# Answers what the plugin asks of `gh` from the files beside it, and logs each call. The commands
# in `on-log` run while a log is fetched.
here=$(dirname "$0")
echo "${GH_TOKEN:-own} $*" | tr '\n' ' ' >>"$here/calls"
echo >>"$here/calls"
answer() {
  if [ -f "$here/$1" ]; then cat "$here/$1"; else echo "no $1" >&2; exit 1; fi
}
case "$*" in
  "auth token"*) answer login ;;
  "event listen"*)
    [ -f "$here/refuse-events" ] && { echo "Event subscriptions are not enabled for this account" >&2; exit 1; }
    echo $$ >"$here/listener"
    echo "Listening for events" >&2
    while :; do
      if [ -f "$here/event" ]; then rm "$here/event"; echo '{"type":"event"}'; fi
      sleep 0.05
    done ;;
  "api graphql"*)
    if [ -f "$here/state-once" ]; then answer state-once && rm "$here/state-once"; else answer state; fi ;;
  *collaborators/*) all=$*; who=${all#*collaborators/}; answer "access-${who%%/*}" ;;
  *compare/main...*) answer ours ;;
  *compare/*) answer theirs ;;
  "run view"*)
    [ -f "$here/on-log" ] && . "$here/on-log"
    answer log ;;
  *) echo "unexpected: $*" >&2; exit 1 ;;
esac
