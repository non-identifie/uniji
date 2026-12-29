# Changelog

## Unreleased

- Opened in the public source, and run by `uniji-translator` for a daemon that relays Orca. It
  reports its link to the host: reconnecting, live again, or down with what to do about it.
- A Uniji protocol server in front of an Orca host's paired-runtime socket, built
  on `uniji-server`'s `Backend`: the E2EE v2 client, the compatibility check and
  the session list, each session's journal followed into a transcript and resumed
  from its cursor across a dropped socket, and prompts with images, cancel and new
  sessions sent under Orca's write envelope; approvals and questions answered on
  the item's revision, and settled when another client answers first; the model,
  effort and permission mode read and set; the images of messages and tool results
  fetched, and uploads stored on the host by the prompt that carries them; a chat
  renamed, closed, deleted and marked read, and listed while it has a tab in Orca. Its Rust API carries no stability
  promise.
