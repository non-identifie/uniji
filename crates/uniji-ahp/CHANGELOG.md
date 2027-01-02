# Changelog

## Unreleased

- A side chat is served: asked about any message or the running turn, with its selection, listed
  as `side_chat` with its tie to its session, and detached by `moveChat`.
- `open_vscode_pipe` and `Hub::connect_vscode` reach VS Code's own host, looked up in a
  `vscode::Registry` at each connection. Its agents are sent no sign-in.
- A Uniji protocol server in front of an Agent Host Protocol host, built on
  `uniji-server`'s `Backend`. Its Rust API carries no stability promise.
