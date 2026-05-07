# TUI Inbound Channel

Codex can optionally open a local Unix socket that accepts JSONL user messages
from another local process and submits them to the active TUI session.

This is an experimental, opt-in interface for local automation and editor or
agent integrations that need to send user input to an already-running TUI
without emulating keystrokes.

## Start Codex with a channel

```bash
codex --experimental-inbound-channel /tmp/codex-inbound.sock
```

Codex creates the socket with `0600` permissions. If the path already exists
and is a Unix socket, Codex removes it before binding. If the path exists and
is not a socket, startup fails instead of deleting unrelated files.

## Send a message

Each request is one JSON object per line:

```json
{"text":"Please review the current diff","source":"local-client"}
```

Fields:

- `text`: required, non-empty user message.
- `source`: optional label for the local sender.

Codex responds with one JSON object per line:

```json
{"ok":true}
```

Invalid requests return:

```json
{"ok":false,"error":"text must not be empty"}
```

## Routing Semantics

Accepted messages use the same user-turn path as composer input:

- If the session is idle, Codex starts a new turn on the visible TUI session.
- If a turn is active or the session is still configuring, Codex queues the
  message through the existing pending-input flow and submits it when the
  session is ready.

The channel does not expose arbitrary commands or tool calls. Senders can only
submit user text, and Codex applies the active model, approval policy, sandbox
policy, collaboration mode, and personality settings for the current session.
