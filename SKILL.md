---
name: pi-bridge
description: Drive the Pi coding agent (`@earendil-works/pi-coding-agent`) over its JSON RPC protocol via the local `pi-bridge` CLI and MCP server. Use when an agent needs to run blocking or background Pi coding sessions, poll session status, steer running work, or cancel/stop Pi subprocesses.
license: MIT
---

# pi-bridge

Local MCP server and CLI bridge for the Pi coding agent (`@earendil-works/pi-coding-agent`). Wraps one `pi --mode rpc` subprocess per session so MCP clients can start, monitor, steer, cancel, and stop coding tasks over stdio or Streamable HTTP.

## Prerequisites

Install the Pi coding agent CLI (`@earendil-works/pi-coding-agent`) so `pi` is available on `PATH`, under `~/.nvm/versions/node/*/bin`, or pointed to via `PI_BIN`.

## Installation

### From Git (Cargo)

```sh
cargo install --git https://github.com/hongkongkiwi-ai-lab/pi-bridge
```

### Local Build

```sh
cargo build --release
# Binary: target/release/pi-bridge
```

### Container

```sh
docker build -t pi-bridge .
docker run --rm -p 8080:8080 -v /path/to/repo:/workspace \
  -e MCP_API_KEY=change-me \
  -e DEEPSEEK_API_KEY=... \
  pi-bridge
```

## CLI Usage

Global flags: `--proxy <URL>`, `--no-proxy <LIST>`.

### Run MCP Server (Stdio, Default)

```sh
pi-bridge
pi-bridge stdio
pi-bridge --transport stdio
```

### Run MCP Server (Streamable HTTP)

```sh
pi-bridge http --host 127.0.0.1 --port 8080 --api-key "$MCP_API_KEY"
# Or via top-level transport flag:
pi-bridge --transport http --host 0.0.0.0 --port 8080 --api-key "$MCP_API_KEY"
```

Endpoints: `POST /mcp` (JSON-RPC 2.0, single or batch) and `GET /health` (unauthenticated JSON status). When `--api-key` or `MCP_API_KEY` is set, `/mcp` requires `Authorization: Bearer <key>` or `X-API-Key: <key>`.

### One-Shot CLI Run

```sh
pi-bridge run "Summarise the repository layout" --cwd /path/to/repo [--model provider/model] [--timeout-secs 900]
```

## Environment Variables

| Variable | Purpose |
|---|---|
| `PI_BIN` | Absolute path to the `pi` binary (optional; auto-resolved from `PATH`, nvm, Homebrew, and `~/.local/bin`) |
| `PI_ENV_FILE` | Path to a `.env` file whose `KEY=VALUE` entries are passed to every spawned Pi child process |
| `MCP_HOST` | Default listen host for HTTP mode (`127.0.0.1`) |
| `MCP_PORT` | Default listen port for HTTP mode (`8080`) |
| `MCP_API_KEY` | Optional API key for Streamable HTTP `/mcp` authentication |
| `MCP_PROXY`, `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `SOCKS_PROXY` | Outbound proxy URL propagated to Pi subprocesses (overridden by `--proxy`) |
| `NO_PROXY` | Comma-separated proxy bypass list (overridden by `--no-proxy`) |

## MCP Setup

### Stdio

```json
{
  "mcpServers": {
    "pi-bridge": {
      "command": "pi-bridge",
      "args": ["stdio"],
      "env": {
        "PI_ENV_FILE": "/path/to/.env"
      }
    }
  }
}
```

### Streamable HTTP

Start `pi-bridge http --host 127.0.0.1 --port 8080 --api-key "$MCP_API_KEY"`, then connect your MCP client to `http://127.0.0.1:8080/mcp` with header `Authorization: Bearer <key>`.

## MCP Tools (6)

- `pi_run`: Run one prompt to completion and return the assistant's final text (requires `cwd`; optional `model`, `timeout_secs` default `900`).
- `pi_start`: Start a prompt in the background and return a `session_id` immediately (requires `cwd`; optional `model`).
- `pi_status`: Check status, elapsed time, turn count, last event, and latest assistant text for one session or all sessions.
- `pi_say`: Send another message to an existing session (steers a running turn or continues an idle session).
- `pi_cancel`: Abort the current turn of a session.
- `pi_stop`: Abort, kill the Pi subprocess, and remove the session.
