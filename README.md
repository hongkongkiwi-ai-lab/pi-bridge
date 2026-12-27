![Agents  /  RPC · Session control](.github/readme.svg)

# Pi Bridge

**Start the Pi coding agent in a repository, see what it is doing and steer the same session from an MCP client.**

[Install](#install) · [Tools](#tools) · [Run modes](#hosting--usage-modes) · [Configuration](#configuration)

Use `pi_run` for one prompt when you only need the final answer. For work you want to supervise, keep the session ID from `pi_start`.

**Start** `pi_start` → **Check progress** `pi_status` → **Send feedback** `pi_say` → **Close** `pi_stop`

The bridge speaks [Pi](https://github.com/earendil-works/pi) RPC over JSONL and exposes MCP over stdio or Streamable HTTP. You can also run it directly from the CLI.

## Tools

| Tool | What it does |
|---|---|
| `pi_run` | Run one prompt to completion, return the assistant's final text (blocks up to `timeout_secs`, default 900) |
| `pi_start` | Start a prompt in the background, return a session id immediately |
| `pi_status` | Status, elapsed time, turn count, last event, latest assistant text — one session or all |
| `pi_say` | Send another message: steers a running turn, or continues an idle session |
| `pi_cancel` | Abort the current turn |
| `pi_stop` | Abort, kill the Pi subprocess, forget the session |

Sessions are in-process: one Pi subprocess per session, killed when the bridge exits.

## Install

```bash
cargo install --git https://github.com/hongkongkiwi-ai-lab/pi-bridge
# or build locally
cargo build --release   # target/release/pi-bridge
```

Pi itself must be available (`npm install -g @earendil-works/pi-coding-agent`). Its model
credentials come from the environment it inherits — Pi reads `DEEPSEEK_API_KEY`,
`OPENROUTER_API_KEY`, `ANTHROPIC_API_KEY` and friends, or `~/.pi/agent/auth.json`.

## Hosting & Usage Modes

### 1. MCP stdio (default)

```bash
pi-bridge
# or explicitly:
pi-bridge stdio
```

Wire it into Hermes:

```bash
hermes mcp add pi --command /path/to/pi-bridge \
  --env PI_ENV_FILE=/Users/you/.hermes/.env
```

Any other MCP client works the same way: it speaks MCP `2025-06-18` (`initialize`, `ping`,
`tools/list`, `tools/call`).

### 2. MCP Streamable HTTP

Expose `/mcp` (POST/DELETE) and `/health` (GET) over HTTP:

```bash
pi-bridge http --host 127.0.0.1 --port 8080 --api-key "$MCP_API_KEY"
# or using top-level transport flag:
pi-bridge --transport http --host 0.0.0.0 --port 8080
```

- `GET /health` returns `200 OK` JSON (`{"status":"ok","server":"pi-bridge","version":"..."}`) and
  does not require authentication.
- `POST /mcp` accepts JSON-RPC 2.0 requests (single or batch) and returns `202 Accepted` for
  notifications.
- When `--api-key` or `MCP_API_KEY` is set, `/mcp` requires either
  `Authorization: Bearer <key>` or `X-API-Key: <key>`.

### 3. Direct CLI

Run a single prompt to completion from the command line:

```bash
pi-bridge run --cwd /path/to/repo --model deepseek-v4-pro "Add unit tests for parser.rs"
```

### 4. Container (Docker / Apple Container)

The included multi-stage `Dockerfile` builds a multi-arch OCI image (`linux/amd64`, `linux/arm64`)
with both `pi-bridge` and `@earendil-works/pi-coding-agent` preinstalled:

```bash
docker build -t pi-bridge .
docker run --rm -p 8080:8080 \
  -v /path/to/repo:/workspace \
  -e MCP_API_KEY=change-me \
  -e DEEPSEEK_API_KEY=... \
  pi-bridge
```

## Proxy Support

Global flags `--proxy <URL>` and `--no-proxy <LIST>` work across all modes (`stdio`, `http`, `run`)
and propagate resolved proxy environment variables (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`,
`NO_PROXY`, and lowercase equivalents; plus `SOCKS_PROXY` for `socks*://` URLs) to every spawned
Pi subprocess.

```bash
pi-bridge --proxy http://proxy.corp:8080 --no-proxy localhost,127.0.0.1,.internal
pi-bridge http --proxy socks5://127.0.0.1:1080 --port 8080
```

Environment variable precedence (case-insensitive) when `--proxy` is not provided:

1. `MCP_PROXY`
2. `HTTPS_PROXY`
3. `HTTP_PROXY`
4. `ALL_PROXY`
5. `SOCKS_PROXY`

For bypass rules, `--no-proxy` overrides `NO_PROXY` / `no_proxy`.

**Override warning:** When both `--proxy` and any proxy environment variable are set (or both
`--no-proxy` and `NO_PROXY`/`no_proxy` are set), `pi-bridge` prints a warning to `stderr` (never
`stdout`, keeping MCP stdio framing clean) with any embedded URL credentials redacted (`***@`).

## Configuration

| Env var / Flag | Meaning |
|---|---|
| `PI_BIN` | Absolute path to the Pi binary. Optional: without it the bridge searches `PATH`, then `~/.nvm/versions/node/*/bin`, Homebrew, `~/.local/bin`, `~/.bun/bin` and `~/.pi/bin` |
| `PI_ENV_FILE` | A `.env` whose `KEY=VALUE` lines are passed to each Pi child (so secrets never land in MCP client config) |
| `--proxy <URL>` | Outbound proxy URL for Pi subprocesses (overrides `MCP_PROXY`, `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `SOCKS_PROXY`) |
| `--no-proxy <LIST>` | Comma-separated proxy bypass list (overrides `NO_PROXY`) |
| `--host` / `MCP_HOST` | Listen host for Streamable HTTP mode (default `127.0.0.1`) |
| `--port` / `MCP_PORT` | Listen port for Streamable HTTP mode (default `8080`) |
| `--api-key` / `MCP_API_KEY` | Optional API key for Streamable HTTP `/mcp` authentication |

### Why the binary is resolved by hand

An MCP host does not run children with a login shell's environment. Hermes starts MCP servers
with a curated `PATH` that excludes `~/.nvm/versions/node/*/bin`, which is exactly where a global
`npm install -g @earendil-works/pi-coding-agent` puts `pi` on macOS. The first version trusted
`PATH` and failed inside Hermes with `failed to start pi --mode rpc` while working perfectly in a
terminal.

Resolving the path is only half of it: `pi` is a `#!/usr/bin/env node` script, so the bridge also
prepends the resolved binary's directory to the child's `PATH` — otherwise the spawn succeeds and
Pi dies instantly with `env: node: No such file or directory`.

Per-call: `cwd` is required (`pi_run`, `pi_start`), and `model` maps to Pi's `--model`.

## Design notes

- **Event-driven status, not polling Pi.** One reader task folds Pi's stdout events into a live
  view: `turn_start`/`agent_start` mean running, `turn_end`/`agent_end` mean idle, everything
  else leaves the status alone. Response acks never flip an idle session back to running.
- **Text comes from `message_end`.** The assistant's reply is recorded from the
  `message_end` event as it arrives, with `get_last_assistant_text` as a second source, because
  asking only after `turn_end` races the turn ending.
- **One writer task per session.** Commands are serialized through an mpsc channel, so
  concurrent MCP calls cannot interleave half-lines into Pi's stdin.
- **No shell.** Prompts travel as JSON `prompt` records; nothing is interpolated into a command
  line, and a `cwd` is the only place the agent operates.
- Pi has no sandbox of its own: point `cwd` at repositories you trust.

## Licence

MIT.
