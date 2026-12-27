//! pi-bridge — an MCP server that drives the Pi coding agent over its RPC protocol.
//!
//! Pi (`@earendil-works/pi-coding-agent`) speaks newline-delimited JSON on stdin/stdout in
//! `--mode rpc`: commands in, `response` records and session events out. This bridge wraps one
//! Pi subprocess per session and exposes it as MCP tools, so any MCP client (Hermes, an editor,
//! another agent) can start work, watch it, steer it and cancel it instead of blocking on a
//! one-shot `pi -p` call.

mod http;
mod proxy;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, mpsc};

use crate::http::HttpConfig;
use crate::proxy::ProxyConfig;

pub(crate) const SERVER_NAME: &str = "pi-bridge";
pub(crate) const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const DEFAULT_RUN_TIMEOUT_SECS: u64 = 900;
const DEFAULT_MAX_SESSIONS: usize = 16;
const MAX_STDIO_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_STDERR_LINE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Transport {
    Stdio,
    Http,
}

#[derive(Debug, Parser)]
#[command(
    name = SERVER_NAME,
    version = SERVER_VERSION,
    about = "MCP server and CLI bridge for the Pi coding agent over its RPC protocol"
)]
struct Cli {
    /// Outbound proxy URL for Pi subprocesses (overrides MCP_PROXY, HTTP_PROXY, HTTPS_PROXY, ALL_PROXY, SOCKS_PROXY)
    #[arg(long, global = true, value_name = "URL")]
    proxy: Option<String>,

    /// Comma-separated proxy bypass list (overrides NO_PROXY)
    #[arg(long, global = true, value_name = "LIST")]
    no_proxy: Option<String>,

    /// MCP transport when no subcommand is given
    #[arg(long, value_enum, default_value_t = Transport::Stdio)]
    transport: Transport,

    /// Listen host for Streamable HTTP mode
    #[arg(long, env = "MCP_HOST", default_value = "127.0.0.1")]
    host: String,

    /// Listen port for Streamable HTTP mode
    #[arg(long, env = "MCP_PORT", default_value_t = 8080)]
    port: u16,

    /// Optional API key for Streamable HTTP mode (Bearer or X-API-Key)
    #[arg(long, env = "MCP_API_KEY")]
    api_key: Option<String>,

    /// Explicitly allow binding HTTP server to a non-loopback host without an API key
    #[arg(long, env = "MCP_ALLOW_UNAUTHENTICATED")]
    allow_unauthenticated: bool,

    /// Comma-separated allowed Origin headers for HTTP mode
    #[arg(long, env = "MCP_ALLOWED_ORIGINS", value_delimiter = ',')]
    allowed_origins: Vec<String>,

    /// Comma-separated allowed Host headers for HTTP mode
    #[arg(long, env = "MCP_ALLOWED_HOSTS", value_delimiter = ',')]
    allowed_hosts: Vec<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run MCP server over stdio (default)
    Stdio,
    /// Run MCP Streamable HTTP server (/mcp and /health)
    Http {
        /// Listen host
        #[arg(long, env = "MCP_HOST", default_value = "127.0.0.1")]
        host: String,
        /// Listen port
        #[arg(long, env = "MCP_PORT", default_value_t = 8080)]
        port: u16,
        /// Optional API key (Bearer or X-API-Key)
        #[arg(long, env = "MCP_API_KEY")]
        api_key: Option<String>,
        /// Explicitly allow binding HTTP server to a non-loopback host without an API key
        #[arg(long, env = "MCP_ALLOW_UNAUTHENTICATED")]
        allow_unauthenticated: bool,
        /// Comma-separated allowed Origin headers
        #[arg(long, env = "MCP_ALLOWED_ORIGINS", value_delimiter = ',')]
        allowed_origins: Vec<String>,
        /// Comma-separated allowed Host headers
        #[arg(long, env = "MCP_ALLOWED_HOSTS", value_delimiter = ',')]
        allowed_hosts: Vec<String>,
    },
    /// Run a single prompt to completion from the CLI via Pi RPC
    Run {
        /// Task prompt for the Pi coding agent
        prompt: String,
        /// Repository or working directory Pi should operate in
        #[arg(long, default_value = ".")]
        cwd: String,
        /// Optional model pattern (e.g. deepseek-v4-pro or provider/model)
        #[arg(long)]
        model: Option<String>,
        /// Timeout in seconds
        #[arg(long, default_value_t = DEFAULT_RUN_TIMEOUT_SECS)]
        timeout_secs: u64,
    },
}

/// Live view of one Pi session, updated by the reader task.
struct Live {
    status: Status,
    last_event: String,
    assistant_text: String,
    turns: u64,
    started: Instant,
    last_error: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Running,
    Idle,
    Exited,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Status::Running => "running",
            Status::Idle => "idle",
            Status::Exited => "exited",
        }
    }
}

pub(crate) struct Session {
    id: String,
    cwd: String,
    pid: Option<u32>,
    writer: mpsc::Sender<Value>,
    live: Arc<Mutex<Live>>,
    turn_done: Arc<Notify>,
    child: Mutex<Child>,
}

pub(crate) type Registry = Arc<Mutex<HashMap<String, Arc<Session>>>>;

pub(crate) struct RpcOutcome {
    pub(crate) response: Option<Value>,
    pub(crate) created_session_id: Option<String>,
}

/// Maps active JSON-RPC request IDs (serialized string form) to active Pi session IDs
/// so `notifications/cancelled` can abort in-flight `pi_run` turns.
fn in_flight_requests() -> &'static Mutex<HashMap<String, String>> {
    static MAP: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    MAP.get_or_init(|| Mutex::new(HashMap::new()))
}

fn request_id_key(id: &Value) -> String {
    match id {
        Value::String(s) => format!("s:{s}"),
        Value::Number(n) => format!("n:{n}"),
        other => format!("v:{other}"),
    }
}

fn next_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    format!("pi-{}", COUNTER.fetch_add(1, Ordering::Relaxed))
}

fn max_sessions_from_env() -> usize {
    std::env::var("PI_BRIDGE_MAX_SESSIONS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_SESSIONS)
}

fn allowed_cwd_roots_from_env() -> Vec<PathBuf> {
    let Some(raw) = std::env::var_os("PI_BRIDGE_ALLOWED_CWD") else {
        return Vec::new();
    };
    std::env::split_paths(&raw)
        .filter(|p| !p.as_os_str().is_empty())
        .collect()
}

fn validate_cwd_with_roots(raw: &str, allowed_roots: &[PathBuf]) -> Result<PathBuf> {
    if raw.trim().is_empty() {
        bail!("cwd must not be empty");
    }
    if raw.contains('\0') {
        bail!("cwd must not contain NUL bytes");
    }
    let path = Path::new(raw);
    let canonical = std::fs::canonicalize(path)
        .with_context(|| format!("cwd does not exist or is inaccessible: {raw}"))?;
    if !canonical.is_dir() {
        bail!("cwd is not a directory: {}", canonical.display());
    }

    if !allowed_roots.is_empty() {
        let mut allowed = false;
        for root in allowed_roots {
            if let Ok(canon_root) = std::fs::canonicalize(root) {
                if canonical.starts_with(&canon_root) {
                    allowed = true;
                    break;
                }
            }
        }
        if !allowed {
            bail!(
                "cwd '{}' is outside PI_BRIDGE_ALLOWED_CWD",
                canonical.display()
            );
        }
    }

    Ok(canonical)
}

fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &supported in SUPPORTED_PROTOCOL_VERSIONS {
            if req == supported {
                return supported;
            }
        }
    }
    SUPPORTED_PROTOCOL_VERSIONS[0]
}

#[derive(Debug, PartialEq, Eq)]
enum BoundedLine {
    Eof,
    Line(String),
    TooLong,
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<BoundedLine> {
    let mut buf = Vec::new();
    let mut overflowed = false;

    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if overflowed {
                return Ok(BoundedLine::TooLong);
            }
            if buf.is_empty() {
                return Ok(BoundedLine::Eof);
            }
            return Ok(BoundedLine::Line(
                String::from_utf8_lossy(&buf).into_owned(),
            ));
        }

        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if !overflowed {
                let slice = &available[..pos];
                if buf.len() + slice.len() > max_bytes {
                    overflowed = true;
                } else {
                    buf.extend_from_slice(slice);
                }
            }
            reader.consume(pos + 1);
            if overflowed {
                return Ok(BoundedLine::TooLong);
            }
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return Ok(BoundedLine::Line(
                String::from_utf8_lossy(&buf).into_owned(),
            ));
        } else {
            let len = available.len();
            if !overflowed {
                if buf.len() + len > max_bytes {
                    overflowed = true;
                    buf.clear();
                } else {
                    buf.extend_from_slice(available);
                }
            }
            reader.consume(len);
        }
    }
}

/// Pull plain text out of a Pi message's `content`, which is either a string or a list of
/// typed parts (`{"type": "text", "text": ...}`).
fn extract_text(message: &Value) -> String {
    let content = message.get("content").cloned().unwrap_or(Value::Null);
    match content {
        Value::String(text) => text,
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

/// Parse `KEY=VALUE` lines (ignoring comments and blanks) from an env file.
///
/// The gateway does not always export its own `.env` to MCP children, and putting a real key in
/// `config.yaml` is off-limits, so `PI_ENV_FILE` points at the file instead and the child receives
/// the values without the secret ever reaching config.
fn read_env_file(path: &str) -> HashMap<String, String> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return HashMap::new();
    };
    text.lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                return None;
            }
            let (key, value) = line.split_once('=')?;
            let key = key.trim().trim_start_matches("export ").trim();
            if key.is_empty() {
                return None;
            }
            Some((
                key.to_string(),
                value
                    .trim()
                    .trim_matches('"')
                    .trim_matches('\'')
                    .to_string(),
            ))
        })
        .collect()
}

/// Resolve the Pi binary.
///
/// The gateway runs MCP children with a curated PATH that does **not** include an nvm bin
/// directory, which is exactly where `pi` gets installed on macOS (`~/.nvm/versions/node/*/bin`).
/// Trusting PATH alone therefore produced `failed to start pi` inside Hermes while working fine
/// in a login shell. `PI_BIN` wins, then PATH, then the usual install locations.
fn resolve_pi_bin() -> Result<String> {
    if let Ok(explicit) = std::env::var("PI_BIN") {
        if !explicit.trim().is_empty() {
            return Ok(explicit);
        }
    }
    if let Some(found) = search_path("pi") {
        return Ok(found);
    }
    let home = std::env::var("HOME").unwrap_or_default();
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(format!("{home}/.nvm/versions/node")) {
        let mut versions: Vec<PathBuf> = entries
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .collect();
        versions.sort();
        versions.reverse();
        for version in versions {
            candidates.push(version.join("bin/pi"));
        }
    }
    for path in [
        "/opt/homebrew/bin/pi".to_string(),
        "/usr/local/bin/pi".to_string(),
        format!("{home}/.local/bin/pi"),
        format!("{home}/.bun/bin/pi"),
        format!("{home}/.pi/bin/pi"),
    ] {
        candidates.push(PathBuf::from(path));
    }
    for candidate in &candidates {
        if candidate.is_file() {
            return Ok(candidate.to_string_lossy().to_string());
        }
    }
    Err(anyhow!(
        "pi binary not found. Looked on PATH and in: {}. Set PI_BIN to the absolute path \
         (e.g. PI_BIN={home}/.nvm/versions/node/<version>/bin/pi).",
        candidates
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

fn search_path(bin: &str) -> Option<String> {
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate.to_string_lossy().to_string());
        }
    }
    None
}

async fn terminate_session(session: &Arc<Session>) {
    let _ = session
        .writer
        .send(json!({"id": next_id(), "type": "abort"}))
        .await;
    let mut child = session.child.lock().await;
    let _ = child.kill().await;
    let _ = child.wait().await;
}

pub(crate) async fn terminate_sessions_by_ids(registry: &Registry, ids: &HashSet<String>) {
    let sessions: Vec<Arc<Session>> = {
        let mut map = registry.lock().await;
        ids.iter().filter_map(|id| map.remove(id)).collect()
    };
    for session in sessions {
        terminate_session(&session).await;
    }
}

pub(crate) async fn terminate_all_sessions(registry: &Registry) {
    let sessions: Vec<Arc<Session>> = {
        let mut map = registry.lock().await;
        map.drain().map(|(_, s)| s).collect()
    };
    for session in sessions {
        terminate_session(&session).await;
    }
}

async fn spawn_session(
    cwd: &str,
    model_args: &[String],
    proxy: &ProxyConfig,
) -> Result<Arc<Session>> {
    let raw_cwd = cwd.to_string();
    let allowed_roots = allowed_cwd_roots_from_env();
    let env_file_path = std::env::var("PI_ENV_FILE").ok();

    let (canonical_cwd, pi_bin, extra_env) = tokio::task::spawn_blocking(move || {
        let canonical_cwd = validate_cwd_with_roots(&raw_cwd, &allowed_roots)?;
        let pi_bin = resolve_pi_bin()?;
        let extra_env = env_file_path
            .as_deref()
            .map(read_env_file)
            .unwrap_or_default();
        Ok::<_, anyhow::Error>((canonical_cwd, pi_bin, extra_env))
    })
    .await
    .context("spawn preparation task panicked")??;

    let cwd_display = canonical_cwd.to_string_lossy().to_string();
    let mut cmd = Command::new(&pi_bin);
    cmd.arg("--mode")
        .arg("rpc")
        .arg("--no-session")
        .args(model_args)
        .current_dir(&canonical_cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    // `pi` is a `#!/usr/bin/env node` script, so its own bin directory has to be on the child's
    // PATH: resolving the binary but leaving PATH alone still failed with
    // "env: node: No such file or directory" under a curated environment.
    if let Some(dir) = Path::new(&pi_bin).parent() {
        let existing = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
        let joined = format!("{}:{existing}", dir.display());
        cmd.env("PATH", joined);
    }

    for (key, value) in extra_env {
        cmd.env(key, value);
    }

    // Apply resolved proxy settings after PI_ENV_FILE so explicit CLI --proxy/--no-proxy
    // and resolved environment proxy settings always propagate cleanly to Pi subprocesses.
    proxy.apply_to_command(&mut cmd);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to start {pi_bin} --mode rpc in {cwd_display}"))?;

    let pid = child.id();
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("pi stdin unavailable"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("pi stdout unavailable"))?;
    let stderr = child.stderr.take();

    let id = next_id();
    let live = Arc::new(Mutex::new(Live {
        status: Status::Running,
        last_event: "spawned".into(),
        assistant_text: String::new(),
        turns: 0,
        started: Instant::now(),
        last_error: None,
    }));
    let turn_done = Arc::new(Notify::new());

    // Writer task: one JSON record per line, serialized so concurrent callers cannot interleave.
    let (tx, mut rx) = mpsc::channel::<Value>(64);
    tokio::spawn(async move {
        while let Some(record) = rx.recv().await {
            let line = format!("{record}\n");
            if stdin.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if stdin.flush().await.is_err() {
                break;
            }
        }
    });

    // Reader task: fold every stdout record into the live view with bounded line reads.
    let live_reader = live.clone();
    let notify_reader = turn_done.clone();
    let tx_reader = tx.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(stdout);
        loop {
            match read_bounded_line(&mut reader, MAX_STDIO_LINE_BYTES).await {
                Ok(BoundedLine::Eof) | Err(_) => break,
                Ok(BoundedLine::TooLong) => {
                    live_reader.lock().await.last_error = Some(format!(
                        "dropped oversized stdout line exceeding {MAX_STDIO_LINE_BYTES} bytes"
                    ));
                    continue;
                }
                Ok(BoundedLine::Line(line)) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let Ok(record) = serde_json::from_str::<Value>(trimmed) else {
                        continue;
                    };
                    let kind = record
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();

                    if kind == "response"
                        && record.get("command").and_then(Value::as_str)
                            == Some("get_last_assistant_text")
                    {
                        if let Some(text) = record.pointer("/data/text").and_then(Value::as_str) {
                            if !text.trim().is_empty() {
                                live_reader.lock().await.assistant_text = text.to_string();
                            }
                        }
                        continue;
                    }

                    // `message_end` carries the assistant's reply before `turn_end` fires, so recording it
                    // here removes the race between the turn ending and the text response arriving.
                    if kind == "message_end" {
                        let message = record.get("message").cloned().unwrap_or(Value::Null);
                        if message.get("role").and_then(Value::as_str) == Some("assistant") {
                            let text = extract_text(&message);
                            if !text.trim().is_empty() {
                                live_reader.lock().await.assistant_text = text;
                            }
                        }
                    }

                    {
                        let mut live = live_reader.lock().await;
                        live.last_event = kind.clone();
                        // Only the events that actually begin or end work may move the status; response
                        // acks and queue chatter must not flip an idle session back to running.
                        match kind.as_str() {
                            "turn_end" | "agent_end" => {
                                if kind == "turn_end" {
                                    live.turns += 1;
                                }
                                live.status = Status::Idle;
                            }
                            "agent_start" | "turn_start" => live.status = Status::Running,
                            _ => {}
                        }
                        if let Some(err) = record.get("error").and_then(Value::as_str) {
                            live.last_error = Some(err.to_string());
                        }
                    }

                    if kind == "turn_end" || kind == "agent_end" {
                        // Ask Pi for the turn's final text; the response lands in the reader above.
                        let request = json!({"id": format!("text-{}", next_id()), "type": "get_last_assistant_text"});
                        let _ = tx_reader.send(request).await;
                        notify_reader.notify_waiters();
                    }
                }
            }
        }
        live_reader.lock().await.status = Status::Exited;
        notify_reader.notify_waiters();
    });

    if let Some(stderr) = stderr {
        let live_stderr = live.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            loop {
                match read_bounded_line(&mut reader, MAX_STDERR_LINE_BYTES).await {
                    Ok(BoundedLine::Eof) | Err(_) => break,
                    Ok(BoundedLine::TooLong) => {
                        live_stderr.lock().await.last_error = Some(format!(
                            "dropped oversized stderr line exceeding {MAX_STDERR_LINE_BYTES} bytes"
                        ));
                    }
                    Ok(BoundedLine::Line(line)) => {
                        live_stderr.lock().await.last_error = Some(line);
                    }
                }
            }
        });
    }

    Ok(Arc::new(Session {
        id,
        cwd: cwd_display,
        pid,
        writer: tx,
        live,
        turn_done,
        child: Mutex::new(child),
    }))
}

async fn check_session_capacity(registry: &Registry, max_sessions: usize) -> Result<()> {
    let active = registry.lock().await.len();
    if active >= max_sessions {
        bail!("session capacity reached ({active}/{max_sessions}); stop an existing session first");
    }
    Ok(())
}

async fn register_session_with_cap(
    registry: &Registry,
    session: Arc<Session>,
    max_sessions: usize,
) -> Result<()> {
    let mut map = registry.lock().await;
    if map.len() >= max_sessions {
        drop(map);
        terminate_session(&session).await;
        bail!("session capacity reached ({max_sessions}); stop an existing session first");
    }
    map.insert(session.id.clone(), session);
    Ok(())
}

async fn wait_for_turn(session: &Session, timeout: Duration) -> Result<String> {
    let deadline = Instant::now() + timeout;
    loop {
        {
            let live = session.live.lock().await;
            if live.turns > 0 && live.status != Status::Running {
                return Ok(live.assistant_text.clone());
            }
            if live.status == Status::Exited {
                return Err(anyhow!("pi session exited before finishing the turn"));
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(anyhow!("timed out waiting for pi to finish the turn"));
        }
        let _ = tokio::time::timeout(remaining, session.turn_done.notified()).await;
    }
}

// ── tools ────────────────────────────────────────────────────────────────────────

fn tool_definitions() -> Value {
    json!([
        {
            "name": "pi_run",
            "description": "Run one prompt to completion in a repository with the Pi coding agent and return its final answer. Blocks until the turn ends or the timeout fires.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "prompt": {"type": "string", "description": "Task for the agent. Be specific about files, tests and acceptance criteria."},
                    "cwd": {"type": "string", "description": "Repository or working directory Pi should operate in (absolute path)."},
                    "model": {"type": "string", "description": "Optional model pattern, e.g. deepseek-v4-pro or provider/model."},
                    "timeout_secs": {"type": "integer", "description": "Seconds to wait before giving up. Default 900."}
                },
                "required": ["prompt", "cwd"]
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": true,
                "idempotentHint": false,
                "openWorldHint": true
            }
        },
        {
            "name": "pi_start",
            "description": "Start a prompt in the background and return a session id immediately. Use pi_status to follow it and pi_say to steer it.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "prompt": {"type": "string"},
                    "cwd": {"type": "string"},
                    "model": {"type": "string"}
                },
                "required": ["prompt", "cwd"]
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": true,
                "idempotentHint": false,
                "openWorldHint": true
            }
        },
        {
            "name": "pi_status",
            "description": "Report status, elapsed time, last event and the latest assistant text for one session (or every session when session is omitted).",
            "inputSchema": {
                "type": "object",
                "properties": {"session": {"type": "string"}}
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        },
        {
            "name": "pi_say",
            "description": "Send another message to a running or idle session: a steering message while it works, or a follow-up prompt after it stops.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session": {"type": "string"},
                    "message": {"type": "string"}
                },
                "required": ["session", "message"]
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": true,
                "idempotentHint": false,
                "openWorldHint": true
            }
        },
        {
            "name": "pi_cancel",
            "description": "Abort the current turn of a session.",
            "inputSchema": {
                "type": "object",
                "properties": {"session": {"type": "string"}},
                "required": ["session"]
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        },
        {
            "name": "pi_stop",
            "description": "Abort the turn, then terminate the Pi subprocess and forget the session.",
            "inputSchema": {
                "type": "object",
                "properties": {"session": {"type": "string"}},
                "required": ["session"]
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": true,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }
    ])
}

fn model_args(model: Option<&str>) -> Vec<String> {
    match model.filter(|m| !m.trim().is_empty()) {
        Some(m) => vec!["--model".to_string(), m.to_string()],
        None => Vec::new(),
    }
}

async fn status_json(session: &Session) -> Value {
    let live = session.live.lock().await;
    json!({
        "session": session.id,
        "cwd": session.cwd,
        "pid": session.pid,
        "status": live.status.as_str(),
        "turns": live.turns,
        "elapsed_secs": live.started.elapsed().as_secs(),
        "last_event": live.last_event,
        "last_error": live.last_error,
        "assistant_text": live.assistant_text
    })
}

fn text_result(text: impl Into<String>) -> Value {
    json!({"content": [{"type": "text", "text": text.into()}]})
}

fn error_result(text: impl Into<String>) -> Value {
    json!({"content": [{"type": "text", "text": text.into()}], "isError": true})
}

enum ToolCallError {
    InvalidParams(String),
    Internal(String),
}

struct ToolCallOutput {
    value: Value,
    created_session_id: Option<String>,
}

impl ToolCallOutput {
    fn plain(value: Value) -> Self {
        Self {
            value,
            created_session_id: None,
        }
    }
}

async fn call_tool(
    registry: Registry,
    proxy: &ProxyConfig,
    name: &str,
    args: &Value,
    rpc_id: Option<&Value>,
) -> std::result::Result<ToolCallOutput, ToolCallError> {
    let Some(args_obj) = args.as_object() else {
        return Err(ToolCallError::InvalidParams(
            "arguments must be a JSON object".to_string(),
        ));
    };

    let str_arg = |key: &str| {
        args_obj
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let max_sessions = max_sessions_from_env();

    match name {
        "pi_run" => {
            let (Some(prompt), Some(cwd)) = (str_arg("prompt"), str_arg("cwd")) else {
                return Err(ToolCallError::InvalidParams(
                    "prompt and cwd are required".to_string(),
                ));
            };
            if let Err(err) = check_session_capacity(&registry, max_sessions).await {
                return Ok(ToolCallOutput::plain(error_result(err.to_string())));
            }
            let session =
                match spawn_session(&cwd, &model_args(str_arg("model").as_deref()), proxy).await {
                    Ok(s) => s,
                    Err(err) => return Ok(ToolCallOutput::plain(error_result(err.to_string()))),
                };
            if let Err(err) =
                register_session_with_cap(&registry, session.clone(), max_sessions).await
            {
                return Ok(ToolCallOutput::plain(error_result(err.to_string())));
            }

            let in_flight_key = rpc_id.map(request_id_key);
            if let Some(ref key) = in_flight_key {
                in_flight_requests()
                    .lock()
                    .await
                    .insert(key.clone(), session.id.clone());
            }

            let request = json!({"id": next_id(), "type": "prompt", "message": prompt});
            if let Err(err) = session.writer.send(request).await {
                if let Some(ref key) = in_flight_key {
                    in_flight_requests().lock().await.remove(key);
                }
                registry.lock().await.remove(&session.id);
                terminate_session(&session).await;
                return Err(ToolCallError::Internal(format!(
                    "failed to send prompt to pi subprocess: {err}"
                )));
            }

            let timeout_secs = args_obj
                .get("timeout_secs")
                .and_then(Value::as_u64)
                .unwrap_or(DEFAULT_RUN_TIMEOUT_SECS);
            let outcome = wait_for_turn(&session, Duration::from_secs(timeout_secs)).await;
            let status = status_json(&session).await;

            if let Some(ref key) = in_flight_key {
                in_flight_requests().lock().await.remove(key);
            }
            registry.lock().await.remove(&session.id);
            terminate_session(&session).await;

            match outcome {
                Ok(text) => {
                    let body = if text.trim().is_empty() {
                        "(no assistant text)".to_string()
                    } else {
                        text
                    };
                    Ok(ToolCallOutput::plain(text_result(format!(
                        "{body}\n\n[session={} status={} turns={} elapsed={}s]",
                        session.id,
                        status["status"].as_str().unwrap_or("?"),
                        status["turns"],
                        status["elapsed_secs"]
                    ))))
                }
                Err(err) => {
                    let status_str = serde_json::to_string_pretty(&status).unwrap_or_default();
                    Ok(ToolCallOutput::plain(error_result(format!(
                        "{err}\n{status_str}"
                    ))))
                }
            }
        }
        "pi_start" => {
            let (Some(prompt), Some(cwd)) = (str_arg("prompt"), str_arg("cwd")) else {
                return Err(ToolCallError::InvalidParams(
                    "prompt and cwd are required".to_string(),
                ));
            };
            if let Err(err) = check_session_capacity(&registry, max_sessions).await {
                return Ok(ToolCallOutput::plain(error_result(err.to_string())));
            }
            let session =
                match spawn_session(&cwd, &model_args(str_arg("model").as_deref()), proxy).await {
                    Ok(s) => s,
                    Err(err) => return Ok(ToolCallOutput::plain(error_result(err.to_string()))),
                };
            if let Err(err) =
                register_session_with_cap(&registry, session.clone(), max_sessions).await
            {
                return Ok(ToolCallOutput::plain(error_result(err.to_string())));
            }
            let request = json!({"id": next_id(), "type": "prompt", "message": prompt});
            if let Err(err) = session.writer.send(request).await {
                registry.lock().await.remove(&session.id);
                terminate_session(&session).await;
                return Err(ToolCallError::Internal(format!(
                    "failed to send prompt to pi subprocess: {err}"
                )));
            }
            let sid = session.id.clone();
            Ok(ToolCallOutput {
                value: text_result(format!(
                    "started {} in {} (pid {})\nfollow with pi_status session={}",
                    session.id,
                    session.cwd,
                    session.pid.map(|p| p.to_string()).unwrap_or_default(),
                    session.id
                )),
                created_session_id: Some(sid),
            })
        }
        "pi_status" => {
            let sessions = registry.lock().await;
            if let Some(id) = str_arg("session") {
                return match sessions.get(&id) {
                    Some(session) => Ok(ToolCallOutput::plain(text_result(
                        serde_json::to_string_pretty(&status_json(session).await)
                            .unwrap_or_default(),
                    ))),
                    None => Ok(ToolCallOutput::plain(error_result(format!(
                        "unknown session: {id}"
                    )))),
                };
            }
            if sessions.is_empty() {
                return Ok(ToolCallOutput::plain(text_result("no sessions")));
            }
            let ids: Vec<String> = sessions.keys().cloned().collect();
            let mut out = Vec::new();
            for id in ids {
                if let Some(session) = sessions.get(&id) {
                    out.push(status_json(session).await);
                }
            }
            Ok(ToolCallOutput::plain(text_result(
                serde_json::to_string_pretty(&Value::Array(out)).unwrap_or_default(),
            )))
        }
        "pi_say" => {
            let (Some(id), Some(message)) = (str_arg("session"), str_arg("message")) else {
                return Err(ToolCallError::InvalidParams(
                    "session and message are required".to_string(),
                ));
            };
            let session = registry.lock().await.get(&id).cloned();
            let Some(session) = session else {
                return Ok(ToolCallOutput::plain(error_result(format!(
                    "unknown session: {id}"
                ))));
            };
            session
                .writer
                .send(json!({"id": next_id(), "type": "prompt", "message": message}))
                .await
                .map_err(|e| ToolCallError::Internal(format!("failed to send message: {e}")))?;
            Ok(ToolCallOutput::plain(text_result(format!("sent to {id}"))))
        }
        "pi_cancel" => {
            let Some(id) = str_arg("session") else {
                return Err(ToolCallError::InvalidParams(
                    "session is required".to_string(),
                ));
            };
            let session = registry.lock().await.get(&id).cloned();
            let Some(session) = session else {
                return Ok(ToolCallOutput::plain(error_result(format!(
                    "unknown session: {id}"
                ))));
            };
            session
                .writer
                .send(json!({"id": next_id(), "type": "abort"}))
                .await
                .map_err(|e| ToolCallError::Internal(format!("failed to send abort: {e}")))?;
            Ok(ToolCallOutput::plain(text_result(format!(
                "abort requested for {id}"
            ))))
        }
        "pi_stop" => {
            let Some(id) = str_arg("session") else {
                return Err(ToolCallError::InvalidParams(
                    "session is required".to_string(),
                ));
            };
            let session = registry.lock().await.remove(&id);
            let Some(session) = session else {
                return Ok(ToolCallOutput::plain(error_result(format!(
                    "unknown session: {id}"
                ))));
            };
            terminate_session(&session).await;
            Ok(ToolCallOutput::plain(text_result(format!("stopped {id}"))))
        }
        other => Err(ToolCallError::InvalidParams(format!(
            "unknown tool: {other}"
        ))),
    }
}

// ── MCP JSON-RPC dispatch & transports ───────────────────────────────────────────

pub(crate) fn result_envelope(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

pub(crate) fn error_envelope(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

async fn handle_cancelled_notification(registry: &Registry, request: &Value) {
    let Some(req_id) = request.pointer("/params/requestId") else {
        return;
    };
    let key = request_id_key(req_id);
    let session_id = in_flight_requests().lock().await.get(&key).cloned();
    if let Some(sid) = session_id {
        let session = registry.lock().await.get(&sid).cloned();
        if let Some(session) = session {
            let _ = session
                .writer
                .send(json!({"id": next_id(), "type": "abort"}))
                .await;
        }
    }
}

pub(crate) async fn handle_rpc_request_tracked(
    registry: Registry,
    proxy: Arc<ProxyConfig>,
    request: Value,
) -> RpcOutcome {
    let id = request.get("id").cloned();
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();

    // Missing "id" denotes a JSON-RPC notification; explicit `"id": null` is a request.
    let Some(id) = id else {
        if method == "notifications/cancelled" {
            handle_cancelled_notification(&registry, &request).await;
        }
        return RpcOutcome {
            response: None,
            created_session_id: None,
        };
    };

    let mut created_session_id = None;
    let response = match method.as_str() {
        "initialize" => {
            let requested_version = request
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str);
            let negotiated = negotiate_protocol_version(requested_version);
            result_envelope(
                &id,
                json!({
                    "protocolVersion": negotiated,
                    "capabilities": {"tools": {"listChanged": false}},
                    "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION}
                }),
            )
        }
        "ping" => result_envelope(&id, json!({})),
        "tools/list" => result_envelope(&id, json!({"tools": tool_definitions()})),
        "tools/call" => {
            let Some(name) = request.pointer("/params/name").and_then(Value::as_str) else {
                return RpcOutcome {
                    response: Some(error_envelope(&id, -32602, "missing tool name")),
                    created_session_id: None,
                };
            };
            let args = match request.pointer("/params/arguments") {
                None | Some(Value::Null) => json!({}),
                Some(v) if v.is_object() => v.clone(),
                Some(_) => {
                    return RpcOutcome {
                        response: Some(error_envelope(
                            &id,
                            -32602,
                            "tool arguments must be a JSON object",
                        )),
                        created_session_id: None,
                    };
                }
            };
            match call_tool(registry, &proxy, name, &args, Some(&id)).await {
                Ok(output) => {
                    created_session_id = output.created_session_id;
                    result_envelope(&id, output.value)
                }
                Err(ToolCallError::InvalidParams(msg)) => error_envelope(&id, -32602, &msg),
                Err(ToolCallError::Internal(msg)) => error_envelope(&id, -32603, &msg),
            }
        }
        other => error_envelope(&id, -32601, &format!("method not found: {other}")),
    };

    RpcOutcome {
        response: Some(response),
        created_session_id,
    }
}

async fn run_stdio(registry: Registry, proxy: Arc<ProxyConfig>) -> Result<()> {
    let (out_tx, mut out_rx) = mpsc::channel::<Value>(64);
    let writer_handle = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(message) = out_rx.recv().await {
            let line = format!("{message}\n");
            if stdout.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            let _ = stdout.flush().await;
        }
    });

    let mut reader = BufReader::new(tokio::io::stdin());
    let shutdown = http::shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        let line_res = tokio::select! {
            _ = &mut shutdown => break,
            res = read_bounded_line(&mut reader, MAX_STDIO_LINE_BYTES) => res,
        };

        match line_res {
            Ok(BoundedLine::Eof) | Err(_) => break,
            Ok(BoundedLine::TooLong) => {
                let _ = out_tx
                    .send(error_envelope(
                        &Value::Null,
                        -32600,
                        "request line exceeds maximum allowed size",
                    ))
                    .await;
                continue;
            }
            Ok(BoundedLine::Line(line)) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(request) = serde_json::from_str::<Value>(trimmed) else {
                    let _ = out_tx
                        .send(error_envelope(&Value::Null, -32700, "parse error"))
                        .await;
                    continue;
                };
                let registry = registry.clone();
                let proxy = proxy.clone();
                let out_tx = out_tx.clone();
                tokio::spawn(async move {
                    let outcome = handle_rpc_request_tracked(registry, proxy, request).await;
                    if let Some(response) = outcome.response {
                        let _ = out_tx.send(response).await;
                    }
                });
            }
        }
    }

    drop(out_tx);
    terminate_all_sessions(&registry).await;
    let _ = writer_handle.await;
    Ok(())
}

async fn run_cli_prompt(
    prompt: &str,
    cwd: &str,
    model: Option<&str>,
    timeout_secs: u64,
    proxy: &ProxyConfig,
) -> Result<()> {
    let session = spawn_session(cwd, &model_args(model), proxy).await?;
    let request = json!({"id": next_id(), "type": "prompt", "message": prompt});
    if let Err(err) = session.writer.send(request).await {
        terminate_session(&session).await;
        return Err(anyhow!("failed to send prompt: {err}"));
    }
    let result = wait_for_turn(&session, Duration::from_secs(timeout_secs)).await;
    terminate_session(&session).await;
    let text = result?;
    println!("{text}");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let proxy = Arc::new(ProxyConfig::resolve(
        cli.proxy.as_deref(),
        cli.no_proxy.as_deref(),
    ));
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));

    match cli.command {
        Some(Commands::Stdio) => run_stdio(registry, proxy).await,
        Some(Commands::Http {
            host,
            port,
            api_key,
            allow_unauthenticated,
            allowed_origins,
            allowed_hosts,
        }) => {
            let cfg = HttpConfig {
                host,
                port,
                api_key,
                allow_unauthenticated,
                allowed_origins,
                allowed_hosts,
            };
            http::serve(cfg, registry, proxy).await
        }
        Some(Commands::Run {
            prompt,
            cwd,
            model,
            timeout_secs,
        }) => run_cli_prompt(&prompt, &cwd, model.as_deref(), timeout_secs, &proxy).await,
        None => match cli.transport {
            Transport::Stdio => run_stdio(registry, proxy).await,
            Transport::Http => {
                let cfg = HttpConfig {
                    host: cli.host,
                    port: cli.port,
                    api_key: cli.api_key,
                    allow_unauthenticated: cli.allow_unauthenticated,
                    allowed_origins: cli.allowed_origins,
                    allowed_hosts: cli.allowed_hosts,
                };
                http::serve(cfg, registry, proxy).await
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_text_from_string_content() {
        let message = json!({"role": "assistant", "content": "hello"});
        assert_eq!(extract_text(&message), "hello");
    }

    #[test]
    fn extracts_text_from_part_list() {
        let message = json!({
            "role": "assistant",
            "content": [{"type": "text", "text": "hello "}, {"type": "image"}, {"type": "text", "text": "world"}]
        });
        assert_eq!(extract_text(&message), "hello world");
    }

    #[test]
    fn missing_content_is_empty() {
        assert_eq!(extract_text(&json!({"role": "assistant"})), "");
        assert_eq!(
            extract_text(&json!({"role": "assistant", "content": 42})),
            ""
        );
    }

    #[test]
    fn env_file_parsing_skips_comments_and_quotes() {
        let dir = std::env::temp_dir().join("pi-bridge-env-test");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join(".env");
        std::fs::write(
            &file,
            "# comment\nexport DEEPSEEK_API_KEY=\"abc\"\n\nEMPTY=\n",
        )
        .unwrap();
        let parsed = read_env_file(file.to_str().unwrap());
        assert_eq!(
            parsed.get("DEEPSEEK_API_KEY").map(String::as_str),
            Some("abc")
        );
        assert_eq!(parsed.get("EMPTY").map(String::as_str), Some(""));
        assert!(!parsed.contains_key("# comment"));
        assert!(read_env_file("/nonexistent/file").is_empty());
    }

    #[test]
    fn model_args_are_empty_without_a_model() {
        assert!(model_args(None).is_empty());
        assert!(model_args(Some("  ")).is_empty());
        assert_eq!(
            model_args(Some("deepseek-v4-pro")),
            vec!["--model".to_string(), "deepseek-v4-pro".to_string()]
        );
    }

    #[test]
    fn protocol_version_negotiation_supports_known_and_falls_back() {
        assert_eq!(negotiate_protocol_version(Some("2025-06-18")), "2025-06-18");
        assert_eq!(negotiate_protocol_version(Some("2025-03-26")), "2025-03-26");
        assert_eq!(negotiate_protocol_version(Some("2024-11-05")), "2024-11-05");
        assert_eq!(negotiate_protocol_version(Some("2099-01-01")), "2025-06-18");
        assert_eq!(negotiate_protocol_version(None), "2025-06-18");
    }

    #[test]
    fn cwd_validation_rejects_invalid_nul_and_outside_allowlist() {
        assert!(validate_cwd_with_roots("", &[]).is_err());
        assert!(validate_cwd_with_roots("/tmp\0evil", &[]).is_err());
        assert!(validate_cwd_with_roots("/nonexistent/pi-bridge-path-xyz", &[]).is_err());

        let base = std::env::temp_dir().join("pi-bridge-cwd-test");
        let allowed = base.join("allowed");
        let outside = base.join("outside");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        assert!(validate_cwd_with_roots(allowed.to_str().unwrap(), &[]).is_ok());
        assert!(
            validate_cwd_with_roots(allowed.to_str().unwrap(), std::slice::from_ref(&allowed))
                .is_ok()
        );
        assert!(validate_cwd_with_roots(outside.to_str().unwrap(), &[allowed]).is_err());
    }

    #[tokio::test]
    async fn bounded_line_reader_enforces_limit_without_breaking_stream() {
        let data = b"ok1\n0123456789abcdef\nok2\n";
        let mut reader = BufReader::new(&data[..]);
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            BoundedLine::Line("ok1".to_string())
        );
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            BoundedLine::TooLong
        );
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            BoundedLine::Line("ok2".to_string())
        );
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            BoundedLine::Eof
        );
    }

    #[tokio::test]
    async fn rpc_dispatch_handles_protocol_negotiation_null_id_and_invalid_params() {
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let proxy = Arc::new(ProxyConfig::default());

        // Protocol negotiation
        let init = handle_rpc_request_tracked(
            registry.clone(),
            proxy.clone(),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2024-11-05"}
            }),
        )
        .await;
        assert_eq!(
            init.response.unwrap()["result"]["protocolVersion"],
            "2024-11-05"
        );

        // Missing id -> notification -> no response
        let notif = handle_rpc_request_tracked(
            registry.clone(),
            proxy.clone(),
            json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 1}}),
        )
        .await;
        assert!(notif.response.is_none());

        // Explicit id: null -> response with id: null
        let null_req = handle_rpc_request_tracked(
            registry.clone(),
            proxy.clone(),
            json!({"jsonrpc": "2.0", "id": null, "method": "ping"}),
        )
        .await;
        let null_resp = null_req.response.unwrap();
        assert_eq!(null_resp["id"], Value::Null);
        assert_eq!(null_resp["result"], json!({}));

        // Unknown tool -> -32602
        let unknown = handle_rpc_request_tracked(
            registry.clone(),
            proxy.clone(),
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "no_such_tool", "arguments": {}}
            }),
        )
        .await;
        assert_eq!(unknown.response.unwrap()["error"]["code"], -32602);

        // Missing required tool params -> -32602
        let missing = handle_rpc_request_tracked(
            registry,
            proxy,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "pi_run", "arguments": {"prompt": "hi"}}
            }),
        )
        .await;
        assert_eq!(missing.response.unwrap()["error"]["code"], -32602);
    }

    #[tokio::test]
    async fn session_capacity_check_enforces_limit() {
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        assert!(check_session_capacity(&registry, 1).await.is_ok());

        let child = Command::new("sh")
            .arg("-c")
            .arg("sleep 5")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let (tx, _rx) = mpsc::channel(1);
        let session = Arc::new(Session {
            id: "pi-cap-test".to_string(),
            cwd: "/tmp".to_string(),
            pid: child.id(),
            writer: tx,
            live: Arc::new(Mutex::new(Live {
                status: Status::Running,
                last_event: "spawned".into(),
                assistant_text: String::new(),
                turns: 0,
                started: Instant::now(),
                last_error: None,
            })),
            turn_done: Arc::new(Notify::new()),
            child: Mutex::new(child),
        });
        register_session_with_cap(&registry, session, 1)
            .await
            .unwrap();
        assert!(check_session_capacity(&registry, 1).await.is_err());

        terminate_all_sessions(&registry).await;
        assert!(registry.lock().await.is_empty());
    }

    #[test]
    fn all_six_tools_have_annotations() {
        let defs = tool_definitions();
        let tools = defs.as_array().unwrap();
        assert_eq!(tools.len(), 6);
        for tool in tools {
            let ann = tool["annotations"].as_object().unwrap();
            assert!(ann.contains_key("readOnlyHint"));
            assert!(ann.contains_key("destructiveHint"));
            assert!(ann.contains_key("idempotentHint"));
            assert!(ann.contains_key("openWorldHint"));
            if tool["name"] == "pi_status" {
                assert_eq!(ann["readOnlyHint"], Value::Bool(true));
                assert_eq!(ann["destructiveHint"], Value::Bool(false));
            }
        }
    }

    #[test]
    fn cli_parses_global_proxy_and_hosting_modes() {
        let default_cli = Cli::try_parse_from(["pi-bridge"]).unwrap();
        assert_eq!(default_cli.transport, Transport::Stdio);
        assert!(default_cli.command.is_none());

        let http_cli = Cli::try_parse_from([
            "pi-bridge",
            "http",
            "--host",
            "0.0.0.0",
            "--port",
            "9090",
            "--api-key",
            "k123",
            "--allow-unauthenticated",
            "--allowed-origins",
            "https://app.example.com",
            "--allowed-hosts",
            "mcp.example.com",
            "--proxy",
            "http://proxy:8080",
            "--no-proxy",
            "localhost,127.0.0.1",
        ])
        .unwrap();
        assert_eq!(http_cli.proxy.as_deref(), Some("http://proxy:8080"));
        assert_eq!(http_cli.no_proxy.as_deref(), Some("localhost,127.0.0.1"));
        match http_cli.command {
            Some(Commands::Http {
                host,
                port,
                api_key,
                allow_unauthenticated,
                allowed_origins,
                allowed_hosts,
            }) => {
                assert_eq!(host, "0.0.0.0");
                assert_eq!(port, 9090);
                assert_eq!(api_key.as_deref(), Some("k123"));
                assert!(allow_unauthenticated);
                assert_eq!(allowed_origins, vec!["https://app.example.com".to_string()]);
                assert_eq!(allowed_hosts, vec!["mcp.example.com".to_string()]);
            }
            other => panic!("expected Http subcommand, got {other:?}"),
        }

        let run_cli = Cli::try_parse_from([
            "pi-bridge",
            "--proxy",
            "socks5://127.0.0.1:1080",
            "run",
            "--cwd",
            "/tmp",
            "--model",
            "deepseek-v4-pro",
            "fix the bug",
        ])
        .unwrap();
        assert_eq!(run_cli.proxy.as_deref(), Some("socks5://127.0.0.1:1080"));
        match run_cli.command {
            Some(Commands::Run {
                prompt,
                cwd,
                model,
                timeout_secs,
            }) => {
                assert_eq!(prompt, "fix the bug");
                assert_eq!(cwd, "/tmp");
                assert_eq!(model.as_deref(), Some("deepseek-v4-pro"));
                assert_eq!(timeout_secs, DEFAULT_RUN_TIMEOUT_SECS);
            }
            other => panic!("expected Run subcommand, got {other:?}"),
        }
    }
}
