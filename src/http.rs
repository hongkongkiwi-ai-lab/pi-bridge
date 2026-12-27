//! MCP Streamable HTTP transport (`/mcp` and `/health`) with optional API key auth,
//! Host/Origin DNS-rebinding protection, and `Mcp-Session-Id` lifecycle tracking.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::proxy::ProxyConfig;
use crate::{
    Registry, SERVER_NAME, SERVER_VERSION, error_envelope, handle_rpc_request_tracked,
    terminate_all_sessions, terminate_sessions_by_ids,
};

pub const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const MCP_SESSION_ID_HEADER: &str = "mcp-session-id";

static HTTP_SESSION_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct HttpConfig {
    pub host: String,
    pub port: u16,
    pub api_key: Option<String>,
    pub allow_unauthenticated: bool,
    pub allowed_origins: Vec<String>,
    pub allowed_hosts: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct SecurityPolicy {
    pub bind_host: String,
    pub allow_loopback_origins: bool,
    pub allowed_origins: Vec<String>,
    pub allowed_hosts: Vec<String>,
}

impl SecurityPolicy {
    pub fn from_config(cfg: &HttpConfig) -> Self {
        Self {
            bind_host: cfg.host.clone(),
            allow_loopback_origins: is_loopback_host(&cfg.host),
            allowed_origins: clean_allowlist(&cfg.allowed_origins),
            allowed_hosts: clean_allowlist(&cfg.allowed_hosts),
        }
    }

    #[cfg(test)]
    pub fn loopback_default() -> Self {
        Self {
            bind_host: "127.0.0.1".to_string(),
            allow_loopback_origins: true,
            allowed_origins: Vec::new(),
            allowed_hosts: Vec::new(),
        }
    }

    pub fn is_host_allowed(&self, raw_host: &str) -> bool {
        let Some((host, port)) = parse_host_port(raw_host) else {
            return false;
        };

        if !self.allowed_hosts.is_empty() {
            return self.allowed_hosts.iter().any(|entry| {
                let entry = entry.trim();
                if entry == "*" {
                    return true;
                }
                let Some((ah, ap)) = parse_host_port(entry) else {
                    return false;
                };
                ah == host && (ap.is_none() || ap == port)
            });
        }

        if is_loopback_host(&host) {
            return true;
        }

        if !is_wildcard_host(&self.bind_host) {
            let normalized_bind = normalize_host(&self.bind_host);
            if host == normalized_bind {
                return true;
            }
        }

        false
    }

    pub fn is_origin_allowed(&self, raw_origin: &str) -> bool {
        let Some((scheme, host, port)) = parse_origin(raw_origin) else {
            return false;
        };

        if self.allow_loopback_origins && is_loopback_host(&host) {
            return true;
        }

        for entry in &self.allowed_origins {
            let entry = entry.trim();
            if entry == "*" {
                return true;
            }
            if let Some(prefix) = entry.strip_suffix(":*") {
                if let Some((a_scheme, a_host, None)) = parse_origin(prefix) {
                    if a_scheme == scheme && a_host == host {
                        return true;
                    }
                }
            } else if let Some((a_scheme, a_host, a_port)) = parse_origin(entry) {
                if a_scheme == scheme
                    && a_host == host
                    && effective_port(&a_scheme, a_port) == effective_port(&scheme, port)
                {
                    return true;
                }
            }
        }

        for entry in &self.allowed_hosts {
            let entry = entry.trim();
            if entry == "*" {
                return true;
            }
            if let Some((ah, ap)) = parse_host_port(entry) {
                if ah == host && (ap.is_none() || ap == port) {
                    return true;
                }
            }
        }

        false
    }
}

#[derive(Clone)]
pub struct HttpState {
    pub registry: Registry,
    pub proxy: Arc<ProxyConfig>,
    pub api_key: Option<String>,
    pub security: Arc<SecurityPolicy>,
    pub sessions: Arc<Mutex<HashMap<String, HashSet<String>>>>,
}

impl HttpState {
    pub fn new(
        registry: Registry,
        proxy: Arc<ProxyConfig>,
        api_key: Option<String>,
        security: SecurityPolicy,
    ) -> Self {
        Self {
            registry,
            proxy,
            api_key,
            security: Arc::new(security),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

pub fn normalize_host(host: &str) -> String {
    host.trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase()
}

pub fn is_loopback_host(host: &str) -> bool {
    let normalized = normalize_host(host);
    if normalized == "localhost" {
        return true;
    }
    normalized
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

pub fn is_wildcard_host(host: &str) -> bool {
    let normalized = normalize_host(host);
    normalized
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_unspecified())
}

fn clean_allowlist(items: &[String]) -> Vec<String> {
    items
        .iter()
        .flat_map(|item| item.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

pub fn validate_bind_options(cfg: &HttpConfig) -> Result<()> {
    let has_api_key = cfg
        .api_key
        .as_deref()
        .map(str::trim)
        .is_some_and(|k| !k.is_empty());

    if !is_loopback_host(&cfg.host) && !has_api_key && !cfg.allow_unauthenticated {
        bail!(
            "refusing to bind MCP HTTP server to non-loopback host '{}' without --api-key / MCP_API_KEY; \
             set --api-key (or MCP_API_KEY), bind to 127.0.0.1, or pass --allow-unauthenticated / MCP_ALLOW_UNAUTHENTICATED=1 to opt in explicitly",
            cfg.host
        );
    }

    Ok(())
}

fn parse_host_port(raw: &str) -> Option<(String, Option<u16>)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        if host.is_empty() {
            return None;
        }
        let remainder = &rest[end + 1..];
        if remainder.is_empty() {
            return Some((host.to_ascii_lowercase(), None));
        }
        let port_str = remainder.strip_prefix(':')?;
        let port = port_str.parse::<u16>().ok()?;
        return Some((host.to_ascii_lowercase(), Some(port)));
    }
    if let Some((h, p)) = trimmed.rsplit_once(':') {
        if !h.is_empty() && !h.contains(':') {
            let port = p.parse::<u16>().ok()?;
            return Some((h.to_ascii_lowercase(), Some(port)));
        }
        return None;
    }
    Some((trimmed.to_ascii_lowercase(), None))
}

fn parse_origin(raw: &str) -> Option<(String, String, Option<u16>)> {
    let (scheme, rest) = raw.trim().split_once("://")?;
    let scheme_lower = scheme.to_ascii_lowercase();
    if scheme_lower != "http" && scheme_lower != "https" {
        return None;
    }
    if rest.is_empty()
        || rest
            .chars()
            .any(|c| matches!(c, '/' | '?' | '#' | '@') || c.is_whitespace())
    {
        return None;
    }
    let (host, port) = parse_host_port(rest)?;
    Some((scheme_lower, host, port))
}

fn effective_port(scheme: &str, port: Option<u16>) -> u16 {
    port.unwrap_or(if scheme == "https" { 443 } else { 80 })
}

pub fn build_router(state: HttpState) -> Router {
    let mcp_routes = Router::new()
        .route(
            "/mcp",
            post(mcp_post_handler)
                .get(mcp_get_handler)
                .delete(mcp_delete_handler),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            validate_host_and_origin,
        ))
        .with_state(state.clone());

    Router::new()
        .route("/health", get(health_handler))
        .merge(mcp_routes)
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .with_state(state)
}

pub async fn serve(cfg: HttpConfig, registry: Registry, proxy: Arc<ProxyConfig>) -> Result<()> {
    validate_bind_options(&cfg)?;

    let api_key = cfg
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(ToString::to_string);

    let addr: SocketAddr = format!("{}:{}", cfg.host, cfg.port)
        .parse()
        .with_context(|| format!("invalid listen address: {}:{}", cfg.host, cfg.port))?;

    let security = SecurityPolicy::from_config(&cfg);
    let state = HttpState::new(registry.clone(), proxy, api_key.clone(), security);

    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind {addr}"))?;

    eprintln!(
        "{SERVER_NAME} {SERVER_VERSION} listening on http://{addr} (endpoints: /mcp, /health, auth: {})",
        if api_key.is_some() {
            "enabled"
        } else {
            "disabled"
        }
    );

    let serve_result = axum::serve(listener, build_router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("HTTP server error");

    terminate_all_sessions(&registry).await;
    serve_result
}

pub async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

/// FIPS 180-4 SHA-256 used to normalize secret lengths before constant-time comparison.
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let ha = sha256(a);
    let hb = sha256(b);
    let mut diff = 0u8;
    for (x, y) in ha.iter().zip(hb.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

async fn validate_host_and_origin(
    State(state): State<HttpState>,
    req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();

    let host_headers: Vec<&HeaderValue> = headers.get_all(header::HOST).iter().collect();
    if host_headers.len() > 1 {
        return (
            StatusCode::BAD_REQUEST,
            Json(error_envelope(
                &Value::Null,
                -32600,
                "duplicate Host header",
            )),
        )
            .into_response();
    }

    if let Some(host_val) = host_headers.first() {
        let Ok(host_str) = host_val.to_str() else {
            return forbidden_response("invalid Host header");
        };
        if !state.security.is_host_allowed(host_str) {
            return forbidden_response("forbidden host");
        }
    } else if let Some(authority) = req.uri().authority() {
        if !state.security.is_host_allowed(authority.as_str()) {
            return forbidden_response("forbidden host");
        }
    }

    if let Some(origin_val) = headers.get(header::ORIGIN) {
        let Ok(origin_str) = origin_val.to_str() else {
            return forbidden_response("invalid Origin header");
        };
        if !state.security.is_origin_allowed(origin_str) {
            return forbidden_response("forbidden origin");
        }
    }

    next.run(req).await
}

fn is_authorized(headers: &HeaderMap, expected_key: Option<&str>) -> bool {
    let Some(expected) = expected_key else {
        return true;
    };

    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(token) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            if constant_time_eq(token.trim().as_bytes(), expected.as_bytes()) {
                return true;
            }
        }
    }

    if let Some(api_key) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        if constant_time_eq(api_key.trim().as_bytes(), expected.as_bytes()) {
            return true;
        }
    }

    false
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(error_envelope(&Value::Null, -32001, "unauthorized")),
    )
        .into_response()
}

fn forbidden_response(message: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(error_envelope(&Value::Null, -32002, message)),
    )
        .into_response()
}

fn new_mcp_session_id() -> String {
    let seq = HTTP_SESSION_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let material = format!("{pid}:{nanos}:{seq}");
    let digest = sha256(material.as_bytes());
    let mut hex = String::with_capacity(32);
    for b in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn extract_session_id(headers: &HeaderMap) -> std::result::Result<Option<String>, Response> {
    let Some(val) = headers.get(MCP_SESSION_ID_HEADER) else {
        return Ok(None);
    };
    let Ok(raw) = val.to_str() else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(error_envelope(
                &Value::Null,
                -32600,
                "invalid Mcp-Session-Id header",
            )),
        )
            .into_response());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(error_envelope(
                &Value::Null,
                -32600,
                "empty Mcp-Session-Id header",
            )),
        )
            .into_response());
    }
    Ok(Some(trimmed.to_string()))
}

async fn health_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "server": SERVER_NAME,
            "version": SERVER_VERSION,
        })),
    )
}

async fn mcp_get_handler(State(state): State<HttpState>, headers: HeaderMap) -> Response {
    if !is_authorized(&headers, state.api_key.as_deref()) {
        return unauthorized_response();
    }
    StatusCode::METHOD_NOT_ALLOWED.into_response()
}

async fn mcp_delete_handler(State(state): State<HttpState>, headers: HeaderMap) -> Response {
    if !is_authorized(&headers, state.api_key.as_deref()) {
        return unauthorized_response();
    }

    let session_id = match extract_session_id(&headers) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    if let Some(session_id) = session_id {
        let owned = state.sessions.lock().await.remove(&session_id);
        let Some(owned_pi_sessions) = owned else {
            return (
                StatusCode::NOT_FOUND,
                Json(error_envelope(&Value::Null, -32003, "unknown session")),
            )
                .into_response();
        };
        if !owned_pi_sessions.is_empty() {
            terminate_sessions_by_ids(&state.registry, &owned_pi_sessions).await;
        }
    }

    StatusCode::NO_CONTENT.into_response()
}

async fn mcp_post_handler(
    State(state): State<HttpState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !is_authorized(&headers, state.api_key.as_deref()) {
        return unauthorized_response();
    }

    let req_session_id = match extract_session_id(&headers) {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let payload: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(error_envelope(
                    &Value::Null,
                    -32700,
                    &format!("parse error: {err}"),
                )),
            )
                .into_response();
        }
    };

    let is_initialize = payload
        .get("method")
        .and_then(Value::as_str)
        .is_some_and(|m| m == "initialize");

    if !is_initialize {
        if let Some(ref sid) = req_session_id {
            if !state.sessions.lock().await.contains_key(sid) {
                return (
                    StatusCode::NOT_FOUND,
                    Json(error_envelope(&Value::Null, -32003, "unknown session")),
                )
                    .into_response();
            }
        }
    }

    let mut created_pi_sessions = Vec::new();
    let response = match payload {
        Value::Array(items) => {
            if items.is_empty() {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(error_envelope(&Value::Null, -32600, "empty batch")),
                )
                    .into_response();
            }
            let mut responses = Vec::new();
            for item in items {
                let outcome =
                    handle_rpc_request_tracked(state.registry.clone(), state.proxy.clone(), item)
                        .await;
                if let Some(pi_sid) = outcome.created_session_id {
                    created_pi_sessions.push(pi_sid);
                }
                if let Some(resp) = outcome.response {
                    responses.push(resp);
                }
            }
            if responses.is_empty() {
                StatusCode::ACCEPTED.into_response()
            } else {
                (StatusCode::OK, Json(Value::Array(responses))).into_response()
            }
        }
        other => {
            let outcome =
                handle_rpc_request_tracked(state.registry.clone(), state.proxy.clone(), other)
                    .await;
            if let Some(pi_sid) = outcome.created_session_id {
                created_pi_sessions.push(pi_sid);
            }
            match outcome.response {
                Some(resp) => {
                    let mut http_resp = (StatusCode::OK, Json(resp)).into_response();
                    if is_initialize {
                        let new_sid = new_mcp_session_id();
                        state
                            .sessions
                            .lock()
                            .await
                            .insert(new_sid.clone(), HashSet::new());
                        if let Ok(val) = HeaderValue::from_str(&new_sid) {
                            http_resp
                                .headers_mut()
                                .insert(HeaderName::from_static(MCP_SESSION_ID_HEADER), val);
                        }
                    }
                    http_resp
                }
                None => StatusCode::ACCEPTED.into_response(),
            }
        }
    };

    if let Some(sid) = req_session_id {
        if !created_pi_sessions.is_empty() {
            if let Some(owned) = state.sessions.lock().await.get_mut(&sid) {
                owned.extend(created_pi_sessions);
            }
        }
    }

    response
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tokio::sync::Mutex;
    use tower::ServiceExt;

    use super::*;

    fn test_router(api_key: Option<&str>) -> Router {
        test_router_with_policy(api_key, SecurityPolicy::loopback_default())
    }

    fn test_router_with_policy(api_key: Option<&str>, policy: SecurityPolicy) -> Router {
        build_router(HttpState::new(
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new(ProxyConfig::default()),
            api_key.map(str::to_string),
            policy,
        ))
    }

    async fn read_json(resp: Response) -> Value {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn sha256_matches_nist_vectors_and_constant_time_eq_handles_length_mismatch() {
        let digest_abc = sha256(b"abc");
        let hex: String = digest_abc.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert!(constant_time_eq(b"top-secret", b"top-secret"));
        assert!(!constant_time_eq(b"top-secret", b"top-secrex"));
        assert!(!constant_time_eq(b"short", b"much-longer-secret"));
    }

    #[test]
    fn non_loopback_bind_requires_auth_or_explicit_opt_in() {
        let base = HttpConfig {
            host: "0.0.0.0".to_string(),
            port: 8080,
            api_key: None,
            allow_unauthenticated: false,
            allowed_origins: vec![],
            allowed_hosts: vec![],
        };
        assert!(validate_bind_options(&base).is_err());

        let mut with_key = base.clone();
        with_key.api_key = Some("secret".to_string());
        assert!(validate_bind_options(&with_key).is_ok());

        let mut with_opt_in = base.clone();
        with_opt_in.allow_unauthenticated = true;
        assert!(validate_bind_options(&with_opt_in).is_ok());

        let mut loopback = base;
        loopback.host = "127.0.0.1".to_string();
        assert!(validate_bind_options(&loopback).is_ok());
    }

    #[tokio::test]
    async fn health_endpoint_returns_ok_even_with_api_key() {
        let app = test_router(Some("secret-key"));
        let resp = app
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json(resp).await;
        assert_eq!(body["status"], "ok");
        assert_eq!(body["server"], SERVER_NAME);
    }

    #[tokio::test]
    async fn mcp_initialize_and_tools_list_work() {
        let app = test_router(None);

        let init_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
                    .to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(init_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp.headers().contains_key(MCP_SESSION_ID_HEADER));
        let body = read_json(resp).await;
        assert_eq!(body["id"], 1);
        assert_eq!(body["result"]["serverInfo"]["name"], SERVER_NAME);

        let list_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(list_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json(resp).await;
        let tools = body["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 6);
        for tool in tools {
            assert!(
                tool["annotations"].is_object(),
                "tool {} missing annotations",
                tool["name"]
            );
        }
    }

    #[tokio::test]
    async fn mcp_notification_returns_accepted_and_explicit_null_id_returns_response() {
        let app = test_router(None);

        // Notification (missing id) -> 202 Accepted
        let req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        // notifications/cancelled (missing id) -> 202 Accepted
        let cancel_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/cancelled",
                    "params": {"requestId": 99, "reason": "user cancelled"}
                })
                .to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(cancel_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        // Explicit id: null -> 200 OK with id: null
        let null_id_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": null, "method": "ping"}).to_string(),
            ))
            .unwrap();
        let resp = app.oneshot(null_id_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json(resp).await;
        assert_eq!(body["id"], Value::Null);
        assert_eq!(body["result"], json!({}));
    }

    #[tokio::test]
    async fn mcp_api_key_auth_enforced() {
        let app = test_router(Some("top-secret"));
        let ping_body = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string();

        // Missing auth -> 401
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(ping_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Wrong key -> 401
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer wrong")
                    .body(Body::from(ping_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Bearer token -> 200
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer top-secret")
                    .body(Body::from(ping_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // X-API-Key -> 200
        let resp = app
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-api-key", "top-secret")
                    .body(Body::from(ping_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn origin_and_host_dns_rebinding_enforced() {
        let app = test_router_with_policy(
            None,
            SecurityPolicy {
                bind_host: "127.0.0.1".to_string(),
                allow_loopback_origins: true,
                allowed_origins: vec!["https://trusted.example.com".to_string()],
                allowed_hosts: vec![],
            },
        );
        let ping_body = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string();

        // Foreign Origin -> 403
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::HOST, "127.0.0.1:8080")
                    .header(header::ORIGIN, "https://evil.example")
                    .body(Body::from(ping_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Disallowed Host -> 403
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::HOST, "evil.example:8080")
                    .body(Body::from(ping_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Loopback Origin + loopback Host -> 200
        let resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::HOST, "localhost:8080")
                    .header(header::ORIGIN, "http://localhost:3000")
                    .body(Body::from(ping_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Explicit allowed Origin -> 200
        let resp = app
            .oneshot(
                Request::post("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::HOST, "127.0.0.1:8080")
                    .header(header::ORIGIN, "https://trusted.example.com")
                    .body(Body::from(ping_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn mcp_session_id_lifecycle_and_delete_cleanup() {
        let app = test_router(None);

        let init_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
                    .to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(init_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let sid = resp
            .headers()
            .get(MCP_SESSION_ID_HEADER)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        // Valid Mcp-Session-Id -> 200
        let ping_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .header(MCP_SESSION_ID_HEADER, &sid)
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}).to_string(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(ping_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // DELETE /mcp with valid Mcp-Session-Id -> 204
        let del_req = Request::delete("/mcp")
            .header(MCP_SESSION_ID_HEADER, &sid)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(del_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        // Subsequent POST with deleted Mcp-Session-Id -> 404
        let after_req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .header(MCP_SESSION_ID_HEADER, &sid)
            .body(Body::from(
                json!({"jsonrpc": "2.0", "id": 3, "method": "ping"}).to_string(),
            ))
            .unwrap();
        let resp = app.oneshot(after_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}
