//! MCP Streamable HTTP transport (`/mcp` and `/health`) with optional API key auth.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::proxy::ProxyConfig;
use crate::{Registry, SERVER_NAME, SERVER_VERSION, error_envelope, handle_rpc_request};

#[derive(Clone)]
pub struct HttpState {
    pub registry: Registry,
    pub proxy: Arc<ProxyConfig>,
    pub api_key: Option<String>,
}

pub fn build_router(state: HttpState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route(
            "/mcp",
            post(mcp_post_handler)
                .get(mcp_get_handler)
                .delete(mcp_delete_handler),
        )
        .with_state(state)
}

pub async fn serve(
    host: &str,
    port: u16,
    api_key: Option<String>,
    registry: Registry,
    proxy: Arc<ProxyConfig>,
) -> Result<()> {
    let api_key = api_key
        .map(|k| k.trim().to_string())
        .filter(|k| !k.is_empty());

    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .with_context(|| format!("invalid listen address: {host}:{port}"))?;

    let state = HttpState {
        registry,
        proxy,
        api_key: api_key.clone(),
    };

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

    axum::serve(listener, build_router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("HTTP server error")
}

async fn shutdown_signal() {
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

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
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

    match payload {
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
                if let Some(resp) =
                    handle_rpc_request(state.registry.clone(), state.proxy.clone(), item).await
                {
                    responses.push(resp);
                }
            }
            if responses.is_empty() {
                StatusCode::ACCEPTED.into_response()
            } else {
                (StatusCode::OK, Json(Value::Array(responses))).into_response()
            }
        }
        other => match handle_rpc_request(state.registry.clone(), state.proxy.clone(), other).await
        {
            Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
            None => StatusCode::ACCEPTED.into_response(),
        },
    }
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
        build_router(HttpState {
            registry: Arc::new(Mutex::new(HashMap::new())),
            proxy: Arc::new(ProxyConfig::default()),
            api_key: api_key.map(str::to_string),
        })
    }

    async fn read_json(resp: Response) -> Value {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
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
        assert!(body["result"]["tools"].as_array().unwrap().len() == 6);
    }

    #[tokio::test]
    async fn mcp_notification_returns_accepted() {
        let app = test_router(None);
        let req = Request::post("/mcp")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string(),
            ))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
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
}
