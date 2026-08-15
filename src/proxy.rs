use crate::convert::*;
use crate::types::*;
use axum::{
    extract::{FromRequest, Request, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response, Sse},
    Json,
};
use futures::StreamExt;
use reqwest::{Client, RequestBuilder};
use serde_json::json;
use std::{env, error::Error, sync::Arc, time::SystemTime};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

/// Max retries for transient network errors.
const MAX_RETRIES: u32 = 3;

/// OpenAI-compatible API error response.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    message: String,
    error_type: &'static str,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        let error_type = match status {
            StatusCode::BAD_REQUEST => "invalid_request_error",
            StatusCode::UNAUTHORIZED => "authentication_error",
            StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT => "upstream_error",
            _ => "api_error",
        };
        Self {
            status,
            message: message.into(),
            error_type,
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "Invalid authentication credentials",
        )
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    fn bad_gateway(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_GATEWAY, message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({
            "error": {
                "message": self.message,
                "type": self.error_type,
                "code": self.status.as_u16(),
            }
        });
        (self.status, Json(body)).into_response()
    }
}

/// Convert an upstream HTTP error into an API error, preserving client errors when possible.
fn upstream_http_error(status: StatusCode, text: &str) -> ApiError {
    let message = format!("CommandCode API error {}: {}", status, text);
    if status.is_client_error() {
        ApiError::new(status, message)
    } else {
        ApiError::bad_gateway(message)
    }
}

/// JSON extractor that converts deserialization errors into OpenAI-compatible errors.
pub struct JsonOrError<T>(pub T);

#[axum::async_trait]
impl<S, T> FromRequest<S> for JsonOrError<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned,
    axum::Json<T>: FromRequest<S, Rejection = axum::extract::rejection::JsonRejection>,
{
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match axum::Json::<T>::from_request(req, state).await {
            Ok(value) => Ok(Self(value.0)),
            Err(rejection) => Err(ApiError::bad_request(rejection.body_text())),
        }
    }
}

/// Check if an error is a transient network issue worth retrying.
fn is_retryable_error(err: &reqwest::Error) -> bool {
    if err.is_timeout() || err.is_connect() {
        return true;
    }
    // Walk the error chain for io::ErrorKind::ConnectionReset
    let mut source = err.source();
    while let Some(s) = source {
        if let Some(io_err) = s.downcast_ref::<std::io::Error>() {
            return matches!(
                io_err.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
            );
        }
        source = s.source();
    }
    false
}

/// Map a reqwest error to the appropriate HTTP status code.
fn map_upstream_error(err: &reqwest::Error) -> StatusCode {
    if err.is_timeout() {
        return StatusCode::GATEWAY_TIMEOUT;
    }
    let mut source = err.source();
    while let Some(s) = source {
        if let Some(io_err) = s.downcast_ref::<std::io::Error>() {
            match io_err.kind() {
                std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof => {
                    return StatusCode::BAD_GATEWAY;
                }
                _ => {}
            }
        }
        source = s.source();
    }
    StatusCode::BAD_GATEWAY
}

/// Execute a POST request with exponential-backoff retry for transient errors.
async fn retry_post_request(
    build: impl Fn() -> RequestBuilder,
    max_retries: u32,
) -> Result<reqwest::Response, reqwest::Error> {
    let mut last_err = None;
    for attempt in 0..=max_retries {
        let builder = build();
        match builder.send().await {
            Ok(resp) => return Ok(resp),
            Err(e) => {
                if !is_retryable_error(&e) || attempt == max_retries {
                    return Err(e);
                }
                last_err = Some(e);
                let delay = std::time::Duration::from_millis(500 * (1 << attempt));
                tracing::warn!(
                    "Upstream request failed (attempt {}/{}), retrying in {:?}: {}",
                    attempt + 1,
                    max_retries + 1,
                    delay,
                    last_err.as_ref().unwrap()
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
    Err(last_err.unwrap())
}

const MODELS_JSON_URL: &str =
    "https://raw.githubusercontent.com/ninehills/pi-commandcode-provider/main/models.json";

#[derive(Clone)]
pub struct AppState {
    pub client: Client,
    pub api_base: String,
    pub default_api_key: Option<String>,
    pub models: Vec<ModelInfo>,
}

/// Try to fetch the latest models.json from upstream, fall back to local file.
pub async fn load_models_json(client: &Client) -> ModelsJson {
    // 1. Try remote (use a short timeout so startup is not blocked by a hung network)
    match client
        .get(MODELS_JSON_URL)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            match resp.text().await {
                Ok(text) => match serde_json::from_str::<ModelsJson>(&text) {
                    Ok(models) => {
                        // Cache to local file for offline fallback
                        if let Err(e) = tokio::fs::write("models.json", &text).await {
                            tracing::warn!("Failed to cache models.json: {}", e);
                        } else {
                            tracing::info!("models.json updated from remote and cached");
                        }
                        return models;
                    }
                    Err(e) => tracing::warn!("Remote models.json parse failed: {}", e),
                },
                Err(e) => tracing::warn!("Failed to read remote models.json body: {}", e),
            }
        }
        Ok(resp) => tracing::warn!("Remote models.json returned status {}", resp.status()),
        Err(e) => tracing::warn!("Failed to fetch remote models.json: {}", e),
    }

    // 2. Fall back to local file
    match tokio::fs::read_to_string("models.json").await {
        Ok(text) => match serde_json::from_str::<ModelsJson>(&text) {
            Ok(models) => {
                tracing::info!("Loaded models.json from local cache");
                return models;
            }
            Err(e) => tracing::warn!("Local models.json parse failed: {}", e),
        },
        Err(e) => tracing::warn!("No local models.json found: {}", e),
    }

    // 3. Ultimate fallback: empty list so the server can still start
    tracing::error!(
        "Could not load models.json from remote or local cache; model list will be empty"
    );
    ModelsJson {
        providers: Default::default(),
        provider_groups: vec![],
        models: vec![],
        pricing: vec![],
    }
}

/// Build the CommandCode request from an OpenAI request.
fn build_cc_request(
    req: &ChatCompletionRequest,
    working_dir: &str,
    environment: &str,
) -> CcRequest {
    let system = req
        .system
        .clone()
        .unwrap_or_else(|| extract_system(&req.messages));
    let max_tokens = req.max_tokens.unwrap_or(8192).min(200_000);
    // CommandCode API always requires stream=true; we buffer for non-streaming clients
    let _client_stream = req.stream.unwrap_or(false);
    let stream = true;

    CcRequest {
        config: CcConfig {
            working_dir: working_dir.to_string(),
            date: chrono::Local::now().format("%Y-%m-%d").to_string(),
            environment: environment.to_string(),
            structure: vec![],
            is_git_repo: false,
            current_branch: String::new(),
            main_branch: String::new(),
            git_status: String::new(),
            recent_commits: vec![],
        },
        memory: String::new(),
        taste: String::new(),
        skills: None,
        permission_mode: "standard".to_string(),
        params: CcParams {
            model: req.model.clone(),
            messages: messages_to_cc(&req.messages),
            tools: tools_to_cc(req.tools.as_deref()),
            system,
            max_tokens,
            stream,
        },
    }
}

/// Return the working directory and environment description used for upstream requests.
fn runtime_context() -> (String, String) {
    let working_dir = env::current_dir()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| ".".to_string());
    let environment = format!(
        "{}-{}, Rust {}",
        env::consts::OS,
        env::consts::ARCH,
        env!("CARGO_PKG_VERSION")
    );
    (working_dir, environment)
}

/// Validate an incoming OpenAI-compatible request before proxying.
fn validate_request(req: &ChatCompletionRequest) -> Result<(), ApiError> {
    if req.model.trim().is_empty() {
        return Err(ApiError::bad_request("The `model` field is required"));
    }
    if req.messages.is_empty() {
        return Err(ApiError::bad_request(
            "The `messages` field must not be empty",
        ));
    }
    Ok(())
}

/// Build the upstream CommandCode request with the common headers.
fn build_upstream_request(
    state: &AppState,
    api_key: &str,
    body: &str,
    session_id: &str,
) -> RequestBuilder {
    state
        .client
        .post(format!("{}/alpha/generate", state.api_base))
        .header(header::CONTENT_TYPE, "application/json")
        .header("Authorization", format!("Bearer {}", api_key))
        .header("x-command-code-version", "0.24.1")
        .header("x-cli-environment", "production")
        .header("x-project-slug", "commandcode2api")
        .header("x-taste-learning", "false")
        .header("x-co-flag", "false")
        .header("x-session-id", session_id)
        .body(body.to_string())
}

/// Helper to extract Authorization header.
fn get_api_key(headers: &HeaderMap, default: &Option<String>) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            let mut parts = s.splitn(2, ' ');
            if parts
                .next()
                .map(|scheme| scheme.eq_ignore_ascii_case("bearer"))
                .unwrap_or(false)
            {
                parts.next().map(|key| key.trim().to_string())
            } else {
                None
            }
        })
        .or_else(|| default.clone())
}

fn usage_from_cc_usage(cc_usage: CcUsage) -> Usage {
    let mut usage = Usage {
        prompt_tokens: cc_usage.input_tokens.unwrap_or(0),
        completion_tokens: cc_usage.output_tokens.unwrap_or(0),
        total_tokens: 0,
    };

    if let Some(details) = cc_usage.input_token_details {
        usage.prompt_tokens +=
            details.cache_read_tokens.unwrap_or(0) + details.cache_write_tokens.unwrap_or(0);
    }
    usage.total_tokens = usage.prompt_tokens + usage.completion_tokens;
    usage
}

/// Non-streaming completion handler.
pub async fn chat_completions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    JsonOrError(req): JsonOrError<ChatCompletionRequest>,
) -> Result<Response, ApiError> {
    let api_key =
        get_api_key(&headers, &state.default_api_key).ok_or_else(ApiError::unauthorized)?;
    validate_request(&req)?;

    let (working_dir, environment) = runtime_context();

    let cc_req = build_cc_request(&req, &working_dir, &environment);
    let body = serde_json::to_string(&cc_req)
        .map_err(|e| ApiError::internal(format!("Failed to serialize request: {}", e)))?;

    let session_id = uuid::Uuid::new_v4().to_string();

    let cc_response = retry_post_request(
        || build_upstream_request(&state, &api_key, &body, &session_id),
        MAX_RETRIES,
    )
    .await
    .map_err(|e| {
        tracing::error!("CC upstream request failed after retries: {}", e);
        let status = map_upstream_error(&e);
        ApiError::new(
            status,
            format!("CommandCode upstream request failed: {}", e),
        )
    })?;

    if !cc_response.status().is_success() {
        let status = cc_response.status();
        let text = cc_response
            .text()
            .await
            .unwrap_or_default()
            .chars()
            .take(500)
            .collect::<String>();
        tracing::error!("CC API error {}: {}", status, text);
        return Err(upstream_http_error(status, &text));
    }

    // For non-streaming, we still receive an SSE stream from CC and buffer it.
    let bytes = cc_response.bytes().await.map_err(|e| {
        tracing::error!("Failed to read upstream response: {}", e);
        ApiError::bad_gateway(format!("Failed to read upstream response: {}", e))
    })?;
    let text = String::from_utf8_lossy(&bytes);

    let mut full_text = String::new();
    let mut reasoning_text = String::new();
    let mut tool_calls: Vec<ToolCall> = vec![];
    let mut usage = Usage::default();
    let mut finish_reason: Option<String> = None;
    let mut finished = false;

    for line in text.lines() {
        if let Some(event) = parse_cc_event_line(line) {
            match event.event_type.as_str() {
                "text-delta" => {
                    if let Some(delta) = event.text {
                        full_text.push_str(&delta);
                    }
                }
                "reasoning-delta" => {
                    if let Some(delta) = event.text {
                        reasoning_text.push_str(&delta);
                    }
                }
                "reasoning-end" => {
                    // reasoning already accumulated
                }
                "tool-call" => {
                    let id = event.tool_call_id.unwrap_or_default();
                    let name = event.tool_name.unwrap_or_default();
                    let args = event
                        .input
                        .or(event.args)
                        .or(event.arguments)
                        .and_then(|v| serde_json::to_string(&v).ok())
                        .unwrap_or_default();
                    tool_calls.push(ToolCall {
                        index: None,
                        id: Some(id),
                        tool_type: Some("function".to_string()),
                        function: Some(ToolCallFunction {
                            name: Some(name),
                            arguments: Some(args),
                        }),
                    });
                }
                "finish" => {
                    finish_reason = map_finish_reason(event.finish_reason.as_deref());
                    finished = true;
                    if let Some(u) = event.total_usage {
                        usage = usage_from_cc_usage(u);
                    }
                }
                "error" => {
                    let msg = event
                        .error
                        .as_ref()
                        .and_then(|e| e.get("message").and_then(|m| m.as_str()))
                        .or_else(|| event.error.as_ref().and_then(|e| e.as_str()))
                        .unwrap_or("Stream error");
                    return Err(ApiError::bad_gateway(format!(
                        "CommandCode stream error: {}",
                        msg
                    )));
                }
                _ => {}
            }
            if finished {
                break;
            }
        }
    }

    if !finished {
        tracing::error!("Upstream stream ended without a finish event");
        return Err(ApiError::bad_gateway(
            "Upstream stream ended without a finish event",
        ));
    }

    let mut message = ChatCompletionMessage {
        role: "assistant".to_string(),
        content: if full_text.is_empty() {
            None
        } else {
            Some(full_text)
        },
        reasoning_content: if reasoning_text.is_empty() {
            None
        } else {
            Some(reasoning_text)
        },
        tool_calls: if tool_calls.is_empty() {
            None
        } else {
            Some(tool_calls)
        },
    };

    // If no content and no tool_calls, return empty content to be valid
    if message.content.is_none() && message.tool_calls.is_none() {
        message.content = Some(String::new());
    }

    let response = ChatCompletionResponse {
        id: format!("chatcmpl-{}", uuid::Uuid::new_v4()),
        object: "chat.completion".to_string(),
        created: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
        model: req.model.clone(),
        choices: vec![Choice {
            index: 0,
            message,
            finish_reason,
        }],
        usage: if usage.total_tokens > 0 {
            Some(usage)
        } else {
            None
        },
    };

    Ok(axum::Json(response).into_response())
}

/// Streaming completion handler using SSE.
pub async fn chat_completions_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    JsonOrError(req): JsonOrError<ChatCompletionRequest>,
) -> Result<
    Sse<
        impl tokio_stream::Stream<Item = Result<axum::response::sse::Event, std::convert::Infallible>>,
    >,
    ApiError,
> {
    let api_key =
        get_api_key(&headers, &state.default_api_key).ok_or_else(ApiError::unauthorized)?;
    validate_request(&req)?;

    let (working_dir, environment) = runtime_context();

    let mut cc_req = build_cc_request(&req, &working_dir, &environment);
    cc_req.params.stream = true;
    let body = serde_json::to_string(&cc_req)
        .map_err(|e| ApiError::internal(format!("Failed to serialize request: {}", e)))?;

    let session_id = uuid::Uuid::new_v4().to_string();
    let model_id = req.model.clone();

    let cc_response = retry_post_request(
        || build_upstream_request(&state, &api_key, &body, &session_id),
        MAX_RETRIES,
    )
    .await
    .map_err(|e| {
        tracing::error!("CC upstream request failed after retries: {}", e);
        let status = map_upstream_error(&e);
        ApiError::new(
            status,
            format!("CommandCode upstream request failed: {}", e),
        )
    })?;

    if !cc_response.status().is_success() {
        let status = cc_response.status();
        let text = cc_response
            .text()
            .await
            .unwrap_or_default()
            .chars()
            .take(500)
            .collect::<String>();
        tracing::error!("CC API error {}: {}", status, text);
        return Err(upstream_http_error(status, &text));
    }

    let (tx, rx) =
        mpsc::channel::<Result<axum::response::sse::Event, std::convert::Infallible>>(128);
    let completion_id = format!("chatcmpl-{}", uuid::Uuid::new_v4());
    let created = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;

    // Manual SSE parsing from the upstream stream.
    tokio::spawn(async move {
        let mut buf = String::new();
        let mut pending_utf8: Vec<u8> = Vec::new();
        let mut stream = cc_response.bytes_stream();
        let mut tool_call_idx = 0usize;
        let mut sent_role = false;
        let mut finished = false;

        while let Some(chunk_result) = stream.next().await {
            let chunk = match chunk_result {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx
                        .send(Ok(sse_error_event(&format!("Stream read error: {}", e))))
                        .await;
                    finished = true;
                    break;
                }
            };

            // Decode incrementally so multi-byte UTF-8 characters split across
            // network chunks are not corrupted by per-chunk lossy conversion.
            let mut bytes = std::mem::take(&mut pending_utf8);
            bytes.extend_from_slice(&chunk);
            match std::str::from_utf8(&bytes) {
                Ok(s) => {
                    buf.push_str(s);
                }
                Err(e) => {
                    let valid_up_to = e.valid_up_to();
                    if valid_up_to > 0 {
                        // valid_up_to is guaranteed to be a UTF-8 boundary by from_utf8.
                        buf.push_str(std::str::from_utf8(&bytes[..valid_up_to]).unwrap());
                    }
                    if e.error_len().is_some() {
                        // Invalid byte sequence: fall back to lossy conversion for the rest.
                        buf.push_str(&String::from_utf8_lossy(&bytes[valid_up_to..]));
                        pending_utf8.clear();
                    } else {
                        // Incomplete sequence at the end: keep it for the next chunk.
                        pending_utf8 = bytes[valid_up_to..].to_vec();
                    }
                }
            }

            while let Some(pos) = buf.find('\n') {
                let line = buf[..pos].to_string();
                buf = buf[pos + 1..].to_string();

                if let Some(event) = parse_cc_event_line(&line) {
                    match event.event_type.as_str() {
                        "text-delta" => {
                            if !sent_role {
                                let _ = tx
                                    .send(Ok(chunk_event(
                                        &completion_id,
                                        created,
                                        &model_id,
                                        0,
                                        ChunkDelta {
                                            role: Some("assistant".to_string()),
                                            content: None,
                                            reasoning_content: None,
                                            tool_calls: None,
                                        },
                                        None,
                                        None,
                                    )))
                                    .await;
                                sent_role = true;
                            }
                            if let Some(delta) = event.text {
                                let _ = tx
                                    .send(Ok(chunk_event(
                                        &completion_id,
                                        created,
                                        &model_id,
                                        0,
                                        ChunkDelta {
                                            role: None,
                                            content: Some(delta),
                                            reasoning_content: None,
                                            tool_calls: None,
                                        },
                                        None,
                                        None,
                                    )))
                                    .await;
                            }
                        }
                        "reasoning-delta" => {
                            if let Some(delta) = event.text {
                                let _ = tx
                                    .send(Ok(chunk_event(
                                        &completion_id,
                                        created,
                                        &model_id,
                                        0,
                                        ChunkDelta {
                                            role: None,
                                            content: None,
                                            reasoning_content: Some(delta),
                                            tool_calls: None,
                                        },
                                        None,
                                        None,
                                    )))
                                    .await;
                            }
                        }
                        "reasoning-end" => {
                            // delta already sent, nothing more
                        }
                        "tool-call" => {
                            let id = event.tool_call_id.unwrap_or_default();
                            let name = event.tool_name.unwrap_or_default();
                            let args = event
                                .input
                                .or(event.args)
                                .or(event.arguments)
                                .and_then(|v| serde_json::to_string(&v).ok())
                                .unwrap_or_default();
                            let _ = tx
                                .send(Ok(chunk_event(
                                    &completion_id,
                                    created,
                                    &model_id,
                                    0,
                                    ChunkDelta {
                                        role: None,
                                        content: None,
                                        reasoning_content: None,
                                        tool_calls: Some(vec![ToolCall {
                                            index: Some(tool_call_idx),
                                            id: Some(id),
                                            tool_type: Some("function".to_string()),
                                            function: Some(ToolCallFunction {
                                                name: Some(name),
                                                arguments: Some(args),
                                            }),
                                        }]),
                                    },
                                    None,
                                    None,
                                )))
                                .await;
                            tool_call_idx += 1;
                        }
                        "finish" => {
                            let finish_reason = map_finish_reason(event.finish_reason.as_deref());
                            let usage = event
                                .total_usage
                                .map(usage_from_cc_usage)
                                .filter(|usage| usage.total_tokens > 0);
                            finished = true;
                            // final chunk with finish_reason and usage
                            let _ = tx
                                .send(Ok(chunk_event(
                                    &completion_id,
                                    created,
                                    &model_id,
                                    0,
                                    ChunkDelta::default(),
                                    finish_reason,
                                    usage,
                                )))
                                .await;
                        }
                        "error" => {
                            let msg = event
                                .error
                                .as_ref()
                                .and_then(|e| e.get("message").and_then(|m| m.as_str()))
                                .or_else(|| event.error.as_ref().and_then(|e| e.as_str()))
                                .unwrap_or("Stream error");
                            let _ = tx.send(Ok(sse_error_event(msg))).await;
                            finished = true;
                        }
                        _ => {}
                    }
                    if finished {
                        break;
                    }
                }
            }

            if finished {
                break;
            }
        }

        // Handle remaining buffer
        if !buf.is_empty() {
            if let Some(event) = parse_cc_event_line(&buf) {
                match event.event_type.as_str() {
                    "finish" => {
                        let finish_reason = map_finish_reason(event.finish_reason.as_deref());
                        let usage = event
                            .total_usage
                            .map(usage_from_cc_usage)
                            .filter(|usage| usage.total_tokens > 0);
                        finished = true;
                        let _ = tx
                            .send(Ok(chunk_event(
                                &completion_id,
                                created,
                                &model_id,
                                0,
                                ChunkDelta::default(),
                                finish_reason,
                                usage,
                            )))
                            .await;
                    }
                    "error" => {
                        let msg = event
                            .error
                            .as_ref()
                            .and_then(|e| e.get("message").and_then(|m| m.as_str()))
                            .or_else(|| event.error.as_ref().and_then(|e| e.as_str()))
                            .unwrap_or("Stream error");
                        let _ = tx.send(Ok(sse_error_event(msg))).await;
                        finished = true;
                    }
                    _ => {}
                }
            }
        }

        if !finished {
            let _ = tx
                .send(Ok(sse_error_event("Upstream stream ended unexpectedly")))
                .await;
        }

        // OpenAI-compatible end marker
        let _ = tx
            .send(Ok(axum::response::sse::Event::default().data("[DONE]")))
            .await;
    });

    let stream = ReceiverStream::new(rx);

    Ok(Sse::new(stream).keep_alive(axum::response::sse::KeepAlive::new().text("keep-alive")))
}

fn chunk_event(
    id: &str,
    created: i64,
    model: &str,
    choice_index: usize,
    delta: ChunkDelta,
    finish_reason: Option<String>,
    usage: Option<Usage>,
) -> axum::response::sse::Event {
    let chunk = ChatCompletionChunk {
        id: id.to_string(),
        object: "chat.completion.chunk".to_string(),
        created,
        model: model.to_string(),
        choices: vec![ChunkChoice {
            index: choice_index,
            delta,
            finish_reason,
        }],
        usage,
    };
    axum::response::sse::Event::default().data(serde_json::to_string(&chunk).unwrap_or_default())
}

fn sse_error_event(message: &str) -> axum::response::sse::Event {
    let body = json!({
        "error": {
            "message": message,
            "type": "upstream_error",
        }
    });
    axum::response::sse::Event::default().data(body.to_string())
}

// We need a unified handler that picks streaming vs non-streaming.
pub async fn chat_completions_handler(
    state: State<Arc<AppState>>,
    headers: HeaderMap,
    JsonOrError(req): JsonOrError<ChatCompletionRequest>,
) -> Response {
    let stream = req.stream.unwrap_or(false);
    if stream {
        match chat_completions_stream(state, headers, JsonOrError(req)).await {
            Ok(sse) => sse.into_response(),
            Err(err) => err.into_response(),
        }
    } else {
        match chat_completions(state, headers, JsonOrError(req)).await {
            Ok(resp) => resp,
            Err(err) => err.into_response(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;

    #[test]
    fn get_api_key_accepts_bearer_case_insensitively() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer secret".parse().unwrap());
        assert_eq!(get_api_key(&headers, &None), Some("secret".to_string()));

        headers.insert(header::AUTHORIZATION, "bearer another".parse().unwrap());
        assert_eq!(get_api_key(&headers, &None), Some("another".to_string()));

        headers.insert(header::AUTHORIZATION, "Basic abc".parse().unwrap());
        assert_eq!(get_api_key(&headers, &None), None);

        headers.remove(header::AUTHORIZATION);
        assert_eq!(
            get_api_key(&headers, &Some("fallback".to_string())),
            Some("fallback".to_string())
        );
    }

    #[test]
    fn validate_request_rejects_incomplete_payloads() {
        let message = ChatMessage {
            role: "user".to_string(),
            content: Some(serde_json::json!("hello")),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: Default::default(),
        };

        let valid = ChatCompletionRequest {
            model: "test-model".to_string(),
            messages: vec![message],
            ..Default::default()
        };
        assert!(validate_request(&valid).is_ok());

        let no_model = ChatCompletionRequest {
            model: String::new(),
            messages: vec![ChatMessage {
                role: "user".to_string(),
                content: Some(serde_json::json!("hello")),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                extra: Default::default(),
            }],
            ..Default::default()
        };
        assert!(validate_request(&no_model).is_err());

        let no_messages = ChatCompletionRequest {
            model: "test-model".to_string(),
            messages: vec![],
            ..Default::default()
        };
        assert!(validate_request(&no_messages).is_err());
    }

    #[test]
    fn upstream_http_error_preserves_client_errors() {
        let err = upstream_http_error(StatusCode::UNAUTHORIZED, "bad key");
        assert_eq!(err.status, StatusCode::UNAUTHORIZED);

        let err = upstream_http_error(StatusCode::BAD_GATEWAY, "boom");
        assert_eq!(err.status, StatusCode::BAD_GATEWAY);
    }
}
