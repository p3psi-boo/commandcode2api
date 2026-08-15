mod convert;
mod proxy;
mod types;

use std::{env, net::SocketAddr, sync::Arc};

use axum::{
    extract::State,
    routing::{get, post},
    Router,
};
use proxy::{chat_completions_handler, load_models_json, AppState};
use reqwest::Client;
use tower_http::cors::CorsLayer;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "commandcode2api=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let api_base = env::var("COMMANDCODE_API_BASE")
        .unwrap_or_else(|_| "https://api.commandcode.ai".to_string());
    let default_api_key = env::var("COMMANDCODE_API_KEY").ok();
    let port: u16 = match env::var("PORT") {
        Ok(value) => match value.parse() {
            Ok(port) => port,
            Err(_) => {
                tracing::warn!("Invalid PORT {:?}, using default 3000", value);
                3000
            }
        },
        Err(_) => 3000,
    };
    let host: String = env::var("HOST").unwrap_or_else(|_| "0.0.0.0".to_string());

    let client = Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(300))
        .pool_idle_timeout(std::time::Duration::from_secs(30))
        .pool_max_idle_per_host(10)
        .tcp_keepalive(std::time::Duration::from_secs(60))
        .build()
        .unwrap_or_else(|e| {
            tracing::error!("Failed to build reqwest client: {}", e);
            std::process::exit(1);
        });

    let models_json = load_models_json(&client).await;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let models = models_json
        .models
        .iter()
        .map(|m| types::ModelInfo {
            id: m.id.clone(),
            object: "model".to_string(),
            created: now,
            owned_by: m.vendor_label.clone().unwrap_or_else(|| m.provider.clone()),
        })
        .collect();

    let state = Arc::new(AppState {
        client,
        api_base,
        default_api_key,
        models,
    });

    let app = Router::new()
        .route("/v1/chat/completions", post(chat_completions_handler))
        .route("/v1/models", get(list_models))
        .route("/health", get(health))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr: SocketAddr = format!("{}:{}", host, port).parse().unwrap_or_else(|e| {
        tracing::error!("Invalid HOST or PORT ({}:{}): {}", host, port, e);
        std::process::exit(1);
    });
    tracing::info!("Listening on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap_or_else(|e| {
            tracing::error!("Failed to bind {}: {}", addr, e);
            std::process::exit(1);
        });

    if let Err(e) = axum::serve(listener, app).await {
        tracing::error!("Server error: {}", e);
        std::process::exit(1);
    }
}

async fn health() -> &'static str {
    "ok"
}

async fn list_models(State(state): State<Arc<AppState>>) -> axum::Json<types::ModelList> {
    axum::Json(types::ModelList {
        object: "list".to_string(),
        data: state.models.clone(),
    })
}
