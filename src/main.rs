use axum::{
    Json, Router,
    extract::State,
    extract::{Path, Query},
    response::{
        Html,
        sse::{Event, Sse},
    },
    routing::get,
};
use bollard::container::LogsOptions;
use bollard::{Docker, container::ListContainersOptions};
use colored::*;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::error::Error;
use tokio_stream::StreamExt;

#[derive(Deserialize)]
struct HistParams {
    until: Option<String>,
    limit: Option<String>,
    tail: Option<String>,
}

#[derive(Serialize)]
struct LogLine {
    text: String,
    timestamp: String,
    sequence: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init();

    let docker = Docker::connect_with_local_defaults()?;

    let app = Router::new()
        .route("/", get(ui_dashboard_handler))
        .route("/containers", get(list_containers_handler))
        // FIX: Reverted path parameters to use Axum's standard colon syntax
        .route("/logs/:id", get(stream_logs_handler))
        .route("/logs/:id/historical", get(get_historical_logs_handler))
        .with_state(docker);

    let address = "127.0.0.1:3000";
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!(
        "[+] Kestrel server started successfully on {}",
        address.to_string().green()
    );
    axum::serve(listener, app).await?;
    Ok(())
}

async fn stream_logs_handler(
    Path(container_id): Path<String>,
    Query(params): Query<HistParams>,
    State(docker): State<Docker>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let limit = params.tail.unwrap_or_else(|| "100".to_string());

    let log_options = Some(LogsOptions::<String> {
        follow: true,
        stdout: true,
        stderr: true,
        timestamps: true,
        tail: limit,
        until: 0,
        ..Default::default()
    });

    let log_stream = docker.logs(&container_id, log_options);

    let mut counter: u64 = 0;

    let web_stream = log_stream.map(move |log_result| {
        match log_result {
            Ok(log_output) => {
                let (variant_name, message) = match &log_output {
                    bollard::container::LogOutput::StdOut { message } => ("stdout", message),
                    bollard::container::LogOutput::StdErr { message } => ("stderr", message),
                    bollard::container::LogOutput::Console { message } => ("console", message),
                };

                let raw_line = String::from_utf8_lossy(message).into_owned();

                if raw_line.len() > 30 {
                    let timestamp = raw_line[..30].trim().to_string();
                    let mut text = raw_line[30..].to_string();

                    if variant_name == "stderr" {
                        text = format!("[ERROR] {}", text);
                    }

                    counter += 1;

                    // Package data into structured layout
                    let line_data = serde_json::json!({
                        "text": text,
                        "timestamp": timestamp,
                        "sequence": counter
                    });
                    Ok(Event::default().data(line_data.to_string()))
                } else {
                    Ok(Event::default().data("...".to_string()))
                }
            }
            Err(e) => {
                tracing::error!("Docker log stream error: {}", e);
                Ok(Event::default().data(format!("[STREAM ERROR] {}", e)))
            }
        }
    });

    Sse::new(web_stream)
}

async fn get_historical_logs_handler(
    Path(container_id): Path<String>,
    Query(params): Query<HistParams>,
    State(docker): State<Docker>,
) -> Json<Vec<LogLine>> {
    let limit = params.limit.unwrap_or_else(|| "100".to_string());

    let until_timestamp = params
        .until
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.timestamp())
        .unwrap_or(0);

    let log_options = Some(LogsOptions::<String> {
        follow: false,
        stdout: true,
        stderr: true,
        timestamps: true,
        tail: limit,
        until: until_timestamp,
        ..Default::default()
    });

    let mut log_stream = docker.logs(&container_id, log_options);
    let mut logs = Vec::new();
    let mut counter: u64 = 0; // Tracks sequence for historical chunks

    while let Some(item) = log_stream.next().await {
        match item {
            Ok(log_output) => {
                let (variant_name, message) = match &log_output {
                    bollard::container::LogOutput::StdOut { message } => ("stdout", message),
                    bollard::container::LogOutput::StdErr { message } => ("stderr", message),
                    bollard::container::LogOutput::Console { message } => ("console", message),
                };

                let raw_line = String::from_utf8_lossy(message).into_owned();
                if raw_line.len() > 30 {
                    let timestamp = raw_line[..30].trim().to_string();
                    let mut text = raw_line[30..].to_string();

                    if variant_name == "stderr" {
                        text = format!("[ERROR] {}", text);
                    }

                    counter += 1;

                    // FIX: Populate all structural fields to satisfy the compiler
                    logs.push(LogLine {
                        text,
                        timestamp,
                        sequence: counter,
                    });
                }
            }
            Err(e) => {
                tracing::error!("Historical log fetch error: {}", e);
                break;
            }
        }
    }

    Json(logs)
}

async fn list_containers_handler(
    State(docker): State<Docker>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let options = Some(ListContainersOptions::<String> {
        all: true,
        ..Default::default()
    });

    let containers = docker
        .list_containers(options)
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let mut list = vec![];
    for c in containers {
        let name = c
            .names
            .and_then(|n| n.first().cloned())
            .unwrap_or_else(|| "Unknown".to_string());
        let id = c.id.unwrap_or_default();
        let state = c.state.unwrap_or_default();

        list.push(serde_json::json!({
            "id": id,
            "name": name.replace("/", ""),
            "state": state
        }));
    }

    Ok(Json(serde_json::json!(list)))
}

async fn ui_dashboard_handler() -> Html<&'static str> {
    let html_content = include_str!("index.html");
    Html(html_content)
}
