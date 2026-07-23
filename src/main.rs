use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{
        Html,
        sse::{Event, Sse},
    },
    routing::get,
};
use bollard::container::LogsOptions;
use bollard::{Docker, container::ListContainersOptions};
use colored::*;
use serde::Deserialize;
use std::error::Error;
use std::{convert::Infallible, vec};
use tokio_stream::StreamExt;

#[derive(Deserialize)]
struct HistoryParams {
    since: i64,
    until: i64,
    limit: usize,
}
//Sevaral changes and an architectural change done due to the issue of not loading the whole logs
// with the previous versions of the code. Basically now uses a sliding window technique to scroll through the logs.
// when the user scrolls, the boundries get pushed around to load the next batch of logs. ( frontend part )

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    //Init logs for server activity in console
    tracing_subscriber::fmt::init();

    let docker_client = Docker::connect_with_local_defaults()?;

    //route to map the HTTP Get "/logs" route
    let app = Router::new()
        .route("/", get(ui_dashboard_handler))
        .route("/logs/:id", get(stream_logs_handler))
        .route("/containers", get(list_containers_handler))
        .route(
            "/containers/:id/logs/historical",
            get(historical_logs_handler),
        )
        .route("/containers/:id/status", get(container_status_handler))
        .with_state(docker_client);

    //Server to localhost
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
    State(docker): State<Docker>,
    Path(container_id): Path<String>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    //setup logstream options
    let log_options = Some(LogsOptions::<String> {
        follow: true,
        stdout: true,
        stderr: true,
        timestamps: true,
        tail: "30".to_string(),
        ..Default::default()
    });

    //captures the raw Docker stream
    let log_stream = docker.logs(&container_id, log_options);

    //Raw docker bytes stream to Auxm web events
    let web_stream = log_stream.map(|log_result| match log_result {
        Ok(bollard::container::LogOutput::StdOut { message }) => {
            let text = String::from_utf8_lossy(&message).into_owned();
            Ok(Event::default().data(text))
        }
        Ok(bollard::container::LogOutput::StdErr { message }) => {
            let text = format!("[ERROR] {}", String::from_utf8_lossy(&message).into_owned());
            Ok(Event::default().data(text))
        }
        _ => Ok(Event::default().data("...")),
    });

    Sse::new(web_stream)
}

async fn historical_logs_handler(
    State(docker): State<Docker>,
    Path(container_id): Path<String>,
    Query(params): Query<HistoryParams>,
) -> Json<serde_json::Value> {
    println!(
        "[history] request container={} since={} until={} limit={}",
        container_id, params.since, params.until, params.limit
    );

    // deliberately using `since` + `until` together here rather than just
    // `until` + `tail`. ( The sliding window technique that was mentioned earlier )
    // The tail-only form makes dockerd seek backward from
    // the end of the CURRENT log segment file, and that seek does not cross
    // into older rotated segments, it just quietly stops and returns
    // whatever it found in the active segment. Giving it an explicit `since`
    // turns this into a bounded range scan instead, which walks forward
    // through however many rotated segments the range actually spans.
    // `tail` (via `limit`) stays on as a safety cap in case the range turns
    // out to be a lot chattier than expected.
    let log_options = Some(LogsOptions::<String> {
        follow: false,
        stdout: true,
        stderr: true,
        timestamps: true,
        since: params.since,
        until: params.until,
        // Deliberately NOT setting tail here. `tail` means "seek backward
        // from the end of the log," and dockerd appears to run that seek
        // whenever tail is present at all... regardless of since/until...
        // and that seek does not cross into older rotated log segment
        // files. Confirmed by curling the daemon directly with only
        // since/until ( no tail ) and getting full results back, vs. this
        // handler with tail set returning nothing past the active segment.
        // We bound the response size ourselves below instead of asking
        // Docker to do it via tail.
        tail: "all".to_string(),
        ..Default::default()
    });

    let mut log_stream = docker.logs(&container_id, log_options);
    let mut logs_batch = vec![];
    // Previously any Err(...) from the stream fell into a `_ => {}` arm and
    // was silently discarded. That means if bollard/dockerd hit a real read
    // error partway through a bad log segment, a truncated file, whatever,
    // we'd quietly return however many lines we'd read so far as if it were
    // a complete, successful response -- no error, no signal, nothing. If
    // that's happening consistently at the same point in the log, it would
    // look exactly like "stuck, can't go back further" from the frontend,
    // with no clue why. Capturing and logging these now instead of eating them.
    let mut stream_errors: Vec<String> = vec![];

    while let Some(log_result) = log_stream.next().await {
        match log_result {
            Ok(bollard::container::LogOutput::StdOut { message }) => {
                let text = String::from_utf8_lossy(&message).into_owned();
                logs_batch.push(text);
            }
            Ok(bollard::container::LogOutput::StdErr { message }) => {
                let text = String::from_utf8_lossy(&message).into_owned();
                logs_batch.push(text);
            }
            Ok(bollard::container::LogOutput::Console { message }) => {
                let text = String::from_utf8_lossy(&message).into_owned();
                logs_batch.push(text);
            }
            Ok(_) => {}
            Err(e) => {
                stream_errors.push(e.to_string());
            }
        }
    }

    let total_in_range = logs_batch.len();
    let was_capped = total_in_range > params.limit;
    if was_capped {
        //keep the most recent `limi` lines in this range
        // which is closest to `until`, that's the end nearest to what's already
        // loaded, so it stitches into the exisiting window without a gap...
        let excess = total_in_range - params.limit;
        logs_batch.drain(0..excess);
    }

    //some debugging to identify the issue
    println!(
        "[history] result  container={} since={} until={} -> {} lines (of {} in range{}){}",
        container_id,
        params.since,
        params.until,
        logs_batch.len(),
        total_in_range,
        if was_capped { ", capped" } else { "" },
        if stream_errors.is_empty() {
            String::new()
        } else {
            format!(
                "  !! {} STREAM ERROR(S), first: {}",
                stream_errors.len(),
                stream_errors[0]
            )
        }
    );

    if let (Some(first), Some(last)) = (logs_batch.first(), logs_batch.last()) {
        println!("[history]   first_line={}", truncate_for_log(first));
        println!("[history]   last_line ={}", truncate_for_log(last));
    }

    Json(serde_json::json!(logs_batch))
}

fn truncate_for_log(s: &str) -> String {
    let mut result: String = s.chars().take(120).collect();
    if s.chars().count() > 120 {
        result.push_str("...");
    }
    result
}

async fn list_containers_handler(
    State(docker): State<Docker>,
) -> (StatusCode, Json<serde_json::Value>) {
    let containers = match docker.list_containers::<String>(None).await {
        Ok(list) => list,
        Err(e) => {
            //previously this was a bare .unwrap(), Docker container restarts / permission issues,
            // temporary unavailablities would take the whole server down, not just this request.
            // Returning proper requests instead.

            println!("[containers] failed to list containers: {}", e);
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "docker_unreachable",
                    "message": e.to_string(),
                })),
            );
        }
    };

    let mut list = vec![];
    for c in containers {
        let name = c
            .names
            .and_then(|n| n.first().cloned())
            .unwrap_or_else(|| "Unknown".to_string());
        let id = c.id.unwrap_or_default();
        let state = c.state.unwrap_or_default();

        //for the docker compose projects.

        let project = c
            .labels
            .as_ref()
            .and_then(|labels| labels.get("com.docker.compose.project"))
            .cloned();

        list.push(serde_json::json!({
            "id" : id,
            "name": name.replace("/", ""),
            "state": state,
            "project": project,
        }));
    }

    (StatusCode::OK, Json(serde_json::json!(list)))
}

//used by the frontend to check whether the currently selected container is
// still running / exists or has disappeared from a docker compose down && up
// which recreates the container under a new ID even though the name stays the same.
// Deliberately built on list_containers (all = true) rather than inspect_container,
// same field-access pattern as list_containers_handler function above, which is already known to
// compile and work in this env.
async fn container_status_handler(
    State(docker): State<Docker>,
    Path(container_id): Path<String>,
) -> (StatusCode, Json<serde_json::Value>) {
    let list_options = Some(ListContainersOptions::<String> {
        all: true,
        ..Default::default()
    });

    let containers = match docker.list_containers(list_options).await {
        Ok(list) => list,
        Err(e) => {
            println!("[status] failed to list containers: {}", e);
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "id": container_id,
                    "exists": false,
                    "error": "docker_unreachable",
                })),
            );
        }
    };

    let found = containers
        .into_iter()
        .find(|c| c.id.as_deref() == Some(container_id.as_str()));

    let body = match found {
        Some(c) => {
            let name = c
                .names
                .and_then(|n| n.first().cloned())
                .unwrap_or_else(|| "Unknown".to_string())
                .replace("/", "");
            let state = c.state.unwrap_or_default();
            serde_json::json!({
                "id": container_id,
                "exists": true,
                "state": state,
                "name": name,
            })
        }
        None => serde_json::json!({
            "id": container_id,
            "exists": false,
        }),
    };

    (StatusCode::OK, Json(body))
}

async fn ui_dashboard_handler() -> Html<&'static str> {
    let html_content = include_str!("index.html");
    Html(html_content)
}
