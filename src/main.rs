use axum::{
    Json, Router,
    extract::{Path, State},
    response::{
        Html,
        sse::{Event, Sse},
    },
    routing::get,
};
use bollard::Docker;
use bollard::container::LogsOptions;
use colored::*;
use std::convert::Infallible;
use std::error::Error;
use tokio_stream::StreamExt;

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

async fn list_containers_handler(State(docker): State<Docker>) -> Json<serde_json::Value> {
    let containers = docker.list_containers::<String>(None).await.unwrap();

    let mut list = vec![];
    for c in containers {
        let name = c
            .names
            .and_then(|n| n.first().cloned())
            .unwrap_or_else(|| "Unknown".to_string());
        let id = c.id.unwrap_or_default();
        let state = c.state.unwrap_or_default();

        list.push(serde_json::json!({
            "id":id,
            "name":name.replace("/", ""),
            "state":state
        }));
    }

    Json(serde_json::json!(list))
}

async fn ui_dashboard_handler() -> Html<&'static str> {
    let html_content = include_str!("index.html");
    Html(html_content)
}
