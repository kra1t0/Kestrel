use axum::{
    Router,
    response::sse::{Event, Sse},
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

    //route to map the HTTP Get "/logs" route
    let app = Router::new().route("/logs", get(stream_logs_handler));

    //Server to localhost
    let address = "127.0.0.1:3000";
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!(
        "[+] Kestrel server started successfully on {}",
        address.to_string().green()
    );
    println!(
        "{}",
        "[=] Test live stream using `curl -N http://127.0.0.1:3000/logs` ".green()
    );

    axum::serve(listener, app).await?;
    Ok(())
}

async fn stream_logs_handler() -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    //connect to local docker
    let docker = Docker::connect_with_local_defaults().unwrap();

    //get the first container
    let containers = docker.list_containers::<String>(None).await.unwrap();
    let container_id = match containers.first() {
        Some(c) => c.id.clone().unwrap_or_default(),
        None => "No-container-found".to_string(),
    };

    //setup logstream options
    let log_options = Some(LogsOptions::<String> {
        follow: true,
        stdout: true,
        stderr: true,
        tail: "10".to_string(),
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
            let text = String::from_utf8_lossy(&message).into_owned();
            Ok(Event::default().data(text))
        }
        _ => Ok(Event::default().data("...")),
    });

    Sse::new(web_stream)
}
