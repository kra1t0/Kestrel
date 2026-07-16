use bollard::container::{ListContainersOptions, LogsOptions}; // for docker containers
// use bollard::{Docker, container};
use bollard::Docker;
use std::error::Error;
use tokio_stream::StreamExt;

use colored::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init(); // init the logging tracker
    println!("{}", "[*] Kestrel Engine Started.. ".green());

    //connecting to docker socket
    let docker = Docker::connect_with_local_defaults()?;

    println!("{}", "[+] Connected to Docker Socket".green());

    //query to fetch all running containers
    let options: Option<ListContainersOptions<String>> = None;

    //awaitin response to get the container list
    let containers = docker.list_containers(options).await?;

    //extract the first running container.
    let target_container = match containers.first() {
        Some(c) => c,
        None => {
            println!("{}", "[-] No running containers found.".red());
            return Ok(());
        }
    };

    //extract the ID and Name of the container
    let container_id = target_container.id.as_deref().unwrap_or("unknown");
    let container_name = target_container
        .names
        .as_ref()
        .and_then(|n| n.first().map(|s| s.as_str()))
        .unwrap_or("unknown");

    println!(
        "[+] Connected. Streaming logs for {} [{:.12}]",
        container_name, container_id
    );
    println!("--- Continuous Log Stream Start ---- \n");

    //Get the 5 line tail for the stdout + stderr
    let log_options = Some(LogsOptions::<String> {
        follow: true,
        stdout: true,
        stderr: true,
        tail: "5".to_string(),
        ..Default::default()
    });

    //invoke the logs API endpoint, returns the Async Stream
    let mut log_stream = docker.logs(container_id, log_options);

    //loop to wait for the next chunk of data from the socket.
    while let Some(log_result) = log_stream.next().await {
        match log_result {
            Ok(log_output) => {
                match log_output {
                    // bollard::container::LogOutput::StdOut(bytes) => {
                    //     let text = String::from_utf8_lossy(&bytes);
                    //     print!("[STDOUT] {}", text);
                    // }
                    bollard::container::LogOutput::StdOut { message } => {
                        let text = String::from_utf8_lossy(&message);
                        println!("[STDOUT] {}", text);
                    }

                    bollard::container::LogOutput::StdErr { message } => {
                        let text = String::from_utf8_lossy(&message);
                        print!("[STDERR] {}", text);
                    }
                    _ => {} //forget about the others and ignore
                }
            }
            Err(e) => {
                eprintln!("Error reading logs : {}", e)
            }
        }
    }
    println!("{}", "\n [-] Stream Closed".red());
    Ok(())
}
