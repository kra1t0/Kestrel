use bollard::container::ListContainersOptions; // for docker containers
// use bollard::{Docker, container};
use bollard::Docker;
use std::error::Error;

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

    println!("\n--- Active Containers ---");

    if containers.is_empty() {
        println!("{}", "[-] No containers are currently running".red());
    } else {
        for container in containers {
            //containers have multiple names, fetch the first one or default name
            let name = container
                .names
                .and_then(|n| n.first().cloned())
                .unwrap_or_else(|| "Unknown".to_string());

            let id = container.id.unwrap_or_else(|| "Unknown ID".to_string());
            let state = container
                .state
                .unwrap_or_else(|| "Unknown State".to_string());

            println!("Name: {} | ID: {} | State: {}", name, id, state);
        }
    }
    println!("-------------------------\n");
    Ok(())
}
