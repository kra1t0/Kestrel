# Kestrel
Kestrel is a stateless, zero-storage Docker log viewer focused on real-time observability, an alternative to Dozzle. Designed to be more lightweight and better feature rich version. 

## Requirements
### 1.1 Core Philosophy & Constraints
- Zero Database Footprint : No logs on disk, should only be developed as a live viewer, when a user closes the tab, the history dissapears, This should keep disk input output rate at zero and RAM predictable.
- Single binary Development : The entire app should compile into single executable file. ( Rust backend + compiled frontend assets and any related file )
- Resources : Planning to keep the RAM usage under 
  - Idle RAM - < 15MB
  - Active streaming RAM < 50MB

### 1.2 Minimum Viable Product ( MVP ) Scope
- Local Docker Socket Integration : Read `/var/run/docker.sock` to fetch the list of running containers and detect container states upon shutdown and recreation. 
- Real Time Streaming : Stream stdout / stderr logs from a selected container with sub-second latency..
- Basic Search and Filtering Option : Case insensitive text filtering in the UI
- Virtual Scroll Log Window : The frontend UI must be capable of handling 50000+ lines of log entries without lagging the browser window. ( Should use a loading unloading technique to only show a limited number of log entries to prevent browser crashing )

### 1.3 Goot to have features.
- Interactive JSON parsing : Auto formatting valid JSON entries. 
- Live Metrics Sparklines : Stream Container CPU and Memory Percentage directly alongside the logs. or above. 
- Stateless Alerting: A background task in Rust that scans log chunks for user - defined regex patterns ( ERROR ) and sends a POST requirest to Discord or Slack Webhooks. Maybe introducing an option to send messages to custom applications.
- Agentless Multi - Host connection : Ability to pass an SSH connection string so Kestrel can stream logs from remote servers without installation of anything.
