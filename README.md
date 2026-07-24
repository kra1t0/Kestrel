# Kestrel
<img width="959" height="485" alt="Kestrel docker logging dashboard" src="https://github.com/user-attachments/assets/cc857ec5-3b97-417e-8067-266b29f6ba82" />

> A stateless, zero-storage Docker log viewer and container dashboard focused on real-time observability.

Kestrel is built as an ultra-lightweight, high-performance alternative to Dozzle. Designed from the ground up in **Rust** and **Axum**, it provides real-time container metrics and live logs directly from your Docker daemon with **near-zero resource overhead**.

---

## Features

- **1. Ultra-Lightweight:** Runs as a single compiled executable consuming **as little as 2 ~ 6MB RAM**. Does what dozzle does using 1GB RAM under 200MB on Firefox tabs.
- **2. Live Container Status:** Connects directly to `/var/run/docker.sock` to detect container lifecycle events instantly.
- **3. Real-Time Log Streaming:** Sub-second latency log streaming via WebSockets for `stdout` and `stderr`.

<!--* **4. Live Metrics:** Stream CPU, Memory, and Network usage alongside running containers.-->

- **4. Search:** Case-insensitive, real-time client-side text filtering.
- **5. Zero Database Footprint:** No log persistence or disk write overhead—when you close the tab, history clears. (Docker logs iteself is the DB)
- **6. Single Standalone Binary:** Frontend assets are embedded inside the executable; no extra static files needed.

---

## Quickstart

### Option 1: Use the docker image from Docker Hub (Recommended)

1. Create the following `docker-compose.yml` file

```
services:
  Kestrel:
    container_name: Kestrel
    image: leonjurgen870/kestrel:v0.1.0
    ports:
      - "127.0.0.1:3000:3000"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    environment:
      - RUST_LOG=info
    restart: unless-stopped

```

(This file is also included in the repository)

2. Run it using

```
docker compose up -d
```

---

3. Open `http://localhost:3000` in your browser.

### Option 2: Run the Pre-compiled Binary (Linux Only)

1. Download the latest release binary for your OS from the Releases page.
2. Ensure your Docker daemon is running.
3. Execute the binary:

```bash
# On Linux
chmod +x Kestrel
./Kestrel

```

4. Open `http://localhost:3000` in your browser.

---

### Option 3: Build from Source

#### Prerequisites

- [Rust Toolchain](https://www.rust-lang.org/tools/install) (1.75+)
- Docker running locally

```bash
# Clone the repository
git clone https://github.com/your-username/kestrel.git
cd kestrel

# Build and run in release mode
cargo run --release
```

---

## Architecture

```
┌─────────────────┐       WebSockets / HTTP       ┌──────────────────┐
│   Web Frontend  │ ◄───────────────────────────► │   Axum Backend   │
└─────────────────┘                               └────────┬─────────┘
                                                           │ (Bollard)
                                                           ▼
                                                  ┌──────────────────┐
                                                  │  Docker Engine   │
                                                  │  (/docker.sock)  │
                                                  └──────────────────┘
```

- **Backend:** Rust, Axum, Tokio, Bollard (Docker API Client)
- **Frontend:** Vanilla HTML5 / JavaScript / WebSockets embedded using `include_str!`

---

## Roadmap & Design Requirements

Interested in where Kestrel is heading or the underlying core philosophy? Check out my [REQUIREMENTS.md](./REQUIREMENTS.md) to see planned features like JSON log formatting, virtual log scrolling, and remote SSH agentless streaming.

---
