# CloudForge ☁️🛠️ (Self-Hosted Developer Deployment Platform)

CloudForge is a self-hosted developer deployment platform inspired by Vercel and Railway. It automates Docker image compilation, processes container deployments, maintains environment secrets databases, streams live WebSocket build logs, and supports one-click rollbacks.

It is built as an elite **SDE portfolio showcase project** demonstrating advanced distributed systems integration, real-time logging architectures, and infrastructure metrics instrumentation.

---

## 🏗️ Architecture Design

```
             ┌────────────────────────────────────────────────────────┐
             │                 React Frontend Console (Port 3000)      │
             └───────────────────▲─────────────────┬──────────────────┘
                 WebSockets      │                 │ HTTP Post
                 (Real-time Logs)│                 ▼
             ┌───────────────────┴─────────────────┴──────────────────┐
             │                  Go Orchestrator Backend (Port 8085)   │
             └──────┬──────────────────────┬───────────────┬──────────┘
                    │                      │               │
     Write metrics  │        Read/Write    │               │ Produce build logs
     to Prometheus  ▼        deploy states ▼               ▼
             ┌──────────────┐      ┌───────────────┐     ┌────────────┐
             │  Prometheus  │      │  PostgreSQL   │     │   Apache   │
             │  (Port 9090) │      │  (Port 5433)  │     │   Kafka    │
             └──────┬───────┘      └───────────────┘     └─────┬──────┘
                    │                                          │
     Visualize      │                                          │ Consume logs
     dashboards     ▼                                          ▼
             ┌──────────────┐                            ┌────────────┐
             │   Grafana    │                            │ Go Log     │
             │  (Port 3001) │                            │ Consumer   │
             └──────────────┘                            └────────────┘
```

1. **Go Deployment Orchestrator**: Manages project registries, secrets injection, WebSocket connections, and deployment build pipelines. Runs inside a multi-stage Docker Alpine container.
2. **PostgreSQL & Redis DB Cluster**: Postgres logs historical deployment records, versions, and encrypted secrets. Redis tracks state locks and pub/sub alerts.
3. **Kafka Logs Engine**: Decouples heavy Docker logs streaming from the active HTTP request loops. Build events are produced to Kafka topics and consumed asynchronously by WebSocket connections.
4. **Prometheus & Grafana Observability**: The Go orchestrator exposes metric counters and gauges at `/metrics` (e.g. active pods count, total compiles, CPU utilization). Prometheus scrapes these endpoints, and Grafana visualizes them on port `3001`.

---

## 🛠️ Technology Stack

- **Backend**: Go 1.20 (Standard http, Gorilla Websockets, Postgres `pq` driver, Go-Redis `v9`, Segmentio `kafka-go`, Prometheus client)
- **Frontend**: React 18, Vite 5, TypeScript, Lucide Icons, Recharts AreaCharts, custom Vanilla CSS styles
- **Infrastructure**: Docker Engine APIs, RabbitMQ/Kafka brokers, PostgreSQL, Prometheus, Grafana

---

## ⚡ Setup & Run Instructions

Ensure **Docker Desktop** is running.

### Step 1: Start Infrastructure & Go Backend
From the root folder, launch all services in detached mode:
```bash
docker-compose up --build -d
```
This builds the **Go orchestrator backend** container and provisions Postgres, Redis, Kafka, Prometheus, and Grafana on the following non-conflicting host ports:
* **Go Backend**: `http://localhost:8085`
* **PostgreSQL**: `localhost:5433`
* **Redis**: `localhost:6380`
* **Kafka**: `localhost:9093`
* **Prometheus**: `http://localhost:9090`
* **Grafana**: `http://localhost:3001` (Creds: `admin` / `admin`)

### Step 2: Start React Frontend
In a new shell, navigate to the `frontend` folder and boot the Vite server:
```bash
cd frontend
# Make sure packages are installed, then run
npm run dev
```
Open [http://localhost:3000](http://localhost:3000) in your browser.

---

## 🧠 SDE Implementation Highlights

- **Defensive Engineering & Failover**: If PostgreSQL, Redis, or Apache Kafka are unreachable on startup, the Go backend falls back to in-memory arrays and channel loops without crashing, guaranteeing absolute application uptime.
- **Port Conflict Management**: Services are configured on custom secondary ports (Postgres `5433`, Redis `6380`, Kafka `9093`) to prevent conflicts with active local database instances from previous projects.
- **Multi-Stage Compilation**: Dockerfile implements static compilation (`CGO_ENABLED=0`) to output a production Alpine container of `< 15MB` size.

<!-- Refactored logging triggers for structured telemetry and observability endpoints -->
