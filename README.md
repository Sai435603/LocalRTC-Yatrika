# LocalRTC Yatrika

**LocalRTC Yatrika** is a production-oriented, event-driven real-time RTC bus tracking and passenger information platform built with **Go**, **Apache Kafka (KRaft)**, **Redis**, **PostgreSQL/PostGIS**, **WebSockets**, and **React + TypeScript + Tailwind CSS**.

See [docs/architecture.md](docs/architecture.md) for the full architecture, Mermaid diagrams, Kafka topic semantics, Redis key conventions, PostGIS schema design, ETA engine rules, and data-source honesty assumptions.

---

## Architecture Highlights

- **API Server (`cmd/api`)** — Chi REST API (`/api/v1`), unauthenticated public passenger endpoints, SHA-256 device-authenticated GPS ingestion (`POST /api/v1/telemetry/positions` → Kafka), protected admin APIs, Prometheus `/metrics`, `/healthz`, `/readyz`.
- **Telemetry Worker (`cmd/worker`)** — Bounded Kafka consumer group consuming `rtc.vehicle.position.raw.v1` with at-least-once manual offset commits, idempotent `telemetry_events` ledger, out-of-order & GPS-jump guards, PostGIS historical persistence, Redis hot-state updates, deterministic ETA engine, retry/backoff + DLQ (`rtc.vehicle.position.dlq.v1`), and optional independent GTFS-RT pollers.
- **WebSocket Gateway (`cmd/websocket`)** — Dedicated fan-out server consuming scoped Redis Pub/Sub updates and delivering incremental events only to subscribed `route:{id}`, `stop:{id}`, `vehicle:{id}`, or `alerts` clients.
- **GTFS & CSV Importer (`cmd/importer`)** — Transactional static GTFS ZIP importer (`agency`, `routes`, `stops`, `calendar`, `calendar_dates`, `shapes`, `trips`, `stop_times`) plus standalone CSV importer (`routes`, `stops`, `route_stops`, `schedules`).
- **Dev GPS Simulator (`cmd/simulator`)** — Strictly opt-in development simulator tagged `source: "simulator"` so simulated vehicles are never mistaken for real RTC telemetry.
- **Frontend (`frontend/`)** — React + TypeScript + Vite + Tailwind passenger dashboard, visual route stop strip, stop arrival board, WebSocket auto-reconnect with REST snapshot recovery, and API-key-gated Admin Console.

---

## Quick Start (Docker Compose)

1. Copy environment variables (edit secrets before deploying):
   ```bash
   cp .env.example .env
   ```

2. Build and start the complete stack (PostgreSQL/PostGIS, Redis, Kafka KRaft, API, Worker, WebSocket Gateway, React Frontend):
   ```bash
   docker compose up --build
   ```

   Endpoints:
   - Passenger & Admin UI: http://localhost:3000
   - REST API: http://localhost:8080 (`/healthz`, `/readyz`, `/metrics`)
   - WebSocket Gateway: ws://localhost:8081/ws
   - Worker Health/Metrics: http://localhost:8082

3. Seed **sample development** transit data (clearly marked — not an official RTC feed), register `BUS_102`, and issue a one-time device key:
   ```bash
   chmod +x scripts/demo-seed.sh
   ./scripts/demo-seed.sh
   ```

4. Run the **optional dev GPS simulator** using the returned `device_key`:
   ```bash
   SIMULATOR_DEVICE_KEY="<your-one-time-key>" docker compose --profile simulator up simulator
   ```

---

## Local Development Commands

```bash
# Regenerate SQLC type-safe database layer (never edit internal/database/ manually)
make sqlc

# Run database migrations manually
make migrate-up

# Build all 5 Go binaries
make build

# Run unit tests (with race detector)
make test

# Run end-to-end integration test against running stack
make test-integration

# Build React frontend
make frontend-build
```

---

## API Specification

Full OpenAPI 3.1 contract: [api/openapi.yaml](api/openapi.yaml).
