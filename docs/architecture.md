# LocalRTC Yatrika — System Architecture & Design

## 1. Overview

**LocalRTC Yatrika** is a production-oriented, event-driven real-time RTC (Road Transport Corporation) bus tracking and passenger information platform.

### Goals
- Provide reliable, unauthenticated public access to route info, stop schedules, live bus locations, derived route availability, service alerts, and arrival predictions.
- Decouple high-volume GPS telemetry ingestion from downstream storage, state caching, ETA computation, and fan-out using **Apache Kafka (KRaft)**.
- Maintain low-latency hot state and pub/sub fan-out in **Redis** while keeping **PostgreSQL + PostGIS** as the durable source of truth.
- Support multiple transit data sources honestly — never fabricating official RTC feeds or passing simulated telemetry off as live production data.

### Reference Architecture: OneBusAway Maglev

We studied [OneBusAway/maglev](https://github.com/OneBusAway/maglev) and adapted its strongest engineering patterns:

| Pattern from Maglev | How LocalRTC Yatrika Adapts It |
|---|---|
| Clean `cmd/` + `internal/` Go layout | Five focused binaries: `api`, `worker`, `websocket`, `importer`, `simulator` sharing `internal/` packages. |
| `sqlc`-first database access (no ORM) | All PostgreSQL/PostGIS queries live in `db/queries/*.sql`; generated code in `internal/database/` is never hand-edited. |
| Static GTFS ZIP ingestion | Modular transactional importer (`internal/gtfs/`) covering `agency`, `routes`, `stops`, `trips`, `stop_times`, `calendar`, `calendar_dates`, `shapes`. |
| Independent GTFS-RT feed polling | `internal/gtfs/rt_poller.go` runs each configured feed in its own goroutine with independent headers, polling interval, and exponential backoff. |
| Unauthenticated `/healthz` + `/readyz` | Public health probes designed for Docker/orchestrator checks without API keys. |
| Key differences from Maglev | Uses **PostgreSQL/PostGIS** instead of SQLite, **Kafka** ingestion boundary, **Redis** live state + Pub/Sub, a dedicated **WebSocket gateway**, device-authenticated GPS ingestion, and a deterministic **ETA engine**. |

---

## 2. High-Level Architecture

```mermaid
flowchart LR
    GPS["GPS Devices / Dev Simulator"] -->|"POST /api/v1/telemetry/positions (X-Device-Key)"| API["API Server (Chi)"]
    RT["Optional GTFS-RT Feeds"] -->|"Independent Poll"| POLLER["GTFS-RT Poller (Worker)"]
    GTFS["GTFS ZIP / CSV Files"] -->|"Admin API / Importer CLI"| IMP["GTFS/CSV Importer"]

    IMP --> PG[("PostgreSQL + PostGIS")]
    API -->|"Read Routes, Stops, History"| PG
    API -->|"Read Hot State & ETAs"| REDIS[("Redis")]
    API -->|"Publish raw.v1 (key=vehicle_id)"| KAFKA["Apache Kafka (KRaft)"]
    POLLER -->|"Publish raw.v1"| KAFKA

    KAFKA -->|"Consume raw.v1"| WORKER["Telemetry Worker"]
    WORKER -->|"Retry / Bad Events -> dlq.v1"| KAFKA
    WORKER -->|"Persist telemetry_events, vehicle_positions, ETAs"| PG
    WORKER -->|"Update latest state & ETAs (TTL)"| REDIS
    WORKER -->|"Publish processed.v1 & arrivals.v1"| KAFKA
    WORKER -->|"PUBLISH live updates"| REDIS

    REDIS -->|"SUBSCRIBE live channels"| WS["WebSocket Gateway"]
    WS -->|"Scoped incremental events"| FE["React Passenger & Admin UI"]
    FE -->|"REST snapshots & admin ops"| API
```

---

## 3. Telemetry Event Flow

```mermaid
sequenceDiagram
    participant Dev as GPS Device / Simulator
    participant API as API Server
    participant K as Kafka
    participant W as Telemetry Worker
    participant PG as PostgreSQL/PostGIS
    participant R as Redis
    participant WS as WebSocket Gateway
    participant P as Passenger Browser

    P->>API: GET /api/v1/routes/RTC_25/vehicles (REST snapshot)
    API->>R: Read latest vehicle positions
    API-->>P: Snapshot + data freshness
    P->>WS: Subscribe {type: "route", id: "RTC_25"}

    Dev->>API: POST /api/v1/telemetry/positions
    API->>API: Auth device key (SHA-256 hash), validate schema & timestamp
    API->>K: Produce to rtc.vehicle.position.raw.v1 (key=vehicle_id)
    API-->>Dev: 202 Accepted {event_id}

    K->>W: Deliver raw.v1 message
    W->>W: Re-validate, check GPS jumps & unreasonable speed
    W->>PG: Insert telemetry_events (idempotent ON CONFLICT DO NOTHING)
    alt Duplicate event_id
        W->>K: Commit offset & skip
    else Out-of-order (older than latest recorded_at)
        W->>PG: Insert historical vehicle_positions (do NOT overwrite Redis latest)
        W->>K: Commit offset
    else New latest position
        W->>PG: Insert vehicle_positions & upsert vehicle state
        W->>R: SET vehicle:{id}:latest (TTL), SADD route:{id}:vehicles
        W->>W: Compute ETA predictions (deterministic engine)
        W->>PG: Upsert arrival_predictions
        W->>R: SET stop:{id}:arrivals (TTL) & PUBLISH updates
        W->>K: Produce processed.v1 & arrivals.v1
        W->>K: Commit offset
    end

    R-->>WS: Pub/Sub message (route:RTC_25, stop:STOP_101, vehicle:BUS_102)
    WS-->>P: JSON event (only to matching subscribers)
```

---

## 4. Apache Kafka Topics & Semantics

All topics use versioned names (`.v1`). Partition key for vehicle telemetry is `vehicle_id` so every event from the same bus lands on the same partition and preserves per-vehicle ordering.

| Topic | Key | Producer | Consumer | Purpose |
|---|---|---|---|---|
| `rtc.vehicle.position.raw.v1` | `vehicle_id` | API Server, GTFS-RT Poller | Telemetry Worker | Durable ingestion boundary for validated incoming GPS telemetry. |
| `rtc.vehicle.position.processed.v1` | `vehicle_id` | Telemetry Worker | Downstream analytics / audit consumers | Enriched, deduplicated, route-matched telemetry events. |
| `rtc.vehicle.position.dlq.v1` | `vehicle_id` or `event_id` | Telemetry Worker | Ops / replay tooling | Malformed payloads or events exceeding max retry attempts, with failure reason and attempt metadata. |
| `rtc.vehicle.arrivals.v1` | `stop_id` | Telemetry Worker | Downstream notification consumers | Updated arrival predictions computed from live telemetry. |
| `rtc.service.alerts.v1` | `alert_id` | API Server (Admin), GTFS-RT Poller | WebSocket / Worker alert broadcasters | Created, updated, or expired service alerts. |

### Reliability Model
- **Delivery guarantee:** At-least-once processing with **idempotent consumers**. Kafka offsets are committed only after durable handling (DB + Redis write, or successful DLQ publish).
- **Idempotency:** `telemetry_events.event_id` has a unique primary/unique constraint; duplicate deliveries hit `ON CONFLICT (event_id) DO NOTHING` and are safely acknowledged.
- **Out-of-order protection:** The worker compares `recorded_at` against the vehicle's current latest timestamp in Redis/PostgreSQL. Older events are preserved in `vehicle_positions` history without overwriting latest live state.
- **Retry & DLQ:** Transient DB/Redis errors retry with bounded exponential backoff (`max_retries`). Poison messages (invalid JSON, schema failure, exhausted retries) are wrapped in a `DLQEnvelope` and published to `rtc.vehicle.position.dlq.v1`.
- **Consumer groups:** `yatrika-telemetry-worker-v1` (scalable across partitions).

---

## 5. Redis Live State & Pub/Sub

Redis is a **hot read cache and transient fan-out bus**, never the permanent source of truth. PostgreSQL/PostGIS remains durable.

### Key Convention

| Key Pattern | Type | TTL | Content |
|---|---|---|---|
| `vehicle:{vehicle_id}:latest` | String (JSON) | `15m` (configurable) | Latest position, speed, heading, route/trip, `recorded_at`, `received_at`, `status`, `source`, `gps_anomaly`. |
| `route:{route_id}:vehicles` | Set | `30m` | Set of `vehicle_id` members recently reporting on `route_id`. Readers filter out expired/stale entries. |
| `stop:{stop_id}:arrivals` | String (JSON array) | `5m` | Cached live arrival predictions sorted by `eta_seconds`. |
| `ratelimit:{bucket}:{client}` | String (counter) | Window | Fixed-window rate limiter state (optional; API also has in-memory token bucket fallback). |

### Pub/Sub Channels

| Channel | Payload Event |
|---|---|
| `yatrika:live:route:{route_id}` | `vehicle_position_updated`, `arrival_predictions_updated`, `service_alert_updated` |
| `yatrika:live:stop:{stop_id}` | `arrival_predictions_updated`, `vehicle_position_updated` |
| `yatrika:live:vehicle:{vehicle_id}` | `vehicle_position_updated`, `arrival_predictions_updated` |
| `yatrika:live:alerts` | `service_alert_updated` |

### Pub/Sub Delivery Limitations
Redis Pub/Sub is **at-most-once and ephemeral**: messages published while a WebSocket client or gateway instance is disconnected are dropped. To guarantee consistency:
1. Clients fetch a **REST snapshot** immediately on initial load and after every reconnect.
2. WebSocket events are strictly **incremental updates** layered on top of snapshots.
3. Each position and prediction carries `updated_at` / `recorded_at` timestamps so clients ignore stale updates.

---

## 6. Database Schema (PostgreSQL + PostGIS)

All spatial columns use **SRID 4326 (WGS 84)** with **GiST** indexes. Queries live in `db/queries/` and are compiled by `sqlc` into `internal/database/`.

Core tables (15 required entities + GTFS calendar tables):
1. `agencies` — Transit agency metadata (`agency_id`, name, URL, timezone).
2. `routes` — Routes (`route_id`, `agency_id`, `route_short_name`, `route_long_name`, `origin`, `destination`, `route_type`, `color`, `is_active`).
3. `stops` — Stops (`stop_id`, `stop_code`, `stop_name`, `location geography(Point, 4326)`, `lat`, `lon`, `zone_id`).
4. `calendar` — GTFS weekly service patterns (`service_id`, Mon–Sun flags, `start_date`, `end_date`).
5. `calendar_dates` — GTFS service exceptions (`service_id`, `date`, `exception_type`).
6. `shapes` — Route shape geometry (`shape_id`, `geom geometry(LineString, 4326)`, point list metadata).
7. `shape_points` — Individual ordered shape points for exact linear referencing and progress math.
8. `trips` — Scheduled trips (`trip_id`, `route_id`, `service_id`, `direction_id`, `trip_headsign`, `shape_id`).
9. `stop_times` — Ordered scheduled arrival/departure times per trip (`trip_id`, `stop_id`, `stop_sequence`, `arrival_time_sec`, `departure_time_sec`, `shape_dist_traveled`).
10. `route_stops` — Canonical ordered stop sequence per `(route_id, direction_id)` for fast route detail views and ETA calculation.
11. `vehicles` — Registered buses (`vehicle_id`, `fleet_number`, `registration_no`, `agency_id`, `is_active`).
12. `vehicle_assignments` — Active/historical vehicle-to-route/trip assignments (`vehicle_id`, `route_id`, `trip_id`, `direction_id`, `assigned_at`, `unassigned_at`, `is_active`).
13. `telemetry_events` — Idempotency ledger & ingestion audit (`event_id` PK, `vehicle_id`, `route_id`, `trip_id`, `recorded_at`, `received_at`, `source`, `status`, `payload`).
14. `vehicle_positions` — Durable historical GPS telemetry (`id`, `event_id` FK/unique, `vehicle_id`, `route_id`, `trip_id`, `location geography(Point, 4326)`, `latitude`, `longitude`, `speed_mps`, `heading`, `recorded_at`, `received_at`, `is_anomaly`, `anomaly_reason`, `source`).
15. `arrival_predictions` — Latest persisted ETA predictions (`stop_id`, `vehicle_id`, `route_id`, `trip_id`, `eta_seconds`, `distance_meters`, `confidence`, `source`, `updated_at`).
16. `service_alerts` — Active/scheduled service disruptions (`alert_id`, `route_id`, `stop_id`, `severity`, `header`, `description`, `starts_at`, `ends_at`, `is_active`, `source`).
17. `device_credentials` — Authorized GPS device keys stored as **SHA-256 hex hashes** (`credential_id`, `vehicle_id`, `key_prefix`, `key_hash`, `label`, `is_revoked`, `last_used_at`, `created_at`, `revoked_at`).
18. `admin_users` — Admin accounts (`user_id`, `username`, `email`, `api_key_hash`, `password_hash`, `role`, `is_active`, `created_at`).

---

## 7. Deterministic ETA Engine

No machine learning is used in the MVP. Predictions are deterministic, explainable, and explicitly tagged with `source` and `confidence`.

### Inputs
- Vehicle position (`lat`, `lon`, `speed_mps`, `heading`, `recorded_at`).
- Ordered `route_stops` and route shape geometry (when available).
- Recent position history for smoothed speed estimation (Exponential Moving Average).
- Scheduled `stop_times` for fallback & delay awareness.

### Steps
1. Resolve active route and direction (from assignment or event).
2. Snap vehicle to nearest segment along route shape (or inter-stop polyline if no shape exists). Measure perpendicular cross-track distance (`deviation_meters`).
3. Reject live predictions if vehicle is severely off-route (> `1000m`), telemetry is stale (> `stale_threshold`, default `180s`), or position is flagged as a GPS jump.
4. Compute remaining route distance to each upcoming stop along the polyline.
5. Smooth speed using EMA (`alpha=0.4`, clamped to urban bus bounds `[1.5 m/s, 22.2 m/s]` with a configured default dwell/crawl floor when stopped briefly).
6. Apply per-stop dwell buffer (`default 20s` per intermediate stop).
7. Emit prediction with `source: "live_gps"` and confidence:
   - **`high`**: telemetry age ≤ 30s, off-route distance ≤ 100m, valid speed > 2 m/s, route shape available.
   - **`medium`**: telemetry age ≤ 90s, off-route distance ≤ 300m, or polyline fallback without exact shape.
   - **`low`**: telemetry age ≤ 180s, stopped/very low speed, off-route 300–1000m, or noisy history.
8. When no live GPS vehicle is available for a stop, compute upcoming arrivals from `stop_times` + active `calendar`/`calendar_dates` with `source: "schedule"` and `confidence: "low"`.

---

## 8. Derived Route Availability Status

Status is never hardcoded or invented:

| Status | Derivation Rule |
|---|---|
| `ACTIVE` | At least 1 non-stale live tracked vehicle currently on the route. |
| `LIMITED_SERVICE` | Live vehicle count is below expected headway threshold (e.g., active < 50% of scheduled concurrent trips) OR all active buses are delayed/off-route. |
| `NO_LIVE_DATA` | Scheduled service exists for today/current window, but **zero** non-stale live vehicles are reporting telemetry. (Does **not** imply no buses exist!) |
| `NO_SCHEDULED_SERVICE` | No active scheduled trips for today/current window and no live vehicles reporting. |

Occupancy and seat availability are intentionally omitted because no genuine data source is available.

---

## 9. REST API & WebSocket Contracts

### Public REST Endpoints (`/api/v1`)
- `GET /healthz`, `GET /readyz`, `GET /metrics`
- `GET /api/v1/routes` (pagination, `q` search, `status` filter)
- `GET /api/v1/routes/{route_id}` (includes derived status, origin/destination, counts, last update)
- `GET /api/v1/routes/{route_id}/stops` (`direction_id` filter)
- `GET /api/v1/routes/{route_id}/vehicles` (live + stale status)
- `GET /api/v1/routes/{route_id}/arrivals` (live predictions + schedule fallback clearly labeled)
- `GET /api/v1/stops` (pagination, `q` search, optional PostGIS `lat`, `lon`, `radius_m` proximity query)
- `GET /api/v1/stops/{stop_id}`
- `GET /api/v1/stops/{stop_id}/arrivals`
- `GET /api/v1/stops/{stop_id}/vehicles` (PostGIS proximity + active route vehicles)
- `GET /api/v1/vehicles` (pagination, `route_id`, `status` filters)
- `GET /api/v1/vehicles/{vehicle_id}`
- `GET /api/v1/vehicles/{vehicle_id}/position`
- `GET /api/v1/vehicles/{vehicle_id}/history` (`from`, `to`, `limit`)
- `GET /api/v1/alerts` (active public service alerts, optional `route_id` / `stop_id` filter)

### Device-Authenticated Telemetry Endpoint
- `POST /api/v1/telemetry/positions` (`X-Device-Key` or `Authorization: Device <key>`) — publishes to Kafka `rtc.vehicle.position.raw.v1`, returns `202 Accepted`.

### Admin-Authenticated Endpoints (`X-Admin-Key` or `Authorization: Bearer <key>`)
- `POST /api/v1/admin/gtfs/import` (multipart ZIP upload)
- `POST /api/v1/admin/csv/import` (multipart CSV upload for `routes`, `stops`, `route_stops`, or `schedules`)
- `POST /api/v1/admin/vehicles` / `GET /api/v1/admin/vehicles`
- `POST /api/v1/admin/vehicles/{vehicle_id}/assign`
- `POST /api/v1/admin/devices` / `GET /api/v1/admin/devices` / `POST /api/v1/admin/devices/{credential_id}/revoke`
- `POST /api/v1/admin/service-alerts` / `DELETE /api/v1/admin/service-alerts/{alert_id}`
- `GET /api/v1/admin/status` (ingestion counts, active/stale vehicle counts, dependency health)

### WebSocket Protocol (`/ws`)
- Client sends:
  ```json
  {"action": "subscribe", "type": "route", "id": "RTC_25"}
  ```
  (`type`: `route` | `stop` | `vehicle` | `alerts`; `action`: `subscribe` | `unsubscribe` | `ping`)
- Server sends:
  ```json
  {"event": "vehicle_position_updated", "data": {...}}
  ```
- Limits: max concurrent connections, max subscriptions per client (default 25), max message size (4 KB), bounded send channel (backpressure drops slow clients cleanly), ping/pong heartbeats & write deadlines.

---

## 10. Transit Data Source Assumptions & Honesty

Local RTC organizations in many cities (e.g., TGSRTC / APSRTC / municipal RTCs) do **not** publish official public GTFS or GTFS-Realtime feeds. This platform explicitly does **not** fabricate official feed URLs or mislabel simulated vehicles as real transit buses:

1. **GTFS Static ZIP Import:** When a real GTFS ZIP is available, import via CLI (`cmd/importer`) or `POST /api/v1/admin/gtfs/import`.
2. **CSV Import:** Import routes, stops, ordered route stops, and schedules directly from simple CSV files when full GTFS is unavailable.
3. **Authorized GPS Telemetry:** Real bus GPS units authenticate using per-device revocable credentials and push to `POST /api/v1/telemetry/positions`.
4. **Development Simulator (`cmd/simulator`):** Strictly opt-in via the `simulator` Docker Compose profile. Every event emitted by the simulator carries `"source": "simulator"` so downstream APIs, logs, and the UI visibly flag it as simulated development data.

---

## 11. Security & Observability

- **Secrets:** Device keys and admin API keys are hashed with SHA-256 before persistence; plaintext keys are returned once at creation time and never logged.
- **Input safety:** Strict JSON size limit (`64 KB` for telemetry, `50 MB` for GTFS ZIP), coordinate bounds check, future-skew limit (`+2 min`), stale-ingestion window (`-24 h`), speed sanity check (`<= 140 km/h`).
- **Middleware:** Request ID, structured `slog` JSON logging, panic recovery, CORS, request timeout, per-client rate limiting.
- **Observability:** Prometheus metrics at `/metrics` (HTTP latency/status, telemetry ingested/invalid/duplicate/anomaly, Kafka publish/consume/DLQ/lag, Redis latency, DB query latency, ETA duration, active WS connections/messages, stale vehicles). `pprof` bound only to a separate optional local debug port (`127.0.0.1:6060`), never exposed on public routes.
