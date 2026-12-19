CREATE EXTENSION IF NOT EXISTS postgis;

-- 1. Agencies
CREATE TABLE agencies (
    agency_id   TEXT PRIMARY KEY,
    agency_name TEXT NOT NULL,
    agency_url  TEXT NOT NULL DEFAULT '',
    timezone    TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    phone       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Routes
CREATE TABLE routes (
    route_id         TEXT PRIMARY KEY,
    agency_id        TEXT NOT NULL REFERENCES agencies(agency_id) ON DELETE CASCADE,
    route_short_name TEXT NOT NULL,
    route_long_name  TEXT NOT NULL,
    origin           TEXT NOT NULL DEFAULT '',
    destination      TEXT NOT NULL DEFAULT '',
    route_type       INTEGER NOT NULL DEFAULT 3,
    color            TEXT,
    text_color       TEXT,
    is_active        BOOLEAN NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Stops
CREATE TABLE stops (
    stop_id    TEXT PRIMARY KEY,
    stop_code  TEXT,
    stop_name  TEXT NOT NULL,
    stop_desc  TEXT,
    latitude   DOUBLE PRECISION NOT NULL,
    longitude  DOUBLE PRECISION NOT NULL,
    location   geography(Point, 4326) NOT NULL,
    zone_id    TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- GTFS Calendar
CREATE TABLE calendar (
    service_id TEXT PRIMARY KEY,
    monday     BOOLEAN NOT NULL,
    tuesday    BOOLEAN NOT NULL,
    wednesday  BOOLEAN NOT NULL,
    thursday   BOOLEAN NOT NULL,
    friday     BOOLEAN NOT NULL,
    saturday   BOOLEAN NOT NULL,
    sunday     BOOLEAN NOT NULL,
    start_date DATE NOT NULL,
    end_date   DATE NOT NULL
);

CREATE TABLE calendar_dates (
    service_id     TEXT NOT NULL,
    service_date   DATE NOT NULL,
    exception_type SMALLINT NOT NULL,
    PRIMARY KEY (service_id, service_date)
);

-- 4. Shapes
CREATE TABLE shapes (
    shape_id   TEXT PRIMARY KEY,
    geom       geometry(LineString, 4326) NOT NULL,
    length_m   DOUBLE PRECISION NOT NULL DEFAULT 0,
    point_cnt  INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE shape_points (
    shape_id            TEXT NOT NULL REFERENCES shapes(shape_id) ON DELETE CASCADE,
    shape_pt_sequence   INTEGER NOT NULL,
    latitude            DOUBLE PRECISION NOT NULL,
    longitude           DOUBLE PRECISION NOT NULL,
    shape_dist_traveled DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (shape_id, shape_pt_sequence)
);

-- 5. Trips
CREATE TABLE trips (
    trip_id       TEXT PRIMARY KEY,
    route_id      TEXT NOT NULL REFERENCES routes(route_id) ON DELETE CASCADE,
    service_id    TEXT NOT NULL,
    direction_id  INTEGER NOT NULL DEFAULT 0,
    trip_headsign TEXT,
    shape_id      TEXT REFERENCES shapes(shape_id) ON DELETE SET NULL,
    block_id      TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. Stop Times
CREATE TABLE stop_times (
    trip_id             TEXT NOT NULL REFERENCES trips(trip_id) ON DELETE CASCADE,
    stop_sequence       INTEGER NOT NULL,
    stop_id             TEXT NOT NULL REFERENCES stops(stop_id) ON DELETE CASCADE,
    arrival_time_sec    INTEGER NOT NULL,
    departure_time_sec  INTEGER NOT NULL,
    shape_dist_traveled DOUBLE PRECISION,
    PRIMARY KEY (trip_id, stop_sequence)
);

-- 7. Canonical Route Stops
CREATE TABLE route_stops (
    route_id            TEXT NOT NULL REFERENCES routes(route_id) ON DELETE CASCADE,
    direction_id        INTEGER NOT NULL DEFAULT 0,
    stop_sequence       INTEGER NOT NULL,
    stop_id             TEXT NOT NULL REFERENCES stops(stop_id) ON DELETE CASCADE,
    shape_dist_traveled DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (route_id, direction_id, stop_sequence)
);

-- 8. Vehicles
CREATE TABLE vehicles (
    vehicle_id      TEXT PRIMARY KEY,
    agency_id       TEXT NOT NULL REFERENCES agencies(agency_id) ON DELETE CASCADE,
    fleet_number    TEXT NOT NULL,
    registration_no TEXT,
    label           TEXT,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 9. Vehicle Assignments
CREATE TABLE vehicle_assignments (
    id            BIGSERIAL PRIMARY KEY,
    vehicle_id    TEXT NOT NULL REFERENCES vehicles(vehicle_id) ON DELETE CASCADE,
    route_id      TEXT NOT NULL REFERENCES routes(route_id) ON DELETE CASCADE,
    trip_id       TEXT REFERENCES trips(trip_id) ON DELETE SET NULL,
    direction_id  INTEGER NOT NULL DEFAULT 0,
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    assigned_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    unassigned_at TIMESTAMPTZ
);

-- 10. Telemetry Events
CREATE TABLE telemetry_events (
    event_id     TEXT PRIMARY KEY,
    vehicle_id   TEXT NOT NULL,
    route_id     TEXT,
    trip_id      TEXT,
    recorded_at  TIMESTAMPTZ NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source       TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'processed',
    raw_payload  JSONB NOT NULL
);

-- 11. Historical Vehicle Positions
CREATE TABLE vehicle_positions (
    id             BIGSERIAL PRIMARY KEY,
    event_id       TEXT NOT NULL UNIQUE REFERENCES telemetry_events(event_id) ON DELETE CASCADE,
    vehicle_id     TEXT NOT NULL,
    route_id       TEXT,
    trip_id        TEXT,
    direction_id   INTEGER NOT NULL DEFAULT 0,
    latitude       DOUBLE PRECISION NOT NULL,
    longitude      DOUBLE PRECISION NOT NULL,
    location       geography(Point, 4326) NOT NULL,
    speed_mps      DOUBLE PRECISION NOT NULL DEFAULT 0,
    heading        DOUBLE PRECISION NOT NULL DEFAULT 0,
    recorded_at    TIMESTAMPTZ NOT NULL,
    received_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_anomaly     BOOLEAN NOT NULL DEFAULT FALSE,
    anomaly_reason TEXT,
    out_of_order   BOOLEAN NOT NULL DEFAULT FALSE,
    source         TEXT NOT NULL
);

-- 12. Arrival Predictions
CREATE TABLE arrival_predictions (
    stop_id          TEXT NOT NULL REFERENCES stops(stop_id) ON DELETE CASCADE,
    vehicle_id       TEXT NOT NULL,
    route_id         TEXT NOT NULL REFERENCES routes(route_id) ON DELETE CASCADE,
    trip_id          TEXT,
    eta_seconds      INTEGER NOT NULL,
    distance_meters  DOUBLE PRECISION NOT NULL DEFAULT 0,
    confidence       TEXT NOT NULL,
    source           TEXT NOT NULL,
    telemetry_source TEXT NOT NULL DEFAULT 'device_gps',
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (stop_id, vehicle_id)
);

-- 13. Service Alerts
CREATE TABLE service_alerts (
    alert_id    TEXT PRIMARY KEY,
    route_id    TEXT REFERENCES routes(route_id) ON DELETE SET NULL,
    stop_id     TEXT REFERENCES stops(stop_id) ON DELETE SET NULL,
    severity    TEXT NOT NULL,
    header      TEXT NOT NULL,
    description TEXT NOT NULL,
    starts_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ends_at     TIMESTAMPTZ,
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    source      TEXT NOT NULL DEFAULT 'admin',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 14. Device Credentials
CREATE TABLE device_credentials (
    credential_id TEXT PRIMARY KEY,
    vehicle_id    TEXT NOT NULL REFERENCES vehicles(vehicle_id) ON DELETE CASCADE,
    key_prefix    TEXT NOT NULL,
    key_hash      TEXT NOT NULL UNIQUE,
    label         TEXT NOT NULL DEFAULT '',
    is_revoked    BOOLEAN NOT NULL DEFAULT FALSE,
    last_used_at  TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at    TIMESTAMPTZ
);

-- 15. Administrative Users
CREATE TABLE admin_users (
    user_id       TEXT PRIMARY KEY,
    username      TEXT NOT NULL UNIQUE,
    email         TEXT NOT NULL UNIQUE,
    api_key_hash  TEXT UNIQUE,
    password_hash TEXT NOT NULL DEFAULT '',
    role          TEXT NOT NULL DEFAULT 'admin',
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
