-- name: InsertTelemetryEventIdempotent :one
INSERT INTO telemetry_events (event_id, vehicle_id, route_id, trip_id, recorded_at, received_at, source, status, raw_payload)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id;

-- name: InsertVehiclePosition :exec
INSERT INTO vehicle_positions (
    event_id, vehicle_id, route_id, trip_id, direction_id,
    latitude, longitude, location, speed_mps, heading,
    recorded_at, received_at, is_anomaly, anomaly_reason, out_of_order, source
)
VALUES (
    $1, $2, $3, $4, $5,
    $6, $7,
    ST_SetSRID(ST_MakePoint($7::double precision, $6::double precision), 4326)::geography,
    $8, $9,
    $10, $11, $12, $13, $14, $15
)
ON CONFLICT (event_id) DO NOTHING;

-- name: GetLatestVehiclePosition :one
SELECT
    event_id, vehicle_id, route_id, trip_id, direction_id,
    latitude, longitude, speed_mps, heading,
    recorded_at, received_at, is_anomaly, anomaly_reason, out_of_order, source
FROM vehicle_positions
WHERE vehicle_id = $1
ORDER BY recorded_at DESC
LIMIT 1;

-- name: ListRecentVehiclePositions :many
SELECT
    event_id, vehicle_id, route_id, trip_id, direction_id,
    latitude, longitude, speed_mps, heading,
    recorded_at, received_at, is_anomaly, anomaly_reason, out_of_order, source
FROM vehicle_positions
WHERE vehicle_id = $1
  AND is_anomaly = FALSE
ORDER BY recorded_at DESC
LIMIT $2;

-- name: ListVehiclePositionHistory :many
SELECT
    event_id, vehicle_id, route_id, trip_id, direction_id,
    latitude, longitude, speed_mps, heading,
    recorded_at, received_at, is_anomaly, anomaly_reason, out_of_order, source
FROM vehicle_positions
WHERE vehicle_id = $1
  AND recorded_at >= $2
  AND recorded_at <= $3
ORDER BY recorded_at DESC
LIMIT $4;

-- name: ListVehiclesNearStop :many
SELECT DISTINCT ON (vp.vehicle_id)
    vp.vehicle_id,
    vp.route_id,
    vp.trip_id,
    vp.direction_id,
    vp.latitude,
    vp.longitude,
    vp.speed_mps,
    vp.heading,
    vp.recorded_at,
    vp.is_anomaly,
    vp.anomaly_reason,
    vp.source,
    ST_Distance(vp.location, s.location)::double precision AS distance_meters
FROM vehicle_positions vp
JOIN stops s ON s.stop_id = $1
WHERE vp.recorded_at >= $2
  AND ST_DWithin(vp.location, s.location, $3::double precision)
ORDER BY vp.vehicle_id, vp.recorded_at DESC;

-- name: ListLatestPositionsByRoute :many
SELECT DISTINCT ON (vp.vehicle_id)
    vp.vehicle_id,
    vp.route_id,
    vp.trip_id,
    vp.direction_id,
    vp.latitude,
    vp.longitude,
    vp.speed_mps,
    vp.heading,
    vp.recorded_at,
    vp.is_anomaly,
    vp.anomaly_reason,
    vp.source
FROM vehicle_positions vp
WHERE vp.route_id = $1
  AND vp.recorded_at >= $2
ORDER BY vp.vehicle_id, vp.recorded_at DESC;

-- name: ListAllLatestPositions :many
SELECT DISTINCT ON (vp.vehicle_id)
    vp.vehicle_id,
    vp.route_id,
    vp.trip_id,
    vp.direction_id,
    vp.latitude,
    vp.longitude,
    vp.speed_mps,
    vp.heading,
    vp.recorded_at,
    vp.is_anomaly,
    vp.anomaly_reason,
    vp.source
FROM vehicle_positions vp
WHERE vp.recorded_at >= $1
ORDER BY vp.vehicle_id, vp.recorded_at DESC;

-- name: UpsertArrivalPrediction :exec
INSERT INTO arrival_predictions (
    stop_id, vehicle_id, route_id, trip_id, eta_seconds,
    distance_meters, confidence, source, telemetry_source, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (stop_id, vehicle_id) DO UPDATE SET
    route_id = EXCLUDED.route_id,
    trip_id = EXCLUDED.trip_id,
    eta_seconds = EXCLUDED.eta_seconds,
    distance_meters = EXCLUDED.distance_meters,
    confidence = EXCLUDED.confidence,
    source = EXCLUDED.source,
    telemetry_source = EXCLUDED.telemetry_source,
    updated_at = EXCLUDED.updated_at;

-- name: DeleteArrivalPredictionsForVehicle :exec
DELETE FROM arrival_predictions WHERE vehicle_id = $1;

-- name: ListArrivalPredictionsByStop :many
SELECT
    ap.stop_id,
    s.stop_name,
    ap.vehicle_id,
    ap.route_id,
    r.route_short_name,
    ap.trip_id,
    ap.eta_seconds,
    ap.distance_meters,
    ap.confidence,
    ap.source,
    ap.telemetry_source,
    ap.updated_at
FROM arrival_predictions ap
JOIN stops s ON s.stop_id = ap.stop_id
JOIN routes r ON r.route_id = ap.route_id
WHERE ap.stop_id = $1
  AND ap.updated_at >= $2
ORDER BY ap.eta_seconds ASC
LIMIT $3;

-- name: ListArrivalPredictionsByRoute :many
SELECT
    ap.stop_id,
    s.stop_name,
    ap.vehicle_id,
    ap.route_id,
    r.route_short_name,
    ap.trip_id,
    ap.eta_seconds,
    ap.distance_meters,
    ap.confidence,
    ap.source,
    ap.telemetry_source,
    ap.updated_at
FROM arrival_predictions ap
JOIN stops s ON s.stop_id = ap.stop_id
JOIN routes r ON r.route_id = ap.route_id
WHERE ap.route_id = $1
  AND ap.updated_at >= $2
ORDER BY ap.eta_seconds ASC
LIMIT $3;

-- name: GetActiveVehicleAssignment :one
SELECT id, vehicle_id, route_id, trip_id, direction_id, assigned_at
FROM vehicle_assignments
WHERE vehicle_id = $1 AND is_active = TRUE
ORDER BY assigned_at DESC
LIMIT 1;
