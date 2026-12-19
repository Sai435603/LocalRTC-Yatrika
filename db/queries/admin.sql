-- name: UpsertVehicle :one
INSERT INTO vehicles (vehicle_id, agency_id, fleet_number, registration_no, label, is_active, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, NOW())
ON CONFLICT (vehicle_id) DO UPDATE SET
    agency_id = EXCLUDED.agency_id,
    fleet_number = EXCLUDED.fleet_number,
    registration_no = EXCLUDED.registration_no,
    label = EXCLUDED.label,
    is_active = EXCLUDED.is_active,
    updated_at = NOW()
RETURNING vehicle_id, agency_id, fleet_number, registration_no, label, is_active, created_at, updated_at;

-- name: GetVehicleByID :one
SELECT vehicle_id, agency_id, fleet_number, registration_no, label, is_active, created_at, updated_at
FROM vehicles
WHERE vehicle_id = $1;

-- name: ListVehicles :many
SELECT vehicle_id, agency_id, fleet_number, registration_no, label, is_active, created_at, updated_at
FROM vehicles
WHERE ($1::boolean = FALSE OR is_active = TRUE)
ORDER BY vehicle_id
LIMIT $2 OFFSET $3;

-- name: CountVehicles :one
SELECT COUNT(*)::int FROM vehicles WHERE ($1::boolean = FALSE OR is_active = TRUE);

-- name: DeactivateVehicleAssignments :exec
UPDATE vehicle_assignments
SET is_active = FALSE, unassigned_at = NOW()
WHERE vehicle_id = $1 AND is_active = TRUE;

-- name: CreateVehicleAssignment :one
INSERT INTO vehicle_assignments (vehicle_id, route_id, trip_id, direction_id, is_active, assigned_at)
VALUES ($1, $2, $3, $4, TRUE, NOW())
RETURNING id, vehicle_id, route_id, trip_id, direction_id, is_active, assigned_at;

-- name: CreateDeviceCredential :one
INSERT INTO device_credentials (credential_id, vehicle_id, key_prefix, key_hash, label, is_revoked, created_at)
VALUES ($1, $2, $3, $4, $5, FALSE, NOW())
RETURNING credential_id, vehicle_id, key_prefix, label, is_revoked, created_at;

-- name: GetDeviceCredentialByHash :one
SELECT credential_id, vehicle_id, key_prefix, key_hash, label, is_revoked, last_used_at, created_at, revoked_at
FROM device_credentials
WHERE key_hash = $1 AND is_revoked = FALSE;

-- name: TouchDeviceCredential :exec
UPDATE device_credentials SET last_used_at = NOW() WHERE credential_id = $1;

-- name: ListDeviceCredentials :many
SELECT credential_id, vehicle_id, key_prefix, label, is_revoked, last_used_at, created_at, revoked_at
FROM device_credentials
ORDER BY created_at DESC
LIMIT $1 OFFSET $2;

-- name: RevokeDeviceCredential :execrows
UPDATE device_credentials
SET is_revoked = TRUE, revoked_at = NOW()
WHERE credential_id = $1 AND is_revoked = FALSE;

-- name: CreateServiceAlert :one
INSERT INTO service_alerts (alert_id, route_id, stop_id, severity, header, description, starts_at, ends_at, is_active, source, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, TRUE, $9, NOW(), NOW())
RETURNING alert_id, route_id, stop_id, severity, header, description, starts_at, ends_at, is_active, source, created_at;

-- name: DeactivateServiceAlert :execrows
UPDATE service_alerts SET is_active = FALSE, updated_at = NOW()
WHERE alert_id = $1 AND is_active = TRUE;

-- name: GetAdminUserByAPIKeyHash :one
SELECT user_id, username, email, role, is_active, created_at
FROM admin_users
WHERE api_key_hash = $1 AND is_active = TRUE;

-- name: GetIngestionStats :one
SELECT
    (SELECT COUNT(*)::int FROM routes WHERE is_active = TRUE) AS route_count,
    (SELECT COUNT(*)::int FROM stops) AS stop_count,
    (SELECT COUNT(*)::int FROM vehicles WHERE is_active = TRUE) AS vehicle_count,
    (SELECT COUNT(*)::int FROM device_credentials WHERE is_revoked = FALSE) AS active_device_count,
    (SELECT COUNT(*)::int FROM telemetry_events WHERE received_at >= NOW() - INTERVAL '1 hour') AS telemetry_last_hour,
    (SELECT COUNT(*)::int FROM telemetry_events WHERE received_at >= NOW() - INTERVAL '5 minutes') AS telemetry_last_5m,
    (SELECT COUNT(*)::int FROM service_alerts WHERE is_active = TRUE AND (ends_at IS NULL OR ends_at > NOW())) AS active_alert_count;
