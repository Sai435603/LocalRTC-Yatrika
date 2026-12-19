-- name: UpsertAgency :exec
INSERT INTO agencies (agency_id, agency_name, agency_url, timezone, phone, updated_at)
VALUES ($1, $2, $3, $4, $5, NOW())
ON CONFLICT (agency_id) DO UPDATE SET
    agency_name = EXCLUDED.agency_name,
    agency_url = EXCLUDED.agency_url,
    timezone = EXCLUDED.timezone,
    phone = EXCLUDED.phone,
    updated_at = NOW();

-- name: UpsertRoute :exec
INSERT INTO routes (
    route_id, agency_id, route_short_name, route_long_name,
    origin, destination, route_type, color, text_color, is_active, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
ON CONFLICT (route_id) DO UPDATE SET
    agency_id = EXCLUDED.agency_id,
    route_short_name = EXCLUDED.route_short_name,
    route_long_name = EXCLUDED.route_long_name,
    origin = EXCLUDED.origin,
    destination = EXCLUDED.destination,
    route_type = EXCLUDED.route_type,
    color = EXCLUDED.color,
    text_color = EXCLUDED.text_color,
    is_active = EXCLUDED.is_active,
    updated_at = NOW();

-- name: ListRoutes :many
SELECT
    r.route_id,
    r.agency_id,
    r.route_short_name,
    r.route_long_name,
    r.origin,
    r.destination,
    r.route_type,
    r.color,
    r.is_active,
    (SELECT COUNT(DISTINCT rs.stop_id)::int FROM route_stops rs WHERE rs.route_id = r.route_id AND rs.direction_id = 0) AS stop_count,
    (SELECT COUNT(*)::int FROM trips t WHERE t.route_id = r.route_id) AS trip_count
FROM routes r
WHERE r.is_active = TRUE
  AND ($1::text = '' OR r.route_short_name ILIKE '%' || $1 || '%' OR r.route_long_name ILIKE '%' || $1 || '%' OR r.origin ILIKE '%' || $1 || '%' OR r.destination ILIKE '%' || $1 || '%')
ORDER BY r.route_short_name, r.route_id
LIMIT $2 OFFSET $3;

-- name: CountRoutes :one
SELECT COUNT(*)::int FROM routes r
WHERE r.is_active = TRUE
  AND ($1::text = '' OR r.route_short_name ILIKE '%' || $1 || '%' OR r.route_long_name ILIKE '%' || $1 || '%' OR r.origin ILIKE '%' || $1 || '%' OR r.destination ILIKE '%' || $1 || '%');

-- name: GetRouteByID :one
SELECT
    r.route_id,
    r.agency_id,
    r.route_short_name,
    r.route_long_name,
    r.origin,
    r.destination,
    r.route_type,
    r.color,
    r.is_active,
    (SELECT COUNT(DISTINCT rs.stop_id)::int FROM route_stops rs WHERE rs.route_id = r.route_id AND rs.direction_id = 0) AS stop_count,
    (SELECT COUNT(*)::int FROM trips t WHERE t.route_id = r.route_id) AS trip_count
FROM routes r
WHERE r.route_id = $1;

-- name: UpsertStop :exec
INSERT INTO stops (stop_id, stop_code, stop_name, stop_desc, latitude, longitude, location, zone_id, updated_at)
VALUES (
    $1, $2, $3, $4, $5, $6,
    ST_SetSRID(ST_MakePoint($6::double precision, $5::double precision), 4326)::geography,
    $7, NOW()
)
ON CONFLICT (stop_id) DO UPDATE SET
    stop_code = EXCLUDED.stop_code,
    stop_name = EXCLUDED.stop_name,
    stop_desc = EXCLUDED.stop_desc,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    location = EXCLUDED.location,
    zone_id = EXCLUDED.zone_id,
    updated_at = NOW();

-- name: ListStops :many
SELECT stop_id, stop_code, stop_name, latitude, longitude, zone_id
FROM stops
WHERE ($1::text = '' OR stop_name ILIKE '%' || $1 || '%' OR COALESCE(stop_code, '') ILIKE '%' || $1 || '%' OR stop_id ILIKE '%' || $1 || '%')
ORDER BY stop_name, stop_id
LIMIT $2 OFFSET $3;

-- name: CountStops :one
SELECT COUNT(*)::int FROM stops
WHERE ($1::text = '' OR stop_name ILIKE '%' || $1 || '%' OR COALESCE(stop_code, '') ILIKE '%' || $1 || '%' OR stop_id ILIKE '%' || $1 || '%');

-- name: ListStopsNearby :many
SELECT
    stop_id,
    stop_code,
    stop_name,
    latitude,
    longitude,
    zone_id,
    ST_Distance(location, ST_SetSRID(ST_MakePoint($2::double precision, $1::double precision), 4326)::geography)::double precision AS distance_meters
FROM stops
WHERE ST_DWithin(location, ST_SetSRID(ST_MakePoint($2::double precision, $1::double precision), 4326)::geography, $3::double precision)
ORDER BY distance_meters ASC
LIMIT $4 OFFSET $5;

-- name: GetStopByID :one
SELECT stop_id, stop_code, stop_name, stop_desc, latitude, longitude, zone_id
FROM stops
WHERE stop_id = $1;

-- name: UpsertRouteStop :exec
INSERT INTO route_stops (route_id, direction_id, stop_sequence, stop_id, shape_dist_traveled)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (route_id, direction_id, stop_sequence) DO UPDATE SET
    stop_id = EXCLUDED.stop_id,
    shape_dist_traveled = EXCLUDED.shape_dist_traveled;

-- name: ListRouteStops :many
SELECT
    rs.route_id,
    rs.direction_id,
    rs.stop_sequence,
    s.stop_id,
    s.stop_code,
    s.stop_name,
    s.latitude,
    s.longitude,
    rs.shape_dist_traveled
FROM route_stops rs
JOIN stops s ON s.stop_id = rs.stop_id
WHERE rs.route_id = $1 AND rs.direction_id = $2
ORDER BY rs.stop_sequence ASC;

-- name: DeleteRouteStopsForRoute :exec
DELETE FROM route_stops WHERE route_id = $1;

-- name: UpsertShape :exec
INSERT INTO shapes (shape_id, geom, length_m, point_cnt, updated_at)
VALUES (
    $1,
    ST_GeomFromText($2::text, 4326),
    ST_Length(ST_GeomFromText($2::text, 4326)::geography)::double precision,
    $3,
    NOW()
)
ON CONFLICT (shape_id) DO UPDATE SET
    geom = EXCLUDED.geom,
    length_m = EXCLUDED.length_m,
    point_cnt = EXCLUDED.point_cnt,
    updated_at = NOW();

-- name: UpsertShapePoint :exec
INSERT INTO shape_points (shape_id, shape_pt_sequence, latitude, longitude, shape_dist_traveled)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (shape_id, shape_pt_sequence) DO UPDATE SET
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    shape_dist_traveled = EXCLUDED.shape_dist_traveled;

-- name: ListShapePointsByRoute :many
SELECT sp.shape_id, sp.shape_pt_sequence, sp.latitude, sp.longitude, sp.shape_dist_traveled
FROM shape_points sp
WHERE sp.shape_id = (
    SELECT t.shape_id FROM trips t
    WHERE t.route_id = $1 AND t.direction_id = $2 AND t.shape_id IS NOT NULL
    LIMIT 1
)
ORDER BY sp.shape_pt_sequence ASC;

-- name: UpsertCalendar :exec
INSERT INTO calendar (service_id, monday, tuesday, wednesday, thursday, friday, saturday, sunday, start_date, end_date)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (service_id) DO UPDATE SET
    monday = EXCLUDED.monday,
    tuesday = EXCLUDED.tuesday,
    wednesday = EXCLUDED.wednesday,
    thursday = EXCLUDED.thursday,
    friday = EXCLUDED.friday,
    saturday = EXCLUDED.saturday,
    sunday = EXCLUDED.sunday,
    start_date = EXCLUDED.start_date,
    end_date = EXCLUDED.end_date;

-- name: UpsertCalendarDate :exec
INSERT INTO calendar_dates (service_id, service_date, exception_type)
VALUES ($1, $2, $3)
ON CONFLICT (service_id, service_date) DO UPDATE SET
    exception_type = EXCLUDED.exception_type;

-- name: UpsertTrip :exec
INSERT INTO trips (trip_id, route_id, service_id, direction_id, trip_headsign, shape_id, block_id)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (trip_id) DO UPDATE SET
    route_id = EXCLUDED.route_id,
    service_id = EXCLUDED.service_id,
    direction_id = EXCLUDED.direction_id,
    trip_headsign = EXCLUDED.trip_headsign,
    shape_id = EXCLUDED.shape_id,
    block_id = EXCLUDED.block_id;

-- name: UpsertStopTime :exec
INSERT INTO stop_times (trip_id, stop_sequence, stop_id, arrival_time_sec, departure_time_sec, shape_dist_traveled)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (trip_id, stop_sequence) DO UPDATE SET
    stop_id = EXCLUDED.stop_id,
    arrival_time_sec = EXCLUDED.arrival_time_sec,
    departure_time_sec = EXCLUDED.departure_time_sec,
    shape_dist_traveled = EXCLUDED.shape_dist_traveled;

-- name: ListScheduledArrivalsByStop :many
SELECT
    st.stop_id,
    s.stop_name,
    t.trip_id,
    t.route_id,
    r.route_short_name,
    t.direction_id,
    st.arrival_time_sec,
    st.departure_time_sec
FROM stop_times st
JOIN trips t ON t.trip_id = st.trip_id
JOIN routes r ON r.route_id = t.route_id
JOIN stops s ON s.stop_id = st.stop_id
WHERE st.stop_id = $1
  AND st.arrival_time_sec BETWEEN $2 AND $3
ORDER BY st.arrival_time_sec ASC
LIMIT $4;

-- name: ListScheduledArrivalsByRoute :many
SELECT
    st.stop_id,
    s.stop_name,
    t.trip_id,
    t.route_id,
    r.route_short_name,
    t.direction_id,
    st.arrival_time_sec,
    st.departure_time_sec
FROM stop_times st
JOIN trips t ON t.trip_id = st.trip_id
JOIN routes r ON r.route_id = t.route_id
JOIN stops s ON s.stop_id = st.stop_id
WHERE t.route_id = $1
  AND st.arrival_time_sec BETWEEN $2 AND $3
ORDER BY st.arrival_time_sec ASC
LIMIT $4;

-- name: CountScheduledTripsForRoute :one
SELECT COUNT(*)::int FROM trips WHERE route_id = $1;

-- name: FindRoutesServingStop :many
SELECT DISTINCT r.route_id, r.route_short_name, r.route_long_name, r.origin, r.destination
FROM route_stops rs
JOIN routes r ON r.route_id = rs.route_id
WHERE rs.stop_id = $1 AND r.is_active = TRUE
ORDER BY r.route_short_name;

-- name: ListActiveServiceAlerts :many
SELECT alert_id, route_id, stop_id, severity, header, description, starts_at, ends_at, is_active, source, created_at
FROM service_alerts
WHERE is_active = TRUE
  AND starts_at <= NOW()
  AND (ends_at IS NULL OR ends_at > NOW())
  AND ($1::text = '' OR route_id = $1)
  AND ($2::text = '' OR stop_id = $2)
ORDER BY created_at DESC
LIMIT $3;
