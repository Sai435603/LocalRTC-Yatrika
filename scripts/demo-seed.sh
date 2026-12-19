#!/usr/bin/env bash
set -euo pipefail

# Development helper: imports sample CSV fixtures (NOT official RTC feeds),
# registers BUS_102 on RTC_25, and issues a one-time device key for the simulator.

API_URL="${API_URL:-http://localhost:8080}"
ADMIN_KEY="${YATRIKA_ADMIN_API_KEY:-change-me-admin-key-dev-only}"

echo "Seeding sample development transit data to ${API_URL}..."
curl -sf -X POST "${API_URL}/api/v1/admin/csv/import?kind=routes" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -F "file=@test/fixtures/routes.csv" | cat
echo ""
curl -sf -X POST "${API_URL}/api/v1/admin/csv/import?kind=stops" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -F "file=@test/fixtures/stops.csv" | cat
echo ""
curl -sf -X POST "${API_URL}/api/v1/admin/csv/import?kind=route_stops" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -F "file=@test/fixtures/route_stops.csv" | cat
echo ""
curl -sf -X POST "${API_URL}/api/v1/admin/csv/import?kind=schedules" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -F "file=@test/fixtures/schedules.csv" | cat
echo ""

echo "Registering BUS_102 and assigning to RTC_25..."
curl -sf -X POST "${API_URL}/api/v1/admin/vehicles" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -H "Content-Type: application/json" \
  -d '{"vehicle_id":"BUS_102","fleet_number":"102","label":"Dev Demo Bus"}' | cat
echo ""
curl -sf -X POST "${API_URL}/api/v1/admin/vehicles/BUS_102/assign" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -H "Content-Type: application/json" \
  -d '{"route_id":"RTC_25","direction_id":0}' | cat
echo ""

echo "Creating device credential for BUS_102 (save device_key for SIMULATOR_DEVICE_KEY)..."
curl -sf -X POST "${API_URL}/api/v1/admin/devices" \
  -H "X-Admin-Key: ${ADMIN_KEY}" -H "Content-Type: application/json" \
  -d '{"vehicle_id":"BUS_102","label":"Dev Simulator Key"}' | cat
echo ""
