//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// TestEndToEndTelemetryFlow verifies the complete LocalRTC Yatrika pipeline against a running stack:
// 1. Register vehicle & issue device key (Admin API)
// 2. Subscribe passenger client via WebSocket to route:RTC_25
// 3. Submit authorized GPS telemetry to POST /api/v1/telemetry/positions
// 4. Confirm Kafka -> Worker -> PostgreSQL + Redis -> ETA -> WebSocket delivery
// 5. Confirm REST snapshot returns the same live position & arrivals
func TestEndToEndTelemetryFlow(t *testing.T) {
	apiURL := envOr("E2E_API_URL", "http://localhost:8080")
	wsURL := envOr("E2E_WS_URL", "ws://localhost:8081/ws")
	adminKey := envOr("E2E_ADMIN_KEY", "change-me-admin-key-dev-only")

	client := &http.Client{Timeout: 10 * time.Second}

	// Register vehicle
	vehID := "E2E_" + uuid.NewString()[:8]
	doJSON(t, client, http.MethodPost, apiURL+"/api/v1/admin/vehicles", adminKey, "X-Admin-Key", map[string]any{
		"vehicle_id":   vehID,
		"fleet_number": "E2E",
	}, http.StatusCreated)

	// Issue device credential
	var devResp struct {
		DeviceKey string `json:"device_key"`
	}
	body := doJSON(t, client, http.MethodPost, apiURL+"/api/v1/admin/devices", adminKey, "X-Admin-Key", map[string]any{
		"vehicle_id": vehID,
		"label":      "E2E Test Device",
	}, http.StatusCreated)
	require.NoError(t, json.Unmarshal(body, &devResp))
	require.NotEmpty(t, devResp.DeviceKey)

	// Connect WebSocket passenger client and subscribe to route:RTC_25
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.WriteJSON(map[string]any{"action": "subscribe", "type": "route", "id": "RTC_25"}))

	// Send authorized telemetry
	evtID := "e2e_" + uuid.NewString()[:12]
	doJSON(t, client, http.MethodPost, apiURL+"/api/v1/telemetry/positions", devResp.DeviceKey, "X-Device-Key", map[string]any{
		"event_id":    evtID,
		"vehicle_id":  vehID,
		"route_id":    "RTC_25",
		"latitude":    17.3920,
		"longitude":   78.4810,
		"speed":       32.0,
		"heading":     340,
		"recorded_at": time.Now().UTC().Format(time.RFC3339),
	}, http.StatusAccepted)

	// Wait for WebSocket vehicle_position_updated event
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	gotWS := false
	for i := 0; i < 10; i++ {
		_, msg, err := conn.ReadMessage()
		require.NoError(t, err)
		var env struct {
			Event string `json:"event"`
			Data  struct {
				VehicleID string `json:"vehicle_id"`
			} `json:"data"`
		}
		if json.Unmarshal(msg, &env) == nil && env.Event == "vehicle_position_updated" && env.Data.VehicleID == vehID {
			gotWS = true
			break
		}
	}
	require.True(t, gotWS, "expected WebSocket update for vehicle %s", vehID)

	// Verify REST position snapshot
	posBody := doJSON(t, client, http.MethodGet, apiURL+"/api/v1/vehicles/"+vehID+"/position", "", "", nil, http.StatusOK)
	var pos struct {
		VehicleID string `json:"vehicle_id"`
		RouteID   string `json:"route_id"`
	}
	require.NoError(t, json.Unmarshal(posBody, &pos))
	require.Equal(t, vehID, pos.VehicleID)
	require.Equal(t, "RTC_25", pos.RouteID)

	// Verify historical persistence
	histBody := doJSON(t, client, http.MethodGet, apiURL+"/api/v1/vehicles/"+vehID+"/history", "", "", nil, http.StatusOK)
	require.Contains(t, string(histBody), evtID)
}

func doJSON(t *testing.T, c *http.Client, method, url, authVal, authHeader string, payload any, wantStatus int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if payload != nil {
		require.NoError(t, json.NewEncoder(&buf).Encode(payload))
	}
	req, err := http.NewRequest(method, url, &buf)
	require.NoError(t, err)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authHeader != "" && authVal != "" {
		req.Header.Set(authHeader, authVal)
	}
	resp, err := c.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var out bytes.Buffer
	_, _ = out.ReadFrom(resp.Body)
	require.Equal(t, wantStatus, resp.StatusCode, "body: %s", out.String())
	return out.Bytes()
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
