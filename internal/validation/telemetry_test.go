package validation

import (
	"testing"
	"time"

	"github.com/localrtc/yatrika/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestValidateTelemetry_ValidPayload(t *testing.T) {
	now := time.Date(2026, 12, 19, 6, 30, 0, 0, time.UTC)
	evt, reason, err := ValidateTelemetry(domain.TelemetryPayload{
		EventID:    "evt_12345",
		VehicleID:  "BUS_102",
		RouteID:    "RTC_25",
		Latitude:   17.385,
		Longitude:  78.4867,
		Speed:      36.0,
		Heading:    180,
		RecordedAt: now.Add(-5 * time.Second),
	}, DefaultTelemetryRules(), now, "cred_abc")

	require.NoError(t, err)
	require.Empty(t, reason)
	require.Equal(t, "v1", evt.SchemaVersion)
	require.Equal(t, "BUS_102", evt.VehicleID)
	require.InDelta(t, 10.0, evt.SpeedMPS, 0.01)
	require.InDelta(t, 36.0, evt.SpeedKMH, 0.01)
	require.Equal(t, string(domain.SourceDevice), evt.Source)
	require.Equal(t, "cred_abc", evt.DeviceID)
}

func TestValidateTelemetry_Rejections(t *testing.T) {
	now := time.Date(2026, 12, 19, 6, 30, 0, 0, time.UTC)
	rules := DefaultTelemetryRules()

	cases := []struct {
		name       string
		payload    domain.TelemetryPayload
		wantReason string
	}{
		{
			name:       "missing vehicle",
			payload:    domain.TelemetryPayload{Latitude: 17.38, Longitude: 78.48, RecordedAt: now},
			wantReason: "invalid_vehicle_id",
		},
		{
			name:       "null island coordinates",
			payload:    domain.TelemetryPayload{VehicleID: "BUS_1", Latitude: 0, Longitude: 0, RecordedAt: now},
			wantReason: "invalid_coordinates",
		},
		{
			name:       "lat out of bounds",
			payload:    domain.TelemetryPayload{VehicleID: "BUS_1", Latitude: 95, Longitude: 78.48, RecordedAt: now},
			wantReason: "invalid_coordinates",
		},
		{
			name:       "future timestamp",
			payload:    domain.TelemetryPayload{VehicleID: "BUS_1", Latitude: 17.38, Longitude: 78.48, RecordedAt: now.Add(10 * time.Minute)},
			wantReason: "future_timestamp",
		},
		{
			name:       "stale timestamp",
			payload:    domain.TelemetryPayload{VehicleID: "BUS_1", Latitude: 17.38, Longitude: 78.48, RecordedAt: now.Add(-48 * time.Hour)},
			wantReason: "stale_timestamp",
		},
		{
			name:       "unreasonable speed",
			payload:    domain.TelemetryPayload{VehicleID: "BUS_1", Latitude: 17.38, Longitude: 78.48, Speed: 210, RecordedAt: now},
			wantReason: "unreasonable_speed",
		},
		{
			name:       "invalid heading",
			payload:    domain.TelemetryPayload{VehicleID: "BUS_1", Latitude: 17.38, Longitude: 78.48, Heading: -5, RecordedAt: now},
			wantReason: "invalid_heading",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, reason, err := ValidateTelemetry(tc.payload, rules, now, "cred_1")
			require.Error(t, err)
			require.Equal(t, tc.wantReason, reason)
		})
	}
}
