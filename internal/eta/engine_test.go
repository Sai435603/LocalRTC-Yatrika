package eta

import (
	"testing"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/geospatial"
	"github.com/stretchr/testify/require"
)

func sampleStops() []RouteStop {
	return []RouteStop{
		{StopID: "STOP_1", StopName: "Koti", StopSequence: 1, Lat: 17.3850, Lon: 78.4867},
		{StopID: "STOP_2", StopName: "Abids", StopSequence: 2, Lat: 17.3950, Lon: 78.4867},
		{StopID: "STOP_3", StopName: "Nampally", StopSequence: 3, Lat: 17.4050, Lon: 78.4867},
		{StopID: "STOP_4", StopName: "Lakdikapul", StopSequence: 4, Lat: 17.4150, Lon: 78.4867},
	}
}

func TestCalculateLive_HighConfidenceWithShape(t *testing.T) {
	now := time.Now().UTC()
	eng := NewEngine(config.Default().ETA, 3*time.Minute)
	stops := sampleStops()
	shape := []geospatial.Point{
		{Lat: 17.3850, Lon: 78.4867},
		{Lat: 17.4000, Lon: 78.4867},
		{Lat: 17.4150, Lon: 78.4867},
	}

	res := eng.CalculateLive(LiveInput{
		VehicleID:       "BUS_102",
		RouteID:         "RTC_25",
		RouteShortName:  "25",
		Lat:             17.3900,
		Lon:             78.4867,
		SpeedMPS:        10.0,
		RecordedAt:      now.Add(-5 * time.Second),
		Now:             now,
		TelemetrySource: string(domain.SourceDevice),
		Stops:           stops,
		Shape:           shape,
		RecentSpeeds: []SpeedSample{
			{SpeedMPS: 9.5, RecordedAt: now.Add(-20 * time.Second)},
			{SpeedMPS: 10.2, RecordedAt: now.Add(-10 * time.Second)},
		},
	})

	require.True(t, res.MatchedRoute)
	require.Len(t, res.Predictions, 3) // STOP_1 already passed
	require.Equal(t, "STOP_2", res.Predictions[0].StopID)
	require.Equal(t, domain.ConfidenceHigh, res.Predictions[0].Confidence)
	require.Equal(t, domain.SourceLiveGPS, res.Predictions[0].Source)
	require.Greater(t, res.Predictions[2].ETASeconds, res.Predictions[0].ETASeconds)
}

func TestCalculateLive_RejectsStaleAnomalyOffRoute(t *testing.T) {
	now := time.Now().UTC()
	eng := NewEngine(config.Default().ETA, 3*time.Minute)
	stops := sampleStops()

	stale := eng.CalculateLive(LiveInput{
		VehicleID: "BUS_1", RouteID: "RTC_25", Lat: 17.39, Lon: 78.4867, SpeedMPS: 8,
		RecordedAt: now.Add(-10 * time.Minute), Now: now, Stops: stops,
	})
	require.Equal(t, "stale_telemetry", stale.Reason)
	require.Empty(t, stale.Predictions)

	anom := eng.CalculateLive(LiveInput{
		VehicleID: "BUS_1", RouteID: "RTC_25", Lat: 17.39, Lon: 78.4867, SpeedMPS: 8,
		RecordedAt: now, Now: now, IsAnomaly: true, Stops: stops,
	})
	require.Equal(t, "gps_anomaly", anom.Reason)
	require.Empty(t, anom.Predictions)

	offRoute := eng.CalculateLive(LiveInput{
		VehicleID: "BUS_1", RouteID: "RTC_25", Lat: 17.39, Lon: 78.55, SpeedMPS: 8,
		RecordedAt: now, Now: now, Stops: stops,
	})
	require.Equal(t, "off_route", offRoute.Reason)
	require.False(t, offRoute.MatchedRoute)
}

func TestCalculateLive_StoppedVehicleUsesLowConfidenceFloor(t *testing.T) {
	now := time.Now().UTC()
	eng := NewEngine(config.Default().ETA, 3*time.Minute)

	res := eng.CalculateLive(LiveInput{
		VehicleID: "BUS_102", RouteID: "RTC_25", Lat: 17.3900, Lon: 78.4867, SpeedMPS: 0,
		RecordedAt: now.Add(-5 * time.Second), Now: now, Stops: sampleStops(),
	})
	require.True(t, res.MatchedRoute)
	require.NotEmpty(t, res.Predictions)
	require.Equal(t, domain.ConfidenceLow, res.Predictions[0].Confidence)
	require.Greater(t, res.Predictions[0].ETASeconds, 0)
	require.Less(t, res.Predictions[0].ETASeconds, 3600) // never infinite
}

func TestCalculateScheduleFallback(t *testing.T) {
	now := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	eng := NewEngine(config.Default().ETA, 3*time.Minute)

	preds := eng.CalculateScheduleFallback("STOP_1", "Koti", "RTC_25", "25", []ScheduledStop{
		{TripID: "T1", ArrivalTimeSec: 8*3600 + 600}, // +10 min
		{TripID: "T2", ArrivalTimeSec: 8*3600 + 180}, // +3 min
		{TripID: "T0", ArrivalTimeSec: 7*3600},       // past
	}, now)
	require.Len(t, preds, 2)
	require.Equal(t, "T2", preds[0].TripID)
	require.Equal(t, 180, preds[0].ETASeconds)
	require.Equal(t, domain.SourceSchedule, preds[0].Source)
	require.Equal(t, domain.ConfidenceLow, preds[0].Confidence)
}
