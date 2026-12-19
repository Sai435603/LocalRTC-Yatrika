package validation

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/localrtc/yatrika/internal/domain"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_\-:.]{0,63}$`)

type TelemetryRules struct {
	MaxFutureSkew time.Duration
	MaxEventAge   time.Duration
	MaxSpeedMPS   float64
	MaxJumpMeters float64
}

func DefaultTelemetryRules() TelemetryRules {
	return TelemetryRules{
		MaxFutureSkew: 2 * time.Minute,
		MaxEventAge:   24 * time.Hour,
		MaxSpeedMPS:   39.0, // ~140 km/h
		MaxJumpMeters: 2500.0,
	}
}

// ValidateID checks that identifiers are safe, bounded ASCII keys.
func ValidateID(field, value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return fmt.Errorf("%s is required", field)
	}
	if !idPattern.MatchString(value) {
		return fmt.Errorf("%s contains invalid characters or exceeds 64 bytes", field)
	}
	return nil
}

// ValidateCoordinates checks WGS-84 latitude/longitude bounds and rejects NaN/Inf/Null-Island.
func ValidateCoordinates(lat, lon float64) error {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 {
		return fmt.Errorf("latitude out of range [-90, 90]: %v", lat)
	}
	if math.IsNaN(lon) || math.IsInf(lon, 0) || lon < -180 || lon > 180 {
		return fmt.Errorf("longitude out of range [-180, 180]: %v", lon)
	}
	if lat == 0 && lon == 0 {
		return fmt.Errorf("coordinates (0, 0) rejected as invalid GPS fix")
	}
	return nil
}

// ValidateTelemetry validates and normalizes an incoming telemetry HTTP payload into a RawTelemetryEvent.
// It returns a machine-readable reason code alongside the error for metrics.
func ValidateTelemetry(p domain.TelemetryPayload, rules TelemetryRules, now time.Time, deviceID string) (domain.RawTelemetryEvent, string, error) {
	vehicleID := strings.TrimSpace(p.VehicleID)
	if err := ValidateID("vehicle_id", vehicleID); err != nil {
		return domain.RawTelemetryEvent{}, "invalid_vehicle_id", err
	}

	routeID := strings.TrimSpace(p.RouteID)
	if routeID != "" {
		if err := ValidateID("route_id", routeID); err != nil {
			return domain.RawTelemetryEvent{}, "invalid_route_id", err
		}
	}

	tripID := strings.TrimSpace(p.TripID)
	if tripID != "" {
		if err := ValidateID("trip_id", tripID); err != nil {
			return domain.RawTelemetryEvent{}, "invalid_trip_id", err
		}
	}

	eventID := strings.TrimSpace(p.EventID)
	if eventID == "" {
		eventID = "evt_" + uuid.NewString()
	} else if err := ValidateID("event_id", eventID); err != nil {
		return domain.RawTelemetryEvent{}, "invalid_event_id", err
	}

	if err := ValidateCoordinates(p.Latitude, p.Longitude); err != nil {
		return domain.RawTelemetryEvent{}, "invalid_coordinates", err
	}

	if p.RecordedAt.IsZero() {
		return domain.RawTelemetryEvent{}, "missing_timestamp", fmt.Errorf("recorded_at is required")
	}
	recordedAt := p.RecordedAt.UTC()
	if recordedAt.After(now.Add(rules.MaxFutureSkew)) {
		return domain.RawTelemetryEvent{}, "future_timestamp", fmt.Errorf("recorded_at %s exceeds allowed future skew", recordedAt.Format(time.RFC3339))
	}
	if recordedAt.Before(now.Add(-rules.MaxEventAge)) {
		return domain.RawTelemetryEvent{}, "stale_timestamp", fmt.Errorf("recorded_at %s is older than %s", recordedAt.Format(time.RFC3339), rules.MaxEventAge)
	}

	if math.IsNaN(p.Speed) || math.IsInf(p.Speed, 0) || p.Speed < 0 {
		return domain.RawTelemetryEvent{}, "invalid_speed", fmt.Errorf("speed must be a non-negative finite number")
	}
	speedUnit := strings.ToLower(strings.TrimSpace(p.SpeedUnit))
	var speedMPS, speedKMH float64
	switch speedUnit {
	case "", "kmh", "km/h":
		speedKMH = p.Speed
		speedMPS = p.Speed / 3.6
	case "mps", "m/s":
		speedMPS = p.Speed
		speedKMH = p.Speed * 3.6
	default:
		return domain.RawTelemetryEvent{}, "invalid_speed_unit", fmt.Errorf("unsupported speed_unit %q (use kmh or mps)", p.SpeedUnit)
	}
	if speedMPS > rules.MaxSpeedMPS {
		return domain.RawTelemetryEvent{}, "unreasonable_speed", fmt.Errorf("speed %.2f km/h exceeds maximum allowed %.2f km/h", speedKMH, rules.MaxSpeedMPS*3.6)
	}

	if math.IsNaN(p.Heading) || math.IsInf(p.Heading, 0) || p.Heading < 0 || p.Heading >= 360 {
		if p.Heading == 360 {
			p.Heading = 0
		} else {
			return domain.RawTelemetryEvent{}, "invalid_heading", fmt.Errorf("heading must be within [0, 360)")
		}
	}

	source := strings.ToLower(strings.TrimSpace(p.Source))
	switch source {
	case "", string(domain.SourceDevice):
		source = string(domain.SourceDevice)
	case string(domain.SourceSimulator):
		source = string(domain.SourceSimulator)
	case string(domain.SourceGTFSRT):
		source = string(domain.SourceGTFSRT)
	default:
		source = string(domain.SourceDevice)
	}

	return domain.RawTelemetryEvent{
		SchemaVersion: domain.SchemaVersion,
		EventID:       eventID,
		VehicleID:     vehicleID,
		RouteID:       routeID,
		TripID:        tripID,
		Latitude:      p.Latitude,
		Longitude:     p.Longitude,
		SpeedMPS:      math.Round(speedMPS*100) / 100,
		SpeedKMH:      math.Round(speedKMH*100) / 100,
		Heading:       math.Round(p.Heading*10) / 10,
		RecordedAt:    recordedAt,
		ReceivedAt:    now.UTC(),
		Source:        source,
		DeviceID:      deviceID,
	}, "", nil
}

// ValidateRawEvent re-validates a Kafka RawTelemetryEvent inside the worker consumer.
func ValidateRawEvent(e domain.RawTelemetryEvent, rules TelemetryRules, now time.Time) (string, error) {
	if err := ValidateID("event_id", e.EventID); err != nil {
		return "invalid_event_id", err
	}
	if err := ValidateID("vehicle_id", e.VehicleID); err != nil {
		return "invalid_vehicle_id", err
	}
	if e.RouteID != "" {
		if err := ValidateID("route_id", e.RouteID); err != nil {
			return "invalid_route_id", err
		}
	}
	if err := ValidateCoordinates(e.Latitude, e.Longitude); err != nil {
		return "invalid_coordinates", err
	}
	if e.RecordedAt.IsZero() {
		return "missing_timestamp", fmt.Errorf("recorded_at is required")
	}
	if e.RecordedAt.After(now.Add(rules.MaxFutureSkew)) {
		return "future_timestamp", fmt.Errorf("recorded_at %s exceeds future skew", e.RecordedAt.Format(time.RFC3339))
	}
	if e.SpeedMPS < 0 || math.IsNaN(e.SpeedMPS) || math.IsInf(e.SpeedMPS, 0) || e.SpeedMPS > rules.MaxSpeedMPS {
		return "unreasonable_speed", fmt.Errorf("speed_mps %.2f invalid or exceeds %.2f", e.SpeedMPS, rules.MaxSpeedMPS)
	}
	return "", nil
}
