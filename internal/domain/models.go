package domain

import (
	"errors"
	"time"
)

// SchemaVersion identifies the versioned contract for Kafka/JSON payloads.
const SchemaVersion = "v1"

// ServiceStatus represents derived route availability — never invented.
type ServiceStatus string

const (
	ServiceStatusActive             ServiceStatus = "ACTIVE"
	ServiceStatusLimitedService     ServiceStatus = "LIMITED_SERVICE"
	ServiceStatusNoLiveData         ServiceStatus = "NO_LIVE_DATA"
	ServiceStatusNoScheduledService ServiceStatus = "NO_SCHEDULED_SERVICE"
)

// PredictionSource distinguishes live GPS ETAs from timetable estimates.
type PredictionSource string

const (
	SourceLiveGPS   PredictionSource = "live_gps"
	SourceSchedule  PredictionSource = "schedule"
	SourceDevice    PredictionSource = "device_gps"
	SourceSimulator PredictionSource = "simulator"
	SourceGTFSRT    PredictionSource = "gtfs_rt"
)

// Confidence expresses explicit reliability rules for ETA predictions.
type Confidence string

const (
	ConfidenceHigh   Confidence = "high"
	ConfidenceMedium Confidence = "medium"
	ConfidenceLow    Confidence = "low"
)

var (
	ErrNotFound     = errors.New("resource not found")
	ErrConflict     = errors.New("resource conflict")
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
	ErrInvalidInput = errors.New("invalid input")
)

// TelemetryPayload matches the ingestion HTTP request contract.
type TelemetryPayload struct {
	EventID    string    `json:"event_id"`
	VehicleID  string    `json:"vehicle_id"`
	RouteID    string    `json:"route_id,omitempty"`
	TripID     string    `json:"trip_id,omitempty"`
	Latitude   float64   `json:"latitude"`
	Longitude  float64   `json:"longitude"`
	Speed      float64   `json:"speed"`             // km/h from GPS devices (or converted carefully)
	SpeedUnit  string    `json:"speed_unit,omitempty"` // "kmh" (default) or "mps"
	Heading    float64   `json:"heading"`
	RecordedAt time.Time `json:"recorded_at"`
	Source     string    `json:"source,omitempty"`
}

// RawTelemetryEvent is the versioned Kafka payload on rtc.vehicle.position.raw.v1.
type RawTelemetryEvent struct {
	SchemaVersion string    `json:"schema_version"`
	EventID       string    `json:"event_id"`
	VehicleID     string    `json:"vehicle_id"`
	RouteID       string    `json:"route_id,omitempty"`
	TripID        string    `json:"trip_id,omitempty"`
	Latitude      float64   `json:"latitude"`
	Longitude     float64   `json:"longitude"`
	SpeedMPS      float64   `json:"speed_mps"`
	SpeedKMH      float64   `json:"speed_kmh"`
	Heading       float64   `json:"heading"`
	RecordedAt    time.Time `json:"recorded_at"`
	ReceivedAt    time.Time `json:"received_at"`
	Source        string    `json:"source"`
	DeviceID      string    `json:"device_id,omitempty"`
}

// ProcessedTelemetryEvent is published on rtc.vehicle.position.processed.v1.
type ProcessedTelemetryEvent struct {
	SchemaVersion  string    `json:"schema_version"`
	EventID        string    `json:"event_id"`
	VehicleID      string    `json:"vehicle_id"`
	RouteID        string    `json:"route_id,omitempty"`
	TripID         string    `json:"trip_id,omitempty"`
	DirectionID    int       `json:"direction_id"`
	Latitude       float64   `json:"latitude"`
	Longitude      float64   `json:"longitude"`
	SpeedMPS       float64   `json:"speed_mps"`
	SpeedKMH       float64   `json:"speed_kmh"`
	Heading        float64   `json:"heading"`
	RecordedAt     time.Time `json:"recorded_at"`
	ProcessedAt    time.Time `json:"processed_at"`
	Source         string    `json:"source"`
	IsAnomaly      bool      `json:"is_anomaly"`
	AnomalyReason  string    `json:"anomaly_reason,omitempty"`
	OutOfOrder     bool      `json:"out_of_order"`
	OffRouteMeters float64   `json:"off_route_meters,omitempty"`
}

// DLQEnvelope wraps failed Kafka events on rtc.vehicle.position.dlq.v1.
type DLQEnvelope struct {
	SchemaVersion string    `json:"schema_version"`
	OriginalTopic string    `json:"original_topic"`
	EventID       string    `json:"event_id,omitempty"`
	VehicleID     string    `json:"vehicle_id,omitempty"`
	FailureReason string    `json:"failure_reason"`
	Attempts      int       `json:"attempts"`
	FailedAt      time.Time `json:"failed_at"`
	RawPayload    string    `json:"raw_payload"`
}

// LiveVehicleState is stored in Redis at vehicle:{vehicle_id}:latest.
type LiveVehicleState struct {
	VehicleID     string    `json:"vehicle_id"`
	RouteID       string    `json:"route_id,omitempty"`
	TripID        string    `json:"trip_id,omitempty"`
	DirectionID   int       `json:"direction_id"`
	Latitude      float64   `json:"latitude"`
	Longitude     float64   `json:"longitude"`
	SpeedMPS      float64   `json:"speed_mps"`
	SpeedKMH      float64   `json:"speed_kmh"`
	Heading       float64   `json:"heading"`
	RecordedAt    time.Time `json:"recorded_at"`
	UpdatedAt     time.Time `json:"updated_at"`
	Status        string    `json:"status"` // "live", "stale", "off_route"
	IsStale       bool      `json:"is_stale"`
	IsAnomaly     bool      `json:"is_anomaly"`
	AnomalyReason string    `json:"anomaly_reason,omitempty"`
	Source        string    `json:"source"`
}

// ArrivalPrediction is returned by REST APIs, cached in Redis, and sent on Kafka/WS.
type ArrivalPrediction struct {
	StopID          string           `json:"stop_id"`
	StopName        string           `json:"stop_name,omitempty"`
	VehicleID       string           `json:"vehicle_id,omitempty"`
	RouteID         string           `json:"route_id"`
	RouteShortName  string           `json:"route_short_name,omitempty"`
	TripID          string           `json:"trip_id,omitempty"`
	ETASeconds      int              `json:"eta_seconds"`
	DistanceMeters  float64          `json:"distance_meters,omitempty"`
	Confidence      Confidence       `json:"confidence"`
	Source          PredictionSource `json:"source"`
	TelemetrySource string           `json:"telemetry_source,omitempty"`
	UpdatedAt       time.Time        `json:"updated_at"`
	ArrivalTime     time.Time        `json:"arrival_time,omitempty"`
}

// ArrivalsEvent is published on rtc.vehicle.arrivals.v1.
type ArrivalsEvent struct {
	SchemaVersion string              `json:"schema_version"`
	RouteID       string              `json:"route_id"`
	VehicleID     string              `json:"vehicle_id"`
	StopID        string              `json:"stop_id"`
	Predictions   []ArrivalPrediction `json:"predictions"`
	UpdatedAt     time.Time           `json:"updated_at"`
}

// ServiceAlert represents a transit disruption or notice.
type ServiceAlert struct {
	AlertID     string     `json:"alert_id"`
	RouteID     string     `json:"route_id,omitempty"`
	StopID      string     `json:"stop_id,omitempty"`
	Severity    string     `json:"severity"` // "info", "warning", "severe"
	Header      string     `json:"header"`
	Description string     `json:"description"`
	StartsAt    time.Time  `json:"starts_at"`
	EndsAt      *time.Time `json:"ends_at,omitempty"`
	IsActive    bool       `json:"is_active"`
	Source      string     `json:"source"`
	CreatedAt   time.Time  `json:"created_at"`
}

// ServiceAlertEvent is published on rtc.service.alerts.v1.
type ServiceAlertEvent struct {
	SchemaVersion string       `json:"schema_version"`
	Action        string       `json:"action"` // "created", "deactivated"
	Alert         ServiceAlert `json:"alert"`
	EmittedAt     time.Time    `json:"emitted_at"`
}

// LiveBroadcastEvent is the envelope sent over Redis Pub/Sub and WebSockets.
type LiveBroadcastEvent struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

// RouteSummary enriches a route with derived availability status.
type RouteSummary struct {
	RouteID             string        `json:"route_id"`
	AgencyID            string        `json:"agency_id"`
	RouteShortName      string        `json:"route_short_name"`
	RouteLongName       string        `json:"route_long_name"`
	Origin              string        `json:"origin"`
	Destination         string        `json:"destination"`
	RouteType           int           `json:"route_type"`
	Color               string        `json:"color,omitempty"`
	ServiceStatus       ServiceStatus `json:"service_status"`
	ActiveVehicleCount  int           `json:"active_vehicle_count"`
	StaleVehicleCount   int           `json:"stale_vehicle_count"`
	ScheduledTripCount  int           `json:"scheduled_trip_count"`
	StopCount           int           `json:"stop_count"`
	LastTelemetryUpdate *time.Time    `json:"last_telemetry_update,omitempty"`
}

// StopDTO represents a stop returned by public APIs.
type StopDTO struct {
	StopID         string  `json:"stop_id"`
	StopCode       string  `json:"stop_code,omitempty"`
	StopName       string  `json:"stop_name"`
	Latitude       float64 `json:"latitude"`
	Longitude      float64 `json:"longitude"`
	ZoneID         string  `json:"zone_id,omitempty"`
	DistanceMeters float64 `json:"distance_meters,omitempty"`
}

// RouteStopDTO represents an ordered stop along a route.
type RouteStopDTO struct {
	RouteID           string  `json:"route_id"`
	DirectionID       int     `json:"direction_id"`
	StopSequence      int     `json:"stop_sequence"`
	StopID            string  `json:"stop_id"`
	StopCode          string  `json:"stop_code,omitempty"`
	StopName          string  `json:"stop_name"`
	Latitude          float64 `json:"latitude"`
	Longitude         float64 `json:"longitude"`
	ShapeDistTraveled float64 `json:"shape_dist_traveled,omitempty"`
}

// VehiclePositionHistoryDTO represents a durable historical GPS point.
type VehiclePositionHistoryDTO struct {
	EventID       string    `json:"event_id"`
	VehicleID     string    `json:"vehicle_id"`
	RouteID       string    `json:"route_id,omitempty"`
	TripID        string    `json:"trip_id,omitempty"`
	Latitude      float64   `json:"latitude"`
	Longitude     float64   `json:"longitude"`
	SpeedMPS      float64   `json:"speed_mps"`
	SpeedKMH      float64   `json:"speed_kmh"`
	Heading       float64   `json:"heading"`
	RecordedAt    time.Time `json:"recorded_at"`
	ReceivedAt    time.Time `json:"received_at"`
	IsAnomaly     bool      `json:"is_anomaly"`
	AnomalyReason string    `json:"anomaly_reason,omitempty"`
	Source        string    `json:"source"`
}

// Pagination response helper.
type PaginatedResponse[T any] struct {
	Items  []T `json:"items"`
	Total  int `json:"total"`
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

// APIError is the standardized JSON error format across the REST API.
type APIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}
