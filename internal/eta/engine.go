package eta

import (
	"math"
	"sort"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/geospatial"
)

// Calculator defines the deterministic ETA computation boundary.
type Calculator interface {
	CalculateLive(input LiveInput) Result
	CalculateScheduleFallback(stopID, stopName, routeID, routeShortName string, scheduled []ScheduledStop, now time.Time) []domain.ArrivalPrediction
}

// RouteStop represents an ordered stop along a route corridor.
type RouteStop struct {
	StopID            string
	StopName          string
	StopSequence      int
	Lat               float64
	Lon               float64
	ShapeDistTraveled float64
}

// SpeedSample represents a recent non-anomalous observation for EMA smoothing.
type SpeedSample struct {
	SpeedMPS   float64
	RecordedAt time.Time
}

// LiveInput contains all inputs for deterministic ETA calculation.
type LiveInput struct {
	VehicleID       string
	RouteID         string
	RouteShortName  string
	TripID          string
	Lat             float64
	Lon             float64
	SpeedMPS        float64
	Heading         float64
	RecordedAt      time.Time
	Now             time.Time
	TelemetrySource string
	IsAnomaly       bool
	Stops           []RouteStop
	Shape           []geospatial.Point // optional detailed route shape
	RecentSpeeds    []SpeedSample    // chronological or reverse; sorted internally
}

// Result encapsulates calculated predictions plus matching diagnostics.
type Result struct {
	Predictions    []domain.ArrivalPrediction
	OffRouteMeters float64
	ProgressMeters float64
	EffectiveSpeed float64
	MatchedRoute   bool
	Reason         string // populated when skipped (e.g., "stale_telemetry", "off_route")
}

// ScheduledStop represents a scheduled arrival time in seconds since service midnight.
type ScheduledStop struct {
	TripID         string
	ArrivalTimeSec int
}

type Engine struct {
	cfg            config.ETAConfig
	staleThreshold time.Duration
}

func NewEngine(cfg config.ETAConfig, staleThreshold time.Duration) *Engine {
	if cfg.DefaultSpeedMPS <= 0 {
		cfg.DefaultSpeedMPS = 7.5
	}
	if cfg.MinMovingSpeedMPS <= 0 {
		cfg.MinMovingSpeedMPS = 1.5
	}
	if cfg.MaxSpeedMPS <= 0 {
		cfg.MaxSpeedMPS = 22.2
	}
	if cfg.EMAAlpha <= 0 || cfg.EMAAlpha > 1 {
		cfg.EMAAlpha = 0.4
	}
	if cfg.MaxOffRouteMeters <= 0 {
		cfg.MaxOffRouteMeters = 1000.0
	}
	if staleThreshold <= 0 {
		staleThreshold = 3 * time.Minute
	}
	return &Engine{cfg: cfg, staleThreshold: staleThreshold}
}

// CalculateLive computes deterministic arrival predictions for upcoming stops along a route.
func (e *Engine) CalculateLive(input LiveInput) Result {
	if input.IsAnomaly {
		return Result{Reason: "gps_anomaly"}
	}
	if len(input.Stops) == 0 {
		return Result{Reason: "no_route_stops"}
	}
	age := input.Now.Sub(input.RecordedAt)
	if age < 0 {
		age = 0
	}
	if age > e.staleThreshold {
		return Result{Reason: "stale_telemetry"}
	}

	hasShape := len(input.Shape) >= 2
	polyline := input.Shape
	if !hasShape {
		polyline = make([]geospatial.Point, len(input.Stops))
		for i, s := range input.Stops {
			polyline[i] = geospatial.Point{Lat: s.Lat, Lon: s.Lon}
		}
	}

	vehPt := geospatial.Point{Lat: input.Lat, Lon: input.Lon}
	vehMatch, ok := geospatial.MatchPointToPolyline(vehPt, polyline)
	if !ok {
		return Result{Reason: "route_match_failed"}
	}

	if vehMatch.CrossTrackM > e.cfg.MaxOffRouteMeters {
		return Result{
			OffRouteMeters: round1(vehMatch.CrossTrackM),
			ProgressMeters: round1(vehMatch.DistanceAlongM),
			MatchedRoute:   false,
			Reason:         "off_route",
		}
	}

	// Build distance-along-route for each ordered stop.
	stopDists := make([]float64, len(input.Stops))
	for i, s := range input.Stops {
		m, ok := geospatial.MatchPointToPolyline(geospatial.Point{Lat: s.Lat, Lon: s.Lon}, polyline)
		if ok {
			stopDists[i] = m.DistanceAlongM
		} else {
			stopDists[i] = s.ShapeDistTraveled
		}
	}

	effectiveSpeed, isStoppedOrSlow := e.smoothSpeed(input.SpeedMPS, input.RecentSpeeds)
	preds := make([]domain.ArrivalPrediction, 0, len(input.Stops))
	intermediateStops := 0

	// Allow a small behind-buffer (25m) so a bus arriving right at a stop still predicts ~0s.
	const arrivalToleranceM = 25.0

	for i, stop := range input.Stops {
		remaining := stopDists[i] - vehMatch.DistanceAlongM
		if remaining < -arrivalToleranceM {
			continue // stop already passed
		}
		if remaining < 0 {
			remaining = 0
		}

		// Travel time + dwell buffer at each preceding upcoming stop.
		travelSec := remaining / effectiveSpeed
		dwellSec := float64(intermediateStops * e.cfg.DwellTimeSeconds)
		etaSec := int(math.Round(travelSec + dwellSec))
		if etaSec < 0 {
			etaSec = 0
		}

		conf := e.classifyConfidence(age, vehMatch.CrossTrackM, hasShape, isStoppedOrSlow, len(input.RecentSpeeds))
		telSource := input.TelemetrySource
		if telSource == "" {
			telSource = string(domain.SourceDevice)
		}

		preds = append(preds, domain.ArrivalPrediction{
			StopID:          stop.StopID,
			StopName:        stop.StopName,
			VehicleID:       input.VehicleID,
			RouteID:         input.RouteID,
			RouteShortName:  input.RouteShortName,
			TripID:          input.TripID,
			ETASeconds:      etaSec,
			DistanceMeters:  round1(remaining),
			Confidence:      conf,
			Source:          domain.SourceLiveGPS,
			TelemetrySource: telSource,
			UpdatedAt:       input.Now.UTC(),
			ArrivalTime:     input.Now.UTC().Add(time.Duration(etaSec) * time.Second),
		})
		intermediateStops++
	}

	return Result{
		Predictions:    preds,
		OffRouteMeters: round1(vehMatch.CrossTrackM),
		ProgressMeters: round1(vehMatch.DistanceAlongM),
		EffectiveSpeed: round2(effectiveSpeed),
		MatchedRoute:   true,
	}
}

func (e *Engine) smoothSpeed(current float64, history []SpeedSample) (float64, bool) {
	samples := make([]SpeedSample, 0, len(history)+1)
	for _, h := range history {
		if h.SpeedMPS >= 0 && !math.IsNaN(h.SpeedMPS) && !math.IsInf(h.SpeedMPS, 0) {
			samples = append(samples, h)
		}
	}
	sort.Slice(samples, func(i, j int) bool {
		return samples[i].RecordedAt.Before(samples[j].RecordedAt)
	})

	ema := e.cfg.DefaultSpeedMPS
	initialized := false
	for _, s := range samples {
		v := clamp(s.SpeedMPS, 0, e.cfg.MaxSpeedMPS)
		if !initialized {
			ema = v
			initialized = true
		} else {
			ema = e.cfg.EMAAlpha*v + (1-e.cfg.EMAAlpha)*ema
		}
	}

	curr := clamp(current, 0, e.cfg.MaxSpeedMPS)
	if !initialized {
		ema = curr
	} else {
		ema = e.cfg.EMAAlpha*curr + (1-e.cfg.EMAAlpha)*ema
	}

	// If the bus is stopped or crawling, blend toward default urban speed so ETA doesn't go to infinity.
	isSlow := curr < e.cfg.MinMovingSpeedMPS || ema < e.cfg.MinMovingSpeedMPS
	if isSlow {
		blended := math.Max(ema, e.cfg.DefaultSpeedMPS*0.65)
		return clamp(blended, e.cfg.MinMovingSpeedMPS, e.cfg.MaxSpeedMPS), true
	}
	return clamp(ema, e.cfg.MinMovingSpeedMPS, e.cfg.MaxSpeedMPS), false
}

func (e *Engine) classifyConfidence(age time.Duration, offRouteM float64, hasShape, isSlow bool, historyCount int) domain.Confidence {
	if age <= 30*time.Second && offRouteM <= 100 && hasShape && !isSlow && historyCount >= 2 {
		return domain.ConfidenceHigh
	}
	if age <= 90*time.Second && offRouteM <= 300 && !isSlow {
		return domain.ConfidenceMedium
	}
	return domain.ConfidenceLow
}

// CalculateScheduleFallback produces explicitly-labeled timetable predictions when live GPS is unavailable.
func (e *Engine) CalculateScheduleFallback(stopID, stopName, routeID, routeShortName string, scheduled []ScheduledStop, now time.Time) []domain.ArrivalPrediction {
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	nowSec := int(now.Sub(midnight).Seconds())

	preds := make([]domain.ArrivalPrediction, 0, len(scheduled))
	for _, s := range scheduled {
		diff := s.ArrivalTimeSec - nowSec
		if diff < -60 {
			continue
		}
		if diff < 0 {
			diff = 0
		}
		preds = append(preds, domain.ArrivalPrediction{
			StopID:         stopID,
			StopName:       stopName,
			RouteID:        routeID,
			RouteShortName: routeShortName,
			TripID:         s.TripID,
			ETASeconds:     diff,
			Confidence:     domain.ConfidenceLow,
			Source:         domain.SourceSchedule,
			UpdatedAt:      now.UTC(),
			ArrivalTime:    midnight.Add(time.Duration(s.ArrivalTimeSec) * time.Second).UTC(),
		})
	}
	sort.Slice(preds, func(i, j int) bool {
		return preds[i].ETASeconds < preds[j].ETASeconds
	})
	return preds
}

func clamp(v, minV, maxV float64) float64 {
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round2(v float64) float64 { return math.Round(v*100) / 100 }
