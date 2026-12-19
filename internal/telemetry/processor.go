package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/database"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/eta"
	"github.com/localrtc/yatrika/internal/geospatial"
	"github.com/localrtc/yatrika/internal/kafka"
	"github.com/localrtc/yatrika/internal/observability"
	redisstore "github.com/localrtc/yatrika/internal/redis"
	"github.com/localrtc/yatrika/internal/validation"
)

type Processor struct {
	pool     *pgxpool.Pool
	queries  *database.Queries
	redis    *redisstore.Store
	producer kafka.Publisher
	etaEng   eta.Calculator
	cfg      config.Config
	rules    validation.TelemetryRules
	metrics  *observability.Metrics
	logger   *slog.Logger
}

func NewProcessor(
	pool *pgxpool.Pool,
	redis *redisstore.Store,
	producer kafka.Publisher,
	etaEng eta.Calculator,
	cfg config.Config,
	metrics *observability.Metrics,
	logger *slog.Logger,
) *Processor {
	return &Processor{
		pool:     pool,
		queries:  database.New(pool),
		redis:    redis,
		producer: producer,
		etaEng:   etaEng,
		cfg:      cfg,
		rules: validation.TelemetryRules{
			MaxFutureSkew: cfg.Telemetry.MaxFutureSkew,
			MaxEventAge:   cfg.Telemetry.MaxEventAge,
			MaxSpeedMPS:   cfg.Telemetry.MaxSpeedMPS,
			MaxJumpMeters: cfg.Telemetry.MaxJumpMeters,
		},
		metrics: metrics,
		logger:  logger,
	}
}

// HandleMessage consumes a raw Kafka message, retries transient errors, and sends poison messages to DLQ.
func (p *Processor) HandleMessage(ctx context.Context, topic, key string, value []byte) error {
	var raw domain.RawTelemetryEvent
	if err := json.Unmarshal(value, &raw); err != nil {
		p.logger.Warn("malformed raw telemetry JSON; routing to DLQ", "error", err, "key", key)
		return p.publishDLQ(ctx, topic, "", key, "malformed_json: "+err.Error(), 1, value)
	}

	if reason, err := validation.ValidateRawEvent(raw, p.rules, time.Now().UTC()); err != nil {
		if p.metrics != nil {
			p.metrics.TelemetryInvalidTotal.WithLabelValues(reason).Inc()
		}
		p.logger.Warn("invalid raw telemetry event; routing to DLQ", "event_id", raw.EventID, "reason", reason, "error", err)
		return p.publishDLQ(ctx, topic, raw.EventID, raw.VehicleID, reason+": "+err.Error(), 1, value)
	}

	maxRetries := p.cfg.Kafka.MaxRetries
	if maxRetries < 1 {
		maxRetries = 1
	}
	backoff := p.cfg.Kafka.RetryBackoff
	if backoff <= 0 {
		backoff = 500 * time.Millisecond
	}

	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		lastErr = p.processEvent(ctx, raw, value)
		if lastErr == nil {
			return nil
		}
		if p.metrics != nil {
			p.metrics.KafkaFailuresTotal.WithLabelValues(topic, "process").Inc()
		}
		p.logger.Warn("telemetry processing attempt failed",
			"event_id", raw.EventID,
			"vehicle_id", raw.VehicleID,
			"attempt", attempt,
			"max_retries", maxRetries,
			"error", lastErr,
		)
		if attempt < maxRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff * time.Duration(attempt)):
			}
		}
	}

	p.logger.Error("exhausted retries for telemetry event; routing to DLQ",
		"event_id", raw.EventID,
		"vehicle_id", raw.VehicleID,
		"error", lastErr,
	)
	return p.publishDLQ(ctx, topic, raw.EventID, raw.VehicleID, "retries_exhausted: "+lastErr.Error(), maxRetries, value)
}

func (p *Processor) processEvent(ctx context.Context, raw domain.RawTelemetryEvent, rawJSON []byte) error {
	now := time.Now().UTC()

	// 1. Idempotency check in PostgreSQL.
	var routePtr, tripPtr *string
	if raw.RouteID != "" {
		r := raw.RouteID
		routePtr = &r
	}
	if raw.TripID != "" {
		t := raw.TripID
		tripPtr = &t
	}
	dbStart := time.Now()
	insertedID, err := p.queries.InsertTelemetryEventIdempotent(ctx, database.InsertTelemetryEventIdempotentParams{
		EventID:    raw.EventID,
		VehicleID:  raw.VehicleID,
		RouteID:    routePtr,
		TripID:     tripPtr,
		RecordedAt: raw.RecordedAt.UTC(),
		ReceivedAt: raw.ReceivedAt.UTC(),
		Source:     raw.Source,
		Status:     "accepted",
		RawPayload: rawJSON,
	})
	p.observeDB("insert_telemetry_event", dbStart)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			if p.metrics != nil {
				p.metrics.TelemetryDuplicateTotal.Inc()
			}
			return nil // already processed idempotently
		}
		return fmt.Errorf("insert telemetry_event: %w", err)
	}
	if insertedID == "" {
		if p.metrics != nil {
			p.metrics.TelemetryDuplicateTotal.Inc()
		}
		return nil
	}

	// 2. Enrich route/trip/direction from active vehicle assignment when available.
	routeID := raw.RouteID
	tripID := raw.TripID
	directionID := 0
	assign, err := p.queries.GetActiveVehicleAssignment(ctx, raw.VehicleID)
	if err == nil {
		if routeID == "" {
			routeID = assign.RouteID
		}
		if tripID == "" && assign.TripID != nil {
			tripID = *assign.TripID
		}
		directionID = int(assign.DirectionID)
	}

	// 3. Check latest prior position for out-of-order and GPS jump detection.
	outOfOrder := false
	isAnomaly := false
	anomalyReason := ""

	prev, prevErr := p.queries.GetLatestVehiclePosition(ctx, raw.VehicleID)
	if prevErr == nil {
		if raw.RecordedAt.Before(prev.RecordedAt) {
			outOfOrder = true
		} else {
			dt := raw.RecordedAt.Sub(prev.RecordedAt).Seconds()
			distM := geospatial.HaversineMeters(
				geospatial.Point{Lat: prev.Latitude, Lon: prev.Longitude},
				geospatial.Point{Lat: raw.Latitude, Lon: raw.Longitude},
			)
			if dt > 0 && dt < 300 {
				impliedMPS := distM / dt
				if distM > p.rules.MaxJumpMeters && impliedMPS > p.rules.MaxSpeedMPS {
					isAnomaly = true
					anomalyReason = fmt.Sprintf("gps_jump_%.0fm_%.1fmps", distM, impliedMPS)
					if p.metrics != nil {
						p.metrics.TelemetryAnomalyTotal.WithLabelValues("gps_jump").Inc()
					}
				}
			}
		}
	}

	// 4. Persist historical position in PostGIS.
	var rPtr, tPtr, aPtr *string
	if routeID != "" {
		rPtr = &routeID
	}
	if tripID != "" {
		tPtr = &tripID
	}
	if anomalyReason != "" {
		aPtr = &anomalyReason
	}
	posStart := time.Now()
	if err := p.queries.InsertVehiclePosition(ctx, database.InsertVehiclePositionParams{
		EventID:       raw.EventID,
		VehicleID:     raw.VehicleID,
		RouteID:       rPtr,
		TripID:        tPtr,
		DirectionID:   int32(directionID),
		Latitude:      raw.Latitude,
		Longitude:     raw.Longitude,
		SpeedMps:      raw.SpeedMPS,
		Heading:       raw.Heading,
		RecordedAt:    raw.RecordedAt.UTC(),
		ReceivedAt:    raw.ReceivedAt.UTC(),
		IsAnomaly:     isAnomaly,
		AnomalyReason: aPtr,
		OutOfOrder:    outOfOrder,
		Source:        raw.Source,
	}); err != nil {
		return fmt.Errorf("insert vehicle_position: %w", err)
	}
	p.observeDB("insert_vehicle_position", posStart)

	// Do not overwrite newer Redis state or trigger ETAs with an out-of-order delayed event.
	if outOfOrder {
		p.logger.Debug("stored out-of-order historical telemetry without overwriting latest state",
			"vehicle_id", raw.VehicleID,
			"event_id", raw.EventID,
			"recorded_at", raw.RecordedAt,
		)
		return nil
	}

	// 5. Calculate ETA predictions if route is known and not an anomaly.
	var offRouteMeters float64
	var etaRes eta.Result
	if routeID != "" && !isAnomaly {
		etaStart := time.Now()
		etaRes = p.computeETA(ctx, raw, routeID, tripID, directionID, now)
		if p.metrics != nil {
			p.metrics.ETACalculationDuration.Observe(time.Since(etaStart).Seconds())
		}
		offRouteMeters = etaRes.OffRouteMeters
	}

	// 6. Update Redis latest vehicle state (never overwrite newer timestamp).
	status := "live"
	isStale := now.Sub(raw.RecordedAt) > p.cfg.Telemetry.StaleThreshold
	if isStale {
		status = "stale"
	} else if etaRes.Reason == "off_route" {
		status = "off_route"
	}
	liveState := domain.LiveVehicleState{
		VehicleID:     raw.VehicleID,
		RouteID:       routeID,
		TripID:        tripID,
		DirectionID:   directionID,
		Latitude:      raw.Latitude,
		Longitude:     raw.Longitude,
		SpeedMPS:      raw.SpeedMPS,
		SpeedKMH:      raw.SpeedKMH,
		Heading:       raw.Heading,
		RecordedAt:    raw.RecordedAt.UTC(),
		UpdatedAt:     now,
		Status:        status,
		IsStale:       isStale,
		IsAnomaly:     isAnomaly,
		AnomalyReason: anomalyReason,
		Source:        raw.Source,
	}
	if err := p.redis.SetVehicleLatest(ctx, liveState); err != nil {
		return fmt.Errorf("redis set vehicle latest: %w", err)
	}

	// 7. Broadcast live vehicle update over Redis Pub/Sub (scoped channels).
	posEvt := domain.LiveBroadcastEvent{
		Event: "vehicle_position_updated",
		Data:  liveState,
	}
	_ = p.redis.PublishEvent(ctx, redisstore.ChannelVehicle(raw.VehicleID), posEvt)
	if routeID != "" {
		_ = p.redis.PublishEvent(ctx, redisstore.ChannelRoute(routeID), posEvt)
	}

	// 8. Persist & broadcast ETA predictions.
	if len(etaRes.Predictions) > 0 {
		for _, pred := range etaRes.Predictions {
			var pTrip *string
			if pred.TripID != "" {
				t := pred.TripID
				pTrip = &t
			}
			if err := p.queries.UpsertArrivalPrediction(ctx, database.UpsertArrivalPredictionParams{
				StopID:          pred.StopID,
				VehicleID:       pred.VehicleID,
				RouteID:         pred.RouteID,
				TripID:          pTrip,
				EtaSeconds:      int32(pred.ETASeconds),
				DistanceMeters:  pred.DistanceMeters,
				Confidence:      string(pred.Confidence),
				Source:          string(pred.Source),
				TelemetrySource: pred.TelemetrySource,
				UpdatedAt:       pred.UpdatedAt,
			}); err != nil {
				p.logger.Warn("failed to upsert arrival prediction", "stop_id", pred.StopID, "error", err)
				continue
			}
			_ = p.redis.MergeStopArrival(ctx, pred.StopID, pred)

			arrEvt := domain.LiveBroadcastEvent{
				Event: "arrival_predictions_updated",
				Data:  pred,
			}
			_ = p.redis.PublishEvent(ctx, redisstore.ChannelStop(pred.StopID), arrEvt)
			_ = p.redis.PublishEvent(ctx, redisstore.ChannelRoute(pred.RouteID), arrEvt)

			if p.producer != nil {
				_ = p.producer.PublishJSON(ctx, p.cfg.Kafka.ArrivalsTopic, pred.StopID, domain.ArrivalsEvent{
					SchemaVersion: domain.SchemaVersion,
					RouteID:       pred.RouteID,
					VehicleID:     pred.VehicleID,
					StopID:        pred.StopID,
					Predictions:   []domain.ArrivalPrediction{pred},
					UpdatedAt:     now,
				})
			}
		}
	}

	// 9. Publish processed telemetry event to Kafka.
	if p.producer != nil {
		processed := domain.ProcessedTelemetryEvent{
			SchemaVersion:  domain.SchemaVersion,
			EventID:        raw.EventID,
			VehicleID:      raw.VehicleID,
			RouteID:        routeID,
			TripID:         tripID,
			DirectionID:    directionID,
			Latitude:       raw.Latitude,
			Longitude:      raw.Longitude,
			SpeedMPS:       raw.SpeedMPS,
			SpeedKMH:       raw.SpeedKMH,
			Heading:        raw.Heading,
			RecordedAt:     raw.RecordedAt.UTC(),
			ProcessedAt:    now,
			Source:         raw.Source,
			IsAnomaly:      isAnomaly,
			AnomalyReason:  anomalyReason,
			OutOfOrder:     outOfOrder,
			OffRouteMeters: offRouteMeters,
		}
		if err := p.producer.PublishJSON(ctx, p.cfg.Kafka.ProcessedTopic, raw.VehicleID, processed); err != nil {
			p.logger.Warn("failed to publish processed telemetry event", "event_id", raw.EventID, "error", err)
		}
	}

	return nil
}

func (p *Processor) computeETA(ctx context.Context, raw domain.RawTelemetryEvent, routeID, tripID string, directionID int, now time.Time) eta.Result {
	routeRow, err := p.queries.GetRouteByID(ctx, routeID)
	if err != nil {
		return eta.Result{Reason: "route_not_found"}
	}
	stopRows, err := p.queries.ListRouteStops(ctx, database.ListRouteStopsParams{
		RouteID:     routeID,
		DirectionID: int32(directionID),
	})
	if err != nil || len(stopRows) == 0 {
		// Fall back to direction 0 if direction 1 stops aren't defined.
		stopRows, err = p.queries.ListRouteStops(ctx, database.ListRouteStopsParams{
			RouteID:     routeID,
			DirectionID: 0,
		})
		if err != nil || len(stopRows) == 0 {
			return eta.Result{Reason: "no_route_stops"}
		}
	}

	stops := make([]eta.RouteStop, len(stopRows))
	for i, s := range stopRows {
		stops[i] = eta.RouteStop{
			StopID:            s.StopID,
			StopName:          s.StopName,
			StopSequence:      int(s.StopSequence),
			Lat:               s.Latitude,
			Lon:               s.Longitude,
			ShapeDistTraveled: s.ShapeDistTraveled,
		}
	}

	shapeRows, _ := p.queries.ListShapePointsByRoute(ctx, database.ListShapePointsByRouteParams{
		RouteID:     routeID,
		DirectionID: int32(directionID),
	})
	var shape []geospatial.Point
	if len(shapeRows) >= 2 {
		shape = make([]geospatial.Point, len(shapeRows))
		for i, pt := range shapeRows {
			shape[i] = geospatial.Point{Lat: pt.Latitude, Lon: pt.Longitude}
		}
	}

	recentRows, _ := p.queries.ListRecentVehiclePositions(ctx, database.ListRecentVehiclePositionsParams{
		VehicleID: raw.VehicleID,
		Limit:     6,
	})
	speeds := make([]eta.SpeedSample, 0, len(recentRows))
	for _, r := range recentRows {
		speeds = append(speeds, eta.SpeedSample{
			SpeedMPS:   r.SpeedMps,
			RecordedAt: r.RecordedAt,
		})
	}

	return p.etaEng.CalculateLive(eta.LiveInput{
		VehicleID:       raw.VehicleID,
		RouteID:         routeID,
		RouteShortName:  routeRow.RouteShortName,
		TripID:          tripID,
		Lat:             raw.Latitude,
		Lon:             raw.Longitude,
		SpeedMPS:        raw.SpeedMPS,
		Heading:         raw.Heading,
		RecordedAt:      raw.RecordedAt,
		Now:             now,
		TelemetrySource: raw.Source,
		Stops:           stops,
		Shape:           shape,
		RecentSpeeds:    speeds,
	})
}

func (p *Processor) publishDLQ(ctx context.Context, topic, eventID, vehicleID, reason string, attempts int, raw []byte) error {
	if p.metrics != nil {
		p.metrics.KafkaDLQTotal.Inc()
	}
	if p.producer == nil {
		return nil
	}
	key := vehicleID
	if key == "" {
		key = eventID
	}
	env := domain.DLQEnvelope{
		SchemaVersion: domain.SchemaVersion,
		OriginalTopic: topic,
		EventID:       eventID,
		VehicleID:     vehicleID,
		FailureReason: reason,
		Attempts:      attempts,
		FailedAt:      time.Now().UTC(),
		RawPayload:    string(raw),
	}
	return p.producer.PublishJSON(ctx, p.cfg.Kafka.DLQTopic, key, env)
}

func (p *Processor) observeDB(op string, start time.Time) {
	if p.metrics != nil {
		p.metrics.DBQueryDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	}
}
