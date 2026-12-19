package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/localrtc/yatrika/internal/authentication"
	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/database"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/eta"
	"github.com/localrtc/yatrika/internal/gtfs"
	"github.com/localrtc/yatrika/internal/kafka"
	"github.com/localrtc/yatrika/internal/observability"
	redisstore "github.com/localrtc/yatrika/internal/redis"
	"github.com/localrtc/yatrika/internal/validation"
)

type TransitService struct {
	pool     *pgxpool.Pool
	queries  *database.Queries
	redis    *redisstore.Store
	producer kafka.Publisher
	importer *gtfs.Importer
	etaEng   eta.Calculator
	cfg      config.Config
	rules    validation.TelemetryRules
	metrics  *observability.Metrics
}

func NewTransitService(
	pool *pgxpool.Pool,
	redis *redisstore.Store,
	producer kafka.Publisher,
	cfg config.Config,
	metrics *observability.Metrics,
) *TransitService {
	return &TransitService{
		pool:     pool,
		queries:  database.New(pool),
		redis:    redis,
		producer: producer,
		importer: gtfs.NewImporter(pool),
		etaEng:   eta.NewEngine(cfg.ETA, cfg.Telemetry.StaleThreshold),
		cfg:      cfg,
		rules: validation.TelemetryRules{
			MaxFutureSkew: cfg.Telemetry.MaxFutureSkew,
			MaxEventAge:   cfg.Telemetry.MaxEventAge,
			MaxSpeedMPS:   cfg.Telemetry.MaxSpeedMPS,
			MaxJumpMeters: cfg.Telemetry.MaxJumpMeters,
		},
		metrics: metrics,
	}
}

func (s *TransitService) DeriveServiceStatus(activeLive, staleCount, scheduledTrips int) domain.ServiceStatus {
	if activeLive > 0 {
		if scheduledTrips >= 4 && activeLive < (scheduledTrips+1)/4 {
			return domain.ServiceStatusLimitedService
		}
		return domain.ServiceStatusActive
	}
	if scheduledTrips > 0 || staleCount > 0 {
		return domain.ServiceStatusNoLiveData
	}
	return domain.ServiceStatusNoScheduledService
}

func (s *TransitService) ListRoutes(ctx context.Context, search string, limit, offset int) (domain.PaginatedResponse[domain.RouteSummary], error) {
	rows, err := s.queries.ListRoutes(ctx, database.ListRoutesParams{
		Column1: search,
		Limit:   int32(limit),
		Offset:  int32(offset),
	})
	if err != nil {
		return domain.PaginatedResponse[domain.RouteSummary]{}, err
	}
	total, err := s.queries.CountRoutes(ctx, search)
	if err != nil {
		return domain.PaginatedResponse[domain.RouteSummary]{}, err
	}

	now := time.Now().UTC()
	items := make([]domain.RouteSummary, 0, len(rows))
	for _, r := range rows {
		vehicles, _ := s.GetRouteVehicles(ctx, r.RouteID, now)
		active, stale, lastUpdate := summarizeVehicles(vehicles)
		color := ""
		if r.Color != nil {
			color = *r.Color
		}
		items = append(items, domain.RouteSummary{
			RouteID:             r.RouteID,
			AgencyID:            r.AgencyID,
			RouteShortName:      r.RouteShortName,
			RouteLongName:       r.RouteLongName,
			Origin:              r.Origin,
			Destination:         r.Destination,
			RouteType:           int(r.RouteType),
			Color:               color,
			ServiceStatus:       s.DeriveServiceStatus(active, stale, int(r.TripCount)),
			ActiveVehicleCount:  active,
			StaleVehicleCount:   stale,
			ScheduledTripCount:  int(r.TripCount),
			StopCount:           int(r.StopCount),
			LastTelemetryUpdate: lastUpdate,
		})
	}
	return domain.PaginatedResponse[domain.RouteSummary]{
		Items:  items,
		Total:  int(total),
		Limit:  limit,
		Offset: offset,
	}, nil
}

func (s *TransitService) GetRoute(ctx context.Context, routeID string) (*domain.RouteSummary, error) {
	r, err := s.queries.GetRouteByID(ctx, routeID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	vehicles, _ := s.GetRouteVehicles(ctx, r.RouteID, time.Now().UTC())
	active, stale, lastUpdate := summarizeVehicles(vehicles)
	color := ""
	if r.Color != nil {
		color = *r.Color
	}
	return &domain.RouteSummary{
		RouteID:             r.RouteID,
		AgencyID:            r.AgencyID,
		RouteShortName:      r.RouteShortName,
		RouteLongName:       r.RouteLongName,
		Origin:              r.Origin,
		Destination:         r.Destination,
		RouteType:           int(r.RouteType),
		Color:               color,
		ServiceStatus:       s.DeriveServiceStatus(active, stale, int(r.TripCount)),
		ActiveVehicleCount:  active,
		StaleVehicleCount:   stale,
		ScheduledTripCount:  int(r.TripCount),
		StopCount:           int(r.StopCount),
		LastTelemetryUpdate: lastUpdate,
	}, nil
}

func (s *TransitService) GetRouteStops(ctx context.Context, routeID string, directionID int) ([]domain.RouteStopDTO, error) {
	if _, err := s.queries.GetRouteByID(ctx, routeID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	rows, err := s.queries.ListRouteStops(ctx, database.ListRouteStopsParams{
		RouteID:     routeID,
		DirectionID: int32(directionID),
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.RouteStopDTO, 0, len(rows))
	for _, r := range rows {
		code := ""
		if r.StopCode != nil {
			code = *r.StopCode
		}
		out = append(out, domain.RouteStopDTO{
			RouteID:           r.RouteID,
			DirectionID:       int(r.DirectionID),
			StopSequence:      int(r.StopSequence),
			StopID:            r.StopID,
			StopCode:          code,
			StopName:          r.StopName,
			Latitude:          r.Latitude,
			Longitude:         r.Longitude,
			ShapeDistTraveled: r.ShapeDistTraveled,
		})
	}
	return out, nil
}

func (s *TransitService) GetRouteVehicles(ctx context.Context, routeID string, now time.Time) ([]domain.LiveVehicleState, error) {
	if s.redis != nil {
		if live, err := s.redis.ListRouteVehicles(ctx, routeID, now); err == nil && len(live) > 0 {
			return live, nil
		}
	}
	// Fallback to PostgreSQL recent positions if Redis cache is cold.
	since := now.Add(-s.cfg.Redis.VehicleTTL)
	rows, err := s.queries.ListLatestPositionsByRoute(ctx, database.ListLatestPositionsByRouteParams{
		RouteID:    &routeID,
		RecordedAt: since,
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.LiveVehicleState, 0, len(rows))
	for _, r := range rows {
		out = append(out, liveFromRow(r.VehicleID, r.RouteID, r.TripID, int(r.DirectionID), r.Latitude, r.Longitude, r.SpeedMps, r.Heading, r.RecordedAt, r.IsAnomaly, r.AnomalyReason, r.Source, now, s.cfg.Telemetry.StaleThreshold))
	}
	return out, nil
}

func (s *TransitService) GetRouteArrivals(ctx context.Context, routeID string) ([]domain.ArrivalPrediction, error) {
	if _, err := s.queries.GetRouteByID(ctx, routeID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	now := time.Now().UTC()
	since := now.Add(-s.cfg.Telemetry.StaleThreshold)
	rows, err := s.queries.ListArrivalPredictionsByRoute(ctx, database.ListArrivalPredictionsByRouteParams{
		RouteID:   routeID,
		UpdatedAt: since,
		Limit:     100,
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.ArrivalPrediction, 0, len(rows))
	for _, r := range rows {
		out = append(out, predFromDB(r.StopID, r.StopName, r.VehicleID, r.RouteID, r.RouteShortName, r.TripID, int(r.EtaSeconds), r.DistanceMeters, r.Confidence, r.Source, r.TelemetrySource, r.UpdatedAt))
	}
	// If no live GPS predictions exist, attach clearly-labeled schedule estimates.
	if len(out) == 0 {
		out = s.scheduleFallbackForRoute(ctx, routeID, now)
	}
	return out, nil
}

func (s *TransitService) ListStops(ctx context.Context, search string, lat, lon, radiusM *float64, limit, offset int) (domain.PaginatedResponse[domain.StopDTO], error) {
	if lat != nil && lon != nil {
		radius := 1500.0
		if radiusM != nil && *radiusM > 0 && *radiusM <= 50000 {
			radius = *radiusM
		}
		rows, err := s.queries.ListStopsNearby(ctx, database.ListStopsNearbyParams{
			Column1: *lat,
			Column2: *lon,
			Column3: radius,
			Limit:   int32(limit),
			Offset:  int32(offset),
		})
		if err != nil {
			return domain.PaginatedResponse[domain.StopDTO]{}, err
		}
		items := make([]domain.StopDTO, 0, len(rows))
		for _, r := range rows {
			items = append(items, domain.StopDTO{
				StopID:         r.StopID,
				StopCode:       derefStr(r.StopCode),
				StopName:       r.StopName,
				Latitude:       r.Latitude,
				Longitude:      r.Longitude,
				ZoneID:         derefStr(r.ZoneID),
				DistanceMeters: r.DistanceMeters,
			})
		}
		return domain.PaginatedResponse[domain.StopDTO]{Items: items, Total: len(items), Limit: limit, Offset: offset}, nil
	}

	rows, err := s.queries.ListStops(ctx, database.ListStopsParams{
		Column1: search,
		Limit:   int32(limit),
		Offset:  int32(offset),
	})
	if err != nil {
		return domain.PaginatedResponse[domain.StopDTO]{}, err
	}
	total, err := s.queries.CountStops(ctx, search)
	if err != nil {
		return domain.PaginatedResponse[domain.StopDTO]{}, err
	}
	items := make([]domain.StopDTO, 0, len(rows))
	for _, r := range rows {
		items = append(items, domain.StopDTO{
			StopID:    r.StopID,
			StopCode:  derefStr(r.StopCode),
			StopName:  r.StopName,
			Latitude:  r.Latitude,
			Longitude: r.Longitude,
			ZoneID:    derefStr(r.ZoneID),
		})
	}
	return domain.PaginatedResponse[domain.StopDTO]{Items: items, Total: int(total), Limit: limit, Offset: offset}, nil
}

func (s *TransitService) GetStop(ctx context.Context, stopID string) (*domain.StopDTO, []domain.RouteSummary, error) {
	st, err := s.queries.GetStopByID(ctx, stopID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, domain.ErrNotFound
		}
		return nil, nil, err
	}
	rRows, _ := s.queries.FindRoutesServingStop(ctx, stopID)
	routes := make([]domain.RouteSummary, 0, len(rRows))
	for _, r := range rRows {
		routes = append(routes, domain.RouteSummary{
			RouteID:        r.RouteID,
			RouteShortName: r.RouteShortName,
			RouteLongName:  r.RouteLongName,
			Origin:         r.Origin,
			Destination:    r.Destination,
		})
	}
	return &domain.StopDTO{
		StopID:    st.StopID,
		StopCode:  derefStr(st.StopCode),
		StopName:  st.StopName,
		Latitude:  st.Latitude,
		Longitude: st.Longitude,
		ZoneID:    derefStr(st.ZoneID),
	}, routes, nil
}

func (s *TransitService) GetStopArrivals(ctx context.Context, stopID string) ([]domain.ArrivalPrediction, error) {
	st, err := s.queries.GetStopByID(ctx, stopID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	now := time.Now().UTC()
	var live []domain.ArrivalPrediction

	if s.redis != nil {
		if cached, err := s.redis.GetStopArrivals(ctx, stopID); err == nil {
			for _, p := range cached {
				if now.Sub(p.UpdatedAt) <= s.cfg.Telemetry.StaleThreshold {
					live = append(live, p)
				}
			}
		}
	}
	if len(live) == 0 {
		since := now.Add(-s.cfg.Telemetry.StaleThreshold)
		rows, err := s.queries.ListArrivalPredictionsByStop(ctx, database.ListArrivalPredictionsByStopParams{
			StopID:    stopID,
			UpdatedAt: since,
			Limit:     50,
		})
		if err == nil {
			for _, r := range rows {
				live = append(live, predFromDB(r.StopID, r.StopName, r.VehicleID, r.RouteID, r.RouteShortName, r.TripID, int(r.EtaSeconds), r.DistanceMeters, r.Confidence, r.Source, r.TelemetrySource, r.UpdatedAt))
			}
		}
	}

	sort.Slice(live, func(i, j int) bool { return live[i].ETASeconds < live[j].ETASeconds })

	// Always include schedule-based estimates when no live GPS predictions exist.
	if len(live) == 0 {
		return s.scheduleFallbackForStop(ctx, st.StopID, st.StopName, now), nil
	}
	return live, nil
}

func (s *TransitService) GetStopVehicles(ctx context.Context, stopID string, radiusM float64) ([]domain.LiveVehicleState, error) {
	if _, err := s.queries.GetStopByID(ctx, stopID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	if radiusM <= 0 || radiusM > 20000 {
		radiusM = 2000
	}
	now := time.Now().UTC()
	since := now.Add(-s.cfg.Redis.VehicleTTL)
	rows, err := s.queries.ListVehiclesNearStop(ctx, database.ListVehiclesNearStopParams{
		StopID:     stopID,
		RecordedAt: since,
		Column3:    radiusM,
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.LiveVehicleState, 0, len(rows))
	for _, r := range rows {
		out = append(out, liveFromRow(r.VehicleID, r.RouteID, r.TripID, int(r.DirectionID), r.Latitude, r.Longitude, r.SpeedMps, r.Heading, r.RecordedAt, r.IsAnomaly, r.AnomalyReason, r.Source, now, s.cfg.Telemetry.StaleThreshold))
	}
	return out, nil
}

func (s *TransitService) ListVehicles(ctx context.Context, routeFilter string, limit, offset int) (domain.PaginatedResponse[domain.LiveVehicleState], error) {
	now := time.Now().UTC()
	if routeFilter != "" {
		items, err := s.GetRouteVehicles(ctx, routeFilter, now)
		if err != nil {
			return domain.PaginatedResponse[domain.LiveVehicleState]{}, err
		}
		return domain.PaginatedResponse[domain.LiveVehicleState]{Items: items, Total: len(items), Limit: limit, Offset: offset}, nil
	}
	since := now.Add(-s.cfg.Redis.VehicleTTL)
	rows, err := s.queries.ListAllLatestPositions(ctx, since)
	if err != nil {
		return domain.PaginatedResponse[domain.LiveVehicleState]{}, err
	}
	out := make([]domain.LiveVehicleState, 0, len(rows))
	staleCount := 0
	for _, r := range rows {
		st := liveFromRow(r.VehicleID, r.RouteID, r.TripID, int(r.DirectionID), r.Latitude, r.Longitude, r.SpeedMps, r.Heading, r.RecordedAt, r.IsAnomaly, r.AnomalyReason, r.Source, now, s.cfg.Telemetry.StaleThreshold)
		if st.IsStale {
			staleCount++
		}
		out = append(out, st)
	}
	if s.metrics != nil {
		s.metrics.StaleVehiclesCount.Set(float64(staleCount))
	}
	return domain.PaginatedResponse[domain.LiveVehicleState]{Items: out, Total: len(out), Limit: limit, Offset: offset}, nil
}

func (s *TransitService) GetVehiclePosition(ctx context.Context, vehicleID string) (*domain.LiveVehicleState, error) {
	now := time.Now().UTC()
	if s.redis != nil {
		if st, err := s.redis.GetVehicleLatest(ctx, vehicleID, now); err == nil {
			return st, nil
		}
	}
	r, err := s.queries.GetLatestVehiclePosition(ctx, vehicleID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	st := liveFromRow(r.VehicleID, r.RouteID, r.TripID, int(r.DirectionID), r.Latitude, r.Longitude, r.SpeedMps, r.Heading, r.RecordedAt, r.IsAnomaly, r.AnomalyReason, r.Source, now, s.cfg.Telemetry.StaleThreshold)
	return &st, nil
}

func (s *TransitService) GetVehicle(ctx context.Context, vehicleID string) (map[string]any, error) {
	v, err := s.queries.GetVehicleByID(ctx, vehicleID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	pos, _ := s.GetVehiclePosition(ctx, vehicleID)
	return map[string]any{
		"vehicle_id":      v.VehicleID,
		"agency_id":       v.AgencyID,
		"fleet_number":    v.FleetNumber,
		"registration_no": derefStr(v.RegistrationNo),
		"label":           derefStr(v.Label),
		"is_active":       v.IsActive,
		"latest_position": pos,
	}, nil
}

func (s *TransitService) GetVehicleHistory(ctx context.Context, vehicleID string, from, to time.Time, limit int) ([]domain.VehiclePositionHistoryDTO, error) {
	rows, err := s.queries.ListVehiclePositionHistory(ctx, database.ListVehiclePositionHistoryParams{
		VehicleID:    vehicleID,
		RecordedAt:   from,
		RecordedAt_2: to,
		Limit:        int32(limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.VehiclePositionHistoryDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, domain.VehiclePositionHistoryDTO{
			EventID:       r.EventID,
			VehicleID:     r.VehicleID,
			RouteID:       derefStr(r.RouteID),
			TripID:        derefStr(r.TripID),
			Latitude:      r.Latitude,
			Longitude:     r.Longitude,
			SpeedMPS:      r.SpeedMps,
			SpeedKMH:      r.SpeedMps * 3.6,
			Heading:       r.Heading,
			RecordedAt:    r.RecordedAt,
			ReceivedAt:    r.ReceivedAt,
			IsAnomaly:     r.IsAnomaly,
			AnomalyReason: derefStr(r.AnomalyReason),
			Source:        r.Source,
		})
	}
	return out, nil
}

func (s *TransitService) ListAlerts(ctx context.Context, routeID, stopID string, limit int) ([]domain.ServiceAlert, error) {
	rows, err := s.queries.ListActiveServiceAlerts(ctx, database.ListActiveServiceAlertsParams{
		Column1: routeID,
		Column2: stopID,
		Limit:   int32(limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.ServiceAlert, 0, len(rows))
	for _, r := range rows {
		out = append(out, domain.ServiceAlert{
			AlertID:     r.AlertID,
			RouteID:     derefStr(r.RouteID),
			StopID:      derefStr(r.StopID),
			Severity:    r.Severity,
			Header:      r.Header,
			Description: r.Description,
			StartsAt:    r.StartsAt,
			EndsAt:      r.EndsAt,
			IsActive:    r.IsActive,
			Source:      r.Source,
			CreatedAt:   r.CreatedAt,
		})
	}
	return out, nil
}

// IngestTelemetry validates incoming GPS telemetry and publishes it to Kafka (never writes directly to PostgreSQL).
func (s *TransitService) IngestTelemetry(ctx context.Context, p domain.TelemetryPayload, deviceID, boundVehicleID string) (*domain.RawTelemetryEvent, error) {
	if boundVehicleID != "" && p.VehicleID != "" && p.VehicleID != boundVehicleID {
		return nil, fmt.Errorf("%w: device credential is bound to vehicle %s", domain.ErrForbidden, boundVehicleID)
	}
	if p.VehicleID == "" {
		p.VehicleID = boundVehicleID
	}

	raw, reason, err := validation.ValidateTelemetry(p, s.rules, time.Now().UTC(), deviceID)
	if err != nil {
		if s.metrics != nil {
			s.metrics.TelemetryInvalidTotal.WithLabelValues(reason).Inc()
		}
		return nil, fmt.Errorf("%w: %s", domain.ErrInvalidInput, err.Error())
	}

	if err := s.producer.PublishJSON(ctx, s.cfg.Kafka.RawTopic, raw.VehicleID, raw); err != nil {
		return nil, fmt.Errorf("publish telemetry to kafka: %w", err)
	}
	if s.metrics != nil {
		s.metrics.TelemetryIngestedTotal.WithLabelValues(raw.Source).Inc()
	}
	return &raw, nil
}

// Auth helpers
func (s *TransitService) AuthenticateDevice(ctx context.Context, rawKey string) (*database.DeviceCredential, error) {
	if rawKey == "" {
		return nil, domain.ErrUnauthorized
	}
	hash := authentication.HashSecret(rawKey)
	cred, err := s.queries.GetDeviceCredentialByHash(ctx, hash)
	if err != nil {
		return nil, domain.ErrUnauthorized
	}
	_ = s.queries.TouchDeviceCredential(ctx, cred.CredentialID)
	return &cred, nil
}

func (s *TransitService) AuthenticateAdmin(ctx context.Context, rawKey string) (string, error) {
	if rawKey == "" {
		return "", domain.ErrUnauthorized
	}
	if s.cfg.Auth.AdminAPIKey != "" && authentication.ConstantTimeEqual(rawKey, s.cfg.Auth.AdminAPIKey) {
		return "bootstrap-admin", nil
	}
	hash := authentication.HashSecret(rawKey)
	user, err := s.queries.GetAdminUserByAPIKeyHash(ctx, &hash)
	if err != nil {
		return "", domain.ErrUnauthorized
	}
	return user.Username, nil
}

// Admin operations
func (s *TransitService) RegisterVehicle(ctx context.Context, vehicleID, agencyID, fleetNo, regNo, label string) (*database.Vehicle, error) {
	if err := validation.ValidateID("vehicle_id", vehicleID); err != nil {
		return nil, fmt.Errorf("%w: %s", domain.ErrInvalidInput, err.Error())
	}
	if agencyID == "" {
		agencyID = "LOCAL_RTC"
	}
	if fleetNo == "" {
		fleetNo = vehicleID
	}
	_ = s.queries.UpsertAgency(ctx, database.UpsertAgencyParams{
		AgencyID:   agencyID,
		AgencyName: "LocalRTC",
		Timezone:   "Asia/Kolkata",
	})
	var rPtr, lPtr *string
	if regNo != "" {
		rPtr = &regNo
	}
	if label != "" {
		lPtr = &label
	}
	v, err := s.queries.UpsertVehicle(ctx, database.UpsertVehicleParams{
		VehicleID:      vehicleID,
		AgencyID:       agencyID,
		FleetNumber:    fleetNo,
		RegistrationNo: rPtr,
		Label:          lPtr,
		IsActive:       true,
	})
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func (s *TransitService) AssignVehicle(ctx context.Context, vehicleID, routeID, tripID string, directionID int) error {
	_ = s.queries.DeactivateVehicleAssignments(ctx, vehicleID)
	var tPtr *string
	if tripID != "" {
		tPtr = &tripID
	}
	_, err := s.queries.CreateVehicleAssignment(ctx, database.CreateVehicleAssignmentParams{
		VehicleID:   vehicleID,
		RouteID:     routeID,
		TripID:      tPtr,
		DirectionID: int32(directionID),
	})
	return err
}

func (s *TransitService) CreateDeviceCredential(ctx context.Context, vehicleID, label string) (plaintext string, row database.CreateDeviceCredentialRow, err error) {
	if err := validation.ValidateID("vehicle_id", vehicleID); err != nil {
		return "", row, fmt.Errorf("%w: %s", domain.ErrInvalidInput, err.Error())
	}
	plaintext, prefix, hash, err := authentication.GenerateCredential("ytkdev")
	if err != nil {
		return "", row, err
	}
	credID := "cred_" + uuid.NewString()[:12]
	row, err = s.queries.CreateDeviceCredential(ctx, database.CreateDeviceCredentialParams{
		CredentialID: credID,
		VehicleID:    vehicleID,
		KeyPrefix:    prefix,
		KeyHash:      hash,
		Label:        label,
	})
	return plaintext, row, err
}

func (s *TransitService) ListDeviceCredentials(ctx context.Context, limit, offset int) ([]database.ListDeviceCredentialsRow, error) {
	return s.queries.ListDeviceCredentials(ctx, database.ListDeviceCredentialsParams{Limit: int32(limit), Offset: int32(offset)})
}

func (s *TransitService) RevokeDeviceCredential(ctx context.Context, credID string) error {
	n, err := s.queries.RevokeDeviceCredential(ctx, credID)
	if err != nil {
		return err
	}
	if n == 0 {
		return domain.ErrNotFound
	}
	return nil
}

func (s *TransitService) CreateServiceAlert(ctx context.Context, routeID, stopID, severity, header, desc string, startsAt time.Time, endsAt *time.Time) (*domain.ServiceAlert, error) {
	if header == "" || desc == "" {
		return nil, fmt.Errorf("%w: header and description are required", domain.ErrInvalidInput)
	}
	switch severity {
	case "info", "warning", "severe":
	default:
		severity = "info"
	}
	if startsAt.IsZero() {
		startsAt = time.Now().UTC()
	}
	alertID := "alt_" + uuid.NewString()[:12]
	var rPtr, sPtr *string
	if routeID != "" {
		rPtr = &routeID
	}
	if stopID != "" {
		sPtr = &stopID
	}
	row, err := s.queries.CreateServiceAlert(ctx, database.CreateServiceAlertParams{
		AlertID:     alertID,
		RouteID:     rPtr,
		StopID:      sPtr,
		Severity:    severity,
		Header:      header,
		Description: desc,
		StartsAt:    startsAt.UTC(),
		EndsAt:      endsAt,
		Source:      "admin",
	})
	if err != nil {
		return nil, err
	}
	alert := domain.ServiceAlert{
		AlertID:     row.AlertID,
		RouteID:     derefStr(row.RouteID),
		StopID:      derefStr(row.StopID),
		Severity:    row.Severity,
		Header:      row.Header,
		Description: row.Description,
		StartsAt:    row.StartsAt,
		EndsAt:      row.EndsAt,
		IsActive:    row.IsActive,
		Source:      row.Source,
		CreatedAt:   row.CreatedAt,
	}
	if s.producer != nil {
		_ = s.producer.PublishJSON(ctx, s.cfg.Kafka.AlertsTopic, alert.AlertID, domain.ServiceAlertEvent{
			SchemaVersion: domain.SchemaVersion,
			Action:        "created",
			Alert:         alert,
			EmittedAt:     time.Now().UTC(),
		})
	}
	if s.redis != nil {
		evt := domain.LiveBroadcastEvent{Event: "service_alert_updated", Data: alert}
		_ = s.redis.PublishEvent(ctx, redisstore.ChannelAlerts, evt)
		if alert.RouteID != "" {
			_ = s.redis.PublishEvent(ctx, redisstore.ChannelRoute(alert.RouteID), evt)
		}
		if alert.StopID != "" {
			_ = s.redis.PublishEvent(ctx, redisstore.ChannelStop(alert.StopID), evt)
		}
	}
	return &alert, nil
}

func (s *TransitService) DeactivateServiceAlert(ctx context.Context, alertID string) error {
	n, err := s.queries.DeactivateServiceAlert(ctx, alertID)
	if err != nil {
		return err
	}
	if n == 0 {
		return domain.ErrNotFound
	}
	return nil
}

func (s *TransitService) ImportGTFSZip(ctx context.Context, zipBytes []byte) (*gtfs.ImportReport, error) {
	return s.importer.ImportZip(ctx, zipBytes)
}

func (s *TransitService) ImportCSV(ctx context.Context, kind string, data []byte) (*gtfs.ImportReport, error) {
	return s.importer.ImportCSV(ctx, kind, data)
}

func (s *TransitService) GetAdminStatus(ctx context.Context) (map[string]any, error) {
	stats, err := s.queries.GetIngestionStats(ctx)
	if err != nil {
		return nil, err
	}
	vehicles, _ := s.ListVehicles(ctx, "", 500, 0)
	active, stale, _ := summarizeVehicles(vehicles.Items)
	return map[string]any{
		"routes":                stats.RouteCount,
		"stops":                 stats.StopCount,
		"registered_vehicles":   stats.VehicleCount,
		"active_devices":        stats.ActiveDeviceCount,
		"active_live_vehicles":  active,
		"stale_vehicles":        stale,
		"telemetry_last_5m":     stats.TelemetryLast5m,
		"telemetry_last_hour":   stats.TelemetryLastHour,
		"active_alerts":         stats.ActiveAlertCount,
		"stale_threshold_sec":   int(s.cfg.Telemetry.StaleThreshold.Seconds()),
		"generated_at":          time.Now().UTC(),
	}, nil
}

func (s *TransitService) ListRegisteredVehicles(ctx context.Context, limit, offset int) ([]database.Vehicle, int, error) {
	rows, err := s.queries.ListVehicles(ctx, database.ListVehiclesParams{Column1: false, Limit: int32(limit), Offset: int32(offset)})
	if err != nil {
		return nil, 0, err
	}
	total, err := s.queries.CountVehicles(ctx, false)
	if err != nil {
		return nil, 0, err
	}
	return rows, int(total), nil
}

func (s *TransitService) scheduleFallbackForStop(ctx context.Context, stopID, stopName string, now time.Time) []domain.ArrivalPrediction {
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	nowSec := int(now.Sub(midnight).Seconds())
	windowSec := s.cfg.ETA.ScheduleWindowMinutes * 60
	rows, err := s.queries.ListScheduledArrivalsByStop(ctx, database.ListScheduledArrivalsByStopParams{
		StopID:         stopID,
		ArrivalTimeSec: int32(nowSec),
		ArrivalTimeSec_2: int32(nowSec + windowSec),
		Limit:          20,
	})
	if err != nil || len(rows) == 0 {
		return []domain.ArrivalPrediction{}
	}
	var out []domain.ArrivalPrediction
	for _, r := range rows {
		preds := s.etaEng.CalculateScheduleFallback(stopID, stopName, r.RouteID, r.RouteShortName, []eta.ScheduledStop{
			{TripID: r.TripID, ArrivalTimeSec: int(r.ArrivalTimeSec)},
		}, now)
		out = append(out, preds...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ETASeconds < out[j].ETASeconds })
	return out
}

func (s *TransitService) scheduleFallbackForRoute(ctx context.Context, routeID string, now time.Time) []domain.ArrivalPrediction {
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	nowSec := int(now.Sub(midnight).Seconds())
	windowSec := s.cfg.ETA.ScheduleWindowMinutes * 60
	rows, err := s.queries.ListScheduledArrivalsByRoute(ctx, database.ListScheduledArrivalsByRouteParams{
		RouteID:          routeID,
		ArrivalTimeSec:   int32(nowSec),
		ArrivalTimeSec_2: int32(nowSec + windowSec),
		Limit:            30,
	})
	if err != nil || len(rows) == 0 {
		return []domain.ArrivalPrediction{}
	}
	var out []domain.ArrivalPrediction
	for _, r := range rows {
		preds := s.etaEng.CalculateScheduleFallback(r.StopID, r.StopName, r.RouteID, r.RouteShortName, []eta.ScheduledStop{
			{TripID: r.TripID, ArrivalTimeSec: int(r.ArrivalTimeSec)},
		}, now)
		out = append(out, preds...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ETASeconds < out[j].ETASeconds })
	return out
}

func summarizeVehicles(vehicles []domain.LiveVehicleState) (active, stale int, last *time.Time) {
	for _, v := range vehicles {
		if v.IsStale {
			stale++
		} else {
			active++
		}
		if last == nil || v.RecordedAt.After(*last) {
			t := v.RecordedAt
			last = &t
		}
	}
	return active, stale, last
}

func liveFromRow(vehicleID string, routeID, tripID *string, dir int, lat, lon, speedMPS, heading float64, recordedAt time.Time, isAnomaly bool, anomalyReason *string, source string, now time.Time, staleThreshold time.Duration) domain.LiveVehicleState {
	isStale := now.Sub(recordedAt) > staleThreshold
	status := "live"
	if isStale {
		status = "stale"
	}
	return domain.LiveVehicleState{
		VehicleID:     vehicleID,
		RouteID:       derefStr(routeID),
		TripID:        derefStr(tripID),
		DirectionID:   dir,
		Latitude:      lat,
		Longitude:     lon,
		SpeedMPS:      speedMPS,
		SpeedKMH:      speedMPS * 3.6,
		Heading:       heading,
		RecordedAt:    recordedAt,
		UpdatedAt:     recordedAt,
		Status:        status,
		IsStale:       isStale,
		IsAnomaly:     isAnomaly,
		AnomalyReason: derefStr(anomalyReason),
		Source:        source,
	}
}

func predFromDB(stopID, stopName, vehicleID, routeID, routeShortName string, tripID *string, etaSec int, distM float64, conf, src, telSrc string, updatedAt time.Time) domain.ArrivalPrediction {
	return domain.ArrivalPrediction{
		StopID:          stopID,
		StopName:        stopName,
		VehicleID:       vehicleID,
		RouteID:         routeID,
		RouteShortName:  routeShortName,
		TripID:          derefStr(tripID),
		ETASeconds:      etaSec,
		DistanceMeters:  distM,
		Confidence:      domain.Confidence(conf),
		Source:          domain.PredictionSource(src),
		TelemetrySource: telSrc,
		UpdatedAt:       updatedAt,
		ArrivalTime:     updatedAt.Add(time.Duration(etaSec) * time.Second),
	}
}

func derefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
