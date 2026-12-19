package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/observability"
	goredis "github.com/redis/go-redis/v9"
)

const (
	ChannelAlerts = "yatrika:live:alerts"
)

func VehicleLatestKey(vehicleID string) string  { return "vehicle:" + vehicleID + ":latest" }
func RouteVehiclesKey(routeID string) string    { return "route:" + routeID + ":vehicles" }
func StopArrivalsKey(stopID string) string      { return "stop:" + stopID + ":arrivals" }
func ChannelRoute(routeID string) string        { return "yatrika:live:route:" + routeID }
func ChannelStop(stopID string) string          { return "yatrika:live:stop:" + stopID }
func ChannelVehicle(vehicleID string) string    { return "yatrika:live:vehicle:" + vehicleID }

type Store struct {
	client           *goredis.Client
	vehicleTTL       time.Duration
	routeVehiclesTTL time.Duration
	arrivalsTTL      time.Duration
	staleThreshold   time.Duration
	metrics          *observability.Metrics
}

func NewStore(cfg config.RedisConfig, staleThreshold time.Duration, metrics *observability.Metrics) *Store {
	c := goredis.NewClient(&goredis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		PoolSize:     32,
	})
	return &Store{
		client:           c,
		vehicleTTL:       cfg.VehicleTTL,
		routeVehiclesTTL: cfg.RouteVehiclesTTL,
		arrivalsTTL:      cfg.ArrivalsTTL,
		staleThreshold:   staleThreshold,
		metrics:          metrics,
	}
}

func (s *Store) Client() *goredis.Client { return s.client }

func (s *Store) Ping(ctx context.Context) error {
	start := time.Now()
	err := s.client.Ping(ctx).Err()
	s.observe("ping", start)
	return err
}

func (s *Store) Close() error { return s.client.Close() }

func (s *Store) observe(op string, start time.Time) {
	if s.metrics != nil {
		s.metrics.RedisOpDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	}
}

// SetVehicleLatest atomically stores the latest vehicle position and registers it in the route set.
func (s *Store) SetVehicleLatest(ctx context.Context, state domain.LiveVehicleState) error {
	start := time.Now()
	defer s.observe("set_vehicle_latest", start)

	payload, err := json.Marshal(state)
	if err != nil {
		return err
	}

	pipe := s.client.Pipeline()
	pipe.Set(ctx, VehicleLatestKey(state.VehicleID), payload, s.vehicleTTL)
	if state.RouteID != "" {
		pipe.SAdd(ctx, RouteVehiclesKey(state.RouteID), state.VehicleID)
		pipe.Expire(ctx, RouteVehiclesKey(state.RouteID), s.routeVehiclesTTL)
	}
	_, err = pipe.Exec(ctx)
	return err
}

// GetVehicleLatest retrieves the latest vehicle state and dynamically marks it stale if age exceeds threshold.
func (s *Store) GetVehicleLatest(ctx context.Context, vehicleID string, now time.Time) (*domain.LiveVehicleState, error) {
	start := time.Now()
	defer s.observe("get_vehicle_latest", start)

	raw, err := s.client.Get(ctx, VehicleLatestKey(vehicleID)).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var st domain.LiveVehicleState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, err
	}
	if s.staleThreshold > 0 && now.Sub(st.RecordedAt) > s.staleThreshold {
		st.IsStale = true
		st.Status = "stale"
	}
	return &st, nil
}

// ListRouteVehicles fetches all live/stale vehicles tracked on a route from Redis.
func (s *Store) ListRouteVehicles(ctx context.Context, routeID string, now time.Time) ([]domain.LiveVehicleState, error) {
	start := time.Now()
	defer s.observe("list_route_vehicles", start)

	ids, err := s.client.SMembers(ctx, RouteVehiclesKey(routeID)).Result()
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return []domain.LiveVehicleState{}, nil
	}

	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = VehicleLatestKey(id)
	}
	vals, err := s.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}

	out := make([]domain.LiveVehicleState, 0, len(vals))
	var expired []any
	for i, v := range vals {
		if v == nil {
			expired = append(expired, ids[i])
			continue
		}
		str, ok := v.(string)
		if !ok {
			continue
		}
		var st domain.LiveVehicleState
		if err := json.Unmarshal([]byte(str), &st); err != nil {
			continue
		}
		if st.RouteID != routeID {
			expired = append(expired, ids[i])
			continue
		}
		if s.staleThreshold > 0 && now.Sub(st.RecordedAt) > s.staleThreshold {
			st.IsStale = true
			st.Status = "stale"
		}
		out = append(out, st)
	}
	if len(expired) > 0 {
		_ = s.client.SRem(ctx, RouteVehiclesKey(routeID), expired...).Err()
	}
	return out, nil
}

// SetStopArrivals caches live arrival predictions for a stop with TTL.
func (s *Store) SetStopArrivals(ctx context.Context, stopID string, preds []domain.ArrivalPrediction) error {
	start := time.Now()
	defer s.observe("set_stop_arrivals", start)

	data, err := json.Marshal(preds)
	if err != nil {
		return err
	}
	return s.client.Set(ctx, StopArrivalsKey(stopID), data, s.arrivalsTTL).Err()
}

// MergeStopArrival updates or inserts a single vehicle's prediction inside a stop's cached arrivals slice.
func (s *Store) MergeStopArrival(ctx context.Context, stopID string, pred domain.ArrivalPrediction) error {
	existing, err := s.GetStopArrivals(ctx, stopID)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return err
	}
	filtered := make([]domain.ArrivalPrediction, 0, len(existing)+1)
	now := time.Now().UTC()
	for _, p := range existing {
		if p.VehicleID == pred.VehicleID {
			continue
		}
		// Drop stale entries while merging.
		if s.staleThreshold > 0 && now.Sub(p.UpdatedAt) > s.staleThreshold {
			continue
		}
		filtered = append(filtered, p)
	}
	filtered = append(filtered, pred)
	return s.SetStopArrivals(ctx, stopID, filtered)
}

func (s *Store) GetStopArrivals(ctx context.Context, stopID string) ([]domain.ArrivalPrediction, error) {
	start := time.Now()
	defer s.observe("get_stop_arrivals", start)

	raw, err := s.client.Get(ctx, StopArrivalsKey(stopID)).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var preds []domain.ArrivalPrediction
	if err := json.Unmarshal(raw, &preds); err != nil {
		return nil, err
	}
	return preds, nil
}

// PublishEvent publishes a LiveBroadcastEvent JSON message to a Redis Pub/Sub channel.
func (s *Store) PublishEvent(ctx context.Context, channel string, evt domain.LiveBroadcastEvent) error {
	start := time.Now()
	defer s.observe("publish", start)

	data, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal pubsub event: %w", err)
	}
	return s.client.Publish(ctx, channel, data).Err()
}

// PSubscribe subscribes to a pattern (e.g., "yatrika:live:*") for WebSocket gateway fan-out.
func (s *Store) PSubscribe(ctx context.Context, patterns ...string) *goredis.PubSub {
	return s.client.PSubscribe(ctx, patterns...)
}
