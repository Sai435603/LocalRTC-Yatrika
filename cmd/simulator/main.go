// Command simulator is a DEVELOPMENT-ONLY GPS telemetry generator for testing LocalRTC Yatrika
// without physical GPS hardware. Every emitted event is explicitly tagged with source="simulator"
// so downstream services and UIs never mistake simulated buses for live RTC production vehicles.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/geospatial"
)

type routeStopResponse struct {
	Stops []domain.RouteStopDTO `json:"stops"`
}

func main() {
	apiURL := flag.String("api-url", envOrDefault("SIMULATOR_API_URL", "http://localhost:8080"), "Yatrika API base URL")
	deviceKey := flag.String("device-key", os.Getenv("SIMULATOR_DEVICE_KEY"), "Authorized device key for telemetry ingestion")
	vehicleID := flag.String("vehicle-id", envOrDefault("SIMULATOR_VEHICLE_ID", "BUS_102"), "Simulated vehicle ID")
	routeID := flag.String("route-id", envOrDefault("SIMULATOR_ROUTE_ID", "RTC_25"), "Route ID to simulate along")
	intervalSec := flag.Int("interval", envIntOrDefault("SIMULATOR_INTERVAL_SECONDS", 3), "Emit interval in seconds")
	speedKMH := flag.Float64("speed-kmh", 30.0, "Simulated cruising speed in km/h")
	maxEvents := flag.Int("max-events", 0, "Stop after N events (0 = run continuously)")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "yatrika-dev-simulator", "dev_only", true)
	if *deviceKey == "" {
		logger.Error("SIMULATOR_DEVICE_KEY or -device-key is required (register a device via POST /api/v1/admin/devices)")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	waypoints := fetchRouteWaypoints(ctx, *apiURL, *routeID, logger)
	if len(waypoints) < 2 {
		logger.Info("using built-in Hyderabad corridor waypoints for development simulation")
		waypoints = []geospatial.Point{
			{Lat: 17.3850, Lon: 78.4867}, // Koti / Central
			{Lat: 17.3984, Lon: 78.4770}, // Abids / Nampally
			{Lat: 17.4126, Lon: 78.4605}, // Lakdikapul / Khairatabad
			{Lat: 17.4260, Lon: 78.4482}, // Panjagutta
			{Lat: 17.4375, Lon: 78.4482}, // Ameerpet
			{Lat: 17.4483, Lon: 78.3915}, // Madhapur / Hi-Tech City
		}
	}

	cum := geospatial.CumulativeDistances(waypoints)
	totalDist := cum[len(cum)-1]
	speedMPS := *speedKMH / 3.6
	if speedMPS <= 0 {
		speedMPS = 8.0
	}

	client := &http.Client{Timeout: 8 * time.Second}
	ticker := time.NewTicker(time.Duration(max(*intervalSec, 1)) * time.Second)
	defer ticker.Stop()

	dist := 0.0
	forward := true
	sent := 0

	logger.Info("DEV-ONLY GPS simulator started",
		"api_url", *apiURL,
		"vehicle_id", *vehicleID,
		"route_id", *routeID,
		"total_route_m", math.Round(totalDist),
		"speed_kmh", *speedKMH,
	)

	emit := func() {
		pt, heading := interpolate(waypoints, cum, dist)
		payload := domain.TelemetryPayload{
			EventID:    "sim_" + uuid.NewString()[:12],
			VehicleID:  *vehicleID,
			RouteID:    *routeID,
			Latitude:   math.Round(pt.Lat*1e6) / 1e6,
			Longitude:  math.Round(pt.Lon*1e6) / 1e6,
			Speed:      *speedKMH,
			SpeedUnit:  "kmh",
			Heading:    math.Round(heading*10) / 10,
			RecordedAt: time.Now().UTC(),
			Source:     string(domain.SourceSimulator),
		}
		body, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, *apiURL+"/api/v1/telemetry/positions", bytes.NewReader(body))
		if err != nil {
			logger.Error("build request failed", "error", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Device-Key", *deviceKey)

		resp, err := client.Do(req)
		if err != nil {
			logger.Warn("failed to send simulated telemetry", "error", err)
		} else {
			_ = resp.Body.Close()
			logger.Info("sent simulated telemetry",
				"status", resp.StatusCode,
				"event_id", payload.EventID,
				"lat", payload.Latitude,
				"lon", payload.Longitude,
				"heading", payload.Heading,
			)
		}

		step := speedMPS * float64(max(*intervalSec, 1))
		if forward {
			dist += step
			if dist >= totalDist {
				dist = totalDist
				forward = false
			}
		} else {
			dist -= step
			if dist <= 0 {
				dist = 0
				forward = true
			}
		}
		sent++
	}

	emit()
	for {
		if *maxEvents > 0 && sent >= *maxEvents {
			logger.Info("simulator reached max events", "sent", sent)
			return
		}
		select {
		case <-ctx.Done():
			logger.Info("simulator stopped", "sent", sent)
			return
		case <-ticker.C:
			emit()
		}
	}
}

func fetchRouteWaypoints(ctx context.Context, apiURL, routeID string, logger *slog.Logger) []geospatial.Point {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/api/v1/routes/%s/stops", apiURL, routeID), nil)
	if err != nil {
		return nil
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	var res routeStopResponse
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil || len(res.Stops) < 2 {
		return nil
	}
	pts := make([]geospatial.Point, len(res.Stops))
	for i, s := range res.Stops {
		pts[i] = geospatial.Point{Lat: s.Latitude, Lon: s.Longitude}
	}
	logger.Info("loaded route stops from API", "route_id", routeID, "stop_count", len(pts))
	return pts
}

func interpolate(pts []geospatial.Point, cum []float64, dist float64) (geospatial.Point, float64) {
	if dist <= 0 {
		return pts[0], geospatial.BearingDeg(pts[0], pts[1])
	}
	last := len(pts) - 1
	if dist >= cum[last] {
		return pts[last], geospatial.BearingDeg(pts[last-1], pts[last])
	}
	for i := 0; i < last; i++ {
		if dist >= cum[i] && dist <= cum[i+1] {
			seg := cum[i+1] - cum[i]
			t := 0.0
			if seg > 0 {
				t = (dist - cum[i]) / seg
			}
			p := geospatial.Point{
				Lat: pts[i].Lat + t*(pts[i+1].Lat-pts[i].Lat),
				Lon: pts[i].Lon + t*(pts[i+1].Lon-pts[i].Lon),
			}
			return p, geospatial.BearingDeg(pts[i], pts[i+1])
		}
	}
	return pts[0], 0
}

func envOrDefault(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envIntOrDefault(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
