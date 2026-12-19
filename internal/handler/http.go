package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/localrtc/yatrika/internal/authentication"
	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/database"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/middleware"
	"github.com/localrtc/yatrika/internal/observability"
	"github.com/localrtc/yatrika/internal/service"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ReadinessCheck func(ctx context.Context) map[string]string

type API struct {
	svc     *service.TransitService
	cfg     config.Config
	metrics *observability.Metrics
	logger  *slog.Logger
	readyFn ReadinessCheck
	telRL   *middleware.RateLimiter
}

func NewAPI(svc *service.TransitService, cfg config.Config, metrics *observability.Metrics, logger *slog.Logger, readyFn ReadinessCheck) *API {
	return &API{
		svc:     svc,
		cfg:     cfg,
		metrics: metrics,
		logger:  logger,
		readyFn: readyFn,
		telRL:   middleware.NewRateLimiter(cfg.Server.TelemetryRateLimitRPS, cfg.Server.TelemetryRateLimitBurst),
	}
}

func (a *API) Router(ctx context.Context) http.Handler {
	r := chi.NewRouter()

	pubRL := middleware.NewRateLimiter(a.cfg.Server.RateLimitRPS, a.cfg.Server.RateLimitBurst)
	pubRL.StartCleanup(ctx)
	a.telRL.StartCleanup(ctx)

	r.Use(middleware.RequestID)
	r.Use(middleware.Recoverer(a.logger))
	r.Use(middleware.CORS(a.cfg.Server.CORSAllowedOrigins))
	r.Use(middleware.StructuredLogger(a.logger, a.metrics))
	r.Use(middleware.Timeout(a.cfg.Server.RequestTimeout))

	// Unauthenticated operational endpoints
	r.Get("/healthz", a.handleHealthz)
	r.Get("/readyz", a.handleReadyz)
	r.Handle("/metrics", promhttp.Handler())

	r.Route("/api/v1", func(r chi.Router) {
		// Public passenger endpoints (no authentication)
		r.Group(func(r chi.Router) {
			r.Use(pubRL.Middleware)

			r.Get("/routes", a.handleListRoutes)
			r.Get("/routes/{route_id}", a.handleGetRoute)
			r.Get("/routes/{route_id}/stops", a.handleGetRouteStops)
			r.Get("/routes/{route_id}/vehicles", a.handleGetRouteVehicles)
			r.Get("/routes/{route_id}/arrivals", a.handleGetRouteArrivals)

			r.Get("/stops", a.handleListStops)
			r.Get("/stops/{stop_id}", a.handleGetStop)
			r.Get("/stops/{stop_id}/arrivals", a.handleGetStopArrivals)
			r.Get("/stops/{stop_id}/vehicles", a.handleGetStopVehicles)

			r.Get("/vehicles", a.handleListVehicles)
			r.Get("/vehicles/{vehicle_id}", a.handleGetVehicle)
			r.Get("/vehicles/{vehicle_id}/position", a.handleGetVehiclePosition)
			r.Get("/vehicles/{vehicle_id}/history", a.handleGetVehicleHistory)

			r.Get("/alerts", a.handleListAlerts)
		})

		// Authorized device GPS telemetry ingestion
		r.Group(func(r chi.Router) {
			r.Use(a.telRL.Middleware)
			r.Use(a.requireDeviceAuth)
			r.Post("/telemetry/positions", a.handleIngestTelemetry)
		})

		// Protected administrative operations
		r.Route("/admin", func(r chi.Router) {
			r.Use(a.requireAdminAuth)
			r.Get("/status", a.handleAdminStatus)
			r.Post("/gtfs/import", a.handleAdminImportGTFS)
			r.Post("/csv/import", a.handleAdminImportCSV)
			r.Get("/vehicles", a.handleAdminListVehicles)
			r.Post("/vehicles", a.handleAdminRegisterVehicle)
			r.Post("/vehicles/{vehicle_id}/assign", a.handleAdminAssignVehicle)
			r.Get("/devices", a.handleAdminListDevices)
			r.Post("/devices", a.handleAdminCreateDevice)
			r.Post("/devices/{credential_id}/revoke", a.handleAdminRevokeDevice)
			r.Post("/service-alerts", a.handleAdminCreateAlert)
			r.Delete("/service-alerts/{alert_id}", a.handleAdminDeleteAlert)
		})
	})

	return r
}

// Health & Readiness
func (a *API) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"time":   time.Now().UTC(),
	})
}

func (a *API) handleReadyz(w http.ResponseWriter, r *http.Request) {
	deps := map[string]string{}
	if a.readyFn != nil {
		deps = a.readyFn(r.Context())
	}
	allOK := true
	for _, st := range deps {
		if st != "ok" {
			allOK = false
			break
		}
	}
	code := http.StatusOK
	status := "ready"
	if !allOK {
		code = http.StatusServiceUnavailable
		status = "not_ready"
	}
	writeJSON(w, code, map[string]any{
		"status":       status,
		"dependencies": deps,
		"time":         time.Now().UTC(),
	})
}

// Auth middleware
func (a *API) requireDeviceAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := authentication.ExtractDeviceKey(r.Header.Get("X-Device-Key"), r.Header.Get("Authorization"))
		cred, err := a.svc.AuthenticateDevice(r.Context(), key)
		if err != nil {
			writeErr(w, r, http.StatusUnauthorized, "unauthorized", "valid device credentials required")
			return
		}
		ctx := context.WithValue(r.Context(), middleware.DeviceKey, cred)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (a *API) requireAdminAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := authentication.ExtractAdminKey(r.Header.Get("X-Admin-Key"), r.Header.Get("Authorization"))
		principal, err := a.svc.AuthenticateAdmin(r.Context(), key)
		if err != nil {
			writeErr(w, r, http.StatusUnauthorized, "unauthorized", "valid administrator credentials required")
			return
		}
		ctx := context.WithValue(r.Context(), middleware.AdminKey, principal)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Routes
func (a *API) handleListRoutes(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r, 50, 200)
	search := strings.TrimSpace(r.URL.Query().Get("q"))
	statusFilter := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("status")))

	res, err := a.svc.ListRoutes(r.Context(), search, limit, offset)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	if statusFilter != "" {
		filtered := make([]domain.RouteSummary, 0, len(res.Items))
		for _, item := range res.Items {
			if string(item.ServiceStatus) == statusFilter {
				filtered = append(filtered, item)
			}
		}
		res.Items = filtered
		res.Total = len(filtered)
	}
	writeJSON(w, http.StatusOK, res)
}

func (a *API) handleGetRoute(w http.ResponseWriter, r *http.Request) {
	routeID := chi.URLParam(r, "route_id")
	res, err := a.svc.GetRoute(r.Context(), routeID)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (a *API) handleGetRouteStops(w http.ResponseWriter, r *http.Request) {
	routeID := chi.URLParam(r, "route_id")
	dir, _ := strconv.Atoi(r.URL.Query().Get("direction_id"))
	if dir != 1 {
		dir = 0
	}
	stops, err := a.svc.GetRouteStops(r.Context(), routeID, dir)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"route_id": routeID, "direction_id": dir, "stops": stops})
}

func (a *API) handleGetRouteVehicles(w http.ResponseWriter, r *http.Request) {
	routeID := chi.URLParam(r, "route_id")
	vehicles, err := a.svc.GetRouteVehicles(r.Context(), routeID, time.Now().UTC())
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"route_id": routeID, "vehicles": vehicles, "as_of": time.Now().UTC()})
}

func (a *API) handleGetRouteArrivals(w http.ResponseWriter, r *http.Request) {
	routeID := chi.URLParam(r, "route_id")
	arrivals, err := a.svc.GetRouteArrivals(r.Context(), routeID)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"route_id": routeID, "arrivals": arrivals, "as_of": time.Now().UTC()})
}

// Stops
func (a *API) handleListStops(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r, 50, 200)
	search := strings.TrimSpace(r.URL.Query().Get("q"))
	lat := parseOptionalFloat(r.URL.Query().Get("lat"))
	lon := parseOptionalFloat(r.URL.Query().Get("lon"))
	radius := parseOptionalFloat(r.URL.Query().Get("radius_m"))

	res, err := a.svc.ListStops(r.Context(), search, lat, lon, radius, limit, offset)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (a *API) handleGetStop(w http.ResponseWriter, r *http.Request) {
	stopID := chi.URLParam(r, "stop_id")
	stop, routes, err := a.svc.GetStop(r.Context(), stopID)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stop": stop, "routes": routes})
}

func (a *API) handleGetStopArrivals(w http.ResponseWriter, r *http.Request) {
	stopID := chi.URLParam(r, "stop_id")
	arrivals, err := a.svc.GetStopArrivals(r.Context(), stopID)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stop_id": stopID, "arrivals": arrivals, "as_of": time.Now().UTC()})
}

func (a *API) handleGetStopVehicles(w http.ResponseWriter, r *http.Request) {
	stopID := chi.URLParam(r, "stop_id")
	radius := 2000.0
	if v := parseOptionalFloat(r.URL.Query().Get("radius_m")); v != nil {
		radius = *v
	}
	vehicles, err := a.svc.GetStopVehicles(r.Context(), stopID, radius)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stop_id": stopID, "vehicles": vehicles, "as_of": time.Now().UTC()})
}

// Vehicles
func (a *API) handleListVehicles(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r, 50, 200)
	routeID := strings.TrimSpace(r.URL.Query().Get("route_id"))
	res, err := a.svc.ListVehicles(r.Context(), routeID, limit, offset)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (a *API) handleGetVehicle(w http.ResponseWriter, r *http.Request) {
	vehicleID := chi.URLParam(r, "vehicle_id")
	v, err := a.svc.GetVehicle(r.Context(), vehicleID)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

func (a *API) handleGetVehiclePosition(w http.ResponseWriter, r *http.Request) {
	vehicleID := chi.URLParam(r, "vehicle_id")
	pos, err := a.svc.GetVehiclePosition(r.Context(), vehicleID)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pos)
}

func (a *API) handleGetVehicleHistory(w http.ResponseWriter, r *http.Request) {
	vehicleID := chi.URLParam(r, "vehicle_id")
	limit, _ := parsePagination(r, 100, 500)
	to := time.Now().UTC()
	from := to.Add(-2 * time.Hour)
	if v := r.URL.Query().Get("from"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			from = t.UTC()
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			to = t.UTC()
		}
	}
	history, err := a.svc.GetVehicleHistory(r.Context(), vehicleID, from, to, limit)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"vehicle_id": vehicleID, "from": from, "to": to, "positions": history})
}

func (a *API) handleListAlerts(w http.ResponseWriter, r *http.Request) {
	routeID := strings.TrimSpace(r.URL.Query().Get("route_id"))
	stopID := strings.TrimSpace(r.URL.Query().Get("stop_id"))
	limit, _ := parsePagination(r, 50, 100)
	alerts, err := a.svc.ListAlerts(r.Context(), routeID, stopID, limit)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"alerts": alerts})
}

// Telemetry Ingestion
func (a *API) handleIngestTelemetry(w http.ResponseWriter, r *http.Request) {
	maxBytes := a.cfg.Server.MaxTelemetryBodyBytes
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)

	var payload domain.TelemetryPayload
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&payload); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_payload", "malformed or oversized telemetry payload: "+err.Error())
		return
	}

	cred, _ := r.Context().Value(middleware.DeviceKey).(*database.DeviceCredential)
	deviceID := ""
	boundVehicle := ""
	if cred != nil {
		deviceID = cred.CredentialID
		boundVehicle = cred.VehicleID
	}

	evt, err := a.svc.IngestTelemetry(r.Context(), payload, deviceID, boundVehicle)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":      "accepted",
		"event_id":    evt.EventID,
		"vehicle_id":  evt.VehicleID,
		"received_at": evt.ReceivedAt,
	})
}

// Admin Endpoints
func (a *API) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	st, err := a.svc.GetAdminStatus(r.Context())
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (a *API) handleAdminImportGTFS(w http.ResponseWriter, r *http.Request) {
	maxBytes := a.cfg.Server.MaxUploadBytes
	if maxBytes <= 0 {
		maxBytes = 50 * 1024 * 1024
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	if err := r.ParseMultipartForm(maxBytes); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_upload", "failed to parse multipart form")
		return
	}
	file, _, err := r.FormFile("file")
	if err != nil {
		writeErr(w, r, http.StatusBadRequest, "missing_file", "multipart field 'file' is required")
		return
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(file)
	if err != nil {
		writeErr(w, r, http.StatusBadRequest, "read_failed", "failed to read uploaded ZIP file")
		return
	}
	report, err := a.svc.ImportGTFSZip(r.Context(), data)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (a *API) handleAdminImportCSV(w http.ResponseWriter, r *http.Request) {
	maxBytes := a.cfg.Server.MaxUploadBytes
	if maxBytes <= 0 {
		maxBytes = 50 * 1024 * 1024
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	if err := r.ParseMultipartForm(maxBytes); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_upload", "failed to parse multipart form")
		return
	}
	kind := r.FormValue("kind")
	if kind == "" {
		kind = r.URL.Query().Get("kind")
	}
	file, _, err := r.FormFile("file")
	if err != nil {
		writeErr(w, r, http.StatusBadRequest, "missing_file", "multipart field 'file' is required")
		return
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(file)
	if err != nil {
		writeErr(w, r, http.StatusBadRequest, "read_failed", "failed to read uploaded CSV file")
		return
	}
	report, err := a.svc.ImportCSV(r.Context(), kind, data)
	if err != nil {
		writeErr(w, r, http.StatusBadRequest, "import_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (a *API) handleAdminListVehicles(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r, 100, 500)
	items, total, err := a.svc.ListRegisteredVehicles(r.Context(), limit, offset)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, domain.PaginatedResponse[database.Vehicle]{Items: items, Total: total, Limit: limit, Offset: offset})
}

func (a *API) handleAdminRegisterVehicle(w http.ResponseWriter, r *http.Request) {
	var req struct {
		VehicleID      string `json:"vehicle_id"`
		AgencyID       string `json:"agency_id"`
		FleetNumber    string `json:"fleet_number"`
		RegistrationNo string `json:"registration_no"`
		Label          string `json:"label"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_json", "invalid request body")
		return
	}
	v, err := a.svc.RegisterVehicle(r.Context(), req.VehicleID, req.AgencyID, req.FleetNumber, req.RegistrationNo, req.Label)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, v)
}

func (a *API) handleAdminAssignVehicle(w http.ResponseWriter, r *http.Request) {
	vehicleID := chi.URLParam(r, "vehicle_id")
	var req struct {
		RouteID     string `json:"route_id"`
		TripID      string `json:"trip_id"`
		DirectionID int    `json:"direction_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_json", "invalid request body")
		return
	}
	if err := a.svc.AssignVehicle(r.Context(), vehicleID, req.RouteID, req.TripID, req.DirectionID); err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "assigned", "vehicle_id": vehicleID, "route_id": req.RouteID})
}

func (a *API) handleAdminListDevices(w http.ResponseWriter, r *http.Request) {
	limit, offset := parsePagination(r, 100, 500)
	creds, err := a.svc.ListDeviceCredentials(r.Context(), limit, offset)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"devices": creds})
}

func (a *API) handleAdminCreateDevice(w http.ResponseWriter, r *http.Request) {
	var req struct {
		VehicleID string `json:"vehicle_id"`
		Label     string `json:"label"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_json", "invalid request body")
		return
	}
	plaintext, row, err := a.svc.CreateDeviceCredential(r.Context(), req.VehicleID, req.Label)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	// Plaintext key is returned ONCE upon creation and never logged or stored.
	writeJSON(w, http.StatusCreated, map[string]any{
		"credential": row,
		"device_key": plaintext,
		"warning":    "Store this device_key securely now; only its SHA-256 hash is persisted.",
	})
}

func (a *API) handleAdminRevokeDevice(w http.ResponseWriter, r *http.Request) {
	credID := chi.URLParam(r, "credential_id")
	if err := a.svc.RevokeDeviceCredential(r.Context(), credID); err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "revoked", "credential_id": credID})
}

func (a *API) handleAdminCreateAlert(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RouteID     string     `json:"route_id"`
		StopID      string     `json:"stop_id"`
		Severity    string     `json:"severity"`
		Header      string     `json:"header"`
		Description string     `json:"description"`
		StartsAt    time.Time  `json:"starts_at"`
		EndsAt      *time.Time `json:"ends_at"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&req); err != nil {
		writeErr(w, r, http.StatusBadRequest, "invalid_json", "invalid request body")
		return
	}
	alert, err := a.svc.CreateServiceAlert(r.Context(), req.RouteID, req.StopID, req.Severity, req.Header, req.Description, req.StartsAt, req.EndsAt)
	if err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, alert)
}

func (a *API) handleAdminDeleteAlert(w http.ResponseWriter, r *http.Request) {
	alertID := chi.URLParam(r, "alert_id")
	if err := a.svc.DeactivateServiceAlert(r.Context(), alertID); err != nil {
		a.handleServiceErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "deactivated", "alert_id": alertID})
}

// Helpers
func (a *API) handleServiceErr(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		writeErr(w, r, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, domain.ErrInvalidInput):
		writeErr(w, r, http.StatusBadRequest, "invalid_input", err.Error())
	case errors.Is(err, domain.ErrUnauthorized):
		writeErr(w, r, http.StatusUnauthorized, "unauthorized", err.Error())
	case errors.Is(err, domain.ErrForbidden):
		writeErr(w, r, http.StatusForbidden, "forbidden", err.Error())
	case errors.Is(err, domain.ErrConflict):
		writeErr(w, r, http.StatusConflict, "conflict", err.Error())
	default:
		a.logger.Error("internal api error", "request_id", middleware.GetRequestID(r.Context()), "error", err)
		writeErr(w, r, http.StatusInternalServerError, "internal_error", "an unexpected error occurred")
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	writeJSON(w, status, domain.APIError{
		Code:      code,
		Message:   msg,
		RequestID: middleware.GetRequestID(r.Context()),
	})
}

func parsePagination(r *http.Request, defaultLimit, maxLimit int) (limit, offset int) {
	limit = defaultLimit
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = min(n, maxLimit)
		}
	}
	if v := r.URL.Query().Get("offset"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			offset = n
		}
	}
	return limit, offset
}

func parseOptionalFloat(s string) *float64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil
	}
	return &v
}
