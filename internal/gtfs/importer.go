package gtfs

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/localrtc/yatrika/internal/database"
	"github.com/localrtc/yatrika/internal/validation"
)

const maxReportErrors = 50

// ImportError records a single failed row during GTFS/CSV ingestion.
type ImportError struct {
	File   string `json:"file"`
	Row    int    `json:"row"`
	Reason string `json:"reason"`
}

// ImportReport summarizes an import run for operators and API callers.
type ImportReport struct {
	Source         string        `json:"source"`
	Agencies       int           `json:"agencies"`
	Routes         int           `json:"routes"`
	Stops          int           `json:"stops"`
	Calendars      int           `json:"calendars"`
	CalendarDates  int           `json:"calendar_dates"`
	Shapes         int           `json:"shapes"`
	ShapePoints    int           `json:"shape_points"`
	Trips          int           `json:"trips"`
	StopTimes      int           `json:"stop_times"`
	RouteStops     int           `json:"route_stops"`
	SkippedRecords int           `json:"skipped_records"`
	Errors         []ImportError `json:"errors,omitempty"`
	DurationMS     int64         `json:"duration_ms"`
}

func (r *ImportReport) addErr(file string, row int, reason string) {
	r.SkippedRecords++
	if len(r.Errors) < maxReportErrors {
		r.Errors = append(r.Errors, ImportError{File: file, Row: row, Reason: reason})
	}
}

type Importer struct {
	pool *pgxpool.Pool
}

func NewImporter(pool *pgxpool.Pool) *Importer {
	return &Importer{pool: pool}
}

// ImportZip processes a GTFS static ZIP archive inside a database transaction.
func (imp *Importer) ImportZip(ctx context.Context, zipBytes []byte) (*ImportReport, error) {
	start := time.Now()
	report := &ImportReport{Source: "gtfs_zip"}

	zr, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		return nil, fmt.Errorf("open gtfs zip: %w", err)
	}

	files := make(map[string]*zip.File, len(zr.File))
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		base := strings.ToLower(filepath.Base(f.Name))
		files[base] = f
	}

	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin import tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := database.New(tx)

	defaultAgencyID := "DEFAULT"
	knownAgencies := make(map[string]bool)
	knownRoutes := make(map[string]bool)
	knownStops := make(map[string]bool)
	knownShapes := make(map[string]bool)
	knownTrips := make(map[string]bool)

	// 1. agency.txt
	if f, ok := files["agency.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read agency.txt: %w", err)
		}
		for i, rec := range rows {
			id := pick(rec, "agency_id")
			name := pick(rec, "agency_name")
			if name == "" {
				report.addErr("agency.txt", i+2, "missing agency_name")
				continue
			}
			if id == "" {
				id = defaultAgencyID
			}
			tz := pick(rec, "agency_timezone")
			if tz == "" {
				tz = "Asia/Kolkata"
			}
			var phone *string
			if p := pick(rec, "agency_phone"); p != "" {
				phone = &p
			}
			if err := q.UpsertAgency(ctx, database.UpsertAgencyParams{
				AgencyID:   id,
				AgencyName: name,
				AgencyUrl:  pick(rec, "agency_url"),
				Timezone:   tz,
				Phone:      phone,
			}); err != nil {
				return nil, fmt.Errorf("upsert agency %s: %w", id, err)
			}
			if report.Agencies == 0 {
				defaultAgencyID = id
			}
			knownAgencies[id] = true
			report.Agencies++
		}
	}
	if report.Agencies == 0 {
		if err := q.UpsertAgency(ctx, database.UpsertAgencyParams{
			AgencyID:   defaultAgencyID,
			AgencyName: "LocalRTC",
			Timezone:   "Asia/Kolkata",
		}); err != nil {
			return nil, fmt.Errorf("upsert default agency: %w", err)
		}
		knownAgencies[defaultAgencyID] = true
		report.Agencies++
	}

	// 2. routes.txt
	if f, ok := files["routes.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read routes.txt: %w", err)
		}
		seen := make(map[string]bool)
		for i, rec := range rows {
			id := pick(rec, "route_id")
			if id == "" {
				report.addErr("routes.txt", i+2, "missing route_id")
				continue
			}
			if seen[id] {
				report.addErr("routes.txt", i+2, "duplicate route_id "+id)
				continue
			}
			agencyID := pick(rec, "agency_id")
			if agencyID == "" || !knownAgencies[agencyID] {
				agencyID = defaultAgencyID
			}
			shortName := pick(rec, "route_short_name")
			longName := pick(rec, "route_long_name")
			if shortName == "" {
				shortName = id
			}
			if longName == "" {
				longName = shortName
			}
			origin, dest := splitOriginDestination(longName)
			routeType := 3
			if rt, err := strconv.Atoi(pick(rec, "route_type")); err == nil {
				routeType = rt
			}
			color := optPtr(pick(rec, "route_color"))
			textColor := optPtr(pick(rec, "route_text_color"))

			if err := q.UpsertRoute(ctx, database.UpsertRouteParams{
				RouteID:        id,
				AgencyID:       agencyID,
				RouteShortName: shortName,
				RouteLongName:  longName,
				Origin:         origin,
				Destination:    dest,
				RouteType:      int32(routeType),
				Color:          color,
				TextColor:      textColor,
				IsActive:       true,
			}); err != nil {
				return nil, fmt.Errorf("upsert route %s: %w", id, err)
			}
			seen[id] = true
			knownRoutes[id] = true
			report.Routes++
		}
	}

	// 3. stops.txt
	if f, ok := files["stops.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read stops.txt: %w", err)
		}
		seen := make(map[string]bool)
		for i, rec := range rows {
			id := pick(rec, "stop_id")
			name := pick(rec, "stop_name")
			if id == "" || name == "" {
				report.addErr("stops.txt", i+2, "missing stop_id or stop_name")
				continue
			}
			if seen[id] {
				report.addErr("stops.txt", i+2, "duplicate stop_id "+id)
				continue
			}
			lat, err1 := strconv.ParseFloat(pick(rec, "stop_lat"), 64)
			lon, err2 := strconv.ParseFloat(pick(rec, "stop_lon"), 64)
			if err1 != nil || err2 != nil {
				report.addErr("stops.txt", i+2, "invalid stop_lat/stop_lon")
				continue
			}
			if err := validation.ValidateCoordinates(lat, lon); err != nil {
				report.addErr("stops.txt", i+2, err.Error())
				continue
			}
			if err := q.UpsertStop(ctx, database.UpsertStopParams{
				StopID:    id,
				StopCode:  optPtr(pick(rec, "stop_code")),
				StopName:  name,
				StopDesc:  optPtr(pick(rec, "stop_desc")),
				Latitude:  lat,
				Longitude: lon,
				ZoneID:    optPtr(pick(rec, "zone_id")),
			}); err != nil {
				return nil, fmt.Errorf("upsert stop %s: %w", id, err)
			}
			seen[id] = true
			knownStops[id] = true
			report.Stops++
		}
	}

	// 4. calendar.txt
	if f, ok := files["calendar.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read calendar.txt: %w", err)
		}
		for i, rec := range rows {
			sid := pick(rec, "service_id")
			startD, e1 := parseGTFSDate(pick(rec, "start_date"))
			endD, e2 := parseGTFSDate(pick(rec, "end_date"))
			if sid == "" || e1 != nil || e2 != nil {
				report.addErr("calendar.txt", i+2, "invalid calendar row")
				continue
			}
			if err := q.UpsertCalendar(ctx, database.UpsertCalendarParams{
				ServiceID: sid,
				Monday:    pick(rec, "monday") == "1",
				Tuesday:   pick(rec, "tuesday") == "1",
				Wednesday: pick(rec, "wednesday") == "1",
				Thursday:  pick(rec, "thursday") == "1",
				Friday:    pick(rec, "friday") == "1",
				Saturday:  pick(rec, "saturday") == "1",
				Sunday:    pick(rec, "sunday") == "1",
				StartDate: startD,
				EndDate:   endD,
			}); err != nil {
				return nil, fmt.Errorf("upsert calendar %s: %w", sid, err)
			}
			report.Calendars++
		}
	}

	// 5. calendar_dates.txt
	if f, ok := files["calendar_dates.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read calendar_dates.txt: %w", err)
		}
		for i, rec := range rows {
			sid := pick(rec, "service_id")
			d, err := parseGTFSDate(pick(rec, "date"))
			ex, exErr := strconv.Atoi(pick(rec, "exception_type"))
			if sid == "" || err != nil || exErr != nil || (ex != 1 && ex != 2) {
				report.addErr("calendar_dates.txt", i+2, "invalid calendar_dates row")
				continue
			}
			if err := q.UpsertCalendarDate(ctx, database.UpsertCalendarDateParams{
				ServiceID:     sid,
				ServiceDate:   d,
				ExceptionType: int16(ex),
			}); err != nil {
				return nil, fmt.Errorf("upsert calendar_date: %w", err)
			}
			report.CalendarDates++
		}
	}

	// 6. shapes.txt
	if f, ok := files["shapes.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read shapes.txt: %w", err)
		}
		type shapePt struct {
			seq  int
			lat  float64
			lon  float64
			dist float64
		}
		grouped := make(map[string][]shapePt)
		for i, rec := range rows {
			sid := pick(rec, "shape_id")
			seq, e1 := strconv.Atoi(pick(rec, "shape_pt_sequence"))
			lat, e2 := strconv.ParseFloat(pick(rec, "shape_pt_lat"), 64)
			lon, e3 := strconv.ParseFloat(pick(rec, "shape_pt_lon"), 64)
			if sid == "" || e1 != nil || e2 != nil || e3 != nil {
				report.addErr("shapes.txt", i+2, "invalid shape row")
				continue
			}
			dist, _ := strconv.ParseFloat(pick(rec, "shape_dist_traveled"), 64)
			grouped[sid] = append(grouped[sid], shapePt{seq: seq, lat: lat, lon: lon, dist: dist})
		}
		for sid, pts := range grouped {
			if len(pts) < 2 {
				continue
			}
			sort.Slice(pts, func(i, j int) bool { return pts[i].seq < pts[j].seq })
			var sb strings.Builder
			sb.WriteString("LINESTRING(")
			for i, pt := range pts {
				if i > 0 {
					sb.WriteString(", ")
				}
				fmt.Fprintf(&sb, "%f %f", pt.lon, pt.lat)
			}
			sb.WriteString(")")
			if err := q.UpsertShape(ctx, database.UpsertShapeParams{
				ShapeID:  sid,
				Column2:  sb.String(),
				PointCnt: int32(len(pts)),
			}); err != nil {
				return nil, fmt.Errorf("upsert shape %s: %w", sid, err)
			}
			for _, pt := range pts {
				if err := q.UpsertShapePoint(ctx, database.UpsertShapePointParams{
					ShapeID:           sid,
					ShapePtSequence:   int32(pt.seq),
					Latitude:          pt.lat,
					Longitude:         pt.lon,
					ShapeDistTraveled: pt.dist,
				}); err != nil {
					return nil, fmt.Errorf("upsert shape point: %w", err)
				}
				report.ShapePoints++
			}
			knownShapes[sid] = true
			report.Shapes++
		}
	}

	// 7. trips.txt
	tripRouteDir := make(map[string]struct {
		routeID string
		dirID   int
	})
	if f, ok := files["trips.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read trips.txt: %w", err)
		}
		for i, rec := range rows {
			tripID := pick(rec, "trip_id")
			routeID := pick(rec, "route_id")
			serviceID := pick(rec, "service_id")
			if tripID == "" || routeID == "" || serviceID == "" {
				report.addErr("trips.txt", i+2, "missing trip_id/route_id/service_id")
				continue
			}
			if !knownRoutes[routeID] {
				report.addErr("trips.txt", i+2, "unknown route_id "+routeID)
				continue
			}
			dirID := 0
			if d, err := strconv.Atoi(pick(rec, "direction_id")); err == nil && (d == 0 || d == 1) {
				dirID = d
			}
			var shapePtr *string
			if sh := pick(rec, "shape_id"); sh != "" && knownShapes[sh] {
				shapePtr = &sh
			}
			if err := q.UpsertTrip(ctx, database.UpsertTripParams{
				TripID:       tripID,
				RouteID:      routeID,
				ServiceID:    serviceID,
				DirectionID:  int32(dirID),
				TripHeadsign: optPtr(pick(rec, "trip_headsign")),
				ShapeID:      shapePtr,
				BlockID:      optPtr(pick(rec, "block_id")),
			}); err != nil {
				return nil, fmt.Errorf("upsert trip %s: %w", tripID, err)
			}
			knownTrips[tripID] = true
			tripRouteDir[tripID] = struct {
				routeID string
				dirID   int
			}{routeID: routeID, dirID: dirID}
			report.Trips++
		}
	}

	// 8. stop_times.txt + derive canonical route_stops
	type stEntry struct {
		seq    int
		stopID string
		dist   float64
	}
	tripStops := make(map[string][]stEntry)
	if f, ok := files["stop_times.txt"]; ok {
		rows, err := readZipCSV(f)
		if err != nil {
			return nil, fmt.Errorf("read stop_times.txt: %w", err)
		}
		for i, rec := range rows {
			tripID := pick(rec, "trip_id")
			stopID := pick(rec, "stop_id")
			seq, seqErr := strconv.Atoi(pick(rec, "stop_sequence"))
			arrSec, arrErr := parseGTFSTime(pick(rec, "arrival_time"))
			depSec, depErr := parseGTFSTime(pick(rec, "departure_time"))
			if tripID == "" || stopID == "" || seqErr != nil || arrErr != nil || depErr != nil {
				report.addErr("stop_times.txt", i+2, "invalid stop_time row")
				continue
			}
			if !knownTrips[tripID] || !knownStops[stopID] {
				report.addErr("stop_times.txt", i+2, "missing trip or stop reference")
				continue
			}
			var distPtr *float64
			var distVal float64
			if ds := pick(rec, "shape_dist_traveled"); ds != "" {
				if d, err := strconv.ParseFloat(ds, 64); err == nil {
					distVal = d
					distPtr = &distVal
				}
			}
			if err := q.UpsertStopTime(ctx, database.UpsertStopTimeParams{
				TripID:            tripID,
				StopSequence:      int32(seq),
				StopID:            stopID,
				ArrivalTimeSec:    int32(arrSec),
				DepartureTimeSec:  int32(depSec),
				ShapeDistTraveled: distPtr,
			}); err != nil {
				return nil, fmt.Errorf("upsert stop_time: %w", err)
			}
			tripStops[tripID] = append(tripStops[tripID], stEntry{seq: seq, stopID: stopID, dist: distVal})
			report.StopTimes++
		}
	}

	// Pick the longest trip per (route_id, direction_id) as canonical route_stops.
	type rdKey struct {
		routeID string
		dirID   int
	}
	bestTrip := make(map[rdKey]string)
	for tripID, stops := range tripStops {
		meta := tripRouteDir[tripID]
		k := rdKey{routeID: meta.routeID, dirID: meta.dirID}
		if prev, ok := bestTrip[k]; !ok || len(stops) > len(tripStops[prev]) {
			bestTrip[k] = tripID
		}
	}
	for k, tripID := range bestTrip {
		entries := tripStops[tripID]
		sort.Slice(entries, func(i, j int) bool { return entries[i].seq < entries[j].seq })
		for idx, e := range entries {
			if err := q.UpsertRouteStop(ctx, database.UpsertRouteStopParams{
				RouteID:           k.routeID,
				DirectionID:       int32(k.dirID),
				StopSequence:      int32(idx + 1),
				StopID:            e.stopID,
				ShapeDistTraveled: e.dist,
			}); err != nil {
				return nil, fmt.Errorf("upsert route_stop: %w", err)
			}
			report.RouteStops++
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit gtfs import tx: %w", err)
	}
	report.DurationMS = time.Since(start).Milliseconds()
	return report, nil
}

// ImportCSV imports simple standalone CSV files for RTCs without full GTFS feeds.
// Supported kinds: "routes", "stops", "route_stops", "schedules".
func (imp *Importer) ImportCSV(ctx context.Context, kind string, data []byte) (*ImportReport, error) {
	start := time.Now()
	report := &ImportReport{Source: "csv_" + kind}

	rows, err := readCSVBytes(data)
	if err != nil {
		return nil, fmt.Errorf("parse csv: %w", err)
	}

	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin csv import tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := database.New(tx)

	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "routes":
		_ = q.UpsertAgency(ctx, database.UpsertAgencyParams{
			AgencyID:   "LOCAL_RTC",
			AgencyName: "LocalRTC",
			Timezone:   "Asia/Kolkata",
		})
		for i, rec := range rows {
			id := pick(rec, "route_id")
			if id == "" {
				report.addErr("routes.csv", i+2, "missing route_id")
				continue
			}
			agencyID := pick(rec, "agency_id")
			if agencyID == "" {
				agencyID = "LOCAL_RTC"
			}
			short := pick(rec, "route_short_name")
			if short == "" {
				short = id
			}
			origin := pick(rec, "origin")
			dest := pick(rec, "destination")
			long := pick(rec, "route_long_name")
			if long == "" && origin != "" && dest != "" {
				long = origin + " - " + dest
			}
			if origin == "" && dest == "" {
				origin, dest = splitOriginDestination(long)
			}
			if err := q.UpsertRoute(ctx, database.UpsertRouteParams{
				RouteID:        id,
				AgencyID:       agencyID,
				RouteShortName: short,
				RouteLongName:  long,
				Origin:         origin,
				Destination:    dest,
				RouteType:      3,
				Color:          optPtr(pick(rec, "color")),
				IsActive:       true,
			}); err != nil {
				return nil, fmt.Errorf("upsert route %s: %w", id, err)
			}
			report.Routes++
		}
	case "stops":
		for i, rec := range rows {
			id := pick(rec, "stop_id")
			name := pick(rec, "stop_name")
			lat, e1 := strconv.ParseFloat(pick(rec, "latitude"), 64)
			if e1 != nil {
				lat, e1 = strconv.ParseFloat(pick(rec, "stop_lat"), 64)
			}
			lon, e2 := strconv.ParseFloat(pick(rec, "longitude"), 64)
			if e2 != nil {
				lon, e2 = strconv.ParseFloat(pick(rec, "stop_lon"), 64)
			}
			if id == "" || name == "" || e1 != nil || e2 != nil {
				report.addErr("stops.csv", i+2, "missing id, name, or valid lat/lon")
				continue
			}
			if err := validation.ValidateCoordinates(lat, lon); err != nil {
				report.addErr("stops.csv", i+2, err.Error())
				continue
			}
			if err := q.UpsertStop(ctx, database.UpsertStopParams{
				StopID:    id,
				StopCode:  optPtr(pick(rec, "stop_code")),
				StopName:  name,
				Latitude:  lat,
				Longitude: lon,
				ZoneID:    optPtr(pick(rec, "zone_id")),
			}); err != nil {
				return nil, fmt.Errorf("upsert stop %s: %w", id, err)
			}
			report.Stops++
		}
	case "route_stops":
		for i, rec := range rows {
			routeID := pick(rec, "route_id")
			stopID := pick(rec, "stop_id")
			seq, e1 := strconv.Atoi(pick(rec, "stop_sequence"))
			dir, _ := strconv.Atoi(pick(rec, "direction_id"))
			dist, _ := strconv.ParseFloat(pick(rec, "shape_dist_traveled"), 64)
			if routeID == "" || stopID == "" || e1 != nil {
				report.addErr("route_stops.csv", i+2, "invalid route_stop row")
				continue
			}
			if err := q.UpsertRouteStop(ctx, database.UpsertRouteStopParams{
				RouteID:           routeID,
				DirectionID:       int32(dir),
				StopSequence:      int32(seq),
				StopID:            stopID,
				ShapeDistTraveled: dist,
			}); err != nil {
				report.addErr("route_stops.csv", i+2, err.Error())
				continue
			}
			report.RouteStops++
		}
	case "schedules":
		for i, rec := range rows {
			tripID := pick(rec, "trip_id")
			routeID := pick(rec, "route_id")
			stopID := pick(rec, "stop_id")
			serviceID := pick(rec, "service_id")
			if serviceID == "" {
				serviceID = "DAILY"
			}
			dir, _ := strconv.Atoi(pick(rec, "direction_id"))
			seq, e1 := strconv.Atoi(pick(rec, "stop_sequence"))
			arr, e2 := parseGTFSTime(pick(rec, "arrival_time"))
			dep, e3 := parseGTFSTime(pick(rec, "departure_time"))
			if e3 != nil {
				dep = arr
				e3 = e2
			}
			if tripID == "" || routeID == "" || stopID == "" || e1 != nil || e2 != nil {
				report.addErr("schedules.csv", i+2, "invalid schedule row")
				continue
			}
			if err := q.UpsertTrip(ctx, database.UpsertTripParams{
				TripID:      tripID,
				RouteID:     routeID,
				ServiceID:   serviceID,
				DirectionID: int32(dir),
			}); err != nil {
				report.addErr("schedules.csv", i+2, err.Error())
				continue
			}
			if err := q.UpsertStopTime(ctx, database.UpsertStopTimeParams{
				TripID:           tripID,
				StopSequence:     int32(seq),
				StopID:           stopID,
				ArrivalTimeSec:   int32(arr),
				DepartureTimeSec: int32(dep),
			}); err != nil {
				report.addErr("schedules.csv", i+2, err.Error())
				continue
			}
			report.StopTimes++
		}
	default:
		return nil, fmt.Errorf("unsupported csv kind %q (use routes, stops, route_stops, or schedules)", kind)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit csv import tx: %w", err)
	}
	report.DurationMS = time.Since(start).Milliseconds()
	return report, nil
}

func readZipCSV(f *zip.File) ([]map[string]string, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, 64*1024*1024))
	if err != nil {
		return nil, err
	}
	return readCSVBytes(data)
}

func readCSVBytes(data []byte) ([]map[string]string, error) {
	// Strip UTF-8 BOM if present.
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	r := csv.NewReader(bytes.NewReader(data))
	r.TrimLeadingSpace = true
	r.FieldsPerRecord = -1

	headers, err := r.Read()
	if err != nil {
		return nil, err
	}
	for i := range headers {
		headers[i] = strings.ToLower(strings.TrimSpace(headers[i]))
	}

	var out []map[string]string
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		row := make(map[string]string, len(headers))
		for i, h := range headers {
			if i < len(rec) {
				row[h] = strings.TrimSpace(rec[i])
			}
		}
		out = append(out, row)
	}
	return out, nil
}

func pick(row map[string]string, key string) string {
	return strings.TrimSpace(row[key])
}

func optPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func splitOriginDestination(longName string) (string, string) {
	for _, sep := range []string{" - ", " to ", " -> ", " — "} {
		if idx := strings.Index(longName, sep); idx > 0 {
			return strings.TrimSpace(longName[:idx]), strings.TrimSpace(longName[idx+len(sep):])
		}
	}
	return longName, ""
}

func parseGTFSDate(s string) (pgtype.Date, error) {
	t, err := time.Parse("20060102", s)
	if err != nil {
		return pgtype.Date{}, err
	}
	return pgtype.Date{Time: t, Valid: true}, nil
}

func parseGTFSTime(s string) (int, error) {
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return 0, fmt.Errorf("invalid HH:MM:SS time: %q", s)
	}
	h, e1 := strconv.Atoi(parts[0])
	m, e2 := strconv.Atoi(parts[1])
	sec, e3 := strconv.Atoi(parts[2])
	if e1 != nil || e2 != nil || e3 != nil || m < 0 || m >= 60 || sec < 0 || sec >= 60 || h < 0 {
		return 0, fmt.Errorf("invalid time values: %q", s)
	}
	return h*3600 + m*60 + sec, nil
}
