package geospatial

import "math"

const earthRadiusMeters = 6371000.0

// Point represents a WGS-84 coordinate.
type Point struct {
	Lat float64
	Lon float64
}

// HaversineMeters returns great-circle distance between two coordinates in meters.
func HaversineMeters(a, b Point) float64 {
	dLat := degToRad(b.Lat - a.Lat)
	dLon := degToRad(b.Lon - a.Lon)
	lat1 := degToRad(a.Lat)
	lat2 := degToRad(b.Lat)

	sinDLat := math.Sin(dLat / 2)
	sinDLon := math.Sin(dLon / 2)
	h := sinDLat*sinDLat + math.Cos(lat1)*math.Cos(lat2)*sinDLon*sinDLon
	if h > 1 {
		h = 1
	}
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}

// BearingDeg returns initial compass bearing [0, 360) from a to b.
func BearingDeg(a, b Point) float64 {
	lat1 := degToRad(a.Lat)
	lat2 := degToRad(b.Lat)
	dLon := degToRad(b.Lon - a.Lon)
	y := math.Sin(dLon) * math.Cos(lat2)
	x := math.Cos(lat1)*math.Sin(lat2) - math.Sin(lat1)*math.Cos(lat2)*math.Cos(dLon)
	deg := math.Atan2(y, x) * 180.0 / math.Pi
	return math.Mod(deg+360.0, 360.0)
}

// CumulativeDistances returns cumulative distance in meters along a polyline.
func CumulativeDistances(pts []Point) []float64 {
	cum := make([]float64, len(pts))
	for i := 1; i < len(pts); i++ {
		cum[i] = cum[i-1] + HaversineMeters(pts[i-1], pts[i])
	}
	return cum
}

// MatchResult describes a point snapped onto a polyline.
type MatchResult struct {
	SegmentIndex     int
	DistanceAlongM   float64 // distance from polyline start to snapped point
	CrossTrackM      float64 // perpendicular distance from point to polyline
	Projected        Point
	TotalLengthM     float64
	SegmentBearingDeg float64
}

// MatchPointToPolyline projects p onto the closest segment of polyline using local equirectangular math.
// Accurate for urban/regional transit corridors (< 100 km).
func MatchPointToPolyline(p Point, line []Point) (MatchResult, bool) {
	if len(line) == 0 {
		return MatchResult{}, false
	}
	if len(line) == 1 {
		return MatchResult{
			SegmentIndex:   0,
			DistanceAlongM: 0,
			CrossTrackM:    HaversineMeters(p, line[0]),
			Projected:      line[0],
			TotalLengthM:   0,
		}, true
	}

	cum := CumulativeDistances(line)
	total := cum[len(cum)-1]

	best := MatchResult{CrossTrackM: math.MaxFloat64, TotalLengthM: total}
	refLatRad := degToRad(p.Lat)
	cosLat := math.Cos(refLatRad)

	toLocal := func(pt Point) (x, y float64) {
		x = degToRad(pt.Lon-p.Lon) * earthRadiusMeters * cosLat
		y = degToRad(pt.Lat-p.Lat) * earthRadiusMeters
		return x, y
	}

	for i := 0; i < len(line)-1; i++ {
		ax, ay := toLocal(line[i])
		bx, by := toLocal(line[i+1])
		dx := bx - ax
		dy := by - ay
		lenSq := dx*dx + dy*dy

		var t float64
		if lenSq > 0 {
			// Project origin (p) onto AB
			t = -(ax*dx + ay*dy) / lenSq
			if t < 0 {
				t = 0
			} else if t > 1 {
				t = 1
			}
		}

		px := ax + t*dx
		py := ay + t*dy
		dist := math.Hypot(px, py)
		if dist < best.CrossTrackM {
			segLen := cum[i+1] - cum[i]
			proj := Point{
				Lat: line[i].Lat + t*(line[i+1].Lat-line[i].Lat),
				Lon: line[i].Lon + t*(line[i+1].Lon-line[i].Lon),
			}
			best = MatchResult{
				SegmentIndex:      i,
				DistanceAlongM:    cum[i] + t*segLen,
				CrossTrackM:       dist,
				Projected:         proj,
				TotalLengthM:      total,
				SegmentBearingDeg: BearingDeg(line[i], line[i+1]),
			}
		}
	}
	return best, true
}

func degToRad(d float64) float64 {
	return d * math.Pi / 180.0
}
