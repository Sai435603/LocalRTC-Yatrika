package geospatial

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHaversineMeters(t *testing.T) {
	koti := Point{Lat: 17.3850, Lon: 78.4867}
	ameerpet := Point{Lat: 17.4375, Lon: 78.4482}
	dist := HaversineMeters(koti, ameerpet)
	require.InDelta(t, 7120, dist, 200)
	require.InDelta(t, 0, HaversineMeters(koti, koti), 0.001)
}

func TestMatchPointToPolyline(t *testing.T) {
	line := []Point{
		{Lat: 17.3850, Lon: 78.4867},
		{Lat: 17.3950, Lon: 78.4867},
		{Lat: 17.4050, Lon: 78.4867},
	}
	onLine := Point{Lat: 17.3950, Lon: 78.4869}
	res, ok := MatchPointToPolyline(onLine, line)
	require.True(t, ok)
	require.InDelta(t, 21.0, res.CrossTrackM, 5.0)
	require.InDelta(t, res.TotalLengthM/2, res.DistanceAlongM, 30.0)
}
