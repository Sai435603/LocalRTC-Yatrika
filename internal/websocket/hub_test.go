package ws

import (
	"testing"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/observability"
	"github.com/stretchr/testify/require"
)

func TestChannelKeyMapping(t *testing.T) {
	require.Equal(t, "route:RTC_25", ChannelKey("route", "RTC_25"))
	require.Equal(t, "stop:STOP_101", ChannelKey("stop", "STOP_101"))
	require.Equal(t, "vehicle:BUS_102", ChannelKey("vehicle", "BUS_102"))
	require.Equal(t, "alerts:all", ChannelKey("alerts", ""))

	require.Equal(t, "route:RTC_25", RedisChannelToKey("yatrika:live:route:RTC_25"))
	require.Equal(t, "stop:STOP_101", RedisChannelToKey("yatrika:live:stop:STOP_101"))
	require.Equal(t, "vehicle:BUS_102", RedisChannelToKey("yatrika:live:vehicle:BUS_102"))
	require.Equal(t, "alerts:all", RedisChannelToKey("yatrika:live:alerts"))
}

func TestHubScopedBroadcast(t *testing.T) {
	cfg := config.Default().WebSocket
	logger := observability.NewLogger("error", "json", "ws-test")
	hub := NewHub(cfg, []string{"*"}, nil, logger)

	c1 := &Client{hub: hub, send: make(chan []byte, 4), subs: make(map[string]struct{})}
	c2 := &Client{hub: hub, send: make(chan []byte, 4), subs: make(map[string]struct{})}
	hub.register(c1)
	hub.register(c2)

	ok, _ := hub.Subscribe(c1, "route", "RTC_25")
	require.True(t, ok)
	ok, _ = hub.Subscribe(c2, "route", "RTC_99")
	require.True(t, ok)

	n := hub.Broadcast("route:RTC_25", []byte(`{"event":"vehicle_position_updated"}`))
	require.Equal(t, 1, n)
	require.Len(t, c1.send, 1)
	require.Len(t, c2.send, 0)

	hub.Unsubscribe(c1, "route", "RTC_25")
	require.Equal(t, 0, hub.TopicSubscriberCount("route:RTC_25"))
}
