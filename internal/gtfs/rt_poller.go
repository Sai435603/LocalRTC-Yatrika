package gtfs

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/localrtc/yatrika/internal/config"
)

// FeedHandler receives raw fetched GTFS-RT payloads (vehicle positions, trip updates, or alerts).
type FeedHandler func(ctx context.Context, feedName, kind string, body []byte) error

// RTPollerManager runs independent polling goroutines per configured GTFS-RT feed
// (following OneBusAway/maglev's isolated feed-polling architecture with exponential backoff).
type RTPollerManager struct {
	feeds   []config.GTFSRTFeedConfig
	handler FeedHandler
	logger  *slog.Logger
}

func NewRTPollerManager(feeds []config.GTFSRTFeedConfig, handler FeedHandler, logger *slog.Logger) *RTPollerManager {
	return &RTPollerManager{
		feeds:   feeds,
		handler: handler,
		logger:  logger,
	}
}

func (m *RTPollerManager) Start(ctx context.Context) *sync.WaitGroup {
	var wg sync.WaitGroup
	if len(m.feeds) == 0 {
		m.logger.Info("no GTFS-RT feeds configured; skipping feed poller startup")
		return &wg
	}

	for _, feed := range m.feeds {
		if feed.VehiclePositionsURL != "" {
			wg.Add(1)
			go m.pollLoop(ctx, &wg, feed, "vehicle_positions", feed.VehiclePositionsURL)
		}
		if feed.TripUpdatesURL != "" {
			wg.Add(1)
			go m.pollLoop(ctx, &wg, feed, "trip_updates", feed.TripUpdatesURL)
		}
		if feed.ServiceAlertsURL != "" {
			wg.Add(1)
			go m.pollLoop(ctx, &wg, feed, "service_alerts", feed.ServiceAlertsURL)
		}
	}
	return &wg
}

func (m *RTPollerManager) pollLoop(ctx context.Context, wg *sync.WaitGroup, feed config.GTFSRTFeedConfig, kind, url string) {
	defer wg.Done()

	interval := feed.PollInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	timeout := feed.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	client := &http.Client{Timeout: timeout}

	consecutiveErrors := 0
	const maxBackoff = 2 * time.Minute

	for {
		err := m.fetchOnce(ctx, client, feed, kind, url)
		if err != nil {
			consecutiveErrors++
			backoff := interval * time.Duration(1<<min(consecutiveErrors, 4))
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			m.logger.Warn("gtfs-rt poll failed",
				"feed", feed.Name,
				"kind", kind,
				"consecutive_errors", consecutiveErrors,
				"next_retry", backoff.String(),
				"error", err,
			)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			continue
		}

		if consecutiveErrors > 0 {
			m.logger.Info("gtfs-rt poll recovered", "feed", feed.Name, "kind", kind)
			consecutiveErrors = 0
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

func (m *RTPollerManager) fetchOnce(ctx context.Context, client *http.Client, feed config.GTFSRTFeedConfig, kind, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	for k, v := range feed.Headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return err
	}
	if m.handler != nil {
		return m.handler(ctx, feed.Name, kind, body)
	}
	return nil
}
