package ws

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/observability"
	redisstore "github.com/localrtc/yatrika/internal/redis"
	"github.com/localrtc/yatrika/internal/validation"
)

// ClientMessage defines the JSON command sent by WebSocket clients.
type ClientMessage struct {
	Action string `json:"action"` // "subscribe" | "unsubscribe" | "ping"
	Type   string `json:"type"`   // "route" | "stop" | "vehicle" | "alerts"
	ID     string `json:"id"`
}

type ServerMessage struct {
	Event   string `json:"event"`
	Type    string `json:"type,omitempty"`
	ID      string `json:"id,omitempty"`
	Message string `json:"message,omitempty"`
	Data    any    `json:"data,omitempty"`
}

// ChannelKey normalizes subscription topics into canonical keys (e.g. "route:RTC_25").
func ChannelKey(subType, id string) string {
	t := strings.ToLower(strings.TrimSpace(subType))
	if t == "alerts" {
		return "alerts:all"
	}
	return t + ":" + strings.TrimSpace(id)
}

// RedisChannelToKey converts Redis Pub/Sub channel names back into Hub subscription keys.
func RedisChannelToKey(ch string) string {
	switch {
	case ch == redisstore.ChannelAlerts:
		return "alerts:all"
	case strings.HasPrefix(ch, "yatrika:live:route:"):
		return "route:" + strings.TrimPrefix(ch, "yatrika:live:route:")
	case strings.HasPrefix(ch, "yatrika:live:stop:"):
		return "stop:" + strings.TrimPrefix(ch, "yatrika:live:stop:")
	case strings.HasPrefix(ch, "yatrika:live:vehicle:"):
		return "vehicle:" + strings.TrimPrefix(ch, "yatrika:live:vehicle:")
	default:
		return ""
	}
}

type Client struct {
	hub    *Hub
	conn   *websocket.Conn
	send   chan []byte
	subsMu sync.Mutex
	subs   map[string]struct{}
	closed bool
}

// Hub manages concurrent WebSocket clients and topic-scoped fan-out.
// Never broadcasts every event to every connected client.
type Hub struct {
	cfg      config.WebSocketConfig
	origins  map[string]struct{}
	allowAll bool
	upgrader websocket.Upgrader
	metrics  *observability.Metrics
	logger   *slog.Logger

	mu      sync.RWMutex
	clients map[*Client]struct{}
	topics  map[string]map[*Client]struct{}
}

func NewHub(cfg config.WebSocketConfig, allowedOrigins []string, metrics *observability.Metrics, logger *slog.Logger) *Hub {
	allowAll := false
	origins := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		if o == "*" {
			allowAll = true
		}
		origins[strings.TrimRight(o, "/")] = struct{}{}
	}
	h := &Hub{
		cfg:      cfg,
		origins:  origins,
		allowAll: allowAll,
		metrics:  metrics,
		logger:   logger,
		clients:  make(map[*Client]struct{}),
		topics:   make(map[string]map[*Client]struct{}),
	}
	h.upgrader = websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin:     h.checkOrigin,
	}
	return h
}

func (h *Hub) checkOrigin(r *http.Request) bool {
	origin := strings.TrimRight(r.Header.Get("Origin"), "/")
	if origin == "" || h.allowAll {
		return true
	}
	_, ok := h.origins[origin]
	return ok
}

func (h *Hub) ActiveConnections() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

func (h *Hub) TopicSubscriberCount(topicKey string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.topics[topicKey])
}

// Broadcast delivers raw JSON payload ONLY to clients subscribed to topicKey.
// Uses non-blocking sends to apply backpressure and disconnect slow consumers.
func (h *Hub) Broadcast(topicKey string, payload []byte) int {
	h.mu.RLock()
	subs := h.topics[topicKey]
	if len(subs) == 0 {
		h.mu.RUnlock()
		return 0
	}
	targets := make([]*Client, 0, len(subs))
	for c := range subs {
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	delivered := 0
	var slow []*Client
	for _, c := range targets {
		select {
		case c.send <- payload:
			delivered++
		default:
			slow = append(slow, c)
		}
	}
	for _, c := range slow {
		h.logger.Warn("disconnecting slow websocket client due to backpressure")
		h.unregister(c)
	}
	if delivered > 0 && h.metrics != nil {
		h.metrics.WSMessagesPublished.WithLabelValues(topicKeyEventHint(payload)).Add(float64(delivered))
	}
	return delivered
}

func topicKeyEventHint(payload []byte) string {
	var env struct {
		Event string `json:"event"`
	}
	if err := json.Unmarshal(payload, &env); err == nil && env.Event != "" {
		return env.Event
	}
	return "unknown"
}

// RunRedisBridge consumes scoped Redis Pub/Sub updates and routes them to subscribed WebSocket clients.
func (h *Hub) RunRedisBridge(ctx context.Context, store *redisstore.Store) {
	for {
		if ctx.Err() != nil {
			return
		}
		pubsub := store.PSubscribe(ctx, "yatrika:live:*")
		ch := pubsub.Channel()
		h.logger.Info("websocket gateway subscribed to redis pubsub", "pattern", "yatrika:live:*")

		loopDone := false
		for !loopDone {
			select {
			case <-ctx.Done():
				_ = pubsub.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					h.logger.Warn("redis pubsub channel closed; reconnecting")
					_ = pubsub.Close()
					loopDone = true
					break
				}
				key := RedisChannelToKey(msg.Channel)
				if key != "" {
					h.Broadcast(key, []byte(msg.Payload))
				}
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(1 * time.Second):
		}
	}
}

func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	if h.cfg.MaxConnections > 0 && h.ActiveConnections() >= h.cfg.MaxConnections {
		http.Error(w, "websocket connection limit reached", http.StatusServiceUnavailable)
		return
	}

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.logger.Debug("websocket upgrade failed", "error", err)
		return
	}

	bufSize := h.cfg.SendBufferSize
	if bufSize <= 0 {
		bufSize = 64
	}
	client := &Client{
		hub:  h,
		conn: conn,
		send: make(chan []byte, bufSize),
		subs: make(map[string]struct{}),
	}

	h.register(client)
	go client.writePump()
	go client.readPump()
}

func (h *Hub) register(c *Client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	n := len(h.clients)
	h.mu.Unlock()
	if h.metrics != nil {
		h.metrics.WSActiveConnections.Set(float64(n))
	}
}

func (h *Hub) unregister(c *Client) {
	c.subsMu.Lock()
	if c.closed {
		c.subsMu.Unlock()
		return
	}
	c.closed = true
	keys := make([]string, 0, len(c.subs))
	for k := range c.subs {
		keys = append(keys, k)
	}
	c.subs = make(map[string]struct{})
	c.subsMu.Unlock()

	h.mu.Lock()
	delete(h.clients, c)
	for _, k := range keys {
		if m, ok := h.topics[k]; ok {
			delete(m, c)
			if len(m) == 0 {
				delete(h.topics, k)
			}
		}
	}
	n := len(h.clients)
	h.mu.Unlock()

	close(c.send)
	_ = c.conn.Close()
	if h.metrics != nil {
		h.metrics.WSActiveConnections.Set(float64(n))
	}
}

func (h *Hub) Subscribe(c *Client, subType, id string) (bool, string) {
	t := strings.ToLower(strings.TrimSpace(subType))
	switch t {
	case "route", "stop", "vehicle":
		if err := validation.ValidateID("id", id); err != nil {
			return false, err.Error()
		}
	case "alerts":
		id = "all"
	default:
		return false, "unsupported subscription type (use route, stop, vehicle, or alerts)"
	}
	key := ChannelKey(t, id)

	c.subsMu.Lock()
	if c.closed {
		c.subsMu.Unlock()
		return false, "connection closed"
	}
	if _, exists := c.subs[key]; exists {
		c.subsMu.Unlock()
		return true, ""
	}
	if h.cfg.MaxSubscriptionsPerClient > 0 && len(c.subs) >= h.cfg.MaxSubscriptionsPerClient {
		c.subsMu.Unlock()
		return false, "subscription limit exceeded"
	}
	c.subs[key] = struct{}{}
	c.subsMu.Unlock()

	h.mu.Lock()
	m, ok := h.topics[key]
	if !ok {
		m = make(map[*Client]struct{})
		h.topics[key] = m
	}
	m[c] = struct{}{}
	h.mu.Unlock()
	return true, ""
}

func (h *Hub) Unsubscribe(c *Client, subType, id string) {
	key := ChannelKey(subType, id)
	c.subsMu.Lock()
	delete(c.subs, key)
	c.subsMu.Unlock()

	h.mu.Lock()
	if m, ok := h.topics[key]; ok {
		delete(m, c)
		if len(m) == 0 {
			delete(h.topics, key)
		}
	}
	h.mu.Unlock()
}

func (h *Hub) Shutdown() {
	h.mu.RLock()
	all := make([]*Client, 0, len(h.clients))
	for c := range h.clients {
		all = append(all, c)
	}
	h.mu.RUnlock()
	for _, c := range all {
		h.unregister(c)
	}
}

func (c *Client) sendJSON(msg ServerMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	select {
	case c.send <- data:
	default:
	}
}

func (c *Client) readPump() {
	defer c.hub.unregister(c)

	maxBytes := c.hub.cfg.MaxMessageBytes
	if maxBytes <= 0 {
		maxBytes = 4096
	}
	c.conn.SetReadLimit(maxBytes)
	_ = c.conn.SetReadDeadline(time.Now().Add(c.hub.cfg.PongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(c.hub.cfg.PongWait))
	})

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		var cmd ClientMessage
		if err := json.Unmarshal(data, &cmd); err != nil {
			c.sendJSON(ServerMessage{Event: "error", Message: "invalid JSON message"})
			continue
		}
		switch strings.ToLower(strings.TrimSpace(cmd.Action)) {
		case "subscribe":
			ok, reason := c.hub.Subscribe(c, cmd.Type, cmd.ID)
			if !ok {
				c.sendJSON(ServerMessage{Event: "error", Message: reason})
				continue
			}
			c.sendJSON(ServerMessage{Event: "subscribed", Type: strings.ToLower(cmd.Type), ID: cmd.ID})
		case "unsubscribe":
			c.hub.Unsubscribe(c, cmd.Type, cmd.ID)
			c.sendJSON(ServerMessage{Event: "unsubscribed", Type: strings.ToLower(cmd.Type), ID: cmd.ID})
		case "ping":
			c.sendJSON(ServerMessage{Event: "pong"})
		default:
			c.sendJSON(ServerMessage{Event: "error", Message: "unsupported action (use subscribe, unsubscribe, or ping)"})
		}
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(c.hub.cfg.PingPeriod)
	defer func() {
		ticker.Stop()
		c.hub.unregister(c)
	}()

	for {
		select {
		case msg, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.hub.cfg.WriteWait))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.hub.cfg.WriteWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
