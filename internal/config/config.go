package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Database  DatabaseConfig  `yaml:"database"`
	Redis     RedisConfig     `yaml:"redis"`
	Kafka     KafkaConfig     `yaml:"kafka"`
	Telemetry TelemetryConfig `yaml:"telemetry"`
	ETA       ETAConfig       `yaml:"eta"`
	WebSocket WebSocketConfig `yaml:"websocket"`
	Auth      AuthConfig      `yaml:"auth"`
	GTFSRT    GTFSRTConfig    `yaml:"gtfs_rt"`
	Log       LogConfig       `yaml:"log"`
}

type ServerConfig struct {
	APIPort                 int           `yaml:"api_port"`
	WSPort                  int           `yaml:"ws_port"`
	ReadTimeout             time.Duration `yaml:"read_timeout"`
	WriteTimeout            time.Duration `yaml:"write_timeout"`
	IdleTimeout             time.Duration `yaml:"idle_timeout"`
	RequestTimeout          time.Duration `yaml:"request_timeout"`
	ShutdownTimeout         time.Duration `yaml:"shutdown_timeout"`
	MaxTelemetryBodyBytes   int64         `yaml:"max_telemetry_body_bytes"`
	MaxUploadBytes          int64         `yaml:"max_upload_bytes"`
	CORSAllowedOrigins      []string      `yaml:"cors_allowed_origins"`
	RateLimitRPS            float64       `yaml:"rate_limit_rps"`
	RateLimitBurst          int           `yaml:"rate_limit_burst"`
	TelemetryRateLimitRPS   float64       `yaml:"telemetry_rate_limit_rps"`
	TelemetryRateLimitBurst int           `yaml:"telemetry_rate_limit_burst"`
	PprofEnabled            bool          `yaml:"pprof_enabled"`
	PprofAddr               string        `yaml:"pprof_addr"`
}

type DatabaseConfig struct {
	URL             string        `yaml:"url"`
	MaxConns        int32         `yaml:"max_conns"`
	MinConns        int32         `yaml:"min_conns"`
	MaxConnLifetime time.Duration `yaml:"max_conn_lifetime"`
	MaxConnIdleTime time.Duration `yaml:"max_conn_idle_time"`
}

type RedisConfig struct {
	Addr             string        `yaml:"addr"`
	Password         string        `yaml:"password"`
	DB               int           `yaml:"db"`
	VehicleTTL       time.Duration `yaml:"vehicle_ttl"`
	RouteVehiclesTTL time.Duration `yaml:"route_vehicles_ttl"`
	ArrivalsTTL      time.Duration `yaml:"arrivals_ttl"`
}

type KafkaConfig struct {
	Brokers          []string      `yaml:"brokers"`
	GroupID          string        `yaml:"group_id"`
	RawTopic         string        `yaml:"raw_topic"`
	ProcessedTopic   string        `yaml:"processed_topic"`
	DLQTopic         string        `yaml:"dlq_topic"`
	ArrivalsTopic    string        `yaml:"arrivals_topic"`
	AlertsTopic      string        `yaml:"alerts_topic"`
	MaxRetries       int           `yaml:"max_retries"`
	RetryBackoff     time.Duration `yaml:"retry_backoff"`
	AutoCreateTopics bool          `yaml:"auto_create_topics"`
}

type TelemetryConfig struct {
	MaxFutureSkew     time.Duration `yaml:"max_future_skew"`
	MaxEventAge       time.Duration `yaml:"max_event_age"`
	StaleThreshold    time.Duration `yaml:"stale_threshold"`
	MaxSpeedMPS       float64       `yaml:"max_speed_mps"`
	MaxJumpMeters     float64       `yaml:"max_jump_meters"`
	WorkerConcurrency int           `yaml:"worker_concurrency"`
}

type ETAConfig struct {
	DefaultSpeedMPS       float64 `yaml:"default_speed_mps"`
	MinMovingSpeedMPS     float64 `yaml:"min_moving_speed_mps"`
	MaxSpeedMPS           float64 `yaml:"max_speed_mps"`
	EMAAlpha              float64 `yaml:"ema_alpha"`
	DwellTimeSeconds      int     `yaml:"dwell_time_seconds"`
	MaxOffRouteMeters     float64 `yaml:"max_off_route_meters"`
	ScheduleWindowMinutes int     `yaml:"schedule_window_minutes"`
}

type WebSocketConfig struct {
	MaxConnections            int           `yaml:"max_connections"`
	MaxSubscriptionsPerClient int           `yaml:"max_subscriptions_per_client"`
	MaxMessageBytes           int64         `yaml:"max_message_bytes"`
	SendBufferSize            int           `yaml:"send_buffer_size"`
	WriteWait                 time.Duration `yaml:"write_wait"`
	PongWait                  time.Duration `yaml:"pong_wait"`
	PingPeriod                time.Duration `yaml:"ping_period"`
}

type AuthConfig struct {
	AdminAPIKey string `yaml:"admin_api_key"`
}

type GTFSRTFeedConfig struct {
	Name                string            `yaml:"name"`
	VehiclePositionsURL string            `yaml:"vehicle_positions_url"`
	TripUpdatesURL      string            `yaml:"trip_updates_url"`
	ServiceAlertsURL    string            `yaml:"service_alerts_url"`
	Headers             map[string]string `yaml:"headers"`
	PollInterval        time.Duration     `yaml:"poll_interval"`
	Timeout             time.Duration     `yaml:"timeout"`
}

type GTFSRTConfig struct {
	Feeds []GTFSRTFeedConfig `yaml:"feeds"`
}

type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

func Default() Config {
	return Config{
		Server: ServerConfig{
			APIPort:                 8080,
			WSPort:                  8081,
			ReadTimeout:             15 * time.Second,
			WriteTimeout:            30 * time.Second,
			IdleTimeout:             60 * time.Second,
			RequestTimeout:          15 * time.Second,
			ShutdownTimeout:         20 * time.Second,
			MaxTelemetryBodyBytes:   64 * 1024,
			MaxUploadBytes:          50 * 1024 * 1024,
			CORSAllowedOrigins:      []string{"http://localhost:5173", "http://localhost:3000"},
			RateLimitRPS:            20,
			RateLimitBurst:          40,
			TelemetryRateLimitRPS:   100,
			TelemetryRateLimitBurst: 200,
			PprofEnabled:            false,
			PprofAddr:               "127.0.0.1:6060",
		},
		Database: DatabaseConfig{
			URL:             "postgres://yatrika:yatrika@localhost:5432/yatrika?sslmode=disable",
			MaxConns:        20,
			MinConns:        2,
			MaxConnLifetime: 30 * time.Minute,
			MaxConnIdleTime: 5 * time.Minute,
		},
		Redis: RedisConfig{
			Addr:             "localhost:6379",
			DB:               0,
			VehicleTTL:       15 * time.Minute,
			RouteVehiclesTTL: 30 * time.Minute,
			ArrivalsTTL:      5 * time.Minute,
		},
		Kafka: KafkaConfig{
			Brokers:          []string{"localhost:9092"},
			GroupID:          "yatrika-telemetry-worker-v1",
			RawTopic:         "rtc.vehicle.position.raw.v1",
			ProcessedTopic:   "rtc.vehicle.position.processed.v1",
			DLQTopic:         "rtc.vehicle.position.dlq.v1",
			ArrivalsTopic:    "rtc.vehicle.arrivals.v1",
			AlertsTopic:      "rtc.service.alerts.v1",
			MaxRetries:       3,
			RetryBackoff:     500 * time.Millisecond,
			AutoCreateTopics: true,
		},
		Telemetry: TelemetryConfig{
			MaxFutureSkew:     2 * time.Minute,
			MaxEventAge:       24 * time.Hour,
			StaleThreshold:    3 * time.Minute,
			MaxSpeedMPS:       39.0,
			MaxJumpMeters:     2500.0,
			WorkerConcurrency: 4,
		},
		ETA: ETAConfig{
			DefaultSpeedMPS:       7.5,
			MinMovingSpeedMPS:     1.5,
			MaxSpeedMPS:           22.2,
			EMAAlpha:              0.4,
			DwellTimeSeconds:      20,
			MaxOffRouteMeters:     1000.0,
			ScheduleWindowMinutes: 90,
		},
		WebSocket: WebSocketConfig{
			MaxConnections:            1000,
			MaxSubscriptionsPerClient: 25,
			MaxMessageBytes:           4096,
			SendBufferSize:            64,
			WriteWait:                 10 * time.Second,
			PongWait:                  60 * time.Second,
			PingPeriod:                45 * time.Second,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

// Load reads configuration from optional YAML file and applies environment overrides.
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config file %s: %w", path, err)
		}
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return Config{}, fmt.Errorf("parse config file %s: %w", path, err)
		}
	}
	applyEnv(&cfg)
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnv(cfg *Config) {
	if v := os.Getenv("YATRIKA_API_PORT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Server.APIPort = n
		}
	}
	if v := os.Getenv("YATRIKA_WS_PORT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Server.WSPort = n
		}
	}
	if v := os.Getenv("DATABASE_URL"); v != "" {
		cfg.Database.URL = v
	}
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		cfg.Redis.Addr = v
	}
	if v := os.Getenv("REDIS_PASSWORD"); v != "" {
		cfg.Redis.Password = v
	}
	if v := os.Getenv("REDIS_DB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Redis.DB = n
		}
	}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		parts := strings.Split(v, ",")
		brokers := make([]string, 0, len(parts))
		for _, p := range parts {
			if s := strings.TrimSpace(p); s != "" {
				brokers = append(brokers, s)
			}
		}
		if len(brokers) > 0 {
			cfg.Kafka.Brokers = brokers
		}
	}
	if v := os.Getenv("KAFKA_GROUP_ID"); v != "" {
		cfg.Kafka.GroupID = v
	}
	if v := os.Getenv("YATRIKA_ADMIN_API_KEY"); v != "" {
		cfg.Auth.AdminAPIKey = v
	}
	if v := os.Getenv("YATRIKA_CORS_ALLOWED_ORIGINS"); v != "" {
		parts := strings.Split(v, ",")
		origins := make([]string, 0, len(parts))
		for _, p := range parts {
			if s := strings.TrimSpace(p); s != "" {
				origins = append(origins, s)
			}
		}
		if len(origins) > 0 {
			cfg.Server.CORSAllowedOrigins = origins
		}
	}
	if v := os.Getenv("YATRIKA_LOG_LEVEL"); v != "" {
		cfg.Log.Level = v
	}
	if v := os.Getenv("YATRIKA_LOG_FORMAT"); v != "" {
		cfg.Log.Format = v
	}
	if v := os.Getenv("YATRIKA_PPROF_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.Server.PprofEnabled = b
		}
	}
	if v := os.Getenv("YATRIKA_PPROF_ADDR"); v != "" {
		cfg.Server.PprofAddr = v
	}
	if v := os.Getenv("YATRIKA_STALE_THRESHOLD"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Telemetry.StaleThreshold = d
		}
	}
}

func (c Config) Validate() error {
	if c.Server.APIPort <= 0 || c.Server.APIPort > 65535 {
		return fmt.Errorf("invalid api_port: %d", c.Server.APIPort)
	}
	if c.Server.WSPort <= 0 || c.Server.WSPort > 65535 {
		return fmt.Errorf("invalid ws_port: %d", c.Server.WSPort)
	}
	if c.Database.URL == "" {
		return fmt.Errorf("database.url is required")
	}
	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka.brokers must not be empty")
	}
	if c.Telemetry.WorkerConcurrency <= 0 {
		return fmt.Errorf("telemetry.worker_concurrency must be positive")
	}
	if c.ETA.EMAAlpha <= 0 || c.ETA.EMAAlpha > 1 {
		return fmt.Errorf("eta.ema_alpha must be in (0, 1]")
	}
	if c.WebSocket.PingPeriod >= c.WebSocket.PongWait {
		return fmt.Errorf("websocket.ping_period must be less than pong_wait")
	}
	return nil
}
