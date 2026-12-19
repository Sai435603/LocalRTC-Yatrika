package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec

	TelemetryIngestedTotal  *prometheus.CounterVec
	TelemetryInvalidTotal   *prometheus.CounterVec
	TelemetryDuplicateTotal prometheus.Counter
	TelemetryAnomalyTotal   *prometheus.CounterVec

	KafkaProducedTotal *prometheus.CounterVec
	KafkaConsumedTotal *prometheus.CounterVec
	KafkaFailuresTotal *prometheus.CounterVec
	KafkaDLQTotal      prometheus.Counter
	KafkaConsumerLag   *prometheus.GaugeVec

	RedisOpDuration *prometheus.HistogramVec
	DBQueryDuration *prometheus.HistogramVec

	ETACalculationDuration prometheus.Histogram
	StaleVehiclesCount     prometheus.Gauge

	WSActiveConnections prometheus.Gauge
	WSMessagesPublished *prometheus.CounterVec
}

func NewMetrics(reg prometheus.Registerer, namespace string) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	f := promauto.With(reg)
	if namespace == "" {
		namespace = "yatrika"
	}

	return &Metrics{
		HTTPRequestsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "http_requests_total",
			Help:      "Total HTTP requests handled.",
		}, []string{"method", "route", "status"}),

		HTTPRequestDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "http_request_duration_seconds",
			Help:      "HTTP request latency distribution.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"method", "route"}),

		TelemetryIngestedTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "telemetry_ingested_total",
			Help:      "Incoming telemetry events accepted for Kafka publication.",
		}, []string{"source"}),

		TelemetryInvalidTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "telemetry_invalid_total",
			Help:      "Rejected invalid telemetry events by reason.",
		}, []string{"reason"}),

		TelemetryDuplicateTotal: f.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "telemetry_duplicate_total",
			Help:      "Duplicate telemetry events skipped idempotently.",
		}),

		TelemetryAnomalyTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "telemetry_anomaly_total",
			Help:      "Telemetry events flagged for GPS anomalies.",
		}, []string{"reason"}),

		KafkaProducedTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "kafka_produced_total",
			Help:      "Total Kafka messages produced by topic and result.",
		}, []string{"topic", "result"}),

		KafkaConsumedTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "kafka_consumed_total",
			Help:      "Total Kafka messages consumed by topic and result.",
		}, []string{"topic", "result"}),

		KafkaFailuresTotal: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "kafka_processing_failures_total",
			Help:      "Kafka message processing failures before retry/DLQ.",
		}, []string{"topic", "stage"}),

		KafkaDLQTotal: f.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "kafka_dlq_total",
			Help:      "Total messages routed to the telemetry DLQ topic.",
		}),

		KafkaConsumerLag: f.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "kafka_consumer_lag",
			Help:      "Latest observed Kafka consumer lag.",
		}, []string{"topic", "partition"}),

		RedisOpDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "redis_operation_duration_seconds",
			Help:      "Redis operation latency distribution.",
			Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5},
		}, []string{"operation"}),

		DBQueryDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "db_query_duration_seconds",
			Help:      "PostgreSQL/PostGIS query latency distribution.",
			Buckets:   []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
		}, []string{"operation"}),

		ETACalculationDuration: f.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "eta_calculation_duration_seconds",
			Help:      "Time spent computing ETA predictions for a vehicle update.",
			Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25},
		}),

		StaleVehiclesCount: f.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "stale_vehicles_count",
			Help:      "Number of tracked vehicles currently marked stale.",
		}),

		WSActiveConnections: f.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "ws_active_connections",
			Help:      "Currently connected WebSocket clients.",
		}),

		WSMessagesPublished: f.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "ws_messages_published_total",
			Help:      "Total WebSocket messages delivered to subscribers.",
		}, []string{"event"}),
	}
}
