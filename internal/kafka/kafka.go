package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/localrtc/yatrika/internal/config"
	"github.com/localrtc/yatrika/internal/domain"
	"github.com/localrtc/yatrika/internal/observability"
	kafkago "github.com/segmentio/kafka-go"
)

// Publisher defines the Kafka event publishing boundary.
type Publisher interface {
	PublishJSON(ctx context.Context, topic, key string, payload any) error
	Ping(ctx context.Context) error
	Close() error
}

type Producer struct {
	brokers []string
	writer  *kafkago.Writer
	metrics *observability.Metrics
	logger  *slog.Logger
}

func NewProducer(cfg config.KafkaConfig, metrics *observability.Metrics, logger *slog.Logger) *Producer {
	w := &kafkago.Writer{
		Addr:                   kafkago.TCP(cfg.Brokers...),
		Balancer:               &kafkago.Hash{}, // consistent key hashing -> per-vehicle partition ordering
		RequiredAcks:           kafkago.RequireAll,
		BatchTimeout:           20 * time.Millisecond,
		WriteTimeout:           10 * time.Second,
		ReadTimeout:            10 * time.Second,
		AllowAutoTopicCreation: cfg.AutoCreateTopics,
		Async:                  false,
	}
	return &Producer{
		brokers: cfg.Brokers,
		writer:  w,
		metrics: metrics,
		logger:  logger,
	}
}

func (p *Producer) PublishJSON(ctx context.Context, topic, key string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal kafka payload for %s: %w", topic, err)
	}
	msg := kafkago.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: data,
		Time:  time.Now().UTC(),
		Headers: []kafkago.Header{
			{Key: "schema_version", Value: []byte(domain.SchemaVersion)},
			{Key: "content_type", Value: []byte("application/json")},
		},
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		if p.metrics != nil {
			p.metrics.KafkaProducedTotal.WithLabelValues(topic, "error").Inc()
		}
		return fmt.Errorf("write kafka message to %s: %w", topic, err)
	}
	if p.metrics != nil {
		p.metrics.KafkaProducedTotal.WithLabelValues(topic, "ok").Inc()
	}
	return nil
}

func (p *Producer) Ping(ctx context.Context) error {
	if len(p.brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}
	dialer := &kafkago.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", p.brokers[0])
	if err != nil {
		return fmt.Errorf("dial kafka broker %s: %w", p.brokers[0], err)
	}
	defer func() { _ = conn.Close() }()
	_, err = conn.Brokers()
	return err
}

func (p *Producer) Close() error {
	if p.writer != nil {
		return p.writer.Close()
	}
	return nil
}

// EnsureTopics creates the required versioned topics on Kafka KRaft if they do not exist.
func EnsureTopics(ctx context.Context, cfg config.KafkaConfig, logger *slog.Logger) error {
	if len(cfg.Brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}
	dialer := &kafkago.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", cfg.Brokers[0])
	if err != nil {
		return fmt.Errorf("dial kafka for topic init: %w", err)
	}
	defer func() { _ = conn.Close() }()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("fetch kafka controller: %w", err)
	}
	ctrlAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	ctrlConn, err := dialer.DialContext(ctx, "tcp", ctrlAddr)
	if err != nil {
		return fmt.Errorf("dial kafka controller %s: %w", ctrlAddr, err)
	}
	defer func() { _ = ctrlConn.Close() }()

	topics := []kafkago.TopicConfig{
		{Topic: cfg.RawTopic, NumPartitions: 6, ReplicationFactor: 1},
		{Topic: cfg.ProcessedTopic, NumPartitions: 6, ReplicationFactor: 1},
		{Topic: cfg.DLQTopic, NumPartitions: 3, ReplicationFactor: 1},
		{Topic: cfg.ArrivalsTopic, NumPartitions: 6, ReplicationFactor: 1},
		{Topic: cfg.AlertsTopic, NumPartitions: 1, ReplicationFactor: 1},
	}

	if err := ctrlConn.CreateTopics(topics...); err != nil {
		return fmt.Errorf("create kafka topics: %w", err)
	}
	logger.Info("kafka topics verified", "count", len(topics))
	return nil
}

// MessageHandler processes a single raw Kafka message. Returning an error triggers retry/DLQ handling.
type MessageHandler func(ctx context.Context, topic, key string, value []byte) error

type Consumer struct {
	reader  *kafkago.Reader
	topic   string
	metrics *observability.Metrics
	logger  *slog.Logger
}

func NewConsumer(cfg config.KafkaConfig, topic, groupID string, metrics *observability.Metrics, logger *slog.Logger) *Consumer {
	if groupID == "" {
		groupID = cfg.GroupID
	}
	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        groupID,
		Topic:          topic,
		MinBytes:       1,
		MaxBytes:       10e6, // 10MB
		CommitInterval: 0,    // explicit manual commit after durable processing
		MaxWait:        500 * time.Millisecond,
		StartOffset:    kafkago.FirstOffset,
	})
	return &Consumer{
		reader:  r,
		topic:   topic,
		metrics: metrics,
		logger:  logger,
	}
}

// Run fetches messages with at-least-once semantics and commits offsets only after handler returns nil.
func (c *Consumer) Run(ctx context.Context, handler MessageHandler) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.logger.Warn("kafka fetch error", "topic", c.topic, "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		if c.metrics != nil {
			stats := c.reader.Stats()
			c.metrics.KafkaConsumerLag.WithLabelValues(c.topic, strconv.Itoa(msg.Partition)).Set(float64(stats.Lag))
		}

		err = handler(ctx, msg.Topic, string(msg.Key), msg.Value)
		if err != nil {
			if c.metrics != nil {
				c.metrics.KafkaConsumedTotal.WithLabelValues(c.topic, "error").Inc()
			}
			c.logger.Error("kafka handler returned unhandled error; not committing offset",
				"topic", c.topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", err,
			)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("kafka offset commit failed",
				"topic", c.topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", err,
			)
			continue
		}
		if c.metrics != nil {
			c.metrics.KafkaConsumedTotal.WithLabelValues(c.topic, "ok").Inc()
		}
	}
}

func (c *Consumer) Close() error {
	if c.reader != nil {
		return c.reader.Close()
	}
	return nil
}
