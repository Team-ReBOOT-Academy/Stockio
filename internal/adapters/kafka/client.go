package kafka

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type CheckpointStore interface {
	Checkpoints(context.Context) ([]domain.KafkaPosition, error)
	InitCheckpoints(context.Context, []domain.KafkaPosition) error
}

type Config struct {
	Checkpoints               CheckpointStore
	Brokers                   string
	Username                  string
	Password                  string
	ConsumerGroupID           string
	CandleTopic               string
	RegistrationResultTopic   string
	RecommendationResultTopic string
}

type Client struct {
	producer          *kgo.Client
	consumer          *kgo.Client
	registrationReady <-chan struct{}
	marketTopics      []string
}

func NewClient(cfg Config, logger *slog.Logger) (*Client, error) {
	saslOpt := kgo.SASL(scram.Auth{
		User: cfg.Username,
		Pass: cfg.Password,
	}.AsSha256Mechanism())
	tlsOpt := kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12})

	return newClient(cfg, logger, saslOpt, tlsOpt)
}

func newClient(cfg Config, logger *slog.Logger, transport ...kgo.Opt) (*Client, error) {
	common := append([]kgo.Opt{kgo.SeedBrokers(cfg.Brokers), kgo.DialTimeout(10 * time.Second)}, transport...)
	producerOptions := append(append([]kgo.Opt(nil), common...), kgo.ProducerBatchCompression(kgo.GzipCompression()))
	producer, err := kgo.NewClient(producerOptions...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka producer: %w", err)
	}

	startup := startupOffsets{
		registrationTopic: cfg.RegistrationResultTopic,
		registrationReady: make(chan struct{}),
		checkpoints:       cfg.Checkpoints,
		listEndOffsets: func(ctx context.Context, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			endOffsets, err := listEndOffsets(ctx, producer, assigned)
			if err != nil {
				logger.Warn("failed to prepare Kafka startup offsets", "error", err)
			}
			return endOffsets, err
		},
	}
	consumer, err := kgo.NewClient(append(common,
		kgo.ConsumerGroup(cfg.ConsumerGroupID),
		kgo.ConsumeTopics(cfg.CandleTopic, cfg.RegistrationResultTopic, cfg.RecommendationResultTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.AdjustFetchOffsetsFn(func(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			adjusted, err := startup.adjust(ctx, offsets)
			if err != nil {
				logger.Warn("failed to restore Kafka offsets", "error", err)
			}
			return adjusted, err
		}),
	)...)
	if err != nil {
		producer.Close()
		return nil, fmt.Errorf("failed to create kafka consumer: %w", err)
	}

	var marketTopics []string
	for _, topic := range []string{cfg.CandleTopic, cfg.RecommendationResultTopic} {
		if topic != cfg.RegistrationResultTopic {
			marketTopics = append(marketTopics, topic)
		}
	}
	consumer.PauseFetchTopics(marketTopics...)
	return &Client{
		producer:          producer,
		consumer:          consumer,
		registrationReady: startup.registrationReady,
		marketTopics:      marketTopics,
	}, nil
}

func (c *Client) WaitForRegistrationResults(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.registrationReady:
		return nil
	}
}

func (c *Client) ResumeMarketEvents() {
	c.consumer.ResumeFetchTopics(c.marketTopics...)
}

func (c *Client) Publish(ctx context.Context, topic string, key string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	record := &kgo.Record{
		Topic: topic,
		Key:   []byte(key),
		Value: data,
	}

	produceCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return c.producer.ProduceSync(produceCtx, record).FirstErr()
}

func (c *Client) StartConsuming(ctx context.Context) (<-chan *domain.Envelope, <-chan error) {
	out := make(chan *domain.Envelope, 100)
	errs := make(chan error, 10)

	go func() {
		defer close(out)
		defer close(errs)
		for {
			select {
			case <-ctx.Done():
				return
			default:
				fetches := c.consumer.PollFetches(ctx)
				if fetches.IsClientClosed() || ctx.Err() != nil {
					return
				}
				fetches.EachError(func(t string, p int32, err error) {
					select {
					case errs <- fmt.Errorf("kafka fetch error topic %s partition %d: %w", t, p, err):
					case <-ctx.Done():
					}
				})
				fetches.EachRecord(func(r *kgo.Record) {
					env, err := domain.DecodeEnvelope(r.Value)
					if err != nil {
						select {
						case errs <- fmt.Errorf("unmarshal error on topic %s: %w", r.Topic, err):
						case <-ctx.Done():
						}
						return
					}
					env.Position = &domain.KafkaPosition{Topic: r.Topic, Partition: r.Partition, NextOffset: r.Offset + 1}
					select {
					case out <- &env:
					case <-ctx.Done():
					}
				})
			}
		}
	}()

	return out, errs
}

func (c *Client) Close() {
	c.consumer.Close()
	c.producer.Close()
}
