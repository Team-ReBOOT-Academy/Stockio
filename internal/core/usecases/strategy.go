package usecases

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/ports"
)

type Config struct {
	AllowOutsideSession     bool
	RegistrationResultTopic string
	RecommendationTopic     string
	HeartbeatTopic          string
	AccountSecretKey        string
	AccountID               string
	AccountName             string
	GroupID                 string
	StrategyID              string
	StrategyName            string
	ServiceName             string
}

type StrategyService struct {
	store                    ports.StrategyStore
	cfg                      Config
	publisher                ports.EventPublisher
	consumer                 ports.EventSubscriber
	ids                      ports.IDGenerator
	logger                   ports.Logger
	startedAt                string
	instanceID               string
	processedCandles         atomic.Int64
	publishedRecommendations atomic.Int64
	lastProcessedSequence    atomic.Pointer[int64]
}

func NewStrategyService(cfg Config, pub ports.EventPublisher, sub ports.EventSubscriber, ids ports.IDGenerator, logger ports.Logger, store ports.StrategyStore) *StrategyService {
	return &StrategyService{
		cfg:        cfg,
		store:      store,
		publisher:  pub,
		consumer:   sub,
		ids:        ids,
		logger:     logger,
		startedAt:  time.Now().UTC().Format(time.RFC3339),
		instanceID: fmt.Sprintf("instance-%d", time.Now().UnixNano()),
	}
}

func (s *StrategyService) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sequence, err := s.store.LastSequence(ctx)
	if err != nil {
		return fmt.Errorf("restore strategy progress: %w", err)
	}
	s.lastProcessedSequence.Store(sequence)
	if sequence != nil {
		s.logger.Info("restored strategy progress", "last_sequence_number", *sequence)
	}
	msgChan, errChan := s.consumer.StartConsuming(ctx)
	assignmentCtx, cancelAssignment := context.WithTimeout(ctx, 30*time.Second)
	err = s.consumer.WaitForRegistrationResults(assignmentCtx)
	cancelAssignment()
	if err != nil {
		return fmt.Errorf("wait for registration result reader: %w", err)
	}

	reqID := s.ids.New()

	regPayload := domain.RegistrationRequestPayload{
		SecretKey:    s.cfg.AccountSecretKey,
		AccountID:    s.cfg.AccountID,
		AccountName:  s.cfg.AccountName,
		GroupID:      s.cfg.GroupID,
		StrategyID:   s.cfg.StrategyID,
		StrategyName: s.cfg.StrategyName,
		ServiceName:  s.cfg.ServiceName,
		Description:  "Intraday volume dry-up and range breakout",
	}

	payloadBytes, err := json.Marshal(regPayload)
	if err != nil {
		return fmt.Errorf("failed to marshal registration payload: %w", err)
	}

	req := domain.Envelope{
		EventID:       reqID,
		EventType:     "account.registration.request",
		SchemaVersion: "1.0",
		OccurredAt:    time.Now().UTC().Format(time.RFC3339),
		CorrelationID: reqID,
		Producer:      s.cfg.ServiceName,
		Payload:       payloadBytes,
	}

	s.logger.Info("sending registration request", "event_id", reqID)
	if err := s.publisher.Publish(ctx, "account.registration.request", s.cfg.ServiceName, req); err != nil {
		return fmt.Errorf("publish registration request: %w", err)
	}

	s.logger.Info("waiting for registration result", "timeout_seconds", 30, "topic", s.cfg.RegistrationResultTopic)
	registrationTimeout := time.NewTimer(30 * time.Second)
	defer registrationTimeout.Stop()
	registered := false

	for !registered {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-registrationTimeout.C:
			s.logger.Error("registration timed out", "event_id", reqID, "topic", s.cfg.RegistrationResultTopic)
			return fmt.Errorf("registration timeout")
		case err, ok := <-errChan:
			if !ok {
				return fmt.Errorf("kafka consumer stopped before registration")
			}
			s.logger.Error("kafka error", "error", err)
		case env, ok := <-msgChan:
			if !ok {
				return fmt.Errorf("kafka consumer stopped before registration")
			}
			if env.EventType == "account.registration.result" {
				if env.CausationID == nil || *env.CausationID != reqID {
					continue
				}
				var payload domain.RegistrationResultPayload
				if err := json.Unmarshal(env.Payload, &payload); err != nil {
					s.logger.Error("failed to unmarshal registration result", "error", err)
					continue
				}
				if payload.Status == "REGISTERED" {
					s.logger.Info("successfully registered")
					registered = true
				} else {
					return fmt.Errorf("registration rejected: %s", payload.Reason)
				}
			}
		}
	}
	s.consumer.ResumeMarketEvents()
	go s.heartbeatLoop(ctx)
	wakePublisher := make(chan struct{}, 1)
	wakePublisher <- struct{}{}
	publisherDone := make(chan struct{})
	publisherErr := make(chan error, 1)
	go func() {
		defer close(publisherDone)
		publisherErr <- s.runPublisher(ctx, wakePublisher)
	}()
	defer func() {
		cancel()
		<-publisherDone
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-publisherErr:
			if ctx.Err() != nil {
				return nil
			}
			return err
		case err, ok := <-errChan:
			if !ok {
				errChan = nil
				continue
			}
			s.logger.Error("kafka error", "error", err)
		case env, ok := <-msgChan:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("kafka consumer stopped")
			}
			if env == nil {
				continue
			}
			switch env.EventType {
			case "market.candle.closed":
				pending, err := s.processCandle(ctx, env)
				if err != nil && ctx.Err() == nil {
					return fmt.Errorf("process candle: %w", err)
				}
				if pending {
					select {
					case wakePublisher <- struct{}{}:
					default:
					}
				}
			case "strategy.recommendation.result":
				if err := s.processRecommendationResult(ctx, env); err != nil && ctx.Err() == nil {
					return fmt.Errorf("save recommendation result: %w", err)
				}
			}
		}
	}
}

func (s *StrategyService) processCandle(ctx context.Context, env *domain.Envelope) (bool, error) {
	started := time.Now()
	candle, err := domain.DecodeClosedCandle(*env)
	if err != nil {
		s.logger.Warn("invalid candle skipped", "error", err)
		return false, nil
	}

	created := false
	_, published, err := s.store.SaveCandle(ctx, *env, candle, func(state *domain.BreakoutState) (domain.Envelope, error) {
		event, err := s.newRecommendation(env, candle, state.EvaluateWithSessionPolicy(candle, s.cfg.AllowOutsideSession), started)
		created = err == nil
		return event, err
	})
	if err != nil {
		return false, err
	}
	if created {
		s.processedCandles.Add(1)
		sequence := candle.SequenceNumber
		s.lastProcessedSequence.Store(&sequence)
	}
	return !published, nil
}

func (s *StrategyService) runPublisher(ctx context.Context, wake <-chan struct{}) error {
	retry := time.NewTicker(5 * time.Second)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-retry.C:
		case <-wake:
		}
		if err := s.publishPending(ctx); err != nil {
			return err
		}
	}
}

// Only the publisher goroutine drains the outbox. Candle processing can keep
// saving progress while Kafka is slow or temporarily unavailable.
func (s *StrategyService) publishPending(ctx context.Context) error {
	const batchSize = 32
	for ctx.Err() == nil {
		events, err := s.store.Pending(ctx, batchSize)
		if err != nil {
			return fmt.Errorf("load unpublished recommendations: %w", err)
		}
		for _, event := range events {
			ok, err := s.publishSaved(ctx, event)
			if err != nil || !ok {
				return err
			}
		}
		if len(events) < batchSize {
			return nil
		}
	}
	return nil
}

func (s *StrategyService) publishSaved(ctx context.Context, event domain.Envelope) (bool, error) {
	var payload domain.RecommendationPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return false, err
	}
	// The platform key comes from the current environment and is never persisted.
	payload.SecretKey = s.cfg.AccountSecretKey
	var err error
	event.Payload, err = json.Marshal(payload)
	if err != nil {
		return false, err
	}
	if err := s.publisher.Publish(ctx, s.cfg.RecommendationTopic, event.EventID, event); err != nil {
		s.logger.Error("failed to publish recommendation", "error", err)
		return false, nil
	}
	if err := s.store.MarkPublished(ctx, event.EventID); err != nil {
		return false, fmt.Errorf("mark recommendation published: %w", err)
	}
	s.publishedRecommendations.Add(1)
	s.logger.Info("published recommendation", "signal", payload.Signal, "ticker", payload.Instrument,
		"seq", payload.SequenceNumber, "run_id", payload.RunID, "recommendation_id", event.EventID,
		"reason", payload.Reason, "metadata", payload.Metadata)
	return true, nil
}

func (s *StrategyService) processRecommendationResult(ctx context.Context, env *domain.Envelope) error {
	var result domain.RecommendationResultPayload
	if err := json.Unmarshal(env.Payload, &result); err != nil {
		return nil
	}
	if result.AccountID != s.cfg.AccountID || result.StrategyID != s.cfg.StrategyID {
		return nil
	}
	result.Position = env.Position
	matched, err := s.store.SaveResult(ctx, result)
	if err == nil && matched {
		s.logger.Info("received recommendation result", "recommendation_id", result.RecommendationID,
			"status", result.Status, "ticker", result.Instrument, "seq", result.SequenceNumber, "run_id", result.RunID)
	}
	return err
}

func (s *StrategyService) newRecommendation(env *domain.Envelope, candle domain.CandlePayload, decision domain.StrategyDecision, started time.Time) (domain.Envelope, error) {
	recID := s.ids.New()
	now := time.Now().UTC().Format(time.RFC3339)
	causationID := env.EventID
	recPayload := domain.RecommendationPayload{
		RecommendationID:  recID,
		SourceEventID:     env.EventID,
		RunID:             candle.RunID,
		StrategyID:        s.cfg.StrategyID,
		AccountID:         s.cfg.AccountID,
		GroupID:           s.cfg.GroupID,
		Instrument:        candle.Instrument.Ticker,
		SequenceNumber:    candle.SequenceNumber,
		Signal:            decision.Signal,
		Confidence:        decision.Confidence,
		SuggestedQuantity: decision.Lots,
		DataQuality:       decision.DataQuality,
		Reason:            decision.Reason,
		ProcessingTimeMs:  time.Since(started).Milliseconds(),
		Metadata:          decision.Metadata,
	}

	payloadBytes, err := json.Marshal(recPayload)
	if err != nil {
		return domain.Envelope{}, err
	}

	return domain.Envelope{
		EventID:       recID,
		EventType:     "strategy.recommendation.created",
		SchemaVersion: "1.0",
		OccurredAt:    now,
		CorrelationID: env.CorrelationID,
		CausationID:   &causationID,
		Producer:      s.cfg.ServiceName,
		Payload:       payloadBytes,
	}, nil
}

func (s *StrategyService) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now().UTC().Format(time.RFC3339)
			lastSeq := s.lastProcessedSequence.Load()

			hbPayload := domain.HeartbeatPayload{
				SecretKey:                   s.cfg.AccountSecretKey,
				AccountID:                   s.cfg.AccountID,
				GroupID:                     s.cfg.GroupID,
				StrategyID:                  s.cfg.StrategyID,
				ServiceName:                 s.cfg.ServiceName,
				InstanceID:                  s.instanceID,
				Status:                      "UP",
				StartedAt:                   s.startedAt,
				SentAt:                      now,
				ProcessedCandles:            s.processedCandles.Load(),
				PublishedRecommendations:    s.publishedRecommendations.Load(),
				LastProcessedSequenceNumber: lastSeq,
				Metadata:                    map[string]any{"version": "1.0.0"},
			}
			payloadBytes, err := json.Marshal(hbPayload)
			if err != nil {
				s.logger.Error("failed to marshal heartbeat payload", "error", err)
				continue
			}

			hb := domain.Envelope{
				EventID:       s.ids.New(),
				EventType:     "account.service.heartbeat",
				SchemaVersion: "1.0",
				OccurredAt:    now,
				Producer:      s.cfg.ServiceName,
				Payload:       payloadBytes,
			}

			if err := s.publisher.Publish(ctx, s.cfg.HeartbeatTopic, s.cfg.ServiceName, hb); err != nil {
				s.logger.Error("failed to publish heartbeat", "error", err)
			}
		}
	}
}
