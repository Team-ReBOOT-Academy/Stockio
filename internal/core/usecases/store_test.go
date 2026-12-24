package usecases_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/identity"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/memory"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/usecases"
)

func TestCandleProgressContinuesWhileOutboxPublishIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	store := memory.New()
	oldCandle := strategyCandle(t, 1, "100", "MAIN_SESSION")
	candle, err := domain.DecodeClosedCandle(*oldCandle)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = store.SaveCandle(ctx, *oldCandle, candle, func(*domain.BreakoutState) (domain.Envelope, error) {
		return domain.Envelope{
			EventID: "queued-recommendation",
			Payload: encodeJSON(t, domain.RecommendationPayload{SourceEventID: oldCandle.EventID}),
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	messages := make(chan *domain.Envelope, 2)
	blocked, release := make(chan struct{}), make(chan struct{})
	published := make(chan domain.Envelope, 3)
	cfg := usecases.Config{RecommendationTopic: "strategy.recommendation.created"}
	broker := candleTestBroker{
		messages: messages,
		resume:   func() {},
		publish: func(topic, _ string, payload any) {
			event := payload.(domain.Envelope)
			switch topic {
			case "account.registration.request":
				messages <- &domain.Envelope{
					EventType: "account.registration.result", CausationID: &event.EventID,
					Payload: []byte(`{"status":"REGISTERED"}`),
				}
			case cfg.RecommendationTopic:
				if event.EventID == "queued-recommendation" {
					close(blocked)
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
				}
				published <- event
			}
		},
	}
	service := usecases.NewStrategyService(cfg, broker, broker, identity.UUIDGenerator{}, slog.New(slog.NewTextHandler(io.Discard, nil)), store)
	done := make(chan error, 1)
	go func() { done <- service.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("service.Run: %v", err)
		}
	}()

	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("outbox publisher did not start")
	}
	next := strategyCandle(t, 2, "101", "MAIN_SESSION")
	messages <- next
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		sequence, err := store.LastSequence(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if sequence != nil && *sequence == 2 {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("the new candle was not saved while publication was blocked")
		}
	}
	close(release)

	for _, source := range []*domain.Envelope{oldCandle, next} {
		select {
		case recommendation := <-published:
			var payload domain.RecommendationPayload
			if err := json.Unmarshal(recommendation.Payload, &payload); err != nil {
				t.Fatal(err)
			}
			if payload.SourceEventID != source.EventID {
				t.Fatalf("published recommendation for %q, want %q", payload.SourceEventID, source.EventID)
			}
		case <-ctx.Done():
			t.Fatal("expected queued and fresh recommendations to be sent")
		}
	}
}
