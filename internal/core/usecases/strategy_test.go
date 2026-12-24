package usecases_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/identity"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/memory"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/usecases"
)

func TestStrategyPublishesOneWarmupHoldPerValidCandle(t *testing.T) {
	data, err := os.ReadFile("testdata/market.candle.closed.json")
	if err != nil {
		t.Fatal(err)
	}
	candle, err := domain.DecodeEnvelope(data)
	if err != nil {
		t.Fatal(err)
	}

	var payload map[string]json.RawMessage
	if err := json.Unmarshal(candle.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	payload["sequenceNumber"] = json.RawMessage(`43`)
	payload["candleTime"] = json.RawMessage(`"2026-12-10T09:31:00Z"`)
	next := candle
	next.EventID = "candle-43"
	next.CorrelationID = "candle-chain-43"
	next.Payload = encodeJSON(t, payload)
	delete(payload, "close")
	invalid := candle
	invalid.EventID = "candle-missing-close"
	invalid.Payload = encodeJSON(t, payload)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cfg := usecases.Config{
		RegistrationResultTopic: "account.registration.result",
		RecommendationTopic:     "strategy.recommendation.created",
		HeartbeatTopic:          "account.service.heartbeat",
		AccountSecretKey:        "test-key",
		AccountID:               "test-student",
		GroupID:                 "test-group",
		StrategyID:              "test-strategy",
		ServiceName:             "test-stockio",
	}
	messages := make(chan *domain.Envelope, 5)
	var recommendations []domain.Envelope
	broker := candleTestBroker{
		messages: messages,
		resume: func() {
			messages <- &invalid
			messages <- &candle
			messages <- &candle
			messages <- &next
		},
		publish: func(topic, key string, payload any) {
			switch topic {
			case "account.registration.request":
				request := payload.(domain.Envelope)
				messages <- &domain.Envelope{
					EventType:   "account.registration.result",
					CausationID: &request.EventID,
					Payload:     json.RawMessage(`{"status":"REGISTERED"}`),
				}
			case cfg.RecommendationTopic:
				event := payload.(domain.Envelope)
				if key != event.EventID {
					t.Errorf("Kafka key = %q, want recommendation event ID %q", key, event.EventID)
				}
				recommendations = append(recommendations, event)
				if event.CausationID != nil && *event.CausationID == next.EventID {
					cancel()
				}
			}
		},
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := usecases.NewStrategyService(cfg, broker, broker, identity.UUIDGenerator{}, logger, memory.New())
	if err := service.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(recommendations) != 2 {
		t.Fatalf("published %d recommendations, want 2 (one per distinct valid candle)", len(recommendations))
	}
	if ctx.Err() != context.Canceled {
		t.Fatalf("service did not publish the final candle's recommendation before the test deadline: %v", ctx.Err())
	}
	if recommendations[0].EventID == recommendations[1].EventID {
		t.Error("recommendations for distinct candles share an event ID")
	}

	for i, source := range []domain.Envelope{candle, next} {
		result := recommendations[i]
		if result.EventID == "" || result.EventID == source.EventID || result.EventType != "strategy.recommendation.created" ||
			result.SchemaVersion != "1.0" || result.Producer != cfg.ServiceName {
			t.Errorf("invalid recommendation envelope: %+v", result)
		}
		if result.CorrelationID != source.CorrelationID || result.CausationID == nil || *result.CausationID != source.EventID {
			t.Errorf("recommendation envelope is not linked to candle %q: %+v", source.EventID, result)
		}
		var fields map[string]any
		if err := json.Unmarshal(result.Payload, &fields); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"recommendationId":  result.EventID,
			"sourceEventId":     source.EventID,
			"runId":             "test-run",
			"sequenceNumber":    float64(42 + i),
			"accountId":         cfg.AccountID,
			"strategyId":        cfg.StrategyID,
			"groupId":           cfg.GroupID,
			"instrument":        "DEMO",
			"signal":            "HOLD",
			"confidence":        float64(0),
			"suggestedQuantity": float64(0),
			"dataQuality":       "OK",
		}
		for field, expected := range want {
			if fields[field] != expected {
				t.Errorf("candle %q: %s = %v, want %v", source.EventID, field, fields[field], expected)
			}
		}
		if reason, ok := fields["reason"].(string); !ok || reason == "" {
			t.Errorf("reason = %v, want non-empty string", fields["reason"])
		}
		if metadata, ok := fields["metadata"].(map[string]any); !ok || metadata["warmup"] != true {
			t.Errorf("metadata = %v, want explicit warmup flag", fields["metadata"])
		}
		if duration, ok := fields["processingTimeMs"].(float64); !ok || duration < 0 {
			t.Errorf("processingTimeMs = %v, want non-negative number", fields["processingTimeMs"])
		}
	}
}

func TestRejectMalformedCandleEnvelope(t *testing.T) {
	for _, test := range []struct{ name, message string }{
		{"invalid JSON", `{"eventType":`},
		{"missing causationId", `{"eventType":"market.candle.closed","payload":{}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := domain.DecodeEnvelope([]byte(test.message)); err == nil {
				t.Fatal("DecodeEnvelope accepted an invalid message")
			}
		})
	}
}

func TestStrategyPublishesCloseForConfirmedPosition(t *testing.T) {
	cfg := usecases.Config{
		RecommendationTopic: "strategy.recommendation.created", AccountID: "student",
		StrategyID: "volume-dry-up-release-burenko", ServiceName: "stockio",
	}
	messages := make(chan *domain.Envelope, 23)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var recommendations []domain.RecommendationPayload
	broker := candleTestBroker{
		messages: messages,
		resume: func() {
			for i := 1; i <= 12; i++ {
				messages <- strategyCandle(t, i, "100", "MAIN_SESSION")
			}
			messages <- strategyCandle(t, 13, "102", "MAIN_SESSION")
		},
		publish: func(topic, _ string, payload any) {
			switch topic {
			case "account.registration.request":
				request := payload.(domain.Envelope)
				messages <- &domain.Envelope{
					EventType: "account.registration.result", CausationID: &request.EventID,
					Payload: json.RawMessage(`{"status":"REGISTERED"}`),
				}
			case cfg.RecommendationTopic:
				event := payload.(domain.Envelope)
				var recommendation domain.RecommendationPayload
				if err := json.Unmarshal(event.Payload, &recommendation); err != nil {
					t.Fatal(err)
				}
				recommendations = append(recommendations, recommendation)
				if recommendation.SequenceNumber == 13 {
					shares := 20
					messages <- &domain.Envelope{
						EventType: "strategy.recommendation.result",
						Payload: encodeJSON(t, domain.RecommendationResultPayload{
							RecommendationID: event.EventID, SourceEventID: recommendation.SourceEventID,
							AccountID: cfg.AccountID, StrategyID: cfg.StrategyID,
							RunID: "run", Instrument: "DEMO", SequenceNumber: 13, Status: "ACCEPTED",
							AccountPortfolio: &domain.AccountPortfolio{PositionQuantity: &shares},
						}),
					}
					messages <- strategyCandle(t, 14, "102", "FLATTEN")
				}
				if recommendation.SequenceNumber == 14 {
					cancel()
				}
			}
		},
	}
	service := usecases.NewStrategyService(cfg, broker, broker, identity.UUIDGenerator{}, slog.New(slog.NewTextHandler(io.Discard, nil)), memory.New())
	if err := service.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(recommendations) != 14 {
		t.Fatalf("published %d recommendations, want 14", len(recommendations))
	}
	buy, closePosition := recommendations[12], recommendations[13]
	if buy.Signal != "BUY" || buy.SuggestedQuantity != 1 {
		t.Errorf("unexpected opening recommendation: %+v", buy)
	}
	if closePosition.Signal != "SELL" || closePosition.SuggestedQuantity != 2 ||
		closePosition.Metadata["positionEffect"] != "CLOSE" || closePosition.Metadata["targetPosition"] != float64(0) {
		t.Errorf("unexpected closing recommendation: %+v", closePosition)
	}
}

func strategyCandle(t *testing.T, sequence int, closePrice, phase string) *domain.Envelope {
	t.Helper()
	stamp := fmt.Sprintf("2026-12-10T09:%02d:00Z", sequence)
	high, low, volume := "100.25", "99.75", int64(100)
	if sequence > 9 && sequence <= 12 {
		volume = 40
	}
	if sequence >= 13 {
		high = "103"
	}
	return &domain.Envelope{
		EventID: fmt.Sprintf("candle-%d", sequence), EventType: "market.candle.closed", SchemaVersion: "1.0",
		OccurredAt: stamp, CorrelationID: "run", Producer: "test-feed",
		Payload: encodeJSON(t, domain.CandlePayload{
			RunID: "run", GroupID: "market", Timeframe: "1m", SequenceNumber: int64(sequence), CandleTime: stamp,
			Instrument:  domain.Instrument{Ticker: "DEMO", LotSize: 10, Currency: "RUB"},
			TradingDate: "2026-12-10", SessionPhase: phase, Open: "100", High: high, Low: low, Close: closePrice, Volume: volume,
		}),
	}
}

type candleTestBroker struct {
	messages <-chan *domain.Envelope
	resume   func()
	publish  func(topic, key string, payload any)
}

func (b candleTestBroker) StartConsuming(context.Context) (<-chan *domain.Envelope, <-chan error) {
	return b.messages, nil
}

func (candleTestBroker) WaitForRegistrationResults(context.Context) error { return nil }

func (b candleTestBroker) ResumeMarketEvents() { b.resume() }

func (b candleTestBroker) Publish(_ context.Context, topic, key string, payload any) error {
	b.publish(topic, key, payload)
	return nil
}

func encodeJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
