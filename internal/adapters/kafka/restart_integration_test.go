package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/identity"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/adapters/postgres"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/usecases"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestRestartReplaysMissedCandlesWithoutDuplicateRecommendations(t *testing.T) {
	broker, dsn := os.Getenv("STOCKIO_TEST_KAFKA"), os.Getenv("STOCKIO_TEST_DATABASE_URL")
	if broker == "" || dsn == "" {
		t.Skip("set STOCKIO_TEST_KAFKA and STOCKIO_TEST_DATABASE_URL for the integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	run := uuid.NewString()
	candles, registration, results, recommendations := run+"-candles", run+"-registration", run+"-results", run+"-recommendations"
	feed, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	create := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range []string{candles, registration, results, recommendations, run + "-heartbeat"} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, 1, 1
		if name == candles {
			topic.NumPartitions = 2
		}
		create.Topics = append(create.Topics, topic)
	}
	created, err := create.RequestWith(ctx, feed)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range created.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			t.Fatalf("create %s: %v", topic.Topic, err)
		}
	}

	send := func(seq int, partition int32, ticker string) {
		t.Helper()
		stamp := fmt.Sprintf("2026-12-21T09:%02d:00Z", seq)
		bar := domain.CandlePayload{
			RunID: run, GroupID: "test", SequenceNumber: int64(seq), CandleTime: stamp, TradingDate: "2026-12-21",
			SessionPhase: "MAIN_SESSION", Timeframe: "1m",
			Instrument: domain.Instrument{Ticker: ticker, Currency: "RUB", LotSize: 1},
			Open:       "100", High: "100.25", Low: "99.75", Close: "100", Volume: 100,
		}
		if seq >= 10 && seq <= 12 {
			bar.Volume = 40
		}
		if seq == 13 {
			bar.High, bar.Close, bar.Volume = "101.25", "101", 90
		}
		event := domain.Envelope{
			EventID: fmt.Sprintf("%s-%d", ticker, seq), EventType: "market.candle.closed", SchemaVersion: "1.0",
			OccurredAt: stamp, Producer: "test", CorrelationID: run, Payload: testJSON(t, bar),
		}
		if err := feed.ProduceSync(ctx, &kgo.Record{Topic: candles, Partition: partition, Value: testJSON(t, event)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	start := func() (*postgres.Store, *restartTestPublisher, func()) {
		t.Helper()
		store, err := postgres.Open(ctx, dsn, run)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
		client, err := newClient(Config{
			Brokers: broker, ConsumerGroupID: run, CandleTopic: candles,
			RegistrationResultTopic: registration, RecommendationResultTopic: results,
			Checkpoints: store,
		}, logger)
		if err != nil {
			t.Fatal(err)
		}
		pub := &restartTestPublisher{
			Client: client, registration: registration, recommendations: recommendations,
			ready: make(chan struct{}), published: make(chan domain.RecommendationPayload, 40),
		}
		service := usecases.NewStrategyService(usecases.Config{
			RegistrationResultTopic: registration, RecommendationTopic: recommendations, HeartbeatTopic: run + "-heartbeat",
			AccountID: run, StrategyID: "test", ServiceName: "test",
		}, pub, client, identity.UUIDGenerator{}, logger, store)
		serviceCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		var runErr error
		go func() {
			defer close(done)
			runErr = service.Run(serviceCtx)
		}()
		t.Cleanup(func() {
			stop()
			<-done
			client.Close()
		})
		select {
		case <-pub.ready:
		case <-done:
			t.Fatalf("service stopped during registration: %v", runErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return store, pub, func() {
			stop()
			<-done
			client.Close()
			if runErr != nil {
				t.Fatal(runErr)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}

	awaitCheckpoint := func(store *postgres.Store, first, second int64) {
		t.Helper()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			positions, err := store.Checkpoints(ctx)
			if err != nil {
				t.Fatal(err)
			}
			seen := map[int32]int64{}
			for _, position := range positions {
				if position.Topic == candles {
					seen[position.Partition] = position.NextOffset
				}
			}
			pending, err := store.Pending(ctx, 10)
			if err != nil {
				t.Fatal(err)
			}
			if seen[0] == first && seen[1] == second && len(pending) == 0 {
				return
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("want next offsets (%d, %d), got %v", first, second, seen)
			}
		}
	}

	// A nonempty second partition verifies that each partition resumes independently.
	store, first, stop := start()
	for seq := 1; seq <= 12; seq++ {
		send(seq, 0, "DEMO")
	}
	send(1, 1, "OTHER")
	awaitCheckpoint(store, 12, 1)
	if got := len(first.published); got != 13 {
		t.Fatalf("published %d initial recommendations, want 13", got)
	}
	stop()

	send(12, 0, "DEMO") // Redelivery appended at a new Kafka offset.
	send(13, 0, "DEMO") // Breakout needs the restored 12-candle window.
	send(2, 1, "OTHER")
	store, second, stop := start()
	awaitCheckpoint(store, 14, 2)
	if got := len(second.published); got != 2 {
		t.Fatalf("published %d recommendations after restart, want 2", got)
	}
	got := make(map[string]domain.RecommendationPayload)
	for i := 0; i < 2; i++ {
		rec := <-second.published
		got[rec.SourceEventID] = rec
	}
	if got["DEMO-13"].Signal != "BUY" || got["OTHER-2"].Reason != "Прогрев: 2 из 12 свечей" {
		t.Fatalf("unexpected recommendations after restart: %+v", got)
	}
	stop()
}

type restartTestPublisher struct {
	*Client
	registration, recommendations string
	ready                         chan struct{}
	published                     chan domain.RecommendationPayload
}

func (p *restartTestPublisher) Publish(ctx context.Context, topic, key string, payload any) error {
	switch topic {
	case "account.registration.request":
		request := payload.(domain.Envelope)
		reply := domain.Envelope{EventType: "account.registration.result", CausationID: &request.EventID, Payload: json.RawMessage(`{"status":"REGISTERED"}`)}
		if err := p.Client.Publish(ctx, p.registration, key, reply); err != nil {
			return err
		}
		close(p.ready)
		return nil
	case p.recommendations:
		var recommendation domain.RecommendationPayload
		if err := json.Unmarshal(payload.(domain.Envelope).Payload, &recommendation); err != nil {
			return err
		}
		if err := p.Client.Publish(ctx, topic, key, payload); err != nil {
			return err
		}
		p.published <- recommendation
		return nil
	default:
		return p.Client.Publish(ctx, topic, key, payload)
	}
}

func testJSON(t *testing.T, value any) []byte {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}
