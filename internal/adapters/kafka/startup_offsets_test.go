package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestStartupOffsetsSkipHistoryAndKeepReplyReadableAfterRebalance(t *testing.T) {
	const topic = "account.registration.result"
	earliest := kgo.NewOffset().AtStart()
	requestCount := 0
	startup := startupOffsets{
		registrationTopic: topic,
		registrationReady: make(chan struct{}),
		listEndOffsets: func(_ context.Context, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			requestCount++
			if len(assigned[topic]) != 1 || len(assigned["candles"]) != 1 || len(assigned["results"]) != 1 {
				t.Fatalf("unexpected offset lookup: %v", assigned)
			}
			if requestCount == 1 {
				return nil, errors.New("temporary broker failure")
			}
			return map[string]map[int32]kgo.Offset{
				topic:     {0: kgo.NewOffset().At(38911)},
				"candles": {0: kgo.NewOffset().At(71205)},
				"results": {0: kgo.NewOffset().At(150)},
			}, nil
		},
	}
	assigned := map[string]map[int32]kgo.Offset{
		topic:     {0: earliest},
		"candles": {0: kgo.NewOffset().At(56740)},
		"results": {0: earliest},
	}
	if _, err := startup.adjust(context.Background(), assigned); err == nil {
		t.Fatal("expected offset lookup failure")
	}
	select {
	case <-startup.registrationReady:
		t.Fatal("registration reader reported ready before offsets were available")
	default:
	}
	for i := 0; i < 2; i++ {
		assigned[topic][0] = earliest
		offsets, err := startup.adjust(context.Background(), assigned)
		if err != nil {
			t.Fatal(err)
		}
		if got := offsets[topic][0].EpochOffset().Offset; got != 38911 {
			t.Errorf("registration offset = %d, want 38911", got)
		}
		if got := offsets["candles"][0].EpochOffset().Offset; got != 71205 {
			t.Errorf("candle offset = %d, want 71205", got)
		}
		if got := offsets["results"][0].EpochOffset().Offset; got != 150 {
			t.Errorf("recommendation result offset = %d, want 150", got)
		}
	}
	if requestCount != 2 {
		t.Errorf("offset lookup ran %d times, want one failed and one successful lookup", requestCount)
	}
	select {
	case <-startup.registrationReady:
	default:
		t.Fatal("registration reader did not report ready after setting offsets")
	}
}

func TestStartupUsesPersistedMarketCheckpoint(t *testing.T) {
	startup := startupOffsets{
		registrationTopic: "registration",
		registrationReady: make(chan struct{}),
		initial:           map[string]map[int32]kgo.Offset{"candles": {0: kgo.NewOffset().At(21)}},
		listEndOffsets: func(_ context.Context, pending map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			if _, restored := pending["candles"][0]; restored {
				t.Fatal("restored offset must not be overwritten by the topic end")
			}
			return map[string]map[int32]kgo.Offset{
				"registration": {0: kgo.NewOffset().At(50)},
				"candles":      {1: kgo.NewOffset().At(300)},
			}, nil
		},
	}
	offsets, err := startup.adjust(context.Background(), map[string]map[int32]kgo.Offset{
		"registration": {0: kgo.NewOffset().AtEnd()},
		"candles":      {0: kgo.NewOffset().AtEnd(), 1: kgo.NewOffset().AtEnd()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := offsets["candles"][0].EpochOffset().Offset; got != 21 {
		t.Errorf("restored offset = %d, want 21", got)
	}
	if got := offsets["candles"][1].EpochOffset().Offset; got != 300 {
		t.Errorf("new partition offset = %d, want topic end 300", got)
	}
}
