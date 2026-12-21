package usecases_test

import (
	"context"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
)

type testStore struct {
	state     domain.BreakoutState
	events    map[string]domain.Envelope
	published map[string]bool
	last      *int64
}

func (s *testStore) SaveCandle(_ context.Context, envelope domain.Envelope, candle domain.CandlePayload, build func(*domain.BreakoutState) (domain.Envelope, error)) (domain.Envelope, bool, error) {
	if event, ok := s.events[envelope.EventID]; ok {
		return event, s.published[event.EventID], nil
	}
	event, err := build(&s.state)
	if err != nil {
		return event, false, err
	}
	if s.events == nil {
		s.events = make(map[string]domain.Envelope)
	}
	s.events[envelope.EventID] = event
	s.last = &candle.SequenceNumber
	return event, false, nil
}

func (s *testStore) SaveResult(_ context.Context, result domain.RecommendationResultPayload) (bool, error) {
	if event, ok := s.events[result.SourceEventID]; !ok || event.EventID != result.RecommendationID {
		return false, nil
	}
	s.state.ApplyResult(result)
	return true, nil
}

func (s *testStore) Pending(context.Context, int) ([]domain.Envelope, error) { return nil, nil }

func (s *testStore) MarkPublished(_ context.Context, eventID string) error {
	if s.published == nil {
		s.published = make(map[string]bool)
	}
	s.published[eventID] = true
	return nil
}

func (s *testStore) LastSequence(context.Context) (*int64, error) { return s.last, nil }
