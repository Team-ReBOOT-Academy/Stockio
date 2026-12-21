package memory

import (
	"context"
	"sort"
	"sync"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
)

type key struct{ run, instrument string }
type record struct {
	event     domain.Envelope
	candle    domain.CandlePayload
	published bool
	order     int
}

// Store keeps strategy state and deduplication records for the lifetime of the process.
type Store struct {
	mu      sync.Mutex
	states  map[key]domain.BreakoutState
	records map[string]record
	last    *int64
}

func New() *Store {
	return &Store{states: make(map[key]domain.BreakoutState), records: make(map[string]record)}
}

func (s *Store) SaveCandle(_ context.Context, env domain.Envelope, candle domain.CandlePayload, build func(*domain.BreakoutState) (domain.Envelope, error)) (domain.Envelope, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.records[env.EventID]; ok {
		return r.event, r.published, nil
	}
	k := key{candle.RunID, candle.Instrument.Ticker}
	state := s.states[k]
	state.History = append(state.History[:0:0], state.History...)
	event, err := build(&state)
	if err != nil {
		return event, false, err
	}
	s.states[k] = state
	s.records[env.EventID] = record{event: event, candle: candle, order: len(s.records)}
	seq := candle.SequenceNumber
	s.last = &seq
	return event, false, nil
}

func (s *Store) SaveResult(_ context.Context, result domain.RecommendationResultPayload) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[result.SourceEventID]
	if !ok || r.event.EventID != result.RecommendationID || r.candle.RunID != result.RunID || r.candle.Instrument.Ticker != result.Instrument || r.candle.SequenceNumber != result.SequenceNumber {
		return false, nil
	}
	k := key{result.RunID, result.Instrument}
	state := s.states[k]
	state.ApplyResult(result)
	s.states[k] = state
	r.published = true
	s.records[result.SourceEventID] = r
	return true, nil
}

func (s *Store) Pending(_ context.Context, limit int) ([]domain.Envelope, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var records []record
	for _, r := range s.records {
		if !r.published {
			records = append(records, r)
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].order < records[j].order })
	if limit >= 0 && len(records) > limit {
		records = records[:limit]
	}
	var events []domain.Envelope
	for _, r := range records {
		events = append(events, r.event)
	}
	return events, nil
}

func (s *Store) MarkPublished(_ context.Context, eventID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, r := range s.records {
		if r.event.EventID == eventID {
			r.published = true
			s.records[id] = r
			break
		}
	}
	return nil
}

func (s *Store) LastSequence(_ context.Context) (*int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		return nil, nil
	}
	seq := *s.last
	return &seq, nil
}
