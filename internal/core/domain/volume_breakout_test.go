package domain

import (
	"fmt"
	"testing"
)

func TestVolumeBreakoutTrimsLegacyWindowBeforeEvaluating(t *testing.T) {
	state := BreakoutState{Date: "2026-12-16"}
	for i := 0; i < 8; i++ {
		state.History = append(state.History, breakoutBar{High: 110, Low: 90, Close: 100, Volume: 1000})
	}
	for i := 0; i < 9; i++ {
		state.History = append(state.History, breakoutBar{High: 100.25, Low: 99.75, Close: 100, Volume: 100})
	}
	for i := 0; i < 3; i++ {
		state.History = append(state.History, breakoutBar{High: 100.25, Low: 99.75, Close: 100, Volume: 40})
	}

	decision := state.Evaluate(CandlePayload{
		TradingDate: "2026-12-16", CandleTime: "2026-12-16T10:00:00Z",
		SessionPhase: "MAIN_SESSION", Instrument: Instrument{LotSize: 1},
		High: "102", Low: "100", Close: "101", Volume: 90,
	})
	if decision.Signal != "BUY" {
		t.Errorf("signal = %s (%s), want BUY using only the latest 12 candles", decision.Signal, decision.Reason)
	}
	if len(state.History) != 12 || state.History[11].Close != 101 {
		t.Errorf("expected a 12-candle window containing the current candle, got %+v", state.History)
	}
}

func TestVolumeBreakoutSellsAndClosesShort(t *testing.T) {
	state := BreakoutState{Date: "2026-12-19"}
	for i := 0; i < breakoutHistory; i++ {
		volume := int64(100)
		if i >= baselineCandles {
			volume = 40
		}
		state.History = append(state.History, breakoutBar{High: 100.25, Low: 99.75, Close: 100, Volume: volume})
	}
	candle := CandlePayload{
		TradingDate: "2026-12-19", CandleTime: "2026-12-19T10:00:00Z",
		SessionPhase: "MAIN_SESSION", Instrument: Instrument{LotSize: 1},
		High: "100", Low: "98", Close: "99", Volume: 90, SequenceNumber: 13,
	}
	result := state.Evaluate(candle)
	if result.Signal != "SELL" || result.Confidence != 1 || result.Lots != 1 {
		t.Fatalf("breakdown produced %+v, want SELL", result)
	}
	state.PendingSide, state.Position = 0, -1
	candle.SessionPhase = "FLATTEN"
	candle.CandleTime = "2026-12-19T10:01:00Z"
	result = state.Evaluate(candle)
	if result.Signal != "BUY" || result.Metadata["positionEffect"] != "CLOSE" || result.Metadata["targetPosition"] != 0 {
		t.Fatalf("flatten produced %+v, want BUY to close short", result)
	}
}

func TestVolumeBreakoutWarmsOutsideSessionWithoutOpening(t *testing.T) {
	state := BreakoutState{}
	candle := CandlePayload{
		TradingDate: "2026-12-16", SessionPhase: "OUTSIDE_MAIN_SESSION",
		Instrument: Instrument{LotSize: 1}, High: "100.25", Low: "99.75", Close: "100",
	}
	for i := 0; i < 13; i++ {
		candle.CandleTime = fmt.Sprintf("2026-12-16T08:%02d:00Z", i)
		candle.Volume = 100
		if i >= 9 {
			candle.Volume = 40
		}
		result := state.Evaluate(candle)
		if result.Signal != "HOLD" {
			t.Fatalf("outside session candle %d produced %s", i, result.Signal)
		}
		if got, want := result.Metadata["warmup"] == true, i < breakoutHistory; got != want {
			t.Errorf("outside session candle %d: warmup = %t, want %t (%s)", i+1, got, want, result.Reason)
		}
	}
	if len(state.History) != 12 {
		t.Fatalf("history length = %d, want 12", len(state.History))
	}
	candle.CandleTime = "2026-12-16T09:00:00Z"
	candle.High, candle.Close, candle.Volume = "102", "101", 90
	outside := state
	outside.History = append([]breakoutBar(nil), state.History...)
	if result := outside.Evaluate(candle); result.Signal != "HOLD" {
		t.Fatalf("outside-session breakout produced %s, want HOLD", result.Signal)
	}
	enabled := state
	enabled.History = append([]breakoutBar(nil), state.History...)
	if result := enabled.EvaluateWithSessionPolicy(candle, true); result.Signal != "BUY" {
		t.Fatalf("enabled outside-session breakout produced %+v, want BUY", result)
	}
	candle.SessionPhase = "MAIN_SESSION"
	if result := state.Evaluate(candle); result.Signal != "BUY" {
		t.Fatalf("main-session breakout produced %s (%s), want BUY", result.Signal, result.Reason)
	}
	candle.SessionPhase = "FLATTEN"
	candle.CandleTime = "2026-12-16T09:01:00Z"
	state.PendingSide, state.Position = 0, 1
	if result := state.Evaluate(candle); result.Signal != "SELL" || result.Metadata["positionEffect"] != "CLOSE" {
		t.Fatalf("flatten produced %+v, want SELL to close", result)
	}

	state.Position = 0
	candle.SessionPhase = "OUTSIDE_MAIN_SESSION"
	candle.CandleTime = "2026-12-16T09:02:00Z"
	if result := state.Evaluate(candle); result.Signal != "HOLD" || result.Reason != "Вне окна открытия позиций" {
		t.Fatalf("outside session after flatten produced %+v, want entries blocked", result)
	}
}

func TestNewerPortfolioSnapshotResolvesPendingEntry(t *testing.T) {
	state := BreakoutState{PendingSide: 1, PendingSequence: 13}
	flat, long := 0, 10
	state.ApplyResult(RecommendationResultPayload{
		SequenceNumber: 14, Status: "ACCEPTED",
		AccountPortfolio: &AccountPortfolio{PositionQuantity: &flat},
	})
	if state.PendingSide != 0 || state.Position != 0 || state.LastResult != 14 {
		t.Fatalf("newer snapshot did not resolve pending entry: %+v", state)
	}
	state.ApplyResult(RecommendationResultPayload{
		SequenceNumber: 13, Status: "ACCEPTED",
		AccountPortfolio: &AccountPortfolio{PositionQuantity: &long},
	})
	if state.PendingSide != 0 || state.Position != 0 || state.LastResult != 14 {
		t.Fatalf("late result overwrote newer portfolio state: %+v", state)
	}
}
