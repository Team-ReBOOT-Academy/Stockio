package domain

import (
	"fmt"
	"reflect"
	"testing"
)

func TestMovingAverageCrossoverSignals(t *testing.T) {
	for _, test := range []struct {
		name, lastClose, signal string
		lots                    int
	}{
		{"buy", "100.50", "BUY", 1},
		{"sell", "95.00", "SELL", 1},
		{"hold", "100.00", "HOLD", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			var first StrategyDecision
			for run := 0; run < 2; run++ {
				strategy := NewMovingAverageCrossover()
				for i := 1; i < crossoverWindow; i++ {
					decision := strategy.Evaluate(averageCandle(i, "100"))
					if decision.Signal != "HOLD" || decision.Metadata["warmup"] != true {
						t.Fatalf("candle %d must be in warmup: %+v", i, decision)
					}
				}
				decision := strategy.Evaluate(averageCandle(crossoverWindow, test.lastClose))
				if decision.Signal != test.signal || decision.Lots != test.lots || decision.Reason == "" ||
					decision.Confidence < 0 || decision.Confidence > 1 || (decision.Confidence == 0) != (test.signal == "HOLD") {
					t.Fatalf("unexpected crossover decision: %+v", decision)
				}
				if run == 0 {
					first = decision
				} else if !reflect.DeepEqual(first, decision) {
					t.Fatalf("decision changed for the same sequence: %+v vs %+v", first, decision)
				}
			}
		})
	}
}

func TestMovingAverageCrossoverKeepsIndependentChronologicalWindows(t *testing.T) {
	strategy := NewMovingAverageCrossover()
	for i := 1; i < crossoverWindow; i++ {
		strategy.Evaluate(averageCandle(i, "100"))
	}
	for _, modify := range []func(*CandlePayload){
		func(c *CandlePayload) { c.RunID = "other-run" },
		func(c *CandlePayload) { c.Instrument.Ticker = "OTHER" },
	} {
		candle := averageCandle(crossoverWindow, "110")
		modify(&candle)
		if got := strategy.Evaluate(candle); got.Signal != "HOLD" || got.Metadata["windowCandles"] != 1 {
			t.Fatalf("another run or instrument shared the existing window: %+v", got)
		}
	}
	if got := strategy.Evaluate(averageCandle(3, "200")); got.Signal != "HOLD" || got.DataQuality != "DEGRADED" {
		t.Fatalf("out-of-order candle must be ignored: %+v", got)
	}
	if got := strategy.Evaluate(averageCandle(crossoverWindow, "101")); got.Signal != "BUY" {
		t.Fatalf("out-of-order candle affected the signal: %+v", got)
	}

	state := strategy.series[movingAverageKey{"run", "TEST"}]
	for i := crossoverWindow + 1; i <= 2*crossoverWindow; i++ {
		strategy.Evaluate(averageCandle(i, "102"))
	}
	if len(state.closes) != crossoverWindow || state.closes[0] != 102 {
		t.Fatalf("window did not evict old prices: %v", state.closes)
	}
}

func TestMovingAverageCrossoverClosesPositionsInRestrictedPhases(t *testing.T) {
	for _, test := range []struct {
		phase, signal string
		shares, lots  int
	}{
		{"FLATTEN", "SELL", 25, 3},
		{"OUTSIDE_MAIN_SESSION", "BUY", -20, 2},
	} {
		t.Run(test.phase, func(t *testing.T) {
			strategy := NewMovingAverageCrossover()
			strategy.Evaluate(averageCandle(1, "100"))
			positionResult(strategy, 1, test.shares)
			candle := averageCandle(2, "102")
			candle.SessionPhase = test.phase
			decision := strategy.Evaluate(candle)
			if decision.Signal != test.signal || decision.Lots != test.lots ||
				decision.Metadata["positionEffect"] != "CLOSE" || decision.Metadata["targetPosition"] != 0 {
				t.Fatalf("unexpected close: %+v", decision)
			}
			positionResult(strategy, 2, 0)
			for i := 3; i <= 9; i++ {
				candle := averageCandle(i, "110")
				candle.SessionPhase = test.phase
				if got := strategy.Evaluate(candle); got.Signal != "HOLD" {
					t.Fatalf("opened a position in restricted phase: %+v", got)
				}
			}
			positionResult(strategy, 1, test.shares)
			candle = averageCandle(10, "110")
			candle.SessionPhase = test.phase
			if got := strategy.Evaluate(candle); got.Signal != "HOLD" {
				t.Fatalf("stale result restored a position: %+v", got)
			}
		})
	}
}

func TestMovingAverageCrossoverResetsWindowOnTradingDateEvenOnWeekend(t *testing.T) {
	strategy := NewMovingAverageCrossover()
	for i := 1; i <= crossoverWindow; i++ {
		strategy.Evaluate(averageCandle(i, "100"))
	}
	for i := 1; i <= crossoverWindow; i++ {
		candle := averageCandle(i, "100")
		candle.TradingDate = "2026-12-12"
		candle.CandleTime = fmt.Sprintf("2026-12-12T09:%02d:00Z", i)
		candle.SequenceNumber += crossoverWindow
		if i == crossoverWindow {
			candle.Close = "102"
		}
		decision := strategy.Evaluate(candle)
		if i < crossoverWindow && (decision.Signal != "HOLD" || decision.Metadata["windowCandles"] != i) {
			t.Fatalf("previous date leaked into the new window: %+v", decision)
		}
		if i == crossoverWindow && decision.Signal != "BUY" {
			t.Fatalf("Saturday was not evaluated as a trading date: %+v", decision)
		}
	}
}

func TestMovingAverageCrossoverClosesResidualPositionBeforeNewTradingDate(t *testing.T) {
	strategy := NewMovingAverageCrossover()
	strategy.Evaluate(averageCandle(1, "100"))
	positionResult(strategy, 1, 10)
	candle := averageCandle(2, "100")
	candle.TradingDate = "2026-12-12"
	candle.CandleTime = "2026-12-12T09:00:00Z"
	if got := strategy.Evaluate(candle); got.Signal != "SELL" || got.Metadata["positionEffect"] != "CLOSE" {
		t.Fatalf("residual position was not closed on the next candle: %+v", got)
	}
}

func TestMovingAverageCrossoverDoesNotAddToPendingOrConfirmedPosition(t *testing.T) {
	strategy := NewMovingAverageCrossover()
	for i := 1; i < crossoverWindow; i++ {
		strategy.Evaluate(averageCandle(i, "100"))
	}
	if got := strategy.Evaluate(averageCandle(9, "102")); got.Signal != "BUY" {
		t.Fatalf("expected a BUY signal: %+v", got)
	}
	if got := strategy.Evaluate(averageCandle(10, "90")); got.Signal != "HOLD" {
		t.Fatalf("added to a pending position: %+v", got)
	}
	positionResult(strategy, 9, 10)
	if got := strategy.Evaluate(averageCandle(11, "115")); got.Signal != "HOLD" {
		t.Fatalf("added to a confirmed position: %+v", got)
	}
	if got := strategy.Evaluate(averageCandle(12, "76")); got.Signal != "SELL" || got.Metadata["positionEffect"] != "CLOSE" {
		t.Fatalf("reversal must close the position first: %+v", got)
	}
}

func TestMovingAverageCrossoverRequiresAnActualCrossing(t *testing.T) {
	strategy := NewMovingAverageCrossover()
	for i := 1; i <= 9; i++ {
		got := strategy.Evaluate(averageCandle(i, fmt.Sprint(100+i)))
		if got.Signal != "HOLD" {
			t.Fatalf("price already trending upward triggered an entry on candle %d: %+v", i, got)
		}
	}
}

func averageCandle(sequence int, price string) CandlePayload {
	return CandlePayload{
		RunID: "run", Instrument: Instrument{Ticker: "TEST", LotSize: 10},
		SequenceNumber: int64(sequence), CandleTime: fmt.Sprintf("2026-12-11T09:%02d:00Z", sequence),
		TradingDate: "2026-12-11", SessionPhase: "MAIN_SESSION", Close: price,
	}
}

func positionResult(strategy *MovingAverageCrossover, sequence int64, shares int) {
	strategy.ApplyResult(RecommendationResultPayload{
		RunID: "run", Instrument: "TEST", SequenceNumber: sequence, Status: "ACCEPTED",
		AccountPortfolio: &AccountPortfolio{PositionQuantity: &shares},
	})
}
