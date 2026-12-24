package domain

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"
)

const (
	baselineCandles = 9
	rangeCandles    = 3
	breakoutHistory = baselineCandles + rangeCandles
	maxRangeRatio   = 0.01
	dryVolumeRatio  = 0.60
	releaseMultiple = 2
)

type breakoutBar struct {
	High, Low, Close float64
	Volume           int64
}

type BreakoutState struct {
	Date            string
	LastCandle      time.Time
	History         []breakoutBar
	Flattened       bool
	Position        int
	HasResult       bool
	LastResult      int64
	PendingSide     int
	PendingSequence int64
}

func (state *BreakoutState) Evaluate(candle CandlePayload) StrategyDecision {
	return state.EvaluateWithSessionPolicy(candle, false)
}

func (state *BreakoutState) EvaluateWithSessionPolicy(candle CandlePayload, allowOutsideSession bool) StrategyDecision {
	stamp, err := time.Parse(time.RFC3339, candle.CandleTime)
	if err != nil || !stamp.After(state.LastCandle) || candle.TradingDate < state.Date {
		return holdDecision("Свеча вне хронологического порядка", "DEGRADED")
	}
	state.LastCandle = stamp
	side := state.PendingSide
	if state.Position > 0 {
		side = 1
	} else if state.Position < 0 {
		side = -1
	}
	if candle.TradingDate != state.Date {
		state.Flattened = state.Date != "" && side != 0
		state.Date = candle.TradingDate
		state.History = state.History[:0]
	}
	if len(state.History) > breakoutHistory {
		state.History = state.History[len(state.History)-breakoutHistory:]
	}
	if candle.SessionPhase == "FLATTEN" {
		state.Flattened = true
	}
	if state.Flattened {
		if side != 0 {
			return closePosition(state.Position, side, candle.Instrument.LotSize, 1, "Закрытие внутридневной позиции")
		}
		return holdDecision("Вне окна открытия позиций", "OK")
	}
	switch candle.SessionPhase {
	case "MAIN_SESSION", "MAIN_SESSION_WARMUP", "OUTSIDE_MAIN_SESSION":
	default:
		return holdDecision("Фаза свечи не разрешает открытие позиций", "OK")
	}

	bar, valid := parseBreakoutBar(candle)
	if !valid {
		return holdDecision("Цены или объём свечи недоступны для расчёта", "DEGRADED")
	}
	if len(state.History) < breakoutHistory || candle.IsWarmup || candle.SessionPhase == "MAIN_SESSION_WARMUP" {
		state.remember(bar)
		decision := holdDecision(fmt.Sprintf("Прогрев: %d из %d свечей", len(state.History), breakoutHistory), "OK")
		decision.Metadata["warmup"] = true
		return decision
	}
	if candle.SessionPhase == "OUTSIDE_MAIN_SESSION" && !allowOutsideSession {
		state.remember(bar)
		return holdDecision("Вне окна открытия позиций", "OK")
	}
	direction := breakoutDirection(state.History, bar)
	state.remember(bar)
	if direction == 0 {
		return holdDecision("Нет пробоя диапазона после снижения объёма", "OK")
	}
	if state.PendingSide != 0 {
		return holdDecision("Ожидается результат открытия позиции", "OK")
	}
	if side == direction {
		return holdDecision("Позиция уже открыта в направлении пробоя", "OK")
	}
	if side != 0 {
		return closePosition(state.Position, side, candle.Instrument.LotSize, 1, "Пробой против открытой позиции")
	}

	signal := "BUY"
	if direction < 0 {
		signal = "SELL"
	}
	state.PendingSide, state.PendingSequence = direction, candle.SequenceNumber
	return StrategyDecision{
		Signal: signal, Confidence: 1, Lots: 1, DataQuality: "OK",
		Reason: "Пробой узкого диапазона с восстановлением объёма", Metadata: map[string]any{},
	}
}

func (s *BreakoutState) remember(bar breakoutBar) {
	if len(s.History) == breakoutHistory {
		copy(s.History, s.History[1:])
		s.History = s.History[:breakoutHistory-1]
	}
	s.History = append(s.History, bar)
}

func breakoutDirection(history []breakoutBar, current breakoutBar) int {
	recent := history[baselineCandles:]
	high, low := recent[0].High, recent[0].Low
	for _, bar := range recent[1:] {
		high = max(high, bar.High)
		low = min(low, bar.Low)
	}
	baseVolume := medianVolume(history[:baselineCandles])
	rangeVolume := medianVolume(recent)
	previousClose := recent[len(recent)-1].Close
	if (high-low)/previousClose > maxRangeRatio || baseVolume == 0 ||
		float64(rangeVolume) >= float64(baseVolume)*dryVolumeRatio ||
		current.Volume == 0 || float64(current.Volume) < float64(rangeVolume)*releaseMultiple {
		return 0
	}
	switch {
	case current.Close > high:
		return 1
	case current.Close < low:
		return -1
	default:
		return 0
	}
}

func medianVolume(bars []breakoutBar) int64 {
	volumes := make([]int64, len(bars))
	for i, bar := range bars {
		volumes[i] = bar.Volume
	}
	slices.Sort(volumes)
	return volumes[len(volumes)/2]
}

func parseBreakoutBar(candle CandlePayload) (breakoutBar, bool) {
	high, highErr := strconv.ParseFloat(candle.High, 64)
	low, lowErr := strconv.ParseFloat(candle.Low, 64)
	closePrice, closeErr := strconv.ParseFloat(candle.Close, 64)
	valid := highErr == nil && lowErr == nil && closeErr == nil && low > 0 &&
		low <= closePrice && closePrice <= high && !math.IsInf(high, 0) && candle.Volume >= 0
	return breakoutBar{High: high, Low: low, Close: closePrice, Volume: candle.Volume}, valid
}

func (state *BreakoutState) ApplyResult(result RecommendationResultPayload) {
	if state.HasResult && result.SequenceNumber <= state.LastResult {
		return
	}
	if result.Status == "ACCEPTED" && result.AccountPortfolio != nil && result.AccountPortfolio.PositionQuantity != nil {
		state.Position = *result.AccountPortfolio.PositionQuantity
		state.HasResult, state.LastResult = true, result.SequenceNumber
		if result.SequenceNumber >= state.PendingSequence {
			state.PendingSide = 0
		}
	}
	if result.SequenceNumber == state.PendingSequence {
		state.PendingSide = 0
	}
}
