package domain

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

const (
	fastPeriod           = 3
	slowPeriod           = 8
	crossoverWindow      = slowPeriod + 1
	fullConfidenceSpread = 0.01
)

type StrategyDecision struct {
	Signal      string
	Confidence  float64
	Lots        int
	DataQuality string
	Reason      string
	Metadata    map[string]any
}

type movingAverageKey struct {
	runID, ticker string
}

type movingAverageSeries struct {
	date       string
	lastCandle time.Time
	flattened  bool
	closes     []float64

	position        int
	lastResult      int64
	hasResult       bool
	pendingSide     int
	pendingSequence int64
}

type MovingAverageCrossover struct {
	series map[movingAverageKey]*movingAverageSeries
}

func NewMovingAverageCrossover() *MovingAverageCrossover {
	return &MovingAverageCrossover{series: make(map[movingAverageKey]*movingAverageSeries)}
}

func (m *MovingAverageCrossover) Evaluate(candle CandlePayload) StrategyDecision {
	key := movingAverageKey{candle.RunID, candle.Instrument.Ticker}
	state := m.series[key]
	if state == nil {
		state = &movingAverageSeries{}
		m.series[key] = state
	}
	stamp, err := time.Parse(time.RFC3339, candle.CandleTime)
	if err != nil || !stamp.After(state.lastCandle) || candle.TradingDate < state.date {
		return holdDecision("Свеча вне хронологического порядка", "DEGRADED")
	}
	newDate := state.date != "" && candle.TradingDate != state.date
	if candle.TradingDate != state.date {
		state.date = candle.TradingDate
		state.closes = state.closes[:0]
		state.flattened = false
	}
	state.lastCandle = stamp
	if candle.SessionPhase == "FLATTEN" {
		state.flattened = true
	}

	closePrice, parseErr := strconv.ParseFloat(candle.Close, 64)
	validPrice := parseErr == nil && closePrice > 0 && !math.IsInf(closePrice, 0)
	if validPrice && (candle.SessionPhase == "MAIN_SESSION" || candle.SessionPhase == "MAIN_SESSION_WARMUP") {
		if len(state.closes) == crossoverWindow {
			copy(state.closes, state.closes[1:])
			state.closes = state.closes[:crossoverWindow-1]
		}
		state.closes = append(state.closes, closePrice)
	}

	side := state.pendingSide
	if state.position > 0 {
		side = 1
	} else if state.position < 0 {
		side = -1
	}
	if newDate && side != 0 {
		state.flattened = true
	}
	if state.flattened || candle.SessionPhase == "OUTSIDE_MAIN_SESSION" {
		if side != 0 {
			return closePosition(state.position, side, candle.Instrument.LotSize, 1, "Закрытие внутридневной позиции")
		}
		return holdDecision("Вне окна открытия позиций", "OK")
	}
	if !validPrice {
		return holdDecision("Цена закрытия недоступна для расчёта", "DEGRADED")
	}
	if candle.SessionPhase != "MAIN_SESSION" && candle.SessionPhase != "MAIN_SESSION_WARMUP" {
		return holdDecision("Фаза свечи не разрешает открытие позиций", "OK")
	}
	if len(state.closes) < crossoverWindow || candle.IsWarmup || candle.SessionPhase == "MAIN_SESSION_WARMUP" {
		decision := holdDecision(fmt.Sprintf("Прогрев SMA: %d из %d свечей", len(state.closes), crossoverWindow), "OK")
		decision.Metadata = map[string]any{"warmup": true, "windowCandles": len(state.closes), "requiredCandles": crossoverWindow}
		return decision
	}
	previousFast := averageClose(state.closes[slowPeriod-fastPeriod : slowPeriod])
	previousSlow := averageClose(state.closes[:slowPeriod])
	currentFast := averageClose(state.closes[crossoverWindow-fastPeriod:])
	currentSlow := averageClose(state.closes[1:])
	if currentSlow <= 0 || math.IsInf(currentSlow, 0) || math.IsInf(currentFast, 0) ||
		math.IsInf(previousSlow, 0) || math.IsInf(previousFast, 0) {
		return holdDecision("Скользящие средние вне числового диапазона", "DEGRADED")
	}
	var direction int
	var signal, reason string
	switch {
	case previousFast <= previousSlow && currentFast > currentSlow:
		direction, signal, reason = 1, "BUY", "SMA(3) пересекла SMA(8) снизу вверх"
	case previousFast >= previousSlow && currentFast < currentSlow:
		direction, signal, reason = -1, "SELL", "SMA(3) пересекла SMA(8) сверху вниз"
	default:
		return holdDecision("Скользящие средние не пересеклись", "OK")
	}
	if state.pendingSide != 0 {
		return holdDecision(reason+". Ожидается результат открытия позиции", "OK")
	}
	confidence := math.Min(math.Abs(currentFast-currentSlow)/currentSlow/fullConfidenceSpread, 1)
	if side == direction {
		return holdDecision(reason+". Позиция уже открыта в этом направлении", "OK")
	}
	if side != 0 {
		return closePosition(state.position, side, candle.Instrument.LotSize, confidence, reason+". Закрытие позиции")
	}
	state.pendingSide, state.pendingSequence = direction, candle.SequenceNumber
	return StrategyDecision{Signal: signal, Confidence: confidence, Lots: 1, DataQuality: "OK", Reason: reason, Metadata: map[string]any{}}
}

func averageClose(closes []float64) float64 {
	// Subtract a common reference so equal prices produce equal averages across window sizes.
	reference := closes[0]
	var offset float64
	for _, price := range closes {
		offset += (price - reference) / float64(len(closes))
	}
	return reference + offset
}

func (m *MovingAverageCrossover) ApplyResult(result RecommendationResultPayload) {
	state := m.series[movingAverageKey{result.RunID, result.Instrument}]
	if state == nil || result.Status != "ACCEPTED" || result.AccountPortfolio == nil ||
		result.AccountPortfolio.PositionQuantity == nil || (state.hasResult && result.SequenceNumber <= state.lastResult) {
		return
	}
	state.position = *result.AccountPortfolio.PositionQuantity
	state.hasResult, state.lastResult = true, result.SequenceNumber
	if result.SequenceNumber >= state.pendingSequence {
		state.pendingSide = 0
	}
}

func holdDecision(reason, quality string) StrategyDecision {
	return StrategyDecision{Signal: "HOLD", DataQuality: quality, Reason: reason, Metadata: map[string]any{}}
}

func closePosition(position, side, lotSize int, confidence float64, reason string) StrategyDecision {
	signal := "SELL"
	if side < 0 {
		signal = "BUY"
	}
	lots := 1
	if position != 0 {
		shares := uint(position)
		if position < 0 {
			shares = 0 - shares
		}
		lots = int(min(1+(shares-1)/uint(lotSize), uint(math.MaxInt)))
	}
	return StrategyDecision{Signal: signal, Confidence: confidence, Lots: lots, DataQuality: "OK", Reason: reason,
		Metadata: map[string]any{"positionEffect": "CLOSE", "targetPosition": 0}}
}
