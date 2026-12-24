package domain

import "math"

type StrategyDecision struct {
	Signal      string
	Confidence  float64
	Lots        int
	DataQuality string
	Reason      string
	Metadata    map[string]any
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
