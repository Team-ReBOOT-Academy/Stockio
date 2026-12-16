package domain

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
)

var decimalPrice = regexp.MustCompile(`^[+-]?[0-9]+(\.[0-9]+)?$`)

func DecodeEnvelope(data []byte) (Envelope, error) {
	var event Envelope
	if err := json.Unmarshal(data, &event); err != nil {
		return event, fmt.Errorf("invalid event envelope JSON")
	}
	if event.EventType == "market.candle.closed" {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			return event, fmt.Errorf("invalid candle envelope")
		}
		if _, exists := fields["causationId"]; !exists {
			return event, fmt.Errorf("missing required envelope field causationId")
		}
	}
	return event, nil
}

func DecodeClosedCandle(event Envelope) (CandlePayload, error) {
	var candle CandlePayload
	if event.EventType != "market.candle.closed" || event.SchemaVersion != "1.0" {
		return candle, fmt.Errorf("unsupported candle event type or schema version")
	}
	if strings.TrimSpace(event.EventID) == "" || strings.TrimSpace(event.CorrelationID) == "" || strings.TrimSpace(event.Producer) == "" {
		return candle, fmt.Errorf("eventId, correlationId and producer are required")
	}
	if !isUTCTimestamp(event.OccurredAt) {
		return candle, fmt.Errorf("occurredAt must be an RFC3339 timestamp in UTC")
	}

	fields, err := requiredFields(event.Payload, "runId", "groupId", "instrument", "timeframe",
		"sequenceNumber", "candleTime", "tradingDate", "sessionPhase", "open", "high", "low", "close", "volume", "isWarmup")
	if err != nil {
		return candle, err
	}
	if _, err := requiredFields(fields["instrument"], "ticker", "figi", "currency", "lotSize"); err != nil {
		return candle, fmt.Errorf("instrument: %w", err)
	}
	if err := json.Unmarshal(event.Payload, &candle); err != nil {
		return candle, fmt.Errorf("invalid candle field type")
	}
	if strings.TrimSpace(candle.RunID) == "" || strings.TrimSpace(candle.GroupID) == "" ||
		strings.TrimSpace(candle.Instrument.Ticker) == "" || strings.TrimSpace(candle.Instrument.Currency) == "" ||
		strings.TrimSpace(candle.Timeframe) == "" || strings.TrimSpace(candle.SessionPhase) == "" {
		return candle, fmt.Errorf("candle identifiers, timeframe and sessionPhase must not be blank")
	}
	if candle.Instrument.LotSize <= 0 {
		return candle, fmt.Errorf("instrument.lotSize must be positive")
	}
	if !isUTCTimestamp(candle.CandleTime) {
		return candle, fmt.Errorf("candleTime must be an RFC3339 timestamp in UTC")
	}
	if _, err := time.Parse(time.DateOnly, candle.TradingDate); err != nil {
		return candle, fmt.Errorf("tradingDate must be a date in YYYY-MM-DD format")
	}
	if !decimalPrice.MatchString(candle.Open) || !decimalPrice.MatchString(candle.High) ||
		!decimalPrice.MatchString(candle.Low) || !decimalPrice.MatchString(candle.Close) {
		return candle, fmt.Errorf("OHLC prices must be decimal strings")
	}
	return candle, nil
}

func requiredFields(data json.RawMessage, names ...string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("expected a JSON object")
	}
	for _, name := range names {
		value, exists := fields[name]
		if !exists || string(value) == "null" {
			return nil, fmt.Errorf("missing required field %s", name)
		}
	}
	return fields, nil
}

func isUTCTimestamp(value string) bool {
	stamp, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return false
	}
	_, offset := stamp.Zone()
	return offset == 0
}
