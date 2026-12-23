package ports

import (
	"context"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
)

type HealthStatusProvider interface {
	Check(context.Context) domain.HealthStatus
}

type StrategyRunner interface {
	Run(context.Context) error
}

type EventPublisher interface {
	Publish(ctx context.Context, topic string, key string, payload any) error
}

type EventSubscriber interface {
	StartConsuming(ctx context.Context) (<-chan *domain.Envelope, <-chan error)
	WaitForRegistrationResults(ctx context.Context) error
	ResumeMarketEvents()
}

type IDGenerator interface {
	New() string
}

type Logger interface {
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

type StrategyStore interface {
	SaveCandle(context.Context, domain.Envelope, domain.CandlePayload, func(*domain.BreakoutState) (domain.Envelope, error)) (domain.Envelope, bool, error)
	SaveResult(context.Context, domain.RecommendationResultPayload) (bool, error)
	Pending(context.Context, int) ([]domain.Envelope, error)
	MarkPublished(context.Context, string) error
	LastSequence(context.Context) (*int64, error)
}
