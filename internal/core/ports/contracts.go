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
	WaitForTopicAssignment(ctx context.Context, topic string) error
}

type IDGenerator interface {
	New() string
}

type Logger interface {
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}
