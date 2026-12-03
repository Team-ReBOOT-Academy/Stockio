package usecases

import (
	"context"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/domain"
)

type HealthService struct {
	serviceName string
	version     string
}

func NewHealthService(serviceName, version string) *HealthService {
	return &HealthService{serviceName: serviceName, version: version}
}

func (s *HealthService) Check(context.Context) domain.HealthStatus {
	return domain.HealthStatus{
		Status:  "UP",
		Service: s.serviceName,
		Version: s.version,
		Components: map[string]domain.ComponentHealth{
			"kafka": {Status: "UNKNOWN", Details: "connection is not actively checked"},
		},
	}
}
