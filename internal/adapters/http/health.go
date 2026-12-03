package http

import (
	"encoding/json"
	"net/http"

	"github.com/Team-ReBOOT-Academy/Stockio/internal/core/ports"
)

type HealthResponse struct {
	Status     string                     `json:"status"`
	Service    string                     `json:"service"`
	Version    string                     `json:"version"`
	Components map[string]ComponentStatus `json:"components"`
}

type ComponentStatus struct {
	Status  string `json:"status"`
	Details string `json:"details,omitempty"`
}

func HealthHandler(provider ports.HealthStatusProvider) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status := provider.Check(r.Context())
		components := make(map[string]ComponentStatus, len(status.Components))
		for name, component := range status.Components {
			components[name] = ComponentStatus{Status: component.Status, Details: component.Details}
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(HealthResponse{
			Status:     status.Status,
			Service:    status.Service,
			Version:    status.Version,
			Components: components,
		})
	}
}
