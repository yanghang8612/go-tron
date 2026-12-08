package jsonrpc

import "fmt"

// GtronAPI exposes go-tron-specific operational diagnostics.
type GtronAPI struct {
	backend Backend
}

func NewGtronAPI(backend Backend) *GtronAPI {
	return &GtronAPI{backend: backend}
}

func (api *GtronAPI) FreezerStatus() (*FreezerStatus, error) {
	return api.backend.FreezerStatus()
}

func (api *GtronAPI) StageStatus() (*StageStatus, error) {
	return api.backend.StageStatus()
}

func (api *GtronAPI) StorageAlerts() (*StorageAlerts, error) {
	alertsBackend, ok := api.backend.(StorageAlertsBackend)
	if !ok {
		return nil, fmt.Errorf("gtron_storageAlerts is not supported by this backend")
	}
	return alertsBackend.StorageAlerts()
}
