package k3s

import (
	"context"
	"fmt"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type localStorageDriver struct{}

func (localStorageDriver) Spec() model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      localStorageBackend,
		BuiltIn:   true,
		Versioned: false,
		Volume: model.VolumeCapabilities{
			Movable: false,
			Resize:  model.ResizeNone,
			Bounds: model.VolumeSizeBounds{
				DefaultSize: localDefaultSize,
				UnitRule:    model.SizeUnitAny,
			},
		},
	}
}

func (localStorageDriver) ValidateProvider(cfg model.StorageProvider) error {
	if cfg.Version != "" {
		return fmt.Errorf("built-in storage provider %q does not accept a version", localStorageBackend)
	}
	if len(cfg.Options) > 0 || len(cfg.Credentials) > 0 || cfg.SecretHash != "" {
		return fmt.Errorf("built-in storage provider %q does not accept options or credentials", localStorageBackend)
	}
	seen := false
	for _, b := range cfg.Backends {
		if b.Name != localStorageBackend || len(b.Options) > 0 {
			return fmt.Errorf("built-in storage provider %q cannot configure backend %q", localStorageBackend, b.Name)
		}
		if seen {
			return fmt.Errorf("storage backend %q is declared more than once", b.Name)
		}
		seen = true
	}
	return nil
}

func (localStorageDriver) VerifyCredentials(context.Context, orchestrator.Host, model.StorageProvider) error {
	return nil
}

func (localStorageDriver) BuildCSIPlan(model.StorageProvider) (csiPlan, error) {
	return csiPlan{}, nil
}

func (localStorageDriver) InspectLive(csiLiveSnapshot) (string, map[string]string, []model.StorageBackendState, bool, bool) {
	return "", nil, []model.StorageBackendState{{Name: localStorageBackend, Ready: true}}, true, true
}
