package deploy

import (
	"cmp"
	"fmt"
	"maps"
	"strings"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
)

func storageProviderSpecByName(specs []model.StorageProviderSpec, name string) (model.StorageProviderSpec, bool) {
	for _, s := range specs {
		if s.Name == name {
			return s, true
		}
	}
	return model.StorageProviderSpec{}, false
}

func rawBackendOptions(p clusterdir.StorageProviderConfig, backend string, sp model.StorageProviderSpec) map[string]string {
	var src map[string]string
	if len(p.Backends) > 0 {
		src = p.Backends[backend]
	} else {
		src = p.Values
	}
	if len(src) == 0 {
		return nil
	}
	if len(sp.BackendOptions) == 0 {
		if len(p.Backends) > 0 {
			return maps.Clone(src)
		}
		return nil
	}
	var out map[string]string
	for _, opt := range sp.BackendOptions {
		if v := src[opt.Name]; v != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[opt.Name] = v
		}
	}
	return out
}

func volumeCapabilitiesForBackend(storage clusterdir.Storage, specs []model.StorageProviderSpec, backend string) (model.VolumeCapabilities, bool) {
	provName, ok := storage.BackendProvider(backend)
	if !ok {
		if sp, found := storageProviderSpecByName(specs, backend); found {
			return sp.VolumeCapabilitiesFor(nil), true
		}
		return model.VolumeCapabilities{}, false
	}
	sp, found := storageProviderSpecByName(specs, provName)
	if !found {
		return model.VolumeCapabilities{}, false
	}
	if sp.BuiltIn {
		return sp.VolumeCapabilitiesFor(nil), true
	}
	p := storage.Providers[provName]
	return sp.VolumeCapabilitiesFor(rawBackendOptions(p, backend, sp)), true
}

func DefaultVolumeSizeFunc(storage clusterdir.Storage, specs []model.StorageProviderSpec) func(backend string) string {
	return func(backend string) string {
		if caps, ok := volumeCapabilitiesForBackend(storage, specs, backend); ok {
			return caps.Bounds.DefaultSize
		}
		return ""
	}
}

func VolumeResizeModeFunc(storage clusterdir.Storage, specs []model.StorageProviderSpec) func(backend string) model.ResizeMode {
	return func(backend string) model.ResizeMode {
		if caps, ok := volumeCapabilitiesForBackend(storage, specs, backend); ok {
			return caps.Resize
		}
		return model.ResizeNone
	}
}

func volumeResizeModesForApp(storage clusterdir.Storage, specs []model.StorageProviderSpec, app model.App) map[string]model.ResizeMode {
	if len(app.VolumeSpecs) == 0 && len(app.Volumes()) == 0 {
		return nil
	}
	resizeModeOf := VolumeResizeModeFunc(storage, specs)
	modes := map[string]model.ResizeMode{}
	for _, vs := range app.VolumeSpecs {
		backend := cmp.Or(vs.Storage, "local")
		if _, seen := modes[backend]; !seen {
			modes[backend] = resizeModeOf(backend)
		}
	}
	if _, seen := modes["local"]; !seen {
		modes["local"] = resizeModeOf("local")
	}
	return modes
}

func checkDeclaredVolumeBackends(storage clusterdir.Storage, specs []model.StorageProviderSpec, volumes []model.VolumeSpec) error {
	if len(volumes) == 0 {
		return nil
	}
	enabled := storage.EnabledBackends()
	for _, vs := range volumes {
		backend := cmp.Or(vs.Storage, "local")
		if _, ok := storage.BackendProvider(backend); ok {
			continue
		}
		if sp, isProv := storageProviderSpecByName(specs, backend); isProv && !sp.BuiltIn {
			return appfile.FormatError(&model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  vs.Name,
				Message: fmt.Sprintf("storage backend %q is not enabled on this cluster (enabled: %s); enable it with mooctl cluster storage set %s", backend, strings.Join(enabled, ", "), backend),
			})
		}
		return appfile.FormatError(&model.ValidationError{
			Field:   model.FieldVolumeStorage,
			Target:  vs.Name,
			Message: fmt.Sprintf("storage backend %q is not configured on this cluster (enabled: %s)", backend, strings.Join(enabled, ", ")),
		})
	}
	return nil
}
