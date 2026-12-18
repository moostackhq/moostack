package cli

import (
	"maps"
	"slices"
	"strings"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
)

func defaultClusterInit(env Env) (clusterdir.Engine, clusterdir.Components) {
	defs := defaults.Load()
	eng := clusterdir.Engine{
		Type:    defs.Engine.Type,
		Version: defs.Engine.Version,
	}
	comps := clusterdir.Components{
		Server:      defs.Components.Server,
		Zot:         defs.Components.Zot,
		CertManager: defs.Components.CertManager,
	}
	info := env.buildInfo()
	if info.Channel != buildinfo.ChannelRelease {
		comps.Server = ""
	}
	return eng, comps
}

func formatProvisionedComponents(sc clusterdir.Components, storage map[string]string) string {
	var parts []string
	if sc.Server != "" {
		parts = append(parts, "server "+sc.Server)
	}
	if sc.Zot != "" {
		parts = append(parts, "zot "+sc.Zot)
	}
	if sc.CertManager != "" {
		parts = append(parts, "cert_manager "+sc.CertManager)
	}
	if sc.MetricsServer != "" {
		parts = append(parts, "metrics_server "+sc.MetricsServer)
	}
	for _, prov := range slices.Sorted(maps.Keys(storage)) {
		if ver := storage[prov]; ver != "" {
			parts = append(parts, "storage/"+prov+" "+ver)
		}
	}
	return strings.Join(parts, ", ")
}

type componentUpdate = cluster.ComponentUpdate

func consoleImageRef(version string) string {
	return cluster.ConsoleImageRef(version)
}

func availableComponentUpdates(state clusterdir.State) []componentUpdate {
	return cluster.AvailableUpdates(state)
}
