package cli

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
)

const defaultConsoleImageRepo = "ghcr.io/moostackhq/console"

func consoleImageRef(version string) string {
	return defaultConsoleImageRepo + ":" + version
}

type consoleDeliveryTrack string

const (
	consoleTrackOCI     consoleDeliveryTrack = "oci"
	consoleTrackTarball consoleDeliveryTrack = "tarball"
)

type resolvedConsole struct {
	Track      consoleDeliveryTrack
	Version    string
	Image      string
	ReleaseURL string
}

type resolvedClusterVersions struct {
	Engine        clusterdir.Engine
	Zot           string
	CertManager   string
	Console       resolvedConsole
	MetricsServer string
	Storage       map[string]string
}

func isTarballConsoleVersion(v string) bool {
	return v == buildinfo.ChannelDev || v == buildinfo.ChannelEdge || strings.HasPrefix(v, buildinfo.ChannelEdge+"-")
}

func defaultClusterInit(env Env) (clusterdir.Engine, clusterdir.Components) {
	defs := defaults.Load()
	eng := clusterdir.Engine{
		Type:    defs.Engine.Type,
		Version: defs.Engine.Version,
	}
	comps := clusterdir.Components{
		Console:     defs.Components.Console,
		Zot:         defs.Components.Zot,
		CertManager: defs.Components.CertManager,
	}
	info := env.buildInfo()
	if info.Channel != buildinfo.ChannelRelease {
		comps.Console = ""
	}
	return eng, comps
}

func loadAndResolveClusterVersions(env Env, desired clusterdir.Cluster, state clusterdir.State, hasState bool) (resolvedClusterVersions, error) {
	if err := checkEngineType(desired.Engine.Type); err != nil {
		return resolvedClusterVersions{}, err
	}
	defs := defaults.Load()

	engineVer, err := resolveEngineVersion(desired.Engine, state.Engine, hasState)
	if err != nil {
		return resolvedClusterVersions{}, err
	}
	zotVer, err := resolveImmutableComponent("zot", "host", desired.Components.Zot, state.Components.Zot, defs.Components.Zot, hasState)
	if err != nil {
		return resolvedClusterVersions{}, err
	}
	cmVer, err := resolveImmutableComponent("cert_manager", "core", desired.Components.CertManager, state.Components.CertManager, defs.Components.CertManager, hasState)
	if err != nil {
		return resolvedClusterVersions{}, err
	}
	consoleVer, err := resolveConsoleVersion(env, env.buildInfo(), defs.Components.Console, desired.Components.Console, state.Components.Console, hasState)
	if err != nil {
		return resolvedClusterVersions{}, err
	}
	var msVer string
	if desired.Features.MetricsServer {
		stateMS := ""
		if hasState {
			stateMS = state.Components.MetricsServer
		}
		msVer = cmp.Or(desired.Components.MetricsServer, stateMS, defs.Components.MetricsServer)
	}
	var storageVersions map[string]string
	if len(desired.Storage.Providers) > 0 {
		storageVersions = make(map[string]string, len(desired.Storage.Providers))
		for _, prov := range slices.Sorted(maps.Keys(desired.Storage.Providers)) {
			p := desired.Storage.Providers[prov]
			stateVer := ""
			if hasState {
				stateVer = state.Storage[prov]
			}
			if v := cmp.Or(p.Version, stateVer, defs.Storage[desired.Engine.Type][prov]); v != "" {
				storageVersions[prov] = v
			}
		}
		if len(storageVersions) == 0 {
			storageVersions = nil
		}
	}

	return resolvedClusterVersions{
		Engine:        engineVer,
		Zot:           zotVer,
		CertManager:   cmVer,
		Console:       consoleVer,
		MetricsServer: msVer,
		Storage:       storageVersions,
	}, nil
}

func resolveEngineVersion(desired, provisioned clusterdir.Engine, hasState bool) (clusterdir.Engine, error) {
	if hasState && desired != provisioned {
		return clusterdir.Engine{}, fmt.Errorf(
			"engine cannot be changed while provisioned nodes exist: cluster.state.yaml records %s %s, but cluster.yaml declares %s %s (in-place upgrades for host components are not yet supported)",
			provisioned.Type, provisioned.Version, desired.Type, desired.Version,
		)
	}
	return desired, nil
}

func resolveImmutableComponent(name, kind, desired, provisioned, def string, hasState bool) (string, error) {
	if hasState && provisioned != "" {
		if desired == "" {
			return provisioned, nil
		}
		if desired != provisioned {
			return "", fmt.Errorf(
				"component %s cannot be changed in place while provisioned nodes exist: cluster.state.yaml records %s, but cluster.yaml declares %s (in-place upgrades for %s components are not yet supported)",
				name, provisioned, desired, kind,
			)
		}
		return provisioned, nil
	}
	return cmp.Or(desired, def), nil
}

func resolveConsoleVersion(
	env Env,
	info buildinfo.Info,
	defaultVer string,
	desired string,
	provisioned string,
	hasState bool,
) (resolvedConsole, error) {
	if desired != "" {
		return resolvedConsole{
			Track:   consoleTrackOCI,
			Version: desired,
			Image:   consoleImageRef(desired),
		}, nil
	}
	if hasState && provisioned != "" {
		if isTarballConsoleVersion(provisioned) {
			return resolvedConsole{
				Track:   consoleTrackTarball,
				Version: provisioned,
			}, nil
		}
		return resolvedConsole{
			Track:   consoleTrackOCI,
			Version: provisioned,
			Image:   consoleImageRef(provisioned),
		}, nil
	}

	switch info.Channel {
	case buildinfo.ChannelRelease:
		return resolvedConsole{
			Track:   consoleTrackOCI,
			Version: defaultVer,
			Image:   consoleImageRef(defaultVer),
		}, nil

	case buildinfo.ChannelEdge:
		relURL, err := consoleReleaseURL(env)
		if err != nil {
			return resolvedConsole{}, err
		}
		ver := buildinfo.ChannelEdge
		if commit := info.ReleaseCommit(); commit != "" {
			if len(commit) > 7 {
				commit = commit[:7]
			}
			ver = "edge-" + commit
		}
		return resolvedConsole{
			Track:      consoleTrackTarball,
			Version:    ver,
			ReleaseURL: relURL,
		}, nil

	default:
		if env.ReleaseSet || env.Release != "" {
			relURL, err := consoleReleaseURL(env)
			if err != nil {
				return resolvedConsole{}, err
			}
			return resolvedConsole{
				Track:      consoleTrackTarball,
				Version:    buildinfo.ChannelDev,
				ReleaseURL: relURL,
			}, nil
		}
		return resolvedConsole{
			Track:   consoleTrackOCI,
			Version: defaultVer,
			Image:   consoleImageRef(defaultVer),
		}, nil
	}
}

type componentDrift struct {
	Name           string
	Immutable      bool
	DesiredVersion string
	StateVersion   string
}

func componentStateDrifts(c, s clusterdir.Components) []componentDrift {
	var drifts []componentDrift
	if c.Zot != "" && s.Zot != "" && c.Zot != s.Zot {
		drifts = append(drifts, componentDrift{Name: "zot", Immutable: true, DesiredVersion: c.Zot, StateVersion: s.Zot})
	}
	if c.CertManager != "" && s.CertManager != "" && c.CertManager != s.CertManager {
		drifts = append(drifts, componentDrift{Name: "cert_manager", Immutable: true, DesiredVersion: c.CertManager, StateVersion: s.CertManager})
	}
	if c.Console != "" && c.Console != s.Console {
		drifts = append(drifts, componentDrift{Name: "console", DesiredVersion: c.Console})
	}
	if c.MetricsServer != "" && c.MetricsServer != s.MetricsServer {
		drifts = append(drifts, componentDrift{Name: "metrics_server", DesiredVersion: c.MetricsServer})
	}
	return drifts
}

func storageStateDrifts(c clusterdir.Storage, s map[string]string) []componentDrift {
	var drifts []componentDrift
	for _, prov := range slices.Sorted(maps.Keys(c.Providers)) {
		p := c.Providers[prov]
		if p.Version != "" && p.Version != s[prov] {
			drifts = append(drifts, componentDrift{Name: "storage/" + prov, DesiredVersion: p.Version, StateVersion: s[prov]})
		}
	}
	return drifts
}

func checkComponentStateDrift(d *clusterdir.Dir, state clusterdir.State, hasState bool) error {
	if !hasState {
		return nil
	}
	drifts := componentStateDrifts(d.Cluster.Components, state.Components)
	if len(drifts) > 0 {
		return fmt.Errorf("cluster.yaml has unapplied component %s drift; run mooctl -c %s cluster apply first", drifts[0].Name, d.Cluster.Ref)
	}
	if sDrifts := storageStateDrifts(d.Cluster.Storage, state.Storage); len(sDrifts) > 0 {
		return fmt.Errorf("cluster.yaml has unapplied %s version drift; run mooctl -c %s cluster apply first", sDrifts[0].Name, d.Cluster.Ref)
	}
	return nil
}

func consoleLiveDrifted(desired clusterdir.Cluster, state clusterdir.State, live model.ClusterState) bool {
	if state.Components.Console == "" {
		return false
	}
	wantImg := ""
	switch {
	case desired.Components.Console != "":
		wantImg = consoleImageRef(desired.Components.Console)
	case !isTarballConsoleVersion(state.Components.Console), strings.HasPrefix(live.Console.Image, defaultConsoleImageRepo+":"):
		wantImg = consoleImageRef(state.Components.Console)
	}
	return live.Console.Image == "" || (wantImg != "" && live.Console.Image != wantImg) || !sameLiveComponentVersion(live.Console.Version, state.Components.Console)
}

func labelSafeComponentVersion(version string) string {
	var b strings.Builder
	b.Grow(len(version))
	for i := 0; i < len(version); i++ {
		c := version[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "-_.")
	if len(s) > 63 {
		s = strings.TrimRight(s[:63], "-_.")
	}
	return s
}

func sameLiveComponentVersion(live, want string) bool {
	if want == "" {
		return true
	}
	return live == want || live == labelSafeComponentVersion(want)
}

type componentUpdate struct {
	Component string
	Current   string
	Available string
}

func availableComponentUpdates(state clusterdir.State) []componentUpdate {
	defs := defaults.Load()
	var updates []componentUpdate
	check := func(name, current, def string) {
		if defaults.IsNewerVersion(def, current) {
			updates = append(updates, componentUpdate{
				Component: name,
				Current:   current,
				Available: def,
			})
		}
	}
	if state.Engine.Type == defs.Engine.Type && state.Engine.Version != "" {
		check(state.Engine.Type, state.Engine.Version, defs.Engine.Version)
	}
	check("console", state.Components.Console, defs.Components.Console)
	check("zot", state.Components.Zot, defs.Components.Zot)
	check("cert_manager", state.Components.CertManager, defs.Components.CertManager)
	check("metrics_server", state.Components.MetricsServer, defs.Components.MetricsServer)
	for _, prov := range slices.Sorted(maps.Keys(state.Storage)) {
		check("storage/"+prov, state.Storage[prov], defs.Storage[state.Engine.Type][prov])
	}
	return updates
}

func formatProvisionedComponents(sc clusterdir.Components, storage map[string]string) string {
	var parts []string
	if sc.Console != "" {
		parts = append(parts, "console "+sc.Console)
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
