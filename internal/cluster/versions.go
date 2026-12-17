package cluster

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/release"
)

const DefaultConsoleImageRepo = "ghcr.io/moostackhq/console"

func ConsoleImageRef(version string) string {
	return DefaultConsoleImageRepo + ":" + version
}

type ConsoleDeliveryTrack string

const (
	ConsoleTrackOCI     ConsoleDeliveryTrack = "oci"
	ConsoleTrackTarball ConsoleDeliveryTrack = "tarball"
)

type ResolvedConsole struct {
	Track      ConsoleDeliveryTrack
	Version    string
	Image      string
	ReleaseURL string
}

type ResolvedVersions struct {
	Engine        clusterdir.Engine
	Zot           string
	CertManager   string
	Console       ResolvedConsole
	MetricsServer string
	Storage       map[string]string
}

func IsTarballConsoleVersion(v string) bool {
	return v == buildinfo.ChannelDev || v == buildinfo.ChannelEdge || strings.HasPrefix(v, buildinfo.ChannelEdge+"-")
}

func ConsoleReleaseURL(build BuildConfig) (string, error) {
	if build.ReleaseURLSet && build.ReleaseURL == "" {
		return "", errors.New("MOOCTL_RELEASE_URL is set to nothing; unset it, or give a release URL")
	}
	if build.ReleaseURL != "" {
		return build.ReleaseURL, nil
	}
	return release.URL(build.Info.ReleaseCommit()), nil
}

func ResolveVersions(build BuildConfig, desired clusterdir.Cluster, state clusterdir.State, hasState bool) (ResolvedVersions, error) {
	defs := defaults.Load()

	engineVer, err := resolveEngineVersion(desired.Engine, state.Engine, hasState)
	if err != nil {
		return ResolvedVersions{}, err
	}
	zotVer, err := resolveImmutableComponent("zot", "host", desired.Components.Zot, state.Components.Zot, defs.Components.Zot, hasState)
	if err != nil {
		return ResolvedVersions{}, err
	}
	cmVer, err := resolveImmutableComponent("cert_manager", "core", desired.Components.CertManager, state.Components.CertManager, defs.Components.CertManager, hasState)
	if err != nil {
		return ResolvedVersions{}, err
	}
	consoleVer, err := resolveConsoleVersion(build, defs.Components.Console, desired.Components.Console, state.Components.Console, hasState)
	if err != nil {
		return ResolvedVersions{}, err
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

	return ResolvedVersions{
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
	build BuildConfig,
	defaultVer string,
	desired string,
	provisioned string,
	hasState bool,
) (ResolvedConsole, error) {
	if desired != "" {
		return ResolvedConsole{
			Track:   ConsoleTrackOCI,
			Version: desired,
			Image:   ConsoleImageRef(desired),
		}, nil
	}
	if hasState && provisioned != "" {
		if IsTarballConsoleVersion(provisioned) {
			return ResolvedConsole{
				Track:   ConsoleTrackTarball,
				Version: provisioned,
			}, nil
		}
		return ResolvedConsole{
			Track:   ConsoleTrackOCI,
			Version: provisioned,
			Image:   ConsoleImageRef(provisioned),
		}, nil
	}

	switch build.Info.Channel {
	case buildinfo.ChannelRelease:
		return ResolvedConsole{
			Track:   ConsoleTrackOCI,
			Version: defaultVer,
			Image:   ConsoleImageRef(defaultVer),
		}, nil

	case buildinfo.ChannelEdge:
		relURL, err := ConsoleReleaseURL(build)
		if err != nil {
			return ResolvedConsole{}, err
		}
		ver := buildinfo.ChannelEdge
		if commit := build.Info.ReleaseCommit(); commit != "" {
			if len(commit) > 7 {
				commit = commit[:7]
			}
			ver = "edge-" + commit
		}
		return ResolvedConsole{
			Track:      ConsoleTrackTarball,
			Version:    ver,
			ReleaseURL: relURL,
		}, nil

	default:
		if build.ReleaseURLSet || build.ReleaseURL != "" {
			relURL, err := ConsoleReleaseURL(build)
			if err != nil {
				return ResolvedConsole{}, err
			}
			return ResolvedConsole{
				Track:      ConsoleTrackTarball,
				Version:    buildinfo.ChannelDev,
				ReleaseURL: relURL,
			}, nil
		}
		return ResolvedConsole{
			Track:   ConsoleTrackOCI,
			Version: defaultVer,
			Image:   ConsoleImageRef(defaultVer),
		}, nil
	}
}

func ConsoleLiveDrifted(desired clusterdir.Cluster, state clusterdir.State, live model.ClusterState) bool {
	if state.Components.Console == "" {
		return false
	}
	wantImg := ""
	switch {
	case desired.Components.Console != "":
		wantImg = ConsoleImageRef(desired.Components.Console)
	case !IsTarballConsoleVersion(state.Components.Console), strings.HasPrefix(live.Console.Image, DefaultConsoleImageRepo+":"):
		wantImg = ConsoleImageRef(state.Components.Console)
	}
	return live.Console.Image == "" || (wantImg != "" && live.Console.Image != wantImg) || !SameLiveComponentVersion(live.Console.Version, state.Components.Console)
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

func SameLiveComponentVersion(live, want string) bool {
	if want == "" {
		return true
	}
	if live == want {
		return true
	}
	safe := labelSafeComponentVersion(want)
	return safe != "" && live == safe
}

type ComponentUpdate struct {
	Component string
	Current   string
	Available string
}

func AvailableUpdates(state clusterdir.State) []ComponentUpdate {
	defs := defaults.Load()
	var updates []ComponentUpdate
	check := func(name, current, def string) {
		if defaults.IsNewerVersion(def, current) {
			updates = append(updates, ComponentUpdate{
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
