package cli

import (
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/clusterdir"
)

const (
	defaultConsoleImageRepo       = "ghcr.io/moostackhq/console"
	defaultMetricsServerImageRepo = "registry.k8s.io/metrics-server/metrics-server"
)

type consoleDeliveryTrack string

const (
	consoleTrackOCI     consoleDeliveryTrack = "oci"
	consoleTrackTarball consoleDeliveryTrack = "tarball"
)

type resolvedConsolePin struct {
	Track      consoleDeliveryTrack
	Version    string
	Image      string
	Channel    string
	ReleaseURL string
}

func (p resolvedConsolePin) Equal(other resolvedConsolePin) bool {
	return p == other
}

type resolvedClusterPins struct {
	Engine        clusterdir.Engine
	Zot           clusterdir.ZotState
	CertManager   clusterdir.CertManagerState
	Console       resolvedConsolePin
	MetricsServer *clusterdir.MetricsServerState
	HetznerCSI    *clusterdir.HetznerCSIState
}

func resolveImagePinRef(defaultRepo string, pin *clusterdir.ImageComponentPin) string {
	if pin.Image != "" {
		return pin.Image
	}
	return fmt.Sprintf("%s:%s@%s", defaultRepo, pin.Version, pin.Digest)
}

func loadAndResolveClusterPins(env Env, desired clusterdir.Cluster, state clusterdir.State, hasState bool) (resolvedClusterPins, error) {
	loaded, err := loadActiveCatalog(env)
	if err != nil {
		return resolvedClusterPins{}, fmt.Errorf("loading component catalog: %w", err)
	}
	return resolveClusterPins(env, loaded.Catalog, desired, state, hasState)
}

func resolveClusterPins(env Env, cat catalog.Catalog, desired clusterdir.Cluster, state clusterdir.State, hasState bool) (resolvedClusterPins, error) {
	if err := checkEngineType(desired.Engine.Type); err != nil {
		return resolvedClusterPins{}, err
	}
	info := env.buildInfo()
	mooctlVer := info.Version

	enginePin, err := resolveEnginePin(cat, desired.Engine, state.Engine, hasState, mooctlVer)
	if err != nil {
		return resolvedClusterPins{}, err
	}
	zotPin, err := resolveZotPin(cat, desired.Components.Zot, state.Components.Zot, hasState, mooctlVer)
	if err != nil {
		return resolvedClusterPins{}, err
	}
	cmPin, err := resolveCertManagerPin(cat, desired.Components.CertManager, state.Components.CertManager, hasState, mooctlVer)
	if err != nil {
		return resolvedClusterPins{}, err
	}
	consolePin, err := resolveConsolePin(env, info, cat, desired.Components.Console, state.Components.Console, hasState, mooctlVer)
	if err != nil {
		return resolvedClusterPins{}, err
	}
	var msPin *clusterdir.MetricsServerState
	if desired.Features.MetricsServer {
		msPin, err = resolveMetricsServerPin(cat, desired.Components.MetricsServer, state.Components.MetricsServer, hasState, mooctlVer)
		if err != nil {
			return resolvedClusterPins{}, err
		}
	}
	var hcPin *clusterdir.HetznerCSIState
	if desired.Storage.Hetzner != nil {
		hcPin, err = resolveHetznerCSIPin(cat, desired.Components.HetznerCSI, state.Components.HetznerCSI, hasState, mooctlVer)
		if err != nil {
			return resolvedClusterPins{}, err
		}
	}

	return resolvedClusterPins{
		Engine:        enginePin,
		Zot:           zotPin,
		CertManager:   cmPin,
		Console:       consolePin,
		MetricsServer: msPin,
		HetznerCSI:    hcPin,
	}, nil
}

func resolveEnginePin(cat catalog.Catalog, desired, provisioned clusterdir.Engine, hasState bool, mooctlVer string) (clusterdir.Engine, error) {
	if hasState {
		if !desired.SameVersion(provisioned) {
			return clusterdir.Engine{}, fmt.Errorf(
				"engine cannot be changed while provisioned nodes exist: cluster.state.yaml records %s %s, but cluster.yaml declares %s %s (in-place upgrades for host components are not yet supported)",
				provisioned.Type, provisioned.Version, desired.Type, desired.Version,
			)
		}
		if provisioned.HasPin() {
			if !desired.MatchesProvisioned(provisioned) {
				return clusterdir.Engine{}, fmt.Errorf(
					"engine checksums cannot be changed while provisioned nodes exist (in-place upgrades for host components are not yet supported)",
				)
			}
			return provisioned.Clone(), nil
		}
	}
	if desired.HasPin() {
		return desired.Clone(), nil
	}
	return lookupEngineCatalogEntry(cat, desired.Type, desired.Version, mooctlVer)
}

func resolveZotPin(cat catalog.Catalog, desired *clusterdir.BinaryComponentPin, provisioned *clusterdir.ZotState, hasState bool, mooctlVer string) (clusterdir.ZotState, error) {
	if hasState && provisioned != nil {
		if desired == nil {
			return *provisioned.Clone(), nil
		}
		if desired.Version != provisioned.Version {
			return clusterdir.ZotState{}, fmt.Errorf(
				"component zot cannot be changed in place while provisioned nodes exist: cluster.state.yaml records %s, but cluster.yaml declares %s (in-place upgrades for host components are not yet supported)",
				provisioned.Version, desired.Version,
			)
		}
		if desired.HasPin() && !maps.Equal(desired.SHA256, provisioned.SHA256) {
			return clusterdir.ZotState{}, errors.New("component zot checksums cannot be changed in place while provisioned nodes exist (in-place upgrades for host components are not yet supported)")
		}
		return *provisioned.Clone(), nil
	}
	if desired != nil && desired.HasPin() {
		return clusterdir.ZotState{
			Version: desired.Version,
			SHA256:  maps.Clone(desired.SHA256),
		}, nil
	}
	ver := cat.Components.Zot.Default
	if desired != nil {
		ver = desired.Version
	}
	entry, err := cat.Zot(ver, mooctlVer)
	if err != nil {
		if errors.Is(err, catalog.ErrVersionNotFound) {
			return clusterdir.ZotState{}, fmt.Errorf("zot %s is not in the active component catalog; pick a catalog version, run mooctl catalog update, or set components.zot.sha256 in cluster.yaml", ver)
		}
		return clusterdir.ZotState{}, err
	}
	return clusterdir.ZotState{
		Version: ver,
		SHA256:  maps.Clone(entry.SHA256),
	}, nil
}

func resolveCertManagerPin(cat catalog.Catalog, desired *clusterdir.CertManagerComponentPin, provisioned *clusterdir.CertManagerState, hasState bool, mooctlVer string) (clusterdir.CertManagerState, error) {
	if hasState && provisioned != nil {
		if desired == nil {
			return *provisioned.Clone(), nil
		}
		if desired.Version != provisioned.Version {
			return clusterdir.CertManagerState{}, fmt.Errorf(
				"component cert_manager cannot be changed in place while provisioned nodes exist: cluster.state.yaml records %s, but cluster.yaml declares %s (in-place upgrades for core components are not yet supported)",
				provisioned.Version, desired.Version,
			)
		}
		if desired.HasPin() && (desired.Chart != provisioned.Chart || desired.Images == nil || *desired.Images != provisioned.Images) {
			return clusterdir.CertManagerState{}, errors.New("component cert_manager chart or image digests cannot be changed in place while provisioned nodes exist (in-place upgrades for core components are not yet supported)")
		}
		return *provisioned.Clone(), nil
	}
	if desired != nil && desired.HasPin() {
		return clusterdir.CertManagerState{
			Version: desired.Version,
			Chart:   desired.Chart,
			Images:  *desired.Images,
		}, nil
	}
	ver := cat.Components.CertManager.Default
	if desired != nil {
		ver = desired.Version
	}
	entry, err := cat.CertManager(ver, mooctlVer)
	if err != nil {
		if errors.Is(err, catalog.ErrVersionNotFound) {
			return clusterdir.CertManagerState{}, fmt.Errorf("cert_manager %s is not in the active component catalog; pick a catalog version, run mooctl catalog update, or set components.cert_manager.chart and images in cluster.yaml", ver)
		}
		return clusterdir.CertManagerState{}, err
	}
	return clusterdir.CertManagerState{
		Version: ver,
		Chart:   entry.Chart,
		Images: clusterdir.CertManagerImages{
			Controller:      entry.Images.Controller,
			Webhook:         entry.Images.Webhook,
			CAInjector:      entry.Images.CAInjector,
			ACMESolver:      entry.Images.ACMESolver,
			StartupAPICheck: entry.Images.StartupAPICheck,
		},
	}, nil
}

func resolveConsolePin(
	env Env,
	info buildinfo.Info,
	cat catalog.Catalog,
	desired *clusterdir.ImageComponentPin,
	provisioned *clusterdir.ConsoleState,
	hasState bool,
	mooctlVer string,
) (resolvedConsolePin, error) {
	if desired != nil {
		if hasState && provisioned != nil && provisioned.Channel == "" && desired.Version == provisioned.Version && !desired.HasPin() {
			return resolvedConsolePin{
				Track:   consoleTrackOCI,
				Version: provisioned.Version,
				Image:   provisioned.Image,
			}, nil
		}
		if desired.HasPin() {
			return resolvedConsolePin{
				Track:   consoleTrackOCI,
				Version: desired.Version,
				Image:   resolveImagePinRef(defaultConsoleImageRepo, desired),
			}, nil
		}
		entry, err := cat.Console(desired.Version, mooctlVer)
		if err != nil {
			if errors.Is(err, catalog.ErrVersionNotFound) {
				return resolvedConsolePin{}, fmt.Errorf("console %s is not in the active component catalog; pick a catalog version, run mooctl catalog update, or set components.console.digest or image in cluster.yaml", desired.Version)
			}
			return resolvedConsolePin{}, err
		}
		return resolvedConsolePin{
			Track:   consoleTrackOCI,
			Version: desired.Version,
			Image:   entry.Image,
		}, nil
	}

	if hasState && provisioned != nil {
		track := consoleTrackOCI
		if provisioned.Channel != "" {
			track = consoleTrackTarball
		}
		return resolvedConsolePin{
			Track:   track,
			Version: provisioned.Version,
			Image:   provisioned.Image,
			Channel: provisioned.Channel,
		}, nil
	}

	switch info.Channel {
	case buildinfo.ChannelRelease:
		ver := cat.Components.Console.Default
		entry, err := cat.Console(ver, mooctlVer)
		if err != nil {
			return resolvedConsolePin{}, err
		}
		return resolvedConsolePin{
			Track:   consoleTrackOCI,
			Version: ver,
			Image:   entry.Image,
		}, nil

	case buildinfo.ChannelEdge:
		relURL, err := consoleReleaseURL(env)
		if err != nil {
			return resolvedConsolePin{}, err
		}
		ver := buildinfo.ChannelEdge
		if commit := info.ReleaseCommit(); commit != "" {
			if len(commit) > 7 {
				commit = commit[:7]
			}
			ver = "edge-" + commit
		}
		return resolvedConsolePin{
			Track:      consoleTrackTarball,
			Version:    ver,
			Channel:    buildinfo.ChannelEdge,
			ReleaseURL: relURL,
		}, nil

	default:
		if env.ReleaseSet || env.Release != "" {
			relURL, err := consoleReleaseURL(env)
			if err != nil {
				return resolvedConsolePin{}, err
			}
			return resolvedConsolePin{
				Track:      consoleTrackTarball,
				Version:    buildinfo.ChannelDev,
				Channel:    buildinfo.ChannelDev,
				ReleaseURL: relURL,
			}, nil
		}
		ver := cat.Components.Console.Default
		entry, err := cat.Console(ver, mooctlVer)
		if err != nil {
			return resolvedConsolePin{}, err
		}
		return resolvedConsolePin{
			Track:   consoleTrackOCI,
			Version: ver,
			Image:   entry.Image,
		}, nil
	}
}

func resolveMetricsServerPin(
	cat catalog.Catalog,
	desired *clusterdir.ImageComponentPin,
	provisioned *clusterdir.MetricsServerState,
	hasState bool,
	mooctlVer string,
) (*clusterdir.MetricsServerState, error) {
	if hasState && provisioned != nil {
		if desired == nil || (desired.Version == provisioned.Version && !desired.HasPin()) {
			return provisioned.Clone(), nil
		}
	}
	if desired != nil && desired.HasPin() {
		return &clusterdir.MetricsServerState{
			Version: desired.Version,
			Image:   resolveImagePinRef(defaultMetricsServerImageRepo, desired),
		}, nil
	}
	ver := cat.Components.MetricsServer.Default
	if desired != nil {
		ver = desired.Version
	}
	entry, err := cat.MetricsServer(ver, mooctlVer)
	if err != nil {
		if errors.Is(err, catalog.ErrVersionNotFound) {
			return nil, fmt.Errorf("metrics_server %s is not in the active component catalog; pick a catalog version, run mooctl catalog update, or set components.metrics_server.digest or image in cluster.yaml", ver)
		}
		return nil, err
	}
	return &clusterdir.MetricsServerState{
		Version: ver,
		Image:   entry.Image,
	}, nil
}

func resolveHetznerCSIPin(
	cat catalog.Catalog,
	desired *clusterdir.HetznerCSIComponentPin,
	provisioned *clusterdir.HetznerCSIState,
	hasState bool,
	mooctlVer string,
) (*clusterdir.HetznerCSIState, error) {
	if hasState && provisioned != nil {
		if desired == nil || (desired.Version == provisioned.Version && !desired.HasPin()) {
			return provisioned.Clone(), nil
		}
	}
	if desired != nil && desired.HasPin() {
		return &clusterdir.HetznerCSIState{
			Version: desired.Version,
			Images:  *desired.Images,
		}, nil
	}
	ver := cat.Components.HetznerCSI.Default
	if desired != nil {
		ver = desired.Version
	}
	entry, err := cat.HetznerCSI(ver, mooctlVer)
	if err != nil {
		if errors.Is(err, catalog.ErrVersionNotFound) {
			return nil, fmt.Errorf("hetzner_csi %s is not in the active component catalog; pick a catalog version, run mooctl catalog update, or set components.hetzner_csi.images in cluster.yaml", ver)
		}
		return nil, err
	}
	return &clusterdir.HetznerCSIState{
		Version: ver,
		Images: clusterdir.HetznerCSIImages{
			Driver:              entry.Images.Driver,
			Attacher:            entry.Images.Attacher,
			Provisioner:         entry.Images.Provisioner,
			Resizer:             entry.Images.Resizer,
			NodeDriverRegistrar: entry.Images.NodeDriverRegistrar,
			LivenessProbe:       entry.Images.LivenessProbe,
		},
	}, nil
}

type componentDrift struct {
	Name           string
	Immutable      bool
	DesiredVersion string
	StateVersion   string
}

func componentStateDrifts(c clusterdir.ClusterComponents, s clusterdir.StateComponents) []componentDrift {
	var drifts []componentDrift
	if c.Zot != nil && s.Zot != nil {
		if c.Zot.Version != s.Zot.Version || (c.Zot.HasPin() && !maps.Equal(c.Zot.SHA256, s.Zot.SHA256)) {
			drifts = append(drifts, componentDrift{Name: "zot", Immutable: true, DesiredVersion: c.Zot.Version, StateVersion: s.Zot.Version})
		}
	}
	if c.CertManager != nil && s.CertManager != nil {
		if c.CertManager.Version != s.CertManager.Version || (c.CertManager.HasPin() && (c.CertManager.Chart != s.CertManager.Chart || c.CertManager.Images == nil || *c.CertManager.Images != s.CertManager.Images)) {
			drifts = append(drifts, componentDrift{Name: "cert_manager", Immutable: true, DesiredVersion: c.CertManager.Version, StateVersion: s.CertManager.Version})
		}
	}
	if c.Console != nil {
		if s.Console == nil || s.Console.Channel != "" || c.Console.Version != s.Console.Version || (c.Console.HasPin() && resolveImagePinRef(defaultConsoleImageRepo, c.Console) != s.Console.Image) {
			drifts = append(drifts, componentDrift{Name: "console", DesiredVersion: c.Console.Version})
		}
	}
	if c.MetricsServer != nil {
		if s.MetricsServer == nil || c.MetricsServer.Version != s.MetricsServer.Version || (c.MetricsServer.HasPin() && resolveImagePinRef(defaultMetricsServerImageRepo, c.MetricsServer) != s.MetricsServer.Image) {
			drifts = append(drifts, componentDrift{Name: "metrics_server", DesiredVersion: c.MetricsServer.Version})
		}
	}
	if c.HetznerCSI != nil {
		if s.HetznerCSI == nil || c.HetznerCSI.Version != s.HetznerCSI.Version || (c.HetznerCSI.HasPin() && (c.HetznerCSI.Images == nil || *c.HetznerCSI.Images != s.HetznerCSI.Images)) {
			drifts = append(drifts, componentDrift{Name: "hetzner_csi", DesiredVersion: c.HetznerCSI.Version})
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
	return nil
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

func hetznerCSIImageMap(imgs clusterdir.HetznerCSIImages) map[string]string {
	return map[string]string{
		"driver":                imgs.Driver,
		"attacher":              imgs.Attacher,
		"provisioner":           imgs.Provisioner,
		"resizer":               imgs.Resizer,
		"node_driver_registrar": imgs.NodeDriverRegistrar,
		"livenessprobe":         imgs.LivenessProbe,
	}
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

func availableComponentUpdates(cat catalog.Catalog, state clusterdir.State, mooctlVer string) []componentUpdate {
	var updates []componentUpdate
	check := func(name, current, def string, compatErr error) {
		if current == "" || def == "" || compatErr != nil {
			return
		}
		if catalog.IsNewerVersion(def, current) {
			updates = append(updates, componentUpdate{
				Component: name,
				Current:   current,
				Available: def,
			})
		}
	}

	if state.Engine.Type != "" && state.Engine.Version != "" {
		def, err := engineCatalogDefault(cat, state.Engine.Type, mooctlVer)
		check(state.Engine.Type, state.Engine.Version, def, err)
	}
	if state.Components.Console != nil && state.Components.Console.Channel == "" {
		def := cat.Components.Console.Default
		_, err := cat.Console(def, mooctlVer)
		check("console", state.Components.Console.Version, def, err)
	}
	if state.Components.Zot != nil {
		def := cat.Components.Zot.Default
		_, err := cat.Zot(def, mooctlVer)
		check("zot", state.Components.Zot.Version, def, err)
	}
	if state.Components.CertManager != nil {
		def := cat.Components.CertManager.Default
		_, err := cat.CertManager(def, mooctlVer)
		check("cert_manager", state.Components.CertManager.Version, def, err)
	}
	if state.Components.MetricsServer != nil {
		def := cat.Components.MetricsServer.Default
		_, err := cat.MetricsServer(def, mooctlVer)
		check("metrics_server", state.Components.MetricsServer.Version, def, err)
	}
	if state.Components.HetznerCSI != nil {
		def := cat.Components.HetznerCSI.Default
		_, err := cat.HetznerCSI(def, mooctlVer)
		check("hetzner_csi", state.Components.HetznerCSI.Version, def, err)
	}
	return updates
}

func formatProvisionedComponents(sc clusterdir.StateComponents) string {
	var parts []string
	if sc.Console != nil {
		label := "console " + sc.Console.Version
		if sc.Console.Channel != "" {
			label += " (" + sc.Console.Channel + ")"
		}
		parts = append(parts, label)
	}
	if sc.Zot != nil {
		parts = append(parts, "zot "+sc.Zot.Version)
	}
	if sc.CertManager != nil {
		parts = append(parts, "cert_manager "+sc.CertManager.Version)
	}
	if sc.MetricsServer != nil {
		parts = append(parts, "metrics_server "+sc.MetricsServer.Version)
	}
	if sc.HetznerCSI != nil {
		parts = append(parts, "hetzner_csi "+sc.HetznerCSI.Version)
	}
	return strings.Join(parts, ", ")
}
