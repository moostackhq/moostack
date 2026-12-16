package clusterdir

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/catalog"
)

type CertManagerImages struct {
	Controller      string `yaml:"controller"`
	Webhook         string `yaml:"webhook"`
	CAInjector      string `yaml:"cainjector"`
	ACMESolver      string `yaml:"acmesolver"`
	StartupAPICheck string `yaml:"startupapicheck"`
}

func (m CertManagerImages) IsZero() bool {
	return m == (CertManagerImages{})
}

type HetznerCSIImages struct {
	Driver              string `yaml:"driver"`
	Attacher            string `yaml:"attacher"`
	Provisioner         string `yaml:"provisioner"`
	Resizer             string `yaml:"resizer"`
	NodeDriverRegistrar string `yaml:"node_driver_registrar"`
	LivenessProbe       string `yaml:"livenessprobe"`
}

func (m HetznerCSIImages) IsZero() bool {
	return m == (HetznerCSIImages{})
}

func (m HetznerCSIImages) ToMap() map[string]string {
	return map[string]string{
		"driver":                m.Driver,
		"attacher":              m.Attacher,
		"provisioner":           m.Provisioner,
		"resizer":               m.Resizer,
		"node_driver_registrar": m.NodeDriverRegistrar,
		"livenessprobe":         m.LivenessProbe,
	}
}

type ImageComponentPin struct {
	Version string `yaml:"version"`
	Digest  string `yaml:"digest,omitempty"`
	Image   string `yaml:"image,omitempty"`
}

func (p *ImageComponentPin) Equal(other *ImageComponentPin) bool {
	if p == nil || other == nil {
		return p == other
	}
	return *p == *other
}

func (p *ImageComponentPin) Clone() *ImageComponentPin {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

func (p *ImageComponentPin) HasPin() bool {
	return p != nil && (p.Digest != "" || p.Image != "")
}

type BinaryComponentPin struct {
	Version string            `yaml:"version"`
	SHA256  map[string]string `yaml:"sha256,omitempty"`
}

func (p *BinaryComponentPin) Equal(other *BinaryComponentPin) bool {
	if p == nil || other == nil {
		return p == other
	}
	return p.Version == other.Version && maps.Equal(p.SHA256, other.SHA256)
}

func (p *BinaryComponentPin) Clone() *BinaryComponentPin {
	if p == nil {
		return nil
	}
	return &BinaryComponentPin{
		Version: p.Version,
		SHA256:  maps.Clone(p.SHA256),
	}
}

func (p *BinaryComponentPin) HasPin() bool {
	return p != nil && len(p.SHA256) > 0
}

type CertManagerComponentPin struct {
	Version string             `yaml:"version"`
	Chart   string             `yaml:"chart,omitempty"`
	Images  *CertManagerImages `yaml:"images,omitempty"`
}

func (p *CertManagerComponentPin) Equal(other *CertManagerComponentPin) bool {
	if p == nil || other == nil {
		return p == other
	}
	if p.Version != other.Version || p.Chart != other.Chart {
		return false
	}
	if p.Images == nil || other.Images == nil {
		return p.Images == other.Images
	}
	return *p.Images == *other.Images
}

func (p *CertManagerComponentPin) Clone() *CertManagerComponentPin {
	if p == nil {
		return nil
	}
	cp := &CertManagerComponentPin{
		Version: p.Version,
		Chart:   p.Chart,
	}
	if p.Images != nil {
		imgs := *p.Images
		cp.Images = &imgs
	}
	return cp
}

func (p *CertManagerComponentPin) HasPin() bool {
	return p != nil && (p.Chart != "" || p.Images != nil)
}

type HetznerCSIComponentPin struct {
	Version string            `yaml:"version"`
	Images  *HetznerCSIImages `yaml:"images,omitempty"`
}

func (p *HetznerCSIComponentPin) Equal(other *HetznerCSIComponentPin) bool {
	if p == nil || other == nil {
		return p == other
	}
	if p.Version != other.Version {
		return false
	}
	if p.Images == nil || other.Images == nil {
		return p.Images == other.Images
	}
	return *p.Images == *other.Images
}

func (p *HetznerCSIComponentPin) Clone() *HetznerCSIComponentPin {
	if p == nil {
		return nil
	}
	cp := &HetznerCSIComponentPin{Version: p.Version}
	if p.Images != nil {
		imgs := *p.Images
		cp.Images = &imgs
	}
	return cp
}

func (p *HetznerCSIComponentPin) HasPin() bool {
	return p != nil && p.Images != nil
}

type ClusterComponents struct {
	Console       *ImageComponentPin       `yaml:"console,omitempty"`
	Zot           *BinaryComponentPin      `yaml:"zot,omitempty"`
	CertManager   *CertManagerComponentPin `yaml:"cert_manager,omitempty"`
	MetricsServer *ImageComponentPin       `yaml:"metrics_server,omitempty"`
	HetznerCSI    *HetznerCSIComponentPin  `yaml:"hetzner_csi,omitempty"`
}

func (c ClusterComponents) IsZero() bool {
	return c.Console == nil && c.Zot == nil && c.CertManager == nil && c.MetricsServer == nil && c.HetznerCSI == nil
}

func (c ClusterComponents) Equal(other ClusterComponents) bool {
	return c.Console.Equal(other.Console) &&
		c.Zot.Equal(other.Zot) &&
		c.CertManager.Equal(other.CertManager) &&
		c.MetricsServer.Equal(other.MetricsServer) &&
		c.HetznerCSI.Equal(other.HetznerCSI)
}

func (c ClusterComponents) Clone() ClusterComponents {
	return ClusterComponents{
		Console:       c.Console.Clone(),
		Zot:           c.Zot.Clone(),
		CertManager:   c.CertManager.Clone(),
		MetricsServer: c.MetricsServer.Clone(),
		HetznerCSI:    c.HetznerCSI.Clone(),
	}
}

type ConsoleState struct {
	Version string `yaml:"version"`
	Image   string `yaml:"image"`
	Channel string `yaml:"channel,omitempty"`
}

func (s *ConsoleState) Equal(other *ConsoleState) bool {
	if s == nil || other == nil {
		return s == other
	}
	return *s == *other
}

func (s *ConsoleState) Clone() *ConsoleState {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

type ZotState struct {
	Version string            `yaml:"version"`
	SHA256  map[string]string `yaml:"sha256"`
}

func (s *ZotState) Equal(other *ZotState) bool {
	if s == nil || other == nil {
		return s == other
	}
	return s.Version == other.Version && maps.Equal(s.SHA256, other.SHA256)
}

func (s *ZotState) Clone() *ZotState {
	if s == nil {
		return nil
	}
	return &ZotState{Version: s.Version, SHA256: maps.Clone(s.SHA256)}
}

type CertManagerState struct {
	Version string            `yaml:"version"`
	Chart   string            `yaml:"chart"`
	Images  CertManagerImages `yaml:"images"`
}

func (s *CertManagerState) Equal(other *CertManagerState) bool {
	if s == nil || other == nil {
		return s == other
	}
	return *s == *other
}

func (s *CertManagerState) Clone() *CertManagerState {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

type MetricsServerState struct {
	Version string `yaml:"version"`
	Image   string `yaml:"image"`
}

func (s *MetricsServerState) Equal(other *MetricsServerState) bool {
	if s == nil || other == nil {
		return s == other
	}
	return *s == *other
}

func (s *MetricsServerState) Clone() *MetricsServerState {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

type HetznerCSIState struct {
	Version string           `yaml:"version"`
	Images  HetznerCSIImages `yaml:"images"`
}

func (s *HetznerCSIState) Equal(other *HetznerCSIState) bool {
	if s == nil || other == nil {
		return s == other
	}
	return *s == *other
}

func (s *HetznerCSIState) Clone() *HetznerCSIState {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

type StateComponents struct {
	Console       *ConsoleState       `yaml:"console,omitempty"`
	Zot           *ZotState           `yaml:"zot,omitempty"`
	CertManager   *CertManagerState   `yaml:"cert_manager,omitempty"`
	MetricsServer *MetricsServerState `yaml:"metrics_server,omitempty"`
	HetznerCSI    *HetznerCSIState    `yaml:"hetzner_csi,omitempty"`
}

func (c StateComponents) IsZero() bool {
	return c.Console == nil && c.Zot == nil && c.CertManager == nil && c.MetricsServer == nil && c.HetznerCSI == nil
}

func (c StateComponents) Equal(other StateComponents) bool {
	return c.Console.Equal(other.Console) &&
		c.Zot.Equal(other.Zot) &&
		c.CertManager.Equal(other.CertManager) &&
		c.MetricsServer.Equal(other.MetricsServer) &&
		c.HetznerCSI.Equal(other.HetznerCSI)
}

func (c StateComponents) Clone() StateComponents {
	return StateComponents{
		Console:       c.Console.Clone(),
		Zot:           c.Zot.Clone(),
		CertManager:   c.CertManager.Clone(),
		MetricsServer: c.MetricsServer.Clone(),
		HetznerCSI:    c.HetznerCSI.Clone(),
	}
}

type imageComponentPinFile struct {
	Version strictString `yaml:"version"`
	Digest  strictString `yaml:"digest"`
	Image   strictString `yaml:"image"`
}

type binaryComponentPinFile struct {
	Version strictString            `yaml:"version"`
	SHA256  map[string]strictString `yaml:"sha256"`
}

type certManagerImagesFile struct {
	Controller      strictString `yaml:"controller"`
	Webhook         strictString `yaml:"webhook"`
	CAInjector      strictString `yaml:"cainjector"`
	ACMESolver      strictString `yaml:"acmesolver"`
	StartupAPICheck strictString `yaml:"startupapicheck"`
}

type certManagerComponentPinFile struct {
	Version strictString           `yaml:"version"`
	Chart   strictString           `yaml:"chart"`
	Images  *certManagerImagesFile `yaml:"images"`
}

type hetznerCSIImagesFile struct {
	Driver              strictString `yaml:"driver"`
	Attacher            strictString `yaml:"attacher"`
	Provisioner         strictString `yaml:"provisioner"`
	Resizer             strictString `yaml:"resizer"`
	NodeDriverRegistrar strictString `yaml:"node_driver_registrar"`
	LivenessProbe       strictString `yaml:"livenessprobe"`
}

type hetznerCSIComponentPinFile struct {
	Version strictString          `yaml:"version"`
	Images  *hetznerCSIImagesFile `yaml:"images"`
}

type clusterComponentsFile struct {
	Console       *imageComponentPinFile       `yaml:"console"`
	Zot           *binaryComponentPinFile      `yaml:"zot"`
	CertManager   *certManagerComponentPinFile `yaml:"cert_manager"`
	MetricsServer *imageComponentPinFile       `yaml:"metrics_server"`
	HetznerCSI    *hetznerCSIComponentPinFile  `yaml:"hetzner_csi"`
}

type consoleStateFile struct {
	Version strictString `yaml:"version"`
	Image   strictString `yaml:"image"`
	Channel strictString `yaml:"channel"`
}

type zotStateFile struct {
	Version strictString            `yaml:"version"`
	SHA256  map[string]strictString `yaml:"sha256"`
}

type certManagerStateFile struct {
	Version strictString           `yaml:"version"`
	Chart   strictString           `yaml:"chart"`
	Images  *certManagerImagesFile `yaml:"images"`
}

type metricsServerStateFile struct {
	Version strictString `yaml:"version"`
	Image   strictString `yaml:"image"`
}

type hetznerCSIStateFile struct {
	Version strictString          `yaml:"version"`
	Images  *hetznerCSIImagesFile `yaml:"images"`
}

type stateComponentsFile struct {
	Console       *consoleStateFile       `yaml:"console"`
	Zot           *zotStateFile           `yaml:"zot"`
	CertManager   *certManagerStateFile   `yaml:"cert_manager"`
	MetricsServer *metricsServerStateFile `yaml:"metrics_server"`
	HetznerCSI    *hetznerCSIStateFile    `yaml:"hetzner_csi"`
}

func checkArchSHA256(sums map[string]string) error {
	for _, req := range []string{"amd64", "arm64"} {
		if _, ok := sums[req]; !ok {
			return fmt.Errorf("sha256: missing required architecture %q", req)
		}
	}
	for _, arch := range slices.Sorted(maps.Keys(sums)) {
		if !catalog.IsArchKey(arch) {
			return fmt.Errorf("sha256: invalid architecture key %q", arch)
		}
		if !catalog.IsSHA256Hex(sums[arch]) {
			return fmt.Errorf("sha256: %s: %q must be 64 lowercase hex characters", arch, sums[arch])
		}
	}
	return nil
}

func checkCertManagerImages(imgs CertManagerImages) error {
	checks := []struct {
		name string
		val  string
	}{
		{"controller", imgs.Controller},
		{"webhook", imgs.Webhook},
		{"cainjector", imgs.CAInjector},
		{"acmesolver", imgs.ACMESolver},
		{"startupapicheck", imgs.StartupAPICheck},
	}
	for _, c := range checks {
		if !catalog.IsSHA256Digest(c.val) {
			return fmt.Errorf("images: %s: %q must be sha256:<64hex>", c.name, c.val)
		}
	}
	return nil
}

func checkHetznerCSIImages(imgs HetznerCSIImages) error {
	checks := []struct {
		name string
		val  string
	}{
		{"driver", imgs.Driver},
		{"attacher", imgs.Attacher},
		{"provisioner", imgs.Provisioner},
		{"resizer", imgs.Resizer},
		{"node_driver_registrar", imgs.NodeDriverRegistrar},
		{"livenessprobe", imgs.LivenessProbe},
	}
	for _, c := range checks {
		if !catalog.IsImageRef(c.val) {
			return fmt.Errorf("images: %s: %q must be an immutable repo:tag@sha256:<64hex> reference", c.name, c.val)
		}
	}
	return nil
}

func checkImageComponentPin(name string, p *ImageComponentPin) error {
	if p == nil {
		return nil
	}
	if !catalog.IsVersionKey(p.Version) {
		return fmt.Errorf("components: %s: version: required valid version string", name)
	}
	if p.Digest != "" && p.Image != "" {
		return fmt.Errorf("components: %s: digest and image are mutually exclusive", name)
	}
	if p.Digest != "" {
		if !catalog.IsSHA256Digest(p.Digest) {
			return fmt.Errorf("components: %s: digest: %q must be sha256:<64hex>", name, p.Digest)
		}
		if !catalog.IsOCITag(p.Version) {
			return fmt.Errorf("components: %s: version %q cannot be combined with digest (not a valid OCI tag); use image instead", name, p.Version)
		}
	}
	if p.Image != "" && !catalog.IsDigestImageRef(p.Image) {
		return fmt.Errorf("components: %s: image: %q must be pinned with @sha256:<64hex> (unverified mutable tags are refused)", name, p.Image)
	}
	return nil
}

func checkBinaryComponentPin(name string, p *BinaryComponentPin) error {
	if p == nil {
		return nil
	}
	if !catalog.IsVersionKey(p.Version) {
		return fmt.Errorf("components: %s: version: required valid version string", name)
	}
	if len(p.SHA256) > 0 {
		if err := checkArchSHA256(p.SHA256); err != nil {
			return fmt.Errorf("components: %s: %w", name, err)
		}
	}
	return nil
}

func checkCertManagerComponentPin(p *CertManagerComponentPin) error {
	if p == nil {
		return nil
	}
	if !catalog.IsVersionKey(p.Version) {
		return errors.New("components: cert_manager: version: required valid version string")
	}
	hasChart := p.Chart != ""
	hasImages := p.Images != nil
	if !hasChart && !hasImages {
		return nil
	}
	if !hasChart {
		return errors.New("components: cert_manager: chart is required when images are set")
	}
	if !hasImages {
		return errors.New("components: cert_manager: images are required when chart is set")
	}
	if !catalog.IsOCIChartRef(p.Chart) {
		return fmt.Errorf("components: cert_manager: chart: %q must be oci://<repo>@sha256:<64hex>", p.Chart)
	}
	if err := checkCertManagerImages(*p.Images); err != nil {
		return fmt.Errorf("components: cert_manager: %w", err)
	}
	return nil
}

func checkHetznerCSIComponentPin(p *HetznerCSIComponentPin) error {
	if p == nil {
		return nil
	}
	if !catalog.IsVersionKey(p.Version) {
		return errors.New("components: hetzner_csi: version: required valid version string")
	}
	if p.Images == nil {
		return nil
	}
	if err := checkHetznerCSIImages(*p.Images); err != nil {
		return fmt.Errorf("components: hetzner_csi: %w", err)
	}
	return nil
}

func checkClusterComponents(c ClusterComponents, features Features, storage Storage) (ClusterComponents, error) {
	if c.MetricsServer != nil && !features.MetricsServer {
		return ClusterComponents{}, errors.New("components: metrics_server cannot be set while features.metrics_server is false")
	}
	if c.HetznerCSI != nil && storage.Hetzner == nil {
		return ClusterComponents{}, errors.New("components: hetzner_csi cannot be set while storage.hetzner is unset")
	}
	if err := checkImageComponentPin("console", c.Console); err != nil {
		return ClusterComponents{}, err
	}
	if err := checkBinaryComponentPin("zot", c.Zot); err != nil {
		return ClusterComponents{}, err
	}
	if err := checkCertManagerComponentPin(c.CertManager); err != nil {
		return ClusterComponents{}, err
	}
	if err := checkImageComponentPin("metrics_server", c.MetricsServer); err != nil {
		return ClusterComponents{}, err
	}
	if err := checkHetznerCSIComponentPin(c.HetznerCSI); err != nil {
		return ClusterComponents{}, err
	}
	return c.Clone(), nil
}

func checkStateComponents(c StateComponents) (StateComponents, error) {
	if c.Console != nil {
		if !catalog.IsVersionKey(c.Console.Version) {
			return StateComponents{}, errors.New("components: console: version: required valid version string")
		}
		if !catalog.IsDigestImageRef(c.Console.Image) {
			return StateComponents{}, fmt.Errorf("components: console: image: %q must be pinned with @sha256:<64hex>", c.Console.Image)
		}
		switch c.Console.Channel {
		case "", "edge", "dev":
		default:
			return StateComponents{}, fmt.Errorf("components: console: channel: unsupported value %q (expected edge or dev)", c.Console.Channel)
		}
	}
	if c.Zot != nil {
		if !catalog.IsVersionKey(c.Zot.Version) {
			return StateComponents{}, errors.New("components: zot: version: required valid version string")
		}
		if err := checkArchSHA256(c.Zot.SHA256); err != nil {
			return StateComponents{}, fmt.Errorf("components: zot: %w", err)
		}
	}
	if c.CertManager != nil {
		if !catalog.IsVersionKey(c.CertManager.Version) {
			return StateComponents{}, errors.New("components: cert_manager: version: required valid version string")
		}
		if !catalog.IsOCIChartRef(c.CertManager.Chart) {
			return StateComponents{}, fmt.Errorf("components: cert_manager: chart: %q must be oci://<repo>@sha256:<64hex>", c.CertManager.Chart)
		}
		if err := checkCertManagerImages(c.CertManager.Images); err != nil {
			return StateComponents{}, fmt.Errorf("components: cert_manager: %w", err)
		}
	}
	if c.MetricsServer != nil {
		if !catalog.IsVersionKey(c.MetricsServer.Version) {
			return StateComponents{}, errors.New("components: metrics_server: version: required valid version string")
		}
		if !catalog.IsDigestImageRef(c.MetricsServer.Image) {
			return StateComponents{}, fmt.Errorf("components: metrics_server: image: %q must be pinned with @sha256:<64hex>", c.MetricsServer.Image)
		}
	}
	if c.HetznerCSI != nil {
		if !catalog.IsVersionKey(c.HetznerCSI.Version) {
			return StateComponents{}, errors.New("components: hetzner_csi: version: required valid version string")
		}
		if err := checkHetznerCSIImages(c.HetznerCSI.Images); err != nil {
			return StateComponents{}, fmt.Errorf("components: hetzner_csi: %w", err)
		}
	}
	return c.Clone(), nil
}

func decodeStrictStringMap(raw map[string]strictString) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		out[k] = v.value
	}
	return out
}

func parseClusterComponents(f *clusterComponentsFile) (ClusterComponents, error) {
	if f == nil {
		return ClusterComponents{}, nil
	}
	var out ClusterComponents
	if f.Console != nil {
		if f.Console.Digest.set && f.Console.Digest.value == "" {
			return ClusterComponents{}, errors.New("components: console: digest: must not be empty")
		}
		if f.Console.Image.set && f.Console.Image.value == "" {
			return ClusterComponents{}, errors.New("components: console: image: must not be empty")
		}
		out.Console = &ImageComponentPin{
			Version: f.Console.Version.value,
			Digest:  f.Console.Digest.value,
			Image:   f.Console.Image.value,
		}
	}
	if f.Zot != nil {
		if f.Zot.SHA256 != nil && len(f.Zot.SHA256) == 0 {
			return ClusterComponents{}, errors.New("components: zot: sha256: must not be empty")
		}
		out.Zot = &BinaryComponentPin{
			Version: f.Zot.Version.value,
			SHA256:  decodeStrictStringMap(f.Zot.SHA256),
		}
	}
	if f.CertManager != nil {
		if f.CertManager.Chart.set && f.CertManager.Chart.value == "" {
			return ClusterComponents{}, errors.New("components: cert_manager: chart: must not be empty")
		}
		pin := &CertManagerComponentPin{
			Version: f.CertManager.Version.value,
			Chart:   f.CertManager.Chart.value,
		}
		if f.CertManager.Images != nil {
			pin.Images = &CertManagerImages{
				Controller:      f.CertManager.Images.Controller.value,
				Webhook:         f.CertManager.Images.Webhook.value,
				CAInjector:      f.CertManager.Images.CAInjector.value,
				ACMESolver:      f.CertManager.Images.ACMESolver.value,
				StartupAPICheck: f.CertManager.Images.StartupAPICheck.value,
			}
		}
		out.CertManager = pin
	}
	if f.MetricsServer != nil {
		if f.MetricsServer.Digest.set && f.MetricsServer.Digest.value == "" {
			return ClusterComponents{}, errors.New("components: metrics_server: digest: must not be empty")
		}
		if f.MetricsServer.Image.set && f.MetricsServer.Image.value == "" {
			return ClusterComponents{}, errors.New("components: metrics_server: image: must not be empty")
		}
		out.MetricsServer = &ImageComponentPin{
			Version: f.MetricsServer.Version.value,
			Digest:  f.MetricsServer.Digest.value,
			Image:   f.MetricsServer.Image.value,
		}
	}
	if f.HetznerCSI != nil {
		pin := &HetznerCSIComponentPin{
			Version: f.HetznerCSI.Version.value,
		}
		if f.HetznerCSI.Images != nil {
			pin.Images = &HetznerCSIImages{
				Driver:              f.HetznerCSI.Images.Driver.value,
				Attacher:            f.HetznerCSI.Images.Attacher.value,
				Provisioner:         f.HetznerCSI.Images.Provisioner.value,
				Resizer:             f.HetznerCSI.Images.Resizer.value,
				NodeDriverRegistrar: f.HetznerCSI.Images.NodeDriverRegistrar.value,
				LivenessProbe:       f.HetznerCSI.Images.LivenessProbe.value,
			}
		}
		out.HetznerCSI = pin
	}
	return out, nil
}

func parseStateComponents(f *stateComponentsFile) (StateComponents, error) {
	if f == nil {
		return StateComponents{}, nil
	}
	var out StateComponents
	if f.Console != nil {
		if f.Console.Channel.set && f.Console.Channel.value == "" {
			return StateComponents{}, errors.New("components: console: channel: must not be empty")
		}
		out.Console = &ConsoleState{
			Version: f.Console.Version.value,
			Image:   f.Console.Image.value,
			Channel: f.Console.Channel.value,
		}
	}
	if f.Zot != nil {
		out.Zot = &ZotState{
			Version: f.Zot.Version.value,
			SHA256:  decodeStrictStringMap(f.Zot.SHA256),
		}
	}
	if f.CertManager != nil {
		cm := &CertManagerState{
			Version: f.CertManager.Version.value,
			Chart:   f.CertManager.Chart.value,
		}
		if f.CertManager.Images != nil {
			cm.Images = CertManagerImages{
				Controller:      f.CertManager.Images.Controller.value,
				Webhook:         f.CertManager.Images.Webhook.value,
				CAInjector:      f.CertManager.Images.CAInjector.value,
				ACMESolver:      f.CertManager.Images.ACMESolver.value,
				StartupAPICheck: f.CertManager.Images.StartupAPICheck.value,
			}
		}
		out.CertManager = cm
	}
	if f.MetricsServer != nil {
		out.MetricsServer = &MetricsServerState{
			Version: f.MetricsServer.Version.value,
			Image:   f.MetricsServer.Image.value,
		}
	}
	if f.HetznerCSI != nil {
		hc := &HetznerCSIState{
			Version: f.HetznerCSI.Version.value,
		}
		if f.HetznerCSI.Images != nil {
			hc.Images = HetznerCSIImages{
				Driver:              f.HetznerCSI.Images.Driver.value,
				Attacher:            f.HetznerCSI.Images.Attacher.value,
				Provisioner:         f.HetznerCSI.Images.Provisioner.value,
				Resizer:             f.HetznerCSI.Images.Resizer.value,
				NodeDriverRegistrar: f.HetznerCSI.Images.NodeDriverRegistrar.value,
				LivenessProbe:       f.HetznerCSI.Images.LivenessProbe.value,
			}
		}
		out.HetznerCSI = hc
	}
	return out, nil
}

func sha256MapNode(sums map[string]string) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, arch := range slices.Sorted(maps.Keys(sums)) {
		mapAppend(m, arch, stringNode(sums[arch]))
	}
	return m
}

func certManagerImagesNode(imgs CertManagerImages) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(m, "controller", stringNode(imgs.Controller))
	mapAppend(m, "webhook", stringNode(imgs.Webhook))
	mapAppend(m, "cainjector", stringNode(imgs.CAInjector))
	mapAppend(m, "acmesolver", stringNode(imgs.ACMESolver))
	mapAppend(m, "startupapicheck", stringNode(imgs.StartupAPICheck))
	return m
}

func hetznerCSIImagesNode(imgs HetznerCSIImages) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(m, "driver", stringNode(imgs.Driver))
	mapAppend(m, "attacher", stringNode(imgs.Attacher))
	mapAppend(m, "provisioner", stringNode(imgs.Provisioner))
	mapAppend(m, "resizer", stringNode(imgs.Resizer))
	mapAppend(m, "node_driver_registrar", stringNode(imgs.NodeDriverRegistrar))
	mapAppend(m, "livenessprobe", stringNode(imgs.LivenessProbe))
	return m
}

func imageComponentPinNode(p *ImageComponentPin) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(m, "version", stringNode(p.Version))
	if p.Digest != "" {
		mapAppend(m, "digest", stringNode(p.Digest))
	}
	if p.Image != "" {
		mapAppend(m, "image", stringNode(p.Image))
	}
	return m
}

func clusterComponentsNode(c ClusterComponents) *yaml.Node {
	cm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if c.Console != nil {
		mapAppend(cm, "console", imageComponentPinNode(c.Console))
	}
	if c.Zot != nil {
		zm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(zm, "version", stringNode(c.Zot.Version))
		if len(c.Zot.SHA256) > 0 {
			mapAppend(zm, "sha256", sha256MapNode(c.Zot.SHA256))
		}
		mapAppend(cm, "zot", zm)
	}
	if c.CertManager != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.CertManager.Version))
		if c.CertManager.Chart != "" {
			mapAppend(m, "chart", stringNode(c.CertManager.Chart))
		}
		if c.CertManager.Images != nil && !c.CertManager.Images.IsZero() {
			mapAppend(m, "images", certManagerImagesNode(*c.CertManager.Images))
		}
		mapAppend(cm, "cert_manager", m)
	}
	if c.MetricsServer != nil {
		mapAppend(cm, "metrics_server", imageComponentPinNode(c.MetricsServer))
	}
	if c.HetznerCSI != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.HetznerCSI.Version))
		if c.HetznerCSI.Images != nil && !c.HetznerCSI.Images.IsZero() {
			mapAppend(m, "images", hetznerCSIImagesNode(*c.HetznerCSI.Images))
		}
		mapAppend(cm, "hetzner_csi", m)
	}
	return cm
}

func stateComponentsNode(c StateComponents) *yaml.Node {
	cm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if c.Console != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.Console.Version))
		mapAppend(m, "image", stringNode(c.Console.Image))
		if c.Console.Channel != "" {
			mapAppend(m, "channel", stringNode(c.Console.Channel))
		}
		mapAppend(cm, "console", m)
	}
	if c.Zot != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.Zot.Version))
		mapAppend(m, "sha256", sha256MapNode(c.Zot.SHA256))
		mapAppend(cm, "zot", m)
	}
	if c.CertManager != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.CertManager.Version))
		mapAppend(m, "chart", stringNode(c.CertManager.Chart))
		mapAppend(m, "images", certManagerImagesNode(c.CertManager.Images))
		mapAppend(cm, "cert_manager", m)
	}
	if c.MetricsServer != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.MetricsServer.Version))
		mapAppend(m, "image", stringNode(c.MetricsServer.Image))
		mapAppend(cm, "metrics_server", m)
	}
	if c.HetznerCSI != nil {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "version", stringNode(c.HetznerCSI.Version))
		mapAppend(m, "images", hetznerCSIImagesNode(c.HetznerCSI.Images))
		mapAppend(cm, "hetzner_csi", m)
	}
	return cm
}
