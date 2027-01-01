package model

import (
	"bytes"
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"strings"
	"time"
)

type EnvironmentRef struct {
	Project, Name string
}

func (r EnvironmentRef) String() string { return r.Project + "/" + r.Name }

func (r EnvironmentRef) Compare(other EnvironmentRef) int {
	return cmp.Or(cmp.Compare(r.Project, other.Project), cmp.Compare(r.Name, other.Name))
}

type AppRef struct {
	Project, Environment, Name string
}

func (r AppRef) String() string { return r.Project + "/" + r.Environment + "/" + r.Name }

func (r AppRef) Compare(other AppRef) int {
	return cmp.Or(cmp.Compare(r.Project, other.Project), cmp.Compare(r.Environment, other.Environment), cmp.Compare(r.Name, other.Name))
}

type App struct {
	Project             string
	Environment         string
	Name                string
	Containers          []Container
	Cron                []Cron
	Routes              []Route
	Domain              string
	VolumeSpecs         []VolumeSpec
	RegistryCredentials []RegistryAuth
}

type VolumeSpec struct {
	Name      string
	Storage   string
	SizeBytes int64
	SizeRaw   string
}

func (a App) Ref() AppRef { return AppRef{a.Project, a.Environment, a.Name} }

func (a App) Volumes() []string {
	var vols []string
	add := func(vs []Volume) {
		for _, v := range vs {
			if v.Name != "" && !slices.Contains(vols, v.Name) {
				vols = append(vols, v.Name)
			}
		}
	}
	for _, c := range a.Containers {
		add(c.Volumes)
	}
	for _, j := range a.Cron {
		add(j.Volumes)
	}
	slices.Sort(vols)
	return vols
}

func DefaultHostLabel(app, route string) string { return app + "-" + route }

func (a App) RouteHost(r Route) string {
	if r.DefaultHost {
		if a.Domain == "" {
			return ""
		}
		return DefaultHostLabel(a.Name, r.Name) + "." + a.Domain
	}
	return r.Host
}

func (a App) Hosts() []string {
	if len(a.Routes) == 0 {
		return nil
	}
	routes := slices.Clone(a.Routes)
	slices.SortFunc(routes, func(x, y Route) int { return cmp.Compare(x.Name, y.Name) })
	var hosts []string
	for _, r := range routes {
		if host := a.RouteHost(r); host != "" {
			hosts = append(hosts, host)
		}
	}
	return hosts
}

func (a App) DefaultHealthcheckHost(container string) string {
	var bestName, bestHost string
	for _, r := range a.Routes {
		if r.DefaultHost || r.Host == "" {
			continue
		}
		if !slices.ContainsFunc(r.Paths, func(p RoutePath) bool { return p.Container == container }) {
			continue
		}
		if bestHost == "" || r.Name < bestName {
			bestName, bestHost = r.Name, r.Host
		}
	}
	return bestHost
}

type Route struct {
	Name        string
	Host        string
	DefaultHost bool
	Paths       []RoutePath
}

type RoutePath struct {
	Path      string
	Container string
}

type DeployStrategy int

const (
	StrategyDefault DeployStrategy = iota
	StrategyRolling
	StrategyRecreate
)

type Container struct {
	Name        string
	Image       string
	Entrypoint  []string
	Command     []string
	User        *User
	Port        int
	Replicas    int
	Env         map[string]Value
	Volumes     []Volume
	PreStart    *Command
	Healthcheck *Healthcheck
	Strategy    DeployStrategy
	StopDelay   int
}

func (c Container) Recreate() bool {
	switch c.Strategy {
	case StrategyRecreate:
		return true
	case StrategyRolling:
		return false
	default:
		return len(c.Volumes) > 0
	}
}

type Volume struct {
	Name, Path string
}

type Command struct {
	Entrypoint []string
	Command    []string
	User       *User
}

type User struct {
	ID    int64
	Group *int64
}

func (u *User) Clone() *User {
	if u == nil {
		return nil
	}
	cp := *u
	if u.Group != nil {
		g := *u.Group
		cp.Group = &g
	}
	return &cp
}

type Cron struct {
	Name       string
	Image      string
	Schedule   string
	Entrypoint []string
	Command    []string
	User       *User
	Env        map[string]Value
	Volumes    []Volume
}

type Healthcheck struct {
	Path    string
	Host    string
	Command []string
}

type Value struct {
	Value  string
	Secret bool
}

type AppState struct {
	Project     string
	Environment string
	Name        string
	Ready, Want int
	Containers  []string
	Cron        []string
	Volumes     []string
	VolumeSpecs []VolumeSpec
	Images      []string
	Hosts       []string
	DeployID    string `json:"deploy_id,omitempty"`
}

func (s AppState) Ref() AppRef { return AppRef{s.Project, s.Environment, s.Name} }

type Running struct {
	Project, Environment            string
	App, Instance, Container, Image string
	ID                              string
	Started                         time.Time
}

func (r Running) Ref() AppRef { return AppRef{r.Project, r.Environment, r.App} }

type RegistryTLS struct {
	CACert     []byte `json:"-" yaml:"-"`
	ClientCert []byte `json:"-" yaml:"-"`
	ClientKey  []byte `json:"-" yaml:"-"`
}

func (r *RegistryTLS) Valid() bool {
	return r.Validate() == nil
}

func (r *RegistryTLS) Validate() error {
	if r == nil || len(r.CACert) == 0 || len(r.ClientCert) == 0 || len(r.ClientKey) == 0 {
		return errors.New("registry TLS credentials are incomplete")
	}
	roots := x509.NewCertPool()
	rest := bytes.TrimSpace(r.CACert)
	count := 0
	for len(rest) > 0 {
		block, next := pem.Decode(rest)
		if block == nil || block.Type != "CERTIFICATE" {
			return errors.New("registry CA certificate isn't valid PEM")
		}
		ca, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !ca.IsCA {
			return errors.New("registry CA certificate isn't a valid CA")
		}
		roots.AddCert(ca)
		count++
		rest = bytes.TrimSpace(next)
	}
	if count == 0 {
		return errors.New("registry CA certificate isn't valid PEM")
	}
	cert, err := tls.X509KeyPair(r.ClientCert, r.ClientKey)
	if err != nil {
		return errors.New("registry client certificate and key aren't a valid pair")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return errors.New("registry client certificate isn't valid X.509")
	}
	if leaf.IsCA {
		return errors.New("registry client certificate must not be a CA")
	}
	var intermediates *x509.CertPool
	if len(cert.Certificate) > 1 {
		intermediates = x509.NewCertPool()
		for _, der := range cert.Certificate[1:] {
			ic, err := x509.ParseCertificate(der)
			if err != nil {
				return errors.New("registry client intermediate certificate isn't valid X.509")
			}
			intermediates.AddCert(ic)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return errors.New("registry client certificate isn't valid for client auth under the registry CA")
	}
	return nil
}

func (r *RegistryTLS) ValidateRole(role string) error {
	if err := r.Validate(); err != nil {
		return err
	}
	cert, err := tls.X509KeyPair(r.ClientCert, r.ClientKey)
	if err != nil {
		return errors.New("registry client certificate and key don't match")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return errors.New("registry client certificate isn't valid X.509")
	}
	if leaf.Subject.CommonName != role {
		return fmt.Errorf("registry client certificate has role %q, want %q", leaf.Subject.CommonName, role)
	}
	return nil
}

func (r *RegistryTLS) Clone() *RegistryTLS {
	if r == nil {
		return nil
	}
	return &RegistryTLS{
		CACert:     bytes.Clone(r.CACert),
		ClientCert: bytes.Clone(r.ClientCert),
		ClientKey:  bytes.Clone(r.ClientKey),
	}
}

func redactedKey(b []byte) string {
	if len(b) == 0 {
		return "<none>"
	}
	return "<redacted>"
}

func (r RegistryTLS) String() string {
	return fmt.Sprintf("{CACert:%dB ClientCert:%dB ClientKey:%s}", len(r.CACert), len(r.ClientCert), redactedKey(r.ClientKey))
}

func (r RegistryTLS) GoString() string {
	return fmt.Sprintf("model.RegistryTLS{CACert:<%dB>, ClientCert:<%dB>, ClientKey:%s}", len(r.CACert), len(r.ClientCert), redactedKey(r.ClientKey))
}

func (r *RegistryTLS) LogValue() slog.Value {
	if r == nil {
		return slog.Value{}
	}
	return slog.GroupValue(
		slog.Int("ca_cert_bytes", len(r.CACert)),
		slog.Int("client_cert_bytes", len(r.ClientCert)),
		slog.Bool("has_client_key", len(r.ClientKey) > 0),
	)
}

type Node struct {
	Name           string
	ControlPlane   bool
	PrivateAddress netip.Addr
	Interface      string
	PublicAddress  netip.Addr
	Architecture   string
	MemoryMiB      int
	GOGC           string
	GOMEMLIMIT     string
	RegistryTLS    *RegistryTLS `json:"-" yaml:"-"`
}

type JoinToken struct {
	ID        string
	Token     string `json:"-" yaml:"-"`
	ExpiresAt time.Time
}

func (t JoinToken) String() string {
	return fmt.Sprintf("{ID:%s Token:%s ExpiresAt:%s}", t.ID, redactedSecret(t.Token), t.ExpiresAt.UTC().Format(time.RFC3339))
}

func (t JoinToken) GoString() string {
	return fmt.Sprintf("model.JoinToken{ID:%q, Token:%s, ExpiresAt:%s}", t.ID, redactedSecret(t.Token), t.ExpiresAt.UTC().Format(time.RFC3339))
}

func (t JoinToken) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("id", t.ID),
		slog.Bool("has_token", t.Token != ""),
		slog.Time("expires_at", t.ExpiresAt),
	)
}

type JoinBundle struct {
	EngineVersion string
	ControlPlane  netip.Addr
	Token         string       `json:"-" yaml:"-"`
	Registry      string
	RegistryPort  uint16
	RegistryTLS   *RegistryTLS `json:"-" yaml:"-"`
}

func (b JoinBundle) String() string {
	return fmt.Sprintf("{EngineVersion:%s ControlPlane:%s Token:%s Registry:%s:%d RegistryTLS:%v}",
		b.EngineVersion, b.ControlPlane, redactedSecret(b.Token), b.Registry, b.RegistryPort, b.RegistryTLS)
}

func (b JoinBundle) GoString() string {
	return fmt.Sprintf("model.JoinBundle{EngineVersion:%q, ControlPlane:%q, Token:%s, Registry:%q, RegistryPort:%d, RegistryTLS:%#v}",
		b.EngineVersion, b.ControlPlane, redactedSecret(b.Token), b.Registry, b.RegistryPort, b.RegistryTLS)
}

func (b JoinBundle) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("engine_version", b.EngineVersion),
		slog.String("control_plane", b.ControlPlane.String()),
		slog.Bool("has_token", b.Token != ""),
		slog.String("registry", b.Registry),
		slog.Int("registry_port", int(b.RegistryPort)),
		slog.Any("registry_tls", b.RegistryTLS),
	)
}

func redactedSecret(s string) string {
	if s == "" {
		return "<none>"
	}
	return "<redacted>"
}

type NodeFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
	Mode    uint32 `json:"mode"`
}

func (f NodeFile) String() string {
	return fmt.Sprintf("{Path:%s Mode:%#o Content:%s}", f.Path, f.Mode, redactedSecret(f.Content))
}

func (f NodeFile) GoString() string {
	return fmt.Sprintf("model.NodeFile{Path:%q, Mode:%#o, Content:%s}", f.Path, f.Mode, redactedSecret(f.Content))
}

func (f NodeFile) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("path", f.Path),
		slog.Uint64("mode", uint64(f.Mode)),
		slog.Int("content_bytes", len(f.Content)),
	)
}

type WorkerJoinPayload struct {
	Files           []NodeFile `json:"files"`
	InstallScript   string     `json:"install_script"`
	StartScript     string     `json:"start_script"`
	UninstallScript string     `json:"uninstall_script"`
}

func (p WorkerJoinPayload) String() string {
	return fmt.Sprintf("{Files:%v InstallScript:%s StartScript:%s UninstallScript:%s}",
		p.Files, redactedSecret(p.InstallScript), redactedSecret(p.StartScript), redactedSecret(p.UninstallScript))
}

func (p WorkerJoinPayload) GoString() string {
	return fmt.Sprintf("model.WorkerJoinPayload{Files:%#v, InstallScript:%s, StartScript:%s, UninstallScript:%s}",
		p.Files, redactedSecret(p.InstallScript), redactedSecret(p.StartScript), redactedSecret(p.UninstallScript))
}

func (p WorkerJoinPayload) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("files", len(p.Files)),
		slog.Int("install_script_bytes", len(p.InstallScript)),
		slog.Int("start_script_bytes", len(p.StartScript)),
		slog.Int("uninstall_script_bytes", len(p.UninstallScript)),
	)
}

type WorkerJoinScriptConfig struct {
	EngineVersion  string
	ControlPlane   netip.Addr
	NodeName       string
	PrivateAddress netip.Addr
	ServerURL      string
	ConnectTo      string
	ServerCACert   string
	JoinID         string
	JoinSecret     string `json:"-" yaml:"-"`
}

func (c WorkerJoinScriptConfig) String() string {
	return fmt.Sprintf("{EngineVersion:%s ControlPlane:%s NodeName:%s PrivateAddress:%s ServerURL:%s ConnectTo:%s JoinID:%s JoinSecret:%s}",
		c.EngineVersion, c.ControlPlane, c.NodeName, c.PrivateAddress, c.ServerURL, c.ConnectTo, c.JoinID, redactedSecret(c.JoinSecret))
}

func (c WorkerJoinScriptConfig) GoString() string {
	return fmt.Sprintf("model.WorkerJoinScriptConfig{EngineVersion:%q, ControlPlane:%q, NodeName:%q, PrivateAddress:%q, ServerURL:%q, ConnectTo:%q, JoinID:%q, JoinSecret:%s}",
		c.EngineVersion, c.ControlPlane, c.NodeName, c.PrivateAddress, c.ServerURL, c.ConnectTo, c.JoinID, redactedSecret(c.JoinSecret))
}

func (c WorkerJoinScriptConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("engine_version", c.EngineVersion),
		slog.String("control_plane", c.ControlPlane.String()),
		slog.String("node_name", c.NodeName),
		slog.String("private_address", c.PrivateAddress.String()),
		slog.String("server_url", c.ServerURL),
		slog.String("connect_to", c.ConnectTo),
		slog.String("join_id", c.JoinID),
		slog.Bool("has_join_secret", c.JoinSecret != ""),
	)
}

type NodeReadiness int

const (
	NodeReadinessUnknown NodeReadiness = iota
	NodeReady
	NodeNotReady
)

type NodeState struct {
	Name, Address, PublicAddress, Architecture, Version string
	MemoryMiB                                           int
	ControlPlane                                        bool
	Readiness                                           NodeReadiness
	Cordoned                                            bool
}

type ClusterFeatures struct {
	MetricsServer        bool
	MetricsServerVersion string
}

type ConsoleSpec struct {
	Version  string
	Image    string
	Registry *ServerRegistryTLS `json:"-" yaml:"-"`
}

type ComponentState struct {
	Version string
	Image   string
}

type ACMEConfig struct {
	Email  string
	Server string
	CA     string
}

type ClusterState struct {
	Features                ClusterFeatures
	ACME                    ACMEConfig
	Domain                  string
	Console                 ComponentState
	Storage                 []StorageProviderState
	AppExecAccessIncomplete bool
}

type ProjectGroup struct {
	Name         string
	Environments []EnvironmentGroup
}

type EnvironmentGroup struct {
	Name string
	Apps []AppState
}

func GroupProjects(envs []EnvironmentRef, apps []AppState) []ProjectGroup {
	byEnv := map[EnvironmentRef][]AppState{}
	for _, e := range envs {
		if e.Project == "" || e.Name == "" {
			continue
		}
		if _, ok := byEnv[e]; !ok {
			byEnv[e] = nil
		}
	}
	for _, a := range apps {
		if a.Project == "" || a.Environment == "" || a.Name == "" {
			continue
		}
		ref := EnvironmentRef{Project: a.Project, Name: a.Environment}
		byEnv[ref] = append(byEnv[ref], a)
	}
	if len(byEnv) == 0 {
		return nil
	}
	refs := make([]EnvironmentRef, 0, len(byEnv))
	for ref := range byEnv {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, EnvironmentRef.Compare)

	var projects []ProjectGroup
	for _, ref := range refs {
		envApps := byEnv[ref]
		slices.SortStableFunc(envApps, func(a, b AppState) int { return cmp.Compare(a.Name, b.Name) })
		if len(projects) == 0 || projects[len(projects)-1].Name != ref.Project {
			projects = append(projects, ProjectGroup{Name: ref.Project})
		}
		last := &projects[len(projects)-1]
		last.Environments = append(last.Environments, EnvironmentGroup{
			Name: ref.Name,
			Apps: envApps,
		})
	}
	return projects
}

const shortDigest = 12

func ShortImage(image string) string {
	name, digest, ok := strings.Cut(image, "@")
	if !ok {
		return image
	}
	algorithm, hex, ok := strings.Cut(digest, ":")
	if !ok {
		return image
	}
	runes := []rune(hex)
	if len(runes) <= shortDigest {
		return image
	}
	return name + "@" + algorithm + ":" + string(runes[:shortDigest])
}
