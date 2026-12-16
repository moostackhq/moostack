package model

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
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
	Project     string
	Environment string
	Name        string
	Containers  []Container
	Cron        []Cron
	Routes      []Route
	Domain      string
	VolumeSpecs []VolumeSpec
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
}

func (s AppState) Ref() AppRef { return AppRef{s.Project, s.Environment, s.Name} }

type Running struct {
	Project, Environment            string
	App, Instance, Container, Image string
	ID                              string
	Started                         time.Time
}

func (r Running) Ref() AppRef { return AppRef{r.Project, r.Environment, r.App} }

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
}

type NodeReadiness int

const (
	NodeReadinessUnknown NodeReadiness = iota
	NodeReady
	NodeNotReady
)

type NodeState struct {
	Name, Address, Architecture, Version string
	MemoryMiB                            int
	ControlPlane                         bool
	Readiness                            NodeReadiness
	Cordoned                             bool
}

type ClusterFeatures struct {
	MetricsServer bool
}

type ACMEConfig struct {
	Email  string
	Server string
	CA     string
}

type StorageBackend struct {
	Name        string
	FS          string
	Endpoint    string
	CA          string
	SecretHash  string
	Credentials map[string]string `json:"-" yaml:"-"`
}

func (b StorageBackend) Clone() StorageBackend {
	b.Credentials = maps.Clone(b.Credentials)
	return b
}

func (b StorageBackend) String() string {
	creds := "<none>"
	if len(b.Credentials) > 0 {
		creds = "<redacted>"
	}
	return fmt.Sprintf("{Name:%s FS:%s Endpoint:%s CA:%t SecretHash:%s Credentials:%s}", b.Name, b.FS, b.Endpoint, b.CA != "", b.SecretHash, creds)
}

func (b StorageBackend) GoString() string {
	creds := "nil"
	switch {
	case len(b.Credentials) > 0:
		creds = "map[string]string{/* redacted */}"
	case b.Credentials != nil:
		creds = "map[string]string{}"
	}
	return fmt.Sprintf("model.StorageBackend{Name:%q, FS:%q, Endpoint:%q, CA:%q, SecretHash:%q, Credentials:%s}", b.Name, b.FS, b.Endpoint, b.CA, b.SecretHash, creds)
}

func (b StorageBackend) LogValue() slog.Value {
	attrs := []slog.Attr{
		slog.String("name", b.Name),
		slog.String("fs", b.FS),
		slog.String("endpoint", b.Endpoint),
		slog.Bool("has_ca", b.CA != ""),
		slog.String("secret_hash", b.SecretHash),
	}
	if len(b.Credentials) > 0 {
		attrs = append(attrs, slog.String("credentials", "<redacted>"))
	}
	return slog.GroupValue(attrs...)
}

// StorageSecretHash returns the 16-hex-character SHA-256 prefix of value.
func StorageSecretHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:8])
}

type StorageConfig struct {
	Default  string
	Backends []StorageBackend
}

type StorageState struct {
	Name       string
	FS         string
	Endpoint   string
	CA         string
	SecretHash string
	Ready      bool
	InUseBy    []string
}

type ClusterState struct {
	Features ClusterFeatures
	ACME     ACMEConfig
	Domain   string
	Storage  []StorageState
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
