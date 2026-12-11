package model

import (
	"cmp"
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
	Secrets     map[string]string
	Domain      string
}

func (a App) Ref() AppRef { return AppRef{a.Project, a.Environment, a.Name} }

func (a App) Volumes() []string {
	var vols []string
	for _, c := range a.Containers {
		for _, v := range c.Volumes {
			if v.Name != "" && !slices.Contains(vols, v.Name) {
				vols = append(vols, v.Name)
			}
		}
	}
	slices.Sort(vols)
	return vols
}

func DefaultHostLabel(app, container string) string { return app + "-" + container }

func (a App) Hosts(c Container) []string {
	var hosts []string
	for _, host := range c.Hosts {
		if host != "" {
			hosts = append(hosts, host)
		}
	}
	if host := a.DefaultHost(c); host != "" {
		hosts = append(hosts, host)
	}
	return hosts
}

func (a App) DefaultHost(c Container) string {
	if !c.DefaultHost || a.Domain == "" {
		return ""
	}
	return DefaultHostLabel(a.Name, c.Name) + "." + a.Domain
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
	Hosts       []string
	DefaultHost bool
	Replicas    int
	Env         map[string]Value
	Volumes     []Volume
	PreStart    *Command
	Cron        []Cron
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

type Cron struct {
	Name     string
	Schedule string
	Command
}

type Healthcheck struct {
	Path    string
	Host    string
	Command []string
}

type Value struct {
	Value  string
	Secret string
}

type AppState struct {
	Project     string
	Environment string
	Name        string
	Ready, Want int
	Containers  []string
	Volumes     []string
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
