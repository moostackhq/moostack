package model

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

type AppSource string

const (
	AppSourceCLI     AppSource = "cli"
	AppSourceConsole AppSource = "console"
)

func (s AppSource) Valid() bool {
	return s == AppSourceCLI || s == AppSourceConsole
}

type RegistryAuth struct {
	Server   string `json:"server" yaml:"server"`
	Username string `json:"username" yaml:"username"`
	Password string `json:"-" yaml:"-"`
}

func (a RegistryAuth) String() string {
	pw := "<none>"
	if a.Password != "" {
		pw = "<redacted>"
	}
	return fmt.Sprintf("{Server:%s Username:%s Password:%s}", a.Server, a.Username, pw)
}

func (a RegistryAuth) GoString() string {
	pw := "<none>"
	if a.Password != "" {
		pw = "<redacted>"
	}
	return fmt.Sprintf("model.RegistryAuth{Server:%q, Username:%q, Password:%s}", a.Server, a.Username, pw)
}

func (a RegistryAuth) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("server", a.Server),
		slog.String("username", a.Username),
		slog.Bool("has_password", a.Password != ""),
	)
}

func (a RegistryAuth) Validate() error {
	if strings.TrimSpace(a.Server) == "" {
		return errors.New("registry server is required")
	}
	if len(a.Server) > 253 || strings.ContainsAny(a.Server, " \t\r\n/@?#\\") || strings.Contains(a.Server, "://") || strings.ContainsFunc(a.Server, unicode.IsControl) {
		return fmt.Errorf("registry server %q must be a host[:port] without scheme, path, or userinfo", a.Server)
	}
	if strings.TrimSpace(a.Username) == "" {
		return fmt.Errorf("registry %q: username is required", a.Server)
	}
	if strings.ContainsAny(a.Username, "\r\n\x00:") || strings.ContainsFunc(a.Username, unicode.IsControl) {
		return fmt.Errorf("registry %q: username contains invalid characters", a.Server)
	}
	if a.Password == "" {
		return fmt.Errorf("registry %q: password is required", a.Server)
	}
	if strings.ContainsAny(a.Password, "\r\n\x00") {
		return fmt.Errorf("registry %q: password contains invalid characters", a.Server)
	}
	return nil
}

// ServerRegistryTLS carries the control-plane registry address and client TLS
// material mounted into the Moostack server.
type ServerRegistryTLS struct {
	Address   string `json:"-" yaml:"-"`
	CACert    []byte `json:"-" yaml:"-"`
	AdminCert []byte `json:"-" yaml:"-"`
	AdminKey  []byte `json:"-" yaml:"-"`
	NodeCert  []byte `json:"-" yaml:"-"`
	NodeKey   []byte `json:"-" yaml:"-"`
}

func (r *ServerRegistryTLS) Validate() error {
	if r == nil {
		return errors.New("server registry TLS credentials are nil")
	}
	if strings.TrimSpace(r.Address) == "" || strings.ContainsFunc(r.Address, unicode.IsControl) {
		return errors.New("server registry address is required")
	}
	host, portStr, err := net.SplitHostPort(r.Address)
	if err != nil || strings.TrimSpace(host) == "" {
		return fmt.Errorf("server registry address %q must be host:port", r.Address)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("server registry address %q has invalid port", r.Address)
	}
	admin := RegistryTLS{CACert: r.CACert, ClientCert: r.AdminCert, ClientKey: r.AdminKey}
	if err := admin.ValidateRole("admin"); err != nil {
		return fmt.Errorf("admin %w", err)
	}
	node := RegistryTLS{CACert: r.CACert, ClientCert: r.NodeCert, ClientKey: r.NodeKey}
	if err := node.ValidateRole("node"); err != nil {
		return fmt.Errorf("node %w", err)
	}
	return nil
}

func (r *ServerRegistryTLS) Clone() *ServerRegistryTLS {
	if r == nil {
		return nil
	}
	return &ServerRegistryTLS{
		Address:   r.Address,
		CACert:    bytes.Clone(r.CACert),
		AdminCert: bytes.Clone(r.AdminCert),
		AdminKey:  bytes.Clone(r.AdminKey),
		NodeCert:  bytes.Clone(r.NodeCert),
		NodeKey:   bytes.Clone(r.NodeKey),
	}
}

func (r ServerRegistryTLS) String() string {
	return fmt.Sprintf("{Address:%s CACert:%dB AdminCert:%dB AdminKey:%s NodeCert:%dB NodeKey:%s}",
		r.Address, len(r.CACert), len(r.AdminCert), redactedKey(r.AdminKey), len(r.NodeCert), redactedKey(r.NodeKey))
}

func (r ServerRegistryTLS) GoString() string {
	return fmt.Sprintf("model.ServerRegistryTLS{Address:%q, CACert:<%dB>, AdminCert:<%dB>, AdminKey:%s, NodeCert:<%dB>, NodeKey:%s}",
		r.Address, len(r.CACert), len(r.AdminCert), redactedKey(r.AdminKey), len(r.NodeCert), redactedKey(r.NodeKey))
}

func (r *ServerRegistryTLS) LogValue() slog.Value {
	if r == nil {
		return slog.Value{}
	}
	return slog.GroupValue(
		slog.String("address", r.Address),
		slog.Int("ca_cert_bytes", len(r.CACert)),
		slog.Int("admin_cert_bytes", len(r.AdminCert)),
		slog.Bool("has_admin_key", len(r.AdminKey) > 0),
		slog.Int("node_cert_bytes", len(r.NodeCert)),
		slog.Bool("has_node_key", len(r.NodeKey) > 0),
	)
}

type PullCredentialSpec struct {
	Server         string `json:"server"`
	Username       string `json:"username"`
	PasswordSecret string `json:"password_secret"`
}

type CommandSpec struct {
	Entrypoint []string `json:"entrypoint,omitempty"`
	Command    []string `json:"command,omitempty"`
	User       string   `json:"user,omitempty"`
}

type ContainerSpec struct {
	Name        string            `json:"name"`
	Image       string            `json:"image"`
	Entrypoint  []string          `json:"entrypoint,omitempty"`
	Command     []string          `json:"command,omitempty"`
	User        string            `json:"user,omitempty"`
	Port        int               `json:"port,omitempty"`
	Replicas    int               `json:"replicas"`
	Env         map[string]string `json:"env,omitempty"`
	Volumes     []Volume          `json:"volumes,omitempty"`
	PreStart    *CommandSpec      `json:"pre_start,omitempty"`
	Healthcheck *Healthcheck      `json:"healthcheck,omitempty"`
	Strategy    DeployStrategy    `json:"strategy,omitempty"`
	StopDelay   int               `json:"stop_delay,omitempty"`
}

type CronSpec struct {
	Name       string            `json:"name"`
	Image      string            `json:"image"`
	Schedule   string            `json:"schedule"`
	Entrypoint []string          `json:"entrypoint,omitempty"`
	Command    []string          `json:"command,omitempty"`
	User       string            `json:"user,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Volumes    []Volume          `json:"volumes,omitempty"`
}

// AppSpec holds an app's canonical desired intent persisted in the state store.
// Env values hold template references such as ${secrets.<KEY>}.
type AppSpec struct {
	Project         string               `json:"project"`
	Environment     string               `json:"environment"`
	Name            string               `json:"name"`
	Containers      []ContainerSpec      `json:"containers,omitempty"`
	Cron            []CronSpec           `json:"cron,omitempty"`
	Routes          []Route              `json:"routes,omitempty"`
	VolumeSpecs     []VolumeSpec         `json:"volumes,omitempty"`
	Secrets         map[string]string    `json:"secrets,omitempty"`
	PullCredentials []PullCredentialSpec `json:"pull_credentials,omitempty"`
	Git             *GitSourceSpec       `json:"git,omitempty"`
}

func (s AppSpec) Ref() AppRef {
	return AppRef{Project: s.Project, Environment: s.Environment, Name: s.Name}
}

func cloneNonEmptyStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	return slices.Clone(in)
}

// Normalize returns a deterministic copy of s with slices sorted by name and empty collections set to nil.
func (s AppSpec) Normalize() AppSpec {
	out := AppSpec{
		Project:     s.Project,
		Environment: s.Environment,
		Name:        s.Name,
	}
	if len(s.Containers) > 0 {
		out.Containers = make([]ContainerSpec, len(s.Containers))
		for i, c := range s.Containers {
			cc := c
			cc.Entrypoint = cloneNonEmptyStrings(c.Entrypoint)
			cc.Command = cloneNonEmptyStrings(c.Command)
			if len(c.Env) > 0 {
				cc.Env = make(map[string]string, len(c.Env))
				for k, v := range c.Env {
					cc.Env[k] = v
				}
			} else {
				cc.Env = nil
			}
			if len(c.Volumes) > 0 {
				cc.Volumes = slices.Clone(c.Volumes)
				slices.SortFunc(cc.Volumes, func(a, b Volume) int {
					return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Path, b.Path))
				})
			} else {
				cc.Volumes = nil
			}
			if c.PreStart != nil {
				ps := *c.PreStart
				ps.Entrypoint = cloneNonEmptyStrings(c.PreStart.Entrypoint)
				ps.Command = cloneNonEmptyStrings(c.PreStart.Command)
				cc.PreStart = &ps
			}
			if c.Healthcheck != nil {
				hc := *c.Healthcheck
				hc.Command = cloneNonEmptyStrings(c.Healthcheck.Command)
				cc.Healthcheck = &hc
			}
			out.Containers[i] = cc
		}
		slices.SortFunc(out.Containers, func(a, b ContainerSpec) int {
			return cmp.Compare(a.Name, b.Name)
		})
	}
	if len(s.Cron) > 0 {
		out.Cron = make([]CronSpec, len(s.Cron))
		for i, cr := range s.Cron {
			cc := cr
			cc.Entrypoint = cloneNonEmptyStrings(cr.Entrypoint)
			cc.Command = cloneNonEmptyStrings(cr.Command)
			if len(cr.Env) > 0 {
				cc.Env = make(map[string]string, len(cr.Env))
				for k, v := range cr.Env {
					cc.Env[k] = v
				}
			} else {
				cc.Env = nil
			}
			if len(cr.Volumes) > 0 {
				cc.Volumes = slices.Clone(cr.Volumes)
				slices.SortFunc(cc.Volumes, func(a, b Volume) int {
					return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Path, b.Path))
				})
			} else {
				cc.Volumes = nil
			}
			out.Cron[i] = cc
		}
		slices.SortFunc(out.Cron, func(a, b CronSpec) int {
			return cmp.Compare(a.Name, b.Name)
		})
	}
	if len(s.Routes) > 0 {
		out.Routes = make([]Route, len(s.Routes))
		for i, r := range s.Routes {
			rr := r
			if len(r.Paths) > 0 {
				rr.Paths = slices.Clone(r.Paths)
				slices.SortFunc(rr.Paths, func(a, b RoutePath) int {
					return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.Container, b.Container))
				})
			} else {
				rr.Paths = nil
			}
			out.Routes[i] = rr
		}
		slices.SortFunc(out.Routes, func(a, b Route) int {
			return cmp.Compare(a.Name, b.Name)
		})
	}
	if len(s.VolumeSpecs) > 0 {
		out.VolumeSpecs = slices.Clone(s.VolumeSpecs)
		slices.SortFunc(out.VolumeSpecs, func(a, b VolumeSpec) int {
			return cmp.Compare(a.Name, b.Name)
		})
	}
	if len(s.Secrets) > 0 {
		out.Secrets = make(map[string]string, len(s.Secrets))
		for k, v := range s.Secrets {
			out.Secrets[k] = v
		}
	}
	if len(s.PullCredentials) > 0 {
		out.PullCredentials = slices.Clone(s.PullCredentials)
		slices.SortFunc(out.PullCredentials, func(a, b PullCredentialSpec) int {
			return cmp.Or(cmp.Compare(a.Server, b.Server), cmp.Compare(a.Username, b.Username))
		})
	}
	if s.Git != nil {
		out.Git = s.Git.Clone()
	}
	return out
}

// SecretValueHash returns the lowercase hex SHA-256 hash of a secret value.
func SecretValueHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
