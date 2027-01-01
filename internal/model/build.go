package model

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path"
	"regexp"
	"strings"
	"unicode"
)

type GitBuildMode string

const (
	GitBuildAppFile  GitBuildMode = "appfile"
	GitBuildFile     GitBuildMode = "file"
	GitBuildRailpack GitBuildMode = "railpack"
)

func (m GitBuildMode) Valid() bool {
	return m == GitBuildAppFile || m == GitBuildFile || m == GitBuildRailpack
}

type GitAuthKind string

const (
	GitAuthNone  GitAuthKind = ""
	GitAuthToken GitAuthKind = "token"
	GitAuthSSH   GitAuthKind = "ssh"
)

func (k GitAuthKind) Valid() bool {
	return k == GitAuthNone || k == GitAuthToken || k == GitAuthSSH
}

const GitCredentialSecretKey = "MOOSTACK_GIT_CREDENTIAL"

var (
	scpGitURLPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+@[A-Za-z0-9.-]+:[A-Za-z0-9._/@-]+$`)
	gitRefPattern    = regexp.MustCompile(`^[A-Za-z0-9._/+@-]+$`)
)

// GitSourceSpec records an app's Git repository source and build mode.
// Authentication credentials live in the app's secret store under AuthSecretKey.
type GitSourceSpec struct {
	URL           string       `json:"url"`
	Ref           string       `json:"ref,omitempty"`
	Subpath       string       `json:"subpath,omitempty"`
	Mode          GitBuildMode `json:"mode"`
	Environment   string       `json:"environment,omitempty"`
	BuildFile     string       `json:"build_file,omitempty"`
	AuthKind      GitAuthKind  `json:"auth_kind,omitempty"`
	AuthUsername  string       `json:"auth_username,omitempty"`
	AuthSecretKey string       `json:"auth_secret_key,omitempty"`
	KnownHosts    string       `json:"known_hosts,omitempty"`
	UseCache      *bool        `json:"use_cache,omitempty"`
}

func (g *GitSourceSpec) Clone() *GitSourceSpec {
	if g == nil {
		return nil
	}
	cp := *g
	if g.UseCache != nil {
		v := *g.UseCache
		cp.UseCache = &v
	}
	return &cp
}

func (g GitSourceSpec) CacheEnabled() bool {
	if g.UseCache == nil {
		return true
	}
	return *g.UseCache
}

func (g GitSourceSpec) IsSSHURL() bool {
	return strings.HasPrefix(g.URL, "ssh://") || scpGitURLPattern.MatchString(g.URL)
}

func (g GitSourceSpec) Validate() error {
	rawURL := strings.TrimSpace(g.URL)
	if rawURL == "" || rawURL != g.URL {
		return errors.New("git repository URL is required and must not have surrounding whitespace")
	}
	if len(rawURL) > 2048 || strings.HasPrefix(rawURL, "-") || strings.ContainsFunc(rawURL, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
		return errors.New("git repository URL contains invalid characters")
	}
	if strings.ContainsAny(rawURL, "\\'\"`$;|&<>") {
		return errors.New("git repository URL contains disallowed characters")
	}

	var isSSH bool
	switch {
	case strings.HasPrefix(rawURL, "https://") || strings.HasPrefix(rawURL, "http://"):
		u, err := url.Parse(rawURL)
		if err != nil || u.Host == "" {
			return fmt.Errorf("git repository URL %q is not a valid HTTP(S) URL", rawURL)
		}
		if u.User != nil {
			return errors.New("git repository URL must not embed credentials; configure authentication separately")
		}
	case strings.HasPrefix(rawURL, "ssh://"):
		u, err := url.Parse(rawURL)
		if err != nil || u.Host == "" {
			return fmt.Errorf("git repository URL %q is not a valid SSH URL", rawURL)
		}
		if strings.HasPrefix(u.Hostname(), "-") {
			return errors.New("git SSH hostname must not start with '-'")
		}
		if u.User != nil {
			if strings.HasPrefix(u.User.Username(), "-") {
				return errors.New("git SSH username must not start with '-'")
			}
			if _, hasPass := u.User.Password(); hasPass {
				return errors.New("git SSH URL must not embed a password")
			}
		}
		isSSH = true
	case scpGitURLPattern.MatchString(rawURL):
		if strings.Contains(rawURL, "..") {
			return errors.New("git SSH URL must not contain '..'")
		}
		isSSH = true
	default:
		return errors.New("git repository URL must use https://, http://, ssh://, or git@host:path format")
	}

	if !g.Mode.Valid() {
		return fmt.Errorf("git build mode %q must be appfile, file, or railpack", g.Mode)
	}
	if !g.AuthKind.Valid() {
		return fmt.Errorf("git auth kind %q must be empty, token, or ssh", g.AuthKind)
	}
	if g.AuthKind == GitAuthToken && isSSH {
		return errors.New("token authentication requires an https:// or http:// repository URL")
	}
	if g.AuthKind == GitAuthSSH && !isSSH {
		return errors.New("SSH key authentication requires an ssh:// or git@host:path repository URL")
	}
	if g.AuthUsername != "" {
		if err := validateGitUsername(g.AuthUsername); err != nil {
			return err
		}
	}
	if g.AuthSecretKey != "" {
		if err := CheckEnvName(g.AuthSecretKey); err != nil {
			return fmt.Errorf("git auth secret key: %w", err)
		}
	}
	if g.KnownHosts != "" {
		if !isSSH {
			return errors.New("git SSH known_hosts requires an ssh:// or git@host:path repository URL")
		}
		if len(g.KnownHosts) > 64<<10 {
			return errors.New("git SSH known_hosts exceeds 64 KiB limit")
		}
		if strings.ContainsAny(g.KnownHosts, "\x00\r") {
			return errors.New("git SSH known_hosts contains invalid characters")
		}
	}

	if g.Ref != "" {
		if len(g.Ref) > 256 || strings.HasPrefix(g.Ref, "-") || strings.HasPrefix(g.Ref, "/") || strings.HasSuffix(g.Ref, "/") || strings.Contains(g.Ref, "..") || strings.Contains(g.Ref, "//") || !gitRefPattern.MatchString(g.Ref) {
			return fmt.Errorf("git ref %q is invalid", g.Ref)
		}
	}
	if g.Subpath != "" {
		if err := validateRelativeRepoPath("subpath", g.Subpath); err != nil {
			return err
		}
	}
	if g.BuildFile != "" {
		if err := validateRelativeRepoPath("build file", g.BuildFile); err != nil {
			return err
		}
	}
	if g.Environment != "" {
		if err := CheckName(g.Environment); err != nil {
			return fmt.Errorf("git environment overlay: %w", err)
		}
	}
	return nil
}

func validateGitUsername(u string) error {
	if len(u) > 256 || strings.HasPrefix(u, "-") || strings.ContainsFunc(u, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) || strings.ContainsAny(u, ":/\\@'\"`$;|&<>") {
		return errors.New("git auth username contains invalid characters")
	}
	return nil
}

func validateRelativeRepoPath(label, p string) error {
	if len(p) > 512 || strings.HasPrefix(p, "-") || strings.HasPrefix(p, "/") || strings.ContainsAny(p, ",\\\x00\r\n'\"`$;|&<>") || strings.ContainsFunc(p, unicode.IsControl) {
		return fmt.Errorf("git %s %q contains invalid characters", label, p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return fmt.Errorf("git %s %q must stay within the repository", label, p)
		}
	}
	cleaned := path.Clean(p)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return fmt.Errorf("git %s %q must stay within the repository", label, p)
	}
	return nil
}

// GitCredentials carries ephemeral in-memory authentication material for cloning
// a private Git repository. Secrets are always redacted in string/log output.
type GitCredentials struct {
	Kind       GitAuthKind `json:"-"`
	Username   string      `json:"-"`
	Token      string      `json:"-"`
	SSHKey     string      `json:"-"`
	KnownHosts string      `json:"-"`
}

func (c GitCredentials) String() string {
	return fmt.Sprintf("{Kind:%s Username:%s HasToken:%t HasSSHKey:%t}", c.Kind, c.Username, c.Token != "", c.SSHKey != "")
}

func (c GitCredentials) GoString() string {
	return fmt.Sprintf("model.GitCredentials{Kind:%q, Username:%q, Token:<redacted:%t>, SSHKey:<redacted:%t>}", c.Kind, c.Username, c.Token != "", c.SSHKey != "")
}

func (c GitCredentials) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("kind", string(c.Kind)),
		slog.String("username", c.Username),
		slog.Bool("has_token", c.Token != ""),
		slog.Bool("has_ssh_key", c.SSHKey != ""),
	)
}

func (c GitCredentials) Validate() error {
	if !c.Kind.Valid() || c.Kind == GitAuthNone {
		return errors.New("git credential kind must be token or ssh")
	}
	switch c.Kind {
	case GitAuthToken:
		if strings.TrimSpace(c.Token) == "" {
			return errors.New("git access token is required")
		}
		if strings.ContainsAny(c.Token, "\r\n\x00") {
			return errors.New("git access token contains invalid characters")
		}
		if c.Username != "" {
			if err := validateGitUsername(c.Username); err != nil {
				return err
			}
		}
	case GitAuthSSH:
		key := strings.TrimSpace(c.SSHKey)
		if key == "" {
			return errors.New("git SSH private key is required")
		}
		if strings.ContainsRune(key, '\x00') || !strings.Contains(key, "PRIVATE KEY-----") {
			return errors.New("git SSH private key must be in PEM/OpenSSH private key format")
		}
		if strings.ContainsAny(c.KnownHosts, "\x00\r") {
			return errors.New("git SSH known_hosts contains invalid characters")
		}
	}
	return nil
}

// BuildTarget describes one container or cron image to build inside an
// in-cluster build run.
type BuildTarget struct {
	Name       string       `json:"name"`
	Kind       string       `json:"kind"` // "container" or "cron"
	Repository string       `json:"repository"`
	Mode       GitBuildMode `json:"mode"` // "file" or "railpack"
	Context    string       `json:"context,omitempty"`
	BuildFile  string       `json:"build_file,omitempty"`
}

// BuildJobSpec specifies one ephemeral in-cluster image build execution on a
// target architecture.
type BuildJobSpec struct {
	BuildID          string
	AppRef           AppRef
	Architecture     string
	Git              GitSourceSpec
	Credentials      *GitCredentials
	Targets          []BuildTarget
	AppFileMode      bool
	PlanOnly         bool
	AppEnvironment   string
	RegistryEndpoint string
	PushToken        string
	MemoryLimitMiB   int
	GoMemLimit       string
	MaxParallelism   int
	UseCache         bool
	ServerImage      string
	BuildkitImage    string
	GitImage         string
	PrepImage        string
	RailpackVersion  string
	RailpackFrontend string
	RailpackSHA256   string
}

// BuildJobResult summarizes the terminal exit status of an in-cluster build run.
type BuildJobResult struct {
	ExitCode  int
	OOMKilled bool
	Reason    string
}
