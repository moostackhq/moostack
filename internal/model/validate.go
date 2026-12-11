package model

import (
	"fmt"
	"maps"
	"math"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

type Field int

const (
	FieldNone Field = iota
	FieldProject
	FieldEnvironment
	FieldName
	FieldSecrets
	FieldContainers
	FieldImage
	FieldEntrypoint
	FieldCommand
	FieldUser
	FieldPort
	FieldHosts
	FieldDefaultHost
	FieldReplicas
	FieldEnv
	FieldVolumes
	FieldStrategy
	FieldPreStart
	FieldPreStartEntrypoint
	FieldPreStartCommand
	FieldPreStartUser
	FieldCron
	FieldCronSchedule
	FieldCronEntrypoint
	FieldCronCommand
	FieldCronUser
	FieldHealthcheck
	FieldHealthcheckPath
	FieldHealthcheckCommand
	FieldHealthcheckHost
	FieldStopDelay
)

type ValidationError struct {
	Field     Field
	Container string
	Item      string
	Message   string
	Missing   bool
}

func (e *ValidationError) Error() string {
	var parts []string
	if e.Container != "" {
		parts = append(parts, "container "+safeLabel(e.Container))
	}
	if label := e.fieldLabel(); label != "" {
		parts = append(parts, label)
	}
	if e.Item != "" {
		parts = append(parts, safeLabel(e.Item))
	}
	if len(parts) == 0 {
		return e.Message
	}
	return strings.Join(parts, ": ") + ": " + e.Message
}

func safeLabel(s string) string {
	if strings.ContainsFunc(s, unicode.IsControl) {
		return fmt.Sprintf("%.300q", s)
	}
	return s
}

func (e *ValidationError) fieldLabel() string {
	if e.Missing {
		return ""
	}
	switch e.Field {
	case FieldProject:
		return "project"
	case FieldEnvironment:
		return "environment"
	case FieldName:
		return "name"
	case FieldSecrets:
		return "secrets"
	case FieldContainers:
		return "containers"
	case FieldImage:
		return "image"
	case FieldEntrypoint:
		return "entrypoint"
	case FieldCommand:
		return "command"
	case FieldUser:
		return "user"
	case FieldPort:
		return "port"
	case FieldHosts:
		return "hosts"
	case FieldDefaultHost:
		return "default host"
	case FieldReplicas:
		return "replicas"
	case FieldEnv:
		return "env"
	case FieldVolumes:
		return "volumes"
	case FieldStrategy:
		return "strategy"
	case FieldPreStart:
		return "pre-start"
	case FieldPreStartEntrypoint:
		return "pre-start: entrypoint"
	case FieldPreStartCommand:
		return "pre-start: command"
	case FieldPreStartUser:
		return "pre-start: user"
	case FieldCron:
		return "cron"
	case FieldCronSchedule:
		return "cron schedule"
	case FieldCronEntrypoint:
		return "cron entrypoint"
	case FieldCronCommand:
		return "cron command"
	case FieldCronUser:
		return "cron user"
	case FieldHealthcheck:
		return "healthcheck"
	case FieldHealthcheckPath:
		return "healthcheck path"
	case FieldHealthcheckCommand:
		return "healthcheck command"
	case FieldHealthcheckHost:
		return "healthcheck host"
	case FieldStopDelay:
		return "stop delay"
	default:
		return ""
	}
}

var (
	hostName      = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	variableName  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	scheduleField = regexp.MustCompile(`^[0-9A-Za-z*/,?-]+$`)
)

func CheckHost(host string) error {
	if len(host) > 253 || !hostName.MatchString(host) {
		return fmt.Errorf("%.300q isn't a host name", host)
	}
	return nil
}

func CheckName(name string) error {
	if name == "" || len(name) > 63 {
		return fmt.Errorf("%q must be 1 to 63 characters", name)
	}
	if name[0] == '-' || name[len(name)-1] == '-' {
		return fmt.Errorf("%q must not start or end with a hyphen", name)
	}
	for _, c := range name {
		if !('a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '-') {
			return fmt.Errorf("%q may hold only lowercase letters, digits and hyphens", name)
		}
	}
	if name[0] < 'a' || name[0] > 'z' {
		return fmt.Errorf("%q must start with a letter", name)
	}
	return nil
}

func CheckEnvName(name string) error {
	if !variableName.MatchString(name) {
		return fmt.Errorf("%q isn't a name an environment variable can have", name)
	}
	return nil
}

func ParseUser(s string) (*User, error) {
	userPart, groupPart, hasGroup := strings.Cut(s, ":")
	uid, ok := parseID(userPart)
	if !ok {
		return nil, fmt.Errorf("%q isn't a user's ID, or a user's and a group's as in \"33:33\"", s)
	}
	u := &User{ID: uid}
	if hasGroup {
		gid, ok := parseID(groupPart)
		if !ok {
			return nil, fmt.Errorf("%q isn't a user's ID, or a user's and a group's as in \"33:33\"", s)
		}
		u.Group = &gid
	}
	return u, nil
}

func parseID(s string) (int64, bool) {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 || v > math.MaxInt32 {
		return 0, false
	}
	return v, true
}

func CheckDefaultHosts(app App) error {
	const shorten = "shorten the app's name or the container's"
	for _, c := range app.Containers {
		if !c.DefaultHost {
			continue
		}
		label := DefaultHostLabel(app.Name, c.Name)
		refused := func(format string, args ...any) error {
			return &ValidationError{
				Field:     FieldDefaultHost,
				Container: c.Name,
				Message:   fmt.Sprintf(format, args...),
			}
		}
		host := app.DefaultHost(c)
		switch {
		case c.Port == 0:
			return refused("give the port the container serves HTTP on too")
		case c.Port < 0 || c.Port > 65535:
			return refused("give the port the container listens on, 1 to 65535")
		case len(label) > 63:
			return refused("%s is longer than 63 characters; %s", safeLabel(label), shorten)
		case host == "":
			continue
		case strings.Contains(label, "."):
			return refused("%.300q isn't one label of a host name", label)
		case len(host) > 253:
			return refused("%s under the cluster domain is longer than 253 characters; %s", safeLabel(label), shorten)
		}
		if err := CheckHost(host); err != nil {
			return refused("%v", err)
		}
		for _, other := range app.Containers {
			if slices.Contains(other.Hosts, host) {
				return refused("%s is %s's host already", host, safeLabel(other.Name))
			}
		}
	}
	return nil
}

func (a App) Check() error {
	if err := a.CheckFields(); err != nil {
		return err
	}
	return CheckDefaultHosts(a)
}

func (a App) CheckFields() error {
	for _, part := range []struct {
		field Field
		key   string
		value string
	}{
		{FieldProject, "project", a.Project},
		{FieldEnvironment, "environment", a.Environment},
		{FieldName, "name", a.Name},
	} {
		if part.value == "" {
			return &ValidationError{Field: part.field, Message: "the app has no " + part.key, Missing: true}
		}
		if err := CheckName(part.value); err != nil {
			return &ValidationError{Field: part.field, Message: err.Error()}
		}
	}
	if len(a.Containers) == 0 {
		return &ValidationError{Field: FieldContainers, Message: "the app has no containers", Missing: true}
	}
	for _, s := range slices.Sorted(maps.Keys(a.Secrets)) {
		if err := CheckEnvName(s); err != nil {
			return &ValidationError{Field: FieldSecrets, Message: err.Error()}
		}
	}
	hosts := map[string]string{}
	for i, c := range a.Containers {
		if err := CheckName(c.Name); err != nil {
			return &ValidationError{Field: FieldContainers, Message: err.Error()}
		}
		if slices.ContainsFunc(a.Containers[:i], func(other Container) bool { return other.Name == c.Name }) {
			return &ValidationError{Field: FieldContainers, Message: fmt.Sprintf("%s is the name of two containers", c.Name)}
		}
		if strings.ContainsFunc(c.Image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
			return &ValidationError{Field: FieldImage, Container: c.Name, Message: fmt.Sprintf("%q isn't an image's name", c.Image)}
		}
		if err := checkCommand(c.Name, "", Command{Entrypoint: c.Entrypoint, Command: c.Command, User: c.User}, false, FieldNone, FieldEntrypoint, FieldCommand, FieldUser); err != nil {
			return err
		}
		if c.Port < 0 || c.Port > 65535 {
			return &ValidationError{Field: FieldPort, Container: c.Name, Message: "give the port the container listens on, 1 to 65535"}
		}
		for _, h := range c.Hosts {
			if err := CheckHost(h); err != nil {
				return &ValidationError{Field: FieldHosts, Container: c.Name, Message: err.Error()}
			}
			if c.Port == 0 {
				return &ValidationError{Field: FieldHosts, Container: c.Name, Message: "give the port the container serves HTTP on too"}
			}
			if other, ok := hosts[h]; ok {
				if other == c.Name {
					return &ValidationError{Field: FieldHosts, Container: c.Name, Message: fmt.Sprintf("%s is listed twice", h)}
				}
				return &ValidationError{Field: FieldHosts, Container: c.Name, Message: fmt.Sprintf("%s is %s's already", h, other)}
			}
			hosts[h] = c.Name
		}
		if c.DefaultHost && c.Port == 0 {
			return &ValidationError{Field: FieldDefaultHost, Container: c.Name, Message: "give the port the container serves HTTP on too"}
		}
		if c.Replicas < 1 {
			return &ValidationError{Field: FieldReplicas, Container: c.Name, Message: "must be at least 1"}
		}
		for _, variable := range slices.Sorted(maps.Keys(c.Env)) {
			if err := CheckEnvName(variable); err != nil {
				return &ValidationError{Field: FieldEnv, Container: c.Name, Message: err.Error()}
			}
			v := c.Env[variable]
			if v.Value != "" && v.Secret != "" {
				return &ValidationError{Field: FieldEnv, Container: c.Name, Item: variable, Message: "give a value, or a secret, not both"}
			}
			if v.Secret != "" {
				if _, ok := a.Secrets[v.Secret]; !ok {
					return &ValidationError{Field: FieldEnv, Container: c.Name, Item: variable, Message: fmt.Sprintf("the secret %q isn't in secrets", v.Secret)}
				}
			}
		}
		for j, v := range c.Volumes {
			if err := CheckName(v.Name); err != nil {
				return &ValidationError{Field: FieldVolumes, Container: c.Name, Message: err.Error()}
			}
			if slices.ContainsFunc(c.Volumes[:j], func(other Volume) bool { return other.Name == v.Name }) {
				return &ValidationError{Field: FieldVolumes, Container: c.Name, Item: v.Name, Message: "is listed twice"}
			}
			if !path.IsAbs(v.Path) || path.Clean(v.Path) != v.Path || v.Path == "/" {
				return &ValidationError{Field: FieldVolumes, Container: c.Name, Item: v.Name, Message: "give the directory's absolute path in the container"}
			}
			if idx := slices.IndexFunc(c.Volumes[:j], func(other Volume) bool { return other.Path == v.Path }); idx >= 0 {
				return &ValidationError{Field: FieldVolumes, Container: c.Name, Item: v.Name, Message: fmt.Sprintf("%s is %s's already", v.Path, c.Volumes[idx].Name)}
			}
		}
		if len(c.Volumes) > 0 && c.Replicas > 1 {
			return &ValidationError{Field: FieldReplicas, Container: c.Name, Message: "a container with volumes runs as one replica"}
		}
		switch c.Strategy {
		case StrategyDefault, StrategyRolling, StrategyRecreate:
		default:
			return &ValidationError{Field: FieldStrategy, Container: c.Name, Message: fmt.Sprintf("%d isn't a deploy strategy", c.Strategy)}
		}
		if c.PreStart != nil {
			if err := checkCommand(c.Name, "", *c.PreStart, true, FieldPreStart, FieldPreStartEntrypoint, FieldPreStartCommand, FieldPreStartUser); err != nil {
				return err
			}
		}
		for j, cron := range c.Cron {
			if err := CheckName(cron.Name); err != nil {
				return &ValidationError{Field: FieldCron, Container: c.Name, Message: err.Error()}
			}
			if slices.ContainsFunc(c.Cron[:j], func(other Cron) bool { return other.Name == cron.Name }) {
				return &ValidationError{Field: FieldCron, Container: c.Name, Item: cron.Name, Message: "is listed twice"}
			}
			if strings.ContainsFunc(cron.Schedule, func(r rune) bool { return unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') }) {
				return &ValidationError{Field: FieldCronSchedule, Container: c.Name, Item: cron.Name, Message: `give a crontab expression of five fields, such as "*/5 * * * *"`}
			}
			fields := strings.Fields(cron.Schedule)
			if len(fields) != 5 || slices.ContainsFunc(fields, func(f string) bool { return !scheduleField.MatchString(f) }) {
				return &ValidationError{Field: FieldCronSchedule, Container: c.Name, Item: cron.Name, Message: `give a crontab expression of five fields, such as "*/5 * * * *"`}
			}
			if err := checkCommand(c.Name, cron.Name, cron.Command, true, FieldCron, FieldCronEntrypoint, FieldCronCommand, FieldCronUser); err != nil {
				return err
			}
		}
		if h := c.Healthcheck; h != nil {
			switch {
			case (h.Path == "") == (h.Command == nil):
				return &ValidationError{Field: FieldHealthcheck, Container: c.Name, Message: "give one of path and command"}
			case h.Path != "" && !strings.HasPrefix(h.Path, "/"):
				return &ValidationError{Field: FieldHealthcheckPath, Container: c.Name, Message: fmt.Sprintf("%q doesn't start with a slash", h.Path)}
			case h.Path != "" && c.Port == 0:
				return &ValidationError{Field: FieldHealthcheckPath, Container: c.Name, Message: "give the port the container serves HTTP on too"}
			case h.Command != nil && (len(h.Command) == 0 || h.Command[0] == ""):
				return &ValidationError{Field: FieldHealthcheckCommand, Container: c.Name, Message: "give the program to run, and its arguments"}
			case h.Host != "" && h.Path == "":
				return &ValidationError{Field: FieldHealthcheckHost, Container: c.Name, Message: "only an HTTP healthcheck with path takes a host"}
			case h.Host != "":
				if err := CheckHost(h.Host); err != nil {
					return &ValidationError{Field: FieldHealthcheckHost, Container: c.Name, Message: err.Error()}
				}
			}
		}
		if c.StopDelay < 0 {
			return &ValidationError{Field: FieldStopDelay, Container: c.Name, Message: "can't be negative"}
		}
	}
	return nil
}

func checkUser(container, item string, u *User, field Field) error {
	if u == nil {
		return nil
	}
	if u.ID < 0 || u.ID > math.MaxInt32 || (u.Group != nil && (*u.Group < 0 || *u.Group > math.MaxInt32)) {
		return &ValidationError{Field: field, Container: container, Item: item, Message: "user and group IDs must be between 0 and 2147483647"}
	}
	return nil
}

func checkCommand(container, item string, cmd Command, requireOne bool, parentField, epField, cmdField, userField Field) error {
	if cmd.Entrypoint != nil && (len(cmd.Entrypoint) == 0 || cmd.Entrypoint[0] == "") {
		return &ValidationError{Field: epField, Container: container, Item: item, Message: "give the program to run, and its arguments"}
	}
	if cmd.Command != nil && len(cmd.Command) == 0 {
		return &ValidationError{Field: cmdField, Container: container, Item: item, Message: "give at least one argument"}
	}
	if requireOne && len(cmd.Entrypoint) == 0 && len(cmd.Command) == 0 {
		return &ValidationError{Field: parentField, Container: container, Item: item, Message: "give entrypoint or command"}
	}
	return checkUser(container, item, cmd.User, userField)
}
