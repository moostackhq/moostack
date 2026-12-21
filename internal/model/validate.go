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
	FieldContainers
	FieldImage
	FieldEntrypoint
	FieldCommand
	FieldUser
	FieldPort
	FieldRoutes
	FieldRouteHost
	FieldRouteDefaultHost
	FieldRoutePaths
	FieldReplicas
	FieldEnv
	FieldVolumes
	FieldStrategy
	FieldPreStart
	FieldPreStartEntrypoint
	FieldPreStartCommand
	FieldPreStartUser
	FieldCron
	FieldCronImage
	FieldCronSchedule
	FieldCronEntrypoint
	FieldCronCommand
	FieldCronUser
	FieldCronEnv
	FieldCronVolumes
	FieldHealthcheck
	FieldHealthcheckPath
	FieldHealthcheckCommand
	FieldHealthcheckHost
	FieldStopDelay
	FieldVolumeSpec
	FieldVolumeSize
	FieldVolumeStorage
)

type ValidationError struct {
	Field   Field
	Target  string
	Item    string
	Message string
	Missing bool
}

func (e *ValidationError) Error() string {
	var parts []string
	if e.Target != "" {
		kind := "container "
		switch e.Field {
		case FieldRoutes, FieldRouteHost, FieldRouteDefaultHost, FieldRoutePaths:
			kind = "route "
		case FieldCron, FieldCronImage, FieldCronSchedule, FieldCronEntrypoint, FieldCronCommand, FieldCronUser, FieldCronEnv, FieldCronVolumes:
			kind = "cron "
		case FieldVolumeSpec, FieldVolumeSize, FieldVolumeStorage:
			kind = "volume "
		}
		parts = append(parts, kind+safeLabel(e.Target))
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
	case FieldRoutes:
		if e.Target != "" {
			return ""
		}
		return "routes"
	case FieldRouteHost:
		return "host"
	case FieldRouteDefaultHost:
		return "default host"
	case FieldRoutePaths:
		return "paths"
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
		if e.Target != "" {
			return ""
		}
		return "cron"
	case FieldCronImage:
		return "image"
	case FieldCronSchedule:
		return "schedule"
	case FieldCronEntrypoint:
		return "entrypoint"
	case FieldCronCommand:
		return "command"
	case FieldCronUser:
		return "user"
	case FieldCronEnv:
		return "env"
	case FieldCronVolumes:
		return "volumes"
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
	case FieldVolumeSpec:
		if e.Target != "" {
			return ""
		}
		return "volumes"
	case FieldVolumeSize:
		return "size"
	case FieldVolumeStorage:
		return "storage"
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

func CheckRoutePath(p string) error {
	if !strings.HasPrefix(p, "/") || path.Clean(p) != p || strings.ContainsFunc(p, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r) || r == '?' || r == '#'
	}) {
		return fmt.Errorf("%.300q must be a clean path starting with /", p)
	}
	if p == "/.well-known/acme-challenge" || strings.HasPrefix(p, "/.well-known/acme-challenge/") {
		return fmt.Errorf("%.300q is reserved for certificate validation", p)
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
	const shorten = "shorten the app's name or the route's"
	for _, r := range app.Routes {
		if !r.DefaultHost {
			continue
		}
		label := DefaultHostLabel(app.Name, r.Name)
		refused := func(format string, args ...any) error {
			return &ValidationError{
				Field:   FieldRouteDefaultHost,
				Target:  r.Name,
				Message: fmt.Sprintf(format, args...),
			}
		}
		host := app.RouteHost(r)
		switch {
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
		for _, other := range app.Routes {
			if !other.DefaultHost && other.Host == host {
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
	if len(a.Containers) == 0 && len(a.Cron) == 0 {
		return &ValidationError{Field: FieldContainers, Message: "give at least one container or cron job", Missing: true}
	}
	containers := make(map[string]Container, len(a.Containers))
	for i, c := range a.Containers {
		if err := CheckName(c.Name); err != nil {
			return &ValidationError{Field: FieldContainers, Message: err.Error()}
		}
		if slices.ContainsFunc(a.Containers[:i], func(other Container) bool { return other.Name == c.Name }) {
			return &ValidationError{Field: FieldContainers, Message: fmt.Sprintf("%s is the name of two containers", c.Name)}
		}
		if strings.ContainsFunc(c.Image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
			return &ValidationError{Field: FieldImage, Target: c.Name, Message: fmt.Sprintf("%q isn't an image's name", c.Image)}
		}
		if err := checkCommand(c.Name, "", Command{Entrypoint: c.Entrypoint, Command: c.Command, User: c.User}, false, FieldNone, FieldEntrypoint, FieldCommand, FieldUser); err != nil {
			return err
		}
		if c.Port < 0 || c.Port > 65535 {
			return &ValidationError{Field: FieldPort, Target: c.Name, Message: "give the port the container listens on, 1 to 65535"}
		}
		if c.Replicas < 1 {
			return &ValidationError{Field: FieldReplicas, Target: c.Name, Message: "must be at least 1"}
		}
		if err := checkEnv(c.Name, c.Env, FieldEnv); err != nil {
			return err
		}
		if err := checkVolumes(c.Name, c.Volumes, FieldVolumes); err != nil {
			return err
		}
		if len(c.Volumes) > 0 && c.Replicas > 1 {
			return &ValidationError{Field: FieldReplicas, Target: c.Name, Message: "a container with volumes runs as one replica"}
		}
		switch c.Strategy {
		case StrategyDefault, StrategyRolling, StrategyRecreate:
		default:
			return &ValidationError{Field: FieldStrategy, Target: c.Name, Message: fmt.Sprintf("%d isn't a deploy strategy", c.Strategy)}
		}
		if c.PreStart != nil {
			if err := checkCommand(c.Name, "", *c.PreStart, true, FieldPreStart, FieldPreStartEntrypoint, FieldPreStartCommand, FieldPreStartUser); err != nil {
				return err
			}
		}
		if h := c.Healthcheck; h != nil {
			switch {
			case (h.Path == "") == (h.Command == nil):
				return &ValidationError{Field: FieldHealthcheck, Target: c.Name, Message: "give one of path and command"}
			case h.Path != "" && !strings.HasPrefix(h.Path, "/"):
				return &ValidationError{Field: FieldHealthcheckPath, Target: c.Name, Message: fmt.Sprintf("%q doesn't start with a slash", h.Path)}
			case h.Path != "" && c.Port == 0:
				return &ValidationError{Field: FieldHealthcheckPath, Target: c.Name, Message: "give the port the container serves HTTP on too"}
			case h.Command != nil && (len(h.Command) == 0 || h.Command[0] == ""):
				return &ValidationError{Field: FieldHealthcheckCommand, Target: c.Name, Message: "give the program to run, and its arguments"}
			case h.Host != "" && h.Path == "":
				return &ValidationError{Field: FieldHealthcheckHost, Target: c.Name, Message: "only an HTTP healthcheck with path takes a host"}
			case h.Host != "":
				if err := CheckHost(h.Host); err != nil {
					return &ValidationError{Field: FieldHealthcheckHost, Target: c.Name, Message: err.Error()}
				}
			}
		}
		if c.StopDelay < 0 {
			return &ValidationError{Field: FieldStopDelay, Target: c.Name, Message: "can't be negative"}
		}
		containers[c.Name] = c
	}
	for i, cron := range a.Cron {
		if err := CheckName(cron.Name); err != nil {
			return &ValidationError{Field: FieldCron, Message: err.Error()}
		}
		if slices.ContainsFunc(a.Cron[:i], func(other Cron) bool { return other.Name == cron.Name }) {
			return &ValidationError{Field: FieldCron, Message: fmt.Sprintf("%s is the name of two cron jobs", cron.Name)}
		}
		if strings.ContainsFunc(cron.Image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
			return &ValidationError{Field: FieldCronImage, Target: cron.Name, Message: fmt.Sprintf("%q isn't an image's name", cron.Image)}
		}
		if strings.ContainsFunc(cron.Schedule, func(r rune) bool { return unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') }) {
			return &ValidationError{Field: FieldCronSchedule, Target: cron.Name, Message: `give a crontab expression of five fields, such as "*/5 * * * *"`}
		}
		fields := strings.Fields(cron.Schedule)
		if len(fields) != 5 || slices.ContainsFunc(fields, func(f string) bool { return !scheduleField.MatchString(f) }) {
			return &ValidationError{Field: FieldCronSchedule, Target: cron.Name, Message: `give a crontab expression of five fields, such as "*/5 * * * *"`}
		}
		if err := checkCommand(cron.Name, "", Command{Entrypoint: cron.Entrypoint, Command: cron.Command, User: cron.User}, false, FieldNone, FieldCronEntrypoint, FieldCronCommand, FieldCronUser); err != nil {
			return err
		}
		if err := checkEnv(cron.Name, cron.Env, FieldCronEnv); err != nil {
			return err
		}
		if err := checkVolumes(cron.Name, cron.Volumes, FieldCronVolumes); err != nil {
			return err
		}
	}
	hosts := map[string]string{}
	for i, r := range a.Routes {
		if err := CheckName(r.Name); err != nil {
			return &ValidationError{Field: FieldRoutes, Message: err.Error()}
		}
		if slices.ContainsFunc(a.Routes[:i], func(other Route) bool { return other.Name == r.Name }) {
			return &ValidationError{Field: FieldRoutes, Message: fmt.Sprintf("%s is the name of two routes", r.Name)}
		}
		if (r.Host != "") == r.DefaultHost {
			return &ValidationError{Field: FieldRoutes, Target: r.Name, Message: "give one of host and default host"}
		}
		if r.Host != "" {
			if err := CheckHost(r.Host); err != nil {
				return &ValidationError{Field: FieldRouteHost, Target: r.Name, Message: err.Error()}
			}
			if other, ok := hosts[r.Host]; ok {
				return &ValidationError{Field: FieldRouteHost, Target: r.Name, Message: fmt.Sprintf("%s is %s's already", r.Host, other)}
			}
			hosts[r.Host] = r.Name
		}
		if len(r.Paths) == 0 {
			return &ValidationError{Field: FieldRoutePaths, Target: r.Name, Message: "give at least one path"}
		}
		for j, p := range r.Paths {
			if err := CheckRoutePath(p.Path); err != nil {
				return &ValidationError{Field: FieldRoutePaths, Target: r.Name, Message: err.Error()}
			}
			if slices.ContainsFunc(r.Paths[:j], func(other RoutePath) bool { return other.Path == p.Path }) {
				return &ValidationError{Field: FieldRoutePaths, Target: r.Name, Item: p.Path, Message: "is listed twice"}
			}
			c, ok := containers[p.Container]
			if !ok {
				return &ValidationError{Field: FieldRoutePaths, Target: r.Name, Item: p.Path, Message: fmt.Sprintf("unknown container %q", p.Container)}
			}
			if c.Port == 0 {
				return &ValidationError{Field: FieldRoutePaths, Target: r.Name, Item: p.Path, Message: fmt.Sprintf("container %s has no port", c.Name)}
			}
		}
	}
	seenRegistries := map[string]bool{}
	for _, cred := range a.RegistryCredentials {
		if err := cred.Validate(); err != nil {
			return err
		}
		key := strings.ToLower(cred.Server)
		if seenRegistries[key] {
			return fmt.Errorf("duplicate registry pull credentials for %q", cred.Server)
		}
		seenRegistries[key] = true
	}
	return checkVolumeSpecs(a.Volumes(), a.VolumeSpecs)
}

func ParseVolumeSize(s string) (int64, error) {
	invalid := func() error {
		return fmt.Errorf("%.300q isn't a positive integer volume size with unit Mi, Gi, Ti, M, G or T (such as \"10Gi\")", s)
	}
	if s == "" {
		return 0, invalid()
	}
	var unit string
	var mult int64
	switch {
	case strings.HasSuffix(s, "Mi"):
		unit, mult = "Mi", 1<<20
	case strings.HasSuffix(s, "Gi"):
		unit, mult = "Gi", 1<<30
	case strings.HasSuffix(s, "Ti"):
		unit, mult = "Ti", 1<<40
	case strings.HasSuffix(s, "M"):
		unit, mult = "M", 1_000_000
	case strings.HasSuffix(s, "G"):
		unit, mult = "G", 1_000_000_000
	case strings.HasSuffix(s, "T"):
		unit, mult = "T", 1_000_000_000_000
	default:
		return 0, invalid()
	}
	numStr := strings.TrimSuffix(s, unit)
	if numStr == "" || numStr[0] < '1' || numStr[0] > '9' {
		return 0, invalid()
	}
	for i := 1; i < len(numStr); i++ {
		if numStr[i] < '0' || numStr[i] > '9' {
			return 0, invalid()
		}
	}
	n, err := strconv.ParseInt(numStr, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("%.300q is too large for a volume size", s)
	}
	return n * mult, nil
}

func FormatVolumeSize(n int64) string {
	switch {
	case n > 0 && n%(1<<40) == 0:
		return fmt.Sprintf("%dTi", n/(1<<40))
	case n > 0 && n%1_000_000_000_000 == 0:
		return fmt.Sprintf("%dT", n/1_000_000_000_000)
	case n > 0 && n%(1<<30) == 0:
		return fmt.Sprintf("%dGi", n/(1<<30))
	case n > 0 && n%1_000_000_000 == 0:
		return fmt.Sprintf("%dG", n/1_000_000_000)
	case n > 0 && n%(1<<20) == 0:
		return fmt.Sprintf("%dMi", n/(1<<20))
	case n > 0 && n%1_000_000 == 0:
		return fmt.Sprintf("%dM", n/1_000_000)
	default:
		return fmt.Sprintf("%d", n)
	}
}

func checkVolumeSpecs(mounted []string, specs []VolumeSpec) error {
	for i, vs := range specs {
		if err := CheckName(vs.Name); err != nil {
			return &ValidationError{Field: FieldVolumeSpec, Message: err.Error()}
		}
		if slices.ContainsFunc(specs[:i], func(other VolumeSpec) bool { return other.Name == vs.Name }) {
			return &ValidationError{Field: FieldVolumeSpec, Message: fmt.Sprintf("%s is listed twice", vs.Name)}
		}
		if !slices.Contains(mounted, vs.Name) {
			return &ValidationError{Field: FieldVolumeSpec, Target: vs.Name, Message: "not mounted by any container or cron job"}
		}
		if vs.Storage != "" {
			if err := CheckName(vs.Storage); err != nil {
				return &ValidationError{Field: FieldVolumeStorage, Target: vs.Name, Message: err.Error()}
			}
		}
		if vs.SizeRaw != "" {
			n, err := ParseVolumeSize(vs.SizeRaw)
			if err != nil {
				return &ValidationError{Field: FieldVolumeSize, Target: vs.Name, Message: err.Error()}
			}
			if vs.SizeBytes != 0 && vs.SizeBytes != n {
				return &ValidationError{Field: FieldVolumeSize, Target: vs.Name, Message: fmt.Sprintf("size %d does not match %q", vs.SizeBytes, vs.SizeRaw)}
			}
		} else if vs.SizeBytes < 0 {
			return &ValidationError{Field: FieldVolumeSize, Target: vs.Name, Message: "must be positive"}
		} else if vs.SizeBytes > 0 {
			if _, err := ParseVolumeSize(FormatVolumeSize(vs.SizeBytes)); err != nil {
				return &ValidationError{Field: FieldVolumeSize, Target: vs.Name, Message: err.Error()}
			}
		}
	}
	return nil
}

func checkEnv(target string, env map[string]Value, field Field) error {
	for _, variable := range slices.Sorted(maps.Keys(env)) {
		if err := CheckEnvName(variable); err != nil {
			return &ValidationError{Field: field, Target: target, Message: err.Error()}
		}
	}
	return nil
}

func checkVolumes(target string, volumes []Volume, field Field) error {
	for j, v := range volumes {
		if err := CheckName(v.Name); err != nil {
			return &ValidationError{Field: field, Target: target, Message: err.Error()}
		}
		if slices.ContainsFunc(volumes[:j], func(other Volume) bool { return other.Name == v.Name }) {
			return &ValidationError{Field: field, Target: target, Item: v.Name, Message: "is listed twice"}
		}
		if !path.IsAbs(v.Path) || path.Clean(v.Path) != v.Path || v.Path == "/" {
			return &ValidationError{Field: field, Target: target, Item: v.Name, Message: "give the directory's absolute path in the container"}
		}
		if idx := slices.IndexFunc(volumes[:j], func(other Volume) bool { return other.Path == v.Path }); idx >= 0 {
			return &ValidationError{Field: field, Target: target, Item: v.Name, Message: fmt.Sprintf("%s is %s's already", v.Path, volumes[idx].Name)}
		}
	}
	return nil
}

func checkUser(target, item string, u *User, field Field) error {
	if u == nil {
		return nil
	}
	if u.ID < 0 || u.ID > math.MaxInt32 || (u.Group != nil && (*u.Group < 0 || *u.Group > math.MaxInt32)) {
		return &ValidationError{Field: field, Target: target, Item: item, Message: "user and group IDs must be between 0 and 2147483647"}
	}
	return nil
}

func checkCommand(target, item string, cmd Command, requireOne bool, parentField, epField, cmdField, userField Field) error {
	if cmd.Entrypoint != nil && (len(cmd.Entrypoint) == 0 || cmd.Entrypoint[0] == "") {
		return &ValidationError{Field: epField, Target: target, Item: item, Message: "give the program to run, and its arguments"}
	}
	if cmd.Command != nil && len(cmd.Command) == 0 {
		return &ValidationError{Field: cmdField, Target: target, Item: item, Message: "give at least one argument"}
	}
	if requireOne && len(cmd.Entrypoint) == 0 && len(cmd.Command) == 0 {
		return &ValidationError{Field: parentField, Target: target, Item: item, Message: "give entrypoint or command"}
	}
	return checkUser(target, item, cmd.User, userField)
}
