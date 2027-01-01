package appfile

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/moostackhq/moostack/internal/model"
)

type SecretRef struct {
	Name     string
	StoreKey string
}

type ResolveInput struct {
	Domain            string
	DefaultStorage    string
	DefaultVolumeSize func(storage string) string
	ContainerImages   map[string]string
	CronImages        map[string]string
	Secrets           map[string]string
}

type tokenKind uint8

const (
	tokenLiteral tokenKind = iota
	tokenSecret
	tokenDefaultHost
)

type token struct {
	kind  tokenKind
	value string
	name  string
}

type template []token

func (t template) hasSecret() bool {
	for _, tok := range t {
		if tok.kind == tokenSecret {
			return true
		}
	}
	return false
}

func (t template) firstDefaultHost() string {
	for _, tok := range t {
		if tok.kind == tokenDefaultHost {
			return tok.value
		}
	}
	return ""
}

func (t template) evalOffline(placeholderDefaultHost bool) string {
	var b strings.Builder
	for _, tok := range t {
		switch tok.kind {
		case tokenLiteral:
			b.WriteString(tok.value)
		case tokenDefaultHost:
			if placeholderDefaultHost {
				b.WriteString("${proxy." + tok.value + ".host}")
			}
		}
	}
	return b.String()
}

func (t template) eval(appName, domain string, secrets map[string]string, fieldPath string) (string, bool, error) {
	if domain == "" {
		if route := t.firstDefaultHost(); route != "" {
			return "", false, fmt.Errorf("%s: \"${proxy.%s.host}\" needs a cluster domain; set domain in cluster.yaml and run mooctl cluster apply, or configure it in the Console", fieldPath, route)
		}
	}
	hasSec := t.hasSecret()
	if hasSec && secrets == nil {
		return "", true, nil
	}
	var b strings.Builder
	for _, tok := range t {
		switch tok.kind {
		case tokenLiteral:
			b.WriteString(tok.value)
		case tokenDefaultHost:
			b.WriteString(model.DefaultHostLabel(appName, tok.value) + "." + domain)
		case tokenSecret:
			val, ok := secrets[tok.value]
			if !ok {
				return "", true, fmt.Errorf("%s: missing secret %q", fieldPath, tok.value)
			}
			b.WriteString(val)
		}
	}
	return b.String(), hasSec, nil
}

type compiledCommand struct {
	entrypoint []template
	command    []template
	user       *model.User
}

type compiledHealthcheck struct {
	hasPath bool
	path    template
	hasHost bool
	host    template
	command []template
}

type compiledContainer struct {
	name        string
	image       string
	entrypoint  []template
	command     []template
	user        *model.User
	port        int
	replicas    int
	env         map[string]template
	volumes     []model.Volume
	preStart    *compiledCommand
	healthcheck *compiledHealthcheck
	strategy    model.DeployStrategy
	stopDelay   int
}

type compiledCron struct {
	name       string
	from       string
	image      string
	schedule   string
	entrypoint []template
	command    []template
	user       *model.User
	env        map[string]template
	volumes    []model.Volume
}

type compiler struct {
	ref         Ref
	routes      map[string]model.Route
	remaps      map[string]string
	usedSecrets map[string]string
}

func safeExpr(expr string) string {
	const maxLen = 200
	if len(expr) > maxLen || strings.ContainsFunc(expr, unicode.IsControl) {
		return fmt.Sprintf("%.200q", expr)
	}
	return expr
}

func validRefSyntax(expr string) bool {
	if expr == "" {
		return false
	}
	for _, seg := range strings.Split(expr, ".") {
		if seg == "" {
			return false
		}
		for i := 0; i < len(seg); i++ {
			ch := seg[i]
			if !(('a' <= ch && ch <= 'z') || ('A' <= ch && ch <= 'Z') || ('0' <= ch && ch <= '9') || ch == '_' || ch == '-') {
				return false
			}
		}
	}
	return true
}

func (c *compiler) compile(fieldPath, raw string, allowSecrets bool) (template, error) {
	var out template
	var lit strings.Builder
	flush := func() {
		if lit.Len() > 0 {
			out = append(out, token{kind: tokenLiteral, value: lit.String()})
			lit.Reset()
		}
	}
	for i := 0; i < len(raw); {
		if raw[i] != '$' {
			lit.WriteByte(raw[i])
			i++
			continue
		}
		if i+1 >= len(raw) {
			lit.WriteByte('$')
			i++
			continue
		}
		switch raw[i+1] {
		case '$':
			lit.WriteByte('$')
			i += 2
		case '{':
			end := strings.IndexByte(raw[i+2:], '}')
			if end < 0 {
				return nil, fmt.Errorf("%s: unclosed \"${\"", fieldPath)
			}
			expr := raw[i+2 : i+2+end]
			i = i + 2 + end + 1
			if expr == "" {
				return nil, fmt.Errorf("%s: empty \"${}\"", fieldPath)
			}
			if !validRefSyntax(expr) {
				return nil, fmt.Errorf("%s: invalid reference \"${%s}\"", fieldPath, safeExpr(expr))
			}
			parts := strings.Split(expr, ".")
			switch parts[0] {
			case "project":
				if len(parts) != 1 {
					return nil, fmt.Errorf("%s: unknown reference \"${%s}\"", fieldPath, safeExpr(expr))
				}
				lit.WriteString(c.ref.Project)
			case "environment":
				if len(parts) != 1 {
					return nil, fmt.Errorf("%s: unknown reference \"${%s}\"", fieldPath, safeExpr(expr))
				}
				lit.WriteString(c.ref.Environment)
			case "name":
				if len(parts) != 1 {
					return nil, fmt.Errorf("%s: unknown reference \"${%s}\"", fieldPath, safeExpr(expr))
				}
				lit.WriteString(c.ref.Name)
			case "secrets":
				if len(parts) != 2 || model.CheckEnvName(parts[1]) != nil {
					return nil, fmt.Errorf("%s: invalid reference \"${%s}\"", fieldPath, safeExpr(expr))
				}
				secName := parts[1]
				if !allowSecrets {
					return nil, fmt.Errorf("%s: \"${secrets.%s}\": secrets can only be referenced in env values", fieldPath, secName)
				}
				storeKey := secName
				if mapped, ok := c.remaps[secName]; ok {
					storeKey = mapped
				}
				c.usedSecrets[secName] = storeKey
				flush()
				out = append(out, token{kind: tokenSecret, value: storeKey, name: secName})
			case "proxy":
				if len(parts) != 3 || model.CheckName(parts[1]) != nil {
					return nil, fmt.Errorf("%s: invalid reference \"${%s}\"", fieldPath, safeExpr(expr))
				}
				routeName, attr := parts[1], parts[2]
				if attr != "host" {
					return nil, fmt.Errorf("%s: unknown reference \"${%s}\"", fieldPath, safeExpr(expr))
				}
				rt, ok := c.routes[routeName]
				if !ok {
					return nil, fmt.Errorf("%s: unknown route %q in \"${proxy.%s.host}\"", fieldPath, routeName, routeName)
				}
				if rt.DefaultHost {
					flush()
					out = append(out, token{kind: tokenDefaultHost, value: routeName})
				} else {
					lit.WriteString(rt.Host)
				}
			default:
				return nil, fmt.Errorf("%s: unknown reference \"${%s}\"", fieldPath, safeExpr(expr))
			}
		default:
			lit.WriteByte('$')
			i++
		}
	}
	flush()
	return out, nil
}

func (c *compiler) compileList(fieldPath string, raw []string) ([]template, error) {
	if raw == nil {
		return nil, nil
	}
	out := make([]template, len(raw))
	for i, elem := range raw {
		tpl, err := c.compile(fieldPath, elem, false)
		if err != nil {
			return nil, err
		}
		out[i] = tpl
	}
	return out, nil
}

func cloneRoutes(in []model.Route) []model.Route {
	if in == nil {
		return nil
	}
	out := make([]model.Route, len(in))
	for i, r := range in {
		r.Paths = slices.Clone(r.Paths)
		out[i] = r
	}
	return out
}

func (f *File) AppForCheck(containerImages, cronImages map[string]string) (model.App, error) {
	app, err := f.buildApp(ResolveInput{
		ContainerImages: containerImages,
		CronImages:      cronImages,
	}, true)
	if err != nil {
		return model.App{}, err
	}
	if err := app.CheckFields(); err != nil {
		return model.App{}, FormatError(err)
	}
	return app, nil
}

func (f *File) Resolve(in ResolveInput) (model.App, error) {
	app, err := f.buildApp(in, false)
	if err != nil {
		return model.App{}, err
	}
	if err := app.Check(); err != nil {
		return model.App{}, FormatError(err)
	}
	return app, nil
}

func (f *File) buildApp(in ResolveInput, offline bool) (model.App, error) {
	if f == nil {
		return model.App{}, errors.New("no app file")
	}
	evalText := func(tpl template, fieldPath string, placeholderDefaultHost bool) (string, error) {
		if offline {
			return tpl.evalOffline(placeholderDefaultHost), nil
		}
		val, _, err := tpl.eval(f.Ref.Name, in.Domain, nil, fieldPath)
		return val, err
	}
	evalCmd := func(list []template, fieldPath string, placeholderFirst bool) ([]string, error) {
		if list == nil {
			return nil, nil
		}
		out := make([]string, len(list))
		for i, tpl := range list {
			val, err := evalText(tpl, fieldPath, placeholderFirst && i == 0)
			if err != nil {
				return nil, err
			}
			out[i] = val
		}
		return out, nil
	}
	evalEnv := func(src map[string]template, pathOf func(string) string) (map[string]model.Value, error) {
		if len(src) == 0 {
			return nil, nil
		}
		out := make(map[string]model.Value, len(src))
		for _, k := range slices.Sorted(maps.Keys(src)) {
			tpl := src[k]
			if offline {
				if tpl.hasSecret() {
					out[k] = model.Value{Secret: true}
				} else {
					out[k] = model.Value{Value: tpl.evalOffline(false)}
				}
				continue
			}
			val, isSec, err := tpl.eval(f.Ref.Name, in.Domain, in.Secrets, pathOf(k))
			if err != nil {
				return nil, err
			}
			out[k] = model.Value{Value: val, Secret: isSec}
		}
		return out, nil
	}

	app := model.App{
		Project:     f.Ref.Project,
		Environment: f.Ref.Environment,
		Name:        f.Ref.Name,
		Domain:      in.Domain,
		Routes:      cloneRoutes(f.routes),
	}
	for _, c := range f.containers {
		image := c.image
		if img := in.ContainerImages[c.name]; img != "" {
			image = img
		}
		ep, err := evalCmd(c.entrypoint, containerField(c.name, "entrypoint"), true)
		if err != nil {
			return model.App{}, err
		}
		cmd, err := evalCmd(c.command, containerField(c.name, "command"), false)
		if err != nil {
			return model.App{}, err
		}
		env, err := evalEnv(c.env, func(k string) string { return containerItemField(c.name, "env", k) })
		if err != nil {
			return model.App{}, err
		}
		out := model.Container{
			Name:       c.name,
			Image:      image,
			Entrypoint: ep,
			Command:    cmd,
			User:       c.user.Clone(),
			Port:       c.port,
			Replicas:   c.replicas,
			Env:        env,
			Volumes:    slices.Clone(c.volumes),
			Strategy:   c.strategy,
			StopDelay:  c.stopDelay,
		}
		if c.preStart != nil {
			psEp, err := evalCmd(c.preStart.entrypoint, containerField(c.name, "pre_start: entrypoint"), true)
			if err != nil {
				return model.App{}, err
			}
			psCmd, err := evalCmd(c.preStart.command, containerField(c.name, "pre_start: command"), false)
			if err != nil {
				return model.App{}, err
			}
			out.PreStart = &model.Command{
				Entrypoint: psEp,
				Command:    psCmd,
				User:       c.preStart.user.Clone(),
			}
		}
		if c.healthcheck != nil {
			hcCmd, err := evalCmd(c.healthcheck.command, containerField(c.name, "healthcheck: command"), true)
			if err != nil {
				return model.App{}, err
			}
			h := &model.Healthcheck{Command: hcCmd}
			if c.healthcheck.hasPath {
				p, err := evalText(c.healthcheck.path, containerField(c.name, "healthcheck: path"), true)
				if err != nil {
					return model.App{}, err
				}
				if p == "" {
					return model.App{}, FormatError(&model.ValidationError{Field: model.FieldHealthcheckPath, Target: c.name, Message: `"" doesn't start with a slash`})
				}
				h.Path = p
			}
			if c.healthcheck.hasHost {
				if offline && c.healthcheck.hasPath && c.healthcheck.host.firstDefaultHost() != "" {
					h.Host = ""
				} else {
					host, err := evalText(c.healthcheck.host, containerField(c.name, "healthcheck: host"), false)
					if err != nil {
						return model.App{}, err
					}
					if !c.healthcheck.hasPath {
						if c.healthcheck.command != nil {
							return model.App{}, FormatError(&model.ValidationError{Field: model.FieldHealthcheckHost, Target: c.name, Message: "only an HTTP healthcheck with path takes a host"})
						}
					} else if host == "" {
						return model.App{}, FormatError(&model.ValidationError{Field: model.FieldHealthcheckHost, Target: c.name, Message: model.CheckHost("").Error()})
					}
					h.Host = host
				}
			}
			out.Healthcheck = h
		}
		app.Containers = append(app.Containers, out)
	}
	for _, cr := range f.cron {
		image := cr.image
		if cr.from != "" {
			if img := in.ContainerImages[cr.from]; img != "" {
				image = img
			}
		} else if img := in.CronImages[cr.name]; img != "" {
			image = img
		}
		ep, err := evalCmd(cr.entrypoint, cronField(cr.name, "entrypoint"), true)
		if err != nil {
			return model.App{}, err
		}
		cmd, err := evalCmd(cr.command, cronField(cr.name, "command"), false)
		if err != nil {
			return model.App{}, err
		}
		env, err := evalEnv(cr.env, func(k string) string { return cronItemField(cr.name, "env", k) })
		if err != nil {
			return model.App{}, err
		}
		app.Cron = append(app.Cron, model.Cron{
			Name:       cr.name,
			Image:      image,
			Schedule:   cr.schedule,
			Entrypoint: ep,
			Command:    cmd,
			User:       cr.user.Clone(),
			Env:        env,
			Volumes:    slices.Clone(cr.volumes),
		})
	}
	if mounted := app.Volumes(); len(mounted) > 0 {
		if !offline && (in.DefaultStorage != "" || in.DefaultVolumeSize != nil) {
			app.VolumeSpecs = make([]model.VolumeSpec, 0, len(mounted))
			for _, name := range mounted {
				vs := f.volumeSpecs[name]
				vs.Name = name
				if vs.Storage == "" && in.DefaultStorage != "" {
					vs.Storage = in.DefaultStorage
				}
				if vs.SizeRaw == "" && in.DefaultVolumeSize != nil && vs.Storage != "" {
					if def := in.DefaultVolumeSize(vs.Storage); def != "" {
						n, err := model.ParseVolumeSize(def)
						if err != nil {
							return model.App{}, FormatError(&model.ValidationError{Field: model.FieldVolumeSize, Target: name, Message: err.Error()})
						}
						vs.SizeRaw = def
						vs.SizeBytes = n
					}
				}
				app.VolumeSpecs = append(app.VolumeSpecs, vs)
			}
		} else if len(f.volumeSpecs) > 0 {
			app.VolumeSpecs = make([]model.VolumeSpec, 0, len(f.volumeSpecs))
			for _, name := range mounted {
				if vs, ok := f.volumeSpecs[name]; ok {
					app.VolumeSpecs = append(app.VolumeSpecs, vs)
				}
			}
		}
	}
	return app, nil
}
