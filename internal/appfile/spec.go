package appfile

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/model"
)

func escapeTemplateLiteral(s string, hasNext bool) string {
	if !strings.ContainsRune(s, '$') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i := 0; i < len(s); {
		if s[i] != '$' {
			b.WriteByte(s[i])
			i++
			continue
		}
		j := i
		for j < len(s) && s[j] == '$' {
			j++
		}
		runLen := j - i
		needsEscape := runLen > 1 || (j < len(s) && s[j] == '{') || (j == len(s) && hasNext)
		if needsEscape {
			for k := 0; k < runLen; k++ {
				b.WriteString("$$")
			}
		} else {
			b.WriteByte('$')
		}
		i = j
	}
	return b.String()
}

func (t template) renderTemplate() string {
	var b strings.Builder
	for i, tok := range t {
		switch tok.kind {
		case tokenLiteral:
			b.WriteString(escapeTemplateLiteral(tok.value, i+1 < len(t)))
		case tokenSecret:
			b.WriteString("${secrets." + cmp.Or(tok.name, tok.value) + "}")
		case tokenDefaultHost:
			b.WriteString("${proxy." + tok.value + ".host}")
		}
	}
	return b.String()
}

func renderTemplateList(list []template) []string {
	if list == nil {
		return nil
	}
	out := make([]string, len(list))
	for i, tpl := range list {
		out[i] = tpl.renderTemplate()
	}
	return out
}

func formatUser(u *model.User) string {
	if u == nil {
		return ""
	}
	if u.Group != nil {
		return strconv.FormatInt(u.ID, 10) + ":" + strconv.FormatInt(*u.Group, 10)
	}
	return strconv.FormatInt(u.ID, 10)
}

// ToAppSpec converts a parsed app.yaml into a canonical model.AppSpec whose env
// values preserve ${secrets.<KEY>} and ${proxy.<route>.host} references.
func (f *File) ToAppSpec(containerImages, cronImages map[string]string) model.AppSpec {
	if f == nil {
		return model.AppSpec{}
	}
	spec := model.AppSpec{
		Project:     f.Ref.Project,
		Environment: f.Ref.Environment,
		Name:        f.Ref.Name,
		Routes:      cloneRoutes(f.routes),
	}
	for _, c := range f.containers {
		image := c.image
		if img := containerImages[c.name]; img != "" {
			image = img
		}
		var env map[string]string
		if len(c.env) > 0 {
			env = make(map[string]string, len(c.env))
			for k, tpl := range c.env {
				env[k] = tpl.renderTemplate()
			}
		}
		cs := model.ContainerSpec{
			Name:       c.name,
			Image:      image,
			Entrypoint: renderTemplateList(c.entrypoint),
			Command:    renderTemplateList(c.command),
			User:       formatUser(c.user),
			Port:       c.port,
			Replicas:   c.replicas,
			Env:        env,
			Volumes:    slices.Clone(c.volumes),
			Strategy:   c.strategy,
			StopDelay:  c.stopDelay,
		}
		if c.preStart != nil {
			cs.PreStart = &model.CommandSpec{
				Entrypoint: renderTemplateList(c.preStart.entrypoint),
				Command:    renderTemplateList(c.preStart.command),
				User:       formatUser(c.preStart.user),
			}
		}
		if c.healthcheck != nil {
			hc := &model.Healthcheck{
				Command: renderTemplateList(c.healthcheck.command),
			}
			if c.healthcheck.hasPath {
				hc.Path = c.healthcheck.path.renderTemplate()
			}
			if c.healthcheck.hasHost {
				hc.Host = c.healthcheck.host.renderTemplate()
			}
			cs.Healthcheck = hc
		}
		spec.Containers = append(spec.Containers, cs)
	}
	for _, cr := range f.cron {
		image := cr.image
		if cr.from != "" {
			if img := containerImages[cr.from]; img != "" {
				image = img
			}
		} else if img := cronImages[cr.name]; img != "" {
			image = img
		}
		var env map[string]string
		if len(cr.env) > 0 {
			env = make(map[string]string, len(cr.env))
			for k, tpl := range cr.env {
				env[k] = tpl.renderTemplate()
			}
		}
		spec.Cron = append(spec.Cron, model.CronSpec{
			Name:       cr.name,
			Image:      image,
			Schedule:   cr.schedule,
			Entrypoint: renderTemplateList(cr.entrypoint),
			Command:    renderTemplateList(cr.command),
			User:       formatUser(cr.user),
			Env:        env,
			Volumes:    slices.Clone(cr.volumes),
		})
	}
	if len(f.volumeSpecs) > 0 {
		for _, name := range slices.Sorted(maps.Keys(f.volumeSpecs)) {
			spec.VolumeSpecs = append(spec.VolumeSpecs, f.volumeSpecs[name])
		}
	}
	for _, s := range f.Secrets {
		if s.Name != "" && s.StoreKey != "" && s.Name != s.StoreKey {
			if spec.Secrets == nil {
				spec.Secrets = map[string]string{}
			}
			spec.Secrets[s.Name] = s.StoreKey
		}
	}
	return spec.Normalize()
}

// ResolveSpec compiles and validates a canonical model.AppSpec into a runtime
// model.App and returns the sorted list of all referenced secret keys (from
// env templates and pull credentials). When in.Secrets is nil, env secret
// values are left empty and pull credential passwords use a placeholder.
func ResolveSpec(spec model.AppSpec, in ResolveInput) (model.App, []string, error) {
	if err := model.CheckName(spec.Project); err != nil {
		return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldProject, Message: err.Error()})
	}
	if err := model.CheckName(spec.Environment); err != nil {
		return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldEnvironment, Message: err.Error()})
	}
	if err := model.CheckName(spec.Name); err != nil {
		return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldName, Message: err.Error()})
	}

	routesByName := make(map[string]model.Route, len(spec.Routes))
	for _, r := range spec.Routes {
		routesByName[r.Name] = r
	}
	comp := &compiler{
		ref:         Ref{Project: spec.Project, Environment: spec.Environment, Name: spec.Name},
		routes:      routesByName,
		remaps:      spec.Secrets,
		usedSecrets: map[string]string{},
	}

	f := &File{
		Ref:         spec.Ref(),
		routes:      cloneRoutes(spec.Routes),
		volumeSpecs: make(map[string]model.VolumeSpec, len(spec.VolumeSpecs)),
	}
	for alias, storeKey := range spec.Secrets {
		if err := model.CheckEnvName(alias); err != nil {
			return model.App{}, nil, fmt.Errorf("secrets: %q: %w", alias, err)
		}
		if strings.TrimSpace(storeKey) == "" || len(storeKey) > 253 {
			return model.App{}, nil, fmt.Errorf("secrets: %s: store key must be 1..253 characters", alias)
		}
	}
	for _, vs := range spec.VolumeSpecs {
		if vs.Name == "" {
			return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldVolumes, Message: "volume name is required"})
		}
		if _, dup := f.volumeSpecs[vs.Name]; dup {
			return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldVolumes, Target: vs.Name, Message: "is listed twice"})
		}
		if vs.SizeRaw != "" && vs.SizeBytes == 0 {
			n, err := model.ParseVolumeSize(vs.SizeRaw)
			if err != nil {
				return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldVolumeSize, Target: vs.Name, Message: err.Error()})
			}
			vs.SizeBytes = n
		}
		f.volumeSpecs[vs.Name] = vs
	}

	for _, c := range spec.Containers {
		var u *model.User
		if c.User != "" {
			parsed, err := model.ParseUser(c.User)
			if err != nil {
				return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldUser, Target: c.Name, Message: err.Error()})
			}
			u = parsed
		}
		ep, err := comp.compileList(containerField(c.Name, "entrypoint"), c.Entrypoint)
		if err != nil {
			return model.App{}, nil, err
		}
		cmd, err := comp.compileList(containerField(c.Name, "command"), c.Command)
		if err != nil {
			return model.App{}, nil, err
		}
		var env map[string]template
		if len(c.Env) > 0 {
			env = make(map[string]template, len(c.Env))
			for _, k := range slices.Sorted(maps.Keys(c.Env)) {
				tpl, err := comp.compile(containerItemField(c.Name, "env", k), c.Env[k], true)
				if err != nil {
					return model.App{}, nil, err
				}
				env[k] = tpl
			}
		}
		cc := compiledContainer{
			name:       c.Name,
			image:      c.Image,
			entrypoint: ep,
			command:    cmd,
			user:       u,
			port:       c.Port,
			replicas:   c.Replicas,
			env:        env,
			volumes:    slices.Clone(c.Volumes),
			strategy:   c.Strategy,
			stopDelay:  c.StopDelay,
		}
		if c.PreStart != nil {
			var psUser *model.User
			if c.PreStart.User != "" {
				parsed, err := model.ParseUser(c.PreStart.User)
				if err != nil {
					return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldPreStartUser, Target: c.Name, Message: err.Error()})
				}
				psUser = parsed
			}
			psEp, err := comp.compileList(containerField(c.Name, "pre_start: entrypoint"), c.PreStart.Entrypoint)
			if err != nil {
				return model.App{}, nil, err
			}
			psCmd, err := comp.compileList(containerField(c.Name, "pre_start: command"), c.PreStart.Command)
			if err != nil {
				return model.App{}, nil, err
			}
			cc.preStart = &compiledCommand{entrypoint: psEp, command: psCmd, user: psUser}
		}
		if c.Healthcheck != nil {
			hcCmd, err := comp.compileList(containerField(c.Name, "healthcheck: command"), c.Healthcheck.Command)
			if err != nil {
				return model.App{}, nil, err
			}
			ch := &compiledHealthcheck{command: hcCmd}
			if c.Healthcheck.Path != "" {
				p, err := comp.compile(containerField(c.Name, "healthcheck: path"), c.Healthcheck.Path, false)
				if err != nil {
					return model.App{}, nil, err
				}
				ch.hasPath = true
				ch.path = p
			}
			if c.Healthcheck.Host != "" {
				h, err := comp.compile(containerField(c.Name, "healthcheck: host"), c.Healthcheck.Host, false)
				if err != nil {
					return model.App{}, nil, err
				}
				ch.hasHost = true
				ch.host = h
			}
			cc.healthcheck = ch
		}
		f.containers = append(f.containers, cc)
	}

	for _, cr := range spec.Cron {
		var u *model.User
		if cr.User != "" {
			parsed, err := model.ParseUser(cr.User)
			if err != nil {
				return model.App{}, nil, FormatError(&model.ValidationError{Field: model.FieldCronUser, Target: cr.Name, Message: err.Error()})
			}
			u = parsed
		}
		ep, err := comp.compileList(cronField(cr.Name, "entrypoint"), cr.Entrypoint)
		if err != nil {
			return model.App{}, nil, err
		}
		cmd, err := comp.compileList(cronField(cr.Name, "command"), cr.Command)
		if err != nil {
			return model.App{}, nil, err
		}
		var env map[string]template
		if len(cr.Env) > 0 {
			env = make(map[string]template, len(cr.Env))
			for _, k := range slices.Sorted(maps.Keys(cr.Env)) {
				tpl, err := comp.compile(cronItemField(cr.Name, "env", k), cr.Env[k], true)
				if err != nil {
					return model.App{}, nil, err
				}
				env[k] = tpl
			}
		}
		f.cron = append(f.cron, compiledCron{
			name:       cr.Name,
			image:      cr.Image,
			schedule:   cr.Schedule,
			entrypoint: ep,
			command:    cmd,
			user:       u,
			env:        env,
			volumes:    slices.Clone(cr.Volumes),
		})
	}

	keySet := map[string]struct{}{}
	for _, storeKey := range comp.usedSecrets {
		keySet[storeKey] = struct{}{}
	}
	var regCreds []model.RegistryAuth
	for _, pc := range spec.PullCredentials {
		if strings.TrimSpace(pc.Server) == "" {
			return model.App{}, nil, errors.New("pull credential server is required")
		}
		if strings.TrimSpace(pc.Username) == "" {
			return model.App{}, nil, fmt.Errorf("pull credential for %s: username is required", pc.Server)
		}
		if strings.TrimSpace(pc.PasswordSecret) == "" {
			return model.App{}, nil, fmt.Errorf("pull credential for %s: password_secret is required", pc.Server)
		}
		if err := model.CheckEnvName(pc.PasswordSecret); err != nil {
			return model.App{}, nil, fmt.Errorf("pull credential for %s: invalid secret key %q: %w", pc.Server, pc.PasswordSecret, err)
		}
		keySet[pc.PasswordSecret] = struct{}{}
		pw := "placeholder"
		if in.Secrets != nil {
			val, ok := in.Secrets[pc.PasswordSecret]
			if !ok {
				return model.App{}, nil, fmt.Errorf("pull credential for %s: missing secret %q", pc.Server, pc.PasswordSecret)
			}
			pw = val
		}
		regCreds = append(regCreds, model.RegistryAuth{
			Server:   pc.Server,
			Username: pc.Username,
			Password: pw,
		})
	}

	app, err := f.Resolve(in)
	if err != nil {
		return model.App{}, nil, err
	}
	app.RegistryCredentials = regCreds
	if err := app.Check(); err != nil {
		return model.App{}, nil, FormatError(err)
	}

	keys := slices.Sorted(maps.Keys(keySet))
	return app, keys, nil
}

// ExportYAML serializes a canonical model.AppSpec into a deterministic app.yaml
// (version 1.0), preserving ${secrets.<KEY>} references.
func ExportYAML(spec model.AppSpec) ([]byte, error) {
	norm := spec.Normalize()
	if err := model.CheckName(norm.Project); err != nil {
		return nil, fmt.Errorf("project: %w", err)
	}
	if err := model.CheckName(norm.Environment); err != nil {
		return nil, fmt.Errorf("environment: %w", err)
	}
	if err := model.CheckName(norm.Name); err != nil {
		return nil, fmt.Errorf("name: %w", err)
	}

	root := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	addKV := func(parent *yaml.Node, key string, val *yaml.Node) {
		parent.Content = append(parent.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
			val,
		)
	}
	strNode := func(v string) *yaml.Node {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v}
	}
	intNode := func(v int) *yaml.Node {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.Itoa(v)}
	}
	boolNode := func(v bool) *yaml.Node {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(v)}
	}
	seqNode := func(items []string) *yaml.Node {
		n := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
		for _, item := range items {
			n.Content = append(n.Content, strNode(item))
		}
		return n
	}
	mapStrNode := func(m map[string]string) *yaml.Node {
		n := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, k := range slices.Sorted(maps.Keys(m)) {
			addKV(n, k, strNode(m[k]))
		}
		return n
	}
	volMountsNode := func(vs []model.Volume) *yaml.Node {
		n := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		sorted := slices.Clone(vs)
		slices.SortFunc(sorted, func(a, b model.Volume) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, v := range sorted {
			addKV(n, v.Name, strNode(v.Path))
		}
		return n
	}

	verNode := strNode(Version)
	verNode.Style = yaml.DoubleQuotedStyle
	addKV(root, "version", verNode)
	addKV(root, "project", strNode(norm.Project))
	addKV(root, "environment", strNode(norm.Environment))
	addKV(root, "name", strNode(norm.Name))

	if len(norm.Containers) > 0 {
		cm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, c := range norm.Containers {
			cn := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			addKV(cn, "image", strNode(c.Image))
			if len(c.Entrypoint) > 0 {
				addKV(cn, "entrypoint", seqNode(c.Entrypoint))
			}
			if len(c.Command) > 0 {
				addKV(cn, "command", seqNode(c.Command))
			}
			if c.User != "" {
				u := strNode(c.User)
				u.Style = yaml.DoubleQuotedStyle
				addKV(cn, "user", u)
			}
			if c.Port != 0 {
				addKV(cn, "port", intNode(c.Port))
			}
			if c.Replicas > 0 {
				addKV(cn, "replicas", intNode(c.Replicas))
			}
			if len(c.Env) > 0 {
				addKV(cn, "env", mapStrNode(c.Env))
			}
			if len(c.Volumes) > 0 {
				addKV(cn, "volumes", volMountsNode(c.Volumes))
			}
			if c.PreStart != nil {
				ps := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				if len(c.PreStart.Entrypoint) > 0 {
					addKV(ps, "entrypoint", seqNode(c.PreStart.Entrypoint))
				}
				if len(c.PreStart.Command) > 0 {
					addKV(ps, "command", seqNode(c.PreStart.Command))
				}
				if c.PreStart.User != "" {
					u := strNode(c.PreStart.User)
					u.Style = yaml.DoubleQuotedStyle
					addKV(ps, "user", u)
				}
				addKV(cn, "pre_start", ps)
			}
			if c.Healthcheck != nil {
				if c.Healthcheck.Path != "" && c.Healthcheck.Host == "" && len(c.Healthcheck.Command) == 0 {
					addKV(cn, "healthcheck", strNode(c.Healthcheck.Path))
				} else {
					hc := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
					if c.Healthcheck.Path != "" {
						addKV(hc, "path", strNode(c.Healthcheck.Path))
					}
					if c.Healthcheck.Host != "" {
						addKV(hc, "host", strNode(c.Healthcheck.Host))
					}
					if len(c.Healthcheck.Command) > 0 {
						addKV(hc, "command", seqNode(c.Healthcheck.Command))
					}
					addKV(cn, "healthcheck", hc)
				}
			}
			switch c.Strategy {
			case model.StrategyRolling:
				addKV(cn, "rolling", boolNode(true))
			case model.StrategyRecreate:
				addKV(cn, "rolling", boolNode(false))
			}
			defaultDelay := 0
			if c.Port != 0 {
				defaultDelay = defaultStopDelay
			}
			if c.StopDelay != defaultDelay {
				addKV(cn, "stop_delay", intNode(c.StopDelay))
			}
			addKV(cm, c.Name, cn)
		}
		addKV(root, "containers", cm)
	}

	if len(norm.Cron) > 0 {
		crm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, cr := range norm.Cron {
			cn := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			addKV(cn, "image", strNode(cr.Image))
			s := strNode(cr.Schedule)
			s.Style = yaml.DoubleQuotedStyle
			addKV(cn, "schedule", s)
			if len(cr.Entrypoint) > 0 {
				addKV(cn, "entrypoint", seqNode(cr.Entrypoint))
			}
			if len(cr.Command) > 0 {
				addKV(cn, "command", seqNode(cr.Command))
			}
			if cr.User != "" {
				u := strNode(cr.User)
				u.Style = yaml.DoubleQuotedStyle
				addKV(cn, "user", u)
			}
			if len(cr.Env) > 0 {
				addKV(cn, "env", mapStrNode(cr.Env))
			}
			if len(cr.Volumes) > 0 {
				addKV(cn, "volumes", volMountsNode(cr.Volumes))
			}
			addKV(crm, cr.Name, cn)
		}
		addKV(root, "cron", crm)
	}

	if len(norm.Routes) > 0 {
		pm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, r := range norm.Routes {
			rn := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			if r.DefaultHost {
				addKV(rn, "default_host", boolNode(true))
			} else if r.Host != "" {
				addKV(rn, "host", strNode(r.Host))
			}
			if len(r.Paths) == 1 && r.Paths[0].Path == "/" {
				addKV(rn, "to", strNode(r.Paths[0].Container))
			} else if len(r.Paths) > 0 {
				pathsNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				for _, p := range r.Paths {
					addKV(pathsNode, p.Path, strNode(p.Container))
				}
				addKV(rn, "paths", pathsNode)
			}
			addKV(pm, r.Name, rn)
		}
		addKV(root, "proxy", pm)
	}

	if len(norm.VolumeSpecs) > 0 {
		vm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, vs := range norm.VolumeSpecs {
			if vs.SizeRaw == "" && vs.Storage == "" {
				continue
			}
			vn := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			if vs.SizeRaw != "" {
				addKV(vn, "size", strNode(vs.SizeRaw))
			}
			if vs.Storage != "" {
				addKV(vn, "storage", strNode(vs.Storage))
			}
			addKV(vm, vs.Name, vn)
		}
		if len(vm.Content) > 0 {
			addKV(root, "volumes", vm)
		}
	}

	if len(norm.Secrets) > 0 {
		addKV(root, "secrets", mapStrNode(norm.Secrets))
	}

	var buf strings.Builder
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(root); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return []byte(buf.String()), nil
}
