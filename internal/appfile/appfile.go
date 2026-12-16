package appfile

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/strictyaml"
)

const FileName = "app.yaml"

func EnvironmentFileName(environment string) string {
	return "app." + environment + ".yaml"
}

const defaultStopDelay = 5

const (
	Version        = "1.0"
	supportedMajor = "1"
	supportedMinor = 0
)

type File struct {
	Ref             model.AppRef
	ContainerBuilds map[string]Build
	CronBuilds      map[string]Build
	CronFrom        map[string]string
	Secrets         []SecretRef
	Dir             string

	containers  []compiledContainer
	cron        []compiledCron
	routes      []model.Route
	volumeSpecs map[string]model.VolumeSpec
}

// HasUnpinnedVolumes reports whether any mounted volume omits an explicit storage backend.
func (f *File) HasUnpinnedVolumes() bool {
	if f == nil {
		return false
	}
	check := func(vs []model.Volume) bool {
		for _, v := range vs {
			if v.Name != "" && f.volumeSpecs[v.Name].Storage == "" {
				return true
			}
		}
		return false
	}
	for _, c := range f.containers {
		if check(c.volumes) {
			return true
		}
	}
	for _, cr := range f.cron {
		if check(cr.volumes) {
			return true
		}
	}
	return false
}

type Build struct {
	Dockerfile string
	Railpack   string
}

type build struct {
	present    bool
	Dockerfile strictString
	Railpack   strictString
}

type command struct {
	Entrypoint commandList `yaml:"entrypoint"`
	Command    commandList `yaml:"command"`
	User       userValue   `yaml:"user"`
}

func safeTag(tag string) string {
	if tag == "" {
		return "empty"
	}
	if len(tag) > 100 || strings.ContainsFunc(tag, func(r rune) bool { return unicode.IsControl(r) || r > unicode.MaxASCII }) {
		return fmt.Sprintf("%.100q", tag)
	}
	return tag
}

func yamlTypeError(line int, tag, into string) error {
	return yamlLineError(line, fmt.Sprintf("cannot unmarshal %s into %s", safeTag(tag), into))
}

func yamlLineError(line int, msg string) error {
	if line > 0 {
		return fmt.Errorf("line %d: %s", line, msg)
	}
	return errors.New(msg)
}

type strictString struct {
	set   bool
	value string
}

func unmarshalStrictString(value *yaml.Node, into string) (strictString, error) {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		return strictString{}, nil
	}
	if v.Kind != yaml.ScalarNode || v.Tag != "!!str" {
		return strictString{}, yamlTypeError(line, v.Tag, into)
	}
	return strictString{set: true, value: v.Value}, nil
}

func nodeTag(n *yaml.Node) string {
	if n == nil {
		return ""
	}
	return n.Tag
}

func unmarshalNonEmptyString(value *yaml.Node, into, emptyMsg string) (strictString, error) {
	s, err := unmarshalStrictString(value, into)
	if err != nil {
		return strictString{}, err
	}
	if s.set && s.value == "" {
		return strictString{}, yamlLineError(value.Line, emptyMsg)
	}
	return s, nil
}

type imageString struct {
	strictString
}

func (img *imageString) UnmarshalYAML(value *yaml.Node) error {
	s, err := unmarshalNonEmptyString(value, "an image name", "image can't be empty")
	if err != nil {
		return err
	}
	img.strictString = s
	return nil
}

type hostString struct {
	strictString
}

func (h *hostString) UnmarshalYAML(value *yaml.Node) error {
	s, err := unmarshalStrictString(value, "a host name")
	if err != nil {
		return err
	}
	h.strictString = s
	return nil
}

func unmarshalNonEmptyStringMap(value *yaml.Node, mapInto, valInto, emptyMsg string) (map[string]strictString, error) {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		return nil, nil
	}
	if v.Kind != yaml.MappingNode {
		return nil, yamlTypeError(line, v.Tag, mapInto)
	}
	out := make(map[string]strictString)
	err := decodeStrictMap(v, func(_ int, key string, val *yaml.Node) error {
		s, err := unmarshalNonEmptyString(val, valInto, emptyMsg)
		if err != nil {
			return err
		}
		out[key] = s
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type volumeMap map[string]strictString

func (m *volumeMap) UnmarshalYAML(value *yaml.Node) error {
	out, err := unmarshalNonEmptyStringMap(value, "a map of volumes", "a mount path", "mount path can't be empty")
	if err != nil {
		return err
	}
	*m = out
	return nil
}

type volumeSpecEntry struct {
	present bool
	Size    strictString
	Storage strictString
}

func (v *volumeSpecEntry) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	n := aliased(value)
	if n == nil || (n.Kind == yaml.ScalarNode && n.Tag == "!!null") {
		*v = volumeSpecEntry{}
		return nil
	}
	if n.Kind != yaml.MappingNode {
		return yamlTypeError(line, n.Tag, "a volume")
	}
	out := volumeSpecEntry{present: true}
	err := decodeStrictMap(n, func(keyLine int, key string, val *yaml.Node) error {
		switch key {
		case "size":
			s, err := unmarshalNonEmptyString(val, "a volume size", "size can't be empty")
			if err != nil {
				return err
			}
			out.Size = s
		case "storage":
			s, err := unmarshalNonEmptyString(val, "a storage backend name", "storage can't be empty")
			if err != nil {
				return err
			}
			out.Storage = s
		default:
			return yamlLineError(keyLine, fmt.Sprintf("field %s not found in volume", safeLabel(key)))
		}
		return nil
	})
	if err != nil {
		return err
	}
	*v = out
	return nil
}

type volumeSpecMap map[string]*volumeSpecEntry

func (m *volumeSpecMap) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*m = nil
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlTypeError(line, v.Tag, "a map of volumes")
	}
	out := make(volumeSpecMap)
	err := decodeStrictMap(v, func(_ int, key string, val *yaml.Node) error {
		var entry volumeSpecEntry
		if err := entry.UnmarshalYAML(val); err != nil {
			return err
		}
		if entry.present {
			out[key] = &entry
		} else {
			out[key] = nil
		}
		return nil
	})
	if err != nil {
		return err
	}
	*m = out
	return nil
}

type userValue struct {
	set bool
	raw string
}

func (u *userValue) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*u = userValue{}
		return nil
	}
	if v.Kind != yaml.ScalarNode || (v.Tag != "!!str" && v.Tag != "!!int") {
		return yamlTypeError(line, v.Tag, "a user ID")
	}
	*u = userValue{set: true, raw: v.Value}
	return nil
}

type commandList []string

func (c *commandList) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*c = nil
		return nil
	}
	if v.Kind != yaml.SequenceNode {
		return yamlTypeError(line, v.Tag, "a list of command arguments")
	}
	out := make([]string, 0, len(v.Content))
	for _, item := range v.Content {
		elem := aliased(item)
		if elem == nil || elem.Kind != yaml.ScalarNode || elem.Tag == "!!null" {
			return yamlTypeError(item.Line, nodeTag(elem), "a command argument")
		}
		out = append(out, elem.Value)
	}
	*c = out
	return nil
}

func decodeStrictMap(v *yaml.Node, handle func(keyLine int, key string, val *yaml.Node) error) error {
	pairs, err := (&merger{flat: map[*yaml.Node][]*yaml.Node{}}).flatten(v)
	if err != nil {
		return err
	}
	for i := 0; i+1 < len(pairs); i += 2 {
		k := aliased(pairs[i])
		if k == nil || k.Kind != yaml.ScalarNode || k.Tag != "!!str" {
			return yamlTypeError(pairs[i].Line, nodeTag(k), "a field name")
		}
		if err := handle(pairs[i].Line, k.Value, pairs[i+1]); err != nil {
			return err
		}
	}
	return nil
}

func (b *build) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*b = build{}
		return nil
	}
	if v.Kind == yaml.ScalarNode && v.Tag == "!!str" {
		if v.Value == "" {
			return yamlLineError(line, "build directory can't be empty")
		}
		*b = build{present: true, Dockerfile: strictString{set: true, value: v.Value}}
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlTypeError(line, v.Tag, "a build directory or map")
	}
	out := build{present: true}
	err := decodeStrictMap(v, func(keyLine int, key string, val *yaml.Node) error {
		switch key {
		case "dockerfile":
			s, err := unmarshalNonEmptyString(val, "a build directory", "dockerfile directory can't be empty")
			if err != nil {
				return err
			}
			out.Dockerfile = s
		case "railpack":
			s, err := unmarshalNonEmptyString(val, "a build directory", "railpack directory can't be empty")
			if err != nil {
				return err
			}
			out.Railpack = s
		default:
			return yamlLineError(keyLine, fmt.Sprintf("field %s not found in build", safeLabel(key)))
		}
		return nil
	})
	if err != nil {
		return err
	}
	*b = out
	return nil
}

type healthcheck struct {
	present bool
	Path    strictString
	Host    hostString
	Command commandList
}

func (h *healthcheck) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*h = healthcheck{}
		return nil
	}
	if v.Kind == yaml.ScalarNode && v.Tag == "!!str" {
		if v.Value == "" {
			return yamlLineError(line, "healthcheck path can't be empty")
		}
		*h = healthcheck{present: true, Path: strictString{set: true, value: v.Value}}
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlTypeError(line, v.Tag, "a healthcheck")
	}
	out := healthcheck{present: true}
	err := decodeStrictMap(v, func(keyLine int, key string, val *yaml.Node) error {
		switch key {
		case "path":
			s, err := unmarshalStrictString(val, "a healthcheck path")
			if err != nil {
				return err
			}
			out.Path = s
		case "host":
			if err := out.Host.UnmarshalYAML(val); err != nil {
				return err
			}
		case "command":
			if err := out.Command.UnmarshalYAML(val); err != nil {
				return err
			}
		default:
			return yamlLineError(keyLine, fmt.Sprintf("field %s not found in healthcheck", safeLabel(key)))
		}
		return nil
	})
	if err != nil {
		return err
	}
	*h = out
	return nil
}

type routeHostString struct {
	strictString
}

func (h *routeHostString) UnmarshalYAML(value *yaml.Node) error {
	s, err := unmarshalNonEmptyString(value, "a host name", "host can't be empty")
	if err != nil {
		return err
	}
	h.strictString = s
	return nil
}

type targetString struct {
	strictString
}

func (t *targetString) UnmarshalYAML(value *yaml.Node) error {
	s, err := unmarshalNonEmptyString(value, "a container name", "target container can't be empty")
	if err != nil {
		return err
	}
	t.strictString = s
	return nil
}

type pathMap map[string]strictString

func (m *pathMap) UnmarshalYAML(value *yaml.Node) error {
	out, err := unmarshalNonEmptyStringMap(value, "a map of paths", "a container name", "target container can't be empty")
	if err != nil {
		return err
	}
	*m = out
	return nil
}

type fromString struct {
	strictString
}

func (f *fromString) UnmarshalYAML(value *yaml.Node) error {
	s, err := unmarshalNonEmptyString(value, "a container name", "from can't be empty")
	if err != nil {
		return err
	}
	f.strictString = s
	return nil
}

type scheduleString struct {
	strictString
}

func (sc *scheduleString) UnmarshalYAML(value *yaml.Node) error {
	s, err := unmarshalNonEmptyString(value, "a cron schedule", "schedule can't be empty")
	if err != nil {
		return err
	}
	sc.strictString = s
	return nil
}

type secretMap map[string]strictString

func (m *secretMap) UnmarshalYAML(value *yaml.Node) error {
	out, err := unmarshalNonEmptyStringMap(value, "a map of secrets", "a secret store key", "secret store key can't be empty")
	if err != nil {
		return err
	}
	*m = out
	return nil
}

type envMap struct {
	cleared bool
	values  map[string]yaml.Node
}

func (e *envMap) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*e = envMap{cleared: true}
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlTypeError(line, v.Tag, "a map of environment variables")
	}
	out := make(map[string]yaml.Node)
	err := decodeStrictMap(v, func(_ int, key string, val *yaml.Node) error {
		out[key] = *val
		return nil
	})
	if err != nil {
		return err
	}
	*e = envMap{values: out}
	return nil
}

type cronVolumes struct {
	cleared bool
	values  map[string]strictString
}

func (m *cronVolumes) UnmarshalYAML(value *yaml.Node) error {
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*m = cronVolumes{cleared: true}
		return nil
	}
	out, err := unmarshalNonEmptyStringMap(value, "a map of volumes", "a mount path", "mount path can't be empty")
	if err != nil {
		return err
	}
	*m = cronVolumes{values: out}
	return nil
}

type cronJob struct {
	present    bool
	From       fromString
	Build      *build
	Image      imageString
	Schedule   scheduleString
	Entrypoint commandList
	Command    commandList
	User       userValue
	Env        envMap
	Volumes    cronVolumes
}

func (j *cronJob) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*j = cronJob{}
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlTypeError(line, v.Tag, "a cron job")
	}
	out := cronJob{present: true}
	err := decodeStrictMap(v, func(keyLine int, key string, val *yaml.Node) error {
		switch key {
		case "from":
			return out.From.UnmarshalYAML(val)
		case "build":
			var b build
			if err := b.UnmarshalYAML(val); err != nil {
				return err
			}
			out.Build = &b
			return nil
		case "image":
			return out.Image.UnmarshalYAML(val)
		case "schedule":
			return out.Schedule.UnmarshalYAML(val)
		case "entrypoint":
			return out.Entrypoint.UnmarshalYAML(val)
		case "command":
			return out.Command.UnmarshalYAML(val)
		case "user":
			return out.User.UnmarshalYAML(val)
		case "env":
			return out.Env.UnmarshalYAML(val)
		case "volumes":
			return out.Volumes.UnmarshalYAML(val)
		default:
			return yamlLineError(keyLine, fmt.Sprintf("field %s not found in cron job", safeLabel(key)))
		}
	})
	if err != nil {
		return err
	}
	*j = out
	return nil
}

type route struct {
	Host        routeHostString `yaml:"host"`
	DefaultHost *bool           `yaml:"default_host"`
	To          targetString    `yaml:"to"`
	Paths       pathMap         `yaml:"paths"`
}

type file struct {
	Version     yaml.Node `yaml:"version"`
	Project     string    `yaml:"project"`
	Environment string    `yaml:"environment"`
	Name        string    `yaml:"name"`
	Containers  map[string]*struct {
		Build       *build       `yaml:"build"`
		Image       imageString  `yaml:"image"`
		Entrypoint  commandList  `yaml:"entrypoint"`
		Command     commandList  `yaml:"command"`
		User        userValue    `yaml:"user"`
		Port        *int         `yaml:"port"`
		Replicas    *int         `yaml:"replicas"`
		Env         envMap       `yaml:"env"`
		Volumes     volumeMap    `yaml:"volumes"`
		PreStart    *command     `yaml:"pre_start"`
		Healthcheck *healthcheck `yaml:"healthcheck"`
		Rolling     *bool        `yaml:"rolling"`
		StopDelay   *int         `yaml:"stop_delay"`
	} `yaml:"containers"`
	Cron    map[string]*cronJob `yaml:"cron"`
	Proxy   map[string]*route   `yaml:"proxy"`
	Volumes volumeSpecMap       `yaml:"volumes"`
	Build   yaml.Node           `yaml:"build"`
	Secrets secretMap           `yaml:"secrets"`
}

func CheckName(name string) error {
	return model.CheckName(name)
}

type formattedError struct {
	text  string
	cause error
}

func (e formattedError) Error() string { return e.text }
func (e formattedError) Unwrap() error { return e.cause }

func FormatError(err error) error {
	if err == nil {
		return nil
	}
	var ves []*model.ValidationError
	budget := 256
	collectValidationErrors(err, &ves, &budget)
	if len(ves) == 0 {
		return err
	}
	if len(ves) == 1 {
		if ve, ok := err.(*model.ValidationError); ok && ve == ves[0] {
			return formattedError{text: formatValidationError(ve), cause: err}
		}
	}
	text := err.Error()
	end := len(text)
	changed := false
	for i := len(ves) - 1; i >= 0; i-- {
		ve := ves[i]
		orig, repl := ve.Error(), formatValidationError(ve)
		if orig == "" {
			continue
		}
		idx := strings.LastIndex(text[:end], orig)
		if idx < 0 {
			continue
		}
		if repl != orig {
			text = text[:idx] + repl + text[idx+len(orig):]
			changed = true
		}
		end = idx
	}
	if !changed {
		return err
	}
	return formattedError{text: text, cause: err}
}

func collectValidationErrors(err error, out *[]*model.ValidationError, budget *int) {
	if err == nil || *budget <= 0 {
		return
	}
	*budget--
	if _, ok := err.(formattedError); ok {
		return
	}
	if ve, ok := err.(*model.ValidationError); ok {
		if ve != nil {
			*out = append(*out, ve)
		}
		return
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			collectValidationErrors(child, out, budget)
		}
		return
	}
	if next := errors.Unwrap(err); next != nil {
		collectValidationErrors(next, out, budget)
	}
}

func formatValidationError(ve *model.ValidationError) string {
	var prefix string
	switch ve.Field {
	case model.FieldProject:
		if ve.Missing {
			return ve.Message
		}
		prefix = "project"
	case model.FieldEnvironment:
		if ve.Missing {
			return ve.Message
		}
		prefix = "environment"
	case model.FieldName:
		if ve.Missing {
			return ve.Message
		}
		prefix = "name"
	case model.FieldContainers:
		if ve.Missing {
			return "give at least one container or cron job"
		}
		prefix = "containers"
	case model.FieldImage:
		prefix = containerField(ve.Target, "image")
	case model.FieldEntrypoint:
		prefix = containerField(ve.Target, "entrypoint")
	case model.FieldCommand:
		prefix = containerField(ve.Target, "command")
	case model.FieldUser:
		prefix = containerField(ve.Target, "user")
	case model.FieldPort:
		prefix = containerField(ve.Target, "port")
	case model.FieldRoutes:
		if ve.Target == "" {
			prefix = "proxy"
		} else {
			prefix = "proxy: " + safeLabel(ve.Target)
		}
	case model.FieldRouteHost:
		prefix = routeField(ve.Target, "host")
	case model.FieldRouteDefaultHost:
		prefix = routeField(ve.Target, "default_host")
	case model.FieldRoutePaths:
		prefix = routeItemField(ve.Target, "paths", ve.Item)
	case model.FieldReplicas:
		prefix = containerField(ve.Target, "replicas")
	case model.FieldEnv:
		prefix = containerItemField(ve.Target, "env", ve.Item)
	case model.FieldVolumes:
		prefix = containerItemField(ve.Target, "volumes", ve.Item)
	case model.FieldStrategy:
		prefix = containerField(ve.Target, "rolling")
	case model.FieldPreStart:
		prefix = containerField(ve.Target, "pre_start")
	case model.FieldPreStartEntrypoint:
		prefix = containerField(ve.Target, "pre_start: entrypoint")
	case model.FieldPreStartCommand:
		prefix = containerField(ve.Target, "pre_start: command")
	case model.FieldPreStartUser:
		prefix = containerField(ve.Target, "pre_start: user")
	case model.FieldCron:
		if ve.Target == "" {
			prefix = "cron"
		} else {
			prefix = "cron: " + safeLabel(ve.Target)
		}
	case model.FieldCronImage:
		prefix = cronField(ve.Target, "image")
	case model.FieldCronSchedule:
		prefix = cronField(ve.Target, "schedule")
	case model.FieldCronEntrypoint:
		prefix = cronField(ve.Target, "entrypoint")
	case model.FieldCronCommand:
		prefix = cronField(ve.Target, "command")
	case model.FieldCronUser:
		prefix = cronField(ve.Target, "user")
	case model.FieldCronEnv:
		prefix = cronItemField(ve.Target, "env", ve.Item)
	case model.FieldCronVolumes:
		prefix = cronItemField(ve.Target, "volumes", ve.Item)
	case model.FieldHealthcheck:
		prefix = containerField(ve.Target, "healthcheck")
	case model.FieldHealthcheckPath:
		prefix = containerField(ve.Target, "healthcheck: path")
	case model.FieldHealthcheckCommand:
		prefix = containerField(ve.Target, "healthcheck: command")
	case model.FieldHealthcheckHost:
		prefix = containerField(ve.Target, "healthcheck: host")
	case model.FieldStopDelay:
		prefix = containerField(ve.Target, "stop_delay")
	case model.FieldVolumeSpec:
		if ve.Target == "" {
			prefix = "volumes"
		} else {
			prefix = "volumes: " + safeLabel(ve.Target)
		}
	case model.FieldVolumeSize:
		prefix = volumeField(ve.Target, "size")
	case model.FieldVolumeStorage:
		prefix = volumeField(ve.Target, "storage")
	default:
		return ve.Error()
	}
	return prefix + ": " + ve.Message
}

func safeLabel(s string) string {
	if strings.ContainsFunc(s, unicode.IsControl) {
		return fmt.Sprintf("%.300q", s)
	}
	return s
}

func containerField(container, key string) string {
	if container == "" {
		return key
	}
	return "containers: " + safeLabel(container) + ": " + key
}

func containerItemField(container, key, item string) string {
	if item == "" {
		return containerField(container, key)
	}
	return containerField(container, key) + ": " + safeLabel(item)
}

func cronField(cron, key string) string {
	if cron == "" {
		return "cron: " + key
	}
	return "cron: " + safeLabel(cron) + ": " + key
}

func cronItemField(cron, key, item string) string {
	if item == "" {
		return cronField(cron, key)
	}
	return cronField(cron, key) + ": " + safeLabel(item)
}

func routeField(route, key string) string {
	if route == "" {
		return "proxy: " + key
	}
	return "proxy: " + safeLabel(route) + ": " + key
}

func routeItemField(route, key, item string) string {
	if item == "" {
		return routeField(route, key)
	}
	return routeField(route, key) + ": " + safeLabel(item)
}

func volumeField(volume, key string) string {
	if volume == "" {
		return "volumes: " + key
	}
	return "volumes: " + safeLabel(volume) + ": " + key
}

type fileVersion struct {
	raw       string
	supported bool
}

func isCanonicalUint(s string) bool {
	if s == "" {
		return false
	}
	if len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseVersion(s string) (major, minor string, ok bool) {
	major, minor, found := strings.Cut(s, ".")
	if !found || !isCanonicalUint(major) || !isCanonicalUint(minor) {
		return "", "", false
	}
	return major, minor, true
}

func checkVersion(n yaml.Node) (fileVersion, error) {
	if n.IsZero() {
		return fileVersion{raw: Version, supported: true}, nil
	}
	v := aliased(&n)
	var major, minorStr string
	var ok bool
	if v != nil && v.Kind == yaml.ScalarNode && v.Tag == "!!str" {
		major, minorStr, ok = parseVersion(v.Value)
	}
	if !ok {
		return fileVersion{}, fmt.Errorf(`version: give a quoted "major.minor" string, such as %q`, Version)
	}
	if major != supportedMajor {
		return fileVersion{}, fmt.Errorf("version: %q isn't a version this mooctl reads", v.Value)
	}
	minor, err := strconv.Atoi(minorStr)
	return fileVersion{raw: v.Value, supported: err == nil && minor <= supportedMinor}, nil
}

func (v fileVersion) checkSupported() error {
	if !v.supported {
		return fmt.Errorf("version: %q requires a newer mooctl; this mooctl supports up to %q", v.raw, Version)
	}
	return nil
}

type Ref struct {
	Project, Environment, Name string
}

type sources struct {
	basePath, environmentPath string
	base, environment         []byte
}

func resolveYAMLFile(dir, base string) (string, error) {
	yamlPath := filepath.Join(dir, base+".yaml")
	ymlPath := filepath.Join(dir, base+".yml")
	yamlInfo, yamlErr := os.Lstat(yamlPath)
	if yamlErr != nil && !errors.Is(yamlErr, fs.ErrNotExist) {
		return "", yamlErr
	}
	ymlInfo, ymlErr := os.Lstat(ymlPath)
	if ymlErr != nil && !errors.Is(ymlErr, fs.ErrNotExist) {
		return "", ymlErr
	}
	hasYAML := yamlErr == nil
	hasYML := ymlErr == nil
	if hasYAML && hasYML {
		return "", fmt.Errorf("both %s and %s exist; remove one", yamlPath, ymlPath)
	}
	chosen, info := yamlPath, yamlInfo
	if hasYML {
		chosen, info = ymlPath, ymlInfo
	}
	if (hasYAML || hasYML) && info.Mode()&fs.ModeSymlink != 0 {
		if _, err := os.Stat(chosen); errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("%s: broken symbolic link", chosen)
		} else if err != nil {
			return "", err
		}
	}
	return chosen, nil
}

func open(dir, environment string) (*sources, error) {
	basePath, err := resolveYAMLFile(dir, "app")
	if err != nil {
		return nil, err
	}
	s := &sources{basePath: basePath}
	if s.base, err = os.ReadFile(s.basePath); err != nil {
		return nil, err
	}
	if environment == "" {
		return s, nil
	}
	if err := CheckName(environment); err != nil {
		return nil, fmt.Errorf("environment: %w", err)
	}
	envPath, err := resolveYAMLFile(dir, "app."+environment)
	if err != nil {
		return nil, err
	}
	s.environmentPath = envPath
	if s.environment, err = os.ReadFile(s.environmentPath); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *sources) both() string {
	if s.environmentPath == "" {
		return s.basePath
	}
	return fmt.Sprintf("%s with %s", s.basePath, filepath.Base(s.environmentPath))
}

func (s *sources) ref() (Ref, fileVersion, error) {
	type top struct {
		Version     yaml.Node `yaml:"version"`
		Project     yaml.Node `yaml:"project"`
		Environment yaml.Node `yaml:"environment"`
		Name        yaml.Node `yaml:"name"`
		Cluster     yaml.Node `yaml:"cluster"`
	}
	var base, environment top
	if err := strictyaml.Fields(s.base, &base); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: %w", s.basePath, err)
	}
	ver, err := checkVersion(base.Version)
	if err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: %w", s.basePath, err)
	}
	if s.environmentPath != "" {
		if err := strictyaml.Fields(s.environment, &environment); err != nil {
			return Ref{}, fileVersion{}, fmt.Errorf("%s: %w", s.environmentPath, err)
		}
	}
	switch {
	case !environment.Version.IsZero():
		return Ref{}, fileVersion{}, fmt.Errorf("%s: version: %s gives it", s.environmentPath, filepath.Base(s.basePath))
	case !environment.Project.IsZero():
		return Ref{}, fileVersion{}, fmt.Errorf("%s: project: %s gives it", s.environmentPath, filepath.Base(s.basePath))
	case !environment.Name.IsZero():
		return Ref{}, fileVersion{}, fmt.Errorf("%s: name: %s gives it", s.environmentPath, filepath.Base(s.basePath))
	}
	var out Ref
	if err := base.Project.Decode(&out.Project); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: project: %w", s.basePath, err)
	}
	if out.Project == "" {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: project: give the project the app belongs to", s.basePath)
	}
	if err := CheckName(out.Project); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: project: %w", s.basePath, err)
	}
	if err := base.Environment.Decode(&out.Environment); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: environment: %w", s.basePath, err)
	}
	if out.Environment == "" {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: environment: give the environment the app is deployed to", s.basePath)
	}
	if err := CheckName(out.Environment); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: environment: %w", s.basePath, err)
	}
	if !environment.Environment.IsZero() {
		var other string
		if err := environment.Environment.Decode(&other); err != nil {
			return Ref{}, fileVersion{}, fmt.Errorf("%s: environment: %w", s.environmentPath, err)
		}
		if err := CheckName(other); err != nil {
			return Ref{}, fileVersion{}, fmt.Errorf("%s: environment: %w", s.environmentPath, err)
		}
		out.Environment = other
	}
	if err := base.Name.Decode(&out.Name); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: name: %w", s.basePath, err)
	}
	if err := CheckName(out.Name); err != nil {
		return Ref{}, fileVersion{}, fmt.Errorf("%s: name: %w", s.basePath, err)
	}
	for _, f := range []struct {
		path    string
		cluster yaml.Node
	}{{s.basePath, base.Cluster}, {s.environmentPath, environment.Cluster}} {
		if !f.cluster.IsZero() {
			return Ref{}, fileVersion{}, fmt.Errorf("%s: cluster: an app file doesn't name a cluster; pass -c <cluster ref> or run mooctl cluster use <cluster ref>", f.path)
		}
	}
	return out, ver, nil
}

func ReadRef(dir, environment string) (Ref, error) {
	s, err := open(dir, environment)
	if err != nil {
		return Ref{}, err
	}
	ref, _, err := s.ref()
	return ref, err
}

func Read(dir, environment string) (*File, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	s, err := open(dir, environment)
	if err != nil {
		return nil, err
	}
	r, ver, err := s.ref()
	if err != nil {
		return nil, err
	}
	if err := ver.checkSupported(); err != nil {
		return nil, fmt.Errorf("%s: %w", s.basePath, err)
	}
	merged, err := document(s.base)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", s.basePath, err)
	}
	if environment != "" {
		over, err := document(s.environment)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.environmentPath, err)
		}
		if merged, err = (&merger{merged: map[[2]*yaml.Node]*yaml.Node{}, flat: map[*yaml.Node][]*yaml.Node{}}).merge(merged, over); err != nil {
			return nil, fmt.Errorf("%s: %w", s.both(), err)
		}
	}
	var f file
	if err := merged.Decode(&f); err != nil {
		return nil, fmt.Errorf("%s: %w", s.both(), err)
	}
	spec, err := parse(dir, r, &f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", s.both(), err)
	}
	return spec, nil
}

func document(data []byte) (*yaml.Node, error) {
	empty := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	if doc.IsZero() {
		return empty, nil
	}
	var f file
	if err := strictyaml.Unmarshal(data, &f); err != nil {
		return nil, err
	}
	if err := checkFileEntries(&f); err != nil {
		return nil, err
	}
	if root := doc.Content[0]; root.Kind == yaml.MappingNode {
		return root, nil
	}
	return empty, nil
}

func checkFileEntries(f *file) error {
	for _, name := range slices.Sorted(maps.Keys(f.Containers)) {
		c := f.Containers[name]
		if c == nil {
			continue
		}
		if err := checkEnvNodes(containerField(name, "env"), c.Env.values); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Cron)) {
		j := f.Cron[name]
		if j == nil || !j.present {
			continue
		}
		if err := checkEnvNodes(cronField(name, "env"), j.Env.values); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Secrets)) {
		if err := model.CheckEnvName(name); err != nil {
			return fmt.Errorf("secrets: %w", err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Volumes)) {
		if err := model.CheckName(name); err != nil {
			return fmt.Errorf("volumes: %w", err)
		}
		v := f.Volumes[name]
		if v == nil || !v.present {
			continue
		}
		if v.Size.set {
			if _, err := model.ParseVolumeSize(v.Size.value); err != nil {
				return fmt.Errorf("volumes: %s: size: %w", name, err)
			}
		}
		if v.Storage.set {
			if err := model.CheckName(v.Storage.value); err != nil {
				return fmt.Errorf("volumes: %s: storage: %w", name, err)
			}
		}
	}
	return nil
}

func checkEnvNodes(prefix string, env map[string]yaml.Node) error {
	for _, variable := range slices.Sorted(maps.Keys(env)) {
		if err := model.CheckEnvName(variable); err != nil {
			return fmt.Errorf("%s: %w", prefix, err)
		}
		if _, _, err := readEnvScalar(prefix+": "+safeLabel(variable), env[variable]); err != nil {
			return err
		}
	}
	return nil
}

var errHoldsItself = errors.New("a map holds itself")

type merger struct {
	merged map[[2]*yaml.Node]*yaml.Node
	flat   map[*yaml.Node][]*yaml.Node
}

func (m *merger) merge(base, over *yaml.Node) (*yaml.Node, error) {
	pair := [2]*yaml.Node{base, over}
	if out, ok := m.merged[pair]; ok {
		if out == nil {
			return nil, errHoldsItself
		}
		return out, nil
	}
	m.merged[pair] = nil
	under, err := m.flatten(base)
	if err != nil {
		return nil, err
	}
	onto, err := m.flatten(over)
	if err != nil {
		return nil, err
	}
	out := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: slices.Clone(under)}
	for i := 0; i+1 < len(onto); i += 2 {
		key, value := onto[i], onto[i+1]
		at := find(out.Content, key)
		if at < 0 {
			out.Content = append(out.Content, key, value)
			continue
		}
		was, is := aliased(out.Content[at+1]), aliased(value)
		if was.Kind != yaml.MappingNode || is.Kind != yaml.MappingNode {
			out.Content[at+1] = value
			continue
		}
		if out.Content[at+1], err = m.merge(was, is); err != nil {
			return nil, err
		}
	}
	m.merged[pair] = out
	return out, nil
}

func (m *merger) flatten(n *yaml.Node) ([]*yaml.Node, error) {
	if out, ok := m.flat[n]; ok {
		if out == nil {
			return nil, errHoldsItself
		}
		return out, nil
	}
	m.flat[n] = nil
	out := []*yaml.Node{}
	var from []*yaml.Node
	merges := false
	for i := 0; i+1 < len(n.Content); i += 2 {
		key, value := n.Content[i], n.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!merge" {
			if find(out, key) >= 0 {
				return nil, fmt.Errorf("the key %s is given twice", aliased(key).Value)
			}
			out = append(out, key, value)
			continue
		}
		if merges {
			return nil, errors.New("the merge key is given twice")
		}
		merges = true
		if value = aliased(value); value.Kind == yaml.SequenceNode {
			from = append(from, value.Content...)
		} else {
			from = append(from, value)
		}
	}
	for _, source := range from {
		if source = aliased(source); source.Kind != yaml.MappingNode {
			return nil, errors.New("a merge key takes a map, or a list of maps")
		}
		given, err := m.flatten(source)
		if err != nil {
			return nil, err
		}
		for i := 0; i+1 < len(given); i += 2 {
			if find(out, given[i]) < 0 {
				out = append(out, given[i], given[i+1])
			}
		}
	}
	m.flat[n] = out
	return out, nil
}

func find(pairs []*yaml.Node, key *yaml.Node) int {
	key = aliased(key)
	for i := 0; i+1 < len(pairs); i += 2 {
		if k := aliased(pairs[i]); k.Kind == yaml.ScalarNode && key.Kind == yaml.ScalarNode && k.Value == key.Value {
			return i
		}
	}
	return -1
}

func aliased(n *yaml.Node) *yaml.Node {
	if n != nil && n.Kind == yaml.AliasNode {
		return n.Alias
	}
	return n
}

type rawHealthcheck struct {
	hasPath bool
	path    string
	hasHost bool
	host    string
	command []string
}

type rawContainer struct {
	name        string
	image       string
	entrypoint  []string
	command     []string
	user        *model.User
	port        int
	replicas    int
	env         map[string]string
	volumes     []model.Volume
	preStart    *model.Command
	healthcheck *rawHealthcheck
	strategy    model.DeployStrategy
	stopDelay   int
}

type rawCron struct {
	name       string
	image      string
	schedule   string
	entrypoint []string
	command    []string
	user       *model.User
	env        map[string]string
	volumes    []model.Volume
}

func parse(dir string, r Ref, f *file) (*File, error) {
	spec := &File{
		Ref: model.AppRef{
			Project:     r.Project,
			Environment: r.Environment,
			Name:        r.Name,
		},
		Dir: dir,
	}
	if !f.Build.IsZero() {
		return nil, errors.New("build: each container gives its own")
	}
	var rawContainers []rawContainer
	for _, name := range slices.Sorted(maps.Keys(f.Containers)) {
		c := f.Containers[name]
		if err := model.CheckName(name); err != nil {
			return nil, fmt.Errorf("containers: %w", err)
		}
		if c == nil {
			continue
		}
		hasBuild := c.Build != nil && c.Build.present
		if hasBuild == c.Image.set {
			return nil, fmt.Errorf("containers: %s: give one of build and image", name)
		}
		out := rawContainer{
			name:       name,
			image:      c.Image.value,
			entrypoint: []string(c.Entrypoint),
			command:    []string(c.Command),
			replicas:   1,
		}
		if c.User.set {
			u, err := model.ParseUser(c.User.raw)
			if err != nil {
				return nil, fmt.Errorf("containers: %s: user: %w", name, err)
			}
			out.user = u
		}
		if hasBuild {
			b, err := readBuild(dir, c.Build)
			if err != nil {
				return nil, fmt.Errorf("containers: %s: build: %w", name, err)
			}
			if spec.ContainerBuilds == nil {
				spec.ContainerBuilds = map[string]Build{}
			}
			spec.ContainerBuilds[name] = *b
		}
		if c.Port != nil {
			if *c.Port < 1 {
				return nil, fmt.Errorf("containers: %s: port: give the port the container listens on, 1 to 65535", name)
			}
			out.port = *c.Port
		}
		if c.Replicas != nil {
			out.replicas = *c.Replicas
		}
		var err error
		if out.env, _, err = readRawEnv(containerField(name, "env"), c.Env.values); err != nil {
			return nil, err
		}
		for _, volume := range slices.Sorted(maps.Keys(c.Volumes)) {
			if err := model.CheckName(volume); err != nil {
				return nil, fmt.Errorf("containers: %s: volumes: %w", name, err)
			}
			p := c.Volumes[volume]
			if !p.set {
				continue
			}
			out.volumes = append(out.volumes, model.Volume{Name: volume, Path: p.value})
		}
		if c.Rolling != nil {
			if *c.Rolling {
				out.strategy = model.StrategyRolling
			} else {
				out.strategy = model.StrategyRecreate
			}
		}
		if c.PreStart != nil {
			if out.preStart, err = readCommand(*c.PreStart); err != nil {
				return nil, fmt.Errorf("containers: %s: pre_start: %w", name, err)
			}
		}
		if h := c.Healthcheck; h != nil && h.present {
			if h.Path.set && h.Path.value == "" {
				return nil, FormatError(&model.ValidationError{Field: model.FieldHealthcheckPath, Target: name, Message: `"" doesn't start with a slash`})
			}
			out.healthcheck = &rawHealthcheck{
				hasPath: h.Path.set,
				path:    h.Path.value,
				hasHost: h.Host.set,
				host:    h.Host.value,
				command: []string(h.Command),
			}
		}
		if out.port != 0 {
			out.stopDelay = defaultStopDelay
		}
		if c.StopDelay != nil {
			out.stopDelay = *c.StopDelay
		}
		rawContainers = append(rawContainers, out)
	}
	containersByName := make(map[string]rawContainer, len(rawContainers))
	for _, c := range rawContainers {
		containersByName[c.name] = c
	}
	var rawCrons []rawCron
	for _, name := range slices.Sorted(maps.Keys(f.Cron)) {
		if err := model.CheckName(name); err != nil {
			return nil, fmt.Errorf("cron: %w", err)
		}
		entry := f.Cron[name]
		if entry == nil || !entry.present {
			continue
		}
		hasFrom := entry.From.set
		hasBuild := entry.Build != nil && entry.Build.present
		hasImage := entry.Image.set
		sources := 0
		if hasFrom {
			sources++
		}
		if hasBuild {
			sources++
		}
		if hasImage {
			sources++
		}
		if sources != 1 {
			return nil, fmt.Errorf("cron: %s: give one of from, build and image", name)
		}
		schedule := entry.Schedule.value
		if !strings.ContainsFunc(schedule, func(r rune) bool { return unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') }) {
			schedule = strings.Join(strings.Fields(schedule), " ")
		}
		out := rawCron{
			name:       name,
			schedule:   schedule,
			entrypoint: []string(entry.Entrypoint),
			command:    []string(entry.Command),
		}
		if entry.User.set {
			u, err := model.ParseUser(entry.User.raw)
			if err != nil {
				return nil, fmt.Errorf("cron: %s: user: %w", name, err)
			}
			out.user = u
		}
		envSet, envUnset, err := readRawEnv(cronField(name, "env"), entry.Env.values)
		if err != nil {
			return nil, err
		}
		for _, vol := range slices.Sorted(maps.Keys(entry.Volumes.values)) {
			if err := model.CheckName(vol); err != nil {
				return nil, fmt.Errorf("cron: %s: volumes: %w", name, err)
			}
		}
		if hasFrom {
			src, ok := containersByName[entry.From.value]
			if !ok {
				return nil, fmt.Errorf("cron: %s: from: unknown container %q", name, entry.From.value)
			}
			if entry.Entrypoint == nil && entry.Command == nil {
				return nil, fmt.Errorf("cron: %s: give entrypoint or command when using from", name)
			}
			if spec.CronFrom == nil {
				spec.CronFrom = map[string]string{}
			}
			spec.CronFrom[name] = src.name
			out.image = src.image
			if out.user == nil {
				out.user = src.user.Clone()
			}
			if !entry.Env.cleared {
				merged := maps.Clone(src.env)
				if merged == nil && len(envSet) > 0 {
					merged = map[string]string{}
				}
				for k := range envUnset {
					delete(merged, k)
				}
				for k, v := range envSet {
					merged[k] = v
				}
				if len(merged) > 0 {
					out.env = merged
				}
			}
			if !entry.Volumes.cleared {
				vols := make(map[string]string, len(src.volumes)+len(entry.Volumes.values))
				for _, v := range src.volumes {
					vols[v.Name] = v.Path
				}
				for vol, p := range entry.Volumes.values {
					if !p.set {
						delete(vols, vol)
					} else {
						vols[vol] = p.value
					}
				}
				for _, vol := range slices.Sorted(maps.Keys(vols)) {
					out.volumes = append(out.volumes, model.Volume{Name: vol, Path: vols[vol]})
				}
			}
		} else {
			if hasBuild {
				b, err := readBuild(dir, entry.Build)
				if err != nil {
					return nil, fmt.Errorf("cron: %s: build: %w", name, err)
				}
				if spec.CronBuilds == nil {
					spec.CronBuilds = map[string]Build{}
				}
				spec.CronBuilds[name] = *b
			} else {
				out.image = entry.Image.value
			}
			if len(envSet) > 0 {
				out.env = envSet
			}
			for _, vol := range slices.Sorted(maps.Keys(entry.Volumes.values)) {
				if p := entry.Volumes.values[vol]; p.set {
					out.volumes = append(out.volumes, model.Volume{Name: vol, Path: p.value})
				}
			}
		}
		rawCrons = append(rawCrons, out)
	}
	if len(rawContainers) == 0 && len(rawCrons) == 0 {
		return nil, errors.New("give at least one container or cron job")
	}
	mountedVolumes := map[string]bool{}
	for _, c := range rawContainers {
		for _, v := range c.volumes {
			mountedVolumes[v.Name] = true
		}
	}
	for _, cr := range rawCrons {
		for _, v := range cr.volumes {
			mountedVolumes[v.Name] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Volumes)) {
		if err := model.CheckName(name); err != nil {
			return nil, fmt.Errorf("volumes: %w", err)
		}
		v := f.Volumes[name]
		if v == nil || !v.present {
			continue
		}
		if !mountedVolumes[name] {
			return nil, fmt.Errorf("volumes: %s: not mounted by any container or cron job", name)
		}
		vs := model.VolumeSpec{Name: name}
		if v.Storage.set {
			if err := model.CheckName(v.Storage.value); err != nil {
				return nil, fmt.Errorf("volumes: %s: storage: %w", name, err)
			}
			vs.Storage = v.Storage.value
		}
		if v.Size.set {
			n, err := model.ParseVolumeSize(v.Size.value)
			if err != nil {
				return nil, fmt.Errorf("volumes: %s: size: %w", name, err)
			}
			vs.SizeRaw = v.Size.value
			vs.SizeBytes = n
		}
		if spec.volumeSpecs == nil {
			spec.volumeSpecs = map[string]model.VolumeSpec{}
		}
		spec.volumeSpecs[name] = vs
	}
	routesByName := make(map[string]model.Route, len(f.Proxy))
	for _, name := range slices.Sorted(maps.Keys(f.Proxy)) {
		if err := model.CheckName(name); err != nil {
			return nil, fmt.Errorf("proxy: %w", err)
		}
		rt := f.Proxy[name]
		if rt == nil {
			continue
		}
		defaultHost := rt.DefaultHost != nil && *rt.DefaultHost
		if rt.Host.set == defaultHost {
			return nil, fmt.Errorf("proxy: %s: give one of host and default_host", name)
		}
		if rt.Host.set {
			if err := model.CheckHost(rt.Host.value); err != nil {
				return nil, fmt.Errorf("proxy: %s: host: %w", name, err)
			}
		}
		var paths []model.RoutePath
		hasRootPath := false
		for _, p := range slices.Sorted(maps.Keys(rt.Paths)) {
			if err := model.CheckRoutePath(p); err != nil {
				return nil, fmt.Errorf("proxy: %s: paths: %w", name, err)
			}
			target := rt.Paths[p]
			if !target.set {
				continue
			}
			if p == "/" {
				hasRootPath = true
			}
			paths = append(paths, model.RoutePath{Path: p, Container: target.value})
		}
		if rt.To.set && hasRootPath {
			return nil, fmt.Errorf("proxy: %s: give / in to or paths, not both", name)
		}
		if !rt.To.set && len(paths) == 0 {
			return nil, fmt.Errorf("proxy: %s: give to or paths", name)
		}
		if rt.To.set {
			target, ok := containersByName[rt.To.value]
			if !ok {
				return nil, fmt.Errorf("proxy: %s: to: unknown container %q", name, rt.To.value)
			}
			if target.port == 0 {
				return nil, fmt.Errorf("proxy: %s: to: container %s has no port", name, target.name)
			}
			paths = append([]model.RoutePath{{Path: "/", Container: rt.To.value}}, paths...)
		}
		route := model.Route{
			Name:        name,
			Host:        rt.Host.value,
			DefaultHost: defaultHost,
			Paths:       paths,
		}
		spec.routes = append(spec.routes, route)
		routesByName[name] = route
	}
	remaps := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(f.Secrets)) {
		if err := model.CheckEnvName(name); err != nil {
			return nil, fmt.Errorf("secrets: %w", err)
		}
		if v := f.Secrets[name]; v.set {
			remaps[name] = v.value
		}
	}
	comp := &compiler{
		ref:         r,
		routes:      routesByName,
		remaps:      remaps,
		usedSecrets: map[string]string{},
	}
	for _, c := range rawContainers {
		ep, err := comp.compileList(containerField(c.name, "entrypoint"), c.entrypoint)
		if err != nil {
			return nil, err
		}
		cmd, err := comp.compileList(containerField(c.name, "command"), c.command)
		if err != nil {
			return nil, err
		}
		cc := compiledContainer{
			name:       c.name,
			image:      c.image,
			entrypoint: ep,
			command:    cmd,
			user:       c.user,
			port:       c.port,
			replicas:   c.replicas,
			volumes:    c.volumes,
			strategy:   c.strategy,
			stopDelay:  c.stopDelay,
		}
		if len(c.env) > 0 {
			cc.env = make(map[string]template, len(c.env))
			for _, k := range slices.Sorted(maps.Keys(c.env)) {
				tpl, err := comp.compile(containerItemField(c.name, "env", k), c.env[k], true)
				if err != nil {
					return nil, err
				}
				cc.env[k] = tpl
			}
		}
		if c.preStart != nil {
			psEp, err := comp.compileList(containerField(c.name, "pre_start: entrypoint"), c.preStart.Entrypoint)
			if err != nil {
				return nil, err
			}
			psCmd, err := comp.compileList(containerField(c.name, "pre_start: command"), c.preStart.Command)
			if err != nil {
				return nil, err
			}
			cc.preStart = &compiledCommand{
				entrypoint: psEp,
				command:    psCmd,
				user:       c.preStart.User,
			}
		}
		if c.healthcheck != nil {
			hc := &compiledHealthcheck{
				hasPath: c.healthcheck.hasPath,
				hasHost: c.healthcheck.hasHost,
			}
			if c.healthcheck.hasPath {
				tpl, err := comp.compile(containerField(c.name, "healthcheck: path"), c.healthcheck.path, false)
				if err != nil {
					return nil, err
				}
				hc.path = tpl
			}
			if c.healthcheck.hasHost {
				tpl, err := comp.compile(containerField(c.name, "healthcheck: host"), c.healthcheck.host, false)
				if err != nil {
					return nil, err
				}
				hc.host = tpl
			}
			hcCmd, err := comp.compileList(containerField(c.name, "healthcheck: command"), c.healthcheck.command)
			if err != nil {
				return nil, err
			}
			hc.command = hcCmd
			cc.healthcheck = hc
		}
		spec.containers = append(spec.containers, cc)
	}
	for _, cr := range rawCrons {
		ep, err := comp.compileList(cronField(cr.name, "entrypoint"), cr.entrypoint)
		if err != nil {
			return nil, err
		}
		cmd, err := comp.compileList(cronField(cr.name, "command"), cr.command)
		if err != nil {
			return nil, err
		}
		ccr := compiledCron{
			name:       cr.name,
			from:       spec.CronFrom[cr.name],
			image:      cr.image,
			schedule:   cr.schedule,
			entrypoint: ep,
			command:    cmd,
			user:       cr.user,
			volumes:    cr.volumes,
		}
		if len(cr.env) > 0 {
			ccr.env = make(map[string]template, len(cr.env))
			for _, k := range slices.Sorted(maps.Keys(cr.env)) {
				tpl, err := comp.compile(cronItemField(cr.name, "env", k), cr.env[k], true)
				if err != nil {
					return nil, err
				}
				ccr.env[k] = tpl
			}
		}
		spec.cron = append(spec.cron, ccr)
	}
	for _, name := range slices.Sorted(maps.Keys(remaps)) {
		if _, used := comp.usedSecrets[name]; !used {
			return nil, fmt.Errorf("secrets: %s: not referenced by any container or cron job", name)
		}
	}
	if len(comp.usedSecrets) > 0 {
		spec.Secrets = make([]SecretRef, 0, len(comp.usedSecrets))
		for _, name := range slices.Sorted(maps.Keys(comp.usedSecrets)) {
			spec.Secrets = append(spec.Secrets, SecretRef{Name: name, StoreKey: comp.usedSecrets[name]})
		}
	}
	if _, err := spec.AppForCheck(nil, nil); err != nil {
		return nil, err
	}
	return spec, nil
}

func readCommand(c command) (*model.Command, error) {
	var user *model.User
	if c.User.set {
		var err error
		if user, err = model.ParseUser(c.User.raw); err != nil {
			return nil, fmt.Errorf("user: %w", err)
		}
	}
	return &model.Command{Entrypoint: []string(c.Entrypoint), Command: []string(c.Command), User: user}, nil
}

func readEnvScalar(path string, n yaml.Node) (val string, set bool, err error) {
	v := aliased(&n)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		return "", false, nil
	}
	if v.Kind == yaml.ScalarNode {
		return v.Value, true, nil
	}
	if v.Kind == yaml.MappingNode {
		keys, flatErr := (&merger{flat: map[*yaml.Node][]*yaml.Node{}}).flatten(v)
		if flatErr == nil && len(keys) == 2 && find(keys, &yaml.Node{Kind: yaml.ScalarNode, Value: "secret"}) == 0 {
			if name := aliased(keys[1]); name != nil && name.Kind == yaml.ScalarNode && name.Tag != "!!null" && name.Value != "" {
				sec := safeLabel(name.Value)
				return "", false, fmt.Errorf("%s: use \"${secrets.%s}\" instead of {secret: %s}", path, sec, sec)
			}
		}
	}
	return "", false, fmt.Errorf("%s: give a scalar value; use \"${secrets.NAME}\" for secrets", path)
}

func readRawEnv(prefix string, env map[string]yaml.Node) (set map[string]string, unset map[string]bool, err error) {
	if len(env) == 0 {
		return nil, nil, nil
	}
	for _, variable := range slices.Sorted(maps.Keys(env)) {
		if err := model.CheckEnvName(variable); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", prefix, err)
		}
		val, isSet, err := readEnvScalar(prefix+": "+safeLabel(variable), env[variable])
		if err != nil {
			return nil, nil, err
		}
		if !isSet {
			if unset == nil {
				unset = map[string]bool{}
			}
			unset[variable] = true
			continue
		}
		if set == nil {
			set = map[string]string{}
		}
		set[variable] = val
	}
	return set, unset, nil
}

func readBuild(dir string, b *build) (*Build, error) {
	switch {
	case b.Dockerfile.set == b.Railpack.set:
		return nil, errors.New("give one of dockerfile and railpack")
	case b.Dockerfile.set:
		ctx, err := directory(dir, b.Dockerfile.value)
		if err != nil {
			return nil, fmt.Errorf("dockerfile: %w", err)
		}
		if _, err := os.Stat(filepath.Join(ctx, "Dockerfile")); err != nil {
			return nil, fmt.Errorf("dockerfile: %s has no Dockerfile", ctx)
		}
		return &Build{Dockerfile: ctx}, nil
	default:
		src, err := directory(dir, b.Railpack.value)
		if err != nil {
			return nil, fmt.Errorf("railpack: %w", err)
		}
		return &Build{Railpack: src}, nil
	}
}

func directory(dir, p string) (string, error) {
	if !filepath.IsAbs(p) {
		p = filepath.Join(dir, p)
	}
	info, err := os.Stat(p)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%s isn't a directory", p)
	}
	return p, nil
}
