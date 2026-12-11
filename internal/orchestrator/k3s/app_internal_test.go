package k3s

import (
	"encoding/base64"
	"strings"
	"testing"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/model"
)

func TestObjectsOfRoundTripsTrickyEnvAndCommandValues(t *testing.T) {
	values := []struct {
		name, val string
	}{
		{"PLAIN", "hello"},
		{"LEADING_NL", "\nhello\n"},
		{"ONLY_NL", "\n"},
		{"DOUBLE_NL", "\n\n"},
		{"TRAILING_NL", "hello\n\n"},
		{"YAML11_YES", "yes"},
		{"YAML11_NO", "no"},
		{"YAML11_ON", "on"},
		{"YAML11_OFF", "off"},
		{"YAML11_NULL", "null"},
		{"YAML11_TILDE", "~"},
		{"OCTAL", "0777"},
		{"FLOAT_STR", "1.0"},
		{"HEX_STR", "0x10"},
		{"EMPTY", ""},
		{"DOC_MARKER", "---"},
		{"DOC_END", "..."},
		{"EMBEDDED_DOC", "a\n---\nb\n"},
		{"LEADING_SPACES", "   spaced"},
		{"MULTILINE_SPACES", "\n  indented\nline2"},
		{"LEADING_SPACE_MULTILINE", " indented\nline2"},
		{"QUOTES", `"'both'"`},
		{"TABS", "a\tb\tc"},
		{"TAB_NL", "\t\n"},
		{"UNICODE", "café 🚀 日本語"},
	}
	for _, tc := range values {
		t.Run(tc.name, func(t *testing.T) {
			app := model.App{
				Project:     "acme",
				Environment: "prod",
				Name:        "web",
				Containers: []model.Container{
					{
						Name:        "web",
						Image:       "nginx:1",
						Replicas:    1,
						Entrypoint:  []string{"sh", "-c", tc.val},
						Command:     []string{"--arg", tc.val},
						PreStart:    &model.Command{Entrypoint: []string{"sh", "-c", tc.val}, Command: []string{"--arg", tc.val}},
						Healthcheck: &model.Healthcheck{Command: []string{"sh", "-c", tc.val}},
						Cron:        []model.Cron{{Name: "job", Schedule: "0 * * * *", Command: model.Command{Entrypoint: []string{"sh", "-c", tc.val}, Command: []string{"--arg", tc.val}}}},
						Env:         map[string]model.Value{tc.name: {Value: tc.val}},
					},
				},
			}
			objs, err := objectsOf(app)
			if err != nil {
				t.Fatalf("objectsOf: %v", err)
			}
			var v3Doc map[string]any
			if err := yaml.Unmarshal([]byte(objs.own), &v3Doc); err != nil {
				t.Errorf("yaml.Unmarshal failed on emitted YAML: %v\n%s", err, objs.own)
			}
			parsed, err := parse(objs.own)
			if err != nil {
				t.Fatalf("parse(objs.own): %v\n%s", err, objs.own)
			}
			if len(parsed) != 2 {
				t.Fatalf("len(parsed) = %d, want 2", len(parsed))
			}
			deploy := parsed[0].Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			c := deploy["containers"].([]any)[0].(map[string]any)
			if got := c["env"].([]any)[0].(map[string]any)["value"]; got != tc.val {
				t.Errorf("env value = %#v, want %q", got, tc.val)
			}
			if got := c["command"].([]any)[2]; got != tc.val {
				t.Errorf("command[2] = %#v, want %q", got, tc.val)
			}
			if got := c["args"].([]any)[1]; got != tc.val {
				t.Errorf("args[1] = %#v, want %q", got, tc.val)
			}
			initC := deploy["initContainers"].([]any)[0].(map[string]any)
			if got := initC["command"].([]any)[2]; got != tc.val {
				t.Errorf("pre_start command[2] = %#v, want %q", got, tc.val)
			}
			if got := initC["args"].([]any)[1]; got != tc.val {
				t.Errorf("pre_start args[1] = %#v, want %q", got, tc.val)
			}
			probeCmd := c["readinessProbe"].(map[string]any)["exec"].(map[string]any)["command"].([]any)
			if got := probeCmd[2]; got != tc.val {
				t.Errorf("healthcheck command[2] = %#v, want %q", got, tc.val)
			}
			cronSpec := parsed[1].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			cronC := cronSpec["containers"].([]any)[0].(map[string]any)
			if got := cronC["command"].([]any)[2]; got != tc.val {
				t.Errorf("cron command[2] = %#v, want %q", got, tc.val)
			}
			if got := cronC["args"].([]any)[1]; got != tc.val {
				t.Errorf("cron args[1] = %#v, want %q", got, tc.val)
			}
		})
	}
}

func FuzzObjectsOfEnvAndCommandRoundTrip(f *testing.F) {
	for _, s := range []string{
		"", "hello", "\nhello\n", "\n", "\n\n", " hello\nworld", "\n  indented\nline2",
		"yes", "null", "---", "...", "a\n---\nb\n", "a\tb\nc", "\r\nfoo\r\n",
		" \n \n ", "\x00\x01\x1f", "\"'\\`",
	} {
		f.Add(s, s, false, 0)
	}
	f.Add("hello", "cmd", false, int(model.StrategyRecreate))
	f.Add("hello", "cmd", true, int(model.StrategyRolling))
	f.Add("hello", "cmd", true, int(model.StrategyDefault))
	f.Fuzz(func(t *testing.T, envVal, cmdArg string, hasVol bool, strategyIdx int) {
		if !utf8.ValidString(envVal) || !utf8.ValidString(cmdArg) {
			return
		}
		strategies := []model.DeployStrategy{model.StrategyDefault, model.StrategyRolling, model.StrategyRecreate}
		strategy := strategies[((strategyIdx%len(strategies))+len(strategies))%len(strategies)]
		var volumes []model.Volume
		if hasVol {
			volumes = []model.Volume{{Name: "data", Path: "/data"}}
		}
		secrets := map[string]string{"S": cmdArg}
		if model.CheckEnvName(envVal) == nil {
			secrets[envVal] = cmdArg
		}
		container := model.Container{
			Name:       "web",
			Image:      "nginx:1",
			Replicas:   1,
			Entrypoint: []string{"sh", "-c", cmdArg},
			Command:    []string{"--arg", cmdArg},
			Env:        map[string]model.Value{"K": {Value: envVal}},
			Volumes:    volumes,
			Strategy:   strategy,
		}
		app := model.App{
			Project:     "acme",
			Environment: "prod",
			Name:        "web",
			Secrets:     secrets,
			Containers:  []model.Container{container},
		}
		objs, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		parsed, err := parse(objs.own)
		if err != nil {
			t.Fatalf("parse(objs.own) for env=%q cmd=%q: %v\n%s", envVal, cmdArg, err, objs.own)
		}
		wantDocs := 2
		if hasVol {
			wantDocs = 3
		}
		if len(parsed) != wantDocs {
			t.Fatalf("len(parsed) = %d, want %d", len(parsed), wantDocs)
		}
		secData := parsed[0].Object["data"].(map[string]any)
		for k, v := range secrets {
			if raw, ok := secData[k].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(v)) {
				t.Errorf("secret[%q] = %#v, want base64(%q)", k, secData[k], v)
			}
		}
		dep := parsed[len(parsed)-1]
		depSpec := dep.Object["spec"].(map[string]any)
		gotStrategy := depSpec["strategy"].(map[string]any)
		if container.Recreate() {
			if gotStrategy["type"] != "Recreate" || gotStrategy["rollingUpdate"] != nil {
				t.Errorf("strategy = %#v, want Recreate", gotStrategy)
			}
		} else {
			ru, _ := gotStrategy["rollingUpdate"].(map[string]any)
			if gotStrategy["type"] != "RollingUpdate" || ru == nil || ru["maxUnavailable"] != float64(0) || ru["maxSurge"] != float64(1) {
				t.Errorf("strategy = %#v, want RollingUpdate(0,1)", gotStrategy)
			}
		}
		c := depSpec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
		if got := c["env"].([]any)[0].(map[string]any)["value"]; got != envVal {
			t.Errorf("env = %#v, want %q", got, envVal)
		}
		if got := c["command"].([]any)[2]; got != cmdArg {
			t.Errorf("command[2] = %#v, want %q", got, cmdArg)
		}
		if got := c["args"].([]any)[1]; got != cmdArg {
			t.Errorf("args[1] = %#v, want %q", got, cmdArg)
		}
		var rawSec strings.Builder
		writeDoc(&rawSec, secret(model.App{Project: "acme", Environment: "prod", Name: "web", Secrets: map[string]string{envVal: cmdArg}}))
		parsedSec, err := parse(rawSec.String())
		if err != nil || len(parsedSec) != 1 {
			t.Fatalf("parse(secret(%q)): %v\n%s", envVal, err, rawSec.String())
		}
		rawData := parsedSec[0].Object["data"].(map[string]any)
		if raw, ok := rawData[envVal].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(cmdArg)) {
			t.Errorf("raw secret[%q] = %#v, want base64(%q)", envVal, rawData[envVal], cmdArg)
		}
	})
}

func TestObjectsOfQuotesSpecialSecretMapKeys(t *testing.T) {
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "web",
		Secrets: map[string]string{
			"yes": "v3",
			"no":  "v4",
		},
		Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
	}
	objs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsed, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse(objs.own): %v\n%s", err, objs.own)
	}
	if len(parsed) != 2 {
		t.Fatalf("len(parsed) = %d, want 2", len(parsed))
	}
	data := parsed[0].Object["data"].(map[string]any)
	for k, want := range app.Secrets {
		if raw, ok := data[k].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(want)) {
			t.Errorf("secret %q = %#v, want base64(%q)\n%s", k, data[k], want, objs.own)
		}
	}
	special := map[string]string{
		"<<":   "v1",
		"\t\n": "v2",
		"yes":  "v3",
		"no":   "v4",
	}
	var buf strings.Builder
	writeDoc(&buf, secret(model.App{Project: "acme", Environment: "prod", Name: "web", Secrets: special}))
	parsedSec, err := parse(buf.String())
	if err != nil || len(parsedSec) != 1 {
		t.Fatalf("parse(secret): %v\n%s", err, buf.String())
	}
	secData := parsedSec[0].Object["data"].(map[string]any)
	for k, want := range special {
		if raw, ok := secData[k].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(want)) {
			t.Errorf("secret %q = %#v, want base64(%q)\n%s", k, secData[k], want, buf.String())
		}
	}
}

func TestObjectsOfHandlesInvalidUTF8WithTabAndNewline(t *testing.T) {
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "web",
		Containers: []model.Container{
			{
				Name:     "web",
				Image:    "nginx:1",
				Replicas: 1,
				Command:  []string{"sh", "-c", "\xff\t\n"},
				Env:      map[string]model.Value{"BIN": {Value: "\xff\t\n"}},
			},
		},
	}
	objs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	if _, err := parse(objs.own); err != nil {
		t.Fatalf("parse(objs.own): %v\n%s", err, objs.own)
	}
}
