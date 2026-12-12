package k3s

import (
	"encoding/base64"
	"strings"
	"testing"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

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
						Env:         map[string]model.Value{tc.name: {Value: tc.val}},
					},
				},
				Cron: []model.Cron{{
					Name:       "job",
					Image:      "nginx:1",
					Schedule:   "0 * * * *",
					Entrypoint: []string{"sh", "-c", tc.val},
					Command:    []string{"--arg", tc.val},
					Env:        map[string]model.Value{tc.name: {Value: tc.val}},
				}},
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
			if got := cronC["env"].([]any)[0].(map[string]any)["value"]; got != tc.val {
				t.Errorf("cron env = %#v, want %q", got, tc.val)
			}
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
			Cron: []model.Cron{{
				Name:       "nightly",
				Image:      "alpine:3",
				Schedule:   "0 3 * * *",
				Entrypoint: []string{"sh", "-c", cmdArg},
				Command:    []string{"--arg", cmdArg},
				Env:        map[string]model.Value{"K": {Value: envVal}},
				Volumes:    volumes,
			}},
		}
		objs, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		parsed, err := parse(objs.own)
		if err != nil {
			t.Fatalf("parse(objs.own) for env=%q cmd=%q: %v\n%s", envVal, cmdArg, err, objs.own)
		}
		wantDocs := 3
		if hasVol {
			wantDocs = 4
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
		dep := parsed[len(parsed)-2]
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
		cj := parsed[len(parsed)-1]
		cronC := cj.Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
		if got := cronC["env"].([]any)[0].(map[string]any)["value"]; got != envVal {
			t.Errorf("cron env = %#v, want %q", got, envVal)
		}
		if got := cronC["command"].([]any)[2]; got != cmdArg {
			t.Errorf("cron command[2] = %#v, want %q", got, cmdArg)
		}
		if got := cronC["args"].([]any)[1]; got != cmdArg {
			t.Errorf("cron args[1] = %#v, want %q", got, cmdArg)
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

func TestObjectsOfEmitsSingleBareAppLevelPVCForSharedVolumes(t *testing.T) {
	maxVol := strings.Repeat("v", 63)
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{
			{
				Name: "web", Image: "nginx:1", Replicas: 1,
				Volumes: []model.Volume{{Name: "uploads", Path: "/srv/uploads"}, {Name: maxVol, Path: "/max"}},
			},
			{
				Name: "worker", Image: "worker:1", Replicas: 1,
				Volumes: []model.Volume{{Name: "uploads", Path: "/work/uploads"}, {Name: "assets", Path: "/assets"}},
			},
		},
	}
	objs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsed, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var pvcs []string
	for _, o := range parsed {
		if o.GetKind() != "PersistentVolumeClaim" {
			continue
		}
		pvcs = append(pvcs, o.GetName())
		labels := o.GetLabels()
		if labels[appLabel] != "shop" {
			t.Errorf("PVC %s label %s = %q, want shop", o.GetName(), appLabel, labels[appLabel])
		}
		if _, hasContainer := labels[containerLabel]; hasContainer {
			t.Errorf("PVC %s unexpectedly carries %s label: %v", o.GetName(), containerLabel, labels)
		}
		spec := o.Object["spec"].(map[string]any)
		if _, hasSC := spec["storageClassName"]; hasSC {
			t.Errorf("PVC %s unexpectedly sets storageClassName: %v", o.GetName(), spec["storageClassName"])
		}
		modes := spec["accessModes"].([]any)
		if len(modes) != 1 || modes[0] != "ReadWriteOnce" {
			t.Errorf("PVC %s accessModes = %v, want [ReadWriteOnce]", o.GetName(), modes)
		}
		storage := spec["resources"].(map[string]any)["requests"].(map[string]any)["storage"]
		if storage != "1Gi" {
			t.Errorf("PVC %s storage = %v, want 1Gi", o.GetName(), storage)
		}
	}
	wantPVCs := []string{"assets", "uploads", maxVol}
	if len(pvcs) != len(wantPVCs) || pvcs[0] != wantPVCs[0] || pvcs[1] != wantPVCs[1] || pvcs[2] != wantPVCs[2] {
		t.Fatalf("PVCs = %q, want %q", pvcs, wantPVCs)
	}
	claimsByDeployment := map[string][]string{}
	for _, o := range parsed {
		if o.GetKind() != "Deployment" {
			continue
		}
		podSpec := o.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		for _, rawVol := range podSpec["volumes"].([]any) {
			v := rawVol.(map[string]any)
			pvc := v["persistentVolumeClaim"].(map[string]any)
			claimsByDeployment[o.GetName()] = append(claimsByDeployment[o.GetName()], pvc["claimName"].(string))
		}
	}
	if got := claimsByDeployment["web"]; len(got) != 2 || got[0] != "uploads" || got[1] != maxVol {
		t.Errorf("web claimNames = %q, want [uploads %s]", got, maxVol)
	}
	if got := claimsByDeployment["worker"]; len(got) != 2 || got[0] != "uploads" || got[1] != "assets" {
		t.Errorf("worker claimNames = %q, want [uploads assets]", got)
	}

	noCollision := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{
			{Name: "a", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "b-c", Path: "/d"}}},
			{Name: "a-b", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "c", Path: "/d"}}},
		},
	}
	if _, err := objectsOf(noCollision); err != nil {
		t.Errorf("objectsOf(a/b-c + a-b/c) = %v, want nil", err)
	}
}

func TestCronObjectsEmitBareCronJobLabelsComposeCommandsUserAndCronOnlyApp(t *testing.T) {
	gid := int64(2000)
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Secrets: map[string]string{"TOKEN": "s3cr3t"},
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/app/uploads"}}},
		},
		Cron: []model.Cron{
			{
				Name:       "web",
				Image:      "example.test/cron-web:1",
				Schedule:   "0 3 * * *",
				Entrypoint: []string{"/bin/job"},
				Command:    []string{"--dry-run"},
				User:       &model.User{ID: 1000, Group: &gid},
				Env:        map[string]model.Value{"TOKEN": {Secret: "TOKEN"}, "MODE": {Value: "fast"}},
				Volumes:    []model.Volume{{Name: "uploads", Path: "/uploads"}, {Name: "reports", Path: "/reports"}},
			},
		},
	}
	objs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsed, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var pvcs []string
	var cj *unstructured.Unstructured
	for _, o := range parsed {
		switch o.GetKind() {
		case "PersistentVolumeClaim":
			pvcs = append(pvcs, o.GetName())
		case "CronJob":
			cj = o
		}
	}
	if len(pvcs) != 2 || pvcs[0] != "reports" || pvcs[1] != "uploads" {
		t.Fatalf("PVCs = %q, want [reports uploads]", pvcs)
	}
	if cj == nil || cj.GetName() != "web" {
		t.Fatalf("CronJob = %v, want bare name web", cj)
	}
	wantLabels := map[string]string{appLabel: "shop", cronLabel: "web"}
	if got := cj.GetLabels(); len(got) != 2 || got[appLabel] != "shop" || got[cronLabel] != "web" {
		t.Errorf("CronJob labels = %v, want %v", got, wantLabels)
	}
	spec := cj.Object["spec"].(map[string]any)
	if spec["schedule"] != "0 3 * * *" || spec["concurrencyPolicy"] != "Forbid" {
		t.Errorf("CronJob spec = %v", spec)
	}
	jt := spec["jobTemplate"].(map[string]any)
	jtLabels := jt["metadata"].(map[string]any)["labels"].(map[string]any)
	if len(jtLabels) != 2 || jtLabels[appLabel] != "shop" || jtLabels[cronLabel] != "web" {
		t.Errorf("CronJob jobTemplate labels = %v, want %v", jtLabels, wantLabels)
	}
	tpl := jt["spec"].(map[string]any)["template"].(map[string]any)
	tplMeta := tpl["metadata"].(map[string]any)
	if _, hasAnn := tplMeta["annotations"]; hasAnn {
		t.Errorf("CronJob pod template unexpectedly carries annotations: %v", tplMeta["annotations"])
	}
	tplLabels := tplMeta["labels"].(map[string]any)
	if len(tplLabels) != 2 || tplLabels[appLabel] != "shop" || tplLabels[cronLabel] != "web" {
		t.Errorf("CronJob pod template labels = %v, want %v", tplLabels, wantLabels)
	}
	podSpec := tpl["spec"].(map[string]any)
	if podSpec["restartPolicy"] != "Never" || podSpec["enableServiceLinks"] != false {
		t.Errorf("CronJob pod spec = %v", podSpec)
	}
	c := podSpec["containers"].([]any)[0].(map[string]any)
	if c["name"] != "web" || c["image"] != "example.test/cron-web:1" {
		t.Errorf("CronJob container = %v", c)
	}
	if cmd := c["command"].([]any); len(cmd) != 1 || cmd[0] != "/bin/job" {
		t.Errorf("CronJob command = %v, want [/bin/job]", cmd)
	}
	if args := c["args"].([]any); len(args) != 1 || args[0] != "--dry-run" {
		t.Errorf("CronJob args = %v, want [--dry-run]", args)
	}
	sc := c["securityContext"].(map[string]any)
	if sc["runAsUser"] != float64(1000) || sc["runAsGroup"] != float64(2000) {
		t.Errorf("CronJob securityContext = %v", sc)
	}
	gotEnv := c["env"].([]any)
	if len(gotEnv) != 2 || gotEnv[0].(map[string]any)["name"] != "MODE" || gotEnv[0].(map[string]any)["value"] != "fast" {
		t.Errorf("CronJob env[0] = %v", gotEnv)
	}
	secRef := gotEnv[1].(map[string]any)["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any)
	if gotEnv[1].(map[string]any)["name"] != "TOKEN" || secRef["name"] != "shop.secrets" || secRef["key"] != "TOKEN" {
		t.Errorf("CronJob env[1] = %v", gotEnv[1])
	}
	gotMounts := c["volumeMounts"].([]any)
	gotVols := podSpec["volumes"].([]any)
	if len(gotMounts) != 2 || len(gotVols) != 2 {
		t.Errorf("CronJob mounts=%v volumes=%v, want 2 each", gotMounts, gotVols)
	}

	cronOnly := model.App{
		Project: "acme", Environment: "prod", Name: "nightly",
		Secrets: map[string]string{"KEY": "secret-val"},
		Cron: []model.Cron{{
			Name: "backup", Image: "alpine:3", Schedule: "0 2 * * *",
			User:    &model.User{ID: 0},
			Env:     map[string]model.Value{"KEY": {Secret: "KEY"}},
			Volumes: []model.Volume{{Name: "backups", Path: "/backups"}},
		}},
	}
	coObjs, err := objectsOf(cronOnly)
	if err != nil {
		t.Fatalf("objectsOf(cronOnly): %v", err)
	}
	coParsed, err := parse(coObjs.own)
	if err != nil {
		t.Fatalf("parse(cronOnly): %v", err)
	}
	if len(coParsed) != 3 || coParsed[0].GetKind() != "Secret" || coParsed[0].GetName() != "nightly.secrets" || coParsed[1].GetKind() != "PersistentVolumeClaim" || coParsed[1].GetName() != "backups" || coParsed[2].GetKind() != "CronJob" || coParsed[2].GetName() != "backup" {
		t.Fatalf("cronOnly objects = %v, want Secret, PVC/backups, CronJob/backup", coParsed)
	}
	coC := coParsed[2].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	if coSC := coC["securityContext"].(map[string]any); coSC["runAsUser"] != float64(0) || coSC["runAsGroup"] != nil {
		t.Errorf("cronOnly root securityContext = %v, want runAsUser=0", coSC)
	}
}
