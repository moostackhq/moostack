package k3s

import (
	"encoding/base64"
	"net/netip"
	"slices"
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
			if len(parsed) != 3 {
				t.Fatalf("len(parsed) = %d, want 3", len(parsed))
			}
			deploy := parsed[1].Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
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
			cronSpec := parsed[2].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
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
	f.Add("K", "cmd", false, 0)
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
		env := map[string]model.Value{
			"K": {Value: envVal},
			"S": {Value: cmdArg, Secret: true},
		}
		if envVal != "K" && envVal != "S" && model.CheckEnvName(envVal) == nil && len(containerSecretKey("web", envVal)) <= maxSecretKey {
			env[envVal] = model.Value{Value: cmdArg, Secret: true}
		}
		container := model.Container{
			Name:       "web",
			Image:      "nginx:1",
			Replicas:   1,
			Entrypoint: []string{"sh", "-c", cmdArg},
			Command:    []string{"--arg", cmdArg},
			Env:        env,
			Volumes:    volumes,
			Strategy:   strategy,
		}
		app := model.App{
			Project:     "acme",
			Environment: "prod",
			Name:        "web",
			Containers:  []model.Container{container},
			Cron: []model.Cron{{
				Name:       "nightly",
				Image:      "alpine:3",
				Schedule:   "0 3 * * *",
				Entrypoint: []string{"sh", "-c", cmdArg},
				Command:    []string{"--arg", cmdArg},
				Env:        map[string]model.Value{"K": {Value: envVal}, "S": {Value: cmdArg, Secret: true}},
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
		wantDocs := 4
		if hasVol {
			wantDocs = 5
		}
		if len(parsed) != wantDocs {
			t.Fatalf("len(parsed) = %d, want %d", len(parsed), wantDocs)
		}
		if parsed[0].GetKind() != "NetworkPolicy" || parsed[0].GetName() != "web.default" {
			t.Fatalf("parsed[0] = %s/%s, want NetworkPolicy/web.default", parsed[0].GetKind(), parsed[0].GetName())
		}
		secData := parsed[1].Object["data"].(map[string]any)
		wantSec := map[string]string{
			containerSecretKey("web", "S"):    cmdArg,
			cronSecretKey("nightly", "S"):     cmdArg,
		}
		if envVal != "K" && envVal != "S" && model.CheckEnvName(envVal) == nil && len(containerSecretKey("web", envVal)) <= maxSecretKey {
			wantSec[containerSecretKey("web", envVal)] = cmdArg
		}
		for k, v := range wantSec {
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
		var gotK any
		var gotS map[string]any
		for _, item := range c["env"].([]any) {
			m := item.(map[string]any)
			switch m["name"] {
			case "K":
				gotK = m["value"]
			case "S":
				gotS = m
			}
		}
		if gotK != envVal {
			t.Errorf("env K = %#v, want %q", gotK, envVal)
		}
		if gotS == nil || gotS["value"] != nil {
			t.Errorf("secret env S leaked plaintext value: %#v", gotS)
		}
		if ref, _ := gotS["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any); ref["key"] != containerSecretKey("web", "S") {
			t.Errorf("secret env S secretKeyRef = %#v", gotS["valueFrom"])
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
		writeDoc(&rawSec, secret(model.App{Project: "acme", Environment: "prod", Name: "web"}, map[string]string{envVal: base64.StdEncoding.EncodeToString([]byte(cmdArg))}))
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
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Env: map[string]model.Value{
				"yes": {Value: "v3", Secret: true},
				"no":  {Value: "v4", Secret: true},
			},
		}},
	}
	objs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsed, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse(objs.own): %v\n%s", err, objs.own)
	}
	if len(parsed) != 3 {
		t.Fatalf("len(parsed) = %d, want 3", len(parsed))
	}
	data := parsed[1].Object["data"].(map[string]any)
	for k, want := range map[string]string{"container.web.yes": "v3", "container.web.no": "v4"} {
		if raw, ok := data[k].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(want)) {
			t.Errorf("secret %q = %#v, want base64(%q)\n%s", k, data[k], want, objs.own)
		}
	}
	special := map[string]string{
		"<<":   base64.StdEncoding.EncodeToString([]byte("v1")),
		"\t\n": base64.StdEncoding.EncodeToString([]byte("v2")),
		"yes":  base64.StdEncoding.EncodeToString([]byte("v3")),
		"no":   base64.StdEncoding.EncodeToString([]byte("v4")),
	}
	var buf strings.Builder
	writeDoc(&buf, secret(model.App{Project: "acme", Environment: "prod", Name: "web"}, special))
	parsedSec, err := parse(buf.String())
	if err != nil || len(parsedSec) != 1 {
		t.Fatalf("parse(secret): %v\n%s", err, buf.String())
	}
	secData := parsedSec[0].Object["data"].(map[string]any)
	for k, want := range special {
		if raw, ok := secData[k].(string); !ok || raw != want {
			t.Errorf("secret %q = %#v, want %q\n%s", k, secData[k], want, buf.String())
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
				Env:        map[string]model.Value{"TOKEN": {Value: "s3cr3t", Secret: true}, "MODE": {Value: "fast"}},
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
	if gotEnv[1].(map[string]any)["name"] != "TOKEN" || secRef["name"] != "shop.secrets" || secRef["key"] != "cron.web.TOKEN" {
		t.Errorf("CronJob env[1] = %v", gotEnv[1])
	}
	gotMounts := c["volumeMounts"].([]any)
	gotVols := podSpec["volumes"].([]any)
	if len(gotMounts) != 2 || len(gotVols) != 2 {
		t.Errorf("CronJob mounts=%v volumes=%v, want 2 each", gotMounts, gotVols)
	}

	cronOnly := model.App{
		Project: "acme", Environment: "prod", Name: "nightly",
		Cron: []model.Cron{{
			Name: "backup", Image: "alpine:3", Schedule: "0 2 * * *",
			User:    &model.User{ID: 0},
			Env:     map[string]model.Value{"KEY": {Value: "secret-val", Secret: true}},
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
	if len(coParsed) != 4 || coParsed[0].GetKind() != "NetworkPolicy" || coParsed[0].GetName() != "nightly.default" || coParsed[1].GetKind() != "Secret" || coParsed[1].GetName() != "nightly.secrets" || coParsed[2].GetKind() != "PersistentVolumeClaim" || coParsed[2].GetName() != "backups" || coParsed[3].GetKind() != "CronJob" || coParsed[3].GetName() != "backup" {
		t.Fatalf("cronOnly objects = %v, want NetworkPolicy/nightly.default, Secret, PVC/backups, CronJob/backup", coParsed)
	}
	coC := coParsed[3].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	if coSC := coC["securityContext"].(map[string]any); coSC["runAsUser"] != float64(0) || coSC["runAsGroup"] != nil {
		t.Errorf("cronOnly root securityContext = %v, want runAsUser=0", coSC)
	}
}

func TestSecretNonLeakageHashInjectivityCronPreUnlockAndScalarBase64(t *testing.T) {
	t.Run("cron-only pre-unlock empty secret still emits app Secret", func(t *testing.T) {
		app := model.App{
			Project: "acme", Environment: "prod", Name: "nightly",
			Cron: []model.Cron{{
				Name: "backup", Image: "alpine:3", Schedule: "0 2 * * *",
				Env: map[string]model.Value{"KEY": {Secret: true}},
			}},
		}
		objs, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		parsed, err := parse(objs.own)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if len(parsed) != 3 || parsed[0].GetKind() != "NetworkPolicy" || parsed[1].GetKind() != "Secret" || parsed[1].GetName() != "nightly.secrets" {
			t.Fatalf("objects = %v, want NetworkPolicy/nightly.default, Secret/nightly.secrets, and CronJob/backup", parsed)
		}
		data := parsed[1].Object["data"].(map[string]any)
		if got, ok := data["cron.backup.KEY"].(string); !ok || got != "" {
			t.Errorf("data[cron.backup.KEY] = %#v, want empty string", data["cron.backup.KEY"])
		}
	})

	t.Run("secret values round-trip including scalar-looking base64 and never leak outside Secret", func(t *testing.T) {
		const sentinel = "SUPER_SECRET_SENTINEL_9f8e7d"
		app := model.App{
			Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.com",
			Containers: []model.Container{{
				Name: "web", Image: "nginx:1", Port: 80, Replicas: 1,
				PreStart: &model.Command{Command: []string{"migrate"}},
				Env: map[string]model.Value{
					"TOKEN":   {Value: sentinel + "-$(PLAIN)-${secrets.X}-$$9.99\x00\nline", Secret: true},
					"NUM":     {Value: "0404", Secret: true},
					"BOOL":    {Value: "true", Secret: true},
					"NULLSTR": {Value: "null", Secret: true},
					"DIGITS":  {Value: "1234", Secret: true},
					"PLAIN":   {Value: "public"},
				},
			}},
			Cron: []model.Cron{{
				Name: "web", Image: "alpine:3", Schedule: "0 3 * * *", Command: []string{"run"},
				Env: map[string]model.Value{
					"TOKEN": {Value: sentinel + "-cron", Secret: true},
				},
			}},
			Routes: []model.Route{{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		objs, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		parsed, err := parse(objs.own)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		var secData map[string]any
		for _, doc := range parsed {
			if doc.GetKind() == "Secret" {
				secData = doc.Object["data"].(map[string]any)
				continue
			}
			var raw strings.Builder
			writeDoc(&raw, doc.Object)
			if strings.Contains(raw.String(), sentinel) {
				t.Fatalf("%s/%s leaked secret sentinel", doc.GetKind(), doc.GetName())
			}
		}
		wantDecoded := map[string]string{
			"container.web.TOKEN":   sentinel + "-$(PLAIN)-${secrets.X}-$$9.99\x00\nline",
			"container.web.NUM":     "0404",
			"container.web.BOOL":    "true",
			"container.web.NULLSTR": "null",
			"container.web.DIGITS":  "1234",
			"cron.web.TOKEN":        sentinel + "-cron",
		}
		for k, want := range wantDecoded {
			b64, ok := secData[k].(string)
			if !ok {
				t.Fatalf("Secret.data[%q] missing or non-string: %#v", k, secData[k])
			}
			got, err := base64.StdEncoding.DecodeString(b64)
			if err != nil || string(got) != want {
				t.Errorf("Secret.data[%q] decoded = %q (%v), want %q", k, string(got), err, want)
			}
		}
	})

	t.Run("secretsHash is injective across quoting boundaries invalid utf8 and template changes", func(t *testing.T) {
		h1 := secretsHash(model.Container{Env: map[string]model.Value{"A": {Value: "1\"\nB=\"2", Secret: true}}})
		h2 := secretsHash(model.Container{Env: map[string]model.Value{"A": {Value: "1", Secret: true}, "B": {Value: "2", Secret: true}}})
		if h1 == h2 {
			t.Errorf("secretsHash collided across quoting boundary: %s", h1)
		}
		h3 := secretsHash(model.Container{Env: map[string]model.Value{"A": {Value: "https://a.example.com/?k=s", Secret: true}}})
		h4 := secretsHash(model.Container{Env: map[string]model.Value{"A": {Value: "https://b.example.com/?k=s", Secret: true}}})
		if h3 == h4 {
			t.Errorf("secretsHash did not change on template-only change: %s", h3)
		}
		h5 := secretsHash(model.Container{Env: map[string]model.Value{"A": {Value: "\xff", Secret: true}}})
		h6 := secretsHash(model.Container{Env: map[string]model.Value{"A": {Value: "\xef\xbf\xbd", Secret: true}}})
		if h5 == h6 {
			t.Errorf("secretsHash collided between raw invalid UTF-8 and replacement rune: %s", h5)
		}
	})

	t.Run("checkSecretKeys orders multiple errors deterministically without echoing secret value and allows long cron plain env", func(t *testing.T) {
		tooLongA := "A_" + strings.Repeat("X", 250)
		tooLongB := "B_" + strings.Repeat("X", 250)
		app := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{
				Name: "web", Image: "nginx:1", Replicas: 1,
				Env: map[string]model.Value{
					tooLongB: {Value: "TOP_SECRET_B", Secret: true},
					tooLongA: {Value: "TOP_SECRET_A", Secret: true},
				},
			}},
		}
		err := checkNames(app)
		if err == nil || !strings.Contains(err.Error(), tooLongA) {
			t.Fatalf("checkNames = %v, want deterministic first key %s", err, tooLongA)
		}
		if strings.Contains(err.Error(), "TOP_SECRET") {
			t.Fatalf("checkNames leaked secret value: %v", err)
		}

		longPlainCron := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Cron: []model.Cron{{
				Name: "job", Image: "alpine:3", Schedule: "0 3 * * *",
				Env: map[string]model.Value{strings.Repeat("P", 260): {Value: "plain"}},
			}},
		}
		if err := checkNames(longPlainCron); err != nil {
			t.Errorf("checkNames refused 260-char plain cron env var: %v", err)
		}
	})
}

func TestAppNetworkPolicyStructureAndAutomountDisabled(t *testing.T) {
	app := model.App{
		Project:     "acme",
		Environment: "staging",
		Name:        "shop",
		Containers: []model.Container{{
			Name:     "web",
			Image:    "nginx:1",
			Port:     8080,
			Replicas: 1,
		}},
		Cron: []model.Cron{{
			Name:     "nightly",
			Image:    "alpine:3",
			Schedule: "0 3 * * *",
		}},
	}
	objs, err := objectsOf(
		app,
		netip.MustParseAddr("192.0.2.11"),
		netip.MustParseAddr("10.0.1.3"),
		netip.MustParseAddr("::ffff:10.0.1.4"),
		netip.MustParseAddr("10.0.1.3"),
		netip.MustParseAddr("2001:db8::1"),
		netip.Addr{},
		netip.MustParseAddr("192.0.2.10"),
	)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsed, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(parsed) != 4 {
		t.Fatalf("len(parsed) = %d, want 4 (NetworkPolicy, Deployment, Service, CronJob)", len(parsed))
	}
	np := parsed[0]
	if np.GetKind() != "NetworkPolicy" || np.GetName() != "shop.default" || np.GetNamespace() != "acme-staging-shop" {
		t.Fatalf("first object = %s/%s in %s, want NetworkPolicy/shop.default in acme-staging-shop", np.GetKind(), np.GetName(), np.GetNamespace())
	}
	if got := np.GetLabels()[appLabel]; got != "shop" {
		t.Errorf("NetworkPolicy label %s = %q, want shop", appLabel, got)
	}
	spec := np.Object["spec"].(map[string]any)
	if podSel := spec["podSelector"].(map[string]any); len(podSel) != 0 {
		t.Errorf("podSelector = %v, want empty {}", podSel)
	}
	if pt := spec["policyTypes"].([]any); len(pt) != 2 || pt[0] != "Ingress" || pt[1] != "Egress" {
		t.Errorf("policyTypes = %v, want [Ingress Egress]", pt)
	}

	ingress := spec["ingress"].([]any)
	if len(ingress) != 2 {
		t.Fatalf("len(ingress) = %d, want 2", len(ingress))
	}
	traefikRule := ingress[0].(map[string]any)
	if _, hasPorts := traefikRule["ports"]; hasPorts {
		t.Errorf("traefik ingress rule must omit ports (all ports for app + HTTP-01 solver): %v", traefikRule)
	}
	traefikFrom := traefikRule["from"].([]any)
	if len(traefikFrom) != 1 {
		t.Fatalf("traefik ingress from must be a single AND peer item, got %d: %v", len(traefikFrom), traefikFrom)
	}
	traefikPeer := traefikFrom[0].(map[string]any)
	if nsSel := traefikPeer["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any); nsSel["kubernetes.io/metadata.name"] != "kube-system" || len(nsSel) != 1 {
		t.Errorf("traefik namespaceSelector = %v", nsSel)
	}
	if podSel := traefikPeer["podSelector"].(map[string]any)["matchLabels"].(map[string]any); podSel["app.kubernetes.io/name"] != "traefik" || len(podSel) != 1 {
		t.Errorf("traefik podSelector = %v", podSel)
	}

	sameEnvIn := ingress[1].(map[string]any)["from"].([]any)
	if len(sameEnvIn) != 1 {
		t.Fatalf("same-env ingress from = %v", sameEnvIn)
	}
	sameEnvLabels := sameEnvIn[0].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
	if sameEnvLabels[projectLabel] != "acme" || sameEnvLabels[environmentLabel] != "staging" || len(sameEnvLabels) != 2 {
		t.Errorf("same-env ingress labels = %v", sameEnvLabels)
	}

	egress := spec["egress"].([]any)
	if len(egress) != 3 {
		t.Fatalf("len(egress) = %d, want 3", len(egress))
	}
	dnsRule := egress[0].(map[string]any)
	dnsTo := dnsRule["to"].([]any)
	if len(dnsTo) != 1 {
		t.Fatalf("CoreDNS egress to must be a single AND peer item, got %d: %v", len(dnsTo), dnsTo)
	}
	dnsPeer := dnsTo[0].(map[string]any)
	if nsSel := dnsPeer["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any); nsSel["kubernetes.io/metadata.name"] != "kube-system" || len(nsSel) != 1 {
		t.Errorf("CoreDNS namespaceSelector = %v", nsSel)
	}
	if podSel := dnsPeer["podSelector"].(map[string]any)["matchLabels"].(map[string]any); podSel["k8s-app"] != "kube-dns" || len(podSel) != 1 {
		t.Errorf("CoreDNS podSelector = %v", podSel)
	}
	dnsPorts := dnsRule["ports"].([]any)
	if len(dnsPorts) != 2 || dnsPorts[0].(map[string]any)["protocol"] != "UDP" || dnsPorts[0].(map[string]any)["port"] != float64(53) ||
		dnsPorts[1].(map[string]any)["protocol"] != "TCP" || dnsPorts[1].(map[string]any)["port"] != float64(53) {
		t.Errorf("CoreDNS ports = %v, want UDP/53 and TCP/53", dnsPorts)
	}

	sameEnvOut := egress[1].(map[string]any)["to"].([]any)[0].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
	if sameEnvOut[projectLabel] != "acme" || sameEnvOut[environmentLabel] != "staging" || len(sameEnvOut) != 2 {
		t.Errorf("same-env egress labels = %v", sameEnvOut)
	}

	ipBlock := egress[2].(map[string]any)["to"].([]any)[0].(map[string]any)["ipBlock"].(map[string]any)
	if ipBlock["cidr"] != "0.0.0.0/0" {
		t.Errorf("ipBlock cidr = %v, want 0.0.0.0/0", ipBlock["cidr"])
	}
	var gotExcept []string
	for _, e := range ipBlock["except"].([]any) {
		gotExcept = append(gotExcept, e.(string))
	}
	wantExcept := []string{
		"10.42.0.0/16",
		"10.43.0.0/16",
		"169.254.0.0/16",
		"10.0.1.3/32",
		"10.0.1.4/32",
		"192.0.2.10/32",
		"192.0.2.11/32",
	}
	if !slices.Equal(gotExcept, wantExcept) {
		t.Errorf("ipBlock except = %v, want %v", gotExcept, wantExcept)
	}

	deployPod := parsed[1].Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if got, ok := deployPod["automountServiceAccountToken"].(bool); !ok || got {
		t.Errorf("Deployment automountServiceAccountToken = %#v, want false", deployPod["automountServiceAccountToken"])
	}
	cronPod := parsed[3].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if got, ok := cronPod["automountServiceAccountToken"].(bool); !ok || got {
		t.Errorf("CronJob automountServiceAccountToken = %#v, want false", cronPod["automountServiceAccountToken"])
	}
}

func TestOwnNamespaceExactAndPrefix(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]bool{
		"default":              true,
		"cert-manager":         true,
		"moostack-system":      true,
		"moostack-system-web":  true,
		"moostack-system-a-b":  true,
		"kube-system":          true,
		"kube-public":          true,
		"moostack-prod-web":    false,
		"acme-main-moostack":   false,
		"acme-moostack-system": false,
	} {
		if got := ownNamespace(name); got != want {
			t.Errorf("ownNamespace(%q) = %t, want %t", name, got, want)
		}
	}
}

func TestUniqueIPv4AndNetworkPolicyYAMLSpecialWords(t *testing.T) {
	t.Parallel()
	in := []netip.Addr{
		netip.MustParseAddr("10.0.1.10"),
		netip.MustParseAddr("2001:db8::1"),
		netip.MustParseAddr("fe80::1%eth0"),
		netip.MustParseAddr("::ffff:10.0.1.2"),
		netip.MustParseAddr("10.0.1.2"),
		{},
		netip.MustParseAddr("192.0.2.1"),
	}
	snapshot := slices.Clone(in)
	got := uniqueIPv4(in)
	want := []netip.Addr{
		netip.MustParseAddr("10.0.1.2"),
		netip.MustParseAddr("10.0.1.10"),
		netip.MustParseAddr("192.0.2.1"),
	}
	if !slices.Equal(got, want) {
		t.Errorf("uniqueIPv4 = %v, want %v", got, want)
	}
	if !slices.Equal(in, snapshot) {
		t.Errorf("uniqueIPv4 mutated input slice: %v != %v", in, snapshot)
	}

	app := model.App{
		Project:     "no",
		Environment: "on",
		Name:        "yes",
		Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
	}
	objs, err := objectsOf(app, got...)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsed, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	spec := parsed[0].Object["spec"].(map[string]any)
	inLabels := spec["ingress"].([]any)[1].(map[string]any)["from"].([]any)[0].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
	outLabels := spec["egress"].([]any)[1].(map[string]any)["to"].([]any)[0].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
	for side, labels := range map[string]map[string]any{"ingress": inLabels, "egress": outLabels} {
		if labels[projectLabel] != "no" || labels[environmentLabel] != "on" {
			t.Errorf("%s same-env labels = %#v, want project=no environment=on", side, labels)
		}
	}
}
