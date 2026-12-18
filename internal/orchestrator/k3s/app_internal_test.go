package k3s

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
)

func decodeTypedK8s(kind string, raw []byte) error {
	var target any
	switch kind {
	case "Namespace":
		target = &corev1.Namespace{}
	case "NetworkPolicy":
		target = &networkingv1.NetworkPolicy{}
	case "Secret":
		target = &corev1.Secret{}
	case "PersistentVolumeClaim":
		target = &corev1.PersistentVolumeClaim{}
	case "Deployment":
		target = &appsv1.Deployment{}
	case "Service":
		target = &corev1.Service{}
	case "CronJob":
		target = &batchv1.CronJob{}
	case "Ingress":
		target = &networkingv1.Ingress{}
	case "RoleBinding":
		target = &rbacv1.RoleBinding{}
	default:
		return fmt.Errorf("unexpected kind %q", kind)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(target)
}

func validateUnstructured(objs ...*unstructured.Unstructured) (err error) {
	if len(objs) == 0 {
		return fmt.Errorf("expected at least one object")
	}
	for i, o := range objs {
		if o == nil {
			return fmt.Errorf("object[%d] is nil", i)
		}
		var copied *unstructured.Unstructured
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("%s/%s DeepCopy panicked: %v", o.GetKind(), o.GetName(), r)
				}
			}()
			copied = o.DeepCopy()
		}()
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(copied, o) {
			return fmt.Errorf("%s/%s DeepCopy diverged", o.GetKind(), o.GetName())
		}
		raw, merr := o.MarshalJSON()
		if merr != nil {
			return fmt.Errorf("%s/%s MarshalJSON: %w", o.GetKind(), o.GetName(), merr)
		}
		var rt unstructured.Unstructured
		if uerr := rt.UnmarshalJSON(raw); uerr != nil {
			return fmt.Errorf("%s/%s UnmarshalJSON: %w", o.GetKind(), o.GetName(), uerr)
		}
		if !reflect.DeepEqual(&rt, o) {
			return fmt.Errorf("%s/%s JSON round-trip diverged", o.GetKind(), o.GetName())
		}
		if terr := decodeTypedK8s(o.GetKind(), raw); terr != nil {
			return fmt.Errorf("%s/%s typed decode: %w", o.GetKind(), o.GetName(), terr)
		}
	}
	return nil
}

func assertValidUnstructured(t *testing.T, objs ...*unstructured.Unstructured) {
	t.Helper()
	if err := validateUnstructured(objs...); err != nil {
		t.Fatal(err)
	}
}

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
			space, parsed, err := objectsOf(app)
			if err != nil {
				t.Fatalf("objectsOf: %v", err)
			}
			assertValidUnstructured(t, append([]*unstructured.Unstructured{space}, parsed...)...)
			if len(parsed) != 4 {
				t.Fatalf("len(parsed) = %d, want 4", len(parsed))
			}
			deploy := parsed[2].Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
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
			cronSpec := parsed[3].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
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
		if envVal != "K" && envVal != "S" && model.CheckEnvName(envVal) == nil && len(envVal) <= maxSecretKey {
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
		space, parsed, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		assertValidUnstructured(t, append([]*unstructured.Unstructured{space}, parsed...)...)
		wantDocs := 6
		if hasVol {
			wantDocs = 7
		}
		if len(parsed) != wantDocs {
			t.Fatalf("len(parsed) = %d, want %d", len(parsed), wantDocs)
		}
		if parsed[0].GetKind() != "NetworkPolicy" || parsed[0].GetName() != appDefaultPolicyName {
			t.Fatalf("parsed[0] = %s/%s, want NetworkPolicy/%s", parsed[0].GetKind(), parsed[0].GetName(), appDefaultPolicyName)
		}
		if parsed[1].GetKind() != "RoleBinding" || parsed[1].GetName() != serverExecRoleBindingName {
			t.Fatalf("parsed[1] = %s/%s, want RoleBinding/%s", parsed[1].GetKind(), parsed[1].GetName(), serverExecRoleBindingName)
		}
		wantContainerSecName := ContainerSecretOf("web", "web", env)
		wantCronSecName := CronSecretOf("web", "nightly", app.Cron[0].Env)
		if parsed[2].GetKind() != "Secret" || parsed[2].GetName() != wantContainerSecName {
			t.Fatalf("parsed[2] = %s/%s, want Secret/%s", parsed[2].GetKind(), parsed[2].GetName(), wantContainerSecName)
		}
		if parsed[3].GetKind() != "Secret" || parsed[3].GetName() != wantCronSecName {
			t.Fatalf("parsed[3] = %s/%s, want Secret/%s", parsed[3].GetKind(), parsed[3].GetName(), wantCronSecName)
		}
		if imm, ok, _ := unstructured.NestedBool(parsed[2].Object, "immutable"); !ok || !imm {
			t.Errorf("container Secret immutable = (%v, %t), want true", imm, ok)
		}
		if imm, ok, _ := unstructured.NestedBool(parsed[3].Object, "immutable"); !ok || !imm {
			t.Errorf("cron Secret immutable = (%v, %t), want true", imm, ok)
		}
		containerSecData := parsed[2].Object["data"].(map[string]any)
		wantContainerSec := map[string]string{"S": cmdArg}
		if envVal != "K" && envVal != "S" && model.CheckEnvName(envVal) == nil && len(envVal) <= maxSecretKey {
			wantContainerSec[envVal] = cmdArg
		}
		for k, v := range wantContainerSec {
			if raw, ok := containerSecData[k].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(v)) {
				t.Errorf("container secret[%q] = %#v, want base64(%q)", k, containerSecData[k], v)
			}
		}
		cronSecData := parsed[3].Object["data"].(map[string]any)
		if raw, ok := cronSecData["S"].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(cmdArg)) {
			t.Errorf("cron secret[S] = %#v, want base64(%q)", cronSecData["S"], cmdArg)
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
			if gotStrategy["type"] != "RollingUpdate" || ru == nil || ru["maxUnavailable"] != int64(0) || ru["maxSurge"] != int64(1) {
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
		if ref, _ := gotS["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any); ref["name"] != wantContainerSecName || ref["key"] != "S" {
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
		ref := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}
		rawSec := workloadSecret(ref, "env-container-web-0123456789ab", containerLabels(ref, "web"), map[string]string{envVal: base64.StdEncoding.EncodeToString([]byte(cmdArg))})
		assertValidUnstructured(t, rawSec)
		rawData := rawSec.Object["data"].(map[string]any)
		if raw, ok := rawData[envVal].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(cmdArg)) {
			t.Errorf("raw secret[%q] = %#v, want base64(%q)", envVal, rawData[envVal], cmdArg)
		}
	})
}

func TestObjectsOfQuotesSpecialSecretMapKeys(t *testing.T) {
	scalarB64 := func(b64 string) string {
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			t.Fatalf("decode %q: %v", b64, err)
		}
		return string(raw)
	}
	wantPlain := map[string]string{
		"yes":   scalarB64("null"),
		"no":    scalarB64("true"),
		"on":    scalarB64("0404"),
		"off":   scalarB64("1234"),
		"true":  scalarB64("1e10"),
		"false": scalarB64("0x10"),
		"null":  scalarB64("0o10"),
	}
	env := make(map[string]model.Value, len(wantPlain))
	for k, v := range wantPlain {
		env[k] = model.Value{Value: v, Secret: true}
	}
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "web",
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Env: env,
		}},
	}
	space, parsed, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	assertValidUnstructured(t, append([]*unstructured.Unstructured{space}, parsed...)...)
	if len(parsed) != 4 {
		t.Fatalf("len(parsed) = %d, want 4", len(parsed))
	}
	data := parsed[2].Object["data"].(map[string]any)
	for k, want := range wantPlain {
		if raw, ok := data[k].(string); !ok || raw != base64.StdEncoding.EncodeToString([]byte(want)) {
			t.Errorf("secret %q = %#v, want base64(%q)", k, data[k], want)
		}
	}
	special := map[string]string{
		"<<":   base64.StdEncoding.EncodeToString([]byte("v1")),
		"\t\n": base64.StdEncoding.EncodeToString([]byte("v2")),
		"yes":  base64.StdEncoding.EncodeToString([]byte("v3")),
		"no":   base64.StdEncoding.EncodeToString([]byte("v4")),
	}
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}
	secObj := workloadSecret(ref, "env-container-web-0123456789ab", containerLabels(ref, "web"), special)
	assertValidUnstructured(t, secObj)
	secData := secObj.Object["data"].(map[string]any)
	for k, want := range special {
		if raw, ok := secData[k].(string); !ok || raw != want {
			t.Errorf("secret %q = %#v, want %q", k, secData[k], want)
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
				Env: map[string]model.Value{
					"BIN":     {Value: "\xff\t\n"},
					"BIN_SEC": {Value: "\xff\t\n", Secret: true},
				},
			},
		},
	}
	space, own, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	var gotSecret string
	for _, o := range append([]*unstructured.Unstructured{space}, own...) {
		if copied := o.DeepCopy(); !reflect.DeepEqual(copied, o) {
			t.Fatalf("%s/%s DeepCopy diverged", o.GetKind(), o.GetName())
		}
		raw, err := o.MarshalJSON()
		if err != nil {
			t.Fatalf("%s/%s MarshalJSON: %v", o.GetKind(), o.GetName(), err)
		}
		var rt unstructured.Unstructured
		if err := rt.UnmarshalJSON(raw); err != nil {
			t.Fatalf("%s/%s UnmarshalJSON: %v", o.GetKind(), o.GetName(), err)
		}
		if err := decodeTypedK8s(o.GetKind(), raw); err != nil {
			t.Fatalf("%s/%s typed decode: %v", o.GetKind(), o.GetName(), err)
		}
		if o.GetKind() == "Secret" {
			data, _, _ := unstructured.NestedStringMap(rt.Object, "data")
			decoded, err := base64.StdEncoding.DecodeString(data["BIN_SEC"])
			if err != nil {
				t.Fatalf("decode BIN_SEC: %v", err)
			}
			gotSecret = string(decoded)
		}
	}
	if gotSecret != "\xff\t\n" {
		t.Errorf("Secret BIN_SEC decoded = %q, want %q", gotSecret, "\xff\t\n")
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
	_, parsed, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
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
		if spec["storageClassName"] != "local-path" {
			t.Errorf("PVC %s storageClassName = %v, want local-path", o.GetName(), spec["storageClassName"])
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
	if _, _, err := objectsOf(noCollision); err != nil {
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
	_, parsed, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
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
	wantLabels := map[string]string{managedByLabel: managedByValue, projectLabel: "acme", environmentLabel: "prod", appLabel: "shop", cronLabel: "web"}
	if got := cj.GetLabels(); len(got) != len(wantLabels) || got[managedByLabel] != managedByValue || got[projectLabel] != "acme" || got[environmentLabel] != "prod" || got[appLabel] != "shop" || got[cronLabel] != "web" {
		t.Errorf("CronJob labels = %v, want %v", got, wantLabels)
	}
	spec := cj.Object["spec"].(map[string]any)
	if spec["schedule"] != "0 3 * * *" || spec["concurrencyPolicy"] != "Forbid" {
		t.Errorf("CronJob spec = %v", spec)
	}
	jt := spec["jobTemplate"].(map[string]any)
	jtLabels := jt["metadata"].(map[string]any)["labels"].(map[string]any)
	if len(jtLabels) != len(wantLabels) || jtLabels[managedByLabel] != managedByValue || jtLabels[projectLabel] != "acme" || jtLabels[environmentLabel] != "prod" || jtLabels[appLabel] != "shop" || jtLabels[cronLabel] != "web" {
		t.Errorf("CronJob jobTemplate labels = %v, want %v", jtLabels, wantLabels)
	}
	tpl := jt["spec"].(map[string]any)["template"].(map[string]any)
	tplMeta := tpl["metadata"].(map[string]any)
	if _, hasAnn := tplMeta["annotations"]; hasAnn {
		t.Errorf("CronJob pod template unexpectedly carries annotations: %v", tplMeta["annotations"])
	}
	tplLabels := tplMeta["labels"].(map[string]any)
	if len(tplLabels) != len(wantLabels) || tplLabels[managedByLabel] != managedByValue || tplLabels[projectLabel] != "acme" || tplLabels[environmentLabel] != "prod" || tplLabels[appLabel] != "shop" || tplLabels[cronLabel] != "web" {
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
	if sc["runAsUser"] != int64(1000) || sc["runAsGroup"] != int64(2000) {
		t.Errorf("CronJob securityContext = %v", sc)
	}
	gotEnv := c["env"].([]any)
	if len(gotEnv) != 2 || gotEnv[0].(map[string]any)["name"] != "MODE" || gotEnv[0].(map[string]any)["value"] != "fast" {
		t.Errorf("CronJob env[0] = %v", gotEnv)
	}
	secRef := gotEnv[1].(map[string]any)["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any)
	wantShopCronSec := CronSecretOf("shop", "web", app.Cron[0].Env)
	if gotEnv[1].(map[string]any)["name"] != "TOKEN" || secRef["name"] != wantShopCronSec || secRef["key"] != "TOKEN" {
		t.Errorf("CronJob env[1] = %v, want secretKeyRef %s/TOKEN", gotEnv[1], wantShopCronSec)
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
	_, coParsed, err := objectsOf(cronOnly)
	if err != nil {
		t.Fatalf("objectsOf(cronOnly): %v", err)
	}
	wantCronOnlySec := CronSecretOf("nightly", "backup", cronOnly.Cron[0].Env)
	if len(coParsed) != 5 || coParsed[0].GetKind() != "NetworkPolicy" || coParsed[0].GetName() != appDefaultPolicyName || coParsed[1].GetKind() != "RoleBinding" || coParsed[1].GetName() != serverExecRoleBindingName || coParsed[2].GetKind() != "Secret" || coParsed[2].GetName() != wantCronOnlySec || coParsed[3].GetKind() != "PersistentVolumeClaim" || coParsed[3].GetName() != "backups" || coParsed[4].GetKind() != "CronJob" || coParsed[4].GetName() != "backup" {
		t.Fatalf("cronOnly objects = %v, want NetworkPolicy/%s, RoleBinding/%s, Secret/%s, PVC/backups, CronJob/backup", coParsed, appDefaultPolicyName, serverExecRoleBindingName, wantCronOnlySec)
	}
	coC := coParsed[4].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	if coSC := coC["securityContext"].(map[string]any); coSC["runAsUser"] != int64(0) || coSC["runAsGroup"] != nil {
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
		_, parsed, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		wantCronSec := CronSecretOf("nightly", "backup", app.Cron[0].Env)
		if len(parsed) != 4 || parsed[0].GetKind() != "NetworkPolicy" || parsed[1].GetKind() != "RoleBinding" || parsed[2].GetKind() != "Secret" || parsed[2].GetName() != wantCronSec {
			t.Fatalf("objects = %v, want NetworkPolicy/%s, RoleBinding/%s, Secret/%s, and CronJob/backup", parsed, appDefaultPolicyName, serverExecRoleBindingName, wantCronSec)
		}
		if imm, ok, _ := unstructured.NestedBool(parsed[2].Object, "immutable"); !ok || !imm {
			t.Errorf("Secret immutable = (%v, %t), want true", imm, ok)
		}
		data := parsed[2].Object["data"].(map[string]any)
		if got, ok := data["KEY"].(string); !ok || got != "" {
			t.Errorf("data[KEY] = %#v, want empty string", data["KEY"])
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
		_, parsed, err := objectsOf(app)
		if err != nil {
			t.Fatalf("objectsOf: %v", err)
		}
		secByName := map[string]map[string]any{}
		for _, doc := range parsed {
			if doc.GetKind() == "Secret" {
				if imm, ok, _ := unstructured.NestedBool(doc.Object, "immutable"); !ok || !imm {
					t.Errorf("Secret/%s immutable = (%v, %t), want true", doc.GetName(), imm, ok)
				}
				secByName[doc.GetName()] = doc.Object["data"].(map[string]any)
				continue
			}
			raw, err := doc.MarshalJSON()
			if err != nil {
				t.Fatalf("%s/%s MarshalJSON: %v", doc.GetKind(), doc.GetName(), err)
			}
			if strings.Contains(string(raw), sentinel) {
				t.Fatalf("%s/%s leaked secret sentinel", doc.GetKind(), doc.GetName())
			}
		}
		wantContainerSec := ContainerSecretOf("shop", "web", app.Containers[0].Env)
		wantCronSec := CronSecretOf("shop", "web", app.Cron[0].Env)
		wantDecoded := map[string]map[string]string{
			wantContainerSec: {
				"TOKEN":   sentinel + "-$(PLAIN)-${secrets.X}-$$9.99\x00\nline",
				"NUM":     "0404",
				"BOOL":    "true",
				"NULLSTR": "null",
				"DIGITS":  "1234",
			},
			wantCronSec: {
				"TOKEN": sentinel + "-cron",
			},
		}
		if len(secByName) != len(wantDecoded) {
			t.Fatalf("emitted %d secrets, want %d", len(secByName), len(wantDecoded))
		}
		for secName, wantEntries := range wantDecoded {
			secData, ok := secByName[secName]
			if !ok {
				t.Fatalf("missing Secret/%s", secName)
			}
			if len(secData) != len(wantEntries) {
				t.Errorf("Secret/%s has %d keys, want %d", secName, len(secData), len(wantEntries))
			}
			for k, want := range wantEntries {
				b64, ok := secData[k].(string)
				if !ok {
					t.Fatalf("Secret/%s data[%q] missing or non-string: %#v", secName, k, secData[k])
				}
				got, err := base64.StdEncoding.DecodeString(b64)
				if err != nil || string(got) != want {
					t.Errorf("Secret/%s data[%q] decoded = %q (%v), want %q", secName, k, string(got), err, want)
				}
			}
		}
	})

	t.Run("workloadSecretData hash is deterministic and injective across quoting boundaries invalid utf8 and template changes", func(t *testing.T) {
		_, h1 := workloadSecretData(map[string]model.Value{"A": {Value: "1\"\nB=\"2", Secret: true}})
		_, h2 := workloadSecretData(map[string]model.Value{"A": {Value: "1", Secret: true}, "B": {Value: "2", Secret: true}})
		if h1 == h2 {
			t.Errorf("workloadSecretData hash collided across quoting boundary: %s", h1)
		}
		_, h3 := workloadSecretData(map[string]model.Value{"A": {Value: "https://a.example.com/?k=s", Secret: true}})
		_, h4 := workloadSecretData(map[string]model.Value{"A": {Value: "https://b.example.com/?k=s", Secret: true}})
		if h3 == h4 {
			t.Errorf("workloadSecretData hash did not change on template-only change: %s", h3)
		}
		_, h5 := workloadSecretData(map[string]model.Value{"A": {Value: "\xff", Secret: true}})
		_, h6 := workloadSecretData(map[string]model.Value{"A": {Value: "\xef\xbf\xbd", Secret: true}})
		if h5 == h6 {
			t.Errorf("workloadSecretData hash collided between raw invalid UTF-8 and replacement rune: %s", h5)
		}
		_, hPlain := workloadSecretData(map[string]model.Value{"A": {Value: "1", Secret: true}, "PLAIN": {Value: "x"}})
		_, hNoPlain := workloadSecretData(map[string]model.Value{"A": {Value: "1", Secret: true}})
		if hPlain != hNoPlain || len(hPlain) != 12 {
			t.Errorf("workloadSecretData hash affected by non-secret env or wrong length: %q vs %q", hPlain, hNoPlain)
		}
	})

	t.Run("checkSecretKeys orders multiple errors deterministically without echoing secret value and allows long cron plain env", func(t *testing.T) {
		tooLongA := "A_" + strings.Repeat("X", 252)
		tooLongB := "B_" + strings.Repeat("X", 252)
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
	_, parsed, err := objectsOf(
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
	if len(parsed) != 5 {
		t.Fatalf("len(parsed) = %d, want 5 (NetworkPolicy, RoleBinding, Deployment, Service, CronJob)", len(parsed))
	}
	np := parsed[0]
	if np.GetKind() != "NetworkPolicy" || np.GetName() != "app-default" || np.GetNamespace() != "acme-staging-shop" {
		t.Fatalf("first object = %s/%s in %s, want NetworkPolicy/app-default in acme-staging-shop", np.GetKind(), np.GetName(), np.GetNamespace())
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
	if len(dnsPorts) != 2 || dnsPorts[0].(map[string]any)["protocol"] != "UDP" || dnsPorts[0].(map[string]any)["port"] != int64(53) ||
		dnsPorts[1].(map[string]any)["protocol"] != "TCP" || dnsPorts[1].(map[string]any)["port"] != int64(53) {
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

	deployPod := parsed[2].Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if got, ok := deployPod["automountServiceAccountToken"].(bool); !ok || got {
		t.Errorf("Deployment automountServiceAccountToken = %#v, want false", deployPod["automountServiceAccountToken"])
	}
	cronPod := parsed[4].Object["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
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
	_, parsed, err := objectsOf(app, got...)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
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

func TestPerWorkloadImmutableSecretsAndNamedPorts(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{
			{
				Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 2,
				PreStart: &model.Command{Command: []string{"migrate"}},
				Env: map[string]model.Value{
					"DB_PASS": {Value: "p2", Secret: true},
					"API_KEY": {Value: "p1", Secret: true},
					"PLAIN":   {Value: "visible"},
				},
			},
			{
				Name: "worker", Image: "example.test/worker:1", Replicas: 1,
				Env: map[string]model.Value{"MODE": {Value: "fast"}},
			},
		},
		Cron: []model.Cron{
			{
				Name: "web", Image: "example.test/cron:1", Schedule: "0 3 * * *",
				Env: map[string]model.Value{"TOKEN": {Value: "cron-val", Secret: true}},
			},
			{
				Name: "cleanup", Image: "example.test/cleanup:1", Schedule: "0 4 * * *",
				Env: map[string]model.Value{"DRY_RUN": {Value: "1"}},
			},
		},
	}

	webSum := sha256.Sum256([]byte("API_KEY=\"p1\"\nDB_PASS=\"p2\"\n"))
	wantWebSecret := "env-container-web-" + hex.EncodeToString(webSum[:6])
	cronSum := sha256.Sum256([]byte("TOKEN=\"cron-val\"\n"))
	wantCronSecret := "env-cron-web-" + hex.EncodeToString(cronSum[:6])

	_, parsed, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}

	secrets := map[string]*unstructured.Unstructured{}
	deps := map[string]*unstructured.Unstructured{}
	svcs := map[string]*unstructured.Unstructured{}
	crons := map[string]*unstructured.Unstructured{}
	for _, o := range parsed {
		switch o.GetKind() {
		case "Secret":
			secrets[o.GetName()] = o
		case "Deployment":
			deps[o.GetName()] = o
		case "Service":
			svcs[o.GetName()] = o
		case "CronJob":
			crons[o.GetName()] = o
		}
	}

	if len(secrets) != 2 {
		t.Fatalf("emitted %d secrets (%v), want 2 (%s, %s)", len(secrets), secrets, wantWebSecret, wantCronSecret)
	}
	for name, wantData := range map[string]map[string]string{
		wantWebSecret:  {"API_KEY": "p1", "DB_PASS": "p2"},
		wantCronSecret: {"TOKEN": "cron-val"},
	} {
		s, ok := secrets[name]
		if !ok {
			t.Fatalf("missing Secret %s", name)
		}
		if imm, ok, _ := unstructured.NestedBool(s.Object, "immutable"); !ok || !imm {
			t.Errorf("Secret %s immutable = (%v, %t), want true", name, imm, ok)
		}
		if s.GetLabels()[managedByLabel] != managedByValue || s.GetLabels()[projectLabel] != "acme" || s.GetLabels()[environmentLabel] != "prod" || s.GetLabels()[appLabel] != "shop" || len(s.GetLabels()) != 5 {
			t.Errorf("Secret %s labels = %v, want full app + workload labels", name, s.GetLabels())
		}
		data, _, _ := unstructured.NestedStringMap(s.Object, "data")
		if len(data) != len(wantData) {
			t.Errorf("Secret %s data keys = %v, want %v", name, data, wantData)
		}
		for k, wantVal := range wantData {
			raw, err := base64.StdEncoding.DecodeString(data[k])
			if err != nil || string(raw) != wantVal {
				t.Errorf("Secret %s data[%s] = %q (%v), want %q", name, k, string(raw), err, wantVal)
			}
		}
	}

	webDep := deps["web"]
	if ann, found, _ := unstructured.NestedStringMap(webDep.Object, "spec", "template", "metadata", "annotations"); found && len(ann) > 0 {
		t.Errorf("web Deployment pod template carries annotations %v, want none", ann)
	}
	webSpec, _, _ := unstructured.NestedMap(webDep.Object, "spec", "template", "spec")
	for _, field := range []string{"containers", "initContainers"} {
		ctr := webSpec[field].([]any)[0].(map[string]any)
		for _, item := range ctr["env"].([]any) {
			m := item.(map[string]any)
			if m["name"] == "API_KEY" || m["name"] == "DB_PASS" {
				ref := m["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any)
				if ref["name"] != wantWebSecret || ref["key"] != m["name"] {
					t.Errorf("web %s env %s secretKeyRef = %v, want %s/%s", field, m["name"], ref, wantWebSecret, m["name"])
				}
			}
		}
	}
	mainCtr := webSpec["containers"].([]any)[0].(map[string]any)
	ports := mainCtr["ports"].([]any)
	if len(ports) != 1 {
		t.Fatalf("web container ports = %v, want 1", ports)
	}
	p0 := ports[0].(map[string]any)
	if p0["name"] != "app" || p0["containerPort"] != int64(8080) {
		t.Errorf("web container port = %#v, want name=app containerPort=8080", p0)
	}

	webSvc := svcs["web"]
	svcPorts, _, _ := unstructured.NestedSlice(webSvc.Object, "spec", "ports")
	if len(svcPorts) != 1 {
		t.Fatalf("web Service ports = %v, want 1", svcPorts)
	}
	sp0 := svcPorts[0].(map[string]any)
	if sp0["name"] != "p8080" || sp0["port"] != int64(8080) || sp0["targetPort"] != "app" {
		t.Errorf("web Service port = %#v, want name=p8080 port=8080 targetPort=app", sp0)
	}
	if _, ok := svcs["worker"]; ok {
		t.Errorf("worker container without port unexpectedly emitted a Service")
	}

	cronWeb := crons["web"]
	cronCtr, _, _ := unstructured.NestedSlice(cronWeb.Object, "spec", "jobTemplate", "spec", "template", "spec", "containers")
	cronEnv := cronCtr[0].(map[string]any)["env"].([]any)[0].(map[string]any)
	cronRef := cronEnv["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any)
	if cronRef["name"] != wantCronSecret || cronRef["key"] != "TOKEN" {
		t.Errorf("cron web env TOKEN secretKeyRef = %v, want %s/TOKEN", cronRef, wantCronSecret)
	}

	for _, port := range []int{1, 65535} {
		boundaryApp := model.App{
			Project: "acme", Environment: "prod", Name: "ports",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: port, Replicas: 1}},
		}
		_, bParsed, err := objectsOf(boundaryApp)
		if err != nil {
			t.Fatalf("objectsOf(port=%d): %v", port, err)
		}
		wantSvcPortName := servicePortName(port)
		for _, o := range bParsed {
			if o.GetKind() == "Service" {
				ps, _, _ := unstructured.NestedSlice(o.Object, "spec", "ports")
				p := ps[0].(map[string]any)
				if p["name"] != wantSvcPortName || p["targetPort"] != "app" {
					t.Errorf("port %d Service port = %#v, want name=%s targetPort=app", port, p, wantSvcPortName)
				}
			}
		}
	}
}

func TestObjectsOfUnstructuredContractAndNoAliasing(t *testing.T) {
	t.Parallel()
	gid := int64(1001)
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.com",
		Containers: []model.Container{
			{
				Name:        "web",
				Image:       "example.test/web:1",
				Port:        8080,
				Replicas:    1,
				Strategy:    model.StrategyRolling,
				StopDelay:   5,
				Entrypoint:  []string{"/bin/web"},
				Command:     []string{"--serve"},
				User:        &model.User{ID: 1000, Group: &gid},
				Env:         map[string]model.Value{"TOKEN": {Value: "s", Secret: true}, "MODE": {Value: "prod"}},
				Volumes:     []model.Volume{{Name: "uploads", Path: "/uploads"}},
				Healthcheck: &model.Healthcheck{Path: "/healthz"},
				PreStart:    &model.Command{Entrypoint: []string{"/bin/init"}, Command: []string{"--migrate"}},
			},
			{
				Name:        "db",
				Image:       "example.test/db:1",
				Port:        5432,
				Replicas:    1,
				Volumes:     []model.Volume{{Name: "data", Path: "/data"}},
				Healthcheck: &model.Healthcheck{Command: []string{"pg_isready"}},
			},
			{
				Name:     "cache",
				Image:    "example.test/cache:1",
				Port:     6379,
				Replicas: 2,
			},
		},
		VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "10Gi"}},
		Cron: []model.Cron{{
			Name:       "backup",
			Image:      "example.test/backup:1",
			Schedule:   "0 3 * * *",
			Entrypoint: []string{"/bin/backup"},
			Command:    []string{"--full"},
			User:       &model.User{ID: 1000, Group: &gid},
			Env:        map[string]model.Value{"KEY": {Value: "k", Secret: true}, "ENV": {Value: "prod"}},
			Volumes:    []model.Volume{{Name: "uploads", Path: "/uploads"}},
		}},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "preview", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}

	nodeIPs := []netip.Addr{netip.MustParseAddr("10.0.1.5")}
	space, own, err := objectsOf(app, nodeIPs...)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	all := append([]*unstructured.Unstructured{space}, own...)
	assertValidUnstructured(t, all...)

	seenPtrs := map[uintptr]string{}
	var walkUnique func(path string, v any)
	walkUnique = func(path string, v any) {
		switch x := v.(type) {
		case map[string]any:
			if x != nil {
				ptr := reflect.ValueOf(x).Pointer()
				if prev, dup := seenPtrs[ptr]; dup {
					t.Errorf("map pointer aliased between %s and %s", prev, path)
				}
				seenPtrs[ptr] = path
				for k, val := range x {
					walkUnique(path+"."+k, val)
				}
			}
		case []any:
			if len(x) > 0 {
				ptr := reflect.ValueOf(x).Pointer()
				if prev, dup := seenPtrs[ptr]; dup {
					t.Errorf("slice pointer aliased between %s and %s", prev, path)
				}
				seenPtrs[ptr] = path
				for i, item := range x {
					walkUnique(fmt.Sprintf("%s[%d]", path, i), item)
				}
			}
		}
	}
	for _, o := range all {
		walkUnique(o.GetKind()+"/"+o.GetName(), o.Object)
	}

	beforeJSON := make([][]byte, len(all))
	for i, o := range all {
		raw, err := o.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON(%s/%s): %v", o.GetKind(), o.GetName(), err)
		}
		beforeJSON[i] = raw
	}
	app.Containers[0].Entrypoint[0] = "/mutated"
	app.Containers[0].Command[0] = "--mutated"
	app.Containers[0].Env["MODE"] = model.Value{Value: "mutated"}
	app.Containers[0].Volumes[0].Path = "/mutated"
	app.Containers[1].Healthcheck.Command[0] = "mutated"
	app.Cron[0].Entrypoint[0] = "/mutated"
	app.Routes[0].Host = "mutated.example.com"
	nodeIPs[0] = netip.MustParseAddr("192.0.2.99")
	for i, o := range all {
		after, err := o.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON(%s/%s) after input mutation: %v", o.GetKind(), o.GetName(), err)
		}
		if !bytes.Equal(after, beforeJSON[i]) {
			t.Errorf("mutating caller input changed emitted %s/%s", o.GetKind(), o.GetName())
		}
	}

	if m := stringMap(nil); m == nil || len(m) != 0 {
		t.Errorf("stringMap(nil) = %#v, want empty non-nil map", m)
	}
	if m := stringMap(map[string]string{}); m == nil || len(m) != 0 {
		t.Errorf("stringMap(empty) = %#v, want empty non-nil map", m)
	}
	if s := stringSlice(nil); len(s) != 0 {
		t.Errorf("stringSlice(nil) = %#v, want empty slice", s)
	}
	if s := stringSlice([]string{}); len(s) != 0 {
		t.Errorf("stringSlice(empty) = %#v, want empty slice", s)
	}

	byKey := map[string]*unstructured.Unstructured{}
	for _, o := range own {
		byKey[o.GetKind()+"/"+o.GetName()] = o
	}

	webDep := byKey["Deployment/web"]
	webSvc := byKey["Service/web"]
	webDep.Object["metadata"].(map[string]any)["labels"].(map[string]any)["mutated"] = "yes"
	webDep.Object["spec"].(map[string]any)["selector"].(map[string]any)["matchLabels"].(map[string]any)["mutated"] = "yes"
	webPodSpec := webDep.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	webPodSpec["containers"].([]any)[0].(map[string]any)["volumeMounts"].([]any)[0].(map[string]any)["mountPath"] = "/mutated"

	if got, _, _ := unstructured.NestedStringMap(webDep.Object, "spec", "template", "metadata", "labels"); got["mutated"] != "" {
		t.Errorf("Deployment metadata.labels aliased pod template labels: %v", got)
	}
	if got := webSvc.GetLabels(); got["mutated"] != "" {
		t.Errorf("Deployment metadata.labels aliased Service metadata.labels: %v", got)
	}
	if got, _, _ := unstructured.NestedStringMap(webSvc.Object, "spec", "selector"); got["mutated"] != "" {
		t.Errorf("Deployment selector.matchLabels aliased Service spec.selector: %v", got)
	}
	initMount := webPodSpec["initContainers"].([]any)[0].(map[string]any)["volumeMounts"].([]any)[0].(map[string]any)
	if initMount["mountPath"] != "/uploads" {
		t.Errorf("container volumeMounts aliased initContainer volumeMounts: %v", initMount)
	}

	cron := byKey["CronJob/backup"]
	cron.Object["metadata"].(map[string]any)["labels"].(map[string]any)["mutated"] = "yes"
	if got, _, _ := unstructured.NestedStringMap(cron.Object, "spec", "jobTemplate", "metadata", "labels"); got["mutated"] != "" {
		t.Errorf("CronJob metadata.labels aliased jobTemplate.metadata.labels: %v", got)
	}
	if got, _, _ := unstructured.NestedStringMap(cron.Object, "spec", "jobTemplate", "spec", "template", "metadata", "labels"); got["mutated"] != "" {
		t.Errorf("CronJob metadata.labels aliased jobTemplate pod labels: %v", got)
	}
}

func TestAssertValidUnstructuredRejectsInvalidTypes(t *testing.T) {
	t.Parallel()
	if err := validateUnstructured(); err == nil {
		t.Error("validateUnstructured() accepted empty slice")
	}
	if err := validateUnstructured(nil); err == nil {
		t.Error("validateUnstructured(nil) accepted nil object")
	}
	bad := map[string]*unstructured.Unstructured{
		"int field": {Object: map[string]any{
			"apiVersion": "v1", "kind": "Service",
			"metadata": map[string]any{"name": "web"},
			"spec":     map[string]any{"ports": []any{map[string]any{"port": 80}}},
		}},
		"string slice": {Object: map[string]any{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": map[string]any{"name": "data"},
			"spec":     map[string]any{"accessModes": []string{"ReadWriteOnce"}},
		}},
		"string map": {Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": "ns", "labels": map[string]string{"a": "b"}},
		}},
		"float64 integer": {Object: map[string]any{
			"apiVersion": "v1", "kind": "Service",
			"metadata": map[string]any{"name": "web"},
			"spec":     map[string]any{"ports": []any{map[string]any{"port": float64(80)}}},
		}},
		"unknown field": {Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": "ns"},
			"bogus":    "value",
		}},
	}
	for name, o := range bad {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := validateUnstructured(o); err == nil {
				t.Errorf("validateUnstructured accepted %s", name)
			}
		})
	}
}

func TestCheckMatchesObjectsOfValidation(t *testing.T) {
	t.Parallel()
	b := &Backend{}
	cases := map[string]struct {
		app     model.App
		wantErr string
	}{
		"valid app": {
			app: model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers:  []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
				VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "10Gi"}},
			},
		},
		"invalid name": {
			app:     model.App{Project: "kube", Environment: "system", Name: "shop", Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}}},
			wantErr: "namespace of the cluster's own",
		},
		"reserved volume storage": {
			app: model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers:  []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
				VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: localStorageClass}},
			},
			wantErr: "reserved",
		},
		"invalid volume size": {
			app: model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers:  []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
				VolumeSpecs: []model.VolumeSpec{{Name: "data", SizeRaw: "not-a-size"}},
			},
			wantErr: "volume size",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkErr := b.Check(tc.app)
			_, _, objsErr := objectsOf(tc.app)
			if tc.wantErr == "" {
				if checkErr != nil || objsErr != nil {
					t.Fatalf("Check=%v objectsOf=%v, want nil", checkErr, objsErr)
				}
				return
			}
			if checkErr == nil || !strings.Contains(checkErr.Error(), tc.wantErr) {
				t.Errorf("Check = %v, want containing %q", checkErr, tc.wantErr)
			}
			if objsErr == nil || checkErr == nil || checkErr.Error() != objsErr.Error() {
				t.Errorf("Check (%v) diverged from objectsOf (%v)", checkErr, objsErr)
			}
			onClusterErr := b.CheckOnCluster(t.Context(), tc.app)
			if onClusterErr == nil || checkErr == nil || onClusterErr.Error() != checkErr.Error() {
				t.Errorf("CheckOnCluster (%v) diverged from Check (%v)", onClusterErr, checkErr)
			}
			deployErr := b.Deploy(t.Context(), tc.app, nil)
			if deployErr == nil || checkErr == nil || deployErr.Error() != checkErr.Error() {
				t.Errorf("Deploy (%v) diverged from Check (%v)", deployErr, checkErr)
			}
		})
	}
}
