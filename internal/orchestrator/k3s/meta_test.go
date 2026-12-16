package k3s

import (
	"maps"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/moostackhq/moostack/internal/model"
)

var pureKebabCase = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

var allowlistedUpstreamNames = map[string]bool{
	"CSIDriver/csi.hetzner.cloud":                             true,
	"APIService/v1beta1.metrics.k8s.io":                       true,
	"ClusterRole/system:metrics-server":                       true,
	"ClusterRole/system:aggregated-metrics-reader":            true,
	"ClusterRoleBinding/metrics-server:system:auth-delegator": true,
	"ClusterRoleBinding/system:metrics-server":                true,
}

var allowedAppLabelKeys = map[string]bool{
	"app.kubernetes.io/managed-by": true,
	"moostack.dev/project":         true,
	"moostack.dev/environment":     true,
	"moostack.dev/app":             true,
	"moostack.dev/container":       true,
	"moostack.dev/cron":            true,
	"moostack.dev/route":           true,
	"moostack.dev/default-host":    true,
	"moostack.dev/default-hosts":   true,
}

var allowedSystemLabelKeys = map[string]bool{
	"app.kubernetes.io/managed-by": true,
	"app.kubernetes.io/part-of":    true,
	"app.kubernetes.io/name":       true,
	"app.kubernetes.io/component":  true,
	"app.kubernetes.io/version":    true,
	"moostack.dev/feature":         true,
	"moostack.dev/storage":         true,
}

func testCertManagerPin() CertManagerPin {
	return CertManagerPin{
		Version:         "v1.21.3",
		Chart:           "oci://quay.io/jetstack/charts/cert-manager@sha256:e482675aec32862d323a9218293ff7de81192337998615e4378c56498473f240",
		Controller:      "sha256:9f4f96a33c7774cef24466fcd85031997531a03a8d117f151126baa8d1290dcc",
		Webhook:         "sha256:055ac8e9de6a0ba6763794838fe38944acc650f68ebe1b01dd8be079e580f458",
		CAInjector:      "sha256:083d0e906f8eb44e255fe4ff817ae54e49f9ed82e22f1011bb4e9e4f4b8a641f",
		ACMESolver:      "sha256:c8c1225bb2fe8ab37a330b77f0d8c2ee6a41210fcb54fc07ca606ab9a022b8b7",
		StartupAPICheck: "sha256:1c519d4afca1413d1e4ccd78bdc756184418ab55a34569a3b3de39d32f9974e1",
	}
}

func testClusterPins() Cluster {
	return Cluster{
		Version:             DefaultVersion,
		InstallScriptSHA256: "ed01f89fd977bf20ac1516bbebf8370bf3ddbaa55dac8aba610956a4c78cc00b",
		BinarySHA256: map[string]string{
			"amd64": "265b3ee6a3198ef14033c63ef46cbb32370d83795199fb6d1b01f21575eddbda",
			"arm64": "a779ccf1e5e2e33a62f5a29c2f1c0bbf99431e100579d4c10f0aa0742a6aa84b",
		},
		CertManager: testCertManagerPin(),
	}
}

const testMetricsServerVersion = "v0.9.0"
const testMetricsServerImage = "registry.k8s.io/metrics-server/metrics-server:v0.9.0@sha256:d9862115e7c7881280d3d75ca26bda8ffc0fc213315979575bf23ce9826205c0"

func testMetricsFeatures(enabled bool) model.ClusterFeatures {
	if !enabled {
		return model.ClusterFeatures{}
	}
	return model.ClusterFeatures{
		MetricsServer:        true,
		MetricsServerVersion: testMetricsServerVersion,
		MetricsServerImage:   testMetricsServerImage,
	}
}

const testHCloudCSIVersion = "v2.25.0"

func testHCloudImages() map[string]string {
	return map[string]string{
		"driver":                "docker.io/hetznercloud/hcloud-csi-driver:v2.25.0@sha256:feecb2cbead3cb0cc82ce7a046ddd7a1aa574319dce17edc71c5f74273fdd3b1",
		"attacher":              "registry.k8s.io/sig-storage/csi-attacher:v4.13.1@sha256:b398d0f5a30202b5261412023b24057bc5a493d8b2b5dad25ebf5c89966e1559",
		"provisioner":           "registry.k8s.io/sig-storage/csi-provisioner:v6.4.1@sha256:9e76a2c599ffd7a66f08feeb62ddec61e3545eaa442f8f8f6a495569c0b06829",
		"resizer":               "registry.k8s.io/sig-storage/csi-resizer:v2.3.1@sha256:d5b040c2f6ffb25127169feeb845aaf1fa3279e510d71fbebe386b5becc625cc",
		"node_driver_registrar": "registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.18.1@sha256:f847fb218cdf1d0f0fa79772ca6f46e11d25635eb49c06efb5dccd00b5245ef5",
		"livenessprobe":         "registry.k8s.io/sig-storage/livenessprobe:v2.20.1@sha256:d06ac4f9242654f278d9c8a4e343b0516542bfc614218d469959c6428765e97f",
	}
}

var allowedSystemPartNames = map[string]bool{
	"system":         true,
	"console":        true,
	"node-addresses": true,
	"certificates":   true,
	"traefik":        true,
	"cert-manager":   true,
	"metrics-server": true,
	"hcloud-csi":     true,
}

var allowedAnnotationKeys = map[string]bool{
	"moostack.dev/secret-hash":       true,
	"moostack.dev/ca-hash":           true,
	"cert-manager.io/cluster-issuer": true,
}

var forbiddenSelectorKeys = map[string]bool{
	"app":                       true,
	"k8s-app":                   true,
	"app.kubernetes.io/version": true,
	"moostack.dev/system":       true,
}

func mustParseYAMLDocs(t *testing.T, raw string) []*unstructured.Unstructured {
	t.Helper()
	objs, err := parse(raw)
	if err != nil {
		t.Fatalf("parse YAML: %v\n%s", err, raw)
	}
	if len(objs) == 0 {
		t.Fatalf("expected non-empty YAML documents")
	}
	return objs
}

func checkObjectName(t *testing.T, o *unstructured.Unstructured) {
	t.Helper()
	kind, name := o.GetKind(), o.GetName()
	key := kind + "/" + name
	if allowlistedUpstreamNames[key] {
		return
	}
	if !pureKebabCase.MatchString(name) {
		t.Errorf("%s name %q is not pure lowercase kebab-case", kind, name)
	}
	if strings.HasPrefix(name, "moostack-") && !(kind == "Namespace" && name == "moostack-system") {
		t.Errorf("%s name %q repeats product prefix moostack-", kind, name)
	}
	switch kind {
	case "Secret":
		if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
			t.Errorf("%s/%s fails DNS-1123 subdomain validation: %v", kind, name, errs)
		}
		if strings.HasPrefix(name, "tls-") && len(name) > 63 {
			t.Errorf("TLS %s/%s length = %d, exceeds 63", kind, name, len(name))
		}
	case "Service":
		if errs := validation.IsDNS1035Label(name); len(errs) > 0 {
			t.Errorf("%s/%s fails RFC-1035 label validation: %v", kind, name, errs)
		}
	case "ClusterRole", "ClusterRoleBinding", "ClusterIssuer":
		if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
			t.Errorf("%s/%s fails DNS-1123 subdomain validation: %v", kind, name, errs)
		}
	default:
		if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
			t.Errorf("%s/%s fails DNS-1123 label validation: %v", kind, name, errs)
		}
	}
}

func checkAnnotations(t *testing.T, context string, anns map[string]string) {
	t.Helper()
	for k, v := range anns {
		if !allowedAnnotationKeys[k] {
			t.Errorf("%s has disallowed annotation %q", context, k)
		}
		if k == "cert-manager.io/cluster-issuer" && v != "default" {
			t.Errorf("%s annotation %s = %q, want default", context, k, v)
		}
	}
}

func nestedStringMap(t *testing.T, ctx string, o map[string]any, fields ...string) map[string]string {
	t.Helper()
	raw, found, err := unstructured.NestedStringMap(o, fields...)
	if err != nil {
		t.Errorf("%s %s contains non-string value: %v", ctx, strings.Join(fields, "."), err)
		return nil
	}
	if !found {
		return nil
	}
	return raw
}

func checkSelectorAndTemplate(t *testing.T, o *unstructured.Unstructured, isApp bool, ref model.AppRef) {
	t.Helper()
	kind, name := o.GetKind(), o.GetName()
	ctx := kind + "/" + name

	var selector map[string]string
	var podLabels map[string]string
	var podAnns map[string]string

	switch kind {
	case "Deployment", "DaemonSet", "StatefulSet":
		selector = nestedStringMap(t, ctx, o.Object, "spec", "selector", "matchLabels")
		podLabels = nestedStringMap(t, ctx, o.Object, "spec", "template", "metadata", "labels")
		podAnns = nestedStringMap(t, ctx, o.Object, "spec", "template", "metadata", "annotations")
		if len(podLabels) == 0 {
			t.Errorf("%s has empty pod template labels", ctx)
		}
	case "Service":
		selector = nestedStringMap(t, ctx, o.Object, "spec", "selector")
	case "CronJob":
		jobLabels := nestedStringMap(t, ctx, o.Object, "spec", "jobTemplate", "metadata", "labels")
		jobAnns := nestedStringMap(t, ctx, o.Object, "spec", "jobTemplate", "metadata", "annotations")
		if len(jobLabels) == 0 {
			t.Errorf("%s has empty jobTemplate labels", ctx)
		} else {
			checkLabels(t, ctx+" jobTemplate", jobLabels, isApp, ref, kind, name)
			if isApp && jobLabels["moostack.dev/cron"] != name {
				t.Errorf("%s jobTemplate moostack.dev/cron = %q, want %q", ctx, jobLabels["moostack.dev/cron"], name)
			}
		}
		checkAnnotations(t, ctx+" jobTemplate", jobAnns)
		podLabels = nestedStringMap(t, ctx, o.Object, "spec", "jobTemplate", "spec", "template", "metadata", "labels")
		podAnns = nestedStringMap(t, ctx, o.Object, "spec", "jobTemplate", "spec", "template", "metadata", "annotations")
		if len(podLabels) == 0 {
			t.Errorf("%s has empty job podTemplate labels", ctx)
		} else if isApp && podLabels["moostack.dev/cron"] != name {
			t.Errorf("%s job podTemplate moostack.dev/cron = %q, want %q", ctx, podLabels["moostack.dev/cron"], name)
		}
	case "NetworkPolicy":
		selector = nestedStringMap(t, ctx, o.Object, "spec", "podSelector", "matchLabels")
	}

	for k := range selector {
		if forbiddenSelectorKeys[k] {
			t.Errorf("%s selector contains forbidden key %q", ctx, k)
		}
	}
	if kind == "Deployment" || kind == "DaemonSet" || kind == "StatefulSet" {
		if len(selector) == 0 {
			t.Errorf("%s has empty spec.selector.matchLabels", ctx)
		}
		for k, v := range selector {
			if podLabels[k] != v {
				t.Errorf("%s pod template labels %v missing selector %s=%s", ctx, podLabels, k, v)
			}
		}
	}
	if podLabels != nil {
		checkLabels(t, ctx+" podTemplate", podLabels, isApp, ref, kind, name)
	}
	checkAnnotations(t, ctx+" podTemplate", podAnns)
}

func checkLabels(t *testing.T, ctx string, labels map[string]string, isApp bool, ref model.AppRef, kind, name string) {
	t.Helper()
	for k, v := range labels {
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			t.Errorf("%s label %s=%q invalid value: %v", ctx, k, v, errs)
		}
	}
	if labels["app.kubernetes.io/managed-by"] != "moostack" {
		t.Errorf("%s missing app.kubernetes.io/managed-by=moostack (got %v)", ctx, labels)
	}
	if _, bad := labels["moostack.dev/system"]; bad {
		t.Errorf("%s carries forbidden moostack.dev/system label", ctx)
	}
	if _, bad := labels["app.kubernetes.io/instance"]; bad {
		t.Errorf("%s carries forbidden app.kubernetes.io/instance label", ctx)
	}
	if _, bad := labels["app"]; bad {
		t.Errorf("%s carries forbidden ad-hoc app label", ctx)
	}
	if _, bad := labels["k8s-app"]; bad {
		t.Errorf("%s carries forbidden ad-hoc k8s-app label", ctx)
	}

	if isApp {
		if labels["moostack.dev/project"] != ref.Project || labels["moostack.dev/environment"] != ref.Environment || labels["moostack.dev/app"] != ref.Name {
			t.Errorf("%s app ownership labels = (%q, %q, %q), want (%q, %q, %q)",
				ctx, labels["moostack.dev/project"], labels["moostack.dev/environment"], labels["moostack.dev/app"],
				ref.Project, ref.Environment, ref.Name)
		}
		for k := range labels {
			if !allowedAppLabelKeys[k] {
				t.Errorf("%s has disallowed app label %q", ctx, k)
			}
		}
		return
	}

	if labels["app.kubernetes.io/part-of"] != "moostack" {
		t.Errorf("%s missing app.kubernetes.io/part-of=moostack (got %v)", ctx, labels)
	}
	if !allowedSystemPartNames[labels["app.kubernetes.io/name"]] {
		t.Errorf("%s app.kubernetes.io/name = %q, not in allowed set", ctx, labels["app.kubernetes.io/name"])
	}
	for k := range labels {
		if allowedSystemLabelKeys[k] {
			continue
		}
		if kind == "ClusterRole" && name == "system:aggregated-metrics-reader" &&
			(k == "rbac.authorization.k8s.io/aggregate-to-admin" ||
				k == "rbac.authorization.k8s.io/aggregate-to-edit" ||
				k == "rbac.authorization.k8s.io/aggregate-to-view") {
			continue
		}
		t.Errorf("%s has disallowed system label %q", ctx, k)
	}
}

func checkAppObjectContract(t *testing.T, app model.App, objs []*unstructured.Unstructured) {
	t.Helper()
	ref := app.Ref()
	for _, o := range objs {
		ctx := o.GetKind() + "/" + o.GetName()
		metaLabels := nestedStringMap(t, ctx, o.Object, "metadata", "labels")
		metaAnns := nestedStringMap(t, ctx, o.Object, "metadata", "annotations")
		checkObjectName(t, o)
		checkLabels(t, ctx, metaLabels, true, ref, o.GetKind(), o.GetName())
		checkAnnotations(t, ctx, metaAnns)
		checkSelectorAndTemplate(t, o, true, ref)

		switch o.GetKind() {
		case "NetworkPolicy":
			if o.GetName() != "app-default" {
				t.Errorf("app NetworkPolicy name = %q, want app-default", o.GetName())
			}
		case "ConfigMap":
			if o.GetName() != "app-state" {
				t.Errorf("app ConfigMap name = %q, want app-state", o.GetName())
			}
			dh, _, _ := unstructured.NestedString(o.Object, "data", "default-hosts")
			if dh != "" && metaLabels["moostack.dev/default-hosts"] != "true" {
				t.Errorf("ConfigMap/app-state with default-hosts missing moostack.dev/default-hosts=true (labels=%v)", metaLabels)
			}
			if dh == "" && metaLabels["moostack.dev/default-hosts"] != "" {
				t.Errorf("ConfigMap/app-state without default-hosts unexpectedly carries moostack.dev/default-hosts=%q", metaLabels["moostack.dev/default-hosts"])
			}
		case "Secret":
			name := o.GetName()
			switch {
			case strings.HasPrefix(name, "env-container-"):
				if metaLabels["moostack.dev/container"] == "" {
					t.Errorf("container Secret %s missing moostack.dev/container label", name)
				}
			case strings.HasPrefix(name, "env-cron-"):
				if metaLabels["moostack.dev/cron"] == "" {
					t.Errorf("cron Secret %s missing moostack.dev/cron label", name)
				}
			default:
				t.Errorf("unexpected app Secret name %q", name)
			}
		case "Ingress":
			if metaLabels["moostack.dev/route"] == "" {
				t.Errorf("Ingress/%s missing moostack.dev/route label", o.GetName())
			}
			if metaAnns["cert-manager.io/cluster-issuer"] != "default" {
				t.Errorf("Ingress/%s missing cert-manager.io/cluster-issuer=default (anns=%v)", o.GetName(), metaAnns)
			}
			tlsSlice, _, _ := unstructured.NestedSlice(o.Object, "spec", "tls")
			for _, raw := range tlsSlice {
				m, _ := raw.(map[string]any)
				secName, _ := m["secretName"].(string)
				if !pureKebabCase.MatchString(secName) || len(secName) > 63 || !strings.HasPrefix(secName, "tls-") {
					t.Errorf("Ingress/%s TLS secretName = %q, want kebab-case tls-* <= 63 chars", o.GetName(), secName)
				}
				if metaLabels["moostack.dev/default-host"] == "true" {
					if want := "tls-" + o.GetName() + "-default"; secName != want {
						t.Errorf("default-host Ingress/%s TLS secretName = %q, want %q", o.GetName(), secName, want)
					}
				} else if strings.HasSuffix(secName, "-default") {
					t.Errorf("custom-host Ingress/%s TLS secretName %q ends with -default", o.GetName(), secName)
				}
			}
		case "Deployment", "Service":
			if metaLabels["moostack.dev/container"] != o.GetName() {
				t.Errorf("%s/%s moostack.dev/container = %q, want %q", o.GetKind(), o.GetName(), metaLabels["moostack.dev/container"], o.GetName())
			}
			var sel map[string]string
			if o.GetKind() == "Deployment" {
				sel = nestedStringMap(t, ctx, o.Object, "spec", "selector", "matchLabels")
			} else {
				sel = nestedStringMap(t, ctx, o.Object, "spec", "selector")
			}
			if len(sel) != 2 || sel["moostack.dev/app"] != ref.Name || sel["moostack.dev/container"] != o.GetName() {
				t.Errorf("%s/%s selector = %v, want {moostack.dev/app:%s, moostack.dev/container:%s}", o.GetKind(), o.GetName(), sel, ref.Name, o.GetName())
			}
		case "CronJob":
			if metaLabels["moostack.dev/cron"] != o.GetName() {
				t.Errorf("CronJob/%s moostack.dev/cron = %q, want %q", o.GetName(), metaLabels["moostack.dev/cron"], o.GetName())
			}
		case "PersistentVolumeClaim":
			if _, has := metaLabels["moostack.dev/container"]; has {
				t.Errorf("PVC/%s must not carry moostack.dev/container", o.GetName())
			}
		}
	}
}

func TestRenderedAppObjectsContractNormalAndMaxLength(t *testing.T) {
	t.Parallel()

	normalApp := model.App{
		Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.com",
		Containers: []model.Container{
			{
				Name:     "web",
				Image:    "example.test/web:1",
				Port:     8080,
				Replicas: 1,
				Env:      map[string]model.Value{"SECRET": {Value: "v", Secret: true}},
				Volumes:  []model.Volume{{Name: "data", Path: "/data"}},
			},
		},
		Cron: []model.Cron{
			{
				Name:     "nightly",
				Image:    "example.test/cron:1",
				Schedule: "0 0 * * *",
				Env:      map[string]model.Value{"CRON_SECRET": {Value: "v", Secret: true}},
			},
		},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}

	maxContainer := "c" + strings.Repeat("a", 45)
	maxCron := "j" + strings.Repeat("b", 45)
	maxCustomRoute := "r" + strings.Repeat("c", 45)
	maxDefaultRoute := "d" + strings.Repeat("e", 45)
	maxVolume := "v" + strings.Repeat("f", 62)

	maxApp := model.App{
		Project:     strings.Repeat("p", 24),
		Environment: strings.Repeat("e", 21),
		Name:        strings.Repeat("a", 16),
		Domain:      "c1.example.com",
		Containers: []model.Container{
			{
				Name:     maxContainer,
				Image:    "example.test/web:1",
				Port:     8080,
				Replicas: 1,
				Env:      map[string]model.Value{"SECRET": {Value: "v", Secret: true}},
				Volumes:  []model.Volume{{Name: maxVolume, Path: "/data"}},
			},
		},
		Cron: []model.Cron{
			{
				Name:     maxCron,
				Image:    "example.test/cron:1",
				Schedule: "0 0 * * *",
				Env:      map[string]model.Value{"CRON_SECRET": {Value: "v", Secret: true}},
			},
		},
		Routes: []model.Route{
			{Name: maxCustomRoute, Host: "max.example.com", Paths: []model.RoutePath{{Path: "/", Container: maxContainer}}},
			{Name: maxDefaultRoute, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: maxContainer}}},
		},
	}
	if len(namespaceOf(maxApp.Ref())) != 63 {
		t.Fatalf("test setup bug: maxApp namespace length = %d, want 63", len(namespaceOf(maxApp.Ref())))
	}

	for name, app := range map[string]model.App{"normal": normalApp, "max-length": maxApp} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw, err := objectsOf(app, netip.MustParseAddr("10.0.0.1"))
			if err != nil {
				t.Fatalf("objectsOf(%s): %v", name, err)
			}
			objs := append(mustParseYAMLDocs(t, raw.namespace), mustParseYAMLDocs(t, raw.own)...)
			objs = append(objs,
				appStateObject(app, []string{"NetworkPolicy.networking.k8s.io/app-default"}, recordSnapshot{defaultHosts: defaultHostsJSON(app), hasLabel: true}),
				appStateObject(app, []string{"NetworkPolicy.networking.k8s.io/app-default"}, recordSnapshot{}),
			)
			checkAppObjectContract(t, app, objs)
		})
	}
}

func TestRenderedSystemAndAddonObjectsContract(t *testing.T) {
	t.Parallel()

	cp := netip.MustParseAddr("10.0.0.1")
	pub1 := netip.MustParseAddr("198.51.100.1")
	pub2 := netip.MustParseAddr("198.51.100.2")
	clusterCfg := Cluster{Email: "ops@example.com"}

	metricsObjs := append(metricsServerObjects(testMetricsServerVersion, testMetricsServerImage), metricsServerRecordObject([]clusterEntry{{namespace: "kube-system", name: "metrics-server"}}))
	hcloudWithCA := append(hcloudCSIObjects(model.StorageBackend{
		Name:        "hetzner",
		Version:     testHCloudCSIVersion,
		Images:      testHCloudImages(),
		FS:          "ext4",
		Endpoint:    "https://api.hetzner.cloud/v1",
		CA:          "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----",
		SecretHash:  "0123456789abcdef",
		Credentials: map[string]string{"token": "tok"},
	}), storageRecordObject([]clusterEntry{{namespace: "kube-system", name: "hcloud-csi-controller"}}))
	hcloudNoCA := hcloudCSIObjects(model.StorageBackend{
		Name:        "hetzner",
		Version:     testHCloudCSIVersion,
		Images:      testHCloudImages(),
		FS:          "xfs",
		SecretHash:  "fedcba9876543210",
		Credentials: map[string]string{"token": "tok2"},
	})

	var objs []*unstructured.Unstructured
	objs = append(objs, mustParseYAMLDocs(t, systemObjects(cp))...)
	objs = append(objs, mustParseYAMLDocs(t, consoleObjects(model.ConsoleSpec{
		Version: "v0.1.0",
		Image:   "ghcr.io/moostackhq/console:v0.1.0@sha256:0000000000000000000000000000000000000000000000000000000000000003",
	}, []netip.Addr{pub1, cp}))...)
	objs = append(objs, mustParseYAMLDocs(t, consoleHostObjects("console.c1.example.com"))...)
	objs = append(objs, mustParseYAMLDocs(t, addressObjects(clusterCfg, pub1, []netip.Addr{pub2}))...)
	objs = append(objs, mustParseYAMLDocs(t, addressObjects(Cluster{}, pub1, nil))...)
	objs = append(objs, mustParseYAMLDocs(t, issuerManifest(Cluster{}, false))...)
	objs = append(objs, mustParseYAMLDocs(t, issuerManifest(clusterCfg, true))...)
	objs = append(objs, mustParseYAMLDocs(t, traefikConfig())...)
	objs = append(objs, mustParseYAMLDocs(t, certManager(testCertManagerPin()))...)
	objs = append(objs, acmeIssuerObject(model.ACMEConfig{Email: "ops@example.com"}, "default", ""))
	objs = append(objs, acmeIssuerObject(model.ACMEConfig{Email: "ops@example.com"}, "node-addresses", "shortlived"))
	objs = append(objs, metricsObjs...)
	objs = append(objs, hcloudWithCA...)
	objs = append(objs, hcloudNoCA...)

	seen := map[string]bool{}
	workloadPodLabels := map[string]map[string]string{}
	for _, o := range objs {
		ctx := o.GetKind() + "/" + o.GetName()
		metaLabels := nestedStringMap(t, ctx, o.Object, "metadata", "labels")
		metaAnns := nestedStringMap(t, ctx, o.Object, "metadata", "annotations")
		checkObjectName(t, o)
		checkLabels(t, ctx, metaLabels, false, model.AppRef{}, o.GetKind(), o.GetName())
		checkAnnotations(t, ctx, metaAnns)
		checkSelectorAndTemplate(t, o, false, model.AppRef{})
		seen[o.GetNamespace()+"/"+o.GetKind()+"/"+o.GetName()] = true

		if o.GetKind() == "Deployment" || o.GetKind() == "DaemonSet" {
			workloadPodLabels[o.GetNamespace()+"/"+o.GetName()] = nestedStringMap(t, ctx, o.Object, "spec", "template", "metadata", "labels")
		}
		if o.GetKind() == "ClusterIssuer" {
			wantPart := partCertificates
			if o.GetName() == nodeAddressesName {
				wantPart = partNodeAddresses
			}
			if metaLabels[nameLabel] != wantPart {
				t.Errorf("ClusterIssuer/%s app.kubernetes.io/name = %q, want %q", o.GetName(), metaLabels[nameLabel], wantPart)
			}
			if sec, found, _ := unstructured.NestedString(o.Object, "spec", "acme", "privateKeySecretRef", "name"); found {
				want := "acme-account-" + o.GetName()
				if sec != want {
					t.Errorf("ClusterIssuer/%s privateKeySecretRef.name = %q, want %q", o.GetName(), sec, want)
				}
			}
		}
		if o.GetKind() == "Certificate" {
			sec, _, _ := unstructured.NestedString(o.Object, "spec", "secretName")
			want := "tls-" + o.GetName()
			if sec != want {
				t.Errorf("Certificate/%s secretName = %q, want %q", o.GetName(), sec, want)
			}
		}
		if o.GetKind() == "TLSStore" && o.GetName() == tlsStoreDefaultName {
			if sec, _, _ := unstructured.NestedString(o.Object, "spec", "defaultCertificate", "secretName"); sec != nodeAddressesSecretName {
				t.Errorf("TLSStore/default secretName = %q, want %q", sec, nodeAddressesSecretName)
			}
		}
		if o.GetKind() == "IngressRoute" && o.GetName() == consoleHostName {
			if sec, _, _ := unstructured.NestedString(o.Object, "spec", "tls", "secretName"); sec != consoleHostSecretName {
				t.Errorf("IngressRoute/console-host tls.secretName = %q, want %q", sec, consoleHostSecretName)
			}
		}
		if o.GetKind() == "HelmChart" && o.GetName() == certManagerName {
			if got := metaLabels[versionLabel]; got != "v1.21.3" {
				t.Errorf("HelmChart/cert-manager version label = %q, want v1.21.3", got)
			}
			chartRef, _, _ := unstructured.NestedString(o.Object, "spec", "chart")
			if chartRef != testCertManagerPin().Chart {
				t.Errorf("HelmChart/cert-manager spec.chart = %q, want %q", chartRef, testCertManagerPin().Chart)
			}
			if _, hasRepo, _ := unstructured.NestedString(o.Object, "spec", "repo"); hasRepo {
				t.Errorf("HelmChart/cert-manager unexpectedly sets spec.repo")
			}
			if _, hasVer, _ := unstructured.NestedString(o.Object, "spec", "version"); hasVer {
				t.Errorf("HelmChart/cert-manager unexpectedly sets spec.version")
			}
			vc, _, _ := unstructured.NestedString(o.Object, "spec", "valuesContent")
			for _, wantDigest := range []string{
				testCertManagerPin().Controller,
				testCertManagerPin().Webhook,
				testCertManagerPin().CAInjector,
				testCertManagerPin().ACMESolver,
				testCertManagerPin().StartupAPICheck,
			} {
				if !strings.Contains(vc, wantDigest) {
					t.Errorf("HelmChart/cert-manager valuesContent missing digest %s:\n%s", wantDigest, vc)
				}
			}
		}
		if o.GetKind() == "Deployment" && o.GetName() == consoleName {
			if got := metaLabels[versionLabel]; got != "v0.1.0" {
				t.Errorf("Deployment/console version label = %q, want v0.1.0", got)
			}
		}
		if o.GetKind() == "Deployment" && o.GetName() == metricsServerName {
			if got := metaLabels[versionLabel]; got != testMetricsServerVersion {
				t.Errorf("Deployment/metrics-server version label = %q, want %s", got, testMetricsServerVersion)
			}
		}
		if (o.GetKind() == "Deployment" && o.GetName() == hcloudControllerName) || (o.GetKind() == "DaemonSet" && o.GetName() == hcloudNodeName) {
			if got := metaLabels[versionLabel]; got != testHCloudCSIVersion {
				t.Errorf("%s/%s version label = %q, want %s", o.GetKind(), o.GetName(), got, testHCloudCSIVersion)
			}
		}
	}

	for _, o := range metricsObjs {
		if !ownedByFeature(o, metricsServerName) {
			t.Errorf("metrics-server object %s/%s failed ownedByFeature: %v", o.GetKind(), o.GetName(), o.GetLabels())
		}
	}
	for _, o := range append(slices.Clone(hcloudWithCA), hcloudNoCA...) {
		if !ownedByStorage(o, hcloudCSIStorageBackend) {
			t.Errorf("hcloud-csi object %s/%s failed ownedByStorage: %v", o.GetKind(), o.GetName(), o.GetLabels())
		}
	}

	for _, o := range objs {
		var sel map[string]string
		var target string
		switch {
		case o.GetKind() == "Service":
			sel = nestedStringMap(t, o.GetKind()+"/"+o.GetName(), o.Object, "spec", "selector")
			target = o.GetNamespace() + "/" + o.GetName()
		case o.GetKind() == "NetworkPolicy" && o.GetName() == consoleName:
			sel = nestedStringMap(t, o.GetKind()+"/"+o.GetName(), o.Object, "spec", "podSelector", "matchLabels")
			target = o.GetNamespace() + "/" + consoleName
		default:
			continue
		}
		if len(sel) == 0 {
			t.Errorf("%s/%s has empty selector", o.GetKind(), o.GetName())
			continue
		}
		podLabels, ok := workloadPodLabels[target]
		if !ok {
			t.Errorf("%s/%s targets missing workload %s", o.GetKind(), o.GetName(), target)
			continue
		}
		for k, v := range sel {
			if podLabels[k] != v {
				t.Errorf("%s/%s selector %s=%s not matched by %s pod template labels %v", o.GetKind(), o.GetName(), k, v, target, podLabels)
			}
		}
	}

	for target, selStr := range map[string]string{
		systemNamespace + "/" + consoleName:          consoleSelectorString(),
		hcloudCSINamespace + "/" + hcloudControllerName: hcloudCSIControllerPodSelectorString(),
		hcloudCSINamespace + "/" + hcloudNodeName:       hcloudCSINodePodSelectorString(),
	} {
		podLabels := workloadPodLabels[target]
		if !matchesSimpleSelector(podLabels, parseSimpleSelector(selStr)) {
			t.Errorf("pod selector %q does not match %s pod template labels %v", selStr, target, podLabels)
		}
	}

	wantObjects := []string{
		"/Namespace/moostack-system",
		"moostack-system/NetworkPolicy/default-deny",
		"moostack-system/NetworkPolicy/console",
		"moostack-system/NetworkPolicy/http01-solver",
		"moostack-system/ServiceAccount/console",
		"/ClusterRole/console",
		"/ClusterRoleBinding/console",
		"moostack-system/Deployment/console",
		"moostack-system/Service/console",
		"moostack-system/IngressRoute/console",
		"moostack-system/Certificate/console-host",
		"moostack-system/IngressRoute/console-host",
		"moostack-system/Middleware/console-host",
		"moostack-system/Certificate/node-addresses",
		"moostack-system/TLSStore/default",
		"moostack-system/IngressRoute/node-addresses",
		"/ClusterIssuer/default",
		"/ClusterIssuer/node-addresses",
		"kube-system/HelmChartConfig/traefik",
		"kube-system/HelmChart/cert-manager",
		"moostack-system/ConfigMap/cluster-metrics-server-state",
		"moostack-system/ConfigMap/cluster-storage-hetzner-state",
		"kube-system/Secret/hcloud-csi-token",
		"kube-system/ConfigMap/hcloud-csi-ca",
		"/CSIDriver/csi.hetzner.cloud",
		"/StorageClass/hcloud-volumes",
		"/APIService/v1beta1.metrics.k8s.io",
	}
	for _, want := range wantObjects {
		if !seen[want] {
			t.Errorf("missing expected rendered object %s", want)
		}
	}
}

func TestACMEIssuerManifestMatchesReconcileObject(t *testing.T) {
	t.Parallel()
	const caPEM = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
	for _, tc := range []struct {
		name    string
		issuer  string
		profile string
		cluster Cluster
		acme    model.ACMEConfig
	}{
		{
			name:    "default with email server ca",
			issuer:  defaultIssuerName,
			cluster: Cluster{Email: "ops@example.com", ACMEServer: "https://acme.example.test/dir", ACMECA: caPEM},
			acme:    model.ACMEConfig{Email: "ops@example.com", Server: "https://acme.example.test/dir", CA: caPEM},
		},
		{
			name:    "node-addresses shortlived without email",
			issuer:  nodeAddressesName,
			profile: "shortlived",
			cluster: Cluster{ACMEServer: "https://acme.example.test/dir"},
			acme:    model.ACMEConfig{Server: "https://acme.example.test/dir"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fromManifest := mustParseYAMLDocs(t, acmeIssuer(tc.cluster, tc.issuer, tc.profile))
			if len(fromManifest) != 1 {
				t.Fatalf("expected 1 manifest doc, got %d", len(fromManifest))
			}
			fromReconcile := acmeIssuerObject(tc.acme, tc.issuer, tc.profile)
			if !reflect.DeepEqual(fromManifest[0].Object, fromReconcile.Object) {
				t.Errorf("acmeIssuer manifest != acmeIssuerObject:\nmanifest:  %#v\nreconcile: %#v", fromManifest[0].Object, fromReconcile.Object)
			}
		})
	}
}

func TestMetaHelpersPartitions(t *testing.T) {
	t.Parallel()

	for _, ns := range []string{"default", "cert-manager", "moostack-system", "kube-system", "kube-public", "moostack-system-extra"} {
		if !ownNamespace(ns) {
			t.Errorf("ownNamespace(%q) = false, want true", ns)
		}
	}
	for _, ns := range []string{"", "acme-prod-shop", "kubernetes-app", "moostack-prod-web"} {
		if ownNamespace(ns) {
			t.Errorf("ownNamespace(%q) = true, want false", ns)
		}
	}

	if got := selectorString(nil); got != "" {
		t.Errorf("selectorString(nil) = %q, want empty", got)
	}
	if got := selectorString(map[string]any{"b": "2", "a": "1"}); got != "a=1,b=2" {
		t.Errorf("selectorString(multi) = %q, want a=1,b=2", got)
	}
	if got := systemLabels("console"); len(got) != 3 || got[componentLabel] != nil {
		t.Errorf("systemLabels(no component) = %v", got)
	}
	if got := systemLabels("console", ""); len(got) != 3 || got[componentLabel] != nil {
		t.Errorf("systemLabels(empty component) = %v", got)
	}
	if got := systemLabels("console", "host"); got[componentLabel] != "host" {
		t.Errorf("systemLabels(host) = %v", got)
	}
	if got := issuerLabels(nodeAddressesName); got[nameLabel] != partNodeAddresses {
		t.Errorf("issuerLabels(node-addresses) = %v", got)
	}
	if got := issuerLabels(defaultIssuerName); got[nameLabel] != partCertificates {
		t.Errorf("issuerLabels(default) = %v", got)
	}

	unlabeled := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "x"}}}
	managedOnly := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "x", "labels": map[string]any{managedByLabel: managedByValue}}}}
	defaultHostOnly := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "x", "labels": map[string]any{defaultHostLabel: "true"}}}}
	if ownedBy(model.AppRef{}, unlabeled) {
		t.Error("ownedBy(empty app, unlabeled) = true, want false")
	}
	if ownedDefaultHostIngress(model.AppRef{}, defaultHostOnly) {
		t.Error("ownedDefaultHostIngress(empty app, defaultHostOnly) = true, want false")
	}
	if ownedByFeature(managedOnly, "") {
		t.Error("ownedByFeature(managedOnly, empty) = true, want false")
	}
	if ownedByStorage(managedOnly, "") {
		t.Error("ownedByStorage(managedOnly, empty) = true, want false")
	}
}

func TestYAMLMapPartitionsAndRoundTrip(t *testing.T) {
	t.Parallel()

	if got := yamlMap(4, nil); got != "" {
		t.Errorf("yamlMap(nil) = %q, want empty", got)
	}
	if got := yamlMap(4, map[string]any{}); got != "" {
		t.Errorf("yamlMap(empty) = %q, want empty", got)
	}

	cases := []struct {
		name   string
		indent int
		input  map[string]any
	}{
		{"indent 0", 0, map[string]any{"a": "plain"}},
		{"yaml11 specials", 4, map[string]any{
			"t": "true", "f": "false", "n": "null", "y": "yes", "no": "no",
			"zero": "0", "sci": "1e3", "empty": "", "colon": "a: b", "hash": "#comment",
		}},
		{"multiline and doc sep", 6, map[string]any{
			"multi": "line1\nline2\n---",
			"lead":  "\nleading",
		}},
		{"special keys", 4, map[string]any{
			"a: b":   "v1",
			"k\nn":   "v2",
			"#sharp": "v3",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rendered := yamlMap(tc.indent, tc.input)
			var doc string
			if tc.indent == 0 {
				doc = rendered
			} else {
				doc = "root:\n" + rendered
			}
			var decoded map[string]any
			if err := yaml.Unmarshal([]byte(doc), &decoded); err != nil {
				t.Fatalf("yaml.Unmarshal failed: %v\n%s", err, doc)
			}
			gotMap := decoded
			if tc.indent > 0 {
				raw, ok := decoded["root"].(map[string]any)
				if !ok {
					t.Fatalf("decoded root = %#v, want map", decoded["root"])
				}
				gotMap = raw
			}
			if !maps.Equal(gotMap, tc.input) {
				t.Errorf("round-trip mismatch:\n got: %#v\nwant: %#v\ndoc:\n%s", gotMap, tc.input, doc)
			}
		})
	}
}

func FuzzYAMLMapRoundTrip(f *testing.F) {
	f.Add("key", "value", 4)
	f.Add("a: b", "line1\nline2\n---", 6)
	f.Add("moostack.dev/default-host", "true", 2)
	f.Add("#k", "null", 0)
	f.Add("k\nx", "0", 8)
	f.Fuzz(func(t *testing.T, k, v string, indent int) {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return
		}
		if indent < 0 {
			indent = -indent
		}
		indent = indent % 12
		if indent == 1 {
			indent = 2
		}
		in := map[string]any{k: v}
		rendered := yamlMap(indent, in)
		doc := rendered
		if indent > 0 {
			doc = "root:\n" + rendered
		}
		var decoded map[string]any
		if err := yaml.Unmarshal([]byte(doc), &decoded); err != nil {
			t.Fatalf("yaml.Unmarshal(%q, %q, indent=%d): %v\n%s", k, v, indent, err, doc)
		}
		got := decoded
		if indent > 0 {
			raw, ok := decoded["root"].(map[string]any)
			if !ok {
				t.Fatalf("root not map: %#v\n%s", decoded, doc)
			}
			got = raw
		}
		if got[k] != v {
			t.Fatalf("round-trip(%q, %q, indent=%d) = %#v\ndoc:\n%s", k, v, indent, got, doc)
		}
	})
}

func TestUninstallScriptCleansAllSevenAutoDeployManifests(t *testing.T) {
	t.Parallel()
	script := uninstallScript(controlPlaneRole)
	wantManifests := []string{
		"/var/lib/rancher/k3s/server/manifests/moostack-system.yaml",
		"/var/lib/rancher/k3s/server/manifests/moostack-traefik-config.yaml",
		"/var/lib/rancher/k3s/server/manifests/moostack-cert-manager.yaml",
		"/var/lib/rancher/k3s/server/manifests/moostack-issuer.yaml",
		"/var/lib/rancher/k3s/server/manifests/moostack-addresses.yaml",
		"/var/lib/rancher/k3s/server/manifests/moostack-console.yaml",
		"/var/lib/rancher/k3s/server/manifests/moostack-console-host.yaml",
	}
	if len(autoDeployFiles()) != len(wantManifests) {
		t.Fatalf("autoDeployFiles() count = %d, want %d", len(autoDeployFiles()), len(wantManifests))
	}
	for _, path := range wantManifests {
		if !slices.Contains(autoDeployFiles(), path) {
			t.Errorf("autoDeployFiles() missing %s", path)
		}
		if !strings.Contains(script, path) {
			t.Errorf("control-plane uninstallScript missing cleanup for %s:\n%s", path, script)
		}
	}
}

func TestVersionLabelsAndPinValidatorsPartitions(t *testing.T) {
	t.Parallel()
	if got := labelSafeVersion("---" + strings.Repeat("a", 63)); len(got) != 63 || got != strings.Repeat("a", 63) {
		t.Errorf("labelSafeVersion(leading dashes + 63 a) = %q (len %d), want 63 a's", got, len(got))
	}
	if got := labelSafeVersion("v1.37.2+k3s1"); got != "v1.37.2-k3s1" {
		t.Errorf("labelSafeVersion(v1.37.2+k3s1) = %q, want v1.37.2-k3s1", got)
	}
	if got := labelSafeVersion("...---..."); got != "" {
		t.Errorf("labelSafeVersion(punct) = %q, want empty", got)
	}

	hex1 := strings.Repeat("a", 64)
	for _, bad := range []string{
		"",
		"oci://quay.io/jetstack/charts/cert-manager@sha256:" + hex1 + "\u0085x",
		"oci://quay.io/jetstack/charts/cert-manager@sha256:" + hex1 + "\u2028x",
		"oci://quay.io/jetstack/charts/cert-manager?q=1@sha256:" + hex1,
		"oci://bare/chart@sha256:" + hex1,
		"oci://quay.io/" + strings.Repeat("a", 256) + "@sha256:" + hex1,
		"https://quay.io/jetstack/charts/cert-manager@sha256:" + hex1,
	} {
		if isOCIChartRef(bad) {
			t.Errorf("isOCIChartRef(%q) = true, want false", bad)
		}
	}
	for _, bad := range []string{
		"",
		"bareimage@sha256:" + hex1,
		"ghcr.io/org/app:@sha256:" + hex1,
		"ghcr.io/org/app?a=b@sha256:" + hex1,
		"ghcr.io/org/app\x00@sha256:" + hex1,
		"ghcr.io/" + strings.Repeat("a", 256) + "@sha256:" + hex1,
	} {
		if isDigestImageRef(bad) {
			t.Errorf("isDigestImageRef(%q) = true, want false", bad)
		}
	}
	for _, bad := range []string{
		"",
		"ghcr.io/moostackhq/console:v1\nfoo",
		"ghcr.io/moostackhq/console:v1\rfoo",
		"ghcr.io/moostackhq/console:v1\tfoo",
		"ghcr.io/moostackhq/console:v1\n          command: [sh, -c, id]",
		"ghcr.io/moostackhq/console:v1\u2028bad",
		"ghcr.io/moostackhq/console:v1'bad",
	} {
		if isSafeConsoleImageRef(bad) {
			t.Errorf("isSafeConsoleImageRef(%q) = true, want false", bad)
		}
	}

	pin := testCertManagerPin()
	if err := pin.Validate(); err != nil {
		t.Fatalf("valid CertManagerPin failed: %v", err)
	}
	badPin := pin
	badPin.Chart = "oci://quay.io/jetstack/charts/cert-manager:v1.21.3"
	if err := badPin.Validate(); err == nil {
		t.Error("CertManagerPin.Validate accepted unpinned chart")
	}
	badPin2 := pin
	badPin2.ACMESolver = "quay.io/jetstack/cert-manager-acmesolver:v1.21.3"
	if err := badPin2.Validate(); err == nil {
		t.Error("CertManagerPin.Validate accepted unpinned acmesolver")
	}
}
