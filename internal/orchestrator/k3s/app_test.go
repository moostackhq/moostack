package k3s_test

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	yamlv3 "go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

var update = flag.Bool("update", false, "write the golden files")

func TestTheObjectsOfAnAppAreTheGoldenOnes(t *testing.T) {
	t.Parallel()
	for name, app := range map[string]model.App{
		"containers": {
			Name: "shop",
			Containers: []model.Container{
				{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1, Env: map[string]model.Value{"MAXMEMORY": {Value: "64mb"}}},
				{Name: "jobs", Image: "moostack.local/shop/jobs@sha256:1111", Command: []string{"bin/jobs", "--queue", "mail"}, Replicas: 3},
				{Name: "web", Image: "moostack.local/shop/jobs@sha256:1111", Port: 8080, Replicas: 2, Env: map[string]model.Value{
					"KEY": {Value: "s3cr3t: \"x\"\n", Secret: true}, "GREETING": {Value: "hi", Secret: true}, "LEVEL": {Value: "info"}, "EMPTY": {},
				}},
			},
			Routes: []model.Route{{Name: "web", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		},
		"volumes": {
			Name: "drupal",
			Containers: []model.Container{
				{
					Name: "db", Image: "mariadb:11.4", Port: 3306, Replicas: 1,
					Env:         map[string]model.Value{"MARIADB_PASSWORD": {Value: "p", Secret: true}},
					Volumes:     []model.Volume{{Name: "data", Path: "/var/lib/mysql"}},
					Healthcheck: &model.Healthcheck{Command: []string{"healthcheck.sh", "--connect"}},
				},
				{
					Name: "web", Image: "moostack.local/drupal/web@sha256:5555", Port: 80, Replicas: 1, Strategy: model.StrategyRolling, StopDelay: 5,
					Env:         map[string]model.Value{"DB_PASSWORD": {Value: "p", Secret: true}, "DRUPAL_HOST": {Value: "drupal.example.com"}},
					Volumes:     []model.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}, {Name: "private", Path: "/opt/drupal/private"}},
					Healthcheck: &model.Healthcheck{Path: "/user/login"},
					PreStart:    &model.Command{Command: []string{"drupal-install"}, User: &model.User{ID: 33, Group: new(int64(33))}},
				},
				{Name: "probe", Image: "example.test/probe:1", Port: 8080, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}, PreStart: &model.Command{Command: []string{"warm"}}},
			},
			Cron: []model.Cron{
				{
					Name: "drupal", Image: "moostack.local/drupal/web@sha256:5555", Schedule: "*/5 * * * *",
					Command: []string{"drush", "cron"}, User: &model.User{ID: 33},
					Env:     map[string]model.Value{"DB_PASSWORD": {Value: "p", Secret: true}, "DRUPAL_HOST": {Value: "drupal.example.com"}},
					Volumes: []model.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}, {Name: "private", Path: "/opt/drupal/private"}},
				},
				{
					Name: "report", Image: "moostack.local/drupal/web@sha256:5555", Schedule: "0 3 * * 1",
					Command: []string{"drush", "report"},
					Env:     map[string]model.Value{"DB_PASSWORD": {Value: "p", Secret: true}, "DRUPAL_HOST": {Value: "drupal.example.com"}},
					Volumes: []model.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}, {Name: "private", Path: "/opt/drupal/private"}},
				},
			},
			Routes: []model.Route{{Name: "web", Host: "drupal.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		},
		"plain": {Name: "plain", Containers: []model.Container{{Name: "worker", Image: "example.test/worker:1", Replicas: 1}}},
		"default-host": {
			Name:   "shop",
			Domain: "c1.example.com",
			Containers: []model.Container{
				{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
				{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1},
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
			},
			Routes: []model.Route{
				{Name: "api", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
				{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
			},
		},
		"default-host-no-domain": {
			Name: "shop",
			Containers: []model.Container{
				{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
				{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1},
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
			},
			Routes: []model.Route{
				{Name: "api", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
				{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
			},
		},
		"multiple-hosts": {
			Name:   "shop",
			Domain: "c1.example.com",
			Containers: []model.Container{
				{Name: "api", Image: "example.test/api:1", Port: 3000, Replicas: 1},
				{
					Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1,
					Healthcheck: &model.Healthcheck{Path: "/healthz", Host: "www.shop.example.com"},
				},
			},
			Routes: []model.Route{
				{Name: "preview", DefaultHost: true, Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
				{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
				{Name: "www", Host: "www.shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		},
	} {
		app.Project, app.Environment = "acme", "prod"
		namespace, own, err := k3s.Objects(app)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for file, got := range map[string]string{
			name + ".namespace.golden.yaml": marshalGoldenYAML(t, namespace),
			name + ".app.golden.yaml":       marshalGoldenYAML(t, own...),
		} {
			path := filepath.Join("testdata", file)
			if *update {
				if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				continue
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got != string(want) {
				t.Errorf("%s:\n got:\n%s\nwant:\n%s", file, got, want)
			}
		}
	}
}

func TestDeploymentStrategyObeysContainerStrategy(t *testing.T) {
	t.Parallel()
	vol := []model.Volume{{Name: "data", Path: "/data"}}
	for name, tc := range map[string]struct {
		container    model.Container
		wantRecreate bool
	}{
		"no volumes default":            {model.Container{Name: "web", Image: "example.test/web:1", Replicas: 1}, false},
		"no volumes rolling":            {model.Container{Name: "web", Image: "example.test/web:1", Replicas: 2, Strategy: model.StrategyRolling}, false},
		"no volumes recreate":           {model.Container{Name: "web", Image: "example.test/web:1", Replicas: 1, Strategy: model.StrategyRecreate}, true},
		"no volumes recreate replicas":  {model.Container{Name: "web", Image: "example.test/web:1", Replicas: 3, Strategy: model.StrategyRecreate}, true},
		"volumes default":               {model.Container{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: vol}, true},
		"volumes rolling":               {model.Container{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: vol, Strategy: model.StrategyRolling}, false},
		"volumes recreate":              {model.Container{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: vol, Strategy: model.StrategyRecreate}, true},
	} {
		t.Run(name, func(t *testing.T) {
			_, own, err := k3s.Objects(model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers: []model.Container{tc.container},
			})
			if err != nil {
				t.Fatalf("Objects: %v", err)
			}
			var dep *unstructured.Unstructured
			for _, o := range own {
				if o.GetKind() == "Deployment" {
					dep = o
					break
				}
			}
			if dep == nil {
				t.Fatal("missing Deployment")
			}
			spec, _ := dep.Object["spec"].(map[string]any)
			if got, ok := spec["replicas"].(int64); !ok || int(got) != tc.container.Replicas {
				t.Errorf("spec.replicas = %v (%T), want %d", spec["replicas"], spec["replicas"], tc.container.Replicas)
			}
			strategy, ok := spec["strategy"].(map[string]any)
			if !ok {
				t.Fatal("missing spec.strategy")
			}
			if tc.wantRecreate {
				if strategy["type"] != "Recreate" {
					t.Errorf("spec.strategy.type = %v, want Recreate", strategy["type"])
				}
				if _, hasRolling := strategy["rollingUpdate"]; hasRolling {
					t.Errorf("Recreate strategy unexpectedly sets rollingUpdate: %v", strategy)
				}
				return
			}
			if strategy["type"] != "RollingUpdate" {
				t.Errorf("spec.strategy.type = %v, want RollingUpdate", strategy["type"])
			}
			ru, ok := strategy["rollingUpdate"].(map[string]any)
			if !ok {
				t.Fatalf("spec.strategy.rollingUpdate = %T (%v), want map", strategy["rollingUpdate"], strategy["rollingUpdate"])
			}
			if ru["maxUnavailable"] != int64(0) || ru["maxSurge"] != int64(1) {
				t.Errorf("spec.strategy.rollingUpdate = %v, want maxUnavailable=0 maxSurge=1", ru)
			}
		})
	}
}

func TestRoutesRenderPerRouteIngressesWithSortedPrefixPathsAndTLSSecrets(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.com",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
			{Name: "api", Image: "example.test/api:1", Port: 3000, Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
			{Name: "www", Host: "www.shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "preview", DefaultHost: true, Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
		},
	}
	_, own, err := k3s.Objects(app)
	if err != nil {
		t.Fatalf("Objects: %v", err)
	}
	ingresses := map[string]*unstructured.Unstructured{}
	for _, o := range own {
		if o.GetKind() == "Service" {
			if _, has := o.GetLabels()["moostack.dev/default-host"]; has {
				t.Errorf("Service %s unexpectedly carries moostack.dev/default-host label", o.GetName())
			}
		}
		if o.GetKind() == "Ingress" {
			ingresses[o.GetName()] = o
		}
	}
	for _, wantName := range []string{"site", "www", "preview"} {
		ing := ingresses[wantName]
		if ing == nil {
			t.Fatalf("missing Ingress %q (got %v)", wantName, ingresses)
		}
		labels := ing.GetLabels()
		if labels["moostack.dev/app"] != "shop" {
			t.Errorf("Ingress %s app label = %q, want shop", wantName, labels["moostack.dev/app"])
		}
		if labels["moostack.dev/route"] != wantName {
			t.Errorf("Ingress %s route label = %q, want %q", wantName, labels["moostack.dev/route"], wantName)
		}
		if _, hasContainer := labels["moostack.dev/container"]; hasContainer {
			t.Errorf("Ingress %s unexpectedly carries moostack.dev/container label", wantName)
		}
		if (wantName == "preview") != (labels["moostack.dev/default-host"] == "true") {
			t.Errorf("Ingress %s default-host label = %q", wantName, labels["moostack.dev/default-host"])
		}
	}
	siteRules, _, _ := unstructured.NestedSlice(ingresses["site"].Object, "spec", "rules")
	sitePaths := siteRules[0].(map[string]any)["http"].(map[string]any)["paths"].([]any)
	if len(sitePaths) != 2 || sitePaths[0].(map[string]any)["path"] != "/" || sitePaths[1].(map[string]any)["path"] != "/api" {
		t.Fatalf("site paths = %+v, want sorted / then /api", sitePaths)
	}
	if sitePaths[0].(map[string]any)["pathType"] != "Prefix" || sitePaths[1].(map[string]any)["pathType"] != "Prefix" {
		t.Errorf("site pathTypes = %+v, want Prefix", sitePaths)
	}
	apiBackend := sitePaths[1].(map[string]any)["backend"].(map[string]any)["service"].(map[string]any)
	if apiBackend["name"] != "api" || apiBackend["port"].(map[string]any)["number"] != int64(3000) {
		t.Errorf("/api backend = %+v, want api:3000", apiBackend)
	}
	previewTLS, _, _ := unstructured.NestedSlice(ingresses["preview"].Object, "spec", "tls")
	if sec := previewTLS[0].(map[string]any)["secretName"]; sec != "tls-preview-default" {
		t.Errorf("preview TLS secret = %v, want tls-preview-default", sec)
	}

	longest := strings.Repeat(strings.Repeat("a", 49)+".", 5) + "com"
	maxApp := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: strings.Repeat("a", 46), Host: longest, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	_, ownMax, err := k3s.Objects(maxApp)
	if err != nil {
		t.Fatalf("Objects(max lengths): %v", err)
	}
	for _, o := range ownMax {
		if o.GetKind() == "Ingress" {
			tlsList, _, _ := unstructured.NestedSlice(o.Object, "spec", "tls")
			sec := tlsList[0].(map[string]any)["secretName"].(string)
			if problems := validation.IsDNS1123Subdomain(sec); len(problems) > 0 || len(sec) > 63 {
				t.Errorf("max-length secretName %q: invalid (%v) or len=%d > 63", sec, problems, len(sec))
			}
		}
	}
}

func TestReadinessProbeHostHeader(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		container model.Container
		routes    []model.Route
		wantHost  string
	}{
		"no routes and no healthcheck host": {
			container: model.Container{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
			wantHost:  "",
		},
		"default host route only and no healthcheck host": {
			container: model.Container{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
			routes:    []model.Route{{Name: "aaa", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			wantHost:  "",
		},
		"multiple routes falls back to first custom-host route alphabetically skipping default_host": {
			container: model.Container{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
			routes: []model.Route{
				{Name: "zeta", Host: "zeta.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "alpha", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "beta", Host: "beta.example.com", Paths: []model.RoutePath{{Path: "/sub", Container: "web"}}},
			},
			wantHost: "beta.example.com",
		},
		"explicit healthcheck host overrides routes": {
			container: model.Container{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up", Host: "override.example.com"}},
			routes:    []model.Route{{Name: "alpha", Host: "alpha.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			wantHost:  "override.example.com",
		},
		"explicit healthcheck host without routes": {
			container: model.Container{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up", Host: "internal.example.com"}},
			wantHost:  "internal.example.com",
		},
	} {
		t.Run(name, func(t *testing.T) {
			app := model.App{Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.com", Containers: []model.Container{tc.container}, Routes: tc.routes}
			_, own, err := k3s.Objects(app)
			if err != nil {
				t.Fatalf("Objects: %v", err)
			}
			for _, o := range own {
				if o.GetKind() != "Deployment" {
					continue
				}
				containers, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
				probe := containers[0].(map[string]any)["readinessProbe"].(map[string]any)
				httpGet := probe["httpGet"].(map[string]any)
				headers, hasHeaders := httpGet["httpHeaders"]
				if tc.wantHost == "" {
					if hasHeaders {
						t.Errorf("httpHeaders = %v, want absent", headers)
					}
					return
				}
				if !hasHeaders {
					t.Fatalf("missing httpHeaders, want Host: %s", tc.wantHost)
				}
				hList := headers.([]any)
				if len(hList) != 1 || hList[0].(map[string]any)["name"] != "Host" || hList[0].(map[string]any)["value"] != tc.wantHost {
					t.Errorf("httpHeaders = %v, want Host=%q", hList, tc.wantHost)
				}
			}
		})
	}
}

func TestCheckRefusesWhatTheClusterCantRun(t *testing.T) {
	web := []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}}
	webRoute := []model.Route{{Name: "web", Host: "web.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
	long := strings.Repeat("a", 63)
	for name, c := range map[string]struct {
		app  model.App
		want string
	}{
		"an app of containers":                         {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web, Routes: webRoute}, ""},
		"no name":                                      {model.App{Project: "acme", Environment: "main", Containers: web}, "the app has no name"},
		"no project":                                   {model.App{Environment: "main", Name: "shop", Containers: web}, "the app has no project"},
		"no environment":                               {model.App{Project: "acme", Name: "shop", Containers: web}, "the app has no environment"},
		"a project with a capital":                     {model.App{Project: "Acme", Environment: "main", Name: "shop", Containers: web}, `project: "Acme" may hold only lowercase letters, digits and hyphens`},
		"an environment with a dot":                    {model.App{Project: "acme", Environment: "eu.prod", Name: "shop", Containers: web}, `environment: "eu.prod" may hold only lowercase letters, digits and hyphens`},
		"a namespace's name of 62 characters":                                    {model.App{Project: long[:20], Environment: long[:20], Name: long[:20], Containers: web}, ""},
		"a container's object's name of 45 characters":                           {model.App{Project: "acme", Environment: "main", Name: "longappname", Containers: []model.Container{{Name: long[:45], Image: "i", Replicas: 1}}}, ""},
		"a CronJob's name of 45 characters":                                      {model.App{Project: "acme", Environment: "main", Name: "longappname", Cron: []model.Cron{{Name: long[:45], Image: "i", Schedule: "0 3 * * *"}}}, ""},
		"a namespace's name of 63 characters":                                    {model.App{Project: long[:21], Environment: long[:20], Name: long[:20], Containers: web}, ""},
		"a namespace's name of 64 characters":                                    {model.App{Project: long[:22], Environment: long[:20], Name: long[:20], Containers: web}, "project, environment and name: " + long[:22] + "-" + long[:20] + "-" + long[:20] + ", their namespace's name, is longer than 63 characters; shorten the project's name, the environment's or the app's"},
		"a container's object's name of 47 characters, with a cron job":          {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: long[:47], Image: "i", Replicas: 1}}, Cron: []model.Cron{{Name: "a", Image: "i", Schedule: "0 3 * * *"}}}, "containers: " + long[:47] + ": " + long[:47] + " is longer than 46 characters; shorten the container's name"},
		"a container's object's name of 46 characters":                           {model.App{Project: "acme", Environment: "main", Name: "longappname", Containers: []model.Container{{Name: long[:46], Image: "i", Port: 80, Replicas: 1}}}, ""},
		"a container's object's name of 47 characters":                           {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: long[:47], Image: "i", Replicas: 1}}}, "containers: " + long[:47] + ": " + long[:47] + " is longer than 46 characters; shorten the container's name"},
		"a route's name of 46 characters":                                        {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web, Routes: []model.Route{{Name: long[:46], DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}}, ""},
		"a route's name of 47 characters":                                        {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web, Routes: []model.Route{{Name: long[:47], DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}}, "route " + long[:47] + ": " + long[:47] + " is longer than 46 characters; shorten the route's name"},
		"a name of 64 characters":                                                {model.App{Project: "acme", Environment: "main", Name: long + "a", Containers: web}, `name: "` + long + `a" must be 1 to 63 characters`},
		"a name with a capital":                                                  {model.App{Project: "acme", Environment: "main", Name: "Shop", Containers: web}, `name: "Shop" may hold only lowercase letters, digits and hyphens`},
		"a name that starts with a digit":                                        {model.App{Project: "acme", Environment: "main", Name: "1shop", Containers: web}, `name: "1shop" must start with a letter`},
		"the namespace kube-system-shop":                                         {model.App{Project: "kube", Environment: "system", Name: "shop", Containers: web}, `project, environment and name: "kube-system-shop" is a namespace of the cluster's own`},
		"the namespace moostack-system-shop":                                     {model.App{Project: "moostack", Environment: "system", Name: "shop", Containers: web}, `project, environment and name: "moostack-system-shop" is a namespace of the cluster's own`},
		"a namespace of 64 characters that starts with moostack-system-":         {model.App{Project: "moostack", Environment: "system", Name: long[:48], Containers: web}, `project, environment and name: "moostack-system-` + long[:48] + `" is a namespace of the cluster's own`},
		"an app in project moostack outside system":                              {model.App{Project: "moostack", Environment: "prod", Name: "shop", Containers: web}, ""},
		"an app named moostack-system in another project":                        {model.App{Project: "acme", Environment: "main", Name: "moostack-system", Containers: web}, ""},
		"a namespace that starts with kube-":                                     {model.App{Project: "kube", Environment: "web", Name: "shop", Containers: web}, `project, environment and name: "kube-web-shop" is a namespace of the cluster's own`},
		"a namespace of 64 characters that starts with kube-":                    {model.App{Project: "kube", Environment: long[:30], Name: long[:30], Containers: web}, `project, environment and name: "kube-` + long[:30] + "-" + long[:30] + `" is a namespace of the cluster's own`},
		"a container's name with a capital of 47 characters":                     {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "Web" + long[:44], Image: "i", Replicas: 1}}}, `containers: "Web` + long[:44] + `" may hold only lowercase letters, digits and hyphens`},
		"a container without a name beside an app's name of 46 characters":       {model.App{Project: "acme", Environment: "main", Name: long[:46], Containers: []model.Container{{Image: "i", Replicas: 1}}}, `containers: "" must be 1 to 63 characters`},
		"an app named as a namespace of the cluster's own":                       {model.App{Project: "acme", Environment: "main", Name: "kube-system", Containers: web}, ""},
		"a namespace that starts with kube":                                      {model.App{Project: "kubernetes", Environment: "main", Name: "shop", Containers: web}, ""},
		"a container's name with a capital":                                      {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "Web", Image: "i", Replicas: 1}}}, `containers: "Web" may hold only lowercase letters, digits and hyphens`},
		"a container's name that starts a digit":                                 {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "1web", Image: "i", Replicas: 1}}}, `containers: "1web" must start with a letter`},
		"zero replicas":                                                          {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 0}}}, "container web: replicas: must be at least 1"},
		"a route targeting a container without a port": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1}}, Routes: []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}},
			"route site: paths: /: container web has no port",
		},
		"a default host's label of 64 characters": {
			model.App{Project: "a", Environment: "b", Name: long[:30], Containers: web, Routes: []model.Route{{Name: long[:33], DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}},
			"route " + long[:33] + ": default host: " + long[:30] + "-" + long[:33] + " is longer than 63 characters; shorten the app's name or the route's",
		},
		"a default host of 253 characters": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: domainOf(253 - len("shop-web.")), Containers: web, Routes: []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}}, "",
		},
		"a default host of 254 characters": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: domainOf(254 - len("shop-web.")), Containers: web, Routes: []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}},
			"route web: default host: shop-web under the cluster domain is longer than 253 characters; shorten the app's name or the route's",
		},
		"a domain of 254 characters that no route asks for a host under": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: domainOf(254), Containers: web}, "",
		},
		"a default host that is the host of another route of the app": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.com", Containers: web, Routes: []model.Route{
				{Name: "api", Host: "shop-web.c1.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			}},
			"route web: default host: shop-web.c1.example.com is api's host already",
		},
		"a host that would be a default host under another domain": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: "c2.example.com", Containers: web, Routes: []model.Route{
				{Name: "api", Host: "shop-web.c1.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			}}, "",
		},
		"nothing to run": {model.App{Project: "acme", Environment: "main", Name: "shop"}, "give at least one container or cron job"},
		"an environment variable with an equals sign":        {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Env: map[string]model.Value{"A=B": {Value: "1"}}}}}, `container web: env: "A=B" isn't a name an environment variable can have`},
		"container secret key of 253 characters":             {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Env: map[string]model.Value{strings.Repeat("A", 253): {Value: "1", Secret: true}}}}}, ""},
		"container secret key of 254 characters":             {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Env: map[string]model.Value{strings.Repeat("A", 254): {Value: "1", Secret: true}}}}}, "container web: env: " + strings.Repeat("A", 254) + ": secret key " + strings.Repeat("A", 254) + " is longer than 253 characters; shorten the variable's name"},
		"container non-secret env var of 254 characters":     {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Env: map[string]model.Value{strings.Repeat("A", 254): {Value: "1"}}}}}, ""},
		"cron secret key of 253 characters":                  {model.App{Project: "acme", Environment: "main", Name: "shop", Cron: []model.Cron{{Name: "job", Image: "i", Schedule: "0 3 * * *", Env: map[string]model.Value{strings.Repeat("A", 253): {Value: "1", Secret: true}}}}}, ""},
		"cron secret key of 254 characters":                  {model.App{Project: "acme", Environment: "main", Name: "shop", Cron: []model.Cron{{Name: "job", Image: "i", Schedule: "0 3 * * *", Env: map[string]model.Value{strings.Repeat("A", 254): {Value: "1", Secret: true}}}}}, "cron job: env: " + strings.Repeat("A", 254) + ": secret key " + strings.Repeat("A", 254) + " is longer than 253 characters; shorten the variable's name"},
		"a volume's name with a capital":                     {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "Data", Path: "/d"}}}}}, `container web: volumes: "Data" may hold only lowercase letters, digits and hyphens`},
		"a volume's name of 63 characters":                   {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: long, Path: "/d"}}}}}, ""},
		"a volume's name of 64 characters":                   {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: long + "a", Path: "/d"}}}}}, `container web: volumes: "` + long + `a" must be 1 to 63 characters`},
		"two containers whose container and volume names join alike": {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "a", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "b-c", Path: "/d"}}}, {Name: "a-b", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "c", Path: "/d"}}}}}, ""},
		"two containers sharing one bare volume":             {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/srv/uploads"}}}, {Name: "worker", Image: "i", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/work/uploads"}}}}}, ""},
		"an unknown deploy strategy":                         {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Strategy: model.DeployStrategy(3)}}}, "container web: strategy: 3 isn't a deploy strategy"},
		"a volume with two replicas and rolling":             {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "db", Image: "i", Replicas: 2, Volumes: []model.Volume{{Name: "data", Path: "/d"}}, Strategy: model.StrategyRolling}}}, "container db: replicas: a container with volumes runs as one replica"},
		"a cron job's name with a capital":                   {model.App{Project: "acme", Environment: "main", Name: "shop", Cron: []model.Cron{{Name: "Nightly", Image: "i", Schedule: "0 3 * * *"}}}, `cron: "Nightly" may hold only lowercase letters, digits and hyphens`},
		"a cron job sharing a name with a container":         {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web, Cron: []model.Cron{{Name: "web", Image: "i", Schedule: "0 3 * * *"}}}, ""},
		"a CronJob's name of 46 characters":                  {model.App{Project: "acme", Environment: "main", Name: "longappname", Cron: []model.Cron{{Name: long[:46], Image: "i", Schedule: "0 3 * * *"}}}, ""},
		"a CronJob's name of 47 characters":                  {model.App{Project: "acme", Environment: "main", Name: "shop", Cron: []model.Cron{{Name: long[:47], Image: "i", Schedule: "0 3 * * *"}}}, "cron " + long[:47] + ": " + long[:47] + " is longer than 46 characters; shorten the cron job's name"},
		"a container named as its command before the start":  {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "pre-start", Image: "i", Replicas: 1, PreStart: &model.Command{Command: []string{"a"}}}}}, "containers: pre-start: its command before the start is named so on the cluster; name the container otherwise"},
		"a container named pre-start without such a command": {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "pre-start", Image: "i", Replicas: 1}}}, ""},
		"a secret env var with empty value":                  {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Env: map[string]model.Value{"A": {Secret: true}}}}}, ""},
		"two containers of one name":                         {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1}, {Name: "api", Image: "i", Replicas: 1}, {Name: "web", Image: "j", Replicas: 1}}}, "containers: web is the name of two containers"},
		"duplicate custom host across routes":                {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web, Routes: []model.Route{{Name: "a", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}, {Name: "b", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}}, "route b: host: a.example.com is a's already"},
		"healthcheck host with command":                      {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Healthcheck: &model.Healthcheck{Command: []string{"ok"}, Host: "a.example.com"}}}}, "container web: healthcheck host: only an HTTP healthcheck with path takes a host"},
		"healthcheck host invalid":                           {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up", Host: "bad host"}}}}, "container web: healthcheck host:"},
		"healthcheck host valid":                             {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Port: 80, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up", Host: "health.example.com"}}}, Routes: webRoute}, ""},
	} {
		done := make(chan error, 1)
		go func() { done <- k3s.Through(nil, k3s.Cluster{}).Check(c.app) }()
		var err error
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: Check didn't end", name)
		}
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: %v", name, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}

func domainOf(n int) string {
	d := "e"
	for len(d) < n {
		d = strings.Repeat("d", min(63, n-len(d)-1)) + "." + d
	}
	return d
}

func TestAnEventsTimeIsTheLatestOfItsLastItsOwnAndItsSeries(t *testing.T) {
	t.Parallel()
	at := func(minute int) time.Time { return time.Date(2026, 11, 23, 12, minute, 0, 0, time.UTC) }
	for name, c := range map[string]struct {
		event corev1.Event
		want  time.Time
	}{
		"none":                         {corev1.Event{}, time.Time{}},
		"a last timestamp":             {corev1.Event{FirstTimestamp: metav1.NewTime(at(1)), LastTimestamp: metav1.NewTime(at(2))}, at(2)},
		"an event time alone":          {corev1.Event{EventTime: metav1.NewMicroTime(at(3))}, at(3)},
		"an event time after the last": {corev1.Event{LastTimestamp: metav1.NewTime(at(2)), EventTime: metav1.NewMicroTime(at(3))}, at(3)},
		"a last after the event time":  {corev1.Event{LastTimestamp: metav1.NewTime(at(4)), EventTime: metav1.NewMicroTime(at(3))}, at(4)},
		"a series seen later":          {corev1.Event{EventTime: metav1.NewMicroTime(at(3)), Series: &corev1.EventSeries{LastObservedTime: metav1.NewMicroTime(at(5))}}, at(5)},
		"a series seen earlier":        {corev1.Event{EventTime: metav1.NewMicroTime(at(3)), Series: &corev1.EventSeries{LastObservedTime: metav1.NewMicroTime(at(1))}}, at(3)},
	} {
		if got := k3s.EventTime(c.event); !got.Equal(c.want) {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
}

func TestAWorkloadRollsOutUntilEachConditionOfItsKindHolds(t *testing.T) {
	t.Parallel()
	two, one := int32(2), int32(1)
	rolled := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, AvailableReplicas: 2}
	deployment := func(change func(*appsv1.Deployment)) appsv1.Deployment {
		d := appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "web", Generation: 3}, Spec: appsv1.DeploymentSpec{Replicas: &two}, Status: rolled}
		change(&d)
		return d
	}
	set := func(change func(*appsv1.StatefulSet)) appsv1.StatefulSet {
		s := appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "db", Generation: 3},
			Spec:       appsv1.StatefulSetSpec{Replicas: &two, UpdateStrategy: appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType}},
			Status:     appsv1.StatefulSetStatus{ObservedGeneration: 3, ReadyReplicas: 2, UpdatedReplicas: 2, CurrentRevision: "b", UpdateRevision: "b"},
		}
		change(&s)
		return s
	}
	daemon := func(change func(*appsv1.DaemonSet)) appsv1.DaemonSet {
		d := appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "agent", Generation: 3},
			Spec:       appsv1.DaemonSetSpec{UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.RollingUpdateDaemonSetStrategyType}},
			Status:     appsv1.DaemonSetStatus{ObservedGeneration: 3, DesiredNumberScheduled: 2, UpdatedNumberScheduled: 2, NumberAvailable: 2},
		}
		change(&d)
		return d
	}
	for name, c := range map[string]struct {
		workload      any
		waiting, fail string
	}{
		"a Deployment rolled out": {deployment(func(*appsv1.Deployment) {}), "", ""},
		"a Deployment that wants one replica by default": {deployment(func(d *appsv1.Deployment) {
			d.Spec.Replicas, d.Status = nil, appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}
		}), "", ""},
		"a Deployment whose change isn't seen":    {deployment(func(d *appsv1.Deployment) { d.Generation = 4 }), "deployment web: its change isn't seen yet", ""},
		"a Deployment with a replica not updated": {deployment(func(d *appsv1.Deployment) { d.Status.UpdatedReplicas, d.Status.AvailableReplicas = 1, 1 }), "deployment web: 1 of 2 replicas are updated and available", ""},
		"a Deployment with a replica of before":   {deployment(func(d *appsv1.Deployment) { d.Status.Replicas = 3 }), "deployment web: 1 replicas of before are still there", ""},
		"a Deployment with one replica of two, updated": {deployment(func(d *appsv1.Deployment) {
			d.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}
		}), "deployment web: 1 of 2 replicas are updated and available", ""},
		"a Deployment that wants one replica by default and has none": {deployment(func(d *appsv1.Deployment) {
			d.Spec.Replicas, d.Status = nil, appsv1.DeploymentStatus{ObservedGeneration: 3}
		}), "deployment web: 0 of 1 replicas are updated and available", ""},
		"a StatefulSet that wants one replica by default and has none": {set(func(s *appsv1.StatefulSet) {
			s.Spec.Replicas, s.Status.ReadyReplicas = nil, 0
		}), "statefulset db: 0 of 1 replicas are ready", ""},
		"a Deployment with a replica not available": {deployment(func(d *appsv1.Deployment) { d.Status.AvailableReplicas = 1 }), "deployment web: 1 of 2 replicas are updated and available", ""},
		"a Deployment past its progress deadline": {deployment(func(d *appsv1.Deployment) {
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Reason: "ProgressDeadlineExceeded"}}
		}), "", "deployment web exceeded its progress deadline"},
		"a Deployment that progresses": {deployment(func(d *appsv1.Deployment) {
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Reason: "NewReplicaSetAvailable"}, {Type: appsv1.DeploymentAvailable, Reason: "ProgressDeadlineExceeded"}}
		}), "", ""},
		"a multi-replica Recreate Deployment stopping old replicas": {deployment(func(d *appsv1.Deployment) {
			d.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
			d.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 0, AvailableReplicas: 0}
		}), "deployment web: 0 of 2 replicas are updated and available", ""},
		"a multi-replica Recreate Deployment between stop and start": {deployment(func(d *appsv1.Deployment) {
			d.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
			d.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 0, UpdatedReplicas: 0, AvailableReplicas: 0}
		}), "deployment web: 0 of 2 replicas are updated and available", ""},
		"a multi-replica Recreate Deployment starting new replicas": {deployment(func(d *appsv1.Deployment) {
			d.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
			d.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, AvailableReplicas: 1}
		}), "deployment web: 1 of 2 replicas are updated and available", ""},
		"a multi-replica Recreate Deployment rolled out": {deployment(func(d *appsv1.Deployment) {
			d.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
		}), "", ""},

		"a StatefulSet rolled out":                {set(func(*appsv1.StatefulSet) {}), "", ""},
		"a StatefulSet whose change isn't seen":   {set(func(s *appsv1.StatefulSet) { s.Generation = 4 }), "statefulset db: its change isn't seen yet", ""},
		"a StatefulSet never seen":                {set(func(s *appsv1.StatefulSet) { s.Generation, s.Status.ObservedGeneration = 0, 0 }), "statefulset db: its change isn't seen yet", ""},
		"a StatefulSet with a replica not ready":  {set(func(s *appsv1.StatefulSet) { s.Status.ReadyReplicas = 1 }), "statefulset db: 1 of 2 replicas are ready", ""},
		"a StatefulSet with a revision of before": {set(func(s *appsv1.StatefulSet) { s.Status.CurrentRevision, s.Status.UpdatedReplicas = "a", 1 }), "statefulset db: 1 replicas are updated", ""},
		"a StatefulSet updated from its partition on": {set(func(s *appsv1.StatefulSet) {
			s.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{Partition: &one}
			s.Status.CurrentRevision, s.Status.UpdatedReplicas = "a", 1
		}), "", ""},
		"a StatefulSet not updated from its partition on": {set(func(s *appsv1.StatefulSet) {
			s.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{Partition: &one}
			s.Status.CurrentRevision, s.Status.UpdatedReplicas = "a", 0
		}), "statefulset db: 0 of 1 replicas are updated", ""},
		"a StatefulSet that isn't rolled": {set(func(s *appsv1.StatefulSet) { s.Spec.UpdateStrategy.Type = appsv1.OnDeleteStatefulSetStrategyType }), "", "statefulset db: a rollout is waited for only with the update strategy RollingUpdate"},

		"a DaemonSet rolled out":                   {daemon(func(*appsv1.DaemonSet) {}), "", ""},
		"a DaemonSet with no node to run on":       {daemon(func(d *appsv1.DaemonSet) { d.Status = appsv1.DaemonSetStatus{ObservedGeneration: 3} }), "", ""},
		"a DaemonSet whose change isn't seen":      {daemon(func(d *appsv1.DaemonSet) { d.Generation = 4 }), "daemonset agent: its change isn't seen yet", ""},
		"a DaemonSet with a replica not updated":   {daemon(func(d *appsv1.DaemonSet) { d.Status.UpdatedNumberScheduled = 1 }), "daemonset agent: 1 of 2 replicas are updated and available", ""},
		"a DaemonSet with a replica not available": {daemon(func(d *appsv1.DaemonSet) { d.Status.NumberAvailable = 1 }), "daemonset agent: 1 of 2 replicas are updated and available", ""},
		"a DaemonSet that isn't rolled":            {daemon(func(d *appsv1.DaemonSet) { d.Spec.UpdateStrategy.Type = appsv1.OnDeleteDaemonSetStrategyType }), "", "daemonset agent: a rollout is waited for only with the update strategy RollingUpdate"},
	} {
		waiting, err := k3s.RollingOut(c.workload)
		if waiting != c.waiting || (err == nil) != (c.fail == "") || err != nil && err.Error() != c.fail {
			t.Errorf("%s: %q, %v, want %q, %q", name, waiting, err, c.waiting, c.fail)
		}
	}
}

func TestEveryNameOfAnAcceptedAppIsOneTheAPITakes(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	ns := unique("names")
	createNamespace(t, ns)
	const alphabet = "abcxyz019-._AZ/"
	accepted, atLimit := 0, map[string]int{}
	for seed := range uint64(1000) {
		rng := rand.New(rand.NewPCG(seed, 3))
		name := func(longest int) string {
			var b strings.Builder
			letters := alphabet
			if rng.IntN(2) == 0 {
				letters = alphabet[:10]
			}
			for range 1 + rng.IntN(longest) {
				b.WriteByte(letters[rng.IntN(len(letters))])
			}
			return b.String()
		}
		valid := func(longest int) string {
			var b strings.Builder
			b.WriteByte('p')
			for range rng.IntN(longest) {
				b.WriteByte(alphabet[rng.IntN(9)])
			}
			return b.String()
		}
		filling := func(taken, limit int) string {
			return strings.Repeat("f", max(1, limit-taken+rng.IntN(2)))
		}
		app := model.App{Project: valid(16), Environment: valid(16), Name: name(24)}
		if rng.IntN(2) == 0 {
			app.Name = valid(16)
		}
		if rng.IntN(3) > 0 {
			app.Domain = "c1.example.com"
		}
		if rng.IntN(2) == 0 {
			app.Name = filling(len(app.Project+"-"+app.Environment+"-"), 63)
		}
		withSecret := rng.IntN(2) == 0
		for range 1 + rng.IntN(2) {
			c := model.Container{Name: name(24), Image: "example.test/i:1", Replicas: 1}
			if rng.IntN(3) == 0 {
				c.Name = filling(0, 46)
			}
			if withSecret {
				varName := "A"
				if rng.IntN(2) == 0 {
					varName = strings.Repeat("V", 253)
				}
				c.Env = map[string]model.Value{varName: {Value: "1", Secret: true}}
			}
			if rng.IntN(3) > 0 {
				c.Port = 8080
			}
			if rng.IntN(3) == 0 {
				c.Volumes = []model.Volume{{Name: name(12), Path: "/d"}}
			}
			if rng.IntN(3) == 0 {
				cronName := name(12)
				if rng.IntN(2) == 0 {
					cronName = filling(0, 46)
				}
				if !slices.ContainsFunc(app.Cron, func(j model.Cron) bool { return j.Name == cronName }) {
					cron := model.Cron{Name: cronName, Image: "example.test/i:1", Schedule: "0 3 * * *", Command: []string{"a"}}
					if withSecret {
						cronVar := strings.Repeat("C", 253)
						cron.Env = map[string]model.Value{cronVar: {Value: "1", Secret: true}}
					}
					app.Cron = append(app.Cron, cron)
				}
			}
			if !containsName(app.Containers, c.Name) {
				app.Containers = append(app.Containers, c)
				if c.Port != 0 {
					if rng.IntN(2) == 0 {
						app.Routes = append(app.Routes, model.Route{Name: c.Name, Host: c.Name + ".example.com", Paths: []model.RoutePath{{Path: "/", Container: c.Name}}})
					} else if rng.IntN(2) == 0 {
						app.Routes = append(app.Routes, model.Route{Name: c.Name, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: c.Name}}})
					}
				}
			}
		}
		namespace, own, err := k3s.Objects(app)
		if err != nil {
			continue
		}
		accepted++
		objs := append([]*unstructured.Unstructured{namespace}, own...)
		job := func(name, namespace string) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "batch/v1", "kind": "Job",
				"metadata": map[string]any{"name": name, "namespace": namespace},
				"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
					"restartPolicy": "Never", "containers": []any{map[string]any{"name": "c", "image": "example.test/i"}},
				}}},
			}}
		}
		appNS := app.Project + "-" + app.Environment + "-" + app.Name
		if len(appNS) == 63 {
			atLimit["Namespace"]++
		}
		podsOf := map[string]string{}
		for _, o := range slices.Clone(objs) {
			switch o.GetKind() {
			case "Deployment":
				podsOf[o.GetName()+"-"+strings.Repeat("9", 10)] = "Deployment"
			case "CronJob":
				ran := o.GetName() + "-" + strings.Repeat("9", 10)
				objs = append(objs, job(ran, o.GetNamespace()))
				podsOf[ran] = "CronJob"
			}
		}
		for above, kind := range podsOf {
			if len(above) == 57 {
				atLimit[kind]++
			}
			pod := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "Pod",
				"metadata": map[string]any{"generateName": above + "-"},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "c", "image": "example.test/i"}}},
			}}
			made, err := objects.Resource(schema.GroupVersionResource{Version: "v1", Resource: "pods"}).Namespace(ns).Create(ctx, pod, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
			if err != nil || !strings.HasPrefix(made.GetName(), above+"-") || len(made.GetName()) > 63 {
				t.Errorf("seed %d: Check accepted the app %q with the containers %+v, and a pod of %s is named %q, %v", seed, app.Name, app.Containers, above, made.GetName(), err)
			}
		}
		for _, o := range slices.Clone(objs) {
			tls, _, _ := unstructured.NestedSlice(o.Object, "spec", "tls")
			if o.GetKind() != "Ingress" || len(tls) != 1 {
				continue
			}
			objs = append(objs, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata": map[string]any{"name": tls[0].(map[string]any)["secretName"], "namespace": appNS},
			}})
		}
		for _, o := range objs {
			if o.GetNamespace() == appNS {
				o.SetNamespace(ns)
			}
			resource := map[string]schema.GroupVersionResource{
				"Namespace":             {Version: "v1", Resource: "namespaces"},
				"Secret":                {Version: "v1", Resource: "secrets"},
				"Service":               {Version: "v1", Resource: "services"},
				"Deployment":            {Group: "apps", Version: "v1", Resource: "deployments"},
				"Ingress":               {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"},
				"NetworkPolicy":         {Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"},
				"RoleBinding":           {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
				"Job":                   {Group: "batch", Version: "v1", Resource: "jobs"},
				"CronJob":               {Group: "batch", Version: "v1", Resource: "cronjobs"},
				"PersistentVolumeClaim": {Version: "v1", Resource: "persistentvolumeclaims"},
			}[o.GetKind()]
			var err error
			if o.GetKind() == "Namespace" {
				_, err = objects.Resource(resource).Create(ctx, o, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
			} else {
				_, err = objects.Resource(resource).Namespace(o.GetNamespace()).Create(ctx, o, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
			}
			if err != nil {
				t.Errorf("seed %d: Check accepted the app %q with the containers %+v, and the API refuses its %s %q: %v", seed, app.Name, app.Containers, o.GetKind(), o.GetName(), err)
			}
		}
	}
	if accepted < 30 || atLimit["Deployment"] < 5 || atLimit["CronJob"] < 5 || atLimit["Namespace"] < 5 {
		t.Errorf("Check accepted %d of the 1000 apps generated, with a name at its limit by kind %v, too few to say anything", accepted, atLimit)
	}
}

func FuzzTheNamesOfAnApp(f *testing.F) {
	long := strings.Repeat("a", 63)
	f.Add("acme", "main", "shop", "web", "data", "nightly", "a.example.com", "www.a.example.com", "health.example.com", "A")
	f.Add("kube", "system", "shop", "web", "", "", "a.example.com", "", "", "A")
	f.Add("moostack", "system", "shop", "web", "", "", "a.example.com", "", "", "A")
	for _, word := range []string{"on", "no", "yes", "off", "y", "n", "true", "null"} {
		f.Add("acme", "main", word, word, word, word, word+".example.com", "www."+word+".example.com", word+".health.example.com", "A")
	}
	f.Add("kube", "web", "shop", "web", "", "", "0x1f.0o7.example.com", "", "", "A")
	f.Add(long[:31], long[:31], long[:42], "web", long, long[:3], domainOf(253), "", "health.example.com", "A")
	f.Add(long[:31], long[:32], "shop", "web", "", "", "a.example.com", "", "", "A")
	f.Add("acme", "main", long[:43], "web", "", "", "a.example.com", "", "", "A")
	f.Add("acme", "main", "shop", long[:29], "", long[:46], "a.example.com", "b.example.com", "", "A")
	f.Add("acme", "main", "shop", long[:29], "", long[:47], "a.example.com", "", "", "A")
	f.Add("acme", "main", "nightly", "", "backups", long[:46], "", "", "", "A")
	f.Add("acme", "main", "nightly", "", "", long[:47], "", "", "", "A")
	f.Add("Acme", "eu.prod", "1shop", "pre-start", "Data", "a/b", "A.example.com", "", "bad host", "A")
	f.Add("acme", "main", long[:20], "\x1b[31m"+long[:26], "", "", "a.example.com", "", "", "A")
	f.Add("acme", "main", "shop", "web", "", "\x1b[31m"+long, "a.example.com", "", "", "A")
	f.Add("acme", "main", "shop", "web", "data", "nightly", "a.example.com", "", "", "A")
	f.Add("acme", "main", "shop", "web", "data", "nightly", "a.example.com", "", "", strings.Repeat("V", 253))
	f.Add("acme", "main", "shop", "web", "data", "nightly", "a.example.com", "", "", strings.Repeat("V", 254))
	f.Add("acme", "main", "shop", "\x1b[31m", "data", "nightly", "a.example.com", "", "", "A")
	f.Add("a\n", "\xff", "", "-", ".", "..", "", "", "", "A")
	f.Add("cert", "manager", "shop", "web", "", "", "a.example.com", "", "", "A")
	f.Add("acme", "main", "", "web", "", "", "a.example.com", "", "", "A")
	f.Fuzz(func(t *testing.T, project, environment, name, container, volume, cron, host1, host2, hcHost, envVar string) {
		if envVar == "" {
			envVar = "A"
		}
		app := model.App{Project: project, Environment: environment, Name: name}
		c := model.Container{
			Name: container, Image: "example.test/i:1", Port: 80, Replicas: 1,
			PreStart:    &model.Command{Command: []string{"a"}},
			Healthcheck: &model.Healthcheck{Path: "/up", Host: hcHost},
		}
		if volume != "" {
			c.Volumes = []model.Volume{{Name: volume, Path: "/d"}}
		}
		if cron != "" {
			app.Cron = []model.Cron{{Name: cron, Image: "example.test/i:1", Schedule: "0 3 * * *", Command: []string{"a"}}}
		}
		if container != "" || cron == "" {
			c.Env = map[string]model.Value{envVar: {Value: "1", Secret: true}}
			app.Containers = []model.Container{c}
		}
		if len(app.Cron) > 0 {
			app.Cron[0].Env = map[string]model.Value{envVar: {Value: "1", Secret: true}}
		}
		if host1 != "" && len(app.Containers) > 0 {
			app.Routes = append(app.Routes, model.Route{Name: "r1", Host: host1, Paths: []model.RoutePath{{Path: "/", Container: container}}})
		}
		if host2 != "" && len(app.Containers) > 0 {
			app.Routes = append(app.Routes, model.Route{Name: "r2", Host: host2, Paths: []model.RoutePath{{Path: "/api", Container: container}}})
		}
		namespace, own, err := k3s.Objects(app)
		if err != nil {
			if strings.ContainsFunc(err.Error(), unicode.IsControl) {
				t.Fatalf("a refusal holds a control character: %q", err)
			}
			return
		}
		ns := project + "-" + environment + "-" + name
		if ns == "default" || ns == "cert-manager" || ns == "moostack-system" || strings.HasPrefix(ns, "kube-") || strings.HasPrefix(ns, "moostack-system-") {
			t.Fatalf("an app is taken into %s, a namespace of the cluster's own", ns)
		}
		limits := map[string]int{"Namespace": 63, "Service": 63, "PersistentVolumeClaim": 63, "Deployment": 46, "CronJob": 46}
		for _, o := range append([]*unstructured.Unstructured{namespace}, own...) {
			_ = o.DeepCopy()
			if _, err := o.MarshalJSON(); err != nil {
				t.Fatalf("%s/%s MarshalJSON: %v", o.GetKind(), o.GetName(), err)
			}
			kind, object := o.GetKind(), o.GetName()
			problems := validation.IsDNS1123Subdomain(object)
			switch kind {
			case "Namespace":
				problems = validation.IsDNS1123Label(object)
				if o.GetLabels()["moostack.dev/project"] != project || o.GetLabels()["moostack.dev/environment"] != environment || o.GetLabels()["moostack.dev/app"] != name {
					problems = append(problems, fmt.Sprintf("namespace labels %v do not match (%q, %q, %q)", o.GetLabels(), project, environment, name))
				}
			case "Service":
				problems = validation.IsDNS1035Label(object)
			}
			if limit, ok := limits[kind]; ok && len(object) > limit {
				problems = append(problems, fmt.Sprintf("longer than %d characters", limit))
			}
			if kind != "Namespace" && o.GetNamespace() != ns {
				problems = append(problems, "in the namespace "+o.GetNamespace())
			}
			if kind != "Namespace" && o.GetLabels()["moostack.dev/app"] != name {
				problems = append(problems, fmt.Sprintf("the app's label is %q", o.GetLabels()["moostack.dev/app"]))
			}
			for key, value := range o.GetLabels() {
				for _, p := range validation.IsValidLabelValue(value) {
					problems = append(problems, "the label "+key+": "+p)
				}
			}
			pod := []string{"spec", "template", "spec"}
			if kind == "CronJob" {
				pod = []string{"spec", "jobTemplate", "spec", "template", "spec"}
			}
			for _, list := range []string{"containers", "initContainers", "volumes"} {
				items, _, _ := unstructured.NestedSlice(o.Object, append(slices.Clone(pod), list)...)
				for _, item := range items {
					inner, _ := item.(map[string]any)["name"].(string)
					for _, p := range validation.IsDNS1123Label(inner) {
						problems = append(problems, "one of its "+list+", "+inner+": "+p)
					}
				}
			}
			if kind == "Deployment" {
				containers, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
				if len(containers) > 0 {
					c0 := containers[0].(map[string]any)
					if ports, _, _ := unstructured.NestedSlice(c0, "ports"); len(ports) != 1 || ports[0].(map[string]any)["name"] != "app" {
						problems = append(problems, fmt.Sprintf("container ports = %v, want single port named app", ports))
					}
					headers, _, _ := unstructured.NestedSlice(c0, "readinessProbe", "httpGet", "httpHeaders")
					wantHost := hcHost
					if wantHost == "" {
						wantHost = app.DefaultHealthcheckHost(container)
					}
					if wantHost == "" {
						if len(headers) != 0 {
							problems = append(problems, fmt.Sprintf("readiness httpHeaders=%v, want empty", headers))
						}
					} else if len(headers) != 1 || headers[0].(map[string]any)["name"] != "Host" || headers[0].(map[string]any)["value"] != wantHost {
						problems = append(problems, fmt.Sprintf("readiness httpHeaders=%v, want Host=%q", headers, wantHost))
					}
				}
			}
			if kind == "Service" {
				ports, _, _ := unstructured.NestedSlice(o.Object, "spec", "ports")
				if len(ports) != 1 {
					problems = append(problems, fmt.Sprintf("service ports = %v, want 1", ports))
				} else {
					p0 := ports[0].(map[string]any)
					portName, _ := p0["name"].(string)
					if p := validation.IsValidPortName(portName); len(p) > 0 {
						problems = append(problems, "service port name "+portName+": "+strings.Join(p, ", "))
					}
					if portName != "p80" || p0["targetPort"] != "app" {
						problems = append(problems, fmt.Sprintf("service port = %v, want name=p80 targetPort=app", p0))
					}
				}
			}
			if kind == "Secret" {
				if imm, ok, _ := unstructured.NestedBool(o.Object, "immutable"); !ok || !imm {
					problems = append(problems, "secret is not immutable")
				}
				if len(object) > 73 {
					problems = append(problems, fmt.Sprintf("secret name %s longer than 73 characters", object))
				}
				data, _, _ := unstructured.NestedStringMap(o.Object, "data")
				for key := range data {
					if p := validation.IsConfigMapKey(key); len(p) > 0 {
						problems = append(problems, "secret key "+key+": "+strings.Join(p, ", "))
					}
					if len(key) > 253 {
						problems = append(problems, fmt.Sprintf("secret key %s longer than 253 characters", key))
					}
				}
			}
			if kind == "Ingress" {
				rules, _, _ := unstructured.NestedSlice(o.Object, "spec", "rules")
				tlsEntries, _, _ := unstructured.NestedSlice(o.Object, "spec", "tls")
				if len(rules) != 1 || len(tlsEntries) != 1 {
					problems = append(problems, fmt.Sprintf("ingress has %d rules and %d tls entries, want 1", len(rules), len(tlsEntries)))
				}
				for _, entry := range tlsEntries {
					m := entry.(map[string]any)
					sec, _ := m["secretName"].(string)
					if p := validation.IsDNS1123Subdomain(sec); len(p) > 0 {
						problems = append(problems, "tls secret "+sec+": "+strings.Join(p, ", "))
					}
					if len(sec) > 63 {
						problems = append(problems, fmt.Sprintf("tls secret %s longer than 63 characters", sec))
					}
				}
			}
			if len(problems) > 0 {
				t.Errorf("the app %q of %q and %q is taken, with the container %q, the volume %q and the scheduled command %q, and its %s %q: %s", name, project, environment, container, volume, cron, kind, object, strings.Join(problems, "; "))
			}
		}
	})
}

func containsName(containers []model.Container, name string) bool {
	for _, c := range containers {
		if c.Name == name {
			return true
		}
	}
	return false
}

func marshalGoldenYAML(t *testing.T, objs ...*unstructured.Unstructured) string {
	t.Helper()
	var b strings.Builder
	for _, o := range objs {
		_ = o.DeepCopy()
		if _, err := o.MarshalJSON(); err != nil {
			t.Fatalf("MarshalJSON %s/%s: %v", o.GetKind(), o.GetName(), err)
		}
		var buf bytes.Buffer
		enc := yamlv3.NewEncoder(&buf)
		enc.SetIndent(2)
		if err := enc.Encode(o.Object); err != nil {
			t.Fatalf("encoding %s/%s: %v", o.GetKind(), o.GetName(), err)
		}
		if err := enc.Close(); err != nil {
			t.Fatalf("closing encoder for %s/%s: %v", o.GetKind(), o.GetName(), err)
		}
		b.WriteString("---\n")
		b.Write(buf.Bytes())
	}
	return b.String()
}

func decode(t *testing.T, docs string) []*unstructured.Unstructured {
	t.Helper()
	var objs []*unstructured.Unstructured
	dec := yamlDecoder(docs)
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				return objs
			}
			t.Fatalf("%v in:\n%s", err, docs)
		}
		if len(doc) > 0 {
			objs = append(objs, &unstructured.Unstructured{Object: doc})
		}
	}
}

func yamlDecoder(docs string) *yaml.YAMLOrJSONDecoder {
	return yaml.NewYAMLOrJSONDecoder(strings.NewReader(docs), 4096)
}

func resourceKi(n int64) resource.Quantity {
	return *resource.NewQuantity(n*1024, resource.BinarySI)
}

func TestAContainersPodsChangeWithASecretItReadsAndWithNoOther(t *testing.T) {
	t.Parallel()
	templates := func(dbVal, saltVal, cronVal string) map[string]string {
		_, own, err := k3s.Objects(model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{
			{Name: "db", Image: "i", Replicas: 1, Env: map[string]model.Value{"PASSWORD": {Value: dbVal, Secret: true}}, PreStart: &model.Command{Command: []string{"init"}}},
			{Name: "plain", Image: "i", Replicas: 1, Env: map[string]model.Value{"LEVEL": {Value: "info"}}},
			{Name: "web", Image: "i", Replicas: 1, Env: map[string]model.Value{"DB_URL": {Value: "postgres://u:" + dbVal + "@db", Secret: true}, "SALT": {Value: saltVal, Secret: true}}},
		}, Cron: []model.Cron{
			{Name: "nightly", Image: "i", Schedule: "0 3 * * *", Env: map[string]model.Value{"DB_PASSWORD": {Value: cronVal, Secret: true}}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, o := range own {
			if o.GetKind() == "Deployment" {
				template, _, _ := unstructured.NestedMap(o.Object, "spec", "template")
				out[o.GetName()] = fmt.Sprint(template)
			}
			if o.GetKind() == "CronJob" {
				template, _, _ := unstructured.NestedMap(o.Object, "spec", "jobTemplate", "spec", "template")
				out["cron/"+o.GetName()] = fmt.Sprint(template)
			}
		}
		return out
	}
	before := templates("a", "b", "c")
	for name, tc := range map[string]struct {
		db, salt, cron string
		changed        []string
	}{
		"one that two read":  {"A", "b", "c", []string{"db", "web"}},
		"one that one reads": {"a", "B", "c", []string{"web"}},
		"cron only":          {"a", "b", "C", []string{"cron/nightly"}},
	} {
		var changed []string
		for container, template := range templates(tc.db, tc.salt, tc.cron) {
			if template != before[container] {
				changed = append(changed, container)
			}
		}
		slices.Sort(changed)
		if !slices.Equal(changed, tc.changed) {
			t.Errorf("a change of %s changed the pods of %q, want %q", name, changed, tc.changed)
		}
	}

	emptyEnv := map[string]model.Value{"TOKEN": {Secret: true}}
	wantEmptySec := k3s.ContainerSecretOf("shop", "web", emptyEnv)
	_, ownEmpty, err := k3s.Objects(model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1, Env: emptyEnv, PreStart: &model.Command{Command: []string{"init"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	hasSecret := false
	for _, o := range ownEmpty {
		if o.GetKind() == "Secret" && o.GetName() == wantEmptySec {
			hasSecret = true
			if imm, ok, _ := unstructured.NestedBool(o.Object, "immutable"); !ok || !imm {
				t.Errorf("Secret/%s immutable = (%v, %t), want true", wantEmptySec, imm, ok)
			}
			data, _, _ := unstructured.NestedStringMap(o.Object, "data")
			if _, ok := data["TOKEN"]; !ok {
				t.Errorf("Secret data = %+v, want TOKEN", data)
			}
		}
		if o.GetKind() == "Deployment" {
			inits, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "initContainers")
			envList := inits[0].(map[string]any)["env"].([]any)
			keyRef := envList[0].(map[string]any)["valueFrom"].(map[string]any)["secretKeyRef"].(map[string]any)
			if keyRef["name"] != wantEmptySec || keyRef["key"] != "TOKEN" {
				t.Errorf("pre_start secretKeyRef = %+v, want %s/TOKEN", keyRef, wantEmptySec)
			}
		}
	}
	if !hasSecret {
		t.Errorf("Secret/%s not emitted when Secret=true env has empty Value", wantEmptySec)
	}
}

func TestAnAcceptedAppsObjectsHaveDistinctNamesAndDistinctAppsHaveDistinctNamespaces(t *testing.T) {
	t.Parallel()
	checked := 0
	for seed := range uint64(1000) {
		rng := rand.New(rand.NewPCG(seed, 16))
		name := func() string {
			letters := "abc"
			var b strings.Builder
			for i := range 1 + rng.IntN(5) {
				if i > 0 && rng.IntN(3) == 0 && b.String()[b.Len()-1] != '-' {
					b.WriteByte('-')
					continue
				}
				b.WriteByte(letters[rng.IntN(len(letters))])
			}
			return strings.TrimRight(b.String(), "-")
		}
		app := model.App{Project: "acme", Environment: "main", Name: name(), Domain: "c1.example.com"}
		for range 1 + rng.IntN(3) {
			c := model.Container{Name: name(), Image: "example.test/i:1", Replicas: 1, Port: 80, Env: map[string]model.Value{"A": {Value: "1", Secret: true}}}
			if rng.IntN(2) == 0 {
				c.Volumes = []model.Volume{{Name: name(), Path: "/d"}}
			}
			if rng.IntN(2) == 0 {
				cronName := name()
				if !slices.ContainsFunc(app.Cron, func(j model.Cron) bool { return j.Name == cronName }) {
					app.Cron = append(app.Cron, model.Cron{Name: cronName, Image: "example.test/i:1", Schedule: "0 3 * * *", Command: []string{"a"}, Env: map[string]model.Value{"A": {Value: "1", Secret: true}}})
				}
			}
			if !containsName(app.Containers, c.Name) {
				app.Containers = append(app.Containers, c)
				if rng.IntN(2) == 0 {
					app.Routes = append(app.Routes, model.Route{Name: c.Name, Host: name() + ".example.com", Paths: []model.RoutePath{{Path: "/", Container: c.Name}}})
				} else {
					app.Routes = append(app.Routes, model.Route{Name: c.Name, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: c.Name}}})
				}
			}
		}
		space, own, err := k3s.Objects(app)
		if err != nil {
			continue
		}
		checked++
		if space == nil || space.GetName() != "acme-main-"+app.Name {
			t.Fatalf("seed %d: namespace = %v, want acme-main-%s", seed, space, app.Name)
		}
		seen := map[string]bool{"ConfigMap/" + k3s.RecordOf(app.Name): true}
		for _, o := range own {
			key := o.GetKind() + "/" + o.GetName()
			if seen[key] {
				t.Fatalf("seed %d: duplicate object %s in app %+v", seed, key, app)
			}
			seen[key] = true
			if o.GetKind() == "Ingress" {
				tlsEntries, _, _ := unstructured.NestedSlice(o.Object, "spec", "tls")
				for _, entry := range tlsEntries {
					sec := "Secret/" + entry.(map[string]any)["secretName"].(string)
					if seen[sec] {
						t.Fatalf("seed %d: TLS secret %s collides in app %+v", seed, sec, app)
					}
					seen[sec] = true
				}
			}
		}
	}
	if checked < 300 {
		t.Errorf("%d apps checked: too few to say anything", checked)
	}
}

func TestObjectsComposeCommandsAndUserInheritance(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{
			{
				Name:        "inherit",
				Image:       "example.test/api:1",
				Replicas:    1,
				Entrypoint:  []string{"/bin/api"},
				Command:     []string{"", "--serve"},
				User:        &model.User{ID: 1000, Group: new(int64(1001))},
				PreStart:    &model.Command{Command: []string{"--migrate"}},
				Healthcheck: &model.Healthcheck{Command: []string{"/bin/check", "--ok"}},
			},
			{
				Name:       "override-root",
				Image:      "example.test/api:1",
				Replicas:   1,
				Entrypoint: []string{"/bin/api"},
				User:       &model.User{ID: 1000, Group: new(int64(1001))},
				PreStart:   &model.Command{Entrypoint: []string{"bin/migrate"}, Command: []string{"--timeout", "30s"}, User: &model.User{ID: 0}},
			},
			{
				Name:     "prestart-only-user",
				Image:    "example.test/api:1",
				Replicas: 1,
				PreStart: &model.Command{Entrypoint: []string{"bin/init"}, User: &model.User{ID: 33}},
			},
		},
	}
	_, own, err := k3s.Objects(app)
	if err != nil {
		t.Fatalf("Objects: %v", err)
	}
	byName := map[string]*unstructured.Unstructured{}
	for _, o := range own {
		if o.GetKind() == "Deployment" {
			byName[o.GetName()] = o
		}
	}
	podSpec := func(name string) (main, init map[string]any) {
		t.Helper()
		o := byName[name]
		if o == nil {
			t.Fatalf("missing Deployment %s", name)
		}
		cs, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
		is, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "initContainers")
		return cs[0].(map[string]any), is[0].(map[string]any)
	}

	main, init := podSpec("inherit")
	if cmd, _, _ := unstructured.NestedStringSlice(main, "command"); !slices.Equal(cmd, []string{"/bin/api"}) {
		t.Errorf("inherit main.command = %v, want [/bin/api]", cmd)
	}
	if args, _, _ := unstructured.NestedStringSlice(main, "args"); !slices.Equal(args, []string{"", "--serve"}) {
		t.Errorf("inherit main.args = %v, want [\"\" --serve]", args)
	}
	if sc, _, _ := unstructured.NestedMap(main, "securityContext"); sc["runAsUser"] != int64(1000) || sc["runAsGroup"] != int64(1001) {
		t.Errorf("inherit main.securityContext = %#v, want 1000:1001", sc)
	}
	if hc, _, _ := unstructured.NestedStringSlice(main, "readinessProbe", "exec", "command"); !slices.Equal(hc, []string{"/bin/check", "--ok"}) {
		t.Errorf("inherit healthcheck exec command = %v, want [/bin/check --ok]", hc)
	}
	if _, hasCmd := init["command"]; hasCmd {
		t.Errorf("inherit initContainer must not inherit container entrypoint, got command=%v", init["command"])
	}
	if args, _, _ := unstructured.NestedStringSlice(init, "args"); !slices.Equal(args, []string{"--migrate"}) {
		t.Errorf("inherit init.args = %v, want [--migrate]", args)
	}
	if sc, _, _ := unstructured.NestedMap(init, "securityContext"); sc["runAsUser"] != int64(1000) || sc["runAsGroup"] != int64(1001) {
		t.Errorf("inherit init.securityContext = %#v, want inherited 1000:1001", sc)
	}

	main, init = podSpec("override-root")
	if _, hasArgs := main["args"]; hasArgs {
		t.Errorf("override-root main.args = %v, want absent", main["args"])
	}
	if cmd, _, _ := unstructured.NestedStringSlice(init, "command"); !slices.Equal(cmd, []string{"bin/migrate"}) {
		t.Errorf("override-root init.command = %v, want [bin/migrate]", cmd)
	}
	if args, _, _ := unstructured.NestedStringSlice(init, "args"); !slices.Equal(args, []string{"--timeout", "30s"}) {
		t.Errorf("override-root init.args = %v, want [--timeout 30s]", args)
	}
	if sc, _, _ := unstructured.NestedMap(init, "securityContext"); sc["runAsUser"] != int64(0) || sc["runAsGroup"] != nil {
		t.Errorf("override-root init.securityContext = %#v, want runAsUser=0 without runAsGroup", sc)
	}

	main, init = podSpec("prestart-only-user")
	if _, hasSC := main["securityContext"]; hasSC {
		t.Errorf("prestart-only-user main.securityContext = %#v, want absent", main["securityContext"])
	}
	if sc, _, _ := unstructured.NestedMap(init, "securityContext"); sc["runAsUser"] != int64(33) || sc["runAsGroup"] != nil {
		t.Errorf("prestart-only-user init.securityContext = %#v, want runAsUser=33", sc)
	}
}
