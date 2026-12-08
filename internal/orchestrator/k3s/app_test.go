package k3s_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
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

func files(t *testing.T, root string, content map[string]string) string {
	t.Helper()
	for name, data := range content {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func webChart(t *testing.T) string {
	return files(t, filepath.Join(t.TempDir(), "web-chart"), map[string]string{
		"Chart.yaml":            "apiVersion: v2\nname: web\nversion: 0.1.0\n",
		"templates/deploy.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n",
		".helmignore":           "*.md\n",
		"README.md":             "x",
	})
}

func TestTheObjectsOfAnAppAreTheGoldenOnes(t *testing.T) {
	manifests := files(t, t.TempDir(), map[string]string{
		"b/deploy.yaml": "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: web}\nspec:\n  selector: {matchLabels: {app: web}}\n  template:\n    metadata: {labels: {app: web}}\n    spec: {containers: [{name: web, image: \"${image:web}\"}, {name: jobs, image: \"${image:jobs}\"}]}\n",
		"a.yml":         "---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: config, labels: {tier: web}}\ndata:\n  date: 2024-01-02\n  octal: 0755\n  word: on\n---\n---\n{\"apiVersion\": \"v1\", \"kind\": \"Secret\", \"metadata\": {\"name\": \"s\", \"labels\": null}}\n",
		"notes.txt":     "not a manifest",
	})
	chart := webChart(t)
	for name, app := range map[string]model.App{
		"containers": {
			Name: "shop",
			Containers: []model.Container{
				{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1, Env: map[string]model.Value{"MAXMEMORY": {Value: "64mb"}}},
				{Name: "jobs", Image: "moostack.local/shop/jobs@sha256:1111", Command: []string{"bin/jobs", "--queue", "mail"}, Replicas: 3},
				{Name: "web", Image: "moostack.local/shop/jobs@sha256:1111", Port: 8080, Host: "shop.example.com", Replicas: 2, Env: map[string]model.Value{
					"KEY": {Secret: "API_KEY"}, "GREETING": {Secret: "GREETING"}, "LEVEL": {Value: "info"}, "EMPTY": {},
				}},
			},
			Secrets: map[string]string{"GREETING": "hi", "API_KEY": "s3cr3t: \"x\"\n"},
		},
		"volumes": {
			Name:    "drupal",
			Secrets: map[string]string{"DB_PASSWORD": "p"},
			Containers: []model.Container{
				{
					Name: "db", Image: "mariadb:11.4", Port: 3306, Replicas: 1,
					Env:         map[string]model.Value{"MARIADB_PASSWORD": {Secret: "DB_PASSWORD"}},
					Volumes:     []model.Volume{{Name: "data", Path: "/var/lib/mysql"}},
					Healthcheck: &model.Healthcheck{Command: []string{"healthcheck.sh", "--connect"}},
				},
				{
					Name: "web", Image: "moostack.local/drupal/web@sha256:5555", Port: 80, Host: "drupal.example.com", Replicas: 1, Rolling: true, StopDelay: 5,
					Env:         map[string]model.Value{"DB_PASSWORD": {Secret: "DB_PASSWORD"}, "DRUPAL_HOST": {Value: "drupal.example.com"}},
					Volumes:     []model.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}, {Name: "private", Path: "/opt/drupal/private"}},
					Healthcheck: &model.Healthcheck{Path: "/user/login"},
					PreStart:    &model.Command{Command: []string{"drupal-install"}, User: &model.User{ID: 33, Group: new(int64(33))}},
					Cron: []model.Cron{
						{Name: "drupal", Schedule: "*/5 * * * *", Command: model.Command{Command: []string{"drush", "cron"}, User: &model.User{ID: 33}}},
						{Name: "report", Schedule: "0 3 * * 1", Command: model.Command{Command: []string{"drush", "report"}}},
					},
				},
				{Name: "probe", Image: "example.test/probe:1", Port: 8080, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}, PreStart: &model.Command{Command: []string{"warm"}}},
			},
		},
		"plain":          {Name: "plain", Containers: []model.Container{{Name: "worker", Image: "example.test/worker:1", Replicas: 1}}},
		"manifests":      {Name: "web", Manifests: manifests, Images: map[string]string{"web": "moostack.local/web@sha256:2222", "jobs": "moostack.local/web/jobs@sha256:4444"}, Secrets: map[string]string{"TOKEN": "t"}},
		"chart":          {Name: "web", Chart: chart, Images: map[string]string{"web": "moostack.local/web@sha256:3333", "jobs": "moostack.local/web/jobs@sha256:4444"}},
		"chart-no-image": {Name: "web", Chart: chart},
		"default-host": {
			Name:   "shop",
			Domain: "c1.example.com",
			Containers: []model.Container{
				{Name: "api", Image: "example.test/api:1", Port: 8080, DefaultHost: true, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
				{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1},
				{Name: "web", Image: "example.test/web:1", Port: 8080, Host: "shop.example.com", DefaultHost: true, Replicas: 1},
			},
		},
		"default-host-no-domain": {
			Name: "shop",
			Containers: []model.Container{
				{Name: "api", Image: "example.test/api:1", Port: 8080, DefaultHost: true, Replicas: 1, Healthcheck: &model.Healthcheck{Path: "/up"}},
				{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1},
				{Name: "web", Image: "example.test/web:1", Port: 8080, Host: "shop.example.com", DefaultHost: true, Replicas: 1},
			},
		},
	} {
		app.Project, app.Environment = "acme", "prod"
		cluster, own, err := k3s.Objects(app)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for file, got := range map[string]string{name + ".cluster.golden.yaml": cluster, name + ".app.golden.yaml": own} {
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

func TestCheckRefusesWhatTheClusterCantRun(t *testing.T) {
	web := []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Host: "web.example.com", Replicas: 1}}
	chart := webChart(t)
	noManifests := files(t, t.TempDir(), map[string]string{"notes.txt": "x"})
	noObjects := files(t, t.TempDir(), map[string]string{"a.yaml": "---\n---\n"})
	noMetadata := files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\n"})
	notYAML := files(t, t.TempDir(), map[string]string{"a.yaml": "a: [\n"})
	withImage := files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: Pod\nmetadata: {name: p}\nimage: ${image:web}\n"})
	looping := files(t, filepath.Join(t.TempDir(), "web"), map[string]string{"Chart.yaml": "apiVersion: v2\nname: web\nversion: 0.1.0\n", "templates/a.yaml": ""})
	if err := os.Symlink("..", filepath.Join(looping, "templates", "up")); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("a", 63)
	for name, c := range map[string]struct {
		app  model.App
		want string
	}{
		"an app of containers":                         {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web}, ""},
		"no name":                                      {model.App{Project: "acme", Environment: "main", Containers: web}, "the app has no name"},
		"no project":                                   {model.App{Environment: "main", Name: "shop", Containers: web}, "the app has no project"},
		"no environment":                               {model.App{Project: "acme", Name: "shop", Containers: web}, "the app has no environment"},
		"a project with a capital":                     {model.App{Project: "Acme", Environment: "main", Name: "shop", Containers: web}, `project: "Acme": a lowercase RFC 1123 label`},
		"an environment with a dot":                    {model.App{Project: "acme", Environment: "eu.prod", Name: "shop", Containers: web}, `environment: "eu.prod": must not contain dots`},
		"a namespace's name of 62 characters":          {model.App{Project: long[:31], Environment: long[:30], Name: "shop", Containers: web}, ""},
		"a container's object's name of 45 characters": {model.App{Project: "acme", Environment: "main", Name: long[:41], Containers: web}, ""},
		"a chart's name of 43 characters":              {model.App{Project: "p", Environment: "e", Name: long[:39], Chart: chart}, ""},
		"a CronJob's name of 45 characters":            {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: long[:29], Image: "i", Cron: []model.Cron{{Name: long[:10], Schedule: "0 3 * * *"}}}}}, ""},
		"a namespace's name of 63 characters":          {model.App{Project: long[:31], Environment: long[:31], Name: "shop", Containers: web}, ""},
		"a namespace's name of 64 characters":          {model.App{Project: long[:32], Environment: long[:31], Name: "shop", Containers: web}, "project and environment: " + long[:32] + "-" + long[:31] + ", their namespace's name, is longer than 63 characters; shorten the project's name or the environment's"},
		"a container's object's name of 47 characters, with a scheduled command": {model.App{Project: "acme", Environment: "main", Name: long[:20], Containers: []model.Container{{Name: long[:26], Image: "i", Cron: []model.Cron{{Name: "a", Schedule: "0 3 * * *"}}}}}, "containers: " + long[:26] + ": " + long[:20] + "-" + long[:26] + " is longer than 46 characters; shorten the app's name or the container's"},
		"a container's object's name of 46 characters":                           {model.App{Project: "acme", Environment: "main", Name: long[:42], Containers: web}, ""},
		"a container's object's name of 47 characters":                           {model.App{Project: "acme", Environment: "main", Name: long[:43], Containers: web}, "containers: web: " + long[:43] + "-web is longer than 46 characters; shorten the app's name or the container's"},
		"a container's object's name of 64 characters":                           {model.App{Project: "acme", Environment: "main", Name: long[:20], Containers: []model.Container{{Name: long[:43], Image: "i"}}}, "containers: " + long[:43] + ": " + long[:20] + "-" + long[:43] + " is longer than 46 characters; shorten the app's name or the container's"},
		"a name of 64 characters":                                                {model.App{Project: "acme", Environment: "main", Name: long + "a", Containers: web}, `name: "` + long + `a": must be no more than 63 characters`},
		"a name with a capital":                                                  {model.App{Project: "acme", Environment: "main", Name: "Shop", Containers: web}, `name: "Shop": a lowercase RFC 1123 label`},
		"a name that starts with a digit":                                        {model.App{Project: "acme", Environment: "main", Name: "1shop", Containers: web}, `containers: web: "1shop-web", its name on the cluster: a DNS-1035 label`},
		"a name that starts with a digit, with a chart":                          {model.App{Project: "acme", Environment: "main", Name: "1shop", Chart: chart}, ""},
		"the namespace cert-manager":                                             {model.App{Project: "cert", Environment: "manager", Name: "shop", Containers: web}, `project and environment: "cert-manager" is a namespace of the cluster's own`},
		"the namespace kube-system":                                              {model.App{Project: "kube", Environment: "system", Name: "shop", Containers: web}, `project and environment: "kube-system" is a namespace of the cluster's own`},
		"a namespace that starts with kube-":                                     {model.App{Project: "kube", Environment: "web", Name: "shop", Containers: web}, `project and environment: "kube-web" is a namespace of the cluster's own`},
		"a namespace of 64 characters that starts with kube-":                    {model.App{Project: "kube", Environment: long[:59], Name: "shop", Containers: web}, `project and environment: "kube-` + long[:59] + `" is a namespace of the cluster's own`},
		"a container's name with a capital that joins to 47 characters":          {model.App{Project: "acme", Environment: "main", Name: long[:20], Containers: []model.Container{{Name: "Web" + long[:23], Image: "i"}}}, `containers: "Web` + long[:23] + `": a DNS-1035 label`},
		"a container without a name beside an app's name of 46 characters":       {model.App{Project: "acme", Environment: "main", Name: long[:46], Containers: []model.Container{{Image: "i"}}}, `containers: "": `},
		"an app named as a namespace of the cluster's own":                       {model.App{Project: "acme", Environment: "main", Name: "kube-system", Containers: web}, ""},
		"a namespace that starts with kube":                                      {model.App{Project: "kubernetes", Environment: "main", Name: "shop", Containers: web}, ""},
		"a chart's name of 44 characters":                                        {model.App{Project: "p", Environment: "e", Name: long[:40], Chart: chart}, ""},
		"a chart's name of 45 characters":                                        {model.App{Project: "p", Environment: "e", Name: long[:41], Chart: chart}, "chart: its name on the cluster, p-e-" + long[:41] + ", is longer than 44 characters; shorten the project's name, the environment's or the app's"},
		"a name too long for a chart, without one":                               {model.App{Project: "p", Environment: "e", Name: long[:42], Containers: web}, ""},
		"a container's name with a capital":                                      {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "Web", Image: "i"}}}, `containers: "Web": a DNS-1035 label`},
		"a container's name that starts a digit":                                 {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "1web", Image: "i"}}}, `containers: "1web": a DNS-1035 label`},
		"a default host without a port": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", DefaultHost: true}}},
			"containers: web: default_host: the container has no port",
		},
		"a default host's label of 64 characters, which the port refuses too": {
			model.App{Project: "acme", Environment: "main", Name: long[:60], Containers: []model.Container{{Name: "web", Image: "i", Port: 80, DefaultHost: true}}},
			"containers: web: " + long[:60] + "-web is longer than 46 characters; shorten the app's name or the container's",
		},
		"a default host of 253 characters": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: domainOf(253 - len("shop-web.")), Containers: []model.Container{{Name: "web", Image: "i", Port: 80, DefaultHost: true}}}, "",
		},
		"a default host of 254 characters": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: domainOf(254 - len("shop-web.")), Containers: []model.Container{{Name: "web", Image: "i", Port: 80, DefaultHost: true}}},
			"containers: web: default_host: shop-web under the cluster domain is longer than 253 characters; shorten the app's name or the container's",
		},
		"a domain of 254 characters that no container asks for a host under": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: domainOf(254), Containers: []model.Container{{Name: "web", Image: "i", Port: 80}}}, "",
		},
		"a default host that is the host of a container of the app": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.com", Containers: []model.Container{
				{Name: "api", Image: "i", Port: 80, Host: "shop-web.c1.example.com"},
				{Name: "web", Image: "i", Port: 80, DefaultHost: true},
			}},
			"containers: web: default_host: shop-web.c1.example.com is api's host already",
		},
		"a default host that is the container's own host": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.com", Containers: []model.Container{{Name: "web", Image: "i", Port: 80, Host: "shop-web.c1.example.com", DefaultHost: true}}},
			"containers: web: default_host: shop-web.c1.example.com is web's host already",
		},
		"a host that would be a default host under another domain": {
			model.App{Project: "acme", Environment: "main", Name: "shop", Domain: "c2.example.com", Containers: []model.Container{
				{Name: "api", Image: "i", Port: 80, Host: "shop-web.c1.example.com"},
				{Name: "web", Image: "i", Port: 80, DefaultHost: true},
			}}, "",
		},
		"nothing to run":                                                        {model.App{Project: "acme", Environment: "main", Name: "shop"}, "the app has no containers, manifests or chart"},
		"a directory without manifests":                                         {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: noManifests}, noManifests + " has no manifests, files ending in .yaml, .yml or .json"},
		"manifests without objects":                                             {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: noObjects}, noObjects + " has no objects"},
		"an object without metadata":                                            {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: noMetadata}, filepath.Join(noMetadata, "a.yaml") + ": an object has no metadata"},
		"manifests that aren't YAML":                                            {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: notYAML}, filepath.Join(notYAML, "a.yaml") + ": yaml: "},
		"manifests that aren't there":                                           {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: filepath.Join(noObjects, "absent")}, "no such file or directory"},
		"the image named without a build":                                       {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: withImage}, filepath.Join(withImage, "a.yaml") + " names ${image:web}, but the app builds no web"},
		"an image named that another name is built under":                       {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: withImage, Images: map[string]string{"api": "example.test/shop"}}, filepath.Join(withImage, "a.yaml") + " names ${image:web}, but the app builds no web"},
		"an environment variable with an equals sign":                           {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Env: map[string]model.Value{"A=B": {Value: "1"}}}}}, `containers: web: env: "A=B": `},
		"a secret the app doesn't have":                                         {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Env: map[string]model.Value{"A": {Secret: "B"}}}}, Secrets: map[string]string{"C": "1"}}, `containers: web: env: A: the app has no secret "B"`},
		"a secret of escapes the app doesn't have":                              {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Env: map[string]model.Value{"A": {Secret: "\x1b[31mB\nC"}}}}}, `containers: web: env: A: the app has no secret "\x1b[31mB\nC"`},
		"a volume's name with a capital":                                        {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Volumes: []model.Volume{{Name: "Data", Path: "/d"}}}}}, `containers: web: volumes: "Data": `},
		"two volumes of one claim":                                              {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "a", Image: "i", Volumes: []model.Volume{{Name: "b-c", Path: "/d"}}}, {Name: "a-b", Image: "i", Volumes: []model.Volume{{Name: "c", Path: "/d"}}}}}, "containers: a-b: volumes: c: another volume is shop-a-b-c on the cluster too; rename one"},
		"a scheduled command's name with a capital":                             {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Cron: []model.Cron{{Name: "Nightly", Schedule: "0 3 * * *"}}}}}, `containers: web: cron: "Nightly": `},
		"two scheduled commands of one CronJob":                                 {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "a", Image: "i", Cron: []model.Cron{{Name: "b-c", Schedule: "0 3 * * *"}}}, {Name: "a-b", Image: "i", Cron: []model.Cron{{Name: "c", Schedule: "0 3 * * *"}}}}}, "containers: a-b: cron: c: another scheduled command is shop-a-b-c on the cluster too; rename one"},
		"a CronJob's name of 46 characters":                                     {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: long[:29], Image: "i", Cron: []model.Cron{{Name: long[:11], Schedule: "0 3 * * *"}}}}}, ""},
		"a CronJob's name of 47 characters":                                     {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: long[:29], Image: "i", Cron: []model.Cron{{Name: long[:12], Schedule: "0 3 * * *"}}}}}, "containers: " + long[:29] + ": cron: " + long[:12] + ": shop-" + long[:29] + "-" + long[:12] + " is longer than 46 characters; shorten a name"},
		"a container named as its command before the start":                     {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "pre-start", Image: "i", PreStart: &model.Command{Command: []string{"a"}}}}}, "containers: pre-start: its command before the start is named so on the cluster; name the container otherwise"},
		"a container named pre-start without such a command":                    {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "pre-start", Image: "i"}}}, ""},
		"a secret the app has":                                                  {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i", Env: map[string]model.Value{"A": {Secret: "B"}}}}, Secrets: map[string]string{"B": ""}}, ""},
		"the image named with a build":                                          {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: withImage, Images: map[string]string{"web": "example.test/shop"}}, ""},
		"a chart that isn't there":                                              {model.App{Project: "acme", Environment: "main", Name: "shop", Chart: filepath.Join(noObjects, "absent")}, "no such file or directory"},
		"a chart that links back to itself":                                     {model.App{Project: "acme", Environment: "main", Name: "shop", Chart: looping}, "links back to"},
		"an object in another namespace":                                        {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: other}\n"})}, "an object is in namespace other, not the app's, acme-main"},
		"an object in the app's namespace":                                      {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, namespace: acme-main}\n"})}, ""},
		"an object without a kind":                                              {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nmetadata: {name: c}\n"})}, "an object has no kind"},
		"an object without an apiVersion":                                       {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "kind: ConfigMap\nmetadata: {name: c}\n"})}, "an object has no apiVersion"},
		"an object without a name":                                              {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {}\n"})}, "an object has no name"},
		"a ConfigMap named as the record":                                       {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: shop.objects}\n"})}, "the ConfigMap shop.objects is the record of the app's objects; name it otherwise"},
		"a Secret named as the record":                                          {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: Secret\nmetadata: {name: shop.objects}\n"})}, ""},
		"an object named with a slash":                                          {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: \"a/b\"}\n"})}, `an object's name is "a/b", which no object can have`},
		"an object named with a space":                                          {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: \"my config\"}\n"})}, ""},
		"an object named with a line break":                                     {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: \"my\\nconfig\"}\n"})}, `an object's name is "my\nconfig", which no object can have`},
		"an object named with a percent sign":                                   {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: \"a%b\"}\n"})}, `an object's name is "a%b", which no object can have`},
		"an object named with two dots":                                         {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: \"..\"}\n"})}, `an object's name is "..", which no object can have`},
		"a Secret named as the one of the app's secrets":                        {model.App{Project: "acme", Environment: "main", Name: "shop", Secrets: map[string]string{"A": "1"}, Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: Secret\nmetadata: {name: shop.secrets}\n"})}, "the Secret shop.secrets is the one of the app's secrets; name it otherwise"},
		"a Secret named as the one of the app's would be, which has no secrets": {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: Secret\nmetadata: {name: shop.secrets}\n"})}, ""},
		"two containers of one name":                                            {model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "i"}, {Name: "api", Image: "i"}, {Name: "web", Image: "j"}}}, "containers: web is the name of two containers"},
		"the app's label given twice":                                           {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, labels: {moostack.dev/app: a, moostack.dev/app: b}}\n"})}, "an object has moostack.dev/app twice"},
		"a kind that is a number":                                               {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: 5\nmetadata: {name: c}\n"})}, "an object has no kind or no apiVersion"},
		"a kind in lower case":                                                  {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: configmap\nmetadata: {name: c}\n"})}, "an object's kind is configmap, which is no kind of one object"},
		"a list":                                                                {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMapList\nmetadata: {name: c}\n"})}, "an object's kind is ConfigMapList, which is no kind of one object"},
		"a label that is a number":                                              {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, labels: {tier: 1}}\n"})}, "configmap/c has a label that isn't a string; quote its value"},
		"manifests of an app named on":                                          {model.App{Project: "acme", Environment: "main", Name: "on", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named no":                                          {model.App{Project: "acme", Environment: "main", Name: "no", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named yes":                                         {model.App{Project: "acme", Environment: "main", Name: "yes", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named off":                                         {model.App{Project: "acme", Environment: "main", Name: "off", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named y":                                           {model.App{Project: "acme", Environment: "main", Name: "y", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named n":                                           {model.App{Project: "acme", Environment: "main", Name: "n", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named true":                                        {model.App{Project: "acme", Environment: "main", Name: "true", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"manifests of an app named null":                                        {model.App{Project: "acme", Environment: "main", Name: "null", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n"})}, ""},
		"an object that is a sequence":                                          {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "- apiVersion: v1\n"})}, "an object isn't a mapping"},
		"metadata given twice":                                                  {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\nmetadata: {name: d}\n"})}, "an object has metadata twice"},
		"a label given twice":                                                   {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, labels: {a: b}, labels: {c: d}}\n"})}, "an object has labels twice"},
		"an object whose name is a sequence":                                    {model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: files(t, t.TempDir(), map[string]string{"a.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: [c]}\n"})}, "an object has no name"},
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

func packed(t *testing.T, cluster string) []string {
	t.Helper()
	for _, o := range decode(t, cluster) {
		if o.GetKind() != "HelmChart" {
			continue
		}
		content, _, _ := unstructured.NestedString(o.Object, "spec", "chartContent")
		data, err := base64.StdEncoding.DecodeString(content)
		if err != nil {
			t.Fatal(err)
		}
		gz, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for tr := tar.NewReader(gz); ; {
			h, err := tr.Next()
			if errors.Is(err, io.EOF) {
				slices.Sort(names)
				return names
			}
			if err != nil {
				t.Fatal(err)
			}
			names = append(names, h.Name)
		}
	}
	t.Fatalf("no HelmChart in:\n%s", cluster)
	return nil
}

func TestAChartIsPackedWithWhatItLinksToAndWithoutWhatItsHelmignoreNames(t *testing.T) {
	shared := filepath.Join(files(t, t.TempDir(), map[string]string{"shared.yaml": "apiVersion: v1\nkind: ConfigMap\n"}), "shared.yaml")
	linked := files(t, t.TempDir(), map[string]string{"extra.yaml": "x"})
	dir := files(t, filepath.Join(t.TempDir(), "web"), map[string]string{
		"Chart.yaml":            "apiVersion: v2\nname: web\nversion: 0.1.0\n",
		".helmignore":           "# README.md is a comment\n*.md\nsecrets/\ntemplates/skip.yaml\n\n  drafts  \n",
		"README.md":             "x",
		"secrets/key":           "x",
		"templates/a.yaml":      "apiVersion: v1\nkind: ConfigMap\n",
		"templates/notes.md":    "x",
		"templates/skip.yaml":   "x",
		"templates/secrets":     "a file, which secrets/ doesn't name",
		"drafts/a.yaml":         "x",
		".git/HEAD":             "ref",
		"templates/.git/HEAD":   "ref",
		"charts/sub/README.md":  "x",
		"charts/sub/Chart.yaml": "apiVersion: v2\nname: sub\nversion: 0.1.0\n",
	})
	if err := os.Symlink(shared, filepath.Join(dir, "templates", "shared.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(linked, filepath.Join(dir, "templates", "more")); err != nil {
		t.Fatal(err)
	}
	cluster, _, err := k3s.Objects(model.App{Project: "acme", Environment: "main", Name: "web", Chart: dir})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"web/.helmignore", "web/Chart.yaml", "web/charts/sub/Chart.yaml", "web/templates/a.yaml", "web/templates/more/extra.yaml", "web/templates/secrets", "web/templates/shared.yaml"}
	if got := packed(t, cluster); !slices.Equal(got, want) {
		t.Errorf("the chart is packed with\n%q, want\n%q", got, want)
	}
}

func TestAnObjectOfManifestsCarriesTheAppsLabelWhateverItSaysItself(t *testing.T) {
	dir := files(t, t.TempDir(), map[string]string{
		"a.json":        `{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "j", "labels": {"moostack.dev/app": "other", "tier": "web"}}}`,
		"b.yaml":        "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: s, labels: web}\n---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: l, labels: [a]}\n",
		"c.yaml/d.yml":  "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: d}\n",
		"e.txt":         "not: a manifest",
		"f.yaml.backup": "not: a manifest",
	})
	_, own, err := k3s.Objects(model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: dir})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, o := range decode(t, own) {
		got = append(got, fmt.Sprintf("%s %v", o.GetName(), o.GetLabels()))
	}
	want := []string{"j map[moostack.dev/app:shop tier:web]", "s map[moostack.dev/app:shop]", "l map[moostack.dev/app:shop]", "d map[moostack.dev/app:shop]"}
	if !slices.Equal(got, want) {
		t.Errorf("the objects and their labels are\n%q, want\n%q", got, want)
	}
}

func TestAnEventsTimeIsTheLatestOfItsLastItsOwnAndItsSeries(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	ns := unique("names")
	createNamespace(t, ns)
	chart := webChart(t)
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
		app := model.App{Project: valid(20), Environment: valid(20), Name: name(24)}
		if rng.IntN(2) == 0 {
			app.Name = valid(20)
		}
		if rng.IntN(3) > 0 {
			app.Domain = "c1.example.com"
		}
		if rng.IntN(3) == 0 {
			app.Chart = chart
			if rng.IntN(2) == 0 {
				app.Name = filling(len("helm-install-"+app.Project+"-"+app.Environment+"-"), 57)
			}
		} else {
			if rng.IntN(2) == 0 {
				app.Environment = filling(len(app.Project+"-"), 63)
			}
			if rng.IntN(2) == 0 {
				app.Secrets = map[string]string{"A": "1"}
			}
			for range 1 + rng.IntN(2) {
				c := model.Container{Name: name(24), Image: "example.test/i:1", Replicas: 1}
				if rng.IntN(3) == 0 {
					c.Name = filling(len(app.Name+"-"), 46)
				}
				if rng.IntN(3) > 0 {
					c.Port = 8080
					if rng.IntN(2) == 0 {
						c.Host = "a.example.com"
					}
					c.DefaultHost = rng.IntN(2) == 0
				}
				if rng.IntN(3) == 0 {
					c.Volumes = []model.Volume{{Name: name(12), Path: "/d"}}
				}
				if rng.IntN(3) == 0 {
					c.Cron = []model.Cron{{Name: name(12), Schedule: "0 3 * * *", Command: model.Command{Command: []string{"a"}}}}
					if rng.IntN(2) == 0 {
						c.Name = valid(8)
						c.Cron[0].Name = filling(len(app.Name+"-"+c.Name+"-"), 46)
					}
				}
				if !containsName(app.Containers, c.Name) {
					app.Containers = append(app.Containers, c)
				}
			}
		}
		cluster, own, err := k3s.Objects(app)
		if err != nil {
			continue
		}
		accepted++
		objs := append(decode(t, cluster), decode(t, own)...)
		job := func(name, namespace string) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "batch/v1", "kind": "Job",
				"metadata": map[string]any{"name": name, "namespace": namespace},
				"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
					"restartPolicy": "Never", "containers": []any{map[string]any{"name": "c", "image": "example.test/i"}},
				}}},
			}}
		}
		if len(app.Project+"-"+app.Environment) == 63 {
			atLimit["Namespace"]++
		}
		podsOf := map[string]string{}
		if app.Chart != "" {
			podsOf["helm-install-"+app.Project+"-"+app.Environment+"-"+app.Name] = "HelmChart"
		}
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
		if app.Chart != "" {
			objs = append(objs, job("helm-install-"+app.Project+"-"+app.Environment+"-"+app.Name, "kube-system"))
		}
		for _, o := range slices.Clone(objs) {
			tls, _, _ := unstructured.NestedSlice(o.Object, "spec", "tls")
			if o.GetKind() != "Ingress" || len(tls) != 1 {
				continue
			}
			objs = append(objs, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata": map[string]any{"name": tls[0].(map[string]any)["secretName"], "namespace": app.Project + "-" + app.Environment},
			}})
		}
		for _, o := range objs {
			if o.GetNamespace() == app.Project+"-"+app.Environment {
				o.SetNamespace(ns)
			}
			resource := map[string]schema.GroupVersionResource{
				"Namespace":             {Version: "v1", Resource: "namespaces"},
				"Secret":                {Version: "v1", Resource: "secrets"},
				"Service":               {Version: "v1", Resource: "services"},
				"Deployment":            {Group: "apps", Version: "v1", Resource: "deployments"},
				"Ingress":               {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"},
				"HelmChart":             {Group: "helm.cattle.io", Version: "v1", Resource: "helmcharts"},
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
	if accepted < 30 || atLimit["Deployment"] < 5 || atLimit["CronJob"] < 5 || atLimit["HelmChart"] < 5 || atLimit["Namespace"] < 5 {
		t.Errorf("Check accepted %d of the 1000 apps generated, with a name at its limit by kind %v, too few to say anything", accepted, atLimit)
	}
}

func FuzzTheNamesOfAnApp(f *testing.F) {
	long := strings.Repeat("a", 63)
	f.Add("acme", "main", "shop", "web", "data", "nightly", false)
	f.Add("acme", "main", "shop", "web", "", "", true)
	f.Add("kube", "system", "shop", "web", "", "", false)
	f.Add("cert", "manager", "shop", "web", "", "", true)
	f.Add("kube", "web", "shop", "web", "", "", false)
	f.Add(long[:31], long[:31], long[:42], "web", long, long[:3], false)
	f.Add(long[:31], long[:32], "shop", "web", "", "", false)
	f.Add("acme", "main", long[:43], "web", "", "", false)
	f.Add("p", "e", long[:40], "", "", "", true)
	f.Add("p", "e", long[:41], "", "", "", true)
	f.Add("acme", "main", "shop", long[:29], "", long[:11], false)
	f.Add("acme", "main", "shop", long[:29], "", long[:12], false)
	f.Add("Acme", "eu.prod", "1shop", "pre-start", "Data", "a/b", false)
	f.Add("a\n", "\xff", "", "-", ".", "..", true)
	f.Add("acme", "main", long[:20], "\x1b[31m"+long[:26], "", "", false)
	f.Add("acme", "main", "shop", "web", "", "\x1b[31m"+long, false)
	f.Add("acme", "main", "shop", "\x1b[31m", "data", "nightly", false)
	f.Fuzz(func(t *testing.T, project, environment, name, container, volume, cron string, charted bool) {
		app := model.App{Project: project, Environment: environment, Name: name}
		if charted {
			app.Chart = files(t, filepath.Join(t.TempDir(), "web"), map[string]string{"Chart.yaml": "apiVersion: v2\nname: web\nversion: 0.1.0\n"})
		} else {
			c := model.Container{Name: container, Image: "example.test/i:1", Port: 80, Host: "a.example.com", Replicas: 1, PreStart: &model.Command{Command: []string{"a"}}}
			if volume != "" {
				c.Volumes = []model.Volume{{Name: volume, Path: "/d"}}
			}
			if cron != "" {
				c.Cron = []model.Cron{{Name: cron, Schedule: "0 3 * * *", Command: model.Command{Command: []string{"a"}}}}
			}
			app.Containers = []model.Container{c}
			app.Secrets = map[string]string{"A": "1"}
		}
		cluster, own, err := k3s.Objects(app)
		if err != nil {
			if strings.ContainsFunc(err.Error(), unicode.IsControl) {
				t.Fatalf("a refusal holds a control character: %q", err)
			}
			return
		}
		ns := project + "-" + environment
		if ns == "default" || ns == "cert-manager" || strings.HasPrefix(ns, "kube-") {
			t.Fatalf("an app is taken into %s, a namespace of the cluster's own", ns)
		}
		limits := map[string]int{"Namespace": 63, "Service": 63, "Deployment": 46, "CronJob": 46, "HelmChart": 44}
		for _, o := range append(decode(t, cluster), decode(t, own)...) {
			kind, object := o.GetKind(), o.GetName()
			problems := validation.IsDNS1123Subdomain(object)
			switch kind {
			case "Namespace":
				problems = validation.IsDNS1123Label(object)
			case "Service":
				problems = validation.IsDNS1035Label(object)
			}
			if limit, ok := limits[kind]; ok && len(object) > limit {
				problems = append(problems, fmt.Sprintf("longer than %d characters", limit))
			}
			if kind != "Namespace" && kind != "HelmChart" && o.GetNamespace() != ns {
				problems = append(problems, "in the namespace "+o.GetNamespace())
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

func decode(t *testing.T, manifests string) []*unstructured.Unstructured {
	t.Helper()
	var objs []*unstructured.Unstructured
	dec := yamlDecoder(manifests)
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				return objs
			}
			t.Fatalf("%v in:\n%s", err, manifests)
		}
		if len(doc) > 0 {
			objs = append(objs, &unstructured.Unstructured{Object: doc})
		}
	}
}

func yamlDecoder(manifests string) *yaml.YAMLOrJSONDecoder {
	return yaml.NewYAMLOrJSONDecoder(strings.NewReader(manifests), 4096)
}

func resourceKi(n int64) resource.Quantity {
	return *resource.NewQuantity(n*1024, resource.BinarySI)
}

func FuzzTheManifestsOfAnApp(f *testing.F) {
	for _, seed := range []string{
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n",
		"---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, labels: {tier: web}}\ndata:\n  date: 2024-01-02\n  octal: 0755\n---\n---\n{\"apiVersion\": \"v1\", \"kind\": \"Secret\", \"metadata\": {\"name\": \"s\", \"labels\": null}}\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x, <<: {namespace: kube-system, labels: {moostack.dev/app: other}}}\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: &m {name: c}\n---\napiVersion: v1\nkind: Secret\nmetadata: *m\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\nmetadata: {name: d}\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: \"a/b\"}\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: shop.objects}\n",
		"apiVersion: v1\nkind: Secret\nmetadata: {name: shop.secrets}\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, labels: {moostack.dev/app: a, moostack.dev/app: b}}\n",
		"apiVersion: v1\nkind: 5\nmetadata: {name: c}\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c, labels: {tier: 1}}\n",
		"- a\n", "a: [\n", "", "\xff\xfe", "apiVersion: v1\nkind: List\nitems: []\nmetadata: {name: l, labels: [a]}\n",
		"? [a]\n: b\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\n",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, manifest string) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(manifest), 0o644); err != nil {
			t.Fatal(err)
		}
		_, own, err := k3s.Objects(model.App{Project: "acme", Environment: "main", Name: "shop", Manifests: dir, Secrets: map[string]string{"A": "1"}})
		if err != nil {
			return
		}
		dec := yamlDecoder(own)
		objs := 0
		for {
			var doc map[string]any
			if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("the manifests were taken, and what is applied can't be read: %v\n%s", err, own)
			}
			if len(doc) == 0 {
				continue
			}
			objs++
			o := &unstructured.Unstructured{Object: doc}
			if objs == 1 {
				continue
			}
			if o.GetLabels()["moostack.dev/app"] != "shop" {
				t.Errorf("an object taken doesn't carry the app's label as it is applied: %v\n%s", o.GetLabels(), own)
			}
			name := o.GetName()
			if name == "" || strings.ContainsAny(name, "\n\r/%") || name == "." || name == ".." {
				t.Errorf("an object taken is named %q as it is applied\n%s", name, own)
			}
			if o.GetKind() == "ConfigMap" && name == k3s.RecordOf("shop") || o.GetKind() == "Secret" && name == k3s.SecretOf("shop") {
				t.Errorf("an object taken is the %s %s as it is applied\n%s", o.GetKind(), name, own)
			}
		}
		if objs < 2 {
			t.Errorf("manifests without an object were taken:\n%s", own)
		}
	})
}

func TestAContainersPodsChangeWithASecretItReadsAndWithNoOther(t *testing.T) {
	templates := func(secrets map[string]string) map[string]string {
		_, own, err := k3s.Objects(model.App{Project: "acme", Environment: "main", Name: "shop", Secrets: secrets, Containers: []model.Container{
			{Name: "db", Image: "i", Env: map[string]model.Value{"PASSWORD": {Secret: "DB"}}},
			{Name: "plain", Image: "i", Env: map[string]model.Value{"LEVEL": {Value: "info"}}},
			{Name: "web", Image: "i", Env: map[string]model.Value{"DB_PASSWORD": {Secret: "DB"}, "SALT": {Secret: "SALT"}}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, o := range decode(t, own) {
			if o.GetKind() == "Deployment" {
				template, _, _ := unstructured.NestedMap(o.Object, "spec", "template")
				out[strings.TrimPrefix(o.GetName(), "shop-")] = fmt.Sprint(template)
			}
		}
		return out
	}
	before := templates(map[string]string{"DB": "a", "SALT": "b", "UNREAD": "c"})
	for name, tc := range map[string]struct {
		secrets map[string]string
		changed []string
	}{
		"one that two read":  {map[string]string{"DB": "A", "SALT": "b", "UNREAD": "c"}, []string{"db", "web"}},
		"one that one reads": {map[string]string{"DB": "a", "SALT": "B", "UNREAD": "c"}, []string{"web"}},
		"one that none read": {map[string]string{"DB": "a", "SALT": "b", "UNREAD": "C"}, nil},
	} {
		var changed []string
		for container, template := range templates(tc.secrets) {
			if template != before[container] {
				changed = append(changed, container)
			}
		}
		slices.Sort(changed)
		if !slices.Equal(changed, tc.changed) {
			t.Errorf("a change of %s changed the pods of %q, want %q", name, changed, tc.changed)
		}
	}
}

func TestTwoAppsOfOneNamespaceShareNoNameButOfContainersWhoseNamesJoinAlike(t *testing.T) {
	t.Parallel()
	named := func(app model.App) map[string]bool {
		t.Helper()
		_, own, err := k3s.Objects(app)
		if err != nil {
			t.Fatalf("%+v: %v", app, err)
		}
		out := map[string]bool{"ConfigMap/" + k3s.RecordOf(app.Name): false}
		for _, o := range decode(t, own) {
			out[o.GetKind()+"/"+o.GetName()] = o.GetKind() != "Secret" || o.GetName() != k3s.SecretOf(app.Name)
		}
		return out
	}
	shared, checked := 0, 0
	for seed := range uint64(2000) {
		rng := rand.New(rand.NewPCG(seed, 16))
		plain := seed%2 == 0
		name := func() string {
			letters := "abc"
			var b strings.Builder
			for i := range 1 + rng.IntN(5) {
				if !plain && i > 0 && rng.IntN(3) == 0 && b.String()[b.Len()-1] != '-' {
					b.WriteByte('-')
					continue
				}
				b.WriteByte(letters[rng.IntN(len(letters))])
			}
			return strings.TrimRight(b.String(), "-")
		}
		app := func() model.App {
			a := model.App{Project: "acme", Environment: "main", Name: name(), Domain: "c1.example.com", Secrets: map[string]string{"A": "1"}}
			for range 1 + rng.IntN(3) {
				c := model.Container{Name: name(), Image: "example.test/i:1", Replicas: 1, Port: 80, Host: name() + ".example.com", DefaultHost: rng.IntN(2) == 0}
				if rng.IntN(2) == 0 {
					c.Volumes = []model.Volume{{Name: name(), Path: "/d"}}
				}
				if rng.IntN(2) == 0 {
					c.Cron = []model.Cron{{Name: name(), Schedule: "0 3 * * *", Command: model.Command{Command: []string{"a"}}}}
				}
				if !containsName(a.Containers, c.Name) {
					a.Containers = append(a.Containers, c)
				}
			}
			return a
		}
		one, other := app(), app()
		if seed%4 == 1 {
			x, y, z := name(), name(), name()
			one.Name, one.Containers[0].Name = x+"-"+y, z
			other.Name, other.Containers[0].Name = x, y+"-"+z
			one.Containers, other.Containers = one.Containers[:1], other.Containers[:1]
		}
		if one.Name == other.Name || k3s.Through(nil, k3s.Cluster{}).Check(one) != nil || k3s.Through(nil, k3s.Cluster{}).Check(other) != nil {
			continue
		}
		checked++
		theirs := named(other)
		for object, ofContainer := range named(one) {
			theirsOfContainer, both := theirs[object]
			if !both {
				continue
			}
			shared++
			if plain || !ofContainer || !theirsOfContainer {
				t.Fatalf("seed %d: the apps %s and %s of one namespace both have %s", seed, one.Name, other.Name, object)
			}
		}
	}
	if checked < 500 || shared == 0 {
		t.Errorf("%d pairs of apps checked, %d names shared: too few to say anything", checked, shared)
	}
}
