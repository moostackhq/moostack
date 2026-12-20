package cli

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/terminal"
)

var update = flag.Bool("update", false, "write the golden files")

func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join(goldenDir, name)
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("%s:\n got:\n%s\nwant:\n%s", name, got, want)
	}
}

var goldenDir = func() string {
	dir, err := filepath.Abs("testdata")
	if err != nil {
		panic(err)
	}
	return dir
}()

func writeApp(t *testing.T, dir, appFile string) {
	t.Helper()
	for name, content := range map[string]string{"app.yaml": "project: acme\nenvironment: main\n" + appFile, "app.prod.yaml": ""} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func inAppNamed(t *testing.T, name string) {
	t.Helper()
	dir := t.TempDir()
	writeApp(t, dir, "name: "+name+"\n")
	t.Chdir(dir)
}

func webApp(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writeApp(t, dir, "name: web\ncontainers: {web: {image: nginx}}\n")
	return dir
}

func deployingProd(t *testing.T) (*fakeCluster, string) {
	t.Helper()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.hosts = 0
	server := c.startMTLSRegistry(ggcrregistry.New())
	c.registry = server.Listener.Addr().String()
	return c, home
}

func TestDeployRefusesANameTheClusterCantHaveBeforeItConnects(t *testing.T) {
	web := strings.Repeat("w", 47)
	project, environment, app := strings.Repeat("p", 20), strings.Repeat("e", 20), strings.Repeat("a", 22)
	for why, tc := range map[string]struct{ file, environment, want string }{
		"a container longer than 46 characters": {
			"project: acme\nenvironment: main\nname: shop\ncontainers: {" + web + ": {image: busybox, port: 80}}\n",
			"",
			"containers: " + web + ": " + web + " is longer than 46 characters; shorten the container's name",
		},
		"a route longer than 46 characters": {
			"project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: busybox, port: 80}}\nproxy: {" + web + ": {default_host: true, to: web}}\n",
			"",
			"proxy: " + web + ": " + web + " is longer than 46 characters; shorten the route's name",
		},
		"a cron job longer than 46 characters": {
			"project: acme\nenvironment: main\nname: shop\ncron: {" + web + ": {image: busybox, schedule: '* * * * *'}}\n",
			"",
			"cron: " + web + ": " + web + " is longer than 46 characters; shorten the cron job's name",
		},
		"a project, environment and name that join to 64 characters": {
			"project: " + project + "\nenvironment: " + environment + "\nname: " + app + "\ncontainers: {web: {image: busybox}}\n",
			"",
			"project, environment and name: " + project + "-" + environment + "-" + app + ", their namespace's name, is longer than 63 characters; shorten the project's name, the environment's or the app's",
		},
		"a project, environment and name that join to kube-system-web": {
			"project: kube\nenvironment: system\nname: web\ncontainers: {web: {image: busybox}}\n",
			"",
			`project, environment and name: "kube-system-web" is a namespace of the cluster's own`,
		},
		"a project, environment and name that join to moostack-system-web": {
			"project: moostack\nenvironment: system\nname: web\ncontainers: {web: {image: busybox}}\n",
			"",
			`project, environment and name: "moostack-system-web" is a namespace of the cluster's own`,
		},
		"an environment's file that joins them to kube-public-web": {
			"project: kube\nenvironment: prod\nname: web\ncontainers: {web: {image: busybox}}\n",
			"other",
			`project, environment and name: "kube-public-web" is a namespace of the cluster's own`,
		},
	} {
		t.Run(why, func(t *testing.T) {
			c, home := deployingProd(t)
			dir := t.TempDir()
			for name, content := range map[string]string{"app.yaml": tc.file, "app.other.yaml": "environment: public\n"} {
				if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			t.Chdir(dir)
			args := []string{"mooctl", "deploy"}
			if tc.environment != "" {
				args = append(args, tc.environment)
			}
			before := len(c.runs)
			var out strings.Builder
			env := fakeEnvFor(c, home, nil)
			env.Orchestrator = nil
			env.Stdout, env.Stderr = &out, &out
			err := New(env).Run(t.Context(), args)
			if err == nil || err.Error() != tc.want {
				t.Errorf("deploy: %v, want %q", err, tc.want)
			}
			if len(c.runs) != before || c.locked || out.Len() != 0 {
				t.Errorf("a refused deploy ran on the cluster: %v, locked: %t, and printed:\n%s", c.runs[before:], c.locked, out.String())
			}
		})
	}
}

func TestDeployRefusesAFileWithManifestsAChartOrNoContainersBeforeAnythingElseAndItsAppIsStillLoggedAndRemoved(t *testing.T) {
	c, home := deployingProd(t)
	app := webApp(t)
	t.Chdir(app)
	mustRun(t, c, home, "deploy")
	const head = "project: acme\nenvironment: main\nname: web\n"
	for file, want := range map[string]string{
		head + "containers: {web: {image: nginx}}\nmanifests: k8s\n": filepath.Join(app, "app.yaml") + ": yaml: unmarshal errors:\n  line 5: field manifests not found in type appfile.file",
		head + "chart: chart\n": filepath.Join(app, "app.yaml") + ": yaml: unmarshal errors:\n  line 4: field chart not found in type appfile.file",
		head:                    filepath.Join(app, "app.yaml") + ": give at least one container or cron job",
	} {
		if err := os.WriteFile(filepath.Join(app, "app.yaml"), []byte(file), 0o644); err != nil {
			t.Fatal(err)
		}
		runs, calls := len(c.runs), len(c.orch.made(""))
		var out strings.Builder
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &out, &out
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
		if err == nil || err.Error() != want {
			t.Errorf("deploy of %q: %v, want %q", file, err, want)
		}
		if out.Len() != 0 || len(c.runs) != runs || len(c.orch.made("")) != calls || c.locked {
			t.Errorf("the refused deploy of %q printed %q, ran %v on the cluster and made the calls %q", file, out.String(), c.runs[runs:], c.orch.made("")[calls:])
		}
	}
	if err := os.WriteFile(filepath.Join(app, "app.yaml"), []byte(head+"chart: chart\nmanifests: k8s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out := mustRun(t, c, home, "logs"); !strings.Contains(out, "web-1 web: running") {
		t.Errorf("logs from an app file with a chart and manifests printed:\n%s", out)
	}
	if out := mustRun(t, c, home, "deploy", "--remove"); !strings.Contains(out, "Removed web from prod") || c.apps["web"] != nil {
		t.Errorf("deploy --remove from an app file with a chart and manifests printed:\n%s\nand left the app: %t", out, c.apps["web"] != nil)
	}
}

func TestDeployRefusesWhatTheOrchestratorCantRunBeforeAnythingElse(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80, env: {K: '${secrets.NOT_IN_THE_STORE}'}}}\n")
	t.Chdir(app)
	c.orch.Fail("Check", errors.New(`name: "web" is a name the cluster keeps`))
	before, setup := len(c.runs), len(c.orch.made(""))
	var out strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &out, &out, docker
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
	if want := `name: "web" is a name the cluster keeps`; err == nil || err.Error() != want {
		t.Fatalf("deploy: %v, want %q\n%s", err, want, out.String())
	}
	if out.Len() != 0 {
		t.Errorf("a refused deploy printed:\n%s", out.String())
	}
	if len(c.runs) != before || c.orch.hosts != 0 || c.locked {
		t.Errorf("a refused deploy ran on the cluster: %v, with %d orchestrators through its control plane", c.runs[before:], c.orch.hosts)
	}
	if _, err := os.Stat(filepath.Join(dir, "builds")); err == nil {
		t.Error("a refused deploy built an image")
	}
	if calls := c.orch.made("")[setup:]; !slices.Equal(calls, []string{"Check web"}) {
		t.Errorf("the calls to the orchestrator were %q, want Check alone", calls)
	}
}

func TestDeployChecksTheAppAsItWillRunBeforeItIsBuilt(t *testing.T) {
	c, home := deployingProd(t)
	checked := make(chan model.App, 1)
	env := fakeEnvFor(c, home, &bytes.Buffer{})
	env.Orchestrator = func(orchestrator.Host) orchestrator.Orchestrator { return checking{c.orch, checked} }
	for file, want := range map[string]model.App{
		"name: shop\ncontainers:\n  api: {build: {dockerfile: .}, port: 3000, replicas: 2}\n  cache: {image: \"valkey/valkey:8\", command: [valkey, --save], env: {LEVEL: info, PASSWORD: '${secrets.B}'}}\n" +
			"  db:\n    image: mariadb\n    port: 3306\n    stop_delay: 0\n    volumes: {data: /var/lib/mysql}\n    healthcheck: {command: [healthcheck.sh]}\n" +
			"  bot:\n    image: bot\n    replicas: 2\n    rolling: false\n" +
			"  web:\n    image: drupal\n    port: 80\n    volumes: {files: /files}\n    rolling: true\n    healthcheck: {path: /up}\n    env: {TOKEN: '${secrets.A}'}\n" +
			"    pre_start: {command: [install], user: \"33:34\"}\n" +
			"cron:\n  tidy: {from: web, schedule: \"0 3 * * *\", entrypoint: [/bin/sh, -c], command: [drush, cron], user: 33}\n  mail: {from: api, schedule: \"* * * * *\", command: [mail]}\n  report: {build: ., schedule: \"0 4 * * *\", env: {KEY: '${secrets.B}'}}\n" +
			"proxy:\n  api: {host: api.example.com, to: api}\n" +
			"secrets:\n  B: STORE_B\n": {
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{
				{Name: "api", Image: "moostack.local/acme/main/shop/api", Port: 3000, Replicas: 2, StopDelay: 5},
				{Name: "bot", Image: "bot", Replicas: 2, Strategy: model.StrategyRecreate},
				{Name: "cache", Image: "valkey/valkey:8", Command: []string{"valkey", "--save"}, Replicas: 1, Env: map[string]model.Value{"LEVEL": {Value: "info"}, "PASSWORD": {Secret: true}}},
				{Name: "db", Image: "mariadb", Port: 3306, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/var/lib/mysql"}}, Healthcheck: &model.Healthcheck{Command: []string{"healthcheck.sh"}}},
				{
					Name: "web", Image: "drupal", Port: 80, Replicas: 1, StopDelay: 5, Strategy: model.StrategyRolling,
					Env:         map[string]model.Value{"TOKEN": {Secret: true}},
					Volumes:     []model.Volume{{Name: "files", Path: "/files"}},
					Healthcheck: &model.Healthcheck{Path: "/up"},
					PreStart:    &model.Command{Command: []string{"install"}, User: &model.User{ID: 33, Group: new(int64(34))}},
				},
			},
			Cron: []model.Cron{
				{Name: "mail", Image: "moostack.local/acme/main/shop/api", Schedule: "* * * * *", Command: []string{"mail"}},
				{Name: "report", Image: "moostack.local/acme/main/shop/cron/report", Schedule: "0 4 * * *", Env: map[string]model.Value{"KEY": {Secret: true}}},
				{Name: "tidy", Image: "drupal", Schedule: "0 3 * * *", Entrypoint: []string{"/bin/sh", "-c"}, Command: []string{"drush", "cron"}, User: &model.User{ID: 33}, Env: map[string]model.Value{"TOKEN": {Secret: true}}, Volumes: []model.Volume{{Name: "files", Path: "/files"}}},
			},
			Routes: []model.Route{
				{Name: "api", Host: "api.example.com", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
			},
		},
	} {
		app := t.TempDir()
		os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
		writeApp(t, app, file)
		t.Chdir(app)
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"}); err == nil || err.Error() != "checked" {
			t.Fatalf("deploy: %v, want the check's refusal", err)
		}
		if got := <-checked; !reflect.DeepEqual(got, want) {
			t.Errorf("the app checked was\n%+v, want\n%+v", got, want)
		}
	}
}

type checking struct {
	orchestrator.Orchestrator
	apps chan<- model.App
}

func (o checking) Check(app model.App) error {
	o.apps <- app
	return errors.New("checked")
}

var digest = regexp.MustCompile(`sha256:[0-9a-f]{64}`)

func TestDeployPrintsItsStepsInOrderAndRunsTheAppBuilt(t *testing.T) {
	golden, err := filepath.Abs("testdata")
	if err != nil {
		t.Fatal(err)
	}
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	editorWriting(t, "GREETING:\n  value: hello\nUNUSED:\n  value: no\n")
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "edit", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	app := t.TempDir()
	os.MkdirAll(filepath.Join(app, "api"), 0o755)
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	os.WriteFile(filepath.Join(app, "api", "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, `name: shop
proxy:
  api: {host: api.example.com, to: api}
  web: {host: &host shop.example.com, to: web}
containers:
  api: {build: {dockerfile: api}, port: 3000}
  cache: {image: "valkey/valkey:8", port: 6379}
  jobs: {build: {dockerfile: .}, command: [bin/jobs], replicas: 3}
  web:
    build: {dockerfile: .}
    port: 8080
    env: {GREETING: "${secrets.GREETING}", HELLO: "${secrets.GREETING}", HOST: *host, WORKERS: 4}
`)
	t.Chdir(app)
	c.unissued = "api.example.com"
	c.servicesDown, c.servicesComeUp = true, true
	setup := len(c.orch.made(""))

	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &stdout, &stderr, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
		t.Fatalf("%v\n%s%s", err, stderr.String(), stdout.String())
	}
	for file, got := range map[string]string{"deploy.stdout.golden": stdout.String(), "deploy.stderr.golden": stderr.String()} {
		got = digest.ReplaceAllString(got, "sha256:<digest>")
		if *update {
			if err := os.WriteFile(filepath.Join(golden, file), []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(filepath.Join(golden, file))
		if err != nil {
			t.Fatal(err)
		}
		if got != string(want) {
			t.Errorf("%s:\n got:\n%s\nwant:\n%s", file, got, want)
		}
	}

	ref := func(container string) string {
		return "moostack.local/acme/main/shop/" + container + "@" + liveOf(t, c, "acme/main/shop/"+container)
	}
	want := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{
			{Name: "api", Image: ref("api"), Port: 3000, Replicas: 1, StopDelay: 5},
			{Name: "cache", Image: "valkey/valkey:8", Port: 6379, Replicas: 1, StopDelay: 5},
			{Name: "jobs", Image: ref("jobs"), Command: []string{"bin/jobs"}, Replicas: 3},
			{Name: "web", Image: ref("jobs"), Port: 8080, Replicas: 1, StopDelay: 5, Env: map[string]model.Value{
				"GREETING": {Value: "hello", Secret: true}, "HELLO": {Value: "hello", Secret: true}, "HOST": {Value: "shop.example.com"}, "WORKERS": {Value: "4"},
			}},
		},
		Routes: []model.Route{
			{Name: "api", Host: "api.example.com", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
			{Name: "web", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	if got := c.orch.deployed["shop"]; !reflect.DeepEqual(got, want) {
		t.Errorf("the app deployed was\n%+v, want\n%+v", got, want)
	}
	if calls, want := c.orch.made("")[setup:], []string{"Check shop", "ClusterState", "Check shop", "CheckOnCluster shop", "App shop", "Nodes", "App shop", "ClusterState", "Nodes", "Check shop", "CheckOnCluster shop", "Deploy shop", "Certificate shop api.example.com shop.example.com"}; !slices.Equal(calls, want) {
		t.Errorf("the calls to the orchestrator were %q, want %q", calls, want)
	}
	if c.orch.hosts != 1 {
		t.Errorf("%d orchestrators were built to act through the control plane, want the deploy's one", c.orch.hosts)
	}
}

func TestDeployMarksTheImagesAsRunningBeforeItWaitsForACertificate(t *testing.T) {
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nproxy: {web: {host: web.example.com, to: web}}\n")
	t.Chdir(app)
	marked := "never asked"
	c.orch.onCertificate = func() { marked = liveOf(t, c, "acme/main/web/web") }
	deployWith(t, c, home, docker)
	if _, running, _ := strings.Cut(imageOf(t, c, "web"), "@"); marked != running {
		t.Errorf("when the certificate was waited for the registry kept %q as the image that runs, and %s ran", marked, running)
	}
}

func TestADeployInterruptedWhileItWaitsForACertificateFailsWithoutAWarning(t *testing.T) {
	c, home := deployingProd(t)
	app := t.TempDir()
	writeApp(t, app, "name: web\ncontainers:\n  api: {image: nginx, port: 80}\n  web: {image: nginx, port: 80}\nproxy:\n  api: {host: api.example.com, to: api}\n  web: {host: web.example.com, to: web}\n")
	t.Chdir(app)
	ctx, interrupt := context.WithCancelCause(t.Context())
	c.orch.onCertificate = func() { interrupt(errors.New("interrupted")) }
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &stdout, &stderr
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || err.Error() != "interrupted" {
		t.Errorf("deploy: %v, want the interrupt", err)
	}
	if strings.Contains(stderr.String(), "Warning") || stdout.String() != "Deployed web to prod\n" {
		t.Errorf("the interrupted deploy printed %q on stdout and %q on stderr, want the result and no warning", stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "Waiting for certificates...\n") {
		t.Errorf("the interrupted deploy said %q, want certificate wait started", stderr.String())
	}
}

func TestADeployWhoseLockIsLostEndsWithThatAsItsCause(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	var sawLockChan bool
	c.orch.onDeploy = func(ctx context.Context) error {
		sawLockChan = orchestrator.LockLost(ctx) != nil
		return orchestrator.ErrLockLost
	}
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &stdout, &stderr
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), orchestrator.ErrLockLost.Error()) {
		t.Errorf("deploy: %v, want the lost lock", err)
	}
	if !sawLockChan {
		t.Error("server operation did not attach orchestrator lock channel to Deploy context")
	}
	if stdout.Len() != 0 {
		t.Errorf("the deploy printed a result: %q", stdout.String())
	}
}

func TestADeployThatFailsPrintsNoResultAndWaitsForNoCertificate(t *testing.T) {
	c, home := deployingProd(t)
	app := t.TempDir()
	writeApp(t, app, "name: web\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {web: {host: web.example.com, to: web}}\n")
	t.Chdir(app)
	c.orch.Fail("Deploy", errors.New("web isn't ready: deployment web: 0 of 1 replicas are updated and available"))
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &stdout, &stderr
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if want := "web isn't ready: deployment web: 0 of 1 replicas are updated and available"; err == nil || err.Error() != want {
		t.Errorf("deploy: %v, want %q", err, want)
	}
	wantStderr := "Deploying web to prod\nConnecting to prod...\nPlan for cluster prod:\n  Action: create app acme/main/web\n  Containers:\n    - web: image nginx, 1 replica, port 80\n  Routes:\n    - web: web.example.com -> web\nChecking prod...\n"
	if stdout.Len() != 0 || stderr.String() != wantStderr {
		t.Errorf("a failed deploy printed %q on stdout and %q on stderr", stdout.String(), stderr.String())
	}
	if calls := c.orch.made("Certificate"); len(calls) != 0 {
		t.Errorf("a failed deploy made the calls %q", calls)
	}
	if c.locked {
		t.Error("a failed deploy kept the lock")
	}
}

func TestDeployWaitsForTheClustersServices(t *testing.T) {
	c, home := deployingProd(t)
	app := webApp(t)
	t.Chdir(app)

	if out := mustRun(t, c, home, "deploy"); strings.Contains(out, "Waiting for the cluster") {
		t.Errorf("a deploy to a ready cluster waited:\n%s", out)
	}

	c.servicesDown, c.servicesComeUp = true, true
	if out := mustRun(t, c, home, "deploy"); !strings.Contains(out, "Checking prod...\nWaiting for the cluster to be ready for apps...\n"+
		"  cert-manager: 0 of 1 running\n  Traefik: installing\n  certificate issuer: waiting for cert-manager\n"+
		"  cert-manager: 1 of 1 running\n  Traefik: 1 of 1 running\n  certificate issuer: ready\nApplying web...\n") {
		t.Errorf("output:\n%s", out)
	}

	c, home = deployingProd(t)
	c.servicesDown = true
	t.Chdir(app)
	out, err := onFake(t, c, home, "deploy", "-y")
	if err == nil || !strings.Contains(err.Error(), "the cluster isn't ready for apps: ") || !strings.Contains(err.Error(), "Traefik") {
		t.Fatalf("deploy = %v\n%s", err, out)
	}
	wantDown := "Deploying web to prod\nConnecting to prod...\nPlan for cluster prod:\n  Action: create app acme/main/web\n  Containers:\n    - web: image nginx, 1 replica\nChecking prod...\nWaiting for the cluster to be ready for apps...\n" +
		"  cert-manager: 0 of 1 running\n  Traefik: installing\n  certificate issuer: waiting for cert-manager\n"
	if out != wantDown {
		t.Errorf("output:\n%s", out)
	}
}

func TestDeployAndRemoveWaitForNoOtherOperation(t *testing.T) {
	c, home := deployingProd(t)
	app := webApp(t)
	t.Chdir(app)
	mustRun(t, c, home, "deploy")
	deploys := len(c.orch.made("Deploy"))

	// Hold the server's cluster operation lock via SQLite.
	lockNow := time.Now().UTC()
	if _, err := c.stateStore.StartOperation(t.Context(), store.StartOperationParams{
		ID:       "op-holder",
		Kind:     "test.hold",
		BootID:   "boot-other",
		Now:      lockNow,
		LeaseTTL: time.Minute,
	}); err != nil {
		t.Fatalf("StartOperation holder: %v", err)
	}
	if out, err := onFake(t, c, home, "deploy", "-y"); err == nil || !strings.Contains(err.Error(), "another operation is currently running") {
		t.Errorf("deploy = %v\n%s", err, out)
	}
	if out, err := onFake(t, c, home, "deploy", "--remove", "-y", "prod"); err == nil || !strings.Contains(err.Error(), "another operation is currently running") {
		t.Errorf("deploy --remove = %v\n%s", err, out)
	}
	if got := len(c.orch.made("Deploy")); got != deploys || c.apps["web"] == nil {
		t.Errorf("the cluster changed while another operation ran: %d deploys more, apps %v", got-deploys, c.apps)
	}
	if err := c.stateStore.FinishOperation(t.Context(), "op-holder", "boot-other", store.OpSucceeded, "", nil, time.Now().UTC()); err != nil {
		t.Fatalf("FinishOperation holder: %v", err)
	}
	mustRun(t, c, home, "deploy")
}

func typed(args []string) string {
	var out []string
	for _, arg := range args {
		if arg == "" {
			arg = "''"
		}
		out = append(out, arg)
	}
	return strings.Join(out, " ")
}

func withEnvironments(t *testing.T) {
	t.Helper()
	app := t.TempDir()
	for name, content := range map[string]string{
		"app.yaml": `project: shop
environment: main
name: web
containers:
  web:    {image: nginx, port: 80, env: {PLACE: anywhere, TIER: web}}
  worker: {image: nginx, command: [bin/worker, --slow]}
`,
		"app.prod.yaml": `containers:
  web:    {replicas: 3, env: {PLACE: prod}}
  worker: {replicas: 2, command: [bin/worker]}
proxy:
  web: {host: shop.example.com, to: web}
`,
		"app.staging.yaml": `proxy:
  web: {host: staging.shop.example.com, to: web}
`,
	} {
		if err := os.WriteFile(filepath.Join(app, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(app)
}

func TestADeployIsOfTheDeployFileWithTheFileOfTheEnvironmentNamedMergedOntoIt(t *testing.T) {
	c, home := deployingProd(t)
	withEnvironments(t)
	app, _ := os.Getwd()
	plain := model.App{Project: "shop", Environment: "main", Name: "web", Containers: []model.Container{
		{Name: "web", Image: "nginx", Port: 80, Replicas: 1, StopDelay: 5, Env: map[string]model.Value{"PLACE": {Value: "anywhere"}, "TIER": {Value: "web"}}},
		{Name: "worker", Image: "nginx", Command: []string{"bin/worker", "--slow"}, Replicas: 1},
	}}
	prod := model.App{
		Project: "shop", Environment: "main", Name: "web",
		Containers: []model.Container{
			{Name: "web", Image: "nginx", Port: 80, Replicas: 3, StopDelay: 5, Env: map[string]model.Value{"PLACE": {Value: "prod"}, "TIER": {Value: "web"}}},
			{Name: "worker", Image: "nginx", Command: []string{"bin/worker"}, Replicas: 2},
		},
		Routes: []model.Route{{Name: "web", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	staging := model.App{
		Project: "shop", Environment: "main", Name: "web",
		Containers: []model.Container{
			{Name: "web", Image: "nginx", Port: 80, Replicas: 1, StopDelay: 5, Env: map[string]model.Value{"PLACE": {Value: "anywhere"}, "TIER": {Value: "web"}}},
			{Name: "worker", Image: "nginx", Command: []string{"bin/worker", "--slow"}, Replicas: 1},
		},
		Routes: []model.Route{{Name: "web", Host: "staging.shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	var transcript strings.Builder
	run := func(args ...string) error {
		t.Helper()
		var out bytes.Buffer
		err := New(fakeEnvFor(c, home, &out)).Run(t.Context(), append([]string{"mooctl", "deploy", "-y"}, args...))
		fmt.Fprintf(&transcript, "$ mooctl deploy %s\n%s", typed(args), out.String())
		if err != nil {
			fmt.Fprintf(&transcript, "Error: %v\n", err)
		}
		return err
	}
	deploys := func(args []string, want model.App) {
		t.Helper()
		before := len(c.orch.made("Deploy"))
		if err := run(args...); err != nil {
			t.Fatalf("deploy %q: %v", args, err)
		}
		if got := c.orch.deployed["web"]; len(c.orch.made("Deploy")) != before+1 || !reflect.DeepEqual(got, want) {
			t.Errorf("deploy %q deployed\n%+v, want\n%+v", args, got, want)
		}
	}
	refuses := func(args []string, want string) {
		t.Helper()
		calls, hosts, was := len(c.orch.made("")), c.orch.hosts, c.orch.deployed["web"]
		if err := run(args...); err == nil || err.Error() != want {
			t.Errorf("deploy %q: %v, want %q", args, err, want)
		}
		if made := c.orch.made("")[calls:]; len(made) != 0 || c.orch.hosts != hosts || !reflect.DeepEqual(c.orch.deployed["web"], was) || c.locked {
			t.Errorf("the refused deploy %q made the calls %q, through %d connections more, and holds the lock: %t", args, made, c.orch.hosts-hosts, c.locked)
		}
	}

	deploys(nil, plain)
	deploys([]string{"prod"}, prod)
	deploys([]string{"staging"}, staging)
	deploys(nil, plain)
	refuses([]string{"dev"}, "there is no app.dev.yaml here")
	refuses([]string{"web"}, "there is no app.web.yaml here")
	refuses([]string{"Prod"}, `environment: "Prod" may hold only lowercase letters, digits and hyphens`)
	refuses([]string{"../prod"}, `environment: "../prod" may hold only lowercase letters, digits and hyphens`)
	refuses([]string{""}, "the environment named is empty")
	refuses([]string{"prod", "staging"}, "mooctl deploy takes 1 argument, not 2; see --help")

	os.WriteFile("app.dev.yaml", []byte("project: shop\nenvironment: main\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "app.dev.yaml")+": project: app.yaml gives it")
	deploys(nil, plain)
	os.WriteFile("app.dev.yaml", []byte("proxy: {web: , worker: {host: w.example.com, to: worker}}\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "app.yaml")+" with app.dev.yaml: proxy: worker: to: container worker has no port")
	os.WriteFile("app.dev.yaml", []byte("cluster: ''\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "app.dev.yaml")+": cluster: an app file doesn't name a cluster; pass -c <cluster ref> or run mooctl cluster use <cluster ref>")
	os.WriteFile("app.dev.yaml", []byte("cluster: nowhere\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "app.dev.yaml")+": cluster: an app file doesn't name a cluster; pass -c <cluster ref> or run mooctl cluster use <cluster ref>")

	os.WriteFile("app.yaml", []byte("name: web\ncontainers: {web: {image: nginx}}\n"), 0o644)
	refuses(nil, filepath.Join(app, "app.yaml")+": project: give the project the app belongs to")
	refuses([]string{"prod"}, filepath.Join(app, "app.yaml")+": project: give the project the app belongs to")
	t.Chdir(home)
	refuses(nil, "there is no app.yaml here; run mooctl deploy in the app's directory")
	refuses([]string{"prod"}, "there is no app.yaml here; run mooctl deploy in the app's directory")

	golden(t, "deploy-environments.golden", strings.ReplaceAll(strings.ReplaceAll(transcript.String(), app, "<app>"), home, "<home>"))
}

func TestADeployLogsAndARemovalUseTheActiveClusterOrCFlag(t *testing.T) {
	c, home := deployingProd(t)
	if out, err := mooctl(t, home, home, "--key", filepath.Join(home, "id_ed25519"), "cluster", "init", "other"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	withEnvironments(t)
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		err := New(fakeEnvFor(c, home, &out)).Run(t.Context(), append([]string{"mooctl"}, args...))
		return out.String(), err
	}
	if out, err := run("deploy", "staging"); err == nil || err.Error() != "cluster other has no nodes yet; add one with mooctl -c other cluster node-add" {
		t.Errorf("deploy staging on active cluster other: %v\n%s", err, out)
	}
	if out, err := run("-c", "prod", "deploy", "-y", "prod"); err != nil || !strings.HasSuffix(out, "Deployed web to prod\nURL: https://shop.example.com\n") {
		t.Errorf("-c prod deploy prod: %v\n%s", err, out)
	}
	if out, err := run("logs", "staging"); err == nil || err.Error() != "cluster other has no nodes" {
		t.Errorf("logs staging on active cluster other: %v\n%s", err, out)
	}
	if out, err := run("deploy", "--remove", "staging"); err == nil || err.Error() != "cluster other has no nodes" {
		t.Errorf("deploy --remove staging on active cluster other: %v\n%s", err, out)
	}
	if _, found := c.apps["web"]; !found {
		t.Fatal("a removal on other removed web from prod's cluster")
	}
	if out, err := run("cluster", "status"); err != nil || !strings.Contains(out, "Cluster other") {
		t.Errorf("cluster status in the app's directory: %v, want active cluster other\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := run("deploy", "-y"); err != nil || !strings.HasSuffix(out, "Deployed web to prod\n") {
		t.Errorf("deploy on active cluster prod: %v\n%s", err, out)
	}
	if out, err := run("deploy", "--remove", "-y"); err != nil || !strings.HasSuffix(out, "Removed web from prod\n") {
		t.Errorf("deploy --remove: %v\n%s", err, out)
	}
	if _, found := c.apps["web"]; found {
		t.Error("web is still there after its removal")
	}
}

func TestTheHelpOfDeployAndLogsSaysWhatTheirArgumentIs(t *testing.T) {
	home := newHome(t)
	for _, command := range []string{"deploy", "logs", "exec"} {
		out, err := mooctl(t, home, home, command, "--help")
		if err != nil {
			t.Fatalf("mooctl %s --help: %v\n%s", command, err, out)
		}
		golden(t, command+"-help.golden", out)
	}
}

const asksForDefaultHosts = `name: shop
containers:
  api: {image: nginx, port: 3000}
  cache: {image: valkey, port: 6379}
  web: {image: nginx, port: 80}
proxy:
  api: {default_host: true, to: api}
  site: {host: shop.example.com, to: web}
  web: {default_host: true, to: web}
`

func appIn(t *testing.T, deployFile string) {
	t.Helper()
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, deployFile)
	t.Chdir(app)
}

func withDomain(t *testing.T, c *fakeCluster, home, domain string) {
	t.Helper()
	c.dns["console."+domain] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	if _, stderr, err := setClusterDomain(t, t.Context(), c, home, domain); err != nil {
		t.Fatalf("setClusterDomain: %v\n%s", err, stderr)
	}
}

func deployOn(t *testing.T, c *fakeCluster, home, docker string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr, env.Docker = &errOut, docker
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	return out.String(), errOut.String(), err
}

func TestDeployOnAClusterWithADomainReportsADefaultHostAsItDoesAHost(t *testing.T) {
	c, home := deployingProd(t)
	withDomain(t, c, home, "c1.example.com")
	appIn(t, asksForDefaultHosts)
	c.unissued = "shop-web.c1.example.com"
	setup := len(c.orch.made(""))
	stdout, stderr, err := deployOn(t, c, home, "")
	if err != nil {
		t.Fatalf("mooctl deploy: %v\n%s", err, stderr)
	}
	golden(t, "deploy-default-host.stdout.golden", stdout)
	golden(t, "deploy-default-host.stderr.golden", stderr)
	want := []string{
		"Check shop", "ClusterState", "Check shop", "CheckOnCluster shop", "App shop", "App shop", "ClusterState", "Check shop", "CheckOnCluster shop", "Deploy shop",
		"Certificate shop shop-api.c1.example.com shop.example.com shop-web.c1.example.com",
	}
	if calls := c.orch.made("")[setup:]; !slices.Equal(calls, want) {
		t.Errorf("the calls to the orchestrator were %q, want %q", calls, want)
	}
	apps, err := c.orch.Fake.Apps(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if hosts := []string{"shop-api.c1.example.com", "shop-web.c1.example.com", "shop.example.com"}; len(apps) != 1 || !slices.Equal(slices.Sorted(slices.Values(apps[0].Hosts)), hosts) {
		t.Errorf("the cluster's apps are %+v, want shop at %q", apps, hosts)
	}
}

func TestDeployOnAClusterWithoutADomainGoesThroughAndReportsNoDefaultHost(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, asksForDefaultHosts)
	stdout, stderr, err := deployOn(t, c, home, "")
	if err != nil {
		t.Fatalf("mooctl deploy: %v\n%s", err, stderr)
	}
	if want := "Deployed shop to prod\nURL: https://shop.example.com\n"; stdout != want {
		t.Errorf("standard output is %q, want %q", stdout, want)
	}
	if want := "Deploying shop to prod\nConnecting to prod...\nPlan for cluster prod:\n  Action: create app acme/main/shop\n  Containers:\n" +
		"    - api: image nginx, 1 replica, port 3000\n" +
		"    - cache: image valkey, 1 replica, port 6379\n" +
		"    - web: image nginx, 1 replica, port 80\n" +
		"  Routes:\n" +
		"    - api: default host (pending cluster domain) -> api\n" +
		"    - site: shop.example.com -> web\n" +
		"    - web: default host (pending cluster domain) -> web\n" +
		"Checking prod...\nApplying shop...\nWaiting for shop to be ready...\n" +
		"  api: 0 of 1 running: starting\n  cache: 0 of 1 running: starting\n  web: 0 of 1 running: starting\n" +
		"  api: 1 of 1 running\n  cache: 1 of 1 running\n  web: 1 of 1 running\nWaiting for certificates...\n  shop.example.com: requested\n  shop.example.com: issued\n"; stderr != want {
		t.Errorf("standard error is %q, want %q", stderr, want)
	}
	if got := c.orch.made("Certificate"); !slices.Equal(got, []string{"Certificate shop shop.example.com"}) {
		t.Errorf("the certificates waited for were %q, want the one of the app's own host", got)
	}
	deployed := c.orch.deployed["shop"]
	var asking []string
	for _, route := range deployed.Routes {
		if route.DefaultHost {
			asking = append(asking, route.Name)
		}
	}
	if deployed.Domain != "" || !slices.Equal(asking, []string{"api", "web"}) {
		t.Errorf("the app was deployed under the domain %q with %q asking for a default host, want no domain, and api and web asking", deployed.Domain, asking)
	}

	withDomain(t, c, home, "c1.example.com")
	stdout, stderr, err = deployOn(t, c, home, "")
	if err != nil {
		t.Fatalf("mooctl deploy, with a domain: %v\n%s", err, stderr)
	}
	if want := "Deployed shop to prod\nURL: https://shop-api.c1.example.com\nURL: https://shop.example.com\nURL: https://shop-web.c1.example.com\n"; stdout != want {
		t.Errorf("standard output with a domain is %q, want %q", stdout, want)
	}
	if got := c.orch.deployed["shop"].Domain; got != "c1.example.com" {
		t.Errorf("the app was deployed under the domain %q, want the cluster's", got)
	}
}

func TestDeployRefusesADefaultHostItCantGiveBeforeAnythingIsBuilt(t *testing.T) {
	long := strings.Repeat("a", 60)
	longDomain := strings.Repeat(strings.Repeat("d", 60)+".", 3) + strings.Repeat("d", 50) + ".example.com"
	one := func(app, route string) string {
		return "name: " + app + "\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nproxy: {" + route + ": {default_host: true, to: web}}\n"
	}
	for name, tc := range map[string]struct {
		domain, there, refused, want string
		opened                       bool
	}{
		"a label longer than 63 characters": {
			refused: one(long, "web"),
			want:    "proxy: web: default_host: " + long + "-web is longer than 63 characters; shorten the app's name or the route's",
		},
		"a host longer than 253 characters under the cluster's domain": {
			domain: longDomain, refused: one(long[:20], "web"),
			want: "proxy: web: default_host: " + long[:20] + "-web under the cluster domain is longer than 253 characters; shorten the app's name or the route's",
		},
		"the label of another app's route, on a cluster without a domain": {
			there: one("shop-a", "b"), refused: one("shop", "a-b"), opened: true,
			want: "proxy: a-b: default_host: shop-a-b is the default host of acme/main/shop-a's b already; rename the app or the route",
		},
		"the label of another app's route, on a cluster with a domain": {
			domain: "c1.example.com", there: one("shop-a", "b"), refused: one("shop", "a-b"), opened: true,
			want: "proxy: a-b: default_host: shop-a-b is the default host of acme/main/shop-a's b already; rename the app or the route",
		},
		"a host that is the default host of another app's route": {
			domain: "c1.example.com", there: one("shop", "web"), opened: true,
			refused: "name: other\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nproxy: {web: {host: shop-web.c1.example.com, to: web}}\n",
			want:    "proxy: web: host: shop-web.c1.example.com is the default host of acme/main/shop's web already; give another host",
		},
		"a custom host already served by another app": {
			there:   "name: other\ncontainers: {web: {image: nginx, port: 80}}\nproxy:\n  one: {host: one.example.com, to: web}\n  two: {host: two.example.com, to: web}\n",
			refused: "name: shop\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nproxy:\n  free: {host: free.example.com, to: web}\n  web: {host: two.example.com, to: web}\n",
			opened:  true,
			want:    "proxy: web: host: two.example.com is a host of acme/main/other already; give another host",
		},
		"the host of another app's route": {
			domain: "c1.example.com", refused: one("shop", "web"), opened: true,
			there: "name: other\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nproxy: {web: {host: shop-web.c1.example.com, to: web}}\n",
			want:  "proxy: web: default_host: shop-web.c1.example.com is a host of acme/main/other already; rename the app or the route",
		},
		"a default host that is another route's host in the same app": {
			domain:  "c1.example.com",
			refused: "name: shop\ncontainers:\n  api: {build: {dockerfile: .}, port: 80}\n  web: {build: {dockerfile: .}, port: 80}\nproxy:\n  api: {host: shop-web.c1.example.com, to: api}\n  web: {default_host: true, to: web}\n",
			want:    "proxy: web: default_host: shop-web.c1.example.com is api's host already",
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, home := deployingProd(t)
			docker, dir := fakeDocker(t)
			if tc.domain != "" {
				withDomain(t, c, home, tc.domain)
			}
			if tc.there != "" {
				appIn(t, tc.there)
				deployWith(t, c, home, docker)
				if err := os.RemoveAll(filepath.Join(dir, "builds")); err != nil {
					t.Fatal(err)
				}
			}
			there := c.orch.deployed[appNameOf(tc.there)]
			appIn(t, tc.refused)
			before, setup, deployed := len(c.runs), len(c.orch.made("")), len(c.orch.deployed)
			stdout, stderr, err := deployOn(t, c, home, docker)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("mooctl deploy: %v, want %q\n%s", err, tc.want, stderr)
			}
			if stdout != "" {
				t.Errorf("a refused deploy printed %q", stdout)
			}
			if _, err := os.Stat(filepath.Join(dir, "builds")); err == nil {
				t.Error("a refused deploy built an image")
			}
			if len(c.orch.deployed) != deployed || c.locked {
				t.Errorf("after a refused deploy the cluster has %d apps, of %d before, and its operation lock is held: %t", len(c.orch.deployed), deployed, c.locked)
			}
			calls, want := c.orch.made("")[setup:], []string{"Check " + appNameOf(tc.refused)}
			if tc.opened {
				want = append(want, "ClusterState", "Check "+appNameOf(tc.refused), "CheckOnCluster "+appNameOf(tc.refused))
			} else if len(c.runs) != before {
				t.Errorf("a deploy refused before the cluster is read ran on it: %v", c.runs[before:])
			}
			if !slices.Equal(calls, want) {
				t.Errorf("the calls to the orchestrator were %q, want %q", calls, want)
			}
			if tc.there == "" {
				return
			}
			appIn(t, tc.there)
			deployWith(t, c, home, docker)
			if got := c.orch.deployed[appNameOf(tc.there)]; !reflect.DeepEqual(got, there) {
				t.Errorf("the app that was there, deployed again after the refusal, is\n%+v, want it as before,\n%+v", got, there)
			}
		})
	}
}

type checkingOnCluster struct {
	orchestrator.Orchestrator
	at func()
}

func (o checkingOnCluster) CheckOnCluster(ctx context.Context, app model.App) error {
	o.at()
	return o.Orchestrator.CheckOnCluster(ctx, app)
}

type checkingOnClusterApp struct {
	orchestrator.Orchestrator
	check func(model.App) error
}

func (o checkingOnClusterApp) CheckOnCluster(ctx context.Context, app model.App) error {
	if err := o.check(app); err != nil {
		return err
	}
	return o.Orchestrator.CheckOnCluster(ctx, app)
}

type checkingOnClusterCtx struct {
	orchestrator.Orchestrator
	at func(context.Context)
}

func (o checkingOnClusterCtx) CheckOnCluster(ctx context.Context, app model.App) error {
	o.at(ctx)
	return o.Orchestrator.CheckOnCluster(ctx, app)
}

func TestDeployChecksTheAppOnTheClusterOnceUnderTheOperationLock(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, asksForDefaultHosts)
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	checked, locked := 0, false
	env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
		return checkingOnClusterCtx{c.orchestrator(h), func(ctx context.Context) {
			checked++
			locked = orchestrator.LockLost(ctx) != nil
		}}
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("mooctl deploy: %v\n%s", err, out.String())
	}
	if checked != 2 || !locked {
		t.Errorf("CheckOnCluster was called %d times, final call with the operation lock held: %t; want twice, final held", checked, locked)
	}
}

func TestADeployInterruptedWhileItChecksTheAppOnTheClusterBuildsAndDeploysNothing(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	appIn(t, "name: shop\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nproxy: {web: {default_host: true, to: web}}\n")
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr, env.Docker = &stderr, docker
	ctx, interrupt := context.WithCancelCause(t.Context())
	env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
		return checkingOnCluster{c.orchestrator(h), func() { interrupt(errors.New("interrupted")) }}
	}
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy"})
	if err == nil || err.Error() != "interrupted" {
		t.Errorf("mooctl deploy: %v, want the interrupt", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "builds")); err == nil {
		t.Error("the interrupted deploy built an image")
	}
	if len(c.orch.deployed) != 0 || c.locked || stdout.Len() != 0 {
		t.Errorf("after the interrupt the cluster has %d apps, its operation lock is held: %t, and standard output is %q", len(c.orch.deployed), c.locked, stdout.String())
	}
}

func TestADeployGivesTheDefaultHostOfTheDomainTheClusterHasAsItGetsTheOperationLock(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, asksForDefaultHosts)
	var out, errOut, asked bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	pt := &probeTerminal{
		out: &asked,
		readLine: func() (string, error) {
			if err := prodDir(t, home).SetDomain("c1.example.com"); err != nil {
				t.Error(err)
			}
			return "y", nil
		},
	}
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) }
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"}); err == nil || !strings.Contains(err.Error(), "domain changed") {
		t.Fatalf("mooctl deploy when domain changed before lock: %v, want domain-changed refusal\n%s", err, errOut.String())
	}
	if len(c.orch.deployed) != 0 {
		t.Errorf("app was deployed despite domain changing after plan: %+v", c.orch.deployed)
	}
}

func TestADeployWaitsForTheCertificatesOfAllItsHostsInOneStepAndPrintsItsResultAfterIt(t *testing.T) {
	c, home := deployingProd(t)
	withDomain(t, c, home, "c1.example.com")
	appIn(t, asksForDefaultHosts)
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	early := ""
	c.orch.onCertificate = func() {
		early += stdout.String()
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatal(err)
	}
	wantCert := "Waiting for certificates...\n  shop-api.c1.example.com: requested\n  shop.example.com: requested\n  shop-web.c1.example.com: requested\n"
	if !strings.Contains(stderr.String(), wantCert) {
		t.Errorf("stderr missing certificate wait lines %q:\n%s", wantCert, stderr.String())
	}
	if got, want := c.orch.made("Certificate"), []string{"Certificate shop shop-api.c1.example.com shop.example.com shop-web.c1.example.com"}; !slices.Equal(got, want) {
		t.Errorf("the certificates were waited for by the calls %q, want %q", got, want)
	}
	if early != "" || !strings.HasPrefix(stdout.String(), "Deployed shop to prod\n") {
		t.Errorf("while certificates were waited for standard output held %q, and at the end %q; want nothing, then the result", early, stdout.String())
	}
}

func TestADeployOfAnAppWithoutHostsWaitsForNoCertificates(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, "name: web\ncontainers:\n  web: {image: nginx}\n")
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatal(err)
	}
	if calls := c.orch.made("Certificate"); len(calls) != 0 || strings.Contains(stderr.String(), "ertificate") || stdout.String() != "Deployed web to prod\n" {
		t.Errorf("a deploy of an app without hosts made the calls %q, said %q and printed %q; want no wait for certificates and the result", calls, stderr.String(), stdout.String())
	}
}

func TestADeployWarnsOfEachHostAWaitGaveUpOnInTheOrderOfItsURLs(t *testing.T) {
	for range 20 {
		c, home := deployingProd(t)
		withDomain(t, c, home, "c1.example.com")
		appIn(t, asksForDefaultHosts)
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stdout)
		env.Stderr = &stderr
		env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return certifying{Orchestrator: c.orchestrator(h), err: &orchestrator.NoCertificateError{Why: map[string]string{
				"shop-web.c1.example.com": "the order is pending",
				"shop-api.c1.example.com": "the challenge is pending",
			}}}
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
			t.Fatal(err)
		}
		if want := "Warning: shop-api.c1.example.com has no certificate yet: the challenge is pending\nWarning: shop-web.c1.example.com has no certificate yet: the order is pending\n"; !strings.HasSuffix(stderr.String(), want) || strings.Count(stderr.String(), "Warning") != 2 {
			t.Fatalf("the deploy said %q, want %q at its end and no other warning", stderr.String(), want)
		}
		if want := "Deployed shop to prod\nURL: https://shop-api.c1.example.com\nURL: https://shop.example.com\nURL: https://shop-web.c1.example.com\n"; stdout.String() != want {
			t.Fatalf("the deploy printed %q, want %q", stdout.String(), want)
		}
	}
}

func TestADeployInterruptedAsItsWaitForCertificatesEndsFailsWithTheInterruptOnlyIfTheWaitFailed(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	ctx, interrupt := context.WithCancelCause(t.Context())
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
		return certifying{
			Orchestrator: c.orchestrator(h),
			err:          &orchestrator.NoCertificateError{Why: map[string]string{"api.example.com": "the challenge is pending"}},
			before:       func() { interrupt(errors.New("interrupted")) },
		}
	}
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || err.Error() != "interrupted" {
		t.Errorf("interrupted deploy during cert wait: %v, want interrupted", err)
	}
	if strings.Contains(stderr.String(), "Warning") {
		t.Errorf("interrupted deploy printed warning:\n%s", stderr.String())
	}
}

type certifying struct {
	orchestrator.Orchestrator
	err    error
	before func()
}

func (o certifying) Certificate(context.Context, model.AppRef, []string, func(orchestrator.Progress)) error {
	if o.before != nil {
		o.before()
	}
	return o.err
}

func TestADeployWhoseCertificatesCantBeWaitedForWarnsOfEachHostAndSucceeds(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
		return certifying{Orchestrator: c.orchestrator(h), err: errors.New("the cluster doesn't answer")}
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatal(err)
	}
	if want := "Warning: api.example.com has no certificate yet: the cluster doesn't answer\nWarning: web.example.com has no certificate yet: the cluster doesn't answer\n"; !strings.HasSuffix(stderr.String(), want) {
		t.Errorf("the deploy said %q, want %q at its end", stderr.String(), want)
	}
	if want := "Deployed web to prod\nURL: https://api.example.com\nURL: https://web.example.com\n"; stdout.String() != want {
		t.Errorf("the deploy printed %q, want %q", stdout.String(), want)
	}
}

func appNameOf(deployFile string) string {
	_, rest, _ := strings.Cut(deployFile, "name: ")
	name, _, _ := strings.Cut(rest, "\n")
	return name
}

const twoHosts = "name: web\ncontainers:\n  api: {image: nginx, port: 80}\n  web: {image: nginx, port: 80}\nproxy:\n  api: {host: api.example.com, to: api}\n  web: {host: web.example.com, to: web}\n"

func TestADeployWhoseClusterFileCantBeReadAsItGetsTheLockFailsWithNothingCheckedOrBuilt(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	var stdout, stderr, asked bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &stdout, &stderr
	file := filepath.Join(prodDir(t, home).Path, clusterdir.FileName)
	pt := &probeTerminal{
		out: &asked,
		readLine: func() (string, error) {
			if err := os.WriteFile(file, []byte("ref: prod\n"), 0o644); err != nil {
				t.Error(err)
			}
			return "y", nil
		},
	}
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) }
	setup := len(c.orch.made(""))
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
	if err == nil || !strings.Contains(err.Error(), "engine: type: required") {
		t.Errorf("mooctl deploy: %v, want the cluster file's error", err)
	}
	if calls := c.orch.made("")[setup:]; stdout.Len() != 0 || len(c.orch.deployed) != 0 || !slices.Equal(calls, []string{"Check web", "ClusterState", "Check web", "CheckOnCluster web", "App web"}) {
		t.Errorf("after it: standard output %q, %d apps, and the calls %q; want nothing printed or deployed, and no locked check", stdout.String(), len(c.orch.deployed), calls)
	}
}

type losingTheLock struct {
	orchestrator.Orchestrator
	c           *fakeCluster
	check, cert bool
}

func (o losingTheLock) CheckOnCluster(ctx context.Context, app model.App) error {
	if o.check && orchestrator.LockLost(ctx) != nil {
		return orchestrator.ErrLockLost
	}
	return o.Orchestrator.CheckOnCluster(ctx, app)
}

func TestADeployWhoseLockIsLostWhileItChecksTheClusterEndsWithThatAndReleasesLockBeforeCertificates(t *testing.T) {
	t.Run("lock lost during check fails with ErrLockLost", func(t *testing.T) {
		c, home := deployingProd(t)
		appIn(t, twoHosts)
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &stdout, &stderr
		env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return losingTheLock{Orchestrator: c.orchestrator(h), c: c, check: true}
		}
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if err == nil || !strings.Contains(err.Error(), orchestrator.ErrLockLost.Error()) || stdout.Len() != 0 || strings.Contains(stderr.String(), "Warning") {
			t.Errorf("a deploy whose lock is lost in check: %v, printed %q and said %q; want the lost lock, nothing printed and no warning", err, stdout.String(), stderr.String())
		}
		if len(c.orch.deployed) != 0 {
			t.Errorf("a deploy whose lock is lost in check left %d apps deployed", len(c.orch.deployed))
		}
	})

	t.Run("operation lock is released before waiting for certificates", func(t *testing.T) {
		c, home := deployingProd(t)
		appIn(t, twoHosts)
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &stdout, &stderr
		var lockedDuringCert bool
		c.orch.onCertificate = func() {
			c.mu.Lock()
			lockedDuringCert = c.locked
			c.mu.Unlock()
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
			t.Fatalf("deploy: %v\n%s", err, stderr.String())
		}
		if lockedDuringCert {
			t.Error("operation lock was still held while waiting for certificates")
		}
	})
}

func TestDeployRefusesAnAppThatWouldTakeWhatIsAnothersBeforeAnythingIsBuilt(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	in := func(project, environment, app, container string) {
		t.Helper()
		at := t.TempDir()
		for name, content := range map[string]string{
			"Dockerfile": "FROM scratch\n",
			"app.yaml":   "project: " + project + "\nenvironment: " + environment + "\nname: " + app + "\ncontainers: {" + container + ": {build: {dockerfile: .}, port: 80}}\n",
		} {
			if err := os.WriteFile(filepath.Join(at, name), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		t.Chdir(at)
	}
	pushed := func() string {
		t.Helper()
		response, err := c.registryHTTPClient().Get("https://" + c.registryHost() + "/v2/_catalog")
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	in("shop-eu", "prod", "shop", "web-api")
	deployWith(t, c, home, docker)
	if err := os.RemoveAll(filepath.Join(dir, "builds")); err != nil {
		t.Fatal(err)
	}
	there, repositories := c.orch.deployed["shop"], pushed()
	if !strings.Contains(repositories, "shop-eu/prod/shop/web-api") {
		t.Fatalf("the registry's repositories after the first deploy are %s, want the one of shop's web-api", repositories)
	}
	var transcript strings.Builder
	for _, tc := range []struct {
		why, project, environment, app, container, want string
	}{
		{"an app whose project and environment join with its name as another app", "shop", "eu-prod", "shop", "web",
			"the cluster has shop-eu/prod/shop, named as shop/eu-prod/shop is; name the project, the environment or the app otherwise"},
		{"an app whose environment and name join with its project as another app", "shop", "eu", "prod-shop", "web",
			"the cluster has shop-eu/prod/shop, named as shop/eu/prod-shop is; name the project, the environment or the app otherwise"},
	} {
		in(tc.project, tc.environment, tc.app, tc.container)
		setup, deployed := len(c.orch.made("")), len(c.orch.deployed)
		stdout, stderr, err := deployOn(t, c, home, docker)
		if err == nil || err.Error() != tc.want {
			t.Errorf("mooctl deploy of %s: %v, want %q\n%s", tc.why, err, tc.want, stderr)
		}
		fmt.Fprintf(&transcript, "# %s\n$ mooctl deploy\n%sError: %v\n", tc.why, stderr, err)
		if stdout != "" {
			t.Errorf("the refused deploy of %s printed %q", tc.why, stdout)
		}
		if _, err := os.Stat(filepath.Join(dir, "builds")); err == nil {
			t.Errorf("the refused deploy of %s built an image", tc.why)
		}
		if now := pushed(); now != repositories {
			t.Errorf("after the refused deploy of %s the registry's repositories are %s, of %s before", tc.why, now, repositories)
		}
		if len(c.orch.deployed) != deployed || c.locked {
			t.Errorf("after the refused deploy of %s the cluster has %d apps, of %d before, and its operation lock is held: %t", tc.why, len(c.orch.deployed), deployed, c.locked)
		}
		if calls, want := c.orch.made("")[setup:], []string{"Check " + tc.app, "ClusterState", "Check " + tc.app, "CheckOnCluster " + tc.app}; !slices.Equal(calls, want) {
			t.Errorf("the calls to the orchestrator for %s were %q, want %q", tc.why, calls, want)
		}
	}
	golden(t, "deploy-taken.golden", transcript.String())
	in("shop-eu", "prod", "shop", "web-api")
	deployWith(t, c, home, docker)
	if got := c.orch.deployed["shop"]; !reflect.DeepEqual(got, there) {
		t.Errorf("the app that was there, deployed again after the refusals, is\n%+v, want it as before,\n%+v", got, there)
	}
}

func TestDeployFormatsValidationErrorsFromCheckAndDeploy(t *testing.T) {
	ve := &model.ValidationError{Field: model.FieldRouteDefaultHost, Target: "web", Message: "problem"}
	want := "proxy: web: default_host: problem"
	for _, method := range []string{"Check", "Deploy"} {
		t.Run(method, func(t *testing.T) {
			c, home := deployingProd(t)
			docker, _ := fakeDocker(t)
			appIn(t, "name: shop\ncontainers: {web: {image: nginx, port: 80}}\n")
			c.orch.Fail(method, ve)
			_, _, err := deployOn(t, c, home, docker)
			if err == nil || err.Error() != want {
				t.Errorf("mooctl deploy when %s returns ValidationError: %v, want %q", method, err, want)
			}
		})
	}
}

func TestMidDeployActiveClusterSwitchDoesNotChangeTarget(t *testing.T) {
	c, home := deployingProd(t)
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "staging"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	docker, _ := fakeDocker(t)
	appIn(t, "name: shop\ncontainers: {web: {image: nginx, port: 80}}\n")
	switched := false
	c.orch.onDeploy = func(context.Context) error {
		if !switched {
			switched = true
			if out, err := mooctl(t, home, home, "cluster", "use", "staging"); err != nil {
				t.Errorf("switching active cluster mid-deploy: %v\n%s", err, out)
			}
		}
		return nil
	}
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Stdout = &stdout
	env.Docker = docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "-y"}); err != nil {
		t.Fatalf("deploy: %v\n%s", err, stderr.String())
	}
	if !switched {
		t.Fatal("onDeploy hook did not run")
	}
	if _, ok := c.orch.deployed["shop"]; !ok {
		t.Errorf("shop was not deployed to prod")
	}
	if cur, _ := mooctl(t, home, home, "cluster", "use"); strings.TrimSpace(cur) != "staging" {
		t.Errorf("active cluster after mid-deploy switch = %q, want staging", cur)
	}
}

func TestDeployMissingSecretHintNamesCluster(t *testing.T) {
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	appIn(t, "name: shop\ncontainers: {web: {image: nginx, env: {DB_PASS: '${secrets.DB_PASS}'}}}\n")
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Stdout = &stdout
	env.Docker = docker
	err := New(env).Run(t.Context(), []string{"mooctl", "--key", key, "deploy", "-y"})
	want := "secret store cluster prod (secrets/acme/main/shop.enc.yaml) has no secret DB_PASS; add it with mooctl -c prod secret set cluster:acme/main/shop DB_PASS (or mooctl -c prod secret edit cluster:acme/main/shop)"
	if err == nil || err.Error() != want {
		t.Errorf("deploy with missing unremapped secret = %v, want %q", err, want)
	}

	appIn(t, "name: shop\nsecrets:\n  STRIPE_KEY: SHOP_PROD_STRIPE_KEY\ncontainers: {web: {image: nginx, env: {KEY: '${secrets.STRIPE_KEY}'}}}\n")
	stderr.Reset()
	err = New(env).Run(t.Context(), []string{"mooctl", "--key", key, "deploy", "-y"})
	wantRemapped := "secret store cluster prod (secrets/acme/main/shop.enc.yaml) has no secret SHOP_PROD_STRIPE_KEY (mapped from STRIPE_KEY); add it with mooctl -c prod secret set cluster:acme/main/shop SHOP_PROD_STRIPE_KEY (or mooctl -c prod secret edit cluster:acme/main/shop)"
	if err == nil || err.Error() != wantRemapped {
		t.Errorf("deploy with missing remapped secret = %v, want %q", err, wantRemapped)
	}
}

func TestDeployRefusesWiredDefaultHostWithoutDomainBeforeClusterCheckPlanOrBuilds(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, `name: shop
containers:
  web:
    build: .
    port: 8080
    env:
      WEBHOOK_URL: "https://${proxy.site.host}/hook?token=${secrets.WEBHOOK_SECRET}"
proxy:
  site:
    default_host: true
    to: web
`)
	t.Chdir(app)

	beforeRuns, setupCalls := len(c.runs), len(c.orch.made(""))
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stdout = &out
	env.Docker = docker
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
	if err == nil || !strings.Contains(err.Error(), "containers: web: env: WEBHOOK_URL:") || !strings.Contains(err.Error(), "mooctl cluster apply") {
		t.Fatalf("deploy without domain = %v, want missing cluster domain refusal on WEBHOOK_URL", err)
	}
	if out.Len() != 0 {
		t.Errorf("refused deploy printed output:\n%s", out.String())
	}
	if len(c.runs) != beforeRuns || c.orch.hosts != 0 || c.locked {
		t.Errorf("refused deploy contacted cluster: runs=%v hosts=%d locked=%t", c.runs[beforeRuns:], c.orch.hosts, c.locked)
	}
	if _, err := os.Stat(filepath.Join(dir, "builds")); err == nil {
		t.Errorf("refused deploy started a build")
	}
	if calls := c.orch.made("")[setupCalls:]; !slices.Equal(calls, []string{"Check shop"}) {
		t.Errorf("orchestrator calls = %q, want Check alone", calls)
	}
}

func TestDeployResolvesMixedDefaultHostAndRemappedSecretsPostUnlock(t *testing.T) {
	c, home := deployingProd(t)
	withDomain(t, c, home, "c1.example.com")
	editorWriting(t, "SHOP_WEBHOOK:\n  value: whsec_${environment}$$1\nDB_PASS:\n  value: p@ss\n")
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "edit", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	docker, _ := fakeDocker(t)
	appIn(t, `name: shop
secrets:
  WEBHOOK: SHOP_WEBHOOK
containers:
  web:
    image: nginx:1
    port: 8080
    healthcheck:
      path: /ready/${environment}
      host: ${proxy.site.host}
    env:
      WEBHOOK_URL: "https://${proxy.site.host}/hook?token=${secrets.WEBHOOK}"
      DB_PASS: "${secrets.DB_PASS}"
      PUBLIC_URL: "https://${proxy.site.host}"
proxy:
  site:
    default_host: true
    to: web
`)
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Stdout = &stdout
	env.Docker = docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
		t.Fatalf("deploy: %v\n%s", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "  Secrets: DB_PASS, WEBHOOK -> SHOP_WEBHOOK\n") {
		t.Errorf("deploy plan missing Secrets line:\n%s", stderr.String())
	}
	if strings.Contains(stderr.String(), "whsec_") || strings.Contains(stderr.String(), "p@ss") {
		t.Errorf("deploy stderr leaked secret values:\n%s", stderr.String())
	}
	deployed := c.orch.deployed["shop"]
	web := deployed.Containers[0]
	if web.Healthcheck == nil || web.Healthcheck.Path != "/ready/main" || web.Healthcheck.Host != "shop-site.c1.example.com" {
		t.Errorf("deployed healthcheck = %+v", web.Healthcheck)
	}
	wantEnv := map[string]model.Value{
		"WEBHOOK_URL": {Value: "https://shop-site.c1.example.com/hook?token=whsec_${environment}$$1", Secret: true},
		"DB_PASS":     {Value: "p@ss", Secret: true},
		"PUBLIC_URL":  {Value: "https://shop-site.c1.example.com"},
	}
	if !maps.Equal(web.Env, wantEnv) {
		t.Errorf("deployed env = %+v, want %+v", web.Env, wantEnv)
	}
}

func TestDeployReadSecretsNoStoreUnsafeStoreKeyAndNoBuildOnMissing(t *testing.T) {
	t.Run("missing secret store reports actionable secret init hint", func(t *testing.T) {
		c, home := deployingProd(t)
		appIn(t, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      K: \"${secrets.DB_PASS}\"\n")
		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if err == nil || !errors.Is(err, secretstore.ErrNoStore) {
			t.Fatalf("deploy = %v, want ErrNoStore", err)
		}
		if want := "mooctl -c prod secret init cluster:acme/main/shop"; !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want %q", err.Error(), want)
		}
		if want := "mooctl secret init secrets.main.enc.yaml"; !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want %q", err.Error(), want)
		}
		if c.locked {
			t.Errorf("lock held after ErrNoStore")
		}
	})

	t.Run("untrusted StoreKey is safely quoted on ErrNotFound and non-ErrNotFound without building", func(t *testing.T) {
		c, home := deployingProd(t)
		key := filepath.Join(home, "id_ed25519")
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		docker, dockerDir := fakeDocker(t)
		appIn(t, "name: shop\nsecrets:\n  STRIPE: \"PROD_KEY\\x1b[31mRED\\n  Forged: yes\"\ncontainers:\n  web:\n    build: .\n    env:\n      K: \"${secrets.STRIPE}\"\n")
		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		env.Docker = docker
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"})
		if err == nil {
			t.Fatal("deploy accepted missing remapped secret")
		}
		if strings.ContainsAny(err.Error(), "\x1b\n\r") {
			t.Fatalf("missing secret error leaked raw ANSI or newline: %q", err.Error())
		}
		if !strings.Contains(err.Error(), `"PROD_KEY\x1b[31mRED\n  Forged: yes"`) || !strings.Contains(err.Error(), "(mapped from STRIPE)") {
			t.Errorf("err = %q, want quoted store key and mapped-from clause", err.Error())
		}
		if _, err := os.Stat(filepath.Join(dockerDir, "builds")); err == nil {
			t.Errorf("deploy started build despite missing secret")
		}
		if c.locked {
			t.Errorf("lock held after missing secret")
		}

		storePath := filepath.Join(prodDir(t, home).Path, "secrets", "acme", "main", "shop.enc.yaml")
		store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put("PROD_KEY\x1b[31mRED\n  Forged: yes", secretstore.Secret{Value: "ok"}); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(storePath)
		if err != nil {
			t.Fatal(err)
		}
		corrupted := strings.Replace(string(raw), "enc:v1:", "broken:", 1)
		if err := os.WriteFile(storePath, []byte(corrupted), 0o600); err != nil {
			t.Fatal(err)
		}
		stderr.Reset()
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"})
		if err == nil {
			t.Fatal("deploy accepted corrupted secret ciphertext")
		}
		if strings.ContainsAny(err.Error(), "\x1b\n\r") {
			t.Fatalf("decrypt error leaked raw ANSI or newline: %q", err.Error())
		}
		if strings.Count(err.Error(), "secret ") > 1 {
			t.Errorf("decrypt error duplicated secret prefix: %q", err.Error())
		}
	})
}

func TestDeployOfflineRefusalsEnvRemappingAndSiblingCommands(t *testing.T) {
	t.Run("refuses 254-char container and cron secret keys offline before connecting", func(t *testing.T) {
		c, home := deployingProd(t)
		docker, dockerDir := fakeDocker(t)
		longContainerVar := strings.Repeat("V", 254)
		longCronVar := strings.Repeat("C", 254)
		cases := map[string]struct {
			yaml string
			want string
		}{
			"container 254-char key": {
				yaml: "name: shop\ncontainers:\n  web:\n    build: .\n    env:\n      " + longContainerVar + ": \"${secrets.S}\"\n",
				want: "containers: web: env: " + longContainerVar + ":",
			},
			"cron 254-char key": {
				yaml: "name: shop\ncontainers:\n  web:\n    build: .\ncron:\n  nightlyjob:\n    from: web\n    schedule: '0 3 * * *'\n    command: [run]\n    env:\n      " + longCronVar + ": \"${secrets.S}\"\n",
				want: "cron: nightlyjob: env: " + longCronVar + ":",
			},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				appIn(t, tc.yaml)
				var out bytes.Buffer
				env := fakeEnvFor(c, home, &out)
				env.Stdout = &out
				env.Orchestrator = nil
				env.Docker = docker
				beforeRuns := len(c.runs)
				err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
				if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "253") {
					t.Fatalf("deploy = %v, want %q and 253", err, tc.want)
				}
				if out.Len() != 0 || len(c.runs) != beforeRuns {
					t.Errorf("refused deploy printed %q or ran SSH %v", out.String(), c.runs[beforeRuns:])
				}
				if _, err := os.Stat(filepath.Join(dockerDir, "builds")); err == nil {
					t.Errorf("refused deploy started a build")
				}
			})
		}
	})

	t.Run("refuses invalid resolved healthcheck host before dialing cluster or unlocking secrets", func(t *testing.T) {
		c, home := deployingProd(t)
		withDomain(t, c, home, "c1.example.com")
		docker, dockerDir := fakeDocker(t)
		appIn(t, `name: shop
containers:
  web:
    build: .
    port: 8080
    healthcheck:
      path: /up
      host: "https://${proxy.site.host}"
    env:
      K: "${secrets.MISSING_KEY}"
proxy:
  site: {default_host: true, to: web}
`)
		setupCalls := len(c.orch.made(""))
		beforeRuns := len(c.runs)
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stdout = &out
		env.Docker = docker
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if err == nil || !strings.Contains(err.Error(), "containers: web: healthcheck: host:") {
			t.Fatalf("deploy = %v, want healthcheck.host refusal", err)
		}
		if len(c.runs) != beforeRuns || !slices.Equal(c.orch.made("")[setupCalls:], []string{"Check shop"}) {
			t.Errorf("refused deploy ran SSH %v or calls %q", c.runs[beforeRuns:], c.orch.made("")[setupCalls:])
		}
		if _, err := os.Stat(filepath.Join(dockerDir, "builds")); err == nil {
			t.Errorf("refused deploy started a build")
		}
	})

	t.Run("post-unlock CheckOnCluster receives unlocked secrets before builds", func(t *testing.T) {
		c, home := deployingProd(t)
		key := filepath.Join(home, "id_ed25519")
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		storePath := filepath.Join(prodDir(t, home).Path, "secrets", "acme", "main", "shop.enc.yaml")
		store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put("API_KEY", secretstore.Secret{Value: "unlocked-value-42"}); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(); err != nil {
			t.Fatal(err)
		}
		docker, _ := fakeDocker(t)
		appIn(t, "name: shop\ncontainers:\n  web:\n    build: .\n    env:\n      API_KEY: \"${secrets.API_KEY}\"\n")
		var checkValues []string
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stdout = &out
		env.Docker = docker
		env.Orchestrator = func(orchestrator.Host) orchestrator.Orchestrator {
			return checkingOnClusterApp{
				Orchestrator: c.orch,
				check: func(app model.App) error {
					val := app.Containers[0].Env["API_KEY"].Value
					checkValues = append(checkValues, val)
					if val == "unlocked-value-42" {
						return errors.New("secret/env-container-web-deadbeef0123 already exists with different data")
					}
					return nil
				},
			}
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"})
		if err == nil || !strings.Contains(err.Error(), "different data") {
			t.Fatalf("deploy = %v, want post-unlock CheckOnCluster refusal", err)
		}
		if !slices.Equal(checkValues, []string{"", "unlocked-value-42"}) {
			t.Errorf("CheckOnCluster API_KEY values = %q, want [\"\" \"unlocked-value-42\"]", checkValues)
		}
		if len(c.orch.deployed) != 0 {
			t.Errorf("post-unlock CheckOnCluster refusal still deployed app")
		}
	})

	t.Run("env merge remaps slash store keys clears staging secret shares store key inherits into cron and handles empty secret", func(t *testing.T) {
		c, home := deployingProd(t)
		withDomain(t, c, home, "c1.example.com")
		key := filepath.Join(home, "id_ed25519")
		editorWriting(t, "\"shop/prod/shared\":\n  value: \"val_${environment}$$1\"\n")
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "edit", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		storePath := filepath.Join(prodDir(t, home).Path, "secrets", "acme", "main", "shop.enc.yaml")
		store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put("EMPTY_SEC", secretstore.Secret{Value: ""}); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(); err != nil {
			t.Fatal(err)
		}
		app := t.TempDir()
		writeApp(t, app, `name: shop
secrets:
  A: STAGING_A
  STAGING_ONLY: STAGING_ONLY_KEY
containers:
  web:
    image: nginx:1
    port: 80
    env:
      ONE: "${secrets.A}"
      TWO: "prefix-${secrets.B}"
      EMPTY: "${secrets.EMPTY_SEC}"
      STAGE: "${secrets.STAGING_ONLY}"
cron:
  nightly:
    from: web
    schedule: "0 3 * * *"
    command: ["run"]
`)
		t.Chdir(app)
		if err := os.WriteFile(filepath.Join(app, "app.prod.yaml"), []byte(`secrets:
  A: "shop/prod/shared"
  B: "shop/prod/shared"
  STAGING_ONLY: null
containers:
  web:
    env:
      STAGE: null
`), 0o644); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		env.Stdout = &stdout
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "prod"}); err != nil {
			t.Fatalf("deploy prod: %v\n%s", err, stderr.String())
		}
		if !strings.Contains(stderr.String(), "  Secrets: A -> shop/prod/shared, B -> shop/prod/shared, EMPTY_SEC\n") {
			t.Errorf("plan missing expected remapped secrets:\n%s", stderr.String())
		}
		deployed := c.orch.deployed["shop"]
		wantEnv := map[string]model.Value{
			"ONE":   {Value: "val_${environment}$$1", Secret: true},
			"TWO":   {Value: "prefix-val_${environment}$$1", Secret: true},
			"EMPTY": {Value: "", Secret: true},
		}
		if !maps.Equal(deployed.Containers[0].Env, wantEnv) {
			t.Errorf("container env = %+v, want %+v", deployed.Containers[0].Env, wantEnv)
		}
		if !maps.Equal(deployed.Cron[0].Env, wantEnv) {
			t.Errorf("cron inherited env = %+v, want %+v", deployed.Cron[0].Env, wantEnv)
		}
	})

	t.Run("logs and deploy --remove work without cluster domain or secret store on wired deploy file", func(t *testing.T) {
		c, home := deployingProd(t)
		withDomain(t, c, home, "c1.example.com")
		key := filepath.Join(home, "id_ed25519")
		editorWriting(t, "SHOP_TOK:\n  value: s3cr3t\n")
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "edit", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		appIn(t, `name: shop
secrets:
  TOK: SHOP_TOK
containers:
  web:
    image: nginx:1
    port: 80
    env:
      URL: "https://${proxy.site.host}/?t=${secrets.TOK}"
proxy:
  site: {default_host: true, to: web}
`)
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stdout = &out
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
			t.Fatalf("deploy: %v\n%s", err, out.String())
		}
		out.Reset()
		if _, stderr, err := setClusterDomain(t, t.Context(), c, home, ""); err != nil {
			t.Fatalf("clear cluster domain: %v\n%s", err, stderr)
		}
		if err := os.Remove(filepath.Join(prodDir(t, home).Path, "secrets", "acme", "main", "shop.enc.yaml")); err != nil {
			t.Fatal(err)
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "logs"}); err != nil {
			t.Fatalf("logs without domain or store: %v", err)
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y"}); err != nil {
			t.Fatalf("deploy --remove without domain or store: %v", err)
		}
		if c.apps["shop"] != nil {
			t.Errorf("shop still present after deploy --remove")
		}
	})

	t.Run("cluster domain change updates wired app on redeploy and domain removal refuses redeploy before connecting", func(t *testing.T) {
		c, home := deployingProd(t)
		withDomain(t, c, home, "c1.example.com")
		appIn(t, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
    healthcheck:
      path: /up
      host: "${proxy.site.host}"
    env:
      URL: "https://${proxy.site.host}"
proxy:
  site: {default_host: true, to: web}
`)
		mustRun(t, c, home, "deploy")
		if got := c.orch.deployed["shop"].Containers[0].Env["URL"].Value; got != "https://shop-site.c1.example.com" {
			t.Fatalf("initial URL = %q", got)
		}
		withDomain(t, c, home, "c2.example.com")
		mustRun(t, c, home, "deploy")
		got := c.orch.deployed["shop"].Containers[0]
		if got.Env["URL"].Value != "https://shop-site.c2.example.com" || got.Healthcheck.Host != "shop-site.c2.example.com" {
			t.Fatalf("after domain change redeploy: env=%+v hc=%+v", got.Env, got.Healthcheck)
		}
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stdout = &out
		if _, stderr, err := setClusterDomain(t, t.Context(), c, home, ""); err != nil {
			t.Fatalf("clear cluster domain: %v\n%s", err, stderr)
		}
		beforeRuns := len(c.runs)
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if err == nil || !strings.Contains(err.Error(), "needs a cluster domain") {
			t.Fatalf("redeploy after domain removal = %v, want domain refusal", err)
		}
		if len(c.runs) != beforeRuns {
			t.Errorf("refused redeploy dialed SSH: %v", c.runs[beforeRuns:])
		}
	})
}

func TestDeployWiredDefaultHostAndRemappedSecretDriftBetweenConfirmAndLock(t *testing.T) {
	t.Run("pre-plan remote pull updates domain before Resolve", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			initialDom    string
			remoteDom     string
			wantErrSubstr string
		}{
			{"remote adds domain", "", "c1.example.com", ""},
			{"remote removes domain", "c1.example.com", "", "needs a cluster domain"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c, home := prodWithANode(t)
				if tc.initialDom != "" {
					withDomain(t, c, home, tc.initialDom)
				}
				remote := withRemote(t, c, home)
				other := filepath.Join(t.TempDir(), "other")
				git(t, home, "clone", "--quiet", remote, other)
				git(t, other, "config", "user.name", "Other")
				git(t, other, "config", "user.email", "other@example.com")
				d, err := clusterdir.Open(other)
				if err != nil {
					t.Fatal(err)
				}
				if err := d.SetDomain(tc.remoteDom); err != nil {
					t.Fatal(err)
				}
				git(t, other, "commit", "--quiet", "-am", "update domain")
				git(t, other, "push", "--quiet")
				if err := c.orch.Fake.ServeDefaultHostsUnder(t.Context(), tc.remoteDom); err != nil {
					t.Fatal(err)
				}
				if tc.remoteDom != "" {
					if err := c.orch.Fake.ServeConsoleAt(t.Context(), clusterdir.ConsoleHost(tc.remoteDom)); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := c.orch.Fake.ServeConsoleAt(t.Context(), ""); err != nil {
						t.Fatal(err)
					}
				}
				testMutateServerState(t, c, home, func(rec *store.ClusterRecord) {
					rec.Domain = tc.remoteDom
				})

				appDir := t.TempDir()
				writeApp(t, appDir, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
    env:
      URL: "https://${proxy.site.host}"
proxy:
  site: {default_host: true, to: web}
`)
				t.Chdir(appDir)
				var out bytes.Buffer
				env := fakeEnvFor(c, home, &out)
				env.Stdout = &out
				err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
				if tc.wantErrSubstr == "" {
					if err != nil {
						t.Fatalf("deploy: %v\n%s", err, out.String())
					}
					if got := c.orch.deployed["shop"].Containers[0].Env["URL"].Value; got != "https://shop-site.c1.example.com" {
						t.Errorf("URL = %q", got)
					}
				} else {
					if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
						t.Fatalf("deploy = %v, want %q", err, tc.wantErrSubstr)
					}
				}
			})
		}
	})

	t.Run("wired default_host domain drift between confirmPlan and lock refuses with zero builds", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			newDomain string
		}{
			{"domain changed", "c2.example.com"},
			{"domain removed", ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c, home := prodWithANode(t)
				withDomain(t, c, home, "c1.example.com")
				remote := withRemote(t, c, home)
				docker, dockerDir := fakeDocker(t)

				appDir := t.TempDir()
				if err := os.WriteFile(filepath.Join(appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				writeApp(t, appDir, `name: shop
containers:
  web:
    build: .
    port: 80
    healthcheck:
      path: /up
      host: "${proxy.site.host}"
    env:
      URL: "https://${proxy.site.host}"
proxy:
  site: {default_host: true, to: web}
`)
				var asked bytes.Buffer
				pt := &probeTerminal{
					out: &asked,
					readLine: func() (string, error) {
						other := filepath.Join(t.TempDir(), "other")
						git(t, home, "clone", "--quiet", remote, other)
						git(t, other, "config", "user.name", "Other")
						git(t, other, "config", "user.email", "other@example.com")
						d, err := clusterdir.Open(other)
						if err != nil {
							t.Fatal(err)
						}
						if err := d.SetDomain(tc.newDomain); err != nil {
							t.Fatal(err)
						}
						git(t, other, "commit", "--quiet", "-am", "drift domain")
						git(t, other, "push", "--quiet")
						return "y", nil
					},
				}
				t.Chdir(appDir)
				var stdout, stderr bytes.Buffer
				env := fakeEnvFor(c, home, &stderr)
				env.Stdout = &stdout
				env.Docker = docker
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) }
				err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
				if err == nil || !strings.Contains(err.Error(), "domain changed in the remote meanwhile; run again") {
					t.Fatalf("deploy = %v, want domain drift refusal\n%s", err, stderr.String())
				}
				if _, err := os.Stat(filepath.Join(dockerDir, "builds")); err == nil {
					t.Errorf("deploy started a build despite domain drift")
				}
				if _, deployed := c.orch.deployed["shop"]; deployed || c.locked {
					t.Errorf("deployed=%t locked=%t, want false/false", deployed, c.locked)
				}
			})
		}
	})

	t.Run("remapped secret rotation and store deletion between confirmPlan and lock refuse with zero builds", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			delete bool
		}{
			{"rotated", false},
			{"deleted", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c, home := prodWithANode(t)
				remote := withRemote(t, c, home)
				keyPath := filepath.Join(home, "id_ed25519")
				docker, dockerDir := fakeDocker(t)

				relStore := filepath.Join("secrets", "acme", "main", "shop.enc.yaml")
				if out, err := mooctl(t, home, home, "-c", "prod", "--key", keyPath, "secret", "init", "cluster:acme/main/shop"); err != nil {
					t.Fatalf("%v\n%s", err, out)
				}
				storePath := filepath.Join(prodDir(t, home).Path, relStore)
				store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: keyPath})
				if err != nil {
					t.Fatal(err)
				}
				if err := store.Put("SHOP_STRIPE", secretstore.Secret{Value: "old"}); err != nil {
					t.Fatal(err)
				}
				if err := store.Save(); err != nil {
					t.Fatal(err)
				}
				git(t, prodDir(t, home).Path, "add", relStore)
				git(t, prodDir(t, home).Path, "commit", "--quiet", "-m", "add secret")
				git(t, prodDir(t, home).Path, "push", "--quiet")

				appDir := t.TempDir()
				if err := os.WriteFile(filepath.Join(appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				writeApp(t, appDir, `name: shop
secrets:
  STRIPE: SHOP_STRIPE
containers:
  web:
    build: .
    env:
      AUTH: "Bearer ${secrets.STRIPE}"
`)
				var asked bytes.Buffer
				pt := &probeTerminal{
					out: &asked,
					readLine: func() (string, error) {
						other := filepath.Join(t.TempDir(), "other")
						git(t, home, "clone", "--quiet", remote, other)
						git(t, other, "config", "user.name", "Other")
						git(t, other, "config", "user.email", "other@example.com")
						if tc.delete {
							git(t, other, "rm", "--quiet", relStore)
						} else {
							s, err := secretstore.Unlock(filepath.Join(other, relStore), secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: keyPath})
							if err != nil {
								t.Fatal(err)
							}
							if err := s.Put("SHOP_STRIPE", secretstore.Secret{Value: "new"}); err != nil {
								t.Fatal(err)
							}
							if err := s.Save(); err != nil {
								t.Fatal(err)
							}
						}
						git(t, other, "commit", "--quiet", "-am", "change secrets")
						git(t, other, "push", "--quiet")
						return "y", nil
					},
				}
				t.Chdir(appDir)
				var stdout, stderr bytes.Buffer
				env := fakeEnvFor(c, home, &stderr)
				env.Stdout = &stdout
				env.Docker = docker
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) }
				err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", keyPath, "deploy"})
				if err == nil || !strings.Contains(err.Error(), "secrets changed in the remote meanwhile; run again") {
					t.Fatalf("deploy = %v, want secrets drift refusal\n%s", err, stderr.String())
				}
				if _, err := os.Stat(filepath.Join(dockerDir, "builds")); err == nil {
					t.Errorf("deploy started a build despite secret drift")
				}
				if _, deployed := c.orch.deployed["shop"]; deployed || c.locked {
					t.Errorf("deployed=%t locked=%t, want false/false", deployed, c.locked)
				}
			})
		}
	})
}

func TestDeployMultipleRoutesAndPathsPrintsAllURLsAndPlan(t *testing.T) {
	c, home := deployingProd(t)
	withDomain(t, c, home, "c1.example.com")
	docker, _ := fakeDocker(t)
	appIn(t, `name: shop
containers:
  api:
    image: nginx
    port: 3000
  web:
    image: nginx
    port: 8080
    healthcheck:
      path: /healthz
      host: www.shop.example.com
proxy:
  api:
    host: api.shop.example.com
    paths:
      /api: api
  preview:
    default_host: true
    to: web
  site:
    host: shop.example.com
    to: web
    paths:
      /api: api
  www:
    host: www.shop.example.com
    to: web
`)
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Stdout = &stdout
	env.Docker = docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "-y"}); err != nil {
		t.Fatalf("deploy: %v\n%s", err, stderr.String())
	}
	wantStdout := "Deployed shop to prod\n" +
		"URL: https://api.shop.example.com\n" +
		"URL: https://shop-preview.c1.example.com\n" +
		"URL: https://shop.example.com\n" +
		"URL: https://www.shop.example.com\n"
	if stdout.String() != wantStdout {
		t.Errorf("stdout =\n%s\nwant\n%s", stdout.String(), wantStdout)
	}
	wantRoutes := "  Routes:\n" +
		"    - api: api.shop.example.com (/api -> api)\n" +
		"    - preview: shop-preview.c1.example.com (default) -> web\n" +
		"    - site: shop.example.com (/ -> web, /api -> api)\n" +
		"    - www: www.shop.example.com -> web\n"
	if !strings.Contains(stderr.String(), wantRoutes) {
		t.Errorf("stderr plan missing formatted Routes:\n%s\nwant:\n%s", stderr.String(), wantRoutes)
	}
	gotApp := c.orch.deployed["shop"]
	if len(gotApp.Routes) != 4 || gotApp.Containers[1].Healthcheck == nil || gotApp.Containers[1].Healthcheck.Host != "www.shop.example.com" {
		t.Errorf("deployed app = %+v", gotApp)
	}

	t.Run("environment override, partial certificate warning, status, remove and reclaim", func(t *testing.T) {
		c2, home2 := deployingProd(t)
		withDomain(t, c2, home2, "c1.example.com")
		docker2, _ := fakeDocker(t)
		dir := t.TempDir()
		write := func(name, content string) {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		write("app.yaml", "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx\n    port: 8080\n    healthcheck: {path: /up, host: shop.example.com}\nproxy:\n  site: {host: shop.example.com, to: web}\n  www: {host: www.shop.example.com, to: web}\n")
		write("app.staging.yaml", "environment: staging\ncontainers:\n  web:\n    healthcheck: {host: www.staging.example.com}\nproxy:\n  site: {host: staging.example.com}\n  www: {host: www.staging.example.com}\n")
		t.Chdir(dir)
		var out, errBuf bytes.Buffer
		e := fakeEnvFor(c2, home2, &errBuf)
		e.Stdout = &out
		e.Docker = docker2
		e.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return certifying{Orchestrator: c2.orchestrator(h), err: &orchestrator.NoCertificateError{Why: map[string]string{"www.staging.example.com": "DNS record missing"}}}
		}
		if err := New(e).Run(t.Context(), []string{"mooctl", "deploy", "-y", "staging"}); err != nil {
			t.Fatalf("deploy staging: %v\n%s", err, errBuf.String())
		}
		if want := "Deployed shop to prod\nURL: https://staging.example.com\nURL: https://www.staging.example.com\n"; out.String() != want {
			t.Errorf("stdout =\n%s\nwant\n%s", out.String(), want)
		}
		if !strings.Contains(errBuf.String(), "Warning: www.staging.example.com") || strings.Contains(errBuf.String(), "Warning: staging.example.com") {
			t.Errorf("stderr warnings = %s", errBuf.String())
		}
		st := c2.orch.deployed["shop"]
		if !slices.Equal(st.Hosts(), []string{"staging.example.com", "www.staging.example.com"}) || st.Containers[0].Healthcheck == nil || st.Containers[0].Healthcheck.Host != "www.staging.example.com" {
			t.Errorf("deployed staging app = %+v", st)
		}

		e.Orchestrator = c2.orchestrator
		out.Reset()
		errBuf.Reset()
		if err := New(e).Run(t.Context(), []string{"mooctl", "cluster", "status"}); err != nil {
			t.Fatalf("cluster status: %v", err)
		}
		if !strings.Contains(out.String(), "staging.example.com, www.staging.example.com") {
			t.Errorf("cluster status missing both hosts:\n%s", out.String())
		}

		out.Reset()
		errBuf.Reset()
		if err := New(e).Run(t.Context(), []string{"mooctl", "deploy", "-y", "--remove", "staging"}); err != nil {
			t.Fatalf("deploy --remove staging: %v\n%s", err, errBuf.String())
		}

		appIn(t, "name: other\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {web: {host: www.staging.example.com, to: web}}\n")
		out.Reset()
		errBuf.Reset()
		if err := New(e).Run(t.Context(), []string{"mooctl", "deploy", "-y"}); err != nil {
			t.Fatalf("reclaim freed host after remove: %v\n%s", err, errBuf.String())
		}
	})
}

func TestDeployLogsAndRemoveVersionCompatibility(t *testing.T) {
	c, home := deployingProd(t)
	dir := t.TempDir()
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("app.yaml", "version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n")
	write("app.prod.yaml", "environment: prod\n")
	t.Chdir(dir)

	mustRun(t, c, home, "deploy", "prod")
	c.orch.Logged = map[model.AppRef]string{
		{Project: "acme", Environment: "prod", Name: "web"}: "[pod/web-1/web] hello\n",
	}

	write("app.yaml", "version: \"1.5\"\nproject: acme\nenvironment: main\nname: web\ndatabases: {db: {engine: postgres}}\ncontainers: {web: {image: nginx}}\n")
	write("app.prod.yaml", "environment: prod\ndatabases: {db: {size: 10Gi}}\n")

	before := len(c.orch.made(""))
	var out bytes.Buffer
	err := New(fakeEnvFor(c, home, &out)).Run(t.Context(), []string{"mooctl", "deploy", "-y", "prod"})
	wantUpgrade := `version: "1.5" requires a newer mooctl; this mooctl supports up to "1.0"`
	if err == nil || !strings.Contains(err.Error(), wantUpgrade) {
		t.Fatalf("deploy on 1.5 file = %v, want %q", err, wantUpgrade)
	}
	if calls := c.orch.made("")[before:]; len(calls) != 0 {
		t.Errorf("refused deploy on 1.5 file made orchestrator calls %q", calls)
	}

	stdout, _, err := logsOn(t.Context(), c, home, "prod")
	if err != nil || stdout != "[pod/web-1/web] hello\n" {
		t.Fatalf("logs on 1.5 file = %v, stdout = %q", err, stdout)
	}

	execCalled := false
	c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
		execCalled = true
		return nil
	}
	if err := New(fakeEnvFor(c, home, &bytes.Buffer{})).Run(t.Context(), []string{"mooctl", "exec", "prod", "--", "true"}); err != nil || !execCalled {
		t.Fatalf("exec on 1.5 file: called=%t err=%v", execCalled, err)
	}

	stdout, _, err = removing(t, c, home, "prod")
	if err != nil || stdout != "Removed web from prod\n" {
		t.Fatalf("deploy --remove on 1.5 file = %v, stdout = %q", err, stdout)
	}

	for name, tc := range map[string]struct {
		base, env, want string
		args            []string
	}{
		"major 2": {
			base: "version: \"2.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n",
			want: `version: "2.0" isn't a version this mooctl reads`,
		},
		"integer 1": {
			base: "version: 1\nproject: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n",
			want: `version: give a quoted "major.minor" string, such as "1.0"`,
		},
		"version in env file": {
			base: "version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n",
			env:  "version: \"1.0\"\nenvironment: prod\n",
			args: []string{"prod"},
			want: "app.prod.yaml: version: app.yaml gives it",
		},
	} {
		t.Run(name, func(t *testing.T) {
			write("app.yaml", tc.base)
			if tc.env != "" {
				write("app.prod.yaml", tc.env)
			}
			for _, cmdArgs := range [][]string{
				append([]string{"deploy", "-y"}, tc.args...),
				append([]string{"logs"}, tc.args...),
				append([]string{"exec"}, append(slices.Clone(tc.args), "--", "true")...),
				append([]string{"deploy", "--remove", "-y"}, tc.args...),
			} {
				var buf bytes.Buffer
				err := New(fakeEnvFor(c, home, &buf)).Run(t.Context(), append([]string{"mooctl", "-c", "prod"}, cmdArgs...))
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("%v = %v, want error containing %q", cmdArgs, err, tc.want)
				}
			}
		})
	}
}

func TestDeploySupportsComposeCommandsUserShorthandsNullClearingAndRefusesZeroReplicas(t *testing.T) {
	c, home := deployingProd(t)
	appDir := t.TempDir()
	for name, content := range map[string]string{
		"Dockerfile": "FROM scratch\n",
		"app.yaml": `version: "1.0"
project: acme
environment: staging
name: shop
containers:
  web:
    build: .
    port: 8080
    replicas: 3
    user: "1000:1000"
    entrypoint: [/bin/web]
    command: ["", --serve]
    healthcheck: /healthz
    pre_start:
      entrypoint: [bin/migrate]
      command: [--timeout, 30s]
      user: 0
    rolling: false
    stop_delay: 15
  debug:
    image: hashicorp/http-echo:1.0
    port: 5678
`,
		"app.prod.yaml": `environment: prod
containers:
  web:
    build: null
    image: ghcr.io/acme/web:2.0
    replicas: null
    user: null
    entrypoint: null
    command: [--prod]
    healthcheck: null
    pre_start: null
    rolling: null
    stop_delay: null
  debug: null
`,
		"app.zero.yaml": `containers:
  web:
    replicas: 0
`,
	} {
		if err := os.WriteFile(filepath.Join(appDir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(appDir)

	docker, _ := fakeDocker(t)
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Docker = docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("deploy base: %v\n%s", err, out.String())
	}
	gotBase := c.orch.deployed["shop"]
	if len(gotBase.Containers) != 2 || gotBase.Containers[0].Name != "debug" || gotBase.Containers[1].Name != "web" {
		t.Fatalf("base containers = %+v, want [debug web]", gotBase.Containers)
	}
	web := gotBase.Containers[1]
	if !slices.Equal(web.Entrypoint, []string{"/bin/web"}) || !slices.Equal(web.Command, []string{"", "--serve"}) {
		t.Errorf("base web entrypoint/command = %v / %v", web.Entrypoint, web.Command)
	}
	if web.User == nil || web.User.ID != 1000 || web.User.Group == nil || *web.User.Group != 1000 {
		t.Errorf("base web user = %+v, want 1000:1000", web.User)
	}
	if web.Healthcheck == nil || web.Healthcheck.Path != "/healthz" {
		t.Errorf("base web healthcheck = %+v, want path=/healthz", web.Healthcheck)
	}
	if web.PreStart == nil || !slices.Equal(web.PreStart.Entrypoint, []string{"bin/migrate"}) || !slices.Equal(web.PreStart.Command, []string{"--timeout", "30s"}) || web.PreStart.User == nil || web.PreStart.User.ID != 0 {
		t.Errorf("base web pre_start = %+v", web.PreStart)
	}

	out.Reset()
	if err := New(fakeEnvFor(c, home, &out)).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y", "prod"}); err != nil {
		t.Fatalf("deploy prod: %v\n%s", err, out.String())
	}
	gotProd := c.orch.deployed["shop"]
	wantProd := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "ghcr.io/acme/web:2.0", Port: 8080, Replicas: 1,
			Command: []string{"--prod"}, StopDelay: 5,
		}},
	}
	if !reflect.DeepEqual(gotProd, wantProd) {
		t.Errorf("prod deployed\n%+v\nwant\n%+v", gotProd, wantProd)
	}

	callsBefore := len(c.orch.made(""))
	out.Reset()
	err := New(fakeEnvFor(c, home, &out)).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y", "zero"})
	if err == nil || !strings.Contains(err.Error(), "containers: web: replicas: must be at least 1") {
		t.Fatalf("deploy zero = %v, want containers: web: replicas: must be at least 1", err)
	}
	if len(c.orch.made("")) != callsBefore {
		t.Errorf("deploy zero touched orchestrator: %v", c.orch.made("")[callsBefore:])
	}
}

func TestDeployRollbackGoldenAndFirstDeployNoRollback(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 8080\n")
	ref := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}

	c.orch.FailRollout = map[model.AppRef]error{ref: errors.New("shop isn't ready: container web: ImagePullBackOff")}
	var firstOut, firstErr bytes.Buffer
	env := fakeEnvFor(c, home, &firstOut)
	env.Stderr = &firstErr
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") {
		t.Fatalf("failed first deploy = %v, want ImagePullBackOff", err)
	}
	if strings.Contains(firstErr.String(), "Rolling back") {
		t.Errorf("failed first deploy should not show Rolling back:\n%s", firstErr.String())
	}

	c.orch.FailRollout = nil
	var okOut, okErr bytes.Buffer
	env = fakeEnvFor(c, home, &okOut)
	env.Stderr = &okErr
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("clean deploy v1: %v", err)
	}
	if strings.Contains(okErr.String(), "Rolling back") {
		t.Errorf("happy-path deploy showed Rolling back:\n%s", okErr.String())
	}

	if err := os.WriteFile("app.yaml", []byte("name: shop\nproject: acme\nenvironment: main\ncontainers:\n  web:\n    image: nginx:broken\n    port: 8080\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	c.orch.FailRollout = map[model.AppRef]error{ref: errors.New("shop isn't ready: container web: ImagePullBackOff")}
	var updOut, updErr bytes.Buffer
	env = fakeEnvFor(c, home, &updOut)
	env.Stderr = &updErr
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") {
		t.Fatalf("failed update deploy = %v, want ImagePullBackOff", err)
	}
	if updOut.Len() != 0 {
		t.Errorf("failed update printed stdout %q, want empty", updOut.String())
	}
	golden(t, "deploy-rollback.golden", updErr.String())

	c.orch.FailRollback = map[model.AppRef]error{ref: errors.New("rolling back shop: timeout")}
	var failRbOut, failRbErr bytes.Buffer
	env = fakeEnvFor(c, home, &failRbOut)
	env.Stderr = &failRbErr
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") || !strings.Contains(err.Error(), "rolling back shop: timeout") {
		t.Fatalf("failed rollback deploy = %v, want joined rollout and rollback errors", err)
	}
	if failRbOut.Len() != 0 {
		t.Errorf("failed rollback printed stdout %q, want empty", failRbOut.String())
	}
	if !strings.Contains(failRbErr.String(), "Rolling back shop...") {
		t.Errorf("failed rollback stderr missing Rolling back shop...:\n%s", failRbErr.String())
	}

	c.orch.FailRollout = nil
	c.orch.FailRollback = nil
	var sawLockChan bool
	var sawLockSurviveWithoutCancel bool
	c.orch.onDeploy = func(ctx context.Context) error {
		ch := orchestrator.LockLost(ctx)
		sawLockChan = ch != nil
		sawLockSurviveWithoutCancel = orchestrator.LockLost(context.WithoutCancel(ctx)) == ch && ch != nil
		return orchestrator.ErrLockLost
	}
	var lockOut, lockErr bytes.Buffer
	env = fakeEnvFor(c, home, &lockOut)
	env.Stderr = &lockErr
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), orchestrator.ErrLockLost.Error()) {
		t.Fatalf("lock-lost deploy = %v, want ErrLockLost", err)
	}
	if !sawLockChan || !sawLockSurviveWithoutCancel {
		t.Errorf("hold() did not attach WithLock channel surviving WithoutCancel (saw=%v, survived=%v)", sawLockChan, sawLockSurviveWithoutCancel)
	}
	if strings.Contains(lockErr.String(), "Rolling back") {
		t.Errorf("lock-lost deploy emitted Rolling back:\n%s", lockErr.String())
	}
}
