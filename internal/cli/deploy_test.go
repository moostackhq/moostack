package cli

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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

func writeApp(t *testing.T, dir, deployFile string) {
	t.Helper()
	for name, content := range map[string]string{"deploy.yaml": "project: acme\nenvironment: main\n" + deployFile, "deploy.prod.yaml": ""} {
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
	server := httptest.NewServer(ggcrregistry.New())
	t.Cleanup(server.Close)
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
		"an environment's file that joins them to kube-public-web": {
			"project: kube\nenvironment: prod\nname: web\ncontainers: {web: {image: busybox}}\n",
			"other",
			`project, environment and name: "kube-public-web" is a namespace of the cluster's own`,
		},
	} {
		t.Run(why, func(t *testing.T) {
			c, home := deployingProd(t)
			dir := t.TempDir()
			for name, content := range map[string]string{"deploy.yaml": tc.file, "deploy.other.yaml": "environment: public\n"} {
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
		head + "containers: {web: {image: nginx}}\nmanifests: k8s\n": filepath.Join(app, "deploy.yaml") + ": yaml: unmarshal errors:\n  line 5: field manifests not found in type deployfile.file",
		head + "chart: chart\n": filepath.Join(app, "deploy.yaml") + ": yaml: unmarshal errors:\n  line 4: field chart not found in type deployfile.file",
		head:                    filepath.Join(app, "deploy.yaml") + ": give at least one container or cron job",
	} {
		if err := os.WriteFile(filepath.Join(app, "deploy.yaml"), []byte(file), 0o644); err != nil {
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
	if err := os.WriteFile(filepath.Join(app, "deploy.yaml"), []byte(head+"chart: chart\nmanifests: k8s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out := mustRun(t, c, home, "logs"); !strings.Contains(out, "web-1 web: running") {
		t.Errorf("logs from a deploy file with a chart and manifests printed:\n%s", out)
	}
	if out := mustRun(t, c, home, "deploy", "--remove"); !strings.Contains(out, "Removed web from prod") || c.apps["web"] != nil {
		t.Errorf("deploy --remove from a deploy file with a chart and manifests printed:\n%s\nand left the app: %t", out, c.apps["web"] != nil)
	}
}

func TestDeployRefusesWhatTheOrchestratorCantRunBeforeAnythingElse(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\nsecrets: [NOT_IN_THE_STORE]\n")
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
		"name: shop\ncontainers:\n  api: {build: {dockerfile: .}, port: 3000, replicas: 2}\n  cache: {image: \"valkey/valkey:8\", command: [valkey, --save], env: {LEVEL: info, PASSWORD: {secret: B}}}\n" +
			"  db:\n    image: mariadb\n    port: 3306\n    stop_delay: 0\n    volumes: {data: /var/lib/mysql}\n    healthcheck: {command: [healthcheck.sh]}\n" +
			"  bot:\n    image: bot\n    replicas: 2\n    rolling: false\n" +
			"  web:\n    image: drupal\n    port: 80\n    volumes: {files: /files}\n    rolling: true\n    healthcheck: {path: /up}\n    env: {TOKEN: {secret: A}}\n" +
			"    pre_start: {command: [install], user: \"33:34\"}\n" +
			"cron:\n  tidy: {from: web, schedule: \"0 3 * * *\", entrypoint: [/bin/sh, -c], command: [drush, cron], user: 33}\n  mail: {from: api, schedule: \"* * * * *\", command: [mail]}\n  report: {build: ., schedule: \"0 4 * * *\", env: {KEY: {secret: B}}}\n" +
			"proxy:\n  api: {host: api.example.com, to: api}\n" +
			"secrets: [B, A]\n": {
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{
				{Name: "api", Image: "moostack.local/acme/main/shop/api", Port: 3000, Replicas: 2, StopDelay: 5},
				{Name: "bot", Image: "bot", Replicas: 2, Strategy: model.StrategyRecreate},
				{Name: "cache", Image: "valkey/valkey:8", Command: []string{"valkey", "--save"}, Replicas: 1, Env: map[string]model.Value{"LEVEL": {Value: "info"}, "PASSWORD": {Secret: "B"}}},
				{Name: "db", Image: "mariadb", Port: 3306, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/var/lib/mysql"}}, Healthcheck: &model.Healthcheck{Command: []string{"healthcheck.sh"}}},
				{
					Name: "web", Image: "drupal", Port: 80, Replicas: 1, StopDelay: 5, Strategy: model.StrategyRolling,
					Env:         map[string]model.Value{"TOKEN": {Secret: "A"}},
					Volumes:     []model.Volume{{Name: "files", Path: "/files"}},
					Healthcheck: &model.Healthcheck{Path: "/up"},
					PreStart:    &model.Command{Command: []string{"install"}, User: &model.User{ID: 33, Group: new(int64(34))}},
				},
			},
			Cron: []model.Cron{
				{Name: "mail", Image: "moostack.local/acme/main/shop/api", Schedule: "* * * * *", Command: []string{"mail"}},
				{Name: "report", Image: "moostack.local/acme/main/shop/cron/report", Schedule: "0 4 * * *", Env: map[string]model.Value{"KEY": {Secret: "B"}}},
				{Name: "tidy", Image: "drupal", Schedule: "0 3 * * *", Entrypoint: []string{"/bin/sh", "-c"}, Command: []string{"drush", "cron"}, User: &model.User{ID: 33}, Env: map[string]model.Value{"TOKEN": {Secret: "A"}}, Volumes: []model.Volume{{Name: "files", Path: "/files"}}},
			},
			Routes: []model.Route{
				{Name: "api", Host: "api.example.com", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
			},
			Secrets: map[string]string{"A": "", "B": ""},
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
	if out, err := mooctl(t, home, home, "-c", "prod", "--ssh-key", key, "secret", "edit"); err != nil {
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
    env: {GREETING: {secret: GREETING}, HELLO: {secret: GREETING}, HOST: *host, WORKERS: 4}
secrets: [GREETING]
`)
	t.Chdir(app)
	c.unissued = "api.example.com"
	c.servicesDown, c.servicesComeUp = true, true
	setup := len(c.orch.made(""))

	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &stdout, &stderr, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--ssh-key", key, "deploy", "-y"}); err != nil {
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
				"GREETING": {Secret: "GREETING"}, "HELLO": {Secret: "GREETING"}, "HOST": {Value: "shop.example.com"}, "WORKERS": {Value: "4"},
			}},
		},
		Routes: []model.Route{
			{Name: "api", Host: "api.example.com", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
			{Name: "web", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
		Secrets: map[string]string{"GREETING": "hello"},
	}
	if got := c.orch.deployed["shop"]; !reflect.DeepEqual(got, want) {
		t.Errorf("the app deployed was\n%+v, want\n%+v", got, want)
	}
	if calls, want := c.orch.made("")[setup:], []string{"Check shop", "CheckOnCluster shop", "Apps", "Apps", "CheckOnCluster shop", "Nodes", "Deploy shop", "Certificate shop api.example.com shop.example.com"}; !slices.Equal(calls, want) {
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
	if want := "Waiting for certificates...\n  api.example.com: requested\n  web.example.com: requested\n"; !strings.HasSuffix(stderr.String(), want) {
		t.Errorf("the interrupted deploy said %q, want %q at its end", stderr.String(), want)
	}
}

func TestADeployWhoseLockIsLostEndsWithThatAsItsCause(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	c.orch.onDeploy = func(ctx context.Context) error {
		c.lock.Close()
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(10 * time.Second):
			return errors.New("the deploy's context didn't end with its lock")
		}
	}
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &stdout, &stderr
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || err.Error() != "the connection that holds the operation lock dropped" {
		t.Errorf("deploy: %v, want the lost lock", err)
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

	c.locked = true
	if out, err := onFake(t, c, home, "deploy", "-y"); err == nil || !strings.Contains(err.Error(), "another mooctl operation") {
		t.Errorf("deploy = %v\n%s", err, out)
	}
	if out, err := onFake(t, c, home, "deploy", "--remove", "-y", "prod"); err == nil || !strings.Contains(err.Error(), "another mooctl operation") {
		t.Errorf("deploy --remove = %v\n%s", err, out)
	}
	if got := len(c.orch.made("Deploy")); got != deploys || c.apps["web"] == nil {
		t.Errorf("the cluster changed while another operation ran: %d deploys more, apps %v", got-deploys, c.apps)
	}
	c.locked = false
	mustRun(t, c, home, "deploy")
	if c.locked {
		t.Error("deploy kept the lock")
	}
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
		"deploy.yaml": `project: shop
environment: main
name: web
containers:
  web:    {image: nginx, port: 80, env: {PLACE: anywhere, TIER: web}}
  worker: {image: nginx, command: [bin/worker, --slow]}
`,
		"deploy.prod.yaml": `containers:
  web:    {replicas: 3, env: {PLACE: prod}}
  worker: {replicas: 2, command: [bin/worker]}
proxy:
  web: {host: shop.example.com, to: web}
`,
		"deploy.staging.yaml": `proxy:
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
	refuses([]string{"dev"}, "there is no deploy.dev.yaml here")
	refuses([]string{"web"}, "there is no deploy.web.yaml here")
	refuses([]string{"Prod"}, `environment: "Prod" may hold only lowercase letters, digits and hyphens`)
	refuses([]string{"../prod"}, `environment: "../prod" may hold only lowercase letters, digits and hyphens`)
	refuses([]string{""}, "the environment named is empty")
	refuses([]string{"prod", "staging"}, "mooctl deploy takes 1 argument, not 2; see --help")

	os.WriteFile("deploy.dev.yaml", []byte("project: shop\nenvironment: main\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "deploy.dev.yaml")+": project: deploy.yaml gives it")
	deploys(nil, plain)
	os.WriteFile("deploy.dev.yaml", []byte("proxy: {web: , worker: {host: w.example.com, to: worker}}\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "deploy.yaml")+" with deploy.dev.yaml: proxy: worker: to: container worker has no port")
	os.WriteFile("deploy.dev.yaml", []byte("cluster: ''\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "deploy.dev.yaml")+": cluster: a deploy file doesn't name a cluster; pass -c <cluster ref> or run mooctl cluster use <cluster ref>")
	os.WriteFile("deploy.dev.yaml", []byte("cluster: nowhere\n"), 0o644)
	refuses([]string{"dev"}, filepath.Join(app, "deploy.dev.yaml")+": cluster: a deploy file doesn't name a cluster; pass -c <cluster ref> or run mooctl cluster use <cluster ref>")

	os.WriteFile("deploy.yaml", []byte("name: web\ncontainers: {web: {image: nginx}}\n"), 0o644)
	refuses(nil, filepath.Join(app, "deploy.yaml")+": project: give the project the app belongs to")
	refuses([]string{"prod"}, filepath.Join(app, "deploy.yaml")+": project: give the project the app belongs to")
	t.Chdir(home)
	refuses(nil, "there is no deploy.yaml here; run mooctl deploy in the app's directory")
	refuses([]string{"prod"}, "there is no deploy.yaml here; run mooctl deploy in the app's directory")

	golden(t, "deploy-environments.golden", strings.ReplaceAll(strings.ReplaceAll(transcript.String(), app, "<app>"), home, "<home>"))
}

func TestADeployLogsAndARemovalUseTheActiveClusterOrCFlag(t *testing.T) {
	c, home := deployingProd(t)
	if out, err := mooctl(t, home, home, "--ssh-key", filepath.Join(home, "id_ed25519"), "cluster", "init", "other"); err != nil {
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
	for _, command := range []string{"deploy", "logs"} {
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
	if _, stderr, err := domainOn(t, t.Context(), c, home, "-y", domain); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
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
		"Check shop", "CheckOnCluster shop", "Apps", "Apps", "CheckOnCluster shop", "Deploy shop",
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
			domain: longDomain, refused: one(long[:20], "web"), opened: true,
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
			domain: "c1.example.com", opened: true,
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
				want = append(want, "CheckOnCluster "+appNameOf(tc.refused))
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

func TestDeployChecksTheAppOnTheClusterOnceUnderTheOperationLock(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, asksForDefaultHosts)
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	checked, locked := 0, false
	env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
		return checkingOnCluster{c.orchestrator(h), func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			checked++
			locked = c.locked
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
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	c.onLock = func() {
		if err := prodDir(t, home).SetDomain("c1.example.com"); err != nil {
			t.Error(err)
		}
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err == nil || !strings.Contains(err.Error(), "domain changed") {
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
	said, early := "", ""
	c.orch.onCertificate = func() {
		_, said, _ = strings.Cut(stderr.String(), "Waiting for certificates")
		early += stdout.String()
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatal(err)
	}
	if want := "...\n  shop-api.c1.example.com: requested\n  shop.example.com: requested\n  shop-web.c1.example.com: requested\n"; said != want {
		t.Errorf("as the certificates were waited for the step said %q, want %q", said, want)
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
	for name, tc := range map[string]struct {
		err              error
		want, wantStdout string
	}{
		"the time is up":           {&orchestrator.NoCertificateError{Why: map[string]string{"api.example.com": "the challenge is pending"}}, "interrupted", "Deployed web to prod\n"},
		"every certificate issued": {nil, "", "Deployed web to prod\nURL: https://api.example.com\nURL: https://web.example.com\n"},
	} {
		c, home := deployingProd(t)
		appIn(t, twoHosts)
		ctx, interrupt := context.WithCancelCause(t.Context())
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stdout)
		env.Stderr = &stderr
		env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return certifying{Orchestrator: c.orchestrator(h), err: tc.err, before: func() { interrupt(errors.New("interrupted")) }}
		}
		err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if (tc.want == "") != (err == nil) || err != nil && err.Error() != tc.want {
			t.Errorf("a deploy interrupted with %s: %v, want %q", name, err, tc.want)
		}
		if stdout.String() != tc.wantStdout || strings.Contains(stderr.String(), "Warning") {
			t.Errorf("a deploy interrupted with %s printed %q and said %q, want %q and no warning", name, stdout.String(), stderr.String(), tc.wantStdout)
		}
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
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &stdout, &stderr
	file := filepath.Join(prodDir(t, home).Path, clusterdir.FileName)
	c.onLock = func() {
		if err := os.WriteFile(file, []byte("ref: prod\n"), 0o644); err != nil {
			t.Error(err)
		}
	}
	setup := len(c.orch.made(""))
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "no k3s version") {
		t.Errorf("mooctl deploy: %v, want the cluster file's error", err)
	}
	if calls := c.orch.made("")[setup:]; c.locked || stdout.Len() != 0 || len(c.orch.deployed) != 0 || !slices.Equal(calls, []string{"Check web", "CheckOnCluster web", "Apps"}) {
		t.Errorf("after it: the operation lock held: %t, standard output %q, %d apps, and the calls %q; want the lock free, nothing printed or deployed, and no locked check", c.locked, stdout.String(), len(c.orch.deployed), calls)
	}
}

type losingTheLock struct {
	orchestrator.Orchestrator
	c           *fakeCluster
	check, cert bool
}

func (o losingTheLock) lose(ctx context.Context) error {
	o.c.lock.Close()
	select {
	case <-ctx.Done():
		return nil
	case <-time.After(10 * time.Second):
		return errors.New("the context didn't end with its lock")
	}
}

func (o losingTheLock) CheckOnCluster(ctx context.Context, app model.App) error {
	if o.check && o.c.locked {
		if err := o.lose(ctx); err != nil {
			return err
		}
	}
	return o.Orchestrator.CheckOnCluster(ctx, app)
}

func (o losingTheLock) Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	if o.cert {
		if err := o.lose(ctx); err != nil {
			return err
		}
	}
	return o.Orchestrator.Certificate(ctx, app, hosts, tell)
}

func TestADeployWhoseLockIsLostWhileItChecksTheClusterOrWaitsForACertificateEndsWithThat(t *testing.T) {
	for phase, want := range map[string]string{"the check on the cluster": "", "a wait for a certificate": "Deployed web to prod\n"} {
		c, home := deployingProd(t)
		appIn(t, twoHosts)
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &stdout, &stderr
		env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return losingTheLock{Orchestrator: c.orchestrator(h), c: c, check: want == "", cert: want != ""}
		}
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if err == nil || err.Error() != errLockLost.Error() || stdout.String() != want || strings.Contains(stderr.String(), "Warning") {
			t.Errorf("a deploy whose lock is lost in %s: %v, printed %q and said %q; want the lost lock, %q and no warning", phase, err, stdout.String(), stderr.String(), want)
		}
		if (len(c.orch.deployed) == 0) != (want == "") {
			t.Errorf("a deploy whose lock is lost in %s left %d apps deployed", phase, len(c.orch.deployed))
		}
	}
}

func TestDeployRefusesAnAppThatWouldTakeWhatIsAnothersBeforeAnythingIsBuilt(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	in := func(project, environment, app, container string) {
		t.Helper()
		at := t.TempDir()
		for name, content := range map[string]string{
			"Dockerfile":  "FROM scratch\n",
			"deploy.yaml": "project: " + project + "\nenvironment: " + environment + "\nname: " + app + "\ncontainers: {" + container + ": {build: {dockerfile: .}, port: 80}}\n",
		} {
			if err := os.WriteFile(filepath.Join(at, name), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		t.Chdir(at)
	}
	pushed := func() string {
		t.Helper()
		response, err := http.Get("http://" + c.registry + "/v2/_catalog")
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
		if calls, want := c.orch.made("")[setup:], []string{"Check " + tc.app, "CheckOnCluster " + tc.app}; !slices.Equal(calls, want) {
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
	if out, err := mooctl(t, home, home, "--ssh-key", key, "cluster", "init", "staging"); err != nil {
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
	appIn(t, "name: shop\nsecrets: [DB_PASS]\ncontainers: {web: {image: nginx, env: {DB_PASS: {secret: DB_PASS}}}}\n")
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Stdout = &stdout
	env.Docker = docker
	err := New(env).Run(t.Context(), []string{"mooctl", "--ssh-key", filepath.Join(home, "id_ed25519"), "deploy", "-y"})
	want := "the secret store of prod has no secret DB_PASS; add it with mooctl -c prod secret edit"
	if err == nil || err.Error() != want {
		t.Errorf("deploy with missing secret = %v, want %q", err, want)
	}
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
		write("deploy.yaml", "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx\n    port: 8080\n    healthcheck: {path: /up, host: shop.example.com}\nproxy:\n  site: {host: shop.example.com, to: web}\n  www: {host: www.shop.example.com, to: web}\n")
		write("deploy.staging.yaml", "environment: staging\ncontainers:\n  web:\n    healthcheck: {host: www.staging.example.com}\nproxy:\n  site: {host: staging.example.com}\n  www: {host: www.staging.example.com}\n")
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
	write("deploy.yaml", "version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n")
	write("deploy.prod.yaml", "environment: prod\n")
	t.Chdir(dir)

	mustRun(t, c, home, "deploy", "prod")
	c.orch.Logged = map[model.AppRef]string{
		{Project: "acme", Environment: "prod", Name: "web"}: "[pod/web-1/web] hello\n",
	}

	write("deploy.yaml", "version: \"1.5\"\nproject: acme\nenvironment: main\nname: web\ndatabases: {db: {engine: postgres}}\ncontainers: {web: {image: nginx}}\n")
	write("deploy.prod.yaml", "environment: prod\ndatabases: {db: {size: 10Gi}}\n")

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
			want: "deploy.prod.yaml: version: deploy.yaml gives it",
		},
	} {
		t.Run(name, func(t *testing.T) {
			write("deploy.yaml", tc.base)
			if tc.env != "" {
				write("deploy.prod.yaml", tc.env)
			}
			for _, cmdArgs := range [][]string{
				append([]string{"deploy", "-y"}, tc.args...),
				append([]string{"logs"}, tc.args...),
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
		"deploy.yaml": `version: "1.0"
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
		"deploy.prod.yaml": `environment: prod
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
		"deploy.zero.yaml": `containers:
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
