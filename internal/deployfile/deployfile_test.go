package deployfile_test

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/quick"

	"gopkg.in/yaml.v3"

	"github.com/moostackhq/moostack/internal/deployfile"
)

func appFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	all := map[string]string{
		"Dockerfile":       "FROM scratch\n",
		"deploy/app.yaml":  "kind: ConfigMap\n",
		"chart/Chart.yaml": "name: web\n",
	}
	maps.Copy(all, files)
	for name, data := range all {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func appDir(t *testing.T, content string) string {
	t.Helper()
	return appFiles(t, map[string]string{deployfile.FileName: "project: acme\nenvironment: main\n" + content})
}

func TestReadContainers(t *testing.T) {
	dir := appDir(t, `version: 1
name: shop
cluster: acme/prod
containers:
  web:
    build: {dockerfile: .}
    port: 8080
    host: &host shop.example.com
    replicas: 2
    env:
      HOST: *host
      WORKERS: 4
      DEBUG: true
      EMPTY: ""
      DB_URL: {secret: DB_URL}
      DATABASE: {secret: DB_URL}
  jobs:
    build: {railpack: .}
    command: [bin/jobs, --queue, mail]
  cache:
    image: valkey/valkey:8
    port: 6379
secrets: [GREETING, DB_URL]
`)
	app, err := deployfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if app.Project != "acme" || app.Environment != "main" || app.Cluster != "acme/prod" || app.Name != "shop" || app.Manifests != "" || app.Chart != "" || app.Dir != dir {
		t.Errorf("app = %+v", app)
	}
	if strings.Join(app.Secrets, ",") != "GREETING,DB_URL" {
		t.Errorf("secrets = %v", app.Secrets)
	}
	if len(app.Containers) != 3 {
		t.Fatalf("containers = %+v", app.Containers)
	}
	cache, jobs, web := app.Containers[0], app.Containers[1], app.Containers[2]
	if cache.Name != "cache" || cache.Image != "valkey/valkey:8" || cache.Build != nil || cache.Port != 6379 || cache.Host != "" || cache.Replicas != 1 || cache.Command != nil {
		t.Errorf("cache = %+v", cache)
	}
	if jobs.Name != "jobs" || jobs.Image != "" || jobs.Build == nil || jobs.Build.Railpack != dir || jobs.Port != 0 || jobs.Replicas != 1 || strings.Join(jobs.Command, " ") != "bin/jobs --queue mail" {
		t.Errorf("jobs = %+v", jobs)
	}
	if web.Name != "web" || web.Build == nil || web.Build.Dockerfile != dir || web.Port != 8080 || web.Host != "shop.example.com" || web.Replicas != 2 {
		t.Errorf("web = %+v", web)
	}
	env := map[string]deployfile.Value{
		"HOST": {Value: "shop.example.com"}, "WORKERS": {Value: "4"}, "DEBUG": {Value: "true"}, "EMPTY": {},
		"DB_URL": {Secret: "DB_URL"}, "DATABASE": {Secret: "DB_URL"},
	}
	if !maps.Equal(web.Env, env) || cache.Env != nil {
		t.Errorf("env = %+v and %+v, want %+v and none", web.Env, cache.Env, env)
	}
}

const drupal = `version: 1
name: drupal
secrets:
  - DB_PASSWORD
  - HASH_SALT
  - ADMIN_PASSWORD
containers:
  web:
    build:
      dockerfile: .
    port: 80
    host: &host drupal.example.com
    rolling: true
    healthcheck:
      path: /user/login
    env:
      DRUPAL_HOST: *host
      DB_PASSWORD: {secret: DB_PASSWORD}
      HASH_SALT: {secret: HASH_SALT}
      ADMIN_PASSWORD: {secret: ADMIN_PASSWORD}
    volumes:
      files: /opt/drupal/web/sites/default/files
    pre_start:
      command: [drupal-install]
      user: "33:33"
    cron:
      drupal:
        schedule: "*/5  * * * *"
        command: [drush, cron]
        user: 33
  db:
    image: mariadb:11.4
    port: 3306
    stop_delay: 0
    healthcheck:
      command: [healthcheck.sh, --connect, --innodb_initialized]
    env:
      MARIADB_DATABASE: drupal
      MARIADB_USER: drupal
      MARIADB_PASSWORD: {secret: DB_PASSWORD}
      MARIADB_RANDOM_ROOT_PASSWORD: "1"
    volumes:
      data: /var/lib/mysql
      logs: /var/log/mysql
`

func TestReadDrupal(t *testing.T) {
	dir := appDir(t, drupal)
	app, err := deployfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	want := []deployfile.Container{
		{
			Name: "db", Image: "mariadb:11.4", Port: 3306, Replicas: 1,
			Env: map[string]deployfile.Value{
				"MARIADB_DATABASE": {Value: "drupal"}, "MARIADB_USER": {Value: "drupal"},
				"MARIADB_PASSWORD": {Secret: "DB_PASSWORD"}, "MARIADB_RANDOM_ROOT_PASSWORD": {Value: "1"},
			},
			Volumes:     []deployfile.Volume{{Name: "data", Path: "/var/lib/mysql"}, {Name: "logs", Path: "/var/log/mysql"}},
			Healthcheck: &deployfile.Healthcheck{Command: []string{"healthcheck.sh", "--connect", "--innodb_initialized"}},
		},
		{
			Name: "web", Build: &deployfile.Build{Dockerfile: dir}, Port: 80, Host: "drupal.example.com", Replicas: 1,
			Env: map[string]deployfile.Value{
				"DRUPAL_HOST": {Value: "drupal.example.com"}, "DB_PASSWORD": {Secret: "DB_PASSWORD"},
				"HASH_SALT": {Secret: "HASH_SALT"}, "ADMIN_PASSWORD": {Secret: "ADMIN_PASSWORD"},
			},
			Volumes:     []deployfile.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}},
			PreStart:    &deployfile.Command{Command: []string{"drupal-install"}, User: "33:33"},
			Cron:        []deployfile.Cron{{Name: "drupal", Schedule: "*/5 * * * *", Command: deployfile.Command{Command: []string{"drush", "cron"}, User: "33"}}},
			Healthcheck: &deployfile.Healthcheck{Path: "/user/login"},
			Rolling:     true,
			StopDelay:   5,
		},
	}
	if !reflect.DeepEqual(app.Containers, want) {
		t.Errorf("containers =\n%+v, want\n%+v", app.Containers, want)
	}
}

func TestAStopDelayIsFiveSecondsWithAPortAndNoneWithoutUnlessGiven(t *testing.T) {
	for container, want := range map[string]int{
		"{image: i, port: 80}":                5,
		"{image: i}":                          0,
		"{image: i, port: 80, stop_delay: 0}": 0,
		"{image: i, port: 80, stop_delay: 9}": 9,
		"{image: i, stop_delay: 3}":           3,
	} {
		app, err := deployfile.Read(appDir(t, "name: shop\ncontainers: {web: "+container+"}\n"), "")
		if err != nil || app.Containers[0].StopDelay != want {
			t.Errorf("%s: %v, a stop delay of %d, want %d", container, err, app.Containers[0].StopDelay, want)
		}
	}
}

func TestReadManifestsAndChart(t *testing.T) {
	dir := appDir(t, "name: web\nmanifests: deploy\ncontainers: {web: {build: {railpack: .}}, jobs: {build: {dockerfile: .}}}\nsecrets: [TOKEN]\n")
	app, err := deployfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	want := []deployfile.Container{{Name: "jobs", Build: &deployfile.Build{Dockerfile: dir}}, {Name: "web", Build: &deployfile.Build{Railpack: dir}}}
	if app.Cluster != "" || app.Manifests != filepath.Join(dir, "deploy") || !reflect.DeepEqual(app.Containers, want) || !slices.Equal(app.Secrets, []string{"TOKEN"}) {
		t.Errorf("app = %+v", app)
	}

	dir = appDir(t, "name: web\nchart: chart\n")
	app, err = deployfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if app.Chart != filepath.Join(dir, "chart") || app.Containers != nil {
		t.Errorf("app = %+v", app)
	}

	dir = appDir(t, "name: web\nchart: chart\ncontainers: {web: {build: {dockerfile: .}}}\n")
	if app, err = deployfile.Read(dir, ""); err != nil || len(app.Containers) != 1 || app.Containers[0].Build.Dockerfile != dir {
		t.Errorf("a chart with a build: %+v, %v", app, err)
	}
}

func TestAFileWithoutAVersionIsReadAsTheLatest(t *testing.T) {
	const rest = "name: web\nchart: chart\n"
	stated, err := deployfile.Read(appDir(t, fmt.Sprintf("version: %d\n", deployfile.Version)+rest), "")
	if err != nil {
		t.Fatal(err)
	}
	without, err := deployfile.Read(appDir(t, rest), "")
	if err != nil {
		t.Fatal(err)
	}
	stated.Dir, stated.Chart, without.Dir, without.Chart = "", "", "", ""
	if !reflect.DeepEqual(stated, without) {
		t.Errorf("with the version %+v, without %+v", stated, without)
	}
}

func TestAVersionThatIsntTheLatestIsRefusedBeforeAnythingElse(t *testing.T) {
	for version, want := range map[string]string{
		"2":      "version: 2 isn't a version this mooctl reads",
		"0":      "version: 0 isn't a version this mooctl reads",
		"-1":     "version: -1 isn't a version this mooctl reads",
		`"1"`:    "version: give a whole number, such as 1",
		"1.0":    "version: give a whole number, such as 1",
		"one":    "version: give a whole number, such as 1",
		"[1]":    "version: give a whole number, such as 1",
		"{a: 1}": "version: give a whole number, such as 1",
	} {
		dir := appDir(t, "name: Not A Name\nservices: {of: another version}\nversion: "+version+"\n")
		if _, err := deployfile.Read(dir, ""); err == nil || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("Read of version %s: %v, want %q", version, err, want)
		}
		if _, err := deployfile.ReadRef(dir, ""); err == nil || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("ReadRef of version %s: %v, want %q", version, err, want)
		}
	}
}

func TestReadRefuses(t *testing.T) {
	const web = "name: shop\ncontainers: {web: {build: {dockerfile: .}, port: 80"
	const only = "name: shop\ncontainers: {web: {build: {dockerfile: .}"
	for name, tc := range map[string]struct{ content, want string }{
		"no name":                         {"chart: chart\n", "name:"},
		"bad name":                        {"name: Web\nchart: chart\n", "name:"},
		"a chart's build":                 {"name: web\nbuild: {dockerfile: .}\nchart: chart\n", "build: each container gives its own"},
		"an empty build":                  {"name: web\nbuild: {}\nchart: chart\n", "build: each container gives its own"},
		"manifests' build":                {"name: web\nbuild: {railpack: .}\nmanifests: deploy\n", "build: each container gives its own"},
		"none of the three":               {"name: web\n", "give containers, manifests or a chart"},
		"only secrets":                    {"name: web\nsecrets: [A]\n", "give containers, manifests or a chart"},
		"chart and manifests":             {"name: web\nchart: chart\nmanifests: deploy\n", "give one of manifests and chart"},
		"all three":                       {only + "}}\nchart: chart\nmanifests: deploy\n", "give one of manifests and chart"},
		"no containers, chart":            {"name: shop\ncontainers: {}\nchart: chart\n", "containers: give at least one"},
		"only built: empty":               {"name: shop\nchart: chart\ncontainers: {web: }\n", "containers: web: give its build"},
		"only built: no build":            {"name: shop\nmanifests: deploy\ncontainers: {web: {}}\n", "containers: web: give its build"},
		"only built: image":               {"name: shop\nchart: chart\ncontainers: {web: {image: nginx}}\n", "containers: web: give its build"},
		"only built: and image":           {only + ", image: nginx}}\nchart: chart\n", "containers: web: image: a container beside manifests or a chart is only built"},
		"only built: command":             {only + ", command: [a]}}\nmanifests: deploy\n", "containers: web: command: a container beside manifests or a chart is only built"},
		"only built: port":                {only + ", port: 80}}\nmanifests: deploy\n", "containers: web: port: a container beside manifests or a chart is only built"},
		"only built: host":                {only + ", host: a.example.com}}\nchart: chart\n", "containers: web: host: a container beside manifests or a chart is only built"},
		"only built: replicas":            {only + ", replicas: 1}}\nchart: chart\n", "containers: web: replicas: a container beside manifests or a chart is only built"},
		"only built: env":                 {only + ", env: {A: b}}}\nchart: chart\n", "containers: web: env: a container beside manifests or a chart is only built"},
		"only built: builds":              {"name: shop\nchart: chart\ncontainers: {web: {build: {}}}\n", "containers: web: build: give one of dockerfile and railpack"},
		"only built: its name":            {"name: shop\nchart: chart\ncontainers: {Web: {build: {dockerfile: .}}}\n", "containers:"},
		"env: a name":                     {web + ", env: {A-B: c}}}\n", `containers: web: env: "A-B" isn't a name an environment variable can have`},
		"env: no value":                   {web + ", env: {A: }}}\n", "containers: web: env: A: give a value, or {secret: NAME}"},
		"env: a list":                     {web + ", env: {A: [b]}}}\n", "containers: web: env: A: give a value, or {secret: NAME}"},
		"env: another key":                {web + ", env: {A: {value: b}}}}\n", "containers: web: env: A: give a value, or {secret: NAME}"},
		"env: two keys":                   {web + ", env: {A: {secret: B, name: C}}}}\nsecrets: [B]\n", "containers: web: env: A: give a value, or {secret: NAME}"},
		"env: an empty secret":            {web + ", env: {A: {secret: ''}}}}\n", "containers: web: env: A: give a value, or {secret: NAME}"},
		"env: a secret's list":            {web + ", env: {A: {secret: [B]}}}}\nsecrets: [B]\n", "containers: web: env: A: give a value, or {secret: NAME}"},
		"env: an unlisted one":            {web + ", env: {A: {secret: B}}}}\nsecrets: [C]\n", `containers: web: env: A: the secret "B" isn't in secrets`},
		"env: no secrets":                 {web + ", env: {A: {secret: B}}}}\n", `containers: web: env: A: the secret "B" isn't in secrets`},
		"env: an unlisted one of escapes": {web + ", env: {A: {secret: \"\\e[31mB\\nC\"}}}}\nsecrets: [C]\n", `containers: web: env: A: the secret "\x1b[31mB\nC" isn't in secrets`},
		"only built: volumes":             {only + ", volumes: {a: /a}}}\nchart: chart\n", "containers: web: volumes: a container beside manifests or a chart is only built"},
		"only built: pre_start":           {only + ", pre_start: {command: [a]}}}\nchart: chart\n", "containers: web: pre_start: a container beside manifests or a chart is only built"},
		"only built: cron":                {only + ", cron: {a: {schedule: '* * * * *', command: [a]}}}}\nchart: chart\n", "containers: web: cron: a container beside manifests or a chart is only built"},
		"only built: a check":             {only + ", healthcheck: {command: [a]}}}\nchart: chart\n", "containers: web: healthcheck: a container beside manifests or a chart is only built"},
		"only built: rolling":             {only + ", rolling: false}}\nchart: chart\n", "containers: web: rolling: a container beside manifests or a chart is only built"},
		"only built: the delay":           {only + ", stop_delay: 0}}\nchart: chart\n", "containers: web: stop_delay: a container beside manifests or a chart is only built"},
		"volume: its name":                {web + ", volumes: {Data: /data}}}\n", "containers: web: volumes:"},
		"volume: relative":                {web + ", volumes: {data: data}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: the root":                {web + ", volumes: {data: /}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: not clean":               {web + ", volumes: {data: /a/../b}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: a slash after":           {web + ", volumes: {data: /a/}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: no path":                 {web + ", volumes: {data: }}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: one path":                {web + ", volumes: {a: /data, b: /data}}}\n", "containers: web: volumes: b: /data is a's already"},
		"volume: a size":                  {web + ", volumes: {data: {path: /data, size: 5Gi}}}}\n", "cannot unmarshal !!map into string"},
		"volume: two replicas":            {web + ", volumes: {data: /data}, replicas: 2}}\n", "containers: web: replicas: a container with volumes runs as one replica"},
		"rolling: no volumes":             {web + ", rolling: true}}\n", "containers: web: rolling: only a container with volumes takes it"},
		"rolling: false, none":            {web + ", rolling: false}}\n", "containers: web: rolling: only a container with volumes takes it"},
		"rolling: not a bool":             {web + ", volumes: {data: /data}, rolling: sometimes}}\n", "cannot unmarshal !!str `sometimes` into bool"},
		"pre_start: a list":               {web + ", pre_start: [a]}}\n", "cannot unmarshal !!seq into deployfile.command"},
		"pre_start: no command":           {web + ", pre_start: {user: '33'}}}\n", "containers: web: pre_start: command: give the program to run, and its arguments"},
		"pre_start: empty":                {web + ", pre_start: {command: []}}}\n", "containers: web: pre_start: command: give the program to run, and its arguments"},
		"pre_start: a name":               {web + ", pre_start: {command: [a], user: www-data}}}\n", `containers: web: pre_start: user: "www-data" isn't a user's ID`},
		"pre_start: two colons":           {web + ", pre_start: {command: [a], user: '33:33:33'}}}\n", "containers: web: pre_start: user:"},
		"pre_start: negative":             {web + ", pre_start: {command: [a], user: -1}}}\n", "containers: web: pre_start: user:"},
		"pre_start: a field":              {web + ", pre_start: {command: [a], timeout: 5}}}\n", "timeout"},
		"cron: its name":                  {web + ", cron: {Nightly: {schedule: '0 3 * * *', command: [a]}}}}\n", "containers: web: cron:"},
		"cron: empty":                     {web + ", cron: {nightly: }}}\n", "containers: web: cron: nightly: give its schedule and its command"},
		"cron: no schedule":               {web + ", cron: {nightly: {command: [a]}}}}\n", "containers: web: cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: four fields":               {web + ", cron: {nightly: {schedule: '0 3 * *', command: [a]}}}}\n", "containers: web: cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: six fields":                {web + ", cron: {nightly: {schedule: '0 0 3 * * *', command: [a]}}}}\n", "containers: web: cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: a macro":                   {web + ", cron: {nightly: {schedule: '@daily', command: [a]}}}}\n", "containers: web: cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: a field's sign":            {web + ", cron: {nightly: {schedule: '0 3 * * $', command: [a]}}}}\n", "containers: web: cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: no command":                {web + ", cron: {nightly: {schedule: '0 3 * * *'}}}}\n", "containers: web: cron: nightly: command: give the program to run, and its arguments"},
		"cron: a user's name":             {web + ", cron: {nightly: {schedule: '0 3 * * *', command: [a], user: root}}}}\n", "containers: web: cron: nightly: user:"},
		"cron: a field":                   {web + ", cron: {nightly: {schedule: '0 3 * * *', command: [a], timezone: UTC}}}}\n", "timezone"},
		"check: a bare path":              {web + ", healthcheck: /up}}\n", "cannot unmarshal !!str `/up` into struct"},
		"check: neither":                  {web + ", healthcheck: {}}}\n", "containers: web: healthcheck: give one of path and command"},
		"check: both":                     {web + ", healthcheck: {path: /up, command: [a]}}}\n", "containers: web: healthcheck: give one of path and command"},
		"check: no slash":                 {web + ", healthcheck: {path: up}}}\n", `containers: web: healthcheck: path: "up" doesn't start with a slash`},
		"check: no port":                  {"name: shop\ncontainers: {web: {image: i, healthcheck: {path: /up}}}\n", "containers: web: healthcheck: path: give the port the container serves HTTP on too"},
		"check: empty command":            {web + ", healthcheck: {command: []}}}\n", "containers: web: healthcheck: command: give the program to run, and its arguments"},
		"check: a field":                  {web + ", healthcheck: {path: /up, interval: 5}}}\n", "interval"},
		"stop_delay: negative":            {web + ", stop_delay: -1}}\n", "containers: web: stop_delay: can't be negative"},
		"env: not a map":                  {web + ", env: [A]}}\n", "env"},
		"the old objects key":             {"name: web\nobjects: {chart: chart}\n", "objects"},
		"no containers":                   {"name: shop\ncontainers: {}\n", "containers: give at least one"},
		"a top-level build":               {web + "}}\nbuild: {dockerfile: .}\n", "build: each container gives its own"},
		"an empty container":              {"name: shop\ncontainers: {web: }\n", "containers: web: give one of build and image"},
		"no build nor image":              {"name: shop\ncontainers: {web: {port: 80}}\n", "containers: web: give one of build and image"},
		"a build and an image":            {web + ", image: nginx}}\n", "containers: web: give one of build and image"},
		"a container's builds":            {"name: shop\ncontainers: {web: {build: {dockerfile: ., railpack: .}}}\n", "containers: web: build: give one of dockerfile and railpack"},
		"a build's directory":             {"name: shop\ncontainers: {web: {build: {dockerfile: deploy}}}\n", "containers: web: build: dockerfile:"},
		"an image with a space":           {"name: shop\ncontainers: {web: {image: 'nginx latest'}}\n", "containers: web: image:"},
		"a container's name":              {"name: shop\ncontainers: {Web: {image: nginx}}\n", "containers:"},
		"a name with a digit":             {"name: shop\ncontainers: {1web: {image: nginx}}\n", "must start with a letter"},
		"an empty command":                {web + ", command: []}}\n", "containers: web: command:"},
		"an empty program":                {web + ", command: ['', -v]}}\n", "containers: web: command:"},
		"port zero":                       {"name: shop\ncontainers: {web: {image: nginx, port: 0}}\n", "containers: web: port:"},
		"a port too large":                {"name: shop\ncontainers: {web: {image: nginx, port: 65536}}\n", "containers: web: port:"},
		"bad host":                        {web + ", host: 'a b'}}\n", "containers: web: host:"},
		"a host without a port":           {"name: shop\ncontainers: {web: {image: nginx, host: a.example.com}}\n", "containers: web: host: give the port"},
		"one host twice":                  {"name: shop\ncontainers: {api: {image: a, port: 80, host: a.example.com}, web: {image: b, port: 80, host: a.example.com}}\n", "containers: web: host: a.example.com is api's already"},
		"negative replicas":               {web + ", replicas: -1}}\n", "containers: web: replicas:"},
		"no Chart.yaml":                   {"name: web\nchart: deploy\n", "has no Chart.yaml"},
		"missing manifests":               {"name: web\nmanifests: nowhere\n", "manifests:"},
		"secret name":                     {"name: web\nchart: chart\nsecrets: [db-url]\n", "secrets:"},
		"secret twice":                    {"name: web\nchart: chart\nsecrets: [A, A]\n", "secrets:"},
		"unknown field":                   {"name: web\nchart: chart\nport: 80\n", "port"},
		"a container's field":             {web + ", ports: [80]}}\n", "ports"},
		"a default host without a port": {
			"name: shop\ncontainers: {web: {image: nginx, default_host: true}}\n",
			"containers: web: default_host: give the port the container serves HTTP on too",
		},
		"a default host that isn't true or false": {web + ", default_host: yes please}}\n", "default_host"},
		"a default host that is a number":         {web + ", default_host: 1}}\n", "default_host"},
		"a default host that is a string":         {web + ", default_host: \"true\"}}\n", "default_host"},
		"a default host given twice":              {web + ", default_host: true, default_host: true}}\n", "default_host"},
		"only built: default_host": {
			only + ", default_host: true}}\nchart: chart\n",
			"containers: web: default_host: a container beside manifests or a chart is only built",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := deployfile.Read(appDir(t, tc.content), "")
			if err == nil {
				t.Fatal("taken")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%v, which doesn't say %q", err, tc.want)
			}
		})
	}
}

func TestANameIsCheckedOnlyAsADNSLabelThatStartsWithALetter(t *testing.T) {
	long := strings.Repeat("a", 63)
	for _, name := range []string{"a", "z", "zoo", "web", "web-2", long, "default", "kube-system", "kube-web", "cert-manager", "web-tls"} {
		if err := deployfile.CheckName(name); err != nil {
			t.Errorf("CheckName(%q): %v", name, err)
		}
		for file, content := range map[string]string{
			"a chart":               "name: " + name + "\nchart: chart\n",
			"a host and secrets":    "name: " + name + "\ncontainers: {web: {image: nginx, port: 80, host: a.example.com}}\nsecrets: [A]\n",
			"a container so named":  "name: shop\ncontainers: {" + name + ": {image: nginx}}\n",
			"manifests, in ReadRef": "name: " + name + "\nmanifests: deploy\n",
		} {
			dir := appDir(t, content)
			if _, err := deployfile.Read(dir, ""); err != nil {
				t.Errorf("%s, named %q: %v", file, name, err)
			}
			if got, err := deployfile.ReadRef(dir, ""); err != nil || file != "a container so named" && got.Name != name {
				t.Errorf("ReadRef of %s, named %q: %+v, %v", file, name, got, err)
			}
		}
	}
	for _, name := range []string{"", "1web", "-web", "web-", "Web", "we_b", "we.b", "web/api", long + "a", "{web", "`web"} {
		if err := deployfile.CheckName(name); err == nil {
			t.Errorf("CheckName took %q", name)
		}
	}
}

func TestADefaultHostIsReadForTheContainerThatAsksForOne(t *testing.T) {
	app, err := deployfile.Read(appDir(t, `name: shop
containers:
  api: {image: a, port: 80, default_host: true}
  both: {image: a, port: 80, host: shop.example.com, default_host: true}
  jobs: {image: a, default_host: false}
  not: {image: a, port: 80, default_host: false}
  unsaid: {image: a, port: 80, default_host: }
  web: {image: a, port: 80, host: www.example.com}
`), "")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, c := range app.Containers {
		got[c.Name] = c.DefaultHost
	}
	want := map[string]bool{"api": true, "both": true, "jobs": false, "not": false, "unsaid": false, "web": false}
	if !maps.Equal(got, want) {
		t.Errorf("the containers that ask for a default host: %v, want %v", got, want)
	}
	if both := app.Containers[1]; both.Host != "shop.example.com" {
		t.Errorf("the host of a container with a default host too is %q, want its own", both.Host)
	}
}

func TestReadTakes(t *testing.T) {
	for name, content := range map[string]string{
		"an app named as its certificate's secret, without secrets": "name: web-tls\ncontainers: {web: {image: nginx, port: 80, host: a.example.com}}\n",
		"a container without a port":                                "name: shop\ncontainers: {jobs: {image: nginx}}\n",
		"two hosts":                                                 "name: shop\ncontainers: {api: {image: a, port: 80, host: a.example.com}, web: {image: b, port: 80, host: b.example.com}}\n",
		"replicas of zero as one":                                   "name: shop\ncontainers: {web: {image: nginx, replicas: 0}}\n",
		"a listed secret that no container names":                   "name: shop\ncontainers: {web: {image: nginx}}\nsecrets: [A]\n",
		"a command as the check, without a port":                    "name: shop\ncontainers: {web: {image: nginx, healthcheck: {command: [a]}}}\n",
		"rolling: false with volumes":                               "name: shop\ncontainers: {web: {image: nginx, volumes: {a: /a}, rolling: false}}\n",
		"one replica with volumes":                                  "name: shop\ncontainers: {web: {image: nginx, volumes: {a: /a}, replicas: 1}}\n",
		"an empty env":                                              "name: shop\ncontainers: {web: {image: nginx, env: {}}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			app, err := deployfile.Read(appDir(t, content), "")
			if err != nil {
				t.Fatal(err)
			}
			if app.Containers[len(app.Containers)-1].Replicas != 1 {
				t.Errorf("replicas = %d", app.Containers[0].Replicas)
			}
		})
	}
}

func TestNamesAndAHostsLabelsAreDNSLabels(t *testing.T) {
	for name, content := range map[string]string{
		"leading digit":           "name: 1web\nchart: chart\n",
		"host label of 64":        "name: web\ncontainers: {web: {image: nginx, port: 80, host: " + strings.Repeat("a", 64) + ".example.com}}\n",
		"container name of 64":    "name: web\ncontainers: {" + strings.Repeat("a", 64) + ": {image: nginx}}\n",
		"container name's hyphen": "name: web\ncontainers: {web-: {image: nginx}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := deployfile.Read(appDir(t, content), ""); err == nil {
				t.Error("taken")
			}
		})
	}
	for name, content := range map[string]string{
		"app name of 63":       "name: " + strings.Repeat("a", 63) + "\ncontainers: {web: {image: nginx, port: 80}}\n",
		"container name of 63": "name: web\ncontainers: {" + strings.Repeat("a", 63) + ": {image: nginx}}\n",
		"host label of 63":     "name: web\ncontainers: {web: {image: nginx, port: 80, host: " + strings.Repeat("a", 63) + ".example.com}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := deployfile.Read(appDir(t, content), ""); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestReadRefReadsOnlyTheClusterAndName(t *testing.T) {
	dir := appFiles(t, map[string]string{
		deployfile.FileName: "project: acme\nenvironment: main\nname: web\nmanifests: gone\nunknown: 1\n",
		"deploy.prod.yaml":  "cluster: acme/prod\nreplicas: many\n",
		"deploy.dev.yaml":   "",
	})
	ref, err := deployfile.ReadRef(dir, "prod")
	if want := (deployfile.Ref{Project: "acme", Environment: "main", Name: "web", Cluster: "acme/prod"}); err != nil || ref != want {
		t.Errorf("ReadRef = %+v, %v, want %+v", ref, err, want)
	}
	if ref, err = deployfile.ReadRef(dir, "dev"); err != nil || ref.Cluster != "" || ref.Name != "web" {
		t.Errorf("ReadRef of an environment that names no cluster = %+v, %v", ref, err)
	}
}

const sample = `project: shop
environment: main
name: web
containers:
  web:    {build: {dockerfile: .}, port: 8080}
  worker: {build: {dockerfile: .}, command: [bin/worker]}
secrets: [DB_PASSWORD]
`

const sampleProd = `cluster: acme/prod
containers:
  web:    {host: shop.example, replicas: 3}
  worker: {replicas: 2}
`

func TestAnEnvironmentsFileIsMergedOntoTheDeployFile(t *testing.T) {
	dir := appFiles(t, map[string]string{deployfile.FileName: sample, "deploy.prod.yaml": sampleProd, "deploy.staging.yaml": "cluster: acme/staging\n"})
	prod, err := deployfile.Read(dir, "prod")
	if err != nil {
		t.Fatal(err)
	}
	build := &deployfile.Build{Dockerfile: dir}
	want := &deployfile.App{
		Project: "shop", Environment: "main", Name: "web", Cluster: "acme/prod", Dir: dir, Secrets: []string{"DB_PASSWORD"},
		Containers: []deployfile.Container{
			{Name: "web", Build: build, Port: 8080, Host: "shop.example", Replicas: 3, StopDelay: 5},
			{Name: "worker", Build: build, Command: []string{"bin/worker"}, Replicas: 2},
		},
	}
	if !reflect.DeepEqual(prod, want) {
		t.Errorf("prod =\n%+v, want\n%+v", prod, want)
	}
	staging, err := deployfile.Read(dir, "staging")
	if err != nil {
		t.Fatal(err)
	}
	want.Cluster = "acme/staging"
	want.Containers[0].Host, want.Containers[0].Replicas, want.Containers[1].Replicas = "", 1, 1
	if !reflect.DeepEqual(staging, want) {
		t.Errorf("staging =\n%+v, want\n%+v", staging, want)
	}
}

func TestADeployFileIsReadAloneAndAnEnvironmentsFileOnlyWhenItIsNamed(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\ncluster: acme/all\ncontainers: {web: {image: nginx, port: 80}}\n"
	dir := appFiles(t, map[string]string{
		deployfile.FileName:   base,
		"deploy.prod.yaml":    "cluster: acme/prod\ncontainers: {web: {replicas: 3}}\n",
		"deploy.staging.yaml": "containers: {web: {host: staging.example.com}}\n",
		"deploy.Broken.yaml":  "not: a deploy file\n",
		"deploy.broken.yaml":  "project: other\n",
	})
	for environment, want := range map[string]struct {
		cluster, host string
		replicas      int
	}{
		"":        {"acme/all", "", 1},
		"prod":    {"acme/prod", "", 3},
		"staging": {"acme/all", "staging.example.com", 1},
	} {
		app, err := deployfile.Read(dir, environment)
		if err != nil {
			t.Fatalf("Read of %q: %v", environment, err)
		}
		if web := app.Containers[0]; app.Environment != "main" || app.Cluster != want.cluster || web.Host != want.host || web.Replicas != want.replicas || web.Port != 80 {
			t.Errorf("of %q the app read is %+v, want it on %s with the host %q and %d replicas", environment, app, want.cluster, want.host, want.replicas)
		}
		if ref, err := deployfile.ReadRef(dir, environment); err != nil || ref.Cluster != want.cluster || ref.Name != "web" {
			t.Errorf("ReadRef of %q = %+v, %v, want %s", environment, ref, err, want.cluster)
		}
		if environment != "" && deployfile.EnvironmentFileName(environment) != "deploy."+environment+".yaml" {
			t.Errorf("the file of %s is %s", environment, deployfile.EnvironmentFileName(environment))
		}
	}
	if _, err := deployfile.Read(dir, "broken"); err == nil {
		t.Error("an environment's file that names a project is read when it is named")
	}

	alone := appFiles(t, map[string]string{deployfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n"})
	if app, err := deployfile.Read(alone, ""); err != nil || app.Cluster != "" || app.Environment != "main" || app.Project != "shop" {
		t.Errorf("Read of a deploy file alone, which names no cluster: %+v, %v", app, err)
	}
	_, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, host: a.example.com}}\n"}), "")
	if err == nil || !strings.HasSuffix(err.Error(), "deploy.yaml: containers: web: host: give the port the container serves HTTP on too") || strings.Contains(err.Error(), " with ") {
		t.Errorf("Read of a deploy file alone that isn't one: %v, want it named alone", err)
	}
}

func TestAClusterKeyInAnEnvironmentsFileNeverLeavesTheDeployFilesCluster(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\ncluster: prod\ncontainers: {web: {image: nginx}}\n"
	for _, environment := range []string{"cluster:\n", "cluster: ~\n", "cluster: null\n", "cluster: ''\n", "cluster: {}\n", "cluster: []\n", "c: &c ~\ncluster: *c\n"} {
		dir := appFiles(t, map[string]string{deployfile.FileName: base, "deploy.staging.yaml": environment})
		if app, err := deployfile.Read(dir, "staging"); err == nil {
			t.Errorf("Read with %q in the environment's file: the cluster %q, want it refused", environment, app.Cluster)
		}
		if ref, err := deployfile.ReadRef(dir, "staging"); err == nil || !strings.Contains(err.Error(), "deploy.staging.yaml: ") {
			t.Errorf("ReadRef with %q in the environment's file: the cluster %q, %v, want it refused", environment, ref.Cluster, err)
		}
	}
}

func TestReadRefRefusesAFileOfMoreThanOneDocument(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\ncluster: prod\ncontainers: {web: {image: nginx}}\n"
	for name, files := range map[string][2]string{
		"the environment's file, its cluster in the second": {base, "{}\n---\ncluster: staging\n"},
		"the environment's file, the second empty":          {base, "cluster: staging\n---\n"},
		"the deploy file": {base + "---\nname: other\n", ""},
	} {
		dir := appFiles(t, map[string]string{deployfile.FileName: files[0], "deploy.staging.yaml": files[1]})
		if ref, err := deployfile.ReadRef(dir, "staging"); err == nil || !strings.HasSuffix(err.Error(), "more than one YAML document") {
			t.Errorf("ReadRef of %s: %+v, %v, want it refused", name, ref, err)
		}
		if _, err := deployfile.Read(dir, "staging"); err == nil || !strings.HasSuffix(err.Error(), "more than one YAML document") {
			t.Errorf("Read of %s: %v, want it refused", name, err)
		}
	}
}

func TestMerging(t *testing.T) {
	const base = `project: shop
environment: main
name: web
containers:
  web: &web
    image: &image nginx:1
    port: 80
    command: [serve, --slow]
    env: {A: a, B: b}
    healthcheck: {path: /up}
    cron:
      nightly: {schedule: "0 3 * * *", command: [clean]}
  api: &api
    image: api:1
    port: 81
  jobs: *api
  merged:
    <<: *web
    cron:
      nightly: {schedule: "0 3 * * *", command: [sweep]}
  several:
    <<: [*api, *web]
secrets: [A, B]
`
	web := func(app *deployfile.App) deployfile.Container { return app.Containers[len(app.Containers)-1] }
	for name, tc := range map[string]struct {
		environment string
		check       func(*deployfile.App) bool
	}{
		"a value replaces the value": {"containers: {web: {port: 8080}}\n", func(app *deployfile.App) bool {
			return web(app).Port == 8080 && web(app).Image == "nginx:1"
		}},
		"a list replaces the list whole": {"containers: {web: {command: [serve]}}\nsecrets: [C]\n", func(app *deployfile.App) bool {
			return slices.Equal(web(app).Command, []string{"serve"}) && slices.Equal(app.Secrets, []string{"C"})
		}},
		"an empty list replaces the list": {"secrets: []\n", func(app *deployfile.App) bool { return len(app.Secrets) == 0 }},
		"a map is merged key by key": {"containers: {web: {env: {B: c, D: d}}}\n", func(app *deployfile.App) bool {
			return maps.Equal(web(app).Env, map[string]deployfile.Value{"A": {Value: "a"}, "B": {Value: "c"}, "D": {Value: "d"}})
		}},
		"a map four levels down is merged": {"containers: {web: {cron: {nightly: {schedule: '0 4 * * *'}}}}\n", func(app *deployfile.App) bool {
			c := web(app).Cron
			return len(c) == 1 && c[0].Schedule == "0 4 * * *" && slices.Equal(c[0].Command.Command, []string{"clean"})
		}},
		"a key of the environment's file alone is kept": {"containers: {cache: {image: valkey:8}}\n", func(app *deployfile.App) bool {
			return len(app.Containers) == 6 && app.Containers[1].Name == "cache" && app.Containers[1].Image == "valkey:8"
		}},
		"a key of the deploy file alone is kept": {"containers: {web: {replicas: 2}}\n", func(app *deployfile.App) bool {
			return slices.Equal(app.Secrets, []string{"A", "B"}) && web(app).Port == 80 && web(app).Replicas == 2 && app.Containers[0].Image == "api:1"
		}},
		"a map given by an alias is merged, and the alias's other user is left": {"containers: {jobs: {port: 82}}\n", func(app *deployfile.App) bool {
			api, jobs := app.Containers[0], app.Containers[1]
			return jobs.Port == 82 && jobs.Image == "api:1" && api.Port == 81
		}},
		"a key the environment's file doesn't know is refused, behind its alias too": {"x: &x {port: 83}\ncontainers: {api: *x}\n", nil},
		"a map the environment's file gives by its own alias is merged": {"containers: {web: &two {replicas: 2}, api: *two}\n", func(app *deployfile.App) bool {
			api := app.Containers[0]
			return api.Replicas == 2 && api.Image == "api:1" && api.Port == 81 && web(app).Replicas == 2 && web(app).Port == 80
		}},
		"an override of a map with an anchor leaves the map's aliases as the deploy file has them": {"containers: {api: {port: 82}}\n", func(app *deployfile.App) bool {
			api, jobs := app.Containers[0], app.Containers[1]
			return api.Port == 82 && jobs.Port == 81 && jobs.Image == "api:1"
		}},
		"a value with an anchor that is replaced stays what its aliases say": {"containers: {web: {image: nginx:2}}\nsecrets: [A]\n", func(app *deployfile.App) bool {
			return web(app).Image == "nginx:2" && app.Containers[2].Image == "nginx:1"
		}},
		"a map that comes through a merge key is merged key by key": {"containers: {merged: {env: {C: c}, port: 84}}\n", func(app *deployfile.App) bool {
			merged := app.Containers[2]
			return merged.Name == "merged" && merged.Image == "nginx:1" && merged.Port == 84 && slices.Equal(merged.Command, []string{"serve", "--slow"}) &&
				maps.Equal(merged.Env, map[string]deployfile.Value{"A": {Value: "a"}, "B": {Value: "b"}, "C": {Value: "c"}})
		}},
		"a key beside a merge key wins over the merged one, as in one file": {"containers: {merged: {cron: {nightly: {schedule: '0 5 * * *'}}}}\n", func(app *deployfile.App) bool {
			c := app.Containers[2].Cron
			return len(c) == 1 && c[0].Schedule == "0 5 * * *" && slices.Equal(c[0].Command.Command, []string{"sweep"})
		}},
		"the environment's file gives keys through a merge key of its own": {"x: &x {replicas: 3}\ncontainers: {web: {<<: *x}}\n", nil},
		"the environment's merge key within a container is merged": {"containers: {web: &w {replicas: 3}, api: {<<: *w, port: 85}}\n", func(app *deployfile.App) bool {
			api := app.Containers[0]
			return api.Replicas == 3 && api.Port == 85 && api.Image == "api:1" && web(app).Replicas == 3
		}},
		"a key the environment's file gives by an alias is the deploy file's key": {"secrets: [&k web]\ncontainers: {*k : {replicas: 2}}\n", func(app *deployfile.App) bool {
			return web(app).Replicas == 2 && web(app).Port == 80 && web(app).Image == "nginx:1" && len(app.Containers) == 5
		}},
		"of several maps a merge key takes, an earlier one's keys win": {"containers: {several: {port: 86}}\n", func(app *deployfile.App) bool {
			several := app.Containers[3]
			return several.Name == "several" && several.Image == "api:1" && several.Port == 86 && slices.Equal(several.Command, []string{"serve", "--slow"})
		}},
		"a null file leaves the deploy file": {"~\n", func(app *deployfile.App) bool { return web(app).Port == 80 && len(app.Containers) == 5 }},
		"a default host asked for by the environment's file": {"containers: {web: {default_host: true}}\n", func(app *deployfile.App) bool {
			return web(app).DefaultHost && !app.Containers[0].DefaultHost
		}},
		"a healthcheck is switched by a null beside the new key": {"containers: {web: {healthcheck: {path: , command: [ok]}}}\n", func(app *deployfile.App) bool {
			h := web(app).Healthcheck
			return h != nil && h.Path == "" && slices.Equal(h.Command, []string{"ok"})
		}},
		"an empty file leaves the deploy file":   {"", func(app *deployfile.App) bool { return web(app).Port == 80 && len(app.Containers) == 5 }},
		"a comment alone leaves the deploy file": {"# nothing differs\n", func(app *deployfile.App) bool { return web(app).Port == 80 }},
		"an empty map leaves the deploy file":    {"{}\n", func(app *deployfile.App) bool { return web(app).Port == 80 }},
	} {
		t.Run(name, func(t *testing.T) {
			app, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: base, "deploy.prod.yaml": tc.environment}), "prod")
			if tc.check == nil {
				if err == nil || !strings.Contains(err.Error(), "deploy.prod.yaml: ") || !strings.Contains(err.Error(), "field x not found") {
					t.Errorf("%v, want the unknown key refused", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !tc.check(app) {
				t.Errorf("app = %+v", app)
			}
		})
	}
}

func TestANullInAnEnvironmentsFileReplacesWhatTheDeployFileGives(t *testing.T) {
	dir := appFiles(t, map[string]string{deployfile.FileName: sample, "deploy.prod.yaml": "containers: {worker: {command: }}\nsecrets:\n"})
	app, err := deployfile.Read(dir, "prod")
	if err != nil {
		t.Fatal(err)
	}
	if app.Containers[1].Command != nil || app.Secrets != nil {
		t.Errorf("the worker's command is %v and the secrets %v, want none of either", app.Containers[1].Command, app.Secrets)
	}
}

func TestReadAndReadRefRefuseWhatAFileMayNotHold(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	for name, tc := range map[string]struct{ base, environment, want string }{
		"no project":                                         {"environment: main\n" + rest, "", "deploy.yaml: project: give the project the app belongs to"},
		"an empty project":                                   {"project: ''\n" + rest, "", "deploy.yaml: project: give the project the app belongs to"},
		"a project that isn't a name":                        {"project: Shop\n" + rest, "", `deploy.yaml: project: "Shop" may hold only lowercase letters, digits and hyphens`},
		"a project that starts in digits":                    {"project: 1shop\n" + rest, "", `deploy.yaml: project: "1shop" must start with a letter`},
		"a project that is a list":                           {"project: [shop]\n" + rest, "", "deploy.yaml: "},
		"a cluster in the deploy file that isn't a ref":      {"project: shop\nenvironment: main\ncluster: a/b/c\n" + rest, "", "deploy.yaml: cluster: "},
		"an empty cluster in the deploy file":                {"project: shop\nenvironment: main\ncluster: ''\n" + rest, "", "deploy.yaml: cluster: "},
		"a project in the environment's":                     {"project: shop\nenvironment: main\n" + rest, "project: shop\nenvironment: main\n", "deploy.prod.yaml: project: deploy.yaml gives it"},
		"another project there":                              {"project: shop\nenvironment: main\n" + rest, "project: other\n", "deploy.prod.yaml: project: deploy.yaml gives it"},
		"a name in the environment's":                        {"project: shop\nenvironment: main\n" + rest, "name: web\n", "deploy.prod.yaml: name: deploy.yaml gives it"},
		"a name there through a merge":                       {"project: shop\nenvironment: main\n" + rest, "x: &x {name: api}\n<<: *x\n", "deploy.prod.yaml: name: deploy.yaml gives it"},
		"a cluster that isn't a ref":                         {"project: shop\nenvironment: main\n" + rest, "cluster: a/b/c\n", "deploy.prod.yaml: cluster: "},
		"an empty cluster":                                   {"project: shop\nenvironment: main\n" + rest, "cluster: ''\n", "deploy.prod.yaml: cluster: "},
		"a cluster without a value":                          {"project: shop\nenvironment: main\n" + rest, "cluster:\n", "deploy.prod.yaml: cluster: "},
		"a cluster that is a map":                            {"project: shop\nenvironment: main\n" + rest, "cluster: {ref: prod}\n", "deploy.prod.yaml: cluster: "},
		"a cluster key without a value in the deploy file":   {"project: shop\nenvironment: main\ncluster:\n" + rest, "", "deploy.yaml: cluster: "},
		"a project key without a value in the environment's": {"project: shop\nenvironment: main\n" + rest, "project:\n", "deploy.prod.yaml: project: deploy.yaml gives it"},
		"a name key without a value in the environment's":    {"project: shop\nenvironment: main\n" + rest, "name: ~\n", "deploy.prod.yaml: name: deploy.yaml gives it"},
		"a project without a value":                          {"project:\n" + rest, "", "deploy.yaml: project: give the project the app belongs to"},
		"a version there that isn't read":                    {"project: shop\nenvironment: main\n" + rest, "version: 2\n", "deploy.prod.yaml: version: 2 isn't a version this mooctl reads"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{deployfile.FileName: tc.base, "deploy.prod.yaml": tc.environment})
			if _, err := deployfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read: %v, which doesn't say %q", err, tc.want)
			}
			if _, err := deployfile.ReadRef(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ReadRef: %v, which doesn't say %q", err, tc.want)
			}
		})
	}
}

func TestReadRefusesAnEnvironmentsFile(t *testing.T) {
	for name, tc := range map[string]struct{ environment, want string }{
		"an unknown key":                    {"cluster: acme/prod\nreplicas: 2\n", "deploy.prod.yaml: "},
		"a container's unknown key":         {"containers: {web: {ports: [80]}}\n", "deploy.prod.yaml: "},
		"a value of another type":           {"containers: {web: {port: eighty}}\n", "deploy.prod.yaml: "},
		"a list":                            {"[a]\n", "deploy.prod.yaml: "},
		"a second document":                 {"cluster: acme/prod\n---\ncluster: acme/prod\n", "deploy.prod.yaml: more than one YAML document"},
		"a merged app that isn't one":       {"containers: {worker: {host: w.example}}\n", "deploy.yaml with deploy.prod.yaml: containers: worker: host: give the port the container serves HTTP on too"},
		"a host two containers end up with": {"containers: {web: {host: a.example}, api: {image: nginx, port: 80, host: a.example}}\n", "containers: web: host: a.example is api's already"},
		"a container made empty":            {"containers: {web: }\n", "deploy.yaml with deploy.prod.yaml: containers: web: give one of build and image"},
		"no containers left":                {"containers:\n", "give containers, manifests or a chart"},
		"an image beside the build":         {"containers: {web: {image: nginx}}\n", "containers: web: give one of build and image"},
		"a chart beside the containers":     {"chart: chart\n", "containers: web: port: a container beside manifests or a chart is only built"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{deployfile.FileName: sample, "deploy.prod.yaml": tc.environment})
			if _, err := deployfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read: %v, which doesn't say %q", err, tc.want)
			}
		})
	}
}

func TestAnErrorOfTheDeployFileAloneNamesIt(t *testing.T) {
	dir := appFiles(t, map[string]string{deployfile.FileName: sample + "port: 80\n", "deploy.prod.yaml": sampleProd})
	_, err := deployfile.Read(dir, "prod")
	if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "deploy.yaml")+": ") || strings.Contains(err.Error(), "deploy.prod.yaml") {
		t.Errorf("Read: %v, want the unknown key refused in deploy.yaml alone", err)
	}
}

func TestReadWantsTheEnvironmentsFile(t *testing.T) {
	dir := appFiles(t, map[string]string{deployfile.FileName: sample, "deploy.prod.yaml": sampleProd})
	for _, environment := range []string{"staging", "pro"} {
		if _, err := deployfile.Read(dir, environment); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "deploy."+environment+".yaml") {
			t.Errorf("Read of %s: %v, want its file missing", environment, err)
		}
		if _, err := deployfile.ReadRef(dir, environment); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("ReadRef of %s: %v, want its file missing", environment, err)
		}
	}
	for _, environment := range []string{"Prod", "../prod", "prod/../prod", "prod.eu", "1", " ", "."} {
		if _, err := deployfile.Read(dir, environment); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Read of the environment %q: %v, want the name refused", environment, err)
		}
		if _, err := deployfile.ReadRef(dir, environment); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("ReadRef of the environment %q: %v, want the name refused", environment, err)
		}
	}
	if _, err := deployfile.Read(t.TempDir(), "prod"); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "deploy.yaml") {
		t.Errorf("Read without a deploy file: %v", err)
	}
}

type overrides struct {
	Nothing                    bool
	Cluster                    string
	Host                       string
	Port, Replicas, WorkerSize int
	Command, Secrets           []string
	Env                        map[string]string
	Cache                      bool
}

func (overrides) Generate(r *rand.Rand, _ int) reflect.Value {
	words := func(n int) []string {
		var out []string
		for range n {
			out = append(out, "W"+strconv.Itoa(r.Intn(9)))
		}
		return slices.Compact(slices.Sorted(slices.Values(out)))
	}
	o := overrides{
		Cluster:    []string{"", "prod", "acme/prod"}[r.Intn(3)],
		Host:       []string{"", "shop.example", "a.b.example"}[r.Intn(3)],
		Port:       r.Intn(3) * 4040,
		Replicas:   r.Intn(4),
		WorkerSize: r.Intn(4),
		Command:    words(r.Intn(3)),
		Secrets:    words(r.Intn(3)),
		Cache:      r.Intn(2) == 0,
	}
	if r.Intn(8) == 0 {
		return reflect.ValueOf(overrides{Nothing: true})
	}
	if r.Intn(2) == 0 {
		o.Env = map[string]string{}
		for _, w := range words(r.Intn(4)) {
			o.Env[w] = strconv.Itoa(r.Intn(100))
		}
	}
	return reflect.ValueOf(o)
}

func (o overrides) file() string {
	if o.Nothing {
		return ""
	}
	var b strings.Builder
	if o.Cluster != "" {
		fmt.Fprintf(&b, "cluster: %s\n", o.Cluster)
	}
	b.WriteString("containers:\n  web:\n    stop_delay: 7\n")
	if o.Host != "" {
		fmt.Fprintf(&b, "    host: %s\n", o.Host)
	}
	if o.Port != 0 {
		fmt.Fprintf(&b, "    port: %d\n", o.Port)
	}
	if o.Replicas != 0 {
		fmt.Fprintf(&b, "    replicas: %d\n", o.Replicas)
	}
	if o.Command != nil {
		fmt.Fprintf(&b, "    command: [%s]\n", strings.Join(o.Command, ", "))
	}
	if o.Env != nil {
		var values []string
		for _, k := range slices.Sorted(maps.Keys(o.Env)) {
			values = append(values, k+": "+o.Env[k])
		}
		fmt.Fprintf(&b, "    env: {%s}\n", strings.Join(values, ", "))
	}
	if o.WorkerSize != 0 {
		fmt.Fprintf(&b, "  worker: {replicas: %d}\n", o.WorkerSize)
	}
	if o.Cache {
		b.WriteString("  cache: {image: valkey:8}\n")
	}
	if o.Secrets != nil {
		fmt.Fprintf(&b, "secrets: [%s]\n", strings.Join(o.Secrets, ", "))
	}
	return b.String()
}

func TestAnyOverridesAreTheOnlyDifferenceFromTheDeployFile(t *testing.T) {
	const base = `project: shop
environment: main
name: web
containers:
  web:    {build: {dockerfile: .}, port: 8080, command: [serve], env: {W0: zero, KEPT: kept}}
  worker: {build: {dockerfile: .}, command: [bin/worker]}
secrets: [DB_PASSWORD]
`
	property := func(o overrides) bool {
		dir := appFiles(t, map[string]string{deployfile.FileName: base, "deploy.prod.yaml": o.file()})
		app, err := deployfile.Read(dir, "prod")
		if err != nil {
			t.Logf("%s\n%v", o.file(), err)
			return false
		}
		build := &deployfile.Build{Dockerfile: dir}
		web := deployfile.Container{
			Name: "web", Build: build, Port: 8080, Host: o.Host, Command: []string{"serve"}, Replicas: 1, StopDelay: 7,
			Env: map[string]deployfile.Value{"W0": {Value: "zero"}, "KEPT": {Value: "kept"}},
		}
		if o.Nothing {
			web.StopDelay = 5
		}
		if o.Port != 0 {
			web.Port = o.Port
		}
		if o.Replicas != 0 {
			web.Replicas = o.Replicas
		}
		if o.Command != nil {
			web.Command = o.Command
		}
		for k, v := range o.Env {
			web.Env[k] = deployfile.Value{Value: v}
		}
		worker := deployfile.Container{Name: "worker", Build: build, Command: []string{"bin/worker"}, Replicas: max(o.WorkerSize, 1)}
		want := &deployfile.App{Project: "shop", Environment: "main", Name: "web", Cluster: o.Cluster, Dir: dir, Secrets: []string{"DB_PASSWORD"}}
		if o.Secrets != nil {
			want.Secrets = o.Secrets
		}
		if o.Cache {
			want.Containers = append(want.Containers, deployfile.Container{Name: "cache", Image: "valkey:8", Replicas: 1})
		}
		want.Containers = append(want.Containers, web, worker)
		if !reflect.DeepEqual(app, want) {
			t.Logf("%s\ngot  %+v\nwant %+v", o.file(), app, want)
			return false
		}
		return true
	}
	if err := quick.Check(property, &quick.Config{MaxCount: 300}); err != nil {
		t.Error(err)
	}
}

func TestAnEmptyEnvironmentsFileGivesTheDeployFile(t *testing.T) {
	for name, base := range map[string]string{"the sample": sample, "drupal": "project: acme\nenvironment: main\n" + drupal, "a chart": "project: acme\nenvironment: main\nname: web\nchart: chart\n"} {
		repeated := regexp.MustCompile(`(?m)^(project|name): .*\n`).ReplaceAllString(base, "")
		dir := appFiles(t, map[string]string{deployfile.FileName: base, "deploy.empty.yaml": "", "deploy.repeated.yaml": repeated})
		empty, err := deployfile.Read(dir, "empty")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		again, err := deployfile.Read(dir, "repeated")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !reflect.DeepEqual(empty, again) {
			t.Errorf("%s: with an empty file\n%+v, with the deploy file repeated\n%+v", name, empty, again)
		}
	}
}

func ladder(levels int) string {
	var b strings.Builder
	b.WriteString("    env:\n      A:\n        l0: &l0 {a: b}\n")
	for i := 1; i <= levels; i++ {
		fmt.Fprintf(&b, "        l%d: &l%d {a: *l%d, b: *l%d}\n", i, i, i-1, i-1)
	}
	return b.String()
}

func mergeLadder(levels int) string {
	var b strings.Builder
	b.WriteString("    env:\n      A:\n        l0: &l0 {a: b}\n")
	for i := 1; i <= levels; i++ {
		fmt.Fprintf(&b, "        l%d: &l%d {<<: [*l%d, *l%d], k%d: v}\n", i, i, i-1, i-1, i)
	}
	return b.String()
}

func TestMapsThatShareTheirMapsAreMergedOnceEach(t *testing.T) {
	const levels = 16
	for name, ladder := range map[string]func(int) string{"by aliases": ladder, "through merge keys": mergeLadder} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{
				deployfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers:\n  web:\n    image: nginx\n" + ladder(levels),
				"deploy.prod.yaml":  "containers:\n  web:\n" + ladder(levels),
			})
			var err error
			allocations := testing.AllocsPerRun(1, func() { _, err = deployfile.Read(dir, "prod") })
			if err == nil || !strings.Contains(err.Error(), "containers: web: env: A: give a value, or {secret: NAME}") {
				t.Errorf("Read: %v, want the variable's value refused", err)
			}
			if allocations > 20000 {
				t.Errorf("reading two files of %d maps that hold each other twice took %.0f allocations, want them to grow with the maps, not double with each", levels, allocations)
			}
		})
	}
}

func TestAKeyThatIsAListOrAMapBesideAMergeKeyIsRefused(t *testing.T) {
	const app = "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n"
	for name, files := range map[string][2]string{
		"in the deploy file":                           {"? [a]\n: x\n<<: {}\n" + app, ""},
		"a map, in the deploy file":                    {"? {a: b}\n: x\n<<: {}\n" + app, ""},
		"in the environment's file":                    {app, "? [a]\n: x\n<<: {}\n"},
		"in a container":                               {"project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, ? [a] : x, <<: {}}}\n", ""},
		"in a variable's value":                        {"project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: {? [a] : x, <<: {secret: S}}}}}\nsecrets: [S]\n", ""},
		"in a variable's value the environment merges": {"project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: {? [a] : x, <<: {secret: S}}}}}\nsecrets: [S]\n", "containers: {web: {env: {A: {}}}}\n"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{deployfile.FileName: files[0], "deploy.prod.yaml": files[1]})
			if _, err := deployfile.Read(dir, "prod"); err == nil {
				t.Error("Read took it")
			}
			if strings.HasPrefix(name, "in the") || strings.HasPrefix(name, "a map") {
				if _, err := deployfile.ReadRef(dir, "prod"); err == nil {
					t.Error("ReadRef took it")
				}
			}
		})
	}
}

func TestAVariablesMapIsJudgedAlikeWhetherTheEnvironmentsFileNamesItOrNot(t *testing.T) {
	for _, value := range []string{"{secret: S, secret: T}", "{<<: *s, <<: *s}", "{<<: *s, other: x}", "{secret: }", "{secret: null}", "{}", "{<<: [*s, {more: x}]}"} {
		for name, environment := range map[string]string{"not named": "", "named": "containers: {web: {env: {B: {}}}}\n"} {
			base := "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: &s {secret: S}, B: " + value + "}}}\nsecrets: [S, T, 'null']\n"
			if _, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: base, "deploy.prod.yaml": environment}), "prod"); err == nil {
				t.Errorf("the variable %s, %s by the environment's file, is taken", value, name)
			}
		}
	}
	base := "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: {secret: S}}}}\nsecrets: [S, T]\n"
	if _, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: base, "deploy.prod.yaml": "containers: {web: {env: {A: {secret: S, secret: T}}}}\n"}), "prod"); err == nil {
		t.Error("a secret given twice by the environment's file is taken")
	}
}

func TestAKeyTheDeployFileGivesByAnAliasIsTheEnvironmentsPlainKey(t *testing.T) {
	dir := appFiles(t, map[string]string{
		deployfile.FileName: "project: shop\nenvironment: main\nname: &name web\ncontainers: {*name : {image: nginx, port: 80}}\n",
		"deploy.prod.yaml":  "containers: {web: {port: 87}}\n",
	})
	app, err := deployfile.Read(dir, "prod")
	if err != nil || len(app.Containers) != 1 || app.Containers[0].Name != "web" || app.Containers[0].Port != 87 || app.Containers[0].Image != "nginx" {
		t.Errorf("Read: %v, %+v, want the one container web with the environment's port", err, app)
	}
}

func TestAMergeKeyThatTakesNoMapIsRefused(t *testing.T) {
	dir := appFiles(t, map[string]string{
		deployfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: {<<: [b], secret: S}}}}\nsecrets: [S]\n",
		"deploy.prod.yaml":  "containers: {web: {env: {A: {secret: S}}}}\n",
	})
	if _, err := deployfile.Read(dir, "prod"); err == nil || !strings.HasSuffix(err.Error(), "deploy.yaml with deploy.prod.yaml: a merge key takes a map, or a list of maps") {
		t.Errorf("Read: %v, want the merge key refused", err)
	}
}

func TestAVariablesSecretThroughAMergeKeyIsReadWhetherTheEnvironmentsFileNamesItOrNot(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: &s {secret: S}, B: {<<: *s}, C: {secret: &name S}, D: {secret: *name}}}}\nsecrets: [S]\n"
	want := map[string]deployfile.Value{"A": {Secret: "S"}, "B": {Secret: "S"}, "C": {Secret: "S"}, "D": {Secret: "S"}}
	for name, environment := range map[string]string{"not named": "", "named": "containers: {web: {env: {B: {}}}}\n"} {
		app, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: base, "deploy.prod.yaml": environment}), "prod")
		if err != nil || !maps.Equal(app.Containers[0].Env, want) {
			t.Errorf("%s by the environment's file: %v, env %v, want %v", name, err, app, want)
		}
	}
	for _, value := range []string{"{<<: *s, other: x}", "{<<: [*s, {more: x}]}", "{<<: *s, secret: ''}", "{<<: *s, secret: [S]}"} {
		content := strings.Replace(base, "B: {<<: *s}", "B: "+value, 1)
		if _, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: content, "deploy.prod.yaml": ""}), "prod"); err == nil || !strings.Contains(err.Error(), "env: B: give a value, or {secret: NAME}") {
			t.Errorf("the variable %s: %v, want it refused", value, err)
		}
	}
}

func TestAMapThatHoldsItselfInBothFilesIsRefused(t *testing.T) {
	for name, files := range map[string][2]string{
		"itself":                 {"env: &e {A: *e}", "env: &e {A: *e}"},
		"itself two maps down":   {"env: &e {A: {B: *e}}", "env: &e {A: {B: *e}}"},
		"at another turn":        {"env: &e {A: *e}", "env: &e {A: {A: *e}}"},
		"through a merge key":    {"env: {A: &e {<<: *e, B: b}}", "env: {A: &e {<<: *e, C: c}}"},
		"a merge key of several": {"env: {A: &e {<<: [*e, *e]}}", "env: {A: &e {<<: [*e]}}"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{
				deployfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, " + files[0] + "}}\n",
				"deploy.prod.yaml":  "containers: {web: {" + files[1] + "}}\n",
			})
			if _, err := deployfile.Read(dir, "prod"); err == nil || !strings.HasSuffix(err.Error(), "deploy.yaml with deploy.prod.yaml: a map holds itself") {
				t.Errorf("Read: %v, want the map refused", err)
			}
		})
	}
}

func FuzzEnvironment(f *testing.F) {
	for _, environment := range []string{"prod", "staging", "", "Prod", "../prod", "prod/../prod", "prod.eu", "1", "pro", "prod\x00", ".", strings.Repeat("a", 64)} {
		f.Add(environment)
	}
	f.Fuzz(func(t *testing.T, environment string) {
		dir := appFiles(t, map[string]string{deployfile.FileName: sample, "deploy.prod.yaml": sampleProd, "prod.yaml": sampleProd})
		app, err := deployfile.Read(dir, environment)
		_, refErr := deployfile.ReadRef(dir, environment)
		read := environment == "" || environment == "prod"
		if (err == nil) != read || (refErr == nil) != read {
			t.Fatalf("of the environment %q, Read: %v, ReadRef: %v; prod alone has a file", environment, err, refErr)
		}
		if err == nil && (app.Environment != "main" || (app.Cluster == "acme/prod") != (environment == "prod")) {
			t.Fatalf("the app read is of the environment %q, on the cluster %q", app.Environment, app.Cluster)
		}
	})
}

func FuzzCheckName(f *testing.F) {
	for _, name := range []string{"a", "z", "web", "web-2", "", "1web", "-web", "web-", "Web", "we_b", "we.b", "web/api", "kube-system", "w\n", "\xff", "wéb", strings.Repeat("a", 63), strings.Repeat("a", 64)} {
		f.Add(name)
	}
	label := regexp.MustCompile(`\A[a-z]([a-z0-9-]{0,61}[a-z0-9])?\z`)
	f.Fuzz(func(t *testing.T, name string) {
		err := deployfile.CheckName(name)
		if (err == nil) != label.MatchString(name) {
			t.Fatalf("CheckName(%q): %v, and it is a DNS label that starts with a letter: %t", name, err, label.MatchString(name))
		}
		quoted := strconv.Quote(name)
		dir := appFiles(t, map[string]string{deployfile.FileName: "project: " + quoted + "\nenvironment: " + quoted + "\nname: " + quoted + "\ncontainers: {" + quoted + ": {image: i, volumes: {" + quoted + ": /d}, cron: {" + quoted + ": {schedule: '0 3 * * *', command: [a]}}}}\n"})
		if _, read := deployfile.Read(dir, ""); (read == nil) != (err == nil) {
			t.Fatalf("CheckName(%q): %v, and a deploy file with it for every name is read: %v", name, err, read)
		}
		for key, content := range map[string]string{
			"project":     "project: " + quoted + "\nenvironment: main\nname: web\nchart: chart\n",
			"environment": "project: acme\nenvironment: " + quoted + "\nname: web\nchart: chart\n",
			"name":        "project: acme\nenvironment: main\nname: " + quoted + "\nchart: chart\n",
			"a container": "project: acme\nenvironment: main\nname: web\ncontainers: {" + quoted + ": {image: i}}\n",
			"a volume":    "project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: i, volumes: {" + quoted + ": /d}}}\n",
			"a command":   "project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: i, cron: {" + quoted + ": {schedule: '0 3 * * *', command: [a]}}}}\n",
		} {
			if _, read := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: content}), ""); (read == nil) != (err == nil) {
				t.Fatalf("CheckName(%q): %v, and a deploy file with it for %s is read: %v", name, err, key, read)
			}
		}
	})
}

func FuzzRead(f *testing.F) {
	for _, content := range []string{
		"name: shop\ncontainers: {web: {image: nginx, port: 80, host: shop.example.com, default_host: true}}\n",
		"name: shop\ncontainers: {web: {image: nginx, default_host: true}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, default_host: }}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 0, default_host: yes}}\n",
		"name: shop\nchart: chart\ncontainers: {web: {build: {dockerfile: .}, default_host: false}}\n",
		"name: shop\ncontainers: {web: &web {image: nginx, port: 80, default_host: true}, api: *web}\n",
		"version: 2\nname: shop\n",
		drupal,
		"",
	} {
		f.Add("project: acme\nenvironment: main\n"+content, "")
	}
	f.Add(sample, sampleProd)
	f.Add(sample, "project: other\nname: api\n")
	f.Add(sample, "x: &x {name: api}\n<<: *x\n")
	f.Add("? [a]\n: x\n<<: {}\n"+sample, "? {a: b}\n: x\n<<: {}\n")
	f.Add("project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: i, env: {A: {? [a] : x, <<: {secret: S}}}}}\nsecrets: [S]\n", "containers: {web: {env: {A: {}}}}\n")
	f.Add(sample, "containers: {web: {port: }}\n")
	f.Add(sample, "containers: {web: {default_host: true, port: }}\n")
	f.Add(sample, "containers: &c {web: *c}\n")
	f.Add("project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: i, env: &e {A: *e}}}\n", "containers: {web: {env: &e {A: *e}}}\n")
	f.Add("project: acme\nenvironment: main\nname: web\ncontainers: &c {web: {image: i}, api: *c}\n", "containers: &c {web: {image: i}, api: *c}\n")
	f.Add("a: &a [b]\nproject: acme\nenvironment: main\nname: web\ncontainers: {web: {image: i, env: {A: {secret: *a}}}}", "[a]")
	f.Fuzz(func(t *testing.T, base, environment string) {
		app, err := deployfile.Read(appFiles(t, map[string]string{deployfile.FileName: base, "deploy.prod.yaml": environment}), "prod")
		if err != nil {
			return
		}
		if err := deployfile.CheckName(app.Name); err != nil {
			t.Fatalf("a file is read whose name isn't one: %v", err)
		}
		if err := deployfile.CheckName(app.Project); err != nil {
			t.Fatalf("a file is read whose project isn't a name: %v", err)
		}
		if err := deployfile.CheckName(app.Environment); err != nil {
			t.Fatalf("a file is read whose environment isn't a name: %v", err)
		}
		var own struct{ Project, Name string }
		if err := yaml.Unmarshal([]byte(base), &own); err != nil || own.Project != app.Project || own.Name != app.Name {
			t.Fatalf("the app read is %s of %s, and the deploy file's is %s of %s (%v)", app.Name, app.Project, own.Name, own.Project, err)
		}
		for _, c := range app.Containers {
			names := []string{c.Name}
			for _, v := range c.Volumes {
				names = append(names, v.Name)
			}
			for _, cron := range c.Cron {
				names = append(names, cron.Name)
			}
			for _, name := range names {
				if err := deployfile.CheckName(name); err != nil {
					t.Fatalf("a file is read with a container, a volume or a scheduled command whose name isn't one: %v", err)
				}
			}
			if (c.DefaultHost || c.Host != "") && (c.Port < 1 || c.Port > 65535) {
				t.Fatalf("the container %s is read with the host %q, asking for a default host: %t, and the port %d", c.Name, c.Host, c.DefaultHost, c.Port)
			}
			if c.DefaultHost && (app.Manifests != "" || app.Chart != "") {
				t.Fatalf("the container %s, beside manifests or a chart, is read as asking for a default host", c.Name)
			}
		}
	})
}

func TestADeployFileNamesItsEnvironmentAndAnEnvironmentsFileMayGiveAnother(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	dir := appFiles(t, map[string]string{
		deployfile.FileName:   "project: shop\nenvironment: staging\n" + rest,
		"deploy.prod.yaml":    "environment: production\n",
		"deploy.preview.yaml": "containers: {web: {replicas: 2}}\n",
	})
	for file, want := range map[string]string{"": "staging", "prod": "production", "preview": "staging"} {
		app, err := deployfile.Read(dir, file)
		if err != nil || app.Environment != want {
			t.Errorf("Read with the file of %q: the environment %+v, %v, want %s", file, app, err, want)
		}
		ref, err := deployfile.ReadRef(dir, file)
		if err != nil || ref.Environment != want || ref.Project != "shop" {
			t.Errorf("ReadRef with the file of %q: %+v, %v, want %s of shop", file, ref, err, want)
		}
	}
}

func TestAnEnvironmentThatIsMissingOrIsntANameIsRefused(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	for name, tc := range map[string]struct{ base, environment, want string }{
		"none":                         {"project: shop\n" + rest, "", "deploy.yaml: environment: give the environment the app is deployed to"},
		"none, with a file named":      {"project: shop\n" + rest, "environment: prod\n", "deploy.yaml: environment: give the environment the app is deployed to"},
		"an empty one":                 {"project: shop\nenvironment: ''\n" + rest, "", "deploy.yaml: environment: give the environment the app is deployed to"},
		"one without a value":          {"project: shop\nenvironment:\n" + rest, "", "deploy.yaml: environment: give the environment the app is deployed to"},
		"one that isn't a name":        {"project: shop\nenvironment: Prod\n" + rest, "", `deploy.yaml: environment: "Prod" may hold only lowercase letters, digits and hyphens`},
		"one that starts in digits":    {"project: shop\nenvironment: 1a\n" + rest, "", `deploy.yaml: environment: "1a" must start with a letter`},
		"a list":                       {"project: shop\nenvironment: [a]\n" + rest, "", "deploy.yaml: environment: "},
		"the file's that isn't a name": {"project: shop\nenvironment: main\n" + rest, "environment: a/b\n", `deploy.prod.yaml: environment: "a/b" may hold only lowercase letters, digits and hyphens`},
		"the file's that is empty":     {"project: shop\nenvironment: main\n" + rest, "environment: ''\n", "deploy.prod.yaml: environment: "},
		"the file's that has no value": {"project: shop\nenvironment: main\n" + rest, "environment:\n", "deploy.prod.yaml: environment: "},
		"the file's that is a map":     {"project: shop\nenvironment: main\n" + rest, "environment: {}\n", "deploy.prod.yaml: environment: "},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{deployfile.FileName: tc.base, "deploy.prod.yaml": tc.environment})
			if _, err := deployfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read: %v, which doesn't say %q", err, tc.want)
			}
			if _, err := deployfile.ReadRef(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ReadRef: %v, which doesn't say %q", err, tc.want)
			}
		})
	}
}
