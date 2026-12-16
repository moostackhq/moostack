package appfile_test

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
	"unicode"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
)

func appFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	all := map[string]string{
		"Dockerfile":       "FROM scratch\n",
		"deploy/notes.txt": "no Dockerfile here\n",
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
	return appFiles(t, map[string]string{appfile.FileName: "project: acme\nenvironment: main\n" + content})
}

func mustApp(t *testing.T, spec *appfile.File) model.App {
	t.Helper()
	app, err := spec.AppForCheck(nil, nil)
	if err != nil {
		t.Fatalf("AppForCheck: %v", err)
	}
	return app
}

func TestReadContainers(t *testing.T) {
	dir := appDir(t, `version: "1.0"
name: shop
containers:
  web:
    build: {dockerfile: .}
    port: 8080
    replicas: 2
    env:
      HOST: &host shop.example.com
      WORKERS: 4
      DEBUG: true
      EMPTY: ""
      DB_URL: ${secrets.DB_URL}
      DATABASE: ${secrets.DB_URL}
      GREETING: ${secrets.GREETING}
  jobs:
    build: {railpack: .}
    command: [bin/jobs, --queue, mail]
  cache:
    image: valkey/valkey:8
    port: 6379
proxy:
  site:
    host: *host
    to: web
  www:
    host: www.shop.example.com
    to: web
secrets:
  GREETING: SHOP_GREETING
`)
	spec, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	app := mustApp(t, spec)
	if spec.Ref.Project != "acme" || spec.Ref.Environment != "main" || spec.Ref.Name != "shop" || spec.Dir != dir {
		t.Errorf("spec = %+v", spec)
	}
	wantSecrets := []appfile.SecretRef{
		{Name: "DB_URL", StoreKey: "DB_URL"},
		{Name: "GREETING", StoreKey: "SHOP_GREETING"},
	}
	if !slices.Equal(spec.Secrets, wantSecrets) {
		t.Errorf("secrets = %+v, want %+v", spec.Secrets, wantSecrets)
	}
	if len(app.Containers) != 3 {
		t.Fatalf("containers = %+v", app.Containers)
	}
	cache, jobs, web := app.Containers[0], app.Containers[1], app.Containers[2]
	if _, hasBuild := spec.ContainerBuilds["cache"]; cache.Name != "cache" || cache.Image != "valkey/valkey:8" || hasBuild || cache.Port != 6379 || cache.Replicas != 1 || cache.Command != nil {
		t.Errorf("cache = %+v, builds = %+v", cache, spec.ContainerBuilds)
	}
	if jobsBuild, hasBuild := spec.ContainerBuilds["jobs"]; jobs.Name != "jobs" || jobs.Image != "" || !hasBuild || jobsBuild.Railpack != dir || jobs.Port != 0 || jobs.Replicas != 1 || strings.Join(jobs.Command, " ") != "bin/jobs --queue mail" {
		t.Errorf("jobs = %+v, builds = %+v", jobs, spec.ContainerBuilds)
	}
	if webBuild, hasBuild := spec.ContainerBuilds["web"]; web.Name != "web" || !hasBuild || webBuild.Dockerfile != dir || web.Port != 8080 || web.Replicas != 2 {
		t.Errorf("web = %+v, builds = %+v", web, spec.ContainerBuilds)
	}
	wantRoutes := []model.Route{
		{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		{Name: "www", Host: "www.shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
	}
	if !reflect.DeepEqual(app.Routes, wantRoutes) {
		t.Errorf("routes = %+v, want %+v", app.Routes, wantRoutes)
	}
	env := map[string]model.Value{
		"HOST": {Value: "shop.example.com"}, "WORKERS": {Value: "4"}, "DEBUG": {Value: "true"}, "EMPTY": {},
		"DB_URL": {Secret: true}, "DATABASE": {Secret: true}, "GREETING": {Secret: true},
	}
	if !maps.Equal(web.Env, env) || cache.Env != nil {
		t.Errorf("env = %+v and %+v, want %+v and none", web.Env, cache.Env, env)
	}
}

const drupal = `version: "1.0"
name: drupal
secrets:
  DB_PASSWORD: DRUPAL_DB_PASSWORD
containers:
  web:
    build:
      dockerfile: .
    port: 80
    rolling: true
    healthcheck:
      path: /user/login
    env:
      DRUPAL_HOST: &host drupal.example.com
      DB_PASSWORD: ${secrets.DB_PASSWORD}
      HASH_SALT: ${secrets.HASH_SALT}
      ADMIN_PASSWORD: ${secrets.ADMIN_PASSWORD}
    volumes:
      files: /opt/drupal/web/sites/default/files
    pre_start:
      command: [drupal-install]
      user: "33:33"
  db:
    image: mariadb:11.4
    port: 3306
    stop_delay: 0
    healthcheck:
      command: [healthcheck.sh, --connect, --innodb_initialized]
    env:
      MARIADB_DATABASE: drupal
      MARIADB_USER: drupal
      MARIADB_PASSWORD: ${secrets.DB_PASSWORD}
      MARIADB_RANDOM_ROOT_PASSWORD: "1"
    volumes:
      data: /var/lib/mysql
      logs: /var/log/mysql
cron:
  drupal:
    from: web
    schedule: "*/5  * * * *"
    command: [drush, cron]
    user: 33
proxy:
  web:
    host: *host
    to: web
`

func TestReadDrupal(t *testing.T) {
	dir := appDir(t, drupal)
	spec, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	app := mustApp(t, spec)
	gid := int64(33)
	want := []model.Container{
		{
			Name: "db", Image: "mariadb:11.4", Port: 3306, Replicas: 1,
			Env: map[string]model.Value{
				"MARIADB_DATABASE": {Value: "drupal"}, "MARIADB_USER": {Value: "drupal"},
				"MARIADB_PASSWORD": {Secret: true}, "MARIADB_RANDOM_ROOT_PASSWORD": {Value: "1"},
			},
			Volumes:     []model.Volume{{Name: "data", Path: "/var/lib/mysql"}, {Name: "logs", Path: "/var/log/mysql"}},
			Healthcheck: &model.Healthcheck{Command: []string{"healthcheck.sh", "--connect", "--innodb_initialized"}},
		},
		{
			Name: "web", Port: 80, Replicas: 1,
			Env: map[string]model.Value{
				"DRUPAL_HOST": {Value: "drupal.example.com"}, "DB_PASSWORD": {Secret: true},
				"HASH_SALT": {Secret: true}, "ADMIN_PASSWORD": {Secret: true},
			},
			Volumes:     []model.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}},
			PreStart:    &model.Command{Command: []string{"drupal-install"}, User: &model.User{ID: 33, Group: &gid}},
			Healthcheck: &model.Healthcheck{Path: "/user/login"},
			Strategy:    model.StrategyRolling,
			StopDelay:   5,
		},
	}
	if !reflect.DeepEqual(app.Containers, want) {
		t.Errorf("containers =\n%+v, want\n%+v", app.Containers, want)
	}
	wantCron := []model.Cron{{
		Name:     "drupal",
		Schedule: "*/5 * * * *",
		Command:  []string{"drush", "cron"},
		User:     &model.User{ID: 33},
		Env: map[string]model.Value{
			"DRUPAL_HOST": {Value: "drupal.example.com"}, "DB_PASSWORD": {Secret: true},
			"HASH_SALT": {Secret: true}, "ADMIN_PASSWORD": {Secret: true},
		},
		Volumes: []model.Volume{{Name: "files", Path: "/opt/drupal/web/sites/default/files"}},
	}}
	if !reflect.DeepEqual(app.Cron, wantCron) {
		t.Errorf("cron =\n%+v, want\n%+v", app.Cron, wantCron)
	}
	if !maps.Equal(spec.CronFrom, map[string]string{"drupal": "web"}) {
		t.Errorf("CronFrom = %+v, want map[drupal:web]", spec.CronFrom)
	}
	wantRoutes := []model.Route{{Name: "web", Host: "drupal.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
	if !reflect.DeepEqual(app.Routes, wantRoutes) {
		t.Errorf("routes = %+v, want %+v", app.Routes, wantRoutes)
	}
	wantSecrets := []appfile.SecretRef{
		{Name: "ADMIN_PASSWORD", StoreKey: "ADMIN_PASSWORD"},
		{Name: "DB_PASSWORD", StoreKey: "DRUPAL_DB_PASSWORD"},
		{Name: "HASH_SALT", StoreKey: "HASH_SALT"},
	}
	if !slices.Equal(spec.Secrets, wantSecrets) {
		t.Errorf("secrets = %+v, want %+v", spec.Secrets, wantSecrets)
	}
	wantBuilds := map[string]appfile.Build{"web": {Dockerfile: dir}}
	if !maps.Equal(spec.ContainerBuilds, wantBuilds) {
		t.Errorf("builds = %+v, want %+v", spec.ContainerBuilds, wantBuilds)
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
		spec, err := appfile.Read(appDir(t, "name: shop\ncontainers: {web: "+container+"}\n"), "")
		if err != nil {
			t.Errorf("%s: %v", container, err)
			continue
		}
		app := mustApp(t, spec)
		if app.Containers[0].StopDelay != want {
			t.Errorf("%s: a stop delay of %d, want %d", container, app.Containers[0].StopDelay, want)
		}
	}
}

func TestManifestsAndChartAreUnknownKeys(t *testing.T) {
	const web = "name: web\ncontainers: {web: {build: {dockerfile: .}}}\n"
	for _, key := range []string{"manifests", "chart"} {
		for shape, files := range map[string][2]string{
			"no value":                         {web + key + ":\n", ""},
			"an empty text":                    {web + key + ": \"\"\n", ""},
			"a map":                            {web + key + ": {dir: deploy}\n", ""},
			"a list":                           {web + key + ": [deploy]\n", ""},
			"an alias":                         {"x: &d deploy\n" + web + key + ": *d\n", ""},
			"a merge key":                      {web + "<<: {" + key + ": deploy}\n", ""},
			"alone":                            {"name: web\n" + key + ": deploy\n", ""},
			"no value, in the environment's":   {web, key + ":\n"},
			"a merge key in the environment's": {web, "<<: {" + key + ": deploy}\n"},
		} {
			file := appfile.FileName
			if files[1] != "" {
				file = "app.prod.yaml"
			}
			dir := appFiles(t, map[string]string{appfile.FileName: "project: acme\nenvironment: main\n" + files[0], "app.prod.yaml": files[1], "deploy/Chart.yaml": "name: web\n"})
			if _, err := appfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), file+": ") || (!strings.Contains(err.Error(), "field "+key+" not found") && shape != "an alias" && shape != "a merge key" && shape != "a merge key in the environment's") {
				t.Errorf("Read of a file with %s as %s: %v, want it refused in %s by the key's name", key, shape, err, file)
			}
		}
	}
	for key, content := range map[string]string{
		"manifests": web + "manifests: deploy\n",
		"chart":     web + "chart: deploy\n",
	} {
		want := "field " + key + " not found"
		dir := appFiles(t, map[string]string{appfile.FileName: "project: acme\nenvironment: main\n" + content, "deploy/Chart.yaml": "name: web\n", "deploy/app.yaml": "kind: ConfigMap\n"})
		if _, err := appfile.Read(dir, ""); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Read of an app file with %s: %v, want %q", key, err, want)
		}
		dir = appFiles(t, map[string]string{appfile.FileName: "project: acme\nenvironment: main\n" + web, "app.prod.yaml": key + ": deploy\n"})
		if _, err := appfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), "app.prod.yaml: ") || !strings.Contains(err.Error(), want) {
			t.Errorf("Read of an environment's file with %s: %v, want %q", key, err, want)
		}
	}
}

func TestAFileWithoutAVersionIsReadAsTheLatest(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	stated, err := appfile.Read(appDir(t, fmt.Sprintf("version: %q\n", appfile.Version)+rest), "")
	if err != nil {
		t.Fatal(err)
	}
	without, err := appfile.Read(appDir(t, rest), "")
	if err != nil {
		t.Fatal(err)
	}
	stated.Dir, without.Dir = "", ""
	if !reflect.DeepEqual(stated, without) {
		t.Errorf("with the version %+v, without %+v", stated, without)
	}

	singleQuoted, err := appfile.Read(appDir(t, "version: '1.0'\n"+rest), "")
	if err != nil {
		t.Fatalf("single-quoted version: %v", err)
	}
	singleQuoted.Dir = ""
	if !reflect.DeepEqual(stated, singleQuoted) {
		t.Errorf("single-quoted %+v, want %+v", singleQuoted, stated)
	}

	aliased, err := appfile.Read(appDir(t, "name: web\ncontainers: {web: {image: nginx, env: {V: &v \"1.0\"}}}\nversion: *v\n"), "")
	if err != nil {
		t.Fatalf("aliased version: %v", err)
	}
	if aliased.Ref.Name != "web" {
		t.Errorf("aliased version ref = %+v", aliased.Ref)
	}
}

func TestAVersionThatIsntValidIsRefusedBeforeAnythingElse(t *testing.T) {
	const badFormat = `version: give a quoted "major.minor" string, such as "1.0"`
	for version, want := range map[string]string{
		`"2.0"`:                              `version: "2.0" isn't a version this mooctl reads`,
		`"0.0"`:                              `version: "0.0" isn't a version this mooctl reads`,
		`"0.9"`:                              `version: "0.9" isn't a version this mooctl reads`,
		`"10.0"`:                             `version: "10.0" isn't a version this mooctl reads`,
		`"999999999999999999999999999999.0"`: `version: "999999999999999999999999999999.0" isn't a version this mooctl reads`,
		"1":                                  badFormat,
		"1.0":                                badFormat,
		"2":                                  badFormat,
		"0":                                  badFormat,
		"-1":                                 badFormat,
		"true":                               badFormat,
		"null":                               badFormat,
		"~":                                  badFormat,
		"":                                   badFormat,
		`""`:                                 badFormat,
		`"1"`:                                badFormat,
		`"1."`:                               badFormat,
		`".0"`:                               badFormat,
		`"1.0.0"`:                            badFormat,
		`"01.0"`:                             badFormat,
		`"1.01"`:                             badFormat,
		`"00.0"`:                             badFormat,
		`"1.00"`:                             badFormat,
		`" 1.0"`:                             badFormat,
		`"1.0 "`:                             badFormat,
		`"1. 0"`:                             badFormat,
		`"+1.0"`:                             badFormat,
		`"-1.0"`:                             badFormat,
		`"1.-1"`:                             badFormat,
		`"v1.0"`:                             badFormat,
		`"1.0-alpha"`:                        badFormat,
		`"one"`:                              badFormat,
		`"١.٠"`:                              badFormat,
		`!<custom> "1.0"`:                    badFormat,
		"[1]":                                badFormat,
		`["1.0"]`:                            badFormat,
		"{a: 1}":                             badFormat,
	} {
		dir := appDir(t, "name: Not A Name\nservices: {of: another version}\nversion: "+version+"\n")
		if _, err := appfile.Read(dir, ""); err == nil || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("Read of version %s: %v, want %q", version, err, want)
		}
		if _, err := appfile.ReadRef(dir, ""); err == nil || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("ReadRef of version %s: %v, want %q", version, err, want)
		}
	}

	for name, anchor := range map[string]string{
		"aliased float":   "1.0",
		"aliased int":     "1",
		"aliased null":    "null",
		"aliased empty":   `""`,
		"aliased major 2": `"2.0"`,
	} {
		want := badFormat
		if name == "aliased major 2" {
			want = `version: "2.0" isn't a version this mooctl reads`
		}
		dir := appDir(t, "name: Not A Name\nx: &v "+anchor+"\nversion: *v\n")
		if _, err := appfile.Read(dir, ""); err == nil || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("Read of %s: %v, want %q", name, err, want)
		}
		if _, err := appfile.ReadRef(dir, ""); err == nil || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("ReadRef of %s: %v, want %q", name, err, want)
		}
	}
}

func TestReadRefAcceptsNewer1xMinorsAndReadRefusesBeforeStrictDecode(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\n"
	for _, tc := range []struct {
		name        string
		versionLine string
		wantVersion string
		extraBase   string
		envFile     string
		wantEnv     string
	}{
		{
			name:        "1.1 with unknown top-level and container keys",
			versionLine: `version: "1.1"`,
			wantVersion: "1.1",
			extraBase:   "databases: {db: {engine: postgres}}\ncontainers: {web: {image: nginx, future_option: true}}\n",
			wantEnv:     "main",
		},
		{
			name:        "1.5 with unknown keys in environment file",
			versionLine: `version: "1.5"`,
			wantVersion: "1.5",
			extraBase:   "containers: {web: {image: nginx}}\n",
			envFile:     "environment: prod\ndatabases: {db: {size: 20Gi}}\n",
			wantEnv:     "prod",
		},
		{
			name:        "1.10 with only header and unknown section",
			versionLine: `version: "1.10"`,
			wantVersion: "1.10",
			extraBase:   "resources: {cache: {kind: valkey}}\n",
			wantEnv:     "main",
		},
		{
			name:        "1.x with huge minor overflows int",
			versionLine: `version: "1.999999999999999999999999999999"`,
			wantVersion: "1.999999999999999999999999999999",
			extraBase:   "containers: {web: {image: nginx}}\n",
			wantEnv:     "main",
		},
		{
			name:        "1.5 via alias",
			versionLine: "future: &v \"1.5\"\nversion: *v",
			wantVersion: "1.5",
			extraBase:   "containers: {web: {image: nginx}}\n",
			wantEnv:     "main",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{
				appfile.FileName: tc.versionLine + "\n" + base + tc.extraBase,
			}
			env := ""
			if tc.envFile != "" {
				files["app.prod.yaml"] = tc.envFile
				env = "prod"
			}
			dir := appFiles(t, files)

			ref, err := appfile.ReadRef(dir, env)
			if err != nil {
				t.Fatalf("ReadRef() = %v, want accepted", err)
			}
			if ref != (appfile.Ref{Project: "shop", Environment: tc.wantEnv, Name: "web"}) {
				t.Errorf("ReadRef() = %+v, want shop/%s/web", ref, tc.wantEnv)
			}

			wantErr := filepath.Join(dir, appfile.FileName) + `: version: "` + tc.wantVersion + `" requires a newer mooctl; this mooctl supports up to "1.0"`
			_, err = appfile.Read(dir, env)
			if err == nil || err.Error() != wantErr {
				t.Errorf("Read() = %v, want %q", err, wantErr)
			}
		})
	}

	t.Run("ReadRef still enforces file rules on 1.x files", func(t *testing.T) {
		const v15 = "version: \"1.5\"\nproject: shop\nenvironment: main\nname: web\ndatabases: {db: {engine: postgres}}\n"
		for name, tc := range map[string]struct{ base, env, want string }{
			"multi-doc base":           {v15 + "---\nother: doc\n", "", "app.yaml: more than one YAML document"},
			"multi-doc env":            {v15, "environment: prod\n---\nother: doc\n", "app.prod.yaml: more than one YAML document"},
			"cluster in base":          {v15 + "cluster: prod\n", "", "app.yaml: cluster: an app file doesn't name a cluster"},
			"cluster in env":           {v15, "cluster: prod\n", "app.prod.yaml: cluster: an app file doesn't name a cluster"},
			"project in env":           {v15, "project: shop\n", "app.prod.yaml: project: app.yaml gives it"},
			"name in env":              {v15, "name: web\n", "app.prod.yaml: name: app.yaml gives it"},
			"version in env":           {v15, "version: \"1.5\"\n", "app.prod.yaml: version: app.yaml gives it"},
			"empty environment in env": {v15, "environment: ''\n", "app.prod.yaml: environment: "},
			"null environment in env":  {v15, "environment:\n", "app.prod.yaml: environment: "},
		} {
			t.Run(name, func(t *testing.T) {
				files := map[string]string{appfile.FileName: tc.base}
				env := ""
				if tc.env != "" {
					files["app.prod.yaml"] = tc.env
					env = "prod"
				}
				dir := appFiles(t, files)
				if _, err := appfile.ReadRef(dir, env); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("ReadRef() = %v, want error containing %q", err, tc.want)
				}
				if _, err := appfile.Read(dir, env); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Read() = %v, want error containing %q", err, tc.want)
				}
			})
		}
	})
}

func TestReadRefuses(t *testing.T) {
	const web = "name: shop\ncontainers: {web: {build: {dockerfile: .}, port: 80"
	for name, tc := range map[string]struct{ content, want string }{
		"no name":                          {"containers: {web: {image: nginx}}\n", "name:"},
		"bad name":                         {"name: Web\ncontainers: {web: {image: nginx}}\n", "name:"},
		"a build of no container":          {"name: web\nbuild: {dockerfile: .}\n", "build: each container gives its own"},
		"an empty build":                   {"name: web\nbuild: {}\n", "build: each container gives its own"},
		"no containers key":                {"name: web\n", "give at least one container or cron job"},
		"only secrets":                     {"name: web\nsecrets: {A: STORE_A}\n", "give at least one container or cron job"},
		"env: a name":                      {web + ", env: {A-B: c}}}\n", `containers: web: env: "A-B" isn't a name an environment variable can have`},
		"env: a list":                      {web + ", env: {A: [b]}}}\n", `containers: web: env: A: give a scalar value; use "${secrets.NAME}" for secrets`},
		"env: another key":                 {web + ", env: {A: {value: b}}}}\n", `containers: web: env: A: give a scalar value; use "${secrets.NAME}" for secrets`},
		"env: two keys":                    {web + ", env: {A: {secret: B, name: C}}}}\n", `containers: web: env: A: give a scalar value; use "${secrets.NAME}" for secrets`},
		"env: an empty secret":             {web + ", env: {A: {secret: ''}}}}\n", `containers: web: env: A: give a scalar value; use "${secrets.NAME}" for secrets`},
		"env: a secret's list":             {web + ", env: {A: {secret: [B]}}}}\n", `containers: web: env: A: give a scalar value; use "${secrets.NAME}" for secrets`},
		"env: secret map":                  {web + ", env: {A: {secret: B}}}}\n", `containers: web: env: A: use "${secrets.B}" instead of {secret: B}`},
		"env: secret map with escapes":     {web + ", env: {A: {secret: \"\\e[31mB\\nC\"}}}}\n", `containers: web: env: A: use "${secrets."\x1b[31mB\nC"}" instead of {secret: "\x1b[31mB\nC"}`},
		"top-level volumes":                {"name: shop\nvolumes: {data: {}}\ncontainers: {web: {image: nginx}}\n", "volumes"},
		"volume: its name":                 {web + ", volumes: {Data: /data}}}\n", "containers: web: volumes:"},
		"volume: bad name with null":       {web + ", volumes: {Data: null}}}\n", "containers: web: volumes:"},
		"volume: relative":                 {web + ", volumes: {data: data}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: the root":                 {web + ", volumes: {data: /}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: not clean":                {web + ", volumes: {data: /a/../b}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: a slash after":            {web + ", volumes: {data: /a/}}}\n", "containers: web: volumes: data: give the directory's absolute path in the container"},
		"volume: empty path":               {web + ", volumes: {data: ''}}}\n", "mount path can't be empty"},
		"volume: int path":                 {web + ", volumes: {data: 123}}}\n", "cannot unmarshal !!int into a mount path"},
		"volume: bool path":                {web + ", volumes: {data: true}}}\n", "cannot unmarshal !!bool into a mount path"},
		"volume: float path":               {web + ", volumes: {data: 1.5}}}\n", "cannot unmarshal !!float into a mount path"},
		"volume: seq path":                 {web + ", volumes: {data: [/data]}}}\n", "cannot unmarshal !!seq into a mount path"},
		"volume: alias to int path":        {web + ", env: {N: &n 123}, volumes: {data: *n}}}\n", "cannot unmarshal !!int into a mount path"},
		"volume: bool key":                 {web + ", volumes: {true: /data}}}\n", "cannot unmarshal !!bool"},
		"volume: one path":                 {web + ", volumes: {a: /data, b: /data}}}\n", "containers: web: volumes: b: /data is a's already"},
		"volume: a size":                   {web + ", volumes: {data: {path: /data, size: 5Gi}}}}\n", "cannot unmarshal !!map into a mount path"},
		"volume: two replicas":             {web + ", volumes: {data: /data}, replicas: 2}}\n", "containers: web: replicas: a container with volumes runs as one replica"},
		"volume: two replicas rolling":     {web + ", volumes: {data: /data}, replicas: 2, rolling: true}}\n", "containers: web: replicas: a container with volumes runs as one replica"},
		"volume: two replicas recreate":    {web + ", volumes: {data: /data}, replicas: 2, rolling: false}}\n", "containers: web: replicas: a container with volumes runs as one replica"},
		"rolling: not a bool":              {web + ", volumes: {data: /data}, rolling: sometimes}}\n", "cannot unmarshal !!str `sometimes` into bool"},
		"rolling: not a bool without vols": {web + ", rolling: sometimes}}\n", "cannot unmarshal !!str `sometimes` into bool"},
		"pre_start: a list":                {web + ", pre_start: [a]}}\n", "cannot unmarshal !!seq into appfile.command"},
		"pre_start: no command":            {web + ", pre_start: {user: '33'}}}\n", "containers: web: pre_start: give entrypoint or command"},
		"pre_start: empty":                 {web + ", pre_start: {command: []}}}\n", "containers: web: pre_start: command: give at least one argument"},
		"pre_start: a name":                {web + ", pre_start: {command: [a], user: www-data}}}\n", `containers: web: pre_start: user: "www-data" isn't a user's ID`},
		"pre_start: two colons":            {web + ", pre_start: {command: [a], user: '33:33:33'}}}\n", "containers: web: pre_start: user:"},
		"pre_start: negative":              {web + ", pre_start: {command: [a], user: -1}}}\n", "containers: web: pre_start: user:"},
		"pre_start: leading zero":          {web + ", pre_start: {command: [a], user: '033'}}}\n", "containers: web: pre_start: user:"},
		"pre_start: uid over int32":        {web + ", pre_start: {command: [a], user: '2147483648'}}}\n", "containers: web: pre_start: user:"},
		"pre_start: uid overflow":          {web + ", pre_start: {command: [a], user: '9223372036854775808'}}}\n", "containers: web: pre_start: user:"},
		"pre_start: gid overflow":          {web + ", pre_start: {command: [a], user: '33:9223372036854775808'}}}\n", "containers: web: pre_start: user:"},
		"pre_start: a field":               {web + ", pre_start: {command: [a], timeout: 5}}}\n", "timeout"},
		"cron key under container":         {web + ", cron: {nightly: {schedule: '0 3 * * *', command: [a]}}}}\n", "field cron not found"},
		"cron: its name":                   {"name: shop\ncron: {Nightly: {image: alpine, schedule: '0 3 * * *'}}\n", "cron:"},
		"cron: bad name with null":         {"name: shop\ncontainers: {web: {image: nginx}}\ncron: {Nightly: null}\n", "cron:"},
		"cron: no source":                  {"name: shop\ncron: {nightly: {schedule: '0 3 * * *'}}\n", "cron: nightly: give one of from, build and image"},
		"cron: from and image":             {web + "}}\ncron: {nightly: {from: web, image: alpine, schedule: '0 3 * * *', command: [a]}}\n", "cron: nightly: give one of from, build and image"},
		"cron: from and build":             {web + "}}\ncron: {nightly: {from: web, build: ., schedule: '0 3 * * *', command: [a]}}\n", "cron: nightly: give one of from, build and image"},
		"cron: image and build":            {"name: shop\ncron: {nightly: {image: alpine, build: ., schedule: '0 3 * * *'}}\n", "cron: nightly: give one of from, build and image"},
		"cron: all three sources":          {web + "}}\ncron: {nightly: {from: web, image: alpine, build: ., schedule: '0 3 * * *', command: [a]}}\n", "cron: nightly: give one of from, build and image"},
		"cron: from unknown container":     {web + "}}\ncron: {nightly: {from: missing, schedule: '0 3 * * *', command: [a]}}\n", `cron: nightly: from: unknown container "missing"`},
		"cron: from another cron job":      {"name: shop\ncron: {a: {image: alpine, schedule: '0 3 * * *'}, b: {from: a, schedule: '0 4 * * *', command: [x]}}\n", `cron: b: from: unknown container "a"`},
		"cron: from empty string":          {web + "}}\ncron: {nightly: {from: '', schedule: '0 3 * * *', command: [a]}}\n", "from"},
		"cron: from int":                   {web + "}}\ncron: {nightly: {from: 123, schedule: '0 3 * * *', command: [a]}}\n", "cannot unmarshal !!int"},
		"cron: from without cmd or ep":     {web + "}}\ncron: {nightly: {from: web, schedule: '0 3 * * *'}}\n", "cron: nightly: give entrypoint or command when using from"},
		"cron: no schedule":                {"name: shop\ncron: {nightly: {image: alpine}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: null schedule":              {"name: shop\ncron: {nightly: {image: alpine, schedule: null}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: empty schedule":             {"name: shop\ncron: {nightly: {image: alpine, schedule: ''}}\n", "schedule"},
		"cron: int schedule":               {"name: shop\ncron: {nightly: {image: alpine, schedule: 123}}\n", "cannot unmarshal !!int"},
		"cron: four fields":                {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * *'}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: six fields":                 {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 0 3 * * *'}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: a macro":                    {"name: shop\ncron: {nightly: {image: alpine, schedule: '@daily'}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: a newline in schedule":      {"name: shop\ncron: {nightly: {image: alpine, schedule: \"0\\n3 * * *\"}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: a field's sign":             {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * $'}}\n", "cron: nightly: schedule: give a crontab expression of five fields"},
		"cron: a user's name":              {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', user: root}}\n", "cron: nightly: user:"},
		"cron: uid over int32":             {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', user: '4294967296'}}\n", "cron: nightly: user:"},
		"cron: uid overflow":               {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', user: '99999999999999999999'}}\n", "cron: nightly: user:"},
		"cron: concurrency unknown":        {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', concurrency: forbid}}\n", "field concurrency not found"},
		"cron: port unknown":               {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', port: 80}}\n", "field port not found"},
		"cron: replicas unknown":           {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', replicas: 1}}\n", "field replicas not found"},
		"cron: rolling unknown":            {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', rolling: true}}\n", "field rolling not found"},
		"cron: stop_delay unknown":         {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', stop_delay: 5}}\n", "field stop_delay not found"},
		"cron: healthcheck unknown":        {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', healthcheck: /up}}\n", "field healthcheck not found"},
		"cron: pre_start unknown":          {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', pre_start: {command: [a]}}}\n", "field pre_start not found"},
		"cron: host unknown":               {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', host: a.example.com}}\n", "field host not found"},
		"cron: hosts unknown":              {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', hosts: [a.example.com]}}\n", "field hosts not found"},
		"cron: default_host unknown":       {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', default_host: true}}\n", "field default_host not found"},
		"cron: nested cron unknown":        {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', cron: {}}}\n", "field cron not found"},
		"cron: bad env name with null":     {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', env: {A-B: null}}}\n", "cron: nightly: env:"},
		"cron: bad vol name with null":     {"name: shop\ncron: {nightly: {image: alpine, schedule: '0 3 * * *', volumes: {Data: null}}}\n", "cron: nightly: volumes:"},
		"cron: empty cron map alone":       {"name: shop\ncron: {}\n", "give at least one container or cron job"},
		"cron: null cron alone":            {"name: shop\ncron: null\n", "give at least one container or cron job"},
		"cron: null job alone":             {"name: shop\ncron: {nightly: null}\n", "give at least one container or cron job"},
		"check: empty shorthand":           {web + ", healthcheck: ''}}\n", "healthcheck"},
		"check: int shorthand":             {web + ", healthcheck: 123}}\n", "cannot unmarshal !!int"},
		"check: path int scalar":           {web + ", healthcheck: {path: 123}}}\n", "cannot unmarshal !!int"},
		"check: path bool scalar":          {web + ", healthcheck: {path: true}}}\n", "cannot unmarshal !!bool"},
		"check: empty path":                {web + ", healthcheck: {path: ''}}}\n", `containers: web: healthcheck: path: "" doesn't start with a slash`},
		"check: neither":                   {web + ", healthcheck: {}}}\n", "containers: web: healthcheck: give one of path and command"},
		"check: both":                      {web + ", healthcheck: {path: /up, command: [a]}}}\n", "containers: web: healthcheck: give one of path and command"},
		"check: no slash":                  {web + ", healthcheck: {path: up}}}\n", `containers: web: healthcheck: path: "up" doesn't start with a slash`},
		"check: no port":                   {"name: shop\ncontainers: {web: {image: i, healthcheck: {path: /up}}}\n", "containers: web: healthcheck: path: give the port the container serves HTTP on too"},
		"check: empty command":             {web + ", healthcheck: {command: []}}}\n", "containers: web: healthcheck: command: give the program to run, and its arguments"},
		"check: host alone":                {web + ", healthcheck: {host: a.example.com}}}\n", "containers: web: healthcheck: give one of path and command"},
		"check: host with command":         {web + ", healthcheck: {command: [ok], host: a.example.com}}}\n", "containers: web: healthcheck: host: only an HTTP healthcheck with path takes a host"},
		"check: empty host with command":   {web + ", healthcheck: {command: [ok], host: ''}}}\n", "containers: web: healthcheck: host: only an HTTP healthcheck with path takes a host"},
		"check: empty host with path":      {web + ", healthcheck: {path: /up, host: ''}}}\n", `containers: web: healthcheck: host: "" isn't a host name`},
		"check: bad host":                  {web + ", healthcheck: {path: /up, host: 'a b'}}}\n", "containers: web: healthcheck: host:"},
		"check: host not a string":         {web + ", healthcheck: {path: /up, host: [a.example.com]}}}\n", "line 4: cannot unmarshal !!seq into a host name"},
		"check: host int scalar":           {web + ", healthcheck: {path: /up, host: 123}}}\n", "line 4: cannot unmarshal !!int into a host name"},
		"check: host bool scalar":          {web + ", healthcheck: {path: /up, host: true}}}\n", "line 4: cannot unmarshal !!bool into a host name"},
		"check: host float scalar":         {web + ", healthcheck: {path: /up, host: 1.5}}}\n", "line 4: cannot unmarshal !!float into a host name"},
		"check: host timestamp scalar":     {web + ", healthcheck: {path: /up, host: 2026-01-01}}}\n", "line 4: cannot unmarshal !!timestamp into a host name"},
		"check: host alias to int":         {web + ", env: {N: &n 123}, healthcheck: {path: /up, host: *n}}}\n", "line 4: cannot unmarshal !!int into a host name"},
		"check: a field":                   {web + ", healthcheck: {path: /up, interval: 5}}}\n", "interval"},
		"stop_delay: negative":             {web + ", stop_delay: -1}}\n", "containers: web: stop_delay: can't be negative"},
		"env: not a map":                   {web + ", env: [A]}}\n", "env"},
		"unknown objects key":              {"name: web\nobjects: {web: {image: nginx}}\n", "objects"},
		"no containers":                    {"name: shop\ncontainers: {}\n", "give at least one container or cron job"},
		"a top-level build":                {web + "}}\nbuild: {dockerfile: .}\n", "build: each container gives its own"},
		"a null container alone":           {"name: shop\ncontainers: {web: }\n", "give at least one container or cron job"},
		"an empty container map":           {"name: shop\ncontainers: {web: {}}\n", "containers: web: give one of build and image"},
		"containers null":                  {"name: shop\ncontainers: null\n", "give at least one container or cron job"},
		"empty image":                      {"name: shop\ncontainers: {web: {image: ''}}\n", "image"},
		"int image":                        {"name: shop\ncontainers: {web: {image: 123}}\n", "cannot unmarshal !!int"},
		"empty build shorthand":            {"name: shop\ncontainers: {web: {build: ''}}\n", "build"},
		"int build shorthand":              {"name: shop\ncontainers: {web: {build: 123}}\n", "cannot unmarshal !!int"},
		"bool build shorthand":             {"name: shop\ncontainers: {web: {build: true}}\n", "cannot unmarshal !!bool"},
		"list build shorthand":             {"name: shop\ncontainers: {web: {build: [.]}}\n", "cannot unmarshal !!seq"},
		"empty dockerfile in build map":    {"name: shop\ncontainers: {web: {build: {dockerfile: ''}}}\n", "dockerfile"},
		"empty railpack in build map":      {"name: shop\ncontainers: {web: {build: {railpack: ''}}}\n", "railpack"},
		"unknown field in build map":       {"name: shop\ncontainers: {web: {build: {dockerfile: ., target: prod}}}\n", "target"},
		"no build nor image":               {"name: shop\ncontainers: {web: {port: 80}}\n", "containers: web: give one of build and image"},
		"a build and an image":             {web + ", image: nginx}}\n", "containers: web: give one of build and image"},
		"a container's builds":             {"name: shop\ncontainers: {web: {build: {dockerfile: ., railpack: .}}}\n", "containers: web: build: give one of dockerfile and railpack"},
		"a build's directory":              {"name: shop\ncontainers: {web: {build: {dockerfile: deploy}}}\n", "containers: web: build: dockerfile:"},
		"an image with a space":            {"name: shop\ncontainers: {web: {image: 'nginx latest'}}\n", "containers: web: image:"},
		"an image with carriage return":    {"name: shop\ncontainers: {web: {image: \"nginx:1\\r\"}}\n", "containers: web: image:"},
		"an image with escape sequence":    {"name: shop\ncontainers: {web: {image: \"nginx:1\\e[31m\"}}\n", "containers: web: image:"},
		"a container's name":               {"name: shop\ncontainers: {Web: {image: nginx}}\n", "containers:"},
		"a name with a digit":              {"name: shop\ncontainers: {1web: {image: nginx}}\n", "must start with a letter"},
		"an empty command":                 {web + ", command: []}}\n", "containers: web: command:"},
		"an empty entrypoint":              {web + ", entrypoint: []}}\n", "containers: web: entrypoint:"},
		"an empty entrypoint program":      {web + ", entrypoint: ['', -v]}}\n", "containers: web: entrypoint:"},
		"command as string":                {web + ", command: echo hi}}\n", "cannot unmarshal !!str"},
		"entrypoint as string":             {web + ", entrypoint: /bin/sh}}\n", "cannot unmarshal !!str"},
		"command with null element":        {web + ", command: [a, null]}}\n", "cannot unmarshal !!null"},
		"entrypoint with map element":      {web + ", entrypoint: [{a: b}]}}\n", "cannot unmarshal !!map"},
		"command with nested list":         {web + ", command: [[a]]}}\n", "cannot unmarshal !!seq"},
		"pre_start empty entrypoint arg0":  {web + ", pre_start: {entrypoint: ['']}}}\n", "containers: web: pre_start: entrypoint:"},
		"pre_start command as string":      {web + ", pre_start: {command: migrate}}}\n", "cannot unmarshal !!str"},
		"healthcheck command as string":    {web + ", healthcheck: {command: ok}}}\n", "cannot unmarshal !!str"},
		"healthcheck command null elem":    {web + ", healthcheck: {command: [ok, null]}}}\n", "cannot unmarshal !!null"},
		"healthcheck command empty arg0":   {web + ", healthcheck: {command: ['']}}}\n", "containers: web: healthcheck: command:"},
		"user empty string":                {web + ", user: ''}}\n", "containers: web: user:"},
		"user bool":                        {web + ", user: true}}\n", "cannot unmarshal !!bool"},
		"user float":                       {web + ", user: 1.5}}\n", "cannot unmarshal !!float"},
		"user map":                         {web + ", user: {uid: 1000}}}\n", "cannot unmarshal !!map"},
		"user list":                        {web + ", user: [1000]}}\n", "cannot unmarshal !!seq"},
		"user leading zero int":            {web + ", user: 033}}\n", "containers: web: user:"},
		"user negative int":                {web + ", user: -1}}\n", "containers: web: user:"},
		"user name":                        {web + ", user: root}}\n", "containers: web: user:"},
		"pre_start user bool":              {web + ", pre_start: {command: [a], user: true}}}\n", "cannot unmarshal !!bool"},
		"pre_start user float":             {web + ", pre_start: {command: [a], user: 1.5}}}\n", "cannot unmarshal !!float"},
		"pre_start user empty":             {web + ", pre_start: {command: [a], user: ''}}}\n", "containers: web: pre_start: user:"},
		"zero replicas":                    {web + ", replicas: 0}}\n", "containers: web: replicas: must be at least 1"},
		"port zero":                        {"name: shop\ncontainers: {web: {image: nginx, port: 0}}\n", "containers: web: port:"},
		"a port too large":                 {"name: shop\ncontainers: {web: {image: nginx, port: 65536}}\n", "containers: web: port:"},
		"host key under container":         {web + ", host: a.example.com}}\n", "field host not found"},
		"hosts key under container":        {web + ", hosts: [a.example.com]}}\n", "field hosts not found"},
		"default_host key under container": {web + ", default_host: true}}\n", "field default_host not found"},
		"proxy unknown route field":        {web + "}}\nproxy: {site: {host: a.example.com, to: web, extra: 1}}\n", "field extra not found"},
		"proxy bad route name":             {web + "}}\nproxy: {Site: {host: a.example.com, to: web}}\n", "proxy: "},
		"proxy neither host nor default":   {web + "}}\nproxy: {site: {to: web}}\n", "proxy: site: give one of host and default_host"},
		"proxy both host and default":      {web + "}}\nproxy: {site: {host: a.example.com, default_host: true, to: web}}\n", "proxy: site: give one of host and default_host"},
		"proxy empty host":                 {web + "}}\nproxy: {site: {host: '', to: web}}\n", "host can't be empty"},
		"proxy bad host":                   {web + "}}\nproxy: {site: {host: 'a b', to: web}}\n", "proxy: site: host:"},
		"proxy host int":                   {web + "}}\nproxy: {site: {host: 123, to: web}}\n", "cannot unmarshal !!int into a host name"},
		"proxy host list":                  {web + "}}\nproxy: {site: {host: [a.example.com], to: web}}\n", "cannot unmarshal !!seq into a host name"},
		"proxy host alias to int":          {web + ", env: {N: &n 123}}}\nproxy: {site: {host: *n, to: web}}\n", "cannot unmarshal !!int into a host name"},
		"proxy default_host string":        {web + "}}\nproxy: {site: {default_host: \"true\", to: web}}\n", "default_host"},
		"proxy default_host int":           {web + "}}\nproxy: {site: {default_host: 1, to: web}}\n", "default_host"},
		"proxy default_host bad bool":      {web + "}}\nproxy: {site: {default_host: yes please, to: web}}\n", "default_host"},
		"proxy default_host duplicate key": {web + "}}\nproxy: {site: {default_host: true, default_host: true, to: web}}\n", "default_host"},
		"proxy no to or paths":             {web + "}}\nproxy: {site: {host: a.example.com}}\n", "proxy: site: give to or paths"},
		"proxy empty paths map":            {web + "}}\nproxy: {site: {host: a.example.com, paths: {}}}\n", "proxy: site: give to or paths"},
		"proxy to empty string":            {web + "}}\nproxy: {site: {host: a.example.com, to: ''}}\n", "target container can't be empty"},
		"proxy to non-string":              {web + "}}\nproxy: {site: {host: a.example.com, to: 123}}\n", "cannot unmarshal !!int into a container name"},
		"proxy to unknown container":       {web + "}}\nproxy: {site: {host: a.example.com, to: missing}}\n", `proxy: site: to: unknown container "missing"`},
		"proxy to portless container":      {"name: shop\ncontainers: {web: {image: nginx}}\nproxy: {site: {host: a.example.com, to: web}}\n", "proxy: site: to: container web has no port"},
		"proxy to and root path both":      {web + "}}\nproxy: {site: {host: a.example.com, to: web, paths: {'/': web}}}\n", "proxy: site: give / in to or paths, not both"},
		"proxy paths not a map":            {web + "}}\nproxy: {site: {host: a.example.com, paths: [web]}}\n", "cannot unmarshal !!seq into a map of paths"},
		"proxy path empty target":          {web + "}}\nproxy: {site: {host: a.example.com, paths: {'/api': ''}}}\n", "target container can't be empty"},
		"proxy path int target":            {web + "}}\nproxy: {site: {host: a.example.com, paths: {'/api': 123}}}\n", "cannot unmarshal !!int into a container name"},
		"proxy path trailing slash":        {web + "}}\nproxy: {site: {host: a.example.com, paths: {'/api/': web}}}\n", "proxy: site: paths:"},
		"proxy path relative":              {web + "}}\nproxy: {site: {host: a.example.com, paths: {'api': web}}}\n", "proxy: site: paths:"},
		"proxy path query":                 {web + "}}\nproxy: {site: {host: a.example.com, paths: {'/api?a=1': web}}}\n", "proxy: site: paths:"},
		"proxy path fragment":              {web + "}}\nproxy: {site: {host: a.example.com, paths: {'/api#top': web}}}\n", "proxy: site: paths:"},
		"proxy path unknown container":     {web + "}}\nproxy: {site: {host: a.example.com, paths: {'/api': missing}}}\n", `proxy: site: paths: /api: unknown container "missing"`},
		"proxy path portless container":    {"name: shop\ncontainers: {web: {image: nginx}}\nproxy: {site: {host: a.example.com, paths: {'/api': web}}}\n", "proxy: site: paths: /api: container web has no port"},
		"proxy duplicate custom host":      {web + "}}\nproxy: {a: {host: a.example.com, to: web}, b: {host: a.example.com, to: web}}\n", "proxy: b: host: a.example.com is a's already"},
		"negative replicas":                {web + ", replicas: -1}}\n", "containers: web: replicas: must be at least 1"},
		"secret list rejected":             {"name: web\ncontainers: {web: {image: nginx}}\nsecrets: [A]\n", "cannot unmarshal !!seq into a map of secrets"},
		"secret name":                      {"name: web\ncontainers: {web: {image: nginx}}\nsecrets: {db-url: X}\n", "secrets:"},
		"secret empty value":               {"name: web\ncontainers: {web: {image: nginx}}\nsecrets: {A: ''}\n", "secret store key can't be empty"},
		"secret int value":                 {"name: web\ncontainers: {web: {image: nginx}}\nsecrets: {A: 123}\n", "cannot unmarshal !!int into a secret store key"},
		"unused secret mapping":            {"name: web\ncontainers: {web: {image: nginx}}\nsecrets: {A: STORE_A}\n", "secrets: A: not referenced by any container or cron job"},
		"unknown field":                    {"name: web\ncontainers: {web: {image: nginx}}\nport: 80\n", "port"},
		"a container's field":              {web + ", ports: [80]}}\n", "ports"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := appfile.Read(appDir(t, tc.content), "")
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
		if err := appfile.CheckName(name); err != nil {
			t.Errorf("CheckName(%q): %v", name, err)
		}
		for file, content := range map[string]string{
			"a host and secrets":   "name: " + name + "\ncontainers: {web: {image: nginx, port: 80, env: {A: '${secrets.A}'}}}\nproxy: {site: {host: a.example.com, to: web}}\nsecrets: {A: STORE_A}\n",
			"a container so named": "name: shop\ncontainers: {" + name + ": {image: nginx}}\n",
			"a route so named":     "name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {" + name + ": {host: a.example.com, to: web}}\n",
			"an image alone":       "name: " + name + "\ncontainers: {web: {image: nginx}}\n",
		} {
			dir := appDir(t, content)
			if _, err := appfile.Read(dir, ""); err != nil {
				t.Errorf("%s, named %q: %v", file, name, err)
			}
			if got, err := appfile.ReadRef(dir, ""); err != nil || (file != "a container so named" && file != "a route so named" && got.Name != name) {
				t.Errorf("ReadRef of %s, named %q: %+v, %v", file, name, got, err)
			}
		}
	}
	for _, name := range []string{"", "1web", "-web", "web-", "Web", "we_b", "we.b", "web/api", long + "a", "{web", "`web"} {
		if err := appfile.CheckName(name); err == nil {
			t.Errorf("CheckName took %q", name)
		}
	}
}

func TestProxyRoutesReadCustomDefaultAndPaths(t *testing.T) {
	app, err := appfile.Read(appDir(t, `name: shop
containers:
  api: {image: a, port: 3000}
  web: {image: a, port: 8080}
proxy:
  site:
    host: shop.example.com
    to: web
    paths:
      /api: api
      /dropped: null
  preview:
    default_host: true
    to: web
  apionly:
    host: api.example.com
    paths:
      /v1: api
  gone: null
`), "")
	if err != nil {
		t.Fatal(err)
	}
	want := []model.Route{
		{Name: "apionly", Host: "api.example.com", Paths: []model.RoutePath{{Path: "/v1", Container: "api"}}},
		{Name: "preview", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
	}
	gotApp := mustApp(t, app)
	if !reflect.DeepEqual(gotApp.Routes, want) {
		t.Errorf("routes =\n%+v\nwant\n%+v", gotApp.Routes, want)
	}
}

func TestRollingAppliesToAllContainers(t *testing.T) {
	for name, tc := range map[string]struct {
		base            string
		environment     string
		environmentFile string
		wantStrategy    model.DeployStrategy
		wantRecreate    bool
		wantReplicas    int
	}{
		"no volumes omitted": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx}}\n",
			wantStrategy: model.StrategyDefault,
			wantRecreate: false,
			wantReplicas: 1,
		},
		"no volumes rolling true": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: true}}\n",
			wantStrategy: model.StrategyRolling,
			wantRecreate: false,
			wantReplicas: 1,
		},
		"no volumes rolling false": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: false}}\n",
			wantStrategy: model.StrategyRecreate,
			wantRecreate: true,
			wantReplicas: 1,
		},
		"no volumes rolling false multiple replicas": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: false, replicas: 3}}\n",
			wantStrategy: model.StrategyRecreate,
			wantRecreate: true,
			wantReplicas: 3,
		},
		"no volumes rolling null": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: null}}\n",
			wantStrategy: model.StrategyDefault,
			wantRecreate: false,
			wantReplicas: 1,
		},
		"volumes omitted": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}}}\n",
			wantStrategy: model.StrategyDefault,
			wantRecreate: true,
			wantReplicas: 1,
		},
		"volumes rolling true": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: true}}\n",
			wantStrategy: model.StrategyRolling,
			wantRecreate: false,
			wantReplicas: 1,
		},
		"volumes rolling false": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: false}}\n",
			wantStrategy: model.StrategyRecreate,
			wantRecreate: true,
			wantReplicas: 1,
		},
		"volumes rolling null": {
			base:         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: null}}\n",
			wantStrategy: model.StrategyDefault,
			wantRecreate: true,
			wantReplicas: 1,
		},
		"environment enables recreate without volumes": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {rolling: false, replicas: 2}}\n",
			wantStrategy:    model.StrategyRecreate,
			wantRecreate:    true,
			wantReplicas:    2,
		},
		"environment enables rolling over recreate": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: false}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {rolling: true}}\n",
			wantStrategy:    model.StrategyRolling,
			wantRecreate:    false,
			wantReplicas:    1,
		},
		"environment clears rolling to default": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: false}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {rolling: null}}\n",
			wantStrategy:    model.StrategyDefault,
			wantRecreate:    false,
			wantReplicas:    1,
		},
		"environment clears rolling to default on volumes": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: true}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {rolling: null}}\n",
			wantStrategy:    model.StrategyDefault,
			wantRecreate:    true,
			wantReplicas:    1,
		},
		"environment clears rolling with empty value on volumes": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: true}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {rolling: }}\n",
			wantStrategy:    model.StrategyDefault,
			wantRecreate:    true,
			wantReplicas:    1,
		},
		"environment drops volumes keeping rolling true": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: true}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {volumes: null}}\n",
			wantStrategy:    model.StrategyRolling,
			wantRecreate:    false,
			wantReplicas:    1,
		},
		"environment drops volumes keeping rolling false with replicas": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: false}}\n",
			environment:     "prod",
			environmentFile: "environment: prod\ncontainers: {web: {volumes: null, replicas: 2}}\n",
			wantStrategy:    model.StrategyRecreate,
			wantRecreate:    true,
			wantReplicas:    2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			files := map[string]string{appfile.FileName: tc.base}
			if tc.environment != "" {
				files[appfile.EnvironmentFileName(tc.environment)] = tc.environmentFile
			}
			spec, err := appfile.Read(appFiles(t, files), tc.environment)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			c := mustApp(t, spec).Containers[0]
			if c.Strategy != tc.wantStrategy {
				t.Errorf("Strategy = %v, want %v", c.Strategy, tc.wantStrategy)
			}
			if c.Recreate() != tc.wantRecreate {
				t.Errorf("Recreate() = %t, want %t", c.Recreate(), tc.wantRecreate)
			}
			if c.Replicas != tc.wantReplicas {
				t.Errorf("Replicas = %d, want %d", c.Replicas, tc.wantReplicas)
			}
		})
	}
}

func TestRollingEnvironmentMergeRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		base            string
		environmentFile string
		wantFile        string
		wantMessage     string
	}{
		"environment adds volume to multi-replica rolling false": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, replicas: 2, rolling: false}}\n",
			environmentFile: "environment: prod\ncontainers: {web: {volumes: {data: /data}}}\n",
			wantFile:        "app.yaml with app.prod.yaml",
			wantMessage:     "containers: web: replicas: a container with volumes runs as one replica",
		},
		"environment adds volume to multi-replica rolling true": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, replicas: 2, rolling: true}}\n",
			environmentFile: "environment: prod\ncontainers: {web: {volumes: {data: /data}}}\n",
			wantFile:        "app.yaml with app.prod.yaml",
			wantMessage:     "containers: web: replicas: a container with volumes runs as one replica",
		},
		"environment sets non-bool rolling": {
			base:            "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx}}\n",
			environmentFile: "environment: prod\ncontainers: {web: {rolling: maybe}}\n",
			wantFile:        "app.prod.yaml:",
			wantMessage:     "cannot unmarshal !!str `maybe` into bool",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := appfile.Read(appFiles(t, map[string]string{
				appfile.FileName:                    tc.base,
				appfile.EnvironmentFileName("prod"): tc.environmentFile,
			}), "prod")
			if err == nil {
				t.Fatal("Read succeeded, want error")
			}
			if !strings.Contains(err.Error(), tc.wantFile) || !strings.Contains(err.Error(), tc.wantMessage) {
				t.Errorf("Read = %v, want %q and %q", err, tc.wantFile, tc.wantMessage)
			}
		})
	}
}

func TestReadTakes(t *testing.T) {
	for name, content := range map[string]string{
		"an app named as its certificate's secret, without secrets": "name: web-tls\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: a.example.com, to: web}}\n",
		"a container without a port":                                "name: shop\ncontainers: {jobs: {image: nginx}}\n",
		"empty proxy map":                                           "name: shop\ncontainers: {jobs: {image: nginx}}\nproxy: {}\n",
		"null proxy section":                                        "name: shop\ncontainers: {jobs: {image: nginx}}\nproxy:\n",
		"two routes":                                                "name: shop\ncontainers: {api: {image: a, port: 80}, web: {image: b, port: 80}}\nproxy: {api: {host: a.example.com, to: api}, web: {host: b.example.com, to: web}}\n",
		"paths only with root":                                      "name: shop\ncontainers: {web: {image: b, port: 80}}\nproxy: {site: {host: b.example.com, paths: {'/': web}}}\n",
		"default_host route with paths":                             "name: shop\ncontainers: {web: {image: b, port: 80}}\nproxy: {site: {default_host: true, paths: {'/api': web}}}\n",
		"healthcheck host with path":                                "name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: health.example.com}}}\n",
		"healthcheck shorthand path":                                "name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: /up}}\n",
		"build shorthand dir":                                       "name: shop\ncontainers: {web: {build: .}}\n",
		"command with empty-string arg":                             "name: shop\ncontainers: {web: {image: nginx, command: ['', --flag]}}\n",
		"pre_start command with empty-string arg":                   "name: shop\ncontainers: {web: {image: nginx, pre_start: {command: ['']}}}\n",
		"container user int zero":                                   "name: shop\ncontainers: {web: {image: nginx, user: 0}}\n",
		"container user uid gid":                                    "name: shop\ncontainers: {web: {image: nginx, user: '1000:1000'}}\n",
		"unlisted direct secret lookup":                             "name: shop\ncontainers: {web: {image: nginx, env: {A: '${secrets.A}'}}}\n",
		"empty secrets map":                                         "name: shop\ncontainers: {web: {image: nginx}}\nsecrets: {}\n",
		"null secrets map":                                          "name: shop\ncontainers: {web: {image: nginx}}\nsecrets: null\n",
		"env null unsets variable":                                  "name: shop\ncontainers: {web: {image: nginx, env: {A: }}}\n",
		"a command as the check, without a port":                    "name: shop\ncontainers: {web: {image: nginx, healthcheck: {command: [a]}}}\n",
		"rolling: false with volumes":                               "name: shop\ncontainers: {web: {image: nginx, volumes: {a: /a}, rolling: false}}\n",
		"rolling: true without volumes":                             "name: shop\ncontainers: {web: {image: nginx, rolling: true}}\n",
		"rolling: false without volumes":                            "name: shop\ncontainers: {web: {image: nginx, rolling: false}}\n",
		"one replica with volumes":                                  "name: shop\ncontainers: {web: {image: nginx, volumes: {a: /a}, replicas: 1}}\n",
		"an empty env":                                              "name: shop\ncontainers: {web: {image: nginx, env: {}}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			spec, err := appfile.Read(appDir(t, content), "")
			if err != nil {
				t.Fatal(err)
			}
			app := mustApp(t, spec)
			if app.Containers[len(app.Containers)-1].Replicas != 1 {
				t.Errorf("replicas = %d", app.Containers[0].Replicas)
			}
		})
	}
}

func TestNamesAndAHostsLabelsAreDNSLabels(t *testing.T) {
	for name, content := range map[string]string{
		"leading digit":           "name: 1web\ncontainers: {web: {image: nginx}}\n",
		"host label of 64":        "name: web\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: " + strings.Repeat("a", 64) + ".example.com, to: web}}\n",
		"container name of 64":    "name: web\ncontainers: {" + strings.Repeat("a", 64) + ": {image: nginx}}\n",
		"container name's hyphen": "name: web\ncontainers: {web-: {image: nginx}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := appfile.Read(appDir(t, content), ""); err == nil {
				t.Error("taken")
			}
		})
	}
	for name, content := range map[string]string{
		"app name of 63":       "name: " + strings.Repeat("a", 63) + "\ncontainers: {web: {image: nginx, port: 80}}\n",
		"container name of 63": "name: web\ncontainers: {" + strings.Repeat("a", 63) + ": {image: nginx}}\n",
		"host label of 63":     "name: web\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: " + strings.Repeat("a", 63) + ".example.com, to: web}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := appfile.Read(appDir(t, content), ""); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestReadRefReadsOnlyTheProjectEnvironmentAndName(t *testing.T) {
	dir := appFiles(t, map[string]string{
		appfile.FileName: "project: acme\nenvironment: main\nname: web\ncontainers: {web: {build: {dockerfile: gone}}}\nunknown: 1\n",
		"app.prod.yaml":  "environment: prod\nreplicas: many\n",
		"app.dev.yaml":   "",
	})
	ref, err := appfile.ReadRef(dir, "prod")
	if want := (appfile.Ref{Project: "acme", Environment: "prod", Name: "web"}); err != nil || ref != want {
		t.Errorf("ReadRef = %+v, %v, want %+v", ref, err, want)
	}
	if ref, err = appfile.ReadRef(dir, "dev"); err != nil || ref.Environment != "main" || ref.Name != "web" {
		t.Errorf("ReadRef of an environment that overrides nothing = %+v, %v", ref, err)
	}
}

const sample = `project: shop
environment: main
name: web
containers:
  web:    {build: {dockerfile: .}, port: 8080, env: {DB_PASSWORD: "${secrets.DB_PASSWORD}"}}
  worker: {build: {dockerfile: .}, command: [bin/worker]}
secrets:
  DB_PASSWORD: SHOP_DB_PASSWORD
`

const sampleProd = `environment: prod
containers:
  web:    {replicas: 3}
  worker: {replicas: 2}
proxy:
  site: {host: shop.example, to: web}
  www:  {host: www.shop.example, to: web}
`

func TestAnEnvironmentsFileIsMergedOntoTheDeployFile(t *testing.T) {
	dir := appFiles(t, map[string]string{appfile.FileName: sample, "app.prod.yaml": sampleProd, "app.staging.yaml": "environment: staging\n"})
	prod, err := appfile.Read(dir, "prod")
	if err != nil {
		t.Fatal(err)
	}
	build := appfile.Build{Dockerfile: dir}
	wantApp := model.App{
		Project: "shop", Environment: "prod", Name: "web",
		Containers: []model.Container{
			{Name: "web", Port: 8080, Replicas: 3, StopDelay: 5, Env: map[string]model.Value{"DB_PASSWORD": {Secret: true}}},
			{Name: "worker", Command: []string{"bin/worker"}, Replicas: 2},
		},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "www", Host: "www.shop.example", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	wantSecrets := []appfile.SecretRef{{Name: "DB_PASSWORD", StoreKey: "SHOP_DB_PASSWORD"}}
	wantBuilds := map[string]appfile.Build{"web": build, "worker": build}
	if got := mustApp(t, prod); !reflect.DeepEqual(got, wantApp) || !maps.Equal(prod.ContainerBuilds, wantBuilds) || !slices.Equal(prod.Secrets, wantSecrets) || prod.Dir != dir {
		t.Errorf("prod =\n%+v / %+v, want\n%+v / %+v", got, prod.Secrets, wantApp, wantSecrets)
	}
	staging, err := appfile.Read(dir, "staging")
	if err != nil {
		t.Fatal(err)
	}
	wantApp.Environment = "staging"
	wantApp.Routes = nil
	wantApp.Containers[0].Replicas, wantApp.Containers[1].Replicas = 1, 1
	if got := mustApp(t, staging); !reflect.DeepEqual(got, wantApp) || !slices.Equal(staging.Secrets, wantSecrets) {
		t.Errorf("staging =\n%+v, want\n%+v", got, wantApp)
	}
}

func TestADeployFileIsReadAloneAndAnEnvironmentsFileOnlyWhenItIsNamed(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, port: 80}}\n"
	dir := appFiles(t, map[string]string{
		appfile.FileName:   base,
		"app.prod.yaml":    "environment: prod\ncontainers: {web: {replicas: 3}}\n",
		"app.staging.yaml": "proxy: {site: {host: staging.example.com, to: web}}\n",
		"app.Broken.yaml":  "not: an app file\n",
		"app.broken.yaml":  "project: other\n",
	})
	for environment, want := range map[string]struct {
		env      string
		hosts    []string
		replicas int
	}{
		"":        {"main", nil, 1},
		"prod":    {"prod", nil, 3},
		"staging": {"main", []string{"staging.example.com"}, 1},
	} {
		spec, err := appfile.Read(dir, environment)
		if err != nil {
			t.Fatalf("Read of %q: %v", environment, err)
		}
		app := mustApp(t, spec)
		if web := app.Containers[0]; app.Environment != want.env || !slices.Equal(app.Hosts(), want.hosts) || web.Replicas != want.replicas || web.Port != 80 {
			t.Errorf("of %q the app read is %+v, want env %s with hosts %v and %d replicas", environment, app, want.env, want.hosts, want.replicas)
		}
		if ref, err := appfile.ReadRef(dir, environment); err != nil || ref.Environment != want.env || ref.Name != "web" {
			t.Errorf("ReadRef of %q = %+v, %v, want %s", environment, ref, err, want.env)
		}
		if environment != "" && appfile.EnvironmentFileName(environment) != "app."+environment+".yaml" {
			t.Errorf("the file of %s is %s", environment, appfile.EnvironmentFileName(environment))
		}
	}
	if _, err := appfile.Read(dir, "broken"); err == nil {
		t.Error("an environment's file that names a project is read when it is named")
	}

	alone := appFiles(t, map[string]string{appfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n"})
	if spec, err := appfile.Read(alone, ""); err != nil || spec.Ref.Environment != "main" || spec.Ref.Project != "shop" {
		t.Errorf("Read of an app file alone: %+v, %v", spec, err)
	}
	_, err := appfile.Read(appFiles(t, map[string]string{appfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\nproxy: {site: {host: a.example.com, to: web}}\n"}), "")
	if err == nil || !strings.HasSuffix(err.Error(), "app.yaml: proxy: site: to: container web has no port") || strings.Contains(err.Error(), " with ") {
		t.Errorf("Read of an app file alone that isn't one: %v, want it named alone", err)
	}
}

func TestAClusterKeyInADeployOrEnvironmentFileIsRefused(t *testing.T) {
	const valid = "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n"
	cases := []string{
		"cluster: prod\n",
		"cluster: acme/prod\n",
		"cluster:\n",
		"cluster: ~\n",
		"cluster: null\n",
		"cluster: ''\n",
		"cluster: {}\n",
		"cluster: []\n",
		"c: &c prod\ncluster: *c\n",
		"k: &k cluster\n*k: prod\n",
		"base: &b {cluster: prod}\n<<: *b\n",
	}
	wantMsg := "an app file doesn't name a cluster; pass -c <cluster ref> or run mooctl cluster use <cluster ref>"
	for _, snippet := range cases {
		baseDir := appFiles(t, map[string]string{appfile.FileName: valid + snippet})
		if _, err := appfile.Read(baseDir, ""); err == nil || !strings.Contains(err.Error(), "app.yaml: cluster: "+wantMsg) {
			t.Errorf("Read with %q in app.yaml: %v, want refusal %q", snippet, err, wantMsg)
		}
		if _, err := appfile.ReadRef(baseDir, ""); err == nil || !strings.Contains(err.Error(), "app.yaml: cluster: "+wantMsg) {
			t.Errorf("ReadRef with %q in app.yaml: %v, want refusal %q", snippet, err, wantMsg)
		}

		bothDir := appFiles(t, map[string]string{appfile.FileName: valid + snippet, "app.staging.yaml": "environment: staging\n"})
		if _, err := appfile.Read(bothDir, "staging"); err == nil || !strings.Contains(err.Error(), "app.yaml: cluster: "+wantMsg) {
			t.Errorf("Read with %q in app.yaml alongside app.staging.yaml: %v, want refusal %q", snippet, err, wantMsg)
		}
		if _, err := appfile.ReadRef(bothDir, "staging"); err == nil || !strings.Contains(err.Error(), "app.yaml: cluster: "+wantMsg) {
			t.Errorf("ReadRef with %q in app.yaml alongside app.staging.yaml: %v, want refusal %q", snippet, err, wantMsg)
		}

		envDir := appFiles(t, map[string]string{appfile.FileName: valid, "app.staging.yaml": snippet})
		if _, err := appfile.Read(envDir, "staging"); err == nil || !strings.Contains(err.Error(), "app.staging.yaml: cluster: "+wantMsg) {
			t.Errorf("Read with %q in app.staging.yaml: %v, want refusal %q", snippet, err, wantMsg)
		}
		if _, err := appfile.ReadRef(envDir, "staging"); err == nil || !strings.Contains(err.Error(), "app.staging.yaml: cluster: "+wantMsg) {
			t.Errorf("ReadRef with %q in app.staging.yaml: %v, want refusal %q", snippet, err, wantMsg)
		}
	}
}

func TestReadRefRefusesAFileOfMoreThanOneDocument(t *testing.T) {
	const base = "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n"
	for name, files := range map[string][2]string{
		"the environment's file, its environment in the second": {base, "{}\n---\nenvironment: staging\n"},
		"the environment's file, the second empty":              {base, "environment: staging\n---\n"},
		"the app file": {base + "---\nname: other\n", ""},
	} {
		dir := appFiles(t, map[string]string{appfile.FileName: files[0], "app.staging.yaml": files[1]})
		if ref, err := appfile.ReadRef(dir, "staging"); err == nil || !strings.HasSuffix(err.Error(), "more than one YAML document") {
			t.Errorf("ReadRef of %s: %+v, %v, want it refused", name, ref, err)
		}
		if _, err := appfile.Read(dir, "staging"); err == nil || !strings.HasSuffix(err.Error(), "more than one YAML document") {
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
  api: &api
    image: api:1
    port: 81
  jobs: *api
  merged:
    <<: *web
    port: 83
  several:
    <<: [*api, *web]
cron:
  nightly:
    from: web
    schedule: "0 3 * * *"
    command: [clean]
    env: {SEC: "${secrets.A}"}
secrets:
  A: STORE_A
`
	appOf := func(spec *appfile.File) model.App { return mustApp(t, spec) }
	web := func(spec *appfile.File) model.Container { a := appOf(spec); return a.Containers[len(a.Containers)-1] }
	for name, tc := range map[string]struct {
		environment string
		check       func(*appfile.File) bool
	}{
		"a value replaces the value": {"containers: {web: {port: 8080}}\n", func(spec *appfile.File) bool {
			return web(spec).Port == 8080 && web(spec).Image == "nginx:1"
		}},
		"a list replaces the list whole": {"containers: {web: {command: [serve]}}\nsecrets: {A: PROD_A}\n", func(spec *appfile.File) bool {
			return slices.Equal(web(spec).Command, []string{"serve"}) && slices.Equal(spec.Secrets, []appfile.SecretRef{{Name: "A", StoreKey: "PROD_A"}})
		}},
		"secrets null drops remappings to direct lookup": {"secrets: null\n", func(spec *appfile.File) bool {
			return slices.Equal(spec.Secrets, []appfile.SecretRef{{Name: "A", StoreKey: "A"}})
		}},
		"a map is merged key by key": {"containers: {web: {env: {B: c, D: d}}}\n", func(spec *appfile.File) bool {
			return maps.Equal(web(spec).Env, map[string]model.Value{"A": {Value: "a"}, "B": {Value: "c"}, "D": {Value: "d"}})
		}},
		"a cron job's schedule is overridden": {"cron: {nightly: {schedule: '0 4 * * *'}}\n", func(spec *appfile.File) bool {
			c := appOf(spec).Cron
			return len(c) == 1 && c[0].Schedule == "0 4 * * *" && slices.Equal(c[0].Command, []string{"clean"})
		}},
		"a key of the environment's file alone is kept": {"containers: {cache: {image: valkey:8}}\n", func(spec *appfile.File) bool {
			a := appOf(spec)
			return len(a.Containers) == 6 && a.Containers[1].Name == "cache" && a.Containers[1].Image == "valkey:8"
		}},
		"a key of the app file alone is kept": {"containers: {web: {replicas: 2}}\n", func(spec *appfile.File) bool {
			a := appOf(spec)
			return slices.Equal(spec.Secrets, []appfile.SecretRef{{Name: "A", StoreKey: "STORE_A"}}) && web(spec).Port == 80 && web(spec).Replicas == 2 && a.Containers[0].Image == "api:1"
		}},
		"a map given by an alias is merged, and the alias's other user is left": {"containers: {jobs: {port: 82}}\n", func(spec *appfile.File) bool {
			a := appOf(spec)
			api, jobs := a.Containers[0], a.Containers[1]
			return jobs.Port == 82 && jobs.Image == "api:1" && api.Port == 81
		}},
		"a key the environment's file doesn't know is refused, behind its alias too": {"x: &x {port: 83}\ncontainers: {api: *x}\n", nil},
		"a map the environment's file gives by its own alias is merged": {"containers: {web: &two {replicas: 2}, api: *two}\n", func(spec *appfile.File) bool {
			api := appOf(spec).Containers[0]
			return api.Replicas == 2 && api.Image == "api:1" && api.Port == 81 && web(spec).Replicas == 2 && web(spec).Port == 80
		}},
		"an override of a map with an anchor leaves the map's aliases as the app file has them": {"containers: {api: {port: 82}}\n", func(spec *appfile.File) bool {
			a := appOf(spec)
			api, jobs := a.Containers[0], a.Containers[1]
			return api.Port == 82 && jobs.Port == 81 && jobs.Image == "api:1"
		}},
		"a value with an anchor that is replaced stays what its aliases say": {"containers: {web: {image: nginx:2}}\nsecrets: {A: PROD_A}\n", func(spec *appfile.File) bool {
			return web(spec).Image == "nginx:2" && appOf(spec).Containers[2].Image == "nginx:1"
		}},
		"a map that comes through a merge key is merged key by key": {"containers: {merged: {env: {C: c}, port: 84}}\n", func(spec *appfile.File) bool {
			merged := appOf(spec).Containers[2]
			return merged.Name == "merged" && merged.Image == "nginx:1" && merged.Port == 84 && slices.Equal(merged.Command, []string{"serve", "--slow"}) &&
				maps.Equal(merged.Env, map[string]model.Value{"A": {Value: "a"}, "B": {Value: "b"}, "C": {Value: "c"}})
		}},
		"a key beside a merge key wins over the merged one, as in one file": {"containers: {merged: {replicas: 2}}\n", func(spec *appfile.File) bool {
			merged := appOf(spec).Containers[2]
			return merged.Port == 83 && merged.Replicas == 2
		}},
		"the environment's file gives keys through a merge key of its own": {"x: &x {replicas: 3}\ncontainers: {web: {<<: *x}}\n", nil},
		"the environment's merge key within a container is merged": {"containers: {web: &w {replicas: 3}, api: {<<: *w, port: 85}}\n", func(spec *appfile.File) bool {
			api := appOf(spec).Containers[0]
			return api.Replicas == 3 && api.Port == 85 && api.Image == "api:1" && web(spec).Replicas == 3
		}},
		"a key the environment's file gives by an alias is the app file's key": {"secrets: {A: &k web}\ncontainers: {*k : {replicas: 2}}\n", func(spec *appfile.File) bool {
			return web(spec).Replicas == 2 && web(spec).Port == 80 && web(spec).Image == "nginx:1" && len(appOf(spec).Containers) == 5
		}},
		"of several maps a merge key takes, an earlier one's keys win": {"containers: {several: {port: 86}}\n", func(spec *appfile.File) bool {
			several := appOf(spec).Containers[3]
			return several.Name == "several" && several.Image == "api:1" && several.Port == 86 && slices.Equal(several.Command, []string{"serve", "--slow"})
		}},
		"a null file leaves the app file": {"~\n", func(spec *appfile.File) bool { return web(spec).Port == 80 && len(appOf(spec).Containers) == 5 }},
		"a default host route added by the environment's file": {"proxy: {web: {default_host: true, to: web}}\n", func(spec *appfile.File) bool {
			routes := appOf(spec).Routes
			return len(routes) == 1 && routes[0].Name == "web" && routes[0].DefaultHost
		}},
		"a healthcheck is switched by a null beside the new key": {"containers: {web: {healthcheck: {path: , command: [ok]}}}\n", func(spec *appfile.File) bool {
			h := web(spec).Healthcheck
			return h != nil && h.Path == "" && slices.Equal(h.Command, []string{"ok"})
		}},
		"a healthcheck host is set by the environment's file": {"containers: {web: {healthcheck: {host: prod.example.com}}}\n", func(spec *appfile.File) bool {
			h := web(spec).Healthcheck
			return h != nil && h.Path == "/up" && h.Host == "prod.example.com"
		}},
		"a custom proxy route is added by the environment's file": {"proxy: {site: {host: a.example.com, to: web}}\n", func(spec *appfile.File) bool {
			routes := appOf(spec).Routes
			return len(routes) == 1 && routes[0].Host == "a.example.com"
		}},
		"an empty file leaves the app file":   {"", func(spec *appfile.File) bool { return web(spec).Port == 80 && len(appOf(spec).Containers) == 5 }},
		"a comment alone leaves the app file": {"# nothing differs\n", func(spec *appfile.File) bool { return web(spec).Port == 80 }},
		"an empty map leaves the app file":    {"{}\n", func(spec *appfile.File) bool { return web(spec).Port == 80 }},
	} {
		t.Run(name, func(t *testing.T) {
			app, err := appfile.Read(appFiles(t, map[string]string{appfile.FileName: base, "app.prod.yaml": tc.environment}), "prod")
			if tc.check == nil {
				if err == nil || !strings.Contains(err.Error(), "app.prod.yaml: ") || !strings.Contains(err.Error(), "field x not found") {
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

func TestHostTypeErrorsSanitizeTagsAndAcceptAliases(t *testing.T) {
	t.Run("sanitized verbatim tags", func(t *testing.T) {
		longTag := strings.Repeat("a", 5000)
		for name, content := range map[string]string{
			"proxy host control tag":       "name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: !<foo%1b%5b31m%0aInjected> a, to: web}}\n",
			"proxy host huge tag":          "name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: !<" + longTag + "> a, to: web}}\n",
			"proxy to control tag":         "name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: a.example.com, to: !<foo%1b%5b31m%0aInjected> web}}\n",
			"proxy paths target tag":       "name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: a.example.com, paths: {'/api': !<foo%1b%5b31m%0aInjected> web}}}\n",
			"healthcheck host control tag": "name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: !<foo%1b%5b31m%0aInjected> a}}}\n",
			"healthcheck host bidi tag":    "name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: !<foo%e2%80%aeBar> a}}}\n",
			"healthcheck host huge tag":    "name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: !<" + longTag + "> a}}}\n",
		} {
			t.Run(name, func(t *testing.T) {
				_, err := appfile.Read(appDir(t, content), "")
				if err == nil {
					t.Fatal("taken")
				}
				if strings.ContainsFunc(err.Error(), unicode.IsControl) || strings.ContainsRune(err.Error(), '\u202e') {
					t.Errorf("error contains control or bidi char: %q", err.Error())
				}
				if !strings.Contains(err.Error(), "cannot unmarshal ") {
					t.Errorf("error lacks type error: %q", err.Error())
				}
				if len(err.Error()) > 400 {
					t.Errorf("error too long (%d bytes)", len(err.Error()))
				}
			})
		}
	})

	t.Run("string aliases in proxy host and healthcheck.host", func(t *testing.T) {
		const content = `project: shop
environment: main
name: web
containers:
  web:
    image: nginx:1
    port: 80
    env:
      PRIMARY: &primary shop.example.com
      ALT: &alt www.shop.example.com
    healthcheck:
      path: /up
      host: *alt
proxy:
  site:
    host: *primary
    to: web
`
		spec, err := appfile.Read(appFiles(t, map[string]string{appfile.FileName: content}), "")
		if err != nil {
			t.Fatalf("Read(): %v", err)
		}
		app := mustApp(t, spec)
		got := app.Containers[0]
		if len(app.Routes) != 1 || app.Routes[0].Host != "shop.example.com" {
			t.Errorf("Routes = %+v, want site -> shop.example.com", app.Routes)
		}
		if got.Healthcheck == nil || got.Healthcheck.Host != "www.shop.example.com" {
			t.Errorf("Healthcheck = %+v, want Host=www.shop.example.com", got.Healthcheck)
		}
	})

	t.Run("ReadRef ignores unknown container host key", func(t *testing.T) {
		const legacy = "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, port: 80, host: shop.example.com}}\n"
		ref, err := appfile.ReadRef(appFiles(t, map[string]string{appfile.FileName: legacy}), "")
		if err != nil {
			t.Fatalf("ReadRef(): %v", err)
		}
		if ref.Project != "shop" || ref.Environment != "main" || ref.Name != "web" {
			t.Errorf("ReadRef = %+v", ref)
		}
	})
}

func TestProxyAndHealthcheckHostMergeAndClear(t *testing.T) {
	const base = `project: shop
environment: main
name: web
containers:
  web:
    image: nginx:1
    port: 80
    healthcheck:
      path: /up
      host: a.example.com
  api:
    image: api:1
    port: 3000
proxy:
  site:
    default_host: true
    to: web
    paths:
      /api: api
      /debug: api
  extra:
    host: extra.example.com
    to: api
`
	for name, tc := range map[string]struct {
		environment string
		routes      []model.Route
		hcHost      string
		hcCmd       []string
		wantErr     string
	}{
		"switch default_host to custom host and drop path and route": {
			environment: "proxy:\n  site:\n    default_host: null\n    host: prod.example.com\n    paths:\n      /debug: null\n  extra: null\n",
			routes: []model.Route{
				{Name: "site", Host: "prod.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
			},
			hcHost: "a.example.com",
		},
		"clear all proxy routes with null": {
			environment: "proxy: null\n",
			routes:      nil,
			hcHost:      "a.example.com",
		},
		"replace to with root path via null": {
			environment: "proxy: {site: {to: null, paths: {'/': api, /debug: null}}, extra: null}\n",
			routes: []model.Route{
				{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "api"}, {Path: "/api", Container: "api"}}},
			},
			hcHost: "a.example.com",
		},
		"clear paths map while keeping to": {
			environment: "proxy: {site: {paths: null}, extra: null}\n",
			routes: []model.Route{
				{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
			hcHost: "a.example.com",
		},
		"override healthcheck host": {
			environment: "containers: {web: {healthcheck: {host: c.example.com}}}\nproxy: null\n",
			routes:      nil,
			hcHost:      "c.example.com",
		},
		"clear healthcheck host with null": {
			environment: "containers: {web: {healthcheck: {host: }}}\nproxy: null\n",
			routes:      nil,
			hcHost:      "",
		},
		"empty string healthcheck host in environment file is refused": {
			environment: "containers: {web: {healthcheck: {host: ''}}}\n",
			wantErr:     `containers: web: healthcheck: host: "" isn't a host name`,
		},
		"switching to command without clearing host is refused": {
			environment: "containers: {web: {healthcheck: {path: , command: [ok]}}}\n",
			wantErr:     "containers: web: healthcheck: host: only an HTTP healthcheck with path takes a host",
		},
		"switching to command while clearing path and host succeeds": {
			environment: "containers: {web: {healthcheck: {path: , host: , command: [ok]}}}\nproxy: null\n",
			routes:      nil,
			hcCmd:       []string{"ok"},
		},
		"setting custom host without clearing default_host is refused": {
			environment: "proxy: {site: {host: prod.example.com}}\n",
			wantErr:     "app.yaml with app.prod.yaml: proxy: site: give one of host and default_host",
		},
		"clearing port while keeping route to container is refused": {
			environment: "containers: {web: {port: , healthcheck: }}\n",
			wantErr:     "app.yaml with app.prod.yaml: proxy: site: to: container web has no port",
		},
		"dropping container while route still targets it is refused": {
			environment: "containers: {api: null}\nproxy: {extra: null}\n",
			wantErr:     `app.yaml with app.prod.yaml: proxy: site: paths: /api: unknown container "api"`,
		},
		"clearing port and proxy together succeeds": {
			environment: "containers: {web: {port: , healthcheck: }}\nproxy: null\n",
			routes:      nil,
		},
		"non-string healthcheck host in environment file names only environment file": {
			environment: "containers: {web: {healthcheck: {host: 123}}}\n",
			wantErr:     "app.prod.yaml: line 1: cannot unmarshal !!int into a host name",
		},
		"non-string proxy host in environment file names only environment file": {
			environment: "proxy: {site: {host: 123}}\n",
			wantErr:     "app.prod.yaml: line 1: cannot unmarshal !!int into a host name",
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{appfile.FileName: base, "app.prod.yaml": tc.environment})
			spec, err := appfile.Read(dir, "prod")
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Read() = %v, want error containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Read(): %v", err)
			}
			app := mustApp(t, spec)
			if !reflect.DeepEqual(app.Routes, tc.routes) {
				t.Errorf("Routes = %+v, want %+v", app.Routes, tc.routes)
			}
			web := app.Containers[1]
			if tc.hcCmd != nil {
				if web.Healthcheck == nil || !slices.Equal(web.Healthcheck.Command, tc.hcCmd) || web.Healthcheck.Host != "" || web.Healthcheck.Path != "" {
					t.Errorf("Healthcheck = %+v, want Command=%v", web.Healthcheck, tc.hcCmd)
				}
			} else if tc.hcHost != "" || (web.Healthcheck != nil && web.Healthcheck.Host != "") {
				if web.Healthcheck == nil || web.Healthcheck.Host != tc.hcHost {
					t.Errorf("Healthcheck = %+v, want Host=%q", web.Healthcheck, tc.hcHost)
				}
			}
		})
	}

	t.Run("invalid base proxy host or healthcheck.host fails on base alone even when overridden", func(t *testing.T) {
		for name, badBase := range map[string]string{
			"proxy host int":       "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: 123, to: web}}\n",
			"healthcheck host int": "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: 123}}}\n",
		} {
			t.Run(name, func(t *testing.T) {
				dir := appFiles(t, map[string]string{
					appfile.FileName: badBase,
					"app.prod.yaml":  "containers: {web: {healthcheck: {path: /up, host: good.example.com}}}\nproxy: {site: {host: good.example.com, to: web}}\n",
				})
				_, err := appfile.Read(dir, "prod")
				if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "app.yaml")+": ") || strings.Contains(err.Error(), "app.prod.yaml") {
					t.Errorf("Read = %v, want failure on app.yaml alone", err)
				}
			})
		}
	})
}

func TestANullInAnEnvironmentsFileReplacesWhatTheDeployFileGives(t *testing.T) {
	dir := appFiles(t, map[string]string{appfile.FileName: sample, "app.prod.yaml": "containers: {worker: {command: }}\nsecrets:\n"})
	spec, err := appfile.Read(dir, "prod")
	if err != nil {
		t.Fatal(err)
	}
	app := mustApp(t, spec)
	if app.Containers[1].Command != nil || !slices.Equal(spec.Secrets, []appfile.SecretRef{{Name: "DB_PASSWORD", StoreKey: "DB_PASSWORD"}}) {
		t.Errorf("the worker's command is %v and the secrets %+v, want none and direct DB_PASSWORD", app.Containers[1].Command, spec.Secrets)
	}
}

func TestReadAndReadRefRefuseWhatAFileMayNotHold(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	for name, tc := range map[string]struct{ base, environment, want string }{
		"no project":                                         {"environment: main\n" + rest, "", "app.yaml: project: give the project the app belongs to"},
		"an empty project":                                   {"project: ''\n" + rest, "", "app.yaml: project: give the project the app belongs to"},
		"a project that isn't a name":                        {"project: Shop\n" + rest, "", `app.yaml: project: "Shop" may hold only lowercase letters, digits and hyphens`},
		"a project that starts in digits":                    {"project: 1shop\n" + rest, "", `app.yaml: project: "1shop" must start with a letter`},
		"a project that is a list":                           {"project: [shop]\n" + rest, "", "app.yaml: "},
		"a cluster in the app file":                          {"project: shop\nenvironment: main\ncluster: prod\n" + rest, "", "app.yaml: cluster: an app file doesn't name a cluster"},
		"an empty cluster in the app file":                   {"project: shop\nenvironment: main\ncluster: ''\n" + rest, "", "app.yaml: cluster: an app file doesn't name a cluster"},
		"a project in the environment's":                     {"project: shop\nenvironment: main\n" + rest, "project: shop\nenvironment: main\n", "app.prod.yaml: project: app.yaml gives it"},
		"another project there":                              {"project: shop\nenvironment: main\n" + rest, "project: other\n", "app.prod.yaml: project: app.yaml gives it"},
		"a name in the environment's":                        {"project: shop\nenvironment: main\n" + rest, "name: web\n", "app.prod.yaml: name: app.yaml gives it"},
		"a name there through a merge":                       {"project: shop\nenvironment: main\n" + rest, "x: &x {name: api}\n<<: *x\n", "app.prod.yaml: name: app.yaml gives it"},
		"a cluster in the environment's":                     {"project: shop\nenvironment: main\n" + rest, "cluster: prod\n", "app.prod.yaml: cluster: an app file doesn't name a cluster"},
		"an empty cluster in the environment's":              {"project: shop\nenvironment: main\n" + rest, "cluster: ''\n", "app.prod.yaml: cluster: an app file doesn't name a cluster"},
		"a cluster without a value":                          {"project: shop\nenvironment: main\n" + rest, "cluster:\n", "app.prod.yaml: cluster: an app file doesn't name a cluster"},
		"a cluster that is a map":                            {"project: shop\nenvironment: main\n" + rest, "cluster: {ref: prod}\n", "app.prod.yaml: cluster: an app file doesn't name a cluster"},
		"a cluster key without a value in the app file":      {"project: shop\nenvironment: main\ncluster:\n" + rest, "", "app.yaml: cluster: an app file doesn't name a cluster"},
		"a project key without a value in the environment's": {"project: shop\nenvironment: main\n" + rest, "project:\n", "app.prod.yaml: project: app.yaml gives it"},
		"a name key without a value in the environment's":    {"project: shop\nenvironment: main\n" + rest, "name: ~\n", "app.prod.yaml: name: app.yaml gives it"},
		"a project without a value":                          {"project:\n" + rest, "", "app.yaml: project: give the project the app belongs to"},
		"a version in the environment's":                     {"project: shop\nenvironment: main\n" + rest, "version: \"1.0\"\n", "app.prod.yaml: version: app.yaml gives it"},
		"a higher major version in the environment's":        {"project: shop\nenvironment: main\n" + rest, "version: \"2.0\"\n", "app.prod.yaml: version: app.yaml gives it"},
		"a higher minor version in the environment's":        {"project: shop\nenvironment: main\n" + rest, "version: \"1.5\"\n", "app.prod.yaml: version: app.yaml gives it"},
		"an unquoted version in the environment's":           {"project: shop\nenvironment: main\n" + rest, "version: 1\n", "app.prod.yaml: version: app.yaml gives it"},
		"a null version in the environment's":                {"project: shop\nenvironment: main\n" + rest, "version: null\n", "app.prod.yaml: version: app.yaml gives it"},
		"a version key without a value in the environment's": {"project: shop\nenvironment: main\n" + rest, "version:\n", "app.prod.yaml: version: app.yaml gives it"},
		"an empty string version in the environment's":       {"project: shop\nenvironment: main\n" + rest, "version: \"\"\n", "app.prod.yaml: version: app.yaml gives it"},
		"a version there through a merge":                    {"project: shop\nenvironment: main\n" + rest, "x: &x {version: \"1.0\"}\n<<: *x\n", "app.prod.yaml: version: app.yaml gives it"},
		"a version there by key alias":                       {"project: shop\nenvironment: main\n" + rest, "k: &k version\n*k: \"1.0\"\n", "app.prod.yaml: version: app.yaml gives it"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{appfile.FileName: tc.base, "app.prod.yaml": tc.environment})
			if _, err := appfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read: %v, which doesn't say %q", err, tc.want)
			}
			if _, err := appfile.ReadRef(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ReadRef: %v, which doesn't say %q", err, tc.want)
			}
		})
	}
}

func TestReadRefusesAnEnvironmentsFile(t *testing.T) {
	for name, tc := range map[string]struct{ environment, want string }{
		"an unknown key":                                {"environment: prod\nreplicas: 2\n", "app.prod.yaml: "},
		"a container's unknown key":                     {"containers: {web: {ports: [80]}}\n", "app.prod.yaml: "},
		"a value of another type":                       {"containers: {web: {port: eighty}}\n", "app.prod.yaml: "},
		"a list":                                        {"[a]\n", "app.prod.yaml: "},
		"a second document":                             {"environment: prod\n---\nenvironment: prod\n", "app.prod.yaml: more than one YAML document"},
		"a merged app that isn't one":                   {"proxy: {site: {host: w.example, to: worker}}\n", "app.yaml with app.prod.yaml: proxy: site: to: container worker has no port"},
		"a host two routes end up with":                 {"proxy: {a: {host: a.example, to: web}, b: {host: a.example, to: web}}\n", "proxy: b: host: a.example is a's already"},
		"host key under container in environment file":  {"containers: {web: {host: a.example}}\n", "app.prod.yaml: "},
		"hosts key under container in environment file": {"containers: {web: {hosts: [a.example]}}\n", "app.prod.yaml: "},
		"default_host key under container in env file":  {"containers: {web: {default_host: true}}\n", "app.prod.yaml: "},
		"a container's build cleared":                   {"containers: {web: {build: null}}\n", "app.yaml with app.prod.yaml: containers: web: give one of build and image"},
		"all containers dropped with null":              {"containers: {web: null, worker: null}\n", "give at least one container or cron job"},
		"no containers left":                            {"containers:\n", "give at least one container or cron job"},
		"an image beside the build":                     {"containers: {web: {image: nginx}}\n", "containers: web: give one of build and image"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{appfile.FileName: sample, "app.prod.yaml": tc.environment})
			if _, err := appfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read: %v, which doesn't say %q", err, tc.want)
			}
		})
	}
}

func TestAnErrorOfTheDeployFileAloneNamesIt(t *testing.T) {
	dir := appFiles(t, map[string]string{appfile.FileName: sample + "port: 80\n", "app.prod.yaml": sampleProd})
	_, err := appfile.Read(dir, "prod")
	if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "app.yaml")+": ") || strings.Contains(err.Error(), "app.prod.yaml") {
		t.Errorf("Read: %v, want the unknown key refused in app.yaml alone", err)
	}
}

func TestReadWantsTheEnvironmentsFile(t *testing.T) {
	dir := appFiles(t, map[string]string{appfile.FileName: sample, "app.prod.yaml": sampleProd})
	for _, environment := range []string{"staging", "pro"} {
		if _, err := appfile.Read(dir, environment); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "app."+environment+".yaml") {
			t.Errorf("Read of %s: %v, want its file missing", environment, err)
		}
		if _, err := appfile.ReadRef(dir, environment); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("ReadRef of %s: %v, want its file missing", environment, err)
		}
	}
	for _, environment := range []string{"Prod", "../prod", "prod/../prod", "prod.eu", "1", " ", "."} {
		if _, err := appfile.Read(dir, environment); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Read of the environment %q: %v, want the name refused", environment, err)
		}
		if _, err := appfile.ReadRef(dir, environment); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("ReadRef of the environment %q: %v, want the name refused", environment, err)
		}
	}
	if _, err := appfile.Read(t.TempDir(), "prod"); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "app.yaml") {
		t.Errorf("Read without an app file: %v", err)
	}
}

type overrides struct {
	Nothing                    bool
	Rolling                    string
	RouteHost                  string
	HealthcheckHost            string
	Port, Replicas, WorkerSize int
	Command                    []string
	SecretRemap                string
	Env                        map[string]string
	Cache                      bool
	CronSchedule               string
	CronEnvMode                string
	CronVolMode                string
	DropCron                   bool
	AddCron                    bool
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
		RouteHost:       []string{"", "null", "shop.example", "default"}[r.Intn(4)],
		HealthcheckHost: []string{"", "null", "health.example"}[r.Intn(3)],
		Rolling:         []string{"", "true", "false", "null"}[r.Intn(4)],
		Port:            r.Intn(3) * 4040,
		Replicas:        r.Intn(4),
		WorkerSize:      r.Intn(2),
		Command:         words(r.Intn(3)),
		SecretRemap:     []string{"", "null", "PROD_DB_PASSWORD"}[r.Intn(3)],
		Cache:           r.Intn(2) == 0,
		CronSchedule:    []string{"", "0 4 * * *", "*/10 * * * *"}[r.Intn(3)],
		CronEnvMode:     []string{"", "null", "unset", "set"}[r.Intn(4)],
		CronVolMode:     []string{"", "null", "unset", "override"}[r.Intn(4)],
		DropCron:        r.Intn(4) == 0,
		AddCron:         r.Intn(3) == 0,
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
	b.WriteString("containers:\n  web:\n    stop_delay: 7\n")
	if o.HealthcheckHost != "" {
		fmt.Fprintf(&b, "    healthcheck: {host: %s}\n", o.HealthcheckHost)
	}
	if o.Port != 0 {
		fmt.Fprintf(&b, "    port: %d\n", o.Port)
	}
	if o.Replicas != 0 {
		fmt.Fprintf(&b, "    replicas: %d\n", o.Replicas)
	}
	if o.Rolling != "" {
		fmt.Fprintf(&b, "    rolling: %s\n", o.Rolling)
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
	switch o.RouteHost {
	case "null":
		b.WriteString("proxy: null\n")
	case "shop.example":
		b.WriteString("proxy: {site: {host: shop.example}}\n")
	case "default":
		b.WriteString("proxy: {site: {host: null, default_host: true}}\n")
	}
	if o.DropCron || o.CronSchedule != "" || o.CronEnvMode != "" || o.CronVolMode != "" || o.AddCron {
		b.WriteString("cron:\n")
		if o.DropCron {
			b.WriteString("  cleanup: null\n")
		} else if o.CronSchedule != "" || o.CronEnvMode != "" || o.CronVolMode != "" {
			b.WriteString("  cleanup:\n")
			if o.CronSchedule != "" {
				fmt.Fprintf(&b, "    schedule: %q\n", o.CronSchedule)
			}
			switch o.CronEnvMode {
			case "null":
				b.WriteString("    env: null\n")
			case "unset":
				b.WriteString("    env: {KEPT: null}\n")
			case "set":
				b.WriteString("    env: {EXTRA: from-cron}\n")
			}
			switch o.CronVolMode {
			case "null":
				b.WriteString("    volumes: null\n")
			case "unset":
				b.WriteString("    volumes: {data: null}\n")
			case "override":
				b.WriteString("    volumes: {data: /cron-data}\n")
			}
		}
		if o.AddCron {
			b.WriteString("  ping: {image: alpine:3, schedule: \"0 5 * * *\"}\n")
		}
	}
	switch o.SecretRemap {
	case "null":
		b.WriteString("secrets: {DB_PASSWORD: null}\n")
	case "PROD_DB_PASSWORD":
		b.WriteString("secrets: {DB_PASSWORD: PROD_DB_PASSWORD}\n")
	}
	return b.String()
}

func TestAnyOverridesAreTheOnlyDifferenceFromTheDeployFile(t *testing.T) {
	const base = `project: shop
environment: main
name: web
containers:
  web:    {build: {dockerfile: .}, port: 8080, healthcheck: {path: /up, host: base.example}, command: [serve], env: {W0: zero, KEPT: kept, DB_PASSWORD: "${secrets.DB_PASSWORD}"}}
  worker: {build: {dockerfile: .}, command: [bin/worker], env: {KEPT: kept}, volumes: {data: /data}}
cron:
  cleanup: {from: worker, schedule: "0 3 * * *", command: [bin/cleanup]}
proxy:
  site: {host: base.example, to: web}
secrets:
  DB_PASSWORD: BASE_DB_PASSWORD
`
	property := func(o overrides) bool {
		dir := appFiles(t, map[string]string{appfile.FileName: base, "app.prod.yaml": o.file()})
		spec, err := appfile.Read(dir, "prod")
		if err != nil {
			t.Logf("%s\n%v", o.file(), err)
			return false
		}
		gotApp, err := spec.AppForCheck(nil, nil)
		if err != nil {
			t.Logf("%s\nAppForCheck: %v", o.file(), err)
			return false
		}
		build := appfile.Build{Dockerfile: dir}
		wantRoutes := []model.Route{{Name: "site", Host: "base.example", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		switch o.RouteHost {
		case "null":
			wantRoutes = nil
		case "shop.example":
			wantRoutes = []model.Route{{Name: "site", Host: "shop.example", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		case "default":
			wantRoutes = []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		}
		wantHCHost := "base.example"
		switch o.HealthcheckHost {
		case "null":
			wantHCHost = ""
		case "health.example":
			wantHCHost = "health.example"
		}
		web := model.Container{
			Name: "web", Port: 8080, Command: []string{"serve"}, Replicas: 1, StopDelay: 7,
			Healthcheck: &model.Healthcheck{Path: "/up", Host: wantHCHost},
			Env:         map[string]model.Value{"W0": {Value: "zero"}, "KEPT": {Value: "kept"}, "DB_PASSWORD": {Secret: true}},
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
		switch o.Rolling {
		case "true":
			web.Strategy = model.StrategyRolling
		case "false":
			web.Strategy = model.StrategyRecreate
		}
		if o.Command != nil {
			web.Command = o.Command
		}
		for k, v := range o.Env {
			web.Env[k] = model.Value{Value: v}
		}
		workerReplicas := max(o.WorkerSize, 1)
		if workerReplicas > 1 {
			o.WorkerSize = 1
			workerReplicas = 1
		}
		worker := model.Container{
			Name: "worker", Command: []string{"bin/worker"}, Replicas: workerReplicas,
			Env:     map[string]model.Value{"KEPT": {Value: "kept"}},
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}
		wantApp := model.App{Project: "shop", Environment: "main", Name: "web", Routes: wantRoutes}
		var wantCronFrom map[string]string
		if !o.DropCron {
			cronEnv := map[string]model.Value{"KEPT": {Value: "kept"}}
			switch o.CronEnvMode {
			case "null", "unset":
				cronEnv = nil
			case "set":
				cronEnv["EXTRA"] = model.Value{Value: "from-cron"}
			}
			cronVols := []model.Volume{{Name: "data", Path: "/data"}}
			switch o.CronVolMode {
			case "null", "unset":
				cronVols = nil
			case "override":
				cronVols = []model.Volume{{Name: "data", Path: "/cron-data"}}
			}
			sched := "0 3 * * *"
			if o.CronSchedule != "" {
				sched = o.CronSchedule
			}
			wantApp.Cron = append(wantApp.Cron, model.Cron{
				Name:     "cleanup",
				Schedule: sched,
				Command:  []string{"bin/cleanup"},
				Env:      cronEnv,
				Volumes:  cronVols,
			})
			wantCronFrom = map[string]string{"cleanup": "worker"}
		}
		if o.AddCron {
			wantApp.Cron = append(wantApp.Cron, model.Cron{
				Name:     "ping",
				Image:    "alpine:3",
				Schedule: "0 5 * * *",
			})
		}
		wantStoreKey := "BASE_DB_PASSWORD"
		switch o.SecretRemap {
		case "null":
			wantStoreKey = "DB_PASSWORD"
		case "PROD_DB_PASSWORD":
			wantStoreKey = "PROD_DB_PASSWORD"
		}
		wantSecrets := []appfile.SecretRef{{Name: "DB_PASSWORD", StoreKey: wantStoreKey}}
		wantBuilds := map[string]appfile.Build{"web": build, "worker": build}
		if o.Cache {
			wantApp.Containers = append(wantApp.Containers, model.Container{Name: "cache", Image: "valkey:8", Replicas: 1})
		}
		wantApp.Containers = append(wantApp.Containers, web, worker)
		if !reflect.DeepEqual(gotApp, wantApp) || !maps.Equal(spec.ContainerBuilds, wantBuilds) || !maps.Equal(spec.CronFrom, wantCronFrom) || !slices.Equal(spec.Secrets, wantSecrets) || spec.Dir != dir {
			t.Logf("%s\ngot  %+v / %+v\nwant %+v / %+v", o.file(), gotApp, spec.Secrets, wantApp, wantSecrets)
			return false
		}
		return true
	}
	if err := quick.Check(property, &quick.Config{MaxCount: 300}); err != nil {
		t.Error(err)
	}
}

func TestAnEmptyEnvironmentsFileGivesTheDeployFile(t *testing.T) {
	for name, base := range map[string]string{"the sample": sample, "drupal": "project: acme\nenvironment: main\n" + drupal, "an image alone": "project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx}}\n"} {
		repeated := regexp.MustCompile(`(?m)^(version|project|name): .*\n`).ReplaceAllString(base, "")
		dir := appFiles(t, map[string]string{appfile.FileName: base, "app.empty.yaml": "", "app.repeated.yaml": repeated})
		empty, err := appfile.Read(dir, "empty")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		again, err := appfile.Read(dir, "repeated")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !reflect.DeepEqual(empty, again) {
			t.Errorf("%s: with an empty file\n%+v, with the app file repeated\n%+v", name, empty, again)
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
				appfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers:\n  web:\n    image: nginx\n" + ladder(levels),
				"app.prod.yaml":  "containers:\n  web:\n" + ladder(levels),
			})
			var err error
			allocations := testing.AllocsPerRun(1, func() { _, err = appfile.Read(dir, "prod") })
			if err == nil || !strings.Contains(err.Error(), `containers: web: env: A: give a scalar value; use "${secrets.NAME}" for secrets`) {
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
		"in the app file":                              {"? [a]\n: x\n<<: {}\n" + app, ""},
		"a map, in the app file":                       {"? {a: b}\n: x\n<<: {}\n" + app, ""},
		"in the environment's file":                    {app, "? [a]\n: x\n<<: {}\n"},
		"in a container":                               {"project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, ? [a] : x, <<: {}}}\n", ""},
		"in a variable's value":                        {"project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: {? [a] : x, <<: {secret: S}}}}}\n", ""},
		"in a variable's value the environment merges": {"project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: {? [a] : x, <<: {secret: S}}}}}\n", "containers: {web: {env: {A: {}}}}\n"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{appfile.FileName: files[0], "app.prod.yaml": files[1]})
			if _, err := appfile.Read(dir, "prod"); err == nil {
				t.Error("Read took it")
			}
			if strings.HasPrefix(name, "in the") || strings.HasPrefix(name, "a map") {
				if _, err := appfile.ReadRef(dir, "prod"); err == nil {
					t.Error("ReadRef took it")
				}
			}
		})
	}
}

func TestAVariablesMapIsRefusedWhetherTheEnvironmentsFileNamesItOrNot(t *testing.T) {
	for _, value := range []string{"{secret: S}", "{secret: S, secret: T}", "{<<: *s, <<: *s}", "{<<: *s, other: x}", "{secret: }", "{secret: null}", "{}", "{<<: [*s, {more: x}]}"} {
		for name, environment := range map[string]string{"not named": "", "named": "containers: {web: {env: {B: plain}}}\n"} {
			base := "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: &s {secret: S}, B: " + value + "}}}\n"
			if _, err := appfile.Read(appFiles(t, map[string]string{appfile.FileName: base, "app.prod.yaml": environment}), "prod"); err == nil {
				t.Errorf("the variable %s, %s by the environment's file, is taken", value, name)
			}
		}
	}
	base := "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {A: plain}}}\n"
	if _, err := appfile.Read(appFiles(t, map[string]string{appfile.FileName: base, "app.prod.yaml": "containers: {web: {env: {A: {secret: S}}}}\n"}), "prod"); err == nil || !strings.Contains(err.Error(), `use "${secrets.S}" instead of {secret: S}`) {
		t.Errorf("legacy secret map in environment file: %v, want migration hint", err)
	}
}

func TestAKeyTheDeployFileGivesByAnAliasIsTheEnvironmentsPlainKey(t *testing.T) {
	dir := appFiles(t, map[string]string{
		appfile.FileName: "project: shop\nenvironment: main\nname: &name web\ncontainers: {*name : {image: nginx, port: 80}}\n",
		"app.prod.yaml":  "containers: {web: {port: 87}}\n",
	})
	spec, err := appfile.Read(dir, "prod")
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	app := mustApp(t, spec)
	if len(app.Containers) != 1 || app.Containers[0].Name != "web" || app.Containers[0].Port != 87 || app.Containers[0].Image != "nginx" {
		t.Errorf("Read: %+v, want the one container web with the environment's port", app)
	}
}

func TestAMergeKeyThatTakesNoMapIsRefused(t *testing.T) {
	dir := appFiles(t, map[string]string{
		appfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, env: {<<: [b], A: x}}}\n",
		"app.prod.yaml":  "containers: {web: {env: {A: y}}}\n",
	})
	if _, err := appfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), "a merge key takes a map, or a list of maps") {
		t.Errorf("Read: %v, want the merge key refused", err)
	}
}

func TestAMapThatHoldsItselfInBothFilesIsRefused(t *testing.T) {
	for name, files := range map[string][2]string{
		"itself":                 {"env: &e {A: *e}", "env: &e {A: *e}"},
		"itself two maps down":   {"env: &e {A: {B: *e}}", "env: &e {A: {B: *e}}"},
		"at another turn":        {"env: &e {A: *e}", "env: &e {A: {A: *e}}"},
		"through a merge key":    {"env: &e {<<: *e, B: b}", "env: &e {<<: *e, C: c}"},
		"a merge key of several": {"env: &e {<<: [*e, *e]}", "env: &e {<<: [*e]}"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{
				appfile.FileName: "project: shop\nenvironment: main\nname: web\ncontainers: {web: {image: nginx, " + files[0] + "}}\n",
				"app.prod.yaml":  "containers: {web: {" + files[1] + "}}\n",
			})
			if _, err := appfile.Read(dir, "prod"); err == nil {
				t.Errorf("Read took self-referential map")
			}
		})
	}
}

func FuzzEnvironment(f *testing.F) {
	for _, environment := range []string{"prod", "staging", "", "Prod", "../prod", "prod/../prod", "prod.eu", "1", "pro", "prod\x00", ".", strings.Repeat("a", 64)} {
		f.Add(environment)
	}
	f.Fuzz(func(t *testing.T, environment string) {
		dir := appFiles(t, map[string]string{appfile.FileName: sample, "app.prod.yaml": sampleProd, "prod.yaml": sampleProd})
		app, err := appfile.Read(dir, environment)
		_, refErr := appfile.ReadRef(dir, environment)
		read := environment == "" || environment == "prod"
		if (err == nil) != read || (refErr == nil) != read {
			t.Fatalf("of the environment %q, Read: %v, ReadRef: %v; prod alone has a file", environment, err, refErr)
		}
		if err == nil && ((app.Ref.Environment == "prod") != (environment == "prod")) {
			t.Fatalf("the app read is of the environment %q for %q", app.Ref.Environment, environment)
		}
	})
}

func FuzzCheckName(f *testing.F) {
	for _, name := range []string{"a", "z", "web", "web-2", "", "1web", "-web", "web-", "Web", "we_b", "we.b", "web/api", "kube-system", "w\n", "\xff", "wéb", strings.Repeat("a", 63), strings.Repeat("a", 64)} {
		f.Add(name)
	}
	label := regexp.MustCompile(`\A[a-z]([a-z0-9-]{0,61}[a-z0-9])?\z`)
	f.Fuzz(func(t *testing.T, name string) {
		err := appfile.CheckName(name)
		if (err == nil) != label.MatchString(name) {
			t.Fatalf("CheckName(%q): %v, and it is a DNS label that starts with a letter: %t", name, err, label.MatchString(name))
		}
		quoted := strconv.Quote(name)
		dir := appFiles(t, map[string]string{appfile.FileName: "project: " + quoted + "\nenvironment: " + quoted + "\nname: " + quoted + "\ncontainers: {" + quoted + ": {image: i, volumes: {" + quoted + ": /d}}}\ncron: {" + quoted + ": {image: i, schedule: '0 3 * * *'}}\n"})
		if _, read := appfile.Read(dir, ""); (read == nil) != (err == nil) {
			t.Fatalf("CheckName(%q): %v, and an app file with it for every name is read: %v", name, err, read)
		}
		for key, content := range map[string]string{
			"project":     "project: " + quoted + "\nenvironment: main\nname: web\ncontainers: {web: {image: i}}\n",
			"environment": "project: acme\nenvironment: " + quoted + "\nname: web\ncontainers: {web: {image: i}}\n",
			"name":        "project: acme\nenvironment: main\nname: " + quoted + "\ncontainers: {web: {image: i}}\n",
			"a container": "project: acme\nenvironment: main\nname: web\ncontainers: {" + quoted + ": {image: i}}\n",
			"a volume":    "project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: i, volumes: {" + quoted + ": /d}}}\n",
			"a cron job":  "project: acme\nenvironment: main\nname: web\ncron: {" + quoted + ": {image: i, schedule: '0 3 * * *'}}\n",
		} {
			if _, read := appfile.Read(appFiles(t, map[string]string{appfile.FileName: content}), ""); (read == nil) != (err == nil) {
				t.Fatalf("CheckName(%q): %v, and an app file with it for %s is read: %v", name, err, key, read)
			}
		}
	})
}

func FuzzRead(f *testing.F) {
	for _, content := range []string{
		"name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: shop.example.com, to: web}, preview: {default_host: true, paths: {'/api': web}}}\n",
		"name: shop\ncontainers: {web: {image: nginx}}\nproxy: {}\n",
		"version: \"1.0\"\nproject: acme\nenvironment: prod\nname: shop\nvolumes: {uploads: {size: 20Gi, storage: hetzner}}\ncontainers: {web: {image: nginx, volumes: {uploads: /uploads}}}\n",
		"version: \"1.0\"\nproject: acme\nenvironment: prod\nname: shop\nvolumes: {}\ncontainers: {web: {image: nginx, volumes: {data: /data}}}\n",
		"name: shop\ncontainers: {web: {image: nginx}}\nproxy: null\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: shop.example.com, to: web, paths: {'/': web}}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80}}\nproxy: {site: {host: 123, to: web}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, env: {H: &h a.example.com}}}\nproxy: {site: {host: *h, to: web}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, host: shop.example.com}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: health.example.com}}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: ''}}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: 123}}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {command: [ok], host: health.example.com}}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {command: [ok], host: ''}}}\n",
		"name: shop\ncontainers: {web: {image: nginx, default_host: true}}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 80, default_host: }}\n",
		"name: shop\ncontainers: {web: {image: nginx, port: 0, default_host: yes}}\n",
		"name: shop\ncontainers: {web: {build: {dockerfile: .}, default_host: false}}\n",
		"name: shop\nchart: chart\ncontainers: {web: {build: {dockerfile: .}}}\n",
		"name: shop\nmanifests: deploy\n",
		"name: shop\ncontainers: {web: &web {image: nginx, port: 80, default_host: true}, api: *web}\n",
		"version: \"2.0\"\nname: shop\n",
		"version: \"1.5\"\nname: shop\n",
		"version: \"1.0\"\nname: shop\ncontainers: {web: {image: nginx}}\n",
		"version: 1\nname: shop\ncontainers: {web: {image: nginx}}\n",
		"version: 1.0\nname: shop\ncontainers: {web: {image: nginx}}\n",
		"version: null\nname: shop\ncontainers: {web: {image: nginx}}\n",
		"version: \"\"\nname: shop\ncontainers: {web: {image: nginx}}\n",
		drupal,
		"",
	} {
		f.Add("project: acme\nenvironment: main\n"+content, "")
	}
	f.Add(sample, sampleProd)
	f.Add("project: acme\nenvironment: main\nname: shop\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\nsecrets: [A]\n", "containers:\n")
	f.Add(sample, "containers:\n")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: {dockerfile: .}}}\n", "containers: {web: {image: nginx}}\n")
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
	f.Add(sample+"cluster: prod\n", "")
	f.Add(sample, "cluster: prod\n")
	f.Add(sample+"cluster:\n", "")
	f.Add(sample, "x: &x {cluster: prod}\n<<: *x\n")
	f.Add("k: &k cluster\n*k: prod\n"+sample, "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: true}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: false, replicas: 3}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: false}}\n", "containers: {web: {rolling: null}}\n")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: /data}, rolling: true, replicas: 2}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, rolling: sometimes}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, port: 80, hosts: [a.example.com], healthcheck: {path: /up, host: a.example.com}}}\n", "containers: {web: {hosts: [], healthcheck: {host: null}}}\n")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: /up, host: a.example.com}}}\n", "containers: {web: {healthcheck: {host: ''}}}\n")
	f.Add(sample, "version: \"1.0\"\n")
	f.Add(sample, "version:\n")
	f.Add("version: \"1.5\"\n"+sample, "databases: {db: {engine: postgres}}\n")
	f.Add("project: acme\nenvironment: main\nname: nightly\ncron: {backup: {image: alpine:3, schedule: '0 2 * * *'}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: nightly\ncron: {backup: {build: ., schedule: '0 2 * * *'}}\n", "cron: {backup: null, ping: {image: alpine:3, schedule: '0 3 * * *'}}\n")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, env: {A: '1'}, volumes: {d: /d}}}\ncron: {job: {from: web, schedule: '0 3 * * *', command: [run], env: null, volumes: null}}\n", "cron: {job: {env: {A: null}, volumes: {d: null}}}\n")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, cron: {old: {schedule: '0 3 * * *', command: [run]}}}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncron: {job: &j {<<: *j}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', env: &e {A: *e}}}\n", "")
	f.Add("project: acme\nenvironment: main\nname: shop\nsecrets: {A: STORE_A}\ncontainers: {web: {image: nginx, port: 80, env: {K: 'https://${proxy.site.host}/?k=${secrets.A}'}}}\nproxy: {site: {default_host: true, to: web}}\n", "secrets: {A: PROD_A}\n")
	f.Add("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, env: {K: {secret: LEGACY}}}}\n", "containers: {web: {env: {K: plain}}}\n")
	f.Fuzz(func(t *testing.T, base, environment string) {
		dir := appFiles(t, map[string]string{appfile.FileName: base, "app.prod.yaml": environment})
		ref, refErr := appfile.ReadRef(dir, "prod")
		app, err := appfile.Read(dir, "prod")
		if err != nil {
			if (strings.Contains(err.Error(), "an app file doesn't name a cluster") ||
				strings.Contains(err.Error(), "version: app.yaml gives it") ||
				strings.Contains(err.Error(), `version: give a quoted "major.minor" string`) ||
				strings.Contains(err.Error(), "isn't a version this mooctl reads")) && refErr == nil {
				t.Fatalf("Read refused (%v) but ReadRef succeeded: %+v", err, ref)
			}
			return
		}
		if refErr != nil {
			t.Fatalf("Read succeeded but ReadRef failed: %v", refErr)
		}
		for i, content := range []string{base, environment} {
			var top map[string]any
			if uerr := yaml.Unmarshal([]byte(content), &top); uerr == nil {
				if _, hasCluster := top["cluster"]; hasCluster {
					t.Fatalf("Read accepted a file with a cluster key")
				}
				if i == 1 {
					if _, hasVersion := top["version"]; hasVersion {
						t.Fatalf("Read accepted an environment file with a version key")
					}
				}
			}
		}
		if ref.Project != app.Ref.Project || ref.Environment != app.Ref.Environment || ref.Name != app.Ref.Name {
			t.Fatalf("ReadRef %+v != Read (%s, %s, %s)", ref, app.Ref.Project, app.Ref.Environment, app.Ref.Name)
		}
		if err := appfile.CheckName(app.Ref.Name); err != nil {
			t.Fatalf("a file is read whose name isn't one: %v", err)
		}
		if err := appfile.CheckName(app.Ref.Project); err != nil {
			t.Fatalf("a file is read whose project isn't a name: %v", err)
		}
		if err := appfile.CheckName(app.Ref.Environment); err != nil {
			t.Fatalf("a file is read whose environment isn't a name: %v", err)
		}
		var own struct{ Project, Name string }
		if err := yaml.Unmarshal([]byte(base), &own); err != nil || own.Project != app.Ref.Project || own.Name != app.Ref.Name {
			t.Fatalf("the app read is %s of %s, and the app file's is %s of %s (%v)", app.Ref.Name, app.Ref.Project, own.Name, own.Project, err)
		}
		checked, err := app.AppForCheck(nil, nil)
		if err != nil {
			t.Fatalf("Read accepted file whose AppForCheck failed: %v", err)
		}
		if len(checked.Containers) == 0 && len(checked.Cron) == 0 {
			t.Fatal("a file is read that gives no container or cron job")
		}
		for _, c := range checked.Containers {
			names := []string{c.Name}
			for _, v := range c.Volumes {
				names = append(names, v.Name)
			}
			for _, name := range names {
				if err := appfile.CheckName(name); err != nil {
					t.Fatalf("a file is read with a container or volume whose name isn't one: %v", err)
				}
			}
			if c.Healthcheck != nil && c.Healthcheck.Host != "" {
				if c.Healthcheck.Path == "" || model.CheckHost(c.Healthcheck.Host) != nil {
					t.Fatalf("the container %s is read with invalid healthcheck host %q (path=%q)", c.Name, c.Healthcheck.Host, c.Healthcheck.Path)
				}
			}
			_, hasBuild := app.ContainerBuilds[c.Name]
			if hasBuild == (c.Image != "") {
				t.Fatalf("the container %s is read with build=%t and the image %q, want one of them", c.Name, hasBuild, c.Image)
			}
			switch c.Strategy {
			case model.StrategyDefault, model.StrategyRolling, model.StrategyRecreate:
			default:
				t.Fatalf("the container %s is read with unknown strategy %d", c.Name, c.Strategy)
			}
			if len(c.Volumes) > 0 && c.Replicas > 1 {
				t.Fatalf("the container %s is read with volumes and %d replicas", c.Name, c.Replicas)
			}
		}
		containerByName := map[string]model.Container{}
		for _, c := range checked.Containers {
			containerByName[c.Name] = c
		}
		for _, cr := range checked.Cron {
			names := []string{cr.Name}
			for _, v := range cr.Volumes {
				names = append(names, v.Name)
			}
			for _, name := range names {
				if err := appfile.CheckName(name); err != nil {
					t.Fatalf("a file is read with a cron job or volume whose name isn't one: %v", err)
				}
			}
			src, hasFrom := app.CronFrom[cr.Name]
			_, hasBuild := app.CronBuilds[cr.Name]
			if hasFrom {
				srcC, ok := containerByName[src]
				if !ok {
					t.Fatalf("cron %s references missing container %q", cr.Name, src)
				}
				if hasBuild {
					t.Fatalf("cron %s has both from=%q and a standalone CronBuild", cr.Name, src)
				}
				if cr.Entrypoint == nil && cr.Command == nil {
					t.Fatalf("cron %s uses from=%q without entrypoint or command", cr.Name, src)
				}
				if _, srcBuilt := app.ContainerBuilds[src]; srcBuilt && cr.Image != "" {
					t.Fatalf("cron %s from built container %q has image %q", cr.Name, src, cr.Image)
				} else if !srcBuilt && cr.Image != srcC.Image {
					t.Fatalf("cron %s from image container %q has image %q, want %q", cr.Name, src, cr.Image, srcC.Image)
				}
			} else if hasBuild == (cr.Image != "") {
				t.Fatalf("standalone cron %s has build=%t and image=%q, want one of them", cr.Name, hasBuild, cr.Image)
			}
		}
		if err := checked.CheckFields(); err != nil {
			t.Fatalf("Read accepted app that CheckFields refused: %v", err)
		}
		for i := 1; i < len(app.Secrets); i++ {
			if app.Secrets[i-1].Name >= app.Secrets[i].Name {
				t.Fatalf("Secrets not strictly sorted: %+v", app.Secrets)
			}
		}
		secVals := make(map[string]string, len(app.Secrets))
		for _, ref := range app.Secrets {
			secVals[ref.StoreKey] = "v"
		}
		if resolved, err := app.Resolve(appfile.ResolveInput{Domain: "c1.example.com", Secrets: secVals}); err == nil {
			if err := resolved.Check(); err != nil {
				t.Fatalf("Resolve accepted app that Check refused: %v", err)
			}
		}
	})
}

func TestADeployFileNamesItsEnvironmentAndAnEnvironmentsFileMayGiveAnother(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	dir := appFiles(t, map[string]string{
		appfile.FileName:   "project: shop\nenvironment: staging\n" + rest,
		"app.prod.yaml":    "environment: production\n",
		"app.preview.yaml": "containers: {web: {replicas: 2}}\n",
	})
	for file, want := range map[string]string{"": "staging", "prod": "production", "preview": "staging"} {
		app, err := appfile.Read(dir, file)
		if err != nil || app.Ref.Environment != want {
			t.Errorf("Read with the file of %q: the environment %+v, %v, want %s", file, app, err, want)
		}
		ref, err := appfile.ReadRef(dir, file)
		if err != nil || ref.Environment != want || ref.Project != "shop" {
			t.Errorf("ReadRef with the file of %q: %+v, %v, want %s of shop", file, ref, err, want)
		}
	}
}

func TestAnEnvironmentThatIsMissingOrIsntANameIsRefused(t *testing.T) {
	const rest = "name: web\ncontainers: {web: {image: nginx}}\n"
	for name, tc := range map[string]struct{ base, environment, want string }{
		"none":                         {"project: shop\n" + rest, "", "app.yaml: environment: give the environment the app is deployed to"},
		"none, with a file named":      {"project: shop\n" + rest, "environment: prod\n", "app.yaml: environment: give the environment the app is deployed to"},
		"an empty one":                 {"project: shop\nenvironment: ''\n" + rest, "", "app.yaml: environment: give the environment the app is deployed to"},
		"one without a value":          {"project: shop\nenvironment:\n" + rest, "", "app.yaml: environment: give the environment the app is deployed to"},
		"one that isn't a name":        {"project: shop\nenvironment: Prod\n" + rest, "", `app.yaml: environment: "Prod" may hold only lowercase letters, digits and hyphens`},
		"one that starts in digits":    {"project: shop\nenvironment: 1a\n" + rest, "", `app.yaml: environment: "1a" must start with a letter`},
		"a list":                       {"project: shop\nenvironment: [a]\n" + rest, "", "app.yaml: environment: "},
		"the file's that isn't a name": {"project: shop\nenvironment: main\n" + rest, "environment: a/b\n", `app.prod.yaml: environment: "a/b" may hold only lowercase letters, digits and hyphens`},
		"the file's that is empty":     {"project: shop\nenvironment: main\n" + rest, "environment: ''\n", "app.prod.yaml: environment: "},
		"the file's that has no value": {"project: shop\nenvironment: main\n" + rest, "environment:\n", "app.prod.yaml: environment: "},
		"the file's that is a map":     {"project: shop\nenvironment: main\n" + rest, "environment: {}\n", "app.prod.yaml: environment: "},
	} {
		t.Run(name, func(t *testing.T) {
			dir := appFiles(t, map[string]string{appfile.FileName: tc.base, "app.prod.yaml": tc.environment})
			if _, err := appfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read: %v, which doesn't say %q", err, tc.want)
			}
			if _, err := appfile.ReadRef(dir, "prod"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ReadRef: %v, which doesn't say %q", err, tc.want)
			}
		})
	}
}

func TestFormatErrorMapsValidationErrorsToYAMLKeys(t *testing.T) {
	if err := appfile.FormatError(nil); err != nil {
		t.Fatalf("FormatError(nil) = %v, want nil", err)
	}
	plain := errors.New("plain error")
	if got := appfile.FormatError(plain); got != plain {
		t.Fatalf("FormatError(plain) = %v, want %v", got, plain)
	}
	var typedNil *model.ValidationError
	if got := appfile.FormatError(typedNil); got != typedNil {
		t.Fatalf("FormatError(typed nil) = %v, want %v", got, typedNil)
	}
	wrappedNil := fmt.Errorf("wrap: %w", typedNil)
	if got := appfile.FormatError(wrappedNil); got != wrappedNil {
		t.Fatalf("FormatError(wrapped typed nil) = %v, want %v", got, wrappedNil)
	}
	for name, tc := range map[string]struct {
		err  *model.ValidationError
		want string
	}{
		"none":                  {&model.ValidationError{Field: model.FieldNone, Message: "bad"}, "bad"},
		"empty container":       {&model.ValidationError{Field: model.FieldImage, Message: "bad"}, "image: bad"},
		"project":               {&model.ValidationError{Field: model.FieldProject, Message: "bad"}, "project: bad"},
		"missing project":       {&model.ValidationError{Field: model.FieldProject, Message: "the app has no project", Missing: true}, "the app has no project"},
		"environment":           {&model.ValidationError{Field: model.FieldEnvironment, Message: "bad"}, "environment: bad"},
		"missing environment":   {&model.ValidationError{Field: model.FieldEnvironment, Message: "the app has no environment", Missing: true}, "the app has no environment"},
		"name":                  {&model.ValidationError{Field: model.FieldName, Message: "bad"}, "name: bad"},
		"missing name":          {&model.ValidationError{Field: model.FieldName, Message: "the app has no name", Missing: true}, "the app has no name"},
		"no containers":         {&model.ValidationError{Field: model.FieldContainers, Message: "give at least one container or cron job", Missing: true}, "give at least one container or cron job"},
		"containers":            {&model.ValidationError{Field: model.FieldContainers, Message: "bad"}, "containers: bad"},
		"image":                 {&model.ValidationError{Field: model.FieldImage, Target: "web", Message: "bad"}, "containers: web: image: bad"},
		"entrypoint":            {&model.ValidationError{Field: model.FieldEntrypoint, Target: "web", Message: "bad"}, "containers: web: entrypoint: bad"},
		"command":               {&model.ValidationError{Field: model.FieldCommand, Target: "web", Message: "bad"}, "containers: web: command: bad"},
		"user":                  {&model.ValidationError{Field: model.FieldUser, Target: "web", Message: "bad"}, "containers: web: user: bad"},
		"port":                  {&model.ValidationError{Field: model.FieldPort, Target: "web", Message: "bad"}, "containers: web: port: bad"},
		"routes":                {&model.ValidationError{Field: model.FieldRoutes, Message: "bad"}, "proxy: bad"},
		"route target":          {&model.ValidationError{Field: model.FieldRoutes, Target: "site", Message: "bad"}, "proxy: site: bad"},
		"route host":            {&model.ValidationError{Field: model.FieldRouteHost, Target: "site", Message: "bad"}, "proxy: site: host: bad"},
		"route default_host":    {&model.ValidationError{Field: model.FieldRouteDefaultHost, Target: "site", Message: "bad"}, "proxy: site: default_host: bad"},
		"route paths no item":   {&model.ValidationError{Field: model.FieldRoutePaths, Target: "site", Message: "bad"}, "proxy: site: paths: bad"},
		"route paths with item": {&model.ValidationError{Field: model.FieldRoutePaths, Target: "site", Item: "/api", Message: "bad"}, "proxy: site: paths: /api: bad"},
		"replicas":              {&model.ValidationError{Field: model.FieldReplicas, Target: "web", Message: "bad"}, "containers: web: replicas: bad"},
		"env without item":      {&model.ValidationError{Field: model.FieldEnv, Target: "web", Message: "bad"}, "containers: web: env: bad"},
		"env with item":         {&model.ValidationError{Field: model.FieldEnv, Target: "web", Item: "A", Message: "bad"}, "containers: web: env: A: bad"},
		"volumes no item":       {&model.ValidationError{Field: model.FieldVolumes, Target: "web", Message: "bad"}, "containers: web: volumes: bad"},
		"volumes item":          {&model.ValidationError{Field: model.FieldVolumes, Target: "web", Item: "data", Message: "bad"}, "containers: web: volumes: data: bad"},
		"strategy":              {&model.ValidationError{Field: model.FieldStrategy, Target: "web", Message: "bad"}, "containers: web: rolling: bad"},
		"pre_start":             {&model.ValidationError{Field: model.FieldPreStart, Target: "web", Message: "bad"}, "containers: web: pre_start: bad"},
		"pre_start entrypoint":  {&model.ValidationError{Field: model.FieldPreStartEntrypoint, Target: "web", Message: "bad"}, "containers: web: pre_start: entrypoint: bad"},
		"pre_start command":     {&model.ValidationError{Field: model.FieldPreStartCommand, Target: "web", Message: "bad"}, "containers: web: pre_start: command: bad"},
		"pre_start user":        {&model.ValidationError{Field: model.FieldPreStartUser, Target: "web", Message: "bad"}, "containers: web: pre_start: user: bad"},
		"cron":                  {&model.ValidationError{Field: model.FieldCron, Message: "bad"}, "cron: bad"},
		"cron target":           {&model.ValidationError{Field: model.FieldCron, Target: "nightly", Message: "bad"}, "cron: nightly: bad"},
		"cron image":            {&model.ValidationError{Field: model.FieldCronImage, Target: "nightly", Message: "bad"}, "cron: nightly: image: bad"},
		"cron schedule":         {&model.ValidationError{Field: model.FieldCronSchedule, Target: "nightly", Message: "bad"}, "cron: nightly: schedule: bad"},
		"cron entrypoint":       {&model.ValidationError{Field: model.FieldCronEntrypoint, Target: "nightly", Message: "bad"}, "cron: nightly: entrypoint: bad"},
		"cron command":          {&model.ValidationError{Field: model.FieldCronCommand, Target: "nightly", Message: "bad"}, "cron: nightly: command: bad"},
		"cron user":             {&model.ValidationError{Field: model.FieldCronUser, Target: "nightly", Message: "bad"}, "cron: nightly: user: bad"},
		"cron env no item":      {&model.ValidationError{Field: model.FieldCronEnv, Target: "nightly", Message: "bad"}, "cron: nightly: env: bad"},
		"cron env item":         {&model.ValidationError{Field: model.FieldCronEnv, Target: "nightly", Item: "A", Message: "bad"}, "cron: nightly: env: A: bad"},
		"cron volumes no item":  {&model.ValidationError{Field: model.FieldCronVolumes, Target: "nightly", Message: "bad"}, "cron: nightly: volumes: bad"},
		"cron volumes item":     {&model.ValidationError{Field: model.FieldCronVolumes, Target: "nightly", Item: "data", Message: "bad"}, "cron: nightly: volumes: data: bad"},
		"healthcheck":           {&model.ValidationError{Field: model.FieldHealthcheck, Target: "web", Message: "bad"}, "containers: web: healthcheck: bad"},
		"healthcheck path":      {&model.ValidationError{Field: model.FieldHealthcheckPath, Target: "web", Message: "bad"}, "containers: web: healthcheck: path: bad"},
		"healthcheck command":   {&model.ValidationError{Field: model.FieldHealthcheckCommand, Target: "web", Message: "bad"}, "containers: web: healthcheck: command: bad"},
		"healthcheck host":      {&model.ValidationError{Field: model.FieldHealthcheckHost, Target: "web", Message: "bad"}, "containers: web: healthcheck: host: bad"},
		"stop_delay":            {&model.ValidationError{Field: model.FieldStopDelay, Target: "web", Message: "bad"}, "containers: web: stop_delay: bad"},
	} {
		t.Run(name, func(t *testing.T) {
			got := appfile.FormatError(tc.err)
			if got.Error() != tc.want {
				t.Errorf("FormatError = %q, want %q", got.Error(), tc.want)
			}
			var ve *model.ValidationError
			if !errors.As(got, &ve) || ve != tc.err {
				t.Errorf("FormatError lost *model.ValidationError in unwrap chain")
			}
			wrapped := fmt.Errorf("deploy: %w", tc.err)
			if gotWrapped := appfile.FormatError(wrapped); gotWrapped.Error() != "deploy: "+tc.want {
				t.Errorf("FormatError(wrapped) = %q, want %q", gotWrapped.Error(), "deploy: "+tc.want)
			}
			if twice := appfile.FormatError(got); twice.Error() != tc.want {
				t.Errorf("FormatError(FormatError) = %q, want %q", twice.Error(), tc.want)
			}
		})
	}
	ve1 := &model.ValidationError{Field: model.FieldImage, Target: "web", Message: "bad"}
	ve2 := &model.ValidationError{Field: model.FieldStopDelay, Target: "web", Message: "can't be negative"}
	prefixCollision := fmt.Errorf("while checking %s: %w", ve1.Error(), ve1)
	if got, want := appfile.FormatError(prefixCollision).Error(), "while checking "+ve1.Error()+": containers: web: image: bad"; got != want {
		t.Errorf("FormatError(prefixCollision) = %q, want %q", got, want)
	}
	if twice := appfile.FormatError(appfile.FormatError(fmt.Errorf("app.yaml: %w", ve1))); twice.Error() != "app.yaml: containers: web: image: bad" {
		t.Errorf("double FormatError on wrapped error = %q, want prefix preserved", twice.Error())
	}
	if wrappedFormatted := fmt.Errorf("app.yaml: %w", appfile.FormatError(ve1)); appfile.FormatError(wrappedFormatted).Error() != "app.yaml: containers: web: image: bad" {
		t.Errorf("FormatError on wrapped formattedError = %q, want prefix preserved", appfile.FormatError(wrappedFormatted).Error())
	}
	if wrappedFormattedPrefix := fmt.Errorf("checking %s: %w", ve1.Error(), appfile.FormatError(ve1)); appfile.FormatError(wrappedFormattedPrefix).Error() != "checking "+ve1.Error()+": containers: web: image: bad" {
		t.Errorf("FormatError on wrapped formattedError with matching prefix = %q", appfile.FormatError(wrappedFormattedPrefix).Error())
	}
	joined := errors.Join(ve1, ve2)
	gotJoined := appfile.FormatError(joined)
	if want := "containers: web: image: bad\ncontainers: web: stop_delay: can't be negative"; gotJoined.Error() != want {
		t.Errorf("FormatError(joined) = %q, want %q", gotJoined.Error(), want)
	}
	if !errors.Is(gotJoined, ve1) || !errors.Is(gotJoined, ve2) {
		t.Errorf("FormatError(joined) lost errors.Is chain")
	}
	multiFmt := fmt.Errorf("ctx: %w; %w", ve1, ve2)
	if got, want := appfile.FormatError(multiFmt).Error(), "ctx: containers: web: image: bad; containers: web: stop_delay: can't be negative"; got != want {
		t.Errorf("FormatError(multiFmt) = %q, want %q", got, want)
	}
	wrappedJoined := fmt.Errorf("deploy: %w", errors.Join(ve1, ve2))
	if got, want := appfile.FormatError(wrappedJoined).Error(), "deploy: containers: web: image: bad\ncontainers: web: stop_delay: can't be negative"; got != want {
		t.Errorf("FormatError(wrappedJoined) = %q, want %q", got, want)
	}
	sub1 := &model.ValidationError{Field: model.FieldContainers, Missing: true, Message: "bad"}
	if got, want := appfile.FormatError(errors.Join(sub1, ve1)).Error(), "give at least one container or cron job\ncontainers: web: image: bad"; got != want {
		t.Errorf("FormatError(substring collision) = %q, want %q", got, want)
	}
	emptyMsg := &model.ValidationError{Field: model.FieldContainers, Missing: true, Message: ""}
	if got, want := appfile.FormatError(errors.Join(emptyMsg, ve1)).Error(), "\ncontainers: web: image: bad"; got != want {
		t.Errorf("FormatError(empty msg + ve1) = %q, want %q", got, want)
	}
	joinedNil := errors.Join(typedNil)
	if got := appfile.FormatError(joinedNil); got != joinedNil {
		t.Errorf("FormatError(Join(typedNil)) = %T, want unchanged", got)
	}
	if got, want := appfile.FormatError(fmt.Errorf("ctx: %w; %w", typedNil, ve1)).Error(), "ctx: <nil>; containers: web: image: bad"; got != want {
		t.Errorf("FormatError(multi with typedNil) = %q, want %q", got, want)
	}
	customMulti := &customMultiErr{prefix: "outer", errs: []error{ve1, ve2}}
	gotCustom := appfile.FormatError(customMulti)
	if want := "outer: containers: web: image: bad | containers: web: stop_delay: can't be negative"; gotCustom.Error() != want {
		t.Errorf("FormatError(customMulti) = %q, want %q", gotCustom.Error(), want)
	}
	var cm *customMultiErr
	if !errors.As(gotCustom, &cm) || cm != customMulti {
		t.Errorf("FormatError(customMulti) lost outer customMultiErr type")
	}
	cyclic := &cyclicErr{}
	cyclic.next = cyclic
	if got := appfile.FormatError(cyclic); got != cyclic {
		t.Errorf("FormatError(cyclic) = %v, want %v", got, cyclic)
	}
	cyclicMulti := &cyclicMultiErr{}
	cyclicMulti.errs = []error{cyclicMulti}
	if got := appfile.FormatError(cyclicMulti); got != cyclicMulti {
		t.Errorf("FormatError(cyclicMulti) = %v, want %v", got, cyclicMulti)
	}
	var uncomp error = uncomparableErr{"boom"}
	withUncomp := errors.Join(uncomp, ve1)
	if got, want := appfile.FormatError(withUncomp).Error(), "boom\ncontainers: web: image: bad"; got != want {
		t.Errorf("FormatError(uncomparable+ve) = %q, want %q", got, want)
	}
	uncompOnly := errors.Join(uncomp)
	if got := appfile.FormatError(uncompOnly); got.Error() != "boom" {
		t.Errorf("FormatError(uncomparable only) = %q, want boom", got.Error())
	}
	ctrl := &model.ValidationError{Field: model.FieldEnv, Target: "w\x1b[31m", Item: "a\nb", Message: "bad"}
	if got, want := appfile.FormatError(ctrl).Error(), `containers: "w\x1b[31m": env: "a\nb": bad`; got != want {
		t.Errorf("FormatError(control chars) = %q, want %q", got, want)
	}
	if got, want := appfile.FormatError(fmt.Errorf("wrap: %w", ctrl)).Error(), `wrap: containers: "w\x1b[31m": env: "a\nb": bad`; got != want {
		t.Errorf("FormatError(wrapped control chars) = %q, want %q", got, want)
	}
	longCtrl := &model.ValidationError{Field: model.FieldImage, Target: "\x1b" + strings.Repeat("a", 400), Message: "bad"}
	if got := appfile.FormatError(longCtrl).Error(); len(got) > 350 || strings.Contains(got, "\x1b") {
		t.Errorf("FormatError(long control container) len=%d, got %q", len(got), got)
	}
}

type uncomparableErr []string

func (e uncomparableErr) Error() string { return strings.Join(e, ",") }

type customMultiErr struct {
	prefix string
	errs   []error
}

func (e *customMultiErr) Error() string {
	parts := make([]string, len(e.errs))
	for i, child := range e.errs {
		parts[i] = child.Error()
	}
	return e.prefix + ": " + strings.Join(parts, " | ")
}
func (e *customMultiErr) Unwrap() []error { return e.errs }

type cyclicErr struct{ next error }

func (e *cyclicErr) Error() string { return "cycle" }
func (e *cyclicErr) Unwrap() error { return e.next }

type cyclicMultiErr struct{ errs []error }

func (e *cyclicMultiErr) Error() string   { return "cycle-multi" }
func (e *cyclicMultiErr) Unwrap() []error { return e.errs }

func TestReadComposeCommandsAndUser(t *testing.T) {
	base := `project: acme
environment: staging
name: shop
containers:
  api:
    image: example.test/api:1
    entrypoint: [/bin/api, 8080, true, 1.5, 0x10]
    command: ["", --timeout, 30, false]
    user: "1000:1000"
    pre_start:
      entrypoint: [bin/migrate]
      command: ["--timeout", 30s, ""]
      user: 0
  worker:
    image: example.test/worker:1
    user: 1000
    pre_start:
      entrypoint: [bin/warm]
`
	dir := appFiles(t, map[string]string{
		appfile.FileName: base,
		"app.prod.yaml": `environment: prod
containers:
  api:
    entrypoint: null
    command: null
    user: null
    pre_start:
      command: null
      user: null
  worker:
    user: "0"
    pre_start: null
`,
	})
	staging, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatalf("Read(staging): %v", err)
	}
	stagingApp := mustApp(t, staging)
	api, worker := stagingApp.Containers[0], stagingApp.Containers[1]
	if !slices.Equal(api.Entrypoint, []string{"/bin/api", "8080", "true", "1.5", "0x10"}) {
		t.Errorf("api.Entrypoint = %q", api.Entrypoint)
	}
	if !slices.Equal(api.Command, []string{"", "--timeout", "30", "false"}) {
		t.Errorf("api.Command = %q", api.Command)
	}
	if api.User == nil || api.User.ID != 1000 || api.User.Group == nil || *api.User.Group != 1000 {
		t.Errorf("api.User = %+v, want 1000:1000", api.User)
	}
	if api.PreStart == nil || !slices.Equal(api.PreStart.Entrypoint, []string{"bin/migrate"}) || !slices.Equal(api.PreStart.Command, []string{"--timeout", "30s", ""}) {
		t.Errorf("api.PreStart = %+v", api.PreStart)
	}
	if api.PreStart.User == nil || api.PreStart.User.ID != 0 || api.PreStart.User.Group != nil {
		t.Errorf("api.PreStart.User = %+v, want 0", api.PreStart.User)
	}
	if worker.User == nil || worker.User.ID != 1000 || worker.User.Group != nil {
		t.Errorf("worker.User = %+v, want 1000", worker.User)
	}
	if worker.PreStart == nil || !slices.Equal(worker.PreStart.Entrypoint, []string{"bin/warm"}) || worker.PreStart.Command != nil || worker.PreStart.User != nil {
		t.Errorf("worker.PreStart = %+v", worker.PreStart)
	}

	prod, err := appfile.Read(dir, "prod")
	if err != nil {
		t.Fatalf("Read(prod): %v", err)
	}
	prodApp := mustApp(t, prod)
	api, worker = prodApp.Containers[0], prodApp.Containers[1]
	if api.Entrypoint != nil || api.Command != nil || api.User != nil {
		t.Errorf("prod api not cleared: ep=%v cmd=%v user=%+v", api.Entrypoint, api.Command, api.User)
	}
	if api.PreStart == nil || !slices.Equal(api.PreStart.Entrypoint, []string{"bin/migrate"}) || api.PreStart.Command != nil || api.PreStart.User != nil {
		t.Errorf("prod api.PreStart = %+v, want entrypoint only with nil user", api.PreStart)
	}
	if worker.User == nil || worker.User.ID != 0 || worker.User.Group != nil {
		t.Errorf("prod worker.User = %+v, want 0", worker.User)
	}
	if worker.PreStart != nil {
		t.Errorf("prod worker.PreStart = %+v, want nil", worker.PreStart)
	}
}

func TestReadShorthandsAndScalarMapMerge(t *testing.T) {
	t.Run("build shorthand and scalar-vs-map merge", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"api/Dockerfile": "FROM scratch\n",
			"rp/notes.txt":   "no Dockerfile here\n",
			appfile.FileName: "project: acme\nenvironment: staging\nname: shop\ncontainers:\n  web:\n    build: .\n  api:\n    build: {railpack: ./rp}\n",
			"app.prod.yaml":  "environment: prod\ncontainers:\n  web:\n    build: {railpack: ./rp}\n  api:\n    build: ./api\n",
			"app.img.yaml":   "environment: img\ncontainers:\n  web:\n    build: null\n    image: nginx:1\n  api:\n    build: {railpack: null, dockerfile: ./api}\n",
		})
		base, err := appfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read(base): %v", err)
		}
		if got := base.ContainerBuilds["web"]; got.Dockerfile != dir || got.Railpack != "" {
			t.Errorf("base web build = %+v, want dockerfile=%s", got, dir)
		}
		if got := base.ContainerBuilds["api"]; got.Railpack != filepath.Join(dir, "rp") || got.Dockerfile != "" {
			t.Errorf("base api build = %+v, want railpack=%s", got, filepath.Join(dir, "rp"))
		}

		prod, err := appfile.Read(dir, "prod")
		if err != nil {
			t.Fatalf("Read(prod): %v", err)
		}
		if got := prod.ContainerBuilds["web"]; got.Railpack != filepath.Join(dir, "rp") || got.Dockerfile != "" {
			t.Errorf("prod web build = %+v, want railpack=%s", got, filepath.Join(dir, "rp"))
		}
		if got := prod.ContainerBuilds["api"]; got.Dockerfile != filepath.Join(dir, "api") || got.Railpack != "" {
			t.Errorf("prod api build = %+v, want dockerfile=%s", got, filepath.Join(dir, "api"))
		}

		img, err := appfile.Read(dir, "img")
		if err != nil {
			t.Fatalf("Read(img): %v", err)
		}
		imgApp := mustApp(t, img)
		if _, hasBuild := img.ContainerBuilds["web"]; hasBuild || imgApp.Containers[1].Image != "nginx:1" {
			t.Errorf("img web: hasBuild=%t container=%+v", hasBuild, imgApp.Containers[1])
		}
		if got := img.ContainerBuilds["api"]; got.Dockerfile != filepath.Join(dir, "api") || got.Railpack != "" {
			t.Errorf("img api build = %+v, want dockerfile=%s", got, filepath.Join(dir, "api"))
		}
	})

	t.Run("build shorthand requires a Dockerfile", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			appfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: ./deploy}}\n",
		})
		_, err := appfile.Read(dir, "")
		if err == nil || !strings.Contains(err.Error(), "has no Dockerfile") {
			t.Fatalf("Read = %v, want missing Dockerfile error", err)
		}
	})

	t.Run("healthcheck shorthand and scalar-vs-map merge", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			appfile.FileName: "project: acme\nenvironment: staging\nname: shop\ncontainers:\n  web:\n    image: nginx\n    port: 8080\n    healthcheck: /healthz\n  api:\n    image: nginx\n    port: 3000\n    healthcheck: {path: /api/ready, host: api.example.com}\n",
			"app.bad.yaml":   "containers: {web: {healthcheck: {host: prod.example.com}}}\n",
			"app.good.yaml":  "containers:\n  web: {healthcheck: null}\n  api: {healthcheck: /ready}\n",
		})
		base, err := appfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read(base): %v", err)
		}
		if hc := mustApp(t, base).Containers[1].Healthcheck; hc == nil || hc.Path != "/healthz" || hc.Host != "" || hc.Command != nil {
			t.Errorf("base web healthcheck = %+v, want path=/healthz", hc)
		}
		if _, err := appfile.Read(dir, "bad"); err == nil || !strings.Contains(err.Error(), "containers: web: healthcheck: give one of path and command") {
			t.Errorf("Read(bad) = %v, want scalar replaced whole and failing validation", err)
		}
		good, err := appfile.Read(dir, "good")
		if err != nil {
			t.Fatalf("Read(good): %v", err)
		}
		goodApp := mustApp(t, good)
		if goodApp.Containers[1].Healthcheck != nil {
			t.Errorf("good web healthcheck = %+v, want nil", goodApp.Containers[1].Healthcheck)
		}
		if hc := goodApp.Containers[0].Healthcheck; hc == nil || hc.Path != "/ready" || hc.Host != "" {
			t.Errorf("good api healthcheck = %+v, want path=/ready with cleared host", hc)
		}
	})

	t.Run("invalid shorthand or empty string in base fails per-file even when overridden", func(t *testing.T) {
		for name, badBase := range map[string]string{
			"empty build":       "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: ''}}\n",
			"int build":         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: 123}}\n",
			"empty image":       "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: ''}}\n",
			"empty healthcheck": "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: ''}}\n",
			"int healthcheck":   "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: 123}}\n",
			"bool user":         "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, user: true}}\n",
			"string command":    "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, command: echo}}\n",
		} {
			t.Run(name, func(t *testing.T) {
				dir := appFiles(t, map[string]string{
					appfile.FileName: badBase,
					"app.prod.yaml":  "containers: {web: {build: null, image: nginx, healthcheck: /up, user: 1000, command: [ok]}}\n",
				})
				_, err := appfile.Read(dir, "prod")
				if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "app.yaml")+": ") || strings.Contains(err.Error(), "app.prod.yaml") {
					t.Errorf("Read = %v, want failure on app.yaml alone", err)
				}
			})
		}
	})
}

func TestReadNullClearingAndDropContainer(t *testing.T) {
	base := `project: acme
environment: staging
name: shop
containers:
  web:
    image: nginx:1
    port: 8080
    replicas: 4
    rolling: false
    stop_delay: 15
  debug:
    image: hashicorp/http-echo:1.0
    port: 5678
`
	dir := appFiles(t, map[string]string{
		appfile.FileName: base,
		"app.prod.yaml": `environment: prod
containers:
  web:
    image: null
    build: .
    port: null
    replicas: null
    rolling: null
    stop_delay: null
  debug: null
`,
		"app.dropall.yaml": "containers: {web: null, debug: null}\n",
		"app.nullall.yaml": "containers: null\n",
	})
	prod, err := appfile.Read(dir, "prod")
	if err != nil {
		t.Fatalf("Read(prod): %v", err)
	}
	prodApp := mustApp(t, prod)
	if len(prodApp.Containers) != 1 || prodApp.Containers[0].Name != "web" {
		t.Fatalf("prod containers = %+v, want only web", prodApp.Containers)
	}
	web := prodApp.Containers[0]
	if web.Image != "" || prod.ContainerBuilds["web"].Dockerfile != dir {
		t.Errorf("web image/build = %q / %+v, want dockerfile=%s", web.Image, prod.ContainerBuilds["web"], dir)
	}
	if web.Port != 0 || web.Replicas != 1 || web.Strategy != model.StrategyDefault || web.StopDelay != 0 {
		t.Errorf("web cleared fields = port:%d replicas:%d strategy:%d stopDelay:%d, want 0/1/default/0", web.Port, web.Replicas, web.Strategy, web.StopDelay)
	}

	dirWithPort := appFiles(t, map[string]string{
		appfile.FileName: base,
		"app.prod.yaml":  "containers: {web: {stop_delay: null}, debug: null}\n",
	})
	withPort, err := appfile.Read(dirWithPort, "prod")
	if err != nil {
		t.Fatalf("Read(withPort): %v", err)
	}
	if withPortApp := mustApp(t, withPort); withPortApp.Containers[0].StopDelay != 5 {
		t.Errorf("stop_delay with port cleared to null = %d, want 5", withPortApp.Containers[0].StopDelay)
	}

	for _, env := range []string{"dropall", "nullall"} {
		if _, err := appfile.Read(dir, env); err == nil || !strings.Contains(err.Error(), "give at least one container or cron job") {
			t.Errorf("Read(%s) = %v, want give at least one container or cron job", env, err)
		}
	}
}

func TestReadAppVolumesAndNullUnmounting(t *testing.T) {
	t.Run("shared volumes across containers and nested paths derive sorted unique app volumes", func(t *testing.T) {
		dir := appDir(t, `name: shop
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /srv/uploads
      nested: /srv/uploads/sub
      unmounted: null
      empty-val:
  worker:
    image: worker:1
    volumes:
      uploads: /var/work/uploads
      assets: /assets
`)
		spec, err := appfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		app := mustApp(t, spec)
		if got, want := app.Volumes(), []string{"assets", "nested", "uploads"}; !slices.Equal(got, want) {
			t.Errorf("App.Volumes() = %q, want %q", got, want)
		}
		if got, want := app.Containers[0].Volumes, []model.Volume{{Name: "nested", Path: "/srv/uploads/sub"}, {Name: "uploads", Path: "/srv/uploads"}}; !slices.Equal(got, want) {
			t.Errorf("web volumes = %+v, want %+v", got, want)
		}
		if got, want := app.Containers[1].Volumes, []model.Volume{{Name: "assets", Path: "/assets"}, {Name: "uploads", Path: "/var/work/uploads"}}; !slices.Equal(got, want) {
			t.Errorf("worker volumes = %+v, want %+v", got, want)
		}
	})

	t.Run("environment merge unmounts one volume or clears all volumes with null", func(t *testing.T) {
		base := `project: acme
environment: staging
name: shop
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /srv/uploads
      cache: /var/cache
  worker:
    image: worker:1
    volumes:
      uploads: /work/uploads
`
		dir := appFiles(t, map[string]string{
			appfile.FileName: base,
			"app.partial.yaml": `environment: partial
containers:
  web:
    volumes:
      cache: null
`,
			"app.unmountlast.yaml": `environment: unmountlast
containers:
  web:
    volumes:
      uploads: null
      cache:
    replicas: 2
`,
			"app.clearall.yaml": `environment: clearall
containers:
  web:
    volumes: null
    replicas: 3
  worker:
    volumes: null
`,
		})

		partial, err := appfile.Read(dir, "partial")
		if err != nil {
			t.Fatalf("Read(partial): %v", err)
		}
		partialApp := mustApp(t, partial)
		if got, want := partialApp.Volumes(), []string{"uploads"}; !slices.Equal(got, want) {
			t.Errorf("partial App.Volumes() = %q, want %q", got, want)
		}
		if got, want := partialApp.Containers[0].Volumes, []model.Volume{{Name: "uploads", Path: "/srv/uploads"}}; !slices.Equal(got, want) {
			t.Errorf("partial web volumes = %+v, want %+v", got, want)
		}

		unmountLast, err := appfile.Read(dir, "unmountlast")
		if err != nil {
			t.Fatalf("Read(unmountlast): %v", err)
		}
		unmountLastApp := mustApp(t, unmountLast)
		if len(unmountLastApp.Containers[0].Volumes) != 0 {
			t.Errorf("unmountlast web volumes = %+v, want empty", unmountLastApp.Containers[0].Volumes)
		}
		if unmountLastApp.Containers[0].Replicas != 2 || unmountLastApp.Containers[0].Recreate() {
			t.Errorf("unmountlast web replicas=%d recreate=%t, want 2 and false", unmountLastApp.Containers[0].Replicas, unmountLastApp.Containers[0].Recreate())
		}
		if got, want := unmountLastApp.Volumes(), []string{"uploads"}; !slices.Equal(got, want) {
			t.Errorf("unmountlast App.Volumes() = %q, want %q", got, want)
		}

		clearAll, err := appfile.Read(dir, "clearall")
		if err != nil {
			t.Fatalf("Read(clearall): %v", err)
		}
		clearAllApp := mustApp(t, clearAll)
		if len(clearAllApp.Volumes()) != 0 {
			t.Errorf("clearall App.Volumes() = %q, want empty", clearAllApp.Volumes())
		}
		if clearAllApp.Containers[0].Replicas != 3 || clearAllApp.Containers[0].Recreate() {
			t.Errorf("clearall web replicas=%d recreate=%t, want 3 and false", clearAllApp.Containers[0].Replicas, clearAllApp.Containers[0].Recreate())
		}
	})

	t.Run("invalid volume value or top-level volume field fails per-file", func(t *testing.T) {
		for name, badBase := range map[string]string{
			"unknown top-level volume field": "project: acme\nenvironment: main\nname: shop\nvolumes: {data: {fs: ext4}}\ncontainers: {web: {image: nginx}}\n",
			"invalid top-level volume size":  "project: acme\nenvironment: main\nname: shop\nvolumes: {data: {size: 1.5Gi}}\ncontainers: {web: {image: nginx}}\n",
			"empty mount path":               "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: ''}}}\n",
			"int mount path":                 "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: 123}}}\n",
			"bool mount path":                "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx, volumes: {data: true}}}\n",
		} {
			t.Run("base_"+name, func(t *testing.T) {
				dir := appFiles(t, map[string]string{
					appfile.FileName: badBase,
					"app.prod.yaml":  "containers: {web: {volumes: {data: /data}}}\n",
				})
				_, err := appfile.Read(dir, "prod")
				if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "app.yaml")+": ") || strings.Contains(err.Error(), "app.prod.yaml") {
					t.Errorf("Read = %v, want failure on app.yaml alone", err)
				}
			})
		}

		for name, badEnv := range map[string]string{
			"unknown top-level volume field": "volumes: {data: {fs: ext4}}\n",
			"invalid top-level volume size":  "volumes: {data: {size: 0Gi}}\n",
			"empty mount path":               "containers: {web: {volumes: {data: ''}}}\n",
			"int mount path":                 "containers: {web: {volumes: {data: 42}}}\n",
		} {
			t.Run("env_"+name, func(t *testing.T) {
				dir := appFiles(t, map[string]string{
					appfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx}}\n",
					"app.prod.yaml":  badEnv,
				})
				_, err := appfile.Read(dir, "prod")
				if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "app.prod.yaml")+": ") {
					t.Errorf("Read = %v, want failure on app.prod.yaml", err)
				}
			})
		}
	})
}

func TestReadTopLevelCronFromInheritanceAndCronOnlyApps(t *testing.T) {
	t.Run("from inherits image/build, env, volumes, and user (not entrypoint/command) with tristate null clearing", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"api/Dockerfile":    "FROM scratch\n",
			"report/Dockerfile": "FROM scratch\n",
			appfile.FileName: `project: acme
environment: staging
name: shop
secrets:
  DB_PASS: SHOP_DB_PASS
containers:
  api:
    build: ./api
    port: 3000
    entrypoint: [/bin/server]
    command: [--listen, ":3000"]
    user: "1000:1000"
    env:
      KEEP: from-api
      OVERRIDE: from-api
      DROP_ME: from-api
      SECRET_VAR: ${secrets.DB_PASS}
    volumes:
      uploads: /app/uploads
      cache: /app/cache
      keepvol: /app/keep
cron:
  inherit-all:
    from: api
    schedule: "0 3 * * *"
    command: [bin/cleanup]
  partial-overrides:
    from: api
    schedule: "0 4 * * *"
    entrypoint: [bin/job]
    user: 0
    env:
      OVERRIDE: from-cron
      DROP_ME: null
      ADDED: ${secrets.EXTRA_KEY}
    volumes:
      uploads: /cron/uploads
      cache: null
      extra: /cron/extra
  cleared-maps:
    from: api
    schedule: "0 5 * * *"
    command: [bin/bare]
    user: null
    env: null
    volumes: null
  empty-maps:
    from: api
    schedule: "0 6 * * *"
    command: [bin/empty]
    env: {}
    volumes: {}
  api:
    build: ./report
    schedule: "0 7 * * *"
  standalone-img:
    image: curlimages/curl:8.11.0
    schedule: "*/5 * * * *"
    env:
      A: "1"
      B: null
    volumes:
      logs: /logs
      gone: null
`,
		})
		spec, err := appfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if got := spec.ContainerBuilds["api"].Dockerfile; got != filepath.Join(dir, "api") {
			t.Errorf("ContainerBuilds[api] = %+v", spec.ContainerBuilds["api"])
		}
		if got := spec.CronBuilds["api"].Dockerfile; got != filepath.Join(dir, "report") {
			t.Errorf("CronBuilds[api] = %+v, want report Dockerfile", spec.CronBuilds["api"])
		}
		if len(spec.CronBuilds) != 1 {
			t.Errorf("CronBuilds = %+v, want only standalone build api", spec.CronBuilds)
		}
		wantFrom := map[string]string{
			"cleared-maps":      "api",
			"empty-maps":        "api",
			"inherit-all":       "api",
			"partial-overrides": "api",
		}
		if !maps.Equal(spec.CronFrom, wantFrom) {
			t.Errorf("CronFrom = %+v, want %+v", spec.CronFrom, wantFrom)
		}
		app := mustApp(t, spec)
		byName := map[string]model.Cron{}
		for _, cr := range app.Cron {
			byName[cr.Name] = cr
		}
		gid1000 := int64(1000)
		wantUser1000 := &model.User{ID: 1000, Group: &gid1000}

		ia := byName["inherit-all"]
		if ia.Image != "" || ia.Entrypoint != nil || !slices.Equal(ia.Command, []string{"bin/cleanup"}) {
			t.Errorf("inherit-all cmd = %+v", ia)
		}
		if !reflect.DeepEqual(ia.User, wantUser1000) {
			t.Errorf("inherit-all user = %+v, want 1000:1000", ia.User)
		}
		wantBaseEnv := map[string]model.Value{
			"KEEP": {Value: "from-api"}, "OVERRIDE": {Value: "from-api"},
			"DROP_ME": {Value: "from-api"}, "SECRET_VAR": {Secret: true},
		}
		if !maps.Equal(ia.Env, wantBaseEnv) {
			t.Errorf("inherit-all env = %+v, want %+v", ia.Env, wantBaseEnv)
		}
		wantBaseVols := []model.Volume{
			{Name: "cache", Path: "/app/cache"}, {Name: "keepvol", Path: "/app/keep"}, {Name: "uploads", Path: "/app/uploads"},
		}
		if !reflect.DeepEqual(ia.Volumes, wantBaseVols) {
			t.Errorf("inherit-all volumes = %+v, want %+v", ia.Volumes, wantBaseVols)
		}

		po := byName["partial-overrides"]
		if !slices.Equal(po.Entrypoint, []string{"bin/job"}) || po.Command != nil {
			t.Errorf("partial-overrides entrypoint/command = %q / %q", po.Entrypoint, po.Command)
		}
		if po.User == nil || po.User.ID != 0 || po.User.Group != nil {
			t.Errorf("partial-overrides user = %+v, want 0", po.User)
		}
		wantPOEnv := map[string]model.Value{
			"KEEP": {Value: "from-api"}, "OVERRIDE": {Value: "from-cron"},
			"SECRET_VAR": {Secret: true}, "ADDED": {Secret: true},
		}
		if !maps.Equal(po.Env, wantPOEnv) {
			t.Errorf("partial-overrides env = %+v, want %+v", po.Env, wantPOEnv)
		}
		wantPOVols := []model.Volume{
			{Name: "extra", Path: "/cron/extra"}, {Name: "keepvol", Path: "/app/keep"}, {Name: "uploads", Path: "/cron/uploads"},
		}
		if !reflect.DeepEqual(po.Volumes, wantPOVols) {
			t.Errorf("partial-overrides volumes = %+v, want %+v", po.Volumes, wantPOVols)
		}

		cm := byName["cleared-maps"]
		if !reflect.DeepEqual(cm.User, wantUser1000) {
			t.Errorf("cleared-maps user = %+v, want inherited 1000:1000", cm.User)
		}
		if len(cm.Env) != 0 || len(cm.Volumes) != 0 {
			t.Errorf("cleared-maps env=%+v volumes=%+v, want both empty", cm.Env, cm.Volumes)
		}

		em := byName["empty-maps"]
		if !maps.Equal(em.Env, wantBaseEnv) || !reflect.DeepEqual(em.Volumes, wantBaseVols) {
			t.Errorf("empty-maps env=%+v volumes=%+v, want inherited", em.Env, em.Volumes)
		}

		sa := byName["api"]
		if sa.Image != "" || sa.Entrypoint != nil || sa.Command != nil || sa.User != nil {
			t.Errorf("standalone build cron api = %+v", sa)
		}
		si := byName["standalone-img"]
		if si.Image != "curlimages/curl:8.11.0" || !maps.Equal(si.Env, map[string]model.Value{"A": {Value: "1"}}) || !reflect.DeepEqual(si.Volumes, []model.Volume{{Name: "logs", Path: "/logs"}}) {
			t.Errorf("standalone image cron = %+v", si)
		}
	})

	t.Run("environment overrides flow through from: inheritance and switch sources cleanly", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			appfile.FileName: `project: acme
environment: staging
name: shop
containers:
  api:
    image: api:staging
    user: "1000:1000"
    env:
      ENV: staging
      DEBUG: "1"
    volumes:
      data: /staging
cron:
  cleanup:
    from: api
    schedule: "0 3 * * *"
    command: [cleanup]
  seed:
    from: api
    schedule: "0 6 * * *"
    command: [seed]
`,
			"app.prod.yaml": `environment: prod
containers:
  api:
    image: api:prod
    user: 2000
    env:
      ENV: prod
    volumes:
      data: /prod
cron:
  cleanup:
    env:
      DEBUG: null
  seed: null
`,
			"app.switch.yaml": `environment: switch
cron:
  cleanup:
    from: null
    image: busybox:1
    command: null
  seed: null
`,
			"app.dropcontainer.yaml": `environment: drop
containers:
  api: null
cron:
  seed: null
`,
			"app.crononly.yaml": `environment: crononly
containers: null
cron:
  cleanup:
    from: null
    image: busybox:1
  seed: null
`,
		})
		prod, err := appfile.Read(dir, "prod")
		if err != nil {
			t.Fatalf("Read(prod): %v", err)
		}
		prodApp := mustApp(t, prod)
		if len(prodApp.Cron) != 1 || prodApp.Cron[0].Name != "cleanup" {
			t.Fatalf("prod cron = %+v, want only cleanup", prodApp.Cron)
		}
		cl := prodApp.Cron[0]
		if cl.Image != "api:prod" || cl.User == nil || cl.User.ID != 2000 || cl.User.Group != nil {
			t.Errorf("prod cleanup = %+v", cl)
		}
		if !maps.Equal(cl.Env, map[string]model.Value{"ENV": {Value: "prod"}}) {
			t.Errorf("prod cleanup env = %+v, want only ENV=prod", cl.Env)
		}
		if !reflect.DeepEqual(cl.Volumes, []model.Volume{{Name: "data", Path: "/prod"}}) {
			t.Errorf("prod cleanup volumes = %+v", cl.Volumes)
		}

		sw, err := appfile.Read(dir, "switch")
		if err != nil {
			t.Fatalf("Read(switch): %v", err)
		}
		swApp := mustApp(t, sw)
		if len(sw.CronFrom) != 0 || swApp.Cron[0].Image != "busybox:1" || swApp.Cron[0].Command != nil || swApp.Cron[0].User != nil || len(swApp.Cron[0].Env) != 0 || len(swApp.Cron[0].Volumes) != 0 {
			t.Errorf("switch cleanup = %+v, CronFrom=%+v", swApp.Cron[0], sw.CronFrom)
		}

		if _, err := appfile.Read(dir, "dropcontainer"); err == nil || !strings.Contains(err.Error(), `cron: cleanup: from: unknown container "api"`) {
			t.Errorf("Read(dropcontainer) = %v, want unknown container api", err)
		}

		co, err := appfile.Read(dir, "crononly")
		if err != nil {
			t.Fatalf("Read(crononly): %v", err)
		}
		coApp := mustApp(t, co)
		if len(coApp.Containers) != 0 || len(coApp.Cron) != 1 || coApp.Cron[0].Image != "busybox:1" {
			t.Errorf("crononly = containers:%+v cron:%+v", coApp.Containers, coApp.Cron)
		}
	})

	t.Run("cron-only app without containers section and with cron: null/empty on container app", func(t *testing.T) {
		cronOnly := appDir(t, "name: nightly\ncron:\n  backup:\n    image: alpine:3\n    schedule: '0 2 * * *'\n")
		spec, err := appfile.Read(cronOnly, "")
		if err != nil {
			t.Fatalf("Read(cronOnly): %v", err)
		}
		app := mustApp(t, spec)
		if len(app.Containers) != 0 || len(app.Cron) != 1 || app.Cron[0].Name != "backup" {
			t.Errorf("cronOnly = %+v", app)
		}
		for name, yamlText := range map[string]string{
			"cron null":  "name: shop\ncontainers: {web: {image: nginx}}\ncron: null\n",
			"cron empty": "name: shop\ncontainers: {web: {image: nginx}}\ncron: {}\n",
		} {
			s, err := appfile.Read(appDir(t, yamlText), "")
			if err != nil || len(mustApp(t, s).Cron) != 0 {
				t.Errorf("%s: err=%v cron=%+v", name, err, s)
			}
		}
	})

	t.Run("from inheritance catches mount-path collision between inherited and cron volume", func(t *testing.T) {
		dir := appDir(t, `name: shop
containers:
  api:
    image: api:1
    volumes:
      uploads: /data
cron:
  job:
    from: api
    schedule: "0 3 * * *"
    command: [run]
    volumes:
      other: /data
`)
		if _, err := appfile.Read(dir, ""); err == nil || !strings.Contains(err.Error(), "cron: job: volumes: uploads: /data is other's already") {
			t.Errorf("Read = %v, want mount-path collision error", err)
		}
	})

	t.Run("cross-file tristate env and volumes clearing and railpack cron build", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"rp/notes.txt": "railpack source\n",
			appfile.FileName: `project: acme
environment: staging
name: shop
containers:
  api:
    image: api:1
    env: {A: "1", B: "2"}
    volumes: {data: /data, cache: /cache}
cron:
  cleanup:
    from: api
    schedule: "0 3 * * *"
    command: [cleanup]
    env: {C: "3"}
    volumes: {logs: /logs}
  report:
    build: {railpack: ./rp}
    schedule: "0 4 * * *"
`,
			"app.clear.yaml": `environment: clear
cron:
  cleanup:
    env: null
    volumes: null
`,
		})
		cleared, err := appfile.Read(dir, "clear")
		if err != nil {
			t.Fatalf("Read(clear): %v", err)
		}
		clearedApp := mustApp(t, cleared)
		if len(clearedApp.Cron) != 2 {
			t.Fatalf("cron = %+v, want 2 jobs", clearedApp.Cron)
		}
		if cl := clearedApp.Cron[0]; cl.Name != "cleanup" || len(cl.Env) != 0 || len(cl.Volumes) != 0 {
			t.Errorf("cleanup after cross-file null clear = env:%+v volumes:%+v, want empty", cl.Env, cl.Volumes)
		}
		if got := cleared.CronBuilds["report"]; got.Railpack != filepath.Join(dir, "rp") || got.Dockerfile != "" {
			t.Errorf("CronBuilds[report] = %+v, want railpack=%s", got, filepath.Join(dir, "rp"))
		}
	})

	t.Run("per-file strict validation across merge and alias cycle safety", func(t *testing.T) {
		const validCron = "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *'}}\n"
		for name, tc := range map[string]struct {
			base, env, want string
		}{
			"bad cron env list in base cleared by env null": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', env: {BAD: [1, 2]}}}\n",
				env:  "cron: {job: {env: null}}\n",
				want: "app.yaml:",
			},
			"bad cron env key with control chars sanitized": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', env: {\"\\e[31mBAD\\n\": [1, 2]}}}\n",
				want: `"\x1b[31mBAD\n" isn't a name an environment variable can have`,
			},
			"bad cron env secret map in base overridden by env": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', env: {BAD: {secret: ''}}}}\n",
				env:  "cron: {job: {env: {BAD: ok}}}\n",
				want: "app.yaml:",
			},
			"bad cron volumes type in base cleared by env null": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', volumes: {data: 123}}}\n",
				env:  "cron: {job: {volumes: null}}\n",
				want: "app.yaml:",
			},
			"bad cron field in env file": {
				base: validCron,
				env:  "cron: {job: {concurrency: forbid}}\n",
				want: "app.prod.yaml:",
			},
			"bad cron env list in env file": {
				base: validCron,
				env:  "cron: {job: {env: {BAD: [1, 2]}}}\n",
				want: "app.prod.yaml:",
			},
			"self-referential cron job merge": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: &j {<<: *j}}\n",
				want: "holds itself",
			},
			"self-referential cron env": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', env: &e {A: *e}}}\n",
				want: `give a scalar value; use "${secrets.NAME}" for secrets`,
			},
			"self-referential cron volumes merge": {
				base: "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *', volumes: &v {<<: *v}}}\n",
				want: "holds itself",
			},
			"duplicate key in cron job": {
				base: "project: acme\nenvironment: main\nname: shop\ncron:\n  job:\n    image: alpine:3\n    schedule: '0 3 * * *'\n    schedule: '0 4 * * *'\n",
				want: "given twice",
			},
		} {
			t.Run(name, func(t *testing.T) {
				files := map[string]string{appfile.FileName: tc.base}
				envName := ""
				if tc.env != "" {
					files["app.prod.yaml"] = tc.env
					envName = "prod"
				}
				dir := appFiles(t, files)
				if _, err := appfile.Read(dir, envName); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Read = %v, want substring %q", err, tc.want)
				}
			})
		}
	})

	t.Run("tristate partitions, empty string env, volume swaps, mutation isolation, standalone build refusals", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			appfile.FileName: `project: acme
environment: main
name: shop
containers:
  api:
    image: ghcr.io/acme/api:1
    user: "1000:1000"
    env: {EMPTY_ME: was-set, DROP_ME: gone, NULL_STR: old}
    volumes: {v1: /a, v2: /b}
cron:
  swap:
    from: api
    schedule: "0 3 * * *"
    command: [run]
    env: {EMPTY_ME: "", DROP_ME: null, NULL_STR: "null"}
    volumes: {v1: /b, v2: /a}
  rebind:
    from: api
    schedule: "0 4 * * *"
    command: [run]
    volumes: {v1: null, v3: /a}
  cleared:
    from: api
    schedule: "0 5 * * *"
    command: [run]
    env: null
    volumes: null
`,
			"app.keepclear.yaml": `cron:
  cleared:
    schedule: "0 6 * * *"
`,
			"app.reinherit.yaml": `cron:
  cleared:
    env: {NEW: "1"}
    volumes: {v3: /c}
`,
			"app.dropcmd.yaml": `cron:
  swap:
    command: null
`,
			"app.dropboth.yaml": `containers: {api: null, side: {image: alpine:3}}
cron: {swap: null, rebind: null, cleared: null}
`,
		})

		spec, err := appfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read base: %v", err)
		}
		app := mustApp(t, spec)
		byName := map[string]model.Cron{}
		for _, cr := range app.Cron {
			byName[cr.Name] = cr
		}
		sw := byName["swap"]
		if v, ok := sw.Env["EMPTY_ME"]; !ok || v.Value != "" {
			t.Errorf("swap EMPTY_ME = %+v (%t), want empty string", v, ok)
		}
		if _, ok := sw.Env["DROP_ME"]; ok {
			t.Errorf("swap DROP_ME should be unset: %+v", sw.Env)
		}
		if v := sw.Env["NULL_STR"]; v.Value != "null" {
			t.Errorf("swap NULL_STR = %+v, want literal \"null\"", v)
		}
		if want := []model.Volume{{Name: "v1", Path: "/b"}, {Name: "v2", Path: "/a"}}; !reflect.DeepEqual(sw.Volumes, want) {
			t.Errorf("swap volumes = %+v, want %+v", sw.Volumes, want)
		}
		if want := []model.Volume{{Name: "v2", Path: "/b"}, {Name: "v3", Path: "/a"}}; !reflect.DeepEqual(byName["rebind"].Volumes, want) {
			t.Errorf("rebind volumes = %+v, want %+v", byName["rebind"].Volumes, want)
		}

		sw.User.ID = 0
		*sw.User.Group = 0
		sw.Env["EMPTY_ME"] = model.Value{Value: "mutated"}
		fresh := mustApp(t, spec)
		if fresh.Containers[0].User.ID != 1000 || *fresh.Containers[0].User.Group != 1000 || fresh.Containers[0].Env["EMPTY_ME"].Value != "was-set" {
			t.Errorf("mutating cron job leaked into source container: %+v", fresh.Containers[0])
		}

		kept, err := appfile.Read(dir, "keepclear")
		if err != nil {
			t.Fatalf("Read keepclear: %v", err)
		}
		keptApp := mustApp(t, kept)
		if len(keptApp.Cron[0].Env) != 0 || len(keptApp.Cron[0].Volumes) != 0 {
			t.Errorf("keepclear cleared = env:%+v vols:%+v, want empty", keptApp.Cron[0].Env, keptApp.Cron[0].Volumes)
		}

		reinh, err := appfile.Read(dir, "reinherit")
		if err != nil {
			t.Fatalf("Read reinherit: %v", err)
		}
		reinhApp := mustApp(t, reinh)
		if reinhApp.Cron[0].Env["EMPTY_ME"].Value != "was-set" || reinhApp.Cron[0].Env["NEW"].Value != "1" || len(reinhApp.Cron[0].Volumes) != 3 {
			t.Errorf("reinherit cleared = env:%+v vols:%+v, want inherited + new", reinhApp.Cron[0].Env, reinhApp.Cron[0].Volumes)
		}

		if _, err := appfile.Read(dir, "dropcmd"); err == nil || !strings.Contains(err.Error(), "cron: swap: give entrypoint or command when using from") {
			t.Errorf("dropcmd = %v, want entrypoint/command refusal", err)
		}
		if dropped, err := appfile.Read(dir, "dropboth"); err != nil || len(mustApp(t, dropped).Cron) != 0 {
			t.Errorf("dropboth = %+v, %v; want 0 cron jobs", dropped, err)
		}

		for name, yamlDoc := range map[string]string{
			"missing dockerfile":   "project: acme\nenvironment: main\nname: shop\ncron: {job: {build: ./missing-dir, schedule: '0 3 * * *'}}\n",
			"empty build map":      "project: acme\nenvironment: main\nname: shop\ncron: {job: {build: {}, schedule: '0 3 * * *'}}\n",
			"both builders":        "project: acme\nenvironment: main\nname: shop\ncron: {job: {build: {dockerfile: ., railpack: .}, schedule: '0 3 * * *'}}\n",
			"cron-only with proxy": "project: acme\nenvironment: main\nname: shop\ncron: {job: {image: alpine:3, schedule: '0 3 * * *'}}\nproxy: {site: {host: a.example.com, to: job}}\n",
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := appfile.Read(appFiles(t, map[string]string{appfile.FileName: yamlDoc}), ""); err == nil {
					t.Errorf("%s: Read succeeded, want error", name)
				}
			})
		}
	})
}
