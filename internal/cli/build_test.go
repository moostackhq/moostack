package cli

import (
	"archive/tar"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/random"
	ggcrremote "github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

func ociArchive(t *testing.T, path string) {
	t.Helper()
	img, err := random.Image(256, 1)
	if err != nil {
		t.Fatal(err)
	}
	lay := filepath.Join(t.TempDir(), "layout")
	p, err := layout.Write(lay, empty.Index)
	if err == nil {
		err = p.AppendImage(img)
	}
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tw := tar.NewWriter(f)
	err = filepath.WalkDir(lay, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(lay, p)
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{Name: filepath.ToSlash(rel), Mode: 0o644, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		_, err = tw.Write(data)
		return err
	})
	if err == nil {
		err = tw.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
}

func fakeDocker(t *testing.T) (path, dir string) {
	t.Helper()
	dir = t.TempDir()
	for _, arch := range []string{"amd64", "arm64"} {
		ociArchive(t, filepath.Join(dir, arch+".tar"))
	}
	script := `#!/bin/sh
fake='` + dir + `'
case "$1" in
info) echo '29.7.2|x86_64|io.containerd.snapshotter.v1' ;;
context) echo default ;;
buildx)
	if [ "$2" = version ]; then echo "github.com/docker/buildx v0.36.1"; exit 0; fi
	if [ "$2" = inspect ]; then echo "Driver: docker"; exit 0; fi
	while [ $# -gt 0 ]; do
		case "$1" in
		--platform) arch=${2#linux/} ;;
		--output) dest=${2#type=oci,dest=}; dest=${dest%%,*} ;;
		esac
		shift
	done
	echo "$arch" >> "$fake/builds"
	mkdir "$dest" && tar -xf "$fake/$arch.tar" -C "$dest"
	;;
esac
`
	path = filepath.Join(dir, "docker")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path, dir
}

func TestDeployRunsTheBuildByDigestOnEveryArchitecture(t *testing.T) {
	c, home := deployingProd(t)
	c.nodes["node9"] = fakeClusterNode{ip: "10.0.0.9", arch: "arm64"}
	c.nodes["node10"] = fakeClusterNode{ip: "10.0.0.10"}
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n")
	t.Chdir(app)

	var out strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &out, &out, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}

	builds, _ := os.ReadFile(filepath.Join(dir, "builds"))
	if got := strings.Fields(string(builds)); !slices.Equal(got, []string{"amd64", "arm64"}) {
		t.Errorf("built for %v", got)
	}
	repo, _ := name.NewRepository(c.registryHost() + "/acme/main/web/web")
	tags, err := ggcrremote.List(repo, c.registryOpt())
	tags = slices.DeleteFunc(tags, func(tag string) bool { return tag == registry.LiveTag })
	if err != nil || len(tags) != 1 {
		t.Fatalf("zot has %v, %v", tags, err)
	}
	want := "moostack.local/acme/main/web/web@sha256:" + tags[0]
	if !strings.Contains(out.String(), "Image: "+want) {
		t.Errorf("output:\n%s", out.String())
	}
	if got := imageOf(t, c, "web"); got != want {
		t.Errorf("web runs %s, not %s", got, want)
	}
}

func imageOf(t *testing.T, c *fakeCluster, name string) string {
	t.Helper()
	for _, app := range c.orch.deployed {
		for _, container := range app.Containers {
			if container.Name == name {
				return container.Image
			}
		}
	}
	t.Fatalf("no container %s was deployed", name)
	return ""
}

func TestDeployBuildsEachBuildOfItsContainersOnce(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.MkdirAll(filepath.Join(app, "api"), 0o755)
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	os.WriteFile(filepath.Join(app, "api", "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, `name: shop
containers:
  api: {build: {dockerfile: api}, port: 3000}
  cache: {image: "valkey/valkey:8", port: 6379}
  jobs: {build: {dockerfile: .}, command: [bin/jobs]}
  web: {build: {dockerfile: .}, port: 8080}
proxy:
  api: {host: api.example.com, to: api}
  web: {host: shop.example.com, to: web}
`)
	t.Chdir(app)
	c.unissued = "api.example.com"

	out := deployWith(t, c, home, docker)
	builds, _ := os.ReadFile(filepath.Join(dir, "builds"))
	if got := strings.Fields(string(builds)); !slices.Equal(got, []string{"amd64", "amd64"}) {
		t.Errorf("built for %v, want two builds", got)
	}
	ref := func(container string) string {
		repo, _ := name.NewRepository(c.registryHost() + "/acme/main/shop/" + container)
		tags, err := ggcrremote.List(repo, c.registryOpt())
		tags = slices.DeleteFunc(tags, func(tag string) bool { return tag == registry.LiveTag })
		if err != nil || len(tags) != 1 {
			t.Fatalf("the registry has %v of %s, %v", tags, container, err)
		}
		return "moostack.local/acme/main/shop/" + container + "@sha256:" + tags[0]
	}
	api, jobs := ref("api"), ref("jobs")
	for _, container := range []string{"cache", "web"} {
		repo, _ := name.NewRepository(c.registryHost() + "/acme/main/shop/" + container)
		if tags, err := ggcrremote.List(repo, c.registryOpt()); err == nil {
			t.Errorf("the registry has %v of %s", tags, container)
		}
	}
	for container, want := range map[string]string{"api": api, "cache": "valkey/valkey:8", "jobs": jobs, "web": jobs} {
		if got := imageOf(t, c, container); got != want {
			t.Errorf("%s runs %s, not %s", container, got, want)
		}
	}
	for _, line := range []string{
		"Building api for linux/amd64...\n", "Pushing api...\n", "Building jobs for linux/amd64...\n", "Pushing jobs...\n",
		"Deployed shop to prod\nImage: " + api + "\nImage: " + jobs + "\nURL: https://api.example.com\nURL: https://shop.example.com\n",
		"Waiting for certificates...\n  api.example.com: requested\n  shop.example.com: requested\n  api.example.com: waiting for the challenge\n  shop.example.com: issued\nWarning: api.example.com has no certificate yet: the challenge is pending\nDeployed shop to prod\n",
	} {
		if !strings.Contains(out, line) {
			t.Errorf("no %q in:\n%s", line, out)
		}
	}
	if strings.Contains(out, "Building web") || strings.Contains(out, "Building cache") {
		t.Errorf("built web or cache:\n%s", out)
	}
	if got, want := c.orch.made("Certificate"), []string{"Certificate shop api.example.com shop.example.com"}; !slices.Equal(got, want) {
		t.Errorf("the certificates waited for were %q, want those of the containers with a host, %q", got, want)
	}
}

func TestDeployOfImagesOnlyBuildsNothing(t *testing.T) {
	c, home := deployingProd(t)
	app := t.TempDir()
	writeApp(t, app, "name: shop\ncontainers: {cache: {image: \"valkey/valkey:8\", port: 6379}}\n")
	t.Chdir(app)
	env := fakeEnvFor(c, home, nil)
	var out strings.Builder
	env.Stdout, env.Stderr, env.Docker = &out, &out, filepath.Join(t.TempDir(), "no-docker")
	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "-y"}); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if got := imageOf(t, c, "cache"); got != "valkey/valkey:8" {
		t.Errorf("cache runs %s", got)
	}
	if strings.Contains(out.String(), "Image:") || strings.Contains(out.String(), "URL:") {
		t.Errorf("output:\n%s", out.String())
	}
	if len(c.orch.made("Nodes")) != 0 {
		t.Error("asked for the nodes' architectures with nothing to build")
	}
}

func TestDeployRemoveDeletesTheImagesOfEveryContainer(t *testing.T) {
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	dirs := map[string]string{}
	for _, name := range []string{"shop", "shopping"} {
		app := t.TempDir()
		dirs[name] = app
		os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
		writeApp(t, app, "name: "+name+"\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n")
		t.Chdir(app)
		deployWith(t, c, home, docker)
	}
	t.Chdir(dirs["shop"])
	mustRun(t, c, home, "deploy", "--remove", "prod")
	left := func(repo string) int {
		r, _ := name.NewRepository(c.registryHost() + "/" + repo)
		tags, _ := ggcrremote.List(r, c.registryOpt())
		n := 0
		for _, tag := range tags {
			if _, err := ggcrremote.Head(r.Tag(tag), c.registryOpt()); err == nil {
				n++
			}
		}
		return n
	}
	if n := left("acme/main/shop/web"); n != 0 {
		t.Errorf("%d images of shop/web are left", n)
	}
	if n := left("acme/main/shopping/web"); n != 2 {
		t.Errorf("%d tags of shopping/web are left, want its image and the mark", n)
	}
}

func TestARailpackWithoutAPinnedFrontendIsRefused(t *testing.T) {
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	railpack := filepath.Join(t.TempDir(), "railpack")
	os.WriteFile(railpack, []byte("#!/bin/sh\necho 'railpack 0.44.0'\n"), 0o755)
	app := t.TempDir()
	writeApp(t, app, "name: web\ncontainers: {web: {build: {railpack: .}, port: 80}}\n")
	t.Chdir(app)
	var out strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker, env.Railpack = &out, &out, docker, railpack
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "railpack is 0.44.0") || !strings.Contains(err.Error(), "0.43.0") || !strings.Contains(err.Error(), "mooctl catalog update") {
		t.Errorf("deploy = %v\n%s", err, out.String())
	}

	env.Railpack = filepath.Join(t.TempDir(), "missing-railpack")
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "which builds apps whose app.yaml says railpack") || !strings.Contains(err.Error(), "; install it from https://railpack.com") {
		t.Errorf("missing railpack deploy = %v", err)
	}
}

func TestRailpackFrontendResolvedFromActiveCatalog(t *testing.T) {
	c, home := deployingProd(t)
	dockerDir := t.TempDir()
	for _, arch := range []string{"amd64", "arm64"} {
		ociArchive(t, filepath.Join(dockerDir, arch+".tar"))
	}
	docker := filepath.Join(dockerDir, "docker")
	dockerScript := `#!/bin/sh
fake='` + dockerDir + `'
case "$1" in
info) echo '29.7.2|x86_64|io.containerd.snapshotter.v1' ;;
context) echo default ;;
buildx)
	if [ "$2" = version ]; then echo "github.com/docker/buildx v0.36.1"; exit 0; fi
	if [ "$2" = inspect ]; then echo "Driver: docker"; exit 0; fi
	while [ $# -gt 0 ]; do
		case "$1" in
		--platform) arch=${2#linux/} ;;
		--output) dest=${2#type=oci,dest=}; dest=${dest%%,*} ;;
		--build-arg) echo "$2" >> "$fake/build-args" ;;
		esac
		shift
	done
	mkdir "$dest" && tar -xf "$fake/$arch.tar" -C "$dest"
	;;
esac
`
	if err := os.WriteFile(docker, []byte(dockerScript), 0o755); err != nil {
		t.Fatal(err)
	}

	railpack := filepath.Join(t.TempDir(), "railpack")
	rpScript := `#!/bin/sh
if [ "$1" = --version ]; then echo 'railpack 0.44.0'; exit 0; fi
if [ "$1" = prepare ]; then
	while [ $# -gt 0 ]; do
		case "$1" in
		--plan-out) echo '{}' > "$2" ;;
		--info-out) echo '{}' > "$2" ;;
		esac
		shift
	done
	exit 0
fi
exit 1
`
	if err := os.WriteFile(railpack, []byte(rpScript), 0o755); err != nil {
		t.Fatal(err)
	}

	app := t.TempDir()
	writeApp(t, app, "name: web\ncontainers: {web: {build: {railpack: .}, port: 80}}\n")
	t.Chdir(app)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub}
	wantImage := "ghcr.io/railwayapp/railpack-frontend:v0.44.0@sha256:" + strings.Repeat("e", 64)

	catDir := filepath.Join(home, ".cache", "moostack")
	if err := os.MkdirAll(catDir, 0o700); err != nil {
		t.Fatal(err)
	}
	rawCompat, sigCompat := makeCLITestCatalog(t, 2, "2026-12-17T00:00:00Z", "k1", priv, func(cat *catalog.Catalog) {
		cat.Components.RailpackFrontend.Versions["0.44.0"] = catalog.ImageVersion{
			Compat: catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			Image:  wantImage,
		}
	})
	if err := os.WriteFile(filepath.Join(catDir, "catalog.json"), rawCompat, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(catDir, "catalog.json.sig"), sigCompat, 0o600); err != nil {
		t.Fatal(err)
	}

	info := buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}
	var out strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker, env.Railpack = &out, &out, docker, railpack
	env.BuildInfo = &info
	env.CatalogKeys = trusted
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("deploy with cached catalog 0.44.0 = %v\n%s", err, out.String())
	}
	argsData, err := os.ReadFile(filepath.Join(dockerDir, "build-args"))
	if err != nil || !strings.Contains(string(argsData), "BUILDKIT_SYNTAX="+wantImage) {
		t.Fatalf("docker build-args = %q (err=%v), want BUILDKIT_SYNTAX=%s", string(argsData), err, wantImage)
	}

	rawIncompat, sigIncompat := makeCLITestCatalog(t, 3, "2026-12-18T00:00:00Z", "k1", priv, func(cat *catalog.Catalog) {
		cat.Components.RailpackFrontend.Versions["0.44.0"] = catalog.ImageVersion{
			Compat: catalog.Compat{MinMooctl: "v0.2.0", ManifestSchema: 1},
			Image:  wantImage,
		}
	})
	if err := os.WriteFile(filepath.Join(catDir, "catalog.json"), rawIncompat, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(catDir, "catalog.json.sig"), sigIncompat, 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "upgrade mooctl") {
		t.Fatalf("deploy with incompatible railpack_frontend = %v, want upgrade mooctl error", err)
	}

	if err := os.WriteFile(filepath.Join(catDir, "catalog.json"), append(rawIncompat, ' '), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "mooctl catalog update") {
		t.Fatalf("deploy with tampered catalog cache = %v, want fail-closed tamper error", err)
	}

	rawNoCompat, sigNoCompat := makeCLITestCatalog(t, 4, "2026-12-19T00:00:00Z", "k1", priv, func(cat *catalog.Catalog) {
		v := cat.Components.RailpackFrontend.Versions["0.43.0"]
		v.ManifestSchema = 2
		cat.Components.RailpackFrontend.Versions["0.43.0"] = v
	})
	if err := os.WriteFile(filepath.Join(catDir, "catalog.json"), rawNoCompat, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(catDir, "catalog.json.sig"), sigNoCompat, 0o600); err != nil {
		t.Fatal(err)
	}
	env.CatalogURL = "http://127.0.0.1:1"
	env.CatalogURLSet = true
	out.Reset()
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "no compatible Railpack frontend") || !strings.Contains(err.Error(), "mooctl catalog update") {
		t.Fatalf("deploy with 0 compatible railpack frontends = %v", err)
	}
}

func deployWith(t *testing.T, c *fakeCluster, home, docker string, args ...string) string {
	t.Helper()
	var out strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &out, &out, docker
	if err := New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod", "deploy", "-y"}, args...)); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	return out.String()
}

func liveOf(t *testing.T, c *fakeCluster, repo string) string {
	t.Helper()
	ref, err := name.NewTag(c.registryHost() + "/" + repo + ":" + registry.LiveTag)
	if err != nil {
		t.Fatal(err)
	}
	desc, err := ggcrremote.Head(ref, c.registryOpt())
	if err != nil {
		return ""
	}
	return desc.Digest.String()
}

func TestTheRegistryKeepsTheImageThatRuns(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n")
	t.Chdir(app)
	deployWith(t, c, home, docker)
	_, running, _ := strings.Cut(imageOf(t, c, "web"), "@")
	if got := liveOf(t, c, "acme/main/web/web"); got == "" || got != running {
		t.Fatalf("the registry keeps %q, and %s runs", got, running)
	}

	ociArchive(t, filepath.Join(dir, "amd64.tar"))
	c.orch.Fail("Deploy", errors.New("web isn't ready"))
	var out strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &out, &out, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err == nil {
		t.Fatalf("a deploy that doesn't become ready passed:\n%s", out.String())
	}
	repo, _ := name.NewRepository(c.registryHost() + "/acme/main/web/web")
	if tags, err := ggcrremote.List(repo, c.registryOpt()); err != nil || len(tags) != 3 {
		t.Fatalf("the registry has %v, %v, want both images and the mark", tags, err)
	}
	if got := liveOf(t, c, "acme/main/web/web"); got != running {
		t.Errorf("after a failed deploy the registry keeps %q, and %s runs", got, running)
	}
}

func TestABuildSweepsTheDirectoriesOfBuildsWhoseProcessHasEndedAndNoOthers(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	ended := exec.Command("true")
	if err := ended.Run(); err != nil {
		t.Fatal(err)
	}
	gone := filepath.Join(os.TempDir(), buildDirPrefix+strconv.Itoa(ended.Process.Pid)+"-123")
	kept := []string{
		filepath.Join(os.TempDir(), buildDirPrefix+strconv.Itoa(os.Getpid())+"-123"),
		filepath.Join(os.TempDir(), "mooctl-console-123"),
		filepath.Join(os.TempDir(), buildDirPrefix+"x-123"),
	}
	for _, dir := range append([]string{gone}, kept...) {
		if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "console"), []byte("x"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	sweepBuildDirs()
	if _, err := os.Stat(gone); err == nil {
		t.Error("the directory of a build whose process has ended is left")
	}
	for _, dir := range kept {
		if _, err := os.Stat(filepath.Join(dir, "console")); err != nil {
			t.Errorf("%s is gone: %v", filepath.Base(dir), err)
		}
	}
}

func TestAnAppOfTwoEnvironmentsIsDeployedReadAndRemovedInEachAlone(t *testing.T) {
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	main := model.AppRef{Project: "acme", Environment: "main", Name: "web"}
	staging := model.AppRef{Project: "acme", Environment: "staging", Name: "web"}
	c.orch.Logged = map[model.AppRef]string{main: "of main\n", staging: "of staging\n"}
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n")
	os.WriteFile(filepath.Join(app, "app.staging.yaml"), []byte("environment: staging\ncontainers: {web: {replicas: 2}}\n"), 0o644)
	t.Chdir(app)
	deployWith(t, c, home, docker)
	deployWith(t, c, home, docker, "staging")

	deployed := func() []string {
		t.Helper()
		apps, err := c.orch.Fake.Apps(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range apps {
			image, _, _ := strings.Cut(strings.Join(a.Images, " "), "@")
			out = append(out, fmt.Sprintf("%s %d %s", a.Ref(), a.Want, image))
		}
		return out
	}
	both := []string{"acme/main/web 1 moostack.local/acme/main/web/web", "acme/staging/web 2 moostack.local/acme/staging/web/web"}
	if got := deployed(); !slices.Equal(got, both) {
		t.Errorf("after a deploy to each environment the cluster has %q, want %q", got, both)
	}
	for _, repo := range []string{"acme/main/web/web", "acme/staging/web/web"} {
		if liveOf(t, c, repo) == "" {
			t.Errorf("the registry keeps no image that runs in %s", repo)
		}
	}
	for environment, want := range map[string]string{"": "of main\n", "staging": "of staging\n"} {
		var args []string
		if environment != "" {
			args = append(args, environment)
		}
		if stdout, _, err := logsOn(t.Context(), c, home, args...); err != nil || stdout != want {
			t.Errorf("mooctl logs %s printed %q, %v, want %q", environment, stdout, err, want)
		}
	}
	status := mustRun(t, c, home, "cluster", "status")
	for _, want := range []string{"  acme\n  |- main\n  |  `- + web  1/1\n", "moostack.local/acme/main/web/web@sha256:", "  `- staging\n     `- + web  2/2\n", "moostack.local/acme/staging/web/web@sha256:"} {
		if !strings.Contains(status, want) {
			t.Errorf("the status lacks %q:\n%s", want, status)
		}
	}

	mustRun(t, c, home, "deploy", "--remove", "staging")
	if got := deployed(); !slices.Equal(got, both[:1]) {
		t.Errorf("after the removal from staging the cluster has %q, want %q", got, both[:1])
	}
	if liveOf(t, c, "acme/staging/web/web") != "" || liveOf(t, c, "acme/main/web/web") == "" {
		t.Error("the removal from staging didn't delete the images of staging and those alone")
	}
	if _, _, err := logsOn(t.Context(), c, home, "staging"); err == nil || err.Error() != "there is no app web on prod" {
		t.Errorf("mooctl logs staging once removed from it: %v", err)
	}
	if stdout, _, err := logsOn(t.Context(), c, home); err != nil || stdout != "of main\n" {
		t.Errorf("mooctl logs once removed from staging printed %q, %v", stdout, err)
	}
	if out, err := onFake(t, c, home, "deploy", "--remove", "staging"); err == nil || !strings.Contains(out+err.Error(), "there is no app web on prod") {
		t.Errorf("a second removal from staging: %v\n%s", err, out)
	}
}

func TestDeployBuildsStandaloneCronUnderCronRepoDeduplicatesAndTagsLive(t *testing.T) {
	c, home := deployingProd(t)
	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.MkdirAll(filepath.Join(app, "report"), 0o755)
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	os.WriteFile(filepath.Join(app, "report", "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, `name: shop
containers:
  web: {build: ., port: 8080}
cron:
  cleanup: {from: web, schedule: "0 3 * * *", command: [clean]}
  shared: {build: ., schedule: "0 4 * * *"}
  web: {build: ./report, schedule: "0 5 * * *"}
`)
	t.Chdir(app)

	var stdout, stderr strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &stdout, &stderr, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("%v\nstderr:\n%s", err, stderr.String())
	}

	builds, _ := os.ReadFile(filepath.Join(dir, "builds"))
	if got := strings.Fields(string(builds)); !slices.Equal(got, []string{"amd64", "amd64"}) {
		t.Errorf("built for %v, want two builds", got)
	}
	for _, wantStep := range []string{
		"Building web for linux/amd64...",
		"Pushing web...",
		"Building cron/web for linux/amd64...",
		"Pushing cron/web...",
	} {
		if !strings.Contains(stderr.String(), wantStep) {
			t.Errorf("stderr missing %q:\n%s", wantStep, stderr.String())
		}
	}
	if strings.Contains(stderr.String(), "Building cron/shared") || strings.Contains(stderr.String(), "Building cron/cleanup") {
		t.Errorf("stderr built deduplicated or from cron job:\n%s", stderr.String())
	}

	webLive := liveOf(t, c, "acme/main/shop/web")
	cronWebLive := liveOf(t, c, "acme/main/shop/cron/web")
	if webLive == "" || cronWebLive == "" {
		t.Fatalf("live tags missing: web=%q cron/web=%q", webLive, cronWebLive)
	}
	webRef := "moostack.local/acme/main/shop/web@" + webLive
	cronWebRef := "moostack.local/acme/main/shop/cron/web@" + cronWebLive

	wantStdout := fmt.Sprintf("Deployed shop to prod\nImage: %s\nImage: %s\n", webRef, cronWebRef)
	if stdout.String() != wantStdout {
		t.Errorf("stdout =\n%s\nwant\n%s", stdout.String(), wantStdout)
	}

	deployed := c.orch.deployed["shop"]
	cronImgs := map[string]string{}
	for _, cr := range deployed.Cron {
		cronImgs[cr.Name] = cr.Image
	}
	if cronImgs["cleanup"] != webRef || cronImgs["shared"] != webRef || cronImgs["web"] != cronWebRef {
		t.Errorf("deployed cron images = %+v, want cleanup=%s shared=%s web=%s", cronImgs, webRef, webRef, cronWebRef)
	}

	mustRun(t, c, home, "deploy", "--remove")
	if liveOf(t, c, "acme/main/shop/web") != "" || liveOf(t, c, "acme/main/shop/cron/web") != "" {
		t.Errorf("deploy --remove left registry tags behind")
	}
}

func TestDeployAndRemoveCronOnlyAppWithBuild(t *testing.T) {
	c, home := deployingProd(t)
	docker, _ := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, `name: nightly
cron:
  backup:
    build: .
    schedule: "0 2 * * *"
    volumes:
      backups: /backups
`)
	t.Chdir(app)

	var stdout, stderr strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &stdout, &stderr, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		t.Fatalf("%v\nstderr:\n%s", err, stderr.String())
	}
	if strings.Contains(stderr.String(), "  Containers:") {
		t.Errorf("cron-only deploy plan unexpectedly printed Containers:\n%s", stderr.String())
	}
	for _, want := range []string{
		"  Cron:\n    - backup: build dockerfile ., schedule \"0 2 * * *\"\n",
		"  Volumes:\n    - backups: local 1Gi (cron/backup:/backups)\n",
		"Building cron/backup for linux/amd64...",
		"Pushing cron/backup...",
	} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr missing %q:\n%s", want, stderr.String())
		}
	}
	live := liveOf(t, c, "acme/main/nightly/cron/backup")
	if live == "" {
		t.Fatalf("cron/backup image not tagged live")
	}
	wantStdout := fmt.Sprintf("Deployed nightly to prod\nImage: moostack.local/acme/main/nightly/cron/backup@%s\n", live)
	if stdout.String() != wantStdout {
		t.Errorf("stdout =\n%s\nwant\n%s", stdout.String(), wantStdout)
	}

	status := mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(status, "`- - nightly  1 cron job\n") {
		t.Errorf("cluster status for cron-only app:\n%s", status)
	}

	var rmOut, rmErr strings.Builder
	rmEnv := fakeEnvFor(c, home, nil)
	rmEnv.Stdout, rmEnv.Stderr = &rmOut, &rmErr
	if err := New(rmEnv).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y"}); err != nil {
		t.Fatalf("deploy --remove: %v\n%s", err, rmErr.String())
	}
	for _, want := range []string{
		"  Containers deleted: none\n",
		"  Cron jobs deleted: backup\n",
		"  Volumes deleted: backups\n",
		"acme/main/nightly/cron/backup:live",
	} {
		if !strings.Contains(rmErr.String(), want) {
			t.Errorf("remove stderr missing %q:\n%s", want, rmErr.String())
		}
	}
	if liveOf(t, c, "acme/main/nightly/cron/backup") != "" {
		t.Errorf("cron/backup image still in registry after remove")
	}
}

func TestDeployCronToCronDedupMultiArchAndCronOnlySecrets(t *testing.T) {
	c, home := deployingProd(t)
	c.host("root@h2", "10.0.0.3")
	c.nodes["node2"] = fakeClusterNode{ip: "10.0.0.3", arch: "arm64"}
	mustRun(t, c, home, "cluster", "node-add", "root@h2")

	docker, dir := fakeDocker(t)
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	writeApp(t, app, `name: nightly
secrets:
  CRON_TOKEN: NIGHTLY_CRON_TOKEN
cron:
  zeta:
    build: .
    schedule: "0 4 * * *"
    env:
      TOKEN: "${secrets.CRON_TOKEN}"
  alpha:
    build: .
    schedule: "0 2 * * *"
    env:
      TOKEN: "Bearer ${secrets.CRON_TOKEN}"
`)
	t.Chdir(app)

	editorWriting(t, "NIGHTLY_CRON_TOKEN:\n  value: s3cr3t\n")
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/nightly"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "edit", "cluster:acme/main/nightly"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	var stdout, stderr strings.Builder
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr, env.Docker = &stdout, &stderr, docker
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
		t.Fatalf("%v\nstderr:\n%s", err, stderr.String())
	}
	if strings.Contains(stderr.String(), "s3cr3t") {
		t.Fatalf("deploy stderr leaked secret value:\n%s", stderr.String())
	}
	builds, _ := os.ReadFile(filepath.Join(dir, "builds"))
	if got := strings.Fields(string(builds)); !slices.Equal(got, []string{"amd64", "arm64"}) {
		t.Errorf("built for %v, want single deduplicated multi-arch build [amd64 arm64]", got)
	}
	if !strings.Contains(stderr.String(), "Building cron/alpha for linux/amd64...") || !strings.Contains(stderr.String(), "Building cron/alpha for linux/arm64...") {
		t.Errorf("stderr missing multi-arch cron/alpha build steps:\n%s", stderr.String())
	}
	if strings.Contains(stderr.String(), "Building cron/zeta") {
		t.Errorf("stderr unexpectedly built deduplicated cron/zeta:\n%s", stderr.String())
	}
	live := liveOf(t, c, "acme/main/nightly/cron/alpha")
	if live == "" {
		t.Fatalf("cron/alpha live tag missing")
	}
	if liveOf(t, c, "acme/main/nightly/cron/zeta") != "" {
		t.Errorf("deduplicated cron/zeta unexpectedly pushed to its own repo")
	}
	wantStdout := fmt.Sprintf("Deployed nightly to prod\nImage: moostack.local/acme/main/nightly/cron/alpha@%s\n", live)
	if stdout.String() != wantStdout {
		t.Errorf("stdout =\n%s\nwant\n%s", stdout.String(), wantStdout)
	}
	deployed := c.orch.deployed["nightly"]
	wantRef := "moostack.local/acme/main/nightly/cron/alpha@" + live
	for _, cr := range deployed.Cron {
		if cr.Image != wantRef {
			t.Errorf("cron %s image = %q, want %q", cr.Name, cr.Image, wantRef)
		}
		wantVal := "s3cr3t"
		if cr.Name == "alpha" {
			wantVal = "Bearer s3cr3t"
		}
		if got := cr.Env["TOKEN"]; got != (model.Value{Value: wantVal, Secret: true}) {
			t.Errorf("cron %s TOKEN = %+v, want %+v", cr.Name, got, model.Value{Value: wantVal, Secret: true})
		}
	}
}
