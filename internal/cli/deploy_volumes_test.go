package cli

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

func testDefaultVolumeSizeFunc(storage clusterdir.Storage, specs []model.StorageProviderSpec) func(backend string) string {
	return func(backend string) string {
		prov, ok := storage.BackendProvider(backend)
		if !ok {
			prov = backend
		}
		sp, ok := storageProviderSpecByName(specs, prov)
		if !ok {
			return "1Gi"
		}
		pCfg := storage.Providers[prov]
		bOpts := sp.EffectiveBackendOptions(rawBackendOptions(pCfg, backend, sp))
		bounds := sp.Volume.Bounds
		for _, ov := range sp.Volume.OptionOverrides {
			if bOpts[ov.Option] == ov.Value {
				bounds = ov.Bounds
				break
			}
		}
		if bounds.DefaultSize != "" {
			return bounds.DefaultSize
		}
		return "1Gi"
	}
}

func testVolumeResizeModeFunc(storage clusterdir.Storage, specs []model.StorageProviderSpec) func(backend string) model.ResizeMode {
	return func(backend string) model.ResizeMode {
		prov, ok := storage.BackendProvider(backend)
		if !ok {
			prov = backend
		}
		sp, ok := storageProviderSpecByName(specs, prov)
		if !ok {
			return model.ResizeNone
		}
		return sp.Volume.Resize
	}
}

func TestDeployPlanVolumesAndResizeGolden(t *testing.T) {
	dir := t.TempDir()
	appYAML := `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 20Gi
    storage: hetzner
  cache:
    storage: local
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
      cache: /var/cache
`
	if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(appYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	spec, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	preview, err := spec.Resolve(appfile.ResolveInput{
		DefaultStorage:    "hetzner",
		DefaultVolumeSize: testDefaultVolumeSizeFunc(clusterdir.Storage{}, testCLIStorageProviders()),
	})
	if err != nil {
		t.Fatal(err)
	}
	existing := []model.VolumeSpec{
		{Name: "cache", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		{Name: "uploads", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30},
	}
	got := formatDeployPlan(&deploy.DeployPlan{
		ClusterRef:      "prod",
		Spec:            spec,
		App:             preview,
		Updating:        true,
		ExistingVolumes: existing,
	})
	golden(t, "deploy-volumes-resize.golden", got)
}

func TestDeployVolumesDefaultStorageResizeAndUpfrontGuards(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	dir := filepath.Join(home, "clusters", "default", "prod")
	c.orch.SetStorageState(testHetznerState("ext4", "", "", true))

	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testSetHetznerStorage(t, d, "ext4", true)

	appDir := t.TempDir()
	writeApp := func(yamlText string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(yamlText), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runDeploy := func() (stdout, stderr string, err error) {
		t.Helper()
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		env.Stderr = &errOut
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		return out.String(), errOut.String(), err
	}

	writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
`)
	_, stderr, err := runDeploy()
	if err != nil {
		t.Fatalf("deploy shorthand on hetzner default failed: %v\n%s", err, stderr)
	}
	if want := "    - uploads: hetzner 10Gi (web:/app/uploads)\n"; !strings.Contains(stderr, want) {
		t.Errorf("initial deploy plan missing %q:\n%s", want, stderr)
	}

	apps, err := c.orch.Apps(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	wantInitial := []model.VolumeSpec{{Name: "uploads", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30}}
	if len(apps) != 1 || !slices.Equal(apps[0].VolumeSpecs, wantInitial) {
		t.Fatalf("deployed VolumeSpecs = %+v, want %+v", apps, wantInitial)
	}

	writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 20Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
`)
	_, stderr, err = runDeploy()
	if err != nil {
		t.Fatalf("deploy resize 10Gi -> 20Gi failed: %v\n%s", err, stderr)
	}
	if want := "    - uploads: hetzner 10Gi -> 20Gi (web:/app/uploads)\n"; !strings.Contains(stderr, want) {
		t.Errorf("resize deploy plan missing %q:\n%s", want, stderr)
	}

	t.Run("shrink refused", func(t *testing.T) {
		writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 10Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
`)
		_, _, err := runDeploy()
		if err == nil || !strings.Contains(err.Error(), "volumes: uploads: size:") || !strings.Contains(err.Error(), "shrink") {
			t.Errorf("shrink deploy = %v, want formatted volumes: uploads: size shrink refusal", err)
		}
	})

	t.Run("rolling true refused on hetzner", func(t *testing.T) {
		writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 20Gi
containers:
  web:
    image: nginx:1
    rolling: true
    volumes:
      uploads: /app/uploads
`)
		_, _, err := runDeploy()
		if err == nil || !strings.Contains(err.Error(), "containers: web: rolling:") {
			t.Errorf("rolling hetzner deploy = %v, want formatted rolling refusal", err)
		}
	})

	t.Run("hetzner below 10Gi refused", func(t *testing.T) {
		writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 20Gi
  tiny:
    size: 5Gi
    storage: hetzner
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
      tiny: /tiny
`)
		_, _, err := runDeploy()
		if err == nil || !strings.Contains(err.Error(), "volumes: tiny: size:") {
			t.Errorf("tiny hetzner deploy = %v, want formatted bounds refusal", err)
		}
	})

	t.Run("storage.default change on unpinned existing app fails with pin hint", func(t *testing.T) {
		d2, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d2.SetStorageDefault("local"); err != nil {
			t.Fatal(err)
		}
		writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 20Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
`)
		_, _, err = runDeploy()
		if err == nil || !strings.Contains(err.Error(), "volumes.uploads.storage: hetzner") {
			t.Errorf("default-change mismatch deploy = %v, want pin hint for hetzner", err)
		}
	})

	t.Run("disabled hetzner backend refused before building images", func(t *testing.T) {
		c2, home2 := prodWithANode(t)
		appDir2 := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir2, "Dockerfile"), []byte("FROM scratch\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(appDir2, "app.yaml"), []byte(`version: "1.0"
project: acme
environment: prod
name: built
volumes:
  uploads:
    storage: hetzner
containers:
  web:
    build: .
    volumes:
      uploads: /app/uploads
`), 0o600); err != nil {
			t.Fatal(err)
		}
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c2, home2, &out)
		env.Dir = appDir2
		env.Stderr = &errOut
		env.Docker = filepath.Join(t.TempDir(), "docker-must-not-run")
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		if err == nil || !strings.Contains(err.Error(), "not enabled") {
			t.Fatalf("deploy with disabled hetzner = %v, want not enabled error before docker build", err)
		}
		if strings.Contains(errOut.String(), "Building") {
			t.Errorf("deploy started building images despite CheckOnCluster refusal:\n%s", errOut.String())
		}
	})

	t.Run("equal-bytes unit change shows no resize diff and ANSI is sanitized", func(t *testing.T) {
		spec, err := appfile.Read(func() string {
			d := t.TempDir()
			_ = os.WriteFile(filepath.Join(d, "app.yaml"), []byte(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    storage: hetzner
    size: 10240Mi
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`), 0o600)
			return d
		}(), "")
		if err != nil {
			t.Fatal(err)
		}
		app, err := spec.Resolve(appfile.ResolveInput{
			DefaultStorage:    "local",
			DefaultVolumeSize: testDefaultVolumeSizeFunc(clusterdir.Storage{}, testCLIStorageProviders()),
		})
		if err != nil {
			t.Fatal(err)
		}
		plan := formatDeployPlan(&deploy.DeployPlan{
			ClusterRef: "prod",
			Spec:       spec,
			App:        app,
			Updating:   true,
			ExistingVolumes: []model.VolumeSpec{{
				Name: "data", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30,
			}},
		})
		if strings.Contains(plan, "->") {
			t.Errorf("equal-bytes plan printed resize arrow:\n%s", plan)
		}
		dirty := formatDeployPlan(&deploy.DeployPlan{
			ClusterRef: "prod",
			Spec:       spec,
			App:        app,
			Updating:   true,
			ExistingVolumes: []model.VolumeSpec{{
				Name: "data", Storage: "hetzner", SizeRaw: "\x1b[31m5Gi", SizeBytes: 5 << 30,
			}},
		})
		if strings.Contains(dirty, "\x1b") {
			t.Errorf("plan did not sanitize ANSI escapes:\n%s", dirty)
		}
	})

	t.Run("post-lock remote storage drift refused for volume apps and allowed without volumes", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			volSection  string
			mountVolume bool
			wantErr     bool
		}{
			{name: "unpinned", mountVolume: true, wantErr: true},
			{name: "pinned", volSection: "volumes:\n  data:\n    storage: local\n", mountVolume: true, wantErr: true},
			{name: "no_volumes", mountVolume: false, wantErr: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c3, home3 := prodWithANode(t)
				c3.orch.SetStorageState(testHetznerState("ext4", "", "", true))
				dir3 := filepath.Join(home3, "clusters", "default", "prod")
				d3, err := clusterdir.Open(dir3)
				if err != nil {
					t.Fatal(err)
				}
				testSetHetznerStorage(t, d3, "ext4", false)
				appDir3 := t.TempDir()
				mount := ""
				if tc.mountVolume {
					mount = "    volumes:\n      data: /data\n"
				}
				if err := os.WriteFile(filepath.Join(appDir3, "app.yaml"), []byte("version: \"1.0\"\nproject: acme\nenvironment: prod\nname: shop\n"+tc.volSection+"containers:\n  web:\n    image: nginx:1\n"+mount), 0o600); err != nil {
					t.Fatal(err)
				}
				var out, errOut bytes.Buffer
				env := fakeEnvFor(c3, home3, &out)
				env.Dir = appDir3
				env.Stderr = &errOut
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					ht := &hookTypist{
						typist: typist{out: &errOut, lines: []string{"y"}},
						onPrompt: func() {
							dMut, openErr := clusterdir.Open(dir3)
							if openErr == nil {
								_ = dMut.SetStorageDefault("hetzner")
							}
						},
					}
					return ht, ht
				}
				err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
				if !tc.wantErr {
					if err != nil {
						t.Fatalf("deploy without volumes failed after storage change: %v\n%s", err, errOut.String())
					}
				} else {
					if err == nil || !strings.Contains(err.Error(), "storage configuration changed in the remote meanwhile; run again") {
						t.Fatalf("%s deploy = %v, want storage configuration changed error", tc.name, err)
					}
				}
			})
		}
	})

	t.Run("post-lock live VolumeSpecs drift refused", func(t *testing.T) {
		c4, home4 := prodWithANode(t)
		c4.orch.SetStorageState(testHetznerState("ext4", "", "", true))
		dir4 := filepath.Join(home4, "clusters", "default", "prod")
		d4, err := clusterdir.Open(dir4)
		if err != nil {
			t.Fatal(err)
		}
		testSetHetznerStorage(t, d4, "ext4", true)
		baseApp := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers:  []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
			VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30}},
		}
		if err := c4.orch.Deploy(t.Context(), baseApp, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		appDir4 := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir4, "app.yaml"), []byte(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    storage: hetzner
    size: 20Gi
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`), 0o600); err != nil {
			t.Fatal(err)
		}
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c4, home4, &out)
		env.Dir = appDir4
		env.Stderr = &errOut
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			ht := &hookTypist{
				typist: typist{out: &errOut, lines: []string{"y"}},
				onPrompt: func() {
					grown := baseApp
					grown.VolumeSpecs = []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "15Gi", SizeBytes: 15 << 30}}
					_ = c4.orch.Deploy(t.Context(), grown, func(orchestrator.Progress) {})
				},
			}
			return ht, ht
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
		if err == nil || !strings.Contains(err.Error(), "changed meanwhile; run again") {
			t.Fatalf("deploy after live VolumeSpecs drift = %v, want changed meanwhile error", err)
		}
	})

	t.Run("deploy with secrets and hetzner default preserves volume defaults across post-lock resolve", func(t *testing.T) {
		c5, home5 := prodWithANode(t)
		c5.orch.SetStorageState(testHetznerState("ext4", "", "", true))
		dir5 := filepath.Join(home5, "clusters", "default", "prod")
		d5, err := clusterdir.Open(dir5)
		if err != nil {
			t.Fatal(err)
		}
		testSetHetznerStorage(t, d5, "ext4", true)
		appDir5 := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir5, "app.yaml"), []byte(`version: "1.0"
project: acme
environment: prod
name: shop
containers:
  web:
    image: nginx:1
    env:
      API_KEY: "${secrets.API_KEY}"
    volumes:
      uploads: /app/uploads
`), 0o600); err != nil {
			t.Fatal(err)
		}
		key := sshKey(t, home5)
		secPath := filepath.Join(appDir5, "secrets.prod.enc.yaml")
		if err := os.MkdirAll(filepath.Dir(secPath), 0o755); err != nil {
			t.Fatal(err)
		}
		sel, err := secretstore.SelectKey(secretstore.KeyOptions{KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		st, err := secretstore.Init(secPath, sel.Recipient)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Put("API_KEY", secretstore.Secret{Value: "super-secret-value"}); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(); err != nil {
			t.Fatal(err)
		}
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c5, home5, &out)
		env.Dir = appDir5
		env.Stderr = &errOut
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
			t.Fatalf("deploy with secrets + hetzner default failed: %v\n%s", err, errOut.String())
		}
		apps5, err := c5.orch.Apps(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		want5 := []model.VolumeSpec{{Name: "uploads", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30}}
		if len(apps5) != 1 || !slices.Equal(apps5[0].VolumeSpecs, want5) {
			t.Fatalf("Apps VolumeSpecs = %+v, want %+v", apps5, want5)
		}
	})
}

type hookTypist struct {
	typist
	once     bool
	onPrompt func()
}

func (h *hookTypist) ReadLine() (string, error) {
	if !h.once && h.onPrompt != nil {
		h.once = true
		h.onPrompt()
	}
	return h.typist.ReadLine()
}

func TestDeployVolumesOptionOverrideDefaultSizeOfflineResizeAndUnconfiguredFailFast(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	dir := filepath.Join(home, "clusters", "default", "prod")

	multiSpec := syntheticMultiSecretProviderSpec()
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), multiSpec),
	}
	c.orch.SetStorageState(model.StorageProviderState{
		Name:    "cloudblk",
		Options: map[string]string{"region": "eu-1"},
		Ready:   true,
		Backends: []model.StorageBackendState{
			{Name: "blk-fast", Options: map[string]string{"tier": "fast", "fs": "ext4"}, Ready: true},
			{Name: "blk-std", Options: map[string]string{"tier": "std", "fs": "ext4"}, Ready: true},
		},
	})

	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetStorageProvider("cloudblk", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"access_key": "${secrets.CLOUDBLK_ACCESS_KEY}",
			"secret_key": "${secrets.CLOUDBLK_SECRET_KEY}",
		},
		ProviderOptions: map[string]string{"region": "eu-1"},
		Backends: map[string]map[string]string{
			"blk-fast": {"tier": "fast"},
			"blk-std":  {"tier": "std"},
		},
	}, multiSpec, "blk-fast"); err != nil {
		t.Fatal(err)
	}

	appDir := t.TempDir()
	writeApp := func(yamlText string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(yamlText), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runDeploy := func() (stdout, stderr string, err error) {
		t.Helper()
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		env.Stderr = &errOut
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		return out.String(), errOut.String(), err
	}

	writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  fastdata:
    storage: blk-fast
  stddata:
    storage: blk-std
containers:
  web:
    image: nginx:1
    volumes:
      fastdata: /fast
      stddata: /std
`)
	_, stderr, err := runDeploy()
	if err != nil {
		t.Fatalf("initial deploy on multi-backend option-override provider failed: %v\n%s", err, stderr)
	}
	if strings.Contains(stderr, "(offline resize: app will briefly stop)") {
		t.Errorf("initial create must not annotate offline resize:\n%s", stderr)
	}
	if !strings.Contains(stderr, "    - fastdata: blk-fast 40G (web:/fast)\n") {
		t.Errorf("expected 40G default from VolumeCapabilitiesFor override:\n%s", stderr)
	}
	if !strings.Contains(stderr, "    - stddata: blk-std 10G (web:/std)\n") {
		t.Errorf("expected 10G default for blk-std:\n%s", stderr)
	}

	_, stderr, err = runDeploy()
	if err != nil {
		t.Fatalf("unchanged redeploy failed: %v\n%s", err, stderr)
	}
	if strings.Contains(stderr, "(offline resize: app will briefly stop)") {
		t.Errorf("unchanged redeploy must not annotate offline resize:\n%s", stderr)
	}

	writeApp(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  fastdata:
    storage: blk-fast
    size: 80G
  stddata:
    storage: blk-std
    size: 10G
containers:
  web:
    image: nginx:1
    volumes:
      fastdata: /fast
      stddata: /std
`)
	_, stderr, err = runDeploy()
	if err != nil {
		t.Fatalf("offline resize deploy failed: %v\n%s", err, stderr)
	}
	wantLine := "    - fastdata: blk-fast 40G -> 80G (web:/fast) (offline resize: app will briefly stop)\n"
	if !strings.Contains(stderr, wantLine) {
		t.Errorf("offline resize deploy plan missing %q:\n%s", wantLine, stderr)
	}
	if strings.Contains(stderr, "stddata: blk-std 10G (web:/std) (offline resize") {
		t.Errorf("non-growing volume must not have offline resize note:\n%s", stderr)
	}

	buildDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(buildDir, "Dockerfile"), []byte("FROM scratch\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(buildDir, "app.yaml"), []byte(`version: "1.0"
project: acme
environment: prod
name: built
volumes:
  data:
    storage: missing-tier
containers:
  web:
    build: .
    volumes:
      data: /data
`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Dir = buildDir
	env.Stderr = &errOut
	env.Docker = filepath.Join(t.TempDir(), "docker-must-not-run")
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
	if err == nil {
		t.Fatal("deploy with unconfigured backend succeeded, want fail-fast refusal")
	}
	for _, want := range []string{"volumes: data: storage:", "missing-tier", "local", "blk-fast", "blk-std"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("unconfigured backend error = %q, want %q", err.Error(), want)
		}
	}
	if strings.Contains(errOut.String(), "Building") {
		t.Errorf("deploy started building images despite unconfigured backend:\n%s", errOut.String())
	}
}

func TestDeployPlanOfflineResizeGolden(t *testing.T) {
	dir := t.TempDir()
	appYAML := `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  fastdata:
    size: 80G
    storage: blk-fast
  stddata:
    size: 10G
    storage: blk-std
containers:
  web:
    image: nginx:1
    volumes:
      fastdata: /fast
      stddata: /std
`
	if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(appYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	spec, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	multiSpec := syntheticMultiSecretProviderSpec()
	specs := append(testCLIStorageProviders(), multiSpec)
	storage := clusterdir.Storage{
		Default: "blk-fast",
		Providers: map[string]clusterdir.StorageProviderConfig{
			"cloudblk": {
				Values: map[string]string{
					"access_key": "${secrets.CLOUDBLK_ACCESS_KEY}",
					"secret_key": "${secrets.CLOUDBLK_SECRET_KEY}",
					"region":     "eu-1",
				},
				Backends: map[string]map[string]string{
					"blk-fast": {"tier": "fast"},
					"blk-std":  {"tier": "std"},
				},
			},
		},
	}
	preview, err := spec.Resolve(appfile.ResolveInput{
		DefaultStorage:    "blk-fast",
		DefaultVolumeSize: testDefaultVolumeSizeFunc(storage, specs),
	})
	if err != nil {
		t.Fatal(err)
	}
	existing := []model.VolumeSpec{
		{Name: "fastdata", Storage: "blk-fast", SizeRaw: "40G", SizeBytes: 40_000_000_000},
		{Name: "stddata", Storage: "blk-std", SizeRaw: "10G", SizeBytes: 10_000_000_000},
	}
	resizeOf := testVolumeResizeModeFunc(storage, specs)
	got := formatDeployPlan(&deploy.DeployPlan{
		ClusterRef:      "prod",
		Spec:            spec,
		App:             preview,
		Updating:        true,
		ExistingVolumes: existing,
		VolumeResizeModes: map[string]model.ResizeMode{
			"blk-fast": resizeOf("blk-fast"),
			"blk-std":  resizeOf("blk-std"),
		},
	})
	golden(t, "deploy-volumes-offline-resize.golden", got)
}

func TestDeployPostLockBackendOptionChangeRefusedTOCTOU(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	dir := filepath.Join(home, "clusters", "default", "prod")

	multiSpec := syntheticMultiSecretProviderSpec()
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), multiSpec),
	}
	c.orch.SetStorageState(model.StorageProviderState{
		Name:    "cloudblk",
		Options: map[string]string{"region": "eu-1"},
		Ready:   true,
		Backends: []model.StorageBackendState{
			{Name: "blk", Options: map[string]string{"tier": "std", "fs": "ext4"}, Ready: true},
		},
	})
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetStorageProvider("cloudblk", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"access_key": "${secrets.CLOUDBLK_ACCESS_KEY}",
			"secret_key": "${secrets.CLOUDBLK_SECRET_KEY}",
		},
		ProviderOptions: map[string]string{"region": "eu-1"},
		Backends: map[string]map[string]string{
			"blk": {"tier": "std"},
		},
	}, multiSpec, "blk"); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "configure blk std")

	appDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(`version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    storage: blk
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Dir = appDir
	env.Stderr = &errOut
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		ht := &hookTypist{
			typist: typist{out: &errOut, lines: []string{"y"}},
			onPrompt: func() {
				d2, openErr := clusterdir.Open(dir)
				if openErr != nil {
					t.Errorf("open in hook: %v", openErr)
					return
				}
				if setErr := d2.SetStorageBackend("cloudblk", "blk", map[string]string{"tier": "fast"}, multiSpec, false); setErr != nil {
					t.Errorf("set backend in hook: %v", setErr)
				}
			},
		}
		return ht, ht
	}

	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
	if err == nil || !strings.Contains(err.Error(), "storage configuration changed in the remote meanwhile; run again") {
		t.Fatalf("deploy after post-lock backend option mutation = %v, want storage configuration changed error", err)
	}
	if apps, _ := c.orch.Apps(t.Context()); len(apps) != 0 {
		t.Fatalf("app was deployed despite post-lock backend option change: %+v", apps)
	}
}
