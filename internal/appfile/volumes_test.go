package appfile_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/quick"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
)

func testDefaultVolumeSize(storage string) string {
	switch storage {
	case "local":
		return "1Gi"
	case "hetzner":
		return "10Gi"
	default:
		return ""
	}
}

func writeFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestTopLevelVolumesValidAndResolution(t *testing.T) {
	dir := writeFiles(t, map[string]string{
		"app.yaml": `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 20Gi
    storage: hetzner
  cache:
    size: 512Mi
  scratch: {}
  cleared: null
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
      cache: /var/cache
      scratch: /tmp/scratch
      shorthand: /data
cron:
  cleanup:
    from: web
    schedule: "0 3 * * *"
    command: [cleanup]
`,
	})
	spec, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	checkApp, err := spec.AppForCheck(nil, nil)
	if err != nil {
		t.Fatalf("AppForCheck failed: %v", err)
	}
	wantCheck := []model.VolumeSpec{
		{Name: "cache", SizeRaw: "512Mi", SizeBytes: 512 << 20},
		{Name: "scratch"},
		{Name: "uploads", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30},
	}
	if !reflect.DeepEqual(checkApp.VolumeSpecs, wantCheck) {
		t.Errorf("AppForCheck VolumeSpecs =\n%#v\nwant\n%#v", checkApp.VolumeSpecs, wantCheck)
	}

	appLocal, err := spec.Resolve(appfile.ResolveInput{
		DefaultStorage:    "local",
		DefaultVolumeSize: testDefaultVolumeSize,
	})
	if err != nil {
		t.Fatalf("Resolve(local) failed: %v", err)
	}
	wantLocal := []model.VolumeSpec{
		{Name: "cache", Storage: "local", SizeRaw: "512Mi", SizeBytes: 512 << 20},
		{Name: "scratch", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		{Name: "shorthand", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		{Name: "uploads", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30},
	}
	if !reflect.DeepEqual(appLocal.VolumeSpecs, wantLocal) {
		t.Errorf("Resolve(local) VolumeSpecs =\n%#v\nwant\n%#v", appLocal.VolumeSpecs, wantLocal)
	}

	appHetzner, err := spec.Resolve(appfile.ResolveInput{
		DefaultStorage:    "hetzner",
		DefaultVolumeSize: testDefaultVolumeSize,
	})
	if err != nil {
		t.Fatalf("Resolve(hetzner) failed: %v", err)
	}
	wantHetzner := []model.VolumeSpec{
		{Name: "cache", Storage: "hetzner", SizeRaw: "512Mi", SizeBytes: 512 << 20},
		{Name: "scratch", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30},
		{Name: "shorthand", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30},
		{Name: "uploads", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30},
	}
	if !reflect.DeepEqual(appHetzner.VolumeSpecs, wantHetzner) {
		t.Errorf("Resolve(hetzner) VolumeSpecs =\n%#v\nwant\n%#v", appHetzner.VolumeSpecs, wantHetzner)
	}
}

func TestTopLevelVolumesEnvMergeAndNullClearing(t *testing.T) {
	base := `version: "1.0"
project: acme
environment: staging
name: shop
volumes:
  uploads:
    size: 50Gi
    storage: hetzner
  logs:
    size: 10Gi
    storage: hetzner
  legacy:
    size: 20Gi
    storage: hetzner
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /app/uploads
      logs: /var/log/app
      legacy: /var/legacy
`
	t.Run("override fields, clear field with null, clear entry and unmount with null", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{
			"app.yaml": base,
			"app.dev.yaml": `environment: dev
volumes:
  uploads:
    size: null
    storage: local
  logs: null
  legacy: null
containers:
  web:
    volumes:
      legacy: null
`,
		})
		spec, err := appfile.Read(dir, "dev")
		if err != nil {
			t.Fatalf("Read(dev) failed: %v", err)
		}
		app, err := spec.Resolve(appfile.ResolveInput{
			DefaultStorage:    "hetzner",
			DefaultVolumeSize: testDefaultVolumeSize,
		})
		if err != nil {
			t.Fatalf("Resolve(dev) failed: %v", err)
		}
		want := []model.VolumeSpec{
			{Name: "logs", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30},
			{Name: "uploads", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		}
		if !reflect.DeepEqual(app.VolumeSpecs, want) {
			t.Errorf("VolumeSpecs =\n%#v\nwant\n%#v", app.VolumeSpecs, want)
		}
	})

	t.Run("clear entire volumes section with null", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{
			"app.yaml": base,
			"app.dev.yaml": `environment: dev
volumes: null
`,
		})
		spec, err := appfile.Read(dir, "dev")
		if err != nil {
			t.Fatalf("Read(dev) failed: %v", err)
		}
		checkApp, err := spec.AppForCheck(nil, nil)
		if err != nil {
			t.Fatalf("AppForCheck failed: %v", err)
		}
		if len(checkApp.VolumeSpecs) != 0 {
			t.Errorf("AppForCheck VolumeSpecs = %#v, want empty", checkApp.VolumeSpecs)
		}
	})

	t.Run("cron from inheritance keeps or drops mount for unmounted check", func(t *testing.T) {
		dir := writeFiles(t, map[string]string{
			"app.yaml": `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 10Gi
    storage: hetzner
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
cron:
  cleanup:
    from: web
    schedule: "0 3 * * *"
    command: [cleanup]
`,
			"app.drop.yaml": `environment: drop
containers:
  web:
    volumes:
      uploads: null
`,
		})
		if _, err := appfile.Read(dir, "drop"); err == nil || !strings.Contains(err.Error(), "not mounted by any container or cron job") {
			t.Errorf("Read(drop) = %v, want unmounted volume error", err)
		}

		dir2 := writeFiles(t, map[string]string{
			"app.yaml": `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  backups:
    size: 20Gi
    storage: hetzner
cron:
  backup:
    image: alpine:3
    schedule: "0 3 * * *"
    volumes:
      backups: /backups
`,
		})
		spec, err := appfile.Read(dir2, "")
		if err != nil {
			t.Fatalf("Read(cron-only volume) failed: %v", err)
		}
		app, err := spec.Resolve(appfile.ResolveInput{
			DefaultStorage:    "local",
			DefaultVolumeSize: testDefaultVolumeSize,
		})
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		want := []model.VolumeSpec{{Name: "backups", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30}}
		if !reflect.DeepEqual(app.VolumeSpecs, want) {
			t.Errorf("VolumeSpecs = %#v, want %#v", app.VolumeSpecs, want)
		}
	})
}

func TestTopLevelVolumesInvalidPartitions(t *testing.T) {
	cases := map[string]struct {
		yaml    string
		wantSub string
	}{
		"unmounted volume with fields": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  typo:
    size: 10Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "volumes: typo: not mounted by any container or cron job",
		},
		"unmounted empty map volume": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  typo: {}
containers:
  web:
    image: nginx:1
`,
			wantSub: "volumes: typo: not mounted by any container or cron job",
		},
		"unknown field inside volume": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 10Gi
    fs: ext4
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "field fs not found",
		},
		"volumes not a map": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  - uploads
containers:
  web:
    image: nginx:1
`,
			wantSub: "a map of volumes",
		},
		"volume entry not a map": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads: 10Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "a volume",
		},
		"invalid volume name": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  Bad_Name: {}
containers:
  web:
    image: nginx:1
`,
			wantSub: "volumes:",
		},
		"size non-string int": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 10
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "cannot unmarshal !!int into a volume size",
		},
		"size empty string": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: ""
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "size can't be empty",
		},
		"size decimal rejected": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 1.5Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "volumes: uploads: size:",
		},
		"size zero rejected": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 0Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "volumes: uploads: size:",
		},
		"size negative rejected": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: -10Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "volumes: uploads: size:",
		},
		"size sub-MiB rejected": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 512Ki
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "volumes: uploads: size:",
		},
		"storage empty string": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    storage: ""
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "storage can't be empty",
		},
		"storage invalid name": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    storage: "Bad Backend"
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "volumes: uploads: storage:",
		},
		"duplicate volume key": {
			yaml: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  uploads:
    size: 10Gi
  uploads:
    size: 20Gi
containers:
  web:
    image: nginx:1
    volumes:
      uploads: /uploads
`,
			wantSub: "uploads",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir := writeFiles(t, map[string]string{"app.yaml": tc.yaml})
			if _, err := appfile.Read(dir, ""); err == nil {
				t.Fatalf("Read succeeded, want error containing %q", tc.wantSub)
			} else if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("Read error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestFormatErrorVolumeFields(t *testing.T) {
	cases := []struct {
		ve   *model.ValidationError
		want string
	}{
		{
			ve:   &model.ValidationError{Field: model.FieldVolumeSpec, Message: "bad name"},
			want: "volumes: bad name",
		},
		{
			ve:   &model.ValidationError{Field: model.FieldVolumeSpec, Target: "uploads", Message: "not mounted"},
			want: "volumes: uploads: not mounted",
		},
		{
			ve:   &model.ValidationError{Field: model.FieldVolumeSize, Target: "uploads", Message: "too small"},
			want: "volumes: uploads: size: too small",
		},
		{
			ve:   &model.ValidationError{Field: model.FieldVolumeStorage, Target: "uploads", Message: "unknown backend"},
			want: "volumes: uploads: storage: unknown backend",
		},
	}
	for _, tc := range cases {
		if got := appfile.FormatError(tc.ve).Error(); got != tc.want {
			t.Errorf("FormatError(%+v) = %q, want %q", tc.ve, got, tc.want)
		}
	}
}

func TestHasUnpinnedVolumesAndPartialMergePartitions(t *testing.T) {
	var nilFile *appfile.File
	if nilFile.HasUnpinnedVolumes() {
		t.Error("nil File.HasUnpinnedVolumes() = true, want false")
	}
	var zeroFile appfile.File
	if zeroFile.HasUnpinnedVolumes() {
		t.Error("zero File.HasUnpinnedVolumes() = true, want false")
	}

	cases := []struct {
		name         string
		base         string
		env          string
		wantUnpinned bool
	}{
		{
			name: "no volumes",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
containers:
  web:
    image: nginx:1
`,
			wantUnpinned: false,
		},
		{
			name: "shorthand container volume",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`,
			wantUnpinned: true,
		},
		{
			name: "size-only top-level volume",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    size: 5Gi
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`,
			wantUnpinned: true,
		},
		{
			name: "explicitly pinned storage",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    storage: hetzner
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`,
			wantUnpinned: false,
		},
		{
			name: "env override pins storage while keeping base size",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    size: 20Gi
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`,
			env: `volumes:
  data:
    storage: hetzner
`,
			wantUnpinned: false,
		},
		{
			name: "env override clears storage to null while keeping base size",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    size: 20Gi
    storage: hetzner
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`,
			env: `volumes:
  data:
    storage: null
`,
			wantUnpinned: true,
		},
		{
			name: "empty volumes map in env preserves base pin",
			base: `version: "1.0"
project: acme
environment: prod
name: shop
volumes:
  data:
    storage: local
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`,
			env:          "volumes: {}\n",
			wantUnpinned: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(tc.base), 0o600); err != nil {
				t.Fatal(err)
			}
			envName := ""
			if tc.env != "" {
				envName = "prod"
				if err := os.WriteFile(filepath.Join(dir, "app.prod.yaml"), []byte(tc.env), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			spec, err := appfile.Read(dir, envName)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if got := spec.HasUnpinnedVolumes(); got != tc.wantUnpinned {
				t.Errorf("HasUnpinnedVolumes() = %t, want %t", got, tc.wantUnpinned)
			}
		})
	}
}

func TestTopLevelVolumesSizeProperty(t *testing.T) {
	units := []struct {
		suffix string
		mult   int64
	}{
		{"Mi", 1 << 20},
		{"Gi", 1 << 30},
		{"Ti", 1 << 40},
		{"M", 1_000_000},
		{"G", 1_000_000_000},
		{"T", 1_000_000_000_000},
	}
	if err := quick.Check(func(uIdx uint8, n uint16) bool {
		val := int(n) + 1
		u := units[int(uIdx)%len(units)]
		sizeStr := formatPosInt(val) + u.suffix
		wantBytes := int64(val) * u.mult
		dir := t.TempDir()
		content := "version: \"1.0\"\nproject: acme\nenvironment: prod\nname: shop\nvolumes:\n  data:\n    size: " + sizeStr + "\ncontainers:\n  web:\n    image: nginx:1\n    volumes:\n      data: /data\n"
		if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(content), 0o600); err != nil {
			return false
		}
		spec, err := appfile.Read(dir, "")
		if err != nil {
			return false
		}
		app, err := spec.Resolve(appfile.ResolveInput{
			DefaultStorage:    "local",
			DefaultVolumeSize: testDefaultVolumeSize,
		})
		if err != nil || len(app.VolumeSpecs) != 1 {
			return false
		}
		return app.VolumeSpecs[0].SizeRaw == sizeStr && app.VolumeSpecs[0].SizeBytes == wantBytes && app.VolumeSpecs[0].Storage == "local"
	}, &quick.Config{MaxCount: 40}); err != nil {
		t.Fatal(err)
	}
}

func formatPosInt(n int) string {
	var buf [16]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func FuzzTopLevelVolumes(f *testing.F) {
	f.Add("uploads", "20Gi", "hetzner")
	f.Add("data", "1.5Gi", "local")
	f.Add("data", "0Gi", "")
	f.Add("bad_name", "10Gi", "hetzner")
	f.Fuzz(func(t *testing.T, name, size, storage string) {
		if strings.ContainsAny(name+size+storage, "\x00\n\r") {
			return
		}
		dir := t.TempDir()
		content := "version: \"1.0\"\nproject: acme\nenvironment: prod\nname: shop\nvolumes:\n  " +
			quoteYAML(name) + ":\n    size: " + quoteYAML(size) + "\n    storage: " + quoteYAML(storage) +
			"\ncontainers:\n  web:\n    image: nginx:1\n    volumes:\n      " + quoteYAML(name) + ": /data\n"
		if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(content), 0o600); err != nil {
			return
		}
		spec, err := appfile.Read(dir, "")
		if err != nil {
			return
		}
		if spec.HasUnpinnedVolumes() != (storage == "") {
			t.Fatalf("HasUnpinnedVolumes() = %t for storage=%q", spec.HasUnpinnedVolumes(), storage)
		}
		app, err := spec.Resolve(appfile.ResolveInput{
			DefaultStorage:    "local",
			DefaultVolumeSize: testDefaultVolumeSize,
		})
		if err != nil {
			t.Fatalf("Resolve failed after valid Read: %v", err)
		}
		if len(app.VolumeSpecs) != 1 || app.VolumeSpecs[0].Name != name {
			t.Fatalf("VolumeSpecs = %+v, want single volume %q", app.VolumeSpecs, name)
		}
		wantStorage := storage
		if wantStorage == "" {
			wantStorage = "local"
		}
		if app.VolumeSpecs[0].Storage != wantStorage {
			t.Fatalf("Storage = %q, want %q", app.VolumeSpecs[0].Storage, wantStorage)
		}
		if size != "" && app.VolumeSpecs[0].SizeRaw != size {
			t.Fatalf("SizeRaw = %q, want %q", app.VolumeSpecs[0].SizeRaw, size)
		}
	})
}

func quoteYAML(s string) string {
	return `"` + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), `"`, `\"`) + `"`
}

func TestAppfilePackageIsProviderAndCSIProductFree(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"hetzner", "hcloud", "digitalocean", "linode", "vultr", "scaleway",
		"csi", "storageclass", "persistentvolume", "volumeattachment", "statefulset", "daemonset", "local-path",
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		lower := strings.ToLower(string(src))
		for _, word := range forbidden {
			if strings.Contains(lower, word) {
				t.Errorf("%s mentions forbidden term %q", name, word)
			}
		}
	}
}
