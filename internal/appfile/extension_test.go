package appfile_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/appfile"
)

func TestReadAcceptsYMLExtensionsAndCrossScopeMixing(t *testing.T) {
	base := "project: acme\nenvironment: staging\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n"
	prod := "environment: prod\ncontainers:\n  web:\n    replicas: 3\n"

	cases := []struct {
		name    string
		base    string
		envFile string
		envArg  string
		wantEnv string
		wantRep int
	}{
		{"app.yml alone", "app.yml", "", "", "staging", 1},
		{"app.yml with app.prod.yml", "app.yml", "app.prod.yml", "prod", "prod", 3},
		{"app.yaml with app.prod.yml", "app.yaml", "app.prod.yml", "prod", "prod", 3},
		{"app.yml with app.prod.yaml", "app.yml", "app.prod.yaml", "prod", "prod", 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{tc.base: base}
			if tc.envFile != "" {
				files[tc.envFile] = prod
			}
			dir := appFiles(t, files)

			ref, err := appfile.ReadRef(dir, tc.envArg)
			if err != nil {
				t.Fatalf("ReadRef: %v", err)
			}
			if ref.Project != "acme" || ref.Environment != tc.wantEnv || ref.Name != "shop" {
				t.Errorf("ReadRef = %+v", ref)
			}

			spec, err := appfile.Read(dir, tc.envArg)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			app := mustApp(t, spec)
			if spec.Ref.Environment != tc.wantEnv || app.Containers[0].Replicas != tc.wantRep {
				t.Errorf("spec.Ref=%+v replicas=%d", spec.Ref, app.Containers[0].Replicas)
			}
		})
	}
}

func TestReadRefusesDualExtensionConflicts(t *testing.T) {
	validBase := "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n"
	validProd := "environment: prod\n"

	t.Run("both app.yaml and app.yml", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"app.yaml": validBase,
			"app.yml":  validBase,
		})
		for _, fn := range []func() error{
			func() error { _, err := appfile.Read(dir, ""); return err },
			func() error { _, err := appfile.ReadRef(dir, ""); return err },
		} {
			err := fn()
			if err == nil {
				t.Fatal("expected conflict error, got nil")
			}
			if errors.Is(err, fs.ErrNotExist) {
				t.Errorf("conflict error should not be ErrNotExist: %v", err)
			}
			if !strings.Contains(err.Error(), "app.yaml") || !strings.Contains(err.Error(), "app.yml") {
				t.Errorf("error should name both conflicting files: %v", err)
			}
		}
	})

	t.Run("both app.prod.yaml and app.prod.yml", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"app.yaml":      validBase,
			"app.prod.yaml": validProd,
			"app.prod.yml":  validProd,
		})
		for _, op := range []struct {
			name string
			fn   func() error
		}{
			{"Read", func() error { _, err := appfile.Read(dir, "prod"); return err }},
			{"ReadRef", func() error { _, err := appfile.ReadRef(dir, "prod"); return err }},
		} {
			err := op.fn()
			if err == nil {
				t.Fatalf("%s: expected conflict error, got nil", op.name)
			}
			if errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s: env conflict must not wrap ErrNotExist: %v", op.name, err)
			}
			if !strings.Contains(err.Error(), "app.prod.yaml") || !strings.Contains(err.Error(), "app.prod.yml") {
				t.Errorf("%s: error should name both conflicting env files: %v", op.name, err)
			}
		}
	})

	t.Run("symlink pointing to sibling still fails closed as conflict", func(t *testing.T) {
		dir := appFiles(t, map[string]string{"app.yaml": validBase})
		if err := os.Symlink("app.yaml", filepath.Join(dir, "app.yml")); err != nil {
			t.Fatal(err)
		}
		_, err := appfile.Read(dir, "")
		if err == nil || !strings.Contains(err.Error(), "app.yaml") || !strings.Contains(err.Error(), "app.yml") {
			t.Errorf("got %v, want conflict naming both files", err)
		}
	})

	t.Run("dangling symlink alongside sibling still fails closed as conflict", func(t *testing.T) {
		dir := appFiles(t, map[string]string{"app.yaml": validBase})
		if err := os.Symlink("does-not-exist.yaml", filepath.Join(dir, "app.yml")); err != nil {
			t.Fatal(err)
		}
		_, err := appfile.Read(dir, "")
		if err == nil || !strings.Contains(err.Error(), "app.yaml") || !strings.Contains(err.Error(), "app.yml") {
			t.Errorf("got %v, want conflict naming both files", err)
		}
	})
}

func TestReadAllowsSingleSymlinkAndRefusesUppercaseAndDangling(t *testing.T) {
	validBase := "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n"

	t.Run("single valid symlink app.yml allowed for Read and ReadRef", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(t.TempDir(), "real-app.yml")
		if err := os.WriteFile(target, []byte(validBase), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(dir, "app.yml")); err != nil {
			t.Fatal(err)
		}
		spec, err := appfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read symlinked app.yml: %v", err)
		}
		if spec.Ref.Name != "shop" {
			t.Errorf("ref = %+v", spec.Ref)
		}
		ref, err := appfile.ReadRef(dir, "")
		if err != nil || ref.Name != "shop" {
			t.Fatalf("ReadRef symlinked app.yml = %+v, %v", ref, err)
		}
	})

	t.Run("single dangling symlink fails without masquerading as missing file across Read and ReadRef", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			env  string
			link string
		}{
			{"app.yaml", "", "app.yaml"},
			{"app.yml", "", "app.yml"},
			{"app.prod.yml", "prod", "app.prod.yml"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				if tc.env != "" {
					if err := os.WriteFile(filepath.Join(dir, "app.yml"), []byte(validBase), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Symlink("missing.yaml", filepath.Join(dir, tc.link)); err != nil {
					t.Fatal(err)
				}
				for _, err := range []error{
					func() error { _, e := appfile.Read(dir, tc.env); return e }(),
					func() error { _, e := appfile.ReadRef(dir, tc.env); return e }(),
				} {
					if err == nil || errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "broken symbolic link") {
						t.Errorf("%s: got %v, want non-ENOENT broken symbolic link", tc.name, err)
					}
				}
			})
		}
	})

	t.Run("symlink loop fails cleanly", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Symlink("loop-b", filepath.Join(dir, "app.yml")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("app.yml", filepath.Join(dir, "loop-b")); err != nil {
			t.Fatal(err)
		}
		if _, err := appfile.Read(dir, ""); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("symlink loop = %v, want non-ENOENT error", err)
		}
	})

	t.Run("missing files report canonical PathError basenames", func(t *testing.T) {
		empty := t.TempDir()
		_, err := appfile.Read(empty, "")
		var pe *fs.PathError
		if !errors.As(err, &pe) || filepath.Base(pe.Path) != "app.yaml" {
			t.Errorf("missing base err = %v, want PathError ending in app.yaml", err)
		}
		withBase := appFiles(t, map[string]string{"app.yml": validBase})
		_, err = appfile.Read(withBase, "prod")
		pe = nil
		if !errors.As(err, &pe) || filepath.Base(pe.Path) != "app.prod.yaml" {
			t.Errorf("missing env err = %v, want PathError ending in app.prod.yaml", err)
		}
	})

	t.Run("deploy.yaml alone returns clean ErrNotExist without fallback or hint", func(t *testing.T) {
		checkMissing := func(files map[string]string, envArg, wantBase, label string) {
			t.Helper()
			dir := appFiles(t, files)
			for _, op := range []struct {
				name string
				err  error
			}{
				{"Read", func() error { _, e := appfile.Read(dir, envArg); return e }()},
				{"ReadRef", func() error { _, e := appfile.ReadRef(dir, envArg); return e }()},
			} {
				if !errors.Is(op.err, fs.ErrNotExist) {
					t.Errorf("%s with %s alone = %v, want fs.ErrNotExist", op.name, label, op.err)
				}
				var pe *fs.PathError
				if !errors.As(op.err, &pe) || filepath.Base(pe.Path) != wantBase {
					t.Errorf("%s with %s alone = %v, want PathError ending in %s", op.name, label, op.err, wantBase)
				}
				if op.err != nil && strings.Contains(op.err.Error(), "deploy.") {
					t.Errorf("%s with %s alone echoed %q: %v", op.name, label, label, op.err)
				}
			}
		}

		for _, other := range []string{"deploy.yaml", "deploy.yml"} {
			checkMissing(map[string]string{other: validBase}, "", "app.yaml", other)
		}
		for _, otherEnv := range []string{"deploy.prod.yaml", "deploy.prod.yml"} {
			checkMissing(map[string]string{"app.yaml": validBase, otherEnv: "environment: prod\n"}, "prod", "app.prod.yaml", otherEnv)
		}

		dirWithBoth := appFiles(t, map[string]string{
			"app.yaml":    validBase,
			"deploy.yaml": "not: valid: yaml: [[[",
		})
		if spec, err := appfile.Read(dirWithBoth, ""); err != nil || spec.Ref.Name != "shop" {
			t.Errorf("Read with stray invalid deploy.yaml = %+v, %v; want ignored", spec, err)
		}
	})

	t.Run("uppercase .YAML and .YML ignored on case-sensitive filesystems", func(t *testing.T) {
		probeDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(probeDir, "CASE_PROBE"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(filepath.Join(probeDir, "case_probe")); err == nil {
			t.Skip("case-insensitive filesystem")
		}
		dir := appFiles(t, map[string]string{"app.YAML": validBase, "app.YML": validBase})
		_, err := appfile.Read(dir, "")
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("got %v, want ErrNotExist", err)
		}
	})
}

func TestReadReportsResolvedYMLFilenameInErrors(t *testing.T) {
	base := "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n"

	for _, field := range []string{"version: \"1.0\"", "project: other", "name: other"} {
		dir := appFiles(t, map[string]string{
			"app.yml":      base,
			"app.prod.yml": field + "\n",
		})
		for _, err := range []error{
			func() error { _, e := appfile.Read(dir, "prod"); return e }(),
			func() error { _, e := appfile.ReadRef(dir, "prod"); return e }(),
		} {
			if err == nil {
				t.Fatalf("expected error for %s in app.prod.yml", field)
			}
			if !strings.Contains(err.Error(), "app.yml gives it") {
				t.Errorf("error %q should name resolved base app.yml", err)
			}
			if !strings.Contains(err.Error(), "app.prod.yml") {
				t.Errorf("error %q should name resolved env file app.prod.yml", err)
			}
		}
	}

	mergedErrDir := appFiles(t, map[string]string{
		"app.yml":      base,
		"app.prod.yml": "environment: prod\ncontainers:\n  web:\n    image: null\n",
	})
	if _, err := appfile.Read(mergedErrDir, "prod"); err == nil || !strings.Contains(err.Error(), "app.yml with app.prod.yml") {
		t.Errorf("merged error %v should name app.yml with app.prod.yml", err)
	}

	dir := appFiles(t, map[string]string{"app.yml": "project: acme\nenvironment: main\nname: shop\nunknown: 1\n"})
	_, err := appfile.Read(dir, "")
	if err == nil || !strings.Contains(err.Error(), "app.yml") || !strings.Contains(err.Error(), "appfile.file") {
		t.Errorf("error %v should name app.yml and appfile.file", err)
	}
}

func checkDeployExtensionState(t *testing.T, baseYAML, baseYML, envYAML, envYML uint8) {
	t.Helper()
	validBase := "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n"
	validEnv := "environment: prod\n"

	dir := t.TempDir()
	extTarget := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(extTarget, []byte(validBase), 0o644); err != nil {
		t.Fatal(err)
	}
	envTarget := filepath.Join(t.TempDir(), "env-target")
	if err := os.WriteFile(envTarget, []byte(validEnv), 0o644); err != nil {
		t.Fatal(err)
	}

	setup := func(name string, mode uint8, content, target string) bool {
		p := filepath.Join(dir, name)
		switch mode % 4 {
		case 0:
			return false
		case 1:
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			return true
		case 2:
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
			return true
		default:
			if err := os.Symlink("dangling-target", p); err != nil {
				t.Fatal(err)
			}
			return true
		}
	}

	hasBaseYAML := setup("app.yaml", baseYAML, validBase, extTarget)
	hasBaseYML := setup("app.yml", baseYML, validBase, extTarget)
	hasEnvYAML := setup("app.prod.yaml", envYAML, validEnv, envTarget)
	hasEnvYML := setup("app.prod.yml", envYML, validEnv, envTarget)

	_, readErr := appfile.Read(dir, "prod")
	_, refErr := appfile.ReadRef(dir, "prod")
	baseConflict := hasBaseYAML && hasBaseYML
	envConflict := hasEnvYAML && hasEnvYML
	baseMissing := !hasBaseYAML && !hasBaseYML
	envMissing := !hasEnvYAML && !hasEnvYML
	baseDangling := (baseYAML%4 == 3 && hasBaseYAML) || (baseYML%4 == 3 && hasBaseYML)
	envDangling := (envYAML%4 == 3 && hasEnvYAML) || (envYML%4 == 3 && hasEnvYML)

	for _, check := range []struct {
		op  string
		err error
	}{{"Read", readErr}, {"ReadRef", refErr}} {
		switch {
		case baseConflict:
			if check.err == nil || errors.Is(check.err, fs.ErrNotExist) || !strings.Contains(check.err.Error(), "app.yaml") || !strings.Contains(check.err.Error(), "app.yml") {
				t.Fatalf("%s base conflict must fail non-ENOENT naming both, got %v", check.op, check.err)
			}
		case baseMissing:
			if !errors.Is(check.err, fs.ErrNotExist) {
				t.Fatalf("%s missing base must return ErrNotExist, got %v", check.op, check.err)
			}
		case baseDangling:
			if check.err == nil || errors.Is(check.err, fs.ErrNotExist) {
				t.Fatalf("%s dangling base symlink must fail cleanly, got %v", check.op, check.err)
			}
		case envConflict:
			if check.err == nil || errors.Is(check.err, fs.ErrNotExist) || !strings.Contains(check.err.Error(), "app.prod.yaml") || !strings.Contains(check.err.Error(), "app.prod.yml") {
				t.Fatalf("%s env conflict must fail non-ENOENT naming both, got %v", check.op, check.err)
			}
		case envMissing:
			if !errors.Is(check.err, fs.ErrNotExist) {
				t.Fatalf("%s missing env must return ErrNotExist, got %v", check.op, check.err)
			}
		case envDangling:
			if check.err == nil || errors.Is(check.err, fs.ErrNotExist) {
				t.Fatalf("%s dangling env symlink must fail cleanly, got %v", check.op, check.err)
			}
		default:
			if check.err != nil {
				t.Fatalf("%s valid combination failed: %v", check.op, check.err)
			}
		}
	}
}

func TestResolveDeployExtensionsExhaustiveProperty(t *testing.T) {
	for b1 := range uint8(4) {
		for b2 := range uint8(4) {
			for e1 := range uint8(4) {
				for e2 := range uint8(4) {
					checkDeployExtensionState(t, b1, b2, e1, e2)
				}
			}
		}
	}
}

func FuzzResolveDeployExtensions(f *testing.F) {
	f.Add(uint8(0), uint8(0), uint8(0), uint8(0))
	f.Add(uint8(1), uint8(1), uint8(0), uint8(0))
	f.Add(uint8(2), uint8(1), uint8(0), uint8(0))
	f.Add(uint8(3), uint8(0), uint8(1), uint8(1))
	f.Add(uint8(1), uint8(3), uint8(2), uint8(3))

	f.Fuzz(func(t *testing.T, baseYAML, baseYML, envYAML, envYML uint8) {
		checkDeployExtensionState(t, baseYAML, baseYML, envYAML, envYML)
	})
}
