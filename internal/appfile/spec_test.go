package appfile_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
)

func TestFileToAppSpecResolveAndExportRoundTrip(t *testing.T) {
	dir := t.TempDir()
	yamlSrc := `version: "1.0"
project: acme
environment: prod
name: shop
containers:
  web:
    image: ghcr.io/acme/shop:1.0
    port: 8080
    replicas: 1
    env:
      PUBLIC_URL: "https://${proxy.site.host}"
      DB_URL: "${secrets.DB_URL}"
      LITERAL_DOLLAR: "$$100"
    volumes:
      data: /var/lib/shop
    healthcheck: /health
cron:
  cleanup:
    from: web
    schedule: "0 3 * * *"
    command: ["cleanup"]
proxy:
  site:
    default_host: true
    to: web
volumes:
  data:
    size: 5Gi
    storage: local
secrets:
  DB_URL: PROD_DB_URL
`
	if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(yamlSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatalf("Read: %v", err)
	}

	spec := f.ToAppSpec(nil, nil)
	if spec.Ref() != (model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}) {
		t.Fatalf("Ref = %v", spec.Ref())
	}
	if spec.Containers[0].Env["DB_URL"] != "${secrets.DB_URL}" || spec.Secrets["DB_URL"] != "PROD_DB_URL" {
		t.Fatalf("DB_URL env template = %q, secrets=%v; want ${secrets.DB_URL} mapped to PROD_DB_URL", spec.Containers[0].Env["DB_URL"], spec.Secrets)
	}
	if spec.Containers[0].Env["LITERAL_DOLLAR"] != "$100" {
		t.Fatalf("LITERAL_DOLLAR = %q, want $100", spec.Containers[0].Env["LITERAL_DOLLAR"])
	}

	resolved, keys, err := appfile.ResolveSpec(spec, appfile.ResolveInput{
		Domain:         "c1.example.com",
		DefaultStorage: "local",
		Secrets:        map[string]string{"PROD_DB_URL": "postgres://secret"},
	})
	if err != nil {
		t.Fatalf("ResolveSpec: %v", err)
	}
	if !slices.Equal(keys, []string{"PROD_DB_URL"}) {
		t.Fatalf("keys = %v, want [PROD_DB_URL]", keys)
	}
	if resolved.Containers[0].Env["DB_URL"] != (model.Value{Value: "postgres://secret", Secret: true}) {
		t.Fatalf("resolved DB_URL = %+v", resolved.Containers[0].Env["DB_URL"])
	}
	if resolved.Containers[0].Env["PUBLIC_URL"] != (model.Value{Value: "https://shop-site.c1.example.com", Secret: false}) {
		t.Fatalf("resolved PUBLIC_URL = %+v", resolved.Containers[0].Env["PUBLIC_URL"])
	}
	if resolved.Containers[0].Env["LITERAL_DOLLAR"].Value != "$100" {
		t.Fatalf("resolved LITERAL_DOLLAR = %q, want $100", resolved.Containers[0].Env["LITERAL_DOLLAR"].Value)
	}

	exported, err := appfile.ExportYAML(spec)
	if err != nil {
		t.Fatalf("ExportYAML: %v", err)
	}
	outStr := string(exported)
	if strings.Contains(outStr, "postgres://secret") {
		t.Fatalf("ExportYAML leaked plaintext secret:\n%s", outStr)
	}
	if !strings.Contains(outStr, "${secrets.DB_URL}") || !strings.Contains(outStr, "DB_URL: PROD_DB_URL") {
		t.Fatalf("ExportYAML missing ${secrets.DB_URL} or remap:\n%s", outStr)
	}

	dir2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir2, "app.yaml"), exported, 0o600); err != nil {
		t.Fatal(err)
	}
	f2, err := appfile.Read(dir2, "")
	if err != nil {
		t.Fatalf("Read(exported): %v\n%s", err, outStr)
	}
	spec2 := f2.ToAppSpec(nil, nil)
	resolved2, keys2, err := appfile.ResolveSpec(spec2, appfile.ResolveInput{
		Domain:         "c1.example.com",
		DefaultStorage: "local",
		Secrets:        map[string]string{"PROD_DB_URL": "postgres://secret"},
	})
	if err != nil {
		t.Fatalf("ResolveSpec(exported): %v", err)
	}
	if !slices.Equal(keys2, keys) || resolved2.Containers[0].Env["DB_URL"] != resolved.Containers[0].Env["DB_URL"] {
		t.Fatalf("round-trip mismatch:\ngot  %+v (keys=%v)\nwant %+v (keys=%v)", resolved2, keys2, resolved, keys)
	}
}

func TestToAppSpecDollarEscapingIdempotent(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	yamlDoc := `version: "1.0"
project: acme
environment: prod
name: shell
containers:
  web:
    image: busybox:1.37
    command:
      - sh
      - -c
      - echo $GREETING $${LITERAL} $$$$ end$
    env:
      A: "$GREETING"
      B: "$${LITERAL}"
      C: "$$${secrets.K}"
      D: "$$$$"
`
	if err := os.WriteFile(filepath.Join(dir, "app.yaml"), []byte(yamlDoc), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	spec1 := f.ToAppSpec(nil, nil)
	if spec1.Containers[0].Env["A"] != "$GREETING" {
		t.Errorf("A = %q, want $GREETING", spec1.Containers[0].Env["A"])
	}
	if spec1.Containers[0].Env["B"] != "$${LITERAL}" {
		t.Errorf("B = %q, want $${LITERAL}", spec1.Containers[0].Env["B"])
	}
	if spec1.Containers[0].Env["C"] != "$$${secrets.K}" {
		t.Errorf("C = %q, want $$${secrets.K}", spec1.Containers[0].Env["C"])
	}
	if spec1.Containers[0].Env["D"] != "$$$$" {
		t.Errorf("D = %q, want $$$$", spec1.Containers[0].Env["D"])
	}
	exported, err := appfile.ExportYAML(spec1)
	if err != nil {
		t.Fatal(err)
	}
	dir2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir2, "app.yaml"), exported, 0o600); err != nil {
		t.Fatal(err)
	}
	f2, err := appfile.Read(dir2, "")
	if err != nil {
		t.Fatal(err)
	}
	spec2 := f2.ToAppSpec(nil, nil)
	res1, _, err := appfile.ResolveSpec(spec1, appfile.ResolveInput{Secrets: map[string]string{"K": "val"}})
	if err != nil {
		t.Fatal(err)
	}
	res2, _, err := appfile.ResolveSpec(spec2, appfile.ResolveInput{Secrets: map[string]string{"K": "val"}})
	if err != nil {
		t.Fatal(err)
	}
	if res1.Containers[0].Env["A"].Value != "$GREETING" || res2.Containers[0].Env["A"].Value != "$GREETING" {
		t.Fatalf("A mismatch: %q vs %q", res1.Containers[0].Env["A"].Value, res2.Containers[0].Env["A"].Value)
	}
	if res1.Containers[0].Env["B"].Value != "${LITERAL}" || res2.Containers[0].Env["B"].Value != "${LITERAL}" {
		t.Fatalf("B mismatch: %q vs %q", res1.Containers[0].Env["B"].Value, res2.Containers[0].Env["B"].Value)
	}
	if res1.Containers[0].Env["C"].Value != "$val" || res2.Containers[0].Env["C"].Value != "$val" {
		t.Fatalf("C mismatch: %q vs %q", res1.Containers[0].Env["C"].Value, res2.Containers[0].Env["C"].Value)
	}
	if res1.Containers[0].Env["D"].Value != "$$" || res2.Containers[0].Env["D"].Value != "$$" {
		t.Fatalf("D mismatch: %q vs %q", res1.Containers[0].Env["D"].Value, res2.Containers[0].Env["D"].Value)
	}
}

func TestExportYAMLStopDelayRoundTripAndResolveSpecValidation(t *testing.T) {
	t.Parallel()
	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "delay",
		Containers: []model.ContainerSpec{
			{Name: "web", Image: "nginx:1", Port: 8080, Replicas: 1, StopDelay: 0},
			{Name: "worker", Image: "busybox:1", Replicas: 1, StopDelay: 5},
		},
	}
	exported, err := appfile.ExportYAML(spec)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "app.yaml"), exported, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := appfile.Read(dir, "")
	if err != nil {
		t.Fatalf("Read(exported): %v\n%s", err, exported)
	}
	rt := f.ToAppSpec(nil, nil)
	if rt.Containers[0].StopDelay != 0 || rt.Containers[1].StopDelay != 5 {
		t.Fatalf("stop_delay round-trip = (%d, %d), want (0, 5)\n%s", rt.Containers[0].StopDelay, rt.Containers[1].StopDelay, exported)
	}

	dupVol := spec
	dupVol.VolumeSpecs = []model.VolumeSpec{{Name: "data"}, {Name: "data"}}
	if _, _, err := appfile.ResolveSpec(dupVol, appfile.ResolveInput{}); err == nil {
		t.Fatal("expected duplicate VolumeSpecs error")
	}
	badSec := spec
	badSec.Secrets = map[string]string{"A": ""}
	if _, _, err := appfile.ResolveSpec(badSec, appfile.ResolveInput{}); err == nil {
		t.Fatal("expected empty store key in spec.Secrets error")
	}
}

func FuzzResolveAndExportSpec(f *testing.F) {
	f.Add("web", "nginx:1", "$GREETING $${LIT} ${secrets.K}")
	f.Add("api", "busybox:1.37", "$$${secrets.K} end$")
	f.Fuzz(func(t *testing.T, cname, img, envVal string) {
		spec := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "fuzzapp",
			Containers: []model.ContainerSpec{{
				Name: cname, Image: img, Replicas: 1,
				Env: map[string]string{"V": envVal},
			}},
		}
		_, _, _ = appfile.ResolveSpec(spec, appfile.ResolveInput{})
		_, _ = appfile.ExportYAML(spec)
	})
}
