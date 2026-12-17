package defaults

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
)

func TestLoadEmbeddedDefaults(t *testing.T) {
	t.Parallel()
	d := Load()
	if d.Engine.Type != "k3s" || d.Engine.Version != "v1.37.2+k3s1" {
		t.Fatalf("engine = %+v", d.Engine)
	}
	if d.Components.Console != "v0.1.0" ||
		d.Components.Zot != "v2.1.23" ||
		d.Components.CertManager != "v1.21.3" ||
		d.Components.MetricsServer != "v0.9.0" ||
		d.Components.HetznerCSI != "v2.25.0" {
		t.Fatalf("components = %+v", d.Components)
	}
}

func TestLoadConcurrentRace(t *testing.T) {
	t.Parallel()
	want := Load()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			got := Load()
			if got != want {
				t.Errorf("Load() = %+v, want %+v", got, want)
			}
		})
	}
	wg.Wait()
}

func TestParseDefaultsPartitions(t *testing.T) {
	t.Parallel()
	validBase := string(embeddedYAML)
	if _, err := parse([]byte(validBase)); err != nil {
		t.Fatalf("parse(embedded): %v", err)
	}
	cases := []struct {
		name string
		yaml string
	}{
		{"unknown field", validBase + "\nextra: 1\n"},
		{"empty engine type", strings.Replace(validBase, "type: k3s", "type: \"\"", 1)},
		{"invalid engine type", strings.Replace(validBase, "type: k3s", "type: bad+type", 1)},
		{"invalid engine version", strings.Replace(validBase, "v1.37.2+k3s1", "bad/ver", 1)},
		{"plus in console oci tag", strings.Replace(validBase, "console: v0.1.0", "console: v0.1.0+meta", 1)},
		{"plus in metrics_server oci tag", strings.Replace(validBase, "metrics_server: v0.9.0", "metrics_server: v0.9.0+meta", 1)},
		{"plus in hetzner_csi oci tag", strings.Replace(validBase, "hetzner_csi: v2.25.0", "hetzner_csi: v2.25.0+meta", 1)},
		{"invalid zot version", strings.Replace(validBase, "zot: v2.1.23", "zot: ..bad", 1)},
		{"invalid cert_manager version", strings.Replace(validBase, "cert_manager: v1.21.3", "cert_manager: \"\"", 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parse([]byte(tc.yaml)); err == nil {
				t.Errorf("parse(%s) succeeded, want error", tc.name)
			}
		})
	}
}

func TestIsValidVersionAndIsOCITag(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"v0.1.0", "v1.37.2+k3s1", "v2.1.23", "1.0.0-rc.1", "edge-1234abc", "dev", strings.Repeat("a", 128)} {
		if !IsValidVersion(ok) {
			t.Errorf("IsValidVersion(%q) = false, want true", ok)
		}
	}
	for _, bad := range []string{"", strings.Repeat("a", 129), ".v1", "-v1", "v1..0", "v1/0", "v1:0", "v1@sha256:abc", "v1 0", "v1\n0", "v1;rm"} {
		if IsValidVersion(bad) {
			t.Errorf("IsValidVersion(%q) = true, want false", bad)
		}
	}
	if !IsOCITag("v0.1.0") || IsOCITag("v1.37.2+k3s1") {
		t.Errorf("IsOCITag mismatch")
	}
}

func TestIsNewerVersionPartitions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		cand, cur string
		want      bool
	}{
		{"v0.2.0", "v0.1.0", true},
		{"v0.1.0", "v0.2.0", false},
		{"v0.1.0", "v0.1.0", false},
		{"v1.37.2+k3s2", "v1.37.2+k3s1", true},
		{"v1.37.2+k3s10", "v1.37.2+k3s2", true},
		{"v1.37.2+k3s1", "v1.37.2+k3s2", false},
		{"v1.37.2+k3s1", "v1.37.2+other2", false},
		{"v1.37.2+k3s1", "v1.37.2", false},
		{"v1.37.2+abc", "v1.37.2+abd", false},
		{"v0.1.0", "v0.1.0-rc.1", true},
		{"v0.1.0-rc.1", "v0.1.0", false},
		{"v0.1.0-rc.10", "v0.1.0-rc.2", true},
		{"v0.1.0-rc.2", "v0.1.0-rc.10", false},
		{"v0.1.0-alpha", "v0.1.0-1", true},
		{"v0.1.0-1", "v0.1.0-alpha", false},
		{"v0.1.0-alpha.1", "v0.1.0-alpha", true},
		{"v0.1.0-beta", "v0.1.0-alpha", true},
		{"v0.1.0-100000000000000000000", "v0.1.0-99999999999999999999", true},
		{"v0.1.0-0a", "v0.1.0-99999999999999999999", true},
		{"v0.1.0-99999999999999999999", "v0.1.0-0a", false},
		{"v1.37.2+k3s100000000000000000000", "v1.37.2+k3s2", true},
		{"v0.2.0", "edge-abc1234", false},
		{"v0.2.0", "dev", false},
		{"v0.2.0", "", false},
		{"v1.0.0", "v1.0.0-", false},
		{"v1.0.0", "v1.0.0+", false},
		{"v1.0.0", "v1.0.0-+k3s1", false},
		{"v1.0.0", "v1.0.0-rc.", false},
		{"v1.0.0", "v1.0.0-.rc", false},
		{"v1.0.0", "v1.0.0-rc_1", false},
		{"v1.0.0", "v1.0.0+k3s1+extra", false},
		{"v2.0.0", "v01.0.0", false},
		{"v1.0.0", "v1.0.0-01", false},
	}
	for _, tc := range cases {
		if got := IsNewerVersion(tc.cand, tc.cur); got != tc.want {
			t.Errorf("IsNewerVersion(%q, %q) = %v, want %v", tc.cand, tc.cur, got, tc.want)
		}
	}
}

func TestIsNewerVersionProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 4))
	pres := []string{"", "1", "2", "10", "alpha", "alpha.1", "rc.1", "rc.2", "rc.10"}
	builds := []string{"", "b1", "b2", "b10"}
	genSemver := func() string {
		v := fmt.Sprintf("v%d.%d.%d", rng.IntN(6), rng.IntN(6), rng.IntN(6))
		if pre := pres[rng.IntN(len(pres))]; pre != "" {
			v += "-" + pre
		}
		if b := builds[rng.IntN(len(builds))]; b != "" {
			v += "+" + b
		}
		return v
	}
	for range 1000 {
		a, b, c := genSemver(), genSemver(), genSemver()
		if IsNewerVersion(a, a) {
			t.Fatalf("irreflexivity violated for %q", a)
		}
		if IsNewerVersion(a, b) && IsNewerVersion(b, a) {
			t.Fatalf("asymmetry violated for %q and %q", a, b)
		}
		if IsNewerVersion(a, b) && IsNewerVersion(b, c) && !IsNewerVersion(a, c) {
			t.Fatalf("transitivity violated for %q > %q > %q", a, b, c)
		}
	}
}

func FuzzParseAndIsNewerVersion(f *testing.F) {
	f.Add(string(embeddedYAML), "v0.2.0", "v0.1.0")
	f.Add("engine:\n  type: k3s\n", "v1.0.0-rc.10", "v1.0.0-rc.2")
	f.Add("", "v1.0.0+k3s1+extra", "v1.0.0-01")
	f.Fuzz(func(t *testing.T, raw, a, b string) {
		_, _ = parse([]byte(raw))
		if IsNewerVersion(a, b) && IsNewerVersion(b, a) {
			t.Fatalf("asymmetry violated for %q and %q", a, b)
		}
		if IsNewerVersion(a, a) {
			t.Fatalf("irreflexivity violated for %q", a)
		}
	})
}
