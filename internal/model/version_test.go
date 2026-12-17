package model_test

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
)

func TestIsValidVersionAndIsOCITag(t *testing.T) {
	t.Parallel()
	valid := []struct {
		v   string
		oci bool
	}{
		{"v0.1.0", true},
		{"v1.37.2+k3s1", false},
		{"v2.1.23", true},
		{"1.0.0-rc.1", true},
		{"edge-1234abc", true},
		{"dev", true},
		{"0", true},
		{"A_b-1.2", true},
		{strings.Repeat("a", 128), true},
		{"v1+" + strings.Repeat("a", 125), false},
	}
	for _, tc := range valid {
		if !model.IsValidVersion(tc.v) {
			t.Errorf("IsValidVersion(%q) = false, want true", tc.v)
		}
		if got := model.IsOCITag(tc.v); got != tc.oci {
			t.Errorf("IsOCITag(%q) = %v, want %v", tc.v, got, tc.oci)
		}
	}

	invalid := []string{
		"",
		strings.Repeat("a", 129),
		".v1.0.0",
		"-v1.0.0",
		"_v1.0.0",
		"+v1.0.0",
		"v1..0",
		"v1/0",
		"v1:0",
		"v1@sha256:abc",
		"v1 0",
		"v1\n0",
		"v1'0",
		`v1"0`,
		"v1;rm",
		"v1$(id)",
		"v1?x=1",
		"v1#frag",
		"v1\x00",
	}
	for _, v := range invalid {
		if model.IsValidVersion(v) {
			t.Errorf("IsValidVersion(%q) = true, want false", v)
		}
		if model.IsOCITag(v) {
			t.Errorf("IsOCITag(%q) = true, want false", v)
		}
	}
}

func TestIsSafeImageRefPartitions(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{
		"ghcr.io/moostackhq/console:v0.1.0",
		"moostack.local/moostack-system/console@sha256:" + strings.Repeat("a", 64),
		"localhost:5000/repo/img:1.2.3-rc.1",
		strings.Repeat("a", 512),
	} {
		if !model.IsSafeImageRef(ok) {
			t.Errorf("IsSafeImageRef(%q) = false, want true", ok)
		}
	}
	for _, bad := range []string{
		"",
		strings.Repeat("a", 513),
		"ghcr.io/a b:1",
		"ghcr.io/a\nb:1",
		"ghcr.io/a'b:1",
		`ghcr.io/a"b:1`,
		`ghcr.io/a\b:1`,
		"ghcr.io/a?b=1",
		"ghcr.io/a#b",
		"[a,b]",
		"{a:1}",
		"*alias",
		"&anchor",
		"a,b",
		"a`id`",
		"a;rm",
		"a|cat",
		"a$(id)",
		"a<b",
		"a>b",
		"ghcr.io/a\x7fb:1",
		"ghcr.io/ü:1",
	} {
		if model.IsSafeImageRef(bad) {
			t.Errorf("IsSafeImageRef(%q) = true, want false", bad)
		}
	}
}

func TestVersionAndImageRefProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._+-/:@[]{}*&,;|$<> \n\x00"
	for range 500 {
		n := rng.IntN(140)
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = alphabet[rng.IntN(len(alphabet))]
		}
		s := string(buf)
		if model.IsOCITag(s) {
			if !model.IsValidVersion(s) {
				t.Fatalf("IsOCITag(%q) true while IsValidVersion false", s)
			}
			if strings.ContainsRune(s, '+') {
				t.Fatalf("IsOCITag(%q) accepted '+'", s)
			}
		}
		if model.IsValidVersion(s) {
			if len(s) == 0 || len(s) > 128 || strings.Contains(s, "..") {
				t.Fatalf("IsValidVersion(%q) broke length/traversal invariant", s)
			}
			if !model.IsSafeImageRef("repo:" + s) {
				t.Fatalf("IsValidVersion(%q) failed IsSafeImageRef", s)
			}
		}
		if model.IsSafeImageRef(s) {
			if len(s) == 0 || len(s) > 512 {
				t.Fatalf("IsSafeImageRef(%q) broke length invariant", s)
			}
		}
	}
}

func FuzzVersionAndImageRef(f *testing.F) {
	for _, seed := range []string{
		"", "v0.1.0", "v1.37.2+k3s1", "v1..0", "a/b:1", "[a]", "*x",
		strings.Repeat("a", 128), strings.Repeat("a", 129),
		"ghcr.io/moostackhq/console:v0.1.0",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if model.IsOCITag(s) && (!model.IsValidVersion(s) || strings.ContainsRune(s, '+')) {
			t.Fatalf("IsOCITag(%q) violated IsValidVersion / no-'+' invariant", s)
		}
		if model.IsValidVersion(s) {
			if len(s) == 0 || len(s) > 128 || strings.Contains(s, "..") {
				t.Fatalf("IsValidVersion(%q) violated bounds", s)
			}
		}
		if model.IsSafeImageRef(s) {
			if len(s) == 0 || len(s) > 512 {
				t.Fatalf("IsSafeImageRef(%q) violated bounds", s)
			}
			for i := 0; i < len(s); i++ {
				if s[i] < 0x21 || s[i] > 0x7e {
					t.Fatalf("IsSafeImageRef(%q) accepted non-printable byte %#x", s, s[i])
				}
			}
		}
	})
}
