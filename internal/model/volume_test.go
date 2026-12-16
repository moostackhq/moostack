package model_test

import (
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"testing/quick"

	"github.com/moostackhq/moostack/internal/model"
)

func TestParseVolumeSizePartitions(t *testing.T) {
	valid := []struct {
		raw  string
		want int64
	}{
		{"1Mi", 1 << 20},
		{"512Mi", 512 << 20},
		{"10240Mi", 10240 << 20},
		{"1Gi", 1 << 30},
		{"10Gi", 10 << 30},
		{"20Gi", 20 << 30},
		{"10000Gi", 10000 << 30},
		{"1Ti", 1 << 40},
		{"9Ti", 9 << 40},
		{"1M", 1_000_000},
		{"10000M", 10_000_000_000},
		{"1G", 1_000_000_000},
		{"10G", 10_000_000_000},
		{"10000G", 10_000_000_000_000},
		{"1T", 1_000_000_000_000},
		{"10T", 10_000_000_000_000},
	}
	for _, tc := range valid {
		got, err := model.ParseVolumeSize(tc.raw)
		if err != nil {
			t.Errorf("ParseVolumeSize(%q) unexpected error: %v", tc.raw, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseVolumeSize(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}

	invalid := []string{
		"",
		" ",
		"0",
		"0Mi",
		"0Gi",
		"0G",
		"0M",
		"0Ti",
		"0T",
		"-1Gi",
		"-10G",
		"+10Gi",
		"010Gi",
		"1.5Gi",
		"10.0G",
		"10.5M",
		"512Ki",
		"1024Ki",
		"100K",
		"100k",
		"1048576",
		"1048576B",
		"512B",
		"10GB",
		"10GiB",
		"10MB",
		"10MiB",
		"10gi",
		"10g",
		"10mi",
		"10m",
		"1Pi",
		"1P",
		"1Ei",
		"1E",
		" 10Gi",
		"10Gi ",
		"10 Gi",
		"Gi",
		"Mi",
		"1e3Gi",
		"999999999999Ti",
		"9223372036854775808Mi",
		"10Gi\n",
	}
	for _, raw := range invalid {
		if got, err := model.ParseVolumeSize(raw); err == nil {
			t.Errorf("ParseVolumeSize(%q) = %d, want error", raw, got)
		}
	}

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
	for _, u := range units {
		maxN := math.MaxInt64 / u.mult
		okStr := strconv.FormatInt(maxN, 10) + u.suffix
		if got, err := model.ParseVolumeSize(okStr); err != nil || got != maxN*u.mult {
			t.Errorf("ParseVolumeSize(%q) = (%d, %v), want (%d, nil)", okStr, got, err, maxN*u.mult)
		}
		over := new(big.Int).Add(big.NewInt(maxN), big.NewInt(1)).String() + u.suffix
		if got, err := model.ParseVolumeSize(over); err == nil || got != 0 {
			t.Errorf("ParseVolumeSize(%q) = (%d, %v), want overflow error", over, got, err)
		}
	}

	hostile := strings.Repeat("9", 8192) + "Gi"
	if _, err := model.ParseVolumeSize(hostile); err == nil || len(err.Error()) > 512 {
		t.Errorf("ParseVolumeSize(hostile) err = %v (len=%d), want bounded error", err, len(err.Error()))
	}
}

func TestFormatVolumeSizePartitionsAndRoundTrip(t *testing.T) {
	cases := []struct {
		bytes int64
		want  string
	}{
		{0, "0"},
		{-1, "-1"},
		{512, "512"},
		{1_500_000, "1500000"},
		{1_000_000, "1M"},
		{1 << 20, "1Mi"},
		{512 << 20, "512Mi"},
		{16384 * 1_000_000, "15625Mi"},
		{1_000_000_000, "1G"},
		{10 * 1_000_000_000, "10G"},
		{2048 * 1_000_000_000, "2048G"},
		{4096 * 1_000_000_000, "4096G"},
		{1 << 30, "1Gi"},
		{10 << 30, "10Gi"},
		{1_000_000_000_000, "1T"},
		{256 * 1_000_000_000_000, "256T"},
		{1 << 40, "1Ti"},
	}
	for _, tc := range cases {
		if got := model.FormatVolumeSize(tc.bytes); got != tc.want {
			t.Errorf("FormatVolumeSize(%d) = %q, want %q", tc.bytes, got, tc.want)
		}
		if tc.bytes >= 1_000_000 && tc.bytes != 1_500_000 {
			parsed, err := model.ParseVolumeSize(tc.want)
			if err != nil || parsed != tc.bytes {
				t.Errorf("round-trip ParseVolumeSize(%q) = (%d, %v), want (%d, nil)", tc.want, parsed, err, tc.bytes)
			}
		}
	}
}

func TestParseVolumeSizeProperty(t *testing.T) {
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
	if err := quick.Check(func(uIdx uint8, rawN uint64) bool {
		u := units[int(uIdx)%len(units)]
		maxVal := uint64(math.MaxInt64 / u.mult)
		n := int64(rawN%maxVal) + 1
		s := strconv.FormatInt(n, 10) + u.suffix
		got, err := model.ParseVolumeSize(s)
		return err == nil && got == n*u.mult
	}, nil); err != nil {
		t.Fatal(err)
	}
}

func FuzzParseVolumeSize(f *testing.F) {
	validRE := regexp.MustCompile(`^([1-9][0-9]*)(Mi|Gi|Ti|M|G|T)$`)
	mults := map[string]int64{
		"Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40,
		"M": 1_000_000, "G": 1_000_000_000, "T": 1_000_000_000_000,
	}
	for _, seed := range []string{"", "0Gi", "1Mi", "10Gi", "10G", "2048G", "1.5Gi", "-1Gi", "512Ki", "999999999999Ti", "010Gi"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		n, err := model.ParseVolumeSize(raw)
		m := validRE.FindStringSubmatch(raw)
		wantOK := false
		var wantBytes int64
		if m != nil {
			v, ok := new(big.Int).SetString(m[1], 10)
			if ok {
				prod := new(big.Int).Mul(v, big.NewInt(mults[m[2]]))
				if prod.IsInt64() {
					wantOK = true
					wantBytes = prod.Int64()
				}
			}
		}
		if wantOK {
			if err != nil || n != wantBytes {
				t.Fatalf("ParseVolumeSize(%q) = (%d, %v), want (%d, nil)", raw, n, err, wantBytes)
			}
			formatted := model.FormatVolumeSize(n)
			if rt, rtErr := model.ParseVolumeSize(formatted); rtErr != nil || rt != n {
				t.Fatalf("FormatVolumeSize(%d) = %q -> ParseVolumeSize = (%d, %v)", n, formatted, rt, rtErr)
			}
			return
		}
		if err == nil || n != 0 {
			t.Fatalf("ParseVolumeSize(%q) = (%d, %v), want error", raw, n, err)
		}
		if len(err.Error()) > 1024 {
			t.Fatalf("ParseVolumeSize error too long: %d bytes", len(err.Error()))
		}
	})
}

func TestAppCheckValidatesVolumeSpecs(t *testing.T) {
	base := func(specs ...model.VolumeSpec) model.App {
		return model.App{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers: []model.Container{
				{
					Name:     "web",
					Image:    "nginx:1",
					Replicas: 1,
					Volumes:  []model.Volume{{Name: "uploads", Path: "/app/uploads"}},
				},
			},
			VolumeSpecs: specs,
		}
	}

	if err := base(model.VolumeSpec{Name: "uploads", Storage: "block", SizeRaw: "20Gi", SizeBytes: 20 << 30}).Check(); err != nil {
		t.Fatalf("valid VolumeSpec rejected: %v", err)
	}
	if err := base(model.VolumeSpec{Name: "uploads"}).Check(); err != nil {
		t.Fatalf("empty VolumeSpec for mounted volume rejected: %v", err)
	}

	cases := map[string]struct {
		specs   []model.VolumeSpec
		wantSub string
	}{
		"invalid name": {
			specs:   []model.VolumeSpec{{Name: "Bad_Name"}},
			wantSub: "volumes:",
		},
		"duplicate spec": {
			specs:   []model.VolumeSpec{{Name: "uploads"}, {Name: "uploads"}},
			wantSub: "listed twice",
		},
		"unmounted volume": {
			specs:   []model.VolumeSpec{{Name: "typo"}},
			wantSub: "volume typo: not mounted by any container or cron job",
		},
		"invalid storage name": {
			specs:   []model.VolumeSpec{{Name: "uploads", Storage: "Bad Storage"}},
			wantSub: "volume uploads: storage:",
		},
		"invalid size": {
			specs:   []model.VolumeSpec{{Name: "uploads", SizeRaw: "1.5Gi"}},
			wantSub: "volume uploads: size:",
		},
		"mismatched size bytes": {
			specs:   []model.VolumeSpec{{Name: "uploads", SizeRaw: "10Gi", SizeBytes: 1 << 30}},
			wantSub: "volume uploads: size: size",
		},
		"negative size bytes": {
			specs:   []model.VolumeSpec{{Name: "uploads", SizeBytes: -1}},
			wantSub: "volume uploads: size: must be positive",
		},
		"sub-MiB size bytes without raw": {
			specs:   []model.VolumeSpec{{Name: "uploads", SizeBytes: 512}},
			wantSub: "volume uploads: size:",
		},
		"fractional size bytes without raw": {
			specs:   []model.VolumeSpec{{Name: "uploads", SizeBytes: 1_500_000}},
			wantSub: "volume uploads: size:",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := base(tc.specs...).Check()
			if err == nil {
				t.Fatalf("Check() succeeded, want error containing %q", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("Check() = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestAppStateCarriesVolumeSpecs(t *testing.T) {
	st := model.AppState{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Volumes:     []string{"uploads"},
		VolumeSpecs: []model.VolumeSpec{
			{Name: "uploads", Storage: "block", SizeRaw: "10Gi", SizeBytes: 10 << 30},
		},
	}
	if len(st.VolumeSpecs) != 1 || st.VolumeSpecs[0].SizeRaw != "10Gi" {
		t.Fatalf("unexpected AppState.VolumeSpecs: %+v", st.VolumeSpecs)
	}
}
