package model_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	mathrand "math/rand/v2"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/model"
)

func testStorageCertPEM(t *testing.T, cn string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestStorageProviderSpecCloneAndEffectiveOptions(t *testing.T) {
	spec := model.StorageProviderSpec{
		Name:      "cloud",
		Versioned: true,
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "region", Kind: model.StorageOptionString, Default: "eu-1", Required: true},
			{Name: "endpoint", Kind: model.StorageOptionURL},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "tier", Kind: model.StorageOptionEnum, Default: "nvme", Allowed: []string{"nvme", "hdd"}},
			{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", DefaultSecretKey: "CLOUD_TOKEN", Required: true, Prompt: "Cloud API token"},
		},
		Volume: model.VolumeCapabilities{
			Movable: true,
			Resize:  model.ResizeOnline,
			Bounds: model.VolumeSizeBounds{
				DefaultSize: "10Gi",
				MinUnits:    10,
				MaxUnits:    10000,
				UnitRule:    model.SizeUnitGB,
			},
			OptionOverrides: []model.VolumeOptionOverride{
				{
					Option: "tier",
					Value:  "hdd",
					Bounds: model.VolumeSizeBounds{
						DefaultSize: "40Gi",
						MinUnits:    40,
						MaxUnits:    40000,
						UnitRule:    model.SizeUnitGB,
					},
				},
			},
		},
	}

	cloned := spec.Clone()
	cloned.ProviderOptions[0].Default = "mutated"
	cloned.BackendOptions[0].Allowed[0] = "mutated"
	cloned.Credentials[0].Name = "mutated"
	cloned.Volume.OptionOverrides[0].Bounds.DefaultSize = "99Gi"

	if spec.ProviderOptions[0].Default != "eu-1" {
		t.Errorf("Clone aliased ProviderOptions: %+v", spec.ProviderOptions)
	}
	if spec.BackendOptions[0].Allowed[0] != "nvme" {
		t.Errorf("Clone aliased BackendOptions.Allowed: %+v", spec.BackendOptions)
	}
	if spec.Credentials[0].Name != "token" {
		t.Errorf("Clone aliased Credentials: %+v", spec.Credentials)
	}
	if spec.Volume.OptionOverrides[0].Bounds.DefaultSize != "40Gi" {
		t.Errorf("Clone aliased OptionOverrides: %+v", spec.Volume.OptionOverrides)
	}

	rawProv := map[string]string{"endpoint": "https://api.example.test"}
	effProv := spec.EffectiveProviderOptions(rawProv)
	if !reflect.DeepEqual(effProv, map[string]string{"region": "eu-1", "endpoint": "https://api.example.test"}) {
		t.Errorf("EffectiveProviderOptions = %v", effProv)
	}
	if _, mutated := rawProv["region"]; mutated {
		t.Error("EffectiveProviderOptions mutated input map")
	}

	effDefault := spec.EffectiveBackendOptions(nil)
	if !reflect.DeepEqual(effDefault, map[string]string{"tier": "nvme", "fs": "ext4"}) {
		t.Errorf("EffectiveBackendOptions(nil) = %v", effDefault)
	}
	effHDD := spec.EffectiveBackendOptions(map[string]string{"tier": "hdd"})
	if !reflect.DeepEqual(effHDD, map[string]string{"tier": "hdd", "fs": "ext4"}) {
		t.Errorf("EffectiveBackendOptions(hdd) = %v", effHDD)
	}

	capsDefault := spec.VolumeCapabilitiesFor(nil)
	if capsDefault.Bounds.DefaultSize != "10Gi" || capsDefault.Bounds.MinUnits != 10 || capsDefault.Bounds.MaxUnits != 10000 {
		t.Errorf("VolumeCapabilitiesFor(nil) = %+v", capsDefault)
	}
	capsHDD := spec.VolumeCapabilitiesFor(map[string]string{"tier": "hdd"})
	if capsHDD.Bounds.DefaultSize != "40Gi" || capsHDD.Bounds.MinUnits != 40 || capsHDD.Bounds.MaxUnits != 40000 {
		t.Errorf("VolumeCapabilitiesFor(hdd) = %+v", capsHDD)
	}
	capsEmpty := spec.VolumeCapabilitiesFor(map[string]string{"tier": ""})
	if capsEmpty.Bounds.DefaultSize != "10Gi" || capsEmpty.Bounds.MinUnits != 10 {
		t.Errorf("VolumeCapabilitiesFor(empty tier) = %+v, want default nvme bounds", capsEmpty)
	}

	defaultMatchSpec := spec.Clone()
	defaultMatchSpec.Volume.OptionOverrides = []model.VolumeOptionOverride{
		{
			Option: "tier",
			Value:  "nvme",
			Bounds: model.VolumeSizeBounds{DefaultSize: "20Gi", MinUnits: 20, MaxUnits: 2000, UnitRule: model.SizeUnitGiB},
		},
	}
	capsDefaultOverride := defaultMatchSpec.VolumeCapabilitiesFor(nil)
	if capsDefaultOverride.Bounds.DefaultSize != "20Gi" || capsDefaultOverride.Bounds.MinUnits != 20 || capsDefaultOverride.Bounds.UnitRule != model.SizeUnitGiB {
		t.Errorf("VolumeCapabilitiesFor(nil) with default-matching override = %+v", capsDefaultOverride)
	}
}

func TestStorageOptionSpecValidateValue(t *testing.T) {
	cert1 := testStorageCertPEM(t, "ca-1")
	cert2 := testStorageCertPEM(t, "ca-2")
	certWithHeaders := strings.Replace(cert1, "-----BEGIN CERTIFICATE-----\n", "-----BEGIN CERTIFICATE-----\nProc-Type: 4,ENCRYPTED\n\n", 1)
	invalidDERCert := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not-valid-der")}))
	urlPrefix := "https://api.example.test/"

	for name, tc := range map[string]struct {
		spec    model.StorageOptionSpec
		val     string
		wantErr bool
		noLeak  string
	}{
		"string optional empty": {
			spec: model.StorageOptionSpec{Name: "zone", Kind: model.StorageOptionString},
			val:  "",
		},
		"string required empty": {
			spec:    model.StorageOptionSpec{Name: "zone", Kind: model.StorageOptionString, Required: true},
			val:     "",
			wantErr: true,
		},
		"string valid": {
			spec: model.StorageOptionSpec{Name: "zone", Kind: model.StorageOptionString, Required: true},
			val:  "eu-west-1",
		},
		"enum valid": {
			spec: model.StorageOptionSpec{Name: "fs", Kind: model.StorageOptionEnum, Allowed: []string{"ext4", "xfs"}},
			val:  "xfs",
		},
		"enum invalid": {
			spec:    model.StorageOptionSpec{Name: "fs", Kind: model.StorageOptionEnum, Allowed: []string{"ext4", "xfs"}},
			val:     "btrfs",
			wantErr: true,
		},
		"enum optional empty": {
			spec: model.StorageOptionSpec{Name: "fs", Kind: model.StorageOptionEnum, Allowed: []string{"ext4", "xfs"}},
			val:  "",
		},
		"url valid": {
			spec: model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:  "https://api.example.test/v1",
		},
		"url exact 2048 accepted": {
			spec: model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:  urlPrefix + strings.Repeat("a", 2048-len(urlPrefix)),
		},
		"url exact 2049 refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     urlPrefix + strings.Repeat("a", 2049-len(urlPrefix)),
			wantErr: true,
		},
		"url optional empty": {
			spec: model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:  "",
		},
		"url http refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "http://api.example.test/v1",
			wantErr: true,
		},
		"url userinfo refused without leaking secret": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://user:topsecret99@api.example.test/v1",
			wantErr: true,
			noLeak:  "topsecret99",
		},
		"url query refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v1?a=1",
			wantErr: true,
		},
		"url empty query refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v1?",
			wantErr: true,
		},
		"url fragment refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v1#frag",
			wantErr: true,
		},
		"url empty fragment refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v1#",
			wantErr: true,
		},
		"url empty query and fragment refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v1?#",
			wantErr: true,
		},
		"url empty host refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://:443",
			wantErr: true,
		},
		"url space refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v 1",
			wantErr: true,
		},
		"url nul refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v\x001",
			wantErr: true,
		},
		"url newline refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v1\n",
			wantErr: true,
		},
		"url tab refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v\t1",
			wantErr: true,
		},
		"url del refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/v\x7f1",
			wantErr: true,
		},
		"url non-ascii refused": {
			spec:    model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL},
			val:     "https://api.example.test/caf\u00e9",
			wantErr: true,
		},
		"pem single valid": {
			spec: model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:  cert1,
		},
		"pem bundle valid": {
			spec: model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:  cert1 + cert2,
		},
		"pem bundle with whitespace valid": {
			spec: model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:  "\n  " + cert1 + "\n\n" + cert2 + " \t\n",
		},
		"pem whitespace only refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     "   \n\t ",
			wantErr: true,
		},
		"pem invalid": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     "not-a-pem",
			wantErr: true,
		},
		"pem cert plus private key refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     cert1 + "\n-----BEGIN PRIVATE KEY-----\nMIIFAKEKEY\n-----END PRIVATE KEY-----\n",
			wantErr: true,
		},
		"pem cert plus malformed block refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     cert1 + "\n-----BEGIN CERTIFICATE-----\nNOTBASE64!!!\n-----END CERTIFICATE-----\n",
			wantErr: true,
		},
		"pem cert plus invalid der refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     cert1 + invalidDERCert,
			wantErr: true,
		},
		"pem cert plus trailing text refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     cert1 + "\ntrailing garbage",
			wantErr: true,
		},
		"pem leading garbage plus cert refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     "leading garbage\n" + cert1,
			wantErr: true,
		},
		"pem unclosed begin before valid cert refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     "-----BEGIN CERTIFICATE-----\n" + cert1,
			wantErr: true,
		},
		"pem headers refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     certWithHeaders,
			wantErr: true,
		},
		"pem over 64KiB certificates refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     strings.Repeat(cert1, (64<<10)/len(cert1)+2),
			wantErr: true,
		},
		"pem over 256KiB raw text refused": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM},
			val:     strings.Repeat(" ", 4*(64<<10)+1) + cert1,
			wantErr: true,
		},
		"pem required empty": {
			spec:    model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM, Required: true},
			val:     "",
			wantErr: true,
		},
		"unknown kind": {
			spec:    model.StorageOptionSpec{Name: "x", Kind: model.StorageOptionKind(99)},
			val:     "abc",
			wantErr: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.spec.ValidateValue(tc.val)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ValidateValue(%q) = nil, want error", tc.val)
				}
				if tc.noLeak != "" && strings.Contains(err.Error(), tc.noLeak) {
					t.Errorf("ValidateValue leaked %q in error: %v", tc.noLeak, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ValidateValue(%q) = %v, want nil", tc.val, err)
			}
		})
	}
}

func TestVolumeCapabilitiesCheckSize(t *testing.T) {
	parse := func(raw string) int64 {
		n, err := model.ParseVolumeSize(raw)
		if err != nil {
			t.Fatalf("ParseVolumeSize(%q): %v", raw, err)
		}
		return n
	}

	anyCaps := model.VolumeCapabilities{
		Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi", UnitRule: model.SizeUnitAny},
	}
	for _, raw := range []string{"1Mi", "512Mi", "1Gi", "100Ti"} {
		if err := anyCaps.CheckSize("data", "local", raw, parse(raw)); err != nil {
			t.Errorf("SizeUnitAny CheckSize(%s): %v", raw, err)
		}
	}

	gbOrGiB := model.VolumeCapabilities{
		Bounds: model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 10, MaxUnits: 10000, UnitRule: model.SizeUnitGBOrGiB},
	}
	for _, raw := range []string{"10G", "10Gi", "100G", "100Gi", "10000G", "10000Gi", "1T", "10T", "1Ti", "9Ti", "10240Mi", "10000M"} {
		if err := gbOrGiB.CheckSize("data", "block", raw, parse(raw)); err != nil {
			t.Errorf("SizeUnitGBOrGiB valid CheckSize(%s): %v", raw, err)
		}
	}
	for _, raw := range []string{"9G", "9Gi", "10001G", "10001Gi", "10Ti", "11T", "10500Mi", "10500M"} {
		err := gbOrGiB.CheckSize("data", "block", raw, parse(raw))
		var ve *model.ValidationError
		if !errors.As(err, &ve) || ve.Field != model.FieldVolumeSize || ve.Target != "data" {
			t.Errorf("SizeUnitGBOrGiB invalid CheckSize(%s) = %v, want FieldVolumeSize target=data", raw, err)
		}
	}

	gibOnly := model.VolumeCapabilities{
		Bounds: model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 1, MaxUnits: 16384, UnitRule: model.SizeUnitGiB},
	}
	for _, raw := range []string{"1Gi", "10Gi", "1Ti", "16Ti"} {
		if err := gibOnly.CheckSize("data", "fast", raw, parse(raw)); err != nil {
			t.Errorf("SizeUnitGiB valid CheckSize(%s): %v", raw, err)
		}
	}
	for _, raw := range []string{"10G", "1T", "1500Mi", "17Ti"} {
		err := gibOnly.CheckSize("data", "fast", raw, parse(raw))
		var ve *model.ValidationError
		if !errors.As(err, &ve) || ve.Field != model.FieldVolumeSize || ve.Target != "data" {
			t.Errorf("SizeUnitGiB invalid CheckSize(%s) = %v, want FieldVolumeSize", raw, err)
		}
	}

	gbOnly := model.VolumeCapabilities{
		Bounds: model.VolumeSizeBounds{DefaultSize: "40G", MinUnits: 40, MaxUnits: 40000, UnitRule: model.SizeUnitGB},
	}
	for _, raw := range []string{"40G", "100G", "1T", "40T", "40000M"} {
		if err := gbOnly.CheckSize("data", "hdd", raw, parse(raw)); err != nil {
			t.Errorf("SizeUnitGB valid CheckSize(%s): %v", raw, err)
		}
	}
	for _, raw := range []string{"40Gi", "1Ti", "39G", "40001G", "40500M"} {
		err := gbOnly.CheckSize("data", "hdd", raw, parse(raw))
		var ve *model.ValidationError
		if !errors.As(err, &ve) || ve.Field != model.FieldVolumeSize || ve.Target != "data" {
			t.Errorf("SizeUnitGB invalid CheckSize(%s) = %v, want FieldVolumeSize", raw, err)
		}
	}

	for name, caps := range map[string]model.VolumeCapabilities{
		"any":      anyCaps,
		"gbOrGiB":  gbOrGiB,
		"gibOnly":  gibOnly,
		"gbOnly":   gbOnly,
		"unknown+": {Bounds: model.VolumeSizeBounds{UnitRule: model.SizeUnitRule(99)}},
		"unknown-": {Bounds: model.VolumeSizeBounds{UnitRule: model.SizeUnitRule(-1)}},
	} {
		for _, sz := range []int64{0, -1, -(1 << 30)} {
			err := caps.CheckSize("data", "blk", "", sz)
			var ve *model.ValidationError
			if !errors.As(err, &ve) || ve.Field != model.FieldVolumeSize || ve.Target != "data" {
				t.Errorf("%s CheckSize(%d) = %v, want FieldVolumeSize", name, sz, err)
			}
		}
	}
	for _, rule := range []model.SizeUnitRule{model.SizeUnitRule(99), model.SizeUnitRule(-1)} {
		caps := model.VolumeCapabilities{Bounds: model.VolumeSizeBounds{MinUnits: 1, MaxUnits: 100, UnitRule: rule}}
		err := caps.CheckSize("data", "blk", "1Gi", 1<<30)
		var ve *model.ValidationError
		if !errors.As(err, &ve) || ve.Field != model.FieldVolumeSize || ve.Target != "data" {
			t.Errorf("unknown rule %d CheckSize(1Gi) = %v, want FieldVolumeSize", rule, err)
		}
	}

	if err := gbOrGiB.CheckSize("data", "block", "", 10<<30); err != nil {
		t.Errorf("SizeUnitGBOrGiB sizeRaw=\"\" 10Gi: %v", err)
	}
	if err := gbOrGiB.CheckSize("data", "block", "", 10*1_000_000_000); err != nil {
		t.Errorf("SizeUnitGBOrGiB sizeRaw=\"\" 10G: %v", err)
	}
	if err := gibOnly.CheckSize("data", "fast", "", 4<<30); err != nil {
		t.Errorf("SizeUnitGiB sizeRaw=\"\" 4Gi: %v", err)
	}
	if err := gbOnly.CheckSize("data", "hdd", "", 40*1_000_000_000); err != nil {
		t.Errorf("SizeUnitGB sizeRaw=\"\" 40G: %v", err)
	}
	if err := anyCaps.CheckSize("data", "local", "", 512<<20); err != nil {
		t.Errorf("SizeUnitAny sizeRaw=\"\" 512Mi: %v", err)
	}

	minOnly := model.VolumeCapabilities{Bounds: model.VolumeSizeBounds{MinUnits: 1000, UnitRule: model.SizeUnitGiB}}
	if err := minOnly.CheckSize("data", "fast", "1000Gi", 1000<<30); err != nil {
		t.Errorf("minOnly valid: %v", err)
	}
	if err := minOnly.CheckSize("data", "fast", "999Gi", 999<<30); err == nil || !strings.Contains(err.Error(), "at least 1,000 GiB") {
		t.Errorf("minOnly under = %v, want 'at least 1,000 GiB'", err)
	}

	maxOnly := model.VolumeCapabilities{Bounds: model.VolumeSizeBounds{MaxUnits: 1000000, UnitRule: model.SizeUnitGB}}
	if err := maxOnly.CheckSize("data", "hdd", "1G", 1_000_000_000); err != nil {
		t.Errorf("maxOnly valid: %v", err)
	}
	if err := maxOnly.CheckSize("data", "hdd", "1000001G", 1_000_001*1_000_000_000); err == nil || !strings.Contains(err.Error(), "at most 1,000,000 GB") {
		t.Errorf("maxOnly over = %v, want 'at most 1,000,000 GB'", err)
	}

	unbounded := model.VolumeCapabilities{Bounds: model.VolumeSizeBounds{UnitRule: model.SizeUnitGiB}}
	if err := unbounded.CheckSize("data", "fast", "1Gi", 1<<30); err != nil {
		t.Errorf("unbounded valid: %v", err)
	}
	if err := unbounded.CheckSize("data", "fast", "1500Mi", 1500<<20); err == nil || !strings.Contains(err.Error(), "(GiB)") {
		t.Errorf("unbounded non-whole GiB = %v, want error naming (GiB)", err)
	}
	if err := gbOnly.CheckSize("data", "hdd", "39G", 39*1_000_000_000); err == nil || !strings.Contains(err.Error(), "40 GB to 40,000 GB") {
		t.Errorf("grouped bounds error = %v, want '40 GB to 40,000 GB'", err)
	}
}

func TestStorageSecretHashCanonicalAndCollisionFree(t *testing.T) {
	if got := model.StorageSecretHash(nil); got != "" {
		t.Errorf("StorageSecretHash(nil) = %q, want empty", got)
	}
	if got := model.StorageSecretHash(map[string]string{}); got != "" {
		t.Errorf("StorageSecretHash(empty) = %q, want empty", got)
	}

	sum := sha256.Sum256([]byte("5:token=3:abc\n"))
	want := hex.EncodeToString(sum[:8])
	if got := model.StorageSecretHash(map[string]string{"token": "abc"}); got != want {
		t.Errorf("StorageSecretHash({token:abc}) = %q, want %q", got, want)
	}

	h1 := model.StorageSecretHash(map[string]string{"access_key": "k1", "secret_key": "s1"})
	h2 := model.StorageSecretHash(map[string]string{"secret_key": "s1", "access_key": "k1"})
	if h1 == "" || len(h1) != 16 || h1 != h2 {
		t.Errorf("order independence failed: h1=%q h2=%q", h1, h2)
	}

	pairs := [][2]map[string]string{
		{{"a": "b=c"}, {"a=b": "c"}},
		{{"a": "1\nb=2"}, {"a": "1", "b": "2"}},
		{{"ab": "c"}, {"a": "bc"}},
		{{"a": "1"}, {"a": "2"}},
	}
	for i, pair := range pairs {
		left := model.StorageSecretHash(pair[0])
		right := model.StorageSecretHash(pair[1])
		if left == right {
			t.Errorf("pair %d collided: %v vs %v -> %q", i, pair[0], pair[1], left)
		}
	}
}

func TestStorageProviderRedactsCredentialsSummarizesPEMAndClones(t *testing.T) {
	const secretVal = "super-secret-api-token-98765"
	const secretKey = "API_TOKEN"
	const pemBody = "MIIDFAKECERTIFICATEPAYLOAD1234567890"
	caPEM := "-----BEGIN CERTIFICATE-----\n" + pemBody + "\n-----END CERTIFICATE-----\n"
	wantPEMSummary := fmt.Sprintf("<PEM %d B>", len(caPEM))

	p := model.StorageProvider{
		Name:    "cloud",
		Version: "v2.0.0",
		Options: map[string]string{
			"endpoint": "https://api.example.test/v1",
			"ca":       caPEM,
		},
		SecretHash:  "0123456789abcdef",
		Credentials: map[string]string{secretKey: secretVal},
		Backends: []model.StorageBackend{
			{Name: "fast", Options: map[string]string{"fs": "ext4"}},
		},
	}
	cfg := model.StorageConfig{
		Default:   "fast",
		Providers: []model.StorageProvider{p},
	}

	for name, out := range map[string]string{
		"String":      p.String(),
		"GoString":    p.GoString(),
		"fmt %v":      fmt.Sprintf("%v", p),
		"fmt %+v":     fmt.Sprintf("%+v", p),
		"fmt %#v":     fmt.Sprintf("%#v", p),
		"ptr fmt %+v": fmt.Sprintf("%+v", &p),
		"ptr fmt %#v": fmt.Sprintf("%#v", &p),
		"cfg fmt %+v": fmt.Sprintf("%+v", cfg),
		"cfg fmt %#v": fmt.Sprintf("%#v", cfg),
	} {
		if strings.Contains(out, secretVal) || strings.Contains(out, secretKey) {
			t.Errorf("%s leaked credentials: %s", name, out)
		}
		if strings.Contains(out, pemBody) || strings.Contains(out, "BEGIN CERTIFICATE") {
			t.Errorf("%s dumped raw PEM: %s", name, out)
		}
		if !strings.Contains(out, wantPEMSummary) {
			t.Errorf("%s missing PEM summary %q: %s", name, wantPEMSummary, out)
		}
	}

	bPEM := model.StorageBackend{Name: "tls-bk", Options: map[string]string{"ca": caPEM, "fs": "ext4"}}
	for name, out := range map[string]string{
		"backend String":   bPEM.String(),
		"backend GoString": bPEM.GoString(),
	} {
		if strings.Contains(out, pemBody) || strings.Contains(out, "BEGIN CERTIFICATE") {
			t.Errorf("%s dumped raw PEM: %s", name, out)
		}
		if !strings.Contains(out, wantPEMSummary) {
			t.Errorf("%s missing PEM summary %q: %s", name, wantPEMSummary, out)
		}
	}
	var bTextBuf, bJSONBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&bTextBuf, nil)).Info("backend", "b", bPEM)
	slog.New(slog.NewJSONHandler(&bJSONBuf, nil)).Info("backend", "b", bPEM)
	for label, out := range map[string]string{"backend slog text": bTextBuf.String(), "backend slog json": bJSONBuf.String()} {
		if strings.Contains(out, pemBody) || strings.Contains(out, "BEGIN CERTIFICATE") {
			t.Errorf("%s dumped raw PEM: %s", label, out)
		}
		if !strings.Contains(out, wantPEMSummary) {
			t.Errorf("%s missing PEM summary %q: %s", label, wantPEMSummary, out)
		}
	}
	bClone := bPEM.Clone()
	bClone.Options["fs"] = "mutated"
	if bPEM.Options["fs"] != "ext4" {
		t.Errorf("StorageBackend.Clone aliased Options: %+v", bPEM.Options)
	}

	var textBuf, jsonBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&textBuf, nil)).Info("reconcile", "provider", p, "config", cfg)
	slog.New(slog.NewJSONHandler(&jsonBuf, nil)).Info("reconcile", "provider", p, "config", cfg)
	for label, out := range map[string]string{"slog text": textBuf.String(), "slog json": jsonBuf.String()} {
		if strings.Contains(out, secretVal) || strings.Contains(out, secretKey) {
			t.Errorf("%s leaked credentials: %s", label, out)
		}
		if strings.Contains(out, pemBody) || strings.Contains(out, "BEGIN CERTIFICATE") {
			t.Errorf("%s dumped raw PEM: %s", label, out)
		}
		if !strings.Contains(out, wantPEMSummary) {
			t.Errorf("%s missing PEM summary %q: %s", label, wantPEMSummary, out)
		}
	}

	var nilProv *model.StorageProvider
	var nilCfg *model.StorageConfig
	var nilBkd *model.StorageBackend
	var nilTextBuf, nilJSONBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&nilTextBuf, nil)).Info("nil", "p", nilProv, "c", nilCfg, "b", nilBkd)
	slog.New(slog.NewJSONHandler(&nilJSONBuf, nil)).Info("nil", "p", nilProv, "c", nilCfg, "b", nilBkd)
	for label, out := range map[string]string{"nil slog text": nilTextBuf.String(), "nil slog json": nilJSONBuf.String()} {
		if strings.Contains(out, "!PANIC") {
			t.Errorf("%s panicked on typed-nil storage values: %s", label, out)
		}
	}

	rawJSON, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("json.Marshal(StorageProvider): %v", err)
	}
	if strings.Contains(string(rawJSON), secretVal) || strings.Contains(string(rawJSON), secretKey) || strings.Contains(string(rawJSON), "Credentials") {
		t.Errorf("json.Marshal(StorageProvider) serialized credentials: %s", rawJSON)
	}
	rawYAML, err := yaml.Marshal(p)
	if err != nil {
		t.Fatalf("yaml.Marshal(StorageProvider): %v", err)
	}
	if strings.Contains(string(rawYAML), secretVal) || strings.Contains(string(rawYAML), secretKey) || strings.Contains(string(rawYAML), "credentials") {
		t.Errorf("yaml.Marshal(StorageProvider) serialized credentials: %s", rawYAML)
	}
	cfgJSON, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal(StorageConfig): %v", err)
	}
	if strings.Contains(string(cfgJSON), secretVal) || strings.Contains(string(cfgJSON), secretKey) || strings.Contains(string(cfgJSON), "Credentials") {
		t.Errorf("json.Marshal(StorageConfig) serialized credentials: %s", cfgJSON)
	}
	cfgYAML, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatalf("yaml.Marshal(StorageConfig): %v", err)
	}
	if strings.Contains(string(cfgYAML), secretVal) || strings.Contains(string(cfgYAML), secretKey) || strings.Contains(string(cfgYAML), "credentials") {
		t.Errorf("yaml.Marshal(StorageConfig) serialized credentials: %s", cfgYAML)
	}

	field, ok := reflect.TypeFor[model.StorageProvider]().FieldByName("Credentials")
	if !ok {
		t.Fatal("StorageProvider missing Credentials field")
	}
	if field.Tag.Get("json") != "-" || field.Tag.Get("yaml") != "-" {
		t.Errorf("Credentials tags = json:%q yaml:%q, want \"-\"", field.Tag.Get("json"), field.Tag.Get("yaml"))
	}

	if got := fmt.Sprintf("%v", nilProv); got != "<nil>" {
		t.Errorf("nil *StorageProvider fmt = %q, want <nil>", got)
	}

	nilCreds := model.StorageProvider{Name: "local"}
	if !strings.Contains(nilCreds.String(), "Credentials:<none>") || !strings.Contains(nilCreds.GoString(), "Credentials:nil") {
		t.Errorf("nil Credentials formatting = %s / %s", nilCreds.String(), nilCreds.GoString())
	}
	emptyCreds := model.StorageProvider{Name: "local", Credentials: map[string]string{}}
	if !strings.Contains(emptyCreds.String(), "Credentials:<none>") || !strings.Contains(emptyCreds.GoString(), "Credentials:map[string]string{}") {
		t.Errorf("empty Credentials formatting = %s / %s", emptyCreds.String(), emptyCreds.GoString())
	}

	cloned := p.Clone()
	cloned.Options["endpoint"] = "mutated"
	cloned.Credentials[secretKey] = "mutated"
	cloned.Backends[0].Name = "mutated"
	cloned.Backends[0].Options["fs"] = "mutated"
	if p.Options["endpoint"] != "https://api.example.test/v1" || p.Credentials[secretKey] != secretVal || p.Backends[0].Name != "fast" || p.Backends[0].Options["fs"] != "ext4" {
		t.Errorf("Clone aliased original StorageProvider: %+v", p)
	}
}

func TestStorageStateClonesAreIndependent(t *testing.T) {
	bk := model.StorageBackendState{
		Name:    "fast",
		Options: map[string]string{"fs": "ext4"},
		Ready:   true,
		InUseBy: []string{"acme/main/shop/data"},
	}
	bkClone := bk.Clone()
	bkClone.Options["fs"] = "xfs"
	bkClone.InUseBy[0] = "mutated"
	if bk.Options["fs"] != "ext4" || bk.InUseBy[0] != "acme/main/shop/data" {
		t.Errorf("StorageBackendState.Clone aliased original: %+v", bk)
	}

	ps := model.StorageProviderState{
		Name:       "cloud",
		Version:    "v1.0.0",
		Options:    map[string]string{"endpoint": "https://api.example.test/v1"},
		SecretHash: "0123456789abcdef",
		Ready:      true,
		InUseBy:    []string{"acme/main/shop/data"},
		Backends:   []model.StorageBackendState{bk},
	}
	psClone := ps.Clone()
	psClone.Options["endpoint"] = "mutated"
	psClone.InUseBy[0] = "mutated"
	psClone.Backends[0].Name = "mutated"
	psClone.Backends[0].Options["fs"] = "mutated"
	psClone.Backends[0].InUseBy[0] = "mutated"
	if ps.Options["endpoint"] != "https://api.example.test/v1" ||
		ps.InUseBy[0] != "acme/main/shop/data" ||
		ps.Backends[0].Name != "fast" ||
		ps.Backends[0].Options["fs"] != "ext4" ||
		ps.Backends[0].InUseBy[0] != "acme/main/shop/data" {
		t.Errorf("StorageProviderState.Clone aliased original: %+v", ps)
	}
}

func FuzzStorageOptionValidateValue(f *testing.F) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		f.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "fuzz-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		f.Fatal(err)
	}
	validPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))

	for _, seed := range []string{
		"",
		"ext4",
		"https://api.example.test/v1",
		"https://api.example.test/v1?",
		"https://api.example.test/v1#",
		"https://user:secret@api.example.test/v1",
		"http://api.example.test/v1",
		validPEM,
		validPEM + "\n-----BEGIN PRIVATE KEY-----\nMIIFAKE\n-----END PRIVATE KEY-----\n",
		validPEM + "\ntrailing",
		"   \n\t",
	} {
		f.Add(seed)
	}

	allowed := []string{"ext4", "xfs"}
	f.Fuzz(func(t *testing.T, val string) {
		urlSpec := model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL}
		if err := urlSpec.ValidateValue(val); err == nil && val != "" {
			if len(val) > 2048 || !strings.HasPrefix(val, "https://") || strings.ContainsAny(val, "@?#") {
				t.Fatalf("URL accepted invalid value %q", val)
			}
			for _, r := range val {
				if r < 0x21 || r > 0x7e {
					t.Fatalf("URL accepted control/non-ASCII rune %U in %q", r, val)
				}
			}
			u, perr := url.Parse(val)
			if perr != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
				t.Fatalf("URL accepted unparseable or invalid parsed URL %q: %+v, %v", val, u, perr)
			}
		}

		pemSpec := model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM}
		if err := pemSpec.ValidateValue(val); err == nil && val != "" {
			blocks := 0
			for rest := bytes.TrimSpace([]byte(val)); len(rest) > 0; rest = bytes.TrimSpace(rest) {
				if !bytes.HasPrefix(rest, []byte("-----BEGIN ")) {
					t.Fatalf("PEM accepted non-PEM prefix in %q", val)
				}
				var block *pem.Block
				block, rest = pem.Decode(rest)
				if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) > 0 {
					t.Fatalf("PEM accepted non-certificate or headered block: %+v", block)
				}
				if _, xerr := x509.ParseCertificate(block.Bytes); xerr != nil {
					t.Fatalf("PEM accepted invalid x509 cert: %v", xerr)
				}
				blocks++
			}
			if blocks == 0 || strings.Count(val, "-----BEGIN ") != blocks {
				t.Fatalf("PEM accepted block count mismatch (%d) in %q", blocks, val)
			}
		}

		enumSpec := model.StorageOptionSpec{Name: "fs", Kind: model.StorageOptionEnum, Allowed: allowed}
		if err := enumSpec.ValidateValue(val); err == nil && val != "" {
			if !slices.Contains(allowed, val) {
				t.Fatalf("Enum accepted %q not in %v", val, allowed)
			}
		}

		reqSpec := model.StorageOptionSpec{Name: "req", Kind: model.StorageOptionString, Required: true}
		if val == "" && reqSpec.ValidateValue(val) == nil {
			t.Fatal("Required string accepted empty value")
		}

		unknownSpec := model.StorageOptionSpec{Name: "unk", Kind: model.StorageOptionKind(99)}
		if val != "" && unknownSpec.ValidateValue(val) == nil {
			t.Fatalf("Unknown kind accepted non-empty %q", val)
		}
	})
}

func TestPropertyStorageOptionSpecValidateValue(t *testing.T) {
	rng := mathrand.New(mathrand.NewPCG(42, 7))
	certs := []string{
		testStorageCertPEM(t, "prop-1"),
		testStorageCertPEM(t, "prop-2"),
		testStorageCertPEM(t, "prop-3"),
	}
	urlSpec := model.StorageOptionSpec{Name: "endpoint", Kind: model.StorageOptionURL}
	pemSpec := model.StorageOptionSpec{Name: "ca", Kind: model.StorageOptionPEM}
	enumSpec := model.StorageOptionSpec{Name: "fs", Kind: model.StorageOptionEnum, Allowed: []string{"ext4", "xfs", "btrfs"}}

	alpha := "abcdefghijklmnopqrstuvwxyz0123456789-._~/"
	for i := range 200 {
		pathLen := rng.IntN(2100)
		var sb strings.Builder
		sb.WriteString("https://api.example.test/")
		for range pathLen {
			sb.WriteByte(alpha[rng.IntN(len(alpha))])
		}
		candidate := sb.String()
		wantOK := len(candidate) <= 2048
		if err := urlSpec.ValidateValue(candidate); (err == nil) != wantOK {
			t.Fatalf("iter %d: len=%d ValidateValue = %v, wantOK=%t", i, len(candidate), err, wantOK)
		}

		badChars := []string{"?", "#", "@", " ", "\n", "\t", "\x00", "\x7f", "é"}
		inj := badChars[rng.IntN(len(badChars))]
		base := "https://api.example.test/v1"
		if err := urlSpec.ValidateValue(base + inj); err == nil {
			t.Fatalf("iter %d: ValidateValue accepted injected %q", i, inj)
		}
		secret := fmt.Sprintf("sec%08x", rng.Uint32())
		if err := urlSpec.ValidateValue("https://u:" + secret + "@api.example.test/v1"); err == nil || strings.Contains(err.Error(), secret) {
			t.Fatalf("iter %d: userinfo check failed or leaked secret: %v", i, err)
		}
	}

	for i := range 100 {
		n := 1 + rng.IntN(3)
		var bundle strings.Builder
		for range n {
			bundle.WriteString(strings.Repeat("\n", rng.IntN(3)))
			bundle.WriteString(certs[rng.IntN(len(certs))])
		}
		if err := pemSpec.ValidateValue(bundle.String()); err != nil {
			t.Fatalf("iter %d: valid %d-cert bundle rejected: %v", i, n, err)
		}
		corruptions := []string{
			bundle.String() + "\n-----BEGIN PRIVATE KEY-----\nMIIFAKE\n-----END PRIVATE KEY-----\n",
			bundle.String() + "\ntrailing-text",
			"leading-text\n" + bundle.String(),
			bundle.String() + "\n-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
		}
		if err := pemSpec.ValidateValue(corruptions[rng.IntN(len(corruptions))]); err == nil {
			t.Fatalf("iter %d: corrupted PEM bundle accepted", i)
		}
	}

	for i := range 100 {
		v := fmt.Sprintf("val-%d", rng.IntN(50))
		if err := enumSpec.ValidateValue(v); err == nil {
			t.Fatalf("iter %d: enum accepted unlisted %q", i, v)
		}
		okVal := enumSpec.Allowed[rng.IntN(len(enumSpec.Allowed))]
		if err := enumSpec.ValidateValue(okVal); err != nil {
			t.Fatalf("iter %d: enum rejected allowed %q: %v", i, okVal, err)
		}
	}
}

func TestPropertyVolumeCapabilitiesCheckSize(t *testing.T) {
	rng := mathrand.New(mathrand.NewPCG(101, 9))
	rules := []model.SizeUnitRule{model.SizeUnitAny, model.SizeUnitGBOrGiB, model.SizeUnitGiB, model.SizeUnitGB}
	for i := range 400 {
		rule := rules[rng.IntN(len(rules))]
		minU := int64(rng.IntN(50))
		maxU := int64(0)
		if rng.IntN(3) != 0 {
			maxU = minU + int64(rng.IntN(500))
		}
		caps := model.VolumeCapabilities{
			Bounds: model.VolumeSizeBounds{MinUnits: minU, MaxUnits: maxU, UnitRule: rule},
		}

		var sizeRaw string
		var sizeBytes int64
		switch rng.IntN(6) {
		case 0:
			sizeBytes = -int64(rng.IntN(1000))
		case 1:
			n := int64(1 + rng.IntN(600))
			sizeRaw = fmt.Sprintf("%dGi", n)
			sizeBytes = n << 30
		case 2:
			n := int64(1 + rng.IntN(600))
			sizeRaw = fmt.Sprintf("%dG", n)
			sizeBytes = n * 1_000_000_000
		case 3:
			n := int64(1 + rng.IntN(3000))
			sizeRaw = fmt.Sprintf("%dMi", n)
			sizeBytes = n << 20
		case 4:
			n := int64(1 + rng.IntN(3000))
			sizeRaw = fmt.Sprintf("%dM", n)
			sizeBytes = n * 1_000_000
		case 5:
			n := int64(1 + rng.IntN(600))
			if rng.IntN(2) == 0 {
				sizeBytes = n << 30
			} else {
				sizeBytes = n * 1_000_000_000
			}
		}

		wantOK := true
		if sizeBytes <= 0 {
			wantOK = false
		} else if rule != model.SizeUnitAny {
			isBin := strings.HasSuffix(sizeRaw, "Mi") || strings.HasSuffix(sizeRaw, "Gi") || strings.HasSuffix(sizeRaw, "Ti")
			isDec := strings.HasSuffix(sizeRaw, "M") || strings.HasSuffix(sizeRaw, "G") || strings.HasSuffix(sizeRaw, "T")
			var unit int64
			switch rule {
			case model.SizeUnitGBOrGiB:
				unit = 1_000_000_000
				if isBin || (sizeRaw == "" && sizeBytes%(1<<30) == 0) {
					unit = 1 << 30
				}
			case model.SizeUnitGiB:
				unit = 1 << 30
				if isDec {
					wantOK = false
				}
			case model.SizeUnitGB:
				unit = 1_000_000_000
				if isBin {
					wantOK = false
				}
			}
			if wantOK {
				if sizeBytes%unit != 0 {
					wantOK = false
				} else {
					units := sizeBytes / unit
					if (minU > 0 && units < minU) || (maxU > 0 && units > maxU) {
						wantOK = false
					}
				}
			}
		}

		err := caps.CheckSize("data", "blk", sizeRaw, sizeBytes)
		if (err == nil) != wantOK {
			t.Fatalf("iter %d: rule=%d min=%d max=%d raw=%q bytes=%d -> err=%v, wantOK=%t", i, rule, minU, maxU, sizeRaw, sizeBytes, err, wantOK)
		}
		if err != nil {
			var ve *model.ValidationError
			if !errors.As(err, &ve) || ve.Field != model.FieldVolumeSize || ve.Target != "data" {
				t.Fatalf("iter %d: err %v is not FieldVolumeSize for data", i, err)
			}
		}
	}
}

func TestPropertyVolumeCapabilitiesFor(t *testing.T) {
	rng := mathrand.New(mathrand.NewPCG(202, 11))
	optNames := []string{"tier", "fs", "zone"}
	optVals := []string{"a", "b", "c"}
	for i := range 200 {
		baseBounds := model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 10, MaxUnits: 100, UnitRule: model.SizeUnitGiB}
		var bSpecs []model.StorageOptionSpec
		for _, n := range optNames {
			def := ""
			if rng.IntN(2) == 0 {
				def = optVals[rng.IntN(len(optVals))]
			}
			bSpecs = append(bSpecs, model.StorageOptionSpec{Name: n, Kind: model.StorageOptionEnum, Default: def, Allowed: slices.Clone(optVals)})
		}
		var overrides []model.VolumeOptionOverride
		for j := range 1 + rng.IntN(4) {
			overrides = append(overrides, model.VolumeOptionOverride{
				Option: optNames[rng.IntN(len(optNames))],
				Value:  optVals[rng.IntN(len(optVals))],
				Bounds: model.VolumeSizeBounds{DefaultSize: fmt.Sprintf("%dGi", 20+j*10), MinUnits: int64(20 + j*10), MaxUnits: 500, UnitRule: model.SizeUnitGiB},
			})
		}
		spec := model.StorageProviderSpec{
			Name:           "cloud",
			BackendOptions: bSpecs,
			Volume: model.VolumeCapabilities{
				Movable:         true,
				Resize:          model.ResizeOnline,
				Bounds:          baseBounds,
				OptionOverrides: overrides,
			},
		}

		raw := map[string]string{}
		for _, n := range optNames {
			switch rng.IntN(3) {
			case 0:
			case 1:
				raw[n] = ""
			case 2:
				raw[n] = optVals[rng.IntN(len(optVals))]
			}
		}
		rawSnap := make(map[string]string, len(raw))
		for k, v := range raw {
			rawSnap[k] = v
		}

		got := spec.VolumeCapabilitiesFor(raw)
		if !reflect.DeepEqual(raw, rawSnap) {
			t.Fatalf("iter %d: VolumeCapabilitiesFor mutated caller map", i)
		}

		eff := map[string]string{}
		for k, v := range raw {
			if v != "" {
				eff[k] = v
			}
		}
		for _, sp := range bSpecs {
			if sp.Default != "" && eff[sp.Name] == "" {
				eff[sp.Name] = sp.Default
			}
		}
		wantBounds := baseBounds
		for _, ov := range overrides {
			if eff[ov.Option] == ov.Value {
				wantBounds = ov.Bounds
			}
		}
		if got.Bounds != wantBounds {
			t.Fatalf("iter %d: got bounds %+v, want %+v (eff=%v)", i, got.Bounds, wantBounds, eff)
		}
		got.OptionOverrides[0].Option = "mutated"
		if spec.Volume.OptionOverrides[0].Option == "mutated" {
			t.Fatalf("iter %d: VolumeCapabilitiesFor aliased spec OptionOverrides", i)
		}
	}
}

func TestPropertyStorageSecretHash(t *testing.T) {
	rng := mathrand.New(mathrand.NewPCG(303, 13))
	alphabet := []byte("abc012:= \n")
	randStr := func(maxLen int) string {
		n := rng.IntN(maxLen + 1)
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rng.IntN(len(alphabet))]
		}
		return string(b)
	}

	seen := map[string]map[string]string{}
	for i := range 300 {
		nKeys := 1 + rng.IntN(4)
		m := make(map[string]string, nKeys)
		for range nKeys {
			m[randStr(6)] = randStr(8)
		}
		h1 := model.StorageSecretHash(m)
		if len(h1) != 16 {
			t.Fatalf("iter %d: hash %q length != 16", i, h1)
		}
		if _, err := hex.DecodeString(h1); err != nil {
			t.Fatalf("iter %d: hash %q is not hex: %v", i, h1, err)
		}
		mCopy := make(map[string]string, len(m))
		for k, v := range m {
			mCopy[k] = v
		}
		if h2 := model.StorageSecretHash(mCopy); h1 != h2 {
			t.Fatalf("iter %d: non-deterministic hash %q vs %q", i, h1, h2)
		}
		if prev, ok := seen[h1]; ok && !reflect.DeepEqual(prev, m) {
			t.Fatalf("iter %d: hash collision %q between %q and %q", i, h1, prev, m)
		}
		seen[h1] = m
	}
}
