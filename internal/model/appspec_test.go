package model_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/model"
)

func testRegistryPKI(t *testing.T) (caPEM, adminCert, adminKey, nodeCert, nodeKey []byte) {
	t.Helper()
	now := time.Now().UTC()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	issue := func(serial int64, cn string) ([]byte, []byte) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		kDER, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kDER})
	}
	adminCert, adminKey = issue(2, "admin")
	nodeCert, nodeKey = issue(3, "node")
	return caPEM, adminCert, adminKey, nodeCert, nodeKey
}

func TestRegistryAuthValidationAndRedaction(t *testing.T) {
	t.Parallel()
	good := model.RegistryAuth{Server: "ghcr.io", Username: "bot", Password: "ghp_secret_value"}
	if err := good.Validate(); err != nil {
		t.Fatalf("good.Validate() = %v", err)
	}

	if s := good.String(); strings.Contains(s, "ghp_secret_value") {
		t.Fatalf("String() leaked password: %s", s)
	}
	if s := fmt.Sprintf("%#v", good); strings.Contains(s, "ghp_secret_value") {
		t.Fatalf("GoString() leaked password: %s", s)
	}
	jsonBytes, _ := json.Marshal(good)
	if strings.Contains(string(jsonBytes), "ghp_secret_value") {
		t.Fatalf("json.Marshal leaked password: %s", jsonBytes)
	}
	yamlBytes, _ := yaml.Marshal(good)
	if strings.Contains(string(yamlBytes), "ghp_secret_value") {
		t.Fatalf("yaml.Marshal leaked password: %s", yamlBytes)
	}
	var logBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&logBuf, nil)).Info("auth", "cred", good)
	if strings.Contains(logBuf.String(), "ghp_secret_value") {
		t.Fatalf("slog leaked password: %s", logBuf.String())
	}

	badCases := []model.RegistryAuth{
		{Server: "", Username: "u", Password: "p"},
		{Server: "https://ghcr.io", Username: "u", Password: "p"},
		{Server: "user:pass@ghcr.io", Username: "u", Password: "p"},
		{Server: "ghcr.io/path", Username: "u", Password: "p"},
		{Server: "ghcr.io?x=1", Username: "u", Password: "p"},
		{Server: "ghcr.io#frag", Username: "u", Password: "p"},
		{Server: "ghcr.io\x1b[31m", Username: "u", Password: "p"},
		{Server: strings.Repeat("a", 254), Username: "u", Password: "p"},
		{Server: "ghcr.io", Username: "", Password: "p"},
		{Server: "ghcr.io", Username: "a:b", Password: "p"},
		{Server: "ghcr.io", Username: "u", Password: ""},
		{Server: "ghcr.io", Username: "u", Password: "p\n"},
	}
	for _, tc := range badCases {
		if err := tc.Validate(); err == nil {
			t.Errorf("Validate(%+v) = nil, want error", tc)
		}
	}

	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		RegistryCredentials: []model.RegistryAuth{
			{Server: "GHCR.IO", Username: "a", Password: "p1"},
			{Server: "ghcr.io", Username: "b", Password: "p2"},
		},
	}
	if err := app.Check(); err == nil {
		t.Fatal("expected duplicate case-insensitive registry server error")
	}
}

func TestServerRegistryTLSValidationRolesAndRedaction(t *testing.T) {
	t.Parallel()
	caPEM, adminCert, adminKey, nodeCert, nodeKey := testRegistryPKI(t)
	good := &model.ServerRegistryTLS{
		Address:   "10.0.0.10:5000",
		CACert:    caPEM,
		AdminCert: adminCert,
		AdminKey:  adminKey,
		NodeCert:  nodeCert,
		NodeKey:   nodeKey,
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("good.Validate() = %v", err)
	}
	swapped := good.Clone()
	swapped.AdminCert, swapped.AdminKey = nodeCert, nodeKey
	if err := swapped.Validate(); err == nil {
		t.Fatal("expected Validate to reject node cert in AdminCert slot")
	}
	badAddr := good.Clone()
	badAddr.Address = "https://10.0.0.10:5000"
	if err := badAddr.Validate(); err == nil {
		t.Fatal("expected Validate to reject scheme in Address")
	}
	var nilTLS *model.ServerRegistryTLS
	if err := nilTLS.Validate(); err == nil {
		t.Fatal("expected Validate to reject nil")
	}
}

func TestAppSpecNormalizeCanonicalizesEmptyCollectionsForJSONEquality(t *testing.T) {
	t.Parallel()
	spec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.ContainerSpec{{
			Name:       "web",
			Image:      "nginx:1",
			Replicas:   1,
			Entrypoint: []string{},
			Command:    []string{},
			Env:        map[string]string{},
			Volumes:    []model.Volume{},
		}},
		Cron:            []model.CronSpec{},
		Routes:          []model.Route{},
		VolumeSpecs:     []model.VolumeSpec{},
		Secrets:         map[string]string{},
		PullCredentials: []model.PullCredentialSpec{},
	}
	norm := spec.Normalize()
	raw, err := json.Marshal(norm)
	if err != nil {
		t.Fatal(err)
	}
	var roundTripped model.AppSpec
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(norm, roundTripped.Normalize()) {
		t.Fatalf("normalized spec differs after JSON round-trip:\ngot  %+v\nwant %+v", roundTripped.Normalize(), norm)
	}
}
