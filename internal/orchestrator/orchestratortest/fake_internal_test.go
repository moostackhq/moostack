package orchestratortest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/netip"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestFakeDeployClonesVolumeSpecs(t *testing.T) {
	f := &Fake{}
	specs := []model.VolumeSpec{{Name: "data", Storage: "local", SizeBytes: 1 << 30, SizeRaw: "1Gi"}}
	app := model.App{
		Project: "acme", Environment: "main", Name: "volapp",
		Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
		VolumeSpecs: specs,
	}
	if err := f.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	specs[0].Storage = "mutated"
	f.mu.Lock()
	got := f.apps[app.Ref()].VolumeSpecs[0].Storage
	f.mu.Unlock()
	if got != "local" {
		t.Fatalf("stored VolumeSpecs[0].Storage = %q after caller mutation, want local", got)
	}
}

func TestFakeAddNodeStripsRegistryTLSBeforeStoring(t *testing.T) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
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
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "node"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	f := &Fake{}
	err = f.AddNode(t.Context(), Host{}, model.Node{
		Name:           "node1",
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
		RegistryTLS: &model.RegistryTLS{
			CACert:     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
			ClientCert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
			ClientKey:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}),
		},
	}, func(orchestrator.Progress) {})
	if err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	f.mu.Lock()
	stored := f.nodes["node1"].RegistryTLS
	f.mu.Unlock()
	if stored != nil {
		t.Fatal("Fake.AddNode retained RegistryTLS in stored node")
	}
}
