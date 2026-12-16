package registry_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/registry"
)

func parseCert(t *testing.T, data []byte) *x509.Certificate {
	t.Helper()
	block, rest := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) != 0 {
		t.Fatalf("expected single CERTIFICATE PEM block, got %v", block)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return cert
}

func parseECKey(t *testing.T, data []byte) *ecdsa.PrivateKey {
	t.Helper()
	block, rest := pem.Decode(data)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 {
		t.Fatalf("expected single private key PEM block, got %v", block)
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("ParseECPrivateKey: %v", err)
	}
	if key.Curve != elliptic.P256() {
		t.Fatalf("curve = %v, want P-256", key.Curve)
	}
	return key
}

func TestGeneratePKI(t *testing.T) {
	t.Parallel()
	for name, bad := range map[string]netip.Addr{
		"zero":          {},
		"unspecified":   netip.MustParseAddr("0.0.0.0"),
		"mapped unspec": netip.MustParseAddr("::ffff:0.0.0.0"),
		"unspec v6":     netip.MustParseAddr("::"),
		"zoned v6":      netip.MustParseAddr("fe80::1%eth0"),
	} {
		if _, err := registry.GeneratePKI(bad); err == nil {
			t.Errorf("GeneratePKI(%s=%v) succeeded, want error", name, bad)
		}
	}

	now := time.Now()
	ip := netip.MustParseAddr("10.0.1.2")
	pki, err := registry.GeneratePKI(ip)
	if err != nil {
		t.Fatalf("GeneratePKI: %v", err)
	}

	ca := parseCert(t, pki.CACert)
	caKey := parseECKey(t, pki.CAKey)
	srv := parseCert(t, pki.ServerCert)
	srvKey := parseECKey(t, pki.ServerKey)
	node := parseCert(t, pki.NodeCert)
	nodeKey := parseECKey(t, pki.NodeKey)
	adm := parseCert(t, pki.AdminCert)
	admKey := parseECKey(t, pki.AdminKey)

	certs := map[string]*x509.Certificate{"ca": ca, "server": srv, "node": node, "admin": adm}
	keys := map[string]*ecdsa.PrivateKey{"ca": caKey, "server": srvKey, "node": nodeKey, "admin": admKey}
	seenSerials := map[string]bool{}
	seenKeys := map[string]bool{}
	for name, cert := range certs {
		if cert.SerialNumber == nil || cert.SerialNumber.Sign() <= 0 {
			t.Errorf("%s: non-positive serial %v", name, cert.SerialNumber)
		}
		if seenSerials[cert.SerialNumber.String()] {
			t.Errorf("%s: duplicate serial %v", name, cert.SerialNumber)
		}
		seenSerials[cert.SerialNumber.String()] = true

		if cert.NotBefore.After(now) {
			t.Errorf("%s: NotBefore %v is in the future", name, cert.NotBefore)
		}
		minEnd := now.AddDate(10, 0, 0).Add(-time.Minute)
		maxEnd := now.AddDate(10, 0, 0).Add(time.Minute)
		if cert.NotAfter.Before(minEnd) || cert.NotAfter.After(maxEnd) {
			t.Errorf("%s: NotAfter %v not ~10 years from %v", name, cert.NotAfter, now)
		}

		pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
		if !ok || pub.Curve != elliptic.P256() {
			t.Errorf("%s: public key %T, want ECDSA P-256", name, cert.PublicKey)
		}
		k := keys[name]
		if !pub.Equal(&k.PublicKey) {
			t.Errorf("%s: cert public key doesn't match private key", name)
		}
		kb, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		if seenKeys[string(kb)] {
			t.Errorf("%s: reused private key", name)
		}
		seenKeys[string(kb)] = true
	}

	if !ca.IsCA || !ca.BasicConstraintsValid || ca.MaxPathLen != 0 || !ca.MaxPathLenZero {
		t.Errorf("CA constraints = IsCA:%t Basic:%t MaxPathLen:%d Zero:%t", ca.IsCA, ca.BasicConstraintsValid, ca.MaxPathLen, ca.MaxPathLenZero)
	}
	if ca.KeyUsage != x509.KeyUsageCertSign|x509.KeyUsageCRLSign {
		t.Errorf("CA KeyUsage = %v, want CertSign|CRLSign", ca.KeyUsage)
	}
	if err := ca.CheckSignatureFrom(ca); err != nil {
		t.Errorf("CA self-signature: %v", err)
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pki.CACert) {
		t.Fatal("AppendCertsFromPEM(CACert) failed")
	}

	if srv.IsCA || !srv.BasicConstraintsValid {
		t.Errorf("server constraints = IsCA:%t Basic:%t", srv.IsCA, srv.BasicConstraintsValid)
	}
	if !slices.Equal(srv.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}) {
		t.Errorf("server ExtKeyUsage = %v, want [ServerAuth]", srv.ExtKeyUsage)
	}
	if len(srv.DNSNames) != 0 || len(srv.IPAddresses) != 1 || !srv.IPAddresses[0].Equal(net.ParseIP("10.0.1.2")) {
		t.Errorf("server SANs = DNS:%v IP:%v, want IP:[10.0.1.2]", srv.DNSNames, srv.IPAddresses)
	}
	if _, err := srv.Verify(x509.VerifyOptions{Roots: roots, DNSName: "10.0.1.2", KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err != nil {
		t.Errorf("server verify for 10.0.1.2: %v", err)
	}
	if _, err := srv.Verify(x509.VerifyOptions{Roots: roots, DNSName: "10.0.1.3", KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err == nil {
		t.Error("server verified for wrong IP 10.0.1.3")
	}
	if _, err := srv.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err == nil {
		t.Error("server verified for ClientAuth")
	}

	for wantCN, cert := range map[string]*x509.Certificate{"node": node, "admin": adm} {
		if cert.IsCA || !cert.BasicConstraintsValid {
			t.Errorf("%s constraints = IsCA:%t Basic:%t", wantCN, cert.IsCA, cert.BasicConstraintsValid)
		}
		if cert.Subject.CommonName != wantCN {
			t.Errorf("%s CN = %q, want %q", wantCN, cert.Subject.CommonName, wantCN)
		}
		if !slices.Equal(cert.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}) {
			t.Errorf("%s ExtKeyUsage = %v, want [ClientAuth]", wantCN, cert.ExtKeyUsage)
		}
		if len(cert.DNSNames) != 0 || len(cert.IPAddresses) != 0 {
			t.Errorf("%s SANs = DNS:%v IP:%v, want none", wantCN, cert.DNSNames, cert.IPAddresses)
		}
		if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
			t.Errorf("%s ClientAuth verify: %v", wantCN, err)
		}
		if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err == nil {
			t.Errorf("%s verified for ServerAuth", wantCN)
		}
	}

	if _, err := tls.X509KeyPair(pki.ServerCert, pki.ServerKey); err != nil {
		t.Errorf("server keypair: %v", err)
	}
	if err := pki.NodeTLS().Validate(); err != nil {
		t.Errorf("NodeTLS.Validate: %v", err)
	}
	if err := pki.AdminTLS().Validate(); err != nil {
		t.Errorf("AdminTLS.Validate: %v", err)
	}
	if !bytes.Equal(pki.NodeTLS().ClientCert, pki.NodeCert) || !bytes.Equal(pki.NodeTLS().ClientKey, pki.NodeKey) {
		t.Error("NodeTLS doesn't match node cert/key")
	}
	if !bytes.Equal(pki.AdminTLS().ClientCert, pki.AdminCert) || !bytes.Equal(pki.AdminTLS().ClientKey, pki.AdminKey) {
		t.Error("AdminTLS doesn't match admin cert/key")
	}
	origCA := bytes.Clone(pki.CACert)
	origNodeKey := bytes.Clone(pki.NodeKey)
	origAdminKey := bytes.Clone(pki.AdminKey)
	nTLS := pki.NodeTLS()
	nTLS.CACert[0] ^= 0xff
	nTLS.ClientKey[0] ^= 0xff
	aTLS := pki.AdminTLS()
	aTLS.ClientKey[0] ^= 0xff
	fs := pki.Files()
	fs[1].Content[0] ^= 0xff
	if !bytes.Equal(pki.CACert, origCA) || !bytes.Equal(pki.NodeKey, origNodeKey) || !bytes.Equal(pki.AdminKey, origAdminKey) {
		t.Error("PKI accessors aliased backing slices")
	}

	files := pki.Files()
	wantPaths := []string{
		registry.ZotCACert,
		registry.ZotCAKey,
		registry.ZotServerCert,
		registry.ZotServerKey,
		registry.ZotNodeCert,
		registry.ZotNodeKey,
		registry.ZotAdminCert,
		registry.ZotAdminKey,
	}
	if len(files) != len(wantPaths) {
		t.Fatalf("Files() len = %d, want %d", len(files), len(wantPaths))
	}
	for i, wantPath := range wantPaths {
		if files[i].Path != wantPath {
			t.Errorf("Files()[%d].Path = %q, want %q", i, files[i].Path, wantPath)
		}
		if len(files[i].Content) == 0 {
			t.Errorf("Files()[%d] (%s) is empty", i, wantPath)
		}
	}
}

func TestGeneratePKIUnmapsIPv4MappedIPv6(t *testing.T) {
	t.Parallel()
	mapped := netip.MustParseAddr("::ffff:10.0.1.2")
	pki, err := registry.GeneratePKI(mapped)
	if err != nil {
		t.Fatalf("GeneratePKI: %v", err)
	}
	srv := parseCert(t, pki.ServerCert)
	if len(srv.IPAddresses) != 1 || len(srv.IPAddresses[0]) != net.IPv4len || !srv.IPAddresses[0].Equal(net.ParseIP("10.0.1.2")) {
		t.Errorf("server IPAddresses = %v, want 4-byte 10.0.1.2", srv.IPAddresses)
	}
}

func TestPKIAndTLSRedactPrivateKeys(t *testing.T) {
	t.Parallel()
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		t.Fatal(err)
	}
	nodeTLS := pki.NodeTLS()
	adminTLS := pki.AdminTLS()
	keyFile := registry.PKIFile{Path: registry.ZotAdminKey, Content: pki.AdminKey}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	logger.Info("check", "pki", pki, "node", nodeTLS, "admin", adminTLS, "file", keyFile)

	rendered := strings.Join([]string{
		fmt.Sprintf("%v", pki),
		fmt.Sprintf("%+v", pki),
		fmt.Sprintf("%#v", pki),
		fmt.Sprintf("%v", nodeTLS),
		fmt.Sprintf("%+v", nodeTLS),
		fmt.Sprintf("%#v", nodeTLS),
		fmt.Sprintf("%v", adminTLS),
		fmt.Sprintf("%+v", adminTLS),
		fmt.Sprintf("%#v", adminTLS),
		fmt.Sprintf("%v", keyFile),
		fmt.Sprintf("%+v", keyFile),
		fmt.Sprintf("%#v", keyFile),
		logBuf.String(),
	}, "\n")

	for name, secret := range map[string][]byte{
		"ca.key":     pki.CAKey,
		"server.key": pki.ServerKey,
		"node.key":   pki.NodeKey,
		"admin.key":  pki.AdminKey,
	} {
		if strings.Contains(rendered, "PRIVATE KEY") {
			t.Fatalf("rendered output leaked PRIVATE KEY marker:\n%s", rendered)
		}
		lines := strings.Split(strings.TrimSpace(string(secret)), "\n")
		if len(lines) < 3 {
			t.Fatalf("unexpected PEM for %s", name)
		}
		if strings.Contains(rendered, lines[1]) ||
			strings.Contains(rendered, fmt.Sprintf("%v", secret)) ||
			strings.Contains(rendered, base64.StdEncoding.EncodeToString(secret)) {
			t.Fatalf("rendered output leaked %s body", name)
		}
	}
	if !strings.Contains(fmt.Sprintf("%v", keyFile), "<redacted>") || !strings.Contains(fmt.Sprintf("%v", nodeTLS), "<redacted>") {
		t.Fatalf("PKIFile or TLS was not redacted: %v / %v", keyFile, nodeTLS)
	}
}

func TestTLSValidateRefusesInvalidCredentialsWithoutLeakingKey(t *testing.T) {
	t.Parallel()
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		t.Fatal(err)
	}
	otherPKI, err := registry.GeneratePKI(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		t.Fatal(err)
	}
	ca := parseCert(t, pki.CACert)
	caKey := parseECKey(t, pki.CAKey)
	expKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	expDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber:          big.NewInt(99),
		Subject:               pkix.Name{CommonName: "node"},
		NotBefore:             time.Now().Add(-2 * time.Hour),
		NotAfter:              time.Now().Add(-time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}, ca, &expKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	expKeyDER, err := x509.MarshalECPrivateKey(expKey)
	if err != nil {
		t.Fatal(err)
	}
	expCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: expDER})
	expKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: expKeyDER})

	sentinel := "SUPER-SECRET-PRIVATE-KEY-SENTINEL"
	cases := map[string]registry.TLS{
		"empty":              {},
		"missing ca":         {ClientCert: pki.AdminCert, ClientKey: pki.AdminKey},
		"missing cert":       {CACert: pki.CACert, ClientKey: pki.AdminKey},
		"missing key":        {CACert: pki.CACert, ClientCert: pki.AdminCert},
		"bad ca":             {CACert: []byte("not-a-cert"), ClientCert: pki.AdminCert, ClientKey: []byte(sentinel)},
		"trailing ca bytes":  {CACert: append(bytes.Clone(pki.CACert), []byte("garbage")...), ClientCert: pki.AdminCert, ClientKey: pki.AdminKey},
		"leaf as ca":         {CACert: pki.NodeCert, ClientCert: pki.NodeCert, ClientKey: pki.NodeKey},
		"bad key":            {CACert: pki.CACert, ClientCert: pki.AdminCert, ClientKey: []byte(sentinel)},
		"mismatched":         {CACert: pki.CACert, ClientCert: pki.AdminCert, ClientKey: pki.NodeKey},
		"wrong ca":           {CACert: otherPKI.CACert, ClientCert: pki.AdminCert, ClientKey: pki.AdminKey},
		"server cert":        {CACert: pki.CACert, ClientCert: pki.ServerCert, ClientKey: pki.ServerKey},
		"ca cert as client":  {CACert: pki.CACert, ClientCert: pki.CACert, ClientKey: pki.CAKey},
		"expired client":     {CACert: pki.CACert, ClientCert: expCertPEM, ClientKey: expKeyPEM},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := tc.Validate()
			if err == nil {
				t.Fatal("Validate() succeeded, want error")
			}
			if strings.Contains(err.Error(), sentinel) || strings.Contains(err.Error(), "PRIVATE KEY") {
				t.Errorf("error leaked secret: %v", err)
			}
		})
	}
	if err := pki.NodeTLS().ValidateRole("node"); err != nil {
		t.Errorf("NodeTLS.ValidateRole(node): %v", err)
	}
	if err := pki.AdminTLS().ValidateRole("admin"); err != nil {
		t.Errorf("AdminTLS.ValidateRole(admin): %v", err)
	}
	if err := pki.NodeTLS().ValidateRole("admin"); err == nil {
		t.Error("NodeTLS.ValidateRole(admin) succeeded, want error")
	}
	if err := pki.AdminTLS().ValidateRole("node"); err == nil {
		t.Error("AdminTLS.ValidateRole(node) succeeded, want error")
	}
}

func FuzzTLSValidate(f *testing.F) {
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(pki.CACert, pki.NodeCert, pki.NodeKey)
	f.Add([]byte(""), []byte(""), []byte(""))
	f.Add([]byte("-----BEGIN CERTIFICATE-----\n"), []byte("bad"), []byte("SECRET-KEY-FUZZ"))
	f.Fuzz(func(t *testing.T, ca, cert, key []byte) {
		tlsCfg := registry.TLS{CACert: ca, ClientCert: cert, ClientKey: key}
		err := tlsCfg.Validate()
		if err != nil && len(key) >= 16 && strings.Contains(err.Error(), string(key)) {
			t.Fatalf("Validate error leaked key bytes: %v", err)
		}
		if err == nil {
			if len(ca) == 0 || len(cert) == 0 || len(key) == 0 {
				t.Fatal("Validate accepted empty field")
			}
			if _, kpErr := tls.X509KeyPair(cert, key); kpErr != nil {
				t.Fatalf("Validate accepted invalid keypair: %v", kpErr)
			}
		}
	})
}
