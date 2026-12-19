package registry

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/netip"
	"time"
)

const (
	ZotDir        = "/etc/moostack/zot"
	ZotCACert     = ZotDir + "/ca.crt"
	ZotCAKey      = ZotDir + "/ca.key"
	ZotServerCert = ZotDir + "/server.crt"
	ZotServerKey  = ZotDir + "/server.key"
	ZotNodeCert   = ZotDir + "/node.crt"
	ZotNodeKey    = ZotDir + "/node.key"
	ZotAdminCert  = ZotDir + "/admin.crt"
	ZotAdminKey   = ZotDir + "/admin.key"
)

type PKIFile struct {
	Path    string
	Content []byte
}

func (f PKIFile) String() string {
	return fmt.Sprintf("{Path:%s Content:%s}", f.Path, redactedPresence(f.Content))
}

func (f PKIFile) GoString() string {
	return fmt.Sprintf("registry.PKIFile{Path:%q, Content:%s}", f.Path, redactedPresence(f.Content))
}

func (f PKIFile) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("path", f.Path),
		slog.Bool("has_content", len(f.Content) > 0),
	)
}

type PKI struct {
	CACert     []byte
	CAKey      []byte
	ServerCert []byte
	ServerKey  []byte
	NodeCert   []byte
	NodeKey    []byte
	AdminCert  []byte
	AdminKey   []byte
}

func (p PKI) String() string {
	return fmt.Sprintf("{CACert:%dB CAKey:%s ServerCert:%dB ServerKey:%s NodeCert:%dB NodeKey:%s AdminCert:%dB AdminKey:%s}",
		len(p.CACert), redactedPresence(p.CAKey),
		len(p.ServerCert), redactedPresence(p.ServerKey),
		len(p.NodeCert), redactedPresence(p.NodeKey),
		len(p.AdminCert), redactedPresence(p.AdminKey))
}

func (p PKI) GoString() string {
	return fmt.Sprintf("registry.PKI{CACert:<%dB>, CAKey:%s, ServerCert:<%dB>, ServerKey:%s, NodeCert:<%dB>, NodeKey:%s, AdminCert:<%dB>, AdminKey:%s}",
		len(p.CACert), redactedPresence(p.CAKey),
		len(p.ServerCert), redactedPresence(p.ServerKey),
		len(p.NodeCert), redactedPresence(p.NodeKey),
		len(p.AdminCert), redactedPresence(p.AdminKey))
}

func (p PKI) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("ca_cert_bytes", len(p.CACert)),
		slog.Bool("has_ca_key", len(p.CAKey) > 0),
		slog.Int("server_cert_bytes", len(p.ServerCert)),
		slog.Bool("has_server_key", len(p.ServerKey) > 0),
		slog.Int("node_cert_bytes", len(p.NodeCert)),
		slog.Bool("has_node_key", len(p.NodeKey) > 0),
		slog.Int("admin_cert_bytes", len(p.AdminCert)),
		slog.Bool("has_admin_key", len(p.AdminKey) > 0),
	)
}

func (p PKI) Files() []PKIFile {
	return []PKIFile{
		{Path: ZotCACert, Content: bytes.Clone(p.CACert)},
		{Path: ZotCAKey, Content: bytes.Clone(p.CAKey)},
		{Path: ZotServerCert, Content: bytes.Clone(p.ServerCert)},
		{Path: ZotServerKey, Content: bytes.Clone(p.ServerKey)},
		{Path: ZotNodeCert, Content: bytes.Clone(p.NodeCert)},
		{Path: ZotNodeKey, Content: bytes.Clone(p.NodeKey)},
		{Path: ZotAdminCert, Content: bytes.Clone(p.AdminCert)},
		{Path: ZotAdminKey, Content: bytes.Clone(p.AdminKey)},
	}
}

func (p PKI) NodeTLS() TLS {
	return TLS{
		CACert:     bytes.Clone(p.CACert),
		ClientCert: bytes.Clone(p.NodeCert),
		ClientKey:  bytes.Clone(p.NodeKey),
	}
}

func (p PKI) AdminTLS() TLS {
	return TLS{
		CACert:     bytes.Clone(p.CACert),
		ClientCert: bytes.Clone(p.AdminCert),
		ClientKey:  bytes.Clone(p.AdminKey),
	}
}

type TLS struct {
	CACert     []byte
	ClientCert []byte
	ClientKey  []byte
}

func (t TLS) String() string {
	return fmt.Sprintf("{CACert:%dB ClientCert:%dB ClientKey:%s}",
		len(t.CACert), len(t.ClientCert), redactedPresence(t.ClientKey))
}

func (t TLS) GoString() string {
	return fmt.Sprintf("registry.TLS{CACert:<%dB>, ClientCert:<%dB>, ClientKey:%s}",
		len(t.CACert), len(t.ClientCert), redactedPresence(t.ClientKey))
}

func (t TLS) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("ca_cert_bytes", len(t.CACert)),
		slog.Int("client_cert_bytes", len(t.ClientCert)),
		slog.Bool("has_client_key", len(t.ClientKey) > 0),
	)
}

func (t TLS) Validate() error {
	_, err := t.clientConfig()
	return err
}

func (t TLS) ClientConfig() (*tls.Config, error) {
	return t.clientConfig()
}

func (t TLS) ValidateRole(role string) error {
	cfg, err := t.clientConfig()
	if err != nil {
		return err
	}
	if cfg.Certificates[0].Leaf.Subject.CommonName != role {
		return fmt.Errorf("registry client certificate CN %q doesn't match %q", cfg.Certificates[0].Leaf.Subject.CommonName, role)
	}
	return nil
}

func parseCACertPool(pemBytes []byte) (*x509.CertPool, error) {
	roots := x509.NewCertPool()
	rest := bytes.TrimSpace(pemBytes)
	count := 0
	for len(rest) > 0 {
		block, next := pem.Decode(rest)
		if block == nil || block.Type != "CERTIFICATE" {
			return nil, errors.New("registry CA certificate isn't valid PEM")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !cert.IsCA {
			return nil, errors.New("registry CA certificate isn't a valid CA")
		}
		roots.AddCert(cert)
		count++
		rest = bytes.TrimSpace(next)
	}
	if count == 0 {
		return nil, errors.New("registry CA certificate isn't valid PEM")
	}
	return roots, nil
}

func (t TLS) clientConfig() (*tls.Config, error) {
	if len(t.CACert) == 0 || len(t.ClientCert) == 0 || len(t.ClientKey) == 0 {
		return nil, errors.New("registry TLS credentials are incomplete")
	}
	roots, err := parseCACertPool(t.CACert)
	if err != nil {
		return nil, err
	}
	cert, err := tls.X509KeyPair(t.ClientCert, t.ClientKey)
	if err != nil {
		return nil, errors.New("registry client certificate and key aren't a valid pair")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, errors.New("registry client certificate isn't valid X.509")
	}
	if leaf.IsCA {
		return nil, errors.New("registry client certificate must not be a CA")
	}
	var intermediates *x509.CertPool
	if len(cert.Certificate) > 1 {
		intermediates = x509.NewCertPool()
		for _, der := range cert.Certificate[1:] {
			ic, err := x509.ParseCertificate(der)
			if err != nil {
				return nil, errors.New("registry client intermediate certificate isn't valid X.509")
			}
			intermediates.AddCert(ic)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return nil, errors.New("registry client certificate isn't valid for client auth under the registry CA")
	}
	cert.Leaf = leaf
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      roots,
		Certificates: []tls.Certificate{cert},
	}, nil
}

func redactedPresence(b []byte) string {
	if len(b) == 0 {
		return "<none>"
	}
	return "<redacted>"
}

const pkiValidityYears = 10

func GeneratePKI(private netip.Addr) (PKI, error) {
	if !private.IsValid() || private.Zone() != "" {
		return PKI{}, errors.New("registry private address isn't valid")
	}
	private = private.Unmap()
	if private.IsUnspecified() {
		return PKI{}, errors.New("registry private address isn't valid")
	}
	now := time.Now().UTC()
	notBefore := now.Add(-time.Hour)
	notAfter := now.AddDate(pkiValidityYears, 0, 0)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return PKI{}, fmt.Errorf("generating registry CA key: %w", err)
	}
	caSerial, err := randomSerial()
	if err != nil {
		return PKI{}, err
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "moostack-zot-ca"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return PKI{}, fmt.Errorf("creating registry CA certificate: %w", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return PKI{}, fmt.Errorf("parsing registry CA certificate: %w", err)
	}
	caCertPEM := encodeCertPEM(caDER)
	caKeyPEM, err := encodeECKeyPEM(caKey)
	if err != nil {
		return PKI{}, err
	}

	serverCertPEM, serverKeyPEM, err := issueLeaf(caCert, caKey, &x509.Certificate{
		Subject:               pkix.Name{CommonName: private.String()},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.IP(private.AsSlice())},
	})
	if err != nil {
		return PKI{}, fmt.Errorf("creating registry server certificate: %w", err)
	}

	nodeCertPEM, nodeKeyPEM, err := issueClientCert(caCert, caKey, "node", notBefore, notAfter)
	if err != nil {
		return PKI{}, fmt.Errorf("creating registry node certificate: %w", err)
	}

	adminCertPEM, adminKeyPEM, err := issueClientCert(caCert, caKey, "admin", notBefore, notAfter)
	if err != nil {
		return PKI{}, fmt.Errorf("creating registry admin certificate: %w", err)
	}

	return PKI{
		CACert:     caCertPEM,
		CAKey:      caKeyPEM,
		ServerCert: serverCertPEM,
		ServerKey:  serverKeyPEM,
		NodeCert:   nodeCertPEM,
		NodeKey:    nodeKeyPEM,
		AdminCert:  adminCertPEM,
		AdminKey:   adminKeyPEM,
	}, nil
}

func issueClientCert(ca *x509.Certificate, caKey *ecdsa.PrivateKey, commonName string, notBefore, notAfter time.Time) ([]byte, []byte, error) {
	return issueLeaf(ca, caKey, &x509.Certificate{
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	})
}

func issueLeaf(ca *x509.Certificate, caKey *ecdsa.PrivateKey, tmpl *x509.Certificate) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, err
	}
	tmpl.SerialNumber = serial
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := encodeECKeyPEM(key)
	if err != nil {
		return nil, nil, err
	}
	return encodeCertPEM(der), keyPEM, nil
}

var maxSerial = new(big.Int).Lsh(big.NewInt(1), 128)

func randomSerial() (*big.Int, error) {
	for {
		n, err := rand.Int(rand.Reader, maxSerial)
		if err != nil {
			return nil, fmt.Errorf("generating certificate serial: %w", err)
		}
		if n.Sign() > 0 {
			return n, nil
		}
	}
}

func encodeCertPEM(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func encodeECKeyPEM(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("encoding private key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), nil
}
