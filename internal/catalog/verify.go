package catalog

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

var extraTrustedKey string

var embeddedTrustedKeys = map[string]string{
	"moostack-2026-01": "sEgZ6JOj8+UaHc4HzDpQwuFqbO0n7nIzk6ujLELF8sc=",
}

type Signature struct {
	KeyID     string `json:"key_id"`
	Signature string `json:"signature"`
}

func DefaultTrustedKeys() (map[string]ed25519.PublicKey, error) {
	out := make(map[string]ed25519.PublicKey, len(embeddedTrustedKeys)+1)
	for id, b64 := range embeddedTrustedKeys {
		pub, err := decodePublicKey(b64)
		if err != nil {
			return nil, fmt.Errorf("invalid embedded trusted key %q: %w", id, err)
		}
		out[id] = pub
	}
	if extraTrustedKey != "" {
		for entry := range strings.SplitSeq(extraTrustedKey, ",") {
			id, b64, ok := strings.Cut(strings.TrimSpace(entry), ":")
			if !ok || !isKeyID(id) {
				return nil, fmt.Errorf("invalid extra trusted key entry %q", entry)
			}
			if _, exists := out[id]; exists {
				return nil, fmt.Errorf("extra trusted key %q duplicates an existing key", id)
			}
			pub, err := decodePublicKey(b64)
			if err != nil {
				return nil, fmt.Errorf("invalid extra trusted key %q: %w", id, err)
			}
			out[id] = pub
		}
	}
	return out, nil
}

func decodePublicKey(b64 string) (ed25519.PublicKey, error) {
	raw, err := base64.StdEncoding.Strict().DecodeString(b64)
	if err != nil {
		return nil, err
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("expected %d-byte Ed25519 public key, got %d bytes", ed25519.PublicKeySize, len(raw))
	}
	return ed25519.PublicKey(raw), nil
}

func Sign(rawCatalog []byte, keyID string, priv ed25519.PrivateKey) ([]byte, error) {
	if !isKeyID(keyID) {
		return nil, fmt.Errorf("invalid key_id %q", keyID)
	}
	if len(priv) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("invalid Ed25519 private key length %d", len(priv))
	}
	sig := Signature{
		KeyID:     keyID,
		Signature: base64.StdEncoding.EncodeToString(ed25519.Sign(priv, rawCatalog)),
	}
	b, err := json.Marshal(sig)
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

func Verify(rawCatalog, rawSig []byte, trusted map[string]ed25519.PublicKey) (string, error) {
	if len(rawCatalog) == 0 {
		return "", errors.New("component catalog is empty")
	}
	if len(rawCatalog) > MaxCatalogBytes {
		return "", fmt.Errorf("component catalog exceeds maximum size of %d bytes", MaxCatalogBytes)
	}
	if len(rawSig) == 0 {
		return "", errors.New("catalog signature is empty")
	}
	if len(rawSig) > MaxSignatureBytes {
		return "", fmt.Errorf("catalog signature exceeds maximum size of %d bytes", MaxSignatureBytes)
	}
	var sig Signature
	if err := decodeStrictJSON(rawSig, &sig); err != nil {
		return "", fmt.Errorf("invalid catalog signature JSON: %w", err)
	}
	if !isKeyID(sig.KeyID) {
		return "", fmt.Errorf("invalid catalog signature key_id %q", sig.KeyID)
	}
	if strings.ContainsAny(sig.Signature, " \t\r\n") {
		return "", errors.New("invalid catalog signature encoding")
	}
	sigBytes, err := base64.StdEncoding.Strict().DecodeString(sig.Signature)
	if err != nil {
		return "", fmt.Errorf("invalid catalog signature encoding: %w", err)
	}
	if len(sigBytes) != ed25519.SignatureSize {
		return "", fmt.Errorf("invalid catalog signature length %d", len(sigBytes))
	}
	pub, ok := trusted[sig.KeyID]
	if !ok {
		return "", fmt.Errorf("unknown catalog signing key %q", sig.KeyID)
	}
	if len(pub) != ed25519.PublicKeySize {
		return "", fmt.Errorf("invalid trusted public key length for %q", sig.KeyID)
	}
	if !ed25519.Verify(pub, rawCatalog, sigBytes) {
		return "", fmt.Errorf("invalid catalog signature for key %q", sig.KeyID)
	}
	return sig.KeyID, nil
}

func isKeyID(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
