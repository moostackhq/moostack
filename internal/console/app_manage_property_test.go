package console

import (
	"maps"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/moostackhq/moostack/internal/model"
)

func TestKeyValueLinesRoundTripProperty(t *testing.T) {
	t.Parallel()

	keyGen := rapid.StringMatching(`[A-Za-z_][A-Za-z0-9_]{0,16}`)
	valGen := rapid.OneOf(
		rapid.String(),
		rapid.Just("-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\nKEY=VALUE\n-----END CERTIFICATE-----\n"),
		rapid.Just("\"quoted\"\nline2=bar\r\nline3\\baz"),
		rapid.Just("plain=value with spaces"),
		rapid.Just(""),
		rapid.Just("a\rb\nc"),
	)

	rapid.Check(t, func(t *rapid.T) {
		env := rapid.MapOfN(keyGen, valGen, 1, 12).Draw(t, "env")
		encoded := formatKeyValueLines(env)

		decoded, err := parseKeyValueLines(encoded)
		if err != nil {
			t.Fatalf("parseKeyValueLines failed on %q: %v", encoded, err)
		}
		if !maps.Equal(decoded, env) {
			t.Fatalf("round-trip mismatch:\n got: %#v\nwant: %#v\nencoded:\n%s", decoded, env, encoded)
		}

		browserEncoded := strings.ReplaceAll(encoded, "\n", "\r\n")
		decodedCRLF, err := parseKeyValueLines(browserEncoded)
		if err != nil {
			t.Fatalf("parseKeyValueLines(CRLF) failed: %v", err)
		}
		if !maps.Equal(decodedCRLF, env) {
			t.Fatalf("CRLF round-trip mismatch:\n got: %#v\nwant: %#v", decodedCRLF, env)
		}
	})
}

func TestEditImagePreservesMultilineEnvVars(t *testing.T) {
	t.Parallel()

	cert := "-----BEGIN CERTIFICATE-----\nLINE1\nFOO=BAR\n-----END CERTIFICATE-----\n"
	orig := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "web",
		Containers: []model.ContainerSpec{{
			Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1,
			Env: map[string]string{
				"TLS_CERT":   cert,
				"QUOTED":     `"already quoted"`,
				"PLAIN":      "hello=world",
				"CR_PRESENT": "a\rb",
			},
		}},
	}

	form := formValuesFromSpec(orig, 3, 2)
	form.Image = "nginx:1.28"
	form.Env = strings.ReplaceAll(form.Env, "\n", "\r\n")

	updated, _, err := buildAppSpecFromForm(form, "", "", &orig)
	if err != nil {
		t.Fatalf("buildAppSpecFromForm: %v", err)
	}
	if updated.Containers[0].Image != "nginx:1.28" {
		t.Fatalf("image = %q, want nginx:1.28", updated.Containers[0].Image)
	}
	if !maps.Equal(updated.Containers[0].Env, orig.Containers[0].Env) {
		t.Fatalf("env corrupted across image edit:\n got: %#v\nwant: %#v", updated.Containers[0].Env, orig.Containers[0].Env)
	}
}
