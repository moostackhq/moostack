package registry_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/moostackhq/moostack/internal/registry"
)

func TestAssembleIndexWithTransportMergesArchitectures(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(ggcrregistry.New())
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	writeLayout := func(arch string) string {
		dir := filepath.Join(t.TempDir(), arch)
		img, err := random.Image(512, 1)
		if err != nil {
			t.Fatal(err)
		}
		lp, err := layout.Write(dir, mutate.IndexMediaType(empty.Index, types.OCIImageIndex))
		if err != nil {
			t.Fatal(err)
		}
		if err := lp.AppendImage(img); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	amdDigest, err := registry.PushWithTransport(t.Context(), map[string]string{"amd64": writeLayout("amd64")}, u.Host, "acme/prod/app/web", http.DefaultTransport, nil)
	if err != nil {
		t.Fatalf("push amd64: %v", err)
	}
	armDigest, err := registry.PushWithTransport(t.Context(), map[string]string{"arm64": writeLayout("arm64")}, u.Host, "acme/prod/app/web", http.DefaultTransport, nil)
	if err != nil {
		t.Fatalf("push arm64: %v", err)
	}

	idxDigest, err := registry.AssembleIndexWithTransport(t.Context(), u.Host, "acme/prod/app/web", map[string]string{
		"amd64": amdDigest,
		"arm64": armDigest,
	}, http.DefaultTransport)
	if err != nil {
		t.Fatalf("AssembleIndexWithTransport: %v", err)
	}
	if len(idxDigest) != 64 {
		t.Fatalf("unexpected index digest %q", idxDigest)
	}

	ref, err := name.ParseReference(u.Host + "/acme/prod/app/web@sha256:" + idxDigest)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := remote.Index(ref, remote.WithTransport(http.DefaultTransport))
	if err != nil {
		t.Fatalf("remote.Index: %v", err)
	}
	im, err := idx.IndexManifest()
	if err != nil {
		t.Fatal(err)
	}
	if len(im.Manifests) != 2 {
		t.Fatalf("manifest count = %d, want 2", len(im.Manifests))
	}
	seenArch := map[string]bool{}
	for _, m := range im.Manifests {
		if m.Platform != nil {
			seenArch[m.Platform.Architecture] = true
		}
	}
	if !seenArch["amd64"] || !seenArch["arm64"] {
		t.Fatalf("assembled index missing arches: %v", seenArch)
	}
}
