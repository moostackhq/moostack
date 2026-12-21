package registry_test

import (
	"archive/tar"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/moostackhq/moostack/internal/registry"
)

func mtlsServer(t *testing.T, ip netip.Addr, next http.Handler) (*httptest.Server, registry.PKI, http.RoundTripper) {
	t.Helper()
	pki, err := registry.GeneratePKI(ip)
	if err != nil {
		t.Fatal(err)
	}
	srvCert, err := tls.X509KeyPair(pki.ServerCert, pki.ServerKey)
	if err != nil {
		t.Fatal(err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(pki.CACert) {
		t.Fatal("failed to parse test CA")
	}
	clientCert, err := tls.X509KeyPair(pki.AdminCert, pki.AdminKey)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 {
			http.Error(w, "TLS 1.3 required", http.StatusUpgradeRequired)
			return
		}
		if len(r.TLS.VerifiedChains) == 0 || r.TLS.PeerCertificates[0].Subject.CommonName != "admin" {
			http.Error(w, "admin client cert required", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	}))
	server.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			RootCAs:      caPool,
			Certificates: []tls.Certificate{clientCert},
		},
	}
	t.Cleanup(tr.CloseIdleConnections)
	return server, pki, tr
}

func archive(t *testing.T, dir, arch string) (string, string) {
	t.Helper()
	img, err := random.Image(256, 1)
	if err != nil {
		t.Fatal(err)
	}
	lay := filepath.Join(dir, arch+"-layout")
	p, err := layout.Write(lay, empty.Index)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.AppendImage(img); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, arch+".tar")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tw := tar.NewWriter(f)
	err = filepath.WalkDir(lay, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(lay, p)
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{Name: filepath.ToSlash(rel), Mode: 0o644, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		_, err = tw.Write(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	d, _ := img.Digest()
	return path, d.String()
}

func TestPushMakesOneIndexOfEveryArchitecture(t *testing.T) {
	t.Parallel()
	server, pki, tr := mtlsServer(t, netip.MustParseAddr("10.0.0.2"), ggcrregistry.New())
	dir := t.TempDir()
	amd, amdDigest := archive(t, dir, "amd64")
	arm, armDigest := archive(t, dir, "arm64")

	dial := func(ctx context.Context, addr string) (net.Conn, error) {
		if addr != "10.0.0.2:5000" {
			t.Errorf("dialed %s", addr)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}
	tag, err := registry.Push(t.Context(), map[string]string{"amd64": amd, "arm64": arm}, "10.0.0.2:5000", "web", dial, pki.AdminTLS(), nil)
	if err != nil {
		t.Fatal(err)
	}

	verifyTr := tr.(*http.Transport).Clone()
	verifyTr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}
	ref, err := name.NewTag("10.0.0.2:5000/web:" + tag)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := remote.Index(ref, remote.WithTransport(verifyTr))
	if err != nil {
		t.Fatal(err)
	}
	if d, _ := idx.Digest(); d.Hex != tag {
		t.Errorf("tag %s isn't the index's digest %s", tag, d.Hex)
	}
	m, err := idx.IndexManifest()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, d := range m.Manifests {
		got[d.Platform.OS+"/"+d.Platform.Architecture] = d.Digest.String()
	}
	if got["linux/amd64"] != amdDigest || got["linux/arm64"] != armDigest || len(got) != 2 {
		t.Errorf("index = %v", got)
	}
}

func TestRemoveDeletesEveryImageOfTheApp(t *testing.T) {
	t.Parallel()
	server, pki, tr := mtlsServer(t, netip.MustParseAddr("127.0.0.1"), ggcrregistry.New())
	dir := t.TempDir()
	amd, _ := archive(t, dir, "amd64")
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}
	host := server.Listener.Addr().String()
	adminTLS := pki.AdminTLS()
	if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, adminTLS, nil); err != nil {
		t.Fatal(err)
	}
	other, _ := archive(t, t.TempDir(), "amd64")
	if _, err := registry.Push(t.Context(), map[string]string{"amd64": other}, host, "other", dial, adminTLS, nil); err != nil {
		t.Fatal(err)
	}
	if err := registry.Remove(t.Context(), host, "web", dial, adminTLS); err != nil {
		t.Fatal(err)
	}
	repo, _ := name.NewRepository(host + "/web")
	if tags, _ := remote.List(repo, remote.WithTransport(tr)); len(tags) > 0 {
		for _, tag := range tags {
			if _, err := remote.Head(repo.Tag(tag), remote.WithTransport(tr)); err == nil {
				t.Errorf("web:%s is still there", tag)
			}
		}
	}
	otherRepo, _ := name.NewRepository(host + "/other")
	if tags, err := remote.List(otherRepo, remote.WithTransport(tr)); err != nil || len(tags) != 1 {
		t.Errorf("another app's images: %v, %v", tags, err)
	}
	if err := registry.Remove(t.Context(), host, "never", dial, adminTLS); err != nil {
		t.Errorf("an app with no images: %v", err)
	}
}

func TestRemoveDeletesTheImagesOfARepositoryAndOfThoseBelowItAndOfNoOtherThatStartsAsItDoes(t *testing.T) {
	t.Parallel()
	server, pki, tr := mtlsServer(t, netip.MustParseAddr("127.0.0.1"), ggcrregistry.New())
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}
	host := server.Listener.Addr().String()
	adminTLS := pki.AdminTLS()
	all := []string{"acme/main", "acme/main/web", "acme/main/api/worker", "acme/mainly/web", "acme/mai", "acme", "other/acme/main/web", "other/main/web"}
	for _, repository := range all {
		image, _ := archive(t, t.TempDir(), "amd64")
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": image}, host, repository, dial, adminTLS, nil); err != nil {
			t.Fatal(err)
		}
	}
	web, _ := name.NewRepository(host + "/acme/main/web")
	first, err := random.Image(256, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(web.Tag("0"), first, remote.WithTransport(tr)); err != nil {
		t.Fatal(err)
	}
	under, err := registry.PushedUnder(t.Context(), host, "acme/main", dial, adminTLS)
	if err != nil || len(under) != 4 {
		t.Fatalf("the images under acme/main are %+v, %v; want one of each of %q and a second of the last", under, err, all[:3])
	}
	for i, repository := range []string{"acme/main", "acme/main/api/worker", "acme/main/web", "acme/main/web"} {
		if image := under[i]; image.Repository != repository || image.Tag == "" || (i == 2) != (image.Tag == "0") || !strings.HasPrefix(image.Digest, "sha256:") {
			t.Errorf("image %d under acme/main is %+v, want one of %s with its tag and digest, ordered by repository and then tag", i, image, repository)
		}
	}
	another, err := random.Image(256, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(web.Tag(under[3].Tag), another, remote.WithTransport(tr)); err != nil {
		t.Fatal(err)
	}
	later, _ := name.NewRepository(host + "/acme/main/web/later")
	if err := remote.Write(later.Tag("1"), another, remote.WithTransport(tr)); err != nil {
		t.Fatal(err)
	}
	if err := registry.RemovePushed(t.Context(), host, under, dial, adminTLS); err != nil {
		t.Fatal(err)
	}
	left, err := registry.PushedUnder(t.Context(), host, "acme/main", dial, adminTLS)
	digest, _ := another.Digest()
	if want := []registry.Pushed{{Repository: "acme/main/web", Tag: under[3].Tag, Digest: digest.String()}, {Repository: "acme/main/web/later", Tag: "1", Digest: digest.String()}}; err != nil || !slices.Equal(left, want) {
		t.Errorf("after the removal of the images listed first, acme/main has %+v, %v; want the two pushed since, %+v", left, err, want)
	}
	if err := registry.RemovePushed(t.Context(), host, under, dial, adminTLS); err != nil {
		t.Errorf("RemovePushed of images already gone: %v", err)
	}
	if err := registry.Remove(t.Context(), host, "acme/main", dial, adminTLS); err != nil {
		t.Fatal(err)
	}
	for i, repository := range all {
		repo, _ := name.NewRepository(host + "/" + repository)
		tags, _ := remote.List(repo, remote.WithTransport(tr))
		if want := i >= 3; (len(tags) > 0) != want {
			t.Errorf("after the removal of acme/main, %s has the tags %q; want it kept: %t", repository, tags, want)
		}
	}
}

func TestPushToARegistryThatNeverAnswersEnds(t *testing.T) {
	defer registry.SetTimeouts(time.Second, time.Second)()
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	amd, _ := archive(t, t.TempDir(), "amd64")
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr().String())
	}
	done := make(chan error, 1)
	go func() {
		_, err := registry.Push(context.Background(), map[string]string{"amd64": amd}, "10.0.0.2:5000", "web", dial, pki.AdminTLS(), nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "10.0.0.2:5000") {
			t.Errorf("Push = %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Push to a silent registry didn't end")
	}
}

func TestPushReportsItsProgressUpToTheWholePush(t *testing.T) {
	t.Parallel()
	server, pki, tr := mtlsServer(t, netip.MustParseAddr("127.0.0.1"), ggcrregistry.New())
	dir := t.TempDir()
	amd, _ := archive(t, dir, "amd64")
	arm, _ := archive(t, dir, "arm64")
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}
	host := server.Listener.Addr().String()
	adminTLS := pki.AdminTLS()
	push := func(archives map[string]string) {
		t.Helper()
		var complete, total int64
		calls := 0
		tag, err := registry.Push(t.Context(), archives, host, "web", dial, adminTLS, func(c, tot int64) {
			if c < complete {
				t.Errorf("progress went back from %d to %d", complete, c)
			}
			if calls > 0 && tot != total {
				t.Errorf("the whole push went from %d to %d bytes", total, tot)
			}
			complete, total, calls = c, tot, calls+1
		})
		if err != nil {
			t.Fatal(err)
		}
		ref, _ := name.NewTag(host + "/web:" + tag)
		idx, err := remote.Index(ref, remote.WithTransport(tr))
		if err != nil {
			t.Fatal(err)
		}
		want, _ := idx.Size()
		m, _ := idx.IndexManifest()
		for _, d := range m.Manifests {
			img, err := idx.Image(d.Digest)
			if err != nil {
				t.Fatal(err)
			}
			want += d.Size
			im, _ := img.Manifest()
			want += im.Config.Size
			for _, l := range im.Layers {
				want += l.Size
			}
		}
		if total != want {
			t.Errorf("the whole push is %d bytes, not the %d of the index, its manifests, configs and layers", total, want)
		}
		if complete != total {
			t.Errorf("the push ended at %d of %d bytes", complete, total)
		}
	}
	both := map[string]string{"amd64": amd, "arm64": arm}
	push(both)
	other, _ := archive(t, t.TempDir(), "arm64")
	push(map[string]string{"amd64": amd, "arm64": other})
	push(both)
}

func TestPushReadsALayoutsDirectoryAsItsArchive(t *testing.T) {
	t.Parallel()
	server, pki, tr := mtlsServer(t, netip.MustParseAddr("127.0.0.1"), ggcrregistry.New())
	dir := t.TempDir()
	tarred, digest := archive(t, dir, "amd64")
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}
	host := server.Listener.Addr().String()
	adminTLS := pki.AdminTLS()
	fromArchive, err := registry.Push(t.Context(), map[string]string{"amd64": tarred}, host, "tarred", dial, adminTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	fromDir, err := registry.Push(t.Context(), map[string]string{"amd64": filepath.Join(dir, "amd64-layout")}, host, "web", dial, adminTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fromDir != fromArchive {
		t.Errorf("the directory's index is %s, its archive's %s", fromDir, fromArchive)
	}
	ref, _ := name.NewTag(host + "/web:" + fromDir)
	idx, err := remote.Index(ref, remote.WithTransport(tr))
	if err != nil {
		t.Fatal(err)
	}
	if m, err := idx.IndexManifest(); err != nil || len(m.Manifests) != 1 || m.Manifests[0].Digest.String() != digest {
		t.Errorf("the index lists %+v, %v, want the image %s", m, err, digest)
	}
	if after, _ := os.ReadDir(dir); len(after) != len(before) {
		t.Errorf("the push of a directory left %d entries beside it, of %d before", len(after), len(before))
	}
}

func TestRegistryOperationsEnforceTLS13AndMTLS(t *testing.T) {
	t.Parallel()
	ip := netip.MustParseAddr("10.0.0.2")
	host := "10.0.0.2:5000"
	pki, err := registry.GeneratePKI(ip)
	if err != nil {
		t.Fatal(err)
	}
	roguePKI, err := registry.GeneratePKI(ip)
	if err != nil {
		t.Fatal(err)
	}
	wrongIPPKI, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.9"))
	if err != nil {
		t.Fatal(err)
	}
	amd, _ := archive(t, t.TempDir(), "amd64")

	t.Run("plain HTTP never downgraded across all operations", func(t *testing.T) {
		t.Parallel()
		var plainHits atomic.Int32
		plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			plainHits.Add(1)
			ggcrregistry.New().ServeHTTP(w, r)
		}))
		defer plain.Close()
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", plain.Listener.Addr().String())
		}
		adminTLS := pki.AdminTLS()
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, adminTLS, nil); err == nil {
			t.Error("Push succeeded against plain HTTP server")
		}
		if err := registry.Tag(t.Context(), host, "web", strings.Repeat("a", 64), "live", dial, adminTLS); err == nil {
			t.Error("Tag succeeded against plain HTTP server")
		}
		if err := registry.Remove(t.Context(), host, "web", dial, adminTLS); err == nil {
			t.Error("Remove succeeded against plain HTTP server")
		}
		if _, err := registry.PushedUnder(t.Context(), host, "web", dial, adminTLS); err == nil {
			t.Error("PushedUnder succeeded against plain HTTP server")
		}
		if err := registry.RemovePushed(t.Context(), host, []registry.Pushed{{Repository: "web", Tag: "live", Digest: "sha256:" + strings.Repeat("a", 64)}}, dial, adminTLS); err == nil {
			t.Error("RemovePushed succeeded against plain HTTP server")
		}
		if plainHits.Load() != 0 {
			t.Errorf("plain HTTP server received %d HTTP requests, want 0", plainHits.Load())
		}
	})

	t.Run("TLS 1.2 server rejected", func(t *testing.T) {
		t.Parallel()
		srvCert, err := tls.X509KeyPair(pki.ServerCert, pki.ServerKey)
		if err != nil {
			t.Fatal(err)
		}
		caPool := x509.NewCertPool()
		caPool.AppendCertsFromPEM(pki.CACert)
		tls12 := httptest.NewUnstartedServer(ggcrregistry.New())
		tls12.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			MaxVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{srvCert},
			ClientCAs:    caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		}
		tls12.StartTLS()
		defer tls12.Close()
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", tls12.Listener.Addr().String())
		}
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, pki.AdminTLS(), nil); err == nil {
			t.Error("Push succeeded over TLS 1.2")
		}
	})

	t.Run("untrusted server CA rejected", func(t *testing.T) {
		t.Parallel()
		srvCert, err := tls.X509KeyPair(roguePKI.ServerCert, roguePKI.ServerKey)
		if err != nil {
			t.Fatal(err)
		}
		rogueSrv := httptest.NewUnstartedServer(ggcrregistry.New())
		rogueSrv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{srvCert},
		}
		rogueSrv.StartTLS()
		defer rogueSrv.Close()
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", rogueSrv.Listener.Addr().String())
		}
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, pki.AdminTLS(), nil); err == nil {
			t.Error("Push trusted rogue server CA")
		}
	})

	t.Run("mismatched server IP SAN rejected", func(t *testing.T) {
		t.Parallel()
		srvCert, err := tls.X509KeyPair(wrongIPPKI.ServerCert, wrongIPPKI.ServerKey)
		if err != nil {
			t.Fatal(err)
		}
		caPool := x509.NewCertPool()
		caPool.AppendCertsFromPEM(wrongIPPKI.CACert)
		wrongSrv := httptest.NewUnstartedServer(ggcrregistry.New())
		wrongSrv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{srvCert},
			ClientCAs:    caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		}
		wrongSrv.StartTLS()
		defer wrongSrv.Close()
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", wrongSrv.Listener.Addr().String())
		}
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, wrongIPPKI.AdminTLS(), nil); err == nil {
			t.Error("Push accepted server cert with wrong IP SAN")
		}
	})

	t.Run("missing or rogue client cert rejected", func(t *testing.T) {
		t.Parallel()
		server, validPKI, _ := mtlsServer(t, ip, ggcrregistry.New())
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
		}
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, registry.TLS{CACert: validPKI.CACert}, nil); err == nil {
			t.Error("Push succeeded without client cert")
		}
		rogueClient := registry.TLS{CACert: validPKI.CACert, ClientCert: roguePKI.AdminCert, ClientKey: roguePKI.AdminKey}
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, rogueClient, nil); err == nil {
			t.Error("Push succeeded with rogue CA client cert")
		}
	})

	t.Run("Tag succeeds over TLS 1.3 mTLS", func(t *testing.T) {
		t.Parallel()
		server, validPKI, tr := mtlsServer(t, ip, ggcrregistry.New())
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
		}
		digest, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, validPKI.AdminTLS(), nil)
		if err != nil {
			t.Fatalf("Push: %v", err)
		}
		if err := registry.Tag(t.Context(), host, "web", digest, registry.LiveTag, dial, validPKI.AdminTLS()); err != nil {
			t.Fatalf("Tag: %v", err)
		}
		verifyTr := tr.(*http.Transport).Clone()
		verifyTr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
		}
		ref, _ := name.NewTag(host + "/web:" + registry.LiveTag)
		desc, err := remote.Head(ref, remote.WithTransport(verifyTr))
		if err != nil || desc.Digest.Hex != digest {
			t.Errorf("live tag = %v, %v, want %s", desc, err, digest)
		}
	})

	t.Run("HTTPS to HTTP redirect downgrade rejected", func(t *testing.T) {
		t.Parallel()
		var plainHits atomic.Int32
		plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			plainHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer plain.Close()
		redir, validPKI, _ := mtlsServer(t, ip, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, plain.URL+r.URL.RequestURI(), http.StatusFound)
		}))
		dial := func(ctx context.Context, addr string) (net.Conn, error) {
			if addr == host {
				return (&net.Dialer{}).DialContext(ctx, "tcp", redir.Listener.Addr().String())
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		}
		if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, validPKI.AdminTLS(), nil); err == nil {
			t.Error("Push followed HTTPS to HTTP redirect")
		}
		if plainHits.Load() != 0 {
			t.Errorf("plain HTTP server received %d requests after redirect", plainHits.Load())
		}
	})

	t.Run("same-CA non-server cert presented as server rejected", func(t *testing.T) {
		t.Parallel()
		for name, pair := range map[string][2][]byte{
			"node cert": {pki.NodeCert, pki.NodeKey},
			"ca cert":   {pki.CACert, pki.CAKey},
		} {
			t.Run(name, func(t *testing.T) {
				srvCert, err := tls.X509KeyPair(pair[0], pair[1])
				if err != nil {
					t.Fatal(err)
				}
				caPool := x509.NewCertPool()
				caPool.AppendCertsFromPEM(pki.CACert)
				srv := httptest.NewUnstartedServer(ggcrregistry.New())
				srv.TLS = &tls.Config{
					MinVersion:   tls.VersionTLS13,
					Certificates: []tls.Certificate{srvCert},
					ClientCAs:    caPool,
					ClientAuth:   tls.RequireAndVerifyClientCert,
				}
				srv.StartTLS()
				defer srv.Close()
				dial := func(ctx context.Context, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
				}
				if _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, pki.AdminTLS(), nil); err == nil {
					t.Errorf("Push accepted %s as server certificate", name)
				}
			})
		}
	})

	t.Run("invalid TLS refuses all operations without leaking key", func(t *testing.T) {
		t.Parallel()
		sentinel := "PRIVATE-KEY-SENTINEL-ALL-OPS"
		bad := registry.TLS{CACert: pki.CACert, ClientCert: pki.AdminCert, ClientKey: []byte(sentinel)}
		dial := func(context.Context, string) (net.Conn, error) {
			t.Error("dial called with invalid TLS")
			return nil, errors.New("unexpected dial")
		}
		errs := []error{
			func() error { _, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, "web", dial, bad, nil); return err }(),
			registry.Tag(t.Context(), host, "web", strings.Repeat("a", 64), registry.LiveTag, dial, bad),
			registry.Remove(t.Context(), host, "web", dial, bad),
			func() error { _, err := registry.PushedUnder(t.Context(), host, "web", dial, bad); return err }(),
			registry.RemovePushed(t.Context(), host, []registry.Pushed{{Repository: "web", Tag: registry.LiveTag}}, dial, bad),
		}
		for i, err := range errs {
			if err == nil {
				t.Errorf("op %d succeeded with invalid TLS", i)
				continue
			}
			if strings.Contains(err.Error(), sentinel) {
				t.Errorf("op %d leaked secret in error: %v", i, err)
			}
		}
	})

	t.Run("slow HTTPS ping stays HTTPS and concurrent shared TLS is race-free", func(t *testing.T) {
		t.Parallel()
		regHandler := ggcrregistry.New()
		var slowOnce atomic.Bool
		srv, validPKI, _ := mtlsServer(t, ip, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v2/" && slowOnce.CompareAndSwap(false, true) {
				time.Sleep(400 * time.Millisecond)
			}
			regHandler.ServeHTTP(w, r)
		}))
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		}
		adminTLS := validPKI.AdminTLS()
		var wg sync.WaitGroup
		errCh := make(chan error, 3)
		for i := range 3 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				repo := fmt.Sprintf("web-%d", idx)
				digest, err := registry.Push(t.Context(), map[string]string{"amd64": amd}, host, repo, dial, adminTLS, nil)
				if err != nil {
					errCh <- err
					return
				}
				if err := registry.Tag(t.Context(), host, repo, digest, registry.LiveTag, dial, adminTLS); err != nil {
					errCh <- err
					return
				}
				if _, err := registry.PushedUnder(t.Context(), host, repo, dial, adminTLS); err != nil {
					errCh <- err
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Errorf("concurrent mTLS op failed: %v", err)
		}
	})

	t.Run("mismatched platform architecture in OCI layout is rejected instead of mislabeled", func(t *testing.T) {
		t.Parallel()
		srv, validPKI, _ := mtlsServer(t, ip, ggcrregistry.New())
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		}
		img, err := random.Image(256, 1)
		if err != nil {
			t.Fatal(err)
		}
		layDir := filepath.Join(t.TempDir(), "amd64-explicit")
		p, err := layout.Write(layDir, empty.Index)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.AppendImage(img, layout.WithPlatform(v1.Platform{OS: "linux", Architecture: "amd64"})); err != nil {
			t.Fatal(err)
		}
		if _, err := registry.Push(t.Context(), map[string]string{"arm64": layDir}, host, "mismatch", dial, validPKI.AdminTLS(), nil); err == nil {
			t.Fatal("Push accepted explicit amd64 layout as arm64, want platform mismatch error")
		}
	})

	t.Run("platformless layout with mismatched image config architecture is rejected", func(t *testing.T) {
		t.Parallel()
		srv, validPKI, _ := mtlsServer(t, ip, ggcrregistry.New())
		dial := func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		}
		img, err := random.Image(256, 1)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := img.ConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		cfg.Architecture = "amd64"
		cfg.OS = "linux"
		img, err = mutate.ConfigFile(img, cfg)
		if err != nil {
			t.Fatal(err)
		}
		layDir := filepath.Join(t.TempDir(), "amd64-config-only")
		p, err := layout.Write(layDir, empty.Index)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.AppendImage(img); err != nil {
			t.Fatal(err)
		}
		if _, err := registry.Push(t.Context(), map[string]string{"arm64": layDir}, host, "mismatch-cfg", dial, validPKI.AdminTLS(), nil); err == nil {
			t.Fatal("Push accepted platformless amd64 image config as arm64, want architecture mismatch error")
		}
	})

	t.Run("AssembleIndexWithTransport rejects image whose config architecture disagrees with arch key", func(t *testing.T) {
		t.Parallel()
		srv, _, baseTR := mtlsServer(t, ip, ggcrregistry.New())
		tr := baseTR.(*http.Transport).Clone()
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		}
		t.Cleanup(tr.CloseIdleConnections)
		img, err := random.Image(256, 1)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := img.ConfigFile()
		if err != nil {
			t.Fatal(err)
		}
		cfg.Architecture = "amd64"
		cfg.OS = "linux"
		img, err = mutate.ConfigFile(img, cfg)
		if err != nil {
			t.Fatal(err)
		}
		dgst, err := img.Digest()
		if err != nil {
			t.Fatal(err)
		}
		ref, err := name.NewDigest(host + "/web@" + dgst.String())
		if err != nil {
			t.Fatal(err)
		}
		if err := remote.Write(ref, img, remote.WithTransport(tr)); err != nil {
			t.Fatal(err)
		}
		if _, err := registry.AssembleIndexWithTransport(t.Context(), host, "web", map[string]string{
			"arm64": dgst.String(),
		}, tr); err == nil {
			t.Fatal("AssembleIndexWithTransport accepted amd64 image under arm64 key, want architecture mismatch error")
		}
	})
}
