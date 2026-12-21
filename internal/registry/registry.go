package registry

import (
	"archive/tar"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func Push(ctx context.Context, layouts map[string]string, host, repo string, dial Dial, tlsCfg TLS, progress func(complete, total int64)) (string, error) {
	tr, closeIdle, err := httpTransport(dial, tlsCfg)
	if err != nil {
		return "", fmt.Errorf("pushing to the cluster's registry at %s: %w", host, err)
	}
	defer closeIdle()
	return PushWithTransport(ctx, layouts, host, repo, tr, progress)
}

func PushWithTransport(ctx context.Context, layouts map[string]string, host, repo string, tr http.RoundTripper, progress func(complete, total int64)) (string, error) {
	if tr == nil {
		return "", errors.New("registry push transport is required")
	}
	idx := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
	arches := make([]string, 0, len(layouts))
	for arch := range layouts {
		arches = append(arches, arch)
	}
	slices.Sort(arches)
	for _, arch := range arches {
		img, err := readLayout(layouts[arch], arch)
		if err != nil {
			return "", fmt.Errorf("the linux/%s image: %w", arch, err)
		}
		idx = mutate.AppendManifests(idx, mutate.IndexAddendum{
			Add:        img,
			Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: arch}},
		})
	}
	digest, err := idx.Digest()
	if err != nil {
		return "", err
	}
	tag := digest.Hex
	ref, err := name.NewTag(host + "/" + repo + ":" + tag)
	if err != nil {
		return "", err
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(tr)}
	reported := make(chan struct{})
	var total int64
	if progress == nil {
		close(reported)
	} else {
		if total, err = pushSize(idx); err != nil {
			return "", err
		}
		updates := make(chan v1.Update, 64)
		opts = append(opts, remote.WithProgress(updates))
		go func() {
			defer close(reported)
			for u := range updates {
				if u.Error == nil {
					progress(u.Complete, total)
				}
			}
		}()
	}
	err = remote.WriteIndex(ref, idx, opts...)
	<-reported
	if err != nil {
		return "", fmt.Errorf("pushing to the cluster's registry at %s: %w", host, err)
	}
	if progress != nil {
		progress(total, total)
	}
	return tag, nil
}

func pushSize(idx v1.ImageIndex) (int64, error) {
	total, err := idx.Size()
	if err != nil {
		return 0, err
	}
	m, err := idx.IndexManifest()
	if err != nil {
		return 0, err
	}
	for _, d := range m.Manifests {
		img, err := idx.Image(d.Digest)
		if err != nil {
			return 0, err
		}
		im, err := img.Manifest()
		if err != nil {
			return 0, err
		}
		total += d.Size + im.Config.Size
		for _, l := range im.Layers {
			total += l.Size
		}
	}
	return total, nil
}

func Tag(ctx context.Context, host, repo, digest, tag string, dial Dial, tlsCfg TLS) error {
	tr, closeIdle, err := httpTransport(dial, tlsCfg)
	if err != nil {
		return fmt.Errorf("tagging %s in the cluster's registry at %s: %w", repo, host, err)
	}
	defer closeIdle()
	ref, err := name.NewDigest(host + "/" + repo + "@sha256:" + digest)
	if err != nil {
		return err
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(tr)}
	desc, err := remote.Get(ref, opts...)
	if err == nil {
		err = remote.Tag(ref.Context().Tag(tag), desc, opts...)
	}
	if err != nil {
		return fmt.Errorf("tagging %s in the cluster's registry at %s: %w", repo, host, err)
	}
	return nil
}

// AssembleIndex builds and pushes an OCI image index referencing existing
// single-architecture manifests in repo (keyed by arch -> sha256 hex digest)
// and tags it with the resulting index digest hex.
func AssembleIndex(ctx context.Context, host, repo string, archDigests map[string]string, dial Dial, tlsCfg TLS) (string, error) {
	tr, closeIdle, err := httpTransport(dial, tlsCfg)
	if err != nil {
		return "", fmt.Errorf("assembling index in the cluster's registry at %s: %w", host, err)
	}
	defer closeIdle()
	return AssembleIndexWithTransport(ctx, host, repo, archDigests, tr)
}

func AssembleIndexWithTransport(ctx context.Context, host, repo string, archDigests map[string]string, tr http.RoundTripper) (string, error) {
	if tr == nil {
		return "", errors.New("registry transport is required")
	}
	if len(archDigests) == 0 {
		return "", errors.New("at least one architecture digest is required")
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(tr)}
	idx := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
	arches := make([]string, 0, len(archDigests))
	for arch := range archDigests {
		arches = append(arches, arch)
	}
	slices.Sort(arches)
	for _, arch := range arches {
		digestHex := strings.TrimPrefix(archDigests[arch], "sha256:")
		ref, err := name.NewDigest(host + "/" + repo + "@sha256:" + digestHex)
		if err != nil {
			return "", fmt.Errorf("invalid manifest digest for %s: %w", arch, err)
		}
		img, err := remote.Image(ref, opts...)
		if err != nil {
			remoteIdx, ierr := remote.Index(ref, opts...)
			if ierr != nil {
				return "", fmt.Errorf("reading linux/%s manifest: %w", arch, err)
			}
			img, err = findImage(remoteIdx, arch)
			if err != nil {
				return "", fmt.Errorf("unwrapping linux/%s image from index: %w", arch, err)
			}
		} else if err := checkImageArch(img, arch); err != nil {
			return "", fmt.Errorf("validating linux/%s image: %w", arch, err)
		}
		idx = mutate.AppendManifests(idx, mutate.IndexAddendum{
			Add:        img,
			Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: arch}},
		})
	}
	digest, err := idx.Digest()
	if err != nil {
		return "", err
	}
	tag := digest.Hex
	tagRef, err := name.NewTag(host + "/" + repo + ":" + tag)
	if err != nil {
		return "", err
	}
	if err := remote.WriteIndex(tagRef, idx, opts...); err != nil {
		return "", fmt.Errorf("writing multi-arch index to %s: %w", host, err)
	}
	return tag, nil
}

type Dial func(ctx context.Context, addr string) (net.Conn, error)

var (
	dialTimeout     = 30 * time.Second
	responseTimeout = 2 * time.Minute
)

type httpsOnlyTransport struct {
	base *http.Transport
}

func (t httpsOnlyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil || req.URL.Scheme != "https" {
		return nil, errors.New("refusing insecure HTTP request to the cluster's registry")
	}
	return t.base.RoundTrip(req)
}

func httpTransport(dial Dial, tlsCfg TLS) (http.RoundTripper, func(), error) {
	cfg, err := tlsCfg.clientConfig()
	if err != nil {
		return nil, nil, err
	}
	base := &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, dialTimeout)
			defer cancel()
			c, err := dial(ctx, addr)
			if err != nil {
				return nil, err
			}
			return watch(c, responseTimeout), nil
		},
		TLSClientConfig:       cfg,
		TLSHandshakeTimeout:   dialTimeout,
		ResponseHeaderTimeout: responseTimeout,
	}
	return httpsOnlyTransport{base: base}, base.CloseIdleConnections, nil
}

func Remove(ctx context.Context, host, repo string, dial Dial, tlsCfg TLS) error {
	tr, closeIdle, err := httpTransport(dial, tlsCfg)
	if err != nil {
		return fmt.Errorf("removing %s from the cluster's registry at %s: %w", repo, host, err)
	}
	defer closeIdle()
	reg, err := name.NewRegistry(host)
	if err != nil {
		return err
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(tr)}
	repos, err := repositories(ctx, reg, repo, opts)
	if err != nil {
		return err
	}
	for _, r := range repos {
		if err := removeRepo(reg.Repo(r), opts); err != nil {
			return err
		}
	}
	return nil
}

type Pushed struct {
	Repository, Tag, Digest string
}

func PushedUnder(ctx context.Context, host, repo string, dial Dial, tlsCfg TLS) ([]Pushed, error) {
	tr, closeIdle, err := httpTransport(dial, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("listing the cluster's registry: %w", err)
	}
	defer closeIdle()
	reg, err := name.NewRegistry(host)
	if err != nil {
		return nil, err
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(tr)}
	repos, err := repositories(ctx, reg, repo, opts)
	if err != nil {
		return nil, err
	}
	var all []Pushed
	for _, r := range repos {
		tags, err := remote.List(reg.Repo(r), opts...)
		var terr *transport.Error
		if errors.As(err, &terr) && terr.StatusCode == http.StatusNotFound {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("listing %s's images in the cluster's registry: %w", r, err)
		}
		for _, t := range tags {
			desc, err := remote.Head(reg.Repo(r).Tag(t), opts...)
			if errors.As(err, &terr) && terr.StatusCode == http.StatusNotFound {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("reading %s:%s in the cluster's registry: %w", r, t, err)
			}
			all = append(all, Pushed{Repository: r, Tag: t, Digest: desc.Digest.String()})
		}
	}
	slices.SortFunc(all, func(a, b Pushed) int {
		return cmp.Or(cmp.Compare(a.Repository, b.Repository), cmp.Compare(a.Tag, b.Tag))
	})
	return all, nil
}

func RemovePushed(ctx context.Context, host string, pushed []Pushed, dial Dial, tlsCfg TLS) error {
	tr, closeIdle, err := httpTransport(dial, tlsCfg)
	if err != nil {
		return fmt.Errorf("deleting images from the cluster's registry at %s: %w", host, err)
	}
	defer closeIdle()
	reg, err := name.NewRegistry(host)
	if err != nil {
		return err
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithTransport(tr)}
	for _, image := range pushed {
		tag := reg.Repo(image.Repository).Tag(image.Tag)
		desc, err := remote.Head(tag, opts...)
		var terr *transport.Error
		if errors.As(err, &terr) && terr.StatusCode == http.StatusNotFound || err == nil && desc.Digest.String() != image.Digest {
			continue
		}
		if err == nil {
			err = remote.Delete(tag, opts...)
		}
		if err != nil {
			return fmt.Errorf("deleting %s:%s from the cluster's registry: %w", image.Repository, image.Tag, err)
		}
	}
	return nil
}

func repositories(ctx context.Context, reg name.Registry, repo string, opts []remote.Option) ([]string, error) {
	all, err := remote.Catalog(ctx, reg, opts...)
	if err != nil {
		return nil, fmt.Errorf("listing the cluster's registry: %w", err)
	}
	var repos []string
	for _, r := range all {
		if r == repo || strings.HasPrefix(r, repo+"/") {
			repos = append(repos, r)
		}
	}
	return repos, nil
}

func removeRepo(repo name.Repository, opts []remote.Option) error {
	tags, err := remote.List(repo, opts...)
	var terr *transport.Error
	if errors.As(err, &terr) && terr.StatusCode == http.StatusNotFound {
		return nil
	}
	if err != nil {
		return fmt.Errorf("listing %s's images in the cluster's registry: %w", repo.RepositoryStr(), err)
	}
	for _, t := range tags {
		err := remote.Delete(repo.Tag(t), opts...)
		if errors.As(err, &terr) && (terr.StatusCode == http.StatusMethodNotAllowed || terr.StatusCode == http.StatusBadRequest) {
			var desc *v1.Descriptor
			if desc, err = remote.Head(repo.Tag(t), opts...); err == nil {
				err = remote.Delete(repo.Digest(desc.Digest.String()), opts...)
			}
		}
		if err != nil {
			return fmt.Errorf("deleting %s:%s from the cluster's registry: %w", repo.RepositoryStr(), t, err)
		}
	}
	return nil
}

func readLayout(path, arch string) (v1.Image, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	dir := path
	if !info.IsDir() {
		if dir, err = os.MkdirTemp(filepath.Dir(path), "layout-"); err != nil {
			return nil, err
		}
		if err := untar(path, dir); err != nil {
			return nil, err
		}
	}
	idx, err := layout.ImageIndexFromPath(dir)
	if err != nil {
		return nil, err
	}
	return findImage(idx, arch)
}

func findImage(idx v1.ImageIndex, arch string) (v1.Image, error) {
	m, err := idx.IndexManifest()
	if err != nil {
		return nil, err
	}
	var images []v1.Hash
	for _, d := range m.Manifests {
		switch {
		case d.MediaType.IsIndex():
			child, err := idx.ImageIndex(d.Digest)
			if err != nil {
				return nil, err
			}
			if img, err := findImage(child, arch); err == nil {
				return img, nil
			}
		case d.MediaType.IsImage():
			if d.Platform != nil && d.Platform.Architecture == arch {
				img, err := idx.Image(d.Digest)
				if err != nil {
					return nil, err
				}
				if err := checkImageArch(img, arch); err != nil {
					return nil, err
				}
				return img, nil
			}
			if d.Platform == nil || d.Platform.Architecture == "" {
				images = append(images, d.Digest)
			}
		}
	}
	if len(images) == 1 {
		img, err := idx.Image(images[0])
		if err != nil {
			return nil, err
		}
		if err := checkImageArch(img, arch); err != nil {
			return nil, err
		}
		return img, nil
	}
	return nil, errors.New("the layout has no image for it")
}

func checkImageArch(img v1.Image, arch string) error {
	cfg, err := img.ConfigFile()
	if err != nil {
		return fmt.Errorf("reading image config: %w", err)
	}
	if cfg != nil && cfg.Architecture != "" && cfg.Architecture != "unknown" && cfg.Architecture != arch {
		return fmt.Errorf("image architecture %q does not match expected %q", cfg.Architecture, arch)
	}
	return nil
}

func untar(path, dir string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(f)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		clean := filepath.Clean(filepath.FromSlash(h.Name))
		if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return fmt.Errorf("the archive has a file outside it, %s", h.Name)
		}
		target := filepath.Join(dir, clean)
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			_, err = io.Copy(out, tr)
			if cerr := out.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
		}
	}
}

type stallConn struct {
	net.Conn
	timeout time.Duration
	last    atomic.Int64
	pending atomic.Int32
	stop    chan struct{}
	once    sync.Once
}

func watch(c net.Conn, timeout time.Duration) net.Conn {
	s := &stallConn{Conn: c, timeout: timeout, stop: make(chan struct{})}
	s.last.Store(time.Now().UnixNano())
	go func() {
		t := time.NewTicker(timeout / 4)
		defer t.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-t.C:
				if s.pending.Load() > 0 && time.Since(time.Unix(0, s.last.Load())) > timeout {
					s.Close()
					return
				}
			}
		}
	}()
	return s
}

func (s *stallConn) Read(p []byte) (int, error) {
	s.pending.Add(1)
	defer s.pending.Add(-1)
	n, err := s.Conn.Read(p)
	if n > 0 {
		s.last.Store(time.Now().UnixNano())
	}
	return n, err
}

func (s *stallConn) Write(p []byte) (int, error) {
	s.pending.Add(1)
	defer s.pending.Add(-1)
	s.last.Store(time.Now().UnixNano())
	n, err := s.Conn.Write(p)
	if n > 0 {
		s.last.Store(time.Now().UnixNano())
	}
	return n, err
}

func (s *stallConn) Close() error {
	s.once.Do(func() { close(s.stop) })
	return s.Conn.Close()
}
