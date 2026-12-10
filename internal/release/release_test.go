package release_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/release"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// sums is a sha256sums.txt that lists each of files, by name.
func sums(files map[string]string) string {
	var b strings.Builder
	for name, content := range files {
		fmt.Fprintf(&b, "%x  %s\n", sha256.Sum256([]byte(content)), name)
	}
	return b.String()
}

// serve serves files, by name, as a release, and returns its URL.
func serve(t *testing.T, files map[string]string) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		content, ok := files[strings.TrimPrefix(r.URL.Path, "/edge/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte(content))
	}))
	t.Cleanup(server.Close)
	return server.URL + "/edge"
}

func TestFetchDownloadsTheFileNamed(t *testing.T) {
	files := map[string]string{"console-linux-amd64.tar": "the amd64 image", "console-linux-arm64.tar": "the arm64 image", "mooctl-linux-amd64.tar.gz": "mooctl"}
	served := map[string]string{"sha256sums.txt": sums(files)}
	for name, content := range files {
		served[name] = content
	}
	url, dir := serve(t, served), t.TempDir()
	for name, want := range files {
		path, err := release.Fetch(t.Context(), http.DefaultClient, url, name, dir, nil)
		if err != nil || path != filepath.Join(dir, name) {
			t.Errorf("Fetch of %s: %s, %v", name, path, err)
			continue
		}
		if got, _ := os.ReadFile(path); string(got) != want {
			t.Errorf("%s holds %q, want %q", name, got, want)
		}
	}
}

func TestFetchTellsHowFarADownloadIsOnlyIfItSaysItsSize(t *testing.T) {
	const name = "console-linux-amd64.tar"
	content := strings.Repeat("the image ", 100_000)
	for what, sized := range map[string]bool{"a download that says its size": true, "one that doesn't": false} {
		t.Run(what, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
					w.Write([]byte(sums(map[string]string{name: content})))
					return
				}
				if sized {
					w.Header().Set("Content-Length", fmt.Sprint(len(content)))
				} else {
					w.(http.Flusher).Flush()
				}
				w.Write([]byte(content))
			}))
			defer server.Close()
			var told [][2]int64
			if _, err := release.Fetch(t.Context(), http.DefaultClient, server.URL, name, t.TempDir(), func(complete, total int64) {
				told = append(told, [2]int64{complete, total})
			}); err != nil {
				t.Fatal(err)
			}
			if !sized {
				if len(told) != 0 {
					t.Errorf("told %d times of a download of unknown size, want never", len(told))
				}
				return
			}
			size := int64(len(content))
			if len(told) < 2 || told[len(told)-1] != [2]int64{size, size} {
				t.Fatalf("told %v, want several times, all %d bytes last", told, size)
			}
			for i, now := range told {
				if now[1] != size || i > 0 && now[0] <= told[i-1][0] {
					t.Errorf("told %v, want the bytes rising, of %d", told, size)
					break
				}
			}
		})
	}
}

func TestAFileThatIsntTheReleasesIsRefusedAndNotKept(t *testing.T) {
	const name = "console-linux-amd64.tar"
	for what, c := range map[string]struct {
		files map[string]string
		want  string
	}{
		"a file that doesn't match its checksum": {
			map[string]string{name: "another image", "sha256sums.txt": sums(map[string]string{name: "the image"})},
			"doesn't match its checksum",
		},
		"a file cut short": {
			map[string]string{name: "the im", "sha256sums.txt": sums(map[string]string{name: "the image"})},
			"doesn't match its checksum",
		},
		"a file the checksums don't list": {
			map[string]string{name: "the image", "sha256sums.txt": sums(map[string]string{"x" + name: "the image", name + ".sig": "the image"})},
			"sha256sums.txt doesn't list " + name,
		},
		"no checksums": {
			map[string]string{name: "the image"},
			"sha256sums.txt: 404 Not Found",
		},
		"no file": {
			map[string]string{"sha256sums.txt": sums(map[string]string{name: "the image"})},
			name + ": 404 Not Found",
		},
	} {
		dir := t.TempDir()
		path, err := release.Fetch(t.Context(), http.DefaultClient, serve(t, c.files), name, dir, nil)
		if err == nil || !strings.Contains(err.Error(), c.want) || path != "" {
			t.Errorf("%s: %q, %v; want an error with %q", what, path, err, c.want)
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 {
			t.Errorf("%s: %s was kept", what, left[0].Name())
		}
	}
}

func TestTheReleaseIsTheOneBuiltFromTheCommit(t *testing.T) {
	for commit, want := range map[string]string{
		"": "https://github.com/moostackhq/moostack/releases/download/edge",
		"861df463416c35c9042a9df97e5ba73b942469bb": "https://github.com/moostackhq/moostack/releases/download/edge-861df463416c35c9042a9df97e5ba73b942469bb",
	} {
		if got := release.URL(commit); got != want {
			t.Errorf("URL(%q) is %s, want %s", commit, got, want)
		}
	}
}

func TestADownloadInterruptedHalfwayFailsWithTheCauseAndKeepsNoFile(t *testing.T) {
	const name = "console-linux-amd64.tar"
	content := strings.Repeat("the image ", 400_000)
	manifest := sums(map[string]string{name: content})
	streamed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
			w.Write([]byte(manifest))
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		for i := 0; i < len(content); i += 64 << 10 {
			if _, err := w.Write([]byte(content[i:min(i+64<<10, len(content))])); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	defer streamed.Close()
	buffered := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := content
		if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
			body = manifest
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			ContentLength: int64(len(body)),
			Body:          io.NopCloser(strings.NewReader(body)),
		}, nil
	})}
	for what, c := range map[string]struct {
		client *http.Client
		url    string
	}{
		"streamed": {http.DefaultClient, streamed.URL},
		"buffered": {buffered, "http://release.test"},
	} {
		t.Run(what, func(t *testing.T) {
			cause := errors.New("interrupted")
			ctx, cancel := context.WithCancelCause(t.Context())
			dir := t.TempDir()
			var last int64
			path, err := release.Fetch(ctx, c.client, c.url, name, dir, func(complete, total int64) {
				last = complete
				if complete >= total/2 {
					cancel(cause)
				}
			})
			if !errors.Is(err, cause) || path != "" || last >= int64(len(content)) {
				t.Errorf("Fetch interrupted halfway: %q, %v, told of %d of %d bytes last; want its cause, no path and not all bytes told", path, err, last, len(content))
			}
			if left, _ := os.ReadDir(dir); len(left) != 0 {
				t.Errorf("%s was kept", left[0].Name())
			}
		})
	}
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

func TestADownloadInterruptedAtAnyStageFailsWithTheCauseAndKeepsNoFile(t *testing.T) {
	const name = "console-linux-amd64.tar"
	content := "the image"
	manifest := sums(map[string]string{name: content})

	for _, stall := range []string{"sha256sums.txt", name} {
		t.Run("waiting for "+stall, func(t *testing.T) {
			reached := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/"+stall) {
					close(reached)
					<-r.Context().Done()
					return
				}
				w.Write([]byte(manifest))
			}))
			defer server.Close()
			cause := errors.New("interrupted")
			ctx, cancel := context.WithCancelCause(t.Context())
			go func() {
				<-reached
				cancel(cause)
			}()
			dir := t.TempDir()
			path, err := release.Fetch(ctx, http.DefaultClient, server.URL, name, dir, nil)
			if !errors.Is(err, cause) || path != "" {
				t.Errorf("Fetch interrupted waiting for %s: %q, %v; want %v and no path", stall, path, err, cause)
			}
			if left, _ := os.ReadDir(dir); len(left) != 0 {
				t.Errorf("%s was kept", left[0].Name())
			}
		})
	}

	t.Run("during a body read", func(t *testing.T) {
		cause := errors.New("interrupted")
		ctx, cancel := context.WithCancelCause(t.Context())
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(manifest))}, nil
			}
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: int64(len(content)),
				Body: io.NopCloser(readFunc(func(p []byte) (int, error) {
					cancel(cause)
					return 0, errors.New("connection reset")
				})),
			}, nil
		})}
		dir := t.TempDir()
		var told int
		path, err := release.Fetch(ctx, client, "http://release.test", name, dir, func(int64, int64) { told++ })
		if !errors.Is(err, cause) || path != "" || told != 0 {
			t.Errorf("Fetch interrupted during read: %q, %v, told %d times; want %v, no path, and never told", path, err, told, cause)
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 {
			t.Errorf("%s was kept", left[0].Name())
		}
	})

	t.Run("on the final chunk", func(t *testing.T) {
		cause := errors.New("interrupted")
		ctx, cancel := context.WithCancelCause(t.Context())
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(manifest))}, nil
			}
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: int64(len(content)),
				Body: io.NopCloser(readFunc(func(p []byte) (int, error) {
					return copy(p, content), io.EOF
				})),
			}, nil
		})}
		dir := t.TempDir()
		path, err := release.Fetch(ctx, client, "http://release.test", name, dir, func(int64, int64) { cancel(cause) })
		if !errors.Is(err, cause) || path != "" {
			t.Errorf("Fetch interrupted on final chunk: %q, %v; want %v and no path", path, err, cause)
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 {
			t.Errorf("%s was kept", left[0].Name())
		}
	})
}

func TestADownloadCutShortOfTheSizeItSaidFailsAndKeepsNoFile(t *testing.T) {
	const name = "console-linux-amd64.tar"
	content := strings.Repeat("the image ", 100_000)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
			w.Write([]byte(sums(map[string]string{name: content})))
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		w.Write([]byte(content[:len(content)/2]))
		w.(http.Flusher).Flush()
		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()
	}))
	defer server.Close()
	dir := t.TempDir()
	var last, total int64
	path, err := release.Fetch(t.Context(), http.DefaultClient, server.URL, name, dir, func(complete, of int64) { last, total = complete, of })
	if err == nil || path != "" || last != int64(len(content)/2) || total != int64(len(content)) {
		t.Errorf("Fetch of a download cut short: %q, %v, told of %d of %d bytes last; want an error, no path, and half of %d", path, err, last, total, len(content))
	}
	if left, _ := os.ReadDir(dir); len(left) != 0 {
		t.Errorf("%s was kept", left[0].Name())
	}
}

// BenchmarkADownloadOf32MB downloads a file of 32 MB that says its
// size, told of its bytes and not.
func BenchmarkADownloadOf32MB(b *testing.B) {
	const name = "console-linux-amd64.tar"
	content := strings.Repeat("the image ", 32<<20/10)
	served := sums(map[string]string{name: content})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
			w.Write([]byte(served))
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		w.Write([]byte(content))
	}))
	defer server.Close()
	for what, progress := range map[string]func(complete, total int64){"told": func(int64, int64) {}, "not told": nil} {
		b.Run(what, func(b *testing.B) {
			dir := b.TempDir()
			b.SetBytes(int64(len(content)))
			for b.Loop() {
				if _, err := release.Fetch(b.Context(), http.DefaultClient, server.URL, name, dir, progress); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
