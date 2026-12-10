// Package release fetches the files of a Moostack release.
package release

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// releases is where Moostack's releases are, each under its tag.
const releases = "https://github.com/moostackhq/moostack/releases/download"

// URL is where the files of the release built from commit are, and
// without a commit those of the newest release built from main.
func URL(commit string) string {
	if commit == "" {
		return releases + "/edge"
	}
	return releases + "/edge-" + commit
}

// Fetch downloads the file name of the release at url into dir, checks
// it against the release's sha256sums.txt, and returns its path. A file
// that doesn't match is removed. progress, if not nil, is told how many
// bytes of the file are there, of how many, as they come, if the
// download says its size.
func Fetch(ctx context.Context, client *http.Client, url, name, dir string, progress func(complete, total int64)) (string, error) {
	sums, _, err := get(ctx, client, url+"/sha256sums.txt")
	if err != nil {
		return "", err
	}
	defer sums.Close()
	listed, err := io.ReadAll(io.LimitReader(sums, 1<<20))
	if err != nil {
		return "", fmt.Errorf("downloading %s/sha256sums.txt: %w", url, err)
	}
	want := ""
	for line := range strings.Lines(string(listed)) {
		if sum, file, ok := strings.Cut(strings.TrimSpace(line), "  "); ok && file == name {
			want = sum
		}
	}
	if want == "" {
		return "", fmt.Errorf("%s/sha256sums.txt doesn't list %s", url, name)
	}

	content, size, err := get(ctx, client, url+"/"+name)
	if err != nil {
		return "", err
	}
	defer content.Close()
	path := filepath.Join(dir, name)
	file, err := os.Create(path)
	if err != nil {
		return "", err
	}
	sum := sha256.New()
	to := io.MultiWriter(file, sum)
	if progress != nil && size > 0 {
		to = io.MultiWriter(to, &counter{total: size, progress: progress})
	}
	_, err = io.Copy(to, content)
	if cerr := file.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = context.Cause(ctx)
	}
	if err == nil && hex.EncodeToString(sum.Sum(nil)) != want {
		err = fmt.Errorf("it doesn't match its checksum in sha256sums.txt")
	}
	if err != nil {
		os.Remove(path)
		return "", fmt.Errorf("downloading %s/%s: %w", url, name, err)
	}
	return path, nil
}

// ctxReadCloser stops reading as soon as ctx is done and returns its cause.
type ctxReadCloser struct {
	ctx context.Context
	rc  io.ReadCloser
}

func (r ctxReadCloser) Read(p []byte) (int, error) {
	if err := context.Cause(r.ctx); err != nil {
		return 0, err
	}
	n, err := r.rc.Read(p)
	if cerr := context.Cause(r.ctx); cerr != nil {
		return 0, cerr
	}
	return n, err
}

func (r ctxReadCloser) Close() error {
	return r.rc.Close()
}

// counter tells progress how many of total bytes were written to it.
type counter struct {
	complete, total int64
	progress        func(complete, total int64)
}

func (c *counter) Write(p []byte) (int, error) {
	c.complete += int64(len(p))
	c.progress(c.complete, c.total)
	return len(p), nil
}

// get is the body of url, and its size, or -1 if the answer doesn't
// say it.
func get(ctx context.Context, client *http.Client, url string) (io.ReadCloser, int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, err
	}
	res, err := client.Do(req)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		return nil, 0, fmt.Errorf("downloading %s: %w", url, err)
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return nil, 0, fmt.Errorf("downloading %s: %s", url, res.Status)
	}
	return ctxReadCloser{ctx: ctx, rc: res.Body}, res.ContentLength, nil
}
