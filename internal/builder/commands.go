package builder

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

type BuildPlanOptions struct {
	SrcDir      string
	OutDir      string
	Subpath     string
	AppFileMode bool
	EnvOverlay  string
	TargetsJSON string
	AppRef      model.AppRef
}

// RunBuildPlan produces plan.json and targets.tsv inside opts.OutDir.
// In appfile mode, it parses app.yaml (and optional app.<env>.yaml) from the
// cloned repository; otherwise it validates the pre-supplied UI targets.
func RunBuildPlan(opts BuildPlanOptions) error {
	if opts.OutDir == "" {
		return errors.New("output directory is required")
	}
	if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
		return fmt.Errorf("creating plan output directory: %w", err)
	}

	var plan BuildPlanFile
	if opts.AppFileMode {
		if opts.SrcDir == "" {
			return errors.New("source directory is required in appfile mode")
		}
		srcReal, err := filepath.EvalSymlinks(opts.SrcDir)
		if err != nil {
			return fmt.Errorf("resolving repository root: %w", err)
		}
		appDir := srcReal
		if opts.Subpath != "" {
			joined := filepath.Join(srcReal, filepath.FromSlash(opts.Subpath))
			appReal, err := filepath.EvalSymlinks(joined)
			if err != nil {
				return fmt.Errorf("resolving subpath %q: %w", opts.Subpath, err)
			}
			rel, err := filepath.Rel(srcReal, appReal)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return fmt.Errorf("subpath %q escapes repository root", opts.Subpath)
			}
			appDir = appReal
		}
		f, err := appfile.Read(appDir, opts.EnvOverlay)
		if err != nil {
			return fmt.Errorf("reading app.yaml from repository: %w", err)
		}
		if opts.AppRef.Project != "" && (f.Ref.Project != opts.AppRef.Project || f.Ref.Environment != opts.AppRef.Environment || f.Ref.Name != opts.AppRef.Name) {
			return fmt.Errorf("repository app.yaml declares %s, expected %s", f.Ref, opts.AppRef)
		}
		spec := f.ToAppSpec(nil, nil)
		plan.AppRef = f.Ref
		plan.Spec = &spec
		if len(f.CronFrom) > 0 {
			plan.CronFrom = maps.Clone(f.CronFrom)
		}

		addBuild := func(kind, name string, b appfile.Build) error {
			var mode model.GitBuildMode
			var absDir string
			switch {
			case b.Railpack != "":
				mode = model.GitBuildRailpack
				absDir = b.Railpack
			case b.Dockerfile != "":
				mode = model.GitBuildFile
				absDir = b.Dockerfile
			default:
				return nil
			}
			dirReal, err := filepath.EvalSymlinks(absDir)
			if err != nil {
				return fmt.Errorf("resolving %s %s build directory %q: %w", kind, name, absDir, err)
			}
			rel, err := filepath.Rel(srcReal, dirReal)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return fmt.Errorf("%s %s build directory %q escapes repository root", kind, name, absDir)
			}
			repo := f.Ref.Project + "/" + f.Ref.Environment + "/" + f.Ref.Name + "/" + name
			if kind == "cron" {
				repo = f.Ref.Project + "/" + f.Ref.Environment + "/" + f.Ref.Name + "/cron/" + name
			}
			plan.Targets = append(plan.Targets, model.BuildTarget{
				Name:       name,
				Kind:       kind,
				Repository: repo,
				Mode:       mode,
				Context:    filepath.ToSlash(rel),
			})
			return nil
		}
		for _, name := range slices.Sorted(maps.Keys(f.ContainerBuilds)) {
			if err := addBuild("container", name, f.ContainerBuilds[name]); err != nil {
				return err
			}
		}
		for _, name := range slices.Sorted(maps.Keys(f.CronBuilds)) {
			if err := addBuild("cron", name, f.CronBuilds[name]); err != nil {
				return err
			}
		}
	} else {
		var targets []model.BuildTarget
		if err := json.Unmarshal([]byte(opts.TargetsJSON), &targets); err != nil {
			return fmt.Errorf("parsing targets JSON: %w", err)
		}
		for _, t := range targets {
			if strings.TrimSpace(t.Name) == "" || !isCleanRepoName(t.Repository) {
				return fmt.Errorf("build target %q has invalid name or repository %q", t.Name, t.Repository)
			}
			if t.Mode != model.GitBuildFile && t.Mode != model.GitBuildRailpack {
				return fmt.Errorf("build target %q has unsupported mode %q", t.Name, t.Mode)
			}
			if strings.ContainsAny(t.Context+t.BuildFile, ",\\\x00\r\n\t") || strings.Contains(t.Context, "..") || strings.Contains(t.BuildFile, "..") {
				return fmt.Errorf("build target %q has invalid context or build file path", t.Name)
			}
		}
		plan.AppRef = opts.AppRef
		plan.Targets = targets
	}

	if rawCommit, err := os.ReadFile(filepath.Join(opts.OutDir, "commit")); err == nil {
		if sha := strings.TrimSpace(string(rawCommit)); sha != "" {
			if !isValidCommitSHA(sha) {
				return fmt.Errorf("invalid commit SHA %q in %s", sha, filepath.Join(opts.OutDir, "commit"))
			}
			plan.CommitSHA = sha
		}
	}

	rawPlan, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding plan.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(opts.OutDir, "plan.json"), rawPlan, 0o644); err != nil {
		return fmt.Errorf("writing plan.json: %w", err)
	}

	var tsv strings.Builder
	for i, t := range plan.Targets {
		ctxDir := cmp.Or(t.Context, ".")
		bfile := cmp.Or(t.BuildFile, "Dockerfile")
		if strings.ContainsAny(ctxDir+bfile+t.Repository, "\t\r\n") {
			return fmt.Errorf("build target %q contains invalid control characters", t.Name)
		}
		fmt.Fprintf(&tsv, "%d\t%s\t%s\t%s\t%s\n", i, t.Mode, ctxDir, bfile, t.Repository)
	}
	if err := os.WriteFile(filepath.Join(opts.OutDir, "targets.tsv"), []byte(tsv.String()), 0o644); err != nil {
		return fmt.Errorf("writing targets.tsv: %w", err)
	}
	return nil
}

type BuildPushOptions struct {
	PlanPath  string
	OutDir    string
	Endpoint  string
	TokenFile string
	BuildID   string
	Arch      string
	PlanOnly  bool
	Stdout    io.Writer
}

// RunBuildPush pushes every built OCI layout in opts.OutDir through Moostack
// server's scoped internal registry proxy and submits the resulting image refs
// (and parsed AppSpec in appfile mode) to /internal/builds/<id>/result.
func RunBuildPush(ctx context.Context, opts BuildPushOptions) error {
	if opts.Stdout == nil {
		opts.Stdout = io.Discard
	}
	rawPlan, err := os.ReadFile(opts.PlanPath)
	if err != nil {
		return fmt.Errorf("reading build plan: %w", err)
	}
	var plan BuildPlanFile
	if err := json.Unmarshal(rawPlan, &plan); err != nil {
		return fmt.Errorf("decoding build plan: %w", err)
	}
	tokBytes, err := os.ReadFile(opts.TokenFile)
	if err != nil {
		return fmt.Errorf("reading build push token: %w", err)
	}
	token := strings.TrimSpace(string(tokBytes))
	if token == "" {
		return errors.New("build push token is empty")
	}
	baseURL, err := url.Parse(strings.TrimRight(opts.Endpoint, "/"))
	if err != nil || (baseURL.Scheme != "http" && baseURL.Scheme != "https") || baseURL.Host == "" {
		return fmt.Errorf("invalid builder proxy endpoint %q", opts.Endpoint)
	}

	httpClient := &http.Client{Timeout: 10 * time.Minute}
	baseTransport := http.DefaultTransport.(*http.Transport).Clone()
	baseTransport.ResponseHeaderTimeout = 60 * time.Second
	proxyTr := &builderProxyTransport{
		base:  baseURL,
		token: token,
		rt:    baseTransport,
	}

	report := BuildResultReport{
		Spec:         plan.Spec,
		CronFrom:     maps.Clone(plan.CronFrom),
		Targets:      slices.Clone(plan.Targets),
		BuiltImages:  make(map[string]string),
		BuiltCron:    make(map[string]string),
		Architecture: opts.Arch,
		CommitSHA:    plan.CommitSHA,
	}

	if !opts.PlanOnly {
		for i, target := range plan.Targets {
			layoutPath, cleanup, err := resolveLayoutPath(opts.OutDir, i)
			if err != nil {
				return fmt.Errorf("locating built image for %s: %w", target.Name, err)
			}
			fmt.Fprintf(opts.Stdout, "[push] pushing %s (%s)...\n", target.Repository, opts.Arch)
			digestHex, pushErr := registry.PushWithTransport(ctx, map[string]string{opts.Arch: layoutPath}, registry.Name, target.Repository, proxyTr, nil)
			cleanup()
			if pushErr != nil {
				return fmt.Errorf("pushing %s: %w", target.Repository, pushErr)
			}
			fullRef := registry.Name + "/" + target.Repository + "@sha256:" + digestHex
			if target.Kind == "cron" {
				report.BuiltCron[target.Name] = fullRef
			} else {
				report.BuiltImages[target.Name] = fullRef
			}
			fmt.Fprintf(opts.Stdout, "[push] pushed %s\n", fullRef)
		}
	}

	body, err := json.Marshal(report)
	if err != nil {
		return fmt.Errorf("encoding build result report: %w", err)
	}
	reportURL := baseURL.String() + "/internal/builds/" + url.PathEscape(opts.BuildID) + "/result"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reportURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("reporting build result: %w", err)
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("reporting build result: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

func resolveLayoutPath(outDir string, idx int) (string, func(), error) {
	dirCandidate := filepath.Join(outDir, strconv.Itoa(idx))
	if info, err := os.Stat(dirCandidate); err == nil && info.IsDir() {
		return dirCandidate, func() {}, nil
	}
	tarCandidate := filepath.Join(outDir, strconv.Itoa(idx)+".tar")
	if info, err := os.Stat(tarCandidate); err == nil && !info.IsDir() {
		tmpDir, err := os.MkdirTemp("", "moostack-oci-*")
		if err != nil {
			return "", nil, err
		}
		if err := untarOCI(tarCandidate, tmpDir); err != nil {
			_ = os.RemoveAll(tmpDir)
			return "", nil, err
		}
		return tmpDir, func() { _ = os.RemoveAll(tmpDir) }, nil
	}
	return "", nil, fmt.Errorf("neither %s nor %s exists", dirCandidate, tarCandidate)
}

const (
	maxOCIArchiveFiles = 1024
	maxOCIArchiveBytes = 4 << 30 // 4 GiB
)

func untarOCI(tarPath, dstDir string) error {
	f, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(f)
	var fileCount int
	var totalBytes int64
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		fileCount++
		if fileCount > maxOCIArchiveFiles {
			return fmt.Errorf("archive exceeds %d entries", maxOCIArchiveFiles)
		}
		clean := filepath.Clean(filepath.FromSlash(h.Name))
		if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return fmt.Errorf("archive entry %q escapes destination", h.Name)
		}
		target := filepath.Join(dstDir, clean)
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
			rem := maxOCIArchiveBytes - totalBytes
			n, copyErr := io.Copy(out, io.LimitReader(tr, rem+1))
			closeErr := out.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			totalBytes += n
			if totalBytes > maxOCIArchiveBytes {
				return fmt.Errorf("archive exceeds %d bytes", maxOCIArchiveBytes)
			}
		default:
			return fmt.Errorf("unsupported archive entry %q (type %d)", h.Name, h.Typeflag)
		}
	}
}

type builderProxyTransport struct {
	base  *url.URL
	token string
	rt    http.RoundTripper
}

func (t *builderProxyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil {
		return nil, errors.New("missing request URL")
	}
	if req.URL.Host != "" && req.URL.Host != registry.Name && req.URL.Host != t.base.Host {
		return nil, fmt.Errorf("refusing unexpected registry host %q", req.URL.Host)
	}
	out := req.Clone(req.Context())
	out.URL.Scheme = t.base.Scheme
	out.URL.Host = t.base.Host
	out.Host = t.base.Host
	cleaned := path.Clean(out.URL.Path)
	if cleaned != "/v2" && !strings.HasPrefix(cleaned, "/v2/") {
		return nil, fmt.Errorf("refusing unexpected registry path %q", out.URL.Path)
	}
	out.Header.Set("Authorization", "Bearer "+t.token)
	return t.rt.RoundTrip(out)
}
