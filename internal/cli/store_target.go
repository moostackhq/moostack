package cli

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/model"
)

type storeKind int

const (
	storeLocal storeKind = iota
	storeCluster
	storeClusterApp
)

type storeTarget struct {
	kind        storeKind
	raw         string
	project     string
	environment string
	app         string
}

func (t storeTarget) isCluster() bool {
	return t.kind != storeLocal
}

func parseStoreTarget(arg string) (storeTarget, error) {
	if strings.TrimSpace(arg) == "" {
		return storeTarget{}, errors.New("secret store target is empty")
	}
	if arg == "cluster" {
		return storeTarget{kind: storeCluster, raw: arg}, nil
	}
	if rest, ok := strings.CutPrefix(arg, "cluster:"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) != 3 {
			return storeTarget{}, fmt.Errorf("invalid cluster secret store target %q: expected cluster:<project>/<environment>/<app>", arg)
		}
		names := [3]struct {
			label string
			val   string
		}{
			{"project", parts[0]},
			{"environment", parts[1]},
			{"app", parts[2]},
		}
		for _, n := range names {
			if err := model.CheckName(n.val); err != nil {
				return storeTarget{}, fmt.Errorf("invalid cluster secret store target %q: %s %w", arg, n.label, err)
			}
		}
		return storeTarget{
			kind:        storeClusterApp,
			raw:         arg,
			project:     parts[0],
			environment: parts[1],
			app:         parts[2],
		}, nil
	}
	return storeTarget{kind: storeLocal, raw: arg}, nil
}

type resolvedStore struct {
	target     storeTarget
	path       string
	relPath    string
	clusterDir string
	clusterRef string
	label      string
}

func (r resolvedStore) isCluster() bool {
	return r.target.isCluster()
}

func (r resolvedStore) secretCmd(op string) string {
	if r.isCluster() {
		return fmt.Sprintf("mooctl -c %s secret %s %s", r.clusterRef, op, r.target.raw)
	}
	return fmt.Sprintf("mooctl secret %s %s", op, r.target.raw)
}

func clusterStoreRelPath(t storeTarget) string {
	if t.kind == storeCluster {
		return filepath.Join("secrets", "cluster.enc.yaml")
	}
	return filepath.Join("secrets", t.project, t.environment, t.app+".enc.yaml")
}

func resolveLocalPath(env Env, raw string) string {
	if filepath.IsAbs(raw) {
		return raw
	}
	return filepath.Join(env.dir(), raw)
}

func resolveStoreTarget(env Env, cmd *cli.Command, target storeTarget, allowClusterFlagsOnLocal bool) (resolvedStore, error) {
	if !target.isCluster() {
		if !allowClusterFlagsOnLocal && (cmd.IsSet("cluster") || cmd.IsSet("dir")) {
			return resolvedStore{}, fmt.Errorf("local secret store %q does not take -c/--cluster or -C/--dir", target.raw)
		}
		return resolvedStore{
			target: target,
			path:   resolveLocalPath(env, target.raw),
			label:  target.raw,
		}, nil
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		return resolvedStore{}, err
	}
	rel := clusterStoreRelPath(target)
	full := filepath.Join(d.Path, rel)
	if err := checkNoSymlinkUnderClusterSecrets(d.Path, full); err != nil {
		return resolvedStore{}, err
	}
	return resolvedStore{
		target:     target,
		path:       full,
		relPath:    filepath.ToSlash(rel),
		clusterDir: d.Path,
		clusterRef: d.Cluster.Ref,
		label:      fmt.Sprintf("cluster %s: %s", d.Cluster.Ref, filepath.ToSlash(rel)),
	}, nil
}

func checkNoSymlinkUnderClusterSecrets(clusterDir, targetPath string) error {
	rel, err := filepath.Rel(clusterDir, targetPath)
	if err != nil {
		return err
	}
	if rel == "." || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("secret store path %s escapes cluster directory %s", targetPath, clusterDir)
	}
	cur := clusterDir
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink %s inside cluster secrets directory", cur)
		}
	}
	return nil
}

func createClusterSecretDirs(clusterDir, targetPath string, fault func(step string) error) ([]string, error) {
	rel, err := filepath.Rel(clusterDir, filepath.Dir(targetPath))
	if err != nil {
		return nil, err
	}
	if rel == "." || strings.HasPrefix(rel, "..") {
		return nil, fmt.Errorf("secret store path %s escapes cluster directory %s", targetPath, clusterDir)
	}
	parts := strings.Split(rel, string(filepath.Separator))
	cur := clusterDir
	var created []string
	for _, part := range parts {
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				pruneCreatedDirs(created)
				return nil, fmt.Errorf("refusing symlink %s inside cluster secrets directory", cur)
			}
			if !info.IsDir() {
				pruneCreatedDirs(created)
				return nil, fmt.Errorf("%s exists and is not a directory", cur)
			}
			continue
		}
		if !errors.Is(err, fs.ErrNotExist) {
			pruneCreatedDirs(created)
			return nil, err
		}
		if fault != nil {
			if ferr := fault("before-mkdir:" + part); ferr != nil {
				pruneCreatedDirs(created)
				return nil, ferr
			}
		}
		if err := os.Mkdir(cur, 0o755); err != nil {
			if errors.Is(err, fs.ErrExist) {
				info2, lerr := os.Lstat(cur)
				if lerr == nil && info2.Mode()&os.ModeSymlink == 0 && info2.IsDir() {
					continue
				}
			}
			pruneCreatedDirs(created)
			return nil, err
		}
		created = append(created, cur)
		if fault != nil {
			if ferr := fault("after-mkdir:" + part); ferr != nil {
				pruneCreatedDirs(created)
				return nil, ferr
			}
		}
	}
	return created, nil
}

func pruneCreatedDirs(created []string) {
	for i := len(created) - 1; i >= 0; i-- {
		_ = os.Remove(created[i])
	}
}
