package cli

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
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

func clusterStoreRelPaths(t storeTarget) (yamlRel, ymlRel string) {
	if t.kind == storeCluster {
		return filepath.Join("secrets", "cluster.enc.yaml"), filepath.Join("secrets", "cluster.enc.yml")
	}
	return filepath.Join("secrets", t.project, t.environment, t.app+".enc.yaml"),
		filepath.Join("secrets", t.project, t.environment, t.app+".enc.yml")
}

func resolveClusterStoreRel(clusterDir string, t storeTarget, forInit bool) (rel string, exists bool, err error) {
	yamlRel, ymlRel := clusterStoreRelPaths(t)
	yamlPath := filepath.Join(clusterDir, yamlRel)
	ymlPath := filepath.Join(clusterDir, ymlRel)
	if err := checkNoSymlinkUnderClusterSecrets(clusterDir, filepath.Dir(yamlPath)); err != nil {
		return "", false, err
	}
	yamlInfo, yamlErr := os.Lstat(yamlPath)
	if yamlErr != nil && !errors.Is(yamlErr, fs.ErrNotExist) {
		return "", false, yamlErr
	}
	ymlInfo, ymlErr := os.Lstat(ymlPath)
	if ymlErr != nil && !errors.Is(ymlErr, fs.ErrNotExist) {
		return "", false, ymlErr
	}
	hasYAML := yamlErr == nil
	hasYML := ymlErr == nil
	if hasYAML && hasYML {
		return "", false, fmt.Errorf("ambiguous secret store: both %s and %s exist; remove one", filepath.ToSlash(yamlRel), filepath.ToSlash(ymlRel))
	}
	if hasYAML && yamlInfo.Mode()&os.ModeSymlink != 0 {
		return "", false, fmt.Errorf("refusing symlink %s inside cluster secrets directory", yamlPath)
	}
	if hasYML && ymlInfo.Mode()&os.ModeSymlink != 0 {
		return "", false, fmt.Errorf("refusing symlink %s inside cluster secrets directory", ymlPath)
	}
	if forInit {
		if hasYAML {
			return "", true, fmt.Errorf("%s: %w", yamlPath, os.ErrExist)
		}
		if hasYML {
			return "", true, fmt.Errorf("%s: %w", ymlPath, os.ErrExist)
		}
		return yamlRel, false, nil
	}
	if hasYML {
		return ymlRel, true, nil
	}
	return yamlRel, hasYAML, nil
}

func resolveLocalPath(env Env, raw string) string {
	if filepath.IsAbs(raw) {
		return raw
	}
	return filepath.Join(env.dir(), raw)
}

func checkLocalBrokenSymlink(path, label string) error {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return nil
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%s: broken symbolic link", label)
	} else if err != nil {
		return err
	}
	return nil
}

func reResolveClusterStore(clusterDir string, target storeTarget, forInit bool) (resolvedStore, error) {
	d, err := clusterdir.Open(clusterDir)
	if err != nil {
		return resolvedStore{}, err
	}
	rel, _, err := resolveClusterStoreRel(d.Path, target, forInit)
	if err != nil {
		return resolvedStore{}, err
	}
	return resolvedStore{
		target:     target,
		path:       filepath.Join(d.Path, rel),
		relPath:    filepath.ToSlash(rel),
		clusterDir: d.Path,
		clusterRef: d.Cluster.Ref,
		label:      fmt.Sprintf("cluster %s: %s", d.Cluster.Ref, filepath.ToSlash(rel)),
	}, nil
}

func resolveStoreTarget(env Env, cmd *cli.Command, target storeTarget, allowClusterFlagsOnLocal, forInit bool) (resolvedStore, error) {
	if !target.isCluster() {
		if !allowClusterFlagsOnLocal && (cmd.IsSet("cluster") || cmd.IsSet("dir")) {
			return resolvedStore{}, fmt.Errorf("local secret store %q does not take -c/--cluster or -C/--dir", target.raw)
		}
		p := resolveLocalPath(env, target.raw)
		if !forInit {
			if err := checkLocalBrokenSymlink(p, target.raw); err != nil {
				return resolvedStore{}, err
			}
		}
		return resolvedStore{
			target: target,
			path:   p,
			label:  target.raw,
		}, nil
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		return resolvedStore{}, err
	}
	rel, _, err := resolveClusterStoreRel(d.Path, target, forInit)
	if err != nil {
		return resolvedStore{}, err
	}
	return resolvedStore{
		target:     target,
		path:       filepath.Join(d.Path, rel),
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
