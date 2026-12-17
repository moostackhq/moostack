package deploy

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
)

type SecretStoreKind int

const (
	SecretStoreLocal SecretStoreKind = iota
	SecretStoreCluster
	SecretStoreClusterApp
)

type SecretStoreTarget struct {
	Kind        SecretStoreKind
	Raw         string
	Project     string
	Environment string
	App         string
}

type SecretStoreInfo struct {
	Path       string
	InCluster  bool
	PlanLabel  string
	CmdTarget  string
	ClusterRef string
}

func ParseSecretStoreTarget(arg string) (SecretStoreTarget, error) {
	if strings.TrimSpace(arg) == "" {
		return SecretStoreTarget{}, errors.New("secret store target is empty")
	}
	if arg == "cluster" {
		return SecretStoreTarget{Kind: SecretStoreCluster, Raw: arg}, nil
	}
	if rest, ok := strings.CutPrefix(arg, "cluster:"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) != 3 {
			return SecretStoreTarget{}, fmt.Errorf("invalid cluster secret store target %q: expected cluster:<project>/<environment>/<app>", arg)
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
				return SecretStoreTarget{}, fmt.Errorf("invalid cluster secret store target %q: %s %w", arg, n.label, err)
			}
		}
		return SecretStoreTarget{
			Kind:        SecretStoreClusterApp,
			Raw:         arg,
			Project:     parts[0],
			Environment: parts[1],
			App:         parts[2],
		}, nil
	}
	return SecretStoreTarget{Kind: SecretStoreLocal, Raw: arg}, nil
}

func ValidateDeploySecretTarget(t SecretStoreTarget) error {
	switch t.Kind {
	case SecretStoreLocal:
		if strings.TrimSpace(t.Raw) == "" {
			return errors.New("secret store target is empty")
		}
		return nil
	case SecretStoreCluster:
		return errors.New("cluster secret store cannot be used with mooctl deploy; use an app secret store (secrets.<environment>.enc.yaml or cluster:<project>/<environment>/<app>)")
	case SecretStoreClusterApp:
		for _, n := range [3]struct {
			label string
			val   string
		}{
			{"project", t.Project},
			{"environment", t.Environment},
			{"app", t.App},
		} {
			if err := model.CheckName(n.val); err != nil {
				return fmt.Errorf("invalid cluster secret store target %q: %s %w", sanitizeDisplay(t.Raw), n.label, err)
			}
		}
		return nil
	default:
		return fmt.Errorf("invalid secret store target kind %d", t.Kind)
	}
}

func validateAppRefForSecrets(appRef model.AppRef) error {
	for _, n := range [3]struct {
		label string
		val   string
	}{
		{"project", appRef.Project},
		{"environment", appRef.Environment},
		{"app", appRef.Name},
	} {
		if err := model.CheckName(n.val); err != nil {
			return fmt.Errorf("invalid app ref for secret store: %s %w", n.label, err)
		}
	}
	return nil
}

func verifySecretStoreSafeBeforeUnlock(clusterDir string, info SecretStoreInfo) error {
	if info.InCluster {
		if err := checkNoSymlinkUnderClusterSecrets(clusterDir, filepath.Dir(info.Path)); err != nil {
			return err
		}
		fi, err := os.Lstat(info.Path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink %s inside cluster secrets directory", info.Path)
		}
		return nil
	}
	return checkLocalBrokenSymlink(info.Path, info.PlanLabel)
}

func resolveLocalSecretPath(appDir, raw string) string {
	if filepath.IsAbs(raw) {
		return raw
	}
	if appDir == "" {
		appDir = "."
	}
	return filepath.Join(appDir, raw)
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

func clusterStoreRelPaths(t SecretStoreTarget) (yamlRel, ymlRel string) {
	if t.Kind == SecretStoreCluster {
		return filepath.Join("secrets", "cluster.enc.yaml"), filepath.Join("secrets", "cluster.enc.yml")
	}
	return filepath.Join("secrets", t.Project, t.Environment, t.App+".enc.yaml"),
		filepath.Join("secrets", t.Project, t.Environment, t.App+".enc.yml")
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

func resolveClusterStoreRel(clusterDir string, t SecretStoreTarget) (rel string, exists bool, err error) {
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
	if hasYML {
		return ymlRel, true, nil
	}
	return yamlRel, hasYAML, nil
}

func ResolveSecretStore(appDir string, d *clusterdir.Dir, appRef model.AppRef, override *SecretStoreTarget) (SecretStoreInfo, error) {
	if override != nil {
		if err := ValidateDeploySecretTarget(*override); err != nil {
			return SecretStoreInfo{}, err
		}
		if override.Kind == SecretStoreLocal {
			p := resolveLocalSecretPath(appDir, override.Raw)
			if err := checkLocalBrokenSymlink(p, override.Raw); err != nil {
				return SecretStoreInfo{}, err
			}
			if _, err := os.Stat(p); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return SecretStoreInfo{}, &NoSecretStoreError{
						AppRef:     appRef,
						ClusterRef: d.Cluster.Ref,
						Override:   override,
					}
				}
				return SecretStoreInfo{}, err
			}
			return SecretStoreInfo{
				Path:      p,
				InCluster: false,
				PlanLabel: override.Raw,
				CmdTarget: override.Raw,
			}, nil
		}
		rel, exists, err := resolveClusterStoreRel(d.Path, *override)
		if err != nil {
			return SecretStoreInfo{}, err
		}
		if !exists {
			return SecretStoreInfo{}, &NoSecretStoreError{
				AppRef:         appRef,
				ClusterRef:     d.Cluster.Ref,
				Override:       override,
				ClusterRelPath: filepath.ToSlash(rel),
			}
		}
		p := filepath.Join(d.Path, rel)
		return SecretStoreInfo{
			Path:       p,
			InCluster:  true,
			PlanLabel:  fmt.Sprintf("cluster %s (%s)", d.Cluster.Ref, filepath.ToSlash(rel)),
			CmdTarget:  override.Raw,
			ClusterRef: d.Cluster.Ref,
		}, nil
	}

	if err := validateAppRefForSecrets(appRef); err != nil {
		return SecretStoreInfo{}, err
	}

	localYAMLName := fmt.Sprintf("secrets.%s.enc.yaml", appRef.Environment)
	localYMLName := fmt.Sprintf("secrets.%s.enc.yml", appRef.Environment)
	appTarget := SecretStoreTarget{
		Kind:        SecretStoreClusterApp,
		Raw:         fmt.Sprintf("cluster:%s/%s/%s", appRef.Project, appRef.Environment, appRef.Name),
		Project:     appRef.Project,
		Environment: appRef.Environment,
		App:         appRef.Name,
	}
	clusterYAMLRel, clusterYMLRel := clusterStoreRelPaths(appTarget)
	clusterYAMLPath := filepath.Join(d.Path, clusterYAMLRel)
	clusterYMLPath := filepath.Join(d.Path, clusterYMLRel)
	if err := checkNoSymlinkUnderClusterSecrets(d.Path, filepath.Dir(clusterYAMLPath)); err != nil {
		return SecretStoreInfo{}, err
	}

	type candidate struct {
		path      string
		inCluster bool
		planLabel string
		cmdTarget string
		info      os.FileInfo
	}
	candidates := []candidate{
		{
			path:      resolveLocalSecretPath(appDir, localYAMLName),
			inCluster: false,
			planLabel: localYAMLName,
			cmdTarget: localYAMLName,
		},
		{
			path:      resolveLocalSecretPath(appDir, localYMLName),
			inCluster: false,
			planLabel: localYMLName,
			cmdTarget: localYMLName,
		},
		{
			path:      clusterYAMLPath,
			inCluster: true,
			planLabel: fmt.Sprintf("cluster %s (%s)", d.Cluster.Ref, filepath.ToSlash(clusterYAMLRel)),
			cmdTarget: appTarget.Raw,
		},
		{
			path:      clusterYMLPath,
			inCluster: true,
			planLabel: fmt.Sprintf("cluster %s (%s)", d.Cluster.Ref, filepath.ToSlash(clusterYMLRel)),
			cmdTarget: appTarget.Raw,
		},
	}

	var found []candidate
	for _, c := range candidates {
		info, err := os.Lstat(c.path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return SecretStoreInfo{}, err
		}
		c.info = info
		found = append(found, c)
	}

	switch len(found) {
	case 0:
		return SecretStoreInfo{}, &NoSecretStoreError{
			AppRef:        appRef,
			ClusterRef:    d.Cluster.Ref,
			LocalFileName: localYAMLName,
			ClusterTarget: appTarget.Raw,
		}
	case 1:
		chosen := found[0]
		if chosen.inCluster {
			if chosen.info.Mode()&os.ModeSymlink != 0 {
				return SecretStoreInfo{}, fmt.Errorf("refusing symlink %s inside cluster secrets directory", chosen.path)
			}
		} else if chosen.info.Mode()&os.ModeSymlink != 0 {
			if _, err := os.Stat(chosen.path); errors.Is(err, os.ErrNotExist) {
				return SecretStoreInfo{}, fmt.Errorf("%s: broken symbolic link", chosen.path)
			} else if err != nil {
				return SecretStoreInfo{}, err
			}
		}
		return SecretStoreInfo{
			Path:       chosen.path,
			InCluster:  chosen.inCluster,
			PlanLabel:  chosen.planLabel,
			CmdTarget:  chosen.cmdTarget,
			ClusterRef: d.Cluster.Ref,
		}, nil
	case 2:
		if found[0].inCluster && found[1].inCluster {
			return SecretStoreInfo{}, fmt.Errorf("ambiguous secret store: both %s and %s exist; remove one", found[0].planLabel, found[1].planLabel)
		}
		return SecretStoreInfo{}, fmt.Errorf("ambiguous secret store: both %s and %s exist; remove one or pass --secrets <store> (or MOOCTL_SECRETS)", found[0].planLabel, found[1].planLabel)
	default:
		labels := make([]string, len(found))
		for i, c := range found {
			labels[i] = c.planLabel
		}
		return SecretStoreInfo{}, fmt.Errorf("ambiguous secret store: multiple stores exist (%s); remove all but one or pass --secrets <store> (or MOOCTL_SECRETS)", strings.Join(labels, ", "))
	}
}
