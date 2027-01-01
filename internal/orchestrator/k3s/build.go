package k3s

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
)

const (
	buildJobTimeout     = 30 * time.Minute
	buildCleanupTimeout = 20 * time.Second
	buildCachePVCSize   = "5Gi"
)

func buildkitdTOML(maxParallelism int) string {
	if maxParallelism < 1 {
		maxParallelism = 1
	}
	return fmt.Sprintf(`[worker.oci]
  enabled = true
  max-parallelism = %d
  gc = true
  reservedSpace = "512MB"
  maxUsedSpace = "2GB"
`, maxParallelism)
}

func buildsSystemObjects(nodeIPs []netip.Addr) []*unstructured.Unstructured {
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Namespace",
			"metadata": map[string]any{
				"name":   buildsNamespace,
				"labels": buildsNamespaceLabels(),
			},
		}},
		{Object: map[string]any{
			"apiVersion": "networking.k8s.io/v1",
			"kind":       "NetworkPolicy",
			"metadata": map[string]any{
				"name":      defaultDenyPolicyName,
				"namespace": buildsNamespace,
				"labels":    systemLabels(partBuilds),
			},
			"spec": map[string]any{
				"podSelector": map[string]any{},
				"policyTypes": []any{"Ingress", "Egress"},
			},
		}},
		builderNetworkPolicyObject(nodeIPs),
	}
}

func builderNetworkPolicyObject(nodeIPs []netip.Addr) *unstructured.Unstructured {
	except := []any{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16"}
	excludedSet := map[string]struct{}{}
	for _, raw := range nodeIPs {
		if u := raw.Unmap(); u.Is4() {
			excludedSet[u.String()+"/32"] = struct{}{}
		}
	}
	for _, cidr := range slices.Sorted(maps.Keys(excludedSet)) {
		except = append(except, cidr)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      buildNetworkPolicyName,
			"namespace": buildsNamespace,
			"labels":    systemLabels(partBuilds),
		},
		"spec": map[string]any{
			"podSelector": map[string]any{},
			"policyTypes": []any{"Egress"},
			"egress": []any{
				map[string]any{
					"to": []any{
						map[string]any{
							"namespaceSelector": map[string]any{"matchLabels": namespaceSelectorLabels(kubeSystemNamespace)},
							"podSelector":       map[string]any{"matchLabels": kubeDNSPeerSelector()},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "UDP", "port": int64(53)},
						map[string]any{"protocol": "TCP", "port": int64(53)},
					},
				},
				map[string]any{
					"to": []any{
						map[string]any{
							"namespaceSelector": map[string]any{"matchLabels": namespaceSelectorLabels(systemNamespace)},
							"podSelector":       map[string]any{"matchLabels": consoleSelector()},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "TCP", "port": int64(builderPort)},
					},
				},
				map[string]any{
					"to": []any{
						map[string]any{
							"ipBlock": map[string]any{
								"cidr":   "0.0.0.0/0",
								"except": except,
							},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "TCP"},
					},
				},
			},
		},
	}}
}

func (a *api) reconcileBuilderNetworkPolicyNodes(ctx context.Context, nodeIPs []netip.Addr) error {
	existing, err := a.client.NetworkingV1().NetworkPolicies(buildsNamespace).Get(ctx, buildNetworkPolicyName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading builder network policy: %w", err)
	}
	if existing == nil || existing.DeletionTimestamp != nil {
		return nil
	}
	np := builderNetworkPolicyObject(nodeIPs)
	return a.objects().put(ctx, np, putOptions{check: refuseClusterTerminating})
}

func (a *api) serverImage(ctx context.Context) (string, error) {
	d, err := a.client.AppsV1().Deployments(systemNamespace).Get(ctx, consoleName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("reading server deployment image: %w", err)
	}
	if len(d.Spec.Template.Spec.Containers) == 0 || d.Spec.Template.Spec.Containers[0].Image == "" {
		return "", errors.New("server deployment has no container image")
	}
	return d.Spec.Template.Spec.Containers[0].Image, nil
}

func defaultBuilderRegistryEndpoint() string {
	return fmt.Sprintf("http://%s.%s.svc.cluster.local:%d", consoleName, systemNamespace, builderPort)
}

func (b *Backend) RunBuildJob(ctx context.Context, spec model.BuildJobSpec, onLog func(line string)) (model.BuildJobResult, error) {
	if ctx.Err() != nil {
		return model.BuildJobResult{}, context.Cause(ctx)
	}
	a, err := b.connect(ctx)
	if err != nil {
		return model.BuildJobResult{}, causeIfEnded(ctx, err)
	}
	if strings.TrimSpace(spec.ServerImage) == "" {
		img, err := a.serverImage(ctx)
		if err != nil {
			return model.BuildJobResult{}, err
		}
		spec.ServerImage = img
	}
	if strings.TrimSpace(spec.RegistryEndpoint) == "" {
		spec.RegistryEndpoint = defaultBuilderRegistryEndpoint()
	}

	if !spec.PlanOnly {
		if err := a.ensureBuildResources(ctx, spec); err != nil {
			return model.BuildJobResult{}, err
		}
	}

	job, err := buildJobObject(spec)
	if err != nil {
		return model.BuildJobResult{}, err
	}
	createdJob, err := a.client.BatchV1().Jobs(buildsNamespace).Create(ctx, job, metav1.CreateOptions{})
	if err != nil {
		return model.BuildJobResult{}, fmt.Errorf("creating build job: %w", err)
	}

	ownerRef := []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       createdJob.Name,
		UID:        createdJob.UID,
	}}
	pushSecretName := "push-token-" + spec.BuildID
	var gitSecretName string
	defer func() {
		a.cleanupBuildObjects(createdJob.Name, pushSecretName, gitSecretName)
	}()

	pushSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            pushSecretName,
			Namespace:       buildsNamespace,
			Labels:          buildJobLabels(spec.BuildID),
			OwnerReferences: ownerRef,
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			"token": spec.PushToken,
		},
	}
	if _, err := a.client.CoreV1().Secrets(buildsNamespace).Create(ctx, pushSec, metav1.CreateOptions{}); err != nil {
		return model.BuildJobResult{}, fmt.Errorf("creating ephemeral build push token secret: %w", err)
	}

	if spec.Credentials != nil {
		gitSecretName = "git-auth-" + spec.BuildID
		data := map[string]string{
			"kind": string(spec.Credentials.Kind),
		}
		if spec.Credentials.Username != "" {
			data["username"] = spec.Credentials.Username
		}
		if spec.Credentials.Token != "" {
			data["token"] = spec.Credentials.Token
		}
		if spec.Credentials.SSHKey != "" {
			key := spec.Credentials.SSHKey
			if !strings.HasSuffix(key, "\n") {
				key += "\n"
			}
			data["ssh-key"] = key
		}
		if spec.Credentials.KnownHosts != "" {
			data["known-hosts"] = spec.Credentials.KnownHosts
		}
		gitSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:            gitSecretName,
				Namespace:       buildsNamespace,
				Labels:          buildJobLabels(spec.BuildID),
				OwnerReferences: ownerRef,
			},
			Type:       corev1.SecretTypeOpaque,
			StringData: data,
		}
		if _, err := a.client.CoreV1().Secrets(buildsNamespace).Create(ctx, gitSec, metav1.CreateOptions{}); err != nil {
			return model.BuildJobResult{}, fmt.Errorf("creating ephemeral git auth secret: %w", err)
		}
	}

	return a.waitAndStreamBuildJob(ctx, createdJob, onLog)
}

func (a *api) ensureBuildResources(ctx context.Context, spec model.BuildJobSpec) error {
	cmData := map[string]string{
		"buildkitd.toml": buildkitdTOML(spec.MaxParallelism),
	}
	cm, err := a.client.CoreV1().ConfigMaps(buildsNamespace).Get(ctx, buildkitConfigName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = a.client.CoreV1().ConfigMaps(buildsNamespace).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      buildkitConfigName,
				Namespace: buildsNamespace,
				Labels:    systemLabelsString(partBuilds),
			},
			Data: cmData,
		}, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating buildkitd config: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("reading buildkitd config: %w", err)
	} else if cm.Data["buildkitd.toml"] != cmData["buildkitd.toml"] {
		cp := cm.DeepCopy()
		cp.Data = cmData
		if _, err := a.client.CoreV1().ConfigMaps(buildsNamespace).Update(ctx, cp, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("updating buildkitd config: %w", err)
		}
	}

	if spec.UseCache && !spec.PlanOnly {
		if err := a.ensureBuildCachePVC(ctx, spec.Architecture); err != nil {
			return err
		}
	}
	return nil
}

const pvcSelectedNodeAnnotation = "volume.kubernetes.io/selected-node"

func (a *api) ensureBuildCachePVC(ctx context.Context, targetArch string) error {
	pvc, err := a.client.CoreV1().PersistentVolumeClaims(buildsNamespace).Get(ctx, buildkitCachePVCName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("reading build cache PVC: %w", err)
	}
	if err == nil {
		recreate := pvc.DeletionTimestamp != nil || pvc.Status.Phase == corev1.ClaimLost
		if !recreate {
			pinnedNodes, pvMissing, perr := a.buildCachePinnedNodes(ctx, pvc)
			if perr != nil {
				return perr
			}
			if pvMissing {
				recreate = true
			}
			for _, nodeName := range pinnedNodes {
				if recreate {
					break
				}
				node, nerr := a.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				if apierrors.IsNotFound(nerr) {
					recreate = true
					break
				}
				if nerr != nil {
					return fmt.Errorf("checking build cache node %s: %w", nodeName, nerr)
				}
				if !buildCacheNodeUsable(node, targetArch) {
					recreate = true
					break
				}
			}
		}
		if !recreate {
			return nil
		}
		inUse, uerr := a.buildCacheInUseByActivePod(ctx)
		if uerr != nil {
			return uerr
		}
		if inUse {
			return errors.New("build cache PVC is currently mounted by an active build pod; retry once it finishes")
		}
		if pvc.DeletionTimestamp == nil {
			delOpts := metav1.DeleteOptions{}
			if pvc.UID != "" {
				uid := pvc.UID
				delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
			}
			if derr := a.client.CoreV1().PersistentVolumeClaims(buildsNamespace).Delete(ctx, buildkitCachePVCName, delOpts); derr != nil && !apierrors.IsNotFound(derr) && !apierrors.IsConflict(derr) {
				return fmt.Errorf("deleting orphaned build cache PVC: %w", derr)
			}
		}
		if werr := a.waitBuildCachePVCGone(ctx, pvc.UID); werr != nil {
			return werr
		}
	}

	sc := localStorageClass
	qty := resource.MustParse(buildCachePVCSize)
	_, err = a.client.CoreV1().PersistentVolumeClaims(buildsNamespace).Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      buildkitCachePVCName,
			Namespace: buildsNamespace,
			Labels:    systemLabelsString(partBuilds),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &sc,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: qty},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating build cache PVC: %w", err)
	}
	return nil
}

func buildCacheNodeUsable(node *corev1.Node, targetArch string) bool {
	if node == nil || node.Spec.Unschedulable {
		return false
	}
	for _, t := range node.Spec.Taints {
		if t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute {
			return false
		}
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue {
			return false
		}
	}
	if targetArch != "" {
		if arch := node.Labels[corev1.LabelArchStable]; arch != "" && arch != targetArch {
			return false
		}
	}
	return true
}

func (a *api) buildCacheInUseByActivePod(ctx context.Context) (bool, error) {
	pods, err := a.client.CoreV1().Pods(buildsNamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("listing build pods: %w", err)
	}
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == buildkitCachePVCName {
				return true, nil
			}
		}
	}
	return false, nil
}

func (a *api) buildCachePinnedNodes(ctx context.Context, pvc *corev1.PersistentVolumeClaim) ([]string, bool, error) {
	var nodes []string
	addNode := func(name string) {
		name = strings.TrimSpace(name)
		if name != "" && !slices.Contains(nodes, name) {
			nodes = append(nodes, name)
		}
	}
	if sel := pvc.Annotations[pvcSelectedNodeAnnotation]; sel != "" {
		addNode(sel)
	}
	pvMissing := false
	if pvc.Spec.VolumeName != "" {
		pv, err := a.client.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			pvMissing = true
		} else if err != nil {
			return nil, false, fmt.Errorf("reading build cache PV %s: %w", pvc.Spec.VolumeName, err)
		} else if pv.Spec.NodeAffinity != nil && pv.Spec.NodeAffinity.Required != nil {
			for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
				for _, e := range term.MatchExpressions {
					if e.Key == corev1.LabelHostname && e.Operator == corev1.NodeSelectorOpIn {
						for _, v := range e.Values {
							addNode(v)
						}
					}
				}
				for _, e := range term.MatchFields {
					if e.Key == "metadata.name" && e.Operator == corev1.NodeSelectorOpIn {
						for _, v := range e.Values {
							addNode(v)
						}
					}
				}
			}
		}
	}
	return nodes, pvMissing, nil
}

func (a *api) waitBuildCachePVCGone(ctx context.Context, oldUID types.UID) error {
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		cur, err := a.client.CoreV1().PersistentVolumeClaims(buildsNamespace).Get(waitCtx, buildkitCachePVCName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err == nil && oldUID != "" && cur.UID != oldUID {
			return nil
		}
		if err != nil {
			return fmt.Errorf("waiting for build cache PVC deletion: %w", err)
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("waiting for build cache PVC deletion: %w", waitCtx.Err())
		case <-ticker.C:
		}
	}
}

func (a *api) cleanupBuildCacheForNode(ctx context.Context, nodeName string) {
	pvc, err := a.client.CoreV1().PersistentVolumeClaims(buildsNamespace).Get(ctx, buildkitCachePVCName, metav1.GetOptions{})
	if err != nil {
		return
	}
	pinned, _, err := a.buildCachePinnedNodes(ctx, pvc)
	if err != nil || !slices.Contains(pinned, nodeName) {
		return
	}
	delOpts := metav1.DeleteOptions{}
	if pvc.UID != "" {
		uid := pvc.UID
		delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	_ = a.client.CoreV1().PersistentVolumeClaims(buildsNamespace).Delete(ctx, buildkitCachePVCName, delOpts)
}

func (a *api) cleanupBuildObjects(jobName, pushSecretName, gitSecretName string) {
	ctx, cancel := context.WithTimeout(context.Background(), buildCleanupTimeout)
	defer cancel()
	bg := metav1.DeletePropagationBackground
	if jobName != "" {
		_ = a.client.BatchV1().Jobs(buildsNamespace).Delete(ctx, jobName, metav1.DeleteOptions{PropagationPolicy: &bg})
	}
	if pushSecretName != "" {
		_ = a.client.CoreV1().Secrets(buildsNamespace).Delete(ctx, pushSecretName, metav1.DeleteOptions{})
	}
	if gitSecretName != "" {
		_ = a.client.CoreV1().Secrets(buildsNamespace).Delete(ctx, gitSecretName, metav1.DeleteOptions{})
	}
	if jobName != "" {
		waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
		defer waitCancel()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			pods, err := a.client.CoreV1().Pods(buildsNamespace).List(waitCtx, metav1.ListOptions{LabelSelector: "job-name=" + jobName})
			if err != nil || len(pods.Items) == 0 {
				return
			}
			select {
			case <-waitCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}
}

func systemLabelsString(part string) map[string]string {
	return map[string]string{
		managedByLabel: managedByValue,
		partOfLabel:    partOfValue,
		componentLabel: part,
	}
}

func buildJobLabels(buildID string) map[string]string {
	m := systemLabelsString(partBuilds)
	m[buildIDLabel] = buildID
	return m
}

func buildJobObject(spec model.BuildJobSpec) (*batchv1.Job, error) {
	if spec.BuildID == "" {
		return nil, errors.New("build ID is required")
	}
	if spec.MemoryLimitMiB <= 0 {
		spec.MemoryLimitMiB = 768
	}
	goMem := cmp.Or(spec.GoMemLimit, "256MiB")
	gitImage := cmp.Or(spec.GitImage, "alpine/git:v2.49.1")
	prepImage := cmp.Or(spec.PrepImage, "alpine:3.21")
	bkImage := cmp.Or(spec.BuildkitImage, "moby/buildkit:v0.35.2-rootless")
	rpVer := cmp.Or(spec.RailpackVersion, "v0.46.1")
	rpFrontend := cmp.Or(spec.RailpackFrontend, "ghcr.io/railwayapp/railpack-frontend:"+rpVer)

	falseVal := false
	trueVal := true
	uid1000 := int64(1000)
	uidNobody := int64(65534)
	backoff := int32(0)
	ttl := int32(60)
	deadline := int64(buildJobTimeout / time.Second)
	mode0400 := int32(0o400)
	mode0440 := int32(0o440)

	gitSC := &corev1.SecurityContext{
		RunAsNonRoot:             &trueVal,
		RunAsUser:                &uidNobody,
		RunAsGroup:               &uid1000,
		AllowPrivilegeEscalation: &falseVal,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}

	restrictedSC := &corev1.SecurityContext{
		RunAsNonRoot:             &trueVal,
		RunAsUser:                &uid1000,
		RunAsGroup:               &uid1000,
		AllowPrivilegeEscalation: &falseVal,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	roRestrictedSC := &corev1.SecurityContext{
		RunAsNonRoot:             &trueVal,
		RunAsUser:                &uid1000,
		RunAsGroup:               &uid1000,
		ReadOnlyRootFilesystem:   &trueVal,
		AllowPrivilegeEscalation: &falseVal,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	bkSC := &corev1.SecurityContext{
		RunAsNonRoot:    &trueVal,
		RunAsUser:       &uid1000,
		RunAsGroup:      &uid1000,
		Privileged:      &falseVal,
		SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
		AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
	}

	volumes := []corev1.Volume{
		{Name: "workspace", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "out", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{
			Name: "push-token",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  "push-token-" + spec.BuildID,
					DefaultMode: &mode0400,
				},
			},
		},
	}
	if !spec.PlanOnly {
		volumes = append(volumes, corev1.Volume{
			Name: "config",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: buildkitConfigName},
				},
			},
		})
		if spec.UseCache {
			volumes = append(volumes, corev1.Volume{
				Name: "cache",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: buildkitCachePVCName,
					},
				},
			})
		} else {
			volumes = append(volumes, corev1.Volume{
				Name:         "cache",
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			})
		}
	}
	if spec.Credentials != nil {
		volumes = append(volumes, corev1.Volume{
			Name: "git-auth",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  "git-auth-" + spec.BuildID,
					DefaultMode: &mode0440,
				},
			},
		})
	}

	gitMounts := []corev1.VolumeMount{
		{Name: "workspace", MountPath: "/workspace"},
		{Name: "tmp", MountPath: "/tmp"},
	}
	if spec.Credentials != nil {
		gitMounts = append(gitMounts, corev1.VolumeMount{
			Name:      "git-auth",
			MountPath: "/run/git-auth",
			ReadOnly:  true,
		})
	}
	gitEnv := []corev1.EnvVar{
		{Name: "HOME", Value: "/tmp"},
		{Name: "GIT_TERMINAL_PROMPT", Value: "0"},
		{Name: "GIT_URL", Value: spec.Git.URL},
		{Name: "GIT_REF", Value: spec.Git.Ref},
	}
	gitScript := `set -eu
umask 002
rm -rf /workspace/src /workspace/plan
mkdir -p /workspace/src /workspace/plan
if [ -f /run/git-auth/token ]; then
  cat > /tmp/askpass.sh <<'EOA'
#!/bin/sh
case "$1" in
  *Username*) if [ -s /run/git-auth/username ]; then cat /run/git-auth/username; else echo "x-access-token"; fi ;;
  *Password*) cat /run/git-auth/token ;;
esac
EOA
  chmod 700 /tmp/askpass.sh
  export GIT_ASKPASS=/tmp/askpass.sh
elif [ -f /run/git-auth/ssh-key ]; then
  cp /run/git-auth/ssh-key /tmp/id_key
  chmod 600 /tmp/id_key
  if [ -s /run/git-auth/known-hosts ]; then
    export GIT_SSH_COMMAND="ssh -i /tmp/id_key -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/run/git-auth/known-hosts"
  else
    export GIT_SSH_COMMAND="ssh -i /tmp/id_key -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=/tmp/known_hosts"
  fi
fi
echo "[git-clone] cloning repository..."
if [ -n "${GIT_REF:-}" ]; then
  git init -q /workspace/src
  git -C /workspace/src remote add origin -- "$GIT_URL"
  if git -C /workspace/src fetch --depth 1 origin -- "$GIT_REF"; then
    git -C /workspace/src checkout -q FETCH_HEAD
  else
    git -C /workspace/src fetch origin
    git -C /workspace/src checkout -q "$GIT_REF"
  fi
else
  git clone --depth 1 -- "$GIT_URL" /workspace/src
fi
full_rev=$(git -C /workspace/src rev-parse HEAD)
case "${GIT_REF:-}" in
  [0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F])
    if [ "$(printf '%s' "$full_rev" | tr 'A-F' 'a-f')" != "$(printf '%s' "$GIT_REF" | tr 'A-F' 'a-f')" ]; then
      echo "[git-clone] checked out commit $full_rev, expected pinned commit $GIT_REF" >&2
      exit 1
    fi
    ;;
esac
printf '%s\n' "$full_rev" > /workspace/plan/commit
rev=$(git -C /workspace/src rev-parse --short HEAD 2>/dev/null || echo unknown)
rm -rf /workspace/src/.git /tmp/askpass.sh /tmp/id_key /tmp/known_hosts
echo "[git-clone] checked out commit $rev"
`

	planArgs := []string{"build-plan", "-src", "/workspace/src", "-out", "/workspace/plan"}
	if spec.Git.Subpath != "" {
		planArgs = append(planArgs, "-subpath", spec.Git.Subpath)
	}
	if spec.AppFileMode {
		planArgs = append(planArgs, "-appfile")
		if spec.AppEnvironment != "" {
			planArgs = append(planArgs, "-env", spec.AppEnvironment)
		}
	} else {
		rawTargets, err := json.Marshal(spec.Targets)
		if err != nil {
			return nil, fmt.Errorf("marshaling build targets: %w", err)
		}
		planArgs = append(planArgs, "-targets-json", string(rawTargets))
	}
	if spec.AppRef.Project != "" {
		planArgs = append(planArgs, "-project", spec.AppRef.Project)
	}
	if spec.AppRef.Environment != "" {
		planArgs = append(planArgs, "-app-env", spec.AppRef.Environment)
	}
	if spec.AppRef.Name != "" {
		planArgs = append(planArgs, "-app", spec.AppRef.Name)
	}

	initContainers := []corev1.Container{
		{
			Name:            "git-clone",
			Image:           gitImage,
			Command:         []string{"sh", "-c", gitScript},
			Env:             gitEnv,
			SecurityContext: gitSC,
			VolumeMounts:    gitMounts,
		},
		{
			Name:            "build-plan",
			Image:           spec.ServerImage,
			Args:            planArgs,
			SecurityContext: roRestrictedSC,
			VolumeMounts: []corev1.VolumeMount{
				{Name: "workspace", MountPath: "/workspace"},
				{Name: "tmp", MountPath: "/tmp"},
			},
		},
	}

	needsRailpack := !spec.PlanOnly && spec.AppFileMode
	if !spec.PlanOnly {
		for _, t := range spec.Targets {
			if t.Mode == model.GitBuildRailpack {
				needsRailpack = true
				break
			}
		}
	}
	if needsRailpack {
		rpScript := `set -eu
if ! grep -q '	railpack	' /workspace/plan/targets.tsv 2>/dev/null; then
  exit 0
fi
arch=$(uname -m)
tool_dir="/tmp/rpbin"
if [ -w /cache ]; then
  tool_dir="/cache/moostack-tools"
fi
mkdir -p "$tool_dir" /tmp/rp-cache
bin="$tool_dir/railpack-${RAILPACK_VERSION}-${arch}"
if [ ! -x "$bin" ]; then
  if [ -z "${RAILPACK_SHA256:-}" ]; then
    echo "[railpack] missing pinned SHA-256 checksum for architecture ${arch}" >&2
    exit 1
  fi
  echo "[railpack] downloading railpack ${RAILPACK_VERSION} (${arch})..."
  url="https://github.com/railwayapp/railpack/releases/download/${RAILPACK_VERSION}/railpack-${RAILPACK_VERSION}-${arch}-unknown-linux-musl.tar.gz"
  wget -qO /tmp/rp.tar.gz "$url"
  echo "${RAILPACK_SHA256}  /tmp/rp.tar.gz" | sha256sum -c -
  mkdir -p /tmp/rp-extract
  tar -xzf /tmp/rp.tar.gz -C /tmp/rp-extract
  mv /tmp/rp-extract/railpack "$bin.tmp.$$"
  chmod 755 "$bin.tmp.$$"
  mv "$bin.tmp.$$" "$bin"
  rm -rf /tmp/rp.tar.gz /tmp/rp-extract
fi
while IFS='	' read -r idx mode ctx bfile repo; do
  [ "$mode" = "railpack" ] || continue
  src="/workspace/src"
  if [ -n "$ctx" ] && [ "$ctx" != "." ]; then
    src="/workspace/src/$ctx"
  fi
  out="/workspace/plan/rp-$idx"
  mkdir -p "$out"
  echo "[railpack] preparing build plan for $repo..."
  "$bin" prepare "$src" --plan-out "$out/railpack-plan.json" --info-out "$out/railpack-info.json"
done < /workspace/plan/targets.tsv
`
		initContainers = append(initContainers, corev1.Container{
			Name:    "railpack-prepare",
			Image:   prepImage,
			Command: []string{"sh", "-c", rpScript},
			Env: []corev1.EnvVar{
				{Name: "HOME", Value: "/tmp"},
				{Name: "RAILPACK_VERSION", Value: rpVer},
				{Name: "RAILPACK_SHA256", Value: spec.RailpackSHA256},
			},
			SecurityContext: restrictedSC,
			VolumeMounts: []corev1.VolumeMount{
				{Name: "workspace", MountPath: "/workspace"},
				{Name: "cache", MountPath: "/cache"},
				{Name: "tmp", MountPath: "/tmp"},
			},
		})
	}

	bkScript := `set -eu
while IFS='	' read -r idx mode ctx bfile repo; do
  [ -n "$idx" ] || continue
  src="/workspace/src"
  if [ -n "$ctx" ] && [ "$ctx" != "." ]; then
    src="/workspace/src/$ctx"
  fi
  echo "[buildkit] building $repo (linux/${TARGET_ARCH}, mode=${mode})..."
  if [ "$mode" = "railpack" ]; then
    buildctl-daemonless.sh build \
      --progress=plain \
      --local=context="$src" \
      --local=dockerfile="/workspace/plan/rp-$idx" \
      --frontend=gateway.v0 \
      --opt=source="$RAILPACK_FRONTEND" \
      --opt=filename=railpack-plan.json \
      --opt=platform="linux/${TARGET_ARCH}" \
      --opt=build-arg:SOURCE_DATE_EPOCH=0 \
      --opt=build-arg:cache-key="$repo" \
      --output="type=oci,dest=/out/${idx}.tar,rewrite-timestamp=true"
  else
    df_dir="$src"
    df_name="${bfile:-Dockerfile}"
    case "$df_name" in
      */*)
        df_dir="$src/$(dirname "$df_name")"
        df_name="$(basename "$df_name")"
        ;;
    esac
    buildctl-daemonless.sh build \
      --progress=plain \
      --local=context="$src" \
      --local=dockerfile="$df_dir" \
      --frontend=dockerfile.v0 \
      --opt=filename="$df_name" \
      --opt=platform="linux/${TARGET_ARCH}" \
      --opt=build-arg:SOURCE_DATE_EPOCH=0 \
      --output="type=oci,dest=/out/${idx}.tar,rewrite-timestamp=true"
  fi
done < /workspace/plan/targets.tsv
`
	memLimitQty := resource.MustParse(strconv.Itoa(spec.MemoryLimitMiB) + "Mi")
	if !spec.PlanOnly {
		initContainers = append(initContainers, corev1.Container{
			Name:    "buildkit",
			Image:   bkImage,
			Command: []string{"sh", "-c", bkScript},
			Env: []corev1.EnvVar{
				{Name: "BUILDKITD_FLAGS", Value: "--config /etc/buildkit/buildkitd.toml --oci-worker-no-process-sandbox"},
				{Name: "GOMEMLIMIT", Value: goMem},
				{Name: "GOGC", Value: "50"},
				{Name: "TARGET_ARCH", Value: spec.Architecture},
				{Name: "RAILPACK_FRONTEND", Value: rpFrontend},
			},
			SecurityContext: bkSC,
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: memLimitQty,
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "workspace", MountPath: "/workspace", ReadOnly: true},
				{Name: "out", MountPath: "/out"},
				{Name: "cache", MountPath: "/home/user/.local/share/buildkit"},
				{Name: "config", MountPath: "/etc/buildkit", ReadOnly: true},
			},
		})
	}

	pushArgs := []string{
		"build-push",
		"-plan", "/workspace/plan/plan.json",
		"-out", "/out",
		"-endpoint", spec.RegistryEndpoint,
		"-token-file", "/run/push-token/token",
		"-build-id", spec.BuildID,
		"-arch", spec.Architecture,
	}
	if spec.PlanOnly {
		pushArgs = append(pushArgs, "-plan-only")
	}

	nodeSel := map[string]string{}
	if spec.Architecture != "" {
		nodeSel["kubernetes.io/arch"] = spec.Architecture
	}

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "build-" + spec.BuildID,
			Namespace: buildsNamespace,
			Labels:    buildJobLabels(spec.BuildID),
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &deadline,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: buildJobLabels(spec.BuildID),
				},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: &falseVal,
					RestartPolicy:                corev1.RestartPolicyNever,
					NodeSelector:                 nodeSel,
					SecurityContext: &corev1.PodSecurityContext{
						FSGroup: &uid1000,
					},
					InitContainers: initContainers,
					Containers: []corev1.Container{
						{
							Name:            "push",
							Image:           spec.ServerImage,
							Args:            pushArgs,
							SecurityContext: roRestrictedSC,
							VolumeMounts: []corev1.VolumeMount{
								{Name: "workspace", MountPath: "/workspace", ReadOnly: true},
								{Name: "out", MountPath: "/out", ReadOnly: true},
								{Name: "tmp", MountPath: "/tmp"},
								{Name: "push-token", MountPath: "/run/push-token", ReadOnly: true},
							},
						},
					},
					Volumes: volumes,
				},
			},
		},
	}, nil
}

func (a *api) waitAndStreamBuildJob(ctx context.Context, job *batchv1.Job, onLog func(line string)) (model.BuildJobResult, error) {
	ctx, cancel := context.WithTimeout(ctx, buildJobTimeout)
	defer cancel()

	var containerOrder []string
	for _, ic := range job.Spec.Template.Spec.InitContainers {
		containerOrder = append(containerOrder, ic.Name)
	}
	for _, c := range job.Spec.Template.Spec.Containers {
		containerOrder = append(containerOrder, c.Name)
	}

	streamed := make(map[string]bool, len(containerOrder))
	selector := "job-name=" + job.Name
	ticker := time.NewTicker(a.pollEvery())
	defer ticker.Stop()

	drainLogs := func(pod *corev1.Pod) {
		if pod == nil {
			return
		}
		for _, cname := range containerOrder {
			if streamed[cname] {
				continue
			}
			if containerStartedOrDone(pod, cname) {
				if a.streamContainerLogs(ctx, pod.Name, cname, onLog) {
					streamed[cname] = true
				}
			}
		}
	}

	for {
		pods, err := a.client.CoreV1().Pods(buildsNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			if ctx.Err() != nil {
				return model.BuildJobResult{}, context.Cause(ctx)
			}
			return model.BuildJobResult{}, fmt.Errorf("watching build pod: %w", err)
		}

		var pod *corev1.Pod
		if len(pods.Items) > 0 {
			pod = &pods.Items[0]
			drainLogs(pod)
		}

		curJob, err := a.client.BatchV1().Jobs(buildsNamespace).Get(ctx, job.Name, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() != nil {
				return model.BuildJobResult{}, context.Cause(ctx)
			}
			return model.BuildJobResult{}, fmt.Errorf("reading build job status: %w", err)
		}

		if curJob.Status.Succeeded > 0 {
			if pod != nil {
				if latest, gerr := a.client.CoreV1().Pods(buildsNamespace).Get(ctx, pod.Name, metav1.GetOptions{}); gerr == nil {
					drainLogs(latest)
				}
			}
			return model.BuildJobResult{ExitCode: 0}, nil
		}
		if curJob.Status.Failed > 0 {
			if pod != nil {
				if latest, gerr := a.client.CoreV1().Pods(buildsNamespace).Get(ctx, pod.Name, metav1.GetOptions{}); gerr == nil {
					pod = latest
					drainLogs(pod)
				}
			}
			res := detectBuildPodOutcome(pod, curJob)
			if res.OOMKilled {
				return res, errors.New("build container was OOMKilled")
			}
			if res.Reason != "" {
				return res, fmt.Errorf("build failed (%s, exit code %d)", res.Reason, res.ExitCode)
			}
			return res, fmt.Errorf("build failed (exit code %d)", res.ExitCode)
		}

		select {
		case <-ctx.Done():
			return model.BuildJobResult{}, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func containerStartedOrDone(pod *corev1.Pod, name string) bool {
	if pod == nil {
		return false
	}
	for _, st := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		if st.Name == name {
			return st.State.Running != nil || st.State.Terminated != nil
		}
	}
	return false
}

const maxBuildLogLineBytes = 16 * 1024

func (a *api) streamContainerLogs(ctx context.Context, podName, container string, onLog func(string)) bool {
	if onLog == nil || a.streams == nil {
		return true
	}
	req := a.streams.CoreV1().Pods(buildsNamespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: container,
		Follow:    true,
	})
	rc, err := req.Stream(ctx)
	if err != nil {
		return false
	}
	defer rc.Close()

	reader := bufio.NewReaderSize(rc, maxBuildLogLineBytes)
	var buf strings.Builder
	for {
		chunk, isPrefix, err := reader.ReadLine()
		if len(chunk) > 0 && buf.Len() < maxBuildLogLineBytes {
			rem := maxBuildLogLineBytes - buf.Len()
			if len(chunk) > rem {
				chunk = chunk[:rem]
			}
			buf.Write(chunk)
		}
		if !isPrefix && buf.Len() > 0 {
			line := strings.TrimRight(buf.String(), "\r\n")
			buf.Reset()
			if line != "" {
				onLog(line)
			}
		}
		if err != nil {
			if buf.Len() > 0 {
				line := strings.TrimRight(buf.String(), "\r\n")
				if line != "" {
					onLog(line)
				}
			}
			return true
		}
	}
}

func detectBuildPodOutcome(pod *corev1.Pod, job *batchv1.Job) model.BuildJobResult {
	if pod != nil {
		for _, st := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
			if term := st.State.Terminated; term != nil && term.ExitCode != 0 {
				oom := term.Reason == "OOMKilled" || term.ExitCode == 137
				return model.BuildJobResult{
					ExitCode:  int(term.ExitCode),
					OOMKilled: oom,
					Reason:    cmp.Or(term.Reason, st.Name+" failed"),
				}
			}
		}
	}
	if job != nil && job.Status.Failed > 0 {
		return model.BuildJobResult{ExitCode: 1, Reason: "JobFailed"}
	}
	return model.BuildJobResult{ExitCode: 0}
}
