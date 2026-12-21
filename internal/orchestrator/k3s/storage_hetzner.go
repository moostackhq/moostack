package k3s

import (
	"cmp"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	hetznerProviderName      = "hetzner"
	partHCloudCSI            = "hcloud-csi"
	hcloudCSIDriverName      = "csi.hetzner.cloud"
	hcloudSecretName         = "hcloud-csi-token"
	hcloudCAConfigMapName    = "hcloud-csi-ca"
	hcloudControllerName     = "hcloud-csi-controller"
	hcloudNodeName           = "hcloud-csi-node"
	hcloudDriverContainer    = "hcloud-csi-driver"
	hcloudDriverImageRepo    = "docker.io/hetznercloud/hcloud-csi-driver"
	hcloudAttacherImage      = "registry.k8s.io/sig-storage/csi-attacher:v4.13.1"
	hcloudResizerImage       = "registry.k8s.io/sig-storage/csi-resizer:v2.3.1"
	hcloudProvisionerImage   = "registry.k8s.io/sig-storage/csi-provisioner:v6.4.1"
	hcloudRegistrarImage     = "registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.18.1"
	hcloudLivenessProbeImage = "registry.k8s.io/sig-storage/livenessprobe:v2.20.1"
	defaultHCloudEndpoint    = "https://api.hetzner.cloud/v1"
	hcloudVerifyTimeout      = 30 * time.Second
)

func hcloudDriverImage(version string) string {
	return hcloudDriverImageRepo + ":" + version
}

type hetznerStorageDriver struct{}

func (hetznerStorageDriver) Day0Permissions() storageDay0Permissions {
	ctrlCR := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   hcloudControllerName,
			"labels": systemLabels(partSystem),
		},
		"rules": []any{
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"events"},
				"verbs":     []any{"get", "list", "watch", "create", "update", "patch"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"persistentvolumes"},
				"verbs":     []any{"get", "list", "watch", "create", "delete", "patch"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"persistentvolumeclaims"},
				"verbs":     []any{"get", "list", "watch", "update"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"persistentvolumeclaims/status"},
				"verbs":     []any{"patch"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"nodes"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"pods"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"storage.k8s.io"},
				"resources": []any{"storageclasses", "csinodes", "volumeattributesclasses"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"storage.k8s.io"},
				"resources": []any{"volumeattachments"},
				"verbs":     []any{"get", "list", "watch", "patch"},
			},
			map[string]any{
				"apiGroups": []any{"storage.k8s.io"},
				"resources": []any{"volumeattachments/status"},
				"verbs":     []any{"patch"},
			},
		},
	}}

	nodeValidExpr := `request.operation == 'DELETE' || !variables.isHCloudNodeDS || (` +
		`variables.podSpec.?serviceAccountName.orValue('') == 'hcloud-csi-node' && ` +
		`size(variables.podSpec.containers) == 3 && ` +
		`variables.podSpec.containers.all(c, ` +
		`(c.name == 'hcloud-csi-driver' && ` +
		`c.image.matches('^docker\\.io/hetznercloud/hcloud-csi-driver:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`c.?command.orValue([]) == ['/bin/hcloud-csi-driver', '-node'] && ` +
		`size(c.?args.orValue([])) == 0 && ` +
		`c.?env.orValue([]).all(e, (e.name in ['CSI_ENDPOINT', 'ENABLE_METRICS']) && !has(e.valueFrom)) && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath in ['/var/lib/kubelet', '/csi', '/dev'])` +
		`) || ` +
		`(c.name == 'csi-node-driver-registrar' && ` +
		`c.image.matches('^registry\\.k8s\\.io/sig-storage/csi-node-driver-registrar:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`c.?args.orValue([]) == ['--csi-address=/csi/socket', '--kubelet-registration-path=/var/lib/kubelet/plugins/csi.hetzner.cloud/socket'] && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`!c.?securityContext.?privileged.orValue(false) && ` +
		`size(c.?securityContext.?capabilities.?add.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath in ['/csi', '/registration'])` +
		`) || ` +
		`(c.name == 'liveness-probe' && ` +
		`c.image.matches('^registry\\.k8s\\.io/sig-storage/livenessprobe:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`c.?args.orValue([]) == ['--csi-address=/csi/socket'] && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`!c.?securityContext.?privileged.orValue(false) && ` +
		`size(c.?securityContext.?capabilities.?add.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath == '/csi')` +
		`)) && ` +
		`variables.podSpec.?volumes.orValue([]).all(v, has(v.hostPath) && !has(v.configMap) && !has(v.secret) && !has(v.projected) && (v.hostPath.path in [` +
		`'/var/lib/kubelet', '/var/lib/kubelet/plugins/csi.hetzner.cloud/', '/var/lib/kubelet/plugins_registry/', '/dev'` +
		`])))`

	ctrlValidExpr := `request.operation == 'DELETE' || !variables.isHCloudCtrlDep || (` +
		`variables.podSpec.?serviceAccountName.orValue('') == 'hcloud-csi-controller' && ` +
		`variables.podSpec.?volumes.orValue([]).all(v, !has(v.hostPath) && !has(v.secret) && !has(v.projected) && (` +
		`has(v.emptyDir) || (has(v.configMap) && v.configMap.name == 'hcloud-csi-ca' && (!has(v.configMap.defaultMode) || v.configMap.defaultMode <= 420)))) && ` +
		`size(variables.podSpec.containers) == 5 && ` +
		`variables.podSpec.containers.all(c, !c.?securityContext.?privileged.orValue(false) && !c.?securityContext.?allowPrivilegeEscalation.orValue(false) && size(c.?securityContext.?capabilities.?add.orValue([])) == 0) && ` +
		`variables.podSpec.containers.all(c, ` +
		`(c.name == 'hcloud-csi-driver' && ` +
		`c.image.matches('^docker\\.io/hetznercloud/hcloud-csi-driver:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`c.?command.orValue([]) == ['/bin/hcloud-csi-driver', '-controller'] && ` +
		`size(c.?args.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath in ['/run/csi', '/etc/ssl/certs/hcloud-ca.pem']) && ` +
		`c.?env.orValue([]).all(e, ` +
		`(e.name == 'HCLOUD_TOKEN' && has(e.valueFrom) && has(e.valueFrom.secretKeyRef) && e.valueFrom.secretKeyRef.name == 'hcloud-csi-token' && e.valueFrom.secretKeyRef.key == 'token') || ` +
		`(e.name == 'KUBE_NODE_NAME' && (!has(e.valueFrom) || (has(e.valueFrom.fieldRef) && !has(e.valueFrom.secretKeyRef)))) || ` +
		`((e.name in ['CSI_ENDPOINT', 'ENABLE_METRICS', 'HCLOUD_ENDPOINT', 'SSL_CERT_FILE']) && !has(e.valueFrom)))` +
		`) || ` +
		`(c.name == 'csi-attacher' && ` +
		`c.image.matches('^registry\\.k8s\\.io/sig-storage/csi-attacher:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`c.?args.orValue([]) == ['--csi-address=/run/csi/socket', '--timeout=60s'] && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath == '/run/csi')` +
		`) || ` +
		`(c.name == 'csi-resizer' && ` +
		`c.image.matches('^registry\\.k8s\\.io/sig-storage/csi-resizer:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`c.?args.orValue([]) == ['--csi-address=/run/csi/socket', '--timeout=60s'] && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath == '/run/csi')` +
		`) || ` +
		`(c.name == 'csi-provisioner' && ` +
		`c.image.matches('^registry\\.k8s\\.io/sig-storage/csi-provisioner:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`size(c.?args.orValue([])) == 3 && ` +
		`c.args[0] == '--csi-address=/run/csi/socket' && ` +
		`c.args[1] == '--feature-gates=Topology=true' && ` +
		`(c.args[2] in ['--default-fstype=ext4', '--default-fstype=xfs']) && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath == '/run/csi')` +
		`) || ` +
		`(c.name == 'liveness-probe' && ` +
		`c.image.matches('^registry\\.k8s\\.io/sig-storage/livenessprobe:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`c.?args.orValue([]) == ['--csi-address=/run/csi/socket'] && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath == '/run/csi')` +
		`)))`

	return storageDay0Permissions{
		providerName:              hetznerProviderName,
		staticClusterRoles:        []*unstructured.Unstructured{ctrlCR},
		bindClusterRoleNames:      []string{hcloudControllerName},
		kubeSystemServiceAccounts: []string{hcloudControllerName, hcloudNodeName},
		kubeSystemConfigMaps:      []string{hcloudCAConfigMapName},
		kubeSystemConfigMapCreateCEL: []string{
			fmt.Sprintf("(object.metadata.name == '%s' && size(object.?binaryData.orValue({})) == 0 && object.?data.orValue({}).all(k, k == 'hcloud-ca.pem'))", hcloudCAConfigMapName),
		},
		kubeSystemSecretNames: []string{hcloudSecretName},
		kubeSystemSecretCreateCEL: []string{
			fmt.Sprintf("(object.metadata.name == '%s' && object.type == 'Opaque' && has(object.data) && size(object.data) == 1 && ('token' in object.data))", hcloudSecretName),
		},
		kubeSystemSecretDeleteCEL: []string{
			fmt.Sprintf("oldObject.metadata.name == '%s'", hcloudSecretName),
		},
		systemConfigMaps: []string{storageStateName(hetznerProviderName)},
		csiDriverNames:   []string{hcloudCSIDriverName},
		clusterRoleBindingClauses: []string{
			fmt.Sprintf("(variables.targetObj.metadata.name == '%[1]s' && variables.targetObj.roleRef.name == '%[1]s' && variables.targetObj.subjects[0].name == '%[1]s')", hcloudControllerName),
		},
		kubeSystemWorkloads: []storageDay0WorkloadRule{
			{
				varName:    "isHCloudNodeDS",
				matchExpr:  fmt.Sprintf("variables.targetObj.kind == 'DaemonSet' && variables.targetObj.metadata.name == '%s'", hcloudNodeName),
				validExpr:  nodeValidExpr,
				validError: hcloudNodeName + " DaemonSet violates strict structural allowlist",
			},
			{
				varName:    "isHCloudCtrlDep",
				matchExpr:  fmt.Sprintf("variables.targetObj.kind == 'Deployment' && variables.targetObj.metadata.name == '%s'", hcloudControllerName),
				validExpr:  ctrlValidExpr,
				validError: hcloudControllerName + " Deployment violates strict structural allowlist",
			},
		},
		storageClassProvisioners: []string{hcloudCSIDriverName},
	}
}

func (hetznerStorageDriver) Spec() model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      hetznerProviderName,
		BuiltIn:   false,
		Versioned: true,
		ProviderOptions: []model.StorageOptionSpec{
			{
				Name:        "endpoint",
				Kind:        model.StorageOptionURL,
				Description: "Custom https:// Hetzner Cloud API URL",
			},
			{
				Name:           "ca",
				Kind:           model.StorageOptionPEM,
				RequiresOption: "endpoint",
				Description:    "PEM CA certificate(s) for custom endpoint",
			},
		},
		BackendOptions: []model.StorageOptionSpec{
			{
				Name:        "fs",
				Kind:        model.StorageOptionEnum,
				Default:     "ext4",
				Allowed:     []string{"ext4", "xfs"},
				Description: "Filesystem type for new volumes",
			},
		},
		Credentials: []model.StorageCredentialSpec{
			{
				Name:             "token",
				DefaultSecretKey: "HCLOUD_TOKEN",
				Required:         true,
				Prompt:           "Hetzner API token",
			},
		},
		Volume: model.VolumeCapabilities{
			Movable: true,
			Resize:  model.ResizeOnline,
			Bounds: model.VolumeSizeBounds{
				DefaultSize: "10Gi",
				MinUnits:    10,
				MaxUnits:    10000,
				UnitRule:    model.SizeUnitGBOrGiB,
			},
		},
	}
}

func (hetznerStorageDriver) ValidateProvider(model.StorageProvider) error {
	return nil
}

func (hetznerStorageDriver) VerifyCredentials(ctx context.Context, host orchestrator.Host, cfg model.StorageProvider) error {
	base := cfg.Options["endpoint"]
	if base == "" {
		base = defaultHCloudEndpoint
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" {
		return fmt.Errorf("invalid Hetzner Cloud API endpoint")
	}
	client, cleanup, err := newStorageProbeClient(host, u.Hostname(), cfg.Options["ca"])
	if err != nil {
		return fmt.Errorf("hetzner storage CA: %w", err)
	}
	defer cleanup()

	reqCtx, cancel := context.WithTimeout(ctx, hcloudVerifyTimeout)
	defer cancel()

	probeURL := strings.TrimRight(base, "/") + "/locations"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, probeURL, nil)
	if err != nil {
		return fmt.Errorf("building Hetzner Cloud API check request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Credentials["token"])

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("checking Hetzner Cloud API token at %s: %s", u.Host, redactStorageSecrets(err.Error(), cfg.Credentials))
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return fmt.Errorf("Hetzner Cloud API rejected the token (HTTP %d); check your API token", resp.StatusCode)
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return fmt.Errorf("Hetzner Cloud API at %s returned unexpected HTTP %d", u.Host, resp.StatusCode)
	}
	return nil
}

func (d hetznerStorageDriver) BuildCSIPlan(cfg model.StorageProvider) (csiPlan, error) {
	spec := d.Spec()
	effProv := spec.EffectiveProviderOptions(cfg.Options)
	endpoint := effProv["endpoint"]
	caPEM := effProv["ca"]
	caHash := ""
	if caPEM != "" {
		caHash = storageContentHash(caPEM)
	}

	commonLabels := func(component string) map[string]any {
		return versionedStorageLabels(partHCloudCSI, hetznerProviderName, component, cfg.Version)
	}

	backends := slices.Clone(cfg.Backends)
	slices.SortFunc(backends, func(a, b model.StorageBackend) int {
		return cmp.Compare(a.Name, b.Name)
	})
	defaultFSType := "ext4"
	if len(backends) == 1 {
		effB := spec.EffectiveBackendOptions(backends[0].Options)
		if effB["fs"] != "" {
			defaultFSType = effB["fs"]
		}
	}

	driverEnv := []any{
		map[string]any{"name": "CSI_ENDPOINT", "value": "unix:///run/csi/socket"},
		map[string]any{
			"name": "HCLOUD_TOKEN",
			"valueFrom": map[string]any{
				"secretKeyRef": map[string]any{
					"name": hcloudSecretName,
					"key":  "token",
				},
			},
		},
		map[string]any{
			"name": "KUBE_NODE_NAME",
			"valueFrom": map[string]any{
				"fieldRef": map[string]any{
					"apiVersion": "v1",
					"fieldPath":  "spec.nodeName",
				},
			},
		},
		map[string]any{"name": "ENABLE_METRICS", "value": "false"},
	}
	driverMounts := []any{
		map[string]any{
			"name":      "socket-dir",
			"mountPath": "/run/csi",
		},
	}
	ctrlVolumes := []any{
		map[string]any{
			"name":     "socket-dir",
			"emptyDir": map[string]any{},
		},
	}
	ctrlPodAnnotations := map[string]any{
		secretHashAnnotation: cfg.SecretHash,
		caHashAnnotation:     caHash,
	}
	if endpoint != "" {
		driverEnv = append(driverEnv, map[string]any{"name": "HCLOUD_ENDPOINT", "value": endpoint})
	}
	if caPEM != "" {
		driverEnv = append(driverEnv, map[string]any{"name": "SSL_CERT_FILE", "value": "/etc/ssl/certs/hcloud-ca.pem"})
		driverMounts = append(driverMounts, map[string]any{
			"name":      "hcloud-ca",
			"mountPath": "/etc/ssl/certs/hcloud-ca.pem",
			"subPath":   "hcloud-ca.pem",
			"readOnly":  true,
		})
		ctrlVolumes = append(ctrlVolumes, map[string]any{
			"name": "hcloud-ca",
			"configMap": map[string]any{
				"name": hcloudCAConfigMapName,
			},
		})
	}

	ctrlSA := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ServiceAccount",
		"metadata": map[string]any{
			"name":      hcloudControllerName,
			"namespace": csiNamespace,
			"labels":    commonLabels(componentController),
		},
	}}
	nodeSA := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ServiceAccount",
		"metadata": map[string]any{
			"name":      hcloudNodeName,
			"namespace": csiNamespace,
			"labels":    commonLabels(componentNode),
		},
	}}
	ctrlCRB := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRoleBinding",
		"metadata": map[string]any{
			"name":   hcloudControllerName,
			"labels": commonLabels(componentController),
		},
		"roleRef": map[string]any{
			"apiGroup": "rbac.authorization.k8s.io",
			"kind":     "ClusterRole",
			"name":     hcloudControllerName,
		},
		"subjects": []any{
			map[string]any{
				"kind":      "ServiceAccount",
				"name":      hcloudControllerName,
				"namespace": csiNamespace,
			},
		},
	}}
	secretObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      hcloudSecretName,
			"namespace": csiNamespace,
			"labels":    commonLabels(componentController),
			"annotations": map[string]any{
				secretHashAnnotation: cfg.SecretHash,
			},
		},
		"type": "Opaque",
		"data": map[string]any{
			"token": base64.StdEncoding.EncodeToString([]byte(cfg.Credentials["token"])),
		},
	}}
	caCMObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      hcloudCAConfigMapName,
			"namespace": csiNamespace,
			"labels":    commonLabels(componentController),
		},
		"data": map[string]any{
			"hcloud-ca.pem": caPEM,
		},
	}}
	csiDriverObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.k8s.io/v1",
		"kind":       "CSIDriver",
		"metadata": map[string]any{
			"name":   hcloudCSIDriverName,
			"labels": commonLabels(""),
		},
		"spec": map[string]any{
			"attachRequired":       true,
			"podInfoOnMount":       true,
			"fsGroupPolicy":        "File",
			"volumeLifecycleModes": []any{"Persistent"},
		},
	}}

	storageClasses := make([]*unstructured.Unstructured, 0, len(backends))
	for _, b := range backends {
		effB := spec.EffectiveBackendOptions(b.Options)
		fsType := effB["fs"]
		if fsType == "" {
			fsType = "ext4"
		}
		storageClasses = append(storageClasses, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "storage.k8s.io/v1",
			"kind":       "StorageClass",
			"metadata": map[string]any{
				"name":   storageClassName(b.Name),
				"labels": storageClassLabels(partHCloudCSI, hetznerProviderName, b.Name, cfg.Version),
			},
			"provisioner":          hcloudCSIDriverName,
			"volumeBindingMode":    "WaitForFirstConsumer",
			"allowVolumeExpansion": true,
			"reclaimPolicy":        "Delete",
			"parameters": map[string]any{
				"fsType": fsType,
			},
		}})
	}

	ctrlDep := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      hcloudControllerName,
			"namespace": csiNamespace,
			"labels":    commonLabels(componentController),
		},
		"spec": map[string]any{
			"replicas": int64(1),
			"selector": map[string]any{
				"matchLabels": csiWorkloadSelector(partHCloudCSI, componentController),
			},
			"template": map[string]any{
				"metadata": map[string]any{
					"labels":      commonLabels(componentController),
					"annotations": ctrlPodAnnotations,
				},
				"spec": map[string]any{
					"serviceAccountName": hcloudControllerName,
					"priorityClassName":  "system-cluster-critical",
					"containers": []any{
						map[string]any{
							"name":            hcloudDriverContainer,
							"image":           hcloudDriverImage(cfg.Version),
							"imagePullPolicy": "IfNotPresent",
							"command":         []any{"/bin/hcloud-csi-driver", "-controller"},
							"env":             driverEnv,
							"livenessProbe": map[string]any{
								"failureThreshold":    int64(5),
								"initialDelaySeconds": int64(10),
								"periodSeconds":       int64(2),
								"timeoutSeconds":      int64(3),
								"httpGet": map[string]any{
									"path": "/healthz",
									"port": int64(9808),
								},
							},
							"volumeMounts": driverMounts,
						},
						map[string]any{
							"name":            "csi-attacher",
							"image":           hcloudAttacherImage,
							"imagePullPolicy": "IfNotPresent",
							"args":            []any{"--csi-address=/run/csi/socket", "--timeout=60s"},
							"volumeMounts": []any{
								map[string]any{"name": "socket-dir", "mountPath": "/run/csi"},
							},
						},
						map[string]any{
							"name":            "csi-resizer",
							"image":           hcloudResizerImage,
							"imagePullPolicy": "IfNotPresent",
							"args":            []any{"--csi-address=/run/csi/socket", "--timeout=60s"},
							"volumeMounts": []any{
								map[string]any{"name": "socket-dir", "mountPath": "/run/csi"},
							},
						},
						map[string]any{
							"name":            "csi-provisioner",
							"image":           hcloudProvisionerImage,
							"imagePullPolicy": "IfNotPresent",
							"args":            []any{"--csi-address=/run/csi/socket", "--feature-gates=Topology=true", "--default-fstype=" + defaultFSType},
							"volumeMounts": []any{
								map[string]any{"name": "socket-dir", "mountPath": "/run/csi"},
							},
						},
						map[string]any{
							"name":            "liveness-probe",
							"image":           hcloudLivenessProbeImage,
							"imagePullPolicy": "IfNotPresent",
							"args":            []any{"--csi-address=/run/csi/socket"},
							"ports": []any{
								map[string]any{"name": "healthz", "containerPort": int64(9808), "protocol": "TCP"},
							},
							"volumeMounts": []any{
								map[string]any{"name": "socket-dir", "mountPath": "/run/csi"},
							},
						},
					},
					"volumes": ctrlVolumes,
				},
			},
		},
	}}

	nodeDS := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "DaemonSet",
		"metadata": map[string]any{
			"name":      hcloudNodeName,
			"namespace": csiNamespace,
			"labels":    commonLabels(componentNode),
		},
		"spec": map[string]any{
			"selector": map[string]any{
				"matchLabels": csiWorkloadSelector(partHCloudCSI, componentNode),
			},
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": commonLabels(componentNode),
				},
				"spec": map[string]any{
					"serviceAccountName": hcloudNodeName,
					"priorityClassName":  "system-node-critical",
					"tolerations": []any{
						map[string]any{"effect": "NoExecute", "operator": "Exists"},
						map[string]any{"effect": "NoSchedule", "operator": "Exists"},
						map[string]any{"key": "CriticalAddonsOnly", "operator": "Exists"},
					},
					"affinity": map[string]any{
						"nodeAffinity": map[string]any{
							"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
								"nodeSelectorTerms": []any{
									map[string]any{
										"matchExpressions": []any{
											map[string]any{
												"key":      "instance.hetzner.cloud/is-root-server",
												"operator": "NotIn",
												"values":   []any{"true"},
											},
											map[string]any{
												"key":      "instance.hetzner.cloud/provided-by",
												"operator": "NotIn",
												"values":   []any{"robot"},
											},
										},
									},
								},
							},
						},
					},
					"containers": []any{
						map[string]any{
							"name":            hcloudDriverContainer,
							"image":           hcloudDriverImage(cfg.Version),
							"imagePullPolicy": "IfNotPresent",
							"command":         []any{"/bin/hcloud-csi-driver", "-node"},
							"env": []any{
								map[string]any{"name": "CSI_ENDPOINT", "value": "unix:///csi/socket"},
								map[string]any{"name": "ENABLE_METRICS", "value": "false"},
							},
							"livenessProbe": map[string]any{
								"failureThreshold":    int64(5),
								"initialDelaySeconds": int64(10),
								"periodSeconds":       int64(2),
								"timeoutSeconds":      int64(3),
								"httpGet": map[string]any{
									"path": "/healthz",
									"port": int64(9808),
								},
							},
							"securityContext": map[string]any{
								"privileged": true,
							},
							"volumeMounts": []any{
								map[string]any{
									"name":             "kubelet-dir",
									"mountPath":        "/var/lib/kubelet",
									"mountPropagation": "Bidirectional",
								},
								map[string]any{
									"name":      "plugin-dir",
									"mountPath": "/csi",
								},
								map[string]any{
									"name":      "device-dir",
									"mountPath": "/dev",
								},
							},
						},
						map[string]any{
							"name":            "csi-node-driver-registrar",
							"image":           hcloudRegistrarImage,
							"imagePullPolicy": "IfNotPresent",
							"args": []any{
								"--csi-address=/csi/socket",
								"--kubelet-registration-path=/var/lib/kubelet/plugins/csi.hetzner.cloud/socket",
							},
							"volumeMounts": []any{
								map[string]any{"name": "plugin-dir", "mountPath": "/csi"},
								map[string]any{"name": "registration-dir", "mountPath": "/registration"},
							},
						},
						map[string]any{
							"name":            "liveness-probe",
							"image":           hcloudLivenessProbeImage,
							"imagePullPolicy": "IfNotPresent",
							"args":            []any{"--csi-address=/csi/socket"},
							"ports": []any{
								map[string]any{"name": "healthz", "containerPort": int64(9808), "protocol": "TCP"},
							},
							"volumeMounts": []any{
								map[string]any{"name": "plugin-dir", "mountPath": "/csi"},
							},
						},
					},
					"volumes": []any{
						map[string]any{
							"name": "kubelet-dir",
							"hostPath": map[string]any{
								"path": "/var/lib/kubelet",
								"type": "Directory",
							},
						},
						map[string]any{
							"name": "plugin-dir",
							"hostPath": map[string]any{
								"path": "/var/lib/kubelet/plugins/csi.hetzner.cloud/",
								"type": "DirectoryOrCreate",
							},
						},
						map[string]any{
							"name": "registration-dir",
							"hostPath": map[string]any{
								"path": "/var/lib/kubelet/plugins_registry/",
								"type": "Directory",
							},
						},
						map[string]any{
							"name": "device-dir",
							"hostPath": map[string]any{
								"path": "/dev",
								"type": "Directory",
							},
						},
					},
				},
			},
		},
	}}

	objs := []*unstructured.Unstructured{ctrlSA, nodeSA, ctrlCRB, secretObj}
	if caPEM != "" {
		objs = append(objs, caCMObj)
	}
	objs = append(objs, csiDriverObj)
	objs = append(objs, storageClasses...)
	objs = append(objs, ctrlDep, nodeDS)

	ctrlSel := csiPodSelectorString(partHCloudCSI, hetznerProviderName, componentController)
	nodeSel := csiPodSelectorString(partHCloudCSI, hetznerProviderName, componentNode)

	teardownStages := []storageTeardownStage{
		{
			label: "storage class and CSI driver",
			objs:  append(slices.Clone(storageClasses), csiDriverObj),
		},
		{
			label:           hcloudControllerName,
			objs:            []*unstructured.Unstructured{ctrlDep},
			waitPodSelector: ctrlSel,
		},
		{
			label:           hcloudNodeName,
			objs:            []*unstructured.Unstructured{nodeDS},
			waitPodSelector: nodeSel,
		},
		{
			label: "credentials and CA",
			objs:  []*unstructured.Unstructured{secretObj, caCMObj},
		},
		{
			label: "RBAC and service accounts",
			objs:  []*unstructured.Unstructured{ctrlCRB, nodeSA, ctrlSA},
		},
	}

	return csiPlan{
		PartName:           partHCloudCSI,
		CSIDriverName:      hcloudCSIDriverName,
		Namespace:          csiNamespace,
		ControllerKind:     csiControllerDeployment,
		ControllerName:     hcloudControllerName,
		ControllerSelector: ctrlSel,
		DriverContainer:    hcloudDriverContainer,
		NodeDaemonSetName:  hcloudNodeName,
		NodeSelector:       nodeSel,
		SecretName:         hcloudSecretName,
		CAConfigMapName:    hcloudCAConfigMapName,
		CAHash:             caHash,
		StorageClasses:     storageClasses,
		Objects:            objs,
		TeardownStages:     teardownStages,
	}, nil
}

func (hetznerStorageDriver) InspectLive(snap csiLiveSnapshot) (version string, providerOpts map[string]string, backends []model.StorageBackendState, secretConsistent bool, imagesMatch bool) {
	opts := map[string]string{}

	if u, ok := snap.ProviderObjects["ConfigMap/"+hcloudCAConfigMapName]; ok && u != nil {
		var cm corev1.ConfigMap
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &cm); err == nil {
			if ca := cm.Data["hcloud-ca.pem"]; ca != "" {
				opts["ca"] = ca
			}
		}
	}

	if u, ok := snap.ProviderObjects["Secret/"+hcloudSecretName]; ok && u != nil {
		var sec corev1.Secret
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &sec); err == nil {
			secHash := sec.Annotations[secretHashAnnotation]
			tok := string(sec.Data["token"])
			if tok != "" && secHash != "" && secHash == model.StorageSecretHash(map[string]string{"token": tok}) {
				secretConsistent = true
			}
		}
	}

	var dep *appsv1.Deployment
	if u, ok := snap.ProviderObjects["Deployment/"+hcloudControllerName]; ok && u != nil {
		var d appsv1.Deployment
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &d); err == nil {
			dep = &d
		}
	}
	var ds *appsv1.DaemonSet
	if u, ok := snap.ProviderObjects["DaemonSet/"+hcloudNodeName]; ok && u != nil {
		var d appsv1.DaemonSet
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &d); err == nil {
			ds = &d
		}
	}

	var controllerDriverImg string
	if dep != nil {
		for _, c := range dep.Spec.Template.Spec.Containers {
			if c.Name == hcloudDriverContainer {
				controllerDriverImg = c.Image
				for _, e := range c.Env {
					if e.Name == "HCLOUD_ENDPOINT" && e.Value != "" {
						opts["endpoint"] = e.Value
					}
				}
			}
		}
		if ds != nil {
			if imgTag, ok := strings.CutPrefix(controllerDriverImg, hcloudDriverImageRepo+":"); ok &&
				model.IsOCITag(imgTag) &&
				labelSafeVersion(imgTag) == versionOf(dep) &&
				versionOf(ds) == versionOf(dep) &&
				hcloudControllerImagesMatch(dep.Spec.Template.Spec.Containers, imgTag) &&
				hcloudNodeImagesMatch(ds.Spec.Template.Spec.Containers, imgTag) {
				version = imgTag
				imagesMatch = true
			}
		}
	}

	scs := slices.Clone(snap.StorageClasses)
	slices.SortFunc(scs, func(a, b storagev1.StorageClass) int {
		return cmp.Compare(a.Name, b.Name)
	})
	for _, sc := range scs {
		fs := sc.Parameters["fsType"]
		var bOpts map[string]string
		if fs != "" {
			bOpts = map[string]string{"fs": fs}
		}
		scReady := sc.Provisioner == hcloudCSIDriverName &&
			sc.AllowVolumeExpansion != nil && *sc.AllowVolumeExpansion &&
			sc.VolumeBindingMode != nil && *sc.VolumeBindingMode == storagev1.VolumeBindingWaitForFirstConsumer &&
			sc.ReclaimPolicy != nil && *sc.ReclaimPolicy == corev1.PersistentVolumeReclaimDelete &&
			(fs == "ext4" || fs == "xfs")
		backends = append(backends, model.StorageBackendState{
			Name:    sc.Name,
			Options: bOpts,
			Ready:   scReady,
		})
	}
	if len(opts) == 0 {
		opts = nil
	}
	return version, opts, backends, secretConsistent, imagesMatch
}

func hcloudControllerImagesMatch(containers []corev1.Container, version string) bool {
	want := map[string]string{
		"csi-attacher":        hcloudAttacherImage,
		"csi-resizer":         hcloudResizerImage,
		"csi-provisioner":     hcloudProvisionerImage,
		hcloudDriverContainer: hcloudDriverImage(version),
		"liveness-probe":      hcloudLivenessProbeImage,
	}
	return containersMatchImages(containers, want)
}

func hcloudNodeImagesMatch(containers []corev1.Container, version string) bool {
	want := map[string]string{
		"csi-node-driver-registrar": hcloudRegistrarImage,
		hcloudDriverContainer:       hcloudDriverImage(version),
		"liveness-probe":            hcloudLivenessProbeImage,
	}
	return containersMatchImages(containers, want)
}
