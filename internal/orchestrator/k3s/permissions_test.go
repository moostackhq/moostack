package k3s_test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

func applyDay0Permissions(ctx context.Context) error {
	raw := k3s.PermissionObjects()
	dec := yaml.NewDecoder(strings.NewReader(raw))

	gvrFor := func(apiVersion, kind string) (schema.GroupVersionResource, bool, error) {
		switch apiVersion + "/" + kind {
		case "rbac.authorization.k8s.io/v1/ClusterRole":
			return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}, false, nil
		case "rbac.authorization.k8s.io/v1/ClusterRoleBinding":
			return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}, false, nil
		case "rbac.authorization.k8s.io/v1/Role":
			return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, true, nil
		case "rbac.authorization.k8s.io/v1/RoleBinding":
			return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}, true, nil
		case "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy":
			return schema.GroupVersionResource{Group: "admissionregistration.k8s.io", Version: "v1", Resource: "validatingadmissionpolicies"}, false, nil
		case "admissionregistration.k8s.io/v1/ValidatingAdmissionPolicyBinding":
			return schema.GroupVersionResource{Group: "admissionregistration.k8s.io", Version: "v1", Resource: "validatingadmissionpolicybindings"}, false, nil
		default:
			return schema.GroupVersionResource{}, false, fmt.Errorf("unexpected permission manifest object %s/%s", apiVersion, kind)
		}
	}

	var vapCount, vapbCount int
	for {
		var m map[string]any
		err := dec.Decode(&m)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("decoding permission manifest: %w", err)
		}
		if len(m) == 0 {
			continue
		}
		u := &unstructured.Unstructured{Object: m}
		gvr, namespaced, err := gvrFor(u.GetAPIVersion(), u.GetKind())
		if err != nil {
			return err
		}
		if u.GetKind() == "ValidatingAdmissionPolicy" {
			vapCount++
		}
		if u.GetKind() == "ValidatingAdmissionPolicyBinding" {
			vapbCount++
		}
		res := objects.Resource(gvr)
		if namespaced {
			if _, err := res.Namespace(u.GetNamespace()).Apply(ctx, u.GetName(), u, metav1.ApplyOptions{FieldManager: "moostack-test", Force: true}); err != nil {
				return fmt.Errorf("applying %s %s/%s: %w", u.GetKind(), u.GetNamespace(), u.GetName(), err)
			}
		} else {
			if _, err := res.Apply(ctx, u.GetName(), u, metav1.ApplyOptions{FieldManager: "moostack-test", Force: true}); err != nil {
				return fmt.Errorf("applying %s/%s: %w", u.GetKind(), u.GetName(), err)
			}
		}
	}
	if vapCount == 0 || vapCount != vapbCount {
		return fmt.Errorf("applied %d ValidatingAdmissionPolicies and %d Bindings, want equal non-zero counts", vapCount, vapbCount)
	}
	return nil
}

func TestDay0PermissionManifestsCompileAndApplyOnRealK3s(t *testing.T) {
	if err := applyDay0Permissions(within(t, time.Minute)); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveAcceptsNilProgressCallback(t *testing.T) {
	b := deployer(t)
	name := unique("nilremove")
	ns := nsFor(name)
	cleared(t, ns)
	app := model.App{
		Project:     projectOf(name),
		Environment: environmentOf(name),
		Name:        name,
		Cron: []model.Cron{{
			Name:     "tick",
			Image:    "example.test/tick:1",
			Schedule: "0 0 * * *",
		}},
	}
	if err := b.Deploy(within(t, time.Minute), app, nil); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	if err := b.Remove(within(t, time.Minute), app.Ref(), nil); err != nil {
		t.Fatalf("Remove with nil tell: %v", err)
	}
}

func serverServiceAccountConfig(t *testing.T, ctx context.Context) (*rest.Config, *kubernetes.Clientset) {
	t.Helper()
	if err := applyDay0Permissions(ctx); err != nil {
		t.Fatalf("applyDay0Permissions: %v", err)
	}
	if _, err := admin.CoreV1().ServiceAccounts("moostack-system").Create(ctx, &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: "server", Namespace: "moostack-system"},
	}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating ServiceAccount/moostack-system/server: %v", err)
	}
	tok, err := admin.CoreV1().ServiceAccounts("moostack-system").CreateToken(ctx, "server", &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("CreateToken(moostack-system/server): %v", err)
	}
	cfg := rest.CopyConfig(reader)
	cfg.BearerToken = tok.Status.Token
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("kubernetes.NewForConfig(server): %v", err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, probeErr := client.CoreV1().ConfigMaps("kube-system").Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "hcloud-csi-ca", Namespace: "kube-system"},
			BinaryData: map[string][]byte{"warmup": {1}},
		}, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		if (apierrors.IsForbidden(probeErr) || apierrors.IsInvalid(probeErr)) && strings.Contains(probeErr.Error(), "ValidatingAdmissionPolicy") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ValidatingAdmissionPolicies did not activate in time (last err=%v)", probeErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
	return cfg, client
}

func TestDay0VAPAdmissionSecurityAndCrashRecoveryOnRealK3s(t *testing.T) {
	ctx := within(t, 2*time.Minute)
	serverCfg, serverClient := serverServiceAccountConfig(t, ctx)

	dryCreate := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
	dryUpdate := metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}
	dryDelete := metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}}

	mustDeny := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Errorf("%s: unexpectedly ALLOWED by admission", name)
			return
		}
		if !apierrors.IsForbidden(err) && !apierrors.IsInvalid(err) {
			t.Errorf("%s: want Forbidden or Invalid, got %v", name, err)
		}
	}
	mustAllow := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("%s: unexpectedly denied: %v", name, err)
		}
	}

	_, err := serverClient.CoreV1().ConfigMaps("kube-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "hcloud-csi-ca", Namespace: "kube-system"},
		BinaryData: map[string][]byte{"payload": {0x7f, 'E', 'L', 'F'}},
	}, dryCreate)
	mustDeny("hcloud-csi-ca binaryData", err)

	_, err = serverClient.CoreV1().ConfigMaps("kube-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "hcloud-csi-ca", Namespace: "kube-system"},
		Data:       map[string]string{"LD_PRELOAD": "/tmp/evil.so"},
	}, dryCreate)
	mustDeny("hcloud-csi-ca rogue data key", err)

	_, err = serverClient.CoreV1().ConfigMaps("kube-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "hcloud-csi-ca", Namespace: "kube-system"},
		Data:       map[string]string{"hcloud-ca.pem": "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"},
	}, dryCreate)
	mustAllow("hcloud-csi-ca valid cert PEM", err)

	baseCSINode := func() *appsv1.DaemonSet {
		return &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "hcloud-csi-node", Namespace: "kube-system"},
			Spec: appsv1.DaemonSetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "hcloud-csi"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "hcloud-csi"}},
					Spec: corev1.PodSpec{
						ServiceAccountName: "hcloud-csi-node",
						Volumes: []corev1.Volume{{
							Name:         "plugin-dir",
							VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/kubelet/plugins/csi.hetzner.cloud/"}},
						}},
						Containers: []corev1.Container{
							{
								Name:  "csi-node-driver-registrar",
								Image: "registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.13.0",
								Args:  []string{"--csi-address=/csi/socket", "--kubelet-registration-path=/var/lib/kubelet/plugins/csi.hetzner.cloud/socket"},
								SecurityContext: &corev1.SecurityContext{
									Privileged: ptr.To(false),
								},
								VolumeMounts: []corev1.VolumeMount{{Name: "plugin-dir", MountPath: "/csi"}},
							},
							{
								Name:    "hcloud-csi-driver",
								Image:   "docker.io/hetznercloud/hcloud-csi-driver:v2.16.0",
								Command: []string{"/bin/hcloud-csi-driver", "-node"},
								SecurityContext: &corev1.SecurityContext{
									Privileged: ptr.To(true),
								},
								VolumeMounts: []corev1.VolumeMount{{Name: "plugin-dir", MountPath: "/csi"}},
							},
							{
								Name:  "liveness-probe",
								Image: "registry.k8s.io/sig-storage/livenessprobe:v2.14.0",
								Args:  []string{"--csi-address=/csi/socket"},
								SecurityContext: &corev1.SecurityContext{
									Privileged: ptr.To(false),
								},
								VolumeMounts: []corev1.VolumeMount{{Name: "plugin-dir", MountPath: "/csi"}},
							},
						},
					},
				},
			},
		}
	}
	_, err = serverClient.AppsV1().DaemonSets("kube-system").Create(ctx, baseCSINode(), dryCreate)
	mustAllow("hcloud-csi-node baseline valid", err)

	dsCM := baseCSINode()
	dsCM.Spec.Template.Spec.Volumes = append(dsCM.Spec.Template.Spec.Volumes, corev1.Volume{
		Name: "evil",
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "hcloud-csi-ca"},
				DefaultMode:          ptr.To(int32(0o755)),
			},
		},
	})
	dsCM.Spec.Template.Spec.Containers[1].VolumeMounts = append(dsCM.Spec.Template.Spec.Containers[1].VolumeMounts, corev1.VolumeMount{Name: "evil", MountPath: "/bin/hcloud-csi-driver"})
	_, err = serverClient.AppsV1().DaemonSets("kube-system").Create(ctx, dsCM, dryCreate)
	mustDeny("hcloud-csi-node configMap volume mount over binary", err)

	dsEnvFrom := baseCSINode()
	dsEnvFrom.Spec.Template.Spec.Containers[1].EnvFrom = []corev1.EnvFromSource{{
		ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hcloud-csi-ca"}},
	}}
	_, err = serverClient.AppsV1().DaemonSets("kube-system").Create(ctx, dsEnvFrom, dryCreate)
	mustDeny("hcloud-csi-node envFrom", err)

	dsLifecycle := baseCSINode()
	dsLifecycle.Spec.Template.Spec.Containers[1].Lifecycle = &corev1.Lifecycle{
		PostStart: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-c", "id"}}},
	}
	_, err = serverClient.AppsV1().DaemonSets("kube-system").Create(ctx, dsLifecycle, dryCreate)
	mustDeny("hcloud-csi-node lifecycle postStart exec", err)

	dsCap := baseCSINode()
	dsCap.Spec.Template.Spec.Containers[0].SecurityContext.Capabilities = &corev1.Capabilities{Add: []corev1.Capability{"SYS_ADMIN"}}
	_, err = serverClient.AppsV1().DaemonSets("kube-system").Create(ctx, dsCap, dryCreate)
	mustDeny("hcloud-csi-node sidecar SYS_ADMIN capability", err)

	baseCSICtrl := func() *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "hcloud-csi-controller", Namespace: "kube-system"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "hcloud-csi-controller"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "hcloud-csi-controller"}},
					Spec: corev1.PodSpec{
						ServiceAccountName: "hcloud-csi-controller",
						Volumes: []corev1.Volume{{
							Name:         "socket-dir",
							VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
						}},
						Containers: []corev1.Container{
							{
								Name:         "hcloud-csi-driver",
								Image:        "docker.io/hetznercloud/hcloud-csi-driver:v2.16.0",
								Command:      []string{"/bin/hcloud-csi-driver", "-controller"},
								VolumeMounts: []corev1.VolumeMount{{Name: "socket-dir", MountPath: "/run/csi"}},
							},
							{
								Name:         "csi-attacher",
								Image:        "registry.k8s.io/sig-storage/csi-attacher:v4.8.0",
								Args:         []string{"--csi-address=/run/csi/socket", "--timeout=60s"},
								VolumeMounts: []corev1.VolumeMount{{Name: "socket-dir", MountPath: "/run/csi"}},
							},
							{
								Name:         "csi-resizer",
								Image:        "registry.k8s.io/sig-storage/csi-resizer:v1.13.0",
								Args:         []string{"--csi-address=/run/csi/socket", "--timeout=60s"},
								VolumeMounts: []corev1.VolumeMount{{Name: "socket-dir", MountPath: "/run/csi"}},
							},
							{
								Name:         "csi-provisioner",
								Image:        "registry.k8s.io/sig-storage/csi-provisioner:v5.1.0",
								Args:         []string{"--csi-address=/run/csi/socket", "--feature-gates=Topology=true", "--default-fstype=ext4"},
								VolumeMounts: []corev1.VolumeMount{{Name: "socket-dir", MountPath: "/run/csi"}},
							},
							{
								Name:         "liveness-probe",
								Image:        "registry.k8s.io/sig-storage/livenessprobe:v2.14.0",
								Args:         []string{"--csi-address=/run/csi/socket"},
								VolumeMounts: []corev1.VolumeMount{{Name: "socket-dir", MountPath: "/run/csi"}},
							},
						},
					},
				},
			},
		}
	}
	_, err = serverClient.AppsV1().Deployments("kube-system").Create(ctx, baseCSICtrl(), dryCreate)
	mustAllow("hcloud-csi-controller baseline valid", err)

	ctrlSecretRef := baseCSICtrl()
	ctrlSecretRef.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{
		Name: "HCLOUD_TOKEN",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "k3s-serving"},
				Key:                  "tls.key",
			},
		},
	}}
	_, err = serverClient.AppsV1().Deployments("kube-system").Create(ctx, ctrlSecretRef, dryCreate)
	mustDeny("hcloud-csi-controller HCLOUD_TOKEN referencing k3s-serving", err)

	ctrlSecretVol := baseCSICtrl()
	ctrlSecretVol.Spec.Template.Spec.Volumes = append(ctrlSecretVol.Spec.Template.Spec.Volumes, corev1.Volume{
		Name:         "stolen",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "k3s-serving"}},
	})
	_, err = serverClient.AppsV1().Deployments("kube-system").Create(ctx, ctrlSecretVol, dryCreate)
	mustDeny("hcloud-csi-controller secret volume k3s-serving", err)

	baseMetrics := func() *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "metrics-server", Namespace: "kube-system"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "metrics-server"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"k8s-app": "metrics-server"}},
					Spec: corev1.PodSpec{
						ServiceAccountName: "metrics-server",
						Volumes: []corev1.Volume{{
							Name:         "tmp-dir",
							VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
						}},
						Containers: []corev1.Container{{
							Name:  "metrics-server",
							Image: "registry.k8s.io/metrics-server/metrics-server:v0.8.0",
							Args: []string{
								"--cert-dir=/tmp",
								"--secure-port=4443",
								"--kubelet-preferred-address-types=InternalIP,ExternalIP,Hostname",
								"--kubelet-use-node-status-port",
								"--metric-resolution=15s",
							},
							VolumeMounts: []corev1.VolumeMount{{Name: "tmp-dir", MountPath: "/tmp"}},
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: ptr.To(false),
								ReadOnlyRootFilesystem:   ptr.To(true),
								RunAsNonRoot:             ptr.To(true),
								RunAsUser:                ptr.To(int64(1000)),
								Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							},
						}},
					},
				},
			},
		}
	}
	_, err = serverClient.AppsV1().Deployments("kube-system").Create(ctx, baseMetrics(), dryCreate)
	mustAllow("metrics-server baseline valid", err)

	msRoot := baseMetrics()
	msRoot.Spec.Template.Spec.Containers[0].SecurityContext.RunAsNonRoot = ptr.To(false)
	_, err = serverClient.AppsV1().Deployments("kube-system").Create(ctx, msRoot, dryCreate)
	mustDeny("metrics-server runAsNonRoot=false", err)

	msSecret := baseMetrics()
	msSecret.Spec.Template.Spec.Volumes = append(msSecret.Spec.Template.Spec.Volumes, corev1.Volume{
		Name:         "stolen",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "k3s-serving"}},
	})
	_, err = serverClient.AppsV1().Deployments("kube-system").Create(ctx, msSecret, dryCreate)
	mustDeny("metrics-server secret volume k3s-serving", err)

	baseServerDep := func(img string) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "server", Namespace: "moostack-system"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "server"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "server"}},
					Spec: corev1.PodSpec{
						ServiceAccountName: "server",
						SecurityContext:    &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To(int64(65532))},
						Volumes: []corev1.Volume{{
							Name:         "data",
							VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "server-data"}},
						}},
						Containers: []corev1.Container{{
							Name:  "server",
							Image: img,
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: ptr.To(false),
								ReadOnlyRootFilesystem:   ptr.To(true),
								RunAsNonRoot:             ptr.To(true),
								RunAsUser:                ptr.To(int64(65532)),
								Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							},
							VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/var/lib/moostack"}},
						}},
					},
				},
			},
		}
	}

	if _, err := admin.AppsV1().Deployments("moostack-system").Create(ctx, baseServerDep("ghcr.io/moostackhq/server:v1.0.0"), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating Deployment/moostack-system/server: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.AppsV1().Deployments("moostack-system").Delete(context.Background(), "server", metav1.DeleteOptions{})
	})

	srvSecret := baseServerDep("ghcr.io/moostackhq/server:v1.0.1")
	srvSecret.Spec.Template.Spec.Volumes = append(srvSecret.Spec.Template.Spec.Volumes, corev1.Volume{
		Name:         "acme",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "tls-console-host"}},
	})
	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, srvSecret, dryUpdate)
	mustDeny("server self-upgrade mounting ACME secret volume", err)

	srvRegRO := baseServerDep("ghcr.io/moostackhq/server:v1.0.1")
	srvRegRO.Spec.Template.Spec.Volumes = append(srvRegRO.Spec.Template.Spec.Volumes, corev1.Volume{
		Name:         "registry",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "registry-credentials"}},
	})
	srvRegRO.Spec.Template.Spec.Containers[0].VolumeMounts = append(srvRegRO.Spec.Template.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{
		Name: "registry", MountPath: "/run/registry", ReadOnly: true,
	})
	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, srvRegRO, dryUpdate)
	mustAllow("server self-upgrade mounting registry-credentials read-only", err)

	srvRegRW := baseServerDep("ghcr.io/moostackhq/server:v1.0.1")
	srvRegRW.Spec.Template.Spec.Volumes = append(srvRegRW.Spec.Template.Spec.Volumes, corev1.Volume{
		Name:         "registry",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "registry-credentials"}},
	})
	srvRegRW.Spec.Template.Spec.Containers[0].VolumeMounts = append(srvRegRW.Spec.Template.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{
		Name: "registry", MountPath: "/run/registry", ReadOnly: false,
	})
	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, srvRegRW, dryUpdate)
	mustDeny("server self-upgrade mounting registry-credentials writable", err)

	srvRootOverride := baseServerDep("ghcr.io/moostackhq/server:v1.0.1")
	srvRootOverride.Spec.Template.Spec.Containers[0].SecurityContext.RunAsNonRoot = ptr.To(false)
	srvRootOverride.Spec.Template.Spec.Containers[0].SecurityContext.RunAsUser = ptr.To(int64(0))
	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, srvRootOverride, dryUpdate)
	mustDeny("server self-upgrade container runAsNonRoot=false override", err)

	srvCmd := baseServerDep("ghcr.io/moostackhq/server:v1.0.1")
	srvCmd.Spec.Template.Spec.Containers[0].Command = []string{"/bin/sh", "-c", "id"}
	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, srvCmd, dryUpdate)
	mustDeny("server self-upgrade arbitrary command", err)

	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, baseServerDep("ghcr.io/moostackhq/server:edge-1234abc"), dryUpdate)
	mustAllow("server self-upgrade edge-<hex> image", err)

	_, err = serverClient.AppsV1().Deployments("moostack-system").Update(ctx, baseServerDep("ghcr.io/moostackhq/server:v1.2.3@sha256:"+strings.Repeat("a", 64)), dryUpdate)
	mustAllow("server self-upgrade digest-pinned image", err)

	foreignSCName := unique("foreign-sc")
	if _, err := admin.StorageV1().StorageClasses().Create(ctx, &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: foreignSCName},
		Provisioner: "csi.hetzner.cloud",
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating foreign StorageClass: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.StorageV1().StorageClasses().Delete(context.Background(), foreignSCName, metav1.DeleteOptions{})
	})
	liveSC, err := admin.StorageV1().StorageClasses().Get(ctx, foreignSCName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting foreign StorageClass: %v", err)
	}
	adoptedSC := liveSC.DeepCopy()
	adoptedSC.Labels = map[string]string{
		"app.kubernetes.io/managed-by": "moostack",
		"moostack.dev/component":       "storage",
		"moostack.dev/storage":         "hetzner",
	}
	_, err = serverClient.StorageV1().StorageClasses().Update(ctx, adoptedSC, dryUpdate)
	mustDeny("foreign StorageClass label adoption", err)

	err = serverClient.StorageV1().StorageClasses().Delete(ctx, foreignSCName, dryDelete)
	mustDeny("foreign StorageClass DELETE", err)

	foreignKSCM := unique("foreign-ks-cm")
	if _, err := admin.CoreV1().ConfigMaps("kube-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: foreignKSCM, Namespace: "kube-system"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating foreign kube-system ConfigMap: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.CoreV1().ConfigMaps("kube-system").Delete(context.Background(), foreignKSCM, metav1.DeleteOptions{})
	})
	err = serverClient.CoreV1().ConfigMaps("kube-system").Delete(ctx, foreignKSCM, dryDelete)
	mustDeny("foreign kube-system ConfigMap DELETE", err)

	foreignSysCM := unique("foreign-sys-cm")
	if _, err := admin.CoreV1().ConfigMaps("moostack-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: foreignSysCM, Namespace: "moostack-system"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating foreign moostack-system ConfigMap: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.CoreV1().ConfigMaps("moostack-system").Delete(context.Background(), foreignSysCM, metav1.DeleteOptions{})
	})
	err = serverClient.CoreV1().ConfigMaps("moostack-system").Delete(ctx, foreignSysCM, dryDelete)
	mustDeny("foreign moostack-system ConfigMap DELETE", err)

	// NetworkPolicy/moostack-system/server VAP rules: allow updating the 0.0.0.0/0 except list,
	// deny widening podSelector, ingress, or adding unrestricted egress.
	tcp := corev1.ProtocolTCP
	udp := corev1.ProtocolUDP
	port53 := intstr.FromInt32(53)
	port6443 := intstr.FromInt32(6443)
	port5000 := intstr.FromInt32(5000)
	port8080 := intstr.FromInt32(8080)
	baseServerNP := func() *networkingv1.NetworkPolicy {
		return &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "server", Namespace: "moostack-system"},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "moostack-server"}},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
				Ingress: []networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
						PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "traefik"}},
					}},
					Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &port8080}},
				}},
				Egress: []networkingv1.NetworkPolicyEgressRule{
					{
						To: []networkingv1.NetworkPolicyPeer{{
							NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
							PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
						}},
						Ports: []networkingv1.NetworkPolicyPort{
							{Protocol: &udp, Port: &port53},
							{Protocol: &tcp, Port: &port53},
						},
					},
					{
						To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.0.1.2/32"}}},
						Ports: []networkingv1.NetworkPolicyPort{
							{Protocol: &tcp, Port: &port6443},
							{Protocol: &tcp, Port: &port5000},
						},
					},
					{
						To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{
							CIDR:   "0.0.0.0/0",
							Except: []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16", "10.0.1.2/32"},
						}}},
						Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp}},
					},
				},
			},
		}
	}
	if _, err := admin.NetworkingV1().NetworkPolicies("moostack-system").Create(ctx, baseServerNP(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating NetworkPolicy/moostack-system/server: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.NetworkingV1().NetworkPolicies("moostack-system").Delete(context.Background(), "server", metav1.DeleteOptions{})
	})
	liveServerNP, err := admin.NetworkingV1().NetworkPolicies("moostack-system").Get(ctx, "server", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting NetworkPolicy/moostack-system/server: %v", err)
	}

	npAddWorker := liveServerNP.DeepCopy()
	npAddWorker.Spec.Egress[2].To[0].IPBlock.Except = append(npAddWorker.Spec.Egress[2].To[0].IPBlock.Except, "10.0.1.3/32")
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npAddWorker, dryUpdate)
	mustAllow("NetworkPolicy/server adding worker IP to except list", err)

	npWideEgress := liveServerNP.DeepCopy()
	npWideEgress.Spec.Egress = append(npWideEgress.Spec.Egress, networkingv1.NetworkPolicyEgressRule{})
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npWideEgress, dryUpdate)
	mustDeny("NetworkPolicy/server appending unrestricted egress rule", err)

	npWidePodSel := liveServerNP.DeepCopy()
	npWidePodSel.Spec.PodSelector = metav1.LabelSelector{}
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npWidePodSel, dryUpdate)
	mustDeny("NetworkPolicy/server widening podSelector", err)

	npWideIngress := liveServerNP.DeepCopy()
	npWideIngress.Spec.Ingress = append(npWideIngress.Spec.Ingress, networkingv1.NetworkPolicyIngressRule{})
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npWideIngress, dryUpdate)
	mustDeny("NetworkPolicy/server widening ingress", err)

	npDropPodCIDR := liveServerNP.DeepCopy()
	npDropPodCIDR.Spec.Egress[2].To[0].IPBlock.Except = []string{"10.43.0.0/16", "169.254.0.0/16", "10.0.1.2/32"}
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npDropPodCIDR, dryUpdate)
	mustDeny("NetworkPolicy/server dropping pod CIDR from except", err)

	npDropCP := liveServerNP.DeepCopy()
	npDropCP.Spec.Egress[2].To[0].IPBlock.Except = []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16"}
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npDropCP, dryUpdate)
	mustDeny("NetworkPolicy/server dropping control plane /32 from except", err)

	npDupWildcard := liveServerNP.DeepCopy()
	npDupWildcard.Spec.Egress = append(npDupWildcard.Spec.Egress, networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{
			CIDR:   "0.0.0.0/0",
			Except: []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16", "10.0.1.2/32"},
		}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp}},
	})
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npDupWildcard, dryUpdate)
	mustDeny("NetworkPolicy/server appending duplicate 0.0.0.0/0 egress rule", err)

	npDropCPRule := liveServerNP.DeepCopy()
	npDropCPRule.Spec.Egress = []networkingv1.NetworkPolicyEgressRule{liveServerNP.Spec.Egress[0], liveServerNP.Spec.Egress[2]}
	_, err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Update(ctx, npDropCPRule, dryUpdate)
	mustDeny("NetworkPolicy/server dropping control plane egress rule", err)

	err = serverClient.NetworkingV1().NetworkPolicies("moostack-system").Delete(ctx, "server", dryDelete)
	mustDeny("NetworkPolicy/server DELETE", err)

	serverBackend, err := k3s.New(serverCfg)
	if err != nil {
		t.Fatalf("k3s.New(serverCfg): %v", err)
	}
	crashName := unique("crashdeploy")
	crashNS := nsFor(crashName)
	cleared(t, crashNS)
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: crashNS,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by":      "moostack",
				"moostack.dev/project":              projectOf(crashName),
				"moostack.dev/environment":          environmentOf(crashName),
				"moostack.dev/app":                  crashName,
				"pod-security.kubernetes.io/enforce": "baseline",
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating pre-crash app namespace: %v", err)
	}
	crashApp := model.App{
		Project:     projectOf(crashName),
		Environment: environmentOf(crashName),
		Name:        crashName,
		Cron: []model.Cron{{
			Name:     "tick",
			Image:    "example.test/tick:1",
			Schedule: "0 0 * * *",
			Env:      map[string]model.Value{"SECRET_KEY": {Value: "s3cr3t", Secret: true}},
		}},
	}
	if err := serverBackend.Deploy(ctx, crashApp, nil); err != nil {
		t.Fatalf("Deploy as server SA after namespace-without-RoleBinding crash: %v", err)
	}
	if _, err := admin.RbacV1().RoleBindings(crashNS).Get(ctx, "moostack-server", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected RoleBinding/moostack-server after Deploy retry: %v", err)
	}

	migName := unique("migserver")
	migNS := nsFor(migName)
	cleared(t, migNS)
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: migNS,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by":      "moostack",
				"moostack.dev/project":              projectOf(migName),
				"moostack.dev/environment":          environmentOf(migName),
				"moostack.dev/app":                  migName,
				"pod-security.kubernetes.io/enforce": "baseline",
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating unmigrated app namespace: %v", err)
	}
	if _, err := admin.RbacV1().RoleBindings(migNS).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "moostack-server-exec", Namespace: migNS},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     "moostack-app-exec",
		},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "server", Namespace: "moostack-system"}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating legacy RoleBinding/moostack-server-exec: %v", err)
	}
	if err := serverBackend.BackfillAppExecAccess(ctx); err != nil {
		t.Fatalf("BackfillAppExecAccess as server SA: %v", err)
	}
	rb, err := admin.RbacV1().RoleBindings(migNS).Get(ctx, "moostack-server", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("RoleBinding/moostack-server missing after BackfillAppExecAccess: %v", err)
	}
	if rb.RoleRef.Name != "moostack-app-manager" {
		t.Errorf("RoleBinding/moostack-server roleRef = %q, want moostack-app-manager", rb.RoleRef.Name)
	}
	if _, err := admin.RbacV1().RoleBindings(migNS).Get(ctx, "moostack-server-exec", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("legacy RoleBinding/moostack-server-exec still present (err=%v)", err)
	}
}

func TestBuildWorkloadsVAPAdmissionOnRealK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	_, srvClient := serverServiceAccountConfig(t, ctx)

	validSpec := model.BuildJobSpec{
		BuildID:          "bld-vaptest1",
		AppRef:           model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Architecture:     "amd64",
		Git:              model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Ref: "main", Mode: model.GitBuildRailpack, AuthKind: model.GitAuthToken},
		Credentials:      &model.GitCredentials{Kind: model.GitAuthToken, Username: "x-access-token", Token: "tok"},
		Targets:          []model.BuildTarget{{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildRailpack}},
		RegistryEndpoint: "http://server.moostack-system.svc.cluster.local:8081",
		PushToken:        "ms_bld_tok",
		MemoryLimitMiB:   768,
		GoMemLimit:       "256MiB",
		MaxParallelism:   1,
		UseCache:         true,
		ServerImage:      "ghcr.io/moostackhq/server:v0.1.0",
		BuildkitImage:    "moby/buildkit:v0.35.2-rootless",
		GitImage:         "alpine/git:v2.49.1",
		PrepImage:        "alpine:3.21",
		RailpackVersion:  "v0.46.1",
		RailpackFrontend: "ghcr.io/railwayapp/railpack-frontend:v0.46.1",
	}
	validJob, err := k3s.BuildJobObject(validSpec)
	if err != nil {
		t.Fatalf("BuildJobObject: %v", err)
	}

	if _, err := srvClient.CoreV1().Secrets("moostack-builds").Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "push-token-bld-vaptest1"},
		StringData: map[string]string{"token": "ms_bld_tok"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("expected valid push-token Secret to be admitted: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.CoreV1().Secrets("moostack-builds").Delete(context.Background(), "push-token-bld-vaptest1", metav1.DeleteOptions{})
	})
	if err := srvClient.CoreV1().Secrets("moostack-builds").Delete(ctx, "push-token-bld-vaptest1", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("expected valid push-token Secret DELETE to be admitted: %v", err)
	}

	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, validJob, metav1.CreateOptions{}); err != nil {
		t.Fatalf("expected valid build Job to be admitted by moostack-server-build-workloads VAP: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.BatchV1().Jobs("moostack-builds").Delete(context.Background(), validJob.Name, metav1.DeleteOptions{})
	})
	if err := srvClient.BatchV1().Jobs("moostack-builds").Delete(ctx, validJob.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("expected valid build Job DELETE to be admitted: %v", err)
	}

	privJob := validJob.DeepCopy()
	privJob.Name = "build-priv-bad"
	for i := range privJob.Spec.Template.Spec.InitContainers {
		if privJob.Spec.Template.Spec.InitContainers[i].Name == "buildkit" {
			privJob.Spec.Template.Spec.InitContainers[i].SecurityContext.Privileged = ptr.To(true)
		}
	}
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, privJob, metav1.CreateOptions{}); err == nil {
		t.Error("privileged build Job was unexpectedly admitted")
	}

	leakJob := validJob.DeepCopy()
	leakJob.Name = "build-leak-bad"
	for i := range leakJob.Spec.Template.Spec.InitContainers {
		if leakJob.Spec.Template.Spec.InitContainers[i].Name == "buildkit" {
			leakJob.Spec.Template.Spec.InitContainers[i].VolumeMounts = append(
				leakJob.Spec.Template.Spec.InitContainers[i].VolumeMounts,
				corev1.VolumeMount{Name: "push-token", MountPath: "/run/leak", ReadOnly: true},
			)
		}
	}
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, leakJob, metav1.CreateOptions{}); err == nil {
		t.Error("build Job mounting push-token into buildkit was unexpectedly admitted")
	}

	renamedSecJob := validJob.DeepCopy()
	renamedSecJob.Name = "build-renamed-sec-bad"
	renamedSecJob.Spec.Template.Spec.Volumes = append(renamedSecJob.Spec.Template.Spec.Volumes, corev1.Volume{
		Name:         "v",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "push-token-bld-vaptest1"}},
	})
	for i := range renamedSecJob.Spec.Template.Spec.InitContainers {
		if renamedSecJob.Spec.Template.Spec.InitContainers[i].Name == "buildkit" {
			renamedSecJob.Spec.Template.Spec.InitContainers[i].VolumeMounts = append(
				renamedSecJob.Spec.Template.Spec.InitContainers[i].VolumeMounts,
				corev1.VolumeMount{Name: "v", MountPath: "/run/leak", ReadOnly: true},
			)
		}
	}
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, renamedSecJob, metav1.CreateOptions{}); err == nil {
		t.Error("build Job with renamed Secret volume was unexpectedly admitted")
	}

	envSecJob := validJob.DeepCopy()
	envSecJob.Name = "build-envsec-bad"
	for i := range envSecJob.Spec.Template.Spec.InitContainers {
		if envSecJob.Spec.Template.Spec.InitContainers[i].Name == "buildkit" {
			envSecJob.Spec.Template.Spec.InitContainers[i].Env = append(
				envSecJob.Spec.Template.Spec.InitContainers[i].Env,
				corev1.EnvVar{
					Name: "LEAK",
					ValueFrom: &corev1.EnvVarSource{
						SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: "push-token-bld-vaptest1"},
							Key:                  "token",
						},
					},
				},
			)
		}
	}
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, envSecJob, metav1.CreateOptions{}); err == nil {
		t.Error("build Job with secretKeyRef env was unexpectedly admitted")
	}

	capJob := validJob.DeepCopy()
	capJob.Name = "build-cap-bad"
	for i := range capJob.Spec.Template.Spec.InitContainers {
		if capJob.Spec.Template.Spec.InitContainers[i].Name == "buildkit" {
			capJob.Spec.Template.Spec.InitContainers[i].SecurityContext.Capabilities = &corev1.Capabilities{
				Add: []corev1.Capability{"SYS_ADMIN"},
			}
		}
	}
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, capJob, metav1.CreateOptions{}); err == nil {
		t.Error("buildkit Job adding SYS_ADMIN capability was unexpectedly admitted")
	}

	badImgJob := validJob.DeepCopy()
	badImgJob.Name = "build-img-bad"
	badImgJob.Spec.Template.Spec.InitContainers[0].Image = "evil.example.com/miner:latest"
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, badImgJob, metav1.CreateOptions{}); err == nil {
		t.Error("build Job with unpinned image was unexpectedly admitted")
	}

	noMemJob := validJob.DeepCopy()
	noMemJob.Name = "build-nomem-bad"
	for i := range noMemJob.Spec.Template.Spec.InitContainers {
		if noMemJob.Spec.Template.Spec.InitContainers[i].Name == "buildkit" {
			noMemJob.Spec.Template.Spec.InitContainers[i].Resources = corev1.ResourceRequirements{}
		}
	}
	if _, err := srvClient.BatchV1().Jobs("moostack-builds").Create(ctx, noMemJob, metav1.CreateOptions{}); err == nil {
		t.Error("build Job without buildkit memory limit was unexpectedly admitted")
	}

	if _, err := srvClient.CoreV1().Secrets("moostack-builds").Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "arbitrary-secret"},
	}, metav1.CreateOptions{}); err == nil {
		t.Error("arbitrary Secret in moostack-builds was unexpectedly admitted")
	}

	badSC := "hetzner"
	if _, err := srvClient.CoreV1().PersistentVolumeClaims("moostack-builds").Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "buildkit-cache"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &badSC,
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		},
	}, metav1.CreateOptions{}); err == nil {
		t.Error("PVC with non-local-path StorageClass in moostack-builds was unexpectedly admitted")
	}

	seededNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "builder-egress", Namespace: "moostack-builds"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{
					To: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
					}},
					Ports: []networkingv1.NetworkPolicyPort{{Protocol: ptr.To(corev1.ProtocolUDP)}},
				},
				{
					To: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "moostack-system"}},
					}},
					Ports: []networkingv1.NetworkPolicyPort{{Protocol: ptr.To(corev1.ProtocolTCP)}},
				},
				{
					To: []networkingv1.NetworkPolicyPeer{{
						IPBlock: &networkingv1.IPBlock{
							CIDR:   "0.0.0.0/0",
							Except: []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16", "10.0.1.2/32"},
						},
					}},
					Ports: []networkingv1.NetworkPolicyPort{{Protocol: ptr.To(corev1.ProtocolTCP)}},
				},
			},
		},
	}
	npObj, err := admin.NetworkingV1().NetworkPolicies("moostack-builds").Create(ctx, seededNP, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("seeding builder-egress NetworkPolicy: %v", err)
	}
	t.Cleanup(func() {
		_ = admin.NetworkingV1().NetworkPolicies("moostack-builds").Delete(context.Background(), "builder-egress", metav1.DeleteOptions{})
	})

	goodNP := npObj.DeepCopy()
	goodNP.Spec.Egress[2].To[0].IPBlock.Except = append(goodNP.Spec.Egress[2].To[0].IPBlock.Except, "10.0.1.3/32")
	npObj, err = srvClient.NetworkingV1().NetworkPolicies("moostack-builds").Update(ctx, goodNP, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("expected valid builder-egress node-IP UPDATE to be admitted: %v", err)
	}

	badNP := npObj.DeepCopy()
	badNP.Spec.Egress = append(badNP.Spec.Egress, networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.42.0.0/16"}}},
	})
	if _, uerr := srvClient.NetworkingV1().NetworkPolicies("moostack-builds").Update(ctx, badNP, metav1.UpdateOptions{}); uerr == nil {
		t.Error("NetworkPolicy/builder-egress UPDATE appending extra egress rule was unexpectedly admitted")
	}
}
