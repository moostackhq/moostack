package k3s

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
)

func TestBuildJobSpecStructureAndIsolation(t *testing.T) {
	t.Parallel()

	spec := model.BuildJobSpec{
		BuildID:          "bld-abc123",
		AppRef:           model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Architecture:     "amd64",
		Git:              model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Ref: "main", Mode: model.GitBuildRailpack, AuthKind: model.GitAuthToken, AuthUsername: "x-access-token"},
		Credentials:      &model.GitCredentials{Kind: model.GitAuthToken, Username: "x-access-token", Token: "ghp_secret"},
		Targets:          []model.BuildTarget{{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildRailpack}},
		RegistryEndpoint: "http://server.moostack-system.svc.cluster.local:8081",
		PushToken:        "ms_bld_secret",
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
		RailpackSHA256:   "3430e5a918f53b8a55aa3a9ee7f8265c1438947ecc587bc7491397cf1d372a60",
	}

	job, err := buildJobObject(spec)
	if err != nil {
		t.Fatalf("buildJobObject: %v", err)
	}
	if job.Namespace != buildsNamespace {
		t.Errorf("namespace = %q, want %q", job.Namespace, buildsNamespace)
	}
	if job.Name != "build-bld-abc123" {
		t.Errorf("name = %q, want build-bld-abc123", job.Name)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("backoffLimit = %v, want 0", job.Spec.BackoffLimit)
	}

	ps := job.Spec.Template.Spec
	if ps.AutomountServiceAccountToken == nil || *ps.AutomountServiceAccountToken {
		t.Error("automountServiceAccountToken must be explicitly false")
	}
	if ps.HostNetwork || ps.HostPID || ps.HostIPC {
		t.Error("build pod must not enable hostNetwork/hostPID/hostIPC")
	}
	if ps.NodeSelector["kubernetes.io/arch"] != "amd64" {
		t.Errorf("nodeSelector arch = %q, want amd64", ps.NodeSelector["kubernetes.io/arch"])
	}

	secretVols := map[string]bool{}
	for _, v := range ps.Volumes {
		if v.HostPath != nil {
			t.Errorf("build pod has forbidden hostPath volume %q", v.Name)
		}
		if v.Secret != nil {
			secretVols[v.Name] = true
		}
	}

	findInit := func(name string) *corev1.Container {
		for i := range ps.InitContainers {
			if ps.InitContainers[i].Name == name {
				return &ps.InitContainers[i]
			}
		}
		return nil
	}

	gitC := findInit("git-clone")
	if gitC == nil {
		t.Fatal("missing git-clone initContainer")
	}
	hasGitAuth := false
	for _, m := range gitC.VolumeMounts {
		if m.Name == "git-auth" {
			hasGitAuth = true
		}
		if m.Name == "push-token" {
			t.Error("git-clone must never mount push-token")
		}
	}
	if !hasGitAuth {
		t.Error("git-clone missing git-auth mount for private repo")
	}

	bkC := findInit("buildkit")
	if bkC == nil {
		t.Fatal("missing buildkit initContainer")
	}
	for _, m := range bkC.VolumeMounts {
		if secretVols[m.Name] {
			t.Errorf("buildkit container mounts secret volume %q; buildkit must hold zero secrets", m.Name)
		}
	}
	if bkC.SecurityContext == nil || bkC.SecurityContext.Privileged != nil && *bkC.SecurityContext.Privileged {
		t.Error("buildkit must not be privileged")
	}
	if bkC.SecurityContext.RunAsUser == nil || *bkC.SecurityContext.RunAsUser != 1000 {
		t.Errorf("buildkit runAsUser = %v, want 1000", bkC.SecurityContext.RunAsUser)
	}
	memLim := bkC.Resources.Limits[corev1.ResourceMemory]
	if memLim.Value() != 768<<20 {
		t.Errorf("buildkit memory limit = %d, want %d", memLim.Value(), 768<<20)
	}

	if len(ps.Containers) != 1 || ps.Containers[0].Name != "push" {
		t.Fatalf("expected single main container 'push', got %v", ps.Containers)
	}
	pushC := ps.Containers[0]
	hasPushTok := false
	for _, m := range pushC.VolumeMounts {
		if m.Name == "git-auth" {
			t.Error("push container must never mount git-auth")
		}
		if m.Name == "push-token" {
			hasPushTok = true
		}
	}
	if !hasPushTok {
		t.Error("push container missing push-token mount")
	}
	if pushC.SecurityContext == nil || pushC.SecurityContext.ReadOnlyRootFilesystem == nil || !*pushC.SecurityContext.ReadOnlyRootFilesystem {
		t.Error("push container must have readOnlyRootFilesystem: true")
	}
}

func TestBuildJobPlanOnlyOmitsBuildAndPushStages(t *testing.T) {
	t.Parallel()
	spec := model.BuildJobSpec{
		BuildID:          "bld-plan123",
		AppRef:           model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Architecture:     "amd64",
		Git:              model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Ref: "main", Mode: model.GitBuildAppFile},
		RegistryEndpoint: "http://server.moostack-system.svc.cluster.local:8081",
		PushToken:        "ms_bld_plan_tok",
		ServerImage:      "ghcr.io/moostackhq/server:v0.1.0",
		GitImage:         "alpine/git:v2.49.1",
		PrepImage:        "alpine:3.21",
		PlanOnly:         true,
	}
	job, err := buildJobObject(spec)
	if err != nil {
		t.Fatalf("buildJobObject(PlanOnly): %v", err)
	}
	ps := job.Spec.Template.Spec
	for _, ic := range ps.InitContainers {
		if ic.Name == "buildkit" {
			t.Fatal("PlanOnly build job must not include buildkit initContainer")
		}
	}
	if len(ps.Containers) != 1 || ps.Containers[0].Name != "push" || !slices.Contains(ps.Containers[0].Args, "-plan-only") {
		t.Fatalf("PlanOnly main containers = %v, want single 'push' container with -plan-only", ps.Containers)
	}
	for _, v := range ps.Volumes {
		if v.Name == "config" || v.Name == "cache" {
			t.Fatalf("PlanOnly build job unexpectedly includes volume %q", v.Name)
		}
	}
}

func TestBuildNetworkPolicyIsolatesClusterAndZot(t *testing.T) {
	t.Parallel()

	np := builderNetworkPolicyObject([]netip.Addr{netip.MustParseAddr("10.0.1.2"), netip.MustParseAddr("10.0.1.3")})
	if np.GetNamespace() != buildsNamespace || np.GetName() != buildNetworkPolicyName {
		t.Fatalf("unexpected NetPol %s/%s", np.GetNamespace(), np.GetName())
	}
	egress, found, err := unstructured.NestedSlice(np.Object, "spec", "egress")
	if err != nil || !found || len(egress) < 3 {
		t.Fatalf("expected >= 3 egress rules, got %v (err=%v)", egress, err)
	}
	var internetExcept []string
	var serverPort int64
	for _, raw := range egress {
		rule, _ := raw.(map[string]any)
		tos, _ := rule["to"].([]any)
		ports, _ := rule["ports"].([]any)
		for _, rawTo := range tos {
			toMap, _ := rawTo.(map[string]any)
			if ipb, ok := toMap["ipBlock"].(map[string]any); ok && ipb["cidr"] == "0.0.0.0/0" {
				for _, ex := range ipb["except"].([]any) {
					internetExcept = append(internetExcept, ex.(string))
				}
			}
			if nsSel, ok := toMap["namespaceSelector"].(map[string]any); ok {
				if ml, ok := nsSel["matchLabels"].(map[string]any); ok && ml["kubernetes.io/metadata.name"] == systemNamespace {
					for _, rawP := range ports {
						pm, _ := rawP.(map[string]any)
						if p, ok := pm["port"].(int64); ok {
							serverPort = p
						}
					}
				}
			}
		}
	}
	if serverPort != builderPort {
		t.Errorf("server egress port = %d, want %d (must not allow port 8080)", serverPort, builderPort)
	}
	joined := strings.Join(internetExcept, ",")
	for _, mustBlock := range []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16", "10.0.1.2/32", "10.0.1.3/32"} {
		if !strings.Contains(joined, mustBlock) {
			t.Errorf("builder internet egress missing except %q (got %v)", mustBlock, internetExcept)
		}
	}
}

func TestDetectBuildPodOutcome(t *testing.T) {
	t.Parallel()

	oomPod := corev1.Pod{
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "buildkit",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 137,
							Reason:   "OOMKilled",
						},
					},
				},
			},
		},
	}
	res := detectBuildPodOutcome(&oomPod, &batchv1.Job{Status: batchv1.JobStatus{Failed: 1}})
	if !res.OOMKilled || res.ExitCode != 137 {
		t.Errorf("OOM pod outcome = %+v, want OOMKilled=true ExitCode=137", res)
	}
}
