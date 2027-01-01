package k3s

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/moostackhq/moostack/internal/model"
)

func TestEnsureBuildCachePVCRecoversAfterPinnedWorkerRemovedOrCordoned(t *testing.T) {
	t.Parallel()

	pinnedPV := func(pvName, nodeName string) *corev1.PersistentVolume {
		return &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pvName},
			Spec: corev1.PersistentVolumeSpec{
				ClaimRef: &corev1.ObjectReference{
					Namespace: buildsNamespace,
					Name:      buildkitCachePVCName,
				},
				NodeAffinity: &corev1.VolumeNodeAffinity{
					Required: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key:      corev1.LabelHostname,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{nodeName},
							}},
						}},
					},
				},
			},
		}
	}

	t.Run("ignores disposable build cache in NodeVolumes and cleans it on deleteNode", func(t *testing.T) {
		cs := fake.NewSimpleClientset(
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker1", UID: types.UID("u-w1"), Labels: map[string]string{corev1.LabelArchStable: "amd64"}}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cp1", UID: types.UID("u-cp1"), Labels: map[string]string{corev1.LabelArchStable: "amd64"}}},
			&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:        buildkitCachePVCName,
					Namespace:   buildsNamespace,
					UID:         types.UID("pvc-old"),
					Annotations: map[string]string{pvcSelectedNodeAnnotation: "worker1"},
				},
				Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-bk-1"},
			},
			pinnedPV("pv-bk-1", "worker1"),
		)
		a := &api{client: cs}

		held, err := a.volumes(t.Context(), "worker1")
		if err != nil {
			t.Fatalf("volumes(worker1): %v", err)
		}
		if len(held) != 0 {
			t.Fatalf("volumes(worker1) = %v, want empty (disposable build cache must not block removal)", held)
		}

		if err := a.deleteNode(t.Context(), "worker1"); err != nil {
			t.Fatalf("deleteNode(worker1): %v", err)
		}
		if _, err := cs.CoreV1().PersistentVolumeClaims(buildsNamespace).Get(t.Context(), buildkitCachePVCName, metav1.GetOptions{}); err == nil {
			t.Fatal("buildkit-cache PVC still exists after deleteNode(worker1)")
		}

		if err := a.ensureBuildResources(t.Context(), model.BuildJobSpec{UseCache: true, Architecture: "amd64"}); err != nil {
			t.Fatalf("ensureBuildResources after worker removal: %v", err)
		}
		pvc, err := cs.CoreV1().PersistentVolumeClaims(buildsNamespace).Get(t.Context(), buildkitCachePVCName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("recreated buildkit-cache PVC missing: %v", err)
		}
		if pvc.Spec.VolumeName != "" || pvc.Annotations[pvcSelectedNodeAnnotation] != "" {
			t.Fatalf("recreated PVC still bound/pinned: volume=%q selected=%q", pvc.Spec.VolumeName, pvc.Annotations[pvcSelectedNodeAnnotation])
		}
	})

	t.Run("self-heals orphaned PVC when pinned node vanished or was cordoned out-of-band", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			node     *corev1.Node
			wantDrop bool
		}{
			{name: "pinned node missing", node: nil, wantDrop: true},
			{
				name: "pinned node cordoned",
				node: &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: "worker1", Labels: map[string]string{corev1.LabelArchStable: "amd64"}},
					Spec:       corev1.NodeSpec{Unschedulable: true},
				},
				wantDrop: true,
			},
			{
				name: "pinned node wrong architecture",
				node: &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: "worker1", Labels: map[string]string{corev1.LabelArchStable: "arm64"}},
				},
				wantDrop: true,
			},
			{
				name: "pinned node healthy and schedulable",
				node: &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: "worker1", Labels: map[string]string{corev1.LabelArchStable: "amd64"}},
				},
				wantDrop: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cs := fake.NewSimpleClientset(
					&corev1.PersistentVolumeClaim{
						ObjectMeta: metav1.ObjectMeta{
							Name:      buildkitCachePVCName,
							Namespace: buildsNamespace,
							UID:       types.UID("pvc-existing"),
						},
						Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-bk-1"},
					},
					pinnedPV("pv-bk-1", "worker1"),
				)
				if tc.node != nil {
					_, _ = cs.CoreV1().Nodes().Create(t.Context(), tc.node, metav1.CreateOptions{})
				}
				a := &api{client: cs}
				if err := a.ensureBuildResources(t.Context(), model.BuildJobSpec{UseCache: true, Architecture: "amd64"}); err != nil {
					t.Fatalf("ensureBuildResources: %v", err)
				}
				pvc, err := cs.CoreV1().PersistentVolumeClaims(buildsNamespace).Get(t.Context(), buildkitCachePVCName, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("get PVC: %v", err)
				}
				if tc.wantDrop && pvc.Spec.VolumeName != "" {
					t.Fatalf("expected orphaned PVC to be recreated unbound, still bound to %q", pvc.Spec.VolumeName)
				}
				if !tc.wantDrop && pvc.Spec.VolumeName != "pv-bk-1" {
					t.Fatalf("healthy PVC was recreated unexpectedly: volume=%q", pvc.Spec.VolumeName)
				}
			})
		}
	})
}
