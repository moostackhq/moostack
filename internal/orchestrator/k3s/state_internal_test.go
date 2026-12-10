package k3s

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/moostackhq/moostack/internal/model"
)

func TestNodeStateOfMapsAllReadinessAndCordonedCombinations(t *testing.T) {
	status := func(conds []corev1.NodeCondition) corev1.NodeStatus {
		return corev1.NodeStatus{
			Capacity:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2021376Ki")},
			Conditions: conds,
			Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeHostName, Address: "host"},
				{Type: corev1.NodeInternalIP, Address: "10.0.0.2"},
				{Type: corev1.NodeInternalIP, Address: "fd00::1"},
			},
			NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64", KubeletVersion: "v1.37.2+k3s1"},
		}
	}

	for name, tc := range map[string]struct {
		node corev1.Node
		want model.NodeState
	}{
		"ready uncordoned control plane": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"node-role.kubernetes.io/control-plane": "true"}},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}),
			},
			want: model.NodeState{Name: "n1", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, ControlPlane: true, Readiness: model.NodeReady},
		},
		"ready cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n2"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}),
			},
			want: model.NodeState{Name: "n2", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeReady, Cordoned: true},
		},
		"not ready false uncordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n3"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}),
			},
			want: model.NodeState{Name: "n3", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"not ready false cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n4"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}),
			},
			want: model.NodeState{Name: "n4", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady, Cordoned: true},
		},
		"not ready unknown condition uncordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n5"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}),
			},
			want: model.NodeState{Name: "n5", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"not ready unknown condition cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n6"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}),
			},
			want: model.NodeState{Name: "n6", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady, Cordoned: true},
		},
		"no ready condition uncordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n7", Labels: map[string]string{"node-role.kubernetes.io/control-plane": "false"}},
				Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse}}},
			},
			want: model.NodeState{Name: "n7", Readiness: model.NodeReadinessUnknown},
		},
		"no ready condition cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n8"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
			},
			want: model.NodeState{Name: "n8", Readiness: model.NodeReadinessUnknown, Cordoned: true},
		},
		"empty ready condition status fails closed": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n9"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: ""}}),
			},
			want: model.NodeState{Name: "n9", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"unexpected ready condition status fails closed": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n10"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: "Other"}}),
			},
			want: model.NodeState{Name: "n10", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"duplicate ready conditions match nodeReady first-match rule true then false": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n11"},
				Status: status([]corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
					{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
				}),
			},
			want: model.NodeState{Name: "n11", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeReady},
		},
		"duplicate ready conditions match nodeReady first-match rule false then true": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n12"},
				Status: status([]corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				}),
			},
			want: model.NodeState{Name: "n12", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := nodeStateOf(tc.node)
			if got != tc.want {
				t.Errorf("nodeStateOf = %+v, want %+v", got, tc.want)
			}
			if (got.Readiness == model.NodeReady) != nodeReady(&tc.node) {
				t.Errorf("nodeStateOf.Readiness=%v disagrees with nodeReady=%t", got.Readiness, nodeReady(&tc.node))
			}
		})
	}
}

func TestAppendVolume(t *testing.T) {
	var vols []string
	appendVolume(&vols, "", "shop-")
	appendVolume(&vols, "shop-", "shop-")
	appendVolume(&vols, "shop-db-data", "shop-")
	appendVolume(&vols, "shop-db-data", "shop-")
	appendVolume(&vols, "shop-shop-data", "shop-")
	appendVolume(&vols, "shared-cache", "shop-")
	want := []string{"db-data", "shop-data", "shared-cache"}
	if !slices.Equal(vols, want) {
		t.Errorf("appendVolume = %q, want %q", vols, want)
	}
}
