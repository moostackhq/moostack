package k3s

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type fakeClusterServer struct {
	mu           sync.Mutex
	objs         map[string]*unstructured.Unstructured
	rvSeq        int
	uidSeq       int
	deleteOrder  []string
	appliedOrder []string
	onGet        func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool)
	onDelete     func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool)
	onApply      func(s *fakeClusterServer, key string, body []byte) (int, any, bool)
	onPatch      func(s *fakeClusterServer, key, contentType string, body []byte) (int, any, bool)
}

func newFakeClusterServer(t *testing.T) (*fakeClusterServer, *Backend) {
	t.Helper()
	s := &fakeClusterServer{
		objs: map[string]*unstructured.Unstructured{},
	}
	srv := httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(srv.Close)

	a, err := newAPI(&rest.Config{
		Host:          srv.URL,
		QPS:           -1,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatalf("newAPI: %v", err)
	}
	a.pollInterval = 5 * time.Millisecond
	return s, &Backend{api: a}
}

func fakeObjKey(gvkGroup, resource, namespace, name string) string {
	return gvkGroup + "/" + resource + "/" + namespace + "/" + name
}

func (s *fakeClusterServer) put(obj *unstructured.Unstructured) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := obj.DeepCopy()
	if cp.GetUID() == "" {
		s.uidSeq++
		cp.SetUID(types.UID(fmt.Sprintf("uid-%d", s.uidSeq)))
	}
	if cp.GetResourceVersion() == "" {
		s.rvSeq++
		cp.SetResourceVersion(fmt.Sprintf("%d", s.rvSeq))
	}
	if cp.GetGeneration() == 0 {
		cp.SetGeneration(1)
	}
	key := objectPathKey(cp)
	s.objs[key] = cp
}

func (s *fakeClusterServer) get(key string) *unstructured.Unstructured {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o, ok := s.objs[key]; ok {
		return o.DeepCopy()
	}
	return nil
}

func (s *fakeClusterServer) deletes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.deleteOrder)
}

func (s *fakeClusterServer) applied() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.appliedOrder)
}

func (s *fakeClusterServer) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.objs))
}

func objectPathKey(o *unstructured.Unstructured) string {
	gvk := o.GroupVersionKind()
	res := kindToResource(gvk.Kind)
	return fakeObjKey(gvk.Group, res, o.GetNamespace(), o.GetName())
}

func kindToResource(kind string) string {
	switch kind {
	case "ServiceAccount":
		return "serviceaccounts"
	case "ConfigMap":
		return "configmaps"
	case "Secret":
		return "secrets"
	case "Pod":
		return "pods"
	case "PersistentVolumeClaim":
		return "persistentvolumeclaims"
	case "PersistentVolume":
		return "persistentvolumes"
	case "Service":
		return "services"
	case "Deployment":
		return "deployments"
	case "StatefulSet":
		return "statefulsets"
	case "DaemonSet":
		return "daemonsets"
	case "NetworkPolicy":
		return "networkpolicies"
	case "ClusterRole":
		return "clusterroles"
	case "ClusterRoleBinding":
		return "clusterrolebindings"
	case "RoleBinding":
		return "rolebindings"
	case "APIService":
		return "apiservices"
	case "ClusterIssuer":
		return "clusterissuers"
	case "Certificate":
		return "certificates"
	case "StorageClass":
		return "storageclasses"
	case "CSIDriver":
		return "csidrivers"
	case "VolumeAttachment":
		return "volumeattachments"
	case "ValidatingAdmissionPolicy":
		return "validatingadmissionpolicies"
	case "ValidatingAdmissionPolicyBinding":
		return "validatingadmissionpolicybindings"
	default:
		return strings.ToLower(kind) + "s"
	}
}

func mergeSSAMaps(dst, src map[string]any) map[string]any {
	out := make(map[string]any, len(dst)+len(src))
	for k, v := range dst {
		out[k] = v
	}
	for k, v := range src {
		if sm, ok := v.(map[string]any); ok {
			if dm, ok := out[k].(map[string]any); ok {
				out[k] = mergeSSAMaps(dm, sm)
				continue
			}
		}
		out[k] = v
	}
	return out
}

func (s *fakeClusterServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/api":
		io.WriteString(w, `{"kind":"APIVersions","versions":["v1"]}`)
		return
	case "/api/v1":
		io.WriteString(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[
			{"name":"nodes","namespaced":false,"kind":"Node","verbs":["get","list","create","update","patch","delete"]},
			{"name":"namespaces","namespaced":false,"kind":"Namespace","verbs":["get","list","create","update","patch","delete"]},
			{"name":"serviceaccounts","namespaced":true,"kind":"ServiceAccount","verbs":["get","list","create","update","patch","delete"]},
			{"name":"services","namespaced":true,"kind":"Service","verbs":["get","list","create","update","patch","delete"]},
			{"name":"configmaps","namespaced":true,"kind":"ConfigMap","verbs":["get","list","create","update","patch","delete"]},
			{"name":"secrets","namespaced":true,"kind":"Secret","verbs":["get","list","create","update","patch","delete"]},
			{"name":"pods","namespaced":true,"kind":"Pod","verbs":["get","list","create","update","patch","delete"]},
			{"name":"persistentvolumeclaims","namespaced":true,"kind":"PersistentVolumeClaim","verbs":["get","list","create","update","patch","delete"]},
			{"name":"persistentvolumes","namespaced":false,"kind":"PersistentVolume","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis":
		io.WriteString(w, `{"kind":"APIGroupList","apiVersion":"v1","groups":[
			{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apps/v1","version":"v1"}},
			{"name":"rbac.authorization.k8s.io","versions":[{"groupVersion":"rbac.authorization.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"rbac.authorization.k8s.io/v1","version":"v1"}},
			{"name":"apiregistration.k8s.io","versions":[{"groupVersion":"apiregistration.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apiregistration.k8s.io/v1","version":"v1"}},
			{"name":"cert-manager.io","versions":[{"groupVersion":"cert-manager.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"cert-manager.io/v1","version":"v1"}},
			{"name":"storage.k8s.io","versions":[{"groupVersion":"storage.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"storage.k8s.io/v1","version":"v1"}},
			{"name":"traefik.io","versions":[{"groupVersion":"traefik.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"traefik.io/v1alpha1","version":"v1alpha1"}},
			{"name":"networking.k8s.io","versions":[{"groupVersion":"networking.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"networking.k8s.io/v1","version":"v1"}},
			{"name":"admissionregistration.k8s.io","versions":[{"groupVersion":"admissionregistration.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"admissionregistration.k8s.io/v1","version":"v1"}}
		]}`)
		return
	case "/apis/networking.k8s.io/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"networking.k8s.io/v1","resources":[
			{"name":"networkpolicies","namespaced":true,"kind":"NetworkPolicy","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/admissionregistration.k8s.io/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"admissionregistration.k8s.io/v1","resources":[
			{"name":"validatingadmissionpolicies","namespaced":false,"kind":"ValidatingAdmissionPolicy","verbs":["get","list","create","update","patch","delete"]},
			{"name":"validatingadmissionpolicybindings","namespaced":false,"kind":"ValidatingAdmissionPolicyBinding","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", "/apis/authorization.k8s.io/v1/subjectaccessreviews":
		io.WriteString(w, `{"apiVersion":"authorization.k8s.io/v1","kind":"SelfSubjectAccessReview","status":{"allowed":true}}`)
		return
	case "/apis/apps/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"apps/v1","resources":[
			{"name":"deployments","namespaced":true,"kind":"Deployment","verbs":["get","list","create","update","patch","delete"]},
			{"name":"statefulsets","namespaced":true,"kind":"StatefulSet","verbs":["get","list","create","update","patch","delete"]},
			{"name":"daemonsets","namespaced":true,"kind":"DaemonSet","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/storage.k8s.io/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"storage.k8s.io/v1","resources":[
			{"name":"storageclasses","namespaced":false,"kind":"StorageClass","verbs":["get","list","create","update","patch","delete"]},
			{"name":"csidrivers","namespaced":false,"kind":"CSIDriver","verbs":["get","list","create","update","patch","delete"]},
			{"name":"volumeattachments","namespaced":false,"kind":"VolumeAttachment","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/rbac.authorization.k8s.io/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"rbac.authorization.k8s.io/v1","resources":[
			{"name":"clusterroles","namespaced":false,"kind":"ClusterRole","verbs":["get","list","create","update","patch","delete"]},
			{"name":"clusterrolebindings","namespaced":false,"kind":"ClusterRoleBinding","verbs":["get","list","create","update","patch","delete"]},
			{"name":"roles","namespaced":true,"kind":"Role","verbs":["get","list","create","update","patch","delete"]},
			{"name":"rolebindings","namespaced":true,"kind":"RoleBinding","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/apiregistration.k8s.io/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"apiregistration.k8s.io/v1","resources":[
			{"name":"apiservices","namespaced":false,"kind":"APIService","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/cert-manager.io/v1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"cert-manager.io/v1","resources":[
			{"name":"clusterissuers","namespaced":false,"kind":"ClusterIssuer","verbs":["get","list","create","update","patch","delete"]},
			{"name":"certificates","namespaced":true,"kind":"Certificate","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	case "/apis/traefik.io/v1alpha1":
		io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"traefik.io/v1alpha1","resources":[
			{"name":"ingressroutes","namespaced":true,"kind":"IngressRoute","verbs":["get","list","create","update","patch","delete"]},
			{"name":"tlsstores","namespaced":true,"kind":"TLSStore","verbs":["get","list","create","update","patch","delete"]},
			{"name":"middlewares","namespaced":true,"kind":"Middleware","verbs":["get","list","create","update","patch","delete"]}
		]}`)
		return
	}

	group, resource, namespace, name, ok := parseK8sPath(r.URL.Path)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(apierrors.NewNotFound(schema.GroupResource{Resource: r.URL.Path}, "").Status())
		return
	}
	key := fakeObjKey(group, resource, namespace, name)
	body, _ := io.ReadAll(r.Body)

	s.mu.Lock()
	defer s.mu.Unlock()

	switch r.Method {
	case http.MethodGet:
		if name == "" {
			if s.onGet != nil {
				if code, payload, handled := s.onGet(s, key, nil); handled {
					w.WriteHeader(code)
					json.NewEncoder(w).Encode(payload)
					return
				}
			}
			sel := parseSimpleSelector(r.URL.Query().Get("labelSelector"))
			items := make([]map[string]any, 0)
			prefix := group + "/" + resource + "/"
			for _, k := range slices.Sorted(maps.Keys(s.objs)) {
				if !strings.HasPrefix(k, prefix) {
					continue
				}
				o := s.objs[k]
				if namespace != "" && o.GetNamespace() != namespace {
					continue
				}
				if !matchesSimpleSelector(o.GetLabels(), sel) {
					continue
				}
				items = append(items, o.Object)
			}
			apiVersion := "v1"
			if group != "" {
				apiVersion = group + "/v1"
			}
			json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": apiVersion,
				"kind":       resourceToListKind(resource),
				"items":      items,
			})
			return
		}
		obj := s.objs[key]
		if s.onGet != nil {
			if code, payload, handled := s.onGet(s, key, obj); handled {
				w.WriteHeader(code)
				json.NewEncoder(w).Encode(payload)
				return
			}
		}
		if obj == nil {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(apierrors.NewNotFound(schema.GroupResource{Group: group, Resource: resource}, name).Status())
			return
		}
		json.NewEncoder(w).Encode(obj.Object)

	case http.MethodPost:
		var raw map[string]any
		if err := json.Unmarshal(body, &raw); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		obj := &unstructured.Unstructured{Object: raw}
		if namespace != "" && obj.GetNamespace() == "" {
			obj.SetNamespace(namespace)
		}
		createKey := fakeObjKey(group, resource, obj.GetNamespace(), obj.GetName())
		if s.objs[createKey] != nil {
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(apierrors.NewAlreadyExists(schema.GroupResource{Group: group, Resource: resource}, obj.GetName()).Status())
			return
		}
		s.uidSeq++
		s.rvSeq++
		obj.SetUID(types.UID(fmt.Sprintf("uid-%d", s.uidSeq)))
		obj.SetResourceVersion(fmt.Sprintf("%d", s.rvSeq))
		obj.SetGeneration(1)
		s.objs[createKey] = obj
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(obj.Object)

	case http.MethodPut:
		var raw map[string]any
		if err := json.Unmarshal(body, &raw); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		existing := s.objs[key]
		if existing == nil {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(apierrors.NewNotFound(schema.GroupResource{Group: group, Resource: resource}, name).Status())
			return
		}
		obj := &unstructured.Unstructured{Object: raw}
		if namespace != "" && obj.GetNamespace() == "" {
			obj.SetNamespace(namespace)
		}
		s.rvSeq++
		obj.SetUID(existing.GetUID())
		obj.SetResourceVersion(fmt.Sprintf("%d", s.rvSeq))
		obj.SetGeneration(existing.GetGeneration() + 1)
		s.objs[key] = obj
		json.NewEncoder(w).Encode(obj.Object)

	case http.MethodPatch:
		ct := r.Header.Get("Content-Type")
		if s.onPatch != nil {
			if code, payload, handled := s.onPatch(s, key, ct, body); handled {
				w.WriteHeader(code)
				json.NewEncoder(w).Encode(payload)
				return
			}
		}
		if s.onApply != nil && !strings.Contains(ct, "json-patch+json") {
			if code, payload, handled := s.onApply(s, key, body); handled {
				w.WriteHeader(code)
				json.NewEncoder(w).Encode(payload)
				return
			}
		}
		existing := s.objs[key]
		if strings.Contains(ct, "json-patch+json") {
			if existing == nil {
				w.WriteHeader(http.StatusNotFound)
				json.NewEncoder(w).Encode(apierrors.NewNotFound(schema.GroupResource{Group: group, Resource: resource}, name).Status())
				return
			}
			var ops []map[string]any
			if err := json.Unmarshal(body, &ops); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			cand := existing.DeepCopy()
			for _, op := range ops {
				switch op["op"] {
				case "test":
					p, _ := op["path"].(string)
					val, _ := op["value"].(string)
					if p == "/metadata/uid" && string(cand.GetUID()) != val {
						w.WriteHeader(http.StatusUnprocessableEntity)
						json.NewEncoder(w).Encode(apierrors.NewInvalid(schema.GroupKind{Group: group, Kind: cand.GetKind()}, name, nil).Status())
						return
					}
					if p == "/metadata/resourceVersion" && cand.GetResourceVersion() != val {
						w.WriteHeader(http.StatusUnprocessableEntity)
						json.NewEncoder(w).Encode(apierrors.NewInvalid(schema.GroupKind{Group: group, Kind: cand.GetKind()}, name, nil).Status())
						return
					}
				case "remove":
					p, _ := op["path"].(string)
					parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
					unstructured.RemoveNestedField(cand.Object, parts...)
				case "replace":
					p, _ := op["path"].(string)
					parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
					_ = unstructured.SetNestedField(cand.Object, op["value"], parts...)
				}
			}
			if resource == "clusterissuers" {
				spec, _, _ := unstructured.NestedMap(cand.Object, "spec")
				if len(spec) == 0 {
					w.WriteHeader(http.StatusUnprocessableEntity)
					json.NewEncoder(w).Encode(apierrors.NewInvalid(schema.GroupKind{Group: group, Kind: "ClusterIssuer"}, name, nil).Status())
					return
				}
			}
			s.rvSeq++
			cand.SetResourceVersion(fmt.Sprintf("%d", s.rvSeq))
			cand.SetGeneration(cand.GetGeneration() + 1)
			s.objs[key] = cand
			json.NewEncoder(w).Encode(cand.Object)
			return
		}
		var raw map[string]any
		if err := json.Unmarshal(body, &raw); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		incoming := &unstructured.Unstructured{Object: raw}
		var obj *unstructured.Unstructured
		if existing != nil {
			if incoming.GetUID() != "" && incoming.GetUID() != existing.GetUID() {
				w.WriteHeader(http.StatusConflict)
				json.NewEncoder(w).Encode(apierrors.NewConflict(schema.GroupResource{Group: group, Resource: resource}, name, errors.New("uid mismatch")).Status())
				return
			}
			if incoming.GetResourceVersion() != "" && incoming.GetResourceVersion() != existing.GetResourceVersion() {
				w.WriteHeader(http.StatusConflict)
				json.NewEncoder(w).Encode(apierrors.NewConflict(schema.GroupResource{Group: group, Resource: resource}, name, errors.New("rv mismatch")).Status())
				return
			}
			if resource == "storageclasses" {
				oldFS, _, _ := unstructured.NestedString(existing.Object, "parameters", "fsType")
				newFS, _, _ := unstructured.NestedString(raw, "parameters", "fsType")
				if oldFS != newFS {
					w.WriteHeader(http.StatusUnprocessableEntity)
					json.NewEncoder(w).Encode(apierrors.NewInvalid(schema.GroupKind{Group: group, Kind: "StorageClass"}, name, nil).Status())
					return
				}
			}
			merged := mergeSSAMaps(existing.DeepCopy().Object, raw)
			obj = &unstructured.Unstructured{Object: merged}
			if resource == "clusterissuers" {
				_, hasSelf, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "selfSigned")
				_, hasACME, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "acme")
				if hasSelf && hasACME {
					w.WriteHeader(http.StatusUnprocessableEntity)
					json.NewEncoder(w).Encode(apierrors.NewInvalid(schema.GroupKind{Group: group, Kind: "ClusterIssuer"}, name, nil).Status())
					return
				}
			}
			obj.SetUID(existing.GetUID())
			if st, found := existing.Object["status"]; found {
				obj.Object["status"] = st
			}
			obj.SetGeneration(existing.GetGeneration() + 1)
		} else {
			obj = incoming
			s.uidSeq++
			obj.SetUID(types.UID(fmt.Sprintf("uid-%d", s.uidSeq)))
			obj.SetGeneration(1)
		}
		s.rvSeq++
		obj.SetResourceVersion(fmt.Sprintf("%d", s.rvSeq))
		if namespace != "" && obj.GetNamespace() == "" {
			obj.SetNamespace(namespace)
		}
		s.objs[key] = obj
		s.appliedOrder = append(s.appliedOrder, key)
		json.NewEncoder(w).Encode(obj.Object)

	case http.MethodDelete:
		existing := s.objs[key]
		if s.onDelete != nil {
			if code, payload, handled := s.onDelete(s, key, existing); handled {
				w.WriteHeader(code)
				json.NewEncoder(w).Encode(payload)
				return
			}
		}
		if existing == nil {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(apierrors.NewNotFound(schema.GroupResource{Group: group, Resource: resource}, name).Status())
			return
		}
		if len(body) > 0 {
			var opts metav1.DeleteOptions
			if err := json.Unmarshal(body, &opts); err == nil && opts.Preconditions != nil {
				if opts.Preconditions.UID != nil && *opts.Preconditions.UID != "" && *opts.Preconditions.UID != existing.GetUID() {
					w.WriteHeader(http.StatusConflict)
					json.NewEncoder(w).Encode(apierrors.NewConflict(schema.GroupResource{Group: group, Resource: resource}, name, errors.New("uid precondition failed")).Status())
					return
				}
				if opts.Preconditions.ResourceVersion != nil && *opts.Preconditions.ResourceVersion != "" && *opts.Preconditions.ResourceVersion != existing.GetResourceVersion() {
					w.WriteHeader(http.StatusConflict)
					json.NewEncoder(w).Encode(apierrors.NewConflict(schema.GroupResource{Group: group, Resource: resource}, name, errors.New("resourceVersion precondition failed")).Status())
					return
				}
			}
		}
		s.deleteOrder = append(s.deleteOrder, key)
		delete(s.objs, key)
		json.NewEncoder(w).Encode(metav1.Status{Status: metav1.StatusSuccess})
	}
}

func parseK8sPath(p string) (group, resource, namespace, name string, ok bool) {
	parts := strings.Split(strings.Trim(p, "/"), "/")
	if len(parts) < 3 {
		return "", "", "", "", false
	}
	var rest []string
	switch parts[0] {
	case "api":
		group = ""
		rest = parts[2:]
	case "apis":
		if len(parts) < 4 {
			return "", "", "", "", false
		}
		group = parts[1]
		rest = parts[3:]
	default:
		return "", "", "", "", false
	}
	if len(rest) >= 3 && rest[0] == "namespaces" {
		namespace = rest[1]
		resource = rest[2]
		if len(rest) >= 4 {
			name = rest[3]
		}
		return group, resource, namespace, name, true
	}
	resource = rest[0]
	if len(rest) >= 2 {
		name = rest[1]
	}
	return group, resource, "", name, true
}

func TestCapabilitiesReportsMetricsServerAndLocalStorage(t *testing.T) {
	t.Parallel()
	b := Through(nil, Cluster{Version: DefaultVersion})
	caps := b.Capabilities()
	if !caps.MetricsServer {
		t.Error("Capabilities().MetricsServer = false, want true")
	}
	gotNames := make([]string, len(caps.StorageProviders))
	for i, sp := range caps.StorageProviders {
		gotNames[i] = sp.Name
	}
	if !slices.Equal(gotNames, []string{"hetzner", "local"}) {
		t.Errorf("Capabilities().StorageProviders names = %q, want [hetzner local]", gotNames)
	}
	caps.StorageProviders[0].Name = "mutated"
	again := b.Capabilities().StorageProviders
	againNames := make([]string, len(again))
	for i, sp := range again {
		againNames[i] = sp.Name
	}
	if !slices.Equal(againNames, []string{"hetzner", "local"}) {
		t.Errorf("Capabilities() aliased internal slice: %q", againNames)
	}
}

func TestServerConfigPermanentlyDisablesBuiltInMetricsServer(t *testing.T) {
	t.Parallel()
	cfg := serverConfig(model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
	}, "token")
	if !strings.Contains(cfg, "disable:\n    - metrics-server\n") && !strings.Contains(cfg, "disable:\n  - metrics-server\n") {
		t.Errorf("serverConfig does not permanently disable metrics-server:\n%s", cfg)
	}
}

func TestMetricsServerObjectsSpecHardeningAndFlags(t *testing.T) {
	t.Parallel()
	objs := metricsServerObjects(testMetricsServerVersion)
	wantKinds := []string{
		"ServiceAccount/kube-system/metrics-server",
		"RoleBinding/kube-system/metrics-server-auth-reader",
		"ClusterRoleBinding//metrics-server:system:auth-delegator",
		"ClusterRoleBinding//system:metrics-server",
		"Service/kube-system/metrics-server",
		"Deployment/kube-system/metrics-server",
		"APIService//v1beta1.metrics.k8s.io",
	}
	var gotKinds []string
	var dep, apiSvc *unstructured.Unstructured
	for _, o := range objs {
		gotKinds = append(gotKinds, o.GetKind()+"/"+o.GetNamespace()+"/"+o.GetName())
		switch o.GetKind() {
		case "Deployment":
			dep = o
		case "APIService":
			apiSvc = o
		}
	}
	if !slices.Equal(gotKinds, wantKinds) {
		t.Fatalf("metricsServerObjects() = %v\nwant %v", gotKinds, wantKinds)
	}

	prio, _, _ := unstructured.NestedString(dep.Object, "spec", "template", "spec", "priorityClassName")
	if prio != "system-node-critical" {
		t.Errorf("priorityClassName = %q, want system-node-critical", prio)
	}
	sa, _, _ := unstructured.NestedString(dep.Object, "spec", "template", "spec", "serviceAccountName")
	if sa != "metrics-server" {
		t.Errorf("serviceAccountName = %q, want metrics-server", sa)
	}

	containers, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("len(containers) = %d, want 1", len(containers))
	}
	c := containers[0].(map[string]any)
	if img, _ := c["image"].(string); img != testMetricsServerImage {
		t.Errorf("image = %q, want %s", img, testMetricsServerImage)
	}
	if ver := dep.GetLabels()[versionLabel]; ver != testMetricsServerVersion {
		t.Errorf("Deployment %s = %q, want %q", versionLabel, ver, testMetricsServerVersion)
	}

	args, _, _ := unstructured.NestedStringSlice(c, "args")
	wantArgs := []string{
		"--cert-dir=/tmp",
		"--secure-port=4443",
		"--kubelet-preferred-address-types=InternalIP,ExternalIP,Hostname",
		"--kubelet-use-node-status-port",
		"--metric-resolution=15s",
	}
	if !slices.Equal(args, wantArgs) {
		t.Errorf("args = %q\nwant %q", args, wantArgs)
	}
	for _, a := range args {
		if strings.Contains(a, "kubelet-insecure-tls") || strings.Contains(a, "kubelet-certificate-authority") {
			t.Errorf("forbidden kubelet TLS flag present: %q", a)
		}
	}

	cpuReq, _, _ := unstructured.NestedString(c, "resources", "requests", "cpu")
	memReq, _, _ := unstructured.NestedString(c, "resources", "requests", "memory")
	if cpuReq != "100m" || memReq != "70Mi" {
		t.Errorf("requests = cpu:%q mem:%q, want 100m / 70Mi", cpuReq, memReq)
	}
	if _, hasLimits, _ := unstructured.NestedFieldNoCopy(c, "resources", "limits"); hasLimits {
		t.Error("resources.limits must be unset")
	}

	sc, _, _ := unstructured.NestedMap(c, "securityContext")
	if sc["runAsNonRoot"] != true {
		t.Errorf("runAsNonRoot = %v, want true", sc["runAsNonRoot"])
	}
	if sc["runAsUser"] != int64(1000) {
		t.Errorf("runAsUser = %v (%T), want int64(1000)", sc["runAsUser"], sc["runAsUser"])
	}
	if sc["readOnlyRootFilesystem"] != true {
		t.Errorf("readOnlyRootFilesystem = %v, want true", sc["readOnlyRootFilesystem"])
	}
	if sc["allowPrivilegeEscalation"] != false {
		t.Errorf("allowPrivilegeEscalation = %v, want false", sc["allowPrivilegeEscalation"])
	}
	drops, _, _ := unstructured.NestedStringSlice(sc, "capabilities", "drop")
	if !slices.Equal(drops, []string{"ALL"}) {
		t.Errorf("capabilities.drop = %q, want [ALL]", drops)
	}
	seccomp, _, _ := unstructured.NestedString(sc, "seccompProfile", "type")
	if seccomp != "RuntimeDefault" {
		t.Errorf("seccompProfile.type = %q, want RuntimeDefault", seccomp)
	}

	mounts, _, _ := unstructured.NestedSlice(c, "volumeMounts")
	if len(mounts) != 1 || mounts[0].(map[string]any)["mountPath"] != "/tmp" {
		t.Errorf("volumeMounts = %#v, want emptyDir mounted at /tmp", mounts)
	}
	vols, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "volumes")
	if len(vols) != 1 {
		t.Fatalf("volumes = %#v, want 1 emptyDir volume", vols)
	}
	if _, ok := vols[0].(map[string]any)["emptyDir"]; !ok {
		t.Errorf("volume is not emptyDir: %#v", vols[0])
	}

	group, _, _ := unstructured.NestedString(apiSvc.Object, "spec", "group")
	ver, _, _ := unstructured.NestedString(apiSvc.Object, "spec", "version")
	svcName, _, _ := unstructured.NestedString(apiSvc.Object, "spec", "service", "name")
	svcNS, _, _ := unstructured.NestedString(apiSvc.Object, "spec", "service", "namespace")
	if group != "metrics.k8s.io" || ver != "v1beta1" || svcName != "metrics-server" || svcNS != "kube-system" {
		t.Errorf("unexpected APIService spec: %#v", apiSvc.Object["spec"])
	}
}

func TestReconcileFeaturesEnableWaitsForDeploymentAndAPIService(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	depKey := fakeObjKey("apps", "deployments", "kube-system", "metrics-server")
	apiKey := fakeObjKey("apiregistration.k8s.io", "apiservices", "", "v1beta1.metrics.k8s.io")
	depPolls := 0
	apiPolls := 0
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case depKey:
			depPolls++
			cp := obj.DeepCopy()
			switch {
			case depPolls <= 1:
				cp.Object["status"] = map[string]any{
					"observedGeneration": int64(0),
					"availableReplicas":  int64(1),
					"conditions": []any{
						map[string]any{"type": "Progressing", "status": "False", "reason": "ProgressDeadlineExceeded"},
					},
				}
			case depPolls == 2:
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(2),
					"updatedReplicas":    int64(1),
					"availableReplicas":  int64(1),
				}
			case depPolls == 3:
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"availableReplicas":  int64(0),
				}
			default:
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"availableReplicas":  int64(1),
				}
			}
			return http.StatusOK, cp.Object, true
		case apiKey:
			apiPolls++
			cp := obj.DeepCopy()
			status := "False"
			msg := "endpoints not ready"
			if apiPolls >= 4 {
				status = "True"
				msg = "all checks passed"
			}
			cp.Object["status"] = map[string]any{
				"conditions": []any{
					map[string]any{"type": "Available", "status": status, "message": msg},
				},
			}
			return http.StatusOK, cp.Object, true
		}
		return 0, nil, false
	}

	var events []orchestrator.Progress
	if err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), func(p orchestrator.Progress) {
		events = append(events, p)
	}); err != nil {
		t.Fatalf("ReconcileFeatures(enable): %v", err)
	}
	if depPolls < 4 || apiPolls < 4 {
		t.Errorf("expected waiting on stale gen, rolling update, 0 available, and APIService (depPolls=%d apiPolls=%d)", depPolls, apiPolls)
	}
	if !slices.Contains(events, orchestrator.Progress{Step: orchestrator.Applying}) {
		t.Errorf("events missing Applying step: %+v", events)
	}
	if !slices.Contains(events, orchestrator.Progress{Step: orchestrator.WaitingForReady}) {
		t.Errorf("events missing WaitingForReady step: %+v", events)
	}
	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	if !st.Features.MetricsServer || st.Features.MetricsServerVersion != testMetricsServerVersion {
		t.Errorf("ClusterState().Features = %+v, want enabled %s", st.Features, testMetricsServerVersion)
	}
	if err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileFeatures(re-enable): %v", err)
	}
}

func TestReconcileFeaturesRefusesInvalidMetricsServerVersion(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	for _, feat := range []model.ClusterFeatures{
		{MetricsServer: true},
		{MetricsServer: true, MetricsServerVersion: "v0.9.0+bad"},
		{MetricsServer: true, MetricsServerVersion: "v0.9.0;id"},
	} {
		if err := b.ReconcileFeatures(t.Context(), feat, nil); err == nil {
			t.Errorf("ReconcileFeatures(%+v) = nil, want refusal for invalid version", feat)
		}
	}
	if len(s.keys()) != 0 {
		t.Errorf("refused ReconcileFeatures created objects: %v", s.keys())
	}
}

func TestReconcileFeaturesDisableDeletesAPIServiceFirstAndWaitsUntilGone(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	for _, o := range metricsServerObjects(testMetricsServerVersion) {
		s.put(o)
	}
	apiKey := fakeObjKey("apiregistration.k8s.io", "apiservices", "", "v1beta1.metrics.k8s.io")
	depKey := fakeObjKey("apps", "deployments", "kube-system", "metrics-server")

	apiDeleted := false
	apiGonePolls := 0
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == apiKey && obj != nil {
			s.deleteOrder = append(s.deleteOrder, key)
			apiDeleted = true
			return http.StatusOK, metav1.Status{Status: metav1.StatusSuccess}, true
		}
		if key != apiKey && apiDeleted && s.objs[apiKey] != nil {
			t.Errorf("deleted %s while APIService %s was still present!", key, apiKey)
		}
		return 0, nil, false
	}
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == apiKey && apiDeleted && obj != nil {
			apiGonePolls++
			if apiGonePolls >= 2 {
				delete(s.objs, apiKey)
				return http.StatusNotFound, apierrors.NewNotFound(schema.GroupResource{Group: "apiregistration.k8s.io", Resource: "apiservices"}, "v1beta1.metrics.k8s.io").Status(), true
			}
			return http.StatusOK, obj.Object, true
		}
		return 0, nil, false
	}

	var events []orchestrator.Progress
	if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, func(p orchestrator.Progress) {
		events = append(events, p)
	}); err != nil {
		t.Fatalf("ReconcileFeatures(disable): %v", err)
	}

	deletes := s.deletes()
	if len(deletes) < 7 {
		t.Fatalf("expected >= 7 deleted objects, got %d: %v", len(deletes), deletes)
	}
	if deletes[0] != apiKey {
		t.Errorf("first deleted object = %q, want APIService %q", deletes[0], apiKey)
	}
	if apiGonePolls < 2 {
		t.Errorf("did not wait for APIService to disappear (polls=%d)", apiGonePolls)
	}
	if s.get(depKey) != nil {
		t.Error("Deployment/metrics-server still exists after disable")
	}
	if !slices.Contains(events, orchestrator.Progress{Step: orchestrator.Removing}) {
		t.Errorf("events missing Removing step: %+v", events)
	}

	toldAgain := false
	if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, func(orchestrator.Progress) { toldAgain = true }); err != nil || toldAgain {
		t.Errorf("idempotent re-disable = %v (told=%t), want nil without telling", err, toldAgain)
	}
}

func TestReconcileFeaturesDisableStopsIfAPIServiceRemovalIsCanceled(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	for _, o := range metricsServerObjects(testMetricsServerVersion) {
		s.put(o)
	}
	apiKey := fakeObjKey("apiregistration.k8s.io", "apiservices", "", "v1beta1.metrics.k8s.io")
	depKey := fakeObjKey("apps", "deployments", "kube-system", "metrics-server")

	cause := errors.New("canceled while waiting for APIService")
	ctx, cancel := context.WithCancelCause(t.Context())
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == apiKey {
			s.deleteOrder = append(s.deleteOrder, key)
			cancel(cause)
			return http.StatusOK, metav1.Status{Status: metav1.StatusSuccess}, true
		}
		return 0, nil, false
	}

	var events []orchestrator.Progress
	err := b.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: false}, func(p orchestrator.Progress) {
		events = append(events, p)
	})
	if !errors.Is(err, cause) {
		t.Fatalf("ReconcileFeatures(disable canceled) = %v, want %v", err, cause)
	}
	if s.get(depKey) == nil {
		t.Error("Deployment was deleted even though APIService removal did not finish!")
	}
	if got := s.deletes(); !slices.Equal(got, []string{apiKey}) {
		t.Errorf("deletes = %v, want only APIService %q", got, apiKey)
	}
	if !slices.ContainsFunc(events, func(p orchestrator.Progress) bool { return p.Item != "" && p.Outcome == orchestrator.Failed }) {
		t.Errorf("events missing Failed item on cancel: %+v", events)
	}
}

func TestReconcileACMEPublicVsPrivateAndNoCertificateTouch(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	privNodes := []model.Node{
		{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2")},
		{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3"), PublicAddress: netip.MustParseAddr("100.64.0.2")},
	}
	toldPriv := false
	if err := b.ReconcileACME(t.Context(), model.ACMEConfig{Email: "ops@example.test"}, privNodes, func(orchestrator.Progress) { toldPriv = true }); err != nil || toldPriv {
		t.Fatalf("private ReconcileACME = %v (told=%t), want nil without telling", err, toldPriv)
	}
	if len(s.applied()) != 0 {
		t.Fatalf("private ReconcileACME applied objects: %v", s.applied())
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata":   map[string]any{"name": defaultIssuerName},
		"spec":       map[string]any{"selfSigned": map[string]any{}},
	}})
	certKey := fakeObjKey("cert-manager.io", "certificates", "moostack-system", consoleHostName)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "Certificate",
		"metadata":   map[string]any{"name": consoleHostName, "namespace": systemNamespace},
		"spec":       map[string]any{"dnsNames": []any{"console.prod.example.test"}},
	}})
	certBeforeRV := s.get(certKey).GetResourceVersion()

	issuerKey := fakeObjKey("cert-manager.io", "clusterissuers", "", defaultIssuerName)
	addrIssuerKey := fakeObjKey("cert-manager.io", "clusterissuers", "", nodeAddressesName)
	polls := map[string]int{}
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil || (key != issuerKey && key != addrIssuerKey) {
			return 0, nil, false
		}
		polls[key]++
		cp := obj.DeepCopy()
		if polls[key] == 1 {
			cp.Object["status"] = map[string]any{
				"conditions": []any{
					map[string]any{"type": "Ready", "status": "True", "observedGeneration": cp.GetGeneration() - 1},
				},
			}
		} else {
			cp.Object["status"] = map[string]any{
				"conditions": []any{
					map[string]any{"type": "Ready", "status": "True", "observedGeneration": cp.GetGeneration()},
				},
			}
		}
		return http.StatusOK, cp.Object, true
	}

	pubNodes := []model.Node{
		{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), PublicAddress: netip.MustParseAddr("192.0.2.10")},
	}
	want := model.ACMEConfig{
		Email:  "ops@example.test",
		Server: "https://pebble.example.test:14000/dir",
		CA:     "-----BEGIN CERTIFICATE-----\nTESTCA\n-----END CERTIFICATE-----\n",
	}
	var events []orchestrator.Progress
	if err := b.ReconcileACME(t.Context(), want, pubNodes, func(p orchestrator.Progress) {
		events = append(events, p)
	}); err != nil {
		t.Fatalf("public ReconcileACME: %v", err)
	}
	if !slices.Contains(events, orchestrator.Progress{Step: orchestrator.Applying}) || !slices.Contains(events, orchestrator.Progress{Step: orchestrator.WaitingForReady}) {
		t.Errorf("events missing Applying/WaitingForReady: %+v", events)
	}

	for _, tc := range []struct {
		key        string
		wantName   string
		wantSecret string
	}{
		{issuerKey, partCertificates, "acme-account-default"},
		{addrIssuerKey, partNodeAddresses, "acme-account-node-addresses"},
	} {
		got := s.get(tc.key)
		if got == nil {
			t.Fatalf("ClusterIssuer %s not created", tc.key)
		}
		if got.GetLabels()[nameLabel] != tc.wantName || got.GetLabels()[managedByLabel] != managedByValue {
			t.Errorf("%s labels = %v, want %s=%s and %s=%s", tc.key, got.GetLabels(), nameLabel, tc.wantName, managedByLabel, managedByValue)
		}
		if _, hasSelfSigned, _ := unstructured.NestedFieldNoCopy(got.Object, "spec", "selfSigned"); hasSelfSigned {
			t.Errorf("%s still has spec.selfSigned", tc.key)
		}
		email, _, _ := unstructured.NestedString(got.Object, "spec", "acme", "email")
		server, _, _ := unstructured.NestedString(got.Object, "spec", "acme", "server")
		caB64, _, _ := unstructured.NestedString(got.Object, "spec", "acme", "caBundle")
		secName, _, _ := unstructured.NestedString(got.Object, "spec", "acme", "privateKeySecretRef", "name")
		if email != want.Email || server != want.Server || caB64 != base64.StdEncoding.EncodeToString([]byte(want.CA)) || secName != tc.wantSecret {
			t.Errorf("%s acme = email:%q server:%q ca:%q secret:%q, want %+v / %q", tc.key, email, server, caB64, secName, want, tc.wantSecret)
		}
	}
	addrProfile, _, _ := unstructured.NestedString(s.get(addrIssuerKey).Object, "spec", "acme", "profile")
	if addrProfile != "shortlived" {
		t.Errorf("node-addresses profile = %q, want shortlived", addrProfile)
	}
	if s.get(certKey).GetResourceVersion() != certBeforeRV {
		t.Error("ReconcileACME modified existing Certificate")
	}

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	if st.ACME != want {
		t.Errorf("ClusterState().ACME = %+v, want %+v", st.ACME, want)
	}
	if st.Domain != "prod.example.test" {
		t.Errorf("ClusterState().Domain = %q, want prod.example.test", st.Domain)
	}
	wantLocalStorage := []model.StorageProviderState{{Name: "local", Ready: true, Backends: []model.StorageBackendState{{Name: "local", Ready: true}}}}
	if !reflect.DeepEqual(st.Storage, wantLocalStorage) {
		t.Errorf("ClusterState().Storage = %+v, want %+v", st.Storage, wantLocalStorage)
	}

	if err := b.ReconcileACME(t.Context(), model.ACMEConfig{}, pubNodes, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileACME(reset to default): %v", err)
	}
	st2, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState after reset: %v", err)
	}
	if st2.ACME != (model.ACMEConfig{}) {
		t.Errorf("ClusterState().ACME after reset = %+v, want zero ACMEConfig", st2.ACME)
	}
	if srv, _, _ := unstructured.NestedString(s.get(issuerKey).Object, "spec", "acme", "server"); srv != letsEncrypt {
		t.Errorf("reset ClusterIssuer server = %q, want %q", srv, letsEncrypt)
	}
	if got := b.clusterSnapshot(); got.Email != "" || got.ACMEServer != "" || got.ACMECA != "" {
		t.Errorf("b.clusterSnapshot() = %+v, want cleared ACME fields", got)
	}
}

func TestReconcileACMEDriftOnAddressIssuerAndConcurrentClusterSnapshot(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	s.put(acmeIssuerObject(model.ACMEConfig{Email: "new@example.test"}, defaultIssuerName, ""))
	s.put(acmeIssuerObject(model.ACMEConfig{Email: "old@example.test"}, nodeAddressesName, "shortlived"))
	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState(addr drift): %v", err)
	}
	if st.ACME.Email == "new@example.test" {
		t.Errorf("ClusterState().ACME = %+v, hid drift on %s", st.ACME, nodeAddressesName)
	}

	s.put(acmeIssuerObject(model.ACMEConfig{}, defaultIssuerName, ""))
	s.put(acmeIssuerObject(model.ACMEConfig{Email: "old@example.test"}, nodeAddressesName, "shortlived"))
	stResetDrift, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState(reset drift): %v", err)
	}
	if stResetDrift.ACME == (model.ACMEConfig{}) {
		t.Errorf("ClusterState().ACME = %+v, hid reset drift on %s", stResetDrift.ACME, nodeAddressesName)
	}

	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil || !strings.Contains(key, "clusterissuers") {
			return 0, nil, false
		}
		cp := obj.DeepCopy()
		cp.Object["status"] = map[string]any{
			"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": cp.GetGeneration()}},
		}
		return http.StatusOK, cp.Object, true
	}
	pubNodes := []model.Node{{Name: "node1", ControlPlane: true, PublicAddress: netip.MustParseAddr("192.0.2.10")}}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 15 {
			_ = b.ReconcileACME(t.Context(), model.ACMEConfig{Email: fmt.Sprintf("ops-%d@example.test", i)}, pubNodes, nil)
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			snap := b.clusterSnapshot()
			_ = issuerObject(snap.acmeConfig(), true)
		}
	}()
	wg.Wait()
}

func TestReconcileStorageLocalAndUnsupported(t *testing.T) {
	t.Parallel()
	_, b := newFakeClusterServer(t)

	for _, cfg := range []model.StorageConfig{
		{},
		{Default: "local"},
		{Default: "local", Providers: []model.StorageProvider{{Name: "local"}}},
	} {
		told := false
		if err := b.ReconcileStorage(t.Context(), cfg, func(orchestrator.Progress) { told = true }); err != nil || told {
			t.Errorf("ReconcileStorage(%+v) = %v (told=%t)", cfg, err, told)
		}
	}
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "s3",
		Providers: []model.StorageProvider{{Name: "s3", Credentials: map[string]string{"token": "top-secret-token"}, Backends: []model.StorageBackend{{Name: "s3"}}}},
	}, func(orchestrator.Progress) {}); err == nil || strings.Contains(err.Error(), "top-secret-token") || strings.Contains(err.Error(), "HCLOUD_TOKEN") {
		t.Errorf("ReconcileStorage(unsupported) = %v, want error without secret", err)
	}
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Providers: []model.StorageProvider{{Name: ""}},
	}, nil); err == nil {
		t.Error("ReconcileStorage(empty name) succeeded, want error")
	}
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Providers: []model.StorageProvider{{Name: "local"}, {Name: "local"}},
	}, func(orchestrator.Progress) {}); err == nil {
		t.Error("ReconcileStorage(duplicate local) succeeded, want error")
	}
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{Default: "unknown"}, func(orchestrator.Progress) {}); err == nil {
		t.Error("ReconcileStorage(unknown default) succeeded, want error")
	}
	ended, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("storage stop")
	cancel(cause)
	if err := b.ReconcileStorage(ended, model.StorageConfig{Default: "local"}, nil); !errors.Is(err, cause) {
		t.Errorf("ReconcileStorage(ended) = %v, want %v", err, cause)
	}
}

func TestClusterStateEdgeCases(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState(empty): %v", err)
	}
	wantLocal := []model.StorageProviderState{{Name: "local", Ready: true, Backends: []model.StorageBackendState{{Name: "local", Ready: true}}}}
	if st.Features.MetricsServer || st.ACME != (model.ACMEConfig{}) || st.Domain != "" || !reflect.DeepEqual(st.Storage, wantLocal) {
		t.Fatalf("ClusterState(empty) = %+v", st)
	}

	ended, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("state stop")
	cancel(cause)
	if _, err := b.ClusterState(ended); !errors.Is(err, cause) {
		t.Errorf("ClusterState(ended) = %v, want %v", err, cause)
	}

	dep := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": metricsServerName, "namespace": metricsServerNamespace, "generation": int64(2), "labels": featureLabels(partMetricsServer, metricsServerName)},
		"status":     map[string]any{"observedGeneration": int64(2), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1)},
	}}
	s.put(dep)
	st, err = b.ClusterState(t.Context())
	if err != nil || st.Features.MetricsServer {
		t.Errorf("ClusterState(dep only) = %+v, %v; want MetricsServer=false", st, err)
	}

	apiSvc := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiregistration.k8s.io/v1",
		"kind":       "APIService",
		"metadata":   map[string]any{"name": metricsAPIServiceName, "labels": featureLabels(partMetricsServer, metricsServerName)},
		"status":     map[string]any{"conditions": []any{map[string]any{"type": "Available", "status": "False"}}},
	}}
	s.put(apiSvc)
	st, err = b.ClusterState(t.Context())
	if err != nil || st.Features.MetricsServer {
		t.Errorf("ClusterState(APIService Available=False) = %+v, %v; want MetricsServer=false", st, err)
	}

	now := metav1.Now()
	depTerm := dep.DeepCopy()
	depTerm.SetDeletionTimestamp(&now)
	s.put(depTerm)
	apiSvcReady := apiSvc.DeepCopy()
	apiSvcReady.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Available", "status": "True"}}}
	s.put(apiSvcReady)
	st, err = b.ClusterState(t.Context())
	if err != nil || st.Features.MetricsServer {
		t.Errorf("ClusterState(terminating Deployment) = %+v, %v; want MetricsServer=false", st, err)
	}

	s.put(dep)
	apiSvcTerm := apiSvcReady.DeepCopy()
	apiSvcTerm.SetDeletionTimestamp(&now)
	s.put(apiSvcTerm)
	st, err = b.ClusterState(t.Context())
	if err != nil || st.Features.MetricsServer {
		t.Errorf("ClusterState(terminating APIService) = %+v, %v; want MetricsServer=false", st, err)
	}

	s.put(apiSvcReady)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata":   map[string]any{"name": defaultIssuerName},
		"spec":       map[string]any{"selfSigned": map[string]any{}},
	}})
	certNoPrefix := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "Certificate",
		"metadata":   map[string]any{"name": consoleHostName, "namespace": systemNamespace},
		"spec":       map[string]any{"dnsNames": []any{"panel.example.test"}},
	}}
	s.put(certNoPrefix)
	st, err = b.ClusterState(t.Context())
	if err != nil || !st.Features.MetricsServer || st.ACME != (model.ACMEConfig{}) || st.Domain != "panel.example.test" {
		t.Errorf("ClusterState(selfSigned + non-console host) = %+v, %v", st, err)
	}

	certTerm := certNoPrefix.DeepCopy()
	certTerm.SetDeletionTimestamp(&now)
	s.put(certTerm)
	st, err = b.ClusterState(t.Context())
	if err != nil || st.Domain != "" {
		t.Errorf("ClusterState(terminating cert) = %+v, %v; want empty domain", st, err)
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata":   map[string]any{"name": defaultIssuerName},
		"spec":       map[string]any{"acme": map[string]any{"server": letsEncrypt, "caBundle": "!!!not-base64!!!"}},
	}})
	if _, err := b.ClusterState(t.Context()); err == nil || !strings.Contains(err.Error(), "CA bundle") {
		t.Errorf("ClusterState(malformed caBundle) = %v, want CA bundle decode error", err)
	}

	noHost := Through(nil, Cluster{Version: DefaultVersion})
	if _, err := noHost.ClusterState(t.Context()); !errors.Is(err, errNoControlPlane) {
		t.Errorf("ClusterState(nil host) = %v, want errNoControlPlane", err)
	}
}

func TestReconcileFeaturesPruningProgressDeadlinePartialRecoveryAndRecreate(t *testing.T) {
	t.Parallel()

	t.Run("enable prunes owned obsolete object, preserves unowned object, and fails fast on ProgressDeadlineExceeded", func(t *testing.T) {
		s, b := newFakeClusterServer(t)
		ownedObsolete := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "obsolete-ms-cm",
				"namespace": metricsServerNamespace,
				"labels":    map[string]any{managedByLabel: managedByValue, featureLabel: metricsServerName},
			},
		}}
		foreignCM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata":   map[string]any{"name": "foreign-cm", "namespace": metricsServerNamespace},
		}}
		s.put(ownedObsolete)
		s.put(foreignCM)
		s.put(metricsServerRecordObject([]objectEntry{
			objectEntryOf(ownedObsolete),
			objectEntryOf(foreignCM),
			{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: "", name: "bad-empty-ns"},
		}))

		depKey := fakeObjKey("apps", "deployments", metricsServerNamespace, metricsServerName)
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key == depKey && obj != nil {
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"conditions": []any{
						map[string]any{"type": "Progressing", "status": "False", "reason": "ProgressDeadlineExceeded"},
					},
				}
				return http.StatusOK, cp.Object, true
			}
			return 0, nil, false
		}
		err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), nil)
		if err == nil || !strings.Contains(err.Error(), "progress deadline") {
			t.Fatalf("ReconcileFeatures(ProgressDeadlineExceeded) = %v, want progress deadline error", err)
		}
		if s.get(objectPathKey(ownedObsolete)) != nil {
			t.Error("owned obsolete recorded object was not pruned on enable")
		}
		if s.get(objectPathKey(foreignCM)) == nil {
			t.Error("unowned ConfigMap was wrongly deleted during prune")
		}
	})

	t.Run("disable recovers cleanly when APIService is already gone", func(t *testing.T) {
		s, b := newFakeClusterServer(t)
		objs := metricsServerObjects(testMetricsServerVersion)
		for _, o := range objs[:len(objs)-1] {
			s.put(o)
		}
		s.put(metricsServerRecordObject([]objectEntry{objectEntryOf(objs[0])}))
		if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
			t.Fatalf("ReconcileFeatures(partial disable): %v", err)
		}
		for _, o := range objs[:len(objs)-1] {
			if s.get(objectPathKey(o)) != nil {
				t.Errorf("%s still present after partial disable recovery", objectPathKey(o))
			}
		}
		if s.get(fakeObjKey("", "configmaps", systemNamespace, metricsServerStateName)) != nil {
			t.Error("record ConfigMap still present after disable")
		}
	})

	t.Run("disable aborts without deleting Deployment if APIService is recreated with new UID", func(t *testing.T) {
		s, b := newFakeClusterServer(t)
		for _, o := range metricsServerObjects(testMetricsServerVersion) {
			s.put(o)
		}
		apiKey := fakeObjKey("apiregistration.k8s.io", "apiservices", "", metricsAPIServiceName)
		depKey := fakeObjKey("apps", "deployments", metricsServerNamespace, metricsServerName)
		s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key == apiKey && obj != nil {
				s.deleteOrder = append(s.deleteOrder, key)
				recreated := obj.DeepCopy()
				recreated.SetUID("uid-brand-new")
				s.objs[apiKey] = recreated
				return http.StatusOK, metav1.Status{Status: metav1.StatusSuccess}, true
			}
			return 0, nil, false
		}
		err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil)
		if err == nil || !strings.Contains(err.Error(), "recreated") {
			t.Fatalf("ReconcileFeatures(APIService recreated) = %v, want recreated error", err)
		}
		if s.get(depKey) == nil {
			t.Error("Deployment was deleted after APIService was recreated with a new UID")
		}
	})

	t.Run("ended context on ReconcileFeatures and ReconcileACME tells nothing", func(t *testing.T) {
		_, b := newFakeClusterServer(t)
		ended, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("canceled upfront")
		cancel(cause)
		told := false
		if err := b.ReconcileFeatures(ended, testMetricsFeatures(true), func(orchestrator.Progress) { told = true }); !errors.Is(err, cause) || told {
			t.Errorf("ReconcileFeatures(ended) = %v (told=%t), want %v without telling", err, told, cause)
		}
		if err := b.ReconcileACME(ended, model.ACMEConfig{Email: "ops@example.test"}, []model.Node{{Name: "cp", PublicAddress: netip.MustParseAddr("192.0.2.10")}}, func(orchestrator.Progress) { told = true }); !errors.Is(err, cause) || told {
			t.Errorf("ReconcileACME(ended) = %v (told=%t), want %v without telling", err, told, cause)
		}
	})

	t.Run("ReconcileACME refuses terminating ClusterIssuer, ignores terminating Ready, and fails waited items on cancel", func(t *testing.T) {
		s, b := newFakeClusterServer(t)
		now := metav1.Now()
		term := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "ClusterIssuer",
			"metadata":   map[string]any{"name": defaultIssuerName},
			"status":     map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
		}}
		term.SetDeletionTimestamp(&now)
		if clusterIssuerReady(term) {
			t.Fatal("clusterIssuerReady returned true for terminating ClusterIssuer")
		}
		s.put(term)
		pubNodes := []model.Node{{Name: "cp", ControlPlane: true, PublicAddress: netip.MustParseAddr("192.0.2.10")}}
		if err := b.ReconcileACME(t.Context(), model.ACMEConfig{Email: "ops@example.test"}, pubNodes, nil); err == nil || !strings.Contains(err.Error(), "is being deleted") {
			t.Fatalf("ReconcileACME(terminating issuer) = %v, want is being deleted error", err)
		}

		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "ClusterIssuer",
			"metadata":   map[string]any{"name": defaultIssuerName},
		}})
		cause := errors.New("acme wait canceled")
		cctx, cancel := context.WithCancelCause(t.Context())
		var events []orchestrator.Progress
		err := b.ReconcileACME(cctx, model.ACMEConfig{Email: "ops@example.test"}, pubNodes, func(p orchestrator.Progress) {
			events = append(events, p)
			if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) {
			t.Fatalf("ReconcileACME(cancel mid-wait) = %v, want %v", err, cause)
		}
		if !slices.ContainsFunc(events, func(p orchestrator.Progress) bool { return p.Item != "" && p.Outcome == orchestrator.Failed }) {
			t.Errorf("events missing Failed item on cancel: %+v", events)
		}
	})

	t.Run("first-poll deadline timeout names waiting targets instead of empty suffix", func(t *testing.T) {
		s, b := newFakeClusterServer(t)
		depKey := fakeObjKey("apps", "deployments", metricsServerNamespace, metricsServerName)
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key == depKey && obj != nil {
				time.Sleep(30 * time.Millisecond)
			}
			return 0, nil, false
		}
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		err := b.ReconcileFeatures(ctx, testMetricsFeatures(true), nil)
		if err == nil || strings.HasSuffix(err.Error(), "still waiting for ") {
			t.Errorf("first-poll timeout error = %v, want non-empty waiting target", err)
		}
	})
}

func TestReconcileFeaturesCrashPointsRecoverCleanly(t *testing.T) {
	t.Parallel()
	depKey := fakeObjKey("apps", "deployments", metricsServerNamespace, metricsServerName)
	apiKey := fakeObjKey("apiregistration.k8s.io", "apiservices", "", metricsAPIServiceName)
	readyOnGet := func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case depKey:
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return http.StatusOK, cp.Object, true
		case apiKey:
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"conditions": []any{map[string]any{"type": "Available", "status": "True"}},
			}
			return http.StatusOK, cp.Object, true
		}
		return 0, nil, false
	}

	wantEnableApplies := len(metricsServerObjects("v0.8.0")) + 2
	for failAt := 1; failAt <= wantEnableApplies; failAt++ {
		s, b := newFakeClusterServer(t)
		s.onGet = readyOnGet
		applies := 0
		s.onApply = func(s *fakeClusterServer, key string, body []byte) (int, any, bool) {
			applies++
			if applies == failAt {
				return http.StatusInternalServerError, apierrors.NewInternalError(errors.New("crash point")).Status(), true
			}
			return 0, nil, false
		}
		if err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), nil); err == nil {
			t.Fatalf("enable crash point %d unexpectedly succeeded", failAt)
		}
		s.mu.Lock()
		s.onApply = nil
		s.mu.Unlock()
		if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
			t.Fatalf("disable after enable crash point %d: %v", failAt, err)
		}
		if left := s.keys(); len(left) != 0 {
			t.Fatalf("enable crash point %d left objects after disable: %v", failAt, left)
		}
	}

	wantDisableDeletes := len(metricsServerObjects("v0.8.0")) + 1
	for failAt := 1; failAt <= wantDisableDeletes; failAt++ {
		s, b := newFakeClusterServer(t)
		s.onGet = readyOnGet
		if err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), nil); err != nil {
			t.Fatalf("seed enable for disable crash point %d: %v", failAt, err)
		}
		deletes := 0
		s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			deletes++
			if deletes == failAt {
				return http.StatusInternalServerError, apierrors.NewInternalError(errors.New("delete crash point")).Status(), true
			}
			return 0, nil, false
		}
		if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err == nil {
			t.Fatalf("disable crash point %d unexpectedly succeeded", failAt)
		}
		s.mu.Lock()
		s.onDelete = nil
		s.mu.Unlock()
		if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
			t.Fatalf("retry disable after crash point %d: %v", failAt, err)
		}
		if left := s.keys(); len(left) != 0 {
			t.Fatalf("disable crash point %d left objects after retry: %v", failAt, left)
		}
	}
}

func TestReconcileFeaturesCleanupStateMachine(t *testing.T) {
	t.Parallel()
	seed := uint64(20261215)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	t.Logf("state-machine seed=%d", seed)

	s, b := newFakeClusterServer(t)
	depKey := fakeObjKey("apps", "deployments", metricsServerNamespace, metricsServerName)
	apiKey := fakeObjKey("apiregistration.k8s.io", "apiservices", "", metricsAPIServiceName)
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case depKey:
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return http.StatusOK, cp.Object, true
		case apiKey:
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"conditions": []any{map[string]any{"type": "Available", "status": "True"}},
			}
			return http.StatusOK, cp.Object, true
		}
		return 0, nil, false
	}

	modelEnabled := false
	for step := range 40 {
		switch rng.IntN(4) {
		case 0:
			if err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), nil); err != nil {
				t.Fatalf("step %d enable: %v", step, err)
			}
			modelEnabled = true
		case 1:
			beforeDeletes := len(s.deletes())
			if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
				t.Fatalf("step %d disable: %v", step, err)
			}
			afterDeletes := s.deletes()[beforeDeletes:]
			if modelEnabled && (len(afterDeletes) == 0 || afterDeletes[0] != apiKey) {
				t.Fatalf("step %d disable deleted %v, want APIService %q first", step, afterDeletes, apiKey)
			}
			if left := s.keys(); len(left) != 0 {
				t.Fatalf("step %d disable left objects: %v", step, left)
			}
			modelEnabled = false
		case 2:
			s.mu.Lock()
			s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
				if key == apiKey && obj != nil {
					s.deleteOrder = append(s.deleteOrder, key)
					recreated := obj.DeepCopy()
					recreated.SetUID(types.UID(fmt.Sprintf("recreated-%d", step)))
					s.objs[apiKey] = recreated
					return http.StatusOK, metav1.Status{Status: metav1.StatusSuccess}, true
				}
				return 0, nil, false
			}
			s.mu.Unlock()
			err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil)
			s.mu.Lock()
			s.onDelete = nil
			s.mu.Unlock()
			if modelEnabled && err == nil {
				t.Fatalf("step %d disable with recreated APIService succeeded", step)
			}
			if modelEnabled && s.get(depKey) == nil {
				t.Fatalf("step %d disable deleted Deployment despite recreated APIService", step)
			}
		case 3:
			st, err := b.ClusterState(t.Context())
			if err != nil {
				t.Fatalf("step %d ClusterState: %v", step, err)
			}
			if st.Features.MetricsServer != modelEnabled {
				t.Fatalf("step %d ClusterState().Features.MetricsServer = %t, want %t", step, st.Features.MetricsServer, modelEnabled)
			}
		}
	}
}

func FuzzClusterRecordEntryRoundTrip(f *testing.F) {
	f.Add("Deployment.apps", "kube-system", "metrics-server")
	f.Add("APIService.apiregistration.k8s.io", "", "v1beta1.metrics.k8s.io")
	f.Add("ClusterRole.rbac.authorization.k8s.io", "", "system:metrics-server")
	f.Add("", "", "")
	f.Add("ConfigMap", "..", "name")
	f.Add("ConfigMap", "kube-system", "../evil")
	f.Fuzz(func(t *testing.T, gkStr, ns, name string) {
		line := gkStr + "/" + ns + "/" + name
		parsed, ok := parseClusterEntry(line)
		if !ok {
			return
		}
		if parsed.name == "" || strings.Contains(parsed.name, "/") || strings.Contains(parsed.namespace, "/") {
			t.Fatalf("invalid parsed entry %+v from %q", parsed, line)
		}
		if parsed.name == "." || parsed.name == ".." || parsed.namespace == "." || parsed.namespace == ".." {
			t.Fatalf("path traversal entry %+v from %q", parsed, line)
		}
		again, ok2 := parseClusterEntry(parsed.String())
		if !ok2 || !parsed.equal(again) {
			t.Fatalf("round-trip mismatch: %+v -> %q -> %+v (%t)", parsed, parsed.String(), again, ok2)
		}
		u := unionEntries([]objectEntry{parsed}, []objectEntry{parsed})
		if len(u) != 1 || !hasEntry(u, parsed) {
			t.Fatalf("unionEntries dedup failed: %+v", u)
		}
	})
}

func TestDisableMetricsServerOwnershipGuard(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	unownedAPISvc := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiregistration.k8s.io/v1",
		"kind":       "APIService",
		"metadata":   map[string]any{"name": metricsAPIServiceName, "labels": map[string]any{featureLabel: metricsServerName}},
		"status":     map[string]any{"conditions": []any{map[string]any{"type": "Available", "status": "True"}}},
	}}
	missingManagedByDep := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":       metricsServerName,
			"namespace":  metricsServerNamespace,
			"generation": int64(1),
			"labels":     map[string]any{featureLabel: metricsServerName},
		},
		"status": map[string]any{"observedGeneration": int64(1), "availableReplicas": int64(1)},
	}}
	wrongFeatureSvc := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata": map[string]any{
			"name":      metricsServerName,
			"namespace": metricsServerNamespace,
			"labels":    map[string]any{managedByLabel: managedByValue, featureLabel: "other-feature"},
		},
	}}
	extraUnowned := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "extra-unowned",
			"namespace": metricsServerNamespace,
			"labels":    map[string]any{featureLabel: metricsServerName},
		},
	}}
	unownedRecord := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      metricsServerStateName,
			"namespace": systemNamespace,
			"labels":    map[string]any{featureLabel: metricsServerName},
		},
		"data": map[string]any{"objects": "ConfigMap/kube-system/extra-unowned"},
	}}
	for _, o := range []*unstructured.Unstructured{unownedAPISvc, missingManagedByDep, wrongFeatureSvc, extraUnowned, unownedRecord} {
		s.put(o)
	}

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState(foreign metrics-server): %v", err)
	}
	if st.Features.MetricsServer {
		t.Error("ClusterState reported foreign metrics-server as managed")
	}

	var noopEvents []orchestrator.Progress
	if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, func(p orchestrator.Progress) {
		noopEvents = append(noopEvents, p)
	}); err != nil {
		t.Fatalf("ReconcileFeatures(disable pure-unowned): %v", err)
	}
	if len(noopEvents) != 0 || len(s.deletes()) != 0 {
		t.Errorf("pure-unowned disable emitted %v or deletes %v, want no-op", noopEvents, s.deletes())
	}

	if err := b.ReconcileFeatures(t.Context(), testMetricsFeatures(true), nil); err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
		t.Fatalf("enable over foreign metrics-server = %v, want not managed by moostack refusal", err)
	}

	ownedSA := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ServiceAccount",
		"metadata": map[string]any{
			"name":      metricsServerName,
			"namespace": metricsServerNamespace,
			"labels":    featureLabels(partMetricsServer, metricsServerName),
		},
	}}
	s.put(ownedSA)

	if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
		t.Fatalf("ReconcileFeatures(disable with unowned/mislabeled objects): %v", err)
	}

	if s.get(objectPathKey(ownedSA)) != nil {
		t.Error("owned ServiceAccount/metrics-server was not deleted")
	}
	for name, obj := range map[string]*unstructured.Unstructured{
		"unowned APIService":                  unownedAPISvc,
		"Deployment missing managed-by label": missingManagedByDep,
		"Service with wrong feature label":    wrongFeatureSvc,
		"extra unowned ConfigMap":             extraUnowned,
		"unowned state ConfigMap":             unownedRecord,
	} {
		if s.get(objectPathKey(obj)) == nil {
			t.Errorf("disableMetricsServer deleted %s", name)
		}
	}

	ownedRecordWithExtra := metricsServerRecordObject([]objectEntry{{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: metricsServerNamespace, name: "extra-unowned"}})
	s.put(ownedRecordWithExtra)
	if err := b.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
		t.Fatalf("disable with owned record pointing at partial-label extra: %v", err)
	}
	if s.get(objectPathKey(extraUnowned)) == nil {
		t.Error("disableMetricsServer deleted recorded object missing managed-by label")
	}
	if s.get(objectPathKey(ownedRecordWithExtra)) != nil {
		t.Error("disableMetricsServer did not delete owned state ConfigMap")
	}

	t.Run("preflight refuses late foreign APIService with no state ConfigMap before creating any object", func(t *testing.T) {
		t.Parallel()
		s2, b2 := newFakeClusterServer(t)
		s2.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apiregistration.k8s.io/v1",
			"kind":       "APIService",
			"metadata":   map[string]any{"name": metricsAPIServiceName},
		}})
		if err := b2.ReconcileFeatures(t.Context(), testMetricsFeatures(true), nil); err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("enable over foreign APIService = %v, want not managed by moostack refusal", err)
		}
		if s2.get(fakeObjKey("", "configmaps", systemNamespace, metricsServerStateName)) != nil {
			t.Error("enableMetricsServer wrote cluster-metrics-server-state despite late foreign APIService")
		}
		if s2.get(fakeObjKey("", "serviceaccounts", metricsServerNamespace, metricsServerName)) != nil {
			t.Error("enableMetricsServer created ServiceAccount despite late foreign APIService")
		}
	})
}

func TestReadMetricsServerDriftEmptyContainersAndLongOCITag(t *testing.T) {
	t.Parallel()
	makeState := func(ver, image string, dropContainers bool) (bool, string) {
		t.Helper()
		s, b := newFakeClusterServer(t)
		objs := metricsServerObjects(ver)
		for _, o := range objs {
			if o.GetKind() == "Deployment" {
				if dropContainers {
					_ = unstructured.SetNestedSlice(o.Object, nil, "spec", "template", "spec", "containers")
				} else if image != "" {
					containers, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
					containers[0].(map[string]any)["image"] = image
					_ = unstructured.SetNestedSlice(o.Object, containers, "spec", "template", "spec", "containers")
				}
				o.SetGeneration(1)
				o.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
			}
			if o.GetKind() == "APIService" {
				o.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Available", "status": "True"}}}
			}
			s.put(o)
		}
		st, err := b.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		return st.Features.MetricsServer, st.Features.MetricsServerVersion
	}

	for _, tag := range []string{"v0.9.0", "v0.9.0_", "v0.9.0-", "v0.9.0-" + strings.Repeat("a", 65)} {
		ready, got := makeState(tag, "", false)
		if !ready || got != tag {
			t.Errorf("valid OCI tag %q: ready=%t got=%q, want true %q", tag, ready, got, tag)
		}
	}
	if ready, got := makeState("v0.9.0", "registry.k8s.io/metrics-server/metrics-server:v0.8.0", false); !ready || got != "" {
		t.Errorf("drifted image: ready=%t got=%q, want true empty", ready, got)
	}
	if ready, got := makeState("v0.9.0", "", true); !ready || got != "" {
		t.Errorf("zero containers: ready=%t got=%q, want true empty", ready, got)
	}
}

func TestReconcileACMEPreApplyRacesAndStateMachine(t *testing.T) {
	t.Parallel()

	pubNodes := []model.Node{{Name: "cp", PublicAddress: netip.MustParseAddr("198.51.100.1")}}

	t.Run("state-machine transitions across selfSigned, custom CA+email, email-only, and default reset", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.onGet = func(_ *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if strings.HasPrefix(key, "cert-manager.io/clusterissuers//") && obj != nil {
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{
					"conditions": []any{
						map[string]any{"type": "Ready", "status": "True", "observedGeneration": cp.GetGeneration()},
					},
				}
				return http.StatusOK, cp.Object, true
			}
			return 0, nil, false
		}
		for _, name := range []string{defaultIssuerName, nodeAddressesName} {
			s.put(&unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "cert-manager.io/v1",
				"kind":       "ClusterIssuer",
				"metadata":   map[string]any{"name": name, "labels": issuerLabels(name)},
				"spec":       map[string]any{"selfSigned": map[string]any{}},
			}})
		}

		steps := []model.ACMEConfig{
			{Email: "ops@example.com", Server: "https://acme.test/dir", CA: "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----"},
			{Email: "ops@example.com", Server: "https://acme.test/dir"},
			{Server: "https://acme.test/dir", CA: "-----BEGIN CERTIFICATE-----\nBBB\n-----END CERTIFICATE-----"},
			{},
			{Email: "alt@example.com"},
			{},
		}
		for i, want := range steps {
			if err := b.ReconcileACME(t.Context(), want, pubNodes, nil); err != nil {
				t.Fatalf("step %d ReconcileACME(%+v): %v", i, want, err)
			}
			st, err := b.ClusterState(t.Context())
			if err != nil {
				t.Fatalf("step %d ClusterState: %v", i, err)
			}
			if st.ACME != want {
				t.Fatalf("step %d ClusterState.ACME = %+v, want %+v", i, st.ACME, want)
			}
			for _, name := range []string{defaultIssuerName, nodeAddressesName} {
				iss := s.get(fakeObjKey("cert-manager.io", "clusterissuers", "", name))
				if _, hasSelf, _ := unstructured.NestedFieldNoCopy(iss.Object, "spec", "selfSigned"); hasSelf {
					t.Fatalf("step %d %s retained spec.selfSigned", i, name)
				}
			}
		}
	})

	t.Run("replaceClusterIssuerSpecIfNeeded refuses UID change without mutating replacement", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "ClusterIssuer",
			"metadata":   map[string]any{"name": defaultIssuerName, "uid": "uid-orig", "resourceVersion": "1", "labels": issuerLabels(defaultIssuerName)},
			"spec":       map[string]any{"selfSigned": map[string]any{}},
		}})
		replaced := false
		s.onPatch = func(s *fakeClusterServer, key, ct string, _ []byte) (int, any, bool) {
			if !replaced && key == fakeObjKey("cert-manager.io", "clusterissuers", "", defaultIssuerName) && ct == string(types.JSONPatchType) {
				replaced = true
				s.objs[key] = &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "cert-manager.io/v1",
					"kind":       "ClusterIssuer",
					"metadata":   map[string]any{"name": defaultIssuerName, "uid": "uid-new", "resourceVersion": "1", "labels": issuerLabels(defaultIssuerName)},
					"spec":       map[string]any{"selfSigned": map[string]any{}},
				}}
			}
			return 0, nil, false
		}
		err := b.ReconcileACME(t.Context(), model.ACMEConfig{Email: "ops@example.com"}, pubNodes, nil)
		if err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("ReconcileACME(UID replaced before preApply) = %v, want Invalid", err)
		}
		got := s.get(fakeObjKey("cert-manager.io", "clusterissuers", "", defaultIssuerName))
		if got.GetUID() != "uid-new" {
			t.Fatalf("uid = %q, want uid-new", got.GetUID())
		}
		if _, hasSelf, _ := unstructured.NestedFieldNoCopy(got.Object, "spec", "selfSigned"); !hasSelf {
			t.Error("replacement ClusterIssuer was wrongly mutated")
		}
	})
}
