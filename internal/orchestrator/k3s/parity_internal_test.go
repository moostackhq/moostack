package k3s

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestReconcileStorageInClusterVerifiesCredentialsAndPreservesExistingOnFailure(t *testing.T) {
	t.Parallel()
	const (
		goodTok = "hc_incluster_good_token_1111"
		badTok  = "hc_incluster_bad_token_9999"
	)
	var probes atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/locations" {
			http.NotFound(w, r)
			return
		}
		probes.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+goodTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"locations":[]}`))
	}))
	t.Cleanup(srv.Close)
	caPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))

	s, b := newFakeClusterServer(t)
	if b.host != nil {
		t.Fatal("expected zero-SSH backend (b.host == nil)")
	}
	makeHCloudCSIReadyHook(s)

	goodCfg := model.StorageConfig{
		Default: "hetzner",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			testHetznerProvider("ext4", srv.URL+"/v1", caPEM, goodTok, testHCloudCSIVersion),
		},
	}
	if err := b.ReconcileStorage(t.Context(), goodCfg, nil); err != nil {
		t.Fatalf("ReconcileStorage(good token, host=nil): %v", err)
	}
	if probes.Load() != 1 {
		t.Fatalf("expected 1 direct HTTPS probe with host=nil, got %d", probes.Load())
	}

	badCfg := model.StorageConfig{
		Default: "hetzner",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			testHetznerProvider("ext4", srv.URL+"/v1", caPEM, badTok, testHCloudCSIVersion),
		},
	}
	err := b.ReconcileStorage(t.Context(), badCfg, nil)
	if err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("ReconcileStorage(bad token, host=nil) = %v, want HTTP 401 rejection", err)
	}
	if strings.Contains(err.Error(), badTok) {
		t.Errorf("error leaked bad token: %v", err)
	}
	sec := s.get(fakeObjKey("", "secrets", csiNamespace, hcloudSecretName))
	if sec == nil {
		t.Fatal("Secret/hcloud-csi-token vanished after failed rotation")
	}
	tokB64, _, _ := unstructured.NestedString(sec.Object, "data", "token")
	rawTok, decErr := base64.StdEncoding.DecodeString(tokB64)
	if decErr != nil || string(rawTok) != goodTok {
		t.Fatalf("Secret/hcloud-csi-token was overwritten: got %q (err=%v), want %q", rawTok, decErr, goodTok)
	}

	t.Run("rejects TLS 1.1", func(t *testing.T) {
		t.Parallel()
		tls11 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		tls11.TLS = &tls.Config{MaxVersion: tls.VersionTLS11}
		tls11.StartTLS()
		t.Cleanup(tls11.Close)
		tls11CA := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tls11.Certificate().Raw}))
		client, cleanup, err := newStorageProbeClient(nil, "127.0.0.1", tls11CA)
		if err != nil {
			t.Fatalf("newStorageProbeClient(nil): %v", err)
		}
		defer cleanup()
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, tls11.URL, nil)
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
			t.Fatal("newStorageProbeClient(nil) unexpectedly accepted TLS 1.1")
		}
	})

	t.Run("refuses 302 redirect", func(t *testing.T) {
		t.Parallel()
		var targetHits atomic.Int32
		target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(target.Close)
		redir := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL, http.StatusFound)
		}))
		t.Cleanup(redir.Close)
		ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: redir.Certificate().Raw}))
		client, cleanup, err := newStorageProbeClient(nil, "127.0.0.1", ca)
		if err != nil {
			t.Fatalf("newStorageProbeClient: %v", err)
		}
		defer cleanup()
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, redir.URL, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("client.Do(redirect): %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusFound {
			t.Fatalf("status = %d, want 302 (no redirect follow)", resp.StatusCode)
		}
		if targetHits.Load() != 0 {
			t.Errorf("redirect target was contacted %d times", targetHits.Load())
		}
	})

	t.Run("rejects wrong ServerName and invalid CA PEM", func(t *testing.T) {
		t.Parallel()
		if _, _, err := newStorageProbeClient(nil, "127.0.0.1", "not-a-pem"); err == nil {
			t.Fatal("expected invalid CA PEM error")
		}
		client, cleanup, err := newStorageProbeClient(nil, "wrong.example.test", caPEM)
		if err != nil {
			t.Fatalf("newStorageProbeClient: %v", err)
		}
		defer cleanup()
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/locations", nil)
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
			t.Fatal("expected TLS ServerName mismatch error")
		}
	})

	t.Run("redacts token on direct network error and honors canceled context", func(t *testing.T) {
		t.Parallel()
		const secret = "hc_direct_net_err_secret_42"
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		closedAddr := ln.Addr().String()
		_ = ln.Close()

		prov := testHetznerProvider("ext4", "https://"+closedAddr+"/v1", caPEM, secret, testHCloudCSIVersion)
		_, b2 := newFakeClusterServer(t)
		err = b2.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "hetzner",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				prov,
			},
		}, nil)
		if err == nil {
			t.Fatal("expected dial error against closed port")
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("direct dial error leaked secret: %v", err)
		}

		cctx, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("probe canceled")
		cancel(cause)
		err = (hetznerStorageDriver{}).VerifyCredentials(cctx, nil, prov)
		if err == nil || !strings.Contains(err.Error(), cause.Error()) {
			t.Errorf("VerifyCredentials(canceled) = %v, want %q", err, cause.Error())
		}
		err = b2.ReconcileStorage(cctx, model.StorageConfig{
			Default: "hetzner",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				prov,
			},
		}, nil)
		if !errors.Is(err, cause) {
			t.Errorf("ReconcileStorage(canceled) = %v, want %v", err, cause)
		}
	})
}

func TestNewStorageProbeClientDirectIgnoresAmbientProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(proxySrv.Close)
	t.Setenv("HTTPS_PROXY", proxySrv.URL)
	t.Setenv("https_proxy", proxySrv.URL)

	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: target.Certificate().Raw}))

	client, cleanup, err := newStorageProbeClient(nil, "127.0.0.1", ca)
	if err != nil {
		t.Fatalf("newStorageProbeClient: %v", err)
	}
	defer cleanup()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, target.URL, nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("direct probe failed: %v", err)
	}
	resp.Body.Close()
	if proxyHits.Load() != 0 {
		t.Errorf("ambient HTTPS_PROXY was contacted %d times", proxyHits.Load())
	}
}

func TestDeployInClusterTraefikStrictPrefixStates(t *testing.T) {
	t.Parallel()
	const flag = "--providers.kubernetesingress.strictprefixmatching=true"

	makeTraefikDS := func(gen, obsGen, desired, updated, avail int64, args ...string) appsv1.DaemonSet {
		return appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: traefikName, Namespace: kubeSystemNamespace, Generation: gen},
			Spec: appsv1.DaemonSetSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "traefik", Args: args}},
					},
				},
			},
			Status: appsv1.DaemonSetStatus{
				ObservedGeneration:     obsGen,
				DesiredNumberScheduled: int32(desired),
				UpdatedNumberScheduled: int32(updated),
				NumberAvailable:        int32(avail),
			},
		}
	}
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	sampleApp := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}},
	}
	readyClusterServices := func(w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeJSON(w, 200, corev1.NamespaceList{})
			return true
		case "/apis/networking.k8s.io/v1/ingresses":
			writeJSON(w, 200, map[string]any{"apiVersion": "networking.k8s.io/v1", "kind": "IngressList", "items": []any{}})
			return true
		case "/apis/cert-manager.io/v1/clusterissuers/" + defaultIssuerName:
			writeJSON(w, 200, map[string]any{
				"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer",
				"metadata": map[string]any{"name": defaultIssuerName},
				"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
			})
			return true
		case "/apis/apps/v1/namespaces/cert-manager/deployments/cert-manager-webhook":
			writeJSON(w, 200, appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: certManagerWebhookName, Namespace: certManagerNamespace},
				Status:     appsv1.DeploymentStatus{AvailableReplicas: 1},
			})
			return true
		case "/api/v1/namespaces/kube-system/pods":
			writeJSON(w, 200, corev1.PodList{Items: []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "svclb-traefik", Namespace: kubeSystemNamespace}}}})
			return true
		}
		return false
	}

	t.Run("missing flag fails closed immediately with host=nil", func(t *testing.T) {
		t.Parallel()
		appliedAnything := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{})
			case "/apis/networking.k8s.io/v1/ingresses":
				writeJSON(w, 200, map[string]any{"apiVersion": "networking.k8s.io/v1", "kind": "IngressList", "items": []any{}})
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik":
				writeJSON(w, 200, makeTraefikDS(1, 1, 1, 1, 1, "--other"))
			default:
				if r.Method != http.MethodGet {
					appliedAnything = true
				}
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		routedApp := sampleApp
		routedApp.Routes = []model.Route{{Name: "web", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		err = b.Deploy(t.Context(), routedApp, nil)
		if err == nil || !strings.Contains(err.Error(), "strictPrefixMatching") || !strings.Contains(err.Error(), "mooctl") || !strings.Contains(err.Error(), "SSH") {
			t.Fatalf("Deploy(missing flag, host=nil) = %v, want actionable strictPrefixMatching mooctl SSH error", err)
		}
		if appliedAnything {
			t.Error("Deploy attempted mutation after strictPrefixMatching failure")
		}
	})

	t.Run("rolling out with flag waits cleanly with host=nil", func(t *testing.T) {
		t.Parallel()
		var dsCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if readyClusterServices(w, r) {
				return
			}
			switch r.URL.Path {
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik":
				if dsCalls.Add(1) <= 3 {
					writeJSON(w, 200, makeTraefikDS(2, 2, 2, 1, 1, flag))
					return
				}
				writeJSON(w, 200, makeTraefikDS(2, 2, 2, 2, 2, flag))
			case "/api/v1/nodes":
				writeJSON(w, 500, apierrors.NewInternalError(context.Canceled).Status())
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		var steps []orchestrator.Step
		err = b.Deploy(t.Context(), sampleApp, func(p orchestrator.Progress) {
			if p.State == "" && p.Item == "" {
				steps = append(steps, p.Step)
			}
		})
		if err == nil || !strings.Contains(err.Error(), "listing the cluster's nodes") {
			t.Fatalf("Deploy(rolling out with flag, host=nil) = %v, want progression past Traefik wait to node listing", err)
		}
		if !slices.Equal(steps, []orchestrator.Step{orchestrator.WaitingForCluster, orchestrator.Applying}) {
			t.Errorf("steps = %v, want [WaitingForCluster, Applying]", steps)
		}
	})

	t.Run("rolling out transitions to missing flag fails closed immediately with host=nil", func(t *testing.T) {
		t.Parallel()
		var dsCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if readyClusterServices(w, r) {
				return
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik" {
				if dsCalls.Add(1) <= 3 {
					writeJSON(w, 200, makeTraefikDS(2, 2, 2, 1, 1, flag))
					return
				}
				writeJSON(w, 200, makeTraefikDS(3, 3, 2, 2, 2, "--other"))
				return
			}
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		routedApp := sampleApp
		routedApp.Routes = []model.Route{{Name: "web", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		err = b.Deploy(t.Context(), routedApp, nil)
		if !errors.Is(err, errTraefikStrictPrefixMissing) {
			t.Fatalf("Deploy(rolling->missing, host=nil) = %v, want errTraefikStrictPrefixMissing", err)
		}
		if elapsed := time.Since(start); elapsed > 10*time.Second {
			t.Errorf("Deploy took %s instead of failing immediately", elapsed)
		}
	})

	t.Run("terminating DaemonSet is not ready", func(t *testing.T) {
		t.Parallel()
		ds := makeTraefikDS(2, 2, 2, 2, 2, flag)
		now := metav1.Now()
		ds.DeletionTimestamp = &now
		if traefikStrictPrefixReady(ds) {
			t.Fatal("traefikStrictPrefixReady returned true for terminating DaemonSet")
		}
	})

	t.Run("absent DaemonSet waits via waitServices then fails closed if flag missing", func(t *testing.T) {
		t.Parallel()
		var dsCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if readyClusterServices(w, r) {
				return
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik" {
				if dsCalls.Add(1) <= 2 {
					writeJSON(w, 404, apierrors.NewNotFound(appsv1.Resource("daemonsets"), traefikName).Status())
					return
				}
				writeJSON(w, 200, makeTraefikDS(1, 1, 1, 1, 1, "--other"))
				return
			}
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		routedApp := sampleApp
		routedApp.Routes = []model.Route{{Name: "web", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		err = b.Deploy(t.Context(), routedApp, nil)
		if !errors.Is(err, errTraefikStrictPrefixMissing) {
			t.Fatalf("Deploy(absent then missing flag, host=nil) = %v, want errTraefikStrictPrefixMissing", err)
		}
	})

	t.Run("absent DaemonSet stays absent returns distinct Traefik not installed error", func(t *testing.T) {
		t.Parallel()
		var dsCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if readyClusterServices(w, r) {
				return
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik" {
				if dsCalls.Add(1) == 3 {
					writeJSON(w, 200, makeTraefikDS(1, 1, 1, 1, 1, flag))
					return
				}
				writeJSON(w, 404, apierrors.NewNotFound(appsv1.Resource("daemonsets"), traefikName).Status())
				return
			}
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		routedApp := sampleApp
		routedApp.Routes = []model.Route{{Name: "web", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		err = b.Deploy(t.Context(), routedApp, nil)
		if !errors.Is(err, errTraefikAbsent) {
			t.Fatalf("Deploy(still absent, host=nil) = %v, want errTraefikAbsent", err)
		}
	})

	t.Run("absent DaemonSet waits via waitServices then rechecks hosts when OK", func(t *testing.T) {
		t.Parallel()
		var dsCalls, ingressLists atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{})
			case "/apis/networking.k8s.io/v1/ingresses":
				ingressLists.Add(1)
				writeJSON(w, 200, map[string]any{"apiVersion": "networking.k8s.io/v1", "kind": "IngressList", "items": []any{}})
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik":
				if dsCalls.Add(1) <= 2 {
					writeJSON(w, 404, apierrors.NewNotFound(appsv1.Resource("daemonsets"), traefikName).Status())
					return
				}
				writeJSON(w, 200, makeTraefikDS(1, 1, 1, 1, 1, flag))
			case "/api/v1/nodes":
				writeJSON(w, 500, apierrors.NewInternalError(context.Canceled).Status())
			default:
				if !readyClusterServices(w, r) {
					writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
				}
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		routedApp := sampleApp
		routedApp.Routes = []model.Route{{Name: "web", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		err = b.Deploy(t.Context(), routedApp, nil)
		if err == nil || !strings.Contains(err.Error(), "listing the cluster's nodes") {
			t.Fatalf("Deploy(absent->OK, host=nil) = %v, want node list progression", err)
		}
		if ingressLists.Load() < 2 {
			t.Errorf("checkHosts ran %d times, want >= 2 (before and after wait)", ingressLists.Load())
		}
	})

	t.Run("SSH host repairs Traefik config even when DaemonSet is rolling out", func(t *testing.T) {
		t.Parallel()
		var dsCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if readyClusterServices(w, r) {
				return
			}
			switch r.URL.Path {
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik":
				if dsCalls.Add(1) <= 2 {
					writeJSON(w, 200, makeTraefikDS(2, 2, 2, 1, 1, flag))
					return
				}
				writeJSON(w, 200, makeTraefikDS(2, 2, 2, 2, 2, flag))
			case "/api/v1/nodes":
				writeJSON(w, 500, apierrors.NewInternalError(context.Canceled).Status())
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		var uploaded []string
		b.host = &recordingHost{
			onUpload: func(file string) { uploaded = append(uploaded, file) },
		}
		routedApp := sampleApp
		routedApp.Routes = []model.Route{{Name: "web", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		err = b.Deploy(t.Context(), routedApp, nil)
		if err == nil || !strings.Contains(err.Error(), "listing the cluster's nodes") {
			t.Fatalf("Deploy(rolling out, cp!=nil) = %v, want node list progression", err)
		}
		if !slices.Contains(uploaded, autoDeployFile(manifestTraefikConfig)) {
			t.Errorf("uploaded = %v, want %s", uploaded, autoDeployFile(manifestTraefikConfig))
		}
	})
}

func TestReconcileCertificatesAllFourPublicIPCasesAndExplicitACME(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	customCluster := Cluster{
		Email:      "custom@example.test",
		ACMEServer: "https://acme.custom.test/dir",
		ACMECA:     "-----BEGIN CERTIFICATE-----\nCUSTOM\n-----END CERTIFICATE-----\n",
	}
	b.cluster = customCluster
	b.hasClusterConfig = true
	wantCAB64 := base64.StdEncoding.EncodeToString([]byte(customCluster.ACMECA))

	putNode := func(name, internalIP, externalIP string, cp bool) {
		addrs := []any{map[string]any{"type": "InternalIP", "address": internalIP}}
		if externalIP != "" {
			addrs = append(addrs, map[string]any{"type": "ExternalIP", "address": externalIP})
		}
		labels := map[string]any{}
		if cp {
			labels[controlPlaneRoleLabel] = "true"
		}
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata": map[string]any{
				"name":   name,
				"labels": labels,
			},
			"status": map[string]any{
				"addresses": addrs,
			},
		}})
	}
	clearNodes := func() {
		s.mu.Lock()
		for k := range s.objs {
			if strings.HasPrefix(k, "/nodes//") {
				delete(s.objs, k)
			}
		}
		s.mu.Unlock()
	}

	keyIssuerDefault := fakeObjKey("cert-manager.io", "clusterissuers", "", defaultIssuerName)
	keyIssuerAddr := fakeObjKey("cert-manager.io", "clusterissuers", "", nodeAddressesName)
	keyCertAddr := fakeObjKey("cert-manager.io", "certificates", systemNamespace, nodeAddressesName)
	keyTLSStore := fakeObjKey("traefik.io", "tlsstores", systemNamespace, tlsStoreDefaultName)
	keyRouteAddr := fakeObjKey("traefik.io", "ingressroutes", systemNamespace, nodeAddressesName)

	clearNodes()
	putNode("cp", "10.0.0.2", "", true)
	if _, err := b.reconcileCertificates(t.Context(), b.api, b.clusterSnapshot().acmeConfig(), model.Node{}, ""); err != nil {
		t.Fatalf("case 1 (0 public IPs): %v", err)
	}
	iss1 := s.get(keyIssuerDefault)
	if _, hasSelf, _ := unstructured.NestedFieldNoCopy(iss1.Object, "spec", "selfSigned"); !hasSelf {
		t.Fatalf("case 1: want selfSigned issuer, got %v", iss1.Object)
	}
	if _, hasACME, _ := unstructured.NestedFieldNoCopy(iss1.Object, "spec", "acme"); hasACME {
		t.Fatalf("case 1: unexpected acme field on selfSigned issuer: %v", iss1.Object)
	}
	for _, k := range []string{keyIssuerAddr, keyCertAddr, keyTLSStore, keyRouteAddr} {
		if s.get(k) != nil {
			t.Errorf("case 1: %s should be absent", k)
		}
	}
	if read, err := b.api.readACME(t.Context()); err != nil || read != (model.ACMEConfig{}) {
		t.Fatalf("readACME() on private-only cluster = (%+v, %v), want empty", read, err)
	}

	fresh, err := NewWithConfig(b.api.config, customCluster)
	if err != nil {
		t.Fatal(err)
	}
	putNode("w1", "10.0.0.3", "192.0.2.30", false)
	if _, err := fresh.reconcileCertificates(t.Context(), fresh.api, fresh.clusterSnapshot().acmeConfig(), model.Node{}, ""); err != nil {
		t.Fatalf("case 3 (private CP + 1 public worker): %v", err)
	}
	iss3 := s.get(keyIssuerDefault)
	acme3, _, _ := unstructured.NestedMap(iss3.Object, "spec", "acme")
	if _, hasSelf, _ := unstructured.NestedFieldNoCopy(iss3.Object, "spec", "selfSigned"); hasSelf {
		t.Fatalf("case 3: stale selfSigned remained on default issuer: %v", iss3.Object)
	}
	if acme3["email"] != customCluster.Email || acme3["server"] != customCluster.ACMEServer || acme3["caBundle"] != wantCAB64 {
		t.Fatalf("case 3: custom ACME config was lost on private->public transition: %v", acme3)
	}
	if s.get(keyIssuerAddr) == nil || s.get(keyTLSStore) == nil || s.get(keyRouteAddr) == nil {
		t.Fatalf("case 3: expected ClusterIssuer, TLSStore, and IngressRoute for worker IP")
	}
	ips3, _, _ := unstructured.NestedStringSlice(s.get(keyCertAddr).Object, "spec", "ipAddresses")
	if !slices.Equal(ips3, []string{"192.0.2.30"}) {
		t.Errorf("case 3: cert ipAddresses = %v, want [192.0.2.30]", ips3)
	}

	clearNodes()
	putNode("cp", "10.0.0.2", "192.0.2.10", true)
	putNode("w1", "10.0.0.3", "192.0.2.30", false)
	if _, err := fresh.reconcileCertificates(t.Context(), fresh.api, fresh.clusterSnapshot().acmeConfig(), model.Node{}, ""); err != nil {
		t.Fatalf("case 4 (public CP + public worker): %v", err)
	}
	ips4, _, _ := unstructured.NestedStringSlice(s.get(keyCertAddr).Object, "spec", "ipAddresses")
	if !slices.Equal(ips4, []string{"192.0.2.10", "192.0.2.30"}) {
		t.Errorf("case 4: cert ipAddresses = %v, want [192.0.2.10 192.0.2.30]", ips4)
	}
	routes4, _, _ := unstructured.NestedSlice(s.get(keyRouteAddr).Object, "spec", "routes")
	if len(routes4) != 1 || routes4[0].(map[string]any)["match"] != "(Host(`192.0.2.30`)) && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))" {
		t.Errorf("case 4: IngressRoute routes = %v, want worker IP only", routes4)
	}

	clearNodes()
	putNode("cp", "10.0.0.2", "192.0.2.10", true)
	if _, err := fresh.reconcileCertificates(t.Context(), fresh.api, fresh.clusterSnapshot().acmeConfig(), model.Node{}, ""); err != nil {
		t.Fatalf("case 2 (public CP only): %v", err)
	}
	ips2, _, _ := unstructured.NestedStringSlice(s.get(keyCertAddr).Object, "spec", "ipAddresses")
	if !slices.Equal(ips2, []string{"192.0.2.10"}) {
		t.Errorf("case 2: cert ipAddresses = %v, want [192.0.2.10]", ips2)
	}
	if s.get(keyRouteAddr) != nil {
		t.Error("case 2: IngressRoute/node-addresses was not pruned when last public worker left")
	}
	if s.get(keyIssuerAddr) == nil || s.get(keyTLSStore) == nil {
		t.Error("case 2: ClusterIssuer/node-addresses and TLSStore/default must remain")
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "traefik.io/v1alpha1",
		"kind":       "IngressRoute",
		"metadata":   map[string]any{"name": nodeAddressesName, "namespace": systemNamespace, "labels": map[string]any{"owner": "custom"}},
	}})
	if _, err := fresh.reconcileCertificates(t.Context(), fresh.api, fresh.clusterSnapshot().acmeConfig(), model.Node{}, ""); err != nil {
		t.Fatalf("reconcileCertificates with foreign route: %v", err)
	}
	if s.get(keyRouteAddr) == nil {
		t.Error("reconcileCertificates pruned foreign IngressRoute/node-addresses")
	}
	s.deleteKey(keyRouteAddr)

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "traefik.io/v1alpha1",
		"kind":       "TLSStore",
		"metadata": map[string]any{
			"name":              tlsStoreDefaultName,
			"namespace":         systemNamespace,
			"deletionTimestamp": "2026-12-17T00:00:00Z",
		},
	}})
	appliedBefore := len(s.applied())
	mutated, err := fresh.reconcileCertificates(t.Context(), fresh.api, model.ACMEConfig{Email: "other@example.test"}, model.Node{}, "")
	if err == nil || !strings.Contains(err.Error(), "is being deleted") || mutated {
		t.Fatalf("reconcileCertificates(terminating sibling) = (%t, %v), want (false, is being deleted)", mutated, err)
	}
	if len(s.applied()) != appliedBefore {
		t.Errorf("preflight allowed mutations despite terminating sibling")
	}
	s.deleteKey(keyTLSStore)

	clearNodes()
	putNode("cp", "10.0.0.2", "", true)
	if _, err := fresh.reconcileCertificates(t.Context(), fresh.api, fresh.clusterSnapshot().acmeConfig(), model.Node{}, ""); err != nil {
		t.Fatalf("reverse transition to 0 public IPs: %v", err)
	}
	issBack := s.get(keyIssuerDefault)
	if _, hasSelf, _ := unstructured.NestedFieldNoCopy(issBack.Object, "spec", "selfSigned"); !hasSelf {
		t.Fatalf("reverse transition: want selfSigned, got %v", issBack.Object)
	}
	if _, hasACME, _ := unstructured.NestedFieldNoCopy(issBack.Object, "spec", "acme"); hasACME {
		t.Fatalf("reverse transition: stale acme field remained on selfSigned issuer: %v", issBack.Object)
	}
	for _, k := range []string{keyIssuerAddr, keyCertAddr, keyTLSStore, keyRouteAddr} {
		if s.get(k) != nil {
			t.Errorf("reverse transition: %s was not pruned", k)
		}
	}
}

func TestPublicAddressesControlPlanePartitions(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": "cp1"},
		"status":     map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": "10.0.0.2"}}},
	}})
	cpAddr := netip.MustParseAddr("192.0.2.10")
	cp2Addr := netip.MustParseAddr("192.0.2.11")

	cp, others, err := b.api.publicAddresses(t.Context(), model.Node{Name: "cp1", ControlPlane: true, PublicAddress: cpAddr}, "")
	if err != nil || cp != cpAddr || len(others) != 0 {
		t.Fatalf("listed CP without label = (%v, %v, %v), want (%v, nil, nil)", cp, others, err, cpAddr)
	}

	cp, others, err = b.api.publicAddresses(t.Context(), model.Node{Name: "cp-new", ControlPlane: true, PublicAddress: cp2Addr}, "")
	if err != nil || cp != cp2Addr || len(others) != 0 {
		t.Fatalf("unlisted CP = (%v, %v, %v), want (%v, nil, nil)", cp, others, err, cp2Addr)
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": "cp1", "labels": map[string]any{controlPlaneRoleLabel: "true"}},
		"status":     map[string]any{"addresses": []any{map[string]any{"type": "ExternalIP", "address": cpAddr.String()}}},
	}})
	cp, others, err = b.api.publicAddresses(t.Context(), model.Node{Name: "cp2", ControlPlane: true, PublicAddress: cp2Addr}, "")
	if err != nil || cp != cpAddr || !slices.Equal(others, []netip.Addr{cp2Addr}) {
		t.Fatalf("second CP = (%v, %v, %v), want (%v, [%v], nil)", cp, others, err, cpAddr, cp2Addr)
	}
}

func TestNeedsReplaceClusterIssuerSpecPartitions(t *testing.T) {
	t.Parallel()
	selfObj := selfSignedIssuerObject()
	acmeObj := acmeIssuerObject(model.ACMEConfig{Email: "a@example.test", CA: "pem"}, defaultIssuerName, "")
	acmeBare := acmeIssuerObject(model.ACMEConfig{}, defaultIssuerName, "")
	makeIssuer := func(spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "ClusterIssuer",
			"metadata":   map[string]any{"name": defaultIssuerName},
			"spec":       spec,
		}}
	}
	nonIssuer := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap"}}

	cases := []struct {
		name string
		o    *unstructured.Unstructured
		live *unstructured.Unstructured
		want bool
	}{
		{"non-ClusterIssuer", nonIssuer, nonIssuer, false},
		{"selfSigned to selfSigned", selfObj, makeIssuer(map[string]any{"selfSigned": map[string]any{}}), false},
		{"acme to selfSigned", selfObj, makeIssuer(map[string]any{"acme": map[string]any{"server": letsEncrypt}}), true},
		{"ca to selfSigned", selfObj, makeIssuer(map[string]any{"ca": map[string]any{"secretName": "s"}}), true},
		{"selfSigned plus extra to selfSigned", selfObj, makeIssuer(map[string]any{"selfSigned": map[string]any{}, "ca": map[string]any{}}), true},
		{"selfSigned to acme", acmeObj, makeIssuer(map[string]any{"selfSigned": map[string]any{}}), true},
		{"vault to acme", acmeObj, makeIssuer(map[string]any{"vault": map[string]any{}}), true},
		{"acme with email cleared", acmeBare, makeIssuer(map[string]any{"acme": map[string]any{"email": "old@example.test"}}), true},
		{"acme with caBundle cleared", acmeBare, makeIssuer(map[string]any{"acme": map[string]any{"caBundle": "abc"}}), true},
		{"acme unchanged fields", acmeObj, makeIssuer(map[string]any{"acme": map[string]any{"email": "a@example.test", "caBundle": "abc"}}), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := needsReplaceClusterIssuerSpec(tc.o, tc.live); got != tc.want {
				t.Errorf("needsReplaceClusterIssuerSpec = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestBackendConstructorsAndClusterConfigConcurrency(t *testing.T) {
	t.Parallel()
	if _, err := New(nil); err == nil {
		t.Error("New(nil) = nil, want error")
	}
	if _, err := NewWithConfig(nil, Cluster{}); err == nil {
		t.Error("NewWithConfig(nil) = nil, want error")
	}
	if _, err := NewWithConfig(&rest.Config{Host: "://bad-url"}, Cluster{}); err == nil {
		t.Error("NewWithConfig(invalid host) = nil, want error")
	}
	if _, err := InClusterWithConfig(Cluster{Email: "ops@example.test"}); err == nil {
		t.Error("InClusterWithConfig outside pod = nil, want error")
	}

	b, err := NewWithConfig(&rest.Config{Host: "https://127.0.0.1:6443"}, Cluster{Email: "init@example.test"})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 100 {
			b.setACME(model.ACMEConfig{Email: "ops@example.test", Server: "https://acme.example.test/" + string(rune('a'+(i%26)))})
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			_ = b.ClusterConfig()
		}
	}()
	wg.Wait()
	if got := b.ClusterConfig().Email; got != "ops@example.test" {
		t.Errorf("ClusterConfig().Email = %q, want ops@example.test", got)
	}
}

func TestZeroSSHRemoveNodePreservesACME(t *testing.T) {
	t.Parallel()
	customACME := model.ACMEConfig{
		Email:  "keep@example.test",
		Server: "https://acme.keep.test/dir",
		CA:     "-----BEGIN CERTIFICATE-----\nKEEP\n-----END CERTIFICATE-----\n",
	}
	wantCAB64 := base64.StdEncoding.EncodeToString([]byte(customACME.CA))

	seedCluster := func(t *testing.T) (*fakeClusterServer, *rest.Config) {
		t.Helper()
		s, base := newFakeClusterServer(t)
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": "cp", "labels": map[string]any{controlPlaneRoleLabel: "true"}},
			"status":   map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": "10.0.0.2"}, map[string]any{"type": "ExternalIP", "address": "192.0.2.10"}}},
		}})
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": "w1"},
			"status":   map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": "10.0.0.3"}, map[string]any{"type": "ExternalIP", "address": "192.0.2.20"}}},
		}})
		s.put(acmeIssuerObject(customACME, defaultIssuerName, ""))
		for _, obj := range addressObjectList(customACME, netip.MustParseAddr("192.0.2.10"), []netip.Addr{netip.MustParseAddr("192.0.2.20")}) {
			s.put(obj)
		}
		return s, base.api.config
	}

	t.Run("NewWithConfig preserves custom ACME and prunes worker route", func(t *testing.T) {
		t.Parallel()
		s, cfg := seedCluster(t)
		b, err := NewWithConfig(cfg, Cluster{Email: customACME.Email, ACMEServer: customACME.Server, ACMECA: customACME.CA})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.RemoveNode(t.Context(), "w1", nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RemoveNode(NewWithConfig): %v", err)
		}
		iss := s.get(fakeObjKey("cert-manager.io", "clusterissuers", "", defaultIssuerName))
		acmeMap, _, _ := unstructured.NestedMap(iss.Object, "spec", "acme")
		if acmeMap["email"] != customACME.Email || acmeMap["server"] != customACME.Server || acmeMap["caBundle"] != wantCAB64 {
			t.Fatalf("custom ACME lost on RemoveNode(NewWithConfig): %v", acmeMap)
		}
		if s.get(fakeObjKey("traefik.io", "ingressroutes", systemNamespace, nodeAddressesName)) != nil {
			t.Error("IngressRoute/node-addresses was not pruned after removing last public worker")
		}
	})

	t.Run("bare New falls back to live ACME instead of resetting to defaults", func(t *testing.T) {
		t.Parallel()
		s, cfg := seedCluster(t)
		b, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.RemoveNode(t.Context(), "w1", nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RemoveNode(New): %v", err)
		}
		iss := s.get(fakeObjKey("cert-manager.io", "clusterissuers", "", defaultIssuerName))
		acmeMap, _, _ := unstructured.NestedMap(iss.Object, "spec", "acme")
		if acmeMap["email"] != customACME.Email || acmeMap["server"] != customACME.Server || acmeMap["caBundle"] != wantCAB64 {
			t.Fatalf("custom ACME wiped by bare New().RemoveNode: %v", acmeMap)
		}
	})

	t.Run("bare New prefers default issuer when node-addresses is missing or stale", func(t *testing.T) {
		t.Parallel()
		for _, mode := range []string{"missing", "stale"} {
			t.Run(mode, func(t *testing.T) {
				t.Parallel()
				s, cfg := seedCluster(t)
				addrKey := fakeObjKey("cert-manager.io", "clusterissuers", "", nodeAddressesName)
				if mode == "missing" {
					s.deleteKey(addrKey)
				} else {
					s.put(acmeIssuerObject(model.ACMEConfig{Email: "stale@example.test", Server: "https://stale.example.test/dir"}, nodeAddressesName, "shortlived"))
				}
				b, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := b.RemoveNode(t.Context(), "w1", nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {}); err != nil {
					t.Fatalf("RemoveNode(New, %s): %v", mode, err)
				}
				for _, name := range []string{defaultIssuerName, nodeAddressesName} {
					iss := s.get(fakeObjKey("cert-manager.io", "clusterissuers", "", name))
					acmeMap, _, _ := unstructured.NestedMap(iss.Object, "spec", "acme")
					if acmeMap["email"] != customACME.Email || acmeMap["server"] != customACME.Server || acmeMap["caBundle"] != wantCAB64 {
						t.Fatalf("issuer %s after %s node-addresses = %v, want %+v", name, mode, acmeMap, customACME)
					}
				}
			})
		}
	})
}

func TestWaitBootstrapReadyWaitsForNamespaceWebhookCABundleAndCRDs(t *testing.T) {
	t.Parallel()
	var (
		hasNS        atomic.Bool
		whAvail      atomic.Int32
		whTerminates atomic.Bool
		hasVWC       atomic.Bool
		hasMWC       atomic.Bool
		hasCMCRDs    atomic.Bool
		hasTrfCRDs   atomic.Bool
		hasVAPs      atomic.Bool
		transient500 atomic.Int32
		apisHits     atomic.Int32
	)
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if transient500.Load() > 0 && r.URL.Path == "/api/v1/namespaces/"+systemNamespace {
			transient500.Add(-1)
			writeJSON(w, 500, apierrors.NewInternalError(errors.New("transient apiserver")).Status())
			return
		}
		switch r.URL.Path {
		case "/api":
			writeJSON(w, 200, map[string]any{"kind": "APIVersions", "versions": []string{"v1"}})
		case "/api/v1":
			writeJSON(w, 200, map[string]any{"kind": "APIResourceList", "groupVersion": "v1", "resources": []any{}})
		case "/apis":
			apisHits.Add(1)
			groups := []any{}
			if hasCMCRDs.Load() {
				groups = append(groups, map[string]any{
					"name":             "cert-manager.io",
					"versions":         []any{map[string]any{"groupVersion": "cert-manager.io/v1", "version": "v1"}},
					"preferredVersion": map[string]any{"groupVersion": "cert-manager.io/v1", "version": "v1"},
				})
			}
			if hasTrfCRDs.Load() {
				groups = append(groups, map[string]any{
					"name":             "traefik.io",
					"versions":         []any{map[string]any{"groupVersion": "traefik.io/v1alpha1", "version": "v1alpha1"}},
					"preferredVersion": map[string]any{"groupVersion": "traefik.io/v1alpha1", "version": "v1alpha1"},
				})
			}
			writeJSON(w, 200, map[string]any{"kind": "APIGroupList", "apiVersion": "v1", "groups": groups})
		case "/apis/cert-manager.io/v1":
			if !hasCMCRDs.Load() {
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("group"), "cert-manager.io").Status())
				return
			}
			writeJSON(w, 200, map[string]any{
				"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "cert-manager.io/v1",
				"resources": []any{
					map[string]any{"name": "clusterissuers", "kind": "ClusterIssuer", "namespaced": false},
					map[string]any{"name": "certificates", "kind": "Certificate", "namespaced": true},
				},
			})
		case "/apis/traefik.io/v1alpha1":
			if !hasTrfCRDs.Load() {
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("group"), "traefik.io").Status())
				return
			}
			writeJSON(w, 200, map[string]any{
				"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "traefik.io/v1alpha1",
				"resources": []any{
					map[string]any{"name": "ingressroutes", "kind": "IngressRoute", "namespaced": true},
					map[string]any{"name": "tlsstores", "kind": "TLSStore", "namespaced": true},
					map[string]any{"name": "middlewares", "kind": "Middleware", "namespaced": true},
				},
			})
		case "/api/v1/namespaces/" + systemNamespace:
			if !hasNS.Load() {
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("namespaces"), systemNamespace).Status())
				return
			}
			writeJSON(w, 200, corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: systemNamespace}})
		case "/apis/apps/v1/namespaces/" + certManagerNamespace + "/deployments/" + certManagerWebhookName:
			dep := appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: certManagerWebhookName, Namespace: certManagerNamespace},
				Status:     appsv1.DeploymentStatus{AvailableReplicas: whAvail.Load()},
			}
			if whTerminates.Load() {
				now := metav1.Now()
				dep.DeletionTimestamp = &now
			}
			writeJSON(w, 200, dep)
		case "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/" + certManagerWebhookName:
			var ca []byte
			if hasVWC.Load() {
				ca = []byte("fake-ca")
			}
			writeJSON(w, 200, admissionregistrationv1.ValidatingWebhookConfiguration{
				ObjectMeta: metav1.ObjectMeta{Name: certManagerWebhookName},
				Webhooks: []admissionregistrationv1.ValidatingWebhook{{
					Name:         "webhook.cert-manager.io",
					ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: ca},
				}},
			})
		case "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/" + certManagerWebhookName:
			var ca []byte
			if hasMWC.Load() {
				ca = []byte("fake-ca")
			}
			writeJSON(w, 200, admissionregistrationv1.MutatingWebhookConfiguration{
				ObjectMeta: metav1.ObjectMeta{Name: certManagerWebhookName},
				Webhooks: []admissionregistrationv1.MutatingWebhook{{
					Name:         "webhook.cert-manager.io",
					ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: ca},
				}},
			})
		case "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies":
			list := admissionregistrationv1.ValidatingAdmissionPolicyList{}
			if hasVAPs.Load() {
				for _, n := range day0VAPNames() {
					list.Items = append(list.Items, admissionregistrationv1.ValidatingAdmissionPolicy{
						ObjectMeta: metav1.ObjectMeta{Name: n},
					})
				}
			}
			writeJSON(w, 200, list)
		case "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings":
			list := admissionregistrationv1.ValidatingAdmissionPolicyBindingList{}
			if hasVAPs.Load() {
				for _, n := range day0VAPNames() {
					list.Items = append(list.Items, admissionregistrationv1.ValidatingAdmissionPolicyBinding{
						ObjectMeta: metav1.ObjectMeta{Name: n},
					})
				}
			}
			writeJSON(w, 200, list)
		default:
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	a, err := newAPI(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		t.Fatalf("newAPI: %v", err)
	}
	a.pollInterval = 10 * time.Millisecond

	apisHits.Store(0)
	missing, err := a.bootstrapMissing(t.Context())
	if err != nil {
		t.Fatalf("bootstrapMissing(empty): %v", err)
	}
	wantEmpty := 7 + 2*len(day0VAPNames())
	if len(missing) != wantEmpty {
		t.Fatalf("bootstrapMissing(empty) = %v (len %d), want %d", missing, len(missing), wantEmpty)
	}
	if hits := apisHits.Load(); hits > 2 {
		t.Errorf("discovery /apis called %d times in one poll, want <= 2 (initial + 1 reset)", hits)
	}

	hasNS.Store(true)
	whAvail.Store(1)
	whTerminates.Store(true)
	missing, err = a.bootstrapMissing(t.Context())
	if err != nil || !slices.Contains(missing, "cert-manager's webhook") {
		t.Fatalf("terminating webhook = (%v, %v), want cert-manager's webhook missing", missing, err)
	}
	whTerminates.Store(false)
	hasNS.Store(false)
	whAvail.Store(0)

	transient500.Store(2)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var (
		statesMu sync.Mutex
		states   []string
	)
	done := make(chan error, 1)
	go func() {
		done <- a.waitBootstrapReady(ctx, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForNode && p.State != "" {
				statesMu.Lock()
				states = append(states, p.State)
				statesMu.Unlock()
			}
		})
	}()

	time.Sleep(50 * time.Millisecond)
	hasNS.Store(true)
	whAvail.Store(1)
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("waitBootstrapReady returned prematurely while webhook CA bundles absent: %v", err)
	default:
	}

	hasVWC.Store(true)
	hasCMCRDs.Store(true)
	hasTrfCRDs.Store(true)
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("waitBootstrapReady returned prematurely while MWC CA bundle absent: %v", err)
	default:
	}

	hasMWC.Store(true)
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("waitBootstrapReady returned prematurely while Day-0 VAPs absent: %v", err)
	default:
	}

	hasVAPs.Store(true)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("waitBootstrapReady failed once all prerequisites ready: %v", err)
		}
		statesMu.Lock()
		gotStates := slices.Clone(states)
		statesMu.Unlock()
		if len(gotStates) == 0 || gotStates[len(gotStates)-1] != "Ready" {
			t.Errorf("states = %v, want non-empty ending with Ready", gotStates)
		}
		for _, st := range gotStates {
			if len(st) > 64 {
				t.Errorf("state %q exceeds concise single-line progress budget", st)
			}
		}
	case <-time.After(5 * time.Second):
		still, merr := a.bootstrapMissing(t.Context())
		t.Fatalf("waitBootstrapReady timed out (still=%v, err=%v)", still, merr)
	}

	t.Run("timeout on persistent error reports last error", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			fc := fake.NewClientset()
			fc.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("apiserver down")
			})
			ea := &api{client: fc, pollInterval: time.Second}
			err := ea.waitBootstrapReady(t.Context(), nil)
			if err == nil || !strings.Contains(err.Error(), "apiserver down") || strings.HasSuffix(err.Error(), "still waiting for ") {
				t.Fatalf("waitBootstrapReady(persistent error timeout) = %v, want concrete error", err)
			}
		})
	})

	t.Run("mid-RPC deadline preserves previously observed missing prerequisites", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			var polls atomic.Int32
			fc := fake.NewClientset()
			fc.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
				if polls.Add(1) == 1 {
					return true, nil, apierrors.NewNotFound(corev1.Resource("namespaces"), systemNamespace)
				}
				time.Sleep(servicesTimeout + time.Second)
				return true, nil, context.DeadlineExceeded
			})
			ea := &api{
				client:       fc,
				mapper:       a.mapper,
				pollInterval: time.Second,
			}
			err := ea.waitBootstrapReady(t.Context(), nil)
			if err == nil || !strings.Contains(err.Error(), "still waiting for") || !strings.Contains(err.Error(), systemNamespace+" namespace") {
				t.Fatalf("waitBootstrapReady(mid-RPC deadline) = %v, want still waiting for %s namespace", err, systemNamespace)
			}
		})
	})

	t.Run("canceled context returns cause", func(t *testing.T) {
		t.Parallel()
		cause := errors.New("operator canceled bootstrap")
		cctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if err := a.waitBootstrapReady(cctx, nil); !errors.Is(err, cause) {
			t.Fatalf("waitBootstrapReady(canceled) = %v, want %v", err, cause)
		}
	})
}

func TestAddNodeControlPlaneBootstrapOrderAndRollback(t *testing.T) {
	t.Parallel()
	var (
		ready            atomic.Bool
		issuerAppliedPre atomic.Bool
		issuerApplied    atomic.Bool
		uninstalled      atomic.Bool
	)
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/nodes/cp1":
			writeJSON(w, 200, corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "cp1", Labels: map[string]string{controlPlaneRoleLabel: "true"}},
				Status: corev1.NodeStatus{
					Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.2"}},
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				},
			})
		case r.URL.Path == "/api/v1/nodes":
			writeJSON(w, 200, corev1.NodeList{Items: []corev1.Node{{
				ObjectMeta: metav1.ObjectMeta{Name: "cp1", Labels: map[string]string{controlPlaneRoleLabel: "true"}},
				Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.2"}}},
			}}})
		case r.URL.Path == "/api":
			writeJSON(w, 200, map[string]any{"kind": "APIVersions", "versions": []string{"v1"}})
		case r.URL.Path == "/api/v1":
			writeJSON(w, 200, map[string]any{"kind": "APIResourceList", "groupVersion": "v1", "resources": []any{}})
		case r.URL.Path == "/apis":
			groups := []any{}
			if ready.Load() {
				groups = append(groups,
					map[string]any{"name": "cert-manager.io", "versions": []any{map[string]any{"groupVersion": "cert-manager.io/v1", "version": "v1"}}, "preferredVersion": map[string]any{"groupVersion": "cert-manager.io/v1", "version": "v1"}},
					map[string]any{"name": "traefik.io", "versions": []any{map[string]any{"groupVersion": "traefik.io/v1alpha1", "version": "v1alpha1"}}, "preferredVersion": map[string]any{"groupVersion": "traefik.io/v1alpha1", "version": "v1alpha1"}},
				)
			}
			writeJSON(w, 200, map[string]any{"kind": "APIGroupList", "apiVersion": "v1", "groups": groups})
		case r.URL.Path == "/apis/cert-manager.io/v1":
			writeJSON(w, 200, map[string]any{
				"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "cert-manager.io/v1",
				"resources": []any{
					map[string]any{"name": "clusterissuers", "kind": "ClusterIssuer", "namespaced": false},
					map[string]any{"name": "certificates", "kind": "Certificate", "namespaced": true},
				},
			})
		case r.URL.Path == "/apis/traefik.io/v1alpha1":
			writeJSON(w, 200, map[string]any{
				"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "traefik.io/v1alpha1",
				"resources": []any{
					map[string]any{"name": "ingressroutes", "kind": "IngressRoute", "namespaced": true},
					map[string]any{"name": "tlsstores", "kind": "TLSStore", "namespaced": true},
					map[string]any{"name": "middlewares", "kind": "Middleware", "namespaced": true},
				},
			})
		case r.URL.Path == "/api/v1/namespaces/"+systemNamespace:
			if !ready.Load() {
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("namespaces"), systemNamespace).Status())
				return
			}
			writeJSON(w, 200, corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: systemNamespace}})
		case r.URL.Path == "/apis/apps/v1/namespaces/"+certManagerNamespace+"/deployments/"+certManagerWebhookName:
			avail := int32(0)
			if ready.Load() {
				avail = 1
			}
			writeJSON(w, 200, appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: certManagerWebhookName, Namespace: certManagerNamespace},
				Status:     appsv1.DeploymentStatus{AvailableReplicas: avail},
			})
		case strings.HasPrefix(r.URL.Path, "/apis/cert-manager.io/v1/clusterissuers"):
			if r.Method != http.MethodGet {
				if !ready.Load() {
					issuerAppliedPre.Store(true)
				}
				issuerApplied.Store(true)
				writeJSON(w, 200, map[string]any{"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer", "metadata": map[string]any{"name": defaultIssuerName, "uid": "i1", "resourceVersion": "1"}})
				return
			}
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("clusterissuers"), defaultIssuerName).Status())
		case r.URL.Path == "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies":
			list := admissionregistrationv1.ValidatingAdmissionPolicyList{}
			if ready.Load() {
				for _, n := range day0VAPNames() {
					list.Items = append(list.Items, admissionregistrationv1.ValidatingAdmissionPolicy{
						ObjectMeta: metav1.ObjectMeta{Name: n},
					})
				}
			}
			writeJSON(w, 200, list)
		case r.URL.Path == "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings":
			list := admissionregistrationv1.ValidatingAdmissionPolicyBindingList{}
			if ready.Load() {
				for _, n := range day0VAPNames() {
					list.Items = append(list.Items, admissionregistrationv1.ValidatingAdmissionPolicyBinding{
						ObjectMeta: metav1.ObjectMeta{Name: n},
					})
				}
			}
			writeJSON(w, 200, list)
		default:
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	kc := clientcmdapi.NewConfig()
	kc.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	kc.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	kc.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	kc.CurrentContext = "x"
	kcText, err := clientcmd.Write(*kc)
	if err != nil {
		t.Fatal(err)
	}

	makeHost := func() orchestrator.Host {
		return &cpBootstrapHost{
			kubeconfig: string(kcText),
			addr:       srv.Listener.Addr().String(),
			onUninstall: func() {
				uninstalled.Store(true)
			},
		}
	}
	node := model.Node{
		Name:           "cp1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}

	cctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	bFail := Through(nil, Cluster{Version: DefaultVersion, CertManagerVersion: "v1.17.1"})
	err = bFail.AddNode(cctx, makeHost(), node, func(orchestrator.Progress) {})
	if err == nil {
		t.Fatal("AddNode succeeded despite bootstrap never becoming ready")
	}
	if !uninstalled.Load() {
		t.Error("AddNode did not uninstall control plane when waitBootstrapReady failed")
	}
	if issuerAppliedPre.Load() {
		t.Error("AddNode applied ClusterIssuer/default before waitBootstrapReady succeeded")
	}
	if bFail.host != nil || bFail.api != nil {
		t.Error("failed control-plane AddNode mutated Backend host/api")
	}

	ready.Store(true)
	bOK := Through(nil, Cluster{Version: DefaultVersion, CertManagerVersion: "v1.17.1"})
	if err := bOK.AddNode(t.Context(), makeHost(), node, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("AddNode(ready bootstrap): %v", err)
	}
	if !issuerApplied.Load() {
		t.Error("AddNode did not apply ClusterIssuer/default after bootstrap became ready")
	}
}

type cpBootstrapHost struct {
	kubeconfig  string
	addr        string
	onUninstall func()
}

func (h *cpBootstrapHost) Run(_ context.Context, cmd string, _ io.Reader) (string, error) {
	if cmd == "cat "+kubeconfigFile {
		return h.kubeconfig, nil
	}
	if strings.Contains(cmd, "k3s-uninstall.sh") && h.onUninstall != nil {
		h.onUninstall()
	}
	return "", nil
}

func (h *cpBootstrapHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h *cpBootstrapHost) Upload(_ context.Context, _ string, _ io.Reader, _ fs.FileMode) error {
	return nil
}

func (h *cpBootstrapHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", h.addr)
}

func TestConsoleObjectsOwnershipPreflightAndReadinessGuards(t *testing.T) {
	t.Parallel()

	t.Run("consoleObjectList filters invalid and zoned addresses and omits empty route", func(t *testing.T) {
		t.Parallel()
		zoned := netip.MustParseAddr("fe80::1%eth0")
		valid := netip.MustParseAddr("192.0.2.10")
		objs := consoleObjectList(model.ConsoleSpec{Version: "v1", Image: "example.test/console:1"}, []netip.Addr{{}, zoned})
		for _, o := range objs {
			if o.GetKind() == "IngressRoute" {
				t.Fatalf("unexpected IngressRoute when all addresses are invalid/zoned: %v", o.Object)
			}
		}
		objs = consoleObjectList(model.ConsoleSpec{Version: "v1", Image: "example.test/console:1"}, []netip.Addr{{}, zoned, valid})
		var route *unstructured.Unstructured
		for _, o := range objs {
			if o.GetKind() == "IngressRoute" {
				route = o
			}
		}
		if route == nil {
			t.Fatal("expected IngressRoute for valid IP")
		}
		routes, _, _ := unstructured.NestedSlice(route.Object, "spec", "routes")
		match := routes[0].(map[string]any)["match"].(string)
		if match != "(Host(`192.0.2.10`)) && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))" {
			t.Errorf("match = %q, want valid IP only", match)
		}
	})

	t.Run("ownedByConsoleHost and ServeConsoleAt foreign and terminating guards", func(t *testing.T) {
		t.Parallel()
		owned := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"labels": systemLabels(partConsole, componentHost)}}}
		wrongComp := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"labels": systemLabels(partConsole)}}}
		foreign := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"labels": map[string]any{"owner": "other"}}}}
		if !ownedByConsoleHost(owned) || ownedByConsoleHost(wrongComp) || ownedByConsoleHost(foreign) {
			t.Fatalf("ownedByConsoleHost partitions failed")
		}

		s, b := newFakeClusterServer(t)
		foreignKey := fakeObjKey("cert-manager.io", "certificates", systemNamespace, consoleHostName)
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "Certificate",
			"metadata":   map[string]any{"name": consoleHostName, "namespace": systemNamespace, "labels": map[string]any{"owner": "foreign"}},
		}})
		if err := b.ServeConsoleAt(t.Context(), ""); err != nil {
			t.Fatalf("ServeConsoleAt(\"\"): %v", err)
		}
		if s.get(foreignKey) == nil {
			t.Error("ServeConsoleAt(\"\") deleted foreign Certificate/console-host")
		}
		s.deleteKey(foreignKey)

		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "traefik.io/v1alpha1",
			"kind":       "Middleware",
			"metadata": map[string]any{
				"name":              consoleHostName,
				"namespace":         systemNamespace,
				"deletionTimestamp": "2026-12-17T00:00:00Z",
			},
		}})
		if err := b.ServeConsoleAt(t.Context(), "console.example.test"); err == nil || !strings.Contains(err.Error(), "is being deleted") {
			t.Fatalf("ServeConsoleAt(terminating middleware) = %v, want is being deleted", err)
		}
		if s.get(foreignKey) != nil {
			t.Error("ServeConsoleAt created Certificate/console-host despite terminating Middleware")
		}
	})

	t.Run("RunConsole emits progress before connect, prunes empty route, preflights, and guards readiness", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)

		var sawWaitingBeforeConnect bool
		var steps []orchestrator.Step
		bErr := Through(&recordingHost{
			onRun: func(cmd string) {
				sawWaitingBeforeConnect = slices.Contains(steps, orchestrator.WaitingForConsole)
			},
			runErr: errors.New("connect boom"),
		}, Cluster{})
		err := bErr.RunConsole(t.Context(), model.ConsoleSpec{Version: "v1", Image: "example.test/console:1"}, nil, func(p orchestrator.Progress) {
			steps = append(steps, p.Step)
		})
		if err == nil || !strings.Contains(err.Error(), "connect boom") {
			t.Fatalf("RunConsole(connect fail) = %v, want connect boom", err)
		}
		if !sawWaitingBeforeConnect {
			t.Error("RunConsole did not emit WaitingForConsole before connect I/O")
		}

		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Service",
			"metadata": map[string]any{
				"name":              consoleName,
				"namespace":         systemNamespace,
				"deletionTimestamp": "2026-12-17T00:00:00Z",
			},
		}})
		if err := b.RunConsole(t.Context(), model.ConsoleSpec{Version: "v1", Image: "example.test/console:1"}, []netip.Addr{netip.MustParseAddr("192.0.2.10")}, nil); err == nil || !strings.Contains(err.Error(), "is being deleted") {
			t.Fatalf("RunConsole(terminating service) = %v, want is being deleted", err)
		}
		if s.get(fakeObjKey("", "serviceaccounts", systemNamespace, consoleName)) != nil {
			t.Error("RunConsole created ServiceAccount/console despite terminating Service/console")
		}
		s.deleteKey(fakeObjKey("", "services", systemNamespace, consoleName))

		routeKey := fakeObjKey("traefik.io", "ingressroutes", systemNamespace, consoleName)
		s.put(consoleIngressRoute(consoleName, versionedSystemLabels(partConsole, "v1"), "(Host(`192.0.2.10`))", nil, map[string]any{}))
		var depReads atomic.Int32
		s.onGet = func(_ *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key != fakeObjKey("apps", "deployments", systemNamespace, consoleName) || obj == nil {
				return 0, nil, false
			}
			cp := obj.DeepCopy()
			_ = unstructured.SetNestedField(cp.Object, int64(1), "metadata", "generation")
			_ = unstructured.SetNestedMap(cp.Object, map[string]any{
				"observedGeneration": int64(1),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}, "status")
			switch depReads.Add(1) {
			case 1:
				_ = unstructured.SetNestedSlice(cp.Object, []any{
					map[string]any{"name": consoleContainer, "image": "example.test/console:other"},
				}, "spec", "template", "spec", "containers")
			case 2:
				_ = unstructured.SetNestedField(cp.Object, "v999", "metadata", "labels", versionLabel)
			case 3:
				_ = unstructured.SetNestedField(cp.Object, "2026-12-17T00:00:00Z", "metadata", "deletionTimestamp")
			case 4:
				_ = unstructured.SetNestedField(cp.Object, int64(0), "spec", "replicas")
				_ = unstructured.SetNestedMap(cp.Object, map[string]any{
					"observedGeneration": int64(1),
					"replicas":           int64(0),
					"updatedReplicas":    int64(0),
					"availableReplicas":  int64(0),
				}, "status")
			}
			return 200, cp.Object, true
		}
		if err := b.RunConsole(t.Context(), model.ConsoleSpec{Version: "v2", Image: "example.test/console:2"}, nil, nil); err != nil {
			t.Fatalf("RunConsole(empty addresses): %v", err)
		}
		if depReads.Load() < 5 {
			t.Errorf("RunConsole accepted Deployment before image/version/terminating/replicas checks cleared (reads=%d)", depReads.Load())
		}
		if s.get(routeKey) != nil {
			t.Error("RunConsole did not prune owned IngressRoute/console when addresses became empty")
		}

		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "traefik.io/v1alpha1",
			"kind":       "IngressRoute",
			"metadata":   map[string]any{"name": consoleName, "namespace": systemNamespace, "labels": map[string]any{"owner": "foreign"}},
		}})
		if err := b.RunConsole(t.Context(), model.ConsoleSpec{Version: "v2", Image: "example.test/console:2"}, nil, nil); err != nil {
			t.Fatalf("RunConsole(foreign route): %v", err)
		}
		if s.get(routeKey) == nil {
			t.Error("RunConsole deleted foreign IngressRoute/console when addresses were empty")
		}
	})
}

func (s *fakeClusterServer) deleteKey(key string) {
	s.mu.Lock()
	delete(s.objs, key)
	s.mu.Unlock()
}

type recordingHost struct {
	orchestrator.Host
	onRun    func(cmd string)
	onUpload func(file string)
	runErr   error
}

func (h *recordingHost) Run(_ context.Context, cmd string, _ io.Reader) (string, error) {
	if h.onRun != nil {
		h.onRun(cmd)
	}
	return "", h.runErr
}

func (h *recordingHost) Upload(_ context.Context, file string, _ io.Reader, _ fs.FileMode) error {
	if h.onUpload != nil {
		h.onUpload(file)
	}
	return nil
}
