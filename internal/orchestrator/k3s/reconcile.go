package k3s

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validation/path"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const reconcileTimeout = 5 * time.Minute

var apiServices = schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}

func (b *Backend) Capabilities() orchestrator.Capabilities {
	return orchestrator.Capabilities{
		MetricsServer:   true,
		StorageBackends: []string{"local", hcloudCSIStorageBackend},
	}
}

func (b *Backend) clusterSnapshot() Cluster {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cluster
}

func (b *Backend) setACME(acme model.ACMEConfig) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cluster.Email = acme.Email
	b.cluster.ACMEServer = acme.Server
	b.cluster.ACMECA = acme.CA
}

func (b *Backend) ClusterState(ctx context.Context) (model.ClusterState, error) {
	if ctx.Err() != nil {
		return model.ClusterState{}, context.Cause(ctx)
	}
	state, err := b.clusterState(ctx)
	return state, causeIfEnded(ctx, err)
}

func (b *Backend) clusterState(ctx context.Context) (model.ClusterState, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return model.ClusterState{}, err
	}
	state := model.ClusterState{
		Storage: []model.StorageState{{Name: "local", Ready: true}},
	}

	if hetzner, ok, err := a.readHetznerStorage(ctx); err != nil {
		return model.ClusterState{}, err
	} else if ok {
		state.Storage = append(state.Storage, hetzner)
	}

	metricsReady, metricsVersion, err := a.readMetricsServer(ctx)
	if err != nil {
		return model.ClusterState{}, err
	}
	state.Features = model.ClusterFeatures{
		MetricsServer:        metricsReady,
		MetricsServerVersion: metricsVersion,
	}

	acme, err := a.readACME(ctx)
	if err != nil {
		return model.ClusterState{}, err
	}
	state.ACME = acme

	domain, err := a.readConsoleDomain(ctx)
	if err != nil {
		return model.ClusterState{}, err
	}
	state.Domain = domain

	consoleState, err := a.readConsoleState(ctx)
	if err != nil {
		return model.ClusterState{}, err
	}
	state.Console = consoleState

	return state, nil
}

const metricsServerImageRepo = "registry.k8s.io/metrics-server/metrics-server"

func metricsServerImage(version string) string {
	return metricsServerImageRepo + ":" + version
}

func (a *api) readMetricsServer(ctx context.Context) (ready bool, version string, err error) {
	dep, err := a.client.AppsV1().Deployments(metricsServerNamespace).Get(ctx, metricsServerName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("reading %s deployment: %w", metricsServerName, err)
	}
	if !ownedByFeature(dep, metricsServerName) || dep.DeletionTimestamp != nil || dep.Status.AvailableReplicas < 1 {
		return false, "", nil
	}
	if waiting, rollErr := deploymentRollingOut(*dep); rollErr != nil || waiting != "" {
		return false, "", nil
	}
	apiSvc, err := a.dynamic.Resource(apiServices).Get(ctx, metricsAPIServiceName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("reading %s APIService: %w", metricsAPIServiceName, err)
	}
	if !ownedByFeature(apiSvc, metricsServerName) || apiSvc.GetDeletionTimestamp() != nil || !conditionIs(apiSvc, "Available", "True") {
		return false, "", nil
	}
	ver := ""
	if len(dep.Spec.Template.Spec.Containers) > 0 {
		if imgTag, ok := strings.CutPrefix(dep.Spec.Template.Spec.Containers[0].Image, metricsServerImageRepo+":"); ok && model.IsOCITag(imgTag) && labelSafeVersion(imgTag) == versionOf(dep) {
			ver = imgTag
		}
	}
	return true, ver, nil
}

func (a *api) readACME(ctx context.Context) (model.ACMEConfig, error) {
	mainACME, hasACME, err := a.readIssuerACME(ctx, defaultIssuerName)
	if err != nil || !hasACME {
		return model.ACMEConfig{}, err
	}
	addrACME, hasAddr, err := a.readIssuerACME(ctx, nodeAddressesName)
	if err != nil {
		return model.ACMEConfig{}, err
	}
	if !hasAddr {
		return model.ACMEConfig{}, nil
	}
	if addrACME != mainACME {
		return addrACME, nil
	}
	return mainACME, nil
}

func (a *api) readIssuerACME(ctx context.Context, name string) (model.ACMEConfig, bool, error) {
	iss, err := a.dynamic.Resource(clusterIssuers).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return model.ACMEConfig{}, false, nil
	}
	if err != nil {
		return model.ACMEConfig{}, false, fmt.Errorf("reading certificate issuer %s: %w", name, err)
	}
	if iss.GetDeletionTimestamp() != nil {
		return model.ACMEConfig{}, false, nil
	}
	acmeMap, found, err := unstructured.NestedMap(iss.Object, "spec", "acme")
	if err != nil {
		return model.ACMEConfig{}, false, fmt.Errorf("reading certificate issuer %s: %w", name, err)
	}
	if !found {
		return model.ACMEConfig{}, false, nil
	}
	email, _, _ := unstructured.NestedString(acmeMap, "email")
	server, _, _ := unstructured.NestedString(acmeMap, "server")
	if server == letsEncrypt {
		server = ""
	}
	var ca string
	if caB64, _, _ := unstructured.NestedString(acmeMap, "caBundle"); caB64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(caB64)
		if err != nil {
			return model.ACMEConfig{}, false, fmt.Errorf("decoding certificate issuer %s CA bundle: %w", name, err)
		}
		ca = string(decoded)
	}
	return model.ACMEConfig{
		Email:  email,
		Server: server,
		CA:     ca,
	}, true, nil
}

func (a *api) readConsoleDomain(ctx context.Context) (string, error) {
	cert, err := a.dynamic.Resource(certificates).Namespace(systemNamespace).Get(ctx, consoleHostName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("reading console certificate: %w", err)
	}
	if cert.GetDeletionTimestamp() != nil {
		return "", nil
	}
	dnsNames, _, _ := unstructured.NestedStringSlice(cert.Object, "spec", "dnsNames")
	if len(dnsNames) == 0 || dnsNames[0] == "" {
		return "", nil
	}
	if domain, ok := strings.CutPrefix(dnsNames[0], "console."); ok {
		return domain, nil
	}
	return dnsNames[0], nil
}

func (b *Backend) ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if !slices.ContainsFunc(nodes, func(n model.Node) bool { return public(n.PublicAddress) }) {
		b.setACME(acme)
		return nil
	}
	return causeIfEnded(ctx, b.reconcileACME(ctx, acme, tell))
}

func (b *Backend) reconcileACME(ctx context.Context, acme model.ACMEConfig, tell func(orchestrator.Progress)) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Applying})

	targets := []struct {
		name    string
		profile string
		label   string
	}{
		{name: defaultIssuerName, profile: "", label: "certificate issuer"},
		{name: nodeAddressesName, profile: "shortlived", label: "address certificate issuer"},
	}
	for _, target := range targets {
		obj := acmeIssuerObject(acme, target.name, target.profile)
		if err := a.put(ctx, obj, refuseClusterTerminating); err != nil {
			return fmt.Errorf("applying %s: %w", target.label, err)
		}
	}

	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	t := &items{tell: tell, step: orchestrator.WaitingForReady}
	missing := []string{"certificate issuer", "address certificate issuer"}
	err = poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		var now []item
		var still []string
		for _, target := range targets {
			iss, err := a.dynamic.Resource(clusterIssuers).Get(ctx, target.name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				now = append(now, item{name: target.label, state: "waiting for cert-manager"})
				still = append(still, target.label)
				continue
			}
			if err != nil {
				return false, fmt.Errorf("reading %s: %w", target.label, err)
			}
			if clusterIssuerReady(iss) {
				now = append(now, item{name: target.label, state: "ready", done: true})
				continue
			}
			reason := conditionMessage(iss, "Ready")
			if iss.GetDeletionTimestamp() != nil {
				reason = "being deleted"
			}
			state := cmp.Or(reason, "waiting for ready")
			now = append(now, item{name: target.label, state: state})
			if reason != "" {
				still = append(still, target.label+" ("+reason+")")
			} else {
				still = append(still, target.label)
			}
		}
		t.are(now...)
		missing = still
		return len(missing) == 0, nil
	})
	if err != nil {
		t.fail()
		if errors.Is(err, errNotInTime) {
			return fmt.Errorf("the certificate issuer isn't ready: still waiting for %s", strings.Join(missing, ", "))
		}
		return err
	}
	b.setACME(acme)
	return nil
}

func acmeIssuerObject(acme model.ACMEConfig, name, profile string) *unstructured.Unstructured {
	server := letsEncrypt
	if acme.Server != "" {
		server = acme.Server
	}
	acmeSpec := map[string]any{
		"server": server,
		"privateKeySecretRef": map[string]any{
			"name": acmeAccountSecret(name),
		},
		"solvers": []any{
			map[string]any{
				"http01": map[string]any{
					"ingress": map[string]any{
						"ingressClassName": traefikName,
					},
				},
			},
		},
	}
	if acme.CA != "" {
		acmeSpec["caBundle"] = base64.StdEncoding.EncodeToString([]byte(acme.CA))
	}
	if acme.Email != "" {
		acmeSpec["email"] = acme.Email
	}
	if profile != "" {
		acmeSpec["profile"] = profile
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata": map[string]any{
			"name":   name,
			"labels": issuerLabels(name),
		},
		"spec": map[string]any{
			"acme": acmeSpec,
		},
	}}
}

func clusterIssuerReady(iss *unstructured.Unstructured) bool {
	if iss.GetDeletionTimestamp() != nil {
		return false
	}
	conditions, _, _ := unstructured.NestedSlice(iss.Object, "status", "conditions")
	for _, c := range conditions {
		m, ok := c.(map[string]any)
		if !ok || m["type"] != "Ready" || m["status"] != "True" {
			continue
		}
		switch seen := m["observedGeneration"].(type) {
		case int64:
			if seen < iss.GetGeneration() {
				return false
			}
		case float64:
			if int64(seen) < iss.GetGeneration() {
				return false
			}
		}
		return true
	}
	return false
}

func (b *Backend) ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.reconcileFeatures(ctx, want, tell))
}

func (b *Backend) reconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error {
	if want.MetricsServer {
		if !model.IsOCITag(want.MetricsServerVersion) {
			return fmt.Errorf("metrics-server version %q is invalid", want.MetricsServerVersion)
		}
		a, err := b.connect(ctx)
		if err != nil {
			return err
		}
		return a.enableMetricsServer(ctx, want.MetricsServerVersion, tell)
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	return a.disableMetricsServer(ctx, tell)
}

func (a *api) enableMetricsServer(ctx context.Context, version string, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Applying})

	before, _, err := a.readMetricsServerRecord(ctx)
	if err != nil {
		return err
	}
	objs := metricsServerObjects(version)
	planned := make([]clusterEntry, 0, len(objs))
	for _, o := range objs {
		planned = append(planned, clusterEntryOf(o))
	}
	ownedMetrics := func(live metav1.Object) bool {
		return ownedByFeature(live, metricsServerName)
	}
	checkOwned := refuseForeignOrTerminating(ownedMetrics)
	if err := a.preflightOwnedClusterObjects(ctx, append([]*unstructured.Unstructured{metricsServerRecordObject(planned)}, objs...), checkOwned); err != nil {
		return fmt.Errorf("applying %s: %w", metricsServerName, err)
	}
	if err := a.writeMetricsServerRecord(ctx, unionClusterEntries(before, planned)); err != nil {
		return fmt.Errorf("recording %s objects: %w", metricsServerName, err)
	}
	for _, o := range objs {
		if err := a.put(ctx, o, checkOwned); err != nil {
			return fmt.Errorf("applying %s: %w", metricsServerName, err)
		}
	}
	for _, entry := range before {
		if !hasClusterEntry(planned, entry) {
			if err := a.deleteRecordedCluster(ctx, entry); err != nil {
				return fmt.Errorf("pruning %s: %w", metricsServerName, err)
			}
		}
	}
	if err := a.writeMetricsServerRecord(ctx, planned); err != nil {
		return fmt.Errorf("recording %s objects: %w", metricsServerName, err)
	}

	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	t := &items{tell: tell, step: orchestrator.WaitingForReady}
	missing := []string{metricsServerName + " deployment", metricsAPIServiceName}
	err = poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		var still []string

		depItem := item{name: metricsServerName, state: "waiting for deployment"}
		dep, err := a.client.AppsV1().Deployments(metricsServerNamespace).Get(ctx, metricsServerName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("reading %s deployment: %w", metricsServerName, err)
		}
		if err == nil {
			if dep.DeletionTimestamp != nil {
				depItem.state = "being deleted"
			} else {
				waiting, err := deploymentRollingOut(*dep)
				if err != nil {
					return false, err
				}
				want := int32(1)
				if dep.Spec.Replicas != nil {
					want = *dep.Spec.Replicas
				}
				if waiting == "" && dep.Status.AvailableReplicas >= 1 {
					depItem.state = running(dep.Status.AvailableReplicas, want)
					depItem.done = true
				} else if dep.Status.ObservedGeneration < dep.Generation {
					depItem.state = "waiting for rollout"
				} else {
					depItem.state = running(dep.Status.AvailableReplicas, want)
				}
			}
		}
		if !depItem.done {
			still = append(still, metricsServerName+" deployment")
		}

		apiItem := item{name: metricsAPIServiceName, state: "waiting for API service"}
		apiSvc, err := a.dynamic.Resource(apiServices).Get(ctx, metricsAPIServiceName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("reading %s APIService: %w", metricsAPIServiceName, err)
		}
		if err == nil {
			switch {
			case apiSvc.GetDeletionTimestamp() != nil:
				apiItem.state = "being deleted"
			case conditionIs(apiSvc, "Available", "True"):
				apiItem.state = "available"
				apiItem.done = true
			case conditionMessage(apiSvc, "Available") != "":
				apiItem.state = conditionMessage(apiSvc, "Available")
			default:
				apiItem.state = "waiting for availability"
			}
		}
		if !apiItem.done {
			still = append(still, metricsAPIServiceName)
		}

		t.are(depItem, apiItem)
		missing = still
		return len(missing) == 0, nil
	})
	if err != nil {
		t.fail()
		if errors.Is(err, errNotInTime) {
			return fmt.Errorf("%s isn't ready: still waiting for %s", metricsServerName, strings.Join(missing, ", "))
		}
		return err
	}
	return nil
}

func (a *api) disableMetricsServer(ctx context.Context, tell func(orchestrator.Progress)) error {
	objs := metricsServerObjects("")
	apiSvcObj := objs[len(objs)-1]
	restObjs := objs[:len(objs)-1]

	apiSvcLive, err := a.live(ctx, apiSvcObj)
	if err != nil {
		return err
	}
	apiSvcOwned := apiSvcLive != nil && ownedByFeature(apiSvcLive, metricsServerName)
	before, hasRecord, err := a.readMetricsServerRecord(ctx)
	if err != nil {
		return err
	}

	present := apiSvcOwned || hasRecord
	if !present {
		for _, o := range restObjs {
			live, err := a.live(ctx, o)
			if err != nil {
				return err
			}
			if live != nil && ownedByFeature(live, metricsServerName) {
				present = true
				break
			}
		}
	}
	if !present {
		return nil
	}

	tell(orchestrator.Progress{Step: orchestrator.Removing})
	t := &items{tell: tell, step: orchestrator.Removing, gone: "removed"}

	if apiSvcOwned {
		t.are(item{name: metricsAPIServiceName, state: "removing"})
		deletedUID := apiSvcLive.GetUID()
		if err := a.deleteObjectByUID(ctx, apiSvcObj, deletedUID); err != nil {
			t.fail()
			return fmt.Errorf("removing %s: %w", metricsAPIServiceName, err)
		}
		err := poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
			live, err := a.dynamic.Resource(apiServices).Get(ctx, metricsAPIServiceName, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			if err != nil {
				return false, fmt.Errorf("waiting for %s removal: %w", metricsAPIServiceName, err)
			}
			if live.GetUID() != deletedUID {
				return false, fmt.Errorf("%s was recreated while removing", metricsAPIServiceName)
			}
			t.are(item{name: metricsAPIServiceName, state: "waiting for removal"})
			return false, nil
		})
		if err != nil {
			t.fail()
			if errors.Is(err, errNotInTime) {
				return fmt.Errorf("%s wasn't removed in time", metricsAPIServiceName)
			}
			return err
		}
		t.are(item{name: metricsAPIServiceName, state: "removed", done: true})
	}

	t.are(item{name: metricsServerName, state: "removing"})
	handled := []clusterEntry{clusterEntryOf(apiSvcObj)}
	for i := len(restObjs) - 1; i >= 0; i-- {
		o := restObjs[i]
		handled = append(handled, clusterEntryOf(o))
		if err := a.deleteOwnedFeatureObject(ctx, o, metricsServerName); err != nil {
			t.fail()
			return fmt.Errorf("removing %s: %w", kindAndName(o), err)
		}
	}
	for _, entry := range before {
		if hasClusterEntry(handled, entry) {
			continue
		}
		if err := a.deleteRecordedCluster(ctx, entry); err != nil {
			t.fail()
			return fmt.Errorf("removing %s: %w", entry.String(), err)
		}
	}
	if hasRecord {
		rec := metricsServerRecordObject(nil)
		if err := a.deleteOwnedFeatureObject(ctx, rec, metricsServerName); err != nil {
			t.fail()
			return fmt.Errorf("removing %s record: %w", metricsServerName, err)
		}
	}
	t.are(item{name: metricsServerName, state: "removed", done: true})
	return nil
}

func refuseClusterTerminating(live *unstructured.Unstructured) error {
	if live.GetDeletionTimestamp() == nil {
		return nil
	}
	return fmt.Errorf("%s %w; retry once it is gone", kindAndName(live), errObjectTerminating)
}

func refuseForeignOrTerminating(owned func(metav1.Object) bool) func(*unstructured.Unstructured) error {
	return func(live *unstructured.Unstructured) error {
		if err := refuseClusterTerminating(live); err != nil {
			return err
		}
		if !owned(live) {
			return fmt.Errorf("%s already exists and is not managed by moostack", kindAndName(live))
		}
		return nil
	}
}

func (a *api) preflightOwnedClusterObjects(ctx context.Context, objs []*unstructured.Unstructured, check func(*unstructured.Unstructured) error) error {
	for _, o := range objs {
		live, err := a.live(ctx, o)
		if err != nil {
			return err
		}
		if live == nil {
			continue
		}
		if err := check(live); err != nil {
			return err
		}
	}
	return nil
}

type clusterEntry struct {
	gk        schema.GroupKind
	namespace string
	name      string
}

func (e clusterEntry) String() string {
	return e.gk.String() + "/" + e.namespace + "/" + e.name
}

func (e clusterEntry) equal(other clusterEntry) bool {
	return e.name == other.name && e.namespace == other.namespace && strings.EqualFold(e.gk.String(), other.gk.String())
}

func clusterEntryOf(o *unstructured.Unstructured) clusterEntry {
	return clusterEntry{
		gk:        o.GroupVersionKind().GroupKind(),
		namespace: o.GetNamespace(),
		name:      o.GetName(),
	}
}

func hasClusterEntry(entries []clusterEntry, entry clusterEntry) bool {
	return slices.ContainsFunc(entries, entry.equal)
}

func unionClusterEntries(entries, more []clusterEntry) []clusterEntry {
	all := slices.Clone(entries)
	for _, entry := range more {
		if !hasClusterEntry(all, entry) {
			all = append(all, entry)
		}
	}
	return all
}

func parseClusterEntry(line string) (clusterEntry, bool) {
	kind, rest, ok := strings.Cut(line, "/")
	if !ok || kind == "" {
		return clusterEntry{}, false
	}
	ns, name, ok := strings.Cut(rest, "/")
	if !ok || name == "" || len(path.IsValidPathSegmentName(name)) > 0 {
		return clusterEntry{}, false
	}
	if ns != "" && len(path.IsValidPathSegmentName(ns)) > 0 {
		return clusterEntry{}, false
	}
	return clusterEntry{gk: schema.ParseGroupKind(kind), namespace: ns, name: name}, true
}

func metricsServerRecordObject(entries []clusterEntry) *unstructured.Unstructured {
	lines := make([]string, 0, len(entries))
	for _, e := range entries {
		lines = append(lines, e.String())
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      metricsServerStateName,
			"namespace": systemNamespace,
			"labels":    featureLabels(partMetricsServer, metricsServerName),
		},
		"data": map[string]any{
			"objects": strings.Join(lines, "\n"),
		},
	}}
}

func (a *api) readMetricsServerRecord(ctx context.Context) ([]clusterEntry, bool, error) {
	cm, err := a.client.CoreV1().ConfigMaps(systemNamespace).Get(ctx, metricsServerStateName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading %s record: %w", metricsServerName, err)
	}
	if !ownedByFeature(cm, metricsServerName) {
		return nil, false, nil
	}
	var entries []clusterEntry
	for _, line := range strings.Split(cm.Data["objects"], "\n") {
		if entry, ok := parseClusterEntry(line); ok {
			entries = append(entries, entry)
		}
	}
	return entries, true, nil
}

func (a *api) writeMetricsServerRecord(ctx context.Context, entries []clusterEntry) error {
	return a.put(ctx, metricsServerRecordObject(entries), refuseForeignOrTerminating(func(live metav1.Object) bool {
		return ownedByFeature(live, metricsServerName)
	}))
}

func (a *api) deleteObjectByUID(ctx context.Context, o *unstructured.Unstructured, uid types.UID) error {
	r, err := a.resource(ctx, o)
	if err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	err = r.Delete(ctx, o.GetName(), metav1.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(uid)),
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (a *api) deleteLiveObject(ctx context.Context, r dynamic.ResourceInterface, name string, owned func(metav1.Object) bool) error {
	live, err := r.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if owned != nil && !owned(live) {
		return nil
	}
	err = r.Delete(ctx, name, metav1.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(live.GetUID())),
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if apierrors.IsConflict(err) {
		if _, gerr := r.Get(ctx, name, metav1.GetOptions{}); apierrors.IsNotFound(gerr) {
			return nil
		}
	}
	return err
}

func (a *api) deleteOwnedFeatureObject(ctx context.Context, o *unstructured.Unstructured, feature string) error {
	r, err := a.resource(ctx, o)
	if err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	return a.deleteLiveObject(ctx, r, o.GetName(), func(live metav1.Object) bool {
		return ownedByFeature(live, feature)
	})
}

func (a *api) deleteRecordedCluster(ctx context.Context, entry clusterEntry) error {
	return a.deleteRecordedOwned(ctx, entry, func(live metav1.Object) bool {
		return ownedByFeature(live, metricsServerName)
	})
}

func (a *api) deleteRecordedOwned(ctx context.Context, entry clusterEntry, owned func(metav1.Object) bool) error {
	mapping, err := a.mapping(ctx, entry.gk)
	if meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var r dynamic.ResourceInterface = a.dynamic.Resource(mapping.Resource)
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		if entry.namespace == "" {
			return nil
		}
		r = a.dynamic.Resource(mapping.Resource).Namespace(entry.namespace)
	}
	return a.deleteLiveObject(ctx, r, entry.name, owned)
}

func metricsServerObjects(version string) []*unstructured.Unstructured {
	labels := func() map[string]any {
		return versionedFeatureLabels(partMetricsServer, metricsServerName, version)
	}
	aggLabels := metricsServerAggregatedRoleLabels(version)
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ServiceAccount",
			"metadata": map[string]any{
				"name":      metricsServerName,
				"namespace": metricsServerNamespace,
				"labels":    labels(),
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRole",
			"metadata": map[string]any{
				"name":   metricsServerAggregatedRole,
				"labels": aggLabels,
			},
			"rules": []any{
				map[string]any{
					"apiGroups": []any{"metrics.k8s.io"},
					"resources": []any{"pods", "nodes"},
					"verbs":     []any{"get", "list", "watch"},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRole",
			"metadata": map[string]any{
				"name":   metricsServerClusterRole,
				"labels": labels(),
			},
			"rules": []any{
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"nodes/metrics"},
					"verbs":     []any{"get"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"pods", "nodes"},
					"verbs":     []any{"get", "list", "watch"},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "RoleBinding",
			"metadata": map[string]any{
				"name":      metricsServerAuthReaderRole,
				"namespace": metricsServerNamespace,
				"labels":    labels(),
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "Role",
				"name":     extensionAPIServerAuthReader,
			},
			"subjects": []any{
				map[string]any{
					"kind":      "ServiceAccount",
					"name":      metricsServerName,
					"namespace": metricsServerNamespace,
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRoleBinding",
			"metadata": map[string]any{
				"name":   metricsServerAuthDelegatorRole,
				"labels": labels(),
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "ClusterRole",
				"name":     systemAuthDelegatorRole,
			},
			"subjects": []any{
				map[string]any{
					"kind":      "ServiceAccount",
					"name":      metricsServerName,
					"namespace": metricsServerNamespace,
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRoleBinding",
			"metadata": map[string]any{
				"name":   metricsServerClusterRole,
				"labels": labels(),
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "ClusterRole",
				"name":     metricsServerClusterRole,
			},
			"subjects": []any{
				map[string]any{
					"kind":      "ServiceAccount",
					"name":      metricsServerName,
					"namespace": metricsServerNamespace,
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Service",
			"metadata": map[string]any{
				"name":      metricsServerName,
				"namespace": metricsServerNamespace,
				"labels":    labels(),
			},
			"spec": map[string]any{
				"ports": []any{
					map[string]any{
						"name":       "https",
						"port":       int64(443),
						"protocol":   "TCP",
						"targetPort": "https",
					},
				},
				"selector": metricsServerSelector(),
			},
		}},
		{Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      metricsServerName,
				"namespace": metricsServerNamespace,
				"labels":    labels(),
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"selector": map[string]any{
					"matchLabels": metricsServerSelector(),
				},
				"strategy": map[string]any{
					"type": "RollingUpdate",
					"rollingUpdate": map[string]any{
						"maxUnavailable": int64(0),
					},
				},
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": labels(),
					},
					"spec": map[string]any{
						"serviceAccountName": metricsServerName,
						"priorityClassName":  "system-node-critical",
						"nodeSelector": map[string]any{
							osLabel: "linux",
						},
						"securityContext": map[string]any{
							"runAsNonRoot": true,
							"runAsUser":    int64(1000),
							"seccompProfile": map[string]any{
								"type": "RuntimeDefault",
							},
						},
						"containers": []any{
							map[string]any{
								"name":            metricsServerName,
								"image":           metricsServerImage(version),
								"imagePullPolicy": "IfNotPresent",
								"args": []any{
									"--cert-dir=/tmp",
									"--secure-port=4443",
									"--kubelet-preferred-address-types=InternalIP,ExternalIP,Hostname",
									"--kubelet-use-node-status-port",
									"--metric-resolution=15s",
								},
								"ports": []any{
									map[string]any{
										"name":          "https",
										"containerPort": int64(4443),
										"protocol":      "TCP",
									},
								},
								"livenessProbe": map[string]any{
									"failureThreshold": int64(3),
									"httpGet": map[string]any{
										"path":   "/livez",
										"port":   "https",
										"scheme": "HTTPS",
									},
									"periodSeconds": int64(10),
								},
								"readinessProbe": map[string]any{
									"failureThreshold":    int64(3),
									"initialDelaySeconds": int64(20),
									"httpGet": map[string]any{
										"path":   "/readyz",
										"port":   "https",
										"scheme": "HTTPS",
									},
									"periodSeconds": int64(10),
								},
								"resources": map[string]any{
									"requests": map[string]any{
										"cpu":    "100m",
										"memory": "70Mi",
									},
								},
								"securityContext": map[string]any{
									"allowPrivilegeEscalation": false,
									"capabilities": map[string]any{
										"drop": []any{"ALL"},
									},
									"readOnlyRootFilesystem": true,
									"runAsNonRoot":           true,
									"runAsUser":              int64(1000),
									"seccompProfile": map[string]any{
										"type": "RuntimeDefault",
									},
								},
								"volumeMounts": []any{
									map[string]any{
										"mountPath": "/tmp",
										"name":      "tmp-dir",
									},
								},
							},
						},
						"volumes": []any{
							map[string]any{
								"name":     "tmp-dir",
								"emptyDir": map[string]any{},
							},
						},
					},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "apiregistration.k8s.io/v1",
			"kind":       "APIService",
			"metadata": map[string]any{
				"name":   metricsAPIServiceName,
				"labels": labels(),
			},
			"spec": map[string]any{
				"group":                 "metrics.k8s.io",
				"groupPriorityMinimum":  int64(100),
				"insecureSkipTLSVerify": true,
				"service": map[string]any{
					"name":      metricsServerName,
					"namespace": metricsServerNamespace,
					"port":      int64(443),
				},
				"version":         "v1beta1",
				"versionPriority": int64(100),
			},
		}},
	}
}
