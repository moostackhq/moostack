package k3s

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
		MetricsServer:    true,
		StorageProviders: b.storageProviderSpecs(),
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
	b.hasClusterConfig = true
}

func (b *Backend) effectiveACME(ctx context.Context, a *api) (model.ACMEConfig, error) {
	b.mu.Lock()
	c, configured := b.cluster, b.hasClusterConfig
	b.mu.Unlock()
	if configured {
		return c.acmeConfig(), nil
	}
	if mainACME, ok, err := a.readIssuerACME(ctx, defaultIssuerName); err != nil || ok {
		return mainACME, err
	}
	addrACME, _, err := a.readIssuerACME(ctx, nodeAddressesName)
	return addrACME, err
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
	storageStates, err := a.readAllStorage(ctx, b.storageDrivers())
	if err != nil {
		return model.ClusterState{}, err
	}
	state := model.ClusterState{
		Storage: storageStates,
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

	execIncomplete, err := a.readAppExecAccessIncomplete(ctx)
	if err != nil {
		return model.ClusterState{}, err
	}
	state.AppExecAccessIncomplete = execIncomplete

	return state, nil
}

func (a *api) readAppExecAccessIncomplete(ctx context.Context) (bool, error) {
	cr, err := a.client.RbacV1().ClusterRoles().Get(ctx, appExecClusterRoleName, metav1.GetOptions{})
	if apierrors.IsForbidden(err) {
		return false, nil
	}
	if apierrors.IsNotFound(err) || (err == nil && cr.DeletionTimestamp != nil) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking app exec cluster role: %w", err)
	}
	apps, err := a.appNamespaces(ctx)
	if apierrors.IsForbidden(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("listing app namespaces: %w", err)
	}
	for nsName, space := range apps {
		if space.terminating {
			continue
		}
		rb, err := a.client.RbacV1().RoleBindings(nsName).Get(ctx, serverExecRoleBindingName, metav1.GetOptions{})
		if apierrors.IsForbidden(err) {
			return false, nil
		}
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("checking app exec binding in %s: %w", nsName, err)
		}
		if rb.DeletionTimestamp != nil {
			return true, nil
		}
	}
	return false, nil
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
	rec := a.objects()
	for _, target := range targets {
		obj := acmeIssuerObject(acme, target.name, target.profile)
		if err := rec.put(ctx, obj, putOptions{
			check:    refuseClusterTerminating,
			preApply: replaceClusterIssuerSpecIfNeeded,
		}); err != nil {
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

func needsReplaceClusterIssuerSpec(o, live *unstructured.Unstructured) bool {
	if o.GetKind() != "ClusterIssuer" || o.GetAPIVersion() != "cert-manager.io/v1" {
		return false
	}
	liveSpec, _, _ := unstructured.NestedMap(live.Object, "spec")
	_, wantSelfSigned, _ := unstructured.NestedFieldNoCopy(o.Object, "spec", "selfSigned")
	_, liveSelfSigned, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "selfSigned")
	_, liveACME, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "acme")
	if wantSelfSigned {
		return !liveSelfSigned || len(liveSpec) != 1
	}
	if !liveACME || len(liveSpec) != 1 {
		return true
	}
	wantEmail, _, _ := unstructured.NestedString(o.Object, "spec", "acme", "email")
	if wantEmail == "" {
		if _, hasEmail, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "acme", "email"); hasEmail {
			return true
		}
	}
	wantCA, _, _ := unstructured.NestedString(o.Object, "spec", "acme", "caBundle")
	if wantCA == "" {
		if _, hasCA, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "acme", "caBundle"); hasCA {
			return true
		}
	}
	return false
}

func replaceClusterIssuerSpecIfNeeded(ctx context.Context, r dynamic.ResourceInterface, o, live *unstructured.Unstructured, uid types.UID, rv string) (*unstructured.Unstructured, bool, error) {
	if !needsReplaceClusterIssuerSpec(o, live) {
		return nil, false, nil
	}
	body, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": string(uid)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": rv},
		{"op": "replace", "path": "/spec", "value": o.Object["spec"]},
	})
	if err != nil {
		return nil, true, err
	}
	patched, err := r.Patch(ctx, o.GetName(), types.JSONPatchType, body, metav1.PatchOptions{FieldManager: fieldManager + "-create"})
	return patched, true, err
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

func metricsServerRecordSpec() recordSpec {
	owned := func(live metav1.Object) bool {
		return ownedByFeature(live, metricsServerName)
	}
	return recordSpec{
		namespace: systemNamespace,
		name:      metricsServerStateName,
		labels:    featureLabels(partMetricsServer, metricsServerName),
		owned:     owned,
		check:     refuseForeignOrTerminating(owned),
		readLabel: metricsServerName + " record",
	}
}

func metricsServerRecordObject(entries []objectEntry) *unstructured.Unstructured {
	return recordObject(metricsServerRecordSpec(), entries)
}

func (a *api) enableMetricsServer(ctx context.Context, version string, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Applying})

	rec := a.objects()
	spec := metricsServerRecordSpec()
	before, _, _, err := rec.readRecord(ctx, spec)
	if err != nil {
		return err
	}
	objs := metricsServerObjects(version)
	planned := entriesOf(objs)
	if err := rec.preflight(ctx, append([]*unstructured.Unstructured{recordObject(spec, planned)}, objs...), spec.check); err != nil {
		return fmt.Errorf("applying %s: %w", metricsServerName, err)
	}
	if err := rec.writeRecord(ctx, spec, unionEntries(before, planned)); err != nil {
		return fmt.Errorf("recording %s objects: %w", metricsServerName, err)
	}
	for _, o := range objs {
		if err := rec.put(ctx, o, putOptions{check: spec.check}); err != nil {
			return fmt.Errorf("applying %s: %w", metricsServerName, err)
		}
	}
	if err := rec.pruneOwned(ctx, before, planned, spec.owned, func(_ objectEntry, err error) error {
		return fmt.Errorf("pruning %s: %w", metricsServerName, err)
	}); err != nil {
		return err
	}
	if err := rec.writeRecord(ctx, spec, planned); err != nil {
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
	rec := a.objects()
	spec := metricsServerRecordSpec()
	objs := metricsServerObjects("")
	apiSvcObj := objs[len(objs)-1]
	restObjs := objs[:len(objs)-1]

	apiSvcLive, err := rec.live(ctx, apiSvcObj)
	if err != nil {
		return err
	}
	apiSvcOwned := apiSvcLive != nil && spec.owned(apiSvcLive)
	before, _, hasRecord, err := rec.readRecord(ctx, spec)
	if err != nil {
		return err
	}

	present := apiSvcOwned || hasRecord
	if !present {
		for _, o := range restObjs {
			live, err := rec.live(ctx, o)
			if err != nil {
				return err
			}
			if live != nil && spec.owned(live) {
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
		if err := rec.deleteByUID(ctx, objectEntryOf(apiSvcObj), deletedUID, false); err != nil {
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
	recordObj := recordObject(spec, nil)
	handled := []objectEntry{objectEntryOf(apiSvcObj), objectEntryOf(recordObj)}
	for i := len(restObjs) - 1; i >= 0; i-- {
		o := restObjs[i]
		entry := objectEntryOf(o)
		handled = append(handled, entry)
		if err := rec.deleteOwned(ctx, entry, spec.owned); err != nil {
			t.fail()
			return fmt.Errorf("removing %s: %w", kindAndName(o), err)
		}
	}
	if err := rec.pruneOwned(ctx, before, handled, spec.owned, func(entry objectEntry, err error) error {
		return fmt.Errorf("removing %s: %w", entry.String(), err)
	}); err != nil {
		t.fail()
		return err
	}
	if hasRecord {
		if err := rec.deleteOwned(ctx, objectEntryOf(recordObj), spec.owned); err != nil {
			t.fail()
			return fmt.Errorf("removing %s record: %w", metricsServerName, err)
		}
	}
	t.are(item{name: metricsServerName, state: "removed", done: true})
	return nil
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
