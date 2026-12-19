package k3s

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type csiControllerKind int

const (
	csiControllerDeployment csiControllerKind = iota
	csiControllerStatefulSet
)

type storageTeardownStage struct {
	label           string
	objs            []*unstructured.Unstructured
	waitPodSelector string
}

type csiPlan struct {
	PartName           string
	CSIDriverName      string
	Namespace          string
	ControllerKind     csiControllerKind
	ControllerName     string
	ControllerSelector string
	DriverContainer    string
	NodeDaemonSetName  string
	NodeSelector       string
	SecretName         string
	CAConfigMapName    string
	CAHash             string
	StorageClasses     []*unstructured.Unstructured
	Objects            []*unstructured.Unstructured
	TeardownStages     []storageTeardownStage
}

type csiLiveSnapshot struct {
	ProviderObjects map[string]*unstructured.Unstructured
	StorageClasses  []storagev1.StorageClass
}

type storageDay0WorkloadRule struct {
	varName    string
	matchExpr  string
	validExpr  string
	validError string
}

type storageDay0Permissions struct {
	providerName              string
	staticClusterRoles        []*unstructured.Unstructured
	bindClusterRoleNames      []string
	kubeSystemServiceAccounts    []string
	kubeSystemConfigMaps         []string
	kubeSystemConfigMapCreateCEL []string
	kubeSystemSecretNames        []string
	kubeSystemSecretCreateCEL []string
	kubeSystemSecretDeleteCEL []string
	systemConfigMaps          []string
	csiDriverNames            []string
	clusterRoleBindingClauses []string
	kubeSystemWorkloads       []storageDay0WorkloadRule
	storageClassProvisioners  []string
}

type storageDay0PermissionProvider interface {
	Day0Permissions() storageDay0Permissions
}

type storageDriver interface {
	Spec() model.StorageProviderSpec
	ValidateProvider(cfg model.StorageProvider) error
	VerifyCredentials(ctx context.Context, host orchestrator.Host, cfg model.StorageProvider) error
	BuildCSIPlan(cfg model.StorageProvider) (csiPlan, error)
	InspectLive(snap csiLiveSnapshot) (version string, providerOpts map[string]string, backends []model.StorageBackendState, secretConsistent bool, imagesMatch bool)
}

var registeredStorageDrivers = []storageDriver{
	localStorageDriver{},
	hetznerStorageDriver{},
}

func (b *Backend) storageDrivers() []storageDriver {
	src := b.drivers
	if len(src) == 0 {
		src = registeredStorageDrivers
	}
	out := slices.Clone(src)
	slices.SortFunc(out, func(a, c storageDriver) int {
		return cmp.Compare(a.Spec().Name, c.Spec().Name)
	})
	return out
}

func (b *Backend) storageProviderSpecs() []model.StorageProviderSpec {
	drivers := b.storageDrivers()
	specs := make([]model.StorageProviderSpec, len(drivers))
	for i, d := range drivers {
		specs[i] = d.Spec().Clone()
	}
	return specs
}

func storageContentHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}

func newStorageProbeClient(host orchestrator.Host, serverName, caPEM string) (*http.Client, func(), error) {
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if caPEM != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(caPEM)) {
			return nil, nil, errors.New("contains no valid PEM certificates")
		}
		tlsCfg.RootCAs = pool
	}
	dial := (&net.Dialer{}).DialContext
	if host != nil {
		dial = func(ctx context.Context, _, addr string) (net.Conn, error) {
			return host.DialTCP(ctx, addr)
		}
	}
	transport := &http.Transport{
		TLSClientConfig:   tlsCfg,
		DialContext:       dial,
		DisableKeepAlives: true,
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, transport.CloseIdleConnections, nil
}

func redactStorageSecrets(msg string, creds map[string]string) string {
	vals := make([]string, 0, len(creds))
	for _, v := range creds {
		if v != "" {
			vals = append(vals, v)
		}
	}
	slices.SortFunc(vals, func(a, b string) int {
		if c := cmp.Compare(len(b), len(a)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	for _, v := range vals {
		msg = strings.ReplaceAll(msg, v, "<redacted>")
	}
	return msg
}

func validateStorageOptions(scope string, raw map[string]string, specs []model.StorageOptionSpec, parentOpts map[string]string) (map[string]string, error) {
	byName := make(map[string]model.StorageOptionSpec, len(specs))
	for _, sp := range specs {
		byName[sp.Name] = sp
	}
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		if _, ok := byName[k]; !ok {
			return nil, fmt.Errorf("%s: unknown option %q", scope, k)
		}
	}
	eff := map[string]string{}
	for _, sp := range specs {
		val := raw[sp.Name]
		if val == "" && sp.Default != "" {
			val = sp.Default
		}
		if err := sp.ValidateValue(val); err != nil {
			return nil, fmt.Errorf("%s: %w", scope, err)
		}
		if val != "" {
			eff[sp.Name] = val
		}
	}
	for _, sp := range specs {
		if sp.RequiresOption != "" && eff[sp.Name] != "" && eff[sp.RequiresOption] == "" && parentOpts[sp.RequiresOption] == "" {
			return nil, fmt.Errorf("%s: option %q requires %q", scope, sp.Name, sp.RequiresOption)
		}
	}
	if len(eff) == 0 {
		return nil, nil
	}
	return eff, nil
}

func placeholderCSIPlan(drv storageDriver) (csiPlan, error) {
	spec := drv.Spec()
	cfg := model.StorageProvider{
		Name:        spec.Name,
		Options:     map[string]string{},
		Credentials: map[string]string{},
		SecretHash:  "0000000000000000",
		Backends:    []model.StorageBackend{{Name: spec.Name, Options: map[string]string{}}},
	}
	if spec.Versioned {
		cfg.Version = "v0.0.0"
	}
	for _, opt := range spec.ProviderOptions {
		switch opt.Kind {
		case model.StorageOptionURL:
			cfg.Options[opt.Name] = "https://placeholder.invalid"
		case model.StorageOptionPEM:
			cfg.Options[opt.Name] = "placeholder"
		case model.StorageOptionEnum:
			if opt.Default != "" {
				cfg.Options[opt.Name] = opt.Default
			} else if len(opt.Allowed) > 0 {
				cfg.Options[opt.Name] = opt.Allowed[0]
			}
		default:
			if opt.Default != "" {
				cfg.Options[opt.Name] = opt.Default
			} else if opt.Required {
				cfg.Options[opt.Name] = "placeholder"
			}
		}
	}
	for _, opt := range spec.BackendOptions {
		if opt.Default != "" {
			cfg.Backends[0].Options[opt.Name] = opt.Default
		} else if len(opt.Allowed) > 0 {
			cfg.Backends[0].Options[opt.Name] = opt.Allowed[0]
		} else if opt.Required {
			cfg.Backends[0].Options[opt.Name] = "placeholder"
		}
	}
	for _, cred := range spec.Credentials {
		cfg.Credentials[cred.Name] = "placeholder"
	}
	return drv.BuildCSIPlan(cfg)
}

func (b *Backend) ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.reconcileStorage(ctx, want, tell))
}

type storageCredentialReader interface {
	ExtractCredentials(sec *corev1.Secret) map[string]string
}

func (b *Backend) StorageCredentials(ctx context.Context, provider string) (map[string]string, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	creds, err := b.storageCredentials(ctx, provider)
	return creds, causeIfEnded(ctx, err)
}

func (b *Backend) storageCredentials(ctx context.Context, provider string) (map[string]string, error) {
	var drv storageDriver
	for _, d := range b.storageDrivers() {
		if d.Spec().Name == provider {
			drv = d
			break
		}
	}
	if provider == "" || drv == nil {
		return nil, fmt.Errorf("storage provider %q isn't supported", provider)
	}
	spec := drv.Spec()
	if spec.BuiltIn || len(spec.Credentials) == 0 {
		return nil, nil
	}
	plan, err := placeholderCSIPlan(drv)
	if err != nil {
		return nil, err
	}
	if plan.SecretName == "" {
		return nil, nil
	}
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	sec, err := a.client.CoreV1().Secrets(plan.Namespace).Get(ctx, plan.SecretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading %s storage credentials: %w", provider, err)
	}
	if sec.DeletionTimestamp != nil || !ownedByStorage(sec, provider) {
		return nil, nil
	}
	if cr, ok := drv.(storageCredentialReader); ok {
		return cr.ExtractCredentials(sec), nil
	}
	out := make(map[string]string, len(spec.Credentials))
	for _, cs := range spec.Credentials {
		if val := string(sec.Data[cs.Name]); val != "" {
			out[cs.Name] = val
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func (b *Backend) reconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error {
	drivers := b.storageDrivers()
	drvByName := make(map[string]storageDriver, len(drivers))
	builtInNames := map[string]bool{}
	for _, d := range drivers {
		sp := d.Spec()
		drvByName[sp.Name] = d
		if sp.BuiltIn {
			builtInNames[sp.Name] = true
		}
	}

	desired := map[string]model.StorageProvider{}
	seenProviders := map[string]bool{}
	seenBackends := map[string]bool{}
	for _, rawProv := range want.Providers {
		drv, ok := drvByName[rawProv.Name]
		if rawProv.Name == "" || !ok {
			return fmt.Errorf("storage provider %q isn't supported", rawProv.Name)
		}
		if seenProviders[rawProv.Name] {
			return fmt.Errorf("storage provider %q is listed more than once", rawProv.Name)
		}
		seenProviders[rawProv.Name] = true
		sp := drv.Spec()
		p := rawProv.Clone()
		if sp.BuiltIn {
			if err := drv.ValidateProvider(p); err != nil {
				return err
			}
			continue
		}
		if sp.Versioned {
			if !model.IsOCITag(p.Version) {
				return fmt.Errorf("storage provider %q version %q is invalid", p.Name, p.Version)
			}
		} else if p.Version != "" {
			return fmt.Errorf("storage provider %q does not accept a version", p.Name)
		}
		effProvOpts, err := validateStorageOptions("storage provider "+p.Name, p.Options, sp.ProviderOptions, nil)
		if err != nil {
			return err
		}
		p.Options = effProvOpts

		credSpecs := make(map[string]model.StorageCredentialSpec, len(sp.Credentials))
		for _, cs := range sp.Credentials {
			credSpecs[cs.Name] = cs
		}
		for _, k := range slices.Sorted(maps.Keys(p.Credentials)) {
			if _, ok := credSpecs[k]; !ok {
				return fmt.Errorf("storage provider %q: unknown credential %q", p.Name, k)
			}
		}
		for _, cs := range sp.Credentials {
			if cs.Required && p.Credentials[cs.Name] == "" {
				return fmt.Errorf("storage provider %q requires credential %q", p.Name, cs.Name)
			}
		}
		wantHash := model.StorageSecretHash(p.Credentials)
		if p.SecretHash != "" && p.SecretHash != wantHash {
			return fmt.Errorf("storage provider %q secret hash does not match credentials", p.Name)
		}
		p.SecretHash = wantHash
		if len(p.Backends) == 0 {
			return fmt.Errorf("storage provider %q must declare at least one backend", p.Name)
		}
		for i, bk := range p.Backends {
			if err := model.CheckName(bk.Name); err != nil {
				return fmt.Errorf("storage provider %q backend %q: %w", p.Name, bk.Name, err)
			}
			if builtInNames[bk.Name] || bk.Name == localStorageBackend || bk.Name == localStorageClass {
				return fmt.Errorf("storage backend name %q is reserved", bk.Name)
			}
			if seenBackends[bk.Name] {
				return fmt.Errorf("storage backend %q is declared more than once", bk.Name)
			}
			seenBackends[bk.Name] = true
			effBOpts, err := validateStorageOptions("storage backend "+bk.Name, bk.Options, sp.BackendOptions, p.Options)
			if err != nil {
				return err
			}
			p.Backends[i].Options = effBOpts
		}
		slices.SortFunc(p.Backends, func(x, y model.StorageBackend) int {
			return cmp.Compare(x.Name, y.Name)
		})
		if err := drv.ValidateProvider(p); err != nil {
			return err
		}
		desired[p.Name] = p
	}

	if want.Default != "" && !builtInNames[want.Default] && !seenBackends[want.Default] {
		return fmt.Errorf("default storage backend %q isn't configured", want.Default)
	}

	a, err := b.connect(ctx)
	if err != nil {
		return err
	}

	var toRemove []string
	for _, drv := range drivers {
		sp := drv.Spec()
		if sp.BuiltIn {
			continue
		}
		st, present, err := a.readCSIProviderStorage(ctx, drv)
		if err != nil {
			return err
		}
		wantProv, keep := desired[sp.Name]
		if !keep {
			if present && len(st.InUseBy) > 0 {
				return fmt.Errorf("storage provider %q is still in use by %s; remove those volumes first", sp.Name, strings.Join(st.InUseBy, ", "))
			}
			toRemove = append(toRemove, sp.Name)
			continue
		}
		if !present {
			continue
		}
		wantBackends := map[string]bool{}
		for _, bk := range wantProv.Backends {
			wantBackends[bk.Name] = true
		}
		for _, lb := range st.Backends {
			if wantBackends[lb.Name] {
				continue
			}
			if len(lb.InUseBy) > 0 {
				return fmt.Errorf("storage backend %q is still in use by %s; remove those volumes first", lb.Name, strings.Join(lb.InUseBy, ", "))
			}
		}
	}

	toApply := slices.Sorted(maps.Keys(desired))
	slices.Sort(toRemove)

	rec := a.objects()
	plans := make(map[string]csiPlan, len(toApply))
	plannedEntries := make(map[string][]objectEntry, len(toApply))
	for _, name := range toApply {
		plan, err := drvByName[name].BuildCSIPlan(desired[name])
		if err != nil {
			return err
		}
		planned := entriesOf(plan.Objects)
		spec := storageRecordSpec(plan.PartName, name)
		recordObj := recordObject(spec, planned)
		if err := rec.preflight(ctx, append([]*unstructured.Unstructured{recordObj}, plan.Objects...), spec.check); err != nil {
			return err
		}
		plans[name] = plan
		plannedEntries[name] = planned
	}

	if len(toApply) > 0 {
		tell(orchestrator.Progress{Step: orchestrator.Applying})

		b.mu.Lock()
		host := b.host
		b.mu.Unlock()
		for _, name := range toApply {
			itemName := "storage/" + name
			tell(orchestrator.Progress{Step: orchestrator.Applying, Item: itemName, State: "verifying credentials"})
			if err := drvByName[name].VerifyCredentials(ctx, host, desired[name]); err != nil {
				tell(orchestrator.Progress{Step: orchestrator.Applying, Item: itemName, State: "verifying credentials", Outcome: orchestrator.Failed})
				return err
			}
			tell(orchestrator.Progress{Step: orchestrator.Applying, Item: itemName, State: "verified", Outcome: orchestrator.Done})
		}

		for _, name := range toApply {
			if err := a.applyCSIProvider(ctx, name, plans[name], plannedEntries[name], drivers, tell); err != nil {
				return err
			}
		}

		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
		t := &items{tell: tell, step: orchestrator.WaitingForReady}
		for _, name := range toApply {
			if err := a.waitCSIProviderReady(ctx, name, desired[name], plans[name], t); err != nil {
				t.fail()
				return err
			}
		}
	}

	if len(toRemove) > 0 {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		removingStarted := false
		var t *items
		startRemoving := func() *items {
			if !removingStarted {
				removingStarted = true
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				t = &items{tell: tell, step: orchestrator.Removing, gone: "removed"}
			}
			return t
		}
		for _, name := range toRemove {
			if err := a.disableCSIProvider(ctx, drvByName[name], drivers, startRemoving); err != nil {
				return err
			}
		}
	}

	return nil
}

func (a *api) readAllStorage(ctx context.Context, drivers []storageDriver) ([]model.StorageProviderState, error) {
	var out []model.StorageProviderState
	for _, drv := range drivers {
		sp := drv.Spec()
		if sp.BuiltIn {
			out = append(out, model.StorageProviderState{
				Name:  sp.Name,
				Ready: true,
				Backends: []model.StorageBackendState{
					{Name: sp.Name, Ready: true},
				},
			})
			continue
		}
		st, present, err := a.readCSIProviderStorage(ctx, drv)
		if err != nil {
			return nil, err
		}
		if present {
			out = append(out, st)
		}
	}
	slices.SortFunc(out, func(x, y model.StorageProviderState) int {
		return cmp.Compare(x.Name, y.Name)
	})
	return out, nil
}

func toUnstructuredObject(v any) (*unstructured.Unstructured, error) {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(v)
	if err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: m}, nil
}

func (a *api) addRecordedOwnedSCNames(ctx context.Context, provider string, recorded []objectEntry, ownedSCNames map[string]bool) error {
	for _, entry := range recorded {
		if entry.namespace != "" || !entry.isKind("storage.k8s.io", "StorageClass") || ownedSCNames[entry.name] {
			continue
		}
		liveSC, err := a.client.StorageV1().StorageClasses().Get(ctx, entry.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			ownedSCNames[entry.name] = true
			continue
		}
		if err != nil {
			return fmt.Errorf("reading %s StorageClass: %w", entry.name, err)
		}
		if ownedByStorage(liveSC, provider) {
			ownedSCNames[entry.name] = true
		}
	}
	return nil
}

func (a *api) readCSIProviderStorage(ctx context.Context, drv storageDriver) (model.StorageProviderState, bool, error) {
	spec := drv.Spec()
	provider := spec.Name
	plan, err := placeholderCSIPlan(drv)
	if err != nil {
		return model.StorageProviderState{}, false, err
	}

	scList, err := a.client.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{
		LabelSelector: storageProviderSelectorString(provider),
	})
	if err != nil {
		return model.StorageProviderState{}, false, fmt.Errorf("listing %s StorageClasses: %w", provider, err)
	}
	var ownedSCs []storagev1.StorageClass
	ownedSCNames := map[string]bool{}
	for _, sc := range scList.Items {
		if sc.DeletionTimestamp == nil && ownedByStorage(&sc, provider) {
			ownedSCs = append(ownedSCs, sc)
			ownedSCNames[sc.Name] = true
		}
	}
	slices.SortFunc(ownedSCs, func(x, y storagev1.StorageClass) int {
		return cmp.Compare(x.Name, y.Name)
	})

	recordedEntries, _, hasRecord, err := a.objects().readRecord(ctx, storageRecordSpec(plan.PartName, provider))
	if err != nil {
		return model.StorageProviderState{}, false, err
	}
	if err := a.addRecordedOwnedSCNames(ctx, provider, recordedEntries, ownedSCNames); err != nil {
		return model.StorageProviderState{}, false, err
	}

	perBackendInUse, providerInUse, err := a.csiVolumesInUse(ctx, ownedSCNames, plan.CSIDriverName)
	if err != nil {
		return model.StorageProviderState{}, false, err
	}

	providerObjs := map[string]*unstructured.Unstructured{}

	csiDrv, drvErr := a.client.StorageV1().CSIDrivers().Get(ctx, plan.CSIDriverName, metav1.GetOptions{})
	if drvErr != nil && !apierrors.IsNotFound(drvErr) {
		return model.StorageProviderState{}, false, fmt.Errorf("reading %s CSIDriver: %w", plan.CSIDriverName, drvErr)
	}
	hasDriver := drvErr == nil && csiDrv.DeletionTimestamp == nil && ownedByStorage(csiDrv, provider)
	if hasDriver {
		if u, convErr := toUnstructuredObject(csiDrv); convErr == nil {
			providerObjs["CSIDriver/"+plan.CSIDriverName] = u
		}
	}

	hasSecret := false
	secretForbidden := false
	var secHash string
	if plan.SecretName != "" {
		sec, secErr := a.client.CoreV1().Secrets(plan.Namespace).Get(ctx, plan.SecretName, metav1.GetOptions{})
		if apierrors.IsForbidden(secErr) {
			secretForbidden = true
		} else if secErr != nil && !apierrors.IsNotFound(secErr) {
			return model.StorageProviderState{}, false, fmt.Errorf("reading %s secret: %w", plan.SecretName, secErr)
		}
		hasSecret = secErr == nil && sec.DeletionTimestamp == nil && ownedByStorage(sec, provider)
		if hasSecret {
			secHash = sec.Annotations[secretHashAnnotation]
			if u, convErr := toUnstructuredObject(sec); convErr == nil {
				providerObjs["Secret/"+plan.SecretName] = u
			}
		}
	}

	hasCA := false
	if plan.CAConfigMapName != "" {
		caCM, caErr := a.client.CoreV1().ConfigMaps(plan.Namespace).Get(ctx, plan.CAConfigMapName, metav1.GetOptions{})
		if caErr != nil && !apierrors.IsNotFound(caErr) {
			return model.StorageProviderState{}, false, fmt.Errorf("reading %s ConfigMap: %w", plan.CAConfigMapName, caErr)
		}
		hasCA = caErr == nil && caCM.DeletionTimestamp == nil && ownedByStorage(caCM, provider)
		if hasCA {
			if u, convErr := toUnstructuredObject(caCM); convErr == nil {
				providerObjs["ConfigMap/"+plan.CAConfigMapName] = u
			}
		}
	}

	hasController := false
	controllerReady := false
	var podHash, podCAHash string
	switch plan.ControllerKind {
	case csiControllerStatefulSet:
		sts, stsErr := a.client.AppsV1().StatefulSets(plan.Namespace).Get(ctx, plan.ControllerName, metav1.GetOptions{})
		if stsErr != nil && !apierrors.IsNotFound(stsErr) {
			return model.StorageProviderState{}, false, fmt.Errorf("reading %s statefulset: %w", plan.ControllerName, stsErr)
		}
		hasController = stsErr == nil && sts.DeletionTimestamp == nil && ownedByStorage(sts, provider)
		if hasController {
			if u, convErr := toUnstructuredObject(sts); convErr == nil {
				providerObjs["StatefulSet/"+plan.ControllerName] = u
			}
			podHash = sts.Spec.Template.Annotations[secretHashAnnotation]
			podCAHash = sts.Spec.Template.Annotations[caHashAnnotation]
			if statefulSetReady(*sts) {
				stale, staleErr := a.hasStaleCSIControllerPods(ctx, provider, plan, podHash, podCAHash)
				if staleErr != nil {
					return model.StorageProviderState{}, false, staleErr
				}
				controllerReady = !stale
			}
		}
	default:
		dep, depErr := a.client.AppsV1().Deployments(plan.Namespace).Get(ctx, plan.ControllerName, metav1.GetOptions{})
		if depErr != nil && !apierrors.IsNotFound(depErr) {
			return model.StorageProviderState{}, false, fmt.Errorf("reading %s deployment: %w", plan.ControllerName, depErr)
		}
		hasController = depErr == nil && dep.DeletionTimestamp == nil && ownedByStorage(dep, provider)
		if hasController {
			if u, convErr := toUnstructuredObject(dep); convErr == nil {
				providerObjs["Deployment/"+plan.ControllerName] = u
			}
			podHash = dep.Spec.Template.Annotations[secretHashAnnotation]
			podCAHash = dep.Spec.Template.Annotations[caHashAnnotation]
			waiting, rollErr := deploymentRollingOut(*dep)
			if rollErr == nil && waiting == "" && dep.Status.AvailableReplicas >= 1 {
				stale, staleErr := a.hasStaleCSIControllerPods(ctx, provider, plan, podHash, podCAHash)
				if staleErr != nil {
					return model.StorageProviderState{}, false, staleErr
				}
				controllerReady = !stale
			}
		}
	}

	hasDS := false
	nodeReady := false
	if plan.NodeDaemonSetName != "" {
		ds, dsErr := a.client.AppsV1().DaemonSets(plan.Namespace).Get(ctx, plan.NodeDaemonSetName, metav1.GetOptions{})
		if dsErr != nil && !apierrors.IsNotFound(dsErr) {
			return model.StorageProviderState{}, false, fmt.Errorf("reading %s daemonset: %w", plan.NodeDaemonSetName, dsErr)
		}
		hasDS = dsErr == nil && ds.DeletionTimestamp == nil && ownedByStorage(ds, provider)
		if hasDS {
			if u, convErr := toUnstructuredObject(ds); convErr == nil {
				providerObjs["DaemonSet/"+plan.NodeDaemonSetName] = u
			}
			nodeReady = daemonSetReady(*ds)
		}
	} else {
		nodeReady = true
	}

	present := len(ownedSCs) > 0 || hasDriver || hasSecret || hasCA || hasController || hasDS || hasRecord || len(providerInUse) > 0
	if !present {
		return model.StorageProviderState{}, false, nil
	}

	version, providerOpts, backends, secretConsistent, imagesMatch := drv.InspectLive(csiLiveSnapshot{
		ProviderObjects: providerObjs,
		StorageClasses:  ownedSCs,
	})

	wantCAHash := ""
	if caPEM := providerOpts["ca"]; caPEM != "" {
		wantCAHash = storageContentHash(caPEM)
	}
	caConsistent := (hasCA && wantCAHash != "" && podCAHash == wantCAHash) || (!hasCA && podCAHash == "")

	effectiveSecretHash := ""
	if plan.SecretName == "" {
		secretConsistent = true
	} else if secretForbidden && hasController && podHash != "" {
		secretConsistent = true
		effectiveSecretHash = podHash
	} else if secretConsistent && hasController && secHash != "" && secHash == podHash {
		effectiveSecretHash = secHash
	}

	secretReady := plan.SecretName == "" || (secretConsistent && effectiveSecretHash != "")
	providerReady := len(ownedSCs) > 0 && hasDriver && secretReady && caConsistent && controllerReady && nodeReady && imagesMatch

	for i := range backends {
		backends[i].Ready = backends[i].Ready && providerReady
		backends[i].InUseBy = perBackendInUse[backends[i].Name]
	}
	slices.SortFunc(backends, func(x, y model.StorageBackendState) int {
		return cmp.Compare(x.Name, y.Name)
	})

	st := model.StorageProviderState{
		Name:       provider,
		Version:    version,
		Options:    providerOpts,
		SecretHash: effectiveSecretHash,
		Ready:      providerReady,
		InUseBy:    providerInUse,
		Backends:   backends,
	}
	return st, true, nil
}

func containersMatchImages(containers []corev1.Container, want map[string]string) bool {
	seen := make(map[string]bool, len(want))
	for _, c := range containers {
		img, ok := want[c.Name]
		if ok && c.Image == img {
			seen[c.Name] = true
		}
	}
	return len(seen) == len(want)
}

func daemonSetReady(ds appsv1.DaemonSet) bool {
	if ds.DeletionTimestamp != nil {
		return false
	}
	if ds.Status.ObservedGeneration < ds.Generation {
		return false
	}
	if ds.Status.DesiredNumberScheduled <= 0 {
		return false
	}
	return ds.Status.UpdatedNumberScheduled >= ds.Status.DesiredNumberScheduled &&
		ds.Status.NumberReady >= ds.Status.DesiredNumberScheduled
}

func statefulSetReady(sts appsv1.StatefulSet) bool {
	if sts.DeletionTimestamp != nil {
		return false
	}
	if sts.Status.ObservedGeneration < sts.Generation {
		return false
	}
	want := int32(1)
	if sts.Spec.Replicas != nil {
		want = *sts.Spec.Replicas
	}
	if want <= 0 {
		return false
	}
	if sts.Status.UpdateRevision != sts.Status.CurrentRevision {
		return false
	}
	return sts.Status.UpdatedReplicas >= want && sts.Status.ReadyReplicas >= want
}

func (a *api) pvcInUseRef(ctx context.Context, pvc corev1.PersistentVolumeClaim, appNS *map[string]appSpace) string {
	proj := pvc.Labels[projectLabel]
	env := pvc.Labels[environmentLabel]
	app := pvc.Labels[appLabel]
	if proj == "" || env == "" || app == "" {
		if *appNS == nil {
			if spaces, nsErr := a.appNamespaces(ctx); nsErr == nil {
				*appNS = spaces
			} else {
				*appNS = map[string]appSpace{}
			}
		}
		if space, ok := (*appNS)[pvc.Namespace]; ok && (app == "" || app == space.ref.Name) {
			proj, env, app = space.ref.Project, space.ref.Environment, space.ref.Name
		}
	}
	if proj != "" && env != "" && app != "" {
		return proj + "/" + env + "/" + app + "/" + pvc.Name
	}
	return pvc.Namespace + "/" + pvc.Name
}

func (a *api) pvcsUsingStorageClass(ctx context.Context, scName string) ([]string, error) {
	list, err := a.client.CoreV1().PersistentVolumeClaims(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing persistent volume claims: %w", err)
	}
	var inUse []string
	var appNS map[string]appSpace
	for _, pvc := range list.Items {
		if sc, _ := pvcStorageClass(pvc); sc != scName {
			continue
		}
		inUse = append(inUse, a.pvcInUseRef(ctx, pvc, &appNS))
	}
	slices.Sort(inUse)
	return inUse, nil
}

func (a *api) csiVolumesInUse(ctx context.Context, ownedSCNames map[string]bool, csiDriverName string) (map[string][]string, []string, error) {
	list, err := a.client.CoreV1().PersistentVolumeClaims(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("listing persistent volume claims: %w", err)
	}
	perBackend := map[string][]string{}
	var providerInUse []string
	var appNS map[string]appSpace
	boundPVs := map[string]bool{}
	for _, pvc := range list.Items {
		scName, _ := pvcStorageClass(pvc)
		if !ownedSCNames[scName] {
			continue
		}
		if pvc.Spec.VolumeName != "" {
			boundPVs[pvc.Spec.VolumeName] = true
		}
		ref := a.pvcInUseRef(ctx, pvc, &appNS)
		perBackend[scName] = append(perBackend[scName], ref)
		if !slices.Contains(providerInUse, ref) {
			providerInUse = append(providerInUse, ref)
		}
	}
	for k := range perBackend {
		slices.Sort(perBackend[k])
	}

	pvs, err := a.client.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("listing persistent volumes: %w", err)
	}
	for _, pv := range pvs.Items {
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csiDriverName {
			continue
		}
		if boundPVs[pv.Name] {
			continue
		}
		providerInUse = append(providerInUse, "pv/"+pv.Name)
	}

	vas, err := a.client.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, nil, fmt.Errorf("listing volume attachments: %w", err)
	}
	if err == nil {
		for _, va := range vas.Items {
			if va.Spec.Attacher != csiDriverName {
				continue
			}
			if va.Spec.Source.PersistentVolumeName != nil && boundPVs[*va.Spec.Source.PersistentVolumeName] {
				continue
			}
			providerInUse = append(providerInUse, "volumeattachment/"+va.Name)
		}
	}

	slices.Sort(providerInUse)
	return perBackend, providerInUse, nil
}

func (a *api) applyCSIProvider(ctx context.Context, provider string, plan csiPlan, planned []objectEntry, drivers []storageDriver, tell func(orchestrator.Progress)) error {
	rec := a.objects()
	spec := storageRecordSpec(plan.PartName, provider)
	before, _, _, err := rec.readRecord(ctx, spec)
	if err != nil {
		return err
	}

	if err := rec.writeRecord(ctx, spec, unionEntries(before, planned)); err != nil {
		return fmt.Errorf("recording %s storage objects: %w", provider, err)
	}
	for _, scObj := range plan.StorageClasses {
		if err := a.replaceStorageClassIfImmutableDiff(ctx, provider, scObj, tell); err != nil {
			return err
		}
	}
	for _, o := range plan.Objects {
		if err := rec.put(ctx, o, putOptions{check: spec.check}); err != nil {
			return fmt.Errorf("applying %s: %w", kindAndName(o), err)
		}
	}
	liveSCList, err := a.client.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{
		LabelSelector: storageProviderSelectorString(provider),
	})
	if err != nil {
		return fmt.Errorf("listing %s StorageClasses for pruning: %w", provider, err)
	}
	toPrune := slices.Clone(before)
	var extraSCs []string
	for _, sc := range liveSCList.Items {
		if !ownedByStorage(&sc, provider) {
			continue
		}
		entry := objectEntry{
			gk:   schema.GroupKind{Group: "storage.k8s.io", Kind: "StorageClass"},
			name: sc.Name,
		}
		if !hasEntry(toPrune, entry) {
			extraSCs = append(extraSCs, sc.Name)
		}
	}
	slices.Sort(extraSCs)
	for _, scName := range extraSCs {
		toPrune = append(toPrune, objectEntry{
			gk:   schema.GroupKind{Group: "storage.k8s.io", Kind: "StorageClass"},
			name: scName,
		})
	}
	for _, entry := range toPrune {
		if hasEntry(planned, entry) || isStaticDay0ClusterRole(entry, drivers) {
			continue
		}
		if entry.namespace == "" && entry.isKind("storage.k8s.io", "StorageClass") {
			liveSC, err := a.client.StorageV1().StorageClasses().Get(ctx, entry.name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("pruning %s: %w", entry.String(), err)
			}
			if !ownedByStorage(liveSC, provider) {
				continue
			}
			inUse, err := a.pvcsUsingStorageClass(ctx, entry.name)
			if err != nil {
				return err
			}
			if len(inUse) > 0 {
				return fmt.Errorf("storage backend %q is still in use by %s; remove those volumes first", entry.name, strings.Join(inUse, ", "))
			}
			precond := metav1.NewUIDPreconditions(string(liveSC.UID))
			if liveSC.ResourceVersion != "" {
				rv := liveSC.ResourceVersion
				precond.ResourceVersion = &rv
			}
			if err := a.client.StorageV1().StorageClasses().Delete(ctx, entry.name, metav1.DeleteOptions{
				Preconditions: precond,
			}); err != nil && !apierrors.IsNotFound(err) {
				if apierrors.IsConflict(err) {
					if _, gerr := a.client.StorageV1().StorageClasses().Get(ctx, entry.name, metav1.GetOptions{}); apierrors.IsNotFound(gerr) {
						continue
					}
				}
				return fmt.Errorf("pruning %s: %w", entry.String(), err)
			}
			continue
		}
		if err := rec.deleteOwned(ctx, entry, spec.owned); err != nil {
			return fmt.Errorf("pruning %s: %w", entry.String(), err)
		}
	}
	if err := rec.writeRecord(ctx, spec, planned); err != nil {
		return fmt.Errorf("recording %s storage objects: %w", provider, err)
	}
	return nil
}

func (a *api) waitCSIProviderReady(ctx context.Context, provider string, cfg model.StorageProvider, plan csiPlan, t *items) error {
	missing := []string{plan.ControllerName}
	if plan.NodeDaemonSetName != "" {
		missing = append(missing, plan.NodeDaemonSetName)
	}

	err := poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		var still []string
		var updates []item

		ctrlItem, ctrlErr := a.pollCSIController(ctx, provider, cfg.SecretHash, plan)
		if ctrlErr != nil {
			return false, ctrlErr
		}
		if !ctrlItem.done {
			still = append(still, plan.ControllerName)
		}
		updates = append(updates, ctrlItem)

		if plan.NodeDaemonSetName != "" {
			nodeItem := item{name: plan.NodeDaemonSetName, state: "waiting for daemonset"}
			ds, err := a.client.AppsV1().DaemonSets(plan.Namespace).Get(ctx, plan.NodeDaemonSetName, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("reading %s daemonset: %w", plan.NodeDaemonSetName, err)
			}
			if err == nil {
				switch {
				case !ownedByStorage(ds, provider):
					return false, fmt.Errorf("DaemonSet/%s is not managed by moostack", plan.NodeDaemonSetName)
				case ds.DeletionTimestamp != nil:
					nodeItem.state = "being deleted"
				case daemonSetReady(*ds):
					nodeItem.state = running(ds.Status.NumberReady, ds.Status.DesiredNumberScheduled)
					nodeItem.done = true
				case ds.Status.ObservedGeneration < ds.Generation || ds.Status.DesiredNumberScheduled <= 0:
					nodeItem.state = "waiting for nodes"
				default:
					nodeItem.state = running(ds.Status.NumberReady, ds.Status.DesiredNumberScheduled)
				}
			}
			if !nodeItem.done {
				still = append(still, plan.NodeDaemonSetName)
			}
			updates = append(updates, nodeItem)
		}

		t.are(updates...)
		missing = still
		return len(missing) == 0, nil
	})
	if err != nil {
		if errors.Is(err, errNotInTime) {
			return fmt.Errorf("%s storage isn't ready: still waiting for %s", provider, strings.Join(missing, ", "))
		}
		return err
	}
	return nil
}

type csiControllerStatus struct {
	found         bool
	deleting      bool
	ready         bool
	generation    int64
	observedGen   int64
	readyReplicas int32
	wantReplicas  int32
}

func (a *api) readCSIControllerStatus(ctx context.Context, provider string, plan csiPlan) (csiControllerStatus, string, error) {
	if plan.ControllerKind == csiControllerStatefulSet {
		sts, err := a.client.AppsV1().StatefulSets(plan.Namespace).Get(ctx, plan.ControllerName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return csiControllerStatus{}, "waiting for statefulset", nil
		}
		if err != nil {
			return csiControllerStatus{}, "", fmt.Errorf("reading %s statefulset: %w", plan.ControllerName, err)
		}
		if !ownedByStorage(sts, provider) {
			return csiControllerStatus{}, "", fmt.Errorf("StatefulSet/%s is not managed by moostack", plan.ControllerName)
		}
		want := int32(1)
		if sts.Spec.Replicas != nil {
			want = *sts.Spec.Replicas
		}
		return csiControllerStatus{
			found:         true,
			deleting:      sts.DeletionTimestamp != nil,
			ready:         statefulSetReady(*sts),
			generation:    sts.Generation,
			observedGen:   sts.Status.ObservedGeneration,
			readyReplicas: sts.Status.ReadyReplicas,
			wantReplicas:  want,
		}, "", nil
	}

	dep, err := a.client.AppsV1().Deployments(plan.Namespace).Get(ctx, plan.ControllerName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return csiControllerStatus{}, "waiting for deployment", nil
	}
	if err != nil {
		return csiControllerStatus{}, "", fmt.Errorf("reading %s deployment: %w", plan.ControllerName, err)
	}
	if !ownedByStorage(dep, provider) {
		return csiControllerStatus{}, "", fmt.Errorf("Deployment/%s is not managed by moostack", plan.ControllerName)
	}
	if dep.DeletionTimestamp != nil {
		return csiControllerStatus{found: true, deleting: true}, "", nil
	}
	waiting, err := deploymentRollingOut(*dep)
	if err != nil {
		return csiControllerStatus{}, "", err
	}
	want := int32(1)
	if dep.Spec.Replicas != nil {
		want = *dep.Spec.Replicas
	}
	return csiControllerStatus{
		found:         true,
		ready:         waiting == "" && dep.Status.AvailableReplicas >= 1,
		generation:    dep.Generation,
		observedGen:   dep.Status.ObservedGeneration,
		readyReplicas: dep.Status.AvailableReplicas,
		wantReplicas:  want,
	}, "", nil
}

func (a *api) pollCSIController(ctx context.Context, provider, secretHash string, plan csiPlan) (item, error) {
	ctrlItem := item{name: plan.ControllerName}
	st, missingState, err := a.readCSIControllerStatus(ctx, provider, plan)
	if err != nil {
		return ctrlItem, err
	}
	if !st.found {
		ctrlItem.state = missingState
		return ctrlItem, nil
	}
	if st.deleting {
		ctrlItem.state = "being deleted"
		return ctrlItem, nil
	}
	if st.ready {
		stale, err := a.hasStaleCSIControllerPods(ctx, provider, plan, secretHash, plan.CAHash)
		if err != nil {
			return ctrlItem, err
		}
		if stale {
			ctrlItem.state = "waiting for old controller pod to terminate"
		} else {
			ctrlItem.state = running(st.readyReplicas, st.wantReplicas)
			ctrlItem.done = true
		}
		return ctrlItem, nil
	}
	if st.observedGen >= st.generation {
		if crashErr := a.checkCSIControllerCrash(ctx, provider, secretHash, plan); crashErr != nil {
			return ctrlItem, crashErr
		}
	}
	if st.observedGen < st.generation {
		ctrlItem.state = "waiting for rollout"
	} else {
		ctrlItem.state = running(st.readyReplicas, st.wantReplicas)
	}
	return ctrlItem, nil
}

func (a *api) hasStaleCSIControllerPods(ctx context.Context, provider string, plan csiPlan, secretHash, caHash string) (bool, error) {
	pods, err := a.client.CoreV1().Pods(plan.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: plan.ControllerSelector,
	})
	if err != nil {
		return false, fmt.Errorf("listing %s pods: %w", plan.ControllerName, err)
	}
	for _, p := range pods.Items {
		if !ownedByStorage(&p, provider) {
			continue
		}
		if p.DeletionTimestamp != nil {
			return true, nil
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if secretHash != "" && p.Annotations[secretHashAnnotation] != secretHash {
			return true, nil
		}
		if p.Annotations[caHashAnnotation] != caHash {
			return true, nil
		}
	}
	return false, nil
}

func (a *api) checkCSIControllerCrash(ctx context.Context, provider, secretHash string, plan csiPlan) error {
	pods, err := a.client.CoreV1().Pods(plan.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: plan.ControllerSelector,
	})
	if err != nil {
		return nil
	}
	for _, p := range pods.Items {
		if !ownedByStorage(&p, provider) {
			continue
		}
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if secretHash != "" && p.Annotations[secretHashAnnotation] != secretHash {
			continue
		}
		if p.Annotations[caHashAnnotation] != plan.CAHash {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if plan.DriverContainer != "" && cs.Name != plan.DriverContainer {
				continue
			}
			if cs.Ready && cs.State.Running != nil {
				continue
			}
			if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
				return fmt.Errorf("%s is crash-looping; check the %s storage credentials and options", plan.ControllerName, provider)
			}
			if cs.RestartCount >= 2 && cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.ExitCode != 0 {
				return fmt.Errorf("%s failed to start; check the %s storage credentials and options", plan.ControllerName, provider)
			}
		}
	}
	return nil
}

func storageClassImmutableEqual(live *storagev1.StorageClass, want *unstructured.Unstructured) bool {
	wantProv, _, _ := unstructured.NestedString(want.Object, "provisioner")
	if live.Provisioner != wantProv {
		return false
	}
	wantParams, _, _ := unstructured.NestedStringMap(want.Object, "parameters")
	if len(live.Parameters) != len(wantParams) {
		return false
	}
	for k, v := range wantParams {
		if live.Parameters[k] != v {
			return false
		}
	}
	wantBinding, _, _ := unstructured.NestedString(want.Object, "volumeBindingMode")
	if wantBinding != "" {
		if live.VolumeBindingMode == nil || string(*live.VolumeBindingMode) != wantBinding {
			return false
		}
	}
	wantReclaim, _, _ := unstructured.NestedString(want.Object, "reclaimPolicy")
	if wantReclaim != "" {
		if live.ReclaimPolicy == nil || string(*live.ReclaimPolicy) != wantReclaim {
			return false
		}
	}
	return true
}

func (a *api) replaceStorageClassIfImmutableDiff(ctx context.Context, provider string, want *unstructured.Unstructured, tell func(orchestrator.Progress)) error {
	scName := want.GetName()
	live, err := a.client.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading %s StorageClass: %w", scName, err)
	}
	if !ownedByStorage(live, provider) {
		return fmt.Errorf("StorageClass/%s exists and is not managed by moostack", scName)
	}
	if live.DeletionTimestamp != nil {
		return fmt.Errorf("StorageClass/%s %w; retry once it is gone", scName, errObjectTerminating)
	}
	if storageClassImmutableEqual(live, want) {
		return nil
	}
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	t := &items{tell: tell, step: orchestrator.Applying}
	t.are(item{name: scName, state: "replacing"})
	uid := live.UID
	precond := metav1.NewUIDPreconditions(string(uid))
	if live.ResourceVersion != "" {
		rv := live.ResourceVersion
		precond.ResourceVersion = &rv
	}
	if err := a.client.StorageV1().StorageClasses().Delete(ctx, scName, metav1.DeleteOptions{
		Preconditions: precond,
	}); err != nil && !apierrors.IsNotFound(err) {
		t.fail()
		return fmt.Errorf("replacing %s StorageClass: %w", scName, err)
	}
	err = poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		cur, err := a.client.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("waiting for %s StorageClass replacement: %w", scName, err)
		}
		if cur.UID != uid {
			return true, nil
		}
		t.are(item{name: scName, state: "waiting for removal"})
		return false, nil
	})
	if err != nil {
		t.fail()
		if errors.Is(err, errNotInTime) {
			return fmt.Errorf("StorageClass/%s didn't disappear in time for replacement", scName)
		}
		return err
	}
	t.are(item{name: scName, state: "replaced", done: true})
	return nil
}

func storageRecordSpec(partName, provider string) recordSpec {
	owned := func(live metav1.Object) bool {
		return ownedByStorage(live, provider)
	}
	return recordSpec{
		namespace: systemNamespace,
		name:      storageStateName(provider),
		labels:    storageLabels(partName, provider, ""),
		owned:     owned,
		check:     refuseForeignOrTerminating(owned),
		readLabel: provider + " storage record",
	}
}

func storageRecordObject(partName, provider string, entries []objectEntry) *unstructured.Unstructured {
	return recordObject(storageRecordSpec(partName, provider), entries)
}

func (a *api) disableCSIProvider(ctx context.Context, drv storageDriver, drivers []storageDriver, startRemoving func() *items) error {
	rec := a.objects()
	provider := drv.Spec().Name
	plan, err := placeholderCSIPlan(drv)
	if err != nil {
		return err
	}
	spec := storageRecordSpec(plan.PartName, provider)

	scList, err := a.client.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{
		LabelSelector: storageProviderSelectorString(provider),
	})
	if err != nil {
		return fmt.Errorf("listing %s StorageClasses: %w", provider, err)
	}
	ownedSCNames := map[string]bool{}
	var liveSCObjs []*unstructured.Unstructured
	for _, sc := range scList.Items {
		if ownedByStorage(&sc, provider) {
			ownedSCNames[sc.Name] = true
			liveSCObjs = append(liveSCObjs, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "storage.k8s.io/v1",
				"kind":       "StorageClass",
				"metadata":   map[string]any{"name": sc.Name},
			}})
		}
	}
	slices.SortFunc(liveSCObjs, func(x, y *unstructured.Unstructured) int {
		return cmp.Compare(x.GetName(), y.GetName())
	})

	before, _, hasRecord, err := rec.readRecord(ctx, spec)
	if err != nil {
		return err
	}
	if err := a.addRecordedOwnedSCNames(ctx, provider, before, ownedSCNames); err != nil {
		return err
	}

	_, inUse, err := a.csiVolumesInUse(ctx, ownedSCNames, plan.CSIDriverName)
	if err != nil {
		return err
	}
	if len(inUse) > 0 {
		return fmt.Errorf("storage provider %q is still in use by %s; remove those volumes first", provider, strings.Join(inUse, ", "))
	}

	teardownStages := make([]storageTeardownStage, len(plan.TeardownStages))
	copy(teardownStages, plan.TeardownStages)
	if len(teardownStages) > 0 {
		var stage0 []*unstructured.Unstructured
		seenStage0 := map[string]bool{}
		for _, o := range liveSCObjs {
			k := o.GetKind() + "/" + o.GetName()
			seenStage0[k] = true
			stage0 = append(stage0, o)
		}
		for _, o := range teardownStages[0].objs {
			if o.GetKind() == "StorageClass" {
				continue
			}
			k := o.GetKind() + "/" + o.GetName()
			if !seenStage0[k] {
				seenStage0[k] = true
				stage0 = append(stage0, o)
			}
		}
		teardownStages[0].objs = stage0
	}

	present := hasRecord || len(liveSCObjs) > 0
	if !present {
		for _, stage := range teardownStages {
			for _, o := range stage.objs {
				live, err := rec.live(ctx, o)
				if err != nil {
					return err
				}
				if live != nil && spec.owned(live) {
					present = true
					break
				}
			}
			if present {
				break
			}
		}
	}
	if !present {
		return nil
	}

	t := startRemoving()
	recordObj := recordObject(spec, nil)
	handled := []objectEntry{objectEntryOf(recordObj)}
	for i, stage := range teardownStages {
		itemName := provider + "/" + stage.label
		t.are(item{name: itemName, state: "removing"})
		for _, o := range stage.objs {
			entry := objectEntryOf(o)
			handled = append(handled, entry)
			if err := rec.deleteOwned(ctx, entry, spec.owned); err != nil {
				t.fail()
				return fmt.Errorf("removing %s: %w", kindAndName(o), err)
			}
		}
		if i == 0 {
			_, inUseAfterSC, err := a.csiVolumesInUse(ctx, ownedSCNames, plan.CSIDriverName)
			if err != nil {
				t.fail()
				return err
			}
			if len(inUseAfterSC) > 0 {
				t.fail()
				return fmt.Errorf("storage provider %q is still in use by %s; remove those volumes first", provider, strings.Join(inUseAfterSC, ", "))
			}
		}
		if stage.waitPodSelector != "" {
			if err := a.waitStoragePodsGone(ctx, provider, plan.Namespace, stage.waitPodSelector, itemName, t); err != nil {
				t.fail()
				return err
			}
		}
		t.are(item{name: itemName, state: "removed", done: true})
	}

	pruneBefore := excludeStaticDay0ClusterRoles(before, drivers)
	if err := rec.pruneOwned(ctx, pruneBefore, handled, spec.owned, func(entry objectEntry, err error) error {
		return fmt.Errorf("removing %s: %w", entry.String(), err)
	}); err != nil {
		t.fail()
		return err
	}
	if hasRecord {
		if err := rec.deleteOwned(ctx, objectEntryOf(recordObj), spec.owned); err != nil {
			t.fail()
			return fmt.Errorf("removing %s storage record: %w", provider, err)
		}
	}
	return nil
}

func (a *api) waitStoragePodsGone(ctx context.Context, provider, namespace, selector, label string, t *items) error {
	err := poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		pods, err := a.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return false, fmt.Errorf("waiting for %s pods to terminate: %w", label, err)
		}
		remaining := 0
		for i := range pods.Items {
			if ownedByStorage(&pods.Items[i], provider) {
				remaining++
			}
		}
		if remaining == 0 {
			return true, nil
		}
		t.are(item{name: label, state: fmt.Sprintf("waiting for %d pod(s) to terminate", remaining)})
		return false, nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("%s pods didn't terminate in time", label)
	}
	return err
}
