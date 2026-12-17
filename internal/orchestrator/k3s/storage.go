package k3s

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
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

func validateHCloudEndpoint(raw string) (*url.URL, error) {
	if raw == "" {
		return url.Parse(defaultHCloudEndpoint)
	}
	if len(raw) > 2048 || strings.Contains(raw, "@") {
		return nil, errors.New("invalid Hetzner Cloud API endpoint")
	}
	for _, r := range raw {
		if r < 0x21 || r > 0x7e {
			return nil, errors.New("invalid Hetzner Cloud API endpoint")
		}
	}
	if !strings.HasPrefix(raw, "https://") {
		return nil, errors.New("invalid Hetzner Cloud API endpoint")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid Hetzner Cloud API endpoint")
	}
	return u, nil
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

func (b *Backend) reconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error {
	seen := map[string]bool{}
	var hetzner *model.StorageBackend
	for _, sb := range want.Backends {
		switch sb.Name {
		case "local", hcloudCSIStorageBackend:
		default:
			return fmt.Errorf("storage backend %q isn't supported", sb.Name)
		}
		if seen[sb.Name] {
			return fmt.Errorf("storage backend %q is listed more than once", sb.Name)
		}
		seen[sb.Name] = true
		if sb.Name == hcloudCSIStorageBackend {
			cp := sb.Clone()
			hetzner = &cp
		}
	}
	switch want.Default {
	case "", "local":
	case hcloudCSIStorageBackend:
		if hetzner == nil {
			return errors.New("storage backend \"hetzner\" cannot be removed while it is the default")
		}
	default:
		return fmt.Errorf("storage backend %q isn't supported", want.Default)
	}

	if hetzner != nil {
		if hetzner.FS == "" {
			hetzner.FS = "ext4"
		}
		if hetzner.FS != "ext4" && hetzner.FS != "xfs" {
			return fmt.Errorf("hetzner storage filesystem %q isn't supported (expected ext4 or xfs)", hetzner.FS)
		}
		if hetzner.CA != "" && hetzner.Endpoint == "" {
			return errors.New("hetzner storage CA requires endpoint")
		}
		if _, err := validateHCloudEndpoint(hetzner.Endpoint); err != nil {
			return err
		}
		if hetzner.CA != "" {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM([]byte(hetzner.CA)) {
				return errors.New("hetzner storage CA contains no valid PEM certificates")
			}
		}
		tok := hetzner.Credentials["token"]
		if tok == "" {
			return errors.New("hetzner storage backend requires a token")
		}
		if hetzner.SecretHash == "" {
			hetzner.SecretHash = model.StorageSecretHash(tok)
		}
		if !model.IsOCITag(hetzner.Version) {
			return fmt.Errorf("hetzner storage backend version %q is invalid", hetzner.Version)
		}
	}

	if hetzner != nil {
		tell(orchestrator.Progress{Step: orchestrator.Applying})
		b.mu.Lock()
		host := b.host
		b.mu.Unlock()
		if host != nil {
			tell(orchestrator.Progress{Step: orchestrator.Applying, Item: "storage/hetzner", State: "verifying credentials"})
			if err := verifyHCloudToken(ctx, host, *hetzner); err != nil {
				tell(orchestrator.Progress{Step: orchestrator.Applying, Item: "storage/hetzner", State: "verifying credentials", Outcome: orchestrator.Failed})
				return err
			}
			tell(orchestrator.Progress{Step: orchestrator.Applying, Item: "storage/hetzner", State: "verified", Outcome: orchestrator.Done})
		}
		a, err := b.connect(ctx)
		if err != nil {
			return err
		}
		return a.enableHetznerStorage(ctx, *hetzner, tell)
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	return a.disableHetznerStorage(ctx, tell)
}

func verifyHCloudToken(ctx context.Context, host orchestrator.Host, cfg model.StorageBackend) error {
	base := cfg.Endpoint
	if base == "" {
		base = defaultHCloudEndpoint
	}
	u, err := validateHCloudEndpoint(base)
	if err != nil {
		return err
	}
	probeURL := strings.TrimRight(base, "/") + "/locations"

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: u.Hostname(),
	}
	if cfg.CA != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(cfg.CA)) {
			return errors.New("hetzner storage CA contains no valid PEM certificates")
		}
		tlsCfg.RootCAs = pool
	}

	transport := &http.Transport{
		TLSClientConfig: tlsCfg,
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			return host.DialTCP(ctx, addr)
		},
		DisableKeepAlives: true,
	}
	defer transport.CloseIdleConnections()

	reqCtx, cancel := context.WithTimeout(ctx, hcloudVerifyTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, probeURL, nil)
	if err != nil {
		return fmt.Errorf("building Hetzner Cloud API check request: %w", err)
	}
	tok := cfg.Credentials["token"]
	req.Header.Set("Authorization", "Bearer "+tok)

	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("checking Hetzner Cloud API token at %s: %s", u.Host, sanitizeTokenError(err.Error(), tok))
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

func sanitizeTokenError(msg, tok string) string {
	if tok == "" {
		return msg
	}
	return strings.ReplaceAll(msg, tok, "<redacted>")
}

func (a *api) readHetznerStorage(ctx context.Context) (model.StorageState, bool, error) {
	inUse, err := a.hetznerVolumesInUse(ctx)
	if err != nil {
		return model.StorageState{}, false, err
	}

	sc, scErr := a.client.StorageV1().StorageClasses().Get(ctx, hcloudStorageClass, metav1.GetOptions{})
	if scErr != nil && !apierrors.IsNotFound(scErr) {
		return model.StorageState{}, false, fmt.Errorf("reading %s StorageClass: %w", hcloudStorageClass, scErr)
	}
	hasSC := scErr == nil && sc.DeletionTimestamp == nil && ownedByStorage(sc, hcloudCSIStorageBackend)

	drv, drvErr := a.client.StorageV1().CSIDrivers().Get(ctx, hcloudCSIDriverName, metav1.GetOptions{})
	if drvErr != nil && !apierrors.IsNotFound(drvErr) {
		return model.StorageState{}, false, fmt.Errorf("reading %s CSIDriver: %w", hcloudCSIDriverName, drvErr)
	}
	hasDriver := drvErr == nil && drv.DeletionTimestamp == nil && ownedByStorage(drv, hcloudCSIStorageBackend)

	sec, secErr := a.client.CoreV1().Secrets(hcloudCSINamespace).Get(ctx, hcloudSecretName, metav1.GetOptions{})
	if secErr != nil && !apierrors.IsNotFound(secErr) {
		return model.StorageState{}, false, fmt.Errorf("reading %s secret: %w", hcloudSecretName, secErr)
	}
	hasSecret := secErr == nil && sec.DeletionTimestamp == nil && ownedByStorage(sec, hcloudCSIStorageBackend)

	caCM, caErr := a.client.CoreV1().ConfigMaps(hcloudCSINamespace).Get(ctx, hcloudCAConfigMapName, metav1.GetOptions{})
	if caErr != nil && !apierrors.IsNotFound(caErr) {
		return model.StorageState{}, false, fmt.Errorf("reading %s ConfigMap: %w", hcloudCAConfigMapName, caErr)
	}
	hasCA := caErr == nil && caCM.DeletionTimestamp == nil && ownedByStorage(caCM, hcloudCSIStorageBackend)

	dep, depErr := a.client.AppsV1().Deployments(hcloudCSINamespace).Get(ctx, hcloudControllerName, metav1.GetOptions{})
	if depErr != nil && !apierrors.IsNotFound(depErr) {
		return model.StorageState{}, false, fmt.Errorf("reading %s deployment: %w", hcloudControllerName, depErr)
	}
	hasDep := depErr == nil && dep.DeletionTimestamp == nil && ownedByStorage(dep, hcloudCSIStorageBackend)

	ds, dsErr := a.client.AppsV1().DaemonSets(hcloudCSINamespace).Get(ctx, hcloudNodeName, metav1.GetOptions{})
	if dsErr != nil && !apierrors.IsNotFound(dsErr) {
		return model.StorageState{}, false, fmt.Errorf("reading %s daemonset: %w", hcloudNodeName, dsErr)
	}
	hasDS := dsErr == nil && ds.DeletionTimestamp == nil && ownedByStorage(ds, hcloudCSIStorageBackend)

	_, hasRecord, err := a.readStorageRecord(ctx)
	if err != nil {
		return model.StorageState{}, false, err
	}

	present := hasSC || hasDriver || hasSecret || hasCA || hasDep || hasDS || hasRecord || len(inUse) > 0
	if !present {
		return model.StorageState{}, false, nil
	}

	st := model.StorageState{
		Name:    hcloudCSIStorageBackend,
		InUseBy: inUse,
	}
	if hasSC {
		st.FS = sc.Parameters["fsType"]
	}
	var wantCAHash string
	if hasCA {
		st.CA = caCM.Data["hcloud-ca.pem"]
		if st.CA != "" {
			wantCAHash = model.StorageSecretHash(st.CA)
		}
	}

	var secHash string
	secretConsistent := false
	if hasSecret {
		secHash = sec.Annotations[secretHashAnnotation]
		if tok := string(sec.Data["token"]); tok != "" && secHash != "" && secHash == model.StorageSecretHash(tok) {
			secretConsistent = true
		}
	}

	controllerReady := false
	caConsistent := false
	var controllerContainers []corev1.Container
	var controllerDriverImg string
	if hasDep {
		controllerContainers = dep.Spec.Template.Spec.Containers
		for _, c := range controllerContainers {
			if c.Name == "hcloud-csi-driver" {
				controllerDriverImg = c.Image
				for _, e := range c.Env {
					if e.Name == "HCLOUD_ENDPOINT" {
						st.Endpoint = e.Value
					}
				}
			}
		}
		podHash := dep.Spec.Template.Annotations[secretHashAnnotation]
		podCAHash := dep.Spec.Template.Annotations[caHashAnnotation]
		if secretConsistent && secHash == podHash {
			st.SecretHash = secHash
		}
		caConsistent = (hasCA && wantCAHash != "" && podCAHash == wantCAHash) || (!hasCA && podCAHash == "")
		waiting, rollErr := deploymentRollingOut(*dep)
		if rollErr == nil && waiting == "" && dep.Status.AvailableReplicas >= 1 {
			stale, staleErr := a.hasStaleHCloudControllerPods(ctx, podHash, podCAHash)
			if staleErr != nil {
				return model.StorageState{}, false, staleErr
			}
			controllerReady = !stale
		}
	}

	nodeReady := false
	if hasDS {
		if hasDep {
			if imgTag, ok := strings.CutPrefix(controllerDriverImg, hcloudDriverImageRepo+":"); ok &&
				model.IsOCITag(imgTag) &&
				labelSafeVersion(imgTag) == versionOf(dep) &&
				versionOf(ds) == versionOf(dep) &&
				hcloudControllerImagesMatch(controllerContainers, imgTag) &&
				hcloudNodeImagesMatch(ds.Spec.Template.Spec.Containers, imgTag) {
				st.Version = imgTag
			}
		}
		nodeReady = daemonSetReady(*ds)
	}

	st.Ready = hasSC && hasDriver && secretConsistent && st.SecretHash != "" && caConsistent && controllerReady && nodeReady
	return st, true, nil
}

func hcloudControllerImagesMatch(containers []corev1.Container, version string) bool {
	want := map[string]string{
		"csi-attacher":      hcloudAttacherImage,
		"csi-resizer":       hcloudResizerImage,
		"csi-provisioner":   hcloudProvisionerImage,
		"hcloud-csi-driver": hcloudDriverImage(version),
		"liveness-probe":    hcloudLivenessProbeImage,
	}
	return containersMatchImages(containers, want)
}

func hcloudNodeImagesMatch(containers []corev1.Container, version string) bool {
	want := map[string]string{
		"csi-node-driver-registrar": hcloudRegistrarImage,
		"hcloud-csi-driver":         hcloudDriverImage(version),
		"liveness-probe":            hcloudLivenessProbeImage,
	}
	return containersMatchImages(containers, want)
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

func (a *api) hetznerVolumesInUse(ctx context.Context) ([]string, error) {
	list, err := a.client.CoreV1().PersistentVolumeClaims(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing persistent volume claims: %w", err)
	}
	var inUse []string
	var appNS map[string]appSpace
	boundPVs := map[string]bool{}
	for _, pvc := range list.Items {
		if scName, _ := pvcStorageClass(pvc); scName != hcloudStorageClass {
			continue
		}
		if pvc.Spec.VolumeName != "" {
			boundPVs[pvc.Spec.VolumeName] = true
		}
		proj := pvc.Labels[projectLabel]
		env := pvc.Labels[environmentLabel]
		app := pvc.Labels[appLabel]
		if proj == "" || env == "" || app == "" {
			if appNS == nil {
				if spaces, nsErr := a.appNamespaces(ctx); nsErr == nil {
					appNS = spaces
				} else {
					appNS = map[string]appSpace{}
				}
			}
			if space, ok := appNS[pvc.Namespace]; ok && (app == "" || app == space.ref.Name) {
				proj, env, app = space.ref.Project, space.ref.Environment, space.ref.Name
			}
		}
		ref := pvc.Namespace + "/" + pvc.Name
		if proj != "" && env != "" && app != "" {
			ref = proj + "/" + env + "/" + app + "/" + pvc.Name
		}
		inUse = append(inUse, ref)
	}

	pvs, err := a.client.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing persistent volumes: %w", err)
	}
	for _, pv := range pvs.Items {
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != hcloudCSIDriverName {
			continue
		}
		if boundPVs[pv.Name] {
			continue
		}
		inUse = append(inUse, "pv/"+pv.Name)
	}

	vas, err := a.client.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("listing volume attachments: %w", err)
	}
	if err == nil {
		for _, va := range vas.Items {
			if va.Spec.Attacher != hcloudCSIDriverName {
				continue
			}
			if va.Spec.Source.PersistentVolumeName != nil && boundPVs[*va.Spec.Source.PersistentVolumeName] {
				continue
			}
			inUse = append(inUse, "volumeattachment/"+va.Name)
		}
	}

	slices.Sort(inUse)
	return inUse, nil
}

func (a *api) enableHetznerStorage(ctx context.Context, cfg model.StorageBackend, tell func(orchestrator.Progress)) error {
	before, _, err := a.readStorageRecord(ctx)
	if err != nil {
		return err
	}

	objs := hcloudCSIObjects(cfg)
	planned := make([]clusterEntry, 0, len(objs))
	for _, o := range objs {
		planned = append(planned, clusterEntryOf(o))
	}
	ownedStorage := func(live metav1.Object) bool {
		return ownedByStorage(live, hcloudCSIStorageBackend)
	}
	checkOwned := refuseForeignOrTerminating(ownedStorage)
	if err := a.preflightOwnedClusterObjects(ctx, append([]*unstructured.Unstructured{storageRecordObject(planned)}, objs...), checkOwned); err != nil {
		return err
	}
	if err := a.writeStorageRecord(ctx, unionClusterEntries(before, planned)); err != nil {
		return fmt.Errorf("recording %s storage objects: %w", hcloudCSIStorageBackend, err)
	}
	if err := a.replaceStorageClassIfImmutableDiff(ctx, cfg.FS); err != nil {
		return err
	}
	for _, o := range objs {
		if err := a.put(ctx, o, checkOwned); err != nil {
			return fmt.Errorf("applying %s: %w", kindAndName(o), err)
		}
	}
	for _, entry := range before {
		if !hasClusterEntry(planned, entry) {
			if err := a.deleteRecordedStorage(ctx, entry); err != nil {
				return fmt.Errorf("pruning %s: %w", entry.String(), err)
			}
		}
	}
	if err := a.writeStorageRecord(ctx, planned); err != nil {
		return fmt.Errorf("recording %s storage objects: %w", hcloudCSIStorageBackend, err)
	}

	wantCAHash := ""
	if cfg.CA != "" {
		wantCAHash = model.StorageSecretHash(cfg.CA)
	}

	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	t := &items{tell: tell, step: orchestrator.WaitingForReady}
	missing := []string{hcloudControllerName, hcloudNodeName}
	err = poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		var still []string

		ctrlItem := item{name: hcloudControllerName, state: "waiting for deployment"}
		dep, err := a.client.AppsV1().Deployments(hcloudCSINamespace).Get(ctx, hcloudControllerName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("reading %s deployment: %w", hcloudControllerName, err)
		}
		if err == nil {
			if dep.DeletionTimestamp != nil {
				ctrlItem.state = "being deleted"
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
					stale, err := a.hasStaleHCloudControllerPods(ctx, cfg.SecretHash, wantCAHash)
					if err != nil {
						return false, err
					}
					if stale {
						ctrlItem.state = "waiting for old controller pod to terminate"
					} else {
						ctrlItem.state = running(dep.Status.AvailableReplicas, want)
						ctrlItem.done = true
					}
				} else {
					if dep.Status.ObservedGeneration >= dep.Generation {
						if crashErr := a.checkHCloudControllerCrash(ctx, cfg.SecretHash, wantCAHash); crashErr != nil {
							return false, crashErr
						}
					}
					if dep.Status.ObservedGeneration < dep.Generation {
						ctrlItem.state = "waiting for rollout"
					} else {
						ctrlItem.state = running(dep.Status.AvailableReplicas, want)
					}
				}
			}
		}
		if !ctrlItem.done {
			still = append(still, hcloudControllerName)
		}

		nodeItem := item{name: hcloudNodeName, state: "waiting for daemonset"}
		ds, err := a.client.AppsV1().DaemonSets(hcloudCSINamespace).Get(ctx, hcloudNodeName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("reading %s daemonset: %w", hcloudNodeName, err)
		}
		if err == nil {
			switch {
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
			still = append(still, hcloudNodeName)
		}

		t.are(ctrlItem, nodeItem)
		missing = still
		return len(missing) == 0, nil
	})
	if err != nil {
		t.fail()
		if errors.Is(err, errNotInTime) {
			return fmt.Errorf("%s storage isn't ready: still waiting for %s", hcloudCSIStorageBackend, strings.Join(missing, ", "))
		}
		return err
	}
	return nil
}

func (a *api) hasStaleHCloudControllerPods(ctx context.Context, secretHash, caHash string) (bool, error) {
	pods, err := a.client.CoreV1().Pods(hcloudCSINamespace).List(ctx, metav1.ListOptions{
		LabelSelector: hcloudCSIControllerPodSelectorString(),
	})
	if err != nil {
		return false, fmt.Errorf("listing %s pods: %w", hcloudControllerName, err)
	}
	for _, p := range pods.Items {
		if !ownedByStorage(&p, hcloudCSIStorageBackend) {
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

func (a *api) checkHCloudControllerCrash(ctx context.Context, secretHash, caHash string) error {
	pods, err := a.client.CoreV1().Pods(hcloudCSINamespace).List(ctx, metav1.ListOptions{
		LabelSelector: hcloudCSIControllerPodSelectorString(),
	})
	if err != nil {
		return nil
	}
	for _, p := range pods.Items {
		if !ownedByStorage(&p, hcloudCSIStorageBackend) {
			continue
		}
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if secretHash != "" && p.Annotations[secretHashAnnotation] != secretHash {
			continue
		}
		if p.Annotations[caHashAnnotation] != caHash {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name != "hcloud-csi-driver" {
				continue
			}
			if cs.Ready && cs.State.Running != nil {
				continue
			}
			if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
				return errors.New("hcloud-csi-controller is crash-looping; check the Hetzner API token and endpoint")
			}
			if cs.RestartCount >= 2 && cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.ExitCode != 0 {
				return errors.New("hcloud-csi-controller failed to start; check the Hetzner API token and endpoint")
			}
		}
	}
	return nil
}

func (a *api) replaceStorageClassIfImmutableDiff(ctx context.Context, wantFS string) error {
	live, err := a.client.StorageV1().StorageClasses().Get(ctx, hcloudStorageClass, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading %s StorageClass: %w", hcloudStorageClass, err)
	}
	if !ownedByStorage(live, hcloudCSIStorageBackend) {
		return fmt.Errorf("StorageClass/%s exists and is not managed by moostack", hcloudStorageClass)
	}
	if live.DeletionTimestamp != nil {
		return fmt.Errorf("StorageClass/%s %w; retry once it is gone", hcloudStorageClass, errObjectTerminating)
	}
	same := live.Provisioner == hcloudCSIDriverName &&
		len(live.Parameters) == 1 && live.Parameters["fsType"] == wantFS &&
		live.VolumeBindingMode != nil && *live.VolumeBindingMode == storagev1.VolumeBindingWaitForFirstConsumer &&
		live.ReclaimPolicy != nil && *live.ReclaimPolicy == corev1.PersistentVolumeReclaimDelete
	if same {
		return nil
	}
	uid := live.UID
	if err := a.client.StorageV1().StorageClasses().Delete(ctx, hcloudStorageClass, metav1.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(uid)),
	}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("replacing %s StorageClass: %w", hcloudStorageClass, err)
	}
	err = poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		cur, err := a.client.StorageV1().StorageClasses().Get(ctx, hcloudStorageClass, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("waiting for %s StorageClass replacement: %w", hcloudStorageClass, err)
		}
		return cur.UID != uid, nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("StorageClass/%s didn't disappear in time for replacement", hcloudStorageClass)
	}
	return err
}

func (a *api) deleteOwnedStorageObject(ctx context.Context, o *unstructured.Unstructured) error {
	r, err := a.resource(ctx, o)
	if err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return err
	}
	return a.deleteLiveObject(ctx, r, o.GetName(), func(live metav1.Object) bool {
		return ownedByStorage(live, hcloudCSIStorageBackend)
	})
}

func (a *api) disableHetznerStorage(ctx context.Context, tell func(orchestrator.Progress)) error {
	inUse, err := a.hetznerVolumesInUse(ctx)
	if err != nil {
		return err
	}
	if len(inUse) > 0 {
		return fmt.Errorf("storage backend %q is still in use by %s; remove those volumes first", hcloudCSIStorageBackend, strings.Join(inUse, ", "))
	}

	before, hasRecord, err := a.readStorageRecord(ctx)
	if err != nil {
		return err
	}

	teardownStages := hcloudCSITeardownObjects()
	present := hasRecord
	if !present {
		for _, stage := range teardownStages {
			for _, o := range stage.objs {
				live, err := a.live(ctx, o)
				if err != nil {
					return err
				}
				if live != nil && ownedByStorage(live, hcloudCSIStorageBackend) {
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

	tell(orchestrator.Progress{Step: orchestrator.Removing})
	t := &items{tell: tell, step: orchestrator.Removing, gone: "removed"}

	var handled []clusterEntry
	for i, stage := range teardownStages {
		t.are(item{name: stage.label, state: "removing"})
		for _, o := range stage.objs {
			handled = append(handled, clusterEntryOf(o))
			if err := a.deleteOwnedStorageObject(ctx, o); err != nil {
				t.fail()
				return fmt.Errorf("removing %s: %w", kindAndName(o), err)
			}
		}
		if i == 0 {
			inUseAfterSC, err := a.hetznerVolumesInUse(ctx)
			if err != nil {
				t.fail()
				return err
			}
			if len(inUseAfterSC) > 0 {
				t.fail()
				return fmt.Errorf("storage backend %q is still in use by %s; remove those volumes first", hcloudCSIStorageBackend, strings.Join(inUseAfterSC, ", "))
			}
		}
		if stage.waitPodSelector != "" {
			if err := a.waitPodsGone(ctx, hcloudCSINamespace, stage.waitPodSelector, stage.label, t); err != nil {
				t.fail()
				return err
			}
		}
		t.are(item{name: stage.label, state: "removed", done: true})
	}

	for _, entry := range before {
		if hasClusterEntry(handled, entry) {
			continue
		}
		if err := a.deleteRecordedStorage(ctx, entry); err != nil {
			t.fail()
			return fmt.Errorf("removing %s: %w", entry.String(), err)
		}
	}
	if hasRecord {
		if err := a.deleteOwnedStorageObject(ctx, storageRecordObject(nil)); err != nil {
			t.fail()
			return fmt.Errorf("removing %s storage record: %w", hcloudCSIStorageBackend, err)
		}
	}
	return nil
}

func (a *api) waitPodsGone(ctx context.Context, namespace, selector, label string, t *items) error {
	err := poll(ctx, reconcileTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		pods, err := a.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return false, fmt.Errorf("waiting for %s pods to terminate: %w", label, err)
		}
		remaining := 0
		for i := range pods.Items {
			if ownedByStorage(&pods.Items[i], hcloudCSIStorageBackend) {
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

type storageTeardownStage struct {
	label           string
	objs            []*unstructured.Unstructured
	waitPodSelector string
}

func hcloudCSITeardownObjects() []storageTeardownStage {
	dummy := hcloudCSIObjects(model.StorageBackend{
		Name:        hcloudCSIStorageBackend,
		FS:          "ext4",
		Endpoint:    "https://api.hetzner.cloud/v1",
		CA:          "placeholder",
		SecretHash:  "0000000000000000",
		Credentials: map[string]string{"token": "placeholder"},
	})
	byKey := map[string]*unstructured.Unstructured{}
	for _, o := range dummy {
		byKey[o.GetKind()+"/"+o.GetName()] = o
	}
	return []storageTeardownStage{
		{
			label: "storage class and CSI driver",
			objs: []*unstructured.Unstructured{
				byKey["StorageClass/"+hcloudStorageClass],
				byKey["CSIDriver/"+hcloudCSIDriverName],
			},
		},
		{
			label:           hcloudControllerName,
			objs:            []*unstructured.Unstructured{byKey["Deployment/"+hcloudControllerName]},
			waitPodSelector: hcloudCSIControllerPodSelectorString(),
		},
		{
			label:           hcloudNodeName,
			objs:            []*unstructured.Unstructured{byKey["DaemonSet/"+hcloudNodeName]},
			waitPodSelector: hcloudCSINodePodSelectorString(),
		},
		{
			label: "credentials and CA",
			objs: []*unstructured.Unstructured{
				byKey["Secret/"+hcloudSecretName],
				byKey["ConfigMap/"+hcloudCAConfigMapName],
			},
		},
		{
			label: "RBAC and service accounts",
			objs: []*unstructured.Unstructured{
				byKey["ClusterRoleBinding/"+hcloudControllerName],
				byKey["ClusterRole/"+hcloudControllerName],
				byKey["ServiceAccount/"+hcloudNodeName],
				byKey["ServiceAccount/"+hcloudControllerName],
			},
		},
	}
}

func storageRecordObject(entries []clusterEntry) *unstructured.Unstructured {
	lines := make([]string, 0, len(entries))
	for _, e := range entries {
		lines = append(lines, e.String())
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      hcloudStorageStateName,
			"namespace": systemNamespace,
			"labels":    storageLabels(partHCloudCSI, hcloudCSIStorageBackend, ""),
		},
		"data": map[string]any{
			"objects": strings.Join(lines, "\n"),
		},
	}}
}

func (a *api) readStorageRecord(ctx context.Context) ([]clusterEntry, bool, error) {
	cm, err := a.client.CoreV1().ConfigMaps(systemNamespace).Get(ctx, hcloudStorageStateName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading %s storage record: %w", hcloudCSIStorageBackend, err)
	}
	if !ownedByStorage(cm, hcloudCSIStorageBackend) {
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

func (a *api) writeStorageRecord(ctx context.Context, entries []clusterEntry) error {
	return a.put(ctx, storageRecordObject(entries), refuseForeignOrTerminating(func(live metav1.Object) bool {
		return ownedByStorage(live, hcloudCSIStorageBackend)
	}))
}

func (a *api) deleteRecordedStorage(ctx context.Context, entry clusterEntry) error {
	return a.deleteRecordedOwned(ctx, entry, func(live metav1.Object) bool {
		return ownedByStorage(live, hcloudCSIStorageBackend)
	})
}

func hcloudCSIObjects(cfg model.StorageBackend) []*unstructured.Unstructured {
	fsType := cfg.FS
	if fsType == "" {
		fsType = "ext4"
	}
	commonLabels := func(component string) map[string]any {
		return versionedStorageLabels(partHCloudCSI, hcloudCSIStorageBackend, component, cfg.Version)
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
		caHashAnnotation:     "",
	}
	if cfg.Endpoint != "" {
		driverEnv = append(driverEnv, map[string]any{"name": "HCLOUD_ENDPOINT", "value": cfg.Endpoint})
	}
	if cfg.CA != "" {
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
		ctrlPodAnnotations[caHashAnnotation] = model.StorageSecretHash(cfg.CA)
	}

	ctrlPodLabels := commonLabels(componentController)
	nodePodLabels := commonLabels(componentNode)

	objs := []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ServiceAccount",
			"metadata": map[string]any{
				"name":      hcloudControllerName,
				"namespace": hcloudCSINamespace,
				"labels":    commonLabels("controller"),
			},
		}},
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ServiceAccount",
			"metadata": map[string]any{
				"name":      hcloudNodeName,
				"namespace": hcloudCSINamespace,
				"labels":    commonLabels("node"),
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRole",
			"metadata": map[string]any{
				"name":   hcloudControllerName,
				"labels": commonLabels("controller"),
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
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRoleBinding",
			"metadata": map[string]any{
				"name":   hcloudControllerName,
				"labels": commonLabels("controller"),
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
					"namespace": hcloudCSINamespace,
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata": map[string]any{
				"name":      hcloudSecretName,
				"namespace": hcloudCSINamespace,
				"labels":    commonLabels("controller"),
				"annotations": map[string]any{
					secretHashAnnotation: cfg.SecretHash,
				},
			},
			"type": "Opaque",
			"data": map[string]any{
				"token": base64.StdEncoding.EncodeToString([]byte(cfg.Credentials["token"])),
			},
		}},
	}

	if cfg.CA != "" {
		objs = append(objs, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      hcloudCAConfigMapName,
				"namespace": hcloudCSINamespace,
				"labels":    commonLabels("controller"),
			},
			"data": map[string]any{
				"hcloud-ca.pem": cfg.CA,
			},
		}})
	}

	objs = append(objs,
		&unstructured.Unstructured{Object: map[string]any{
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
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "storage.k8s.io/v1",
			"kind":       "StorageClass",
			"metadata": map[string]any{
				"name":   hcloudStorageClass,
				"labels": commonLabels(""),
			},
			"provisioner":          hcloudCSIDriverName,
			"volumeBindingMode":    "WaitForFirstConsumer",
			"allowVolumeExpansion": true,
			"reclaimPolicy":        "Delete",
			"parameters": map[string]any{
				"fsType": fsType,
			},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      hcloudControllerName,
				"namespace": hcloudCSINamespace,
				"labels":    commonLabels("controller"),
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"selector": map[string]any{
					"matchLabels": hcloudCSIControllerSelector(),
				},
				"template": map[string]any{
					"metadata": map[string]any{
						"labels":      ctrlPodLabels,
						"annotations": ctrlPodAnnotations,
					},
					"spec": map[string]any{
						"serviceAccountName": hcloudControllerName,
						"priorityClassName":  "system-cluster-critical",
						"containers": []any{
							map[string]any{
								"name":            "hcloud-csi-driver",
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
								"args":            []any{"--csi-address=/run/csi/socket", "--feature-gates=Topology=true", "--default-fstype=" + fsType},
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
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "DaemonSet",
			"metadata": map[string]any{
				"name":      hcloudNodeName,
				"namespace": hcloudCSINamespace,
				"labels":    commonLabels("node"),
			},
			"spec": map[string]any{
				"selector": map[string]any{
					"matchLabels": hcloudCSINodeSelector(),
				},
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": nodePodLabels,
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
								"name":            "hcloud-csi-driver",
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
		}},
	)
	return objs
}
