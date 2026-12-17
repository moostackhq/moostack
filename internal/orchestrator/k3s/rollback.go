package k3s

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	imagePullBackOffGrace    = 15 * time.Second
	maxDiagnosticLogLines    = 20
	maxDiagnosticLogBytes    = 4096
	maxDiagnosticLogRead     = 256 << 10
	diagnosticLogReadTimeout = 5 * time.Second
	rollbackTimeout          = 2 * time.Minute
	rolloutPollInterval      = time.Second
	recordRestoreTimeout     = 30 * time.Second
	kubeletMissingLogPrefix  = "unable to retrieve container logs for "
)

var immediateFailFastReasons = []string{
	"InvalidImageName",
	"CreateContainerConfigError",
	"CreateContainerError",
	"RunContainerError",
}

func (a *api) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

func (a *api) rollbackLimit() time.Duration {
	if a.rollbackBudget > 0 {
		return a.rollbackBudget
	}
	return rollbackTimeout
}

func (a *api) pollEvery() time.Duration {
	if a.pollInterval > 0 {
		return a.pollInterval
	}
	return rolloutPollInterval
}

type recordSnapshot struct {
	defaultHosts string
	hasLabel     bool
}

type objectSnapshot struct {
	entry    string
	kind     string
	name     string
	uid      types.UID
	obj      *unstructured.Unstructured
	wasReady bool
}

type deployPhases struct {
	phase1             []*unstructured.Unstructured
	phase2             []*unstructured.Unstructured
	plannedDeployments map[string]bool
	existed            map[string]bool
	snapshots          map[string]*objectSnapshot
	snapshotOrder      []string
}

func (a *api) preparePhases(ctx context.Context, app model.App, own []*unstructured.Unstructured, fresh bool, before []string) (deployPhases, error) {
	var netpols, claims, secrets, services, deployments, ingresses, crons, other []*unstructured.Unstructured
	plannedDeployments := map[string]bool{}
	for _, o := range own {
		switch o.GetKind() {
		case "NetworkPolicy":
			netpols = append(netpols, o)
		case claimKind:
			claims = append(claims, o)
		case "Secret":
			secrets = append(secrets, o)
		case "Service":
			services = append(services, o)
		case "Deployment":
			deployments = append(deployments, o)
			plannedDeployments[o.GetName()] = true
		case "Ingress":
			ingresses = append(ingresses, o)
		case "CronJob":
			crons = append(crons, o)
		default:
			other = append(other, o)
		}
	}

	out := deployPhases{
		plannedDeployments: plannedDeployments,
		existed:            map[string]bool{},
		snapshots:          map[string]*objectSnapshot{},
	}

	var finalizeServices []*unstructured.Unstructured
	phase1Services := make([]*unstructured.Unstructured, 0, len(services))

	if !fresh {
		snapshotTargets := slices.Concat(netpols, services, deployments)
		for _, o := range snapshotTargets {
			live, err := a.live(ctx, o)
			if err != nil {
				return deployPhases{}, err
			}
			if live == nil {
				continue
			}
			entry := recorded(o)
			out.existed[entry] = true
			if !ownedBy(app.Ref(), live) {
				continue
			}
			restore, wasReady := snapshotForRestore(live)
			out.snapshots[entry] = &objectSnapshot{
				entry:    entry,
				kind:     o.GetKind(),
				name:     o.GetName(),
				uid:      live.GetUID(),
				obj:      restore,
				wasReady: wasReady,
			}
			out.snapshotOrder = append(out.snapshotOrder, entry)
		}
		for _, o := range slices.Concat(claims, secrets, other) {
			entry := recorded(o)
			if has(before, entry) {
				out.existed[entry] = true
				continue
			}
			live, err := a.live(ctx, o)
			if err != nil {
				return deployPhases{}, err
			}
			if live != nil {
				out.existed[entry] = true
			}
		}
		for _, svc := range services {
			entry := recorded(svc)
			if snap := out.snapshots[entry]; snap != nil {
				if bridged, changed := bridgeService(svc, snap.obj); changed {
					phase1Services = append(phase1Services, bridged)
					finalizeServices = append(finalizeServices, svc)
					continue
				}
			}
			phase1Services = append(phase1Services, svc)
		}
	} else {
		phase1Services = services
	}

	out.phase1 = slices.Concat(netpols, claims, secrets, phase1Services, deployments, other)
	out.phase2 = slices.Concat(ingresses, crons, finalizeServices)
	return out, nil
}

func snapshotForRestore(live *unstructured.Unstructured) (*unstructured.Unstructured, bool) {
	labels := map[string]any{}
	for k, v := range live.GetLabels() {
		labels[k] = v
	}
	baseMeta := map[string]any{
		"name":      live.GetName(),
		"namespace": live.GetNamespace(),
		"labels":    labels,
	}
	switch live.GetKind() {
	case "NetworkPolicy":
		spec, _, _ := unstructured.NestedMap(live.Object, "spec")
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": live.GetAPIVersion(),
			"kind":       live.GetKind(),
			"metadata":   baseMeta,
			"spec":       runtime.DeepCopyJSON(spec),
		}}, false
	case "Service":
		spec := map[string]any{}
		if sel, found, _ := unstructured.NestedMap(live.Object, "spec", "selector"); found && sel != nil {
			spec["selector"] = runtime.DeepCopyJSON(sel)
		}
		if ports, found, _ := unstructured.NestedSlice(live.Object, "spec", "ports"); found && len(ports) > 0 {
			cleaned := make([]any, 0, len(ports))
			for _, raw := range ports {
				pm, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				entry := map[string]any{}
				for _, key := range []string{"name", "port", "protocol", "targetPort"} {
					if v, exists := pm[key]; exists && v != nil {
						entry[key] = runtime.DeepCopyJSONValue(v)
					}
				}
				if len(entry) > 0 {
					cleaned = append(cleaned, entry)
				}
			}
			spec["ports"] = cleaned
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": live.GetAPIVersion(),
			"kind":       live.GetKind(),
			"metadata":   baseMeta,
			"spec":       spec,
		}}, false
	case "Deployment":
		spec, _, _ := unstructured.NestedMap(live.Object, "spec")
		specCopy := runtime.DeepCopyJSON(spec)
		if tmpl, ok := specCopy["template"].(map[string]any); ok {
			if metaMap, ok := tmpl["metadata"].(map[string]any); ok {
				delete(metaMap, "creationTimestamp")
			}
		}
		if strat, ok := specCopy["strategy"].(map[string]any); ok {
			if strat["type"] == string(appsv1.RecreateDeploymentStrategyType) {
				delete(strat, "rollingUpdate")
			}
		}
		var dep appsv1.Deployment
		wasReady := false
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(live.Object, &dep); err == nil {
			wasReady = deploymentRestoredReady(dep) == ""
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": live.GetAPIVersion(),
			"kind":       live.GetKind(),
			"metadata":   baseMeta,
			"spec":       specCopy,
		}}, wasReady
	default:
		cp := live.DeepCopy()
		cp.SetUID("")
		cp.SetResourceVersion("")
		cp.SetGeneration(0)
		cp.SetCreationTimestamp(metav1.Time{})
		cp.SetManagedFields(nil)
		unstructured.RemoveNestedField(cp.Object, "status")
		return cp, false
	}
}

func servicePortsOf(o *unstructured.Unstructured) []int64 {
	rawPorts, found, _ := unstructured.NestedSlice(o.Object, "spec", "ports")
	if !found {
		return nil
	}
	var ports []int64
	for _, raw := range rawPorts {
		pm, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		switch v := pm["port"].(type) {
		case int64:
			if v > 0 {
				ports = append(ports, v)
			}
		case float64:
			if int64(v) > 0 {
				ports = append(ports, int64(v))
			}
		case int:
			if v > 0 {
				ports = append(ports, int64(v))
			}
		}
	}
	return ports
}

func bridgeService(planned, live *unstructured.Unstructured) (*unstructured.Unstructured, bool) {
	plannedPorts := servicePortsOf(planned)
	if len(plannedPorts) == 0 {
		return planned, false
	}
	livePorts := servicePortsOf(live)
	if len(livePorts) == 0 {
		return planned, false
	}
	var extra []int64
	for _, p := range livePorts {
		if !slices.Contains(plannedPorts, p) && !slices.Contains(extra, p) {
			extra = append(extra, p)
		}
	}
	if len(extra) == 0 {
		return planned, false
	}
	slices.Sort(extra)
	bridged := planned.DeepCopy()
	allPorts := make([]int64, 0, len(extra)+len(plannedPorts))
	allPorts = append(allPorts, extra...)
	allPorts = append(allPorts, plannedPorts...)
	portEntries := make([]any, 0, len(allPorts))
	for _, p := range allPorts {
		portEntries = append(portEntries, map[string]any{
			"name":       servicePortName(int(p)),
			"port":       p,
			"targetPort": appPortName,
		})
	}
	_ = unstructured.SetNestedSlice(bridged.Object, portEntries, "spec", "ports")
	return bridged, true
}

type pullKey struct {
	pod       types.UID
	container string
}

type failFastTracker struct {
	pullBackOffSince map[pullKey]time.Time
}

func (f *failFastTracker) check(now time.Time, all []workload, read []replicas) (error, []corev1.Pod) {
	if f.pullBackOffSince == nil {
		f.pullBackOffSince = map[pullKey]time.Time{}
	}
	activePull := map[pullKey]bool{}
	var behind []corev1.Pod
	var failErr error
	for i, w := range all {
		if w.waiting == "" && w.err == nil {
			continue
		}
		for _, p := range read[i].behind {
			behind = append(behind, p)
			if failErr != nil {
				continue
			}
			statuses := make([]corev1.ContainerStatus, 0, len(p.Status.InitContainerStatuses)+len(p.Status.ContainerStatuses))
			statuses = append(statuses, p.Status.InitContainerStatuses...)
			statuses = append(statuses, p.Status.ContainerStatuses...)
			for _, s := range statuses {
				key := pullKey{pod: p.UID, container: s.Name}
				switch {
				case s.State.Waiting != nil:
					reason := s.State.Waiting.Reason
					switch {
					case slices.Contains(immediateFailFastReasons, reason):
						failErr = formatFailFastError(s.Name, p.Name, reason, s.State.Waiting.Message)
					case reason == "CrashLoopBackOff" && s.RestartCount >= 2:
						failErr = fmt.Errorf("container %s (pod %s): CrashLoopBackOff (restarted %d times)", s.Name, p.Name, s.RestartCount)
					case reason == "ImagePullBackOff":
						activePull[key] = true
						since, ok := f.pullBackOffSince[key]
						if !ok {
							since = now
							f.pullBackOffSince[key] = since
						}
						if now.Sub(since) >= imagePullBackOffGrace {
							failErr = formatFailFastError(s.Name, p.Name, reason, s.State.Waiting.Message)
						}
					case reason == "ErrImagePull":
						if _, ok := f.pullBackOffSince[key]; ok {
							activePull[key] = true
						}
					}
				case s.State.Terminated != nil && s.State.Terminated.ExitCode != 0 && s.RestartCount >= 2:
					failErr = fmt.Errorf("container %s (pod %s): CrashLoopBackOff: exited with code %d (restarted %d times)", s.Name, p.Name, s.State.Terminated.ExitCode, s.RestartCount)
				}
				if failErr != nil {
					break
				}
			}
		}
	}
	for k := range f.pullBackOffSince {
		if !activePull[k] {
			delete(f.pullBackOffSince, k)
		}
	}
	return failErr, behind
}

func formatFailFastError(container, pod, reason, message string) error {
	msg := strings.TrimSpace(plain(message))
	if msg != "" {
		return fmt.Errorf("container %s (pod %s): %s: %s", container, pod, reason, msg)
	}
	return fmt.Errorf("container %s (pod %s): %s", container, pod, reason)
}

func boundLogTail(raw string, maxLines, maxBytes int) string {
	s := strings.TrimRight(plain(raw), "\n")
	if s == "" {
		return ""
	}
	lines := strings.Split(s, "\n")
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	s = strings.Join(lines, "\n")
	if len(s) > maxBytes {
		s = s[len(s)-maxBytes:]
		for len(s) > 0 && !utf8.RuneStart(s[0]) {
			s = s[1:]
		}
	}
	return s
}

func (a *api) podLogTail(ctx context.Context, namespace, pod, container string, preferPrevious bool) string {
	attempts := []bool{preferPrevious, !preferPrevious}
	tail := int64(maxDiagnosticLogLines)
	for _, prev := range attempts {
		callCtx, cancel := context.WithTimeout(ctx, diagnosticLogReadTimeout)
		stream, err := a.client.CoreV1().Pods(namespace).GetLogs(pod, &corev1.PodLogOptions{
			Container: container,
			Previous:  prev,
			TailLines: &tail,
		}).Stream(callCtx)
		if err != nil {
			cancel()
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(stream, maxDiagnosticLogRead))
		stream.Close()
		cancel()
		if readErr != nil && len(data) == 0 {
			continue
		}
		text := boundLogTail(string(data), maxDiagnosticLogLines, maxDiagnosticLogBytes)
		if text == "" || strings.HasPrefix(text, kubeletMissingLogPrefix) {
			continue
		}
		return text
	}
	return ""
}

func containerFailedState(s corev1.ContainerStatus) bool {
	if s.RestartCount > 0 {
		return true
	}
	if s.State.Terminated != nil && s.State.Terminated.ExitCode != 0 {
		return true
	}
	if s.LastTerminationState.Terminated != nil && s.LastTerminationState.Terminated.ExitCode != 0 {
		return true
	}
	return s.State.Waiting != nil && (s.State.Waiting.Reason == "CrashLoopBackOff" || slices.Contains(immediateFailFastReasons, s.State.Waiting.Reason))
}

func podHasFailure(p corev1.Pod) bool {
	for _, s := range p.Status.InitContainerStatuses {
		if containerFailedState(s) {
			return true
		}
	}
	for _, s := range p.Status.ContainerStatuses {
		if containerFailedState(s) {
			return true
		}
	}
	return false
}

func preferPreviousLogs(s corev1.ContainerStatus) bool {
	if s.State.Terminated != nil {
		return false
	}
	return s.State.Waiting != nil && (s.LastTerminationState.Terminated != nil || s.RestartCount > 0)
}

func (a *api) failingLogTails(ctx context.Context, namespace string, failingPods []corev1.Pod) string {
	if len(failingPods) == 0 {
		return ""
	}
	pods := slices.Clone(failingPods)
	slices.SortFunc(pods, func(x, y corev1.Pod) int {
		xf, yf := podHasFailure(x), podHasFailure(y)
		if xf != yf {
			if xf {
				return -1
			}
			return 1
		}
		return cmp.Compare(x.Name, y.Name)
	})
	var b strings.Builder
	captured := map[string]bool{}
	for _, p := range pods {
		for _, s := range p.Status.InitContainerStatuses {
			if s.Name != preStart {
				continue
			}
			if !initContainerFailing(s) {
				continue
			}
			key := p.Labels[containerLabel] + "/" + s.Name
			if captured[key] {
				continue
			}
			if text := a.podLogTail(ctx, namespace, p.Name, s.Name, preferPreviousLogs(s)); text != "" {
				captured[key] = true
				fmt.Fprintf(&b, "logs pod/%s/%s:\n%s\n", p.Name, s.Name, text)
			}
		}
		for _, s := range p.Status.ContainerStatuses {
			if s.Ready {
				continue
			}
			if !containerHasLogs(s) {
				continue
			}
			key := cmp.Or(p.Labels[containerLabel], s.Name) + "/" + s.Name
			if captured[key] {
				continue
			}
			if text := a.podLogTail(ctx, namespace, p.Name, s.Name, preferPreviousLogs(s)); text != "" {
				captured[key] = true
				fmt.Fprintf(&b, "logs pod/%s/%s:\n%s\n", p.Name, s.Name, text)
			}
		}
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func initContainerFailing(s corev1.ContainerStatus) bool {
	if s.RestartCount > 0 {
		return true
	}
	if s.State.Terminated != nil && s.State.Terminated.ExitCode != 0 {
		return true
	}
	if s.LastTerminationState.Terminated != nil && s.LastTerminationState.Terminated.ExitCode != 0 {
		return true
	}
	if s.State.Waiting != nil && s.State.Waiting.Reason == "CrashLoopBackOff" {
		return true
	}
	return s.State.Running != nil
}

func containerHasLogs(s corev1.ContainerStatus) bool {
	if s.RestartCount > 0 || s.State.Running != nil || s.State.Terminated != nil || s.LastTerminationState.Terminated != nil {
		return true
	}
	return s.State.Waiting != nil && s.State.Waiting.Reason == "CrashLoopBackOff"
}

func (a *api) diagnosticsWithLogs(ctx context.Context, namespace string, failingPods []corev1.Pod) string {
	diagCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	base := a.podsAndEventsWithCtx(diagCtx, namespace)
	logs := a.failingLogTails(diagCtx, namespace, failingPods)
	if logs == "" {
		return plain(base)
	}
	if base == "" {
		return plain(logs)
	}
	return plain(base + "\n" + logs)
}

func isConnectionLost(err error) bool {
	if err == nil || errors.Is(err, errNotInTime) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNABORTED) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && !errors.Is(urlErr.Err, context.Canceled) && !errors.Is(urlErr.Err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func shouldSkipRollback(ctx context.Context, err error) bool {
	if orchestrator.IsLockLost(ctx, err) {
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	return isConnectionLost(err)
}

func rollbackContext(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	base, cancelTimeout := context.WithTimeout(context.WithoutCancel(ctx), budget)
	lost := orchestrator.LockLost(ctx)
	if lost == nil {
		return base, cancelTimeout
	}
	rbCtx, cancelCause := context.WithCancelCause(base)
	done := make(chan struct{})
	var once sync.Once
	go func() {
		select {
		case <-lost:
			cancelCause(orchestrator.ErrLockLost)
		case <-done:
		case <-rbCtx.Done():
		}
	}()
	return rbCtx, func() {
		once.Do(func() {
			close(done)
			cancelCause(nil)
			cancelTimeout()
		})
	}
}

var errSnapshotReplaced = errors.New("replaced by another object")

func (a *api) restoreSnapshot(ctx context.Context, app model.AppRef, snap *objectSnapshot) (bool, error) {
	obj := snap.obj.DeepCopy()
	err := a.put(ctx, obj, func(live *unstructured.Unstructured) error {
		if snap.uid != "" && live.GetUID() != snap.uid {
			return errSnapshotReplaced
		}
		if live.GetDeletionTimestamp() != nil {
			return terminatingErr(obj, app)
		}
		return nil
	})
	if errors.Is(err, errSnapshotReplaced) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (a *api) rollback(ctx context.Context, app model.App, p plan, phases deployPhases, touched map[string]bool, created []string, scaledDeps []scaledDownDeployment, suspendedCrons []suspendedCronJob, tell func(orchestrator.Progress)) error {
	rbCtx, cancel := rollbackContext(ctx, a.rollbackLimit())
	defer cancel()
	ns := namespace(app)
	var errs []error

	var waitReady []string
	deploymentRestoreFailed := false
	restoredBySnapshot := map[string]bool{}
	restoreKindOrder := []string{"NetworkPolicy", "Deployment", "Service"}
	for _, kind := range restoreKindOrder {
		for _, entry := range phases.snapshotOrder {
			snap := phases.snapshots[entry]
			if snap == nil || snap.kind != kind || !touched[entry] {
				continue
			}
			if snap.kind == "Deployment" {
				restoredBySnapshot[snap.name] = true
			}
			restored, err := a.restoreSnapshot(rbCtx, app.Ref(), snap)
			if err != nil {
				if snap.kind == "Deployment" {
					deploymentRestoreFailed = true
				}
				errs = append(errs, fmt.Errorf("restoring %s: %w", kindAndName(snap.obj), err))
				continue
			}
			if restored && snap.kind == "Deployment" && snap.wasReady {
				waitReady = append(waitReady, snap.name)
			}
		}
	}
	for _, sd := range scaledDeps {
		if restoredBySnapshot[sd.name] {
			continue
		}
		if orchestrator.IsLockLost(rbCtx, nil) {
			break
		}
		restored, err := a.restoreScaledDeployment(rbCtx, app.Ref(), sd)
		if err != nil {
			deploymentRestoreFailed = true
			errs = append(errs, fmt.Errorf("restoring deployment/%s: %w", sd.name, err))
			continue
		}
		if restored && sd.wasReady {
			waitReady = append(waitReady, sd.name)
		}
	}
	for _, sc := range suspendedCrons {
		if orchestrator.IsLockLost(rbCtx, nil) {
			break
		}
		if err := a.restoreSuspendedCronJob(rbCtx, app.Ref(), sc); err != nil {
			errs = append(errs, fmt.Errorf("restoring cronjob/%s: %w", sc.name, err))
		}
	}

	var retainedClaims []string
	var undeleted []string
	var createdDeployments, createdOther, createdSecrets []string
	for _, entry := range created {
		if has(p.before, entry) {
			continue
		}
		switch {
		case strings.HasPrefix(entry, claimKind+"/"):
			uid, err := a.recordedUID(rbCtx, app.Ref(), entry)
			if err != nil {
				errs = append(errs, fmt.Errorf("checking %s: %w", entry, err))
				retainedClaims = append(retainedClaims, entry)
			} else if uid != "" {
				retainedClaims = append(retainedClaims, entry)
			}
		case strings.HasPrefix(entry, "Deployment.apps/"):
			createdDeployments = append(createdDeployments, entry)
		case strings.HasPrefix(entry, "Secret/"):
			createdSecrets = append(createdSecrets, entry)
		default:
			createdOther = append(createdOther, entry)
		}
	}
	deleteTargets := slices.Concat(createdDeployments, createdOther)
	if deploymentRestoreFailed {
		for _, entry := range createdSecrets {
			uid, err := a.recordedUID(rbCtx, app.Ref(), entry)
			if err != nil || uid != "" {
				undeleted = append(undeleted, entry)
			}
		}
	} else {
		deleteTargets = append(deleteTargets, createdSecrets...)
	}
	for _, entry := range deleteTargets {
		uid, err := a.recordedUID(rbCtx, app.Ref(), entry)
		if err != nil {
			errs = append(errs, fmt.Errorf("reading %s: %w", entry, err))
			undeleted = append(undeleted, entry)
			continue
		}
		if uid == "" {
			continue
		}
		if err := a.deleteRecorded(rbCtx, ns, entry, uid); err != nil {
			errs = append(errs, fmt.Errorf("deleting %s: %w", entry, err))
			undeleted = append(undeleted, entry)
		}
	}

	if len(waitReady) > 0 {
		waitSet := make(map[string]bool, len(waitReady))
		for _, name := range waitReady {
			waitSet[name] = true
		}
		waiting := "its restored workloads weren't ready in time"
		lastState := ""
		err := poll(rbCtx, a.rollbackLimit(), a.pollEvery(), func(ctx context.Context) (bool, error) {
			deps, err := a.client.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{})
			if err != nil {
				return false, err
			}
			seen := make(map[string]appsv1.Deployment, len(deps.Items))
			for _, d := range deps.Items {
				if waitSet[d.Name] && ownedBy(app.Ref(), &d) {
					seen[d.Name] = d
				}
			}
			for _, name := range waitReady {
				d, ok := seen[name]
				if !ok {
					waiting = fmt.Sprintf("deployment %s isn't present", name)
					if waiting != lastState {
						lastState = waiting
						tell(orchestrator.Progress{Step: orchestrator.RollingBack, State: waiting})
					}
					return false, nil
				}
				w := deploymentRestoredReady(d)
				if w != "" {
					waiting = w
					if waiting != lastState {
						lastState = waiting
						tell(orchestrator.Progress{Step: orchestrator.RollingBack, State: waiting})
					}
					return false, nil
				}
			}
			return true, nil
		})
		if errors.Is(err, errNotInTime) {
			errs = append(errs, fmt.Errorf("waiting for restored workloads: %s", waiting))
		} else if err != nil {
			errs = append(errs, fmt.Errorf("waiting for restored workloads: %w", err))
		}
	}

	finalRecord := union(p.before, retainedClaims)
	finalRecord = union(finalRecord, undeleted)
	if !orchestrator.IsLockLost(rbCtx, nil) {
		recCtx := rbCtx
		var recCancel context.CancelFunc
		if recCtx.Err() != nil {
			budget := min(max(a.rollbackLimit(), 5*time.Second), recordRestoreTimeout)
			recCtx, recCancel = rollbackContext(ctx, budget)
			defer recCancel()
		}
		if err := a.writeRecordWithDefaultHosts(recCtx, app, finalRecord, p.beforeRecord); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func deploymentRestoredReady(d appsv1.Deployment) string {
	w, _ := deploymentReadyState(d, false)
	return w
}

func appStateObject(app model.App, entries []string, snap recordSnapshot) *unstructured.Unstructured {
	data := map[string]any{"objects": strings.Join(entries, "\n")}
	if snap.defaultHosts != "" {
		data["default-hosts"] = snap.defaultHosts
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": appStateName, "namespace": namespaceOf(app.Ref()), "labels": appStateLabels(app.Ref(), snap.hasLabel)},
		"data":       data,
	}}
}

func (a *api) writeRecordWithDefaultHosts(ctx context.Context, app model.App, entries []string, snap recordSnapshot) error {
	if err := a.putOwn(ctx, app.Ref(), appStateObject(app, entries, snap)); err != nil {
		return fmt.Errorf("recording %s's objects: %w", app.Name, err)
	}
	return nil
}

func (a *api) recordState(ctx context.Context, app model.AppRef) ([]string, recordSnapshot, error) {
	m, err := a.client.CoreV1().ConfigMaps(namespaceOf(app)).Get(ctx, appStateName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, recordSnapshot{}, nil
	}
	if err != nil {
		return nil, recordSnapshot{}, fmt.Errorf("reading what %s's last deploy applied: %w", app.Name, err)
	}
	if m.Labels[appLabel] != app.Name {
		return nil, recordSnapshot{}, nil
	}
	entries, err := a.entries(ctx, app, m)
	if err != nil {
		return nil, recordSnapshot{}, err
	}
	return entries, recordSnapshot{
		defaultHosts: m.Data["default-hosts"],
		hasLabel:     m.Labels[defaultHostsLabel] == "true",
	}, nil
}
