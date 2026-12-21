package console

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/store"
)

type storageOptionFieldView struct {
	Spec        model.StorageOptionSpec
	Value       string
	IsMultiline bool
}

type storageCredFieldView struct {
	Spec      model.StorageCredentialSpec
	SecretRef string
}

type storageProviderFormView struct {
	Spec           model.StorageProviderSpec
	Enabled        bool
	Version        string
	SecretPresent  bool
	ProviderFields []storageOptionFieldView
	BackendFields  []storageOptionFieldView
	CredFields     []storageCredFieldView
	ExtraBackends  string
}

type clusterConflictDiff struct {
	Field    string
	Current  string
	Proposed string
}

type clusterPage struct {
	shell
	Snapshot        ClusterSnapshotView
	Form            ClusterConfigForm
	StorageViews    []storageProviderFormView
	StorageBackends []string
	Plan            *ClusterPlanView
	CredentialsSent bool
	Conflict        bool
	Conflicts       []clusterConflictDiff
	Error           string
}

func (c *Console) requireClusterManager(w http.ResponseWriter, r *http.Request) bool {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return false
	}
	if c.cluster == nil {
		renderProblem(w, http.StatusNotFound, shell{
			Title:   "Not found",
			Problem: "Cluster management is not enabled.",
		})
		return false
	}
	return true
}

func (c *Console) handleClusterPage(w http.ResponseWriter, r *http.Request) {
	if !c.requireClusterManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	snap, err := c.cluster.ClusterSnapshot(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "reading cluster snapshot", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:            "Error",
			Section:          sectionCluster,
			Drawer:           buildDrawer(refs, "", ""),
			CanManageCluster: true,
			Problem:          "The cluster configuration can't be read.",
		})
		return
	}
	form := clusterFormFromSnapshot(snap)
	c.renderClusterPage(w, http.StatusOK, refs, snap, form, nil, false, "")
}

func (c *Console) handleClusterPost(w http.ResponseWriter, r *http.Request) {
	if !c.requireClusterManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	snap, err := c.cluster.ClusterSnapshot(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "reading cluster snapshot", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:            "Error",
			Section:          sectionCluster,
			Drawer:           buildDrawer(refs, "", ""),
			CanManageCluster: true,
			Problem:          "The cluster configuration can't be read.",
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		form := clusterFormFromSnapshot(snap)
		c.renderClusterPage(w, formParseStatus(err), refs, snap, form, nil, false, "Invalid form submission.")
		return
	}

	form, credsSent, parseErr := parseClusterForm(r, snap)
	if parseErr != nil {
		stripClusterFormCredentials(&form)
		c.renderClusterPage(w, http.StatusBadRequest, refs, snap, form, nil, false, parseErr.Error())
		return
	}

	action := strings.TrimSpace(r.FormValue("action"))
	switch action {
	case "plan":
		plan, err := c.cluster.PlanCluster(ctx, form)
		if err != nil {
			stripClusterFormCredentials(&form)
			code := statusForAppError(err)
			msg := friendlyMutationError(err)
			if code == http.StatusBadGateway || code == http.StatusInternalServerError {
				slog.ErrorContext(ctx, "planning cluster changes from console", "err", err)
				msg = "Could not plan cluster changes."
			}
			c.renderClusterPage(w, code, refs, snap, form, nil, false, msg)
			return
		}
		stripClusterFormCredentials(&form)
		form.ClusterRevision = plan.ClusterRevision
		c.renderClusterPage(w, http.StatusOK, refs, snap, form, &plan, credsSent, "")
		return

	case "apply":
		if form.ClusterRevision != snap.ClusterRevision {
			stripClusterFormCredentials(&form)
			c.renderClusterConflict(ctx, w, refs, snap, form,
				"Cluster configuration changed meanwhile. Review the conflicting values and preview against the latest revision before applying.")
			return
		}
		plan, err := c.cluster.PlanCluster(ctx, form)
		if err != nil {
			stripClusterFormCredentials(&form)
			code := statusForAppError(err)
			msg := friendlyMutationError(err)
			if code == http.StatusBadGateway || code == http.StatusInternalServerError {
				slog.ErrorContext(ctx, "planning cluster apply from console", "err", err)
				msg = "Could not plan cluster changes."
			}
			c.renderClusterPage(w, code, refs, snap, form, nil, false, msg)
			return
		}
		if len(plan.MissingSecrets) > 0 {
			stripClusterFormCredentials(&form)
			c.renderClusterPage(w, http.StatusUnprocessableEntity, refs, snap, form, &plan, false,
				"Missing required storage credentials: "+strings.Join(plan.MissingSecrets, ", "))
			return
		}
		op, err := c.cluster.ApplyCluster(ctx, form)
		if err != nil {
			stripClusterFormCredentials(&form)
			code := statusForAppError(err)
			msg := friendlyMutationError(err)
			if errors.Is(err, store.ErrRevisionMismatch) {
				if latest, lerr := c.cluster.ClusterSnapshot(ctx); lerr == nil {
					snap = latest
				}
				c.renderClusterConflict(ctx, w, refs, snap, form, msg)
				return
			}
			if code == http.StatusBadGateway || code == http.StatusInternalServerError {
				slog.ErrorContext(ctx, "applying cluster changes from console", "err", err)
				msg = "Could not start cluster apply."
			}
			c.renderClusterPage(w, code, refs, snap, form, nil, false, msg)
			return
		}
		http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
		return

	default:
		stripClusterFormCredentials(&form)
		c.renderClusterPage(w, http.StatusBadRequest, refs, snap, form, nil, false, "Unsupported action.")
	}
}

func (c *Console) handleClusterExport(w http.ResponseWriter, r *http.Request) {
	if !c.requireClusterManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	data, err := c.cluster.ExportCluster(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "exporting cluster.yaml from console", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:            "Error",
			Section:          sectionCluster,
			CanManageCluster: true,
			Problem:          "Could not export cluster.yaml.",
		})
		return
	}
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="cluster.yaml"`)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (c *Console) handleOperationEvents(w http.ResponseWriter, r *http.Request) {
	if !c.hasSession(r) {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	if c.cluster == nil {
		http.NotFound(w, r)
		return
	}
	id := r.PathValue("id")
	if id == "" {
		http.Error(w, "operation id is required", http.StatusBadRequest)
		return
	}
	var afterSeq int64
	rawAfter := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if rawAfter == "" {
		rawAfter = strings.TrimSpace(r.URL.Query().Get("after"))
	}
	if rawAfter != "" {
		v, err := strconv.ParseInt(rawAfter, 10, 64)
		if err != nil || v < 0 {
			http.Error(w, "invalid Last-Event-ID", http.StatusBadRequest)
			return
		}
		afterSeq = v
	}

	events, unsub, err := c.cluster.SubscribeOperation(r.Context(), id, afterSeq)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			http.NotFound(w, r)
		case errors.Is(err, operations.ErrTooManySubscribers):
			http.Error(w, "too many concurrent event subscribers", http.StatusTooManyRequests)
		case errors.Is(err, operations.ErrManagerClosed):
			http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		default:
			slog.ErrorContext(r.Context(), "subscribing to console operation events", "id", id, "err", err)
			http.Error(w, "could not stream operation events", http.StatusInternalServerError)
		}
		return
	}
	defer unsub()

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, sanitizeConsoleSSE(ev.Type), sanitizeConsoleSSE(ev.PayloadJSON)); err != nil {
				return
			}
			_ = rc.Flush()
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			_ = rc.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func sanitizeConsoleSSE(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

func clusterFormFromSnapshot(snap ClusterSnapshotView) ClusterConfigForm {
	provs := make(map[string]ClusterStorageProviderForm, len(snap.StorageProviders))
	for k, p := range snap.StorageProviders {
		provs[k] = ClusterStorageProviderForm{
			Name:       p.Name,
			Enabled:    p.Enabled,
			Version:    p.Version,
			Options:    maps.Clone(p.Options),
			SecretRefs: maps.Clone(p.SecretRefs),
			Backends:   cloneNestedMap(p.Backends),
		}
	}
	return ClusterConfigForm{
		Ref:                  snap.Ref,
		ClusterRevision:      snap.ClusterRevision,
		Domain:               snap.Domain,
		ACMEEmail:            snap.ACME.Email,
		ACMEServer:           snap.ACME.Server,
		ACMECA:               snap.ACME.CA,
		MetricsServer:        snap.MetricsServer,
		MetricsServerVersion: snap.MetricsServerVersion,
		StorageDefault:       cmp.Or(snap.StorageDefault, "local"),
		StorageProviders:     provs,
	}
}

func parseClusterForm(r *http.Request, snap ClusterSnapshotView) (ClusterConfigForm, bool, error) {
	rawRev := strings.TrimSpace(r.FormValue("cluster_revision"))
	rev, err := strconv.ParseInt(rawRev, 10, 64)
	if err != nil || rev < 0 {
		return clusterFormFromSnapshot(snap), false, errors.New("missing or invalid cluster_revision")
	}

	form := ClusterConfigForm{
		Ref:                  snap.Ref,
		ClusterRevision:      rev,
		Domain:               strings.TrimSpace(r.FormValue("domain")),
		ACMEEmail:            strings.TrimSpace(r.FormValue("acme_email")),
		ACMEServer:           strings.TrimSpace(r.FormValue("acme_server")),
		ACMECA:               strings.TrimSpace(r.FormValue("acme_ca")),
		MetricsServer:        r.FormValue("metrics_server") == "on" || r.FormValue("metrics_server") == "true",
		MetricsServerVersion: strings.TrimSpace(r.FormValue("metrics_server_version")),
		StorageDefault:       cmp.Or(strings.TrimSpace(r.FormValue("storage_default")), "local"),
		StorageProviders:     map[string]ClusterStorageProviderForm{},
	}
	if !form.MetricsServer {
		form.MetricsServerVersion = ""
	}

	credsSent := false
	for _, sp := range snap.ProviderSpecs {
		if sp.BuiltIn {
			continue
		}
		enabled := r.FormValue("storage_provider_"+sp.Name) == "on" || r.FormValue("storage_provider_"+sp.Name) == "true"
		pf := ClusterStorageProviderForm{
			Name:       sp.Name,
			Enabled:    enabled,
			Version:    strings.TrimSpace(r.FormValue("storage_version_" + sp.Name)),
			Options:    map[string]string{},
			SecretRefs: map[string]string{},
		}
		for _, opt := range sp.ProviderOptions {
			if val := strings.TrimSpace(r.FormValue("storage_provopt_" + sp.Name + "_" + opt.Name)); val != "" {
				pf.Options[opt.Name] = val
			}
		}
		for _, cs := range sp.Credentials {
			ref := strings.TrimSpace(r.FormValue("storage_credref_" + sp.Name + "_" + cs.Name))
			if ref == "" {
				ref = cs.DefaultSecretKey
			}
			if ref != "" {
				pf.SecretRefs[cs.Name] = ref
			}
			if enabled {
				if val := r.FormValue("storage_cred_" + sp.Name + "_" + cs.Name); val != "" {
					if pf.Credentials == nil {
						pf.Credentials = map[string]string{}
					}
					pf.Credentials[cs.Name] = val
					credsSent = true
				}
			}
		}

		extraRaw := strings.TrimSpace(r.FormValue("storage_backends_" + sp.Name))
		if enabled && extraRaw != "" {
			backends, berr := parseExtraBackendsLines(extraRaw)
			if berr != nil {
				form.StorageProviders[sp.Name] = pf
				return form, credsSent, fmt.Errorf("storage %s backends: %w", sp.Name, berr)
			}
			pf.Backends = backends
		} else {
			bOpts := map[string]string{}
			for _, opt := range sp.BackendOptions {
				if val := strings.TrimSpace(r.FormValue("storage_backopt_" + sp.Name + "_" + opt.Name)); val != "" {
					bOpts[opt.Name] = val
				}
			}
			pf.Backends = map[string]map[string]string{sp.Name: bOpts}
		}
		form.StorageProviders[sp.Name] = pf
	}

	return form, credsSent, nil
}

func parseExtraBackendsLines(raw string) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		name := fields[0]
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("duplicate backend %q", name)
		}
		opts := map[string]string{}
		for _, kv := range fields[1:] {
			k, v, ok := strings.Cut(kv, "=")
			if !ok || k == "" || v == "" {
				return nil, fmt.Errorf("invalid backend option %q (expected key=value)", kv)
			}
			if _, dup := opts[k]; dup {
				return nil, fmt.Errorf("duplicate option %q on backend %q", k, name)
			}
			opts[k] = v
		}
		out[name] = opts
	}
	return out, nil
}

func formatExtraBackendsLines(provName string, backends map[string]map[string]string) string {
	if len(backends) == 0 {
		return ""
	}
	if len(backends) == 1 {
		if _, onlyDefault := backends[provName]; onlyDefault {
			return ""
		}
	}
	var lines []string
	for _, bn := range slices.Sorted(maps.Keys(backends)) {
		opts := backends[bn]
		parts := []string{bn}
		for _, k := range slices.Sorted(maps.Keys(opts)) {
			if opts[k] != "" {
				parts = append(parts, k+"="+opts[k])
			}
		}
		lines = append(lines, strings.Join(parts, " "))
	}
	return strings.Join(lines, "\n")
}

func stripClusterFormCredentials(form *ClusterConfigForm) {
	for k, pf := range form.StorageProviders {
		pf.Credentials = nil
		form.StorageProviders[k] = pf
	}
}

func cloneNestedMap(m map[string]map[string]string) map[string]map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]map[string]string, len(m))
	for k, v := range m {
		out[k] = maps.Clone(v)
	}
	return out
}

func (c *Console) renderClusterConflict(
	ctx context.Context,
	w http.ResponseWriter,
	refs []model.EnvironmentRef,
	snap ClusterSnapshotView,
	form ClusterConfigForm,
	errMsg string,
) {
	conflicts := diffClusterConflict(snap, form)
	var planPtr *ClusterPlanView
	if p, perr := c.cluster.PlanCluster(ctx, form); perr == nil {
		planPtr = &p
	}
	c.renderClusterPageWithConflict(w, http.StatusConflict, refs, snap, form, planPtr, false, true, conflicts, errMsg)
}

func diffClusterConflict(snap ClusterSnapshotView, form ClusterConfigForm) []clusterConflictDiff {
	var diffs []clusterConflictDiff
	fmtOrNone := func(s string) string {
		if strings.TrimSpace(s) == "" {
			return "(none)"
		}
		return s
	}
	fmtBool := func(b bool) string {
		if b {
			return "enabled"
		}
		return "disabled"
	}
	if snap.Domain != form.Domain {
		diffs = append(diffs, clusterConflictDiff{
			Field:    "Domain",
			Current:  fmtOrNone(snap.Domain),
			Proposed: fmtOrNone(form.Domain),
		})
	}
	if snap.ACME.Email != form.ACMEEmail {
		diffs = append(diffs, clusterConflictDiff{
			Field:    "ACME email",
			Current:  fmtOrNone(snap.ACME.Email),
			Proposed: fmtOrNone(form.ACMEEmail),
		})
	}
	if snap.ACME.Server != form.ACMEServer {
		diffs = append(diffs, clusterConflictDiff{
			Field:    "ACME server",
			Current:  fmtOrNone(snap.ACME.Server),
			Proposed: fmtOrNone(form.ACMEServer),
		})
	}
	if snap.ACME.CA != form.ACMECA {
		curCA, propCA := "(none)", "(none)"
		if strings.TrimSpace(snap.ACME.CA) != "" {
			curCA = "configured"
		}
		if strings.TrimSpace(form.ACMECA) != "" {
			propCA = "configured"
		}
		diffs = append(diffs, clusterConflictDiff{
			Field:    "ACME CA",
			Current:  curCA,
			Proposed: propCA,
		})
	}
	if snap.MetricsServer != form.MetricsServer {
		diffs = append(diffs, clusterConflictDiff{
			Field:    "Metrics server",
			Current:  fmtBool(snap.MetricsServer),
			Proposed: fmtBool(form.MetricsServer),
		})
	} else if snap.MetricsServer && snap.MetricsServerVersion != form.MetricsServerVersion {
		diffs = append(diffs, clusterConflictDiff{
			Field:    "Metrics server version",
			Current:  fmtOrNone(snap.MetricsServerVersion),
			Proposed: fmtOrNone(form.MetricsServerVersion),
		})
	}
	curDef := cmp.Or(snap.StorageDefault, "local")
	propDef := cmp.Or(form.StorageDefault, "local")
	if curDef != propDef {
		diffs = append(diffs, clusterConflictDiff{
			Field:    "Default storage backend",
			Current:  curDef,
			Proposed: propDef,
		})
	}
	for _, sp := range snap.ProviderSpecs {
		if sp.BuiltIn {
			continue
		}
		curP := snap.StorageProviders[sp.Name]
		propP := form.StorageProviders[sp.Name]
		if curP.Enabled != propP.Enabled {
			diffs = append(diffs, clusterConflictDiff{
				Field:    "Storage provider " + sp.Name,
				Current:  fmtBool(curP.Enabled),
				Proposed: fmtBool(propP.Enabled),
			})
		} else if curP.Enabled && curP.Version != propP.Version {
			diffs = append(diffs, clusterConflictDiff{
				Field:    "Storage provider " + sp.Name + " version",
				Current:  fmtOrNone(curP.Version),
				Proposed: fmtOrNone(propP.Version),
			})
		}
	}
	return diffs
}

func (c *Console) renderClusterPage(
	w http.ResponseWriter,
	code int,
	refs []model.EnvironmentRef,
	snap ClusterSnapshotView,
	form ClusterConfigForm,
	plan *ClusterPlanView,
	credsSent bool,
	errMsg string,
) {
	c.renderClusterPageWithConflict(w, code, refs, snap, form, plan, credsSent, false, nil, errMsg)
}

func (c *Console) renderClusterPageWithConflict(
	w http.ResponseWriter,
	code int,
	refs []model.EnvironmentRef,
	snap ClusterSnapshotView,
	form ClusterConfigForm,
	plan *ClusterPlanView,
	credsSent bool,
	conflict bool,
	conflicts []clusterConflictDiff,
	errMsg string,
) {
	var storageViews []storageProviderFormView
	backends := []string{"local"}
	for _, sp := range snap.ProviderSpecs {
		if sp.BuiltIn {
			continue
		}
		pf := form.StorageProviders[sp.Name]
		var provFields []storageOptionFieldView
		for _, opt := range sp.ProviderOptions {
			provFields = append(provFields, storageOptionFieldView{
				Spec:        opt,
				Value:       pf.Options[opt.Name],
				IsMultiline: opt.Kind == model.StorageOptionPEM,
			})
		}
		defaultBackOpts := pf.Backends[sp.Name]
		var backFields []storageOptionFieldView
		for _, opt := range sp.BackendOptions {
			backFields = append(backFields, storageOptionFieldView{
				Spec:  opt,
				Value: cmp.Or(defaultBackOpts[opt.Name], opt.Default),
			})
		}
		var credFields []storageCredFieldView
		for _, cs := range sp.Credentials {
			credFields = append(credFields, storageCredFieldView{
				Spec:      cs,
				SecretRef: cmp.Or(pf.SecretRefs[cs.Name], cs.DefaultSecretKey),
			})
		}
		storageViews = append(storageViews, storageProviderFormView{
			Spec:           sp,
			Enabled:        pf.Enabled,
			Version:        pf.Version,
			SecretPresent:  snap.SecretPresent[sp.Name],
			ProviderFields: provFields,
			BackendFields:  backFields,
			CredFields:     credFields,
			ExtraBackends:  formatExtraBackendsLines(sp.Name, pf.Backends),
		})
		if len(pf.Backends) > 0 {
			for _, bn := range slices.Sorted(maps.Keys(pf.Backends)) {
				if !slices.Contains(backends, bn) {
					backends = append(backends, bn)
				}
			}
		} else if !slices.Contains(backends, sp.Name) {
			backends = append(backends, sp.Name)
		}
	}

	render(w, code, "cluster.html", clusterPage{
		shell: shell{
			Title:            "Cluster",
			Section:          sectionCluster,
			Drawer:           buildDrawer(refs, "", ""),
			CanManageCluster: true,
			Breadcrumbs: []breadcrumb{
				{Label: "Cluster"},
			},
		},
		Snapshot:        snap,
		Form:            form,
		StorageViews:    storageViews,
		StorageBackends: backends,
		Plan:            plan,
		CredentialsSent: credsSent,
		Conflict:        conflict,
		Conflicts:       conflicts,
		Error:           errMsg,
	})
}
