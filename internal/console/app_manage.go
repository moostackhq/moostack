package console

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

const maxAppFormBytes = 256 << 10

type appFormValues struct {
	Project         string
	Environment     string
	Name            string
	ContainerName   string
	Image           string
	Port            string
	Replicas        string
	Entrypoint      string
	Command         string
	User            string
	HealthcheckPath string
	Env             string
	RouteMode       string // "none", "default", "custom"
	RouteName       string
	OrigRouteName   string
	RouteHost       string
	VolumeName      string
	VolumePath      string
	VolumeStorage   string
	VolumeSize      string
	PullServer      string
	PullUsername    string
	ClusterRevision int64
	AppRevision     int64
}

type appFormPage struct {
	shell
	Editing         bool
	ActionHref      string
	CancelHref      string
	Error           string
	Form            appFormValues
	Domain          string
	StorageBackends []string
	DefaultStorage  string
	SecretKeys      []string
}

type appSecretsPage struct {
	shell
	AppRef          model.AppRef
	AppHref         string
	ActionHref      string
	Error           string
	SecretKeys      []string
	Containers      []string
	ClusterRevision int64
	AppRevision     int64
}

type operationPage struct {
	shell
	Operation      store.Operation
	RefreshSeconds int
	BackHref       string
	BackLabel      string
	BuildLogs      []string
}

func (c *Console) requireAppManager(w http.ResponseWriter, r *http.Request) bool {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return false
	}
	if c.apps == nil {
		renderProblem(w, http.StatusNotFound, shell{
			Title:   "Not found",
			Problem: "App management is not enabled.",
		})
		return false
	}
	return true
}

func (c *Console) handleAppNewPage(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	rt, err := c.apps.ClusterRuntime(ctx)
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{
			Title:   "Error",
			Drawer:  buildDrawer(refs, "", ""),
			Problem: "The cluster can't be read.",
		})
		return
	}
	routeMode := "none"
	if rt.Domain != "" {
		routeMode = "default"
	}
	form := appFormValues{
		Project:         strings.TrimSpace(r.URL.Query().Get("project")),
		Environment:     strings.TrimSpace(r.URL.Query().Get("environment")),
		ContainerName:   "web",
		Replicas:        "1",
		RouteMode:       routeMode,
		RouteName:       "web",
		VolumeStorage:   rt.DefaultStorage,
		ClusterRevision: rt.ClusterRevision,
		AppRevision:     0,
	}
	c.renderAppForm(w, http.StatusOK, refs, rt, form, false, "/console/apps/new", "/console/", nil, "")
}

func (c *Console) handleAppNew(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	rt, err := c.apps.ClusterRuntime(ctx)
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{
			Title:   "Error",
			Drawer:  buildDrawer(refs, "", ""),
			Problem: "The cluster can't be read.",
		})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		status := formParseStatus(err)
		c.renderAppForm(w, status, refs, rt, appFormValues{ContainerName: "web", Replicas: "1", RouteMode: "none", RouteName: "web", ClusterRevision: rt.ClusterRevision}, false, "/console/apps/new", "/console/", nil, "Invalid form submission.")
		return
	}
	form, revErr := parseAppFormValues(r, nil)
	if revErr != nil {
		c.renderAppForm(w, http.StatusBadRequest, refs, rt, form, false, "/console/apps/new", "/console/", nil, revErr.Error())
		return
	}
	spec, secrets, err := buildAppSpecFromForm(form, r.FormValue("pull_password"), r.FormValue("secrets"), nil)
	if err != nil {
		c.renderAppForm(w, http.StatusUnprocessableEntity, refs, rt, form, false, "/console/apps/new", "/console/", nil, err.Error())
		return
	}
	hashes := make(map[string]string, len(secrets))
	for k, v := range secrets {
		hashes[k] = model.SecretValueHash(v)
	}
	plan, err := c.apps.PlanApp(ctx, spec, hashes, nil)
	if err != nil {
		c.renderAppForm(w, http.StatusUnprocessableEntity, refs, rt, form, false, "/console/apps/new", "/console/", nil, err.Error())
		return
	}
	if plan.Action != "create" {
		c.renderAppForm(w, http.StatusConflict, refs, rt, form, false, "/console/apps/new", "/console/", nil, fmt.Sprintf("App %s already exists on this cluster.", spec.Ref()))
		return
	}
	if len(plan.MissingSecrets) > 0 {
		c.renderAppForm(w, http.StatusUnprocessableEntity, refs, rt, form, false, "/console/apps/new", "/console/", nil, "Missing secret values for: "+strings.Join(plan.MissingSecrets, ", "))
		return
	}
	op, err := c.apps.ApplyApp(ctx, spec, form.ClusterRevision, form.AppRevision, secrets, nil, "create")
	if err != nil {
		c.renderAppForm(w, statusForAppError(err), refs, rt, form, false, "/console/apps/new", "/console/", nil, friendlyMutationError(err))
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func (c *Console) handleAppEditPage(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("environment"),
		Name:        r.PathValue("app"),
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	rt, err := c.apps.ClusterRuntime(ctx)
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "The cluster can't be read."})
		return
	}
	rec, err := c.apps.GetAppRecord(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		renderProblem(w, http.StatusNotFound, shell{Title: "Not found", Drawer: buildDrawer(refs, "", ""), Problem: "No persisted app specification found."})
		return
	}
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "Could not read app specification."})
		return
	}
	form := formValuesFromSpec(rec.Spec, rt.ClusterRevision, rec.Revision)
	secretKeys := slices.Sorted(maps.Keys(rec.SecretHashes))
	base := appHref(ref.Project, ref.Environment, ref.Name)
	c.renderAppForm(w, http.StatusOK, refs, rt, form, true, base+"/edit", base, secretKeys, "")
}

func (c *Console) handleAppEdit(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("environment"),
		Name:        r.PathValue("app"),
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	rt, err := c.apps.ClusterRuntime(ctx)
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "The cluster can't be read."})
		return
	}
	rec, err := c.apps.GetAppRecord(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		renderProblem(w, http.StatusNotFound, shell{Title: "Not found", Drawer: buildDrawer(refs, "", ""), Problem: "No persisted app specification found."})
		return
	}
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "Could not read app specification."})
		return
	}
	secretKeys := slices.Sorted(maps.Keys(rec.SecretHashes))
	base := appHref(ref.Project, ref.Environment, ref.Name)
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		form := formValuesFromSpec(rec.Spec, rt.ClusterRevision, rec.Revision)
		c.renderAppForm(w, formParseStatus(err), refs, rt, form, true, base+"/edit", base, secretKeys, "Invalid form submission.")
		return
	}
	form, revErr := parseAppFormValues(r, &ref)
	if revErr != nil {
		c.renderAppForm(w, http.StatusBadRequest, refs, rt, form, true, base+"/edit", base, secretKeys, revErr.Error())
		return
	}
	spec, secrets, err := buildAppSpecFromForm(form, r.FormValue("pull_password"), "", &rec.Spec)
	if err != nil {
		c.renderAppForm(w, http.StatusUnprocessableEntity, refs, rt, form, true, base+"/edit", base, secretKeys, err.Error())
		return
	}
	hashes := make(map[string]string, len(secrets))
	for k, v := range secrets {
		hashes[k] = model.SecretValueHash(v)
	}
	plan, err := c.apps.PlanApp(ctx, spec, hashes, nil)
	if err != nil {
		c.renderAppForm(w, http.StatusUnprocessableEntity, refs, rt, form, true, base+"/edit", base, secretKeys, err.Error())
		return
	}
	if len(plan.MissingSecrets) > 0 {
		c.renderAppForm(w, http.StatusUnprocessableEntity, refs, rt, form, true, base+"/edit", base, secretKeys, "Missing secret values for: "+strings.Join(plan.MissingSecrets, ", ")+" (add them on the Secrets page first).")
		return
	}
	op, err := c.apps.ApplyApp(ctx, spec, form.ClusterRevision, form.AppRevision, secrets, nil, "update")
	if err != nil {
		c.renderAppForm(w, statusForAppError(err), refs, rt, form, true, base+"/edit", base, secretKeys, friendlyMutationError(err))
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func (c *Console) handleAppSecretsPage(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("environment"),
		Name:        r.PathValue("app"),
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	rt, err := c.apps.ClusterRuntime(ctx)
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "The cluster can't be read."})
		return
	}
	rec, err := c.apps.GetAppRecord(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		renderProblem(w, http.StatusNotFound, shell{Title: "Not found", Drawer: buildDrawer(refs, "", ""), Problem: "No persisted app specification found."})
		return
	}
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "Could not read app specification."})
		return
	}
	c.renderAppSecrets(w, http.StatusOK, refs, rt, rec, "")
}

func (c *Console) handleAppSecrets(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("environment"),
		Name:        r.PathValue("app"),
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	rt, err := c.apps.ClusterRuntime(ctx)
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "The cluster can't be read."})
		return
	}
	rec, err := c.apps.GetAppRecord(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		renderProblem(w, http.StatusNotFound, shell{Title: "Not found", Drawer: buildDrawer(refs, "", ""), Problem: "No persisted app specification found."})
		return
	}
	if err != nil {
		renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "Could not read app specification."})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		c.renderAppSecrets(w, formParseStatus(err), refs, rt, rec, "Invalid form submission.")
		return
	}
	clusterRev, appRev, revErr := parseFormRevisions(r)
	if revErr != nil {
		c.renderAppSecrets(w, http.StatusBadRequest, refs, rt, rec, revErr.Error())
		return
	}
	action := strings.TrimSpace(r.FormValue("action"))
	key := strings.TrimSpace(r.FormValue("key"))
	_, knownKey := rec.SecretHashes[key]
	if !knownKey {
		if err := model.CheckEnvName(key); err != nil {
			c.renderAppSecrets(w, http.StatusUnprocessableEntity, refs, rt, rec, "Invalid secret key: "+err.Error())
			return
		}
	}

	spec := rec.Spec.Normalize()
	var (
		secrets       map[string]string
		deleteSecrets []string
	)
	switch action {
	case "set":
		val := r.FormValue("value")
		if val == "" {
			c.renderAppSecrets(w, http.StatusUnprocessableEntity, refs, rt, rec, "Secret value cannot be empty.")
			return
		}
		secrets = map[string]string{key: val}
		isGitCred := key == model.GitCredentialSecretKey || (spec.Git != nil && spec.Git.AuthSecretKey != "" && key == spec.Git.AuthSecretKey)
		if !knownKey && !isGitCred && !specReferencesSecret(spec, key) {
			target := strings.TrimSpace(r.FormValue("container"))
			if len(spec.Containers) > 0 {
				idx := 0
				for i, ctr := range spec.Containers {
					if ctr.Name == target {
						idx = i
						break
					}
				}
				if spec.Containers[idx].Env == nil {
					spec.Containers[idx].Env = map[string]string{}
				}
				spec.Containers[idx].Env[key] = "${secrets." + key + "}"
			} else if len(spec.Cron) > 0 {
				if spec.Cron[0].Env == nil {
					spec.Cron[0].Env = map[string]string{}
				}
				spec.Cron[0].Env[key] = "${secrets." + key + "}"
			}
		}
	case "delete":
		deleteSecrets = []string{key}
		stripSecretReferences(&spec, key)
	default:
		c.renderAppSecrets(w, http.StatusBadRequest, refs, rt, rec, "Unsupported secret action.")
		return
	}

	op, err := c.apps.ApplyApp(ctx, spec, clusterRev, appRev, secrets, deleteSecrets, "update")
	if err != nil {
		c.renderAppSecrets(w, statusForAppError(err), refs, rt, rec, friendlyMutationError(err))
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func (c *Console) handleAppExport(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("environment"),
		Name:        r.PathValue("app"),
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	data, err := c.apps.ExportApp(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		renderProblem(w, http.StatusNotFound, shell{Title: "Not found", Problem: "No persisted app specification found."})
		return
	}
	if err != nil {
		slog.ErrorContext(ctx, "exporting app from console", "app", ref.String(), "err", err)
		renderProblem(w, http.StatusInternalServerError, shell{Title: "Error", Problem: "Could not export app.yaml."})
		return
	}
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s.app.yaml"`, ref.Name))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (c *Console) handleAppRemove(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("environment"),
		Name:        r.PathValue("app"),
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		_, refs, _ := c.readProjects(ctx)
		renderProblem(w, formParseStatus(err), shell{
			Title:   "Invalid request",
			Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
			Problem: "Invalid form submission.",
		})
		return
	}
	clusterRev, appRev, revErr := parseFormRevisions(r)
	if revErr != nil {
		_, refs, _ := c.readProjects(ctx)
		renderProblem(w, http.StatusBadRequest, shell{
			Title:   "Invalid request",
			Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
			Problem: revErr.Error(),
		})
		return
	}

	var (
		plannedApp       *model.AppState
		plannedPushed    []registry.Pushed
		hasPlannedPushed bool
	)
	rawApp := strings.TrimSpace(r.FormValue("planned_app"))
	if rawApp == "" && appRev == 0 {
		_, refs, _ := c.readProjects(ctx)
		renderProblem(w, http.StatusBadRequest, shell{
			Title:   "Invalid request",
			Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
			Problem: "Missing planned_app snapshot.",
		})
		return
	}
	if rawApp != "" {
		if rawApp == "null" {
			_, refs, _ := c.readProjects(ctx)
			renderProblem(w, http.StatusBadRequest, shell{
				Title:   "Invalid request",
				Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
				Problem: "Invalid planned_app snapshot.",
			})
			return
		}
		var parsed model.AppState
		if err := decodeStrictJSON(rawApp, &parsed); err != nil {
			_, refs, _ := c.readProjects(ctx)
			renderProblem(w, http.StatusBadRequest, shell{
				Title:   "Invalid request",
				Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
				Problem: "Invalid planned_app snapshot.",
			})
			return
		}
		if (parsed.Project != "" && parsed.Project != ref.Project) ||
			(parsed.Environment != "" && parsed.Environment != ref.Environment) ||
			(parsed.Name != "" && parsed.Name != ref.Name) {
			_, refs, _ := c.readProjects(ctx)
			renderProblem(w, http.StatusBadRequest, shell{
				Title:   "Invalid request",
				Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
				Problem: "planned_app snapshot does not match target app.",
			})
			return
		}
		plannedApp = &parsed
	}
	if rawPushed := strings.TrimSpace(r.FormValue("planned_pushed")); rawPushed != "" {
		if rawPushed == "null" {
			_, refs, _ := c.readProjects(ctx)
			renderProblem(w, http.StatusBadRequest, shell{
				Title:   "Invalid request",
				Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
				Problem: "Invalid planned_pushed snapshot.",
			})
			return
		}
		var parsed []registry.Pushed
		if err := decodeStrictJSON(rawPushed, &parsed); err != nil {
			_, refs, _ := c.readProjects(ctx)
			renderProblem(w, http.StatusBadRequest, shell{
				Title:   "Invalid request",
				Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
				Problem: "Invalid planned_pushed snapshot.",
			})
			return
		}
		plannedPushed = parsed
		hasPlannedPushed = true
	}

	op, err := c.apps.RemoveApp(ctx, ref, clusterRev, appRev, plannedApp, plannedPushed, hasPlannedPushed)
	if err != nil {
		_, refs, _ := c.readProjects(ctx)
		renderProblem(w, statusForAppError(err), shell{
			Title:   "Remove failed",
			Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
			Problem: friendlyMutationError(err),
		})
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func (c *Console) handleOperation(w http.ResponseWriter, r *http.Request) {
	if !c.requireAppManager(w, r) {
		return
	}
	id := r.PathValue("id")
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	_, refs, _ := c.readProjects(ctx)
	op, err := c.apps.GetOperation(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		renderProblem(w, http.StatusNotFound, shell{Title: "Not found", Drawer: buildDrawer(refs, "", ""), Problem: "No such operation."})
		return
	}
	if err != nil {
		renderProblem(w, http.StatusInternalServerError, shell{Title: "Error", Drawer: buildDrawer(refs, "", ""), Problem: "Could not read operation."})
		return
	}
	refresh := 0
	if op.Status == store.OpRunning {
		refresh = 2
	}
	section := sectionProjects
	parentCrumb := breadcrumb{Label: "Projects", Href: "/console/"}
	backHref := "/console/"
	backLabel := "Back to Projects"
	if op.Kind == "cluster.apply" {
		section = sectionCluster
		parentCrumb = breadcrumb{Label: "Cluster", Href: "/console/cluster"}
		backHref = "/console/cluster"
		backLabel = "Back to Cluster"
	} else if op.Kind == "node.drain" || op.Kind == "node.remove" || op.Kind == "node.cancel-remove" {
		section = sectionNodes
		parentCrumb = breadcrumb{Label: "Nodes", Href: "/console/nodes"}
		backHref = "/console/nodes"
		backLabel = "Back to Nodes"
	} else if (op.Kind == "app.apply" || op.Kind == "app.git_deploy") && op.Status == store.OpSucceeded {
		for _, st := range op.Stages {
			parts := strings.Split(st.Target, "/")
			if len(parts) == 3 && model.CheckName(parts[0]) == nil && model.CheckName(parts[1]) == nil && model.CheckName(parts[2]) == nil {
				backHref = appHref(parts[0], parts[1], parts[2])
				backLabel = "View " + parts[2]
				break
			}
		}
	}
	var buildLogs []string
	if op.Status != store.OpRunning && op.Kind == "app.git_deploy" && c.cluster != nil {
		const maxPersistedBuildLogs = 1000
		if events, lerr := c.cluster.ListRecentOperationEvents(ctx, id, "build_log", maxPersistedBuildLogs); lerr == nil {
			for _, ev := range events {
				var p struct {
					Line string `json:"line"`
				}
				if json.Unmarshal([]byte(ev.PayloadJSON), &p) == nil && p.Line != "" {
					buildLogs = append(buildLogs, p.Line)
				}
			}
		}
	}
	render(w, http.StatusOK, "operation.html", operationPage{
		shell: shell{
			Title:            "Operation " + op.ID,
			Section:          section,
			Drawer:           buildDrawer(refs, "", ""),
			CanManageCluster: c.cluster != nil,
			Breadcrumbs: []breadcrumb{
				parentCrumb,
				{Label: "Operation " + op.ID},
			},
		},
		Operation:      op,
		RefreshSeconds: refresh,
		BackHref:       backHref,
		BackLabel:      backLabel,
		BuildLogs:      buildLogs,
	})
}

func (c *Console) renderAppForm(w http.ResponseWriter, code int, refs []model.EnvironmentRef, rt ClusterRuntimeInfo, form appFormValues, editing bool, actionHref, cancelHref string, secretKeys []string, errMsg string) {
	title := "Deploy app"
	crumbs := []breadcrumb{{Label: "Projects", Href: "/console/"}, {Label: "Deploy app"}}
	if editing {
		title = "Edit " + form.Name
		crumbs = []breadcrumb{
			{Label: "Projects", Href: "/console/"},
			{Label: form.Project, Href: projectHref(form.Project)},
			{Label: form.Environment, Href: environmentHref(form.Project, form.Environment)},
			{Label: form.Name, Href: appHref(form.Project, form.Environment, form.Name)},
			{Label: "Edit"},
		}
	}
	render(w, code, "app_form.html", appFormPage{
		shell: shell{
			Title:             title,
			Section:           sectionProjects,
			ActiveProject:     form.Project,
			ActiveEnvironment: form.Environment,
			Drawer:            buildDrawer(refs, form.Project, form.Environment),
			Breadcrumbs:       crumbs,
			CanManageCluster:  c.cluster != nil,
		},
		Editing:         editing,
		ActionHref:      actionHref,
		CancelHref:      cancelHref,
		Error:           errMsg,
		Form:            form,
		Domain:          rt.Domain,
		StorageBackends: rt.StorageBackends,
		DefaultStorage:  rt.DefaultStorage,
		SecretKeys:      secretKeys,
	})
}

func (c *Console) renderAppSecrets(w http.ResponseWriter, code int, refs []model.EnvironmentRef, rt ClusterRuntimeInfo, rec store.AppRecord, errMsg string) {
	ref := rec.Ref
	base := appHref(ref.Project, ref.Environment, ref.Name)
	var containers []string
	for _, ctr := range rec.Spec.Containers {
		containers = append(containers, ctr.Name)
	}
	render(w, code, "app_secrets.html", appSecretsPage{
		shell: shell{
			Title:             "Secrets — " + ref.Name,
			Section:           sectionProjects,
			ActiveProject:     ref.Project,
			ActiveEnvironment: ref.Environment,
			Drawer:            buildDrawer(refs, ref.Project, ref.Environment),
			CanManageCluster:  c.cluster != nil,
			Breadcrumbs: []breadcrumb{
				{Label: "Projects", Href: "/console/"},
				{Label: ref.Project, Href: projectHref(ref.Project)},
				{Label: ref.Environment, Href: environmentHref(ref.Project, ref.Environment)},
				{Label: ref.Name, Href: base},
				{Label: "Secrets"},
			},
		},
		AppRef:          ref,
		AppHref:         base,
		ActionHref:      base + "/secrets",
		Error:           errMsg,
		SecretKeys:      slices.Sorted(maps.Keys(rec.SecretHashes)),
		Containers:      containers,
		ClusterRevision: rt.ClusterRevision,
		AppRevision:     rec.Revision,
	})
}

func decodeStrictJSON(raw string, dst any) error {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra struct{}
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return nil
}

func formParseStatus(err error) int {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

func parseFormRevisions(r *http.Request) (int64, int64, error) {
	rawCluster := strings.TrimSpace(r.FormValue("cluster_revision"))
	clusterRev, err := strconv.ParseInt(rawCluster, 10, 64)
	if err != nil || clusterRev < 0 {
		return 0, 0, errors.New("missing or invalid cluster_revision")
	}
	rawApp := strings.TrimSpace(r.FormValue("app_revision"))
	appRev, err := strconv.ParseInt(rawApp, 10, 64)
	if err != nil || appRev < 0 {
		return 0, 0, errors.New("missing or invalid app_revision")
	}
	return clusterRev, appRev, nil
}

func parseAppFormValues(r *http.Request, fixedRef *model.AppRef) (appFormValues, error) {
	clusterRev, appRev, revErr := parseFormRevisions(r)
	v := appFormValues{
		Project:         strings.TrimSpace(r.FormValue("project")),
		Environment:     strings.TrimSpace(r.FormValue("environment")),
		Name:            strings.TrimSpace(r.FormValue("name")),
		ContainerName:   cmp.Or(strings.TrimSpace(r.FormValue("container_name")), "web"),
		Image:           strings.TrimSpace(r.FormValue("image")),
		Port:            strings.TrimSpace(r.FormValue("port")),
		Replicas:        cmp.Or(strings.TrimSpace(r.FormValue("replicas")), "1"),
		Entrypoint:      strings.TrimSpace(r.FormValue("entrypoint")),
		Command:         strings.TrimSpace(r.FormValue("command")),
		User:            strings.TrimSpace(r.FormValue("user")),
		HealthcheckPath: strings.TrimSpace(r.FormValue("healthcheck_path")),
		Env:             r.FormValue("env"),
		RouteMode:       cmp.Or(strings.TrimSpace(r.FormValue("route_mode")), "none"),
		RouteName:       cmp.Or(strings.TrimSpace(r.FormValue("route_name")), "web"),
		OrigRouteName:   strings.TrimSpace(r.FormValue("orig_route_name")),
		RouteHost:       strings.TrimSpace(r.FormValue("route_host")),
		VolumeName:      strings.TrimSpace(r.FormValue("volume_name")),
		VolumePath:      strings.TrimSpace(r.FormValue("volume_path")),
		VolumeStorage:   strings.TrimSpace(r.FormValue("volume_storage")),
		VolumeSize:      strings.TrimSpace(r.FormValue("volume_size")),
		PullServer:      strings.TrimSpace(r.FormValue("pull_server")),
		PullUsername:    strings.TrimSpace(r.FormValue("pull_username")),
		ClusterRevision: clusterRev,
		AppRevision:     appRev,
	}
	if fixedRef != nil {
		v.Project = fixedRef.Project
		v.Environment = fixedRef.Environment
		v.Name = fixedRef.Name
	}
	return v, revErr
}

func formValuesFromSpec(spec model.AppSpec, clusterRev, appRev int64) appFormValues {
	v := appFormValues{
		Project:         spec.Project,
		Environment:     spec.Environment,
		Name:            spec.Name,
		ContainerName:   "web",
		Replicas:        "1",
		RouteMode:       "none",
		RouteName:       "web",
		ClusterRevision: clusterRev,
		AppRevision:     appRev,
	}
	if len(spec.Containers) > 0 {
		c := spec.Containers[0]
		v.ContainerName = c.Name
		v.Image = c.Image
		if c.Port > 0 {
			v.Port = strconv.Itoa(c.Port)
		}
		if c.Replicas > 0 {
			v.Replicas = strconv.Itoa(c.Replicas)
		}
		v.Entrypoint = joinCommandArgs(c.Entrypoint)
		v.Command = joinCommandArgs(c.Command)
		v.User = c.User
		if c.Healthcheck != nil {
			v.HealthcheckPath = c.Healthcheck.Path
		}
		if len(c.Env) > 0 {
			v.Env = formatKeyValueLines(c.Env)
		}
		if len(c.Volumes) > 0 {
			v.VolumeName = c.Volumes[0].Name
			v.VolumePath = c.Volumes[0].Path
			for _, vs := range spec.VolumeSpecs {
				if vs.Name == v.VolumeName {
					v.VolumeStorage = vs.Storage
					v.VolumeSize = vs.SizeRaw
					break
				}
			}
		}
	}
	if len(spec.Routes) > 0 {
		rt := spec.Routes[0]
		v.RouteName = rt.Name
		v.OrigRouteName = rt.Name
		if rt.DefaultHost {
			v.RouteMode = "default"
		} else if rt.Host != "" {
			v.RouteMode = "custom"
			v.RouteHost = rt.Host
		}
	}
	if len(spec.PullCredentials) > 0 {
		v.PullServer = spec.PullCredentials[0].Server
		v.PullUsername = spec.PullCredentials[0].Username
	}
	return v
}

func buildAppSpecFromForm(form appFormValues, pullPassword, rawSecrets string, existing *model.AppSpec) (model.AppSpec, map[string]string, error) {
	port := 0
	if form.Port != "" {
		p, err := strconv.Atoi(form.Port)
		if err != nil || p < 1 || p > 65535 {
			return model.AppSpec{}, nil, errors.New("port must be an integer between 1 and 65535")
		}
		port = p
	}
	replicas, err := strconv.Atoi(form.Replicas)
	if err != nil || replicas < 1 {
		return model.AppSpec{}, nil, errors.New("replicas must be a positive integer")
	}
	envMap, err := parseKeyValueLines(form.Env)
	if err != nil {
		return model.AppSpec{}, nil, fmt.Errorf("env: %w", err)
	}
	secrets, err := parseKeyValueLines(rawSecrets)
	if err != nil {
		return model.AppSpec{}, nil, fmt.Errorf("secrets: %w", err)
	}

	entrypoint, err := splitCommandArgs(form.Entrypoint)
	if err != nil {
		return model.AppSpec{}, nil, fmt.Errorf("entrypoint: %w", err)
	}
	command, err := splitCommandArgs(form.Command)
	if err != nil {
		return model.AppSpec{}, nil, fmt.Errorf("command: %w", err)
	}

	ctr := model.ContainerSpec{
		Name:       form.ContainerName,
		Image:      form.Image,
		Entrypoint: entrypoint,
		Command:    command,
		User:       form.User,
		Port:       port,
		Replicas:   replicas,
		Env:        envMap,
	}
	if form.HealthcheckPath != "" {
		ctr.Healthcheck = &model.Healthcheck{Path: form.HealthcheckPath}
	}

	var volumeSpecs []model.VolumeSpec
	if form.VolumeName != "" || form.VolumePath != "" {
		if form.VolumeName == "" || form.VolumePath == "" {
			return model.AppSpec{}, nil, errors.New("volume requires both name and mount path")
		}
		ctr.Volumes = []model.Volume{{Name: form.VolumeName, Path: form.VolumePath}}
		volumeSpecs = []model.VolumeSpec{{
			Name:    form.VolumeName,
			Storage: form.VolumeStorage,
			SizeRaw: form.VolumeSize,
		}}
	}

	var routes []model.Route
	switch form.RouteMode {
	case "none", "":
	case "default":
		routes = []model.Route{{
			Name:        form.RouteName,
			DefaultHost: true,
			Paths:       []model.RoutePath{{Path: "/", Container: ctr.Name}},
		}}
	case "custom":
		if form.RouteHost == "" {
			return model.AppSpec{}, nil, errors.New("custom route requires a host name")
		}
		routes = []model.Route{{
			Name:  form.RouteName,
			Host:  form.RouteHost,
			Paths: []model.RoutePath{{Path: "/", Container: ctr.Name}},
		}}
	default:
		return model.AppSpec{}, nil, fmt.Errorf("unsupported route mode %q", form.RouteMode)
	}

	var pullCreds []model.PullCredentialSpec
	if form.PullServer != "" || form.PullUsername != "" || pullPassword != "" {
		if form.PullServer == "" || form.PullUsername == "" {
			return model.AppSpec{}, nil, errors.New("private registry credentials require both server and username")
		}
		secretKey := pullPasswordSecretKey(form.PullServer)
		if existing != nil {
			for _, pc := range existing.PullCredentials {
				if pc.Server == form.PullServer && pc.PasswordSecret != "" {
					secretKey = pc.PasswordSecret
					break
				}
			}
		}
		if pullPassword != "" {
			if secrets == nil {
				secrets = map[string]string{}
			}
			secrets[secretKey] = pullPassword
		} else if existing == nil {
			return model.AppSpec{}, nil, errors.New("private registry credentials require a password")
		}
		pullCreds = []model.PullCredentialSpec{{
			Server:         form.PullServer,
			Username:       form.PullUsername,
			PasswordSecret: secretKey,
		}}
	}

	spec := model.AppSpec{
		Project:         form.Project,
		Environment:     form.Environment,
		Name:            form.Name,
		Containers:      []model.ContainerSpec{ctr},
		Routes:          routes,
		VolumeSpecs:     volumeSpecs,
		PullCredentials: pullCreds,
	}
	if existing != nil && len(existing.Containers) > 0 {
		prev := existing.Containers[0]
		ctr.PreStart = prev.PreStart
		ctr.Strategy = prev.Strategy
		ctr.StopDelay = prev.StopDelay
		if prev.Healthcheck != nil {
			if ctr.Healthcheck != nil {
				ctr.Healthcheck.Host = prev.Healthcheck.Host
				ctr.Healthcheck.Command = slices.Clone(prev.Healthcheck.Command)
			} else if prev.Healthcheck.Host != "" || len(prev.Healthcheck.Command) > 0 {
				ctr.Healthcheck = &model.Healthcheck{
					Host:    prev.Healthcheck.Host,
					Command: slices.Clone(prev.Healthcheck.Command),
				}
			}
		}
		if len(prev.Volumes) > 1 {
			for _, v := range prev.Volumes[1:] {
				if v.Name != form.VolumeName {
					ctr.Volumes = append(ctr.Volumes, v)
				}
			}
		}
	}

	if existing != nil {
		if len(existing.Containers) > 1 {
			spec.Containers = append(spec.Containers, existing.Containers[1:]...)
		}
		spec.Cron = slices.Clone(existing.Cron)
		if len(existing.Routes) > 0 {
			if len(routes) == 1 {
				srcIdx := -1
				if form.OrigRouteName != "" {
					for i, er := range existing.Routes {
						if er.Name == form.OrigRouteName {
							srcIdx = i
							break
						}
					}
				} else {
					for i, er := range existing.Routes {
						if er.Name == routes[0].Name {
							srcIdx = i
							break
						}
					}
				}
				if srcIdx < 0 {
					srcIdx = 0
				}
				if len(existing.Routes[srcIdx].Paths) > 0 {
					routes[0].Paths = slices.Clone(existing.Routes[srcIdx].Paths)
				}
				spec.Routes = routes
				for i, er := range existing.Routes {
					if i == srcIdx {
						continue
					}
					spec.Routes = append(spec.Routes, er)
				}
			} else if len(existing.Routes) > 1 {
				spec.Routes = append(spec.Routes, existing.Routes[1:]...)
			}
		}
		if len(existing.Containers) > 0 && existing.Containers[0].Name != "" && existing.Containers[0].Name != ctr.Name {
			oldContainer := existing.Containers[0].Name
			for i := range spec.Routes {
				if len(spec.Routes[i].Paths) == 0 {
					continue
				}
				cloned := slices.Clone(spec.Routes[i].Paths)
				for j := range cloned {
					if cloned[j].Container == oldContainer {
						cloned[j].Container = ctr.Name
					}
				}
				spec.Routes[i].Paths = cloned
			}
		}
		spec.Containers[0] = ctr
		mountedVols := map[string]bool{}
		for _, c := range spec.Containers {
			for _, vm := range c.Volumes {
				mountedVols[vm.Name] = true
			}
		}
		for _, cr := range spec.Cron {
			for _, vm := range cr.Volumes {
				mountedVols[vm.Name] = true
			}
		}
		seenVol := map[string]bool{}
		for _, vs := range spec.VolumeSpecs {
			seenVol[vs.Name] = true
		}
		for _, vs := range existing.VolumeSpecs {
			if mountedVols[vs.Name] && !seenVol[vs.Name] {
				spec.VolumeSpecs = append(spec.VolumeSpecs, vs)
				seenVol[vs.Name] = true
			}
		}
		if len(existing.PullCredentials) > 1 {
			spec.PullCredentials = append(spec.PullCredentials, existing.PullCredentials[1:]...)
		}
		if len(existing.Secrets) > 0 {
			spec.Secrets = maps.Clone(existing.Secrets)
		}
		if existing.Git != nil {
			gitCopy := *existing.Git
			spec.Git = &gitCopy
		}
	} else {
		spec.Containers[0] = ctr
	}
	return spec.Normalize(), secrets, nil
}

func splitCommandArgs(s string) ([]string, error) {
	var args []string
	var cur strings.Builder
	var quote rune
	inToken := false
	escaped := false
	for _, r := range s {
		if escaped {
			switch r {
			case 'n':
				cur.WriteByte('\n')
			case 'r':
				cur.WriteByte('\r')
			case 't':
				cur.WriteByte('\t')
			default:
				cur.WriteRune(r)
			}
			escaped = false
			continue
		}
		switch {
		case quote == '"':
			if r == '\\' {
				escaped = true
			} else if r == '"' {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case quote == '\'':
			if r == '\'' {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			inToken = true
		case r == ' ' || r == '\t' || r == '\n' || r == '\r':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteRune(r)
			inToken = true
		}
	}
	if escaped || quote != 0 {
		return nil, errors.New("unterminated quote")
	}
	if inToken {
		args = append(args, cur.String())
	}
	if len(args) == 0 {
		return nil, nil
	}
	return args, nil
}

func joinCommandArgs(args []string) string {
	if len(args) == 0 {
		return ""
	}
	parts := make([]string, len(args))
	for i, a := range args {
		if a == "" || strings.ContainsAny(a, " \t\n\r\"'") {
			if !strings.ContainsRune(a, '\'') {
				parts[i] = "'" + a + "'"
			} else {
				parts[i] = strconv.Quote(a)
			}
		} else {
			parts[i] = a
		}
	}
	return strings.Join(parts, " ")
}

func formatKeyValueLines(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	lines := make([]string, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		v := m[k]
		if needsQuotedKeyValue(v) {
			lines = append(lines, k+"="+strconv.Quote(v))
		} else {
			lines = append(lines, k+"="+v)
		}
	}
	return strings.Join(lines, "\n")
}

func needsQuotedKeyValue(v string) bool {
	return strings.ContainsAny(v, "\r\n") || strings.HasPrefix(v, "\"")
}

func parseKeyValueLines(raw string) (map[string]string, error) {
	var out map[string]string
	for lineNum, line := range strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("line %d: expected KEY=VALUE", lineNum+1)
		}
		k = strings.TrimSpace(k)
		if err := model.CheckEnvName(k); err != nil {
			return nil, fmt.Errorf("line %d: invalid key %q: %w", lineNum+1, k, err)
		}
		if strings.HasPrefix(v, "\"") {
			unquoted, err := strconv.Unquote(v)
			if err != nil {
				return nil, fmt.Errorf("line %d: invalid quoted value for %s: %w", lineNum+1, k, err)
			}
			v = unquoted
		}
		if out == nil {
			out = map[string]string{}
		}
		out[k] = v
	}
	return out, nil
}

func pullPasswordSecretKey(server string) string {
	var b strings.Builder
	b.WriteString("PULL_PASSWORD_")
	for _, r := range strings.ToUpper(server) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func containsUnescapedTemplate(s, needle string) bool {
	offset := 0
	for {
		idx := strings.Index(s[offset:], needle)
		if idx < 0 {
			return false
		}
		pos := offset + idx
		dollars := 0
		for j := pos - 1; j >= 0 && s[j] == '$'; j-- {
			dollars++
		}
		if dollars%2 == 0 {
			return true
		}
		offset = pos + len(needle)
	}
}

func secretRefNeedles(spec model.AppSpec, key string) []string {
	var needles []string
	if mapped, remapped := spec.Secrets[key]; !remapped || mapped == key {
		needles = append(needles, "${secrets."+key+"}")
	}
	for alias, storeKey := range spec.Secrets {
		if storeKey == key {
			needles = append(needles, "${secrets."+alias+"}")
		}
	}
	return needles
}

func specReferencesSecret(spec model.AppSpec, key string) bool {
	needles := secretRefNeedles(spec, key)
	matches := func(v string) bool {
		for _, needle := range needles {
			if containsUnescapedTemplate(v, needle) {
				return true
			}
		}
		return false
	}
	for _, c := range spec.Containers {
		for _, v := range c.Env {
			if matches(v) {
				return true
			}
		}
	}
	for _, cr := range spec.Cron {
		for _, v := range cr.Env {
			if matches(v) {
				return true
			}
		}
	}
	for _, pc := range spec.PullCredentials {
		if pc.PasswordSecret == key {
			return true
		}
	}
	return false
}

func stripSecretReferences(spec *model.AppSpec, key string) {
	needles := secretRefNeedles(*spec, key)
	matches := func(v string) bool {
		for _, needle := range needles {
			if containsUnescapedTemplate(v, needle) {
				return true
			}
		}
		return false
	}
	for i := range spec.Containers {
		for envKey, v := range spec.Containers[i].Env {
			if matches(v) {
				delete(spec.Containers[i].Env, envKey)
			}
		}
	}
	for i := range spec.Cron {
		for envKey, v := range spec.Cron[i].Env {
			if matches(v) {
				delete(spec.Cron[i].Env, envKey)
			}
		}
	}
	for alias, storeKey := range spec.Secrets {
		if storeKey == key {
			delete(spec.Secrets, alias)
		}
	}
	spec.PullCredentials = slices.DeleteFunc(spec.PullCredentials, func(pc model.PullCredentialSpec) bool {
		return pc.PasswordSecret == key
	})
}

func statusForAppError(err error) int {
	switch {
	case errors.Is(err, store.ErrRevisionMismatch), errors.Is(err, store.ErrAppRevisionMismatch), errors.Is(err, store.ErrLockHeld):
		return http.StatusConflict
	default:
		return http.StatusUnprocessableEntity
	}
}

func friendlyMutationError(err error) string {
	switch {
	case errors.Is(err, store.ErrAppRevisionMismatch):
		return "This app was modified concurrently. Reload the page and try again."
	case errors.Is(err, store.ErrRevisionMismatch):
		return "Cluster configuration changed concurrently. Reload the page and try again."
	case errors.Is(err, store.ErrLockHeld):
		return "Another operation is currently running on this cluster. Wait for it to finish and try again."
	default:
		return err.Error()
	}
}
