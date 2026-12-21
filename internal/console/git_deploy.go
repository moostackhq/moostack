package console

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type gitFormValues struct {
	GitURL          string
	GitRef          string
	GitSubpath      string
	GitMode         string
	GitEnvOverlay   string
	GitDockerfile   string
	GitAuthKind     string
	GitAuthUser     string
	GitKnownHosts   string
	GitUseCache     bool
	Project         string
	Environment     string
	Name            string
	ContainerName   string
	Port            string
	Replicas        string
	HealthcheckPath string
	Env             string
	RouteMode       string
	RouteName       string
	RouteHost       string
	ClusterRevision int64
}

type gitFormPage struct {
	shell
	ActionHref      string
	CancelHref      string
	Error           string
	Form            gitFormValues
	Domain          string
	StorageBackends []string
	DefaultStorage  string
}

func (c *Console) requireGitBuilder(w http.ResponseWriter, r *http.Request) bool {
	if !c.requireAppManager(w, r) {
		return false
	}
	if c.gitBuilder == nil {
		renderProblem(w, http.StatusNotFound, shell{
			Title:   "Not found",
			Problem: "In-cluster Git builds are not enabled.",
		})
		return false
	}
	return true
}

func (c *Console) handleAppGitNewPage(w http.ResponseWriter, r *http.Request) {
	if !c.requireGitBuilder(w, r) {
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
	form := gitFormValues{
		GitMode:         "appfile",
		GitUseCache:     true,
		Project:         strings.TrimSpace(r.URL.Query().Get("project")),
		Environment:     strings.TrimSpace(r.URL.Query().Get("environment")),
		ContainerName:   "web",
		Replicas:        "1",
		RouteMode:       routeMode,
		RouteName:       "web",
		ClusterRevision: rt.ClusterRevision,
	}
	c.renderGitForm(w, http.StatusOK, refs, rt, form, "")
}

func (c *Console) handleAppGitNew(w http.ResponseWriter, r *http.Request) {
	if !c.requireGitBuilder(w, r) {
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
		c.renderGitForm(w, formParseStatus(err), refs, rt, gitFormValues{GitMode: "appfile", GitUseCache: true, ContainerName: "web", Replicas: "1", RouteMode: "none", RouteName: "web", ClusterRevision: rt.ClusterRevision}, "Invalid form submission.")
		return
	}
	form, revErr := parseGitFormValues(r)
	if revErr != nil {
		c.renderGitForm(w, http.StatusBadRequest, refs, rt, form, revErr.Error())
		return
	}

	mode := builder.NormalizeGitBuildMode(form.GitMode)
	if mode != model.GitBuildAppFile && mode != model.GitBuildFile && mode != model.GitBuildRailpack {
		c.renderGitForm(w, http.StatusUnprocessableEntity, refs, rt, form, "Build mode must be appfile, dockerfile, or railpack.")
		return
	}

	useCache := form.GitUseCache
	gitSpec := model.GitSourceSpec{
		URL:          form.GitURL,
		Ref:          form.GitRef,
		Subpath:      form.GitSubpath,
		Mode:         mode,
		Environment:  form.GitEnvOverlay,
		BuildFile:    form.GitDockerfile,
		AuthKind:     model.GitAuthKind(form.GitAuthKind),
		AuthUsername: form.GitAuthUser,
		KnownHosts:   form.GitKnownHosts,
		UseCache:     &useCache,
	}
	if gitSpec.AuthKind != model.GitAuthNone {
		gitSpec.AuthSecretKey = model.GitCredentialSecretKey
	}
	if err := gitSpec.Validate(); err != nil {
		c.renderGitForm(w, http.StatusUnprocessableEntity, refs, rt, form, err.Error())
		return
	}

	var (
		specPtr *model.AppSpec
		secrets map[string]string
	)
	if mode != model.GitBuildAppFile {
		appForm := appFormValues{
			Project:         form.Project,
			Environment:     form.Environment,
			Name:            form.Name,
			ContainerName:   form.ContainerName,
			Image:           registry.Name + "/placeholder:build",
			Port:            form.Port,
			Replicas:        form.Replicas,
			HealthcheckPath: form.HealthcheckPath,
			Env:             form.Env,
			RouteMode:       form.RouteMode,
			RouteName:       form.RouteName,
			RouteHost:       form.RouteHost,
			ClusterRevision: form.ClusterRevision,
		}
		spec, secs, err := buildAppSpecFromForm(appForm, "", r.FormValue("secrets"), nil)
		if err != nil {
			c.renderGitForm(w, http.StatusUnprocessableEntity, refs, rt, form, err.Error())
			return
		}
		for i := range spec.Containers {
			spec.Containers[i].Image = ""
		}
		specPtr = &spec
		secrets = secs
	} else {
		if rawSecs := strings.TrimSpace(r.FormValue("secrets")); rawSecs != "" {
			parsed, err := parseKeyValueLines(rawSecs)
			if err != nil {
				c.renderGitForm(w, http.StatusUnprocessableEntity, refs, rt, form, "Secrets: "+err.Error())
				return
			}
			secrets = parsed
		}
		if form.Project != "" && form.Environment != "" && form.Name != "" {
			spec := model.AppSpec{
				Project:     form.Project,
				Environment: form.Environment,
				Name:        form.Name,
			}
			specPtr = &spec
		}
	}

	if specPtr != nil && specPtr.Project != "" && specPtr.Environment != "" && specPtr.Name != "" {
		ref := specPtr.Ref()
		if _, gerr := c.apps.GetAppRecord(ctx, ref); gerr == nil {
			c.renderGitForm(w, http.StatusConflict, refs, rt, form, fmt.Sprintf("App %s already exists on this cluster.", ref))
			return
		} else if !errors.Is(gerr, store.ErrNotFound) {
			c.renderGitForm(w, http.StatusBadGateway, refs, rt, form, "Could not check whether app already exists.")
			return
		}
		liveApps, aerr := c.orchestrator.Apps(ctx)
		if aerr != nil {
			c.renderGitForm(w, http.StatusBadGateway, refs, rt, form, "Could not check whether app already exists.")
			return
		}
		for _, la := range liveApps {
			if la.Project == ref.Project && la.Environment == ref.Environment && la.Name == ref.Name {
				c.renderGitForm(w, http.StatusConflict, refs, rt, form, fmt.Sprintf("App %s already exists on this cluster.", ref))
				return
			}
		}
	}

	clusterRev := form.ClusterRevision
	op, err := c.gitBuilder.GitDeploy(ctx, GitDeployInput{
		Git:             gitSpec,
		GitSecret:       r.FormValue("git_secret"),
		GitKnownHosts:   form.GitKnownHosts,
		Spec:            specPtr,
		ClusterRevision: &clusterRev,
		Secrets:         secrets,
		PlannedAction:   "create",
	})
	if err != nil {
		c.renderGitForm(w, statusForAppError(err), refs, rt, form, friendlyMutationError(err))
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func (c *Console) handleAppRebuild(w http.ResponseWriter, r *http.Request) {
	if !c.requireGitBuilder(w, r) {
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
		renderProblem(w, formParseStatus(err), shell{Title: "Bad request", Problem: "Invalid rebuild submission."})
		return
	}
	gitRef := strings.TrimSpace(r.FormValue("git_ref"))
	gitSecret := r.FormValue("git_secret")
	clusterRev, perr := strconv.ParseInt(strings.TrimSpace(r.FormValue("cluster_revision")), 10, 64)
	if perr != nil || clusterRev < 0 {
		renderProblem(w, http.StatusBadRequest, shell{Title: "Bad request", Problem: "Missing or invalid cluster_revision."})
		return
	}
	appRev, perr := strconv.ParseInt(strings.TrimSpace(r.FormValue("app_revision")), 10, 64)
	if perr != nil || appRev < 0 {
		renderProblem(w, http.StatusBadRequest, shell{Title: "Bad request", Problem: "Missing or invalid app_revision."})
		return
	}
	op, err := c.gitBuilder.RebuildApp(ctx, ref, gitRef, gitSecret, &clusterRev, &appRev)
	if err != nil {
		_, refs, _ := c.readProjects(ctx)
		renderProblem(w, statusForAppError(err), shell{
			Title:   "Rebuild failed",
			Drawer:  buildDrawer(refs, ref.Project, ref.Environment),
			Problem: friendlyMutationError(err),
		})
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func parseGitFormValues(r *http.Request) (gitFormValues, error) {
	rawCluster := strings.TrimSpace(r.FormValue("cluster_revision"))
	clusterRev, err := strconv.ParseInt(rawCluster, 10, 64)
	if err != nil || clusterRev < 0 {
		return gitFormValues{}, errors.New("missing or invalid cluster_revision")
	}
	return gitFormValues{
		GitURL:          strings.TrimSpace(r.FormValue("git_url")),
		GitRef:          strings.TrimSpace(r.FormValue("git_ref")),
		GitSubpath:      strings.TrimSpace(r.FormValue("git_subpath")),
		GitMode:         cmp.Or(strings.TrimSpace(r.FormValue("git_mode")), "appfile"),
		GitEnvOverlay:   strings.TrimSpace(r.FormValue("git_env_overlay")),
		GitDockerfile:   strings.TrimSpace(r.FormValue("git_dockerfile")),
		GitAuthKind:     strings.TrimSpace(r.FormValue("git_auth_kind")),
		GitAuthUser:     strings.TrimSpace(r.FormValue("git_auth_user")),
		GitKnownHosts:   strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(r.FormValue("git_known_hosts"), "\r\n", "\n"), "\r", "\n")),
		GitUseCache:     r.FormValue("git_use_cache") != "",
		Project:         strings.TrimSpace(r.FormValue("project")),
		Environment:     strings.TrimSpace(r.FormValue("environment")),
		Name:            strings.TrimSpace(r.FormValue("name")),
		ContainerName:   cmp.Or(strings.TrimSpace(r.FormValue("container_name")), "web"),
		Port:            strings.TrimSpace(r.FormValue("port")),
		Replicas:        cmp.Or(strings.TrimSpace(r.FormValue("replicas")), "1"),
		HealthcheckPath: strings.TrimSpace(r.FormValue("healthcheck_path")),
		Env:             r.FormValue("env"),
		RouteMode:       cmp.Or(strings.TrimSpace(r.FormValue("route_mode")), "none"),
		RouteName:       cmp.Or(strings.TrimSpace(r.FormValue("route_name")), "web"),
		RouteHost:       strings.TrimSpace(r.FormValue("route_host")),
		ClusterRevision: clusterRev,
	}, nil
}

func (c *Console) renderGitForm(w http.ResponseWriter, code int, refs []model.EnvironmentRef, rt ClusterRuntimeInfo, form gitFormValues, errMsg string) {
	render(w, code, "app_git_form.html", gitFormPage{
		shell: shell{
			Title:             "Deploy from Git",
			Section:           sectionProjects,
			ActiveProject:     form.Project,
			ActiveEnvironment: form.Environment,
			Drawer:            buildDrawer(refs, form.Project, form.Environment),
			Breadcrumbs:       []breadcrumb{{Label: "Projects", Href: "/console/"}, {Label: "Deploy from Git"}},
			CanManageCluster:  c.cluster != nil,
		},
		ActionHref:      "/console/apps/new/git",
		CancelHref:      "/console/",
		Error:           errMsg,
		Form:            form,
		Domain:          rt.Domain,
		StorageBackends: rt.StorageBackends,
		DefaultStorage:  rt.DefaultStorage,
	})
}
