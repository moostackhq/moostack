package console

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"

	"github.com/moostackhq/moostack/internal/model"
)

type projectsPage struct {
	shell
	Projects      []projectView
	CanManageApps bool
	CanGitBuild   bool
}

type projectPage struct {
	shell
	Project projectView
}

type environmentPage struct {
	shell
	Project       string
	Environment   environmentView
	CanManageApps bool
	DeployAppHref string
}

type projectView struct {
	Name         string
	Href         string
	Environments []environmentView
}

type environmentView struct {
	Name string
	Href string
	Apps []appView
}

func (e environmentView) AppCount() string {
	if len(e.Apps) == 1 {
		return "1 app"
	}
	return fmt.Sprintf("%d apps", len(e.Apps))
}

type appView struct {
	Name        string
	Href        string
	Ready, Want int
	Hosts       []hostView
	Images      []string
}

func (c *Console) handleProjects(w http.ResponseWriter, r *http.Request) {
	projects, refs, ok := c.loadProjects(w, r)
	if !ok {
		return
	}
	render(w, http.StatusOK, "projects.html", projectsPage{
		shell: shell{
			Title:            "Projects",
			Section:          sectionProjects,
			Drawer:           buildDrawer(refs, "", ""),
			CanManageCluster: c.cluster != nil,
		},
		Projects:      projects,
		CanManageApps: c.apps != nil,
		CanGitBuild:   c.gitBuilder != nil,
	})
}

func (c *Console) handleProject(w http.ResponseWriter, r *http.Request) {
	projects, refs, ok := c.loadProjects(w, r)
	if !ok {
		return
	}
	name := r.PathValue("project")
	i := slices.IndexFunc(projects, func(p projectView) bool { return p.Name == name })
	if i < 0 {
		renderProblem(w, http.StatusNotFound, shell{
			Title:       "Not found",
			Drawer:      buildDrawer(refs, "", ""),
			Breadcrumbs: []breadcrumb{{Label: "Projects", Href: "/console/"}},
			Problem:     "No such project.",
		})
		return
	}
	render(w, http.StatusOK, "project.html", projectPage{
		shell: shell{
			Title:            name,
			Section:          sectionProjects,
			ActiveProject:    name,
			Drawer:           buildDrawer(refs, name, ""),
			CanManageCluster: c.cluster != nil,
			Breadcrumbs: []breadcrumb{
				{Label: "Projects", Href: "/console/"},
				{Label: name},
			},
		},
		Project: projects[i],
	})
}

func (c *Console) handleEnvironment(w http.ResponseWriter, r *http.Request) {
	projects, refs, ok := c.loadProjects(w, r)
	if !ok {
		return
	}
	projectName := r.PathValue("project")
	envName := r.PathValue("environment")
	env, crumbs, ok := findEnvironment(projects, projectName, envName)
	if !ok {
		renderProblem(w, http.StatusNotFound, shell{
			Title:       "Not found",
			Drawer:      buildDrawer(refs, "", ""),
			Breadcrumbs: crumbs,
			Problem:     "No such environment.",
		})
		return
	}
	render(w, http.StatusOK, "environment.html", environmentPage{
		shell: shell{
			Title:             projectName + " / " + envName,
			Section:           sectionProjects,
			ActiveProject:     projectName,
			ActiveEnvironment: envName,
			Drawer:            buildDrawer(refs, projectName, envName),
			CanManageCluster:  c.cluster != nil,
			Breadcrumbs: []breadcrumb{
				{Label: "Projects", Href: "/console/"},
				{Label: projectName, Href: projectHref(projectName)},
				{Label: envName},
			},
		},
		Project:       projectName,
		Environment:   env,
		CanManageApps: c.apps != nil,
		DeployAppHref: "/console/apps/new?project=" + url.QueryEscape(projectName) + "&environment=" + url.QueryEscape(envName),
	})
}

func findEnvironment(projects []projectView, projectName, envName string) (environmentView, []breadcrumb, bool) {
	crumbs := []breadcrumb{{Label: "Projects", Href: "/console/"}}
	pi := slices.IndexFunc(projects, func(p projectView) bool { return p.Name == projectName })
	if pi < 0 {
		return environmentView{}, crumbs, false
	}
	crumbs = append(crumbs, breadcrumb{Label: projectName, Href: projectHref(projectName)})
	ei := slices.IndexFunc(projects[pi].Environments, func(e environmentView) bool { return e.Name == envName })
	if ei < 0 {
		return environmentView{}, crumbs, false
	}
	return projects[pi].Environments[ei], append(crumbs, breadcrumb{Label: envName, Href: environmentHref(projectName, envName)}), true
}

func (c *Console) loadProjects(w http.ResponseWriter, r *http.Request) ([]projectView, []model.EnvironmentRef, bool) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return nil, nil, false
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	return c.loadProjectsContext(ctx, w, r)
}

func (c *Console) loadProjectsContext(ctx context.Context, w http.ResponseWriter, r *http.Request) ([]projectView, []model.EnvironmentRef, bool) {
	projects, refs, err := c.readProjects(ctx)
	if r.Context().Err() != nil {
		return nil, nil, false
	}
	if err != nil {
		slog.ErrorContext(ctx, "reading the cluster", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:   "Error",
			Drawer:  buildDrawer(refs, "", ""),
			Problem: "The cluster can't be read.",
		})
		return nil, nil, false
	}
	return projects, refs, true
}

func (c *Console) readProjects(ctx context.Context) ([]projectView, []model.EnvironmentRef, error) {
	envs, err := c.orchestrator.Environments(ctx)
	if err != nil {
		return nil, nil, err
	}
	apps, err := c.orchestrator.Apps(ctx)
	if err != nil {
		return nil, envs, err
	}
	projects, refs := groupProjects(envs, apps)
	return projects, refs, nil
}

func appViewFromState(a model.AppState) appView {
	return appView{
		Name:   a.Name,
		Href:   appHref(a.Project, a.Environment, a.Name),
		Ready:  a.Ready,
		Want:   a.Want,
		Hosts:  buildHosts(a.Hosts),
		Images: uniqueShortImages(a.Images),
	}
}

func groupProjects(envs []model.EnvironmentRef, apps []model.AppState) ([]projectView, []model.EnvironmentRef) {
	groups := model.GroupProjects(envs, apps)
	if len(groups) == 0 {
		return nil, nil
	}
	var refs []model.EnvironmentRef
	projects := make([]projectView, len(groups))
	for i, g := range groups {
		envViews := make([]environmentView, len(g.Environments))
		for j, e := range g.Environments {
			refs = append(refs, model.EnvironmentRef{Project: g.Name, Name: e.Name})
			views := make([]appView, len(e.Apps))
			for k, a := range e.Apps {
				views[k] = appViewFromState(a)
			}
			envViews[j] = environmentView{
				Name: e.Name,
				Href: environmentHref(g.Name, e.Name),
				Apps: views,
			}
		}
		projects[i] = projectView{
			Name:         g.Name,
			Href:         projectHref(g.Name),
			Environments: envViews,
		}
	}
	return projects, refs
}
