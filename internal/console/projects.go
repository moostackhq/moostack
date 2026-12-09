package console

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"github.com/moostackhq/moostack/internal/model"
)

type projectsPage struct {
	shell
	Projects []projectView
}

type projectPage struct {
	shell
	Project projectView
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
}

func (c *Console) handleProjects(w http.ResponseWriter, r *http.Request) {
	projects, refs, ok := c.loadProjects(w, r)
	if !ok {
		return
	}
	render(w, http.StatusOK, "projects.html", projectsPage{
		shell: shell{
			Title:   "Projects",
			Section: sectionProjects,
			Drawer:  buildDrawer(refs, "", ""),
		},
		Projects: projects,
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
			Title:         name,
			Section:       sectionProjects,
			ActiveProject: name,
			Drawer:        buildDrawer(refs, name, ""),
			Breadcrumbs: []breadcrumb{
				{Label: "Projects", Href: "/console/"},
				{Label: name},
			},
		},
		Project: projects[i],
	})
}

func (c *Console) loadProjects(w http.ResponseWriter, r *http.Request) ([]projectView, []model.EnvironmentRef, bool) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return nil, nil, false
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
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

func groupProjects(envs []model.EnvironmentRef, apps []model.AppState) ([]projectView, []model.EnvironmentRef) {
	byEnv := map[model.EnvironmentRef][]model.AppState{}
	for _, e := range envs {
		if e.Project == "" || e.Name == "" {
			continue
		}
		if _, ok := byEnv[e]; !ok {
			byEnv[e] = nil
		}
	}
	for _, a := range apps {
		if a.Project == "" || a.Environment == "" || a.Name == "" {
			continue
		}
		ref := model.EnvironmentRef{Project: a.Project, Name: a.Environment}
		byEnv[ref] = append(byEnv[ref], a)
	}
	if len(byEnv) == 0 {
		return nil, nil
	}
	refs := make([]model.EnvironmentRef, 0, len(byEnv))
	for ref := range byEnv {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, model.EnvironmentRef.Compare)

	var projects []projectView
	for _, ref := range refs {
		envApps := byEnv[ref]
		slices.SortFunc(envApps, func(a, b model.AppState) int { return cmp.Compare(a.Name, b.Name) })
		views := make([]appView, len(envApps))
		for i, a := range envApps {
			views[i] = appView{
				Name:  a.Name,
				Href:  appHref(a.Project, a.Environment, a.Name),
				Ready: a.Ready,
				Want:  a.Want,
				Hosts: buildHosts(a.Hosts),
			}
		}
		if len(projects) == 0 || projects[len(projects)-1].Name != ref.Project {
			projects = append(projects, projectView{
				Name: ref.Project,
				Href: projectHref(ref.Project),
			})
		}
		last := &projects[len(projects)-1]
		last.Environments = append(last.Environments, environmentView{
			Name: ref.Name,
			Href: environmentHref(ref.Project, ref.Name),
			Apps: views,
		})
	}
	return projects, refs
}
