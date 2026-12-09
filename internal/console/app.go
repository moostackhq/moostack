package console

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/moostackhq/moostack/internal/model"
)

type appPage struct {
	shell
	App        appView
	Containers []runningContainerView
}

type runningContainerView struct {
	Container string
	Href      string
	Instance  string
	Image     string
	Started   time.Time
}

func (a appView) ZeroRunningAlert() string {
	if a.Want == 1 {
		return "No running containers (1 desired replica)."
	}
	return fmt.Sprintf("No running containers (%d desired replicas).", a.Want)
}

func (c *Console) handleApp(w http.ResponseWriter, r *http.Request) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	projects, refs, ok := c.loadProjectsContext(ctx, w, r)
	if !ok {
		return
	}

	projectName := r.PathValue("project")
	envName := r.PathValue("environment")
	appName := r.PathValue("app")

	env, crumbs, ok := findEnvironment(projects, projectName, envName)
	if !ok {
		renderProblem(w, http.StatusNotFound, shell{
			Title:       "Not found",
			Drawer:      buildDrawer(refs, "", ""),
			Breadcrumbs: crumbs,
			Problem:     "No such app.",
		})
		return
	}
	ai := slices.IndexFunc(env.Apps, func(a appView) bool { return a.Name == appName })
	if ai < 0 {
		renderProblem(w, http.StatusNotFound, shell{
			Title:       "Not found",
			Drawer:      buildDrawer(refs, "", ""),
			Breadcrumbs: crumbs,
			Problem:     "No such app.",
		})
		return
	}

	running, err := c.orchestrator.Running(ctx)
	if r.Context().Err() != nil {
		return
	}
	if err != nil {
		slog.ErrorContext(ctx, "reading the cluster", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:   "Error",
			Drawer:  buildDrawer(refs, "", ""),
			Problem: "The cluster can't be read.",
		})
		return
	}

	var matched []model.Running
	for _, rc := range running {
		if rc.Project == projectName && rc.Environment == envName && rc.App == appName {
			matched = append(matched, rc)
		}
	}
	slices.SortFunc(matched, func(a, b model.Running) int {
		return cmp.Or(cmp.Compare(a.Container, b.Container), cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.ID, b.ID))
	})
	containers := make([]runningContainerView, len(matched))
	for i, rc := range matched {
		containers[i] = runningContainerView{
			Container: rc.Container,
			Href:      containerHref(rc.ID),
			Instance:  rc.Instance,
			Image:     shortImage(rc.Image),
			Started:   rc.Started,
		}
	}

	app := env.Apps[ai]
	render(w, http.StatusOK, "app.html", appPage{
		shell: shell{
			Title:             app.Name,
			Section:           sectionProjects,
			ActiveProject:     projectName,
			ActiveEnvironment: envName,
			Drawer:            buildDrawer(refs, projectName, envName),
			Breadcrumbs:       append(crumbs, breadcrumb{Label: app.Name}),
		},
		App:        app,
		Containers: containers,
	})
}
