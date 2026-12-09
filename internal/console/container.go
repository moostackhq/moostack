package console

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	logLines = 100
	logBytes = 1 << 20
)

type containerPage struct {
	shell
	Container model.Running
	Logs      string
}

func (c *Console) handleContainer(w http.ResponseWriter, r *http.Request) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()

	envs, err := c.orchestrator.Environments(ctx)
	if r.Context().Err() != nil {
		return
	}
	if err != nil {
		if ctx.Err() != nil {
			slog.ErrorContext(ctx, "reading the cluster", "err", err)
			renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Problem: "The cluster can't be read."})
			return
		}
		slog.ErrorContext(ctx, "reading environments for navigation", "err", err)
		envs = nil
	}

	id := r.URL.Query().Get("id")
	containers, err := c.orchestrator.Running(ctx)
	if r.Context().Err() != nil {
		return
	}
	if err != nil {
		slog.ErrorContext(ctx, "reading the cluster", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:   "Error",
			Drawer:  buildDrawer(envs, "", ""),
			Problem: "The cluster can't be read.",
		})
		return
	}
	i := slices.IndexFunc(containers, func(running model.Running) bool { return running.ID == id })
	if i < 0 {
		renderProblem(w, http.StatusNotFound, shell{
			Title:       "Not found",
			Drawer:      buildDrawer(envs, "", ""),
			Breadcrumbs: []breadcrumb{{Label: "Projects", Href: "/console/"}},
			Problem:     "No such running container.",
		})
		return
	}
	running := containers[i]
	page := containerPage{
		shell:     containerShell(envs, running),
		Container: running,
	}
	logs := &capped{left: logBytes}
	err = c.orchestrator.ContainerLogs(ctx, id, orchestrator.LogOptions{Tail: logLines}, logs)
	if r.Context().Err() != nil {
		return
	}
	switch {
	case errors.Is(err, orchestrator.ErrNoContainer):
		renderProblem(w, http.StatusNotFound, shell{
			Title:       "Not found",
			Drawer:      buildDrawer(envs, "", ""),
			Breadcrumbs: page.Breadcrumbs[:len(page.Breadcrumbs)-1],
			Problem:     "No such running container.",
		})
		return
	case err != nil && !errors.Is(err, errCapped):
		slog.ErrorContext(ctx, "reading a container's logs", "container", id, "err", err)
		page.Problem = "The logs can't be read."
		render(w, http.StatusBadGateway, "container.html", page)
		return
	}
	page.Logs = logs.buf.String()
	render(w, http.StatusOK, "container.html", page)
}

func containerShell(envs []model.EnvironmentRef, running model.Running) shell {
	if running.Project != "" && running.Environment != "" && running.App != "" {
		return shell{
			Title:             running.Container,
			Section:           sectionProjects,
			ActiveProject:     running.Project,
			ActiveEnvironment: running.Environment,
			Drawer:            buildDrawer(envs, running.Project, running.Environment),
			Breadcrumbs: []breadcrumb{
				{Label: "Projects", Href: "/console/"},
				{Label: running.Project, Href: projectHref(running.Project)},
				{Label: running.Environment, Href: environmentHref(running.Project, running.Environment)},
				{Label: running.App, Href: appHref(running.Project, running.Environment, running.App)},
				{Label: running.Container},
			},
		}
	}
	return shell{
		Title:   running.Container,
		Section: sectionSystem,
		Drawer:  buildDrawer(envs, "", ""),
		Breadcrumbs: []breadcrumb{
			{Label: "System", Href: "/console/system"},
			{Label: running.Container},
		},
	}
}

type capped struct {
	buf  bytes.Buffer
	left int
}

var errCapped = errors.New("the logs are longer than the page shows")

func (c *capped) Write(p []byte) (int, error) {
	if len(p) > c.left {
		n, _ := c.buf.Write(p[:c.left])
		c.left = 0
		return n, errCapped
	}
	c.left -= len(p)
	return c.buf.Write(p)
}
