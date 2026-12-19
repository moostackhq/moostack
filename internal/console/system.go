package console

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/moostackhq/moostack/internal/model"
)

type systemPage struct {
	shell
	Containers []runningContainerView
}

func (c *Console) handleSystem(w http.ResponseWriter, r *http.Request) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()

	envs, ok := c.readNavEnvironments(ctx, w, r)
	if !ok {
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
			Drawer:  buildDrawer(envs, "", ""),
			Problem: "The cluster can't be read.",
		})
		return
	}

	var system []model.Running
	for _, rc := range running {
		if !isAppContainer(rc) {
			system = append(system, rc)
		}
	}

	render(w, http.StatusOK, "system.html", systemPage{
		shell: shell{
			Title:            "System",
			Section:          sectionSystem,
			Drawer:           buildDrawer(envs, "", ""),
			CanManageCluster: c.cluster != nil,
		},
		Containers: buildRunningContainers(system),
	})
}
