package console

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/moostackhq/moostack/internal/model"
)

const readTimeout = 20 * time.Second

type containersPage struct {
	Groups  []containerGroup
	Problem string
}

type containerGroup struct {
	App        model.AppRef
	Containers []model.Running
}

func (g containerGroup) Own() bool { return g.App.Name == "" }

func (c *Console) handleContainers(w http.ResponseWriter, r *http.Request) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	containers, err := c.orchestrator.Running(ctx)
	if r.Context().Err() != nil {
		return
	}
	if err != nil {
		slog.ErrorContext(ctx, "reading the cluster", "err", err)
		render(w, http.StatusBadGateway, "containers.html", containersPage{Problem: "The cluster can't be read."})
		return
	}
	render(w, http.StatusOK, "containers.html", containersPage{Groups: groupByApp(containers)})
}

func groupByApp(containers []model.Running) []containerGroup {
	var groups []containerGroup
	for _, c := range containers {
		if len(groups) == 0 || groups[len(groups)-1].App != c.Ref() {
			groups = append(groups, containerGroup{App: c.Ref()})
		}
		last := &groups[len(groups)-1]
		last.Containers = append(last.Containers, c)
	}
	if len(groups) > 0 && groups[0].Own() {
		groups = append(groups[1:], groups[0])
	}
	return groups
}
