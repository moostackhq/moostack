package console

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/moostackhq/moostack/internal/model"
)

type nodesPage struct {
	shell
	Nodes []nodeView
}

type nodeReadyState uint8

const (
	nodeReadyBad nodeReadyState = iota
	nodeReadyWarn
	nodeReadyOK
)

type nodeView struct {
	Name         string
	Role         string
	readyState   nodeReadyState
	ReadyLabel   string
	Version      string
	Architecture string
	Memory       string
	Address      string
}

func (n nodeView) ReadyOK() bool   { return n.readyState == nodeReadyOK }
func (n nodeView) ReadyWarn() bool { return n.readyState == nodeReadyWarn }

func (c *Console) handleNodes(w http.ResponseWriter, r *http.Request) {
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

	nodes, err := c.orchestrator.Nodes(ctx)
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

	render(w, http.StatusOK, "nodes.html", nodesPage{
		shell: shell{
			Title:            "Nodes",
			Section:          sectionNodes,
			Drawer:           buildDrawer(envs, "", ""),
			CanManageCluster: c.cluster != nil,
		},
		Nodes: buildNodes(nodes),
	})
}

func buildNodes(nodes []model.NodeState) []nodeView {
	if len(nodes) == 0 {
		return nil
	}
	sorted := slices.Clone(nodes)
	slices.SortFunc(sorted, func(a, b model.NodeState) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Address, b.Address))
	})
	views := make([]nodeView, len(sorted))
	for i, n := range sorted {
		role := "node"
		if n.ControlPlane {
			role = "control plane"
		}
		state, label := nodeReady(n.Readiness, n.Cordoned)
		memory := ""
		if n.MemoryMiB > 0 {
			memory = fmt.Sprintf("%d MiB", n.MemoryMiB)
		}
		views[i] = nodeView{
			Name:         n.Name,
			Role:         role,
			readyState:   state,
			ReadyLabel:   label,
			Version:      strings.TrimSpace(n.Version),
			Architecture: strings.TrimSpace(n.Architecture),
			Memory:       memory,
			Address:      strings.TrimSpace(n.Address),
		}
	}
	return views
}

func nodeReady(readiness model.NodeReadiness, cordoned bool) (nodeReadyState, string) {
	switch readiness {
	case model.NodeReady:
		if cordoned {
			return nodeReadyWarn, "yes, cordoned"
		}
		return nodeReadyOK, "yes"
	case model.NodeNotReady:
		if cordoned {
			return nodeReadyBad, "no, cordoned"
		}
		return nodeReadyBad, "no"
	default:
		if cordoned {
			return nodeReadyBad, "?, cordoned"
		}
		return nodeReadyBad, "?"
	}
}
