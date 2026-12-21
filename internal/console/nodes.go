package console

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/store"
)

var ErrInvalidInput = errors.New("invalid input")

type nodesPage struct {
	shell
	CanManageNodes    bool
	ClusterRevision   int64
	Nodes             []nodeView
	JoinTokens        []joinTokenView
	CreatedJoinToken  *createdJoinTokenView
	AddName           string
	AddPrivateAddr    string
	AddUsePrivateLink bool
	Error             string
}

type nodeReadyState uint8

const (
	nodeReadyBad nodeReadyState = iota
	nodeReadyWarn
	nodeReadyOK
)

type nodeView struct {
	Name             string
	Role             string
	ControlPlane     bool
	readyState       nodeReadyState
	ReadyLabel       string
	Version          string
	Architecture     string
	Memory           string
	Address          string
	Status           string
	Cordoned         bool
	PendingUninstall bool
	Uninstalling     bool
	LocalVolumes     []string
	UninstallCommand string
}

type joinTokenView struct {
	ID             string
	NodeName       string
	PrivateAddress string
	Status         string
	Active         bool
	Error          string
	ExpiresAt      string
}

type createdJoinTokenView struct {
	ID          string
	NodeName    string
	ExpiresAt   string
	JoinCommand string
}

func (n nodeView) ReadyOK() bool   { return n.readyState == nodeReadyOK }
func (n nodeView) ReadyWarn() bool { return n.readyState == nodeReadyWarn }

func (c *Console) requireNodeManager(w http.ResponseWriter, r *http.Request) bool {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return false
	}
	if c.nodes == nil {
		renderProblem(w, http.StatusNotFound, shell{
			Title:   "Not found",
			Problem: "Node management is not enabled.",
		})
		return false
	}
	return true
}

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
	c.renderNodesPage(ctx, w, r, http.StatusOK, envs, nil, "", "", false, "")
}

func (c *Console) renderNodesPage(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	statusCode int,
	envs []model.EnvironmentRef,
	created *createdJoinTokenView,
	addName, addPriv string,
	addUsePrivateLink bool,
	errMsg string,
) {
	if c.nodes == nil {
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
		render(w, statusCode, "nodes.html", nodesPage{
			shell: shell{
				Title:            "Nodes",
				Section:          sectionNodes,
				Drawer:           buildDrawer(envs, "", ""),
				CanManageCluster: c.cluster != nil,
			},
			Nodes: buildNodes(nodes),
		})
		return
	}

	overview, err := c.nodes.NodesOverview(ctx)
	if r.Context().Err() != nil {
		return
	}
	if err != nil {
		slog.ErrorContext(ctx, "reading nodes overview", "err", err)
		renderProblem(w, http.StatusBadGateway, shell{
			Title:            "Error",
			Section:          sectionNodes,
			Drawer:           buildDrawer(envs, "", ""),
			CanManageCluster: c.cluster != nil,
			Problem:          "The cluster can't be read.",
		})
		return
	}
	render(w, statusCode, "nodes.html", nodesPage{
		shell: shell{
			Title:            "Nodes",
			Section:          sectionNodes,
			Drawer:           buildDrawer(envs, "", ""),
			CanManageCluster: c.cluster != nil,
		},
		CanManageNodes:    true,
		ClusterRevision:   overview.ClusterRevision,
		Nodes:             buildManagedNodes(overview.Nodes),
		JoinTokens:        buildJoinTokens(overview.JoinTokens),
		CreatedJoinToken:  created,
		AddName:           addName,
		AddPrivateAddr:    addPriv,
		AddUsePrivateLink: addUsePrivateLink,
		Error:             errMsg,
	})
}

func parseFormBool(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "on", "true":
		return true
	default:
		return false
	}
}

func (c *Console) handleCreateJoinToken(w http.ResponseWriter, r *http.Request) {
	if !c.requireNodeManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	envs, ok := c.readNavEnvironments(ctx, w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		c.renderNodesPage(ctx, w, r, formParseStatus(err), envs, nil, "", "", false, "Invalid form submission.")
		return
	}
	name := strings.TrimSpace(r.FormValue("name"))
	privAddr := strings.TrimSpace(r.FormValue("private_address"))
	usePrivateLink := parseFormBool(r.FormValue("use_private_link"))

	created, err := c.nodes.CreateJoinToken(ctx, name, privAddr, usePrivateLink)
	if err != nil {
		code, msg := nodeErrorResponse(ctx, err)
		c.renderNodesPage(ctx, w, r, code, envs, nil, name, privAddr, usePrivateLink, msg)
		return
	}
	view := &createdJoinTokenView{
		ID:          created.ID,
		NodeName:    created.NodeName,
		ExpiresAt:   created.ExpiresAt.UTC().Format(time.RFC3339),
		JoinCommand: created.JoinCommand,
	}
	c.renderNodesPage(ctx, w, r, http.StatusOK, envs, view, "", "", false, "")
}

func (c *Console) handleRevokeJoinToken(w http.ResponseWriter, r *http.Request) {
	if !c.requireNodeManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	envs, ok := c.readNavEnvironments(ctx, w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if err := c.nodes.RevokeJoinToken(ctx, id); err != nil {
		code, msg := nodeErrorResponse(ctx, err)
		c.renderNodesPage(ctx, w, r, code, envs, nil, "", "", false, msg)
		return
	}
	http.Redirect(w, r, "/console/nodes", http.StatusSeeOther)
}

func parseRevisionForm(r *http.Request) (int64, error) {
	raw := strings.TrimSpace(r.FormValue("cluster_revision"))
	rev, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || rev < 0 {
		return 0, errors.New("missing or invalid cluster_revision")
	}
	return rev, nil
}

func (c *Console) handleDrainNode(w http.ResponseWriter, r *http.Request) {
	if !c.requireNodeManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	envs, ok := c.readNavEnvironments(ctx, w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		c.renderNodesPage(ctx, w, r, formParseStatus(err), envs, nil, "", "", false, "Invalid form submission.")
		return
	}
	rev, err := parseRevisionForm(r)
	if err != nil {
		c.renderNodesPage(ctx, w, r, http.StatusBadRequest, envs, nil, "", "", false, "Invalid cluster revision.")
		return
	}
	name := r.PathValue("name")
	loseVolumes := parseFormBool(r.FormValue("lose_volumes"))
	op, err := c.nodes.DrainNode(ctx, name, rev, loseVolumes)
	if err != nil {
		code, msg := nodeErrorResponse(ctx, err)
		c.renderNodesPage(ctx, w, r, code, envs, nil, "", "", false, msg)
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func (c *Console) handleCancelNodeRemove(w http.ResponseWriter, r *http.Request) {
	if !c.requireNodeManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	envs, ok := c.readNavEnvironments(ctx, w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		c.renderNodesPage(ctx, w, r, formParseStatus(err), envs, nil, "", "", false, "Invalid form submission.")
		return
	}
	rev, err := parseRevisionForm(r)
	if err != nil {
		c.renderNodesPage(ctx, w, r, http.StatusBadRequest, envs, nil, "", "", false, "Invalid cluster revision.")
		return
	}
	name := r.PathValue("name")
	if err := c.nodes.CancelNodeRemove(ctx, name, rev); err != nil {
		code, msg := nodeErrorResponse(ctx, err)
		c.renderNodesPage(ctx, w, r, code, envs, nil, "", "", false, msg)
		return
	}
	http.Redirect(w, r, "/console/nodes", http.StatusSeeOther)
}

func (c *Console) handleRemoveNode(w http.ResponseWriter, r *http.Request) {
	if !c.requireNodeManager(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	envs, ok := c.readNavEnvironments(ctx, w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAppFormBytes)
	if err := r.ParseForm(); err != nil {
		c.renderNodesPage(ctx, w, r, formParseStatus(err), envs, nil, "", "", false, "Invalid form submission.")
		return
	}
	rev, err := parseRevisionForm(r)
	if err != nil {
		c.renderNodesPage(ctx, w, r, http.StatusBadRequest, envs, nil, "", "", false, "Invalid cluster revision.")
		return
	}
	name := r.PathValue("name")
	force := parseFormBool(r.FormValue("force"))
	loseVolumes := parseFormBool(r.FormValue("lose_volumes"))
	op, err := c.nodes.RemoveNode(ctx, name, rev, force, loseVolumes)
	if err != nil {
		code, msg := nodeErrorResponse(ctx, err)
		c.renderNodesPage(ctx, w, r, code, envs, nil, "", "", false, msg)
		return
	}
	http.Redirect(w, r, "/console/operations/"+op.ID, http.StatusSeeOther)
}

func nodeErrorResponse(ctx context.Context, err error) (int, string) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound, "Node or join token not found. Reload the page and try again."
	case errors.Is(err, store.ErrRevisionMismatch):
		return http.StatusConflict, friendlyMutationError(err)
	case errors.Is(err, store.ErrLockHeld):
		return http.StatusConflict, friendlyMutationError(err)
	case errors.Is(err, store.ErrJoinTokenConsumed):
		return http.StatusConflict, "This join token has already been used."
	case errors.Is(err, store.ErrConflict):
		return http.StatusConflict, err.Error()
	case errors.Is(err, ErrInvalidInput):
		return http.StatusBadRequest, strings.TrimPrefix(err.Error(), ErrInvalidInput.Error()+": ")
	case errors.Is(err, operations.ErrManagerClosed):
		return http.StatusServiceUnavailable, "Server is shutting down. Try again shortly."
	default:
		slog.ErrorContext(ctx, "node operation failed", "err", err)
		return http.StatusInternalServerError, "Could not complete the node operation."
	}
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
			ControlPlane: n.ControlPlane,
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

func buildManagedNodes(nodes []NodeItemView) []nodeView {
	if len(nodes) == 0 {
		return nil
	}
	sorted := slices.Clone(nodes)
	slices.SortFunc(sorted, func(a, b NodeItemView) int {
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
			Name:             n.Name,
			Role:             role,
			ControlPlane:     n.ControlPlane,
			readyState:       state,
			ReadyLabel:       label,
			Version:          strings.TrimSpace(n.Version),
			Architecture:     strings.TrimSpace(n.Architecture),
			Memory:           memory,
			Address:          strings.TrimSpace(n.Address),
			Status:           string(n.Status),
			Cordoned:         n.Cordoned,
			PendingUninstall: n.Status == store.NodeStatusPendingUninstall,
			Uninstalling:     n.Status == store.NodeStatusUninstalling,
			LocalVolumes:     n.LocalVolumes,
			UninstallCommand: n.UninstallCommand,
		}
	}
	return views
}

func buildJoinTokens(tokens []JoinTokenItemView) []joinTokenView {
	if len(tokens) == 0 {
		return nil
	}
	now := time.Now().UTC()
	out := make([]joinTokenView, 0, len(tokens))
	for _, t := range tokens {
		active := !t.Status.Terminal() && t.ExpiresAt.After(now)
		status := t.Status
		if !status.Terminal() && !t.ExpiresAt.After(now) {
			status = store.JoinTokenExpired
		}
		out = append(out, joinTokenView{
			ID:             t.ID,
			NodeName:       t.NodeName,
			PrivateAddress: t.PrivateAddress,
			Status:         string(status),
			Active:         active,
			Error:          t.Error,
			ExpiresAt:      t.ExpiresAt.UTC().Format(time.RFC3339),
		})
	}
	return out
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
