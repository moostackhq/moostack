package console

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/model"
)

const readTimeout = 20 * time.Second

type navSection string

const (
	sectionNone     navSection = ""
	sectionProjects navSection = "projects"
	sectionNodes    navSection = "nodes"
	sectionCluster  navSection = "cluster"
	sectionSystem   navSection = "system"
)

type shell struct {
	Title             string
	Section           navSection
	ActiveProject     string
	ActiveEnvironment string
	Drawer            []drawerProject
	Breadcrumbs       []breadcrumb
	Problem           string
	CanManageCluster  bool
}

func (s shell) MenuLabel() string {
	switch s.Section {
	case sectionNodes:
		return "Nodes"
	case sectionCluster:
		return "Cluster"
	case sectionSystem:
		return "System"
	}
	if s.ActiveProject != "" && s.ActiveEnvironment != "" {
		return s.ActiveProject + " / " + s.ActiveEnvironment
	}
	if s.ActiveProject != "" {
		return s.ActiveProject
	}
	if s.Section == sectionProjects {
		return "Projects"
	}
	return "Menu"
}

func (s shell) ProjectsActive() bool { return s.Section == sectionProjects && s.ActiveProject == "" }
func (s shell) NodesActive() bool    { return s.Section == sectionNodes }
func (s shell) ClusterActive() bool  { return s.Section == sectionCluster }
func (s shell) SystemActive() bool   { return s.Section == sectionSystem }

type drawerProject struct {
	Name         string
	Open         bool
	Environments []drawerEnvironment
}

type drawerEnvironment struct {
	Name    string
	Href    string
	Current bool
}

type breadcrumb struct {
	Label string
	Href  string
}

type hostView struct {
	Host     string
	Linkable bool
}

func buildHosts(hosts []string) []hostView {
	var out []hostView
	for _, h := range hosts {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}
		out = append(out, hostView{
			Host:     h,
			Linkable: model.CheckHost(h) == nil,
		})
	}
	return out
}

func projectHref(project string) string {
	return "/console/projects/" + url.PathEscape(project)
}

func environmentHref(project, environment string) string {
	return "/console/projects/" + url.PathEscape(project) + "/" + url.PathEscape(environment)
}

func appHref(project, environment, app string) string {
	return "/console/projects/" + url.PathEscape(project) + "/" + url.PathEscape(environment) + "/" + url.PathEscape(app)
}

func containerHref(id string) string {
	return "/console/container?id=" + url.QueryEscape(id)
}

func uniqueShortImages(images []string) []string {
	var out []string
	for _, image := range images {
		if image = model.ShortImage(strings.TrimSpace(image)); image != "" && !slices.Contains(out, image) {
			out = append(out, image)
		}
	}
	return out
}

func buildDrawer(envs []model.EnvironmentRef, activeProject, activeEnvironment string) []drawerProject {
	groups := model.GroupProjects(envs, nil)
	if len(groups) == 0 {
		return nil
	}
	projects := make([]drawerProject, len(groups))
	for i, g := range groups {
		envViews := make([]drawerEnvironment, len(g.Environments))
		for j, e := range g.Environments {
			envViews[j] = drawerEnvironment{
				Name:    e.Name,
				Href:    environmentHref(g.Name, e.Name),
				Current: activeProject != "" && activeEnvironment != "" && g.Name == activeProject && e.Name == activeEnvironment,
			}
		}
		projects[i] = drawerProject{
			Name:         g.Name,
			Open:         activeProject != "" && g.Name == activeProject,
			Environments: envViews,
		}
	}
	return projects
}

type runningContainerView struct {
	Container string
	Href      string
	Instance  string
	Image     string
	Started   time.Time
}

func isAppContainer(r model.Running) bool {
	return r.Project != "" && r.Environment != "" && r.App != ""
}

func buildRunningContainers(matched []model.Running) []runningContainerView {
	if len(matched) == 0 {
		return nil
	}
	sorted := slices.Clone(matched)
	slices.SortFunc(sorted, func(a, b model.Running) int {
		return cmp.Or(cmp.Compare(a.Container, b.Container), cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.ID, b.ID))
	})
	containers := make([]runningContainerView, len(sorted))
	for i, rc := range sorted {
		containers[i] = runningContainerView{
			Container: rc.Container,
			Href:      containerHref(rc.ID),
			Instance:  rc.Instance,
			Image:     model.ShortImage(rc.Image),
			Started:   rc.Started,
		}
	}
	return containers
}

func (c *Console) readNavEnvironments(ctx context.Context, w http.ResponseWriter, r *http.Request) ([]model.EnvironmentRef, bool) {
	envs, err := c.orchestrator.Environments(ctx)
	if r.Context().Err() != nil {
		return nil, false
	}
	if err != nil {
		if ctx.Err() != nil {
			slog.ErrorContext(ctx, "reading the cluster", "err", err)
			renderProblem(w, http.StatusBadGateway, shell{Title: "Error", Problem: "The cluster can't be read."})
			return nil, false
		}
		slog.ErrorContext(ctx, "reading environments for navigation", "err", err)
		return nil, true
	}
	return envs, true
}

func renderProblem(w http.ResponseWriter, code int, s shell) {
	render(w, code, "problem.html", s)
}
