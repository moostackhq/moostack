package console

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const readTimeout = 20 * time.Second

type navSection string

const (
	sectionNone     navSection = ""
	sectionProjects navSection = "projects"
	sectionNodes    navSection = "nodes"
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
}

func (s shell) MenuLabel() string {
	switch s.Section {
	case sectionNodes:
		return "Nodes"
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
			Linkable: orchestrator.CheckHost(h) == nil,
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

const shortDigest = 12

func shortImage(image string) string {
	name, digest, ok := strings.Cut(image, "@")
	if !ok {
		return image
	}
	algorithm, hex, ok := strings.Cut(digest, ":")
	if !ok {
		return image
	}
	runes := []rune(hex)
	if len(runes) <= shortDigest {
		return image
	}
	return name + "@" + algorithm + ":" + string(runes[:shortDigest])
}

func uniqueShortImages(images []string) []string {
	var out []string
	for _, image := range images {
		if image = shortImage(strings.TrimSpace(image)); image != "" && !slices.Contains(out, image) {
			out = append(out, image)
		}
	}
	return out
}

func buildDrawer(envs []model.EnvironmentRef, activeProject, activeEnvironment string) []drawerProject {
	sorted := make([]model.EnvironmentRef, 0, len(envs))
	for _, e := range envs {
		if e.Project == "" || e.Name == "" {
			continue
		}
		sorted = append(sorted, e)
	}
	if len(sorted) == 0 {
		return nil
	}
	slices.SortFunc(sorted, model.EnvironmentRef.Compare)
	sorted = slices.Compact(sorted)

	var projects []drawerProject
	for _, e := range sorted {
		if len(projects) == 0 || projects[len(projects)-1].Name != e.Project {
			projects = append(projects, drawerProject{
				Name: e.Project,
				Open: activeProject != "" && e.Project == activeProject,
			})
		}
		last := &projects[len(projects)-1]
		last.Environments = append(last.Environments, drawerEnvironment{
			Name:    e.Name,
			Href:    environmentHref(e.Project, e.Name),
			Current: activeProject != "" && activeEnvironment != "" && e.Project == activeProject && e.Name == activeEnvironment,
		})
	}
	return projects
}

func renderProblem(w http.ResponseWriter, code int, s shell) {
	render(w, code, "problem.html", s)
}
