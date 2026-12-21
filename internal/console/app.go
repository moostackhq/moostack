package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type appPage struct {
	shell
	App                 appView
	Containers          []runningContainerView
	CanManage           bool
	AppRevision         int64
	ClusterRevision     int64
	Source              string
	SecretKeys          []string
	PullCredentials     []model.PullCredentialSpec
	Git                 *model.GitSourceSpec
	EditHref            string
	SecretsHref         string
	ExportHref          string
	RebuildHref         string
	RemoveHref          string
	RemovePlannedApp    string
	RemovePlannedPushed string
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
	containers := buildRunningContainers(matched)

	app := env.Apps[ai]
	page := appPage{
		shell: shell{
			Title:             app.Name,
			Section:           sectionProjects,
			ActiveProject:     projectName,
			ActiveEnvironment: envName,
			Drawer:            buildDrawer(refs, projectName, envName),
			Breadcrumbs:       append(crumbs, breadcrumb{Label: app.Name}),
			CanManageCluster:  c.cluster != nil,
		},
		App:        app,
		Containers: containers,
	}
	if c.apps != nil {
		ref := model.AppRef{Project: projectName, Environment: envName, Name: appName}
		rt, rtErr := c.apps.ClusterRuntime(ctx)
		if rtErr != nil {
			slog.ErrorContext(ctx, "reading cluster runtime for app page", "app", ref.String(), "err", rtErr)
			renderProblem(w, http.StatusBadGateway, shell{
				Title:             "Error",
				Section:           sectionProjects,
				ActiveProject:     projectName,
				ActiveEnvironment: envName,
				Drawer:            buildDrawer(refs, projectName, envName),
				Problem:           "The cluster can't be read.",
			})
			return
		}
		rec, recErr := c.apps.GetAppRecord(ctx, ref)
		if recErr != nil && !errors.Is(recErr, store.ErrNotFound) {
			slog.ErrorContext(ctx, "reading app record for app page", "app", ref.String(), "err", recErr)
			renderProblem(w, http.StatusBadGateway, shell{
				Title:             "Error",
				Section:           sectionProjects,
				ActiveProject:     projectName,
				ActiveEnvironment: envName,
				Drawer:            buildDrawer(refs, projectName, envName),
				Problem:           "Could not read app specification.",
			})
			return
		}
		page.CanManage = true
		base := appHref(projectName, envName, appName)
		page.EditHref = base + "/edit"
		page.SecretsHref = base + "/secrets"
		page.ExportHref = base + "/export"
		page.RebuildHref = base + "/rebuild"
		page.RemoveHref = base + "/remove"
		page.ClusterRevision = rt.ClusterRevision
		if recErr == nil {
			page.AppRevision = rec.Revision
			page.Source = string(rec.Source)
			page.SecretKeys = slices.Sorted(maps.Keys(rec.SecretHashes))
			page.PullCredentials = rec.Spec.PullCredentials
			page.Git = rec.Spec.Git
		}
		if rmPlan, rmErr := c.apps.PlanRemoveApp(ctx, ref); rmErr == nil {
			page.ClusterRevision = rmPlan.ClusterRevision
			page.AppRevision = rmPlan.AppRevision
			if raw, jerr := json.Marshal(rmPlan.App); jerr == nil {
				page.RemovePlannedApp = string(raw)
			}
			pushed := rmPlan.Pushed
			if pushed == nil {
				pushed = []registry.Pushed{}
			}
			if raw, jerr := json.Marshal(pushed); jerr == nil {
				page.RemovePlannedPushed = string(raw)
			}
		} else if liveApps, aerr := c.orchestrator.Apps(ctx); aerr == nil {
			for _, liveApp := range liveApps {
				if liveApp.Project == ref.Project && liveApp.Environment == ref.Environment && liveApp.Name == ref.Name {
					if raw, jerr := json.Marshal(liveApp); jerr == nil {
						page.RemovePlannedApp = string(raw)
					}
					break
				}
			}
		}
	}
	render(w, http.StatusOK, "app.html", page)
}
