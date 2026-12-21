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
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type appPage struct {
	shell
	App                 appView
	Containers          []runningContainerView
	CanManage           bool
	CanRemove           bool
	CanGitBuild         bool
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

func hasLiveAppState(st model.AppState) bool {
	return len(st.Containers) > 0 || len(st.Cron) > 0 || len(st.Volumes) > 0 || len(st.Images) > 0 || len(st.Hosts) > 0 || len(st.VolumeSpecs) > 0 || st.Want > 0
}

func (a appView) ZeroRunningAlert() string {
	if a.Want == 1 {
		return "No running containers (1 desired replica)."
	}
	return fmt.Sprintf("No running containers (%d desired replicas).", a.Want)
}

const removePlanTimeout = 5 * time.Second

func (c *Console) planRemoveApp(ctx context.Context, ref model.AppRef) (RemoveAppPlan, error) {
	planCtx, cancel := context.WithTimeout(ctx, removePlanTimeout)
	defer cancel()
	return c.apps.PlanRemoveApp(planCtx, ref)
}

func (c *Console) handleApp(w http.ResponseWriter, r *http.Request) {
	if !c.hasSession(r) {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()

	projectName := r.PathValue("project")
	envName := r.PathValue("environment")
	appName := r.PathValue("app")
	ref := model.AppRef{Project: projectName, Environment: envName, Name: appName}

	var (
		rmPlan  RemoveAppPlan
		rmErr   error
		rec     store.AppRecord
		recErr  error
		haveRec bool
		rt      ClusterRuntimeInfo
		rtErr   error
		haveRT  bool
	)
	validRef := model.CheckName(projectName) == nil && model.CheckName(envName) == nil && model.CheckName(appName) == nil
	if c.apps != nil && validRef {
		rmPlan, rmErr = c.planRemoveApp(ctx, ref)
		if r.Context().Err() != nil {
			return
		}
		if rmErr == nil {
			if rmPlan.Record != nil {
				rec = *rmPlan.Record
				haveRec = true
			} else if rmPlan.AppRevision > 0 {
				rec, recErr = c.apps.GetAppRecord(ctx, ref)
				haveRec = true
				if r.Context().Err() != nil {
					return
				}
			}
		} else {
			if !errors.Is(rmErr, orchestrator.ErrNoApp) {
				slog.WarnContext(ctx, "planning app removal for app page", "app", ref.String(), "err", rmErr)
				rt, rtErr = c.apps.ClusterRuntime(ctx)
				haveRT = true
				if r.Context().Err() != nil {
					return
				}
			}
			rec, recErr = c.apps.GetAppRecord(ctx, ref)
			haveRec = true
			if r.Context().Err() != nil {
				return
			}
		}
	}

	projects, refs, ok := c.loadProjectsContext(ctx, w, r)
	if !ok {
		return
	}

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

	if c.apps != nil {
		if !validRef {
			rmPlan, rmErr = c.planRemoveApp(ctx, ref)
			if r.Context().Err() != nil {
				return
			}
			if rmErr == nil {
				if rmPlan.Record != nil {
					rec = *rmPlan.Record
					haveRec = true
				} else if rmPlan.AppRevision > 0 {
					rec, recErr = c.apps.GetAppRecord(ctx, ref)
					haveRec = true
					if r.Context().Err() != nil {
						return
					}
				}
			} else {
				if !errors.Is(rmErr, orchestrator.ErrNoApp) {
					slog.WarnContext(ctx, "planning app removal for app page", "app", ref.String(), "err", rmErr)
				}
				rec, recErr = c.apps.GetAppRecord(ctx, ref)
				haveRec = true
				if r.Context().Err() != nil {
					return
				}
			}
		}
		if haveRec && recErr != nil && !errors.Is(recErr, store.ErrNotFound) {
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
		if rmErr != nil && !haveRT {
			rt, rtErr = c.apps.ClusterRuntime(ctx)
			if r.Context().Err() != nil {
				return
			}
		}
		if rmErr != nil && rtErr != nil {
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
		page.CanManage = true
		page.CanGitBuild = c.gitBuilder != nil
		base := appHref(projectName, envName, appName)
		page.EditHref = base + "/edit"
		page.SecretsHref = base + "/secrets"
		page.ExportHref = base + "/export"
		page.RebuildHref = base + "/rebuild"
		page.RemoveHref = base + "/remove"
		if rmErr == nil {
			if hasLiveAppState(rmPlan.App) {
				page.App = appViewFromState(rmPlan.App)
			}
			page.ClusterRevision = rmPlan.ClusterRevision
			page.AppRevision = rmPlan.AppRevision
			if haveRec && recErr == nil && rec.Revision == rmPlan.AppRevision {
				page.Source = string(rec.Source)
				page.SecretKeys = slices.Sorted(maps.Keys(rec.SecretHashes))
				page.PullCredentials = rec.Spec.PullCredentials
				page.Git = rec.Spec.Git
			}
			rawAppJSON, appErr := json.Marshal(rmPlan.App)
			pushed := rmPlan.Pushed
			if pushed == nil {
				pushed = []registry.Pushed{}
			}
			rawPushedJSON, pushedErr := json.Marshal(pushed)
			if appErr == nil && pushedErr == nil {
				page.RemovePlannedApp = string(rawAppJSON)
				page.RemovePlannedPushed = string(rawPushedJSON)
				page.CanRemove = true
			}
		} else {
			page.ClusterRevision = rt.ClusterRevision
			if haveRec && recErr == nil {
				page.AppRevision = rec.Revision
				page.Source = string(rec.Source)
				page.SecretKeys = slices.Sorted(maps.Keys(rec.SecretHashes))
				page.PullCredentials = rec.Spec.PullCredentials
				page.Git = rec.Spec.Git
			}
		}
	}
	render(w, http.StatusOK, "app.html", page)
}
