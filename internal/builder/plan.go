package builder

import (
	"github.com/moostackhq/moostack/internal/model"
)

// BuildPlanFile is written by `server build-plan` (or generated directly for
// UI-supplied build configs) and consumed by the builder and `server build-push`.
type BuildPlanFile struct {
	AppRef    model.AppRef        `json:"app_ref"`
	Spec      *model.AppSpec      `json:"spec,omitempty"`
	CronFrom  map[string]string   `json:"cron_from,omitempty"`
	Targets   []model.BuildTarget `json:"targets,omitempty"`
	CommitSHA string              `json:"commit_sha,omitempty"`
}

// BuildResultReport is submitted by `server build-push` to Moostack server's
// internal builder endpoint after pushing all built OCI images through the
// scoped push proxy.
type BuildResultReport struct {
	Spec         *model.AppSpec      `json:"spec,omitempty"`
	CronFrom     map[string]string   `json:"cron_from,omitempty"`
	Targets      []model.BuildTarget `json:"targets,omitempty"`
	BuiltImages  map[string]string   `json:"built_images,omitempty"`
	BuiltCron    map[string]string   `json:"built_cron,omitempty"`
	Architecture string              `json:"architecture,omitempty"`
	CommitSHA    string              `json:"commit_sha,omitempty"`
}
