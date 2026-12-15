package orchestratortest

import (
	"context"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestFakeDeployClonesVolumeSpecs(t *testing.T) {
	f := &Fake{}
	specs := []model.VolumeSpec{{Name: "data", Storage: "local", SizeBytes: 1 << 30, SizeRaw: "1Gi"}}
	app := model.App{
		Project: "acme", Environment: "main", Name: "volapp",
		Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
		VolumeSpecs: specs,
	}
	if err := f.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	specs[0].Storage = "mutated"
	f.mu.Lock()
	got := f.apps[app.Ref()].VolumeSpecs[0].Storage
	f.mu.Unlock()
	if got != "local" {
		t.Fatalf("stored VolumeSpecs[0].Storage = %q after caller mutation, want local", got)
	}
}
