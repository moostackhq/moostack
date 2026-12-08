package model_test

import (
	"slices"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
)

func TestEnvironmentRefFormatsAndCompares(t *testing.T) {
	ref := model.EnvironmentRef{Project: "shop", Name: "prod"}
	if got, want := ref.String(), "shop/prod"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
	got := []model.EnvironmentRef{
		{Project: "shop", Name: "staging"},
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "preview"},
	}
	slices.SortFunc(got, model.EnvironmentRef.Compare)
	want := []model.EnvironmentRef{
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "preview"},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "staging"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("sorted = %v, want %v", got, want)
	}
	if model.EnvironmentRef.Compare(ref, ref) != 0 {
		t.Errorf("Compare(%v, %v) != 0", ref, ref)
	}
}
